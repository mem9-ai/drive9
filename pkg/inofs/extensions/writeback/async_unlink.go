package writeback

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* Exclusive-Mode Asynchronous Unlink Engine */

type pendingUnlink struct {
	key          dentryKey
	parentIno    uint64
	name         string
	realIno      uint64
	parentNodeID string
	targetNodeID string
	stageFile    string

	inFlight    bool
	attemptDone chan struct{}
	lastErr     error
	retryAfter  time.Time
	failCount   int
}

type pendingUnlinkSnap struct {
	realIno uint64
	nodeID  string
}

func (w *FS) canAsyncUnlink() bool {
	return w.cfg.Exclusive && w.cfg.Policy == PolicyWriteBack
}

func (w *FS) isUnlinkedIno(ino uint64) bool {
	w.mu.Lock()
	resolved := w.resolveInoLocked(ino)
	unlinked := w.unlinkedInos[resolved]
	w.mu.Unlock()
	return unlinked
}

func (w *FS) hasPendingUnlinkInDirLocked(dirIno uint64) bool {
	return w.pendingParentUnlink[dirIno] > 0
}

// snapshotPendingUnlinksInDirLocked snapshots currently pending async unlinks
// in dirIno (name -> {realIno, targetNodeID}) before an Inner ReadDir /
// ReadDirPage call so an unlink that finishes while the inner listing is in
// flight cannot resurrect a stale deleted entry — even if the remote node table
// evicted and re-interned the deleted server node under a new local inode —
// while a genuine same-name replacement with a new server identity remains
// visible. Returns nil with zero allocations when dirIno has no pending unlinks.
func (w *FS) snapshotPendingUnlinksInDirLocked(dirIno uint64) map[string]pendingUnlinkSnap {
	if w.pendingParentUnlink[dirIno] == 0 {
		return nil
	}
	snap := make(map[string]pendingUnlinkSnap, w.pendingParentUnlink[dirIno])
	for dk, u := range w.pendingUnlinks {
		if dk.parent == dirIno {
			snap[dk.name] = pendingUnlinkSnap{
				realIno: u.realIno,
				nodeID:  u.targetNodeID,
			}
		}
	}
	return snap
}

// resolveSnapUnlinkNodeIDs resolves stable server node IDs (outside w.mu) for
// any directory entry whose name matched a pre-I/O pending unlink snapshot but
// carries a different local inode number. If stable identity cannot be
// established, ambiguous is true so the caller retries or returns ErrAgain.
func (w *FS) resolveSnapUnlinkNodeIDs(
	entries []inofs.DirEntry,
	snapUnlinks map[string]pendingUnlinkSnap,
) (map[uint64]string, bool) {
	if len(snapUnlinks) == 0 || len(entries) == 0 {
		return nil, false
	}
	var (
		resolver    inofs.NodeIDResolver
		hasResolver bool
		checkedRes  bool
		resolved    map[uint64]string
	)
	for i := range entries {
		e := entries[i]
		snap, wasPending := snapUnlinks[e.Name]
		if !wasPending || snap.realIno == 0 || e.Ino == snap.realIno || snap.nodeID == "" {
			continue
		}
		if !checkedRes {
			resolver, hasResolver = inofs.As[inofs.NodeIDResolver](w.Inner)
			checkedRes = true
		}
		if !hasResolver {
			return nil, true
		}
		gotID, ok := resolver.ResolveNodeID(e.Ino)
		if !ok || gotID == "" {
			return nil, true
		}
		if resolved == nil {
			resolved = make(map[uint64]string)
		}
		resolved[e.Ino] = gotID
	}
	return resolved, false
}

func (w *FS) isEntryFilteredByUnlinkLocked(
	dirIno uint64,
	name string,
	realIno uint64,
	snapUnlinks map[string]pendingUnlinkSnap,
	resolvedNodeIDs map[uint64]string,
) bool {
	if _, unlinking := w.pendingUnlinks[dentryKey{parent: dirIno, name: name}]; unlinking {
		return true
	}
	if realIno != 0 && w.unlinkedInos[realIno] {
		return true
	}
	if snap, wasPending := snapUnlinks[name]; wasPending {
		if snap.realIno == 0 || realIno == snap.realIno {
			return true
		}
		if snap.nodeID != "" && resolvedNodeIDs[realIno] == snap.nodeID {
			return true
		}
	}
	return false
}

// retirePendingUnlinkOrderLocked removes completed unlink pointers from
// pendingUnlinkOrder under w.mu so order tracking cannot leak or alias across
// same-name unlink cycles.
func (w *FS) retirePendingUnlinkOrderLocked(done *pendingUnlink) {
	if len(w.pendingUnlinks) == 0 {
		w.pendingUnlinkOrder = nil
		return
	}
	for len(w.pendingUnlinkOrder) > 0 {
		head := w.pendingUnlinkOrder[0]
		if head == done || w.pendingUnlinks[head.key] != head {
			w.pendingUnlinkOrder[0] = nil
			w.pendingUnlinkOrder = w.pendingUnlinkOrder[1:]
			continue
		}
		break
	}
	if len(w.pendingUnlinkOrder) == 0 {
		w.pendingUnlinkOrder = nil
		return
	}
	if len(w.pendingUnlinkOrder) > len(w.pendingUnlinks)*2 {
		compacted := make([]*pendingUnlink, 0, len(w.pendingUnlinks))
		for _, u := range w.pendingUnlinkOrder {
			if u != done && w.pendingUnlinks[u.key] == u {
				compacted = append(compacted, u)
			}
		}
		if len(compacted) == 0 {
			w.pendingUnlinkOrder = nil
		} else {
			w.pendingUnlinkOrder = compacted
		}
	}
}

// discardBufLocked drops all buffered RAM/spill/metadata state from buf and
// removes realIno from w.inodes while holding w.mu. Returns any superseded
// staging WAL filename to be removed after releasing w.mu.
func (w *FS) discardBufLocked(realIno uint64, buf *inodeBuf) string {
	buf.detachActiveSpillLocked()
	buf.inFlight.clear()
	buf.clearInFlightMetaLocked()
	buf.intervals.clear()
	buf.hasTruncate = false
	buf.truncateFloor = 0
	buf.hasPendingSize = false
	buf.pendingSize = 0
	buf.hasLogicalSize = false
	buf.meta = nil
	buf.flushed = true
	buf.streamReady = false
	buf.streamFailCount = 0
	buf.streamBackoffUntil = time.Time{}
	buf.flushGen++
	stageFile := w.clearBufStageLocked(realIno, buf)
	w.syncBufAccountingLocked(buf)
	if w.inodes[realIno] == buf {
		delete(w.inodes, realIno)
		w.syncInoPinLocked(realIno)
	}
	w.deleteOpenAttrLocked(realIno)
	w.recordDirectMutLocked(realIno)
	w.recordInodeFlushCommitLocked(realIno)
	return stageFile
}

func dentryKeyLess(a, b dentryKey) bool {
	if a.parent != b.parent {
		return a.parent < b.parent
	}
	return a.name < b.name
}

// acquireNSKeys reserves one or more dentries in canonical (parent, name) order
// without holding w.mu across waits or I/O. This serializes concurrent
// namespace mutations (Unlink, Create, Mkdir, Symlink, Link, Rmdir, Rename)
// on the same dentry without risking deadlock.
func (w *FS) acquireNSKeys(ctx context.Context, rawKeys ...dentryKey) (func(), error) {
	if len(rawKeys) == 0 {
		return func() {}, nil
	}
	// Canonicalize and deduplicate keys (at most 2 in practice).
	keys := append([]dentryKey(nil), rawKeys...)
	for i := 1; i < len(keys); i++ {
		for j := i; j > 0 && dentryKeyLess(keys[j], keys[j-1]); j-- {
			keys[j], keys[j-1] = keys[j-1], keys[j]
		}
	}
	dedup := keys[:0]
	for _, k := range keys {
		if len(dedup) == 0 || dedup[len(dedup)-1] != k {
			dedup = append(dedup, k)
		}
	}
	keys = dedup

	acquired := make([]dentryKey, 0, len(keys))
	release := func(held []dentryKey) {
		if len(held) == 0 {
			return
		}
		chans := make([]chan struct{}, 0, len(held))
		w.mu.Lock()
		for _, k := range held {
			if ch, ok := w.nsBusy[k]; ok {
				delete(w.nsBusy, k)
				chans = append(chans, ch)
			}
		}
		w.mu.Unlock()
		for _, ch := range chans {
			close(ch)
		}
	}

	for _, k := range keys {
		for {
			w.mu.Lock()
			if w.nsBusy == nil {
				w.nsBusy = make(map[dentryKey]chan struct{})
			}
			waitCh, busy := w.nsBusy[k]
			if !busy {
				w.nsBusy[k] = make(chan struct{})
				w.mu.Unlock()
				acquired = append(acquired, k)
				break
			}
			w.mu.Unlock()
			if err := waitForChan(ctx, waitCh, w.cfg.commitWaitTimeout()); err != nil {
				release(acquired)
				return nil, err
			}
		}
	}
	return func() { release(acquired) }, nil
}

// syncUnlink performs a synchronous Inner.Unlink fallback and, strictly after
// Inner.Unlink succeeds, drops any remaining dirty buffer / staged WAL for
// realIno if it is still single-linked, closed, and untouched by any concurrent
// Link or Open. A failed Inner.Unlink never discards buffered data.
func (w *FS) syncUnlink(
	ctx context.Context,
	resParent uint64,
	name string,
	realIno uint64,
	linkGenBefore uint64,
) error {
	w.mu.Lock()
	mutTok := w.beginDirectMutLocked(realIno)
	w.mu.Unlock()
	err := w.Inner.Unlink(ctx, resParent, name)
	w.mu.Lock()
	w.endDirectMutLocked(realIno, mutTok, nil)
	if err != nil {
		w.mu.Unlock()
		return err
	}
	if realIno == 0 {
		w.mu.Unlock()
		return nil
	}
	w.recordInodeFlushCommitLocked(realIno)
	canDrop := w.openCounts[realIno] == 0 &&
		w.inFlightOpens[realIno] == 0 &&
		w.inFlightLinks[realIno] == 0 &&
		w.linkGen == linkGenBefore
	buf := w.inodes[realIno]
	w.mu.Unlock()
	if !canDrop || buf == nil {
		return nil
	}

	// Respect lock order: buf.flushMu -> w.mu. Because Inner.Unlink already
	// committed, a timeout or cancellation here must not fail the Unlink call.
	buf.flushWaiters.Add(1)
	lockErr := buf.flushMu.lock(ctx, w.cfg.commitWaitTimeout())
	buf.flushWaiters.Add(-1)
	if lockErr != nil {
		return nil
	}
	var stageFile string
	w.mu.Lock()
	if w.inodes[realIno] == buf &&
		w.openCounts[realIno] == 0 &&
		w.inFlightOpens[realIno] == 0 &&
		w.inFlightLinks[realIno] == 0 &&
		w.linkGen == linkGenBefore {
		stageFile = w.discardBufLocked(realIno, buf)
	}
	w.mu.Unlock()
	buf.flushMu.unlock()
	if stageFile != "" && w.stage != nil {
		w.stage.RemoveFile(stageFile)
	}
	return nil
}

// enqueueAsyncUnlink validates and enqueues an asynchronous unlink in exclusive
// writeback mode. Caller must hold nsBusy[dentryKey{parent: resParent, name: name}].
// Returns (true, nil) when a concurrent deferred create won the race at
// (resParent, name) and the caller should retry the Unlink loop.
func (w *FS) enqueueAsyncUnlink(ctx context.Context, resParent uint64, name string) (bool, error) {
	dk := dentryKey{parent: resParent, name: name}

	w.mu.Lock()
	if _, isPending := w.pendingDentries[dk]; isPending {
		w.mu.Unlock()
		return true, nil
	}
	if _, already := w.pendingUnlinks[dk]; already {
		w.mu.Unlock()
		return false, inofs.ErrNotFound
	}
	linkGenBefore := w.linkGen
	w.mu.Unlock()

	attr, err := w.Inner.Lookup(ctx, resParent, name)
	if err != nil {
		return false, err
	}
	if attr.Kind == inofs.KindDir {
		return false, inofs.ErrIsDir
	}
	if attr.Nlink > 1 {
		// Hardlink: fall back to synchronous Inner.Unlink so Nlink accounting stays exact
		// and buffered data on other live hardlinks is never discarded.
		w.mu.Lock()
		mutTok := w.beginDirectMutLocked(attr.Ino)
		w.mu.Unlock()
		err := w.Inner.Unlink(ctx, resParent, name)
		w.mu.Lock()
		w.endDirectMutLocked(attr.Ino, mutTok, nil)
		if err == nil && attr.Ino != 0 {
			w.recordInodeFlushCommitLocked(attr.Ino)
		}
		w.mu.Unlock()
		return false, err
	}

	var (
		parentNodeID string
		targetNodeID string
		resolverOK   = true
	)
	if w.stage != nil {
		resolver, hasResolver := inofs.As[inofs.NodeIDResolver](w.Inner)
		if !hasResolver {
			resolverOK = false
		} else {
			var parentOK, targetOK bool
			parentNodeID, parentOK = resolver.ResolveNodeID(resParent)
			targetNodeID, targetOK = resolver.ResolveNodeID(attr.Ino)
			if !parentOK || parentNodeID == "" || (attr.Ino != 0 && (!targetOK || targetNodeID == "")) {
				resolverOK = false
			}
		}
	} else if resolver, ok := inofs.As[inofs.NodeIDResolver](w.Inner); ok {
		parentNodeID, _ = resolver.ResolveNodeID(resParent)
		var targetOK bool
		targetNodeID, targetOK = resolver.ResolveNodeID(attr.Ino)
		if attr.Ino != 0 && (!targetOK || targetNodeID == "") {
			resolverOK = false
		}
	}

	maxPending := w.cfg.CommitQueueMaxPending
	var (
		stageFile    string
		oldStageFile string
	)

	// Pre-WAL checks under w.mu avoid creating/deleting WAL files when the
	// inode is open, concurrently linked, missing node IDs, or queue-bounded.
	w.mu.Lock()
	if _, isPending := w.pendingDentries[dk]; isPending {
		w.mu.Unlock()
		return true, nil
	}
	if _, already := w.pendingUnlinks[dk]; already {
		w.mu.Unlock()
		return false, inofs.ErrNotFound
	}
	if attr.Ino != 0 && w.unlinkedInos[attr.Ino] {
		w.mu.Unlock()
		return false, inofs.ErrNotFound
	}
	if (attr.Ino != 0 && (w.openCounts[attr.Ino] > 0 || w.inFlightOpens[attr.Ino] > 0 || w.inFlightLinks[attr.Ino] > 0)) ||
		w.linkGen != linkGenBefore {
		mutTok := w.beginDirectMutLocked(attr.Ino)
		w.mu.Unlock()
		err := w.Inner.Unlink(ctx, resParent, name)
		w.mu.Lock()
		w.endDirectMutLocked(attr.Ino, mutTok, nil)
		if err == nil && attr.Ino != 0 {
			w.recordInodeFlushCommitLocked(attr.Ino)
		}
		w.mu.Unlock()
		return false, err
	}
	if !resolverOK || (maxPending > 0 && w.pendingCountLocked()+w.inFlightUnlinkEnqueues >= maxPending) {
		w.mu.Unlock()
		return false, w.syncUnlink(ctx, resParent, name, attr.Ino, linkGenBefore)
	}

	if w.stage != nil {
		w.inFlightUnlinkEnqueues++
		w.mu.Unlock()

		meta := stageRecordMeta{
			Kind:         stageKindUnlink,
			ParentNodeID: parentNodeID,
			Name:         name,
			NodeID:       targetNodeID,
			OpID:         newStageOpID(),
		}
		var serr error
		stageFile, serr = w.stage.persistStream(meta, nil, !w.cfg.LazyStaging)
		if serr != nil {
			w.mu.Lock()
			w.inFlightUnlinkEnqueues--
			w.mu.Unlock()
			return false, serr
		}

		removeStage := func() {
			if stageFile != "" {
				w.stage.RemoveFile(stageFile)
			}
		}

		w.mu.Lock()
		w.inFlightUnlinkEnqueues--
		if _, isPending := w.pendingDentries[dk]; isPending {
			w.mu.Unlock()
			removeStage()
			return true, nil
		}
		if _, already := w.pendingUnlinks[dk]; already {
			w.mu.Unlock()
			removeStage()
			return false, inofs.ErrNotFound
		}
		if attr.Ino != 0 && w.unlinkedInos[attr.Ino] {
			w.mu.Unlock()
			removeStage()
			return false, inofs.ErrNotFound
		}
		if (attr.Ino != 0 && (w.openCounts[attr.Ino] > 0 || w.inFlightOpens[attr.Ino] > 0 || w.inFlightLinks[attr.Ino] > 0)) ||
			w.linkGen != linkGenBefore {
			mutTok := w.beginDirectMutLocked(attr.Ino)
			w.mu.Unlock()
			removeStage()
			err := w.Inner.Unlink(ctx, resParent, name)
			w.mu.Lock()
			w.endDirectMutLocked(attr.Ino, mutTok, nil)
			if err == nil && attr.Ino != 0 {
				w.recordInodeFlushCommitLocked(attr.Ino)
			}
			w.mu.Unlock()
			return false, err
		}
		if maxPending > 0 && w.pendingCountLocked() >= maxPending {
			w.mu.Unlock()
			removeStage()
			return false, w.syncUnlink(ctx, resParent, name, attr.Ino, linkGenBefore)
		}
	}

	u := &pendingUnlink{
		key:          dk,
		parentIno:    resParent,
		name:         name,
		realIno:      attr.Ino,
		parentNodeID: parentNodeID,
		targetNodeID: targetNodeID,
		stageFile:    stageFile,
	}
	w.pendingUnlinks[dk] = u
	w.pendingUnlinkOrder = append(w.pendingUnlinkOrder, u)
	w.pendingParentUnlink[resParent]++
	if attr.Ino != 0 {
		w.unlinkedInos[attr.Ino] = true
		w.deleteOpenAttrLocked(attr.Ino)
		w.recordDirectMutLocked(attr.Ino)
		w.recordInodeFlushCommitLocked(attr.Ino)
	}
	w.syncInoPinLocked(resParent)

	if attr.Ino != 0 {
		if buf := w.inodes[attr.Ino]; buf != nil && !buf.hasInFlightFlush() && !buf.streamingActive {
			oldStageFile = w.discardBufLocked(attr.Ino, buf)
		}
	}
	w.mu.Unlock()

	// Remove any superseded data WAL STRICTLY AFTER stageKindUnlink WAL is committed.
	if oldStageFile != "" && w.stage != nil {
		w.stage.RemoveFile(oldStageFile)
	}
	w.wakeWorkers()
	return false, nil
}

// dispatchPendingUnlinks dispatches ready pending unlinks concurrently via
// w.bgUploadSem up to UploadConcurrency with no debounce delay.
func (w *FS) dispatchPendingUnlinks(bgCtx context.Context, now time.Time) {
	w.mu.Lock()
	if len(w.pendingUnlinks) == 0 {
		w.pendingUnlinkOrder = nil
		w.mu.Unlock()
		return
	}
	var ready []*pendingUnlink
	compacted := w.pendingUnlinkOrder[:0]
	for _, u := range w.pendingUnlinkOrder {
		cur, ok := w.pendingUnlinks[u.key]
		if !ok || cur != u {
			continue
		}
		compacted = append(compacted, u)
		if u.inFlight {
			continue
		}
		if !u.retryAfter.IsZero() && now.Before(u.retryAfter) {
			continue
		}
		ready = append(ready, u)
	}
	clear(w.pendingUnlinkOrder[len(compacted):])
	if len(compacted) == 0 {
		w.pendingUnlinkOrder = nil
	} else {
		w.pendingUnlinkOrder = compacted
	}
	w.mu.Unlock()

	for _, u := range ready {
		if bgCtx.Err() != nil {
			return
		}
		select {
		case w.bgUploadSem <- struct{}{}:
		default:
			return
		}
		w.mu.Lock()
		cur, ok := w.pendingUnlinks[u.key]
		if !ok || cur != u || u.inFlight || (!u.retryAfter.IsZero() && now.Before(u.retryAfter)) {
			w.mu.Unlock()
			<-w.bgUploadSem
			continue
		}
		u.inFlight = true
		u.lastErr = nil
		u.attemptDone = make(chan struct{})
		w.mu.Unlock()

		w.bgWG.Add(1)
		go func(u *pendingUnlink) {
			var err error
			defer func() {
				<-w.bgUploadSem
				w.bgWG.Done()
				if err == nil {
					w.wakeWorkers()
				}
			}()
			err = w.executePendingUnlink(bgCtx, u, 0)
		}(u)
	}
}

// executePendingUnlink executes a previously claimed pendingUnlink (caller set
// u.inFlight = true and allocated u.attemptDone under w.mu).
// Strictly respects lock ordering: drainMu -> buf.flushMu -> buf.stageMu -> w.mu.
func (w *FS) executePendingUnlink(ctx context.Context, u *pendingUnlink, waitTimeout time.Duration) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		w.finishPendingUnlinkFailure(u, ctxErr, false)
		return ctxErr
	}

	if u.realIno != 0 {
		w.mu.Lock()
		buf := w.inodes[u.realIno]
		w.mu.Unlock()
		if buf != nil {
			buf.flushWaiters.Add(1)
			lockErr := buf.flushMu.lock(ctx, waitTimeout)
			buf.flushWaiters.Add(-1)
			if lockErr != nil {
				w.finishPendingUnlinkFailure(u, lockErr, false)
				return lockErr
			}
			w.dropUnlinkedBuf(u.realIno, buf)
			buf.flushMu.unlock()
		}
	}

	w.inFlightOps.Add(1)
	w.cfg.Perf.RecordCommitEnqueue()
	err := w.Inner.Unlink(ctx, u.parentIno, u.name)
	w.inFlightOps.Add(-1)
	if errors.Is(err, inofs.ErrNotFound) {
		err = nil
	}
	if err != nil {
		w.finishPendingUnlinkFailure(u, err, true)
		return err
	}

	if u.stageFile != "" && w.stage != nil {
		w.stage.RemoveFile(u.stageFile)
	}

	w.mu.Lock()
	if cur, ok := w.pendingUnlinks[u.key]; ok && cur == u {
		delete(w.pendingUnlinks, u.key)
		w.retirePendingUnlinkOrderLocked(u)
		if c := w.pendingParentUnlink[u.parentIno]; c <= 1 {
			delete(w.pendingParentUnlink, u.parentIno)
		} else {
			w.pendingParentUnlink[u.parentIno] = c - 1
		}
		if u.realIno != 0 {
			delete(w.unlinkedInos, u.realIno)
			w.deleteOpenAttrLocked(u.realIno)
			w.recordDirectMutLocked(u.realIno)
			w.recordInodeFlushCommitLocked(u.realIno)
		}
		w.syncInoPinLocked(u.parentIno)
	}
	u.inFlight = false
	u.lastErr = nil
	attemptDone := u.attemptDone
	u.attemptDone = nil
	w.mu.Unlock()

	w.completedOps.Add(1)
	w.cfg.Perf.RecordCommitSuccess()
	if attemptDone != nil {
		close(attemptDone)
	}
	return nil
}

func (w *FS) finishPendingUnlinkFailure(u *pendingUnlink, err error, countOp bool) {
	if countOp {
		w.failedOps.Add(1)
		w.recordCommitErr(err)
	}
	w.mu.Lock()
	u.inFlight = false
	u.lastErr = err
	if countOp {
		u.failCount++
		u.retryAfter = time.Now().Add(streamBackoffDuration(u.failCount))
	}
	attemptDone := u.attemptDone
	u.attemptDone = nil
	w.mu.Unlock()
	if attemptDone != nil {
		close(attemptDone)
	}
}

// waitPendingUnlinkKey ensures any pending async unlink on (parentIno, name)
// completes on Inner before a recreating or renaming namespace operation proceeds.
func (w *FS) waitPendingUnlinkKey(ctx context.Context, parentIno uint64, name string, waitTimeout time.Duration) error {
	dk := dentryKey{parent: parentIno, name: name}
	for {
		w.mu.Lock()
		u, ok := w.pendingUnlinks[dk]
		if !ok {
			w.mu.Unlock()
			return nil
		}
		if u.inFlight {
			waitCh := u.attemptDone
			w.mu.Unlock()
			if err := waitForChan(ctx, waitCh, waitTimeout); err != nil {
				return err
			}
			w.mu.Lock()
			cur, stillPresent := w.pendingUnlinks[dk]
			if !stillPresent || cur != u {
				w.mu.Unlock()
				return nil
			}
			if !u.inFlight && u.lastErr != nil {
				err := u.lastErr
				w.mu.Unlock()
				return err
			}
			w.mu.Unlock()
			continue
		}
		u.inFlight = true
		u.lastErr = nil
		u.attemptDone = make(chan struct{})
		w.mu.Unlock()

		return w.executePendingUnlink(ctx, u, waitTimeout)
	}
}

// flushPendingUnlinksForDir concurrently flushes all pending async unlinks
// inside dirIno up to UploadConcurrency.
func (w *FS) flushPendingUnlinksForDir(ctx context.Context, dirIno uint64, waitTimeout time.Duration) error {
	return w.flushPendingUnlinks(ctx, dirIno, true, waitTimeout)
}

// flushAllPendingUnlinks concurrently flushes all pending async unlinks across
// the filesystem up to UploadConcurrency.
func (w *FS) flushAllPendingUnlinks(ctx context.Context) error {
	return w.flushPendingUnlinks(ctx, 0, false, 0)
}

func (w *FS) flushPendingUnlinks(
	ctx context.Context,
	filterDir uint64,
	hasDirFilter bool,
	waitTimeout time.Duration,
) error {
	type waitItem struct {
		u  *pendingUnlink
		ch chan struct{}
	}

	for {
		w.mu.Lock()
		if len(w.pendingUnlinks) == 0 || (hasDirFilter && w.pendingParentUnlink[filterDir] == 0) {
			w.mu.Unlock()
			return nil
		}

		var (
			toRun  []*pendingUnlink
			toWait []waitItem
		)
		for _, u := range w.pendingUnlinks {
			if hasDirFilter && u.parentIno != filterDir {
				continue
			}
			if u.inFlight {
				toWait = append(toWait, waitItem{u: u, ch: u.attemptDone})
				continue
			}
			u.inFlight = true
			u.lastErr = nil
			u.attemptDone = make(chan struct{})
			toRun = append(toRun, u)
		}
		w.mu.Unlock()

		if len(toRun) == 0 && len(toWait) == 0 {
			return nil
		}

		var (
			wg       sync.WaitGroup
			errMu    sync.Mutex
			firstErr error
		)
		recordErr := func(err error) {
			if err == nil {
				return
			}
			errMu.Lock()
			if firstErr == nil {
				firstErr = err
			}
			errMu.Unlock()
		}

		if len(toRun) > 0 {
			workers := min(max(1, w.cfg.UploadConcurrency), len(toRun))
			jobs := make(chan *pendingUnlink, len(toRun))
			for _, u := range toRun {
				jobs <- u
			}
			close(jobs)

			for range workers {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for u := range jobs {
						if err := w.executePendingUnlink(ctx, u, waitTimeout); err != nil {
							recordErr(err)
						}
					}
				}()
			}
		}

		for _, item := range toWait {
			if err := waitForChan(ctx, item.ch, waitTimeout); err != nil {
				recordErr(err)
				break
			}
			w.mu.Lock()
			if cur, stillPresent := w.pendingUnlinks[item.u.key]; stillPresent && cur == item.u && !item.u.inFlight && item.u.lastErr != nil {
				recordErr(item.u.lastErr)
			}
			w.mu.Unlock()
		}

		wg.Wait()
		if firstErr != nil {
			return firstErr
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
	}
}
