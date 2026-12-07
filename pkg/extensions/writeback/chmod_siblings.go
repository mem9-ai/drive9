package writeback

import (
	"context"
	"errors"
	"fmt"
	"syscall"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
)

func (w *Writeback) lockChmodTargetPair(ctx context.Context, pathA, pathB string) (func(), error) {
	if pathA == pathB || pathB == "" {
		return w.lockChmodTarget(ctx, pathA)
	}
	if pathA == "" {
		return w.lockChmodTarget(ctx, pathB)
	}
	first, second := pathA, pathB
	if second < first {
		first, second = second, first
	}
	var rel1, rel2 func()
	if w.wbCache != nil && w.uploader != nil {
		var err error
		rel1, err = w.uploader.acquirePathContext(ctx, first)
		if err != nil {
			return nil, fs.StatusErrorOf(gofuse.EAGAIN)
		}
		rel2, err = w.uploader.acquirePathContext(ctx, second)
		if err != nil {
			rel1()
			return nil, fs.StatusErrorOf(gofuse.EAGAIN)
		}
	}
	lock1 := w.pathLocks.forPath(first)
	select {
	case lock1 <- struct{}{}:
	case <-ctx.Done():
		if rel2 != nil {
			rel2()
		}
		if rel1 != nil {
			rel1()
		}
		return nil, fs.StatusErrorOf(gofuse.EAGAIN)
	}
	lock2 := w.pathLocks.forPath(second)
	select {
	case lock2 <- struct{}{}:
	case <-ctx.Done():
		lock1.unlock()
		if rel2 != nil {
			rel2()
		}
		if rel1 != nil {
			rel1()
		}
		return nil, fs.StatusErrorOf(gofuse.EAGAIN)
	}
	unlock := func() {
		lock2.unlock()
		lock1.unlock()
		if rel2 != nil {
			rel2()
		}
		if rel1 != nil {
			rel1()
		}
	}
	if ctx.Err() != nil {
		unlock()
		return nil, fs.StatusErrorOf(gofuse.EAGAIN)
	}
	return unlock, nil
}

func postCommitTerminalErr(path string, unknown bool) error {
	cause := staging.ErrPendingConflict
	if unknown {
		cause = errors.Join(cause, staging.ErrModeUpdateOutcomeUnknown)
	}
	return fmt.Errorf("%w: %s: %w", errCommitTerminalRecovered, path, cause)
}

func (w *Writeback) modeOutcomeUnknownError(path string) error {
	if w == nil || path == "" {
		return nil
	}
	if w.opts.Staging != nil && w.opts.Staging.Pending != nil {
		if meta, ok := w.opts.Staging.Pending.GetMeta(path); ok && meta != nil && meta.ModeOutcomeUnknown {
			return postCommitTerminalErr(path, true)
		}
	}
	if w.wbCache != nil {
		if meta, ok := w.wbCache.GetMeta(path); ok && meta != nil && meta.ModeOutcomeUnknown {
			return postCommitTerminalErr(path, true)
		}
		if w.wbCache.HasUnattributableLoss(path) {
			return postCommitTerminalErr(path, true)
		}
	}
	return nil
}

func (h *bufferingHandle) hasUncommittedWriteLocked() bool {
	return h.dirty || h.isNew || (!h.landed && h.trunc)
}

func (h *bufferingHandle) canBypassPendingConflictForChmod(path string) bool {
	if h == nil || h.w == nil || path == "" {
		return false
	}
	meta, track := h.w.pendingMetaTrack(path)
	if meta == nil || meta.ModeOutcomeUnknown || meta.Kind != staging.PendingConflict {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.hasUncommittedWriteLocked() {
		return h.containsPendingPayloadLocked(meta, track)
	}
	if track == pendingGenQueue && h.landed && h.postCommitSupersedesGen != 0 {
		originGen := h.supersededQueueOriginGen
		if originGen == 0 {
			originGen = h.postCommitSupersedesGen
		}
		return meta.SupersededByQueueGen(h.postCommitSupersedesGen, originGen)
	}
	return false
}

func (h *bufferingHandle) pathTerminalFailureForChmod(path string, settledDataSeq uint64) error {
	if h == nil || h.w == nil {
		return nil
	}
	w := h.w
	if w.wbCache != nil {
		if err := w.wbCache.ViewLoss(path); err != nil {
			return fmt.Errorf("%w: %w", errCommitTerminalRecovered, err)
		}
		if !w.isLedgerOwned(path) {
			if meta, ok := w.wbCache.GetMeta(path); ok && meta != nil {
				if meta.ModeOutcomeUnknown {
					return postCommitTerminalErr(path, true)
				}
				if meta.Kind == staging.PendingConflict {
					h.mu.Lock()
					contained := h.hasUncommittedWriteLocked() && h.containsPendingPayloadLocked(meta, pendingGenCache)
					h.mu.Unlock()
					if !contained {
						return postCommitTerminalErr(path, false)
					}
				}
			}
		}
	}
	if w.opts.Staging != nil && w.opts.Staging.Pending != nil && w.isLedgerOwned(path) {
		if meta, ok := w.opts.Staging.Pending.GetMeta(path); ok && meta != nil {
			if meta.ModeOutcomeUnknown {
				return postCommitTerminalErr(path, true)
			}
			if meta.Kind == staging.PendingConflict {
				h.mu.Lock()
				contained := h.hasUncommittedWriteLocked() && h.containsPendingPayloadLocked(meta, pendingGenQueue)
				supGen := h.postCommitSupersedesGen
				originGen := h.supersededQueueOriginGen
				if originGen == 0 {
					originGen = supGen
				}
				h.mu.Unlock()
				if !contained && (supGen == 0 || !meta.SupersededByQueueGen(supGen, originGen)) {
					return postCommitTerminalErr(path, false)
				}
			}
		}
	}
	if w.queue != nil {
		if err := w.queue.InMemoryTerminalFailureAfterSeq(path, settledDataSeq); err != nil {
			return err
		}
	}
	return nil
}

func (h *bufferingHandle) hasUnlandedCacheObligationLocked() bool {
	return h.stagedToCache ||
		(h.adoptedModeSource == pendingGenCache && (h.adoptedModePutGen != 0 || h.adoptedModeOriginGen != 0)) ||
		(h.supersededPendingSource == pendingGenCache && h.supersededPendingGen != 0) ||
		len(h.cacheAncestorGens) > 0
}

func errFencedPostCommitMode() error {
	return fs.StatusErrorOf(gofuse.Status(syscall.EIO))
}

func (h *bufferingHandle) checkFencedPostCommitModeLocked(syncCacheUpload bool) (bool, error) {
	if !h.ambiguousRenameFence {
		return false, nil
	}
	unsettled := !h.releasing || syncCacheUpload || h.dirty || h.hasPendingMode || h.stagedToCache ||
		h.hasUnlandedCacheObligationLocked() || h.postCommitFailureSeq != 0 || h.postCommitSupersedesGen != 0
	if unsettled {
		return true, fs.StatusErrorOf(gofuse.Status(syscall.EIO))
	}
	return true, nil
}

func (h *bufferingHandle) fencedPostCommitReconcileErr(snap postCommitModeSnap, detachCtx bool) (bool, error) {
	h.mu.Lock()
	if !h.ambiguousRenameFence {
		h.mu.Unlock()
		return false, nil
	}
	if h.unlinked {
		h.mu.Unlock()
		return true, nil
	}
	unsettled := !h.releasing || !detachCtx || h.dirty || h.hasPendingMode || h.stagedToCache ||
		h.hasUnlandedCacheObligationLocked() || h.postCommitFailureSeq != 0 || h.postCommitSupersedesGen != 0 ||
		snap.hasCommitMode || snap.hasInherited || snap.inheritedPutGen != 0 || snap.shadowedPutGen != 0 ||
		snap.failureSeq != 0 || snap.supersedesQueueGen != 0
	h.mu.Unlock()
	if unsettled {
		return true, fs.StatusErrorOf(gofuse.Status(syscall.EIO))
	}
	return true, nil
}

func (h *bufferingHandle) matchesPendingChmodMeta(meta *staging.WriteBackMeta) bool {
	if h == nil || meta == nil || meta.Kind != staging.PendingChmod {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.isLinkedActiveLocked() {
		return false
	}
	if h.containsPendingPayloadLocked(meta, pendingGenCache) {
		return true
	}
	if h.adoptedModeSource == pendingGenCache && (meta.MatchesPayloadGen(h.adoptedModePutGen) || meta.MatchesPayloadGen(h.adoptedModeOriginGen) ||
		cacheGenInList(meta.CacheAncestorGens, h.adoptedModePutGen) ||
		(h.adoptedModeOriginGen != 0 && cacheGenInList(meta.CacheAncestorGens, h.adoptedModeOriginGen))) {
		return true
	}
	return !h.isNew && h.compatibleCacheMetaLocked(meta)
}

func (h *bufferingHandle) buildPendingChmodRetrySnap(curPath string, meta *staging.WriteBackMeta, curModeSeq, memFailureSeq, memSupersedesGen uint64, memLandedRev int64) postCommitModeSnap {
	var failureSeq uint64
	if h.w.queue != nil {
		failureSeq = h.w.queue.PathTerminalFailureSeq(curPath)
	}
	if memFailureSeq > failureSeq {
		failureSeq = memFailureSeq
	}
	supersedesGen := meta.SupersedesPendingGen
	if memSupersedesGen > supersedesGen {
		supersedesGen = memSupersedesGen
	}
	landedRev := meta.LandedRev
	if landedRev == 0 {
		landedRev = memLandedRev
	}
	return postCommitModeSnap{
		commitPath:            curPath,
		inheritedTrack:        pendingGenCache,
		inheritedPutGen:       meta.PutGen(),
		inheritedOriginPutGen: meta.OriginPutGen(),
		inheritedGen:          meta.Generation,
		inheritedModeGen:      meta.ModeGeneration,
		inheritedMode:         meta.Mode,
		hasInherited:          meta.HasMode,
		origModeSeq:           curModeSeq,
		supersedesQueueGen:    supersedesGen,
		failureSeq:            failureSeq,
		landedRev:             landedRev,
	}
}

func (h *bufferingHandle) matchesCacheObligation(meta *staging.WriteBackMeta) bool {
	if h == nil || meta == nil {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.isLinkedActiveLocked() {
		return false
	}
	if h.containsPendingPayloadLocked(meta, pendingGenCache) {
		return true
	}
	if h.stagedToCache && h.compatibleCacheMetaLocked(meta) {
		return true
	}
	if h.adoptedModeSource == pendingGenCache && (meta.MatchesPayloadGen(h.adoptedModePutGen) || meta.MatchesPayloadGen(h.adoptedModeOriginGen) ||
		cacheGenInList(meta.CacheAncestorGens, h.adoptedModePutGen) ||
		(h.adoptedModeOriginGen != 0 && cacheGenInList(meta.CacheAncestorGens, h.adoptedModeOriginGen))) {
		return true
	}
	return cacheGenInList(h.cacheAncestorGens, meta.PutGen()) || cacheGenInList(h.cacheAncestorGens, meta.OriginPutGen())
}

func (h *bufferingHandle) needsSyncCacheSettlement(path string) bool {
	if h == nil || h.w == nil || h.w.wbCache == nil || path == "" || h.w.isLedgerOwned(path) {
		return false
	}
	meta, ok := h.w.wbCache.GetMeta(path)
	if !ok || meta == nil {
		return false
	}
	if meta.Kind == staging.PendingChmod {
		return h.matchesPendingChmodMeta(meta)
	}
	return h.matchesCacheObligation(meta)
}

func (w *Writeback) collectSiblingHandles(objGen uint64, modePath string, src *bufferingHandle) ([]*bufferingHandle, []string) {
	if w == nil || (objGen == 0 && modePath == "") {
		return nil, nil
	}
	var aliasPaths []string
	if modePath != "" {
		var hintIno uint64
		if src != nil {
			hintIno = w.inoOf(src)
		}
		aliasPaths = w.inodeAliasPaths(w.fileInoOf(modePath, hintIno, src != nil), modePath)
	}
	w.regMu.Lock()
	seen := make(map[*bufferingHandle]struct{})
	var siblings []*bufferingHandle
	add := func(sib *bufferingHandle) {
		if sib == nil || sib == src {
			return
		}
		if _, dup := seen[sib]; dup {
			return
		}
		seen[sib] = struct{}{}
		siblings = append(siblings, sib)
	}
	if objGen != 0 {
		for sib := range w.liveByObj[objGen] {
			add(sib)
		}
	}
	for _, p := range aliasPaths {
		for sib := range w.liveByPath[p] {
			add(sib)
		}
	}
	w.regMu.Unlock()
	return siblings, aliasPaths
}

func pathInList(p string, paths []string) bool {
	for _, ap := range paths {
		if ap == p {
			return true
		}
	}
	return false
}

func (w *Writeback) propagateSiblingDeferredMode(objGen uint64, modePath string, src *bufferingHandle, mode uint32, settledOrPending bool) {
	w.propagateSiblingDeferredModeWithMeta(objGen, modePath, src, mode, settledOrPending, nil, pendingGenNone)
}

func (w *Writeback) propagateSiblingDeferredModeWithMeta(objGen uint64, modePath string, src *bufferingHandle, mode uint32, settledOrPending bool, meta *staging.WriteBackMeta, metaSource pendingGenSource) {
	var matchOrigin staging.OriginProvenance
	hasMatchOrigin := false
	if src != nil {
		matchOrigin = src.originProvenance()
		hasMatchOrigin = !isUnstampedOrigin(matchOrigin)
	} else if meta != nil {
		matchOrigin = meta.Origin()
		hasMatchOrigin = !isUnstampedOrigin(matchOrigin)
	}
	siblings, aliasPaths := w.collectSiblingHandles(objGen, modePath, src)
	for _, sib := range siblings {
		sib.mu.Lock()
		sameObj := objGen != 0 && sib.objGen == objGen
		samePath := !sameObj && (objGen == 0 || sib.objGen == 0) && pathInList(sib.path, aliasPaths) &&
			(!hasMatchOrigin || sib.compatibleOriginLocked(matchOrigin, 0))
		if (sameObj || samePath) && !sib.unlinked && !sib.ambiguousRenameFence && sib.extent == nil && sib.isWritableCapableLocked() {
			clean := !sib.dirty && (sib.landed || (!sib.isNew && !sib.trunc))
			if settledOrPending && clean {
				sib.modeSeq++
				sib.pendingMode, sib.hasPendingMode = 0, false
				sib.noteSettledModeSeqLocked(sib.modeSeq)
				if meta != nil && meta.PutGen() != 0 {
					sib.adoptedModePutGen = meta.PutGen()
					sib.adoptedModeOriginGen = meta.OriginPutGen()
					sib.adoptedModeGen = meta.ModeGeneration
					sib.adoptedModeSource = metaSource
				} else {
					sib.adoptedModePutGen, sib.adoptedModeOriginGen, sib.adoptedModeGen, sib.adoptedModeSource = 0, 0, 0, pendingGenNone
				}
			} else if !sib.closed && (!clean || sameObj || sib.hasPendingMode) {
				sib.modeSeq++
				sib.pendingMode, sib.hasPendingMode = mode, true
				if meta != nil && meta.PutGen() != 0 {
					sib.adoptedModePutGen = meta.PutGen()
					sib.adoptedModeOriginGen = meta.OriginPutGen()
					sib.adoptedModeGen = meta.ModeGeneration
					sib.adoptedModeSource = metaSource
				} else {
					sib.adoptedModePutGen, sib.adoptedModeOriginGen, sib.adoptedModeGen, sib.adoptedModeSource = 0, 0, 0, pendingGenNone
				}
			}
		}
		sib.mu.Unlock()
	}
}

func (w *Writeback) clearCleanSiblingPendingMode(objGen uint64, modePath string, src *bufferingHandle) {
	var matchOrigin staging.OriginProvenance
	hasMatchOrigin := false
	if src != nil {
		matchOrigin = src.originProvenance()
		hasMatchOrigin = !isUnstampedOrigin(matchOrigin)
	}
	siblings, aliasPaths := w.collectSiblingHandles(objGen, modePath, src)
	for _, sib := range siblings {
		sib.mu.Lock()
		sameObj := objGen != 0 && sib.objGen == objGen
		samePath := !sameObj && (objGen == 0 || sib.objGen == 0) && pathInList(sib.path, aliasPaths) &&
			(!hasMatchOrigin || sib.compatibleOriginLocked(matchOrigin, 0))
		if (sameObj || samePath) && !sib.unlinked && !sib.ambiguousRenameFence && sib.extent == nil &&
			!sib.dirty && (sib.landed || (!sib.isNew && !sib.trunc)) {
			sib.pendingMode, sib.hasPendingMode = 0, false
			sib.noteSettledModeSeqLocked(sib.modeSeq)
		}
		sib.mu.Unlock()
	}
}

func (w *Writeback) acknowledgeObjGenStageWithMode(
	objGen, putGen uint64,
	source pendingGenSource,
	hasMode bool,
	stagedMode uint32,
	modeGen uint64,
	isNew, modeMatches bool,
	exclude *bufferingHandle,
) {
	if w == nil || objGen == 0 || putGen == 0 {
		return
	}
	w.regMu.Lock()
	siblings := make([]*bufferingHandle, 0, len(w.liveByObj[objGen]))
	for h := range w.liveByObj[objGen] {
		if h != exclude {
			siblings = append(siblings, h)
		}
	}
	w.regMu.Unlock()
	for _, sib := range siblings {
		sib.mu.Lock()
		if !sib.unlinked && !sib.closed {
			if !sib.appendParticipant() {
				if source == pendingGenCache {
					sib.cacheAncestorGens = mergeCacheAncestorGens(sib.cacheAncestorGens, putGen)
				} else if source == pendingGenQueue && putGen > sib.supersededQueueGen {
					sib.supersededQueueGen = putGen
					sib.supersededQueueOriginGen = putGen
				}
			}
			carriesMode := hasMode || isNew
			absorbed := !sib.hasPendingMode ||
				(hasMode && sib.pendingMode == stagedMode&0o7777) ||
				(!hasMode && isNew && sib.modeSeq == 0 && sib.adoptedModePutGen == 0 && (sib.pendingMode == defaultRegularFileMode || sib.pendingMode == 0))
			if modeMatches && carriesMode && absorbed && !sib.dirty && sib.isWritableCapableLocked() &&
				(sib.landed || (!sib.isNew && !sib.trunc)) && (hasMode || sib.adoptedModePutGen == 0) {
				sib.pendingMode, sib.hasPendingMode = 0, false
				sib.noteSettledModeSeqLocked(sib.modeSeq)
				sib.adoptedModePutGen = putGen
				sib.adoptedModeOriginGen = putGen
				sib.adoptedModeGen = modeGen
				sib.adoptedModeSource = source
			}
		}
		sib.mu.Unlock()
	}
}

func (h *bufferingHandle) scheduleDetachedPostCommitReconcile(landedSize int64, snap postCommitModeSnap) {
	if h == nil || h.w == nil {
		return
	}
	stopCh, doneMount, ok := h.w.beginPostCommitReconcile()
	if !ok {
		return
	}
	h.mu.Lock()
	if h.postCommitActive == 0 {
		h.postCommitIdle = make(chan struct{})
	}
	h.postCommitActive++
	h.mu.Unlock()
	go func() {
		defer func() {
			var cleanup func()
			h.mu.Lock()
			h.postCommitActive--
			if h.postCommitActive == 0 {
				if h.postCommitIdle != nil {
					close(h.postCommitIdle)
					h.postCommitIdle = nil
				}
				if h.postCommitCleanup != nil {
					h.closed = true
					cleanup = h.postCommitCleanup
					h.postCommitCleanup = nil
				}
			}
			h.mu.Unlock()
			if cleanup != nil {
				cleanup()
			}
			doneMount()
		}()
		bgCtx, cancel := context.WithTimeout(context.Background(), releaseTimeout(landedSize))
		defer cancel()
		stopDone := make(chan struct{})
		go func() {
			select {
			case <-stopCh:
				cancel()
			case <-stopDone:
			}
		}()
		defer close(stopDone)
		h.inlineCommitMu.Lock()
		defer h.inlineCommitMu.Unlock()
		_ = h.reconcilePostCommitMode(bgCtx, landedSize, snap, false)
	}()
}

func (h *bufferingHandle) deferCloseUntilDetachedDone(cleanup func()) bool {
	if h == nil || cleanup == nil {
		return false
	}
	h.mu.Lock()
	if h.postCommitActive > 0 {
		prev := h.postCommitCleanup
		h.postCommitCleanup = func() {
			if prev != nil {
				prev()
			}
			cleanup()
		}
		h.mu.Unlock()
		return true
	}
	h.mu.Unlock()
	return false
}

func (h *bufferingHandle) hasDetachedPostCommit() bool {
	if h == nil {
		return false
	}
	h.mu.Lock()
	active := h.postCommitActive > 0
	h.mu.Unlock()
	return active
}

func (h *bufferingHandle) waitPostCommitReconcile(ctx context.Context) error {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	idle := h.postCommitIdle
	active := h.postCommitActive
	h.mu.Unlock()
	if active == 0 || idle == nil {
		return nil
	}
	select {
	case <-idle:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (h *bufferingHandle) lockInlineCommitAfterDetached(waitCtx context.Context) error {
	for {
		if err := h.waitPostCommitReconcile(waitCtx); err != nil {
			return err
		}
		h.inlineCommitMu.Lock()
		if !h.hasDetachedPostCommit() {
			return nil
		}
		h.inlineCommitMu.Unlock()
	}
}
