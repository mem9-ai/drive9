package writeback

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* Flush Engine, Batch Materialization, Debounce, Drain and Background Workers */

func (w *FS) bgLoop(bgCtx context.Context) {
	defer w.bgWG.Done()
	ticker := time.NewTicker(w.cfg.FlushInterval)
	defer ticker.Stop()

	var (
		debounceTimer *time.Timer
		debounceCh    <-chan time.Time
	)
	stopDebounceTimer := func() {
		if debounceTimer == nil {
			return
		}
		if !debounceTimer.Stop() {
			select {
			case <-debounceTimer.C:
			default:
			}
		}
		debounceCh = nil
	}
	defer stopDebounceTimer()

	for {
		select {
		case <-bgCtx.Done():
			return
		case <-w.bgWake:
		case <-debounceCh:
			debounceCh = nil
		case <-ticker.C:
		}
		if bgCtx.Err() != nil {
			return
		}
		w.dispatchBGWork(bgCtx)

		if w.cfg.FlushDebounce > 0 {
			if delay, waiting := w.nextDebounceDelay(time.Now()); waiting {
				stopDebounceTimer()
				if delay < time.Millisecond {
					delay = time.Millisecond
				}
				if debounceTimer == nil {
					debounceTimer = time.NewTimer(delay)
				} else {
					debounceTimer.Reset(delay)
				}
				debounceCh = debounceTimer.C
			} else {
				stopDebounceTimer()
			}
		}
	}
}

func (w *FS) dispatchBGWork(bgCtx context.Context) {
	now := time.Now()
	spillPressure := w.spill != nil && w.spill.HasWaiters()

	// Dispatch temp create batches without blocking dirty-inode uploads.
	// Use parallel batch slots only when there are multiple full batches ready
	// so small bursts still coalesce cleanly into a single BatchCreate RPC.
	if ready := w.countReadyTempNodes(now, spillPressure); ready > 0 {
		slots := 1
		if w.cfg.MaxBatchCreates > 0 && ready >= w.cfg.MaxBatchCreates {
			slots = min(cap(w.bgBatchSem), (ready+w.cfg.MaxBatchCreates-1)/w.cfg.MaxBatchCreates)
		}
	batchDispatch:
		for range slots {
			select {
			case w.bgBatchSem <- struct{}{}:
				w.bgWG.Add(1)
				go func() {
					var err error
					defer func() {
						<-w.bgBatchSem
						w.bgWG.Done()
						if err == nil {
							w.wakeWorkers()
						}
					}()
					err = w.flushTempBatch(bgCtx, w.cfg.MaxBatchCreates, !spillPressure)
				}()
			default:
				break batchDispatch
			}
		}
	}

	// Dispatch pending async unlinks immediately (no debounce) up to UploadConcurrency.
	w.dispatchPendingUnlinks(bgCtx, now)

	// Dispatch ready dirty inodes up to UploadConcurrency without blocking bgLoop.
	// Under spill backpressure, bypass FlushDebounce and streamReady deferral
	// and prioritize spilled inodes first so frozen spill files drain quickly.
	w.mu.Lock()
	type dirtyCandidate struct {
		ino     uint64
		buf     *inodeBuf
		spilled bool
	}
	var spilledCandidates, otherCandidates []dirtyCandidate
	for ino, buf := range w.inodes {
		if IsTempIno(ino) || w.unlinkedInos[ino] || !buf.hasPendingFlush() {
			continue
		}
		isSpilled := buf.activeSpill != nil || buf.intervals.hasSpilled() || buf.inFlight.hasSpilled()
		if !spillPressure {
			if w.cfg.streamingEnabled() && buf.streamReady && buf.streamBackoffUntil.IsZero() && !buf.bypassDebounce {
				continue
			}
			if !buf.isReadyForBGFlush(now, w.cfg.FlushDebounce, w.cfg.SpillThresholdBytes) {
				continue
			}
		}
		cand := dirtyCandidate{ino: ino, buf: buf, spilled: isSpilled}
		if isSpilled {
			spilledCandidates = append(spilledCandidates, cand)
		} else {
			otherCandidates = append(otherCandidates, cand)
		}
	}
	w.mu.Unlock()

	candidates := append(spilledCandidates, otherCandidates...)

	for _, c := range candidates {
		if bgCtx.Err() != nil {
			return
		}
		if !c.buf.flushMu.tryLock() {
			continue
		}
		select {
		case w.bgUploadSem <- struct{}{}:
		default:
			c.buf.flushMu.unlock()
			return
		}
		w.bgWG.Add(1)
		go func(ino uint64, buf *inodeBuf) {
			var err error
			defer func() {
				buf.flushMu.unlock()
				<-w.bgUploadSem
				if w.cfg.streamingEnabled() {
					w.mu.Lock()
					reStream := buf.streamReady
					w.mu.Unlock()
					if reStream {
						w.wakeStreaming()
					}
				}
				w.bgWG.Done()
				if err == nil {
					w.wakeWorkers()
				}
			}()
			err = w.flushLockedBuf(bgCtx, ino, buf)
		}(c.ino, c.buf)
	}
}

func (w *FS) countReadyTempNodes(now time.Time, bypassDebounce bool) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	count := 0
	for tempIno := range w.tempNodes {
		if _, busy := w.inFlightCreates[tempIno]; busy {
			continue
		}
		if bypassDebounce {
			count++
			continue
		}
		buf := w.inodes[tempIno]
		if buf != nil && w.cfg.streamingEnabled() && buf.streamReady && buf.streamBackoffUntil.IsZero() && !buf.bypassDebounce {
			continue
		}
		if buf == nil || buf.isReadyForBGFlush(now, w.cfg.FlushDebounce, w.cfg.SpillThresholdBytes) {
			count++
		}
	}
	return count
}

func (w *FS) nextDebounceDelay(now time.Time) (time.Duration, bool) {
	debounce := w.cfg.FlushDebounce
	if debounce <= 0 {
		return 0, false
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	var (
		minRem time.Duration
		found  bool
	)
	checkBuf := func(buf *inodeBuf) {
		if buf == nil || buf.isReadyForBGFlush(now, debounce, w.cfg.SpillThresholdBytes) {
			return
		}
		rem := debounce - now.Sub(buf.lastWriteAt)
		if rem < 0 {
			rem = 0
		}
		if !found || rem < minRem {
			minRem = rem
			found = true
		}
	}
	for tempIno := range w.tempNodes {
		if _, busy := w.inFlightCreates[tempIno]; busy {
			continue
		}
		checkBuf(w.inodes[tempIno])
	}
	for ino, buf := range w.inodes {
		if IsTempIno(ino) || w.unlinkedInos[ino] || !buf.hasPendingFlush() {
			continue
		}
		checkBuf(buf)
	}
	return minRem, found
}

func (w *FS) flushAllTempCreates(ctx context.Context) error {
	for {
		w.mu.Lock()
		remaining := len(w.tempNodes)
		var waitCh chan struct{}
		for tempIno := range w.tempNodes {
			if ch, busy := w.inFlightCreates[tempIno]; busy {
				waitCh = ch
				break
			}
		}
		w.mu.Unlock()
		if remaining == 0 {
			return nil
		}
		flushed, err := w.flushTempBatchCount(ctx, w.cfg.MaxBatchCreates, false)
		if err != nil {
			return err
		}
		if flushed == 0 && waitCh != nil {
			if err := waitForChan(ctx, waitCh, 0); err != nil {
				return err
			}
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
}

func (w *FS) materializeTempIno(ctx context.Context, tempIno uint64, waitTimeout time.Duration) error {
	return w.materializeTempInoInternal(ctx, tempIno, waitTimeout, true)
}

func (w *FS) materializeTempInoNoInline(ctx context.Context, tempIno uint64, waitTimeout time.Duration) error {
	return w.materializeTempInoInternal(ctx, tempIno, waitTimeout, false)
}

func (w *FS) materializeTempInoInternal(ctx context.Context, tempIno uint64, waitTimeout time.Duration, allowInline bool) error {
	for {
		w.mu.Lock()
		if waitCh, inFlight := w.inFlightCreates[tempIno]; inFlight {
			w.mu.Unlock()
			if err := waitForChan(ctx, waitCh, waitTimeout); err != nil {
				return err
			}
			continue
		}
		if _, resolved := w.tempToReal[tempIno]; resolved {
			w.mu.Unlock()
			return nil
		}
		tn, exists := w.tempNodes[tempIno]
		if !exists {
			w.mu.Unlock()
			return nil
		}
		doneCh := make(chan struct{})
		w.inFlightCreates[tempIno] = doneCh
		prep := w.prepareCreateItemLocked(tn, allowInline)
		batchMutSnap := w.snapshotDirectMutLocked(0)
		w.mu.Unlock()

		return w.commitTempBatch(ctx, []preparedCreate{prep}, []chan struct{}{doneCh}, batchMutSnap)
	}
}

// materializeDirTempCreates materializes all deferred temp creates currently
// pending in dirIno (batched via BatchCreate) so FsyncDir guarantees directory
// entry durability on remote without flushing unrelated directories.
func (w *FS) materializeDirTempCreates(ctx context.Context, dirIno uint64, waitTimeout time.Duration) error {
	w.mu.Lock()
	if len(w.tempNodes) == 0 {
		w.mu.Unlock()
		return nil
	}
	targets := make(map[uint64]struct{})
	for tempIno, tn := range w.tempNodes {
		if w.resolveInoLocked(tn.parentIno) == dirIno {
			targets[tempIno] = struct{}{}
		}
	}
	w.mu.Unlock()
	if len(targets) == 0 {
		return nil
	}

	limit := w.cfg.MaxBatchCreates
	if limit <= 0 {
		limit = defaultMaxBatchCreates
	}

	for len(targets) > 0 {
		w.mu.Lock()
		var (
			preps     []preparedCreate
			doneChans []chan struct{}
			waitCh    chan struct{}
		)
		compacted := w.tempOrder[:0]
		seenInOrder := make(map[uint64]struct{}, len(targets))
		for _, tempIno := range w.tempOrder {
			tn, ok := w.tempNodes[tempIno]
			if !ok {
				delete(targets, tempIno)
				continue
			}
			compacted = append(compacted, tempIno)
			if _, wanted := targets[tempIno]; !wanted {
				continue
			}
			seenInOrder[tempIno] = struct{}{}
			if w.resolveInoLocked(tn.parentIno) != dirIno {
				delete(targets, tempIno)
				continue
			}
			if ch, busy := w.inFlightCreates[tempIno]; busy {
				if waitCh == nil {
					waitCh = ch
				}
				continue
			}
			if len(preps) >= limit {
				continue
			}
			doneCh := make(chan struct{})
			w.inFlightCreates[tempIno] = doneCh
			preps = append(preps, w.prepareCreateItemLocked(tn, true))
			doneChans = append(doneChans, doneCh)
		}
		w.tempOrder = compacted
		for tempIno := range targets {
			if _, seen := seenInOrder[tempIno]; !seen {
				if _, ok := w.tempNodes[tempIno]; !ok {
					delete(targets, tempIno)
				}
			}
		}
		batchMutSnap := w.snapshotDirectMutLocked(0)
		w.mu.Unlock()

		if len(preps) > 0 {
			if err := w.commitTempBatch(ctx, preps, doneChans, batchMutSnap); err != nil {
				return err
			}
			continue
		}
		if waitCh != nil {
			if err := waitForChan(ctx, waitCh, waitTimeout); err != nil {
				return err
			}
			continue
		}
		return nil
	}
	return nil
}

type preparedCreate struct {
	tn             *tempNode
	item           inofs.BatchCreateItem
	tookInline     bool
	metaFolded     bool
	metaGen        uint64
	contentMutSnap contentMutSnap
}

func (w *FS) flushTempBatch(ctx context.Context, limit int, respectDebounce bool) error {
	_, err := w.flushTempBatchCount(ctx, limit, respectDebounce)
	return err
}

func (w *FS) flushTempBatchCount(ctx context.Context, limit int, respectDebounce bool) (int, error) {
	now := time.Now()
	w.mu.Lock()
	if len(w.tempNodes) == 0 {
		w.mu.Unlock()
		return 0, nil
	}

	var preps []preparedCreate
	var doneChans []chan struct{}

	// Compact tempOrder and pick up to limit ready, non-inflight pending temp nodes.
	compacted := w.tempOrder[:0]
	for _, tempIno := range w.tempOrder {
		tn, ok := w.tempNodes[tempIno]
		if !ok {
			continue
		}
		compacted = append(compacted, tempIno)
		if len(preps) >= limit {
			continue
		}
		if _, busy := w.inFlightCreates[tempIno]; busy {
			continue
		}
		if respectDebounce {
			if buf := w.inodes[tempIno]; buf != nil {
				if w.cfg.streamingEnabled() && buf.streamReady && buf.streamBackoffUntil.IsZero() && !buf.bypassDebounce {
					continue
				}
				if !buf.isReadyForBGFlush(now, w.cfg.FlushDebounce, w.cfg.SpillThresholdBytes) {
					continue
				}
			}
		}
		doneCh := make(chan struct{})
		w.inFlightCreates[tempIno] = doneCh
		preps = append(preps, w.prepareCreateItemLocked(tn, true))
		doneChans = append(doneChans, doneCh)
	}
	w.tempOrder = compacted
	batchMutSnap := w.snapshotDirectMutLocked(0)
	w.mu.Unlock()

	if len(preps) == 0 {
		return 0, nil
	}
	return len(preps), w.commitTempBatch(ctx, preps, doneChans, batchMutSnap)
}

func isTransientCommitErr(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, inofs.ErrAgain) ||
		errors.Is(err, inofs.ErrBusy) ||
		errors.Is(err, inofs.ErrConflictRevision) ||
		errors.Is(err, inofs.ErrLayoutConflict) ||
		errors.Is(err, inofs.ErrDeadlock) ||
		client.IsTransientWriteError(err)
}

func (w *FS) recordCommitErr(err error) {
	if w.cfg.Perf == nil || err == nil {
		return
	}
	if isTransientCommitErr(err) {
		w.cfg.Perf.RecordCommitRetry()
	} else {
		w.cfg.Perf.RecordCommitFailure()
	}
}

func (w *FS) prepareCreateItemLocked(tn *tempNode, allowInline bool) preparedCreate {
	item := inofs.BatchCreateItem{
		ParentIno: w.resolveInoLocked(tn.parentIno),
		Name:      tn.name,
		Kind:      inofs.KindRegular,
		Mode:      tn.mode,
		UID:       tn.uid,
		GID:       tn.gid,
		Exclusive: tn.exclusive,
	}
	if !tn.mtime.IsZero() && tn.mtime.UnixMilli() > 0 {
		mt := tn.mtime.Truncate(time.Millisecond)
		item.Mtime = &mt
	}
	prep := preparedCreate{tn: tn, item: item}
	buf := w.inodes[tn.tempIno]
	prep.contentMutSnap = w.snapshotContentMutLocked(0, buf)
	if buf == nil {
		return prep
	}
	prep.metaGen = buf.metaGen
	if buf.meta != nil {
		if buf.meta.mode != nil {
			prep.item.Mode = *buf.meta.mode
		}
		if buf.meta.uid != nil {
			prep.item.UID = *buf.meta.uid
		}
		if buf.meta.gid != nil {
			prep.item.GID = *buf.meta.gid
		}
		if buf.meta.mtime != nil {
			mt := *buf.meta.mtime
			prep.item.Mtime = &mt
			prep.item.MtimeExplicit = true
		}
		prep.metaFolded = buf.meta.atime == nil && !buf.meta.atimeNow &&
			(!buf.meta.ctimeExplicit || buf.meta.ctime == nil) && !buf.meta.killSUIDGID
	}
	if !prep.item.MtimeExplicit && buf.hasLastModTime && !buf.lastModTime.IsZero() && buf.lastModTime.UnixMilli() > 0 {
		mt := buf.lastModTime.Truncate(time.Millisecond)
		prep.item.Mtime = &mt
	}
	// Inline payload in BatchCreate when file is a single contiguous RAM chunk
	// within the per-segment merge limit (<= 4 MiB) so larger files stream via
	// pooled zero-copy batches without coalescing into one oversized allocation.
	inlineCap := min(w.cfg.MaxSegmentBytes, maxMergeSpanBytes)
	sz := buf.effectiveDirtySize()
	if allowInline && sz > 0 && sz <= int64(inlineCap) &&
		!buf.intervals.hasSpilled() &&
		buf.intervals.coversRange(0, sz) &&
		buf.inFlight.isEmpty() {
		segs := buf.intervals.takeSegments(inlineCap)
		if len(segs) == 1 && segs[0].Offset == 0 && int64(len(segs[0].Data)) == sz {
			prep.item.Data = segs[0].Data
			buf.inFlight.insert(0, segs[0].Data)
			prep.tookInline = true
			buf.inFlightHasTruncate = buf.hasTruncate
			buf.inFlightTruncateFloor = buf.truncateFloor
			buf.inFlightHasPendingSize = buf.hasPendingSize
			buf.inFlightPendingSize = buf.pendingSize
			buf.hasTruncate = false
			buf.truncateFloor = 0
			buf.hasPendingSize = false
			buf.pendingSize = 0
		} else {
			for _, seg := range segs {
				buf.intervals.insert(seg.Offset, seg.Data)
			}
		}
	}
	return prep
}

func (w *FS) commitTempBatch(
	ctx context.Context,
	preps []preparedCreate,
	doneChans []chan struct{},
	batchMutSnap directMutSnap,
) error {
	items := make([]inofs.BatchCreateItem, len(preps))
	for i, p := range preps {
		items[i] = p.item
	}

	w.inFlightOps.Add(int64(len(preps)))
	defer w.inFlightOps.Add(-int64(len(preps)))
	for range preps {
		w.cfg.Perf.RecordCommitEnqueue()
	}

	var batchReceipt *inofs.LookupPinReceipt
	batchCtx := ctx
	if w.pinner != nil {
		batchReceipt = inofs.NewLookupPinReceipt()
		batchCtx = inofs.WithLookupPin(ctx, batchReceipt)
		defer batchReceipt.ReleaseAll(w.pinner)
	}
	results, rpcErr := inofs.ForwardBatchCreate(batchCtx, w.Inner, items)
	w.batchesFlushed.Add(1)

	type stageRewrite struct {
		idx     int
		tempIno uint64
		realIno uint64
		syncNow bool
	}
	type deferredDone struct {
		idx     int
		tempIno uint64
	}

	var firstErr error
	var removeStageFiles []string
	var rewriteStages []stageRewrite
	var deferredRemoves []deferredDone

	w.mu.Lock()
	for i, prep := range preps {
		tn := prep.tn
		var itemErr error
		var attr inofs.Attr
		if rpcErr != nil {
			itemErr = rpcErr
		} else if i >= len(results) {
			itemErr = inofs.ErrInvalid
		} else {
			itemErr = results[i].Err
			attr = results[i].Attr
		}

		buf := w.inodes[tn.tempIno]
		if itemErr != nil {
			w.failedOps.Add(1)
			w.recordCommitErr(itemErr)
			if w.spill != nil {
				w.spill.recordFlushError(itemErr, !isTransientCommitErr(itemErr))
			}
			if firstErr == nil {
				firstErr = itemErr
			}
			if buf != nil && prep.tookInline {
				buf.intervals.restoreUnder(&buf.inFlight)
				buf.restoreInFlightTruncateLocked(false)
				w.syncBufAccountingLocked(buf)
			}
			delete(w.inFlightCreates, tn.tempIno)
			close(doneChans[i])
			continue
		}

		// Remap tempIno -> realIno atomically under w.mu.
		realIno := attr.Ino
		w.tempToReal[tn.tempIno] = realIno
		w.realToTemp[realIno] = tn.tempIno
		delete(w.tempNodes, tn.tempIno)
		dk := dentryKey{parent: tn.parentIno, name: tn.name}
		if cur, ok := w.pendingDentries[dk]; ok && cur == tn.tempIno {
			delete(w.pendingDentries, dk)
		}
		if c, ok := w.openCounts[tn.tempIno]; ok {
			w.openCounts[realIno] += c
			delete(w.openCounts, tn.tempIno)
		}
		if extPins, ok := w.externalPins[tn.tempIno]; ok {
			w.externalPins[realIno] += extPins
			delete(w.externalPins, tn.tempIno)
		}
		staleAttrReply := w.directMutIntervenedLocked(realIno, batchMutSnap)
		staleContentReply := w.contentMutIntervenedLocked(realIno, buf, prep.contentMutSnap)
		deferDone := false
		if buf != nil {
			if prep.tookInline {
				buf.inFlight.clear()
				buf.inFlightHasTruncate = false
				buf.inFlightTruncateFloor = 0
				buf.inFlightHasPendingSize = false
				buf.inFlightPendingSize = 0
				w.syncBufAccountingLocked(buf)
			}
			if prep.metaFolded && buf.metaGen == prep.metaGen && buf.meta != nil {
				mtimeHonored := !prep.item.MtimeExplicit || prep.item.Mtime == nil ||
					attr.Mtime.Truncate(time.Millisecond).Equal(prep.item.Mtime.Truncate(time.Millisecond))
				if mtimeHonored {
					buf.meta = nil
				} else {
					mt := *prep.item.Mtime
					buf.meta = &dirtyMeta{mtime: &mt, mtimeNow: buf.meta.mtimeNow}
				}
			}
			delete(w.inodes, tn.tempIno)
			if buf.hasPendingFlush() {
				w.inodes[realIno] = buf
				if staleContentReply {
					w.reconcileStaleFlushBaseAttrLocked(buf, attr, attr.Revision > 0, buf.contentMutGen != prep.contentMutSnap.gen)
				} else {
					updateBufCommittedAttrLocked(buf, attr)
				}
				if prep.tookInline || buf.stageOpID == "" {
					buf.stageOpID = newStageOpID()
				}
				if w.stage != nil && buf.stagedOnDisk && buf.stagedIsTemp {
					w.stagedTempRealInos[realIno] = struct{}{}
					deferDone = true
					rewriteStages = append(rewriteStages, stageRewrite{
						idx:     i,
						tempIno: tn.tempIno,
						realIno: realIno,
						syncNow: buf.stagedSynced,
					})
				}
			} else {
				buf.detachActiveSpillLocked()
				buf.flushed = true
				buf.flushGen++
				w.syncBufAccountingLocked(buf)
				if stageFile := w.clearBufStageLocked(tn.tempIno, buf); stageFile != "" {
					removeStageFiles = append(removeStageFiles, stageFile)
					deferDone = true
					deferredRemoves = append(deferredRemoves, deferredDone{
						idx:     i,
						tempIno: tn.tempIno,
					})
				}
			}
		}
		w.flushDoneSeq++
		w.recordInodeFlushCommitLocked(realIno)
		if !staleAttrReply && attr.Kind == inofs.KindRegular {
			w.setOpenAttrLocked(realIno, attr)
		} else {
			w.deleteOpenAttrLocked(realIno)
		}
		if batchReceipt != nil && batchReceipt.Take(realIno) {
			needPin := w.needPinLocked(realIno)
			if needPin && !w.pinnedInos[realIno] {
				w.pinnedInos[realIno] = true
			} else if !needPin || w.pinnedInos[realIno] {
				w.pinner.UnpinIno(realIno)
			}
		} else {
			w.syncInoPinLocked(realIno)
		}
		w.completedOps.Add(1)
		w.cfg.Perf.RecordCommitSuccess()
		if !deferDone {
			delete(w.inFlightCreates, tn.tempIno)
			close(doneChans[i])
		}
	}
	w.mu.Unlock()

	if len(removeStageFiles) > 0 {
		if w.stage != nil {
			for _, f := range removeStageFiles {
				w.stage.RemoveFile(f)
			}
		}
		w.mu.Lock()
		for _, d := range deferredRemoves {
			delete(w.inFlightCreates, d.tempIno)
			close(doneChans[d.idx])
		}
		w.mu.Unlock()
	}

	if len(rewriteStages) > 0 {
		for _, rw := range rewriteStages {
			if rwErr := w.persistStageForInode(rw.realIno, rw.syncNow); rwErr != nil && firstErr == nil {
				firstErr = rwErr
			}
		}
		w.mu.Lock()
		for _, rw := range rewriteStages {
			delete(w.inFlightCreates, rw.tempIno)
			close(doneChans[rw.idx])
		}
		w.mu.Unlock()
	}

	return firstErr
}

func (w *FS) flushInode(ctx context.Context, ino uint64) error {
	return w.flushInodeWithTimeout(ctx, ino, 0)
}

func (w *FS) flushInodeWithTimeout(ctx context.Context, ino uint64, waitTimeout time.Duration) error {
	if IsTempIno(ino) {
		if err := w.materializeTempIno(ctx, ino, waitTimeout); err != nil {
			return err
		}
	}

	w.mu.Lock()
	resolved := w.resolveInoLocked(ino)
	buf, ok := w.inodes[resolved]
	if !ok || !buf.hasPendingFlush() {
		w.mu.Unlock()
		return nil
	}
	w.mu.Unlock()

	// Lock order: buf.flushMu before w.mu.
	buf.flushWaiters.Add(1)
	err := buf.flushMu.lock(ctx, waitTimeout)
	buf.flushWaiters.Add(-1)
	if err != nil {
		if w.cfg.streamingEnabled() {
			w.mu.Lock()
			reStream := buf.streamReady
			w.mu.Unlock()
			if reStream {
				w.wakeStreaming()
			}
		}
		return err
	}
	err = w.flushLockedBuf(ctx, resolved, buf)
	buf.flushMu.unlock()
	if w.cfg.streamingEnabled() {
		w.mu.Lock()
		reStream := buf.streamReady
		w.mu.Unlock()
		if reStream {
			w.wakeStreaming()
		}
	}
	return err
}

func (w *FS) verifyRemoteDeleted(ctx context.Context, targetIno uint64) (bool, error) {
	_, gerr := w.Inner.GetAttr(ctx, targetIno)
	if gerr == nil {
		return false, fmt.Errorf("remote write returned not found while inode %d still exists: %w", targetIno, inofs.ErrStale)
	}
	if errors.Is(gerr, inofs.ErrNotFound) {
		return true, nil
	}
	return false, fmt.Errorf("verify inode %d after write not found: %w", targetIno, gerr)
}

func (w *FS) dropUnlinkedBuf(realIno uint64, buf *inodeBuf) {
	w.mu.Lock()
	stageFile := w.discardBufLocked(realIno, buf)
	w.mu.Unlock()
	if stageFile != "" && w.stage != nil {
		w.stage.RemoveFile(stageFile)
	}
}

func (w *FS) flushBatchLimit() int {
	return w.cfg.MaxSegmentBytes
}

func stageBatchIdempotencyKey(opID string, batchNum int, final bool) string {
	if opID == "" {
		return ""
	}
	if batchNum == 0 && final {
		return opID
	}
	return fmt.Sprintf("%s:s%d", opID, batchNum)
}

func spanRefsCoverRange(refs []spanRef, start, end int64) bool {
	if end <= start {
		return true
	}
	cursor := start
	for i := range refs {
		s := refs[i].start
		e := s + refs[i].length
		if e <= cursor {
			continue
		}
		if s > cursor {
			return false
		}
		if e >= end {
			return true
		}
		cursor = e
	}
	return cursor >= end
}

func withWriteCASOpts(ctx context.Context, idem string, mtime *time.Time) context.Context {
	opts, hasExisting := inofs.WriteCASFrom(ctx)
	if idem != "" {
		opts.IdempotencyKey = idem
	}
	if mtime != nil {
		mt := *mtime
		opts.Mtime = &mt
	}
	if !hasExisting && opts.IdempotencyKey == "" && opts.Mtime == nil {
		return ctx
	}
	return inofs.WithWriteCAS(ctx, opts)
}

// finishFlushLocked publishes a successful flush and drops the snapshot's
// spill references outside w.mu. Register the cleanup before exposing a clean
// inode so a concurrent Drain cannot return while the files are still charged.
func (w *FS) finishFlushLocked(releaseRefs func()) {
	if w.spill != nil {
		w.spill.releasing.Add(1)
		defer w.spill.releasing.Done()
	}
	w.mu.Unlock()
	releaseRefs()
	w.spill.clearFlushError()
}

func (w *FS) flushLockedBuf(ctx context.Context, realIno uint64, buf *inodeBuf) error {
	w.mu.Lock()
	if w.unlinkedInos[realIno] || !buf.hasPendingFlush() {
		w.mu.Unlock()
		return nil
	}

	// Freeze and detach any active spill file so concurrent writes start fresh
	// while in-flight streaming reads immutable spill ranges safely.
	buf.detachActiveSpillLocked()
	buf.inFlight.moveFrom(&buf.intervals)
	refs := buf.inFlight.snapshotSpanRefs()

	hasTruncate := buf.hasTruncate
	truncateFloor := buf.truncateFloor
	hasPendingSize := buf.hasPendingSize
	pendingSize := buf.pendingSize
	finalSize := buf.effectiveDirtySize()

	// Atomically detach dirty truncate/size state into in-flight fields before
	// releasing w.mu. Concurrent mutations arriving during remote I/O record
	// into the clean dirty fields so a committed truncateFloor is never replayed.
	buf.hasTruncate = false
	buf.truncateFloor = 0
	buf.hasPendingSize = false
	buf.pendingSize = 0

	var pendingMeta *dirtyMeta
	if !buf.meta.isEmpty() {
		cp := *buf.meta
		pendingMeta = &cp
	}
	var targetMtime *time.Time
	if pendingMeta != nil && pendingMeta.mtime != nil {
		mt := *pendingMeta.mtime
		targetMtime = &mt
	} else if buf.hasLastModTime && !buf.lastModTime.IsZero() {
		mt := buf.lastModTime
		targetMtime = &mt
	}
	snapMetaGen := buf.metaGen
	snapDirtyGen := buf.dirtyGen
	if buf.stageOpID == "" {
		buf.stageOpID = newStageOpID()
	}
	flightOpID := buf.stageOpID
	buf.inFlightOpID = flightOpID
	buf.inFlightDirtyGen = snapDirtyGen
	buf.inFlightRefs = refs
	buf.inFlightPartial = false
	buf.inFlightStreaming = false
	if buf.hasBaseRevision && buf.baseRevision > 0 {
		buf.inFlightBaseRev = buf.baseRevision
	} else {
		buf.inFlightBaseRev = 0
	}
	buf.inFlightBaseSize = buf.baseSize
	buf.inFlightHasBaseSize = buf.hasBaseSize
	buf.inFlightLogicalSize = finalSize
	buf.inFlightHasTruncate = hasTruncate
	buf.inFlightTruncateFloor = truncateFloor
	buf.inFlightHasPendingSize = hasPendingSize
	buf.inFlightPendingSize = pendingSize
	flushMutSnap := w.snapshotDirectMutLocked(realIno)
	flushContentSnap := w.snapshotContentMutLocked(realIno, buf)
	w.mu.Unlock()

	refsReleased := false
	releaseRefs := func() {
		if !refsReleased {
			refsReleased = true
			releaseSpanRefs(refs)
		}
	}
	defer releaseRefs()

	w.inFlightOps.Add(1)
	defer w.inFlightOps.Add(-1)
	w.cfg.Perf.RecordCommitEnqueue()

	var (
		err                     error
		committedAttr           inofs.Attr
		hasCommittedAttr        bool
		contentCommittedAttr    inofs.Attr
		hasContentCommittedAttr bool
		anyRemoteCommit         bool
		anyContentCommit        bool
		remoteTruncateApplied   bool
		remoteDataCommitted     bool
		writeSegsCommitted      bool
		lastWriteAttr           inofs.Attr
		lastWriteMtimeSent      *time.Time
	)
	if hasTruncate && truncateFloor < finalSize && !spanRefsCoverRange(refs, truncateFloor, finalSize) {
		floor := truncateFloor
		tAttr, serr := w.Inner.SetAttr(ctx, realIno, inofs.SetAttrRequest{Size: &floor})
		err = serr
		if serr == nil {
			remoteTruncateApplied = true
			anyRemoteCommit = true
			anyContentCommit = true
			hasCommittedAttr = true
			committedAttr = tAttr
			hasContentCommittedAttr = true
			contentCommittedAttr = tAttr
		}
	}

	var expectedSize *int64
	if hasTruncate || hasPendingSize {
		sz := finalSize
		expectedSize = &sz
	}

	if err == nil {
		if len(refs) == 0 {
			if expectedSize != nil {
				writeCtx := withWriteCASOpts(ctx, flightOpID, targetMtime)
				wAttr, werr := inofs.ForwardWriteSegments(writeCtx, w.Inner, realIno, nil, expectedSize)
				err = werr
				if werr == nil {
					remoteDataCommitted = true
					if hasTruncate {
						remoteTruncateApplied = true
					}
					anyRemoteCommit = true
					anyContentCommit = true
					hasCommittedAttr = true
					committedAttr = wAttr
					hasContentCommittedAttr = true
					contentCommittedAttr = wAttr
					writeSegsCommitted = true
					lastWriteAttr = wAttr
					lastWriteMtimeSent = targetMtime
				}
			}
		} else {
			batchNum := 0
			err = streamSpanRefBatches(refs, w.flushBatchLimit(), func(segs []inofs.WriteSegment, final bool) error {
				var exp *int64
				var batchMtime *time.Time
				if final {
					exp = expectedSize
					batchMtime = targetMtime
				}
				idem := stageBatchIdempotencyKey(flightOpID, batchNum, final)
				writeCtx := withWriteCASOpts(ctx, idem, batchMtime)
				batchNum++
				wAttr, werr := inofs.ForwardWriteSegments(writeCtx, w.Inner, realIno, segs, exp)
				if werr == nil {
					anyRemoteCommit = true
					anyContentCommit = true
					hasCommittedAttr = true
					committedAttr = wAttr
					hasContentCommittedAttr = true
					contentCommittedAttr = wAttr
					if final {
						writeSegsCommitted = true
						lastWriteAttr = wAttr
						lastWriteMtimeSent = batchMtime
					}
				}
				return werr
			})
			if err == nil {
				remoteDataCommitted = true
				if hasTruncate {
					remoteTruncateApplied = true
				}
			}
		}
	}

	// If WriteSegments carried Mtime and the backend honored it (millisecond
	// precision), fold Mtime out of pendingMeta so we skip redundant SetAttr
	// RPCs while remaining compatible with older servers that ignore mtime_ms.
	if err == nil && writeSegsCommitted && pendingMeta != nil && pendingMeta.mtime != nil && lastWriteMtimeSent != nil {
		if lastWriteAttr.Mtime.Truncate(time.Millisecond).Equal(lastWriteMtimeSent.Truncate(time.Millisecond)) {
			pendingMeta.mtime = nil
			pendingMeta.mtimeNow = false
		}
	}

	if err == nil && !pendingMeta.isEmpty() {
		mAttr, merr := w.Inner.SetAttr(ctx, realIno, pendingMeta.toSetAttrRequest())
		err = merr
		if merr == nil {
			anyRemoteCommit = true
			hasCommittedAttr = true
			committedAttr = mAttr
		}
	}

	if err != nil {
		if errors.Is(err, inofs.ErrNotFound) {
			deleted, verr := w.verifyRemoteDeleted(ctx, realIno)
			if deleted {
				// Confirmed inode was unlinked before async flush completed; drop stale buffer cleanly.
				w.dropUnlinkedBuf(realIno, buf)
				releaseRefs()
				return nil
			}
			err = verr
		}
		w.failedOps.Add(1)
		w.recordCommitErr(err)
		if w.spill != nil {
			w.spill.recordFlushError(err, !isTransientCommitErr(err))
		}
		w.mu.Lock()
		staleContentReply := w.contentMutIntervenedLocked(realIno, buf, flushContentSnap)
		w.deleteOpenAttrLocked(realIno)
		hadNewMutations := buf.dirtyGen != snapDirtyGen
		if remoteDataCommitted {
			// Data and truncate/size already committed remotely; only trailing
			// metadata SetAttr failed. Do not re-merge committed segments or
			// truncate floor underneath newer writes, and advance flushGen so
			// concurrent mixed ReadAt retries against the updated remote state.
			buf.inFlight.clear()
			buf.clearInFlightMetaLocked()
			buf.flushGen++
			buf.recordFlushCommittedAttrLocked(contentCommittedAttr, hasContentCommittedAttr, anyContentCommit)
			w.recordInodeFlushCommitLocked(realIno)
		} else {
			buf.restoreInFlightTruncateLocked(remoteTruncateApplied)
			buf.clearInFlightMetaLocked()
			buf.intervals.restoreUnder(&buf.inFlight)
			buf.unknownFlushRevGen++
			// Advance flushCommitGen even when no commit reply was observed: an
			// ambiguous RPC error (e.g. lost reply after remote commit) may have
			// mutated server state, so overlapping metadata reads must retry.
			w.recordInodeFlushCommitLocked(realIno)
		}
		buf.intervalGen++
		baseChanged := false
		if staleContentReply {
			if remoteDataCommitted {
				if hasContentCommittedAttr || anyContentCommit {
					baseChanged = w.reconcileStaleFlushBaseAttrLocked(buf, contentCommittedAttr, hasContentCommittedAttr, buf.contentMutGen != flushContentSnap.gen)
				}
			} else {
				invalidateBufBaseAttrLocked(buf)
				baseChanged = true
			}
		} else if hasContentCommittedAttr {
			updateBufCommittedAttrLocked(buf, contentCommittedAttr)
			baseChanged = true
		}
		if baseChanged || contentCommittedAttr.Revision > 0 {
			buf.stageOpID = newStageOpID()
			if buf.stagedOnDisk && baseChanged {
				buf.stagedDirtyGen = 0
			}
		} else if anyRemoteCommit || errors.Is(err, inofs.ErrIdempotencyConflict) {
			buf.stageOpID = newStageOpID()
			if buf.stagedOnDisk {
				buf.stagedDirtyGen = 0
			}
		} else if hadNewMutations {
			if buf.stageOpID == "" || buf.stageOpID == flightOpID {
				buf.stageOpID = newStageOpID()
			}
		} else {
			buf.stageOpID = flightOpID
		}
		buf.streamReady = w.hasStreamableChunkLocked(buf)
		if buf.streamReady {
			buf.streamFailCount++
			buf.streamBackoffUntil = time.Now().Add(streamBackoffDuration(buf.streamFailCount))
		}
		w.syncBufAccountingLocked(buf)
		w.mu.Unlock()
		releaseRefs()
		return err
	}

	w.completedOps.Add(1)
	w.cfg.Perf.RecordCommitSuccess()
	var stageToRemove string
	w.mu.Lock()
	staleAttrReply := w.directMutIntervenedLocked(realIno, flushMutSnap)
	staleContentReply := w.contentMutIntervenedLocked(realIno, buf, flushContentSnap)
	buf.inFlight.clear()
	buf.clearInFlightMetaLocked()
	if buf.metaGen == snapMetaGen {
		buf.meta = nil
	}
	buf.streamFailCount = 0
	buf.streamBackoffUntil = time.Time{}
	buf.streamReady = w.hasStreamableChunkLocked(buf)
	buf.flushGen++
	buf.recordFlushCommittedAttrLocked(contentCommittedAttr, hasContentCommittedAttr, anyContentCommit)
	w.flushDoneSeq++
	w.recordInodeFlushCommitLocked(realIno)
	if !buf.hasPendingFlush() {
		buf.hasLogicalSize = false
		buf.bypassDebounce = false
		buf.flushed = true
		buf.streamReady = false
		buf.detachActiveSpillLocked()
		stageToRemove = w.clearBufStageLocked(realIno, buf)
		w.syncBufAccountingLocked(buf)
		if w.inodes[realIno] == buf {
			delete(w.inodes, realIno)
			w.syncInoPinLocked(realIno)
		}
		if !staleAttrReply && hasCommittedAttr && committedAttr.Kind == inofs.KindRegular {
			w.setOpenAttrLocked(realIno, committedAttr)
		} else if staleAttrReply || anyRemoteCommit {
			w.deleteOpenAttrLocked(realIno)
		} else {
			w.gcOpenAttrLocked(realIno)
		}
	} else {
		baseChanged := false
		if staleContentReply {
			if hasContentCommittedAttr || anyContentCommit {
				baseChanged = w.reconcileStaleFlushBaseAttrLocked(buf, contentCommittedAttr, hasContentCommittedAttr, buf.contentMutGen != flushContentSnap.gen)
			}
		} else if hasContentCommittedAttr {
			updateBufCommittedAttrLocked(buf, contentCommittedAttr)
			baseChanged = true
		}
		if !staleAttrReply && hasCommittedAttr && committedAttr.Kind == inofs.KindRegular {
			w.setOpenAttrLocked(realIno, committedAttr)
		} else if staleAttrReply || anyRemoteCommit || hasCommittedAttr {
			w.deleteOpenAttrLocked(realIno)
		}
		if baseChanged || hasContentCommittedAttr || anyRemoteCommit {
			buf.stageOpID = newStageOpID()
			if buf.stagedOnDisk && (baseChanged || !staleContentReply) {
				buf.stagedDirtyGen = 0
			}
		}
		w.syncBufAccountingLocked(buf)
	}
	w.finishFlushLocked(releaseRefs)
	if stageToRemove != "" && w.stage != nil {
		w.stage.RemoveFile(stageToRemove)
	}
	return nil
}

func (w *FS) flushOneSpilledInode(ctx context.Context) (bool, error) {
	w.mu.Lock()
	var pick uint64
	var oldest time.Time
	for ino, buf := range w.inodes {
		if buf == nil || w.unlinkedInos[ino] {
			continue
		}
		if buf.activeSpill == nil && !buf.intervals.hasSpilled() && !buf.inFlight.hasSpilled() {
			continue
		}
		if pick == 0 || buf.lastDirtyAt.Before(oldest) {
			pick = ino
			oldest = buf.lastDirtyAt
		}
	}
	w.mu.Unlock()
	if pick == 0 {
		return false, nil
	}
	if err := w.flushInode(ctx, pick); err != nil {
		return false, err
	}
	return true, nil
}

func (w *FS) flushOneDirtyInode(ctx context.Context) error {
	w.mu.Lock()
	var pick uint64
	var oldest time.Time
	for ino, buf := range w.inodes {
		if IsTempIno(ino) || w.unlinkedInos[ino] || !buf.hasPendingFlush() {
			continue
		}
		if pick == 0 || buf.lastDirtyAt.Before(oldest) {
			pick = ino
			oldest = buf.lastDirtyAt
		}
	}
	w.mu.Unlock()
	if pick == 0 {
		return nil
	}
	return w.flushInode(ctx, pick)
}

func (w *FS) flushDirtyInodesParallel(ctx context.Context) error {
	w.mu.Lock()
	var dirty []uint64
	for ino, buf := range w.inodes {
		if IsTempIno(ino) || w.unlinkedInos[ino] || !buf.hasPendingFlush() {
			continue
		}
		dirty = append(dirty, ino)
	}
	w.mu.Unlock()

	if len(dirty) == 0 {
		return nil
	}

	workers := min(w.cfg.UploadConcurrency, len(dirty))
	jobs := make(chan uint64, len(dirty))
	for _, ino := range dirty {
		jobs <- ino
	}
	close(jobs)

	var (
		wg       sync.WaitGroup
		errMu    sync.Mutex
		firstErr error
	)
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ino := range jobs {
				if err := w.flushInode(ctx, ino); err != nil {
					errMu.Lock()
					if firstErr == nil {
						firstErr = err
					}
					errMu.Unlock()
				}
			}
		}()
	}
	wg.Wait()
	return firstErr
}

// Drain deterministically flushes all pending deferred creates, dirty byte
// buffers (both RAM and spilled), and metadata updates, bypassing FlushDebounce
// and returning the first error encountered.
func (w *FS) Drain(ctx context.Context) error {
	w.drainMu.Lock()
	defer w.drainMu.Unlock()
	defer func() {
		if w.stage != nil {
			if err := w.stage.SyncPending(); err != nil {
				w.cfg.Logger.Warn("writeback drain stage sync failed", zap.Error(err))
			}
		}
	}()

	for range 32 {
		if err := w.flushAllTempCreates(ctx); err != nil {
			return err
		}
		if err := w.flushDirtyInodesParallel(ctx); err != nil {
			return err
		}
		if err := w.flushAllPendingUnlinks(ctx); err != nil {
			return err
		}
		w.mu.Lock()
		remaining := w.pendingCountLocked()
		if remaining == 0 && w.spill != nil {
			// Serialize Wait with Add. Cleanup itself never reacquires w.mu.
			w.spill.releasing.Wait()
		}
		w.mu.Unlock()
		if remaining == 0 {
			break
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	return w.BaseFS.Drain(ctx)
}

// Stop flushes all pending data/metadata via Drain, shuts down background
// workers cleanly, unregisters the memory-budget reclaimer, closes and deletes
// any remaining spill files, releases budget, and stops Inner.
func (w *FS) Stop(ctx context.Context) error {
	drainErr := w.Drain(ctx)

	w.bgMu.Lock()
	w.bgStopped = true
	cancel := w.bgCancel
	w.bgMu.Unlock()
	w.unregisterReclaimer()
	if cancel != nil {
		cancel()
	}
	w.bgWG.Wait()

	if w.stage != nil {
		if err := w.stage.SyncPending(); err != nil {
			w.cfg.Logger.Warn("writeback stop stage sync failed", zap.Error(err))
		}
	}

	// Release any still-charged budget, spill files, and inode pins if Drain failed (e.g. backend down).
	w.mu.Lock()
	for ino, buf := range w.inodes {
		buf.detachActiveSpillLocked()
		buf.intervals.clear()
		buf.inFlight.clear()
		buf.clearInFlightMetaLocked()
		w.syncBufAccountingLocked(buf)
		delete(w.inodes, ino)
		w.recordInodeFlushCommitLocked(ino)
	}
	for dk, u := range w.pendingUnlinks {
		delete(w.pendingUnlinks, dk)
		if u.attemptDone != nil {
			close(u.attemptDone)
			u.attemptDone = nil
		}
	}
	w.pendingUnlinkOrder = nil
	clear(w.pendingParentUnlink)
	clear(w.unlinkedInos)
	clear(w.stagedTempRealInos)
	clear(w.externalPins)
	clear(w.openAttr)
	clear(w.inFlightDirectMut)
	w.inFlightGlobalMut = 0
	w.recordDirectMutLocked(0)
	clear(w.inFlightContentMut)
	w.inFlightRecoverMut = 0
	w.recordContentMutLocked(0)
	for ino := range w.pinnedInos {
		delete(w.pinnedInos, ino)
		if w.pinner != nil {
			w.pinner.UnpinIno(ino)
		}
	}
	w.mu.Unlock()

	if w.spill != nil {
		w.spill.closeAll()
	}

	stopErr := w.BaseFS.Stop(ctx)
	if drainErr != nil {
		w.cfg.Logger.Warn("writeback drain failed during stop", zap.Error(drainErr))
		return drainErr
	}
	return stopErr
}
