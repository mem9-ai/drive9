package writeback

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"go.uber.org/zap"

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

	// Dispatch temp create batches without blocking dirty-inode uploads.
	// Use parallel batch slots only when there are multiple full batches ready
	// so small bursts still coalesce cleanly into a single BatchCreate RPC.
	if ready := w.countReadyTempNodes(now); ready > 0 {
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
					err = w.flushTempBatch(bgCtx, w.cfg.MaxBatchCreates, true)
				}()
			default:
				break batchDispatch
			}
		}
	}

	// Dispatch ready dirty inodes up to UploadConcurrency without blocking bgLoop.
	w.mu.Lock()
	type dirtyCandidate struct {
		ino uint64
		buf *inodeBuf
	}
	var candidates []dirtyCandidate
	for ino, buf := range w.inodes {
		if IsTempIno(ino) || !buf.hasPendingFlush() {
			continue
		}
		if w.cfg.streamingEnabled() && buf.streamReady && buf.streamBackoffUntil.IsZero() && !buf.bypassDebounce {
			continue
		}
		if !buf.isReadyForBGFlush(now, w.cfg.FlushDebounce, w.cfg.SpillThresholdBytes) {
			continue
		}
		candidates = append(candidates, dirtyCandidate{ino: ino, buf: buf})
	}
	w.mu.Unlock()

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

func (w *FS) countReadyTempNodes(now time.Time) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	count := 0
	for tempIno := range w.tempNodes {
		if _, busy := w.inFlightCreates[tempIno]; busy {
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
		if IsTempIno(ino) || !buf.hasPendingFlush() {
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
		w.mu.Unlock()

		return w.commitTempBatch(ctx, []preparedCreate{prep}, []chan struct{}{doneCh})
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
		w.mu.Unlock()

		if len(preps) > 0 {
			if err := w.commitTempBatch(ctx, preps, doneChans); err != nil {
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
	tn         *tempNode
	item       inofs.BatchCreateItem
	tookInline bool
	metaFolded bool
	truncGen   uint64
	metaGen    uint64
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
	w.mu.Unlock()

	if len(preps) == 0 {
		return 0, nil
	}
	return len(preps), w.commitTempBatch(ctx, preps, doneChans)
}

func isTransientCommitErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, inofs.ErrAgain) ||
		errors.Is(err, inofs.ErrBusy) ||
		errors.Is(err, inofs.ErrConflictRevision) ||
		errors.Is(err, inofs.ErrLayoutConflict) ||
		errors.Is(err, inofs.ErrDeadlock) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, io.EOF) {
		return true
	}
	var netErr interface{ Timeout() bool }
	return errors.As(err, &netErr) && netErr.Timeout()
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
	if buf == nil {
		return prep
	}
	prep.truncGen = buf.truncGen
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
		prep.metaFolded = buf.meta.atime == nil && buf.meta.ctime == nil && !buf.meta.killSUIDGID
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
			if firstErr == nil {
				firstErr = itemErr
			}
			if buf != nil && prep.tookInline {
				buf.intervals.restoreUnder(&buf.inFlight)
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
		deferDone := false
		if buf != nil {
			if prep.tookInline {
				buf.inFlight.clear()
				if buf.truncGen == prep.truncGen {
					buf.hasTruncate = false
					buf.hasPendingSize = false
				}
				w.syncBufAccountingLocked(buf)
			}
			if prep.metaFolded && buf.metaGen == prep.metaGen {
				buf.meta = nil
			}
			delete(w.inodes, tn.tempIno)
			if buf.hasPendingFlush() {
				w.inodes[realIno] = buf
				if attr.Revision > 0 {
					updateBufBaseRevisionLocked(buf, attr)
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
		if batchReceipt != nil && batchReceipt.Take(realIno) {
			needPin := w.inodes[realIno] != nil || w.openCounts[realIno] > 0 || w.externalPins[realIno] > 0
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
	var stageFile string
	w.mu.Lock()
	buf.detachActiveSpillLocked()
	buf.inFlight.clear()
	buf.clearInFlightMetaLocked()
	buf.intervals.clear()
	buf.hasTruncate = false
	buf.hasPendingSize = false
	buf.meta = nil
	buf.flushed = true
	buf.streamReady = false
	buf.streamFailCount = 0
	buf.streamBackoffUntil = time.Time{}
	buf.flushGen++
	stageFile = w.clearBufStageLocked(realIno, buf)
	w.syncBufAccountingLocked(buf)
	if w.inodes[realIno] == buf {
		delete(w.inodes, realIno)
		w.syncInoPinLocked(realIno)
	}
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

func (w *FS) flushLockedBuf(ctx context.Context, realIno uint64, buf *inodeBuf) error {
	w.mu.Lock()
	if !buf.hasPendingFlush() {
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
	finalSize := buf.effectiveDirtySize()
	snapTruncGen := buf.truncGen

	var pendingMeta *dirtyMeta
	if !buf.meta.isEmpty() {
		cp := *buf.meta
		pendingMeta = &cp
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
		err             error
		committedAttr   inofs.Attr
		anyRemoteCommit bool
	)
	if hasTruncate && truncateFloor < finalSize {
		floor := truncateFloor
		tAttr, serr := w.Inner.SetAttr(ctx, realIno, inofs.SetAttrRequest{Size: &floor})
		err = serr
		if serr == nil {
			anyRemoteCommit = true
			if tAttr.Revision > 0 {
				committedAttr = tAttr
			}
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
				writeCtx := ctx
				if flightOpID != "" {
					writeCtx = inofs.WithWriteCAS(ctx, inofs.WriteCASOptions{
						IdempotencyKey: flightOpID,
					})
				}
				wAttr, werr := inofs.ForwardWriteSegments(writeCtx, w.Inner, realIno, nil, expectedSize)
				err = werr
				if werr == nil {
					anyRemoteCommit = true
					if wAttr.Revision > 0 {
						committedAttr = wAttr
					}
				}
			}
		} else {
			batchNum := 0
			err = streamSpanRefBatches(refs, w.flushBatchLimit(), func(segs []inofs.WriteSegment, final bool) error {
				var exp *int64
				if final {
					exp = expectedSize
				}
				writeCtx := ctx
				if idem := stageBatchIdempotencyKey(flightOpID, batchNum, final); idem != "" {
					writeCtx = inofs.WithWriteCAS(ctx, inofs.WriteCASOptions{
						IdempotencyKey: idem,
					})
				}
				batchNum++
				wAttr, werr := inofs.ForwardWriteSegments(writeCtx, w.Inner, realIno, segs, exp)
				if werr == nil {
					anyRemoteCommit = true
					if wAttr.Revision > 0 {
						committedAttr = wAttr
					}
				}
				return werr
			})
		}
	}

	if err == nil && pendingMeta != nil {
		mAttr, merr := w.Inner.SetAttr(ctx, realIno, pendingMeta.toSetAttrRequest())
		err = merr
		if merr == nil {
			anyRemoteCommit = true
			if mAttr.Revision > 0 {
				committedAttr = mAttr
			}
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
		w.mu.Lock()
		hadNewMutations := buf.dirtyGen != snapDirtyGen
		buf.clearInFlightMetaLocked()
		buf.intervals.restoreUnder(&buf.inFlight)
		buf.intervalGen++
		if committedAttr.Revision > 0 {
			updateBufBaseRevisionLocked(buf, committedAttr)
			buf.stageOpID = newStageOpID()
			if buf.stagedOnDisk {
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
	buf.inFlight.clear()
	buf.clearInFlightMetaLocked()
	if buf.truncGen == snapTruncGen {
		buf.hasTruncate = false
		buf.hasPendingSize = false
	}
	if buf.metaGen == snapMetaGen {
		buf.meta = nil
	}
	buf.streamFailCount = 0
	buf.streamBackoffUntil = time.Time{}
	buf.streamReady = w.hasStreamableChunkLocked(buf)
	buf.flushGen++
	w.flushDoneSeq++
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
	} else {
		if committedAttr.Revision > 0 {
			updateBufBaseRevisionLocked(buf, committedAttr)
		}
		buf.stageOpID = newStageOpID()
		if buf.stagedOnDisk {
			buf.stagedDirtyGen = 0
		}
		w.syncBufAccountingLocked(buf)
	}
	w.mu.Unlock()

	// Release snapshot spill refs BEFORE returning so spill files are unlinked
	// and SpilledBytes() reflects 0 immediately upon flush completion.
	releaseRefs()
	if stageToRemove != "" && w.stage != nil {
		w.stage.RemoveFile(stageToRemove)
	}
	return nil
}

func (w *FS) flushOneDirtyInode(ctx context.Context) error {
	w.mu.Lock()
	var pick uint64
	var oldest time.Time
	for ino, buf := range w.inodes {
		if IsTempIno(ino) || !buf.hasPendingFlush() {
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
		if IsTempIno(ino) || !buf.hasPendingFlush() {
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
		w.mu.Lock()
		remaining := w.pendingCountLocked()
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
	}
	clear(w.stagedTempRealInos)
	clear(w.externalPins)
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
