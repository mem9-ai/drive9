package writeback

import (
	"context"
	"errors"
	"math"
	"time"

	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* Adaptive Chunk-Aligned Background Streaming Uploader */

const (
	streamMinBackoff = 100 * time.Millisecond
	streamMaxBackoff = 5 * time.Second
)

func streamBackoffDuration(failCount int) time.Duration {
	if failCount <= 1 {
		return streamMinBackoff
	}
	shift := min(failCount-1, 6)
	d := streamMinBackoff << shift
	if d > streamMaxBackoff {
		return streamMaxBackoff
	}
	return d
}

func (w *FS) hasStreamableChunkLocked(buf *inodeBuf) bool {
	if !w.cfg.streamingEnabled() || buf == nil {
		return false
	}
	return buf.intervals.dirtyBytes() >= w.cfg.StreamingChunkBytes &&
		buf.intervals.hasFullAlignedChunk(w.cfg.StreamingChunkBytes)
}

func (w *FS) maybeSignalStreamLocked(buf *inodeBuf) bool {
	if !w.hasStreamableChunkLocked(buf) {
		return false
	}
	buf.streamReady = true
	return true
}

func (w *FS) wakeStreaming() {
	select {
	case w.streamCh <- struct{}{}:
	default:
	}
}

func (w *FS) streamLoop(bgCtx context.Context) {
	defer w.bgWG.Done()

	var (
		retryTimer *time.Timer
		retryCh    <-chan time.Time
	)
	stopRetryTimer := func() {
		if retryTimer == nil {
			return
		}
		if !retryTimer.Stop() {
			select {
			case <-retryTimer.C:
			default:
			}
		}
		retryCh = nil
	}
	defer stopRetryTimer()

	for {
		select {
		case <-bgCtx.Done():
			return
		case <-w.streamCh:
		case <-retryCh:
			retryCh = nil
		}
		if bgCtx.Err() != nil {
			return
		}
		w.dispatchStreamWork(bgCtx)

		if delay, waiting := w.nextStreamBackoffDelay(time.Now()); waiting {
			stopRetryTimer()
			if delay < time.Millisecond {
				delay = time.Millisecond
			}
			if retryTimer == nil {
				retryTimer = time.NewTimer(delay)
			} else {
				retryTimer.Reset(delay)
			}
			retryCh = retryTimer.C
		} else {
			stopRetryTimer()
		}
	}
}

func (w *FS) dispatchStreamWork(bgCtx context.Context) {
	now := time.Now()

	type streamJob struct {
		ino uint64
		buf *inodeBuf
	}

	var jobs []streamJob
	w.mu.Lock()
	for ino, buf := range w.inodes {
		if w.unlinkedInos[ino] || !buf.streamReady || buf.streamingActive {
			continue
		}
		if !buf.streamBackoffUntil.IsZero() && now.Before(buf.streamBackoffUntil) {
			continue
		}
		if !buf.inFlight.isEmpty() || len(buf.flushMu) > 0 || buf.flushWaiters.Load() > 0 {
			continue
		}
		if !w.hasStreamableChunkLocked(buf) {
			buf.streamReady = false
			continue
		}
		select {
		case w.bgStreamSem <- struct{}{}:
			buf.streamingActive = true
			jobs = append(jobs, streamJob{ino: ino, buf: buf})
		default:
			// Concurrency cap reached; completing workers re-signal streamCh.
			goto dispatch
		}
	}
dispatch:
	w.mu.Unlock()

	for _, job := range jobs {
		if bgCtx.Err() != nil {
			w.mu.Lock()
			job.buf.streamingActive = false
			w.mu.Unlock()
			<-w.bgStreamSem
			continue
		}
		w.bgWG.Add(1)
		go func(ino uint64, buf *inodeBuf) {
			var busy bool
			defer func() {
				hasMoreStream := false
				wakeBG := false
				w.mu.Lock()
				buf.streamingActive = false
				for _, b := range w.inodes {
					if !b.streamReady || b.streamingActive {
						continue
					}
					if b == buf && busy && (len(buf.flushMu) > 0 || buf.flushWaiters.Load() > 0) {
						continue
					}
					hasMoreStream = true
					break
				}
				if w.cfg.Policy == PolicyWriteBack && buf.hasPendingFlush() {
					wakeBG = true
				}
				w.mu.Unlock()
				<-w.bgStreamSem
				if hasMoreStream {
					w.wakeStreaming()
				}
				if wakeBG {
					w.wakeWorkers()
				}
				w.bgWG.Done()
			}()
			busy = w.streamFlushInode(bgCtx, ino, buf)
		}(job.ino, job.buf)
	}
}

func (w *FS) nextStreamBackoffDelay(now time.Time) (time.Duration, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()

	var (
		minRem time.Duration
		found  bool
	)
	for _, buf := range w.inodes {
		if !buf.streamReady || buf.streamingActive || buf.streamBackoffUntil.IsZero() {
			continue
		}
		rem := buf.streamBackoffUntil.Sub(now)
		if rem < 0 {
			rem = 0
		}
		if !found || rem < minRem {
			minRem = rem
			found = true
		}
	}
	return minRem, found
}

func (w *FS) recordStreamFailure(buf *inodeBuf, countOp bool, err error) {
	if countOp {
		w.failedOps.Add(1)
		w.recordCommitErr(err)
	}
	w.mu.Lock()
	buf.streamFailCount++
	buf.streamBackoffUntil = time.Now().Add(streamBackoffDuration(buf.streamFailCount))
	buf.streamReady = w.hasStreamableChunkLocked(buf)
	w.mu.Unlock()
}

func (w *FS) streamingBatchLimit() int {
	limit := int64(w.flushBatchLimit())
	if w.cfg.StreamingMaxBatchBytes > limit {
		limit = w.cfg.StreamingMaxBatchBytes
	}
	if limit > int64(math.MaxInt) {
		return math.MaxInt
	}
	return int(limit)
}

// streamFlushInode materializes a deferred temp inode when needed, enforces any
// pending truncate floor first, detaches completed aligned chunks into
// buf.inFlight without blocking foreground WriteAt, and uploads them via
// WriteSegments(expectedSize=nil). It loops across consecutively completed
// aligned batches without dropping back through streamCh unless ctx is
// canceled or a foreground Flush/Fsync/Drain waiter is queued on buf.flushMu.
// Returns true if buf.flushMu was already held or yielded to a waiter.
func (w *FS) streamFlushInode(ctx context.Context, ino uint64, buf *inodeBuf) bool {
	if IsTempIno(ino) {
		if err := w.materializeTempInoNoInline(ctx, ino, 0); err != nil {
			// commitTempBatch already accounted failedOps on create failure.
			w.recordStreamFailure(buf, false, err)
			return false
		}
	}

	w.mu.Lock()
	realIno := w.resolveInoLocked(ino)
	curBuf := w.inodes[realIno]
	if curBuf == nil || curBuf != buf || !buf.streamReady {
		w.mu.Unlock()
		return false
	}
	w.mu.Unlock()

	if buf.flushWaiters.Load() > 0 {
		return true
	}

	// Lock ordering: buf.flushMu before w.mu. Non-blocking tryLock ensures
	// foreground Flush/Fsync/Drain is never blocked behind streaming dispatch.
	if !buf.flushMu.tryLock() {
		return true
	}
	defer buf.flushMu.unlock()

	streamBatchLimit := w.streamingBatchLimit()

	for {
		if ctx.Err() != nil {
			return false
		}
		if buf.flushWaiters.Load() > 0 {
			return true
		}
		if !w.streamFlushBatch(ctx, realIno, buf, streamBatchLimit) {
			return false
		}
		// Under active spill backpressure, yield after each aligned batch so
		// bgLoop's flushLockedBuf can drain any unaligned spilled tails that
		// pin frozen spill files.
		if w.spill != nil && w.spill.HasWaiters() {
			return true
		}
	}
}

// refreshStagedWALLockedFlush refreshes an existing on-disk WAL for buf while
// buf.flushMu is held (strict lock ordering: flushMu -> stageMu -> mu).
// It waits out any concurrent foreground persistStageLockedBuf so no stale WAL
// can race ahead of a streaming commit or revision advance, and returns nil
// immediately with zero disk I/O if buf has no WAL staged on disk.
func (w *FS) refreshStagedWALLockedFlush(ctx context.Context, realIno uint64, buf *inodeBuf, syncNow bool) error {
	if w.stage == nil {
		return nil
	}
	resolver, hasResolver := inofs.As[inofs.NodeIDResolver](w.Inner)
	if !hasResolver {
		return nil
	}

	buf.stageMu.Lock()
	defer buf.stageMu.Unlock()

	w.mu.Lock()
	if w.inodes[realIno] != buf || !buf.stagedOnDisk {
		w.mu.Unlock()
		return nil
	}
	syncNow = syncNow || buf.stagedSynced
	buf.stagedDirtyGen = 0
	w.mu.Unlock()

	_, _, err := w.persistStageWithStageMuLocked(ctx, resolver, realIno, buf, syncNow, false, true)
	return err
}

// streamFlushBatch executes one aligned streaming upload batch for buf while
// buf.flushMu is held, releasing w.mu across remote I/O and returning true if
// another full aligned batch is immediately ready on buf.
func (w *FS) streamFlushBatch(
	ctx context.Context,
	realIno uint64,
	buf *inodeBuf,
	streamBatchLimit int,
) bool {
	// Apply any pending truncate floor before uploading chunks so old remote
	// bytes beyond truncateFloor can never leak back.
	for {
		w.mu.Lock()
		if w.unlinkedInos[realIno] || w.inodes[realIno] != buf {
			w.mu.Unlock()
			return false
		}
		if !buf.hasTruncate {
			break
		}
		floor := buf.truncateFloor
		// Atomically detach dirty truncate state into in-flight before
		// releasing w.mu so concurrent pure-extending SetAttr(Size) never
		// causes this committed floor to be replayed.
		buf.hasTruncate = false
		buf.truncateFloor = 0
		buf.inFlightHasTruncate = true
		buf.inFlightTruncateFloor = floor
		detachPending := buf.hasPendingSize && buf.pendingSize == floor
		if detachPending {
			buf.hasPendingSize = false
			buf.pendingSize = 0
			buf.inFlightHasPendingSize = true
			buf.inFlightPendingSize = floor
		}
		truncMutSnap := w.snapshotDirectMutLocked(realIno)
		truncContentSnap := w.snapshotContentMutLocked(realIno, buf)
		w.mu.Unlock()

		w.inFlightOps.Add(1)
		tAttr, err := w.Inner.SetAttr(ctx, realIno, inofs.SetAttrRequest{Size: &floor})
		w.inFlightOps.Add(-1)
		if err != nil {
			if errors.Is(err, inofs.ErrNotFound) {
				if deleted, _ := w.verifyRemoteDeleted(ctx, realIno); deleted {
					w.dropUnlinkedBuf(realIno, buf)
					return false
				}
			}
			w.mu.Lock()
			w.deleteOpenAttrLocked(realIno)
			if w.inodes[realIno] == buf {
				buf.restoreInFlightTruncateLocked(false)
				buf.unknownFlushRevGen++
				if w.contentMutIntervenedLocked(realIno, buf, truncContentSnap) {
					invalidateBufBaseAttrLocked(buf)
				}
			}
			w.mu.Unlock()
			w.recordStreamFailure(buf, true, err)
			return false
		}

		w.mu.Lock()
		if w.unlinkedInos[realIno] || w.inodes[realIno] != buf {
			w.deleteOpenAttrLocked(realIno)
			w.recordInodeFlushCommitLocked(realIno)
			w.mu.Unlock()
			return false
		}
		staleTruncAttrReply := w.directMutIntervenedLocked(realIno, truncMutSnap)
		staleTruncContentReply := w.contentMutIntervenedLocked(realIno, buf, truncContentSnap)
		buf.inFlightHasTruncate = false
		buf.inFlightTruncateFloor = 0
		if detachPending {
			buf.inFlightHasPendingSize = false
			buf.inFlightPendingSize = 0
		}
		buf.flushGen++
		buf.recordFlushCommittedAttrLocked(tAttr, tAttr.Revision > 0, true)
		w.flushDoneSeq++
		w.recordInodeFlushCommitLocked(realIno)
		var (
			needTruncRefresh bool
			truncSyncNow     bool
		)
		baseChanged := false
		if staleTruncContentReply {
			baseChanged = w.reconcileStaleFlushBaseAttrLocked(buf, tAttr, tAttr.Revision > 0, buf.contentMutGen != truncContentSnap.gen)
		} else {
			updateBufCommittedAttrLocked(buf, tAttr)
			baseChanged = tAttr.Revision > 0
		}
		if !staleTruncAttrReply && tAttr.Kind == inofs.KindRegular {
			w.setOpenAttrLocked(realIno, tAttr)
		} else {
			w.deleteOpenAttrLocked(realIno)
		}
		if baseChanged {
			buf.stageOpID = newStageOpID()
			if buf.stagedOnDisk {
				buf.stagedDirtyGen = 0
				truncSyncNow = buf.stagedSynced
			}
			needTruncRefresh = w.stage != nil
		}
		if !buf.hasTruncate && !needTruncRefresh {
			break
		}
		w.mu.Unlock()
		if needTruncRefresh {
			if rerr := w.refreshStagedWALLockedFlush(ctx, realIno, buf, truncSyncNow); rerr != nil {
				w.recordStreamFailure(buf, false, rerr)
				return false
			}
		}
	}

	// w.mu is held upon exiting the truncate loop above.
	if !buf.inFlight.isEmpty() {
		w.mu.Unlock()
		return false
	}
	moved := buf.intervals.moveAlignedChunksTo(&buf.inFlight, w.cfg.StreamingChunkBytes, w.cfg.StreamingMaxBatchBytes)
	if moved == 0 {
		buf.streamReady = false
		var stageToRemove string
		if !buf.hasPendingFlush() {
			buf.hasLogicalSize = false
			buf.bypassDebounce = false
			buf.flushed = true
			buf.detachActiveSpillLocked()
			stageToRemove = w.clearBufStageLocked(realIno, buf)
			w.syncBufAccountingLocked(buf)
			if w.inodes[realIno] == buf {
				delete(w.inodes, realIno)
				w.gcOpenAttrLocked(realIno)
				w.syncInoPinLocked(realIno)
			}
			w.recordInodeFlushCommitLocked(realIno)
		}
		w.mu.Unlock()
		if stageToRemove != "" && w.stage != nil {
			w.stage.RemoveFile(stageToRemove)
		}
		return false
	}
	if buf.inFlight.hasSpilled() {
		// Freeze and detach the active spill file so foreground writes start a
		// fresh spill file while streaming reads immutable ranges and reclaims
		// disk quota as older spill files drain to zero refs.
		buf.detachActiveSpillLocked()
	}
	refs := buf.inFlight.snapshotSpanRefs()
	partial := !buf.intervals.isEmpty() ||
		buf.hasTruncate ||
		buf.hasPendingSize ||
		!buf.meta.isEmpty() ||
		moved > int64(w.flushBatchLimit())
	var flightOpID string
	if !partial && buf.stageOpID != "" {
		flightOpID = buf.stageOpID
	} else {
		flightOpID = newStageOpID()
	}
	buf.inFlightOpID = flightOpID
	buf.inFlightDirtyGen = buf.dirtyGen
	buf.inFlightRefs = refs
	buf.inFlightPartial = partial
	buf.inFlightStreaming = true
	if buf.hasBaseRevision && buf.baseRevision > 0 {
		buf.inFlightBaseRev = buf.baseRevision
	} else {
		buf.inFlightBaseRev = 0
	}
	buf.inFlightBaseSize = buf.baseSize
	buf.inFlightHasBaseSize = buf.hasBaseSize
	buf.inFlightLogicalSize = buf.effectiveDirtySize()
	buf.inFlightHasTruncate = false
	buf.inFlightTruncateFloor = 0
	buf.inFlightHasPendingSize = false
	buf.inFlightPendingSize = 0

	var targetMtime *time.Time
	if buf.meta != nil && buf.meta.mtime != nil {
		mt := *buf.meta.mtime
		targetMtime = &mt
	} else if buf.hasLastModTime && !buf.lastModTime.IsZero() {
		mt := buf.lastModTime
		targetMtime = &mt
	}

	buf.intervalGen++
	buf.streamReady = w.hasStreamableChunkLocked(buf)
	w.syncBufAccountingLocked(buf)
	needPreRefresh := w.stage != nil
	stagedSynced := buf.stagedSynced
	streamMutSnap := w.snapshotDirectMutLocked(realIno)
	streamContentSnap := w.snapshotContentMutLocked(realIno, buf)
	w.mu.Unlock()

	refsReleased := false
	releaseRefs := func() {
		if !refsReleased {
			refsReleased = true
			releaseSpanRefs(refs)
		}
	}
	defer releaseRefs()

	if needPreRefresh {
		if rerr := w.refreshStagedWALLockedFlush(ctx, realIno, buf, stagedSynced); rerr != nil {
			w.mu.Lock()
			buf.clearInFlightMetaLocked()
			buf.intervals.restoreUnder(&buf.inFlight)
			buf.intervalGen++
			buf.streamFailCount++
			buf.streamBackoffUntil = time.Now().Add(streamBackoffDuration(buf.streamFailCount))
			buf.streamReady = w.hasStreamableChunkLocked(buf)
			w.syncBufAccountingLocked(buf)
			w.mu.Unlock()
			releaseRefs()
			return false
		}
	}

	var (
		committedAttr    inofs.Attr
		hasCommittedAttr bool
	)
	w.inFlightOps.Add(1)
	w.cfg.Perf.RecordCommitEnqueue()
	batchNum := 0
	err := streamSpanRefBatches(refs, streamBatchLimit, func(segs []inofs.WriteSegment, final bool) error {
		var batchMtime *time.Time
		if final {
			batchMtime = targetMtime
		}
		idem := stageBatchIdempotencyKey(flightOpID, batchNum, final)
		writeCtx := withWriteCASOpts(ctx, idem, batchMtime)
		batchNum++
		wAttr, werr := inofs.ForwardWriteSegments(writeCtx, w.Inner, realIno, segs, nil)
		if werr == nil {
			hasCommittedAttr = true
			committedAttr = wAttr
		}
		return werr
	})
	w.inFlightOps.Add(-1)

	if err != nil {
		if errors.Is(err, inofs.ErrNotFound) {
			if deleted, _ := w.verifyRemoteDeleted(ctx, realIno); deleted {
				w.dropUnlinkedBuf(realIno, buf)
				releaseRefs()
				return false
			}
		}
		w.failedOps.Add(1)
		w.recordCommitErr(err)
		if w.spill != nil {
			w.spill.recordFlushError(err, !isTransientCommitErr(err))
		}
		var (
			needErrRefresh bool
			errSyncNow     bool
		)
		w.mu.Lock()
		staleContentReply := w.contentMutIntervenedLocked(realIno, buf, streamContentSnap)
		w.deleteOpenAttrLocked(realIno)
		buf.clearInFlightMetaLocked()
		buf.intervals.restoreUnder(&buf.inFlight)
		buf.intervalGen++
		buf.unknownFlushRevGen++
		if staleContentReply {
			invalidateBufBaseAttrLocked(buf)
		} else if hasCommittedAttr {
			updateBufCommittedAttrLocked(buf, committedAttr)
		}
		w.recordInodeFlushCommitLocked(realIno)
		if committedAttr.Revision > 0 || staleContentReply {
			buf.stageOpID = newStageOpID()
			if buf.stagedOnDisk {
				buf.stagedDirtyGen = 0
				errSyncNow = buf.stagedSynced
			}
			needErrRefresh = w.stage != nil && buf.hasPendingFlush()
		} else if errors.Is(err, inofs.ErrIdempotencyConflict) {
			buf.stageOpID = newStageOpID()
			if buf.stagedOnDisk {
				buf.stagedDirtyGen = 0
			}
		}
		buf.streamFailCount++
		buf.streamBackoffUntil = time.Now().Add(streamBackoffDuration(buf.streamFailCount))
		buf.streamReady = w.hasStreamableChunkLocked(buf)
		w.syncBufAccountingLocked(buf)
		w.mu.Unlock()
		releaseRefs()
		if needErrRefresh {
			_ = w.refreshStagedWALLockedFlush(ctx, realIno, buf, errSyncNow)
		}
		return false
	}

	var (
		stageToRemove   string
		keepStreaming   bool
		needPostRefresh bool
		postSyncNow     bool
	)
	w.mu.Lock()
	staleAttrReply := w.directMutIntervenedLocked(realIno, streamMutSnap)
	staleContentReply := w.contentMutIntervenedLocked(realIno, buf, streamContentSnap)
	buf.inFlight.clear()
	buf.clearInFlightMetaLocked()
	buf.streamFailCount = 0
	buf.streamBackoffUntil = time.Time{}
	buf.flushGen++
	buf.recordFlushCommittedAttrLocked(committedAttr, hasCommittedAttr, true)
	w.flushDoneSeq++
	w.recordInodeFlushCommitLocked(realIno)
	buf.streamReady = w.hasStreamableChunkLocked(buf)
	if !buf.hasPendingFlush() {
		buf.hasLogicalSize = false
		buf.bypassDebounce = false
		buf.flushed = true
		buf.detachActiveSpillLocked()
		stageToRemove = w.clearBufStageLocked(realIno, buf)
		w.syncBufAccountingLocked(buf)
		if w.inodes[realIno] == buf {
			delete(w.inodes, realIno)
			w.syncInoPinLocked(realIno)
		}
		if !staleAttrReply && hasCommittedAttr && committedAttr.Kind == inofs.KindRegular {
			w.setOpenAttrLocked(realIno, committedAttr)
		} else {
			w.deleteOpenAttrLocked(realIno)
		}
	} else {
		baseChanged := false
		if staleContentReply {
			baseChanged = w.reconcileStaleFlushBaseAttrLocked(buf, committedAttr, hasCommittedAttr, buf.contentMutGen != streamContentSnap.gen)
		} else if hasCommittedAttr {
			updateBufCommittedAttrLocked(buf, committedAttr)
			baseChanged = true
		}
		if !staleAttrReply && hasCommittedAttr && committedAttr.Kind == inofs.KindRegular {
			w.setOpenAttrLocked(realIno, committedAttr)
		} else {
			w.deleteOpenAttrLocked(realIno)
		}
		buf.stageOpID = newStageOpID()
		if buf.stagedOnDisk && (baseChanged || !staleContentReply) {
			buf.stagedDirtyGen = 0
		}
		if buf.stagedOnDisk {
			postSyncNow = buf.stagedSynced
		}
		needPostRefresh = w.stage != nil && w.inodes[realIno] == buf
		w.syncBufAccountingLocked(buf)
		keepStreaming = buf.streamReady && w.inodes[realIno] == buf
	}
	w.finishFlushLocked(releaseRefs)
	if stageToRemove != "" && w.stage != nil {
		w.stage.RemoveFile(stageToRemove)
	}

	var postRefreshErr error
	if needPostRefresh {
		postRefreshErr = w.refreshStagedWALLockedFlush(ctx, realIno, buf, postSyncNow)
	}

	w.streamingFlushes.Add(1)
	w.streamingBytes.Add(moved)
	w.completedOps.Add(1)
	w.cfg.Perf.RecordCommitSuccess()
	if postRefreshErr != nil {
		w.recordStreamFailure(buf, false, postRefreshErr)
		return false
	}
	return keepStreaming
}
