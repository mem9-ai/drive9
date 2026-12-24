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

func (w *WritebackFS) hasStreamableChunkLocked(buf *inodeBuf) bool {
	if !w.cfg.streamingEnabled() || buf == nil {
		return false
	}
	return buf.intervals.DirtyBytes() >= w.cfg.StreamingChunkBytes &&
		buf.intervals.HasFullAlignedChunk(w.cfg.StreamingChunkBytes)
}

func (w *WritebackFS) maybeSignalStreamLocked(buf *inodeBuf) bool {
	if !w.hasStreamableChunkLocked(buf) {
		return false
	}
	buf.streamReady = true
	return true
}

func (w *WritebackFS) wakeStreaming() {
	select {
	case w.streamCh <- struct{}{}:
	default:
	}
}

func (w *WritebackFS) streamLoop() {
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
		case <-w.bgCtx.Done():
			return
		case <-w.streamCh:
		case <-retryCh:
			retryCh = nil
		}
		if w.bgCtx.Err() != nil {
			return
		}
		w.dispatchStreamWork()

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

func (w *WritebackFS) dispatchStreamWork() {
	now := time.Now()

	type streamJob struct {
		ino uint64
		buf *inodeBuf
	}

	var jobs []streamJob
	w.mu.Lock()
	for ino, buf := range w.inodes {
		if !buf.streamReady || buf.streamingActive {
			continue
		}
		if !buf.streamBackoffUntil.IsZero() && now.Before(buf.streamBackoffUntil) {
			continue
		}
		if !buf.inFlight.IsEmpty() || len(buf.flushMu) > 0 || buf.flushWaiters.Load() > 0 {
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
		if w.bgCtx.Err() != nil {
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
			busy = w.streamFlushInode(w.bgCtx, ino, buf)
		}(job.ino, job.buf)
	}
}

func (w *WritebackFS) nextStreamBackoffDelay(now time.Time) (time.Duration, bool) {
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

func (w *WritebackFS) recordStreamFailure(buf *inodeBuf, countOp bool) {
	if countOp {
		w.failedOps.Add(1)
	}
	w.mu.Lock()
	buf.streamFailCount++
	buf.streamBackoffUntil = time.Now().Add(streamBackoffDuration(buf.streamFailCount))
	buf.streamReady = w.hasStreamableChunkLocked(buf)
	w.mu.Unlock()
}

func (w *WritebackFS) streamingBatchLimit() int {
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
func (w *WritebackFS) streamFlushInode(ctx context.Context, ino uint64, buf *inodeBuf) bool {
	if IsTempIno(ino) {
		if err := w.materializeTempInoNoInline(ctx, ino, 0); err != nil {
			// commitTempBatch already accounted failedOps on create failure.
			w.recordStreamFailure(buf, false)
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
	}
}

// streamFlushBatch executes one aligned streaming upload batch for buf while
// buf.flushMu is held, releasing w.mu across remote I/O and returning true if
// another full aligned batch is immediately ready on buf.
func (w *WritebackFS) streamFlushBatch(
	ctx context.Context,
	realIno uint64,
	buf *inodeBuf,
	streamBatchLimit int,
) bool {
	// Apply any pending truncate floor before uploading chunks so old remote
	// bytes beyond truncateFloor can never leak back.
	for {
		w.mu.Lock()
		if w.inodes[realIno] != buf {
			w.mu.Unlock()
			return false
		}
		if !buf.hasTruncate {
			break
		}
		floor := buf.truncateFloor
		snapTruncGen := buf.truncGen
		w.mu.Unlock()

		w.inFlightOps.Add(1)
		tAttr, err := w.Inner.SetAttr(ctx, realIno, inofs.SetAttrRequest{Size: &floor})
		w.inFlightOps.Add(-1)
		if err != nil {
			if errors.Is(err, inofs.ErrNotFound) {
				w.dropUnlinkedBuf(realIno, buf)
				return false
			}
			w.recordStreamFailure(buf, true)
			return false
		}

		w.mu.Lock()
		if w.inodes[realIno] != buf {
			w.mu.Unlock()
			return false
		}
		if tAttr.Revision > 0 {
			buf.baseRevision = tAttr.Revision
			buf.hasBaseRevision = true
			buf.baseRevErr = nil
			buf.stageOpID = newStageOpID()
			if buf.stagedOnDisk {
				buf.stagedDirtyGen = 0
			}
		}
		if buf.truncGen == snapTruncGen {
			buf.hasTruncate = false
			if buf.hasPendingSize && buf.pendingSize == floor {
				buf.hasPendingSize = false
			}
			break
		}
		w.mu.Unlock()
	}

	// w.mu is held upon exiting the truncate loop above.
	if !buf.inFlight.IsEmpty() {
		w.mu.Unlock()
		return false
	}
	moved := buf.intervals.MoveAlignedChunksTo(&buf.inFlight, w.cfg.StreamingChunkBytes, w.cfg.StreamingMaxBatchBytes)
	if moved == 0 {
		buf.streamReady = false
		w.mu.Unlock()
		return false
	}
	if buf.inFlight.HasSpilled() {
		// Freeze and detach the active spill file so foreground writes start a
		// fresh spill file while streaming reads immutable ranges and reclaims
		// disk quota as older spill files drain to zero refs.
		buf.detachActiveSpillLocked()
	}
	refs := buf.inFlight.snapshotSpanRefs()
	buf.intervalGen++
	buf.streamReady = w.hasStreamableChunkLocked(buf)
	w.syncBufAccountingLocked(buf)
	w.mu.Unlock()

	refsReleased := false
	releaseRefs := func() {
		if !refsReleased {
			refsReleased = true
			releaseSpanRefs(refs)
		}
	}
	defer releaseRefs()

	var committedAttr inofs.Attr
	w.inFlightOps.Add(1)
	err := streamSpanRefBatches(refs, streamBatchLimit, func(segs []inofs.WriteSegment, _ bool) error {
		wAttr, werr := inofs.ForwardWriteSegments(ctx, w.Inner, realIno, segs, nil)
		if werr == nil && wAttr.Revision > 0 {
			committedAttr = wAttr
		}
		return werr
	})
	w.inFlightOps.Add(-1)

	if err != nil {
		if errors.Is(err, inofs.ErrNotFound) {
			w.dropUnlinkedBuf(realIno, buf)
			releaseRefs()
			return false
		}
		w.failedOps.Add(1)
		w.mu.Lock()
		buf.intervals.RestoreUnder(&buf.inFlight)
		buf.intervalGen++
		if committedAttr.Revision > 0 {
			buf.baseRevision = committedAttr.Revision
			buf.hasBaseRevision = true
			buf.baseRevErr = nil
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
		return false
	}

	var (
		stageToRemove string
		keepStreaming bool
	)
	w.mu.Lock()
	buf.inFlight.Clear()
	buf.streamFailCount = 0
	buf.streamBackoffUntil = time.Time{}
	buf.flushGen++
	w.flushDoneSeq++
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
	} else {
		if committedAttr.Revision > 0 {
			buf.baseRevision = committedAttr.Revision
			buf.hasBaseRevision = true
			buf.baseRevErr = nil
		}
		buf.stageOpID = newStageOpID()
		if buf.stagedOnDisk {
			buf.stagedDirtyGen = 0
		}
		w.syncBufAccountingLocked(buf)
		keepStreaming = buf.streamReady && w.inodes[realIno] == buf
	}
	w.mu.Unlock()

	// Release snapshot spill refs before bumping counters so callers observing
	// StreamingStats see reclaimed spill disk quota immediately.
	releaseRefs()
	if stageToRemove != "" && w.stage != nil {
		w.stage.RemoveFile(stageToRemove)
	}

	w.streamingFlushes.Add(1)
	w.streamingBytes.Add(moved)
	w.completedOps.Add(1)
	return keepStreaming
}
