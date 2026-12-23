package writeback

import (
	"context"
	"errors"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* Flush Engine, Batch Materialization, Drain and Background Workers */

func (w *WritebackFS) bgLoop() {
	defer w.bgWG.Done()
	ticker := time.NewTicker(w.cfg.FlushInterval)
	defer ticker.Stop()

	for {
		select {
		case <-w.bgCtx.Done():
			return
		case <-w.bgWake:
		case <-ticker.C:
		}
		if w.bgCtx.Err() != nil {
			return
		}
		_ = w.flushTempBatch(w.bgCtx, w.cfg.MaxBatchCreates)
		_ = w.flushDirtyInodesParallel(w.bgCtx)
	}
}

func (w *WritebackFS) flushAllTempCreates(ctx context.Context) error {
	for {
		w.mu.Lock()
		remaining := len(w.tempNodes)
		w.mu.Unlock()
		if remaining == 0 {
			return nil
		}
		if err := w.flushTempBatch(ctx, w.cfg.MaxBatchCreates); err != nil {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
}

func (w *WritebackFS) materializeTempIno(ctx context.Context, tempIno uint64) error {
	for {
		w.mu.Lock()
		if _, resolved := w.tempToReal[tempIno]; resolved {
			w.mu.Unlock()
			return nil
		}
		if waitCh, inFlight := w.inFlightCreates[tempIno]; inFlight {
			w.mu.Unlock()
			select {
			case <-waitCh:
				continue
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		tn, exists := w.tempNodes[tempIno]
		if !exists {
			w.mu.Unlock()
			return nil
		}
		doneCh := make(chan struct{})
		w.inFlightCreates[tempIno] = doneCh
		prep := w.prepareCreateItemLocked(tn)
		w.mu.Unlock()

		return w.commitTempBatch(ctx, []preparedCreate{prep}, []chan struct{}{doneCh})
	}
}

type preparedCreate struct {
	tn         *tempNode
	item       inofs.BatchCreateItem
	tookInline bool
	metaFolded bool
	truncGen   uint64
	metaGen    uint64
}

func (w *WritebackFS) flushTempBatch(ctx context.Context, limit int) error {
	w.mu.Lock()
	if len(w.tempNodes) == 0 {
		w.mu.Unlock()
		return nil
	}

	var preps []preparedCreate
	var doneChans []chan struct{}

	// Compact tempOrder and pick up to limit non-inflight pending temp nodes.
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
		doneCh := make(chan struct{})
		w.inFlightCreates[tempIno] = doneCh
		preps = append(preps, w.prepareCreateItemLocked(tn))
		doneChans = append(doneChans, doneCh)
	}
	w.tempOrder = compacted
	w.mu.Unlock()

	if len(preps) == 0 {
		return nil
	}
	return w.commitTempBatch(ctx, preps, doneChans)
}

func (w *WritebackFS) prepareCreateItemLocked(tn *tempNode) preparedCreate {
	item := inofs.BatchCreateItem{
		ParentIno: w.resolveInoLocked(tn.parentIno),
		Name:      tn.name,
		Kind:      inofs.KindRegular,
		Mode:      tn.mode,
		UID:       tn.uid,
		GID:       tn.gid,
		Exclusive: tn.exclusive,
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
		}
		prep.metaFolded = buf.meta.atime == nil && buf.meta.ctime == nil && !buf.meta.killSUIDGID
	}
	// Inline payload in BatchCreate when file is single contiguous chunk from 0 <= MaxSegmentBytes.
	sz := buf.effectiveDirtySize()
	if sz > 0 && sz <= int64(w.cfg.MaxSegmentBytes) && buf.intervals.CoversRange(0, sz) && buf.inFlight.IsEmpty() {
		segs := buf.intervals.TakeSegments(w.cfg.MaxSegmentBytes)
		if len(segs) == 1 && segs[0].Offset == 0 && int64(len(segs[0].Data)) == sz {
			prep.item.Data = segs[0].Data
			buf.inFlight.Insert(0, segs[0].Data)
			prep.tookInline = true
		} else {
			for _, seg := range segs {
				buf.intervals.Insert(seg.Offset, seg.Data)
			}
		}
	}
	return prep
}

func (w *WritebackFS) commitTempBatch(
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

	results, rpcErr := inofs.ForwardBatchCreate(ctx, w.Inner, items)
	w.batchesFlushed.Add(1)

	var firstErr error
	var removeStages []uint64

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
			if firstErr == nil {
				firstErr = itemErr
			}
			if buf != nil && prep.tookInline {
				buf.intervals.RestoreUnder(&buf.inFlight)
				w.adjustAccountingLocked(buf, buf.totalBufferedBytes())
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
		if buf != nil {
			if prep.tookInline {
				buf.inFlight.Clear()
				if buf.truncGen == prep.truncGen {
					buf.hasTruncate = false
					buf.hasPendingSize = false
				}
				w.adjustAccountingLocked(buf, buf.totalBufferedBytes())
			}
			if prep.metaFolded && buf.metaGen == prep.metaGen {
				buf.meta = nil
			}
			delete(w.inodes, tn.tempIno)
			if buf.hasPendingFlush() {
				w.inodes[realIno] = buf
			} else if buf.stagedOnDisk {
				removeStages = append(removeStages, tn.tempIno)
			}
		}
		w.completedOps.Add(1)
		delete(w.inFlightCreates, tn.tempIno)
		close(doneChans[i])
	}
	w.mu.Unlock()

	if w.stage != nil {
		for _, id := range removeStages {
			w.stage.Remove(id)
		}
	}
	return firstErr
}

func (w *WritebackFS) flushInode(ctx context.Context, ino uint64) error {
	if IsTempIno(ino) {
		if err := w.materializeTempIno(ctx, ino); err != nil {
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
	buf.flushMu.Lock()
	defer buf.flushMu.Unlock()

	return w.flushLockedBuf(ctx, resolved, buf)
}

func (w *WritebackFS) flushLockedBuf(ctx context.Context, realIno uint64, buf *inodeBuf) error {
	w.mu.Lock()
	if !buf.hasPendingFlush() {
		w.mu.Unlock()
		return nil
	}
	segs := buf.intervals.TakeSegments(w.cfg.MaxSegmentBytes)
	for _, seg := range segs {
		buf.inFlight.Insert(seg.Offset, seg.Data)
	}
	var expectedSize *int64
	if buf.hasTruncate || buf.hasPendingSize {
		sz := buf.effectiveDirtySize()
		expectedSize = &sz
	}
	snapTruncGen := buf.truncGen
	var pendingMeta *dirtyMeta
	if !buf.meta.isEmpty() {
		cp := *buf.meta
		pendingMeta = &cp
	}
	snapMetaGen := buf.metaGen
	w.mu.Unlock()

	w.inFlightOps.Add(1)
	defer w.inFlightOps.Add(-1)

	var err error
	if len(segs) > 0 || expectedSize != nil {
		_, err = inofs.ForwardWriteSegments(ctx, w.Inner, realIno, segs, expectedSize)
	}
	if err == nil && pendingMeta != nil {
		_, err = w.Inner.SetAttr(ctx, realIno, pendingMeta.toSetAttrRequest())
	}

	if err != nil {
		if errors.Is(err, inofs.ErrNotFound) {
			// Inode was unlinked before async flush completed; drop stale buffer cleanly.
			w.mu.Lock()
			buf.inFlight.Clear()
			buf.intervals.Clear()
			buf.hasTruncate = false
			buf.hasPendingSize = false
			buf.meta = nil
			w.adjustAccountingLocked(buf, 0)
			delete(w.inodes, realIno)
			w.mu.Unlock()
			if w.stage != nil {
				w.stage.Remove(realIno)
			}
			return nil
		}
		w.failedOps.Add(1)
		w.mu.Lock()
		buf.intervals.RestoreUnder(&buf.inFlight)
		w.adjustAccountingLocked(buf, buf.totalBufferedBytes())
		w.mu.Unlock()
		return err
	}

	w.completedOps.Add(1)
	var removeStage bool
	var tempAlias uint64
	w.mu.Lock()
	buf.inFlight.Clear()
	if buf.truncGen == snapTruncGen {
		buf.hasTruncate = false
		buf.hasPendingSize = false
	}
	if buf.metaGen == snapMetaGen {
		buf.meta = nil
	}
	if !buf.hasPendingFlush() {
		buf.hasLogicalSize = false
		if buf.stagedOnDisk {
			buf.stagedOnDisk = false
			removeStage = true
			tempAlias = w.realToTemp[realIno]
		}
		w.adjustAccountingLocked(buf, 0)
		if w.inodes[realIno] == buf {
			delete(w.inodes, realIno)
		}
	} else {
		w.adjustAccountingLocked(buf, buf.totalBufferedBytes())
	}
	w.mu.Unlock()

	if removeStage && w.stage != nil {
		w.stage.Remove(realIno)
		if tempAlias != 0 {
			w.stage.Remove(tempAlias)
		}
	}
	return nil
}

func (w *WritebackFS) flushOneDirtyInode(ctx context.Context) error {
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

func (w *WritebackFS) flushDirtyInodesParallel(ctx context.Context) error {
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
// buffers, and metadata updates, returning the first error encountered.
func (w *WritebackFS) Drain(ctx context.Context) error {
	w.drainMu.Lock()
	defer w.drainMu.Unlock()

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
	return w.Inner.Drain(ctx)
}

// Stop flushes all pending data/metadata via Drain, shuts down background
// workers cleanly, releases any remaining budget, and stops Inner.
func (w *WritebackFS) Stop(ctx context.Context) error {
	drainErr := w.Drain(ctx)

	w.bgMu.Lock()
	w.bgStopped = true
	w.bgMu.Unlock()
	w.bgCancel()
	w.bgWG.Wait()

	// Release any still-charged budget if Drain failed (e.g. backend down).
	w.mu.Lock()
	for _, buf := range w.inodes {
		buf.intervals.Clear()
		buf.inFlight.Clear()
		w.adjustAccountingLocked(buf, 0)
	}
	w.mu.Unlock()

	stopErr := w.Inner.Stop(ctx)
	if drainErr != nil {
		w.cfg.Logger.Warn("writeback drain failed during stop", zap.Error(drainErr))
		return drainErr
	}
	return stopErr
}
