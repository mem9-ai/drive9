package writeback

import (
	"context"
	"errors"
	"sort"

	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* Sparse Lseek (SEEK_DATA / SEEK_HOLE) and Coherent CopyFileRange */

const copyRangeChunkBytes = 256 * 1024

// Lseek implements inofs.LseekFS with full coherence across uncommitted dirty
// writeback buffers, in-flight uploads, unmaterialized temp nodes, and pending
// truncations.
func (w *WritebackFS) Lseek(ctx context.Context, ino uint64, offset int64, whence int) (int64, error) {
	if offset < 0 || (whence != inofs.SeekData && whence != inofs.SeekHole) {
		return 0, inofs.ErrInvalid
	}

	w.mu.Lock()
	resolved := w.resolveInoLocked(ino)
	_, isTemp := w.tempNodes[resolved]
	buf := w.inodes[resolved]
	if !isTemp && (buf == nil || (!buf.hasDirtyData() && !buf.hasTruncate && !buf.hasPendingSize && !buf.hasLogicalSize)) {
		w.mu.Unlock()
		return inofs.ForwardLseek(ctx, w.Inner, resolved, offset, whence)
	}

	var (
		dirtyRanges      []byteRange
		dirtyLogicalSize int64
		hasTruncate      bool
		truncateFloor    int64
	)
	if buf != nil {
		dirtyRanges = mergedDirtyRanges(&buf.inFlight, &buf.intervals)
		dirtyLogicalSize = buf.effectiveDirtySize()
		hasTruncate = buf.hasTruncate
		truncateFloor = buf.truncateFloor
	}
	w.mu.Unlock()

	if isTemp {
		logicalSize := dirtyLogicalSize
		if offset >= logicalSize {
			return 0, inofs.ErrNXIO
		}
		if whence == inofs.SeekData {
			if off, ok := nextDataInRanges(dirtyRanges, offset, logicalSize); ok {
				return off, nil
			}
			return 0, inofs.ErrNXIO
		}
		pos := offset
		if end, covered := rangeCovering(dirtyRanges, pos); covered {
			pos = min(end, logicalSize)
		}
		return pos, nil
	}

	attr, err := w.Inner.GetAttr(ctx, resolved)
	if err != nil {
		return 0, err
	}
	if attr.Kind == inofs.KindDir {
		return 0, inofs.ErrIsDir
	}

	logicalSize := max(attr.Size, dirtyLogicalSize)
	if hasTruncate {
		logicalSize = dirtyLogicalSize
	}
	if offset >= logicalSize {
		return 0, inofs.ErrNXIO
	}

	validRemoteSize := attr.Size
	if hasTruncate && truncateFloor < validRemoteSize {
		validRemoteSize = truncateFloor
	}

	if whence == inofs.SeekData {
		dirtyOff, hasDirty := nextDataInRanges(dirtyRanges, offset, logicalSize)
		if hasDirty && dirtyOff == offset {
			return offset, nil
		}

		var (
			remoteOff int64
			hasRemote bool
		)
		if offset < validRemoteSize {
			rOff, rErr := inofs.ForwardLseek(ctx, w.Inner, resolved, offset, inofs.SeekData)
			if rErr == nil {
				if rOff < validRemoteSize {
					remoteOff = rOff
					hasRemote = true
				}
			} else if !errors.Is(rErr, inofs.ErrNXIO) {
				return 0, rErr
			}
		}

		switch {
		case hasDirty && hasRemote:
			return min(dirtyOff, remoteOff), nil
		case hasDirty:
			return dirtyOff, nil
		case hasRemote:
			return remoteOff, nil
		default:
			return 0, inofs.ErrNXIO
		}
	}

	// SeekHole: advance past dirty spans and intersect with remote hole extents.
	pos := offset
	for pos < logicalSize {
		if end, covered := rangeCovering(dirtyRanges, pos); covered {
			pos = min(end, logicalSize)
			continue
		}
		if pos >= validRemoteSize {
			return pos, nil
		}
		holeOff, hErr := inofs.ForwardLseek(ctx, w.Inner, resolved, pos, inofs.SeekHole)
		if hErr != nil {
			if errors.Is(hErr, inofs.ErrNXIO) {
				return pos, nil
			}
			return 0, hErr
		}
		if holeOff > validRemoteSize {
			holeOff = validRemoteSize
		}
		if holeOff < pos {
			holeOff = pos
		}
		if end, covered := rangeCovering(dirtyRanges, holeOff); covered {
			pos = min(end, logicalSize)
			continue
		}
		return min(holeOff, logicalSize), nil
	}
	return logicalSize, nil
}

func nextDataInRanges(ranges []byteRange, offset, limit int64) (int64, bool) {
	if len(ranges) == 0 || offset >= limit {
		return 0, false
	}
	idx := sort.Search(len(ranges), func(i int) bool {
		return ranges[i].end > offset
	})
	if idx >= len(ranges) {
		return 0, false
	}
	cand := max(offset, ranges[idx].start)
	if cand >= limit {
		return 0, false
	}
	return cand, true
}

func rangeCovering(ranges []byteRange, pos int64) (int64, bool) {
	if len(ranges) == 0 {
		return 0, false
	}
	idx := sort.Search(len(ranges), func(i int) bool {
		return ranges[i].end > pos
	})
	if idx >= len(ranges) || ranges[idx].start > pos {
		return 0, false
	}
	return ranges[idx].end, true
}

// CopyFileRange implements inofs.CopyRangeFS. Clean real inodes and large
// copies (>= StreamingChunkBytes) delegate to Inner so remote backends can
// perform extent-deduped server-side copies; smaller or dirty/temp-inode copies
// execute coherently through WritebackFS's own ReadAt/WriteAt buffers.
func (w *WritebackFS) CopyFileRange(
	ctx context.Context,
	srcIno uint64,
	srcOff int64,
	dstIno uint64,
	dstOff int64,
	length int64,
) (int64, error) {
	if srcOff < 0 || dstOff < 0 || length < 0 {
		return 0, inofs.ErrInvalid
	}
	if length == 0 {
		return 0, nil
	}

	if w.cfg.Policy == PolicyWriteSync {
		return inofs.ForwardCopyFileRange(ctx, w.Inner, srcIno, srcOff, dstIno, dstOff, length)
	}

	w.mu.Lock()
	resSrc := w.resolveInoLocked(srcIno)
	resDst := w.resolveInoLocked(dstIno)
	_, srcTemp := w.tempNodes[resSrc]
	_, dstTemp := w.tempNodes[resDst]
	srcBuf := w.inodes[resSrc]
	dstBuf := w.inodes[resDst]
	srcClean := !srcTemp && (srcBuf == nil || !srcBuf.hasPendingFlush())
	dstClean := !dstTemp && (dstBuf == nil || !dstBuf.hasPendingFlush())
	effectiveLen := length
	if srcTemp {
		var srcSize int64
		if srcBuf != nil {
			srcSize = srcBuf.effectiveDirtySize()
		}
		if srcOff >= srcSize {
			effectiveLen = 0
		} else {
			effectiveLen = min(length, srcSize-srcOff)
		}
	}
	sameInode := resSrc == resDst
	w.mu.Unlock()

	if srcClean && dstClean {
		return inofs.ForwardCopyFileRange(ctx, w.Inner, resSrc, srcOff, resDst, dstOff, length)
	}

	if w.cfg.StreamingChunkBytes > 0 && effectiveLen >= w.cfg.StreamingChunkBytes {
		if err := w.flushInodeWithTimeout(ctx, srcIno, w.cfg.commitWaitTimeout()); err != nil {
			return 0, err
		}
		if !sameInode {
			if err := w.flushInodeWithTimeout(ctx, dstIno, w.cfg.commitWaitTimeout()); err != nil {
				return 0, err
			}
		}
		w.mu.Lock()
		resSrc = w.resolveInoLocked(srcIno)
		resDst = w.resolveInoLocked(dstIno)
		w.mu.Unlock()
		return inofs.ForwardCopyFileRange(ctx, w.Inner, resSrc, srcOff, resDst, dstOff, length)
	}

	return w.copyFileRangeBuffered(ctx, srcIno, srcOff, dstIno, dstOff, length)
}

func (w *WritebackFS) copyFileRangeBuffered(
	ctx context.Context,
	srcIno uint64,
	srcOff int64,
	dstIno uint64,
	dstOff int64,
	length int64,
) (int64, error) {
	srcAttr, err := w.GetAttr(ctx, srcIno)
	if err != nil {
		return 0, err
	}
	if srcAttr.Kind == inofs.KindDir {
		return 0, inofs.ErrIsDir
	}
	dstAttr, err := w.GetAttr(ctx, dstIno)
	if err != nil {
		return 0, err
	}
	if dstAttr.Kind == inofs.KindDir {
		return 0, inofs.ErrIsDir
	}
	if srcOff >= srcAttr.Size {
		return 0, nil
	}

	toCopy := min(length, srcAttr.Size-srcOff)
	bufSize := int(min(toCopy, int64(copyRangeChunkBytes)))
	pb, buf := ioBufPool.get(bufSize)
	defer ioBufPool.put(pb)

	w.mu.Lock()
	sameInode := w.resolveInoLocked(srcIno) == w.resolveInoLocked(dstIno)
	w.mu.Unlock()

	// Copy backwards when overlapping forward within the same inode so earlier
	// writes do not clobber unread source bytes.
	if sameInode && dstOff > srcOff && dstOff < srcOff+toCopy {
		var copied int64
		for remaining := toCopy; remaining > 0; {
			step := min(remaining, int64(len(buf)))
			rel := remaining - step
			n, rerr := w.ReadAt(ctx, srcIno, srcOff+rel, buf[:step])
			if rerr != nil {
				return copied, rerr
			}
			if n == 0 {
				break
			}
			wn, werr := w.WriteAt(ctx, dstIno, dstOff+rel, buf[:n])
			copied += int64(wn)
			if werr != nil {
				return copied, werr
			}
			if wn < n {
				break
			}
			remaining -= int64(n)
		}
		return copied, nil
	}

	var copied int64
	for copied < toCopy {
		want := min(toCopy-copied, int64(len(buf)))
		n, rerr := w.ReadAt(ctx, srcIno, srcOff+copied, buf[:want])
		if rerr != nil {
			return copied, rerr
		}
		if n == 0 {
			break
		}
		wn, werr := w.WriteAt(ctx, dstIno, dstOff+copied, buf[:n])
		copied += int64(wn)
		if werr != nil {
			return copied, werr
		}
		if wn < n {
			break
		}
	}
	return copied, nil
}

// ReadDirPage streams directory pages directly from Inner when dir has no
// pending deferred temp creates/deletes, patching any dirty file size/meta
// overlays onto the returned page in O(len(page)).
func (w *WritebackFS) ReadDirPage(ctx context.Context, ino uint64, cursor string, limit int) (inofs.DirPage, error) {
	w.mu.Lock()
	resDir := w.resolveInoLocked(ino)
	hasPendingDirMut := IsTempIno(resDir)
	if !hasPendingDirMut {
		for dk := range w.pendingDentries {
			if dk.parent == resDir || dk.parent == ino {
				hasPendingDirMut = true
				break
			}
		}
	}
	w.mu.Unlock()

	outerReceipt := inofs.LookupPinFrom(ctx)
	if !hasPendingDirMut && w.Inner != nil {
		if ds, ok := w.Inner.(inofs.DirStreamFS); ok {
			innerCtx, innerReceipt := w.wrapLookupPinCtx(ctx, outerReceipt)
			if innerReceipt != nil {
				defer innerReceipt.ReleaseAll(w.pinner)
			}
			page, err := ds.ReadDirPage(innerCtx, resDir, cursor, limit)
			if err != nil {
				return inofs.DirPage{}, err
			}
			w.mu.Lock()
			for i := range page.Entries {
				e := &page.Entries[i]
				realIno := e.Ino
				visIno := w.visibleInoLocked(realIno)
				if e.Attr != nil {
					a := *e.Attr
					if buf, ok := w.inodes[realIno]; ok {
						a.Size = buf.effectiveSize(a.Size)
						a.Blocks = inofs.CalcBlocks(a.Size)
						if buf.meta != nil {
							buf.meta.applyToAttr(&a)
						}
					}
					a.Ino = visIno
					e.Attr = &a
				}
				e.Ino = visIno
				w.adoptInnerLookupPinLocked(innerReceipt, outerReceipt, realIno, visIno)
			}
			w.mu.Unlock()
			return page, nil
		}
	}

	readDirCtx := ctx
	var fullReceipt *inofs.LookupPinReceipt
	if outerReceipt != nil {
		fullReceipt = inofs.NewLookupPinReceipt()
		readDirCtx = inofs.WithLookupPin(ctx, fullReceipt)
		defer fullReceipt.ReleaseAll(w)
	}
	entries, err := w.ReadDir(readDirCtx, ino)
	if err != nil {
		return inofs.DirPage{}, err
	}
	page, err := inofs.PaginateDirEntries(entries, cursor, limit)
	if err != nil {
		return inofs.DirPage{}, err
	}
	if fullReceipt != nil {
		for _, e := range page.Entries {
			if fullReceipt.Take(e.Ino) {
				outerReceipt.RecordPinned(e.Ino)
			}
		}
	}
	return page, nil
}
