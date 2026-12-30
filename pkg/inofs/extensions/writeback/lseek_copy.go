package writeback

import (
	"context"
	"errors"
	"sort"
	"strconv"
	"strings"

	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* Sparse Lseek (SEEK_DATA / SEEK_HOLE) and Coherent CopyFileRange */

// Lseek implements inofs.LseekFS with full coherence across uncommitted dirty
// writeback buffers, in-flight uploads, unmaterialized temp nodes, and pending
// truncations.
func (w *FS) Lseek(ctx context.Context, ino uint64, offset int64, whence int) (int64, error) {
	if offset < 0 || (whence != inofs.SeekData && whence != inofs.SeekHole) {
		return 0, inofs.ErrInvalid
	}

	w.mu.Lock()
	resolved := w.resolveInoLocked(ino)
	if w.unlinkedInos[resolved] {
		w.mu.Unlock()
		return 0, inofs.ErrNotFound
	}
	_, isTemp := w.tempNodes[resolved]
	buf := w.inodes[resolved]
	if !isTemp && (buf == nil || (!buf.hasDirtyData() && !buf.hasTruncate && !buf.inFlightHasTruncate && !buf.hasPendingSize && !buf.inFlightHasPendingSize && !buf.hasLogicalSize)) {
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
		truncateFloor, hasTruncate = buf.effectiveTruncateFloor()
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
// execute coherently through FS's own ReadAt/WriteAt buffers.
func (w *FS) CopyFileRange(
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
		n, err := inofs.ForwardCopyFileRange(ctx, w.Inner, srcIno, srcOff, dstIno, dstOff, length)
		if n > 0 || err != nil {
			w.mu.Lock()
			w.recordInodeFlushCommitLocked(dstIno)
			w.mu.Unlock()
		}
		return n, err
	}

	w.mu.Lock()
	resSrc := w.resolveInoLocked(srcIno)
	resDst := w.resolveInoLocked(dstIno)
	if w.unlinkedInos[resSrc] || w.unlinkedInos[resDst] {
		w.mu.Unlock()
		return 0, inofs.ErrNotFound
	}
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
		w.mu.Lock()
		mutTok := w.beginDirectMutLocked(resDst)
		contentTok := w.beginContentMutLocked(resDst)
		w.mu.Unlock()
		n, err := inofs.ForwardCopyFileRange(ctx, w.Inner, resSrc, srcOff, resDst, dstOff, length)
		w.mu.Lock()
		w.endDirectMutLocked(resDst, mutTok, nil)
		if n > 0 || err != nil {
			w.endContentMutLocked(resDst, contentTok)
			if buf := w.inodes[resDst]; buf != nil {
				clearBufBaseAttrLocked(buf)
			}
			w.recordInodeFlushCommitLocked(resDst)
		} else {
			w.abortContentMutLocked(resDst)
		}
		w.mu.Unlock()
		return n, err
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
		mutTok := w.beginDirectMutLocked(resDst)
		contentTok := w.beginContentMutLocked(resDst)
		w.mu.Unlock()
		n, err := inofs.ForwardCopyFileRange(ctx, w.Inner, resSrc, srcOff, resDst, dstOff, length)
		w.mu.Lock()
		w.endDirectMutLocked(resDst, mutTok, nil)
		if n > 0 || err != nil {
			w.endContentMutLocked(resDst, contentTok)
			if buf := w.inodes[resDst]; buf != nil {
				clearBufBaseAttrLocked(buf)
			}
			w.recordInodeFlushCommitLocked(resDst)
		} else {
			w.abortContentMutLocked(resDst)
		}
		w.mu.Unlock()
		return n, err
	}

	return inofs.CopyFileRangeFallback(ctx, w, resSrc, srcOff, resDst, dstOff, length)
}

const wbDirCursorPrefix = "wb-idx:"

func parseWBDirCursor(cursor string) (int, bool, error) {
	if strings.HasPrefix(cursor, wbDirCursorPrefix) {
		idx, err := strconv.Atoi(strings.TrimPrefix(cursor, wbDirCursorPrefix))
		if err != nil || idx < 0 {
			return 0, true, inofs.ErrInvalid
		}
		return idx, true, nil
	}
	return 0, false, nil
}

func sliceWBDirPage(entries []inofs.DirEntry, start int, limit int) inofs.DirPage {
	if start >= len(entries) {
		return inofs.DirPage{}
	}
	end := len(entries)
	if limit > 0 && start+limit < end {
		end = start + limit
	}
	nextCursor := ""
	if end < len(entries) {
		nextCursor = wbDirCursorPrefix + strconv.Itoa(end)
	}
	page := make([]inofs.DirEntry, end-start)
	copy(page, entries[start:end])
	return inofs.DirPage{Entries: page, NextCursor: nextCursor}
}

// ReadDirPage streams directory pages directly from Inner when dir has no
// pending deferred temp creates/deletes, patching any dirty file size/meta
// overlays onto the returned page in O(len(page)). Cursor domain ownership is
// sticky for the lifetime of a listing: locally issued "wb-idx:" cursors always
// remain on the merged ReadDir path, while opaque inner cursors always continue
// through Inner's DirStreamFS with pending-unlink filtering.
func (w *FS) ReadDirPage(ctx context.Context, ino uint64, cursor string, limit int) (inofs.DirPage, error) {
	wbStart, isWBCursor, err := parseWBDirCursor(cursor)
	if err != nil {
		return inofs.DirPage{}, err
	}

	var (
		ds           inofs.DirStreamFS
		hasDirStream bool
	)
	if w.Inner != nil {
		ds, hasDirStream = w.Inner.(inofs.DirStreamFS)
	}

	outerReceipt := inofs.LookupPinFrom(ctx)
	useLocalMerged := isWBCursor
	var (
		resDir      uint64
		snapUnlinks map[string]pendingUnlinkSnap
		preFlushGen uint64
	)
	if !useLocalMerged {
		w.mu.Lock()
		resDir = w.resolveInoLocked(ino)
		if cursor == "" {
			hasPendingDirMut := IsTempIno(resDir) || w.hasPendingUnlinkInDirLocked(resDir)
			if !hasPendingDirMut {
				for dk := range w.pendingDentries {
					if dk.parent == resDir || dk.parent == ino {
						hasPendingDirMut = true
						break
					}
				}
			}
			useLocalMerged = hasPendingDirMut
		}
		if !useLocalMerged && hasDirStream {
			snapUnlinks = w.snapshotPendingUnlinksInDirLocked(resDir)
			preFlushGen = w.flushCommitGen
		}
		w.mu.Unlock()
	}

	if !useLocalMerged && hasDirStream {
		const maxUnlinkIdentityRetries = 3
		type stalePageEntry struct {
			idx    int
			visIno uint64
		}
		curCursor := cursor
		ambiguousRetries := 0
		for first := true; ; first = false {
			if !first {
				w.mu.Lock()
				resDir = w.resolveInoLocked(ino)
				snapUnlinks = w.snapshotPendingUnlinksInDirLocked(resDir)
				preFlushGen = w.flushCommitGen
				w.mu.Unlock()
			}

			innerCtx, innerReceipt := w.wrapLookupPinCtx(ctx, outerReceipt)
			page, derr := ds.ReadDirPage(innerCtx, resDir, curCursor, limit)
			if derr != nil {
				if innerReceipt != nil {
					innerReceipt.ReleaseAll(w.pinner)
				}
				return inofs.DirPage{}, derr
			}
			resolvedNodeIDs, ambiguous := w.resolveSnapUnlinkNodeIDs(page.Entries, snapUnlinks)
			if ambiguous {
				if innerReceipt != nil {
					innerReceipt.ReleaseAll(w.pinner)
				}
				ambiguousRetries++
				if ambiguousRetries >= maxUnlinkIdentityRetries {
					return inofs.DirPage{}, inofs.ErrAgain
				}
				if ctxErr := ctx.Err(); ctxErr != nil {
					return inofs.DirPage{}, ctxErr
				}
				continue
			}

			w.mu.Lock()
			var filtered []inofs.DirEntry
			var staleEntries []stalePageEntry
			if len(page.Entries) > 0 {
				filtered = make([]inofs.DirEntry, 0, len(page.Entries))
			}
			for i := range page.Entries {
				e := page.Entries[i]
				realIno := e.Ino
				if w.isEntryFilteredByUnlinkLocked(resDir, e.Name, realIno, snapUnlinks, resolvedNodeIDs) {
					continue
				}
				visIno := w.visibleInoLocked(realIno)
				if e.Attr != nil {
					if w.inodeFlushedSinceLocked(realIno, preFlushGen) {
						e.Attr = nil
						staleEntries = append(staleEntries, stalePageEntry{
							idx:    len(filtered),
							visIno: visIno,
						})
					} else {
						a := *e.Attr
						if buf, ok := w.inodes[realIno]; ok {
							applyBufOverlayToAttrLocked(buf, &a)
						}
						a.Ino = visIno
						e.Attr = &a
					}
				}
				e.Ino = visIno
				w.adoptInnerLookupPinLocked(innerReceipt, outerReceipt, realIno, visIno)
				filtered = append(filtered, e)
			}
			w.mu.Unlock()

			if innerReceipt != nil {
				innerReceipt.ReleaseAll(w.pinner)
			}

			if len(staleEntries) > 0 {
				var omitted map[int]struct{}
				for _, se := range staleEntries {
					freshAttr, gerr := w.GetAttr(ctx, se.visIno)
					if gerr == nil {
						a := freshAttr
						filtered[se.idx].Attr = &a
					} else if errors.Is(gerr, inofs.ErrNotFound) {
						if omitted == nil {
							omitted = make(map[int]struct{})
						}
						omitted[se.idx] = struct{}{}
						if outerReceipt != nil && outerReceipt.Take(se.visIno) {
							w.UnpinIno(se.visIno)
						}
					} else {
						filtered[se.idx].Attr = nil
					}
				}
				if len(omitted) > 0 {
					kept := filtered[:0]
					for i := range filtered {
						if _, drop := omitted[i]; !drop {
							kept = append(kept, filtered[i])
						}
					}
					filtered = kept
				}
			}

			if len(filtered) == 0 && page.NextCursor != "" && page.NextCursor != curCursor {
				if ctxErr := ctx.Err(); ctxErr != nil {
					return inofs.DirPage{}, ctxErr
				}
				curCursor = page.NextCursor
				continue
			}
			page.Entries = filtered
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
	var page inofs.DirPage
	if isWBCursor || (cursor == "" && useLocalMerged) {
		page = sliceWBDirPage(entries, wbStart, limit)
	} else {
		page, err = inofs.PaginateDirEntries(entries, cursor, limit)
		if err != nil {
			return inofs.DirPage{}, err
		}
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
