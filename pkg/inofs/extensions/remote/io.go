package remote

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* Unified Read / Write Byte Plane */

const (
	maxReadPlanRetries       = 3
	maxWriteRetries          = 6
	maxBlockPutRetries       = 4
	maxExtentSlicesPerCommit = 2048
)

func (f *FS) commitMtimeMs(casOpts inofs.WriteCASOptions) *int64 {
	if !f.commitWriteMtimeSupported() {
		return nil
	}
	if casOpts.Mtime == nil || casOpts.Mtime.IsZero() {
		return nil
	}
	ms := casOpts.Mtime.UnixMilli()
	if ms < 0 {
		return nil
	}
	return &ms
}

func isCommitWriteInvalidArgErr(err error) bool {
	var me *client.V2MetaError
	return errors.As(err, &me) &&
		me.StatusCode == http.StatusBadRequest &&
		me.Code == client.V2MetaErrCodeInvalidArgument
}

// commitWriteWithMtimeFallback executes POST /v2/meta/commit-write and handles
// mid-session server rollbacks cleanly: if a server that previously advertised
// commit_write_mtime rejects a request carrying mtime_ms with HTTP 400
// INVALID_ARGUMENT (e.g., strict JSON DisallowUnknownFields on a pre-#665
// replica), retry once without mtime_ms and latch commit_write_mtime off for
// the session when the retry succeeds.
func (f *FS) commitWriteWithMtimeFallback(
	ctx context.Context,
	req client.V2MetaCommitWriteRequest,
) (*client.V2MetaCommitWriteResponse, error) {
	reqCtx, cancel := f.attemptCtx(ctx)
	resp, err := f.cfg.Client.V2MetaCommitWrite(reqCtx, req)
	cancel()
	if err != nil && req.MtimeMs != nil && isCommitWriteInvalidArgErr(err) {
		req.MtimeMs = nil
		reqCtx2, cancel2 := f.attemptCtx(ctx)
		resp2, err2 := f.cfg.Client.V2MetaCommitWrite(reqCtx2, req)
		cancel2()
		if err2 == nil {
			f.disableCommitWriteMtime()
			return resp2, nil
		}
		if !isCommitWriteInvalidArgErr(err2) {
			f.disableCommitWriteMtime()
		}
		return nil, err2
	}
	return resp, err
}

func (f *FS) effectiveInlineThreshold(caps client.V2MetaCapabilities) int64 {
	limit := caps.InlineThreshold
	if limit <= 0 {
		limit = defaultInlineThreshold
	}
	if caps.MaxInlineBytes > 0 && caps.MaxInlineBytes < limit {
		limit = caps.MaxInlineBytes
	}
	return limit
}

func (f *FS) ReadAt(ctx context.Context, ino uint64, off int64, dst []byte) (int, error) {
	if off < 0 {
		return 0, inofs.ErrInvalid
	}
	if len(dst) == 0 {
		return 0, nil
	}
	nodeID, ok := f.nodes.nodeID(ino)
	if !ok {
		return 0, inofs.ErrStale
	}

	overallStart := time.Now()
	n, err := f.readAtOnce(ctx, ino, nodeID, off, dst)
	f.recordOp("read", err, overallStart, uint64(n))
	return n, err
}

func isExtentLayout(storageType, contentLayout string) bool {
	return storageType == "extent" || contentLayout == "extent"
}

func effectiveChunkWindow(caps client.V2MetaCapabilities) int64 {
	if caps.ChunkWindowSize > 0 {
		return caps.ChunkWindowSize
	}
	return defaultChunkWindowSize
}

func effectiveMaxBlockBytes(caps client.V2MetaCapabilities) int64 {
	if caps.MaxBlockSize > defaultMaxBlockSize {
		return caps.MaxBlockSize
	}
	return defaultMaxBlockSize
}

type readPlanSegment struct {
	baseOffset    int64
	coveredEnd    int64
	fileSize      int64
	revision      int64
	storageType   string
	contentLayout string
	inlineData    []byte
	hasInline     bool
	extents       []client.V2MetaReadExtent
}

// Classic plans must cover the promised range up to EOF or NextOffset.
// Explicit holes count as coverage. Only sparse layouts allow implicit gaps.
func (s *readPlanSegment) coversRange() bool {
	inline := int64(len(s.inlineData))
	if inline > s.fileSize {
		return false
	}
	if isExtentLayout(s.storageType, s.contentLayout) || inline >= s.coveredEnd-s.baseOffset {
		return true
	}
	pos := s.baseOffset + inline
	for _, ext := range s.extents {
		if ext.FileOffset < 0 || ext.FileOffset > pos {
			return false
		}
		if ext.Length >= s.coveredEnd-ext.FileOffset {
			return true
		}
		pos = max(pos, ext.FileOffset+ext.Length)
	}
	return false
}

// A cached plan can outlive the node version that admitted it.
func (f *FS) checkPublishedPlan(ino uint64, id string, rev, size int64) error {
	m, ok := f.nodes.metaOf(ino)
	if !ok {
		return inofs.ErrStale
	}
	if id != m.nodeID || rev <= 0 || rev != m.revision || size != m.size {
		return inofs.ErrConflictRevision
	}
	return nil
}

func (f *FS) observeReadPlan(ino uint64, nodeID string, plan *client.V2MetaReadPlanResponse, pinnedRev, off, end int64) error {
	if !f.isPublishedView() {
		f.nodes.intern(plan.Attr, 0)
		return nil
	}
	if err := f.validatePublishedReadPlanResponse(plan, nodeID); err != nil {
		return err
	}
	a := plan.Attr
	// Only a fresh first segment can advance the inode. Validate the payload
	// before letting a short or malformed plan change the live size.
	if m, ok := f.nodes.metaOf(ino); ok && m.nodeID == nodeID && pinnedRev == 0 && a.Revision > m.revision {
		if a.Kind != client.V2MetaKindFile || !a.HasMode {
			return publishedProtocolError("invalid published read-plan attributes")
		}
		seg, err := buildUncachedSegment(off, min(end, a.Size), plan)
		if err != nil {
			return err
		}
		if !seg.coversRange() {
			return inofs.ErrConflictRevision
		}
		if updated, prior, ok := f.nodes.updateExistingV2Attr(ino, a); ok && updated.Revision > prior.Revision {
			f.invalidateReadPlansOlderThan(ino, updated.Revision)
			if notify := f.cfg.OnPublishedRevision; notify != nil {
				notify(updated)
			}
		}
	}
	return f.checkPublishedPlan(ino, a.NodeID, a.Revision, a.Size)
}

func (f *FS) acquireReadPlanSegment(
	ctx context.Context,
	ino uint64,
	nodeID string,
	curOff int64,
	wantEnd int64,
	chunkWindow int64,
	pinnedRev int64,
) (*readPlanSegment, error) {
	if f.readPlans != nil {
		chunkIdx := curOff / chunkWindow
		chunkStart := chunkIdx * chunkWindow
		chunkEnd := chunkStart + chunkWindow

		entry, err := f.readPlans.getOrFetch(ctx, ino, chunkIdx, func(fctx context.Context) (*cachedReadPlan, error) {
			plan, perr := f.cfg.Client.V2MetaReadPlan(fctx, client.V2MetaReadPlanRequest{
				View:   f.cfg.View,
				NodeID: nodeID,
				Offset: chunkStart,
				Length: chunkWindow,
			})
			if perr != nil {
				return nil, perr
			}
			if verr := f.observeReadPlan(ino, nodeID, plan, pinnedRev, chunkStart, chunkEnd); verr != nil {
				return nil, verr
			}
			return buildCachedReadPlan(
				readPlanKey{ino: ino, chunkIdx: chunkIdx},
				chunkStart,
				chunkEnd,
				plan,
				f.readPlans.now(),
			)
		})
		if err != nil {
			return nil, err
		}
		if f.isPublishedView() {
			if err := f.checkPublishedPlan(ino, entry.nodeID, entry.revision, entry.fileSize); err != nil {
				f.readPlans.discard(entry)
				return nil, err
			}
		}
		if entry.covers(curOff) {
			coveredEnd := min(chunkEnd, entry.fileSize)
			if entry.nextOffset > 0 && entry.nextOffset < coveredEnd {
				coveredEnd = entry.nextOffset
			}
			if f.isPublishedView() && len(entry.extents) == 0 && !isExtentLayout(entry.storageType, entry.contentLayout) && int64(len(entry.inlineData)) < coveredEnd-entry.chunkStart {
				f.readPlans.discard(entry)
				return nil, inofs.ErrConflictRevision
			}
			return &readPlanSegment{
				baseOffset:    entry.chunkStart,
				coveredEnd:    coveredEnd,
				fileSize:      entry.fileSize,
				revision:      entry.revision,
				storageType:   entry.storageType,
				contentLayout: entry.contentLayout,
				inlineData:    entry.inlineData,
				hasInline:     entry.hasInline,
				extents:       entry.extents,
			}, nil
		}

		// The cached chunk plan was truncated before curOff (NextOffset > 0);
		// fetch the remaining sub-window directly from curOff.
		subLen := chunkEnd - curOff
		plan, err := f.cfg.Client.V2MetaReadPlan(ctx, client.V2MetaReadPlanRequest{
			View:             f.cfg.View,
			NodeID:           nodeID,
			Offset:           curOff,
			Length:           subLen,
			ExpectedRevision: pinnedRev,
		})
		if err != nil {
			return nil, err
		}
		if err := f.observeReadPlan(ino, nodeID, plan, pinnedRev, curOff, chunkEnd); err != nil {
			return nil, err
		}
		return buildUncachedSegment(curOff, min(chunkEnd, plan.Attr.Size), plan)
	}

	reqLen := chunkWindow
	if wantEnd > curOff {
		reqLen = wantEnd - curOff
	}
	plan, err := f.cfg.Client.V2MetaReadPlan(ctx, client.V2MetaReadPlanRequest{
		View:             f.cfg.View,
		NodeID:           nodeID,
		Offset:           curOff,
		Length:           reqLen,
		ExpectedRevision: pinnedRev,
	})
	if err != nil {
		return nil, err
	}
	maxEnd := plan.Attr.Size
	if reqLen > 0 && curOff+reqLen < maxEnd {
		maxEnd = curOff + reqLen
	}
	if err := f.observeReadPlan(ino, nodeID, plan, pinnedRev, curOff, maxEnd); err != nil {
		return nil, err
	}
	return buildUncachedSegment(curOff, maxEnd, plan)
}

func buildUncachedSegment(curOff, maxEnd int64, plan *client.V2MetaReadPlanResponse) (*readPlanSegment, error) {
	var (
		inlineData []byte
		hasInline  bool
	)
	if plan.InlineDataBase64 != "" {
		decoded, err := base64.StdEncoding.DecodeString(plan.InlineDataBase64)
		if err != nil {
			return nil, fmt.Errorf("decode inline read-plan: %w", err)
		}
		inlineData = decoded
		hasInline = true
	}
	coveredEnd := maxEnd
	if plan.NextOffset > curOff && plan.NextOffset < coveredEnd {
		coveredEnd = plan.NextOffset
	}
	return &readPlanSegment{
		baseOffset:    curOff,
		coveredEnd:    coveredEnd,
		fileSize:      plan.Attr.Size,
		revision:      plan.Attr.Revision,
		storageType:   plan.Attr.StorageType,
		contentLayout: plan.Attr.ContentLayout,
		inlineData:    inlineData,
		hasInline:     hasInline,
		extents:       sortExtentsIfNeeded(plan.Extents),
	}, nil
}

func (f *FS) readAtOnce(ctx context.Context, ino uint64, nodeID string, off int64, dst []byte) (int, error) {
	wantEnd := off + int64(len(dst))
	caps := f.currentCaps()
	chunkWindow := effectiveChunkWindow(caps)
	maxBlockBytes := effectiveMaxBlockBytes(caps)

	for retry := 0; retry < maxReadPlanRetries; retry++ {
		curOff := off
		var (
			pinnedRev   int64
			fileSize    int64 = -1
			restartPlan bool
		)

		for curOff < wantEnd {
			seg, err := f.acquireReadPlanSegment(ctx, ino, nodeID, curOff, wantEnd, chunkWindow, pinnedRev)
			if err != nil {
				if f.isRangeNotSatisfiable(err) {
					if curOff > off || (fileSize >= 0 && curOff < fileSize) {
						f.invalidateReadPlans(ino)
					}
					if curOff == off {
						return 0, nil
					}
					return int(curOff - off), nil
				}
				if f.isRevisionConflict(err) {
					f.invalidateReadPlans(ino)
					if pinnedRev != 0 && retry+1 < maxReadPlanRetries {
						restartPlan = true
						break
					}
				}
				return 0, f.mapError(err)
			}

			if f.isPublishedView() {
				if err := f.checkPublishedPlan(ino, nodeID, seg.revision, seg.fileSize); err != nil {
					return 0, err
				}
			}
			if pinnedRev != 0 && seg.revision != pinnedRev {
				if seg.revision > pinnedRev {
					f.invalidateReadPlansOlderThan(ino, seg.revision)
				} else {
					f.invalidateReadPlans(ino)
				}
				if retry+1 < maxReadPlanRetries {
					restartPlan = true
					break
				}
				return 0, inofs.ErrConflictRevision
			}

			fileSize = seg.fileSize
			pinnedRev = seg.revision

			if fileSize <= off {
				return 0, nil
			}
			targetEnd := min(wantEnd, fileSize)
			if curOff >= targetEnd {
				return int(targetEnd - off), nil
			}

			segEnd := min(targetEnd, seg.coveredEnd)
			if segEnd <= curOff {
				return int(curOff - off), nil
			}

			if f.isPublishedView() && len(seg.extents) == 0 && !isExtentLayout(seg.storageType, seg.contentLayout) && int64(len(seg.inlineData)) < segEnd-seg.baseOffset {
				return 0, inofs.ErrConflictRevision
			}
			if seg.hasInline {
				relOff := curOff - seg.baseOffset
				if relOff >= 0 && relOff < int64(len(seg.inlineData)) {
					copied := copy(dst[curOff-off:segEnd-off], seg.inlineData[relOff:])
					curOff += int64(copied)
				}
				if curOff >= targetEnd {
					return int(curOff - off), nil
				}
				if curOff >= segEnd {
					continue
				}
				if len(seg.extents) == 0 {
					return int(curOff - off), nil
				}
			}

			isExtent := isExtentLayout(seg.storageType, seg.contentLayout)
			if len(seg.extents) == 0 {
				if isExtent {
					clear(dst[curOff-off : segEnd-off])
					curOff = segEnd
					if curOff >= targetEnd {
						break
					}
					continue
				}
				return int(curOff - off), nil
			}

			filledEnd, fetchErr := f.fillExtents(ctx, off, curOff, segEnd, dst, seg.extents, isExtent, maxBlockBytes)
			if fetchErr != nil {
				if isPresignExpiredErr(fetchErr) {
					f.invalidateReadPlans(ino)
					if retry+1 < maxReadPlanRetries {
						restartPlan = true
						break
					}
				}
				return 0, f.mapError(fetchErr)
			}

			if isExtent {
				curOff = segEnd
			} else if filledEnd > curOff {
				curOff = filledEnd
			} else {
				break
			}
			if curOff >= targetEnd {
				break
			}
		}

		if restartPlan {
			continue
		}
		if fileSize >= 0 {
			targetEnd := min(wantEnd, fileSize)
			if curOff > targetEnd {
				curOff = targetEnd
			}
		}
		return int(curOff - off), nil
	}
	return 0, inofs.ErrAgain
}

type extentFetchTask struct {
	ext       client.V2MetaReadExtent
	clipStart int64
	clipEnd   int64
}

func (f *FS) fillExtents(
	ctx context.Context,
	dstBaseOff int64,
	rangeStart int64,
	rangeEnd int64,
	dst []byte,
	extents []client.V2MetaReadExtent,
	isExtent bool,
	maxBlockBytes int64,
) (int64, error) {
	var (
		tasks []extentFetchTask
		pos   = rangeStart
	)
	for _, ext := range extents {
		extEnd := ext.FileOffset + ext.Length
		clipStart := max(rangeStart, ext.FileOffset)
		clipEnd := min(rangeEnd, extEnd)
		if clipEnd <= clipStart {
			continue
		}
		if isExtent && clipStart > pos {
			clear(dst[pos-dstBaseOff : clipStart-dstBaseOff])
		}
		if ext.IsHole {
			clear(dst[clipStart-dstBaseOff : clipEnd-dstBaseOff])
		} else {
			tasks = append(tasks, extentFetchTask{
				ext:       ext,
				clipStart: clipStart,
				clipEnd:   clipEnd,
			})
		}
		if clipEnd > pos {
			pos = clipEnd
		}
	}
	if isExtent && pos < rangeEnd {
		clear(dst[pos-dstBaseOff : rangeEnd-dstBaseOff])
		pos = rangeEnd
	}

	if len(tasks) == 0 {
		return pos, nil
	}
	if len(tasks) == 1 {
		if err := f.fillExtentTask(ctx, dstBaseOff, dst, tasks[0], maxBlockBytes); err != nil {
			return 0, err
		}
		return pos, nil
	}

	workers := min(f.cfg.ReadConcurrency, len(tasks))
	if workers < 1 {
		workers = 1
	}
	fetchCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	taskCh := make(chan extentFetchTask, len(tasks))
	for _, t := range tasks {
		taskCh <- t
	}
	close(taskCh)

	var (
		wg       sync.WaitGroup
		errOnce  sync.Once
		firstErr error
	)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for t := range taskCh {
				if fetchCtx.Err() != nil {
					return
				}
				if err := f.fillExtentTask(fetchCtx, dstBaseOff, dst, t, maxBlockBytes); err != nil {
					errOnce.Do(func() {
						firstErr = err
						cancel()
					})
					return
				}
			}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return 0, firstErr
	}
	return pos, nil
}

func (f *FS) fillExtentTask(
	ctx context.Context,
	dstBaseOff int64,
	dst []byte,
	t extentFetchTask,
	maxBlockBytes int64,
) error {
	objOff := t.ext.ObjectOffset + (t.clipStart - t.ext.FileOffset)
	needLen := t.clipEnd - t.clipStart
	dstSlice := dst[t.clipStart-dstBaseOff : t.clipEnd-dstBaseOff]

	if f.blockCache != nil && t.ext.BlockKey != "" {
		if f.blockCache.ReadRange(t.ext.BlockKey, objOff, needLen, dstSlice) {
			return nil
		}
		data, err := f.blockCache.fetchSingleflight(ctx, t.ext.BlockKey, func(fctx context.Context) ([]byte, error) {
			return f.fetchPresignedBlock(fctx, t.ext.URL, t.ext.Headers, maxBlockBytes)
		})
		if err == nil && objOff >= 0 && objOff+needLen <= int64(len(data)) {
			copy(dstSlice, data[objOff:objOff+needLen])
			return nil
		}
		if err != nil && (isPresignExpiredErr(err) || ctx.Err() != nil) {
			return err
		}
	}

	data, err := f.cfg.Client.V2MetaFetchPresignedRange(ctx, t.ext.URL, t.ext.Headers, objOff, needLen)
	if err != nil {
		return err
	}
	copy(dstSlice, data)
	return nil
}

func (f *FS) WriteAt(ctx context.Context, ino uint64, off int64, data []byte) (int, error) {
	if f.cfg.ReadOnly {
		return 0, inofs.ErrReadOnly
	}
	if off < 0 {
		return 0, inofs.ErrInvalid
	}
	if len(data) == 0 {
		return 0, nil
	}
	_, err := f.WriteSegments(ctx, ino, []inofs.WriteSegment{{Offset: off, Data: data}}, nil)
	if err != nil {
		return 0, err
	}
	return len(data), nil
}

func (f *FS) WriteSegments(
	ctx context.Context,
	ino uint64,
	segments []inofs.WriteSegment,
	expectedSize *int64,
) (inofs.Attr, error) {
	if f.cfg.ReadOnly {
		return inofs.Attr{}, inofs.ErrReadOnly
	}
	if expectedSize != nil && *expectedSize < 0 {
		return inofs.Attr{}, inofs.ErrInvalid
	}
	for _, seg := range segments {
		if seg.Offset < 0 {
			return inofs.Attr{}, inofs.ErrInvalid
		}
	}

	casOpts, _ := inofs.WriteCASFrom(ctx)
	strictCAS := casOpts.Strict && casOpts.ExpectedRevision > 0

	normalized := normalizeWriteSegments(segments, expectedSize)
	if len(normalized) == 0 {
		if expectedSize != nil {
			req := inofs.SetAttrRequest{Size: expectedSize}
			if strictCAS {
				req.ExpectedRevision = casOpts.ExpectedRevision
			}
			if casOpts.Mtime != nil && !casOpts.Mtime.IsZero() && casOpts.Mtime.UnixMilli() >= 0 {
				req.Mtime = casOpts.Mtime
			}
			return f.SetAttr(ctx, ino, req)
		}
		return f.GetAttr(ctx, ino)
	}

	var totalBytes uint64
	var maxEnd int64
	for _, seg := range normalized {
		totalBytes += uint64(len(seg.Data))
		if end := seg.Offset + int64(len(seg.Data)); end > maxEnd {
			maxEnd = end
		}
	}

	meta, ok := f.nodes.metaOf(ino)
	if !ok {
		return inofs.Attr{}, inofs.ErrStale
	}
	if strictCAS {
		meta.revision = casOpts.ExpectedRevision
	}

	overallStart := time.Now()
	attr, err := f.commitSegments(ctx, ino, meta, normalized, maxEnd, expectedSize, casOpts)
	f.recordOp("write", err, overallStart, totalBytes)
	return attr, err
}

func (f *FS) commitSegments(
	ctx context.Context,
	ino uint64,
	meta nodeMeta,
	segs []inofs.WriteSegment,
	maxEnd int64,
	expectedSize *int64,
	casOpts inofs.WriteCASOptions,
) (inofs.Attr, error) {
	caps := f.currentCaps()
	inlineLimit := f.effectiveInlineThreshold(caps)
	strictCAS := casOpts.Strict && casOpts.ExpectedRevision > 0
	if strictCAS {
		meta.revision = casOpts.ExpectedRevision
	}

	// Fast paths 1 & 2: single-segment inline commits on non-extent files.
	if len(segs) == 1 {
		for attempt := 0; attempt < maxWriteRetries; attempt++ {
			mtimeMs := f.commitMtimeMs(casOpts)
			if !strictCAS && meta.revision == 0 {
				if gerr := f.refreshMeta(ctx, ino, &meta); gerr != nil {
					return inofs.Attr{}, gerr
				}
			}

			if meta.storageType == "extent" || meta.contentLayout == "extent" {
				break
			}

			// Fast path 1: 1-RTT full replace_inline for non-extent files within inline limit.
			if expectedSize != nil && *expectedSize <= inlineLimit &&
				segs[0].Offset == 0 && int64(len(segs[0].Data)) == *expectedSize {
				resp, err := f.commitWriteWithMtimeFallback(ctx, client.V2MetaCommitWriteRequest{
					View:             f.cfg.View,
					NodeID:           meta.nodeID,
					Mode:             client.V2MetaCommitReplaceInline,
					ExpectedRevision: meta.revision,
					InlineDataBase64: base64.StdEncoding.EncodeToString(segs[0].Data),
					MtimeMs:          mtimeMs,
				})
				if err == nil {
					return f.finishCommitAttr(ctx, ino, resp, *expectedSize)
				}
				if client.IsV2MetaLayoutConflict(err) {
					if rerr := f.refreshMeta(ctx, ino, &meta); rerr != nil {
						return inofs.Attr{}, rerr
					}
					if strictCAS && meta.revision != casOpts.ExpectedRevision {
						return inofs.Attr{}, inofs.ErrConflictRevision
					}
					break
				}
				if strictCAS && client.IsV2MetaRevisionConflict(err) {
					return inofs.Attr{}, f.mutationError(err)
				}
				if attempt+1 < maxWriteRetries && ctx.Err() == nil {
					if isTransientWriteRetryable(ctx, err) {
						if berr := waitBackoff(ctx, retryDelay(attempt, err)); berr != nil {
							return inofs.Attr{}, berr
						}
						if strictCAS {
							if rerr := f.refreshMetaStrict(ctx, ino, &meta, casOpts.ExpectedRevision); rerr != nil {
								return inofs.Attr{}, rerr
							}
						} else {
							if rerr := f.refreshMeta(ctx, ino, &meta); rerr != nil {
								return inofs.Attr{}, rerr
							}
						}
						continue
					}
					if !strictCAS && client.IsV2MetaRevisionConflict(err) {
						if rerr := f.refreshMeta(ctx, ino, &meta); rerr != nil {
							return inofs.Attr{}, rerr
						}
						continue
					}
				}
				return inofs.Attr{}, f.mutationError(err)
			}

			// Fast path 2: 1-RTT patch_inline for db9 files without truncation shrink.
			if (meta.storageType == "" || meta.storageType == "db9") &&
				maxEnd <= inlineLimit &&
				(expectedSize == nil || *expectedSize == max(meta.size, maxEnd)) {
				resp, err := f.commitWriteWithMtimeFallback(ctx, client.V2MetaCommitWriteRequest{
					View:             f.cfg.View,
					NodeID:           meta.nodeID,
					Mode:             client.V2MetaCommitPatchInline,
					ExpectedRevision: meta.revision,
					InlineOffset:     segs[0].Offset,
					InlineDataBase64: base64.StdEncoding.EncodeToString(segs[0].Data),
					MtimeMs:          mtimeMs,
				})
				if err == nil {
					return f.finishCommitAttr(ctx, ino, resp, max(meta.size, maxEnd))
				}
				if client.IsV2MetaLayoutConflict(err) {
					if rerr := f.refreshMeta(ctx, ino, &meta); rerr != nil {
						return inofs.Attr{}, rerr
					}
					if strictCAS && meta.revision != casOpts.ExpectedRevision {
						return inofs.Attr{}, inofs.ErrConflictRevision
					}
					break
				}
				if strictCAS && client.IsV2MetaRevisionConflict(err) {
					return inofs.Attr{}, f.mutationError(err)
				}
				if attempt+1 < maxWriteRetries && ctx.Err() == nil {
					if isTransientWriteRetryable(ctx, err) {
						if berr := waitBackoff(ctx, retryDelay(attempt, err)); berr != nil {
							return inofs.Attr{}, berr
						}
						if strictCAS {
							if rerr := f.refreshMetaStrict(ctx, ino, &meta, casOpts.ExpectedRevision); rerr != nil {
								return inofs.Attr{}, rerr
							}
						} else {
							if rerr := f.refreshMeta(ctx, ino, &meta); rerr != nil {
								return inofs.Attr{}, rerr
							}
						}
						continue
					}
					if !strictCAS && client.IsV2MetaRevisionConflict(err) {
						if rerr := f.refreshMeta(ctx, ino, &meta); rerr != nil {
							return inofs.Attr{}, rerr
						}
						continue
					}
				}
				return inofs.Attr{}, f.mutationError(err)
			}

			break
		}
	}

	// Unified extent upload path: split into chunk/block pieces, pack small
	// pieces into shared blocks, and commit in sequential batches capped at
	// effectiveMaxExtentSlices(caps). Also transparently promotes db9/single
	// and s3/single files to extent in place.
	return f.commitExtentSegments(ctx, ino, meta, segs, expectedSize, caps, casOpts)
}

type extentPiece struct {
	chunk uint32
	off   uint32
	data  []byte
}

func (p extentPiece) fileEnd(chunkWindowSize int64) int64 {
	return int64(p.chunk)*chunkWindowSize + int64(p.off) + int64(len(p.data))
}

type preparedBlock struct {
	chunk  uint32
	off    uint32
	data   []byte
	sha256 string
}

type packedSliceRef struct {
	chunk    uint32
	off      uint32
	length   uint32
	bOff     uint32
	blockIdx int
}

func effectiveMaxExtentSlices(caps client.V2MetaCapabilities) int {
	limit := maxExtentSlicesPerCommit
	if caps.MaxCommitWrites > 0 && caps.MaxCommitWrites < limit {
		limit = caps.MaxCommitWrites
	}
	if limit < 1 {
		limit = 1
	}
	return limit
}

func buildDirtyBlocks(blocks []preparedBlock) ([]client.V2MetaDirtyBlock, map[string][]byte) {
	dirty := make([]client.V2MetaDirtyBlock, len(blocks))
	payloadBySHA := make(map[string][]byte, len(blocks))
	for i, b := range blocks {
		dirty[i] = client.V2MetaDirtyBlock{
			Chunk:  b.chunk,
			Off:    b.off,
			Size:   int64(len(b.data)),
			SHA256: b.sha256,
		}
		if _, exists := payloadBySHA[b.sha256]; !exists {
			payloadBySHA[b.sha256] = b.data
		}
	}
	return dirty, payloadBySHA
}

func (f *FS) commitExtentSegments(
	ctx context.Context,
	ino uint64,
	meta nodeMeta,
	segs []inofs.WriteSegment,
	expectedSize *int64,
	caps client.V2MetaCapabilities,
	casOpts inofs.WriteCASOptions,
) (inofs.Attr, error) {
	maxBlockSize := caps.MaxBlockSize
	if maxBlockSize <= 0 {
		maxBlockSize = defaultMaxBlockSize
	}
	chunkWindowSize := caps.ChunkWindowSize
	if chunkWindowSize <= 0 {
		chunkWindowSize = defaultChunkWindowSize
	}
	maxSlices := effectiveMaxExtentSlices(caps)
	pieces := splitExtentPieces(segs, maxBlockSize, chunkWindowSize)

	strictCAS := casOpts.Strict && casOpts.ExpectedRevision > 0
	expectedRev := casOpts.ExpectedRevision

	var lastAttr inofs.Attr
	batchIdx := 0
	for pos := 0; pos < len(pieces); {
		blocks, refs, consumed := packExtentBatch(pieces[pos:], maxBlockSize, chunkWindowSize, maxSlices)
		isFinal := pos+consumed >= len(pieces)

		var batchMaxEnd int64
		for _, p := range pieces[pos : pos+consumed] {
			if end := p.fileEnd(chunkWindowSize); end > batchMaxEnd {
				batchMaxEnd = end
			}
		}

		dirty, payloadBySHA := buildDirtyBlocks(blocks)

		var batchIdemKey string
		if casOpts.IdempotencyKey != "" {
			batchIdemKey = batchIdempotencyKey(casOpts.IdempotencyKey, batchIdx)
		} else if strictCAS {
			batchIdemKey = randomIdempotencyKey()
		}

		var (
			attr         inofs.Attr
			committedRev int64
			lastErr      error
			ok           bool
		)
		for attempt := 0; attempt < maxWriteRetries; attempt++ {
			if strictCAS {
				meta.revision = expectedRev
			} else if meta.revision == 0 {
				if gerr := f.refreshMeta(ctx, ino, &meta); gerr != nil {
					return inofs.Attr{}, gerr
				}
			}

			batchNewSize := max(meta.size, batchMaxEnd)
			if isFinal && expectedSize != nil {
				batchNewSize = *expectedSize
			}

			idemKey := batchIdemKey
			if idemKey == "" {
				idemKey = randomIdempotencyKey()
			}

			committed, commRev, retryable, err := f.commitExtentOnce(
				ctx, ino, meta, dirty, payloadBySHA, refs, batchNewSize, idemKey, strictCAS, f.commitMtimeMs(casOpts),
			)
			if err == nil {
				attr = committed
				committedRev = commRev
				ok = true
				break
			}
			lastErr = err
			if !retryable || attempt+1 >= maxWriteRetries {
				return inofs.Attr{}, f.mutationError(err)
			}
			if isTransientWriteRetryable(ctx, err) {
				if berr := waitBackoff(ctx, retryDelay(attempt, err)); berr != nil {
					return inofs.Attr{}, berr
				}
			}
			if strictCAS {
				meta.revision = expectedRev
				if casOpts.IdempotencyKey == "" && client.IsV2MetaUploadExpired(err) {
					batchIdemKey = randomIdempotencyKey()
				}
			} else {
				if rerr := f.refreshMeta(ctx, ino, &meta); rerr != nil {
					return inofs.Attr{}, rerr
				}
			}
		}
		if !ok {
			return inofs.Attr{}, f.mutationError(lastErr)
		}

		lastAttr = attr
		if strictCAS {
			if committedRev > 0 {
				expectedRev = committedRev
			} else {
				expectedRev = attr.Revision
			}
			meta.revision = expectedRev
		} else {
			meta.revision = attr.Revision
		}
		meta.size = attr.Size
		meta.storageType = attr.StorageType
		meta.contentLayout = attr.ContentLayout
		pos += consumed
		batchIdx++
	}
	return lastAttr, nil
}

func (f *FS) commitExtentOnce(
	ctx context.Context,
	ino uint64,
	meta nodeMeta,
	dirty []client.V2MetaDirtyBlock,
	payloadBySHA map[string][]byte,
	refs []packedSliceRef,
	newSize int64,
	idemKey string,
	strictCAS bool,
	mtimeMs *int64,
) (inofs.Attr, int64, bool, error) {
	if idemKey == "" {
		idemKey = randomIdempotencyKey()
	}
	allocCtx, allocCancel := f.attemptCtx(ctx)
	plan, err := f.cfg.Client.V2MetaAllocWrite(allocCtx, client.V2MetaAllocWriteRequest{
		View:             f.cfg.View,
		NodeID:           meta.nodeID,
		ExpectedRevision: meta.revision,
		NewSize:          newSize,
		IdempotencyKey:   idemKey,
		Blocks:           dirty,
	})
	allocCancel()
	if err != nil {
		retryable := (!strictCAS && ctx.Err() == nil && client.IsV2MetaRevisionConflict(err)) ||
			isTransientWriteRetryable(ctx, err)
		return inofs.Attr{}, 0, retryable, err
	}
	if plan.CommittedRevision > 0 {
		attr := f.resolveCommittedAttr(ctx, ino, plan.CommittedRevision, newSize)
		return attr, plan.CommittedRevision, false, nil
	}
	if len(plan.Blocks) != len(dirty) {
		return inofs.Attr{}, 0, false, fmt.Errorf("alloc-write returned %d blocks for %d dirty blocks", len(plan.Blocks), len(dirty))
	}

	if uerr := f.uploadAllocatedBlocks(ctx, meta.nodeID, plan, payloadBySHA); uerr != nil {
		if mapped := f.mapError(uerr); errors.Is(mapped, inofs.ErrNotFound) {
			return inofs.Attr{}, 0, false, f.disambiguateUploadNotFound(ctx, meta.nodeID, plan.UploadID, mapped)
		}
		retryable := (ctx.Err() == nil && client.IsV2MetaUploadExpired(uerr)) || isTransientWriteRetryable(ctx, uerr)
		return inofs.Attr{}, 0, retryable, uerr
	}

	slices := make([]client.V2MetaSlice, len(refs))
	for i, ref := range refs {
		blk := plan.Blocks[ref.blockIdx]
		slices[i] = client.V2MetaSlice{
			Chunk:     ref.chunk,
			Off:       ref.off,
			Len:       ref.length,
			BOff:      ref.bOff,
			BlockKey:  blk.BlockKey,
			BlockSize: blk.Size,
		}
	}

	commitResp, err := f.commitWriteWithMtimeFallback(ctx, client.V2MetaCommitWriteRequest{
		View:             f.cfg.View,
		NodeID:           meta.nodeID,
		Mode:             client.V2MetaCommitPatchExtent,
		ExpectedRevision: meta.revision,
		UploadID:         plan.UploadID,
		NewSize:          newSize,
		Slices:           slices,
		MtimeMs:          mtimeMs,
	})
	if err != nil {
		if mapped := f.mapError(err); errors.Is(mapped, inofs.ErrNotFound) {
			return inofs.Attr{}, 0, false, f.disambiguateUploadNotFound(ctx, meta.nodeID, plan.UploadID, mapped)
		}
		retryable := (ctx.Err() == nil && ((!strictCAS && client.IsV2MetaRevisionConflict(err)) ||
			client.IsV2MetaUploadExpired(err))) ||
			isTransientWriteRetryable(ctx, err)
		return inofs.Attr{}, 0, retryable, err
	}
	attr, ferr := f.finishCommitAttr(ctx, ino, commitResp, newSize)
	committedRev := attr.Revision
	if commitResp != nil && commitResp.CommittedRevision > 0 {
		committedRev = commitResp.CommittedRevision
	}
	return attr, committedRev, false, ferr
}

// disambiguateUploadNotFound distinguishes a missing/lost upload session from a
// genuinely deleted remote inode when /v2/meta/commit-write or
// /v2/meta/alloc-write/refresh returns HTTP 404 NOT_FOUND. Callers such as
// writeback treat inofs.ErrNotFound as proof that the remote inode was unlinked
// and drop dirty buffers and WAL state, so ErrNotFound must only be returned
// after V2MetaGetAttr explicitly confirms the inode itself is gone.
func (f *FS) disambiguateUploadNotFound(ctx context.Context, nodeID, uploadID string, err error) error {
	if !errors.Is(err, inofs.ErrNotFound) {
		return err
	}
	_, gerr := f.cfg.Client.V2MetaGetAttr(ctx, client.V2MetaGetAttrRequest{
		View:   f.cfg.View,
		NodeID: nodeID,
	})
	if gerr == nil {
		return fmt.Errorf("extent upload %s missing for live node %s: %w", uploadID, nodeID, inofs.ErrStale)
	}
	if client.IsV2MetaNotFound(gerr) {
		return err
	}
	mapped := f.mapError(gerr)
	if errors.Is(mapped, inofs.ErrNotFound) {
		return fmt.Errorf("confirm node %s after upload not found: %s", nodeID, mapped.Error())
	}
	return fmt.Errorf("confirm node %s after upload not found: %w", nodeID, mapped)
}

func (f *FS) uploadAllocatedBlocks(
	ctx context.Context,
	nodeID string,
	plan *client.V2MetaAllocWriteResponse,
	payloadBySHA map[string][]byte,
) error {
	// Deduplicate uploads by SHA256 within a single batch and skip server-deduped blocks.
	pending := make(map[string]client.V2MetaWriteBlock)
	var warmedKeys map[string]struct{}
	for _, blk := range plan.Blocks {
		if blk.SkipUpload {
			if f.blockCache != nil && blk.BlockKey != "" {
				if warmedKeys == nil {
					warmedKeys = make(map[string]struct{})
				}
				if _, seen := warmedKeys[blk.BlockKey]; !seen {
					warmedKeys[blk.BlockKey] = struct{}{}
					if payload := payloadBySHA[blk.SHA256]; len(payload) > 0 && !f.blockCache.Has(blk.BlockKey) {
						f.blockCache.Put(blk.BlockKey, payload)
					}
				}
			}
			continue
		}
		if _, seen := pending[blk.SHA256]; !seen {
			pending[blk.SHA256] = blk
		}
	}
	if len(pending) == 0 {
		return nil
	}

	for refreshAttempt := 0; refreshAttempt < 2; refreshAttempt++ {
		toUpload := make([]client.V2MetaWriteBlock, 0, len(pending))
		for _, blk := range pending {
			toUpload = append(toUpload, blk)
		}

		expiredSHAs, err := f.putBlocksParallel(ctx, toUpload, payloadBySHA)
		if err == nil && len(expiredSHAs) == 0 {
			return nil
		}
		if err != nil && len(expiredSHAs) == 0 {
			return err
		}
		if refreshAttempt+1 >= 2 {
			return err
		}

		// Refresh presigned URLs only for the blocks whose PUT hit expiry.
		refreshReqs := make([]client.V2MetaRefreshBlock, len(expiredSHAs))
		for i, sha := range expiredSHAs {
			refreshReqs[i] = client.V2MetaRefreshBlock{SHA256: sha}
		}
		refreshed, rerr := f.cfg.Client.V2MetaAllocWriteRefresh(ctx, client.V2MetaAllocWriteRefreshRequest{
			View:     f.cfg.View,
			NodeID:   nodeID,
			UploadID: plan.UploadID,
			Blocks:   refreshReqs,
		})
		if rerr != nil {
			return rerr
		}
		nextPending := make(map[string]client.V2MetaWriteBlock, len(refreshed.Blocks))
		for _, blk := range refreshed.Blocks {
			if blk.SkipUpload {
				continue
			}
			nextPending[blk.SHA256] = blk
		}
		pending = nextPending
		if len(pending) == 0 {
			return nil
		}
	}
	return nil
}

func (f *FS) putBlockWithRetry(
	ctx context.Context,
	blk client.V2MetaWriteBlock,
	payload []byte,
) error {
	var lastErr error
	for attempt := 0; attempt < maxBlockPutRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		reqCtx, cancel := f.attemptCtx(ctx)
		err := f.cfg.Client.V2MetaPutPresignedBlock(reqCtx, blk.URL, blk.Headers, payload)
		cancel()
		if err == nil {
			if f.blockCache != nil && blk.BlockKey != "" && len(payload) > 0 {
				f.blockCache.Put(blk.BlockKey, payload)
			}
			return nil
		}
		lastErr = err
		if isPresignExpiredErr(err) || !isTransientWriteRetryable(ctx, err) || attempt+1 >= maxBlockPutRetries {
			return err
		}
		delay := retryDelayWithJitter(attempt, err)
		f.cfg.Logger.Debug("retrying transient presigned block PUT",
			zap.String("block_key", blk.BlockKey),
			zap.Int("attempt", attempt+1),
			zap.Duration("backoff", delay),
			zap.Error(err))
		if berr := waitBackoff(ctx, delay); berr != nil {
			return berr
		}
	}
	return lastErr
}

func (f *FS) putBlocksParallel(
	ctx context.Context,
	blocks []client.V2MetaWriteBlock,
	payloadBySHA map[string][]byte,
) (expiredSHAs []string, firstErr error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(blocks) == 0 {
		return nil, nil
	}
	if len(blocks) == 1 {
		blk := blocks[0]
		payload := payloadBySHA[blk.SHA256]
		if err := f.putBlockWithRetry(ctx, blk, payload); err != nil {
			if isPresignExpiredErr(err) {
				return []string{blk.SHA256}, err
			}
			return nil, err
		}
		return nil, nil
	}

	workers := min(f.cfg.UploadConcurrency, len(blocks))
	if workers < 1 {
		workers = 1
	}
	putCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	ch := make(chan client.V2MetaWriteBlock, len(blocks))
	for _, blk := range blocks {
		ch <- blk
	}
	close(ch)

	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		expired  []string
		hardErr  error
		firstExp error
	)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for blk := range ch {
				if putCtx.Err() != nil {
					return
				}
				payload := payloadBySHA[blk.SHA256]
				err := f.putBlockWithRetry(putCtx, blk, payload)
				if err == nil {
					continue
				}
				mu.Lock()
				if isPresignExpiredErr(err) {
					expired = append(expired, blk.SHA256)
					if firstExp == nil {
						firstExp = err
					}
				} else if hardErr == nil {
					hardErr = err
					cancel()
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if hardErr != nil {
		return nil, hardErr
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(expired) > 0 {
		return expired, firstExp
	}
	return nil, nil
}

func (f *FS) finishCommitAttr(
	ctx context.Context,
	ino uint64,
	resp *client.V2MetaCommitWriteResponse,
	fallbackSize int64,
) (inofs.Attr, error) {
	f.invalidateReadPlans(ino)
	if resp != nil && resp.Attr != nil {
		interned := f.nodes.intern(*resp.Attr, 0)
		wantRev := resp.CommittedRevision
		if wantRev <= 0 {
			wantRev = resp.Attr.Revision
		}
		if wantRev > 0 && interned.Revision != wantRev {
			return f.nodes.attrFromV2(interned.Ino, *resp.Attr, wantRev), nil
		}
		return interned, nil
	}
	if resp != nil && resp.CommittedRevision > 0 {
		return f.resolveCommittedAttr(ctx, ino, resp.CommittedRevision, fallbackSize), nil
	}
	return f.GetAttr(ctx, ino)
}

func (f *FS) resolveCommittedAttr(ctx context.Context, ino uint64, committedRev, targetSize int64) inofs.Attr {
	f.invalidateReadPlans(ino)
	f.nodes.updateRevision(ino, committedRev, targetSize)

	fresh, gerr := f.GetAttr(ctx, ino)
	if gerr == nil && fresh.Revision == committedRev {
		return fresh
	}

	var attr inofs.Attr
	if gerr == nil {
		attr = fresh
	} else if cached, ok := f.nodes.attrOf(ino); ok {
		attr = cached
	} else {
		attr = inofs.Attr{
			Ino:   ino,
			Kind:  inofs.KindRegular,
			Mode:  normalizeMode(inofs.KindRegular, 0),
			Nlink: 1,
			UID:   *f.cfg.DefaultUID,
			GID:   *f.cfg.DefaultGID,
		}
	}
	attr.Ino = ino
	if attr.Kind == "" {
		attr.Kind = inofs.KindRegular
	}
	attr.Revision = committedRev
	if targetSize >= 0 {
		attr.Size = targetSize
		attr.Blocks = inofs.CalcBlocks(targetSize)
	}
	return attr
}

func (f *FS) refreshMeta(ctx context.Context, ino uint64, meta *nodeMeta) error {
	fresh, err := f.GetAttr(ctx, ino)
	if err != nil {
		return err
	}
	meta.revision = fresh.Revision
	meta.size = fresh.Size
	meta.storageType = fresh.StorageType
	meta.contentLayout = fresh.ContentLayout
	return nil
}

func (f *FS) refreshMetaStrict(ctx context.Context, ino uint64, meta *nodeMeta, expectedRev int64) error {
	fresh, err := f.GetAttr(ctx, ino)
	if err != nil {
		return err
	}
	if fresh.Revision != expectedRev {
		return inofs.ErrConflictRevision
	}
	meta.revision = expectedRev
	meta.size = fresh.Size
	meta.storageType = fresh.StorageType
	meta.contentLayout = fresh.ContentLayout
	return nil
}

/* Segment Normalization and Block Splitting Helpers */

func normalizeWriteSegments(segments []inofs.WriteSegment, expectedSize *int64) []inofs.WriteSegment {
	filtered := make([]inofs.WriteSegment, 0, len(segments))
	for _, seg := range segments {
		if len(seg.Data) == 0 {
			continue
		}
		data := seg.Data
		if expectedSize != nil {
			if seg.Offset >= *expectedSize {
				continue
			}
			if seg.Offset+int64(len(data)) > *expectedSize {
				data = data[:*expectedSize-seg.Offset]
			}
		}
		filtered = append(filtered, inofs.WriteSegment{Offset: seg.Offset, Data: data})
	}
	if len(filtered) <= 1 {
		return filtered
	}

	// Fast path: already strictly sorted and disjoint (the normal writeback case).
	disjointSorted := true
	for i := 1; i < len(filtered); i++ {
		prevEnd := filtered[i-1].Offset + int64(len(filtered[i-1].Data))
		if filtered[i].Offset <= prevEnd {
			disjointSorted = false
			break
		}
	}
	if disjointSorted {
		return filtered
	}

	// General path: apply segments in arrival order so later writes win on overlaps,
	// keeping the merged slice sorted and coalesced across adjacent ranges.
	var merged []inofs.WriteSegment
	for _, seg := range filtered {
		merged = mergeSegmentInto(merged, seg)
	}
	return merged
}

func mergeSegmentInto(merged []inofs.WriteSegment, seg inofs.WriteSegment) []inofs.WriteSegment {
	segStart := seg.Offset
	segEnd := seg.Offset + int64(len(seg.Data))

	// Find first interval whose end >= segStart (adjacent or overlapping).
	i := sort.Search(len(merged), func(idx int) bool {
		return merged[idx].Offset+int64(len(merged[idx].Data)) >= segStart
	})
	// Find first interval whose start > segEnd (strictly after seg).
	j := i
	for j < len(merged) && merged[j].Offset <= segEnd {
		j++
	}

	if i == j {
		cp := make([]byte, len(seg.Data))
		copy(cp, seg.Data)
		out := make([]inofs.WriteSegment, len(merged)+1)
		copy(out[:i], merged[:i])
		out[i] = inofs.WriteSegment{Offset: segStart, Data: cp}
		copy(out[i+1:], merged[i:])
		return out
	}

	newStart := min(segStart, merged[i].Offset)
	lastEnd := merged[j-1].Offset + int64(len(merged[j-1].Data))
	newEnd := max(segEnd, lastEnd)

	combined := make([]byte, newEnd-newStart)
	for k := i; k < j; k++ {
		copy(combined[merged[k].Offset-newStart:], merged[k].Data)
	}
	copy(combined[segStart-newStart:], seg.Data)

	out := make([]inofs.WriteSegment, 0, len(merged)-(j-i)+1)
	out = append(out, merged[:i]...)
	out = append(out, inofs.WriteSegment{Offset: newStart, Data: combined})
	out = append(out, merged[j:]...)
	return out
}

func splitExtentPieces(segs []inofs.WriteSegment, maxBlockSize, chunkWindowSize int64) []extentPiece {
	if maxBlockSize <= 0 {
		maxBlockSize = defaultMaxBlockSize
	}
	if chunkWindowSize <= 0 {
		chunkWindowSize = defaultChunkWindowSize
	}
	pieces := make([]extentPiece, 0, len(segs))
	for _, seg := range segs {
		pos := seg.Offset
		rem := seg.Data
		for len(rem) > 0 {
			chunk := pos / chunkWindowSize
			coff := pos % chunkWindowSize
			limit := min(int64(len(rem)), maxBlockSize, chunkWindowSize-coff)
			pieces = append(pieces, extentPiece{
				chunk: uint32(chunk),
				off:   uint32(coff),
				data:  rem[:limit],
			})
			pos += limit
			rem = rem[limit:]
		}
	}
	return pieces
}

// packExtentBatch builds one commit batch from pieces[0:], capping emitted
// slices at maxSlices so both alloc-write blocks and commit-write slices stay
// within server limits.
//
// When packing cannot reduce block count (at most one piece is smaller than
// effectiveBlockSize, e.g. single writes or sequential full-block streaming
// writes with an optional partial tail), it emits 1:1 unpacked zero-copy
// blocks preserving original (chunk, off) and BOff = 0.
//
// Otherwise it packs pieces sequentially into up to effectiveBlockSize buffers
// along a gap-free virtual cursor starting at 0, ensuring unique (vChunk, vOff),
// vOff + len(blk) <= chunkWindowSize, vStart + len(blk) <= newSize, and
// sum(distinct block sizes) <= newSize.
func packExtentBatch(
	pieces []extentPiece,
	maxBlockSize, chunkWindowSize int64,
	maxSlices int,
) (blocks []preparedBlock, refs []packedSliceRef, consumed int) {
	if len(pieces) == 0 {
		return nil, nil, 0
	}
	if maxBlockSize <= 0 {
		maxBlockSize = defaultMaxBlockSize
	}
	if chunkWindowSize <= 0 {
		chunkWindowSize = defaultChunkWindowSize
	}
	if maxSlices < 1 {
		maxSlices = 1
	}
	effBlock := min(maxBlockSize, chunkWindowSize)

	windowEnd := min(len(pieces), maxSlices)
	smallCount := 0
	for i := 0; i < windowEnd; i++ {
		if int64(len(pieces[i].data)) < effBlock {
			smallCount++
			if smallCount > 1 {
				break
			}
		}
	}
	if smallCount <= 1 {
		blocks = make([]preparedBlock, windowEnd)
		refs = make([]packedSliceRef, windowEnd)
		for i := 0; i < windowEnd; i++ {
			p := pieces[i]
			blocks[i] = preparedBlock{
				chunk: p.chunk,
				off:   p.off,
				data:  p.data,
			}
			refs[i] = packedSliceRef{
				chunk:    p.chunk,
				off:      p.off,
				length:   uint32(len(p.data)),
				bOff:     0,
				blockIdx: i,
			}
		}
		hashPreparedBlocks(blocks)
		return blocks, refs, windowEnd
	}

	var remBatchBytes int64
	for i := 0; i < windowEnd; i++ {
		remBatchBytes += int64(len(pieces[i].data))
	}

	var (
		vCursor int64
		curBuf  []byte
	)
	flushCur := func() {
		if len(curBuf) == 0 {
			return
		}
		blocks = append(blocks, preparedBlock{
			chunk: uint32(vCursor / chunkWindowSize),
			off:   uint32(vCursor % chunkWindowSize),
			data:  curBuf,
		})
		vCursor += int64(len(curBuf))
		curBuf = nil
	}

	refs = make([]packedSliceRef, 0, windowEnd)
	for consumed < windowEnd {
		p := pieces[consumed]
		need := int64(len(p.data))
		curEnd := vCursor + int64(len(curBuf))
		remInChunk := chunkWindowSize - (curEnd % chunkWindowSize)
		slicesNeeded := 1
		if need > remInChunk {
			slicesNeeded = 2
		}
		if len(refs) > 0 && len(refs)+slicesNeeded > maxSlices {
			break
		}

		rem := p.data
		off := p.off
		for len(rem) > 0 {
			pieceNeed := int64(len(rem))
			curLen := int64(len(curBuf))
			curEnd = vCursor + curLen
			remInChunk = chunkWindowSize - (curEnd % chunkWindowSize)
			remInBlock := effBlock - curLen

			// Flush curBuf before appending if rem does not fit into curBuf and
			// either fits cleanly before the virtual chunk boundary (avoiding a
			// split) or curBuf has less room than remInChunk (avoiding a 3-way split).
			if curLen > 0 && (pieceNeed > remInBlock || pieceNeed > remInChunk) {
				if pieceNeed <= remInChunk || remInBlock < remInChunk {
					flushCur()
					continue
				}
			}

			take := min(pieceNeed, remInBlock, remInChunk)

			// Zero-copy bypass when curBuf is empty and this chunk will flush
			// immediately (full block, virtual chunk boundary, or final piece).
			if len(curBuf) == 0 && (take == effBlock || take == remInChunk || (take == pieceNeed && consumed+1 == windowEnd)) {
				blockIdx := len(blocks)
				blocks = append(blocks, preparedBlock{
					chunk: uint32(vCursor / chunkWindowSize),
					off:   uint32(vCursor % chunkWindowSize),
					data:  rem[:take],
				})
				refs = append(refs, packedSliceRef{
					chunk:    p.chunk,
					off:      off,
					length:   uint32(take),
					bOff:     0,
					blockIdx: blockIdx,
				})
				vCursor += take
				remBatchBytes -= take
				rem = rem[take:]
				off += uint32(take)
				continue
			}

			if curBuf == nil {
				capHint := min(remBatchBytes, effBlock, remInChunk)
				if capHint < take {
					capHint = take
				}
				curBuf = make([]byte, 0, capHint)
			}
			bOff := uint32(len(curBuf))
			curBuf = append(curBuf, rem[:take]...)
			refs = append(refs, packedSliceRef{
				chunk:    p.chunk,
				off:      off,
				length:   uint32(take),
				bOff:     bOff,
				blockIdx: len(blocks),
			})
			remBatchBytes -= take
			rem = rem[take:]
			off += uint32(take)

			if int64(len(curBuf)) == effBlock || (vCursor+int64(len(curBuf)))%chunkWindowSize == 0 {
				flushCur()
			}
		}
		consumed++
	}
	flushCur()
	hashPreparedBlocks(blocks)
	return blocks, refs, consumed
}

func hashPreparedBlocks(blocks []preparedBlock) {
	n := len(blocks)
	if n == 0 {
		return
	}
	if n == 1 {
		sum := sha256.Sum256(blocks[0].data)
		blocks[0].sha256 = hex.EncodeToString(sum[:])
		return
	}
	workers := min(n, runtime.NumCPU())
	if workers <= 1 {
		for i := range blocks {
			sum := sha256.Sum256(blocks[i].data)
			blocks[i].sha256 = hex.EncodeToString(sum[:])
		}
		return
	}

	var nextIdx atomic.Int64
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			for {
				i := int(nextIdx.Add(1) - 1)
				if i >= n {
					return
				}
				sum := sha256.Sum256(blocks[i].data)
				blocks[i].sha256 = hex.EncodeToString(sum[:])
			}
		}()
	}
	wg.Wait()
}

const maxIdempotencyKeyLen = 200

func batchIdempotencyKey(baseKey string, batchIdx int) string {
	if baseKey == "" {
		return randomIdempotencyKey()
	}
	candidate := fmt.Sprintf("%s:b%d", baseKey, batchIdx)
	if len(candidate) <= maxIdempotencyKeyLen {
		return candidate
	}
	sum := sha256.Sum256([]byte(baseKey))
	return fmt.Sprintf("v2i-%s:b%d", hex.EncodeToString(sum[:]), batchIdx)
}

func randomIdempotencyKey() string {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return fmt.Sprintf("v2w-%d", time.Now().UnixNano())
	}
	return "v2w-" + hex.EncodeToString(buf[:])
}

/* Sparse Seek and Byte-Range Copy Operations */

// Lseek implements inofs.LseekFS for POSIX SEEK_DATA and SEEK_HOLE discovery.
func (f *FS) Lseek(ctx context.Context, ino uint64, offset int64, whence int) (int64, error) {
	if offset < 0 || (whence != inofs.SeekData && whence != inofs.SeekHole) {
		return 0, inofs.ErrInvalid
	}
	meta, ok := f.nodes.metaOf(ino)
	if !ok {
		return 0, inofs.ErrStale
	}
	if meta.kind == inofs.KindDir {
		return 0, inofs.ErrIsDir
	}

	caps := f.currentCaps()
	chunkWindow := effectiveChunkWindow(caps)
	chunkIdx := offset / chunkWindow

	// Fast path: reuse a cached read-plan for the starting chunk when present.
	useExtentWalk := false
	if f.readPlans != nil {
		if entry, hit := f.readPlans.get(ino, chunkIdx); hit {
			if offset >= entry.fileSize {
				return 0, inofs.ErrNXIO
			}
			if !isExtentLayout(entry.storageType, entry.contentLayout) {
				if whence == inofs.SeekData {
					return offset, nil
				}
				return entry.fileSize, nil
			}
			useExtentWalk = true
		}
	}

	if !useExtentWalk {
		if meta.kind == inofs.KindRegular && isExtentLayout(meta.storageType, meta.contentLayout) && meta.revision > 0 {
			useExtentWalk = true
		} else {
			attr, err := f.GetAttr(ctx, ino)
			if err != nil {
				return 0, err
			}
			if attr.Kind == inofs.KindDir {
				return 0, inofs.ErrIsDir
			}
			if offset >= attr.Size {
				return 0, inofs.ErrNXIO
			}
			if !isExtentLayout(attr.StorageType, attr.ContentLayout) {
				if whence == inofs.SeekData {
					return offset, nil
				}
				return attr.Size, nil
			}
			useExtentWalk = true
		}
	}

	if !useExtentWalk {
		return 0, inofs.ErrNXIO
	}
	return f.lseekExtent(ctx, ino, meta.nodeID, offset, whence, chunkWindow)
}

func (f *FS) lseekExtent(
	ctx context.Context,
	ino uint64,
	nodeID string,
	offset int64,
	whence int,
	chunkWindow int64,
) (int64, error) {
	for retry := 0; retry < maxReadPlanRetries; retry++ {
		cur := offset
		var (
			pinnedRev   int64
			fileSize    int64 = -1
			restartPlan bool
		)

		for fileSize < 0 || cur < fileSize {
			seg, err := f.acquireReadPlanSegment(ctx, ino, nodeID, cur, 0, chunkWindow, pinnedRev)
			if err != nil {
				if f.isRangeNotSatisfiable(err) {
					if cur > offset || (fileSize >= 0 && cur < fileSize) {
						f.invalidateReadPlans(ino)
						if retry+1 < maxReadPlanRetries {
							restartPlan = true
							break
						}
					}
					return 0, inofs.ErrNXIO
				}
				if f.isRevisionConflict(err) {
					f.invalidateReadPlans(ino)
					if pinnedRev != 0 && retry+1 < maxReadPlanRetries {
						restartPlan = true
						break
					}
				}
				return 0, f.mapError(err)
			}

			if pinnedRev != 0 && seg.revision != pinnedRev {
				if seg.revision > pinnedRev {
					f.invalidateReadPlansOlderThan(ino, seg.revision)
				} else {
					f.invalidateReadPlans(ino)
				}
				if retry+1 < maxReadPlanRetries {
					restartPlan = true
					break
				}
				return 0, inofs.ErrConflictRevision
			}

			fileSize = seg.fileSize
			pinnedRev = seg.revision

			if offset >= fileSize {
				return 0, inofs.ErrNXIO
			}
			if !isExtentLayout(seg.storageType, seg.contentLayout) {
				if whence == inofs.SeekData {
					return offset, nil
				}
				return fileSize, nil
			}
			if cur >= fileSize {
				break
			}

			segEnd := min(fileSize, seg.coveredEnd)
			if segEnd <= cur {
				break
			}

			if found, ok := scanExtentsForLseek(cur, segEnd, seg.extents, whence); ok {
				return found, nil
			}
			cur = segEnd
		}

		if restartPlan {
			continue
		}
		if whence == inofs.SeekHole {
			return fileSize, nil
		}
		return 0, inofs.ErrNXIO
	}
	return 0, inofs.ErrAgain
}

func scanExtentsForLseek(cur, segEnd int64, extents []client.V2MetaReadExtent, whence int) (int64, bool) {
	pos := cur
	for _, ext := range extents {
		extStart := ext.FileOffset
		extEnd := ext.FileOffset + ext.Length
		if extEnd <= pos {
			continue
		}
		if extStart >= segEnd {
			break
		}
		// Implicit hole gap before ext.
		if extStart > pos {
			if whence == inofs.SeekHole {
				return pos, true
			}
			pos = min(extStart, segEnd)
			if pos >= segEnd {
				return 0, false
			}
		}
		clipEnd := min(extEnd, segEnd)
		if ext.IsHole {
			if whence == inofs.SeekHole {
				return pos, true
			}
			pos = clipEnd
		} else {
			if whence == inofs.SeekData {
				return pos, true
			}
			pos = clipEnd
		}
		if pos >= segEnd {
			return 0, false
		}
	}
	// Trailing implicit hole gap [pos, segEnd).
	if pos < segEnd && whence == inofs.SeekHole {
		return pos, true
	}
	return 0, false
}

// CopyFileRange implements inofs.CopyRangeFS by reading from srcIno in bounded
// block-aligned chunks through the cached read plane and committing to dstIno
// via WriteSegments so aligned blocks trigger server-side SkipUpload dedup.
func (f *FS) CopyFileRange(
	ctx context.Context,
	srcIno uint64,
	srcOff int64,
	dstIno uint64,
	dstOff int64,
	length int64,
) (int64, error) {
	if f.cfg.ReadOnly {
		return 0, inofs.ErrReadOnly
	}
	if srcOff < 0 || dstOff < 0 || length < 0 {
		return 0, inofs.ErrInvalid
	}
	srcMeta, ok := f.nodes.metaOf(srcIno)
	if !ok {
		return 0, inofs.ErrStale
	}
	dstMeta, ok := f.nodes.metaOf(dstIno)
	if !ok {
		return 0, inofs.ErrStale
	}
	if srcMeta.kind == inofs.KindDir || dstMeta.kind == inofs.KindDir {
		return 0, inofs.ErrIsDir
	}
	if length == 0 {
		return 0, nil
	}

	caps := f.currentCaps()
	if caps.CopyRange {
		copied, fallback, err := f.copyFileRangeServer(ctx, srcMeta, dstIno, dstMeta, srcOff, dstOff, length)
		if !fallback {
			return copied, err
		}
	}

	blockSize := caps.MaxBlockSize
	if blockSize <= 0 {
		blockSize = defaultMaxBlockSize
	}
	copyChunk := defaultMaxBlockSize
	if blockSize >= copyChunk {
		copyChunk = blockSize
	} else {
		copyChunk = (copyChunk / blockSize) * blockSize
		if copyChunk == 0 {
			copyChunk = blockSize
		}
	}

	// Overlapping forward-shifting self-copy: copy chunks in reverse order so
	// unread source ranges are never overwritten before being read.
	if srcIno == dstIno && dstOff > srcOff && dstOff < srcOff+length {
		srcAttr, err := f.GetAttr(ctx, srcIno)
		if err != nil {
			return 0, err
		}
		if srcOff >= srcAttr.Size {
			return 0, nil
		}
		total := min(length, srcAttr.Size-srcOff)
		buf := make([]byte, min(total, copyChunk))
		var copied int64
		for rem := total; rem > 0; {
			step := min(rem, int64(len(buf)))
			pos := rem - step
			n, rerr := f.ReadAt(ctx, srcIno, srcOff+pos, buf[:step])
			if rerr != nil {
				return copied, rerr
			}
			if n == 0 {
				break
			}
			if _, werr := f.WriteSegments(ctx, dstIno, []inofs.WriteSegment{{Offset: dstOff + pos, Data: buf[:n]}}, nil); werr != nil {
				return copied, werr
			}
			copied += int64(n)
			rem -= step
		}
		return copied, nil
	}

	buf := make([]byte, min(length, copyChunk))
	var copied int64
	for copied < length {
		want := min(length-copied, int64(len(buf)))
		if copied == 0 && blockSize > 0 && srcOff%blockSize == dstOff%blockSize {
			if remToAlign := blockSize - (dstOff % blockSize); remToAlign > 0 && remToAlign < want {
				want = remToAlign
			}
		}
		n, rerr := f.ReadAt(ctx, srcIno, srcOff+copied, buf[:want])
		if rerr != nil {
			return copied, rerr
		}
		if n == 0 {
			break
		}
		if _, werr := f.WriteSegments(ctx, dstIno, []inofs.WriteSegment{{Offset: dstOff + copied, Data: buf[:n]}}, nil); werr != nil {
			return copied, werr
		}
		copied += int64(n)
		if int64(n) < want {
			break
		}
	}
	return copied, nil
}

func (f *FS) copyFileRangeServer(
	ctx context.Context,
	srcMeta nodeMeta,
	dstIno uint64,
	dstMeta nodeMeta,
	srcOff, dstOff, length int64,
) (copied int64, fallback bool, err error) {
	overallStart := time.Now()
	var lastErr error
	for attempt := 0; attempt < maxWriteRetries; attempt++ {
		if dstMeta.revision == 0 {
			if rerr := f.refreshMeta(ctx, dstIno, &dstMeta); rerr != nil {
				f.recordOp("copy_range", rerr, overallStart, 0)
				return 0, false, rerr
			}
		}
		resp, cerr := f.cfg.Client.V2MetaCopyRange(ctx, client.V2MetaCopyRangeRequest{
			View:                f.cfg.View,
			SrcNodeID:           srcMeta.nodeID,
			DstNodeID:           dstMeta.nodeID,
			SrcOffset:           srcOff,
			DstOffset:           dstOff,
			Length:              length,
			ExpectedDstRevision: dstMeta.revision,
		})
		if cerr == nil {
			if resp.DstAttr.NodeID != "" {
				f.nodes.intern(resp.DstAttr, 0)
			}
			f.invalidateReadPlans(dstIno)
			var opBytes uint64
			if resp.CopiedBytes > 0 {
				opBytes = uint64(resp.CopiedBytes)
			}
			f.recordOp("copy_range", nil, overallStart, opBytes)
			return resp.CopiedBytes, false, nil
		}
		lastErr = cerr
		if client.IsV2MetaCopyRangeFallback(cerr) {
			return 0, true, nil
		}
		if client.IsV2MetaRevisionConflict(cerr) && attempt+1 < maxWriteRetries {
			if rerr := f.refreshMeta(ctx, dstIno, &dstMeta); rerr != nil {
				f.recordOp("copy_range", rerr, overallStart, 0)
				return 0, false, rerr
			}
			continue
		}
		if isExtentTransientRetryable(cerr) && attempt+1 < maxWriteRetries {
			if berr := waitBackoff(ctx, retryDelay(attempt, cerr)); berr != nil {
				f.recordOp("copy_range", berr, overallStart, 0)
				return 0, false, berr
			}
			if rerr := f.refreshMeta(ctx, dstIno, &dstMeta); rerr != nil {
				f.recordOp("copy_range", rerr, overallStart, 0)
				return 0, false, rerr
			}
			continue
		}
		mapped := f.mutationError(cerr)
		f.recordOp("copy_range", mapped, overallStart, 0)
		return 0, false, mapped
	}
	mapped := f.mutationError(lastErr)
	f.recordOp("copy_range", mapped, overallStart, 0)
	return 0, false, mapped
}
