package remote

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* Unified Read / Write Byte Plane */

const (
	maxReadPlanRetries = 3
	maxWriteRetries    = 6
)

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
		return 0, inofs.ErrNotFound
	}

	overallStart := time.Now()
	n, err := f.readAtOnce(ctx, ino, nodeID, off, dst)
	f.recordOp("read", err, overallStart, uint64(n))
	return n, err
}

func (f *FS) readAtOnce(ctx context.Context, ino uint64, nodeID string, off int64, dst []byte) (int, error) {
	wantEnd := off + int64(len(dst))

	for retry := 0; retry < maxReadPlanRetries; retry++ {
		curOff := off
		var (
			pinnedRev   int64
			fileSize    int64 = -1
			restartPlan bool
		)

		for curOff < wantEnd {
			reqLen := wantEnd - curOff
			plan, err := f.cfg.Client.V2MetaReadPlan(ctx, client.V2MetaReadPlanRequest{
				View:             f.cfg.View,
				NodeID:           nodeID,
				Offset:           curOff,
				Length:           reqLen,
				ExpectedRevision: pinnedRev,
			})
			if err != nil {
				if isRangeNotSatisfiable(err) {
					if curOff == off {
						return 0, nil
					}
					return int(curOff - off), nil
				}
				if pinnedRev != 0 && client.IsV2MetaRevisionConflict(err) {
					restartPlan = true
					break
				}
				return 0, mapError(err)
			}

			f.nodes.intern(plan.Attr, 0)
			fileSize = plan.Attr.Size
			pinnedRev = plan.Attr.Revision

			if fileSize <= off {
				return 0, nil
			}
			targetEnd := min(wantEnd, fileSize)
			if curOff >= targetEnd {
				return int(targetEnd - off), nil
			}

			if plan.InlineDataBase64 != "" {
				decoded, decErr := base64.StdEncoding.DecodeString(plan.InlineDataBase64)
				if decErr != nil {
					return 0, fmt.Errorf("decode inline read-plan: %w", decErr)
				}
				copied := copy(dst[curOff-off:targetEnd-off], decoded)
				curOff += int64(copied)
				if curOff >= targetEnd || len(plan.Extents) == 0 {
					return int(curOff - off), nil
				}
			}

			if len(plan.Extents) == 0 {
				if plan.Attr.StorageType == "extent" || plan.Attr.ContentLayout == "extent" {
					clear(dst[curOff-off : targetEnd-off])
					return int(targetEnd - off), nil
				}
				return int(curOff - off), nil
			}

			filledEnd, fetchErr := f.fillExtents(ctx, off, targetEnd, dst, plan.Extents)
			if fetchErr != nil {
				if isPresignExpiredErr(fetchErr) && retry+1 < maxReadPlanRetries {
					restartPlan = true
					break
				}
				return 0, mapError(fetchErr)
			}

			if plan.NextOffset > curOff && plan.NextOffset < targetEnd {
				curOff = plan.NextOffset
				continue
			}
			if filledEnd > curOff {
				curOff = filledEnd
			} else {
				curOff = targetEnd
			}
			break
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
	baseOff int64,
	targetEnd int64,
	dst []byte,
	extents []client.V2MetaReadExtent,
) (int64, error) {
	var (
		tasks      []extentFetchTask
		maxCovered = baseOff
	)
	for _, ext := range extents {
		extEnd := ext.FileOffset + ext.Length
		clipStart := max(baseOff, ext.FileOffset)
		clipEnd := min(targetEnd, extEnd)
		if clipEnd <= clipStart {
			continue
		}
		if clipEnd > maxCovered {
			maxCovered = clipEnd
		}
		if ext.IsHole {
			clear(dst[clipStart-baseOff : clipEnd-baseOff])
			continue
		}
		tasks = append(tasks, extentFetchTask{
			ext:       ext,
			clipStart: clipStart,
			clipEnd:   clipEnd,
		})
	}

	if len(tasks) == 0 {
		return maxCovered, nil
	}
	if len(tasks) == 1 {
		t := tasks[0]
		objOff := t.ext.ObjectOffset + (t.clipStart - t.ext.FileOffset)
		data, err := f.cfg.Client.V2MetaFetchPresignedRange(ctx, t.ext.URL, t.ext.Headers, objOff, t.clipEnd-t.clipStart)
		if err != nil {
			return 0, err
		}
		copy(dst[t.clipStart-baseOff:t.clipEnd-baseOff], data)
		return maxCovered, nil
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
				objOff := t.ext.ObjectOffset + (t.clipStart - t.ext.FileOffset)
				data, err := f.cfg.Client.V2MetaFetchPresignedRange(fetchCtx, t.ext.URL, t.ext.Headers, objOff, t.clipEnd-t.clipStart)
				if err != nil {
					errOnce.Do(func() {
						firstErr = err
						cancel()
					})
					return
				}
				// Tasks operate on disjoint slices of dst.
				copy(dst[t.clipStart-baseOff:t.clipEnd-baseOff], data)
			}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return 0, firstErr
	}
	return maxCovered, nil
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

	normalized := normalizeWriteSegments(segments, expectedSize)
	if len(normalized) == 0 {
		if expectedSize != nil {
			return f.SetAttr(ctx, ino, inofs.SetAttrRequest{Size: expectedSize})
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
		return inofs.Attr{}, inofs.ErrNotFound
	}

	overallStart := time.Now()
	attr, err := f.commitSegments(ctx, ino, meta, normalized, maxEnd, expectedSize)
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
) (inofs.Attr, error) {
	caps := f.currentCaps()
	inlineLimit := f.effectiveInlineThreshold(caps)
	forceExtent := false

	var lastErr error
	for attempt := 0; attempt < maxWriteRetries; attempt++ {
		if meta.revision == 0 {
			fresh, gerr := f.GetAttr(ctx, ino)
			if gerr != nil {
				return inofs.Attr{}, gerr
			}
			meta.revision = fresh.Revision
			meta.size = fresh.Size
			meta.storageType = fresh.StorageType
			meta.contentLayout = fresh.ContentLayout
		}

		isExtent := forceExtent || meta.storageType == "extent" || meta.contentLayout == "extent"

		// Fast path 1: 1-RTT full replace_inline for non-extent files within inline limit.
		if !isExtent && expectedSize != nil && *expectedSize <= inlineLimit &&
			len(segs) == 1 && segs[0].Offset == 0 && int64(len(segs[0].Data)) == *expectedSize {
			resp, err := f.cfg.Client.V2MetaCommitWrite(ctx, client.V2MetaCommitWriteRequest{
				View:             f.cfg.View,
				NodeID:           meta.nodeID,
				Mode:             client.V2MetaCommitReplaceInline,
				ExpectedRevision: meta.revision,
				InlineDataBase64: base64.StdEncoding.EncodeToString(segs[0].Data),
			})
			if err == nil {
				return f.finishCommitAttr(ctx, ino, resp, *expectedSize)
			}
			if client.IsV2MetaLayoutConflict(err) {
				forceExtent = true
				continue
			}
			if client.IsV2MetaRevisionConflict(err) && attempt+1 < maxWriteRetries {
				if rerr := f.refreshMeta(ctx, ino, &meta); rerr != nil {
					return inofs.Attr{}, rerr
				}
				continue
			}
			return inofs.Attr{}, mapError(err)
		}

		// Fast path 2: 1-RTT patch_inline for db9 files without truncation shrink.
		if !isExtent && (meta.storageType == "" || meta.storageType == "db9") &&
			len(segs) == 1 && maxEnd <= inlineLimit &&
			(expectedSize == nil || *expectedSize == max(meta.size, maxEnd)) {
			resp, err := f.cfg.Client.V2MetaCommitWrite(ctx, client.V2MetaCommitWriteRequest{
				View:             f.cfg.View,
				NodeID:           meta.nodeID,
				Mode:             client.V2MetaCommitPatchInline,
				ExpectedRevision: meta.revision,
				InlineOffset:     segs[0].Offset,
				InlineDataBase64: base64.StdEncoding.EncodeToString(segs[0].Data),
			})
			if err == nil {
				return f.finishCommitAttr(ctx, ino, resp, max(meta.size, maxEnd))
			}
			if client.IsV2MetaLayoutConflict(err) {
				forceExtent = true
				continue
			}
			if client.IsV2MetaRevisionConflict(err) && attempt+1 < maxWriteRetries {
				if rerr := f.refreshMeta(ctx, ino, &meta); rerr != nil {
					return inofs.Attr{}, rerr
				}
				continue
			}
			return inofs.Attr{}, mapError(err)
		}

		// Unified extent upload path: alloc-write -> parallel presigned PUT -> commit-write(patch_extent).
		// Also transparently promotes db9/single and s3/single files to extent in place.
		newSize := max(meta.size, maxEnd)
		if expectedSize != nil {
			newSize = *expectedSize
		}
		attr, retryable, err := f.commitExtentOnce(ctx, ino, meta, segs, newSize, caps)
		if err == nil {
			return attr, nil
		}
		lastErr = err
		if !retryable || attempt+1 >= maxWriteRetries {
			return inofs.Attr{}, mapError(err)
		}
		if isExtentTransientRetryable(err) {
			if berr := waitBackoff(ctx, retryDelay(attempt, err)); berr != nil {
				return inofs.Attr{}, berr
			}
		}
		if rerr := f.refreshMeta(ctx, ino, &meta); rerr != nil {
			return inofs.Attr{}, rerr
		}
	}
	return inofs.Attr{}, mapError(lastErr)
}

type preparedBlock struct {
	chunk  uint32
	off    uint32
	data   []byte
	sha256 string
}

func (f *FS) commitExtentOnce(
	ctx context.Context,
	ino uint64,
	meta nodeMeta,
	segs []inofs.WriteSegment,
	newSize int64,
	caps client.V2MetaCapabilities,
) (inofs.Attr, bool, error) {
	blocks := splitExtentBlocks(segs, caps.MaxBlockSize, caps.ChunkWindowSize)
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

	idemKey := randomIdempotencyKey()
	plan, err := f.cfg.Client.V2MetaAllocWrite(ctx, client.V2MetaAllocWriteRequest{
		View:             f.cfg.View,
		NodeID:           meta.nodeID,
		ExpectedRevision: meta.revision,
		NewSize:          newSize,
		IdempotencyKey:   idemKey,
		Blocks:           dirty,
	})
	if err != nil {
		retryable := client.IsV2MetaRevisionConflict(err) || isExtentTransientRetryable(err)
		return inofs.Attr{}, retryable, err
	}
	if plan.CommittedRevision > 0 {
		f.nodes.updateRevision(ino, plan.CommittedRevision, newSize)
		attr, gerr := f.GetAttr(ctx, ino)
		return attr, false, gerr
	}
	if len(plan.Blocks) != len(blocks) {
		return inofs.Attr{}, false, fmt.Errorf("alloc-write returned %d blocks for %d dirty blocks", len(plan.Blocks), len(blocks))
	}

	if uerr := f.uploadAllocatedBlocks(ctx, meta.nodeID, plan, payloadBySHA); uerr != nil {
		retryable := client.IsV2MetaUploadExpired(uerr) || isExtentTransientRetryable(uerr)
		return inofs.Attr{}, retryable, uerr
	}

	slices := make([]client.V2MetaSlice, len(plan.Blocks))
	for i, blk := range plan.Blocks {
		slices[i] = client.V2MetaSlice{
			Chunk:     blk.Chunk,
			Off:       blk.Off,
			Len:       uint32(blk.Size),
			BOff:      0,
			BlockKey:  blk.BlockKey,
			BlockSize: blk.Size,
		}
	}

	commitResp, err := f.cfg.Client.V2MetaCommitWrite(ctx, client.V2MetaCommitWriteRequest{
		View:             f.cfg.View,
		NodeID:           meta.nodeID,
		Mode:             client.V2MetaCommitPatchExtent,
		ExpectedRevision: meta.revision,
		UploadID:         plan.UploadID,
		NewSize:          newSize,
		Slices:           slices,
	})
	if err != nil {
		retryable := client.IsV2MetaRevisionConflict(err) ||
			client.IsV2MetaUploadExpired(err) ||
			isExtentTransientRetryable(err)
		return inofs.Attr{}, retryable, err
	}
	attr, ferr := f.finishCommitAttr(ctx, ino, commitResp, newSize)
	return attr, false, ferr
}

func (f *FS) uploadAllocatedBlocks(
	ctx context.Context,
	nodeID string,
	plan *client.V2MetaAllocWriteResponse,
	payloadBySHA map[string][]byte,
) error {
	// Deduplicate uploads by SHA256 within a single batch and skip server-deduped blocks.
	pending := make(map[string]client.V2MetaWriteBlock)
	for _, blk := range plan.Blocks {
		if blk.SkipUpload {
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

func (f *FS) putBlocksParallel(
	ctx context.Context,
	blocks []client.V2MetaWriteBlock,
	payloadBySHA map[string][]byte,
) (expiredSHAs []string, firstErr error) {
	if len(blocks) == 1 {
		blk := blocks[0]
		if err := f.cfg.Client.V2MetaPutPresignedBlock(ctx, blk.URL, blk.Headers, payloadBySHA[blk.SHA256]); err != nil {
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
				err := f.cfg.Client.V2MetaPutPresignedBlock(putCtx, blk.URL, blk.Headers, payloadBySHA[blk.SHA256])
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
	if resp != nil && resp.Attr != nil {
		return f.nodes.intern(*resp.Attr, 0), nil
	}
	if resp != nil && resp.CommittedRevision > 0 {
		f.nodes.updateRevision(ino, resp.CommittedRevision, fallbackSize)
	}
	return f.GetAttr(ctx, ino)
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

func splitExtentBlocks(segs []inofs.WriteSegment, maxBlockSize, chunkWindowSize int64) []preparedBlock {
	if maxBlockSize <= 0 {
		maxBlockSize = defaultMaxBlockSize
	}
	if chunkWindowSize <= 0 {
		chunkWindowSize = defaultChunkWindowSize
	}
	var blocks []preparedBlock
	for _, seg := range segs {
		pos := seg.Offset
		rem := seg.Data
		for len(rem) > 0 {
			chunk := pos / chunkWindowSize
			coff := pos % chunkWindowSize
			limit := min(int64(len(rem)), maxBlockSize, chunkWindowSize-coff)
			piece := rem[:limit]
			sum := sha256.Sum256(piece)
			blocks = append(blocks, preparedBlock{
				chunk:  uint32(chunk),
				off:    uint32(coff),
				data:   piece,
				sha256: hex.EncodeToString(sum[:]),
			})
			pos += limit
			rem = rem[limit:]
		}
	}
	return blocks
}

func randomIdempotencyKey() string {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return fmt.Sprintf("v2w-%d", time.Now().UnixNano())
	}
	return "v2w-" + hex.EncodeToString(buf[:])
}
