package writeback

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"io"
	"sort"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
	"github.com/mem9-ai/drive9/pkg/fusecomp/writebuffer"
)

// ByteRange is a half-open [Start, End) file range.
type ByteRange struct {
	Start int64
	End   int64
}

// dirtyPartRanges converts the write buffer's dirty part numbers into
// coalesced file ranges clipped to size. Part numbers are 1-based (the same
// convention as ShadowStore.WriteExtents). Called before the handle's
// ClearDirty so the set is exactly this commit's delta.
func dirtyPartRanges(wb *writebuffer.WriteBuffer, size int64) []ByteRange {
	if wb == nil {
		return nil
	}
	nums := wb.DirtyPartNumbers()
	if len(nums) == 0 {
		return nil
	}
	sort.Ints(nums)
	part := wb.PartSize()
	var out []ByteRange
	for _, n := range nums {
		start := int64(n-1) * part
		end := start + part
		if start >= size {
			continue
		}
		if end > size {
			end = size
		}
		if len(out) > 0 && out[len(out)-1].End == start {
			out[len(out)-1].End = end
		} else {
			out = append(out, ByteRange{Start: start, End: end})
		}
	}
	return out
}

// uploadExtentEntry routes an entry through the extent block plane when the
// target is, or will become, an extent-layout file:
//
//   - existing extent target with dirty ranges → incremental PATCH (only
//     the delta is uploaded — the append/log case);
//   - existing extent target without usable dirty ranges (spilled entries
//     lose per-part dirty tracking) or a fresh large file → whole-image
//     sequential extent session (initiate layout=extent; legacy servers
//     silently answer a classic plan and the same session proceeds
//     classically);
//   - existing classic targets are never converted — they keep the classic
//     multipart path.
//
// handled=false falls through to the classic direct-PUT/multipart routing.
func (cq *CommitQueue) uploadExtentEntry(ctx context.Context, entry *CommitEntry, apiPath string, expectedRevision int64) (int64, bool, error) {
	// A reservation fixed the target's layout before the first upload.
	// A changed cutoff, mount configuration, or shrunk successor cannot reroute
	// a replay away from the inode's sticky layout.
	reservedLayout := entry.created.ContentLayout
	if entry.created.Revision <= 0 {
		reservedLayout = entry.reservedLayout
	}
	reserved := entry.created.Revision > 0 || reservedLayout != ""
	if reserved {
		if reservedLayout != client.ContentLayoutExtent {
			return 0, false, nil
		}
	} else if !cq.extentTakeoverEnabled() {
		return 0, false, nil
	}
	// Overwrites reduced to zero bytes must still check whether the remote target
	// already uses extent layout — classic 0-byte PUT is rejected on extent files.
	if entry.Kind == staging.PendingOverwrite && entry.Size <= 0 && expectedRevision > 0 && cq.client != nil {
		isExtent := reservedLayout == client.ContentLayoutExtent
		if !isExtent {
			st, statErr := cq.client.StatCtx(ctx, apiPath)
			if id, err := cq.overwriteModeResource(entry); err != nil || overwriteTargetChanged(id, st, statErr) {
				return 0, true, client.ErrResourceMismatch
			}
			isExtent = statErr == nil && st != nil && st.ContentLayout == client.ContentLayoutExtent
		}
		if isExtent {
			var landedRev int64
			landedID := ""
			ectx := client.WithCompletedRevisionSink(ctx, &landedRev)
			ectx = client.WithCompletedResourceSink(ectx, &landedID)
			if err := cq.client.CommitExtentPatch(ectx, apiPath, 0, nil, expectedRevision); err != nil {
				return 0, true, err
			}
			if landedID != "" {
				entry.LandedResourceID = landedID
			}
			entry.ExtentCommitted = true
			return landedRev, true, nil
		}
		return 0, false, nil
	}
	// The extent plane has no zero-size session (server: total_size must
	// be positive) and streamed overwrites without a base revision ride
	// the classic shadow-spill pipeline; both stay classic.
	if entry.Size <= 0 || (entry.Kind == staging.PendingOverwrite && expectedRevision == 0) {
		return 0, false, nil
	}
	if !reserved && !cq.extentRouteFor(entry.Path, entry.Size) {
		// Below the promotion line, or the pattern-owned layout says this
		// path stays classic — never converted through the extent plane.
		return 0, false, nil
	}
	if cq.client == nil {
		return 0, false, nil
	}
	var st *client.StatResult
	var statErr error
	if reserved {
		// A write-only create already identified the target and sticky layout.
		// A separate HEAD would require a read grant.
		st = &client.StatResult{
			ContentLayout: reservedLayout,
			Revision:      expectedRevision,
			ResourceID:    cmp.Or(entry.created.ResourceID, entry.reservedResourceID),
		}
	} else {
		st, statErr = cq.client.StatCtx(ctx, apiPath)
	}
	expectedRes, err := cq.overwriteModeResource(entry)
	if err != nil || overwriteTargetChanged(expectedRes, st, statErr) {
		return 0, true, client.ErrResourceMismatch
	}
	replacedEmpty := false
	if statErr == nil && st.ContentLayout != client.ContentLayoutExtent {
		// A 0-byte classic occupant has no content any writer could be
		// relying on, so it may be dropped to publish the buffered image
		// as the fresh extent create it semantically is. Two descriptors
		// may hold that attribution: this queue's own O_CREAT
		// materialization (PendingNew), and a descriptor that OPENED the
		// empty occupant. Promotion replaces the inode, so an inode-bound
		// chmod must keep even a matching empty target in classic layout.
		openedThisEmpty := expectedRes == "" && entry.Kind == staging.PendingOverwrite &&
			entry.BaseRev > 0 && entry.BaseRev == st.Revision
		if !st.IsDir && st.Size == 0 && openedThisEmpty {
			if err := cq.client.DeleteFileConditionalCtx(ctx, apiPath, st.Revision, st.ResourceID); err != nil {
				return 0, false, nil
			}
			st = nil
			replacedEmpty = true
		} else {
			return 0, false, nil // existing classic target: never converted
		}
	}
	if statErr != nil && !client.IsNotFound(statErr) {
		// Unknown target state (transient stat failure): keep classic.
		return 0, false, nil
	}
	extentTarget := statErr == nil && st != nil

	ra, release, err := cq.entryReaderAt(ctx, entry)
	if err != nil {
		return 0, true, err
	}
	defer release()
	// The revision reported on success must be attributable to THIS
	// publication: a follow-up stat can observe a foreign writer's later
	// landing and would poison the lineage (checksums recorded under a
	// revision that never held them). The only trustworthy source is the
	// server's own completion echo, captured through the sink; servers
	// that do not echo one leave the revision unknown (0), and a base-0
	// entry against an existing target keeps its absence-CAS conflict
	// instead of adopting the routing Stat's revision.
	var landedRev int64
	landedID := ""
	ectx := client.WithCompletedRevisionSink(ctx, &landedRev)
	ectx = client.WithCompletedResourceSink(ectx, &landedID)
	start := time.Now()
	var upErr error
	if extentTarget && !reserved && len(entry.DirtyRanges) > 0 {
		upErr = cq.commitExtentPatch(ectx, apiPath, entry, ra, st.Size, expectedRevision)
	} else if replacedEmpty {
		// The removal above leaves the path absent: publish as a create
		// (absent expected_revision — the server requires the target to
		// STILL be absent at completion, which closes the removal-to-
		// landing window against a competing writer). The entry's own
		// BaseRev names the occupant that no longer exists; sending it
		// would bind the session to a stale target.
		upErr = cq.client.WriteExtentStreamConditional(ectx, apiPath, ra, entry.Size, nil, -1)
	} else {
		upErr = cq.client.WriteExtentStreamConditional(ectx, apiPath, ra, entry.Size, nil, expectedRevision)
	}
	if cq.perf != nil {
		cq.perf.recordRemoteOp(perfRemoteWrite, upErr, time.Since(start), uint64(entry.Size))
	}
	if upErr != nil {
		return 0, true, upErr
	}
	if landedID != "" {
		entry.LandedResourceID = landedID
	}
	entry.ExtentCommitted = true
	return landedRev, true, nil
}

// commitExtentPatch uploads the entry's dirty ranges as extent blocks and
// commits with a revision CAS.
func (cq *CommitQueue) commitExtentPatch(ctx context.Context, apiPath string, entry *CommitEntry, ra io.ReaderAt, remoteSize, expectedRevision int64) error {
	blocks, err := extentDirtyBlocks(ra, entry.DirtyRanges, entry.Size)
	if err != nil {
		return err
	}
	if len(blocks) == 0 && entry.Size > remoteSize {
		// Protocol workaround: PATCH requires at least one dirty block, so a
		// pure truncate-grow commits one zero block at the old end. The hole
		// beyond it stays implicit; content addressing dedupes the zeros.
		blocks = append(blocks, zeroGrowBlock(remoteSize, entry.Size))
	}
	if len(blocks) == 0 {
		return fmt.Errorf("extent patch for %s has no dirty blocks", entry.Path)
	}
	return cq.client.CommitExtentPatch(ctx, apiPath, entry.Size, blocks, expectedRevision)
}

// extentDirtyBlocks cuts dirty ranges into extent blocks read from the
// staged image. Ranges of at least one block size are cut on the 4 MiB grid
// (aligned blocks dedupe and compact well); smaller ranges pass through at
// their natural bounds so an append stays proportional to the bytes
// written. Fragmentation beyond that is the server compaction's problem.
func extentDirtyBlocks(ra io.ReaderAt, ranges []ByteRange, size int64) ([]client.ExtentBlockWrite, error) {
	byKey := make(map[uint64]client.ExtentBlockWrite)
	var order []uint64
	for _, r := range ranges {
		if r.Start < 0 {
			r.Start = 0
		}
		if r.End > size {
			r.End = size
		}
		for s := r.Start; s < r.End; {
			blkStart, blkEnd := s, r.End
			if r.End-s >= client.ExtentBlockSize {
				blkStart = s - s%client.ExtentBlockSize
				if e := blkStart + client.ExtentBlockSize; e < blkEnd {
					blkEnd = e
				}
			}
			// A block never crosses a 64 MiB chunk boundary, whatever its
			// size: slices live inside one chunk.
			if chunkEnd := (blkStart/client.ExtentChunkSize + 1) * client.ExtentChunkSize; blkEnd > chunkEnd {
				blkEnd = chunkEnd
			}
			if blkEnd > size {
				blkEnd = size
			}
			data := make([]byte, blkEnd-blkStart)
			if _, err := ra.ReadAt(data, blkStart); err != nil && err != io.EOF {
				return nil, fmt.Errorf("read staged bytes [%d,%d): %w", blkStart, blkEnd, err)
			}
			chunk, off, ok := client.ChunkOffset(blkStart)
			if !ok {
				return nil, fmt.Errorf("invalid block offset %d", blkStart)
			}
			key := uint64(chunk)<<32 | uint64(off)
			if _, dup := byKey[key]; !dup {
				byKey[key] = client.ExtentBlockWrite{Chunk: chunk, Off: off, Data: data}
				order = append(order, key)
			}
			s = blkEnd
		}
	}
	sort.Slice(order, func(i, j int) bool { return order[i] < order[j] })
	blocks := make([]client.ExtentBlockWrite, 0, len(order))
	for _, k := range order {
		blocks = append(blocks, byKey[k])
	}
	return blocks, nil
}

// zeroGrowBlock synthesizes one zero block at the old remote end so a
// truncate-only grow satisfies the PATCH protocol's dirty-block minimum.
func zeroGrowBlock(oldSize, newSize int64) client.ExtentBlockWrite {
	n := int64(4096)
	if rem := newSize - oldSize; rem < n {
		n = rem
	}
	chunk, off, _ := client.ChunkOffset(oldSize)
	return client.ExtentBlockWrite{Chunk: chunk, Off: off, Data: make([]byte, n)}
}

// entryReaderAt exposes the entry's staged image as an io.ReaderAt:
// materialized payload when it fits in memory, the shadow file otherwise
// (multi-GiB spill files stream block-by-block through the same interface).
//
// The returned release func releases EVERYTHING the call acquired — the
// streaming fd and the path lock — and must be called when the upload is
// done, on success and on error alike. It is a no-op for payload-backed
// readers.
//
// A spilled entry is addressed by its CONTENT generation. That is the token
// the entry carries and the one every other consumer (validate, cleanup,
// lineage) checks, and it is what proves the bytes being uploaded are still
// the ones this entry staged. Reading it through the PIN-generation API is a
// different number space and never resolves — see ShadowStore's ContentGen /
// PinGen documentation.
func (cq *CommitQueue) entryReaderAt(ctx context.Context, entry *CommitEntry) (io.ReaderAt, func(), error) {
	if !entry.ShadowSpill {
		data, err := cq.readEntryPayloadCtx(ctx, entry)
		if err != nil {
			return nil, func() {}, err
		}
		return bytes.NewReader(data), func() {}, nil
	}
	if cq.shadows == nil {
		return nil, func() {}, fmt.Errorf("no shadow store")
	}
	fd, size, release, err := cq.shadows.OpenIfGeneration(entry.Path, entry.ShadowGen)
	if err != nil {
		// A truncate-only fresh file (sparse ftruncate with no writes) never
		// stages shadow bytes: its logical size is a hole. It is the ONLY
		// case allowed to serve zeros, and it is recognized by carrying no
		// content generation at all (never staged) plus a zero logical
		// start — not by "the bytes happen to be missing", which is also
		// what a lost shadow looks like. Serving zeros there is silent data
		// loss, so that case fails instead.
		if entry.Kind == staging.PendingNew && entry.ShadowGen == 0 && zeroBaseOnly(entry) {
			return zeroReaderAt{size: entry.Size}, func() {}, nil
		}
		return nil, func() {}, err
	}
	// OpenIfGeneration hands back an fd the caller owns; its own release only
	// drops the path lock. One descriptor per spilled upload (and per retry)
	// would leak until a finalizer ran, so both resources are released here.
	cleanup := func() {
		_ = fd.Close()
		release()
	}
	if size != entry.Size {
		cleanup()
		return nil, func() {}, fmt.Errorf("shadow %s is %d bytes, entry expects %d", entry.Path, size, entry.Size)
	}
	return fd, cleanup, nil
}

// zeroBaseOnly reports whether an entry is a zero-based image with no staged
// content of its own — i.e. the truncate-only shape. It requires the entry to
// have no pending payload and no dirty ranges; the caller additionally
// requires an absent content generation, which is what proves nothing was
// ever staged for it.
func zeroBaseOnly(entry *CommitEntry) bool {
	return !entry.payloadBound && len(entry.payload) == 0 && len(entry.DirtyRanges) == 0
}

// zeroReaderAt serves a logically-sized all-zero image.
type zeroReaderAt struct{ size int64 }

func (z zeroReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if off >= z.size {
		return 0, io.EOF
	}
	n := int64(len(p))
	if off+n > z.size {
		n = z.size - off
	}
	clear(p[:n])
	return int(n), nil
}
