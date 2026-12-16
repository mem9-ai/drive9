// Package writebuffer implements the in-memory staged write buffer: a
// part-loaded byte image with whole-file fast paths, used by write-plane
// components to accumulate dirty content before a durable commit.
package writebuffer

import (
	"fmt"
	"syscall"

	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
)

// SmallFileThreshold is the static small-file cutoff used by callers
// that size in-memory retention (tied to this constant deliberately, not
// to the server-advertised inline threshold).
const SmallFileThreshold = 50_000

// defaultSmallFileThreshold keeps the internal name used below.
const defaultSmallFileThreshold = SmallFileThreshold

// MaxPreloadSize is the ported cap for preloading an existing file into a
// write buffer at open (v1 maxPreloadSize).
const MaxPreloadSize = maxPreloadSize

const (
	defaultWriteBufferMaxSize = 64 << 20 // 64MB per file
	streamingWriteMaxSize     = 10 << 30 // 10GB — for sequential streaming writes
	DefaultPartSize           = 8 << 20  // 8MB - default for v1 uploads; v2 may use adaptive sizes
	maxPreloadSize            = 1 << 30  // 1GB - hard limit for preloading existing files into memory
	minPartGrowthCapacity     = 64 << 10 // 64KB lower bound for sparse part growth
)

// LoadPartFunc is called to lazily load part data from the remote server.
// partNum is 1-based. Returns the part data.
type LoadPartFunc func(partNum int) ([]byte, error)

// WriteBuffer accumulates write data for a single file.
// It uses a sparse part map: only parts that have been written to or
// explicitly loaded are held in memory. This enables lazy preloading
// (load parts on demand) and streaming uploads (notify when parts are full).
//
// For files that remain below the per-buffer smallFileMax, a fast path uses
// a single contiguous allocation instead of the sparse part map, avoiding
// map lookups and per-part allocations for the common case of editing small
// files.
//
// It tracks which parts have been modified so that on flush,
// only dirty parts need to be uploaded (unchanged parts are copied
// server-side via S3 UploadPartCopy).
// It is NOT thread-safe; callers must hold the FileHandle mutex.
type WriteBuffer struct {
	// Proven unchanged bytes in [0, prefixEnd) of prefixRevision. Content
	// versions survive ClearDirty and rollback to fence unlocked readers.
	prefixRevision int64
	prefixEnd      int64
	contentVersion uint64
	path           string
	totalSize      int64 // current logical file size
	maxSize        int64
	partSize       int64
	// smallFileMax is the cutoff for the single-buffer fast path; equals the
	// server-advertised inline_threshold when known, otherwise the local
	// default. Stored per-buffer so per-mount values (server overrides,
	// tests) work without a global.
	smallFileMax int64
	parts        map[int][]byte // 0-based part index → part data
	dirtyParts   map[int]bool   // 0-based part index → dirty flag
	touched      bool

	// Callback (optional)
	LoadPart LoadPartFunc // called to lazily load part data
	// RestorePart reloads an evicted part from local authoritative storage
	// (ShadowSpill). partNum is 1-based. Unlike LoadPart, it is not gated on
	// remoteSize: the part may exist only in the local shadow.
	RestorePart LoadPartFunc

	// remoteSize is the retained remote prefix length, set when lazy
	// loading is configured and reduced on shrink. ensurePart() only calls
	// LoadPart for parts whose start offset < remoteSize; parts beyond it
	// are new (zero-filled). Zero means "no remote data" (e.g. new file or
	// eager-loaded file). A truncate clamps it to the new size so a
	// shrunk-then-regrown hole zero-fills instead of resurrecting
	// truncated-away remote bytes (#984).
	remoteSize int64

	// remoteAuthoritative records that the remote image holds the bytes
	// this buffer had at its last landing (the owning handle armed the
	// loader then). The proof is PART-SCOPED and generation-scoped: any
	// part this buffer mutates afterwards diverges from that landed image
	// again (an interactive staging may sit un-uploaded), so restoring it
	// from the remote would silently discard acknowledged modifications.
	// remoteTainted tracks those divergent parts; remoteTaintedAll covers
	// whole-image divergences (truncate/reset). remoteAuthoritativeSize is
	// the logical EOF certified by that landing: later writes can grow
	// totalSize past the landed tail, so evicted-part restores validate
	// against this extent rather than the mutable EOF.
	remoteAuthoritative     bool
	remoteAuthoritativeSize int64
	remoteTaintedAll        bool
	remoteTainted           map[int]bool

	// Memory tracking
	curMemory int64 // current bytes held in parts map
	// budget, when set, is charged for every byte retained in parts or
	// smallFileData and released when that memory is dropped. A nil budget
	// keeps the pre-budget behavior: only the per-file caps apply, so N open
	// writable handles can hold N buffers at once.
	budget *membudget.Budget

	// Sequential write detection
	appendCursor int64 // end of highest contiguous write; updated only on sequential writes
	sequential   bool  // false after any back-write

	// Streaming upload state
	uploadedParts map[int]bool // 0-based part indices uploaded by StreamUploader
	// OnPartFull is called when a sequential write fills a part completely.
	// partIdx is 0-based, data is the full part data (partSize bytes).
	// The callback should copy data if it needs to outlive the call.
	OnPartFull func(partIdx int, data []byte)

	// Small-file fast path: a single contiguous buffer used when the file
	// remains below smallFileThreshold. Avoids map lookups and per-part
	// allocations for the common case of editing small files (< 50KB).
	// When a write would exceed the threshold, the data is migrated to the
	// regular part map and this field is set to nil.
	smallFileData []byte
}

// NewWriteBuffer creates a new WriteBuffer for the given path.
// If maxSize <= 0, defaultWriteBufferMaxSize (64MB) is used.
// If partSize <= 0, DefaultPartSize (8MB) is used.
// The small-file fast path uses defaultSmallFileThreshold; production callers
// should immediately call SetSmallFileMax to track the server-advertised
// inline_threshold. Tests rely on the default and need not call it.
func NewWriteBuffer(path string, maxSize int64, partSize int64) *WriteBuffer {
	if maxSize <= 0 {
		maxSize = defaultWriteBufferMaxSize
	}
	if partSize <= 0 {
		partSize = DefaultPartSize
	}
	return &WriteBuffer{
		path:         path,
		maxSize:      maxSize,
		partSize:     partSize,
		smallFileMax: defaultSmallFileThreshold,
		parts:        make(map[int][]byte),
		dirtyParts:   make(map[int]bool),
	}
}

// SetSmallFileMax overrides the small-file fast-path cutoff. Must be called
// before any Write/Truncate; ignored when threshold <= 0.
// SmallFileBytes returns the whole-file image when the buffer holds a
// small file, and whether that fast path applies (false in part mode).
func (wb *WriteBuffer) SmallFileBytes() ([]byte, bool) {
	return wb.smallFileBytes()
}

func (wb *WriteBuffer) SetSmallFileMax(threshold int64) {
	if threshold <= 0 {
		return
	}
	wb.smallFileMax = threshold
}

// Write writes data at the given offset into the buffer.
// If offset is beyond the current length, the gap is zero-filled.
// Returns syscall.EFBIG if offset+len(data) would exceed maxSize.
// Returns the number of bytes written on success.
func (wb *WriteBuffer) Write(offset int64, data []byte) (uint32, error) {
	end := offset + int64(len(data))
	if end > wb.maxSize {
		return 0, syscall.EFBIG
	}
	// Invalidate before a possible partial write followed by a load error.
	wb.contentVersion++
	if len(data) > 0 && offset < wb.prefixEnd {
		wb.prefixRevision, wb.prefixEnd = 0, 0
	}

	// Small-file fast path: use a single contiguous allocation for files
	// that remain below the small-file threshold and still fit in a single
	// logical part. This avoids map lookups, per-part allocations, and
	// fragmentation for the common case.
	// Do NOT use the fast path when lazy loading is configured (LoadPart != nil)
	// because we may need to load existing remote data.
	if wb.smallFileData != nil || (wb.partSize >= wb.smallFileMax && len(wb.parts) == 0 && wb.LoadPart == nil && end <= wb.smallFileMax && wb.totalSize <= wb.smallFileMax) {
		return wb.writeSmallFile(offset, data)
	}

	// Keep the old EOF while restoring evicted parts: the remote tail
	// cannot include the bytes we are about to append.
	prevTotal := wb.totalSize

	// Write data across parts
	pos := offset
	dataOff := 0

	for dataOff < len(data) {
		partIdx := int(pos / wb.partSize)
		partOff := pos % wb.partSize

		// Ensure part exists (lazily load or create)
		if err := wb.ensurePart(partIdx, false); err != nil {
			wb.rollbackWriteExtent(prevTotal, offset, dataOff)
			return uint32(dataOff), err
		}

		part := wb.parts[partIdx]
		// How much can we write into this part?
		canWrite := wb.partSize - partOff
		remaining := int64(len(data) - dataOff)
		if canWrite > remaining {
			canWrite = remaining
		}

		// Extend part slice if needed
		neededLen := partOff + canWrite
		if neededLen > int64(len(part)) {
			if neededLen > wb.partSize {
				neededLen = wb.partSize
			}
			oldLen := int64(len(part))
			// Account the ALLOCATION, not the logical length: a part grows
			// by doubling, and the retained heap is the capacity.
			oldCap := int64(cap(part))
			newCap := oldCap
			if neededLen > oldCap {
				newCap = growPartCapacity(oldCap, neededLen, wb.partSize)
				if err := wb.addMemory(newCap - oldCap); err != nil {
					wb.rollbackWriteExtent(prevTotal, offset, dataOff)
					return uint32(dataOff), err
				}
			}
			if neededLen <= oldCap {
				part = part[:neededLen]
				clear(part[oldLen:])
			} else {
				grown := make([]byte, neededLen, newCap)
				copy(grown, part)
				part = grown
			}
			wb.parts[partIdx] = part
		}

		copy(part[partOff:partOff+canWrite], data[dataOff:dataOff+int(canWrite)])
		wb.dirtyParts[partIdx] = true
		wb.taintRemoteRange(int64(partIdx)*wb.partSize, int64(partIdx)*wb.partSize+canWrite)

		pos += canWrite
		dataOff += int(canWrite)
	}

	wb.totalSize = max(prevTotal, end)
	wb.touched = true

	// Sequential write detection and streaming upload trigger
	prevCursor := wb.appendCursor
	if offset == wb.appendCursor {
		wb.appendCursor = end
	} else if offset > wb.appendCursor {
		// Gap write — still forward, cursor jumps to end
		wb.appendCursor = end
	} else {
		// Back-write: offset < appendCursor
		wb.sequential = false
	}

	// Check if we filled any parts (only in sequential mode with callback).
	// Part p is full when appendCursor >= (p+1)*partSize.
	if wb.sequential && wb.OnPartFull != nil && wb.appendCursor > prevCursor {
		if prevCursor < 0 {
			prevCursor = 0
		}
		// The first part that could have become newly full
		firstCandidate := int(prevCursor / wb.partSize)
		// The number of full parts based on current cursor
		numFullParts := int(wb.appendCursor / wb.partSize)
		for p := firstCandidate; p < numFullParts; p++ {
			if wb.uploadedParts != nil && wb.uploadedParts[p] {
				continue // already uploaded
			}
			if part, ok := wb.parts[p]; ok && int64(len(part)) == wb.partSize {
				wb.OnPartFull(p, part)
			}
		}
	}

	return uint32(len(data)), nil
}

// writeSmallFile is the fast-path Write for files that remain below
// smallFileThreshold. It uses a single contiguous []byte instead of the
// sparse part map.
func (wb *WriteBuffer) writeSmallFile(offset int64, data []byte) (uint32, error) {
	end := offset + int64(len(data))
	if end > wb.maxSize {
		return 0, syscall.EFBIG
	}
	if end > wb.smallFileMax {
		// Migrate to part mode and retry
		wb.migrateToPartMode()
		return wb.Write(offset, data)
	}

	oldLen := len(wb.smallFileData)
	needLen := end
	if wb.totalSize > needLen {
		needLen = wb.totalSize
	}

	// Ensure capacity (grow with headroom to reduce reallocations)
	if int(needLen) > cap(wb.smallFileData) {
		newCap := int(needLen)
		if newCap < 1024 {
			newCap = 1024
		}
		// Double the capacity to amortize reallocation cost
		if newCap < 2*cap(wb.smallFileData) {
			newCap = 2 * cap(wb.smallFileData)
		}
		if int64(newCap) > wb.smallFileMax {
			newCap = int(wb.smallFileMax)
		}
		// The fast path retains heap too: charge the capacity growth so many
		// open small files cannot exceed the process budget between them.
		if err := wb.addMemory(int64(newCap) - int64(cap(wb.smallFileData))); err != nil {
			return 0, err
		}
		grown := make([]byte, newCap)
		copy(grown, wb.smallFileData)
		wb.smallFileData = grown[:needLen]
	} else if int(needLen) > len(wb.smallFileData) {
		wb.smallFileData = wb.smallFileData[:needLen]
	}
	if oldLen < len(wb.smallFileData) {
		clear(wb.smallFileData[oldLen:])
	}

	copy(wb.smallFileData[offset:], data)
	if end > wb.totalSize {
		wb.totalSize = end
	}
	wb.touched = true
	wb.dirtyParts[0] = true // small files map to a single logical part
	wb.taintRemoteAll()     // the single image diverges as a whole

	// Sequential write detection
	if offset == wb.appendCursor {
		wb.appendCursor = end
	} else if offset > wb.appendCursor {
		wb.appendCursor = end
	} else {
		wb.sequential = false
	}

	return uint32(len(data)), nil
}

// migrateToPartMode transfers smallFileData into the sparse part map and
// clears smallFileData. Called when a write exceeds smallFileThreshold.
//
// The small-file fast path is charged by capacity as it grows; the migration
// TRANSFERS that charge to the new part allocation (the new part's capacity is
// the image length, so any headroom the fast path held is released here). It
// cannot fail and never loses the staged image — eviction therefore cannot
// silently no-op on budget grounds.
func (wb *WriteBuffer) migrateToPartMode() {
	if len(wb.smallFileData) == 0 {
		// Truncated to zero: the allocation is going away, so its capacity
		// charge must go with it (the data path below transfers instead).
		wb.subMemory(int64(cap(wb.smallFileData)))
		wb.smallFileData = nil
		return
	}
	size := int64(len(wb.smallFileData))
	// Transfer data to part 0
	part := make([]byte, size)
	copy(part, wb.smallFileData)
	if released := int64(cap(wb.smallFileData)) - size; released > 0 {
		wb.subMemory(released)
	}
	wb.parts[0] = part
	wb.smallFileData = nil
}

// ensurePart makes sure a part exists in the map. If it doesn't exist
// and LoadPart is set, tries to load from remote. Otherwise creates a
// nil entry that will be grown as needed by Write. force admits the load's
// bytes past the memory budget (publication reads only).
func (wb *WriteBuffer) ensurePart(partIdx int, force bool) error {
	if wb.smallFileData != nil {
		// Small-file mode: all data is in smallFileData, no parts needed
		return nil
	}

	if _, ok := wb.parts[partIdx]; ok {
		return nil
	}

	// A previously evicted part is being touched again. Prefer restoring the
	// original bytes (ShadowSpill shadow or lazy remote load) so a non-tail
	// overlay cannot zero-fill the rest of the part. Fall back to the
	// historical zero-fill only when no restorer exists (streamer-only).
	if wb.uploadedParts != nil && wb.uploadedParts[partIdx] {
		partStart := int64(partIdx) * wb.partSize
		if partStart >= wb.totalSize {
			// Truncate/shrink dropped this part from the logical file. A later
			// append at the new EOF must create a fresh part, not restore
			// truncated-away bytes (and not fail the write).
			delete(wb.uploadedParts, partIdx)
			wb.parts[partIdx] = nil
			return nil
		}
		data, restored, err := wb.restoreEvictedPart(partIdx)
		if err != nil {
			return err
		}
		if restored {
			if force {
				wb.forceAddMemory(int64(cap(data)))
			} else if err := wb.addMemory(int64(cap(data))); err != nil {
				return err
			}
			wb.parts[partIdx] = data
			return nil
		}
		safeLogPrintf("WARNING: back-write to evicted part %d of %s — "+
			"non-written bytes will be zero (original data already uploaded to S3)", partIdx, wb.path)
		data = make([]byte, wb.partSize)
		if force {
			wb.forceAddMemory(wb.partSize)
		} else if err := wb.addMemory(wb.partSize); err != nil {
			return err
		}
		wb.parts[partIdx] = data
		return nil
	}

	// Try lazy load — only for parts that exist in the remote file.
	if wb.LoadPart != nil {
		partStart := int64(partIdx) * wb.partSize
		if partStart < wb.remoteSize {
			data, err := wb.LoadPart(partIdx + 1) // 1-based
			if err != nil {
				return err
			}
			if force {
				wb.forceAddMemory(int64(cap(data)))
			} else if err := wb.addMemory(int64(cap(data))); err != nil {
				return err
			}
			wb.parts[partIdx] = data
			return nil
		}
	}

	// Create empty part
	wb.parts[partIdx] = nil // will be grown as needed in Write
	return nil
}

// EnsurePartsForWrite loads or restores every part overlapping [offset, offset+length)
// so a later Write cannot fail mid-overlay after the caller has already mutated
// an authoritative shadow. offset/length that do not touch any part are a no-op.
func (wb *WriteBuffer) EnsurePartsForWrite(offset, length int64) error {
	return wb.ensurePartsForWrite(offset, length, false)
}

// ForceEnsurePartsForWrite loads the parts a READ of acknowledged bytes needs
// even past the memory budget: the bytes are on disk, so refusing the load
// would make the read serve something staler than what was written. The parts
// are charged, not refused.
func (wb *WriteBuffer) ForceEnsurePartsForWrite(offset, length int64) error {
	return wb.ensurePartsForWrite(offset, length, true)
}

func (wb *WriteBuffer) ensurePartsForWrite(offset, length int64, force bool) error {
	if wb == nil || length <= 0 || wb.partSize <= 0 {
		return nil
	}
	end := offset + length
	if end <= offset {
		return nil
	}
	first := int(offset / wb.partSize)
	last := int((end - 1) / wb.partSize)
	for i := first; i <= last; i++ {
		if err := wb.ensurePart(i, force); err != nil {
			return err
		}
	}
	return nil
}

func (wb *WriteBuffer) restoreEvictedPart(partIdx int) ([]byte, bool, error) {
	partStart := int64(partIdx) * wb.partSize
	if wb.partSize > 0 && partStart >= wb.totalSize {
		return nil, false, nil
	}
	// The shadow spill is the only restore source UNLESS the remote image
	// is known authoritative for this buffer's retained bytes (the owning
	// handle armed the fallback after its commit landed — the queue then
	// reclaims the shadow while evicted parts still reference it). A bare
	// shadow failure is NOT evidence of a landing: interactive staging
	// acknowledges fsync before the upload completes, and falling back to
	// a stale remote image would silently discard those acknowledged
	// modifications. Even when armed, the fallback must supply the
	// WHOLE retained range of the part: a short (or empty) read — e.g. a
	// loader still clamped to a pre-landing EOF — would zero-fill the
	// remainder and publish the loss.
	var shadowErr error
	if wb.RestorePart != nil {
		data, err := wb.RestorePart(partIdx + 1)
		switch {
		case err != nil:
			shadowErr = fmt.Errorf("restore evicted part %d of %s: %w", partIdx+1, wb.path, err)
		case len(data) == 0:
			shadowErr = fmt.Errorf("restored evicted part %d of %s is empty", partIdx+1, wb.path)
		default:
			return data, true, nil
		}
	}
	if !wb.remoteAuthoritative || wb.LoadPart == nil || wb.remoteTaintedAll || wb.remoteTainted[partIdx] {
		return nil, false, shadowErr
	}
	// The loader serves the image certified at the landing: bytes appended
	// afterwards are not part of the remote tail, so validate against the
	// landed extent instead of the current EOF.
	landedEnd := min(wb.totalSize, wb.remoteAuthoritativeSize)
	if landedEnd <= partStart {
		return nil, false, shadowErr
	}
	data, err := wb.LoadPart(partIdx + 1)
	if err != nil {
		return nil, false, shadowErr
	}
	want := landedEnd - partStart
	if want > wb.partSize {
		want = wb.partSize
	}
	if int64(len(data)) != want {
		if shadowErr == nil {
			shadowErr = fmt.Errorf("loaded evicted part %d of %s is short: %d of %d bytes", partIdx+1, wb.path, len(data), want)
		}
		return nil, false, shadowErr
	}
	return data, true, nil
}

// markDirty marks all parts that overlap with [start, end) as dirty.
func (wb *WriteBuffer) markDirty(start, end int64) {
	wb.taintRemoteRange(start, end)
	firstPart := int(start / wb.partSize)
	lastPart := int((end - 1) / wb.partSize)
	if end <= start {
		return
	}

	for i := firstPart; i <= lastPart; i++ {
		wb.dirtyParts[i] = true
	}
}

func (wb *WriteBuffer) ensureRetainedDirtyPartLoaded(retainedEnd int64) error {
	if retainedEnd <= 0 || wb.smallFileData != nil || wb.LoadPart == nil || wb.partSize <= 0 {
		return nil
	}
	partIdx := int((retainedEnd - 1) / wb.partSize)
	partStart := int64(partIdx) * wb.partSize
	if partStart >= wb.remoteSize {
		return nil
	}
	return wb.ensurePart(partIdx, false)
}

// Truncate resizes the buffer to size.
// Shrinks if size < current length, zero-extends if size > current length.
// Returns syscall.EFBIG if size exceeds maxSize.
func (wb *WriteBuffer) Truncate(size int64) error {
	if size > wb.maxSize {
		return syscall.EFBIG
	}
	if size < 0 {
		size = 0
	}
	wb.taintRemoteAll()
	wb.contentVersion++
	wb.prefixRevision, wb.prefixEnd = 0, 0
	wb.touched = true

	cur := wb.totalSize
	switch {
	case size < cur:
		if wb.smallFileData != nil {
			wb.smallFileData = wb.smallFileData[:size]
			wb.totalSize = size
			wb.touched = true
			wb.dirtyParts[0] = true
			if wb.remoteSize > size {
				wb.remoteSize = size
			}
			return nil
		}

		if err := wb.ensureRetainedDirtyPartLoaded(size); err != nil {
			return err
		}

		// Mark affected parts as dirty
		if size > 0 {
			wb.markDirty(size, cur)
		} else {
			wb.markDirty(0, cur)
		}

		// Remove parts beyond the new size
		newPartCount := int((size + wb.partSize - 1) / wb.partSize)
		for idx := range wb.parts {
			if idx >= newPartCount {
				wb.subMemory(int64(cap(wb.parts[idx])))
				delete(wb.parts, idx)
				delete(wb.dirtyParts, idx)
			}
		}
		for idx := range wb.uploadedParts {
			if int64(idx)*wb.partSize >= size {
				delete(wb.uploadedParts, idx)
			}
		}

		// Truncate the last surviving part if needed
		if size > 0 && newPartCount > 0 {
			lastIdx := newPartCount - 1
			partOff := size - int64(lastIdx)*wb.partSize
			if part, ok := wb.parts[lastIdx]; ok && int64(len(part)) > partOff {
				wb.parts[lastIdx] = part[:partOff]
			}
		}

		// Mark exact-boundary shrinks
		if size > 0 && size%wb.partSize == 0 && newPartCount > 0 {
			wb.dirtyParts[newPartCount-1] = true
		}

		wb.totalSize = size
		// The shrink permanently removes the remote prefix beyond the new
		// EOF: a later grow zero-fills the hole instead of lazily loading
		// the truncated-away bytes back (#984's shrink-then-regrow).
		if wb.remoteSize > size {
			wb.remoteSize = size
		}

	case size > cur:
		if wb.smallFileData != nil {
			if size <= wb.smallFileMax {
				if int(size) > cap(wb.smallFileData) {
					newCap := int(size)
					if newCap < 1024 {
						newCap = 1024
					}
					if err := wb.addMemory(int64(newCap) - int64(cap(wb.smallFileData))); err != nil {
						return err
					}
					grown := make([]byte, newCap)
					copy(grown, wb.smallFileData)
					wb.smallFileData = grown[:size]
				} else {
					oldLen := len(wb.smallFileData)
					wb.smallFileData = wb.smallFileData[:size]
					clear(wb.smallFileData[oldLen:])
				}
				wb.totalSize = size
				wb.touched = true
				wb.dirtyParts[0] = true
				return nil
			}
			// Migrate to part mode for larger size
			wb.migrateToPartMode()
			return wb.Truncate(size)
		}
		if cur > 0 && cur%wb.partSize != 0 {
			if err := wb.ensureRetainedDirtyPartLoaded(cur); err != nil {
				return err
			}
		}
		// Mark the extended region as dirty
		wb.markDirty(cur, size)
		// Ensure parts exist for the extended region (zero-filled on access)
		wb.totalSize = size
	}
	return nil
}

// Size returns the current logical file size.
func (wb *WriteBuffer) Size() int64 {
	return wb.totalSize
}

// PartSize returns the part size used for dirty-part boundary calculations.
func (wb *WriteBuffer) PartSize() int64 {
	return wb.partSize
}

// SetRemoteSize installs the lazy-loading boundary: parts starting below
// remoteSize are fetched through LoadPart, parts beyond it are new (zero)
// territory. Call before any Write/Read/Truncate touches the buffer.
func (wb *WriteBuffer) SetRemoteSize(size int64) {
	wb.remoteSize = size
}

// RemoteSize returns the retained remote prefix length (0 for new or
// truncated-to-zero buffers).
func (wb *WriteBuffer) RemoteSize() int64 {
	return wb.remoteSize
}

// ContentVersion returns the buffer's content generation: every Write,
// Truncate, or Reset increments it, so an unchanged version together with
// an unchanged snapshot ID proves the live buffer still holds exactly the
// staged image a landing acknowledged.
func (wb *WriteBuffer) ContentVersion() uint64 {
	return wb.contentVersion
}

// MarkRemoteAuthoritative declares that the current remote image holds
// every retained byte of this buffer — the owning handle's commit landed
// and armed the remote loader. Only then may an evicted part fall back to
// LoadPart when the shadow spill is gone.
// taintRemoteRange marks every part overlapping [start, end) as diverged
// from the landed remote image.
func (wb *WriteBuffer) taintRemoteRange(start, end int64) {
	if !wb.remoteAuthoritative || wb.partSize <= 0 {
		return
	}
	if start < 0 {
		start = 0
	}
	first := int(start / wb.partSize)
	last := int((end - 1) / wb.partSize)
	if wb.remoteTainted == nil {
		wb.remoteTainted = make(map[int]bool)
	}
	for i := first; i <= last; i++ {
		wb.remoteTainted[i] = true
	}
}

// taintRemoteAll drops the landed-image proof for the whole buffer.
func (wb *WriteBuffer) taintRemoteAll() {
	if wb.remoteAuthoritative {
		wb.remoteTaintedAll = true
	}
}

func (wb *WriteBuffer) MarkRemoteAuthoritative() {
	wb.remoteAuthoritative = true
	wb.remoteAuthoritativeSize = wb.totalSize
	wb.remoteTaintedAll = false
	wb.remoteTainted = nil
}

// SeedRemote installs a lazy base: the buffer logically spans size bytes
// (Size() answers the base extent; appends land at its tail) whose parts
// load through LoadPart on first touch, with nothing loaded and nothing
// dirty. Call before any Write/Read/Truncate touches the buffer.
func (wb *WriteBuffer) SeedRemote(size int64) {
	wb.remoteSize = size
	wb.totalSize = size
}

// smallFileBytes returns a read-only view of the contiguous small-file buffer.
// The returned slice is clamped to totalSize so callers do not depend on the
// internal len(smallFileData) == totalSize invariant.
func (wb *WriteBuffer) smallFileBytes() ([]byte, bool) {
	if wb.smallFileData == nil {
		return nil, false
	}
	if wb.totalSize < int64(len(wb.smallFileData)) {
		return wb.smallFileData[:wb.totalSize], true
	}
	return wb.smallFileData, true
}

// bytesView returns a read-only view of the current buffer contents.
// For small-file mode this avoids materializing a second full copy.
// Callers must treat the returned slice as immutable and hold the file-handle
// lock while using it.

func (wb *WriteBuffer) HasDirtyParts() bool {
	if wb.touched {
		return true
	}
	for _, d := range wb.dirtyParts {
		if d {
			return true
		}
	}
	return false
}

// Bytes returns the buffer contents as a contiguous byte slice.
// This materializes all parts into a single allocation.
// For backward compatibility with code that reads from the buffer.
func (wb *WriteBuffer) Bytes() []byte {
	if wb.totalSize == 0 {
		return nil
	}
	if data, ok := wb.smallFileBytes(); ok {
		buf := make([]byte, wb.totalSize)
		copy(buf, data)
		return buf
	}
	buf := make([]byte, wb.totalSize)
	numParts := int((wb.totalSize + wb.partSize - 1) / wb.partSize)
	for i := 0; i < numParts; i++ {
		part, ok := wb.parts[i]
		if !ok || part == nil {
			continue
		}
		start := int64(i) * wb.partSize
		copy(buf[start:], part)
	}
	return buf
}

// DirtyPartNumbers returns the 1-based part numbers that have been modified.
func (wb *WriteBuffer) DirtyPartNumbers() []int {
	var parts []int
	for idx, dirty := range wb.dirtyParts {
		if dirty {
			parts = append(parts, idx+1) // 1-based
		}
	}
	return parts
}

// MarkAllDirty marks every part in the current buffer as dirty.
// Used when the entire file content is loaded (e.g., new file or full rewrite).
func (wb *WriteBuffer) MarkAllDirty() {
	if wb.smallFileData != nil {
		wb.dirtyParts = map[int]bool{0: true}
		wb.touched = true
		return
	}
	n := int((wb.totalSize + wb.partSize - 1) / wb.partSize)
	wb.dirtyParts = make(map[int]bool, n)
	for i := 0; i < n; i++ {
		wb.dirtyParts[i] = true
	}
}

// PartData returns the data for a specific 1-based part number.
// Returns nil if the part is out of range (partNum beyond totalSize).
// Returns a zero-filled slice if the part is within range but not loaded.
func (wb *WriteBuffer) PartData(partNum int) []byte {
	partIdx := partNum - 1
	start := int64(partIdx) * wb.partSize
	if start >= wb.totalSize {
		return nil
	}

	if data, ok := wb.smallFileBytes(); ok {
		// Small-file mode: the entire file is logically part 1
		if partNum != 1 {
			return nil
		}
		end := wb.partSize
		if end > wb.totalSize {
			end = wb.totalSize
		}
		if int64(len(data)) < end {
			extended := make([]byte, end)
			copy(extended, data)
			return extended
		}
		buf := make([]byte, end)
		copy(buf, data)
		return buf
	}

	part, ok := wb.parts[partIdx]
	if !ok || part == nil {
		// Part not loaded — return zero-filled slice of the correct size
		end := start + wb.partSize
		if end > wb.totalSize {
			end = wb.totalSize
		}
		return make([]byte, end-start)
	}

	// The part may be shorter than expected if it's the last part
	expectedEnd := start + wb.partSize
	if expectedEnd > wb.totalSize {
		expectedEnd = wb.totalSize
	}
	expectedLen := expectedEnd - start

	if int64(len(part)) < expectedLen {
		// Extend with zeros
		extended := make([]byte, expectedLen)
		copy(extended, part)
		return extended
	}
	return part[:expectedLen]
}

// ReadAt reads up to len(buf) bytes from the buffer starting at offset.
// Returns the number of bytes read. This avoids materializing the entire
// sparse buffer — it reads directly from individual parts.
func (wb *WriteBuffer) ReadAt(offset int64, buf []byte) int {
	if offset >= wb.totalSize {
		return 0
	}
	end := offset + int64(len(buf))
	if end > wb.totalSize {
		end = wb.totalSize
	}
	total := int(end - offset)
	if total <= 0 {
		return 0
	}

	if data, ok := wb.smallFileBytes(); ok {
		start := int(offset)
		limit := start + total
		n := copy(buf[:total], data[start:limit])
		return n
	}

	pos := offset
	copied := 0
	for copied < total {
		partIdx := int(pos / wb.partSize)
		partOff := pos % wb.partSize

		// How much from this part?
		canRead := wb.partSize - partOff
		remaining := int64(total - copied)
		if canRead > remaining {
			canRead = remaining
		}

		part, ok := wb.parts[partIdx]
		if ok && part != nil {
			// Read from loaded part
			partEnd := partOff + canRead
			if partEnd > int64(len(part)) {
				// Part is shorter than expected — copy what exists, rest is zero
				if partOff < int64(len(part)) {
					n := copy(buf[copied:], part[partOff:])
					// Zero-fill the rest
					clear(buf[copied+n : copied+int(canRead)])
				} else {
					// Entirely beyond the part — zero-fill
					clear(buf[copied : copied+int(canRead)])
				}
			} else {
				copy(buf[copied:], part[partOff:partEnd])
			}
		} else {
			// Part not loaded — zero-fill
			clear(buf[copied : copied+int(canRead)])
		}

		pos += canRead
		copied += int(canRead)
	}
	return total
}

// CopyRange reads up to len(dst) bytes starting at offset into dst while
// preserving every part's pre-call residency and eviction state. Resident parts
// (including clean parts populated by an eager preload or sibling seed without
// LoadPart backing) remain in memory; evicted or lazy remote-backed parts are
// hydrated one part at a time (charged past the memory budget for publication /
// co-open reads) and immediately released back to their pre-call state; sparse
// unloaded holes are zero-filled without inserting nil part entries.
func (wb *WriteBuffer) CopyRange(offset int64, dst []byte) (int, error) {
	if wb == nil || offset < 0 || offset >= wb.totalSize || len(dst) == 0 {
		return 0, nil
	}
	want := int64(len(dst))
	if offset+want > wb.totalSize {
		want = wb.totalSize - offset
	}
	if wb.smallFileData != nil || wb.partSize <= 0 {
		return wb.ReadAt(offset, dst[:want]), nil
	}

	pos := offset
	copied := 0
	total := int(want)
	for copied < total {
		partIdx := int(pos / wb.partSize)
		partOff := pos % wb.partSize
		canRead := wb.partSize - partOff
		if rem := int64(total - copied); canRead > rem {
			canRead = rem
		}
		_, wasLoaded := wb.parts[partIdx]
		if !wasLoaded {
			partStart := int64(partIdx) * wb.partSize
			needHydrate := (wb.uploadedParts != nil && wb.uploadedParts[partIdx]) ||
				(wb.LoadPart != nil && partStart < wb.remoteSize)
			if !needHydrate {
				clear(dst[copied : copied+int(canRead)])
				pos += canRead
				copied += int(canRead)
				continue
			}
			if err := wb.ensurePart(partIdx, true); err != nil {
				return copied, err
			}
		}
		wb.ReadAt(pos, dst[copied:copied+int(canRead)])
		if !wasLoaded {
			if part, ok := wb.parts[partIdx]; ok {
				wb.subMemory(int64(cap(part)))
				delete(wb.parts, partIdx)
			}
		}
		pos += canRead
		copied += int(canRead)
	}
	return total, nil
}

// IsPartLoaded reports whether the 0-based part index is in memory.
func (wb *WriteBuffer) IsPartLoaded(partIdx int) bool {
	if wb.smallFileData != nil {
		return partIdx == 0
	}
	_, ok := wb.parts[partIdx]
	return ok
}

// CanMaterializeFull reports whether Bytes() can reconstruct the full current
// file contents without silently zero-filling untouched remote-backed ranges.
// This is true for new files (remoteSize == 0) and for existing files whose
// entire retained remote prefix has been loaded into memory.
func (wb *WriteBuffer) CanMaterializeFull() bool {
	if wb.smallFileData != nil {
		return true
	}
	for idx, evicted := range wb.uploadedParts {
		if evicted && int64(idx)*wb.partSize < wb.totalSize && !wb.IsPartLoaded(idx) {
			return false
		}
	}
	covered := wb.remoteSize
	if wb.totalSize < covered {
		covered = wb.totalSize
	}
	if covered <= 0 {
		return true
	}

	numParts := int((covered + wb.partSize - 1) / wb.partSize)
	for idx := 0; idx < numParts; idx++ {
		if !wb.IsPartLoaded(idx) {
			return false
		}
	}
	return true
}

// LoadMissingParts force-loads every unloaded part of the retained remote
// prefix via the configured LoadPart loader, so Bytes()/bytesView can
// reconstruct the complete current contents. It is a no-op when the buffer
// has no remote-backed ranges and never marks parts dirty.
//
// The parts are charged as a whole-image load (ForceCharge): the caller needs
// the complete base to publish it, so the budget records the bytes instead of
// refusing them. A failure rolls the whole attempt back so a retry is not left
// holding a partial base whose charge keeps it failing; parts loaded before
// the call stay as they were.
func (wb *WriteBuffer) LoadMissingParts() error {
	if wb.smallFileData != nil {
		return nil
	}
	covered := wb.remoteSize
	if wb.totalSize < covered {
		covered = wb.totalSize
	}
	if covered <= 0 {
		return nil
	}

	var loaded []int
	rollback := func(err error) error {
		for _, idx := range loaded {
			wb.ReleaseCleanPart(idx)
		}
		return err
	}

	numParts := int((covered + wb.partSize - 1) / wb.partSize)
	for idx := 0; idx < numParts; idx++ {
		if wb.IsPartLoaded(idx) {
			continue
		}
		if wb.uploadedParts != nil && wb.uploadedParts[idx] {
			data, restored, err := wb.restoreEvictedPart(idx)
			if err != nil {
				return rollback(err)
			}
			if restored {
				wb.forceAddMemory(int64(cap(data)))
				wb.parts[idx] = data
				loaded = append(loaded, idx)
				continue
			}
			return rollback(fmt.Errorf("part %d was evicted after streaming upload and cannot be refetched", idx+1))
		}
		if wb.LoadPart == nil {
			return rollback(fmt.Errorf("part %d is not loaded and no lazy part loader is configured", idx+1))
		}
		data, err := wb.LoadPart(idx + 1) // 1-based
		if err != nil {
			return rollback(fmt.Errorf("load part %d: %w", idx+1, err))
		}
		wb.forceAddMemory(int64(cap(data)))
		wb.parts[idx] = data
		loaded = append(loaded, idx)
	}
	return nil
}

// Reset clears the buffer, releasing the underlying memory.
func (wb *WriteBuffer) Reset() {
	wb.taintRemoteAll()
	wb.remoteAuthoritativeSize = 0
	wb.contentVersion++
	wb.prefixRevision, wb.prefixEnd = 0, 0
	wb.parts = make(map[int][]byte)
	wb.dirtyParts = make(map[int]bool)
	wb.totalSize = 0
	wb.subMemory(wb.curMemory)
	wb.smallFileData = nil
}

func (wb *WriteBuffer) ClearDirty() {
	wb.dirtyParts = make(map[int]bool)
	wb.touched = false
	// Note: we intentionally do NOT clear smallFileData here.
	// ClearDirty is called after successful flush/upload; the data remains
	// valid for reads until the handle is released or Reset is called.
}

// markCommittedPrefix requires bytes established from this exact revision,
// not merely a clean buffer or an updated handle revision.

// EnsureLoaded loads a part from the server if it's not already in memory.
// partIdx is 0-based. This is used by the Read path to load unmodified parts
// before serving from the buffer, avoiding returning zeros for unloaded parts.
func (wb *WriteBuffer) EnsureLoaded(partIdx int) error {
	return wb.ensurePart(partIdx, false)
}

// ForceEnsureLoaded loads a part for a PUBLICATION read even past the memory
// budget. A commit that has to write the whole image out cannot proceed
// without the part, so refusing it would make an already-admitted edit
// unpublishable (every retry fails the same way). The bytes are still counted,
// and the caller releases the part again as soon as it copied it out.
func (wb *WriteBuffer) ForceEnsureLoaded(partIdx int) error {
	return wb.ensurePart(partIdx, true)
}

// ReleaseCleanPart drops a loaded CLEAN part from memory (a spill that
// loaded a retained base part only to stream it past frees it again;
// dirty parts are the handle's own data and stay).
func (wb *WriteBuffer) ReleaseCleanPart(partIdx int) {
	if part, ok := wb.parts[partIdx]; ok && !wb.dirtyParts[partIdx] {
		wb.subMemory(int64(cap(part)))
		delete(wb.parts, partIdx)
	}
}

// IsSequential reports whether the buffer is still in sequential append mode.
func (wb *WriteBuffer) IsSequential() bool {
	return wb.sequential
}

// ResetSequentialState resets the append cursor to newSize so that subsequent
// writes starting at newSize are correctly detected as sequential.
// This must be called after Truncate to avoid the stale appendCursor causing
// false back-write detection.
func (wb *WriteBuffer) ResetSequentialState(newSize int64) {
	wb.appendCursor = newSize
	// Re-enable sequential if it was broken — truncate is a new start.
	// Don't clear uploadedParts: already-uploaded parts are still on S3.
	wb.sequential = true
}

// ResetStreamingState clears streaming-upload bookkeeping after a truncate
// invalidates all previously streamed parts.
func (wb *WriteBuffer) ResetStreamingState() {
	wb.uploadedParts = make(map[int]bool)
	wb.OnPartFull = nil
}

// EvictPart releases the memory for a 0-based part index after it has been
// uploaded via streaming or spilled to shadow. The part is recorded in
// uploadedParts so that subsequent reads/writes know it was already handled.
// If a back-write later touches this part, ensurePart restores it via
// RestorePart/LoadPart when configured; otherwise it recreates a zero-filled
// slice and logs a warning.
func (wb *WriteBuffer) EvictPart(partIdx int) {
	if wb.uploadedParts == nil {
		wb.uploadedParts = make(map[int]bool)
	}
	wb.uploadedParts[partIdx] = true

	if wb.smallFileData != nil {
		// Migrate to part mode before evicting (this cannot fail: the charge is
		// transferred, not re-admitted).
		wb.migrateToPartMode()
	}

	if part, ok := wb.parts[partIdx]; ok {
		wb.subMemory(int64(cap(part)))
		delete(wb.parts, partIdx)
	}
}

// StreamedPartIndices returns the set of 0-based part indices that were
// uploaded during streaming (and whose memory was evicted).
func (wb *WriteBuffer) StreamedPartIndices() map[int]bool {
	return wb.uploadedParts
}

// MemoryUsage returns the byte volume currently held in memory across buffered parts.
func (wb *WriteBuffer) MemoryUsage() int64 {
	return wb.curMemory
}

// SpillResidentParts invokes spill(partIdx, data) on every in-memory part except
// skipPartIdx and evicts each part for which spill reports true. Used to bound
// Go heap usage even when kernel FUSE worker threads deliver writes slightly
// out of offset order (which disables wb.sequential).
func (wb *WriteBuffer) SpillResidentParts(skipPartIdx int, spill func(partIdx int, data []byte) bool) {
	if wb == nil || wb.smallFileData != nil || len(wb.parts) == 0 {
		return
	}
	indices := make([]int, 0, len(wb.parts))
	for idx := range wb.parts {
		if idx == skipPartIdx {
			continue
		}
		indices = append(indices, idx)
	}
	for _, idx := range indices {
		data := wb.PartData(idx + 1)
		if len(data) == 0 {
			continue
		}
		if spill(idx, data) {
			wb.EvictPart(idx)
		}
	}
}

// DirtyStreamedParts returns parts that were evicted (streamed) but later
// back-written. These need to be re-uploaded at flush time.
// Returns a map of 1-based partNum → part data.
func (wb *WriteBuffer) DirtyStreamedParts() map[int][]byte {
	result := make(map[int][]byte)
	for idx := range wb.uploadedParts {
		if !wb.dirtyParts[idx] {
			continue // not back-written
		}
		// Part was back-written after eviction — get its data via PartData
		// which handles zero-extension and size clamping correctly.
		data := wb.PartData(idx + 1) // 1-based
		if data == nil {
			continue // part is beyond current totalSize (file was truncated)
		}
		cp := make([]byte, len(data))
		copy(cp, data)
		result[idx+1] = cp
	}
	return result
}

func growPartCapacity(currentCap, neededLen, partSize int64) int64 {
	if partSize > 0 && neededLen > partSize {
		neededLen = partSize
	}
	newCap := currentCap
	if newCap < minPartGrowthCapacity {
		newCap = minPartGrowthCapacity
	}
	for newCap < neededLen && (partSize <= 0 || newCap < partSize) {
		newCap *= 2
	}
	if partSize > 0 && newCap > partSize {
		newCap = partSize
	}
	if newCap < neededLen {
		return neededLen
	}
	return newCap
}
