package writeback

import (
	"sort"

	"github.com/mem9-ai/drive9/pkg/inofs"
)

const maxMergeSpanBytes = 4 * 1024 * 1024

/* Coalesced Non-Overlapping Dirty Byte Intervals */

type span struct {
	start int64
	data  []byte
}

func (s span) end() int64 {
	return s.start + int64(len(s.data))
}

// DirtyIntervals stores non-overlapping, ascending dirty byte ranges for one inode.
type DirtyIntervals struct {
	spans      []span
	dirtyBytes int64
}

func (d *DirtyIntervals) DirtyBytes() int64 { return d.dirtyBytes }
func (d *DirtyIntervals) IsEmpty() bool     { return len(d.spans) == 0 }

func (d *DirtyIntervals) MaxEnd() (int64, bool) {
	if len(d.spans) == 0 {
		return 0, false
	}
	return d.spans[len(d.spans)-1].end(), true
}

func (d *DirtyIntervals) Clear() int64 {
	freed := d.dirtyBytes
	d.spans = nil
	d.dirtyBytes = 0
	return freed
}

// Insert writes data at off, coalescing overlapping or touching intervals up to
// maxMergeSpanBytes. Returns the exact signed delta in dirtyBytes.
func (d *DirtyIntervals) Insert(off int64, data []byte) int64 {
	if len(data) == 0 {
		return 0
	}
	newStart := off
	newEnd := off + int64(len(data))
	oldDirty := d.dirtyBytes

	// Fast path: sequential append onto the last span.
	if n := len(d.spans); n > 0 {
		last := &d.spans[n-1]
		lastEnd := last.end()
		if newStart == lastEnd && len(last.data)+len(data) <= maxMergeSpanBytes {
			last.data = append(last.data, data...)
			d.dirtyBytes += int64(len(data))
			return d.dirtyBytes - oldDirty
		}
		if newStart > lastEnd {
			cp := make([]byte, len(data))
			copy(cp, data)
			d.spans = append(d.spans, span{start: newStart, data: cp})
			d.dirtyBytes += int64(len(data))
			return d.dirtyBytes - oldDirty
		}
	}

	// Find first span that could touch or overlap [newStart, newEnd].
	idx := sort.Search(len(d.spans), func(i int) bool {
		return d.spans[i].end() >= newStart
	})

	// Fast path: completely contained inside d.spans[idx].
	if idx < len(d.spans) && d.spans[idx].start <= newStart && d.spans[idx].end() >= newEnd {
		rel := newStart - d.spans[idx].start
		copy(d.spans[idx].data[rel:], data)
		return 0
	}

	// Collect range [first..last) of spans overlapping or touching [newStart, newEnd].
	first := idx
	if first < len(d.spans) && d.spans[first].end() == newStart &&
		len(d.spans[first].data)+len(data) > maxMergeSpanBytes {
		first++
	}

	endIdx := first
	for endIdx < len(d.spans) && d.spans[endIdx].start <= newEnd {
		if d.spans[endIdx].start == newEnd {
			// Only absorb touching right span if combined size stays bounded.
			mergedLen := int(newEnd - newStart)
			if first < endIdx && d.spans[first].start < newStart {
				mergedLen += int(newStart - d.spans[first].start)
			}
			if mergedLen+len(d.spans[endIdx].data) > maxMergeSpanBytes {
				break
			}
		}
		endIdx++
	}

	mergedStart := newStart
	var prefix []byte
	if first < endIdx && d.spans[first].start < newStart {
		mergedStart = d.spans[first].start
		prefix = d.spans[first].data[:newStart-d.spans[first].start]
	}

	var suffix []byte
	var splitTail *span
	if endIdx > first && d.spans[endIdx-1].end() > newEnd {
		lastSpan := d.spans[endIdx-1]
		tailBytes := lastSpan.data[newEnd-lastSpan.start:]
		if len(prefix)+len(data)+len(tailBytes) <= maxMergeSpanBytes {
			suffix = tailBytes
		} else {
			cp := make([]byte, len(tailBytes))
			copy(cp, tailBytes)
			splitTail = &span{start: newEnd, data: cp}
		}
	}

	merged := make([]byte, 0, len(prefix)+len(data)+len(suffix))
	merged = append(merged, prefix...)
	merged = append(merged, data...)
	merged = append(merged, suffix...)

	var removedBytes int64
	for i := first; i < endIdx; i++ {
		removedBytes += int64(len(d.spans[i].data))
	}

	replacement := []span{{start: mergedStart, data: merged}}
	addedBytes := int64(len(merged))
	if splitTail != nil {
		replacement = append(replacement, *splitTail)
		addedBytes += int64(len(splitTail.data))
	}

	next := make([]span, 0, len(d.spans)-(endIdx-first)+len(replacement))
	next = append(next, d.spans[:first]...)
	next = append(next, replacement...)
	next = append(next, d.spans[endIdx:]...)
	d.spans = next
	d.dirtyBytes = d.dirtyBytes - removedBytes + addedBytes
	return d.dirtyBytes - oldDirty
}

// Truncate discards all dirty bytes at or beyond newSize and returns freed bytes.
func (d *DirtyIntervals) Truncate(newSize int64) int64 {
	if len(d.spans) == 0 {
		return 0
	}
	oldDirty := d.dirtyBytes
	keep := len(d.spans)
	for keep > 0 && d.spans[keep-1].start >= newSize {
		d.dirtyBytes -= int64(len(d.spans[keep-1].data))
		keep--
	}
	d.spans = d.spans[:keep]
	if keep > 0 {
		last := &d.spans[keep-1]
		if last.end() > newSize {
			trimmed := last.end() - newSize
			last.data = append([]byte(nil), last.data[:newSize-last.start]...)
			d.dirtyBytes -= trimmed
		}
	}
	return oldDirty - d.dirtyBytes
}

// PunchRange removes dirty bytes in [start, end) and returns freed bytes.
func (d *DirtyIntervals) PunchRange(start, end int64) int64 {
	if start >= end || len(d.spans) == 0 {
		return 0
	}
	oldDirty := d.dirtyBytes
	next := make([]span, 0, len(d.spans))
	var newTotal int64
	for _, s := range d.spans {
		sEnd := s.end()
		if sEnd <= start || s.start >= end {
			next = append(next, s)
			newTotal += int64(len(s.data))
			continue
		}
		if s.start < start {
			left := make([]byte, start-s.start)
			copy(left, s.data[:start-s.start])
			next = append(next, span{start: s.start, data: left})
			newTotal += int64(len(left))
		}
		if sEnd > end {
			right := make([]byte, sEnd-end)
			copy(right, s.data[end-s.start:])
			next = append(next, span{start: end, data: right})
			newTotal += int64(len(right))
		}
	}
	d.spans = next
	d.dirtyBytes = newTotal
	return oldDirty - d.dirtyBytes
}

// CoversRange reports whether [start, end) is 100% covered by contiguous dirty spans.
func (d *DirtyIntervals) CoversRange(start, end int64) bool {
	if start >= end {
		return true
	}
	idx := sort.Search(len(d.spans), func(i int) bool {
		return d.spans[i].end() > start
	})
	if idx >= len(d.spans) || d.spans[idx].start > start {
		return false
	}
	covered := d.spans[idx].end()
	for i := idx + 1; covered < end && i < len(d.spans); i++ {
		if d.spans[i].start > covered {
			return false
		}
		if e := d.spans[i].end(); e > covered {
			covered = e
		}
	}
	return covered >= end
}

// CoversUnion reports whether [start, end) is covered by the union of d and other.
func (d *DirtyIntervals) CoversUnion(other *DirtyIntervals, start, end int64) bool {
	cur := start
	for cur < end {
		nextA := d.endCovering(cur)
		nextB := int64(0)
		if other != nil {
			nextB = other.endCovering(cur)
		}
		next := max(nextA, nextB)
		if next <= cur {
			return false
		}
		cur = next
	}
	return true
}

func (d *DirtyIntervals) endCovering(pos int64) int64 {
	idx := sort.Search(len(d.spans), func(i int) bool {
		return d.spans[i].end() > pos
	})
	if idx >= len(d.spans) || d.spans[idx].start > pos {
		return 0
	}
	return d.spans[idx].end()
}

// OverlayInto copies any dirty bytes overlapping [off, off+len(dst)) into dst.
func (d *DirtyIntervals) OverlayInto(off int64, dst []byte) {
	if len(dst) == 0 || len(d.spans) == 0 {
		return
	}
	readEnd := off + int64(len(dst))
	idx := sort.Search(len(d.spans), func(i int) bool {
		return d.spans[i].end() > off
	})
	for i := idx; i < len(d.spans); i++ {
		s := d.spans[i]
		if s.start >= readEnd {
			break
		}
		ovStart := max(s.start, off)
		ovEnd := min(s.end(), readEnd)
		copy(dst[ovStart-off:ovEnd-off], s.data[ovStart-s.start:ovEnd-s.start])
	}
}

// SnapshotSegments returns copies of all dirty spans split into chunks <= maxSegBytes
// without mutating d.
func (d *DirtyIntervals) SnapshotSegments(maxSegBytes int) []inofs.WriteSegment {
	if maxSegBytes < 4096 {
		maxSegBytes = 4096
	}
	var out []inofs.WriteSegment
	for _, s := range d.spans {
		pos := s.start
		rem := s.data
		for len(rem) > 0 {
			step := min(len(rem), maxSegBytes)
			cp := make([]byte, step)
			copy(cp, rem[:step])
			out = append(out, inofs.WriteSegment{Offset: pos, Data: cp})
			pos += int64(step)
			rem = rem[step:]
		}
	}
	return out
}

// TakeSegments drains all dirty spans in ascending order, coalescing touching
// spans up to maxSegBytes and splitting larger spans.
func (d *DirtyIntervals) TakeSegments(maxSegBytes int) []inofs.WriteSegment {
	if maxSegBytes < 4096 {
		maxSegBytes = 4096
	}
	oldSpans := d.spans
	d.spans = nil
	d.dirtyBytes = 0

	var out []inofs.WriteSegment
	for _, s := range oldSpans {
		pos := s.start
		rem := s.data
		for len(rem) > 0 {
			if n := len(out); n > 0 {
				last := &out[n-1]
				if last.Offset+int64(len(last.Data)) == pos && len(last.Data) < maxSegBytes {
					take := min(maxSegBytes-len(last.Data), len(rem))
					last.Data = append(last.Data, rem[:take]...)
					pos += int64(take)
					rem = rem[take:]
					continue
				}
			}
			if len(rem) == len(s.data) && len(rem) <= maxSegBytes {
				out = append(out, inofs.WriteSegment{Offset: pos, Data: s.data})
				break
			}
			take := min(maxSegBytes, len(rem))
			cp := make([]byte, take)
			copy(cp, rem[:take])
			out = append(out, inofs.WriteSegment{Offset: pos, Data: cp})
			pos += int64(take)
			rem = rem[take:]
		}
	}
	return out
}

// RestoreUnder merges older spans underneath d so newer writes in d always win.
// Returns the signed delta in dirtyBytes of d.
func (d *DirtyIntervals) RestoreUnder(older *DirtyIntervals) int64 {
	if older == nil || older.IsEmpty() {
		return 0
	}
	oldDirty := d.dirtyBytes
	merged := DirtyIntervals{spans: older.spans, dirtyBytes: older.dirtyBytes}
	older.spans = nil
	older.dirtyBytes = 0
	for _, newer := range d.spans {
		merged.Insert(newer.start, newer.data)
	}
	d.spans = merged.spans
	d.dirtyBytes = merged.dirtyBytes
	return d.dirtyBytes - oldDirty
}
