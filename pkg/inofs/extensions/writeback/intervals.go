package writeback

import (
	"sort"

	"github.com/mem9-ai/drive9/pkg/inofs"
)

const maxMergeSpanBytes = 4 * 1024 * 1024

/* Coalesced Non-Overlapping Dirty Byte Intervals (RAM + Spilled) */

type span struct {
	start     int64
	length    int64
	data      []byte     // non-nil for in-memory span
	spill     *spillFile // non-nil for spilled span (holds 1 ref)
	fileOff   int64      // byte offset inside spill when spill != nil
	immutable bool       // prevents in-place mutation of data backing array
	spilling  bool       // deduplicates concurrent spill attempts of this RAM span
}

func (s span) end() int64      { return s.start + s.length }
func (s span) isSpilled() bool { return s.spill != nil }

// spanRef is a read-only reference to a dirty byte range held outside w.mu.
// Spilled entries hold 1 reference on spill that must be released via releaseSpanRefs.
type spanRef struct {
	start   int64
	length  int64
	data    []byte
	spill   *spillFile
	fileOff int64
}

func releaseSpanRefs(refs []spanRef) {
	for i := range refs {
		if refs[i].spill != nil {
			refs[i].spill.release()
			refs[i].spill = nil
		}
	}
}

type overlayOp struct {
	dstOff  int64
	length  int64
	data    []byte
	spill   *spillFile
	fileOff int64
}

func releaseOverlayOps(ops []overlayOp) {
	for i := range ops {
		if ops[i].spill != nil {
			ops[i].spill.release()
			ops[i].spill = nil
		}
	}
}

type memSpillCandidate struct {
	start int64
	data  []byte
}

type spilledMemReplacement struct {
	start   int64
	data    []byte
	spill   *spillFile
	fileOff int64
}

// DirtyIntervals stores non-overlapping, ascending dirty byte ranges for one inode.
// Spans may live in RAM (charged to membudget) or on disk in a refcounted spillFile.
type DirtyIntervals struct {
	spans        []span
	dirtyBytes   int64
	memBytes     int64
	spilledBytes int64
}

func (d *DirtyIntervals) DirtyBytes() int64   { return d.dirtyBytes }
func (d *DirtyIntervals) MemBytes() int64     { return d.memBytes }
func (d *DirtyIntervals) SpilledBytes() int64 { return d.spilledBytes }
func (d *DirtyIntervals) HasSpilled() bool    { return d.spilledBytes > 0 }
func (d *DirtyIntervals) IsEmpty() bool       { return len(d.spans) == 0 }
func (d *DirtyIntervals) Len() int            { return len(d.spans) }

// alignUpChunk rounds off up to the next multiple of chunkSize without overflow.
func alignUpChunk(off, chunkSize int64) int64 {
	rem := off % chunkSize
	if rem == 0 {
		return off
	}
	return off + (chunkSize - rem)
}

// HasFullAlignedChunk reports whether d contains at least one contiguous run of
// spans completely covering an aligned [k*chunkSize, (k+1)*chunkSize) window.
func (d *DirtyIntervals) HasFullAlignedChunk(chunkSize int64) bool {
	if chunkSize <= 0 || d.dirtyBytes < chunkSize || len(d.spans) == 0 {
		return false
	}
	runStart := d.spans[0].start
	runEnd := d.spans[0].end()
	for i := 1; i < len(d.spans); i++ {
		s := d.spans[i]
		if s.start == runEnd {
			runEnd = s.end()
			continue
		}
		if runEnd-runStart >= chunkSize {
			alignStart := alignUpChunk(runStart, chunkSize)
			alignEnd := (runEnd / chunkSize) * chunkSize
			if alignEnd > alignStart {
				return true
			}
		}
		runStart = s.start
		runEnd = s.end()
	}
	if runEnd-runStart >= chunkSize {
		alignStart := alignUpChunk(runStart, chunkSize)
		alignEnd := (runEnd / chunkSize) * chunkSize
		return alignEnd > alignStart
	}
	return false
}

// MoveAlignedChunksTo extracts completed chunkSize-aligned byte windows up to
// maxBytes from d into dst while leaving unaligned leading and trailing tails
// in d. Spill file refcounts and RAM/spilled accounting are preserved exactly.
func (d *DirtyIntervals) MoveAlignedChunksTo(dst *DirtyIntervals, chunkSize, maxBytes int64) int64 {
	if dst == nil || chunkSize <= 0 || maxBytes < chunkSize || d.dirtyBytes < chunkSize || len(d.spans) == 0 {
		return 0
	}
	maxAligned := (maxBytes / chunkSize) * chunkSize
	if maxAligned <= 0 {
		return 0
	}

	var (
		kept      []span
		extracted []span
		moved     int64
		keptMem   int64
		keptSpill int64
		extMem    int64
		extSpill  int64
	)

	appendKept := func(s span) {
		kept = append(kept, s)
		if s.isSpilled() {
			keptSpill += s.length
		} else {
			keptMem += s.length
		}
	}
	appendExtracted := func(s span) {
		extracted = append(extracted, s)
		if s.isSpilled() {
			extSpill += s.length
		} else {
			extMem += s.length
		}
	}

	n := len(d.spans)
	for i := 0; i < n; {
		j := i + 1
		runStart := d.spans[i].start
		runEnd := d.spans[i].end()
		for j < n && d.spans[j].start == runEnd {
			runEnd = d.spans[j].end()
			j++
		}

		var alignStart, takeEnd int64
		if moved < maxAligned && runEnd-runStart >= chunkSize {
			aStart := alignUpChunk(runStart, chunkSize)
			aEnd := (runEnd / chunkSize) * chunkSize
			if aEnd > aStart {
				alignStart = aStart
				takeEnd = min(aEnd, aStart+(maxAligned-moved))
			}
		}

		if takeEnd <= alignStart {
			if moved > 0 {
				for k := i; k < j; k++ {
					appendKept(d.spans[k])
				}
			}
			i = j
			continue
		}

		// Lazily initialize kept with any earlier untouched spans once we know
		// at least one aligned chunk is moving.
		if moved == 0 {
			kept = make([]span, 0, len(d.spans))
			for k := 0; k < i; k++ {
				appendKept(d.spans[k])
			}
		}

		for k := i; k < j; k++ {
			s := d.spans[k]
			sStart := s.start
			sEnd := s.end()
			if sEnd <= alignStart || sStart >= takeEnd {
				appendKept(s)
				continue
			}

			// Whole span falls inside [alignStart, takeEnd): transfer directly.
			if sStart >= alignStart && sEnd <= takeEnd {
				if !s.isSpilled() {
					s.immutable = true
					s.spilling = false
				}
				appendExtracted(s)
				continue
			}

			midStart := max(sStart, alignStart)
			midEnd := min(sEnd, takeEnd)
			midLen := midEnd - midStart

			if s.isSpilled() {
				// Retain each derived slice BEFORE releasing the original span ref
				// so the spill file refcount never transiently hits zero.
				if sStart < alignStart {
					leftLen := alignStart - sStart
					s.spill.retain()
					appendKept(span{
						start:   sStart,
						length:  leftLen,
						spill:   s.spill,
						fileOff: s.fileOff,
					})
				}
				s.spill.retain()
				appendExtracted(span{
					start:   midStart,
					length:  midLen,
					spill:   s.spill,
					fileOff: s.fileOff + (midStart - sStart),
				})
				if sEnd > takeEnd {
					rightLen := sEnd - takeEnd
					s.spill.retain()
					appendKept(span{
						start:   takeEnd,
						length:  rightLen,
						spill:   s.spill,
						fileOff: s.fileOff + (takeEnd - sStart),
					})
				}
				s.spill.release()
				continue
			}

			// RAM span split: copy unaligned tails so foreground writes stay
			// mutable and never pin the extracted chunk's backing array.
			if sStart < alignStart {
				leftLen := alignStart - sStart
				leftData := make([]byte, leftLen)
				copy(leftData, s.data[:leftLen])
				appendKept(span{start: sStart, length: leftLen, data: leftData})
			}
			relMidStart := midStart - sStart
			relMidEnd := midEnd - sStart
			appendExtracted(span{
				start:     midStart,
				length:    midLen,
				data:      s.data[relMidStart:relMidEnd:relMidEnd],
				immutable: true,
			})
			if sEnd > takeEnd {
				rightLen := sEnd - takeEnd
				rightData := make([]byte, rightLen)
				copy(rightData, s.data[takeEnd-sStart:])
				appendKept(span{start: takeEnd, length: rightLen, data: rightData})
			}
		}

		moved += takeEnd - alignStart
		i = j
	}

	if moved == 0 {
		return 0
	}

	d.spans = kept
	d.memBytes = keptMem
	d.spilledBytes = keptSpill
	d.dirtyBytes = keptMem + keptSpill

	if dst.IsEmpty() {
		dst.spans = extracted
		dst.memBytes = extMem
		dst.spilledBytes = extSpill
		dst.dirtyBytes = extMem + extSpill
	} else {
		for _, s := range extracted {
			if s.isSpilled() {
				dst.InsertSpilled(s.start, s.length, s.spill, s.fileOff)
				s.spill.release()
			} else {
				dst.Insert(s.start, s.data)
			}
		}
	}
	return moved
}

type byteRange struct {
	start int64
	end   int64
}

// mergedDirtyRanges returns the sorted, merged union of byte ranges covered by
// a and b without copying payload bytes or retaining spill references.
func mergedDirtyRanges(a, b *DirtyIntervals) []byteRange {
	var total int
	if a != nil {
		total += len(a.spans)
	}
	if b != nil {
		total += len(b.spans)
	}
	if total == 0 {
		return nil
	}

	out := make([]byteRange, 0, total)
	appendRange := func(start, end int64) {
		if end <= start {
			return
		}
		if n := len(out); n > 0 && start <= out[n-1].end {
			if end > out[n-1].end {
				out[n-1].end = end
			}
			return
		}
		out = append(out, byteRange{start: start, end: end})
	}

	var i, j int
	var aSpans, bSpans []span
	if a != nil {
		aSpans = a.spans
	}
	if b != nil {
		bSpans = b.spans
	}
	for i < len(aSpans) && j < len(bSpans) {
		if aSpans[i].start <= bSpans[j].start {
			appendRange(aSpans[i].start, aSpans[i].end())
			i++
		} else {
			appendRange(bSpans[j].start, bSpans[j].end())
			j++
		}
	}
	for ; i < len(aSpans); i++ {
		appendRange(aSpans[i].start, aSpans[i].end())
	}
	for ; j < len(bSpans); j++ {
		appendRange(bSpans[j].start, bSpans[j].end())
	}
	return out
}

func (d *DirtyIntervals) MaxEnd() (int64, bool) {
	if len(d.spans) == 0 {
		return 0, false
	}
	return d.spans[len(d.spans)-1].end(), true
}

func (d *DirtyIntervals) Clear() int64 {
	freed := d.dirtyBytes
	for i := range d.spans {
		if d.spans[i].spill != nil {
			d.spans[i].spill.release()
		}
	}
	d.spans = nil
	d.dirtyBytes = 0
	d.memBytes = 0
	d.spilledBytes = 0
	return freed
}

// Insert writes data at off in RAM, coalescing overlapping or touching mutable
// RAM intervals up to maxMergeSpanBytes. Returns the signed delta in dirtyBytes.
func (d *DirtyIntervals) Insert(off int64, data []byte) int64 {
	if len(data) == 0 {
		return 0
	}
	newStart := off
	newLen := int64(len(data))
	newEnd := off + newLen
	oldDirty := d.dirtyBytes

	// Fast path: empty intervals or sequential append onto the last span.
	if n := len(d.spans); n == 0 {
		cp := make([]byte, len(data))
		copy(cp, data)
		d.spans = append(d.spans, span{start: newStart, length: newLen, data: cp})
		d.memBytes = newLen
		d.dirtyBytes = newLen
		return newLen
	} else {
		last := &d.spans[n-1]
		lastEnd := last.end()
		if !last.isSpilled() && !last.immutable && !last.spilling &&
			newStart == lastEnd && len(last.data)+len(data) <= maxMergeSpanBytes {
			last.data = appendSpanData(last.data, data)
			last.length = int64(len(last.data))
			d.memBytes += newLen
			d.dirtyBytes += newLen
			return d.dirtyBytes - oldDirty
		}
		if newStart > lastEnd || (newStart == lastEnd &&
			(last.isSpilled() || last.immutable || last.spilling || len(last.data)+len(data) > maxMergeSpanBytes)) {
			cp := make([]byte, len(data))
			copy(cp, data)
			d.spans = append(d.spans, span{start: newStart, length: newLen, data: cp})
			d.memBytes += newLen
			d.dirtyBytes += newLen
			return d.dirtyBytes - oldDirty
		}
	}

	// Find first span that could touch or overlap [newStart, newEnd].
	idx := sort.Search(len(d.spans), func(i int) bool {
		return d.spans[i].end() >= newStart
	})

	// Fast path: completely contained inside a mutable RAM span.
	if idx < len(d.spans) {
		s := &d.spans[idx]
		if !s.isSpilled() && !s.immutable && !s.spilling && s.start <= newStart && s.end() >= newEnd {
			copy(s.data[newStart-s.start:], data)
			return 0
		}
	}

	// Collect range [first..endIdx) of spans overlapping or merge-touching [newStart, newEnd].
	first := idx
	if first < len(d.spans) && d.spans[first].end() == newStart {
		s := d.spans[first]
		if s.isSpilled() || s.immutable || s.spilling || len(s.data)+len(data) > maxMergeSpanBytes {
			first++
		}
	}

	endIdx := first
	for endIdx < len(d.spans) && d.spans[endIdx].start <= newEnd {
		if d.spans[endIdx].start == newEnd {
			s := d.spans[endIdx]
			if s.isSpilled() || s.immutable || s.spilling {
				break
			}
			mergedLen := int(newLen)
			if first < endIdx && !d.spans[first].isSpilled() && d.spans[first].start < newStart {
				mergedLen += int(newStart - d.spans[first].start)
			}
			if mergedLen+len(s.data) > maxMergeSpanBytes {
				break
			}
		}
		endIdx++
	}

	var replacement []span

	// Handle left overhanging span d.spans[first].
	mergedStart := newStart
	var prefix []byte
	if first < endIdx && d.spans[first].start < newStart {
		fs := d.spans[first]
		leftLen := newStart - fs.start
		if fs.isSpilled() {
			fs.spill.retain()
			replacement = append(replacement, span{
				start:   fs.start,
				length:  leftLen,
				spill:   fs.spill,
				fileOff: fs.fileOff,
			})
		} else if leftLen+newLen <= maxMergeSpanBytes {
			mergedStart = fs.start
			prefix = fs.data[:leftLen]
		} else {
			cp := make([]byte, leftLen)
			copy(cp, fs.data[:leftLen])
			replacement = append(replacement, span{start: fs.start, length: leftLen, data: cp})
		}
	}

	// Handle right overhanging span d.spans[endIdx-1].
	var suffix []byte
	var splitTail *span
	if endIdx > first && d.spans[endIdx-1].end() > newEnd {
		ls := d.spans[endIdx-1]
		rightLen := ls.end() - newEnd
		if ls.isSpilled() {
			ls.spill.retain()
			splitTail = &span{
				start:   newEnd,
				length:  rightLen,
				spill:   ls.spill,
				fileOff: ls.fileOff + (newEnd - ls.start),
			}
		} else {
			tailBytes := ls.data[newEnd-ls.start:]
			if len(prefix)+len(data)+len(tailBytes) <= maxMergeSpanBytes {
				suffix = tailBytes
			} else {
				cp := make([]byte, len(tailBytes))
				copy(cp, tailBytes)
				splitTail = &span{start: newEnd, length: rightLen, data: cp}
			}
		}
	}

	merged := make([]byte, 0, len(prefix)+len(data)+len(suffix))
	merged = append(merged, prefix...)
	merged = append(merged, data...)
	merged = append(merged, suffix...)
	replacement = append(replacement, span{start: mergedStart, length: int64(len(merged)), data: merged})
	if splitTail != nil {
		replacement = append(replacement, *splitTail)
	}

	d.replaceSpans(first, endIdx, replacement)
	return d.dirtyBytes - oldDirty
}

// appendSpanData appends src onto dst using power-of-two capacity growth
// capped at maxMergeSpanBytes, avoiding Go's 1.25x growslice churn when
// sequential writes coalesce into 4 MiB spans.
func appendSpanData(dst, src []byte) []byte {
	need := len(dst) + len(src)
	if need <= cap(dst) {
		return append(dst, src...)
	}
	nextCap := max(cap(dst)*2, need)
	if nextCap > maxMergeSpanBytes {
		nextCap = maxMergeSpanBytes
	}
	grown := make([]byte, len(dst), nextCap)
	copy(grown, dst)
	return append(grown, src...)
}

// InsertSpilled records a spilled byte range backed by sf at fileOff. It retains
// sf as needed, coalesces contiguous extents on the same spillFile, and trims
// any overlapped RAM or spilled spans. Returns the signed delta in dirtyBytes.
func (d *DirtyIntervals) InsertSpilled(off, length int64, sf *spillFile, fileOff int64) int64 {
	if length <= 0 || sf == nil {
		return 0
	}
	newStart := off
	newEnd := off + length
	oldDirty := d.dirtyBytes

	// Fast path: coalesce sequential append onto the last spilled span on the same spillFile.
	if n := len(d.spans); n > 0 {
		last := &d.spans[n-1]
		if last.spill == sf && last.end() == newStart && last.fileOff+last.length == fileOff {
			last.length += length
			d.spilledBytes += length
			d.dirtyBytes += length
			return d.dirtyBytes - oldDirty
		}
		if newStart >= last.end() {
			sf.retain()
			d.spans = append(d.spans, span{start: newStart, length: length, spill: sf, fileOff: fileOff})
			d.spilledBytes += length
			d.dirtyBytes += length
			return d.dirtyBytes - oldDirty
		}
	}

	// Find all spans strictly overlapping [newStart, newEnd).
	first := sort.Search(len(d.spans), func(i int) bool {
		return d.spans[i].end() > newStart
	})
	endIdx := first
	for endIdx < len(d.spans) && d.spans[endIdx].start < newEnd {
		endIdx++
	}

	var replacement []span
	if first < endIdx && d.spans[first].start < newStart {
		fs := d.spans[first]
		leftLen := newStart - fs.start
		if fs.isSpilled() {
			fs.spill.retain()
			replacement = append(replacement, span{
				start:   fs.start,
				length:  leftLen,
				spill:   fs.spill,
				fileOff: fs.fileOff,
			})
		} else {
			cp := make([]byte, leftLen)
			copy(cp, fs.data[:leftLen])
			replacement = append(replacement, span{start: fs.start, length: leftLen, data: cp})
		}
	}

	sf.retain()
	replacement = append(replacement, span{
		start:   newStart,
		length:  length,
		spill:   sf,
		fileOff: fileOff,
	})

	if endIdx > first && d.spans[endIdx-1].end() > newEnd {
		ls := d.spans[endIdx-1]
		rightLen := ls.end() - newEnd
		if ls.isSpilled() {
			ls.spill.retain()
			replacement = append(replacement, span{
				start:   newEnd,
				length:  rightLen,
				spill:   ls.spill,
				fileOff: ls.fileOff + (newEnd - ls.start),
			})
		} else {
			tail := ls.data[newEnd-ls.start:]
			cp := make([]byte, len(tail))
			copy(cp, tail)
			replacement = append(replacement, span{start: newEnd, length: rightLen, data: cp})
		}
	}

	d.replaceSpans(first, endIdx, replacement)
	d.coalesceSpilledAround(first, len(replacement))
	return d.dirtyBytes - oldDirty
}

func (d *DirtyIntervals) replaceSpans(first, endIdx int, replacement []span) {
	var removedMem, removedSpill int64
	for i := first; i < endIdx; i++ {
		s := d.spans[i]
		if s.isSpilled() {
			removedSpill += s.length
			s.spill.release()
		} else {
			removedMem += s.length
		}
	}

	var addedMem, addedSpill int64
	for _, s := range replacement {
		if s.isSpilled() {
			addedSpill += s.length
		} else {
			addedMem += s.length
		}
	}

	next := make([]span, 0, len(d.spans)-(endIdx-first)+len(replacement))
	next = append(next, d.spans[:first]...)
	next = append(next, replacement...)
	next = append(next, d.spans[endIdx:]...)
	d.spans = next
	d.memBytes = d.memBytes - removedMem + addedMem
	d.spilledBytes = d.spilledBytes - removedSpill + addedSpill
	d.dirtyBytes = d.memBytes + d.spilledBytes
}

func (d *DirtyIntervals) coalesceSpilledAround(pos, inserted int) {
	if len(d.spans) < 2 {
		return
	}
	lo := max(0, pos-1)
	hi := min(len(d.spans)-1, pos+inserted)
	out := d.spans[:lo]
	for i := lo; i <= hi; i++ {
		cur := d.spans[i]
		if len(out) > 0 {
			prev := &out[len(out)-1]
			if prev.isSpilled() && cur.isSpilled() && prev.spill == cur.spill &&
				prev.end() == cur.start && prev.fileOff+prev.length == cur.fileOff {
				prev.length += cur.length
				cur.spill.release()
				continue
			}
		}
		out = append(out, cur)
	}
	if hi+1 < len(d.spans) {
		out = append(out, d.spans[hi+1:]...)
	}
	d.spans = out
}

// findInPlaceSpill checks whether [off, off+length) is completely contained
// inside an existing span backed by sf, returning the file offset inside sf.
func (d *DirtyIntervals) findInPlaceSpill(off, length int64, sf *spillFile) (int64, bool) {
	if length <= 0 || sf == nil || len(d.spans) == 0 {
		return 0, false
	}
	idx := sort.Search(len(d.spans), func(i int) bool {
		return d.spans[i].end() > off
	})
	if idx >= len(d.spans) {
		return 0, false
	}
	s := d.spans[idx]
	if s.spill == sf && s.start <= off && s.end() >= off+length {
		return s.fileOff + (off - s.start), true
	}
	return 0, false
}

// Truncate discards all dirty bytes at or beyond newSize and returns freed dirtyBytes.
func (d *DirtyIntervals) Truncate(newSize int64) int64 {
	if len(d.spans) == 0 {
		return 0
	}
	oldDirty := d.dirtyBytes
	keep := len(d.spans)
	for keep > 0 && d.spans[keep-1].start >= newSize {
		s := d.spans[keep-1]
		if s.isSpilled() {
			d.spilledBytes -= s.length
			s.spill.release()
		} else {
			d.memBytes -= s.length
		}
		keep--
	}
	d.spans = d.spans[:keep]
	if keep > 0 {
		last := &d.spans[keep-1]
		if last.end() > newSize {
			trimmed := last.end() - newSize
			if last.isSpilled() {
				last.length = newSize - last.start
				d.spilledBytes -= trimmed
			} else {
				keepLen := newSize - last.start
				last.data = append([]byte(nil), last.data[:keepLen]...)
				last.length = keepLen
				last.immutable = false
				last.spilling = false
				d.memBytes -= trimmed
			}
		}
	}
	d.dirtyBytes = d.memBytes + d.spilledBytes
	return oldDirty - d.dirtyBytes
}

// PunchRange removes dirty bytes in [start, end) and returns freed dirtyBytes.
func (d *DirtyIntervals) PunchRange(start, end int64) int64 {
	if start >= end || len(d.spans) == 0 {
		return 0
	}
	oldDirty := d.dirtyBytes
	next := make([]span, 0, len(d.spans))
	var newMem, newSpill int64
	for _, s := range d.spans {
		sEnd := s.end()
		if sEnd <= start || s.start >= end {
			next = append(next, s)
			if s.isSpilled() {
				newSpill += s.length
			} else {
				newMem += s.length
			}
			continue
		}
		if s.isSpilled() {
			if s.start < start {
				s.spill.retain()
				leftLen := start - s.start
				next = append(next, span{start: s.start, length: leftLen, spill: s.spill, fileOff: s.fileOff})
				newSpill += leftLen
			}
			if sEnd > end {
				s.spill.retain()
				rightLen := sEnd - end
				next = append(next, span{start: end, length: rightLen, spill: s.spill, fileOff: s.fileOff + (end - s.start)})
				newSpill += rightLen
			}
			s.spill.release()
			continue
		}
		if s.start < start {
			left := make([]byte, start-s.start)
			copy(left, s.data[:start-s.start])
			next = append(next, span{start: s.start, length: int64(len(left)), data: left})
			newMem += int64(len(left))
		}
		if sEnd > end {
			right := make([]byte, sEnd-end)
			copy(right, s.data[end-s.start:])
			next = append(next, span{start: end, length: int64(len(right)), data: right})
			newMem += int64(len(right))
		}
	}
	d.spans = next
	d.memBytes = newMem
	d.spilledBytes = newSpill
	d.dirtyBytes = newMem + newSpill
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

// HasSpilledInRange reports whether any spilled span overlaps [start, end).
func (d *DirtyIntervals) HasSpilledInRange(start, end int64) bool {
	if d.spilledBytes == 0 || start >= end {
		return false
	}
	idx := sort.Search(len(d.spans), func(i int) bool {
		return d.spans[i].end() > start
	})
	for i := idx; i < len(d.spans); i++ {
		s := d.spans[i]
		if s.start >= end {
			break
		}
		if s.isSpilled() {
			return true
		}
	}
	return false
}

// OverlayInto copies any in-memory dirty bytes overlapping [off, off+len(dst)) into dst.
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
		if s.isSpilled() {
			continue
		}
		ovStart := max(s.start, off)
		ovEnd := min(s.end(), readEnd)
		copy(dst[ovStart-off:ovEnd-off], s.data[ovStart-s.start:ovEnd-s.start])
	}
}

// collectOverlayOps appends read operations for spans overlapping [off, off+length).
// RAM spans are marked immutable (zero-copy slice); spilled spans retain a ref.
func (d *DirtyIntervals) collectOverlayOps(off, length int64, ops []overlayOp) []overlayOp {
	if length <= 0 || len(d.spans) == 0 {
		return ops
	}
	readEnd := off + length
	idx := sort.Search(len(d.spans), func(i int) bool {
		return d.spans[i].end() > off
	})
	for i := idx; i < len(d.spans); i++ {
		s := &d.spans[i]
		if s.start >= readEnd {
			break
		}
		ovStart := max(s.start, off)
		ovEnd := min(s.end(), readEnd)
		ovLen := ovEnd - ovStart
		if s.isSpilled() {
			s.spill.retain()
			ops = append(ops, overlayOp{
				dstOff:  ovStart - off,
				length:  ovLen,
				spill:   s.spill,
				fileOff: s.fileOff + (ovStart - s.start),
			})
		} else {
			s.immutable = true
			relStart := ovStart - s.start
			relEnd := ovEnd - s.start
			ops = append(ops, overlayOp{
				dstOff: ovStart - off,
				length: ovLen,
				data:   s.data[relStart:relEnd:relEnd],
			})
		}
	}
	return ops
}

func applyOverlayOps(dst []byte, ops []overlayOp) error {
	for _, op := range ops {
		target := dst[op.dstOff : op.dstOff+op.length]
		if op.spill != nil {
			if err := op.spill.readAt(op.fileOff, target); err != nil {
				return err
			}
		} else {
			copy(target, op.data)
		}
	}
	return nil
}

// MoveFrom moves all spans from src into d (O(1) swap when d is empty),
// transferring all spillFile references directly without copying.
func (d *DirtyIntervals) MoveFrom(src *DirtyIntervals) {
	if src == nil || src.IsEmpty() {
		return
	}
	if d.IsEmpty() {
		*d = *src
		*src = DirtyIntervals{}
		return
	}
	// Overlay src on top of d.
	for _, s := range src.spans {
		if s.isSpilled() {
			d.InsertSpilled(s.start, s.length, s.spill, s.fileOff)
			s.spill.release()
		} else {
			d.Insert(s.start, s.data)
		}
	}
	src.spans = nil
	src.dirtyBytes = 0
	src.memBytes = 0
	src.spilledBytes = 0
}

// snapshotSpanRefs returns read-only span references without copying payload bytes.
// RAM spans are marked immutable and spilled spans retain 1 reference each.
func (d *DirtyIntervals) snapshotSpanRefs() []spanRef {
	if len(d.spans) == 0 {
		return nil
	}
	refs := make([]spanRef, 0, len(d.spans))
	for i := range d.spans {
		s := &d.spans[i]
		if s.isSpilled() {
			s.spill.retain()
			refs = append(refs, spanRef{
				start:   s.start,
				length:  s.length,
				spill:   s.spill,
				fileOff: s.fileOff,
			})
		} else {
			s.immutable = true
			refs = append(refs, spanRef{
				start:  s.start,
				length: s.length,
				data:   s.data[:len(s.data):len(s.data)],
			})
		}
	}
	return refs
}

// mergedSpanRefs snapshots the union of older (underneath) and newer (on top)
// without copying payload bytes. Spilled entries in the returned slice each hold
// 1 reference that the caller must release via releaseSpanRefs.
func mergedSpanRefs(older, newer *DirtyIntervals) []spanRef {
	if older == nil || older.IsEmpty() {
		if newer == nil {
			return nil
		}
		return newer.snapshotSpanRefs()
	}
	if newer == nil || newer.IsEmpty() {
		return older.snapshotSpanRefs()
	}

	var tmp DirtyIntervals
	for i := range older.spans {
		s := &older.spans[i]
		if s.isSpilled() {
			s.spill.retain()
			tmp.spans = append(tmp.spans, span{
				start:   s.start,
				length:  s.length,
				spill:   s.spill,
				fileOff: s.fileOff,
			})
			tmp.spilledBytes += s.length
		} else {
			s.immutable = true
			tmp.spans = append(tmp.spans, span{
				start:     s.start,
				length:    s.length,
				data:      s.data[:len(s.data):len(s.data)],
				immutable: true,
			})
			tmp.memBytes += s.length
		}
	}
	tmp.dirtyBytes = tmp.memBytes + tmp.spilledBytes

	for i := range newer.spans {
		s := &newer.spans[i]
		if s.isSpilled() {
			tmp.InsertSpilled(s.start, s.length, s.spill, s.fileOff)
		} else {
			s.immutable = true
			tmp.overlayImmutableMemSpan(s.start, s.data[:len(s.data):len(s.data)])
		}
	}

	refs := make([]spanRef, 0, len(tmp.spans))
	for _, s := range tmp.spans {
		refs = append(refs, spanRef{
			start:   s.start,
			length:  s.length,
			data:    s.data,
			spill:   s.spill,
			fileOff: s.fileOff,
		})
	}
	return refs
}

func (d *DirtyIntervals) overlayImmutableMemSpan(off int64, data []byte) {
	if len(data) == 0 {
		return
	}
	newStart := off
	newLen := int64(len(data))
	newEnd := off + newLen

	first := sort.Search(len(d.spans), func(i int) bool {
		return d.spans[i].end() > newStart
	})
	endIdx := first
	for endIdx < len(d.spans) && d.spans[endIdx].start < newEnd {
		endIdx++
	}

	var replacement []span
	if first < endIdx && d.spans[first].start < newStart {
		fs := d.spans[first]
		leftLen := newStart - fs.start
		if fs.isSpilled() {
			fs.spill.retain()
			replacement = append(replacement, span{start: fs.start, length: leftLen, spill: fs.spill, fileOff: fs.fileOff})
		} else {
			replacement = append(replacement, span{
				start:     fs.start,
				length:    leftLen,
				data:      fs.data[:leftLen:leftLen],
				immutable: true,
			})
		}
	}

	replacement = append(replacement, span{
		start:     newStart,
		length:    newLen,
		data:      data,
		immutable: true,
	})

	if endIdx > first && d.spans[endIdx-1].end() > newEnd {
		ls := d.spans[endIdx-1]
		rightLen := ls.end() - newEnd
		if ls.isSpilled() {
			ls.spill.retain()
			replacement = append(replacement, span{
				start:   newEnd,
				length:  rightLen,
				spill:   ls.spill,
				fileOff: ls.fileOff + (newEnd - ls.start),
			})
		} else {
			rel := newEnd - ls.start
			replacement = append(replacement, span{
				start:     newEnd,
				length:    rightLen,
				data:      ls.data[rel:len(ls.data):len(ls.data)],
				immutable: true,
			})
		}
	}

	d.replaceSpans(first, endIdx, replacement)
}

// markMemSpansForSpill marks all unspilled RAM spans as immutable+spilling and
// returns their slice headers for out-of-lock disk spill without copying RAM.
func (d *DirtyIntervals) markMemSpansForSpill() []memSpillCandidate {
	if d.memBytes == 0 {
		return nil
	}
	var out []memSpillCandidate
	for i := range d.spans {
		s := &d.spans[i]
		if s.isSpilled() || s.spilling || len(s.data) == 0 {
			continue
		}
		s.immutable = true
		s.spilling = true
		out = append(out, memSpillCandidate{
			start: s.start,
			data:  s.data[:len(s.data):len(s.data)],
		})
	}
	return out
}

func (d *DirtyIntervals) clearSpillingFlags(candidates []memSpillCandidate) {
	for _, c := range candidates {
		idx := sort.Search(len(d.spans), func(i int) bool {
			return d.spans[i].start >= c.start
		})
		if idx < len(d.spans) && !d.spans[idx].isSpilled() && d.spans[idx].start == c.start {
			d.spans[idx].spilling = false
		}
	}
}

// commitSpilledMemSpans replaces still-identical RAM spans with their spilled
// counterparts, returning the exact RAM bytes freed.
func (d *DirtyIntervals) commitSpilledMemSpans(reps []spilledMemReplacement) int64 {
	var freedRAM int64
	for _, rep := range reps {
		idx := sort.Search(len(d.spans), func(i int) bool {
			return d.spans[i].start >= rep.start
		})
		if idx >= len(d.spans) {
			continue
		}
		s := &d.spans[idx]
		if s.isSpilled() || s.start != rep.start || len(s.data) != len(rep.data) {
			continue
		}
		if len(rep.data) > 0 && &s.data[0] != &rep.data[0] {
			continue
		}
		nBytes := int64(len(rep.data))
		rep.spill.retain()
		*s = span{
			start:   rep.start,
			length:  nBytes,
			spill:   rep.spill,
			fileOff: rep.fileOff,
		}
		d.memBytes -= nBytes
		d.spilledBytes += nBytes
		freedRAM += nBytes
	}
	if freedRAM > 0 && len(d.spans) > 1 {
		d.coalesceSpilledAround(0, len(d.spans))
	}
	d.dirtyBytes = d.memBytes + d.spilledBytes
	return freedRAM
}

// TakeSegments drains all in-memory dirty spans in ascending order, coalescing
// touching spans up to maxSegBytes and splitting larger spans.
// Only used for purely in-memory spans (e.g. inline BatchCreate).
func (d *DirtyIntervals) TakeSegments(maxSegBytes int) []inofs.WriteSegment {
	if maxSegBytes < 4096 {
		maxSegBytes = 4096
	}
	oldSpans := d.spans
	d.spans = nil
	d.dirtyBytes = 0
	d.memBytes = 0
	d.spilledBytes = 0

	var out []inofs.WriteSegment
	for _, s := range oldSpans {
		if s.isSpilled() {
			s.spill.release()
			continue
		}
		pos := s.start
		rem := s.data[:len(s.data):len(s.data)]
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
				out = append(out, inofs.WriteSegment{Offset: pos, Data: rem})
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

// contiguousRunBytes computes how many contiguous bytes starting at refs[idx]
// (at relative offset srcOff) can be coalesced up to limit.
func contiguousRunBytes(refs []spanRef, idx int, srcOff, limit int64) int64 {
	if idx >= len(refs) || limit <= 0 {
		return 0
	}
	rem := refs[idx].length - srcOff
	if rem >= limit {
		return limit
	}
	total := rem
	expectedOff := refs[idx].start + refs[idx].length
	for k := idx + 1; k < len(refs) && total < limit; k++ {
		if refs[k].start != expectedOff {
			break
		}
		take := min(refs[k].length, limit-total)
		total += take
		expectedOff += refs[k].length
	}
	return total
}

// streamSpanRefBatches reads spanRefs (from RAM or spill files) and invokes fn
// with batches of <= maxBatchBytes payload bytes each. Individual coalesced or
// spill-backed segments are capped at maxMergeSpanBytes (4 MiB) so pooled
// buffers stay within ioBufPool's size classes, while already-sized RAM spans
// (such as 4 MiB aligned spans) are passed through zero-copy without copying
// into scratch buffers. Scratch buffers are rented from ioBufPool and recycled
// only after fn returns.
func streamSpanRefBatches(
	refs []spanRef,
	maxBatchBytes int,
	fn func(segs []inofs.WriteSegment, final bool) error,
) error {
	if maxBatchBytes < 4096 {
		maxBatchBytes = 4096
	}
	maxSegCoalesce := min(maxBatchBytes, maxMergeSpanBytes)

	hasData := false
	for _, r := range refs {
		if r.length > 0 {
			hasData = true
			break
		}
	}
	if !hasData {
		return nil
	}

	initCap := min(len(refs), 64)
	batch := make([]inofs.WriteSegment, 0, initCap)
	batchOwned := make([]bool, 0, initCap)
	var (
		rented     []pooledBuf
		batchBytes int
	)
	defer func() {
		releasePooledBufs(rented)
	}()

	flushBatch := func(final bool) error {
		err := fn(batch, final)
		releasePooledBufs(rented)
		rented = rented[:0]
		batch = batch[:0]
		batchOwned = batchOwned[:0]
		batchBytes = 0
		return err
	}

	for idx, r := range refs {
		pos := r.start
		rem := r.length
		srcOff := int64(0)
		for rem > 0 {
			space := maxBatchBytes - batchBytes
			if space <= 0 {
				if err := flushBatch(false); err != nil {
					return err
				}
				space = maxBatchBytes
			}

			// Coalesce adjacent spans only into an undersized (< maxSegCoalesce)
			// trailing segment so 4 MiB RAM spans pass through zero-copy and
			// pooled scratch buffers never exceed ioBufPool's 4 MiB class.
			canCoalesce := false
			var mergeRoom int
			if n := len(batch); n > 0 && batch[n-1].Offset+int64(len(batch[n-1].Data)) == pos {
				mergeRoom = maxSegCoalesce - len(batch[n-1].Data)
				canCoalesce = mergeRoom > 0
			}

			if canCoalesce {
				n := len(batch)
				last := &batch[n-1]
				oldLen := len(last.Data)
				coalesceCap := min(space, mergeRoom)
				step := min(rem, int64(coalesceCap))
				needLen := oldLen + int(step)

				if batchOwned[n-1] && needLen <= cap(last.Data) {
					dst := last.Data[:needLen]
					if r.spill != nil {
						if err := r.spill.readAt(r.fileOff+srcOff, dst[oldLen:needLen]); err != nil {
							return err
						}
					} else {
						copy(dst[oldLen:needLen], r.data[srcOff:srcOff+step])
					}
					last.Data = dst
				} else {
					runTail := contiguousRunBytes(refs, idx, srcOff, int64(coalesceCap))
					allocSize := max(needLen, oldLen+int(runTail))
					pb, dst := ioBufPool.get(allocSize)
					rented = append(rented, pb)
					copy(dst[:oldLen], last.Data)
					if r.spill != nil {
						if err := r.spill.readAt(r.fileOff+srcOff, dst[oldLen:needLen]); err != nil {
							return err
						}
					} else {
						copy(dst[oldLen:needLen], r.data[srcOff:srcOff+step])
					}
					last.Data = dst[:needLen]
					batchOwned[n-1] = true
				}

				batchBytes += int(step)
				pos += step
				srcOff += step
				rem -= step
				continue
			}

			if r.spill != nil {
				segCap := min(space, maxSegCoalesce)
				step := min(rem, int64(segCap))
				runLen := contiguousRunBytes(refs, idx, srcOff, int64(segCap))
				allocSize := max(int(step), int(runLen))
				pb, dst := ioBufPool.get(allocSize)
				rented = append(rented, pb)
				if err := r.spill.readAt(r.fileOff+srcOff, dst[:step]); err != nil {
					return err
				}
				batch = append(batch, inofs.WriteSegment{Offset: pos, Data: dst[:step]})
				batchOwned = append(batchOwned, true)

				batchBytes += int(step)
				pos += step
				srcOff += step
				rem -= step
				continue
			}

			// Zero-copy RAM span: pass the immutable slice directly without copying.
			step := min(rem, int64(space))
			chunk := r.data[srcOff : srcOff+step : srcOff+step]
			batch = append(batch, inofs.WriteSegment{Offset: pos, Data: chunk})
			batchOwned = append(batchOwned, false)

			batchBytes += int(step)
			pos += step
			srcOff += step
			rem -= step
		}
	}

	if len(batch) > 0 {
		return flushBatch(true)
	}
	return nil
}

// RestoreUnder merges older spans underneath d so newer writes in d always win.
// Both older and d may contain mixed RAM and spilled spans without loading
// spilled data back into RAM. Returns the signed delta in dirtyBytes of d.
func (d *DirtyIntervals) RestoreUnder(older *DirtyIntervals) int64 {
	if older == nil || older.IsEmpty() {
		return 0
	}
	oldDirty := d.dirtyBytes
	merged := *older
	*older = DirtyIntervals{}

	for _, newer := range d.spans {
		if newer.isSpilled() {
			merged.InsertSpilled(newer.start, newer.length, newer.spill, newer.fileOff)
			newer.spill.release()
		} else {
			merged.Insert(newer.start, newer.data)
		}
	}
	*d = merged
	return d.dirtyBytes - oldDirty
}
