package writebuffer

import (
	"bytes"
	"sync/atomic"
	"syscall"
	"testing"
)

// The small-file fast path requires partSize >= smallFileMax (default
// 50_000), so these tests force it with a 64KiB part size.
func smallModeBuffer() *WriteBuffer {
	return NewWriteBuffer("/f", 1<<20, 64<<10)
}

// Part mode: a part size below the small-file threshold keeps every write
// on the split-part path.
func partModeBuffer(partSize int64) *WriteBuffer {
	return NewWriteBuffer("/f", 1<<20, partSize)
}

func TestSmallFileFastPathAndAccessors(t *testing.T) {
	wb := smallModeBuffer()
	if n, err := wb.Write(0, []byte("hello")); err != nil || n != 5 {
		t.Fatalf("first write = %d %v", n, err)
	}
	if n, err := wb.Write(5, []byte(" world")); err != nil || n != 6 {
		t.Fatalf("append write = %d %v", n, err)
	}
	if wb.Size() != 11 {
		t.Fatalf("size = %d, want 11", wb.Size())
	}
	data, small := wb.SmallFileBytes()
	if !small || string(data) != "hello world" {
		t.Fatalf("small image = %q small=%v", data, small)
	}
	if got := wb.Bytes(); string(got) != "hello world" {
		t.Fatalf("Bytes = %q", got)
	}
	if nums := wb.DirtyPartNumbers(); len(nums) != 1 || nums[0] != 1 {
		t.Fatalf("dirty parts = %v, want [1]", nums)
	}
	if !wb.HasDirtyParts() {
		t.Fatal("buffer reports clean after writes")
	}
	buf := make([]byte, 4)
	if n := wb.ReadAt(6, buf); n != 4 || string(buf) != "worl" {
		t.Fatalf("ReadAt(6) = %d %q", n, buf)
	}
	if n := wb.ReadAt(11, buf); n != 0 {
		t.Fatalf("ReadAt at EOF = %d, want 0", n)
	}
}

func TestWriteBeyondMaxReturnsEFBIG(t *testing.T) {
	wb := NewWriteBuffer("/f", 8, 64<<10)
	if _, err := wb.Write(0, make([]byte, 9)); err != syscall.EFBIG {
		t.Fatalf("oversized write err = %v, want EFBIG", err)
	}
	if err := wb.Truncate(9); err != syscall.EFBIG {
		t.Fatalf("oversized truncate err = %v, want EFBIG", err)
	}
}

func TestPartModeSplitAcrossParts(t *testing.T) {
	wb := partModeBuffer(16)
	payload := bytes.Repeat([]byte("x"), 40) // 3 parts of 16
	if _, err := wb.Write(0, payload); err != nil {
		t.Fatal(err)
	}
	if wb.Size() != 40 {
		t.Fatalf("size = %d, want 40", wb.Size())
	}
	if _, small := wb.SmallFileBytes(); small {
		t.Fatal("part-mode buffer reports small fast path")
	}
	if got := wb.Bytes(); !bytes.Equal(got, payload) {
		t.Fatalf("Bytes mismatch: %d bytes", len(got))
	}
	if nums := wb.DirtyPartNumbers(); len(nums) != 3 {
		t.Fatalf("dirty parts = %v, want 3 entries", nums)
	}
	if part := wb.PartData(2); len(part) != 16 {
		t.Fatalf("part 2 len = %d, want 16", len(part))
	}
	if wb.PartData(4) != nil {
		t.Fatal("out-of-range part returned data")
	}
	buf := make([]byte, 20)
	if n := wb.ReadAt(10, buf); n != 20 || !bytes.Equal(buf, bytes.Repeat([]byte("x"), 20)) {
		t.Fatalf("cross-part ReadAt = %d", n)
	}
}

func TestPartModeGapZeroFill(t *testing.T) {
	wb := partModeBuffer(4)
	if _, err := wb.Write(0, []byte("ab")); err != nil {
		t.Fatal(err)
	}
	if _, err := wb.Write(10, []byte("cd")); err != nil {
		t.Fatal(err)
	}
	want := []byte("ab\x00\x00\x00\x00\x00\x00\x00\x00cd")
	if got := wb.Bytes(); !bytes.Equal(got, want) {
		t.Fatalf("gap fill = %q, want %q", got, want)
	}
}

func TestTruncateShrinkAndGrowSmallMode(t *testing.T) {
	wb := smallModeBuffer()
	if _, err := wb.Write(0, []byte("hello world")); err != nil {
		t.Fatal(err)
	}
	if err := wb.Truncate(5); err != nil {
		t.Fatal(err)
	}
	if got := wb.Bytes(); string(got) != "hello" {
		t.Fatalf("after shrink = %q", got)
	}
	if err := wb.Truncate(8); err != nil {
		t.Fatal(err)
	}
	got := wb.Bytes()
	if len(got) != 8 || string(got[:5]) != "hello" || !allZero(got[5:]) {
		t.Fatalf("after grow = %q", got)
	}
	if wb.Size() != 8 {
		t.Fatalf("size after grow = %d", wb.Size())
	}
}

func TestTruncateShrinkPartMode(t *testing.T) {
	wb := partModeBuffer(4)
	if _, err := wb.Write(0, bytes.Repeat([]byte("a"), 12)); err != nil {
		t.Fatal(err)
	}
	if err := wb.Truncate(6); err != nil {
		t.Fatal(err)
	}
	if wb.Size() != 6 {
		t.Fatalf("size = %d, want 6", wb.Size())
	}
	if got := wb.Bytes(); string(got) != "aaaaaa" {
		t.Fatalf("after shrink = %q", got)
	}
	// The dropped tail part no longer reports dirty.
	for _, pn := range wb.DirtyPartNumbers() {
		if pn > 2 {
			t.Fatalf("stale dirty part %d survived the truncate", pn)
		}
	}
	// Re-growing zero-fills.
	if err := wb.Truncate(9); err != nil {
		t.Fatal(err)
	}
	if got := wb.Bytes(); string(got[:6]) != "aaaaaa" || !allZero(got[6:]) {
		t.Fatalf("after regrow = %q", got)
	}
}

func TestLazyLoadRespectsRemoteSize(t *testing.T) {
	wb := partModeBuffer(4)
	var loads atomic.Int32
	remote := map[int][]byte{1: []byte("aaaa"), 2: []byte("bbbb"), 3: []byte("cccc")}
	wb.LoadPart = func(partNum int) ([]byte, error) {
		loads.Add(1)
		return remote[partNum], nil
	}
	wb.SetRemoteSize(8) // parts 1-2 (starts 0,4) are remote-backed; part 3 (start 8) is new

	// A write entirely in the new region must not fetch anything.
	if _, err := wb.Write(8, []byte("ZZ")); err != nil {
		t.Fatal(err)
	}
	if got := loads.Load(); got != 0 {
		t.Fatalf("new-region write fetched %d part(s)", got)
	}
	// Touching the remote-backed region loads exactly that part.
	if _, err := wb.Write(0, []byte("A")); err != nil {
		t.Fatal(err)
	}
	if got := loads.Load(); got != 1 {
		t.Fatalf("remote-region write fetched %d part(s), want 1", got)
	}
	// Full read reconstructs base + overwrite (part 2 loads on demand).
	// The lazy boundary does not change the logical size: only the write
	// extent does (0-1 and 8-10 → 10).
	if err := wb.EnsureLoaded(1); err != nil { // 0-based index of part 2
		t.Fatal(err)
	}
	if wb.Size() != 10 {
		t.Fatalf("size = %d, want 10", wb.Size())
	}
}

func TestClearDirtyAndReset(t *testing.T) {
	wb := smallModeBuffer()
	if _, err := wb.Write(0, []byte("data")); err != nil {
		t.Fatal(err)
	}
	wb.ClearDirty()
	if nums := wb.DirtyPartNumbers(); len(nums) != 0 {
		t.Fatalf("dirty parts after ClearDirty = %v", nums)
	}
	if wb.HasDirtyParts() {
		t.Fatal("HasDirtyParts after ClearDirty")
	}
	if got := wb.Bytes(); string(got) != "data" {
		t.Fatalf("ClearDirty dropped readable data: %q", got)
	}

	wb.Reset()
	if wb.Size() != 0 || wb.Bytes() != nil {
		t.Fatalf("Reset left size=%d bytes=%v", wb.Size(), wb.Bytes())
	}
	if _, small := wb.SmallFileBytes(); small {
		t.Fatal("Reset left small-file state behind")
	}
}

func TestMarkAllDirty(t *testing.T) {
	wb := partModeBuffer(4)
	if _, err := wb.Write(0, []byte("0123456789ab")); err != nil {
		t.Fatal(err)
	}
	wb.ClearDirty()
	wb.MarkAllDirty()
	nums := wb.DirtyPartNumbers()
	if len(nums) != 3 {
		t.Fatalf("MarkAllDirty set %d parts, want 3", len(nums))
	}
}

func allZero(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}

func TestAppendAfterDrainRestoresPartialTail(t *testing.T) {
	wb := partModeBuffer(4)
	wb.SetSmallFileMax(1)
	if _, err := wb.Write(0, []byte("abcdef")); err != nil {
		t.Fatal(err)
	}
	wb.RestorePart = func(int) ([]byte, error) { return nil, syscall.ENOENT }
	wb.MarkRemoteAuthoritative()
	wb.EvictPart(1)

	wb.LoadPart = func(int) ([]byte, error) { return []byte("e"), nil }
	if n, err := wb.Write(6, []byte("ghi")); err == nil || n != 0 || wb.Size() != 6 {
		t.Fatalf("short restore: wrote %d, err=%v, size=%d", n, err, wb.Size())
	}
	wb.LoadPart = func(int) ([]byte, error) { return []byte("ef"), nil }
	if n, err := wb.Write(6, []byte("ghi")); err != nil || n != 3 {
		t.Fatalf("append: wrote %d, err=%v", n, err)
	}
	if got := string(wb.Bytes()); got != "abcdefghi" {
		t.Fatalf("got %q, want abcdefghi", got)
	}
}

func TestEvictedTailRestoreUsesLandedExtent(t *testing.T) {
	wb := partModeBuffer(4)
	wb.SetSmallFileMax(1)
	if _, err := wb.Write(0, []byte("abcdef")); err != nil {
		t.Fatal(err)
	}
	wb.RestorePart = func(int) ([]byte, error) { return nil, syscall.ENOENT }
	wb.LoadPart = func(partNum int) ([]byte, error) {
		if partNum != 2 {
			return nil, syscall.EIO
		}
		return []byte("e"), nil
	}
	wb.MarkRemoteAuthoritative()
	wb.EvictPart(1)

	// Out-of-order FUSE writes and sparse writes can grow the logical EOF
	// past the evicted partial tail before anything restores that tail.
	if _, err := wb.Write(8, []byte("ij")); err != nil {
		t.Fatal(err)
	}
	// The remote image still ends at the landed two-byte tail: a short
	// answer must be rejected without zero-filling the missing byte.
	if n, err := wb.Write(6, []byte("gh")); err == nil || n != 0 || wb.Size() != 10 {
		t.Fatalf("short restore: wrote %d, err=%v, size=%d", n, err, wb.Size())
	}
	wb.LoadPart = func(int) ([]byte, error) { return []byte("ef"), nil }
	if n, err := wb.Write(6, []byte("gh")); err != nil || n != 2 {
		t.Fatalf("restore: wrote %d, err=%v", n, err)
	}
	if got := string(wb.Bytes()); got != "abcdefghij" {
		t.Fatalf("got %q, want abcdefghij", got)
	}
}

// A landed commit removes the shadow spill while this handle's evicted parts
// still reference it: once the handle has armed the remote loader (the
// landing made the remote image authoritative), the restore falls back to
// it — but only for a COMPLETE part, and never before the arming.
func TestEvictedPartFallsBackToRemoteWhenShadowIsGone(t *testing.T) {
	wb := partModeBuffer(4)
	wb.SetSmallFileMax(1)
	if _, err := wb.Write(0, []byte("aaaa")); err != nil {
		t.Fatal(err)
	}
	if _, err := wb.Write(4, []byte("bbbb")); err != nil {
		t.Fatal(err)
	}
	// Simulate the post-commit state: the shadow is gone, the remote now
	// holds the landed bytes, and remoteSize is stale (the buffer was
	// opened before the landing).
	wb.RestorePart = func(partNum int) ([]byte, error) {
		return nil, syscall.ENOENT
	}
	var loads atomic.Int32
	wb.LoadPart = func(partNum int) ([]byte, error) {
		loads.Add(1)
		return []byte("dddd"), nil
	}
	// The handle's landing armed the remote restore.
	wb.MarkRemoteAuthoritative()
	wb.EvictPart(0)
	if err := wb.EnsurePartsForWrite(0, 4); err != nil {
		t.Fatalf("write after the shadow was reclaimed: %v", err)
	}
	if loads.Load() == 0 {
		t.Fatal("the evicted part did not fall back to the remote image")
	}
	if got := string(wb.PartData(1)); got != "dddd" {
		t.Fatalf("restored part = %q, want dddd", got)
	}

	// Both sources failing keeps the shadow diagnostic.
	wb.RestorePart = func(partNum int) ([]byte, error) {
		return nil, syscall.ENOENT
	}
	wb.LoadPart = func(partNum int) ([]byte, error) {
		return nil, syscall.EIO
	}
	wb.EvictPart(0)
	if err := wb.EnsurePartsForWrite(0, 4); err == nil {
		t.Fatal("both restore sources gone must fail, not zero-fill")
	}

	// A loader still clamped to a PRE-LANDING EOF answers nonempty but
	// short: the retained range is incomplete, so restoring it would
	// zero-fill the discarded tail ("a" + zero-fill + X instead of abcX).
	wb3 := partModeBuffer(4)
	wb3.SetSmallFileMax(1)
	if _, err := wb3.Write(0, []byte("abcd")); err != nil {
		t.Fatal(err)
	}
	wb3.RestorePart = func(partNum int) ([]byte, error) {
		return nil, syscall.ENOENT // the queue reclaimed the shadow
	}
	wb3.LoadPart = func(partNum int) ([]byte, error) {
		return []byte("a"), nil // stale boundary captured at open
	}
	wb3.MarkRemoteAuthoritative()
	wb3.EvictPart(0)
	if err := wb3.EnsurePartsForWrite(3, 1); err == nil {
		t.Fatal("a short fallback restored a part and would zero-fill its tail")
	}

	// Second generation: after a landing arms the fallback, a later
	// modification re-diverges ITS parts from the landed image (an
	// interactive staging may sit un-uploaded). Restoring a diverged part
	// must refuse the remote even against a full-length loader answer,
	// while an untouched part of the same landing still restores.
	wb5 := partModeBuffer(8)
	wb5.SetSmallFileMax(1)
	if _, err := wb5.Write(0, []byte("landing-landing-")); err != nil {
		t.Fatal(err)
	}
	wb5.RestorePart = func(partNum int) ([]byte, error) {
		return nil, syscall.EIO // local read failure, B's upload pending
	}
	wb5.LoadPart = func(partNum int) ([]byte, error) {
		return []byte("landing-"), nil // full-length landed image A
	}
	wb5.MarkRemoteAuthoritative()
	wb5.EvictPart(0)
	wb5.EvictPart(1)
	// A write into part 1 (B's acknowledged, un-uploaded modification):
	// the write itself may restore the not-yet-diverged part, but the
	// mutation taints it — once it is evicted again, the remote fallback
	// must refuse and the shadow diagnostic win.
	if _, err := wb5.Write(8, []byte("B-edit-!")); err != nil {
		t.Fatal(err)
	}
	wb5.EvictPart(1)
	if err := wb5.EnsurePartsForWrite(8, 1); err == nil {
		t.Fatal("a diverged part restored from the landed remote image and lost the acknowledged modification")
	}
	// Part 0 still matches the landing: the fallback stays valid there.
	if err := wb5.EnsurePartsForWrite(0, 1); err != nil {
		t.Fatalf("an untouched landed part must still restore: %v", err)
	}

	// Before the arming, a shadow error is NOT evidence that the remote
	// holds this image: interactive staging acknowledges fsync while the
	// upload is still pending, so the fallback must stay off and the
	// shadow diagnostic propagate — even against a full-length stale
	// remote part.
	wb4 := partModeBuffer(4)
	wb4.SetSmallFileMax(1)
	if _, err := wb4.Write(0, []byte("modi")); err != nil {
		t.Fatal(err)
	}
	wb4.RestorePart = func(partNum int) ([]byte, error) {
		return nil, syscall.EIO // local read failure, upload pending
	}
	wb4.LoadPart = func(partNum int) ([]byte, error) {
		return []byte("old!"), nil // pre-modification remote image
	}
	wb4.EvictPart(0)
	err := wb4.EnsurePartsForWrite(0, 4)
	if err == nil {
		t.Fatal("an un-armed fallback silently replaced staged bytes with the stale remote image")
	}
}

func TestCanMaterializeFullRejectsEvictedUploadedParts(t *testing.T) {
	wb := partModeBuffer(4)
	wb.SetSmallFileMax(1)
	if _, err := wb.Write(0, []byte("abcd1234")); err != nil {
		t.Fatal(err)
	}
	if !wb.CanMaterializeFull() {
		t.Fatal("expected resident unseeded buffer to report CanMaterializeFull=true")
	}
	wb.RestorePart = func(partNum int) ([]byte, error) {
		if partNum == 1 {
			return []byte("abcd"), nil
		}
		return []byte("1234"), nil
	}
	wb.EvictPart(0)
	if wb.CanMaterializeFull() {
		t.Fatal("expected CanMaterializeFull=false when part 0 is evicted with remoteSize=0")
	}
	if err := wb.ForceEnsurePartsForWrite(0, wb.Size()); err != nil {
		t.Fatalf("ForceEnsurePartsForWrite: %v", err)
	}
	if !wb.CanMaterializeFull() {
		t.Fatal("expected CanMaterializeFull=true after restoring evicted part")
	}
	if got := string(wb.Bytes()); got != "abcd1234" {
		t.Fatalf("Bytes after restore = %q, want abcd1234", got)
	}
}

func TestCopyRangePreservesResidentCleanAndRestorableParts(t *testing.T) {
	// Buffer 1: seeded in memory with no LoadPart and remoteSize == 0 (like
	// seedBufferFromBytesLocked): part 0 dirty, part 1 resident clean, part 2
	// evicted via RestorePart, part 3 sparse extended hole.
	wb := partModeBuffer(4)
	wb.SetSmallFileMax(1)
	if _, err := wb.Write(0, []byte("aaaaRESCSPIL")); err != nil {
		t.Fatal(err)
	}
	wb.ClearDirty()
	if _, err := wb.Write(0, []byte("DIRT")); err != nil {
		t.Fatal(err)
	}
	wb.RestorePart = func(partNum int) ([]byte, error) {
		if partNum == 3 {
			return []byte("SPIL"), nil
		}
		return nil, syscall.EIO
	}
	wb.EvictPart(2)
	if err := wb.Truncate(16); err != nil {
		t.Fatal(err)
	}
	memBefore := wb.MemoryUsage()

	out := make([]byte, 16)
	n, err := wb.CopyRange(0, out)
	if err != nil || n != 16 {
		t.Fatalf("CopyRange = (%d, %v), want (16, nil)", n, err)
	}
	if want := "DIRTRESCSPIL\x00\x00\x00\x00"; string(out) != want {
		t.Fatalf("CopyRange bytes = %q, want %q", string(out), want)
	}
	if !wb.IsPartLoaded(0) || !wb.IsPartLoaded(1) {
		t.Fatalf("resident parts lost: loaded(0)=%v loaded(1)=%v", wb.IsPartLoaded(0), wb.IsPartLoaded(1))
	}
	if wb.IsPartLoaded(2) || !wb.StreamedPartIndices()[2] {
		t.Fatalf("evicted part 2 not re-evicted: loaded=%v streamed=%v", wb.IsPartLoaded(2), wb.StreamedPartIndices()[2])
	}
	if wb.IsPartLoaded(3) {
		t.Fatal("sparse hole part 3 unexpectedly marked loaded")
	}
	if gotMem := wb.MemoryUsage(); gotMem != memBefore {
		t.Fatalf("MemoryUsage after CopyRange = %d, want %d", gotMem, memBefore)
	}
	checkClean := make([]byte, 4)
	if rn := wb.ReadAt(4, checkClean); rn != 4 || string(checkClean) != "RESC" {
		t.Fatalf("resident clean part 1 after CopyRange = (%d, %q), want (4, RESC)", rn, string(checkClean))
	}

	// Buffer 2: lazy LoadPart-backed buffer where part 0 was pre-loaded (clean)
	// and part 1 is unloaded; CopyRange must keep part 0 loaded and release
	// part 1 back to unloaded.
	wbLazy := partModeBuffer(4)
	wbLazy.SetSmallFileMax(1)
	wbLazy.SeedRemote(8)
	wbLazy.LoadPart = func(partNum int) ([]byte, error) {
		if partNum == 1 {
			return []byte("LAZ0"), nil
		}
		return []byte("LAZ1"), nil
	}
	if err := wbLazy.EnsureLoaded(0); err != nil {
		t.Fatal(err)
	}
	lazyMemBefore := wbLazy.MemoryUsage()
	lazyOut := make([]byte, 8)
	if ln, lerr := wbLazy.CopyRange(0, lazyOut); lerr != nil || ln != 8 || string(lazyOut) != "LAZ0LAZ1" {
		t.Fatalf("wbLazy.CopyRange = (%d, %v, %q), want (8, nil, LAZ0LAZ1)", ln, lerr, string(lazyOut))
	}
	if !wbLazy.IsPartLoaded(0) || wbLazy.IsPartLoaded(1) {
		t.Fatalf("wbLazy residency mismatch: loaded(0)=%v (want true) loaded(1)=%v (want false)",
			wbLazy.IsPartLoaded(0), wbLazy.IsPartLoaded(1))
	}
	if wbLazy.MemoryUsage() != lazyMemBefore {
		t.Fatalf("wbLazy.MemoryUsage = %d, want %d", wbLazy.MemoryUsage(), lazyMemBefore)
	}
}

func TestLoadMissingPartsBeyondRemotePrefix(t *testing.T) {
	wb := partModeBuffer(4)
	wb.SeedRemote(4)
	if _, err := wb.Write(8, []byte("tailEND!")); err != nil {
		t.Fatal(err)
	}
	wb.EvictPart(2)
	wb.RestorePart = func(n int) ([]byte, error) {
		if n != 3 {
			t.Fatalf("unexpected restore of part %d", n)
		}
		return []byte("tail"), nil
	}
	before := wb.MemoryUsage()
	if err := wb.LoadMissingParts(); err == nil {
		t.Fatal("missing remote loader should fail")
	}
	if wb.MemoryUsage() != before || wb.IsPartLoaded(2) || !wb.IsPartLoaded(3) {
		t.Fatal("failed load changed resident parts or memory charge")
	}
	wb.LoadPart = func(n int) ([]byte, error) {
		if n != 1 {
			t.Fatalf("unexpected remote read of part %d", n)
		}
		return []byte("base"), nil
	}
	if err := wb.LoadMissingParts(); err != nil {
		t.Fatal(err)
	}
	if !wb.CanMaterializeFull() || string(wb.Bytes()) != "base\x00\x00\x00\x00tailEND!" {
		t.Fatalf("incomplete image after retry: %q", wb.Bytes())
	}
}

func TestLoadMissingPartsFailsWithoutSpilledData(t *testing.T) {
	wb := partModeBuffer(4)
	if _, err := wb.Write(0, []byte("abcd1234")); err != nil {
		t.Fatal(err)
	}
	wb.EvictPart(0)
	if err := wb.LoadMissingParts(); err == nil {
		t.Fatal("missing spill must prevent publication")
	}
}

func TestCopyRangeEvictedWithoutShadow(t *testing.T) {
	for _, tc := range []struct {
		name                      string
		landed, modified, wantErr bool
	}{
		{"authoritative", true, false, false},
		{"unconfirmed", false, false, true},
		{"modified after landing", true, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wb := partModeBuffer(4)
			if _, err := wb.Write(0, []byte("abcd")); err != nil {
				t.Fatal(err)
			}
			wb.LoadPart = func(int) ([]byte, error) { return []byte("abcd"), nil }
			if tc.landed {
				wb.MarkRemoteAuthoritative()
			}
			if tc.modified {
				if _, err := wb.Write(0, []byte("X")); err != nil {
					t.Fatal(err)
				}
			}
			wb.EvictPart(0)
			dst := []byte("????")
			n, err := wb.CopyRange(0, dst)
			if tc.wantErr {
				if err == nil || n != 0 || string(dst) != "????" {
					t.Fatalf("unrecoverable copy = (%d, %v, %q)", n, err, dst)
				}
			} else if err != nil || n != 4 || string(dst) != "abcd" {
				t.Fatalf("authoritative copy = (%d, %v, %q)", n, err, dst)
			}
			if wb.IsPartLoaded(0) || !wb.StreamedPartIndices()[0] || wb.MemoryUsage() != 0 {
				t.Fatal("CopyRange changed eviction state or memory usage")
			}
		})
	}
}
