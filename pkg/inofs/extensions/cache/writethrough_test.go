package cache

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* Full-Capability Counting Test Backend */

type fullCountingFS struct {
	*countingFS

	writeSegs     atomic.Int64
	writeAts      atomic.Int64
	readDirPages  atomic.Int64
	lseeks        atomic.Int64
	copyRanges    atomic.Int64
	opaqueCursors bool
	zeroRevision  bool

	onWriteSegments func(ctx context.Context, ino uint64, segments []inofs.WriteSegment, expectedSize *int64)
}

var (
	_ inofs.BatchWriter = (*fullCountingFS)(nil)
	_ inofs.DirStreamFS = (*fullCountingFS)(nil)
	_ inofs.LseekFS     = (*fullCountingFS)(nil)
	_ inofs.CopyRangeFS = (*fullCountingFS)(nil)
)

func newFullCountingFS() *fullCountingFS {
	return &fullCountingFS{countingFS: newCountingFS()}
}

func (f *fullCountingFS) WriteAt(ctx context.Context, ino uint64, off int64, data []byte) (int, error) {
	f.writeAts.Add(1)
	return f.mem.WriteAt(ctx, ino, off, data)
}

func (f *fullCountingFS) WriteSegments(ctx context.Context, ino uint64, segments []inofs.WriteSegment, expectedSize *int64) (inofs.Attr, error) {
	f.writeSegs.Add(1)
	attr, err := f.mem.WriteSegments(ctx, ino, segments, expectedSize)
	if err != nil {
		return inofs.Attr{}, err
	}
	if f.onWriteSegments != nil {
		f.onWriteSegments(ctx, ino, segments, expectedSize)
	}
	if f.zeroRevision {
		attr.Revision = 0
	}
	return attr, nil
}

func (f *fullCountingFS) ReadDirPage(ctx context.Context, ino uint64, cursor string, limit int) (inofs.DirPage, error) {
	f.readDirPages.Add(1)
	rawCursor := cursor
	if f.opaqueCursors && cursor != "" {
		stripped, ok := strings.CutPrefix(cursor, "tok-")
		if !ok {
			return inofs.DirPage{}, inofs.ErrInvalid
		}
		rawCursor = stripped
	}
	page, err := f.mem.ReadDirPage(ctx, ino, rawCursor, limit)
	if err != nil {
		return inofs.DirPage{}, err
	}
	if f.opaqueCursors && page.NextCursor != "" {
		page.NextCursor = "tok-" + page.NextCursor
	}
	return page, nil
}

func (f *fullCountingFS) Lseek(ctx context.Context, ino uint64, offset int64, whence int) (int64, error) {
	f.lseeks.Add(1)
	return f.mem.Lseek(ctx, ino, offset, whence)
}

func (f *fullCountingFS) CopyFileRange(ctx context.Context, srcIno uint64, srcOff int64, dstIno uint64, dstOff int64, length int64) (int64, error) {
	f.copyRanges.Add(1)
	return f.mem.CopyFileRange(ctx, srcIno, srcOff, dstIno, dstOff, length)
}

func readAllViaCache(t *testing.T, ctx context.Context, cfs *FS, ino uint64, size int64, chunk int) []byte {
	t.Helper()
	out := make([]byte, 0, size)
	buf := make([]byte, chunk)
	var off int64
	for {
		n, err := cfs.ReadAt(ctx, ino, off, buf)
		if err != nil {
			t.Fatalf("ReadAt(%d, %d): %v", ino, off, err)
		}
		if n == 0 {
			break
		}
		out = append(out, buf[:n]...)
		off += int64(n)
	}
	return out
}

/* Write-Through Localized Block Maintenance Tests */

func TestCacheWriteThroughFullFileZeroBackendReads(t *testing.T) {
	ctx := context.Background()
	backend := newFullCountingFS()
	diskDir := t.TempDir()
	budget := membudget.New(32*1024*1024, membudget.ModeEnforce, nil)

	cfs := New(backend, Config{
		BlockSize:          256 * 1024,
		MaxDataBytes:       16 * 1024 * 1024,
		DiskCacheDir:       diskDir,
		DiskCacheMaxBytes:  32 * 1024 * 1024,
		DiskCacheFreeRatio: -1,
		Budget:             budget,
		ReadaheadBlocks:    -1,
	})
	t.Cleanup(func() { _ = cfs.Stop(ctx) })

	// Case 1: Brand-new file written via WriteSegments (multiple blocks + partial tail).
	attr, f, err := cfs.Create(ctx, inofs.RootIno, "fresh.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	_ = f.Release(ctx)

	payload := makePatternPayload(1024*1024 + 12345) // 4 full 256 KiB blocks + 12345 B tail
	sz := int64(len(payload))
	committed, err := cfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: payload}}, &sz)
	if err != nil {
		t.Fatalf("WriteSegments: %v", err)
	}
	if committed.Size != sz || committed.Revision <= attr.Revision {
		t.Fatalf("unexpected committed attr: %+v", committed)
	}

	readsBefore := backend.readAts.Load()
	got := readAllViaCache(t, ctx, cfs, attr.Ino, sz, 256*1024)
	if !bytes.Equal(got, payload) {
		t.Fatalf("full write-through readback mismatch")
	}
	if backend.readAts.Load() != readsBefore {
		t.Fatalf("expected 0 backend ReadAt calls after full write-through, got %d", backend.readAts.Load()-readsBefore)
	}
	if used := budget.UsedBy(membudget.ClassReadCache); used != sz {
		t.Fatalf("read cache budget = %d, want %d", used, sz)
	}

	// Verify L2 disk cache was also populated by write-through: ResetAll clears L1,
	// refresh attr so revision is known, and readback hits L2 with 0 backend reads!
	backend.mem.EventHub().Publish(inofs.CacheEvent{Kind: inofs.EventResetAll})
	if _, err := cfs.GetAttr(ctx, attr.Ino); err != nil {
		t.Fatalf("getattr after reset: %v", err)
	}
	readsBefore = backend.readAts.Load()
	got = readAllViaCache(t, ctx, cfs, attr.Ino, sz, 256*1024)
	if !bytes.Equal(got, payload) {
		t.Fatalf("L2 write-through readback mismatch")
	}
	if backend.readAts.Load() != readsBefore {
		t.Fatalf("expected 0 backend ReadAt calls via L2 after write-through, got %d", backend.readAts.Load()-readsBefore)
	}

	// Case 2: Cold attr (prevRev == 0) still populates completely-overwritten blocks!
	attr2, f2, err := cfs.Create(ctx, inofs.RootIno, "cold.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create cold: %v", err)
	}
	_ = f2.Release(ctx)
	cfs.meta.invalidateAttr(attr2.Ino)

	// Adjacent 4 KiB segments filling a full 256 KiB block + overlapping segments (later wins).
	segs := make([]inofs.WriteSegment, 0, 66)
	want2 := makePatternPayload(256 * 1024)
	for off := 0; off < 256*1024; off += 4096 {
		segs = append(segs, inofs.WriteSegment{
			Offset: int64(off),
			Data:   append([]byte(nil), want2[off:off+4096]...),
		})
	}
	override := bytes.Repeat([]byte{0xEE}, 1024)
	segs = append(segs, inofs.WriteSegment{Offset: 5000, Data: override})
	copy(want2[5000:6024], override)

	sz2 := int64(len(want2))
	if _, err := cfs.WriteSegments(ctx, attr2.Ino, segs, &sz2); err != nil {
		t.Fatalf("WriteSegments adjacent+overlap: %v", err)
	}
	readsBefore = backend.readAts.Load()
	got2 := readAllViaCache(t, ctx, cfs, attr2.Ino, sz2, 256*1024)
	if !bytes.Equal(got2, want2) {
		t.Fatalf("adjacent+overlap write-through readback mismatch")
	}
	if backend.readAts.Load() != readsBefore {
		t.Fatalf("expected 0 backend reads for full-covered cold attr write, got %d", backend.readAts.Load()-readsBefore)
	}

	// Case 3: Direct FS.WriteAt on BatchWriter inner routes through WriteSegments with 0 backend reads!
	attr3, f3, err := cfs.Create(ctx, inofs.RootIno, "direct-writeat.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create writeat: %v", err)
	}
	_ = f3.Release(ctx)
	want3 := makePatternPayload(512 * 1024)
	if n, err := cfs.WriteAt(ctx, attr3.Ino, 0, want3); err != nil || n != len(want3) {
		t.Fatalf("WriteAt: n=%d err=%v", n, err)
	}
	readsBefore = backend.readAts.Load()
	got3 := readAllViaCache(t, ctx, cfs, attr3.Ino, int64(len(want3)), 256*1024)
	if !bytes.Equal(got3, want3) {
		t.Fatalf("WriteAt write-through readback mismatch")
	}
	if backend.readAts.Load() != readsBefore {
		t.Fatalf("expected 0 backend reads after WriteAt on BatchWriter, got %d", backend.readAts.Load()-readsBefore)
	}
}

func TestCacheWriteThroughPartialPatchIn2MiBFile(t *testing.T) {
	ctx := context.Background()
	backend := newFullCountingFS()
	const (
		blockSize = 256 * 1024
		fileSize  = 2 * 1024 * 1024 // 8 blocks
	)

	cfs := New(backend, Config{
		BlockSize:       blockSize,
		MaxDataBytes:    16 * 1024 * 1024,
		ReadaheadBlocks: -1,
	})
	t.Cleanup(func() { _ = cfs.Stop(ctx) })

	attr, f, err := cfs.Create(ctx, inofs.RootIno, "sqlite.db", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	_ = f.Release(ctx)

	expected := makePatternPayload(fileSize)
	sz := int64(fileSize)
	if _, err := cfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: append([]byte(nil), expected...)}}, &sz); err != nil {
		t.Fatalf("initial WriteSegments: %v", err)
	}

	// Patch a single 4 KiB page inside block 2 (offset 2*256 KiB + 4096).
	patchOff := int64(2*blockSize + 4096)
	patch := bytes.Repeat([]byte{0xA5}, 4096)
	copy(expected[patchOff:patchOff+4096], patch)

	if _, err := cfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: patchOff, Data: patch}}, nil); err != nil {
		t.Fatalf("patch WriteSegments: %v", err)
	}

	// Verify ALL 8 blocks (7 untouched + 1 COW-patched) serve from L1 with 0 backend reads!
	readsBefore := backend.readAts.Load()
	got := readAllViaCache(t, ctx, cfs, attr.Ino, fileSize, blockSize)
	if !bytes.Equal(got, expected) {
		t.Fatalf("2 MiB file content mismatch after 4 KiB partial patch")
	}
	if backend.readAts.Load() != readsBefore {
		t.Fatalf("expected 0 backend reads across all 8 blocks after 4 KiB patch, got %d", backend.readAts.Load()-readsBefore)
	}

	// Patch spanning across block boundary (block 4 tail + block 5 head).
	crossOff := int64(5*blockSize - 2048)
	crossPatch := bytes.Repeat([]byte{0x5A}, 4096)
	copy(expected[crossOff:crossOff+4096], crossPatch)
	if _, err := cfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: crossOff, Data: crossPatch}}, nil); err != nil {
		t.Fatalf("cross-block patch WriteSegments: %v", err)
	}
	readsBefore = backend.readAts.Load()
	got = readAllViaCache(t, ctx, cfs, attr.Ino, fileSize, blockSize)
	if !bytes.Equal(got, expected) {
		t.Fatalf("2 MiB file content mismatch after cross-block patch")
	}
	if backend.readAts.Load() != readsBefore {
		t.Fatalf("expected 0 backend reads after cross-block patch, got %d", backend.readAts.Load()-readsBefore)
	}

	// Evict ONLY block 3 from L1, then patch 4 KiB in block 3: block 3 misses (1 backend read),
	// while untouched blocks 0,1,2,4,5,6,7 stay 100% cache hit (0 backend reads for them!).
	cfs.data.mu.Lock()
	if elem, ok := cfs.data.blocks[blockKey{ino: attr.Ino, blockIdx: 3}]; ok {
		cfs.data.removeElemLocked(elem)
	}
	cfs.data.mu.Unlock()

	missPatchOff := int64(3*blockSize + 8192)
	missPatch := bytes.Repeat([]byte{0xC3}, 4096)
	copy(expected[missPatchOff:missPatchOff+4096], missPatch)
	if _, err := cfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: missPatchOff, Data: missPatch}}, nil); err != nil {
		t.Fatalf("uncached-block patch WriteSegments: %v", err)
	}
	if cfs.data.hasBlock(attr.Ino, 3) {
		t.Fatalf("partial patch on uncached block 3 must not invent a partial L1 entry")
	}

	readsBefore = backend.readAts.Load()
	got = readAllViaCache(t, ctx, cfs, attr.Ino, fileSize, blockSize)
	if !bytes.Equal(got, expected) {
		t.Fatalf("content mismatch after patching evicted block 3")
	}
	if delta := backend.readAts.Load() - readsBefore; delta != 1 {
		t.Fatalf("expected exactly 1 backend read (evicted block 3 only), got %d", delta)
	}
}

func TestCacheWriteThroughConcurrentSSEInvalidatesConservatively(t *testing.T) {
	ctx := context.Background()
	backend := newFullCountingFS()
	const blockSize = 4096

	cfs := New(backend, Config{
		BlockSize:       blockSize,
		MaxDataBytes:    1024 * 1024,
		ReadaheadBlocks: -1,
	})
	t.Cleanup(func() { _ = cfs.Stop(ctx) })

	attr, f, err := cfs.Create(ctx, inofs.RootIno, "sse-race.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	_ = f.Release(ctx)

	initial := makePatternPayload(4 * blockSize)
	sz := int64(len(initial))
	if _, err := cfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: initial}}, &sz); err != nil {
		t.Fatalf("seed write: %v", err)
	}

	// Simulate an external writer mutating BOTH block 0 (touched) and block 2 (untouched)
	// and emitting EventDataChanged while our WriteSegments is in flight!
	externalBlk0 := bytes.Repeat([]byte{0xF1}, blockSize)
	externalBlk2 := bytes.Repeat([]byte{0xF2}, blockSize)
	var once sync.Once
	backend.onWriteSegments = func(_ context.Context, ino uint64, _ []inofs.WriteSegment, _ *int64) {
		once.Do(func() {
			if _, werr := backend.mem.WriteAt(ctx, ino, 0, externalBlk0); werr != nil {
				t.Errorf("external write blk0: %v", werr)
			}
			if _, werr := backend.mem.WriteAt(ctx, ino, 2*blockSize, externalBlk2); werr != nil {
				t.Errorf("external write blk2: %v", werr)
			}
			backend.mem.EventHub().Publish(inofs.CacheEvent{
				Kind: inofs.EventDataChanged,
				Ino:  ino,
			})
		})
	}

	localBlk0 := bytes.Repeat([]byte{0x11}, blockSize)
	if _, err := cfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: localBlk0}}, nil); err != nil {
		t.Fatalf("local WriteSegments: %v", err)
	}
	backend.onWriteSegments = nil

	// Untouched blocks MUST have been conservatively invalidated (never promoted!).
	for blk := int64(0); blk < 4; blk++ {
		if cfs.data.hasBlock(attr.Ino, blk) {
			t.Fatalf("block %d should have been invalidated after concurrent SSE event", blk)
		}
	}

	// Readback MUST return the external writer's latest bytes on both block 0 and block 2 (zero stale reads!).
	got := readAllViaCache(t, ctx, cfs, attr.Ino, sz, blockSize)
	if !bytes.Equal(got[:blockSize], externalBlk0) {
		t.Fatalf("stale block 0 served after concurrent SSE event")
	}
	if !bytes.Equal(got[2*blockSize:3*blockSize], externalBlk2) {
		t.Fatalf("stale block 2 served after concurrent SSE event")
	}

	// Also verify EventResetAll during WriteSegments invalidates conservatively.
	var resetOnce sync.Once
	externalReset := bytes.Repeat([]byte{0xE9}, blockSize)
	backend.onWriteSegments = func(_ context.Context, ino uint64, _ []inofs.WriteSegment, _ *int64) {
		resetOnce.Do(func() {
			_, _ = backend.mem.WriteAt(ctx, ino, blockSize, externalReset)
			backend.mem.EventHub().Publish(inofs.CacheEvent{Kind: inofs.EventResetAll})
		})
	}
	if _, err := cfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: bytes.Repeat([]byte{0x22}, blockSize)}}, nil); err != nil {
		t.Fatalf("WriteSegments across EventResetAll: %v", err)
	}
	backend.onWriteSegments = nil

	got = readAllViaCache(t, ctx, cfs, attr.Ino, sz, blockSize)
	if !bytes.Equal(got[blockSize:2*blockSize], externalReset) {
		t.Fatalf("stale block 1 served after concurrent EventResetAll")
	}
}

func TestCacheWriteThroughConcurrentLocalWritersAndFallbacks(t *testing.T) {
	ctx := context.Background()
	backend := newFullCountingFS()
	const blockSize = 4096

	cfs := New(backend, Config{
		BlockSize:       blockSize,
		MaxDataBytes:    1024 * 1024,
		ReadaheadBlocks: -1,
	})
	t.Cleanup(func() { _ = cfs.Stop(ctx) })

	attr, f, err := cfs.Create(ctx, inofs.RootIno, "concurrent.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	_ = f.Release(ctx)

	seed := makePatternPayload(4 * blockSize)
	sz := int64(len(seed))
	if _, err := cfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: seed}}, &sz); err != nil {
		t.Fatalf("seed: %v", err)
	}

	// Overlap two local WriteSegments on the SAME inode using a barrier inside backend.
	w1Entered := make(chan struct{})
	w1Release := make(chan struct{})
	var w1Done atomic.Bool
	backend.onWriteSegments = func(_ context.Context, _ uint64, segs []inofs.WriteSegment, _ *int64) {
		if len(segs) == 1 && segs[0].Offset == 0 {
			close(w1Entered)
			<-w1Release
			w1Done.Store(true)
		}
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, _ = cfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: bytes.Repeat([]byte{0x71}, blockSize)}}, nil)
	}()

	<-w1Entered
	// While W1 is paused inside backend, W2 commits to block 1.
	if _, err := cfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: blockSize, Data: bytes.Repeat([]byte{0x72}, blockSize)}}, nil); err != nil {
		t.Fatalf("W2: %v", err)
	}
	close(w1Release)
	wg.Wait()
	backend.onWriteSegments = nil

	// Final cached read MUST match backend exactly (zero stale reads).
	wantBackend := make([]byte, sz)
	if _, err := backend.mem.ReadAt(ctx, attr.Ino, 0, wantBackend); err != nil {
		t.Fatalf("backend read: %v", err)
	}
	got := readAllViaCache(t, ctx, cfs, attr.Ino, sz, blockSize)
	if !bytes.Equal(got, wantBackend) {
		t.Fatalf("concurrent local writers produced stale cached bytes")
	}

	// Backend returning Revision == 0 must fall back safely to full inode invalidation.
	backend.zeroRevision = true
	if _, err := cfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: bytes.Repeat([]byte{0x88}, blockSize)}}, nil); err != nil {
		t.Fatalf("zero-rev WriteSegments: %v", err)
	}
	backend.zeroRevision = false
	for blk := int64(0); blk < 4; blk++ {
		if cfs.data.hasBlock(attr.Ino, blk) {
			t.Fatalf("expected block %d invalidated when backend returns Revision=0", blk)
		}
	}

	// Non-BatchWriter inner WriteAt invalidates touched range + preceding partial block cleanly.
	plainBackend := newCountingFS()
	plainCFS := New(plainBackend, Config{
		BlockSize:       blockSize,
		MaxDataBytes:    1024 * 1024,
		ReadaheadBlocks: -1,
	})
	t.Cleanup(func() { _ = plainCFS.Stop(ctx) })

	pa, pf, err := plainBackend.mem.Create(ctx, inofs.RootIno, "plain.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create plain: %v", err)
	}
	_ = pf.Release(ctx)
	if _, err := plainBackend.mem.WriteAt(ctx, pa.Ino, 0, bytes.Repeat([]byte{'A'}, 1000)); err != nil {
		t.Fatalf("seed plain: %v", err)
	}
	// Warm partial block 0 (1000 bytes).
	buf := make([]byte, blockSize)
	if n, err := plainCFS.ReadAt(ctx, pa.Ino, 0, buf); err != nil || n != 1000 {
		t.Fatalf("warm plain: n=%d err=%v", n, err)
	}
	// Sparse WriteAt at block 2 (offset 8192) extends file past partial block 0.
	if _, err := plainCFS.WriteAt(ctx, pa.Ino, 2*blockSize, bytes.Repeat([]byte{'Z'}, blockSize)); err != nil {
		t.Fatalf("plain WriteAt: %v", err)
	}
	gotPlain := readAllViaCache(t, ctx, plainCFS, pa.Ino, 3*blockSize, blockSize)
	if len(gotPlain) != 3*blockSize {
		t.Fatalf("plain sparse read length = %d, want %d", len(gotPlain), 3*blockSize)
	}
	if !bytes.Equal(gotPlain[:1000], bytes.Repeat([]byte{'A'}, 1000)) ||
		!bytes.Equal(gotPlain[1000:2*blockSize], make([]byte, 2*blockSize-1000)) ||
		!bytes.Equal(gotPlain[2*blockSize:], bytes.Repeat([]byte{'Z'}, blockSize)) {
		t.Fatalf("plain WriteAt sparse content mismatch")
	}
}

func TestCacheWriteThroughMaxFileSize(t *testing.T) {
	ctx := context.Background()
	backend := newFullCountingFS()
	const blockSize = 4096

	cfs := New(backend, Config{
		BlockSize:       blockSize,
		MaxDataBytes:    1024 * 1024,
		MaxFileSize:     2 * blockSize,
		ReadaheadBlocks: -1,
	})
	t.Cleanup(func() { _ = cfs.Stop(ctx) })

	attr, f, err := cfs.Create(ctx, inofs.RootIno, "grow.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	_ = f.Release(ctx)

	small := makePatternPayload(blockSize)
	s1 := int64(len(small))
	if _, err := cfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: small}}, &s1); err != nil {
		t.Fatalf("small write: %v", err)
	}
	if !cfs.data.hasBlock(attr.Ino, 0) {
		t.Fatalf("expected block 0 cached while size <= MaxFileSize")
	}

	// Growing past MaxFileSize must evict existing L1 blocks and skip admitting new ones.
	big := makePatternPayload(3 * blockSize)
	s2 := int64(len(big))
	if _, err := cfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: big}}, &s2); err != nil {
		t.Fatalf("big write: %v", err)
	}
	for blk := int64(0); blk < 3; blk++ {
		if cfs.data.hasBlock(attr.Ino, blk) {
			t.Fatalf("expected block %d evicted/skipped when size > MaxFileSize", blk)
		}
	}
}

func TestCacheTruncateShrinkGrowAndSparseWritePreservation(t *testing.T) {
	ctx := context.Background()
	backend := newFullCountingFS()
	budget := membudget.New(32*1024*1024, membudget.ModeEnforce, nil)
	const blockSize = 256 * 1024

	cfs := New(backend, Config{
		BlockSize:       blockSize,
		MaxDataBytes:    16 * 1024 * 1024,
		Budget:          budget,
		ReadaheadBlocks: -1,
	})
	t.Cleanup(func() { _ = cfs.Stop(ctx) })

	attr, f, err := cfs.Create(ctx, inofs.RootIno, "trunc.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	_ = f.Release(ctx)

	orig := makePatternPayload(2 * 1024 * 1024) // 8 blocks
	origSize := int64(len(orig))
	if _, err := cfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: orig}}, &origSize); err != nil {
		t.Fatalf("seed write: %v", err)
	}

	// 1. Truncate shrink: 2 MiB -> 300 KiB (block 0 full preserved, block 1 trimmed to 44 KiB, blocks 2..7 evicted).
	shrinkSize := int64(300 * 1024)
	if _, err := cfs.SetAttr(ctx, attr.Ino, inofs.SetAttrRequest{Size: &shrinkSize}); err != nil {
		t.Fatalf("truncate shrink: %v", err)
	}
	for blk := int64(2); blk < 8; blk++ {
		if cfs.data.hasBlock(attr.Ino, blk) {
			t.Fatalf("truncated tail block %d still present in L1", blk)
		}
	}
	if used := budget.UsedBy(membudget.ClassReadCache); used != shrinkSize {
		t.Fatalf("budget after shrink = %d, want %d", used, shrinkSize)
	}
	readsBefore := backend.readAts.Load()
	got := readAllViaCache(t, ctx, cfs, attr.Ino, shrinkSize, blockSize)
	if !bytes.Equal(got, orig[:shrinkSize]) {
		t.Fatalf("post-shrink content mismatch")
	}
	if backend.readAts.Load() != readsBefore {
		t.Fatalf("expected 0 backend reads after truncate shrink, got %d", backend.readAts.Load()-readsBefore)
	}

	// 2. Truncate grow (sparse): 300 KiB -> 1 MiB.
	// Block 0 preserved, block 1 zero-extended from 44 KiB to 256 KiB (both 0 backend reads!).
	growSize := int64(1024 * 1024)
	if _, err := cfs.SetAttr(ctx, attr.Ino, inofs.SetAttrRequest{Size: &growSize}); err != nil {
		t.Fatalf("truncate grow: %v", err)
	}
	readsBefore = backend.readAts.Load()
	firstHalf := make([]byte, 2*blockSize)
	n, err := cfs.ReadAt(ctx, attr.Ino, 0, firstHalf)
	if err != nil || n != len(firstHalf) {
		t.Fatalf("read first 512 KiB after grow: n=%d err=%v", n, err)
	}
	if !bytes.Equal(firstHalf[:shrinkSize], orig[:shrinkSize]) ||
		!bytes.Equal(firstHalf[shrinkSize:], make([]byte, len(firstHalf)-int(shrinkSize))) {
		t.Fatalf("zero-extended block 1 mismatch after truncate grow")
	}
	if backend.readAts.Load() != readsBefore {
		t.Fatalf("expected 0 backend reads on blocks 0..1 after truncate grow, got %d", backend.readAts.Load()-readsBefore)
	}
	// Blocks 2..3 read zeros from backend.
	secondHalf := make([]byte, 2*blockSize)
	n, err = cfs.ReadAt(ctx, attr.Ino, 2*blockSize, secondHalf)
	if err != nil || n != len(secondHalf) || !bytes.Equal(secondHalf, make([]byte, len(secondHalf))) {
		t.Fatalf("sparse grown tail mismatch: n=%d err=%v", n, err)
	}

	// 3. Truncate to 0 clears all cached blocks and budget.
	var zero int64
	if _, err := cfs.SetAttr(ctx, attr.Ino, inofs.SetAttrRequest{Size: &zero}); err != nil {
		t.Fatalf("truncate to zero: %v", err)
	}
	if used := budget.UsedBy(membudget.ClassReadCache); used != 0 {
		t.Fatalf("expected 0 read cache budget after truncate to 0, got %d", used)
	}

	// 4. Sparse WriteSegments past partial block 0 zero-extends block 0 and caches block 2!
	part := bytes.Repeat([]byte{'P'}, 1000)
	partSz := int64(len(part))
	if _, err := cfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: part}}, &partSz); err != nil {
		t.Fatalf("write partial blk0: %v", err)
	}
	blk2Data := bytes.Repeat([]byte{'Q'}, blockSize)
	if _, err := cfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 2 * blockSize, Data: blk2Data}}, nil); err != nil {
		t.Fatalf("sparse write blk2: %v", err)
	}
	readsBefore = backend.readAts.Load()
	b0 := make([]byte, blockSize)
	if n, err := cfs.ReadAt(ctx, attr.Ino, 0, b0); err != nil || n != blockSize {
		t.Fatalf("read zero-extended blk0: n=%d err=%v", n, err)
	}
	if !bytes.Equal(b0[:1000], part) || !bytes.Equal(b0[1000:], make([]byte, blockSize-1000)) {
		t.Fatalf("blk0 sparse zero-extension mismatch")
	}
	b2 := make([]byte, blockSize)
	if n, err := cfs.ReadAt(ctx, attr.Ino, 2*blockSize, b2); err != nil || n != blockSize || !bytes.Equal(b2, blk2Data) {
		t.Fatalf("read written blk2: n=%d err=%v", n, err)
	}
	if backend.readAts.Load() != readsBefore {
		t.Fatalf("expected 0 backend reads for zero-extended blk0 and written blk2, got %d", backend.readAts.Load()-readsBefore)
	}
}

func TestCacheWriteThroughCASRevisionJumpInvalidatesStaleData(t *testing.T) {
	ctx := context.Background()
	backend := newFullCountingFS()
	diskDir := t.TempDir()
	const blockSize = 4096

	cfs := New(backend, Config{
		BlockSize:          blockSize,
		MaxDataBytes:       1024 * 1024,
		DiskCacheDir:       diskDir,
		DiskCacheMaxBytes:  4 * 1024 * 1024,
		DiskCacheFreeRatio: -1,
		ReadaheadBlocks:    -1,
	})
	t.Cleanup(func() { _ = cfs.Stop(ctx) })

	// 1. Client A caches "abcd" at rev 1 (no SSE delivery for foreign mutations below).
	attr, f, err := backend.mem.Create(ctx, inofs.RootIno, "cas.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := f.WriteAt(ctx, 0, []byte("abcd")); err != nil {
		t.Fatalf("seed write: %v", err)
	}
	_ = f.Release(ctx)

	a1, err := cfs.GetAttr(ctx, attr.Ino)
	if err != nil {
		t.Fatalf("getattr rev1: %v", err)
	}
	buf := make([]byte, 16)
	if n, err := cfs.ReadAt(ctx, attr.Ino, 0, buf); err != nil || string(buf[:n]) != "abcd" {
		t.Fatalf("warm read: %q err=%v", buf[:n], err)
	}

	// Client B mutates byte 3 ("abcd" -> "abcZ", advancing rev1 -> rev1+1) directly in backend without SSE!
	if _, err := backend.mem.WriteAt(ctx, attr.Ino, 3, []byte("Z")); err != nil {
		t.Fatalf("client B write: %v", err)
	}

	// Client A writes "X" at offset 0 via WriteSegments; CAS commits on top of Client B's rev -> rev1+2 ("XbcZ").
	a3, err := cfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: []byte("X")}}, nil)
	if err != nil {
		t.Fatalf("client A WriteSegments: %v", err)
	}
	if a3.Revision != a1.Revision+2 {
		t.Fatalf("expected revision jump %d -> %d, got %d", a1.Revision, a1.Revision+2, a3.Revision)
	}

	// FS MUST NOT patch "X" onto stale rev1 "abcd" ("Xbcd"); it must read "XbcZ"!
	n, err := cfs.ReadAt(ctx, attr.Ino, 0, buf)
	if err != nil || string(buf[:n]) != "XbcZ" {
		t.Fatalf("post-CAS-jump ReadAt = %q (err=%v), want XbcZ", string(buf[:n]), err)
	}

	// 2. Normal contiguous rev -> rev+1 partial WriteSegments MUST still hit L1 with 0 backend reads!
	readsBefore := backend.readAts.Load()
	a4, err := cfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 1, Data: []byte("Y")}}, nil)
	if err != nil {
		t.Fatalf("contiguous WriteSegments: %v", err)
	}
	if a4.Revision != a3.Revision+1 {
		t.Fatalf("expected contiguous rev %d -> %d, got %d", a3.Revision, a3.Revision+1, a4.Revision)
	}
	n, err = cfs.ReadAt(ctx, attr.Ino, 0, buf)
	if err != nil || string(buf[:n]) != "XYcZ" {
		t.Fatalf("contiguous ReadAt = %q (err=%v), want XYcZ", string(buf[:n]), err)
	}
	if backend.readAts.Load() != readsBefore {
		t.Fatalf("expected 0 backend reads after contiguous rev+1 WriteSegments, got %d", backend.readAts.Load()-readsBefore)
	}

	// 3. Multi-block CAS jump: Client B mutates untouched block 1 while Client A patches block 0.
	multiAttr, mf, err := cfs.Create(ctx, inofs.RootIno, "multi-cas.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create multi: %v", err)
	}
	_ = mf.Release(ctx)
	seed := append(bytes.Repeat([]byte{'A'}, blockSize), bytes.Repeat([]byte{'B'}, blockSize)...)
	seedSz := int64(len(seed))
	if _, err := cfs.WriteSegments(ctx, multiAttr.Ino, []inofs.WriteSegment{{Offset: 0, Data: seed}}, &seedSz); err != nil {
		t.Fatalf("seed multi: %v", err)
	}
	// Client B overwrites block 1 directly without SSE.
	foreignBlk1 := bytes.Repeat([]byte{'F'}, blockSize)
	if _, err := backend.mem.WriteAt(ctx, multiAttr.Ino, blockSize, foreignBlk1); err != nil {
		t.Fatalf("client B block 1: %v", err)
	}
	// Client A patches 1 byte in block 0 (rev jumps by +2).
	if _, err := cfs.WriteSegments(ctx, multiAttr.Ino, []inofs.WriteSegment{{Offset: 0, Data: []byte{'X'}}}, nil); err != nil {
		t.Fatalf("client A block 0 patch: %v", err)
	}
	gotMulti := readAllViaCache(t, ctx, cfs, multiAttr.Ino, seedSz, blockSize)
	wantMulti := append(bytes.Repeat([]byte{'A'}, blockSize), foreignBlk1...)
	wantMulti[0] = 'X'
	if !bytes.Equal(gotMulti, wantMulti) {
		t.Fatalf("multi-block CAS jump served stale block data")
	}

	// 4. SetAttr(Size) CAS jump: Client B mutates content before Client A shrinks size.
	truncAttr, tf, err := cfs.Create(ctx, inofs.RootIno, "trunc-cas.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create trunc-cas: %v", err)
	}
	_ = tf.Release(ctx)
	sz4 := int64(4)
	if _, err := cfs.WriteSegments(ctx, truncAttr.Ino, []inofs.WriteSegment{{Offset: 0, Data: []byte("abcd")}}, &sz4); err != nil {
		t.Fatalf("seed trunc-cas: %v", err)
	}
	if _, err := backend.mem.WriteAt(ctx, truncAttr.Ino, 0, []byte("ZZZZ")); err != nil {
		t.Fatalf("client B overwrite: %v", err)
	}
	sz2 := int64(2)
	if _, err := cfs.SetAttr(ctx, truncAttr.Ino, inofs.SetAttrRequest{Size: &sz2}); err != nil {
		t.Fatalf("client A SetAttr shrink: %v", err)
	}
	n, err = cfs.ReadAt(ctx, truncAttr.Ino, 0, buf)
	if err != nil || string(buf[:n]) != "ZZ" {
		t.Fatalf("post-SetAttr CAS jump ReadAt = %q (err=%v), want ZZ", string(buf[:n]), err)
	}

	// 5. Empty WriteSegments(nil, nil) observing a foreign rev+1 same-size write must invalidate stale L1.
	emptyAttr, ef, err := cfs.Create(ctx, inofs.RootIno, "empty-seg.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create empty-seg: %v", err)
	}
	_ = ef.Release(ctx)
	if _, err := cfs.WriteSegments(ctx, emptyAttr.Ino, []inofs.WriteSegment{{Offset: 0, Data: []byte("abcd")}}, &sz4); err != nil {
		t.Fatalf("seed empty-seg: %v", err)
	}
	if _, err := backend.mem.WriteAt(ctx, emptyAttr.Ino, 0, []byte("QQQQ")); err != nil {
		t.Fatalf("client B same-size write: %v", err)
	}
	if _, err := cfs.WriteSegments(ctx, emptyAttr.Ino, nil, nil); err != nil {
		t.Fatalf("empty WriteSegments: %v", err)
	}
	n, err = cfs.ReadAt(ctx, emptyAttr.Ino, 0, buf)
	if err != nil || string(buf[:n]) != "QQQQ" {
		t.Fatalf("post-empty-WriteSegments ReadAt = %q (err=%v), want QQQQ", string(buf[:n]), err)
	}
}

/* Refcounted Buffer Pool & Concurrency Stress Tests */

func TestBufPoolClassesRefcountingAndZeroing(t *testing.T) {
	pool := newBlockBufPool()

	cases := []struct {
		size      int
		wantClass int
	}{
		{0, -1},
		{1, 0},
		{4096, 0},
		{4097, 1},
		{16384, 1},
		{65536, 2},
		{262144, 3},
		{1048576, 4},
		{4194304, 5},
		{4194305, -1},
	}
	for _, tc := range cases {
		if got := classForSize(tc.size); got != tc.wantClass {
			t.Fatalf("classForSize(%d) = %d, want %d", tc.size, got, tc.wantClass)
		}
	}

	b1 := pool.get(4096)
	if b1.Len() != 4096 || b1.classIdx != 0 {
		t.Fatalf("unexpected buf: len=%d class=%d", b1.Len(), b1.classIdx)
	}
	for i := range b1.data {
		b1.data[i] = 0xAB
	}

	// Retain keeps backing alive even after first Release.
	b1.Retain()
	b1.Release()
	if b1.backing == nil || b1.Bytes()[0] != 0xAB {
		t.Fatalf("buffer prematurely released while second ref held")
	}
	b1.Release()
	if b1.backing != nil {
		t.Fatalf("expected backing cleared after last Release")
	}

	// getZeroed must always zero any reused pooled slice.
	b2 := pool.getZeroed(4096)
	for i, v := range b2.Bytes() {
		if v != 0 {
			t.Fatalf("getZeroed byte[%d] = %x, want 0", i, v)
		}
	}
	b2.Release()

	// Oversized (> 4 MiB) allocation works cleanly without pooling.
	big := pool.get(4*1024*1024 + 1024)
	if big.classIdx != -1 || big.Len() != 4*1024*1024+1024 {
		t.Fatalf("oversized buf: len=%d class=%d", big.Len(), big.classIdx)
	}
	big.Release()
}

func TestCacheBufPoolConcurrentReadEvictWriteStress(t *testing.T) {
	ctx := context.Background()
	backend := newFullCountingFS()
	const (
		blockSize = 4096
		numBlocks = 16
		fileSize  = numBlocks * blockSize
	)
	// Tight L1 + tight budget forces constant eviction & pool reuse under concurrency.
	budget := membudget.New(32*1024, membudget.ModeEnforce, nil)
	cfs := New(backend, Config{
		BlockSize:               blockSize,
		MaxDataBytes:            24 * 1024,
		Budget:                  budget,
		ParallelReadConcurrency: 4,
		ReadaheadBlocks:         2,
	})

	attr, f, err := cfs.Create(ctx, inofs.RootIno, "stress.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	_ = f.Release(ctx)

	seed := make([]byte, fileSize)
	for blk := range numBlocks {
		fill := byte(blk + 1)
		copy(seed[blk*blockSize:(blk+1)*blockSize], bytes.Repeat([]byte{fill}, blockSize))
	}
	sz := int64(fileSize)
	if _, err := cfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: seed}}, &sz); err != nil {
		t.Fatalf("seed write: %v", err)
	}

	stopCh := make(chan struct{})
	errCh := make(chan error, 32)
	var wg sync.WaitGroup

	// Readers constantly reading single- and multi-block slices.
	for r := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			buf := make([]byte, 3*blockSize)
			for i := 0; ; i++ {
				select {
				case <-stopCh:
					return
				default:
				}
				blk := int64((id + i) % (numBlocks - 2))
				n, rerr := cfs.ReadAt(ctx, attr.Ino, blk*blockSize, buf)
				if rerr != nil {
					errCh <- rerr
					return
				}
				// Every single block in our workload is written uniformly with one byte value!
				// If a pooled buffer were ever reused while a reader held it, we'd see torn bytes or -race!
				for b := 0; b*blockSize < n; b++ {
					end := min((b+1)*blockSize, n)
					chunk := buf[b*blockSize : end]
					first := chunk[0]
					for _, v := range chunk {
						if v != first {
							errCh <- fmt.Errorf("torn/corrupted block bytes detected at blk=%d", blk+int64(b))
							return
						}
					}
				}
			}
		}(r)
	}

	// Writers performing full-block updates + partial uniform block updates.
	for w := range 3 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stopCh:
					return
				default:
				}
				blk := int64((id*5 + i) % numBlocks)
				val := byte((i+id)%200 + 1)
				data := bytes.Repeat([]byte{val}, blockSize)
				if _, werr := cfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: blk * blockSize, Data: data}}, nil); werr != nil {
					errCh <- werr
					return
				}
			}
		}(w)
	}

	// Evictor / budget pressure / ResetAll stressor.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stopCh:
				return
			default:
			}
			if i%5 == 0 {
				backend.mem.EventHub().Publish(inofs.CacheEvent{Kind: inofs.EventResetAll})
			} else {
				if err := budget.Acquire(membudget.ClassWriteBuffer, 24*1024); err == nil {
					budget.Release(membudget.ClassWriteBuffer, 24*1024)
				}
			}
			time.Sleep(2 * time.Millisecond)
		}
	}()

	time.Sleep(250 * time.Millisecond)
	close(stopCh)
	wg.Wait()
	close(errCh)
	for e := range errCh {
		t.Fatalf("stress error: %v", e)
	}

	if err := cfs.Stop(ctx); err != nil {
		t.Fatalf("stop: %v", err)
	}
	if used := budget.UsedBy(membudget.ClassReadCache); used != 0 {
		t.Fatalf("leaked read cache budget after stress Stop: %d", used)
	}
}

/* Optional Interface Forwarding Tests (DirStreamFS, LseekFS, CopyRangeFS) */

func TestCacheReadDirPageHitStreamingMissAndFallback(t *testing.T) {
	ctx := context.Background()

	// Part 1: DirStreamFS backend with opaque cursors.
	backend := newFullCountingFS()
	backend.opaqueCursors = true
	for i := range 5 {
		name := fmt.Sprintf("f-%02d.txt", i)
		_, f, err := backend.mem.Create(ctx, inofs.RootIno, name, 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("create %s: %v", name, err)
		}
		_, _ = f.WriteAt(ctx, 0, []byte(name))
		_ = f.Release(ctx)
	}

	cfs := New(backend, Config{
		EntryTTL:        5 * time.Second,
		AttrTTL:         5 * time.Second,
		ReadaheadBlocks: -1,
	})
	t.Cleanup(func() { _ = cfs.Stop(ctx) })

	// Cold streaming miss (limit=2) delegates directly to backend ReadDirPage, never ReadDir!
	var streamed []inofs.DirEntry
	cursor := ""
	for {
		page, err := cfs.ReadDirPage(ctx, inofs.RootIno, cursor, 2)
		if err != nil {
			t.Fatalf("streaming ReadDirPage(%q): %v", cursor, err)
		}
		streamed = append(streamed, page.Entries...)
		if page.NextCursor == "" {
			break
		}
		cursor = page.NextCursor
	}
	if len(streamed) != 5 {
		t.Fatalf("streamed count = %d, want 5", len(streamed))
	}
	if backend.readDirs.Load() != 0 || backend.readDirPages.Load() != 3 {
		t.Fatalf("expected 0 ReadDir and 3 ReadDirPage RPCs, got readDirs=%d readDirPages=%d",
			backend.readDirs.Load(), backend.readDirPages.Load())
	}
	// Streaming pages warmed child Attrs!
	getAttrsBefore := backend.getAttrs.Load()
	for _, entry := range streamed {
		if _, err := cfs.GetAttr(ctx, entry.Ino); err != nil {
			t.Fatalf("GetAttr(%d): %v", entry.Ino, err)
		}
	}
	if backend.getAttrs.Load() != getAttrsBefore {
		t.Fatalf("expected 0 backend GetAttr calls for children warmed by ReadDirPage, got %d",
			backend.getAttrs.Load()-getAttrsBefore)
	}

	// Single-page ReadDirPage (cursor=="" && NextCursor=="") caches complete directory!
	pageAll, err := cfs.ReadDirPage(ctx, inofs.RootIno, "", 100)
	if err != nil || len(pageAll.Entries) != 5 || pageAll.NextCursor != "" {
		t.Fatalf("single-page ReadDirPage: len=%d next=%q err=%v", len(pageAll.Entries), pageAll.NextCursor, err)
	}
	pagesBefore := backend.readDirPages.Load()
	dirsBefore := backend.readDirs.Load()

	// Now paginated ReadDirPage hits cached complete directory with 0 backend RPCs!
	var cachedNames []string
	cursor = ""
	for {
		page, err := cfs.ReadDirPage(ctx, inofs.RootIno, cursor, 2)
		if err != nil {
			t.Fatalf("cached ReadDirPage(%q): %v", cursor, err)
		}
		for _, e := range page.Entries {
			cachedNames = append(cachedNames, e.Name)
		}
		if page.NextCursor == "" {
			break
		}
		cursor = page.NextCursor
	}
	if len(cachedNames) != 5 {
		t.Fatalf("cached paginated names = %v, want 5", cachedNames)
	}
	if backend.readDirPages.Load() != pagesBefore || backend.readDirs.Load() != dirsBefore {
		t.Fatalf("expected 0 backend RPCs on cached ReadDirPage, got readDirPages=%d readDirs=%d",
			backend.readDirPages.Load()-pagesBefore, backend.readDirs.Load()-dirsBefore)
	}

	// Cache-cursor TTL expiry mid-iteration falls back cleanly via ReadDir instead of sending synthetic cursor!
	p1, err := cfs.ReadDirPage(ctx, inofs.RootIno, "", 2)
	if err != nil || p1.NextCursor == "" {
		t.Fatalf("cached page 1: next=%q err=%v", p1.NextCursor, err)
	}
	cfs.meta.invalidateDirListingOnly(inofs.RootIno)
	p2, err := cfs.ReadDirPage(ctx, inofs.RootIno, p1.NextCursor, 2)
	if err != nil || len(p2.Entries) != 2 || p2.Entries[0].Name != "f-02.txt" {
		t.Fatalf("post-expiry cache cursor page 2: entries=%+v err=%v", p2.Entries, err)
	}

	// Part 2: Non-DirStreamFS backend falls back to ReadDir and paginates in memory.
	plainBackend := newCountingFS()
	for i := range 3 {
		_, f, err := plainBackend.mem.Create(ctx, inofs.RootIno, fmt.Sprintf("p-%d", i), 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("create plain %d: %v", i, err)
		}
		_ = f.Release(ctx)
	}
	plainCFS := New(plainBackend, Config{ReadaheadBlocks: -1})
	t.Cleanup(func() { _ = plainCFS.Stop(ctx) })

	var plainGot []string
	cursor = ""
	for {
		page, err := plainCFS.ReadDirPage(ctx, inofs.RootIno, cursor, 2)
		if err != nil {
			t.Fatalf("fallback ReadDirPage(%q): %v", cursor, err)
		}
		for _, e := range page.Entries {
			plainGot = append(plainGot, e.Name)
		}
		if page.NextCursor == "" {
			break
		}
		cursor = page.NextCursor
	}
	if len(plainGot) != 3 || plainBackend.readDirs.Load() != 1 {
		t.Fatalf("fallback ReadDirPage: names=%v readDirs=%d", plainGot, plainBackend.readDirs.Load())
	}
}

func TestCacheLseekAndCopyFileRange(t *testing.T) {
	ctx := context.Background()
	backend := newFullCountingFS()
	cfs := New(backend, Config{
		BlockSize:       4096,
		MaxDataBytes:    1024 * 1024,
		ReadaheadBlocks: -1,
	})
	t.Cleanup(func() { _ = cfs.Stop(ctx) })

	srcAttr, sf, err := cfs.Create(ctx, inofs.RootIno, "src.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create src: %v", err)
	}
	_ = sf.Release(ctx)
	dstAttr, df, err := cfs.Create(ctx, inofs.RootIno, "dst.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create dst: %v", err)
	}
	_ = df.Release(ctx)

	srcPayload := makePatternPayload(8192)
	srcSz := int64(len(srcPayload))
	if _, err := cfs.WriteSegments(ctx, srcAttr.Ino, []inofs.WriteSegment{{Offset: 0, Data: srcPayload}}, &srcSz); err != nil {
		t.Fatalf("write src: %v", err)
	}
	dstInitial := bytes.Repeat([]byte{'D'}, 8192)
	dstSz := int64(len(dstInitial))
	if _, err := cfs.WriteSegments(ctx, dstAttr.Ino, []inofs.WriteSegment{{Offset: 0, Data: dstInitial}}, &dstSz); err != nil {
		t.Fatalf("write dst: %v", err)
	}

	// Lseek delegates to LseekFS backend.
	off, err := cfs.Lseek(ctx, srcAttr.Ino, 1234, inofs.SeekData)
	if err != nil || off != 1234 {
		t.Fatalf("Lseek SEEK_DATA: off=%d err=%v", off, err)
	}
	off, err = cfs.Lseek(ctx, srcAttr.Ino, 1234, inofs.SeekHole)
	if err != nil || off != srcSz {
		t.Fatalf("Lseek SEEK_HOLE: off=%d err=%v", off, err)
	}
	if _, err := cfs.Lseek(ctx, srcAttr.Ino, srcSz, inofs.SeekData); !errors.Is(err, inofs.ErrNXIO) {
		t.Fatalf("Lseek at EOF: err=%v, want ErrNXIO", err)
	}
	if _, err := cfs.Lseek(ctx, srcAttr.Ino, -1, inofs.SeekData); !errors.Is(err, inofs.ErrInvalid) {
		t.Fatalf("Lseek negative offset: err=%v, want ErrInvalid", err)
	}
	if backend.lseeks.Load() != 3 {
		t.Fatalf("expected 3 backend Lseek calls, got %d", backend.lseeks.Load())
	}

	// CopyFileRange delegates to CopyRangeFS, invalidates dstIno cache, and keeps srcIno hot!
	copied, err := cfs.CopyFileRange(ctx, srcAttr.Ino, 1024, dstAttr.Ino, 2048, 4096)
	if err != nil || copied != 4096 {
		t.Fatalf("CopyFileRange: copied=%d err=%v", copied, err)
	}
	if backend.copyRanges.Load() != 1 {
		t.Fatalf("expected 1 backend CopyFileRange call, got %d", backend.copyRanges.Load())
	}

	// srcIno must still be cached (0 backend reads).
	readsBefore := backend.readAts.Load()
	gotSrc := readAllViaCache(t, ctx, cfs, srcAttr.Ino, srcSz, 4096)
	if !bytes.Equal(gotSrc, srcPayload) || backend.readAts.Load() != readsBefore {
		t.Fatalf("srcIno should remain cached after CopyFileRange: extraReads=%d", backend.readAts.Load()-readsBefore)
	}

	// dstIno MUST reflect copied bytes (zero stale data!).
	wantDst := append([]byte(nil), dstInitial...)
	copy(wantDst[2048:2048+4096], srcPayload[1024:1024+4096])
	gotDst := readAllViaCache(t, ctx, cfs, dstAttr.Ino, dstSz, 4096)
	if !bytes.Equal(gotDst, wantDst) {
		t.Fatalf("dstIno content mismatch after CopyFileRange")
	}

	// Also verify fallback on non-LseekFS / non-CopyRangeFS inner (countingFS).
	plainBackend := newCountingFS()
	plainCFS := New(plainBackend, Config{BlockSize: 4096, ReadaheadBlocks: -1})
	t.Cleanup(func() { _ = plainCFS.Stop(ctx) })
	pSrc, pf1, err := plainCFS.Create(ctx, inofs.RootIno, "psrc", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create psrc: %v", err)
	}
	_, _ = pf1.WriteAt(ctx, 0, []byte("hello-world"))
	_ = pf1.Release(ctx)
	pDst, pf2, err := plainCFS.Create(ctx, inofs.RootIno, "pdst", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create pdst: %v", err)
	}
	_, _ = pf2.WriteAt(ctx, 0, []byte("00000000000"))
	_ = pf2.Release(ctx)
	// Warm pdst cache before fallback CopyFileRange.
	tmp := make([]byte, 16)
	if _, err := plainCFS.ReadAt(ctx, pDst.Ino, 0, tmp); err != nil {
		t.Fatalf("warm pdst: %v", err)
	}
	if off, err := plainCFS.Lseek(ctx, pSrc.Ino, 0, inofs.SeekHole); err != nil || off != 11 {
		t.Fatalf("fallback Lseek: off=%d err=%v", off, err)
	}
	if n, err := plainCFS.CopyFileRange(ctx, pSrc.Ino, 6, pDst.Ino, 0, 5); err != nil || n != 5 {
		t.Fatalf("fallback CopyFileRange: n=%d err=%v", n, err)
	}
	n, err := plainCFS.ReadAt(ctx, pDst.Ino, 0, tmp)
	if err != nil || string(tmp[:n]) != "world000000" {
		t.Fatalf("fallback CopyFileRange dst read = %q err=%v, want world000000", string(tmp[:n]), err)
	}
}

type strictReplayBackend struct {
	inofs.BaseFS

	mu        sync.Mutex
	ino       uint64
	nodeID    string
	remoteRev int64
	remoteBuf []byte
	replayRev int64
	getAttrs  atomic.Int64
	readAts   atomic.Int64
}

func (b *strictReplayBackend) ResolveNodeID(ino uint64) (string, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if ino == b.ino {
		return b.nodeID, true
	}
	return "", false
}

func (b *strictReplayBackend) InternNodeID(context.Context, string) (uint64, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.ino, nil
}

func (b *strictReplayBackend) GetAttr(ctx context.Context, ino uint64) (inofs.Attr, error) {
	b.mu.Lock()
	if ino == b.ino {
		rev := b.remoteRev
		sz := int64(len(b.remoteBuf))
		b.mu.Unlock()
		b.getAttrs.Add(1)
		return inofs.Attr{
			Ino:      ino,
			Kind:     inofs.KindRegular,
			Size:     sz,
			Mode:     0o644,
			Nlink:    1,
			Revision: rev,
		}, nil
	}
	b.mu.Unlock()
	return b.BaseFS.GetAttr(ctx, ino)
}

func (b *strictReplayBackend) ReadAt(ctx context.Context, ino uint64, off int64, dst []byte) (int, error) {
	b.mu.Lock()
	if ino == b.ino {
		data := append([]byte(nil), b.remoteBuf...)
		b.mu.Unlock()
		b.readAts.Add(1)
		if off >= int64(len(data)) {
			return 0, nil
		}
		return copy(dst, data[off:]), nil
	}
	b.mu.Unlock()
	return b.BaseFS.ReadAt(ctx, ino, off, dst)
}

func (b *strictReplayBackend) WriteSegments(
	ctx context.Context,
	ino uint64,
	segments []inofs.WriteSegment,
	expectedSize *int64,
) (inofs.Attr, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if ino != b.ino {
		return inofs.Attr{}, inofs.ErrNotFound
	}
	sz := int64(len(b.remoteBuf))
	if expectedSize != nil {
		sz = *expectedSize
	}
	// Simulate idempotent replay of historical revision while remote is already at remoteRev.
	return inofs.Attr{
		Ino:      ino,
		Kind:     inofs.KindRegular,
		Size:     sz,
		Mode:     0o644,
		Nlink:    1,
		Revision: b.replayRev,
	}, nil
}

func (b *strictReplayBackend) WriteAt(ctx context.Context, ino uint64, off int64, data []byte) (int, error) {
	return len(data), nil
}

func TestCacheStrictCASWriteInvalidatesInsteadOfPolluting(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	attr, f, err := mem.Create(ctx, inofs.RootIno, "strict.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	_ = f.Release(ctx)

	backend := &strictReplayBackend{
		BaseFS:    inofs.BaseFS{Inner: mem},
		ino:       attr.Ino,
		nodeID:    "node-strict-1",
		remoteRev: 1,
		remoteBuf: []byte("initial-v1"),
		replayRev: 3,
	}

	cfs := New(backend, Config{
		BlockSize:          4096,
		MaxDataBytes:       1 << 20,
		DiskCacheDir:       t.TempDir(),
		DiskCacheMaxBytes:  1 << 20,
		DiskCacheFreeRatio: -1,
		ReadaheadBlocks:    -1,
		AttrTTL:            time.Minute,
		EntryTTL:           time.Minute,
	})
	t.Cleanup(func() { _ = cfs.Stop(ctx) })

	// Warm L1, L2, and attr cache at rev 1.
	buf := make([]byte, 32)
	n, err := cfs.ReadAt(ctx, attr.Ino, 0, buf)
	if err != nil || string(buf[:n]) != "initial-v1" {
		t.Fatalf("initial ReadAt = (%q, %v)", string(buf[:n]), err)
	}
	if gotAttr, err := cfs.GetAttr(ctx, attr.Ino); err != nil || gotAttr.Revision != 1 {
		t.Fatalf("initial GetAttr = (%+v, %v)", gotAttr, err)
	}

	// Simulate Writer B advancing remote to rev 4 ("newB-rev4-data").
	backend.mu.Lock()
	backend.remoteRev = 4
	backend.remoteBuf = []byte("newB-rev4-data")
	backend.mu.Unlock()

	// Replay Writer A's historical oldA (rev 3) under Strict CAS.
	oldA := []byte("oldA-replay")
	oldASize := int64(len(oldA))
	strictCtx := inofs.WithWriteCAS(ctx, inofs.WriteCASOptions{
		ExpectedRevision: 2,
		Strict:           true,
		IdempotencyKey:   "wal-replay-1",
	})
	replayed, err := cfs.WriteSegments(strictCtx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: oldA}}, &oldASize)
	if err != nil {
		t.Fatalf("strict WriteSegments: %v", err)
	}
	if replayed.Revision != 3 {
		t.Fatalf("replayed attr rev = %d, want 3", replayed.Revision)
	}

	// FS MUST have invalidated attr + L1 + L2 instead of caching oldA/rev3!
	getAttrBefore := backend.getAttrs.Load()
	freshAttr, err := cfs.GetAttr(ctx, attr.Ino)
	if err != nil {
		t.Fatalf("post-replay GetAttr: %v", err)
	}
	if freshAttr.Revision != 4 || freshAttr.Size != int64(len("newB-rev4-data")) {
		t.Fatalf("post-replay GetAttr = (rev=%d size=%d), want (4 %d)", freshAttr.Revision, freshAttr.Size, len("newB-rev4-data"))
	}
	if backend.getAttrs.Load() == getAttrBefore {
		t.Fatal("post-replay GetAttr should have missed cache and fetched remote")
	}

	readsBefore := backend.readAts.Load()
	n, err = cfs.ReadAt(ctx, attr.Ino, 0, buf)
	if err != nil || string(buf[:n]) != "newB-rev4-data" {
		t.Fatalf("post-replay ReadAt = (%q, %v), want %q", string(buf[:n]), err, "newB-rev4-data")
	}
	if backend.readAts.Load() == readsBefore {
		t.Fatal("post-replay ReadAt should have missed L1/L2 cache and fetched remote")
	}

	// Also verify WriteAt with Strict: true invalidates without caching oldA.
	backend.mu.Lock()
	backend.remoteRev = 5
	backend.remoteBuf = []byte("newC-rev5-data")
	backend.mu.Unlock()

	if _, err := cfs.WriteAt(strictCtx, attr.Ino, 0, oldA); err != nil {
		t.Fatalf("strict WriteAt: %v", err)
	}
	freshAttr2, err := cfs.GetAttr(ctx, attr.Ino)
	if err != nil || freshAttr2.Revision != 5 {
		t.Fatalf("post-WriteAt GetAttr = (%+v, %v), want rev 5", freshAttr2, err)
	}
	n, err = cfs.ReadAt(ctx, attr.Ino, 0, buf)
	if err != nil || string(buf[:n]) != "newC-rev5-data" {
		t.Fatalf("post-WriteAt ReadAt = (%q, %v), want %q", string(buf[:n]), err, "newC-rev5-data")
	}
}

type tryPinCacheBackend struct {
	inofs.BaseFS

	mu      sync.Mutex
	live    map[uint64]string
	byName  map[string]uint64
	pins    map[uint64]int
	nextIno uint64
	lookups atomic.Int64
}

var _ inofs.TryInodePinner = (*tryPinCacheBackend)(nil)

func newTryPinCacheBackend() *tryPinCacheBackend {
	return &tryPinCacheBackend{
		BaseFS:  inofs.BaseFS{Inner: inofs.NewMemFS()},
		live:    map[uint64]string{inofs.RootIno: "/"},
		byName:  make(map[string]uint64),
		pins:    make(map[uint64]int),
		nextIno: 100,
	}
}

func (b *tryPinCacheBackend) PinIno(ino uint64) {
	b.mu.Lock()
	if _, ok := b.live[ino]; ok && ino > inofs.RootIno {
		b.pins[ino]++
	}
	b.mu.Unlock()
}

func (b *tryPinCacheBackend) UnpinIno(ino uint64) {
	b.mu.Lock()
	if b.pins[ino] > 0 {
		b.pins[ino]--
	}
	b.mu.Unlock()
}

func (b *tryPinCacheBackend) TryPinIno(ino uint64) bool {
	if ino == inofs.RootIno {
		return true
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.live[ino]; !ok {
		return false
	}
	b.pins[ino]++
	return true
}

func (b *tryPinCacheBackend) evict(ino uint64) {
	b.mu.Lock()
	if name, ok := b.live[ino]; ok && b.pins[ino] == 0 {
		delete(b.live, ino)
		if b.byName[name] == ino {
			delete(b.byName, name)
		}
	}
	b.mu.Unlock()
}

func (b *tryPinCacheBackend) Lookup(ctx context.Context, parent uint64, name string) (inofs.Attr, error) {
	b.lookups.Add(1)
	b.mu.Lock()
	defer b.mu.Unlock()
	ino, ok := b.byName[name]
	if !ok {
		ino = b.nextIno
		b.nextIno++
		b.byName[name] = ino
		b.live[ino] = name
	}
	if receipt := inofs.LookupPinFrom(ctx); receipt != nil {
		b.pins[ino]++
		receipt.RecordPinned(ino)
	}
	return inofs.Attr{Ino: ino, Kind: inofs.KindRegular, Mode: 0o644, Nlink: 1, Revision: 1}, nil
}

func (b *tryPinCacheBackend) GetAttr(ctx context.Context, ino uint64) (inofs.Attr, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.live[ino]; !ok {
		return inofs.Attr{}, inofs.ErrStale
	}
	return inofs.Attr{Ino: ino, Kind: inofs.KindRegular, Mode: 0o644, Nlink: 1, Revision: 1}, nil
}

func TestCacheLookupHitReinternsEvictedInodeViaTryPinIno(t *testing.T) {
	ctx := context.Background()
	backend := newTryPinCacheBackend()
	cfs := New(backend, Config{
		AttrTTL:  time.Minute,
		EntryTTL: time.Minute,
		DirTTL:   time.Minute,
	})
	t.Cleanup(func() { _ = cfs.Stop(ctx) })

	// 1. Initial unpinned Lookup populates FS dentry + attr cache with ino=100.
	firstAttr, err := cfs.Lookup(ctx, inofs.RootIno, "target.txt")
	if err != nil || firstAttr.Ino != 100 {
		t.Fatalf("first Lookup = (%+v, %v), want ino=100", firstAttr, err)
	}
	if backend.lookups.Load() != 1 {
		t.Fatalf("lookups = %d, want 1", backend.lookups.Load())
	}

	// 2. Cached Lookup with receipt while ino=100 is live hits cache and atomically pins via TryPinIno.
	r1 := inofs.NewLookupPinReceipt()
	hitAttr, err := cfs.Lookup(inofs.WithLookupPin(ctx, r1), inofs.RootIno, "target.txt")
	if err != nil || hitAttr.Ino != 100 {
		t.Fatalf("cached Lookup = (%+v, %v), want ino=100", hitAttr, err)
	}
	if backend.lookups.Load() != 1 {
		t.Fatalf("cached hit should not call backend Lookup: got %d", backend.lookups.Load())
	}
	if !r1.Take(100) {
		t.Fatal("expected receipt to record TryPinIno pin for ino=100")
	}
	backend.UnpinIno(100)

	// 3. Evict ino=100 from backend node table; FS still holds stale dentry+attr for ino=100.
	backend.evict(100)

	// Lookup with receipt detects TryPinIno(100)==false, invalidates stale cache, and re-interns ino=101!
	r2 := inofs.NewLookupPinReceipt()
	reinterned, err := cfs.Lookup(inofs.WithLookupPin(ctx, r2), inofs.RootIno, "target.txt")
	if err != nil {
		t.Fatalf("re-intern Lookup: %v", err)
	}
	if reinterned.Ino != 101 {
		t.Fatalf("re-interned ino = %d, want 101", reinterned.Ino)
	}
	if backend.lookups.Load() != 2 {
		t.Fatalf("expected fallthrough backend Lookup (count=2), got %d", backend.lookups.Load())
	}
	if !r2.Take(101) {
		t.Fatal("expected receipt to record atomic pin for re-interned ino=101")
	}
	backend.UnpinIno(101)

	// 4. Dentry hit + attr miss on evicted ino=101 also falls through via TryPinIno without returning ErrStale!
	cfs.meta.invalidateAttr(101)
	backend.evict(101)
	r3 := inofs.NewLookupPinReceipt()
	reinterned2, err := cfs.Lookup(inofs.WithLookupPin(ctx, r3), inofs.RootIno, "target.txt")
	if err != nil || reinterned2.Ino != 102 {
		t.Fatalf("dentry-only evicted Lookup = (%+v, %v), want ino=102", reinterned2, err)
	}
	if !r3.Take(102) {
		t.Fatal("expected receipt to record pin for ino=102")
	}
	backend.UnpinIno(102)
}

func TestCacheActiveWriteSegmentsNonOverlappingL1ReadHits(t *testing.T) {
	t.Run("non_overlapping_same_block_and_other_block_hit_l1_zero_backend_reads", func(t *testing.T) {
		ctx := context.Background()
		const blockSize = 64 * 1024 // 16 x 4 KiB pages per L1 block
		const fileSize = 3 * blockSize

		backend := newFullCountingFS()
		cfs := New(backend, Config{
			Exclusive:       true,
			AttrTTL:         time.Hour,
			EntryTTL:        time.Hour,
			DirTTL:          time.Hour,
			DataTTL:         time.Hour,
			BlockSize:       blockSize,
			MaxDataBytes:    8 * 1024 * 1024,
			ReadaheadBlocks: -1,
		})
		t.Cleanup(func() { _ = cfs.Stop(ctx) })

		attr, fh, err := cfs.Create(ctx, inofs.RootIno, "randrw.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		_ = fh.Release(ctx)

		seed := makePatternPayload(fileSize)
		seedSz := int64(len(seed))
		if _, err := cfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: seed}}, &seedSz); err != nil {
			t.Fatalf("seed WriteSegments: %v", err)
		}

		// Pause an extending non-shrinking WriteSegments writing:
		//   - page 4 inside block 0: [16KiB, 20KiB)
		//   - tail append past old EOF: [fileSize, fileSize+4KiB)
		entered := make(chan struct{})
		release := make(chan struct{})
		var enterOnce, relOnce sync.Once
		unblock := func() { relOnce.Do(func() { close(release) }) }
		t.Cleanup(unblock)
		backend.onWriteSegments = func(_ context.Context, _ uint64, _ []inofs.WriteSegment, _ *int64) {
			enterOnce.Do(func() {
				close(entered)
				<-release
			})
		}

		patchPage4 := bytes.Repeat([]byte{0xEE}, 4096)
		appendPage := bytes.Repeat([]byte{0xDD}, 4096)
		newSize := int64(fileSize + 4096)
		writeDone := make(chan error, 1)
		go func() {
			_, werr := cfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{
				{Offset: fileSize, Data: appendPage}, // intentionally unsorted to test sorting
				{Offset: 4 * 4096, Data: patchPage4},
			}, &newSize)
			writeDone <- werr
		}()
		<-entered

		readsBefore := backend.readAts.Load()

		// 1. Disjoint 4 KiB read inside the SAME 64 KiB block 0 (page 2: [8KiB, 12KiB)) hits L1 (0 RPCs).
		gotSameBlk := make([]byte, 4096)
		if n, err := cfs.ReadAt(ctx, attr.Ino, 2*4096, gotSameBlk); err != nil || n != 4096 || !bytes.Equal(gotSameBlk, seed[2*4096:3*4096]) {
			t.Fatalf("same-block non-overlapping ReadAt: n=%d err=%v", n, err)
		}

		// 2. Adjacent reads right before [12KiB, 16KiB) and right after [20KiB, 24KiB) the active segment hit L1 (0 RPCs).
		adjBefore := make([]byte, 4096)
		if n, err := cfs.ReadAt(ctx, attr.Ino, 3*4096, adjBefore); err != nil || n != 4096 || !bytes.Equal(adjBefore, seed[3*4096:4*4096]) {
			t.Fatalf("adjacent-before ReadAt: n=%d err=%v", n, err)
		}
		adjAfter := make([]byte, 4096)
		if n, err := cfs.ReadAt(ctx, attr.Ino, 5*4096, adjAfter); err != nil || n != 4096 || !bytes.Equal(adjAfter, seed[5*4096:6*4096]) {
			t.Fatalf("adjacent-after ReadAt: n=%d err=%v", n, err)
		}

		// 3. Multi-block non-overlapping read spanning blocks 1 and 2 hits L1 (0 RPCs).
		crossOff := int64(2*blockSize - 2048)
		crossBuf := make([]byte, 4096)
		if n, err := cfs.ReadAt(ctx, attr.Ino, crossOff, crossBuf); err != nil || n != 4096 || !bytes.Equal(crossBuf, seed[crossOff:crossOff+4096]) {
			t.Fatalf("cross-block non-overlapping ReadAt: n=%d err=%v", n, err)
		}

		if delta := backend.readAts.Load() - readsBefore; delta != 0 {
			t.Fatalf("expected 0 backend ReadAt calls for non-overlapping L1 hits during active WriteSegments, got %d", delta)
		}

		// 4. Overlapping read (exact and 1-byte boundary) MUST bypass L1 to backend and see committed patchPage4.
		ovExact := make([]byte, 4096)
		if n, err := cfs.ReadAt(ctx, attr.Ino, 4*4096, ovExact); err != nil || n != 4096 || !bytes.Equal(ovExact, patchPage4) {
			t.Fatalf("overlapping exact ReadAt: n=%d err=%v", n, err)
		}
		ovEdge := make([]byte, 4096)
		if n, err := cfs.ReadAt(ctx, attr.Ino, 4*4096-1, ovEdge); err != nil || n != 4096 || ovEdge[0] != seed[4*4096-1] || !bytes.Equal(ovEdge[1:], patchPage4[:4095]) {
			t.Fatalf("overlapping 1-byte-edge ReadAt: n=%d err=%v", n, err)
		}

		// 5. Read extending past pre-write size MUST bypass L1 to backend and see appendPage.
		tailRead := make([]byte, 8192)
		if n, err := cfs.ReadAt(ctx, attr.Ino, fileSize-4096, tailRead); err != nil || n != 8192 ||
			!bytes.Equal(tailRead[:4096], seed[fileSize-4096:fileSize]) || !bytes.Equal(tailRead[4096:], appendPage) {
			t.Fatalf("past-prevSize ReadAt: n=%d err=%v", n, err)
		}
		if delta := backend.readAts.Load() - readsBefore; delta != 3 {
			t.Fatalf("expected 3 backend ReadAt calls (exact overlap, edge overlap, past-prevSize), got %d", delta)
		}

		unblock()
		if err := <-writeDone; err != nil {
			t.Fatalf("WriteSegments: %v", err)
		}
		backend.onWriteSegments = nil

		// Post-commit readback across the whole file hits L1 with 0 backend reads.
		want := append(append([]byte(nil), seed...), appendPage...)
		copy(want[4*4096:5*4096], patchPage4)
		readsAfter := backend.readAts.Load()
		gotAll := readAllViaCache(t, ctx, cfs, attr.Ino, newSize, blockSize)
		if !bytes.Equal(gotAll, want) {
			t.Fatal("post-commit file content mismatch")
		}
		if delta := backend.readAts.Load() - readsAfter; delta != 0 {
			t.Fatalf("expected 0 backend ReadAt calls after write-through commit, got %d", delta)
		}
	})

	t.Run("shrinking_truncating_strictcas_coldattr_and_overlap_bypass_l1", func(t *testing.T) {
		ctx := context.Background()
		const blockSize = 4096

		newSeeded := func(t *testing.T) (*fullCountingFS, *FS, inofs.Attr, []byte) {
			t.Helper()
			backend := newFullCountingFS()
			cfs := New(backend, Config{
				Exclusive:       true,
				AttrTTL:         time.Hour,
				EntryTTL:        time.Hour,
				DirTTL:          time.Hour,
				DataTTL:         time.Hour,
				BlockSize:       blockSize,
				MaxDataBytes:    4 * 1024 * 1024,
				ReadaheadBlocks: -1,
			})
			t.Cleanup(func() { _ = cfs.Stop(ctx) })
			attr, fh, err := cfs.Create(ctx, inofs.RootIno, "f.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("Create: %v", err)
			}
			_ = fh.Release(ctx)
			seed := makePatternPayload(4 * blockSize)
			sz := int64(len(seed))
			a, err := cfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: seed}}, &sz)
			if err != nil {
				t.Fatalf("seed WriteSegments: %v", err)
			}
			return backend, cfs, a, seed
		}

		// Case A: Shrinking WriteSegments (expectedSize < prevSize) bypasses L1 even for non-overlapping block 0.
		t.Run("shrinking_write_segments", func(t *testing.T) {
			backend, cfs, attr, _ := newSeeded(t)
			entered, release := make(chan struct{}), make(chan struct{})
			var enterOnce, relOnce sync.Once
			unblock := func() { relOnce.Do(func() { close(release) }) }
			t.Cleanup(unblock)
			backend.onWriteSegments = func(_ context.Context, _ uint64, _ []inofs.WriteSegment, _ *int64) {
				enterOnce.Do(func() { close(entered); <-release })
			}
			shrinkSz := int64(2 * blockSize)
			done := make(chan error, 1)
			go func() {
				_, werr := cfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: blockSize, Data: bytes.Repeat([]byte{'S'}, blockSize)}}, &shrinkSz)
				done <- werr
			}()
			<-entered
			readsBefore := backend.readAts.Load()
			buf := make([]byte, blockSize)
			if n, err := cfs.ReadAt(ctx, attr.Ino, 0, buf); err != nil || n != blockSize {
				t.Fatalf("ReadAt during shrinking WriteSegments: n=%d err=%v", n, err)
			}
			if backend.readAts.Load() != readsBefore+1 {
				t.Fatalf("shrinking WriteSegments must bypass L1: backend ReadAt delta=%d, want 1", backend.readAts.Load()-readsBefore)
			}
			unblock()
			if err := <-done; err != nil {
				t.Fatalf("WriteSegments: %v", err)
			}
		})

		// Case B: Strict CAS WriteSegments bypasses L1 even for non-overlapping block 0.
		t.Run("strict_cas_write_segments", func(t *testing.T) {
			backend, cfs, attr, _ := newSeeded(t)
			entered, release := make(chan struct{}), make(chan struct{})
			var enterOnce, relOnce sync.Once
			unblock := func() { relOnce.Do(func() { close(release) }) }
			t.Cleanup(unblock)
			backend.onWriteSegments = func(_ context.Context, _ uint64, _ []inofs.WriteSegment, _ *int64) {
				enterOnce.Do(func() { close(entered); <-release })
			}
			strictCtx := inofs.WithWriteCAS(ctx, inofs.WriteCASOptions{ExpectedRevision: attr.Revision, Strict: true})
			done := make(chan error, 1)
			go func() {
				_, werr := cfs.WriteSegments(strictCtx, attr.Ino, []inofs.WriteSegment{{Offset: 2 * blockSize, Data: bytes.Repeat([]byte{'C'}, blockSize)}}, nil)
				done <- werr
			}()
			<-entered
			readsBefore := backend.readAts.Load()
			buf := make([]byte, blockSize)
			if n, err := cfs.ReadAt(ctx, attr.Ino, 0, buf); err != nil || n != blockSize {
				t.Fatalf("ReadAt during strictCAS WriteSegments: n=%d err=%v", n, err)
			}
			if backend.readAts.Load() != readsBefore+1 {
				t.Fatalf("strictCAS WriteSegments must bypass L1: backend ReadAt delta=%d, want 1", backend.readAts.Load()-readsBefore)
			}
			unblock()
			if err := <-done; err != nil {
				t.Fatalf("strict WriteSegments: %v", err)
			}
		})

		// Case C: Cold attrMap (hasPrevAttr == false) forces full-write bypass.
		t.Run("cold_attr_write_segments", func(t *testing.T) {
			backend, cfs, attr, _ := newSeeded(t)
			cfs.meta.invalidateAttr(attr.Ino)
			entered, release := make(chan struct{}), make(chan struct{})
			var enterOnce, relOnce sync.Once
			unblock := func() { relOnce.Do(func() { close(release) }) }
			t.Cleanup(unblock)
			backend.onWriteSegments = func(_ context.Context, _ uint64, _ []inofs.WriteSegment, _ *int64) {
				enterOnce.Do(func() { close(entered); <-release })
			}
			done := make(chan error, 1)
			go func() {
				_, werr := cfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 2 * blockSize, Data: bytes.Repeat([]byte{'K'}, blockSize)}}, nil)
				done <- werr
			}()
			<-entered
			readsBefore := backend.readAts.Load()
			buf := make([]byte, blockSize)
			if n, err := cfs.ReadAt(ctx, attr.Ino, 0, buf); err != nil || n != blockSize {
				t.Fatalf("ReadAt during cold-attr WriteSegments: n=%d err=%v", n, err)
			}
			if backend.readAts.Load() != readsBefore+1 {
				t.Fatalf("cold-attr WriteSegments must bypass L1: backend ReadAt delta=%d, want 1", backend.readAts.Load()-readsBefore)
			}
			unblock()
			if err := <-done; err != nil {
				t.Fatalf("WriteSegments: %v", err)
			}
		})

		// Case D: Concurrent SetAttr(Size) bypasses L1 even for block 0.
		t.Run("setattr_size_active", func(t *testing.T) {
			mem := inofs.NewMemFS()
			entered, release := make(chan struct{}), make(chan struct{})
			var enterOnce, relOnce sync.Once
			unblock := func() { relOnce.Do(func() { close(release) }) }
			t.Cleanup(unblock)
			backend := &inflightWriteAttrFS{
				BaseFS: inofs.BaseFS{Inner: mem},
				mem:    mem,
				onBeforeSetAttr: func(_ context.Context, _ uint64, req inofs.SetAttrRequest) {
					if req.Size != nil {
						enterOnce.Do(func() { close(entered); <-release })
					}
				},
			}
			cfs := New(backend, Config{
				Exclusive:       true,
				AttrTTL:         time.Hour,
				EntryTTL:        time.Hour,
				DirTTL:          time.Hour,
				DataTTL:         time.Hour,
				BlockSize:       blockSize,
				ReadaheadBlocks: -1,
			})
			t.Cleanup(func() { _ = cfs.Stop(ctx) })
			attr, fh, err := cfs.Create(ctx, inofs.RootIno, "trunc.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("Create: %v", err)
			}
			_ = fh.Release(ctx)
			sz4 := int64(4 * blockSize)
			if _, err := cfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: makePatternPayload(4 * blockSize)}}, &sz4); err != nil {
				t.Fatalf("seed: %v", err)
			}
			newSz := int64(2 * blockSize)
			done := make(chan error, 1)
			go func() {
				_, serr := cfs.SetAttr(ctx, attr.Ino, inofs.SetAttrRequest{Size: &newSz})
				done <- serr
			}()
			<-entered
			readsBefore := backend.readAts.Load()
			buf := make([]byte, blockSize)
			if n, err := cfs.ReadAt(ctx, attr.Ino, 0, buf); err != nil || n != blockSize {
				t.Fatalf("ReadAt during SetAttr(Size): n=%d err=%v", n, err)
			}
			if backend.readAts.Load() != readsBefore+1 {
				t.Fatalf("SetAttr(Size) must bypass L1: backend ReadAt delta=%d, want 1", backend.readAts.Load()-readsBefore)
			}
			unblock()
			if err := <-done; err != nil {
				t.Fatalf("SetAttr(Size): %v", err)
			}
		})

		// Case E: Second concurrent WriteSegments on same inode disables ranged L1 hits.
		t.Run("second_overlapping_write_segments", func(t *testing.T) {
			backend, cfs, attr, _ := newSeeded(t)
			w1Entered, w1Release := make(chan struct{}), make(chan struct{})
			w2Entered, w2Release := make(chan struct{}), make(chan struct{})
			var w1Once, w2Once, r1Once, r2Once sync.Once
			unblock1 := func() { r1Once.Do(func() { close(w1Release) }) }
			unblock2 := func() { r2Once.Do(func() { close(w2Release) }) }
			t.Cleanup(func() { unblock1(); unblock2() })
			backend.onWriteSegments = func(_ context.Context, _ uint64, segs []inofs.WriteSegment, _ *int64) {
				if len(segs) == 1 && segs[0].Offset == 2*blockSize {
					w1Once.Do(func() { close(w1Entered); <-w1Release })
				}
				if len(segs) == 1 && segs[0].Offset == 3*blockSize {
					w2Once.Do(func() { close(w2Entered); <-w2Release })
				}
			}
			d1, d2 := make(chan error, 1), make(chan error, 1)
			go func() {
				_, werr := cfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 2 * blockSize, Data: bytes.Repeat([]byte{'1'}, blockSize)}}, nil)
				d1 <- werr
			}()
			<-w1Entered

			// With only W1 active, block 0 hits L1 (0 RPCs).
			readsBefore := backend.readAts.Load()
			buf := make([]byte, blockSize)
			if n, err := cfs.ReadAt(ctx, attr.Ino, 0, buf); err != nil || n != blockSize || backend.readAts.Load() != readsBefore {
				t.Fatalf("single W1 non-overlapping read failed or missed L1: n=%d err=%v delta=%d", n, err, backend.readAts.Load()-readsBefore)
			}

			// Start W2 concurrently: now block 0 MUST bypass L1 to backend.
			go func() {
				_, werr := cfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 3 * blockSize, Data: bytes.Repeat([]byte{'2'}, blockSize)}}, nil)
				d2 <- werr
			}()
			<-w2Entered
			if n, err := cfs.ReadAt(ctx, attr.Ino, 0, buf); err != nil || n != blockSize {
				t.Fatalf("ReadAt with W1+W2 active: n=%d err=%v", n, err)
			}
			if backend.readAts.Load() != readsBefore+1 {
				t.Fatalf("overlapping W1+W2 must bypass L1: delta=%d, want 1", backend.readAts.Load()-readsBefore)
			}
			unblock2()
			if err := <-d2; err != nil {
				t.Fatalf("W2: %v", err)
			}
			// Even after W2 finishes while W1 is still active, W1's seq is no longer current -> must still bypass L1.
			if n, err := cfs.ReadAt(ctx, attr.Ino, 0, buf); err != nil || n != blockSize {
				t.Fatalf("ReadAt after W2 finished with W1 still active: n=%d err=%v", n, err)
			}
			if backend.readAts.Load() != readsBefore+2 {
				t.Fatalf("stale W1 after W2 must bypass L1: delta=%d, want 2", backend.readAts.Load()-readsBefore)
			}
			unblock1()
			if err := <-d1; err != nil {
				t.Fatalf("W1: %v", err)
			}
		})
	})

	t.Run("l1_miss_during_active_write_falls_back_without_polluting_l1_or_l2", func(t *testing.T) {
		ctx := context.Background()
		const blockSize = 4096
		backend := newFullCountingFS()
		diskDir := t.TempDir()
		cfs := New(backend, Config{
			Exclusive:          true,
			AttrTTL:            time.Hour,
			EntryTTL:           time.Hour,
			DirTTL:             time.Hour,
			DataTTL:            time.Hour,
			BlockSize:          blockSize,
			MaxDataBytes:       4 * 1024 * 1024,
			DiskCacheDir:       diskDir,
			DiskCacheMaxBytes:  4 * 1024 * 1024,
			DiskCacheFreeRatio: -1,
			ReadaheadBlocks:    -1,
		})
		t.Cleanup(func() { _ = cfs.Stop(ctx) })

		attr, fh, err := cfs.Create(ctx, inofs.RootIno, "miss.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		_ = fh.Release(ctx)

		seed := makePatternPayload(3 * blockSize)
		sz := int64(len(seed))
		if _, err := cfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: seed}}, &sz); err != nil {
			t.Fatalf("seed: %v", err)
		}
		// Evict block 1 from L1 and clear L2 so block 1 is cold while blocks 0 & 2 stay warm in L1.
		cfs.data.mu.Lock()
		if elem, ok := cfs.data.blocks[blockKey{ino: attr.Ino, blockIdx: 1}]; ok {
			cfs.data.removeElemLocked(elem)
		}
		cfs.data.mu.Unlock()
		cfs.data.invalidateInodeL2(attr.Ino)
		if files := listDiskBlockFiles(t, diskDir); len(files) != 0 {
			t.Fatalf("expected 0 L2 files after invalidateInodeL2, got %v", files)
		}

		entered, release := make(chan struct{}), make(chan struct{})
		var enterOnce, relOnce sync.Once
		unblock := func() { relOnce.Do(func() { close(release) }) }
		t.Cleanup(unblock)
		backend.onWriteSegments = func(_ context.Context, _ uint64, _ []inofs.WriteSegment, _ *int64) {
			enterOnce.Do(func() { close(entered); <-release })
		}

		done := make(chan error, 1)
		go func() {
			_, werr := cfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 2 * blockSize, Data: bytes.Repeat([]byte{'W'}, blockSize)}}, nil)
			done <- werr
		}()
		<-entered

		readsBefore := backend.readAts.Load()
		// 1. Single-block miss on disjoint block 1 falls back to backend without polluting L1/L2.
		got1 := make([]byte, blockSize)
		if n, err := cfs.ReadAt(ctx, attr.Ino, blockSize, got1); err != nil || n != blockSize || !bytes.Equal(got1, seed[blockSize:2*blockSize]) {
			t.Fatalf("disjoint miss ReadAt(blk1): n=%d err=%v", n, err)
		}
		// 2. Multi-block read [blk0 (hit), blk1 (miss)] falls back cleanly to backend without polluting L1/L2.
		got01 := make([]byte, 2*blockSize)
		if n, err := cfs.ReadAt(ctx, attr.Ino, 0, got01); err != nil || n != 2*blockSize || !bytes.Equal(got01, seed[:2*blockSize]) {
			t.Fatalf("disjoint partial-hit ReadAt(blk0..1): n=%d err=%v", n, err)
		}
		if delta := backend.readAts.Load() - readsBefore; delta != 2 {
			t.Fatalf("expected 2 backend ReadAt calls for misses during active write, got %d", delta)
		}
		if cfs.data.hasBlock(attr.Ino, 1) {
			t.Fatal("L1 miss during active WriteSegments must not populate L1")
		}
		if files := listDiskBlockFiles(t, diskDir); len(files) != 0 {
			t.Fatalf("L1 miss during active WriteSegments must not populate L2, got %v", files)
		}

		unblock()
		if err := <-done; err != nil {
			t.Fatalf("WriteSegments: %v", err)
		}
	})

	t.Run("concurrent_readers_do_not_evict_newly_committed_l1_blocks", func(t *testing.T) {
		ctx := context.Background()
		const blockSize = 16 * 1024
		backend := newFullCountingFS()
		cfs := New(backend, Config{
			Exclusive:       true,
			AttrTTL:         time.Hour,
			EntryTTL:        time.Hour,
			DirTTL:          time.Hour,
			DataTTL:         time.Hour,
			BlockSize:       blockSize,
			MaxDataBytes:    4 * 1024 * 1024,
			ReadaheadBlocks: -1,
		})
		t.Cleanup(func() { _ = cfs.Stop(ctx) })

		attr, fh, err := cfs.Create(ctx, inofs.RootIno, "race-commit.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		_ = fh.Release(ctx)

		seed := makePatternPayload(2 * blockSize)
		sz := int64(len(seed))
		if _, err := cfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: seed}}, &sz); err != nil {
			t.Fatalf("seed: %v", err)
		}

		stopCh := make(chan struct{})
		errCh := make(chan error, 8)
		var wg sync.WaitGroup
		for range 4 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				buf := make([]byte, 4096)
				for {
					select {
					case <-stopCh:
						return
					default:
					}
					n, rerr := cfs.ReadAt(ctx, attr.Ino, 0, buf)
					if rerr != nil || n != 4096 || !bytes.Equal(buf, seed[:4096]) {
						errCh <- fmt.Errorf("concurrent non-overlapping ReadAt mismatch: n=%d err=%v", n, rerr)
						return
					}
				}
			}()
		}

		// Repeatedly commit disjoint writes to block 1 while readers hammer block 0.
		for i := range 50 {
			patch := bytes.Repeat([]byte{byte(i + 1)}, 4096)
			if _, err := cfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: blockSize, Data: patch}}, nil); err != nil {
				close(stopCh)
				wg.Wait()
				t.Fatalf("WriteSegments iter %d: %v", i, err)
			}
		}
		close(stopCh)
		wg.Wait()
		close(errCh)
		for e := range errCh {
			t.Fatal(e)
		}
		// Block 0 and block 1 must STILL be hot in L1 (never wiped by stale-rev invalidation).
		if !cfs.data.hasBlock(attr.Ino, 0) || !cfs.data.hasBlock(attr.Ino, 1) {
			t.Fatalf("expected blocks 0 and 1 to remain hot in L1: blk0=%v blk1=%v",
				cfs.data.hasBlock(attr.Ino, 0), cfs.data.hasBlock(attr.Ino, 1))
		}
	})
}

/* Benchmarks */

func BenchmarkCacheSequentialReadHit(b *testing.B) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	cfs := New(mem, Config{
		BlockSize:       256 * 1024,
		MaxDataBytes:    64 * 1024 * 1024,
		ReadaheadBlocks: -1,
	})
	b.Cleanup(func() { _ = cfs.Stop(ctx) })

	attr, f, err := cfs.Create(ctx, inofs.RootIno, "bench.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		b.Fatalf("create: %v", err)
	}
	_ = f.Release(ctx)

	payload := makePatternPayload(2 * 1024 * 1024)
	sz := int64(len(payload))
	if _, err := cfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: payload}}, &sz); err != nil {
		b.Fatalf("WriteSegments: %v", err)
	}

	dst := make([]byte, 256*1024)
	b.SetBytes(int64(len(dst)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		off := int64(i%8) * 256 * 1024
		if _, err := cfs.ReadAt(ctx, attr.Ino, off, dst); err != nil {
			b.Fatalf("ReadAt: %v", err)
		}
	}
}

func BenchmarkCacheSequentialReadMissPooled(b *testing.B) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	// Small L1 (512 KiB) cycling through a 2 MiB file forces continuous eviction + bufpool reuse.
	cfs := New(mem, Config{
		BlockSize:               256 * 1024,
		MaxDataBytes:            512 * 1024,
		ParallelReadConcurrency: 1,
		ReadaheadBlocks:         -1,
	})
	b.Cleanup(func() { _ = cfs.Stop(ctx) })

	attr, f, err := mem.Create(ctx, inofs.RootIno, "churn.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		b.Fatalf("create: %v", err)
	}
	_, _ = f.WriteAt(ctx, 0, makePatternPayload(2*1024*1024))
	_ = f.Release(ctx)

	dst := make([]byte, 256*1024)
	b.SetBytes(int64(len(dst)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		off := int64(i%8) * 256 * 1024
		if _, err := cfs.ReadAt(ctx, attr.Ino, off, dst); err != nil {
			b.Fatalf("ReadAt: %v", err)
		}
	}
}

func BenchmarkCacheWriteThroughPatch4K(b *testing.B) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	cfs := New(mem, Config{
		BlockSize:       256 * 1024,
		MaxDataBytes:    64 * 1024 * 1024,
		ReadaheadBlocks: -1,
	})
	b.Cleanup(func() { _ = cfs.Stop(ctx) })

	attr, f, err := cfs.Create(ctx, inofs.RootIno, "patch.db", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		b.Fatalf("create: %v", err)
	}
	_ = f.Release(ctx)

	payload := makePatternPayload(2 * 1024 * 1024)
	sz := int64(len(payload))
	if _, err := cfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: payload}}, &sz); err != nil {
		b.Fatalf("seed: %v", err)
	}

	page := bytes.Repeat([]byte{0x42}, 4096)
	dst := make([]byte, 4096)
	b.SetBytes(int64(len(page)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		off := int64(i%512) * 4096
		if _, err := cfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: off, Data: page}}, nil); err != nil {
			b.Fatalf("WriteSegments: %v", err)
		}
		if _, err := cfs.ReadAt(ctx, attr.Ino, off, dst); err != nil {
			b.Fatalf("ReadAt: %v", err)
		}
	}
}

func TestPublishedPageAdmissionFence(t *testing.T) {
	var accepted atomic.Int32
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	backend := newFullCountingFS()
	c := New(backend, Config{Exclusive: true, PreparePublishedPage: func(ctx context.Context, _ uint64, cursor string, limit int) (inofs.DirPage, inofs.PublishedPageAction, error) {
		if cursor == "cancel" {
			cancel()
		}
		return inofs.DirPage{NextCursor: ""}, func(commit bool, aliases map[string]inofs.Attr) (inofs.DirPage, error) {
			accepted.Add(1)
			return inofs.DirPage{Entries: []inofs.DirEntry{{Name: "x", Ino: 2, Attr: &inofs.Attr{Ino: 2, Kind: inofs.KindRegular, Size: 1, Revision: 1}}}}, nil
		}, nil
	}})
	defer func() { _ = c.Stop(context.Background()) }()
	if _, err := c.ReadDirPage(ctx, 1, "cancel", 1); !errors.Is(err, context.Canceled) {
		t.Fatal("page accepted after cancel", err)
	}
	_, accept, err := c.PreparePublishedPage(t.Context(), 1, "", 1)
	if err != nil || accept == nil || accepted.Load() != 0 {
		t.Fatalf("early admission: %v, calls=%d", err, accepted.Load())
	}
	c.cacheGen.Add(1)
	for range 2 {
		if page, err := accept(true, nil); err != nil || len(page.Entries) != 1 {
			t.Fatal("missing page")
		}
	}
	c.bgWG.Wait()
	if accepted.Load() != 1 || c.meta.hasFreshDir(1, time.Now()) || backend.batchReads.Load() != 0 {
		t.Fatal("stale page installed or repeated admission")
	}
	if _, state := c.meta.getDentry(1, "x", time.Now()); state != lookupMiss {
		t.Fatal("stale dentry")
	}
}

func TestPublishedPageDeliveryAfterOrderEviction(t *testing.T) {
	for _, tier := range []string{"directory", "attribute"} {
		t.Run(tier, func(t *testing.T) {
			off := false
			c := New(newFullCountingFS(), Config{PrefetchOnReadDir: &off, Exclusive: true, PreparePublishedPage: func(context.Context, uint64, string, int) (inofs.DirPage, inofs.PublishedPageAction, error) {
				return inofs.DirPage{NextCursor: "tail"}, func(commit bool, aliases map[string]inofs.Attr) (inofs.DirPage, error) {
					return inofs.DirPage{Entries: []inofs.DirEntry{{Name: "x", Ino: 2, Attr: &inofs.Attr{Ino: 2, Revision: 2, Mode: 0644, Kind: inofs.KindRegular}}}}, nil
				}, nil
			}})
			defer func() { _ = c.Stop(context.Background()) }()
			_, accept, err := c.PreparePublishedPage(t.Context(), 1, "", 1)
			if err != nil {
				t.Fatal(err)
			}
			if p, err := accept(true, nil); err != nil || len(p.Entries) != 1 {
				t.Fatal("first acceptance", err)
			}
			m := c.meta
			m.mu.Lock()
			for n := uint64(3); n < maxTrackedAttrMutSeq+maxTrackedDirMutGens+4; n++ {
				m.nextGen++
				if tier == "directory" {
					m.bumpDirMutGenLocked(n)
				} else {
					m.bumpInoAttrMutLocked(n)
				}
			}
			m.mu.Unlock()
			if p, err := accept(true, nil); !errors.Is(err, inofs.ErrAgain) || len(p.Entries) != 0 {
				t.Fatalf("lost observation fence: page=%+v err=%v", p, err)
			}
		})
	}
}

func TestPublishedPageAdvancesRevisionBeforeAttrEviction(t *testing.T) {
	ctx := t.Context()
	b := newFullCountingFS()
	a, f, err := b.mem.Create(ctx, 1, "a", 0644, uint32(os.O_CREATE|os.O_RDWR))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(ctx, 0, []byte("new")); err != nil {
		t.Fatal(err)
	}
	if err := f.Release(ctx); err != nil {
		t.Fatal(err)
	}
	a.Size = 3
	a.Revision = 2
	fresh := a
	fresh.Revision = 7
	off := false
	c := New(b, Config{Exclusive: true, PrefetchOnReadDir: &off, MaxAttrEntries: 1, PreparePublishedPage: func(context.Context, uint64, string, int) (inofs.DirPage, inofs.PublishedPageAction, error) {
		return inofs.DirPage{NextCursor: "tail"}, func(commit bool, aliases map[string]inofs.Attr) (inofs.DirPage, error) {
			return inofs.DirPage{Entries: []inofs.DirEntry{
				{Name: "z", Ino: 50, Attr: &inofs.Attr{Ino: 50, Kind: inofs.KindRegular, Revision: 2}},
				{Name: "a", Ino: a.Ino, Attr: &fresh},
				{Name: "y", Ino: 51, Attr: &inofs.Attr{Ino: 51, Kind: inofs.KindRegular, Revision: 2}},
			}}, nil
		}, nil
	}})
	defer func() { _ = c.Stop(context.Background()) }()
	c.putAttrIfNewer(a, time.Now())
	c.data.put(a.Ino, 0, 2, 3, []byte("old"), time.Now())
	before, _ := c.data.readEpoch(a.Ino)
	if _, err := c.ReadDirPage(ctx, 1, "", 128); err != nil {
		t.Fatal(err)
	}
	if _, ok := c.meta.getAttr(a.Ino, time.Now()); ok {
		t.Fatal("a was not evicted")
	}
	if after, _ := c.data.readEpoch(a.Ino); after == before {
		t.Error("revision advance did not fence earlier reads")
	}
	buf := make([]byte, 3)
	if n, err := c.ReadAt(ctx, a.Ino, 0, buf); err != nil || n != 3 || string(buf) != "new" || b.readAts.Load() != 1 {
		t.Fatalf("read %d %q %v calls=%d", n, buf, err, b.readAts.Load())
	}
}

func TestPublishedPageHardlinksUseOneAttributeSlot(t *testing.T) {
	off := false
	c := New(newFullCountingFS(), Config{Exclusive: true, PrefetchOnReadDir: &off, PreparePublishedPage: func(_ context.Context, _ uint64, cursor string, _ int) (inofs.DirPage, inofs.PublishedPageAction, error) {
		return inofs.DirPage{NextCursor: "next"}, func(commit bool, aliases map[string]inofs.Attr) (inofs.DirPage, error) {
			a := inofs.Attr{Ino: 2, Kind: inofs.KindRegular, Revision: 2, Mode: 0644}
			if cursor == "new" {
				a.Ino = 3
				return inofs.DirPage{Entries: []inofs.DirEntry{{Name: "b", Ino: 3, Attr: &a}}}, nil
			}
			return inofs.DirPage{Entries: []inofs.DirEntry{{Name: "x", Ino: 2, Attr: &a}, {Name: "y", Ino: 2, Attr: &a}}}, nil
		}, nil
	}})
	defer func() { _ = c.Stop(context.Background()) }()
	for i := range maxTrackedAttrMutSeq - 2 {
		c.meta.inoAttrMutSeq[uint64(10+i)] = 0
	}
	_, accept, err := c.PreparePublishedPage(t.Context(), 1, "old", 128)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.ReadDirPage(t.Context(), 1, "new", 128); err != nil {
		t.Fatal(err)
	}
	page, err := accept(true, nil)
	if err != nil || len(page.Entries) != 2 {
		t.Fatalf("hardlinks rejected: %+v %v", page, err)
	}
	for _, name := range []string{"x", "y"} {
		if ino, status := c.meta.getDentry(1, name, time.Now()); status != lookupHitPositive || ino != 2 {
			t.Fatalf("missing %s→2", name)
		}
	}
	if len(c.meta.inoAttrMutSeq) > maxTrackedAttrMutSeq {
		t.Fatal("exceeded metadata bound")
	}
	if len(c.meta.attrMap) != 2 || c.meta.attrMap[2] == nil || c.meta.attrMap[3] == nil {
		t.Fatal("two names for inode 2 must share one attr slot alongside inode 3")
	}
}

func TestPublishedUnrelatedDirectoriesAtMetadataCapacity(t *testing.T) {
	off := false
	c := New(newFullCountingFS(), Config{Exclusive: true, PrefetchOnReadDir: &off, PreparePublishedPage: func(_ context.Context, parent uint64, _ string, _ int) (inofs.DirPage, inofs.PublishedPageAction, error) {
		return inofs.DirPage{NextCursor: ""}, func(commit bool, aliases map[string]inofs.Attr) (inofs.DirPage, error) {
			a := inofs.Attr{Ino: parent + 2, Kind: inofs.KindRegular, Revision: 1, Mode: 0644}
			return inofs.DirPage{Entries: []inofs.DirEntry{{Name: "x", Ino: a.Ino, Kind: a.Kind, Attr: &a}}}, nil
		}, nil
	}})
	defer func() { _ = c.Stop(context.Background()) }()
	for i := range maxTrackedAttrMutSeq - 1 {
		c.meta.inoAttrMutSeq[uint64(10+i)] = 0
	}
	_, accept, err := c.PreparePublishedPage(t.Context(), 1, "", 128)
	if err != nil {
		t.Fatal(err)
	}
	if p, err := c.ReadDirPage(t.Context(), 2, "", 128); err != nil || len(p.Entries) != 1 || p.Entries[0].Ino != 4 {
		t.Fatal("directory 2", err)
	}
	if p, err := accept(true, nil); err != nil || len(p.Entries) != 1 || p.Entries[0].Ino != 3 {
		t.Fatal("unrelated directory rejected", err)
	}
}

func TestSeedMountRootKeepsPartialPageIncomplete(t *testing.T) {
	for _, cursor := range []string{"", "more"} {
		backend := newFullCountingFS()
		c := New(backend, Config{DirTTL: time.Minute, EntryTTL: time.Minute, AttrTTL: time.Minute})
		t.Cleanup(func() { _ = c.Stop(context.Background()) })
		root := inofs.Attr{Ino: inofs.RootIno, Kind: inofs.KindDir}
		child := inofs.Attr{Ino: 42, Kind: inofs.KindDir}
		page := inofs.DirPage{Entries: []inofs.DirEntry{{Ino: child.Ino, Kind: child.Kind, Name: "f", Attr: &child}}, NextCursor: cursor}
		c.SeedMountRoot(root, page, time.Now())
		c.dirRenameMu.Lock()
		parent, tracked := c.dirParent[child.Ino]
		c.dirRenameMu.Unlock()
		if !tracked || parent != root.Ino {
			t.Fatalf("cursor=%q: seeded directory parent=%d, tracked=%v", cursor, parent, tracked)
		}
		if attr, err := c.GetAttr(t.Context(), child.Ino); err != nil || attr.Ino != 42 {
			t.Fatalf("attribute missing (%+v, %v)", attr, err)
		}
		// The empty backend lets us distinguish a cached complete listing
		// from the fetch required after a partial seed.
		got, err := c.ReadDirPage(t.Context(), root.Ino, "", 128)
		if err != nil {
			t.Fatal(err)
		}
		calls := backend.readDirPages.Load()
		if cursor == "" {
			if calls != 0 || len(got.Entries) != 1 || got.Entries[0].Name != "f" {
				t.Errorf("complete seed: calls=%d entries=%v", calls, got.Entries)
			}
		} else if calls != 1 || len(got.Entries) != 0 {
			t.Errorf("partial seed: calls=%d entries=%v", calls, got.Entries)
		}
	}
}
