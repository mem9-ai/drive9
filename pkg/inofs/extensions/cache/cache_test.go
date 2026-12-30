package cache

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
	"github.com/mem9-ai/drive9/pkg/inofs"
	"github.com/mem9-ai/drive9/pkg/inofs/internal/diskutil"
)

type countingFS struct {
	inofs.BaseFS
	mem *inofs.MemFS

	lookups    atomic.Int64
	getAttrs   atomic.Int64
	readDirs   atomic.Int64
	readAts    atomic.Int64
	batchReads atomic.Int64

	onLookup      func(ctx context.Context, parent uint64, name string)
	onReadAt      func(ctx context.Context, ino uint64, off int64)
	onAfterReadAt func(ctx context.Context, ino uint64, off int64, n int, err error)
}

func newCountingFS() *countingFS {
	mem := inofs.NewMemFS()
	return &countingFS{BaseFS: inofs.BaseFS{Inner: mem}, mem: mem}
}

func (c *countingFS) Lookup(ctx context.Context, parent uint64, name string) (inofs.Attr, error) {
	c.lookups.Add(1)
	if c.onLookup != nil {
		c.onLookup(ctx, parent, name)
	}
	return c.mem.Lookup(ctx, parent, name)
}

func (c *countingFS) GetAttr(ctx context.Context, ino uint64) (inofs.Attr, error) {
	c.getAttrs.Add(1)
	return c.mem.GetAttr(ctx, ino)
}

func (c *countingFS) ReadDir(ctx context.Context, ino uint64) ([]inofs.DirEntry, error) {
	c.readDirs.Add(1)
	return c.mem.ReadDir(ctx, ino)
}

func (c *countingFS) ReadAt(ctx context.Context, ino uint64, off int64, dst []byte) (int, error) {
	c.readAts.Add(1)
	if c.onReadAt != nil {
		c.onReadAt(ctx, ino, off)
	}
	n, err := c.mem.ReadAt(ctx, ino, off, dst)
	if c.onAfterReadAt != nil {
		c.onAfterReadAt(ctx, ino, off, n, err)
	}
	return n, err
}

func (c *countingFS) BatchRead(ctx context.Context, inos []uint64) (map[uint64][]byte, error) {
	c.batchReads.Add(1)
	return c.mem.BatchRead(ctx, inos)
}

func TestPublishedRootProbeTTLAndInvalidation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		backend := newCountingFS()
		c := New(backend, Config{Exclusive: true, AttrTTL: time.Minute})
		defer func() { _ = c.Stop(context.Background()) }()
		root := inofs.Attr{Ino: inofs.RootIno, Kind: inofs.KindDir, Mode: 0o751, Revision: 1}
		start := time.Now()
		time.Sleep(40 * time.Second)
		c.SeedPublishedRoot(root, start)
		got, err := c.GetAttr(t.Context(), inofs.RootIno)
		if err != nil || got != root || backend.getAttrs.Load() != 0 {
			t.Fatalf("cached probe = %+v, %v, fetches=%d", got, err, backend.getAttrs.Load())
		}
		time.Sleep(21 * time.Second)
		if _, err := c.GetAttr(t.Context(), inofs.RootIno); err != nil || backend.getAttrs.Load() != 1 {
			t.Fatalf("expired probe: err=%v fetches=%d", err, backend.getAttrs.Load())
		}
		c.SeedPublishedRoot(root, time.Now())
		c.onEvent(inofs.CacheEvent{Kind: inofs.EventAttrChanged, Ino: inofs.RootIno})
		if _, err := c.GetAttr(t.Context(), inofs.RootIno); err != nil || backend.getAttrs.Load() != 2 {
			t.Fatalf("invalidated probe: err=%v fetches=%d", err, backend.getAttrs.Load())
		}

		disabled := New(backend, Config{Exclusive: true, AttrTTL: -1})
		defer func() { _ = disabled.Stop(context.Background()) }()
		disabled.SeedPublishedRoot(root, time.Now())
		if _, err := disabled.GetAttr(t.Context(), inofs.RootIno); err != nil || backend.getAttrs.Load() != 3 {
			t.Fatalf("disabled cache: err=%v fetches=%d", err, backend.getAttrs.Load())
		}
	})
}

func TestCacheMetaDentryAndExclusiveLockFiles(t *testing.T) {
	ctx := context.Background()
	backend := newCountingFS()
	attr, f, err := backend.mem.Create(ctx, inofs.RootIno, "a.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	_ = f.Release(ctx)

	// Shared mode: caches positive & regular negative lookups, but skips negative lock files.
	shared := New(backend, Config{Exclusive: false})
	t.Cleanup(func() { _ = shared.Stop(ctx) })

	got, err := shared.Lookup(ctx, inofs.RootIno, "a.txt")
	if err != nil || got.Ino != attr.Ino {
		t.Fatalf("first lookup: attr=%+v err=%v", got, err)
	}
	got, err = shared.Lookup(ctx, inofs.RootIno, "a.txt")
	if err != nil || got.Ino != attr.Ino {
		t.Fatalf("cached lookup: attr=%+v err=%v", got, err)
	}
	if backend.lookups.Load() != 1 {
		t.Fatalf("expected 1 backend lookup, got %d", backend.lookups.Load())
	}

	// Regular negative lookup cached.
	if _, err := shared.Lookup(ctx, inofs.RootIno, "missing.txt"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("missing lookup: %v", err)
	}
	if _, err := shared.Lookup(ctx, inofs.RootIno, "missing.txt"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("cached missing lookup: %v", err)
	}
	if backend.lookups.Load() != 2 {
		t.Fatalf("expected 2 backend lookups after negative hit, got %d", backend.lookups.Load())
	}

	// Lock-file negative lookup NOT cached in shared mode.
	for range 2 {
		if _, err := shared.Lookup(ctx, inofs.RootIno, "index.lock"); !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("lock lookup: %v", err)
		}
	}
	if backend.lookups.Load() != 4 {
		t.Fatalf("expected lock file miss not cached in shared mode (4 lookups), got %d", backend.lookups.Load())
	}

	// Exclusive mode: DOES cache lock-file misses.
	exclBackend := newCountingFS()
	excl := New(exclBackend, Config{Exclusive: true})
	t.Cleanup(func() { _ = excl.Stop(ctx) })

	for range 2 {
		if _, err := excl.Lookup(ctx, inofs.RootIno, "index.lock"); !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("exclusive lock lookup: %v", err)
		}
	}
	if exclBackend.lookups.Load() != 1 {
		t.Fatalf("expected lock file miss cached in exclusive mode (1 lookup), got %d", exclBackend.lookups.Load())
	}
}

func TestCacheGenerationFenceBlocksStaleInflightResponse(t *testing.T) {
	ctx := context.Background()
	backend := newCountingFS()
	attr, f, err := backend.mem.Create(ctx, inofs.RootIno, "race.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := f.WriteAt(ctx, 0, []byte("v1")); err != nil {
		t.Fatalf("write v1: %v", err)
	}
	_ = f.Release(ctx)

	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	backend.onReadAt = func(_ context.Context, _ uint64, _ int64) {
		once.Do(func() {
			close(entered)
			<-release
		})
	}

	cfs := New(backend, Config{BlockSize: 4096, ReadaheadBlocks: -1})
	t.Cleanup(func() { _ = cfs.Stop(ctx) })

	done := make(chan []byte, 1)
	go func() {
		buf := make([]byte, 16)
		n, _ := cfs.ReadAt(ctx, attr.Ino, 0, buf)
		done <- buf[:n]
	}()

	<-entered
	// Mutate backend directly and publish EventResetAll while the read is in flight.
	if _, err := backend.mem.WriteAt(ctx, attr.Ino, 0, []byte("v2")); err != nil {
		t.Fatalf("write v2: %v", err)
	}
	backend.mem.EventHub().Publish(inofs.CacheEvent{Kind: inofs.EventResetAll})
	close(release)

	<-done

	// Subsequent read MUST NOT see stale "v1" from cache; it must fetch "v2".
	buf := make([]byte, 16)
	n, err := cfs.ReadAt(ctx, attr.Ino, 0, buf)
	if err != nil {
		t.Fatalf("post-reset read: %v", err)
	}
	if string(buf[:n]) != "v2" {
		t.Fatalf("stale data installed across reset: got %q, want v2", string(buf[:n]))
	}
}

func TestCacheEventInvalidationsByInode(t *testing.T) {
	ctx := context.Background()
	backend := newCountingFS()
	attr, f, err := backend.mem.Create(ctx, inofs.RootIno, "doc.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	_, _ = f.WriteAt(ctx, 0, []byte("alpha"))
	_ = f.Release(ctx)

	cfs := New(backend, Config{BlockSize: 4096, ReadaheadBlocks: -1})
	t.Cleanup(func() { _ = cfs.Stop(ctx) })

	// Warm attr, dentry, dir, and data caches.
	if _, err := cfs.ReadDir(ctx, inofs.RootIno); err != nil {
		t.Fatalf("readdir: %v", err)
	}
	buf := make([]byte, 16)
	n, err := cfs.ReadAt(ctx, attr.Ino, 0, buf)
	if err != nil || string(buf[:n]) != "alpha" {
		t.Fatalf("read warm: %q %v", buf[:n], err)
	}
	if backend.readAts.Load() != 1 {
		t.Fatalf("readAts = %d, want 1", backend.readAts.Load())
	}

	// EventDataChanged invalidates data & attr for the inode.
	_, _ = backend.mem.WriteAt(ctx, attr.Ino, 0, []byte("bravo"))
	backend.mem.EventHub().Publish(inofs.CacheEvent{Kind: inofs.EventDataChanged, Ino: attr.Ino})

	n, err = cfs.ReadAt(ctx, attr.Ino, 0, buf)
	if err != nil || string(buf[:n]) != "bravo" {
		t.Fatalf("post EventDataChanged read: %q %v", buf[:n], err)
	}

	// EventInodeRemoved clears dentry + dir cache + inode data.
	_ = backend.mem.Unlink(ctx, inofs.RootIno, "doc.txt")
	backend.mem.EventHub().Publish(inofs.CacheEvent{
		Kind:      inofs.EventInodeRemoved,
		Ino:       attr.Ino,
		ParentIno: inofs.RootIno,
		Name:      "doc.txt",
	})
	if _, err := cfs.Lookup(ctx, inofs.RootIno, "doc.txt"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("post EventInodeRemoved lookup: got %v, want ErrNotFound", err)
	}
}

func TestCacheMemoryBudgetDiskL2AndPrefetch(t *testing.T) {
	ctx := context.Background()
	backend := newCountingFS()
	diskDir := t.TempDir()
	budget := membudget.New(32*1024, membudget.ModeEnforce, nil)

	// Create 3 small files for ReadDir prefetch and 1 multi-block file for sequential readahead + disk L2.
	for _, name := range []string{"s1", "s2", "s3"} {
		_, f, err := backend.mem.Create(ctx, inofs.RootIno, name, 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("create %s: %v", name, err)
		}
		_, _ = f.WriteAt(ctx, 0, []byte("small-"+name))
		_ = f.Release(ctx)
	}
	bigAttr, bf, err := backend.mem.Create(ctx, inofs.RootIno, "big.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create big: %v", err)
	}
	bigPayload := bytes.Repeat([]byte("ABCD"), 4*1024) // 16 KiB = 4 x 4 KiB blocks
	_, _ = bf.WriteAt(ctx, 0, bigPayload)
	_ = bf.Release(ctx)

	cfs := New(backend, Config{
		BlockSize:          4096,
		MaxDataBytes:       64 * 1024,
		DiskCacheDir:       diskDir,
		DiskCacheMaxBytes:  1024 * 1024,
		DiskCacheFreeRatio: -1,
		Budget:             budget,
		ReadaheadBlocks:    2,
	})
	t.Cleanup(func() { _ = cfs.Stop(ctx) })

	// ReadDir triggers background BatchRead prefetch of s1..s3.
	entries, err := cfs.ReadDir(ctx, inofs.RootIno)
	if err != nil || len(entries) != 4 {
		t.Fatalf("readdir: len=%d err=%v", len(entries), err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for backend.batchReads.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if backend.batchReads.Load() == 0 {
		t.Fatalf("expected ReadDir BatchRead prefetch to fire")
	}

	// Sequential reads on big.bin populate L1 + L2 disk cache and trigger readahead.
	buf := make([]byte, 4096)
	for blk := range 4 {
		n, err := cfs.ReadAt(ctx, bigAttr.Ino, int64(blk*4096), buf)
		if err != nil || n != 4096 {
			t.Fatalf("read block %d: n=%d err=%v", blk, n, err)
		}
		if !bytes.Equal(buf, bigPayload[blk*4096:(blk+1)*4096]) {
			t.Fatalf("block %d content mismatch", blk)
		}
	}
	if budget.UsedBy(membudget.ClassReadCache) == 0 {
		t.Fatalf("expected read cache bytes charged to budget")
	}

	// Acquire from another class forces read-cache reclaimer to free memory!
	if err := budget.Acquire(membudget.ClassWriteBuffer, 28*1024); err != nil {
		t.Fatalf("budget acquire should reclaim read cache: %v", err)
	}
	budget.Release(membudget.ClassWriteBuffer, 28*1024)

	// ResetAll clears L1, but revision-keyed L2 disk cache serves big.bin without hitting backend.ReadAt!
	backend.mem.EventHub().Publish(inofs.CacheEvent{Kind: inofs.EventResetAll})
	// Refresh attr so known revision is populated before reading from L2.
	if _, err := cfs.GetAttr(ctx, bigAttr.Ino); err != nil {
		t.Fatalf("getattr after reset: %v", err)
	}
	readsBefore := backend.readAts.Load()
	n, err := cfs.ReadAt(ctx, bigAttr.Ino, 0, buf)
	if err != nil || n != 4096 || !bytes.Equal(buf, bigPayload[:4096]) {
		t.Fatalf("L2 read mismatch: n=%d err=%v", n, err)
	}
	if backend.readAts.Load() != readsBefore {
		t.Fatalf("expected L2 disk cache hit after ResetAll, backend reads went %d -> %d", readsBefore, backend.readAts.Load())
	}

	// Stop releases all charged read-cache budget bytes cleanly.
	if err := cfs.Stop(ctx); err != nil {
		t.Fatalf("stop: %v", err)
	}
	if got := budget.UsedBy(membudget.ClassReadCache); got != 0 {
		t.Fatalf("leaked read cache budget after Stop: %d", got)
	}
}

func recordMaxAtomic(maxVal *atomic.Int64, cur int64) {
	for {
		prev := maxVal.Load()
		if cur <= prev {
			return
		}
		if maxVal.CompareAndSwap(prev, cur) {
			return
		}
	}
}

func makePatternPayload(n int) []byte {
	out := make([]byte, n)
	for i := range out {
		out[i] = byte((i*31 + i/4096*7 + 13) & 0xff)
	}
	return out
}

func listDiskBlockFiles(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("readdir %s: %v", dir, err)
	}
	var names []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".blk") {
			names = append(names, e.Name())
		}
	}
	return names
}

func TestCacheParallelMultiBlockFetch(t *testing.T) {
	ctx := context.Background()
	backend := newCountingFS()
	payload := makePatternPayload(20 * 1024) // 5 x 4 KiB blocks
	attr, f, err := backend.mem.Create(ctx, inofs.RootIno, "multi.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := f.WriteAt(ctx, 0, payload); err != nil {
		t.Fatalf("write: %v", err)
	}
	_ = f.Release(ctx)

	var inFlight atomic.Int64
	var maxConcurrent atomic.Int64
	backend.onReadAt = func(_ context.Context, _ uint64, _ int64) {
		cur := inFlight.Add(1)
		recordMaxAtomic(&maxConcurrent, cur)
		time.Sleep(25 * time.Millisecond)
		inFlight.Add(-1)
	}

	cfs := New(backend, Config{
		BlockSize:               4096,
		MaxDataBytes:            64 * 1024,
		ParallelReadConcurrency: 4,
		ReadaheadBlocks:         -1,
	})
	t.Cleanup(func() { _ = cfs.Stop(ctx) })

	// Single aligned ReadAt spanning 4 blocks must fetch concurrently and assemble exact bytes.
	dst := make([]byte, 4*4096)
	n, err := cfs.ReadAt(ctx, attr.Ino, 0, dst)
	if err != nil || n != len(dst) {
		t.Fatalf("parallel ReadAt: n=%d err=%v", n, err)
	}
	if !bytes.Equal(dst, payload[:len(dst)]) {
		t.Fatalf("parallel ReadAt byte mismatch")
	}
	if got := maxConcurrent.Load(); got < 2 || got > 4 {
		t.Fatalf("maxConcurrent = %d, want in [2, 4]", got)
	}
	if got := backend.readAts.Load(); got != 4 {
		t.Fatalf("backend readAts = %d, want 4", got)
	}

	// Unaligned ReadAt spanning blocks 1..4: blocks 1..3 hit L1, block 4 misses and assembles cleanly.
	unalignedOff := int64(4096 + 1234)
	unalignedLen := 3*4096 + 500
	unaligned := make([]byte, unalignedLen)
	n, err = cfs.ReadAt(ctx, attr.Ino, unalignedOff, unaligned)
	if err != nil || n != unalignedLen {
		t.Fatalf("unaligned ReadAt: n=%d err=%v", n, err)
	}
	if !bytes.Equal(unaligned, payload[unalignedOff:unalignedOff+int64(unalignedLen)]) {
		t.Fatalf("unaligned ReadAt byte mismatch across block boundaries")
	}
	if got := backend.readAts.Load(); got != 5 {
		t.Fatalf("backend readAts after mixed hit/miss = %d, want 5", got)
	}

	// Sequential mode (ParallelReadConcurrency < 0) fetches strictly one block at a time.
	seqBackend := newCountingFS()
	seqAttr, sf, err := seqBackend.mem.Create(ctx, inofs.RootIno, "seq.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create seq: %v", err)
	}
	_, _ = sf.WriteAt(ctx, 0, payload[:4*4096])
	_ = sf.Release(ctx)

	var seqInFlight atomic.Int64
	var seqMax atomic.Int64
	seqBackend.onReadAt = func(_ context.Context, _ uint64, _ int64) {
		cur := seqInFlight.Add(1)
		recordMaxAtomic(&seqMax, cur)
		time.Sleep(10 * time.Millisecond)
		seqInFlight.Add(-1)
	}
	seqFS := New(seqBackend, Config{
		BlockSize:               4096,
		MaxDataBytes:            64 * 1024,
		ParallelReadConcurrency: -1,
		ReadaheadBlocks:         -1,
	})
	t.Cleanup(func() { _ = seqFS.Stop(ctx) })

	seqDst := make([]byte, 4*4096)
	n, err = seqFS.ReadAt(ctx, seqAttr.Ino, 0, seqDst)
	if err != nil || n != len(seqDst) || !bytes.Equal(seqDst, payload[:len(seqDst)]) {
		t.Fatalf("sequential ReadAt: n=%d err=%v", n, err)
	}
	if got := seqMax.Load(); got != 1 {
		t.Fatalf("sequential maxConcurrent = %d, want 1", got)
	}
}

func TestCacheParallelSingleflightDedupAndFence(t *testing.T) {
	ctx := context.Background()
	backend := newCountingFS()
	payload := makePatternPayload(4 * 4096)
	attr, f, err := backend.mem.Create(ctx, inofs.RootIno, "dedup.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	_, _ = f.WriteAt(ctx, 0, payload)
	_ = f.Release(ctx)

	var inFlight atomic.Int64
	var maxConcurrent atomic.Int64
	backend.onReadAt = func(_ context.Context, _ uint64, _ int64) {
		cur := inFlight.Add(1)
		recordMaxAtomic(&maxConcurrent, cur)
		time.Sleep(25 * time.Millisecond)
		inFlight.Add(-1)
	}

	cfs := New(backend, Config{
		BlockSize:               4096,
		MaxDataBytes:            64 * 1024,
		ParallelReadConcurrency: 4,
		ReadaheadBlocks:         -1,
	})
	t.Cleanup(func() { _ = cfs.Stop(ctx) })

	const readers = 6
	start := make(chan struct{})
	errCh := make(chan error, readers)
	var wg sync.WaitGroup
	wg.Add(readers)
	for range readers {
		go func() {
			defer wg.Done()
			<-start
			buf := make([]byte, len(payload))
			n, rerr := cfs.ReadAt(ctx, attr.Ino, 0, buf)
			if rerr != nil {
				errCh <- rerr
				return
			}
			if n != len(payload) || !bytes.Equal(buf, payload) {
				errCh <- errors.New("payload mismatch under concurrent parallel reads")
			}
		}()
	}
	close(start)
	wg.Wait()
	close(errCh)
	for rerr := range errCh {
		t.Fatalf("concurrent parallel ReadAt error: %v", rerr)
	}

	if got := backend.readAts.Load(); got != 4 {
		t.Fatalf("expected singleflight dedup to issue 4 backend reads across %d readers, got %d", readers, got)
	}
	if got := maxConcurrent.Load(); got < 2 || got > 4 {
		t.Fatalf("maxConcurrent = %d, want in [2, 4]", got)
	}

	// Verify generation fencing still rejects stale blocks fetched in parallel.
	fenceBackend := newCountingFS()
	v1 := bytes.Repeat([]byte("A"), 2*4096)
	v2 := bytes.Repeat([]byte("B"), 2*4096)
	fAttr, ff, err := fenceBackend.mem.Create(ctx, inofs.RootIno, "fence.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create fence: %v", err)
	}
	_, _ = ff.WriteAt(ctx, 0, v1)
	_ = ff.Release(ctx)

	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	fenceBackend.onReadAt = func(_ context.Context, _ uint64, _ int64) {
		once.Do(func() { close(entered) })
		<-release
	}
	fenceFS := New(fenceBackend, Config{
		BlockSize:               4096,
		MaxDataBytes:            64 * 1024,
		ParallelReadConcurrency: 4,
		ReadaheadBlocks:         -1,
	})
	t.Cleanup(func() { _ = fenceFS.Stop(ctx) })

	done := make(chan struct{})
	go func() {
		defer close(done)
		buf := make([]byte, len(v1))
		_, _ = fenceFS.ReadAt(ctx, fAttr.Ino, 0, buf)
	}()

	<-entered
	if _, err := fenceBackend.mem.WriteAt(ctx, fAttr.Ino, 0, v2); err != nil {
		t.Fatalf("write v2: %v", err)
	}
	fenceBackend.mem.EventHub().Publish(inofs.CacheEvent{Kind: inofs.EventResetAll})
	close(release)
	<-done

	gotBuf := make([]byte, len(v2))
	n, err := fenceFS.ReadAt(ctx, fAttr.Ino, 0, gotBuf)
	if err != nil || n != len(v2) || !bytes.Equal(gotBuf, v2) {
		t.Fatalf("post-reset parallel read returned stale bytes: n=%d err=%v", n, err)
	}
}

func TestCacheDiskFreeRatioGuard(t *testing.T) {
	ctx := context.Background()
	backend := newCountingFS()
	payload := makePatternPayload(4 * 4096)
	attr, f, err := backend.mem.Create(ctx, inofs.RootIno, "disk.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	_, _ = f.WriteAt(ctx, 0, payload)
	_ = f.Release(ctx)

	// Sanity check real platform statfs/GetDiskFreeSpaceEx implementation.
	if ratio, ok := diskutil.FreeRatio(t.TempDir()); !ok || ratio < 0 || ratio > 1 {
		t.Fatalf("diskutil.FreeRatio(TempDir) = (%f, %v), want ok=true and ratio in [0, 1]", ratio, ok)
	}

	var ratioBits atomic.Uint64
	ratioBits.Store(math.Float64bits(0.50))
	origFn := diskFreeRatioFn
	diskFreeRatioFn = func(string) (float64, bool) {
		return math.Float64frombits(ratioBits.Load()), true
	}
	t.Cleanup(func() { diskFreeRatioFn = origFn })

	diskDir := t.TempDir()
	cfs := New(backend, Config{
		BlockSize:               4096,
		MaxDataBytes:            64 * 1024,
		DiskCacheDir:            diskDir,
		DiskCacheMaxBytes:       1024 * 1024,
		ParallelReadConcurrency: 1,
		ReadaheadBlocks:         -1,
	})
	t.Cleanup(func() { _ = cfs.Stop(ctx) })

	// Populate known revision so L2 disk cache admits blocks.
	if _, err := cfs.GetAttr(ctx, attr.Ino); err != nil {
		t.Fatalf("getattr: %v", err)
	}

	// Read blocks 0 and 1 while host free ratio is healthy (0.50 >= default 0.10).
	buf := make([]byte, 4096)
	for blk := range 2 {
		n, err := cfs.ReadAt(ctx, attr.Ino, int64(blk*4096), buf)
		if err != nil || n != 4096 || !bytes.Equal(buf, payload[blk*4096:(blk+1)*4096]) {
			t.Fatalf("healthy read block %d: n=%d err=%v", blk, n, err)
		}
	}
	if files := listDiskBlockFiles(t, diskDir); len(files) != 2 {
		t.Fatalf("expected 2 L2 disk block files before pressure, got %d (%v)", len(files), files)
	}

	// Drop host free ratio to 0.05 (below default 0.10): L2 must proactively evict
	// existing files and skip writing block 2, while ReadAt still returns exact bytes!
	ratioBits.Store(math.Float64bits(0.05))
	n, err := cfs.ReadAt(ctx, attr.Ino, 2*4096, buf)
	if err != nil || n != 4096 || !bytes.Equal(buf, payload[2*4096:3*4096]) {
		t.Fatalf("low-disk ReadAt failed: n=%d err=%v", n, err)
	}
	if files := listDiskBlockFiles(t, diskDir); len(files) != 0 {
		t.Fatalf("expected L2 disk cache to evict existing files and skip new write under low free ratio, got %d (%v)", len(files), files)
	}

	// Recover host free ratio to 0.50: L2 resumes writing new blocks cleanly.
	ratioBits.Store(math.Float64bits(0.50))
	n, err = cfs.ReadAt(ctx, attr.Ino, 3*4096, buf)
	if err != nil || n != 4096 || !bytes.Equal(buf, payload[3*4096:4*4096]) {
		t.Fatalf("recovered ReadAt failed: n=%d err=%v", n, err)
	}
	if files := listDiskBlockFiles(t, diskDir); len(files) != 1 {
		t.Fatalf("expected L2 disk cache to resume caching after recovery, got %d (%v)", len(files), files)
	}

	// Partial recovery: evicting only the oldest block brings free ratio back above threshold.
	partialDir := t.TempDir()
	var partialEvicts atomic.Int32
	diskFreeRatioFn = func(string) (float64, bool) {
		r := math.Float64frombits(ratioBits.Load())
		if r < 0.10 {
			if partialEvicts.Add(1) >= 2 {
				return 0.15, true
			}
			return 0.05, true
		}
		return r, true
	}
	partialFS := New(backend, Config{
		BlockSize:               4096,
		MaxDataBytes:            64 * 1024,
		DiskCacheDir:            partialDir,
		DiskCacheMaxBytes:       1024 * 1024,
		ParallelReadConcurrency: 1,
		ReadaheadBlocks:         -1,
	})
	t.Cleanup(func() { _ = partialFS.Stop(ctx) })
	curAttr, err := partialFS.GetAttr(ctx, attr.Ino)
	if err != nil {
		t.Fatalf("partial getattr: %v", err)
	}
	for blk := range 2 {
		if _, err := partialFS.ReadAt(ctx, attr.Ino, int64(blk*4096), buf); err != nil {
			t.Fatalf("partial warm block %d: %v", blk, err)
		}
	}
	ratioBits.Store(math.Float64bits(0.05))
	if _, err := partialFS.ReadAt(ctx, attr.Ino, 2*4096, buf); err != nil {
		t.Fatalf("partial low-disk read: %v", err)
	}
	remFiles := listDiskBlockFiles(t, partialDir)
	wantKey, ok := partialFS.data.disk.resolveKey(curAttr.Ino)
	if !ok {
		t.Fatalf("resolveKey(%d) failed", curAttr.Ino)
	}
	wantFile := diskFileName(wantKey, partialFS.data.blockSize(), curAttr.Revision, 1)
	if len(remFiles) != 1 || remFiles[0] != wantFile {
		t.Fatalf("expected oldest block 0 evicted and newer block 1 preserved (%s), got %v", wantFile, remFiles)
	}

	// Disabled guard (DiskCacheFreeRatio < 0) ignores low host free space.
	disabledDir := t.TempDir()
	diskFreeRatioFn = func(string) (float64, bool) { return 0.01, true }
	disabledFS := New(backend, Config{
		BlockSize:               4096,
		MaxDataBytes:            64 * 1024,
		DiskCacheDir:            disabledDir,
		DiskCacheMaxBytes:       1024 * 1024,
		DiskCacheFreeRatio:      -1,
		ParallelReadConcurrency: 1,
		ReadaheadBlocks:         -1,
	})
	t.Cleanup(func() { _ = disabledFS.Stop(ctx) })
	if _, err := disabledFS.GetAttr(ctx, attr.Ino); err != nil {
		t.Fatalf("disabled getattr: %v", err)
	}
	if _, err := disabledFS.ReadAt(ctx, attr.Ino, 0, buf); err != nil {
		t.Fatalf("disabled read: %v", err)
	}
	if files := listDiskBlockFiles(t, disabledDir); len(files) != 1 {
		t.Fatalf("expected DiskCacheFreeRatio < 0 to disable guard and write block, got %v", files)
	}
}

func TestCacheDataTTLNoExpiryAndPositiveTTL(t *testing.T) {
	ctx := context.Background()
	backend := newCountingFS()
	attr, f, err := backend.mem.Create(ctx, inofs.RootIno, "ttl.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	_, _ = f.WriteAt(ctx, 0, []byte("initial"))
	_ = f.Release(ctx)

	// Negative DataTTL must remain negative even in Exclusive mode and never expire by time.
	noExp := New(backend, Config{
		BlockSize:       4096,
		DataTTL:         -time.Nanosecond,
		Exclusive:       true,
		ReadaheadBlocks: -1,
	})
	t.Cleanup(func() { _ = noExp.Stop(ctx) })
	if noExp.cfg.DataTTL >= 0 {
		t.Fatalf("DataTTL < 0 overwritten by defaults: got %v", noExp.cfg.DataTTL)
	}

	buf := make([]byte, 32)
	n, err := noExp.ReadAt(ctx, attr.Ino, 0, buf)
	if err != nil || string(buf[:n]) != "initial" {
		t.Fatalf("no-expiry read: %q %v", buf[:n], err)
	}
	if got, hit, stale := noExp.data.get(attr.Ino, 0, attr.Revision, time.Now().Add(24*time.Hour)); !hit || stale || string(got) != "initial" {
		t.Fatalf("expected non-expiring block to hit 24h in future: hit=%v stale=%v data=%q", hit, stale, got)
	}

	// Revision / event invalidation still clears non-expiring data blocks.
	_, _ = backend.mem.WriteAt(ctx, attr.Ino, 0, []byte("updated"))
	noExp.onEvent(inofs.CacheEvent{Kind: inofs.EventDataChanged, Ino: attr.Ino})
	n, err = noExp.ReadAt(ctx, attr.Ino, 0, buf)
	if err != nil || string(buf[:n]) != "updated" {
		t.Fatalf("post-event read on DataTTL < 0: %q %v", buf[:n], err)
	}

	// Positive DataTTL expires cached blocks once the TTL elapses.
	ttlBackend := newCountingFS()
	ttlAttr, tf, err := ttlBackend.mem.Create(ctx, inofs.RootIno, "short.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create short: %v", err)
	}
	_, _ = tf.WriteAt(ctx, 0, []byte("short-lived"))
	_ = tf.Release(ctx)

	shortTTL := New(ttlBackend, Config{
		BlockSize:       4096,
		DataTTL:         25 * time.Millisecond,
		ReadaheadBlocks: -1,
	})
	t.Cleanup(func() { _ = shortTTL.Stop(ctx) })

	if _, err := shortTTL.ReadAt(ctx, ttlAttr.Ino, 0, buf); err != nil {
		t.Fatalf("short ttl read 1: %v", err)
	}
	if _, err := shortTTL.ReadAt(ctx, ttlAttr.Ino, 0, buf); err != nil {
		t.Fatalf("short ttl read 2: %v", err)
	}
	if ttlBackend.readAts.Load() != 1 {
		t.Fatalf("expected L1 hit before DataTTL expiry, got %d backend reads", ttlBackend.readAts.Load())
	}
	time.Sleep(45 * time.Millisecond)
	if _, err := shortTTL.ReadAt(ctx, ttlAttr.Ino, 0, buf); err != nil {
		t.Fatalf("short ttl read 3: %v", err)
	}
	if ttlBackend.readAts.Load() != 2 {
		t.Fatalf("expected L1 miss after DataTTL expiry, got %d backend reads", ttlBackend.readAts.Load())
	}
}

func TestCacheMaxFileSizeAndScanResistance(t *testing.T) {
	ctx := context.Background()

	// Case 1: MaxFileSize > 0 skips L1 admission for larger files while still
	// serving them via parallel multi-block fetch without evicting hot small files.
	backend := newCountingFS()
	smallPayload := bytes.Repeat([]byte("S"), 4096)
	largePayload := makePatternPayload(4 * 4096)
	smallAttr, sf, err := backend.mem.Create(ctx, inofs.RootIno, "small.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create small: %v", err)
	}
	_, _ = sf.WriteAt(ctx, 0, smallPayload)
	_ = sf.Release(ctx)

	largeAttr, lf, err := backend.mem.Create(ctx, inofs.RootIno, "large.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create large: %v", err)
	}
	_, _ = lf.WriteAt(ctx, 0, largePayload)
	_ = lf.Release(ctx)

	var inFlight atomic.Int64
	var maxConcurrent atomic.Int64
	backend.onReadAt = func(_ context.Context, ino uint64, _ int64) {
		if ino == largeAttr.Ino {
			cur := inFlight.Add(1)
			recordMaxAtomic(&maxConcurrent, cur)
			time.Sleep(20 * time.Millisecond)
			inFlight.Add(-1)
		}
	}

	cfs := New(backend, Config{
		BlockSize:               4096,
		MaxDataBytes:            16 * 1024,
		MaxFileSize:             8 * 1024,
		ParallelReadConcurrency: 4,
		ReadaheadBlocks:         -1,
	})
	t.Cleanup(func() { _ = cfs.Stop(ctx) })

	if _, err := cfs.GetAttr(ctx, smallAttr.Ino); err != nil {
		t.Fatalf("getattr small: %v", err)
	}
	if _, err := cfs.GetAttr(ctx, largeAttr.Ino); err != nil {
		t.Fatalf("getattr large: %v", err)
	}

	smallBuf := make([]byte, 4096)
	if n, err := cfs.ReadAt(ctx, smallAttr.Ino, 0, smallBuf); err != nil || n != 4096 || !bytes.Equal(smallBuf, smallPayload) {
		t.Fatalf("read small: n=%d err=%v", n, err)
	}
	largeBuf := make([]byte, len(largePayload))
	if n, err := cfs.ReadAt(ctx, largeAttr.Ino, 0, largeBuf); err != nil || n != len(largePayload) || !bytes.Equal(largeBuf, largePayload) {
		t.Fatalf("read large: n=%d err=%v", n, err)
	}
	if got := maxConcurrent.Load(); got < 2 {
		t.Fatalf("expected large file > MaxFileSize to still fetch in parallel, maxConcurrent=%d", got)
	}
	if cfs.data.hasBlock(largeAttr.Ino, 0) {
		t.Fatalf("expected file > MaxFileSize to skip L1 admission")
	}
	if !cfs.data.hasBlock(smallAttr.Ino, 0) {
		t.Fatalf("expected hot small file to stay cached in L1")
	}

	// Case 2: MaxFileSize == 0 (default) caches all file sizes while preventing a
	// sequential scan of one large file from thrashing hot small files out of L1.
	scanBackend := newCountingFS()
	hotInos := make([]uint64, 3)
	for i := range hotInos {
		a, hf, herr := scanBackend.mem.Create(ctx, inofs.RootIno, "hot-"+string(rune('a'+i)), 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if herr != nil {
			t.Fatalf("create hot %d: %v", i, herr)
		}
		_, _ = hf.WriteAt(ctx, 0, bytes.Repeat([]byte{byte('a' + i)}, 4096))
		_ = hf.Release(ctx)
		hotInos[i] = a.Ino
	}
	scanAttr, scf, err := scanBackend.mem.Create(ctx, inofs.RootIno, "scan.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create scan: %v", err)
	}
	scanPayload := makePatternPayload(8 * 4096)
	_, _ = scf.WriteAt(ctx, 0, scanPayload)
	_ = scf.Release(ctx)

	scanFS := New(scanBackend, Config{
		BlockSize:               4096,
		MaxDataBytes:            16 * 1024, // 4 blocks total; per-inode cap = 4 KiB
		ParallelReadConcurrency: 1,
		ReadaheadBlocks:         -1,
	})
	t.Cleanup(func() { _ = scanFS.Stop(ctx) })

	blkBuf := make([]byte, 4096)
	for _, ino := range hotInos {
		if _, err := scanFS.ReadAt(ctx, ino, 0, blkBuf); err != nil {
			t.Fatalf("warm hot %d: %v", ino, err)
		}
	}
	for blk := range 8 {
		n, err := scanFS.ReadAt(ctx, scanAttr.Ino, int64(blk*4096), blkBuf)
		if err != nil || n != 4096 || !bytes.Equal(blkBuf, scanPayload[blk*4096:(blk+1)*4096]) {
			t.Fatalf("scan block %d: n=%d err=%v", blk, n, err)
		}
	}
	for _, ino := range hotInos {
		if !scanFS.data.hasBlock(ino, 0) {
			t.Fatalf("hot small file %d was thrashed out of L1 by large sequential scan", ino)
		}
	}
}

func TestCacheUnlinkAndRenameInvalidateAttrAfterEntryTTLExpiry(t *testing.T) {
	ctx := context.Background()
	backend := newCountingFS()
	cfs := New(backend, Config{
		AttrTTL:         5 * time.Second,
		EntryTTL:        20 * time.Millisecond,
		NegativeTTL:     20 * time.Millisecond,
		ReadaheadBlocks: -1,
	})
	t.Cleanup(func() { _ = cfs.Stop(ctx) })

	// Create dst + dstlnk (nlink=2), let EntryTTL expire while AttrTTL stays fresh.
	dst, f, err := cfs.Create(ctx, inofs.RootIno, "dst", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create dst: %v", err)
	}
	_ = f.Release(ctx)
	if _, err := cfs.Link(ctx, dst.Ino, inofs.RootIno, "dstlnk"); err != nil {
		t.Fatalf("link dstlnk: %v", err)
	}
	src, fs, err := cfs.Create(ctx, inofs.RootIno, "src", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create src: %v", err)
	}
	_ = fs.Release(ctx)
	_ = src

	// Wait past EntryTTL while AttrTTL (5s) is still fresh!
	time.Sleep(35 * time.Millisecond)

	// Rename src over dst must still invalidate dst's cached Attr (nlink 2 -> 1).
	if err := cfs.Rename(ctx, inofs.RootIno, "src", inofs.RootIno, "dst", 0); err != nil {
		t.Fatalf("rename src->dst: %v", err)
	}
	got, err := cfs.GetAttr(ctx, dst.Ino)
	if err != nil || got.Nlink != 1 {
		t.Fatalf("after rename over hardlink past EntryTTL: nlink=%d err=%v, want 1", got.Nlink, err)
	}

	// Same check for Unlink after EntryTTL expiry.
	if _, err := cfs.Link(ctx, dst.Ino, inofs.RootIno, "dstlnk2"); err != nil {
		t.Fatalf("link dstlnk2: %v", err)
	}
	time.Sleep(35 * time.Millisecond)
	if err := cfs.Unlink(ctx, inofs.RootIno, "dstlnk2"); err != nil {
		t.Fatalf("unlink dstlnk2: %v", err)
	}
	got2, err := cfs.GetAttr(ctx, dst.Ino)
	if err != nil || got2.Nlink != 1 {
		t.Fatalf("after unlink hardlink past EntryTTL: nlink=%d err=%v, want 1", got2.Nlink, err)
	}
}

/* Cross-Mount L2 Disk Cache Key Stability Tests */

type staticDiskNode struct {
	nodeID string
	rev    int64
	data   []byte
}

type staticNodeFS struct {
	inofs.BaseFS

	mu      sync.RWMutex
	nodes   map[uint64]*staticDiskNode
	readAts atomic.Int64
}

func newStaticNodeFS() *staticNodeFS {
	return &staticNodeFS{nodes: make(map[uint64]*staticDiskNode)}
}

func (s *staticNodeFS) putNode(ino uint64, nodeID string, rev int64, data []byte) {
	s.mu.Lock()
	s.nodes[ino] = &staticDiskNode{nodeID: nodeID, rev: rev, data: append([]byte(nil), data...)}
	s.mu.Unlock()
}

func (s *staticNodeFS) GetAttr(_ context.Context, ino uint64) (inofs.Attr, error) {
	s.mu.RLock()
	n, ok := s.nodes[ino]
	s.mu.RUnlock()
	if !ok {
		return inofs.Attr{}, inofs.ErrNotFound
	}
	return inofs.Attr{
		Ino:      ino,
		Kind:     inofs.KindRegular,
		Mode:     0o644,
		Nlink:    1,
		Size:     int64(len(n.data)),
		Revision: n.rev,
	}, nil
}

func (s *staticNodeFS) ReadAt(_ context.Context, ino uint64, off int64, dst []byte) (int, error) {
	s.readAts.Add(1)
	s.mu.RLock()
	n, ok := s.nodes[ino]
	s.mu.RUnlock()
	if !ok {
		return 0, inofs.ErrNotFound
	}
	if off >= int64(len(n.data)) {
		return 0, nil
	}
	return copy(dst, n.data[off:]), nil
}

type resolvableStaticNodeFS struct {
	*staticNodeFS
}

var _ inofs.NodeIDResolver = (*resolvableStaticNodeFS)(nil)

func (r *resolvableStaticNodeFS) ResolveNodeID(ino uint64) (string, bool) {
	r.mu.RLock()
	n, ok := r.nodes[ino]
	r.mu.RUnlock()
	if !ok || n.nodeID == "" {
		return "", false
	}
	return n.nodeID, true
}

func (r *resolvableStaticNodeFS) InternNodeID(_ context.Context, nodeID string) (uint64, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	for ino, n := range r.nodes {
		if n.nodeID == nodeID {
			return ino, nil
		}
	}
	return 0, inofs.ErrNotFound
}

func TestCacheDiskL2CrossMountKeyStabilityAndBlockSizeIsolation(t *testing.T) {
	ctx := context.Background()
	sharedDir := t.TempDir()

	// Seed legacy volatile-ino file (b-*.blk) and stale session file (v2-s-*.blk)
	// before opening Mount 1 so we verify startup cleanup removes both.
	legacyFile := filepath.Join(sharedDir, "b-2-1-0.blk")
	staleSessFile := filepath.Join(sharedDir, "v2-s-deadbeef01234567-2-4096-1-0.blk")
	if err := os.WriteFile(legacyFile, []byte("POISON_LEGACY"), 0o600); err != nil {
		t.Fatalf("seed legacy file: %v", err)
	}
	if err := os.WriteFile(staleSessFile, []byte("POISON_SESSION"), 0o600); err != nil {
		t.Fatalf("seed stale session file: %v", err)
	}

	payloadA := append(bytes.Repeat([]byte("AAAA"), 1024), bytes.Repeat([]byte("aaaa"), 1024)...) // 8 KiB
	payloadB := bytes.Repeat([]byte("BBBB"), 1024)                                                // 4 KiB

	// Mount 1: nodeA assigned volatile local ino=2, rev=1.
	backend1 := &resolvableStaticNodeFS{staticNodeFS: newStaticNodeFS()}
	backend1.putNode(2, "nodeA-persistent-id", 1, payloadA)
	mount1 := New(backend1, Config{
		BlockSize:          4096,
		MaxDataBytes:       64 * 1024,
		DiskCacheDir:       sharedDir,
		DiskCacheMaxBytes:  1024 * 1024,
		DiskCacheFreeRatio: -1,
		ReadaheadBlocks:    -1,
	})
	t.Cleanup(func() { _ = mount1.Stop(ctx) })

	// Legacy b-*.blk and stale v2-s-*.blk must be removed on open.
	if _, err := os.Stat(legacyFile); !os.IsNotExist(err) {
		t.Fatalf("expected legacy b-*.blk removed on open, stat err=%v", err)
	}
	if _, err := os.Stat(staleSessFile); !os.IsNotExist(err) {
		t.Fatalf("expected stale v2-s-*.blk removed on open, stat err=%v", err)
	}

	if _, err := mount1.GetAttr(ctx, 2); err != nil {
		t.Fatalf("mount1 getattr: %v", err)
	}
	buf4k := make([]byte, 4096)
	if n, err := mount1.ReadAt(ctx, 2, 0, buf4k); err != nil || n != 4096 || !bytes.Equal(buf4k, payloadA[:4096]) {
		t.Fatalf("mount1 read nodeA: n=%d err=%v got=%q", n, err, buf4k[:min(n, 8)])
	}
	if backend1.readAts.Load() != 1 {
		t.Fatalf("mount1 readAts = %d, want 1", backend1.readAts.Load())
	}

	// Mount 2: nodeB ALSO assigned local ino=2, rev=1 on the SAME DiskCacheDir!
	backend2 := &resolvableStaticNodeFS{staticNodeFS: newStaticNodeFS()}
	backend2.putNode(2, "nodeB-persistent-id", 1, payloadB)
	mount2 := New(backend2, Config{
		BlockSize:          4096,
		MaxDataBytes:       64 * 1024,
		DiskCacheDir:       sharedDir,
		DiskCacheMaxBytes:  1024 * 1024,
		DiskCacheFreeRatio: -1,
		ReadaheadBlocks:    -1,
	})
	t.Cleanup(func() { _ = mount2.Stop(ctx) })

	if _, err := mount2.GetAttr(ctx, 2); err != nil {
		t.Fatalf("mount2 getattr: %v", err)
	}
	if n, err := mount2.ReadAt(ctx, 2, 0, buf4k); err != nil || n != 4096 || !bytes.Equal(buf4k, payloadB) {
		t.Fatalf("mount2 read nodeB collided with nodeA! n=%d err=%v got=%q", n, err, buf4k[:min(n, 8)])
	}
	if backend2.readAts.Load() != 1 {
		t.Fatalf("mount2 readAts = %d, want 1", backend2.readAts.Load())
	}

	// Reset L1 on Mount 1 and Mount 2: each must hit its own L2 entry with ZERO collision and ZERO backend reads.
	mount1.onEvent(inofs.CacheEvent{Kind: inofs.EventResetAll})
	mount2.onEvent(inofs.CacheEvent{Kind: inofs.EventResetAll})
	_, _ = mount1.GetAttr(ctx, 2)
	_, _ = mount2.GetAttr(ctx, 2)
	if n, err := mount1.ReadAt(ctx, 2, 0, buf4k); err != nil || n != 4096 || !bytes.Equal(buf4k, payloadA[:4096]) {
		t.Fatalf("mount1 L2 read mismatch: n=%d err=%v", n, err)
	}
	if n, err := mount2.ReadAt(ctx, 2, 0, buf4k); err != nil || n != 4096 || !bytes.Equal(buf4k, payloadB) {
		t.Fatalf("mount2 L2 read mismatch: n=%d err=%v", n, err)
	}
	if backend1.readAts.Load() != 1 || backend2.readAts.Load() != 1 {
		t.Fatalf("expected 0 extra backend reads on L2 hits: m1=%d m2=%d", backend1.readAts.Load(), backend2.readAts.Load())
	}

	// Mount 3: remount where nodeA receives a DIFFERENT volatile local ino=99, rev=1.
	// Must still hit Mount 1's L2 disk cache with ZERO backend ReadAt calls!
	backend3 := &resolvableStaticNodeFS{staticNodeFS: newStaticNodeFS()}
	backend3.putNode(99, "nodeA-persistent-id", 1, payloadA)
	mount3 := New(backend3, Config{
		BlockSize:          4096,
		MaxDataBytes:       64 * 1024,
		DiskCacheDir:       sharedDir,
		DiskCacheMaxBytes:  1024 * 1024,
		DiskCacheFreeRatio: -1,
		ReadaheadBlocks:    -1,
	})
	t.Cleanup(func() { _ = mount3.Stop(ctx) })

	if _, err := mount3.GetAttr(ctx, 99); err != nil {
		t.Fatalf("mount3 getattr: %v", err)
	}
	if n, err := mount3.ReadAt(ctx, 99, 0, buf4k); err != nil || n != 4096 || !bytes.Equal(buf4k, payloadA[:4096]) {
		t.Fatalf("mount3 cross-remount L2 read mismatch: n=%d err=%v", n, err)
	}
	if backend3.readAts.Load() != 0 {
		t.Fatalf("expected 0 backend ReadAt calls on mount3 cross-remount L2 hit, got %d", backend3.readAts.Load())
	}

	// Mount 4: same nodeA (rev=1), DIFFERENT BlockSize=8192. Must NOT serve the 4096-byte L2 block!
	backend4 := &resolvableStaticNodeFS{staticNodeFS: newStaticNodeFS()}
	backend4.putNode(2, "nodeA-persistent-id", 1, payloadA)
	mount4 := New(backend4, Config{
		BlockSize:          8192,
		MaxDataBytes:       64 * 1024,
		DiskCacheDir:       sharedDir,
		DiskCacheMaxBytes:  1024 * 1024,
		DiskCacheFreeRatio: -1,
		ReadaheadBlocks:    -1,
	})
	t.Cleanup(func() { _ = mount4.Stop(ctx) })

	if _, err := mount4.GetAttr(ctx, 2); err != nil {
		t.Fatalf("mount4 getattr: %v", err)
	}
	buf8k := make([]byte, 8192)
	if n, err := mount4.ReadAt(ctx, 2, 0, buf8k); err != nil || n != 8192 || !bytes.Equal(buf8k, payloadA) {
		t.Fatalf("mount4 BlockSize=8192 read returned wrong size/content: n=%d err=%v", n, err)
	}
	if backend4.readAts.Load() != 1 {
		t.Fatalf("expected 1 backend ReadAt when BlockSize changed (4096->8192), got %d", backend4.readAts.Load())
	}

	// Unresolvable inode (ResolveNodeID returns false) must skip L2 completely and never fall back to local ino.
	unresDir := t.TempDir()
	unresBackend := &resolvableStaticNodeFS{staticNodeFS: newStaticNodeFS()}
	unresBackend.putNode(7, "", 1, payloadB) // empty nodeID -> ResolveNodeID returns ("", false)
	unresMount := New(unresBackend, Config{
		BlockSize:          4096,
		MaxDataBytes:       64 * 1024,
		DiskCacheDir:       unresDir,
		DiskCacheMaxBytes:  1024 * 1024,
		DiskCacheFreeRatio: -1,
		ReadaheadBlocks:    -1,
	})
	t.Cleanup(func() { _ = unresMount.Stop(ctx) })

	_, _ = unresMount.GetAttr(ctx, 7)
	if n, err := unresMount.ReadAt(ctx, 7, 0, buf4k); err != nil || n != 4096 || !bytes.Equal(buf4k, payloadB) {
		t.Fatalf("unresolvable read failed: n=%d err=%v", n, err)
	}
	if files := listDiskBlockFiles(t, unresDir); len(files) != 0 {
		t.Fatalf("expected 0 L2 files written when ResolveNodeID fails, got %v", files)
	}

	// Invalidate after ResolveNodeID stops resolving ino must still delete L2 file via inoToKey.
	invDir := t.TempDir()
	invBackend := &resolvableStaticNodeFS{staticNodeFS: newStaticNodeFS()}
	invBackend.putNode(5, "ephemeral-node-5", 1, payloadB)
	invMount := New(invBackend, Config{
		BlockSize:          4096,
		MaxDataBytes:       64 * 1024,
		DiskCacheDir:       invDir,
		DiskCacheMaxBytes:  1024 * 1024,
		DiskCacheFreeRatio: -1,
		ReadaheadBlocks:    -1,
	})
	t.Cleanup(func() { _ = invMount.Stop(ctx) })
	_, _ = invMount.GetAttr(ctx, 5)
	if _, err := invMount.ReadAt(ctx, 5, 0, buf4k); err != nil {
		t.Fatalf("invMount warm read: %v", err)
	}
	if files := listDiskBlockFiles(t, invDir); len(files) != 1 {
		t.Fatalf("expected 1 L2 file before invalidation, got %v", files)
	}
	invBackend.mu.Lock()
	delete(invBackend.nodes, 5)
	invBackend.mu.Unlock()
	invMount.onEvent(inofs.CacheEvent{Kind: inofs.EventInodeRemoved, Ino: 5})
	if files := listDiskBlockFiles(t, invDir); len(files) != 0 {
		t.Fatalf("expected L2 file removed even after ResolveNodeID stopped knowing ino, got %v", files)
	}

	// Non-NodeIDResolver backends use session-scoped v2-s-<session>-<ino>-... keys and never collide.
	noResDir := t.TempDir()
	noResBackend1 := newStaticNodeFS()
	noResBackend1.putNode(2, "", 1, bytes.Repeat([]byte("1111"), 1024))
	noResBackend2 := newStaticNodeFS()
	noResBackend2.putNode(2, "", 1, bytes.Repeat([]byte("2222"), 1024))

	noResMount1 := New(noResBackend1, Config{
		BlockSize:          4096,
		MaxDataBytes:       64 * 1024,
		DiskCacheDir:       noResDir,
		DiskCacheMaxBytes:  1024 * 1024,
		DiskCacheFreeRatio: -1,
		ReadaheadBlocks:    -1,
	})
	t.Cleanup(func() { _ = noResMount1.Stop(ctx) })
	noResMount2 := New(noResBackend2, Config{
		BlockSize:          4096,
		MaxDataBytes:       64 * 1024,
		DiskCacheDir:       noResDir,
		DiskCacheMaxBytes:  1024 * 1024,
		DiskCacheFreeRatio: -1,
		ReadaheadBlocks:    -1,
	})
	t.Cleanup(func() { _ = noResMount2.Stop(ctx) })

	_, _ = noResMount1.GetAttr(ctx, 2)
	_, _ = noResMount2.GetAttr(ctx, 2)
	if n, err := noResMount1.ReadAt(ctx, 2, 0, buf4k); err != nil || n != 4096 || !bytes.Equal(buf4k, bytes.Repeat([]byte("1111"), 1024)) {
		t.Fatalf("noResMount1 initial read failed: n=%d err=%v", n, err)
	}
	if n, err := noResMount2.ReadAt(ctx, 2, 0, buf4k); err != nil || n != 4096 || !bytes.Equal(buf4k, bytes.Repeat([]byte("2222"), 1024)) {
		t.Fatalf("noResMount2 collided with noResMount1! n=%d err=%v", n, err)
	}
	noResMount1.onEvent(inofs.CacheEvent{Kind: inofs.EventResetAll})
	noResMount2.onEvent(inofs.CacheEvent{Kind: inofs.EventResetAll})
	_, _ = noResMount1.GetAttr(ctx, 2)
	_, _ = noResMount2.GetAttr(ctx, 2)
	if n, err := noResMount1.ReadAt(ctx, 2, 0, buf4k); err != nil || n != 4096 || !bytes.Equal(buf4k, bytes.Repeat([]byte("1111"), 1024)) {
		t.Fatalf("noResMount1 L2 read mismatch: n=%d err=%v", n, err)
	}
	if n, err := noResMount2.ReadAt(ctx, 2, 0, buf4k); err != nil || n != 4096 || !bytes.Equal(buf4k, bytes.Repeat([]byte("2222"), 1024)) {
		t.Fatalf("noResMount2 L2 read mismatch: n=%d err=%v", n, err)
	}
	if noResBackend1.readAts.Load() != 1 || noResBackend2.readAts.Load() != 1 {
		t.Fatalf("expected session-scoped L2 hits with 0 extra reads: b1=%d b2=%d",
			noResBackend1.readAts.Load(), noResBackend2.readAts.Load())
	}
}

func TestCacheSingleflightFencedAcrossDataInvalidation(t *testing.T) {
	t.Run("EventDataChangedFencesTruncatedReadFlight", func(t *testing.T) {
		ctx := context.Background()
		backend := newCountingFS()
		attr, f, err := backend.mem.Create(ctx, inofs.RootIno, "pr1203.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("create: %v", err)
		}
		if _, err := f.WriteAt(ctx, 0, []byte("abcd")); err != nil {
			t.Fatalf("write abcd: %v", err)
		}
		_ = f.Release(ctx)

		diskDir := t.TempDir()
		cfs := New(backend, Config{
			BlockSize:          4096,
			MaxDataBytes:       64 * 1024,
			DiskCacheDir:       diskDir,
			DiskCacheMaxBytes:  1024 * 1024,
			DiskCacheFreeRatio: -1,
			ReadaheadBlocks:    -1,
		})
		t.Cleanup(func() { _ = cfs.Stop(ctx) })

		// Warm attr so knownRev > 0 (exercises both L1 and L2 admission paths).
		if _, err := cfs.GetAttr(ctx, attr.Ino); err != nil {
			t.Fatalf("getattr: %v", err)
		}

		read1Entered := make(chan struct{})
		read1Release := make(chan struct{})
		var callSeq atomic.Int32
		backend.onAfterReadAt = func(_ context.Context, _ uint64, _ int64, _ int, _ error) {
			if callSeq.Add(1) == 1 {
				close(read1Entered)
				<-read1Release
			}
		}

		type readResult struct {
			data string
			err  error
		}
		read1Done := make(chan readResult, 1)
		go func() {
			buf := make([]byte, 16)
			n, rerr := cfs.ReadAt(ctx, attr.Ino, 0, buf)
			read1Done <- readResult{data: string(buf[:n]), err: rerr}
		}()

		<-read1Entered

		// Remote truncates file to "" and delivers SSE EventDataChanged while
		// Read #1 is still paused holding old bytes "abcd".
		zero := int64(0)
		if _, err := backend.mem.SetAttr(ctx, attr.Ino, inofs.SetAttrRequest{Size: &zero}); err != nil {
			t.Fatalf("remote truncate: %v", err)
		}
		backend.mem.EventHub().Publish(inofs.CacheEvent{Kind: inofs.EventDataChanged, Ino: attr.Ino})

		// Read #2 arrives AFTER EventDataChanged while Read #1 is STILL blocked.
		// It must NOT join Read #1 or block on Read #1, and must return "" (EOF).
		read2Done := make(chan readResult, 1)
		go func() {
			buf := make([]byte, 16)
			n, rerr := cfs.ReadAt(ctx, attr.Ino, 0, buf)
			read2Done <- readResult{data: string(buf[:n]), err: rerr}
		}()

		select {
		case res2 := <-read2Done:
			if res2.err != nil || res2.data != "" {
				t.Fatalf("read #2 after EventDataChanged: got (%q, %v), want (\"\", nil)", res2.data, res2.err)
			}
		case <-time.After(2 * time.Second):
			close(read1Release)
			t.Fatal("read #2 blocked on stale pre-invalidation singleflight read #1")
		}

		// Now unblock Read #1: it returns its pre-truncation snapshot "abcd" to
		// caller #1 without polluting L1 or L2.
		close(read1Release)
		res1 := <-read1Done
		if res1.err != nil || res1.data != "abcd" {
			t.Fatalf("read #1 result: got (%q, %v), want (\"abcd\", nil)", res1.data, res1.err)
		}

		if cfs.data.hasBlock(attr.Ino, 0) {
			t.Fatalf("stale read #1 polluted L1 cache after EventDataChanged")
		}
		if files := listDiskBlockFiles(t, diskDir); len(files) != 0 {
			t.Fatalf("stale read #1 polluted L2 disk cache after EventDataChanged: %v", files)
		}
		cfs.data.inflightMu.Lock()
		inflightLen := len(cfs.data.inflight)
		cfs.data.inflightMu.Unlock()
		if inflightLen != 0 {
			t.Fatalf("expected empty inflight map after reads finish, got %d", inflightLen)
		}

		// Read #3 must still observe "" (EOF) after Read #1 completed.
		buf := make([]byte, 16)
		n, err := cfs.ReadAt(ctx, attr.Ino, 0, buf)
		if err != nil || n != 0 {
			t.Fatalf("read #3 after read #1 unblocked: got (%q, %v), want (\"\", nil)", string(buf[:n]), err)
		}
	})

	t.Run("StaleFlightCompletionDoesNotClobberNewGenerationFlight", func(t *testing.T) {
		ctx := context.Background()
		backend := newCountingFS()
		attr, f, err := backend.mem.Create(ctx, inofs.RootIno, "overlap.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("create: %v", err)
		}
		if _, err := f.WriteAt(ctx, 0, []byte("old1")); err != nil {
			t.Fatalf("write old1: %v", err)
		}
		_ = f.Release(ctx)

		cfs := New(backend, Config{BlockSize: 4096, ReadaheadBlocks: -1})
		t.Cleanup(func() { _ = cfs.Stop(ctx) })

		read1Entered := make(chan struct{})
		read1Release := make(chan struct{})
		read2Entered := make(chan struct{})
		read2Release := make(chan struct{})
		var callSeq atomic.Int32
		backend.onAfterReadAt = func(_ context.Context, _ uint64, _ int64, _ int, _ error) {
			switch callSeq.Add(1) {
			case 1:
				close(read1Entered)
				<-read1Release
			case 2:
				close(read2Entered)
				<-read2Release
			}
		}

		type readResult struct {
			data string
			err  error
		}
		read1Done := make(chan readResult, 1)
		go func() {
			buf := make([]byte, 16)
			n, rerr := cfs.ReadAt(ctx, attr.Ino, 0, buf)
			read1Done <- readResult{data: string(buf[:n]), err: rerr}
		}()
		<-read1Entered

		// Overwrite remotely and invalidate while Read #1 is blocked.
		if _, err := backend.mem.WriteAt(ctx, attr.Ino, 0, []byte("new2")); err != nil {
			t.Fatalf("write new2: %v", err)
		}
		backend.mem.EventHub().Publish(inofs.CacheEvent{Kind: inofs.EventDataChanged, Ino: attr.Ino})

		// Start Read #2 in the new generation and pause it mid-flight.
		read2Done := make(chan readResult, 1)
		go func() {
			buf := make([]byte, 16)
			n, rerr := cfs.ReadAt(ctx, attr.Ino, 0, buf)
			read2Done <- readResult{data: string(buf[:n]), err: rerr}
		}()
		select {
		case <-read2Entered:
		case <-time.After(2 * time.Second):
			close(read1Release)
			close(read2Release)
			t.Fatal("read #2 did not start a fresh backend read after EventDataChanged")
		}

		// Finish Read #1 while Read #2 is STILL in flight: Read #1 must NOT delete Read #2's flight!
		close(read1Release)
		res1 := <-read1Done
		if res1.err != nil || res1.data != "old1" {
			close(read2Release)
			t.Fatalf("read #1: got (%q, %v), want (\"old1\", nil)", res1.data, res1.err)
		}

		// Read #3 in the new generation must still find and coalesce onto Read #2's flight.
		read3Done := make(chan readResult, 1)
		go func() {
			buf := make([]byte, 16)
			n, rerr := cfs.ReadAt(ctx, attr.Ino, 0, buf)
			read3Done <- readResult{data: string(buf[:n]), err: rerr}
		}()

		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			cfs.data.inflightMu.Lock()
			key := cfs.data.currentInflightKeyLocked(attr.Ino, 0)
			fl := cfs.data.inflight[key]
			joined := fl != nil && fl.remaining == 2
			cfs.data.inflightMu.Unlock()
			if joined {
				break
			}
			time.Sleep(time.Millisecond)
		}

		close(read2Release)
		res2 := <-read2Done
		res3 := <-read3Done
		if res2.err != nil || res2.data != "new2" {
			t.Fatalf("read #2: got (%q, %v), want (\"new2\", nil)", res2.data, res2.err)
		}
		if res3.err != nil || res3.data != "new2" {
			t.Fatalf("read #3: got (%q, %v), want (\"new2\", nil)", res3.data, res3.err)
		}
		if got := backend.readAts.Load(); got != 2 {
			t.Fatalf("expected 2 total backend ReadAt calls (1 old gen + 1 coalesced new gen), got %d", got)
		}
	})

	t.Run("EventResetAllFencesInflightSingleflight", func(t *testing.T) {
		ctx := context.Background()
		backend := newCountingFS()
		attr, f, err := backend.mem.Create(ctx, inofs.RootIno, "reset.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("create: %v", err)
		}
		if _, err := f.WriteAt(ctx, 0, []byte("v1")); err != nil {
			t.Fatalf("write v1: %v", err)
		}
		_ = f.Release(ctx)

		cfs := New(backend, Config{BlockSize: 4096, ReadaheadBlocks: -1})
		t.Cleanup(func() { _ = cfs.Stop(ctx) })

		read1Entered := make(chan struct{})
		read1Release := make(chan struct{})
		var callSeq atomic.Int32
		backend.onAfterReadAt = func(_ context.Context, _ uint64, _ int64, _ int, _ error) {
			if callSeq.Add(1) == 1 {
				close(read1Entered)
				<-read1Release
			}
		}

		type readResult struct {
			data string
			err  error
		}
		read1Done := make(chan readResult, 1)
		go func() {
			buf := make([]byte, 16)
			n, rerr := cfs.ReadAt(ctx, attr.Ino, 0, buf)
			read1Done <- readResult{data: string(buf[:n]), err: rerr}
		}()
		<-read1Entered

		// Overwrite and publish EventResetAll while Read #1 is STILL blocked.
		if _, err := backend.mem.WriteAt(ctx, attr.Ino, 0, []byte("v2")); err != nil {
			t.Fatalf("write v2: %v", err)
		}
		backend.mem.EventHub().Publish(inofs.CacheEvent{Kind: inofs.EventResetAll})

		// Read #2 must bypass Read #1 immediately and return "v2".
		read2Done := make(chan readResult, 1)
		go func() {
			buf := make([]byte, 16)
			n, rerr := cfs.ReadAt(ctx, attr.Ino, 0, buf)
			read2Done <- readResult{data: string(buf[:n]), err: rerr}
		}()

		select {
		case res2 := <-read2Done:
			if res2.err != nil || res2.data != "v2" {
				close(read1Release)
				t.Fatalf("read #2 after EventResetAll: got (%q, %v), want (\"v2\", nil)", res2.data, res2.err)
			}
		case <-time.After(2 * time.Second):
			close(read1Release)
			t.Fatal("read #2 blocked on stale pre-reset singleflight read #1")
		}

		close(read1Release)
		res1 := <-read1Done
		if res1.err != nil || res1.data != "v1" {
			t.Fatalf("read #1: got (%q, %v), want (\"v1\", nil)", res1.data, res1.err)
		}

		// Read #3 must still serve "v2" from L1 (Read #1 did not overwrite it with "v1").
		buf := make([]byte, 16)
		n, err := cfs.ReadAt(ctx, attr.Ino, 0, buf)
		if err != nil || string(buf[:n]) != "v2" {
			t.Fatalf("read #3 after read #1 unblocked: got (%q, %v), want (\"v2\", nil)", string(buf[:n]), err)
		}
		if got := backend.readAts.Load(); got != 2 {
			t.Fatalf("expected 2 backend ReadAt calls (read #3 served from fresh L1), got %d", got)
		}
	})

	t.Run("SameGenerationConcurrentReadsStillCoalesce", func(t *testing.T) {
		ctx := context.Background()
		backend := newCountingFS()
		attr, f, err := backend.mem.Create(ctx, inofs.RootIno, "coalesce.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("create: %v", err)
		}
		if _, err := f.WriteAt(ctx, 0, []byte("shared-bytes")); err != nil {
			t.Fatalf("write: %v", err)
		}
		_ = f.Release(ctx)

		cfs := New(backend, Config{BlockSize: 4096, ReadaheadBlocks: -1})
		t.Cleanup(func() { _ = cfs.Stop(ctx) })

		read1Entered := make(chan struct{})
		read1Release := make(chan struct{})
		var callSeq atomic.Int32
		backend.onAfterReadAt = func(_ context.Context, _ uint64, _ int64, _ int, _ error) {
			if callSeq.Add(1) == 1 {
				close(read1Entered)
				<-read1Release
			}
		}

		type readResult struct {
			data string
			err  error
		}
		read1Done := make(chan readResult, 1)
		go func() {
			buf := make([]byte, 32)
			n, rerr := cfs.ReadAt(ctx, attr.Ino, 0, buf)
			read1Done <- readResult{data: string(buf[:n]), err: rerr}
		}()
		<-read1Entered

		read2Done := make(chan readResult, 1)
		go func() {
			buf := make([]byte, 32)
			n, rerr := cfs.ReadAt(ctx, attr.Ino, 0, buf)
			read2Done <- readResult{data: string(buf[:n]), err: rerr}
		}()

		deadline := time.Now().Add(2 * time.Second)
		joined := false
		for time.Now().Before(deadline) {
			cfs.data.inflightMu.Lock()
			key := cfs.data.currentInflightKeyLocked(attr.Ino, 0)
			fl := cfs.data.inflight[key]
			joined = fl != nil && fl.remaining == 2
			cfs.data.inflightMu.Unlock()
			if joined {
				break
			}
			time.Sleep(time.Millisecond)
		}
		if !joined {
			close(read1Release)
			t.Fatal("read #2 did not coalesce onto same-generation read #1 flight")
		}

		close(read1Release)
		res1 := <-read1Done
		res2 := <-read2Done
		if res1.err != nil || res1.data != "shared-bytes" {
			t.Fatalf("read #1: got (%q, %v), want (\"shared-bytes\", nil)", res1.data, res1.err)
		}
		if res2.err != nil || res2.data != "shared-bytes" {
			t.Fatalf("read #2: got (%q, %v), want (\"shared-bytes\", nil)", res2.data, res2.err)
		}
		if got := backend.readAts.Load(); got != 1 {
			t.Fatalf("expected same-generation concurrent reads to coalesce into 1 backend ReadAt, got %d", got)
		}
	})

	t.Run("LocalWriteAndTruncateFenceInflightSingleflight", func(t *testing.T) {
		ctx := context.Background()
		backend := newCountingFS()
		attr, f, err := backend.mem.Create(ctx, inofs.RootIno, "local-mut.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("create: %v", err)
		}
		if _, err := f.WriteAt(ctx, 0, []byte("abcd")); err != nil {
			t.Fatalf("write abcd: %v", err)
		}
		_ = f.Release(ctx)

		cfs := New(backend, Config{BlockSize: 4096, ReadaheadBlocks: -1})
		t.Cleanup(func() { _ = cfs.Stop(ctx) })

		read1Entered := make(chan struct{})
		read1Release := make(chan struct{})
		var callSeq atomic.Int32
		backend.onAfterReadAt = func(_ context.Context, _ uint64, _ int64, _ int, _ error) {
			if callSeq.Add(1) == 1 {
				close(read1Entered)
				<-read1Release
			}
		}

		type readResult struct {
			data string
			err  error
		}
		read1Done := make(chan readResult, 1)
		go func() {
			buf := make([]byte, 16)
			n, rerr := cfs.ReadAt(ctx, attr.Ino, 0, buf)
			read1Done <- readResult{data: string(buf[:n]), err: rerr}
		}()
		<-read1Entered

		// Local WriteAt through FS while Read #1 is blocked.
		if _, err := cfs.WriteAt(ctx, attr.Ino, 0, []byte("wxyz")); err != nil {
			close(read1Release)
			t.Fatalf("local WriteAt: %v", err)
		}

		read2Done := make(chan readResult, 1)
		go func() {
			buf := make([]byte, 16)
			n, rerr := cfs.ReadAt(ctx, attr.Ino, 0, buf)
			read2Done <- readResult{data: string(buf[:n]), err: rerr}
		}()
		select {
		case res2 := <-read2Done:
			if res2.err != nil || res2.data != "wxyz" {
				close(read1Release)
				t.Fatalf("read #2 after local WriteAt: got (%q, %v), want (\"wxyz\", nil)", res2.data, res2.err)
			}
		case <-time.After(2 * time.Second):
			close(read1Release)
			t.Fatal("read #2 blocked on stale pre-write singleflight read #1")
		}

		close(read1Release)
		res1 := <-read1Done
		if res1.err != nil || res1.data != "abcd" {
			t.Fatalf("read #1: got (%q, %v), want (\"abcd\", nil)", res1.data, res1.err)
		}

		buf := make([]byte, 16)
		n, err := cfs.ReadAt(ctx, attr.Ino, 0, buf)
		if err != nil || string(buf[:n]) != "wxyz" {
			t.Fatalf("read #3 after read #1 unblocked: got (%q, %v), want (\"wxyz\", nil)", string(buf[:n]), err)
		}
	})

	t.Run("InoReadGenCapRolloverBumpsResetGen", func(t *testing.T) {
		dc := newDataCache(Config{BlockSize: 4096, MaxDataBytes: 64 * 1024}, nil)
		initialInoGen, initialResetGen := dc.readEpoch(1)
		if initialInoGen != 0 || initialResetGen != 1 {
			t.Fatalf("initial epoch = (%d, %d), want (0, 1)", initialInoGen, initialResetGen)
		}
		for i := uint64(1); i <= maxTrackedReadInoGens; i++ {
			dc.bumpInodeReadGen(i)
		}
		// Bumping an already-tracked inode at cap must not roll over readResetGen.
		dc.bumpInodeReadGen(1)
		g1, r1 := dc.readEpoch(1)
		if g1 != 2 || r1 != 1 {
			t.Fatalf("re-bump tracked inode at cap: epoch = (%d, %d), want (2, 1)", g1, r1)
		}
		// Bumping a brand-new inode beyond cap must increment readResetGen and clear map.
		dc.bumpInodeReadGen(maxTrackedReadInoGens + 1)
		gNew, rNew := dc.readEpoch(maxTrackedReadInoGens + 1)
		gOld, rOld := dc.readEpoch(1)
		if rNew != 2 || gNew != 1 || rOld != 2 || gOld != 0 {
			t.Fatalf("post-rollover epochs: new=(%d,%d) old=(%d,%d), want new=(1,2) old=(0,2)",
				gNew, rNew, gOld, rOld)
		}
	})
}

func TestCacheLateStaleRevisionNeverRollsBackSize(t *testing.T) {
	mc := newMetaCache(Config{
		AttrTTL:         time.Minute,
		EntryTTL:        time.Minute,
		DirTTL:          5 * time.Minute,
		MaxAttrEntries:  64,
		MaxEntryEntries: 64,
		MaxDirEntries:   16,
	})
	now := time.Now()
	newer := inofs.Attr{Ino: 42, Kind: inofs.KindRegular, Size: 245760, Revision: 11}
	stale := inofs.Attr{Ino: 42, Kind: inofs.KindRegular, Size: 224415, Revision: 10}
	mc.putAttrIfNewer(newer, now)

	// Late rev=10 attr update must be ignored.
	mc.putAttrIfNewer(stale, now)
	got, ok := mc.getAttr(42, now)
	if !ok || got.Revision != 11 || got.Size != 245760 {
		t.Fatalf("after late putAttrIfNewer: ok=%v rev=%d size=%d, want rev=11 size=245760", ok, got.Revision, got.Size)
	}

	// Stale ReadDir snapshot (rev=10) arriving after rev=11 must not store rev=10 in dir cache.
	mc.putDir(inofs.RootIno, []inofs.DirEntry{{
		Ino:  42,
		Name: "fsx.testfile",
		Kind: inofs.KindRegular,
		Attr: &stale,
	}}, now)
	// While attrMap is fresh, getDir must reflect rev=11 size=245760 (never stale rev=10).
	entries, ok := mc.getDir(inofs.RootIno, now)
	if !ok || len(entries) != 1 || entries[0].Attr == nil {
		t.Fatalf("getDir while attr fresh: ok=%v entries=%+v", ok, entries)
	}
	if entries[0].Attr.Revision != 11 || entries[0].Attr.Size != 245760 {
		t.Fatalf("dir entry rolled back: rev=%d size=%d, want rev=11 size=245760",
			entries[0].Attr.Revision, entries[0].Attr.Size)
	}
	// After attrMap expires, getDir must return Attr=nil instead of falling back
	// to a stale/expired embedded Attr.
	expiredEntries, ok := mc.getDir(inofs.RootIno, now.Add(2*time.Minute))
	if !ok || len(expiredEntries) != 1 || expiredEntries[0].Attr != nil {
		t.Fatalf("getDir after attr expiry: ok=%v entries=%+v, want Attr=nil", ok, expiredEntries)
	}

	// Legitimate truncate at rev=12 must still shrink cached size.
	shrunk := inofs.Attr{Ino: 42, Kind: inofs.KindRegular, Size: 100, Revision: 12}
	mc.putAttrIfNewer(shrunk, now)
	got, ok = mc.getAttr(42, now)
	if !ok || got.Revision != 12 || got.Size != 100 {
		t.Fatalf("after legitimate truncate: ok=%v rev=%d size=%d, want rev=12 size=100", ok, got.Revision, got.Size)
	}
}

func TestCacheStopIdempotentNilInnerAndCancelsBG(t *testing.T) {
	ctx := context.Background()
	hub := inofs.NewEventHub()
	budget := membudget.New(32*1024, membudget.ModeEnforce, nil)

	// Nil inner + event source + budget without Start must Stop cleanly and idempotently.
	cfs := New(nil, Config{
		Events: hub,
		Budget: budget,
	})

	started := make(chan struct{})
	canceled := make(chan struct{})
	if !cfs.spawnBGWithSem(cfs.bgSem, func(bgCtx context.Context) {
		close(started)
		<-bgCtx.Done()
		close(canceled)
	}) {
		t.Fatal("expected spawnBGWithSem to accept work before Stop")
	}
	<-started

	if err := cfs.Stop(ctx); err != nil {
		t.Fatalf("first Stop: %v", err)
	}
	select {
	case <-canceled:
	default:
		t.Fatal("expected active background task to be canceled before Stop returned")
	}
	if cfs.spawnBGWithSem(cfs.bgSem, func(context.Context) {}) {
		t.Fatal("expected spawnBGWithSem to reject work after Stop")
	}
	// Second Stop must be a safe no-op.
	if err := cfs.Stop(ctx); err != nil {
		t.Fatalf("second Stop: %v", err)
	}
}

func TestCacheStopUnregistersOnlyOwnReclaimer(t *testing.T) {
	ctx := context.Background()
	budget := membudget.New(500, membudget.ModeEnforce, nil)
	first := New(nil, Config{BlockSize: 4096, Budget: budget})
	second := New(nil, Config{BlockSize: 4096, Budget: budget})
	t.Cleanup(func() { _ = second.Stop(ctx) })

	second.data.put(42, 0, 1, 400, make([]byte, 400), time.Now())
	if got := budget.UsedBy(membudget.ClassReadCache); got != 400 {
		t.Fatalf("read cache charge = %d, want 400", got)
	}
	if err := first.Stop(ctx); err != nil {
		t.Fatalf("stop first: %v", err)
	}
	if err := budget.Acquire(membudget.ClassWriteBuffer, 500); err != nil {
		t.Fatalf("second cache reclaimer was removed by first Stop: %v", err)
	}
	if second.data.hasBlock(42, 0) {
		t.Fatal("second cache was not reclaimed")
	}
}

type canceledPublishedRead struct {
	inofs.BaseFS
	calls atomic.Int32
}

func (b *canceledPublishedRead) ReadAt(ctx context.Context, _ uint64, _ int64, dst []byte) (int, error) {
	if b.calls.Add(1) == 1 {
		<-ctx.Done()
		return 0, inofs.ErrLocalCanceled
	}
	return copy(dst, "ok"), nil
}

func TestPublishedBlockWaiterSurvivesLeaderCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := &canceledPublishedRead{BaseFS: inofs.BaseFS{Inner: inofs.NewMemFS()}}
		c := New(b, Config{Exclusive: true})
		defer func() { _ = c.Stop(context.Background()) }()
		ctx, cancel := context.WithCancel(t.Context())
		leader := make(chan error, 1)
		go func() { _, err := c.fetchBlockUncached(ctx, 2, 0); leader <- err }()
		synctest.Wait()
		done := make(chan error, 1)
		go func() {
			buf, err := c.fetchBlockUncached(t.Context(), 2, 0)
			if buf != nil {
				buf.Release()
			}
			done <- err
		}()
		synctest.Wait()
		cancel()
		if err := <-leader; !errors.Is(err, inofs.ErrLocalCanceled) {
			t.Fatal(err)
		}
		if err := <-done; err != nil || b.calls.Load() != 2 {
			t.Fatalf("live waiter: %v calls=%d", err, b.calls.Load())
		}
	})
}

type tornRenameDirFS struct {
	inofs.BaseFS
	targetDir         uint64
	countDir          uint64 // if non-zero, readDirAttempt counts only calls for this dir
	blockRenameName   string // if non-empty, only block Rename whose oldName matches
	staleDotDotParent inofs.Attr
	renameEntered     chan struct{}
	releaseRename     chan struct{}
	firstTornHit      chan struct{}
	firstTornOnce     sync.Once
	readDirAttempt    atomic.Int32
	renameInFlight    atomic.Bool
}

func (f *tornRenameDirFS) Lookup(ctx context.Context, parent uint64, name string) (inofs.Attr, error) {
	if name == ".." && f.staleDotDotParent.Ino != 0 {
		return f.staleDotDotParent, nil
	}
	return f.Inner.Lookup(ctx, parent, name)
}

func (f *tornRenameDirFS) countReadDir(ino uint64) {
	if f.countDir == 0 || ino == f.countDir {
		f.readDirAttempt.Add(1)
	}
}

func (f *tornRenameDirFS) Rename(ctx context.Context, oldParent uint64, oldName string, newParent uint64, newName string, flags uint32) error {
	if f.blockRenameName != "" && oldName != f.blockRenameName {
		return f.Inner.Rename(ctx, oldParent, oldName, newParent, newName, flags)
	}
	f.renameInFlight.Store(true)
	close(f.renameEntered)
	<-f.releaseRename
	err := f.Inner.Rename(ctx, oldParent, oldName, newParent, newName, flags)
	f.renameInFlight.Store(false)
	return err
}

func (f *tornRenameDirFS) ReadDirPage(ctx context.Context, ino uint64, cursor string, limit int) (inofs.DirPage, error) {
	if ino == f.targetDir && f.renameInFlight.Load() {
		f.countReadDir(ino)
		f.firstTornOnce.Do(func() { close(f.firstTornHit) })
		// Simulate server-side two-query V2MetaReadDir race returning torn empty []
		// while RenameDir moves the directory path mid-flight.
		return inofs.DirPage{Entries: []inofs.DirEntry{}}, nil
	}
	f.countReadDir(ino)
	return f.Inner.(inofs.DirStreamFS).ReadDirPage(ctx, ino, cursor, limit)
}

func (f *tornRenameDirFS) ReadDir(ctx context.Context, ino uint64) ([]inofs.DirEntry, error) {
	if ino == f.targetDir && f.renameInFlight.Load() {
		f.countReadDir(ino)
		f.firstTornOnce.Do(func() { close(f.firstTornHit) })
		return []inofs.DirEntry{}, nil
	}
	f.countReadDir(ino)
	return f.Inner.ReadDir(ctx, ino)
}

func TestCacheReadDirRetriesAcrossConcurrentDirRename(t *testing.T) {
	for _, usePage := range []bool{false, true} {
		name := "ReadDir"
		if usePage {
			name = "ReadDirPage"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			mem := inofs.NewMemFS()
			dirAttr, err := mem.Mkdir(ctx, inofs.RootIno, "src-003", 0o755)
			if err != nil {
				t.Fatalf("Mkdir: %v", err)
			}
			_, fh, err := mem.Create(ctx, dirAttr.Ino, "payload.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("Create: %v", err)
			}
			_ = fh.Release(ctx)

			inner := &tornRenameDirFS{
				BaseFS:        inofs.BaseFS{Inner: mem},
				targetDir:     dirAttr.Ino,
				renameEntered: make(chan struct{}),
				releaseRename: make(chan struct{}),
				firstTornHit:  make(chan struct{}),
			}
			c := New(inner, Config{
				Exclusive: true,
				DirTTL:    time.Hour,
				AttrTTL:   time.Hour,
				EntryTTL:  time.Hour,
			})
			t.Cleanup(func() { _ = c.Stop(ctx) })

			// Warm attr so cache knows src-003 is a directory, but keep dir listing uncached.
			if _, err := c.Lookup(ctx, inofs.RootIno, "src-003"); err != nil {
				t.Fatalf("Lookup src-003: %v", err)
			}

			renameDone := make(chan error, 1)
			go func() {
				renameDone <- c.Rename(ctx, inofs.RootIno, "src-003", inofs.RootIno, "dst-003", 0)
			}()
			<-inner.renameEntered

			readDone := make(chan []inofs.DirEntry, 1)
			readErr := make(chan error, 1)
			go func() {
				if usePage {
					page, err := c.ReadDirPage(ctx, dirAttr.Ino, "", 128)
					if err != nil {
						readErr <- err
						return
					}
					readDone <- page.Entries
					return
				}
				entries, err := c.ReadDir(ctx, dirAttr.Ino)
				if err != nil {
					readErr <- err
					return
				}
				readDone <- entries
			}()

			// Wait deterministically until the reader hits the torn empty snapshot
			// while Rename is blocked; fail if the retry path is never reached.
			var releaseOnce sync.Once
			release := func() { releaseOnce.Do(func() { close(inner.releaseRename) }) }
			t.Cleanup(release)

			select {
			case <-inner.firstTornHit:
			case <-time.After(2 * time.Second):
				t.Fatalf("%s did not reach torn snapshot while rename was blocked", name)
			}
			release()

			if err := <-renameDone; err != nil {
				t.Fatalf("Rename: %v", err)
			}
			select {
			case err := <-readErr:
				t.Fatalf("%s failed: %v", name, err)
			case entries := <-readDone:
				if len(entries) != 1 || entries[0].Name != "payload.txt" {
					t.Fatalf("%s returned torn listing %+v, want [payload.txt]", name, entries)
				}
				if got := inner.readDirAttempt.Load(); got < 2 {
					t.Fatalf("%s readDirAttempt=%d, want >= 2 (retry path must run)", name, got)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("%s timed out waiting for dir rename retry", name)
			}
		})
	}

	t.Run("bounded_wait_returns_erragain_instead_of_torn_listing", func(t *testing.T) {
		ctx := context.Background()
		mem := inofs.NewMemFS()
		dirAttr, err := mem.Mkdir(ctx, inofs.RootIno, "src-stuck", 0o755)
		if err != nil {
			t.Fatalf("Mkdir: %v", err)
		}
		_, fh, err := mem.Create(ctx, dirAttr.Ino, "payload.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		_ = fh.Release(ctx)

		inner := &tornRenameDirFS{
			BaseFS:        inofs.BaseFS{Inner: mem},
			targetDir:     dirAttr.Ino,
			renameEntered: make(chan struct{}),
			releaseRename: make(chan struct{}),
			firstTornHit:  make(chan struct{}),
		}
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(inner.releaseRename) }) }
		t.Cleanup(release)

		c := New(inner, Config{Exclusive: true, DirTTL: time.Hour, AttrTTL: time.Hour})
		c.dirRenameWaitTimeout = 40 * time.Millisecond
		t.Cleanup(func() { _ = c.Stop(ctx) })

		if _, err := c.Lookup(ctx, inofs.RootIno, "src-stuck"); err != nil {
			t.Fatalf("Lookup: %v", err)
		}

		renameDone := make(chan error, 1)
		go func() {
			renameDone <- c.Rename(ctx, inofs.RootIno, "src-stuck", inofs.RootIno, "dst-stuck", 0)
		}()
		<-inner.renameEntered

		// While Rename stays blocked past dirRenameWaitTimeout, ReadDir must fail
		// with ErrAgain rather than hanging forever or returning/caching a torn [].
		entries, err := c.ReadDir(ctx, dirAttr.Ino)
		if !errors.Is(err, inofs.ErrAgain) {
			t.Fatalf("ReadDir during stuck rename = (%+v, %v), want ErrAgain", entries, err)
		}
		if _, cached := c.meta.getDir(dirAttr.Ino, time.Now()); cached {
			t.Fatal("torn directory listing must not be cached after ErrAgain")
		}

		release()
		if err := <-renameDone; err != nil {
			t.Fatalf("Rename: %v", err)
		}
	})

	t.Run("unrelated_sibling_rename_does_not_block_or_fail_readdir", func(t *testing.T) {
		for _, usePage := range []bool{false, true} {
			sub := "ReadDir"
			if usePage {
				sub = "ReadDirPage"
			}
			t.Run(sub, func(t *testing.T) {
				ctx := context.Background()
				mem := inofs.NewMemFS()
				busyDir, err := mem.Mkdir(ctx, inofs.RootIno, "busy", 0o755)
				if err != nil {
					t.Fatalf("Mkdir busy: %v", err)
				}
				listedDir, err := mem.Mkdir(ctx, inofs.RootIno, "listed", 0o755)
				if err != nil {
					t.Fatalf("Mkdir listed: %v", err)
				}
				_, fh, err := mem.Create(ctx, listedDir.Ino, "ok.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
				if err != nil {
					t.Fatalf("Create ok.txt: %v", err)
				}
				_ = fh.Release(ctx)

				inner := &tornRenameDirFS{
					BaseFS:        inofs.BaseFS{Inner: mem},
					targetDir:     busyDir.Ino,
					countDir:      listedDir.Ino,
					renameEntered: make(chan struct{}),
					releaseRename: make(chan struct{}),
					firstTornHit:  make(chan struct{}),
				}
				var releaseOnce sync.Once
				release := func() { releaseOnce.Do(func() { close(inner.releaseRename) }) }
				t.Cleanup(release)

				c := New(inner, Config{Exclusive: true, DirTTL: time.Hour, AttrTTL: time.Hour})
				c.dirRenameWaitTimeout = 40 * time.Millisecond
				t.Cleanup(func() { _ = c.Stop(ctx) })

				// Warm both siblings so cache knows their ancestry up to RootIno.
				if _, err := c.Lookup(ctx, inofs.RootIno, "busy"); err != nil {
					t.Fatalf("Lookup busy: %v", err)
				}
				if _, err := c.Lookup(ctx, inofs.RootIno, "listed"); err != nil {
					t.Fatalf("Lookup listed: %v", err)
				}

				renameDone := make(chan error, 1)
				go func() {
					renameDone <- c.Rename(ctx, inofs.RootIno, "busy", inofs.RootIno, "busy-2", 0)
				}()
				<-inner.renameEntered

				// Listing unchanged sibling /listed while /busy rename is blocked must
				// succeed immediately in 1 attempt without waiting or returning ErrAgain.
				var entries []inofs.DirEntry
				if usePage {
					page, err := c.ReadDirPage(ctx, listedDir.Ino, "", 128)
					if err != nil {
						t.Fatalf("ReadDirPage(/listed) during /busy rename: %v", err)
					}
					entries = page.Entries
				} else {
					var err error
					entries, err = c.ReadDir(ctx, listedDir.Ino)
					if err != nil {
						t.Fatalf("ReadDir(/listed) during /busy rename: %v", err)
					}
				}
				if len(entries) != 1 || entries[0].Name != "ok.txt" {
					t.Fatalf("%s(/listed) = %+v, want [ok.txt]", sub, entries)
				}
				if got := inner.readDirAttempt.Load(); got != 1 {
					t.Fatalf("%s(/listed) attempts = %d, want 1 (no spurious retry on unrelated rename)", sub, got)
				}

				release()
				if err := <-renameDone; err != nil {
					t.Fatalf("Rename(/busy): %v", err)
				}
			})
		}
	})

	t.Run("cold_source_lookup_miss_prefetch_discards_torn_listing", func(t *testing.T) {
		ctx := context.Background()
		mem := inofs.NewMemFS()
		dirAttr, err := mem.Mkdir(ctx, inofs.RootIno, "src-003", 0o755)
		if err != nil {
			t.Fatalf("Mkdir: %v", err)
		}
		payloadAttr, fh, err := mem.Create(ctx, dirAttr.Ino, "payload.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("Create payload.txt: %v", err)
		}
		_ = fh.Release(ctx)

		inner := &tornRenameDirFS{
			BaseFS:        inofs.BaseFS{Inner: mem},
			targetDir:     dirAttr.Ino,
			renameEntered: make(chan struct{}),
			releaseRename: make(chan struct{}),
			firstTornHit:  make(chan struct{}),
		}
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(inner.releaseRename) }) }
		t.Cleanup(release)

		c := New(inner, Config{
			Exclusive:   true,
			DirTTL:      time.Hour,
			AttrTTL:     time.Hour,
			EntryTTL:    time.Hour,
			NegativeTTL: time.Hour,
		})
		t.Cleanup(func() { _ = c.Stop(ctx) })

		// Intentionally do NOT warm src-003 so Rename runs with hasSrc == false.
		renameDone := make(chan error, 1)
		go func() {
			renameDone <- c.Rename(ctx, inofs.RootIno, "src-003", inofs.RootIno, "dst-003", 0)
		}()
		<-inner.renameEntered

		// Two distinct lookup misses inside the moved dir trigger lookup-miss
		// background ReadDir prefetch while Rename is paused.
		if _, err := c.Lookup(ctx, dirAttr.Ino, "miss-1"); !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("Lookup miss-1 = %v, want ErrNotFound", err)
		}
		if _, err := c.Lookup(ctx, dirAttr.Ino, "miss-2"); !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("Lookup miss-2 = %v, want ErrNotFound", err)
		}

		select {
		case <-inner.firstTornHit:
		case <-time.After(2 * time.Second):
			t.Fatal("lookup-miss prefetch did not issue ReadDir during paused Rename")
		}

		waitUntil(t, 2*time.Second, "lookup-miss prefetch goroutine exit", func() bool {
			c.dirPrefetch.mu.Lock()
			_, busy := c.dirPrefetch.inflight[dirAttr.Ino]
			c.dirPrefetch.mu.Unlock()
			return !busy
		})

		if c.meta.hasFreshDir(dirAttr.Ino, time.Now()) {
			t.Fatal("torn empty listing from lookup-miss prefetch must not be cached")
		}

		release()
		if err := <-renameDone; err != nil {
			t.Fatalf("Rename: %v", err)
		}

		gotPayload, err := c.Lookup(ctx, dirAttr.Ino, "payload.txt")
		if err != nil {
			t.Fatalf("Lookup(payload.txt) after Rename: %v", err)
		}
		if gotPayload.Ino != payloadAttr.Ino {
			t.Fatalf("Lookup(payload.txt).Ino = %d, want %d", gotPayload.Ino, payloadAttr.Ino)
		}

		entries, err := c.ReadDir(ctx, dirAttr.Ino)
		if err != nil {
			t.Fatalf("ReadDir after Rename: %v", err)
		}
		if len(entries) != 1 || entries[0].Name != "payload.txt" {
			t.Fatalf("ReadDir after Rename = %+v, want [payload.txt]", entries)
		}
	})

	t.Run("rename_exchange_regular_src_with_target_dir", func(t *testing.T) {
		for _, warmDst := range []bool{true, false} {
			for _, usePage := range []bool{false, true} {
				dstMode := "cold_dst"
				if warmDst {
					dstMode = "warm_dst"
				}
				readMode := "ReadDir"
				if usePage {
					readMode = "ReadDirPage"
				}
				t.Run(dstMode+"_"+readMode, func(t *testing.T) {
					ctx := context.Background()
					mem := inofs.NewMemFS()
					_, rfh, err := mem.Create(ctx, inofs.RootIno, "reg.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
					if err != nil {
						t.Fatalf("Create reg.txt: %v", err)
					}
					_ = rfh.Release(ctx)

					targetDir, err := mem.Mkdir(ctx, inofs.RootIno, "target-dir", 0o755)
					if err != nil {
						t.Fatalf("Mkdir target-dir: %v", err)
					}
					_, pfh, err := mem.Create(ctx, targetDir.Ino, "payload.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
					if err != nil {
						t.Fatalf("Create payload.txt: %v", err)
					}
					_ = pfh.Release(ctx)

					inner := &tornRenameDirFS{
						BaseFS:        inofs.BaseFS{Inner: mem},
						targetDir:     targetDir.Ino,
						renameEntered: make(chan struct{}),
						releaseRename: make(chan struct{}),
						firstTornHit:  make(chan struct{}),
					}
					var releaseOnce sync.Once
					release := func() { releaseOnce.Do(func() { close(inner.releaseRename) }) }
					t.Cleanup(release)

					c := New(inner, Config{
						Exclusive: true,
						DirTTL:    time.Hour,
						AttrTTL:   time.Hour,
						EntryTTL:  time.Hour,
					})
					t.Cleanup(func() { _ = c.Stop(ctx) })

					// Warm reg.txt as a regular file (hasSrc == true && KindRegular).
					regAttr, err := c.Lookup(ctx, inofs.RootIno, "reg.txt")
					if err != nil || regAttr.Kind != inofs.KindRegular {
						t.Fatalf("Lookup reg.txt = (%+v, %v), want regular file", regAttr, err)
					}
					if warmDst {
						dstAttr, err := c.Lookup(ctx, inofs.RootIno, "target-dir")
						if err != nil || dstAttr.Kind != inofs.KindDir {
							t.Fatalf("Lookup target-dir = (%+v, %v), want dir", dstAttr, err)
						}
					}

					fenceBefore := c.meta.dirPrefetchSnapshot(targetDir.Ino)

					renameDone := make(chan error, 1)
					go func() {
						renameDone <- c.Rename(ctx, inofs.RootIno, "reg.txt", inofs.RootIno, "target-dir", inofs.RenameExchange)
					}()
					<-inner.renameEntered

					if warmDst {
						fenceDuring := c.meta.dirPrefetchSnapshot(targetDir.Ino)
						if fenceDuring.dirMutGen <= fenceBefore.dirMutGen {
							t.Fatalf("dirMutGen(target-dir) during RenameExchange = %d, want > %d",
								fenceDuring.dirMutGen, fenceBefore.dirMutGen)
						}
					}

					readDone := make(chan []inofs.DirEntry, 1)
					readErr := make(chan error, 1)
					go func() {
						if usePage {
							page, err := c.ReadDirPage(ctx, targetDir.Ino, "", 128)
							if err != nil {
								readErr <- err
								return
							}
							readDone <- page.Entries
							return
						}
						entries, err := c.ReadDir(ctx, targetDir.Ino)
						if err != nil {
							readErr <- err
							return
						}
						readDone <- entries
					}()

					select {
					case <-inner.firstTornHit:
					case <-time.After(2 * time.Second):
						t.Fatalf("%s did not hit torn snapshot during paused RenameExchange", readMode)
					}
					if c.meta.hasFreshDir(targetDir.Ino, time.Now()) {
						t.Fatal("torn empty listing must not be cached while RenameExchange is in flight")
					}

					release()
					if err := <-renameDone; err != nil {
						t.Fatalf("RenameExchange: %v", err)
					}

					select {
					case err := <-readErr:
						t.Fatalf("concurrent %s failed: %v", readMode, err)
					case entries := <-readDone:
						if len(entries) != 1 || entries[0].Name != "payload.txt" {
							t.Fatalf("concurrent %s = %+v, want [payload.txt]", readMode, entries)
						}
						if got := inner.readDirAttempt.Load(); got < 2 {
							t.Fatalf("concurrent %s readDirAttempt = %d, want >= 2", readMode, got)
						}
					case <-time.After(5 * time.Second):
						t.Fatalf("concurrent %s timed out", readMode)
					}

					// Post-exchange listing must also return payload.txt (never poisoned []).
					afterEntries, err := c.ReadDir(ctx, targetDir.Ino)
					if err != nil {
						t.Fatalf("post-exchange ReadDir: %v", err)
					}
					if len(afterEntries) != 1 || afterEntries[0].Name != "payload.txt" {
						t.Fatalf("post-exchange ReadDir = %+v, want [payload.txt]", afterEntries)
					}
					afterPage, err := c.ReadDirPage(ctx, targetDir.Ino, "", 128)
					if err != nil {
						t.Fatalf("post-exchange ReadDirPage: %v", err)
					}
					if len(afterPage.Entries) != 1 || afterPage.Entries[0].Name != "payload.txt" {
						t.Fatalf("post-exchange ReadDirPage = %+v, want [payload.txt]", afterPage.Entries)
					}
				})
			}
		}
	})

	t.Run("paginated_readdirpage_non_empty_cursor_retries_across_dir_rename", func(t *testing.T) {
		ctx := context.Background()
		mem := inofs.NewMemFS()
		dirAttr, err := mem.Mkdir(ctx, inofs.RootIno, "src-paginated", 0o755)
		if err != nil {
			t.Fatalf("Mkdir: %v", err)
		}
		for _, fname := range []string{"a.txt", "b.txt", "c.txt"} {
			_, fh, err := mem.Create(ctx, dirAttr.Ino, fname, 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("Create %s: %v", fname, err)
			}
			_ = fh.Release(ctx)
		}

		inner := &tornRenameDirFS{
			BaseFS:        inofs.BaseFS{Inner: mem},
			targetDir:     dirAttr.Ino,
			renameEntered: make(chan struct{}),
			releaseRename: make(chan struct{}),
			firstTornHit:  make(chan struct{}),
		}
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(inner.releaseRename) }) }
		t.Cleanup(release)

		c := New(inner, Config{
			Exclusive: true,
			DirTTL:    time.Hour,
			AttrTTL:   time.Hour,
			EntryTTL:  time.Hour,
		})
		t.Cleanup(func() { _ = c.Stop(ctx) })

		if _, err := c.Lookup(ctx, inofs.RootIno, "src-paginated"); err != nil {
			t.Fatalf("Lookup src-paginated: %v", err)
		}

		// Page 1 returns a.txt with backend cursor idx:1 (complete dir not cached).
		p1, err := c.ReadDirPage(ctx, dirAttr.Ino, "", 1)
		if err != nil {
			t.Fatalf("ReadDirPage page 1: %v", err)
		}
		if len(p1.Entries) != 1 || p1.Entries[0].Name != "a.txt" || p1.NextCursor != "idx:1" {
			t.Fatalf("page 1 = (%+v, next=%q), want [a.txt] next=idx:1", p1.Entries, p1.NextCursor)
		}
		attemptsBeforePage2 := inner.readDirAttempt.Load()

		renameDone := make(chan error, 1)
		go func() {
			renameDone <- c.Rename(ctx, inofs.RootIno, "src-paginated", inofs.RootIno, "dst-paginated", 0)
		}()
		<-inner.renameEntered

		page2Done := make(chan inofs.DirPage, 1)
		page2Err := make(chan error, 1)
		go func() {
			p2, err := c.ReadDirPage(ctx, dirAttr.Ino, p1.NextCursor, 10)
			if err != nil {
				page2Err <- err
				return
			}
			page2Done <- p2
		}()

		select {
		case <-inner.firstTornHit:
		case <-time.After(2 * time.Second):
			t.Fatal("ReadDirPage(idx:1) did not hit torn empty page during paused Rename")
		}
		release()

		if err := <-renameDone; err != nil {
			t.Fatalf("Rename: %v", err)
		}
		select {
		case err := <-page2Err:
			t.Fatalf("ReadDirPage(idx:1) failed: %v", err)
		case p2 := <-page2Done:
			if len(p2.Entries) != 2 || p2.Entries[0].Name != "b.txt" || p2.Entries[1].Name != "c.txt" || p2.NextCursor != "" {
				t.Fatalf("ReadDirPage(idx:1) = (%+v, next=%q), want [b.txt c.txt] next=\"\"", p2.Entries, p2.NextCursor)
			}
			if got := inner.readDirAttempt.Load() - attemptsBeforePage2; got < 2 {
				t.Fatalf("ReadDirPage(idx:1) attempts = %d, want >= 2", got)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("ReadDirPage(idx:1) timed out waiting for dir rename retry")
		}
	})

	t.Run("paginated_readdirpage_bounded_wait_returns_erragain", func(t *testing.T) {
		ctx := context.Background()
		mem := inofs.NewMemFS()
		dirAttr, err := mem.Mkdir(ctx, inofs.RootIno, "src-paginated-stuck", 0o755)
		if err != nil {
			t.Fatalf("Mkdir: %v", err)
		}
		for _, fname := range []string{"a.txt", "b.txt", "c.txt"} {
			_, fh, err := mem.Create(ctx, dirAttr.Ino, fname, 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("Create %s: %v", fname, err)
			}
			_ = fh.Release(ctx)
		}

		inner := &tornRenameDirFS{
			BaseFS:        inofs.BaseFS{Inner: mem},
			targetDir:     dirAttr.Ino,
			renameEntered: make(chan struct{}),
			releaseRename: make(chan struct{}),
			firstTornHit:  make(chan struct{}),
		}
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(inner.releaseRename) }) }
		t.Cleanup(release)

		c := New(inner, Config{Exclusive: true, DirTTL: time.Hour, AttrTTL: time.Hour})
		c.dirRenameWaitTimeout = 40 * time.Millisecond
		t.Cleanup(func() { _ = c.Stop(ctx) })

		if _, err := c.Lookup(ctx, inofs.RootIno, "src-paginated-stuck"); err != nil {
			t.Fatalf("Lookup: %v", err)
		}
		p1, err := c.ReadDirPage(ctx, dirAttr.Ino, "", 1)
		if err != nil || p1.NextCursor != "idx:1" {
			t.Fatalf("ReadDirPage page 1 = (%+v, %v), want next=idx:1", p1, err)
		}

		renameDone := make(chan error, 1)
		go func() {
			renameDone <- c.Rename(ctx, inofs.RootIno, "src-paginated-stuck", inofs.RootIno, "dst-paginated-stuck", 0)
		}()
		<-inner.renameEntered

		p2, err := c.ReadDirPage(ctx, dirAttr.Ino, p1.NextCursor, 10)
		if !errors.Is(err, inofs.ErrAgain) {
			t.Fatalf("ReadDirPage(idx:1) during stuck rename = (%+v, %v), want ErrAgain", p2, err)
		}

		release()
		if err := <-renameDone; err != nil {
			t.Fatalf("Rename: %v", err)
		}

		// Retrying after rename settles returns the remaining entries cleanly.
		p2, err = c.ReadDirPage(ctx, dirAttr.Ino, p1.NextCursor, 10)
		if err != nil {
			t.Fatalf("ReadDirPage(idx:1) after Rename: %v", err)
		}
		if len(p2.Entries) != 2 || p2.Entries[0].Name != "b.txt" || p2.Entries[1].Name != "c.txt" || p2.NextCursor != "" {
			t.Fatalf("ReadDirPage(idx:1) after Rename = (%+v, next=%q), want [b.txt c.txt] next=\"\"", p2.Entries, p2.NextCursor)
		}
	})

	t.Run("dotdot_lookup_and_cold_second_move_preserve_ancestor_fence", func(t *testing.T) {
		ctx := context.Background()
		mem := inofs.NewMemFS()
		pAttr, err := mem.Mkdir(ctx, inofs.RootIno, "p", 0o755)
		if err != nil {
			t.Fatalf("Mkdir p: %v", err)
		}
		aAttr, err := mem.Mkdir(ctx, pAttr.Ino, "a", 0o755)
		if err != nil {
			t.Fatalf("Mkdir a: %v", err)
		}
		xAttr, err := mem.Mkdir(ctx, aAttr.Ino, "x", 0o755)
		if err != nil {
			t.Fatalf("Mkdir x: %v", err)
		}
		bAttr, err := mem.Mkdir(ctx, inofs.RootIno, "b", 0o755)
		if err != nil {
			t.Fatalf("Mkdir b: %v", err)
		}
		_, fh, err := mem.Create(ctx, aAttr.Ino, "keep.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("Create keep.txt: %v", err)
		}
		_ = fh.Release(ctx)

		// Verify Lookup(x, "..") never reverses dirParent[a] = x, and a cold
		// cross-parent Rename invalidates stale parent links under oldParent.
		for _, target := range []struct {
			label string
			ino   uint64
		}{
			{"dotdot_ancestor_a", aAttr.Ino},
			{"cold_second_move_x", xAttr.Ino},
		} {
			t.Run(target.label, func(t *testing.T) {
				inner := &tornRenameDirFS{
					BaseFS:          inofs.BaseFS{Inner: mem},
					targetDir:       target.ino,
					blockRenameName: "p",
					renameEntered:   make(chan struct{}),
					releaseRename:   make(chan struct{}),
					firstTornHit:    make(chan struct{}),
				}
				var releaseOnce sync.Once
				release := func() { releaseOnce.Do(func() { close(inner.releaseRename) }) }
				t.Cleanup(release)

				c := New(inner, Config{Exclusive: true, DirTTL: time.Hour, AttrTTL: time.Hour})
				c.dirRenameWaitTimeout = 40 * time.Millisecond
				t.Cleanup(func() { _ = c.Stop(ctx) })

				if _, err := c.Lookup(ctx, inofs.RootIno, "p"); err != nil {
					t.Fatalf("Lookup p: %v", err)
				}
				if _, err := c.Lookup(ctx, pAttr.Ino, "a"); err != nil {
					t.Fatalf("Lookup a: %v", err)
				}
				if _, err := c.Lookup(ctx, aAttr.Ino, "x"); err != nil {
					t.Fatalf("Lookup x: %v", err)
				}
				if _, err := c.Lookup(ctx, inofs.RootIno, "b"); err != nil {
					t.Fatalf("Lookup b: %v", err)
				}
				// Must not record a -> x.
				if _, err := c.Lookup(ctx, xAttr.Ino, ".."); err != nil {
					t.Fatalf("Lookup(x, ..): %v", err)
				}
				// Move a/x -> b/x (records x -> b and invalidates b/x dentry),
				// then move b/x -> a/x with cold source (must drop stale x -> b).
				if err := c.Rename(ctx, aAttr.Ino, "x", bAttr.Ino, "x", 0); err != nil {
					t.Fatalf("Rename a/x -> b/x: %v", err)
				}
				if err := c.Rename(ctx, bAttr.Ino, "x", aAttr.Ino, "x", 0); err != nil {
					t.Fatalf("Rename cold b/x -> a/x: %v", err)
				}

				renameDone := make(chan error, 1)
				go func() {
					renameDone <- c.Rename(ctx, inofs.RootIno, "p", inofs.RootIno, "p2", 0)
				}()
				<-inner.renameEntered

				if entries, err := c.ReadDir(ctx, target.ino); !errors.Is(err, inofs.ErrAgain) {
					t.Fatalf("ReadDir(%s) during ancestor /p rename = (%+v, %v), want ErrAgain", target.label, entries, err)
				}
				if _, cached := c.meta.getDir(target.ino, time.Now()); cached {
					t.Fatalf("torn listing of %s must not be cached", target.label)
				}

				release()
				if err := <-renameDone; err != nil {
					t.Fatalf("Rename(/p): %v", err)
				}
				// Restore /p2 -> /p for the second subtest.
				if err := mem.Rename(ctx, inofs.RootIno, "p2", inofs.RootIno, "p", 0); err != nil {
					t.Fatalf("restore /p: %v", err)
				}
			})
		}
	})

	t.Run("remote_namespace_event_invalidates_stale_dir_parent", func(t *testing.T) {
		ctx := context.Background()
		mem := inofs.NewMemFS()
		aAttr, err := mem.Mkdir(ctx, inofs.RootIno, "a", 0o755)
		if err != nil {
			t.Fatalf("Mkdir a: %v", err)
		}
		bAttr, err := mem.Mkdir(ctx, inofs.RootIno, "b", 0o755)
		if err != nil {
			t.Fatalf("Mkdir b: %v", err)
		}
		xAttr, err := mem.Mkdir(ctx, aAttr.Ino, "x", 0o755)
		if err != nil {
			t.Fatalf("Mkdir x: %v", err)
		}
		_, fh, err := mem.Create(ctx, xAttr.Ino, "inside.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("Create inside.txt: %v", err)
		}
		_ = fh.Release(ctx)

		inner := &tornRenameDirFS{
			BaseFS:          inofs.BaseFS{Inner: mem},
			targetDir:       xAttr.Ino,
			blockRenameName: "b",
			renameEntered:   make(chan struct{}),
			releaseRename:   make(chan struct{}),
			firstTornHit:    make(chan struct{}),
		}
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(inner.releaseRename) }) }
		t.Cleanup(release)

		hub := inofs.NewEventHub()
		c := New(inner, Config{Exclusive: false, Events: hub, DirTTL: time.Hour, AttrTTL: time.Hour})
		c.dirRenameWaitTimeout = 40 * time.Millisecond
		t.Cleanup(func() { _ = c.Stop(ctx) })

		// Warm /a, /b, /a/x -> records x -> a.
		if _, err := c.Lookup(ctx, inofs.RootIno, "a"); err != nil {
			t.Fatalf("Lookup a: %v", err)
		}
		if _, err := c.Lookup(ctx, inofs.RootIno, "b"); err != nil {
			t.Fatalf("Lookup b: %v", err)
		}
		if _, err := c.Lookup(ctx, aAttr.Ino, "x"); err != nil {
			t.Fatalf("Lookup a/x: %v", err)
		}

		// Peer moves /a/x -> /b/x remotely and publishes EventEntryChanged on /a.
		if err := mem.Rename(ctx, aAttr.Ino, "x", bAttr.Ino, "x", 0); err != nil {
			t.Fatalf("peer Rename a/x -> b/x: %v", err)
		}
		hub.Publish(inofs.CacheEvent{Kind: inofs.EventEntryChanged, ParentIno: aAttr.Ino, Name: "x"})

		// Even if a stale remote Lookup(x, "..") returns old parent /a, it must
		// NOT reinstall the invalidated x -> a edge in dirParent.
		inner.staleDotDotParent = aAttr
		if _, err := c.Lookup(ctx, xAttr.Ino, ".."); err != nil {
			t.Fatalf("Lookup(x, ..): %v", err)
		}

		// Local rename of /b -> /b2 must now fence ReadDir(x) conservatively
		// (returning ErrAgain rather than caching torn []).
		renameDone := make(chan error, 1)
		go func() {
			renameDone <- c.Rename(ctx, inofs.RootIno, "b", inofs.RootIno, "b2", 0)
		}()
		<-inner.renameEntered

		if entries, err := c.ReadDir(ctx, xAttr.Ino); !errors.Is(err, inofs.ErrAgain) {
			t.Fatalf("ReadDir(x) after remote move + /b rename = (%+v, %v), want ErrAgain", entries, err)
		}
		if _, cached := c.meta.getDir(xAttr.Ino, time.Now()); cached {
			t.Fatal("torn listing of x must not be cached after remote move event")
		}

		release()
		if err := <-renameDone; err != nil {
			t.Fatalf("Rename(/b): %v", err)
		}
	})

	t.Run("interleaved_rename_and_mkdir_do_not_install_stale_dir_parent", func(t *testing.T) {
		ctx := context.Background()

		t.Run("interleaved_rename_a_to_b_then_cold_b_to_c", func(t *testing.T) {
			mem := inofs.NewMemFS()
			aAttr, err := mem.Mkdir(ctx, inofs.RootIno, "a", 0o755)
			if err != nil {
				t.Fatalf("Mkdir a: %v", err)
			}
			bAttr, err := mem.Mkdir(ctx, inofs.RootIno, "b", 0o755)
			if err != nil {
				t.Fatalf("Mkdir b: %v", err)
			}
			cAttr, err := mem.Mkdir(ctx, inofs.RootIno, "c", 0o755)
			if err != nil {
				t.Fatalf("Mkdir c: %v", err)
			}
			xAttr, err := mem.Mkdir(ctx, aAttr.Ino, "x", 0o755)
			if err != nil {
				t.Fatalf("Mkdir x: %v", err)
			}
			_, fh, err := mem.Create(ctx, xAttr.Ino, "payload.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("Create payload.txt: %v", err)
			}
			_ = fh.Release(ctx)

			// Hook Inner.Rename so the first Rename(a/x -> b/x) executes Inner.Rename,
			// then pauses right before returning to cache.FS while a second Rename(b/x -> c/x)
			// runs to completion and bumps dirParentEpoch.
			r1PostEntered := make(chan struct{})
			r1PostRelease := make(chan struct{})
			var r1Once sync.Once
			releaseR1 := func() { r1Once.Do(func() { close(r1PostRelease) }) }
			t.Cleanup(releaseR1)

			cBlockEntered := make(chan struct{})
			cBlockRelease := make(chan struct{})
			var cOnce sync.Once
			releaseC := func() { cOnce.Do(func() { close(cBlockRelease) }) }
			t.Cleanup(releaseC)

			inner := &interleavedRenameMkdirFS{
				BaseFS:        inofs.BaseFS{Inner: mem},
				r1OldParent:   aAttr.Ino,
				r1PostEntered: r1PostEntered,
				r1PostRelease: r1PostRelease,
				cBlockName:    "c",
				cBlockEntered: cBlockEntered,
				cBlockRelease: cBlockRelease,
			}
			inner.targetDir.Store(xAttr.Ino)

			c := New(inner, Config{Exclusive: true, DirTTL: time.Hour, AttrTTL: time.Hour})
			c.dirRenameWaitTimeout = 40 * time.Millisecond
			t.Cleanup(func() { _ = c.Stop(ctx) })

			// Warm /a, /b, /c, /a/x -> dirParent has x -> a -> root.
			for _, step := range []struct {
				parent uint64
				name   string
			}{
				{inofs.RootIno, "a"},
				{inofs.RootIno, "b"},
				{inofs.RootIno, "c"},
				{aAttr.Ino, "x"},
			} {
				if _, err := c.Lookup(ctx, step.parent, step.name); err != nil {
					t.Fatalf("Lookup(%s): %v", step.name, err)
				}
			}

			r1Done := make(chan error, 1)
			go func() {
				r1Done <- c.Rename(ctx, aAttr.Ino, "x", bAttr.Ino, "x", 0)
			}()
			<-r1PostEntered

			// Goroutine 2 moves cold /b/x -> /c/x while Goroutine 1 is post-Inner.Rename.
			if err := c.Rename(ctx, bAttr.Ino, "x", cAttr.Ino, "x", 0); err != nil {
				t.Fatalf("Rename b/x -> c/x: %v", err)
			}
			releaseR1()
			if err := <-r1Done; err != nil {
				t.Fatalf("Rename a/x -> b/x: %v", err)
			}

			// Now rename /c -> /c2 while listing x: must NOT treat /c as unrelated or cache torn [].
			rcDone := make(chan error, 1)
			go func() {
				rcDone <- c.Rename(ctx, inofs.RootIno, "c", inofs.RootIno, "c2", 0)
			}()
			<-cBlockEntered

			if entries, err := c.ReadDir(ctx, xAttr.Ino); !errors.Is(err, inofs.ErrAgain) {
				t.Fatalf("ReadDir(x) during /c rename = (%+v, %v), want ErrAgain", entries, err)
			}
			if _, cached := c.meta.getDir(xAttr.Ino, time.Now()); cached {
				t.Fatal("torn [] must not be cached for x")
			}

			releaseC()
			if err := <-rcDone; err != nil {
				t.Fatalf("Rename(/c -> /c2): %v", err)
			}
			got, err := c.ReadDir(ctx, xAttr.Ino)
			if err != nil || len(got) != 1 || got[0].Name != "payload.txt" {
				t.Fatalf("ReadDir(x) after /c rename = (%+v, %v), want [payload.txt]", got, err)
			}
		})

		t.Run("interleaved_mkdir_and_rename", func(t *testing.T) {
			mem := inofs.NewMemFS()
			aAttr, err := mem.Mkdir(ctx, inofs.RootIno, "a", 0o755)
			if err != nil {
				t.Fatalf("Mkdir a: %v", err)
			}
			bAttr, err := mem.Mkdir(ctx, inofs.RootIno, "b", 0o755)
			if err != nil {
				t.Fatalf("Mkdir b: %v", err)
			}

			mkdirPostEntered := make(chan inofs.Attr, 1)
			mkdirPostRelease := make(chan struct{})
			var mkOnce sync.Once
			releaseMk := func() { mkOnce.Do(func() { close(mkdirPostRelease) }) }
			t.Cleanup(releaseMk)

			bBlockEntered := make(chan struct{})
			bBlockRelease := make(chan struct{})
			var bOnce sync.Once
			releaseB := func() { bOnce.Do(func() { close(bBlockRelease) }) }
			t.Cleanup(releaseB)

			inner := &interleavedRenameMkdirFS{
				BaseFS:           inofs.BaseFS{Inner: mem},
				mkdirPostName:    "x",
				mkdirPostEntered: mkdirPostEntered,
				mkdirPostRelease: mkdirPostRelease,
				cBlockName:       "b",
				cBlockEntered:    bBlockEntered,
				cBlockRelease:    bBlockRelease,
			}

			c := New(inner, Config{Exclusive: true, DirTTL: time.Hour, AttrTTL: time.Hour})
			c.dirRenameWaitTimeout = 40 * time.Millisecond
			t.Cleanup(func() { _ = c.Stop(ctx) })

			if _, err := c.Lookup(ctx, inofs.RootIno, "a"); err != nil {
				t.Fatalf("Lookup a: %v", err)
			}
			if _, err := c.Lookup(ctx, inofs.RootIno, "b"); err != nil {
				t.Fatalf("Lookup b: %v", err)
			}

			mkDone := make(chan error, 1)
			go func() {
				_, merr := c.Mkdir(ctx, aAttr.Ino, "x", 0o755)
				mkDone <- merr
			}()
			xAttr := <-mkdirPostEntered
			inner.targetDir.Store(xAttr.Ino)
			_, fh, err := mem.Create(ctx, xAttr.Ino, "payload.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("Create payload.txt: %v", err)
			}
			_ = fh.Release(ctx)

			// Move /a/x -> /b/x before Mkdir returns to record dirParent[x]=a.
			if err := c.Rename(ctx, aAttr.Ino, "x", bAttr.Ino, "x", 0); err != nil {
				t.Fatalf("Rename a/x -> b/x: %v", err)
			}
			releaseMk()
			if err := <-mkDone; err != nil {
				t.Fatalf("Mkdir x: %v", err)
			}

			// Rename /b -> /b2 while listing x: Mkdir must not have reinstalled x -> a.
			rbDone := make(chan error, 1)
			go func() {
				rbDone <- c.Rename(ctx, inofs.RootIno, "b", inofs.RootIno, "b2", 0)
			}()
			<-bBlockEntered

			if entries, err := c.ReadDir(ctx, xAttr.Ino); !errors.Is(err, inofs.ErrAgain) {
				t.Fatalf("ReadDir(x) during /b rename after interleaved Mkdir = (%+v, %v), want ErrAgain", entries, err)
			}
			if _, cached := c.meta.getDir(xAttr.Ino, time.Now()); cached {
				t.Fatal("torn [] must not be cached for x after interleaved Mkdir")
			}

			releaseB()
			if err := <-rbDone; err != nil {
				t.Fatalf("Rename(/b -> /b2): %v", err)
			}
			got, err := c.ReadDir(ctx, xAttr.Ino)
			if err != nil || len(got) != 1 || got[0].Name != "payload.txt" {
				t.Fatalf("ReadDir(x) after /b rename = (%+v, %v), want [payload.txt]", got, err)
			}
		})

		t.Run("event_attr_changed_clears_stale_dir_parent_when_old_parent_evicted", func(t *testing.T) {
			mem := inofs.NewMemFS()
			aAttr, err := mem.Mkdir(ctx, inofs.RootIno, "a", 0o755)
			if err != nil {
				t.Fatalf("Mkdir a: %v", err)
			}
			bAttr, err := mem.Mkdir(ctx, inofs.RootIno, "b", 0o755)
			if err != nil {
				t.Fatalf("Mkdir b: %v", err)
			}
			xAttr, err := mem.Mkdir(ctx, aAttr.Ino, "x", 0o755)
			if err != nil {
				t.Fatalf("Mkdir x: %v", err)
			}
			_, fh, err := mem.Create(ctx, xAttr.Ino, "payload.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("Create payload.txt: %v", err)
			}
			_ = fh.Release(ctx)

			inner := &tornRenameDirFS{
				BaseFS:          inofs.BaseFS{Inner: mem},
				targetDir:       xAttr.Ino,
				blockRenameName: "b",
				renameEntered:   make(chan struct{}),
				releaseRename:   make(chan struct{}),
				firstTornHit:    make(chan struct{}),
			}
			var releaseOnce sync.Once
			release := func() { releaseOnce.Do(func() { close(inner.releaseRename) }) }
			t.Cleanup(release)

			hub := inofs.NewEventHub()
			c := New(inner, Config{Exclusive: false, Events: hub, DirTTL: time.Hour, AttrTTL: time.Hour})
			c.dirRenameWaitTimeout = 40 * time.Millisecond
			t.Cleanup(func() { _ = c.Stop(ctx) })

			if _, err := c.Lookup(ctx, inofs.RootIno, "a"); err != nil {
				t.Fatalf("Lookup a: %v", err)
			}
			if _, err := c.Lookup(ctx, aAttr.Ino, "x"); err != nil {
				t.Fatalf("Lookup a/x: %v", err)
			}
			if _, err := c.Lookup(ctx, inofs.RootIno, "b"); err != nil {
				t.Fatalf("Lookup b: %v", err)
			}

			// Simulate peer Rename(/a/x -> /b/x) when /a was evicted from remote.nodes,
			// so only EventAttrChanged{Ino: x} is emitted for x.
			if err := mem.Rename(ctx, aAttr.Ino, "x", bAttr.Ino, "x", 0); err != nil {
				t.Fatalf("peer Rename: %v", err)
			}
			hub.Publish(inofs.CacheEvent{Kind: inofs.EventAttrChanged, Ino: xAttr.Ino})

			renameDone := make(chan error, 1)
			go func() {
				renameDone <- c.Rename(ctx, inofs.RootIno, "b", inofs.RootIno, "b2", 0)
			}()
			<-inner.renameEntered

			if entries, err := c.ReadDir(ctx, xAttr.Ino); !errors.Is(err, inofs.ErrAgain) {
				t.Fatalf("ReadDir(x) after EventAttrChanged + /b rename = (%+v, %v), want ErrAgain", entries, err)
			}
			if _, cached := c.meta.getDir(xAttr.Ino, time.Now()); cached {
				t.Fatal("torn [] must not be cached for x")
			}

			release()
			if err := <-renameDone; err != nil {
				t.Fatalf("Rename(/b): %v", err)
			}
			got, err := c.ReadDir(ctx, xAttr.Ino)
			if err != nil || len(got) != 1 || got[0].Name != "payload.txt" {
				t.Fatalf("ReadDir(x) after /b rename = (%+v, %v), want [payload.txt]", got, err)
			}
		})

		t.Run("mkdir_concurrent_cachegen_invalidates_empty_parent_listing", func(t *testing.T) {
			ctx := context.Background()
			mem := inofs.NewMemFS()
			hub := inofs.NewEventHub()

			inner := &interleavedRenameMkdirFS{
				BaseFS:           inofs.BaseFS{Inner: mem},
				mkdirPostName:    "a",
				mkdirPostEntered: make(chan inofs.Attr, 1),
				mkdirPostRelease: make(chan struct{}),
			}
			var releaseOnce sync.Once
			release := func() { releaseOnce.Do(func() { close(inner.mkdirPostRelease) }) }
			t.Cleanup(release)

			c := New(inner, Config{Exclusive: false, Events: hub, DirTTL: time.Hour, AttrTTL: time.Hour, NegativeTTL: time.Hour})
			t.Cleanup(func() { _ = c.Stop(ctx) })

			// Mkdir(root, "tree") caches "tree" as empty via markDirEmpty.
			treeAttr, err := c.Mkdir(ctx, inofs.RootIno, "tree", 0o755)
			if err != nil {
				t.Fatalf("Mkdir tree: %v", err)
			}
			// Populate a negative dentry for ("tree", "a") like mkdir -p does before Mkdir.
			if _, err := c.Lookup(ctx, treeAttr.Ino, "a"); !errors.Is(err, inofs.ErrNotFound) {
				t.Fatalf("Lookup tree/a before Mkdir: got %v, want ErrNotFound", err)
			}

			// Start Mkdir(tree, "a") and fire an unrelated SSE event while it is in flight,
			// advancing cacheGen so Mkdir takes the conservative invalidation path.
			mkdirDone := make(chan error, 1)
			go func() {
				_, merr := c.Mkdir(ctx, treeAttr.Ino, "a", 0o755)
				mkdirDone <- merr
			}()
			aAttr := <-inner.mkdirPostEntered
			hub.Publish(inofs.CacheEvent{Kind: inofs.EventDataChanged, Ino: 999999})
			release()
			if err := <-mkdirDone; err != nil {
				t.Fatalf("Mkdir tree/a: %v", err)
			}

			// Both ReadDir(tree) and Lookup(tree, "a") must observe the new child "a"
			// rather than returning the stale cached empty dir listing or negative dentry.
			got, err := c.ReadDir(ctx, treeAttr.Ino)
			if err != nil || len(got) != 1 || got[0].Name != "a" || got[0].Attr.Ino != aAttr.Ino {
				t.Fatalf("ReadDir(tree) after concurrent-cacheGen Mkdir = (%+v, %v), want [a]", got, err)
			}
			gotAttr, err := c.Lookup(ctx, treeAttr.Ino, "a")
			if err != nil || gotAttr.Ino != aAttr.Ino {
				t.Fatalf("Lookup(tree, a) after concurrent-cacheGen Mkdir = (%+v, %v), want ino=%d", gotAttr, err, aAttr.Ino)
			}
		})

		t.Run("mkdir_concurrent_same_parent_invalidates_empty_parent_listing", func(t *testing.T) {
			ctx := context.Background()
			mem := inofs.NewMemFS()
			hub := inofs.NewEventHub()

			inner := &interleavedRenameMkdirFS{
				BaseFS:           inofs.BaseFS{Inner: mem},
				mkdirPostName:    "a",
				mkdirPostEntered: make(chan inofs.Attr, 1),
				mkdirPostRelease: make(chan struct{}),
			}
			var releaseOnce sync.Once
			release := func() { releaseOnce.Do(func() { close(inner.mkdirPostRelease) }) }
			t.Cleanup(release)

			c := New(inner, Config{Exclusive: false, Events: hub, DirTTL: time.Hour, AttrTTL: time.Hour, NegativeTTL: time.Hour})
			t.Cleanup(func() { _ = c.Stop(ctx) })

			treeAttr, err := c.Mkdir(ctx, inofs.RootIno, "tree", 0o755)
			if err != nil {
				t.Fatalf("Mkdir tree: %v", err)
			}
			if _, err := c.Lookup(ctx, treeAttr.Ino, "a"); !errors.Is(err, inofs.ErrNotFound) {
				t.Fatalf("Lookup tree/a before Mkdir: got %v, want ErrNotFound", err)
			}

			mkdirDone := make(chan error, 1)
			go func() {
				_, merr := c.Mkdir(ctx, treeAttr.Ino, "a", 0o755)
				mkdirDone <- merr
			}()
			aAttr := <-inner.mkdirPostEntered
			// Concurrent mutation on the SAME parent (tree) must fence Mkdir into
			// invalidating tree's cached empty listing and negative dentry.
			bAttr, bf, err := c.Create(ctx, treeAttr.Ino, "b", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("concurrent Create(tree, b): %v", err)
			}
			_ = bf.Release(ctx)
			release()
			if err := <-mkdirDone; err != nil {
				t.Fatalf("Mkdir tree/a: %v", err)
			}

			got, err := c.ReadDir(ctx, treeAttr.Ino)
			if err != nil || len(got) != 2 || got[0].Name != "a" || got[1].Name != "b" || got[1].Ino != bAttr.Ino {
				t.Fatalf("ReadDir(tree) after same-parent concurrent Mkdir = (%+v, %v), want [a b]", got, err)
			}
			gotAttr, err := c.Lookup(ctx, treeAttr.Ino, "a")
			if err != nil || gotAttr.Ino != aAttr.Ino {
				t.Fatalf("Lookup(tree, a) after same-parent concurrent Mkdir = (%+v, %v), want ino=%d", gotAttr, err, aAttr.Ino)
			}
		})

		t.Run("rename_fence_invalidates_stale_pre_registration_identity", func(t *testing.T) {
			ctx := context.Background()
			mem := inofs.NewMemFS()
			hub := inofs.NewEventHub()
			c := New(mem, Config{Exclusive: false, Events: hub, DirTTL: time.Hour, AttrTTL: time.Hour})
			t.Cleanup(func() { _ = c.Stop(ctx) })

			aAttr, err := c.Mkdir(ctx, inofs.RootIno, "a", 0o755)
			if err != nil {
				t.Fatalf("Mkdir a: %v", err)
			}
			bAttr, err := c.Mkdir(ctx, inofs.RootIno, "b", 0o755)
			if err != nil {
				t.Fatalf("Mkdir b: %v", err)
			}
			otherAttr, err := c.Mkdir(ctx, inofs.RootIno, "other", 0o755)
			if err != nil {
				t.Fatalf("Mkdir other: %v", err)
			}
			fAttr, fh, err := c.Create(ctx, aAttr.Ino, "target", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("Create a/target: %v", err)
			}
			_ = fh.Release(ctx)

			// Unrelated mutations in another directory must NOT invalidate identities
			// or degrade a regular-file rename into a mount-wide wildcard fence.
			preUnrelated := c.snapshotRenamePre(aAttr.Ino, bAttr.Ino)
			_, ofh, err := c.Create(ctx, otherAttr.Ino, "noise", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("Create other/noise: %v", err)
			}
			_ = ofh.Release(ctx)
			unrelatedFence := c.beginRenameFence(preUnrelated, false, aAttr.Ino, bAttr.Ino, true, false, fAttr.Ino, false, false, false, 0)
			if !unrelatedFence.identitiesValid || unrelatedFence.ownActive != 0 {
				unrelatedFence.finish()
				t.Fatalf("unrelated Create invalidated rename fence: valid=%v ownActive=%d",
					unrelatedFence.identitiesValid, unrelatedFence.ownActive)
			}
			unrelatedFence.finish()

			// Capture pre-rename state before a remote namespace event replaces the file
			// identity, then call beginRenameFence with the stale file kind
			// (isPotentialDir=false). The fence must detect the drift, register wildcard
			// srcIno=0 for overlap fencing, and refuse to publish a stale dirParent link
			// in applyRenameDirParents.
			pre := c.snapshotRenamePre(aAttr.Ino, bAttr.Ino)
			hub.Publish(inofs.CacheEvent{Kind: inofs.EventEntryChanged, ParentIno: aAttr.Ino, Name: "target", Ino: fAttr.Ino})

			fence := c.beginRenameFence(pre, false, aAttr.Ino, bAttr.Ino, true, false, fAttr.Ino, false, false, false, 0)
			if fence.identitiesValid {
				fence.finish()
				t.Fatal("expected identitiesValid=false after intervening EventEntryChanged")
			}
			if fence.ownActive != 1 || len(fence.entries) != 1 || fence.entries[0].srcIno != 0 {
				fence.finish()
				t.Fatalf("expected wildcard dir-rename fence (srcIno=0), got %+v", fence.entries)
			}
			// A directory ReadDir snapshot must observe the wildcard active fence.
			_, waiters := c.snapshotDirRenameFor(bAttr.Ino)
			if len(waiters) != 1 {
				fence.finish()
				t.Fatalf("expected 1 active wildcard waiter for dir b, got %d", len(waiters))
			}

			c.applyRenameDirParents(aAttr.Ino, bAttr.Ino, true, true, fAttr.Ino, false, false, 0, true, fAttr.Ino, false, 0, false, fence)
			fence.finish()

			c.dirRenameMu.Lock()
			_, leaked := c.dirParent[fAttr.Ino]
			c.dirRenameMu.Unlock()
			if leaked {
				t.Fatal("stale identity must not be published into dirParent")
			}
		})

		t.Run("rename_expired_dentry_does_not_publish_stale_dir_parent", func(t *testing.T) {
			ctx := context.Background()
			mem := inofs.NewMemFS()
			aAttr, err := mem.Mkdir(ctx, inofs.RootIno, "a", 0o755)
			if err != nil {
				t.Fatalf("Mkdir a: %v", err)
			}
			bAttr, err := mem.Mkdir(ctx, inofs.RootIno, "b", 0o755)
			if err != nil {
				t.Fatalf("Mkdir b: %v", err)
			}
			cAttr, err := mem.Mkdir(ctx, inofs.RootIno, "c", 0o755)
			if err != nil {
				t.Fatalf("Mkdir c: %v", err)
			}
			xAttr, err := mem.Mkdir(ctx, aAttr.Ino, "x", 0o755)
			if err != nil {
				t.Fatalf("Mkdir a/x: %v", err)
			}
			_, fh, err := mem.Create(ctx, xAttr.Ino, "payload.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("Create payload.txt: %v", err)
			}
			_ = fh.Release(ctx)

			inner := &tornRenameDirFS{
				BaseFS:          inofs.BaseFS{Inner: mem},
				targetDir:       xAttr.Ino,
				blockRenameName: "c",
				renameEntered:   make(chan struct{}),
				releaseRename:   make(chan struct{}),
				firstTornHit:    make(chan struct{}),
			}
			var releaseOnce sync.Once
			release := func() { releaseOnce.Do(func() { close(inner.releaseRename) }) }
			t.Cleanup(release)

			c := New(inner, Config{Exclusive: false, EntryTTL: 15 * time.Millisecond, DirTTL: 15 * time.Millisecond, AttrTTL: time.Hour})
			c.dirRenameWaitTimeout = 40 * time.Millisecond
			t.Cleanup(func() { _ = c.Stop(ctx) })

			if _, err := c.Lookup(ctx, inofs.RootIno, "a"); err != nil {
				t.Fatalf("Lookup a: %v", err)
			}
			if _, err := c.Lookup(ctx, inofs.RootIno, "b"); err != nil {
				t.Fatalf("Lookup b: %v", err)
			}
			if _, err := c.Lookup(ctx, inofs.RootIno, "c"); err != nil {
				t.Fatalf("Lookup c: %v", err)
			}
			if _, err := c.Lookup(ctx, aAttr.Ino, "x"); err != nil {
				t.Fatalf("Lookup a/x: %v", err)
			}

			// Wait for EntryTTL/DirTTL to expire, then move X -> /c/x and create a
			// brand new directory Y at /a/x on the backend without SSE delivery.
			time.Sleep(35 * time.Millisecond)
			if err := mem.Rename(ctx, aAttr.Ino, "x", cAttr.Ino, "x", 0); err != nil {
				t.Fatalf("backend move X -> /c/x: %v", err)
			}
			if _, err := mem.Mkdir(ctx, aAttr.Ino, "x", 0o755); err != nil {
				t.Fatalf("backend mkdir new /a/x: %v", err)
			}

			// Local Rename(/a/x -> /b/x) actually moves Y on the backend. Because
			// the cached dentry (a, "x") -> X is expired, Rename must NOT publish
			// dirParent[X] = b (and must drop stale dirParent[X]).
			if err := c.Rename(ctx, aAttr.Ino, "x", bAttr.Ino, "x", 0); err != nil {
				t.Fatalf("Rename(/a/x -> /b/x): %v", err)
			}
			c.dirRenameMu.Lock()
			gotParent, hasParent := c.dirParent[xAttr.Ino]
			c.dirRenameMu.Unlock()
			if hasParent {
				t.Fatalf("expired dentry must not keep or publish dirParent[X], got %d", gotParent)
			}

			// Subsequent Rename(/c -> /c2) + concurrent ReadDir(X) returning torn []
			// must fence X conservatively (return ErrAgain and NOT cache []).
			renameDone := make(chan error, 1)
			go func() {
				renameDone <- c.Rename(ctx, inofs.RootIno, "c", inofs.RootIno, "c2", 0)
			}()
			<-inner.renameEntered

			if entries, err := c.ReadDir(ctx, xAttr.Ino); !errors.Is(err, inofs.ErrAgain) {
				t.Fatalf("ReadDir(X) during /c rename after expired-dentry rename = (%+v, %v), want ErrAgain", entries, err)
			}
			if _, cached := c.meta.getDir(xAttr.Ino, time.Now()); cached {
				t.Fatal("torn [] must not be cached for X")
			}

			release()
			if err := <-renameDone; err != nil {
				t.Fatalf("Rename(/c -> /c2): %v", err)
			}
			got, err := c.ReadDir(ctx, xAttr.Ino)
			if err != nil || len(got) != 1 || got[0].Name != "payload.txt" {
				t.Fatalf("ReadDir(X) after /c rename = (%+v, %v), want [payload.txt]", got, err)
			}
		})
	})
}

type interleavedRenameMkdirFS struct {
	inofs.BaseFS
	targetDir        atomic.Uint64
	r1OldParent      uint64
	r1PostEntered    chan struct{}
	r1PostRelease    chan struct{}
	r1Once           sync.Once
	mkdirPostName    string
	mkdirPostEntered chan inofs.Attr
	mkdirPostRelease chan struct{}
	cBlockName       string
	cBlockEntered    chan struct{}
	cBlockRelease    chan struct{}
	cInFlight        atomic.Bool
}

func (f *interleavedRenameMkdirFS) Mkdir(ctx context.Context, parent uint64, name string, mode uint32) (inofs.Attr, error) {
	attr, err := f.Inner.Mkdir(ctx, parent, name, mode)
	if err == nil && f.mkdirPostName != "" && name == f.mkdirPostName {
		f.mkdirPostEntered <- attr
		<-f.mkdirPostRelease
	}
	return attr, err
}

func (f *interleavedRenameMkdirFS) Rename(ctx context.Context, oldParent uint64, oldName string, newParent uint64, newName string, flags uint32) error {
	if f.cBlockName != "" && oldName == f.cBlockName {
		f.cInFlight.Store(true)
		close(f.cBlockEntered)
		<-f.cBlockRelease
		err := f.Inner.Rename(ctx, oldParent, oldName, newParent, newName, flags)
		f.cInFlight.Store(false)
		return err
	}
	err := f.Inner.Rename(ctx, oldParent, oldName, newParent, newName, flags)
	if err == nil && f.r1OldParent != 0 && oldParent == f.r1OldParent {
		f.r1Once.Do(func() {
			close(f.r1PostEntered)
			<-f.r1PostRelease
		})
	}
	return err
}

func (f *interleavedRenameMkdirFS) ReadDir(ctx context.Context, ino uint64) ([]inofs.DirEntry, error) {
	if target := f.targetDir.Load(); target != 0 && ino == target && f.cInFlight.Load() {
		return []inofs.DirEntry{}, nil
	}
	return f.Inner.ReadDir(ctx, ino)
}

func TestMetaCacheGetDirDoesNotFallbackToStaleEmbeddedAttrAfterInvalidate(t *testing.T) {
	t.Run("attr_enabled_never_falls_back_after_invalidate_expiry_or_eviction", func(t *testing.T) {
		now := time.Now()
		mc := newMetaCache(Config{
			AttrTTL:         time.Minute,
			EntryTTL:        time.Hour,
			DirTTL:          time.Hour,
			MaxAttrEntries:  64,
			MaxEntryEntries: 64,
			MaxDirEntries:   16,
		})

		aAttr := inofs.Attr{Ino: 10, Kind: inofs.KindRegular, Size: 27, Revision: 1}
		mc.putDir(inofs.RootIno, []inofs.DirEntry{{
			Ino:  aAttr.Ino,
			Name: "a.txt",
			Kind: inofs.KindRegular,
			Attr: &aAttr,
		}}, now)

		bAttr := inofs.Attr{Ino: 11, Kind: inofs.KindRegular, Size: 0, Revision: 1}
		mc.putAttrIfNewer(bAttr, now)
		mc.dirAddChild(inofs.RootIno, "b.txt", bAttr, now)

		// While fresh in attrMap, getDir returns live Attrs.
		entries, ok := mc.getDir(inofs.RootIno, now)
		if !ok || len(entries) != 2 {
			t.Fatalf("getDir fresh: ok=%v entries=%+v", ok, entries)
		}
		if entries[0].Attr == nil || entries[0].Attr.Size != 27 || entries[1].Attr == nil || entries[1].Attr.Size != 0 {
			t.Fatalf("unexpected fresh attrs: %+v", entries)
		}

		// After invalidateAttr (e.g. WriteAt / SetAttr / Open(O_TRUNC)), getDir MUST
		// return Attr == nil instead of frozen Size=27 / Size=0.
		mc.invalidateAttr(aAttr.Ino)
		mc.invalidateAttr(bAttr.Ino)
		entries, ok = mc.getDir(inofs.RootIno, now)
		if !ok || len(entries) != 2 {
			t.Fatalf("getDir after invalidateAttr: ok=%v entries=%+v", ok, entries)
		}
		if entries[0].Attr != nil || entries[1].Attr != nil {
			t.Fatalf("getDir fell back to stale frozen Attr after invalidateAttr: %+v", entries)
		}

		// After AttrTTL expires while DirTTL is still fresh, getDir MUST return Attr == nil.
		mc.putAttrIfNewer(inofs.Attr{Ino: aAttr.Ino, Kind: inofs.KindRegular, Size: 100, Revision: 2}, now)
		entries, ok = mc.getDir(inofs.RootIno, now.Add(2*time.Minute))
		if !ok || len(entries) != 2 {
			t.Fatalf("getDir after attr expiry: ok=%v entries=%+v", ok, entries)
		}
		if entries[0].Attr != nil || entries[1].Attr != nil {
			t.Fatalf("getDir fell back to expired Attr: %+v", entries)
		}

		// After LRU eviction from attrMap, getDir MUST return Attr == nil.
		small := newMetaCache(Config{
			AttrTTL:         time.Hour,
			EntryTTL:        time.Hour,
			DirTTL:          time.Hour,
			MaxAttrEntries:  1,
			MaxEntryEntries: 64,
			MaxDirEntries:   16,
		})
		small.putDir(inofs.RootIno, []inofs.DirEntry{{
			Ino:  aAttr.Ino,
			Name: "a.txt",
			Kind: inofs.KindRegular,
			Attr: &aAttr,
		}}, now)
		// Evict aAttr from attrMap by caching another inode.
		small.putAttrIfNewer(inofs.Attr{Ino: 99, Kind: inofs.KindRegular, Size: 5, Revision: 1}, now)
		evEntries, ok := small.getDir(inofs.RootIno, now)
		if !ok || len(evEntries) != 1 || evEntries[0].Attr != nil {
			t.Fatalf("getDir after attrMap LRU eviction: ok=%v entries=%+v, want Attr=nil", ok, evEntries)
		}
	})

	t.Run("attr_disabled_invalidates_embedded_attr_on_mut_seq_or_reset", func(t *testing.T) {
		now := time.Now()
		mc := newMetaCache(Config{
			AttrTTL:         -1,
			EntryTTL:        time.Hour,
			DirTTL:          time.Hour,
			MaxAttrEntries:  64,
			MaxEntryEntries: 64,
			MaxDirEntries:   16,
		})
		if mc.attrEnabled() {
			t.Fatal("expected attrEnabled() == false when AttrTTL < 0")
		}

		aAttr := inofs.Attr{Ino: 20, Kind: inofs.KindRegular, Size: 27, Revision: 1}
		mc.putDir(inofs.RootIno, []inofs.DirEntry{{
			Ino:  aAttr.Ino,
			Name: "a.txt",
			Kind: inofs.KindRegular,
			Attr: &aAttr,
		}}, now)
		bAttr := inofs.Attr{Ino: 21, Kind: inofs.KindRegular, Size: 12, Revision: 1}
		mc.dirAddChild(inofs.RootIno, "b.txt", bAttr, now)

		entries, ok := mc.getDir(inofs.RootIno, now)
		if !ok || len(entries) != 2 || entries[0].Attr == nil || entries[0].Attr.Size != 27 || entries[1].Attr == nil || entries[1].Attr.Size != 12 {
			t.Fatalf("getDir initial (attrDisabled): ok=%v entries=%+v", ok, entries)
		}

		// Mutating only a.txt clears a.txt's embedded attr while leaving b.txt intact.
		mc.invalidateAttr(aAttr.Ino)
		entries, ok = mc.getDir(inofs.RootIno, now)
		if !ok || len(entries) != 2 {
			t.Fatalf("getDir after invalidateAttr(a): ok=%v entries=%+v", ok, entries)
		}
		if entries[0].Attr != nil {
			t.Fatalf("a.txt returned stale embedded Attr after invalidateAttr: %+v", entries[0].Attr)
		}
		if entries[1].Attr == nil || entries[1].Attr.Size != 12 {
			t.Fatalf("unrelated b.txt lost embedded Attr: %+v", entries[1].Attr)
		}

		// Bumping attrResetGen clears remaining embedded attrs too.
		mc.mu.Lock()
		mc.attrResetGen++
		mc.mu.Unlock()
		entries, ok = mc.getDir(inofs.RootIno, now)
		if !ok || len(entries) != 2 || entries[1].Attr != nil {
			t.Fatalf("getDir after attrResetGen bump: ok=%v entries=%+v, want Attr=nil", ok, entries)
		}
	})

	t.Run("fs_readdir_after_non_batch_write_never_returns_frozen_zero_size", func(t *testing.T) {
		ctx := context.Background()
		backend := newCountingFS() // non-BatchWriter inner FS
		cfs := New(backend, Config{
			Exclusive:       true,
			AttrTTL:         time.Hour,
			EntryTTL:        time.Hour,
			DirTTL:          time.Hour,
			ReadaheadBlocks: -1,
		})
		t.Cleanup(func() { _ = cfs.Stop(ctx) })

		fAttr, fh, err := cfs.Create(ctx, inofs.RootIno, "append.log", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		// Cache directory listing while file is Size=0.
		if _, err := cfs.ReadDir(ctx, inofs.RootIno); err != nil {
			t.Fatalf("ReadDir: %v", err)
		}
		if _, err := fh.WriteAt(ctx, 0, []byte("hello world")); err != nil {
			t.Fatalf("WriteAt: %v", err)
		}
		_ = fh.Release(ctx)

		entries, err := cfs.ReadDir(ctx, inofs.RootIno)
		if err != nil || len(entries) != 1 || entries[0].Ino != fAttr.Ino {
			t.Fatalf("ReadDir after WriteAt: entries=%+v err=%v", entries, err)
		}
		if entries[0].Attr != nil {
			t.Fatalf("ReadDir returned stale frozen Attr %+v after WriteAt, want nil", entries[0].Attr)
		}
	})
}

type inflightWriteAttrFS struct {
	inofs.BaseFS
	mem *inofs.MemFS

	getAttrs atomic.Int64
	readAts  atomic.Int64

	onBeforeWriteSegments func(ctx context.Context, ino uint64)
	onBeforeSetAttr       func(ctx context.Context, ino uint64, req inofs.SetAttrRequest)
}

func (f *inflightWriteAttrFS) GetAttr(ctx context.Context, ino uint64) (inofs.Attr, error) {
	f.getAttrs.Add(1)
	return f.mem.GetAttr(ctx, ino)
}

func (f *inflightWriteAttrFS) ReadAt(ctx context.Context, ino uint64, off int64, dst []byte) (int, error) {
	f.readAts.Add(1)
	return f.mem.ReadAt(ctx, ino, off, dst)
}

func (f *inflightWriteAttrFS) WriteSegments(ctx context.Context, ino uint64, segs []inofs.WriteSegment, expectedSize *int64) (inofs.Attr, error) {
	if f.onBeforeWriteSegments != nil {
		f.onBeforeWriteSegments(ctx, ino)
	}
	return f.mem.WriteSegments(ctx, ino, segs, expectedSize)
}

func (f *inflightWriteAttrFS) SetAttr(ctx context.Context, ino uint64, req inofs.SetAttrRequest) (inofs.Attr, error) {
	if f.onBeforeSetAttr != nil {
		f.onBeforeSetAttr(ctx, ino, req)
	}
	return f.mem.SetAttr(ctx, ino, req)
}

func TestCacheWriteSegmentsInvalidatesAttrWhileInFlight(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	backend := &inflightWriteAttrFS{
		BaseFS: inofs.BaseFS{Inner: mem},
		mem:    mem,
	}
	cfs := New(backend, Config{
		Exclusive:       true,
		AttrTTL:         time.Hour,
		EntryTTL:        time.Hour,
		DirTTL:          time.Hour,
		BlockSize:       4096,
		ReadaheadBlocks: -1,
	})
	t.Cleanup(func() { _ = cfs.Stop(ctx) })

	attr, fh, err := cfs.Create(ctx, inofs.RootIno, "doc.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	_ = fh.Release(ctx)

	seed := []byte("0123456789")
	seedSz := int64(len(seed))
	if _, err := cfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: seed}}, &seedSz); err != nil {
		t.Fatalf("seed WriteSegments: %v", err)
	}
	// Warm directory cache too.
	if _, err := cfs.ReadDir(ctx, inofs.RootIno); err != nil {
		t.Fatalf("ReadDir: %v", err)
	}

	// Verify L1 GetAttr hit before in-flight WriteSegments.
	gaBefore := backend.getAttrs.Load()
	got, err := cfs.GetAttr(ctx, attr.Ino)
	if err != nil || got.Size != 10 || backend.getAttrs.Load() != gaBefore {
		t.Fatalf("warm GetAttr: got=(%+v, %v) backendDelta=%d", got, err, backend.getAttrs.Load()-gaBefore)
	}

	// Part 1: WriteSegments invalidates attrMap BEFORE ForwardWriteSegments runs.
	wsEntered := make(chan struct{})
	wsRelease := make(chan struct{})
	var wsOnce sync.Once
	backend.onBeforeWriteSegments = func(_ context.Context, _ uint64) {
		wsOnce.Do(func() {
			close(wsEntered)
			<-wsRelease
		})
	}
	var releaseWSOnce sync.Once
	releaseWS := func() { releaseWSOnce.Do(func() { close(wsRelease) }) }
	t.Cleanup(releaseWS)

	wsDone := make(chan error, 1)
	go func() {
		_, werr := cfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 10, Data: []byte("abcde")}}, nil)
		wsDone <- werr
	}()
	<-wsEntered

	// While WriteSegments is in flight:
	// 1. attrMap must NOT contain the stale pre-write attr.
	if stale, ok := cfs.meta.getAttr(attr.Ino, time.Now()); ok {
		t.Fatalf("attrMap still served stale attr %+v while WriteSegments is in flight", stale)
	}
	// 2. GetAttr must bypass stale L1 and hit backend (and NOT repopulate L1 while write is active).
	gaDuring := backend.getAttrs.Load()
	if _, err := cfs.GetAttr(ctx, attr.Ino); err != nil {
		t.Fatalf("GetAttr during in-flight WriteSegments: %v", err)
	}
	if backend.getAttrs.Load() != gaDuring+1 {
		t.Fatalf("GetAttr during in-flight WriteSegments did not bypass L1: delta=%d, want 1", backend.getAttrs.Load()-gaDuring)
	}
	if _, repopulated := cfs.meta.getAttr(attr.Ino, time.Now()); repopulated {
		t.Fatal("GetAttr during in-flight WriteSegments must not repopulate L1 attrMap")
	}
	// 3. Cached ReadDir must return Attr == nil rather than stale Size=10.
	dirEntries, err := cfs.ReadDir(ctx, inofs.RootIno)
	if err != nil || len(dirEntries) != 1 || dirEntries[0].Attr != nil {
		t.Fatalf("ReadDir during in-flight WriteSegments = (%+v, %v), want Attr=nil", dirEntries, err)
	}

	releaseWS()
	if err := <-wsDone; err != nil {
		t.Fatalf("WriteSegments: %v", err)
	}
	backend.onBeforeWriteSegments = nil

	// After WriteSegments commits, attrMap is repopulated with Size=15 and write-through
	// continuity preserved (0 backend GetAttr and 0 backend ReadAt).
	gaAfter := backend.getAttrs.Load()
	gotAfter, err := cfs.GetAttr(ctx, attr.Ino)
	if err != nil || gotAfter.Size != 15 || backend.getAttrs.Load() != gaAfter {
		t.Fatalf("post-WriteSegments GetAttr: got=(%+v, %v) backendDelta=%d, want Size=15 delta=0",
			gotAfter, err, backend.getAttrs.Load()-gaAfter)
	}
	readsBefore := backend.readAts.Load()
	buf := make([]byte, 32)
	n, err := cfs.ReadAt(ctx, attr.Ino, 0, buf)
	if err != nil || string(buf[:n]) != "0123456789abcde" || backend.readAts.Load() != readsBefore {
		t.Fatalf("post-WriteSegments write-through ReadAt: got=%q err=%v readDelta=%d",
			string(buf[:n]), err, backend.readAts.Load()-readsBefore)
	}

	// Part 2: SetAttr(Size != nil) also invalidates attrMap BEFORE Inner.SetAttr runs.
	saEntered := make(chan struct{})
	saRelease := make(chan struct{})
	var saOnce sync.Once
	backend.onBeforeSetAttr = func(_ context.Context, _ uint64, req inofs.SetAttrRequest) {
		if req.Size != nil {
			saOnce.Do(func() {
				close(saEntered)
				<-saRelease
			})
		}
	}
	var releaseSAOnce sync.Once
	releaseSA := func() { releaseSAOnce.Do(func() { close(saRelease) }) }
	t.Cleanup(releaseSA)

	newSz := int64(5)
	saDone := make(chan error, 1)
	go func() {
		_, serr := cfs.SetAttr(ctx, attr.Ino, inofs.SetAttrRequest{Size: &newSz})
		saDone <- serr
	}()
	<-saEntered

	if stale, ok := cfs.meta.getAttr(attr.Ino, time.Now()); ok {
		t.Fatalf("attrMap still served stale attr %+v while SetAttr(Size) is in flight", stale)
	}
	gaDuringSA := backend.getAttrs.Load()
	if _, err := cfs.GetAttr(ctx, attr.Ino); err != nil {
		t.Fatalf("GetAttr during in-flight SetAttr(Size): %v", err)
	}
	if backend.getAttrs.Load() != gaDuringSA+1 {
		t.Fatalf("GetAttr during in-flight SetAttr(Size) did not bypass L1: delta=%d, want 1", backend.getAttrs.Load()-gaDuringSA)
	}

	releaseSA()
	if err := <-saDone; err != nil {
		t.Fatalf("SetAttr(Size): %v", err)
	}
	backend.onBeforeSetAttr = nil

	gaAfterSA := backend.getAttrs.Load()
	gotAfterSA, err := cfs.GetAttr(ctx, attr.Ino)
	if err != nil || gotAfterSA.Size != 5 || backend.getAttrs.Load() != gaAfterSA {
		t.Fatalf("post-SetAttr(Size) GetAttr: got=(%+v, %v) backendDelta=%d, want Size=5 delta=0",
			gotAfterSA, err, backend.getAttrs.Load()-gaAfterSA)
	}
	readsBeforeSA := backend.readAts.Load()
	n, err = cfs.ReadAt(ctx, attr.Ino, 0, buf)
	if err != nil || string(buf[:n]) != "01234" || backend.readAts.Load() != readsBeforeSA {
		t.Fatalf("post-SetAttr(Size) write-through ReadAt: got=%q err=%v readDelta=%d",
			string(buf[:n]), err, backend.readAts.Load()-readsBeforeSA)
	}
}

func TestCacheUnrelatedSiblingRenameLoopDoesNotFailMkdirAndReadDirWithEAgain(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	c := New(mem, Config{
		Exclusive:       true,
		AttrTTL:         time.Hour,
		EntryTTL:        time.Hour,
		DirTTL:          time.Hour,
		NegativeTTL:     time.Hour,
		ReadaheadBlocks: -1,
	})
	c.dirRenameWaitTimeout = 100 * time.Millisecond
	t.Cleanup(func() { _ = c.Stop(ctx) })

	siblingRoot, err := c.Mkdir(ctx, inofs.RootIno, "sibling", 0o755)
	if err != nil {
		t.Fatalf("Mkdir sibling: %v", err)
	}
	dAttr, err := c.Mkdir(ctx, siblingRoot.Ino, "dA", 0o755)
	if err != nil {
		t.Fatalf("Mkdir sibling/dA: %v", err)
	}
	_, dfh, err := c.Create(ctx, dAttr.Ino, "keep.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("Create sibling/dA/keep.txt: %v", err)
	}
	_ = dfh.Release(ctx)

	otherRoot, err := c.Mkdir(ctx, inofs.RootIno, "other", 0o755)
	if err != nil {
		t.Fatalf("Mkdir other: %v", err)
	}
	workRoot, err := c.Mkdir(ctx, inofs.RootIno, "work", 0o755)
	if err != nil {
		t.Fatalf("Mkdir work: %v", err)
	}

	stop := make(chan struct{})
	var stopOnce sync.Once
	stopWorkers := func() { stopOnce.Do(func() { close(stop) }) }
	t.Cleanup(stopWorkers)

	var renameCount atomic.Int64
	var workerErr atomic.Value
	recordErr := func(err error) {
		if err != nil {
			workerErr.CompareAndSwap(nil, err)
		}
	}

	var wg sync.WaitGroup
	// Goroutine 1: tight continuous sibling directory rename loop dA <-> dB
	// (mirrors pjdfstest rename/02.t + rename/09.t).
	wg.Add(1)
	go func() {
		defer wg.Done()
		src, dst := "dA", "dB"
		for {
			select {
			case <-stop:
				return
			default:
			}
			// Re-lookup before rename just like FUSE kernel / POSIX does so src is warm.
			if _, lerr := c.Lookup(ctx, siblingRoot.Ino, src); lerr != nil {
				recordErr(fmt.Errorf("sibling Lookup(%s): %w", src, lerr))
				return
			}
			if rerr := c.Rename(ctx, siblingRoot.Ino, src, siblingRoot.Ino, dst, 0); rerr != nil {
				recordErr(fmt.Errorf("sibling Rename(%s->%s): %w", src, dst, rerr))
				return
			}
			renameCount.Add(1)
			src, dst = dst, src
		}
	}()

	// Goroutine 2: concurrent file Create / WriteAt / SetAttr / Unlink in /other
	// continuously advancing global cacheGen.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			name := fmt.Sprintf("f-%d", i%16)
			fa, fh, cerr := c.Create(ctx, otherRoot.Ino, name, 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if cerr != nil {
				recordErr(fmt.Errorf("other Create(%s): %w", name, cerr))
				return
			}
			if _, werr := fh.WriteAt(ctx, 0, []byte("payload")); werr != nil {
				_ = fh.Release(ctx)
				recordErr(fmt.Errorf("other WriteAt(%s): %w", name, werr))
				return
			}
			_ = fh.Release(ctx)
			mode := uint32(0o600)
			if _, serr := c.SetAttr(ctx, fa.Ino, inofs.SetAttrRequest{Mode: &mode}); serr != nil {
				recordErr(fmt.Errorf("other SetAttr(%s): %w", name, serr))
				return
			}
			if uerr := c.Unlink(ctx, otherRoot.Ino, name); uerr != nil {
				recordErr(fmt.Errorf("other Unlink(%s): %w", name, uerr))
				return
			}
		}
	}()

	// Wait until sibling renames are actively spinning.
	waitUntil(t, 2*time.Second, "sibling rename loop warmup", func() bool {
		return renameCount.Load() >= 10
	})

	// Main worker: repeatedly build a 20-level deep directory tree via Mkdir,
	// force uncached ReadDir + ReadDirPage on every level, verify dirParent stays
	// intact for all 20 levels, then Rmdir bottom-up.
	const (
		rounds = 15
		depth  = 20
	)
	for round := range rounds {
		roundName := fmt.Sprintf("r-%d", round)
		roundAttr, err := c.Mkdir(ctx, workRoot.Ino, roundName, 0o755)
		if err != nil {
			t.Fatalf("round %d Mkdir(%s): %v", round, roundName, err)
		}

		inos := make([]uint64, depth)
		parents := make([]uint64, depth)
		names := make([]string, depth)
		curParent := roundAttr.Ino
		for level := range depth {
			name := fmt.Sprintf("n%02d", level+1)
			dirAttr, merr := c.Mkdir(ctx, curParent, name, 0o755)
			if merr != nil {
				t.Fatalf("round %d level %d Mkdir(%s): %v", round, level, name, merr)
			}
			inos[level] = dirAttr.Ino
			parents[level] = curParent
			names[level] = name

			// Force an uncached backend ReadDir and ReadDirPage to exercise the
			// dir-rename overlap check on every single level!
			c.meta.invalidateDirListingOnly(dirAttr.Ino)
			if _, rerr := c.ReadDir(ctx, dirAttr.Ino); rerr != nil {
				t.Fatalf("round %d level %d ReadDir(%s) failed (want 0 ErrAgain): %v", round, level, name, rerr)
			}
			c.meta.invalidateDirListingOnly(dirAttr.Ino)
			if _, perr := c.ReadDirPage(ctx, dirAttr.Ino, "", 64); perr != nil {
				t.Fatalf("round %d level %d ReadDirPage(%s) failed (want 0 ErrAgain): %v", round, level, name, perr)
			}

			curParent = dirAttr.Ino
		}

		// Verify dirParent remained intact for all 20 levels!
		c.dirRenameMu.Lock()
		for level := range depth {
			gotP, ok := c.dirParent[inos[level]]
			if !ok || gotP != parents[level] {
				c.dirRenameMu.Unlock()
				t.Fatalf("round %d level %d: dirParent[%d] = (%d, %v), want (%d, true)",
					round, level, inos[level], gotP, ok, parents[level])
			}
		}
		c.dirRenameMu.Unlock()

		// Remove all 20 levels bottom-up with uncached ReadDir before each Rmdir.
		for level := depth - 1; level >= 0; level-- {
			c.meta.invalidateDirListingOnly(inos[level])
			entries, rerr := c.ReadDir(ctx, inos[level])
			if rerr != nil || len(entries) != 0 {
				t.Fatalf("round %d level %d pre-Rmdir ReadDir = (%+v, %v), want empty", round, level, entries, rerr)
			}
			if rmerr := c.Rmdir(ctx, parents[level], names[level]); rmerr != nil {
				t.Fatalf("round %d level %d Rmdir(%s): %v", round, level, names[level], rmerr)
			}
		}
		if rmerr := c.Rmdir(ctx, workRoot.Ino, roundName); rmerr != nil {
			t.Fatalf("round %d Rmdir(%s): %v", round, roundName, rmerr)
		}
	}

	// Ensure sibling loop ran hundreds of times and never evicted dirRenameRecent.
	waitUntil(t, 2*time.Second, "sibling rename loop >= 300 iterations", func() bool {
		return renameCount.Load() >= 300
	})
	stopWorkers()
	wg.Wait()

	if err, _ := workerErr.Load().(error); err != nil {
		t.Fatalf("background worker failed: %v", err)
	}
	c.dirRenameMu.Lock()
	evicted := c.dirRenameEvictedSeq
	recentLen := len(c.dirRenameRecent)
	c.dirRenameMu.Unlock()
	if evicted != 0 {
		t.Fatalf("dirRenameEvictedSeq = %d after %d sibling renames (recentLen=%d), want 0",
			evicted, renameCount.Load(), recentLen)
	}
}

type stagedWriteSegmentsFS struct {
	inofs.BaseFS
	mem *inofs.MemFS

	onAfterWriteSegments  func(ctx context.Context, ino uint64, segs []inofs.WriteSegment, attr inofs.Attr)
	onBeforeWriteSegments func(ctx context.Context, ino uint64, segs []inofs.WriteSegment)
	onBeforeReadAt        func(ctx context.Context, ino uint64, off int64, dstLen int)
	onAfterCreate         func(ctx context.Context, parent uint64, name string, flags uint32, attr inofs.Attr)
	onAfterCreateErr      func(ctx context.Context, parent uint64, name string, flags uint32, attr inofs.Attr) error
}

func (f *stagedWriteSegmentsFS) Create(ctx context.Context, parent uint64, name string, mode uint32, flags uint32) (inofs.Attr, inofs.File, error) {
	attr, file, err := f.mem.Create(ctx, parent, name, mode, flags)
	if err == nil {
		if f.onAfterCreate != nil {
			f.onAfterCreate(ctx, parent, name, flags, attr)
		}
		if f.onAfterCreateErr != nil {
			if cerr := f.onAfterCreateErr(ctx, parent, name, flags, attr); cerr != nil {
				if file != nil {
					_ = file.Release(ctx)
				}
				return inofs.Attr{}, nil, cerr
			}
		}
	}
	return attr, file, err
}

func (f *stagedWriteSegmentsFS) ReadAt(ctx context.Context, ino uint64, off int64, dst []byte) (int, error) {
	if f.onBeforeReadAt != nil {
		f.onBeforeReadAt(ctx, ino, off, len(dst))
	}
	return f.mem.ReadAt(ctx, ino, off, dst)
}

func (f *stagedWriteSegmentsFS) WriteSegments(ctx context.Context, ino uint64, segs []inofs.WriteSegment, expectedSize *int64) (inofs.Attr, error) {
	if f.onBeforeWriteSegments != nil {
		f.onBeforeWriteSegments(ctx, ino, segs)
	}
	attr, err := f.mem.WriteSegments(ctx, ino, segs, expectedSize)
	if err == nil && f.onAfterWriteSegments != nil {
		f.onAfterWriteSegments(ctx, ino, segs, attr)
	}
	return attr, err
}

func TestCacheOverlappingWritesPreserveRevisionHighWaterMarkAndBypassActiveL1(t *testing.T) {
	t.Run("delayed_write_a_rev2_after_b_rev3_while_c_active", func(t *testing.T) {
		ctx := context.Background()
		mem := inofs.NewMemFS()
		aCommitted := make(chan struct{})
		releaseA := make(chan struct{})
		cEntered := make(chan struct{})
		releaseC := make(chan struct{})

		var aOnce, cOnce sync.Once
		var releaseAOnce, releaseCOnce sync.Once
		unblockA := func() { releaseAOnce.Do(func() { close(releaseA) }) }
		unblockC := func() { releaseCOnce.Do(func() { close(releaseC) }) }
		t.Cleanup(unblockA)
		t.Cleanup(unblockC)

		backend := &stagedWriteSegmentsFS{
			BaseFS: inofs.BaseFS{Inner: mem},
			mem:    mem,
			onAfterWriteSegments: func(_ context.Context, _ uint64, segs []inofs.WriteSegment, _ inofs.Attr) {
				// Write A commits rev 2 (offset 0, 10 bytes) then delays its response.
				if len(segs) == 1 && segs[0].Offset == 0 {
					aOnce.Do(func() {
						close(aCommitted)
						<-releaseA
					})
				}
			},
			onBeforeWriteSegments: func(_ context.Context, _ uint64, segs []inofs.WriteSegment) {
				// Write C pauses in flight after invalidating attrMap, before committing rev 4.
				if len(segs) == 1 && segs[0].Offset == 30 {
					cOnce.Do(func() {
						close(cEntered)
						<-releaseC
					})
				}
			},
		}

		c := New(backend, Config{
			Exclusive:       true,
			AttrTTL:         time.Hour,
			EntryTTL:        time.Hour,
			DirTTL:          time.Hour,
			BlockSize:       4096,
			ReadaheadBlocks: -1,
		})
		t.Cleanup(func() { _ = c.Stop(ctx) })

		attr, fh, err := c.Create(ctx, inofs.RootIno, "doc.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		_ = fh.Release(ctx)

		// 1. Write A commits rev 2 (size 10), then delays returning to cache.FS.
		aDone := make(chan inofs.Attr, 1)
		aErr := make(chan error, 1)
		go func() {
			got, werr := c.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{
				Offset: 0,
				Data:   bytes.Repeat([]byte("A"), 10),
			}}, nil)
			if werr != nil {
				aErr <- werr
				return
			}
			aDone <- got
		}()
		<-aCommitted

		// 2. Write B commits rev 3 (size 30) and finishes while A is still delayed.
		bAttr, err := c.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{
			Offset: 10,
			Data:   bytes.Repeat([]byte("B"), 20),
		}}, nil)
		if err != nil {
			t.Fatalf("Write B: %v", err)
		}
		if bAttr.Size != 30 || bAttr.Revision <= attr.Revision+1 {
			t.Fatalf("unexpected Write B attr: %+v", bAttr)
		}
		c.meta.mu.Lock()
		maxRevAfterB := c.meta.inoMaxRev[attr.Ino]
		c.meta.mu.Unlock()
		if maxRevAfterB != bAttr.Revision {
			t.Fatalf("inoMaxRev after Write B = %d, want %d", maxRevAfterB, bAttr.Revision)
		}

		// 3. Write C starts (invalidating attrMap) and pauses while still active.
		cDone := make(chan inofs.Attr, 1)
		cErr := make(chan error, 1)
		go func() {
			got, werr := c.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{
				Offset: 30,
				Data:   bytes.Repeat([]byte("C"), 30),
			}}, nil)
			if werr != nil {
				cErr <- werr
				return
			}
			cDone <- got
		}()
		<-cEntered

		// 4. Write A's delayed rev 2 response returns while Write C is still active.
		unblockA()
		select {
		case err := <-aErr:
			t.Fatalf("Write A failed: %v", err)
		case aAttr := <-aDone:
			if aAttr.Size != 10 || aAttr.Revision >= bAttr.Revision {
				t.Fatalf("unexpected Write A attr: %+v (B=%+v)", aAttr, bAttr)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Write A timed out")
		}

		// attrMap must NOT be poisoned with Write A's stale rev 2 / size 10.
		if leaked, ok := c.meta.getAttr(attr.Ino, time.Now()); ok {
			t.Fatalf("delayed Write A poisoned attrMap while Write C is active: %+v", leaked)
		}

		// Readers (GetAttr & Lookup) must never observe rev 2's older size 10.
		gotGA, err := c.GetAttr(ctx, attr.Ino)
		if err != nil || gotGA.Size != 30 || gotGA.Revision != bAttr.Revision {
			t.Fatalf("GetAttr while Write C active = (%+v, %v), want size=30 rev=%d", gotGA, err, bAttr.Revision)
		}
		gotLookup, err := c.Lookup(ctx, inofs.RootIno, "doc.txt")
		if err != nil || gotLookup.Size != 30 || gotLookup.Revision != bAttr.Revision {
			t.Fatalf("Lookup while Write C active = (%+v, %v), want size=30 rev=%d", gotLookup, err, bAttr.Revision)
		}

		// Even if an attrMap entry existed while Write C is active, GetAttr and
		// Lookup fast-path L1 hits must bypass attrMap while isWriteActive is true.
		c.meta.putAttrIfNewer(inofs.Attr{Ino: attr.Ino, Kind: inofs.KindRegular, Size: 999, Revision: bAttr.Revision}, time.Now())
		gotGA2, err := c.GetAttr(ctx, attr.Ino)
		if err != nil || gotGA2.Size != 30 {
			t.Fatalf("GetAttr did not bypass attrMap while write active: got=(%+v, %v), want size=30", gotGA2, err)
		}
		gotLookup2, err := c.Lookup(ctx, inofs.RootIno, "doc.txt")
		if err != nil || gotLookup2.Size != 30 {
			t.Fatalf("Lookup did not bypass attrMap while write active: got=(%+v, %v), want size=30", gotLookup2, err)
		}

		// 5. Complete Write C and verify final state (size 60, rev 4, exact bytes).
		unblockC()
		select {
		case err := <-cErr:
			t.Fatalf("Write C failed: %v", err)
		case cAttr := <-cDone:
			if cAttr.Size != 60 || cAttr.Revision <= bAttr.Revision {
				t.Fatalf("unexpected Write C attr: %+v", cAttr)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Write C timed out")
		}

		finalAttr, err := c.GetAttr(ctx, attr.Ino)
		if err != nil || finalAttr.Size != 60 {
			t.Fatalf("final GetAttr = (%+v, %v), want size=60", finalAttr, err)
		}
		buf := make([]byte, 64)
		n, err := c.ReadAt(ctx, attr.Ino, 0, buf)
		want := string(bytes.Repeat([]byte("A"), 10)) + string(bytes.Repeat([]byte("B"), 20)) + string(bytes.Repeat([]byte("C"), 30))
		if err != nil || string(buf[:n]) != want {
			t.Fatalf("final ReadAt = (%q, %v), want %q", string(buf[:n]), err, want)
		}
	})

	t.Run("meta_inoMaxRev_survives_invalidate_and_clears_on_remove_or_reset", func(t *testing.T) {
		now := time.Now()
		mc := newMetaCache(Config{
			AttrTTL:         time.Hour,
			EntryTTL:        time.Hour,
			DirTTL:          time.Hour,
			MaxAttrEntries:  64,
			MaxEntryEntries: 64,
			MaxDirEntries:   16,
		})

		rev3 := inofs.Attr{Ino: 77, Kind: inofs.KindRegular, Size: 30, Revision: 3}
		rev2 := inofs.Attr{Ino: 77, Kind: inofs.KindRegular, Size: 10, Revision: 2}
		rev4 := inofs.Attr{Ino: 77, Kind: inofs.KindRegular, Size: 60, Revision: 4}

		mc.putAttrIfNewer(rev3, now)
		mc.invalidateAttr(77)

		// After invalidateAttr, rev2 must still be rejected by inoMaxRev=3.
		mc.putAttrIfNewer(rev2, now)
		if got, ok := mc.getAttr(77, now); ok {
			t.Fatalf("stale rev2 installed after invalidateAttr: %+v", got)
		}

		// Stale ReadDir entry with rev2 must also be rejected.
		mc.putDir(inofs.RootIno, []inofs.DirEntry{{
			Ino:  77,
			Name: "f.txt",
			Kind: inofs.KindRegular,
			Attr: &rev2,
		}}, now)
		if got, ok := mc.getAttr(77, now); ok {
			t.Fatalf("stale rev2 installed by putDir after invalidateAttr: %+v", got)
		}
		if entries, ok := mc.getDir(inofs.RootIno, now); !ok || len(entries) != 1 || entries[0].Attr != nil {
			t.Fatalf("getDir returned stale rev2 attr: ok=%v entries=%+v", ok, entries)
		}

		// Newer rev4 succeeds.
		mc.putAttrIfNewer(rev4, now)
		if got, ok := mc.getAttr(77, now); !ok || got.Revision != 4 || got.Size != 60 {
			t.Fatalf("rev4 getAttr = (%+v, %v), want rev=4 size=60", got, ok)
		}

		// EventInodeRemoved (forgetInoRev) allows a recycled inode at rev1 to cache again.
		mc.invalidateAttr(77)
		mc.forgetInoRev(77)
		rev1 := inofs.Attr{Ino: 77, Kind: inofs.KindRegular, Size: 1, Revision: 1}
		mc.putAttrIfNewer(rev1, now)
		if got, ok := mc.getAttr(77, now); !ok || got.Revision != 1 || got.Size != 1 {
			t.Fatalf("post-forgetInoRev rev1 getAttr = (%+v, %v), want rev=1 size=1", got, ok)
		}

		// resetAll clears inoMaxRev as well.
		mc.putAttrIfNewer(rev4, now)
		mc.resetAll()
		mc.putAttrIfNewer(rev1, now)
		if got, ok := mc.getAttr(77, now); !ok || got.Revision != 1 {
			t.Fatalf("post-resetAll rev1 getAttr = (%+v, %v), want rev=1", got, ok)
		}
	})
}

func TestCacheReadAtDuringActiveWriteAndSetAttrModeNeverMixesStaleL1Blocks(t *testing.T) {
	const blockSize = 4096

	for _, tc := range []struct {
		name        string
		concurrency int
		runSetAttr  bool
	}{
		{name: "parallel_with_setattr_mode", concurrency: 4, runSetAttr: true},
		{name: "sequential_with_setattr_mode", concurrency: 1, runSetAttr: true},
		{name: "parallel_without_setattr_mode", concurrency: 4, runSetAttr: false},
		{name: "sequential_without_setattr_mode", concurrency: 1, runSetAttr: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			mem := inofs.NewMemFS()
			committed := make(chan struct{})
			releaseWrite := make(chan struct{})
			var writeOnce, releaseOnce sync.Once
			unblockWrite := func() { releaseOnce.Do(func() { close(releaseWrite) }) }
			t.Cleanup(unblockWrite)

			backend := &stagedWriteSegmentsFS{
				BaseFS: inofs.BaseFS{Inner: mem},
				mem:    mem,
				onAfterWriteSegments: func(_ context.Context, _ uint64, segs []inofs.WriteSegment, _ inofs.Attr) {
					if len(segs) == 1 && len(segs[0].Data) == 3*blockSize {
						writeOnce.Do(func() {
							close(committed)
							<-releaseWrite
						})
					}
				},
			}

			c := New(backend, Config{
				Exclusive:               true,
				AttrTTL:                 time.Hour,
				EntryTTL:                time.Hour,
				DirTTL:                  time.Hour,
				BlockSize:               blockSize,
				ParallelReadConcurrency: tc.concurrency,
				ReadaheadBlocks:         -1,
			})
			t.Cleanup(func() { _ = c.Stop(ctx) })

			attr, fh, err := c.Create(ctx, inofs.RootIno, "mix.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("Create: %v", err)
			}
			_ = fh.Release(ctx)

			// 1. Seed and cache 8 KiB of 'A' (2 blocks) in L1.
			seedA := bytes.Repeat([]byte{'A'}, 2*blockSize)
			szA := int64(len(seedA))
			if _, err := c.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: seedA}}, &szA); err != nil {
				t.Fatalf("seed WriteSegments: %v", err)
			}
			if !c.data.hasBlock(attr.Ino, 0) || !c.data.hasBlock(attr.Ino, 1) {
				t.Fatal("expected blocks 0 and 1 cached in L1 after seed write")
			}

			// 2. Replace with 12 KiB of 'B' (3 blocks), holding WriteSegments response after backend commit.
			payloadB := bytes.Repeat([]byte{'B'}, 3*blockSize)
			szB := int64(len(payloadB))
			writeDone := make(chan error, 1)
			go func() {
				_, werr := c.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: payloadB}}, &szB)
				writeDone <- werr
			}()
			<-committed

			// 3. Optionally complete metadata-only SetAttr(Mode) while WriteSegments is still active.
			if tc.runSetAttr {
				newMode := uint32(0o600)
				if _, err := c.SetAttr(ctx, attr.Ino, inofs.SetAttrRequest{Mode: &newMode}); err != nil {
					t.Fatalf("SetAttr(Mode): %v", err)
				}
			}

			// 4. Read all 12 KiB while WriteSegments is still active: must return 12 KiB of 'B'.
			got := make([]byte, 3*blockSize)
			n, err := c.ReadAt(ctx, attr.Ino, 0, got)
			if err != nil {
				t.Fatalf("ReadAt during active write: %v", err)
			}
			if n != len(payloadB) || !bytes.Equal(got[:n], payloadB) {
				t.Fatalf("ReadAt during active write returned stale/mixed data: len=%d first=%q mid=%q last=%q, want 12KiB of 'B'",
					n, got[0:1], got[blockSize:blockSize+1], got[2*blockSize:2*blockSize+1])
			}

			// 5. Release WriteSegments and verify post-write data + mode integrity.
			unblockWrite()
			if err := <-writeDone; err != nil {
				t.Fatalf("WriteSegments: %v", err)
			}
			if tc.runSetAttr {
				postAttr, err := c.GetAttr(ctx, attr.Ino)
				if err != nil || postAttr.Mode != 0o600 || postAttr.Size != szB {
					t.Fatalf("post-write GetAttr = (%+v, %v), want mode=0600 size=%d", postAttr, err, szB)
				}
			}
			gotAfter := make([]byte, 3*blockSize)
			n, err = c.ReadAt(ctx, attr.Ino, 0, gotAfter)
			if err != nil || n != len(payloadB) || !bytes.Equal(gotAfter[:n], payloadB) {
				t.Fatalf("post-write ReadAt mismatch: n=%d err=%v", n, err)
			}
		})
	}

	// Verify that even when no write is active and attrMap was invalidated,
	// ReadAt still validates L1 blocks against inoMaxRev in both parallel and sequential paths.
	for _, concurrency := range []int{4, 1} {
		t.Run(fmt.Sprintf("inactive_write_attr_invalidated_uses_maxRev_c%d", concurrency), func(t *testing.T) {
			ctx := context.Background()
			mem := inofs.NewMemFS()
			c := New(mem, Config{
				Exclusive:               true,
				AttrTTL:                 time.Hour,
				EntryTTL:                time.Hour,
				DirTTL:                  time.Hour,
				BlockSize:               blockSize,
				ParallelReadConcurrency: concurrency,
				ReadaheadBlocks:         -1,
			})
			t.Cleanup(func() { _ = c.Stop(ctx) })

			attr, fh, err := c.Create(ctx, inofs.RootIno, "maxrev.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("Create: %v", err)
			}
			_ = fh.Release(ctx)

			seedA := bytes.Repeat([]byte{'A'}, 2*blockSize)
			szA := int64(len(seedA))
			a1, err := c.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: seedA}}, &szA)
			if err != nil {
				t.Fatalf("seed WriteSegments: %v", err)
			}

			// Backend advances directly to 12 KiB of 'B' (rev+1), attrMap is empty,
			// but inoMaxRev has observed the newer revision.
			payloadB := bytes.Repeat([]byte{'B'}, 3*blockSize)
			szB := int64(len(payloadB))
			bAttr, err := mem.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: payloadB}}, &szB)
			if err != nil {
				t.Fatalf("backend WriteSegments: %v", err)
			}
			if bAttr.Revision <= a1.Revision {
				t.Fatalf("expected revision advance: a1=%d b=%d", a1.Revision, bAttr.Revision)
			}
			c.meta.invalidateAttr(attr.Ino)
			c.meta.observeRev(attr.Ino, bAttr.Revision)

			got := make([]byte, 3*blockSize)
			n, err := c.ReadAt(ctx, attr.Ino, 0, got)
			if err != nil || n != len(payloadB) || !bytes.Equal(got[:n], payloadB) {
				t.Fatalf("ReadAt with invalidated attrMap and advanced inoMaxRev: n=%d err=%v first=%q last=%q",
					n, err, got[0:1], got[2*blockSize:2*blockSize+1])
			}
		})
	}
}

// nonBatchHookFS exposes inofs.Filesystem without inofs.BatchWriter so tests
// exercise cache.FS.WriteAt's non-BatchWriter ext-write fencing path.
type nonBatchHookFS struct {
	inofs.BaseFS
	mem            *inofs.MemFS
	onBeforeReadAt func(ctx context.Context, ino uint64, off int64, dstLen int)
}

func (f *nonBatchHookFS) ReadAt(ctx context.Context, ino uint64, off int64, dst []byte) (int, error) {
	if f.onBeforeReadAt != nil {
		f.onBeforeReadAt(ctx, ino, off, len(dst))
	}
	return f.mem.ReadAt(ctx, ino, off, dst)
}

func TestCacheReadAtWriteStartingAfterFirstBlockAcquiredNeverMixesVersions(t *testing.T) {
	const blockSize = 4096

	for _, concurrency := range []int{4, 1} {
		mode := "parallel"
		if concurrency == 1 {
			mode = "sequential"
		}

		t.Run(mode+"_write_completes_before_tail_miss", func(t *testing.T) {
			ctx := context.Background()
			mem := inofs.NewMemFS()
			tailMissEntered := make(chan struct{})
			releaseTailMiss := make(chan struct{})
			var missOnce, releaseOnce sync.Once
			unblockMiss := func() { releaseOnce.Do(func() { close(releaseTailMiss) }) }
			t.Cleanup(unblockMiss)

			backend := &stagedWriteSegmentsFS{
				BaseFS: inofs.BaseFS{Inner: mem},
				mem:    mem,
				onBeforeReadAt: func(_ context.Context, _ uint64, off int64, _ int) {
					if off == blockSize {
						missOnce.Do(func() {
							close(tailMissEntered)
							<-releaseTailMiss
						})
					}
				},
			}

			c := New(backend, Config{
				Exclusive:               true,
				AttrTTL:                 time.Hour,
				EntryTTL:                time.Hour,
				DirTTL:                  time.Hour,
				BlockSize:               blockSize,
				ParallelReadConcurrency: concurrency,
				ReadaheadBlocks:         -1,
			})
			t.Cleanup(func() { _ = c.Stop(ctx) })

			// Seed 2-block file of 'A' directly on backend, then warm ONLY block 0 in L1.
			attr, fh, err := mem.Create(ctx, inofs.RootIno, "post-admit.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("Create: %v", err)
			}
			_ = fh.Release(ctx)
			seedA := bytes.Repeat([]byte{'A'}, 2*blockSize)
			szA := int64(len(seedA))
			if _, err := mem.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: seedA}}, &szA); err != nil {
				t.Fatalf("seed WriteSegments: %v", err)
			}
			if _, err := c.GetAttr(ctx, attr.Ino); err != nil {
				t.Fatalf("warm GetAttr: %v", err)
			}
			blk0 := make([]byte, blockSize)
			if n, err := c.ReadAt(ctx, attr.Ino, 0, blk0); err != nil || n != blockSize {
				t.Fatalf("warm block 0 ReadAt = (%d, %v)", n, err)
			}
			if !c.data.hasBlock(attr.Ino, 0) || c.data.hasBlock(attr.Ino, 1) {
				t.Fatalf("expected only block 0 cached in L1: blk0=%v blk1=%v",
					c.data.hasBlock(attr.Ino, 0), c.data.hasBlock(attr.Ino, 1))
			}

			type readRes struct {
				data []byte
				err  error
			}
			readCh := make(chan readRes, 1)
			go func() {
				buf := make([]byte, 2*blockSize)
				n, rerr := c.ReadAt(ctx, attr.Ino, 0, buf)
				readCh <- readRes{data: buf[:n], err: rerr}
			}()

			// Wait until ReadAt has passed admission, acquired block 0 from L1,
			// and block 1's miss is about to read from the backend.
			<-tailMissEntered

			// Now start and complete a single write replacing both blocks with 'B'.
			payloadB := bytes.Repeat([]byte{'B'}, 2*blockSize)
			szB := int64(len(payloadB))
			if _, err := c.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: payloadB}}, &szB); err != nil {
				unblockMiss()
				t.Fatalf("WriteSegments 'B': %v", err)
			}
			unblockMiss()

			res := <-readCh
			if res.err != nil {
				t.Fatalf("ReadAt failed: %v", res.err)
			}
			if !bytes.Equal(res.data, payloadB) {
				t.Fatalf("ReadAt returned mixed/stale bytes: len=%d blk0=%q blk1=%q, want 8KiB of 'B'",
					len(res.data), res.data[:1], res.data[blockSize:blockSize+1])
			}
		})

		t.Run(mode+"_write_still_inflight_when_tail_miss_returns", func(t *testing.T) {
			ctx := context.Background()
			mem := inofs.NewMemFS()
			tailMissEntered := make(chan struct{})
			releaseTailMiss := make(chan struct{})
			writeCommitted := make(chan struct{})
			releaseWrite := make(chan struct{})
			var missOnce, releaseMissOnce, commitOnce, releaseWriteOnce sync.Once
			unblockMiss := func() { releaseMissOnce.Do(func() { close(releaseTailMiss) }) }
			unblockWrite := func() { releaseWriteOnce.Do(func() { close(releaseWrite) }) }
			t.Cleanup(func() {
				unblockMiss()
				unblockWrite()
			})

			backend := &stagedWriteSegmentsFS{
				BaseFS: inofs.BaseFS{Inner: mem},
				mem:    mem,
				onBeforeReadAt: func(_ context.Context, _ uint64, off int64, _ int) {
					if off == blockSize {
						missOnce.Do(func() {
							close(tailMissEntered)
							<-releaseTailMiss
						})
					}
				},
				onAfterWriteSegments: func(_ context.Context, _ uint64, segs []inofs.WriteSegment, _ inofs.Attr) {
					if len(segs) == 1 && len(segs[0].Data) == 2*blockSize && segs[0].Data[0] == 'B' {
						commitOnce.Do(func() {
							close(writeCommitted)
							<-releaseWrite
						})
					}
				},
			}

			c := New(backend, Config{
				Exclusive:               true,
				AttrTTL:                 time.Hour,
				EntryTTL:                time.Hour,
				DirTTL:                  time.Hour,
				BlockSize:               blockSize,
				ParallelReadConcurrency: concurrency,
				ReadaheadBlocks:         -1,
			})
			t.Cleanup(func() { _ = c.Stop(ctx) })

			attr, fh, err := mem.Create(ctx, inofs.RootIno, "post-admit-inflight.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("Create: %v", err)
			}
			_ = fh.Release(ctx)
			seedA := bytes.Repeat([]byte{'A'}, 2*blockSize)
			szA := int64(len(seedA))
			if _, err := mem.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: seedA}}, &szA); err != nil {
				t.Fatalf("seed WriteSegments: %v", err)
			}
			if _, err := c.GetAttr(ctx, attr.Ino); err != nil {
				t.Fatalf("warm GetAttr: %v", err)
			}
			blk0 := make([]byte, blockSize)
			if n, err := c.ReadAt(ctx, attr.Ino, 0, blk0); err != nil || n != blockSize {
				t.Fatalf("warm block 0 ReadAt = (%d, %v)", n, err)
			}

			type readRes struct {
				data []byte
				err  error
			}
			readCh := make(chan readRes, 1)
			go func() {
				buf := make([]byte, 2*blockSize)
				n, rerr := c.ReadAt(ctx, attr.Ino, 0, buf)
				readCh <- readRes{data: buf[:n], err: rerr}
			}()
			<-tailMissEntered

			payloadB := bytes.Repeat([]byte{'B'}, 2*blockSize)
			szB := int64(len(payloadB))
			writeErr := make(chan error, 1)
			go func() {
				_, werr := c.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: payloadB}}, &szB)
				writeErr <- werr
			}()
			<-writeCommitted
			unblockMiss()

			res := <-readCh
			unblockWrite()
			if err := <-writeErr; err != nil {
				t.Fatalf("WriteSegments 'B': %v", err)
			}
			if res.err != nil {
				t.Fatalf("ReadAt failed: %v", res.err)
			}
			if !bytes.Equal(res.data, payloadB) {
				t.Fatalf("ReadAt returned mixed/stale bytes while write in flight: len=%d blk0=%q blk1=%q, want 8KiB of 'B'",
					len(res.data), res.data[:1], res.data[blockSize:blockSize+1])
			}
		})

		t.Run(mode+"_non_batch_writeat_starts_after_first_block_acquired", func(t *testing.T) {
			ctx := context.Background()
			mem := inofs.NewMemFS()
			tailMissEntered := make(chan struct{})
			releaseTailMiss := make(chan struct{})
			var missOnce, releaseOnce sync.Once
			unblockMiss := func() { releaseOnce.Do(func() { close(releaseTailMiss) }) }
			t.Cleanup(unblockMiss)

			backend := &nonBatchHookFS{
				BaseFS: inofs.BaseFS{Inner: mem},
				mem:    mem,
				onBeforeReadAt: func(_ context.Context, _ uint64, off int64, _ int) {
					if off == blockSize {
						missOnce.Do(func() {
							close(tailMissEntered)
							<-releaseTailMiss
						})
					}
				},
			}

			c := New(backend, Config{
				Exclusive:               true,
				AttrTTL:                 time.Hour,
				EntryTTL:                time.Hour,
				DirTTL:                  time.Hour,
				BlockSize:               blockSize,
				ParallelReadConcurrency: concurrency,
				ReadaheadBlocks:         -1,
			})
			t.Cleanup(func() { _ = c.Stop(ctx) })

			attr, fh, err := mem.Create(ctx, inofs.RootIno, "nonbatch.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("Create: %v", err)
			}
			_ = fh.Release(ctx)
			seedA := bytes.Repeat([]byte{'A'}, 2*blockSize)
			if _, err := mem.WriteAt(ctx, attr.Ino, 0, seedA); err != nil {
				t.Fatalf("seed WriteAt: %v", err)
			}
			blk0 := make([]byte, blockSize)
			if n, err := c.ReadAt(ctx, attr.Ino, 0, blk0); err != nil || n != blockSize {
				t.Fatalf("warm block 0 ReadAt = (%d, %v)", n, err)
			}

			type readRes struct {
				data []byte
				err  error
			}
			readCh := make(chan readRes, 1)
			go func() {
				buf := make([]byte, 2*blockSize)
				n, rerr := c.ReadAt(ctx, attr.Ino, 0, buf)
				readCh <- readRes{data: buf[:n], err: rerr}
			}()
			<-tailMissEntered

			payloadB := bytes.Repeat([]byte{'B'}, 2*blockSize)
			if n, err := c.WriteAt(ctx, attr.Ino, 0, payloadB); err != nil || n != len(payloadB) {
				unblockMiss()
				t.Fatalf("WriteAt 'B' = (%d, %v)", n, err)
			}
			unblockMiss()

			res := <-readCh
			if res.err != nil {
				t.Fatalf("ReadAt failed: %v", res.err)
			}
			if !bytes.Equal(res.data, payloadB) {
				t.Fatalf("ReadAt returned mixed/stale bytes after non-BatchWriter WriteAt: len=%d blk0=%q blk1=%q, want 8KiB of 'B'",
					len(res.data), res.data[:1], res.data[blockSize:blockSize+1])
			}
		})
	}

	t.Run("clipped_multiblock_read_detects_mid_read_growth", func(t *testing.T) {
		ctx := context.Background()
		mem := inofs.NewMemFS()
		blk0Entered := make(chan struct{})
		releaseBlk0 := make(chan struct{})
		var missOnce, releaseOnce sync.Once
		unblock := func() { releaseOnce.Do(func() { close(releaseBlk0) }) }
		t.Cleanup(unblock)

		backend := &stagedWriteSegmentsFS{
			BaseFS: inofs.BaseFS{Inner: mem},
			mem:    mem,
			onBeforeReadAt: func(_ context.Context, _ uint64, off int64, dstLen int) {
				if off == 0 && dstLen == blockSize {
					missOnce.Do(func() {
						close(blk0Entered)
						<-releaseBlk0
					})
				}
			},
		}

		c := New(backend, Config{
			Exclusive:               true,
			AttrTTL:                 time.Hour,
			EntryTTL:                time.Hour,
			DirTTL:                  time.Hour,
			BlockSize:               blockSize,
			ParallelReadConcurrency: 4,
			ReadaheadBlocks:         -1,
		})
		t.Cleanup(func() { _ = c.Stop(ctx) })

		attr, fh, err := mem.Create(ctx, inofs.RootIno, "clipped.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		_ = fh.Release(ctx)
		seedA := bytes.Repeat([]byte{'A'}, blockSize)
		szA := int64(len(seedA))
		if _, err := mem.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: seedA}}, &szA); err != nil {
			t.Fatalf("seed WriteSegments: %v", err)
		}
		// Cache Size=4096 in attrMap while keeping L1 empty so ReadAt(0, 8KiB)
		// clips lastBlock to 0 and misses on block 0.
		if _, err := c.GetAttr(ctx, attr.Ino); err != nil {
			t.Fatalf("warm GetAttr: %v", err)
		}

		type readRes struct {
			data []byte
			err  error
		}
		readCh := make(chan readRes, 1)
		go func() {
			buf := make([]byte, 2*blockSize)
			n, rerr := c.ReadAt(ctx, attr.Ino, 0, buf)
			readCh <- readRes{data: buf[:n], err: rerr}
		}()
		<-blk0Entered

		payloadB := bytes.Repeat([]byte{'B'}, 2*blockSize)
		szB := int64(len(payloadB))
		if _, err := c.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: payloadB}}, &szB); err != nil {
			unblock()
			t.Fatalf("WriteSegments 'B': %v", err)
		}
		unblock()

		res := <-readCh
		if res.err != nil {
			t.Fatalf("ReadAt failed: %v", res.err)
		}
		if !bytes.Equal(res.data, payloadB) {
			t.Fatalf("ReadAt returned clipped/stale bytes after growth: len=%d, want %d of 'B'", len(res.data), len(payloadB))
		}
	})

	t.Run("clipped_sequential_stale_resident_l1_refetches_full_range", func(t *testing.T) {
		ctx := context.Background()
		mem := inofs.NewMemFS()
		c := New(mem, Config{
			Exclusive:               true,
			AttrTTL:                 time.Hour,
			EntryTTL:                time.Hour,
			DirTTL:                  time.Hour,
			BlockSize:               blockSize,
			ParallelReadConcurrency: 4,
			ReadaheadBlocks:         -1,
		})
		t.Cleanup(func() { _ = c.Stop(ctx) })

		attr1, fh, err := mem.Create(ctx, inofs.RootIno, "clipped_stale_seq.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		_ = fh.Release(ctx)
		seedA := bytes.Repeat([]byte{'A'}, blockSize)
		szA := int64(len(seedA))
		attr1, err = mem.WriteSegments(ctx, attr1.Ino, []inofs.WriteSegment{{Offset: 0, Data: seedA}}, &szA)
		if err != nil {
			t.Fatalf("seed WriteSegments: %v", err)
		}

		// Warm BOTH rev-1 attr (Size=4096) and resident rev-1 block 0 in L1.
		if _, err := c.GetAttr(ctx, attr1.Ino); err != nil {
			t.Fatalf("warm GetAttr: %v", err)
		}
		blk0 := make([]byte, blockSize)
		if n, err := c.ReadAt(ctx, attr1.Ino, 0, blk0); err != nil || n != blockSize {
			t.Fatalf("warm ReadAt = (%d, %v)", n, err)
		}
		if !c.data.hasBlock(attr1.Ino, 0) {
			t.Fatal("expected block 0 resident in L1")
		}

		// Advance backend to rev-2 with 8 KiB of 'B'.
		payloadB := bytes.Repeat([]byte{'B'}, 2*blockSize)
		szB := int64(len(payloadB))
		attr2, err := mem.WriteSegments(ctx, attr1.Ino, []inofs.WriteSegment{{Offset: 0, Data: payloadB}}, &szB)
		if err != nil {
			t.Fatalf("backend WriteSegments 'B': %v", err)
		}

		// Case A: simulate concurrent rev-2 observation before resident rev-1 L1
		// block 0 is invalidated while ReadAt clips lastBlock=0 from rev-1 attr.
		c.meta.observeRev(attr1.Ino, attr2.Revision)
		got := make([]byte, 2*blockSize)
		n, err := c.ReadAt(ctx, attr1.Ino, 0, got)
		if err != nil || n != len(payloadB) || !bytes.Equal(got[:n], payloadB) {
			t.Fatalf("ReadAt clipped sequential stale L1 = (len=%d, err=%v), want %d bytes of 'B'", n, err, len(payloadB))
		}

		// Case B: simulate ReadAt clipping lastBlock=0 under rev-1, then concurrent
		// GetAttr installing rev-2 in attrMap before invalidating resident rev-1 L1.
		c.meta.resetAll()
		c.data.resetL1()
		c.meta.putAttrIfNewer(attr1, time.Now())
		c.data.put(attr1.Ino, 0, attr1.Revision, attr1.Size, seedA, time.Now())
		fenceRev1, active := c.snapshotInodeReadFence(attr1.Ino)
		if active {
			t.Fatal("unexpected active write")
		}
		c.meta.putAttrIfNewer(attr2, time.Now())
		got2 := make([]byte, 2*blockSize)
		n, err = c.readBlocksSequential(ctx, attr1.Ino, 0, got2, 0, 0, blockSize, fenceRev1, true)
		if err != nil || n != len(payloadB) || !bytes.Equal(got2[:n], payloadB) {
			t.Fatalf("readBlocksSequential clipped stale L1 = (len=%d, err=%v), want %d bytes of 'B'", n, err, len(payloadB))
		}
	})

	t.Run("clipped_parallel_stale_resident_l1_refetches_full_range", func(t *testing.T) {
		ctx := context.Background()
		mem := inofs.NewMemFS()
		c := New(mem, Config{
			Exclusive:               true,
			AttrTTL:                 time.Hour,
			EntryTTL:                time.Hour,
			DirTTL:                  time.Hour,
			BlockSize:               blockSize,
			ParallelReadConcurrency: 4,
			ReadaheadBlocks:         -1,
		})
		t.Cleanup(func() { _ = c.Stop(ctx) })

		attr1, fh, err := mem.Create(ctx, inofs.RootIno, "clipped_stale_par.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		_ = fh.Release(ctx)
		seedA := bytes.Repeat([]byte{'A'}, 2*blockSize)
		szA := int64(len(seedA))
		attr1, err = mem.WriteSegments(ctx, attr1.Ino, []inofs.WriteSegment{{Offset: 0, Data: seedA}}, &szA)
		if err != nil {
			t.Fatalf("seed WriteSegments: %v", err)
		}

		// Warm rev-1 attr (Size=8192) and resident rev-1 blocks 0 & 1 in L1.
		if _, err := c.GetAttr(ctx, attr1.Ino); err != nil {
			t.Fatalf("warm GetAttr: %v", err)
		}
		warmBuf := make([]byte, 2*blockSize)
		if n, err := c.ReadAt(ctx, attr1.Ino, 0, warmBuf); err != nil || n != len(seedA) {
			t.Fatalf("warm ReadAt = (%d, %v)", n, err)
		}
		if !c.data.hasBlock(attr1.Ino, 0) || !c.data.hasBlock(attr1.Ino, 1) {
			t.Fatal("expected blocks 0 and 1 resident in L1")
		}

		// Advance backend to rev-2 with 12 KiB of 'B'.
		payloadB := bytes.Repeat([]byte{'B'}, 3*blockSize)
		szB := int64(len(payloadB))
		attr2, err := mem.WriteSegments(ctx, attr1.Ino, []inofs.WriteSegment{{Offset: 0, Data: payloadB}}, &szB)
		if err != nil {
			t.Fatalf("backend WriteSegments 'B': %v", err)
		}

		// Observe rev-2 before rev-1 L1 blocks are invalidated while rev-1 attr
		// (Size=8192) clips the 12 KiB parallel read to numBlocks=2.
		c.meta.observeRev(attr1.Ino, attr2.Revision)
		got := make([]byte, 3*blockSize)
		n, err := c.ReadAt(ctx, attr1.Ino, 0, got)
		if err != nil || n != len(payloadB) || !bytes.Equal(got[:n], payloadB) {
			t.Fatalf("ReadAt clipped parallel stale L1 = (len=%d, err=%v), want %d bytes of 'B'", n, err, len(payloadB))
		}
	})
}

func TestCacheReadAtDuringInFlightCreateOTruncNeverReturnsTornPrefix(t *testing.T) {
	const blockSize = 4096

	for _, concurrency := range []int{4, 1} {
		for _, coldDentry := range []bool{false, true} {
			name := fmt.Sprintf("c%d_coldDentry_%v", concurrency, coldDentry)
			t.Run(name+"_post_admission_inflight_create_otrunc", func(t *testing.T) {
				ctx := context.Background()
				mem := inofs.NewMemFS()
				tailMissEntered := make(chan struct{})
				releaseTailMiss := make(chan struct{})
				createTruncated := make(chan struct{})
				releaseCreate := make(chan struct{})
				var missOnce, releaseMissOnce, createOnce, releaseCreateOnce sync.Once
				unblockMiss := func() { releaseMissOnce.Do(func() { close(releaseTailMiss) }) }
				unblockCreate := func() { releaseCreateOnce.Do(func() { close(releaseCreate) }) }
				t.Cleanup(func() {
					unblockMiss()
					unblockCreate()
				})

				const fname = "create_trunc.bin"
				backend := &stagedWriteSegmentsFS{
					BaseFS: inofs.BaseFS{Inner: mem},
					mem:    mem,
					onBeforeReadAt: func(_ context.Context, _ uint64, off int64, _ int) {
						if off == blockSize {
							missOnce.Do(func() {
								close(tailMissEntered)
								<-releaseTailMiss
							})
						}
					},
					onAfterCreate: func(_ context.Context, _ uint64, n string, flags uint32, _ inofs.Attr) {
						if n == fname && int(flags)&os.O_TRUNC != 0 {
							createOnce.Do(func() {
								close(createTruncated)
								<-releaseCreate
							})
						}
					},
				}

				c := New(backend, Config{
					Exclusive:               true,
					AttrTTL:                 time.Hour,
					EntryTTL:                time.Hour,
					DirTTL:                  time.Hour,
					BlockSize:               blockSize,
					ParallelReadConcurrency: concurrency,
					ReadaheadBlocks:         -1,
				})
				t.Cleanup(func() { _ = c.Stop(ctx) })

				// Seed 8 KiB of 'A' directly on backend, then warm ONLY block 0 in L1.
				attr, fh, err := mem.Create(ctx, inofs.RootIno, fname, 0o644, uint32(os.O_RDWR|os.O_CREATE))
				if err != nil {
					t.Fatalf("seed Create: %v", err)
				}
				_ = fh.Release(ctx)
				seedA := bytes.Repeat([]byte{'A'}, 2*blockSize)
				szA := int64(len(seedA))
				if _, err := mem.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: seedA}}, &szA); err != nil {
					t.Fatalf("seed WriteSegments: %v", err)
				}
				if _, err := c.Lookup(ctx, inofs.RootIno, fname); err != nil {
					t.Fatalf("warm Lookup: %v", err)
				}
				blk0 := make([]byte, blockSize)
				if n, err := c.ReadAt(ctx, attr.Ino, 0, blk0); err != nil || n != blockSize {
					t.Fatalf("warm block 0 ReadAt = (%d, %v)", n, err)
				}
				if coldDentry {
					c.meta.invalidateDentry(inofs.RootIno, fname)
				}

				type readRes struct {
					n   int
					err error
				}
				readCh := make(chan readRes, 1)
				go func() {
					buf := make([]byte, 2*blockSize)
					n, rerr := c.ReadAt(ctx, attr.Ino, 0, buf)
					readCh <- readRes{n: n, err: rerr}
				}()
				<-tailMissEntered

				// Start Create(O_TRUNC) after block 0 was retained from L1; hold its
				// response after the backend already truncated the file to 0.
				createErr := make(chan error, 1)
				go func() {
					_, cf, cerr := c.Create(ctx, inofs.RootIno, fname, 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_TRUNC))
					if cf != nil {
						_ = cf.Release(ctx)
					}
					createErr <- cerr
				}()
				<-createTruncated

				// Also verify a fresh ReadAt starting while Create(O_TRUNC) is in flight
				// bypasses cached L1/attr and observes the truncated 0-byte file.
				freshBuf := make([]byte, 2*blockSize)
				freshN, freshErr := c.ReadAt(ctx, attr.Ino, 0, freshBuf)
				if freshErr != nil || freshN != 0 {
					unblockMiss()
					unblockCreate()
					t.Fatalf("in-flight fresh ReadAt = (%d, %v), want (0, nil)", freshN, freshErr)
				}

				// Now unblock the pre-Create read's block-1 miss while Create is still in flight.
				unblockMiss()
				res := <-readCh
				unblockCreate()
				if cerr := <-createErr; cerr != nil {
					t.Fatalf("Create(O_TRUNC) failed: %v", cerr)
				}
				if res.err != nil || res.n != 0 {
					t.Fatalf("ReadAt overlapping in-flight Create(O_TRUNC) = (%d, %v), want (0, nil) (not torn 4KiB prefix)", res.n, res.err)
				}
			})
		}
	}

	t.Run("cold_dentry_create_otrunc_lost_reply_invalidates_open_handle_cache", func(t *testing.T) {
		ctx := context.Background()
		mem := inofs.NewMemFS()
		lostReplyErr := errors.New("simulated lost reply after server truncate")
		const fname = "cold_lost_reply.bin"

		backend := &stagedWriteSegmentsFS{
			BaseFS: inofs.BaseFS{Inner: mem},
			mem:    mem,
			onAfterCreateErr: func(_ context.Context, _ uint64, n string, flags uint32, _ inofs.Attr) error {
				if n == fname && int(flags)&os.O_TRUNC != 0 {
					return lostReplyErr
				}
				return nil
			},
		}

		diskDir := t.TempDir()
		c := New(backend, Config{
			Exclusive:               true,
			AttrTTL:                 time.Hour,
			EntryTTL:                time.Hour,
			DirTTL:                  time.Hour,
			DataTTL:                 time.Hour,
			BlockSize:               blockSize,
			MaxDataBytes:            4 * 1024 * 1024,
			DiskCacheDir:            diskDir,
			DiskCacheMaxBytes:       4 * 1024 * 1024,
			DiskCacheFreeRatio:      -1,
			ParallelReadConcurrency: 4,
			ReadaheadBlocks:         -1,
		})
		t.Cleanup(func() { _ = c.Stop(ctx) })

		// 1. Create and seed an 8 KiB file of 'A', keep an open handle, and warm
		//    attrMap + L1 + L2 for both blocks.
		attr, fh, err := mem.Create(ctx, inofs.RootIno, fname, 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("seed Create: %v", err)
		}
		_ = fh.Release(ctx)
		seedA := bytes.Repeat([]byte{'A'}, 2*blockSize)
		szA := int64(len(seedA))
		if _, err := mem.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: seedA}}, &szA); err != nil {
			t.Fatalf("seed WriteSegments: %v", err)
		}

		openHandle, err := c.Open(ctx, attr.Ino, uint32(os.O_RDONLY))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		t.Cleanup(func() { _ = openHandle.Release(ctx) })

		if gotAttr, err := c.GetAttr(ctx, attr.Ino); err != nil || gotAttr.Size != szA {
			t.Fatalf("warm GetAttr = (%+v, %v), want Size=%d", gotAttr, err, szA)
		}
		warmBuf := make([]byte, 2*blockSize)
		if n, err := openHandle.ReadAt(ctx, 0, warmBuf); err != nil || n != len(seedA) {
			t.Fatalf("warm ReadAt = (%d, %v), want %d", n, err, len(seedA))
		}
		if !c.data.hasBlock(attr.Ino, 0) || !c.data.hasBlock(attr.Ino, 1) {
			t.Fatal("expected both blocks cached in L1")
		}
		if files := listDiskBlockFiles(t, diskDir); len(files) != 2 {
			t.Fatalf("expected 2 L2 block files, got %v", files)
		}

		// 2. Evict/expire the dentry so Create(O_TRUNC) observes existingIno == 0
		//    while openHandle still has cached attr + L1 + L2 for attr.Ino.
		c.meta.invalidateDentry(inofs.RootIno, fname)

		// 3. Server commits truncate to 0 inside Create(O_TRUNC), then reply is lost.
		if _, _, err := c.Create(ctx, inofs.RootIno, fname, 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_TRUNC)); !errors.Is(err, lostReplyErr) {
			t.Fatalf("Create(O_TRUNC) err = %v, want %v", err, lostReplyErr)
		}

		// 4. Subsequent ReadAt and GetAttr on the open handle MUST observe the
		//    truncated 0-byte file, never stale pre-truncate L1/L2 blocks or attr.
		postBuf := make([]byte, 2*blockSize)
		if n, err := openHandle.ReadAt(ctx, 0, postBuf); err != nil || n != 0 {
			t.Fatalf("post-lost-reply ReadAt = (%d, %v), want (0, nil)", n, err)
		}
		postAttr, err := c.GetAttr(ctx, attr.Ino)
		if err != nil || postAttr.Size != 0 {
			t.Fatalf("post-lost-reply GetAttr = (%+v, %v), want Size=0", postAttr, err)
		}
	})
}

func TestCacheExpiredAttrMaxRevDoesNotAuthorizeStaleL2OrMislabelFetch(t *testing.T) {
	const blockSize = 4096
	ctx := context.Background()

	mem := inofs.NewMemFS()
	diskDir := t.TempDir()
	// Short TTLs with Exclusive=false and Events disabled (simulated dropped event).
	c := New(mem, Config{
		Exclusive:               false,
		AttrTTL:                 40 * time.Millisecond,
		EntryTTL:                40 * time.Millisecond,
		DirTTL:                  40 * time.Millisecond,
		DataTTL:                 40 * time.Millisecond,
		BlockSize:               blockSize,
		MaxDataBytes:            4 * 1024 * 1024,
		DiskCacheDir:            diskDir,
		DiskCacheMaxBytes:       4 * 1024 * 1024,
		DiskCacheFreeRatio:      -1,
		ParallelReadConcurrency: 4,
		ReadaheadBlocks:         -1,
	})
	// Detach event subscription to simulate a missed remote invalidation event.
	c.unsubMu.Lock()
	if c.unsub != nil {
		c.unsub()
		c.unsub = nil
	}
	c.unsubMu.Unlock()
	t.Cleanup(func() { _ = c.Stop(ctx) })

	// 1. Seed a 2-block file of 'A' on backend directly, then warm attr (rev1)
	//    and ONLY block 0 into L1 + L2 (leaving block 1 absent from L2).
	attr1, fh, err := mem.Create(ctx, inofs.RootIno, "l2_ttl.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	_ = fh.Release(ctx)
	seedA := bytes.Repeat([]byte{'A'}, 2*blockSize)
	szA := int64(len(seedA))
	attr1, err = mem.WriteSegments(ctx, attr1.Ino, []inofs.WriteSegment{{Offset: 0, Data: seedA}}, &szA)
	if err != nil {
		t.Fatalf("seed WriteSegments: %v", err)
	}

	if gotAttr, err := c.GetAttr(ctx, attr1.Ino); err != nil || gotAttr.Revision != attr1.Revision {
		t.Fatalf("warm GetAttr = (%+v, %v), want rev=%d", gotAttr, err, attr1.Revision)
	}
	blk0 := make([]byte, blockSize)
	if n, err := c.ReadAt(ctx, attr1.Ino, 0, blk0); err != nil || n != blockSize || !bytes.Equal(blk0, seedA[:blockSize]) {
		t.Fatalf("warm block 0 ReadAt = (%d, %v)", n, err)
	}
	if files := listDiskBlockFiles(t, diskDir); len(files) != 1 {
		t.Fatalf("expected 1 L2 block file for block 0 at rev %d, got %v", attr1.Revision, files)
	}

	// 2. Advance backend to rev2 containing 'B' without delivering any event.
	payloadB := bytes.Repeat([]byte{'B'}, 2*blockSize)
	szB := int64(len(payloadB))
	attr2, err := mem.WriteSegments(ctx, attr1.Ino, []inofs.WriteSegment{{Offset: 0, Data: payloadB}}, &szB)
	if err != nil {
		t.Fatalf("backend WriteSegments 'B': %v", err)
	}
	if attr2.Revision <= attr1.Revision {
		t.Fatalf("expected revision advance: rev1=%d rev2=%d", attr1.Revision, attr2.Revision)
	}

	// 3. Wait until both AttrTTL and DataTTL expire (inoMaxRev still retains rev1).
	time.Sleep(80 * time.Millisecond)
	if _, ok := c.meta.getAttr(attr1.Ino, time.Now()); ok {
		t.Fatal("expected attrMap entry to be expired")
	}
	if gotMax := c.meta.maxRev(attr1.Ino); gotMax != attr1.Revision {
		t.Fatalf("expected historical inoMaxRev=%d to survive expiry, got %d", attr1.Revision, gotMax)
	}

	// 4. Read block 0 without calling GetAttr: expired attr must NOT authorize
	//    the stale rev1 L2 block ('A'); backend must serve fresh 'B'.
	got0 := make([]byte, blockSize)
	if n, err := c.ReadAt(ctx, attr1.Ino, 0, got0); err != nil || n != blockSize || !bytes.Equal(got0, payloadB[:blockSize]) {
		t.Fatalf("ReadAt block 0 after TTL expiry returned stale/wrong data: n=%d err=%v first=%q, want 'B'", n, err, got0[:1])
	}

	// 5. Read uncached block 1 without calling GetAttr: fetched 'B' must NOT be
	//    written to L2 under historical rev1 or labeled with rev1 in L1.
	got1 := make([]byte, blockSize)
	if n, err := c.ReadAt(ctx, attr1.Ino, blockSize, got1); err != nil || n != blockSize || !bytes.Equal(got1, payloadB[blockSize:]) {
		t.Fatalf("ReadAt block 1 after TTL expiry returned wrong data: n=%d err=%v first=%q, want 'B'", n, err, got1[:1])
	}
	if files := listDiskBlockFiles(t, diskDir); len(files) != 1 {
		t.Fatalf("expired-attr fetch must not write mislabeled L2 entry under rev1; files=%v", files)
	}
	c.data.mu.Lock()
	if elem, ok := c.data.blocks[blockKey{ino: attr1.Ino, blockIdx: 1}]; ok {
		blkRev := elem.Value.(*cachedBlock).revision
		if blkRev != 0 {
			c.data.mu.Unlock()
			t.Fatalf("block 1 cached in L1 with historical rev=%d after attr expiry, want 0", blkRev)
		}
	}
	c.data.mu.Unlock()

	// 6. Calling GetAttr now observes rev2, invalidates L1, and subsequent ReadAt
	//    populates L2 cleanly under rev2.
	if gotAttr, err := c.GetAttr(ctx, attr1.Ino); err != nil || gotAttr.Revision != attr2.Revision {
		t.Fatalf("refresh GetAttr = (%+v, %v), want rev=%d", gotAttr, err, attr2.Revision)
	}
	gotAll := make([]byte, 2*blockSize)
	if n, err := c.ReadAt(ctx, attr1.Ino, 0, gotAll); err != nil || n != len(payloadB) || !bytes.Equal(gotAll, payloadB) {
		t.Fatalf("post-GetAttr ReadAt = (%d, %v), want 8KiB of 'B'", n, err)
	}
	diskKey, ok := c.data.disk.resolveKey(attr1.Ino)
	if !ok {
		t.Fatal("expected diskKey to resolve")
	}
	if diskBuf, hit := c.data.disk.getBuf(c.data.pool, attr1.Ino, diskKey, attr2.Revision, 1); !hit {
		t.Fatalf("expected block 1 populated in L2 under rev2=%d after live GetAttr", attr2.Revision)
	} else {
		defer diskBuf.Release()
		if !bytes.Equal(diskBuf.Bytes(), payloadB[blockSize:]) {
			t.Fatal("L2 block 1 content mismatch at rev2")
		}
	}
}

type stagedRenameFS struct {
	*countingFS
	onAfterRename func(ctx context.Context, oldParent uint64, oldName string, newParent uint64, newName string, flags uint32)
}

func (f *stagedRenameFS) Rename(ctx context.Context, oldParent uint64, oldName string, newParent uint64, newName string, flags uint32) error {
	err := f.mem.Rename(ctx, oldParent, oldName, newParent, newName, flags)
	if err == nil && f.onAfterRename != nil {
		f.onAfterRename(ctx, oldParent, oldName, newParent, newName, flags)
	}
	return err
}

func (f *stagedRenameFS) WriteSegments(ctx context.Context, ino uint64, segs []inofs.WriteSegment, expectedSize *int64) (inofs.Attr, error) {
	return f.mem.WriteSegments(ctx, ino, segs, expectedSize)
}

func TestCacheRenamePreservesDentryAndExclusiveAttr(t *testing.T) {
	t.Run("exclusive_file_rename_preserves_dentry_and_attr_zero_rpcs", func(t *testing.T) {
		ctx := context.Background()
		backend := newCountingFS()
		cfs := New(backend, Config{
			Exclusive:                true,
			AttrTTL:                  time.Hour,
			EntryTTL:                 time.Hour,
			NegativeTTL:              time.Hour,
			DirTTL:                   time.Hour,
			DisableLookupDirPrefetch: true,
			ReadaheadBlocks:          -1,
		})
		t.Cleanup(func() { _ = cfs.Stop(ctx) })

		d1, err := cfs.Mkdir(ctx, inofs.RootIno, "d1", 0o755)
		if err != nil {
			t.Fatalf("Mkdir d1: %v", err)
		}
		d2, err := cfs.Mkdir(ctx, inofs.RootIno, "d2", 0o755)
		if err != nil {
			t.Fatalf("Mkdir d2: %v", err)
		}
		srcAttr, fh, err := cfs.Create(ctx, d1.Ino, "f001", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("Create f001: %v", err)
		}
		_ = fh.Release(ctx)

		beforeRename := time.Now()
		if err := cfs.Rename(ctx, d1.Ino, "f001", d1.Ino, "f001.ren", 0); err != nil {
			t.Fatalf("same-dir Rename: %v", err)
		}

		// Lookup on renamed file hits BOTH dentry and attr cache with 0 backend RPCs.
		lookupsBefore := backend.lookups.Load()
		getAttrsBefore := backend.getAttrs.Load()
		got, err := cfs.Lookup(ctx, d1.Ino, "f001.ren")
		if err != nil || got.Ino != srcAttr.Ino || got.Kind != inofs.KindRegular || got.Nlink != 1 {
			t.Fatalf("Lookup(f001.ren) = (%+v, %v), want ino=%d", got, err, srcAttr.Ino)
		}
		if got.Ctime.Before(beforeRename) {
			t.Fatalf("preserved Ctime %v < beforeRename %v", got.Ctime, beforeRename)
		}
		// Old name is negative-cached with 0 backend RPCs.
		if _, err := cfs.Lookup(ctx, d1.Ino, "f001"); !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("Lookup(old f001) = %v, want ErrNotFound", err)
		}
		if backend.lookups.Load() != lookupsBefore || backend.getAttrs.Load() != getAttrsBefore {
			t.Fatalf("expected 0 backend RPCs after same-dir Rename, got lookups=%d getAttrs=%d",
				backend.lookups.Load()-lookupsBefore, backend.getAttrs.Load()-getAttrsBefore)
		}

		// Cross-directory rename overwriting an existing warm destination invalidates dstIno
		// while preserving positive dentry + attr for srcIno with 0 RPCs on Lookup.
		dstAttr, dfh, err := cfs.Create(ctx, d2.Ino, "target", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("Create dst target: %v", err)
		}
		_, _ = dfh.WriteAt(ctx, 0, []byte("old-dst-bytes"))
		_ = dfh.Release(ctx)
		if _, err := cfs.Link(ctx, dstAttr.Ino, d2.Ino, "target-link"); err != nil {
			t.Fatalf("Link target-link: %v", err)
		}
		// Warm dstAttr + L1 data.
		dstBuf := make([]byte, 32)
		if n, err := cfs.ReadAt(ctx, dstAttr.Ino, 0, dstBuf); err != nil || string(dstBuf[:n]) != "old-dst-bytes" {
			t.Fatalf("warm dst ReadAt = (%q, %v)", dstBuf[:n], err)
		}

		if err := cfs.Rename(ctx, d1.Ino, "f001.ren", d2.Ino, "target", 0); err != nil {
			t.Fatalf("cross-dir overwrite Rename: %v", err)
		}
		lookupsBefore = backend.lookups.Load()
		getAttrsBefore = backend.getAttrs.Load()
		got2, err := cfs.Lookup(ctx, d2.Ino, "target")
		if err != nil || got2.Ino != srcAttr.Ino {
			t.Fatalf("Lookup(d2/target) = (%+v, %v), want ino=%d", got2, err, srcAttr.Ino)
		}
		if _, err := cfs.Lookup(ctx, d1.Ino, "f001.ren"); !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("Lookup(old d1/f001.ren) = %v, want ErrNotFound", err)
		}
		if backend.lookups.Load() != lookupsBefore || backend.getAttrs.Load() != getAttrsBefore {
			t.Fatalf("expected 0 backend RPCs after cross-dir Rename, got lookups=%d getAttrs=%d",
				backend.lookups.Load()-lookupsBefore, backend.getAttrs.Load()-getAttrsBefore)
		}
		// Overwritten dstIno must have been invalidated (Nlink 2 -> 1 fetched from backend, L1 cleared).
		if cfs.data.hasBlock(dstAttr.Ino, 0) {
			t.Fatal("overwritten dstIno L1 data must be invalidated")
		}
		gotDst, err := cfs.GetAttr(ctx, dstAttr.Ino)
		if err != nil || gotDst.Nlink != 1 {
			t.Fatalf("overwritten dstIno GetAttr = (%+v, %v), want Nlink=1", gotDst, err)
		}
		if backend.getAttrs.Load() != getAttrsBefore+1 {
			t.Fatalf("overwritten dstIno GetAttr should have hit backend: delta=%d", backend.getAttrs.Load()-getAttrsBefore)
		}
	})

	t.Run("shared_mount_invalidates_destination_and_exclusive_dir_preserves_dentry_only", func(t *testing.T) {
		ctx := context.Background()
		backend := newCountingFS()
		clientA := New(backend, Config{
			Exclusive:                false,
			AttrTTL:                  time.Hour,
			EntryTTL:                 time.Hour,
			NegativeTTL:              time.Hour,
			DirTTL:                   time.Hour,
			DisableLookupDirPrefetch: true,
			ReadaheadBlocks:          -1,
		})
		t.Cleanup(func() { _ = clientA.Stop(ctx) })

		// Two-client sequence on a shared mount (Exclusive: false):
		// 1. Client A creates and caches "src" -> inoA.
		srcA, fhA, err := clientA.Create(ctx, inofs.RootIno, "src", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("Client A Create src: %v", err)
		}
		_ = fhA.Release(ctx)

		// 2. Client B (acting directly on shared backend) renames "src" -> "kept"
		//    and creates a new "src" -> inoB before Client A's TTL expires.
		if err := backend.mem.Rename(ctx, inofs.RootIno, "src", inofs.RootIno, "kept", 0); err != nil {
			t.Fatalf("Client B Rename src->kept: %v", err)
		}
		srcB, fhB, err := backend.mem.Create(ctx, inofs.RootIno, "src", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("Client B Create src: %v", err)
		}
		_ = fhB.Release(ctx)
		if srcB.Ino == srcA.Ino {
			t.Fatalf("expected distinct replacement inode, both = %d", srcA.Ino)
		}

		// 3. Client A renames "src" -> "dest". Backend moves srcB -> dest,
		//    while srcA remains live at "kept". Client A must NOT seed a
		//    positive dentry dest -> srcA; Lookup("dest") must query backend
		//    and return srcB.Ino.
		if err := clientA.Rename(ctx, inofs.RootIno, "src", inofs.RootIno, "dest", 0); err != nil {
			t.Fatalf("Client A Rename src->dest: %v", err)
		}
		if cachedIno, res := clientA.meta.getDentry(inofs.RootIno, "dest", time.Now()); res == lookupHitPositive {
			t.Fatalf("shared-mount Rename unexpectedly seeded positive dentry dest -> %d", cachedIno)
		}
		lookupsBefore := backend.lookups.Load()
		got, err := clientA.Lookup(ctx, inofs.RootIno, "dest")
		if err != nil || got.Ino != srcB.Ino {
			t.Fatalf("Client A Lookup(dest) = (ino=%d, err=%v), want srcB=%d (stale srcA=%d)",
				got.Ino, err, srcB.Ino, srcA.Ino)
		}
		if backend.lookups.Load() != lookupsBefore+1 {
			t.Fatalf("expected 1 backend Lookup after shared-mount Rename, got %d", backend.lookups.Load()-lookupsBefore)
		}

		// Exclusive mode directory rename: preserves dentry, invalidates dir attr.
		exclBackend := newCountingFS()
		excl := New(exclBackend, Config{
			Exclusive:                true,
			AttrTTL:                  time.Hour,
			EntryTTL:                 time.Hour,
			DirTTL:                   time.Hour,
			DisableLookupDirPrefetch: true,
			ReadaheadBlocks:          -1,
		})
		t.Cleanup(func() { _ = excl.Stop(ctx) })
		dirAttr, err := excl.Mkdir(ctx, inofs.RootIno, "sub", 0o755)
		if err != nil {
			t.Fatalf("Mkdir: %v", err)
		}
		if err := excl.Rename(ctx, inofs.RootIno, "sub", inofs.RootIno, "sub2", 0); err != nil {
			t.Fatalf("Rename dir: %v", err)
		}
		lookupsBefore = exclBackend.lookups.Load()
		getAttrsBefore := exclBackend.getAttrs.Load()
		gotDir, err := excl.Lookup(ctx, inofs.RootIno, "sub2")
		if err != nil || gotDir.Ino != dirAttr.Ino {
			t.Fatalf("Lookup(sub2) = (%+v, %v), want ino=%d", gotDir, err, dirAttr.Ino)
		}
		if exclBackend.lookups.Load() != lookupsBefore || exclBackend.getAttrs.Load() != getAttrsBefore+1 {
			t.Fatalf("dir Rename Lookup: lookups=%d getAttrs=%d, want (0, 1)",
				exclBackend.lookups.Load()-lookupsBefore, exclBackend.getAttrs.Load()-getAttrsBefore)
		}
	})

	t.Run("exchange_failed_and_same_inode_hardlink_rename", func(t *testing.T) {
		ctx := context.Background()
		backend := newCountingFS()
		cfs := New(backend, Config{
			Exclusive:                true,
			AttrTTL:                  time.Hour,
			EntryTTL:                 time.Hour,
			NegativeTTL:              time.Hour,
			DirTTL:                   time.Hour,
			DisableLookupDirPrefetch: true,
			ReadaheadBlocks:          -1,
		})
		t.Cleanup(func() { _ = cfs.Stop(ctx) })

		a, af, err := cfs.Create(ctx, inofs.RootIno, "a", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("Create a: %v", err)
		}
		_ = af.Release(ctx)
		b, bf, err := cfs.Create(ctx, inofs.RootIno, "b", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("Create b: %v", err)
		}
		_ = bf.Release(ctx)

		// Failed RenameNoReplace must not preserve stale positive dentry for (root, b) -> a.
		if err := cfs.Rename(ctx, inofs.RootIno, "a", inofs.RootIno, "b", inofs.RenameNoReplace); !errors.Is(err, inofs.ErrExist) {
			t.Fatalf("RenameNoReplace = %v, want ErrExist", err)
		}
		gotB, err := cfs.Lookup(ctx, inofs.RootIno, "b")
		if err != nil || gotB.Ino != b.Ino {
			t.Fatalf("Lookup(b) after failed RenameNoReplace = (%+v, %v), want ino=%d", gotB, err, b.Ino)
		}

		// RenameExchange must invalidate both dentries and attrs (not map b -> a from old cache blindly).
		if err := cfs.Rename(ctx, inofs.RootIno, "a", inofs.RootIno, "b", inofs.RenameExchange); err != nil {
			t.Fatalf("RenameExchange: %v", err)
		}
		if _, res := cfs.meta.getDentry(inofs.RootIno, "b", time.Now()); res != lookupMiss {
			t.Fatalf("RenameExchange left dentry cached: res=%v", res)
		}
		gotAfterExch, err := cfs.Lookup(ctx, inofs.RootIno, "b")
		if err != nil || gotAfterExch.Ino != a.Ino {
			t.Fatalf("Lookup(b) after RenameExchange = (%+v, %v), want ino=%d", gotAfterExch, err, a.Ino)
		}

		// Same-inode hardlink rename is a POSIX no-op: oldName must NOT become negative-cached.
		if _, err := cfs.Link(ctx, a.Ino, inofs.RootIno, "a-link"); err != nil {
			t.Fatalf("Link a-link: %v", err)
		}
		if err := cfs.Rename(ctx, inofs.RootIno, "b", inofs.RootIno, "a-link", 0); err != nil {
			t.Fatalf("same-inode hardlink Rename: %v", err)
		}
		gotStillThere, err := cfs.Lookup(ctx, inofs.RootIno, "b")
		if err != nil || gotStillThere.Ino != a.Ino {
			t.Fatalf("Lookup(b) after same-inode hardlink rename = (%+v, %v), want ino=%d", gotStillThere, err, a.Ino)
		}
	})

	t.Run("concurrent_newparent_unlink_and_src_setattr_fence_preservation", func(t *testing.T) {
		ctx := context.Background()

		// Subcase 1: Concurrent Unlink on newParent while Rename is returning must prevent
		// Rename from resurrecting a stale positive dentry at (newParent, newName).
		t.Run("concurrent_unlink_on_newparent", func(t *testing.T) {
			entered, release := make(chan struct{}), make(chan struct{})
			var enterOnce, relOnce sync.Once
			unblock := func() { relOnce.Do(func() { close(release) }) }
			t.Cleanup(unblock)

			backend := &stagedRenameFS{
				countingFS: newCountingFS(),
				onAfterRename: func(_ context.Context, _ uint64, oldName string, _ uint64, _ string, _ uint32) {
					if oldName == "src" {
						enterOnce.Do(func() { close(entered); <-release })
					}
				},
			}
			cfs := New(backend, Config{
				Exclusive:                true,
				AttrTTL:                  time.Hour,
				EntryTTL:                 time.Hour,
				NegativeTTL:              time.Hour,
				DirTTL:                   time.Hour,
				DisableLookupDirPrefetch: true,
				ReadaheadBlocks:          -1,
			})
			t.Cleanup(func() { _ = cfs.Stop(ctx) })

			srcAttr, fh, err := cfs.Create(ctx, inofs.RootIno, "src", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("Create src: %v", err)
			}
			_ = fh.Release(ctx)
			// Retain another hard link so a resurrected stale positive dentry for
			// "dst" -> srcAttr.Ino would remain resolvable by Lookup instead of
			// self-repairing via ErrNotFound on GetAttr.
			if _, err := cfs.Link(ctx, srcAttr.Ino, inofs.RootIno, "src-keep"); err != nil {
				t.Fatalf("Link src-keep: %v", err)
			}

			done := make(chan error, 1)
			go func() {
				done <- cfs.Rename(ctx, inofs.RootIno, "src", inofs.RootIno, "dst", 0)
			}()
			<-entered

			// Unlink "dst" while Rename("src"->"dst") is paused after Inner.Rename.
			if err := cfs.Unlink(ctx, inofs.RootIno, "dst"); err != nil {
				unblock()
				t.Fatalf("concurrent Unlink(dst): %v", err)
			}
			unblock()
			if err := <-done; err != nil {
				t.Fatalf("Rename: %v", err)
			}

			// Inspect cached dentry directly before Lookup can repair/evict it.
			if cachedIno, res := cfs.meta.getDentry(inofs.RootIno, "dst", time.Now()); res == lookupHitPositive {
				t.Fatalf("Rename resurrected stale positive dentry dst -> %d after concurrent Unlink", cachedIno)
			}
			// Lookup("dst") MUST return ErrNotFound, never the stale resurrected positive dentry!
			if got, err := cfs.Lookup(ctx, inofs.RootIno, "dst"); !errors.Is(err, inofs.ErrNotFound) {
				t.Fatalf("Lookup(dst) after concurrent Unlink = (%+v, %v), want ErrNotFound", got, err)
			}
		})

		// Subcase 2: Concurrent SetAttr(Mode) on srcIno during Rename must prevent Rename
		// from overwriting the new mode with pre-rename srcAttr.
		t.Run("concurrent_setattr_on_src", func(t *testing.T) {
			entered, release := make(chan struct{}), make(chan struct{})
			var enterOnce, relOnce sync.Once
			unblock := func() { relOnce.Do(func() { close(release) }) }
			t.Cleanup(unblock)

			backend := &stagedRenameFS{
				countingFS: newCountingFS(),
				onAfterRename: func(_ context.Context, _ uint64, oldName string, _ uint64, _ string, _ uint32) {
					if oldName == "chmod-src" {
						enterOnce.Do(func() { close(entered); <-release })
					}
				},
			}
			cfs := New(backend, Config{
				Exclusive:                true,
				AttrTTL:                  time.Hour,
				EntryTTL:                 time.Hour,
				NegativeTTL:              time.Hour,
				DirTTL:                   time.Hour,
				DisableLookupDirPrefetch: true,
				ReadaheadBlocks:          -1,
			})
			t.Cleanup(func() { _ = cfs.Stop(ctx) })

			srcAttr, fh, err := cfs.Create(ctx, inofs.RootIno, "chmod-src", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("Create chmod-src: %v", err)
			}
			_ = fh.Release(ctx)

			done := make(chan error, 1)
			go func() {
				done <- cfs.Rename(ctx, inofs.RootIno, "chmod-src", inofs.RootIno, "chmod-dst", 0)
			}()
			<-entered

			newMode := uint32(0o600)
			if _, err := cfs.SetAttr(ctx, srcAttr.Ino, inofs.SetAttrRequest{Mode: &newMode}); err != nil {
				unblock()
				t.Fatalf("concurrent SetAttr(Mode): %v", err)
			}
			unblock()
			if err := <-done; err != nil {
				t.Fatalf("Rename: %v", err)
			}

			got, err := cfs.Lookup(ctx, inofs.RootIno, "chmod-dst")
			if err != nil || got.Mode&0o777 != 0o600 {
				t.Fatalf("Lookup(chmod-dst) after concurrent SetAttr(Mode) = (mode=%#o, err=%v), want 0600", got.Mode&0o777, err)
			}
		})

		// Subcase 3: Overlapping regular-file renames in the same directory must NOT
		// allow the second rename to capture a stale cached source inode and install
		// it for its destination name.
		t.Run("overlapping_regular_file_renames_do_not_cache_wrong_inode", func(t *testing.T) {
			entered, release := make(chan struct{}), make(chan struct{})
			var enterOnce, relOnce sync.Once
			unblock := func() { relOnce.Do(func() { close(release) }) }
			t.Cleanup(unblock)

			backend := &stagedRenameFS{
				countingFS: newCountingFS(),
				onAfterRename: func(_ context.Context, _ uint64, oldName string, _ uint64, _ string, _ uint32) {
					if oldName == "c" {
						enterOnce.Do(func() { close(entered); <-release })
					}
				},
			}
			cfs := New(backend, Config{
				Exclusive:                true,
				AttrTTL:                  time.Hour,
				EntryTTL:                 time.Hour,
				NegativeTTL:              time.Hour,
				DirTTL:                   time.Hour,
				DisableLookupDirPrefetch: true,
				ReadaheadBlocks:          -1,
			})
			t.Cleanup(func() { _ = cfs.Stop(ctx) })

			attrA, fa, err := cfs.Create(ctx, inofs.RootIno, "a", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("Create a: %v", err)
			}
			_ = fa.Release(ctx)
			// Keep A alive via another hard link so a stale cached dentry b -> A
			// would remain resolvable by Lookup.
			if _, err := cfs.Link(ctx, attrA.Ino, inofs.RootIno, "a-keep"); err != nil {
				t.Fatalf("Link a-keep: %v", err)
			}
			attrC, fc, err := cfs.Create(ctx, inofs.RootIno, "c", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("Create c: %v", err)
			}
			_ = fc.Release(ctx)

			// 1. Start Rename(c -> a) and pause after backend rename (before cache commit).
			//    Backend now has a -> C while cache still holds a -> A.
			done1 := make(chan error, 1)
			go func() {
				done1 <- cfs.Rename(ctx, inofs.RootIno, "c", inofs.RootIno, "a", 0)
			}()
			<-entered

			// 2. Run Rename(a -> b) to completion while Rename(c -> a) is paused.
			//    Backend moves C to b; cache must NOT install stale b -> A.
			if err := cfs.Rename(ctx, inofs.RootIno, "a", inofs.RootIno, "b", 0); err != nil {
				unblock()
				t.Fatalf("overlapping Rename(a -> b): %v", err)
			}

			// 3. Finish Rename(c -> a).
			unblock()
			if err := <-done1; err != nil {
				t.Fatalf("Rename(c -> a): %v", err)
			}

			if cachedIno, res := cfs.meta.getDentry(inofs.RootIno, "b", time.Now()); res == lookupHitPositive && cachedIno != attrC.Ino {
				t.Fatalf("overlapping Rename cached wrong dentry b -> %d, want miss or %d (A=%d)",
					cachedIno, attrC.Ino, attrA.Ino)
			}
			gotB, err := cfs.Lookup(ctx, inofs.RootIno, "b")
			if err != nil || gotB.Ino != attrC.Ino {
				t.Fatalf("Lookup(b) after overlapping renames = (ino=%d, err=%v), want ino=%d (A=%d)",
					gotB.Ino, err, attrC.Ino, attrA.Ino)
			}
		})
	})

	t.Run("noop_renames_keep_ctime_unchanged", func(t *testing.T) {
		ctx := context.Background()
		backend := newCountingFS()
		cfs := New(backend, Config{
			Exclusive:                true,
			AttrTTL:                  time.Hour,
			EntryTTL:                 time.Hour,
			NegativeTTL:              time.Hour,
			DirTTL:                   time.Hour,
			DisableLookupDirPrefetch: true,
			ReadaheadBlocks:          -1,
		})
		t.Cleanup(func() { _ = cfs.Stop(ctx) })

		a, fh, err := cfs.Create(ctx, inofs.RootIno, "noop.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		_ = fh.Release(ctx)
		if _, err := cfs.Link(ctx, a.Ino, inofs.RootIno, "noop-link.txt"); err != nil {
			t.Fatalf("Link: %v", err)
		}
		beforeAttr, err := cfs.GetAttr(ctx, a.Ino)
		if err != nil {
			t.Fatalf("GetAttr before: %v", err)
		}

		// Ensure wall clock advances past beforeAttr.Ctime so any accidental
		// Ctime = now overwrite is detected reliably.
		time.Sleep(2 * time.Millisecond)

		// 1. Same-path rename is a no-op; Ctime must remain identical to backend.
		if err := cfs.Rename(ctx, inofs.RootIno, "noop.txt", inofs.RootIno, "noop.txt", 0); err != nil {
			t.Fatalf("same-path Rename: %v", err)
		}
		afterSamePath, err := cfs.GetAttr(ctx, a.Ino)
		if err != nil {
			t.Fatalf("GetAttr after same-path Rename: %v", err)
		}
		if !afterSamePath.Ctime.Equal(beforeAttr.Ctime) {
			t.Fatalf("same-path Rename changed Ctime: got %v, want %v", afterSamePath.Ctime, beforeAttr.Ctime)
		}

		// 2. Hardlink same-inode rename with warm dst dentry is a no-op; Ctime must remain unchanged.
		time.Sleep(2 * time.Millisecond)
		if err := cfs.Rename(ctx, inofs.RootIno, "noop.txt", inofs.RootIno, "noop-link.txt", 0); err != nil {
			t.Fatalf("warm same-inode Rename: %v", err)
		}
		afterWarmLink, err := cfs.GetAttr(ctx, a.Ino)
		if err != nil {
			t.Fatalf("GetAttr after warm same-inode Rename: %v", err)
		}
		if !afterWarmLink.Ctime.Equal(beforeAttr.Ctime) {
			t.Fatalf("warm same-inode Rename changed Ctime: got %v, want %v", afterWarmLink.Ctime, beforeAttr.Ctime)
		}

		// 3. Hardlink same-inode rename with cold dst dentry must also preserve backend Ctime and oldName.
		cfs.meta.invalidateDentry(inofs.RootIno, "noop-link.txt")
		time.Sleep(2 * time.Millisecond)
		if err := cfs.Rename(ctx, inofs.RootIno, "noop.txt", inofs.RootIno, "noop-link.txt", 0); err != nil {
			t.Fatalf("cold same-inode Rename: %v", err)
		}
		afterColdLink, err := cfs.GetAttr(ctx, a.Ino)
		if err != nil {
			t.Fatalf("GetAttr after cold same-inode Rename: %v", err)
		}
		if !afterColdLink.Ctime.Equal(beforeAttr.Ctime) {
			t.Fatalf("cold same-inode Rename changed Ctime: got %v, want %v", afterColdLink.Ctime, beforeAttr.Ctime)
		}
		if stillThere, err := cfs.Lookup(ctx, inofs.RootIno, "noop.txt"); err != nil || stillThere.Ino != a.Ino {
			t.Fatalf("Lookup(noop.txt) after cold same-inode Rename = (%+v, %v), want ino=%d", stillThere, err, a.Ino)
		}
	})
}
