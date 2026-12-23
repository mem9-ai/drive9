package cache

import (
	"bytes"
	"context"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
	"github.com/mem9-ai/drive9/pkg/inofs"
)

type countingFS struct {
	inofs.BaseFS
	mem *inofs.MemFS

	lookups    atomic.Int64
	getAttrs   atomic.Int64
	readDirs   atomic.Int64
	readAts    atomic.Int64
	batchReads atomic.Int64

	onLookup func(ctx context.Context, parent uint64, name string)
	onReadAt func(ctx context.Context, ino uint64, off int64)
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
	return c.mem.ReadAt(ctx, ino, off, dst)
}

func (c *countingFS) BatchRead(ctx context.Context, inos []uint64) (map[uint64][]byte, error) {
	c.batchReads.Add(1)
	return c.mem.BatchRead(ctx, inos)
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
		BlockSize:         4096,
		MaxDataBytes:      64 * 1024,
		DiskCacheDir:      diskDir,
		DiskCacheMaxBytes: 1024 * 1024,
		Budget:            budget,
		ReadaheadBlocks:   2,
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
