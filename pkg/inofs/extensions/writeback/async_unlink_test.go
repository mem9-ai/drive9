package writeback

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
	"github.com/mem9-ai/drive9/pkg/inofs"
	"github.com/mem9-ai/drive9/pkg/inofs/extensions/cache"
)

type asyncUnlinkSpyFS struct {
	inofs.BaseFS
	mem *inofs.MemFS

	totalUnlinks         atomic.Int64
	inFlightUnlinks      atomic.Int64
	maxConcurrentUnlinks atomic.Int64
	totalGetAttrs        atomic.Int64
	totalSetAttrs        atomic.Int64
	totalLookups         atomic.Int64
	totalReadDirPages    atomic.Int64
	totalWriteSegments   atomic.Int64
	unlinkDelay          atomic.Int64 // nanoseconds

	mu              sync.Mutex
	blockUnlinkCh   chan struct{}
	unlinkStartedCh chan string
	failUnlinkErr   error
	blockWriteCh    chan struct{}
	writeStartedCh  chan struct{}
	failWriteErr    error
	blockLookupCh   chan struct{}
	lookupEnteredCh chan string
	pins            map[uint64]int
}

func newAsyncUnlinkSpyFS() *asyncUnlinkSpyFS {
	mem := inofs.NewMemFS()
	return &asyncUnlinkSpyFS{
		BaseFS: inofs.BaseFS{Inner: mem},
		mem:    mem,
		pins:   make(map[uint64]int),
	}
}

func (s *asyncUnlinkSpyFS) PinIno(ino uint64) {
	s.mu.Lock()
	s.pins[ino]++
	s.mu.Unlock()
}

func (s *asyncUnlinkSpyFS) UnpinIno(ino uint64) {
	s.mu.Lock()
	if c := s.pins[ino]; c <= 1 {
		delete(s.pins, ino)
	} else {
		s.pins[ino] = c - 1
	}
	s.mu.Unlock()
}

func (s *asyncUnlinkSpyFS) pinCount(ino uint64) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pins[ino]
}

func (s *asyncUnlinkSpyFS) Lookup(ctx context.Context, parent uint64, name string) (inofs.Attr, error) {
	s.totalLookups.Add(1)
	s.mu.Lock()
	entered := s.lookupEnteredCh
	blockCh := s.blockLookupCh
	s.mu.Unlock()
	if entered != nil {
		select {
		case entered <- name:
		default:
		}
	}
	if blockCh != nil {
		select {
		case <-blockCh:
		case <-ctx.Done():
			return inofs.Attr{}, ctx.Err()
		}
	}
	return s.mem.Lookup(ctx, parent, name)
}

func (s *asyncUnlinkSpyFS) GetAttr(ctx context.Context, ino uint64) (inofs.Attr, error) {
	s.totalGetAttrs.Add(1)
	return s.mem.GetAttr(ctx, ino)
}

func (s *asyncUnlinkSpyFS) SetAttr(ctx context.Context, ino uint64, req inofs.SetAttrRequest) (inofs.Attr, error) {
	s.totalSetAttrs.Add(1)
	return s.mem.SetAttr(ctx, ino, req)
}

func (s *asyncUnlinkSpyFS) ReadDirPage(ctx context.Context, ino uint64, cursor string, limit int) (inofs.DirPage, error) {
	s.totalReadDirPages.Add(1)
	entries, err := s.mem.ReadDir(ctx, ino)
	if err != nil {
		return inofs.DirPage{}, err
	}
	return inofs.PaginateDirEntries(entries, cursor, limit)
}

func (s *asyncUnlinkSpyFS) WriteSegments(ctx context.Context, ino uint64, segments []inofs.WriteSegment, expectedSize *int64) (inofs.Attr, error) {
	s.totalWriteSegments.Add(1)
	s.mu.Lock()
	started := s.writeStartedCh
	blockCh := s.blockWriteCh
	failErr := s.failWriteErr
	s.mu.Unlock()

	if started != nil {
		select {
		case started <- struct{}{}:
		default:
		}
	}
	if blockCh != nil {
		select {
		case <-blockCh:
		case <-ctx.Done():
			return inofs.Attr{}, ctx.Err()
		}
	}
	if failErr != nil {
		return inofs.Attr{}, failErr
	}
	return s.mem.WriteSegments(ctx, ino, segments, expectedSize)
}

func (s *asyncUnlinkSpyFS) Unlink(ctx context.Context, parent uint64, name string) error {
	cur := s.inFlightUnlinks.Add(1)
	for {
		prev := s.maxConcurrentUnlinks.Load()
		if cur <= prev || s.maxConcurrentUnlinks.CompareAndSwap(prev, cur) {
			break
		}
	}
	defer s.inFlightUnlinks.Add(-1)

	s.mu.Lock()
	started := s.unlinkStartedCh
	blockCh := s.blockUnlinkCh
	failErr := s.failUnlinkErr
	s.mu.Unlock()

	if started != nil {
		select {
		case started <- name:
		default:
		}
	}
	if blockCh != nil {
		select {
		case <-blockCh:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if d := time.Duration(s.unlinkDelay.Load()); d > 0 {
		timer := time.NewTimer(d)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		}
	}
	s.totalUnlinks.Add(1)
	if failErr != nil {
		return failErr
	}
	return s.mem.Unlink(ctx, parent, name)
}

func createMaterializedFile(t *testing.T, mem *inofs.MemFS, parent uint64, name string, data []byte) inofs.Attr {
	t.Helper()
	ctx := context.Background()
	attr, f, err := mem.Create(ctx, parent, name, 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("seed create %s: %v", name, err)
	}
	if len(data) > 0 {
		if _, err := f.WriteAt(ctx, 0, data); err != nil {
			t.Fatalf("seed write %s: %v", name, err)
		}
	}
	if err := f.Release(ctx); err != nil {
		t.Fatalf("seed release %s: %v", name, err)
	}
	return attr
}

func TestAsyncUnlinkBurstConcurrencyAndCoherence(t *testing.T) {
	ctx := context.Background()
	spy := newAsyncUnlinkSpyFS()
	cacheDir := t.TempDir()

	dirAttr, err := spy.mem.Mkdir(ctx, inofs.RootIno, "burst", 0o755)
	if err != nil {
		t.Fatalf("mkdir burst: %v", err)
	}
	const numFiles = 64
	fileInos := make([]uint64, numFiles)
	for i := range numFiles {
		a := createMaterializedFile(t, spy.mem, dirAttr.Ino, fmt.Sprintf("f-%03d.dat", i), []byte("payload"))
		fileInos[i] = a.Ino
	}
	// Also create a subdirectory inside burst to verify ErrIsDir stays synchronous.
	if _, err := spy.mem.Mkdir(ctx, dirAttr.Ino, "sub", 0o755); err != nil {
		t.Fatalf("mkdir sub: %v", err)
	}

	gate := make(chan struct{})
	gateClosed := false
	closeGate := func() {
		if !gateClosed {
			gateClosed = true
			close(gate)
		}
	}
	t.Cleanup(closeGate)
	spy.mu.Lock()
	spy.blockUnlinkCh = gate
	spy.mu.Unlock()
	spy.unlinkDelay.Store(int64(15 * time.Millisecond))

	wb, err := New(spy, Config{
		Policy:              PolicyWriteBack,
		Exclusive:           true,
		UploadConcurrency:   16,
		FlushInterval:       time.Hour,
		FlushDebounce:       time.Hour, // prove unlinks bypass FlushDebounce completely
		CacheDir:            cacheDir,
		WriteCacheFreeRatio: -1,
		StreamingChunkBytes: -1,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := wb.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() {
		closeGate()
		_ = wb.Stop(context.Background())
	})

	// Unlinking a directory returns ErrIsDir synchronously.
	if err := wb.Unlink(ctx, dirAttr.Ino, "sub"); !errors.Is(err, inofs.ErrIsDir) {
		t.Fatalf("Unlink(dir) = %v, want ErrIsDir", err)
	}
	if err := wb.Rmdir(ctx, dirAttr.Ino, "sub"); err != nil {
		t.Fatalf("Rmdir(sub): %v", err)
	}

	// Unlink all 64 materialized files in foreground while Inner.Unlink is blocked.
	start := time.Now()
	for i := range numFiles {
		if err := wb.Unlink(ctx, dirAttr.Ino, fmt.Sprintf("f-%03d.dat", i)); err != nil {
			t.Fatalf("Unlink f-%03d: %v", i, err)
		}
	}
	fgElapsed := time.Since(start)
	if fgElapsed > 2*time.Second {
		t.Fatalf("foreground 64 async unlinks took too long: %v", fgElapsed)
	}
	if got := spy.totalUnlinks.Load(); got != 0 {
		t.Fatalf("expected 0 completed inner unlinks while gated, got %d", got)
	}

	// Parent directory must be pinned while async unlinks are pending.
	if pins := spy.pinCount(dirAttr.Ino); pins != 1 {
		t.Fatalf("parent pinCount = %d, want 1", pins)
	}
	if !wb.HasPendingWrite(dirAttr.Ino) || !wb.HasPendingWrite(fileInos[0]) {
		t.Fatalf("HasPendingWrite must report true for parent dir and unlinked ino")
	}
	if qs := wb.QueueStats(); qs.PendingOps != numFiles {
		t.Fatalf("QueueStats.PendingOps = %d, want %d", qs.PendingOps, numFiles)
	}
	if snap := wb.PendingSnapshot(); len(snap.Dentries) != numFiles {
		t.Fatalf("PendingSnapshot.Dentries len = %d, want %d", len(snap.Dentries), numFiles)
	}

	// Coherence: Lookup, double Unlink, GetAttr, SetAttr, Link, Open return ErrNotFound with 0 inner GetAttr/SetAttr RPCs.
	getAttrsBefore := spy.totalGetAttrs.Load()
	setAttrsBefore := spy.totalSetAttrs.Load()
	if _, err := wb.Lookup(ctx, dirAttr.Ino, "f-000.dat"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("Lookup(unlinked) = %v, want ErrNotFound", err)
	}
	if err := wb.Unlink(ctx, dirAttr.Ino, "f-000.dat"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("double Unlink = %v, want ErrNotFound", err)
	}
	if _, err := wb.GetAttr(ctx, fileInos[0]); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("GetAttr(unlinked) = %v, want ErrNotFound", err)
	}
	now := time.Now()
	if _, err := wb.SetAttr(ctx, fileInos[0], inofs.SetAttrRequest{Mtime: &now}); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("SetAttr(unlinked) = %v, want ErrNotFound", err)
	}
	if _, err := wb.Link(ctx, fileInos[0], dirAttr.Ino, "hardlink"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("Link(unlinked) = %v, want ErrNotFound", err)
	}
	if _, err := wb.Open(ctx, fileInos[0], uint32(os.O_RDONLY)); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("Open(unlinked) = %v, want ErrNotFound", err)
	}
	if spy.totalGetAttrs.Load() != getAttrsBefore || spy.totalSetAttrs.Load() != setAttrsBefore {
		t.Fatalf("GetAttr/SetAttr on unlinked inode hit inner RPCs: getAttrs=%d->%d setAttrs=%d->%d",
			getAttrsBefore, spy.totalGetAttrs.Load(), setAttrsBefore, spy.totalSetAttrs.Load())
	}

	// ReadDir and ReadDirPage must both omit all 64 pending-unlinked files.
	entries, err := wb.ReadDir(ctx, dirAttr.Ino)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("ReadDir len = %d, want 0", len(entries))
	}
	page, err := wb.ReadDirPage(ctx, dirAttr.Ino, "", 32)
	if err != nil {
		t.Fatalf("ReadDirPage: %v", err)
	}
	if len(page.Entries) != 0 {
		t.Fatalf("ReadDirPage len = %d, want 0", len(page.Entries))
	}

	// Wait until background workers have already started filling concurrency slots, then release gate.
	waitForBindingTestState(t, "background async unlink workers", func() bool {
		return spy.inFlightUnlinks.Load() >= 8
	})
	closeGate()

	// Rmdir waits for all pending unlinks in dirAttr.Ino concurrently and succeeds.
	if err := wb.Rmdir(ctx, inofs.RootIno, "burst"); err != nil {
		t.Fatalf("Rmdir(burst): %v", err)
	}
	if got := spy.totalUnlinks.Load(); got != numFiles {
		t.Fatalf("total inner unlinks = %d, want %d", got, numFiles)
	}
	if maxConc := spy.maxConcurrentUnlinks.Load(); maxConc < 4 {
		t.Fatalf("expected concurrent background unlinks (>=4), got maxConcurrent=%d", maxConc)
	}
	if pins := spy.pinCount(dirAttr.Ino); pins != 0 {
		t.Fatalf("parent pin leaked after unlink completion: pinCount=%d", pins)
	}
	if qs := wb.QueueStats(); qs.PendingOps != 0 {
		t.Fatalf("QueueStats.PendingOps after Rmdir = %d, want 0", qs.PendingOps)
	}
	if sc := wb.StagedCount(); sc != 0 {
		t.Fatalf("StagedCount after completion = %d, want 0", sc)
	}
}

func TestAsyncUnlinkNonExclusiveRemainsSynchronous(t *testing.T) {
	ctx := context.Background()
	spy := newAsyncUnlinkSpyFS()
	createMaterializedFile(t, spy.mem, inofs.RootIno, "sync.txt", []byte("data"))

	wb, err := New(spy, Config{
		Policy:              PolicyWriteBack,
		Exclusive:           false,
		FlushInterval:       time.Hour,
		StreamingChunkBytes: -1,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = wb.Stop(ctx) })

	if err := wb.Unlink(ctx, inofs.RootIno, "sync.txt"); err != nil {
		t.Fatalf("Unlink: %v", err)
	}
	if got := spy.totalUnlinks.Load(); got != 1 {
		t.Fatalf("non-exclusive Unlink must run synchronously: totalUnlinks=%d, want 1", got)
	}
}

func TestAsyncUnlinkOrderingWithRecreateAndRename(t *testing.T) {
	ctx := context.Background()

	t.Run("unlink_then_create_ordered", func(t *testing.T) {
		spy := newAsyncUnlinkSpyFS()
		createMaterializedFile(t, spy.mem, inofs.RootIno, "reborn.txt", []byte("old-data"))

		gate := make(chan struct{})
		started := make(chan string, 4)
		spy.mu.Lock()
		spy.blockUnlinkCh = gate
		spy.unlinkStartedCh = started
		spy.mu.Unlock()

		wb, err := New(spy, Config{
			Policy:              PolicyWriteBack,
			Exclusive:           true,
			FlushInterval:       time.Hour,
			FlushDebounce:       time.Hour,
			StreamingChunkBytes: -1,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := wb.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		var releaseOnce sync.Once
		releaseGate := func() { releaseOnce.Do(func() { close(gate) }) }
		t.Cleanup(func() { _ = wb.Stop(context.Background()) })
		t.Cleanup(releaseGate)

		if err := wb.Unlink(ctx, inofs.RootIno, "reborn.txt"); err != nil {
			t.Fatalf("Unlink: %v", err)
		}
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for async unlink to enter Inner.Unlink")
		}

		// Launch Create at the same name; it must wait for the in-flight unlink!
		createDone := make(chan error, 1)
		go func() {
			_, f, cerr := wb.Create(ctx, inofs.RootIno, "reborn.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
			if cerr != nil {
				createDone <- cerr
				return
			}
			if _, werr := f.WriteAt(ctx, 0, []byte("new-data")); werr != nil {
				_ = f.Release(ctx)
				createDone <- werr
				return
			}
			createDone <- f.Release(ctx)
		}()

		select {
		case cerr := <-createDone:
			t.Fatalf("Create completed before pending unlink finished: err=%v", cerr)
		case <-time.After(50 * time.Millisecond):
		}

		releaseGate()
		select {
		case cerr := <-createDone:
			if cerr != nil {
				t.Fatalf("Create after unlink failed: %v", cerr)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Create hung after releasing unlink gate")
		}

		if err := wb.Drain(ctx); err != nil {
			t.Fatalf("Drain: %v", err)
		}
		attr, err := spy.mem.Lookup(ctx, inofs.RootIno, "reborn.txt")
		if err != nil {
			t.Fatalf("recreated file missing on remote: %v", err)
		}
		buf := make([]byte, 16)
		n, err := spy.mem.ReadAt(ctx, attr.Ino, 0, buf)
		if err != nil {
			t.Fatalf("ReadAt recreated file: %v", err)
		}
		if string(buf[:n]) != "new-data" {
			t.Fatalf("recreated file content = %q, want %q", string(buf[:n]), "new-data")
		}
	})

	t.Run("unlink_then_mkdir_and_symlink_and_rename", func(t *testing.T) {
		spy := newAsyncUnlinkSpyFS()
		createMaterializedFile(t, spy.mem, inofs.RootIno, "to-dir", []byte("old"))
		createMaterializedFile(t, spy.mem, inofs.RootIno, "to-sym", []byte("old"))
		createMaterializedFile(t, spy.mem, inofs.RootIno, "rename-dst", []byte("old"))
		createMaterializedFile(t, spy.mem, inofs.RootIno, "rename-src", []byte("moved"))
		createMaterializedFile(t, spy.mem, inofs.RootIno, "gone-src", []byte("gone"))

		// Directory with pending unlinks that will be overwritten by Rename.
		dstDir, err := spy.mem.Mkdir(ctx, inofs.RootIno, "dst-dir", 0o755)
		if err != nil {
			t.Fatalf("mkdir dst-dir: %v", err)
		}
		srcDir, err := spy.mem.Mkdir(ctx, inofs.RootIno, "src-dir", 0o755)
		if err != nil {
			t.Fatalf("mkdir src-dir: %v", err)
		}
		_ = srcDir
		createMaterializedFile(t, spy.mem, dstDir.Ino, "child1", []byte("c1"))
		createMaterializedFile(t, spy.mem, dstDir.Ino, "child2", []byte("c2"))

		// Do not call Start() so pending unlinks stay queued until waiters drive them.
		wb, err := New(spy, Config{
			Policy:              PolicyWriteBack,
			Exclusive:           true,
			FlushInterval:       time.Hour,
			StreamingChunkBytes: -1,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		t.Cleanup(func() { _ = wb.Stop(context.Background()) })

		for _, name := range []string{"to-dir", "to-sym", "rename-dst", "gone-src"} {
			if err := wb.Unlink(ctx, inofs.RootIno, name); err != nil {
				t.Fatalf("Unlink %s: %v", name, err)
			}
		}
		if err := wb.Unlink(ctx, dstDir.Ino, "child1"); err != nil {
			t.Fatalf("Unlink child1: %v", err)
		}
		if err := wb.Unlink(ctx, dstDir.Ino, "child2"); err != nil {
			t.Fatalf("Unlink child2: %v", err)
		}

		// Mkdir at unlinked name flushes pending unlink first.
		dAttr, err := wb.Mkdir(ctx, inofs.RootIno, "to-dir", 0o755)
		if err != nil || dAttr.Kind != inofs.KindDir {
			t.Fatalf("Mkdir(to-dir) = %+v, %v", dAttr, err)
		}

		// Symlink at unlinked name flushes pending unlink first.
		sAttr, err := wb.Symlink(ctx, inofs.RootIno, "to-sym", "target")
		if err != nil || sAttr.Kind != inofs.KindSymlink {
			t.Fatalf("Symlink(to-sym) = %+v, %v", sAttr, err)
		}

		// Rename from pending-unlinked source fails immediately with ErrNotFound.
		if err := wb.Rename(ctx, inofs.RootIno, "gone-src", inofs.RootIno, "never", 0); !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("Rename(unlinked src) = %v, want ErrNotFound", err)
		}

		// RenameNoReplace onto pending-unlinked dst succeeds after flushing pending unlink!
		if err := wb.Rename(ctx, inofs.RootIno, "rename-src", inofs.RootIno, "rename-dst", inofs.RenameNoReplace); err != nil {
			t.Fatalf("Rename(RenameNoReplace onto pending unlink): %v", err)
		}

		// Rename overwriting dst-dir flushes dst-dir's pending unlinks concurrently and succeeds!
		if err := wb.Rename(ctx, inofs.RootIno, "src-dir", inofs.RootIno, "dst-dir", 0); err != nil {
			t.Fatalf("Rename overwriting dir with pending unlinks: %v", err)
		}

		if err := wb.Drain(ctx); err != nil {
			t.Fatalf("Drain: %v", err)
		}
		if a, err := spy.mem.Lookup(ctx, inofs.RootIno, "to-dir"); err != nil || a.Kind != inofs.KindDir {
			t.Fatalf("to-dir after drain: attr=%+v err=%v", a, err)
		}
		if a, err := spy.mem.Lookup(ctx, inofs.RootIno, "to-sym"); err != nil || a.Kind != inofs.KindSymlink {
			t.Fatalf("to-sym after drain: attr=%+v err=%v", a, err)
		}
		rAttr, err := spy.mem.Lookup(ctx, inofs.RootIno, "rename-dst")
		if err != nil {
			t.Fatalf("rename-dst missing: %v", err)
		}
		got := make([]byte, 16)
		n, _ := spy.mem.ReadAt(ctx, rAttr.Ino, 0, got)
		if string(got[:n]) != "moved" {
			t.Fatalf("rename-dst content = %q, want %q", string(got[:n]), "moved")
		}
	})
}

func TestAsyncUnlinkHardlinkFallsBackSync(t *testing.T) {
	ctx := context.Background()
	spy := newAsyncUnlinkSpyFS()
	a := createMaterializedFile(t, spy.mem, inofs.RootIno, "link-a", []byte("shared"))
	if _, err := spy.mem.Link(ctx, a.Ino, inofs.RootIno, "link-b"); err != nil {
		t.Fatalf("Link: %v", err)
	}

	// Do not call Start() so any async unlink stays pending until Drain.
	wb, err := New(spy, Config{
		Policy:              PolicyWriteBack,
		Exclusive:           true,
		FlushInterval:       time.Hour,
		StreamingChunkBytes: -1,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = wb.Stop(ctx) })

	// Nlink == 2 -> must fall back to synchronous Inner.Unlink immediately.
	if err := wb.Unlink(ctx, inofs.RootIno, "link-a"); err != nil {
		t.Fatalf("Unlink(link-a): %v", err)
	}
	if got := spy.totalUnlinks.Load(); got != 1 {
		t.Fatalf("hardlink Unlink totalUnlinks = %d, want 1 (synchronous)", got)
	}
	if qs := wb.QueueStats(); qs.PendingOps != 0 {
		t.Fatalf("hardlink Unlink left PendingOps = %d, want 0", qs.PendingOps)
	}
	bAttr, err := wb.Lookup(ctx, inofs.RootIno, "link-b")
	if err != nil || bAttr.Nlink != 1 {
		t.Fatalf("link-b after unlinking link-a: attr=%+v err=%v", bAttr, err)
	}

	// Now Nlink == 1 -> takes async unlink path.
	if err := wb.Unlink(ctx, inofs.RootIno, "link-b"); err != nil {
		t.Fatalf("Unlink(link-b): %v", err)
	}
	if got := spy.totalUnlinks.Load(); got != 1 {
		t.Fatalf("last-link Unlink should be async before Drain: totalUnlinks=%d, want 1", got)
	}
	if qs := wb.QueueStats(); qs.PendingOps != 1 {
		t.Fatalf("PendingOps = %d, want 1", qs.PendingOps)
	}
	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	if got := spy.totalUnlinks.Load(); got != 2 {
		t.Fatalf("totalUnlinks after Drain = %d, want 2", got)
	}
}

func TestAsyncUnlinkWithInFlightFlush(t *testing.T) {
	ctx := context.Background()

	for _, failInFlightWrite := range []bool{false, true} {
		name := "flush_succeeds"
		if failInFlightWrite {
			name = "flush_fails_transiently"
		}
		t.Run(name, func(t *testing.T) {
			spy := newAsyncUnlinkSpyFS()
			cacheDir := t.TempDir()
			budget := membudget.New(8<<20, membudget.ModeEnforce, nil)
			a := createMaterializedFile(t, spy.mem, inofs.RootIno, "hot.bin", []byte("initial"))

			writeStarted := make(chan struct{}, 1)
			writeGate := make(chan struct{})
			unlinkStarted := make(chan string, 1)
			spy.mu.Lock()
			spy.writeStartedCh = writeStarted
			spy.blockWriteCh = writeGate
			spy.unlinkStartedCh = unlinkStarted
			if failInFlightWrite {
				spy.failWriteErr = inofs.ErrAgain
			}
			spy.mu.Unlock()

			wb, err := New(spy, Config{
				Policy:              PolicyWriteBack,
				Exclusive:           true,
				FlushInterval:       time.Hour,
				FlushDebounce:       time.Hour,
				CacheDir:            cacheDir,
				WriteCacheFreeRatio: -1,
				StreamingChunkBytes: -1,
				Budget:              budget,
			})
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			if err := wb.Start(ctx); err != nil {
				t.Fatalf("Start: %v", err)
			}
			var releaseWriteOnce sync.Once
			releaseWriteGate := func() { releaseWriteOnce.Do(func() { close(writeGate) }) }
			t.Cleanup(func() { _ = wb.Stop(context.Background()) })
			t.Cleanup(releaseWriteGate)

			if _, err := wb.WriteAt(ctx, a.Ino, 0, bytes.Repeat([]byte("X"), 64*1024)); err != nil {
				t.Fatalf("WriteAt: %v", err)
			}
			if err := wb.Flush(ctx, a.Ino); err != nil {
				t.Fatalf("Flush: %v", err)
			}

			// Start an in-flight flush that blocks in Inner.WriteSegments.
			flushDone := make(chan error, 1)
			go func() {
				flushDone <- wb.flushInode(ctx, a.Ino)
			}()
			select {
			case <-writeStarted:
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for WriteSegments to start")
			}

			// Foreground Unlink must NOT block on the in-flight flush.
			if err := wb.Unlink(ctx, inofs.RootIno, "hot.bin"); err != nil {
				t.Fatalf("Unlink while flush in-flight: %v", err)
			}
			if _, err := wb.Lookup(ctx, inofs.RootIno, "hot.bin"); !errors.Is(err, inofs.ErrNotFound) {
				t.Fatalf("Lookup after unlink = %v, want ErrNotFound", err)
			}

			// Background executePendingUnlink must wait on buf.flushMu before calling Inner.Unlink.
			select {
			case uName := <-unlinkStarted:
				t.Fatalf("Inner.Unlink(%s) fired before in-flight WriteSegments finished", uName)
			case <-time.After(50 * time.Millisecond):
			}

			// Release WriteSegments; both flush and async unlink must finish without races or leaks.
			releaseWriteGate()
			select {
			case ferr := <-flushDone:
				if failInFlightWrite && !errors.Is(ferr, inofs.ErrAgain) {
					t.Fatalf("expected ErrAgain from failing flush, got %v", ferr)
				}
				if !failInFlightWrite && ferr != nil {
					t.Fatalf("expected nil from flush, got %v", ferr)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for flush to finish")
			}

			if err := wb.Drain(ctx); err != nil {
				t.Fatalf("Drain: %v", err)
			}
			if _, err := spy.mem.Lookup(ctx, inofs.RootIno, "hot.bin"); !errors.Is(err, inofs.ErrNotFound) {
				t.Fatalf("hot.bin still exists on remote after Drain: err=%v", err)
			}
			if got := wb.StagedCount(); got != 0 {
				t.Fatalf("StagedCount = %d, want 0", got)
			}
			if used := budget.UsedBy(membudget.ClassWriteBuffer); used != 0 {
				t.Fatalf("write buffer budget leaked: %d bytes", used)
			}
		})
	}
}

func TestAsyncUnlinkWALCrashRecovery(t *testing.T) {
	ctx := context.Background()

	t.Run("replays_unlink_and_drops_superseded_data_wal", func(t *testing.T) {
		spy := newAsyncUnlinkSpyFS()
		cacheDir := t.TempDir()
		a := createMaterializedFile(t, spy.mem, inofs.RootIno, "doomed.txt", []byte("v1"))

		// Gate Inner.Unlink so crash happens before remote unlink completes.
		gate := make(chan struct{})
		spy.mu.Lock()
		spy.blockUnlinkCh = gate
		spy.mu.Unlock()

		wb1, err := New(spy, Config{
			Policy:              PolicyWriteBack,
			Exclusive:           true,
			FlushInterval:       time.Hour,
			FlushDebounce:       time.Hour,
			CacheDir:            cacheDir,
			WriteCacheFreeRatio: -1,
			StreamingChunkBytes: -1,
		})
		if err != nil {
			t.Fatalf("New wb1: %v", err)
		}
		if err := wb1.Start(ctx); err != nil {
			t.Fatalf("Start wb1: %v", err)
		}

		// Stage dirty data WAL on disk, then Unlink before data upload.
		if _, err := wb1.WriteAt(ctx, a.Ino, 0, []byte("unflushed-v2")); err != nil {
			t.Fatalf("WriteAt: %v", err)
		}
		if err := wb1.Flush(ctx, a.Ino); err != nil {
			t.Fatalf("Flush: %v", err)
		}
		if sc := wb1.StagedCount(); sc != 1 {
			t.Fatalf("expected 1 data WAL staged before unlink, got %d", sc)
		}

		if err := wb1.Unlink(ctx, inofs.RootIno, "doomed.txt"); err != nil {
			t.Fatalf("Unlink: %v", err)
		}
		// Superseded data WAL must be removed after stageKindUnlink WAL is written -> exactly 1 WAL left.
		if sc := wb1.StagedCount(); sc != 1 {
			t.Fatalf("expected 1 unlink WAL on disk (superseded data WAL removed), got %d", sc)
		}

		// Simulate abrupt crash without calling Drain/Stop.
		wb1.bgCancel()
		wb1.bgWG.Wait()

		// Confirm file still exists on remote before recovery.
		if _, err := spy.mem.Lookup(ctx, inofs.RootIno, "doomed.txt"); err != nil {
			t.Fatalf("expected doomed.txt still on remote pre-recovery, got %v", err)
		}

		// Restart fresh FS against same mem + cacheDir.
		spy.mu.Lock()
		spy.blockUnlinkCh = nil
		spy.mu.Unlock()
		close(gate)

		wb2, err := New(spy, Config{
			Policy:              PolicyWriteBack,
			Exclusive:           true,
			CacheDir:            cacheDir,
			WriteCacheFreeRatio: -1,
			StreamingChunkBytes: -1,
		})
		if err != nil {
			t.Fatalf("New wb2: %v", err)
		}
		if err := wb2.Start(ctx); err != nil {
			t.Fatalf("Start wb2: %v", err)
		}
		t.Cleanup(func() { _ = wb2.Stop(ctx) })

		rs := wb2.RecoverStats()
		if rs.RecoveredUnlinks != 1 || rs.RecoveredNodes != 0 || rs.RecoveredCreates != 0 || rs.FailedFiles != 0 || wb2.StagedCount() != 0 {
			t.Fatalf("unexpected recovery stats: %+v staged=%d", rs, wb2.StagedCount())
		}
		if _, err := spy.mem.Lookup(ctx, inofs.RootIno, "doomed.txt"); !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("doomed.txt was not unlinked by recovery: err=%v", err)
		}
	})

	t.Run("skips_when_different_node_id_occupies_name", func(t *testing.T) {
		spy := newAsyncUnlinkSpyFS()
		cacheDir := t.TempDir()
		createMaterializedFile(t, spy.mem, inofs.RootIno, "reused.txt", []byte("old-inode"))

		// Do not start background loop so WAL stays persisted on disk.
		wb1, err := New(spy, Config{
			Policy:              PolicyWriteBack,
			Exclusive:           true,
			CacheDir:            cacheDir,
			WriteCacheFreeRatio: -1,
			StreamingChunkBytes: -1,
		})
		if err != nil {
			t.Fatalf("New wb1: %v", err)
		}
		if err := wb1.Unlink(ctx, inofs.RootIno, "reused.txt"); err != nil {
			t.Fatalf("Unlink: %v", err)
		}
		if sc := wb1.StagedCount(); sc != 1 {
			t.Fatalf("expected 1 unlink WAL on disk, got %d", sc)
		}

		// Externally replace reused.txt on remote with a brand-new inode (different NodeID).
		if err := spy.mem.Unlink(ctx, inofs.RootIno, "reused.txt"); err != nil {
			t.Fatalf("external unlink: %v", err)
		}
		newAttr := createMaterializedFile(t, spy.mem, inofs.RootIno, "reused.txt", []byte("new-inode-must-survive"))

		wb2, err := New(spy, Config{
			Policy:              PolicyWriteBack,
			Exclusive:           true,
			CacheDir:            cacheDir,
			WriteCacheFreeRatio: -1,
			StreamingChunkBytes: -1,
		})
		if err != nil {
			t.Fatalf("New wb2: %v", err)
		}
		if err := wb2.Start(ctx); err != nil {
			t.Fatalf("Start wb2: %v", err)
		}
		t.Cleanup(func() { _ = wb2.Stop(ctx) })

		rs := wb2.RecoverStats()
		if rs.StaleRemoved != 1 || rs.RecoveredUnlinks != 0 || wb2.StagedCount() != 0 {
			t.Fatalf("expected stale unlink WAL skipped: stats=%+v staged=%d", rs, wb2.StagedCount())
		}
		gotAttr, err := spy.mem.Lookup(ctx, inofs.RootIno, "reused.txt")
		if err != nil || gotAttr.Ino != newAttr.Ino {
			t.Fatalf("replacement inode was wrongly deleted or altered: attr=%+v wantIno=%d err=%v", gotAttr, newAttr.Ino, err)
		}
	})

	t.Run("lazy_staging_skips_fg_fsync_but_recovers", func(t *testing.T) {
		spy := newAsyncUnlinkSpyFS()
		cacheDir := t.TempDir()
		createMaterializedFile(t, spy.mem, inofs.RootIno, "lazy.txt", []byte("data"))

		wb1, err := New(spy, Config{
			Policy:              PolicyWriteBack,
			Exclusive:           true,
			LazyStaging:         true,
			CacheDir:            cacheDir,
			WriteCacheFreeRatio: -1,
			StreamingChunkBytes: -1,
		})
		if err != nil {
			t.Fatalf("New wb1: %v", err)
		}
		if err := wb1.Unlink(ctx, inofs.RootIno, "lazy.txt"); err != nil {
			t.Fatalf("Unlink: %v", err)
		}
		if fs := wb1.stage.fileSyncs.Load(); fs != 0 {
			t.Fatalf("LazyStaging async unlink should not fsync in foreground: fileSyncs=%d", fs)
		}
		if sc := wb1.StagedCount(); sc != 1 {
			t.Fatalf("expected 1 staged unlink WAL, got %d", sc)
		}

		wb2, err := New(spy, Config{
			Policy:              PolicyWriteBack,
			Exclusive:           true,
			CacheDir:            cacheDir,
			WriteCacheFreeRatio: -1,
			StreamingChunkBytes: -1,
		})
		if err != nil {
			t.Fatalf("New wb2: %v", err)
		}
		if err := wb2.Start(ctx); err != nil {
			t.Fatalf("Start wb2: %v", err)
		}
		t.Cleanup(func() { _ = wb2.Stop(ctx) })

		if rs := wb2.RecoverStats(); rs.RecoveredUnlinks != 1 || wb2.StagedCount() != 0 {
			t.Fatalf("LazyStaging recovery stats = %+v staged=%d", rs, wb2.StagedCount())
		}
		if _, err := spy.mem.Lookup(ctx, inofs.RootIno, "lazy.txt"); !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("lazy.txt still exists after recovery: err=%v", err)
		}
	})
}

func TestAsyncUnlinkFsyncDirAndDrainErrorPropagation(t *testing.T) {
	ctx := context.Background()
	spy := newAsyncUnlinkSpyFS()
	cacheDir := t.TempDir()

	dirA, err := spy.mem.Mkdir(ctx, inofs.RootIno, "dirA", 0o755)
	if err != nil {
		t.Fatalf("mkdir dirA: %v", err)
	}
	dirB, err := spy.mem.Mkdir(ctx, inofs.RootIno, "dirB", 0o755)
	if err != nil {
		t.Fatalf("mkdir dirB: %v", err)
	}
	for i := range 8 {
		createMaterializedFile(t, spy.mem, dirA.Ino, fmt.Sprintf("a-%d", i), []byte("a"))
	}
	createMaterializedFile(t, spy.mem, dirB.Ino, "b-0", []byte("b"))

	// Do not call Start() so we deterministically control flushing via FsyncDir and Drain.
	wb, err := New(spy, Config{
		Policy:              PolicyWriteBack,
		Exclusive:           true,
		UploadConcurrency:   4,
		CacheDir:            cacheDir,
		WriteCacheFreeRatio: -1,
		StreamingChunkBytes: -1,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = wb.Stop(context.Background()) })

	for i := range 8 {
		if err := wb.Unlink(ctx, dirA.Ino, fmt.Sprintf("a-%d", i)); err != nil {
			t.Fatalf("Unlink a-%d: %v", i, err)
		}
	}
	if err := wb.Unlink(ctx, dirB.Ino, "b-0"); err != nil {
		t.Fatalf("Unlink b-0: %v", err)
	}

	// Inject error: FsyncDir(dirA) must propagate error cleanly and keep WALs intact.
	unlinkErr := errors.New("backend unlink failed")
	spy.mu.Lock()
	spy.failUnlinkErr = unlinkErr
	spy.mu.Unlock()

	if err := wb.FsyncDir(ctx, dirA.Ino); !errors.Is(err, unlinkErr) {
		t.Fatalf("FsyncDir(dirA) with failing unlink = %v, want %v", err, unlinkErr)
	}
	if sc := wb.StagedCount(); sc != 9 {
		t.Fatalf("WALs must remain intact on failed FsyncDir: StagedCount=%d, want 9", sc)
	}
	if err := wb.Drain(ctx); !errors.Is(err, unlinkErr) {
		t.Fatalf("Drain with failing unlink = %v, want %v", err, unlinkErr)
	}

	// Clear injected error: FsyncDir(dirA) flushes ONLY dirA, leaving dirB pending.
	spy.mu.Lock()
	spy.failUnlinkErr = nil
	spy.mu.Unlock()

	if err := wb.FsyncDir(ctx, dirA.Ino); err != nil {
		t.Fatalf("FsyncDir(dirA) after recovery: %v", err)
	}
	if qs := wb.QueueStats(); qs.PendingOps != 1 {
		t.Fatalf("after FsyncDir(dirA), PendingOps = %d, want 1 (dirB)", qs.PendingOps)
	}
	if _, err := spy.mem.Lookup(ctx, dirB.Ino, "b-0"); err != nil {
		t.Fatalf("dirB/b-0 should still be pending until Drain: err=%v", err)
	}

	// Drain flushes remaining dirB pending unlink and cleans up WAL.
	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	if qs := wb.QueueStats(); qs.PendingOps != 0 {
		t.Fatalf("after Drain, PendingOps = %d, want 0", qs.PendingOps)
	}
	if sc := wb.StagedCount(); sc != 0 {
		t.Fatalf("after Drain, StagedCount = %d, want 0", sc)
	}
	if _, err := spy.mem.Lookup(ctx, dirB.Ino, "b-0"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("dirB/b-0 still exists after Drain: err=%v", err)
	}
}

func TestAsyncUnlinkImmediateBudgetAndSpillReclaimAndStopOnError(t *testing.T) {
	ctx := context.Background()

	t.Run("immediate_budget_and_spill_reclaim_on_unlink", func(t *testing.T) {
		spy := newAsyncUnlinkSpyFS()
		budget := membudget.New(4<<20, membudget.ModeEnforce, nil)
		ramFile := createMaterializedFile(t, spy.mem, inofs.RootIno, "ram-dirty.bin", nil)
		spillFile := createMaterializedFile(t, spy.mem, inofs.RootIno, "spill-dirty.bin", nil)

		// Do not call Start() so remote unlinks remain pending while we check reclaim.
		wb, err := New(spy, Config{
			Policy:              PolicyWriteBack,
			Exclusive:           true,
			FlushInterval:       time.Hour,
			FlushDebounce:       time.Hour,
			WriteCacheDir:       t.TempDir(),
			WriteCacheFreeRatio: -1,
			SpillThresholdBytes: 4096,
			StreamingChunkBytes: -1,
			Budget:              budget,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		t.Cleanup(func() { _ = wb.Stop(context.Background()) })

		if _, err := wb.WriteAt(ctx, ramFile.Ino, 0, bytes.Repeat([]byte("R"), 2048)); err != nil {
			t.Fatalf("WriteAt RAM: %v", err)
		}
		if _, err := wb.WriteAt(ctx, spillFile.Ino, 0, bytes.Repeat([]byte("S"), 16384)); err != nil {
			t.Fatalf("WriteAt spill: %v", err)
		}
		if budget.UsedBy(membudget.ClassWriteBuffer) == 0 || wb.SpilledBytes() == 0 {
			t.Fatalf("expected nonzero RAM (%d) and spill (%d) before unlink",
				budget.UsedBy(membudget.ClassWriteBuffer), wb.SpilledBytes())
		}

		if err := wb.Unlink(ctx, inofs.RootIno, "ram-dirty.bin"); err != nil {
			t.Fatalf("Unlink ram-dirty: %v", err)
		}
		if err := wb.Unlink(ctx, inofs.RootIno, "spill-dirty.bin"); err != nil {
			t.Fatalf("Unlink spill-dirty: %v", err)
		}

		// Both RAM budget and disk spill must be reclaimed immediately before remote Unlink runs!
		if got := budget.UsedBy(membudget.ClassWriteBuffer); got != 0 {
			t.Fatalf("RAM budget not immediately reclaimed on async unlink: %d", got)
		}
		if got := wb.SpilledBytes(); got != 0 {
			t.Fatalf("SpilledBytes not immediately reclaimed on async unlink: %d", got)
		}
		if got := spy.totalUnlinks.Load(); got != 0 {
			t.Fatalf("expected 0 remote unlinks before Drain, got %d", got)
		}
		if err := wb.Drain(ctx); err != nil {
			t.Fatalf("Drain: %v", err)
		}
		if got := spy.totalUnlinks.Load(); got != 2 {
			t.Fatalf("expected 2 remote unlinks after Drain, got %d", got)
		}
	})

	t.Run("stop_with_failing_unlink_cleans_up_pins_and_keeps_wal", func(t *testing.T) {
		spy := newAsyncUnlinkSpyFS()
		cacheDir := t.TempDir()
		dirAttr, err := spy.mem.Mkdir(ctx, inofs.RootIno, "faildir", 0o755)
		if err != nil {
			t.Fatalf("mkdir: %v", err)
		}
		createMaterializedFile(t, spy.mem, dirAttr.Ino, "stuck.txt", []byte("x"))

		failErr := errors.New("backend down")
		spy.mu.Lock()
		spy.failUnlinkErr = failErr
		spy.mu.Unlock()

		wb, err := New(spy, Config{
			Policy:              PolicyWriteBack,
			Exclusive:           true,
			FlushInterval:       time.Hour,
			CacheDir:            cacheDir,
			WriteCacheFreeRatio: -1,
			StreamingChunkBytes: -1,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := wb.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}

		if err := wb.Unlink(ctx, dirAttr.Ino, "stuck.txt"); err != nil {
			t.Fatalf("Unlink: %v", err)
		}
		if err := wb.Stop(ctx); !errors.Is(err, failErr) {
			t.Fatalf("Stop = %v, want %v", err, failErr)
		}
		// Parent pin must be released on Stop, while stageKindUnlink WAL remains for next restart.
		if pins := spy.pinCount(dirAttr.Ino); pins != 0 {
			t.Fatalf("parent pin leaked after failed Stop: %d", pins)
		}

		// Clear failure and restart -> recovery replays the preserved stageKindUnlink WAL!
		spy.mu.Lock()
		spy.failUnlinkErr = nil
		spy.mu.Unlock()

		wb2, err := New(spy, Config{
			Policy:              PolicyWriteBack,
			Exclusive:           true,
			CacheDir:            cacheDir,
			WriteCacheFreeRatio: -1,
			StreamingChunkBytes: -1,
		})
		if err != nil {
			t.Fatalf("New wb2: %v", err)
		}
		if err := wb2.Start(ctx); err != nil {
			t.Fatalf("Start wb2: %v", err)
		}
		t.Cleanup(func() { _ = wb2.Stop(context.Background()) })

		if rs := wb2.RecoverStats(); rs.RecoveredUnlinks != 1 || wb2.StagedCount() != 0 {
			t.Fatalf("recovery after failed Stop = %+v staged=%d", rs, wb2.StagedCount())
		}
		if _, err := spy.mem.Lookup(ctx, dirAttr.Ino, "stuck.txt"); !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("stuck.txt still exists after recovery: err=%v", err)
		}
	})

	t.Run("waiter_observes_inflight_bg_failure_without_hanging", func(t *testing.T) {
		spy := newAsyncUnlinkSpyFS()
		createMaterializedFile(t, spy.mem, inofs.RootIno, "flaky.txt", []byte("x"))

		gate := make(chan struct{})
		started := make(chan string, 1)
		failErr := inofs.ErrAgain
		spy.mu.Lock()
		spy.blockUnlinkCh = gate
		spy.unlinkStartedCh = started
		spy.failUnlinkErr = failErr
		spy.mu.Unlock()

		wb, err := New(spy, Config{
			Policy:              PolicyWriteBack,
			Exclusive:           true,
			FlushInterval:       time.Hour,
			StreamingChunkBytes: -1,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := wb.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		var releaseOnce sync.Once
		releaseGate := func() { releaseOnce.Do(func() { close(gate) }) }
		t.Cleanup(func() { _ = wb.Stop(context.Background()) })
		t.Cleanup(releaseGate)

		if err := wb.Unlink(ctx, inofs.RootIno, "flaky.txt"); err != nil {
			t.Fatalf("Unlink: %v", err)
		}
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for bg unlink to start")
		}

		// Launch Create while bg unlink is in-flight and will fail with ErrAgain.
		createErrCh := make(chan error, 1)
		go func() {
			_, f, cerr := wb.Create(ctx, inofs.RootIno, "flaky.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
			if f != nil {
				_ = f.Release(ctx)
			}
			createErrCh <- cerr
		}()
		time.Sleep(30 * time.Millisecond)
		releaseGate()

		select {
		case cerr := <-createErrCh:
			if !errors.Is(cerr, failErr) {
				t.Fatalf("Create waiting on failing unlink = %v, want %v", cerr, failErr)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Create hung when in-flight unlink failed")
		}

		// Clear failure: subsequent Create retries the pending unlink and succeeds!
		spy.mu.Lock()
		spy.blockUnlinkCh = nil
		spy.failUnlinkErr = nil
		spy.mu.Unlock()

		_, f, err := wb.Create(ctx, inofs.RootIno, "flaky.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if err != nil {
			t.Fatalf("Create after clearing error: %v", err)
		}
		_ = f.Release(ctx)
	})
}

type msMtimeFS struct {
	inofs.BaseFS
	mem *inofs.MemFS
}

func newMSMtimeFS() *msMtimeFS {
	m := inofs.NewMemFS()
	return &msMtimeFS{BaseFS: inofs.BaseFS{Inner: m}, mem: m}
}

func truncAttrMS(a inofs.Attr) inofs.Attr {
	a.Atime = a.Atime.Truncate(time.Millisecond)
	a.Mtime = a.Mtime.Truncate(time.Millisecond)
	a.Ctime = a.Ctime.Truncate(time.Millisecond)
	return a
}

func (m *msMtimeFS) GetAttr(ctx context.Context, ino uint64) (inofs.Attr, error) {
	a, err := m.mem.GetAttr(ctx, ino)
	if err != nil {
		return inofs.Attr{}, err
	}
	return truncAttrMS(a), nil
}

func (m *msMtimeFS) WriteSegments(ctx context.Context, ino uint64, segments []inofs.WriteSegment, expectedSize *int64) (inofs.Attr, error) {
	a, err := m.mem.WriteSegments(ctx, ino, segments, expectedSize)
	if err != nil {
		return inofs.Attr{}, err
	}
	if cas, ok := inofs.WriteCASFrom(ctx); ok && cas.Mtime != nil {
		mt := cas.Mtime.Truncate(time.Millisecond)
		a, err = m.mem.SetAttr(ctx, ino, inofs.SetAttrRequest{Mtime: &mt})
		if err != nil {
			return inofs.Attr{}, err
		}
	}
	return truncAttrMS(a), nil
}

func (m *msMtimeFS) BatchCreate(ctx context.Context, items []inofs.BatchCreateItem) ([]inofs.BatchCreateResult, error) {
	res, err := m.mem.BatchCreate(ctx, items)
	if err != nil {
		return nil, err
	}
	for i := range res {
		if res[i].Err == nil {
			res[i].Attr = truncAttrMS(res[i].Attr)
		}
	}
	return res, nil
}

func TestLocalMtimeTruncatedToMillisecond(t *testing.T) {
	ctx := context.Background()
	inner := newMSMtimeFS()
	mem := inner.mem
	wb, err := New(inner, Config{
		Policy:              PolicyWriteBack,
		Exclusive:           true,
		FlushInterval:       time.Hour,
		FlushDebounce:       time.Hour,
		WriteCacheDir:       t.TempDir(),
		WriteCacheFreeRatio: -1,
		SpillThresholdBytes: 512,
		StreamingChunkBytes: -1,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = wb.Stop(ctx) })

	assertMS := func(label string, ts time.Time) {
		t.Helper()
		if ts.Nanosecond()%int(time.Millisecond) != 0 {
			t.Fatalf("%s timestamp %v has sub-millisecond nanoseconds (%d)", label, ts, ts.Nanosecond())
		}
	}

	// 1. Deferred tempNode: WriteAt (RAM), WriteAt (Spill), SetAttr(Size), Open(O_TRUNC), Create(O_TRUNC), Fallocate.
	tAttr, tf, err := wb.Create(ctx, inofs.RootIno, "temp-ms.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("Create temp: %v", err)
	}
	assertMS("Create temp mtime", tAttr.Mtime)
	assertMS("Create temp ctime", tAttr.Ctime)

	if _, err := tf.WriteAt(ctx, 0, []byte("small-ram-write")); err != nil {
		t.Fatalf("WriteAt RAM: %v", err)
	}
	got, err := wb.GetAttr(ctx, tAttr.Ino)
	if err != nil {
		t.Fatalf("GetAttr RAM: %v", err)
	}
	assertMS("temp WriteAt(RAM) mtime", got.Mtime)
	assertMS("temp WriteAt(RAM) ctime", got.Ctime)

	if _, err := tf.WriteAt(ctx, 0, bytes.Repeat([]byte("S"), 2048)); err != nil {
		t.Fatalf("WriteAt Spill: %v", err)
	}
	got, err = wb.GetAttr(ctx, tAttr.Ino)
	if err != nil {
		t.Fatalf("GetAttr Spill: %v", err)
	}
	assertMS("temp WriteAt(Spill) mtime", got.Mtime)
	assertMS("temp WriteAt(Spill) ctime", got.Ctime)

	sz := int64(100)
	got, err = wb.SetAttr(ctx, tAttr.Ino, inofs.SetAttrRequest{Size: &sz})
	if err != nil {
		t.Fatalf("SetAttr(Size) temp: %v", err)
	}
	assertMS("temp SetAttr(Size) mtime", got.Mtime)
	assertMS("temp SetAttr(Size) ctime", got.Ctime)

	if err := wb.Fallocate(ctx, tAttr.Ino, 0, 200, 0); err != nil {
		t.Fatalf("Fallocate extend temp: %v", err)
	}
	got, err = wb.GetAttr(ctx, tAttr.Ino)
	if err != nil {
		t.Fatalf("GetAttr Fallocate: %v", err)
	}
	assertMS("temp Fallocate mtime", got.Mtime)
	assertMS("temp Fallocate ctime", got.Ctime)
	_ = tf.Release(ctx)

	of, err := wb.Open(ctx, tAttr.Ino, uint32(os.O_RDWR|os.O_TRUNC))
	if err != nil {
		t.Fatalf("Open(O_TRUNC) temp: %v", err)
	}
	_ = of.Release(ctx)
	got, err = wb.GetAttr(ctx, tAttr.Ino)
	if err != nil {
		t.Fatalf("GetAttr Open(O_TRUNC): %v", err)
	}
	assertMS("temp Open(O_TRUNC) mtime", got.Mtime)
	assertMS("temp Open(O_TRUNC) ctime", got.Ctime)

	// 2. Materialized real inode: WriteAt, SetAttr(Size), Open(O_TRUNC).
	rAttr := createMaterializedFile(t, mem, inofs.RootIno, "real-ms.txt", []byte("seed"))
	// Ensure initial remote mtime is in the past so local lastModTime wins overlayAttr.
	past := time.Unix(1700000000, 0).UTC()
	if _, err := mem.SetAttr(ctx, rAttr.Ino, inofs.SetAttrRequest{Mtime: &past}); err != nil {
		t.Fatalf("seed past mtime: %v", err)
	}

	if _, err := wb.WriteAt(ctx, rAttr.Ino, 0, []byte("updated-real")); err != nil {
		t.Fatalf("WriteAt real: %v", err)
	}
	got, err = wb.GetAttr(ctx, rAttr.Ino)
	if err != nil {
		t.Fatalf("GetAttr real WriteAt: %v", err)
	}
	assertMS("real WriteAt mtime", got.Mtime)

	sz2 := int64(4)
	got, err = wb.SetAttr(ctx, rAttr.Ino, inofs.SetAttrRequest{Size: &sz2})
	if err != nil {
		t.Fatalf("SetAttr(Size) real: %v", err)
	}
	assertMS("real SetAttr(Size) mtime", got.Mtime)

	rf, err := wb.Open(ctx, rAttr.Ino, uint32(os.O_RDWR|os.O_TRUNC))
	if err != nil {
		t.Fatalf("Open(O_TRUNC) real: %v", err)
	}
	_ = rf.Release(ctx)
	got, err = wb.GetAttr(ctx, rAttr.Ino)
	if err != nil {
		t.Fatalf("GetAttr real Open(O_TRUNC): %v", err)
	}
	assertMS("real Open(O_TRUNC) mtime", got.Mtime)

	// Verify pre-Drain vs post-Drain mtime equality (remount parity).
	if _, err := wb.WriteAt(ctx, rAttr.Ino, 0, []byte("parity-check")); err != nil {
		t.Fatalf("WriteAt parity: %v", err)
	}
	beforeDrain, err := wb.GetAttr(ctx, rAttr.Ino)
	if err != nil {
		t.Fatalf("GetAttr before drain: %v", err)
	}
	assertMS("beforeDrain mtime", beforeDrain.Mtime)
	time.Sleep(5 * time.Millisecond)
	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("Drain parity: %v", err)
	}
	afterDrain, err := inner.GetAttr(ctx, rAttr.Ino)
	if err != nil {
		t.Fatalf("inner GetAttr after drain: %v", err)
	}
	if !beforeDrain.Mtime.Equal(afterDrain.Mtime) {
		t.Fatalf("mtime mismatch before vs after Drain: before=%v after=%v", beforeDrain.Mtime, afterDrain.Mtime)
	}

	// 3. Explicit SetAttr(Mtime) with sub-millisecond nanoseconds must remain untouched in dirtyMeta.
	exactNS := time.Unix(1700000123, 456789123).UTC()
	got, err = wb.SetAttr(ctx, rAttr.Ino, inofs.SetAttrRequest{Mtime: &exactNS})
	if err != nil {
		t.Fatalf("SetAttr explicit exact ns: %v", err)
	}
	if !got.Mtime.Equal(exactNS) {
		t.Fatalf("explicit SetAttr(Mtime) altered: got %v, want %v", got.Mtime, exactNS)
	}
}

func TestAsyncUnlinkConcurrentRenamePreservesDirtyBuffer(t *testing.T) {
	ctx := context.Background()
	spy := newAsyncUnlinkSpyFS()
	a := createMaterializedFile(t, spy.mem, inofs.RootIno, "a", []byte("old-data"))

	wb, err := New(spy, Config{
		Policy:              PolicyWriteBack,
		Exclusive:           true,
		FlushInterval:       time.Hour,
		FlushDebounce:       time.Hour,
		CacheDir:            t.TempDir(),
		WriteCacheFreeRatio: -1,
		StreamingChunkBytes: -1,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := wb.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	lookupEntered := make(chan string, 4)
	lookupGate := make(chan struct{})
	var releaseOnce sync.Once
	releaseLookup := func() { releaseOnce.Do(func() { close(lookupGate) }) }
	t.Cleanup(func() { _ = wb.Stop(context.Background()) })
	t.Cleanup(releaseLookup)

	// Buffer dirty data in writeback without flushing yet.
	if _, err := wb.WriteAt(ctx, a.Ino, 0, []byte("new-data")); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}

	// Pause Unlink("a") inside its Inner.Lookup window, then launch Rename("a", "moved").
	spy.mu.Lock()
	spy.lookupEnteredCh = lookupEntered
	spy.blockLookupCh = lookupGate
	spy.mu.Unlock()

	unlinkDone := make(chan error, 1)
	go func() {
		unlinkDone <- wb.Unlink(ctx, inofs.RootIno, "a")
	}()
	select {
	case got := <-lookupEntered:
		if got != "a" {
			t.Fatalf("unexpected lookup %q", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Unlink to enter Inner.Lookup")
	}

	renameDone := make(chan error, 1)
	go func() {
		renameDone <- wb.Rename(ctx, inofs.RootIno, "a", inofs.RootIno, "moved", 0)
	}()

	// Rename must block on nsBusy["a"] until Unlink publishes pendingUnlinks["a"]
	// (so Rename cannot slip between Lookup and discardBufLocked and lose "new-data").
	select {
	case rerr := <-renameDone:
		t.Fatalf("Rename completed while Unlink held dentry reservation: err=%v", rerr)
	case <-time.After(50 * time.Millisecond):
	}

	releaseLookup()

	if err := <-unlinkDone; err != nil {
		t.Fatalf("Unlink: %v", err)
	}
	rerr := <-renameDone
	if !errors.Is(rerr, inofs.ErrNotFound) {
		t.Fatalf("Rename after serialized Unlink = %v, want ErrNotFound", rerr)
	}
	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	if _, err := spy.mem.Lookup(ctx, inofs.RootIno, "moved"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("moved should not exist after Unlink won serialization, err=%v", err)
	}
}

type partialResolverFS struct {
	*asyncUnlinkSpyFS
	hideIno uint64
}

func (p *partialResolverFS) ResolveNodeID(ino uint64) (string, bool) {
	if ino == p.hideIno {
		return "", false
	}
	return fmt.Sprintf("nid-%d", ino), true
}

func (p *partialResolverFS) InternNodeID(_ context.Context, nodeID string) (uint64, error) {
	var ino uint64
	if _, err := fmt.Sscanf(nodeID, "nid-%d", &ino); err != nil {
		return 0, inofs.ErrNotFound
	}
	return ino, nil
}

func TestAsyncUnlinkMissingTargetNodeIDFallsBackToSync(t *testing.T) {
	ctx := context.Background()
	spy := newAsyncUnlinkSpyFS()
	a := createMaterializedFile(t, spy.mem, inofs.RootIno, "no-id.txt", []byte("keep"))

	inner := &partialResolverFS{asyncUnlinkSpyFS: spy, hideIno: a.Ino}
	wb, err := New(inner, Config{
		Policy:              PolicyWriteBack,
		Exclusive:           true,
		FlushInterval:       time.Hour,
		FlushDebounce:       time.Hour,
		CacheDir:            t.TempDir(),
		WriteCacheFreeRatio: -1,
		StreamingChunkBytes: -1,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := wb.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = wb.Stop(context.Background()) })

	// Unlink must fall back to synchronous Inner.Unlink instead of writing an
	// identity-less unlink WAL.
	if err := wb.Unlink(ctx, inofs.RootIno, "no-id.txt"); err != nil {
		t.Fatalf("Unlink: %v", err)
	}
	if got := spy.totalUnlinks.Load(); got != 1 {
		t.Fatalf("expected synchronous Inner.Unlink count=1, got %d", got)
	}
	if sc := wb.StagedCount(); sc != 0 {
		t.Fatalf("expected 0 WAL files after sync fallback, got %d", sc)
	}
	if _, err := spy.mem.Lookup(ctx, inofs.RootIno, "no-id.txt"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("expected file removed synchronously, got %v", err)
	}
}

// noResolverFS wraps a Filesystem WITHOUT embedding BaseFS or implementing
// NodeIDResolver so inofs.As[inofs.NodeIDResolver] returns false.
type noResolverFS struct {
	inofs.Filesystem
}

func TestAsyncUnlinkNoResolverWithStageFallsBackToSync(t *testing.T) {
	ctx := context.Background()
	spy := newAsyncUnlinkSpyFS()
	_ = createMaterializedFile(t, spy.mem, inofs.RootIno, "no-resolver.txt", []byte("keep"))

	wb, err := New(&noResolverFS{Filesystem: spy}, Config{
		Policy:              PolicyWriteBack,
		Exclusive:           true,
		FlushInterval:       time.Hour,
		FlushDebounce:       time.Hour,
		CacheDir:            t.TempDir(),
		WriteCacheFreeRatio: -1,
		StreamingChunkBytes: -1,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := wb.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = wb.Stop(context.Background()) })

	// With CacheDir configured (WAL enabled) and no NodeIDResolver, Unlink must
	// execute synchronously rather than acknowledging an un-WAL'd async unlink.
	if err := wb.Unlink(ctx, inofs.RootIno, "no-resolver.txt"); err != nil {
		t.Fatalf("Unlink: %v", err)
	}
	if got := spy.totalUnlinks.Load(); got != 1 {
		t.Fatalf("expected synchronous Inner.Unlink count=1, got %d", got)
	}
	if sc := wb.StagedCount(); sc != 0 {
		t.Fatalf("expected 0 WAL files after sync fallback, got %d", sc)
	}
	if _, err := spy.mem.Lookup(ctx, inofs.RootIno, "no-resolver.txt"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("expected file removed synchronously, got %v", err)
	}
}

func TestAsyncUnlinkRecoveryClearsSupersededDataWALError(t *testing.T) {
	ctx := context.Background()
	spy := newAsyncUnlinkSpyFS()
	mem := spy.mem
	a := createMaterializedFile(t, mem, inofs.RootIno, "doomed.txt", []byte("v1"))
	b := createMaterializedFile(t, mem, inofs.RootIno, "other.txt", []byte("v1"))
	// Advance both files' remote revisions to simulate commits before crash.
	if _, err := mem.WriteSegments(ctx, a.Ino, []inofs.WriteSegment{{Offset: 0, Data: []byte("v2")}}, nil); err != nil {
		t.Fatalf("bump a rev: %v", err)
	}
	if _, err := mem.WriteSegments(ctx, b.Ino, []inofs.WriteSegment{{Offset: 0, Data: []byte("v2")}}, nil); err != nil {
		t.Fatalf("bump b rev: %v", err)
	}

	resolver := &partialResolverFS{asyncUnlinkSpyFS: spy}
	rootNID, _ := resolver.ResolveNodeID(inofs.RootIno)
	aNID, _ := resolver.ResolveNodeID(a.Ino)
	bNID, _ := resolver.ResolveNodeID(b.Ino)

	t.Run("superseded_data_wal_cleared_by_unlink", func(t *testing.T) {
		cacheDir := t.TempDir()
		stage, err := openStageStore(Config{CacheDir: cacheDir}.stageDir(), nil)
		if err != nil {
			t.Fatalf("openStageStore: %v", err)
		}
		stalePayload := []byte("stale")
		// 1. Conflicting data WAL for doomed.txt (BaseRevision=1 < remote rev 2).
		if _, err := stage.persistStream(stageRecordMeta{
			Kind:         stageKindNode,
			NodeID:       aNID,
			BaseRevision: 1,
			Flags:        stageFlagHasBaseRev,
			OpID:         newStageOpID(),
		}, []spanRef{{start: 0, length: int64(len(stalePayload)), data: stalePayload}}, true); err != nil {
			t.Fatalf("persist data WAL: %v", err)
		}
		// 2. Subsequent unlink WAL for the exact same NodeID.
		if _, err := stage.persistStream(stageRecordMeta{
			Kind:         stageKindUnlink,
			ParentNodeID: rootNID,
			Name:         "doomed.txt",
			NodeID:       aNID,
			OpID:         newStageOpID(),
		}, nil, true); err != nil {
			t.Fatalf("persist unlink WAL: %v", err)
		}

		wb, err := New(resolver, Config{
			Policy:              PolicyWriteBack,
			Exclusive:           true,
			CacheDir:            cacheDir,
			WriteCacheFreeRatio: -1,
			StreamingChunkBytes: -1,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := wb.Start(ctx); err != nil {
			t.Fatalf("Start should succeed when unlink WAL supersedes data WAL conflict, got: %v", err)
		}
		t.Cleanup(func() { _ = wb.Stop(context.Background()) })

		if sc := wb.StagedCount(); sc != 0 {
			t.Fatalf("expected 0 remaining WALs, got %d", sc)
		}
		if _, err := mem.Lookup(ctx, inofs.RootIno, "doomed.txt"); !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("expected doomed.txt unlinked, got %v", err)
		}
		rs := wb.RecoverStats()
		if rs.RecoveredUnlinks != 1 || rs.StaleRemoved != 1 || rs.FailedFiles != 0 {
			t.Fatalf("unexpected recovery stats: %+v", rs)
		}
	})

	t.Run("superseded_data_wal_cleared_with_cached_attr_and_disabled_entry_ttl", func(t *testing.T) {
		// Regression: when cache.FS sits beneath writeback with EntryTTL < 0
		// and a long AttrTTL, data WAL replay caches the target's live Attr
		// before returning ErrConflictRevision, and subsequent cache.Unlink
		// cannot identify childIno (no dentry cache) to invalidate it.
		// Recovery must bypass cached attributes when confirming deletion, while
		// still retaining the conflict WAL when another live hardlink remains.
		for _, withHardlink := range []bool{false, true} {
			name := "single_link_deleted"
			if withHardlink {
				name = "live_hardlink_retained"
			}
			t.Run(name, func(t *testing.T) {
				target := createMaterializedFile(t, mem, inofs.RootIno, "cache_unlink_"+name+".txt", []byte("v1"))
				if _, err := mem.WriteSegments(ctx, target.Ino, []inofs.WriteSegment{{Offset: 0, Data: []byte("v2")}}, nil); err != nil {
					t.Fatalf("bump rev: %v", err)
				}
				if withHardlink {
					if _, err := mem.Link(ctx, target.Ino, inofs.RootIno, "cache_unlink_"+name+"_hl.txt"); err != nil {
						t.Fatalf("Link: %v", err)
					}
				}
				targetNID, _ := resolver.ResolveNodeID(target.Ino)

				cacheDir := t.TempDir()
				stage, err := openStageStore(Config{CacheDir: cacheDir}.stageDir(), nil)
				if err != nil {
					t.Fatalf("openStageStore: %v", err)
				}
				stalePayload := []byte("stale-cached")
				if _, err := stage.persistStream(stageRecordMeta{
					Kind:         stageKindNode,
					NodeID:       targetNID,
					BaseRevision: 1,
					Flags:        stageFlagHasBaseRev,
					OpID:         newStageOpID(),
				}, []spanRef{{start: 0, length: int64(len(stalePayload)), data: stalePayload}}, true); err != nil {
					t.Fatalf("persist data WAL: %v", err)
				}
				if _, err := stage.persistStream(stageRecordMeta{
					Kind:         stageKindUnlink,
					ParentNodeID: rootNID,
					Name:         "cache_unlink_" + name + ".txt",
					NodeID:       targetNID,
					OpID:         newStageOpID(),
				}, nil, true); err != nil {
					t.Fatalf("persist unlink WAL: %v", err)
				}

				cfs := cache.New(resolver, cache.Config{
					AttrTTL:  time.Hour,
					EntryTTL: -1,
					DirTTL:   -1,
				})
				t.Cleanup(func() { _ = cfs.Stop(context.Background()) })

				wb, err := New(cfs, Config{
					Policy:              PolicyWriteBack,
					Exclusive:           true,
					CacheDir:            cacheDir,
					WriteCacheFreeRatio: -1,
					StreamingChunkBytes: -1,
				})
				if err != nil {
					t.Fatalf("New: %v", err)
				}
				startErr := wb.Start(ctx)
				t.Cleanup(func() { _ = wb.Stop(context.Background()) })

				if !withHardlink {
					if startErr != nil {
						t.Fatalf("Start should succeed when unlinked target is gone on backend (bypassing cache AttrTTL), got: %v", startErr)
					}
					if sc := wb.StagedCount(); sc != 0 {
						t.Fatalf("expected 0 remaining WALs, got %d", sc)
					}
					if _, err := cfs.GetAttr(ctx, target.Ino); !errors.Is(err, inofs.ErrNotFound) {
						t.Fatalf("stale cached attr for deleted target should be invalidated, got: %v", err)
					}
				} else {
					if !errors.Is(startErr, ErrRecoveryConflict) {
						t.Fatalf("Start should preserve ErrRecoveryConflict when live hardlink remains, got: %v", startErr)
					}
					if sc := wb.StagedCount(); sc != 1 {
						t.Fatalf("expected 1 retained conflict WAL for live hardlink, got %d", sc)
					}
				}
			})
		}
	})

	t.Run("unrelated_failed_data_wal_preserved", func(t *testing.T) {
		c := createMaterializedFile(t, mem, inofs.RootIno, "doomed2.txt", []byte("v1"))
		if _, err := mem.WriteSegments(ctx, c.Ino, []inofs.WriteSegment{{Offset: 0, Data: []byte("v2")}}, nil); err != nil {
			t.Fatalf("bump c rev: %v", err)
		}
		cNID, _ := resolver.ResolveNodeID(c.Ino)

		cacheDir := t.TempDir()
		stage, err := openStageStore(Config{CacheDir: cacheDir}.stageDir(), nil)
		if err != nil {
			t.Fatalf("openStageStore: %v", err)
		}
		otherPayload := []byte("other-stale")
		// Unrelated conflicting data WAL for other.txt (must NOT be cleared by doomed2.txt unlink).
		if _, err := stage.persistStream(stageRecordMeta{
			Kind:         stageKindNode,
			NodeID:       bNID,
			BaseRevision: 1,
			Flags:        stageFlagHasBaseRev,
			OpID:         newStageOpID(),
		}, []spanRef{{start: 0, length: int64(len(otherPayload)), data: otherPayload}}, true); err != nil {
			t.Fatalf("persist other data WAL: %v", err)
		}
		// Unlink WAL for doomed2.txt.
		if _, err := stage.persistStream(stageRecordMeta{
			Kind:         stageKindUnlink,
			ParentNodeID: rootNID,
			Name:         "doomed2.txt",
			NodeID:       cNID,
			OpID:         newStageOpID(),
		}, nil, true); err != nil {
			t.Fatalf("persist unlink WAL: %v", err)
		}

		wb, err := New(resolver, Config{
			Policy:              PolicyWriteBack,
			Exclusive:           true,
			CacheDir:            cacheDir,
			WriteCacheFreeRatio: -1,
			StreamingChunkBytes: -1,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := wb.Start(ctx); !errors.Is(err, ErrRecoveryConflict) {
			t.Fatalf("Start = %v, want ErrRecoveryConflict for unrelated other.txt WAL", err)
		}
		if sc := wb.StagedCount(); sc != 1 {
			t.Fatalf("expected 1 preserved WAL for other.txt, got %d", sc)
		}
		if _, err := mem.Lookup(ctx, inofs.RootIno, "doomed2.txt"); !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("expected doomed2.txt unlinked, got %v", err)
		}
	})

	t.Run("hardlinked_node_retains_failed_data_wal_after_dentry_unlink", func(t *testing.T) {
		hl := createMaterializedFile(t, mem, inofs.RootIno, "hl-a.txt", []byte("BASE"))
		if _, err := mem.Link(ctx, hl.Ino, inofs.RootIno, "hl-b.txt"); err != nil {
			t.Fatalf("Link hl-b.txt: %v", err)
		}
		if _, err := mem.WriteSegments(ctx, hl.Ino, []inofs.WriteSegment{{Offset: 0, Data: []byte("BASE2")}}, nil); err != nil {
			t.Fatalf("bump hl rev: %v", err)
		}
		hlNID, _ := resolver.ResolveNodeID(hl.Ino)

		cacheDir := t.TempDir()
		stage, err := openStageStore(Config{CacheDir: cacheDir}.stageDir(), nil)
		if err != nil {
			t.Fatalf("openStageStore: %v", err)
		}
		dirtyPayload := []byte("DIRTY!")
		if _, err := stage.persistStream(stageRecordMeta{
			Kind:         stageKindNode,
			NodeID:       hlNID,
			BaseRevision: 1,
			Flags:        stageFlagHasBaseRev,
			OpID:         newStageOpID(),
		}, []spanRef{{start: 0, length: int64(len(dirtyPayload)), data: dirtyPayload}}, true); err != nil {
			t.Fatalf("persist data WAL: %v", err)
		}
		if _, err := stage.persistStream(stageRecordMeta{
			Kind:         stageKindUnlink,
			ParentNodeID: rootNID,
			Name:         "hl-a.txt",
			NodeID:       hlNID,
			OpID:         newStageOpID(),
		}, nil, true); err != nil {
			t.Fatalf("persist unlink WAL: %v", err)
		}

		wb, err := New(resolver, Config{
			Policy:              PolicyWriteBack,
			Exclusive:           true,
			CacheDir:            cacheDir,
			WriteCacheFreeRatio: -1,
			StreamingChunkBytes: -1,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := wb.Start(ctx); !errors.Is(err, ErrRecoveryConflict) {
			t.Fatalf("Start = %v, want ErrRecoveryConflict because hardlink hl-b.txt is still live", err)
		}
		if sc := wb.StagedCount(); sc != 1 {
			t.Fatalf("expected failed data WAL retained for live hardlink hl-b.txt, got StagedCount=%d", sc)
		}
		if _, err := mem.Lookup(ctx, inofs.RootIno, "hl-a.txt"); !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("expected hl-a.txt unlinked, got %v", err)
		}
		if _, err := mem.Lookup(ctx, inofs.RootIno, "hl-b.txt"); err != nil {
			t.Fatalf("expected live hardlink hl-b.txt preserved, got %v", err)
		}
	})
}

/* Finding 1: ReadDirPage Cursor Domain Stability With cache.FS */

func TestReadDirPageCursorTransitionsWithCache(t *testing.T) {
	ctx := context.Background()

	t.Run("inner_cursor_survives_mid_pagination_async_unlink", func(t *testing.T) {
		spy := newAsyncUnlinkSpyFS()
		createMaterializedFile(t, spy.mem, inofs.RootIno, "a", []byte("a"))
		createMaterializedFile(t, spy.mem, inofs.RootIno, "b", []byte("b"))
		createMaterializedFile(t, spy.mem, inofs.RootIno, "c", []byte("c"))

		gate := make(chan struct{})
		var closeOnce sync.Once
		releaseGate := func() { closeOnce.Do(func() { close(gate) }) }
		t.Cleanup(releaseGate)
		spy.mu.Lock()
		spy.blockUnlinkCh = gate
		spy.mu.Unlock()

		cfs := cache.New(spy, cache.Config{
			Exclusive: true,
			DirTTL:    time.Minute,
		})
		wb, err := New(cfs, Config{
			Policy:              PolicyWriteBack,
			Exclusive:           true,
			FlushInterval:       time.Hour,
			FlushDebounce:       time.Hour,
			CacheDir:            t.TempDir(),
			WriteCacheFreeRatio: -1,
			StreamingChunkBytes: -1,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := wb.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		t.Cleanup(func() {
			releaseGate()
			_ = wb.Stop(context.Background())
		})

		// Warm cache.FS complete directory cache so ReadDirPage issues "cache-idx:".
		if entries, err := wb.ReadDir(ctx, inofs.RootIno); err != nil || len(entries) != 3 {
			t.Fatalf("warm ReadDir: len=%d err=%v", len(entries), err)
		}

		p1, err := wb.ReadDirPage(ctx, inofs.RootIno, "", 1)
		if err != nil {
			t.Fatalf("ReadDirPage page 1: %v", err)
		}
		if len(p1.Entries) != 1 || p1.Entries[0].Name != "a" || p1.NextCursor != "cache-idx:1" {
			t.Fatalf("page 1 = (%+v, next=%q), want [a] next=cache-idx:1", p1.Entries, p1.NextCursor)
		}

		// Queue async unlink of "c" mid-pagination while cache.FS still holds [a, b, c].
		if err := wb.Unlink(ctx, inofs.RootIno, "c"); err != nil {
			t.Fatalf("Unlink(c): %v", err)
		}

		p2, err := wb.ReadDirPage(ctx, inofs.RootIno, p1.NextCursor, 1)
		if err != nil {
			t.Fatalf("ReadDirPage page 2 with cache cursor %q failed: %v", p1.NextCursor, err)
		}
		if len(p2.Entries) != 1 || p2.Entries[0].Name != "b" {
			t.Fatalf("page 2 = (%+v, next=%q), want [b]", p2.Entries, p2.NextCursor)
		}

		// Continue to EOF: filtered "c" must never be returned.
		var rest []string
		cursor := p2.NextCursor
		for cursor != "" {
			p, perr := wb.ReadDirPage(ctx, inofs.RootIno, cursor, 1)
			if perr != nil {
				t.Fatalf("ReadDirPage(%q): %v", cursor, perr)
			}
			for _, e := range p.Entries {
				rest = append(rest, e.Name)
			}
			cursor = p.NextCursor
		}
		if len(rest) != 0 {
			t.Fatalf("expected no entries after [a, b] with c unlinked, got %v", rest)
		}
	})

	t.Run("inner_cursor_advances_past_empty_filtered_page", func(t *testing.T) {
		spy := newAsyncUnlinkSpyFS()
		createMaterializedFile(t, spy.mem, inofs.RootIno, "a", []byte("a"))
		createMaterializedFile(t, spy.mem, inofs.RootIno, "b", []byte("b"))
		createMaterializedFile(t, spy.mem, inofs.RootIno, "c", []byte("c"))

		gate := make(chan struct{})
		var closeOnce sync.Once
		releaseGate := func() { closeOnce.Do(func() { close(gate) }) }
		t.Cleanup(releaseGate)
		spy.mu.Lock()
		spy.blockUnlinkCh = gate
		spy.mu.Unlock()

		cfs := cache.New(spy, cache.Config{
			Exclusive: true,
			DirTTL:    time.Minute,
		})
		wb, err := New(cfs, Config{
			Policy:              PolicyWriteBack,
			Exclusive:           true,
			FlushInterval:       time.Hour,
			FlushDebounce:       time.Hour,
			CacheDir:            t.TempDir(),
			WriteCacheFreeRatio: -1,
			StreamingChunkBytes: -1,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := wb.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		t.Cleanup(func() {
			releaseGate()
			_ = wb.Stop(context.Background())
		})

		if _, err := wb.ReadDir(ctx, inofs.RootIno); err != nil {
			t.Fatalf("warm ReadDir: %v", err)
		}
		p1, err := wb.ReadDirPage(ctx, inofs.RootIno, "", 1)
		if err != nil || p1.NextCursor != "cache-idx:1" {
			t.Fatalf("page 1 = (%+v, %v), want next=cache-idx:1", p1, err)
		}

		// Unlink middle entry "b": page 2 must advance past the empty filtered page to return "c".
		if err := wb.Unlink(ctx, inofs.RootIno, "b"); err != nil {
			t.Fatalf("Unlink(b): %v", err)
		}
		p2, err := wb.ReadDirPage(ctx, inofs.RootIno, p1.NextCursor, 1)
		if err != nil {
			t.Fatalf("ReadDirPage page 2: %v", err)
		}
		if len(p2.Entries) != 1 || p2.Entries[0].Name != "c" || p2.NextCursor != "" {
			t.Fatalf("page 2 = (%+v, next=%q), want [c] next=\"\"", p2.Entries, p2.NextCursor)
		}
	})

	t.Run("wb_cursor_survives_drain_without_leaking_to_cache", func(t *testing.T) {
		spy := newAsyncUnlinkSpyFS()
		createMaterializedFile(t, spy.mem, inofs.RootIno, "a", []byte("a"))
		createMaterializedFile(t, spy.mem, inofs.RootIno, "b", []byte("b"))
		createMaterializedFile(t, spy.mem, inofs.RootIno, "c", []byte("c"))

		gate := make(chan struct{})
		var closeOnce sync.Once
		releaseGate := func() { closeOnce.Do(func() { close(gate) }) }
		t.Cleanup(releaseGate)
		spy.mu.Lock()
		spy.blockUnlinkCh = gate
		spy.mu.Unlock()

		cfs := cache.New(spy, cache.Config{
			Exclusive: true,
			DirTTL:    time.Minute,
		})
		wb, err := New(cfs, Config{
			Policy:              PolicyWriteBack,
			Exclusive:           true,
			FlushInterval:       time.Hour,
			FlushDebounce:       time.Hour,
			CacheDir:            t.TempDir(),
			WriteCacheFreeRatio: -1,
			StreamingChunkBytes: -1,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := wb.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		t.Cleanup(func() {
			releaseGate()
			_ = wb.Stop(context.Background())
		})

		if err := wb.Unlink(ctx, inofs.RootIno, "c"); err != nil {
			t.Fatalf("Unlink(c): %v", err)
		}

		// Listing starts with pending unlink -> issues writeback-owned "wb-idx:1".
		p1, err := wb.ReadDirPage(ctx, inofs.RootIno, "", 1)
		if err != nil {
			t.Fatalf("ReadDirPage page 1: %v", err)
		}
		if len(p1.Entries) != 1 || p1.Entries[0].Name != "a" || p1.NextCursor != "wb-idx:1" {
			t.Fatalf("page 1 = (%+v, next=%q), want [a] next=wb-idx:1", p1.Entries, p1.NextCursor)
		}

		// Complete and drain the pending unlink before requesting page 2.
		releaseGate()
		if err := wb.Drain(ctx); err != nil {
			t.Fatalf("Drain: %v", err)
		}

		// Page 2 with "wb-idx:1" must remain on local merged path and never forward "wb-idx:" to cache.FS.
		p2, err := wb.ReadDirPage(ctx, inofs.RootIno, p1.NextCursor, 1)
		if err != nil {
			t.Fatalf("ReadDirPage page 2 (%q) after Drain failed: %v", p1.NextCursor, err)
		}
		if len(p2.Entries) != 1 || p2.Entries[0].Name != "b" || p2.NextCursor != "" {
			t.Fatalf("page 2 = (%+v, next=%q), want [b] next=\"\"", p2.Entries, p2.NextCursor)
		}

		// Malformed wb-idx cursor returns ErrInvalid.
		if _, err := wb.ReadDirPage(ctx, inofs.RootIno, "wb-idx:notanint", 1); !errors.Is(err, inofs.ErrInvalid) {
			t.Fatalf("malformed wb-idx cursor err = %v, want ErrInvalid", err)
		}
	})
}

/* Finding 2: WAL Recovery Retains Unlink WAL When Target NodeID Fails To Resolve */

type emptyOrHiddenResolverFS struct {
	*asyncUnlinkSpyFS
	hideIno  uint64
	emptyIno uint64
}

func (r *emptyOrHiddenResolverFS) ResolveNodeID(ino uint64) (string, bool) {
	if ino == r.hideIno {
		return "", false
	}
	if ino == r.emptyIno {
		return "", true
	}
	return fmt.Sprintf("nid-%d", ino), true
}

func (r *emptyOrHiddenResolverFS) InternNodeID(_ context.Context, nodeID string) (uint64, error) {
	var ino uint64
	if _, err := fmt.Sscanf(nodeID, "nid-%d", &ino); err != nil {
		return 0, inofs.ErrNotFound
	}
	return ino, nil
}

func TestAsyncUnlinkRecoveryUnresolvedTargetIDRetainsWAL(t *testing.T) {
	ctx := context.Background()
	spy := newAsyncUnlinkSpyFS()
	cacheDir := t.TempDir()
	a := createMaterializedFile(t, spy.mem, inofs.RootIno, "retain.txt", []byte("important"))

	resolver := &emptyOrHiddenResolverFS{asyncUnlinkSpyFS: spy}

	// Do not start background workers so the unlink WAL stays persisted on disk.
	wb1, err := New(resolver, Config{
		Policy:              PolicyWriteBack,
		Exclusive:           true,
		CacheDir:            cacheDir,
		WriteCacheFreeRatio: -1,
		StreamingChunkBytes: -1,
	})
	if err != nil {
		t.Fatalf("New wb1: %v", err)
	}
	if err := wb1.Unlink(ctx, inofs.RootIno, "retain.txt"); err != nil {
		t.Fatalf("Unlink: %v", err)
	}
	if sc := wb1.StagedCount(); sc != 1 {
		t.Fatalf("expected 1 staged unlink WAL, got %d", sc)
	}

	// Restart 1a: resolver hides target inode ID (!ok) -> must return retryable ErrStale and retain WAL.
	resolver.hideIno = a.Ino
	wb2, err := New(resolver, Config{
		Policy:              PolicyWriteBack,
		Exclusive:           true,
		CacheDir:            cacheDir,
		WriteCacheFreeRatio: -1,
		StreamingChunkBytes: -1,
	})
	if err != nil {
		t.Fatalf("New wb2: %v", err)
	}
	if err := wb2.Start(ctx); !errors.Is(err, inofs.ErrStale) {
		t.Fatalf("Start with hidden target node_id = %v, want ErrStale", err)
	}
	if sc := wb2.StagedCount(); sc != 1 {
		t.Fatalf("WAL was wrongly deleted on unresolved target ID: StagedCount=%d, want 1", sc)
	}
	if _, err := spy.mem.Lookup(ctx, inofs.RootIno, "retain.txt"); err != nil {
		t.Fatalf("file should still exist on remote after deferred recovery: %v", err)
	}

	// Restart 1b: resolver returns ("", true) -> must ALSO return retryable ErrStale and retain WAL.
	resolver.hideIno = 0
	resolver.emptyIno = a.Ino
	wb2b, err := New(resolver, Config{
		Policy:              PolicyWriteBack,
		Exclusive:           true,
		CacheDir:            cacheDir,
		WriteCacheFreeRatio: -1,
		StreamingChunkBytes: -1,
	})
	if err != nil {
		t.Fatalf("New wb2b: %v", err)
	}
	if err := wb2b.Start(ctx); !errors.Is(err, inofs.ErrStale) {
		t.Fatalf("Start with empty target node_id = %v, want ErrStale", err)
	}
	if sc := wb2b.StagedCount(); sc != 1 {
		t.Fatalf("WAL was wrongly deleted on empty target ID: StagedCount=%d, want 1", sc)
	}

	// Restart 2: restore mapping -> recovery succeeds, removes WAL, and deletes remote file.
	resolver.emptyIno = 0
	wb3, err := New(resolver, Config{
		Policy:              PolicyWriteBack,
		Exclusive:           true,
		CacheDir:            cacheDir,
		WriteCacheFreeRatio: -1,
		StreamingChunkBytes: -1,
	})
	if err != nil {
		t.Fatalf("New wb3: %v", err)
	}
	if err := wb3.Start(ctx); err != nil {
		t.Fatalf("Start after restoring resolver: %v", err)
	}
	t.Cleanup(func() { _ = wb3.Stop(context.Background()) })

	rs := wb3.RecoverStats()
	if rs.RecoveredUnlinks != 1 || rs.FailedFiles != 0 || wb3.StagedCount() != 0 {
		t.Fatalf("unexpected recovery stats = %+v staged=%d", rs, wb3.StagedCount())
	}
	if _, err := spy.mem.Lookup(ctx, inofs.RootIno, "retain.txt"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("retain.txt still exists after successful recovery: %v", err)
	}
}

/* Finding 3: CommitQueueMaxPending Backpressure & pendingUnlinkOrder Compaction */

func TestAsyncUnlinkBackpressureAndOrderCompaction(t *testing.T) {
	ctx := context.Background()

	t.Run("commit_queue_max_pending_bounds_async_unlinks_and_wals", func(t *testing.T) {
		spy := newAsyncUnlinkSpyFS()
		const totalFiles = 10
		for i := range totalFiles {
			createMaterializedFile(t, spy.mem, inofs.RootIno, fmt.Sprintf("bp-%02d.txt", i), []byte("data"))
		}

		gate := make(chan struct{})
		started := make(chan string, totalFiles*2)
		var closeOnce sync.Once
		releaseGate := func() { closeOnce.Do(func() { close(gate) }) }
		t.Cleanup(releaseGate)

		spy.mu.Lock()
		spy.blockUnlinkCh = gate
		spy.unlinkStartedCh = started
		spy.mu.Unlock()

		wb, err := New(spy, Config{
			Policy:                PolicyWriteBack,
			Exclusive:             true,
			UploadConcurrency:     1,
			CommitQueueMaxPending: 2,
			FlushInterval:         time.Hour,
			FlushDebounce:         time.Hour,
			CacheDir:              t.TempDir(),
			WriteCacheFreeRatio:   -1,
			StreamingChunkBytes:   -1,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := wb.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		t.Cleanup(func() {
			releaseGate()
			_ = wb.Stop(context.Background())
		})

		// First 2 unlinks enqueue asynchronously up to CommitQueueMaxPending=2.
		for i := range 2 {
			if err := wb.Unlink(ctx, inofs.RootIno, fmt.Sprintf("bp-%02d.txt", i)); err != nil {
				t.Fatalf("Unlink bp-%02d: %v", i, err)
			}
		}
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for background worker to start first unlink")
		}

		wb.mu.Lock()
		pending := len(wb.pendingUnlinks)
		wb.mu.Unlock()
		if pending != 2 || wb.StagedCount() != 2 {
			t.Fatalf("after 2 unlinks: pendingUnlinks=%d staged=%d, want 2/2", pending, wb.StagedCount())
		}

		// 3rd unlink must fall back synchronously into Inner.Unlink and block until gate opens,
		// without adding a 3rd pendingUnlink or 3rd WAL file.
		thirdDone := make(chan error, 1)
		go func() {
			thirdDone <- wb.Unlink(ctx, inofs.RootIno, "bp-02.txt")
		}()

		select {
		case name := <-started:
			if name != "bp-02.txt" {
				t.Fatalf("expected 3rd unlink to enter Inner.Unlink synchronously, got %q", name)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("3rd unlink did not enter synchronous Inner.Unlink fallback")
		}
		select {
		case err := <-thirdDone:
			t.Fatalf("3rd unlink returned before gate opened: err=%v", err)
		case <-time.After(40 * time.Millisecond):
		}

		// Launch remaining 7 unlinks concurrently while gate is still closed:
		// pendingUnlinks and WAL count must NEVER exceed 2.
		restErrs := make(chan error, totalFiles-3)
		for i := 3; i < totalFiles; i++ {
			name := fmt.Sprintf("bp-%02d.txt", i)
			go func() {
				restErrs <- wb.Unlink(ctx, inofs.RootIno, name)
			}()
		}
		time.Sleep(40 * time.Millisecond)

		wb.mu.Lock()
		pendingWhileBlocked := len(wb.pendingUnlinks)
		wb.mu.Unlock()
		stagedWhileBlocked := wb.StagedCount()
		if pendingWhileBlocked > 2 || stagedWhileBlocked > 2 {
			t.Fatalf("backpressure violated while blocked: pendingUnlinks=%d staged=%d (max 2)",
				pendingWhileBlocked, stagedWhileBlocked)
		}

		releaseGate()
		if err := <-thirdDone; err != nil {
			t.Fatalf("3rd unlink failed: %v", err)
		}
		for range totalFiles - 3 {
			if err := <-restErrs; err != nil {
				t.Fatalf("concurrent fallback unlink failed: %v", err)
			}
		}
		if err := wb.Drain(ctx); err != nil {
			t.Fatalf("Drain: %v", err)
		}
		if got := spy.totalUnlinks.Load(); got != totalFiles {
			t.Fatalf("totalUnlinks = %d, want %d", got, totalFiles)
		}
		if wb.StagedCount() != 0 {
			t.Fatalf("StagedCount after Drain = %d, want 0", wb.StagedCount())
		}
	})

	t.Run("pending_unlink_order_compacted_across_64_same_name_cycles", func(t *testing.T) {
		spy := newAsyncUnlinkSpyFS()
		// Do not call Start() so executePendingUnlink (via FsyncDir) itself must retire pendingUnlinkOrder.
		wb, err := New(spy, Config{
			Policy:              PolicyWriteBack,
			Exclusive:           true,
			FlushInterval:       time.Hour,
			FlushDebounce:       time.Hour,
			CacheDir:            t.TempDir(),
			WriteCacheFreeRatio: -1,
			StreamingChunkBytes: -1,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		t.Cleanup(func() { _ = wb.Stop(context.Background()) })

		for i := range 64 {
			_, f, cerr := wb.Create(ctx, inofs.RootIno, "cycle.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
			if cerr != nil {
				t.Fatalf("cycle %d Create: %v", i, cerr)
			}
			if err := f.Release(ctx); err != nil {
				t.Fatalf("cycle %d Release: %v", i, err)
			}
			if err := wb.FsyncDir(ctx, inofs.RootIno); err != nil {
				t.Fatalf("cycle %d FsyncDir(create): %v", i, err)
			}
			if err := wb.Unlink(ctx, inofs.RootIno, "cycle.txt"); err != nil {
				t.Fatalf("cycle %d Unlink: %v", i, err)
			}
			if err := wb.FsyncDir(ctx, inofs.RootIno); err != nil {
				t.Fatalf("cycle %d FsyncDir(unlink): %v", i, err)
			}
		}

		wb.mu.Lock()
		orderLen := len(wb.pendingUnlinkOrder)
		mapLen := len(wb.pendingUnlinks)
		wb.mu.Unlock()
		if orderLen != 0 || mapLen != 0 {
			t.Fatalf("pendingUnlinkOrder leaked: len(order)=%d len(map)=%d, want 0/0", orderLen, mapLen)
		}
	})

	t.Run("sync_fallback_dirty_buf_preserved_on_error_and_dropped_on_success", func(t *testing.T) {
		spy := newAsyncUnlinkSpyFS()
		_ = createMaterializedFile(t, spy.mem, inofs.RootIno, "q0.txt", []byte("0"))
		dirty := createMaterializedFile(t, spy.mem, inofs.RootIno, "dirty.txt", []byte("base"))

		// Do not call Start() so q0.txt stays pending and fills CommitQueueMaxPending=1.
		wb, err := New(spy, Config{
			Policy:                PolicyWriteBack,
			Exclusive:             true,
			CommitQueueMaxPending: 1,
			FlushInterval:         time.Hour,
			FlushDebounce:         time.Hour,
			CacheDir:              t.TempDir(),
			WriteCacheFreeRatio:   -1,
			StreamingChunkBytes:   -1,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		t.Cleanup(func() { _ = wb.Stop(context.Background()) })

		if _, err := wb.WriteAt(ctx, dirty.Ino, 0, []byte("unflushed-dirty")); err != nil {
			t.Fatalf("WriteAt: %v", err)
		}
		if err := wb.Flush(ctx, dirty.Ino); err != nil {
			t.Fatalf("Flush: %v", err)
		}
		if sc := wb.StagedCount(); sc != 1 {
			t.Fatalf("expected 1 staged data WAL, got %d", sc)
		}

		// CommitQueueMaxPending=1 is already reached by dirty.txt's pending write,
		// so Unlink(dirty.txt) falls back to syncUnlink. Inject an error first:
		// failed Inner.Unlink must NOT drop dirty.txt's buffered data or WAL.
		unlinkErr := errors.New("injected unlink failure")
		spy.mu.Lock()
		spy.failUnlinkErr = unlinkErr
		spy.mu.Unlock()

		if err := wb.Unlink(ctx, inofs.RootIno, "dirty.txt"); !errors.Is(err, unlinkErr) {
			t.Fatalf("Unlink(dirty.txt) with failure = %v, want %v", err, unlinkErr)
		}
		buf := make([]byte, 32)
		n, err := wb.ReadAt(ctx, dirty.Ino, 0, buf)
		if err != nil || string(buf[:n]) != "unflushed-dirty" {
			t.Fatalf("failed syncUnlink lost dirty data: %q err=%v", string(buf[:n]), err)
		}
		if sc := wb.StagedCount(); sc != 1 {
			t.Fatalf("failed syncUnlink removed data WAL: StagedCount=%d, want 1", sc)
		}

		// Clear failure: syncUnlink succeeds and cleanly drops dirty.txt's buffer & WAL.
		spy.mu.Lock()
		spy.failUnlinkErr = nil
		spy.mu.Unlock()

		if err := wb.Unlink(ctx, inofs.RootIno, "dirty.txt"); err != nil {
			t.Fatalf("Unlink(dirty.txt) after clearing error: %v", err)
		}
		wb.mu.Lock()
		_, stillBuffered := wb.inodes[dirty.Ino]
		wb.mu.Unlock()
		if stillBuffered {
			t.Fatalf("succeeded syncUnlink left dirty buffer behind for ino %d", dirty.Ino)
		}
		if sc := wb.StagedCount(); sc != 0 {
			t.Fatalf("succeeded syncUnlink left stale data WAL: StagedCount=%d, want 0", sc)
		}
	})
}

/* Finding 4: Concurrent Unlink + Link Preserves Dirty Data on Hardlink */

type postLookupGateFS struct {
	*asyncUnlinkSpyFS

	gateMu           sync.Mutex
	postLookupName   string
	postLookupHitCh  chan struct{}
	postLookupGateCh chan struct{}
}

func (g *postLookupGateFS) Lookup(ctx context.Context, parent uint64, name string) (inofs.Attr, error) {
	attr, err := g.asyncUnlinkSpyFS.Lookup(ctx, parent, name)
	if err != nil {
		return inofs.Attr{}, err
	}
	g.gateMu.Lock()
	match := g.postLookupName != "" && g.postLookupName == name
	hit := g.postLookupHitCh
	gate := g.postLookupGateCh
	if match {
		// One-shot trigger so subsequent lookups (e.g., from test assertions) do not block.
		g.postLookupName = ""
	}
	g.gateMu.Unlock()

	if match {
		if hit != nil {
			select {
			case hit <- struct{}{}:
			default:
			}
		}
		if gate != nil {
			select {
			case <-gate:
			case <-ctx.Done():
				return inofs.Attr{}, ctx.Err()
			}
		}
	}
	return attr, nil
}

func TestAsyncUnlinkConcurrentLinkPreservesHardlinkDirtyData(t *testing.T) {
	ctx := context.Background()

	t.Run("link_during_post_lookup_window_preserves_dirty_data", func(t *testing.T) {
		spy := newAsyncUnlinkSpyFS()
		a := createMaterializedFile(t, spy.mem, inofs.RootIno, "a", []byte("BASE"))

		hitCh := make(chan struct{}, 1)
		gateCh := make(chan struct{})
		var releaseOnce sync.Once
		releaseGate := func() { releaseOnce.Do(func() { close(gateCh) }) }
		t.Cleanup(releaseGate)

		inner := &postLookupGateFS{
			asyncUnlinkSpyFS: spy,
			postLookupName:   "a",
			postLookupHitCh:  hitCh,
			postLookupGateCh: gateCh,
		}

		wb, err := New(inner, Config{
			Policy:              PolicyWriteBack,
			Exclusive:           true,
			FlushInterval:       time.Hour,
			FlushDebounce:       time.Hour,
			CacheDir:            t.TempDir(),
			WriteCacheFreeRatio: -1,
			StreamingChunkBytes: -1,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := wb.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		t.Cleanup(func() {
			releaseGate()
			_ = wb.Stop(context.Background())
		})

		// Buffer dirty data in writeback without flushing yet.
		if _, err := wb.WriteAt(ctx, a.Ino, 0, []byte("DIRTY!")); err != nil {
			t.Fatalf("WriteAt: %v", err)
		}

		// Launch Unlink("a"): Lookup sees Nlink==1, then pauses right before enqueue.
		unlinkErrCh := make(chan error, 1)
		go func() {
			unlinkErrCh <- wb.Unlink(ctx, inofs.RootIno, "a")
		}()
		select {
		case <-hitCh:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for Unlink post-Lookup window")
		}

		// While Unlink("a") is parked after seeing Nlink==1, create hardlink "b".
		bAttr, err := wb.Link(ctx, a.Ino, inofs.RootIno, "b")
		if err != nil {
			t.Fatalf("Link(a -> b): %v", err)
		}
		if bAttr.Ino != a.Ino {
			t.Fatalf("Link returned ino %d, want %d", bAttr.Ino, a.Ino)
		}

		releaseGate()
		if err := <-unlinkErrCh; err != nil {
			t.Fatalf("Unlink(a): %v", err)
		}

		// "b" must still be readable with "DIRTY!" before Drain (never ENOENT).
		gotB, err := wb.Lookup(ctx, inofs.RootIno, "b")
		if err != nil {
			t.Fatalf("Lookup(b) after concurrent Unlink(a): %v", err)
		}
		buf := make([]byte, 16)
		n, err := wb.ReadAt(ctx, gotB.Ino, 0, buf)
		if err != nil {
			t.Fatalf("ReadAt(b) before Drain: %v", err)
		}
		if string(buf[:n]) != "DIRTY!" {
			t.Fatalf("ReadAt(b) before Drain = %q, want %q", string(buf[:n]), "DIRTY!")
		}

		// After Drain, remote "b" must have "DIRTY!" (never reverted to "BASE") and "a" must be gone.
		if err := wb.Drain(ctx); err != nil {
			t.Fatalf("Drain: %v", err)
		}
		if _, err := spy.mem.Lookup(ctx, inofs.RootIno, "a"); !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("remote Lookup(a) after Drain = %v, want ErrNotFound", err)
		}
		remoteB, err := spy.mem.Lookup(ctx, inofs.RootIno, "b")
		if err != nil {
			t.Fatalf("remote Lookup(b) after Drain: %v", err)
		}
		n, err = spy.mem.ReadAt(ctx, remoteB.Ino, 0, buf)
		if err != nil {
			t.Fatalf("remote ReadAt(b): %v", err)
		}
		if string(buf[:n]) != "DIRTY!" {
			t.Fatalf("remote ReadAt(b) after Drain = %q, want %q", string(buf[:n]), "DIRTY!")
		}
	})

	t.Run("concurrent_unlink_and_link_race_stress", func(t *testing.T) {
		for iter := range 16 {
			spy := newAsyncUnlinkSpyFS()
			a := createMaterializedFile(t, spy.mem, inofs.RootIno, "a", []byte("BASE"))
			wb, err := New(spy, Config{
				Policy:              PolicyWriteBack,
				Exclusive:           true,
				FlushInterval:       time.Hour,
				FlushDebounce:       time.Hour,
				CacheDir:            t.TempDir(),
				WriteCacheFreeRatio: -1,
				StreamingChunkBytes: -1,
			})
			if err != nil {
				t.Fatalf("iter %d New: %v", iter, err)
			}
			if err := wb.Start(ctx); err != nil {
				t.Fatalf("iter %d Start: %v", iter, err)
			}
			if _, err := wb.WriteAt(ctx, a.Ino, 0, []byte("DIRTY!")); err != nil {
				t.Fatalf("iter %d WriteAt: %v", iter, err)
			}

			start := make(chan struct{})
			var wg sync.WaitGroup
			var unlinkErr, linkErr error
			wg.Add(2)
			go func() {
				defer wg.Done()
				<-start
				unlinkErr = wb.Unlink(ctx, inofs.RootIno, "a")
			}()
			go func() {
				defer wg.Done()
				<-start
				_, linkErr = wb.Link(ctx, a.Ino, inofs.RootIno, "b")
			}()
			close(start)
			wg.Wait()

			if unlinkErr != nil {
				t.Fatalf("iter %d Unlink(a): %v", iter, unlinkErr)
			}
			if linkErr != nil && !errors.Is(linkErr, inofs.ErrNotFound) {
				t.Fatalf("iter %d unexpected Link err: %v", iter, linkErr)
			}
			if err := wb.Drain(ctx); err != nil {
				t.Fatalf("iter %d Drain: %v", iter, err)
			}
			if linkErr == nil {
				bAttr, err := spy.mem.Lookup(ctx, inofs.RootIno, "b")
				if err != nil {
					t.Fatalf("iter %d Link succeeded but b missing: %v", iter, err)
				}
				buf := make([]byte, 16)
				n, err := spy.mem.ReadAt(ctx, bAttr.Ino, 0, buf)
				if err != nil {
					t.Fatalf("iter %d ReadAt(b): %v", iter, err)
				}
				if string(buf[:n]) != "DIRTY!" {
					t.Fatalf("iter %d b content = %q, want DIRTY!", iter, string(buf[:n]))
				}
			}
			_ = wb.Stop(context.Background())
		}
	})
}

/* Finding 5: Concurrent Unlink + Create/Mkdir/Symlink/Link/Rmdir Serialized via nsBusy */

func TestAsyncUnlinkConcurrentDeferredCreateNeverResurrectsOldRemote(t *testing.T) {
	ctx := context.Background()

	t.Run("deferred_create_waits_for_unlink_lookup_window", func(t *testing.T) {
		spy := newAsyncUnlinkSpyFS()
		createMaterializedFile(t, spy.mem, inofs.RootIno, "a", []byte("OLD-REMOTE"))

		wb, err := New(spy, Config{
			Policy:              PolicyWriteBack,
			Exclusive:           true,
			FlushInterval:       time.Hour,
			FlushDebounce:       time.Hour,
			CacheDir:            t.TempDir(),
			WriteCacheFreeRatio: -1,
			StreamingChunkBytes: -1,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := wb.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}

		lookupEntered := make(chan string, 4)
		lookupGate := make(chan struct{})
		var releaseOnce sync.Once
		releaseLookup := func() { releaseOnce.Do(func() { close(lookupGate) }) }
		t.Cleanup(func() {
			releaseLookup()
			_ = wb.Stop(context.Background())
		})

		spy.mu.Lock()
		spy.lookupEnteredCh = lookupEntered
		spy.blockLookupCh = lookupGate
		spy.mu.Unlock()

		unlinkDone := make(chan error, 1)
		go func() {
			unlinkDone <- wb.Unlink(ctx, inofs.RootIno, "a")
		}()
		select {
		case name := <-lookupEntered:
			if name != "a" {
				t.Fatalf("unexpected lookup %q", name)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for Unlink to enter Inner.Lookup")
		}

		// Launch deferred Create("a", O_RDWR|O_CREATE|O_TRUNC) writing "NEW-DATA".
		createDone := make(chan error, 1)
		go func() {
			_, f, cerr := wb.Create(ctx, inofs.RootIno, "a", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_TRUNC))
			if cerr != nil {
				createDone <- cerr
				return
			}
			if _, werr := f.WriteAt(ctx, 0, []byte("NEW-DATA")); werr != nil {
				_ = f.Release(ctx)
				createDone <- werr
				return
			}
			createDone <- f.Release(ctx)
		}()

		// Create must block on nsBusy["a"] until Unlink finishes its Lookup/WAL window.
		select {
		case cerr := <-createDone:
			t.Fatalf("Create slipped into Unlink's Lookup/WAL window: err=%v", cerr)
		case <-time.After(50 * time.Millisecond):
		}

		releaseLookup()

		if err := <-unlinkDone; err != nil {
			t.Fatalf("Unlink: %v", err)
		}
		if err := <-createDone; err != nil {
			t.Fatalf("Create: %v", err)
		}
		if err := wb.Drain(ctx); err != nil {
			t.Fatalf("Drain: %v", err)
		}

		attr, err := spy.mem.Lookup(ctx, inofs.RootIno, "a")
		if err != nil {
			t.Fatalf("Lookup(a): %v (replacement file must exist after Unlink -> Create)", err)
		}
		buf := make([]byte, 32)
		n, err := spy.mem.ReadAt(ctx, attr.Ino, 0, buf)
		if err != nil {
			t.Fatalf("ReadAt(a): %v", err)
		}
		if got := string(buf[:n]); got != "NEW-DATA" {
			t.Fatalf("resurrected stale content: got %q, want %q (never OLD-REMOTE)", got, "NEW-DATA")
		}
	})

	t.Run("mkdir_symlink_link_rmdir_wait_on_nsbusy_during_unlink", func(t *testing.T) {
		ops := []struct {
			name string
			run  func(ctx context.Context, wb *FS, linkSrc uint64) error
		}{
			{
				name: "Mkdir",
				run: func(ctx context.Context, wb *FS, _ uint64) error {
					_, err := wb.Mkdir(ctx, inofs.RootIno, "target", 0o755)
					return err
				},
			},
			{
				name: "Symlink",
				run: func(ctx context.Context, wb *FS, _ uint64) error {
					_, err := wb.Symlink(ctx, inofs.RootIno, "target", "dest")
					return err
				},
			},
			{
				name: "Link",
				run: func(ctx context.Context, wb *FS, linkSrc uint64) error {
					_, err := wb.Link(ctx, linkSrc, inofs.RootIno, "target")
					return err
				},
			},
			{
				name: "Rmdir",
				run: func(ctx context.Context, wb *FS, _ uint64) error {
					return wb.Rmdir(ctx, inofs.RootIno, "target")
				},
			},
		}

		for _, tc := range ops {
			t.Run(tc.name, func(t *testing.T) {
				spy := newAsyncUnlinkSpyFS()
				createMaterializedFile(t, spy.mem, inofs.RootIno, "target", []byte("OLD"))
				src := createMaterializedFile(t, spy.mem, inofs.RootIno, "src", []byte("SRC"))

				wb, err := New(spy, Config{
					Policy:              PolicyWriteBack,
					Exclusive:           true,
					FlushInterval:       time.Hour,
					FlushDebounce:       time.Hour,
					CacheDir:            t.TempDir(),
					WriteCacheFreeRatio: -1,
					StreamingChunkBytes: -1,
				})
				if err != nil {
					t.Fatalf("New: %v", err)
				}
				if err := wb.Start(ctx); err != nil {
					t.Fatalf("Start: %v", err)
				}

				lookupEntered := make(chan string, 4)
				lookupGate := make(chan struct{})
				var releaseOnce sync.Once
				releaseLookup := func() { releaseOnce.Do(func() { close(lookupGate) }) }
				t.Cleanup(func() {
					releaseLookup()
					_ = wb.Stop(context.Background())
				})

				spy.mu.Lock()
				spy.lookupEnteredCh = lookupEntered
				spy.blockLookupCh = lookupGate
				spy.mu.Unlock()

				unlinkDone := make(chan error, 1)
				go func() {
					unlinkDone <- wb.Unlink(ctx, inofs.RootIno, "target")
				}()
				select {
				case <-lookupEntered:
				case <-time.After(2 * time.Second):
					t.Fatal("timed out waiting for Unlink lookup")
				}

				opDone := make(chan error, 1)
				go func() {
					opDone <- tc.run(ctx, wb, src.Ino)
				}()

				select {
				case err := <-opDone:
					t.Fatalf("%s bypassed nsBusy during Unlink Lookup window: err=%v", tc.name, err)
				case <-time.After(40 * time.Millisecond):
				}

				releaseLookup()
				if err := <-unlinkDone; err != nil {
					t.Fatalf("Unlink: %v", err)
				}
				opErr := <-opDone
				if tc.name == "Rmdir" {
					if !errors.Is(opErr, inofs.ErrNotFound) {
						t.Fatalf("Rmdir after Unlink = %v, want ErrNotFound", opErr)
					}
				} else if opErr != nil {
					t.Fatalf("%s after Unlink: %v", tc.name, opErr)
				}
			})
		}
	})
}

/* Finding 6: Empty NodeID From Resolver Falls Back To Synchronous Unlink */

func TestAsyncUnlinkEmptyNodeIDResolverFallsBackToSync(t *testing.T) {
	ctx := context.Background()

	cases := []struct {
		name      string
		withStage bool
		emptyRoot bool
	}{
		{name: "stage_empty_parent_id", withStage: true, emptyRoot: true},
		{name: "stage_empty_target_id", withStage: true, emptyRoot: false},
		{name: "nostage_empty_target_id", withStage: false, emptyRoot: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			spy := newAsyncUnlinkSpyFS()
			a := createMaterializedFile(t, spy.mem, inofs.RootIno, "empty-id.txt", []byte("keep"))

			resolver := &emptyOrHiddenResolverFS{asyncUnlinkSpyFS: spy}
			if tc.emptyRoot {
				resolver.emptyIno = inofs.RootIno
			} else {
				resolver.emptyIno = a.Ino
			}

			cfg := Config{
				Policy:              PolicyWriteBack,
				Exclusive:           true,
				FlushInterval:       time.Hour,
				FlushDebounce:       time.Hour,
				WriteCacheFreeRatio: -1,
				StreamingChunkBytes: -1,
			}
			if tc.withStage {
				cfg.CacheDir = t.TempDir()
			}
			wb, err := New(resolver, cfg)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			// Do not call Start() so any accidental async enqueue would stay pending (totalUnlinks == 0).
			t.Cleanup(func() { _ = wb.Stop(context.Background()) })

			if err := wb.Unlink(ctx, inofs.RootIno, "empty-id.txt"); err != nil {
				t.Fatalf("Unlink: %v", err)
			}
			if got := spy.totalUnlinks.Load(); got != 1 {
				t.Fatalf("expected synchronous fallback totalUnlinks=1, got %d", got)
			}
			if sc := wb.StagedCount(); sc != 0 {
				t.Fatalf("expected 0 WAL files on sync fallback, got %d", sc)
			}
			if _, err := spy.mem.Lookup(ctx, inofs.RootIno, "empty-id.txt"); !errors.Is(err, inofs.ErrNotFound) {
				t.Fatalf("expected file removed synchronously, got %v", err)
			}
		})
	}
}

/* Finding 7: Open-Unlinked Files Preserve Buffered State On Standalone writeback.FS */

// openUnlinkedSpyFS emulates a POSIX-capable inner backend that keeps unlinked
// inodes accessible by inode number until all open handles are released, while
// reporting Nlink==1 before Unlink (so writeback.FS cannot rely on Nlink > 1).
type openUnlinkedSpyFS struct {
	*asyncUnlinkSpyFS
	orphanDirIno uint64

	openMu        sync.Mutex
	openCounts    map[uint64]int
	orphanNames   map[uint64]string
	openEnteredCh chan uint64
	blockOpenCh   chan struct{}
}

type openUnlinkedHandle struct {
	inofs.File
	fs  *openUnlinkedSpyFS
	ino uint64
}

func (h *openUnlinkedHandle) Release(ctx context.Context) error {
	relErr := h.File.Release(ctx)
	var orphanName string
	h.fs.openMu.Lock()
	if c := h.fs.openCounts[h.ino]; c <= 1 {
		delete(h.fs.openCounts, h.ino)
		orphanName = h.fs.orphanNames[h.ino]
		delete(h.fs.orphanNames, h.ino)
	} else {
		h.fs.openCounts[h.ino] = c - 1
	}
	h.fs.openMu.Unlock()
	if orphanName != "" {
		_ = h.fs.mem.Unlink(ctx, h.fs.orphanDirIno, orphanName)
	}
	return relErr
}

func newOpenUnlinkedSpyFS(t *testing.T) *openUnlinkedSpyFS {
	t.Helper()
	spy := newAsyncUnlinkSpyFS()
	orphanDir, err := spy.mem.Mkdir(context.Background(), inofs.RootIno, ".test-orphans", 0o755)
	if err != nil {
		t.Fatalf("mkdir orphan dir: %v", err)
	}
	return &openUnlinkedSpyFS{
		asyncUnlinkSpyFS: spy,
		orphanDirIno:     orphanDir.Ino,
		openCounts:       make(map[uint64]int),
		orphanNames:      make(map[uint64]string),
	}
}

func (o *openUnlinkedSpyFS) Open(ctx context.Context, ino uint64, flags uint32) (inofs.File, error) {
	o.openMu.Lock()
	entered := o.openEnteredCh
	blockCh := o.blockOpenCh
	o.openMu.Unlock()

	if entered != nil {
		select {
		case entered <- ino:
		default:
		}
	}
	if blockCh != nil {
		select {
		case <-blockCh:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	f, err := o.mem.Open(ctx, ino, flags)
	if err != nil {
		return nil, err
	}
	o.openMu.Lock()
	o.openCounts[ino]++
	o.openMu.Unlock()
	return &openUnlinkedHandle{File: f, fs: o, ino: ino}, nil
}

func (o *openUnlinkedSpyFS) Unlink(ctx context.Context, parent uint64, name string) error {
	attr, lerr := o.mem.Lookup(ctx, parent, name)
	if lerr == nil && attr.Kind != inofs.KindDir {
		o.openMu.Lock()
		open := o.openCounts[attr.Ino] > 0
		_, alreadyOrphan := o.orphanNames[attr.Ino]
		if open && !alreadyOrphan {
			oName := fmt.Sprintf("orphan-%d", attr.Ino)
			if _, err := o.mem.Link(ctx, attr.Ino, o.orphanDirIno, oName); err == nil {
				o.orphanNames[attr.Ino] = oName
			}
		}
		o.openMu.Unlock()
	}
	return o.asyncUnlinkSpyFS.Unlink(ctx, parent, name)
}

func (o *openUnlinkedSpyFS) GetAttr(ctx context.Context, ino uint64) (inofs.Attr, error) {
	attr, err := o.asyncUnlinkSpyFS.GetAttr(ctx, ino)
	if err != nil {
		return inofs.Attr{}, err
	}
	o.openMu.Lock()
	_, isOrphan := o.orphanNames[ino]
	o.openMu.Unlock()
	if isOrphan && attr.Nlink > 0 {
		attr.Nlink--
	}
	return attr, nil
}

func (o *openUnlinkedSpyFS) Lseek(ctx context.Context, ino uint64, offset int64, whence int) (int64, error) {
	return inofs.ForwardLseek(ctx, o.mem, ino, offset, whence)
}

func (o *openUnlinkedSpyFS) Fallocate(ctx context.Context, ino uint64, off, length int64, mode uint32) error {
	return inofs.ForwardFallocate(ctx, o.mem, ino, off, length, mode)
}

func TestAsyncUnlinkOpenFilePreservesBufferedState(t *testing.T) {
	ctx := context.Background()

	t.Run("open_unlinked_standalone_writeback", func(t *testing.T) {
		inner := newOpenUnlinkedSpyFS(t)
		workDir, err := inner.mem.Mkdir(ctx, inofs.RootIno, "work", 0o755)
		if err != nil {
			t.Fatalf("mkdir work: %v", err)
		}
		a := createMaterializedFile(t, inner.mem, workDir.Ino, "open.txt", []byte("OLD"))

		wb, err := New(inner, Config{
			Policy:              PolicyWriteBack,
			Exclusive:           true,
			FlushInterval:       time.Hour,
			FlushDebounce:       time.Hour,
			CacheDir:            t.TempDir(),
			WriteCacheFreeRatio: -1,
			StreamingChunkBytes: -1,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := wb.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		t.Cleanup(func() { _ = wb.Stop(context.Background()) })

		f, err := wb.Open(ctx, a.Ino, uint32(os.O_RDWR))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = f.Release(ctx) }()

		const fresh = "FRESH-OPEN-DATA"
		if _, err := f.WriteAt(ctx, 0, []byte(fresh)); err != nil {
			t.Fatalf("WriteAt: %v", err)
		}

		// Unlink while handle f is still open: must fall back synchronously without
		// setting unlinkedInos[a.Ino] or discarding dirty buffer.
		if err := wb.Unlink(ctx, workDir.Ino, "open.txt"); err != nil {
			t.Fatalf("Unlink(open.txt): %v", err)
		}
		if got := inner.totalUnlinks.Load(); got != 1 {
			t.Fatalf("open-file Unlink should run synchronously: totalUnlinks=%d, want 1", got)
		}
		if _, err := wb.Lookup(ctx, workDir.Ino, "open.txt"); !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("Lookup(open.txt) after Unlink = %v, want ErrNotFound", err)
		}

		// GetAttr, ReadAt, WriteAt, Lseek, Fallocate must all continue working cleanly.
		attr, err := wb.GetAttr(ctx, a.Ino)
		if err != nil {
			t.Fatalf("GetAttr(open-unlinked): %v", err)
		}
		if attr.Size != int64(len(fresh)) {
			t.Fatalf("GetAttr.Size = %d, want %d", attr.Size, len(fresh))
		}

		buf := make([]byte, 64)
		n, err := f.ReadAt(ctx, 0, buf)
		if err != nil {
			t.Fatalf("ReadAt(open-unlinked): %v", err)
		}
		if string(buf[:n]) != fresh {
			t.Fatalf("ReadAt = %q, want %q", string(buf[:n]), fresh)
		}

		if _, err := f.WriteAt(ctx, int64(len(fresh)), []byte("-MORE")); err != nil {
			t.Fatalf("second WriteAt(open-unlinked): %v", err)
		}
		wantAfterWrite := fresh + "-MORE"
		n, err = f.ReadAt(ctx, 0, buf)
		if err != nil {
			t.Fatalf("ReadAt after second WriteAt: %v", err)
		}
		if string(buf[:n]) != wantAfterWrite {
			t.Fatalf("ReadAt after second WriteAt = %q, want %q", string(buf[:n]), wantAfterWrite)
		}

		dataOff, err := wb.Lseek(ctx, a.Ino, 0, inofs.SeekData)
		if err != nil || dataOff != 0 {
			t.Fatalf("Lseek(SEEK_DATA) = (%d, %v), want (0, nil)", dataOff, err)
		}
		holeOff, err := wb.Lseek(ctx, a.Ino, 0, inofs.SeekHole)
		if err != nil || holeOff != int64(len(wantAfterWrite)) {
			t.Fatalf("Lseek(SEEK_HOLE) = (%d, %v), want (%d, nil)", holeOff, err, len(wantAfterWrite))
		}

		if err := wb.Fallocate(ctx, a.Ino, 0, 64, 0); err != nil {
			t.Fatalf("Fallocate(open-unlinked): %v", err)
		}
		attr, err = wb.GetAttr(ctx, a.Ino)
		if err != nil || attr.Size != 64 {
			t.Fatalf("GetAttr after Fallocate = (%+v, %v), want Size=64", attr, err)
		}
		n, err = f.ReadAt(ctx, 0, buf[:len(wantAfterWrite)])
		if err != nil || string(buf[:n]) != wantAfterWrite {
			t.Fatalf("ReadAt after Fallocate = (%q, %v), want %q", string(buf[:n]), err, wantAfterWrite)
		}
	})

	t.Run("concurrent_in_flight_open_blocks_async_unlink_discard", func(t *testing.T) {
		inner := newOpenUnlinkedSpyFS(t)
		workDir, err := inner.mem.Mkdir(ctx, inofs.RootIno, "work2", 0o755)
		if err != nil {
			t.Fatalf("mkdir work2: %v", err)
		}
		a := createMaterializedFile(t, inner.mem, workDir.Ino, "race-open.txt", []byte("OLD"))

		wb, err := New(inner, Config{
			Policy:              PolicyWriteBack,
			Exclusive:           true,
			FlushInterval:       time.Hour,
			FlushDebounce:       time.Hour,
			CacheDir:            t.TempDir(),
			WriteCacheFreeRatio: -1,
			StreamingChunkBytes: -1,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := wb.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}

		openEntered := make(chan uint64, 1)
		openGate := make(chan struct{})
		var releaseOnce sync.Once
		releaseOpen := func() { releaseOnce.Do(func() { close(openGate) }) }
		t.Cleanup(func() {
			releaseOpen()
			_ = wb.Stop(context.Background())
		})

		if _, err := wb.WriteAt(ctx, a.Ino, 0, []byte("FRESH-INFLIGHT")); err != nil {
			t.Fatalf("WriteAt: %v", err)
		}

		inner.openMu.Lock()
		inner.openEnteredCh = openEntered
		inner.blockOpenCh = openGate
		inner.openMu.Unlock()

		type openResult struct {
			f   inofs.File
			err error
		}
		openDone := make(chan openResult, 1)
		go func() {
			f, oerr := wb.Open(ctx, a.Ino, uint32(os.O_RDWR))
			openDone <- openResult{f: f, err: oerr}
		}()

		select {
		case ino := <-openEntered:
			if ino != a.Ino {
				t.Fatalf("unexpected open ino %d", ino)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for Open to enter Inner.Open")
		}

		// Register open handle inside inner so Inner.Unlink retains orphan while Open is in-flight.
		// More importantly, wb.openCounts[a.Ino] is still 0 here while wb.inFlightOpens[a.Ino] == 1!
		inner.openMu.Lock()
		inner.openCounts[a.Ino]++
		inner.openMu.Unlock()
		t.Cleanup(func() {
			inner.openMu.Lock()
			if c := inner.openCounts[a.Ino]; c <= 1 {
				delete(inner.openCounts, a.Ino)
			} else {
				inner.openCounts[a.Ino] = c - 1
			}
			inner.openMu.Unlock()
		})

		if err := wb.Unlink(ctx, workDir.Ino, "race-open.txt"); err != nil {
			t.Fatalf("Unlink while Open in-flight: %v", err)
		}
		if got := inner.totalUnlinks.Load(); got != 1 {
			t.Fatalf("Unlink during in-flight Open should fall back synchronously: totalUnlinks=%d", got)
		}

		releaseOpen()
		res := <-openDone
		if res.err != nil {
			t.Fatalf("Open: %v", res.err)
		}
		defer func() { _ = res.f.Release(ctx) }()

		buf := make([]byte, 32)
		n, err := res.f.ReadAt(ctx, 0, buf)
		if err != nil {
			t.Fatalf("ReadAt after concurrent Open+Unlink: %v", err)
		}
		if string(buf[:n]) != "FRESH-INFLIGHT" {
			t.Fatalf("ReadAt = %q, want %q", string(buf[:n]), "FRESH-INFLIGHT")
		}
		if _, err := wb.GetAttr(ctx, a.Ino); err != nil {
			t.Fatalf("GetAttr after concurrent Open+Unlink: %v", err)
		}
	})
}

/* Finding 8: ReadDir & ReadDirPage Pending-Unlink Snapshot Prevents Resurrection */

type readDirHookFS struct {
	*asyncUnlinkSpyFS

	hookMu       sync.Mutex
	preReadHit   chan struct{}
	preReadGate  chan struct{}
	postReadHit  chan struct{}
	postReadGate chan struct{}
}

func (h *readDirHookFS) waitHook(ctx context.Context, hit, gate chan struct{}) error {
	if hit != nil {
		select {
		case hit <- struct{}{}:
		default:
		}
	}
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func (h *readDirHookFS) ReadDir(ctx context.Context, ino uint64) ([]inofs.DirEntry, error) {
	h.hookMu.Lock()
	preHit, preGate := h.preReadHit, h.preReadGate
	postHit, postGate := h.postReadHit, h.postReadGate
	h.hookMu.Unlock()

	if err := h.waitHook(ctx, preHit, preGate); err != nil {
		return nil, err
	}
	entries, err := h.mem.ReadDir(ctx, ino)
	if err != nil {
		return nil, err
	}
	if err := h.waitHook(ctx, postHit, postGate); err != nil {
		return nil, err
	}
	return entries, nil
}

func (h *readDirHookFS) ReadDirPage(ctx context.Context, ino uint64, cursor string, limit int) (inofs.DirPage, error) {
	h.hookMu.Lock()
	preHit, preGate := h.preReadHit, h.preReadGate
	postHit, postGate := h.postReadHit, h.postReadGate
	h.hookMu.Unlock()

	if err := h.waitHook(ctx, preHit, preGate); err != nil {
		return inofs.DirPage{}, err
	}
	entries, err := h.mem.ReadDir(ctx, ino)
	if err != nil {
		return inofs.DirPage{}, err
	}
	page, err := inofs.PaginateDirEntries(entries, cursor, limit)
	if err != nil {
		return inofs.DirPage{}, err
	}
	if err := h.waitHook(ctx, postHit, postGate); err != nil {
		return inofs.DirPage{}, err
	}
	return page, nil
}

func TestAsyncUnlinkReadDirSnapshotPreventsStaleResurrection(t *testing.T) {
	ctx := context.Background()

	entryNames := func(entries []inofs.DirEntry) []string {
		names := make([]string, len(entries))
		for i, e := range entries {
			names[i] = e.Name
		}
		sort.Strings(names)
		return names
	}

	modes := []struct {
		name string
		list func(ctx context.Context, wb *FS) ([]inofs.DirEntry, error)
	}{
		{
			name: "ReadDir",
			list: func(ctx context.Context, wb *FS) ([]inofs.DirEntry, error) {
				return wb.ReadDir(ctx, inofs.RootIno)
			},
		},
		{
			name: "ReadDirPage_local_merged",
			list: func(ctx context.Context, wb *FS) ([]inofs.DirEntry, error) {
				page, err := wb.ReadDirPage(ctx, inofs.RootIno, "", 16)
				return page.Entries, err
			},
		},
		{
			name: "ReadDirPage_inner_cursor",
			list: func(ctx context.Context, wb *FS) ([]inofs.DirEntry, error) {
				page, err := wb.ReadDirPage(ctx, inofs.RootIno, "idx:0", 16)
				return page.Entries, err
			},
		},
	}

	for _, mode := range modes {
		t.Run(mode.name+"_stale_deleted_entry_filtered", func(t *testing.T) {
			spy := newAsyncUnlinkSpyFS()
			createMaterializedFile(t, spy.mem, inofs.RootIno, "keep.txt", []byte("k"))
			createMaterializedFile(t, spy.mem, inofs.RootIno, "deleted.txt", []byte("d"))

			unlinkGate := make(chan struct{})
			var unlinkOnce sync.Once
			releaseUnlink := func() { unlinkOnce.Do(func() { close(unlinkGate) }) }
			t.Cleanup(releaseUnlink)
			spy.mu.Lock()
			spy.blockUnlinkCh = unlinkGate
			spy.mu.Unlock()

			postHit := make(chan struct{}, 1)
			postGate := make(chan struct{})
			var postOnce sync.Once
			releasePost := func() { postOnce.Do(func() { close(postGate) }) }
			t.Cleanup(releasePost)

			inner := &readDirHookFS{
				asyncUnlinkSpyFS: spy,
				postReadHit:      postHit,
				postReadGate:     postGate,
			}

			wb, err := New(inner, Config{
				Policy:              PolicyWriteBack,
				Exclusive:           true,
				FlushInterval:       time.Hour,
				FlushDebounce:       time.Hour,
				CacheDir:            t.TempDir(),
				WriteCacheFreeRatio: -1,
				StreamingChunkBytes: -1,
			})
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			if err := wb.Start(ctx); err != nil {
				t.Fatalf("Start: %v", err)
			}
			t.Cleanup(func() {
				releaseUnlink()
				releasePost()
				_ = wb.Stop(context.Background())
			})

			// 1. Queue blocked async unlink of deleted.txt.
			if err := wb.Unlink(ctx, inofs.RootIno, "deleted.txt"); err != nil {
				t.Fatalf("Unlink: %v", err)
			}

			// 2. Start listing so Inner captures stale [deleted.txt, keep.txt] before unlink completes.
			type listRes struct {
				entries []inofs.DirEntry
				err     error
			}
			resCh := make(chan listRes, 1)
			go func() {
				e, lerr := mode.list(ctx, wb)
				resCh <- listRes{entries: e, err: lerr}
			}()

			select {
			case <-postHit:
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for inner ReadDir/ReadDirPage capture")
			}

			// 3. Complete async unlink and Drain so pendingUnlinks is now completely empty!
			releaseUnlink()
			if err := wb.Drain(ctx); err != nil {
				t.Fatalf("Drain: %v", err)
			}

			// 4. Release stale inner listing: deleted.txt MUST still be filtered out via snapshot!
			releasePost()
			res := <-resCh
			if res.err != nil {
				t.Fatalf("%s: %v", mode.name, res.err)
			}
			got := entryNames(res.entries)
			if len(got) != 1 || got[0] != "keep.txt" {
				t.Fatalf("%s resurrected deleted.txt: got %v, want [keep.txt]", mode.name, got)
			}
		})

		t.Run(mode.name+"_replacement_with_new_inode_remains_visible", func(t *testing.T) {
			spy := newAsyncUnlinkSpyFS()
			createMaterializedFile(t, spy.mem, inofs.RootIno, "keep.txt", []byte("k"))
			oldAttr := createMaterializedFile(t, spy.mem, inofs.RootIno, "reborn.txt", []byte("old"))

			unlinkGate := make(chan struct{})
			var unlinkOnce sync.Once
			releaseUnlink := func() { unlinkOnce.Do(func() { close(unlinkGate) }) }
			t.Cleanup(releaseUnlink)
			spy.mu.Lock()
			spy.blockUnlinkCh = unlinkGate
			spy.mu.Unlock()

			preHit := make(chan struct{}, 1)
			preGate := make(chan struct{})
			var preOnce sync.Once
			releasePre := func() { preOnce.Do(func() { close(preGate) }) }
			t.Cleanup(releasePre)

			inner := &readDirHookFS{
				asyncUnlinkSpyFS: spy,
				preReadHit:       preHit,
				preReadGate:      preGate,
			}

			wb, err := New(inner, Config{
				Policy:              PolicyWriteBack,
				Exclusive:           true,
				FlushInterval:       time.Hour,
				FlushDebounce:       time.Hour,
				CacheDir:            t.TempDir(),
				WriteCacheFreeRatio: -1,
				StreamingChunkBytes: -1,
			})
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			if err := wb.Start(ctx); err != nil {
				t.Fatalf("Start: %v", err)
			}
			t.Cleanup(func() {
				releaseUnlink()
				releasePre()
				_ = wb.Stop(context.Background())
			})

			// 1. Queue blocked async unlink of reborn.txt (oldAttr.Ino).
			if err := wb.Unlink(ctx, inofs.RootIno, "reborn.txt"); err != nil {
				t.Fatalf("Unlink: %v", err)
			}

			// 2. Start listing so snapshot records reborn.txt -> oldAttr.Ino, then pause BEFORE inner reads.
			type listRes struct {
				entries []inofs.DirEntry
				err     error
			}
			resCh := make(chan listRes, 1)
			go func() {
				e, lerr := mode.list(ctx, wb)
				resCh <- listRes{entries: e, err: lerr}
			}()

			select {
			case <-preHit:
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for pre-read hook")
			}

			// 3. Complete unlink and create a brand-new replacement reborn.txt with a new inode.
			releaseUnlink()
			if err := wb.Drain(ctx); err != nil {
				t.Fatalf("Drain: %v", err)
			}
			newAttr := createMaterializedFile(t, spy.mem, inofs.RootIno, "reborn.txt", []byte("new"))
			if newAttr.Ino == oldAttr.Ino {
				t.Fatalf("expected replacement to get a new inode, got same %d", newAttr.Ino)
			}

			// 4. Let inner read proceed -> new reborn.txt (newAttr.Ino != oldAttr.Ino) MUST be visible!
			releasePre()
			res := <-resCh
			if res.err != nil {
				t.Fatalf("%s: %v", mode.name, res.err)
			}
			got := entryNames(res.entries)
			if len(got) != 2 || got[0] != "keep.txt" || got[1] != "reborn.txt" {
				t.Fatalf("%s hid same-name replacement: got %v, want [keep.txt reborn.txt]", mode.name, got)
			}
		})
	}
}

// evictionReinternReadDirFS wraps asyncUnlinkSpyFS to simulate remote node-table
// eviction re-interning a deleted server node under a different local inode
// number (same stable NodeID) during an in-flight ReadDir / ReadDirPage.
type evictionReinternReadDirFS struct {
	*asyncUnlinkSpyFS

	mu            sync.Mutex
	staleName     string
	reinternedIno uint64
	reinternedNID string
	hideResolved  bool // when true, ResolveNodeID(reinternedIno) returns ("", false)
	postReadHit   chan struct{}
	postReadGate  chan struct{}
	postOnce      sync.Once
	rewroteFirst  bool
}

func (f *evictionReinternReadDirFS) ResolveNodeID(ino uint64) (string, bool) {
	f.mu.Lock()
	reIno := f.reinternedIno
	reNID := f.reinternedNID
	hide := f.hideResolved
	f.mu.Unlock()
	if reIno != 0 && ino == reIno {
		if hide {
			return "", false
		}
		return reNID, true
	}
	return f.mem.ResolveNodeID(ino)
}

func (f *evictionReinternReadDirFS) InternNodeID(ctx context.Context, nodeID string) (uint64, error) {
	return f.mem.InternNodeID(ctx, nodeID)
}

func (f *evictionReinternReadDirFS) rewriteStaleEntries(entries []inofs.DirEntry) []inofs.DirEntry {
	f.mu.Lock()
	shouldRewrite := !f.rewroteFirst && f.staleName != "" && f.reinternedIno != 0
	if shouldRewrite {
		f.rewroteFirst = true
	}
	staleName := f.staleName
	reIno := f.reinternedIno
	f.mu.Unlock()
	if !shouldRewrite {
		return entries
	}
	out := make([]inofs.DirEntry, len(entries))
	copy(out, entries)
	for i := range out {
		if out[i].Name == staleName {
			out[i].Ino = reIno
			if out[i].Attr != nil {
				a := *out[i].Attr
				a.Ino = reIno
				out[i].Attr = &a
			}
		}
	}
	return out
}

func (f *evictionReinternReadDirFS) holdOnce(ctx context.Context) error {
	var hit chan struct{}
	var gate chan struct{}
	f.postOnce.Do(func() {
		hit = f.postReadHit
		gate = f.postReadGate
	})
	if hit != nil {
		select {
		case hit <- struct{}{}:
		default:
		}
	}
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func (f *evictionReinternReadDirFS) ReadDir(ctx context.Context, ino uint64) ([]inofs.DirEntry, error) {
	entries, err := f.asyncUnlinkSpyFS.ReadDir(ctx, ino)
	if err != nil {
		return nil, err
	}
	entries = f.rewriteStaleEntries(entries)
	if err := f.holdOnce(ctx); err != nil {
		return nil, err
	}
	return entries, nil
}

func (f *evictionReinternReadDirFS) ReadDirPage(ctx context.Context, ino uint64, cursor string, limit int) (inofs.DirPage, error) {
	page, err := f.asyncUnlinkSpyFS.ReadDirPage(ctx, ino, cursor, limit)
	if err != nil {
		return inofs.DirPage{}, err
	}
	page.Entries = f.rewriteStaleEntries(page.Entries)
	if err := f.holdOnce(ctx); err != nil {
		return inofs.DirPage{}, err
	}
	return page, nil
}

func TestReadDirSnapshotFiltersEvictedReinternedNodeID(t *testing.T) {
	ctx := context.Background()
	entryNames := func(entries []inofs.DirEntry) []string {
		out := make([]string, len(entries))
		for i, e := range entries {
			out[i] = e.Name
		}
		sort.Strings(out)
		return out
	}

	type listMode struct {
		name string
		list func(ctx context.Context, wb *FS) ([]inofs.DirEntry, error)
	}
	modes := []listMode{
		{
			name: "ReadDir",
			list: func(ctx context.Context, wb *FS) ([]inofs.DirEntry, error) {
				return wb.ReadDir(ctx, inofs.RootIno)
			},
		},
		{
			name: "ReadDirPage",
			list: func(ctx context.Context, wb *FS) ([]inofs.DirEntry, error) {
				// Use an opaque non-empty inner cursor path ("idx:0") so we exercise
				// ds.ReadDirPage directly with snapUnlinks active.
				page, err := wb.ReadDirPage(ctx, inofs.RootIno, "idx:0", 64)
				if err != nil {
					return nil, err
				}
				return page.Entries, nil
			},
		},
	}

	for _, mode := range modes {
		t.Run(mode.name+"_evicted_same_node_id_filtered", func(t *testing.T) {
			spy := newAsyncUnlinkSpyFS()
			createMaterializedFile(t, spy.mem, inofs.RootIno, "a", []byte("a"))
			bAttr := createMaterializedFile(t, spy.mem, inofs.RootIno, "b", []byte("b"))
			bNID, ok := spy.mem.ResolveNodeID(bAttr.Ino)
			if !ok {
				t.Fatal("ResolveNodeID(b) failed")
			}

			unlinkGate := make(chan struct{})
			var unlinkOnce sync.Once
			releaseUnlink := func() { unlinkOnce.Do(func() { close(unlinkGate) }) }
			t.Cleanup(releaseUnlink)
			spy.mu.Lock()
			spy.blockUnlinkCh = unlinkGate
			spy.mu.Unlock()

			postHit := make(chan struct{}, 1)
			postGate := make(chan struct{})
			var postOnce sync.Once
			releasePost := func() { postOnce.Do(func() { close(postGate) }) }
			t.Cleanup(releasePost)

			inner := &evictionReinternReadDirFS{
				asyncUnlinkSpyFS: spy,
				staleName:        "b",
				reinternedIno:    bAttr.Ino + 100, // different local ino, SAME server NodeID
				reinternedNID:    bNID,
				postReadHit:      postHit,
				postReadGate:     postGate,
			}

			wb, err := New(inner, Config{
				Policy:              PolicyWriteBack,
				Exclusive:           true,
				FlushInterval:       time.Hour,
				FlushDebounce:       time.Hour,
				CacheDir:            t.TempDir(),
				WriteCacheFreeRatio: -1,
				StreamingChunkBytes: -1,
			})
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			if err := wb.Start(ctx); err != nil {
				t.Fatalf("Start: %v", err)
			}
			t.Cleanup(func() {
				releaseUnlink()
				releasePost()
				_ = wb.Stop(context.Background())
			})

			if err := wb.Unlink(ctx, inofs.RootIno, "b"); err != nil {
				t.Fatalf("Unlink(b): %v", err)
			}

			type listRes struct {
				entries []inofs.DirEntry
				err     error
			}
			resCh := make(chan listRes, 1)
			go func() {
				e, lerr := mode.list(ctx, wb)
				resCh <- listRes{entries: e, err: lerr}
			}()

			select {
			case <-postHit:
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for captured inner listing")
			}

			// Complete background unlink and drain before releasing the captured listing
			// that holds b under re-interned local inode bAttr.Ino+100 with same NodeID.
			releaseUnlink()
			if err := wb.Drain(ctx); err != nil {
				t.Fatalf("Drain: %v", err)
			}

			releasePost()
			res := <-resCh
			if res.err != nil {
				t.Fatalf("%s: %v", mode.name, res.err)
			}
			got := entryNames(res.entries)
			if len(got) != 1 || got[0] != "a" {
				t.Fatalf("%s leaked evicted/re-interned deleted entry b: got %v, want [a]", mode.name, got)
			}
		})

		t.Run(mode.name+"_unresolvable_identity_retries_cleanly", func(t *testing.T) {
			spy := newAsyncUnlinkSpyFS()
			createMaterializedFile(t, spy.mem, inofs.RootIno, "a", []byte("a"))
			bAttr := createMaterializedFile(t, spy.mem, inofs.RootIno, "b", []byte("b"))
			bNID, _ := spy.mem.ResolveNodeID(bAttr.Ino)

			unlinkGate := make(chan struct{})
			var unlinkOnce sync.Once
			releaseUnlink := func() { unlinkOnce.Do(func() { close(unlinkGate) }) }
			t.Cleanup(releaseUnlink)
			spy.mu.Lock()
			spy.blockUnlinkCh = unlinkGate
			spy.mu.Unlock()

			postHit := make(chan struct{}, 1)
			postGate := make(chan struct{})
			var postOnce sync.Once
			releasePost := func() { postOnce.Do(func() { close(postGate) }) }
			t.Cleanup(releasePost)

			inner := &evictionReinternReadDirFS{
				asyncUnlinkSpyFS: spy,
				staleName:        "b",
				reinternedIno:    bAttr.Ino + 100,
				reinternedNID:    bNID,
				hideResolved:     true, // ResolveNodeID fails -> must retry instead of leaking b
				postReadHit:      postHit,
				postReadGate:     postGate,
			}

			wb, err := New(inner, Config{
				Policy:              PolicyWriteBack,
				Exclusive:           true,
				FlushInterval:       time.Hour,
				FlushDebounce:       time.Hour,
				CacheDir:            t.TempDir(),
				WriteCacheFreeRatio: -1,
				StreamingChunkBytes: -1,
			})
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			if err := wb.Start(ctx); err != nil {
				t.Fatalf("Start: %v", err)
			}
			t.Cleanup(func() {
				releaseUnlink()
				releasePost()
				_ = wb.Stop(context.Background())
			})

			if err := wb.Unlink(ctx, inofs.RootIno, "b"); err != nil {
				t.Fatalf("Unlink(b): %v", err)
			}

			type listRes struct {
				entries []inofs.DirEntry
				err     error
			}
			resCh := make(chan listRes, 1)
			go func() {
				e, lerr := mode.list(ctx, wb)
				resCh <- listRes{entries: e, err: lerr}
			}()

			select {
			case <-postHit:
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for captured inner listing")
			}

			releaseUnlink()
			if err := wb.Drain(ctx); err != nil {
				t.Fatalf("Drain: %v", err)
			}

			releasePost()
			res := <-resCh
			if res.err != nil {
				t.Fatalf("%s retry after unresolvable identity: %v", mode.name, res.err)
			}
			got := entryNames(res.entries)
			if len(got) != 1 || got[0] != "a" {
				t.Fatalf("%s leaked b on unresolvable identity: got %v, want [a]", mode.name, got)
			}
		})
	}
}
