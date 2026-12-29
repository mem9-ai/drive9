package writeback

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
	"github.com/mem9-ai/drive9/pkg/inofs"
)

type asyncUnlinkSpyFS struct {
	inofs.BaseFS
	mem *inofs.MemFS

	totalUnlinks          atomic.Int64
	inFlightUnlinks       atomic.Int64
	maxConcurrentUnlinks  atomic.Int64
	totalGetAttrs         atomic.Int64
	totalSetAttrs         atomic.Int64
	totalLookups          atomic.Int64
	totalReadDirPages     atomic.Int64
	totalWriteSegments    atomic.Int64
	unlinkDelay           atomic.Int64 // nanoseconds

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
}
