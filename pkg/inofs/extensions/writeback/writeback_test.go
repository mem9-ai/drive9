package writeback

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
	"github.com/mem9-ai/drive9/pkg/inofs"
)

type spyFS struct {
	inofs.BaseFS
	mem *inofs.MemFS

	writeAts       atomic.Int64
	writeSegs      atomic.Int64
	creates        atomic.Int64
	unlinks        atomic.Int64
	batchCreates   atomic.Int64
	batchItemCount atomic.Int64
	fsyncs         atomic.Int64

	mu       sync.Mutex
	failNext error
	blockCh  chan struct{}
}

func newSpyFS() *spyFS {
	mem := inofs.NewMemFS()
	return &spyFS{BaseFS: inofs.BaseFS{Inner: mem}, mem: mem}
}

func (s *spyFS) maybeBlock(ctx context.Context) error {
	s.mu.Lock()
	ch := s.blockCh
	fail := s.failNext
	s.mu.Unlock()
	if ch != nil {
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return fail
}

func (s *spyFS) Create(ctx context.Context, parent uint64, name string, mode uint32, flags uint32) (inofs.Attr, inofs.File, error) {
	s.creates.Add(1)
	return s.mem.Create(ctx, parent, name, mode, flags)
}

func (s *spyFS) Unlink(ctx context.Context, parent uint64, name string) error {
	s.unlinks.Add(1)
	return s.mem.Unlink(ctx, parent, name)
}

func (s *spyFS) WriteAt(ctx context.Context, ino uint64, off int64, data []byte) (int, error) {
	if err := s.maybeBlock(ctx); err != nil {
		return 0, err
	}
	s.writeAts.Add(1)
	return s.mem.WriteAt(ctx, ino, off, data)
}

func (s *spyFS) WriteSegments(ctx context.Context, ino uint64, segments []inofs.WriteSegment, expectedSize *int64) (inofs.Attr, error) {
	if err := s.maybeBlock(ctx); err != nil {
		return inofs.Attr{}, err
	}
	s.writeSegs.Add(1)
	return s.mem.WriteSegments(ctx, ino, segments, expectedSize)
}

func (s *spyFS) BatchCreate(ctx context.Context, items []inofs.BatchCreateItem) ([]inofs.BatchCreateResult, error) {
	if err := s.maybeBlock(ctx); err != nil {
		return nil, err
	}
	s.batchCreates.Add(1)
	s.batchItemCount.Add(int64(len(items)))
	return s.mem.BatchCreate(ctx, items)
}

func (s *spyFS) Fsync(ctx context.Context, ino uint64, dataSync bool) error {
	if err := s.maybeBlock(ctx); err != nil {
		return err
	}
	s.fsyncs.Add(1)
	return s.mem.Fsync(ctx, ino, dataSync)
}

func (s *spyFS) SetAttr(ctx context.Context, ino uint64, req inofs.SetAttrRequest) (inofs.Attr, error) {
	if err := s.maybeBlock(ctx); err != nil {
		return inofs.Attr{}, err
	}
	return s.mem.SetAttr(ctx, ino, req)
}

func resolveBackendIno(wb *FS, ino uint64) uint64 {
	wb.mu.Lock()
	defer wb.mu.Unlock()
	return wb.resolveInoLocked(ino)
}

func TestDirtyIntervalsCoalesceAndRestore(t *testing.T) {
	var d dirtyIntervals
	if delta := d.insert(0, []byte("aaaa")); delta != 4 {
		t.Fatalf("delta = %d, want 4", delta)
	}
	if delta := d.insert(4, []byte("bbbb")); delta != 4 {
		t.Fatalf("delta = %d, want 4", delta)
	}
	if delta := d.insert(2, []byte("XX")); delta != 0 {
		t.Fatalf("in-place delta = %d, want 0", delta)
	}
	if !d.coversRange(0, 8) {
		t.Fatalf("expected [0..8) covered")
	}
	buf := make([]byte, 8)
	d.overlayInto(0, buf)
	if string(buf) != "aaXXbbbb" {
		t.Fatalf("overlay = %q, want aaXXbbbb", buf)
	}

	// Truncate and punch hole.
	if freed := d.truncate(6); freed != 2 {
		t.Fatalf("truncate freed = %d, want 2", freed)
	}
	if freed := d.punchRange(1, 3); freed != 2 {
		t.Fatalf("punch freed = %d, want 2", freed)
	}
	if d.dirtyBytes() != 4 {
		t.Fatalf("dirtyBytes = %d, want 4", d.dirtyBytes())
	}

	// restoreUnder keeps newer foreground writes over rolled-back older writes.
	var older dirtyIntervals
	older.insert(0, []byte("012345"))
	var newer dirtyIntervals
	newer.insert(2, []byte("ZZ"))
	newer.restoreUnder(&older)
	out := make([]byte, 6)
	newer.overlayInto(0, out)
	if string(out) != "01ZZ45" {
		t.Fatalf("restore-under = %q, want 01ZZ45", out)
	}
}

func TestWritebackPolicyWriteSync(t *testing.T) {
	ctx := context.Background()
	spy := newSpyFS()
	wb, err := New(spy, Config{Policy: PolicyWriteSync})
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	t.Cleanup(func() { _ = wb.Stop(ctx) })

	attr, f, err := wb.Create(ctx, inofs.RootIno, "sync.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := f.WriteAt(ctx, 0, []byte("one")); err != nil {
		t.Fatalf("write 1: %v", err)
	}
	if _, err := f.WriteAt(ctx, 3, []byte("two")); err != nil {
		t.Fatalf("write 2: %v", err)
	}
	if spy.writeAts.Load() != 2 {
		t.Fatalf("write-sync should flush every write immediately: writeAts=%d", spy.writeAts.Load())
	}
	raw, _ := spy.mem.BatchRead(ctx, []uint64{attr.Ino})
	if string(raw[attr.Ino]) != "onetwo" {
		t.Fatalf("backend content = %q, want onetwo", raw[attr.Ino])
	}
	_ = f.Release(ctx)
}

func TestWritebackPolicyCloseSyncCoalescesWrites(t *testing.T) {
	ctx := context.Background()
	spy := newSpyFS()
	budget := membudget.New(1024*1024, membudget.ModeEnforce, nil)
	wb, err := New(spy, Config{Policy: PolicyCloseSync, Budget: budget})
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	t.Cleanup(func() { _ = wb.Stop(ctx) })

	attr, f, err := wb.Create(ctx, inofs.RootIno, "coalesce.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	for i := range 10 {
		if _, err := f.WriteAt(ctx, int64(i*4), []byte("ABCD")); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}
	// Nothing written to remote yet; reads still see full buffered payload.
	if spy.writeSegs.Load() != 0 || spy.writeAts.Load() != 0 {
		t.Fatalf("close-sync flushed prematurely: segs=%d ats=%d", spy.writeSegs.Load(), spy.writeAts.Load())
	}
	if budget.UsedBy(membudget.ClassWriteBuffer) != 40 {
		t.Fatalf("budget charged = %d, want 40", budget.UsedBy(membudget.ClassWriteBuffer))
	}
	got := make([]byte, 40)
	n, err := f.ReadAt(ctx, 0, got)
	if err != nil || n != 40 || !bytes.Equal(got, bytes.Repeat([]byte("ABCD"), 10)) {
		t.Fatalf("buffered read mismatch: n=%d err=%v", n, err)
	}

	// Flush (close(2)) commits all 10 writes in ONE WriteSegments RPC and releases budget!
	if err := f.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if spy.writeSegs.Load() != 1 {
		t.Fatalf("expected 1 coalesced WriteSegments RPC, got %d", spy.writeSegs.Load())
	}
	if budget.UsedBy(membudget.ClassWriteBuffer) != 0 {
		t.Fatalf("budget after flush = %d, want 0", budget.UsedBy(membudget.ClassWriteBuffer))
	}
	raw, _ := spy.mem.BatchRead(ctx, []uint64{attr.Ino})
	if !bytes.Equal(raw[attr.Ino], bytes.Repeat([]byte("ABCD"), 10)) {
		t.Fatalf("backend payload mismatch after flush")
	}
	_ = f.Release(ctx)
}

func TestWritebackStopUnregistersOnlyOwnReclaimer(t *testing.T) {
	ctx := context.Background()
	budget := membudget.New(500, membudget.ModeEnforce, nil)
	wb, err := New(newSpyFS(), Config{
		Policy:              PolicyWriteBack,
		WriteCacheDir:       t.TempDir(),
		StreamingChunkBytes: -1,
		Budget:              budget,
	})
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	if err := wb.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	other := budget.RegisterReclaimer(membudget.ClassWriteCache, func(target int64) int64 {
		freed := min(target, int64(400))
		budget.Release(membudget.ClassWriteCache, freed)
		return freed
	})
	t.Cleanup(func() { budget.UnregisterReclaimer(other) })
	if err := budget.Charge(membudget.ClassWriteCache, 400); err != nil {
		t.Fatal(err)
	}

	if err := wb.Stop(ctx); err != nil {
		t.Fatalf("stop: %v", err)
	}
	if err := budget.Acquire(membudget.ClassWriteBuffer, 500); err != nil {
		t.Fatalf("writeback Stop removed another reclaimer: %v", err)
	}
}

func TestWritebackStrictAndInteractivePolicies(t *testing.T) {
	ctx := context.Background()

	// Strict mode: Fsync blocks until remote flush completes.
	strictSpy := newSpyFS()
	strictWB, err := New(strictSpy, Config{
		Policy:        PolicyWriteBack,
		SyncMode:      SyncStrict,
		FlushInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("new strict: %v", err)
	}
	if err := strictWB.Start(ctx); err != nil {
		t.Fatalf("start strict: %v", err)
	}
	t.Cleanup(func() { _ = strictWB.Stop(ctx) })

	attr, f, err := strictWB.Create(ctx, inofs.RootIno, "strict.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create strict: %v", err)
	}
	_, _ = f.WriteAt(ctx, 0, []byte("durable"))
	if err := f.Flush(ctx); err != nil {
		t.Fatalf("flush strict: %v", err)
	}
	// Fsync must flush remotely right away.
	if err := f.Fsync(ctx, true); err != nil {
		t.Fatalf("fsync strict: %v", err)
	}
	realStrictIno := resolveBackendIno(strictWB, attr.Ino)
	raw, _ := strictSpy.mem.BatchRead(ctx, []uint64{realStrictIno})
	if string(raw[realStrictIno]) != "durable" {
		t.Fatalf("strict fsync did not commit remotely: %q", raw[realStrictIno])
	}
	_ = f.Release(ctx)

	// Interactive mode: Fsync stages locally to CacheDir even while remote is blocked!
	interSpy := newSpyFS()
	block := make(chan struct{})
	interSpy.mu.Lock()
	interSpy.blockCh = block
	interSpy.mu.Unlock()

	cacheDir := t.TempDir()
	interWB, err := New(interSpy, Config{
		Policy:        PolicyWriteBack,
		SyncMode:      SyncInteractive,
		CacheDir:      cacheDir,
		FlushInterval: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("new interactive: %v", err)
	}
	if err := interWB.Start(ctx); err != nil {
		t.Fatalf("start interactive: %v", err)
	}

	iattr, ifile, err := interWB.Create(ctx, inofs.RootIno, "interactive.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create interactive: %v", err)
	}
	_, _ = ifile.WriteAt(ctx, 0, []byte("staged-payload"))

	// Fsync returns immediately without blocking on remote, leaving local stage file on disk.
	fsyncDone := make(chan error, 1)
	go func() {
		fsyncDone <- ifile.Fsync(ctx, true)
	}()
	select {
	case err := <-fsyncDone:
		if err != nil {
			t.Fatalf("interactive fsync: %v", err)
		}
	case <-time.After(1 * time.Second):
		t.Fatalf("interactive fsync blocked on remote backend")
	}
	if !interWB.HasLocalStage(iattr.Ino) {
		t.Fatalf("expected durable local staging file after interactive fsync")
	}

	// Unblock remote, Drain commits remotely and cleans up staging file.
	close(block)
	if err := interWB.Drain(ctx); err != nil {
		t.Fatalf("drain interactive: %v", err)
	}
	if interWB.HasLocalStage(iattr.Ino) {
		t.Fatalf("expected staging file cleaned up after remote flush")
	}
	realInterIno := resolveBackendIno(interWB, iattr.Ino)
	raw2, _ := interSpy.mem.BatchRead(ctx, []uint64{realInterIno})
	if string(raw2[realInterIno]) != "staged-payload" {
		t.Fatalf("remote payload after drain = %q, want staged-payload", raw2[realInterIno])
	}
	_ = ifile.Release(ctx)
	_ = interWB.Stop(ctx)
}

func TestWritebackExclusiveAsyncBatchingAndNameTooLong(t *testing.T) {
	ctx := context.Background()
	spy := newSpyFS()
	wb, err := New(spy, Config{
		Policy:          PolicyWriteBack,
		Exclusive:       true,
		MaxBatchCreates: 64,
		FlushInterval:   time.Hour,
	})
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	t.Cleanup(func() { _ = wb.Stop(ctx) })

	// NameTooLong must fail BEFORE allocating local state.
	if _, _, err := wb.Create(ctx, inofs.RootIno, strings.Repeat("x", inofs.MaxNameLen+1), 0o644, uint32(os.O_RDWR|os.O_CREATE)); !errors.Is(err, inofs.ErrNameTooLong) {
		t.Fatalf("long name: got %v, want ErrNameTooLong", err)
	}
	if stats := wb.QueueStats(); stats.PendingOps != 0 {
		t.Fatalf("long name leaked pending state: %+v", stats)
	}

	// Create 100 files locally with 0 backend RPCs.
	const total = 100
	tempInos := make([]uint64, total)
	for i := range total {
		name := fmt.Sprintf("f-%03d.txt", i)
		attr, f, err := wb.Create(ctx, inofs.RootIno, name, 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if err != nil {
			t.Fatalf("create %s: %v", name, err)
		}
		if !IsTempIno(attr.Ino) {
			t.Fatalf("expected temp inode, got %d", attr.Ino)
		}
		tempInos[i] = attr.Ino
		if _, err := f.WriteAt(ctx, 0, []byte(fmt.Sprintf("body-%03d", i))); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
		_ = f.Release(ctx)
	}
	if spy.batchCreates.Load() != 0 {
		t.Fatalf("expected 0 batch creates before drain, got %d", spy.batchCreates.Load())
	}

	// Unflushed files are immediately visible via Lookup, ReadDir, GetAttr, and ReadAt.
	looked, err := wb.Lookup(ctx, inofs.RootIno, "f-042.txt")
	if err != nil || looked.Ino != tempInos[42] || looked.Size != 8 {
		t.Fatalf("lookup pending temp: attr=%+v err=%v", looked, err)
	}
	entries, err := wb.ReadDir(ctx, inofs.RootIno)
	if err != nil || len(entries) != total {
		t.Fatalf("readdir pending: len=%d err=%v", len(entries), err)
	}
	// Apply metadata overlay on temp node before drain.
	newMode := uint32(0o600)
	if _, err := wb.SetAttr(ctx, tempInos[42], inofs.SetAttrRequest{Mode: &newMode}); err != nil {
		t.Fatalf("setattr temp: %v", err)
	}

	// Drain flushes 100 files in 2 BatchCreate RPCs (64 + 36) with inline data!
	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("drain: %v", err)
	}
	if spy.batchCreates.Load() != 2 || spy.batchItemCount.Load() != total {
		t.Fatalf("expected 2 BatchCreate RPCs for 100 items, got batches=%d items=%d",
			spy.batchCreates.Load(), spy.batchItemCount.Load())
	}

	// Post-drain: original tempIno still works seamlessly AND Lookup returns stable visible inode!
	postLook, err := wb.Lookup(ctx, inofs.RootIno, "f-042.txt")
	if err != nil || postLook.Ino != tempInos[42] || postLook.Mode != 0o600 {
		t.Fatalf("post-drain lookup: attr=%+v err=%v", postLook, err)
	}
	buf := make([]byte, 32)
	n, err := wb.ReadAt(ctx, tempInos[42], 0, buf)
	if err != nil || string(buf[:n]) != "body-042" {
		t.Fatalf("post-drain read via tempIno: %q err=%v", buf[:n], err)
	}

	// Further writes via tempIno route transparently to realIno.
	if _, err := wb.WriteAt(ctx, tempInos[42], 0, []byte("updated!")); err != nil {
		t.Fatalf("post-drain write via tempIno: %v", err)
	}
	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("second drain: %v", err)
	}
	n, err = wb.ReadAt(ctx, tempInos[42], 0, buf)
	if err != nil || string(buf[:n]) != "updated!" {
		t.Fatalf("post-update read: %q err=%v", buf[:n], err)
	}

	// Drain propagates backend errors instead of silently losing writes!
	spy.mu.Lock()
	spy.failNext = inofs.ErrNoSpace
	spy.mu.Unlock()
	_, _ = wb.WriteAt(ctx, tempInos[0], 0, []byte("must-not-lose"))
	if err := wb.Drain(ctx); !errors.Is(err, inofs.ErrNoSpace) {
		t.Fatalf("drain with failing backend: got %v, want ErrNoSpace", err)
	}
	// Clear error and verify rolled-back data still flushes cleanly on next Drain!
	spy.mu.Lock()
	spy.failNext = nil
	spy.mu.Unlock()
	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("retry drain: %v", err)
	}
	n, err = wb.ReadAt(ctx, tempInos[0], 0, buf)
	if err != nil || string(buf[:n]) != "must-not-lose" {
		t.Fatalf("recovered payload = %q, want must-not-lose (err=%v)", buf[:n], err)
	}
}

func TestWritebackFallocateZeroRangeAndErrNotSup(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	wb, err := New(mem, Config{
		Policy:    PolicyWriteBack,
		SyncMode:  SyncStrict,
		Exclusive: true,
	})
	if err != nil {
		t.Fatalf("new writeback: %v", err)
	}
	if err := wb.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() { _ = wb.Stop(ctx) })

	// 1. Unmaterialized temp node: zero tail + grow, then drain and verify remote contents.
	attr, f, err := wb.Create(ctx, inofs.RootIno, "zr.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := f.WriteAt(ctx, 0, []byte("0123456789")); err != nil {
		t.Fatalf("write: %v", err)
	}
	_ = f.Release(ctx)

	if err := wb.Fallocate(ctx, attr.Ino, 6, 4, inofs.FallocZeroRange|inofs.FallocKeepSize); err != nil {
		t.Fatalf("temp zero_range|keep_size: %v", err)
	}
	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("drain after temp zero_range: %v", err)
	}
	gotAttr, err := wb.GetAttr(ctx, attr.Ino)
	if err != nil || gotAttr.Size != 10 {
		t.Fatalf("size after drain = %d (err=%v), want 10", gotAttr.Size, err)
	}
	buf := make([]byte, 16)
	n, err := wb.ReadAt(ctx, attr.Ino, 0, buf)
	want := []byte{'0', '1', '2', '3', '4', '5', 0, 0, 0, 0}
	if err != nil || n != 10 || !bytes.Equal(buf[:n], want) {
		t.Fatalf("temp drained bytes = %v (err=%v), want %v", buf[:n], err, want)
	}

	// 2. Materialized inode: zero_range growing past EOF.
	if err := wb.Fallocate(ctx, attr.Ino, 2, 12, inofs.FallocZeroRange); err != nil {
		t.Fatalf("materialized zero_range grow: %v", err)
	}
	gotAttr, err = wb.GetAttr(ctx, attr.Ino)
	if err != nil || gotAttr.Size != 14 {
		t.Fatalf("materialized size = %d (err=%v), want 14", gotAttr.Size, err)
	}
	n, err = wb.ReadAt(ctx, attr.Ino, 0, buf)
	want2 := append([]byte{'0', '1'}, make([]byte, 12)...)
	if err != nil || n != 14 || !bytes.Equal(buf[:n], want2) {
		t.Fatalf("materialized bytes = %v (err=%v), want %v", buf[:n], err, want2)
	}

	// 3. Unsupported fallocate mode returns ErrNotSup (never ErrNoSys).
	if err := wb.Fallocate(ctx, attr.Ino, 0, 4, 0x08); !errors.Is(err, inofs.ErrNotSup) || errors.Is(err, inofs.ErrNoSys) {
		t.Fatalf("unsupported fallocate = %v, want ErrNotSup", err)
	}
}

func TestWritebackNonExclusiveDeferredCreatePolicy(t *testing.T) {
	ctx := context.Background()
	spy := newSpyFS()
	wb, err := New(spy, Config{
		Policy:          PolicyWriteBack,
		Exclusive:       false,
		MaxBatchCreates: 64,
		FlushInterval:   time.Hour,
	})
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	t.Cleanup(func() { _ = wb.Stop(ctx) })

	// (a) Non-O_EXCL Create defers locally with 0 immediate RPCs and batches via BatchCreate.
	a1, f1, err := wb.Create(ctx, inofs.RootIno, "def1.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create def1: %v", err)
	}
	if !IsTempIno(a1.Ino) {
		t.Fatalf("non-O_EXCL create in PolicyWriteBack should allocate temp ino, got %d", a1.Ino)
	}
	if _, err := f1.WriteAt(ctx, 0, []byte("hello-1")); err != nil {
		t.Fatalf("write def1: %v", err)
	}
	_ = f1.Release(ctx)

	a2, f2, err := wb.Create(ctx, inofs.RootIno, "def2.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create def2: %v", err)
	}
	if !IsTempIno(a2.Ino) {
		t.Fatalf("expected temp ino for def2, got %d", a2.Ino)
	}
	if _, err := f2.WriteAt(ctx, 0, []byte("old-body")); err != nil {
		t.Fatalf("write def2: %v", err)
	}
	_ = f2.Release(ctx)

	// Re-creating pending non-O_EXCL temp file with O_TRUNC opens & truncates it locally (no ErrExist).
	a2Again, f2Again, err := wb.Create(ctx, inofs.RootIno, "def2.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_TRUNC))
	if err != nil {
		t.Fatalf("recreate pending def2 with O_TRUNC: %v", err)
	}
	if a2Again.Ino != a2.Ino || a2Again.Size != 0 {
		t.Fatalf("recreated def2 attr = %+v, want ino=%d size=0", a2Again, a2.Ino)
	}
	if _, err := f2Again.WriteAt(ctx, 0, []byte("new-2")); err != nil {
		t.Fatalf("rewrite def2: %v", err)
	}
	_ = f2Again.Release(ctx)

	if spy.creates.Load() != 0 || spy.batchCreates.Load() != 0 {
		t.Fatalf("expected 0 remote create RPCs for deferred creates, got creates=%d batches=%d",
			spy.creates.Load(), spy.batchCreates.Load())
	}

	// (d) Unlink of a deferred non-O_EXCL temp file cancels it locally with 0 remote RPCs.
	_, fTmp, err := wb.Create(ctx, inofs.RootIno, "ephemeral.tmp", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create ephemeral: %v", err)
	}
	_, _ = fTmp.WriteAt(ctx, 0, []byte("scratch"))
	_ = fTmp.Release(ctx)
	if err := wb.Unlink(ctx, inofs.RootIno, "ephemeral.tmp"); err != nil {
		t.Fatalf("unlink deferred temp: %v", err)
	}
	if spy.creates.Load() != 0 || spy.unlinks.Load() != 0 || spy.batchCreates.Load() != 0 {
		t.Fatalf("expected 0 remote RPCs after create+unlink of deferred temp, got creates=%d unlinks=%d batches=%d",
			spy.creates.Load(), spy.unlinks.Load(), spy.batchCreates.Load())
	}

	// (b) O_CREAT|O_EXCL stays synchronous for multi-mount lockfile arbitration,
	// and fails with ErrExist if a pending non-O_EXCL temp file with the same name exists.
	if _, _, err := wb.Create(ctx, inofs.RootIno, "def1.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL)); !errors.Is(err, inofs.ErrExist) {
		t.Fatalf("O_EXCL on pending deferred file = %v, want ErrExist", err)
	}
	lockAttr, lockFile, err := wb.Create(ctx, inofs.RootIno, "repo.lock", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("O_EXCL create repo.lock: %v", err)
	}
	if IsTempIno(lockAttr.Ino) {
		t.Fatalf("O_EXCL create without Exclusive must be synchronous, got temp ino %d", lockAttr.Ino)
	}
	if spy.creates.Load() != 1 {
		t.Fatalf("O_EXCL create expected 1 immediate Create RPC, got %d", spy.creates.Load())
	}
	_ = lockFile.Release(ctx)

	// (c) O_SYNC keeps create synchronous even without O_EXCL.
	syncAttr, syncFile, err := wb.Create(ctx, inofs.RootIno, "sync.dat", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_SYNC))
	if err != nil {
		t.Fatalf("O_SYNC create: %v", err)
	}
	if IsTempIno(syncAttr.Ino) {
		t.Fatalf("O_SYNC create must be synchronous, got temp ino %d", syncAttr.Ino)
	}
	if spy.creates.Load() != 2 {
		t.Fatalf("O_SYNC create expected 2 total Create RPCs, got %d", spy.creates.Load())
	}
	_ = syncFile.Release(ctx)

	// Drain batches def1.txt + def2.txt in 1 BatchCreate RPC.
	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("drain: %v", err)
	}
	if spy.batchCreates.Load() != 1 || spy.batchItemCount.Load() != 2 {
		t.Fatalf("expected 1 BatchCreate with 2 items, got batches=%d items=%d",
			spy.batchCreates.Load(), spy.batchItemCount.Load())
	}
	buf := make([]byte, 32)
	n, err := wb.ReadAt(ctx, a1.Ino, 0, buf)
	if err != nil || string(buf[:n]) != "hello-1" {
		t.Fatalf("def1 after drain = %q err=%v", buf[:n], err)
	}
	n, err = wb.ReadAt(ctx, a2.Ino, 0, buf)
	if err != nil || string(buf[:n]) != "new-2" {
		t.Fatalf("def2 after drain = %q err=%v", buf[:n], err)
	}
}

func TestWritebackRmdirDoesNotFlushUnrelatedTempCreates(t *testing.T) {
	ctx := context.Background()
	spy := newSpyFS()
	block := make(chan struct{})
	spy.blockCh = block

	wb, err := New(spy, Config{
		Policy:        PolicyWriteBack,
		SyncMode:      SyncStrict,
		FlushInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	if err := wb.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer func() {
		close(block)
		_ = wb.Stop(ctx)
	}()

	busyDir, err := wb.Mkdir(ctx, inofs.RootIno, "busy-dir", 0o755)
	if err != nil {
		t.Fatalf("mkdir busy-dir: %v", err)
	}
	if _, err := wb.Mkdir(ctx, inofs.RootIno, "empty-dir", 0o755); err != nil {
		t.Fatalf("mkdir empty-dir: %v", err)
	}

	// Create a deferred file inside busy-dir while BatchCreate is blocked.
	a, f, err := wb.Create(ctx, busyDir.Ino, "pending.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create pending.txt: %v", err)
	}
	if !IsTempIno(a.Ino) {
		t.Fatalf("expected temp ino for deferred create, got %d", a.Ino)
	}
	_ = f.Release(ctx)

	// Rmdir of busy-dir must fail immediately with ErrNotEmpty (not hang on BatchCreate).
	if err := wb.Rmdir(ctx, inofs.RootIno, "busy-dir"); !errors.Is(err, inofs.ErrNotEmpty) {
		t.Fatalf("rmdir busy-dir = %v, want ErrNotEmpty", err)
	}

	// Rmdir of unrelated empty-dir must succeed immediately without flushing busy-dir.
	if err := wb.Rmdir(ctx, inofs.RootIno, "empty-dir"); err != nil {
		t.Fatalf("rmdir empty-dir blocked/failed: %v", err)
	}
	if spy.batchCreates.Load() != 0 {
		t.Fatalf("rmdir empty-dir triggered %d BatchCreate RPCs, want 0", spy.batchCreates.Load())
	}
}

func TestWritebackNonCanonicalNameNotDeferred(t *testing.T) {
	ctx := context.Background()
	spy := newSpyFS()

	wb, err := New(spy, Config{
		Policy:        PolicyWriteBack,
		SyncMode:      SyncStrict,
		FlushInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	if err := wb.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer func() { _ = wb.Stop(ctx) }()

	// Backslash and invalid UTF-8 names must bypass deferral so remote/inner
	// rejects them synchronously rather than leaving poison tempNodes in queue.
	for _, name := range []string{`bad\name.txt`, "bad\xffutf8.txt", "bad\x01ctrl.txt"} {
		attr, f, err := wb.Create(ctx, inofs.RootIno, name, 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("create %q on MemFS: %v", name, err)
		}
		if IsTempIno(attr.Ino) {
			t.Fatalf("non-canonical name %q was deferred as temp ino %d", name, attr.Ino)
		}
		_ = f.Release(ctx)
	}
	if spy.creates.Load() != 3 {
		t.Fatalf("expected 3 synchronous Create calls for non-canonical names, got %d", spy.creates.Load())
	}
}

/* P0-1: Truncate vs Flush Race Regression Tests */

type interceptFlushFS struct {
	inofs.BaseFS
	mem *inofs.MemFS

	mu            sync.Mutex
	onSetAttr     func(ctx context.Context, ino uint64, req inofs.SetAttrRequest) (bool, inofs.Attr, error)
	onWriteSegs   func(ctx context.Context, ino uint64, segs []inofs.WriteSegment, exp *int64) (bool, inofs.Attr, error)
	setAttrCalls  []inofs.SetAttrRequest
	writeSegCalls []inofs.WriteCASOptions
	honorCASMtime bool
}

var (
	_ inofs.BatchWriter    = (*interceptFlushFS)(nil)
	_ inofs.NodeIDResolver = (*interceptFlushFS)(nil)
	_ inofs.LseekFS        = (*interceptFlushFS)(nil)
)

func newInterceptFlushFS(honorCASMtime bool) *interceptFlushFS {
	mem := inofs.NewMemFS()
	return &interceptFlushFS{
		BaseFS:        inofs.BaseFS{Inner: mem},
		mem:           mem,
		honorCASMtime: honorCASMtime,
	}
}

func (f *interceptFlushFS) ResolveNodeID(ino uint64) (string, bool) {
	return f.mem.ResolveNodeID(ino)
}

func (f *interceptFlushFS) InternNodeID(ctx context.Context, nodeID string) (uint64, error) {
	return f.mem.InternNodeID(ctx, nodeID)
}

func (f *interceptFlushFS) Lseek(ctx context.Context, ino uint64, offset int64, whence int) (int64, error) {
	return f.mem.Lseek(ctx, ino, offset, whence)
}

func (f *interceptFlushFS) SetAttr(ctx context.Context, ino uint64, req inofs.SetAttrRequest) (inofs.Attr, error) {
	f.mu.Lock()
	f.setAttrCalls = append(f.setAttrCalls, req)
	cb := f.onSetAttr
	f.mu.Unlock()
	if cb != nil {
		if handled, attr, err := cb(ctx, ino, req); handled {
			return attr, err
		}
	}
	return f.mem.SetAttr(ctx, ino, req)
}

func (f *interceptFlushFS) WriteSegments(ctx context.Context, ino uint64, segs []inofs.WriteSegment, expectedSize *int64) (inofs.Attr, error) {
	opts, _ := inofs.WriteCASFrom(ctx)
	f.mu.Lock()
	f.writeSegCalls = append(f.writeSegCalls, opts)
	cb := f.onWriteSegs
	honor := f.honorCASMtime
	f.mu.Unlock()
	if cb != nil {
		if handled, attr, err := cb(ctx, ino, segs, expectedSize); handled {
			return attr, err
		}
	}
	attr, err := f.mem.WriteSegments(ctx, ino, segs, expectedSize)
	if err != nil {
		return inofs.Attr{}, err
	}
	if honor && opts.Mtime != nil {
		mt := opts.Mtime.Truncate(time.Millisecond)
		updated, serr := f.mem.SetAttr(ctx, ino, inofs.SetAttrRequest{Mtime: &mt})
		if serr == nil {
			attr = updated
		}
	}
	return attr, nil
}

func TestTruncateVsFlushRaceAndEffectiveFloor(t *testing.T) {
	ctx := context.Background()

	t.Run("sqlite_wal_checkpoint_overlap_no_zero_hole", func(t *testing.T) {
		mock := newInterceptFlushFS(true)
		seedAttr, sf, err := mock.mem.Create(ctx, inofs.RootIno, "sqlite.db", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("seed create: %v", err)
		}
		if _, err := sf.WriteAt(ctx, 0, bytes.Repeat([]byte("S"), 64*1024)); err != nil {
			t.Fatalf("seed write: %v", err)
		}
		_ = sf.Release(ctx)

		wb, err := New(mock, Config{
			Policy:              PolicyWriteBack,
			SyncMode:            SyncInteractive,
			FlushInterval:       time.Hour,
			FlushDebounce:       time.Hour,
			StreamingChunkBytes: -1,
			CacheDir:            t.TempDir(),
			WriteCacheFreeRatio: -1,
		})
		if err != nil {
			t.Fatalf("new: %v", err)
		}
		if err := wb.Start(ctx); err != nil {
			t.Fatalf("start: %v", err)
		}
		t.Cleanup(func() { _ = wb.Stop(ctx) })

		// Step 1: Shrink 64 KiB -> 4 KiB and write pages [0..8 KiB).
		sz4k := int64(4096)
		if _, err := wb.SetAttr(ctx, seedAttr.Ino, inofs.SetAttrRequest{Size: &sz4k}); err != nil {
			t.Fatalf("shrink to 4k: %v", err)
		}
		page01 := make([]byte, 8192)
		for i := range page01 {
			page01[i] = byte('A' + (i/4096)%26)
		}
		if _, err := wb.WriteAt(ctx, seedAttr.Ino, 0, page01); err != nil {
			t.Fatalf("write 0..8k: %v", err)
		}
		if err := wb.Fsync(ctx, seedAttr.Ino, false); err != nil {
			t.Fatalf("interactive fsync: %v", err)
		}

		// Pause flush 1 inside WriteSegments so a concurrent pure-extending
		// SetAttr(Size=16384) + page write [8192..16384) lands while flush 1 is in flight.
		inWriteSeg := make(chan struct{})
		releaseWriteSeg := make(chan struct{})
		var hitOnce sync.Once
		mock.mu.Lock()
		mock.onWriteSegs = func(wctx context.Context, ino uint64, segs []inofs.WriteSegment, exp *int64) (bool, inofs.Attr, error) {
			hitOnce.Do(func() {
				close(inWriteSeg)
				<-releaseWriteSeg
			})
			return false, inofs.Attr{}, nil
		}
		mock.mu.Unlock()

		flush1Err := make(chan error, 1)
		go func() {
			flush1Err <- wb.flushInode(ctx, seedAttr.Ino)
		}()

		select {
		case <-inWriteSeg:
		case <-time.After(2 * time.Second):
			close(releaseWriteSeg)
			t.Fatal("timed out waiting for flush 1 to reach WriteSegments")
		}

		// Concurrent pure size-extending ftruncate(16384) + write [8192..16384).
		sz16k := int64(16384)
		if _, err := wb.SetAttr(ctx, seedAttr.Ino, inofs.SetAttrRequest{Size: &sz16k}); err != nil {
			close(releaseWriteSeg)
			t.Fatalf("concurrent extend to 16k: %v", err)
		}
		page23 := make([]byte, 8192)
		for i := range page23 {
			page23[i] = byte('C' + (i/4096)%26)
		}
		if _, err := wb.WriteAt(ctx, seedAttr.Ino, 8192, page23); err != nil {
			close(releaseWriteSeg)
			t.Fatalf("concurrent write 8k..16k: %v", err)
		}

		close(releaseWriteSeg)
		if err := <-flush1Err; err != nil {
			t.Fatalf("flush 1: %v", err)
		}

		// Flush 2 via Drain MUST NOT replay truncateFloor=4096 or punch a zero hole in [4096..8192)!
		if err := wb.Drain(ctx); err != nil {
			t.Fatalf("drain: %v", err)
		}

		want := append(append([]byte(nil), page01...), page23...)
		raw, err := mock.mem.BatchRead(ctx, []uint64{seedAttr.Ino})
		if err != nil {
			t.Fatalf("BatchRead: %v", err)
		}
		if !bytes.Equal(raw[seedAttr.Ino], want) {
			t.Fatalf("remote bytes corrupted after truncate-vs-flush overlap (len=%d want=%d, byte[4096]=%d want=%d)",
				len(raw[seedAttr.Ino]), len(want), raw[seedAttr.Ino][4096], want[4096])
		}
		readBuf := make([]byte, len(want))
		n, err := wb.ReadAt(ctx, seedAttr.Ino, 0, readBuf)
		if err != nil || n != len(want) || !bytes.Equal(readBuf, want) {
			t.Fatalf("wb ReadAt mismatch: n=%d err=%v", n, err)
		}
	})

	t.Run("streaming_truncate_overlap_with_concurrent_extend", func(t *testing.T) {
		const chunkSize = 64 * 1024
		mock := newInterceptFlushFS(true)
		seedAttr, sf, err := mock.mem.Create(ctx, inofs.RootIno, "stream-trunc.db", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("seed create: %v", err)
		}
		if _, err := sf.WriteAt(ctx, 0, bytes.Repeat([]byte("O"), 128*1024)); err != nil {
			t.Fatalf("seed write: %v", err)
		}
		_ = sf.Release(ctx)

		wb, err := New(mock, Config{
			Policy:                 PolicyWriteBack,
			SyncMode:               SyncInteractive,
			FlushInterval:          time.Hour,
			FlushDebounce:          time.Hour,
			StreamingChunkBytes:    chunkSize,
			StreamingMaxBatchBytes: chunkSize,
			CacheDir:               t.TempDir(),
			WriteCacheFreeRatio:    -1,
		})
		if err != nil {
			t.Fatalf("new: %v", err)
		}
		if err := wb.Start(ctx); err != nil {
			t.Fatalf("start: %v", err)
		}
		t.Cleanup(func() { _ = wb.Stop(ctx) })

		// Shrink to 4 KiB, hold streaming truncate inside SetAttr(Size=4096) while
		// a concurrent pure-extending SetAttr(Size=80 KiB) arrives.
		inTrunc := make(chan struct{})
		releaseTrunc := make(chan struct{})
		var truncCount atomic.Int32
		mock.mu.Lock()
		mock.onSetAttr = func(sctx context.Context, ino uint64, req inofs.SetAttrRequest) (bool, inofs.Attr, error) {
			if req.Size != nil && *req.Size == 4096 {
				if truncCount.Add(1) == 1 {
					close(inTrunc)
					<-releaseTrunc
				}
			}
			return false, inofs.Attr{}, nil
		}
		mock.mu.Unlock()

		sz4k := int64(4096)
		if _, err := wb.SetAttr(ctx, seedAttr.Ino, inofs.SetAttrRequest{Size: &sz4k}); err != nil {
			t.Fatalf("shrink 4k: %v", err)
		}
		chunkData := bytes.Repeat([]byte("M"), chunkSize)
		if _, err := wb.WriteAt(ctx, seedAttr.Ino, 0, chunkData); err != nil {
			t.Fatalf("write 64k: %v", err)
		}

		select {
		case <-inTrunc:
		case <-time.After(3 * time.Second):
			close(releaseTrunc)
			t.Fatal("timed out waiting for streaming truncate")
		}

		// Concurrent pure-extending SetAttr(Size=80 KiB) while streaming truncate is in flight.
		sz80k := int64(80 * 1024)
		if _, err := wb.SetAttr(ctx, seedAttr.Ino, inofs.SetAttrRequest{Size: &sz80k}); err != nil {
			close(releaseTrunc)
			t.Fatalf("concurrent extend 80k: %v", err)
		}
		close(releaseTrunc)

		if err := wb.Drain(ctx); err != nil {
			t.Fatalf("drain: %v", err)
		}
		if got := truncCount.Load(); got != 1 {
			t.Fatalf("truncate floor=4096 replayed %d times, want 1", got)
		}
		want := make([]byte, sz80k)
		copy(want[:chunkSize], chunkData)
		raw, _ := mock.mem.BatchRead(ctx, []uint64{seedAttr.Ino})
		if !bytes.Equal(raw[seedAttr.Ino], want) {
			t.Fatalf("remote bytes mismatch after streaming truncate+extend (len=%d want=%d, byte[4096]=%d)",
				len(raw[seedAttr.Ino]), len(want), raw[seedAttr.Ino][4096])
		}
	})

	t.Run("shrink_then_extend_before_flush_zeroes_gap", func(t *testing.T) {
		mock := newInterceptFlushFS(true)
		seedAttr, sf, err := mock.mem.Create(ctx, inofs.RootIno, "shrink-extend.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("seed create: %v", err)
		}
		if _, err := sf.WriteAt(ctx, 0, bytes.Repeat([]byte("A"), 16*1024)); err != nil {
			t.Fatalf("seed write: %v", err)
		}
		_ = sf.Release(ctx)

		wb, err := New(mock, Config{
			Policy:              PolicyWriteBack,
			FlushInterval:       time.Hour,
			FlushDebounce:       time.Hour,
			StreamingChunkBytes: -1,
		})
		if err != nil {
			t.Fatalf("new: %v", err)
		}
		t.Cleanup(func() { _ = wb.Stop(ctx) })

		sz4k := int64(4096)
		sz12k := int64(12288)
		if _, err := wb.SetAttr(ctx, seedAttr.Ino, inofs.SetAttrRequest{Size: &sz4k}); err != nil {
			t.Fatalf("shrink: %v", err)
		}
		if _, err := wb.SetAttr(ctx, seedAttr.Ino, inofs.SetAttrRequest{Size: &sz12k}); err != nil {
			t.Fatalf("extend: %v", err)
		}

		want := make([]byte, sz12k)
		copy(want[:sz4k], bytes.Repeat([]byte("A"), int(sz4k)))

		preBuf := make([]byte, sz12k)
		if n, err := wb.ReadAt(ctx, seedAttr.Ino, 0, preBuf); err != nil || n != len(want) || !bytes.Equal(preBuf, want) {
			t.Fatalf("pre-flush ReadAt mismatch: n=%d err=%v byte[4096]=%d", n, err, preBuf[4096])
		}

		if err := wb.Drain(ctx); err != nil {
			t.Fatalf("drain: %v", err)
		}
		raw, _ := mock.mem.BatchRead(ctx, []uint64{seedAttr.Ino})
		if !bytes.Equal(raw[seedAttr.Ino], want) {
			t.Fatalf("post-flush remote mismatch: len=%d want=%d byte[4096]=%d", len(raw[seedAttr.Ino]), len(want), raw[seedAttr.Ino][4096])
		}
	})

	t.Run("error_rollback_preserves_unapplied_truncate_and_protects_applied_truncate", func(t *testing.T) {
		// Subcase 1: remote pre-write truncate fails while concurrent extend arrives ->
		// rollback must preserve truncateFloor so old remote bytes are still zeroed on retry.
		t.Run("remote_truncate_failed", func(t *testing.T) {
			mock := newInterceptFlushFS(true)
			seedAttr, sf, err := mock.mem.Create(ctx, inofs.RootIno, "rb-trunc-fail.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("seed create: %v", err)
			}
			if _, err := sf.WriteAt(ctx, 0, bytes.Repeat([]byte("A"), 16*1024)); err != nil {
				t.Fatalf("seed write: %v", err)
			}
			_ = sf.Release(ctx)

			wb, err := New(mock, Config{
				Policy:              PolicyWriteBack,
				FlushInterval:       time.Hour,
				FlushDebounce:       time.Hour,
				StreamingChunkBytes: -1,
			})
			if err != nil {
				t.Fatalf("new: %v", err)
			}
			t.Cleanup(func() { _ = wb.Stop(ctx) })

			sz4k := int64(4096)
			if _, err := wb.SetAttr(ctx, seedAttr.Ino, inofs.SetAttrRequest{Size: &sz4k}); err != nil {
				t.Fatalf("shrink: %v", err)
			}
			// Write past the truncate floor leaving [4096, 6144) unwritten so
			// pre-write SetAttr(Size=4096) is required to zero the gap.
			p1 := bytes.Repeat([]byte("P"), 2048)
			if _, err := wb.WriteAt(ctx, seedAttr.Ino, 6144, p1); err != nil {
				t.Fatalf("write: %v", err)
			}

			inTrunc := make(chan struct{})
			releaseTrunc := make(chan struct{})
			mock.mu.Lock()
			mock.onSetAttr = func(sctx context.Context, ino uint64, req inofs.SetAttrRequest) (bool, inofs.Attr, error) {
				if req.Size != nil && *req.Size == 4096 {
					close(inTrunc)
					<-releaseTrunc
					return true, inofs.Attr{}, errors.New("transient truncate error")
				}
				return false, inofs.Attr{}, nil
			}
			mock.mu.Unlock()

			flushErr := make(chan error, 1)
			go func() { flushErr <- wb.flushInode(ctx, seedAttr.Ino) }()

			<-inTrunc
			sz12k := int64(12288)
			if _, err := wb.SetAttr(ctx, seedAttr.Ino, inofs.SetAttrRequest{Size: &sz12k}); err != nil {
				close(releaseTrunc)
				t.Fatalf("concurrent extend: %v", err)
			}
			close(releaseTrunc)
			if err := <-flushErr; err == nil {
				t.Fatalf("expected flush error on failed truncate")
			}

			mock.mu.Lock()
			mock.onSetAttr = nil
			mock.mu.Unlock()

			if err := wb.Drain(ctx); err != nil {
				t.Fatalf("retry drain: %v", err)
			}
			want := make([]byte, sz12k)
			copy(want[:4096], bytes.Repeat([]byte("A"), 4096))
			copy(want[6144:8192], p1)
			raw, _ := mock.mem.BatchRead(ctx, []uint64{seedAttr.Ino})
			if !bytes.Equal(raw[seedAttr.Ino], want) {
				t.Fatalf("after rollback retry: len=%d want=%d byte[4096]=%d byte[8192]=%d (want 0)", len(raw[seedAttr.Ino]), len(want), raw[seedAttr.Ino][4096], raw[seedAttr.Ino][8192])
			}
		})

		// Subcase 2: remote truncate SUCCEEDS, then WriteSegments fails while
		// newer writes and extend arrive -> rollback must NOT replay older truncate
		// and must preserve newer writes on top of rolled-back spans.
		t.Run("remote_truncate_succeeded_write_failed", func(t *testing.T) {
			mock := newInterceptFlushFS(true)
			seedAttr, sf, err := mock.mem.Create(ctx, inofs.RootIno, "rb-write-fail.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("seed create: %v", err)
			}
			if _, err := sf.WriteAt(ctx, 0, bytes.Repeat([]byte("A"), 16*1024)); err != nil {
				t.Fatalf("seed write: %v", err)
			}
			_ = sf.Release(ctx)

			wb, err := New(mock, Config{
				Policy:              PolicyWriteBack,
				FlushInterval:       time.Hour,
				FlushDebounce:       time.Hour,
				StreamingChunkBytes: -1,
			})
			if err != nil {
				t.Fatalf("new: %v", err)
			}
			t.Cleanup(func() { _ = wb.Stop(ctx) })

			sz4k := int64(4096)
			if _, err := wb.SetAttr(ctx, seedAttr.Ino, inofs.SetAttrRequest{Size: &sz4k}); err != nil {
				t.Fatalf("shrink: %v", err)
			}
			// Leave [4096, 6144) unwritten so pre-write SetAttr(Size=4096) executes.
			p1 := bytes.Repeat([]byte("P"), 2048)
			if _, err := wb.WriteAt(ctx, seedAttr.Ino, 6144, p1); err != nil {
				t.Fatalf("write p1: %v", err)
			}

			var truncAppliedCount atomic.Int32
			inWrite := make(chan struct{})
			releaseWrite := make(chan struct{})
			mock.mu.Lock()
			mock.onSetAttr = func(sctx context.Context, ino uint64, req inofs.SetAttrRequest) (bool, inofs.Attr, error) {
				if req.Size != nil && *req.Size == 4096 {
					truncAppliedCount.Add(1)
				}
				return false, inofs.Attr{}, nil
			}
			mock.onWriteSegs = func(wctx context.Context, ino uint64, segs []inofs.WriteSegment, exp *int64) (bool, inofs.Attr, error) {
				close(inWrite)
				<-releaseWrite
				return true, inofs.Attr{}, errors.New("transient write error")
			}
			mock.mu.Unlock()

			flushErr := make(chan error, 1)
			go func() { flushErr <- wb.flushInode(ctx, seedAttr.Ino) }()

			<-inWrite
			// Newer overwrite inside [4096..5120) + extend to 12 KiB during failed WriteSegments.
			p2 := bytes.Repeat([]byte("N"), 1024)
			if _, err := wb.WriteAt(ctx, seedAttr.Ino, 4096, p2); err != nil {
				close(releaseWrite)
				t.Fatalf("concurrent write p2: %v", err)
			}
			sz12k := int64(12288)
			if _, err := wb.SetAttr(ctx, seedAttr.Ino, inofs.SetAttrRequest{Size: &sz12k}); err != nil {
				close(releaseWrite)
				t.Fatalf("concurrent extend 12k: %v", err)
			}
			close(releaseWrite)
			if err := <-flushErr; err == nil {
				t.Fatalf("expected flush error on failed WriteSegments")
			}

			mock.mu.Lock()
			mock.onWriteSegs = nil
			mock.mu.Unlock()

			if err := wb.Drain(ctx); err != nil {
				t.Fatalf("retry drain: %v", err)
			}
			if got := truncAppliedCount.Load(); got != 1 {
				t.Fatalf("already-applied remote truncate was replayed %d times, want 1", got)
			}
			want := make([]byte, sz12k)
			copy(want[:4096], bytes.Repeat([]byte("A"), 4096))
			copy(want[4096:4096+len(p2)], p2)
			copy(want[6144:8192], p1)
			raw, _ := mock.mem.BatchRead(ctx, []uint64{seedAttr.Ino})
			if !bytes.Equal(raw[seedAttr.Ino], want) {
				t.Fatalf("after rollback retry: len=%d want=%d byte[4096]=%d byte[5120]=%d",
					len(raw[seedAttr.Ino]), len(want), raw[seedAttr.Ino][4096], raw[seedAttr.Ino][5120])
			}
		})

		// Subcase 3: full overwrite covering [truncateFloor, finalSize) skips
		// redundant pre-write SetAttr(Size=floor) and truncates via expectedSize.
		t.Run("full_overwrite_skips_redundant_prewrite_truncate", func(t *testing.T) {
			mock := newInterceptFlushFS(true)
			seedAttr, sf, err := mock.mem.Create(ctx, inofs.RootIno, "full-overwrite.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("seed create: %v", err)
			}
			if _, err := sf.WriteAt(ctx, 0, bytes.Repeat([]byte("A"), 16*1024)); err != nil {
				t.Fatalf("seed write: %v", err)
			}
			_ = sf.Release(ctx)

			wb, err := New(mock, Config{
				Policy:              PolicyWriteBack,
				FlushInterval:       time.Hour,
				FlushDebounce:       time.Hour,
				StreamingChunkBytes: -1,
			})
			if err != nil {
				t.Fatalf("new: %v", err)
			}
			t.Cleanup(func() { _ = wb.Stop(ctx) })

			var preTruncCalls atomic.Int32
			mock.mu.Lock()
			mock.onSetAttr = func(sctx context.Context, ino uint64, req inofs.SetAttrRequest) (bool, inofs.Attr, error) {
				if req.Size != nil {
					preTruncCalls.Add(1)
				}
				return false, inofs.Attr{}, nil
			}
			mock.mu.Unlock()

			sz0 := int64(0)
			if _, err := wb.SetAttr(ctx, seedAttr.Ino, inofs.SetAttrRequest{Size: &sz0}); err != nil {
				t.Fatalf("truncate 0: %v", err)
			}
			want := bytes.Repeat([]byte("B"), 8192)
			if _, err := wb.WriteAt(ctx, seedAttr.Ino, 0, want); err != nil {
				t.Fatalf("write: %v", err)
			}
			if err := wb.Drain(ctx); err != nil {
				t.Fatalf("drain: %v", err)
			}
			if got := preTruncCalls.Load(); got != 0 {
				t.Fatalf("pre-write SetAttr(Size) calls = %d, want 0 when dirty spans cover [0, finalSize)", got)
			}
			raw, _ := mock.mem.BatchRead(ctx, []uint64{seedAttr.Ino})
			if !bytes.Equal(raw[seedAttr.Ino], want) {
				t.Fatalf("final content mismatch: len=%d want=%d", len(raw[seedAttr.Ino]), len(want))
			}
		})
	})

	t.Run("concurrent_readat_lseek_and_wal_observe_effective_truncate_floor", func(t *testing.T) {
		mock := newInterceptFlushFS(true)
		seedAttr, sf, err := mock.mem.Create(ctx, inofs.RootIno, "eff-floor.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("seed create: %v", err)
		}
		if _, err := sf.WriteAt(ctx, 0, bytes.Repeat([]byte("A"), 16*1024)); err != nil {
			t.Fatalf("seed write: %v", err)
		}
		_ = sf.Release(ctx)

		cacheDir := t.TempDir()
		wb, err := New(mock, Config{
			Policy:              PolicyWriteBack,
			SyncMode:            SyncInteractive,
			FlushInterval:       time.Hour,
			FlushDebounce:       time.Hour,
			StreamingChunkBytes: -1,
			CacheDir:            cacheDir,
			WriteCacheFreeRatio: -1,
		})
		if err != nil {
			t.Fatalf("new: %v", err)
		}
		if err := wb.Start(ctx); err != nil {
			t.Fatalf("start: %v", err)
		}
		t.Cleanup(func() { _ = wb.Stop(ctx) })

		// Shrink to 4 KiB and write "MARK" at offset 6000 (creating [4096..6000) hole).
		sz4k := int64(4096)
		if _, err := wb.SetAttr(ctx, seedAttr.Ino, inofs.SetAttrRequest{Size: &sz4k}); err != nil {
			t.Fatalf("shrink 4k: %v", err)
		}
		if _, err := wb.WriteAt(ctx, seedAttr.Ino, 6000, []byte("MARK")); err != nil {
			t.Fatalf("write MARK: %v", err)
		}

		// Block flush BEFORE remote SetAttr(Size=4096) mutates remote (so remote still
		// has 16 KiB of 'A', while dirty hasTruncate was detached into inFlightHasTruncate).
		inTrunc := make(chan struct{})
		releaseTrunc := make(chan struct{})
		mock.mu.Lock()
		mock.onSetAttr = func(sctx context.Context, ino uint64, req inofs.SetAttrRequest) (bool, inofs.Attr, error) {
			if req.Size != nil && *req.Size == 4096 {
				close(inTrunc)
				<-releaseTrunc
			}
			return false, inofs.Attr{}, nil
		}
		mock.mu.Unlock()

		flushErr := make(chan error, 1)
		go func() { flushErr <- wb.flushInode(ctx, seedAttr.Ino) }()

		<-inTrunc

		// Verify detached state: dirty hasTruncate is false while effectiveTruncateFloor is (4096, true).
		wb.mu.Lock()
		buf := wb.inodes[seedAttr.Ino]
		dirtyTrunc := buf.hasTruncate
		effFloor, hasEff := buf.effectiveTruncateFloor()
		wb.mu.Unlock()
		if dirtyTrunc || !hasEff || effFloor != 4096 {
			close(releaseTrunc)
			t.Fatalf("unexpected truncate state during flush: dirtyTrunc=%v hasEff=%v effFloor=%d", dirtyTrunc, hasEff, effFloor)
		}

		// 1. ReadAt across [0..8192) must clamp remote at 4096 and zero-fill [4096..6000).
		got := make([]byte, 8192)
		n, err := wb.ReadAt(ctx, seedAttr.Ino, 0, got)
		if err != nil || n != 6004 {
			close(releaseTrunc)
			t.Fatalf("ReadAt(0..8192) during flush: n=%d err=%v, want n=6004", n, err)
		}
		want := make([]byte, 6004)
		copy(want[:4096], bytes.Repeat([]byte("A"), 4096))
		copy(want[6000:], []byte("MARK"))
		if !bytes.Equal(got[:n], want) {
			close(releaseTrunc)
			t.Fatalf("ReadAt saw stale remote bytes past in-flight truncate floor: byte[4096]=%d", got[4096])
		}

		// Fast path ReadAt starting at 4096 must also see zeros, not remote 'A'.
		gap := make([]byte, 1024)
		gn, gerr := wb.ReadAt(ctx, seedAttr.Ino, 4096, gap)
		if gerr != nil || gn != 1024 || !bytes.Equal(gap, make([]byte, 1024)) {
			close(releaseTrunc)
			t.Fatalf("ReadAt(4096..5120) during flush: n=%d err=%v byte[0]=%d", gn, gerr, gap[0])
		}

		// 2. Lseek must observe the hole at [4096..6000) and data at 6000.
		holeOff, err := wb.Lseek(ctx, seedAttr.Ino, 0, inofs.SeekHole)
		if err != nil || holeOff != 4096 {
			close(releaseTrunc)
			t.Fatalf("Lseek(0, SeekHole) = %d (err=%v), want 4096", holeOff, err)
		}
		dataOff, err := wb.Lseek(ctx, seedAttr.Ino, 4096, inofs.SeekData)
		if err != nil || dataOff != 6000 {
			close(releaseTrunc)
			t.Fatalf("Lseek(4096, SeekData) = %d (err=%v), want 6000", dataOff, err)
		}

		// 3. WAL staging snapshot during flush must carry TruncateSize == 4096.
		if err := wb.Fsync(ctx, seedAttr.Ino, false); err != nil {
			close(releaseTrunc)
			t.Fatalf("Fsync during flush: %v", err)
		}
		walFiles, _, err := wb.stage.scanForRecovery()
		if err != nil || len(walFiles) != 1 {
			close(releaseTrunc)
			t.Fatalf("scanForRecovery: files=%v err=%v", walFiles, err)
		}
		rd, err := wb.stage.verifyAndOpen(walFiles[0])
		if err != nil {
			close(releaseTrunc)
			t.Fatalf("verifyAndOpen WAL: %v", err)
		}
		walMeta := rd.meta
		rd.close()
		if !walMeta.hasTruncate() || walMeta.TruncateSize != 4096 {
			close(releaseTrunc)
			t.Fatalf("WAL during flush = %+v, want hasTruncate=true TruncateSize=4096", walMeta)
		}

		// 4. Concurrent deeper shrink (2048) while in-flight truncate (4096) is still running:
		// effectiveTruncateFloor must return min(2048, 4096) = 2048.
		sz2k := int64(2048)
		if _, err := wb.SetAttr(ctx, seedAttr.Ino, inofs.SetAttrRequest{Size: &sz2k}); err != nil {
			close(releaseTrunc)
			t.Fatalf("concurrent deeper shrink 2k: %v", err)
		}
		wb.mu.Lock()
		effFloor2, hasEff2 := buf.effectiveTruncateFloor()
		wb.mu.Unlock()
		if !hasEff2 || effFloor2 != 2048 {
			close(releaseTrunc)
			t.Fatalf("effectiveTruncateFloor with both dirty(2048) & inFlight(4096) = (%d, %v), want (2048, true)", effFloor2, hasEff2)
		}

		close(releaseTrunc)
		if err := <-flushErr; err != nil {
			t.Fatalf("flush 1: %v", err)
		}
		if err := wb.Drain(ctx); err != nil {
			t.Fatalf("drain: %v", err)
		}
		raw, _ := mock.mem.BatchRead(ctx, []uint64{seedAttr.Ino})
		if len(raw[seedAttr.Ino]) != 2048 || !bytes.Equal(raw[seedAttr.Ino], bytes.Repeat([]byte("A"), 2048)) {
			t.Fatalf("final remote after deeper shrink: len=%d", len(raw[seedAttr.Ino]))
		}
	})
}

/* P1-1: Fold Mtime into WriteSegments via WriteCASOptions.Mtime Tests */

func TestWriteSegmentsMtimeFoldingAndSetAttrFallback(t *testing.T) {
	ctx := context.Background()
	targetMT := time.Date(2025, 3, 14, 15, 9, 26, 535_000_000, time.UTC)

	t.Run("honored_mtime_skips_redundant_setattr", func(t *testing.T) {
		mock := newInterceptFlushFS(true)
		seedAttr, sf, err := mock.mem.Create(ctx, inofs.RootIno, "fold-mtime.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("seed create: %v", err)
		}
		_ = sf.Release(ctx)

		wb, err := New(mock, Config{
			Policy:              PolicyWriteBack,
			FlushInterval:       time.Hour,
			FlushDebounce:       time.Hour,
			StreamingChunkBytes: -1,
		})
		if err != nil {
			t.Fatalf("new: %v", err)
		}
		t.Cleanup(func() { _ = wb.Stop(ctx) })

		if _, err := wb.WriteAt(ctx, seedAttr.Ino, 0, []byte("hello-world")); err != nil {
			t.Fatalf("write: %v", err)
		}
		if _, err := wb.SetAttr(ctx, seedAttr.Ino, inofs.SetAttrRequest{Mtime: &targetMT}); err != nil {
			t.Fatalf("setattr mtime: %v", err)
		}

		// Preserve existing WriteCASOptions on caller ctx when flushing.
		casCtx := inofs.WithWriteCAS(ctx, inofs.WriteCASOptions{ExpectedRevision: 9, Strict: true})
		if err := wb.flushInode(casCtx, seedAttr.Ino); err != nil {
			t.Fatalf("flushInode: %v", err)
		}

		mock.mu.Lock()
		segCalls := append([]inofs.WriteCASOptions(nil), mock.writeSegCalls...)
		saCalls := append([]inofs.SetAttrRequest(nil), mock.setAttrCalls...)
		mock.mu.Unlock()

		if len(segCalls) != 1 {
			t.Fatalf("WriteSegments count = %d, want 1", len(segCalls))
		}
		if segCalls[0].Mtime == nil || !segCalls[0].Mtime.Equal(targetMT) {
			t.Fatalf("WriteSegments opts.Mtime = %v, want %v", segCalls[0].Mtime, targetMT)
		}
		if segCalls[0].ExpectedRevision != 9 || !segCalls[0].Strict {
			t.Fatalf("existing WriteCASOptions not preserved: %+v", segCalls[0])
		}
		if len(saCalls) != 0 {
			t.Fatalf("expected 0 redundant SetAttr RPCs when WriteSegments honored Mtime, got %d: %+v", len(saCalls), saCalls)
		}
		gotAttr, err := mock.mem.GetAttr(ctx, seedAttr.Ino)
		if err != nil || !gotAttr.Mtime.Truncate(time.Millisecond).Equal(targetMT.Truncate(time.Millisecond)) {
			t.Fatalf("remote attr.Mtime = %v (err=%v), want %v", gotAttr.Mtime, err, targetMT)
		}

		// WriteAt alone (no explicit SetAttr(Mtime)) passes client lastModTime via WriteCASOptions.Mtime.
		if _, err := wb.WriteAt(ctx, seedAttr.Ino, 0, []byte("client-time")); err != nil {
			t.Fatalf("write 2: %v", err)
		}
		wb.mu.Lock()
		wantLastMod := wb.inodes[seedAttr.Ino].lastModTime
		wb.mu.Unlock()
		if err := wb.Drain(ctx); err != nil {
			t.Fatalf("drain 2: %v", err)
		}
		mock.mu.Lock()
		lastOpts := mock.writeSegCalls[len(mock.writeSegCalls)-1]
		saCountAfter := len(mock.setAttrCalls)
		mock.mu.Unlock()
		if lastOpts.Mtime == nil || !lastOpts.Mtime.Equal(wantLastMod) {
			t.Fatalf("WriteAt-only opts.Mtime = %v, want %v", lastOpts.Mtime, wantLastMod)
		}
		if saCountAfter != 0 {
			t.Fatalf("WriteAt-only triggered %d SetAttr RPCs, want 0", saCountAfter)
		}
	})

	t.Run("legacy_server_ignores_mtime_falls_back_to_setattr", func(t *testing.T) {
		mock := newInterceptFlushFS(false) // simulates legacy server ignoring WriteCASOptions.Mtime
		seedAttr, sf, err := mock.mem.Create(ctx, inofs.RootIno, "legacy-mtime.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("seed create: %v", err)
		}
		_ = sf.Release(ctx)

		wb, err := New(mock, Config{
			Policy:              PolicyWriteBack,
			FlushInterval:       time.Hour,
			FlushDebounce:       time.Hour,
			StreamingChunkBytes: -1,
		})
		if err != nil {
			t.Fatalf("new: %v", err)
		}
		t.Cleanup(func() { _ = wb.Stop(ctx) })

		if _, err := wb.WriteAt(ctx, seedAttr.Ino, 0, []byte("legacy-data")); err != nil {
			t.Fatalf("write: %v", err)
		}
		if _, err := wb.SetAttr(ctx, seedAttr.Ino, inofs.SetAttrRequest{Mtime: &targetMT}); err != nil {
			t.Fatalf("setattr mtime: %v", err)
		}
		if err := wb.Drain(ctx); err != nil {
			t.Fatalf("drain: %v", err)
		}

		mock.mu.Lock()
		segCalls := append([]inofs.WriteCASOptions(nil), mock.writeSegCalls...)
		saCalls := append([]inofs.SetAttrRequest(nil), mock.setAttrCalls...)
		mock.mu.Unlock()

		if len(segCalls) != 1 || segCalls[0].Mtime == nil || !segCalls[0].Mtime.Equal(targetMT) {
			t.Fatalf("WriteSegments calls = %+v, want 1 call with Mtime=%v", segCalls, targetMT)
		}
		if len(saCalls) != 1 || saCalls[0].Mtime == nil || !saCalls[0].Mtime.Equal(targetMT) {
			t.Fatalf("legacy fallback SetAttr calls = %+v, want 1 call with Mtime=%v", saCalls, targetMT)
		}
		gotAttr, err := mock.mem.GetAttr(ctx, seedAttr.Ino)
		if err != nil || !gotAttr.Mtime.Equal(targetMT) {
			t.Fatalf("remote attr.Mtime = %v (err=%v), want %v", gotAttr.Mtime, err, targetMT)
		}
	})

	t.Run("mode_and_mtime_honored_sends_setattr_for_mode_only", func(t *testing.T) {
		mock := newInterceptFlushFS(true)
		seedAttr, sf, err := mock.mem.Create(ctx, inofs.RootIno, "mode-mtime.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("seed create: %v", err)
		}
		_ = sf.Release(ctx)

		wb, err := New(mock, Config{
			Policy:              PolicyWriteBack,
			FlushInterval:       time.Hour,
			FlushDebounce:       time.Hour,
			StreamingChunkBytes: -1,
		})
		if err != nil {
			t.Fatalf("new: %v", err)
		}
		t.Cleanup(func() { _ = wb.Stop(ctx) })

		if _, err := wb.WriteAt(ctx, seedAttr.Ino, 0, []byte("mode-and-mtime")); err != nil {
			t.Fatalf("write: %v", err)
		}
		newMode := uint32(0o600)
		if _, err := wb.SetAttr(ctx, seedAttr.Ino, inofs.SetAttrRequest{Mode: &newMode, Mtime: &targetMT}); err != nil {
			t.Fatalf("setattr mode+mtime: %v", err)
		}
		if err := wb.Drain(ctx); err != nil {
			t.Fatalf("drain: %v", err)
		}

		mock.mu.Lock()
		segCalls := append([]inofs.WriteCASOptions(nil), mock.writeSegCalls...)
		saCalls := append([]inofs.SetAttrRequest(nil), mock.setAttrCalls...)
		mock.mu.Unlock()

		if len(segCalls) != 1 || segCalls[0].Mtime == nil || !segCalls[0].Mtime.Equal(targetMT) {
			t.Fatalf("WriteSegments calls = %+v, want 1 call with Mtime=%v", segCalls, targetMT)
		}
		if len(saCalls) != 1 {
			t.Fatalf("expected 1 SetAttr call for Mode only, got %d: %+v", len(saCalls), saCalls)
		}
		if saCalls[0].Mode == nil || *saCalls[0].Mode != 0o600 {
			t.Fatalf("SetAttr Mode = %v, want 0600", saCalls[0].Mode)
		}
		if saCalls[0].Mtime != nil || saCalls[0].MtimeNow {
			t.Fatalf("SetAttr should not resend folded Mtime: %+v", saCalls[0])
		}
		gotAttr, err := mock.mem.GetAttr(ctx, seedAttr.Ino)
		if err != nil || gotAttr.Mode != 0o600 || !gotAttr.Mtime.Truncate(time.Millisecond).Equal(targetMT.Truncate(time.Millisecond)) {
			t.Fatalf("remote attr = %+v (err=%v), want mode=0600 mtime=%v", gotAttr, err, targetMT)
		}
	})

	t.Run("atime_now_and_mtime_now_preserved_and_folded", func(t *testing.T) {
		mock := newInterceptFlushFS(true)
		seedAttr, sf, err := mock.mem.Create(ctx, inofs.RootIno, "utime-now.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("seed create: %v", err)
		}
		_ = sf.Release(ctx)

		wb, err := New(mock, Config{
			Policy:              PolicyWriteBack,
			FlushInterval:       time.Hour,
			FlushDebounce:       time.Hour,
			StreamingChunkBytes: -1,
		})
		if err != nil {
			t.Fatalf("new: %v", err)
		}
		t.Cleanup(func() { _ = wb.Stop(ctx) })

		// Metadata-only SetAttr(AtimeNow, MtimeNow) must preserve both flags on forward.
		if _, err := wb.SetAttr(ctx, seedAttr.Ino, inofs.SetAttrRequest{AtimeNow: true, MtimeNow: true}); err != nil {
			t.Fatalf("setattr now: %v", err)
		}
		if err := wb.Drain(ctx); err != nil {
			t.Fatalf("drain 1: %v", err)
		}
		mock.mu.Lock()
		if len(mock.setAttrCalls) != 1 || !mock.setAttrCalls[0].AtimeNow || !mock.setAttrCalls[0].MtimeNow {
			calls := append([]inofs.SetAttrRequest(nil), mock.setAttrCalls...)
			mock.mu.Unlock()
			t.Fatalf("SetAttr(AtimeNow, MtimeNow) dropped flags: %+v", calls)
		}
		mock.setAttrCalls = nil
		mock.writeSegCalls = nil
		mock.mu.Unlock()

		// WriteAt + SetAttr(MtimeNow: true) folds Mtime into WriteSegments and skips trailing SetAttr.
		if _, err := wb.WriteAt(ctx, seedAttr.Ino, 0, []byte("now-fold")); err != nil {
			t.Fatalf("write: %v", err)
		}
		if _, err := wb.SetAttr(ctx, seedAttr.Ino, inofs.SetAttrRequest{MtimeNow: true}); err != nil {
			t.Fatalf("setattr MtimeNow: %v", err)
		}
		if err := wb.Drain(ctx); err != nil {
			t.Fatalf("drain 2: %v", err)
		}
		mock.mu.Lock()
		segCalls := append([]inofs.WriteCASOptions(nil), mock.writeSegCalls...)
		saCalls := append([]inofs.SetAttrRequest(nil), mock.setAttrCalls...)
		mock.mu.Unlock()
		if len(segCalls) != 1 || segCalls[0].Mtime == nil {
			t.Fatalf("WriteSegments calls = %+v, want 1 call with non-nil Mtime", segCalls)
		}
		if len(saCalls) != 0 {
			t.Fatalf("expected 0 redundant SetAttr RPCs after folding MtimeNow, got %d: %+v", len(saCalls), saCalls)
		}
	})
}

type batchCreateGateFS struct {
	inofs.BaseFS
	mem     *inofs.MemFS
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func newBatchCreateGateFS() *batchCreateGateFS {
	mem := inofs.NewMemFS()
	return &batchCreateGateFS{
		BaseFS:  inofs.BaseFS{Inner: mem},
		mem:     mem,
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
}

func (g *batchCreateGateFS) BatchCreate(ctx context.Context, items []inofs.BatchCreateItem) ([]inofs.BatchCreateResult, error) {
	g.once.Do(func() { close(g.entered) })
	select {
	case <-g.release:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return g.mem.BatchCreate(ctx, items)
}

func TestRepeatedOTruncDuringInFlightInlineBatchCreate(t *testing.T) {
	ctx := context.Background()

	for _, via := range []string{"open", "create"} {
		t.Run(via, func(t *testing.T) {
			gate := newBatchCreateGateFS()
			var releaseOnce sync.Once
			release := func() { releaseOnce.Do(func() { close(gate.release) }) }
			t.Cleanup(release)

			wb, err := New(gate, Config{
				Policy:              PolicyWriteBack,
				SyncMode:            SyncStrict,
				FlushInterval:       time.Hour,
				FlushDebounce:       time.Hour,
				StreamingChunkBytes: -1,
			})
			if err != nil {
				t.Fatalf("new: %v", err)
			}
			if err := wb.Start(ctx); err != nil {
				t.Fatalf("start: %v", err)
			}
			t.Cleanup(func() {
				release()
				_ = wb.Stop(ctx)
			})

			attr, fh, err := wb.Create(ctx, inofs.RootIno, "trunc-race.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("create: %v", err)
			}
			if !IsTempIno(attr.Ino) {
				t.Fatalf("expected temp ino, got %d", attr.Ino)
			}
			if _, err := fh.WriteAt(ctx, 0, []byte("abc")); err != nil {
				t.Fatalf("initial write: %v", err)
			}
			_ = fh.Release(ctx)

			// Trigger background Drain which starts inline BatchCreate("abc") and blocks in gate.
			drainDone := make(chan error, 1)
			go func() { drainDone <- wb.Drain(ctx) }()

			select {
			case <-gate.entered:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for BatchCreate to enter")
			}

			// Issue TWO consecutive O_TRUNC calls while inline BatchCreate("abc") is in flight.
			for i := range 2 {
				var tf inofs.File
				if via == "open" {
					tf, err = wb.Open(ctx, attr.Ino, uint32(os.O_RDWR|os.O_TRUNC))
				} else {
					_, tf, err = wb.Create(ctx, inofs.RootIno, "trunc-race.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_TRUNC))
				}
				if err != nil {
					t.Fatalf("%s O_TRUNC #%d: %v", via, i+1, err)
				}
				if i == 1 {
					if _, err := tf.WriteAt(ctx, 3, []byte("X")); err != nil {
						t.Fatalf("write after second O_TRUNC: %v", err)
					}
				}
				_ = tf.Release(ctx)
			}

			// Unblock BatchCreate and drain any follow-up truncate/write flushes.
			release()
			if err := <-drainDone; err != nil {
				t.Fatalf("initial drain: %v", err)
			}
			if err := wb.Drain(ctx); err != nil {
				t.Fatalf("final drain: %v", err)
			}

			realAttr, err := gate.mem.Lookup(ctx, inofs.RootIno, "trunc-race.txt")
			if err != nil {
				t.Fatalf("lookup remote: %v", err)
			}
			got := make([]byte, 16)
			n, err := gate.mem.ReadAt(ctx, realAttr.Ino, 0, got)
			if err != nil && !errors.Is(err, io.EOF) {
				t.Fatalf("read remote: %v", err)
			}
			want := []byte{0, 0, 0, 'X'}
			if !bytes.Equal(got[:n], want) {
				t.Fatalf("remote bytes = %q (%x), want %q (%x)", got[:n], got[:n], want, want)
			}
		})
	}
}

func TestWritebackMtimeOrderingAcrossRAMSpillAndStreaming(t *testing.T) {
	ctx := context.Background()
	pastMT := time.Unix(1700000000, 0).UTC()

	type modeCase struct {
		name      string
		useSpill  bool
		streaming bool
		writeSize int
	}
	modes := []modeCase{
		{name: "ram", useSpill: false, streaming: false, writeSize: 64},
		{name: "spill", useSpill: true, streaming: false, writeSize: 8 << 10},
		{name: "streaming", useSpill: true, streaming: true, writeSize: 64 << 10},
	}

	for _, mc := range modes {
		t.Run(mc.name+"_setattr_then_write_uses_write_mtime", func(t *testing.T) {
			mock := newInterceptFlushFS(true)
			seedAttr, sf, err := mock.mem.Create(ctx, inofs.RootIno, mc.name+"-s-w.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("seed create: %v", err)
			}
			_ = sf.Release(ctx)

			cfg := Config{
				Policy:              PolicyWriteBack,
				FlushInterval:       time.Hour,
				FlushDebounce:       time.Hour,
				StreamingChunkBytes: -1,
			}
			if mc.useSpill {
				cfg.WriteCacheDir = t.TempDir()
				cfg.WriteCacheSizeMB = 16
				cfg.WriteCacheFreeRatio = -1
				cfg.SpillThresholdBytes = 1024
			}
			if mc.streaming {
				cfg.StreamingChunkBytes = 32 << 10
				cfg.UploadConcurrency = 1
			}
			wb, err := New(mock, cfg)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			if mc.streaming {
				if err := wb.Start(ctx); err != nil {
					t.Fatalf("Start: %v", err)
				}
			}
			t.Cleanup(func() { _ = wb.Stop(ctx) })

			if _, err := wb.SetAttr(ctx, seedAttr.Ino, inofs.SetAttrRequest{Mtime: &pastMT}); err != nil {
				t.Fatalf("SetAttr(past): %v", err)
			}
			beforeWrite := time.Now().Add(-time.Second)
			payload := bytes.Repeat([]byte("W"), mc.writeSize)
			if _, err := wb.WriteAt(ctx, seedAttr.Ino, 0, payload); err != nil {
				t.Fatalf("WriteAt: %v", err)
			}
			// Before Drain, GetAttr must already reflect the write timestamp (not pastMT).
			localAttr, err := wb.GetAttr(ctx, seedAttr.Ino)
			if err != nil {
				t.Fatalf("GetAttr before drain: %v", err)
			}
			if !localAttr.Mtime.After(beforeWrite) {
				t.Fatalf("local GetAttr.Mtime = %v, want after %v (not stale past %v)", localAttr.Mtime, beforeWrite, pastMT)
			}
			if err := wb.Drain(ctx); err != nil {
				t.Fatalf("Drain: %v", err)
			}
			remoteAttr, err := mock.mem.GetAttr(ctx, seedAttr.Ino)
			if err != nil {
				t.Fatalf("remote GetAttr: %v", err)
			}
			if !remoteAttr.Mtime.After(beforeWrite) {
				t.Fatalf("remote Mtime after SetAttr(past)->WriteAt->Drain = %v, want after %v (not past %v)", remoteAttr.Mtime, beforeWrite, pastMT)
			}
		})

		t.Run(mc.name+"_write_then_setattr_uses_explicit_mtime", func(t *testing.T) {
			mock := newInterceptFlushFS(true)
			seedAttr, sf, err := mock.mem.Create(ctx, inofs.RootIno, mc.name+"-w-s.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("seed create: %v", err)
			}
			_ = sf.Release(ctx)

			cfg := Config{
				Policy:              PolicyWriteBack,
				FlushInterval:       time.Hour,
				FlushDebounce:       time.Hour,
				StreamingChunkBytes: -1,
			}
			if mc.useSpill {
				cfg.WriteCacheDir = t.TempDir()
				cfg.WriteCacheSizeMB = 16
				cfg.WriteCacheFreeRatio = -1
				cfg.SpillThresholdBytes = 1024
			}
			if mc.streaming {
				cfg.StreamingChunkBytes = 32 << 10
				cfg.UploadConcurrency = 1
			}
			wb, err := New(mock, cfg)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			if mc.streaming {
				if err := wb.Start(ctx); err != nil {
					t.Fatalf("Start: %v", err)
				}
			}
			t.Cleanup(func() { _ = wb.Stop(ctx) })

			payload := bytes.Repeat([]byte("M"), mc.writeSize)
			if _, err := wb.WriteAt(ctx, seedAttr.Ino, 0, payload); err != nil {
				t.Fatalf("WriteAt: %v", err)
			}
			if _, err := wb.SetAttr(ctx, seedAttr.Ino, inofs.SetAttrRequest{Mtime: &pastMT}); err != nil {
				t.Fatalf("SetAttr(past): %v", err)
			}
			if err := wb.Drain(ctx); err != nil {
				t.Fatalf("Drain: %v", err)
			}
			remoteAttr, err := mock.mem.GetAttr(ctx, seedAttr.Ino)
			if err != nil {
				t.Fatalf("remote GetAttr: %v", err)
			}
			if !remoteAttr.Mtime.Truncate(time.Millisecond).Equal(pastMT.Truncate(time.Millisecond)) {
				t.Fatalf("remote Mtime after WriteAt->SetAttr(past)->Drain = %v, want %v", remoteAttr.Mtime, pastMT)
			}
		})
	}
}

type readGateAndFailWriteFS struct {
	inofs.BaseFS
	mem           *inofs.MemFS
	readAfterBase chan struct{}
	readResume    chan struct{}
	readGateOnce  sync.Once
	failWrites    atomic.Bool
}

func (g *readGateAndFailWriteFS) ReadAt(ctx context.Context, ino uint64, off int64, dst []byte) (int, error) {
	n, err := g.mem.ReadAt(ctx, ino, off, dst)
	if err == nil {
		g.readGateOnce.Do(func() {
			close(g.readAfterBase)
			<-g.readResume
		})
	}
	return n, err
}

func (g *readGateAndFailWriteFS) WriteSegments(ctx context.Context, ino uint64, segs []inofs.WriteSegment, expectedSize *int64) (inofs.Attr, error) {
	if g.failWrites.Load() {
		return inofs.Attr{}, inofs.ErrAgain
	}
	return g.mem.WriteSegments(ctx, ino, segs, expectedSize)
}

func TestReadAtPreservesPreFetchTruncateFloorAcrossPartialFlushFailure(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	gate := &readGateAndFailWriteFS{
		BaseFS:        inofs.BaseFS{Inner: mem},
		mem:           mem,
		readAfterBase: make(chan struct{}),
		readResume:    make(chan struct{}),
	}
	var resumeOnce sync.Once
	resumeRead := func() { resumeOnce.Do(func() { close(gate.readResume) }) }
	t.Cleanup(resumeRead)

	// 1. Seed 16 KiB of 'A'.
	seedAttr, sf, err := mem.Create(ctx, inofs.RootIno, "trunc-read-race.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("seed create: %v", err)
	}
	if _, err := sf.WriteAt(ctx, 0, bytes.Repeat([]byte("A"), 16<<10)); err != nil {
		t.Fatalf("seed write: %v", err)
	}
	_ = sf.Release(ctx)

	wb, err := New(gate, Config{
		Policy:              PolicyWriteBack,
		FlushInterval:       time.Hour,
		FlushDebounce:       time.Hour,
		StreamingChunkBytes: -1,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = wb.Stop(ctx) })

	// Shrink to 4096, then write 2048 bytes of 'B' at offset 6144 (leaving zero hole [4096, 6144)).
	floor := int64(4096)
	if _, err := wb.SetAttr(ctx, seedAttr.Ino, inofs.SetAttrRequest{Size: &floor}); err != nil {
		t.Fatalf("SetAttr(4096): %v", err)
	}
	if _, err := wb.WriteAt(ctx, seedAttr.Ino, 6144, bytes.Repeat([]byte("B"), 2048)); err != nil {
		t.Fatalf("WriteAt(6144): %v", err)
	}

	// 2. Start ReadAt(0, 8192); pause right after Inner.ReadAt copies stale pre-shrink 'A' bytes.
	readBuf := make([]byte, 8192)
	type readResult struct {
		n   int
		err error
	}
	readCh := make(chan readResult, 1)
	go func() {
		n, rerr := wb.ReadAt(ctx, seedAttr.Ino, 0, readBuf)
		readCh <- readResult{n: n, err: rerr}
	}()

	select {
	case <-gate.readAfterBase:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Inner.ReadAt to copy pre-shrink bytes")
	}

	// 3. Let flush apply remote shrink (SetAttr(4096) succeeds), then fail WriteSegments with ErrAgain
	//    so rollback leaves buf.hasTruncate=false (remote already shrunk).
	gate.failWrites.Store(true)
	if err := wb.Drain(ctx); !errors.Is(err, inofs.ErrAgain) {
		t.Fatalf("Drain partial failure = %v, want ErrAgain", err)
	}

	// 4. Resume ReadAt: [0, 4096) must be 'A', [4096, 6144) MUST be zeros (never stale 'A'), [6144, 8192) 'B'.
	resumeRead()
	res := <-readCh
	if res.err != nil || res.n != 8192 {
		t.Fatalf("ReadAt = (%d, %v), want (8192, nil)", res.n, res.err)
	}
	if !bytes.Equal(readBuf[:4096], bytes.Repeat([]byte("A"), 4096)) {
		t.Fatal("prefix [0, 4096) mismatch")
	}
	if !bytes.Equal(readBuf[4096:6144], make([]byte, 2048)) {
		t.Fatalf("gap [4096, 6144) leaked stale bytes: %q", readBuf[4096:4112])
	}
	if !bytes.Equal(readBuf[6144:8192], bytes.Repeat([]byte("B"), 2048)) {
		t.Fatal("tail [6144, 8192) mismatch")
	}
}

func TestReadAtPreservesCommittedSuffixAfterFlushAndMetadataBufferReplacement(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	gate := &readGateAndFailWriteFS{
		BaseFS:        inofs.BaseFS{Inner: mem},
		mem:           mem,
		readAfterBase: make(chan struct{}),
		readResume:    make(chan struct{}),
	}
	var resumeOnce sync.Once
	resumeRead := func() { resumeOnce.Do(func() { close(gate.readResume) }) }
	t.Cleanup(resumeRead)

	// 1. Seed 16 KiB of 'A'.
	seedAttr, sf, err := mem.Create(ctx, inofs.RootIno, "trunc-flush-chmod-race.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("seed create: %v", err)
	}
	if _, err := sf.WriteAt(ctx, 0, bytes.Repeat([]byte("A"), 16<<10)); err != nil {
		t.Fatalf("seed write: %v", err)
	}
	_ = sf.Release(ctx)

	wb, err := New(gate, Config{
		Policy:              PolicyWriteBack,
		FlushInterval:       time.Hour,
		FlushDebounce:       time.Hour,
		StreamingChunkBytes: -1,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = wb.Stop(ctx) })

	// Shrink to 4096, then write 2048 bytes of 'B' at offset 6144 (leaving zero hole [4096, 6144)).
	floor := int64(4096)
	if _, err := wb.SetAttr(ctx, seedAttr.Ino, inofs.SetAttrRequest{Size: &floor}); err != nil {
		t.Fatalf("SetAttr(4096): %v", err)
	}
	if _, err := wb.WriteAt(ctx, seedAttr.Ino, 6144, bytes.Repeat([]byte("B"), 2048)); err != nil {
		t.Fatalf("WriteAt(6144): %v", err)
	}

	// 2. Start ReadAt(0, 8192); pause right after Inner.ReadAt copies stale pre-shrink 'A' bytes.
	readBuf := make([]byte, 8192)
	type readResult struct {
		n   int
		err error
	}
	readCh := make(chan readResult, 1)
	go func() {
		n, rerr := wb.ReadAt(ctx, seedAttr.Ino, 0, readBuf)
		readCh <- readResult{n: n, err: rerr}
	}()

	select {
	case <-gate.readAfterBase:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Inner.ReadAt to copy pre-shrink bytes")
	}

	// 3. Let Drain succeed completely (removing old buffer), then issue a metadata-only
	//    SetAttr(Mode) that installs a brand-new replacement buffer with no dirty data.
	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	newMode := uint32(0o600)
	if _, err := wb.SetAttr(ctx, seedAttr.Ino, inofs.SetAttrRequest{Mode: &newMode}); err != nil {
		t.Fatalf("metadata-only SetAttr(Mode): %v", err)
	}

	// 4. Resume ReadAt: must detect buffer replacement and re-read committed Inner state,
	//    returning all 8192 bytes (4096 'A' + 2048 zeros + 2048 'B') rather than truncating to 4096.
	resumeRead()
	res := <-readCh
	if res.err != nil || res.n != 8192 {
		t.Fatalf("ReadAt after Drain+SetAttr(Mode) = (%d, %v), want (8192, nil)", res.n, res.err)
	}
	if !bytes.Equal(readBuf[:4096], bytes.Repeat([]byte("A"), 4096)) {
		t.Fatal("prefix [0, 4096) mismatch")
	}
	if !bytes.Equal(readBuf[4096:6144], make([]byte, 2048)) {
		t.Fatalf("gap [4096, 6144) leaked stale bytes: %q", readBuf[4096:4112])
	}
	if !bytes.Equal(readBuf[6144:8192], bytes.Repeat([]byte("B"), 2048)) {
		t.Fatal("tail [6144, 8192) mismatch")
	}
}

type readHookFS struct {
	inofs.BaseFS
	mem         *inofs.MemFS
	onAfterRead func(call int)
	readCalls   atomic.Int32
}

func (h *readHookFS) ReadAt(ctx context.Context, ino uint64, off int64, dst []byte) (int, error) {
	n, err := h.mem.ReadAt(ctx, ino, off, dst)
	call := int(h.readCalls.Add(1))
	if err == nil && h.onAfterRead != nil {
		h.onAfterRead(call)
	}
	return n, err
}

func TestReadAtConsistentAcrossSixChunkStreamingInvalidations(t *testing.T) {
	ctx := context.Background()
	const chunkSize = 4096

	mem := inofs.NewMemFS()
	hook := &readHookFS{
		BaseFS: inofs.BaseFS{Inner: mem},
		mem:    mem,
	}

	// Seed 6 aligned chunks of 'A' (24 KiB).
	seedAttr, sf, err := mem.Create(ctx, inofs.RootIno, "six-chunk-stream.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("seed create: %v", err)
	}
	if _, err := sf.WriteAt(ctx, 0, bytes.Repeat([]byte("A"), 6*chunkSize)); err != nil {
		t.Fatalf("seed write: %v", err)
	}
	_ = sf.Release(ctx)

	wb, err := New(hook, Config{
		Policy:                 PolicyWriteBack,
		FlushInterval:          time.Hour,
		FlushDebounce:          time.Hour,
		MaxSegmentBytes:        chunkSize,
		StreamingChunkBytes:    chunkSize,
		StreamingMaxBatchBytes: chunkSize,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = wb.Stop(ctx) })

	// Buffer 'B' over chunks 2..6 (offsets [chunkSize, 6*chunkSize)).
	if _, err := wb.WriteAt(ctx, seedAttr.Ino, chunkSize, bytes.Repeat([]byte("B"), 5*chunkSize)); err != nil {
		t.Fatalf("WriteAt B: %v", err)
	}

	// On each of the first 5 Inner.ReadAt calls (right after base copies stale 'A'
	// bytes), attempt to commit one single streaming chunk of 'B', advancing
	// flushGen and retiring its overlay. Calls 1..4 succeed and exhaust all 4
	// optimistic retries; call 5 runs under buf.flushMu so tryLock fails and
	// ReadAt completes consistently without ever leaking stale 'A' bytes.
	var (
		streamed         atomic.Int32
		blockedByFlushMu atomic.Int32
	)
	hook.onAfterRead = func(call int) {
		if call > 5 {
			return
		}
		wb.mu.Lock()
		buf := wb.inodes[seedAttr.Ino]
		wb.mu.Unlock()
		if buf == nil {
			return
		}
		if !buf.flushMu.tryLock() {
			blockedByFlushMu.Add(1)
			return
		}
		defer buf.flushMu.unlock()
		wb.streamFlushBatch(ctx, seedAttr.Ino, buf, chunkSize)
		streamed.Add(1)
	}

	got := make([]byte, 6*chunkSize)
	n, err := wb.ReadAt(ctx, seedAttr.Ino, 0, got)
	if err != nil || n != len(got) {
		t.Fatalf("ReadAt across 5 consecutive streaming flushes = (%d, %v), want (%d, nil)", n, err, len(got))
	}
	if streamed.Load() != 4 {
		t.Fatalf("expected 4 optimistic-phase streaming commits during ReadAt, got %d", streamed.Load())
	}
	if blockedByFlushMu.Load() != 1 {
		t.Fatalf("expected 5th ReadAt attempt to serialize on flushMu, got blocked=%d", blockedByFlushMu.Load())
	}
	want := append(bytes.Repeat([]byte("A"), chunkSize), bytes.Repeat([]byte("B"), 5*chunkSize)...)
	if !bytes.Equal(got, want) {
		for c := range 6 {
			lo, hi := c*chunkSize, (c+1)*chunkSize
			if !bytes.Equal(got[lo:hi], want[lo:hi]) {
				t.Fatalf("chunk %d mismatch: got %q..., want %q...", c+1, got[lo:lo+8], want[lo:lo+8])
			}
		}
	}
	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("Drain after ReadAt: %v", err)
	}
}

func TestReadAtFailsClosedWhenFlushAndReplaceNeverStabilizes(t *testing.T) {
	t.Run("CanceledContext", func(t *testing.T) {
		ctx := context.Background()
		mem := inofs.NewMemFS()
		hook := &readHookFS{
			BaseFS: inofs.BaseFS{Inner: mem},
			mem:    mem,
		}

		seedAttr, sf, err := mem.Create(ctx, inofs.RootIno, "never-stable-cancel.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("seed create: %v", err)
		}
		if _, err := sf.WriteAt(ctx, 0, bytes.Repeat([]byte("A"), 8192)); err != nil {
			t.Fatalf("seed write: %v", err)
		}
		_ = sf.Release(ctx)

		wb, err := New(hook, Config{
			Policy:              PolicyWriteBack,
			FlushInterval:       time.Hour,
			FlushDebounce:       time.Hour,
			StreamingChunkBytes: -1,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		t.Cleanup(func() { _ = wb.Stop(ctx) })

		if _, err := wb.WriteAt(ctx, seedAttr.Ino, 4096, bytes.Repeat([]byte("B"), 4096)); err != nil {
			t.Fatalf("WriteAt B: %v", err)
		}

		// Cancel ctx right after the first stale base read triggers a buffer retirement:
		// ReadAt must fail closed with context.Canceled instead of returning stale bytes.
		readCtx, cancel := context.WithCancel(ctx)
		hook.onAfterRead = func(call int) {
			if call == 1 {
				_ = wb.Drain(ctx)
				cancel()
			}
		}

		got := make([]byte, 8192)
		if _, err := wb.ReadAt(readCtx, seedAttr.Ino, 0, got); !errors.Is(err, context.Canceled) {
			t.Fatalf("ReadAt with canceled ctx after snapshot invalidation = %v, want context.Canceled", err)
		}
	})

	t.Run("RetryBudgetExhausted", func(t *testing.T) {
		ctx := context.Background()
		mem := inofs.NewMemFS()
		hook := &readHookFS{
			BaseFS: inofs.BaseFS{Inner: mem},
			mem:    mem,
		}

		seedAttr, sf, err := mem.Create(ctx, inofs.RootIno, "never-stable-exhaust.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("seed create: %v", err)
		}
		if _, err := sf.WriteAt(ctx, 0, bytes.Repeat([]byte("A"), 8192)); err != nil {
			t.Fatalf("seed write: %v", err)
		}
		_ = sf.Release(ctx)

		wb, err := New(hook, Config{
			Policy:              PolicyWriteBack,
			FlushInterval:       time.Hour,
			FlushDebounce:       time.Hour,
			StreamingChunkBytes: -1,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		t.Cleanup(func() { _ = wb.Stop(ctx) })

		if _, err := wb.WriteAt(ctx, seedAttr.Ino, 4096, bytes.Repeat([]byte("B"), 4096)); err != nil {
			t.Fatalf("WriteAt B: %v", err)
		}

		// Repeatedly replace the inodeBuf with a fresh dirty buffer after each
		// Inner.ReadAt so the snapshot never stabilizes. ReadAt must exhaust its
		// bounded retry budget and fail closed with inofs.ErrAgain rather than
		// returning stale 'A' bytes.
		hook.onAfterRead = func(_ int) {
			wb.mu.Lock()
			if old := wb.inodes[seedAttr.Ino]; old != nil {
				old.intervals.clear()
				wb.syncBufAccountingLocked(old)
				fresh := &inodeBuf{
					flushMu:   newFlushLock(),
					stageOpID: newStageOpID(),
				}
				fresh.intervals.insert(4096, bytes.Repeat([]byte("B"), 4096))
				wb.inodes[seedAttr.Ino] = fresh
				wb.syncBufAccountingLocked(fresh)
			}
			wb.mu.Unlock()
		}

		got := make([]byte, 8192)
		if _, err := wb.ReadAt(ctx, seedAttr.Ino, 0, got); !errors.Is(err, inofs.ErrAgain) {
			t.Fatalf("ReadAt with perpetually invalidated snapshots = %v, want inofs.ErrAgain", err)
		}
	})
}

func TestInteractiveFsyncFollowedByFlushDoesNotWaitOnInFlightCreate(t *testing.T) {
	for _, lazy := range []bool{false, true} {
		name := "eager_staging"
		if lazy {
			name = "lazy_staging"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			mem := inofs.NewMemFS()
			gated := newGatedBatchCreateFS(mem)
			cacheDir := t.TempDir()

			entered := make(chan struct{})
			release := make(chan struct{})
			var enterOnce, releaseOnce sync.Once
			unblock := func() { releaseOnce.Do(func() { close(release) }) }
			t.Cleanup(unblock)

			gated.onBatchCreate = func(ctx context.Context, items []inofs.BatchCreateItem) ([]inofs.BatchCreateResult, error) {
				enterOnce.Do(func() { close(entered) })
				<-release
				return mem.BatchCreate(ctx, items)
			}

			wb, err := New(gated, Config{
				Policy:              PolicyWriteBack,
				SyncMode:            SyncInteractive,
				LazyStaging:         lazy,
				Exclusive:           true,
				FlushInterval:       time.Hour,
				FlushDebounce:       time.Hour,
				StreamingChunkBytes: -1,
				CacheDir:            cacheDir,
				WriteCacheFreeRatio: -1,
			})
			if err != nil {
				t.Fatalf("new wb: %v", err)
			}
			if err := wb.Start(ctx); err != nil {
				t.Fatalf("start wb: %v", err)
			}
			t.Cleanup(func() {
				unblock()
				_ = wb.Stop(ctx)
			})

			attr, f, err := wb.Create(ctx, inofs.RootIno, "fsmark-s1.dat", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("create: %v", err)
			}
			payload := []byte("fsmark-interactive-4k-payload")
			if _, err := f.WriteAt(ctx, 0, payload); err != nil {
				t.Fatalf("write: %v", err)
			}
			// Fsync(SyncInteractive) writes & fsyncs temp WAL, sets bypassDebounce=true,
			// and wakes background BatchCreate (which blocks inside gated.onBatchCreate).
			if err := f.Fsync(ctx, false); err != nil {
				t.Fatalf("interactive Fsync: %v", err)
			}
			select {
			case <-entered:
			case <-time.After(2 * time.Second):
				t.Fatalf("timed out waiting for background BatchCreate to enter inFlightCreates")
			}

			// Immediately calling Flush (close() right after fsync() in fsmark -S 1)
			// MUST return immediately without stalling on the in-flight BatchCreate!
			flushDone := make(chan error, 1)
			go func() {
				flushDone <- f.Flush(ctx)
			}()
			select {
			case ferr := <-flushDone:
				if ferr != nil {
					t.Fatalf("Flush after interactive Fsync failed: %v", ferr)
				}
			case <-time.After(100 * time.Millisecond):
				unblock()
				t.Fatalf("Flush after interactive Fsync stalled waiting on inFlightCreates")
			}

			// Also verify repeat interactive Fsync with no new writes returns immediately.
			fsyncDone := make(chan error, 1)
			go func() {
				fsyncDone <- f.Fsync(ctx, true)
			}()
			select {
			case serr := <-fsyncDone:
				if serr != nil {
					t.Fatalf("repeat interactive Fsync failed: %v", serr)
				}
			case <-time.After(100 * time.Millisecond):
				unblock()
				t.Fatalf("repeat interactive Fsync stalled waiting on inFlightCreates")
			}

			// Release BatchCreate, close, drain, and verify remote data + clean staging dir.
			unblock()
			if err := f.Release(ctx); err != nil {
				t.Fatalf("release: %v", err)
			}
			if err := wb.Drain(ctx); err != nil {
				t.Fatalf("drain: %v", err)
			}
			if wb.StagedCount() != 0 {
				t.Fatalf("StagedCount after drain = %d, want 0", wb.StagedCount())
			}
			realIno := resolveBackendIno(wb, attr.Ino)
			got := make([]byte, len(payload))
			n, err := mem.ReadAt(ctx, realIno, 0, got)
			if err != nil || n != len(payload) || !bytes.Equal(got, payload) {
				t.Fatalf("remote payload = (%q, %d, %v), want %q", got[:n], n, err, payload)
			}
		})
	}

	t.Run("new_write_after_fsync_still_stages_newer_dirty_gen", func(t *testing.T) {
		ctx := context.Background()
		mem := inofs.NewMemFS()
		gated := newGatedBatchCreateFS(mem)
		cacheDir := t.TempDir()

		entered := make(chan struct{})
		release := make(chan struct{})
		var enterOnce, releaseOnce sync.Once
		unblock := func() { releaseOnce.Do(func() { close(release) }) }
		t.Cleanup(unblock)

		gated.onBatchCreate = func(ctx context.Context, items []inofs.BatchCreateItem) ([]inofs.BatchCreateResult, error) {
			enterOnce.Do(func() { close(entered) })
			<-release
			return mem.BatchCreate(ctx, items)
		}

		wb, err := New(gated, Config{
			Policy:              PolicyWriteBack,
			SyncMode:            SyncInteractive,
			LazyStaging:         false,
			Exclusive:           true,
			FlushInterval:       time.Hour,
			FlushDebounce:       time.Hour,
			StreamingChunkBytes: -1,
			CacheDir:            cacheDir,
			WriteCacheFreeRatio: -1,
		})
		if err != nil {
			t.Fatalf("new wb: %v", err)
		}
		if err := wb.Start(ctx); err != nil {
			t.Fatalf("start wb: %v", err)
		}
		t.Cleanup(func() {
			unblock()
			_ = wb.Stop(ctx)
		})

		attr, f, err := wb.Create(ctx, inofs.RootIno, "dirty-after-fsync.dat", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("create: %v", err)
		}
		if _, err := f.WriteAt(ctx, 0, []byte("v1-data")); err != nil {
			t.Fatalf("write1: %v", err)
		}
		if err := f.Fsync(ctx, false); err != nil {
			t.Fatalf("fsync1: %v", err)
		}
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for BatchCreate")
		}

		// Write newer bytes after Fsync while BatchCreate is in-flight;
		// Flush must NOT falsely fast-path return because dirtyGen advanced!
		if _, err := f.WriteAt(ctx, 0, []byte("v2-newer")); err != nil {
			t.Fatalf("write2: %v", err)
		}
		// Synchronously invoke Flush with a canceled context while BatchCreate
		// remains blocked: because dirtyGen > stagedDirtyGen, Flush must reach
		// waitCreate and return context.Canceled instead of taking the stale
		// fast path and returning nil.
		canceledCtx, cancel := context.WithCancel(ctx)
		cancel()
		if ferr := f.Flush(canceledCtx); !errors.Is(ferr, context.Canceled) {
			unblock()
			t.Fatalf("Flush(canceledCtx) after post-fsync write = %v, want context.Canceled", ferr)
		}

		unblock()
		if ferr := f.Flush(ctx); ferr != nil {
			t.Fatalf("Flush failed after unblocking BatchCreate: %v", ferr)
		}
		if err := f.Release(ctx); err != nil {
			t.Fatalf("release: %v", err)
		}
		if err := wb.Drain(ctx); err != nil {
			t.Fatalf("drain: %v", err)
		}
		realIno := resolveBackendIno(wb, attr.Ino)
		got := make([]byte, 8)
		n, err := mem.ReadAt(ctx, realIno, 0, got)
		if err != nil || n != 8 || string(got) != "v2-newer" {
			t.Fatalf("remote payload = (%q, %d, %v), want v2-newer", got[:n], n, err)
		}
	})
}
