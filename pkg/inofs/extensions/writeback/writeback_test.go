package writeback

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

type spyFS struct {
	inofs.BaseFS
	mem *inofs.MemFS

	writeAts       atomic.Int64
	writeSegs      atomic.Int64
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

func TestDirtyIntervalsCoalesceAndRestore(t *testing.T) {
	var d DirtyIntervals
	if delta := d.Insert(0, []byte("aaaa")); delta != 4 {
		t.Fatalf("delta = %d, want 4", delta)
	}
	if delta := d.Insert(4, []byte("bbbb")); delta != 4 {
		t.Fatalf("delta = %d, want 4", delta)
	}
	if delta := d.Insert(2, []byte("XX")); delta != 0 {
		t.Fatalf("in-place delta = %d, want 0", delta)
	}
	if !d.CoversRange(0, 8) {
		t.Fatalf("expected [0..8) covered")
	}
	buf := make([]byte, 8)
	d.OverlayInto(0, buf)
	if string(buf) != "aaXXbbbb" {
		t.Fatalf("overlay = %q, want aaXXbbbb", buf)
	}

	// Truncate and punch hole.
	if freed := d.Truncate(6); freed != 2 {
		t.Fatalf("truncate freed = %d, want 2", freed)
	}
	if freed := d.PunchRange(1, 3); freed != 2 {
		t.Fatalf("punch freed = %d, want 2", freed)
	}
	if d.DirtyBytes() != 4 {
		t.Fatalf("dirtyBytes = %d, want 4", d.DirtyBytes())
	}

	// RestoreUnder keeps newer foreground writes over rolled-back older writes.
	var older DirtyIntervals
	older.Insert(0, []byte("012345"))
	var newer DirtyIntervals
	newer.Insert(2, []byte("ZZ"))
	newer.RestoreUnder(&older)
	out := make([]byte, 6)
	newer.OverlayInto(0, out)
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
	raw, _ := strictSpy.mem.BatchRead(ctx, []uint64{attr.Ino})
	if string(raw[attr.Ino]) != "durable" {
		t.Fatalf("strict fsync did not commit remotely: %q", raw[attr.Ino])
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
	raw2, _ := interSpy.mem.BatchRead(ctx, []uint64{iattr.Ino})
	if string(raw2[iattr.Ino]) != "staged-payload" {
		t.Fatalf("remote payload after drain = %q, want staged-payload", raw2[iattr.Ino])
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
