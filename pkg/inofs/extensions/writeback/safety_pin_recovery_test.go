package writeback

import (
	"bytes"
	"context"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/inofs"
)

type pinningMockFS struct {
	inofs.BaseFS
	mem *inofs.MemFS

	mu            sync.Mutex
	pins          map[uint64]int
	pinCalls      int
	unpinCalls    int
	writeErr      error
	batchCreateCb func()
}

var (
	_ inofs.InodePinner    = (*pinningMockFS)(nil)
	_ inofs.NodeIDResolver = (*pinningMockFS)(nil)
	_ inofs.BatchWriter    = (*pinningMockFS)(nil)
	_ inofs.BatchCreator   = (*pinningMockFS)(nil)
)

func newPinningMockFS() *pinningMockFS {
	mem := inofs.NewMemFS()
	return &pinningMockFS{
		BaseFS: inofs.BaseFS{Inner: mem},
		mem:    mem,
		pins:   make(map[uint64]int),
	}
}

func (p *pinningMockFS) PinIno(ino uint64) {
	p.mu.Lock()
	p.pins[ino]++
	p.pinCalls++
	p.mu.Unlock()
}

func (p *pinningMockFS) UnpinIno(ino uint64) {
	p.mu.Lock()
	p.pins[ino]--
	if p.pins[ino] == 0 {
		delete(p.pins, ino)
	}
	p.unpinCalls++
	p.mu.Unlock()
}

func (p *pinningMockFS) pinCount(ino uint64) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.pins[ino]
}

func (p *pinningMockFS) totalPinned() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.pins)
}

func (p *pinningMockFS) setWriteErr(err error) {
	p.mu.Lock()
	p.writeErr = err
	p.mu.Unlock()
}

func (p *pinningMockFS) ResolveNodeID(ino uint64) (string, bool) {
	return p.mem.ResolveNodeID(ino)
}

func (p *pinningMockFS) InternNodeID(ctx context.Context, nodeID string) (uint64, error) {
	return p.mem.InternNodeID(ctx, nodeID)
}

func (p *pinningMockFS) WriteAt(ctx context.Context, ino uint64, off int64, data []byte) (int, error) {
	p.mu.Lock()
	err := p.writeErr
	p.mu.Unlock()
	if err != nil {
		return 0, err
	}
	return p.mem.WriteAt(ctx, ino, off, data)
}

func (p *pinningMockFS) WriteSegments(ctx context.Context, ino uint64, segments []inofs.WriteSegment, expectedSize *int64) (inofs.Attr, error) {
	p.mu.Lock()
	err := p.writeErr
	p.mu.Unlock()
	if err != nil {
		return inofs.Attr{}, err
	}
	return p.mem.WriteSegments(ctx, ino, segments, expectedSize)
}

func (p *pinningMockFS) BatchCreate(ctx context.Context, items []inofs.BatchCreateItem) ([]inofs.BatchCreateResult, error) {
	p.mu.Lock()
	cb := p.batchCreateCb
	p.mu.Unlock()
	if cb != nil {
		cb()
	}
	return p.mem.BatchCreate(ctx, items)
}

func TestWritebackInodePinningLifecycleAndStalePreservesDirtyAndWAL(t *testing.T) {
	ctx := context.Background()
	mock := newPinningMockFS()
	cacheDir := t.TempDir()

	wb, err := New(mock, Config{
		Policy:              PolicyWriteBack,
		Exclusive:           true,
		FlushInterval:       time.Hour,
		FlushDebounce:       time.Hour,
		CacheDir:            cacheDir,
		WriteCacheFreeRatio: -1,
	})
	if err != nil {
		t.Fatalf("new wb: %v", err)
	}
	if err := wb.Start(ctx); err != nil {
		t.Fatalf("start wb: %v", err)
	}

	// 1. Seed a real file directly on inner FS; verify not pinned yet.
	seedAttr, seedF, err := mock.mem.Create(ctx, inofs.RootIno, "pinned.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("seed create: %v", err)
	}
	_ = seedF.Release(ctx)
	if mock.pinCount(seedAttr.Ino) != 0 {
		t.Fatalf("unopened clean file pin count = %d, want 0", mock.pinCount(seedAttr.Ino))
	}

	// Open pins the inode.
	f, err := wb.Open(ctx, seedAttr.Ino, uint32(os.O_RDWR))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if mock.pinCount(seedAttr.Ino) != 1 {
		t.Fatalf("open file pin count = %d, want 1", mock.pinCount(seedAttr.Ino))
	}

	// Dirty write + Flush (WAL staged) + Release: inode MUST stay pinned while dirty buffer remains.
	payload := []byte("dirty-must-stay-pinned")
	if _, err := f.WriteAt(ctx, 0, payload); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := f.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if err := f.Release(ctx); err != nil {
		t.Fatalf("release: %v", err)
	}
	if mock.pinCount(seedAttr.Ino) != 1 {
		t.Fatalf("dirty closed file pin count = %d, want 1", mock.pinCount(seedAttr.Ino))
	}
	if !wb.HasLocalStage(seedAttr.Ino) || wb.StagedCount() != 1 {
		t.Fatalf("expected 1 staged WAL before flush, has=%v count=%d", wb.HasLocalStage(seedAttr.Ino), wb.StagedCount())
	}

	// 2. Inject ErrStale on remote write: flush MUST preserve dirty buffer, WAL, and pin, and return ErrStale.
	mock.setWriteErr(inofs.ErrStale)
	if err := wb.Drain(ctx); !errors.Is(err, inofs.ErrStale) {
		t.Fatalf("drain with ErrStale = %v, want ErrStale", err)
	}
	if !wb.HasLocalStage(seedAttr.Ino) || wb.StagedCount() != 1 {
		t.Fatalf("ErrStale must preserve WAL: has=%v staged=%d", wb.HasLocalStage(seedAttr.Ino), wb.StagedCount())
	}
	if mock.pinCount(seedAttr.Ino) != 1 {
		t.Fatalf("ErrStale must keep inode pinned: got %d, want 1", mock.pinCount(seedAttr.Ino))
	}
	gotBuf := make([]byte, len(payload))
	n, err := wb.ReadAt(ctx, seedAttr.Ino, 0, gotBuf)
	if err != nil || n != len(payload) || !bytes.Equal(gotBuf, payload) {
		t.Fatalf("ErrStale must preserve dirty buffer: n=%d got=%q err=%v", n, gotBuf[:n], err)
	}

	// Clearing ErrStale allows Drain to succeed, remove WAL, and unpin cleanly.
	mock.setWriteErr(nil)
	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("drain after clearing ErrStale: %v", err)
	}
	if wb.StagedCount() != 0 {
		t.Fatalf("staged count after clean drain = %d, want 0", wb.StagedCount())
	}
	if mock.pinCount(seedAttr.Ino) != 0 {
		t.Fatalf("clean closed file pin count = %d, want 0", mock.pinCount(seedAttr.Ino))
	}
	raw, _ := mock.mem.BatchRead(ctx, []uint64{seedAttr.Ino})
	if !bytes.Equal(raw[seedAttr.Ino], payload) {
		t.Fatalf("remote payload = %q, want %q", raw[seedAttr.Ino], payload)
	}

	// 3. Confirmed remote deletion (ErrNotFound) drops dirty buffer, WAL, and pin.
	if _, err := wb.WriteAt(ctx, seedAttr.Ino, 0, []byte("to-be-dropped")); err != nil {
		t.Fatalf("write before notfound: %v", err)
	}
	if err := wb.Flush(ctx, seedAttr.Ino); err != nil {
		t.Fatalf("flush before notfound: %v", err)
	}
	if mock.pinCount(seedAttr.Ino) != 1 || wb.StagedCount() != 1 {
		t.Fatalf("expected pinned dirty file with WAL: pin=%d staged=%d", mock.pinCount(seedAttr.Ino), wb.StagedCount())
	}
	mock.setWriteErr(inofs.ErrNotFound)
	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("drain on ErrNotFound = %v, want nil", err)
	}
	mock.setWriteErr(nil)
	if wb.StagedCount() != 0 || mock.pinCount(seedAttr.Ino) != 0 {
		t.Fatalf("ErrNotFound should drop WAL and unpin: staged=%d pin=%d", wb.StagedCount(), mock.pinCount(seedAttr.Ino))
	}

	// 4. Deferred tempIno is never pinned until materialized; once materialized with pending data, realIno is pinned until flushed + released.
	tempAttr, tempF, err := wb.Create(ctx, inofs.RootIno, "deferred-pin.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("deferred create: %v", err)
	}
	if !IsTempIno(tempAttr.Ino) {
		t.Fatalf("expected tempIno, got %d", tempAttr.Ino)
	}
	if _, err := tempF.WriteAt(ctx, 4096, []byte("sparse")); err != nil {
		t.Fatalf("sparse write: %v", err)
	}
	if mock.totalPinned() != 0 {
		t.Fatalf("tempIno must not be pinned before materialization: totalPinned=%d", mock.totalPinned())
	}
	if err := wb.materializeTempIno(ctx, tempAttr.Ino, 0); err != nil {
		t.Fatalf("materialize: %v", err)
	}
	realAttr, err := mock.mem.Lookup(ctx, inofs.RootIno, "deferred-pin.txt")
	if err != nil {
		t.Fatalf("lookup materialized: %v", err)
	}
	if mock.pinCount(realAttr.Ino) != 1 {
		t.Fatalf("materialized dirty+open realIno pin count = %d, want 1", mock.pinCount(realAttr.Ino))
	}
	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("drain while still open: %v", err)
	}
	if mock.pinCount(realAttr.Ino) != 1 {
		t.Fatalf("open handle must keep realIno pinned after drain: got %d, want 1", mock.pinCount(realAttr.Ino))
	}
	if err := tempF.Release(ctx); err != nil {
		t.Fatalf("release tempF: %v", err)
	}
	if mock.pinCount(realAttr.Ino) != 0 || mock.totalPinned() != 0 {
		t.Fatalf("after release and drain expected 0 pins, got pin=%d total=%d", mock.pinCount(realAttr.Ino), mock.totalPinned())
	}

	// 5. Stop unpins any remaining pinned inodes even when an open handle was never released.
	leakedF, err := wb.Open(ctx, realAttr.Ino, uint32(os.O_RDONLY))
	if err != nil {
		t.Fatalf("open leaked handle: %v", err)
	}
	if mock.pinCount(realAttr.Ino) != 1 {
		t.Fatalf("expected pin count 1 before Stop, got %d", mock.pinCount(realAttr.Ino))
	}
	if err := wb.Stop(ctx); err != nil {
		t.Fatalf("stop: %v", err)
	}
	if mock.totalPinned() != 0 {
		t.Fatalf("Stop leaked %d pinned inodes", mock.totalPinned())
	}
	// Late release after Stop must not underflow/double-unpin.
	_ = leakedF.Release(ctx)
	if mock.pinCount(realAttr.Ino) != 0 {
		t.Fatalf("late release after Stop corrupted pin count: got %d, want 0", mock.pinCount(realAttr.Ino))
	}
}

func TestCrashRecoveryCreateConflictPreservesExistingAndWAL(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	cacheDir := t.TempDir()

	// Stage one exclusive deferred create, one non-exclusive deferred create, and one clean create.
	wb1, err := New(mem, Config{
		Policy:              PolicyWriteBack,
		Exclusive:           true,
		FlushInterval:       time.Hour,
		FlushDebounce:       time.Hour,
		CacheDir:            cacheDir,
		WriteCacheFreeRatio: -1,
	})
	if err != nil {
		t.Fatalf("new wb1: %v", err)
	}
	if err := wb1.Start(ctx); err != nil {
		t.Fatalf("start wb1: %v", err)
	}

	stageDeferred := func(name string, flags uint32, body string) {
		t.Helper()
		attr, f, err := wb1.Create(ctx, inofs.RootIno, name, 0o644, flags)
		if err != nil {
			t.Fatalf("create %s: %v", name, err)
		}
		if !IsTempIno(attr.Ino) {
			t.Fatalf("expected deferred temp inode for %s, got %d", name, attr.Ino)
		}
		if _, err := f.WriteAt(ctx, 0, []byte(body)); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
		if err := f.Flush(ctx); err != nil {
			t.Fatalf("flush %s: %v", name, err)
		}
		_ = f.Release(ctx)
	}

	stageDeferred("excl-conflict.txt", uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL), "crash-excl-data")
	stageDeferred("nonexcl-conflict.txt", uint32(os.O_RDWR|os.O_CREATE), "crash-nonexcl-data")
	stageDeferred("clean.txt", uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL), "clean-recovered-data")

	// Simulate another writer creating both conflicting files remotely before crash recovery.
	seedRemote := func(name, body string) {
		t.Helper()
		_, f, err := mem.Create(ctx, inofs.RootIno, name, 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if err != nil {
			t.Fatalf("seed remote %s: %v", name, err)
		}
		if _, err := f.WriteAt(ctx, 0, []byte(body)); err != nil {
			t.Fatalf("write remote %s: %v", name, err)
		}
		_ = f.Release(ctx)
	}
	seedRemote("excl-conflict.txt", "other-writer-excl")
	seedRemote("nonexcl-conflict.txt", "other-writer-nonexcl")

	// Simulate kill -9 without Drain.
	wb1.bgCancel()
	wb1.bgWG.Wait()

	wb2, err := New(mem, Config{
		Policy:              PolicyWriteBack,
		Exclusive:           true,
		CacheDir:            cacheDir,
		WriteCacheFreeRatio: -1,
	})
	if err != nil {
		t.Fatalf("new wb2: %v", err)
	}
	recErr := wb2.Start(ctx)
	t.Cleanup(func() { _ = wb2.Stop(ctx) })

	if !errors.Is(recErr, ErrRecoveryConflict) {
		t.Fatalf("Recover err = %v, want ErrRecoveryConflict", recErr)
	}
	if !errors.Is(recErr, inofs.ErrExist) {
		t.Fatalf("Recover err = %v, want wrapped inofs.ErrExist", recErr)
	}
	rs := wb2.RecoverStats()
	if rs.RecoveredCreates != 1 || rs.FailedFiles != 2 || wb2.StagedCount() != 2 {
		t.Fatalf("unexpected recovery stats: %+v staged=%d", rs, wb2.StagedCount())
	}

	checkContent := func(name, want string) {
		t.Helper()
		a, err := mem.Lookup(ctx, inofs.RootIno, name)
		if err != nil {
			t.Fatalf("lookup %s: %v", name, err)
		}
		raw, _ := mem.BatchRead(ctx, []uint64{a.Ino})
		if string(raw[a.Ino]) != want {
			t.Fatalf("%s content = %q, want %q", name, raw[a.Ino], want)
		}
	}
	checkContent("clean.txt", "clean-recovered-data")
	checkContent("excl-conflict.txt", "other-writer-excl")
	checkContent("nonexcl-conflict.txt", "other-writer-nonexcl")
}

func TestCrashRecoverySparseDeferredWriteFlushReleaseRename(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	cacheDir := t.TempDir()

	wb1, err := New(mem, Config{
		Policy:              PolicyWriteBack,
		Exclusive:           true,
		FlushInterval:       time.Hour,
		FlushDebounce:       time.Hour,
		CacheDir:            cacheDir,
		WriteCacheFreeRatio: -1,
	})
	if err != nil {
		t.Fatalf("new wb1: %v", err)
	}
	if err := wb1.Start(ctx); err != nil {
		t.Fatalf("start wb1: %v", err)
	}

	// Deferred create -> sparse write (cannot inline in BatchCreate) -> Flush -> Release -> Rename.
	attr, f, err := wb1.Create(ctx, inofs.RootIno, "draft", 0o640, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("create draft: %v", err)
	}
	if !IsTempIno(attr.Ino) {
		t.Fatalf("expected temp inode for draft, got %d", attr.Ino)
	}
	const sparseOff = 4096
	payload := []byte("sparse-payload-survives-rename-and-crash")
	if _, err := f.WriteAt(ctx, sparseOff, payload); err != nil {
		t.Fatalf("sparse write: %v", err)
	}
	if err := f.Flush(ctx); err != nil {
		t.Fatalf("flush draft: %v", err)
	}
	if wb1.StagedCount() != 1 {
		t.Fatalf("staged count after flush = %d, want 1", wb1.StagedCount())
	}
	if err := f.Release(ctx); err != nil {
		t.Fatalf("release draft: %v", err)
	}

	// Rename materializes draft -> realIno, rewrites WAL stageKindCreate -> stageKindNode, then renames to final.
	if err := wb1.Rename(ctx, inofs.RootIno, "draft", inofs.RootIno, "final", 0); err != nil {
		t.Fatalf("rename draft -> final: %v", err)
	}
	if wb1.StagedCount() != 1 {
		t.Fatalf("expected 1 rewritten stageKindNode WAL on disk, got %d", wb1.StagedCount())
	}

	// Simulate crash before background upload of the sparse buffer runs.
	wb1.bgCancel()
	wb1.bgWG.Wait()

	// Verify pre-recovery remote state: draft absent, final exists and is still empty.
	if _, err := mem.Lookup(ctx, inofs.RootIno, "draft"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("expected draft absent before recovery, got err=%v", err)
	}
	preFinal, err := mem.Lookup(ctx, inofs.RootIno, "final")
	if err != nil {
		t.Fatalf("lookup final before recovery: %v", err)
	}
	if preFinal.Size != 0 {
		t.Fatalf("expected final empty before recovery, got size=%d", preFinal.Size)
	}

	// Restart fresh WritebackFS on the same CacheDir + MemFS.
	wb2, err := New(mem, Config{
		Policy:              PolicyWriteBack,
		Exclusive:           true,
		CacheDir:            cacheDir,
		WriteCacheFreeRatio: -1,
	})
	if err != nil {
		t.Fatalf("new wb2: %v", err)
	}
	if err := wb2.Start(ctx); err != nil {
		t.Fatalf("start wb2 (recovery): %v", err)
	}
	t.Cleanup(func() { _ = wb2.Stop(ctx) })

	rs := wb2.RecoverStats()
	if rs.RecoveredNodes != 1 || rs.RecoveredCreates != 0 || rs.FailedFiles != 0 || wb2.StagedCount() != 0 {
		t.Fatalf("unexpected recovery stats: %+v staged=%d", rs, wb2.StagedCount())
	}

	// draft MUST NOT be recreated.
	if _, err := mem.Lookup(ctx, inofs.RootIno, "draft"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("recovery recreated stale draft: err=%v", err)
	}

	// final MUST have the sparse payload at offset 4096 with leading zeros.
	postFinal, err := mem.Lookup(ctx, inofs.RootIno, "final")
	if err != nil {
		t.Fatalf("lookup final after recovery: %v", err)
	}
	want := make([]byte, sparseOff+len(payload))
	copy(want[sparseOff:], payload)
	raw, _ := mem.BatchRead(ctx, []uint64{postFinal.Ino})
	if !bytes.Equal(raw[postFinal.Ino], want) {
		t.Fatalf("final content mismatch: got len=%d want len=%d", len(raw[postFinal.Ino]), len(want))
	}
}

func TestCrashRecoverySparseDeferredWriteMaterializeUnlinkDoesNotResurrect(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	cacheDir := t.TempDir()

	wb1, err := New(mem, Config{
		Policy:              PolicyWriteBack,
		Exclusive:           true,
		FlushInterval:       time.Hour,
		FlushDebounce:       time.Hour,
		CacheDir:            cacheDir,
		WriteCacheFreeRatio: -1,
	})
	if err != nil {
		t.Fatalf("new wb1: %v", err)
	}
	if err := wb1.Start(ctx); err != nil {
		t.Fatalf("start wb1: %v", err)
	}

	attr, f, err := wb1.Create(ctx, inofs.RootIno, "ephemeral", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := f.WriteAt(ctx, 4096, []byte("do-not-resurrect")); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := f.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}
	_ = f.Release(ctx)

	// Materialize (rewriting stageKindCreate -> stageKindNode), then Unlink before data upload, then crash.
	if err := wb1.materializeTempIno(ctx, attr.Ino, 0); err != nil {
		t.Fatalf("materialize: %v", err)
	}
	if err := wb1.Unlink(ctx, inofs.RootIno, "ephemeral"); err != nil {
		t.Fatalf("unlink: %v", err)
	}

	wb1.bgCancel()
	wb1.bgWG.Wait()

	wb2, err := New(mem, Config{
		Policy:              PolicyWriteBack,
		Exclusive:           true,
		CacheDir:            cacheDir,
		WriteCacheFreeRatio: -1,
	})
	if err != nil {
		t.Fatalf("new wb2: %v", err)
	}
	if err := wb2.Start(ctx); err != nil {
		t.Fatalf("start wb2: %v", err)
	}
	t.Cleanup(func() { _ = wb2.Stop(ctx) })

	if rs := wb2.RecoverStats(); rs.StaleRemoved != 1 || rs.RecoveredCreates != 0 || wb2.StagedCount() != 0 {
		t.Fatalf("unexpected recovery stats after unlink: %+v staged=%d", rs, wb2.StagedCount())
	}
	if _, err := mem.Lookup(ctx, inofs.RootIno, "ephemeral"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("unlinked file was resurrected by recovery: err=%v", err)
	}
}

func TestPersistStageConcurrentMaterializationRewritesToNodeWAL(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	cacheDir := t.TempDir()

	wb1, err := New(mem, Config{
		Policy:              PolicyWriteBack,
		Exclusive:           true,
		FlushInterval:       time.Hour,
		FlushDebounce:       time.Hour,
		CacheDir:            cacheDir,
		WriteCacheFreeRatio: -1,
	})
	if err != nil {
		t.Fatalf("new wb1: %v", err)
	}
	if err := wb1.Start(ctx); err != nil {
		t.Fatalf("start wb1: %v", err)
	}

	attr, f, err := wb1.Create(ctx, inofs.RootIno, "race-draft", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := f.WriteAt(ctx, 4096, []byte("raced-sparse-data")); err != nil {
		t.Fatalf("write: %v", err)
	}

	// Hook stageStore.syncDirFn to materialize the temp inode right while persistStream
	// is committing the initial stageKindCreate WAL (simulating materialization while w.mu is unlocked).
	origSyncDir := wb1.stage.syncDirFn
	var hooked atomic.Bool
	wb1.stage.syncDirFn = func(dir string) error {
		if hooked.CompareAndSwap(false, true) {
			if err := wb1.materializeTempIno(ctx, attr.Ino, 0); err != nil {
				return err
			}
		}
		return origSyncDir(dir)
	}

	// Flush must detect snapIsTemp && !stillTemp, discard the stale stageKindCreate WAL,
	// and retry to persist a stageKindNode WAL keyed by the real persistent NodeID.
	if err := f.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}
	_ = f.Release(ctx)

	wb1.mu.Lock()
	realIno := wb1.resolveInoLocked(attr.Ino)
	buf := wb1.inodes[realIno]
	stagedIsTemp := buf != nil && buf.stagedIsTemp
	stagedOnDisk := buf != nil && buf.stagedOnDisk
	wb1.mu.Unlock()
	if !stagedOnDisk || stagedIsTemp {
		t.Fatalf("expected stageKindNode WAL installed, got stagedOnDisk=%v stagedIsTemp=%v", stagedOnDisk, stagedIsTemp)
	}
	if wb1.StagedCount() != 1 {
		t.Fatalf("expected exactly 1 WAL file (stale create WAL discarded), got %d", wb1.StagedCount())
	}

	// Rename then crash; recovery must populate the renamed file and never recreate race-draft.
	if err := wb1.Rename(ctx, inofs.RootIno, "race-draft", inofs.RootIno, "race-final", 0); err != nil {
		t.Fatalf("rename: %v", err)
	}
	wb1.bgCancel()
	wb1.bgWG.Wait()

	wb2, err := New(mem, Config{
		Policy:              PolicyWriteBack,
		Exclusive:           true,
		CacheDir:            cacheDir,
		WriteCacheFreeRatio: -1,
	})
	if err != nil {
		t.Fatalf("new wb2: %v", err)
	}
	if err := wb2.Start(ctx); err != nil {
		t.Fatalf("start wb2: %v", err)
	}
	t.Cleanup(func() { _ = wb2.Stop(ctx) })

	if rs := wb2.RecoverStats(); rs.RecoveredNodes != 1 || rs.RecoveredCreates != 0 || wb2.StagedCount() != 0 {
		t.Fatalf("unexpected recovery stats: %+v staged=%d", rs, wb2.StagedCount())
	}
	if _, err := mem.Lookup(ctx, inofs.RootIno, "race-draft"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("stale race-draft was recreated: err=%v", err)
	}
	finalAttr, err := mem.Lookup(ctx, inofs.RootIno, "race-final")
	if err != nil {
		t.Fatalf("lookup race-final: %v", err)
	}
	want := make([]byte, 4096+len("raced-sparse-data"))
	copy(want[4096:], "raced-sparse-data")
	raw, _ := mem.BatchRead(ctx, []uint64{finalAttr.Ino})
	if !bytes.Equal(raw[finalAttr.Ino], want) {
		t.Fatalf("race-final content mismatch: got len=%d want len=%d", len(raw[finalAttr.Ino]), len(want))
	}
}
