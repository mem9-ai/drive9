package writeback

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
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

	// 3. Spurious ErrNotFound while remote inode still exists MUST preserve dirty buffer, WAL, and pin;
	// only confirmed remote deletion (GetAttr also ErrNotFound) drops dirty buffer, WAL, and pin.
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
	if err := wb.Drain(ctx); !errors.Is(err, inofs.ErrStale) {
		t.Fatalf("drain on spurious ErrNotFound while live = %v, want ErrStale", err)
	}
	if wb.StagedCount() != 1 || mock.pinCount(seedAttr.Ino) != 1 {
		t.Fatalf("spurious ErrNotFound while live must preserve WAL and pin: staged=%d pin=%d", wb.StagedCount(), mock.pinCount(seedAttr.Ino))
	}
	if err := mock.mem.Unlink(ctx, inofs.RootIno, "pinned.txt"); err != nil {
		t.Fatalf("unlink pinned.txt: %v", err)
	}
	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("drain on confirmed remote deletion = %v, want nil", err)
	}
	mock.setWriteErr(nil)
	if wb.StagedCount() != 0 || mock.pinCount(seedAttr.Ino) != 0 {
		t.Fatalf("confirmed ErrNotFound should drop WAL and unpin: staged=%d pin=%d", wb.StagedCount(), mock.pinCount(seedAttr.Ino))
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

	// Restart fresh FS on the same CacheDir + MemFS.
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

	// In exclusive writeback mode, async unlink either completed before crash or
	// replaced the superseded data WAL with a stageKindUnlink WAL replayed on recovery.
	if rs := wb2.RecoverStats(); rs.RecoveredCreates != 0 || rs.RecoveredNodes != 0 || rs.FailedFiles != 0 || rs.CorruptFiles != 0 || rs.RecoveredUnlinks+rs.StaleRemoved > 1 || wb2.StagedCount() != 0 {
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

/* WAL v2 Strict CAS, Checkpointing, and External Pin Inheritance Tests */

type casRecord struct {
	op   string
	opts inofs.WriteCASOptions
	ok   bool
}

type casMockFS struct {
	inofs.BaseFS
	mem *inofs.MemFS

	mu            sync.Mutex
	storageTypes  map[uint64]string
	committedKeys map[string]inofs.Attr
	calls         []casRecord
	onWriteSegs   func(ctx context.Context, ino uint64, segments []inofs.WriteSegment, expectedSize *int64) error
	onSetAttr     func(ctx context.Context, ino uint64, req inofs.SetAttrRequest) error
	writeSegCount atomic.Int64
	setAttrCount  atomic.Int64
}

var (
	_ inofs.NodeIDResolver = (*casMockFS)(nil)
	_ inofs.BatchWriter    = (*casMockFS)(nil)
	_ inofs.BatchCreator   = (*casMockFS)(nil)
)

func newCASMockFS() *casMockFS {
	mem := inofs.NewMemFS()
	return &casMockFS{
		BaseFS:        inofs.BaseFS{Inner: mem},
		mem:           mem,
		storageTypes:  make(map[uint64]string),
		committedKeys: make(map[string]inofs.Attr),
	}
}

func (c *casMockFS) setStorageType(ino uint64, st string) {
	c.mu.Lock()
	c.storageTypes[ino] = st
	c.mu.Unlock()
}

func (c *casMockFS) ResolveNodeID(ino uint64) (string, bool) {
	return c.mem.ResolveNodeID(ino)
}

func (c *casMockFS) InternNodeID(ctx context.Context, nodeID string) (uint64, error) {
	return c.mem.InternNodeID(ctx, nodeID)
}

func (c *casMockFS) GetAttr(ctx context.Context, ino uint64) (inofs.Attr, error) {
	attr, err := c.mem.GetAttr(ctx, ino)
	if err != nil {
		return inofs.Attr{}, err
	}
	c.mu.Lock()
	if st, ok := c.storageTypes[ino]; ok {
		attr.StorageType = st
	}
	c.mu.Unlock()
	return attr, nil
}

func (c *casMockFS) SetAttr(ctx context.Context, ino uint64, req inofs.SetAttrRequest) (inofs.Attr, error) {
	c.setAttrCount.Add(1)
	opts, hasOpts := inofs.WriteCASFrom(ctx)
	c.mu.Lock()
	c.calls = append(c.calls, casRecord{op: "SetAttr", opts: opts, ok: hasOpts})
	cb := c.onSetAttr
	c.mu.Unlock()
	if cb != nil {
		if err := cb(ctx, ino, req); err != nil {
			return inofs.Attr{}, err
		}
	}
	if hasOpts && opts.Strict && opts.ExpectedRevision > 0 && req.ExpectedRevision == 0 {
		req.ExpectedRevision = opts.ExpectedRevision
	}
	attr, err := c.mem.SetAttr(ctx, ino, req)
	if err != nil {
		return inofs.Attr{}, err
	}
	c.mu.Lock()
	if st, ok := c.storageTypes[ino]; ok {
		attr.StorageType = st
	}
	c.mu.Unlock()
	return attr, nil
}

func (c *casMockFS) WriteSegments(ctx context.Context, ino uint64, segments []inofs.WriteSegment, expectedSize *int64) (inofs.Attr, error) {
	c.writeSegCount.Add(1)
	opts, hasOpts := inofs.WriteCASFrom(ctx)
	c.mu.Lock()
	c.calls = append(c.calls, casRecord{op: "WriteSegments", opts: opts, ok: hasOpts})
	cb := c.onWriteSegs
	if hasOpts && opts.IdempotencyKey != "" {
		if prev, done := c.committedKeys[opts.IdempotencyKey]; done {
			c.mu.Unlock()
			return prev, nil
		}
	}
	c.mu.Unlock()

	if cb != nil {
		if err := cb(ctx, ino, segments, expectedSize); err != nil {
			return inofs.Attr{}, err
		}
	}
	if hasOpts && opts.Strict && opts.ExpectedRevision > 0 {
		cur, gerr := c.mem.GetAttr(ctx, ino)
		if gerr != nil {
			return inofs.Attr{}, gerr
		}
		if cur.Revision != opts.ExpectedRevision {
			return inofs.Attr{}, inofs.ErrConflictRevision
		}
	}
	attr, err := c.mem.WriteSegments(ctx, ino, segments, expectedSize)
	if err != nil {
		return inofs.Attr{}, err
	}
	c.mu.Lock()
	if st, ok := c.storageTypes[ino]; ok {
		attr.StorageType = st
	}
	if hasOpts && opts.IdempotencyKey != "" {
		c.committedKeys[opts.IdempotencyKey] = attr
	}
	c.mu.Unlock()
	return attr, nil
}

func (c *casMockFS) BatchCreate(ctx context.Context, items []inofs.BatchCreateItem) ([]inofs.BatchCreateResult, error) {
	return c.mem.BatchCreate(ctx, items)
}

func (c *casMockFS) recordedCalls() []casRecord {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]casRecord, len(c.calls))
	copy(out, c.calls)
	return out
}

func writeLegacyV1WAL(t *testing.T, stageDir, name string, meta stageRecordMeta, segs []inofs.WriteSegment) {
	t.Helper()
	if err := os.MkdirAll(stageDir, 0o755); err != nil {
		t.Fatalf("mkdir staging: %v", err)
	}
	var payload bytes.Buffer
	var hdr [walHeaderBytes]byte
	copy(hdr[0:8], walMagic[:])
	binary.LittleEndian.PutUint16(hdr[12:14], 1) // legacy version 1
	hdr[14] = meta.Kind
	hdr[15] = 0

	switch meta.Kind {
	case stageKindNode:
		_ = writeString(&payload, meta.NodeID)
		var fixed [56]byte
		binary.LittleEndian.PutUint64(fixed[0:8], uint64(meta.LogicalSize))
		binary.LittleEndian.PutUint32(fixed[8:12], meta.Flags)
		binary.LittleEndian.PutUint64(fixed[12:20], uint64(meta.TruncateSize))
		binary.LittleEndian.PutUint32(fixed[20:24], meta.Mode)
		binary.LittleEndian.PutUint32(fixed[24:28], meta.UID)
		binary.LittleEndian.PutUint32(fixed[28:32], meta.GID)
		binary.LittleEndian.PutUint64(fixed[32:40], uint64(meta.Atime.UnixNano()))
		binary.LittleEndian.PutUint64(fixed[40:48], uint64(meta.Mtime.UnixNano()))
		binary.LittleEndian.PutUint64(fixed[48:56], uint64(meta.Ctime.UnixNano()))
		payload.Write(fixed[:])
	case stageKindCreate:
		_ = writeString(&payload, meta.ParentNodeID)
		_ = writeString(&payload, meta.Name)
		var fixed [48]byte
		binary.LittleEndian.PutUint32(fixed[0:4], meta.Flags)
		binary.LittleEndian.PutUint32(fixed[4:8], meta.Mode)
		binary.LittleEndian.PutUint32(fixed[8:12], meta.UID)
		binary.LittleEndian.PutUint32(fixed[12:16], meta.GID)
		binary.LittleEndian.PutUint64(fixed[16:24], uint64(meta.LogicalSize))
		binary.LittleEndian.PutUint64(fixed[24:32], uint64(meta.Atime.UnixNano()))
		binary.LittleEndian.PutUint64(fixed[32:40], uint64(meta.Mtime.UnixNano()))
		binary.LittleEndian.PutUint64(fixed[40:48], uint64(meta.Ctime.UnixNano()))
		payload.Write(fixed[:])
	default:
		t.Fatalf("unexpected kind %d", meta.Kind)
	}
	_ = writeUint32(&payload, uint32(len(segs)))
	var segHdr [12]byte
	for _, s := range segs {
		binary.LittleEndian.PutUint64(segHdr[0:8], uint64(s.Offset))
		binary.LittleEndian.PutUint32(segHdr[8:12], uint32(len(s.Data)))
		payload.Write(segHdr[:])
		payload.Write(s.Data)
	}

	hasher := crc32.NewIEEE()
	_, _ = hasher.Write(hdr[12:16])
	_, _ = hasher.Write(payload.Bytes())
	binary.LittleEndian.PutUint32(hdr[8:12], hasher.Sum32())

	var full bytes.Buffer
	full.Write(hdr[:])
	full.Write(payload.Bytes())
	if err := os.WriteFile(filepath.Join(stageDir, name), full.Bytes(), 0o600); err != nil {
		t.Fatalf("write v1 WAL: %v", err)
	}
}

func TestRecoverSameNodeRevisionConflictPreservesNewerData(t *testing.T) {
	ctx := context.Background()

	t.Run("pre_upload_wal_conflict", func(t *testing.T) {
		mem := inofs.NewMemFS()
		cacheDir := t.TempDir()

		seedAttr, seedF, err := mem.Create(ctx, inofs.RootIno, "same-node.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("seed create: %v", err)
		}
		if _, err := seedF.WriteAt(ctx, 0, []byte("v1")); err != nil {
			t.Fatalf("seed write: %v", err)
		}
		_ = seedF.Release(ctx)
		v1Attr, _ := mem.GetAttr(ctx, seedAttr.Ino)

		wb1, err := New(mem, Config{
			Policy:              PolicyWriteBack,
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

		if _, err := wb1.WriteAt(ctx, seedAttr.Ino, 0, []byte("staleA")); err != nil {
			t.Fatalf("wb1 write: %v", err)
		}
		if err := wb1.Flush(ctx, seedAttr.Ino); err != nil {
			t.Fatalf("wb1 flush: %v", err)
		}
		if wb1.StagedCount() != 1 {
			t.Fatalf("expected 1 staged WAL, got %d", wb1.StagedCount())
		}

		// Verify WAL v2 captured BaseRevision and OpID.
		walFiles, _, err := wb1.stage.scanForRecovery()
		if err != nil || len(walFiles) != 1 {
			t.Fatalf("scanForRecovery: files=%v err=%v", walFiles, err)
		}
		rd, err := wb1.stage.verifyAndOpen(walFiles[0])
		if err != nil {
			t.Fatalf("verifyAndOpen: %v", err)
		}
		if !rd.meta.hasBaseRevision() || rd.meta.BaseRevision != v1Attr.Revision || len(rd.meta.OpID) != 32 {
			t.Fatalf("unexpected WAL v2 meta: baseRev=%d (want %d) hasBase=%v opID=%q",
				rd.meta.BaseRevision, v1Attr.Revision, rd.meta.hasBaseRevision(), rd.meta.OpID)
		}
		rd.close()

		// Crash wb1 before upload.
		wb1.bgCancel()
		wb1.bgWG.Wait()

		// Another writer updates the same node on remote.
		if _, err := mem.WriteAt(ctx, seedAttr.Ino, 0, []byte("newB")); err != nil {
			t.Fatalf("other writer WriteAt: %v", err)
		}
		truncLen := int64(len("newB"))
		if _, err := mem.SetAttr(ctx, seedAttr.Ino, inofs.SetAttrRequest{Size: &truncLen}); err != nil {
			t.Fatalf("other writer SetAttr: %v", err)
		}

		// Recovery must refuse to overwrite "newB" and keep the WAL intact.
		wb2, err := New(mem, Config{
			Policy:              PolicyWriteBack,
			CacheDir:            cacheDir,
			WriteCacheFreeRatio: -1,
		})
		if err != nil {
			t.Fatalf("new wb2: %v", err)
		}
		recErr := wb2.Start(ctx)
		t.Cleanup(func() { _ = wb2.Stop(ctx) })

		if !errors.Is(recErr, ErrRecoveryConflict) || !errors.Is(recErr, inofs.ErrConflictRevision) {
			t.Fatalf("Recover err = %v, want ErrRecoveryConflict wrapping ErrConflictRevision", recErr)
		}
		if rs := wb2.RecoverStats(); rs.FailedFiles != 1 || rs.RecoveredNodes != 0 || wb2.StagedCount() != 1 {
			t.Fatalf("unexpected recovery stats: %+v staged=%d", rs, wb2.StagedCount())
		}
		raw, _ := mem.BatchRead(ctx, []uint64{seedAttr.Ino})
		if string(raw[seedAttr.Ino]) != "newB" {
			t.Fatalf("remote overwritten: got %q, want %q", raw[seedAttr.Ino], "newB")
		}
	})

	t.Run("post_commit_before_wal_delete_crash_window", func(t *testing.T) {
		mem := inofs.NewMemFS()
		cacheDir := t.TempDir()
		stageDir := filepath.Join(cacheDir, "staging")

		seedAttr, seedF, err := mem.Create(ctx, inofs.RootIno, "post-commit.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("seed create: %v", err)
		}
		if _, err := seedF.WriteAt(ctx, 0, []byte("init")); err != nil {
			t.Fatalf("seed write: %v", err)
		}
		_ = seedF.Release(ctx)

		wb1, err := New(mem, Config{
			Policy:              PolicyWriteBack,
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

		if _, err := wb1.WriteAt(ctx, seedAttr.Ino, 0, []byte("commitA")); err != nil {
			t.Fatalf("wb1 write: %v", err)
		}
		if err := wb1.Flush(ctx, seedAttr.Ino); err != nil {
			t.Fatalf("wb1 flush: %v", err)
		}

		// Snapshot the staged WAL before Drain deletes it to simulate crashing
		// in the window between remote commit and RemoveFile.
		walFiles, _, _ := wb1.stage.scanForRecovery()
		if len(walFiles) != 1 {
			t.Fatalf("expected 1 WAL before drain, got %d", len(walFiles))
		}
		walBytes, err := os.ReadFile(filepath.Join(stageDir, walFiles[0]))
		if err != nil {
			t.Fatalf("read WAL snapshot: %v", err)
		}

		if err := wb1.Drain(ctx); err != nil {
			t.Fatalf("wb1 drain: %v", err)
		}
		if err := wb1.Stop(ctx); err != nil {
			t.Fatalf("wb1 stop: %v", err)
		}

		// Restore un-deleted WAL and let another writer advance remote to "newB".
		if err := os.WriteFile(filepath.Join(stageDir, walFiles[0]), walBytes, 0o600); err != nil {
			t.Fatalf("restore WAL snapshot: %v", err)
		}
		newSz := int64(len("newB"))
		if _, err := mem.WriteSegments(ctx, seedAttr.Ino, []inofs.WriteSegment{{Offset: 0, Data: []byte("newB")}}, &newSz); err != nil {
			t.Fatalf("other writer WriteSegments: %v", err)
		}

		wb2, err := New(mem, Config{
			Policy:              PolicyWriteBack,
			CacheDir:            cacheDir,
			WriteCacheFreeRatio: -1,
		})
		if err != nil {
			t.Fatalf("new wb2: %v", err)
		}
		recErr := wb2.Start(ctx)
		t.Cleanup(func() { _ = wb2.Stop(ctx) })

		if !errors.Is(recErr, ErrRecoveryConflict) || !errors.Is(recErr, inofs.ErrConflictRevision) {
			t.Fatalf("Recover err = %v, want ErrRecoveryConflict wrapping ErrConflictRevision", recErr)
		}
		if wb2.StagedCount() != 1 {
			t.Fatalf("WAL should stay preserved on conflict, staged=%d", wb2.StagedCount())
		}
		raw, _ := mem.BatchRead(ctx, []uint64{seedAttr.Ino})
		if string(raw[seedAttr.Ino]) != "newB" {
			t.Fatalf("remote overwritten after post-commit crash window: got %q, want %q", raw[seedAttr.Ino], "newB")
		}
	})

	t.Run("extent_idempotent_replay_and_strict_cas", func(t *testing.T) {
		mock := newCASMockFS()
		cacheDir := t.TempDir()
		stageDir := filepath.Join(cacheDir, "staging")

		seedAttr, seedF, err := mock.mem.Create(ctx, inofs.RootIno, "extent.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("seed create: %v", err)
		}
		_ = seedF.Release(ctx)
		mock.setStorageType(seedAttr.Ino, "extent")

		wb1, err := New(mock, Config{
			Policy:              PolicyWriteBack,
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

		if _, err := wb1.WriteAt(ctx, seedAttr.Ino, 0, []byte("extent-A")); err != nil {
			t.Fatalf("write: %v", err)
		}
		if err := wb1.Flush(ctx, seedAttr.Ino); err != nil {
			t.Fatalf("flush: %v", err)
		}
		walFiles, _, _ := wb1.stage.scanForRecovery()
		walBytes, err := os.ReadFile(filepath.Join(stageDir, walFiles[0]))
		if err != nil {
			t.Fatalf("read WAL: %v", err)
		}
		rd, _ := wb1.stage.verifyAndOpen(walFiles[0])
		origOpID := rd.meta.OpID
		rd.close()

		// Live Drain sends non-strict IdempotencyKey == WAL OpID.
		if err := wb1.Drain(ctx); err != nil {
			t.Fatalf("drain: %v", err)
		}
		if err := wb1.Stop(ctx); err != nil {
			t.Fatalf("stop wb1: %v", err)
		}
		liveCalls := mock.recordedCalls()
		if len(liveCalls) == 0 || liveCalls[len(liveCalls)-1].opts.Strict || liveCalls[len(liveCalls)-1].opts.IdempotencyKey != origOpID {
			t.Fatalf("expected live flush to send non-strict IdempotencyKey=%q, got calls=%+v", origOpID, liveCalls)
		}

		// Simulate crash before WAL removal + newer writer advancing revision to "newB".
		if err := os.WriteFile(filepath.Join(stageDir, walFiles[0]), walBytes, 0o600); err != nil {
			t.Fatalf("restore WAL: %v", err)
		}
		newSz := int64(len("newB"))
		if _, err := mock.mem.WriteSegments(ctx, seedAttr.Ino, []inofs.WriteSegment{{Offset: 0, Data: []byte("newB")}}, &newSz); err != nil {
			t.Fatalf("other writer: %v", err)
		}

		// Extent recovery forwards Strict=true, ExpectedRevision=1, IdempotencyKey=origOpID;
		// server recognizes already-committed OpID without overwriting "newB" and removes WAL.
		wb2, err := New(mock, Config{
			Policy:              PolicyWriteBack,
			CacheDir:            cacheDir,
			WriteCacheFreeRatio: -1,
		})
		if err != nil {
			t.Fatalf("new wb2: %v", err)
		}
		if err := wb2.Start(ctx); err != nil {
			t.Fatalf("extent idempotent recovery err = %v, want nil", err)
		}
		t.Cleanup(func() { _ = wb2.Stop(ctx) })

		if wb2.StagedCount() != 0 {
			t.Fatalf("expected WAL removed after idempotent extent replay, staged=%d", wb2.StagedCount())
		}
		raw, _ := mock.mem.BatchRead(ctx, []uint64{seedAttr.Ino})
		if string(raw[seedAttr.Ino]) != "newB" {
			t.Fatalf("extent idempotent replay overwrote newer data: got %q, want %q", raw[seedAttr.Ino], "newB")
		}
		calls := mock.recordedCalls()
		last := calls[len(calls)-1]
		if !last.ok || !last.opts.Strict || last.opts.ExpectedRevision != 1 || last.opts.IdempotencyKey != origOpID {
			t.Fatalf("expected strict CAS recovery options, got %+v", last)
		}

		// Now test an extent WAL whose OpID was NEVER committed while another writer advanced rev:
		// server rejects with ErrConflictRevision -> Recover returns ErrRecoveryConflict and preserves WAL.
		st, _ := openStageStore(stageDir, nil)
		nodeID, _ := mock.ResolveNodeID(seedAttr.Ino)
		if _, err := st.PersistStream(stageRecordMeta{
			Kind:         stageKindNode,
			NodeID:       nodeID,
			Flags:        stageFlagHasBaseRev,
			BaseRevision: 1,
			OpID:         newStageOpID(),
			LogicalSize:  6,
		}, []spanRef{{start: 0, length: 6, data: []byte("stale!")}}); err != nil {
			t.Fatalf("persist conflicting extent WAL: %v", err)
		}
		if err := wb2.Recover(ctx); !errors.Is(err, ErrRecoveryConflict) || !errors.Is(err, inofs.ErrConflictRevision) {
			t.Fatalf("uncommitted extent conflict err = %v, want ErrRecoveryConflict wrapping ErrConflictRevision", err)
		}
		if wb2.StagedCount() != 1 {
			t.Fatalf("uncommitted extent conflict must preserve WAL, staged=%d", wb2.StagedCount())
		}
		raw2, _ := mock.mem.BatchRead(ctx, []uint64{seedAttr.Ino})
		if string(raw2[seedAttr.Ino]) != "newB" {
			t.Fatalf("uncommitted extent conflict overwrote remote: got %q", raw2[seedAttr.Ino])
		}
	})

	t.Run("v1_wal_refuses_unversioned_node_and_recovers_excl_create_and_quarantines_bad_versions", func(t *testing.T) {
		mem := inofs.NewMemFS()
		cacheDir := t.TempDir()
		stageDir := filepath.Join(cacheDir, "staging")

		existingAttr, ef, _ := mem.Create(ctx, inofs.RootIno, "legacy-node.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if _, err := ef.WriteAt(ctx, 0, []byte("newer-remote-v2")); err != nil {
			t.Fatalf("seed legacy-node.txt: %v", err)
		}
		_ = ef.Release(ctx)
		nodeID, _ := mem.ResolveNodeID(existingAttr.Ino)
		rootID, _ := mem.ResolveNodeID(inofs.RootIno)

		writeLegacyV1WAL(t, stageDir, "00000000000000000001-node.wal", stageRecordMeta{
			Kind:        stageKindNode,
			NodeID:      nodeID,
			LogicalSize: 9,
		}, []inofs.WriteSegment{{Offset: 0, Data: []byte("legacy-v1")}})

		writeLegacyV1WAL(t, stageDir, "00000000000000000002-create.wal", stageRecordMeta{
			Kind:         stageKindCreate,
			ParentNodeID: rootID,
			Name:         "legacy-created.txt",
			Mode:         0o640,
			LogicalSize:  10,
		}, []inofs.WriteSegment{{Offset: 0, Data: []byte("created-v1")}})

		// Also plant unsupported version 0 and version (walVersion+1) WALs to ensure quarantine.
		for _, ver := range []uint16{0, walVersion + 1} {
			var hdr [walHeaderBytes]byte
			copy(hdr[0:8], walMagic[:])
			binary.LittleEndian.PutUint16(hdr[12:14], ver)
			hdr[14] = stageKindNode
			name := filepath.Join(stageDir, "00000000000000000009-badver"+string(rune('0'+ver))+".wal")
			if err := os.WriteFile(name, hdr[:], 0o600); err != nil {
				t.Fatalf("write bad ver %d: %v", ver, err)
			}
		}

		wb, err := New(mem, Config{
			Policy:              PolicyWriteBack,
			CacheDir:            cacheDir,
			WriteCacheFreeRatio: -1,
		})
		if err != nil {
			t.Fatalf("new wb: %v", err)
		}
		recErr := wb.Start(ctx)
		t.Cleanup(func() { _ = wb.Stop(ctx) })

		if !errors.Is(recErr, ErrRecoveryConflict) {
			t.Fatalf("start wb on legacy v1 node WAL err = %v, want ErrRecoveryConflict", recErr)
		}

		rs := wb.RecoverStats()
		if rs.RecoveredNodes != 0 || rs.RecoveredCreates != 1 || rs.CorruptFiles != 2 || rs.FailedFiles != 1 || wb.StagedCount() != 1 {
			t.Fatalf("unexpected v1 recovery stats: %+v staged=%d", rs, wb.StagedCount())
		}
		createdAttr, err := mem.Lookup(ctx, inofs.RootIno, "legacy-created.txt")
		if err != nil {
			t.Fatalf("lookup legacy-created.txt: %v", err)
		}
		raw, _ := mem.BatchRead(ctx, []uint64{existingAttr.Ino, createdAttr.Ino})
		if string(raw[existingAttr.Ino]) != "newer-remote-v2" || string(raw[createdAttr.Ino]) != "created-v1" {
			t.Fatalf("legacy v1 replay mismatch: node=%q (want newer-remote-v2) created=%q (want created-v1)",
				raw[existingAttr.Ino], raw[createdAttr.Ino])
		}
	})
}

func TestRecoverCreateInterruptedPromotesToNodeWALAndRetriesCleanly(t *testing.T) {
	ctx := context.Background()
	mock := newCASMockFS()
	cacheDir := t.TempDir()

	// Stage two deferred creates: one that will be interrupted mid-replay, and
	// one that conflicts with a pre-existing remote file (RecreateWAL guard).
	wb1, err := New(mock, Config{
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

	_, f1, err := wb1.Create(ctx, inofs.RootIno, "retry-create.txt", 0o640, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("create retry-create: %v", err)
	}
	if _, err := f1.WriteAt(ctx, 0, []byte("WAL")); err != nil {
		t.Fatalf("write retry-create: %v", err)
	}
	if err := f1.Flush(ctx); err != nil {
		t.Fatalf("flush retry-create: %v", err)
	}
	_ = f1.Release(ctx)

	wb1.bgCancel()
	wb1.bgWG.Wait()

	// Inject io.ErrUnexpectedEOF on WriteSegments during 1st recovery AFTER Create succeeds.
	mock.mu.Lock()
	mock.onWriteSegs = func(context.Context, uint64, []inofs.WriteSegment, *int64) error {
		return io.ErrUnexpectedEOF
	}
	mock.mu.Unlock()

	wb2, err := New(mock, Config{
		Policy:              PolicyWriteBack,
		Exclusive:           true,
		CacheDir:            cacheDir,
		WriteCacheFreeRatio: -1,
	})
	if err != nil {
		t.Fatalf("new wb2: %v", err)
	}
	recErr := wb2.Start(ctx)
	if !errors.Is(recErr, io.ErrUnexpectedEOF) {
		t.Fatalf("1st recovery err = %v, want io.ErrUnexpectedEOF", recErr)
	}
	if errors.Is(recErr, ErrRecoveryConflict) {
		t.Fatalf("1st recovery must not misclassify EOF as ErrRecoveryConflict")
	}
	if wb2.StagedCount() != 1 {
		t.Fatalf("expected 1 promoted WAL remaining after EOF, got %d", wb2.StagedCount())
	}

	// Verify the WAL on disk was atomically promoted to stageKindNode with BaseRevision == 1.
	walFiles, _, err := wb2.stage.scanForRecovery()
	if err != nil || len(walFiles) != 1 {
		t.Fatalf("scanForRecovery after promotion: files=%v err=%v", walFiles, err)
	}
	rd, err := wb2.stage.verifyAndOpen(walFiles[0])
	if err != nil {
		t.Fatalf("verifyAndOpen promoted WAL: %v", err)
	}
	if rd.meta.Kind != stageKindNode || !rd.meta.hasBaseRevision() || rd.meta.BaseRevision != 1 {
		t.Fatalf("promoted WAL meta = %+v, want stageKindNode with BaseRevision=1", rd.meta)
	}
	rd.close()
	_ = wb2.Stop(ctx)

	// Clear fault: 2nd Start retries from the promoted stageKindNode WAL and succeeds cleanly!
	mock.mu.Lock()
	mock.onWriteSegs = nil
	mock.mu.Unlock()

	wb3, err := New(mock, Config{
		Policy:              PolicyWriteBack,
		Exclusive:           true,
		CacheDir:            cacheDir,
		WriteCacheFreeRatio: -1,
	})
	if err != nil {
		t.Fatalf("new wb3: %v", err)
	}
	if err := wb3.Start(ctx); err != nil {
		t.Fatalf("2nd Start failed: %v", err)
	}
	if rs := wb3.RecoverStats(); rs.RecoveredNodes != 1 || rs.FailedFiles != 0 || wb3.StagedCount() != 0 {
		t.Fatalf("2nd Start unexpected stats: %+v staged=%d", rs, wb3.StagedCount())
	}
	_ = wb3.Stop(ctx)

	// 3rd Start is a clean no-op with remote content preserved.
	wb4, err := New(mock, Config{
		Policy:              PolicyWriteBack,
		Exclusive:           true,
		CacheDir:            cacheDir,
		WriteCacheFreeRatio: -1,
	})
	if err != nil {
		t.Fatalf("new wb4: %v", err)
	}
	if err := wb4.Start(ctx); err != nil {
		t.Fatalf("3rd Start failed: %v", err)
	}
	t.Cleanup(func() { _ = wb4.Stop(ctx) })
	if wb4.StagedCount() != 0 {
		t.Fatalf("3rd Start staged = %d, want 0", wb4.StagedCount())
	}

	createdAttr, err := mock.mem.Lookup(ctx, inofs.RootIno, "retry-create.txt")
	if err != nil {
		t.Fatalf("lookup retry-create.txt: %v", err)
	}
	raw, _ := mock.mem.BatchRead(ctx, []uint64{createdAttr.Ino})
	if string(raw[createdAttr.Ino]) != "WAL" {
		t.Fatalf("retry-create.txt content = %q, want %q", raw[createdAttr.Ino], "WAL")
	}
}

func TestRecoverMultiBatchAndTruncateCheckpointsProgress(t *testing.T) {
	ctx := context.Background()
	mock := newCASMockFS()
	cacheDir := t.TempDir()

	// Seed a 128 KiB file so pre-write truncate to 32 KiB actually zeroes [32KiB..48KiB).
	seedAttr, seedF, err := mock.mem.Create(ctx, inofs.RootIno, "multi.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("seed create: %v", err)
	}
	seedData := bytes.Repeat([]byte("S"), 128*1024)
	if _, err := seedF.WriteAt(ctx, 0, seedData); err != nil {
		t.Fatalf("seed write: %v", err)
	}
	_ = seedF.Release(ctx)

	// Block backend mutations on wb1 so everything stays local until crash.
	spyBlock := &spyFS{BaseFS: inofs.BaseFS{Inner: mock.mem}, mem: mock.mem}
	block := make(chan struct{})
	spyBlock.blockCh = block

	wb1, err := New(spyBlock, Config{
		Policy:              PolicyWriteBack,
		SyncMode:            SyncInteractive,
		FlushInterval:       time.Hour,
		FlushDebounce:       time.Hour,
		MaxSegmentBytes:     64 * 1024,
		StreamingChunkBytes: -1,
		CacheDir:            cacheDir,
		WriteCacheFreeRatio: -1,
	})
	if err != nil {
		t.Fatalf("new wb1: %v", err)
	}
	if err := wb1.Start(ctx); err != nil {
		t.Fatalf("start wb1: %v", err)
	}

	// Truncate to 32 KiB, write head [0..16 KiB) and tail [48 KiB..200 KiB), and chmod 0600.
	truncFloor := int64(32 * 1024)
	newMode := uint32(0o600)
	if _, err := wb1.SetAttr(ctx, seedAttr.Ino, inofs.SetAttrRequest{Size: &truncFloor, Mode: &newMode}); err != nil {
		t.Fatalf("setattr: %v", err)
	}
	head := bytes.Repeat([]byte("H"), 16*1024)
	tail := make([]byte, 152*1024)
	fillPattern(tail, 2026)
	if _, err := wb1.WriteAt(ctx, seedAttr.Ino, 0, head); err != nil {
		t.Fatalf("write head: %v", err)
	}
	if _, err := wb1.WriteAt(ctx, seedAttr.Ino, 48*1024, tail); err != nil {
		t.Fatalf("write tail: %v", err)
	}
	if err := wb1.Fsync(ctx, seedAttr.Ino, false); err != nil {
		t.Fatalf("fsync: %v", err)
	}

	wb1.bgCancel()
	wb1.bgWG.Wait()
	close(block)

	// Run recovery with faults injected after EVERY checkpointable step:
	// 1) After Step 1 (pre-write truncate) -> fail first WriteSegments.
	mock.mu.Lock()
	mock.onWriteSegs = func(context.Context, uint64, []inofs.WriteSegment, *int64) error {
		return io.ErrUnexpectedEOF
	}
	mock.mu.Unlock()

	newRecoverWB := func() *FS {
		t.Helper()
		wb, err := New(mock, Config{
			Policy:              PolicyWriteBack,
			MaxSegmentBytes:     64 * 1024,
			StreamingChunkBytes: -1,
			CacheDir:            cacheDir,
			WriteCacheFreeRatio: -1,
		})
		if err != nil {
			t.Fatalf("new recover wb: %v", err)
		}
		return wb
	}

	wbR1 := newRecoverWB()
	if err := wbR1.Start(ctx); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("pass 1 err = %v, want io.ErrUnexpectedEOF", err)
	}
	_ = wbR1.Stop(ctx)
	if mock.setAttrCount.Load() != 1 {
		t.Fatalf("expected 1 truncate SetAttr in pass 1, got %d", mock.setAttrCount.Load())
	}

	// 2) Allow 1st WriteSegments batch to succeed, fail 2nd batch with EOF.
	var pass2Batch atomic.Int32
	mock.mu.Lock()
	mock.onWriteSegs = func(context.Context, uint64, []inofs.WriteSegment, *int64) error {
		if pass2Batch.Add(1) == 2 {
			return io.ErrUnexpectedEOF
		}
		return nil
	}
	mock.mu.Unlock()

	wbR2 := newRecoverWB()
	if err := wbR2.Start(ctx); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("pass 2 err = %v, want io.ErrUnexpectedEOF", err)
	}
	_ = wbR2.Stop(ctx)
	// Truncate must NOT have been replayed in pass 2.
	if mock.setAttrCount.Load() != 1 {
		t.Fatalf("truncate replayed unexpectedly in pass 2: setAttrCount=%d", mock.setAttrCount.Load())
	}

	// 3) Allow remaining WriteSegments batches to succeed, fail Step 3 (post-write SetAttr Mode).
	mock.mu.Lock()
	mock.onWriteSegs = nil
	mock.onSetAttr = func(context.Context, uint64, inofs.SetAttrRequest) error {
		return io.ErrUnexpectedEOF
	}
	mock.mu.Unlock()

	wbR3 := newRecoverWB()
	if err := wbR3.Start(ctx); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("pass 3 err = %v, want io.ErrUnexpectedEOF", err)
	}
	_ = wbR3.Stop(ctx)

	// 4) Clear all faults: final pass must ONLY run the post-write SetAttr (0 WriteSegments) and finish!
	writesBeforeFinal := mock.writeSegCount.Load()
	mock.mu.Lock()
	mock.onSetAttr = nil
	mock.mu.Unlock()

	wbR4 := newRecoverWB()
	if err := wbR4.Start(ctx); err != nil {
		t.Fatalf("final pass err = %v, want nil", err)
	}
	t.Cleanup(func() { _ = wbR4.Stop(ctx) })

	if wbR4.StagedCount() != 0 {
		t.Fatalf("expected 0 WAL files after final pass, got %d", wbR4.StagedCount())
	}
	if mock.writeSegCount.Load() != writesBeforeFinal {
		t.Fatalf("final pass replayed WriteSegments after data checkpoint: before=%d after=%d",
			writesBeforeFinal, mock.writeSegCount.Load())
	}

	want := make([]byte, 200*1024)
	copy(want[0:16*1024], head)
	copy(want[16*1024:32*1024], seedData[16*1024:32*1024])
	// [32KiB..48KiB) stays zeroed due to pre-write truncate floor at 32KiB.
	copy(want[48*1024:], tail)

	raw, _ := mock.mem.BatchRead(ctx, []uint64{seedAttr.Ino})
	if !bytes.Equal(raw[seedAttr.Ino], want) {
		t.Fatalf("multi-batch recovered content mismatch: got len=%d want len=%d", len(raw[seedAttr.Ino]), len(want))
	}
	finalAttr, err := mock.mem.GetAttr(ctx, seedAttr.Ino)
	if err != nil || finalAttr.Mode != 0o600 {
		t.Fatalf("final attr = %+v err=%v, want mode 0600", finalAttr, err)
	}
}

func TestTempInoExternalPinTransferredOnMaterializationAndUnpinnedOnForget(t *testing.T) {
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

	// Verify FS itself implements inofs.InodePinner and is discoverable via inofs.As.
	pinner, ok := inofs.As[inofs.InodePinner](wb)
	if !ok || pinner != wb {
		t.Fatalf("expected inofs.As[InodePinner](wb) == wb, got ok=%v pinner=%v", ok, pinner)
	}

	// 1. Inline deferred create: buf is cleared immediately during BatchCreate,
	// yet realIno MUST inherit the external pin placed on tempIno!
	inlineAttr, inlineF, err := wb.Create(ctx, inofs.RootIno, "ext-inline.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("create inline: %v", err)
	}
	if !IsTempIno(inlineAttr.Ino) {
		t.Fatalf("expected tempIno, got %d", inlineAttr.Ino)
	}
	wb.PinIno(inlineAttr.Ino)
	if mock.totalPinned() != 0 {
		t.Fatalf("tempIno must not pin underlying FS before materialization: totalPinned=%d", mock.totalPinned())
	}
	if _, err := inlineF.WriteAt(ctx, 0, []byte("inline-body")); err != nil {
		t.Fatalf("write inline: %v", err)
	}
	if err := inlineF.Flush(ctx); err != nil {
		t.Fatalf("flush inline: %v", err)
	}
	if err := inlineF.Release(ctx); err != nil {
		t.Fatalf("release inline: %v", err)
	}

	// Materialize + flush inline; buf and openCounts are both empty now,
	// so only the inherited external pin keeps realIno pinned.
	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("drain inline: %v", err)
	}
	realInline, err := mock.mem.Lookup(ctx, inofs.RootIno, "ext-inline.txt")
	if err != nil {
		t.Fatalf("lookup realInline: %v", err)
	}
	if mock.pinCount(realInline.Ino) != 1 {
		t.Fatalf("realIno pin count after inline materialization + release = %d, want 1", mock.pinCount(realInline.Ino))
	}

	// Kernel FORGET passes the original tempIno to UnpinIno; FS must
	// resolve tempIno -> realIno and release the underlying pin.
	wb.UnpinIno(inlineAttr.Ino)
	if mock.pinCount(realInline.Ino) != 0 || mock.totalPinned() != 0 {
		t.Fatalf("after UnpinIno(tempIno) expected 0 pins, got pin=%d total=%d",
			mock.pinCount(realInline.Ino), mock.totalPinned())
	}

	// 2. Sparse deferred create with multiple external pins (refcount 2).
	sparseAttr, sparseF, err := wb.Create(ctx, inofs.RootIno, "ext-sparse.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("create sparse: %v", err)
	}
	wb.PinIno(sparseAttr.Ino)
	wb.PinIno(sparseAttr.Ino)
	if _, err := sparseF.WriteAt(ctx, 4096, []byte("sparse-ext")); err != nil {
		t.Fatalf("write sparse: %v", err)
	}
	if err := wb.materializeTempIno(ctx, sparseAttr.Ino, 0); err != nil {
		t.Fatalf("materialize sparse: %v", err)
	}
	if err := sparseF.Release(ctx); err != nil {
		t.Fatalf("release sparse: %v", err)
	}
	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("drain sparse: %v", err)
	}
	realSparse, err := mock.mem.Lookup(ctx, inofs.RootIno, "ext-sparse.txt")
	if err != nil {
		t.Fatalf("lookup realSparse: %v", err)
	}
	if mock.pinCount(realSparse.Ino) != 1 {
		t.Fatalf("realSparse pin count = %d, want 1", mock.pinCount(realSparse.Ino))
	}
	wb.UnpinIno(sparseAttr.Ino)
	if mock.pinCount(realSparse.Ino) != 1 {
		t.Fatalf("realSparse must remain pinned while external refcount == 1, got %d", mock.pinCount(realSparse.Ino))
	}
	wb.UnpinIno(sparseAttr.Ino)
	if mock.pinCount(realSparse.Ino) != 0 || mock.totalPinned() != 0 {
		t.Fatalf("realSparse expected unpinned after final UnpinIno, got pin=%d total=%d",
			mock.pinCount(realSparse.Ino), mock.totalPinned())
	}

	// 3. Stop clears all remaining external pins without double-unpin on late UnpinIno.
	wb.PinIno(realSparse.Ino)
	if mock.pinCount(realSparse.Ino) != 1 {
		t.Fatalf("expected pin count 1 before Stop, got %d", mock.pinCount(realSparse.Ino))
	}
	if err := wb.Stop(ctx); err != nil {
		t.Fatalf("stop: %v", err)
	}
	if mock.totalPinned() != 0 {
		t.Fatalf("Stop leaked %d pins", mock.totalPinned())
	}
	wb.UnpinIno(realSparse.Ino)
	if mock.pinCount(realSparse.Ino) != 0 {
		t.Fatalf("late UnpinIno after Stop corrupted pin count: %d", mock.pinCount(realSparse.Ino))
	}
}

/* Round-3 Regression Tests: P0-1 OpID Rotation, P0-3 BaseRevision, FsyncDir, TryPinIno + LookupPinReceipt */

func TestInFlightCommitWithNewerWriteRotatesStageOpID(t *testing.T) {
	ctx := context.Background()

	t.Run("inflight_oldA_committed_while_newA_fsynced_uses_fresh_opid", func(t *testing.T) {
		mock := newCASMockFS()
		cacheDir := t.TempDir()

		seedAttr, seedF, err := mock.mem.Create(ctx, inofs.RootIno, "extent-newer.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("seed create: %v", err)
		}
		if _, err := seedF.WriteAt(ctx, 0, []byte("init")); err != nil {
			t.Fatalf("seed write: %v", err)
		}
		_ = seedF.Release(ctx)
		mock.setStorageType(seedAttr.Ino, "extent")
		initAttr, _ := mock.mem.GetAttr(ctx, seedAttr.Ino) // rev 2

		wb1, err := New(mock, Config{
			Policy:              PolicyWriteBack,
			SyncMode:            SyncInteractive,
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

		// 1. Write "oldA" + interactive Fsync -> stages WAL with K1 and triggers bg flush.
		if _, err := wb1.WriteAt(ctx, seedAttr.Ino, 0, []byte("oldA")); err != nil {
			t.Fatalf("write oldA: %v", err)
		}

		// Intercept WriteSegments so oldA commits on remote (rev 2 -> rev 3), then
		// pauses BEFORE flushLockedBuf returns to clear buf.inFlight.
		committedOldA := make(chan struct{})
		releaseOldA := make(chan struct{})
		var oldAKey atomic.Value
		mock.mu.Lock()
		mock.onWriteSegs = func(wctx context.Context, ino uint64, segments []inofs.WriteSegment, expectedSize *int64) error {
			opts, _ := inofs.WriteCASFrom(wctx)
			oldAKey.Store(opts.IdempotencyKey)
			// Commit oldA directly on remote (simulating server commit before response returns).
			attr, werr := mock.mem.WriteSegments(wctx, ino, segments, expectedSize)
			if werr != nil {
				return werr
			}
			mock.mu.Lock()
			mock.committedKeys[opts.IdempotencyKey] = attr
			mock.mu.Unlock()
			close(committedOldA)
			<-releaseOldA
			return io.ErrUnexpectedEOF
		}
		mock.mu.Unlock()

		if err := wb1.Fsync(ctx, seedAttr.Ino, false); err != nil {
			t.Fatalf("fsync oldA: %v", err)
		}

		// Wait for oldA to commit remotely while still paused in flushLockedBuf.
		select {
		case <-committedOldA:
		case <-time.After(2 * time.Second):
			close(releaseOldA)
			t.Fatalf("timed out waiting for oldA commit")
		}
		k1, _ := oldAKey.Load().(string)
		if k1 == "" {
			close(releaseOldA)
			t.Fatalf("expected non-empty idempotency key K1 for oldA")
		}

		// 2. While oldA is still inFlight, write "newA" + interactive Fsync!
		if _, err := wb1.WriteAt(ctx, seedAttr.Ino, 0, []byte("newA")); err != nil {
			close(releaseOldA)
			t.Fatalf("write newA: %v", err)
		}
		if err := wb1.Fsync(ctx, seedAttr.Ino, false); err != nil {
			close(releaseOldA)
			t.Fatalf("fsync newA: %v", err)
		}

		// Inspect staged WAL on disk: OpID MUST be K2 != K1, PriorOpID == K1,
		// BaseRevision == initAttr.Revision, and file MUST end with main payload "newA".
		walFiles, _, err := wb1.stage.scanForRecovery()
		if err != nil || len(walFiles) != 1 {
			close(releaseOldA)
			t.Fatalf("scanForRecovery: files=%v err=%v", walFiles, err)
		}
		rawWAL, err := os.ReadFile(filepath.Join(cacheDir, "staging", walFiles[0]))
		if err != nil {
			close(releaseOldA)
			t.Fatalf("read WAL: %v", err)
		}
		if !bytes.HasSuffix(rawWAL, []byte("newA")) {
			close(releaseOldA)
			t.Fatalf("expected WAL to end with main payload %q", "newA")
		}
		rd, err := wb1.stage.verifyAndOpen(walFiles[0])
		if err != nil {
			close(releaseOldA)
			t.Fatalf("verifyAndOpen: %v", err)
		}
		k2 := rd.meta.OpID
		priorK1 := rd.meta.PriorOpID
		baseRev := rd.meta.BaseRevision
		rd.close()
		if k2 == "" || k2 == k1 {
			close(releaseOldA)
			t.Fatalf("WAL reused in-flight idempotency key: K2=%q K1=%q", k2, k1)
		}
		if priorK1 != k1 {
			close(releaseOldA)
			t.Fatalf("WAL PriorOpID = %q, want %q", priorK1, k1)
		}
		if baseRev != initAttr.Revision {
			close(releaseOldA)
			t.Fatalf("WAL BaseRevision = %d, want %d", baseRev, initAttr.Revision)
		}

		// 3. Simulate crash (cancel workers without draining) and restart.
		wb1.bgCancel()
		close(releaseOldA)
		wb1.bgWG.Wait()

		mock.mu.Lock()
		mock.onWriteSegs = nil
		mock.mu.Unlock()

		wb2, err := New(mock, Config{
			Policy:              PolicyWriteBack,
			CacheDir:            cacheDir,
			WriteCacheFreeRatio: -1,
		})
		if err != nil {
			t.Fatalf("new wb2: %v", err)
		}
		recErr := wb2.Start(ctx)
		t.Cleanup(func() { _ = wb2.Stop(ctx) })

		// Restart proves PriorOpID (K1) produced rev 2 -> 3 with zero third-party
		// writes, checkpoints WAL to BaseRevision=3, and commits K2 ("newA") at rev 4!
		if recErr != nil {
			t.Fatalf("single-client unattended restart err = %v, want nil", recErr)
		}
		if wb2.StagedCount() != 0 {
			t.Fatalf("expected WAL deleted after automatic recovery, staged=%d", wb2.StagedCount())
		}
		raw, _ := mock.mem.BatchRead(ctx, []uint64{seedAttr.Ino})
		if string(raw[seedAttr.Ino]) != "newA" {
			t.Fatalf("remote content = %q, want newA", raw[seedAttr.Ino])
		}
		finalAttr, err := mock.GetAttr(ctx, seedAttr.Ino)
		if err != nil || finalAttr.Revision != initAttr.Revision+2 {
			t.Fatalf("final attr = %+v err=%v, want revision %d", finalAttr, err, initAttr.Revision+2)
		}
	})

	t.Run("failed_flush_without_new_mutations_preserves_idempotency_key", func(t *testing.T) {
		mock := newCASMockFS()
		cacheDir := t.TempDir()

		seedAttr, seedF, err := mock.mem.Create(ctx, inofs.RootIno, "retry-same.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("seed create: %v", err)
		}
		_ = seedF.Release(ctx)

		wb, err := New(mock, Config{
			Policy:              PolicyWriteBack,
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
		t.Cleanup(func() { _ = wb.Stop(ctx) })

		if _, err := wb.WriteAt(ctx, seedAttr.Ino, 0, []byte("same-payload")); err != nil {
			t.Fatalf("write: %v", err)
		}
		mock.mu.Lock()
		mock.onWriteSegs = func(context.Context, uint64, []inofs.WriteSegment, *int64) error {
			return io.ErrUnexpectedEOF
		}
		mock.mu.Unlock()
		if err := wb.Drain(ctx); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("first drain = %v, want EOF", err)
		}

		mock.mu.Lock()
		mock.onWriteSegs = nil
		mock.mu.Unlock()
		if err := wb.Drain(ctx); err != nil {
			t.Fatalf("second drain = %v", err)
		}
		calls := mock.recordedCalls()
		if len(calls) < 2 {
			t.Fatalf("expected >= 2 WriteSegments calls, got %d", len(calls))
		}
		k1 := calls[len(calls)-2].opts.IdempotencyKey
		k2 := calls[len(calls)-1].opts.IdempotencyKey
		if k1 == "" || k1 != k2 {
			t.Fatalf("identical payload retry changed idempotency key: k1=%q k2=%q", k1, k2)
		}
	})

	t.Run("replay_idempotency_conflict_returns_recovery_conflict_and_keeps_wal", func(t *testing.T) {
		mock := newCASMockFS()
		cacheDir := t.TempDir()
		stageDir := filepath.Join(cacheDir, "staging")

		seedAttr, seedF, err := mock.mem.Create(ctx, inofs.RootIno, "idem-conflict.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("seed create: %v", err)
		}
		_ = seedF.Release(ctx)
		mock.setStorageType(seedAttr.Ino, "extent")

		st, err := openStageStore(stageDir, nil)
		if err != nil {
			t.Fatalf("openStageStore: %v", err)
		}
		nodeID, _ := mock.ResolveNodeID(seedAttr.Ino)
		if _, err := st.PersistStream(stageRecordMeta{
			Kind:         stageKindNode,
			NodeID:       nodeID,
			Flags:        stageFlagHasBaseRev,
			BaseRevision: seedAttr.Revision,
			OpID:         newStageOpID(),
			LogicalSize:  4,
		}, []spanRef{{start: 0, length: 4, data: []byte("newA")}}); err != nil {
			t.Fatalf("persist WAL: %v", err)
		}

		mock.mu.Lock()
		mock.onWriteSegs = func(context.Context, uint64, []inofs.WriteSegment, *int64) error {
			return inofs.ErrIdempotencyConflict
		}
		mock.mu.Unlock()

		wb, err := New(mock, Config{
			Policy:              PolicyWriteBack,
			CacheDir:            cacheDir,
			WriteCacheFreeRatio: -1,
		})
		if err != nil {
			t.Fatalf("new wb: %v", err)
		}
		recErr := wb.Start(ctx)
		t.Cleanup(func() { _ = wb.Stop(ctx) })

		if !errors.Is(recErr, ErrRecoveryConflict) || !errors.Is(recErr, inofs.ErrIdempotencyConflict) {
			t.Fatalf("Recover err = %v, want ErrRecoveryConflict wrapping ErrIdempotencyConflict", recErr)
		}
		if wb.StagedCount() != 1 {
			t.Fatalf("ErrIdempotencyConflict must preserve WAL, staged=%d", wb.StagedCount())
		}
	})
}

type failingGetAttrFS struct {
	inofs.BaseFS
	mem     *inofs.MemFS
	fail    atomic.Bool
	zeroRev atomic.Bool
	err     error
}

var (
	_ inofs.NodeIDResolver = (*failingGetAttrFS)(nil)
	_ inofs.BatchWriter    = (*failingGetAttrFS)(nil)
)

func (f *failingGetAttrFS) ResolveNodeID(ino uint64) (string, bool) {
	return f.mem.ResolveNodeID(ino)
}

func (f *failingGetAttrFS) InternNodeID(ctx context.Context, nodeID string) (uint64, error) {
	return f.mem.InternNodeID(ctx, nodeID)
}

func (f *failingGetAttrFS) GetAttr(ctx context.Context, ino uint64) (inofs.Attr, error) {
	if f.fail.Load() {
		return inofs.Attr{}, f.err
	}
	attr, err := f.mem.GetAttr(ctx, ino)
	if err != nil {
		return inofs.Attr{}, err
	}
	if f.zeroRev.Load() {
		attr.Revision = 0
	}
	return attr, nil
}

func (f *failingGetAttrFS) WriteSegments(ctx context.Context, ino uint64, segs []inofs.WriteSegment, exp *int64) (inofs.Attr, error) {
	return f.mem.WriteSegments(ctx, ino, segs, exp)
}

func TestMissingBaseRevisionFailsSafelyAndRefusesUnversionedWAL(t *testing.T) {
	ctx := context.Background()

	t.Run("getattr_504_fails_write_and_setattr_without_leaking_budget_or_staging_wal", func(t *testing.T) {
		mem := inofs.NewMemFS()
		err504 := errors.New("http 504 gateway timeout")
		inner := &failingGetAttrFS{BaseFS: inofs.BaseFS{Inner: mem}, mem: mem, err: err504}
		cacheDir := t.TempDir()
		budget := membudget.New(1024*1024, membudget.ModeEnforce, nil)

		seedAttr, sf, err := mem.Create(ctx, inofs.RootIno, "missing-base.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("seed create: %v", err)
		}
		if _, err := sf.WriteAt(ctx, 0, []byte("seed")); err != nil {
			t.Fatalf("seed write: %v", err)
		}
		_ = sf.Release(ctx)

		wb, err := New(inner, Config{
			Policy:              PolicyWriteBack,
			SyncMode:            SyncInteractive,
			FlushInterval:       time.Hour,
			FlushDebounce:       time.Hour,
			CacheDir:            cacheDir,
			WriteCacheFreeRatio: -1,
			Budget:              budget,
		})
		if err != nil {
			t.Fatalf("new wb: %v", err)
		}
		if err := wb.Start(ctx); err != nil {
			t.Fatalf("start wb: %v", err)
		}
		t.Cleanup(func() { _ = wb.Stop(ctx) })

		h, err := wb.Open(ctx, seedAttr.Ino, uint32(os.O_RDWR))
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer func() { _ = h.Release(ctx) }()

		inner.fail.Store(true)
		if _, err := h.WriteAt(ctx, 0, []byte("oldA")); !errors.Is(err, err504) {
			t.Fatalf("WriteAt under GetAttr 504 err = %v, want 504", err)
		}
		sz := int64(2)
		if _, err := wb.SetAttr(ctx, seedAttr.Ino, inofs.SetAttrRequest{Size: &sz}); !errors.Is(err, err504) {
			t.Fatalf("SetAttr under GetAttr 504 err = %v, want 504", err)
		}
		if wb.StagedCount() != 0 {
			t.Fatalf("expected 0 staged WAL files after failed base rev capture, got %d", wb.StagedCount())
		}
		if used := budget.UsedBy(membudget.ClassWriteBuffer); used != 0 {
			t.Fatalf("budget leaked %d bytes on failed WriteAt", used)
		}
	})

	t.Run("zero_revision_backend_refuses_to_stage_unversioned_node_wal", func(t *testing.T) {
		mem := inofs.NewMemFS()
		inner := &failingGetAttrFS{BaseFS: inofs.BaseFS{Inner: mem}, mem: mem}
		inner.zeroRev.Store(true)
		cacheDir := t.TempDir()

		seedAttr, sf, err := mem.Create(ctx, inofs.RootIno, "zero-rev.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("seed create: %v", err)
		}
		_ = sf.Release(ctx)

		wb, err := New(inner, Config{
			Policy:              PolicyWriteBack,
			SyncMode:            SyncInteractive,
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
		t.Cleanup(func() { _ = wb.Stop(ctx) })

		if _, err := wb.WriteAt(ctx, seedAttr.Ino, 0, []byte("oldA")); err != nil {
			t.Fatalf("write: %v", err)
		}
		if err := wb.Fsync(ctx, seedAttr.Ino, false); err == nil {
			t.Fatalf("Fsync unexpectedly succeeded without a trusted BaseRevision")
		}
		if wb.StagedCount() != 0 {
			t.Fatalf("expected 0 unversioned WAL files on disk, got %d", wb.StagedCount())
		}
	})

	t.Run("unversioned_v2_node_wal_refused_without_mutating_remote", func(t *testing.T) {
		mock := newCASMockFS()
		cacheDir := t.TempDir()
		stageDir := filepath.Join(cacheDir, "staging")

		seedAttr, sf, err := mock.mem.Create(ctx, inofs.RootIno, "unversioned-v2.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("seed create: %v", err)
		}
		if _, err := sf.WriteAt(ctx, 0, []byte("newB")); err != nil {
			t.Fatalf("seed write: %v", err)
		}
		_ = sf.Release(ctx)

		st, err := openStageStore(stageDir, nil)
		if err != nil {
			t.Fatalf("openStageStore: %v", err)
		}
		nodeID, _ := mock.ResolveNodeID(seedAttr.Ino)
		if _, err := st.PersistStream(stageRecordMeta{
			Kind:         stageKindNode,
			NodeID:       nodeID,
			BaseRevision: 0,
			OpID:         newStageOpID(),
			LogicalSize:  4,
		}, []spanRef{{start: 0, length: 4, data: []byte("oldA")}}); err != nil {
			t.Fatalf("persist unversioned v2 WAL: %v", err)
		}

		wb, err := New(mock, Config{
			Policy:              PolicyWriteBack,
			CacheDir:            cacheDir,
			WriteCacheFreeRatio: -1,
		})
		if err != nil {
			t.Fatalf("new wb: %v", err)
		}
		recErr := wb.Start(ctx)
		t.Cleanup(func() { _ = wb.Stop(ctx) })

		if !errors.Is(recErr, ErrRecoveryConflict) {
			t.Fatalf("Recover err = %v, want ErrRecoveryConflict", recErr)
		}
		if mock.writeSegCount.Load() != 0 || mock.setAttrCount.Load() != 0 {
			t.Fatalf("unversioned WAL issued mutating RPCs: writes=%d setattrs=%d",
				mock.writeSegCount.Load(), mock.setAttrCount.Load())
		}
		if wb.StagedCount() != 1 {
			t.Fatalf("unversioned WAL must be preserved on disk, staged=%d", wb.StagedCount())
		}
		raw, _ := mock.mem.BatchRead(ctx, []uint64{seedAttr.Ino})
		if string(raw[seedAttr.Ino]) != "newB" {
			t.Fatalf("remote overwritten by unversioned WAL: got %q, want newB", raw[seedAttr.Ino])
		}
	})
}

func TestFsyncDirMaterializesDeferredCreates(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	cacheDir := t.TempDir()

	dirA, err := mem.Mkdir(ctx, inofs.RootIno, "dirA", 0o755)
	if err != nil {
		t.Fatalf("mkdir dirA: %v", err)
	}
	dirB, err := mem.Mkdir(ctx, inofs.RootIno, "dirB", 0o755)
	if err != nil {
		t.Fatalf("mkdir dirB: %v", err)
	}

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

	// Empty deferred create in dirA (no WriteAt, no Fsync, no WAL).
	emptyAttr, emptyF, err := wb1.Create(ctx, dirA.Ino, "empty.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("create empty.txt: %v", err)
	}
	if !IsTempIno(emptyAttr.Ino) {
		t.Fatalf("expected tempIno for empty.txt, got %d", emptyAttr.Ino)
	}
	_ = emptyF.Release(ctx)

	// Unrelated deferred create in dirB must NOT be flushed by FsyncDir(dirA).
	otherAttr, otherF, err := wb1.Create(ctx, dirB.Ino, "other.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("create other.txt: %v", err)
	}
	if !IsTempIno(otherAttr.Ino) {
		t.Fatalf("expected tempIno for other.txt, got %d", otherAttr.Ino)
	}
	_ = otherF.Release(ctx)

	// Confirm empty.txt is absent from Inner before FsyncDir.
	if _, err := mem.Lookup(ctx, dirA.Ino, "empty.txt"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("expected empty.txt absent on Inner before FsyncDir, err=%v", err)
	}

	// FsyncDir(dirA) MUST materialize empty.txt directly onto Inner without flushing dirB.
	if err := wb1.FsyncDir(ctx, dirA.Ino); err != nil {
		t.Fatalf("FsyncDir(dirA): %v", err)
	}
	if _, err := mem.Lookup(ctx, dirA.Ino, "empty.txt"); err != nil {
		t.Fatalf("empty.txt missing on Inner immediately after FsyncDir(dirA): %v", err)
	}
	if _, err := mem.Lookup(ctx, dirB.Ino, "other.txt"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("FsyncDir(dirA) unexpectedly flushed unrelated dirB: err=%v", err)
	}

	// Simulate crash without Drain; fresh FS restart must still see empty.txt.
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

	gotAttr, err := wb2.Lookup(ctx, dirA.Ino, "empty.txt")
	if err != nil || gotAttr.Size != 0 {
		t.Fatalf("empty.txt after restart = %+v err=%v, want size 0", gotAttr, err)
	}
}

type tryPinningMockFS struct {
	*pinningMockFS
	evicted map[uint64]bool
}

var (
	_ inofs.TryInodePinner = (*tryPinningMockFS)(nil)
	_ inofs.DirStreamFS    = (*tryPinningMockFS)(nil)
)

func newTryPinningMockFS() *tryPinningMockFS {
	return &tryPinningMockFS{
		pinningMockFS: newPinningMockFS(),
		evicted:       make(map[uint64]bool),
	}
}

func (p *tryPinningMockFS) setEvicted(ino uint64, evicted bool) {
	p.mu.Lock()
	if evicted {
		p.evicted[ino] = true
	} else {
		delete(p.evicted, ino)
	}
	p.mu.Unlock()
}

func (p *tryPinningMockFS) TryPinIno(ino uint64) bool {
	if ino <= inofs.RootIno {
		return true
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.evicted[ino] {
		return false
	}
	p.pins[ino]++
	p.pinCalls++
	return true
}

func (p *tryPinningMockFS) recordReceiptPin(ctx context.Context, ino uint64) {
	if r := inofs.LookupPinFrom(ctx); r != nil && ino > inofs.RootIno {
		p.PinIno(ino)
		r.RecordPinned(ino)
	}
}

func (p *tryPinningMockFS) Lookup(ctx context.Context, parent uint64, name string) (inofs.Attr, error) {
	attr, err := p.mem.Lookup(ctx, parent, name)
	if err == nil {
		p.recordReceiptPin(ctx, attr.Ino)
	}
	return attr, err
}

func (p *tryPinningMockFS) Create(ctx context.Context, parent uint64, name string, mode uint32, flags uint32) (inofs.Attr, inofs.File, error) {
	attr, f, err := p.mem.Create(ctx, parent, name, mode, flags)
	if err == nil {
		p.recordReceiptPin(ctx, attr.Ino)
	}
	return attr, f, err
}

func (p *tryPinningMockFS) Mkdir(ctx context.Context, parent uint64, name string, mode uint32) (inofs.Attr, error) {
	attr, err := p.mem.Mkdir(ctx, parent, name, mode)
	if err == nil {
		p.recordReceiptPin(ctx, attr.Ino)
	}
	return attr, err
}

func (p *tryPinningMockFS) Symlink(ctx context.Context, parent uint64, name, target string) (inofs.Attr, error) {
	attr, err := p.mem.Symlink(ctx, parent, name, target)
	if err == nil {
		p.recordReceiptPin(ctx, attr.Ino)
	}
	return attr, err
}

func (p *tryPinningMockFS) Link(ctx context.Context, ino, newParent uint64, newName string) (inofs.Attr, error) {
	attr, err := p.mem.Link(ctx, ino, newParent, newName)
	if err == nil {
		p.recordReceiptPin(ctx, attr.Ino)
	}
	return attr, err
}

func (p *tryPinningMockFS) ReadDir(ctx context.Context, ino uint64) ([]inofs.DirEntry, error) {
	entries, err := p.mem.ReadDir(ctx, ino)
	if err == nil {
		for _, e := range entries {
			p.recordReceiptPin(ctx, e.Ino)
		}
	}
	return entries, err
}

func (p *tryPinningMockFS) ReadDirPage(ctx context.Context, ino uint64, cursor string, limit int) (inofs.DirPage, error) {
	entries, err := p.mem.ReadDir(ctx, ino)
	if err != nil {
		return inofs.DirPage{}, err
	}
	page, err := inofs.PaginateDirEntries(entries, cursor, limit)
	if err == nil {
		for _, e := range page.Entries {
			p.recordReceiptPin(ctx, e.Ino)
		}
	}
	return page, err
}

func (p *tryPinningMockFS) BatchCreate(ctx context.Context, items []inofs.BatchCreateItem) ([]inofs.BatchCreateResult, error) {
	res, err := p.mem.BatchCreate(ctx, items)
	if err == nil {
		for _, r := range res {
			if r.Err == nil {
				p.recordReceiptPin(ctx, r.Attr.Ino)
			}
		}
	}
	return res, err
}

func TestWritebackTryPinInoAndLookupPinReceipt(t *testing.T) {
	ctx := context.Background()
	mock := newTryPinningMockFS()

	wb, err := New(mock, Config{
		Policy:              PolicyWriteBack,
		Exclusive:           true,
		FlushInterval:       time.Hour,
		FlushDebounce:       time.Hour,
		WriteCacheFreeRatio: -1,
	})
	if err != nil {
		t.Fatalf("new wb: %v", err)
	}
	if err := wb.Start(ctx); err != nil {
		t.Fatalf("start wb: %v", err)
	}
	t.Cleanup(func() { _ = wb.Stop(ctx) })

	// 1. Discoverable via inofs.As[inofs.TryInodePinner].
	tp, ok := inofs.As[inofs.TryInodePinner](wb)
	if !ok || tp != wb {
		t.Fatalf("expected inofs.As[TryInodePinner](wb) == wb, got ok=%v tp=%v", ok, tp)
	}
	if !wb.TryPinIno(0) || !wb.TryPinIno(inofs.RootIno) {
		t.Fatalf("TryPinIno(<= RootIno) must return true")
	}

	// 2. Deferred Create with LookupPinReceipt acquires tempIno pin atomically;
	// Deferred Lookup with LookupPinReceipt acquires a second pin; both transfer
	// cleanly to realIno on materialization and release cleanly via UnpinIno(tempIno).
	rCreate := inofs.NewLookupPinReceipt()
	tempAttr, tempF, err := wb.Create(inofs.WithLookupPin(ctx, rCreate), inofs.RootIno, "def-receipt.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("deferred create: %v", err)
	}
	if !IsTempIno(tempAttr.Ino) {
		t.Fatalf("expected tempIno, got %d", tempAttr.Ino)
	}
	if !rCreate.Take(tempAttr.Ino) {
		t.Fatalf("expected LookupPinReceipt to record deferred Create tempIno")
	}
	rCreate.ReleaseAll(wb)

	rLookup := inofs.NewLookupPinReceipt()
	lookedAttr, err := wb.Lookup(inofs.WithLookupPin(ctx, rLookup), inofs.RootIno, "def-receipt.txt")
	if err != nil || lookedAttr.Ino != tempAttr.Ino {
		t.Fatalf("deferred lookup: attr=%+v err=%v", lookedAttr, err)
	}
	if !rLookup.Take(tempAttr.Ino) {
		t.Fatalf("expected LookupPinReceipt to record deferred Lookup tempIno")
	}
	rLookup.ReleaseAll(wb)

	// TryPinIno on live unmaterialized tempIno succeeds.
	if !wb.TryPinIno(tempAttr.Ino) {
		t.Fatalf("TryPinIno on live tempIno returned false")
	}
	// Release file handle and materialize; 3 external pins transferred -> underlying pinCount == 1.
	_ = tempF.Release(ctx)
	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("drain: %v", err)
	}
	realAttr, err := mock.mem.Lookup(ctx, inofs.RootIno, "def-receipt.txt")
	if err != nil {
		t.Fatalf("lookup materialized: %v", err)
	}
	if mock.pinCount(realAttr.Ino) != 1 {
		t.Fatalf("materialized realIno pinCount = %d, want 1", mock.pinCount(realAttr.Ino))
	}

	// Lookup after materialization with LookupPinReceipt adopts inner pin under visible tempIno
	// without double-pinning mock!
	rPost := inofs.NewLookupPinReceipt()
	postAttr, err := wb.Lookup(inofs.WithLookupPin(ctx, rPost), inofs.RootIno, "def-receipt.txt")
	if err != nil || postAttr.Ino != tempAttr.Ino {
		t.Fatalf("post-mat lookup: attr=%+v err=%v", postAttr, err)
	}
	if !rPost.Take(tempAttr.Ino) {
		t.Fatalf("expected LookupPinReceipt to record visible tempIno after materialization")
	}
	rPost.ReleaseAll(wb)
	if mock.pinCount(realAttr.Ino) != 1 {
		t.Fatalf("post-mat lookup double-pinned mock: pinCount = %d, want 1", mock.pinCount(realAttr.Ino))
	}

	// Unpin all 4 external pins via tempIno -> underlying pin drops to 0 cleanly!
	for i := range 3 {
		wb.UnpinIno(tempAttr.Ino)
		if mock.pinCount(realAttr.Ino) != 1 {
			t.Fatalf("after unpin %d expected pinCount 1, got %d", i+1, mock.pinCount(realAttr.Ino))
		}
	}
	wb.UnpinIno(tempAttr.Ino)
	if mock.pinCount(realAttr.Ino) != 0 || mock.totalPinned() != 0 {
		t.Fatalf("after final unpin expected 0 pins, got pin=%d total=%d", mock.pinCount(realAttr.Ino), mock.totalPinned())
	}

	// 3. TryPinIno on evicted materialized tempIno / realIno returns false without pinning.
	mock.setEvicted(realAttr.Ino, true)
	if wb.TryPinIno(tempAttr.Ino) || wb.TryPinIno(realAttr.Ino) {
		t.Fatalf("TryPinIno must return false when inner node table evicted the inode")
	}
	if mock.totalPinned() != 0 {
		t.Fatalf("failed TryPinIno leaked pins: %d", mock.totalPinned())
	}
	mock.setEvicted(realAttr.Ino, false)
	if !wb.TryPinIno(tempAttr.Ino) {
		t.Fatalf("TryPinIno must return true when inner node is live")
	}
	if mock.pinCount(realAttr.Ino) != 1 {
		t.Fatalf("TryPinIno pinCount = %d, want 1", mock.pinCount(realAttr.Ino))
	}
	wb.UnpinIno(tempAttr.Ino)
	if mock.totalPinned() != 0 {
		t.Fatalf("after unpin expected 0 pins, got %d", mock.totalPinned())
	}

	// 4. TryPinIno on unlinked tempIno returns false.
	unlinkedAttr, uf, err := wb.Create(ctx, inofs.RootIno, "to-unlink.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("create to-unlink: %v", err)
	}
	_ = uf.Release(ctx)
	if err := wb.Unlink(ctx, inofs.RootIno, "to-unlink.txt"); err != nil {
		t.Fatalf("unlink to-unlink: %v", err)
	}
	if wb.TryPinIno(unlinkedAttr.Ino) {
		t.Fatalf("TryPinIno on unlinked tempIno must return false")
	}

	// 5. Mkdir, Symlink, Link, ReadDir, and ReadDirPage with LookupPinReceipt:
	// zero pin leaks after ReleaseAll(wb).
	rDir := inofs.NewLookupPinReceipt()
	dirAttr, err := wb.Mkdir(inofs.WithLookupPin(ctx, rDir), inofs.RootIno, "pin-dir", 0o755)
	if err != nil || !rDir.Take(dirAttr.Ino) {
		t.Fatalf("Mkdir with receipt: attr=%+v err=%v", dirAttr, err)
	}
	if mock.pinCount(dirAttr.Ino) != 1 {
		t.Fatalf("Mkdir pinCount = %d, want 1", mock.pinCount(dirAttr.Ino))
	}
	wb.UnpinIno(dirAttr.Ino)

	rSym := inofs.NewLookupPinReceipt()
	symAttr, err := wb.Symlink(inofs.WithLookupPin(ctx, rSym), inofs.RootIno, "pin-sym", "def-receipt.txt")
	if err != nil || !rSym.Take(symAttr.Ino) {
		t.Fatalf("Symlink with receipt: attr=%+v err=%v", symAttr, err)
	}
	wb.UnpinIno(symAttr.Ino)

	rLink := inofs.NewLookupPinReceipt()
	linkAttr, err := wb.Link(inofs.WithLookupPin(ctx, rLink), tempAttr.Ino, inofs.RootIno, "pin-link")
	if err != nil || !rLink.Take(linkAttr.Ino) {
		t.Fatalf("Link with receipt: attr=%+v err=%v", linkAttr, err)
	}
	wb.UnpinIno(linkAttr.Ino)

	rRD := inofs.NewLookupPinReceipt()
	entries, err := wb.ReadDir(inofs.WithLookupPin(ctx, rRD), inofs.RootIno)
	if err != nil || len(entries) == 0 {
		t.Fatalf("ReadDir with receipt: len=%d err=%v", len(entries), err)
	}
	rRD.ReleaseAll(wb)

	rPage := inofs.NewLookupPinReceipt()
	page, err := wb.ReadDirPage(inofs.WithLookupPin(ctx, rPage), inofs.RootIno, "", 2)
	if err != nil || len(page.Entries) != 2 {
		t.Fatalf("ReadDirPage with receipt: len=%d err=%v", len(page.Entries), err)
	}
	rPage.ReleaseAll(wb)

	if mock.totalPinned() != 0 {
		t.Fatalf("LookupPinReceipt operations leaked %d pins on mock", mock.totalPinned())
	}
}

/* Round-4 Regression Tests: P0-1 ErrNotFound Defense-in-Depth, P1-2 In-Flight Predecessor WAL, P1-3 RemoteSyncer */

type writeNotFoundMockFS struct {
	inofs.BaseFS
	mem *inofs.MemFS

	mu          sync.Mutex
	writeErr    error
	getAttrErr  error
	setAttrErr  error
	fsyncCount  atomic.Int64
	writeCount  atomic.Int64
}

var (
	_ inofs.NodeIDResolver = (*writeNotFoundMockFS)(nil)
	_ inofs.BatchWriter    = (*writeNotFoundMockFS)(nil)
	_ inofs.BatchCreator   = (*writeNotFoundMockFS)(nil)
)

func newWriteNotFoundMockFS() *writeNotFoundMockFS {
	mem := inofs.NewMemFS()
	return &writeNotFoundMockFS{
		BaseFS: inofs.BaseFS{Inner: mem},
		mem:    mem,
	}
}

func (m *writeNotFoundMockFS) ResolveNodeID(ino uint64) (string, bool) {
	return m.mem.ResolveNodeID(ino)
}

func (m *writeNotFoundMockFS) InternNodeID(ctx context.Context, nodeID string) (uint64, error) {
	return m.mem.InternNodeID(ctx, nodeID)
}

func (m *writeNotFoundMockFS) GetAttr(ctx context.Context, ino uint64) (inofs.Attr, error) {
	m.mu.Lock()
	err := m.getAttrErr
	m.mu.Unlock()
	if err != nil {
		return inofs.Attr{}, err
	}
	return m.mem.GetAttr(ctx, ino)
}

func (m *writeNotFoundMockFS) SetAttr(ctx context.Context, ino uint64, req inofs.SetAttrRequest) (inofs.Attr, error) {
	m.mu.Lock()
	err := m.setAttrErr
	m.mu.Unlock()
	if err != nil {
		return inofs.Attr{}, err
	}
	return m.mem.SetAttr(ctx, ino, req)
}

func (m *writeNotFoundMockFS) WriteSegments(ctx context.Context, ino uint64, segments []inofs.WriteSegment, expectedSize *int64) (inofs.Attr, error) {
	m.writeCount.Add(1)
	m.mu.Lock()
	err := m.writeErr
	m.mu.Unlock()
	if err != nil {
		return inofs.Attr{}, err
	}
	return m.mem.WriteSegments(ctx, ino, segments, expectedSize)
}

func (m *writeNotFoundMockFS) BatchCreate(ctx context.Context, items []inofs.BatchCreateItem) ([]inofs.BatchCreateResult, error) {
	return m.mem.BatchCreate(ctx, items)
}

func (m *writeNotFoundMockFS) Fsync(ctx context.Context, ino uint64, dataSync bool) error {
	m.fsyncCount.Add(1)
	return m.mem.Fsync(ctx, ino, dataSync)
}

func TestWriteNotFoundWhileInodeLivePreservesDirtyAndWAL(t *testing.T) {
	ctx := context.Background()

	t.Run("fsync_strict_and_recover_fail_and_preserve_wal_when_getattr_shows_live_inode", func(t *testing.T) {
		mock := newWriteNotFoundMockFS()
		cacheDir := t.TempDir()

		seedAttr, sf, err := mock.mem.Create(ctx, inofs.RootIno, "live-404.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("seed create: %v", err)
		}
		if _, err := sf.WriteAt(ctx, 0, []byte("seed")); err != nil {
			t.Fatalf("seed write: %v", err)
		}
		_ = sf.Release(ctx)

		wb1, err := New(mock, Config{
			Policy:              PolicyWriteBack,
			SyncMode:            SyncStrict,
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

		payload := []byte("must-not-be-dropped-on-spurious-404")
		if _, err := wb1.WriteAt(ctx, seedAttr.Ino, 0, payload); err != nil {
			t.Fatalf("write: %v", err)
		}
		if err := wb1.Flush(ctx, seedAttr.Ino); err != nil {
			t.Fatalf("flush (stage WAL): %v", err)
		}
		if wb1.StagedCount() != 1 {
			t.Fatalf("expected 1 staged WAL, got %d", wb1.StagedCount())
		}

		// WriteSegments returns ErrNotFound while GetAttr still returns the live inode!
		mock.mu.Lock()
		mock.writeErr = inofs.ErrNotFound
		mock.mu.Unlock()

		// 1. SyncStrict Fsync MUST fail (wrapping ErrStale), preserve dirty buffer and WAL!
		if err := wb1.Fsync(ctx, seedAttr.Ino, false); !errors.Is(err, inofs.ErrStale) {
			t.Fatalf("Fsync(SyncStrict) with spurious WriteSegments ErrNotFound = %v, want ErrStale", err)
		}
		if wb1.StagedCount() != 1 || !wb1.HasLocalStage(seedAttr.Ino) {
			t.Fatalf("Fsync dropped WAL on spurious ErrNotFound: staged=%d has=%v", wb1.StagedCount(), wb1.HasLocalStage(seedAttr.Ino))
		}
		got := make([]byte, len(payload))
		n, rerr := wb1.ReadAt(ctx, seedAttr.Ino, 0, got)
		if rerr != nil || n != len(payload) || !bytes.Equal(got, payload) {
			t.Fatalf("Fsync dropped dirty buffer on spurious ErrNotFound: n=%d got=%q err=%v", n, got[:n], rerr)
		}

		// Crash wb1 without draining; WAL stays on disk.
		wb1.bgCancel()
		wb1.bgWG.Wait()

		// 2. Restart / Recover MUST ALSO fail (wrapping ErrStale) and preserve WAL!
		wb2, err := New(mock, Config{
			Policy:              PolicyWriteBack,
			SyncMode:            SyncStrict,
			CacheDir:            cacheDir,
			WriteCacheFreeRatio: -1,
		})
		if err != nil {
			t.Fatalf("new wb2: %v", err)
		}
		if err := wb2.Start(ctx); !errors.Is(err, inofs.ErrStale) {
			t.Fatalf("Start/Recover with spurious WriteSegments ErrNotFound = %v, want ErrStale", err)
		}
		if wb2.StagedCount() != 1 {
			t.Fatalf("Recover dropped WAL on spurious ErrNotFound: staged=%d, want 1", wb2.StagedCount())
		}
		if rs := wb2.RecoverStats(); rs.FailedFiles != 1 || rs.StaleRemoved != 0 {
			t.Fatalf("unexpected recovery stats on spurious ErrNotFound: %+v", rs)
		}
		_ = wb2.Stop(ctx)

		// 3. Clearing the spurious WriteSegments fault lets next Start recover the preserved payload!
		mock.mu.Lock()
		mock.writeErr = nil
		mock.mu.Unlock()

		wb3, err := New(mock, Config{
			Policy:              PolicyWriteBack,
			SyncMode:            SyncStrict,
			CacheDir:            cacheDir,
			WriteCacheFreeRatio: -1,
		})
		if err != nil {
			t.Fatalf("new wb3: %v", err)
		}
		if err := wb3.Start(ctx); err != nil {
			t.Fatalf("Start after clearing spurious 404 = %v, want nil", err)
		}
		t.Cleanup(func() { _ = wb3.Stop(ctx) })
		if wb3.StagedCount() != 0 {
			t.Fatalf("expected 0 WAL after clean recovery, got %d", wb3.StagedCount())
		}
		raw, _ := mock.mem.BatchRead(ctx, []uint64{seedAttr.Ino})
		if !bytes.Equal(raw[seedAttr.Ino], payload) {
			t.Fatalf("recovered payload = %q, want %q", raw[seedAttr.Ino], payload)
		}
	})

	t.Run("transient_getattr_error_after_write_not_found_preserves_dirty_and_wal", func(t *testing.T) {
		mock := newWriteNotFoundMockFS()
		cacheDir := t.TempDir()
		err504 := errors.New("http 504 verifying inode")

		seedAttr, sf, err := mock.mem.Create(ctx, inofs.RootIno, "transient-404.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("seed create: %v", err)
		}
		_ = sf.Release(ctx)

		wb, err := New(mock, Config{
			Policy:              PolicyWriteBack,
			SyncMode:            SyncStrict,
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

		if _, err := wb.WriteAt(ctx, seedAttr.Ino, 0, []byte("keep-me")); err != nil {
			t.Fatalf("write: %v", err)
		}
		if err := wb.Flush(ctx, seedAttr.Ino); err != nil {
			t.Fatalf("flush: %v", err)
		}

		mock.mu.Lock()
		mock.writeErr = inofs.ErrNotFound
		mock.getAttrErr = err504
		mock.mu.Unlock()

		if err := wb.Fsync(ctx, seedAttr.Ino, false); !errors.Is(err, err504) {
			t.Fatalf("Fsync with write 404 + GetAttr 504 = %v, want %v", err, err504)
		}
		if wb.StagedCount() != 1 {
			t.Fatalf("transient GetAttr error dropped WAL: staged=%d", wb.StagedCount())
		}

		mock.mu.Lock()
		mock.writeErr = nil
		mock.getAttrErr = nil
		mock.mu.Unlock()
		if err := wb.Stop(ctx); err != nil {
			t.Fatalf("stop: %v", err)
		}
		raw, _ := mock.mem.BatchRead(ctx, []uint64{seedAttr.Ino})
		if string(raw[seedAttr.Ino]) != "keep-me" {
			t.Fatalf("final payload = %q, want keep-me", raw[seedAttr.Ino])
		}
	})
}

func writeLegacyV2WAL(t *testing.T, stageDir, name string, meta stageRecordMeta, segs []inofs.WriteSegment) {
	t.Helper()
	if err := os.MkdirAll(stageDir, 0o755); err != nil {
		t.Fatalf("mkdir staging: %v", err)
	}
	var payload bytes.Buffer
	var hdr [walHeaderBytes]byte
	copy(hdr[0:8], walMagic[:])
	binary.LittleEndian.PutUint16(hdr[12:14], 2) // version 2
	hdr[14] = meta.Kind
	hdr[15] = 0

	metaNoPrior := meta
	metaNoPrior.clearPrior()
	if err := writeStageMeta(&payload, metaNoPrior); err != nil {
		t.Fatalf("writeStageMeta v2: %v", err)
	}
	_ = writeUint32(&payload, uint32(len(segs)))
	var segHdr [12]byte
	for _, s := range segs {
		binary.LittleEndian.PutUint64(segHdr[0:8], uint64(s.Offset))
		binary.LittleEndian.PutUint32(segHdr[8:12], uint32(len(s.Data)))
		payload.Write(segHdr[:])
		payload.Write(s.Data)
	}

	hasher := crc32.NewIEEE()
	_, _ = hasher.Write(hdr[12:16])
	_, _ = hasher.Write(payload.Bytes())
	binary.LittleEndian.PutUint32(hdr[8:12], hasher.Sum32())

	var full bytes.Buffer
	full.Write(hdr[:])
	full.Write(payload.Bytes())
	if err := os.WriteFile(filepath.Join(stageDir, name), full.Bytes(), 0o600); err != nil {
		t.Fatalf("write v2 WAL: %v", err)
	}
}

func TestInFlightPredecessorWALRecovery(t *testing.T) {
	ctx := context.Background()

	type writeCallDetail struct {
		opts         inofs.WriteCASOptions
		segs         []inofs.WriteSegment
		expectedSize *int64
	}

	// setupDoubleFsyncCrash drives the exact PR1203 double-fsync crash window:
	//   initial extent file ("init", rev 2)
	//   -> write "oldA" + Fsync(interactive) -> async flush starts under K1
	//   -> if commitOldA: server commits "oldA" (rev 2 -> 3) and pauses before returning
	//   -> else: flush pauses BEFORE committing "oldA" (remote stays at rev 2)
	//   -> while K1 is still in-flight, write "newA" + Fsync(interactive) (K2 != K1, PriorOpID = K1)
	//   -> crash child (bgCancel without Drain).
	setupDoubleFsyncCrash := func(t *testing.T, commitOldA bool) (*casMockFS, string, inofs.Attr, string, string) {
		t.Helper()
		mock := newCASMockFS()
		cacheDir := t.TempDir()

		seedAttr, sf, err := mock.mem.Create(ctx, inofs.RootIno, "pr1203.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("seed create: %v", err)
		}
		if _, err := sf.WriteAt(ctx, 0, []byte("init")); err != nil {
			t.Fatalf("seed write: %v", err)
		}
		_ = sf.Release(ctx)
		mock.setStorageType(seedAttr.Ino, "extent")
		initAttr, err := mock.GetAttr(ctx, seedAttr.Ino)
		if err != nil || initAttr.Revision != 2 {
			t.Fatalf("init attr = %+v err=%v, want rev 2", initAttr, err)
		}

		wb1, err := New(mock, Config{
			Policy:              PolicyWriteBack,
			SyncMode:            SyncInteractive,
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

		if _, err := wb1.WriteAt(ctx, seedAttr.Ino, 0, []byte("oldA")); err != nil {
			t.Fatalf("write oldA: %v", err)
		}

		inFlightPaused := make(chan struct{})
		releaseInFlight := make(chan struct{})
		var oldAKey atomic.Value
		mock.mu.Lock()
		mock.onWriteSegs = func(wctx context.Context, ino uint64, segments []inofs.WriteSegment, expectedSize *int64) error {
			opts, _ := inofs.WriteCASFrom(wctx)
			oldAKey.Store(opts.IdempotencyKey)
			if commitOldA {
				attr, werr := mock.mem.WriteSegments(wctx, ino, segments, expectedSize)
				if werr != nil {
					return werr
				}
				attr.StorageType = "extent"
				mock.mu.Lock()
				mock.committedKeys[opts.IdempotencyKey] = attr
				mock.mu.Unlock()
			}
			close(inFlightPaused)
			<-releaseInFlight
			return io.ErrUnexpectedEOF
		}
		mock.mu.Unlock()

		if err := wb1.Fsync(ctx, seedAttr.Ino, false); err != nil {
			close(releaseInFlight)
			t.Fatalf("fsync oldA: %v", err)
		}
		select {
		case <-inFlightPaused:
		case <-time.After(2 * time.Second):
			close(releaseInFlight)
			t.Fatalf("timed out waiting for oldA in-flight flush")
		}
		k1, _ := oldAKey.Load().(string)
		if k1 == "" {
			close(releaseInFlight)
			t.Fatalf("expected non-empty K1")
		}

		// Second mutation + interactive Fsync while K1 is still in flight.
		if _, err := wb1.WriteAt(ctx, seedAttr.Ino, 0, []byte("newA")); err != nil {
			close(releaseInFlight)
			t.Fatalf("write newA: %v", err)
		}
		if err := wb1.Fsync(ctx, seedAttr.Ino, false); err != nil {
			close(releaseInFlight)
			t.Fatalf("fsync newA: %v", err)
		}

		walFiles, _, err := wb1.stage.scanForRecovery()
		if err != nil || len(walFiles) != 1 {
			close(releaseInFlight)
			t.Fatalf("scanForRecovery: files=%v err=%v", walFiles, err)
		}
		rawWAL, err := os.ReadFile(filepath.Join(cacheDir, "staging", walFiles[0]))
		if err != nil {
			close(releaseInFlight)
			t.Fatalf("read WAL: %v", err)
		}
		if !bytes.HasSuffix(rawWAL, []byte("newA")) {
			close(releaseInFlight)
			t.Fatalf("WAL must end with main payload %q", "newA")
		}
		rd, err := wb1.stage.verifyAndOpen(walFiles[0])
		if err != nil {
			close(releaseInFlight)
			t.Fatalf("verifyAndOpen: %v", err)
		}
		k2 := rd.meta.OpID
		if !rd.meta.hasPrior() || rd.meta.PriorOpID != k1 || k2 == k1 || rd.meta.BaseRevision != 2 {
			rd.close()
			close(releaseInFlight)
			t.Fatalf("unexpected WAL meta: %+v (want PriorOpID=%q BaseRev=2 OpID!=K1)", rd.meta, k1)
		}
		rd.close()

		// Simulate abrupt child exit (no Drain).
		wb1.bgCancel()
		close(releaseInFlight)
		wb1.bgWG.Wait()

		mock.mu.Lock()
		mock.onWriteSegs = nil
		mock.mu.Unlock()
		return mock, cacheDir, initAttr, k1, k2
	}

	t.Run("single_client_double_fsync_recovers_newA_automatically", func(t *testing.T) {
		mock, cacheDir, seedAttr, k1, k2 := setupDoubleFsyncCrash(t, true)

		var details []writeCallDetail
		mock.mu.Lock()
		mock.onWriteSegs = func(wctx context.Context, _ uint64, segments []inofs.WriteSegment, expectedSize *int64) error {
			opts, _ := inofs.WriteCASFrom(wctx)
			copiedSegs := make([]inofs.WriteSegment, len(segments))
			for i, s := range segments {
				copiedSegs[i] = inofs.WriteSegment{Offset: s.Offset, Data: append([]byte(nil), s.Data...)}
			}
			var expCopy *int64
			if expectedSize != nil {
				v := *expectedSize
				expCopy = &v
			}
			details = append(details, writeCallDetail{opts: opts, segs: copiedSegs, expectedSize: expCopy})
			return nil
		}
		mock.mu.Unlock()

		wb2, err := New(mock, Config{
			Policy:              PolicyWriteBack,
			CacheDir:            cacheDir,
			WriteCacheFreeRatio: -1,
		})
		if err != nil {
			t.Fatalf("new wb2: %v", err)
		}
		if err := wb2.Start(ctx); err != nil {
			t.Fatalf("unattended restart err = %v, want nil", err)
		}
		t.Cleanup(func() { _ = wb2.Stop(ctx) })

		if wb2.StagedCount() != 0 {
			t.Fatalf("staged count = %d, want 0", wb2.StagedCount())
		}
		raw, _ := mock.mem.BatchRead(ctx, []uint64{seedAttr.Ino})
		if string(raw[seedAttr.Ino]) != "newA" {
			t.Fatalf("recovered remote = %q, want newA", raw[seedAttr.Ino])
		}
		finalAttr, err := mock.GetAttr(ctx, seedAttr.Ino)
		if err != nil || finalAttr.Revision != 4 {
			t.Fatalf("final attr = %+v err=%v, want rev 4", finalAttr, err)
		}

		// Verify exact recovery sequence:
		// Call 0 (predecessor probe): Strict=true, ExpectedRevision=2, IdempotencyKey=K1, payload="oldA" (already committed -> hit committedKeys).
		// Call 1 (main commit): Strict=true, ExpectedRevision=3, IdempotencyKey=K2, payload="newA", expectedSize=nil.
		calls := mock.recordedCalls()
		if len(calls) < 2 {
			t.Fatalf("expected >= 2 calls, got %+v", calls)
		}
		probeCall := calls[len(calls)-2]
		mainCall := calls[len(calls)-1]
		if !probeCall.opts.Strict || probeCall.opts.ExpectedRevision != 2 || probeCall.opts.IdempotencyKey != k1 {
			t.Fatalf("unexpected prior probe CAS opts: %+v (want Strict=true Rev=2 Key=%q)", probeCall.opts, k1)
		}
		if !mainCall.opts.Strict || mainCall.opts.ExpectedRevision != 3 || mainCall.opts.IdempotencyKey != k2 {
			t.Fatalf("unexpected main replay CAS opts: %+v (want Strict=true Rev=3 Key=%q)", mainCall.opts, k2)
		}
		// onWriteSegs runs only for non-cached mainCall in casMockFS; verify mainCall payload & expectedSize.
		if len(details) != 1 || len(details[0].segs) != 1 || string(details[0].segs[0].Data) != "newA" || details[0].expectedSize != nil {
			t.Fatalf("unexpected main WriteSegments detail: %+v", details)
		}
	})

	t.Run("writer_b_after_predecessor_refuses_overwrite_and_preserves_wal", func(t *testing.T) {
		mock, cacheDir, seedAttr, _, _ := setupDoubleFsyncCrash(t, true)

		// Writer B commits "newB" at rev 4 AFTER our predecessor committed "oldA" at rev 3.
		newBSz := int64(len("newB"))
		bAttr, err := mock.mem.WriteSegments(ctx, seedAttr.Ino, []inofs.WriteSegment{{Offset: 0, Data: []byte("newB")}}, &newBSz)
		if err != nil || bAttr.Revision != 4 {
			t.Fatalf("writer B commit: attr=%+v err=%v", bAttr, err)
		}

		wb2, err := New(mock, Config{
			Policy:              PolicyWriteBack,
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
		if wb2.StagedCount() != 1 {
			t.Fatalf("expected WAL preserved when Writer B advanced rev beyond predecessor, staged=%d", wb2.StagedCount())
		}
		raw, _ := mock.mem.BatchRead(ctx, []uint64{seedAttr.Ino})
		if string(raw[seedAttr.Ino]) != "newB" {
			t.Fatalf("Writer B overwritten: got %q, want newB", raw[seedAttr.Ino])
		}
	})

	t.Run("predecessor_uncommitted_and_writer_b_committed_refuses_overwrite", func(t *testing.T) {
		mock, cacheDir, seedAttr, _, _ := setupDoubleFsyncCrash(t, false)

		// oldA NEVER committed (remote was rev 2); Writer B commits "newB" at rev 3!
		newBSz := int64(len("newB"))
		bAttr, err := mock.mem.WriteSegments(ctx, seedAttr.Ino, []inofs.WriteSegment{{Offset: 0, Data: []byte("newB")}}, &newBSz)
		if err != nil || bAttr.Revision != 3 {
			t.Fatalf("writer B commit: attr=%+v err=%v", bAttr, err)
		}

		wb2, err := New(mock, Config{
			Policy:              PolicyWriteBack,
			CacheDir:            cacheDir,
			WriteCacheFreeRatio: -1,
		})
		if err != nil {
			t.Fatalf("new wb2: %v", err)
		}
		recErr := wb2.Start(ctx)
		t.Cleanup(func() { _ = wb2.Stop(ctx) })

		if !errors.Is(recErr, ErrRecoveryConflict) || !errors.Is(recErr, inofs.ErrConflictRevision) {
			t.Fatalf("Recover err = %v, want ErrRecoveryConflict wrapping ErrConflictRevision", recErr)
		}
		if wb2.StagedCount() != 1 {
			t.Fatalf("expected WAL preserved when oldA never committed and Writer B wrote, staged=%d", wb2.StagedCount())
		}
		raw, _ := mock.mem.BatchRead(ctx, []uint64{seedAttr.Ino})
		if string(raw[seedAttr.Ino]) != "newB" {
			t.Fatalf("Writer B overwritten: got %q, want newB", raw[seedAttr.Ino])
		}
	})

	t.Run("predecessor_uncommitted_and_remote_unchanged_skips_prior_and_commits_newA", func(t *testing.T) {
		mock, cacheDir, seedAttr, _, k2 := setupDoubleFsyncCrash(t, false)

		wb2, err := New(mock, Config{
			Policy:              PolicyWriteBack,
			CacheDir:            cacheDir,
			WriteCacheFreeRatio: -1,
		})
		if err != nil {
			t.Fatalf("new wb2: %v", err)
		}
		if err := wb2.Start(ctx); err != nil {
			t.Fatalf("Start when oldA never committed = %v, want nil", err)
		}
		t.Cleanup(func() { _ = wb2.Stop(ctx) })

		if wb2.StagedCount() != 0 {
			t.Fatalf("expected 0 WAL after clean recovery, got %d", wb2.StagedCount())
		}
		raw, _ := mock.mem.BatchRead(ctx, []uint64{seedAttr.Ino})
		if string(raw[seedAttr.Ino]) != "newA" {
			t.Fatalf("remote content = %q, want newA", raw[seedAttr.Ino])
		}
		calls := mock.recordedCalls()
		last := calls[len(calls)-1]
		if !last.opts.Strict || last.opts.ExpectedRevision != 2 || last.opts.IdempotencyKey != k2 {
			t.Fatalf("expected direct replay of K2 at rev 2, got %+v", last.opts)
		}
	})

	t.Run("multi_batch_predecessor_partial_commit_stops_at_remote_rev", func(t *testing.T) {
		mock := newCASMockFS()
		cacheDir := t.TempDir()

		seedAttr, sf, err := mock.mem.Create(ctx, inofs.RootIno, "multi-prior.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("seed create: %v", err)
		}
		if _, err := sf.WriteAt(ctx, 0, []byte("seed")); err != nil {
			t.Fatalf("seed write: %v", err)
		}
		_ = sf.Release(ctx)
		mock.setStorageType(seedAttr.Ino, "extent")

		wb1, err := New(mock, Config{
			Policy:              PolicyWriteBack,
			SyncMode:            SyncInteractive,
			MaxSegmentBytes:     64 * 1024,
			StreamingChunkBytes: -1,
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

		// Write 100 KiB "oldA" -> splits into 2 batches at MaxSegmentBytes=64 KiB (K1:s0 and K1:s1).
		oldData := bytes.Repeat([]byte("A"), 100*1024)
		if _, err := wb1.WriteAt(ctx, seedAttr.Ino, 0, oldData); err != nil {
			t.Fatalf("write oldA: %v", err)
		}

		var batchCall atomic.Int32
		batch0Committed := make(chan struct{})
		releaseBatch1 := make(chan struct{})
		mock.mu.Lock()
		mock.onWriteSegs = func(wctx context.Context, ino uint64, segments []inofs.WriteSegment, expectedSize *int64) error {
			n := batchCall.Add(1)
			if n == 1 {
				// Let batch 0 commit normally (rev 2 -> 3), recording K1:s0 in committedKeys.
				return nil
			}
			// Pause on batch 1 BEFORE committing (remote stays at rev 3, size 64 KiB).
			close(batch0Committed)
			<-releaseBatch1
			return io.ErrUnexpectedEOF
		}
		mock.mu.Unlock()

		if err := wb1.Fsync(ctx, seedAttr.Ino, false); err != nil {
			close(releaseBatch1)
			t.Fatalf("fsync oldA: %v", err)
		}
		select {
		case <-batch0Committed:
		case <-time.After(2 * time.Second):
			close(releaseBatch1)
			t.Fatalf("timed out waiting for batch 0 commit")
		}

		// While batch 1 is paused, write newer 100 KiB "B" payload + Fsync(interactive).
		newData := bytes.Repeat([]byte("B"), 100*1024)
		if _, err := wb1.WriteAt(ctx, seedAttr.Ino, 0, newData); err != nil {
			close(releaseBatch1)
			t.Fatalf("write newA: %v", err)
		}
		if err := wb1.Fsync(ctx, seedAttr.Ino, false); err != nil {
			close(releaseBatch1)
			t.Fatalf("fsync newA: %v", err)
		}

		wb1.bgCancel()
		close(releaseBatch1)
		wb1.bgWG.Wait()

		mock.mu.Lock()
		mock.onWriteSegs = nil
		mock.mu.Unlock()

		wb2, err := New(mock, Config{
			Policy:              PolicyWriteBack,
			MaxSegmentBytes:     64 * 1024,
			StreamingChunkBytes: -1,
			CacheDir:            cacheDir,
			WriteCacheFreeRatio: -1,
		})
		if err != nil {
			t.Fatalf("new wb2: %v", err)
		}
		if err := wb2.Start(ctx); err != nil {
			t.Fatalf("multi-batch partial predecessor restart err = %v, want nil", err)
		}
		t.Cleanup(func() { _ = wb2.Stop(ctx) })

		if wb2.StagedCount() != 0 {
			t.Fatalf("expected 0 WAL remaining, got %d", wb2.StagedCount())
		}
		raw, _ := mock.mem.BatchRead(ctx, []uint64{seedAttr.Ino})
		if !bytes.Equal(raw[seedAttr.Ino], newData) {
			t.Fatalf("recovered multi-batch content mismatch: len=%d want=%d", len(raw[seedAttr.Ino]), len(newData))
		}
	})

	t.Run("v2_wal_backward_compatibility", func(t *testing.T) {
		mem := inofs.NewMemFS()
		cacheDir := t.TempDir()
		stageDir := filepath.Join(cacheDir, "staging")

		seedAttr, sf, err := mem.Create(ctx, inofs.RootIno, "legacy-v2.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("seed create: %v", err)
		}
		_ = sf.Release(ctx)
		nodeID, _ := mem.ResolveNodeID(seedAttr.Ino)

		writeLegacyV2WAL(t, stageDir, "00000000000000000001-v2.wal", stageRecordMeta{
			Kind:         stageKindNode,
			NodeID:       nodeID,
			Flags:        stageFlagHasBaseRev,
			BaseRevision: seedAttr.Revision,
			OpID:         newStageOpID(),
			LogicalSize:  10,
		}, []inofs.WriteSegment{{Offset: 0, Data: []byte("v2-payload")}})

		wb, err := New(mem, Config{
			Policy:              PolicyWriteBack,
			CacheDir:            cacheDir,
			WriteCacheFreeRatio: -1,
		})
		if err != nil {
			t.Fatalf("new wb: %v", err)
		}
		if err := wb.Start(ctx); err != nil {
			t.Fatalf("v2 WAL replay err = %v, want nil", err)
		}
		t.Cleanup(func() { _ = wb.Stop(ctx) })

		if wb.StagedCount() != 0 {
			t.Fatalf("expected 0 staged WAL after v2 replay, got %d", wb.StagedCount())
		}
		raw, _ := mem.BatchRead(ctx, []uint64{seedAttr.Ino})
		if string(raw[seedAttr.Ino]) != "v2-payload" {
			t.Fatalf("v2 replay content = %q, want v2-payload", raw[seedAttr.Ino])
		}
	})
}

func TestWritebackSyncRemoteBarrier(t *testing.T) {
	ctx := context.Background()

	for _, tc := range []struct {
		name     string
		syncMode SyncMode
	}{
		{name: "writeback_interactive", syncMode: SyncInteractive},
		{name: "writeback_strict", syncMode: SyncStrict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := newWriteNotFoundMockFS()
			cacheDir := t.TempDir()

			wb, err := New(mock, Config{
				Policy:              PolicyWriteBack,
				SyncMode:            tc.syncMode,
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
			t.Cleanup(func() { _ = wb.Stop(ctx) })

			// Discoverable via inofs.As[inofs.RemoteSyncer].
			syncer, ok := inofs.As[inofs.RemoteSyncer](wb)
			if !ok || syncer != wb {
				t.Fatalf("expected inofs.As[RemoteSyncer](wb) == wb, got ok=%v syncer=%v", ok, syncer)
			}

			// 1. Deferred create + write + metadata SetAttr + Flush + Release leaves remote absent.
			attr, f, err := wb.Create(ctx, inofs.RootIno, "barrier-new.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
			if err != nil {
				t.Fatalf("create: %v", err)
			}
			if !IsTempIno(attr.Ino) {
				t.Fatalf("expected tempIno, got %d", attr.Ino)
			}
			payload := []byte("remote-sync-barrier-payload")
			if _, err := f.WriteAt(ctx, 0, payload); err != nil {
				t.Fatalf("write: %v", err)
			}
			newMode := uint32(0o600)
			if _, err := wb.SetAttr(ctx, attr.Ino, inofs.SetAttrRequest{Mode: &newMode}); err != nil {
				t.Fatalf("setattr mode: %v", err)
			}
			if err := f.Flush(ctx); err != nil {
				t.Fatalf("flush: %v", err)
			}
			if err := f.Release(ctx); err != nil {
				t.Fatalf("release: %v", err)
			}
			// Remote must still not see the file before SyncRemote.
			if _, err := mock.mem.Lookup(ctx, inofs.RootIno, "barrier-new.txt"); !errors.Is(err, inofs.ErrNotFound) {
				t.Fatalf("expected barrier-new.txt absent on Inner before SyncRemote, err=%v", err)
			}

			// SyncRemote immediately materializes and commits full bytes + metadata + Inner.Fsync!
			fsyncsBefore := mock.fsyncCount.Load()
			if err := syncer.SyncRemote(ctx, attr.Ino); err != nil {
				t.Fatalf("SyncRemote(deferred): %v", err)
			}
			if mock.fsyncCount.Load() != fsyncsBefore+1 {
				t.Fatalf("expected Inner.Fsync called once, before=%d after=%d", fsyncsBefore, mock.fsyncCount.Load())
			}
			remoteAttr, err := mock.mem.Lookup(ctx, inofs.RootIno, "barrier-new.txt")
			if err != nil {
				t.Fatalf("lookup on Inner after SyncRemote: %v", err)
			}
			if remoteAttr.Mode != 0o600 || remoteAttr.Size != int64(len(payload)) {
				t.Fatalf("remote attr after SyncRemote = %+v, want mode=0600 size=%d", remoteAttr, len(payload))
			}
			raw, _ := mock.mem.BatchRead(ctx, []uint64{remoteAttr.Ino})
			if !bytes.Equal(raw[remoteAttr.Ino], payload) {
				t.Fatalf("remote bytes after SyncRemote = %q, want %q", raw[remoteAttr.Ino], payload)
			}

			// 2. Subsequent update on existing materialized file + Flush + Release leaves remote stale;
			// SyncRemote immediately pushes updated bytes + metadata to Inner!
			f2, err := wb.Open(ctx, attr.Ino, uint32(os.O_RDWR))
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			updated := []byte("remote-sync-barrier-updated-v2!!")
			if _, err := f2.WriteAt(ctx, 0, updated); err != nil {
				t.Fatalf("write updated: %v", err)
			}
			mode2 := uint32(0o640)
			if _, err := wb.SetAttr(ctx, attr.Ino, inofs.SetAttrRequest{Mode: &mode2}); err != nil {
				t.Fatalf("setattr mode2: %v", err)
			}
			if err := f2.Flush(ctx); err != nil {
				t.Fatalf("flush2: %v", err)
			}
			if err := f2.Release(ctx); err != nil {
				t.Fatalf("release2: %v", err)
			}
			rawMid, _ := mock.mem.BatchRead(ctx, []uint64{remoteAttr.Ino})
			if !bytes.Equal(rawMid[remoteAttr.Ino], payload) {
				t.Fatalf("expected remote still behind before SyncRemote, got %q", rawMid[remoteAttr.Ino])
			}

			if err := syncer.SyncRemote(ctx, attr.Ino); err != nil {
				t.Fatalf("SyncRemote(updated): %v", err)
			}
			remoteAttr2, err := mock.mem.GetAttr(ctx, remoteAttr.Ino)
			if err != nil || remoteAttr2.Mode != 0o640 || remoteAttr2.Size != int64(len(updated)) {
				t.Fatalf("remote attr2 after SyncRemote = %+v err=%v, want mode=0640 size=%d", remoteAttr2, err, len(updated))
			}
			raw2, _ := mock.mem.BatchRead(ctx, []uint64{remoteAttr.Ino})
			if !bytes.Equal(raw2[remoteAttr.Ino], updated) {
				t.Fatalf("remote bytes2 after SyncRemote = %q, want %q", raw2[remoteAttr.Ino], updated)
			}
		})
	}

	t.Run("write_sync_passthrough", func(t *testing.T) {
		mock := newWriteNotFoundMockFS()
		wb, err := New(mock, Config{Policy: PolicyWriteSync})
		if err != nil {
			t.Fatalf("new wb: %v", err)
		}
		t.Cleanup(func() { _ = wb.Stop(ctx) })

		attr, f, err := wb.Create(ctx, inofs.RootIno, "ws.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("create: %v", err)
		}
		_ = f.Release(ctx)

		before := mock.fsyncCount.Load()
		if err := wb.SyncRemote(ctx, attr.Ino); err != nil {
			t.Fatalf("SyncRemote(WriteSync): %v", err)
		}
		if mock.fsyncCount.Load() != before+1 {
			t.Fatalf("expected Inner.Fsync called once in WriteSync, before=%d after=%d", before, mock.fsyncCount.Load())
		}
	})
}
