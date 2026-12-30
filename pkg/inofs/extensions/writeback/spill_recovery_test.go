package writeback

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* Spill-to-Disk Tests */

func TestSpillToDiskUnderTightBudget(t *testing.T) {
	ctx := context.Background()
	spy := newSpyFS()
	cacheDir := t.TempDir()
	// 2 MiB RAM budget while writing a 10 MiB file across sequential & random offsets.
	budget := membudget.New(2*1024*1024, membudget.ModeEnforce, nil)

	wb, err := New(spy, Config{
		Policy:              PolicyWriteBack,
		FlushInterval:       time.Hour,
		MaxSegmentBytes:     4 * 1024 * 1024,
		CacheDir:            cacheDir,
		WriteCacheSizeMB:    64,
		WriteCacheFreeRatio: -1,
		StreamingChunkBytes: -1,
		Budget:              budget,
	})
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	if err := wb.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() { _ = wb.Stop(ctx) })

	attr, f, err := wb.Create(ctx, inofs.RootIno, "large.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	defer func() { _ = f.Release(ctx) }()

	const totalSize = 10 * 1024 * 1024
	const chunkSize = 128 * 1024
	expected := make([]byte, totalSize)

	// Sequential 10 MiB write in 128 KiB chunks.
	for off := 0; off < totalSize; off += chunkSize {
		chunk := make([]byte, chunkSize)
		fillPattern(chunk, uint32(off/chunkSize+1))
		copy(expected[off:off+chunkSize], chunk)
		if n, err := f.WriteAt(ctx, int64(off), chunk); err != nil || n != chunkSize {
			t.Fatalf("sequential WriteAt(%d): n=%d err=%v", off, n, err)
		}
		if used := budget.UsedBy(membudget.ClassWriteBuffer); used > budget.Limit() {
			t.Fatalf("RAM budget exceeded during write at %d: used=%d limit=%d", off, used, budget.Limit())
		}
	}

	// Random overwrites at non-aligned offsets, plus a single write larger than the 2 MiB RAM budget.
	randomOffsets := []struct {
		off int
		sz  int
		pat uint32
	}{
		{off: 777, sz: 4096, pat: 1001},
		{off: 2*1024*1024 - 1024, sz: 8192, pat: 1002},
		{off: 5*1024*1024 + 333, sz: 256 * 1024, pat: 1003},
		{off: 6 * 1024 * 1024, sz: 3 * 1024 * 1024, pat: 1004}, // 3 MiB single write > 2 MiB RAM limit
		{off: totalSize - 4096, sz: 4096, pat: 1005},
	}
	for _, rw := range randomOffsets {
		patch := make([]byte, rw.sz)
		fillPattern(patch, rw.pat)
		copy(expected[rw.off:rw.off+rw.sz], patch)
		if n, err := f.WriteAt(ctx, int64(rw.off), patch); err != nil || n != rw.sz {
			t.Fatalf("random WriteAt(%d, %d): n=%d err=%v", rw.off, rw.sz, n, err)
		}
	}

	if wb.SpilledBytes() == 0 {
		t.Fatalf("expected SpilledBytes() > 0 under 2 MiB budget for 10 MiB file")
	}
	if peak := budget.Peak(); peak > budget.Limit() {
		t.Fatalf("budget peak = %d exceeds limit %d", peak, budget.Limit())
	}

	// Verify ReadAt overlays accurately straight from the spill file before Drain.
	readBack := make([]byte, totalSize)
	for off := 0; off < totalSize; off += 256 * 1024 {
		n, err := f.ReadAt(ctx, int64(off), readBack[off:off+256*1024])
		if err != nil || n != 256*1024 {
			t.Fatalf("pre-drain ReadAt(%d): n=%d err=%v", off, n, err)
		}
	}
	if !bytes.Equal(readBack, expected) {
		t.Fatalf("pre-drain ReadAt mismatch against expected 10 MiB buffer")
	}

	// Drain streams in MaxSegmentBytes (4 MiB) chunks to MemFS and cleans up spill files.
	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("drain: %v", err)
	}
	if spy.writeSegs.Load() < 3 {
		t.Fatalf("expected >= 3 chunked WriteSegments RPCs for 10 MiB file, got %d", spy.writeSegs.Load())
	}
	if wb.SpilledBytes() != 0 {
		t.Fatalf("SpilledBytes after drain = %d, want 0", wb.SpilledBytes())
	}
	if used := budget.UsedBy(membudget.ClassWriteBuffer); used != 0 {
		t.Fatalf("budget after drain = %d, want 0", used)
	}
	if n := countMatchingFiles(t, filepath.Join(cacheDir, "writecache"), "spill-", ".dat"); n != 0 {
		t.Fatalf("expected 0 leftover spill files after drain, got %d", n)
	}

	realIno := resolveBackendIno(wb, attr.Ino)
	raw, err := spy.mem.BatchRead(ctx, []uint64{realIno})
	if err != nil {
		t.Fatalf("BatchRead: %v", err)
	}
	if !bytes.Equal(raw[realIno], expected) {
		t.Fatalf("backend 10 MiB payload mismatch (got len=%d want len=%d)", len(raw[realIno]), len(expected))
	}
}

func TestSpillBudgetReclaimerUnderExternalPressure(t *testing.T) {
	ctx := context.Background()
	spy := newSpyFS()
	cacheDir := t.TempDir()
	budget := membudget.New(1024*1024, membudget.ModeEnforce, nil)

	wb, err := New(spy, Config{
		Policy:              PolicyCloseSync,
		CacheDir:            cacheDir,
		WriteCacheSizeMB:    16,
		WriteCacheFreeRatio: -1,
		SpillThresholdBytes: 4 * 1024 * 1024,
		Budget:              budget,
	})
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	if err := wb.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}

	attr, f, err := wb.Create(ctx, inofs.RootIno, "reclaim.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	payload := make([]byte, 768*1024)
	fillPattern(payload, 77)
	if _, err := f.WriteAt(ctx, 0, payload); err != nil {
		t.Fatalf("write: %v", err)
	}
	if budget.UsedBy(membudget.ClassWriteBuffer) != int64(len(payload)) {
		t.Fatalf("expected payload in RAM before pressure: used=%d", budget.UsedBy(membudget.ClassWriteBuffer))
	}
	if wb.SpilledBytes() != 0 {
		t.Fatalf("expected 0 spilled bytes before pressure, got %d", wb.SpilledBytes())
	}

	// External component acquires 512 KiB from the shared 1 MiB budget;
	// Budget must invoke FS's registered reclaimer to spill RAM to disk!
	if err := budget.Acquire(membudget.ClassReadCache, 512*1024); err != nil {
		t.Fatalf("external Acquire should succeed via writeback reclaimer: %v", err)
	}
	defer budget.Release(membudget.ClassReadCache, 512*1024)

	if budget.UsedBy(membudget.ClassWriteBuffer) != 0 {
		t.Fatalf("writeback RAM after reclaim = %d, want 0", budget.UsedBy(membudget.ClassWriteBuffer))
	}
	if wb.SpilledBytes() != int64(len(payload)) {
		t.Fatalf("SpilledBytes after reclaim = %d, want %d", wb.SpilledBytes(), len(payload))
	}

	// Read back and flush through CloseSync.
	got := make([]byte, len(payload))
	if n, err := f.ReadAt(ctx, 0, got); err != nil || n != len(payload) || !bytes.Equal(got, payload) {
		t.Fatalf("read after reclaim mismatch: n=%d err=%v", n, err)
	}
	if err := f.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}
	_ = f.Release(ctx)

	raw, _ := spy.mem.BatchRead(ctx, []uint64{attr.Ino})
	if !bytes.Equal(raw[attr.Ino], payload) {
		t.Fatalf("backend mismatch after reclaim + flush")
	}
	if wb.SpilledBytes() != 0 {
		t.Fatalf("SpilledBytes after flush = %d, want 0", wb.SpilledBytes())
	}

	if err := wb.Stop(ctx); err != nil {
		t.Fatalf("stop: %v", err)
	}
}

func TestSpillDiskQuotaAndFreeRatio(t *testing.T) {
	ctx := context.Background()

	t.Run("WriteCacheSizeMB", func(t *testing.T) {
		spy := newSpyFS()
		block := make(chan struct{})
		var unblockOnce sync.Once
		unblock := func() { unblockOnce.Do(func() { close(block) }) }
		spy.blockCh = block
		cacheDir := t.TempDir()
		wb, err := New(spy, Config{
			Policy:              PolicyWriteBack,
			FlushInterval:       time.Hour,
			CacheDir:            cacheDir,
			WriteCacheSizeMB:    1, // 1 MiB disk cap
			WriteCacheFreeRatio: -1,
		})
		if err != nil {
			t.Fatalf("new: %v", err)
		}
		if err := wb.Start(ctx); err != nil {
			t.Fatalf("start: %v", err)
		}
		t.Cleanup(func() {
			unblock()
			_ = wb.Stop(ctx)
		})

		_, f, err := wb.Create(ctx, inofs.RootIno, "quota.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("create: %v", err)
		}
		defer func() { _ = f.Release(ctx) }()

		// A single write larger than the entire 1 MiB spill cap fast-fails with ErrNoSpace.
		oversized := bytes.Repeat([]byte("O"), 1536*1024)
		if _, err := f.WriteAt(ctx, 0, oversized); !errors.Is(err, inofs.ErrNoSpace) {
			t.Fatalf("oversized write (> maxBytes) = %v, want ErrNoSpace", err)
		}

		// Writing 2 MiB in 256 KiB chunks while backend is stalled fills spill up
		// to the 1 MiB cap and blocks on backpressure (respecting ctx deadline)
		// without ever exceeding 1 MiB on disk.
		chunk := bytes.Repeat([]byte("Q"), 256*1024)
		var hitErr error
		var blockedAt int
		for i := range 8 {
			wctx, cancel := context.WithTimeout(ctx, 120*time.Millisecond)
			_, err := f.WriteAt(wctx, int64(i*len(chunk)), chunk)
			cancel()
			if err != nil {
				hitErr = err
				blockedAt = i
				break
			}
		}
		if !errors.Is(hitErr, context.DeadlineExceeded) {
			t.Fatalf("expected context.DeadlineExceeded under stalled-backend backpressure, got %v (at chunk %d)", hitErr, blockedAt)
		}
		if wb.SpilledBytes() > 1024*1024 {
			t.Fatalf("spilled bytes %d exceeded 1 MiB cap", wb.SpilledBytes())
		}

		// Unblocking remote lets background flush free spill quota so writes resume
		// cleanly with zero errors.
		unblock()
		if err := wb.Drain(ctx); err != nil {
			t.Fatalf("drain: %v", err)
		}
		if wb.SpilledBytes() != 0 {
			t.Fatalf("SpilledBytes after drain = %d, want 0", wb.SpilledBytes())
		}
		if _, err := f.WriteAt(ctx, 0, chunk); err != nil {
			t.Fatalf("write after drain should succeed: %v", err)
		}
	})

	t.Run("WriteCacheFreeRatio", func(t *testing.T) {
		spy := newSpyFS()
		cacheDir := t.TempDir()
		wb, err := New(spy, Config{
			Policy:              PolicyWriteBack,
			FlushInterval:       time.Hour,
			CacheDir:            cacheDir,
			WriteCacheSizeMB:    64,
			WriteCacheFreeRatio: 0.15,
			SpillThresholdBytes: 64 * 1024,
		})
		if err != nil {
			t.Fatalf("new: %v", err)
		}
		if err := wb.Start(ctx); err != nil {
			t.Fatalf("start: %v", err)
		}
		t.Cleanup(func() { _ = wb.Stop(ctx) })

		// Simulate host disk at 10% free (< 15% guard).
		wb.spill.diskSpaceFn = func(string) (int64, int64, error) {
			return 10 * 1024 * 1024, 100 * 1024 * 1024, nil
		}
		wb.spill.lastDiskCheck.Store(0)

		_, f, err := wb.Create(ctx, inofs.RootIno, "ratio.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("create: %v", err)
		}
		defer func() { _ = f.Release(ctx) }()

		big := bytes.Repeat([]byte("R"), 128*1024)
		if _, err := f.WriteAt(ctx, 0, big); !errors.Is(err, inofs.ErrNoSpace) {
			t.Fatalf("expected ErrNoSpace under free-ratio guard, got %v", err)
		}

		// Once disk space recovers to 50% free, spill write succeeds cleanly.
		wb.spill.diskSpaceFn = func(string) (int64, int64, error) {
			return 50 * 1024 * 1024, 100 * 1024 * 1024, nil
		}
		wb.spill.lastDiskCheck.Store(0)
		if _, err := f.WriteAt(ctx, 0, big); err != nil {
			t.Fatalf("write after free-space recovery failed: %v", err)
		}
	})
}

func TestSpillTruncateRollbackAndOrphanSweep(t *testing.T) {
	ctx := context.Background()
	spy := newSpyFS()
	cacheDir := t.TempDir()
	budget := membudget.New(512*1024, membudget.ModeEnforce, nil)

	// Plant a stale orphan spill file before Start to verify orphan sweep.
	wcDir := filepath.Join(cacheDir, "writecache")
	if err := os.MkdirAll(wcDir, 0o755); err != nil {
		t.Fatalf("mkdir writecache: %v", err)
	}
	orphanPath := filepath.Join(wcDir, "spill-999-42.dat")
	if err := os.WriteFile(orphanPath, []byte("leftover-from-crash"), 0o600); err != nil {
		t.Fatalf("write orphan: %v", err)
	}

	wb, err := New(spy, Config{
		Policy:              PolicyWriteBack,
		FlushInterval:       time.Hour,
		CacheDir:            cacheDir,
		WriteCacheSizeMB:    32,
		WriteCacheFreeRatio: -1,
		SpillThresholdBytes: 256 * 1024,
		Budget:              budget,
	})
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	if err := wb.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() { _ = wb.Stop(ctx) })

	if _, err := os.Stat(orphanPath); !os.IsNotExist(err) {
		t.Fatalf("expected orphan spill file swept on Start, stat err=%v", err)
	}

	attr, f, err := wb.Create(ctx, inofs.RootIno, "trunc.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	defer func() { _ = f.Release(ctx) }()

	initial := make([]byte, 3*1024*1024)
	fillPattern(initial, 11)
	if _, err := f.WriteAt(ctx, 0, initial); err != nil {
		t.Fatalf("write 3 MiB: %v", err)
	}

	// Truncate spilled file down to 1.5 MiB.
	truncSize := int64(1536 * 1024)
	if _, err := wb.SetAttr(ctx, attr.Ino, inofs.SetAttrRequest{Size: &truncSize}); err != nil {
		t.Fatalf("truncate: %v", err)
	}

	// Inject backend failure during Drain; spilled intervals must roll back without loading into RAM.
	spy.mu.Lock()
	spy.failNext = errors.New("backend unavailable")
	spy.mu.Unlock()
	if err := wb.Drain(ctx); err == nil {
		t.Fatalf("expected Drain error with failing backend")
	}
	if budget.UsedBy(membudget.ClassWriteBuffer) != 0 {
		t.Fatalf("rollback leaked RAM: used=%d", budget.UsedBy(membudget.ClassWriteBuffer))
	}

	// Apply a newer overwrite on top of rolled-back spilled bytes.
	patch := bytes.Repeat([]byte("Z"), 4096)
	if _, err := f.WriteAt(ctx, 1024, patch); err != nil {
		t.Fatalf("post-rollback patch: %v", err)
	}
	want := make([]byte, truncSize)
	copy(want, initial[:truncSize])
	copy(want[1024:1024+len(patch)], patch)

	spy.mu.Lock()
	spy.failNext = nil
	spy.mu.Unlock()

	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("retry drain: %v", err)
	}
	raw, _ := spy.mem.BatchRead(ctx, []uint64{attr.Ino})
	if !bytes.Equal(raw[attr.Ino], want) {
		t.Fatalf("backend mismatch after truncate + rollback + patch (got len=%d want len=%d)",
			len(raw[attr.Ino]), len(want))
	}
}

/* Crash Recovery WAL Tests */

func TestCrashRecoveryExistingNodeFsyncInteractive(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	cacheDir := t.TempDir()

	// Seed an existing file directly on MemFS.
	attr, seedFile, err := mem.Create(ctx, inofs.RootIno, "doc.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("seed create: %v", err)
	}
	seedData := bytes.Repeat([]byte("A"), 16*1024)
	if _, err := seedFile.WriteAt(ctx, 0, seedData); err != nil {
		t.Fatalf("seed write: %v", err)
	}
	_ = seedFile.Release(ctx)

	// Run wb1 with backend blocked (no remote commits can land before simulated crash).
	spy1 := &spyFS{BaseFS: inofs.BaseFS{Inner: mem}, mem: mem}
	block := make(chan struct{})
	spy1.blockCh = block

	wb1, err := New(spy1, Config{
		Policy:              PolicyWriteBack,
		SyncMode:            SyncInteractive,
		FlushInterval:       time.Hour,
		CacheDir:            cacheDir,
		WriteCacheFreeRatio: -1,
	})
	if err != nil {
		t.Fatalf("new wb1: %v", err)
	}
	if err := wb1.Start(ctx); err != nil {
		t.Fatalf("start wb1: %v", err)
	}

	// Truncate down to 4096, write at 1024 and at 6000 (creating zero-hole [4096..6000)), and chmod 0600.
	truncTo := int64(4096)
	newMode := uint32(0o600)
	if _, err := wb1.SetAttr(ctx, attr.Ino, inofs.SetAttrRequest{Size: &truncTo, Mode: &newMode}); err != nil {
		t.Fatalf("setattr: %v", err)
	}
	if _, err := wb1.WriteAt(ctx, attr.Ino, 1024, []byte("MID-PATCH")); err != nil {
		t.Fatalf("write 1: %v", err)
	}
	if _, err := wb1.WriteAt(ctx, attr.Ino, 6000, []byte("TAIL-AFTER-HOLE")); err != nil {
		t.Fatalf("write 2: %v", err)
	}
	if err := wb1.Fsync(ctx, attr.Ino, false); err != nil {
		t.Fatalf("interactive fsync: %v", err)
	}
	if !wb1.HasLocalStage(attr.Ino) || wb1.StagedCount() != 1 {
		t.Fatalf("expected 1 durable WAL file, has=%v count=%d", wb1.HasLocalStage(attr.Ino), wb1.StagedCount())
	}

	// Simulate kill -9: stop background goroutine without draining or flushing to MemFS!
	wb1.bgCancel()
	wb1.bgWG.Wait()
	close(block)

	// Confirm MemFS still has untouched pre-crash content.
	preRaw, _ := mem.BatchRead(ctx, []uint64{attr.Ino})
	if !bytes.Equal(preRaw[attr.Ino], seedData) {
		t.Fatalf("expected MemFS untouched before recovery")
	}

	// Restart with a fresh FS on the same CacheDir + MemFS.
	wb2, err := New(mem, Config{
		Policy:              PolicyWriteBack,
		SyncMode:            SyncInteractive,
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

	rstats := wb2.RecoverStats()
	if rstats.RecoveredNodes != 1 || rstats.FailedFiles != 0 || wb2.StagedCount() != 0 {
		t.Fatalf("unexpected recovery stats: %+v staged=%d", rstats, wb2.StagedCount())
	}

	want := make([]byte, 6000+len("TAIL-AFTER-HOLE"))
	copy(want[:4096], seedData[:4096])
	copy(want[1024:], "MID-PATCH")
	copy(want[6000:], "TAIL-AFTER-HOLE")

	postRaw, _ := mem.BatchRead(ctx, []uint64{attr.Ino})
	if !bytes.Equal(postRaw[attr.Ino], want) {
		t.Fatalf("recovered bytes mismatch (got len=%d want len=%d)", len(postRaw[attr.Ino]), len(want))
	}
	postAttr, err := mem.GetAttr(ctx, attr.Ino)
	if err != nil || postAttr.Mode != 0o600 {
		t.Fatalf("recovered attr = %+v err=%v, want mode 0600", postAttr, err)
	}
}

func TestCrashRecoveryClosedFileWriteBackAndSpilled(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	cacheDir := t.TempDir()

	attr, seedFile, err := mem.Create(ctx, inofs.RootIno, "closed-spilled.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("seed create: %v", err)
	}
	_ = seedFile.Release(ctx)

	spy1 := &spyFS{BaseFS: inofs.BaseFS{Inner: mem}, mem: mem}
	block := make(chan struct{})
	spy1.blockCh = block

	budget := membudget.New(1024*1024, membudget.ModeEnforce, nil)
	wb1, err := New(spy1, Config{
		Policy:              PolicyWriteBack,
		SyncMode:            SyncStrict,
		FlushInterval:       time.Hour,
		CacheDir:            cacheDir,
		WriteCacheFreeRatio: -1,
		SpillThresholdBytes: 512 * 1024,
		Budget:              budget,
	})
	if err != nil {
		t.Fatalf("new wb1: %v", err)
	}
	if err := wb1.Start(ctx); err != nil {
		t.Fatalf("start wb1: %v", err)
	}

	// Write 3 MiB (spills to disk under 1 MiB RAM budget) and Flush (close) WITHOUT Fsync!
	f, err := wb1.Open(ctx, attr.Ino, uint32(os.O_RDWR))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	payload := make([]byte, 3*1024*1024)
	fillPattern(payload, 99)
	for off := 0; off < len(payload); off += 256 * 1024 {
		if _, err := f.WriteAt(ctx, int64(off), payload[off:off+256*1024]); err != nil {
			t.Fatalf("write %d: %v", off, err)
		}
	}
	if wb1.SpilledBytes() == 0 {
		t.Fatalf("expected file spilled to disk before Flush")
	}
	if err := f.Flush(ctx); err != nil {
		t.Fatalf("flush (close): %v", err)
	}
	if wb1.StagedCount() != 1 {
		t.Fatalf("expected 1 WAL file staged on Flush, got %d", wb1.StagedCount())
	}

	// Simulate crash (kill -9): cancel bgLoop without Drain or spill cleanup.
	wb1.bgCancel()
	wb1.bgWG.Wait()
	wb1.unregisterReclaimer()
	close(block)

	// Verify MemFS is still empty before restart.
	preRaw, _ := mem.BatchRead(ctx, []uint64{attr.Ino})
	if len(preRaw[attr.Ino]) != 0 {
		t.Fatalf("expected MemFS empty before recovery, got %d bytes", len(preRaw[attr.Ino]))
	}

	// Restart wb2: sweeps orphaned spill file and recovers all 3 MiB from WAL!
	wb2, err := New(mem, Config{
		Policy:              PolicyWriteBack,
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

	if wb2.RecoverStats().RecoveredNodes != 1 || wb2.RecoverStats().RecoveredBytes != int64(len(payload)) {
		t.Fatalf("unexpected recovery stats: %+v", wb2.RecoverStats())
	}
	if wb2.StagedCount() != 0 {
		t.Fatalf("expected 0 WAL files remaining, got %d", wb2.StagedCount())
	}
	if n := countMatchingFiles(t, filepath.Join(cacheDir, "writecache"), "spill-", ".dat"); n != 0 {
		t.Fatalf("expected orphan spill files swept on restart, got %d", n)
	}

	postRaw, _ := mem.BatchRead(ctx, []uint64{attr.Ino})
	if !bytes.Equal(postRaw[attr.Ino], payload) {
		t.Fatalf("recovered 3 MiB payload mismatch")
	}
}

func TestCrashRecoveryDeferredExclusiveCreate(t *testing.T) {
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

	// Deferred exclusive create + write + Flush (never materialized to MemFS!).
	attr, f, err := wb1.Create(ctx, inofs.RootIno, "deferred.txt", 0o640, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if !IsTempIno(attr.Ino) {
		t.Fatalf("expected temp inode, got %d", attr.Ino)
	}
	payload := []byte("created-in-exclusive-mode-before-crash!")
	if _, err := f.WriteAt(ctx, 0, payload); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := f.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}

	// Confirm MemFS does NOT have the file yet.
	if _, err := mem.Lookup(ctx, inofs.RootIno, "deferred.txt"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("expected deferred.txt absent from MemFS before crash, got err=%v", err)
	}

	// Also create a second deferred file whose path already exists on MemFS
	// (simulating another writer creating the same name before recovery runs).
	// Recovery must NOT overwrite the existing file and must preserve the WAL.
	_, f2, err := wb1.Create(ctx, inofs.RootIno, "already.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("create 2: %v", err)
	}
	payload2 := []byte("deferred-conflict-payload")
	if _, err := f2.WriteAt(ctx, 0, payload2); err != nil {
		t.Fatalf("write 2: %v", err)
	}
	if err := f2.Flush(ctx); err != nil {
		t.Fatalf("flush 2: %v", err)
	}
	// Pre-create already.txt with existing content directly on MemFS before recovery runs.
	existingPayload := []byte("other-writer-data")
	_, preF, err := mem.Create(ctx, inofs.RootIno, "already.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("mem pre-create: %v", err)
	}
	if _, err := preF.WriteAt(ctx, 0, existingPayload); err != nil {
		t.Fatalf("mem pre-write: %v", err)
	}
	_ = preF.Release(ctx)

	// Simulate kill -9 without Drain.
	wb1.bgCancel()
	wb1.bgWG.Wait()

	// Restart on same CacheDir + MemFS.
	wb2, err := New(mem, Config{
		Policy:              PolicyWriteBack,
		Exclusive:           true,
		CacheDir:            cacheDir,
		WriteCacheFreeRatio: -1,
	})
	if err != nil {
		t.Fatalf("new wb2: %v", err)
	}
	if err := wb2.Start(ctx); !errors.Is(err, ErrRecoveryConflict) || !errors.Is(err, inofs.ErrExist) {
		t.Fatalf("start wb2 = %v, want ErrRecoveryConflict wrapping ErrExist", err)
	}
	t.Cleanup(func() { _ = wb2.Stop(ctx) })

	if rs := wb2.RecoverStats(); rs.RecoveredCreates != 1 || rs.FailedFiles != 1 || wb2.StagedCount() != 1 {
		t.Fatalf("unexpected recovery stats: %+v staged=%d", rs, wb2.StagedCount())
	}

	a1, err := mem.Lookup(ctx, inofs.RootIno, "deferred.txt")
	if err != nil || a1.Mode != 0o640 {
		t.Fatalf("lookup deferred.txt: attr=%+v err=%v", a1, err)
	}
	a2, err := mem.Lookup(ctx, inofs.RootIno, "already.txt")
	if err != nil {
		t.Fatalf("lookup already.txt: %v", err)
	}
	raw, _ := mem.BatchRead(ctx, []uint64{a1.Ino, a2.Ino})
	if !bytes.Equal(raw[a1.Ino], payload) {
		t.Fatalf("deferred.txt content = %q, want %q", raw[a1.Ino], payload)
	}
	if !bytes.Equal(raw[a2.Ino], existingPayload) {
		t.Fatalf("already.txt was overwritten: got %q, want %q", raw[a2.Ino], existingPayload)
	}

	// Once the conflicting path is removed, re-running Recover replays the preserved WAL cleanly.
	if err := mem.Unlink(ctx, inofs.RootIno, "already.txt"); err != nil {
		t.Fatalf("unlink conflicting already.txt: %v", err)
	}
	if err := wb2.Recover(ctx); err != nil {
		t.Fatalf("retry recover after resolving conflict: %v", err)
	}
	if rs := wb2.RecoverStats(); rs.RecoveredCreates != 1 || rs.FailedFiles != 0 || wb2.StagedCount() != 0 {
		t.Fatalf("unexpected retry recovery stats: %+v staged=%d", rs, wb2.StagedCount())
	}
	a2Recovered, err := mem.Lookup(ctx, inofs.RootIno, "already.txt")
	if err != nil {
		t.Fatalf("lookup recovered already.txt: %v", err)
	}
	rawRecovered, _ := mem.BatchRead(ctx, []uint64{a2Recovered.Ino})
	if !bytes.Equal(rawRecovered[a2Recovered.Ino], payload2) {
		t.Fatalf("recovered already.txt content = %q, want %q", rawRecovered[a2Recovered.Ino], payload2)
	}

	// Verify normal Drain of a large spilled deferred exclusive create also cleans up spill + WAL.
	bigAttr, bigF, err := wb2.Create(ctx, inofs.RootIno, "spilled-exclusive.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("create spilled exclusive: %v", err)
	}
	bigData := make([]byte, 5*1024*1024)
	fillPattern(bigData, 505)
	if _, err := bigF.WriteAt(ctx, 0, bigData); err != nil {
		t.Fatalf("write spilled exclusive: %v", err)
	}
	if err := bigF.Flush(ctx); err != nil {
		t.Fatalf("flush spilled exclusive: %v", err)
	}
	_ = bigF.Release(ctx)
	if err := wb2.Drain(ctx); err != nil {
		t.Fatalf("drain spilled exclusive: %v", err)
	}
	if wb2.SpilledBytes() != 0 || wb2.StagedCount() != 0 {
		t.Fatalf("after drain spilled exclusive: spilled=%d staged=%d", wb2.SpilledBytes(), wb2.StagedCount())
	}
	gotBig := make([]byte, len(bigData))
	if n, err := wb2.ReadAt(ctx, bigAttr.Ino, 0, gotBig); err != nil || n != len(bigData) || !bytes.Equal(gotBig, bigData) {
		t.Fatalf("read back spilled exclusive mismatch: n=%d err=%v", n, err)
	}
}

func TestCrashRecoveryCorruptStaleAndTransientError(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	cacheDir := t.TempDir()
	stageDir := filepath.Join(cacheDir, "staging")

	// Seed two files on MemFS: one stays alive, one gets deleted before recovery.
	liveAttr, fLive, _ := mem.Create(ctx, inofs.RootIno, "live.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	_ = fLive.Release(ctx)
	delAttr, fDel, _ := mem.Create(ctx, inofs.RootIno, "deleted.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	_ = fDel.Release(ctx)

	st, err := openStageStore(stageDir, nil)
	if err != nil {
		t.Fatalf("openStageStore: %v", err)
	}

	// 1. Valid WAL for live file.
	liveID, _ := mem.ResolveNodeID(liveAttr.Ino)
	liveWAL, err := st.PersistStream(stageRecordMeta{
		Kind:         stageKindNode,
		NodeID:       liveID,
		Flags:        stageFlagHasBaseRev,
		BaseRevision: liveAttr.Revision,
		OpID:         newStageOpID(),
		LogicalSize:  int64(len("survived-corruption")),
	}, []spanRef{{start: 0, length: int64(len("survived-corruption")), data: []byte("survived-corruption")}})
	if err != nil {
		t.Fatalf("persist live WAL: %v", err)
	}

	// 2. Valid WAL for deleted file (stale on recovery).
	delID, _ := mem.ResolveNodeID(delAttr.Ino)
	if _, err := st.PersistStream(stageRecordMeta{
		Kind:         stageKindNode,
		NodeID:       delID,
		Flags:        stageFlagHasBaseRev,
		BaseRevision: delAttr.Revision,
		OpID:         newStageOpID(),
		LogicalSize:  5,
	}, []spanRef{{start: 0, length: 5, data: []byte("stale")}}); err != nil {
		t.Fatalf("persist stale WAL: %v", err)
	}
	if err := mem.Unlink(ctx, inofs.RootIno, "deleted.txt"); err != nil {
		t.Fatalf("unlink deleted.txt: %v", err)
	}

	// 3. Corrupted CRC32 WAL (copy liveWAL and flip a payload byte).
	rawWAL, err := os.ReadFile(filepath.Join(stageDir, liveWAL))
	if err != nil {
		t.Fatalf("read live WAL: %v", err)
	}
	rawWAL[len(rawWAL)-1] ^= 0xFF
	if err := os.WriteFile(filepath.Join(stageDir, "00000000000000000001-badcrc.wal"), rawWAL, 0o600); err != nil {
		t.Fatalf("write bad crc WAL: %v", err)
	}

	// 4. Truncated / bad-magic WAL.
	if err := os.WriteFile(filepath.Join(stageDir, "00000000000000000002-trunc.wal"), []byte("GARBAGE"), 0o600); err != nil {
		t.Fatalf("write truncated WAL: %v", err)
	}

	// 5. Leftover .tmp file.
	tmpPath := filepath.Join(stageDir, "00000000000000000003-orphan.wal.tmp")
	if err := os.WriteFile(tmpPath, []byte("incomplete-tmp"), 0o600); err != nil {
		t.Fatalf("write tmp: %v", err)
	}

	// Recovery must quarantine corrupt WALs, remove .tmp & stale WAL, and recover live.txt!
	wb, err := New(mem, Config{
		Policy:              PolicyWriteBack,
		CacheDir:            cacheDir,
		WriteCacheFreeRatio: -1,
	})
	if err != nil {
		t.Fatalf("new wb: %v", err)
	}
	if err := wb.Start(ctx); err != nil {
		t.Fatalf("start wb should ignore corrupt/tmp WALs cleanly, got %v", err)
	}
	t.Cleanup(func() { _ = wb.Stop(ctx) })

	rs := wb.RecoverStats()
	if rs.TmpRemoved != 1 || rs.CorruptFiles != 2 || rs.StaleRemoved != 1 || rs.RecoveredNodes != 1 {
		t.Fatalf("unexpected recovery stats: %+v", rs)
	}
	if wb.StagedCount() != 0 {
		t.Fatalf("expected 0 .wal files after recovery, got %d", wb.StagedCount())
	}
	if _, err := os.Stat(tmpPath); !os.IsNotExist(err) {
		t.Fatalf("expected .tmp removed, stat err=%v", err)
	}
	raw, _ := mem.BatchRead(ctx, []uint64{liveAttr.Ino})
	if string(raw[liveAttr.Ino]) != "survived-corruption" {
		t.Fatalf("live.txt = %q, want survived-corruption", raw[liveAttr.Ino])
	}

	// Transient network error must preserve .wal intact on disk and succeed on retry!
	curLiveAttr, err := mem.GetAttr(ctx, liveAttr.Ino)
	if err != nil {
		t.Fatalf("getattr live.txt: %v", err)
	}
	if _, err := st.PersistStream(stageRecordMeta{
		Kind:         stageKindNode,
		NodeID:       liveID,
		Flags:        stageFlagHasBaseRev,
		BaseRevision: curLiveAttr.Revision,
		OpID:         newStageOpID(),
		LogicalSize:  int64(len("retry-after-transient")),
	}, []spanRef{{start: 0, length: int64(len("retry-after-transient")), data: []byte("retry-after-transient")}}); err != nil {
		t.Fatalf("persist retry WAL: %v", err)
	}
	spy := &spyFS{BaseFS: inofs.BaseFS{Inner: mem}, mem: mem}
	spy.failNext = errors.New("transient 503")
	wbRetry, err := New(spy, Config{
		Policy:              PolicyWriteBack,
		CacheDir:            cacheDir,
		WriteCacheFreeRatio: -1,
	})
	if err != nil {
		t.Fatalf("new wbRetry: %v", err)
	}
	t.Cleanup(func() { _ = wbRetry.Stop(ctx) })

	if err := wbRetry.Recover(ctx); err == nil {
		t.Fatalf("expected error on transient backend failure")
	}
	if wbRetry.RecoverStats().FailedFiles != 1 || wbRetry.StagedCount() != 1 {
		t.Fatalf("transient failure must preserve WAL: stats=%+v staged=%d", wbRetry.RecoverStats(), wbRetry.StagedCount())
	}

	spy.mu.Lock()
	spy.failNext = nil
	spy.mu.Unlock()
	if err := wbRetry.Recover(ctx); err != nil {
		t.Fatalf("retry Recover failed: %v", err)
	}
	if wbRetry.StagedCount() != 0 || wbRetry.RecoverStats().RecoveredNodes != 1 {
		t.Fatalf("unexpected retry stats: %+v staged=%d", wbRetry.RecoverStats(), wbRetry.StagedCount())
	}
	raw2, _ := mem.BatchRead(ctx, []uint64{liveAttr.Ino})
	if string(raw2[liveAttr.Ino]) != "retry-after-transient" {
		t.Fatalf("after retry = %q, want retry-after-transient", raw2[liveAttr.Ino])
	}
}

/* FlushDebounce and RemoteCommitWaitTimeout Tests */

func TestFlushDebounceCoalescingAndDrainBypass(t *testing.T) {
	ctx := context.Background()
	spy := newSpyFS()
	cacheDir := t.TempDir()

	wb, err := New(spy, Config{
		Policy:              PolicyWriteBack,
		FlushDebounce:       120 * time.Millisecond,
		FlushInterval:       time.Hour,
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

	attr, f, err := wb.Create(ctx, inofs.RootIno, "debounce.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	defer func() { _ = f.Release(ctx) }()

	// 10 rapid overwrites (+ Flush) within the debounce window must coalesce into 1 remote commit.
	var lastPayload string
	for i := range 10 {
		lastPayload = fmt.Sprintf("version-%02d", i)
		if _, err := f.WriteAt(ctx, 0, []byte(lastPayload)); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
		if err := f.Flush(ctx); err != nil {
			t.Fatalf("flush %d: %v", i, err)
		}
		time.Sleep(8 * time.Millisecond)
	}
	if segs := spy.writeSegs.Load(); segs != 0 {
		t.Fatalf("expected 0 remote commits while actively writing inside debounce window, got %d", segs)
	}

	// Wait for debounce timer to elapse and verify exactly 1 remote commit.
	deadline := time.Now().Add(2 * time.Second)
	for spy.writeSegs.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if segs := spy.writeSegs.Load(); segs != 1 {
		t.Fatalf("expected exactly 1 coalesced remote commit after debounce, got %d", segs)
	}
	// Wait briefly for WAL cleanup to complete.
	for wb.StagedCount() > 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if wb.StagedCount() != 0 {
		t.Fatalf("expected WAL cleaned after debounced flush, staged=%d", wb.StagedCount())
	}
	raw, _ := spy.mem.BatchRead(ctx, []uint64{attr.Ino})
	if string(raw[attr.Ino]) != lastPayload {
		t.Fatalf("backend payload = %q, want %q", raw[attr.Ino], lastPayload)
	}

	// Immediate Drain must bypass FlushDebounce without waiting 120ms.
	if _, err := f.WriteAt(ctx, 0, []byte("drain-now!")); err != nil {
		t.Fatalf("write for drain: %v", err)
	}
	start := time.Now()
	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("drain: %v", err)
	}
	if elapsed := time.Since(start); elapsed >= 100*time.Millisecond {
		t.Fatalf("Drain waited on FlushDebounce: elapsed=%v", elapsed)
	}
	if spy.writeSegs.Load() != 2 {
		t.Fatalf("expected 2 total remote commits after Drain, got %d", spy.writeSegs.Load())
	}
	raw2, _ := spy.mem.BatchRead(ctx, []uint64{attr.Ino})
	if string(raw2[attr.Ino]) != "drain-now!" {
		t.Fatalf("post-drain payload = %q, want drain-now!", raw2[attr.Ino])
	}
}

func TestRemoteCommitWaitTimeoutBoundsMetadataOps(t *testing.T) {
	ctx := context.Background()
	spy := newSpyFS()
	block := make(chan struct{})
	spy.blockCh = block

	wb, err := New(spy, Config{
		Policy:                  PolicyWriteBack,
		SyncMode:                SyncStrict,
		Exclusive:               true,
		FlushInterval:           5 * time.Millisecond,
		RemoteCommitWaitTimeout: 60 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	if err := wb.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}

	// 1. In-flight deferred Create blocked on remote: Unlink and Rename must return ErrAgain promptly.
	attr, f, err := wb.Create(ctx, inofs.RootIno, "stalled-create.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	_ = f.Release(ctx)

	// Wait until bgLoop picks up the tempNode into inFlightCreates.
	deadline := time.Now().Add(2 * time.Second)
	for {
		wb.mu.Lock()
		_, inFlight := wb.inFlightCreates[attr.Ino]
		wb.mu.Unlock()
		if inFlight {
			break
		}
		if time.Now().After(deadline) {
			close(block)
			t.Fatalf("timed out waiting for temp create to enter inFlightCreates")
		}
		time.Sleep(5 * time.Millisecond)
	}

	start := time.Now()
	if err := wb.Unlink(ctx, inofs.RootIno, "stalled-create.txt"); !errors.Is(err, inofs.ErrAgain) {
		close(block)
		t.Fatalf("Unlink on stalled create: got %v, want ErrAgain", err)
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		close(block)
		t.Fatalf("Unlink blocked too long: %v", elapsed)
	}

	if err := wb.Rename(ctx, inofs.RootIno, "stalled-create.txt", inofs.RootIno, "renamed.txt", 0); !errors.Is(err, inofs.ErrAgain) {
		close(block)
		t.Fatalf("Rename on stalled create: got %v, want ErrAgain", err)
	}

	// 2. In-flight WriteSegments on an existing file: SyncStrict Fsync must return ErrAgain promptly.
	existingAttr, ef, err := spy.mem.Create(ctx, inofs.RootIno, "stalled-write.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		close(block)
		t.Fatalf("mem create: %v", err)
	}
	_ = ef.Release(ctx)

	if _, err := wb.WriteAt(ctx, existingAttr.Ino, 0, []byte("slow-upload")); err != nil {
		close(block)
		t.Fatalf("write: %v", err)
	}
	// Wait until bgLoop starts flushing existingAttr.Ino (inFlight non-empty).
	deadline = time.Now().Add(2 * time.Second)
	for {
		wb.mu.Lock()
		buf := wb.inodes[existingAttr.Ino]
		inFlight := buf != nil && !buf.inFlight.isEmpty()
		wb.mu.Unlock()
		if inFlight {
			break
		}
		if time.Now().After(deadline) {
			close(block)
			t.Fatalf("timed out waiting for write flush to enter inFlight")
		}
		time.Sleep(5 * time.Millisecond)
	}

	if err := wb.Fsync(ctx, existingAttr.Ino, true); !errors.Is(err, inofs.ErrAgain) {
		close(block)
		t.Fatalf("Fsync on stalled upload: got %v, want ErrAgain", err)
	}

	// Unblock remote and verify clean Drain and Stop.
	close(block)
	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("drain after unblock: %v", err)
	}
	if err := wb.Stop(ctx); err != nil {
		t.Fatalf("stop: %v", err)
	}
}

func TestDefaultRemoteCommitWaitTimeoutWaitsAndRespectsContext(t *testing.T) {
	// 1. Default RemoteCommitWaitTimeout == 0 with WriteBack + SyncStrict:
	// a slow background upload (>100ms) holding buf.flushMu must NOT cause Fsync
	// to return ErrAgain; Fsync waits for completion and succeeds cleanly.
	t.Run("fsync_waits_for_slow_upload_by_default", func(t *testing.T) {
		ctx := context.Background()
		spy := newSpyFS()
		block := make(chan struct{})
		spy.blockCh = block

		wb, err := New(spy, Config{
			Policy:        PolicyWriteBack,
			SyncMode:      SyncStrict,
			FlushInterval: 5 * time.Millisecond,
			// RemoteCommitWaitTimeout intentionally omitted (0 == unbounded default).
		})
		if err != nil {
			t.Fatalf("new: %v", err)
		}
		if wb.cfg.commitWaitTimeout() != 0 {
			t.Fatalf("default commitWaitTimeout = %v, want 0", wb.cfg.commitWaitTimeout())
		}
		if err := wb.Start(ctx); err != nil {
			t.Fatalf("start: %v", err)
		}
		t.Cleanup(func() { _ = wb.Stop(ctx) })

		attr, ef, err := spy.mem.Create(ctx, inofs.RootIno, "slow-fsync.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("mem create: %v", err)
		}
		_ = ef.Release(ctx)

		if _, err := wb.WriteAt(ctx, attr.Ino, 0, []byte("first-write")); err != nil {
			t.Fatalf("write: %v", err)
		}

		// Wait for bgLoop to enter flushLockedBuf (holding buf.flushMu).
		deadline := time.Now().Add(2 * time.Second)
		for {
			wb.mu.Lock()
			buf := wb.inodes[attr.Ino]
			inFlight := buf != nil && !buf.inFlight.isEmpty()
			wb.mu.Unlock()
			if inFlight {
				break
			}
			if time.Now().After(deadline) {
				close(block)
				t.Fatalf("timed out waiting for background flush to start")
			}
			time.Sleep(5 * time.Millisecond)
		}

		// Queue a second dirty write while the first flush is in-flight so Fsync
		// must both wait on buf.flushMu and commit the second write.
		if _, err := wb.WriteAt(ctx, attr.Ino, 0, []byte("final-write")); err != nil {
			close(block)
			t.Fatalf("second write: %v", err)
		}

		// Hold the background upload for 150ms, then release it.
		go func() {
			time.Sleep(150 * time.Millisecond)
			close(block)
		}()

		start := time.Now()
		if err := wb.Fsync(ctx, attr.Ino, true); err != nil {
			t.Fatalf("Fsync with default timeout returned error: %v", err)
		}
		if elapsed := time.Since(start); elapsed < 100*time.Millisecond {
			t.Fatalf("Fsync returned before slow upload finished: elapsed=%v", elapsed)
		}

		raw, _ := spy.mem.BatchRead(ctx, []uint64{attr.Ino})
		if string(raw[attr.Ino]) != "final-write" {
			t.Fatalf("backend content = %q, want final-write", raw[attr.Ino])
		}
	})

	// 2. Default RemoteCommitWaitTimeout == 0 with CloseSync:
	// a concurrent Flush waiting on a slow upload (>100ms) waits and succeeds cleanly.
	t.Run("flush_waits_for_slow_upload_by_default", func(t *testing.T) {
		ctx := context.Background()
		spy := newSpyFS()
		block := make(chan struct{})
		spy.blockCh = block

		wb, err := New(spy, Config{
			Policy: PolicyCloseSync,
			// RemoteCommitWaitTimeout intentionally omitted (0 == unbounded default).
		})
		if err != nil {
			t.Fatalf("new: %v", err)
		}
		t.Cleanup(func() { _ = wb.Stop(ctx) })

		attr, f, err := wb.Create(ctx, inofs.RootIno, "slow-flush.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("create: %v", err)
		}
		defer func() { _ = f.Release(ctx) }()

		if _, err := f.WriteAt(ctx, 0, []byte("flush-payload-1")); err != nil {
			t.Fatalf("write: %v", err)
		}

		firstFlushErr := make(chan error, 1)
		go func() {
			firstFlushErr <- f.Flush(ctx)
		}()

		// Wait until the first Flush acquires buf.flushMu and moves data into inFlight.
		deadline := time.Now().Add(2 * time.Second)
		for {
			wb.mu.Lock()
			buf := wb.inodes[attr.Ino]
			inFlight := buf != nil && !buf.inFlight.isEmpty()
			wb.mu.Unlock()
			if inFlight {
				break
			}
			if time.Now().After(deadline) {
				close(block)
				t.Fatalf("timed out waiting for first flush to enter inFlight")
			}
			time.Sleep(5 * time.Millisecond)
		}

		if _, err := f.WriteAt(ctx, 0, []byte("flush-payload-2")); err != nil {
			close(block)
			t.Fatalf("second write: %v", err)
		}

		go func() {
			time.Sleep(150 * time.Millisecond)
			close(block)
		}()

		start := time.Now()
		if err := f.Flush(ctx); err != nil {
			t.Fatalf("second Flush with default timeout returned error: %v", err)
		}
		if elapsed := time.Since(start); elapsed < 100*time.Millisecond {
			t.Fatalf("Flush returned before slow upload finished: elapsed=%v", elapsed)
		}
		if err := <-firstFlushErr; err != nil {
			t.Fatalf("first Flush returned error: %v", err)
		}

		raw, _ := spy.mem.BatchRead(ctx, []uint64{attr.Ino})
		if string(raw[attr.Ino]) != "flush-payload-2" {
			t.Fatalf("backend content = %q, want flush-payload-2", raw[attr.Ino])
		}
	})

	// 3. Context cancellation and deadline interrupt the wait promptly with
	// context.Canceled / context.DeadlineExceeded (never ErrAgain).
	t.Run("context_cancellation_and_deadline_interrupt_wait", func(t *testing.T) {
		ctx := context.Background()
		spy := newSpyFS()
		block := make(chan struct{})
		spy.blockCh = block

		wb, err := New(spy, Config{
			Policy:        PolicyWriteBack,
			SyncMode:      SyncStrict,
			FlushInterval: 5 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("new: %v", err)
		}
		if err := wb.Start(ctx); err != nil {
			t.Fatalf("start: %v", err)
		}

		attr, ef, err := spy.mem.Create(ctx, inofs.RootIno, "cancel-wait.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			close(block)
			t.Fatalf("mem create: %v", err)
		}
		_ = ef.Release(ctx)

		if _, err := wb.WriteAt(ctx, attr.Ino, 0, []byte("stalled")); err != nil {
			close(block)
			t.Fatalf("write: %v", err)
		}

		deadline := time.Now().Add(2 * time.Second)
		for {
			wb.mu.Lock()
			buf := wb.inodes[attr.Ino]
			inFlight := buf != nil && !buf.inFlight.isEmpty()
			wb.mu.Unlock()
			if inFlight {
				break
			}
			if time.Now().After(deadline) {
				close(block)
				t.Fatalf("timed out waiting for background flush to start")
			}
			time.Sleep(5 * time.Millisecond)
		}

		cancelCtx, cancel := context.WithCancel(ctx)
		go func() {
			time.Sleep(40 * time.Millisecond)
			cancel()
		}()
		start := time.Now()
		err = wb.Fsync(cancelCtx, attr.Ino, true)
		if !errors.Is(err, context.Canceled) {
			close(block)
			t.Fatalf("canceled Fsync: got %v, want context.Canceled", err)
		}
		if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
			close(block)
			t.Fatalf("canceled Fsync took too long: %v", elapsed)
		}

		dlCtx, dlCancel := context.WithTimeout(ctx, 40*time.Millisecond)
		defer dlCancel()
		start = time.Now()
		err = wb.Fsync(dlCtx, attr.Ino, true)
		if !errors.Is(err, context.DeadlineExceeded) {
			close(block)
			t.Fatalf("deadline Fsync: got %v, want context.DeadlineExceeded", err)
		}
		if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
			close(block)
			t.Fatalf("deadline Fsync took too long: %v", elapsed)
		}

		close(block)
		if err := wb.Drain(ctx); err != nil {
			t.Fatalf("drain after unblock: %v", err)
		}
		if err := wb.Stop(ctx); err != nil {
			t.Fatalf("stop: %v", err)
		}
	})
}

func TestSpillConcurrentReadWriteFlushRace(t *testing.T) {
	ctx := context.Background()
	spy := newSpyFS()
	cacheDir := t.TempDir()
	budget := membudget.New(512*1024, membudget.ModeEnforce, nil)

	wb, err := New(spy, Config{
		Policy:              PolicyWriteBack,
		SyncMode:            SyncInteractive,
		FlushInterval:       15 * time.Millisecond,
		CacheDir:            cacheDir,
		WriteCacheSizeMB:    32,
		WriteCacheFreeRatio: -1,
		SpillThresholdBytes: 128 * 1024,
		Budget:              budget,
	})
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	if err := wb.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() { _ = wb.Stop(ctx) })

	attr, f, err := wb.Create(ctx, inofs.RootIno, "race.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	defer func() { _ = f.Release(ctx) }()

	var wg sync.WaitGroup
	// Concurrent writers spilling and overwriting across overlapping offsets.
	for g := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			buf := bytes.Repeat([]byte{byte('A' + id)}, 64*1024)
			for i := range 20 {
				off := int64((i%8)*64*1024 + id*4096)
				if _, err := f.WriteAt(ctx, off, buf); err != nil {
					t.Errorf("writer %d iter %d: %v", id, i, err)
					return
				}
				if i%5 == 0 {
					if err := f.Flush(ctx); err != nil {
						t.Errorf("flush %d iter %d: %v", id, i, err)
						return
					}
				}
			}
		}(g)
	}

	// Concurrent readers reading overlapping ranges during spills and flushes.
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			dst := make([]byte, 32*1024)
			for i := range 40 {
				off := int64((i % 10) * 32 * 1024)
				if _, err := f.ReadAt(ctx, off, dst); err != nil {
					t.Errorf("reader iter %d: %v", i, err)
					return
				}
			}
		}()
	}

	// Concurrent Fsyncs.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 10 {
			if err := f.Fsync(ctx, true); err != nil {
				t.Errorf("fsync: %v", err)
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()

	wg.Wait()

	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("final drain: %v", err)
	}
	if wb.SpilledBytes() != 0 {
		t.Fatalf("SpilledBytes after drain = %d, want 0", wb.SpilledBytes())
	}
	if wb.StagedCount() != 0 {
		t.Fatalf("StagedCount after drain = %d, want 0", wb.StagedCount())
	}
	if used := budget.UsedBy(membudget.ClassWriteBuffer); used != 0 {
		t.Fatalf("budget after drain = %d, want 0", used)
	}
	gotAttr, err := spy.mem.GetAttr(ctx, resolveBackendIno(wb, attr.Ino))
	if err != nil || gotAttr.Size == 0 {
		t.Fatalf("final attr = %+v err=%v", gotAttr, err)
	}
}

type stopCountFS struct {
	inofs.BaseFS
	mem   *inofs.MemFS
	stops atomic.Int64
}

func (s *stopCountFS) ResolveNodeID(ino uint64) (string, bool) {
	return s.mem.ResolveNodeID(ino)
}

func (s *stopCountFS) InternNodeID(ctx context.Context, nodeID string) (uint64, error) {
	return s.mem.InternNodeID(ctx, nodeID)
}

func (s *stopCountFS) Stop(ctx context.Context) error {
	s.stops.Add(1)
	return s.BaseFS.Stop(ctx)
}

func TestStartRecoveryFailureCleansUpWithoutLeakingWorkers(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	cacheDir := t.TempDir()

	// Pre-create a conflicting file on mem and plant a deferred-create WAL for the same name.
	_, preF, err := mem.Create(ctx, inofs.RootIno, "conflict.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("pre-create: %v", err)
	}
	_ = preF.Release(ctx)

	st, err := openStageStore(filepath.Join(cacheDir, "staging"), nil)
	if err != nil {
		t.Fatalf("openStageStore: %v", err)
	}
	rootID, _ := mem.ResolveNodeID(inofs.RootIno)
	if _, err := st.PersistStream(stageRecordMeta{
		Kind:         stageKindCreate,
		ParentNodeID: rootID,
		Name:         "conflict.txt",
		Mode:         0o644,
		LogicalSize:  4,
		OpID:         newStageOpID(),
	}, []spanRef{{start: 0, length: 4, data: []byte("data")}}); err != nil {
		t.Fatalf("persist conflict WAL: %v", err)
	}

	wrapped := &stopCountFS{BaseFS: inofs.BaseFS{Inner: mem}, mem: mem}
	budget := membudget.New(4*1024*1024, membudget.ModeEnforce, nil)
	wb, err := New(wrapped, Config{
		Policy:              PolicyWriteBack,
		Exclusive:           true,
		LazyStaging:         true,
		SyncWindow:          10 * time.Millisecond,
		CacheDir:            cacheDir,
		WriteCacheFreeRatio: -1,
		Budget:              budget,
	})
	if err != nil {
		t.Fatalf("new: %v", err)
	}

	err = wb.Start(ctx)
	if !errors.Is(err, ErrRecoveryConflict) {
		t.Fatalf("Start err = %v, want ErrRecoveryConflict", err)
	}

	wb.bgMu.Lock()
	started := wb.bgStarted
	reclaimer := wb.reclaimerToken != (membudget.ReclaimerToken{})
	wb.bgMu.Unlock()
	if started {
		t.Fatalf("Start leaked background workers on Recover failure")
	}
	if reclaimer {
		t.Fatalf("Start leaked budget reclaimer registration on Recover failure")
	}
	if wrapped.stops.Load() != 1 {
		t.Fatalf("expected Start to stop Inner on Recover failure, stops=%d", wrapped.stops.Load())
	}

	// Verify TempIno partition bounds match [inofs.TempInoBase, inofs.TempInoEnd).
	if !IsTempIno(inofs.TempInoBase) || !IsTempIno(inofs.TempInoEnd-1) {
		t.Fatalf("expected TempInoBase..TempInoEnd-1 to satisfy IsTempIno")
	}
	if IsTempIno(inofs.TempInoBase-1) || IsTempIno(inofs.TempInoEnd) || IsTempIno(inofs.SpecialInoBase) {
		t.Fatalf("out-of-range inodes must not satisfy IsTempIno")
	}
}

/* Test Helpers */

type slowUploadSpyFS struct {
	*spyFS
	writeDelay time.Duration
}

func (s *slowUploadSpyFS) WriteSegments(ctx context.Context, ino uint64, segments []inofs.WriteSegment, expectedSize *int64) (inofs.Attr, error) {
	if s.writeDelay > 0 {
		timer := time.NewTimer(s.writeDelay)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return inofs.Attr{}, ctx.Err()
		}
	}
	return s.spyFS.WriteSegments(ctx, ino, segments, expectedSize)
}

func TestSpillBackpressureBurstSequentialWrite(t *testing.T) {
	for _, tc := range []struct {
		name                string
		maxSpillBytes       int64
		totalWriteBytes     int64
		chunkSize           int
		streamingChunkBytes int64
		flushDebounce       time.Duration
	}{
		{
			name:                "512KiB_cap_no_stream_with_debounce",
			maxSpillBytes:       512 * 1024,
			totalWriteBytes:     3 * 1024 * 1024, // 6x maxBytes
			chunkSize:           64 * 1024,
			streamingChunkBytes: -1,
			flushDebounce:       250 * time.Millisecond,
		},
		{
			name:                "1MiB_cap_with_streaming_and_debounce",
			maxSpillBytes:       1024 * 1024,
			totalWriteBytes:     5 * 1024 * 1024, // 5x maxBytes
			chunkSize:           128 * 1024,
			streamingChunkBytes: 256 * 1024,
			flushDebounce:       250 * time.Millisecond,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			spy := &slowUploadSpyFS{
				spyFS:      newSpyFS(),
				writeDelay: 6 * time.Millisecond,
			}
			budget := membudget.New(256*1024, membudget.ModeEnforce, nil)

			wb, err := New(spy, Config{
				Policy:              PolicyWriteBack,
				FlushInterval:       time.Hour,
				FlushDebounce:       tc.flushDebounce,
				CacheDir:            t.TempDir(),
				WriteCacheSizeMB:    1,
				WriteCacheFreeRatio: -1,
				SpillThresholdBytes: 64 * 1024,
				StreamingChunkBytes: tc.streamingChunkBytes,
				Budget:              budget,
			})
			if err != nil {
				t.Fatalf("new: %v", err)
			}
			wb.spill.maxBytes = tc.maxSpillBytes
			if err := wb.Start(ctx); err != nil {
				t.Fatalf("start: %v", err)
			}
			t.Cleanup(func() { _ = wb.Stop(ctx) })

			attr, f, err := wb.Create(ctx, inofs.RootIno, "seq-burst.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("create: %v", err)
			}
			defer func() { _ = f.Release(ctx) }()

			expected := make([]byte, tc.totalWriteBytes)
			var peakSpill int64
			for off := int64(0); off < tc.totalWriteBytes; off += int64(tc.chunkSize) {
				chunk := make([]byte, tc.chunkSize)
				fillPattern(chunk, uint32(off/int64(tc.chunkSize)+1))
				copy(expected[off:off+int64(tc.chunkSize)], chunk)

				wctx, cancel := context.WithTimeout(ctx, 15*time.Second)
				n, werr := f.WriteAt(wctx, off, chunk)
				cancel()
				if werr != nil || n != tc.chunkSize {
					t.Fatalf("WriteAt(off=%d): n=%d err=%v (must not return ErrNoSpace)", off, n, werr)
				}
				if used := wb.SpilledBytes(); used > peakSpill {
					peakSpill = used
				}
				if used := wb.SpilledBytes(); used > tc.maxSpillBytes {
					t.Fatalf("spilled bytes %d exceeded cap %d at off=%d", used, tc.maxSpillBytes, off)
				}
			}

			if peakSpill == 0 {
				t.Fatalf("expected spill store to be exercised during burst write")
			}

			if err := wb.Drain(ctx); err != nil {
				t.Fatalf("drain: %v", err)
			}
			if wb.SpilledBytes() != 0 {
				t.Fatalf("SpilledBytes after drain = %d, want 0", wb.SpilledBytes())
			}

			realIno := resolveBackendIno(wb, attr.Ino)
			raw, err := spy.mem.BatchRead(ctx, []uint64{realIno})
			if err != nil {
				t.Fatalf("BatchRead: %v", err)
			}
			if !bytes.Equal(raw[realIno], expected) {
				t.Fatalf("remote payload mismatch after burst write: got len=%d want len=%d", len(raw[realIno]), len(expected))
			}
		})
	}

	t.Run("concurrent_writers_under_backpressure", func(t *testing.T) {
		ctx := context.Background()
		spy := &slowUploadSpyFS{
			spyFS:      newSpyFS(),
			writeDelay: 10 * time.Millisecond,
		}
		budget := membudget.New(256*1024, membudget.ModeEnforce, nil)
		wb, err := New(spy, Config{
			Policy:              PolicyWriteBack,
			FlushInterval:       time.Hour,
			FlushDebounce:       200 * time.Millisecond,
			CacheDir:            t.TempDir(),
			WriteCacheSizeMB:    1,
			WriteCacheFreeRatio: -1,
			SpillThresholdBytes: 64 * 1024,
			StreamingChunkBytes: -1,
			Budget:              budget,
		})
		if err != nil {
			t.Fatalf("new: %v", err)
		}
		const maxCap = 512 * 1024
		wb.spill.maxBytes = maxCap
		if err := wb.Start(ctx); err != nil {
			t.Fatalf("start: %v", err)
		}
		t.Cleanup(func() { _ = wb.Stop(ctx) })

		const writers = 4
		const chunksPerWriter = 12
		const chunkSize = 64 * 1024 // 4 * 12 * 64 KiB = 3 MiB = 6x cap
		inos := make([]uint64, writers)
		expected := make([][]byte, writers)
		var wg sync.WaitGroup
		for wIdx := range writers {
			attr, f, err := wb.Create(ctx, inofs.RootIno, fmt.Sprintf("cw-%d.bin", wIdx), 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("create %d: %v", wIdx, err)
			}
			inos[wIdx] = attr.Ino
			expected[wIdx] = make([]byte, chunksPerWriter*chunkSize)
			wg.Add(1)
			go func(id int, fh inofs.File) {
				defer wg.Done()
				defer func() { _ = fh.Release(ctx) }()
				for c := range chunksPerWriter {
					buf := make([]byte, chunkSize)
					fillPattern(buf, uint32(id*1000+c+1))
					copy(expected[id][c*chunkSize:(c+1)*chunkSize], buf)
					wctx, cancel := context.WithTimeout(ctx, 15*time.Second)
					_, werr := fh.WriteAt(wctx, int64(c*chunkSize), buf)
					cancel()
					if werr != nil {
						t.Errorf("writer %d chunk %d: %v", id, c, werr)
						return
					}
				}
			}(wIdx, f)
		}
		wg.Wait()

		if err := wb.Drain(ctx); err != nil {
			t.Fatalf("drain: %v", err)
		}
		if wb.SpilledBytes() != 0 {
			t.Fatalf("SpilledBytes after drain = %d, want 0", wb.SpilledBytes())
		}
		for wIdx := range writers {
			realIno := resolveBackendIno(wb, inos[wIdx])
			raw, err := spy.mem.BatchRead(ctx, []uint64{realIno})
			if err != nil {
				t.Fatalf("BatchRead %d: %v", wIdx, err)
			}
			if !bytes.Equal(raw[realIno], expected[wIdx]) {
				t.Fatalf("writer %d byte mismatch: got len=%d want len=%d", wIdx, len(raw[realIno]), len(expected[wIdx]))
			}
		}
	})
}

func TestSpillBackpressureFastFailCancelAndCloseAll(t *testing.T) {
	ctx := context.Background()

	t.Run("fast_fail_exceeds_maxBytes_and_empty_store", func(t *testing.T) {
		st, err := openSpillStore(t.TempDir(), 512*1024, 0, nil)
		if err != nil {
			t.Fatalf("openSpillStore: %v", err)
		}
		defer st.closeAll()

		var onWaitCalls atomic.Int32
		err = st.reserveCtx(ctx, 512*1024+1, true, func() { onWaitCalls.Add(1) })
		if !errors.Is(err, inofs.ErrNoSpace) {
			t.Fatalf("reserveCtx(n > maxBytes) = %v, want ErrNoSpace", err)
		}
		if onWaitCalls.Load() != 0 {
			t.Fatalf("fast-fail n > maxBytes must not invoke onWait, got %d", onWaitCalls.Load())
		}
	})

	t.Run("ctx_cancel_unblocks_waiter_cleanly", func(t *testing.T) {
		st, err := openSpillStore(t.TempDir(), 512*1024, 0, nil)
		if err != nil {
			t.Fatalf("openSpillStore: %v", err)
		}
		defer st.closeAll()

		// Saturate spill budget.
		if err := st.reserveCtx(ctx, 512*1024, true, nil); err != nil {
			t.Fatalf("initial reserve: %v", err)
		}

		waitCtx, cancel := context.WithCancel(ctx)
		entered := make(chan struct{}, 1)
		done := make(chan error, 1)
		go func() {
			done <- st.reserveCtx(waitCtx, 128*1024, true, func() {
				select {
				case entered <- struct{}{}:
				default:
				}
			})
		}()

		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			cancel()
			t.Fatal("timed out waiting for reserveCtx to enter wait path")
		}
		if !st.HasWaiters() {
			t.Fatalf("expected HasWaiters() == true while blocked")
		}

		cancel()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("canceled reserveCtx = %v, want context.Canceled", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("reserveCtx did not unblock on ctx cancel")
		}
		if st.HasWaiters() {
			t.Fatalf("expected HasWaiters() == false after cancel")
		}
	})

	t.Run("closeAll_and_Stop_unblock_waiting_writer", func(t *testing.T) {
		spy := newSpyFS()
		block := make(chan struct{})
		spy.blockCh = block
		wb, err := New(spy, Config{
			Policy:              PolicyWriteBack,
			FlushInterval:       time.Hour,
			CacheDir:            t.TempDir(),
			WriteCacheSizeMB:    1,
			WriteCacheFreeRatio: -1,
			SpillThresholdBytes: 64 * 1024,
			StreamingChunkBytes: -1,
		})
		if err != nil {
			t.Fatalf("new: %v", err)
		}
		wb.spill.maxBytes = 512 * 1024
		if err := wb.Start(ctx); err != nil {
			t.Fatalf("start: %v", err)
		}

		_, f, err := wb.Create(ctx, inofs.RootIno, "stop-unblock.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("create: %v", err)
		}
		defer func() { _ = f.Release(ctx) }()

		// Fill spill up to 512 KiB while backend is blocked.
		chunk := bytes.Repeat([]byte("S"), 128*1024)
		for i := range 4 {
			if _, err := f.WriteAt(ctx, int64(i*len(chunk)), chunk); err != nil {
				close(block)
				_ = wb.Stop(ctx)
				t.Fatalf("fill write %d: %v", i, err)
			}
		}

		// Launch a 5th write that blocks on spillStore backpressure.
		writeErrCh := make(chan error, 1)
		go func() {
			_, werr := f.WriteAt(ctx, int64(4*len(chunk)), chunk)
			writeErrCh <- werr
		}()

		deadline := time.Now().Add(2 * time.Second)
		for !wb.spill.HasWaiters() && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		if !wb.spill.HasWaiters() {
			close(block)
			_ = wb.Stop(ctx)
			t.Fatal("timed out waiting for writer to block in spillStore")
		}

		// Keep remote blocked while Stop runs with a short Drain deadline so
		// Stop reaches spill.closeAll(), which MUST unblock the waiting writer cleanly.
		stopCtx, stopCancel := context.WithTimeout(ctx, 100*time.Millisecond)
		defer stopCancel()
		_ = wb.Stop(stopCtx)
		close(block)

		select {
		case werr := <-writeErrCh:
			if !errors.Is(werr, inofs.ErrNoSpace) {
				t.Fatalf("writer unblocked by Stop/closeAll = %v, want ErrNoSpace", werr)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("writer remained deadlocked after Stop/closeAll")
		}
	})

	t.Run("permanent_terminal_flush_error_unblocks_writer_and_preserves_dirty_data", func(t *testing.T) {
		spy := newSpyFS()
		wb, err := New(spy, Config{
			Policy:               PolicyWriteBack,
			SyncMode:             SyncStrict,
			FlushInterval:        time.Hour,
			FlushDebounce:        time.Hour,
			SpillThresholdBytes:  32 << 10,
			WriteCacheDir:       t.TempDir(),
			WriteCacheSizeMB:    1, // 1 MiB cap
			WriteCacheFreeRatio: -1,
			StreamingChunkBytes: -1,
			UploadConcurrency:    2,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := wb.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		t.Cleanup(func() { _ = wb.Stop(ctx) })

		a, f, err := wb.Create(ctx, inofs.RootIno, "perm-enospc.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		// Materialize file first so subsequent WriteSegments hit remote directly.
		if err := wb.Drain(ctx); err != nil {
			t.Fatalf("initial Drain: %v", err)
		}

		// Make remote WriteSegments permanently fail with ErrNoSpace.
		spy.mu.Lock()
		spy.failNext = inofs.ErrNoSpace
		spy.mu.Unlock()

		// Fill the entire 1 MiB spill cap (8 * 128 KiB).
		chunk := make([]byte, 128<<10)
		fillPattern(chunk, 42)
		for i := range 8 {
			if _, err := f.WriteAt(ctx, int64(i*len(chunk)), chunk); err != nil {
				t.Fatalf("fill write %d: %v", i, err)
			}
		}

		// Next 128 KiB write with NO context deadline must fail promptly with ErrNoSpace
		// rather than blocking indefinitely in spillStore.reserveCtx.
		done := make(chan error, 1)
		go func() {
			_, werr := f.WriteAt(context.Background(), int64(8*len(chunk)), chunk)
			done <- werr
		}()

		select {
		case werr := <-done:
			if !errors.Is(werr, inofs.ErrNoSpace) {
				t.Fatalf("saturated write with permanent ErrNoSpace = %v, want ErrNoSpace", werr)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("saturated write deadlocked on permanent terminal flush error")
		}

		// Dirty data MUST still be preserved for retry once backend recovers.
		if wb.spill.UsedBytes() < 1<<20 {
			t.Fatalf("spill bytes dropped after terminal error: got %d, want >= %d", wb.spill.UsedBytes(), 1<<20)
		}
		spy.mu.Lock()
		spy.failNext = nil
		spy.mu.Unlock()

		if err := wb.Drain(ctx); err != nil {
			t.Fatalf("Drain after recovery: %v", err)
		}
		_ = f.Release(ctx)

		realIno := resolveBackendIno(wb, a.Ino)
		got := make([]byte, 1<<20)
		n, err := spy.mem.ReadAt(ctx, realIno, 0, got)
		if err != nil || n != len(got) {
			t.Fatalf("ReadAt recovered 1 MiB = (%d, %v), want %d", n, err, len(got))
		}
		for i := range 8 {
			off := i * len(chunk)
			if !bytes.Equal(got[off:off+len(chunk)], chunk) {
				t.Fatalf("recovered chunk %d mismatch", i)
			}
		}
	})

	t.Run("persistent_transient_flush_error_bounded_and_preserves_dirty_data", func(t *testing.T) {
		spy := newSpyFS()
		wb, err := New(spy, Config{
			Policy:               PolicyWriteBack,
			SyncMode:             SyncStrict,
			FlushInterval:        time.Hour,
			FlushDebounce:        time.Hour,
			SpillThresholdBytes:  32 << 10,
			WriteCacheDir:       t.TempDir(),
			WriteCacheSizeMB:    1,
			WriteCacheFreeRatio: -1,
			StreamingChunkBytes: -1,
			UploadConcurrency:    2,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := wb.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		t.Cleanup(func() { _ = wb.Stop(ctx) })

		_, f, err := wb.Create(ctx, inofs.RootIno, "perm-eagain.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		if err := wb.Drain(ctx); err != nil {
			t.Fatalf("initial Drain: %v", err)
		}

		spy.mu.Lock()
		spy.failNext = inofs.ErrAgain
		spy.mu.Unlock()

		chunk := make([]byte, 128<<10)
		fillPattern(chunk, 99)
		for i := range 8 {
			if _, err := f.WriteAt(ctx, int64(i*len(chunk)), chunk); err != nil {
				t.Fatalf("fill write %d: %v", i, err)
			}
		}

		done := make(chan error, 1)
		go func() {
			_, werr := f.WriteAt(context.Background(), int64(8*len(chunk)), chunk)
			done <- werr
		}()

		select {
		case werr := <-done:
			if !errors.Is(werr, inofs.ErrAgain) {
				t.Fatalf("saturated write with persistent ErrAgain = %v, want ErrAgain", werr)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("saturated write deadlocked on persistent transient flush error")
		}

		spy.mu.Lock()
		spy.failNext = nil
		spy.mu.Unlock()
		if err := wb.Drain(ctx); err != nil {
			t.Fatalf("Drain after recovery: %v", err)
		}
		_ = f.Release(ctx)
	})
}

func fillPattern(dst []byte, seed uint32) {
	x := seed*2654435761 + 1
	for i := range dst {
		x ^= x << 13
		x ^= x >> 17
		x ^= x << 5
		dst[i] = byte(x)
	}
}

func countMatchingFiles(t *testing.T, dir, prefix, suffix string) int {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return 0
		}
		t.Fatalf("readdir %s: %v", dir, err)
	}
	count := 0
	for _, ent := range entries {
		if !ent.IsDir() && strings.HasPrefix(ent.Name(), prefix) && strings.HasSuffix(ent.Name(), suffix) {
			count++
		}
	}
	return count
}
