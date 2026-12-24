package writeback

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* LazyStaging and Background WAL Syncer Tests */

func TestLazyStagingFlushZeroFsyncAndSkipUploadedFiles(t *testing.T) {
	ctx := context.Background()

	t.Run("lazy_staging_zero_fsync_when_uploaded_before_window", func(t *testing.T) {
		spy := newSpyFS()
		cacheDir := t.TempDir()
		wb, err := New(spy, Config{
			Policy:              PolicyWriteBack,
			LazyStaging:         true,
			SyncWindow:          time.Hour,
			FlushInterval:       time.Hour,
			FlushDebounce:       time.Hour,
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

		const nFiles = 5
		inos := make([]uint64, nFiles)
		for i := range nFiles {
			attr, f, err := wb.Create(ctx, inofs.RootIno, fmt.Sprintf("lazy-%d.txt", i), 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("create %d: %v", i, err)
			}
			inos[i] = attr.Ino
			if _, err := f.WriteAt(ctx, 0, []byte(fmt.Sprintf("payload-%d", i))); err != nil {
				t.Fatalf("write %d: %v", i, err)
			}
			if err := f.Flush(ctx); err != nil {
				t.Fatalf("flush %d: %v", i, err)
			}
			_ = f.Release(ctx)
		}

		// Foreground Flush must stage WAL files without calling file or dir fsync.
		if wb.StagedCount() != nFiles {
			t.Fatalf("StagedCount = %d, want %d", wb.StagedCount(), nFiles)
		}
		if got := wb.stage.pendingSyncCount(); got != nFiles {
			t.Fatalf("pendingSyncCount = %d, want %d", got, nFiles)
		}
		if wb.stage.fileSyncs.Load() != 0 || wb.stage.dirSyncs.Load() != 0 {
			t.Fatalf("lazy Flush performed disk fsyncs: fileSyncs=%d dirSyncs=%d",
				wb.stage.fileSyncs.Load(), wb.stage.dirSyncs.Load())
		}

		// Upload all files before SyncWindow ticks; RemoveFile clears dirtyFiles so
		// neither Drain nor SyncPending performs any disk fsyncs.
		if err := wb.Drain(ctx); err != nil {
			t.Fatalf("drain: %v", err)
		}
		if err := wb.stage.SyncPending(); err != nil {
			t.Fatalf("SyncPending: %v", err)
		}
		if wb.StagedCount() != 0 || wb.stage.pendingSyncCount() != 0 {
			t.Fatalf("expected 0 staged/pending after drain: staged=%d pending=%d",
				wb.StagedCount(), wb.stage.pendingSyncCount())
		}
		if wb.stage.fileSyncs.Load() != 0 || wb.stage.dirSyncs.Load() != 0 {
			t.Fatalf("uploaded-before-window files incurred fsyncs: fileSyncs=%d dirSyncs=%d",
				wb.stage.fileSyncs.Load(), wb.stage.dirSyncs.Load())
		}

		for i, ino := range inos {
			realIno := resolveBackendIno(wb, ino)
			raw, _ := spy.mem.BatchRead(ctx, []uint64{realIno})
			want := fmt.Sprintf("payload-%d", i)
			if string(raw[realIno]) != want {
				t.Fatalf("file %d content = %q, want %q", i, raw[realIno], want)
			}
		}
	})

	t.Run("default_non_lazy_fsyncs_synchronously_on_flush", func(t *testing.T) {
		spy := newSpyFS()
		wb, err := New(spy, Config{
			Policy:              PolicyWriteBack,
			FlushInterval:       time.Hour,
			FlushDebounce:       time.Hour,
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

		_, f, err := wb.Create(ctx, inofs.RootIno, "sync-default.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("create: %v", err)
		}
		if _, err := f.WriteAt(ctx, 0, []byte("eager")); err != nil {
			t.Fatalf("write: %v", err)
		}
		if err := f.Flush(ctx); err != nil {
			t.Fatalf("flush: %v", err)
		}
		_ = f.Release(ctx)

		if wb.stage.fileSyncs.Load() != 1 || wb.stage.dirSyncs.Load() != 1 {
			t.Fatalf("default LazyStaging=false expected 1 fileSync + 1 dirSync, got file=%d dir=%d",
				wb.stage.fileSyncs.Load(), wb.stage.dirSyncs.Load())
		}
		if wb.stage.pendingSyncCount() != 0 {
			t.Fatalf("default LazyStaging=false pendingSyncCount = %d, want 0", wb.stage.pendingSyncCount())
		}
	})
}

func TestLazyStagingSyncWindowBackgroundSyncerAndCrashRecovery(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	cacheDir := t.TempDir()

	// Seed an existing node on MemFS.
	seedAttr, seedF, err := mem.Create(ctx, inofs.RootIno, "existing.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("seed create: %v", err)
	}
	if _, err := seedF.WriteAt(ctx, 0, []byte("old-data")); err != nil {
		t.Fatalf("seed write: %v", err)
	}
	_ = seedF.Release(ctx)

	spy1 := &spyFS{BaseFS: inofs.BaseFS{Inner: mem}, mem: mem}
	block := make(chan struct{})
	spy1.blockCh = block

	wb1, err := New(spy1, Config{
		Policy:              PolicyWriteBack,
		LazyStaging:         true,
		SyncWindow:          25 * time.Millisecond,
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

	// Stage 3 newly created deferred files and 1 modified existing file.
	for i := range 3 {
		_, f, err := wb1.Create(ctx, inofs.RootIno, fmt.Sprintf("new-%d.txt", i), 0o640, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("create new-%d: %v", i, err)
		}
		if _, err := f.WriteAt(ctx, 0, []byte(fmt.Sprintf("new-body-%d", i))); err != nil {
			t.Fatalf("write new-%d: %v", i, err)
		}
		if err := f.Flush(ctx); err != nil {
			t.Fatalf("flush new-%d: %v", i, err)
		}
		_ = f.Release(ctx)
	}
	if _, err := wb1.WriteAt(ctx, seedAttr.Ino, 0, []byte("updated-existing")); err != nil {
		t.Fatalf("write existing: %v", err)
	}
	if err := wb1.Flush(ctx, seedAttr.Ino); err != nil {
		t.Fatalf("flush existing: %v", err)
	}

	// Wait for the background SyncWindow ticker to batch-sync all 4 WALs.
	waitUntil(t, 2*time.Second, func() bool {
		return wb1.stage.pendingSyncCount() == 0
	}, "background SyncWindow synced pending WAL files")

	if got := wb1.stage.fileSyncs.Load(); got != 4 {
		t.Fatalf("background fileSyncs = %d, want 4", got)
	}
	if got := wb1.stage.dirSyncs.Load(); got < 1 {
		t.Fatalf("background dirSyncs = %d, want >= 1", got)
	}

	// A subsequent SyncPending when nothing is dirty performs zero I/O.
	beforeFile := wb1.stage.fileSyncs.Load()
	beforeDir := wb1.stage.dirSyncs.Load()
	if err := wb1.stage.SyncPending(); err != nil {
		t.Fatalf("empty SyncPending: %v", err)
	}
	if wb1.stage.fileSyncs.Load() != beforeFile || wb1.stage.dirSyncs.Load() != beforeDir {
		t.Fatalf("empty SyncPending incurred disk I/O: file %d->%d dir %d->%d",
			beforeFile, wb1.stage.fileSyncs.Load(), beforeDir, wb1.stage.dirSyncs.Load())
	}

	// Stage one additional file lazily WITHOUT waiting for SyncWindow and
	// immediately simulate kill -9 (cancel workers without Drain/Stop).
	// Because the complete WAL is renamed into staging, it must survive process crash.
	_, fUnSynced, err := wb1.Create(ctx, inofs.RootIno, "crash-unsynced.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create crash-unsynced: %v", err)
	}
	if _, err := fUnSynced.WriteAt(ctx, 0, []byte("survived-kill-9")); err != nil {
		t.Fatalf("write crash-unsynced: %v", err)
	}
	if err := fUnSynced.Flush(ctx); err != nil {
		t.Fatalf("flush crash-unsynced: %v", err)
	}
	_ = fUnSynced.Release(ctx)

	wb1.bgCancel()
	wb1.bgWG.Wait()
	close(block)

	// Confirm remote MemFS still has none of the new files before recovery.
	if _, err := mem.Lookup(ctx, inofs.RootIno, "crash-unsynced.txt"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("expected crash-unsynced.txt absent before recovery, err=%v", err)
	}

	// Restart fresh WritebackFS on the same CacheDir + MemFS and verify full replay.
	wb2, err := New(mem, Config{
		Policy:              PolicyWriteBack,
		LazyStaging:         true,
		SyncWindow:          time.Second,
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

	rs := wb2.RecoverStats()
	if rs.RecoveredCreates != 4 || rs.RecoveredNodes != 1 || rs.FailedFiles != 0 || wb2.StagedCount() != 0 {
		t.Fatalf("unexpected recovery stats: %+v staged=%d", rs, wb2.StagedCount())
	}

	for i := range 3 {
		a, err := mem.Lookup(ctx, inofs.RootIno, fmt.Sprintf("new-%d.txt", i))
		if err != nil {
			t.Fatalf("lookup new-%d: %v", i, err)
		}
		raw, _ := mem.BatchRead(ctx, []uint64{a.Ino})
		if string(raw[a.Ino]) != fmt.Sprintf("new-body-%d", i) {
			t.Fatalf("new-%d content = %q", i, raw[a.Ino])
		}
	}
	aCrash, err := mem.Lookup(ctx, inofs.RootIno, "crash-unsynced.txt")
	if err != nil {
		t.Fatalf("lookup crash-unsynced: %v", err)
	}
	rawCrash, _ := mem.BatchRead(ctx, []uint64{aCrash.Ino})
	if string(rawCrash[aCrash.Ino]) != "survived-kill-9" {
		t.Fatalf("crash-unsynced content = %q, want survived-kill-9", rawCrash[aCrash.Ino])
	}
	rawSeed, _ := mem.BatchRead(ctx, []uint64{seedAttr.Ino})
	if string(rawSeed[seedAttr.Ino]) != "updated-existing" {
		t.Fatalf("existing content = %q, want updated-existing", rawSeed[seedAttr.Ino])
	}
}

func TestLazyStagingInteractiveFsyncAndDrainStopSyncPending(t *testing.T) {
	ctx := context.Background()
	spy := newSpyFS()
	block := make(chan struct{})
	var unblockOnce sync.Once
	unblock := func() { unblockOnce.Do(func() { close(block) }) }
	spy.blockCh = block

	cacheDir := t.TempDir()
	wb, err := New(spy, Config{
		Policy:              PolicyWriteBack,
		SyncMode:            SyncInteractive,
		LazyStaging:         true,
		SyncWindow:          time.Hour,
		FlushInterval:       time.Hour,
		FlushDebounce:       time.Hour,
		CacheDir:            cacheDir,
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

	// 1. Lazy Flush followed by explicit interactive Fsync must upgrade the
	// already-staged WAL to fsynced durability immediately (even with LazyStaging=true).
	a1, f1, err := wb.Create(ctx, inofs.RootIno, "flush-then-fsync.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create 1: %v", err)
	}
	if _, err := f1.WriteAt(ctx, 0, []byte("upgrade-me")); err != nil {
		t.Fatalf("write 1: %v", err)
	}
	if err := f1.Flush(ctx); err != nil {
		t.Fatalf("lazy flush 1: %v", err)
	}
	if wb.stage.fileSyncs.Load() != 0 || wb.stage.dirSyncs.Load() != 0 || wb.stage.pendingSyncCount() != 1 {
		t.Fatalf("after lazy flush 1: file=%d dir=%d pending=%d",
			wb.stage.fileSyncs.Load(), wb.stage.dirSyncs.Load(), wb.stage.pendingSyncCount())
	}

	if err := f1.Fsync(ctx, true); err != nil {
		t.Fatalf("interactive fsync 1: %v", err)
	}
	if !wb.HasLocalStage(a1.Ino) || wb.StagedCount() != 1 {
		t.Fatalf("expected 1 staged WAL after fsync 1: has=%v count=%d", wb.HasLocalStage(a1.Ino), wb.StagedCount())
	}
	if wb.stage.fileSyncs.Load() != 1 || wb.stage.dirSyncs.Load() != 1 || wb.stage.pendingSyncCount() != 0 {
		t.Fatalf("interactive Fsync must sync immediately: file=%d dir=%d pending=%d",
			wb.stage.fileSyncs.Load(), wb.stage.dirSyncs.Load(), wb.stage.pendingSyncCount())
	}
	// Repeat Fsync with no new writes is a no-op (no duplicate fsync).
	if err := f1.Fsync(ctx, true); err != nil {
		t.Fatalf("repeat fsync 1: %v", err)
	}
	if wb.stage.fileSyncs.Load() != 1 || wb.stage.dirSyncs.Load() != 1 {
		t.Fatalf("repeat Fsync incurred extra fsync: file=%d dir=%d",
			wb.stage.fileSyncs.Load(), wb.stage.dirSyncs.Load())
	}
	_ = f1.Release(ctx)

	// 2. Direct interactive Fsync without prior Flush writes & fsyncs synchronously.
	a2, f2, err := wb.Create(ctx, inofs.RootIno, "direct-fsync.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create 2: %v", err)
	}
	if _, err := f2.WriteAt(ctx, 0, []byte("direct-durable")); err != nil {
		t.Fatalf("write 2: %v", err)
	}
	if err := f2.Fsync(ctx, false); err != nil {
		t.Fatalf("direct interactive fsync 2: %v", err)
	}
	if !wb.HasLocalStage(a2.Ino) || wb.stage.fileSyncs.Load() != 2 || wb.stage.dirSyncs.Load() != 2 || wb.stage.pendingSyncCount() != 0 {
		t.Fatalf("direct Fsync state mismatch: has=%v file=%d dir=%d pending=%d",
			wb.HasLocalStage(a2.Ino), wb.stage.fileSyncs.Load(), wb.stage.dirSyncs.Load(), wb.stage.pendingSyncCount())
	}
	_ = f2.Release(ctx)

	// 3. Lazy Flush left pending when Drain/Stop fails must be synced by SyncPending.
	_, f3, err := wb.Create(ctx, inofs.RootIno, "stop-pending.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create 3: %v", err)
	}
	if _, err := f3.WriteAt(ctx, 0, []byte("synced-on-drain-err")); err != nil {
		t.Fatalf("write 3: %v", err)
	}
	if err := f3.Flush(ctx); err != nil {
		t.Fatalf("lazy flush 3: %v", err)
	}
	_ = f3.Release(ctx)
	if wb.stage.pendingSyncCount() != 1 {
		t.Fatalf("expected 1 unsynced lazy WAL before failing Drain, got %d", wb.stage.pendingSyncCount())
	}

	spy.mu.Lock()
	spy.failNext = errors.New("backend offline")
	spy.mu.Unlock()
	unblock()

	if err := wb.Drain(ctx); err == nil {
		t.Fatalf("expected Drain error with failing backend")
	}
	if wb.stage.pendingSyncCount() != 0 || wb.stage.fileSyncs.Load() != 3 || wb.stage.dirSyncs.Load() != 3 {
		t.Fatalf("failing Drain did not sync pending lazy WAL: pending=%d file=%d dir=%d",
			wb.stage.pendingSyncCount(), wb.stage.fileSyncs.Load(), wb.stage.dirSyncs.Load())
	}

	// Stage one more lazy WAL right before Stop (also failing Drain) and verify Stop syncs it.
	_, f4, err := wb.Create(ctx, inofs.RootIno, "stop-final.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create 4: %v", err)
	}
	if _, err := f4.WriteAt(ctx, 0, []byte("synced-on-stop")); err != nil {
		t.Fatalf("write 4: %v", err)
	}
	if err := f4.Flush(ctx); err != nil {
		t.Fatalf("lazy flush 4: %v", err)
	}
	_ = f4.Release(ctx)

	if err := wb.Stop(ctx); err == nil {
		t.Fatalf("expected Stop error with failing backend")
	}
	if wb.stage.pendingSyncCount() != 0 || wb.stage.fileSyncs.Load() != 4 || wb.stage.dirSyncs.Load() != 4 {
		t.Fatalf("failing Stop did not sync pending lazy WAL: pending=%d file=%d dir=%d",
			wb.stage.pendingSyncCount(), wb.stage.fileSyncs.Load(), wb.stage.dirSyncs.Load())
	}
}

/* 64 MiB Default Flush Batching and Budget Cap Tests */

type batchSizingSpyFS struct {
	*inofs.MemFS
	mu      sync.Mutex
	batches []int64
	crc     uint32
	size    int64
}

func (s *batchSizingSpyFS) WriteSegments(_ context.Context, ino uint64, segments []inofs.WriteSegment, expectedSize *int64) (inofs.Attr, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var batchBytes int64
	for _, seg := range segments {
		batchBytes += int64(len(seg.Data))
		s.crc = crc32.Update(s.crc, crc32.IEEETable, seg.Data)
		if end := seg.Offset + int64(len(seg.Data)); end > s.size {
			s.size = end
		}
	}
	if expectedSize != nil {
		s.size = *expectedSize
	}
	s.batches = append(s.batches, batchBytes)
	return inofs.Attr{Ino: ino, Kind: inofs.KindRegular, Size: s.size, Mode: 0o644, Nlink: 1}, nil
}

func (s *batchSizingSpyFS) recordedBatches() []int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]int64, len(s.batches))
	copy(out, s.batches)
	return out
}

func TestFlushLockedBuf64MiBDefaultAndOverrides(t *testing.T) {
	const (
		mib   = 1024 * 1024
		mib4  = 4 * mib
		mib8  = 8 * mib
		mib32 = 32 * mib
		mib64 = 64 * mib
	)

	t.Run("config_budget_caps_and_explicit_override", func(t *testing.T) {
		cases := []struct {
			name string
			cfg  Config
			want int
		}{
			{
				name: "default_no_budget_64MiB",
				cfg:  Config{},
				want: mib64,
			},
			{
				name: "large_budget_256MiB_stays_64MiB",
				cfg:  Config{Budget: membudget.New(256*mib, membudget.ModeEnforce, nil)},
				want: mib64,
			},
			{
				name: "medium_budget_64MiB_capped_to_32MiB",
				cfg:  Config{Budget: membudget.New(64*mib, membudget.ModeEnforce, nil)},
				want: mib32,
			},
			{
				name: "tight_budget_2MiB_floored_to_4MiB",
				cfg:  Config{Budget: membudget.New(2*mib, membudget.ModeEnforce, nil)},
				want: mib4,
			},
			{
				name: "odd_budget_10MiB_aligned_down_to_4MiB",
				cfg:  Config{Budget: membudget.New(10*mib, membudget.ModeEnforce, nil)},
				want: mib4,
			},
			{
				name: "explicit_small_MaxSegmentBytes_honored",
				cfg:  Config{MaxSegmentBytes: mib4},
				want: mib4,
			},
			{
				name: "explicit_MaxSegmentBytes_wins_over_budget_cap",
				cfg: Config{
					MaxSegmentBytes: mib8,
					Budget:          membudget.New(2*mib, membudget.ModeEnforce, nil),
				},
				want: mib8,
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				wb, err := New(inofs.NewMemFS(), tc.cfg)
				if err != nil {
					t.Fatalf("new: %v", err)
				}
				if got := wb.flushBatchLimit(); got != tc.want {
					t.Fatalf("flushBatchLimit() = %d, want %d", got, tc.want)
				}
			})
		}
	})

	t.Run("default_flush_batches_130MiB_in_64_64_2", func(t *testing.T) {
		ctx := context.Background()
		spy := &batchSizingSpyFS{MemFS: inofs.NewMemFS()}
		wb, err := New(spy, Config{
			Policy:              PolicyCloseSync,
			StreamingChunkBytes: -1,
			MaxDirtyBytes:       256 * mib,
			CacheDir:            t.TempDir(),
			WriteCacheSizeMB:    512,
			WriteCacheFreeRatio: -1,
		})
		if err != nil {
			t.Fatalf("new: %v", err)
		}
		if err := wb.Start(ctx); err != nil {
			t.Fatalf("start: %v", err)
		}
		t.Cleanup(func() { _ = wb.Stop(ctx) })

		_, f, err := wb.Create(ctx, inofs.RootIno, "big-130m.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("create: %v", err)
		}
		defer func() { _ = f.Release(ctx) }()

		const total = 130 * mib
		block := make([]byte, mib4)
		fillPattern(block, 6464)
		var wantCRC uint32
		for off := int64(0); off < total; off += int64(len(block)) {
			step := min(int64(len(block)), total-off)
			chunk := block[:step]
			wantCRC = crc32.Update(wantCRC, crc32.IEEETable, chunk)
			if _, err := f.WriteAt(ctx, off, chunk); err != nil {
				t.Fatalf("write at %d: %v", off, err)
			}
		}

		if err := f.Flush(ctx); err != nil {
			t.Fatalf("flush: %v", err)
		}
		gotBatches := spy.recordedBatches()
		wantBatches := []int64{mib64, mib64, 2 * mib}
		if len(gotBatches) != len(wantBatches) {
			t.Fatalf("WriteSegments batches = %v, want %v", gotBatches, wantBatches)
		}
		for i := range wantBatches {
			if gotBatches[i] != wantBatches[i] {
				t.Fatalf("batch[%d] = %d, want %d (all=%v)", i, gotBatches[i], wantBatches[i], gotBatches)
			}
		}
		if spy.crc != wantCRC || spy.size != total {
			t.Fatalf("payload integrity mismatch: crc=0x%08x want=0x%08x size=%d want=%d",
				spy.crc, wantCRC, spy.size, total)
		}
	})

	t.Run("explicit_4MiB_MaxSegmentBytes_slices_10MiB_into_4_4_2", func(t *testing.T) {
		ctx := context.Background()
		spy := &batchSizingSpyFS{MemFS: inofs.NewMemFS()}
		wb, err := New(spy, Config{
			Policy:              PolicyCloseSync,
			MaxSegmentBytes:     mib4,
			StreamingChunkBytes: -1,
			WriteCacheFreeRatio: -1,
		})
		if err != nil {
			t.Fatalf("new: %v", err)
		}
		t.Cleanup(func() { _ = wb.Stop(ctx) })

		_, f, err := wb.Create(ctx, inofs.RootIno, "explicit-4m.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("create: %v", err)
		}
		defer func() { _ = f.Release(ctx) }()

		payload := bytes.Repeat([]byte("X"), 10*mib)
		if _, err := f.WriteAt(ctx, 0, payload); err != nil {
			t.Fatalf("write: %v", err)
		}
		if err := f.Flush(ctx); err != nil {
			t.Fatalf("flush: %v", err)
		}
		gotBatches := spy.recordedBatches()
		wantBatches := []int64{mib4, mib4, 2 * mib}
		if len(gotBatches) != len(wantBatches) {
			t.Fatalf("WriteSegments batches = %v, want %v", gotBatches, wantBatches)
		}
		for i := range wantBatches {
			if gotBatches[i] != wantBatches[i] {
				t.Fatalf("batch[%d] = %d, want %d", i, gotBatches[i], wantBatches[i])
			}
		}
	})
}

/* Batch-Create Concurrency and CommitQueueMaxPending Tests */

type batchConcurrencySpyFS struct {
	*spyFS
	active        atomic.Int32
	maxConcurrent atomic.Int32
	barrierHits   atomic.Int32
	targetBarrier int32
	allEntered    chan struct{}
	closeOnce     sync.Once
}

func (s *batchConcurrencySpyFS) BatchCreate(ctx context.Context, items []inofs.BatchCreateItem) ([]inofs.BatchCreateResult, error) {
	cur := s.active.Add(1)
	defer s.active.Add(-1)
	for {
		prev := s.maxConcurrent.Load()
		if cur <= prev || s.maxConcurrent.CompareAndSwap(prev, cur) {
			break
		}
	}
	if hit := s.barrierHits.Add(1); hit <= s.targetBarrier {
		if hit == s.targetBarrier {
			s.closeOnce.Do(func() { close(s.allEntered) })
		}
		timer := time.NewTimer(5 * time.Second)
		defer timer.Stop()
		select {
		case <-s.allEntered:
		case <-timer.C:
			return nil, errors.New("timed out waiting for parallel BatchCreate saturation")
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return s.spyFS.BatchCreate(ctx, items)
}

func TestBatchCreateConcurrencyAndCommitQueueBackpressure(t *testing.T) {
	ctx := context.Background()

	t.Run("defaults_and_explicit_backpressure_no_double_count", func(t *testing.T) {
		spy := newSpyFS()
		defWB, err := New(spy, Config{Policy: PolicyWriteBack})
		if err != nil {
			t.Fatalf("new default: %v", err)
		}
		if defWB.cfg.CommitQueueMaxPending != 4096 {
			t.Fatalf("default CommitQueueMaxPending = %d, want 4096", defWB.cfg.CommitQueueMaxPending)
		}
		if cap(defWB.bgBatchSem) != 8 {
			t.Fatalf("default cap(bgBatchSem) = %d, want 8", cap(defWB.bgBatchSem))
		}

		// Explicit CommitQueueMaxPending=16 must not double-count written temp files.
		wb, err := New(spy, Config{
			Policy:                PolicyWriteBack,
			CommitQueueMaxPending: 16,
			MaxBatchCreates:       8,
			FlushInterval:         time.Hour,
			FlushDebounce:         time.Hour,
		})
		if err != nil {
			t.Fatalf("new explicit: %v", err)
		}
		t.Cleanup(func() { _ = wb.Stop(ctx) })

		for i := range 16 {
			_, f, err := wb.Create(ctx, inofs.RootIno, fmt.Sprintf("bp-%02d.txt", i), 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("create %d: %v", i, err)
			}
			if _, err := f.WriteAt(ctx, 0, []byte("x")); err != nil {
				t.Fatalf("write %d: %v", i, err)
			}
			_ = f.Release(ctx)
		}
		// 16 distinct files created (pending=16), backpressure hasn't fired yet.
		if spy.batchCreates.Load() != 0 {
			t.Fatalf("backpressure fired prematurely at <= 16 files: batchCreates=%d", spy.batchCreates.Load())
		}
		if qs := wb.QueueStats(); qs.PendingOps != 16 {
			t.Fatalf("PendingOps = %d, want 16 (no double-counting)", qs.PendingOps)
		}

		// 17th create sees pending == 16 >= CommitQueueMaxPending and triggers 1 backpressure flush.
		_, f17, err := wb.Create(ctx, inofs.RootIno, "bp-16.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("create 17: %v", err)
		}
		_ = f17.Release(ctx)
		if spy.batchCreates.Load() != 1 || spy.batchItemCount.Load() != 8 {
			t.Fatalf("expected 1 backpressure BatchCreate of 8 items, got batches=%d items=%d",
				spy.batchCreates.Load(), spy.batchItemCount.Load())
		}
	})

	t.Run("parallel_bg_batch_creates_saturate_8_workers", func(t *testing.T) {
		const (
			workers   = 8
			batchSize = 16
			total     = workers * batchSize
		)
		spy := &batchConcurrencySpyFS{
			spyFS:         newSpyFS(),
			targetBarrier: workers,
			allEntered:    make(chan struct{}),
		}
		wb, err := New(spy, Config{
			Policy:              PolicyWriteBack,
			UploadConcurrency:   16,
			MaxBatchCreates:     batchSize,
			FlushInterval:       time.Hour,
			FlushDebounce:       0,
			WriteCacheFreeRatio: -1,
		})
		if err != nil {
			t.Fatalf("new: %v", err)
		}
		// Queue all 128 deferred creates BEFORE Start so bgLoop dispatches all 8 slots together.
		for i := range total {
			_, f, err := wb.Create(ctx, inofs.RootIno, fmt.Sprintf("burst-%03d.txt", i), 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("create %d: %v", i, err)
			}
			_, _ = f.WriteAt(ctx, 0, []byte("burst"))
			_ = f.Release(ctx)
		}

		if err := wb.Start(ctx); err != nil {
			t.Fatalf("start: %v", err)
		}
		t.Cleanup(func() {
			spy.closeOnce.Do(func() { close(spy.allEntered) })
			_ = wb.Stop(ctx)
		})

		wb.wakeWorkers()
		waitUntil(t, 5*time.Second, func() bool {
			return spy.batchItemCount.Load() == total
		}, "all 128 burst files batch-created")

		if got := spy.maxConcurrent.Load(); got != workers {
			t.Fatalf("max concurrent BatchCreate RPCs = %d, want %d", got, workers)
		}
	})
}
