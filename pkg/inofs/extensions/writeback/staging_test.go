package writeback

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/fusecomp/perf"
	"github.com/mem9-ai/drive9/pkg/inofs"
)

type gatedBatchCreateFS struct {
	inofs.BaseFS
	mem *inofs.MemFS

	mu            sync.Mutex
	onBatchCreate func(ctx context.Context, items []inofs.BatchCreateItem) ([]inofs.BatchCreateResult, error)
	onLookup      func(ctx context.Context, parent uint64, name string) (inofs.Attr, error)
}

var (
	_ inofs.NodeIDResolver = (*gatedBatchCreateFS)(nil)
	_ inofs.BatchCreator   = (*gatedBatchCreateFS)(nil)
	_ inofs.BatchWriter    = (*gatedBatchCreateFS)(nil)
)

func newGatedBatchCreateFS(mem *inofs.MemFS) *gatedBatchCreateFS {
	return &gatedBatchCreateFS{
		BaseFS: inofs.BaseFS{Inner: mem},
		mem:    mem,
	}
}

func (g *gatedBatchCreateFS) ResolveNodeID(ino uint64) (string, bool) {
	return g.mem.ResolveNodeID(ino)
}

func (g *gatedBatchCreateFS) InternNodeID(ctx context.Context, nodeID string) (uint64, error) {
	return g.mem.InternNodeID(ctx, nodeID)
}

func (g *gatedBatchCreateFS) BatchCreate(ctx context.Context, items []inofs.BatchCreateItem) ([]inofs.BatchCreateResult, error) {
	g.mu.Lock()
	cb := g.onBatchCreate
	g.mu.Unlock()
	if cb != nil {
		return cb(ctx, items)
	}
	return g.mem.BatchCreate(ctx, items)
}

func (g *gatedBatchCreateFS) WriteSegments(ctx context.Context, ino uint64, segments []inofs.WriteSegment, expectedSize *int64) (inofs.Attr, error) {
	return g.mem.WriteSegments(ctx, ino, segments, expectedSize)
}

func (g *gatedBatchCreateFS) Lookup(ctx context.Context, parent uint64, name string) (inofs.Attr, error) {
	g.mu.Lock()
	cb := g.onLookup
	g.mu.Unlock()
	if cb != nil {
		return cb(ctx, parent, name)
	}
	return g.mem.Lookup(ctx, parent, name)
}

func TestRecoverSpilledCreateAdoptsMatchingEmptyRev1Stub(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	cacheDir := t.TempDir()

	// Block remote commits on wb1 so bgLoop cannot finish uploading before we
	// simulate SIGKILL right after the remote 0-byte rev-1 stub is created.
	spy1 := &spyFS{BaseFS: inofs.BaseFS{Inner: mem}, mem: mem}
	block := make(chan struct{})
	spy1.blockCh = block

	wb1, err := New(spy1, Config{
		Policy:              PolicyWriteBack,
		SyncMode:            SyncInteractive,
		Exclusive:           true,
		FlushInterval:       time.Hour,
		FlushDebounce:       time.Hour,
		StreamingChunkBytes: -1,
		SpillThresholdBytes: 512 * 1024,
		CacheDir:            cacheDir,
		WriteCacheFreeRatio: -1,
	})
	if err != nil {
		t.Fatalf("new wb1: %v", err)
	}
	if err := wb1.Start(ctx); err != nil {
		t.Fatalf("start wb1: %v", err)
	}

	// Simulate crash-recovery.t: non-exclusive create + 5 MiB spilled write
	// (> inlineCap 4 MiB) + interactive Fsync persisting stageKindCreate WAL.
	attr, f, err := wb1.Create(ctx, inofs.RootIno, "large-spill.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_TRUNC))
	if err != nil {
		t.Fatalf("create large-spill.bin: %v", err)
	}
	if !IsTempIno(attr.Ino) {
		t.Fatalf("expected temp inode, got %d", attr.Ino)
	}

	payload := make([]byte, 5*1024*1024)
	fillPattern(payload, 42)
	for off := 0; off < len(payload); off += 512 * 1024 {
		if _, err := f.WriteAt(ctx, int64(off), payload[off:off+512*1024]); err != nil {
			t.Fatalf("write at %d: %v", off, err)
		}
	}
	if wb1.SpilledBytes() == 0 {
		t.Fatalf("expected large-spill.bin to spill to disk")
	}
	if err := f.Fsync(ctx, false); err != nil {
		t.Fatalf("interactive fsync: %v", err)
	}
	_ = f.Release(ctx)

	// Simulate immediate SIGKILL before background upload or rewriteStages finishes.
	wb1.bgCancel()
	wb1.bgWG.Wait()
	close(block)

	if wb1.StagedCount() != 1 {
		t.Fatalf("staged count = %d, want 1", wb1.StagedCount())
	}

	// Verify WAL on disk has stageKindCreate + stageFlagHasCreateMtime without stageFlagHasMtime.
	walFiles, _, err := wb1.stage.scanForRecovery()
	if err != nil || len(walFiles) != 1 {
		t.Fatalf("scanForRecovery: files=%v err=%v", walFiles, err)
	}
	rd, err := wb1.stage.verifyAndOpen(walFiles[0])
	if err != nil {
		t.Fatalf("verifyAndOpen: %v", err)
	}
	if rd.meta.Kind != stageKindCreate {
		rd.close()
		t.Fatalf("WAL kind = %d, want stageKindCreate", rd.meta.Kind)
	}
	if rd.meta.Flags&stageFlagHasCreateMtime == 0 || rd.meta.Mtime.UnixMilli() <= 0 {
		rd.close()
		t.Fatalf("WAL missing stageFlagHasCreateMtime: flags=0x%x mtime=%v", rd.meta.Flags, rd.meta.Mtime)
	}
	if rd.meta.Flags&stageFlagHasMtime != 0 {
		rd.close()
		t.Fatalf("WAL unexpectedly set stageFlagHasMtime without explicit SetAttr")
	}
	wantMtimeMs := rd.meta.Mtime.UnixMilli()
	rd.close()

	// Simulate commitTempBatch running ForwardBatchCreate (creating a 0-byte
	// rev-1 stub on remote via prepareCreateItemLocked) and SIGKILL striking
	// BEFORE rewriteStages rewrites the 5 MiB stageKindCreate WAL.
	wb1.mu.Lock()
	tn := wb1.tempNodes[attr.Ino]
	if tn == nil {
		wb1.mu.Unlock()
		t.Fatalf("expected tempNode for %d", attr.Ino)
	}
	if tn.mtime.Truncate(time.Millisecond) != tn.mtime {
		wb1.mu.Unlock()
		t.Fatalf("tempNode.mtime not truncated to ms: %v", tn.mtime)
	}
	prep := wb1.prepareCreateItemLocked(tn, true)
	wb1.mu.Unlock()

	if prep.tookInline {
		t.Fatalf("5 MiB spilled file must not inline into BatchCreate")
	}
	if prep.item.Mtime == nil || prep.item.Mtime.UnixMilli() != wantMtimeMs {
		t.Fatalf("prepareCreateItemLocked Mtime = %v, want %dms", prep.item.Mtime, wantMtimeMs)
	}
	res, err := inofs.ForwardBatchCreate(ctx, mem, []inofs.BatchCreateItem{prep.item})
	if err != nil || len(res) != 1 || res[0].Err != nil {
		t.Fatalf("ForwardBatchCreate stub: res=%+v err=%v", res, err)
	}
	if res[0].Attr.Size != 0 || res[0].Attr.Revision != 1 || res[0].Attr.Mtime.UnixMilli() != wantMtimeMs {
		t.Fatalf("remote stub attr = %+v, want size=0 rev=1 mtime_ms=%d", res[0].Attr, wantMtimeMs)
	}

	// Remount with fresh FS on the same CacheDir + remote MemFS.
	wb2, err := New(mem, Config{
		Policy:              PolicyWriteBack,
		SyncMode:            SyncInteractive,
		Exclusive:           true,
		CacheDir:            cacheDir,
		WriteCacheFreeRatio: -1,
	})
	if err != nil {
		t.Fatalf("new wb2: %v", err)
	}
	if err := wb2.Start(ctx); err != nil {
		t.Fatalf("wb2 Start (recovery) failed: %v", err)
	}
	t.Cleanup(func() { _ = wb2.Stop(ctx) })

	rs := wb2.RecoverStats()
	if rs.RecoveredCreates != 1 || rs.FailedFiles != 0 || rs.RecoveredBytes != int64(len(payload)) || wb2.StagedCount() != 0 {
		t.Fatalf("unexpected recovery stats: %+v staged=%d", rs, wb2.StagedCount())
	}

	gotAttr, err := mem.Lookup(ctx, inofs.RootIno, "large-spill.bin")
	if err != nil {
		t.Fatalf("lookup recovered large-spill.bin: %v", err)
	}
	if gotAttr.Ino != res[0].Attr.Ino {
		t.Fatalf("recovered inode = %d, want adopted stub inode %d", gotAttr.Ino, res[0].Attr.Ino)
	}
	if gotAttr.Size != int64(len(payload)) {
		t.Fatalf("recovered size = %d, want %d", gotAttr.Size, len(payload))
	}
	raw, err := mem.BatchRead(ctx, []uint64{gotAttr.Ino})
	if err != nil {
		t.Fatalf("read recovered large-spill.bin: %v", err)
	}
	if !bytes.Equal(raw[gotAttr.Ino], payload) {
		t.Fatalf("recovered 5 MiB payload mismatch")
	}
}

func TestRecoverCreateReplayBatchCreateStampsMtimeForSubsequentCrash(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	cacheDir := t.TempDir()

	wb1, err := New(mem, Config{
		Policy:              PolicyWriteBack,
		SyncMode:            SyncInteractive,
		Exclusive:           true,
		FlushInterval:       time.Hour,
		FlushDebounce:       time.Hour,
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

	_, f, err := wb1.Create(ctx, inofs.RootIno, "double-crash.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	wantPayload := []byte("recovered-after-replay-crash-before-checkpoint")
	if _, err := f.WriteAt(ctx, 0, wantPayload); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := f.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}
	_ = f.Release(ctx)
	wb1.bgCancel()
	wb1.bgWG.Wait()

	// Save a copy of the original stageKindCreate WAL to simulate a crash right
	// after replayWALRecord's bc.BatchCreate committed the stub on remote and
	// before checkpointWAL could replace the WAL on disk.
	walFiles, _, err := wb1.stage.scanForRecovery()
	if err != nil || len(walFiles) != 1 {
		t.Fatalf("scanForRecovery: files=%v err=%v", walFiles, err)
	}
	walPath := filepath.Join(cacheDir, "staging", walFiles[0])
	origWALBytes, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatalf("read original WAL: %v", err)
	}

	// Intercept BatchCreate during wb2.Recover: commit the item on MemFS, then
	// simulate process crash by returning a transient error before promotion.
	gated := newGatedBatchCreateFS(mem)
	var batchCreateMtimeSet atomic.Bool
	gated.onBatchCreate = func(ctx context.Context, items []inofs.BatchCreateItem) ([]inofs.BatchCreateResult, error) {
		if len(items) == 1 && items[0].Mtime != nil && items[0].Exclusive {
			batchCreateMtimeSet.Store(true)
		}
		res, berr := mem.BatchCreate(ctx, items)
		if berr != nil || len(res) != 1 || res[0].Err != nil {
			return res, berr
		}
		return nil, io.ErrUnexpectedEOF
	}

	wb2, err := New(gated, Config{
		Policy:              PolicyWriteBack,
		Exclusive:           true,
		CacheDir:            cacheDir,
		WriteCacheFreeRatio: -1,
	})
	if err != nil {
		t.Fatalf("new wb2: %v", err)
	}
	if recErr := wb2.Start(ctx); !errors.Is(recErr, io.ErrUnexpectedEOF) {
		t.Fatalf("wb2 Start err = %v, want io.ErrUnexpectedEOF", recErr)
	}
	_ = wb2.Stop(ctx)
	if !batchCreateMtimeSet.Load() {
		t.Fatalf("expected replayWALRecord to call BatchCreate with Exclusive=true and Mtime set")
	}

	// Ensure original stageKindCreate WAL is still on disk.
	if err := os.WriteFile(walPath, origWALBytes, 0o600); err != nil {
		t.Fatalf("restore WAL: %v", err)
	}

	// Now wb3 retries with the stub already created on remote by wb2's BatchCreate;
	// because wb2 stamped our exact createMtime, wb3 adopts the stub and recovers cleanly!
	wb3, err := New(mem, Config{
		Policy:              PolicyWriteBack,
		Exclusive:           true,
		CacheDir:            cacheDir,
		WriteCacheFreeRatio: -1,
	})
	if err != nil {
		t.Fatalf("new wb3: %v", err)
	}
	if err := wb3.Start(ctx); err != nil {
		t.Fatalf("wb3 Start failed: %v", err)
	}
	t.Cleanup(func() { _ = wb3.Stop(ctx) })

	if wb3.StagedCount() != 0 {
		t.Fatalf("wb3 staged count = %d, want 0", wb3.StagedCount())
	}
	gotAttr, err := mem.Lookup(ctx, inofs.RootIno, "double-crash.bin")
	if err != nil {
		t.Fatalf("lookup double-crash.bin: %v", err)
	}
	raw, _ := mem.BatchRead(ctx, []uint64{gotAttr.Ino})
	if !bytes.Equal(raw[gotAttr.Ino], wantPayload) {
		t.Fatalf("recovered payload = %q, want %q", raw[gotAttr.Ino], wantPayload)
	}
}

func TestRecoverCreateStubAdoptionRejectsConflicts(t *testing.T) {
	type conflictCase struct {
		name      string
		fileName  string
		openFlags uint32
		seed      func(t *testing.T, mem *inofs.MemFS, gated *gatedBatchCreateFS, name string, walMtime time.Time)
		verify    func(t *testing.T, mem *inofs.MemFS, name string)
	}

	cases := []conflictCase{
		{
			name:      "non_empty_existing_file_same_mtime",
			fileName:  "non-empty.bin",
			openFlags: uint32(os.O_RDWR | os.O_CREATE),
			seed: func(t *testing.T, mem *inofs.MemFS, _ *gatedBatchCreateFS, name string, walMtime time.Time) {
				t.Helper()
				mt := walMtime
				res, err := mem.BatchCreate(context.Background(), []inofs.BatchCreateItem{{
					ParentIno: inofs.RootIno,
					Name:      name,
					Kind:      inofs.KindRegular,
					Mode:      0o644,
					Exclusive: true,
					Data:      []byte("other writer data"),
					Mtime:     &mt,
				}})
				if err != nil || len(res) != 1 || res[0].Err != nil {
					t.Fatalf("seed non-empty: res=%+v err=%v", res, err)
				}
			},
			verify: func(t *testing.T, mem *inofs.MemFS, name string) {
				t.Helper()
				a, err := mem.Lookup(context.Background(), inofs.RootIno, name)
				if err != nil {
					t.Fatalf("lookup %s: %v", name, err)
				}
				raw, _ := mem.BatchRead(context.Background(), []uint64{a.Ino})
				if string(raw[a.Ino]) != "other writer data" {
					t.Fatalf("%s content = %q, want %q", name, raw[a.Ino], "other writer data")
				}
			},
		},
		{
			name:      "empty_rev2_existing_file_same_mtime",
			fileName:  "empty-rev2.bin",
			openFlags: uint32(os.O_RDWR | os.O_CREATE),
			seed: func(t *testing.T, mem *inofs.MemFS, _ *gatedBatchCreateFS, name string, walMtime time.Time) {
				t.Helper()
				ctx := context.Background()
				mt := walMtime
				res, err := mem.BatchCreate(ctx, []inofs.BatchCreateItem{{
					ParentIno: inofs.RootIno,
					Name:      name,
					Kind:      inofs.KindRegular,
					Mode:      0o644,
					Exclusive: true,
					Mtime:     &mt,
				}})
				if err != nil || len(res) != 1 || res[0].Err != nil {
					t.Fatalf("seed empty-rev2: res=%+v err=%v", res, err)
				}
				// Truncate to 0 advances revision to 2 while keeping size 0 and matching mtime.
				zero := int64(0)
				updated, err := mem.SetAttr(ctx, res[0].Attr.Ino, inofs.SetAttrRequest{Size: &zero, Mtime: &mt})
				if err != nil {
					t.Fatalf("bump rev: %v", err)
				}
				if updated.Size != 0 || updated.Revision < 2 || updated.Mtime.UnixMilli() != walMtime.UnixMilli() {
					t.Fatalf("unexpected rev2 seed attr: %+v", updated)
				}
			},
			verify: func(t *testing.T, mem *inofs.MemFS, name string) {
				t.Helper()
				a, err := mem.Lookup(context.Background(), inofs.RootIno, name)
				if err != nil {
					t.Fatalf("lookup %s: %v", name, err)
				}
				if a.Size != 0 {
					t.Fatalf("%s was overwritten: size=%d, want 0", name, a.Size)
				}
			},
		},
		{
			name:      "empty_rev1_different_mtime",
			fileName:  "diff-mtime.bin",
			openFlags: uint32(os.O_RDWR | os.O_CREATE),
			seed: func(t *testing.T, mem *inofs.MemFS, _ *gatedBatchCreateFS, name string, walMtime time.Time) {
				t.Helper()
				mt := walMtime.Add(time.Millisecond)
				res, err := mem.BatchCreate(context.Background(), []inofs.BatchCreateItem{{
					ParentIno: inofs.RootIno,
					Name:      name,
					Kind:      inofs.KindRegular,
					Mode:      0o644,
					Exclusive: true,
					Mtime:     &mt,
				}})
				if err != nil || len(res) != 1 || res[0].Err != nil {
					t.Fatalf("seed diff-mtime: res=%+v err=%v", res, err)
				}
			},
			verify: func(t *testing.T, mem *inofs.MemFS, name string) {
				t.Helper()
				a, err := mem.Lookup(context.Background(), inofs.RootIno, name)
				if err != nil {
					t.Fatalf("lookup %s: %v", name, err)
				}
				if a.Size != 0 || a.Revision != 1 {
					t.Fatalf("%s was mutated: attr=%+v", name, a)
				}
			},
		},
		{
			name:      "o_excl_wal_with_matching_empty_rev1_stub",
			fileName:  "excl-matching.bin",
			openFlags: uint32(os.O_RDWR | os.O_CREATE | os.O_EXCL),
			seed: func(t *testing.T, mem *inofs.MemFS, _ *gatedBatchCreateFS, name string, walMtime time.Time) {
				t.Helper()
				mt := walMtime
				res, err := mem.BatchCreate(context.Background(), []inofs.BatchCreateItem{{
					ParentIno: inofs.RootIno,
					Name:      name,
					Kind:      inofs.KindRegular,
					Mode:      0o644,
					Exclusive: true,
					Mtime:     &mt,
				}})
				if err != nil || len(res) != 1 || res[0].Err != nil {
					t.Fatalf("seed excl-matching: res=%+v err=%v", res, err)
				}
			},
			verify: func(t *testing.T, mem *inofs.MemFS, name string) {
				t.Helper()
				a, err := mem.Lookup(context.Background(), inofs.RootIno, name)
				if err != nil {
					t.Fatalf("lookup %s: %v", name, err)
				}
				if a.Size != 0 || a.Revision != 1 {
					t.Fatalf("%s was mutated despite O_EXCL: attr=%+v", name, a)
				}
			},
		},
		{
			name:      "non_regular_dir_existing_entry",
			fileName:  "existing-dir",
			openFlags: uint32(os.O_RDWR | os.O_CREATE),
			seed: func(t *testing.T, mem *inofs.MemFS, _ *gatedBatchCreateFS, name string, walMtime time.Time) {
				t.Helper()
				ctx := context.Background()
				dirAttr, err := mem.Mkdir(ctx, inofs.RootIno, name, 0o755)
				if err != nil {
					t.Fatalf("seed mkdir: %v", err)
				}
				mt := walMtime
				if _, err := mem.SetAttr(ctx, dirAttr.Ino, inofs.SetAttrRequest{Mtime: &mt}); err != nil {
					t.Fatalf("set dir mtime: %v", err)
				}
			},
			verify: func(t *testing.T, mem *inofs.MemFS, name string) {
				t.Helper()
				a, err := mem.Lookup(context.Background(), inofs.RootIno, name)
				if err != nil || a.Kind != inofs.KindDir {
					t.Fatalf("%s expected dir untouched: attr=%+v err=%v", name, a, err)
				}
			},
		},
		{
			name:      "lookup_error_during_probe",
			fileName:  "lookup-err.bin",
			openFlags: uint32(os.O_RDWR | os.O_CREATE),
			seed: func(t *testing.T, mem *inofs.MemFS, gated *gatedBatchCreateFS, name string, walMtime time.Time) {
				t.Helper()
				mt := walMtime
				res, err := mem.BatchCreate(context.Background(), []inofs.BatchCreateItem{{
					ParentIno: inofs.RootIno,
					Name:      name,
					Kind:      inofs.KindRegular,
					Mode:      0o644,
					Exclusive: true,
					Mtime:     &mt,
				}})
				if err != nil || len(res) != 1 || res[0].Err != nil {
					t.Fatalf("seed lookup-err: res=%+v err=%v", res, err)
				}
				gated.onLookup = func(context.Context, uint64, string) (inofs.Attr, error) {
					return inofs.Attr{}, inofs.ErrAccess
				}
			},
			verify: func(t *testing.T, mem *inofs.MemFS, name string) {
				t.Helper()
				a, err := mem.Lookup(context.Background(), inofs.RootIno, name)
				if err != nil {
					t.Fatalf("lookup %s: %v", name, err)
				}
				if a.Size != 0 || a.Revision != 1 {
					t.Fatalf("%s was mutated despite lookup error: attr=%+v", name, a)
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			mem := inofs.NewMemFS()
			cacheDir := t.TempDir()

			wb1, err := New(mem, Config{
				Policy:              PolicyWriteBack,
				SyncMode:            SyncInteractive,
				Exclusive:           true,
				FlushInterval:       time.Hour,
				FlushDebounce:       time.Hour,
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

			_, f, err := wb1.Create(ctx, inofs.RootIno, tc.fileName, 0o644, tc.openFlags)
			if err != nil {
				t.Fatalf("create %s: %v", tc.fileName, err)
			}
			if _, err := f.WriteAt(ctx, 0, []byte("my-crash-wal-data")); err != nil {
				t.Fatalf("write: %v", err)
			}
			if err := f.Flush(ctx); err != nil {
				t.Fatalf("flush: %v", err)
			}
			_ = f.Release(ctx)

			walFiles, _, err := wb1.stage.scanForRecovery()
			if err != nil || len(walFiles) != 1 {
				t.Fatalf("scanForRecovery: files=%v err=%v", walFiles, err)
			}
			rd, err := wb1.stage.verifyAndOpen(walFiles[0])
			if err != nil {
				t.Fatalf("verifyAndOpen: %v", err)
			}
			walMtime := rd.meta.Mtime
			rd.close()

			wb1.bgCancel()
			wb1.bgWG.Wait()

			gated := newGatedBatchCreateFS(mem)
			tc.seed(t, mem, gated, tc.fileName, walMtime)

			wb2, err := New(gated, Config{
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
			if wb2.StagedCount() != 1 {
				t.Fatalf("WAL was not preserved on conflict: staged=%d", wb2.StagedCount())
			}
			tc.verify(t, mem, tc.fileName)
		})
	}
}

func TestPersistStageForInodeWaitsOnInFlightCommitTempBatch(t *testing.T) {
	t.Run("waits_for_inflight_create_and_persists_node_wal", func(t *testing.T) {
		ctx := context.Background()
		mem := inofs.NewMemFS()
		gated := newGatedBatchCreateFS(mem)
		cacheDir := t.TempDir()

		entered := make(chan struct{})
		release := make(chan struct{})
		var enteredOnce sync.Once
		gated.onBatchCreate = func(ctx context.Context, items []inofs.BatchCreateItem) ([]inofs.BatchCreateResult, error) {
			enteredOnce.Do(func() { close(entered) })
			<-release
			return mem.BatchCreate(ctx, items)
		}

		wb, err := New(gated, Config{
			Policy:              PolicyWriteBack,
			SyncMode:            SyncInteractive,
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
		t.Cleanup(func() { _ = wb.Stop(ctx) })

		attr, f, err := wb.Create(ctx, inofs.RootIno, "inflight-stage.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("create: %v", err)
		}
		// Sparse write at offset 4096 cannot inline in BatchCreate, leaving dirty
		// data on realIno after commitTempBatch completes.
		if _, err := f.WriteAt(ctx, 4096, []byte("persist-as-node-wal")); err != nil {
			t.Fatalf("write: %v", err)
		}
		_ = f.Release(ctx)

		matErrCh := make(chan error, 1)
		go func() {
			matErrCh <- wb.materializeTempIno(ctx, attr.Ino, 0)
		}()

		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for BatchCreate to start")
		}

		stageErrCh := make(chan error, 1)
		go func() {
			stageErrCh <- wb.persistStageForInode(attr.Ino, true)
		}()

		// Confirm persistStageForInode is waiting on inFlightCreates rather than
		// writing a stale stageKindCreate WAL immediately.
		select {
		case err := <-stageErrCh:
			close(release)
			t.Fatalf("persistStageForInode returned prematurely while commitTempBatch was in-flight: err=%v", err)
		case <-time.After(30 * time.Millisecond):
		}

		close(release)

		if err := <-matErrCh; err != nil {
			t.Fatalf("materializeTempIno failed: %v", err)
		}
		if err := <-stageErrCh; err != nil {
			t.Fatalf("persistStageForInode failed: %v", err)
		}

		if wb.StagedCount() != 1 {
			t.Fatalf("staged count = %d, want 1", wb.StagedCount())
		}
		walFiles, _, err := wb.stage.scanForRecovery()
		if err != nil || len(walFiles) != 1 {
			t.Fatalf("scanForRecovery: files=%v err=%v", walFiles, err)
		}
		rd, err := wb.stage.verifyAndOpen(walFiles[0])
		if err != nil {
			t.Fatalf("verifyAndOpen: %v", err)
		}
		defer rd.close()

		if rd.meta.Kind != stageKindNode {
			t.Fatalf("WAL kind = %d, want stageKindNode (%d)", rd.meta.Kind, stageKindNode)
		}
		if !rd.meta.hasBaseRevision() || rd.meta.BaseRevision != 1 {
			t.Fatalf("WAL BaseRevision = %d (has=%v), want 1", rd.meta.BaseRevision, rd.meta.hasBaseRevision())
		}
		wb.mu.Lock()
		realIno := wb.resolveInoLocked(attr.Ino)
		buf := wb.inodes[realIno]
		stagedIsTemp := buf != nil && buf.stagedIsTemp
		wb.mu.Unlock()
		if stagedIsTemp {
			t.Fatalf("expected buf.stagedIsTemp == false after waiting on commitTempBatch")
		}
		wantNodeID, ok := mem.ResolveNodeID(realIno)
		if !ok || rd.meta.NodeID != wantNodeID {
			t.Fatalf("WAL NodeID = %q, want %q", rd.meta.NodeID, wantNodeID)
		}
	})

	t.Run("no_deadlock_when_already_staged_and_commit_rewrites_stage", func(t *testing.T) {
		ctx := context.Background()
		mem := inofs.NewMemFS()
		gated := newGatedBatchCreateFS(mem)
		cacheDir := t.TempDir()

		entered := make(chan struct{})
		release := make(chan struct{})
		var enteredOnce sync.Once
		gated.onBatchCreate = func(ctx context.Context, items []inofs.BatchCreateItem) ([]inofs.BatchCreateResult, error) {
			enteredOnce.Do(func() { close(entered) })
			<-release
			return mem.BatchCreate(ctx, items)
		}

		wb, err := New(gated, Config{
			Policy:              PolicyWriteBack,
			SyncMode:            SyncInteractive,
			LazyStaging:         true,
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
		t.Cleanup(func() { _ = wb.Stop(ctx) })

		attr, f, err := wb.Create(ctx, inofs.RootIno, "already-staged.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("create: %v", err)
		}
		if _, err := f.WriteAt(ctx, 4096, []byte("pre-staged-sparse")); err != nil {
			t.Fatalf("write: %v", err)
		}
		// Lazy flush creates a stageKindCreate WAL (stagedOnDisk=true, stagedIsTemp=true, stagedSynced=false).
		if err := f.Flush(ctx); err != nil {
			t.Fatalf("lazy flush: %v", err)
		}
		_ = f.Release(ctx)

		matErrCh := make(chan error, 1)
		go func() {
			matErrCh <- wb.materializeTempIno(ctx, attr.Ino, 0)
		}()

		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for BatchCreate")
		}

		// Concurrent Fsync -> persistStageForInode(syncNow=true) while commitTempBatch
		// will enter rewriteStages -> persistStageForInode(realIno, false) and acquire buf.stageMu.
		stageErrCh := make(chan error, 1)
		go func() {
			stageErrCh <- wb.persistStageForInode(attr.Ino, true)
		}()

		time.Sleep(25 * time.Millisecond)
		close(release)

		select {
		case err := <-matErrCh:
			if err != nil {
				t.Fatalf("materializeTempIno failed: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("deadlock detected in commitTempBatch rewriteStages")
		}
		select {
		case err := <-stageErrCh:
			if err != nil {
				t.Fatalf("persistStageForInode failed: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("deadlock detected in persistStageForInode")
		}

		walFiles, _, err := wb.stage.scanForRecovery()
		if err != nil || len(walFiles) != 1 {
			t.Fatalf("scanForRecovery: files=%v err=%v", walFiles, err)
		}
		rd, err := wb.stage.verifyAndOpen(walFiles[0])
		if err != nil {
			t.Fatalf("verifyAndOpen: %v", err)
		}
		defer rd.close()
		if rd.meta.Kind != stageKindNode {
			t.Fatalf("WAL kind = %d, want stageKindNode", rd.meta.Kind)
		}
	})
}

func TestWritebackPerfCommitCounters(t *testing.T) {
	readCounters := func(t *testing.T, p *perf.Counters) map[string]uint64 {
		t.Helper()
		raw, ok := p.SnapshotJSON()
		if !ok {
			t.Fatal("SnapshotJSON returned ok=false")
		}
		var snap struct {
			Counters map[string]uint64 `json:"Counters"`
		}
		if err := json.Unmarshal(raw, &snap); err != nil {
			t.Fatalf("unmarshal perf snapshot: %v", err)
		}
		return snap.Counters
	}

	t.Run("clean_run_has_zero_errors_retries_failures", func(t *testing.T) {
		ctx := context.Background()
		mem := inofs.NewMemFS()
		counters := perf.NewCounters(true)

		wb, err := New(mem, Config{
			Policy:              PolicyWriteBack,
			Exclusive:           true,
			FlushInterval:       time.Hour,
			FlushDebounce:       time.Hour,
			StreamingChunkBytes: -1,
			Perf:                counters,
		})
		if err != nil {
			t.Fatalf("new wb: %v", err)
		}
		if err := wb.Start(ctx); err != nil {
			t.Fatalf("start wb: %v", err)
		}
		t.Cleanup(func() { _ = wb.Stop(ctx) })

		// 1. Small inline deferred create.
		_, f1, err := wb.Create(ctx, inofs.RootIno, "inline.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("create inline: %v", err)
		}
		if _, err := f1.WriteAt(ctx, 0, []byte("hello")); err != nil {
			t.Fatalf("write inline: %v", err)
		}
		_ = f1.Release(ctx)

		// 2. Sparse deferred create (1 BatchCreate + 1 flushLockedBuf).
		_, f2, err := wb.Create(ctx, inofs.RootIno, "sparse.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("create sparse: %v", err)
		}
		if _, err := f2.WriteAt(ctx, 4096, []byte("world")); err != nil {
			t.Fatalf("write sparse: %v", err)
		}
		_ = f2.Release(ctx)

		if err := wb.Drain(ctx); err != nil {
			t.Fatalf("drain: %v", err)
		}

		c := readCounters(t, counters)
		if c["commit_enqueue"] != 3 || c["commit_success"] != 3 {
			t.Fatalf("commit counters = enqueue:%d success:%d, want 3/3", c["commit_enqueue"], c["commit_success"])
		}
		if c["commit_enqueue_error"] != 0 || c["commit_retry"] != 0 || c["commit_failure"] != 0 {
			t.Fatalf("unexpected error/retry/failure counters: enqueue_error=%d retry=%d failure=%d",
				c["commit_enqueue_error"], c["commit_retry"], c["commit_failure"])
		}
	})

	t.Run("transient_retry_terminal_failure_and_enqueue_error", func(t *testing.T) {
		ctx := context.Background()
		spy := newSpyFS()
		counters := perf.NewCounters(true)

		wb, err := New(spy, Config{
			Policy:                PolicyWriteBack,
			Exclusive:             true,
			CommitQueueMaxPending: 2,
			FlushInterval:         time.Hour,
			FlushDebounce:         time.Hour,
			StreamingChunkBytes:   -1,
			Perf:                  counters,
		})
		if err != nil {
			t.Fatalf("new wb: %v", err)
		}
		if err := wb.Start(ctx); err != nil {
			t.Fatalf("start wb: %v", err)
		}
		t.Cleanup(func() {
			spy.mu.Lock()
			spy.failNext = nil
			spy.mu.Unlock()
			_ = wb.Stop(ctx)
		})

		// Fill commit queue to CommitQueueMaxPending=2.
		for _, name := range []string{"q1.txt", "q2.txt"} {
			_, f, err := wb.Create(ctx, inofs.RootIno, name, 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("create %s: %v", name, err)
			}
			_ = f.Release(ctx)
		}

		// Inject transient ErrAgain -> 3rd create hits CommitQueueMaxPending backpressure,
		// fails flushTempBatch with transient retries and records enqueue_error.
		spy.mu.Lock()
		spy.failNext = inofs.ErrAgain
		spy.mu.Unlock()
		if _, _, err := wb.Create(ctx, inofs.RootIno, "q3.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE)); !errors.Is(err, inofs.ErrAgain) {
			t.Fatalf("3rd create err = %v, want ErrAgain", err)
		}

		c := readCounters(t, counters)
		if c["commit_enqueue_error"] != 1 {
			t.Fatalf("commit_enqueue_error = %d, want 1", c["commit_enqueue_error"])
		}
		if c["commit_retry"] != 2 || c["commit_failure"] != 0 {
			t.Fatalf("after transient err: retry=%d failure=%d, want 2/0", c["commit_retry"], c["commit_failure"])
		}

		// Inject terminal ErrAccess -> Drain records commit_failure.
		spy.mu.Lock()
		spy.failNext = inofs.ErrAccess
		spy.mu.Unlock()
		if err := wb.Drain(ctx); !errors.Is(err, inofs.ErrAccess) {
			t.Fatalf("drain err = %v, want ErrAccess", err)
		}
		c = readCounters(t, counters)
		if c["commit_failure"] != 2 {
			t.Fatalf("after terminal err: failure=%d, want 2", c["commit_failure"])
		}

		// Clear fault -> Drain succeeds.
		spy.mu.Lock()
		spy.failNext = nil
		spy.mu.Unlock()
		if err := wb.Drain(ctx); err != nil {
			t.Fatalf("final drain: %v", err)
		}
		c = readCounters(t, counters)
		if c["commit_success"] != 2 {
			t.Fatalf("after recovery drain: success=%d, want 2", c["commit_success"])
		}
	})
}
