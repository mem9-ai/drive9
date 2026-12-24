package writeback

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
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

func TestRecoverCreateRejectsIndistinguishableThirdPartyEmptyRev1Stub(t *testing.T) {
	t.Run("non_exclusive_auto_mtime_spilled_create", func(t *testing.T) {
		ctx := context.Background()
		mem := inofs.NewMemFS()
		cacheDir := t.TempDir()

		// Block remote commits on wb1 so Client A's deferred create never reaches
		// the server before crash.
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

		wb1.mu.Lock()
		tn := wb1.tempNodes[attr.Ino]
		if tn == nil {
			wb1.mu.Unlock()
			t.Fatalf("expected tempNode for %d", attr.Ino)
		}
		autoMtime := tn.mtime.Truncate(time.Millisecond)
		wb1.mu.Unlock()

		// Simulate SIGKILL before Client A's deferred create reaches the server.
		wb1.bgCancel()
		wb1.bgWG.Wait()
		close(block)

		if wb1.StagedCount() != 1 {
			t.Fatalf("staged count = %d, want 1", wb1.StagedCount())
		}

		// Verify WAL on disk is stageKindCreate without legacy create-mtime flag or explicit mtime.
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
		if rd.meta.Flags&stageFlagLegacyCreateMtime != 0 {
			rd.close()
			t.Fatalf("new WAL must not set deprecated stageFlagLegacyCreateMtime: flags=0x%x", rd.meta.Flags)
		}
		if rd.meta.Flags&stageFlagHasMtime != 0 {
			rd.close()
			t.Fatalf("WAL unexpectedly set stageFlagHasMtime without explicit SetAttr")
		}
		rd.close()

		// Another client creates an indistinguishable empty rev-1 file at the same
		// name with the exact same millisecond mtime (distinct NodeID).
		thirdPartyMtime := autoMtime
		res, err := mem.BatchCreate(ctx, []inofs.BatchCreateItem{{
			ParentIno:     inofs.RootIno,
			Name:          "large-spill.bin",
			Kind:          inofs.KindRegular,
			Mode:          0o644,
			Exclusive:     true,
			Mtime:         &thirdPartyMtime,
			MtimeExplicit: true,
		}})
		if err != nil || len(res) != 1 || res[0].Err != nil {
			t.Fatalf("third-party BatchCreate: res=%+v err=%v", res, err)
		}
		thirdPartyAttr := res[0].Attr
		thirdPartyNodeID, ok := mem.ResolveNodeID(thirdPartyAttr.Ino)
		if !ok {
			t.Fatalf("resolve third-party node_id for ino %d", thirdPartyAttr.Ino)
		}
		if thirdPartyAttr.Size != 0 || thirdPartyAttr.Revision != 1 || thirdPartyAttr.Mtime.UnixMilli() != autoMtime.UnixMilli() {
			t.Fatalf("unexpected third-party stub attr = %+v, want size=0 rev=1 mtime_ms=%d", thirdPartyAttr, autoMtime.UnixMilli())
		}

		// Remount Client A: recovery MUST fail closed with ErrRecoveryConflict
		// wrapping ErrExist, retain the WAL, and leave the third-party file untouched.
		gated := newGatedBatchCreateFS(mem)
		gated.onLookup = func(context.Context, uint64, string) (inofs.Attr, error) {
			t.Fatalf("unexpected Lookup probe during stageKindCreate ErrExist conflict")
			return inofs.Attr{}, nil
		}
		wb2, err := New(gated, Config{
			Policy:              PolicyWriteBack,
			SyncMode:            SyncInteractive,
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
			t.Fatalf("wb2 Start err = %v, want ErrRecoveryConflict", recErr)
		}
		if !errors.Is(recErr, inofs.ErrExist) {
			t.Fatalf("wb2 Start err = %v, want wrapped inofs.ErrExist", recErr)
		}
		if wb2.StagedCount() != 1 {
			t.Fatalf("WAL was not retained on conflict: staged=%d, want 1", wb2.StagedCount())
		}
		if rs := wb2.RecoverStats(); rs.RecoveredCreates != 0 || rs.FailedFiles != 1 {
			t.Fatalf("unexpected recovery stats: %+v", rs)
		}

		gotAttr, err := mem.Lookup(ctx, inofs.RootIno, "large-spill.bin")
		if err != nil {
			t.Fatalf("lookup third-party large-spill.bin: %v", err)
		}
		gotNodeID, ok := mem.ResolveNodeID(gotAttr.Ino)
		if !ok || gotNodeID != thirdPartyNodeID || gotAttr.Ino != thirdPartyAttr.Ino {
			t.Fatalf("third-party identity changed: got ino=%d node=%q, want ino=%d node=%q",
				gotAttr.Ino, gotNodeID, thirdPartyAttr.Ino, thirdPartyNodeID)
		}
		if gotAttr.Size != 0 || gotAttr.Revision != 1 || gotAttr.Mtime.UnixMilli() != autoMtime.UnixMilli() {
			t.Fatalf("third-party file was mutated: got %+v, want size=0 rev=1 mtime_ms=%d", gotAttr, autoMtime.UnixMilli())
		}
		raw, err := mem.BatchRead(ctx, []uint64{gotAttr.Ino})
		if err != nil {
			t.Fatalf("read third-party large-spill.bin: %v", err)
		}
		if len(raw[gotAttr.Ino]) != 0 {
			t.Fatalf("third-party file content modified: got %d bytes, want 0", len(raw[gotAttr.Ino]))
		}
	})

	t.Run("deferred_explicit_setattr_mtime_collision", func(t *testing.T) {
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

		// Client A creates a non-exclusive deferred file, writes payload, sets an
		// explicit deferred SetAttr(Mtime) to a common timestamp, persists the WAL,
		// and crashes before its deferred create reaches the server.
		attr, f, err := wb1.Create(ctx, inofs.RootIno, "common-mtime.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("create common-mtime.bin: %v", err)
		}
		if _, err := f.WriteAt(ctx, 0, []byte("client-a-local-payload")); err != nil {
			t.Fatalf("write: %v", err)
		}
		commonMtime := time.Date(2026, 6, 1, 12, 0, 0, 123_000_000, time.UTC)
		if _, err := wb1.SetAttr(ctx, attr.Ino, inofs.SetAttrRequest{Mtime: &commonMtime}); err != nil {
			t.Fatalf("deferred SetAttr(Mtime): %v", err)
		}
		if err := f.Fsync(ctx, false); err != nil {
			t.Fatalf("interactive fsync: %v", err)
		}
		_ = f.Release(ctx)

		wb1.bgCancel()
		wb1.bgWG.Wait()

		// Confirm WAL has stageKindCreate + stageFlagHasMtime without deprecated create-mtime bit.
		walFiles, _, err := wb1.stage.scanForRecovery()
		if err != nil || len(walFiles) != 1 {
			t.Fatalf("scanForRecovery: files=%v err=%v", walFiles, err)
		}
		rd, err := wb1.stage.verifyAndOpen(walFiles[0])
		if err != nil {
			t.Fatalf("verifyAndOpen: %v", err)
		}
		if rd.meta.Kind != stageKindCreate || rd.meta.Flags&stageFlagHasMtime == 0 || rd.meta.Flags&stageFlagLegacyCreateMtime != 0 {
			rd.close()
			t.Fatalf("unexpected WAL meta: kind=%d flags=0x%x", rd.meta.Kind, rd.meta.Flags)
		}
		if !rd.meta.Mtime.Equal(commonMtime) {
			rd.close()
			t.Fatalf("WAL explicit mtime = %v, want %v", rd.meta.Mtime, commonMtime)
		}
		rd.close()

		// Client B calls BatchCreate creating an indistinguishable empty rev=1 file
		// with that exact same explicit millisecond mtime and its own distinct NodeID.
		clientBMtime := commonMtime
		res, err := mem.BatchCreate(ctx, []inofs.BatchCreateItem{{
			ParentIno:     inofs.RootIno,
			Name:          "common-mtime.bin",
			Kind:          inofs.KindRegular,
			Mode:          0o644,
			Exclusive:     true,
			Mtime:         &clientBMtime,
			MtimeExplicit: true,
		}})
		if err != nil || len(res) != 1 || res[0].Err != nil {
			t.Fatalf("client B BatchCreate: res=%+v err=%v", res, err)
		}
		clientBAttr := res[0].Attr
		clientBNodeID, ok := mem.ResolveNodeID(clientBAttr.Ino)
		if !ok {
			t.Fatalf("resolve client B node_id for ino %d", clientBAttr.Ino)
		}
		if clientBAttr.Size != 0 || clientBAttr.Revision != 1 || clientBAttr.Mtime.UnixMilli() != commonMtime.UnixMilli() {
			t.Fatalf("unexpected client B attr: %+v", clientBAttr)
		}

		// Client A restarts and runs Start() recovery.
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
		recErr := wb2.Start(ctx)
		t.Cleanup(func() { _ = wb2.Stop(ctx) })

		if !errors.Is(recErr, ErrRecoveryConflict) {
			t.Fatalf("wb2 Start err = %v, want ErrRecoveryConflict", recErr)
		}
		if !errors.Is(recErr, inofs.ErrExist) {
			t.Fatalf("wb2 Start err = %v, want wrapped inofs.ErrExist", recErr)
		}
		if wb2.StagedCount() != 1 {
			t.Fatalf("WAL was not retained on conflict: staged=%d, want 1", wb2.StagedCount())
		}

		gotAttr, err := mem.Lookup(ctx, inofs.RootIno, "common-mtime.bin")
		if err != nil {
			t.Fatalf("lookup client B file: %v", err)
		}
		gotNodeID, ok := mem.ResolveNodeID(gotAttr.Ino)
		if !ok || gotNodeID != clientBNodeID || gotAttr.Ino != clientBAttr.Ino {
			t.Fatalf("client B identity changed: got ino=%d node=%q, want ino=%d node=%q",
				gotAttr.Ino, gotNodeID, clientBAttr.Ino, clientBNodeID)
		}
		if gotAttr.Size != 0 || gotAttr.Revision != 1 || gotAttr.Mtime.UnixMilli() != commonMtime.UnixMilli() {
			t.Fatalf("client B file was mutated: got %+v, want size=0 rev=1 mtime_ms=%d", gotAttr, commonMtime.UnixMilli())
		}
		raw, err := mem.BatchRead(ctx, []uint64{gotAttr.Ino})
		if err != nil {
			t.Fatalf("read client B file: %v", err)
		}
		if len(raw[gotAttr.Ino]) != 0 {
			t.Fatalf("client B file content modified: got %q, want empty", raw[gotAttr.Ino])
		}
	})

	t.Run("legacy_v3_wal_with_create_mtime_bit_decodes_and_conflicts_strictly", func(t *testing.T) {
		ctx := context.Background()
		mem := inofs.NewMemFS()
		cacheDir := t.TempDir()

		rootNodeID, ok := mem.ResolveNodeID(inofs.RootIno)
		if !ok {
			t.Fatalf("resolve root node_id")
		}
		st, err := openStageStore(filepath.Join(cacheDir, "staging"), nil)
		if err != nil {
			t.Fatalf("openStageStore: %v", err)
		}

		commonMtime := time.Date(2025, 1, 2, 3, 4, 5, 678_000_000, time.UTC)
		payload := []byte("legacy-v3-create-wal-payload")
		if _, err := st.PersistStream(stageRecordMeta{
			Kind:         stageKindCreate,
			ParentNodeID: rootNodeID,
			Name:         "legacy-conflict.bin",
			Flags:        stageFlagLegacyCreateMtime,
			Mode:         0o644,
			LogicalSize:  int64(len(payload)),
			Mtime:        commonMtime,
			OpID:         newStageOpID(),
		}, []spanRef{{start: 0, length: int64(len(payload)), data: payload}}); err != nil {
			t.Fatalf("persist legacy v3 WAL: %v", err)
		}

		// Seed matching empty rev=1 file on remote.
		mt := commonMtime
		res, err := mem.BatchCreate(ctx, []inofs.BatchCreateItem{{
			ParentIno:     inofs.RootIno,
			Name:          "legacy-conflict.bin",
			Kind:          inofs.KindRegular,
			Mode:          0o644,
			Exclusive:     true,
			Mtime:         &mt,
			MtimeExplicit: true,
		}})
		if err != nil || len(res) != 1 || res[0].Err != nil {
			t.Fatalf("seed legacy-conflict.bin: res=%+v err=%v", res, err)
		}
		seedAttr := res[0].Attr
		seedNodeID, _ := mem.ResolveNodeID(seedAttr.Ino)

		wb, err := New(mem, Config{
			Policy:              PolicyWriteBack,
			Exclusive:           true,
			CacheDir:            cacheDir,
			WriteCacheFreeRatio: -1,
		})
		if err != nil {
			t.Fatalf("new wb: %v", err)
		}
		recErr := wb.Start(ctx)
		t.Cleanup(func() { _ = wb.Stop(ctx) })

		if !errors.Is(recErr, ErrRecoveryConflict) || !errors.Is(recErr, inofs.ErrExist) {
			t.Fatalf("legacy v3 WAL Start err = %v, want ErrRecoveryConflict wrapping ErrExist", recErr)
		}
		if rs := wb.RecoverStats(); rs.CorruptFiles != 0 || rs.FailedFiles != 1 {
			t.Fatalf("legacy v3 WAL must decode cleanly and report conflict: stats=%+v", rs)
		}
		if wb.StagedCount() != 1 {
			t.Fatalf("legacy v3 WAL not retained on conflict: staged=%d", wb.StagedCount())
		}

		gotAttr, err := mem.Lookup(ctx, inofs.RootIno, "legacy-conflict.bin")
		if err != nil {
			t.Fatalf("lookup legacy-conflict.bin: %v", err)
		}
		gotNodeID, _ := mem.ResolveNodeID(gotAttr.Ino)
		if gotNodeID != seedNodeID || gotAttr.Size != 0 || gotAttr.Revision != 1 {
			t.Fatalf("seed file mutated: got attr=%+v node=%q, want node=%q size=0 rev=1", gotAttr, gotNodeID, seedNodeID)
		}
	})

	t.Run("legacy_v3_wal_with_create_mtime_bit_replays_cleanly_when_absent", func(t *testing.T) {
		ctx := context.Background()
		mem := inofs.NewMemFS()
		cacheDir := t.TempDir()

		rootNodeID, ok := mem.ResolveNodeID(inofs.RootIno)
		if !ok {
			t.Fatalf("resolve root node_id")
		}
		st, err := openStageStore(filepath.Join(cacheDir, "staging"), nil)
		if err != nil {
			t.Fatalf("openStageStore: %v", err)
		}

		oldMtime := time.Date(2020, 1, 2, 3, 4, 5, 678_000_000, time.UTC)
		payload := []byte("legacy-v3-clean-replay-payload")
		if _, err := st.PersistStream(stageRecordMeta{
			Kind:         stageKindCreate,
			ParentNodeID: rootNodeID,
			Name:         "legacy-clean.bin",
			Flags:        stageFlagLegacyCreateMtime,
			Mode:         0o644,
			LogicalSize:  int64(len(payload)),
			Mtime:        oldMtime,
			OpID:         newStageOpID(),
		}, []spanRef{{start: 0, length: int64(len(payload)), data: payload}}); err != nil {
			t.Fatalf("persist legacy v3 WAL: %v", err)
		}

		wb, err := New(mem, Config{
			Policy:              PolicyWriteBack,
			Exclusive:           true,
			CacheDir:            cacheDir,
			WriteCacheFreeRatio: -1,
		})
		if err != nil {
			t.Fatalf("new wb: %v", err)
		}
		if err := wb.Start(ctx); err != nil {
			t.Fatalf("legacy v3 WAL clean Start failed: %v", err)
		}
		t.Cleanup(func() { _ = wb.Stop(ctx) })

		if wb.StagedCount() != 0 {
			t.Fatalf("staged count = %d, want 0", wb.StagedCount())
		}
		if rs := wb.RecoverStats(); rs.RecoveredCreates != 1 || rs.CorruptFiles != 0 || rs.FailedFiles != 0 {
			t.Fatalf("unexpected recovery stats: %+v", rs)
		}
		gotAttr, err := mem.Lookup(ctx, inofs.RootIno, "legacy-clean.bin")
		if err != nil {
			t.Fatalf("lookup legacy-clean.bin: %v", err)
		}
		raw, err := mem.BatchRead(ctx, []uint64{gotAttr.Ino})
		if err != nil {
			t.Fatalf("read legacy-clean.bin: %v", err)
		}
		if !bytes.Equal(raw[gotAttr.Ino], payload) {
			t.Fatalf("recovered payload = %q, want %q", raw[gotAttr.Ino], payload)
		}
		if gotAttr.Mtime.UnixMilli() == oldMtime.UnixMilli() {
			t.Fatalf("legacy create-mtime bit must not be applied as explicit SetAttr(Mtime): got %v", gotAttr.Mtime)
		}
	})
}

func TestRecoverCreateAlwaysRejectsExistingTargets(t *testing.T) {
	type conflictCase struct {
		name      string
		fileName  string
		openFlags uint32
		seed      func(t *testing.T, mem *inofs.MemFS, name string, createMtime time.Time) string
		verify    func(t *testing.T, mem *inofs.MemFS, name string, wantNodeID string)
	}

	cases := []conflictCase{
		{
			name:      "indistinguishable_empty_rev1_same_mtime",
			fileName:  "empty-rev1-same-mtime.bin",
			openFlags: uint32(os.O_RDWR | os.O_CREATE),
			seed: func(t *testing.T, mem *inofs.MemFS, name string, createMtime time.Time) string {
				t.Helper()
				mt := createMtime
				res, err := mem.BatchCreate(context.Background(), []inofs.BatchCreateItem{{
					ParentIno:     inofs.RootIno,
					Name:          name,
					Kind:          inofs.KindRegular,
					Mode:          0o644,
					Exclusive:     true,
					Mtime:         &mt,
					MtimeExplicit: true,
				}})
				if err != nil || len(res) != 1 || res[0].Err != nil {
					t.Fatalf("seed empty-rev1-same-mtime: res=%+v err=%v", res, err)
				}
				nid, ok := mem.ResolveNodeID(res[0].Attr.Ino)
				if !ok {
					t.Fatalf("resolve node_id for %s", name)
				}
				return nid
			},
			verify: func(t *testing.T, mem *inofs.MemFS, name string, wantNodeID string) {
				t.Helper()
				a, err := mem.Lookup(context.Background(), inofs.RootIno, name)
				if err != nil {
					t.Fatalf("lookup %s: %v", name, err)
				}
				gotNodeID, _ := mem.ResolveNodeID(a.Ino)
				if gotNodeID != wantNodeID {
					t.Fatalf("%s node_id = %q, want %q", name, gotNodeID, wantNodeID)
				}
				if a.Size != 0 || a.Revision != 1 {
					t.Fatalf("%s was mutated: attr=%+v", name, a)
				}
			},
		},
		{
			name:      "non_empty_existing_file_same_mtime",
			fileName:  "non-empty.bin",
			openFlags: uint32(os.O_RDWR | os.O_CREATE),
			seed: func(t *testing.T, mem *inofs.MemFS, name string, createMtime time.Time) string {
				t.Helper()
				mt := createMtime
				res, err := mem.BatchCreate(context.Background(), []inofs.BatchCreateItem{{
					ParentIno:     inofs.RootIno,
					Name:          name,
					Kind:          inofs.KindRegular,
					Mode:          0o644,
					Exclusive:     true,
					Data:          []byte("other writer data"),
					Mtime:         &mt,
					MtimeExplicit: true,
				}})
				if err != nil || len(res) != 1 || res[0].Err != nil {
					t.Fatalf("seed non-empty: res=%+v err=%v", res, err)
				}
				nid, _ := mem.ResolveNodeID(res[0].Attr.Ino)
				return nid
			},
			verify: func(t *testing.T, mem *inofs.MemFS, name string, wantNodeID string) {
				t.Helper()
				a, err := mem.Lookup(context.Background(), inofs.RootIno, name)
				if err != nil {
					t.Fatalf("lookup %s: %v", name, err)
				}
				gotNodeID, _ := mem.ResolveNodeID(a.Ino)
				if gotNodeID != wantNodeID {
					t.Fatalf("%s node_id = %q, want %q", name, gotNodeID, wantNodeID)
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
			seed: func(t *testing.T, mem *inofs.MemFS, name string, createMtime time.Time) string {
				t.Helper()
				ctx := context.Background()
				mt := createMtime
				res, err := mem.BatchCreate(ctx, []inofs.BatchCreateItem{{
					ParentIno:     inofs.RootIno,
					Name:          name,
					Kind:          inofs.KindRegular,
					Mode:          0o644,
					Exclusive:     true,
					Mtime:         &mt,
					MtimeExplicit: true,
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
				if updated.Size != 0 || updated.Revision < 2 || updated.Mtime.UnixMilli() != createMtime.UnixMilli() {
					t.Fatalf("unexpected rev2 seed attr: %+v", updated)
				}
				nid, _ := mem.ResolveNodeID(res[0].Attr.Ino)
				return nid
			},
			verify: func(t *testing.T, mem *inofs.MemFS, name string, wantNodeID string) {
				t.Helper()
				a, err := mem.Lookup(context.Background(), inofs.RootIno, name)
				if err != nil {
					t.Fatalf("lookup %s: %v", name, err)
				}
				gotNodeID, _ := mem.ResolveNodeID(a.Ino)
				if gotNodeID != wantNodeID {
					t.Fatalf("%s node_id = %q, want %q", name, gotNodeID, wantNodeID)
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
			seed: func(t *testing.T, mem *inofs.MemFS, name string, createMtime time.Time) string {
				t.Helper()
				mt := createMtime.Add(time.Millisecond)
				res, err := mem.BatchCreate(context.Background(), []inofs.BatchCreateItem{{
					ParentIno:     inofs.RootIno,
					Name:          name,
					Kind:          inofs.KindRegular,
					Mode:          0o644,
					Exclusive:     true,
					Mtime:         &mt,
					MtimeExplicit: true,
				}})
				if err != nil || len(res) != 1 || res[0].Err != nil {
					t.Fatalf("seed diff-mtime: res=%+v err=%v", res, err)
				}
				nid, _ := mem.ResolveNodeID(res[0].Attr.Ino)
				return nid
			},
			verify: func(t *testing.T, mem *inofs.MemFS, name string, wantNodeID string) {
				t.Helper()
				a, err := mem.Lookup(context.Background(), inofs.RootIno, name)
				if err != nil {
					t.Fatalf("lookup %s: %v", name, err)
				}
				gotNodeID, _ := mem.ResolveNodeID(a.Ino)
				if gotNodeID != wantNodeID {
					t.Fatalf("%s node_id = %q, want %q", name, gotNodeID, wantNodeID)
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
			seed: func(t *testing.T, mem *inofs.MemFS, name string, createMtime time.Time) string {
				t.Helper()
				mt := createMtime
				res, err := mem.BatchCreate(context.Background(), []inofs.BatchCreateItem{{
					ParentIno:     inofs.RootIno,
					Name:          name,
					Kind:          inofs.KindRegular,
					Mode:          0o644,
					Exclusive:     true,
					Mtime:         &mt,
					MtimeExplicit: true,
				}})
				if err != nil || len(res) != 1 || res[0].Err != nil {
					t.Fatalf("seed excl-matching: res=%+v err=%v", res, err)
				}
				nid, _ := mem.ResolveNodeID(res[0].Attr.Ino)
				return nid
			},
			verify: func(t *testing.T, mem *inofs.MemFS, name string, wantNodeID string) {
				t.Helper()
				a, err := mem.Lookup(context.Background(), inofs.RootIno, name)
				if err != nil {
					t.Fatalf("lookup %s: %v", name, err)
				}
				gotNodeID, _ := mem.ResolveNodeID(a.Ino)
				if gotNodeID != wantNodeID {
					t.Fatalf("%s node_id = %q, want %q", name, gotNodeID, wantNodeID)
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
			seed: func(t *testing.T, mem *inofs.MemFS, name string, createMtime time.Time) string {
				t.Helper()
				ctx := context.Background()
				dirAttr, err := mem.Mkdir(ctx, inofs.RootIno, name, 0o755)
				if err != nil {
					t.Fatalf("seed mkdir: %v", err)
				}
				mt := createMtime
				if _, err := mem.SetAttr(ctx, dirAttr.Ino, inofs.SetAttrRequest{Mtime: &mt}); err != nil {
					t.Fatalf("set dir mtime: %v", err)
				}
				nid, _ := mem.ResolveNodeID(dirAttr.Ino)
				return nid
			},
			verify: func(t *testing.T, mem *inofs.MemFS, name string, wantNodeID string) {
				t.Helper()
				a, err := mem.Lookup(context.Background(), inofs.RootIno, name)
				if err != nil || a.Kind != inofs.KindDir {
					t.Fatalf("%s expected dir untouched: attr=%+v err=%v", name, a, err)
				}
				gotNodeID, _ := mem.ResolveNodeID(a.Ino)
				if gotNodeID != wantNodeID {
					t.Fatalf("%s node_id = %q, want %q", name, gotNodeID, wantNodeID)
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

			attr, f, err := wb1.Create(ctx, inofs.RootIno, tc.fileName, 0o644, tc.openFlags)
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

			wb1.mu.Lock()
			tn := wb1.tempNodes[attr.Ino]
			if tn == nil {
				wb1.mu.Unlock()
				t.Fatalf("expected tempNode for %s", tc.fileName)
			}
			createMtime := tn.mtime.Truncate(time.Millisecond)
			wb1.mu.Unlock()

			wb1.bgCancel()
			wb1.bgWG.Wait()

			wantNodeID := tc.seed(t, mem, tc.fileName, createMtime)

			gated := newGatedBatchCreateFS(mem)
			gated.onLookup = func(context.Context, uint64, string) (inofs.Attr, error) {
				t.Fatalf("unexpected Lookup probe during stageKindCreate ErrExist conflict")
				return inofs.Attr{}, nil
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
			tc.verify(t, mem, tc.fileName, wantNodeID)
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

func TestPrepareCreateItemLockedMtimeExplicit(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()

	wb, err := New(mem, Config{
		Policy:              PolicyWriteBack,
		Exclusive:           true,
		FlushInterval:       time.Hour,
		FlushDebounce:       time.Hour,
		StreamingChunkBytes: -1,
		WriteCacheFreeRatio: -1,
	})
	if err != nil {
		t.Fatalf("new wb: %v", err)
	}
	if err := wb.Start(ctx); err != nil {
		t.Fatalf("start wb: %v", err)
	}
	t.Cleanup(func() { _ = wb.Stop(ctx) })

	// 1. Auto-stamped tn.mtime keeps MtimeExplicit == false.
	aAuto, fAuto, err := wb.Create(ctx, inofs.RootIno, "auto-mtime.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create auto: %v", err)
	}
	_ = fAuto.Release(ctx)

	wb.mu.Lock()
	prepAuto := wb.prepareCreateItemLocked(wb.tempNodes[aAuto.Ino], true)
	wb.mu.Unlock()
	if prepAuto.item.Mtime == nil {
		t.Fatalf("expected auto-stamped Mtime on BatchCreateItem")
	}
	if prepAuto.item.MtimeExplicit {
		t.Fatalf("auto-stamped tn.mtime must keep MtimeExplicit = false")
	}

	// 2. Non-mtime SetAttr (e.g. Mode) keeps MtimeExplicit == false.
	aMode, fMode, err := wb.Create(ctx, inofs.RootIno, "mode-only.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create mode-only: %v", err)
	}
	_ = fMode.Release(ctx)
	newMode := uint32(0o600)
	if _, err := wb.SetAttr(ctx, aMode.Ino, inofs.SetAttrRequest{Mode: &newMode}); err != nil {
		t.Fatalf("setattr mode: %v", err)
	}

	wb.mu.Lock()
	prepMode := wb.prepareCreateItemLocked(wb.tempNodes[aMode.Ino], true)
	wb.mu.Unlock()
	if prepMode.item.Mtime == nil {
		t.Fatalf("expected auto-stamped Mtime with mode-only SetAttr")
	}
	if prepMode.item.MtimeExplicit {
		t.Fatalf("mode-only SetAttr must keep MtimeExplicit = false")
	}

	// 3. Explicit SetAttr(Mtime) sets MtimeExplicit == true.
	aExp, fExp, err := wb.Create(ctx, inofs.RootIno, "explicit-mtime.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create explicit: %v", err)
	}
	_ = fExp.Release(ctx)
	explicitMT := time.Date(2024, 5, 6, 7, 8, 9, 0, time.UTC)
	if _, err := wb.SetAttr(ctx, aExp.Ino, inofs.SetAttrRequest{Mtime: &explicitMT}); err != nil {
		t.Fatalf("setattr mtime: %v", err)
	}

	wb.mu.Lock()
	prepExp := wb.prepareCreateItemLocked(wb.tempNodes[aExp.Ino], true)
	wb.mu.Unlock()
	if prepExp.item.Mtime == nil || !prepExp.item.Mtime.Equal(explicitMT) {
		t.Fatalf("explicit Mtime = %v, want %v", prepExp.item.Mtime, explicitMT)
	}
	if !prepExp.item.MtimeExplicit {
		t.Fatalf("explicit SetAttr(Mtime) must set MtimeExplicit = true")
	}
}

type strictExtentCommit struct {
	attr        inofs.Attr
	fingerprint [32]byte
}

// strictExtentCASFS models the extent v2 server's strict CAS revision checks
// and idempotency-key payload fingerprinting (returning ErrIdempotencyConflict
// if an IdempotencyKey is reused with a mismatched segment payload or NewSize,
// and ErrConflictRevision if strict ExpectedRevision mismatches remote rev).
type strictExtentCASFS struct {
	inofs.BaseFS
	mem *inofs.MemFS

	mu            sync.Mutex
	storageTypes  map[uint64]string
	committed     map[string]strictExtentCommit
	idemConflicts atomic.Int64
	revConflicts  atomic.Int64
	onWriteSegs   func(ctx context.Context, ino uint64, segments []inofs.WriteSegment, expectedSize *int64) (handled bool, attr inofs.Attr, err error)
}

var (
	_ inofs.NodeIDResolver = (*strictExtentCASFS)(nil)
	_ inofs.BatchWriter    = (*strictExtentCASFS)(nil)
	_ inofs.BatchCreator   = (*strictExtentCASFS)(nil)
)

func newStrictExtentCASFS() *strictExtentCASFS {
	mem := inofs.NewMemFS()
	return &strictExtentCASFS{
		BaseFS:       inofs.BaseFS{Inner: mem},
		mem:          mem,
		storageTypes: make(map[uint64]string),
		committed:    make(map[string]strictExtentCommit),
	}
}

func (s *strictExtentCASFS) setStorageType(ino uint64, st string) {
	s.mu.Lock()
	s.storageTypes[ino] = st
	s.mu.Unlock()
}

func (s *strictExtentCASFS) ResolveNodeID(ino uint64) (string, bool) {
	return s.mem.ResolveNodeID(ino)
}

func (s *strictExtentCASFS) InternNodeID(ctx context.Context, nodeID string) (uint64, error) {
	return s.mem.InternNodeID(ctx, nodeID)
}

func (s *strictExtentCASFS) GetAttr(ctx context.Context, ino uint64) (inofs.Attr, error) {
	attr, err := s.mem.GetAttr(ctx, ino)
	if err != nil {
		return inofs.Attr{}, err
	}
	s.mu.Lock()
	if st, ok := s.storageTypes[ino]; ok {
		attr.StorageType = st
	}
	s.mu.Unlock()
	return attr, nil
}

func (s *strictExtentCASFS) BatchCreate(ctx context.Context, items []inofs.BatchCreateItem) ([]inofs.BatchCreateResult, error) {
	return s.mem.BatchCreate(ctx, items)
}

func fingerprintWriteSegments(ino uint64, newSize int64, segments []inofs.WriteSegment) [32]byte {
	h := sha256.New()
	var buf [16]byte
	binary.LittleEndian.PutUint64(buf[0:8], ino)
	binary.LittleEndian.PutUint64(buf[8:16], uint64(newSize))
	_, _ = h.Write(buf[:])
	var (
		hasRun bool
		runEnd int64
	)
	for _, seg := range segments {
		if len(seg.Data) == 0 {
			continue
		}
		if !hasRun || seg.Offset != runEnd {
			var offBuf [8]byte
			binary.LittleEndian.PutUint64(offBuf[:], uint64(seg.Offset))
			_, _ = h.Write([]byte{'|'})
			_, _ = h.Write(offBuf[:])
			hasRun = true
		}
		_, _ = h.Write(seg.Data)
		runEnd = seg.Offset + int64(len(seg.Data))
	}
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

func (s *strictExtentCASFS) commitNow(ctx context.Context, ino uint64, segments []inofs.WriteSegment, expectedSize *int64) (inofs.Attr, error) {
	opts, hasOpts := inofs.WriteCASFrom(ctx)
	var newSize int64
	if expectedSize != nil {
		newSize = *expectedSize
	} else {
		cur, err := s.mem.GetAttr(ctx, ino)
		if err != nil {
			return inofs.Attr{}, err
		}
		newSize = cur.Size
		for _, seg := range segments {
			if end := seg.Offset + int64(len(seg.Data)); end > newSize {
				newSize = end
			}
		}
	}
	fp := fingerprintWriteSegments(ino, newSize, segments)

	if hasOpts && opts.IdempotencyKey != "" {
		s.mu.Lock()
		prev, done := s.committed[opts.IdempotencyKey]
		s.mu.Unlock()
		if done {
			if prev.fingerprint != fp {
				s.idemConflicts.Add(1)
				return inofs.Attr{}, inofs.ErrIdempotencyConflict
			}
			return prev.attr, nil
		}
	}

	if hasOpts && opts.Strict && opts.ExpectedRevision > 0 {
		cur, err := s.mem.GetAttr(ctx, ino)
		if err != nil {
			return inofs.Attr{}, err
		}
		if cur.Revision != opts.ExpectedRevision {
			s.revConflicts.Add(1)
			return inofs.Attr{}, inofs.ErrConflictRevision
		}
	}

	attr, err := s.mem.WriteSegments(ctx, ino, segments, expectedSize)
	if err != nil {
		return inofs.Attr{}, err
	}
	s.mu.Lock()
	if st, ok := s.storageTypes[ino]; ok {
		attr.StorageType = st
	}
	if hasOpts && opts.IdempotencyKey != "" {
		s.committed[opts.IdempotencyKey] = strictExtentCommit{
			attr:        attr,
			fingerprint: fp,
		}
	}
	s.mu.Unlock()
	return attr, nil
}

func (s *strictExtentCASFS) WriteSegments(ctx context.Context, ino uint64, segments []inofs.WriteSegment, expectedSize *int64) (inofs.Attr, error) {
	s.mu.Lock()
	cb := s.onWriteSegs
	s.mu.Unlock()
	if cb != nil {
		if handled, attr, err := cb(ctx, ino, segments, expectedSize); handled {
			return attr, err
		}
	}
	return s.commitNow(ctx, ino, segments, expectedSize)
}

func readSingleWALMeta(t *testing.T, st *stageStore) (stageRecordMeta, []inofs.WriteSegment) {
	t.Helper()
	walFiles, _, err := st.scanForRecovery()
	if err != nil || len(walFiles) != 1 {
		t.Fatalf("scanForRecovery: files=%v err=%v", walFiles, err)
	}
	rd, err := st.verifyAndOpen(walFiles[0])
	if err != nil {
		t.Fatalf("verifyAndOpen(%s): %v", walFiles[0], err)
	}
	defer rd.close()
	meta := rd.meta
	var mainSegs []inofs.WriteSegment
	for {
		segs, rented, _, final, rerr := rd.readNextBatch(walMaxSegBytes)
		if rerr != nil {
			t.Fatalf("readNextBatch: %v", rerr)
		}
		for _, s := range segs {
			mainSegs = append(mainSegs, inofs.WriteSegment{
				Offset: s.Offset,
				Data:   append([]byte(nil), s.Data...),
			})
		}
		releasePooledBufs(rented)
		if final {
			break
		}
	}
	return meta, mainSegs
}

func TestStreamingMidFlightFsyncCrashRecovery(t *testing.T) {
	const chunkSize = 64 * 1024

	type subCase struct {
		name              string
		maxSegBytes       int
		streamMaxBatch    int64
		initialLen        int
		extraWriteAfter   bool
		expectPrior       bool
		expectExactOpSame bool
	}

	cases := []subCase{
		{
			name:            "same_dirtyGen_partial_stream_no_idempotency_conflict",
			maxSegBytes:     chunkSize,
			streamMaxBatch:  chunkSize,
			initialLen:      chunkSize + 16*1024, // 64 KiB aligned chunk in flight + 16 KiB tail in intervals
			extraWriteAfter: false,
			expectPrior:     true,
		},
		{
			name:            "bumped_dirtyGen_additional_writes_mid_flight",
			maxSegBytes:     chunkSize,
			streamMaxBatch:  chunkSize,
			initialLen:      chunkSize + 16*1024,
			extraWriteAfter: true,
			expectPrior:     true,
		},
		{
			name:            "streaming_batch_limit_exceeds_flush_batch_limit_partial",
			maxSegBytes:     chunkSize,
			streamMaxBatch:  2 * chunkSize,       // 128 KiB streaming batch vs 64 KiB flush batch
			initialLen:      2*chunkSize + 12*1024,
			extraWriteAfter: false,
			expectPrior:     true,
		},
		{
			name:              "same_dirtyGen_exact_aligned_stream_reuses_opid",
			maxSegBytes:       chunkSize,
			streamMaxBatch:    chunkSize,
			initialLen:        chunkSize, // exact 64 KiB aligned chunk; buf.intervals empty
			extraWriteAfter:   false,
			expectPrior:       false,
			expectExactOpSame: true,
		},
		{
			name:            "streaming_batch_limit_exceeds_flush_batch_limit_exact_aligned",
			maxSegBytes:     chunkSize,
			streamMaxBatch:  2 * chunkSize, // 128 KiB streaming batch vs 64 KiB flush batch; intervals empty
			initialLen:      2 * chunkSize,
			extraWriteAfter: false,
			expectPrior:     true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			mock := newStrictExtentCASFS()
			cacheDir := t.TempDir()

			seedAttr, sf, err := mock.mem.Create(ctx, inofs.RootIno, "stream-midflight.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("seed create: %v", err)
			}
			_ = sf.Release(ctx)
			mock.setStorageType(seedAttr.Ino, "extent")
			if seedAttr.Revision != 1 {
				t.Fatalf("seed revision = %d, want 1", seedAttr.Revision)
			}

			committedCh := make(chan struct{})
			releaseCh := make(chan struct{})
			var streamKey atomic.Value
			var commitOnce sync.Once
			mock.mu.Lock()
			mock.onWriteSegs = func(wctx context.Context, ino uint64, segs []inofs.WriteSegment, expectedSize *int64) (bool, inofs.Attr, error) {
				opts, _ := inofs.WriteCASFrom(wctx)
				if opts.IdempotencyKey == "" {
					t.Errorf("streamFlushBatch missing IdempotencyKey")
				}
				streamKey.Store(opts.IdempotencyKey)
				attr, werr := mock.commitNow(wctx, ino, segs, expectedSize)
				if werr != nil {
					return true, inofs.Attr{}, werr
				}
				if attr.Revision != 2 {
					t.Errorf("expected stream commit rev 2, got %d", attr.Revision)
				}
				commitOnce.Do(func() { close(committedCh) })
				<-releaseCh
				// Return error without updating client baseRevision/WAL to simulate
				// SIGKILL immediately after the server committed rev 1 -> 2.
				return true, inofs.Attr{}, io.ErrUnexpectedEOF
			}
			mock.mu.Unlock()

			wb1, err := New(mock, Config{
				Policy:                 PolicyWriteBack,
				SyncMode:               SyncInteractive,
				FlushInterval:          time.Hour,
				FlushDebounce:          time.Hour,
				MaxSegmentBytes:        tc.maxSegBytes,
				StreamingChunkBytes:    chunkSize,
				StreamingMaxBatchBytes: tc.streamMaxBatch,
				CacheDir:               cacheDir,
				WriteCacheFreeRatio:    -1,
			})
			if err != nil {
				t.Fatalf("new wb1: %v", err)
			}
			if err := wb1.Start(ctx); err != nil {
				t.Fatalf("start wb1: %v", err)
			}

			want := make([]byte, tc.initialLen)
			fillPattern(want, 77)
			if _, err := wb1.WriteAt(ctx, seedAttr.Ino, 0, want); err != nil {
				close(releaseCh)
				t.Fatalf("write initial: %v", err)
			}

			select {
			case <-committedCh:
			case <-time.After(3 * time.Second):
				close(releaseCh)
				t.Fatalf("timed out waiting for streamFlushBatch to commit chunk(s)")
			}

			gotStreamKey, _ := streamKey.Load().(string)
			if gotStreamKey == "" {
				close(releaseCh)
				t.Fatalf("expected non-empty streaming IdempotencyKey")
			}

			if tc.extraWriteAfter {
				// Overwrite part of the already-streamed chunk and append a new tail,
				// bumping buf.dirtyGen beyond buf.inFlightDirtyGen.
				overwrite := bytes.Repeat([]byte("Z"), 4096)
				if _, err := wb1.WriteAt(ctx, seedAttr.Ino, 0, overwrite); err != nil {
					close(releaseCh)
					t.Fatalf("write overwrite: %v", err)
				}
				copy(want[0:4096], overwrite)

				extraTail := make([]byte, 32*1024)
				fillPattern(extraTail, 99)
				if _, err := wb1.WriteAt(ctx, seedAttr.Ino, int64(len(want)), extraTail); err != nil {
					close(releaseCh)
					t.Fatalf("write extraTail: %v", err)
				}
				want = append(want, extraTail...)
			} else {
				// Verify dirtyGen == inFlightDirtyGen right before interactive Fsync.
				wb1.mu.Lock()
				buf := wb1.inodes[seedAttr.Ino]
				sameGen := buf != nil && buf.dirtyGen == buf.inFlightDirtyGen
				wb1.mu.Unlock()
				if !sameGen {
					close(releaseCh)
					t.Fatalf("expected dirtyGen == inFlightDirtyGen before Fsync")
				}
			}

			// Interactive Fsync while streamFlushBatch is mid-flight at BaseRevision=1.
			if err := wb1.Fsync(ctx, seedAttr.Ino, false); err != nil {
				close(releaseCh)
				t.Fatalf("interactive Fsync: %v", err)
			}

			meta, _ := readSingleWALMeta(t, wb1.stage)
			if meta.Kind != stageKindNode || meta.BaseRevision != 1 {
				close(releaseCh)
				t.Fatalf("WAL meta = %+v, want stageKindNode BaseRevision=1", meta)
			}
			if tc.expectPrior {
				if !meta.hasPrior() {
					close(releaseCh)
					t.Fatalf("expected stageFlagHasPrior set on WAL, got flags=0x%x", meta.Flags)
				}
				if !meta.priorIsStreaming() {
					close(releaseCh)
					t.Fatalf("expected stagePriorFlagStreaming set in PriorFlags=0x%x", meta.PriorFlags)
				}
				if meta.priorHasPendingSize() {
					close(releaseCh)
					t.Fatalf("streaming prior must NOT set stageFlagHasPendingSize: PriorFlags=0x%x", meta.PriorFlags)
				}
				if meta.PriorOpID != gotStreamKey {
					close(releaseCh)
					t.Fatalf("WAL PriorOpID = %q, want %q", meta.PriorOpID, gotStreamKey)
				}
				if meta.OpID == "" || meta.OpID == gotStreamKey {
					close(releaseCh)
					t.Fatalf("WAL OpID = %q must be distinct from PriorOpID = %q to avoid IDEMPOTENCY_CONFLICT", meta.OpID, gotStreamKey)
				}
			} else if tc.expectExactOpSame {
				if meta.hasPrior() {
					close(releaseCh)
					t.Fatalf("exact-match streaming WAL unexpectedly set stageFlagHasPrior: %+v", meta)
				}
				if meta.OpID != gotStreamKey {
					close(releaseCh)
					t.Fatalf("exact-match streaming WAL OpID = %q, want %q", meta.OpID, gotStreamKey)
				}
			}

			// Simulate SIGKILL (cancel workers without Drain, then unblock mock).
			wb1.bgCancel()
			close(releaseCh)
			wb1.bgWG.Wait()

			mock.mu.Lock()
			mock.onWriteSegs = nil
			mock.mu.Unlock()

			// Remount and recover on the same CacheDir + remote state (currently rev 2).
			wb2, err := New(mock, Config{
				Policy:                 PolicyWriteBack,
				SyncMode:               SyncInteractive,
				MaxSegmentBytes:        tc.maxSegBytes,
				StreamingChunkBytes:    chunkSize,
				StreamingMaxBatchBytes: tc.streamMaxBatch,
				CacheDir:               cacheDir,
				WriteCacheFreeRatio:    -1,
			})
			if err != nil {
				t.Fatalf("new wb2: %v", err)
			}
			if err := wb2.Start(ctx); err != nil {
				t.Fatalf("remount recovery failed: %v (revConflicts=%d idemConflicts=%d)",
					err, mock.revConflicts.Load(), mock.idemConflicts.Load())
			}
			t.Cleanup(func() { _ = wb2.Stop(ctx) })

			if wb2.StagedCount() != 0 {
				t.Fatalf("expected WAL = 0 after recovery, got %d", wb2.StagedCount())
			}
			if rs := wb2.RecoverStats(); rs.RecoveredNodes != 1 || rs.FailedFiles != 0 {
				t.Fatalf("unexpected recovery stats: %+v", rs)
			}
			if mock.idemConflicts.Load() != 0 || mock.revConflicts.Load() != 0 {
				t.Fatalf("unexpected conflicts during recovery: idem=%d rev=%d",
					mock.idemConflicts.Load(), mock.revConflicts.Load())
			}
			raw, err := mock.mem.BatchRead(ctx, []uint64{seedAttr.Ino})
			if err != nil {
				t.Fatalf("read recovered bytes: %v", err)
			}
			if !bytes.Equal(raw[seedAttr.Ino], want) {
				t.Fatalf("recovered bytes mismatch: got len=%d want len=%d", len(raw[seedAttr.Ino]), len(want))
			}
		})
	}
}

func TestStreamingPreStagedFsyncMultiBatchCheckpointingCrashRecovery(t *testing.T) {
	const chunkSize = 64 * 1024
	const totalLen = 2*chunkSize + 16*1024 // chunk 0 [0..64K), chunk 1 [64..128K), tail [128..144K)

	type crashPoint int
	const (
		crashAfterBatch1PreCheckpoint crashPoint = iota
		crashBeforeBatch2CommitAfterCheckpoint
		crashAfterBatch2PreCheckpoint
	)

	cases := []struct {
		name  string
		point crashPoint
	}{
		{name: "crash_after_batch1_before_post_checkpoint", point: crashAfterBatch1PreCheckpoint},
		{name: "crash_after_batch1_checkpoint_before_batch2_commit", point: crashBeforeBatch2CommitAfterCheckpoint},
		{name: "crash_after_batch2_before_post_checkpoint", point: crashAfterBatch2PreCheckpoint},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			mock := newStrictExtentCASFS()
			cacheDir := t.TempDir()

			seedAttr, sf, err := mock.mem.Create(ctx, inofs.RootIno, "pre-staged-stream.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("seed create: %v", err)
			}
			_ = sf.Release(ctx)
			mock.setStorageType(seedAttr.Ino, "extent")

			wb1, err := New(mock, Config{
				Policy:                 PolicyWriteBack,
				SyncMode:               SyncInteractive,
				FlushInterval:          time.Hour,
				FlushDebounce:          time.Hour,
				MaxSegmentBytes:        chunkSize,
				StreamingChunkBytes:    chunkSize,
				StreamingMaxBatchBytes: chunkSize,
				CacheDir:               cacheDir,
				WriteCacheFreeRatio:    -1,
			})
			if err != nil {
				t.Fatalf("new wb1: %v", err)
			}
			if err := wb1.Start(ctx); err != nil {
				t.Fatalf("start wb1: %v", err)
			}

			want := make([]byte, totalLen)
			fillPattern(want, 123)

			// Seed buf with 1 byte, hold buf.flushMu so streaming/bg workers cannot
			// start before Fsync writes the pre-stream WAL at BaseRevision = 1.
			if _, err := wb1.WriteAt(ctx, seedAttr.Ino, 0, want[:1]); err != nil {
				t.Fatalf("seed write: %v", err)
			}
			wb1.mu.Lock()
			buf := wb1.inodes[seedAttr.Ino]
			wb1.mu.Unlock()
			if buf == nil || !buf.flushMu.tryLock() {
				t.Fatalf("failed to lock buf.flushMu before pre-stream Fsync")
			}

			if _, err := wb1.WriteAt(ctx, seedAttr.Ino, 0, want); err != nil {
				buf.flushMu.unlock()
				t.Fatalf("write full payload: %v", err)
			}
			if err := wb1.Fsync(ctx, seedAttr.Ino, false); err != nil {
				buf.flushMu.unlock()
				t.Fatalf("pre-stream Fsync: %v", err)
			}

			// Verify pre-stream WAL is at BaseRevision = 1 with no Prior.
			preMeta, _ := readSingleWALMeta(t, wb1.stage)
			if preMeta.BaseRevision != 1 || preMeta.hasPrior() {
				buf.flushMu.unlock()
				t.Fatalf("pre-stream WAL = %+v, want BaseRevision=1 without prior", preMeta)
			}

			hitCrashPoint := make(chan struct{})
			releaseCrash := make(chan struct{})
			var crashOnce sync.Once
			var batchCall atomic.Int32

			mock.mu.Lock()
			mock.onWriteSegs = func(wctx context.Context, ino uint64, segs []inofs.WriteSegment, expectedSize *int64) (bool, inofs.Attr, error) {
				callNum := batchCall.Add(1)
				opts, _ := inofs.WriteCASFrom(wctx)
				if opts.IdempotencyKey == "" {
					t.Errorf("batch %d missing IdempotencyKey", callNum)
				}

				switch callNum {
				case 1:
					// Before batch 1 HTTP upload started, pre-refresh MUST have updated
					// the WAL on disk with BaseRevision=1 and PriorOpID == batch 1 key.
					m1, _ := readSingleWALMeta(t, wb1.stage)
					if m1.BaseRevision != 1 || !m1.hasPrior() || !m1.priorIsStreaming() || m1.PriorOpID != opts.IdempotencyKey || m1.OpID == opts.IdempotencyKey {
						t.Errorf("batch 1 pre-refreshed WAL invalid: meta=%+v batch1Key=%q", m1, opts.IdempotencyKey)
					}
					attr, werr := mock.commitNow(wctx, ino, segs, expectedSize)
					if werr != nil {
						return true, inofs.Attr{}, werr
					}
					if attr.Revision != 2 {
						t.Errorf("batch 1 rev = %d, want 2", attr.Revision)
					}
					if tc.point == crashAfterBatch1PreCheckpoint {
						crashOnce.Do(func() { close(hitCrashPoint) })
						<-releaseCrash
						return true, inofs.Attr{}, io.ErrUnexpectedEOF
					}
					return true, attr, nil

				case 2:
					// Before batch 2 started, post-commit checkpoint of batch 1 MUST
					// have advanced WAL BaseRevision to 2 and dropped chunk 0 [0..64K),
					// and batch 2's pre-refresh MUST have recorded PriorOpID == batch 2 key.
					m2, mainSegs := readSingleWALMeta(t, wb1.stage)
					if m2.BaseRevision != 2 || !m2.hasPrior() || !m2.priorIsStreaming() || m2.PriorOpID != opts.IdempotencyKey || m2.OpID == opts.IdempotencyKey {
						t.Errorf("batch 2 WAL invalid: meta=%+v batch2Key=%q", m2, opts.IdempotencyKey)
					}
					if len(mainSegs) == 0 || mainSegs[0].Offset != chunkSize {
						t.Errorf("expected batch 1 chunk [0..%d) dropped from checkpointed WAL, got first main seg off=%d len=%d",
							chunkSize, mainSegs[0].Offset, len(mainSegs))
					}

					if tc.point == crashBeforeBatch2CommitAfterCheckpoint {
						crashOnce.Do(func() { close(hitCrashPoint) })
						<-releaseCrash
						return true, inofs.Attr{}, io.ErrUnexpectedEOF
					}
					attr, werr := mock.commitNow(wctx, ino, segs, expectedSize)
					if werr != nil {
						return true, inofs.Attr{}, werr
					}
					if attr.Revision != 3 {
						t.Errorf("batch 2 rev = %d, want 3", attr.Revision)
					}
					crashOnce.Do(func() { close(hitCrashPoint) })
					<-releaseCrash
					return true, inofs.Attr{}, io.ErrUnexpectedEOF

				default:
					return true, inofs.Attr{}, io.ErrUnexpectedEOF
				}
			}
			mock.mu.Unlock()

			// Clear bypassDebounce so streamLoop (not bgLoop) drives the multi-batch stream.
			wb1.mu.Lock()
			buf.bypassDebounce = false
			wb1.mu.Unlock()
			buf.flushMu.unlock()
			wb1.wakeStreaming()

			select {
			case <-hitCrashPoint:
			case <-time.After(3 * time.Second):
				close(releaseCrash)
				t.Fatalf("timed out waiting for streaming crash point %s", tc.name)
			}

			// Simulate SIGKILL at the chosen crash point.
			wb1.bgCancel()
			close(releaseCrash)
			wb1.bgWG.Wait()

			mock.mu.Lock()
			mock.onWriteSegs = nil
			mock.mu.Unlock()

			// Remount and recover.
			wb2, err := New(mock, Config{
				Policy:                 PolicyWriteBack,
				SyncMode:               SyncInteractive,
				MaxSegmentBytes:        chunkSize,
				StreamingChunkBytes:    chunkSize,
				StreamingMaxBatchBytes: chunkSize,
				CacheDir:               cacheDir,
				WriteCacheFreeRatio:    -1,
			})
			if err != nil {
				t.Fatalf("new wb2: %v", err)
			}
			if err := wb2.Start(ctx); err != nil {
				t.Fatalf("remount recovery failed at %s: %v (revConflicts=%d idemConflicts=%d)",
					tc.name, err, mock.revConflicts.Load(), mock.idemConflicts.Load())
			}
			t.Cleanup(func() { _ = wb2.Stop(ctx) })

			if wb2.StagedCount() != 0 {
				t.Fatalf("expected WAL = 0 after recovery, got %d", wb2.StagedCount())
			}
			if rs := wb2.RecoverStats(); rs.RecoveredNodes != 1 || rs.FailedFiles != 0 {
				t.Fatalf("unexpected recovery stats: %+v", rs)
			}
			if mock.idemConflicts.Load() != 0 || mock.revConflicts.Load() != 0 {
				t.Fatalf("unexpected conflicts: idem=%d rev=%d", mock.idemConflicts.Load(), mock.revConflicts.Load())
			}
			raw, err := mock.mem.BatchRead(ctx, []uint64{seedAttr.Ino})
			if err != nil {
				t.Fatalf("read recovered bytes: %v", err)
			}
			if !bytes.Equal(raw[seedAttr.Ino], want) {
				t.Fatalf("recovered bytes mismatch: got len=%d want len=%d", len(raw[seedAttr.Ino]), len(want))
			}
		})
	}
}

func TestStreamingTruncateRefreshesStagedWALBeforeChunkUpload(t *testing.T) {
	const chunkSize = 64 * 1024
	ctx := context.Background()
	mock := newStrictExtentCASFS()
	cacheDir := t.TempDir()

	// Seed a 100 KiB remote extent file (rev 2).
	seedAttr, sf, err := mock.mem.Create(ctx, inofs.RootIno, "trunc-stream.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("seed create: %v", err)
	}
	if _, err := sf.WriteAt(ctx, 0, bytes.Repeat([]byte("O"), 100*1024)); err != nil {
		t.Fatalf("seed write: %v", err)
	}
	_ = sf.Release(ctx)
	mock.setStorageType(seedAttr.Ino, "extent")

	wb1, err := New(mock, Config{
		Policy:                 PolicyWriteBack,
		SyncMode:               SyncInteractive,
		FlushInterval:          time.Hour,
		FlushDebounce:          time.Hour,
		MaxSegmentBytes:        chunkSize,
		StreamingChunkBytes:    chunkSize,
		StreamingMaxBatchBytes: chunkSize,
		CacheDir:               cacheDir,
		WriteCacheFreeRatio:    -1,
	})
	if err != nil {
		t.Fatalf("new wb1: %v", err)
	}
	if err := wb1.Start(ctx); err != nil {
		t.Fatalf("start wb1: %v", err)
	}

	// Truncate to 0, hold flushMu, write 80 KiB (1 aligned chunk + 16 KiB tail), Fsync.
	zero := int64(0)
	if _, err := wb1.SetAttr(ctx, seedAttr.Ino, inofs.SetAttrRequest{Size: &zero}); err != nil {
		t.Fatalf("truncate: %v", err)
	}
	wb1.mu.Lock()
	buf := wb1.inodes[seedAttr.Ino]
	wb1.mu.Unlock()
	if buf == nil || !buf.flushMu.tryLock() {
		t.Fatalf("failed to lock buf.flushMu")
	}

	want := make([]byte, chunkSize+16*1024)
	fillPattern(want, 211)
	if _, err := wb1.WriteAt(ctx, seedAttr.Ino, 0, want); err != nil {
		buf.flushMu.unlock()
		t.Fatalf("write: %v", err)
	}
	if err := wb1.Fsync(ctx, seedAttr.Ino, false); err != nil {
		buf.flushMu.unlock()
		t.Fatalf("fsync: %v", err)
	}

	preMeta, _ := readSingleWALMeta(t, wb1.stage)
	if preMeta.BaseRevision != 2 || !preMeta.hasTruncate() {
		buf.flushMu.unlock()
		t.Fatalf("pre-stream WAL = %+v, want BaseRevision=2 with hasTruncate", preMeta)
	}

	hitChunk := make(chan struct{})
	releaseChunk := make(chan struct{})
	var hitOnce sync.Once
	mock.mu.Lock()
	mock.onWriteSegs = func(wctx context.Context, ino uint64, segs []inofs.WriteSegment, expectedSize *int64) (bool, inofs.Attr, error) {
		opts, _ := inofs.WriteCASFrom(wctx)
		// Truncate (rev 2 -> 3) MUST have refreshed WAL to BaseRevision=3,
		// cleared hasTruncate, and pre-refresh MUST have attached PriorOpID.
		m, _ := readSingleWALMeta(t, wb1.stage)
		if m.BaseRevision != 3 || m.hasTruncate() || !m.hasPrior() || !m.priorIsStreaming() || m.PriorOpID != opts.IdempotencyKey {
			t.Errorf("post-truncate WAL invalid before chunk upload: meta=%+v key=%q", m, opts.IdempotencyKey)
		}
		attr, werr := mock.commitNow(wctx, ino, segs, expectedSize)
		if werr != nil {
			return true, inofs.Attr{}, werr
		}
		if attr.Revision != 4 {
			t.Errorf("chunk commit rev = %d, want 4", attr.Revision)
		}
		hitOnce.Do(func() { close(hitChunk) })
		<-releaseChunk
		return true, inofs.Attr{}, io.ErrUnexpectedEOF
	}
	mock.mu.Unlock()

	wb1.mu.Lock()
	buf.bypassDebounce = false
	wb1.mu.Unlock()
	buf.flushMu.unlock()
	wb1.wakeStreaming()

	select {
	case <-hitChunk:
	case <-time.After(3 * time.Second):
		close(releaseChunk)
		t.Fatalf("timed out waiting for streaming chunk after truncate")
	}

	wb1.bgCancel()
	close(releaseChunk)
	wb1.bgWG.Wait()

	mock.mu.Lock()
	mock.onWriteSegs = nil
	mock.mu.Unlock()

	wb2, err := New(mock, Config{
		Policy:                 PolicyWriteBack,
		SyncMode:               SyncInteractive,
		MaxSegmentBytes:        chunkSize,
		StreamingChunkBytes:    chunkSize,
		StreamingMaxBatchBytes: chunkSize,
		CacheDir:               cacheDir,
		WriteCacheFreeRatio:    -1,
	})
	if err != nil {
		t.Fatalf("new wb2: %v", err)
	}
	if err := wb2.Start(ctx); err != nil {
		t.Fatalf("remount recovery failed: %v", err)
	}
	t.Cleanup(func() { _ = wb2.Stop(ctx) })

	if wb2.StagedCount() != 0 {
		t.Fatalf("expected WAL = 0 after recovery, got %d", wb2.StagedCount())
	}
	if mock.idemConflicts.Load() != 0 || mock.revConflicts.Load() != 0 {
		t.Fatalf("unexpected conflicts: idem=%d rev=%d", mock.idemConflicts.Load(), mock.revConflicts.Load())
	}
	raw, err := mock.mem.BatchRead(ctx, []uint64{seedAttr.Ino})
	if err != nil {
		t.Fatalf("read recovered bytes: %v", err)
	}
	if !bytes.Equal(raw[seedAttr.Ino], want) {
		t.Fatalf("recovered bytes mismatch: got len=%d want len=%d", len(raw[seedAttr.Ino]), len(want))
	}
}
