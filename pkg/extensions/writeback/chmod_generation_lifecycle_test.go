package writeback

import (
	"context"
	"syscall"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
	"github.com/mem9-ai/drive9/pkg/fusecomp/writebuffer"
)

func TestReopenedCachePreservesSupersededLedger(t *testing.T) {
	ledger, err := staging.NewStaging(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ledger.Close)
	w, old := chmodTestHandle(t, ledger)
	w.untrack(old)
	cl, _ := chmodCommitClient(t)
	// This test has no remote revision advancement: only a local restage.
	w.opts.Client = nil
	gen, err := ledger.Pending.PutWithBaseRevAndMode("/mode", 1, staging.PendingOverwrite, 1, 0o640, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := ledger.Pending.MarkConflict("/mode"); err != nil {
		t.Fatal(err)
	}
	cache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	w.wbCache = cache
	if err := cache.PutWithBaseRevAndMode("/mode", []byte("x"), 1, staging.PendingOverwrite, 1, 0o600, true); err != nil {
		t.Fatal(err)
	}
	meta, _ := cache.GetMeta("/mode")
	if !cache.MarkSupersedesPendingGen("/mode", gen, meta.Generation) {
		t.Fatal("fixture lineage")
	}
	res, ok := w.openPendingWritable(&fs.Op{Kind: fs.OpCreate, Path: "/mode", Flags: uint32(syscall.O_RDWR | syscall.O_APPEND)})
	if !ok {
		t.Fatal("cache reopen not claimed")
	}
	h := res.Handle.(*bufferingHandle)
	h.buf = writebuffer.NewWriteBuffer("/mode", 1<<20, 0)
	if _, err := h.buf.Write(0, []byte("xy")); err != nil {
		t.Fatal(err)
	}
	h.dirty = true
	if _, err := h.stageToWriteCache(context.Background(), stageFullDurable); err != nil {
		t.Fatal(err)
	}
	meta, _ = cache.GetMeta("/mode")
	if meta.SupersedesPendingGen != gen {
		t.Fatalf("reopen lost ledger ancestry: %+v", meta)
	}
	selected, source := w.pendingMetaTrack("/mode")
	if source != pendingGenCache || selected.Mode != 0o600 {
		t.Fatal("stale ledger regained ownership")
	}
	cq := NewCommitQueue(cl, nil, ledger.Pending, nil, 1, 8)
	defer cq.DrainAll()
	cq.ResolveSupersededConflict("/mode", meta.SupersedesPendingGen)
	if ledger.Pending.HasPending("/mode") {
		t.Fatal("accepted cache lineage cannot retire superseded conflict")
	}
}

func TestCacheSupersedesTransferredConflictPayload(t *testing.T) {
	ledger, err := staging.NewStaging(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ledger.Close)
	w, _ := chmodTestHandle(t, ledger)
	gen, err := ledger.Pending.PutWithBaseRevAndMode("/old", 1, staging.PendingOverwrite, 1, 0o640, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := ledger.Pending.MarkConflict("/old"); err != nil {
		t.Fatal(err)
	}
	transfer, ok, err := ledger.Pending.BeginConflictTransfer("/old", "/mode", gen, 0, ledger.Shadow)
	if err != nil || !ok {
		t.Fatalf("prepare: %v %v", ok, err)
	}
	if ok, err := transfer.Commit(); err != nil || !ok {
		t.Fatalf("commit: %v %v", ok, err)
	}
	cache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	w.wbCache = cache
	if err := cache.PutWithBaseRevAndMode("/mode", []byte("x"), 1, staging.PendingOverwrite, 1, 0o600, true); err != nil {
		t.Fatal(err)
	}
	meta, _ := cache.GetMeta("/mode")
	if !cache.MarkSupersedesPendingGen("/mode", gen, meta.Generation) {
		t.Fatal("cache ancestry")
	}
	selected, source := w.pendingMetaTrack("/mode")
	if source != pendingGenCache || selected.Mode != 0o600 {
		t.Fatal("transferred failed payload eclipsed its cache descendant")
	}
}

func TestSyncRetiresCacheOwnershipAfterChmod(t *testing.T) {
	w, h := chmodTestHandle(t, nil)
	cl, _ := chmodCommitClient(t)
	w.opts.Client = cl
	cache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := cache.PutWithBaseRevAndMode("/mode", []byte("x"), 1, staging.PendingOverwrite, 1, 0o640, true); err != nil {
		t.Fatal(err)
	}
	meta, _ := cache.GetMeta("/mode")
	h.isNew = false
	h.landed = true
	h.stagedToCache = true
	h.stagedCacheGen = meta.PutGen()
	if err := cache.UpdateMode("/mode", 0o600); err != nil {
		t.Fatal(err)
	}
	up := NewWriteBackUploader(cl, cache, 1)
	t.Cleanup(up.DrainAll)
	w.wbCache, w.uploader = cache, up
	err = h.Sync(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if h.stagedToCache || w.hasUnclosedStagedCacheOwner("/mode") {
		t.Fatal("landed cache still has a staged owner after metadata generation changed")
	}
}

func TestRenameDestinationFenceSurvivesChmodGeneration(t *testing.T) {
	for _, own := range []bool{false, true} {
		t.Run(map[bool]string{false: "incumbent", true: "own-first-pass"}[own], func(t *testing.T) {
			ledger, err := staging.NewStaging(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(ledger.Close)
			w, _ := chmodTestHandle(t, ledger)
			gen, err := ledger.Pending.PutWithBaseRevAndMode("/destination", 1, staging.PendingOverwrite, 1, 0o640, true)
			if err != nil {
				t.Fatal(err)
			}
			if err := ledger.Pending.UpdateMode("/destination", 0o600); err != nil {
				t.Fatal(err)
			}
			fence := renameFence{movedAt: time.Now().Add(time.Second), preGen: map[string]uint64{"/destination": gen}}
			if own {
				fence.preGen = nil
				fence.ownGen = gen
			}
			cas, _, live, protected := w.dstProtected("/destination", fence)
			meta, _ := ledger.Pending.GetMeta("/destination")
			if !live || protected || cas != meta.Generation {
				t.Fatalf("metadata-only change broke payload fence: live=%v protected=%v cas=%d meta=%+v", live, protected, cas, meta)
			}
		})
	}
}

func TestLiveUnlandedReopenKeepsPayloadAndQueueLineage(t *testing.T) {
	ledger, err := staging.NewStaging(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ledger.Close)
	w, _ := chmodTestHandle(t, ledger)
	w.opts.Policy = PolicyCloseSync
	w.liveByObj = make(map[uint64]map[*bufferingHandle]struct{})
	gen, err := ledger.Pending.PutWithBaseRevAndMode("/mode", 1, staging.PendingNew, 0, 0o640, true)
	if err != nil {
		t.Fatal(err)
	}
	cache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	w.wbCache = cache
	if err := cache.PutWithBaseRevAndMode("/mode", []byte("x"), 1, staging.PendingNew, 0, 0o640, true); err != nil {
		t.Fatal(err)
	}
	meta, _ := cache.GetMeta("/mode")
	if !cache.MarkSupersedesPendingGen("/mode", gen, meta.Generation) {
		t.Fatal("fixture ancestry")
	}
	if err := cache.UpdateMode("/mode", 0o600); err != nil {
		t.Fatal(err)
	}
	res, claimed, err := w.openLiveUnlandedHandle(context.Background(), &fs.Op{Kind: fs.OpCreate, Path: "/mode", Flags: uint32(syscall.O_RDWR)})
	if err != nil || !claimed {
		t.Fatalf("unlanded reopen: claimed=%v err=%v", claimed, err)
	}
	h := res.Handle.(*bufferingHandle)
	if h.supersededPendingGen != meta.PutGen() || h.supersededQueueGen != gen || h.cacheLineageGen != meta.PutGen() {
		t.Fatalf("reopen mixed payload/metadata generations: payload=%d queue=%d cache=%d", h.supersededPendingGen, h.supersededQueueGen, h.cacheLineageGen)
	}
}

func TestBufferReadsSupersedingCacheInsteadOfLedger(t *testing.T) {
	ledger, err := staging.NewStaging(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ledger.Close)
	w, h := chmodTestHandle(t, ledger)
	gen, err := ledger.Pending.PutWithBaseRevAndMode("/mode", 3, staging.PendingOverwrite, 1, 0o640, true)
	if err != nil {
		t.Fatal(err)
	}
	cache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	w.wbCache = cache
	if err := cache.PutWithBaseRevAndMode("/mode", []byte("new"), 3, staging.PendingOverwrite, 1, 0o600, true); err != nil {
		t.Fatal(err)
	}
	meta, _ := cache.GetMeta("/mode")
	if !cache.MarkSupersedesPendingGen("/mode", gen, meta.Generation) {
		t.Fatal("fixture ancestry")
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if err := h.ensureBufferLocked(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := string(h.buf.Bytes()); got != "new" {
		t.Fatalf("buffer read stale ledger instead of current cache: %q", got)
	}
}
