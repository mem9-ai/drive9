package writeback

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/internal/testbackend"
	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/extensions/core"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
)

// TestChmodDuringQueuedCommitDoesNotOrphanPendingOrBreakRename reproduces the
// integrity.fsstress [close-sync] regression: chmod on an open handle while a
// queued upload for the same path is pending/in-flight calls
// PendingIndex.UpdateMode, which bumped meta.Generation without preserving
// PutGeneration. When the commit worker finished, Shadow.RemoveIfGeneration
// deleted the shadow payload while Pending.RemoveIfGeneration failed the
// generation check, leaving a shadowless live PendingIndex entry. A subsequent
// rename then failed with EIO ("staged image ... has no payload to move") and
// planted a permanent conflict marker failing unmount drain.
func TestChmodDuringQueuedCommitDoesNotOrphanPendingOrBreakRename(t *testing.T) {
	testChmodDuringQueuedCommit(t, false)
}

func TestPathChmodSurvivesHandleReleaseDuringQueuedCommit(t *testing.T) {
	testChmodDuringQueuedCommit(t, true)
}

func testChmodDuringQueuedCommit(t *testing.T, closeBeforeCommit bool) {
	t.Helper()
	const (
		srcPath = "/f7"
		dstPath = "/f7-renamed"
		payload = "payload-for-f7-chmod-rename-regression"
	)

	b := testbackend.NewBackend()
	var holdFirstPut atomic.Bool
	holdFirstPut.Store(true)
	firstPutStarted := make(chan struct{})
	releaseFirstPut := make(chan struct{})
	var releaseOnce sync.Once
	unblockFirstPut := func() {
		releaseOnce.Do(func() { close(releaseFirstPut) })
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if (r.Method == http.MethodPut || r.Method == http.MethodPost) && holdFirstPut.CompareAndSwap(true, false) {
			close(firstPutStarted)
			select {
			case <-r.Context().Done():
			case <-releaseFirstPut:
			}
		}
		b.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)

	cl := client.New(srv.URL, "")
	cl.SetSmallFileThresholdForTests(1 << 20)
	ledger, err := staging.NewStaging(t.TempDir())
	if err != nil {
		t.Fatalf("NewStaging: %v", err)
	}
	t.Cleanup(ledger.Close)

	wb, err := New(Options{
		Policy:                  PolicyWriteBack,
		SyncMode:                "interactive",
		Client:                  cl,
		Staging:                 ledger,
		RemoteCommitWaitTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("writeback.New: %v", err)
	}
	t.Cleanup(func() { _ = wb.Stop(context.Background()) })
	t.Cleanup(unblockFirstPut)

	chmodAtPendingLock := make(chan struct{})
	var chmodHookOnce sync.Once
	wb.testBeforeSetAttrPendingLock = func(path string) {
		if path == srcPath {
			chmodHookOnce.Do(func() { close(chmodAtPendingLock) })
		}
	}

	terminal, err := core.New(cl, core.Options{})
	if err != nil {
		t.Fatalf("core.New: %v", err)
	}
	ch, err := fs.NewChain(wb, terminal)
	if err != nil {
		t.Fatalf("fs.NewChain: %v", err)
	}

	ctx := context.Background()
	h := open(t, ch, srcPath)
	if err := h.Write(ctx, 0, []byte(payload)); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if err := h.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	// Wait until the queued commit worker is actively uploading srcPath.
	select {
	case <-firstPutStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for CommitQueue upload to start")
	}

	// Run chmod concurrently while the upload is in flight (holding w.pathLocks).
	chmodDone := make(chan error, 1)
	go func() {
		_, cerr := ch.Dispatch(ctx, &fs.Op{
			Kind:    fs.OpSetAttr,
			Path:    srcPath,
			HasMode: true,
			Mode:    0o755,
		})
		chmodDone <- cerr
	}()

	// Wait deterministically until OpSetAttr reaches the pathLocks boundary
	// while the commit worker is still held in flight, then release the upload.
	select {
	case <-chmodAtPendingLock:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for OpSetAttr to reach pending lock boundary")
	}
	// Verify chmod is blocked behind the in-flight commit worker's path lock
	// before releasing the upload.
	select {
	case cerr := <-chmodDone:
		t.Fatalf("OpSetAttr returned prematurely while upload held pathLocks: err=%v", cerr)
	default:
	}
	if closeBeforeCommit {
		if err := h.Release(ctx); err != nil {
			t.Fatalf("Release while chmod waits: %v", err)
		}
	}
	unblockFirstPut()

	select {
	case cerr := <-chmodDone:
		if cerr != nil {
			t.Fatalf("OpSetAttr: %v", cerr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for chmod to finish")
	}

	if !wb.queue.WaitPathDeadline(srcPath, 5*time.Second) {
		t.Fatalf("timed out waiting for commit queue to finish %s", srcPath)
	}
	if ledger.Shadow.Has(srcPath) {
		t.Fatalf("shadow payload for %s should be cleaned up after commit", srcPath)
	}
	if ledger.Pending.HasPending(srcPath) {
		t.Fatalf("pending entry for %s must not be orphaned after commit + chmod", srcPath)
	}

	// Rename srcPath -> dstPath must succeed without EIO or planting a conflict marker.
	if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: srcPath, Path2: dstPath}); err != nil {
		t.Fatalf("OpRename %s -> %s: %v", srcPath, dstPath, err)
	}

	// Close the handle and verify clean drain with zero commit_queue_conflicts.
	if !closeBeforeCommit {
		if err := h.Release(ctx); err != nil {
			t.Fatalf("Release: %v", err)
		}
	}
	if !wb.queue.WaitPathDeadline(dstPath, 5*time.Second) {
		t.Fatalf("timed out waiting for commit queue to finish %s", dstPath)
	}

	if reason, remaining := wb.DrainPending(); reason != "" || remaining != 0 {
		t.Fatalf("expected clean drain, got reason=%q remaining=%d", reason, remaining)
	}

	// Verify destination data and mode landed remotely.
	got, err := cl.ReadCtx(ctx, dstPath)
	if err != nil {
		t.Fatalf("ReadCtx(%s): %v", dstPath, err)
	}
	if string(got) != payload {
		t.Fatalf("remote payload = %q, want %q", string(got), payload)
	}
	st, err := cl.StatCtx(ctx, dstPath)
	if err != nil {
		t.Fatalf("StatCtx(%s): %v", dstPath, err)
	}
	if gotMode := st.Mode & 0o7777; gotMode != 0o755 {
		t.Fatalf("remote mode = %04o, want 0755", gotMode)
	}
}

// TestChmodQueuedBeforeWorkerStartsDoesNotOrphanPending verifies the
// non-racing case too: chmod updates PendingIndex while an entry is already
// queued before the worker picks it up (e.g., worker saturated on another path).
// When the worker later commits the entry, it must apply the updated mode and
// cleanly retire both Shadow and PendingIndex.
func TestChmodQueuedBeforeWorkerStartsDoesNotOrphanPending(t *testing.T) {
	const (
		blockerPath = "/blocker"
		srcPath     = "/f7-queued"
		dstPath     = "/f7-queued-renamed"
		payload     = "payload-for-f7-queued-chmod"
	)

	b := testbackend.NewBackend()
	blockerStarted := make(chan struct{})
	releaseBlocker := make(chan struct{})
	var releaseOnce sync.Once
	unblockBlocker := func() {
		releaseOnce.Do(func() { close(releaseBlocker) })
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if (r.Method == http.MethodPut || r.Method == http.MethodPost) && r.URL.Path == "/v1/fs"+blockerPath {
			select {
			case <-blockerStarted:
			default:
				close(blockerStarted)
			}
			select {
			case <-r.Context().Done():
			case <-releaseBlocker:
			}
		}
		b.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)

	cl := client.New(srv.URL, "")
	cl.SetSmallFileThresholdForTests(1 << 20)
	ledger, err := staging.NewStaging(t.TempDir())
	if err != nil {
		t.Fatalf("NewStaging: %v", err)
	}
	t.Cleanup(ledger.Close)

	wb, err := New(Options{
		Policy:                  PolicyWriteBack,
		SyncMode:                "interactive",
		Client:                  cl,
		Staging:                 ledger,
		UploadConcurrency:       1, // saturate the single worker with blockerPath
		RemoteCommitWaitTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("writeback.New: %v", err)
	}
	t.Cleanup(func() { _ = wb.Stop(context.Background()) })
	t.Cleanup(unblockBlocker)

	terminal, err := core.New(cl, core.Options{})
	if err != nil {
		t.Fatalf("core.New: %v", err)
	}
	ch, err := fs.NewChain(wb, terminal)
	if err != nil {
		t.Fatalf("fs.NewChain: %v", err)
	}

	ctx := context.Background()
	hb := open(t, ch, blockerPath)
	if err := hb.Write(ctx, 0, []byte("block")); err != nil {
		t.Fatalf("blocker Write: %v", err)
	}
	if err := hb.Flush(ctx); err != nil {
		t.Fatalf("blocker Flush: %v", err)
	}
	if err := hb.Release(ctx); err != nil {
		t.Fatalf("blocker Release: %v", err)
	}

	select {
	case <-blockerStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for blocker upload to occupy worker")
	}

	// Stage srcPath while the single worker is busy, then chmod it BEFORE the
	// worker pops srcPath from the queue.
	h := open(t, ch, srcPath)
	if err := h.Write(ctx, 0, []byte(payload)); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if err := h.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	if _, err := ch.Dispatch(ctx, &fs.Op{
		Kind:    fs.OpSetAttr,
		Path:    srcPath,
		HasMode: true,
		Mode:    0o750,
	}); err != nil {
		t.Fatalf("OpSetAttr: %v", err)
	}

	// Unblock worker so srcPath commits and cleans up.
	unblockBlocker()
	if !wb.queue.WaitPathDeadline(srcPath, 5*time.Second) {
		t.Fatalf("timed out waiting for commit queue to finish %s", srcPath)
	}
	if ledger.Shadow.Has(srcPath) {
		t.Fatalf("shadow payload for %s should be cleaned up after commit", srcPath)
	}
	if ledger.Pending.HasPending(srcPath) {
		t.Fatalf("pending entry for %s must not be orphaned after pre-upload UpdateMode", srcPath)
	}

	// Rename must succeed cleanly with zero conflicts.
	if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: srcPath, Path2: dstPath}); err != nil {
		t.Fatalf("OpRename %s -> %s: %v", srcPath, dstPath, err)
	}
	if err := h.Release(ctx); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if !wb.queue.WaitPathDeadline(dstPath, 5*time.Second) {
		t.Fatalf("timed out waiting for commit queue to finish %s", dstPath)
	}

	if reason, remaining := wb.DrainPending(); reason != "" || remaining != 0 {
		t.Fatalf("expected clean drain, got reason=%q remaining=%d", reason, remaining)
	}

	st, err := cl.StatCtx(ctx, dstPath)
	if err != nil {
		t.Fatalf("StatCtx(%s): %v", dstPath, err)
	}
	if gotMode := st.Mode & 0o7777; gotMode != 0o750 {
		t.Fatalf("remote mode = %04o, want 0750", gotMode)
	}
}

func TestContainedConflictRestageAndNoCachePostCommitRetry(t *testing.T) {
	t.Run("writeback-contained-conflict-restage-preserves-mode", func(t *testing.T) {
		ctx := context.Background()
		cache, err := staging.NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		chain, _ := newReviewDrainStack(t, testbackend.NewBackend(), cache)
		res, err := chain.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/f", Flags: uint32(syscall.O_CREAT | syscall.O_RDWR), Mode: 0o750})
		if err != nil {
			t.Fatal(err)
		}
		h := res.Handle
		if err := h.Write(ctx, 0, []byte("original")); err != nil {
			t.Fatal(err)
		}
		if err := h.Flush(ctx); err != nil {
			t.Fatal(err)
		}
		meta, ok := cache.GetMeta("/f")
		if !ok || !meta.HasMode || meta.Mode != 0o750 {
			t.Fatalf("initial stage: %+v", meta)
		}
		meta.Kind = staging.PendingConflict
		cache.PublishMeta(*meta)
		if err := h.Write(ctx, 0, []byte("O")); err != nil {
			t.Fatal(err)
		}
		if err := h.Flush(ctx); err != nil {
			t.Fatal(err)
		}
		data, ok := cache.Get("/f")
		if !ok || string(data) != "Original" {
			t.Fatalf("recovered bytes = %q, want Original", data)
		}
		newer, ok := cache.GetMeta("/f")
		if !ok || newer == nil || newer.PutGen() == meta.PutGen() || !newer.HasMode || newer.Mode != 0o750 {
			t.Fatalf("replacement meta = %+v, want HasMode=true Mode=0750", newer)
		}
		_ = h.Release(ctx)
	})

	t.Run("no-wbcache-post-commit-retry-retires-conflict-and-terminal-failure", func(t *testing.T) {
		ctx := context.Background()
		backend := testbackend.NewBackend()
		backend.Seed("/f", []byte("v0"))
		var failChmod atomic.Bool
		failChmod.Store(true)
		server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && r.URL.RawQuery == "chmod" && failChmod.Load() {
				http.Error(rw, "transient chmod failure", http.StatusServiceUnavailable)
				return
			}
			backend.ServeHTTP(rw, r)
		}))
		defer server.Close()

		ledger, err := staging.NewStaging(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(ledger.Close)

		w, err := New(Options{
			Client:  newTestClient(server.URL),
			Policy:  PolicyCloseSync,
			Staging: ledger,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = w.Stop(ctx) }()

		if err := ledger.Shadow.WriteFull("/f", []byte("v1"), 1); err != nil {
			t.Fatal(err)
		}
		conflictGen, err := ledger.Pending.PutWithBaseRevAndMode("/f", 2, staging.PendingOverwrite, 1, 0o600, true)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ledger.Pending.MarkConflictIfGeneration("/f", conflictGen); err != nil {
			t.Fatal(err)
		}
		w.queue.recordCommitTerminalFailure(&CommitEntry{Path: "/f"}, errors.New("conflict"))

		h := &bufferingHandle{
			w:                       w,
			path:                    "/f",
			flags:                   uint32(syscall.O_RDWR),
			landed:                  true,
			baseRev:                 1,
			baseSize:                2,
			supersededQueueGen:      conflictGen,
			supersededPendingGen:    conflictGen,
			supersededPendingSource: pendingGenQueue,
		}
		w.track(h)
		if err := h.Write(ctx, 0, []byte("v2")); err != nil {
			t.Fatal(err)
		}
		// Flush runs commitInline (since w.wbCache == nil): PUT lands v2, ChmodCtx fails 503.
		if err := h.Flush(ctx); err == nil {
			t.Fatal("expected Flush to fail while post-commit ChmodCtx returns 503")
		}
		if w.pathTerminalFailure("/f") == nil || !ledger.Pending.HasPending("/f") {
			t.Fatal("conflict and terminal failure cleared prematurely while ChmodCtx was still failing")
		}

		// Heal ChmodCtx: Sync retries via hasMemMode and must clear BOTH PendingConflict and terminalFailures.
		failChmod.Store(false)
		if err := h.Sync(ctx); err != nil {
			t.Fatalf("Sync retry after ChmodCtx recovery failed: %v", err)
		}
		if ferr := w.pathTerminalFailure("/f"); ferr != nil {
			t.Fatalf("terminal failure wedged after Sync mode retry: %v", ferr)
		}
		if ledger.Pending.HasPending("/f") {
			t.Fatal("PendingConflict wedged after Sync mode retry")
		}
		node, ok := backend.Node("/f")
		if !ok || string(node.Data) != "v2" || node.Mode&0o777 != 0o600 {
			t.Fatalf("remote state = %q mode=%04o (ok=%v), want v2 mode=0600", string(node.Data), node.Mode&0o777, ok)
		}

		// Also verify Release retires queue state when no wbCache retry owner exists.
		if err := ledger.Shadow.WriteFull("/f", []byte("v3"), 2); err != nil {
			t.Fatal(err)
		}
		conflictGen2, err := ledger.Pending.PutWithBaseRevAndMode("/f", 2, staging.PendingOverwrite, 2, 0o640, true)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ledger.Pending.MarkConflictIfGeneration("/f", conflictGen2); err != nil {
			t.Fatal(err)
		}
		w.queue.recordCommitTerminalFailure(&CommitEntry{Path: "/f"}, errors.New("conflict2"))
		h.mu.Lock()
		h.supersededQueueGen = conflictGen2
		h.supersededPendingGen = conflictGen2
		h.supersededPendingSource = pendingGenQueue
		h.mu.Unlock()
		if err := h.Write(ctx, 0, []byte("v4")); err != nil {
			t.Fatal(err)
		}
		failChmod.Store(true)
		if err := h.Release(ctx); err == nil {
			t.Fatal("expected Release to report transient ChmodCtx error")
		}
		if ferr := w.pathTerminalFailure("/f"); ferr != nil {
			t.Fatalf("terminal failure wedged after Release with wbCache == nil: %v", ferr)
		}
		if ledger.Pending.HasPending("/f") {
			t.Fatal("PendingConflict wedged after Release with wbCache == nil")
		}
	})

	t.Run("begin-conflict-transfer-and-getattr-live-mode-retirement-refetch", func(t *testing.T) {
		ctx := context.Background()
		ledger, err := staging.NewStaging(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(ledger.Close)
		if err := ledger.Shadow.WriteFull("/a", []byte("conflict"), 1); err != nil {
			t.Fatal(err)
		}
		gen, err := ledger.Pending.PutWithBaseRevAndMode("/a", 8, staging.PendingOverwrite, 1, 0o750, true)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ledger.Pending.MarkConflictIfGeneration("/a", gen); err != nil {
			t.Fatal(err)
		}
		tr, ok, err := ledger.Pending.BeginConflictTransfer("/a", "/b", gen, 0, ledger.Shadow)
		if err != nil || !ok {
			t.Fatalf("BeginConflictTransfer = (%v, %v), want ok", ok, err)
		}
		if _, err := tr.Commit(); err != nil {
			t.Fatal(err)
		}
		moved, ok := ledger.Pending.GetMeta("/b")
		if !ok || moved == nil || moved.PutGen() == gen || moved.SupersedesPendingGen != gen {
			t.Fatalf("unexpected transferred conflict meta: %+v", moved)
		}
		h := &bufferingHandle{
			supersededPendingSource: pendingGenQueue,
			supersededPendingGen:    gen,
			supersededQueueGen:      gen,
		}
		if m, has := h.stagingModeLocked(moved, pendingGenQueue); !has || m != 0o750 {
			t.Fatalf("stagingModeLocked after BeginConflictTransfer = (%04o, %v), want (0750, true)", m, has)
		}

		// Verify drainFlight counts as pending cache owner/handoff and ensureBufferLocked clears adoptedModePutGen on miss.
		backend := testbackend.NewBackend()
		backend.Seed("/df", []byte("abc"))
		srv := httptest.NewServer(backend)
		defer srv.Close()
		cache, err := staging.NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		if err := cache.PutWithBaseRevAndMode("/df", []byte("abc"), 3, staging.PendingOverwrite, 1, 0o600, true); err != nil {
			t.Fatal(err)
		}
		dfMeta, _ := cache.GetMeta("/df")
		dfMeta.ModeOutcomeUnknown = true
		cache.PublishMeta(*dfMeta)
		w, err := New(Options{Policy: PolicyWriteBack, WriteCache: cache, Client: newTestClient(srv.URL)})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = w.Stop(ctx) }()
		hDrain := &bufferingHandle{
			w:                 w,
			path:              "/df",
			flags:             uint32(syscall.O_RDWR),
			landed:            true,
			baseSize:          3,
			stagedCacheGen:    42,
			drainFlight:       &drainUploadFlight{done: make(chan struct{}), gen: 1},
			adoptedModeSource: pendingGenCache,
			adoptedModePutGen: 42,
		}
		w.track(hDrain)
		if !w.hasPendingCacheOwnerOrHandoff("/df", 42) {
			t.Fatal("expected drainFlight handle to count in hasPendingCacheOwnerOrHandoff")
		}
		hDrain.mu.Lock()
		hDrain.stagedCacheGen = 0
		if err := hDrain.ensureBufferLocked(ctx); err != nil {
			hDrain.mu.Unlock()
			t.Fatalf("ensureBufferLocked failed: %v", err)
		}
		cleared := hDrain.adoptedModePutGen == 0 && hDrain.adoptedModeSource == pendingGenNone
		hDrain.mu.Unlock()
		if !cleared {
			t.Fatal("expected ensureBufferLocked StagedViewNoData to clear adoptedModePutGen")
		}

		// Verify OpGetAttr triggers BypassNamespaceCache refetch when livePendingHandleMode retires mid-stat.
		hLive := &bufferingHandle{
			w:              w,
			path:           "/stat-mode",
			flags:          uint32(syscall.O_RDWR),
			landed:         true,
			pendingMode:    0o700,
			hasPendingMode: true,
			modeSeq:        1,
		}
		w.track(hLive)
		calls := 0
		res, err := w.dispatch(ctx, &fs.Op{Kind: fs.OpGetAttr, Path: "/stat-mode"}, func(_ context.Context, op *fs.Op) (fs.Result, error) {
			calls++
			if calls == 1 {
				if op.BypassNamespaceCache {
					t.Fatal("first next call unexpectedly set BypassNamespaceCache")
				}
				// Concurrent post-commit mode settles remotely while first stat reads stale DirCache.
				hLive.mu.Lock()
				hLive.pendingMode, hLive.hasPendingMode = 0, false
				hLive.mu.Unlock()
				return fs.Result{Attr: &fs.Attr{Kind: fs.KindFile, Mode: 0o644, Size: 3}}, nil
			}
			if !op.BypassNamespaceCache {
				t.Fatal("expected BypassNamespaceCache=true on retirement refetch")
			}
			return fs.Result{Attr: &fs.Attr{Kind: fs.KindFile, Mode: 0o700, Size: 3}}, nil
		})
		if err != nil {
			t.Fatalf("OpGetAttr failed: %v", err)
		}
		if calls != 2 || res.Attr == nil || res.Attr.Mode&0o777 != 0o700 {
			t.Fatalf("OpGetAttr calls=%d mode=%04o, want calls=2 mode=0700", calls, res.Attr.Mode&0o777)
		}
	})
}

func TestCoOpenModeRetirementAndStageUnknownOutcomeGuards(t *testing.T) {
	t.Run("co-open-unabsorbed-mode-lazy-trunc-and-mode-pending-uploader-fallback", func(t *testing.T) {
		ctx := context.Background()
		backend := testbackend.NewBackend()
		backend.Seed("/f", []byte("v0"))
		var failChmod atomic.Bool
		failChmod.Store(true)
		srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && r.URL.RawQuery == "chmod" && failChmod.Load() {
				http.Error(rw, "transient chmod failure", http.StatusServiceUnavailable)
				return
			}
			backend.ServeHTTP(rw, r)
		}))
		defer srv.Close()

		ledger, err := staging.NewStaging(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(ledger.Close)
		cache, err := staging.NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		w, err := New(Options{
			Client:     newTestClient(srv.URL),
			Policy:     PolicyWriteBack,
			WriteCache: cache,
			Staging:    ledger,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = w.Stop(ctx) }()

		// 1. Unabsorbed in-memory mode (modeSeq > 0, adoptedModePutGen == 0) + lazy O_TRUNC handle survive mode-less stage & ack.
		hUnabsorbed := &bufferingHandle{
			w:              w,
			path:           "/f",
			flags:          uint32(syscall.O_RDWR),
			objGen:         9,
			landed:         true,
			pendingMode:    0o751,
			hasPendingMode: true,
			modeSeq:        2,
		}
		hLazyTrunc := &bufferingHandle{
			w:              w,
			path:           "/f",
			flags:          uint32(syscall.O_RDWR | syscall.O_TRUNC),
			objGen:         9,
			trunc:          true,
			pendingMode:    0o752,
			hasPendingMode: true,
			modeSeq:        1,
		}
		w.track(hUnabsorbed)
		w.track(hLazyTrunc)

		w.acknowledgeObjGenStageWithMode(9, 77, pendingGenCache, false, 0, 0, false, true, nil)
		w.acknowledgeObjGenStageWithMode(9, 78, pendingGenCache, true, 0o700, 78, false, true, nil)
		if !hLazyTrunc.hasPendingMode || hLazyTrunc.pendingMode != 0o752 {
			t.Fatalf("lazy O_TRUNC pendingMode wiped by acknowledgeObjGenStageWithMode: has=%v mode=%04o", hLazyTrunc.hasPendingMode, hLazyTrunc.pendingMode)
		}
		if !hUnabsorbed.hasPendingMode || hUnabsorbed.pendingMode != 0o751 {
			t.Fatalf("unabsorbed in-memory pendingMode wiped by acknowledgeObjGenStageWithMode: has=%v mode=%04o", hUnabsorbed.hasPendingMode, hUnabsorbed.pendingMode)
		}
		w.acknowledgeUploadedCreateWithMode("/f", 2, 79, pendingGenQueue, 0, true, 79)
		if !hUnabsorbed.hasPendingMode || hUnabsorbed.pendingMode != 0o751 {
			t.Fatalf("unabsorbed in-memory pendingMode wiped by acknowledgeUploadedCreate: has=%v mode=%04o", hUnabsorbed.hasPendingMode, hUnabsorbed.pendingMode)
		}
		if !hLazyTrunc.hasPendingMode || hLazyTrunc.pendingMode != 0o752 {
			t.Fatalf("lazy O_TRUNC pendingMode wiped by acknowledgeUploadedCreate: has=%v mode=%04o", hLazyTrunc.hasPendingMode, hLazyTrunc.pendingMode)
		}
		w.untrack(hUnabsorbed)
		w.untrack(hLazyTrunc)

		// 2. Uploader MarkChmodPending fallback (ModePending=true) keeps terminal failure & conflict until PendingChmod lands.
		if err := ledger.Shadow.WriteFull("/f", []byte("c1"), 1); err != nil {
			t.Fatal(err)
		}
		cGen, err := ledger.Pending.PutWithBaseRevAndMode("/f", 2, staging.PendingOverwrite, 1, 0o600, true)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ledger.Pending.MarkConflictIfGeneration("/f", cGen); err != nil {
			t.Fatal(err)
		}
		w.queue.recordCommitTerminalFailure(&CommitEntry{Path: "/f"}, errors.New("conflict"))
		if err := cache.PutWithBaseRevAndMode("/f", []byte("v2"), 2, staging.PendingOverwrite, 1, 0o750, true); err != nil {
			t.Fatal(err)
		}
		cm, _ := cache.GetMeta("/f")
		cache.MarkSupersedesPendingGen("/f", cGen, cm.Generation)
		if _, _, err := w.uploader.uploadSyncWithMetadata(ctx, "/f"); err == nil {
			t.Fatal("expected uploadSyncWithMetadata to fail when applyMode returns 503")
		}
		if w.pathTerminalFailure("/f") == nil || !ledger.Pending.HasPending("/f") {
			t.Fatal("MarkChmodPending fallback prematurely retired terminal failure or PendingConflict")
		}
		failChmod.Store(false)
		if _, _, err := w.uploader.uploadSyncWithMetadata(ctx, "/f"); err != nil {
			t.Fatalf("PendingChmod retry failed: %v", err)
		}
		if ferr := w.pathTerminalFailure("/f"); ferr != nil || ledger.Pending.HasPending("/f") {
			t.Fatalf("PendingChmod completion left failure=%v or hasPending=%v", ferr, ledger.Pending.HasPending("/f"))
		}
	})

	t.Run("stageAndEnqueue-unknown-outcome-currentModeOf-and-pathname-chmod-reresolve", func(t *testing.T) {
		ctx := context.Background()
		backend := testbackend.NewBackend()
		backend.Seed("/p", []byte("abc"))
		srv := httptest.NewServer(backend)
		defer srv.Close()

		ledger, err := staging.NewStaging(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(ledger.Close)
		cache, err := staging.NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		w, err := New(Options{
			Client:     newTestClient(srv.URL),
			Policy:     PolicyWriteBack,
			WriteCache: cache,
			Staging:    ledger,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = w.Stop(ctx) }()

		// RenamePendingIfDstNotNewer preserves a strictly newer data destination PutGen.
		if err := cache.PutWithBaseRevAndMode("/src", []byte("old"), 3, staging.PendingOverwrite, 1, 0o600, true); err != nil {
			t.Fatal(err)
		}
		if err := cache.PutWithBaseRevAndMode("/dst", []byte("newer"), 5, staging.PendingOverwrite, 2, 0o755, true); err != nil {
			t.Fatal(err)
		}
		if cache.RenamePendingIfDstNotNewer("/src", "/dst") {
			t.Fatal("expected RenamePendingIfDstNotNewer to decline overwriting newer /dst")
		}
		if cache.HasMeta("/src") {
			t.Fatal("expected superseded /src retired")
		}
		if dm, ok := cache.GetMeta("/dst"); !ok || dm.Kind != staging.PendingOverwrite || dm.Mode != 0o755 {
			t.Fatalf("/dst clobbered: %+v (ok=%v)", dm, ok)
		}

		// currentModeOf consults PendingIndex even when wbCache is empty.
		if err := ledger.Shadow.WriteFull("/qmode", []byte("q"), 1); err != nil {
			t.Fatal(err)
		}
		qGen, err := ledger.Pending.PutWithBaseRevAndMode("/qmode", 1, staging.PendingOverwrite, 1, 0o741, true)
		if err != nil {
			t.Fatal(err)
		}
		if got := w.currentModeOf(ctx, "/qmode"); got != 0o741 {
			t.Fatalf("currentModeOf(/qmode) = %04o, want 0741", got)
		}
		if orgGen := func() uint64 { m, _ := ledger.Pending.GetMeta("/qmode"); return m.OriginPutGen() }(); orgGen != qGen {
			t.Fatalf("PendingIndex OriginPutGen = %d, want %d", orgGen, qGen)
		}

		// stageAndEnqueueOpt fails closed when PendingIndex carries ModeOutcomeUnknown.
		_ = ledger.Shadow.Rename("/qmode", "/qmode-moved")
		if !ledger.Pending.RenamePending("/qmode", "/qmode-moved") {
			t.Fatal("RenamePending failed")
		}
		qm, _ := ledger.Pending.GetMeta("/qmode-moved")
		if qm.OriginPutGen() != qGen {
			t.Fatalf("PendingIndex RenamePending lost OriginPutGen: got %d, want %d", qm.OriginPutGen(), qGen)
		}
		qm.ModeOutcomeUnknown = true
		qm.Kind = staging.PendingConflict
		raw, err := json.Marshal(qm)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(ledger.Pending.Dir()+"/"+staging.HashPath("/qmode-moved")+".meta", raw, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := ledger.Pending.RecoverFromDisk(); err != nil {
			t.Fatal(err)
		}
		hUnknown := &bufferingHandle{
			w:       w,
			path:    "/qmode-moved",
			flags:   uint32(syscall.O_RDWR),
			landed:  true,
			baseRev: 1,
		}
		w.track(hUnknown)
		if err := hUnknown.Write(ctx, 0, []byte("new")); err != nil {
			t.Fatal(err)
		}
		if serr := hUnknown.stageAndEnqueueOpt(ctx, true, false, false); !errors.Is(serr, staging.ErrModeUpdateOutcomeUnknown) {
			t.Fatalf("stageAndEnqueueOpt err = %v, want ErrModeUpdateOutcomeUnknown", serr)
		}

		// Pathname chmod re-resolves op.Path onto backend if handle loses expectedPath before ChmodCtx.
		hVictim := &bufferingHandle{
			w:       w,
			path:    "/p",
			flags:   uint32(syscall.O_RDWR),
			landed:  true,
			baseRev: 1,
		}
		w.track(hVictim)
		w.testBeforeSetAttrApplyMode = func(p string) {
			if p == "/p" {
				hVictim.mu.Lock()
				hVictim.unlinked = true
				hVictim.mu.Unlock()
			}
		}
		defer func() { w.testBeforeSetAttrApplyMode = nil }()
		_, cerr := w.chmod(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/p", Mode: 0o711, HasMode: true}, func(c context.Context, op *fs.Op) (fs.Result, error) {
			if err := newTestClient(srv.URL).ChmodCtx(c, op.Path, op.Mode&0o777); err != nil {
				return fs.Result{}, err
			}
			return fs.Result{Attr: &fs.Attr{Kind: fs.KindFile, Mode: op.Mode & 0o7777, Size: 3}}, nil
		})
		if cerr != nil {
			t.Fatalf("pathname chmod failed after handle unlink: %v", cerr)
		}
		pNode, pok := backend.Node("/p")
		if !pok || pNode.Mode&0o777 != 0o711 {
			t.Fatalf("remote /p mode = %04o (ok=%v), want 0711", pNode.Mode&0o777, pok)
		}
	})
}
