package writeback

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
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
