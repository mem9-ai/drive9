package writeback

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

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
	require.NoError(t, err)
	t.Cleanup(ledger.Close)

	wb, err := New(Options{
		Policy:                  PolicyWriteBack,
		SyncMode:                "interactive",
		Client:                  cl,
		Staging:                 ledger,
		RemoteCommitWaitTimeout: 5 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = wb.Stop(context.Background()) })
	t.Cleanup(unblockFirstPut)

	terminal, err := core.New(cl, core.Options{})
	require.NoError(t, err)
	ch, err := fs.NewChain(wb, terminal)
	require.NoError(t, err)

	ctx := context.Background()
	h := open(t, ch, srcPath)
	require.NoError(t, h.Write(ctx, 0, []byte(payload)))
	require.NoError(t, h.Flush(ctx))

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

	// Give chmod a brief moment to either run or wait on the path lock, then
	// allow the upload and post-upload cleanup to complete.
	time.Sleep(50 * time.Millisecond)
	unblockFirstPut()

	select {
	case cerr := <-chmodDone:
		require.NoError(t, cerr)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for chmod to finish")
	}

	require.True(t, wb.queue.WaitPathDeadline(srcPath, 5*time.Second), "timed out waiting for commit queue to finish %s", srcPath)
	require.False(t, ledger.Shadow.Has(srcPath), "shadow payload should be cleaned up after commit")
	require.False(t, ledger.Pending.HasPending(srcPath), "pending entry must not be orphaned after commit + chmod")

	// Rename srcPath -> dstPath must succeed without EIO or planting a conflict marker.
	_, err = ch.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: srcPath, Path2: dstPath})
	require.NoError(t, err)

	// Close the handle and verify clean drain with zero commit_queue_conflicts.
	require.NoError(t, h.Release(ctx))
	require.True(t, wb.queue.WaitPathDeadline(dstPath, 5*time.Second))

	reason, remaining := wb.DrainPending()
	require.Equal(t, "", reason, "expected clean drain, got %s (%d remaining)", reason, remaining)
	require.Equal(t, 0, remaining)

	// Verify destination data and mode landed remotely.
	got, err := cl.ReadCtx(ctx, dstPath)
	require.NoError(t, err)
	require.Equal(t, payload, string(got))
	st, err := cl.StatCtx(ctx, dstPath)
	require.NoError(t, err)
	require.Equal(t, uint32(0o755), st.Mode&0o7777)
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
	require.NoError(t, err)
	t.Cleanup(ledger.Close)

	wb, err := New(Options{
		Policy:                  PolicyWriteBack,
		SyncMode:                "interactive",
		Client:                  cl,
		Staging:                 ledger,
		UploadConcurrency:       1, // saturate the single worker with blockerPath
		RemoteCommitWaitTimeout: 5 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = wb.Stop(context.Background()) })
	t.Cleanup(unblockBlocker)

	terminal, err := core.New(cl, core.Options{})
	require.NoError(t, err)
	ch, err := fs.NewChain(wb, terminal)
	require.NoError(t, err)

	ctx := context.Background()
	hb := open(t, ch, blockerPath)
	require.NoError(t, hb.Write(ctx, 0, []byte("block")))
	require.NoError(t, hb.Flush(ctx))
	require.NoError(t, hb.Release(ctx))

	select {
	case <-blockerStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for blocker upload to occupy worker")
	}

	// Stage srcPath while the single worker is busy, then chmod it BEFORE the
	// worker pops srcPath from the queue.
	h := open(t, ch, srcPath)
	require.NoError(t, h.Write(ctx, 0, []byte(payload)))
	require.NoError(t, h.Flush(ctx))

	_, err = ch.Dispatch(ctx, &fs.Op{
		Kind:    fs.OpSetAttr,
		Path:    srcPath,
		HasMode: true,
		Mode:    0o750,
	})
	require.NoError(t, err)

	// Unblock worker so srcPath commits and cleans up.
	unblockBlocker()
	require.True(t, wb.queue.WaitPathDeadline(srcPath, 5*time.Second))
	require.False(t, ledger.Shadow.Has(srcPath), "shadow payload should be cleaned up after commit")
	require.False(t, ledger.Pending.HasPending(srcPath), "pending entry must not be orphaned after pre-upload UpdateMode")

	// Rename must succeed cleanly with zero conflicts.
	_, err = ch.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: srcPath, Path2: dstPath})
	require.NoError(t, err)
	require.NoError(t, h.Release(ctx))
	require.True(t, wb.queue.WaitPathDeadline(dstPath, 5*time.Second))

	reason, remaining := wb.DrainPending()
	require.Equal(t, "", reason)
	require.Equal(t, 0, remaining)

	st, err := cl.StatCtx(ctx, dstPath)
	require.NoError(t, err)
	require.Equal(t, uint32(0o750), st.Mode&0o7777)
}
