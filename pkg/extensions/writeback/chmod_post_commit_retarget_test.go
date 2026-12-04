package writeback

import (
	"context"
	"net/http"
	"net/http/httptest"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/internal/testbackend"
	"github.com/mem9-ai/drive9/pkg/extensions/core"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
)

func TestPostCommitModeGenerationPreservesNewerHandleModeAndRecoversConflict(t *testing.T) {
	t.Run("newer-handle-mode-survives-non-mode-cache-gen-bump-and-chmod-500", func(t *testing.T) {
		ledger, err := staging.NewStagingWithQuota(t.TempDir(), 0, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(ledger.Close)
		cache, err := staging.NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}

		backend := testbackend.NewBackend()
		var failChmod atomic.Bool
		failChmod.Store(true)
		putEntered := make(chan struct{})
		releasePut := make(chan struct{})
		var putOnce sync.Once

		server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPut {
				putOnce.Do(func() { close(putEntered) })
				<-releasePut
			}
			if r.Method == http.MethodPost && r.URL.RawQuery == "chmod" && failChmod.Load() {
				http.Error(rw, "transient chmod failure", http.StatusInternalServerError)
				return
			}
			backend.ServeHTTP(rw, r)
		}))
		t.Cleanup(server.Close)
		t.Cleanup(func() {
			select {
			case <-releasePut:
			default:
				close(releasePut)
			}
		})

		cl := newTestClient(server.URL)
		cl.SetSmallFileThresholdForTests(1 << 20)
		w, err := New(Options{Client: cl, Policy: PolicyCloseSync, Staging: ledger, WriteCache: cache})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = w.Stop(context.Background()) })

		if err := cache.PutWithBaseRevAndMode("/mode", []byte("v1"), 2, staging.PendingNew, 0, 0o600, true); err != nil {
			t.Fatal(err)
		}
		meta, _ := cache.GetMeta("/mode")

		h := &bufferingHandle{
			w:                       w,
			path:                    "/mode",
			flags:                   uint32(syscall.O_RDWR),
			isNew:                   true,
			baseSize:                2,
			pendingMode:             0o755,
			hasPendingMode:          true,
			modeSeq:                 2,
			stagedCacheGen:          meta.PutGen(),
			supersededPendingGen:    meta.PutGen(),
			supersededPendingSource: pendingGenCache,
		}
		w.track(h)
		if err := h.Write(context.Background(), 0, []byte("v2-exec")); err != nil {
			t.Fatal(err)
		}

		commitDone := make(chan error, 1)
		go func() {
			commitDone <- h.commitInline(context.Background())
		}()
		select {
		case <-putEntered:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for PUT")
		}

		// Non-mode Generation bump on the cached entry while PUT is in flight:
		// must NOT clobber h's newer pendingMode 0755 back to cached 0600.
		if err := cache.RebasePendingNew("/mode", 1); err != nil {
			t.Fatal(err)
		}
		close(releasePut)

		select {
		case cerr := <-commitDone:
			if cerr == nil {
				t.Fatal("expected commitInline to fail when ChmodCtx returns 500")
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for commitInline")
		}

		retained, ok := cache.GetMeta("/mode")
		if !ok || retained.Kind != staging.PendingChmod || retained.Mode != 0o755 {
			t.Fatalf("wbCache after ChmodCtx 500 = %+v (ok=%v), want PendingChmod 0755", retained, ok)
		}

		failChmod.Store(false)
		if err := h.Flush(context.Background()); err != nil {
			t.Fatalf("Flush retry failed: %v", err)
		}
		node, nok := backend.Node("/mode")
		if !nok || node.Mode&0o777 != 0o755 {
			t.Fatalf("remote node after Flush retry = %+v (ok=%v), want mode 0755", node, nok)
		}
		if cache.HasMeta("/mode") {
			t.Fatal("wbCache PendingChmod should be retired after retry succeeded")
		}
	})

	t.Run("uploader-consumes-pending-chmod-then-newer-remote-chmod-not-clobbered", func(t *testing.T) {
		ledger, err := staging.NewStagingWithQuota(t.TempDir(), 0, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(ledger.Close)
		cache, err := staging.NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}

		backend := testbackend.NewBackend()
		backend.Seed("/mode", []byte("v0"))
		var failChmod atomic.Bool
		failChmod.Store(true)

		server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && r.URL.RawQuery == "chmod" && failChmod.Load() {
				http.Error(rw, "transient chmod failure", http.StatusInternalServerError)
				return
			}
			backend.ServeHTTP(rw, r)
		}))
		t.Cleanup(server.Close)

		cl := newTestClient(server.URL)
		cl.SetSmallFileThresholdForTests(1 << 20)
		w, err := New(Options{Client: cl, Policy: PolicyCloseSync, Staging: ledger, WriteCache: cache})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = w.Stop(context.Background()) })
		term, err := core.New(cl, core.Options{})
		if err != nil {
			t.Fatal(err)
		}
		chain, err := fs.NewChain(w, term)
		if err != nil {
			t.Fatal(err)
		}

		if err := cache.PutWithBaseRevAndMode("/mode", []byte("v1"), 2, staging.PendingOverwrite, 1, 0o700, true); err != nil {
			t.Fatal(err)
		}
		meta, _ := cache.GetMeta("/mode")

		h := &bufferingHandle{
			w:                       w,
			path:                    "/mode",
			flags:                   uint32(syscall.O_RDWR),
			landed:                  true,
			baseRev:                 1,
			baseSize:                2,
			stagedCacheGen:          meta.PutGen(),
			supersededPendingGen:    meta.PutGen(),
			supersededPendingSource: pendingGenCache,
		}
		w.track(h)
		if err := h.Write(context.Background(), 0, []byte("v2-body")); err != nil {
			t.Fatal(err)
		}
		if err := h.commitInline(context.Background()); err == nil {
			t.Fatal("expected ChmodCtx 500 failure")
		}

		// Uploader consumes PendingChmod(0700) and retires wbCache, then a clean
		// pathname chmod(0644) updates the remote mode to 0644.
		failChmod.Store(false)
		if err := w.uploader.UploadSync(context.Background(), "/mode"); err != nil {
			t.Fatalf("uploader UploadSync failed: %v", err)
		}
		if _, err := chain.Dispatch(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/mode", HasMode: true, Mode: 0o644}); err != nil {
			t.Fatalf("pathname chmod(0644) failed: %v", err)
		}

		// Subsequent handle Flush/Sync must NOT overwrite 0644 with stale 0700.
		if err := h.Flush(context.Background()); err != nil {
			t.Fatalf("Flush after uploader retirement failed: %v", err)
		}
		if err := h.Sync(context.Background()); err != nil {
			t.Fatalf("Sync after uploader retirement failed: %v", err)
		}
		node, nok := backend.Node("/mode")
		if !nok || node.Mode&0o777 != 0o644 {
			t.Fatalf("remote mode after handle retry = %+v (ok=%v), want 0644", node, nok)
		}
	})

	t.Run("recovering-pending-conflict-transitions-to-pending-chmod-and-retires", func(t *testing.T) {
		ledger, err := staging.NewStagingWithQuota(t.TempDir(), 0, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(ledger.Close)
		cache, err := staging.NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}

		backend := testbackend.NewBackend()
		backend.Seed("/conflict", []byte("v0"))
		var failChmod atomic.Bool
		failChmod.Store(true)

		server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && r.URL.RawQuery == "chmod" && failChmod.Load() {
				http.Error(rw, "transient chmod failure", http.StatusInternalServerError)
				return
			}
			backend.ServeHTTP(rw, r)
		}))
		t.Cleanup(server.Close)

		cl := newTestClient(server.URL)
		cl.SetSmallFileThresholdForTests(1 << 20)
		w, err := New(Options{Client: cl, Policy: PolicyCloseSync, Staging: ledger, WriteCache: cache})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = w.Stop(context.Background()) })

		if err := cache.PutWithBaseRevAndMode("/conflict", []byte("conflicted-v1"), 13, staging.PendingConflict, 1, 0o700, true); err != nil {
			t.Fatal(err)
		}
		conflictMeta, _ := cache.GetMeta("/conflict")

		h := &bufferingHandle{
			w:                       w,
			path:                    "/conflict",
			flags:                   uint32(syscall.O_RDWR),
			landed:                  true,
			baseRev:                 1,
			baseSize:                13,
			stagedCacheGen:          conflictMeta.PutGen(),
			supersededPendingGen:    conflictMeta.PutGen(),
			supersededPendingSource: pendingGenCache,
		}
		w.track(h)
		if err := h.Write(context.Background(), 0, []byte("recovered-v2-full")); err != nil {
			t.Fatal(err)
		}

		if err := h.commitInline(context.Background()); err == nil {
			t.Fatal("expected ChmodCtx 500 failure after recovering PUT")
		}
		afterPut, ok := cache.GetMeta("/conflict")
		if !ok || afterPut.Kind != staging.PendingChmod || afterPut.Mode != 0o700 {
			t.Fatalf("wbCache after recovering PUT + ChmodCtx 500 = %+v (ok=%v), want PendingChmod 0700", afterPut, ok)
		}

		failChmod.Store(false)
		if err := h.Flush(context.Background()); err != nil {
			t.Fatalf("retry Flush after recovering PendingConflict failed: %v", err)
		}
		if cache.HasMeta("/conflict") {
			t.Fatal("wbCache entry should be retired after retry Flush succeeded")
		}
		node, nok := backend.Node("/conflict")
		if !nok || string(node.Data) != "recovered-v2-full" || node.Mode&0o777 != 0o700 {
			t.Fatalf("remote node = %+v (ok=%v), want recovered-v2-full mode 0700", node, nok)
		}
	})
}

func TestPostCommitModeContextCancellationAndRetargetSafety(t *testing.T) {
	for _, lockKind := range []string{"uploader-gate", "path-lock"} {
		t.Run("retry-flush-respects-ctx-on-"+lockKind, func(t *testing.T) {
			backend := testbackend.NewBackend()
			backend.Seed("/f", []byte("new"))
			server := httptest.NewServer(backend)
			t.Cleanup(server.Close)

			cache, err := staging.NewWriteBackCache(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			if err := cache.PutWithBaseRevAndMode("/f", []byte("old"), 3, staging.PendingOverwrite, 1, 0o700, true); err != nil {
				t.Fatal(err)
			}
			m, _ := cache.GetMeta("/f")
			if ok, _, _, _, merr := cache.MarkChmodPendingIfPutGeneration("/f", m.PutGen(), m.Generation, 3, 0o700, true, m.ModeGeneration); merr != nil || !ok {
				t.Fatalf("MarkChmodPendingIfPutGeneration = %v, %v", ok, merr)
			}

			cl := newTestClient(server.URL)
			w, err := New(Options{Client: cl, Policy: PolicyCloseSync, WriteCache: cache})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = w.Stop(context.Background()) })

			h := &bufferingHandle{
				w:              w,
				path:           "/f",
				flags:          uint32(syscall.O_RDWR),
				landed:         true,
				stagedToCache:  true,
				stagedCacheGen: m.PutGen(),
			}
			w.track(h)

			var releaseHeld func()
			if lockKind == "uploader-gate" {
				releaseHeld = w.uploader.acquirePath("/f")
			} else {
				releaseHeld = w.pathLocks.lock("/f")
			}
			released := false
			t.Cleanup(func() {
				if !released {
					releaseHeld()
				}
			})

			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			done := make(chan error, 1)
			go func() {
				done <- h.Flush(ctx)
			}()
			select {
			case ferr := <-done:
				if ferr == nil {
					t.Fatal("expected canceled Flush to return non-nil error")
				}
			case <-time.After(200 * time.Millisecond):
				t.Fatalf("canceled Flush blocked on held %s", lockKind)
			}

			// Obligation must remain intact after canceled foreground wait.
			if !cache.HasMeta("/f") {
				t.Fatal("wbCache PendingChmod was prematurely dropped on canceled Flush")
			}
			releaseHeld()
			released = true

			if err := h.Flush(context.Background()); err != nil {
				t.Fatalf("follow-up Flush after releasing %s failed: %v", lockKind, err)
			}
			node, nok := backend.Node("/f")
			if !nok || node.Mode&0o777 != 0o700 {
				t.Fatalf("remote node after retry = %+v (ok=%v), want mode 0700", node, nok)
			}
			if cache.HasMeta("/f") {
				t.Fatal("wbCache PendingChmod not retired after successful retry")
			}
		})
	}

	t.Run("initial-commitInline-ctx-canceled-at-lock-wait-cleans-stale-cache-and-arms-retry", func(t *testing.T) {
		backend := testbackend.NewBackend()
		backend.Seed("/f", []byte("v0"))
		server := httptest.NewServer(backend)
		t.Cleanup(server.Close)

		cache, err := staging.NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		if err := cache.PutWithBaseRevAndMode("/f", []byte("v1"), 2, staging.PendingOverwrite, 1, 0o700, true); err != nil {
			t.Fatal(err)
		}
		meta, _ := cache.GetMeta("/f")

		cl := newTestClient(server.URL)
		cl.SetSmallFileThresholdForTests(1 << 20)
		w, err := New(Options{Client: cl, Policy: PolicyCloseSync, WriteCache: cache, InterruptibleCommits: true})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = w.Stop(context.Background()) })

		reachedLockWait := make(chan struct{})
		var gateOnce sync.Once
		gateHook := func(gate string) {
			if gate == "chmod:afterUploaderLock" {
				gateOnce.Do(func() { close(reachedLockWait) })
			}
		}
		w.testGateHook.Store(&gateHook)
		t.Cleanup(func() { w.testGateHook.Store(nil) })

		h := &bufferingHandle{
			w:                       w,
			path:                    "/f",
			flags:                   uint32(syscall.O_RDWR),
			landed:                  true,
			baseRev:                 1,
			baseSize:                2,
			stagedCacheGen:          meta.PutGen(),
			supersededPendingGen:    meta.PutGen(),
			supersededPendingSource: pendingGenCache,
		}
		w.track(h)
		const want = "v2-after-cancel!"
		if err := h.Write(context.Background(), 0, []byte(want)); err != nil {
			t.Fatal(err)
		}

		// Hold pathLocks("/f") so PUT succeeds (PUT does not hold pathLocks)
		// and reconcilePostCommitMode blocks at lockChmodTarget until ctx cancels.
		heldUnlock := w.pathLocks.lock("/f")
		heldReleased := false
		t.Cleanup(func() {
			if !heldReleased {
				heldUnlock()
			}
		})

		ctx, cancel := context.WithCancel(context.Background())
		commitErrCh := make(chan error, 1)
		go func() {
			commitErrCh <- h.commitInline(ctx)
		}()
		select {
		case <-reachedLockWait:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for reconcilePostCommitMode lock wait")
		}
		cancel()

		select {
		case cerr := <-commitErrCh:
			if cerr == nil {
				t.Fatal("expected commitInline to fail when ctx canceled before ChmodCtx")
			}
		case <-time.After(200 * time.Millisecond):
			t.Fatal("commitInline blocked on pathLocks despite canceled ctx")
		}

		// While w.pathLocks("/f") is held by another caller, wbCache must NOT
		// be mutated without holding lockBoundChmodTarget.
		whileHeld, ok := cache.GetMeta("/f")
		if !ok || whileHeld.Kind != staging.PendingOverwrite {
			t.Fatalf("wbCache mutated without pathLocks = %+v (ok=%v), want untouched PendingOverwrite", whileHeld, ok)
		}

		heldUnlock()
		heldReleased = true

		if err := h.Flush(context.Background()); err != nil {
			t.Fatalf("retry Flush failed: %v", err)
		}
		node, nok := backend.Node("/f")
		if !nok || string(node.Data) != want || node.Mode&0o777 != 0o700 {
			t.Fatalf("remote node = %+v (ok=%v), want %q mode 0700", node, nok, want)
		}
		if cache.HasMeta("/f") {
			t.Fatal("wbCache entry not retired after detached post-commit reconciliation + Flush")
		}
	})

	t.Run("retargeted-handle-chmod-failure-does-not-mutate-old-commitPath-cache", func(t *testing.T) {
		backend := testbackend.NewBackend()
		backend.Seed("/old", []byte("v0"))
		backend.Seed("/moved", []byte("v2"))
		var failChmod atomic.Bool
		failChmod.Store(true)
		putDone := make(chan struct{})
		allowAfterPut := make(chan struct{})
		var putOnce sync.Once

		server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && r.URL.RawQuery == "chmod" && failChmod.Load() {
				http.Error(rw, "transient chmod failure", http.StatusInternalServerError)
				return
			}
			backend.ServeHTTP(rw, r)
			if r.Method == http.MethodPut {
				putOnce.Do(func() {
					close(putDone)
					<-allowAfterPut
				})
			}
		}))
		t.Cleanup(server.Close)
		t.Cleanup(func() {
			select {
			case <-allowAfterPut:
			default:
				close(allowAfterPut)
			}
		})

		cache, err := staging.NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		if err := cache.PutWithBaseRevAndMode("/old", []byte("v1"), 2, staging.PendingOverwrite, 1, 0o640, true); err != nil {
			t.Fatal(err)
		}
		origMeta, _ := cache.GetMeta("/old")

		cl := newTestClient(server.URL)
		cl.SetSmallFileThresholdForTests(1 << 20)
		w, err := New(Options{Client: cl, Policy: PolicyCloseSync, WriteCache: cache})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = w.Stop(context.Background()) })

		h := &bufferingHandle{
			w:                       w,
			path:                    "/old",
			flags:                   uint32(syscall.O_RDWR),
			landed:                  true,
			baseRev:                 1,
			baseSize:                2,
			pendingMode:             0o755,
			hasPendingMode:          true,
			modeSeq:                 1,
			stagedCacheGen:          origMeta.PutGen(),
			supersededPendingGen:    origMeta.PutGen(),
			supersededPendingSource: pendingGenCache,
		}
		w.track(h)
		if err := h.Write(context.Background(), 0, []byte("v2")); err != nil {
			t.Fatal(err)
		}

		commitErrCh := make(chan error, 1)
		go func() {
			commitErrCh <- h.commitInline(context.Background())
		}()
		select {
		case <-putDone:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for PUT")
		}

		// Simulate h being retargeted to /moved while a replacement PendingNew is
		// staged at /old under /old's path lock before reconcilePostCommitMode runs.
		h.mu.Lock()
		h.path = "/moved"
		h.mu.Unlock()
		if err := cache.PutWithBaseRevAndMode("/old", []byte("replacement"), 11, staging.PendingNew, 0, 0o600, true); err != nil {
			t.Fatal(err)
		}
		oldLockUnlock := w.pathLocks.lock("/old")
		defer oldLockUnlock()
		close(allowAfterPut)

		select {
		case cerr := <-commitErrCh:
			if cerr == nil {
				t.Fatal("expected ChmodCtx 500 failure on /moved")
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for commitInline")
		}

		// /old's wbCache entry MUST remain PendingNew ("replacement") — never
		// mutated or deleted without holding /old's path lock!
		stillOld, ok := cache.GetMeta("/old")
		if !ok || stillOld.Kind != staging.PendingNew || stillOld.Mode != 0o600 {
			t.Fatalf("/old wbCache mutated across retarget = %+v (ok=%v), want PendingNew 0600", stillOld, ok)
		}
		if gotOldData, ok := cache.Get("/old"); !ok || string(gotOldData) != "replacement" {
			t.Fatalf("/old wbCache payload = %q (ok=%v), want replacement", string(gotOldData), ok)
		}

		failChmod.Store(false)
		if err := h.Flush(context.Background()); err != nil {
			t.Fatalf("retry Flush on /moved failed: %v", err)
		}
		movedNode, mok := backend.Node("/moved")
		if !mok || movedNode.Mode&0o777 != 0o755 {
			t.Fatalf("remote /moved = %+v (ok=%v), want mode 0755", movedNode, mok)
		}
	})

	t.Run("default-non-interruptible-initial-commitInline-with-pending-mode-detaches-from-canceled-caller", func(t *testing.T) {
		backend := testbackend.NewBackend()
		backend.Seed("/f", []byte("v0"))
		server := httptest.NewServer(backend)
		t.Cleanup(server.Close)

		cache, err := staging.NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		if err := cache.PutWithBaseRevAndMode("/f", []byte("v1"), 2, staging.PendingOverwrite, 1, 0o755, true); err != nil {
			t.Fatal(err)
		}
		meta, _ := cache.GetMeta("/f")

		cl := newTestClient(server.URL)
		cl.SetSmallFileThresholdForTests(1 << 20)
		w, err := New(Options{Client: cl, Policy: PolicyCloseSync, WriteCache: cache})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = w.Stop(context.Background()) })

		h := &bufferingHandle{
			w:                       w,
			path:                    "/f",
			flags:                   uint32(syscall.O_RDWR),
			landed:                  true,
			baseRev:                 1,
			baseSize:                2,
			stagedCacheGen:          meta.PutGen(),
			supersededPendingGen:    meta.PutGen(),
			supersededPendingSource: pendingGenCache,
		}
		w.track(h)
		const want = "durable-with-mode"
		if err := h.Write(context.Background(), 0, []byte(want)); err != nil {
			t.Fatal(err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := h.commitInline(ctx); err != nil {
			t.Fatalf("default non-interruptible commitInline failed with canceled caller: %v", err)
		}
		node, ok := backend.Node("/f")
		if !ok || string(node.Data) != want || node.Mode&0o777 != 0o755 {
			t.Fatalf("remote /f = %+v (ok=%v), want %q mode 0755", node, ok, want)
		}
		if cache.HasMeta("/f") {
			t.Fatal("wbCache entry should be retired after detached non-interruptible commit")
		}
	})

	t.Run("commit-queue-reconciles-newer-mode-generation-after-batch-mode-snapshot", func(t *testing.T) {
		backend := testbackend.NewBackend()
		backend.Seed("/q", []byte("seed"))
		server := httptest.NewServer(backend)
		t.Cleanup(server.Close)

		ledger, err := staging.NewStagingWithQuota(t.TempDir(), 0, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(ledger.Close)

		if err := ledger.Shadow.WriteFull("/q", []byte("queued"), 1); err != nil {
			t.Fatal(err)
		}
		putGen, err := ledger.Pending.PutWithBaseRevAndMode("/q", 6, staging.PendingOverwrite, 1, 0o600, true)
		if err != nil {
			t.Fatal(err)
		}
		beforeMeta, _ := ledger.Pending.GetMeta("/q")

		// Simulate a concurrent UpdateModeIfPutGeneration landing after BatchWrite
		// already captured beforeMeta.ModeGeneration (0600 -> 0644).
		updated, err := ledger.Pending.UpdateModeIfPutGeneration("/q", putGen, 0o644)
		if err != nil || !updated {
			t.Fatalf("UpdateModeIfPutGeneration = (%v, %v), want (true, nil)", updated, err)
		}

		cl := newTestClient(server.URL)
		if err := cl.ChmodCtx(context.Background(), "/q", 0o600); err != nil {
			t.Fatal(err)
		}
		cq := NewCommitQueue(cl, ledger.Shadow, ledger.Pending, ledger.Journal, 1, 8)
		t.Cleanup(cq.DrainAll)

		entry := &CommitEntry{
			Path:            "/q",
			BaseRev:         1,
			Size:            6,
			Kind:            staging.PendingOverwrite,
			Mode:            0o600,
			HasMode:         true,
			PendingIndexGen: putGen,
		}
		if err := cq.onCommitSuccessWithAppliedModeGen(entry, 1, 2, true, beforeMeta.ModeGeneration); err != nil {
			t.Fatalf("onCommitSuccessWithAppliedModeGen failed: %v", err)
		}
		node, ok := backend.Node("/q")
		if !ok || node.Mode&0o777 != 0o644 {
			t.Fatalf("remote /q mode = %04o (ok=%v), want 0644", node.Mode&0o777, ok)
		}
		if ledger.Pending.HasPending("/q") {
			t.Fatal("expected /q pending index retired after commit success")
		}
	})
}

func TestRenamePendingRebindsLiveHandleCacheGenAndRetriesPendingChmod(t *testing.T) {
	cache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	backend := testbackend.NewBackend()
	backend.Seed("/dir/child", []byte("v1"))

	var failChmod atomic.Bool
	failChmod.Store(true)
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.RawQuery == "chmod" && failChmod.Load() {
			http.Error(rw, "chmod 503", http.StatusServiceUnavailable)
			return
		}
		backend.ServeHTTP(rw, r)
	}))
	t.Cleanup(server.Close)

	cl := newTestClient(server.URL)
	cl.SetSmallFileThresholdForTests(1 << 20)
	w, err := New(Options{Client: cl, Policy: PolicyCloseSync, WriteCache: cache})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Stop(context.Background()) })

	h := &bufferingHandle{
		w:              w,
		path:           "/dir/child",
		flags:          uint32(syscall.O_RDWR),
		landed:         true,
		baseRev:        1,
		baseSize:       2,
		pendingMode:    0o700,
		hasPendingMode: true,
	}
	w.track(h)
	if err := h.Write(context.Background(), 0, []byte("v2-data")); err != nil {
		t.Fatal(err)
	}
	if err := h.commitInline(context.Background()); err == nil {
		t.Fatal("expected initial commitInline chmod 503")
	}

	oldMeta, ok := cache.GetMeta("/dir/child")
	if !ok || oldMeta.Kind != staging.PendingChmod {
		t.Fatalf("expected PendingChmod at /dir/child, got %+v (ok=%v)", oldMeta, ok)
	}
	oldPutGen := oldMeta.PutGen()
	h.mu.Lock()
	h.supersededPendingGen = oldPutGen
	h.supersededPendingSource = pendingGenCache
	h.cacheLineageGen = oldPutGen
	h.cacheAncestorGens = []uint64{oldPutGen}
	h.mu.Unlock()

	// Move remote file and simulate RenamePending + retarget + rebindMovedCacheGen
	// (matching OpUnlink survivor / OpRename descendant handoff).
	if err := cl.RenameCtx(context.Background(), "/dir/child", "/dir2/child"); err != nil {
		t.Fatal(err)
	}
	w.retarget("/dir/child", "/dir2/child")
	if !cache.RenamePending("/dir/child", "/dir2/child") {
		t.Fatal("RenamePending(/dir/child -> /dir2/child) returned false")
	}
	newMeta, ok := cache.GetMeta("/dir2/child")
	if !ok || newMeta.PutGen() == oldPutGen {
		t.Fatalf("newMeta = %+v (ok=%v), want new PutGen != %d", newMeta, ok, oldPutGen)
	}
	w.rebindMovedCacheGen("/dir2/child", oldPutGen, newMeta.PutGen())

	h.mu.Lock()
	reboundOK := h.stagedCacheGen == newMeta.PutGen() &&
		h.supersededPendingGen == newMeta.PutGen() &&
		h.cacheLineageGen == newMeta.PutGen() &&
		len(h.cacheAncestorGens) == 1 && h.cacheAncestorGens[0] == newMeta.PutGen()
	h.mu.Unlock()
	if !reboundOK {
		t.Fatalf("rebindMovedCacheGen did not update all cache generation fields on h")
	}

	failChmod.Store(false)
	if err := h.Flush(context.Background()); err != nil {
		t.Fatalf("Flush retry after RenamePending failed: %v", err)
	}
	if cache.HasMeta("/dir2/child") {
		t.Fatal("expected /dir2/child PendingChmod to be retired after Flush retry")
	}
	node, nok := backend.Node("/dir2/child")
	if !nok || node.Mode&0o777 != 0o700 {
		t.Fatalf("remote /dir2/child = %+v (ok=%v), want mode 0700", node, nok)
	}
}

func TestCoOpenExistingFileHandlesPropagateChmodAndInheritPendingChmod(t *testing.T) {
	cache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	backend := testbackend.NewBackend()
	backend.Seed("/co", []byte("v1"))
	server := httptest.NewServer(backend)
	t.Cleanup(server.Close)

	cl := newTestClient(server.URL)
	cl.SetSmallFileThresholdForTests(1 << 20)
	w, err := New(Options{Client: cl, Policy: PolicyWriteBack, WriteCache: cache})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Stop(context.Background()) })

	// Clean reader hClean registered BEFORE dirty writer hDirty (both objGen == 0).
	// chmodHandleFor must select hDirty, and pathname chmod(0750) must propagate
	// across liveByPath to a second dirty writer hDirty2 as well!
	hClean := &bufferingHandle{w: w, path: "/co", flags: uint32(syscall.O_RDONLY), landed: true, baseRev: 1, baseSize: 2}
	hDirty := &bufferingHandle{w: w, path: "/co", flags: uint32(syscall.O_RDWR), landed: true, baseRev: 1, baseSize: 2}
	hDirty2 := &bufferingHandle{w: w, path: "/co", flags: uint32(syscall.O_RDWR), landed: true, baseRev: 1, baseSize: 2, pendingMode: 0o600, hasPendingMode: true}
	w.track(hClean)
	w.track(hDirty)
	w.track(hDirty2)
	if err := hDirty.Write(context.Background(), 0, []byte("dirty-a")); err != nil {
		t.Fatal(err)
	}
	if err := hDirty2.Write(context.Background(), 0, []byte("dirty-b")); err != nil {
		t.Fatal(err)
	}

	if picked := w.chmodHandleFor("/co"); picked == hClean {
		t.Fatal("chmodHandleFor selected clean reader over uncommitted dirty writer")
	}

	if _, err := w.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/co", HasMode: true, Mode: 0o750}, func(context.Context, *fs.Op) (fs.Result, error) {
		t.Fatal("pathname chmod with dirty writer should defer locally, not call next")
		return fs.Result{}, nil
	}); err != nil {
		t.Fatalf("pathname chmod failed: %v", err)
	}

	for name, cand := range map[string]*bufferingHandle{"hDirty": hDirty, "hDirty2": hDirty2} {
		cand.mu.Lock()
		gotMode, gotHas := cand.pendingMode, cand.hasPendingMode
		cand.mu.Unlock()
		if !gotHas || gotMode != 0o750 {
			t.Fatalf("%s pendingMode = (%04o, %v), want (0750, true)", name, gotMode, gotHas)
		}
	}

	// Also verify stagingModeLocked inherits non-terminal PendingChmod when a
	// sibling handle without its own fchmod stages a new write to wbCache.
	backend.Seed("/pending-inherit", []byte("v1"))
	if _, _, err := cache.InstallPendingChmod("/pending-inherit", 2, 0o711, 0); err != nil {
		t.Fatal(err)
	}
	hSibling := &bufferingHandle{w: w, path: "/pending-inherit", flags: uint32(syscall.O_RDWR), landed: true, baseRev: 1, baseSize: 2}
	w.track(hSibling)
	if err := hSibling.Write(context.Background(), 0, []byte("sibling-v2")); err != nil {
		t.Fatal(err)
	}
	if _, err := hSibling.stageToWriteCache(context.Background(), stageFullDurable); err != nil {
		t.Fatalf("stageToWriteCache failed: %v", err)
	}
	stagedMeta, ok := cache.GetMeta("/pending-inherit")
	if !ok || !stagedMeta.HasMode || stagedMeta.Mode != 0o711 {
		t.Fatalf("stagedMeta over PendingChmod = %+v (ok=%v), want HasMode=true Mode=0711", stagedMeta, ok)
	}
}

func TestMigratedPathnameChmodRechecksUnlinkedIdentityWhileFchmodApplies(t *testing.T) {
	ledger, err := staging.NewStagingWithQuota(t.TempDir(), 0, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ledger.Close)
	w, h := chmodTestHandle(t, ledger)
	h.isNew = false
	h.landed = true
	h.extent = &noopExtentHandle{}
	cl, remote := chmodCommitClient(t)
	w.opts.Client = cl

	h.modeMu.Lock()
	locked := true
	t.Cleanup(func() {
		if locked {
			h.modeMu.Unlock()
		}
	})

	done := make(chan error, 1)
	go func() {
		_, err := w.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/mode", HasMode: true, Mode: 0o600}, func(ctx context.Context, op *fs.Op) (fs.Result, error) {
			return fs.Result{}, cl.ChmodCtx(ctx, op.Path, op.Mode)
		})
		done <- err
	}()

	deadline := time.Now().Add(3 * time.Second)
	for {
		h.mu.Lock()
		passed := h.modeSeq == 1
		h.mu.Unlock()
		if passed {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("first identity check did not complete")
		}
		runtime.Gosched()
	}

	if _, err := w.markUnlinkedSnapshotCtx(context.Background(), "/mode", false); err != nil {
		t.Fatal(err)
	}
	h.modeMu.Unlock()
	locked = false

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("pathname chmod failed: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("pathname chmod blocked")
	}
	if remote.Load() != 0o600 {
		t.Fatalf("pathname chmod after concurrent unlink did not reach replacement file: got %04o, want 0600", remote.Load())
	}

	// Anonymous fchmod (op.Handle = h) on the unlinked migrated descriptor must
	// still succeed locally without mutating the replacement remote file.
	if _, err := w.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/mode", Handle: h, HasMode: true, Mode: 0o755}, func(context.Context, *fs.Op) (fs.Result, error) {
		t.Fatal("anonymous fchmod must not fall through to replacement path")
		return fs.Result{}, nil
	}); err != nil {
		t.Fatalf("anonymous fchmod failed: %v", err)
	}
	if remote.Load() != 0o600 {
		t.Fatalf("anonymous fchmod mutated replacement remote file: got %04o, want 0600", remote.Load())
	}
}
