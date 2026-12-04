package writeback

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/internal/testbackend"
	"github.com/mem9-ai/drive9/pkg/extensions/core"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
)

type trackingInnerHandle struct {
	released atomic.Bool
	reads    atomic.Int32
}

func (th *trackingInnerHandle) Read(_ context.Context, _ int64, dst []byte) (int, error) {
	th.reads.Add(1)
	if th.released.Load() {
		return 0, syscall.EBADF
	}
	for i := range dst {
		dst[i] = 'R'
	}
	return len(dst), nil
}

func (th *trackingInnerHandle) Write(_ context.Context, _ int64, data []byte) error {
	_ = data
	return nil
}

func (th *trackingInnerHandle) Flush(context.Context) error  { return nil }
func (th *trackingInnerHandle) Sync(context.Context) error   { return nil }
func (th *trackingInnerHandle) Release(context.Context) error {
	th.released.Store(true)
	return nil
}

func TestDetachedPostCommitDirtyModeReconcile(t *testing.T) {
	t.Run("settled-clean-chmod-followed-by-dirty-write-not-reverted", func(t *testing.T) {
		backend := testbackend.NewBackend()
		backend.Seed("/f", []byte("v0"))
		server := httptest.NewServer(backend)
		t.Cleanup(server.Close)

		cache, err := staging.NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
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
			w:              w,
			path:           "/f",
			flags:          uint32(syscall.O_RDWR),
			landed:         true,
			baseRev:        1,
			baseSize:       2,
			pendingMode:    0o000,
			hasPendingMode: true,
		}
		w.track(h)
		if err := h.Write(context.Background(), 0, []byte("v1")); err != nil {
			t.Fatal(err)
		}

		heldUnlock := w.pathLocks.lock("/f")
		heldReleased := false
		t.Cleanup(func() {
			if !heldReleased {
				heldUnlock()
			}
		})

		ctx, cancel := context.WithCancel(context.Background())
		h.inlineCommitMu.Lock()
		commitDone := make(chan error, 1)
		go func() { commitDone <- h.commitInline(ctx) }()
		<-reachedLockWait
		cancel()
		if cerr := <-commitDone; cerr == nil {
			h.inlineCommitMu.Unlock()
			t.Fatal("expected canceled commitInline error")
		}

		heldUnlock()
		heldReleased = true
		if _, err := w.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/f", Handle: h, HasMode: true, Mode: 0o755}, nil); err != nil {
			h.inlineCommitMu.Unlock()
			t.Fatal(err)
		}
		settled, ok := backend.Node("/f")
		if !ok || settled.Mode&0o777 != 0o755 {
			h.inlineCommitMu.Unlock()
			t.Fatalf("fixture: clean chmod did not settle remotely: %+v", settled)
		}

		if err := h.Write(context.Background(), 0, []byte("v2-uncommitted")); err != nil {
			h.inlineCommitMu.Unlock()
			t.Fatal(err)
		}
		h.inlineCommitMu.Unlock()
		if err := h.waitPostCommitReconcile(context.Background()); err != nil {
			t.Fatal(err)
		}

		node, ok := backend.Node("/f")
		if !ok || string(node.Data) != "v1" || node.Mode&0o777 != 0o755 {
			t.Fatalf("remote /f after v1 detached reconcile = %+v (ok=%v), want v1 mode 0755", node, ok)
		}
		h.mu.Lock()
		stillHas, stillMode := h.hasPendingMode, h.pendingMode
		h.mu.Unlock()
		if stillHas {
			t.Fatalf("already-settled mode re-armed on h: has=%v mode=%04o", stillHas, stillMode)
		}

		if err := h.Release(context.Background()); err != nil {
			t.Fatalf("v2 Release failed: %v", err)
		}
		node, ok = backend.Node("/f")
		if !ok || string(node.Data) != "v2-uncommitted" || node.Mode&0o777 != 0o755 {
			t.Fatalf("remote /f after v2 Release = %+v (ok=%v), want v2-uncommitted mode 0755", node, ok)
		}
	})

	t.Run("same-modeSeq-dirty-write-clears-pending-on-200-and-submits-uploader-on-503", func(t *testing.T) {
		for _, failChmodOnce := range []bool{false, true} {
			name := "200-ok"
			if failChmodOnce {
				name = "503-retry"
			}
			t.Run(name, func(t *testing.T) {
				backend := testbackend.NewBackend()
				backend.Seed("/f", []byte("v0"))
				var chmodCalls atomic.Int32
				var failChmod atomic.Bool
				server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
					if req.Method == http.MethodPost && req.URL.RawQuery == "chmod" {
						chmodCalls.Add(1)
						if failChmod.Load() {
							http.Error(rw, "transient chmod error", http.StatusServiceUnavailable)
							return
						}
					}
					backend.ServeHTTP(rw, req)
				}))
				t.Cleanup(server.Close)

				cache, err := staging.NewWriteBackCache(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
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
					w:              w,
					path:           "/f",
					flags:          uint32(syscall.O_RDWR),
					landed:         true,
					baseRev:        1,
					baseSize:       2,
					modeSeq:        1,
					pendingMode:    0o750,
					hasPendingMode: true,
				}
				w.track(h)
				if err := h.Write(context.Background(), 0, []byte("v1")); err != nil {
					t.Fatal(err)
				}

				heldUnlock := w.pathLocks.lock("/f")
				ctx, cancel := context.WithCancel(context.Background())
				h.inlineCommitMu.Lock()
				commitDone := make(chan error, 1)
				go func() { commitDone <- h.commitInline(ctx) }()
				<-reachedLockWait
				cancel()
				if cerr := <-commitDone; cerr == nil {
					heldUnlock()
					h.inlineCommitMu.Unlock()
					t.Fatal("expected canceled commitInline error")
				}

				// Dirty h without changing modeSeq before the detached worker runs.
				if err := h.Write(context.Background(), 0, []byte("v2")); err != nil {
					heldUnlock()
					h.inlineCommitMu.Unlock()
					t.Fatal(err)
				}
				if failChmodOnce {
					failChmod.Store(true)
				}
				heldUnlock()
				h.inlineCommitMu.Unlock()

				if err := h.waitPostCommitReconcile(context.Background()); err != nil {
					t.Fatal(err)
				}
				if failChmodOnce {
					failChmod.Store(false)
					h.mu.Lock()
					stagedFlag := h.stagedToCache
					h.mu.Unlock()
					if stagedFlag {
						t.Fatal("dirty handle must not arm stagedToCache on failed post-commit chmod")
					}
					// Do not call uploader.Submit here: reconcilePostCommitMode must have submitted on h.dirty.
					if err := w.uploader.WaitIdle(context.Background()); err != nil {
						t.Fatal(err)
					}
					node, ok := backend.Node("/f")
					if !ok || node.Mode&0o777 != 0o750 {
						t.Fatalf("uploader did not settle PendingChmod while h remained dirty: %+v", node)
					}
				} else {
					callsAfterDetached := chmodCalls.Load()
					if callsAfterDetached != 1 {
						t.Fatalf("chmodCalls after detached reconcile = %d, want 1", callsAfterDetached)
					}
					h.mu.Lock()
					stillHas := h.hasPendingMode
					h.mu.Unlock()
					if stillHas {
						t.Fatal("hasPendingMode was not cleared after same-modeSeq post-commit chmod succeeded")
					}
					if err := h.Release(context.Background()); err != nil {
						t.Fatal(err)
					}
					if got := chmodCalls.Load(); got != 1 {
						t.Fatalf("duplicate chmod sent on v2 Release: got %d total calls, want 1", got)
					}
				}
			})
		}
	})
}

func TestDeferredReleaseTeardownSkipsClosedSnapAndRetiresRenamedShadow(t *testing.T) {
	t.Run("unlink-skips-closed-handle-during-detached-post-commit", func(t *testing.T) {
		backend := testbackend.NewBackend()
		backend.Seed("/f", []byte("seed"))
		server := httptest.NewServer(backend)
		t.Cleanup(server.Close)

		cache, err := staging.NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		ledger, err := staging.NewStaging(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(ledger.Close)

		cl := newTestClient(server.URL)
		cl.SetSmallFileThresholdForTests(1 << 20)
		w, err := New(Options{Client: cl, Policy: PolicyCloseSync, WriteCache: cache, Staging: ledger, InterruptibleCommits: true})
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

		inner := &trackingInnerHandle{}
		h := &bufferingHandle{
			w:              w,
			path:           "/f",
			flags:          uint32(syscall.O_RDWR),
			inner:          inner,
			landed:         true,
			baseRev:        1,
			baseSize:       4,
			modeSeq:        1,
			pendingMode:    0o755,
			hasPendingMode: true,
		}
		w.track(h)

		// Hold inlineCommitMu so the detached post-commit worker stays active across Release.
		h.inlineCommitMu.Lock()
		h.scheduleDetachedPostCommitReconcile(4, postCommitModeSnap{
			commitPath:    "/f",
			commitMode:    0o755,
			hasCommitMode: true,
			origModeSeq:   1,
		})

		relCtx, cancelRel := context.WithCancel(context.Background())
		cancelRel()
		_ = h.Release(relCtx)

		h.mu.Lock()
		closedNow := h.closed
		activeNow := h.postCommitActive
		h.mu.Unlock()
		if !closedNow || activeNow == 0 {
			h.inlineCommitMu.Unlock()
			t.Fatalf("expected closed=true with active detached worker, got closed=%v active=%d", closedNow, activeNow)
		}
		if !inner.released.Load() {
			h.inlineCommitMu.Unlock()
			t.Fatal("expected h.inner to be released")
		}

		if werr := h.Write(context.Background(), 0, []byte("x")); fs.StatusOf(werr) != gofuse.Status(syscall.EBADF) {
			h.inlineCommitMu.Unlock()
			t.Fatalf("Write on closed handle = %v, want EBADF", werr)
		}
		if _, cerr := w.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/f", Handle: h, HasMode: true, Mode: 0o600}, nil); fs.StatusOf(cerr) != gofuse.Status(syscall.EBADF) {
			h.inlineCommitMu.Unlock()
			t.Fatalf("fchmod on closed handle = %v, want EBADF", cerr)
		}

		if _, uerr := chain.Dispatch(context.Background(), &fs.Op{Kind: fs.OpUnlink, Path: "/f"}); uerr != nil {
			h.inlineCommitMu.Unlock()
			t.Fatalf("OpUnlink(/f) failed: %v", uerr)
		}
		if gotReads := inner.reads.Load(); gotReads != 0 {
			h.inlineCommitMu.Unlock()
			t.Fatalf("OpUnlink read from already-released inner handle %d times", gotReads)
		}
		h.mu.Lock()
		leakedPendingFile := h.pendingFile != nil
		h.mu.Unlock()
		if leakedPendingFile {
			h.inlineCommitMu.Unlock()
			t.Fatal("OpUnlink allocated pendingFile on already-closed handle")
		}

		h.inlineCommitMu.Unlock()
		if err := w.waitPostCommitReconcile(context.Background()); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("deferred-retire-cleans-unlinked-shadow-at-retargeted-path", func(t *testing.T) {
		backend := testbackend.NewBackend()
		backend.Seed("/d1/f", []byte("payload"))
		server := httptest.NewServer(backend)
		t.Cleanup(server.Close)

		ledger, err := staging.NewStaging(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(ledger.Close)

		cl := newTestClient(server.URL)
		w, err := New(Options{Client: cl, Policy: PolicyCloseSync, Staging: ledger, InterruptibleCommits: true})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = w.Stop(context.Background()) })

		h := &bufferingHandle{
			w:        w,
			path:     "/d1/f",
			flags:    uint32(syscall.O_RDWR),
			landed:   true,
			baseRev:  1,
			baseSize: 7,
		}
		w.track(h)

		h.inlineCommitMu.Lock()
		h.scheduleDetachedPostCommitReconcile(7, postCommitModeSnap{commitPath: "/d1/f"})

		relCtx, cancelRel := context.WithCancel(context.Background())
		cancelRel()
		_ = h.Release(relCtx)

		// Retarget while h is still in liveSet awaiting detached post-commit completion.
		w.retarget("/d1", "/d2")
		if err := ledger.Shadow.WriteFull("/d2/f", []byte("payload"), 1); err != nil {
			h.inlineCommitMu.Unlock()
			t.Fatal(err)
		}
		gen := ledger.Shadow.ActiveGeneration("/d2/f")
		pin := ledger.Shadow.Pin("/d2/f")
		w.unlinkedMu.Lock()
		if w.unlinkedShadow == nil {
			w.unlinkedShadow = make(map[string]struct{})
		}
		if w.unlinkedShadowGen == nil {
			w.unlinkedShadowGen = make(map[string]staging.ContentGen)
		}
		if w.unlinkedShadowPin == nil {
			w.unlinkedShadowPin = make(map[string]staging.PinGen)
		}
		w.unlinkedShadow["/d2/f"] = struct{}{}
		w.unlinkedShadowGen["/d2/f"] = gen
		w.unlinkedShadowPin["/d2/f"] = pin
		w.unlinkedMu.Unlock()

		h.inlineCommitMu.Unlock()
		if err := w.waitPostCommitReconcile(context.Background()); err != nil {
			t.Fatal(err)
		}
		if w.unlinkedShadowServed("/d2/f") {
			t.Fatal("deferred retireFromRegistry failed to drop unlinked shadow at retargeted path /d2/f")
		}
	})
}

func TestPostCommitConflictRetirementAndRenamedCacheCleanup(t *testing.T) {
	t.Run("clean-handle-inline-recovery-preserves-ledger-conflict-mode-and-clears-terminal-failure", func(t *testing.T) {
		for _, failFirstChmod := range []bool{false, true} {
			name := "direct-200"
			if failFirstChmod {
				name = "via-pending-chmod-503"
			}
			t.Run(name, func(t *testing.T) {
				backend := testbackend.NewBackend()
				backend.Seed("/f", []byte("old"))
				var failChmod atomic.Bool
				server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
					if req.Method == http.MethodPost && req.URL.RawQuery == "chmod" {
						if failChmod.Load() {
							http.Error(rw, "chmod 503", http.StatusServiceUnavailable)
							return
						}
					}
					backend.ServeHTTP(rw, req)
				}))
				t.Cleanup(server.Close)

				cache, err := staging.NewWriteBackCache(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				ledger, err := staging.NewStaging(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(ledger.Close)

				cl := newTestClient(server.URL)
				cl.SetSmallFileThresholdForTests(1 << 20)
				w, err := New(Options{Client: cl, Policy: PolicyWriteSync, WriteCache: cache, Staging: ledger})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = w.Stop(context.Background()) })

				conflictBytes := []byte("conflicted-data")
				if err := ledger.Shadow.WriteFull("/f", conflictBytes, 1); err != nil {
					t.Fatal(err)
				}
				gen, err := ledger.Pending.PutWithBaseRevAndMode("/f", int64(len(conflictBytes)), staging.PendingOverwrite, 1, 0o750, true)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := ledger.Pending.MarkConflictIfGeneration("/f", gen); err != nil {
					t.Fatal(err)
				}
				w.queue.recordCommitTerminalFailure(&CommitEntry{Path: "/f"}, errors.New("conflict"))
				if w.queue.PathTerminalFailure("/f") == nil {
					t.Fatal("fixture: expected recorded terminal failure")
				}

				h := &bufferingHandle{
					w:        w,
					path:     "/f",
					flags:    uint32(syscall.O_RDWR),
					landed:   true,
					baseRev:  1,
					baseSize: int64(len(conflictBytes)),
				}
				w.track(h)
				defer func() { _ = h.Release(context.Background()) }()

				if failFirstChmod {
					failChmod.Store(true)
				}
				// Partial write materializes the conflict shadow via ensureBufferLocked (clean-mode handle).
				writeErr := h.Write(context.Background(), 0, []byte("RECOVERED"))
				if failFirstChmod {
					if writeErr == nil {
						t.Fatal("expected WriteSync error when first post-commit chmod fails with 503")
					}
					failChmod.Store(false)
					w.uploader.Submit("/f")
					if err := w.uploader.WaitIdle(context.Background()); err != nil {
						t.Fatal(err)
					}
				} else if writeErr != nil {
					t.Fatalf("recovering Write failed: %v", writeErr)
				}

				node, ok := backend.Node("/f")
				if !ok || string(node.Data) != "RECOVEREDd-data" || node.Mode&0o777 != 0o750 {
					t.Fatalf("remote /f = %+v (ok=%v), want RECOVEREDd-data mode 0750", node, ok)
				}
				if ledger.Pending.HasPending("/f") {
					t.Fatal("expected superseded PendingConflict in ledger.Pending to be retired")
				}
				if ferr := w.queue.PathTerminalFailure("/f"); ferr != nil {
					t.Fatalf("expected queue terminal failure on /f to be cleared, got %v", ferr)
				}
			})
		}
	})

	t.Run("parent-dir-rename-during-post-commit-chmod-updates-or-retires-moved-cache-entry", func(t *testing.T) {
		for _, failChmodOnce := range []bool{false, true} {
			name := "200-retires-moved-entry"
			if failChmodOnce {
				name = "503-converts-moved-entry-to-pending-chmod"
			}
			t.Run(name, func(t *testing.T) {
				backend := testbackend.NewBackend()
				backend.Seed("/d1/f", []byte("v0"))

				inChmod := make(chan struct{})
				releaseChmod := make(chan struct{})
				var hookOnce sync.Once
				var failChmod atomic.Bool
				server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
					if req.Method == http.MethodPost && req.URL.RawQuery == "chmod" {
						if failChmod.Load() {
							hookOnce.Do(func() {
								close(inChmod)
								<-releaseChmod
							})
							http.Error(rw, "chmod 503", http.StatusServiceUnavailable)
							return
						}
						backend.ServeHTTP(rw, req)
						hookOnce.Do(func() {
							close(inChmod)
							<-releaseChmod
						})
						return
					}
					backend.ServeHTTP(rw, req)
				}))
				t.Cleanup(server.Close)

				cache, err := staging.NewWriteBackCache(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				cl := newTestClient(server.URL)
				cl.SetSmallFileThresholdForTests(1 << 20)
				w, err := New(Options{Client: cl, Policy: PolicyCloseSync, WriteCache: cache})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = w.Stop(context.Background()) })

				oldGen, _, err := cache.PutWithBaseRevAndModeAndLineageTimingsCacheLineage(
					"/d1/f", []byte("staged"), 6, staging.PendingOverwrite, 1, 0o700, true, "", "", false, 0, nil,
				)
				if err != nil {
					t.Fatal(err)
				}
				h := &bufferingHandle{
					w:                       w,
					path:                    "/d1/f",
					flags:                   uint32(syscall.O_RDWR),
					landed:                  true,
					baseRev:                 1,
					baseSize:                6,
					stagedToCache:           true,
					stagedCacheGen:          oldGen,
					supersededPendingGen:    oldGen,
					supersededPendingSource: pendingGenCache,
					cacheLineageGen:         oldGen,
					cacheAncestorGens:       []uint64{oldGen},
					modeSeq:                 1,
					pendingMode:             0o755,
					hasPendingMode:          true,
				}
				w.track(h)
				if err := h.Write(context.Background(), 0, []byte("v1-inline")); err != nil {
					t.Fatal(err)
				}
				if failChmodOnce {
					failChmod.Store(true)
				}

				h.inlineCommitMu.Lock()
				commitDone := make(chan error, 1)
				go func() {
					defer h.inlineCommitMu.Unlock()
					commitDone <- h.commitInline(context.Background())
				}()

				<-inChmod
				if rerr := cl.RenameCtx(context.Background(), "/d1/f", "/d2/f"); rerr != nil {
					close(releaseChmod)
					t.Fatalf("RenameCtx(/d1/f -> /d2/f) failed: %v", rerr)
				}
				w.retarget("/d1", "/d2")
				if !cache.RenamePending("/d1/f", "/d2/f") {
					close(releaseChmod)
					t.Fatal("RenamePending(/d1/f -> /d2/f) returned false")
				}
				newMeta, ok := cache.GetMeta("/d2/f")
				if !ok || newMeta == nil {
					close(releaseChmod)
					t.Fatal("missing moved wbCache entry at /d2/f")
				}
				w.rebindMovedCacheGen("/d2/f", oldGen, newMeta.PutGen())
				close(releaseChmod)

				cerr := <-commitDone
				if failChmodOnce {
					if cerr == nil {
						t.Fatal("expected error when post-commit chmod failed with 503")
					}
					failChmod.Store(false)
					meta, ok := cache.GetMeta("/d2/f")
					if !ok || meta == nil || meta.Kind != staging.PendingChmod || !meta.HasMode || meta.Mode&0o777 != 0o755 {
						t.Fatalf("expected moved wbCache entry at /d2/f to convert to PendingChmod(0755), got %+v (ok=%v)", meta, ok)
					}
					w.uploader.Submit("/d2/f")
					if err := w.uploader.WaitIdle(context.Background()); err != nil {
						t.Fatal(err)
					}
				} else if cerr != nil {
					t.Fatalf("commitInline failed: %v", cerr)
				}

				if cache.HasMeta("/d2/f") || cache.HasMeta("/d1/f") {
					t.Fatalf("expected wbCache to be clean at both /d1/f and /d2/f, hasOld=%v hasNew=%v", cache.HasMeta("/d1/f"), cache.HasMeta("/d2/f"))
				}
				node, ok := backend.Node("/d2/f")
				if !ok || string(node.Data) != "v1-inline" || node.Mode&0o777 != 0o755 {
					t.Fatalf("remote /d2/f = %+v (ok=%v), want v1-inline mode 0755", node, ok)
				}
			})
		}
	})
}

func TestFlushStagedOwnerLandsBeforeTruncateRelease(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	backend := testbackend.NewBackend()
	backend.Seed("/f", []byte("start"))
	chain, wb := newReviewDrainStack(t, backend, nil)
	first := dispatchOpen(t, chain, "/f", uint32(syscall.O_RDWR))
	if err := first.Write(ctx, 0, []byte("first")); err != nil {
		t.Fatal(err)
	}
	if err := first.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if !wb.hasUnclosedStagedCacheOwner("/f") || wb.uploader.QueuedOrActive("/f") {
		t.Fatal("expected locally flushed open owner")
	}
	trunc := dispatchOpen(t, chain, "/f", uint32(syscall.O_WRONLY|syscall.O_TRUNC))
	if err := first.Release(ctx); err != nil {
		t.Fatal(err)
	}
	if err := wb.uploader.WaitIdle(ctx); err != nil {
		t.Fatal(err)
	}
	old, ok := backend.Node("/f")
	if !ok || string(old.Data) != "first" {
		t.Fatalf("first image not landed: %+v", old)
	}
	if err := trunc.Release(ctx); err != nil {
		t.Fatal(err)
	}
	drainErr := wb.Drain(ctx)
	node, _ := backend.Node("/f")
	if drainErr != nil || len(node.Data) != 0 {
		t.Fatalf("after first owner landed, truncate release and drain: data=%q err=%v", node.Data, drainErr)
	}
}

func TestComposeWriteOverFlushedZeroByteFile(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	backend := testbackend.NewBackend()
	backend.Seed("/f", []byte("stale"))
	chain, wb := newReviewDrainStack(t, backend, nil)
	first := dispatchOpen(t, chain, "/f", uint32(syscall.O_RDWR|syscall.O_TRUNC))
	if err := first.Write(ctx, 0, []byte("pending")); err != nil {
		t.Fatal(err)
	}
	if _, err := chain.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/f", Size: 0, HasSize: true, Handle: first}); err != nil {
		t.Fatal(err)
	}
	if _, err := chain.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/f", Handle: first, HasMode: true, Mode: 0o600}); err != nil {
		t.Fatal(err)
	}
	if err := first.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	meta, data, state, err := wb.wbCache.GetMetaAndViewState("/f")
	if err != nil || state != staging.StagedViewOK || meta == nil || meta.Size != 0 || !meta.HasMode || meta.Mode != 0o600 || len(data) != 0 {
		t.Fatalf("fixture not a mode-bearing zero-byte staged view: %+v %d %v %v", meta, len(data), state, err)
	}
	next := dispatchOpen(t, chain, "/f", uint32(syscall.O_RDWR))
	if err := next.Write(ctx, 0, []byte("X")); err != nil {
		t.Fatal(err)
	}
	if err := next.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	m, b, s, e := wb.wbCache.GetMetaAndViewState("/f")
	if e != nil || s != staging.StagedViewOK || string(b) != "X" || m == nil || !m.HasMode || m.Mode != 0o600 {
		t.Fatalf("after second flush: data=%q meta=%+v state=%v err=%v", b, m, s, e)
	}
}

func TestOpenDuringReleaseBeforeUploaderSubmission(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	backend := testbackend.NewBackend()
	backend.Seed("/f", []byte("start"))
	chain, wb := newReviewDrainStack(t, backend, nil)
	first := dispatchOpen(t, chain, "/f", uint32(syscall.O_RDWR))
	if err := first.Write(ctx, 0, []byte("first")); err != nil {
		t.Fatal(err)
	}
	if err := first.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if !wb.hasUnclosedStagedCacheOwner("/f") || wb.uploader.QueuedOrActive("/f") {
		t.Fatal("expected locally flushed open owner")
	}
	entered, resume := make(chan struct{}), make(chan struct{})
	var unblock sync.Once
	releaseGate := func() { unblock.Do(func() { close(resume) }) }
	defer releaseGate()
	hook := func(g string) {
		if g == "stage:pathLock" {
			select {
			case <-entered:
				return
			default:
				close(entered)
				<-resume
			}
		}
	}
	wb.testGateHook.Store(&hook)
	done := make(chan error, 1)
	go func() { done <- first.Release(ctx) }()
	select {
	case <-ctx.Done():
		t.Fatal("Release did not reach gate")
	case <-entered:
	}
	trunc := dispatchOpen(t, chain, "/f", uint32(syscall.O_WRONLY|syscall.O_TRUNC))
	wb.testGateHook.Store(nil)
	releaseGate()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := wb.uploader.WaitIdle(ctx); err != nil {
		t.Fatal(err)
	}
	old, ok := backend.Node("/f")
	if !ok || string(old.Data) != "first" {
		t.Fatalf("first image not landed: %+v", old)
	}
	if err := trunc.Release(ctx); err != nil {
		t.Fatal(err)
	}
	drainErr := wb.Drain(ctx)
	node, _ := backend.Node("/f")
	if drainErr != nil || len(node.Data) != 0 {
		t.Fatalf("after first owner landed, truncate release and drain: data=%q err=%v", node.Data, drainErr)
	}
}

func TestPendingChmodCompletionClearsObservedTerminalFailureSeq(t *testing.T) {
	for _, syncMode := range []bool{false, true} {
		name := "background-uploadOne"
		if syncMode {
			name = "sync-uploadSyncWithMetadata"
		}
		t.Run(name, func(t *testing.T) {
			backend := testbackend.NewBackend()
			backend.Seed("/f", []byte("landed"))
			server := httptest.NewServer(backend)
			t.Cleanup(server.Close)

			cache, err := staging.NewWriteBackCache(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			ledger, err := staging.NewStaging(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(ledger.Close)

			cl := newTestClient(server.URL)
			w, err := New(Options{Client: cl, Policy: PolicyWriteBack, WriteCache: cache, Staging: ledger})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = w.Stop(context.Background()) })

			w.queue.recordCommitTerminalFailure(&CommitEntry{Path: "/f"}, errors.New("prior terminal failure"))
			if w.queue.PathTerminalFailureSeq("/f") == 0 {
				t.Fatal("fixture: expected non-zero terminal failure seq")
			}
			if _, installed, err := cache.InstallPendingChmod("/f", 6, 0o751, 0); err != nil || !installed {
				t.Fatalf("InstallPendingChmod = (%v, %v)", installed, err)
			}

			if syncMode {
				if _, _, err := w.uploader.uploadSyncWithMetadata(context.Background(), "/f"); err != nil {
					t.Fatalf("uploadSyncWithMetadata failed: %v", err)
				}
			} else {
				w.uploader.Submit("/f")
				if err := w.uploader.WaitIdle(context.Background()); err != nil {
					t.Fatalf("WaitIdle failed: %v", err)
				}
			}

			if seq := w.queue.PathTerminalFailureSeq("/f"); seq != 0 {
				t.Fatalf("terminal failure seq after PendingChmod completion = %d, want 0", seq)
			}
			if ferr := w.queue.PathTerminalFailure("/f"); ferr != nil {
				t.Fatalf("PathTerminalFailure(/f) = %v, want nil", ferr)
			}
			node, ok := backend.Node("/f")
			if !ok || node.Mode&0o777 != 0o751 {
				t.Fatalf("remote /f = %+v (ok=%v), want mode 0751", node, ok)
			}
		})
	}
}
