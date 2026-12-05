package writeback

import (
	"context"
	"net/http"
	"net/http/httptest"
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

type staticAliasInodeTable struct {
	byPath    map[string]uint64
	byIno     map[uint64][]string
	epochByPn map[string]uint64
}

func (t *staticAliasInodeTable) Ino(path string) (uint64, bool) {
	ino, ok := t.byPath[path]
	return ino, ok
}

func (t *staticAliasInodeTable) Path(ino uint64) (string, bool) {
	list := t.byIno[ino]
	if len(list) == 0 {
		return "", false
	}
	return list[0], true
}

func (t *staticAliasInodeTable) Aliases(ino uint64) []string {
	return append([]string(nil), t.byIno[ino]...)
}

func (t *staticAliasInodeTable) Epoch(path string) uint64 {
	return t.epochByPn[path]
}

func (t *staticAliasInodeTable) NextEpoch(path string) uint64 {
	if t.epochByPn == nil {
		t.epochByPn = make(map[string]uint64)
	}
	t.epochByPn[path]++
	return t.epochByPn[path]
}

func TestStageToWriteCacheRetiresHandleModeAndPreservesPendingAttr(t *testing.T) {
	t.Run("close-sync-single-chmod-no-external-revert-and-forbidden-release", func(t *testing.T) {
		for _, forbidChmod := range []bool{false, true} {
			backend := testbackend.NewBackend()
			var chmodCalls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost && r.URL.RawQuery == "chmod" {
					chmodCalls.Add(1)
					if forbidChmod {
						http.Error(rw, "forbidden", http.StatusForbidden)
						return
					}
				}
				backend.ServeHTTP(rw, r)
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
			term, err := core.New(cl, core.Options{})
			if err != nil {
				t.Fatal(err)
			}
			next := func(ctx context.Context, op *fs.Op) (fs.Result, error) {
				return term.Do(ctx, op, nil)
			}

			res, err := w.Do(context.Background(), &fs.Op{
				Kind:  fs.OpCreate,
				Path:  "/cs-mode",
				Flags: uint32(syscall.O_CREAT | syscall.O_RDWR),
				Mode:  0o600,
			}, next)
			if err != nil {
				t.Fatal(err)
			}
			h := res.Handle
			if err := h.Write(context.Background(), 0, []byte("payload")); err != nil {
				t.Fatal(err)
			}
			if err := h.Flush(context.Background()); err != nil {
				t.Fatalf("Flush(forbid=%v) failed: %v", forbidChmod, err)
			}
			if got := chmodCalls.Load(); got != 1 {
				t.Fatalf("chmodCalls after Flush = %d, want 1", got)
			}

			if !forbidChmod {
				if err := cl.ChmodCtx(context.Background(), "/cs-mode", 0o755); err != nil {
					t.Fatal(err)
				}
				chmodCalls.Store(0)
				st, err := w.Do(context.Background(), &fs.Op{Kind: fs.OpGetAttr, Path: "/cs-mode"}, next)
				if err != nil || st.Attr == nil || st.Attr.Mode&0o777 != 0o755 {
					t.Fatalf("OpGetAttr after external chmod = %+v, err=%v, want 0755", st.Attr, err)
				}
			}

			if err := h.Release(context.Background()); err != nil {
				t.Fatalf("Release(forbid=%v) failed: %v", forbidChmod, err)
			}
			if !forbidChmod {
				if got := chmodCalls.Load(); got != 0 {
					t.Fatalf("Release sent %d duplicate ChmodCtx RPCs, want 0", got)
				}
				node, ok := backend.Node("/cs-mode")
				if !ok || node.Mode&0o777 != 0o755 {
					t.Fatalf("remote node after Release = %+v (ok=%v), want 0755", node, ok)
				}
			}
		}
	})

	t.Run("writeback-staged-new-file-preserves-mode-on-stat-and-utimes", func(t *testing.T) {
		backend := testbackend.NewBackend()
		server := httptest.NewServer(backend)
		t.Cleanup(server.Close)

		cache, err := staging.NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		cl := newTestClient(server.URL)
		cl.SetSmallFileThresholdForTests(1 << 20)
		w, err := New(Options{Client: cl, Policy: PolicyWriteBack, WriteCache: cache})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = w.Stop(context.Background()) })
		next := func(context.Context, *fs.Op) (fs.Result, error) {
			return fs.Result{}, fs.ErrNotFound
		}

		res, err := w.Do(context.Background(), &fs.Op{
			Kind:  fs.OpCreate,
			Path:  "/wb-new",
			Flags: uint32(syscall.O_CREAT | syscall.O_RDWR),
			Mode:  0o600,
		}, next)
		if err != nil {
			t.Fatal(err)
		}
		h := res.Handle
		if err := h.Write(context.Background(), 0, []byte("abc")); err != nil {
			t.Fatal(err)
		}
		if err := h.Flush(context.Background()); err != nil {
			t.Fatal(err)
		}
		st, err := w.Do(context.Background(), &fs.Op{Kind: fs.OpGetAttr, Path: "/wb-new"}, next)
		if err != nil || st.Attr == nil || st.Attr.Mode&0o777 != 0o600 {
			t.Fatalf("OpGetAttr after stageToWriteCache = %+v, err=%v, want 0600", st.Attr, err)
		}
		ut, err := w.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/wb-new", Mtime: time.Unix(1700000000, 0)}, next)
		if err != nil || ut.Attr == nil || ut.Attr.Mode&0o777 != 0o600 {
			t.Fatalf("mtime OpSetAttr after stageToWriteCache = %+v, err=%v, want 0600", ut.Attr, err)
		}
		if err := h.Release(context.Background()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestDetachedPostCommitReconcilePerHandleWaitOnSyncAndRelease(t *testing.T) {
	for _, finishOp := range []string{"sync", "release"} {
		t.Run(finishOp, func(t *testing.T) {
			backend := testbackend.NewBackend()
			backend.Seed("/f", []byte("v0"))
			backend.Seed("/other", []byte("o0"))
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
				supersededPendingGen:    meta.PutGen(),
				supersededPendingSource: pendingGenCache,
			}
			w.track(h)
			if err := h.Write(context.Background(), 0, []byte("v2")); err != nil {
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
			commitDone := make(chan error, 1)
			go func() { commitDone <- h.commitInline(ctx) }()
			<-reachedLockWait
			cancel()
			if cerr := <-commitDone; cerr == nil {
				t.Fatal("expected canceled commitInline error")
			}

			// Unrelated file must NOT block while /f's detached worker waits on pathLocks("/f").
			hOther := &bufferingHandle{
				w:              w,
				path:           "/other",
				flags:          uint32(syscall.O_RDWR),
				landed:         true,
				baseRev:        1,
				baseSize:       2,
				pendingMode:    0o755,
				hasPendingMode: true,
			}
			w.track(hOther)
			otherDone := make(chan error, 1)
			go func() { otherDone <- hOther.Sync(context.Background()) }()
			select {
			case oerr := <-otherDone:
				if oerr != nil {
					t.Fatalf("unrelated Sync failed: %v", oerr)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("unrelated handle Sync blocked on /f's detached post-commit worker")
			}
			_ = hOther.Release(context.Background())

			// Target handle's Sync/Release MUST wait on its own detached worker even with !stagedToCache && !hasPendingMode.
			barrierDone := make(chan error, 1)
			go func() {
				if finishOp == "sync" {
					barrierDone <- h.Sync(context.Background())
				} else {
					barrierDone <- h.Release(context.Background())
				}
			}()
			heldUnlock()
			heldReleased = true
			if berr := <-barrierDone; berr != nil {
				t.Fatalf("%s failed: %v", finishOp, berr)
			}
			node, ok := backend.Node("/f")
			if !ok || node.Mode&0o777 != 0o700 {
				t.Fatalf("remote /f after %s = %+v (ok=%v), want mode 0700", finishOp, node, ok)
			}
			if finishOp == "sync" {
				_ = h.Release(context.Background())
			}
		})
	}
}

func TestReconcilePostCommitModeParentRetargetAndSupersededConflict(t *testing.T) {
	t.Run("parent-rename-during-failed-chmod-persists-at-retargeted-path", func(t *testing.T) {
		backend := testbackend.NewBackend()
		backend.Seed("/d1/f", []byte("body"))
		var failChmod atomic.Bool
		failChmod.Store(true)
		var retargetOnce sync.Once
		var w *Writeback

		server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && r.URL.RawQuery == "chmod" && failChmod.Load() {
				retargetOnce.Do(func() {
					w.RetargetPath("/d1", "/d2")
				})
				http.Error(rw, "chmod 503", http.StatusServiceUnavailable)
				return
			}
			backend.ServeHTTP(rw, r)
		}))
		t.Cleanup(server.Close)

		cache, err := staging.NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		cl := newTestClient(server.URL)
		w, err = New(Options{Client: cl, Policy: PolicyCloseSync, WriteCache: cache})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = w.Stop(context.Background()) })

		h := &bufferingHandle{
			w:              w,
			path:           "/d1/f",
			flags:          uint32(syscall.O_RDWR),
			landed:         true,
			baseRev:        1,
			baseSize:       4,
			pendingMode:    0o711,
			hasPendingMode: true,
		}
		w.track(h)
		if err := h.reconcilePostCommitMode(context.Background(), 4, postCommitModeSnap{commitPath: "/d1/f"}, false); err == nil {
			t.Fatal("expected reconcilePostCommitMode to report 503")
		}
		if cache.HasMeta("/d1/f") {
			t.Fatal("PendingChmod stranded at pre-rename path /d1/f")
		}
		meta, ok := cache.GetMeta("/d2/f")
		if !ok || meta.Kind != staging.PendingChmod || meta.Mode != 0o711 {
			t.Fatalf("PendingChmod at /d2/f = %+v (ok=%v), want mode 0711", meta, ok)
		}
		_ = h.Release(context.Background())
	})

	t.Run("pending-chmod-retirement-resolves-superseded-queue-conflict", func(t *testing.T) {
		backend := testbackend.NewBackend()
		backend.Seed("/qconf", []byte("recovered"))
		server := httptest.NewServer(backend)
		t.Cleanup(server.Close)

		ledger, err := staging.NewStaging(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(ledger.Close)
		qGen, err := ledger.Pending.PutWithBaseRev("/qconf", 3, staging.PendingConflict, 1)
		if err != nil {
			t.Fatal(err)
		}
		cache, err := staging.NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		putGen, installed, err := cache.InstallPendingChmod("/qconf", 9, 0o750, qGen)
		if err != nil || !installed {
			t.Fatalf("InstallPendingChmod = (%d, %v, %v)", putGen, installed, err)
		}

		cl := newTestClient(server.URL)
		w, err := New(Options{Client: cl, Policy: PolicyCloseSync, Staging: ledger, WriteCache: cache})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = w.Stop(context.Background()) })

		h := &bufferingHandle{
			w:              w,
			path:           "/qconf",
			flags:          uint32(syscall.O_RDWR),
			landed:         true,
			stagedToCache:  true,
			stagedCacheGen: putGen,
			baseRev:        1,
			baseSize:       9,
		}
		w.track(h)
		if err := h.Flush(context.Background()); err != nil {
			t.Fatalf("Flush retiring PendingChmod failed: %v", err)
		}
		if _, has := ledger.Pending.GetMeta("/qconf"); has {
			t.Fatal("superseded PendingConflict remained in ledger.Pending after PendingChmod retirement")
		}
		if reason, count := w.DrainPending(); reason != "" || count != 0 {
			t.Fatalf("DrainPending = (%q, %d), want empty", reason, count)
		}
		_ = h.Release(context.Background())
	})
}

func TestUnloadedTerminalMissTruncateModeAndHardlinkPropagation(t *testing.T) {
	t.Run("unloaded-terminal-cache-miss-clears-open-superseded-gen", func(t *testing.T) {
		backend := testbackend.NewBackend()
		backend.Seed("/term-miss", []byte("remote"))
		putEntered := make(chan struct{})
		releasePut := make(chan struct{})
		var firstPut sync.Once
		server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPut && r.URL.Path == "/v1/fs/term-miss" {
				conflict := false
				firstPut.Do(func() {
					conflict = true
					close(putEntered)
					<-releasePut
				})
				if conflict {
					http.Error(rw, "conflict", http.StatusConflict)
					return
				}
			}
			backend.ServeHTTP(rw, r)
		}))
		t.Cleanup(server.Close)

		cache, err := staging.NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		if err := cache.PutWithBaseRevAndMode("/term-miss", []byte("staged"), 6, staging.PendingOverwrite, 1, 0o700, true); err != nil {
			t.Fatal(err)
		}
		cl := newTestClient(server.URL)
		cl.SetSmallFileThresholdForTests(1 << 20)
		w, err := New(Options{Client: cl, Policy: PolicyCloseSync, WriteCache: cache})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = w.Stop(context.Background()) })
		term, err := core.New(cl, core.Options{})
		if err != nil {
			t.Fatal(err)
		}

		w.uploader.Submit("/term-miss")
		<-putEntered

		res, err := w.Do(context.Background(), &fs.Op{
			Kind:  fs.OpCreate,
			Path:  "/term-miss",
			Flags: uint32(syscall.O_RDWR),
		}, func(ctx context.Context, op *fs.Op) (fs.Result, error) {
			return term.Do(ctx, op, nil)
		})
		if err != nil {
			close(releasePut)
			t.Fatal(err)
		}
		bh := writebackHandleOf(res.Handle)
		if bh.supersededPendingGen == 0 {
			close(releasePut)
			t.Fatal("expected open handle to bind in-flight PendingOverwrite")
		}
		// Transition the same PutGeneration to terminal PendingConflict before bh's first Write allocates bh.buf.
		close(releasePut)
		w.uploader.WaitPath("/term-miss")
		curMeta, ok := cache.GetMeta("/term-miss")
		if !ok {
			t.Fatal("missing cached meta")
		}
		curMeta.Kind = staging.PendingConflict
		cache.PublishMeta(*curMeta)

		if err := bh.Write(context.Background(), 0, []byte("partial")); err != nil {
			t.Fatal(err)
		}
		if bh.supersededPendingGen != 0 || bh.supersededPendingSource != pendingGenNone {
			t.Fatalf("supersededPendingGen remained armed (%d, %v) after terminal cache miss", bh.supersededPendingGen, bh.supersededPendingSource)
		}
		_ = bh.Flush(context.Background())
		_ = bh.Release(context.Background())
		meta, ok := cache.GetMeta("/term-miss")
		if !ok || meta.Kind != staging.PendingConflict {
			t.Fatalf("PendingConflict witness erased = %+v (ok=%v)", meta, ok)
		}
	})

	t.Run("truncate-open-preserves-pending-overwrite-mode-and-hardlink-chmod-propagates", func(t *testing.T) {
		cache, err := staging.NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		if err := cache.PutWithBaseRevAndMode("/trunc-m", []byte("old"), 3, staging.PendingOverwrite, 1, 0o750, true); err != nil {
			t.Fatal(err)
		}
		inodes := &staticAliasInodeTable{
			byPath: map[string]uint64{"/hl-a": 42, "/hl-b": 42},
			byIno:  map[uint64][]string{42: {"/hl-a", "/hl-b"}},
		}
		w := &Writeback{
			wbCache:    cache,
			inodes:     inodes,
			liveByPath: make(map[string]map[*bufferingHandle]struct{}),
			liveByObj:  make(map[uint64]map[*bufferingHandle]struct{}),
		}
		ht := &bufferingHandle{w: w, path: "/trunc-m", flags: uint32(syscall.O_RDWR | syscall.O_TRUNC), trunc: true, baseRev: 1}
		w.registerExistingOpenHandle(ht, true, pendingOverwriteSnap{})
		if !ht.hasPendingMode || ht.pendingMode != 0o750 {
			t.Fatalf("O_TRUNC open dropped PendingOverwrite mode: has=%v mode=%04o, want 0750", ht.hasPendingMode, ht.pendingMode)
		}

		ha := &bufferingHandle{w: w, path: "/hl-a", flags: uint32(syscall.O_RDWR), dirty: true}
		hb := &bufferingHandle{w: w, path: "/hl-b", flags: uint32(syscall.O_RDWR), dirty: true}
		w.track(ha)
		w.track(hb)
		w.propagateSiblingDeferredMode(0, "/hl-a", ha, 0o711, false)
		if !hb.hasPendingMode || hb.pendingMode != 0o711 {
			t.Fatalf("hardlink sibling /hl-b did not receive deferred mode: has=%v mode=%04o, want 0711", hb.hasPendingMode, hb.pendingMode)
		}
	})
}

func TestTruncateAfterStagedChmodAndQueuePendingOverwrite(t *testing.T) {
	t.Run("non-queued-write-cache-flush-followed-by-truncate-open", func(t *testing.T) {
		ctx := context.Background()
		b := testbackend.NewBackend()
		b.Seed("/f", []byte("base"))
		chain, wb := newReviewDrainStack(t, b, nil)

		first := dispatchOpen(t, chain, "/f", uint32(syscall.O_RDWR))
		if err := first.Write(ctx, 0, []byte("first")); err != nil {
			t.Fatal(err)
		}
		if _, err := chain.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/f", Mode: 0o600, HasMode: true, Handle: first}); err != nil {
			t.Fatal(err)
		}
		if err := first.Flush(ctx); err != nil {
			t.Fatal(err)
		}
		m, ok := wb.wbCache.GetMeta("/f")
		node, _ := b.Node("/f")
		if !ok || !m.HasMode || m.Mode != 0o600 || m.Kind != staging.PendingOverwrite || wb.uploader.QueuedOrActive("/f") || node.Mode&0o777 == 0o600 {
			t.Fatalf("fixture: cache=%+v remote mode=%#o", m, node.Mode)
		}
		h := dispatchOpen(t, chain, "/f", uint32(syscall.O_WRONLY|syscall.O_TRUNC))
		if err := h.Release(ctx); err != nil {
			t.Fatal(err)
		}
		if err := first.Release(ctx); err != nil {
			t.Fatal(err)
		}
		if err := wb.Drain(ctx); err != nil {
			t.Fatal(err)
		}
		node, ok = b.Node("/f")
		if !ok || len(node.Data) != 0 || node.Mode&0o777 != 0o600 {
			t.Fatalf("after O_TRUNC, releases and Drain: exists=%v size=%d mode=%#o", ok, len(node.Data), node.Mode)
		}
	})

	t.Run("ledger-owned-pending-overwrite-mode-inherited-on-truncate-open", func(t *testing.T) {
		ledger, err := staging.NewStaging(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(ledger.Close)
		if _, err := ledger.Pending.PutWithBaseRevAndMode("/qf", 4, staging.PendingOverwrite, 1, 0o751, true); err != nil {
			t.Fatal(err)
		}
		w := &Writeback{
			opts:       Options{Staging: ledger},
			liveByPath: make(map[string]map[*bufferingHandle]struct{}),
			liveByObj:  make(map[uint64]map[*bufferingHandle]struct{}),
		}
		hq := &bufferingHandle{w: w, path: "/qf", flags: uint32(syscall.O_WRONLY | syscall.O_TRUNC), trunc: true, baseRev: 1}
		w.registerExistingOpenHandle(hq, true, pendingOverwriteSnap{})
		if !hq.hasPendingMode || hq.pendingMode != 0o751 {
			t.Fatalf("ledger-owned O_TRUNC open dropped mode: has=%v mode=%04o, want 0751", hq.hasPendingMode, hq.pendingMode)
		}
	})
}

func TestDetachedReconcileDoesNotPublishNewDirtyModeAndSurvivesReleaseUnlink(t *testing.T) {
	t.Run("new-dirty-write-fchmod-is-not-published-early-by-prior-detached-worker", func(t *testing.T) {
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
			pendingMode:    0o600,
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

		// While h.inlineCommitMu holds the detached worker back, release pathLocks("/f")
		// and dirty h with "v2" + fchmod(0755) before letting the detached worker proceed.
		heldUnlock()
		heldReleased = true
		if err := h.Write(context.Background(), 0, []byte("v2-uncommitted")); err != nil {
			h.inlineCommitMu.Unlock()
			t.Fatal(err)
		}
		if _, err := w.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/f", Handle: h, HasMode: true, Mode: 0o755}, nil); err != nil {
			h.inlineCommitMu.Unlock()
			t.Fatal(err)
		}
		h.inlineCommitMu.Unlock()
		if err := h.waitPostCommitReconcile(context.Background()); err != nil {
			t.Fatal(err)
		}

		// Remote must have v1's 0600, NOT v2's uncommitted 0755, and h must keep 0755 armed for v2.
		node, ok := backend.Node("/f")
		if !ok || string(node.Data) != "v1" || node.Mode&0o777 != 0o600 {
			t.Fatalf("remote /f after v1 detached reconcile = %+v (ok=%v), want v1 mode 0600", node, ok)
		}
		h.mu.Lock()
		stillHas, stillMode := h.hasPendingMode, h.pendingMode
		h.mu.Unlock()
		if !stillHas || stillMode != 0o755 {
			t.Fatalf("v2 pending mode lost: has=%v mode=%04o, want 0755", stillHas, stillMode)
		}

		if err := h.Release(context.Background()); err != nil {
			t.Fatalf("v2 Release failed: %v", err)
		}
		node, ok = backend.Node("/f")
		if !ok || string(node.Data) != "v2-uncommitted" || node.Mode&0o777 != 0o755 {
			t.Fatalf("remote /f after v2 Release = %+v (ok=%v), want v2-uncommitted mode 0755", node, ok)
		}
	})

	t.Run("release-canceled-detached-worker-remains-tracked-across-parent-retarget", func(t *testing.T) {
		backend := testbackend.NewBackend()
		backend.Seed("/d1/rel-unl", []byte("v0"))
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
			path:           "/d1/rel-unl",
			flags:          uint32(syscall.O_RDWR),
			landed:         true,
			baseRev:        1,
			baseSize:       2,
			pendingMode:    0o700,
			hasPendingMode: true,
		}
		w.track(h)
		if err := h.Write(context.Background(), 0, []byte("v1")); err != nil {
			t.Fatal(err)
		}

		heldUnlock := w.pathLocks.lock("/d1/rel-unl")
		heldReleased := false
		t.Cleanup(func() {
			if !heldReleased {
				heldUnlock()
			}
		})

		ctx, cancel := context.WithCancel(context.Background())
		relDone := make(chan error, 1)
		go func() { relDone <- h.Release(ctx) }()
		<-reachedLockWait
		cancel()
		if rerr := <-relDone; rerr == nil {
			t.Fatal("expected canceled Release error")
		}

		// Parent-dir rename runs AFTER Release returned while detached worker still waits on pathLocks.
		w.RetargetPath("/d1", "/d2")
		heldUnlock()
		heldReleased = true
		if err := w.waitPostCommitReconcile(context.Background()); err != nil {
			t.Fatal(err)
		}
		if cache.HasMeta("/d1/rel-unl") {
			t.Fatal("detached worker stranded PendingChmod at pre-rename path /d1/rel-unl")
		}
		meta, ok := cache.GetMeta("/d2/rel-unl")
		if !ok || meta.Kind != staging.PendingChmod || meta.Mode != 0o700 {
			t.Fatalf("PendingChmod at /d2/rel-unl = %+v (ok=%v), want 0700", meta, ok)
		}
		if w.handleFor("/d2/rel-unl") != nil {
			t.Fatal("handle remained registered after detached post-commit worker completed")
		}
	})
}

func TestShadowedCacheRetryableFailureAndCleanCoOpenModeAdoption(t *testing.T) {
	t.Run("shadowed-cache-retired-before-retryable-503-installs-pending-chmod", func(t *testing.T) {
		backend := testbackend.NewBackend()
		backend.Seed("/shad", []byte("v0"))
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

		ledger, err := staging.NewStaging(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(ledger.Close)
		if err := ledger.Shadow.WriteFull("/shad", []byte("prev"), 1); err != nil {
			t.Fatal(err)
		}
		qGen, err := ledger.Pending.PutWithBaseRevAndMode("/shad", 4, staging.PendingOverwrite, 1, 0o750, true)
		if err != nil {
			t.Fatal(err)
		}
		cache, err := staging.NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		if err := cache.PutWithBaseRevAndMode("/shad", []byte("stale-cache"), 11, staging.PendingOverwrite, 1, 0o600, true); err != nil {
			t.Fatal(err)
		}

		cl := newTestClient(server.URL)
		cl.SetSmallFileThresholdForTests(1 << 20)
		w, err := New(Options{Client: cl, Policy: PolicyCloseSync, Staging: ledger, WriteCache: cache})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = w.Stop(context.Background()) })

		h := &bufferingHandle{
			w:                       w,
			path:                    "/shad",
			flags:                   uint32(syscall.O_RDWR),
			landed:                  true,
			baseRev:                 1,
			baseSize:                4,
			supersededQueueGen:      qGen,
			supersededPendingGen:    qGen,
			supersededPendingSource: pendingGenQueue,
		}
		w.track(h)
		if err := h.Write(context.Background(), 0, []byte("fresh")); err != nil {
			t.Fatal(err)
		}
		if err := h.commitInline(context.Background()); err == nil {
			t.Fatal("expected commitInline to report 503 chmod failure")
		}
		meta, ok := cache.GetMeta("/shad")
		if !ok || meta.Kind != staging.PendingChmod || meta.Mode != 0o750 {
			t.Fatalf("wbCache /shad after shadowed 503 = %+v (ok=%v), want PendingChmod 0750", meta, ok)
		}
		failChmod.Store(false)
		if err := h.Release(context.Background()); err != nil {
			t.Fatalf("Release retry failed: %v", err)
		}
	})

	t.Run("clean-existing-coopen-handle-adopts-chmod-mode-on-later-write", func(t *testing.T) {
		ctx := context.Background()
		b := testbackend.NewBackend()
		b.Seed("/co", []byte("init"))
		chain, wb := newReviewDrainStack(t, b, nil)

		hEarly := dispatchOpen(t, chain, "/co", uint32(syscall.O_RDWR))
		hWriter := dispatchOpen(t, chain, "/co", uint32(syscall.O_RDWR))
		if err := hWriter.Write(ctx, 0, []byte("mid")); err != nil {
			t.Fatal(err)
		}
		if err := hWriter.Flush(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := chain.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/co", Mode: 0o750, HasMode: true}); err != nil {
			t.Fatal(err)
		}
		if err := hEarly.Write(ctx, 0, []byte("final")); err != nil {
			t.Fatal(err)
		}
		if err := hEarly.Flush(ctx); err != nil {
			t.Fatal(err)
		}
		if err := hWriter.Release(ctx); err != nil {
			t.Fatal(err)
		}
		if err := hEarly.Release(ctx); err != nil {
			t.Fatal(err)
		}
		if err := wb.Drain(ctx); err != nil {
			t.Fatal(err)
		}
		node, ok := b.Node("/co")
		if !ok || string(node.Data) != "final" || node.Mode&0o777 != 0o750 {
			t.Fatalf("remote /co = %+v (ok=%v), want final mode 0750", node, ok)
		}
	})
}

func TestTruncateOpenReevaluatesLedgerOwnerUnderPathLock(t *testing.T) {
	for _, tc := range []struct {
		name   string
		retire bool
	}{
		{name: "cache-retired", retire: true},
		{name: "cache-and-ledger-present", retire: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const path = "/f"
			st, err := staging.NewStaging(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(st.Close)
			cache, err := staging.NewWriteBackCache(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			w := &Writeback{
				opts:       Options{Staging: st},
				wbCache:    cache,
				liveByPath: make(map[string]map[*bufferingHandle]struct{}),
				liveByObj:  make(map[uint64]map[*bufferingHandle]struct{}),
			}
			if err := cache.PutWithBaseRevAndMode(path, []byte("old"), 3, staging.PendingOverwrite, 1, 0o600, true); err != nil {
				t.Fatal(err)
			}
			reachedOpenLock := make(chan struct{})
			var once sync.Once
			gateHook := func(gate string) {
				if gate == "open:beforePathLock" {
					once.Do(func() { close(reachedOpenLock) })
				}
			}
			w.testGateHook.Store(&gateHook)
			t.Cleanup(func() { w.testGateHook.Store(nil) })

			h := &bufferingHandle{w: w, path: path, trunc: true, flags: uint32(syscall.O_WRONLY | syscall.O_TRUNC), baseRev: 1}
			unlock := w.pathLocks.lock(path)
			done := make(chan struct{})
			go func() {
				defer close(done)
				w.registerExistingOpenHandle(h, true, pendingOverwriteSnap{})
			}()
			<-reachedOpenLock
			if _, err := st.Pending.PutWithBaseRevAndMode(path, 3, staging.PendingOverwrite, 1, 0o750, true); err != nil {
				unlock()
				<-done
				t.Fatal(err)
			}
			if tc.retire {
				before, _ := cache.GetMeta(path)
				cache.RemoveIfPutGeneration(path, before.PutGen())
			}
			unlock()
			<-done

			meta, source := w.pendingMetaTrack(path)
			if meta == nil || source != pendingGenQueue || !meta.HasMode || meta.Mode != 0o750 {
				t.Fatalf("unexpected pending owner = %+v (%v)", meta, source)
			}
			h.mu.Lock()
			mode, ok := h.stagingModeLocked(meta, source)
			h.mu.Unlock()
			if !ok || mode != 0o750 {
				t.Fatalf("truncate staged mode = (%04o, %v), want (0750, true)", mode, ok)
			}
		})
	}
}
