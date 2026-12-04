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
