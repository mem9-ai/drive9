package writeback

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/internal/testbackend"
	"github.com/mem9-ai/drive9/pkg/extensions/core"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
)

func TestStageToWriteCachePreservesTerminalCacheWitness(t *testing.T) {
	for _, unknownOutcome := range []bool{false, true} {
		name := "pending-conflict"
		if unknownOutcome {
			name = "mode-outcome-unknown"
		}
		t.Run(name, func(t *testing.T) {
			backend := testbackend.NewBackend()
			backend.Seed("/f", []byte("remote-base"))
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
			term, err := core.New(cl, core.Options{})
			if err != nil {
				t.Fatal(err)
			}
			chain, err := fs.NewChain(w, term)
			if err != nil {
				t.Fatal(err)
			}

			if err := cache.PutWithBaseRevAndMode("/f", []byte("preserved-recovery"), 18, staging.PendingOverwrite, 1, 0o750, true); err != nil {
				t.Fatal(err)
			}
			res, err := chain.Dispatch(context.Background(), &fs.Op{Kind: fs.OpCreate, Path: "/f", Flags: uint32(syscall.O_RDWR)})
			if err != nil {
				t.Fatal(err)
			}
			bh := writebackHandleOf(res.Handle)

			curMeta, ok := cache.GetMeta("/f")
			if !ok || curMeta == nil {
				t.Fatal("missing initial wbCache meta")
			}
			origPutGen := curMeta.PutGen()
			if unknownOutcome {
				curMeta.ModeOutcomeUnknown = true
			} else {
				curMeta.Kind = staging.PendingConflict
			}
			cache.PublishMeta(*curMeta)

			if err := bh.Write(context.Background(), 0, []byte("new-write")); err != nil {
				t.Fatal(err)
			}
			flushErr := bh.Flush(context.Background())
			relErr := bh.Release(context.Background())
			if unknownOutcome {
				if !errors.Is(flushErr, staging.ErrModeUpdateOutcomeUnknown) || !errors.Is(relErr, staging.ErrModeUpdateOutcomeUnknown) {
					t.Fatalf("ModeOutcomeUnknown did not fail closed with ErrModeUpdateOutcomeUnknown: flushErr=%v relErr=%v", flushErr, relErr)
				}
				if node, ok := backend.Node("/f"); !ok || string(node.Data) != "remote-base" {
					t.Fatalf("ModeOutcomeUnknown leaked remote upload: node=%+v ok=%v", node, ok)
				}
			}

			after, ok := cache.GetMeta("/f")
			if !ok || after == nil || after.PutGen() != origPutGen {
				t.Fatalf("terminal wbCache witness overwritten: got %+v (ok=%v), want PutGen %d", after, ok, origPutGen)
			}
			if unknownOutcome && !after.ModeOutcomeUnknown {
				t.Fatalf("ModeOutcomeUnknown cleared: %+v", after)
			}
			if !unknownOutcome && after.Kind != staging.PendingConflict {
				t.Fatalf("PendingConflict witness lost: %+v", after)
			}
		})
	}
}

func TestClosedDetachedHandleEvictedFromLiveAndMarkedOnOpenUnlink(t *testing.T) {
	t.Run("pathname-truncate-and-ftruncate-during-detached-close", func(t *testing.T) {
		backend := testbackend.NewBackend()
		backend.Seed("/f", []byte("abcdef"))
		server := httptest.NewServer(backend)
		t.Cleanup(server.Close)

		cl := newTestClient(server.URL)
		cl.SetSmallFileThresholdForTests(1 << 20)
		w, err := New(Options{Client: cl, Policy: PolicyCloseSync, InterruptibleCommits: true})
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

		h := &bufferingHandle{
			w:        w,
			path:     "/f",
			flags:    uint32(syscall.O_RDWR),
			landed:   true,
			baseRev:  1,
			baseSize: 6,
		}
		w.track(h)

		h.inlineCommitMu.Lock()
		h.scheduleDetachedPostCommitReconcile(6, postCommitModeSnap{commitPath: "/f"})

		relCtx, cancelRel := context.WithCancel(context.Background())
		cancelRel()
		_ = h.Release(relCtx)

		if got := w.handleFor("/f"); got != nil {
			h.inlineCommitMu.Unlock()
			t.Fatalf("expected closed handle to be evicted from w.live, got %p", got)
		}
		if _, ferr := chain.Dispatch(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/f", Handle: h, HasSize: true, Size: 2}); fs.StatusOf(ferr) != gofuse.Status(syscall.EBADF) {
			h.inlineCommitMu.Unlock()
			t.Fatalf("ftruncate on closed handle = %v, want EBADF", ferr)
		}
		if _, terr := chain.Dispatch(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/f", HasSize: true, Size: 2}); terr != nil {
			h.inlineCommitMu.Unlock()
			t.Fatalf("pathname truncate(/f, 2) failed: %v", terr)
		}
		h.mu.Lock()
		leakedBuf := h.buf != nil
		h.mu.Unlock()
		if leakedBuf {
			h.inlineCommitMu.Unlock()
			t.Fatal("pathname truncate allocated WriteBuffer on closed handle")
		}
		node, ok := backend.Node("/f")
		if !ok || string(node.Data) != "ab" {
			h.inlineCommitMu.Unlock()
			t.Fatalf("remote /f after pathname truncate = %+v (ok=%v), want \"ab\"", node, ok)
		}

		h.inlineCommitMu.Unlock()
		if err := w.waitPostCommitReconcile(context.Background()); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("prepare-open-unlink-marks-detached-closed-handle-without-leaking-shadow", func(t *testing.T) {
		backend := testbackend.NewBackend()
		backend.Seed("/f", []byte("v1"))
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
		w, err := New(Options{Client: cl, Policy: PolicyCloseSync, WriteCache: cache, Staging: ledger, InterruptibleCommits: true})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = w.Stop(context.Background()) })

		h := &bufferingHandle{
			w:              w,
			path:           "/f",
			flags:          uint32(syscall.O_RDWR),
			landed:         true,
			baseRev:        1,
			baseSize:       2,
			modeSeq:        1,
			pendingMode:    0o755,
			hasPendingMode: true,
		}
		w.track(h)

		h.inlineCommitMu.Lock()
		h.scheduleDetachedPostCommitReconcile(2, postCommitModeSnap{
			commitPath:    "/f",
			commitMode:    0o755,
			hasCommitMode: true,
			origModeSeq:   1,
		})

		relCtx, cancelRel := context.WithCancel(context.Background())
		cancelRel()
		_ = h.Release(relCtx)

		acquire, commit, finalize, abort := w.PrepareOpenUnlink("/f", "")
		noAbort := func() bool { return false }
		if err := acquire(noAbort); err != nil {
			abort()
			h.inlineCommitMu.Unlock()
			t.Fatalf("PrepareOpenUnlink acquire failed: %v", err)
		}
		if err := commit(noAbort, nil); err != nil {
			abort()
			h.inlineCommitMu.Unlock()
			t.Fatalf("PrepareOpenUnlink commit failed: %v", err)
		}
		finalize()
		// Simulate recreating a new file at /f with mode 0644 before detached worker runs.
		backend.Seed("/f", []byte("replacement"))
		h.inlineCommitMu.Unlock()
		if err := w.waitPostCommitReconcile(context.Background()); err != nil {
			t.Fatal(err)
		}

		node, ok := backend.Node("/f")
		if !ok || node.Mode&0o777 != 0o644 {
			t.Fatalf("detached worker mutated recreated /f after PrepareOpenUnlink: %+v", node)
		}
		if w.unlinkedShadowServed("/f") {
			t.Fatal("PrepareOpenUnlink leaked unlinkedShadow when all handles were already closed")
		}
	})
}

func TestRenameRetargetPreservesNewerFlushedPayloadAndFallsBackToInstallPendingChmod(t *testing.T) {
	t.Run("detached-v1-reconcile-after-rename-does-not-delete-flushed-v2-payload", func(t *testing.T) {
		backend := testbackend.NewBackend()
		backend.Seed("/d1/f", []byte("v0"))
		server := httptest.NewServer(backend)
		t.Cleanup(server.Close)

		cache, err := staging.NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		cl := newTestClient(server.URL)
		cl.SetSmallFileThresholdForTests(1 << 20)
		w, err := New(Options{Client: cl, Policy: PolicyWriteBack, WriteCache: cache, InterruptibleCommits: true})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = w.Stop(context.Background()) })

		g1, _, err := cache.PutWithBaseRevAndModeAndLineageTimingsCacheLineage(
			"/d1/f", []byte("v1"), 2, staging.PendingOverwrite, 1, 0o755, true, "", "", false, 0, nil,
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
			baseSize:                2,
			stagedToCache:           true,
			stagedCacheGen:          g1,
			supersededPendingGen:    g1,
			supersededPendingSource: pendingGenCache,
			cacheLineageGen:         g1,
			cacheAncestorGens:       []uint64{g1},
		}
		w.track(h)

		// Capture v1 post-commit snap at /d1/f and hold detached worker via inlineCommitMu.
		snap := h.capturePostCommitModeSnap("/d1/f")
		cache.RemoveIfGeneration("/d1/f", g1)
		if err := cl.RenameCtx(context.Background(), "/d1/f", "/d2/f"); err != nil {
			t.Fatal(err)
		}
		w.retarget("/d1", "/d2")

		h.inlineCommitMu.Lock()
		h.scheduleDetachedPostCommitReconcile(2, snap)

		// Flush a brand-new v2 payload into wbCache at /d2/f while detached v1 is waiting.
		if err := h.Write(context.Background(), 0, []byte("v2-new")); err != nil {
			h.inlineCommitMu.Unlock()
			t.Fatal(err)
		}
		if err := h.Flush(context.Background()); err != nil {
			h.inlineCommitMu.Unlock()
			t.Fatal(err)
		}
		v2Meta, ok := cache.GetMeta("/d2/f")
		if !ok || v2Meta == nil {
			h.inlineCommitMu.Unlock()
			t.Fatal("missing flushed v2 meta at /d2/f")
		}

		h.inlineCommitMu.Unlock()
		if err := w.waitPostCommitReconcile(context.Background()); err != nil {
			t.Fatal(err)
		}

		after, data, state, verr := cache.GetMetaAndViewState("/d2/f")
		if verr != nil || state != staging.StagedViewOK || after == nil || after.PutGen() != v2Meta.PutGen() || string(data) != "v2-new" {
			t.Fatalf("detached v1 worker corrupted or deleted newer v2 payload: meta=%+v data=%q state=%v err=%v", after, string(data), state, verr)
		}
		h.mu.Lock()
		stillStaged := h.stagedToCache
		h.mu.Unlock()
		if !stillStaged {
			t.Fatal("detached v1 worker cleared h.stagedToCache for newer v2 payload")
		}
	})

	t.Run("retired-inherited-cache-entry-falls-back-to-install-pending-chmod-on-503", func(t *testing.T) {
		backend := testbackend.NewBackend()
		backend.Seed("/f", []byte("v1"))
		var failChmod atomic.Bool
		failChmod.Store(true)
		server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
			if req.Method == http.MethodPost && req.URL.RawQuery == "chmod" && failChmod.Load() {
				http.Error(rw, "chmod 503", http.StatusServiceUnavailable)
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

		g1, _, err := cache.PutWithBaseRevAndModeAndLineageTimingsCacheLineage(
			"/f", []byte("v1"), 2, staging.PendingOverwrite, 1, 0o700, true, "", "", false, 0, nil,
		)
		if err != nil {
			t.Fatal(err)
		}
		h := &bufferingHandle{
			w:                       w,
			path:                    "/f",
			flags:                   uint32(syscall.O_RDWR),
			landed:                  true,
			baseRev:                 1,
			baseSize:                2,
			supersededPendingGen:    g1,
			supersededPendingSource: pendingGenCache,
			cacheLineageGen:         g1,
			cacheAncestorGens:       []uint64{g1},
			modeSeq:                 1,
			pendingMode:             0o755,
			hasPendingMode:          true,
		}
		w.track(h)

		snap := h.capturePostCommitModeSnap("/f")
		// Retire g1 before reconcilePostCommitMode runs so MarkChmodPendingIfPutGeneration returns !updated.
		cache.RemoveIfGeneration("/f", g1)

		if err := h.reconcilePostCommitMode(context.Background(), 2, snap, false); err == nil {
			t.Fatal("expected 503 error from reconcilePostCommitMode")
		}
		meta, ok := cache.GetMeta("/f")
		if !ok || meta == nil || meta.Kind != staging.PendingChmod || !meta.HasMode || meta.Mode&0o777 != 0o755 {
			t.Fatalf("expected fallback InstallPendingChmod(0755), got %+v (ok=%v)", meta, ok)
		}
	})
}

func TestInlineCommitPreservesNewerTerminalFailureSeqAndModeOutcomeUnknown(t *testing.T) {
	t.Run("inline-commit-does-not-wipe-newer-terminal-failure-seq", func(t *testing.T) {
		backend := testbackend.NewBackend()
		backend.Seed("/f", []byte("v0"))
		inPut := make(chan struct{})
		releasePut := make(chan struct{})
		var putOnce sync.Once
		server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
			if req.Method == http.MethodPut {
				putOnce.Do(func() {
					close(inPut)
					<-releasePut
				})
			}
			backend.ServeHTTP(rw, req)
		}))
		t.Cleanup(server.Close)

		ledger, err := staging.NewStaging(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(ledger.Close)

		cl := newTestClient(server.URL)
		cl.SetSmallFileThresholdForTests(1 << 20)
		w, err := New(Options{Client: cl, Policy: PolicyCloseSync, Staging: ledger})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = w.Stop(context.Background()) })

		w.queue.recordCommitTerminalFailure(&CommitEntry{Path: "/f"}, errors.New("old-failure"))
		seq1 := w.queue.PathTerminalFailureSeq("/f")

		h := &bufferingHandle{w: w, path: "/f", flags: uint32(syscall.O_RDWR), landed: true, baseRev: 1, baseSize: 2}
		w.track(h)
		if err := h.Write(context.Background(), 0, []byte("v1")); err != nil {
			t.Fatal(err)
		}

		commitDone := make(chan error, 1)
		go func() {
			h.inlineCommitMu.Lock()
			defer h.inlineCommitMu.Unlock()
			commitDone <- h.commitInline(context.Background())
		}()
		<-inPut
		w.queue.recordCommitTerminalFailure(&CommitEntry{Path: "/f"}, errors.New("newer-failure"))
		seq2 := w.queue.PathTerminalFailureSeq("/f")
		close(releasePut)
		if err := <-commitDone; err != nil {
			t.Fatalf("commitInline failed: %v", err)
		}
		if got := w.queue.PathTerminalFailureSeq("/f"); got != seq2 || seq2 <= seq1 {
			t.Fatalf("newer terminal failure wiped by inline commit: got seq=%d, want seq2=%d (> seq1=%d)", got, seq2, seq1)
		}
	})

	t.Run("mode-outcome-unknown-not-eclipsed-or-resolved", func(t *testing.T) {
		cache, err := staging.NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		ledger, err := staging.NewStaging(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(ledger.Close)

		gen, err := ledger.Pending.PutWithBaseRevAndMode("/f", 3, staging.PendingOverwrite, 1, 0o750, true)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ledger.Pending.MarkConflictIfGeneration("/f", gen); err != nil {
			t.Fatal(err)
		}
		lmeta, ok := ledger.Pending.GetMeta("/f")
		if !ok || lmeta == nil {
			t.Fatal("missing ledger meta")
		}
		lmeta.ModeOutcomeUnknown = true
		raw, err := json.Marshal(lmeta)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(ledger.Pending.Dir()+"/"+staging.HashPath("/f")+".meta", raw, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := ledger.Pending.RecoverFromDisk(); err != nil {
			t.Fatal(err)
		}

		wbGen, _, err := cache.PutWithBaseRevAndModeAndLineageTimingsCacheLineage(
			"/f", []byte("sup"), 3, staging.PendingOverwrite, 1, 0o644, true, "", "", false, 0, nil,
		)
		if err != nil {
			t.Fatal(err)
		}
		cache.MarkSupersedesPendingGen("/f", lmeta.PutGen(), wbGen)

		cq := NewCommitQueue(nil, ledger.Shadow, ledger.Pending, ledger.Journal, 1, 8, "")
		w := &Writeback{opts: Options{Staging: ledger}, wbCache: cache, queue: cq}
		_, track := w.pendingMetaTrack("/f")
		if track != pendingGenQueue {
			t.Fatalf("pendingMetaTrack eclipsed ModeOutcomeUnknown ledger entry: track=%v, want pendingGenQueue", track)
		}
		cq.ResolveSupersededConflict("/f", lmeta.PutGen()+10)
		if !ledger.Pending.HasPending("/f") {
			t.Fatal("ResolveSupersededConflict removed ModeOutcomeUnknown fence")
		}
	})
}

func TestCleanAppendAndCoOpenModeRetirementAndHardlinkLiveMode(t *testing.T) {
	t.Run("open-pending-writable-and-co-open-append-retire-pending-mode-on-landing", func(t *testing.T) {
		backend := testbackend.NewBackend()
		var forbidChmod atomic.Bool
		server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
			if req.Method == http.MethodPost && req.URL.RawQuery == "chmod" && forbidChmod.Load() {
				http.Error(rw, "forbidden", http.StatusForbidden)
				return
			}
			backend.ServeHTTP(rw, req)
		}))
		t.Cleanup(server.Close)

		chain, wb := newReviewDrainStack(t, server.Config.Handler, nil)
		ctx := context.Background()

		// Create /f with 0750 and open a co-open O_APPEND handle before /f lands.
		resCreate, err := chain.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/f", Flags: uint32(syscall.O_CREAT | syscall.O_RDWR), Mode: 0o750})
		if err != nil {
			t.Fatal(err)
		}
		creator := resCreate.Handle
		coAppend := dispatchOpen(t, chain, "/f", uint32(syscall.O_WRONLY|syscall.O_APPEND))
		if err := creator.Write(ctx, 0, []byte("init")); err != nil {
			t.Fatal(err)
		}
		if err := creator.Flush(ctx); err != nil {
			t.Fatal(err)
		}
		// Also open an O_APPEND handle via openPendingWritable while staged in wbCache.
		stagedAppend := dispatchOpen(t, chain, "/f", uint32(syscall.O_WRONLY|syscall.O_APPEND))

		if err := creator.Release(ctx); err != nil {
			t.Fatal(err)
		}
		if err := wb.uploader.WaitIdle(ctx); err != nil {
			t.Fatal(err)
		}

		// External chmod updates remote /f to 0700 after landing.
		if err := newTestClient(server.URL).ChmodCtx(ctx, "/f", 0o700); err != nil {
			t.Fatalf("external ChmodCtx failed: %v", err)
		}
		ga, err := chain.Dispatch(ctx, &fs.Op{Kind: fs.OpGetAttr, Path: "/f"})
		if err != nil || ga.Attr == nil || ga.Attr.Mode&0o777 != 0o700 {
			t.Fatalf("OpGetAttr(/f) after external chmod = %+v (err=%v), want 0700", ga.Attr, err)
		}

		// Closing clean O_APPEND handles under a chmod-forbidden token must not issue ChmodCtx.
		forbidChmod.Store(true)
		if err := coAppend.Release(ctx); err != nil {
			t.Fatalf("coAppend Release failed with stale chmod: %v", err)
		}
		if err := stagedAppend.Release(ctx); err != nil {
			t.Fatalf("stagedAppend Release failed with stale chmod: %v", err)
		}
		node, ok := backend.Node("/f")
		if !ok || node.Mode&0o777 != 0o700 {
			t.Fatalf("remote /f mode reverted by clean append close: %+v", node)
		}
	})

	t.Run("ancestor-adopted-mode-preserved-and-hardlink-alias-livePendingHandleMode", func(t *testing.T) {
		cache, err := staging.NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		g1, _, err := cache.PutWithBaseRevAndModeAndLineageTimingsCacheLineage(
			"/f", []byte("v1"), 2, staging.PendingOverwrite, 1, 0o751, true, "", "", false, 0, nil,
		)
		if err != nil {
			t.Fatal(err)
		}
		_, _, err = cache.PutWithBaseRevAndModeAndLineageTimingsCacheLineage(
			"/f", []byte("v2"), 2, staging.PendingOverwrite, 1, 0o751, true, "", "", false, g1, []uint64{g1},
		)
		if err != nil {
			t.Fatal(err)
		}
		g2Meta, ok := cache.GetMeta("/f")
		if !ok || g2Meta == nil {
			t.Fatal("missing g2 meta")
		}
		hEarly := &bufferingHandle{
			adoptedModeSource: pendingGenCache,
			adoptedModePutGen: g1,
		}
		if m, has := hEarly.stagingModeLocked(g2Meta, pendingGenCache); !has || m != 0o751 {
			t.Fatalf("stagingModeLocked missed ancestor-adopted mode: has=%v mode=%04o, want 0751", has, m)
		}

		inodes := &staticAliasInodeTable{
			byPath: map[string]uint64{"/hl-a": 77, "/hl-b": 77},
			byIno:  map[uint64][]string{77: {"/hl-a", "/hl-b"}},
		}
		w := &Writeback{
			inodes:     inodes,
			liveByPath: make(map[string]map[*bufferingHandle]struct{}),
			liveByObj:  make(map[uint64]map[*bufferingHandle]struct{}),
		}
		hDirtyAlias := &bufferingHandle{
			w:              w,
			path:           "/hl-a",
			flags:          uint32(syscall.O_RDWR),
			dirty:          true,
			modeSeq:        2,
			pendingMode:    0o754,
			hasPendingMode: true,
		}
		w.track(hDirtyAlias)
		if gotMode, gotHas := w.livePendingHandleMode("/hl-b"); !gotHas || gotMode != 0o754 {
			t.Fatalf("livePendingHandleMode(/hl-b) across hardlink alias = (%04o, %v), want (0754, true)", gotMode, gotHas)
		}
	})
}

func TestPostCommitParentDirRenameRacesAndDoubleRenameOrigin(t *testing.T) {
	t.Run("double-rename-preserves-inherited-cache-origin-and-lands-mode", func(t *testing.T) {
		ctx := context.Background()
		backend := testbackend.NewBackend()
		backend.Seed("/c/f", []byte("v1"))
		server := httptest.NewServer(backend)
		defer server.Close()

		cache, err := staging.NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		w, err := New(Options{Client: newTestClient(server.URL), Policy: PolicyCloseSync, WriteCache: cache})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = w.Stop(ctx) }()

		if err := cache.PutWithBaseRevAndMode("/a/f", []byte("v1"), 2, staging.PendingOverwrite, 1, 0o600, true); err != nil {
			t.Fatal(err)
		}
		if !cache.RenamePending("/a/f", "/b/f") {
			t.Fatal("first rename failed")
		}
		bMeta, ok := cache.GetMeta("/b/f")
		if !ok || bMeta == nil {
			t.Fatal("missing /b/f meta")
		}
		h := &bufferingHandle{
			w:                       w,
			path:                    "/b/f",
			flags:                   uint32(syscall.O_RDWR),
			landed:                  true,
			baseRev:                 1,
			baseSize:                2,
			stagedCacheGen:          bMeta.PutGen(),
			stagedToCache:           true,
			supersededPendingGen:    bMeta.PutGen(),
			supersededPendingSource: pendingGenCache,
			cacheAncestorGens:       []uint64{bMeta.PutGen()},
		}
		w.track(h)
		snap := h.capturePostCommitModeSnap("/b/f")
		if !cache.RenamePending("/b/f", "/c/f") {
			t.Fatal("second rename failed")
		}
		w.retarget("/b", "/c")
		cMeta, ok := cache.GetMeta("/c/f")
		if !ok || cMeta == nil {
			t.Fatal("missing /c/f meta")
		}
		w.rebindMovedCacheGen("/c/f", bMeta.PutGen(), cMeta.PutGen())

		if err := h.reconcilePostCommitMode(ctx, 2, snap, false); err != nil {
			t.Fatalf("reconcilePostCommitMode failed: %v", err)
		}
		node, ok := backend.Node("/c/f")
		if !ok || node.Mode&0o777 != 0o600 {
			t.Fatalf("remote mode at /c/f = %04o (ok=%v), want 0600", node.Mode&0o777, ok)
		}
		if cache.HasMeta("/c/f") {
			t.Fatal("expected /c/f wbCache entry retired after mode settled")
		}
	})

	t.Run("zero-mode-gen-cache-entry-preserves-concurrent-chmod-after-rename", func(t *testing.T) {
		ctx := context.Background()
		backend := testbackend.NewBackend()
		backend.Seed("/d1/f", []byte("v1"))
		inChmod := make(chan struct{})
		releaseChmod := make(chan struct{})
		var releaseOnce sync.Once
		unblockChmod := func() { releaseOnce.Do(func() { close(releaseChmod) }) }
		defer unblockChmod()
		var entered sync.Once
		server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && r.URL.RawQuery == "chmod" && strings.HasSuffix(r.URL.Path, "/d1/f") {
				entered.Do(func() { close(inChmod) })
				<-releaseChmod
			}
			backend.ServeHTTP(rw, r)
		}))
		defer server.Close()

		cache, err := staging.NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		w, err := New(Options{Client: newTestClient(server.URL), Policy: PolicyCloseSync, WriteCache: cache})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = w.Stop(ctx) }()

		// Stage without mode so ModeGeneration == 0 (preApplyModeGen == 0).
		if err := cache.PutWithBaseRevAndMode("/d1/f", []byte("v1"), 2, staging.PendingOverwrite, 1, 0, false); err != nil {
			t.Fatal(err)
		}
		m1, _ := cache.GetMeta("/d1/f")
		h := &bufferingHandle{
			w:                       w,
			path:                    "/d1/f",
			flags:                   uint32(syscall.O_RDWR),
			landed:                  true,
			baseRev:                 1,
			baseSize:                2,
			pendingMode:             0o640,
			hasPendingMode:          true,
			modeSeq:                 1,
			stagedCacheGen:          m1.PutGen(),
			stagedToCache:           true,
			supersededPendingGen:    m1.PutGen(),
			supersededPendingSource: pendingGenCache,
			cacheAncestorGens:       []uint64{m1.PutGen()},
		}
		w.track(h)
		snap := h.capturePostCommitModeSnap("/d1/f")
		if snap.inheritedModeGen != 0 {
			t.Fatalf("expected inheritedModeGen=0, got %d", snap.inheritedModeGen)
		}

		errCh := make(chan error, 1)
		go func() {
			errCh <- h.reconcilePostCommitMode(ctx, 2, snap, false)
		}()
		<-inChmod

		if err := newTestClient(server.URL).RenameCtx(ctx, "/d1/f", "/d2/f"); err != nil {
			t.Fatal(err)
		}
		w.retarget("/d1", "/d2")
		if !cache.RenamePending("/d1/f", "/d2/f") {
			t.Fatal("RenamePending failed")
		}
		m2, _ := cache.GetMeta("/d2/f")
		w.rebindMovedCacheGen("/d2/f", m1.PutGen(), m2.PutGen())
		// Concurrent chmod on moved entry transitions ModeGeneration 0 -> >0.
		if err := cache.UpdateMode("/d2/f", 0o751); err != nil {
			t.Fatal(err)
		}
		unblockChmod()
		if rerr := <-errCh; rerr != nil {
			t.Fatalf("reconcilePostCommitMode failed: %v", rerr)
		}

		after, ok := cache.GetMeta("/d2/f")
		if !ok || after == nil || after.Kind != staging.PendingChmod || after.Mode != 0o751 {
			t.Fatalf("concurrent 0->N chmod lost on moved cache entry: %+v (ok=%v)", after, ok)
		}
	})

	t.Run("relock-after-503-skips-stale-mode-when-newer-chmod-settled-and-retires-pre-rename-cache", func(t *testing.T) {
		ctx := context.Background()
		backend := testbackend.NewBackend()
		backend.Seed("/d1/f", []byte("v1"))
		inChmod := make(chan struct{})
		releaseChmod := make(chan struct{})
		var releaseOnce sync.Once
		unblockChmod := func() { releaseOnce.Do(func() { close(releaseChmod) }) }
		defer unblockChmod()
		var failChmod atomic.Bool
		failChmod.Store(true)
		var entered sync.Once
		server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && r.URL.RawQuery == "chmod" && failChmod.Load() {
				entered.Do(func() { close(inChmod) })
				<-releaseChmod
				http.Error(rw, "transient", http.StatusServiceUnavailable)
				return
			}
			backend.ServeHTTP(rw, r)
		}))
		defer server.Close()

		cache, err := staging.NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		w, err := New(Options{Client: newTestClient(server.URL), Policy: PolicyCloseSync, WriteCache: cache})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = w.Stop(ctx) }()

		if err := cache.PutWithBaseRevAndMode("/d1/f", []byte("v1"), 2, staging.PendingOverwrite, 1, 0o600, true); err != nil {
			t.Fatal(err)
		}
		m1, _ := cache.GetMeta("/d1/f")
		h := &bufferingHandle{
			w:                       w,
			path:                    "/d1/f",
			flags:                   uint32(syscall.O_RDWR),
			landed:                  true,
			baseRev:                 1,
			baseSize:                2,
			stagedCacheGen:          m1.PutGen(),
			stagedToCache:           true,
			supersededPendingGen:    m1.PutGen(),
			supersededPendingSource: pendingGenCache,
			cacheAncestorGens:       []uint64{m1.PutGen()},
		}
		w.track(h)
		snap := h.capturePostCommitModeSnap("/d1/f")

		// Hold /d2/f lock so reconcilePostCommitMode pauses in relock while a newer chmod settles.
		d2Unlock := w.pathLocks.lock("/d2/f")
		d2Held := true
		defer func() {
			if d2Held {
				d2Unlock()
			}
		}()

		errCh := make(chan error, 1)
		go func() {
			errCh <- h.reconcilePostCommitMode(ctx, 2, snap, false)
		}()
		<-inChmod

		// Simulate the window between w.retarget and wbCache.RenamePending: /d1/f is still in wbCache!
		if err := newTestClient(server.URL).RenameCtx(ctx, "/d1/f", "/d2/f"); err != nil {
			t.Fatal(err)
		}
		w.retarget("/d1", "/d2")
		unblockChmod()

		// Wait until reconcilePostCommitMode finishes failing applyPostCommitMode and unlocks /d1/f.
		u1 := w.pathLocks.lock("/d1/f")
		u1()
		failChmod.Store(false)

		// Settle a newer mode (0755) remotely on /d2/f and advance h.settledModeSeq > seqSnapshot.
		if err := newTestClient(server.URL).ChmodCtx(ctx, "/d2/f", 0o755); err != nil {
			t.Fatal(err)
		}
		h.mu.Lock()
		h.modeSeq = 5
		h.noteSettledModeSeqLocked(5)
		h.pendingMode, h.hasPendingMode = 0, false
		h.mu.Unlock()

		d2Unlock()
		d2Held = false
		if rerr := <-errCh; rerr != nil {
			t.Fatalf("expected superseded mode error suppressed, got %v", rerr)
		}
		// Pre-RenamePending /d1/f cache entry must already be retired so a subsequent RenamePending is a no-op.
		if cache.HasMeta("/d1/f") || cache.RenamePending("/d1/f", "/d2/f") {
			t.Fatal("stale pre-RenamePending cache entry survived at /d1/f")
		}
		if m, ok := cache.GetMeta("/d2/f"); ok {
			t.Fatalf("stale modeSnapshot persisted over newer settled remote chmod: %+v", m)
		}
		node, ok := backend.Node("/d2/f")
		if !ok || node.Mode&0o777 != 0o755 {
			t.Fatalf("remote mode at /d2/f = %04o (ok=%v), want 0755", node.Mode&0o777, ok)
		}
	})
}
