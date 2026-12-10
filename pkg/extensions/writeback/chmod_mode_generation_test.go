package writeback

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/mem9-ai/drive9/internal/testbackend"
	"github.com/mem9-ai/drive9/pkg/extensions/core"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
)

func TestCommitModeDoesNotBorrowAnotherPendingPayload(t *testing.T) {
	for _, kind := range []string{"newer", "conflict"} {
		t.Run(kind, func(t *testing.T) {
			pending, err := staging.NewPendingIndex(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(pending.Close)
			gen, err := pending.PutWithBaseRevAndMode("/mode", 1, staging.PendingOverwrite, 1, 0o644, true)
			if err != nil {
				t.Fatal(err)
			}
			if kind == "newer" {
				if _, err := pending.PutWithBaseRevAndMode("/mode", 1, staging.PendingOverwrite, 1, 0o755, true); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := pending.UpdateMode("/mode", 0o755); err != nil {
					t.Fatal(err)
				}
				if err := pending.MarkConflict("/mode"); err != nil {
					t.Fatal(err)
				}
			}
			var got atomic.Uint32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req struct {
					Mode uint32 `json:"mode"`
				}
				if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
					t.Error(err)
				}
				got.Store(req.Mode)
				w.WriteHeader(http.StatusOK)
			}))
			t.Cleanup(server.Close)
			cq := NewCommitQueue(newTestClient(server.URL), nil, pending, nil, 1, 8)
			t.Cleanup(cq.DrainAll)
			entry := &CommitEntry{Path: "/mode", Kind: staging.PendingOverwrite, BaseRev: 1, PendingIndexGen: gen, Mode: 0o644, HasMode: true, Size: 1}
			if err := cq.onCommitSuccess(entry, 1, 2); err != nil {
				t.Fatal(err)
			}
			if got.Load() != 0o644 {
				t.Fatalf("remote chmod=%04o, want own payload mode 0644", got.Load())
			}
		})
	}
}

func TestConflictResolutionUsesPayloadGenerationAfterModeChange(t *testing.T) {
	pending, err := staging.NewPendingIndex(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pending.Close)
	gen, err := pending.Put("/mode", 1, staging.PendingOverwrite)
	if err != nil {
		t.Fatal(err)
	}
	if err := pending.UpdateMode("/mode", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := pending.MarkConflict("/mode"); err != nil {
		t.Fatal(err)
	}
	cq := NewCommitQueue(nil, nil, pending, nil, 1, 8)
	t.Cleanup(cq.DrainAll)
	cq.ResolveSupersededConflict("/mode", gen)
	if pending.HasPending("/mode") {
		t.Fatal("superseded payload conflict survived a mode-only generation bump")
	}
}

func TestConflictModeAndChainedTransferKeepOriginalPayload(t *testing.T) {
	s, err := staging.NewStaging(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	if err := s.Shadow.WriteFull("/a", []byte("x"), 0); err != nil {
		t.Fatal(err)
	}
	gen, err := s.Pending.PutWithBaseRevAndMode("/a", 1, staging.PendingNew, 0, 0o640, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Pending.UpdateMode("/a", 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Pending.MarkConflictIfPutGeneration("/a", gen); err != nil {
		t.Fatal(err)
	}
	for _, pair := range [][2]string{{"/a", "/b"}, {"/b", "/c"}} {
		meta, _ := s.Pending.GetMeta(pair[0])
		tx, ok, err := s.Pending.BeginConflictTransfer(pair[0], pair[1], meta.Generation, 0, s.Shadow)
		if err != nil || !ok {
			t.Fatalf("begin %v/%v", ok, err)
		}
		if !tx.MovePayload() {
			t.Fatal("move payload failed")
		}
		if ok, err := tx.Commit(); err != nil || !ok {
			t.Fatalf("commit %v/%v", ok, err)
		}
		if err := s.Pending.UpdateMode(pair[1], 0o700); !errors.Is(err, staging.ErrPendingConflict) {
			t.Fatalf("terminal conflict accepted a later mode: %v", err)
		}
	}
	cq := NewCommitQueue(nil, nil, s.Pending, nil, 1, 8)
	t.Cleanup(cq.DrainAll)
	cq.ResolveSupersededConflict("/c", gen)
	if s.Pending.HasPending("/c") {
		t.Fatal("mode bumps and transfers stranded superseded conflict")
	}
}

func TestModeUnknownUploadFenceIsPayloadSpecific(t *testing.T) {
	for _, scenario := range []string{"matching-unknown", "ordinary-conflict", "unbound-recovery", "different-payload", "new-put"} {
		t.Run(scenario, func(t *testing.T) {
			ledger, err := staging.NewStaging(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(ledger.Close)
			if err := ledger.Shadow.WriteFull("/mode", []byte("x"), 0); err != nil {
				t.Fatal(err)
			}
			gen, err := ledger.Pending.PutWithBaseRevAndMode("/mode", 1, staging.PendingOverwrite, 1, 0o640, true)
			if err != nil {
				t.Fatal(err)
			}
			meta, _ := ledger.Pending.GetMeta("/mode")
			meta.Kind = staging.PendingConflict
			meta.ModeOutcomeUnknown = scenario != "ordinary-conflict"
			raw, err := json.Marshal(meta)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(ledger.Pending.Dir(), staging.HashPath("/mode")+".meta"), raw, 0o600); err != nil {
				t.Fatal(err)
			}
			if err := ledger.Pending.RecoverFromDisk(); err != nil {
				t.Fatal(err)
			}
			if scenario == "new-put" {
				gen, err = ledger.Pending.PutWithBaseRevAndMode("/mode", 1, staging.PendingOverwrite, 1, 0o600, true)
				if err != nil {
					t.Fatal(err)
				}
				newMeta, _ := ledger.Pending.GetMeta("/mode")
				if newMeta.ModeOutcomeUnknown {
					t.Fatal("new payload inherited old unknown outcome")
				}
			}
			if scenario == "unbound-recovery" {
				gen = 0
			}
			if scenario == "different-payload" {
				gen++
			}
			var requests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
				requests.Add(1)
				rw.Header().Set("X-Dat9-Revision", "2")
				rw.WriteHeader(http.StatusOK)
			}))
			t.Cleanup(server.Close)
			cq := NewCommitQueue(newTestClient(server.URL), ledger.Shadow, ledger.Pending, nil, 1, 8)
			t.Cleanup(cq.DrainAll)
			entry := &CommitEntry{Path: "/mode", Kind: staging.PendingOverwrite, Size: 1, BaseRev: 1, PendingIndexGen: gen, Mode: 0o640, HasMode: true}
			err = cq.CommitNow(context.Background(), entry)
			if scenario == "matching-unknown" {
				if !errors.Is(err, errCommitTerminalRecovered) || requests.Load() != 0 {
					t.Fatalf("unknown payload progressed: err=%v requests=%d", err, requests.Load())
				}
				meta, _ = ledger.Pending.GetMeta("/mode")
				if !meta.ModeOutcomeUnknown || meta.Kind != staging.PendingConflict {
					t.Fatal("failed commit cleared the unknown fence")
				}
			} else if err != nil || requests.Load() == 0 {
				t.Fatalf("recovery or independent payload blocked: err=%v requests=%d", err, requests.Load())
			}
		})
	}
}

func TestModeUnknownWorkerDoesNotRetry(t *testing.T) {
	for _, batch := range []bool{false, true} {
		t.Run(map[bool]string{false: "single", true: "batch"}[batch], func(t *testing.T) {
			ledger, err := staging.NewStaging(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(ledger.Close)
			var entries []*CommitEntry
			for _, path := range []string{"/one", "/two"} {
				gen, err := ledger.Pending.PutWithBaseRevAndMode(path, 1, staging.PendingOverwrite, 1, 0o640, true)
				if err != nil {
					t.Fatal(err)
				}
				meta, _ := ledger.Pending.GetMeta(path)
				meta.Kind, meta.ModeOutcomeUnknown = staging.PendingConflict, true
				raw, err := json.Marshal(meta)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(ledger.Pending.Dir(), staging.HashPath(path)+".meta"), raw, 0o600); err != nil {
					t.Fatal(err)
				}
				entries = append(entries, &CommitEntry{Path: path, Kind: staging.PendingOverwrite, Size: 1, BaseRev: 1, PendingIndexGen: gen})
			}
			if err := ledger.Pending.RecoverFromDisk(); err != nil {
				t.Fatal(err)
			}
			var requests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
				requests.Add(1)
				rw.WriteHeader(http.StatusInternalServerError)
			}))
			t.Cleanup(server.Close)
			cq := NewCommitQueue(newTestClient(server.URL), ledger.Shadow, ledger.Pending, nil, 1, 8)
			t.Cleanup(cq.DrainAll)
			perf := newEnabledPerfForTests()
			cq.SetPerfCounters(perf)
			if batch {
				cq.commitBatch(entries)
			} else {
				cq.commitOne(entries[0])
			}
			if perf.commitRetry.load() != 0 || requests.Load() != 0 {
				t.Fatalf("terminal mode uncertainty retried or uploaded: retries=%d requests=%d", perf.commitRetry.load(), requests.Load())
			}
			for _, entry := range entries {
				meta, ok := ledger.Pending.GetMeta(entry.Path)
				if !ok || !meta.ModeOutcomeUnknown || meta.Kind != staging.PendingConflict {
					t.Fatalf("lost unknown payload fence: %+v", meta)
				}
			}
		})
	}
}

func TestParentDirRenamePreservesNewerChildFlushAndCarriesSourceMode(t *testing.T) {
	for _, state := range []string{"ordinary", "ordinary-mode", "conflict", "unknown"} {
		t.Run(state, func(t *testing.T) {
			ctx := context.Background()
			backend := testbackend.NewBackend()
			ch, w, cache := newWriteCacheStack(t, PolicyWriteBack, backend)
			defer func() { _ = w.Stop(ctx) }()
			term, err := core.New(w.opts.Client, core.Options{})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpMkdir, Path: "/tree", Mode: 0o755}); err != nil {
				t.Fatal(err)
			}
			old := open(t, ch, "/tree/f")
			if err := old.Write(ctx, 0, []byte("OLD")); err != nil {
				t.Fatal(err)
			}
			if err := old.Flush(ctx); err != nil {
				t.Fatal(err)
			}
			if state == "ordinary-mode" {
				if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/tree/f", HasMode: true, Mode: 0o750}); err != nil {
					t.Fatal(err)
				}
			}
			meta, ok := cache.GetMeta("/tree/f")
			if !ok {
				t.Fatal("missing old stage")
			}
			switch state {
			case "conflict":
				meta.Kind = staging.PendingConflict
				cache.PublishMeta(*meta)
			case "unknown":
				meta.ModeOutcomeUnknown = true
				cache.PublishMeta(*meta)
			}
			var dstGen uint64
			var child fs.Handle
			_, err = w.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/tree", Path2: "/shrub"}, func(ctx context.Context, op *fs.Op) (fs.Result, error) {
				res, rerr := term.Do(ctx, op, nil)
				if rerr != nil {
					return res, rerr
				}
				child = open(t, ch, "/shrub/f")
				if err := child.Write(ctx, 0, []byte("NEW")); err != nil {
					t.Fatal(err)
				}
				if err := child.Flush(ctx); err != nil {
					t.Fatal(err)
				}
				m, ok := cache.GetMeta("/shrub/f")
				if !ok || m.PutGen() <= meta.PutGen() {
					t.Fatal("missing newer stage")
				}
				dstGen = m.PutGen()
				return res, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			got, err := os.ReadFile(cache.DatFile("/shrub/f"))
			after, _ := cache.GetMeta("/shrub/f")
			if err != nil || string(got) != "NEW" || after == nil || after.PutGen() != dstGen {
				t.Fatalf("new child Flush gen=%d; after rename .dat=%q err=%v meta=%+v", dstGen, got, err, after)
			}
			switch state {
			case "ordinary":
				if cache.HasMeta("/tree/f") {
					t.Fatal("superseded ordinary source survived at /tree/f")
				}
			case "ordinary-mode":
				if cache.HasMeta("/tree/f") {
					t.Fatal("superseded mode-bearing source survived at /tree/f")
				}
				if !after.HasMode || after.Mode != 0o750 {
					t.Fatalf("newer child flush lost confirmed source mode: %+v", after)
				}
			case "conflict", "unknown":
				srcAfter, ok := cache.GetMeta("/tree/f")
				if !ok || srcAfter == nil || srcAfter.Kind != staging.PendingConflict {
					t.Fatalf("expected unrecovered terminal witness preserved at /tree/f, got %+v (ok=%v)", srcAfter, ok)
				}
				termErr := w.pathTerminalFailure("/shrub/f")
				if termErr == nil || (state == "unknown" && !errors.Is(termErr, staging.ErrModeUpdateOutcomeUnknown)) {
					t.Fatalf("expected terminal failure fence on /shrub/f (%s), got %v", state, termErr)
				}
				if syncErr := child.Sync(ctx); syncErr == nil {
					t.Fatalf("expected child.Sync to fail closed on /shrub/f (%s)", state)
				}
			}
			if child != nil {
				_ = child.Release(ctx)
			}
			_ = old.Release(ctx)
		})
	}
}

func TestTransferredConflictIdentityExcludesUnrelatedInterveningGeneration(t *testing.T) {
	st, err := staging.NewStaging(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(st.Close)
	put := func(p, data string, mode uint32) uint64 {
		t.Helper()
		if err := st.Shadow.WriteFull(p, []byte(data), 1); err != nil {
			t.Fatal(err)
		}
		g, err := st.Pending.PutWithBaseRevAndMode(p, int64(len(data)), staging.PendingOverwrite, 1, mode, true)
		if err != nil {
			t.Fatal(err)
		}
		return g
	}
	move := func(a, b string) *staging.WriteBackMeta {
		t.Helper()
		m, _ := st.Pending.GetMeta(a)
		tx, ok, err := st.Pending.BeginConflictTransfer(a, b, m.Generation, 0, st.Shadow)
		if err != nil || !ok {
			t.Fatalf("begin: %v %v", ok, err)
		}
		if !tx.MovePayload() {
			t.Fatal("move payload")
		}
		if ok, err := tx.Commit(); !ok || err != nil {
			t.Fatalf("commit: %v %v", ok, err)
		}
		m, _ = st.Pending.GetMeta(b)
		return m
	}
	origin := put("/a", "aaa", 0o750)
	if ok, err := st.Pending.MarkConflictIfGeneration("/a", origin); !ok || err != nil {
		t.Fatalf("mark: %v %v", ok, err)
	}
	originalMeta, _ := st.Pending.GetMeta("/a")
	intermediate := move("/a", "/b")
	unrelated := put("/other", "zzz", 0o600)
	unrelatedMeta, _ := st.Pending.GetMeta("/other")
	latest := move("/b", "/c")

	records := map[uint64]*staging.WriteBackMeta{
		origin:                originalMeta,
		intermediate.PutGen(): intermediate,
		unrelated:             unrelatedMeta,
		latest.PutGen():       latest,
	}
	for _, tc := range []struct {
		name       string
		generation uint64
		want       bool
	}{
		{"original", origin, true},
		{"intermediate", intermediate.PutGen(), true},
		{"unrelated", unrelated, false},
		{"current", latest.PutGen(), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := &bufferingHandle{}
			h.adoptPendingPayloadMetaLocked(records[tc.generation], pendingGenQueue)
			got := h.containsPendingPayloadLocked(latest, pendingGenQueue)
			mode, has := h.stagingModeLocked(latest, pendingGenQueue)
			sup := latest.SupersededByQueueGen(tc.generation, 0)
			if got != tc.want || has != tc.want || sup != tc.want || (has && mode != 0o750) {
				t.Fatalf("handle=%d contains=%v sup=%v hasMode=%v mode=%04o; want=%v", tc.generation, got, sup, has, mode, tc.want)
			}
		})
	}

	// Uncontained post-commit inspection across rename (!samePath) with non-zero
	// inheritedGen must fail closed on a moved PendingConflict and ignore unrelated conflicts.
	w, hUncontained := chmodTestHandle(t, st)
	hUncontained.path = "/c"
	if _, err := hUncontained.inspectPostCommitStaging("/c", postCommitModeSnap{
		commitPath:            "/a",
		inheritedTrack:        pendingGenQueue,
		inheritedPutGen:       origin,
		inheritedOriginPutGen: origin,
		inheritedGen:          origin,
	}); !errors.Is(err, errCommitTerminalRecovered) {
		t.Fatalf("expected renamed uncontained PendingConflict to fail closed, got %v", err)
	}
	if view, err := hUncontained.inspectPostCommitStaging("/c", postCommitModeSnap{
		commitPath:            "/other-gone",
		inheritedTrack:        pendingGenQueue,
		inheritedPutGen:       unrelated,
		inheritedOriginPutGen: unrelated,
		inheritedGen:          unrelated,
	}); err != nil || view.hasLiveInherited {
		t.Fatalf("unrelated handle matched foreign transferred conflict: view=%+v err=%v", view, err)
	}
	_ = w
}

func TestAcknowledgeCreateAndObjGenStagePreserveUnappliedPendingModes(t *testing.T) {
	_, w, _ := newWriteCacheStack(t, PolicyWriteBack, testbackend.NewBackend())
	defer func() { _ = w.Stop(context.Background()) }()

	hAdoptedQueue := &bufferingHandle{
		w:                 w,
		path:              "/f",
		objGen:            21,
		isNew:             true,
		flags:             uint32(syscall.O_RDWR),
		pendingMode:       0o700,
		hasPendingMode:    true,
		modeSeq:           1,
		adoptedModePutGen: 10,
		adoptedModeGen:    11,
		adoptedModeSource: pendingGenQueue,
	}
	hAdoptedCache := &bufferingHandle{
		w:                 w,
		path:              "/f",
		objGen:            21,
		isNew:             true,
		flags:             uint32(syscall.O_RDWR),
		pendingMode:       0o750,
		hasPendingMode:    true,
		modeSeq:           1,
		adoptedModePutGen: 20,
		adoptedModeGen:    21,
		adoptedModeSource: pendingGenCache,
	}
	hNewSibling := &bufferingHandle{
		w:              w,
		path:           "/f",
		objGen:         21,
		isNew:          true,
		flags:          uint32(syscall.O_RDWR),
		pendingMode:    0o711,
		hasPendingMode: true,
		modeSeq:        1,
	}
	w.track(hAdoptedQueue)
	w.track(hAdoptedCache)
	w.track(hNewSibling)

	// Modeless PendingNew stage must not disarm an unlanded isNew sibling's pendingMode.
	w.acknowledgeObjGenStageWithMode(21, 20, pendingGenCache, false, 0, 0, true, true, nil)
	w.acknowledgeObjGenStageWithMode(21, 10, pendingGenQueue, false, 0, 0, true, true, nil)
	if !hNewSibling.hasPendingMode || hNewSibling.pendingMode != 0o711 {
		t.Fatalf("unlanded isNew sibling pendingMode wiped on stage: has=%v mode=%04o", hNewSibling.hasPendingMode, hNewSibling.pendingMode)
	}

	// Upload finishing with appliedModeGen == 0 must not retire adoptedModeGen > 0.
	w.acknowledgeUploadedCreateWithMode("/f", 1, 10, pendingGenQueue, 0, true, 0)
	if !hAdoptedQueue.hasPendingMode || hAdoptedQueue.pendingMode != 0o700 {
		t.Fatalf("adopted queue mode retired by appliedModeGen=0: has=%v mode=%04o", hAdoptedQueue.hasPendingMode, hAdoptedQueue.pendingMode)
	}
	hAdoptedCache.isNew = true
	hAdoptedCache.landed = false
	w.acknowledgeUploadedCreateWithMode("/f", 1, 20, pendingGenCache, 20, true, 0)
	if !hAdoptedCache.hasPendingMode || hAdoptedCache.pendingMode != 0o750 {
		t.Fatalf("adopted cache mode retired by appliedModeGen=0: has=%v mode=%04o", hAdoptedCache.hasPendingMode, hAdoptedCache.pendingMode)
	}

	// Once the upload actually applies >= adoptedModeGen, pendingMode is retired.
	w.acknowledgeUploadedCreateWithMode("/f", 2, 10, pendingGenQueue, 0, true, 11)
	w.acknowledgeUploadedCreateWithMode("/f", 2, 20, pendingGenCache, 20, true, 21)
	if hAdoptedQueue.hasPendingMode || hAdoptedCache.hasPendingMode {
		t.Fatalf("expected applied mode generations to retire pendingMode: queue=%v cache=%v", hAdoptedQueue.hasPendingMode, hAdoptedCache.hasPendingMode)
	}
}

func TestPostCommitZeroSeqSettledFenceAndChmodHandleConcurrentTransitions(t *testing.T) {
	t.Run("zero-seqSnapshot-respects-concurrent-settled-mode-over-carriedOldChmod", func(t *testing.T) {
		ctx := context.Background()
		backend := testbackend.NewBackend()
		backend.Seed("/d2/f", []byte("ab"))

		enteredApply := make(chan struct{})
		releaseApply := make(chan struct{})
		var releaseOnce sync.Once
		unblockApply := func() { releaseOnce.Do(func() { close(releaseApply) }) }
		defer unblockApply()

		cache, err := staging.NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		var m1PutGen atomic.Uint64
		var once sync.Once
		server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && r.URL.RawQuery == "chmod" {
				once.Do(func() {
					_, _ = cache.UpdateModeIfPutGeneration("/d1/f", m1PutGen.Load(), 0o700)
					close(enteredApply)
					<-releaseApply
				})
			}
			backend.ServeHTTP(rw, r)
		}))
		defer server.Close()

		w, err := New(Options{Client: newTestClient(server.URL), Policy: PolicyCloseSync, WriteCache: cache})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = w.Stop(ctx) }()

		if err := cache.PutWithBaseRevAndMode("/d1/f", []byte("a"), 1, staging.PendingOverwrite, 1, 0o640, true); err != nil {
			t.Fatal(err)
		}
		m1, ok := cache.GetMeta("/d1/f")
		if !ok || m1 == nil {
			t.Fatal("missing /d1/f cache entry")
		}
		m1PutGen.Store(m1.PutGen())

		// Handle starts with modeSeq == 0 and settledModeSeq == 0 (seqSnapshot == 0).
		h := &bufferingHandle{
			w:              w,
			path:           "/d1/f",
			flags:          uint32(syscall.O_RDWR),
			baseRev:        1,
			landed:         true,
			stagedCacheGen: m1.PutGen(),
		}
		w.track(h)
		snap := h.capturePostCommitModeSnap("/d1/f")

		retargetHold := w.pathLocks.lock("/d2/f")
		retargetHeld := true
		defer func() {
			if retargetHeld {
				retargetHold()
			}
		}()

		errCh := make(chan error, 1)
		go func() {
			errCh <- h.reconcilePostCommitMode(ctx, 2, snap, false)
		}()
		<-enteredApply
		w.retarget("/d1/f", "/d2/f")
		unblockApply()

		u1 := w.pathLocks.lock("/d1/f")
		u1()
		if err := w.opts.Client.ChmodCtx(ctx, "/d2/f", 0o755); err != nil {
			t.Fatal(err)
		}
		h.mu.Lock()
		h.modeSeq = 1
		h.noteSettledModeSeqLocked(1)
		h.mu.Unlock()
		retargetHeld = false
		retargetHold()

		if err := <-errCh; err != nil {
			t.Fatalf("reconcilePostCommitMode failed: %v", err)
		}
		if cache.HasMeta("/d2/f") {
			m, _ := cache.GetMeta("/d2/f")
			t.Fatalf("stale carriedOldMode persisted over newer settled 0755: %+v", m)
		}
	})

	t.Run("chmodHandle-preserves-mode-across-concurrent-retarget-and-unlink", func(t *testing.T) {
		ctx := context.Background()
		backend := testbackend.NewBackend()
		_, w, cache := newWriteCacheStack(t, PolicyWriteBack, backend)
		defer func() { _ = w.Stop(ctx) }()

		setGate := func(fn func()) func() {
			reached := make(chan struct{})
			proceed := make(chan struct{})
			hook := func(gate string) {
				if gate == "chmod:beforePendingMode" {
					close(reached)
					<-proceed
				}
			}
			w.testGateHook.Store(&hook)
			return func() {
				<-reached
				fn()
				w.testGateHook.Store(nil)
				close(proceed)
			}
		}

		// 1) Dirty handle retargeted by parent-dir OpRename before chmodPendingMode relocks /d2/f and updates pendingMode.
		if err := cache.Put("/d1/f", []byte("x"), 1, staging.PendingNew); err != nil {
			t.Fatal(err)
		}
		hDirty := &bufferingHandle{
			w:              w,
			path:           "/d1/f",
			isNew:          true,
			dirty:          true,
			flags:          uint32(syscall.O_RDWR),
			pendingMode:    0o600,
			hasPendingMode: true,
			modeSeq:        1,
		}
		w.track(hDirty)
		triggerDirty := setGate(func() { w.retarget("/d1/f", "/d2/f") })
		done := make(chan error, 1)
		go func() {
			_, _, err := w.chmodHandle(ctx, ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/d1/f", Handle: hDirty, HasMode: true, Mode: 0o755}, hDirty)
			done <- err
		}()
		triggerDirty()
		if err := <-done; err != nil {
			t.Fatalf("fchmod across retarget failed: %v", err)
		}
		if !hDirty.hasPendingMode || hDirty.pendingMode != 0o755 {
			t.Fatalf("dirty retargeted handle kept stale mode: has=%v mode=%04o", hDirty.hasPendingMode, hDirty.pendingMode)
		}
		if oldM, ok := cache.GetMeta("/d1/f"); !ok || oldM.HasMode {
			t.Fatalf("retargeted fchmod mutated replacement /d1/f cache entry: %+v", oldM)
		}

		// 2) fchmod on handle unlinked while waiting on modeMu keeps 0711 locally without mutating /u1 cache.
		if err := cache.Put("/u1", []byte("x"), 1, staging.PendingNew); err != nil {
			t.Fatal(err)
		}
		hFDUnlink := &bufferingHandle{w: w, path: "/u1", isNew: true, flags: uint32(syscall.O_RDWR)}
		w.track(hFDUnlink)
		triggerU1 := setGate(func() {
			hFDUnlink.mu.Lock()
			hFDUnlink.unlinked = true
			hFDUnlink.mu.Unlock()
		})
		doneU1 := make(chan error, 1)
		go func() {
			_, _, err := w.chmodHandle(ctx, ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/u1", Handle: hFDUnlink, HasMode: true, Mode: 0o711}, hFDUnlink)
			doneU1 <- err
		}()
		triggerU1()
		if err := <-doneU1; err != nil {
			t.Fatalf("fchmod across unlink failed: %v", err)
		}
		if !hFDUnlink.hasPendingMode || hFDUnlink.pendingMode != 0o711 {
			t.Fatalf("unlinked fd lost fchmod: has=%v mode=%04o", hFDUnlink.hasPendingMode, hFDUnlink.pendingMode)
		}
		if u1M, ok := cache.GetMeta("/u1"); !ok || u1M.HasMode {
			t.Fatalf("unlinked fchmod mutated /u1 replacement cache entry: %+v", u1M)
		}

		// 3) Pathname chmod whose handle is unlinked returns handled=false without mutating /u2 cache.
		if err := cache.Put("/u2", []byte("x"), 1, staging.PendingNew); err != nil {
			t.Fatal(err)
		}
		hPathUnlink := &bufferingHandle{w: w, path: "/u2", isNew: true, flags: uint32(syscall.O_RDWR)}
		w.track(hPathUnlink)
		triggerU2 := setGate(func() {
			hPathUnlink.mu.Lock()
			hPathUnlink.unlinked = true
			hPathUnlink.mu.Unlock()
		})
		type pathRes struct {
			handled bool
			err     error
		}
		doneU2 := make(chan pathRes, 1)
		go func() {
			_, handled, err := w.chmodHandle(ctx, ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/u2", HasMode: true, Mode: 0o700}, hPathUnlink)
			doneU2 <- pathRes{handled: handled, err: err}
		}()
		triggerU2()
		gotU2 := <-doneU2
		if gotU2.err != nil || gotU2.handled || hPathUnlink.hasPendingMode {
			t.Fatalf("pathname chmod across unlink = %+v, handle hasPendingMode=%v; want handled=false", gotU2, hPathUnlink.hasPendingMode)
		}
		if u2M, ok := cache.GetMeta("/u2"); !ok || u2M.HasMode {
			t.Fatalf("unlinked pathname chmod mutated /u2 cache entry via stale handle: %+v", u2M)
		}
	})
}

func TestAdoptedModeSyncDurabilityAndRenameEdgeInvariants(t *testing.T) {
	t.Run("rename-mode-persist-failure-fences-sync-and-pending-chmod-dst-keeps-src-data", func(t *testing.T) {
		ctx := context.Background()
		backend := testbackend.NewBackend()
		ch, w, cache := newWriteCacheStack(t, PolicyWriteBack, backend)
		defer func() { _ = w.Stop(ctx) }()
		term, err := core.New(w.opts.Client, core.Options{})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpMkdir, Path: "/tree", Mode: 0o755}); err != nil {
			t.Fatal(err)
		}
		old := open(t, ch, "/tree/f")
		if err := old.Write(ctx, 0, []byte("OLD")); err != nil {
			t.Fatal(err)
		}
		if err := old.Flush(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/tree/f", HasMode: true, Mode: 0o750}); err != nil {
			t.Fatal(err)
		}
		var dstGen uint64
		var child fs.Handle
		_, err = w.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/tree", Path2: "/shrub"}, func(ctx context.Context, op *fs.Op) (fs.Result, error) {
			res, rerr := term.Do(ctx, op, nil)
			if rerr != nil {
				return res, rerr
			}
			child = open(t, ch, "/shrub/f")
			if err := child.Write(ctx, 0, []byte("NEW")); err != nil {
				t.Fatal(err)
			}
			if err := child.Flush(ctx); err != nil {
				t.Fatal(err)
			}
			m, _ := cache.GetMeta("/shrub/f")
			dstGen = m.PutGen()
			dir := filepath.Dir(cache.MetaFile("/shrub/f"))
			if err := os.Chmod(dir, 0o555); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.Chmod(dir, 0o755) })
			return res, nil
		})
		_ = os.Chmod(filepath.Dir(cache.MetaFile("/shrub/f")), 0o755)
		if err != nil {
			t.Fatal(err)
		}
		if probe, perr := os.CreateTemp(filepath.Dir(cache.MetaFile("/shrub/f")), "probe"); perr == nil {
			_ = probe.Close()
			_ = os.Remove(probe.Name())
		}
		after, ok := cache.GetMeta("/shrub/f")
		if !ok || after.PutGen() != dstGen {
			t.Fatalf("expected dstGen %d preserved, got %+v", dstGen, after)
		}
		if os.Geteuid() != 0 {
			if syncErr := child.Sync(ctx); syncErr == nil {
				t.Fatal("expected Sync to fail closed after read-only mode migration failure")
			}
		}
		_ = child.Release(ctx)
		_ = old.Release(ctx)

		// Payload-bearing source moved onto payload-less PendingChmod destination keeps source .dat + newer mode.
		c2, err := staging.NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		if err := c2.PutWithBaseRevAndMode("/src", []byte("DATA"), 4, staging.PendingOverwrite, 1, 0o600, true); err != nil {
			t.Fatal(err)
		}
		if _, ok, err := c2.InstallPendingChmod("/dst", 4, 0o755, 9); err != nil || !ok {
			t.Fatalf("InstallPendingChmod: ok=%v err=%v", ok, err)
		}
		if !c2.RenamePendingIfDstNotNewer("/src", "/dst") {
			t.Fatal("expected data-bearing source to replace payload-less PendingChmod destination")
		}
		gotBytes, rerr := os.ReadFile(c2.DatFile("/dst"))
		dm, _ := c2.GetMeta("/dst")
		if rerr != nil || string(gotBytes) != "DATA" || dm == nil || dm.Kind == staging.PendingChmod || dm.Mode != 0o755 || dm.SupersedesPendingGen != 9 {
			t.Fatalf("merged PendingChmod destination = bytes=%q err=%v meta=%+v", gotBytes, rerr, dm)
		}
	})

	t.Run("adopted-mode-sync-and-post-commit-superseded-cache-retirement", func(t *testing.T) {
		ctx := context.Background()
		backend := testbackend.NewBackend()
		ch, w, cache := newWriteCacheStack(t, PolicyWriteBack, backend)
		defer func() { _ = w.Stop(ctx) }()

		// 1) chmodPendingMode stamps fresh post-update ModeGeneration, and sibling Sync uploads wbCache.
		h1 := open(t, ch, "/sync-sib")
		h2 := open(t, ch, "/sync-sib")
		if err := h1.Write(ctx, 0, []byte("payload")); err != nil {
			t.Fatal(err)
		}
		if err := h1.Flush(ctx); err != nil {
			t.Fatal(err)
		}
		mBefore, ok := cache.GetMeta("/sync-sib")
		if !ok || mBefore == nil {
			t.Fatal("expected /sync-sib in wbCache")
		}
		if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/sync-sib", Handle: h2, HasMode: true, Mode: 0o750}); err != nil {
			t.Fatal(err)
		}
		bh2 := writebackHandleOf(h2)
		mAfter, _ := cache.GetMeta("/sync-sib")
		if bh2.adoptedModeGen == 0 || bh2.adoptedModeGen != mAfter.ModeGeneration || bh2.stagedToCache {
			t.Fatalf("expected fresh ModeGeneration on bh2: adopted=%d meta=%d staged=%v", bh2.adoptedModeGen, mAfter.ModeGeneration, bh2.stagedToCache)
		}
		if err := h2.Sync(ctx); err != nil {
			t.Fatalf("h2.Sync failed: %v", err)
		}
		if node, landed := backend.Node("/sync-sib"); !landed || node.Mode&0o777 != 0o750 || string(node.Data) != "payload" {
			t.Fatalf("h2.Sync did not upload adopted wbCache entry: landed=%v node=%+v", landed, node)
		}
		_ = h2.Release(ctx)
		_ = h1.Release(ctx)

		// 1b) Non-writeback PolicyCloseSync Release uploads wbCache when handle mode was retired into adoptedModePutGen.
		chCS, wCS, cacheCS := newWriteCacheStack(t, PolicyCloseSync, backend)
		defer func() { _ = wCS.Stop(ctx) }()
		if err := cacheCS.Put("/rel-adopted", []byte("rel-data"), 8, staging.PendingNew); err != nil {
			t.Fatal(err)
		}
		hRel := open(t, chCS, "/rel-adopted")
		if _, err := chCS.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/rel-adopted", Handle: hRel, HasMode: true, Mode: 0o740}); err != nil {
			t.Fatal(err)
		}
		if err := hRel.Release(ctx); err != nil {
			t.Fatalf("PolicyCloseSync Release failed: %v", err)
		}
		if node, landed := backend.Node("/rel-adopted"); !landed || node.Mode&0o777 != 0o740 || string(node.Data) != "rel-data" {
			t.Fatalf("PolicyCloseSync Release did not upload adopted wbCache entry: landed=%v node=%+v", landed, node)
		}

		// 2) Superseded wbCache mode is retired (not promoted to PendingChmod) when newer chmod already settled on h.
		backend.Seed("/sup", []byte("init"))
		if err := w.opts.Client.ChmodCtx(ctx, "/sup", 0o755); err != nil {
			t.Fatal(err)
		}
		if err := cache.PutWithBaseRevAndMode("/sup", []byte("init"), 4, staging.PendingOverwrite, 1, 0o600, true); err != nil {
			t.Fatal(err)
		}
		supMeta, _ := cache.GetMeta("/sup")
		hSup := &bufferingHandle{
			w:              w,
			path:           "/sup",
			flags:          uint32(syscall.O_RDWR),
			landed:         true,
			baseRev:        1,
			stagedCacheGen: supMeta.PutGen(),
		}
		w.track(hSup)
		snapSup := hSup.capturePostCommitModeSnap("/sup")
		hSup.mu.Lock()
		hSup.modeSeq = 1
		hSup.noteSettledModeSeqLocked(1)
		hSup.mu.Unlock()
		if err := hSup.reconcilePostCommitMode(ctx, 4, snapSup, false); err != nil {
			t.Fatalf("reconcilePostCommitMode failed: %v", err)
		}
		if cache.HasMeta("/sup") {
			m, _ := cache.GetMeta("/sup")
			t.Fatalf("superseded wbCache mode resurrected as PendingChmod: %+v", m)
		}
		if node, ok := backend.Node("/sup"); !ok || node.Mode&0o777 != 0o755 {
			t.Fatalf("superseded wbCache mode clobbered remote 0755: %+v", node)
		}
	})

	t.Run("explicit-chmod-bypasses-contained-or-superseded-disk-conflict", func(t *testing.T) {
		ctx := context.Background()
		backend := testbackend.NewBackend()
		backend.Seed("/disk-conf", []byte("ok"))
		st, err := staging.NewStaging(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(st.Close)
		server := httptest.NewServer(backend)
		t.Cleanup(server.Close)
		w, err := New(Options{Client: newTestClient(server.URL), Policy: PolicyWriteSync, Staging: st})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = w.Stop(ctx) }()

		if err := st.Shadow.WriteFull("/disk-conf", []byte("old"), 1); err != nil {
			t.Fatal(err)
		}
		cGen, err := st.Pending.PutWithBaseRevAndMode("/disk-conf", 3, staging.PendingOverwrite, 1, 0o600, true)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := st.Pending.MarkConflictIfGeneration("/disk-conf", cGen); err != nil {
			t.Fatal(err)
		}
		h := &bufferingHandle{
			w:                       w,
			path:                    "/disk-conf",
			flags:                   uint32(syscall.O_RDWR),
			landed:                  true,
			baseRev:                 2,
			postCommitSupersedesGen: cGen,
		}
		w.track(h)
		if _, handled, err := w.chmodHandle(ctx, ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/disk-conf", Handle: h, HasMode: true, Mode: 0o711}, h); err != nil || !handled {
			t.Fatalf("explicit fchmod blocked by superseded disk conflict: handled=%v err=%v", handled, err)
		}
		if st.Pending.HasPending("/disk-conf") {
			t.Fatal("expected superseded disk PendingConflict retired after explicit chmod settled")
		}
		if node, ok := backend.Node("/disk-conf"); !ok || node.Mode&0o777 != 0o711 {
			t.Fatalf("remote mode after explicit chmod = %+v, want 0711", node)
		}

		// Late chmod journaled onto entry.PendingIndexGen after initial mode loop applies before RemoveIfGeneration.
		if err := st.Shadow.WriteFull("/late-q", []byte("q"), 1); err != nil {
			t.Fatal(err)
		}
		qGen, err := st.Pending.PutWithBaseRevAndMode("/late-q", 1, staging.PendingNew, 0, 0o700, true)
		if err != nil {
			t.Fatal(err)
		}
		var lateInjected sync.Once
		prevOnSuccess := w.queue.OnSuccess
		w.queue.OnSuccess = func(e *CommitEntry, rev int64) {
			if prevOnSuccess != nil {
				prevOnSuccess(e, rev)
			}
			lateInjected.Do(func() {
				_, _, _ = st.Pending.UpdateModeMetaIfPutGeneration("/late-q", qGen, 0o755)
			})
		}
		if err := w.queue.CommitNow(ctx, &CommitEntry{Path: "/late-q", Kind: staging.PendingNew, Size: 1, PendingIndexGen: qGen, OriginPutGen: qGen, Mode: 0o700, HasMode: true}); err != nil {
			t.Fatalf("CommitNow with late mode update failed: %v", err)
		}
		if st.Pending.HasPending("/late-q") {
			t.Fatal("expected /late-q PendingIndex entry retired after applying late mode")
		}
		if node, ok := backend.Node("/late-q"); !ok || node.Mode&0o777 != 0o755 {
			t.Fatalf("expected late mode 0755 applied before PendingIndex removal, got %+v", node)
		}
	})
}
