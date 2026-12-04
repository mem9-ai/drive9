package writeback

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/internal/testbackend"
	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/extensions/core"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
)

func chmodCommitClient(t *testing.T) (*client.Client, *atomic.Uint32) {
	t.Helper()
	mode := &atomic.Uint32{}
	mode.Store(0o640)
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		rw.Header().Set("X-Dat9-Revision", "2")
		if r.Method == http.MethodPost && r.URL.RawQuery == "chmod" {
			var req struct {
				Mode uint32 `json:"mode"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Error(err)
			}
			mode.Store(req.Mode)
		} else if r.Method == http.MethodHead {
			rw.Header().Set("X-Dat9-Mode", strconv.FormatUint(uint64(mode.Load()), 10))
		}
		rw.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)
	cl := newTestClient(server.URL)
	cl.SetSmallFileThresholdForTests(1 << 20)
	return cl, mode
}

func TestFchmodJournalsCurrentPathAfterRename(t *testing.T) {
	for _, track := range []string{"ledger", "cache"} {
		t.Run(track, func(t *testing.T) {
			ledger, err := staging.NewStaging(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(ledger.Close)
			w, h := chmodTestHandle(t, ledger)
			h.isNew = false
			h.landed = true
			cl, remote := chmodCommitClient(t)
			w.opts.Client = cl
			w.retarget("/mode", "/moved")
			bus := fs.NewEventBus()
			w.opts.Events = bus
			var changedPath string
			t.Cleanup(bus.On(fs.EventWrite, func(e fs.Event) { changedPath = e.Path }))
			var gen uint64
			var cache *staging.WriteBackCache
			if track == "ledger" {
				gen, err = ledger.Pending.PutWithBaseRevAndMode("/moved", 1, staging.PendingOverwrite, 1, 0o640, true)
			} else {
				w.opts.Staging = nil
				cache, err = staging.NewWriteBackCache(t.TempDir())
				if err == nil {
					err = cache.PutWithBaseRevAndMode("/moved", []byte("x"), 1, staging.PendingOverwrite, 1, 0o640, true)
				}
				w.wbCache = cache
			}
			if err != nil {
				t.Fatal(err)
			}
			_, err = w.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/mode", Handle: h, HasMode: true, Mode: 0o600}, func(context.Context, *fs.Op) (fs.Result, error) {
				t.Error("unexpected fallback")
				return fs.Result{}, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if changedPath != "/moved" {
				t.Fatalf("mode invalidation targeted %q, want current descriptor path", changedPath)
			}
			if track == "ledger" {
				cq := NewCommitQueue(cl, nil, ledger.Pending, nil, 1, 8)
				t.Cleanup(cq.DrainAll)
				if err := cq.onCommitSuccess(&CommitEntry{Path: "/moved", Kind: staging.PendingOverwrite, BaseRev: 1, PendingIndexGen: gen, Mode: 0o640, HasMode: true, Size: 1}, 1, 2); err != nil {
					t.Fatal(err)
				}
			} else {
				up := NewWriteBackUploader(cl, cache, 1)
				up.Submit("/moved")
				up.DrainAll()
			}
			if remote.Load() != 0o600 {
				t.Fatalf("old queued permissions clobbered fchmod: %04o", remote.Load())
			}
		})
	}
}

func TestChmodTargetsSupersedingCacheBeforeOlderLedger(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(map[bool]string{false: "success", true: "cache-error"}[fail], func(t *testing.T) {
			ledger, err := staging.NewStaging(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(ledger.Close)
			w, h := chmodTestHandle(t, ledger)
			h.isNew = false
			h.landed = true
			h.pendingMode, h.hasPendingMode = 0o640, true
			cl, remote := chmodCommitClient(t)
			w.opts.Client = cl
			gen, err := ledger.Pending.PutWithBaseRevAndMode("/mode", 1, staging.PendingOverwrite, 1, 0o640, true)
			if err != nil {
				t.Fatal(err)
			}
			cache, err := staging.NewWriteBackCache(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			if err := cache.PutWithBaseRevAndMode("/mode", []byte("x"), 1, staging.PendingOverwrite, 1, 0o640, true); err != nil {
				t.Fatal(err)
			}
			cm, _ := cache.GetMeta("/mode")
			if !cache.MarkSupersedesPendingGen("/mode", gen, cm.Generation) {
				t.Fatal("could not mark newer image")
			}
			if fail {
				name := cache.MetaFile("/mode")
				if err := os.Remove(name); err != nil {
					t.Fatal(err)
				}
				if err := os.Mkdir(name, 0o700); err != nil {
					t.Fatal(err)
				}
			}
			w.wbCache = cache
			_, err = w.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/mode", HasMode: true, Mode: 0o600}, func(context.Context, *fs.Op) (fs.Result, error) {
				t.Error("unexpected fallback")
				return fs.Result{}, nil
			})
			if fail {
				if err == nil {
					t.Fatal("accepted despite authoritative cache write failure")
				}
				lm, _ := ledger.Pending.GetMeta("/mode")
				if lm.Mode != 0o640 || h.pendingMode != 0o640 {
					t.Fatal("failed newer update mutated older accepted state")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			cq := NewCommitQueue(cl, nil, ledger.Pending, nil, 1, 8)
			t.Cleanup(cq.DrainAll)
			if err := cq.onCommitSuccess(&CommitEntry{Path: "/mode", Kind: staging.PendingOverwrite, BaseRev: 1, PendingIndexGen: gen, Mode: 0o640, HasMode: true, Size: 1}, 1, 2); err != nil {
				t.Fatal(err)
			}
			up := NewWriteBackUploader(cl, cache, 1)
			up.Submit("/mode")
			up.DrainAll()
			if remote.Load() != 0o600 {
				t.Fatalf("newer image restored old mode: %04o", remote.Load())
			}
		})
	}
}

func TestChmodDoesNotFollowUnlinkedMigratedPathHandle(t *testing.T) {
	ledger, err := staging.NewStaging(t.TempDir())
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
	w.testBeforeSetAttrPendingLock = func(string) { h.mu.Lock(); h.unlinked = true; h.mu.Unlock() }
	_, err = w.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/mode", HasMode: true, Mode: 0o600}, func(ctx context.Context, op *fs.Op) (fs.Result, error) {
		return fs.Result{}, cl.ChmodCtx(ctx, op.Path, op.Mode)
	})
	if err != nil {
		t.Fatal(err)
	}
	if remote.Load() != 0o600 {
		t.Fatalf("pathname chmod disappeared with old migrated handle: %04o", remote.Load())
	}
}

func TestChmodFenceWaitUsesMetadataBudget(t *testing.T) {
	for _, kind := range []string{"path", "uploader", "path-after-uploader"} {
		t.Run(kind, func(t *testing.T) {
			ledger, err := staging.NewStagingWithQuota(t.TempDir(), 0, 1<<20)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(ledger.Close)
			w, h := chmodTestHandle(t, ledger)
			w.opts.RemoteCommitWaitTimeout = 10 * time.Millisecond
			if kind == "path-after-uploader" {
				w.opts.RemoteCommitWaitTimeout = -1
			}
			var up *WriteBackUploader
			if kind != "path" {
				cache, err := staging.NewWriteBackCache(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				w.wbCache = cache
				cl, _ := chmodCommitClient(t)
				w.opts.Client = cl
				up = NewWriteBackUploader(cl, cache, 1)
				w.uploader = up
				t.Cleanup(up.DrainAll)
			}
			var release func()
			if kind == "uploader" {
				release = up.acquirePath("/mode")
			} else {
				release = w.pathLocks.lock("/mode")
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			acquiredUploader := make(chan struct{})
			if kind == "path-after-uploader" {
				hook := func(gate string) {
					if gate == "chmod:afterUploaderLock" {
						select {
						case <-acquiredUploader:
						default:
							close(acquiredUploader)
						}
					}
				}
				w.testGateHook.Store(&hook)
				t.Cleanup(func() { w.testGateHook.Store(nil) })
			}
			done := make(chan error, 1)
			go func() {
				_, err := w.Do(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/mode", HasMode: true, Mode: 0o755}, func(context.Context, *fs.Op) (fs.Result, error) { return fs.Result{}, nil })
				done <- err
			}()
			if kind == "path-after-uploader" {
				select {
				case <-acquiredUploader:
				case <-time.After(5 * time.Second):
					release()
					t.Fatal("timed out waiting for chmod to acquire uploader gate")
				}
				if !up.InFlight("/mode") {
					release()
					t.Fatal("expected uploader gate to be held while waiting on path lock")
				}
				cancel()
			}
			var got error
			timed := true
			select {
			case got = <-done:
			case <-time.After(250 * time.Millisecond):
				timed = false
			}
			if timed && kind == "path-after-uploader" && up.InFlight("/mode") {
				release()
				t.Fatal("path-lock timeout leaked owned uploader gate")
			}
			release()
			if !timed {
				select {
				case <-done:
				case <-time.After(5 * time.Second):
					t.Fatal("chmod stayed stuck after unlock")
				}
				t.Fatal("chmod exceeded its metadata wait budget")
			}
			if fs.StatusOf(got) != gofuse.EAGAIN {
				t.Fatalf("timeout error=%v, want EAGAIN", got)
			}
			if h.hasPendingMode {
				t.Fatal("timed out chmod was accepted")
			}

		})
	}
}

func TestReconcileDirtyRaceQueueUnknownFenceAndRestartRenameFence(t *testing.T) {
	ctx := context.Background()
	backend := testbackend.NewBackend()
	srv := httptest.NewServer(backend)
	t.Cleanup(srv.Close)

	// 1. reconcilePostCommitMode reads h.dirty under h.mu and keeps queue retirement consistent.
	st, err := staging.NewStaging(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(st.Close)
	w, err := New(Options{Client: newTestClient(srv.URL), Policy: PolicyCloseSync, Staging: st})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Stop(ctx) })
	hRace := &bufferingHandle{w: w, path: "/race", flags: uint32(syscall.O_RDWR), landed: true, dirty: true, modeSeq: 1, pendingMode: 0o755, hasPendingMode: true}
	var wg sync.WaitGroup
	start := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < 2000; i++ {
			hRace.mu.Lock()
			hRace.dirty = i%2 == 0
			hRace.mu.Unlock()
		}
	}()
	close(start)
	for i := 0; i < 300; i++ {
		if err := hRace.reconcilePostCommitMode(ctx, 0, postCommitModeSnap{commitPath: "/race"}, false); err != nil {
			t.Fatal(err)
		}
	}
	wg.Wait()

	// 2. CommitQueue.onCommitSuccessWithAppliedModeGen preserves concurrent ModeOutcomeUnknown fences.
	if err := st.Shadow.WriteFull("/q-unk", []byte("x"), 1); err != nil {
		t.Fatal(err)
	}
	qGen, err := st.Pending.PutWithBaseRevAndMode("/q-unk", 1, staging.PendingNew, 0, 0o700, true)
	if err != nil {
		t.Fatal(err)
	}
	var unkInjected sync.Once
	w.queue.OnSuccess = func(*CommitEntry, int64) {
		unkInjected.Do(func() {
			m, _ := st.Pending.GetMeta("/q-unk")
			m.Kind, m.ModeOutcomeUnknown, m.Generation = staging.PendingConflict, true, m.Generation+1
			raw, _ := json.Marshal(m)
			_ = os.WriteFile(filepath.Join(st.Pending.Dir(), staging.HashPath("/q-unk")+".meta"), raw, 0o600)
			_ = st.Pending.RecoverFromDisk()
		})
	}
	cerr := w.queue.CommitNow(ctx, &CommitEntry{Path: "/q-unk", Kind: staging.PendingNew, Size: 1, PendingIndexGen: qGen, OriginPutGen: qGen, Mode: 0o700, HasMode: true})
	if !errors.Is(cerr, staging.ErrModeUpdateOutcomeUnknown) {
		t.Fatalf("expected ErrModeUpdateOutcomeUnknown on concurrent fence, got %v", cerr)
	}
	if m, ok := st.Pending.GetMeta("/q-unk"); !ok || m == nil || !m.ModeOutcomeUnknown || m.Kind != staging.PendingConflict {
		t.Fatalf("expected ModeOutcomeUnknown fence preserved, got %+v", m)
	}

	// 3. Unlinked + recreated PendingNew destination does not inherit deleted source mode or SupersedesPendingGen; carrySup bumps Generation.
	ch, wCache, cache := newWriteCacheStack(t, PolicyWriteBack, backend)
	defer func() { _ = wCache.Stop(ctx) }()
	term, err := core.New(wCache.opts.Client, core.Options{})
	if err != nil {
		t.Fatal(err)
	}
	_, _ = ch.Dispatch(ctx, &fs.Op{Kind: fs.OpMkdir, Path: "/u1", Mode: 0o755})
	oldU := open(t, ch, "/u1/f")
	_ = oldU.Write(ctx, 0, []byte("secret"))
	_ = oldU.Flush(ctx)
	_, _ = ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/u1/f", HasMode: true, Mode: 0o700})
	if sm, ok := cache.GetMeta("/u1/f"); ok {
		cache.MarkSupersedesPendingGen("/u1/f", 42, sm.Generation)
	}
	var fresh fs.Handle
	_, err = wCache.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/u1", Path2: "/u2"}, func(ctx context.Context, op *fs.Op) (fs.Result, error) {
		res, rerr := term.Do(ctx, op, nil)
		_, _ = ch.Dispatch(ctx, &fs.Op{Kind: fs.OpUnlink, Path: "/u2/f"})
		fresh = open(t, ch, "/u2/f")
		_ = fresh.Write(ctx, 0, []byte("public"))
		_ = fresh.Flush(ctx)
		return res, rerr
	})
	if err != nil {
		t.Fatal(err)
	}
	if um, ok := cache.GetMeta("/u2/f"); !ok || um.HasMode || um.SupersedesPendingGen != 0 {
		t.Fatalf("unlinked+recreated /u2/f leaked deleted source state: %+v", um)
	}
	if err := fresh.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	_ = fresh.Release(ctx)
	if uNode, ok := backend.Node("/u2/f"); !ok || uNode.Mode&0o777 != 0o644 {
		t.Fatalf("unlinked+recreated /u2/f remote mode = %+v, want 0644", uNode)
	}
	_ = oldU.Release(ctx)

	cSup, _ := staging.NewWriteBackCache(t.TempDir())
	_ = cSup.Put("/s1", []byte("a"), 1, staging.PendingOverwrite)
	s1m, _ := cSup.GetMeta("/s1")
	cSup.MarkSupersedesPendingGen("/s1", 7, s1m.Generation)
	_ = cSup.Put("/s2", []byte("b"), 1, staging.PendingOverwrite)
	s2Before, _ := cSup.GetMeta("/s2")
	_ = cSup.RenamePendingIfDstNotNewer("/s1", "/s2")
	if s2After, _ := cSup.GetMeta("/s2"); s2After.SupersedesPendingGen != 7 || s2After.Generation <= s2Before.Generation {
		t.Fatalf("carrySup missed SupersedesPendingGen or Generation bump: before=%+v after=%+v", s2Before, s2After)
	}

	// 4. Read-only cache-dir mode migration failure persists terminal fence across restart.
	_, _ = ch.Dispatch(ctx, &fs.Op{Kind: fs.OpMkdir, Path: "/r1", Mode: 0o755})
	roOld := open(t, ch, "/r1/f")
	_ = roOld.Write(ctx, 0, []byte("OLD"))
	_ = roOld.Flush(ctx)
	_, _ = ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/r1/f", HasMode: true, Mode: 0o750})
	var roChild fs.Handle
	_, _ = wCache.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/r1", Path2: "/r2"}, func(ctx context.Context, op *fs.Op) (fs.Result, error) {
		res, rerr := term.Do(ctx, op, nil)
		roChild = open(t, ch, "/r2/f")
		_ = roChild.Write(ctx, 0, []byte("NEW"))
		_ = roChild.Flush(ctx)
		_ = os.Chmod(filepath.Dir(cache.MetaFile("/r2/f")), 0o555)
		return res, rerr
	})
	_ = os.Chmod(filepath.Dir(cache.MetaFile("/r2/f")), 0o755)
	if os.Geteuid() != 0 {
		disk, derr := staging.NewWriteBackCache(filepath.Dir(cache.MetaFile("/r2/f")))
		if derr != nil {
			t.Fatal(derr)
		}
		restarted, rerr := New(Options{Policy: PolicyWriteBack, Client: wCache.opts.Client, WriteCache: disk})
		if rerr != nil {
			t.Fatal(rerr)
		}
		defer func() { _ = restarted.Stop(ctx) }()
		_ = restarted.Start(ctx)
		_ = restarted.Drain(ctx)
		if n, exists := backend.Node("/r2/f"); exists && string(n.Data) == "NEW" && n.Mode&0o777 != 0o750 {
			t.Fatalf("restart uploaded /r2/f with wrong mode %04o", n.Mode&0o777)
		}
	}
	_ = roChild.Release(ctx)
	_ = roOld.Release(ctx)
}
