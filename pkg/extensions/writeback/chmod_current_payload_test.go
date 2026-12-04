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
	"strings"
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

	// 4. Read-only cache-dir and .meta mode migration failure flushes terminal fence once writable across restart.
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
		_ = os.Chmod(cache.MetaFile("/r1/f"), 0o444)
		_ = os.Chmod(cache.MetaFile("/r2/f"), 0o444)
		_ = os.Chmod(filepath.Dir(cache.MetaFile("/r2/f")), 0o555)
		return res, rerr
	})
	_ = os.Chmod(filepath.Dir(cache.MetaFile("/r2/f")), 0o755)
	_ = os.Chmod(cache.MetaFile("/r1/f"), 0o600)
	_ = os.Chmod(cache.MetaFile("/r2/f"), 0o600)
	if os.Geteuid() != 0 {
		if syncErr := roChild.Sync(ctx); syncErr == nil {
			t.Fatal("expected live Sync to fail closed after unwritable mode migration")
		}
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
		if drainErr := restarted.Drain(ctx); drainErr == nil {
			t.Fatal("expected restarted Drain to fail closed on repaired terminal fence")
		}
		if n, exists := backend.Node("/r2/f"); exists && string(n.Data) == "NEW" && n.Mode&0o777 != 0o750 {
			t.Fatalf("restart uploaded /r2/f with wrong mode %04o", n.Mode&0o777)
		}
	}
	_ = roChild.Release(ctx)
	_ = roOld.Release(ctx)

	// Direct restart recovery when the old instance never runs again after permissions recover.
	_, _ = ch.Dispatch(ctx, &fs.Op{Kind: fs.OpMkdir, Path: "/r3", Mode: 0o755})
	roOld2 := open(t, ch, "/r3/f")
	_ = roOld2.Write(ctx, 0, []byte("OLD"))
	_ = roOld2.Flush(ctx)
	_, _ = ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/r3/f", HasMode: true, Mode: 0o750})
	var roChild2 fs.Handle
	_, _ = wCache.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/r3", Path2: "/r4"}, func(ctx context.Context, op *fs.Op) (fs.Result, error) {
		res, rerr := term.Do(ctx, op, nil)
		roChild2 = open(t, ch, "/r4/f")
		_ = roChild2.Write(ctx, 0, []byte("NEW"))
		_ = roChild2.Flush(ctx)
		_ = os.Chmod(cache.MetaFile("/r3/f"), 0o444)
		_ = os.Chmod(cache.MetaFile("/r4/f"), 0o444)
		_ = os.Chmod(filepath.Dir(cache.MetaFile("/r4/f")), 0o555)
		return res, rerr
	})
	if os.Geteuid() != 0 {
		if syncErr := roChild2.Sync(ctx); syncErr == nil {
			t.Fatal("expected live Sync while read-only to fail closed")
		}
		_ = os.Chmod(filepath.Dir(cache.MetaFile("/r4/f")), 0o755)
		_ = os.Chmod(cache.MetaFile("/r3/f"), 0o600)
		_ = os.Chmod(cache.MetaFile("/r4/f"), 0o600)
		disk2, derr := staging.NewWriteBackCache(filepath.Dir(cache.MetaFile("/r4/f")))
		if derr != nil {
			t.Fatal(derr)
		}
		restarted2, rerr := New(Options{Policy: PolicyWriteBack, Client: wCache.opts.Client, WriteCache: disk2})
		if rerr != nil {
			t.Fatal(rerr)
		}
		defer func() { _ = restarted2.Stop(ctx) }()
		_ = restarted2.Start(ctx)
		if drainErr := restarted2.Drain(ctx); drainErr == nil {
			t.Fatal("expected direct-remount Drain to fail closed from durable rename intent")
		}
		if n, exists := backend.Node("/r4/f"); exists && string(n.Data) == "NEW" && n.Mode&0o777 != 0o750 {
			t.Fatalf("direct-remount uploaded /r4/f with wrong mode %04o", n.Mode&0o777)
		}
	} else {
		_ = os.Chmod(filepath.Dir(cache.MetaFile("/r4/f")), 0o755)
		_ = os.Chmod(cache.MetaFile("/r3/f"), 0o600)
		_ = os.Chmod(cache.MetaFile("/r4/f"), 0o600)
	}
	_ = roChild2.Release(ctx)
	_ = roOld2.Release(ctx)
}

func TestCloseSyncAdoptedQueueFlushCleanConflictFenceAndLateModeJournal(t *testing.T) {
	ctx := context.Background()
	backend := testbackend.NewBackend()
	srv := httptest.NewServer(backend)
	t.Cleanup(srv.Close)

	stDir := t.TempDir()
	st, err := staging.NewStaging(stDir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(st.Close)
	w, err := New(Options{Client: newTestClient(srv.URL), Policy: PolicyCloseSync, Staging: st})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Stop(ctx) })

	// 1. PolicyCloseSync Flush surfaces terminal failure on adopted pendingGenQueue mode, and acknowledge clears adoptedMode*.
	w.queue.RecordTerminalFailureForPath("/cs-q", errors.New("queue boom"))
	hCS := &bufferingHandle{w: w, path: "/cs-q", flags: uint32(syscall.O_RDWR), landed: true, adoptedModeSource: pendingGenQueue, adoptedModePutGen: 5, adoptedModeGen: 6}
	w.track(hCS)
	if ferr := hCS.Flush(ctx); ferr == nil {
		t.Fatal("expected PolicyCloseSync Flush to surface adopted queue terminal failure")
	}
	w.acknowledgeUploadedCreateWithOrigin("/cs-q", 2, 5, 5, pendingGenQueue, 0, true, 6)
	if hCS.adoptedModePutGen != 0 || hCS.adoptedModeSource != pendingGenNone {
		t.Fatalf("expected settled adoptedMode* cleared, got putGen=%d src=%v", hCS.adoptedModePutGen, hCS.adoptedModeSource)
	}
	hRO := &bufferingHandle{w: w, path: "/cs-q", objGen: 99, flags: uint32(syscall.O_RDONLY), landed: true}
	hKeep := &bufferingHandle{w: w, path: "/cs-q", objGen: 99, flags: uint32(syscall.O_RDWR), landed: true, adoptedModeSource: pendingGenCache, adoptedModePutGen: 10, adoptedModeGen: 12}
	w.track(hRO)
	w.track(hKeep)
	w.acknowledgeObjGenStageWithMode(99, 11, pendingGenCache, false, 0, 0, true, true, nil)
	if hRO.adoptedModePutGen != 0 || hKeep.adoptedModeGen != 12 || hKeep.adoptedModePutGen != 10 {
		t.Fatalf("acknowledgeObjGenStageWithMode mutated O_RDONLY or wiped adoptedModeGen: ro=%d keep=(%d,%d)", hRO.adoptedModePutGen, hKeep.adoptedModePutGen, hKeep.adoptedModeGen)
	}

	// 2. Clean handle with unuploaded supersededQueueGen does NOT bypass or delete PendingConflict.
	backend.Seed("/clean-conf", []byte("remote"))
	_ = st.Shadow.WriteFull("/clean-conf", []byte("unlanded"), 1)
	confGen, err := st.Pending.PutWithBaseRevAndMode("/clean-conf", 8, staging.PendingOverwrite, 1, 0o600, true)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = st.Pending.MarkConflictIfGeneration("/clean-conf", confGen)
	hCleanConf := &bufferingHandle{w: w, path: "/clean-conf", flags: uint32(syscall.O_RDWR), landed: true, supersededQueueGen: confGen, supersededQueueOriginGen: confGen}
	w.track(hCleanConf)
	if _, _, cerr := w.chmodHandle(ctx, ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/clean-conf", Handle: hCleanConf, HasMode: true, Mode: 0o755}, hCleanConf); !errors.Is(cerr, errCommitTerminalRecovered) {
		t.Fatalf("expected clean handle chmod over unuploaded PendingConflict to fail closed, got %v", cerr)
	}
	if !st.Pending.HasPending("/clean-conf") {
		t.Fatal("clean handle chmod deleted unuploaded PendingConflict marker")
	}

	// 3. Unbumped MarkConflict marker is preserved by onCommitSuccess, and lateApplied writes a post-mode JournalCommit frame.
	_ = st.Shadow.WriteFull("/unbumped-conf", []byte("u"), 1)
	uGen, _ := st.Pending.PutWithBaseRevAndMode("/unbumped-conf", 1, staging.PendingNew, 0, 0o644, true)
	_ = st.Pending.MarkConflict("/unbumped-conf")
	_ = w.queue.onCommitSuccess(&CommitEntry{Path: "/unbumped-conf", Kind: staging.PendingNew, Size: 1, PendingIndexGen: uGen, OriginPutGen: uGen, Mode: 0o644, HasMode: true}, 0, 1)
	if !st.Pending.HasPending("/unbumped-conf") {
		t.Fatal("unbumped MarkConflict marker was deleted by onCommitSuccess")
	}

	_ = st.Shadow.WriteFull("/wal-late", []byte("w"), 1)
	wGen, _ := st.Pending.PutWithBaseRevAndMode("/wal-late", 1, staging.PendingNew, 0, 0o700, true)
	w.queue.RetainShadowForLanding("/wal-late", st.Shadow.ActiveGeneration("/wal-late"))
	var walOnce sync.Once
	w.queue.OnSuccess = func(*CommitEntry, int64) {
		walOnce.Do(func() {
			_, _, _ = st.Pending.UpdateModeMetaIfPutGeneration("/wal-late", wGen, 0o750)
		})
	}
	if err := w.queue.CommitNow(ctx, &CommitEntry{Path: "/wal-late", Kind: staging.PendingNew, Size: 1, ShadowGen: st.Shadow.ActiveGeneration("/wal-late"), PendingIndexGen: wGen, OriginPutGen: wGen, Mode: 0o700, HasMode: true}); err != nil {
		t.Fatalf("CommitNow /wal-late failed: %v", err)
	}
	st2, err := staging.NewStaging(stDir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(st2.Close)
	if err := st2.Pending.RecoverFromDisk(); err != nil {
		t.Fatal(err)
	}
	if st2.Pending.HasPending("/wal-late") {
		t.Fatal("late-mode JournalPendingMeta resurrected /wal-late on WAL recovery")
	}
}

func TestRenameWatchPendingChmodRevPostCommitFallbackAndUncontainedFence(t *testing.T) {
	ctx := context.Background()
	backend := testbackend.NewBackend()

	// 1. BeginRenameWatch scopes unlink tracking and PendingChmod LandedRev guards against stale .dat overwrite.
	c1, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := c1.PutWithBaseRevAndMode("/old/a", []byte("STALE"), 5, staging.PendingOverwrite, 1, 0o600, true); err != nil {
		t.Fatal(err)
	}
	dstChmodGen, ok, err := c1.InstallPendingChmodWithRev("/new/a", 2, 5, 0o755, 0)
	if err != nil || !ok {
		t.Fatalf("InstallPendingChmodWithRev = (%d, %v, %v)", dstChmodGen, ok, err)
	}
	if c1.RenamePendingDescendant("/old/a", "/new/a", 0) {
		t.Fatal("expected newer LandedRev PendingChmod destination to reject stale .dat overwrite")
	}
	if c1.HasMeta("/old/a") {
		t.Fatal("stale /old/a survived after newer LandedRev PendingChmod kept")
	}
	keptDst, ok := c1.GetMeta("/new/a")
	if !ok || keptDst == nil || keptDst.Kind != staging.PendingChmod || keptDst.PutGen() != dstChmodGen {
		t.Fatalf("expected /new/a PendingChmod preserved, got %+v (ok=%v)", keptDst, ok)
	}

	// Compatible PendingChmod merge records dst.PutGen() in CacheAncestorGens; watchGen isolates in-window unlink.
	if err := c1.PutWithBaseRevAndMode("/old/b", []byte("MERGED"), 6, staging.PendingOverwrite, 2, 0o600, true); err != nil {
		t.Fatal(err)
	}
	compatGen, ok, err := c1.InstallPendingChmodWithRev("/new/b", 2, 6, 0o751, 0)
	if err != nil || !ok {
		t.Fatalf("InstallPendingChmodWithRev /new/b = (%d, %v, %v)", compatGen, ok, err)
	}
	if !c1.RenamePendingDescendant("/old/b", "/new/b", 0) {
		t.Fatal("expected compatible LandedRev<=BaseRev PendingChmod merge to succeed")
	}
	mergedMeta, _ := c1.GetMeta("/new/b")
	if mergedMeta == nil || !cacheGenInList(mergedMeta.CacheAncestorGens, compatGen) || mergedMeta.Mode != 0o751 {
		t.Fatalf("merged /new/b missing compatGen %d in CacheAncestorGens: %+v", compatGen, mergedMeta)
	}
	watchGen, endWatch := c1.BeginRenameWatch()
	_ = c1.PutWithBaseRevAndMode("/old/u", []byte("U1"), 2, staging.PendingNew, 0, 0o750, true)
	c1.Remove("/new/u")
	_ = c1.PutWithBaseRevAndMode("/new/u", []byte("U2"), 2, staging.PendingNew, 0, 0, false)
	if c1.RenamePendingDescendant("/old/u", "/new/u", watchGen) {
		t.Fatal("expected newer /new/u preserved")
	}
	endWatch()
	if uMeta, _ := c1.GetMeta("/new/u"); uMeta == nil || uMeta.HasMode {
		t.Fatalf("unlinked+recreated /new/u leaked mode across BeginRenameWatch: %+v", uMeta)
	}

	// 2. UncontainedFence prevents pre-existing handle Write+Flush from overwriting fencedDst in wbCache.
	ch, wCache, cache := newWriteCacheStack(t, PolicyWriteBack, backend)
	defer func() { _ = wCache.Stop(ctx) }()
	term, err := core.New(wCache.opts.Client, core.Options{})
	if err != nil {
		t.Fatal(err)
	}
	_, _ = ch.Dispatch(ctx, &fs.Op{Kind: fs.OpMkdir, Path: "/uf1", Mode: 0o755})
	ufOld := open(t, ch, "/uf1/f")
	_ = ufOld.Write(ctx, 0, []byte("OLD"))
	_ = ufOld.Flush(ctx)
	if m, ok := cache.GetMeta("/uf1/f"); ok && m != nil {
		m.Kind = staging.PendingConflict
		cache.PublishMeta(*m)
	}
	var ufChild fs.Handle
	_, _ = wCache.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/uf1", Path2: "/uf2"}, func(ctx context.Context, op *fs.Op) (fs.Result, error) {
		res, rerr := term.Do(ctx, op, nil)
		ufChild = open(t, ch, "/uf2/f")
		_ = ufChild.Write(ctx, 0, []byte("NEW1"))
		_ = ufChild.Flush(ctx)
		return res, rerr
	})
	_ = ufChild.Write(ctx, 0, []byte("NEW2"))
	_ = ufChild.Flush(ctx)
	fencedAfter, ok := cache.GetMeta("/uf2/f")
	if !ok || fencedAfter == nil || fencedAfter.Kind != staging.PendingConflict || !fencedAfter.UncontainedFence {
		t.Fatalf("subsequent Write+Flush on pre-existing handle erased UncontainedFence: %+v (ok=%v)", fencedAfter, ok)
	}
	_ = ufChild.Release(ctx)
	_ = ufOld.Release(ctx)

	// 3. reconcilePostCommitMode unified putGen==0 fallback: mode-less PendingOverwrite journals mode, dirty handle retains mode, closing handle applies remotely.
	var failChmod atomic.Bool
	failChmod.Store(true)
	srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		if req.Method == http.MethodPost && req.URL.RawQuery == "chmod" && failChmod.Load() {
			http.Error(rw, "chmod 503", http.StatusServiceUnavailable)
			return
		}
		backend.ServeHTTP(rw, req)
	}))
	t.Cleanup(srv.Close)
	wFallback, err := New(Options{Client: newTestClient(srv.URL), Policy: PolicyWriteBack, WriteCache: cache})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = wFallback.Stop(ctx) })

	backend.Seed("/modeless", []byte("m0"))
	_ = cache.PutWithBaseRevAndMode("/modeless", []byte("m1"), 2, staging.PendingOverwrite, 1, 0, false)
	hModeless := &bufferingHandle{w: wFallback, path: "/modeless", flags: uint32(syscall.O_RDWR), landed: true, baseRev: 1, baseSize: 2, releasing: true, modeSeq: 1, pendingMode: 0o740, hasPendingMode: true}
	wFallback.track(hModeless)
	_ = hModeless.reconcilePostCommitMode(ctx, 2, postCommitModeSnap{commitPath: "/modeless", commitMode: 0o740, hasCommitMode: true, origModeSeq: 1, landedRev: 1}, false)
	if mm, ok := cache.GetMeta("/modeless"); !ok || mm == nil || !mm.HasMode || mm.Mode&0o777 != 0o740 {
		t.Fatalf("expected failed post-commit mode journaled onto mode-less PendingOverwrite, got %+v (ok=%v)", mm, ok)
	}

	backend.Seed("/carry-src", []byte("c0"))
	backend.Seed("/carry-dst", []byte("c0"))
	oldCarryGen, _, _ := cache.PutWithBaseRevAndModeAndLineageTimingsCacheLineage("/carry-src", []byte("c0"), 2, staging.PendingOverwrite, 1, 0o600, true, "", "", false, 0, nil)
	_, _, _ = cache.UpdateModeMetaIfPutGeneration("/carry-src", oldCarryGen, 0o751)
	_ = cache.PutWithBaseRevAndMode("/carry-dst", []byte("new"), 3, staging.PendingNew, 0, 0, false)
	hDirtyCarry := &bufferingHandle{w: wFallback, path: "/carry-dst", flags: uint32(syscall.O_RDWR), landed: true, dirty: true, baseRev: 1, baseSize: 2}
	wFallback.track(hDirtyCarry)
	if cerr := hDirtyCarry.reconcilePostCommitMode(ctx, 2, postCommitModeSnap{commitPath: "/carry-src", inheritedTrack: pendingGenCache, inheritedPutGen: oldCarryGen, inheritedOriginPutGen: oldCarryGen}, false); cerr == nil {
		t.Fatal("expected 503 error from dirty carriedOldChmod reconcile")
	}
	if !hDirtyCarry.hasPendingMode || hDirtyCarry.pendingMode&0o777 != 0o751 || cache.HasMeta("/carry-src") {
		t.Fatalf("dirty handle dropped carriedOldMode or left /carry-src behind: has=%v mode=%04o hasOld=%v", hDirtyCarry.hasPendingMode, hDirtyCarry.pendingMode, cache.HasMeta("/carry-src"))
	}

	oldCloseGen, _, _ := cache.PutWithBaseRevAndModeAndLineageTimingsCacheLineage("/carry-src2", []byte("c0"), 2, staging.PendingOverwrite, 1, 0o600, true, "", "", false, 0, nil)
	_, _, _ = cache.UpdateModeMetaIfPutGeneration("/carry-src2", oldCloseGen, 0o752)
	hClosingCarry := &bufferingHandle{w: wFallback, path: "/carry-dst", flags: uint32(syscall.O_RDWR), landed: true, releasing: true, baseRev: 1, baseSize: 2}
	wFallback.track(hClosingCarry)
	if cerr := hClosingCarry.reconcilePostCommitMode(ctx, 2, postCommitModeSnap{commitPath: "/carry-src2", inheritedTrack: pendingGenCache, inheritedPutGen: oldCloseGen, inheritedOriginPutGen: oldCloseGen}, false); cerr == nil {
		t.Fatal("expected closing carriedOldChmod with 503 remote chmod to fail instead of dropping mode")
	}
	if !cache.HasMeta("/carry-src2") {
		t.Fatal("closing carriedOldChmod deleted /carry-src2 before remote chmod succeeded")
	}
	failChmod.Store(false)
	if cerr := hClosingCarry.reconcilePostCommitMode(ctx, 2, postCommitModeSnap{commitPath: "/carry-src2", inheritedTrack: pendingGenCache, inheritedPutGen: oldCloseGen, inheritedOriginPutGen: oldCloseGen}, false); cerr != nil {
		t.Fatalf("closing carriedOldChmod retry failed: %v", cerr)
	}
	if n, ok := backend.Node("/carry-dst"); !ok || n.Mode&0o777 != 0o752 || cache.HasMeta("/carry-src2") {
		t.Fatalf("closing carriedOldChmod did not apply 0752 or retire /carry-src2: node=%+v hasOld=%v", n, cache.HasMeta("/carry-src2"))
	}

	// 4. Multi-hop live-then-conflict PendingIndex preserves intermediate PutGen in ConflictAncestorGens, and discardLandedAncestor respects late PendingIndex mode.
	st, err := staging.NewStaging(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(st.Close)
	_ = st.Shadow.WriteFull("/hop1", []byte("h"), 1)
	hop1Gen, _ := st.Pending.PutWithBaseRevAndMode("/hop1", 1, staging.PendingOverwrite, 1, 0, false)
	_ = st.Shadow.Rename("/hop1", "/hop2")
	_ = st.Pending.RenamePending("/hop1", "/hop2")
	hop2Meta, _ := st.Pending.GetMeta("/hop2")
	hop2Gen := hop2Meta.PutGen()
	_ = st.Shadow.Rename("/hop2", "/hop3")
	_ = st.Pending.RenamePending("/hop2", "/hop3")
	_ = st.Pending.MarkConflict("/hop3")
	hop3Meta, _ := st.Pending.GetMeta("/hop3")
	if hop3Meta == nil || !hop3Meta.SupersededByQueueGen(hop1Gen, hop1Gen) || !hop3Meta.SupersededByQueueGen(hop2Gen, hop2Gen) {
		t.Fatalf("multi-hop live-then-conflict lost intermediate PutGen (%d, %d): %+v", hop1Gen, hop2Gen, hop3Meta)
	}

	// 5. Late 0644 UpdateModeMeta on PendingNew writes post-mode JournalCommit and clears adoptedMode* via AppliedModeGen; PolicyWriteSync lazy O_TRUNC + fchmod publishes at Flush.
	st644Dir := t.TempDir()
	st644, err := staging.NewStaging(st644Dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(st644.Close)
	w644, err := New(Options{Client: newTestClient(srv.URL), Policy: PolicyCloseSync, Staging: st644})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w644.Stop(ctx) })
	_ = st644.Shadow.WriteFull("/wal-644", []byte("x"), 1)
	g644, _ := st644.Pending.PutWithBaseRevAndMode("/wal-644", 1, staging.PendingNew, 0, 0o644, false)
	w644.queue.RetainShadowForLanding("/wal-644", st644.Shadow.ActiveGeneration("/wal-644"))
	var hAdopt644 *bufferingHandle
	var once644 sync.Once
	w644.queue.OnSuccess = func(*CommitEntry, int64) {
		once644.Do(func() {
			upd, _, _ := st644.Pending.UpdateModeMetaIfPutGeneration("/wal-644", g644, 0o644)
			if upd != nil {
				hAdopt644 = &bufferingHandle{w: w644, path: "/wal-644", flags: uint32(syscall.O_RDWR), landed: true, adoptedModeSource: pendingGenQueue, adoptedModePutGen: g644, adoptedModeGen: upd.ModeGeneration}
				w644.track(hAdopt644)
			}
		})
	}
	if err := w644.queue.CommitNow(ctx, &CommitEntry{Path: "/wal-644", Kind: staging.PendingNew, Size: 1, ShadowGen: st644.Shadow.ActiveGeneration("/wal-644"), PendingIndexGen: g644, OriginPutGen: g644}); err != nil {
		t.Fatalf("CommitNow /wal-644 failed: %v", err)
	}
	if hAdopt644 == nil || hAdopt644.adoptedModePutGen != 0 {
		t.Fatalf("late 0644 PendingNew commit did not clear adoptedMode*: %+v", hAdopt644)
	}
	st644Rec, err := staging.NewStaging(st644Dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(st644Rec.Close)
	_ = st644Rec.Pending.RecoverFromDisk()
	if st644Rec.Pending.HasPending("/wal-644") {
		t.Fatal("late 0644 PendingNew resurrected on WAL recovery")
	}

	backend.Seed("/ws-trunc", []byte("NONEMPTY"))
	wSync, err := New(Options{Client: newTestClient(srv.URL), Policy: PolicyWriteSync})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = wSync.Stop(ctx) })
	termWS, err := core.New(wSync.opts.Client, core.Options{})
	if err != nil {
		t.Fatal(err)
	}
	chWS, err := fs.NewChain(wSync, termWS)
	if err != nil {
		t.Fatal(err)
	}
	resWS, err := chWS.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/ws-trunc", Flags: uint32(syscall.O_WRONLY | syscall.O_TRUNC)})
	if err != nil {
		t.Fatal(err)
	}
	hWS := resWS.Handle
	_, _ = chWS.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/ws-trunc", Handle: hWS, HasMode: true, Mode: 0o754})
	if ferr := hWS.Flush(ctx); ferr != nil {
		t.Fatalf("PolicyWriteSync O_TRUNC Flush failed: %v", ferr)
	}
	if nWS, ok := backend.Node("/ws-trunc"); !ok || len(nWS.Data) != 0 || nWS.Mode&0o777 != 0o754 {
		t.Fatalf("PolicyWriteSync O_TRUNC+fchmod Flush did not publish empty 0754: %+v (ok=%v)", nWS, ok)
	}
	_ = hWS.Release(ctx)

	// 6. PolicyCloseSync + WriteCache lazy O_TRUNC + deferred fchmod publishes both on Flush (close(2)) before Release.
	backend.Seed("/cs-wc-trunc", []byte("NONEMPTY"))
	csCache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	wCS, err := New(Options{Client: newTestClient(srv.URL), Policy: PolicyCloseSync, WriteCache: csCache})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = wCS.Stop(ctx) })
	termCS, err := core.New(wCS.opts.Client, core.Options{})
	if err != nil {
		t.Fatal(err)
	}
	chCS, err := fs.NewChain(wCS, termCS)
	if err != nil {
		t.Fatal(err)
	}
	resCS, err := chCS.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/cs-wc-trunc", Flags: uint32(syscall.O_WRONLY | syscall.O_TRUNC)})
	if err != nil {
		t.Fatal(err)
	}
	hCS := resCS.Handle
	_, _ = chCS.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/cs-wc-trunc", Handle: hCS, HasMode: true, Mode: 0o750})
	if ferr := hCS.Flush(ctx); ferr != nil {
		t.Fatalf("PolicyCloseSync+WriteCache O_TRUNC Flush failed: %v", ferr)
	}
	if nCS, ok := backend.Node("/cs-wc-trunc"); !ok || len(nCS.Data) != 0 || nCS.Mode&0o777 != 0o750 {
		t.Fatalf("PolicyCloseSync+WriteCache O_TRUNC+fchmod Flush did not publish empty 0750: %+v (ok=%v)", nCS, ok)
	}
	_ = hCS.Release(ctx)

	// 7. stageToWriteCache child Flush paused in StatCtx across OpRename retargets to destination instead of stranding under SrcPrefix.
	if _, merr := chCS.Dispatch(ctx, &fs.Op{Kind: fs.OpMkdir, Path: "/rt-src", Mode: 0o755}); merr != nil {
		t.Fatal(merr)
	}
	backend.Seed("/rt-src/f", []byte("INIT"))
	statEntered := make(chan struct{})
	statRelease := make(chan struct{})
	var releaseOnce sync.Once
	unblockStat := func() { releaseOnce.Do(func() { close(statRelease) }) }
	var pauseStat atomic.Bool
	rtSrv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		if req.Method == http.MethodHead && strings.HasSuffix(req.URL.Path, "/rt-src/f") && pauseStat.CompareAndSwap(true, false) {
			close(statEntered)
			<-statRelease
		}
		backend.ServeHTTP(rw, req)
	}))
	t.Cleanup(rtSrv.Close)
	t.Cleanup(unblockStat)
	rtCacheDir := t.TempDir()
	rtCache, err := staging.NewWriteBackCache(rtCacheDir)
	if err != nil {
		t.Fatal(err)
	}
	wRT, err := New(Options{Client: newTestClient(rtSrv.URL), Policy: PolicyWriteBack, WriteCache: rtCache})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = wRT.Stop(ctx) })
	termRT, err := core.New(wRT.opts.Client, core.Options{})
	if err != nil {
		t.Fatal(err)
	}
	chRT, err := fs.NewChain(wRT, termRT)
	if err != nil {
		t.Fatal(err)
	}
	resKeep, err := chRT.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/rt-src/f", Flags: uint32(syscall.O_WRONLY)})
	if err != nil {
		t.Fatal(err)
	}
	resChild, err := chRT.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/rt-src/f", Flags: uint32(syscall.O_WRONLY)})
	if err != nil {
		t.Fatal(err)
	}
	bhChild := writebackHandleOf(resChild.Handle)
	bhChild.mu.Lock()
	bhChild.baseRev = 0
	if bhChild.stageNameChanged == nil {
		bhChild.stageNameChanged = make(chan struct{})
	}
	retargetedSig := bhChild.stageNameChanged
	bhChild.mu.Unlock()
	if werr := resChild.Handle.Write(ctx, 0, []byte("RETARGETED")); werr != nil {
		t.Fatal(werr)
	}
	pauseStat.Store(true)
	flushDone := make(chan error, 1)
	go func() {
		flushDone <- resChild.Handle.Flush(ctx)
	}()
	<-statEntered
	renameDone := make(chan error, 1)
	go func() {
		_, rerr := chRT.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: "/rt-src", Path2: "/rt-dst"})
		renameDone <- rerr
	}()
	<-retargetedSig
	unblockStat()
	if rerr := <-renameDone; rerr != nil {
		t.Fatalf("OpRename /rt-src -> /rt-dst failed: %v", rerr)
	}
	if ferr := <-flushDone; ferr != nil {
		t.Fatalf("retargeted child Flush failed: %v", ferr)
	}
	if leftSrc := rtCache.ListByPrefix("/rt-src/"); len(leftSrc) != 0 {
		t.Fatalf("retargeted child Flush stranded entry under dead /rt-src/: %+v", leftSrc)
	}
	_ = resKeep.Handle.Release(ctx)
	if rerr := resChild.Handle.Release(ctx); rerr != nil {
		t.Fatalf("retargeted child Release failed: %v", rerr)
	}
	if derr := wRT.Drain(ctx); derr != nil {
		t.Fatalf("wRT.Drain failed: %v", derr)
	}
	if nRT, ok := backend.Node("/rt-dst/f"); !ok || string(nRT.Data) != "RETARGETED" {
		t.Fatalf("expected RETARGETED landed at /rt-dst/f, got %+v (ok=%v)", nRT, ok)
	}
}
