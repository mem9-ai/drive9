package writeback

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/pkg/client"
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
