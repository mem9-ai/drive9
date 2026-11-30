package writeback

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/internal/testbackend"
	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/extensions/core"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
)

func TestChmodNoJournalRaceWithStaging(t *testing.T) {
	for _, track := range []string{"ledger", "cache"} {
		for _, fresh := range []bool{false, true} {
			name := track + map[bool]string{false: "/existing", true: "/new"}[fresh]
			t.Run(name, func(t *testing.T) {
				ctx := context.Background()
				backend := testbackend.NewBackend()
				if !fresh {
					backend.Seed("/mode", []byte("old"))
				}
				var hold atomic.Bool
				started, allow := make(chan struct{}), make(chan struct{})
				var startOnce, allowOnce sync.Once
				unblock := func() { allowOnce.Do(func() { close(allow) }) }
				server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
					_, chmod := req.URL.Query()["chmod"]
					if hold.Load() && (req.Method == http.MethodPut || (req.Method == http.MethodPost && !chmod)) {
						startOnce.Do(func() { close(started) })
						select {
						case <-allow:
						case <-req.Context().Done():
							return
						}
					}
					backend.ServeHTTP(rw, req)
				}))
				t.Cleanup(server.Close)
				cl := client.New(server.URL, "")
				cl.SetSmallFileThresholdForTests(1 << 20)
				ledger, err := staging.NewStaging(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(ledger.Close)
				opts := Options{Policy: PolicyWriteBack, SyncMode: "interactive", Client: cl, Staging: ledger, RemoteCommitWaitTimeout: 5 * time.Second}
				if track == "cache" {
					opts.WriteCacheDir = t.TempDir()
				}
				wb, err := New(opts)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = wb.Stop(context.Background()) })
				t.Cleanup(unblock)
				terminal, err := core.New(cl, core.Options{})
				if err != nil {
					t.Fatal(err)
				}
				chain, err := fs.NewChain(wb, terminal)
				if err != nil {
					t.Fatal(err)
				}
				handle := open(t, chain, "/mode")
				h := writebackHandleOf(handle)
				if h == nil {
					t.Fatal("no buffering handle")
				}
				if err := handle.Write(ctx, 0, []byte("changed")); err != nil {
					t.Fatal(err)
				}
				h.mu.Lock()
				h.pendingMode, h.hasPendingMode = 0o640, true
				h.mu.Unlock()
				if ledger.Pending.HasPending("/mode") {
					t.Fatal("fixture already staged")
				}
				hold.Store(true)
				staged := false
				stage := func() {
					t.Helper()
					if track == "ledger" {
						if err := h.stageAndEnqueueOpt(ctx, true, false, true); err != nil {
							t.Fatal(err)
						}
					} else {
						if _, err := h.stageToWriteCache(ctx, stageV1Ladder); err != nil {
							t.Fatal(err)
						}
					}
					staged = true
				}
				wb.testBeforeSetAttrApplyMode = func(path string) {
					// Run the adversarial stage here if the path fence has already
					// been released. Otherwise it can legally run after chmod accepts.
					lock := wb.pathLocks.forPath(path)
					select {
					case lock <- struct{}{}:
						lock.unlock()
						stage()
						if track == "ledger" {
							select {
							case <-started:
							case <-time.After(5 * time.Second):
								t.Fatal("upload did not start")
							}
						}
					default:
					}
				}
				if _, err := chain.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/mode", HasMode: true, Mode: 0o755}); err != nil {
					t.Fatal(err)
				}
				if !staged {
					stage()
				}
				unblock()
				if err := handle.Release(ctx); err != nil {
					t.Fatal(err)
				}
				if track == "cache" {
					wb.uploader.Submit("/mode")
					wb.uploader.DrainAll()
				} else if !wb.queue.WaitPathDeadline("/mode", 5*time.Second) {
					t.Fatal("ledger upload did not settle")
				}
				if reason, left := wb.DrainPending(); reason != "" || left != 0 {
					t.Fatalf("drain %s/%d", reason, left)
				}
				remote, err := cl.StatCtx(ctx, "/mode")
				if err != nil {
					t.Fatal(err)
				}
				if remote.Mode&0o7777 != 0o755 {
					t.Fatalf("staged old mode overwrote chmod: %04o", remote.Mode)
				}
			})
		}
	}
}

func TestChmodSeesMigrationBeforeItsPathFence(t *testing.T) {
	ledger, err := staging.NewStaging(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ledger.Close)
	w, h := chmodTestHandle(t, ledger)
	h.isNew = false
	h.landed = true
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		http.Error(rw, "forbidden", http.StatusForbidden)
	}))
	t.Cleanup(server.Close)
	w.opts.Client = newTestClient(server.URL)
	w.testBeforeSetAttrPendingLock = func(string) {
		if !w.adoptExtentHandle(h, &noopExtentHandle{}) {
			t.Fatal("migration refused")
		}
	}
	_, err = w.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/mode", HasMode: true, Mode: 0o755}, func(context.Context, *fs.Op) (fs.Result, error) {
		t.Error("unexpected fallback")
		return fs.Result{}, nil
	})
	if err == nil || !client.IsForbidden(err) || calls.Load() == 0 {
		t.Fatalf("migrated chmod swallowed denial: err=%v calls=%d", err, calls.Load())
	}
}

func TestChmodUsesAuthoritativeLedgerWhenBothTracksExist(t *testing.T) {
	ledger, err := staging.NewStaging(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ledger.Close)
	w, h := chmodTestHandle(t, ledger)
	h.pendingMode, h.hasPendingMode = 0o640, true
	if _, err := ledger.Pending.PutWithBaseRevAndMode("/mode", 1, staging.PendingNew, 0, 0o640, true); err != nil {
		t.Fatal(err)
	}
	cache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := cache.PutWithBaseRevAndMode("/mode", []byte("old-cache"), 9, staging.PendingNew, 0, 0o640, true); err != nil {
		t.Fatal(err)
	}
	metaPath := cache.MetaFile("/mode")
	if err := os.Remove(metaPath); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(metaPath, 0o700); err != nil {
		t.Fatal(err)
	}
	w.wbCache = cache
	_, err = w.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/mode", HasMode: true, Mode: 0o755}, func(context.Context, *fs.Op) (fs.Result, error) {
		t.Error("unexpected fallback")
		return fs.Result{}, nil
	})
	if err != nil {
		t.Fatalf("authoritative ledger accepted but shadow cache made chmod fail: %v", err)
	}
	meta, _ := ledger.Pending.GetMeta("/mode")
	if meta.Mode != 0o755 {
		t.Fatal(meta)
	}
}
