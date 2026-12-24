package fuse

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/mountstate"
)

func TestSSEReconnectRefreshesMountLifecycle(t *testing.T) {
	for _, tc := range []struct {
		name          string
		gapStatus     string
		wantPermanent bool
	}{
		{name: "publication", gapStatus: "published", wantPermanent: true},
		{name: "rollback", gapStatus: "publishing"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var statusMu sync.Mutex
			status := "active"
			setStatus := func(v string) {
				statusMu.Lock()
				status = v
				statusMu.Unlock()
			}
			getStatus := func() string {
				statusMu.Lock()
				defer statusMu.Unlock()
				return status
			}
			var statusGets, connections atomic.Int32
			firstConnected := make(chan struct{})
			secondConnected := make(chan struct{})
			dropFirst := make(chan struct{})
			allowCatchUp := make(chan struct{})
			steady := make(chan struct{})
			var firstOnce, secondOnce sync.Once

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/v1/status":
					if r.Method != http.MethodGet {
						http.NotFound(w, r)
						return
					}
					statusGets.Add(1)
					w.Header().Set("Content-Type", "application/json")
					_ = json.NewEncoder(w).Encode(map[string]any{"status": getStatus()})
				case "/v1/events":
					if r.Method != http.MethodGet {
						http.NotFound(w, r)
						return
					}
					w.Header().Set("Content-Type", "text/event-stream")
					flush := w.(http.Flusher).Flush
					if connections.Add(1) == 1 {
						_, _ = fmt.Fprint(w, "event: heartbeat\ndata: {\"seq\":1}\n\n")
						flush()
						firstOnce.Do(func() { close(firstConnected) })
						select {
						case <-dropFirst:
						case <-r.Context().Done():
						}
						return
					}
					secondOnce.Do(func() { close(secondConnected) })
					select {
					case <-allowCatchUp:
					case <-r.Context().Done():
						return
					}
					_, _ = fmt.Fprint(w, "event: heartbeat\ndata: {\"seq\":2}\n\n")
					flush()
					select {
					case <-steady:
					case <-r.Context().Done():
						return
					}
					_, _ = fmt.Fprint(w, "event: heartbeat\ndata: {\"seq\":3}\n\n")
					_, _ = fmt.Fprint(w, "event: file_changed\ndata: {\"seq\":4,\"path\":\"/probe\",\"op\":\"write\",\"actor\":\"other\"}\n\n")
					flush()
					<-r.Context().Done()
				default:
					http.NotFound(w, r)
				}
			}))
			t.Cleanup(srv.Close)

			cl := client.New(srv.URL, "")
			rt, err := buildViewRuntime(MountConfig{
				Server: srv.URL, MountPoint: t.TempDir(), CacheDir: t.TempDir(),
				Extensions: []string{"core", "sse"}, SyncMode: "strict",
				DiskReadCacheSize: 0, ExtentCacheSize: 0, WriteCacheFreeRatio: -1,
			}, cl, "/", "test-actor", mountstate.SwitchBinding{}, nil, nil, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = rt.stop(context.Background()) })

			verified := make(chan struct{}, 2)
			unverified := make(chan struct{}, 1)
			invalidated := make(chan struct{}, 1)
			rt.fs.events.On(fs.EventVerified, func(fs.Event) {
				select {
				case verified <- struct{}{}:
				default:
				}
			})
			rt.fs.events.On(fs.EventUnverified, func(fs.Event) {
				select {
				case unverified <- struct{}{}:
				default:
				}
			})
			rt.fs.events.On(fs.EventInvalidated, func(e fs.Event) {
				if e.Path == "/probe" {
					select {
					case invalidated <- struct{}{}:
					default:
					}
				}
			})

			beforeStart := statusGets.Load()
			if err := rt.fs.chain.Start(context.Background()); err != nil {
				t.Fatal(err)
			}
			waitSignal := func(ch <-chan struct{}, name string) {
				t.Helper()
				select {
				case <-ch:
				case <-time.After(10 * time.Second):
					t.Fatalf("timed out waiting for %s", name)
				}
			}
			waitSignal(firstConnected, "first SSE connection")
			if got := statusGets.Load(); got != beforeStart {
				t.Fatalf("initial SSE connection issued %d new status GETs, want 0", got-beforeStart)
			}

			close(dropFirst)
			waitSignal(unverified, "SSE disconnect")
			setStatus(tc.gapStatus)
			if tc.gapStatus == "publishing" {
				_ = rt.fs.writeState.refresh(context.Background(), cl)
				if !rt.fs.writeState.writesBlocked() || rt.fs.writeState.permanentlyBlocked() {
					t.Fatalf("temporary publishing state = blocked:%v permanent:%v",
						rt.fs.writeState.writesBlocked(), rt.fs.writeState.permanentlyBlocked())
				}
				setStatus("active")
			}
			before := statusGets.Load()
			waitSignal(secondConnected, "second SSE connection")
			close(allowCatchUp)
			waitSignal(verified, "EventVerified")
			if tc.wantPermanent {
				waitFor(t, 5*time.Second, rt.fs.writeState.permanentlyBlocked)
				if !rt.fs.writeState.writesBlocked() {
					t.Fatal("published status did not block writes")
				}
			} else {
				waitFor(t, 5*time.Second, func() bool { return !rt.fs.writeState.writesBlocked() })
				if rt.fs.writeState.permanentlyBlocked() {
					t.Fatal("temporary rollback became permanent")
				}
			}
			if got := statusGets.Load() - before; got != 1 {
				t.Fatalf("reconnect status GETs = %d, want 1", got)
			}

			afterReconnect := statusGets.Load()
			close(steady)
			waitSignal(invalidated, "steady SSE event")
			if got := statusGets.Load(); got != afterReconnect {
				t.Fatalf("steady heartbeat issued status GETs: got %d want %d", got, afterReconnect)
			}
		})
	}
}
