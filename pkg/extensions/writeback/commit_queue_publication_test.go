package writeback

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
)

func TestCommitQueuePublicationChmod(t *testing.T) {
	old := publishedReadOnlyRetryDelay
	publishedReadOnlyRetryDelay = 20 * time.Millisecond
	t.Cleanup(func() { publishedReadOnlyRetryDelay = old })
	for _, scenario := range []string{"rollback", "replacement", "new revision", "lost after HEAD", "no identity", "no revision", "deleted", "published", "shutdown", "cancel", "new staging", "second refusal", "ordinary denial", "ordered", "cancel during HEAD", "writeback stop"} {
		t.Run(scenario, func(t *testing.T) {
			const path = "/script"
			var active atomic.Bool
			headEntered := make(chan struct{})
			outage := make(chan struct{})
			var puts, modes, probes, heads, uploaded, success atomic.Int32
			var mode atomic.Uint32
			mode.Store(0644)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.URL.Path == "/v1/status":
					n := probes.Add(1)
					switch {
					case scenario == "published":
						_, _ = fmt.Fprint(w, `{"status":"published"}`)
					case active.Load():
						_, _ = fmt.Fprint(w, `{"status":"active"}`)
					case n == 1:
						_, _ = fmt.Fprint(w, `{"status":"publishing"}`)
					default:
						if n == 2 {
							close(outage)
						}
						w.WriteHeader(503)
					}
				case r.Method == "PUT":
					body, _ := io.ReadAll(r.Body)
					if n := puts.Add(1); n == 2 && scenario == "ordered" {
						if string(body) != "next" || heads.Load() != 1 || modes.Load() != 1 {
							t.Error("new write overtook pending mode")
						}
						_, _ = fmt.Fprint(w, `{"revision":2,"resource_id":"original"}`)
						return
					} else if n != 1 || string(body) != "data" {
						t.Errorf("unexpected PUT: %q", body)
					}
					switch scenario {
					case "no revision":
						_, _ = fmt.Fprint(w, `{"resource_id":"original"}`)
					case "no identity":
						_, _ = fmt.Fprint(w, `{"revision":1}`)
					default:
						_, _ = fmt.Fprint(w, `{"revision":1,"resource_id":"original"}`)
					}
				case r.Method == "HEAD":
					heads.Add(1)
					if scenario == "deleted" {
						w.WriteHeader(404)
						return
					}
					if scenario == "cancel during HEAD" {
						close(headEntered)
						<-r.Context().Done()
						return
					}
					if !active.Load() {
						t.Error("probed file while frozen")
					}
					id, rev := "original", "1"
					if scenario == "replacement" {
						id = "replacement"
					}
					if scenario == "new revision" {
						rev = "2"
					}
					w.Header().Set("X-Dat9-Resource-ID", id)
					w.Header().Set("X-Dat9-Revision", rev)
					w.Header().Set("Content-Length", "4")
				case r.URL.Query().Has("chmod"):
					n := modes.Add(1)
					if scenario == "ordinary denial" {
						w.WriteHeader(403)
						_, _ = fmt.Fprint(w, `{"code":"FORBIDDEN","error":"scoped"}`)
						return
					}
					if n == 1 || scenario == "second refusal" && n == 2 {
						w.WriteHeader(403)
						_, _ = fmt.Fprint(w, `{"code":"FS_READ_ONLY","error":"publishing"}`)
						return
					}
					if scenario == "lost after HEAD" {
						w.WriteHeader(404)
						return
					}
					if !active.Load() || heads.Load() == 0 {
						t.Error("unverified chmod retry")
					}
					var req struct{ Mode uint32 }
					if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
						t.Error(err)
					}
					mode.Store(req.Mode)
				default:
					t.Errorf("unexpected %s %s", r.Method, r.URL)
					w.WriteHeader(500)
				}
			}))
			defer srv.Close()
			shadow, err := staging.NewShadowStoreWithQuota(t.TempDir(), 0, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer shadow.Close()
			idx, err := staging.NewPendingIndex(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer idx.Close()
			if err := shadow.WriteFull(path, []byte("data"), 0); err != nil {
				t.Fatal(err)
			}
			gen, err := idx.PutWithBaseRevAndMode(path, 4, staging.PendingNew, 0, 0600, true)
			if err != nil {
				t.Fatal(err)
			}
			q := NewCommitQueue(newTestClient(srv.URL), shadow, idx, nil, 2, 8)
			defer q.DrainAll()
			q.OnUploaded = func(*CommitEntry, int64) { uploaded.Add(1) }
			q.OnSuccess = func(*CommitEntry, int64) { success.Add(1) }
			if err := q.Enqueue(&CommitEntry{Path: path, Size: 4, Kind: staging.PendingNew, Mode: 0600, HasMode: true, ShadowGen: shadow.ActiveGeneration(path), PendingIndexGen: gen}); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			if scenario == "ordinary denial" {
				if err := q.WaitPathOutcome(path, time.Second); err != nil || probes.Load() != 0 || modes.Load() != 1 || success.Load() != 1 {
					t.Fatalf("scoped denial: %v", err)
				}
				return
			}
			if scenario != "no identity" && scenario != "no revision" && scenario != "published" {
				select {
				case <-outage:
				case <-ctx.Done():
					t.Fatal("no status probe through outage")
				}
				if q.WaitPathDeadline(path, 100*time.Millisecond) || !q.HasPath(path) || !idx.HasPending(path) || modes.Load() != 1 || probes.Load() < 2 || q.PathTerminalFailure(path) != nil {
					t.Fatalf("lost pending mode: snapshot=%+v modes=%d probes=%d failure=%v", q.Snapshot(), modes.Load(), probes.Load(), q.PathTerminalFailure(path))
				}
				switch scenario {
				case "shutdown":
					q.DrainAll()
				case "writeback stop":
					if err := (&Writeback{queue: q}).Stop(ctx); err == nil {
						t.Error("stop silently lost pending mode")
					}
				case "cancel during HEAD":
					active.Store(true)
					select {
					case <-headEntered:
					case <-ctx.Done():
						t.Fatal("missing HEAD")
					}
					if err := q.CancelPath(path); err != nil {
						t.Fatal(err)
					}
				case "ordered":
					if err := shadow.WriteFull(path, []byte("next"), 1); err != nil {
						t.Fatal(err)
					}
					if _, err := idx.PutWithBaseRev(path, 4, staging.PendingOverwrite, 1); err != nil {
						t.Fatal(err)
					}
					next := attachTestStagingGens(shadow, idx, &CommitEntry{Path: path, Kind: staging.PendingOverwrite, Size: 4, BaseRev: 1})
					if err := q.Enqueue(next); err != nil {
						t.Fatal(err)
					}
				case "cancel":
					if err := q.CancelPath(path); err != nil {
						t.Fatal(err)
					}
				case "new staging":
					if _, err := idx.PutWithBaseRevAndMode(path, 4, staging.PendingNew, 0, 0755, true); err != nil {
						t.Fatal(err)
					}
				}
				active.Store(true)
			}
			idle := q.WaitIdle(ctx)
			outcome := q.WaitPathOutcome(path, time.Second)
			if scenario == "ordered" {
				if idle != nil || outcome != nil || puts.Load() != 2 || modes.Load() != 1 || uploaded.Load() != 2 || success.Load() != 1 || idx.HasPending(path) {
					t.Fatalf("idle=%v result=%v puts=%d chmod=%d uploaded=%d success=%d", idle, outcome, puts.Load(), modes.Load(), uploaded.Load(), success.Load())
				}
				return
			}
			if puts.Load() != 1 || uploaded.Load() != 1 || q.HasPath(path) {
				t.Fatalf("PUT=%d uploaded=%d snapshot=%+v", puts.Load(), uploaded.Load(), q.Snapshot())
			}
			switch scenario {
			case "rollback", "second refusal":
				want := int32(2)
				if scenario == "second refusal" {
					want++
				}
				if idle != nil || outcome != nil || mode.Load() != 0600 || modes.Load() != want || success.Load() != 1 || idx.HasPending(path) || shadow.Has(path) {
					t.Fatalf("idle=%v outcome=%v mode=%o attempts=%d success=%d", idle, outcome, mode.Load(), modes.Load(), success.Load())
				}
			case "cancel", "cancel during HEAD":
				if modes.Load() != 1 || success.Load() != 0 {
					t.Fatal("canceled work ran")
				}
			default:
				want := int32(1)
				if scenario == "lost after HEAD" {
					want++
				}
				if idle == nil || ctx.Err() != nil || outcome == nil || modes.Load() != want || success.Load() != 0 || !idx.HasPending(path) {
					t.Fatalf("unsafe settlement: idle=%v outcome=%v attempts=%d success=%d", idle, outcome, modes.Load(), success.Load())
				}
			}
		})
	}
}
