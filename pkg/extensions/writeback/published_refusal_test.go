package writeback

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
)

func TestPublishedRefusalUnavailable(t *testing.T) {
	old := publishedReadOnlyRetryDelay
	publishedReadOnlyRetryDelay = 25 * time.Millisecond
	t.Cleanup(func() { publishedReadOnlyRetryDelay = old })
	for _, path := range []string{"queue", "uploader"} {
		for _, drain := range []string{"timer", "idle", "path", "shutdown"} {
			t.Run(path+"/"+drain, func(t *testing.T) {
				var puts, status atomic.Int32
				first := make(chan struct{})
				s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					switch {
					case r.Method == http.MethodGet && r.URL.Path == "/v1/status":
						w.WriteHeader(503)
						if status.Add(1) == 1 {
							close(first)
						}
					case r.Method == http.MethodPut:
						puts.Add(1)
						w.WriteHeader(403)
						_, _ = w.Write([]byte(`{"code":"FS_READ_ONLY","error":"frozen"}`))
					default:
						t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
						w.WriteHeader(400)
					}
				}))
				defer s.Close()
				cl := newTestClient(s.URL)
				const file = "/retained"
				var pending func() bool
				var idle func(context.Context) error
				var wait, stop func()
				if path == "queue" {
					shadow, err := staging.NewShadowStoreWithQuota(t.TempDir(), 0, 0)
					if err != nil {
						t.Fatal(err)
					}
					defer shadow.Close()
					index, err := staging.NewPendingIndex(t.TempDir())
					if err != nil {
						t.Fatal(err)
					}
					if err := shadow.WriteFull(file, []byte("data"), 7); err != nil {
						t.Fatal(err)
					}
					gen, err := index.PutWithBaseRev(file, 4, staging.PendingOverwrite, 7)
					if err != nil {
						t.Fatal(err)
					}
					q := NewCommitQueue(cl, shadow, index, nil, 1, 8)
					idle = q.WaitIdle
					stop = func() {
						q.DrainAll()
						if q.HasPath(file) || !isFSReadOnlyError(q.PathTerminalFailure(file)) {
							t.Errorf("shutdown snapshot=%+v outcome=%v", q.Snapshot(), q.PathTerminalFailure(file))
						}
					}
					wait = func() { q.WaitPathDeadline(file, 100*time.Millisecond) }
					pending = func() bool { return index.HasPending(file) }
					if err := q.Enqueue(&CommitEntry{Path: file, BaseRev: 7, Size: 4, Kind: staging.PendingOverwrite,
						ShadowGen: shadow.ActiveGeneration(file), PendingIndexGen: gen}); err != nil {
						stop()
						t.Fatal(err)
					}
				} else {
					cache, err := staging.NewWriteBackCache(t.TempDir())
					if err != nil {
						t.Fatal(err)
					}
					if err := cache.Put(file, []byte("data"), 4, staging.PendingNew); err != nil {
						t.Fatal(err)
					}
					u := NewWriteBackUploader(cl, cache, 1)
					stop, idle = u.DrainAll, u.WaitIdle
					wait = func() { u.WaitPath(file) }
					pending = func() bool { return pendingStillThere(cache, file) }
					u.Submit(file)
				}
				select {
				case <-first:
				case <-time.After(3 * time.Second):
					stop()
					t.Fatal("no status probe")
				}
				switch drain {
				case "idle":
					ctx, cancel := context.WithTimeout(t.Context(), 125*time.Millisecond)
					if err := idle(ctx); err == nil && pending() {
						t.Error("reported idle with a refused generation")
					}
					cancel()
				case "path":
					wait()
				case "timer":
					deadline := time.Now().Add(2 * time.Second)
					for status.Load() < 3 && time.Now().Before(deadline) {
						time.Sleep(5 * time.Millisecond)
					}
				}
				stop()
				t.Logf("unavailable: status=%d PUT=%d retained=%v", status.Load(), puts.Load(), pending())
				if puts.Load() != 1 || !pending() {
					t.Error("failed status checks must preserve pending data without resubmission")
				}
			})
		}
	}
}

func TestPublishedRefusalBatchOwnership(t *testing.T) {
	for _, global := range []bool{true, false} {
		t.Run(map[bool]string{true: "global", false: "partial"}[global], func(t *testing.T) {
			var batches, puts, refused atomic.Int32
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/v1/status":
					_, _ = w.Write([]byte(`{"status":"publishing","inline_threshold":50000}`))
				case "/v1/fs:batch-write":
					batches.Add(1)
					if global {
						w.WriteHeader(403)
						_, _ = w.Write([]byte(`{"code":"FS_READ_ONLY","error":"frozen"}`))
						return
					}
					_, _ = w.Write([]byte(`{"results":[{"path":"/a","status":200,"revision":1},{"path":"/b","status":403,"code":"FS_READ_ONLY","error":"frozen"}]}`))
				default:
					puts.Add(1)
					w.WriteHeader(403)
				}
			}))
			defer s.Close()
			shadow, err := staging.NewShadowStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer shadow.Close()
			idx, err := staging.NewPendingIndex(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			cl := newTestClient(s.URL)
			cl.Warm(t.Context())
			q := NewCommitQueue(cl, shadow, idx, nil, 1, 8)
			q.OnReadOnly = func(error) { refused.Add(1) }
			q.ConfigureBatchWrite(100*time.Millisecond, 2, 4096)
			defer q.DrainAll()
			for _, path := range []string{"/a", "/b"} {
				if err := shadow.WriteFull(path, []byte("x"), 0); err != nil {
					t.Fatal(err)
				}
				gen, err := idx.PutWithBaseRev(path, 1, staging.PendingNew, 0)
				if err != nil {
					t.Fatal(err)
				}
				if err := q.Enqueue(&CommitEntry{Path: path, Size: 1, Kind: staging.PendingNew,
					ShadowGen: shadow.ActiveGeneration(path), PendingIndexGen: gen}); err != nil {
					t.Fatal(err)
				}
			}
			q.DrainAll()
			if batches.Load() != 1 || puts.Load() != 0 || refused.Load() != 1 ||
				idx.HasPending("/a") != global || !idx.HasPending("/b") {
				t.Fatalf("batch=%d singles=%d refused=%d pending a=%v b=%v",
					batches.Load(), puts.Load(), refused.Load(), idx.HasPending("/a"), idx.HasPending("/b"))
			}
		})
	}
}

func TestPublishedRefusalStoppedUploader(t *testing.T) {
	var puts, probes atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.Method {
		case http.MethodGet:
			if probes.Add(1) == 1 {
				w.WriteHeader(503)
				return
			}
			_, _ = w.Write([]byte(`{"status":"active"}`))
		case http.MethodPut:
			if puts.Add(1) == 1 {
				w.WriteHeader(403)
				_, _ = w.Write([]byte(`{"code":"FS_READ_ONLY","error":"frozen"}`))
			}
		default:
			t.Errorf("unexpected %s", req.Method)
		}
	}))
	defer s.Close()
	cache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const path = "/stopped"
	if err := cache.Put(path, []byte("data"), 4, staging.PendingNew); err != nil {
		t.Fatal(err)
	}
	u := NewWriteBackUploader(newTestClient(s.URL), cache, 1)
	u.DrainAll()
	u.Submit(path)
	u.Submit(path)
	if puts.Load() != 1 || probes.Load() != 1 || !pendingStillThere(cache, path) {
		t.Fatalf("status unavailable: PUT=%d probes=%d", puts.Load(), probes.Load())
	}
	u.Submit(path)
	if puts.Load() != 2 || probes.Load() != 2 || pendingStillThere(cache, path) {
		t.Fatalf("after active: PUT=%d probes=%d", puts.Load(), probes.Load())
	}
}

func TestPublishedRefusalMigratedMode(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(403)
		_, _ = w.Write([]byte(`{"code":"FS_READ_ONLY","error":"frozen"}`))
	}))
	defer s.Close()
	wb, err := New(Options{Policy: PolicyWriteBack, Client: newTestClient(s.URL)})
	if err != nil {
		t.Fatal(err)
	}
	h := &bufferingHandle{w: wb, path: "/mode", pendingMode: 0o644, hasPendingMode: true}
	if err := h.applyExplicitMigratedMode(t.Context(), 0o600, 0); !isFSReadOnlyError(err) || !h.hasPendingMode {
		t.Fatalf("explicit chmod lost prior obligation: %v", err)
	}
	if err := h.flushMigratedMode(t.Context()); !isFSReadOnlyError(err) || !h.hasPendingMode {
		t.Fatalf("flush lost pending mode: %v", err)
	}
}

func TestPublishedRefusalChmod(t *testing.T) {
	for _, code := range []string{"FS_READ_ONLY", "FORBIDDEN"} {
		t.Run(code, func(t *testing.T) {
			var puts, modes, refused atomic.Int32
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.URL.Path == "/v1/status":
					_, _ = w.Write([]byte(`{"status":"active"}`))
				case r.Method == http.MethodPut:
					puts.Add(1)
					_, _ = w.Write([]byte(`{"revision":1}`))
				case r.URL.RawQuery == "chmod":
					if modes.Add(1) == 1 {
						w.WriteHeader(403)
						_, _ = w.Write([]byte(`{"code":"` + code + `","error":"denied"}`))
					}
				default:
					t.Errorf("unexpected %s %s", r.Method, r.URL)
				}
			}))
			defer s.Close()
			cache, err := staging.NewWriteBackCache(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			const path = "/mode"
			if err := cache.PutWithBaseRevAndMode(path, []byte("data"), 4, staging.PendingNew, 0, 0o755, true); err != nil {
				t.Fatal(err)
			}
			u := NewWriteBackUploader(newTestClient(s.URL), cache, 1)
			u.OnReadOnly = func(error) { refused.Add(1) }
			u.DrainAll()
			u.Submit(path)
			if code == "FS_READ_ONLY" {
				if meta, ok := cache.GetMeta(path); !ok || meta.Kind != staging.PendingChmod || refused.Load() != 1 {
					t.Fatal("lost refused chmod after content landed")
				}
				u.Submit(path)
				if modes.Load() != 2 {
					t.Fatal("did not resume metadata after active")
				}
			} else if refused.Load() != 0 || modes.Load() != 1 {
				t.Fatal("ordinary scoped denial treated as a freeze")
			}
			if puts.Load() != 1 || pendingStillThere(cache, path) {
				t.Fatal("unexpected repeated upload or pending image")
			}
		})
	}
}

func TestPublishedRefusalStaleActive(t *testing.T) {
	var r publishedRefusal
	refuse := func(reason string) {
		r.note(&client.StatusError{StatusCode: 403, Code: "FS_READ_ONLY", Message: reason}, nil)
	}
	refuse("old")
	entered := make(chan struct{})
	release := make(chan struct{})
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		close(entered)
		<-release
		_, _ = w.Write([]byte(`{"status":"active"}`))
	}))
	defer s.Close()
	result := make(chan error, 1)
	go func() { result <- r.check(t.Context(), newTestClient(s.URL)) }()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		close(release)
		t.Fatal("status probe did not start")
	}
	refuse("new")
	close(release)
	if err := <-result; !isFSReadOnlyError(err) || err.Error() != "new" {
		t.Fatalf("stale active cleared newer refusal: %v", err)
	}
}

func TestPublishedRefusalShutdownRecovery(t *testing.T) {
	const path = "/queued"
	for _, tc := range []struct {
		name   string
		second bool
		want   string
	}{
		{"single", false, "old1"},
		{"same path", true, "new2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var active atomic.Bool
			var puts atomic.Int32
			entered, release := make(chan struct{}), make(chan struct{})
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/v1/status" {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				if r.Method != "PUT" || r.URL.Path != "/v1/fs"+path {
					t.Errorf("unexpected request %s %s", r.Method, r.URL)
					w.WriteHeader(400)
					return
				}
				data, err := io.ReadAll(r.Body)
				if err != nil {
					t.Error(err)
				}
				if rev := r.Header.Get("X-Dat9-Expected-Revision"); rev != "7" {
					t.Errorf("expected revision=%q", rev)
				}
				if puts.Add(1) == 1 {
					if string(data) != "old1" {
						t.Errorf("first PUT=%q", data)
					}
					close(entered)
					<-release
					w.WriteHeader(403)
					_, _ = w.Write([]byte(`{"code":"FS_READ_ONLY","error":"frozen"}`))
					return
				}
				if !active.Load() || string(data) != tc.want {
					t.Errorf("unexpected replay %q active=%v", data, active.Load())
				}
				_, _ = w.Write([]byte(`{"revision":8}`))
			}))
			defer srv.Close()
			dir := t.TempDir()
			openQueue := func() (*staging.Staging, *CommitQueue) {
				t.Helper()
				st, err := staging.NewStagingWithQuota(dir, 0, 0)
				if err != nil {
					t.Fatal(err)
				}
				if err := st.Recover(); err != nil {
					st.Close()
					t.Fatal(err)
				}
				return st, NewCommitQueue(newTestClient(srv.URL), st.Shadow, st.Pending, st.Journal, 2, 8)
			}
			st, q := openQueue()
			stage := func(data string) {
				t.Helper()
				if err := st.Shadow.WriteFull(path, []byte(data), 7); err != nil {
					t.Fatal(err)
				}
				gen, err := st.Pending.PutWithBaseRev(path, 4, staging.PendingOverwrite, 7)
				if err != nil {
					t.Fatal(err)
				}
				if err := q.Enqueue(&CommitEntry{Path: path, BaseRev: 7, Size: 4, Kind: staging.PendingOverwrite, ShadowGen: st.Shadow.ActiveGeneration(path), PendingIndexGen: gen}); err != nil {
					t.Fatal(err)
				}
			}
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			unblock := sync.OnceFunc(func() { close(release) })
			stopped := false
			defer func() {
				unblock()
				if !stopped {
					q.AbandonLayer()
					q.DrainAll()
					st.Close()
				}
			}()
			stage("old1")
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("first PUT did not start")
			}
			if tc.second {
				stage(tc.want)
			}
			done := make(chan error, 1)
			go func() { done <- (&Writeback{queue: q}).Stop(ctx) }()
			for {
				q.mu.Lock()
				ready := q.stopped && (!tc.second || len(q.parked) == 1)
				q.mu.Unlock()
				if ready {
					break
				}
				select {
				case <-ctx.Done():
					t.Fatal("queue did not reach shutdown barrier")
				case <-time.After(time.Millisecond):
				}
			}
			unblock()
			select {
			case err := <-done:
				if !isFSReadOnlyError(err) {
					t.Errorf("stop error = %v", err)
				}
			case <-ctx.Done():
				t.Fatalf("shutdown blocked: %+v", q.Snapshot())
			}
			if q.HasPath(path) || puts.Load() != 1 || !isFSReadOnlyError(q.WaitPathOutcome(path, time.Second)) || !isFSReadOnlyError(q.WaitIdle(ctx)) {
				t.Fatalf("shutdown snapshot=%+v puts=%d outcome=%v", q.Snapshot(), puts.Load(), q.PathTerminalFailure(path))
			}
			if !st.Pending.HasPending(path) || !st.Shadow.Has(path) {
				t.Fatal("shutdown lost staged data")
			}
			st.Close()
			stopped = true
			active.Store(true)
			recovered, next := openQueue()
			defer recovered.Close()
			defer next.DrainAll()
			next.RecoverPending()
			if err := next.WaitIdle(ctx); err != nil {
				t.Fatal(err)
			}
			if puts.Load() != 2 || recovered.Pending.HasPending(path) || recovered.Shadow.Has(path) || next.PathTerminalFailure(path) != nil {
				t.Fatalf("recovery puts=%d failure=%v", puts.Load(), next.PathTerminalFailure(path))
			}
		})
	}
}
