package writeback

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/extensions/core"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
)

func TestPublishedRefusalLatchesFirstError(t *testing.T) {
	var r publishedRefusal
	var notified atomic.Int32
	r.note(&client.StatusError{StatusCode: 403, Code: "FS_READ_ONLY", Message: "old"}, func(error) { notified.Add(1) })
	r.note(&client.StatusError{StatusCode: 403, Code: "FS_READ_ONLY", Message: "new"}, func(error) { notified.Add(1) })
	var se *client.StatusError
	if err := r.blocked(); !errors.As(err, &se) || se.Message != "old" || !isFSReadOnlyError(err) {
		t.Fatalf("blocked = %v, want first refusal", err)
	}
	if notified.Load() != 1 {
		t.Fatalf("notified = %d, want 1", notified.Load())
	}

	var ordinary publishedRefusal
	ordinary.note(&client.StatusError{StatusCode: 403, Code: "FORBIDDEN", Message: "scoped"}, func(error) {
		t.Fatal("ordinary 403 notified read-only latch")
	})
	if ordinary.blocked() != nil {
		t.Fatal("ordinary 403 latched read-only refusal")
	}
}

func TestPublishedRefusalQueueRetainsPendingForRemount(t *testing.T) {
	const path = "/queued"
	var puts, statusGets, notified atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/v1/status":
			statusGets.Add(1)
			http.Error(w, "status probe must not run", http.StatusInternalServerError)
		case r.Method == http.MethodPut && r.URL.Path == "/v1/fs"+path:
			if puts.Add(1) == 1 {
				w.WriteHeader(http.StatusForbidden)
				_, _ = fmt.Fprint(w, `{"code":"FS_READ_ONLY","error":"frozen"}`)
				return
			}
			_, _ = fmt.Fprint(w, `{"revision":8}`)
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer srv.Close()

	dir := t.TempDir()
	st, err := staging.NewStagingWithQuota(dir, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Recover(); err != nil {
		st.Close()
		t.Fatal(err)
	}
	if err := st.Shadow.WriteFull(path, []byte("data"), 7); err != nil {
		st.Close()
		t.Fatal(err)
	}
	gen, err := st.Pending.PutWithBaseRev(path, 4, staging.PendingOverwrite, 7)
	if err != nil {
		st.Close()
		t.Fatal(err)
	}

	q := NewCommitQueue(newTestClient(srv.URL), st.Shadow, st.Pending, st.Journal, 1, 8)
	q.OnReadOnly = func(error) { notified.Add(1) }
	if err := q.Enqueue(&CommitEntry{Path: path, BaseRev: 7, Size: 4, Kind: staging.PendingOverwrite,
		ShadowGen: st.Shadow.ActiveGeneration(path), PendingIndexGen: gen}); err != nil {
		st.Close()
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := q.WaitIdle(ctx); !isFSReadOnlyError(err) {
		t.Fatalf("WaitIdle = %v, want FS_READ_ONLY", err)
	}
	if err := q.WaitPathOutcome(path, time.Second); !isFSReadOnlyError(err) {
		t.Fatalf("WaitPathOutcome = %v, want FS_READ_ONLY", err)
	}
	if puts.Load() != 1 || statusGets.Load() != 0 || notified.Load() != 1 {
		t.Fatalf("PUT=%d status=%d notified=%d", puts.Load(), statusGets.Load(), notified.Load())
	}
	if q.HasPath(path) || !st.Pending.HasPending(path) || !st.Shadow.Has(path) {
		t.Fatalf("queue=%v pending=%v shadow=%v", q.Snapshot(), st.Pending.HasPending(path), st.Shadow.Has(path))
	}
	if err := (&Writeback{queue: q}).Stop(ctx); !isFSReadOnlyError(err) {
		t.Fatalf("Stop = %v, want FS_READ_ONLY", err)
	}
	st.Close()

	recovered, err := staging.NewStagingWithQuota(dir, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()
	if err := recovered.Recover(); err != nil {
		t.Fatal(err)
	}
	next := NewCommitQueue(newTestClient(srv.URL), recovered.Shadow, recovered.Pending, recovered.Journal, 1, 8)
	defer next.DrainAll()
	next.RecoverPending()
	if err := next.WaitIdle(ctx); err != nil {
		t.Fatalf("recovered WaitIdle = %v", err)
	}
	if puts.Load() != 2 || recovered.Pending.HasPending(path) || recovered.Shadow.Has(path) || next.PathTerminalFailure(path) != nil {
		t.Fatalf("recovery PUT=%d pending=%v shadow=%v failure=%v", puts.Load(), recovered.Pending.HasPending(path), recovered.Shadow.Has(path), next.PathTerminalFailure(path))
	}
}

func TestPublishedRefusalConflictResolutionRetainsPending(t *testing.T) {
	const path = "/conflict-readonly"
	var puts, stats, reads, notified atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodHead:
			stats.Add(1)
			w.Header().Set("X-Dat9-Revision", "10")
			w.Header().Set("Content-Length", "12")
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			reads.Add(1)
			_, _ = w.Write([]byte("server-data!"))
		case http.MethodPut:
			if puts.Add(1) == 1 {
				http.Error(w, `{"error":"revision conflict"}`, http.StatusConflict)
				return
			}
			w.WriteHeader(http.StatusForbidden)
			_, _ = fmt.Fprint(w, `{"code":"FS_READ_ONLY","error":"frozen"}`)
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer srv.Close()

	shadow, err := staging.NewShadowStoreWithQuota(t.TempDir(), 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer shadow.Close()
	pending, err := staging.NewPendingIndex(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := shadow.WriteFull(path, []byte("local-data!"), 5); err != nil {
		t.Fatal(err)
	}
	if _, err := pending.PutWithBaseRev(path, 12, staging.PendingOverwrite, 5); err != nil {
		t.Fatal(err)
	}
	cq := NewCommitQueue(newTestClient(srv.URL), shadow, pending, nil, 1, 8)
	defer cq.DrainAll()
	cq.OnReadOnly = func(error) { notified.Add(1) }
	if err := cq.Enqueue(attachTestStagingGens(shadow, pending, &CommitEntry{
		Path: path, BaseRev: 5, Size: 12, Kind: staging.PendingOverwrite,
	})); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := cq.WaitIdle(ctx); !isFSReadOnlyError(err) {
		t.Fatalf("WaitIdle = %v, want FS_READ_ONLY", err)
	}
	if err := cq.WaitPathOutcome(path, time.Second); !isFSReadOnlyError(err) {
		t.Fatalf("WaitPathOutcome = %v, want FS_READ_ONLY", err)
	}
	if puts.Load() != 2 || stats.Load() != 1 || reads.Load() != 1 || notified.Load() != 1 {
		t.Fatalf("PUT=%d HEAD=%d GET=%d notified=%d", puts.Load(), stats.Load(), reads.Load(), notified.Load())
	}
	meta, ok := pending.GetMeta(path)
	if !ok || meta.Kind != staging.PendingOverwrite || !shadow.Has(path) {
		t.Fatalf("pending meta=%+v ok=%v shadow=%v, want preserved overwrite", meta, ok, shadow.Has(path))
	}
}

func TestPublishedRefusalGrowthResolutionRetainsPending(t *testing.T) {
	const path = "/grown-readonly"
	const headerSnapshot = "header-snapshot"
	const grownSnapshot = "grown-snapshot"
	header := bytes.Repeat([]byte("H"), 4096)
	grown := append(append([]byte(nil), header...), bytes.Repeat([]byte("G"), 8192)...)
	var puts, heads, gets, notified atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/fs"+path {
			t.Errorf("unexpected path %s", r.URL.Path)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		switch r.Method {
		case http.MethodPut:
			body := new(bytes.Buffer)
			if _, err := body.ReadFrom(r.Body); err != nil {
				t.Errorf("read PUT body: %v", err)
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			puts.Add(1)
			if bytes.Equal(body.Bytes(), header) {
				_, _ = fmt.Fprint(w, `{"revision":1}`)
				return
			}
			if r.Header.Get("X-Dat9-Expected-Revision") == "0" {
				http.Error(w, `{"error":"revision conflict"}`, http.StatusConflict)
				return
			}
			w.WriteHeader(http.StatusForbidden)
			_, _ = fmt.Fprint(w, `{"code":"FS_READ_ONLY","error":"frozen"}`)
		case http.MethodHead:
			heads.Add(1)
			w.Header().Set("X-Dat9-Revision", "1")
			w.Header().Set("Content-Length", fmt.Sprint(len(header)))
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			gets.Add(1)
			_, _ = w.Write(header)
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer srv.Close()

	shadow, err := staging.NewShadowStoreWithQuota(t.TempDir(), 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer shadow.Close()
	pending, err := staging.NewPendingIndex(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	c := newTestClient(srv.URL)
	c.SetSmallFileThresholdForTests(1 << 20)
	cq := NewCommitQueue(c, shadow, pending, nil, 1, 8)
	defer cq.DrainAll()
	cq.OnReadOnly = func(error) { notified.Add(1) }

	if err := shadow.WriteFull(path, header, 0); err != nil {
		t.Fatal(err)
	}
	headerPending, err := pending.PutWithBaseRevAndModeAndLineage(path, int64(len(header)), staging.PendingNew, 0, 0, false, headerSnapshot, "", true)
	if err != nil {
		t.Fatal(err)
	}
	if err := cq.Enqueue(&CommitEntry{
		Path: path, BaseRev: 0, PayloadBaseRev: 0, PayloadBaseRevSet: true,
		Size: int64(len(header)), Kind: staging.PendingNew, MutationSeq: 1,
		ShadowGen: shadow.ActiveGeneration(path), PendingIndexGen: headerPending,
		SnapshotID: headerSnapshot, liveLineageProof: true,
	}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := cq.WaitIdle(ctx); err != nil {
		t.Fatalf("first WaitIdle = %v", err)
	}

	if err := shadow.WriteFull(path, grown, 0); err != nil {
		t.Fatal(err)
	}
	grownPending, err := pending.PutWithBaseRevAndModeAndLineage(path, int64(len(grown)), staging.PendingNew, 0, 0, false, grownSnapshot, headerSnapshot, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := cq.Enqueue(&CommitEntry{
		Path: path, BaseRev: 0, PayloadBaseRev: 0, PayloadBaseRevSet: true,
		Size: int64(len(grown)), Kind: staging.PendingNew, MutationSeq: 2,
		ShadowGen: shadow.ActiveGeneration(path), PendingIndexGen: grownPending,
		SnapshotID: grownSnapshot, ParentSnapshotID: headerSnapshot, liveLineageProof: true,
	}); err != nil {
		t.Fatal(err)
	}
	if err := cq.WaitIdle(ctx); !isFSReadOnlyError(err) {
		t.Fatalf("grown WaitIdle = %v, want FS_READ_ONLY", err)
	}
	if err := cq.WaitPathOutcome(path, time.Second); !isFSReadOnlyError(err) {
		t.Fatalf("WaitPathOutcome = %v, want FS_READ_ONLY", err)
	}
	if puts.Load() != 3 || heads.Load() != 1 || gets.Load() != 1 || notified.Load() != 1 {
		t.Fatalf("PUT=%d HEAD=%d GET=%d notified=%d", puts.Load(), heads.Load(), gets.Load(), notified.Load())
	}
	meta, ok := pending.GetMeta(path)
	if !ok || meta.Kind != staging.PendingNew || !shadow.Has(path) {
		t.Fatalf("pending meta=%+v ok=%v shadow=%v, want preserved create", meta, ok, shadow.Has(path))
	}
}

func TestPublishedRefusalUploaderRetainsCache(t *testing.T) {
	const path = "/readonly"
	var puts, statusGets, notified atomic.Int32
	refused := make(chan struct{}, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/status" {
			statusGets.Add(1)
			http.Error(w, "status probe must not run", http.StatusInternalServerError)
			return
		}
		puts.Add(1)
		w.WriteHeader(http.StatusForbidden)
		_, _ = fmt.Fprint(w, `{"code":"FS_READ_ONLY","error":"frozen"}`)
	}))
	defer srv.Close()

	cache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := cache.Put(path, []byte("preserve me"), 9, staging.PendingNew); err != nil {
		t.Fatal(err)
	}
	u := NewWriteBackUploader(newTestClient(srv.URL), cache, 1)
	u.OnReadOnly = func(error) {
		notified.Add(1)
		refused <- struct{}{}
	}
	u.Submit(path)
	select {
	case <-refused:
	case <-time.After(2 * time.Second):
		t.Fatal("no read-only refusal")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := u.WaitIdle(ctx); !isFSReadOnlyError(err) {
		t.Fatalf("WaitIdle = %v, want FS_READ_ONLY", err)
	}
	u.Submit(path)
	if err := u.WaitIdle(ctx); !isFSReadOnlyError(err) {
		t.Fatalf("second WaitIdle = %v, want FS_READ_ONLY", err)
	}
	if puts.Load() != 1 || statusGets.Load() != 0 || notified.Load() != 1 {
		t.Fatalf("PUT=%d status=%d notified=%d", puts.Load(), statusGets.Load(), notified.Load())
	}
	if data, ok := cache.Get(path); !ok || string(data) != "preserve me" {
		t.Fatalf("cache = %q %v, want preserved", data, ok)
	}
	if err := (&Writeback{uploader: u, queue: &CommitQueue{stopped: true}}).Stop(ctx); !isFSReadOnlyError(err) {
		t.Fatalf("Stop = %v, want FS_READ_ONLY", err)
	}
	if data, ok := cache.Get(path); !ok || string(data) != "preserve me" {
		t.Fatalf("cache after Stop = %q %v, want preserved", data, ok)
	}
}

func TestPublishedRefusalBatchOwnership(t *testing.T) {
	for _, global := range []bool{true, false} {
		t.Run(map[bool]string{true: "global", false: "partial"}[global], func(t *testing.T) {
			var batches, puts, refused, statusGets atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/v1/status":
					statusGets.Add(1)
					_, _ = fmt.Fprint(w, `{"status":"active","inline_threshold":50000}`)
				case "/v1/fs:batch-write":
					batches.Add(1)
					if global {
						w.WriteHeader(http.StatusForbidden)
						_, _ = fmt.Fprint(w, `{"code":"FS_READ_ONLY","error":"frozen"}`)
						return
					}
					_, _ = fmt.Fprint(w, `{"results":[{"path":"/a","status":200,"revision":1},{"path":"/b","status":403,"code":"FS_READ_ONLY","error":"frozen"}]}`)
				default:
					puts.Add(1)
					w.WriteHeader(http.StatusForbidden)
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
			cl := newTestClient(srv.URL)
			cl.Warm(t.Context())
			baseline := statusGets.Load()
			q := NewCommitQueue(cl, shadow, idx, nil, 1, 8)
			q.OnReadOnly = func(error) { refused.Add(1) }
			q.ConfigureBatchWrite(100*time.Millisecond, 2, 4096)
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
			if batches.Load() != 1 || puts.Load() != 0 || refused.Load() != 1 || statusGets.Load() != baseline ||
				idx.HasPending("/a") != global || !idx.HasPending("/b") {
				t.Fatalf("batch=%d singles=%d refused=%d status=%d pending a=%v b=%v",
					batches.Load(), puts.Load(), refused.Load(), statusGets.Load()-baseline, idx.HasPending("/a"), idx.HasPending("/b"))
			}
		})
	}
}

func TestPublishedRefusalUploaderChmod(t *testing.T) {
	for _, code := range []string{"FS_READ_ONLY", "FORBIDDEN"} {
		t.Run(code, func(t *testing.T) {
			var puts, modes, refused, statusGets atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.URL.Path == "/v1/status":
					statusGets.Add(1)
					http.Error(w, "status probe must not run", http.StatusInternalServerError)
				case r.Method == http.MethodPut:
					puts.Add(1)
					_, _ = w.Write([]byte(`{"revision":1}`))
				case r.URL.RawQuery == "chmod":
					modes.Add(1)
					w.WriteHeader(http.StatusForbidden)
					_, _ = fmt.Fprintf(w, `{"code":%q,"error":"denied"}`, code)
				default:
					t.Errorf("unexpected %s %s", r.Method, r.URL)
				}
			}))
			defer srv.Close()
			cache, err := staging.NewWriteBackCache(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			const path = "/mode"
			if err := cache.PutWithBaseRevAndMode(path, []byte("data"), 4, staging.PendingNew, 0, 0o755, true); err != nil {
				t.Fatal(err)
			}
			u := NewWriteBackUploader(newTestClient(srv.URL), cache, 1)
			u.OnReadOnly = func(error) { refused.Add(1) }
			u.Submit(path)
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			if code == "FS_READ_ONLY" {
				if err := u.WaitIdle(ctx); !isFSReadOnlyError(err) {
					t.Fatalf("WaitIdle = %v, want FS_READ_ONLY", err)
				}
				meta, ok := cache.GetMeta(path)
				if !ok || meta.Kind != staging.PendingChmod || puts.Load() != 1 || modes.Load() != 1 || refused.Load() != 1 || statusGets.Load() != 0 {
					t.Fatalf("meta=%+v ok=%v PUT=%d chmod=%d refused=%d status=%d", meta, ok, puts.Load(), modes.Load(), refused.Load(), statusGets.Load())
				}
				u.Submit(path)
				if err := u.WaitIdle(ctx); !isFSReadOnlyError(err) {
					t.Fatalf("second WaitIdle = %v, want FS_READ_ONLY", err)
				}
				if modes.Load() != 1 {
					t.Fatalf("chmod retried after refusal: %d", modes.Load())
				}
			} else {
				if err := u.WaitIdle(ctx); err != nil {
					t.Fatal(err)
				}
				if puts.Load() != 1 || modes.Load() != 1 || refused.Load() != 0 || statusGets.Load() != 0 || pendingStillThere(cache, path) {
					t.Fatalf("PUT=%d chmod=%d refused=%d status=%d pending=%v", puts.Load(), modes.Load(), refused.Load(), statusGets.Load(), pendingStillThere(cache, path))
				}
			}
			u.DrainAll()
		})
	}
}

func TestPublishedRefusalMigratedMode(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = fmt.Fprint(w, `{"code":"FS_READ_ONLY","error":"frozen"}`)
	}))
	defer srv.Close()
	wb, err := New(Options{Policy: PolicyWriteBack, Client: newTestClient(srv.URL)})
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

func TestPublishedRefusalBlocksCloseSyncSynchronousReplay(t *testing.T) {
	var puts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/status" && r.Method == http.MethodGet {
			_, _ = fmt.Fprint(w, `{"status":"active","max_upload_bytes":1073741824,"inline_threshold":1048576}`)
			return
		}
		switch r.Method {
		case http.MethodHead:
			http.NotFound(w, r)
		case http.MethodPut:
			puts.Add(1)
			w.WriteHeader(http.StatusForbidden)
			_, _ = fmt.Fprint(w, `{"code":"FS_READ_ONLY","error":"frozen"}`)
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer srv.Close()

	cl := newTestClient(srv.URL)
	cache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	ledger, err := staging.NewStaging(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer ledger.Close()
	wb, err := New(Options{
		Policy:     PolicyCloseSync,
		Client:     cl,
		SyncMode:   "strict",
		WriteCache: cache,
		Staging:    ledger,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := wb.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = wb.Stop(context.Background()) }()

	terminal, err := core.New(cl, core.Options{})
	if err != nil {
		t.Fatal(err)
	}
	chain, err := fs.NewChain(wb, terminal)
	if err != nil {
		t.Fatal(err)
	}

	ctx := t.Context()
	res, err := chain.Dispatch(ctx, &fs.Op{
		Kind:  fs.OpCreate,
		Path:  "/accepted",
		Flags: uint32(syscall.O_CREAT | syscall.O_WRONLY | syscall.O_TRUNC),
		Mode:  0o644,
	})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if err := res.Handle.Write(ctx, 0, []byte("payload")); err != nil {
		t.Fatalf("write: %v", err)
	}

	if got := fs.StatusOf(res.Handle.Sync(ctx)); got != gofuse.Status(syscall.EROFS) {
		t.Fatalf("first Sync = %v, want EROFS", got)
	}
	if puts.Load() != 1 {
		t.Fatalf("first Sync PUTs = %d, want 1", puts.Load())
	}
	if got := fs.StatusOf(res.Handle.Sync(ctx)); got != gofuse.Status(syscall.EROFS) {
		t.Fatalf("second Sync = %v, want EROFS", got)
	}
	if got := fs.StatusOf(res.Handle.Flush(ctx)); got != gofuse.Status(syscall.EROFS) {
		t.Fatalf("Flush = %v, want EROFS", got)
	}
	if puts.Load() != 1 {
		t.Fatalf("PUTs after blocked Sync/Flush = %d, want 1", puts.Load())
	}
	_ = res.Handle.Release(ctx)
	if puts.Load() != 1 {
		t.Fatalf("PUTs after Release = %d, want 1", puts.Load())
	}
	if err := wb.Drain(ctx); err == nil {
		t.Fatal("Drain succeeded after refused close-sync writes")
	}
}

func TestPublishedRefusalBlocksForegroundSyncAndKeepsStaging(t *testing.T) {
	var puts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/v1/status" && r.Method == http.MethodGet:
			_, _ = fmt.Fprint(w, `{"status":"active","max_upload_bytes":1073741824,"inline_threshold":1048576}`)
		case r.Method == http.MethodHead:
			http.NotFound(w, r)
		case r.Method == http.MethodPut:
			puts.Add(1)
			_, _ = fmt.Fprint(w, `{"revision":1}`)
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer srv.Close()

	cl := newTestClient(srv.URL)
	cache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	ledger, err := staging.NewStaging(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer ledger.Close()
	wb, err := New(Options{
		Policy:     PolicyWriteBack,
		Client:     cl,
		SyncMode:   "strict",
		WriteCache: cache,
		Staging:    ledger,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := wb.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = wb.Stop(context.Background()) }()

	terminal, err := core.New(cl, core.Options{})
	if err != nil {
		t.Fatal(err)
	}
	chain, err := fs.NewChain(wb, terminal)
	if err != nil {
		t.Fatal(err)
	}

	ctx := t.Context()
	res, err := chain.Dispatch(ctx, &fs.Op{
		Kind:  fs.OpCreate,
		Path:  "/foreground",
		Flags: uint32(syscall.O_CREAT | syscall.O_WRONLY | syscall.O_TRUNC),
		Mode:  0o644,
	})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if err := res.Handle.Write(ctx, 0, []byte("payload")); err != nil {
		t.Fatalf("write: %v", err)
	}

	wb.NotePublishedReadOnly(&client.StatusError{
		StatusCode: http.StatusForbidden,
		Code:       "FS_READ_ONLY",
		Message:    "frozen",
	})
	if got := fs.StatusOf(res.Handle.Sync(ctx)); got != gofuse.Status(syscall.EROFS) {
		t.Fatalf("Sync after foreground refusal = %v, want EROFS", got)
	}
	_ = res.Handle.Flush(ctx)
	if puts.Load() != 0 {
		t.Fatalf("PUTs after foreground refusal = %d, want 0", puts.Load())
	}
	if !ledger.Shadow.Has("/foreground") || !ledger.Pending.HasPending("/foreground") {
		t.Fatal("foreground refusal dropped local staging")
	}
	if err := wb.Drain(ctx); err == nil {
		t.Fatal("Drain succeeded after refused foreground write")
	}
	_ = res.Handle.Release(ctx)
	if puts.Load() != 0 {
		t.Fatalf("PUTs after Release = %d, want 0", puts.Load())
	}
}

func TestPublishedRefusalWritebackStrictFsyncPreservesStatus(t *testing.T) {
	for _, code := range []string{"FS_READ_ONLY", "FORBIDDEN"} {
		t.Run(code, func(t *testing.T) {
			var puts atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.URL.Path == "/v1/status" && r.Method == http.MethodGet:
					_, _ = fmt.Fprint(w, `{"status":"active","max_upload_bytes":1073741824,"inline_threshold":1048576}`)
				case r.Method == http.MethodHead:
					http.NotFound(w, r)
				case r.Method == http.MethodPut:
					puts.Add(1)
					// Let strict Sync finish staging and check the gate before the
					// queue worker observes the terminal response.
					time.Sleep(50 * time.Millisecond)
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusForbidden)
					_, _ = fmt.Fprintf(w, `{"code":%q,"error":"denied"}`, code)
				default:
					t.Errorf("unexpected request %s %s", r.Method, r.URL)
					w.WriteHeader(http.StatusInternalServerError)
				}
			}))
			defer srv.Close()

			cl := newTestClient(srv.URL)
			ledger, err := staging.NewStaging(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer ledger.Close()
			wb, err := New(Options{
				Policy:   PolicyWriteBack,
				Client:   cl,
				SyncMode: "strict",
				Staging:  ledger,
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := wb.Start(t.Context()); err != nil {
				t.Fatal(err)
			}
			defer func() { _ = wb.Stop(context.Background()) }()

			terminal, err := core.New(cl, core.Options{})
			if err != nil {
				t.Fatal(err)
			}
			chain, err := fs.NewChain(wb, terminal)
			if err != nil {
				t.Fatal(err)
			}
			ctx := t.Context()
			res, err := chain.Dispatch(ctx, &fs.Op{
				Kind:  fs.OpCreate,
				Path:  "/strict-status",
				Flags: uint32(syscall.O_CREAT | syscall.O_WRONLY | syscall.O_TRUNC),
				Mode:  0o644,
			})
			if err != nil {
				t.Fatalf("create: %v", err)
			}
			if err := res.Handle.Write(ctx, 0, []byte("payload")); err != nil {
				t.Fatalf("write: %v", err)
			}

			err = res.Handle.Sync(ctx)
			if code == "FS_READ_ONLY" {
				if got := fs.StatusOf(err); got != gofuse.Status(syscall.EROFS) {
					t.Fatalf("first Sync = %v (err=%v), want EROFS", got, err)
				}
				if got := fs.StatusOf(res.Handle.Sync(ctx)); got != gofuse.Status(syscall.EROFS) || puts.Load() != 1 {
					t.Fatalf("second Sync = %v PUTs=%d, want EROFS/1", got, puts.Load())
				}
			} else {
				if got := fs.StatusOf(err); got != gofuse.Status(syscall.EIO) {
					t.Fatalf("FORBIDDEN Sync = %v (err=%v), want EIO", got, err)
				}
				if blocked := wb.refusal.blocked(); blocked != nil {
					t.Fatalf("ordinary FORBIDDEN latched read-only refusal: %v", blocked)
				}
			}
			_ = res.Handle.Release(ctx)
		})
	}
}
