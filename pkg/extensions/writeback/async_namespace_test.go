package writeback

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/internal/testbackend"
	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/extensions/core"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/dircache"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
)

func TestAsyncNamespaceQueueCausalOrderingAndParallelism(t *testing.T) {
	var (
		mu             sync.Mutex
		order          []string
		inFlightDelete atomic.Int32
		maxDeleteConc  atomic.Int32
		twoConcurrent  = make(chan struct{})
		twoOnce        sync.Once
	)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := strings.TrimPrefix(r.URL.Path, "/v1/fs")
		switch {
		case r.Method == http.MethodPost && r.URL.Query().Has("mkdir"):
			mu.Lock()
			order = append(order, "MKDIR:"+p)
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodDelete && r.URL.Query().Get("kind") == "file":
			cur := inFlightDelete.Add(1)
			for {
				prev := maxDeleteConc.Load()
				if cur <= prev || maxDeleteConc.CompareAndSwap(prev, cur) {
					break
				}
			}
			if cur >= 2 {
				twoOnce.Do(func() { close(twoConcurrent) })
			}
			select {
			case <-twoConcurrent:
			case <-time.After(200 * time.Millisecond):
			}
			inFlightDelete.Add(-1)
			mu.Lock()
			order = append(order, "DEL:"+p)
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodDelete:
			mu.Lock()
			order = append(order, "RMDIR:"+p)
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer ts.Close()

	cl := client.New(ts.URL, "")
	q := newAsyncNamespaceQueue(cl, "/", 4, nil)
	defer q.Stop()

	// Nested mkdirs must execute strictly parent -> child -> grandchild.
	for _, d := range []string{"/a", "/a/b", "/a/b/c"} {
		if err := q.EnqueueMkdir(d, 0o755); err != nil {
			t.Fatalf("EnqueueMkdir(%s): %v", d, err)
		}
	}
	if err := q.WaitIdle(context.Background()); err != nil {
		t.Fatalf("WaitIdle mkdirs: %v", err)
	}

	mu.Lock()
	gotMkdir := append([]string(nil), order...)
	order = nil
	mu.Unlock()
	wantMkdir := []string{"MKDIR:/a", "MKDIR:/a/b", "MKDIR:/a/b/c"}
	if strings.Join(gotMkdir, ",") != strings.Join(wantMkdir, ",") {
		t.Fatalf("mkdir order = %v, want %v", gotMkdir, wantMkdir)
	}

	// Sibling file deletes should run in parallel, while rmdir waits for all of them.
	for i := range 6 {
		if err := q.EnqueueDelete(fmt.Sprintf("/dir/f%d", i)); err != nil {
			t.Fatalf("EnqueueDelete: %v", err)
		}
	}
	if err := q.EnqueueRmdir("/dir"); err != nil {
		t.Fatalf("EnqueueRmdir: %v", err)
	}
	if err := q.WaitIdle(context.Background()); err != nil {
		t.Fatalf("WaitIdle deletes: %v", err)
	}

	if maxDeleteConc.Load() < 2 {
		t.Fatalf("expected concurrent sibling deletes (max concurrency >= 2), got %d", maxDeleteConc.Load())
	}
	mu.Lock()
	gotDel := append([]string(nil), order...)
	mu.Unlock()
	if len(gotDel) != 7 || gotDel[len(gotDel)-1] != "RMDIR:/dir" {
		t.Fatalf("expected RMDIR:/dir strictly after all 6 DEL ops, got %v", gotDel)
	}
}

func TestAsyncNamespaceQueueMkdirRmdirCoalescing(t *testing.T) {
	gate := make(chan struct{})
	gateHit := make(chan struct{})
	var (
		mu    sync.Mutex
		calls []string
	)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := strings.TrimPrefix(r.URL.Path, "/v1/fs")
		if p == "/hold" && r.Method == http.MethodPost && r.URL.Query().Has("mkdir") {
			close(gateHit)
			<-gate
		}
		mu.Lock()
		calls = append(calls, r.Method+":"+p+"?"+r.URL.RawQuery)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer ts.Close()

	cl := client.New(ts.URL, "")
	q := newAsyncNamespaceQueue(cl, "/", 2, nil)
	defer q.Stop()

	// Block the ancestor "/hold" so queued children under "/hold/..." stay queued.
	if err := q.EnqueueMkdir("/hold", 0o755); err != nil {
		t.Fatalf("EnqueueMkdir(/hold): %v", err)
	}
	<-gateHit

	// Case 1: pure local mkdir+rmdir with zero remote writes under it -> 0 HTTP ops.
	if err := q.EnqueueMkdir("/hold/ephemeral", 0o755); err != nil {
		t.Fatalf("EnqueueMkdir(/hold/ephemeral): %v", err)
	}
	canceled, needRemote := q.TryCancelPendingMkdir("/hold/ephemeral")
	if !canceled || needRemote {
		t.Fatalf("TryCancelPendingMkdir(ephemeral) = (%v, %v), want (true, false)", canceled, needRemote)
	}

	// Case 2: mkdir + child upload touched server (EnsureParentDirsTx) + rmdir
	// -> redundant mkdir dropped, remote rmdir still required.
	if err := q.EnqueueMkdir("/hold/touched", 0o755); err != nil {
		t.Fatalf("EnqueueMkdir(/hold/touched): %v", err)
	}
	q.MarkAncestorsRemoteMayExist("/hold/touched/file.txt")
	canceled, needRemote = q.TryCancelPendingMkdir("/hold/touched")
	if !canceled || !needRemote {
		t.Fatalf("TryCancelPendingMkdir(touched) = (%v, %v), want (true, true)", canceled, needRemote)
	}
	if err := q.EnqueueRmdir("/hold/touched"); err != nil {
		t.Fatalf("EnqueueRmdir(/hold/touched): %v", err)
	}

	close(gate)
	if err := q.WaitIdle(context.Background()); err != nil {
		t.Fatalf("WaitIdle: %v", err)
	}

	mu.Lock()
	got := append([]string(nil), calls...)
	mu.Unlock()
	for _, c := range got {
		if strings.Contains(c, "/hold/ephemeral") {
			t.Fatalf("coalesced /hold/ephemeral should issue 0 HTTP calls, saw %v", got)
		}
		if strings.HasPrefix(c, "POST:/hold/touched") {
			t.Fatalf("redundant mkdir on /hold/touched should be canceled, saw %v", got)
		}
	}
	foundRmdir := false
	for _, c := range got {
		if strings.HasPrefix(c, "DELETE:/hold/touched") {
			foundRmdir = true
		}
	}
	if !foundRmdir {
		t.Fatalf("expected remote DELETE for touched /hold/touched, got %v", got)
	}
}

func TestAsyncNamespaceDeleteThenRecreateCausalBarrier(t *testing.T) {
	b := testbackend.NewBackend()
	b.Seed("/reuse.txt", []byte("v1"))

	deleteStarted := make(chan struct{})
	releaseDelete := make(chan struct{})
	var (
		mu       sync.Mutex
		timeline []string
	)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := strings.TrimPrefix(r.URL.Path, "/v1/fs")
		if r.URL.Path == "/v1/status" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status":           "ok",
				"inline_threshold": 50000,
			})
			return
		}
		if p == "/reuse.txt" && r.Method == http.MethodDelete {
			close(deleteStarted)
			<-releaseDelete
			mu.Lock()
			timeline = append(timeline, "DELETE")
			mu.Unlock()
		}
		if p == "/reuse.txt" && r.Method == http.MethodPut {
			mu.Lock()
			timeline = append(timeline, "PUT")
			mu.Unlock()
		}
		b.ServeHTTP(w, r)
	}))
	defer ts.Close()

	cl := client.New(ts.URL, "")
	coreExt, err := core.New(cl, core.Options{RemoteRoot: "/", Exclusive: true})
	if err != nil {
		t.Fatalf("core.New: %v", err)
	}
	dc := dircache.New(time.Hour)
	coreExt.Attach(dc)

	wb, err := New(Options{
		Policy:              PolicyWriteBack,
		Client:              cl,
		RemoteRoot:          "/",
		WriteCacheDir:       t.TempDir(),
		WriteCacheFreeRatio: -1,
		UploadConcurrency:   1,
		LazyStaging:         true,
		Exclusive:           true,
	})
	if err != nil {
		t.Fatalf("writeback.New: %v", err)
	}
	wb.SetNamespaceCache(dc)
	defer func() { _ = wb.Stop(context.Background()) }()

	ch, err := fs.NewChain(wb, coreExt)
	if err != nil {
		t.Fatalf("fs.NewChain: %v", err)
	}
	ctx := context.Background()

	// Unlink returns immediately while remote DELETE is held in flight.
	if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpUnlink, Path: "/reuse.txt"}); err != nil {
		t.Fatalf("OpUnlink: %v", err)
	}
	<-deleteStarted

	// Lookup immediately sees ENOENT via local tombstone (0 HEAD).
	if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpLookup, Path: "/reuse.txt"}); !fs.IsNotFound(err) {
		t.Fatalf("OpLookup during pending delete: err=%v, want ENOENT", err)
	}

	// Recreate immediately with new contents while DELETE is still blocked.
	res, err := ch.Dispatch(ctx, &fs.Op{
		Kind:  fs.OpCreate,
		Path:  "/reuse.txt",
		Flags: uint32(syscall.O_CREAT | syscall.O_EXCL | syscall.O_WRONLY),
		Mode:  0o644,
	})
	if err != nil {
		t.Fatalf("OpCreate recreate: %v", err)
	}
	if err := res.Handle.Write(ctx, 0, []byte("v2-recreated")); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if err := res.Handle.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if err := res.Handle.Release(ctx); err != nil {
		t.Fatalf("Release: %v", err)
	}

	// Give uploader time to pop /reuse.txt; it must block on BeforeUpload until DELETE finishes.
	time.Sleep(40 * time.Millisecond)
	mu.Lock()
	premature := len(timeline)
	mu.Unlock()
	if premature != 0 {
		t.Fatalf("PUT raced ahead of in-flight DELETE: timeline=%v", timeline)
	}

	close(releaseDelete)
	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}

	mu.Lock()
	gotTimeline := append([]string(nil), timeline...)
	mu.Unlock()
	if len(gotTimeline) != 2 || gotTimeline[0] != "DELETE" || gotTimeline[1] != "PUT" {
		t.Fatalf("causal timeline = %v, want [DELETE PUT]", gotTimeline)
	}
	node, ok := b.Node("/reuse.txt")
	if !ok || string(node.Data) != "v2-recreated" {
		t.Fatalf("remote /reuse.txt = (%v, %q), want v2-recreated", ok, string(node.Data))
	}
}

func TestAsyncNamespaceTerminalErrorSurfacesOnDrain(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			http.Error(w, "permission denied", http.StatusForbidden)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer ts.Close()

	cl := client.New(ts.URL, "")
	wb, err := New(Options{
		Policy:              PolicyWriteBack,
		Client:              cl,
		RemoteRoot:          "/",
		WriteCacheDir:       t.TempDir(),
		WriteCacheFreeRatio: -1,
		UploadConcurrency:   1,
		LazyStaging:         true,
		Exclusive:           true,
	})
	if err != nil {
		t.Fatalf("writeback.New: %v", err)
	}
	defer func() { _ = wb.Stop(context.Background()) }()

	coreExt, err := core.New(cl, core.Options{RemoteRoot: "/", Exclusive: true})
	if err != nil {
		t.Fatalf("core.New: %v", err)
	}
	ch, err := fs.NewChain(wb, coreExt)
	if err != nil {
		t.Fatalf("fs.NewChain: %v", err)
	}
	ctx := context.Background()

	if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpUnlink, Path: "/denied.txt"}); err != nil {
		t.Fatalf("OpUnlink: %v", err)
	}
	if err := wb.Drain(ctx); err == nil {
		t.Fatalf("expected Drain to return terminal async delete error, got nil")
	}
	if reason, n := wb.DrainPending(); reason != "async_namespace_errors" || n != 1 {
		t.Fatalf("DrainPending = (%q, %d), want (async_namespace_errors, 1)", reason, n)
	}
}

func TestExclusiveCreateUnlinkCoalescingZeroHTTP(t *testing.T) {
	b := testbackend.NewBackend()
	var (
		mu   sync.Mutex
		reqs []string
	)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/status" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status":           "ok",
				"inline_threshold": 50000,
			})
			return
		}
		mu.Lock()
		reqs = append(reqs, r.Method+" "+r.URL.Path+"?"+r.URL.RawQuery)
		mu.Unlock()
		b.ServeHTTP(w, r)
	}))
	defer ts.Close()

	cl := client.New(ts.URL, "")
	coreExt, err := core.New(cl, core.Options{RemoteRoot: "/", Exclusive: true})
	if err != nil {
		t.Fatalf("core.New: %v", err)
	}
	dc := dircache.New(time.Hour)
	dc.SetCacheLockFiles(true)
	dc.MarkSessionCreatedDir("/")
	coreExt.Attach(dc)

	wb, err := New(Options{
		Policy:              PolicyWriteBack,
		Client:              cl,
		RemoteRoot:          "/",
		WriteCacheDir:       t.TempDir(),
		WriteCacheFreeRatio: -1,
		UploadConcurrency:   1,
		FlushDebounce:       500 * time.Millisecond,
		LazyStaging:         true,
		Exclusive:           true,
	})
	if err != nil {
		t.Fatalf("writeback.New: %v", err)
	}
	wb.SetNamespaceCache(dc)
	defer func() { _ = wb.Stop(context.Background()) }()

	ch, err := fs.NewChain(wb, coreExt)
	if err != nil {
		t.Fatalf("fs.NewChain: %v", err)
	}
	ctx := context.Background()

	// Create -> Write -> Flush -> Release -> Unlink before debounce/upload fires.
	res, err := ch.Dispatch(ctx, &fs.Op{
		Kind:  fs.OpCreate,
		Path:  "/index.lock",
		Flags: uint32(syscall.O_CREAT | syscall.O_EXCL | syscall.O_WRONLY),
		Mode:  0o600,
	})
	if err != nil {
		t.Fatalf("OpCreate: %v", err)
	}
	if err := res.Handle.Write(ctx, 0, []byte("lock-body")); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if err := res.Handle.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if err := res.Handle.Release(ctx); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpUnlink, Path: "/index.lock"}); err != nil {
		t.Fatalf("OpUnlink: %v", err)
	}
	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}

	mu.Lock()
	gotReqs := append([]string(nil), reqs...)
	mu.Unlock()
	if len(gotReqs) != 0 {
		t.Fatalf("expected 0 HTTP requests for coalesced create+unlink, got %v", gotReqs)
	}
	if _, exists := b.Node("/index.lock"); exists {
		t.Fatalf("/index.lock should not exist remotely")
	}
}

func TestNonExclusiveModeRemainsSynchronous(t *testing.T) {
	b := testbackend.NewBackend()
	b.Seed("/existing.txt", []byte("hi"))
	ts := httptest.NewServer(b)
	defer ts.Close()

	cl := client.New(ts.URL, "")
	coreExt, err := core.New(cl, core.Options{RemoteRoot: "/", Exclusive: false})
	if err != nil {
		t.Fatalf("core.New: %v", err)
	}
	wb, err := New(Options{
		Policy:              PolicyWriteBack,
		Client:              cl,
		RemoteRoot:          "/",
		WriteCacheDir:       t.TempDir(),
		WriteCacheFreeRatio: -1,
		UploadConcurrency:   1,
		Exclusive:           false,
	})
	if err != nil {
		t.Fatalf("writeback.New: %v", err)
	}
	defer func() { _ = wb.Stop(context.Background()) }()

	if wb.asyncNS != nil {
		t.Fatalf("non-exclusive writeback must not enable asyncNS")
	}

	ch, err := fs.NewChain(wb, coreExt)
	if err != nil {
		t.Fatalf("fs.NewChain: %v", err)
	}
	ctx := context.Background()

	if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpMkdir, Path: "/syncdir", Mode: 0o755}); err != nil {
		t.Fatalf("OpMkdir: %v", err)
	}
	if node, ok := b.Node("/syncdir"); !ok || !node.IsDir {
		t.Fatalf("non-exclusive OpMkdir must land synchronously before returning")
	}
	if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpUnlink, Path: "/existing.txt"}); err != nil {
		t.Fatalf("OpUnlink: %v", err)
	}
	if _, ok := b.Node("/existing.txt"); ok {
		t.Fatalf("non-exclusive OpUnlink must delete synchronously before returning")
	}
}

func TestWriteBackCacheRenamePendingAsOverwrite(t *testing.T) {
	cache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatalf("NewWriteBackCache: %v", err)
	}
	if err := cache.PutWithBaseRevAndMode("/a.tmp", []byte("new-bytes"), 9, staging.PendingNew, 0, 0o600, true); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if !cache.RenamePendingAsOverwrite("/a.tmp", "/target", 7, 0o640) {
		t.Fatalf("RenamePendingAsOverwrite returned false")
	}
	if cache.HasMeta("/a.tmp") {
		t.Fatalf("old path /a.tmp still present")
	}
	meta, data, state, err := cache.GetMetaAndViewState("/target")
	if err != nil || state != staging.StagedViewOK || meta == nil {
		t.Fatalf("GetMetaAndViewState(/target) = (state=%v, err=%v)", state, err)
	}
	if meta.Kind != staging.PendingOverwrite || meta.BaseRev != 7 || !meta.HasMode || meta.Mode != 0o640 || string(data) != "new-bytes" {
		t.Fatalf("unexpected rekeyed meta/data: kind=%v baseRev=%d hasMode=%v mode=%o data=%q",
			meta.Kind, meta.BaseRev, meta.HasMode, meta.Mode, string(data))
	}
}
