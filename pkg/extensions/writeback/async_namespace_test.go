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

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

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
		BatchWindow:         500 * time.Millisecond,
		BatchMaxFiles:       32,
		BatchMaxBytes:       1 << 20,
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

	if wb.exclusiveAsyncNS() {
		t.Fatalf("non-exclusive writeback must not enable exclusive asyncNS")
	}
	if wb.asyncNS != nil {
		wb.asyncNS.mu.Lock()
		started := wb.asyncNS.workersStarted
		wb.asyncNS.mu.Unlock()
		if started {
			t.Fatalf("non-exclusive writeback must not start asyncNS workers before an async chmod is enqueued")
		}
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

func TestUploaderBeforeUploadRunsInsidePathGateDuringUnlinkRecreate(t *testing.T) {
	b := testbackend.NewBackend()
	var (
		mu       sync.Mutex
		timeline []string
		putSeq   atomic.Int32
	)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := strings.TrimPrefix(r.URL.Path, "/v1/fs")
		if r.URL.Path == "/v1/status" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok", "inline_threshold": 50000})
			return
		}
		if p == "/churn.txt" && r.Method == http.MethodPut {
			n := putSeq.Add(1)
			mu.Lock()
			timeline = append(timeline, fmt.Sprintf("PUT-%d", n))
			mu.Unlock()
		}
		if p == "/churn.txt" && r.Method == http.MethodDelete {
			mu.Lock()
			timeline = append(timeline, "DELETE")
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
	dc.MarkSessionCreatedDir("/")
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

	// Intercept BeforeUpload on the first call to verify the worker already
	// holds the per-path upload gate while paused in BeforeUpload.
	firstEntered := make(chan struct{})
	releaseFirst := make(chan struct{})
	var firstOnce sync.Once
	var gateHeldDuringHook atomic.Bool
	origBefore := wb.uploader.BeforeUpload
	wb.uploader.BeforeUpload = func(ctx context.Context, localPath string) error {
		if localPath == "/churn.txt" {
			firstOnce.Do(func() {
				if rel, got := wb.uploader.TryAcquirePath(localPath); got {
					rel()
					gateHeldDuringHook.Store(false)
				} else {
					gateHeldDuringHook.Store(true)
				}
				close(firstEntered)
				<-releaseFirst
			})
		}
		return origBefore(ctx, localPath)
	}

	ch, err := fs.NewChain(wb, coreExt)
	if err != nil {
		t.Fatalf("fs.NewChain: %v", err)
	}
	ctx := context.Background()

	// Create and close v1 so the background uploader pops /churn.txt.
	res1, err := ch.Dispatch(ctx, &fs.Op{
		Kind:  fs.OpCreate,
		Path:  "/churn.txt",
		Flags: uint32(syscall.O_CREAT | syscall.O_EXCL | syscall.O_WRONLY),
		Mode:  0o644,
	})
	if err != nil {
		t.Fatalf("create v1: %v", err)
	}
	if err := res1.Handle.Write(ctx, 0, []byte("v1")); err != nil {
		t.Fatalf("write v1: %v", err)
	}
	if err := res1.Handle.Flush(ctx); err != nil {
		t.Fatalf("flush v1: %v", err)
	}
	if err := res1.Handle.Release(ctx); err != nil {
		t.Fatalf("release v1: %v", err)
	}

	select {
	case <-firstEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for uploader to enter BeforeUpload")
	}
	if !gateHeldDuringHook.Load() {
		close(releaseFirst)
		t.Fatal("uploader entered BeforeUpload without holding per-path gate")
	}

	// Unlink concurrently while the worker is paused inside BeforeUpload:
	// because the worker holds the path gate, Unlink must wait for v1's upload
	// to finish before enqueuing DELETE rather than racing ahead.
	unlinkDone := make(chan error, 1)
	go func() {
		_, uerr := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpUnlink, Path: "/churn.txt"})
		unlinkDone <- uerr
	}()

	select {
	case uerr := <-unlinkDone:
		close(releaseFirst)
		t.Fatalf("Unlink returned early (%v) while worker held path gate in BeforeUpload", uerr)
	case <-time.After(40 * time.Millisecond):
	}

	close(releaseFirst)
	select {
	case uerr := <-unlinkDone:
		if uerr != nil {
			t.Fatalf("Unlink: %v", uerr)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for Unlink after releasing BeforeUpload")
	}

	// Recreate v2 immediately after Unlink; its PUT must strictly follow DELETE.
	res2, err := ch.Dispatch(ctx, &fs.Op{
		Kind:  fs.OpCreate,
		Path:  "/churn.txt",
		Flags: uint32(syscall.O_CREAT | syscall.O_EXCL | syscall.O_WRONLY),
		Mode:  0o644,
	})
	if err != nil {
		t.Fatalf("create v2: %v", err)
	}
	if err := res2.Handle.Write(ctx, 0, []byte("v2-recreated")); err != nil {
		t.Fatalf("write v2: %v", err)
	}
	if err := res2.Handle.Flush(ctx); err != nil {
		t.Fatalf("flush v2: %v", err)
	}
	if err := res2.Handle.Release(ctx); err != nil {
		t.Fatalf("release v2: %v", err)
	}
	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}

	mu.Lock()
	gotTimeline := append([]string(nil), timeline...)
	mu.Unlock()
	if strings.Join(gotTimeline, ",") != "PUT-1,DELETE,PUT-2" {
		t.Fatalf("causal timeline = %v, want [PUT-1 DELETE PUT-2]", gotTimeline)
	}
	if node, ok := b.Node("/churn.txt"); !ok || string(node.Data) != "v2-recreated" {
		t.Fatalf("remote /churn.txt = (%v, %q), want v2-recreated", ok, string(node.Data))
	}
}

func TestTryUploadBatchBeforeUploadErrorDoesNotDropSiblingPaths(t *testing.T) {
	b := testbackend.NewBackend()
	var batchCalls atomic.Int32
	var bwMu sync.Mutex
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/v1/status":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status":           "ok",
				"inline_threshold": 50000,
				"storage_capabilities": map[string]any{
					"batch_write_mode_v1": true,
				},
			})
			return
		case r.URL.Path == "/v1/fs:batch-write" && r.Method == http.MethodPost:
			batchCalls.Add(1)
			var req struct {
				Items []struct {
					Path string `json:"path"`
					Data []byte `json:"data"`
				} `json:"items"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			type itemRes struct {
				Path     string `json:"path"`
				Status   int    `json:"status"`
				Revision int64  `json:"revision"`
			}
			bwMu.Lock()
			res := make([]itemRes, 0, len(req.Items))
			for _, it := range req.Items {
				b.Seed(it.Path, it.Data)
				node, _ := b.Node(it.Path)
				res = append(res, itemRes{Path: it.Path, Status: http.StatusOK, Revision: node.Rev})
			}
			bwMu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"results": res})
			return
		}
		b.ServeHTTP(w, r)
	}))
	defer ts.Close()

	cl := client.New(ts.URL, "")
	cache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatalf("NewWriteBackCache: %v", err)
	}
	for _, p := range []string{"/b1.txt", "/b2.txt", "/b3.txt"} {
		if err := cache.PutWithBaseRev(p, []byte("body-"+p), 0, staging.PendingNew, 0); err != nil {
			t.Fatalf("Put(%s): %v", p, err)
		}
	}

	up := NewWriteBackUploader(cl, cache, 1, "/")
	up.ConfigureBatchWrite(80*time.Millisecond, 16, 1<<20)
	up.BeforeUpload = func(_ context.Context, localPath string) error {
		if localPath == "/b1.txt" {
			return fmt.Errorf("simulated barrier error for %s", localPath)
		}
		return nil
	}
	defer up.DrainAll()

	up.Submit("/b1.txt")
	up.Submit("/b2.txt")
	up.Submit("/b3.txt")

	deadline := time.Now().Add(5 * time.Second)
	for {
		n2, ok2 := b.Node("/b2.txt")
		n3, ok3 := b.Node("/b3.txt")
		if ok2 && ok3 && string(n2.Data) == "body-/b2.txt" && string(n3.Data) == "body-/b3.txt" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("sibling batch paths were dropped after /b1.txt BeforeUpload error (ok2=%v ok3=%v)", ok2, ok3)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, ok1 := b.Node("/b1.txt"); ok1 {
		t.Fatal("/b1.txt should not have uploaded after BeforeUpload returned error")
	}
	if batchCalls.Load() == 0 {
		t.Fatalf("expected /b2.txt and /b3.txt to land via batch-write")
	}
}

func TestOpListPendingDirIncludesAlreadyLandedChildren(t *testing.T) {
	b := testbackend.NewBackend()
	mkdirStarted := make(chan struct{})
	releaseMkdir := make(chan struct{})
	var mkdirOnce sync.Once
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := strings.TrimPrefix(r.URL.Path, "/v1/fs")
		if r.URL.Path == "/v1/status" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok", "inline_threshold": 50000})
			return
		}
		if p == "/pdir" && r.Method == http.MethodPost && r.URL.Query().Has("mkdir") {
			mkdirOnce.Do(func() { close(mkdirStarted) })
			<-releaseMkdir
		}
		b.ServeHTTP(w, r)
	}))
	defer ts.Close()
	defer func() {
		select {
		case <-releaseMkdir:
		default:
			close(releaseMkdir)
		}
	}()

	cl := client.New(ts.URL, "")
	coreExt, err := core.New(cl, core.Options{RemoteRoot: "/", Exclusive: true})
	if err != nil {
		t.Fatalf("core.New: %v", err)
	}
	dc := dircache.New(time.Hour)
	dc.MarkSessionCreatedDir("/")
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

	// Async Mkdir("/pdir") stays in pendingDirs while POST ?mkdir is blocked.
	if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpMkdir, Path: "/pdir", Mode: 0o755}); err != nil {
		t.Fatalf("OpMkdir(/pdir): %v", err)
	}
	select {
	case <-mkdirStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for async mkdir /pdir to start")
	}

	// Create and close /pdir/child.txt; its upload lands past the pending ancestor mkdir.
	res, err := ch.Dispatch(ctx, &fs.Op{
		Kind:  fs.OpCreate,
		Path:  "/pdir/child.txt",
		Flags: uint32(syscall.O_CREAT | syscall.O_EXCL | syscall.O_WRONLY),
		Mode:  0o644,
	})
	if err != nil {
		t.Fatalf("OpCreate(/pdir/child.txt): %v", err)
	}
	if err := res.Handle.Write(ctx, 0, []byte("landed-bytes")); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if err := res.Handle.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if err := res.Handle.Release(ctx); err != nil {
		t.Fatalf("Release: %v", err)
	}

	// Wait until /pdir/child.txt lands remotely and its staged wbCache entry is removed,
	// while /pdir is still pending.
	deadline := time.Now().Add(5 * time.Second)
	for {
		_, remoteOK := b.Node("/pdir/child.txt")
		stillCached := wb.wbCache.HasMeta("/pdir/child.txt")
		if remoteOK && !stillCached {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for child upload to land (remoteOK=%v stillCached=%v)", remoteOK, stillCached)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, pending := wb.asyncNS.IsPendingDir("/pdir"); !pending {
		t.Fatal("expected /pdir to still be pending while mkdir is blocked")
	}

	// OpList("/pdir") must include already-landed child.txt despite /pdir being pending.
	listRes, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpList, Path: "/pdir"})
	if err != nil {
		t.Fatalf("OpList(/pdir): %v", err)
	}
	foundChild := false
	for _, e := range listRes.Entries {
		if e.Name == "child.txt" && e.Attr.Size == int64(len("landed-bytes")) {
			foundChild = true
			break
		}
	}
	if !foundChild {
		t.Fatalf("OpList(/pdir) omitted already-landed child.txt: entries=%+v", listRes.Entries)
	}

	close(releaseMkdir)
	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
}

func TestAsyncNamespaceNewerSuccessRetiresOlderInFlightFailure(t *testing.T) {
	deleteStarted := make(chan struct{})
	releaseDelete := make(chan struct{})
	var delOnce sync.Once
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := strings.TrimPrefix(r.URL.Path, "/v1/fs")
		if p == "/flaky" && r.Method == http.MethodDelete {
			delOnce.Do(func() { close(deleteStarted) })
			<-releaseDelete
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer ts.Close()

	cl := client.New(ts.URL, "")
	q := newAsyncNamespaceQueue(cl, "/", 2, nil)
	defer q.Stop()

	// Op 1: Rmdir("/flaky") starts and blocks in flight.
	if err := q.EnqueueRmdir("/flaky"); err != nil {
		t.Fatalf("EnqueueRmdir: %v", err)
	}
	select {
	case <-deleteStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for Rmdir to start")
	}

	// Op 2: while Op 1 is in flight, enqueue Mkdir("/flaky") which will run after Op 1 fails.
	if err := q.EnqueueMkdir("/flaky", 0o755); err != nil {
		t.Fatalf("EnqueueMkdir: %v", err)
	}

	// Release Op 1 to fail permanently; Op 2 then runs and succeeds.
	close(releaseDelete)
	if err := q.WaitIdle(context.Background()); err != nil {
		t.Fatalf("WaitIdle returned obsolete error after newer op succeeded: %v", err)
	}
	if err := q.WaitPath(context.Background(), "/flaky"); err != nil {
		t.Fatalf("WaitPath(/flaky) = %v, want nil", err)
	}
	if n := q.FailedCount(); n != 0 {
		t.Fatalf("FailedCount = %d, want 0", n)
	}
	if err := q.TerminalError(); err != nil {
		t.Fatalf("TerminalError = %v, want nil", err)
	}
}

func TestExclusiveAsyncRmdirRejectsPendingDirWithRemoteLandedChildWhenDirCacheCold(t *testing.T) {
	b := testbackend.NewBackend()
	mkdirStarted := make(chan struct{})
	releaseMkdir := make(chan struct{})
	var mkdirOnce sync.Once
	var syncDeleteDirCalls atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := strings.TrimPrefix(r.URL.Path, "/v1/fs")
		if r.Method == http.MethodPost && r.URL.Query().Has("mkdir") && (p == "/pdir" || p == "/pdir/") {
			mkdirOnce.Do(func() { close(mkdirStarted) })
			<-releaseMkdir
		}
		if r.Method == http.MethodDelete && (p == "/pdir" || p == "/pdir/") {
			if _, hasChild := b.Node("/pdir/child.txt"); hasChild {
				syncDeleteDirCalls.Add(1)
				http.Error(w, `{"error":"directory not empty"}`, http.StatusConflict)
				return
			}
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
	dc.MarkSessionCreatedDir("/")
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

	// 1. Enqueue async Mkdir("/pdir") and wait until it is blocked in flight.
	if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpMkdir, Path: "/pdir", Mode: 0o755}); err != nil {
		t.Fatalf("OpMkdir(/pdir): %v", err)
	}
	select {
	case <-mkdirStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for Mkdir(/pdir) to start")
	}

	// 2. Create and land /pdir/child.txt remotely while /pdir is still pending.
	res, err := ch.Dispatch(ctx, &fs.Op{
		Kind:  fs.OpCreate,
		Path:  "/pdir/child.txt",
		Flags: uint32(syscall.O_CREAT | syscall.O_EXCL | syscall.O_WRONLY),
		Mode:  0o644,
	})
	if err != nil {
		t.Fatalf("OpCreate(/pdir/child.txt): %v", err)
	}
	if err := res.Handle.Write(ctx, 0, []byte("keep-me")); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if err := res.Handle.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if err := res.Handle.Release(ctx); err != nil {
		t.Fatalf("Release: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		_, remoteOK := b.Node("/pdir/child.txt")
		stillCached := wb.wbCache.HasMeta("/pdir/child.txt")
		if remoteOK && !stillCached {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for child upload to land (remoteOK=%v stillCached=%v)", remoteOK, stillCached)
		}
		time.Sleep(10 * time.Millisecond)
	}
	_, remoteMayExist, pending := wb.asyncNS.PendingDirState("/pdir")
	if !pending || !remoteMayExist {
		t.Fatalf("PendingDirState(/pdir) = (remoteMayExist=%v pending=%v), want (true, true)", remoteMayExist, pending)
	}

	// 3. Drop /pdir from DirCache so DirCache is cold (!CanAnswerMisses).
	dc.Invalidate("/pdir")
	if dc.CanAnswerMisses("/pdir") {
		t.Fatal("expected cold DirCache for /pdir after Invalidate")
	}

	// 4. Rmdir("/pdir") must NOT assume a pending dir with remoteMayExist==true is
	// empty: it must wait for the in-flight Mkdir, fall back synchronously, and
	// return ENOTEMPTY without tombstoning /pdir.
	go func() {
		time.Sleep(30 * time.Millisecond)
		close(releaseMkdir)
	}()
	_, err = ch.Dispatch(ctx, &fs.Op{Kind: fs.OpRmdir, Path: "/pdir"})
	if fs.StatusOf(err) != gofuse.Status(syscall.ENOTEMPTY) {
		t.Fatalf("OpRmdir(/pdir) with landed child and cold DirCache = %v (status=%v), want ENOTEMPTY", err, fs.StatusOf(err))
	}
	if syncDeleteDirCalls.Load() == 0 {
		t.Fatal("expected OpRmdir(/pdir) to fall back to synchronous remote DELETE")
	}
	if wb.asyncNS.IsTombstoned("/pdir") {
		t.Fatal("/pdir was falsely tombstoned after ENOTEMPTY")
	}
	if n, ok := b.Node("/pdir/child.txt"); !ok || string(n.Data) != "keep-me" {
		t.Fatalf("/pdir/child.txt missing or corrupted: ok=%v data=%q", ok, string(n.Data))
	}
}

func TestExclusiveRenameTargetAbsentRespectsRemoteMayExistAndDirCachePositive(t *testing.T) {
	t.Run("existing-remote-file-under-pending-dir", func(t *testing.T) {
		b := testbackend.NewBackend()
		mkdirStarted := make(chan struct{})
		releaseMkdir := make(chan struct{})
		var mkdirOnce sync.Once
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			p := strings.TrimPrefix(r.URL.Path, "/v1/fs")
			if r.Method == http.MethodPost && r.URL.Query().Has("mkdir") && (p == "/pdir" || p == "/pdir/") {
				mkdirOnce.Do(func() { close(mkdirStarted) })
				<-releaseMkdir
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
		dc.MarkSessionCreatedDir("/")
		coreExt.Attach(dc)

		wb, err := New(Options{
			Policy:              PolicyWriteBack,
			Client:              cl,
			RemoteRoot:          "/",
			WriteCacheDir:       t.TempDir(),
			WriteCacheFreeRatio: -1,
			UploadConcurrency:   1,
			BatchWindow:         500 * time.Millisecond,
			BatchMaxFiles:       32,
			BatchMaxBytes:       1 << 20,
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

		if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpMkdir, Path: "/pdir", Mode: 0o755}); err != nil {
			t.Fatalf("OpMkdir(/pdir): %v", err)
		}
		select {
		case <-mkdirStarted:
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for Mkdir(/pdir) to start")
		}

		// Simulate a child already landed remotely under pending /pdir, then
		// forgotten from w.landed (e.g. via rename/invalidation) while positive
		// in DirCache.
		b.Seed("/pdir/b", []byte("old-target"))
		wb.asyncNS.MarkAncestorsRemoteMayExist("/pdir/b")
		dc.Upsert("/pdir", fs.DirEntryInfo{Name: "b", Size: 10, Rev: 1, Mode: 0o644, HasMode: true})
		wb.forgetLanded("/pdir/b")

		if wb.isExclusiveRenameTargetAbsent("/pdir/b") {
			t.Fatal("isExclusiveRenameTargetAbsent(/pdir/b) = true for positive DirCache row under remoteMayExist pending dir")
		}
		// Even if DirCache is cold, remoteMayExist==true must also return false.
		dc.Invalidate("/pdir")
		if wb.isExclusiveRenameTargetAbsent("/pdir/b") {
			t.Fatal("isExclusiveRenameTargetAbsent(/pdir/b) = true for cold DirCache under remoteMayExist pending dir")
		}

		// Create closed unlanded PendingNew /pdir/tmp and rename onto /pdir/b.
		res, err := ch.Dispatch(ctx, &fs.Op{
			Kind:  fs.OpCreate,
			Path:  "/pdir/tmp",
			Flags: uint32(syscall.O_CREAT | syscall.O_EXCL | syscall.O_WRONLY),
			Mode:  0o644,
		})
		if err != nil {
			t.Fatalf("OpCreate(/pdir/tmp): %v", err)
		}
		if err := res.Handle.Write(ctx, 0, []byte("new-target")); err != nil {
			t.Fatalf("Write: %v", err)
		}
		if err := res.Handle.Flush(ctx); err != nil {
			t.Fatalf("Flush: %v", err)
		}
		if err := res.Handle.Release(ctx); err != nil {
			t.Fatalf("Release: %v", err)
		}

		go func() {
			time.Sleep(30 * time.Millisecond)
			close(releaseMkdir)
		}()
		if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: "/pdir/tmp", Path2: "/pdir/b"}); err != nil {
			t.Fatalf("OpRename(/pdir/tmp -> /pdir/b): %v", err)
		}
		if err := wb.Drain(ctx); err != nil {
			t.Fatalf("Drain: %v", err)
		}
		if n, ok := b.Node("/pdir/b"); !ok || string(n.Data) != "new-target" {
			t.Fatalf("remote /pdir/b = (ok=%v data=%q), want (true, new-target)", ok, string(n.Data))
		}
		if wb.wbCache.HasMeta("/pdir/b") {
			t.Fatal("/pdir/b remained stranded in wbCache after rename")
		}
	})

	t.Run("remote-dir-target-under-pending-dir-falls-back-sync", func(t *testing.T) {
		b := testbackend.NewBackend()
		mkdirStarted := make(chan struct{})
		releaseMkdir := make(chan struct{})
		var mkdirOnce sync.Once
		var syncRenameCalls atomic.Int32
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			p := strings.TrimPrefix(r.URL.Path, "/v1/fs")
			if r.Method == http.MethodPost && r.URL.Query().Has("mkdir") && (p == "/pdir" || p == "/pdir/") {
				mkdirOnce.Do(func() { close(mkdirStarted) })
				<-releaseMkdir
			}
			if r.Method == http.MethodPost && r.URL.Query().Has("rename") && (p == "/pdir/sub" || p == "/pdir/sub/") {
				if dst, ok := b.Node("/pdir/sub"); ok && dst.IsDir {
					syncRenameCalls.Add(1)
					http.Error(w, `{"error":"cannot overwrite directory with file"}`, http.StatusConflict)
					return
				}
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
		dc.MarkSessionCreatedDir("/")
		coreExt.Attach(dc)

		wb, err := New(Options{
			Policy:              PolicyWriteBack,
			Client:              cl,
			RemoteRoot:          "/",
			WriteCacheDir:       t.TempDir(),
			WriteCacheFreeRatio: -1,
			UploadConcurrency:   1,
			BatchWindow:         500 * time.Millisecond,
			BatchMaxFiles:       32,
			BatchMaxBytes:       1 << 20,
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

		if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpMkdir, Path: "/pdir", Mode: 0o755}); err != nil {
			t.Fatalf("OpMkdir(/pdir): %v", err)
		}
		select {
		case <-mkdirStarted:
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for Mkdir(/pdir) to start")
		}

		// Remote directory /pdir/sub exists under pending /pdir (remoteMayExist=true).
		b.SeedDir("/pdir/sub", 0o755)
		wb.asyncNS.MarkAncestorsRemoteMayExist("/pdir/sub")
		dc.Invalidate("/pdir")

		if wb.isExclusiveRenameTargetAbsent("/pdir/sub") {
			t.Fatal("isExclusiveRenameTargetAbsent(/pdir/sub) = true under remoteMayExist pending dir")
		}

		res, err := ch.Dispatch(ctx, &fs.Op{
			Kind:  fs.OpCreate,
			Path:  "/pdir/tmp",
			Flags: uint32(syscall.O_CREAT | syscall.O_EXCL | syscall.O_WRONLY),
			Mode:  0o644,
		})
		if err != nil {
			t.Fatalf("OpCreate(/pdir/tmp): %v", err)
		}
		if err := res.Handle.Write(ctx, 0, []byte("file-body")); err != nil {
			t.Fatalf("Write: %v", err)
		}
		if err := res.Handle.Flush(ctx); err != nil {
			t.Fatalf("Flush: %v", err)
		}
		if err := res.Handle.Release(ctx); err != nil {
			t.Fatalf("Release: %v", err)
		}

		go func() {
			time.Sleep(30 * time.Millisecond)
			close(releaseMkdir)
		}()
		_, err = ch.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: "/pdir/tmp", Path2: "/pdir/sub"})
		if err == nil {
			t.Fatal("OpRename(file -> existing remote dir under pending dir) = nil, want conflict error")
		}
		if syncRenameCalls.Load() == 0 {
			t.Fatal("expected OpRename onto remote dir under pending dir to fall back synchronously")
		}
		if dst, ok := b.Node("/pdir/sub"); !ok || !dst.IsDir {
			t.Fatalf("/pdir/sub should remain a remote directory: ok=%v isDir=%v", ok, dst.IsDir)
		}
		if err := wb.Drain(ctx); err != nil {
			t.Fatalf("Drain: %v", err)
		}
	})
}

func TestDeferredMainUnlinkDoesNotClearNewerChmodFailure(t *testing.T) {
	const path = "/file"
	ch, wb := newStack(t, PolicyWriteBack, testbackend.NewBackend())
	t.Cleanup(func() { _ = ch.Stop(context.Background()) })
	q := wb.asyncNS
	id := "original"
	q.failedByPath[path] = asyncNSFailure{seq: 1, kind: nsOpChmod, err: syscall.EACCES}
	_, err := wb.Do(t.Context(), &fs.Op{Kind: fs.OpUnlink, Path: path, DeferredUnlinkID: &id}, func(context.Context, *fs.Op) (fs.Result, error) {
		q.mu.Lock()
		q.failedByPath[path] = asyncNSFailure{seq: 2, kind: nsOpChmod, err: syscall.ENOSPC}
		q.mu.Unlock()
		return fs.Result{}, client.ErrResourceMismatch
	})
	if err != client.ErrResourceMismatch {
		t.Fatalf("unlink error = %v", err)
	}
	if err := q.WaitPath(t.Context(), path); err != syscall.ENOSPC {
		t.Fatalf("newer chmod failure = %v, want ENOSPC", err)
	}
}
