//go:build linux || darwin

package fuse

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/extensions/cache"
	"github.com/mem9-ai/drive9/pkg/extensions/core"
	"github.com/mem9-ai/drive9/pkg/extensions/localize"
	"github.com/mem9-ai/drive9/pkg/extensions/specials"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/mountcontrol"
)

func TestPublishedSmallBatchOpenAndRefresh(t *testing.T) {
	const (
		binding       = "/deps/go"
		bindURL       = "/v1/layer-bindings" + binding
		listURL       = "/v1/fs" + binding
		batchURL      = "/v1/fs:batch-read-small"
		tenant        = "consumer-filesystem"
		key           = "consumer-key"
		contextHeader = "X-Drive9-Read-Context"
		revision      = 5
	)
	files := []string{"a.go", "b.go", "external.go", "large.go"}
	payload := func(v int, name string) string {
		if name == "large.go" {
			return strings.Repeat(strconv.Itoa(v), 256<<10)
		}
		return fmt.Sprintf("version %d contents of %s\n", v, name)
	}
	resource := func(v int, name string) string {
		switch name {
		case "":
			return fmt.Sprintf("bound_%064x", v*10)
		default:
			return fmt.Sprintf("bound_%064x", v*10+slices.Index(files, name)+1)
		}
	}
	var version atomic.Int32
	var holdPage atomic.Bool
	version.Store(1)
	fenceHeld, releaseFence := make(chan struct{}), make(chan struct{})
	unblockFence := sync.OnceFunc(func() { close(releaseFence) })
	defer unblockFence()
	var holdBatchFence atomic.Bool
	batchHeld, releaseBatch := make(chan struct{}), make(chan struct{})
	unblockBatch := sync.OnceFunc(func() { close(releaseBatch) })
	defer unblockBatch()
	var holdOldEpoch atomic.Bool
	epochHeld, releaseEpoch := make(chan struct{}), make(chan struct{})
	unblockEpoch := sync.OnceFunc(func() { close(releaseEpoch) })
	defer unblockEpoch()
	var mu sync.Mutex
	var requests []string
	drainRequests := func() []string {
		mu.Lock()
		defer mu.Unlock()
		got := requests
		requests = nil
		return got
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+key {
			t.Errorf("%s %s used the wrong credential", r.Method, r.URL)
			http.Error(w, "wrong credential", http.StatusUnauthorized)
			return
		}
		req := r.Method + " " + r.URL.Path
		if query := r.URL.Query().Encode(); query != "" {
			req += "?" + query
		}
		if selected := r.Header.Get(contextHeader); selected != "" {
			req += " " + selected
		}
		mu.Lock()
		requests = append(requests, req)
		mu.Unlock()
		v := int(version.Load())
		writeJSON := func(body any) {
			w.Header().Set("Content-Type", "application/json")
			if err := json.NewEncoder(w).Encode(body); err != nil {
				t.Errorf("write %s: %v", r.URL, err)
			}
		}
		switch {
		case r.Method == http.MethodGet && r.URL.Path == bindURL:
			if holdBatchFence.Swap(false) {
				close(batchHeld)
				select {
				case <-releaseBatch:
				case <-r.Context().Done():
					return
				}
			}
			w.Header().Set("ETag", strconv.Quote(fmt.Sprintf("%026d", v)))
			writeJSON(client.LayerBinding{Path: binding, LayerID: fmt.Sprintf("layer_%026d", v)})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/status":
			writeJSON(map[string]string{"tenant_id": tenant})
		case r.Method == http.MethodHead && r.URL.Path == "/v1/fs/deps":
			w.Header().Set("X-Dat9-IsDir", "true")
			w.Header().Set("X-Dat9-Mode", "493")
		case r.Method == http.MethodHead && r.URL.Path == listURL:
			w.Header().Set("X-Dat9-IsDir", "true")
			w.Header().Set("X-Dat9-Mode", "365")
			w.Header().Set("X-Dat9-Resource-ID", resource(v, ""))
		case r.Method == http.MethodGet && r.URL.Path == listURL && r.URL.Query().Get("list") == "1":
			entries := make([]client.FileInfo, 0, len(files))
			for _, name := range files {
				entries = append(entries, client.FileInfo{Name: name, Size: int64(len(payload(v, name))), Mtime: 123, Revision: revision, Mode: 0o444, HasMode: true, ResourceID: resource(v, name), Nlink: 1})
			}
			switch r.URL.Query().Get("after") {
			case "":
				writeJSON(map[string]any{"entries": entries[:2], "next": "page/2"})
			case "page/2":
				if holdOldEpoch.Swap(false) {
					close(epochHeld)
					select {
					case <-releaseEpoch:
					case <-r.Context().Done():
						return
					}
				}
				if holdPage.Swap(false) {
					close(fenceHeld)
					select {
					case <-releaseFence:
					case <-r.Context().Done():
						return
					}
				}
				writeJSON(map[string]any{"entries": entries[2:]})
			default:
				t.Errorf("unexpected list cursor: %s", r.URL)
			}
		case r.Method == http.MethodPost && r.URL.Path == batchURL:
			var body struct {
				Paths []string
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Errorf("decode batch: %v", err)
				http.Error(w, "bad batch", http.StatusBadRequest)
				return
			}
			if !slices.Equal(body.Paths, []string{binding + "/a.go", binding + "/b.go"}) &&
				!slices.Equal(body.Paths, []string{binding + "/external.go"}) {
				t.Errorf("unexpected batch paths %v", body.Paths)
			}
			results := make([]client.BatchReadSmallResult, 0, len(body.Paths))
			for _, path := range body.Paths {
				name := strings.TrimPrefix(path, binding+"/")
				data := payload(v, name)
				result := client.BatchReadSmallResult{Path: path, Status: http.StatusOK, Data: []byte(data), Size: int64(len(data)), Revision: revision}
				if name == "external.go" {
					result = client.BatchReadSmallResult{Path: path, Status: http.StatusRequestEntityTooLarge, Error: "file is not available for inline read"}
				}
				results = append(results, result)
			}
			writeJSON(map[string]any{"results": results})
		case strings.HasPrefix(r.URL.Path, listURL+"/"):
			name := strings.TrimPrefix(r.URL.Path, listURL+"/")
			if !slices.Contains(files, name) || (r.Method != http.MethodHead && r.Method != http.MethodGet) {
				t.Errorf("unexpected request %s", req)
				http.NotFound(w, r)
				return
			}
			switch selected := r.Header.Get(contextHeader); selected {
			case "new":
				if got := r.Header.Get("Range"); got != "bytes=0-0" {
					t.Errorf("OPEN probe range = %q", got)
				}
			case "version-1":
				v = 1
			case "version-2":
				v = 2
			case "":
				if r.Method == http.MethodGet {
					t.Error("published GET has no read context")
				}
			default:
				t.Errorf("unexpected read context %q", selected)
			}
			id := resource(v, name)
			if strings.HasPrefix(r.Header.Get(contextHeader), "version-") && r.Header.Get("If-Match") != strconv.Quote(id) {
				t.Errorf("pinned GET %s did not preserve the file ETag", r.URL)
			}
			data := payload(v, name)
			w.Header().Set("X-Dat9-Resource-ID", id)
			w.Header().Set("X-Dat9-Mode", "292")
			w.Header().Set("X-Dat9-Revision", strconv.Itoa(revision))
			w.Header().Set("ETag", strconv.Quote(id))
			if r.Method == http.MethodGet {
				w.Header().Set(contextHeader, fmt.Sprintf("version-%d", v))
			}
			http.ServeContent(w, r, name, time.Time{}, strings.NewReader(data))
		default:
			t.Errorf("unexpected request %s", req)
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)

	cl := client.New(server.URL, key)
	bus := fs.NewEventBus()
	base, err := core.New(cl, core.Options{RemoteRoot: "/"})
	if err != nil {
		t.Fatal(err)
	}
	base.AttachEvents(bus)
	readCache, err := cache.New(cache.Options{
		Events: bus, MaxSize: 1 << 20, MaxFileSize: 50_000, PrefetchClient: cl, PrefetchTimeout: 3 * time.Second, PrefetchMaxFiles: 2, RemoteRoot: "/",
	})
	if err != nil {
		t.Fatal(err)
	}
	local, err := specials.New(specials.Options{Events: bus})
	if err != nil {
		t.Fatal(err)
	}
	const localName = "local-pipe"
	_, err = local.Do(t.Context(), &fs.Op{Kind: fs.OpMknod, Path: binding + "/" + localName, Mode: syscall.S_IFIFO | 0o600},
		func(context.Context, *fs.Op) (fs.Result, error) { return fs.Result{}, fs.ErrNotFound })
	if err != nil {
		t.Fatal(err)
	}
	localRoot := t.TempDir()
	if err := os.MkdirAll(filepath.Join(localRoot, "overlay", "deps", "go", ".venv"), 0o755); err != nil {
		t.Fatal(err)
	}
	overlay, err := localize.New(localize.Options{
		LocalRoot: localRoot, Profile: "coding-agent", ApplyBuiltinDefaults: true,
		LocalOnlyPatterns: []string{"/deps/go/.venv"},
	})
	if err != nil {
		t.Fatal(err)
	}
	f, err := New(Options{Extensions: []fs.Handler{readCache, overlay, local, base}, Events: bus})
	if err != nil {
		t.Fatal(err)
	}
	base.Attach(f.Ctx.DirCache.(core.NamespaceCache))
	f.rootTag, f.publishedReadClient = "/", cl
	f.publishedOpens = &publishedOpenCache{registered: func() bool { return true }, now: time.Now}
	f.publishedBatch = &publishedSmallBatch{root: binding, cache: readCache, overlay: true}
	callbacks := &viewRequestFS{inner: f}
	notifier := &viewCacheProbe{}
	switcher := &mountViewSwitch{baseClient: cl, remoteRoot: "/", adapter: callbacks, current: &mountRuntime{fs: f}, notifier: notifier}

	expectRequests := func(want ...string) {
		t.Helper()
		if got := drainRequests(); !slices.Equal(got, want) {
			t.Fatalf("requests = %q, want %q", got, want)
		}
	}
	header := func(ino uint64) gofuse.InHeader {
		return gofuse.InHeader{NodeId: ino, Caller: gofuse.Caller{Owner: gofuse.Owner{Uid: 1000, Gid: 1000}}}
	}
	lookup := func(parent uint64, name string) gofuse.EntryOut {
		t.Helper()
		var out gofuse.EntryOut
		h := header(parent)
		if st := callbacks.Lookup(nil, &h, name, &out); st != gofuse.OK {
			t.Fatalf("LOOKUP %q: %v", name, st)
		}
		return out
	}
	openDir := func(ino uint64) {
		t.Helper()
		h := header(ino)
		var out gofuse.OpenOut
		if st := callbacks.OpenDir(nil, &gofuse.OpenIn{InHeader: h}, &out); st != gofuse.OK || out.Fh == 0 {
			t.Fatalf("OPENDIR: handle %d, status %v", out.Fh, st)
		}
		defer callbacks.ReleaseDir(&gofuse.ReleaseIn{InHeader: h, Fh: out.Fh})
		buf := make([]byte, 4096)
		if st := callbacks.ReadDirPlus(nil, &gofuse.ReadIn{InHeader: h, Fh: out.Fh}, gofuse.NewDirEntryList(buf, 0)); st != gofuse.OK {
			t.Fatalf("READDIRPLUS: %v", st)
		}
		for _, name := range files {
			if !bytes.Contains(buf, []byte(name)) {
				t.Errorf("READDIRPLUS did not return %q", name)
			}
		}
		if !bytes.Contains(buf, []byte(localName)) {
			t.Fatal("READDIRPLUS dropped the local overlay entry")
		}
	}
	type descriptor struct {
		header gofuse.InHeader
		fh     uint64
	}
	open := func(ino uint64, name string) descriptor {
		t.Helper()
		entry := lookup(ino, name)
		h := header(entry.NodeId)
		var attr gofuse.AttrOut
		if st := callbacks.GetAttr(nil, &gofuse.GetAttrIn{InHeader: h}, &attr); st != gofuse.OK || attr.Size != entry.Size || attr.Mode&0o777 != 0o444 {
			t.Fatalf("GETATTR %q: status %v, size %d, mode %#o", name, st, attr.Size, attr.Mode)
		}
		var out gofuse.OpenOut
		if st := callbacks.Open(nil, &gofuse.OpenIn{InHeader: h}, &out); st != gofuse.OK || out.Fh == 0 {
			t.Fatalf("OPEN %q: handle %d, status %v", name, out.Fh, st)
		}
		t.Cleanup(func() { callbacks.Release(nil, &gofuse.ReleaseIn{InHeader: h, Fh: out.Fh}) })
		return descriptor{header: h, fh: out.Fh}
	}
	read := func(fd descriptor, want string) {
		t.Helper()
		buf := make([]byte, len(want))
		result, st := callbacks.Read(nil, &gofuse.ReadIn{InHeader: fd.header, Fh: fd.fh, Size: uint32(len(buf))}, buf)
		if st != gofuse.OK {
			t.Fatalf("READ: %v", st)
		}
		defer result.Done()
		got, st := result.Bytes(buf)
		if st != gofuse.OK || string(got) != want {
			t.Fatalf("READ = %q, %v, want %q", got, st, want)
		}
	}

	deps := lookup(gofuse.FUSE_ROOT_ID, "deps")
	l1 := lookup(deps.NodeId, "go")
	expectRequests("GET /v1/status", "HEAD /v1/fs/deps", "HEAD "+listURL)
	openDir(l1.NodeId)
	firstDirectoryRequests := []string{"GET " + bindURL, "GET " + listURL + "?limit=128&list=1", "GET " + listURL + "?after=page%2F2&limit=128&list=1", "GET " + bindURL}
	expectRequests(firstDirectoryRequests...)
	openDir(l1.NodeId)
	expectRequests()
	venv := lookup(l1.NodeId, ".venv")
	var localDir gofuse.OpenOut
	if st := callbacks.OpenDir(nil, &gofuse.OpenIn{InHeader: header(venv.NodeId)}, &localDir); st != gofuse.OK {
		t.Fatalf("local OPENDIR: %v", st)
	}
	callbacks.ReleaseDir(&gofuse.ReleaseIn{InHeader: header(venv.NodeId), Fh: localDir.Fh})
	expectRequests()
	old := open(l1.NodeId, "a.go")
	expectRequests("POST "+batchURL, "GET "+bindURL)
	read(open(l1.NodeId, "b.go"), payload(1, "b.go"))
	expectRequests()
	read(open(l1.NodeId, "external.go"), payload(1, "external.go"))
	expectRequests("POST "+batchURL, "GET "+bindURL, "GET "+listURL+"/external.go new", "GET "+listURL+"/external.go version-1")
	read(open(l1.NodeId, "large.go"), payload(1, "large.go")[:32])
	expectRequests("GET "+listURL+"/large.go new", "GET "+listURL+"/large.go version-1")

	// The open-but-unread descriptor must survive loss of the directory's shared bytes.
	cacheKey := f.publishedSmallCacheKey(binding+"/a.go", resource(1, "a.go"), f.viewGen.Load())
	if _, ok := readCache.ReadCached(cacheKey, revision); !ok {
		t.Fatal("old file was never added to the shared cache")
	}
	readCache.InvalidateAll()
	if _, ok := readCache.ReadCached(cacheKey, revision); ok {
		t.Fatal("old entry was not evicted")
	}
	version.Store(2)
	refresh := mountcontrol.BindingRefreshRequest{
		BindingRefreshScope: mountcontrol.BindingRefreshScope{Endpoint: mountcontrol.BindingRefreshEndpoint(server.URL), Path: binding},
		TenantID:            tenant,
	}
	if err := switcher.refreshLayerBinding(t.Context(), refresh); err != nil {
		t.Fatal(err)
	}
	expectRequests()
	l2 := lookup(lookup(gofuse.FUSE_ROOT_ID, "deps").NodeId, "go")
	expectRequests("HEAD /v1/fs/deps", "HEAD "+listURL)
	openDir(l2.NodeId)
	expectRequests(firstDirectoryRequests...)
	fresh := open(l2.NodeId, "a.go")
	if old.header.NodeId == fresh.header.NodeId {
		t.Fatal("published versions shared a file inode")
	}
	read(fresh, payload(2, "a.go"))
	read(old, payload(1, "a.go"))
	expectRequests("POST "+batchURL, "GET "+bindURL)

	// Hold a second L2 LIST page past a local refresh frontier.
	readCache.InvalidateAll()
	f.Ctx.DirCache.Invalidate(binding)
	f.viewMu.Lock()
	delete(f.publishedBatch.dirs, binding)
	f.viewMu.Unlock()
	gen := f.viewGen.Load()
	oldKey := f.publishedSmallCacheKey(binding+"/a.go", resource(2, "a.go"), gen)
	nextKey := f.publishedSmallCacheKey(binding+"/a.go", resource(2, "a.go"), gen+1)
	notifier.inode = func(uint64) gofuse.Status {
		for _, key := range []string{oldKey, nextKey} {
			if _, ok := readCache.ReadCached(key, revision); ok {
				t.Error("late directory batch was stored before kernel notification")
			}
		}
		if _, kind := f.Ctx.DirCache.(core.NamespaceCache).LookupNamespace(binding, "a.go"); kind == fs.LookupPositive {
			t.Error("late directory metadata was installed before notification")
		}
		return gofuse.OK
	}
	holdPage.Store(true)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	dirDone := make(chan gofuse.Status, 1)
	go func() {
		var out gofuse.OpenOut
		dirDone <- callbacks.OpenDir(ctx.Done(), &gofuse.OpenIn{InHeader: header(l2.NodeId)}, &out)
	}()
	select {
	case <-fenceHeld:
	case status := <-dirDone:
		t.Fatalf("OPENDIR unexpectedly finished before the second page: %v", status)
	case <-ctx.Done():
		t.Fatal("second LIST page was never requested")
	}
	version.Store(1)
	refreshDone := make(chan error, 1)
	go func() { refreshDone <- switcher.refreshLayerBinding(ctx, refresh) }()
	waitFor(t, 2*time.Second, func() bool {
		callbacks.admission.mu.Lock()
		defer callbacks.admission.mu.Unlock()
		return callbacks.admission.paused != nil
	})
	unblockFence()
	select {
	case status := <-dirDone:
		if status != gofuse.EAGAIN {
			t.Fatalf("late OPENDIR = %v, want EAGAIN", status)
		}
	case <-ctx.Done():
		t.Fatal("late OPENDIR did not return")
	}
	select {
	case err := <-refreshDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("binding refresh did not finish")
	}

	// An OPEN can be waiting for a chunk even though the full directory
	// was already delivered successfully. Its final ETag may arrive late.
	l1again := lookup(lookup(gofuse.FUSE_ROOT_ID, "deps").NodeId, "go")
	openDir(l1again.NodeId)
	file := lookup(l1again.NodeId, "a.go")
	gen = f.viewGen.Load()
	lateKey := f.publishedSmallCacheKey(binding+"/a.go", resource(1, "a.go"), gen)
	notifier.inode = func(uint64) gofuse.Status {
		if _, ok := readCache.ReadCached(lateKey, revision); ok {
			t.Error("late OPEN batch seeded the old view")
		}
		return gofuse.OK
	}
	holdBatchFence.Store(true)
	batchCtx, batchCancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer batchCancel()
	openDone := make(chan gofuse.Status, 1)
	go func() {
		var out gofuse.OpenOut
		status := callbacks.Open(batchCtx.Done(), &gofuse.OpenIn{InHeader: header(file.NodeId)}, &out)
		if out.Fh != 0 {
			t.Error("late batch OPEN handed out a handle")
		}
		openDone <- status
	}()
	select {
	case <-batchHeld:
	case status := <-openDone:
		t.Fatalf("OPEN unexpectedly finished before the final ETag: %v", status)
	case <-batchCtx.Done():
		t.Fatal("batch did not reach final ETag")
	}
	version.Store(2)
	go func() { refreshDone <- switcher.refreshLayerBinding(batchCtx, refresh) }()
	waitFor(t, 2*time.Second, func() bool {
		callbacks.admission.mu.Lock()
		defer callbacks.admission.mu.Unlock()
		return callbacks.admission.paused != nil
	})
	unblockBatch()
	select {
	case status := <-openDone:
		if status != gofuse.Status(syscall.ESTALE) {
			t.Fatalf("late batch OPEN = %v, want ESTALE", status)
		}
	case <-batchCtx.Done():
		t.Fatal("late batch OPEN did not return")
	}
	select {
	case err := <-refreshDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-batchCtx.Done():
		t.Fatal("second binding refresh did not finish")
	}

	// The mount generation and server ETag stay unchanged here. A later
	// OPENDIR must not join a LIST started before the local path epoch moved.
	current := lookup(lookup(gofuse.FUSE_ROOT_ID, "deps").NodeId, "go")
	holdOldEpoch.Store(true)
	epochCtx, epochCancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer epochCancel()
	type dirResult struct {
		status gofuse.Status
		fh     uint64
	}
	openCurrent := func(ch chan<- dirResult) {
		var out gofuse.OpenOut
		status := callbacks.OpenDir(epochCtx.Done(), &gofuse.OpenIn{InHeader: header(current.NodeId)}, &out)
		ch <- dirResult{status, out.Fh}
	}
	oldDir, newDir := make(chan dirResult, 1), make(chan dirResult, 1)
	go openCurrent(oldDir)
	select {
	case <-epochHeld:
	case <-epochCtx.Done():
		t.Fatal("old epoch LIST did not reach page two")
	}
	sameView := f.viewGen.Load()
	f.viewMu.Lock()
	f.epoch.NextEpoch(binding)
	f.viewMu.Unlock()
	go openCurrent(newDir)
	select {
	case opened := <-newDir:
		if opened.status != gofuse.OK || opened.fh == 0 {
			t.Fatalf("new epoch OPENDIR: %+v", opened)
		}
		callbacks.ReleaseDir(&gofuse.ReleaseIn{InHeader: header(current.NodeId), Fh: opened.fh})
	case <-epochCtx.Done():
		t.Fatal("new epoch OPENDIR waited for the older LIST")
	}
	unblockEpoch()
	select {
	case opened := <-oldDir:
		if opened.status != gofuse.EAGAIN || opened.fh != 0 {
			t.Fatalf("old epoch OPENDIR: %+v, want EAGAIN without a handle", opened)
		}
	case <-epochCtx.Done():
		t.Fatal("old epoch OPENDIR did not finish")
	}
	if f.viewGen.Load() != sameView {
		t.Fatal("the epoch regression must exercise a single mount generation")
	}
}
