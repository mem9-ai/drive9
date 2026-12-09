//go:build linux || darwin

package fuse

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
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
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/mountcontrol"
)

func TestPublishedNegativeCacheTransitions(t *testing.T) {
	const (
		binding = "/go"
		name    = "tool"
		target  = binding + "/" + name
		tenant  = "consumer-C"
		layer1  = "layer_01arz3ndektsv4rrffq69g5fav"
		layer2  = "layer_01arz3ndektsv4rrffq69g5faw"
	)
	const (
		firstL1 int32 = iota
		secondL2
		reboundL1
		unbound
	)
	var phase, heads, lists atomic.Int32
	var temporary, ownsLocal, holdLookup atomic.Bool
	lookupHeld, lookupReleased := make(chan struct{}), make(chan struct{})
	releaseLookup := sync.OnceFunc(func() { close(lookupReleased) })
	defer releaseLookup()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := phase.Load()
		var response any
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/status":
			response = map[string]string{"tenant_id": tenant}
		case r.Method == http.MethodGet && r.URL.Path == "/v1/layer-bindings"+binding:
			if p == unbound {
				http.NotFound(w, r)
				return
			}
			layer := layer1
			if p == secondL2 {
				layer = layer2
			}
			w.Header().Set("ETag", strconv.Quote(strconv.Itoa(int(p))))
			response = client.LayerBinding{Path: binding, LayerID: layer}
		case r.Method == http.MethodGet && r.URL.Path == "/v1/fs"+binding && r.URL.Query().Get("list") == "1":
			lists.Add(1)
			if p != firstL1 && p != reboundL1 {
				t.Errorf("unexpected LIST in binding phase %d", p)
			}
			response = map[string]any{"entries": []client.FileInfo{}}
		case r.Method == http.MethodHead && r.URL.Path == "/v1/fs"+binding:
			w.Header().Set("X-Dat9-IsDir", "true")
			w.Header().Set("X-Dat9-Mode", "365") // 0555
			if p != unbound {
				w.Header().Set("X-Dat9-Resource-ID", "bound_dir_"+strconv.Itoa(int(p)))
			}
			return
		case r.Method == http.MethodHead && r.URL.Path == "/v1/fs"+target:
			heads.Add(1)
			switch p {
			case secondL2:
				w.Header().Set("X-Dat9-Resource-ID", "bound_tool_l2")
				w.Header().Set("X-Dat9-Mode", "292") // 0444
				http.ServeContent(w, r, name, time.Time{}, strings.NewReader("L2"))
			case unbound:
				http.ServeContent(w, r, name, time.Time{}, strings.NewReader("workspace"))
			default:
				if temporary.Load() {
					w.WriteHeader(http.StatusServiceUnavailable)
				} else {
					w.WriteHeader(http.StatusNotFound)
				}
			}
			return
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(response); err != nil {
			t.Errorf("encode %s: %v", r.URL, err)
		}
	}))
	t.Cleanup(srv.Close)

	cl := client.New(srv.URL, "test-key")
	bus := fs.NewEventBus()
	base, err := core.New(cl, core.Options{RemoteRoot: "/"})
	if err != nil {
		t.Fatal(err)
	}
	base.AttachEvents(bus)
	localRoot := t.TempDir()
	local, err := localize.New(localize.Options{
		LocalRoot: localRoot, Profile: "coding-agent", ApplyBuiltinDefaults: true,
		DeclarativeLocal: func(ctx context.Context, path string) bool {
			if path != target {
				return false
			}
			if holdLookup.Swap(false) {
				close(lookupHeld)
				select {
				case <-lookupReleased:
				case <-ctx.Done():
				}
			}
			return ownsLocal.Load()
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	readCache, err := cache.New(cache.Options{Events: bus, MaxSize: 1 << 20, PrefetchClient: cl, RemoteRoot: "/"})
	if err != nil {
		t.Fatal(err)
	}
	owner := gofuse.Owner{Uid: uint32(os.Getuid()), Gid: uint32(os.Getgid())}
	f, err := New(Options{Extensions: []fs.Handler{readCache, local, base}, Events: bus, OwnerSet: true, Uid: owner.Uid, Gid: owner.Gid})
	if err != nil {
		t.Fatal(err)
	}
	base.Attach(f.Ctx.DirCache.(core.NamespaceCache))
	f.rootTag, f.publishedReadClient = "/", cl
	f.publishedOpens = &publishedOpenCache{registered: func() bool { return true }, now: time.Now}
	f.publishedBatch = &publishedSmallBatch{root: binding, cache: readCache, overlay: true}
	f.viewLocalState = true
	cb := &batchScopeFixture{t: t, fs: f, owner: owner, callbacks: &viewRequestFS{inner: f}}

	switcher := &mountViewSwitch{baseClient: cl, remoteRoot: "/", adapter: cb.callbacks, current: &mountRuntime{fs: f}, notifier: &viewCacheProbe{}}
	refresh := func(p int32) {
		t.Helper()
		phase.Store(p)
		req := mountcontrol.BindingRefreshRequest{
			BindingRefreshScope: mountcontrol.BindingRefreshScope{Endpoint: mountcontrol.BindingRefreshEndpoint(srv.URL), Path: binding},
			TenantID:            tenant,
		}
		if err := switcher.refreshLayerBinding(t.Context(), req); err != nil {
			t.Fatalf("refresh binding in phase %d: %v", p, err)
		}
		cb.goDir = cb.lookup(gofuse.FUSE_ROOT_ID, "go", gofuse.OK).NodeId
	}
	expectRequests := func(wantHeads, wantLists int32) {
		t.Helper()
		if h, l := heads.Load(), lists.Load(); h != wantHeads || l != wantLists {
			t.Fatalf("phase %d: got %d target HEAD, %d LIST, want %d HEAD, %d LIST", phase.Load(), h, l, wantHeads, wantLists)
		}
	}
	lookupProvenMiss := func() {
		t.Helper()
		entry := cb.lookup(cb.goDir, name, gofuse.ENOENT)
		if entry.EntryTimeout() != 0 {
			t.Fatalf("overlay-routed negative dentry TTL = %s, want 0", entry.EntryTimeout())
		}
	}

	cb.goDir = cb.lookup(gofuse.FUSE_ROOT_ID, "go", gofuse.OK).NodeId
	for _, tc := range []struct {
		temporary bool
		status    gofuse.Status
	}{{false, gofuse.ENOENT}, {true, gofuse.EAGAIN}} {
		temporary.Store(tc.temporary)
		for range 2 {
			f.Ctx.DirCache.Invalidate(binding) // Remove only the short-lived namespace cache.
			cb.lookup(cb.goDir, name, tc.status)
		}
	}
	expectRequests(4, 0)
	temporary.Store(false)

	cb.openDirectory()
	f.Ctx.DirCache.Invalidate(binding)
	lookupProvenMiss()
	lookupProvenMiss()
	expectRequests(4, 1)

	ownsLocal.Store(true)
	lookupProvenMiss()
	file, err := localize.NewOverlay(localRoot).OpenFile(target, syscall.O_WRONLY|syscall.O_CREAT|syscall.O_EXCL, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	_, writeErr := io.WriteString(file, "local")
	if closeErr := file.Close(); writeErr != nil || closeErr != nil {
		t.Fatalf("prepare overlay: write %v, close %v", writeErr, closeErr)
	}
	cb.expectOpenBytes(cb.lookup(cb.goDir, name, gofuse.OK).NodeId, "local")
	expectRequests(4, 1)
	ownsLocal.Store(false)

	// The path and binding generation stay the same while the parent directory
	// proof is invalidated between hint lookup and terminal dispatch.
	holdLookup.Store(true)
	lookupResult := make(chan gofuse.Status, 1)
	go func() {
		header := cb.header(cb.goDir)
		lookupResult <- cb.callbacks.Lookup(nil, &header, name, &gofuse.EntryOut{})
	}()
	select {
	case <-lookupHeld:
	case <-time.After(3 * time.Second):
		t.Fatal("LOOKUP did not reach local route selection")
	}
	f.epoch.NextEpoch(binding)
	temporary.Store(true)
	releaseLookup()
	select {
	case status := <-lookupResult:
		if status != gofuse.EAGAIN {
			t.Fatalf("LOOKUP after parent epoch changed = %v, want retry with remote EAGAIN", status)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("LOOKUP did not retry after parent epoch changed")
	}
	expectRequests(5, 1)
	temporary.Store(false)

	refresh(secondL2)
	if entry := cb.lookup(cb.goDir, name, gofuse.OK); entry.Size != uint64(len("L2")) {
		t.Fatalf("L2 size = %d", entry.Size)
	}
	expectRequests(6, 1)

	refresh(reboundL1)
	cb.lookup(cb.goDir, name, gofuse.ENOENT)
	expectRequests(7, 1)
	cb.openDirectory()
	f.Ctx.DirCache.Invalidate(binding)
	lookupProvenMiss()
	expectRequests(7, 2)

	refresh(unbound)
	if entry := cb.lookup(cb.goDir, name, gofuse.OK); entry.Size != uint64(len("workspace")) {
		t.Fatalf("unbound workspace file size = %d", entry.Size)
	}
	expectRequests(8, 2)
}
