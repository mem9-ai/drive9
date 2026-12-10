//go:build linux || darwin

package fuse

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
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
	"github.com/mem9-ai/drive9/pkg/mountstate"
)

const (
	headMissBinding = "/go"
	headMissTarget  = headMissBinding + "/tool"
	headMissLayer1  = "layer_01arz3ndektsv4rrffq69g5fav"
	headMissLayer2  = "layer_01arz3ndektsv4rrffq69g5faw"
	headMissTag1    = `"binding-revision-1"`
	headMissTag2    = `"binding-revision-2"`
	headMissTenant  = "consumer-head-proof"
)

type headMissFixture struct {
	*batchScopeFixture
	backing               *localize.Overlay
	switcher              *mountViewSwitch
	nextBinding           client.LayerBinding // Published by switched.
	ownsLocal, switched   atomic.Bool
	heads, bindings, gets atomic.Int32
	lists, otherHeads     atomic.Int32
}

func writeHeadMissProof(w http.ResponseWriter, layer, tag string, status int) {
	w.Header().Set("X-Drive9-Error-Code", "PUBLISHED_PATH_NOT_FOUND")
	w.Header().Set("X-Drive9-Published-Layer-ID", layer)
	w.Header().Set("X-Drive9-Binding-ETag", tag)
	w.WriteHeader(status)
}

func writeHeadMissFile(w http.ResponseWriter, r *http.Request, content string) {
	w.Header().Set("X-Dat9-Mode", "292") // 0444
	w.Header().Set("X-Dat9-Resource-ID", "bound_head_proof_l2")
	w.Header().Set("X-Dat9-Revision", "2")
	w.Header().Set("X-Drive9-Read-Context", "pin-l2")
	w.Header().Set("ETag", `"file-revision-2"`)
	http.ServeContent(w, r, "tool", time.Time{}, strings.NewReader(content))
}

func newHeadMissFixture(t *testing.T, head func(*headMissFixture, http.ResponseWriter, *http.Request),
	combined ...func(*headMissFixture, http.ResponseWriter, *http.Request)) *headMissFixture {
	t.Helper()
	const key = "consumer-test-key"
	f := &headMissFixture{nextBinding: client.LayerBinding{LayerID: headMissLayer2, ETag: headMissTag2}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+key {
			t.Errorf("unexpected credentials: %s %s", r.Method, r.URL)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch {
		case len(combined) != 0 && (r.Method == http.MethodGet && r.URL.Query().Get("lookup") == "1" ||
			r.Method == http.MethodPost && r.URL.Path == "/v1/fs:batch-read-small"):
			combined[0](f, w, r)
		case r.Method == http.MethodGet && r.URL.Path == "/v1/status":
			_, _ = io.WriteString(w, `{"tenant_id":"`+headMissTenant+`"}`)
		case r.URL.Path == "/v1/layer-bindings"+headMissBinding:
			switch r.Method {
			case http.MethodGet:
				f.bindings.Add(1)
				if got := r.Header.Get("Cache-Control"); got != "no-cache" {
					t.Errorf("binding validation GET Cache-Control=%q, want no-cache", got)
				}
			case http.MethodPut:
				var req client.LayerBindingRequest
				if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.LayerID != headMissLayer2 ||
					req.ExpectedLayerID == nil || *req.ExpectedLayerID != headMissLayer1 {
					t.Errorf("invalid compare-and-switch: %+v (%v)", req, err)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				f.switched.Store(true)
			default:
				t.Errorf("unexpected binding request %s %s", r.Method, r.URL)
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
			layer, tag := headMissLayer1, headMissTag1
			if f.switched.Load() {
				layer, tag = f.nextBinding.LayerID, f.nextBinding.ETag
			}
			w.Header().Set("ETag", tag)
			_ = json.NewEncoder(w).Encode(client.LayerBinding{Path: headMissBinding, LayerID: layer})
		case r.Method == http.MethodHead && (r.URL.Path == "/v1/fs"+headMissBinding || r.URL.Path == "/v1/fs/rust"):
			w.Header().Set("X-Dat9-IsDir", "true")
			w.Header().Set("X-Dat9-Mode", "365") // 0555
			w.Header().Set("X-Dat9-Resource-ID", "bound_head_proof_dir")
		case r.Method == http.MethodHead && r.URL.Path == "/v1/fs"+headMissTarget:
			f.heads.Add(1)
			head(f, w, r)
		case r.Method == http.MethodHead && r.URL.Path == "/v1/fs/rust/tool":
			f.otherHeads.Add(1)
			writeHeadMissFile(w, r, "rust")
		case r.Method == http.MethodGet && r.URL.Path == "/v1/fs"+headMissTarget && r.URL.Query().Get("list") == "":
			f.gets.Add(1)
			if !f.switched.Load() {
				t.Error("L1 namespace miss fell through to file GET")
				http.NotFound(w, r)
				return
			}
			writeHeadMissFile(w, r, "L2")
		case r.Method == http.MethodGet && r.URL.Query().Get("list") == "1":
			f.lists.Add(1)
			_, _ = io.WriteString(w, `{"entries":[]}`)
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)

	cl := client.New(srv.URL, key)
	bus := fs.NewEventBus()
	base, err := core.New(cl, core.Options{RemoteRoot: "/"})
	if err != nil {
		t.Fatal(err)
	}
	base.AttachEvents(bus)
	localRoot := t.TempDir()
	local, err := localize.New(localize.Options{
		LocalRoot: localRoot, Profile: "coding-agent", ApplyBuiltinDefaults: true,
		DeclarativeLocal: func(_ context.Context, path string) bool {
			return f.ownsLocal.Load() && (path == headMissTarget || strings.HasPrefix(path, headMissTarget+"/"))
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
	mount, err := New(Options{
		Extensions: []fs.Handler{readCache, local, base}, Events: bus,
		OwnerSet: true, Uid: owner.Uid, Gid: owner.Gid, NegEntryTTL: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	base.Attach(mount.Ctx.DirCache.(core.NamespaceCache))
	mount.rootTag, mount.publishedReadClient = "/", cl
	mount.publishedOpens = &publishedOpenCache{registered: func() bool { return true }, now: time.Now}
	mount.publishedBatch = &publishedSmallBatch{root: headMissBinding, cache: readCache, overlay: true, coldLookup: len(combined) != 0}
	mount.viewLocalState = true
	cb := &viewRequestFS{inner: mount}
	f.batchScopeFixture = &batchScopeFixture{t: t, client: cl, fs: mount, owner: owner, callbacks: cb}
	f.backing = localize.NewOverlay(localRoot)
	f.switcher = &mountViewSwitch{
		cfg: MountConfig{MountPoint: t.TempDir()}, baseClient: cl, remoteRoot: "/",
		adapter: cb, current: &mountRuntime{fs: mount}, journal: &mountstate.SwitchJournal{}, notifier: &viewCacheProbe{},
	}
	f.goDir = f.lookup(gofuse.FUSE_ROOT_ID, "go", gofuse.OK).NodeId
	return f
}

func (f *headMissFixture) expectProofCounts(heads, bindings int32) {
	f.t.Helper()
	if h, b, l := f.heads.Load(), f.bindings.Load(), f.lists.Load(); h != heads || b != bindings || l != 0 {
		f.t.Fatalf("target HEAD=%d, binding GET=%d, LIST=%d; want %d, %d, 0", h, b, l, heads, bindings)
	}
}

func (f *headMissFixture) lookupMissing(negTTL time.Duration) {
	f.t.Helper()
	entry := f.lookup(f.goDir, "tool", gofuse.ENOENT)
	if entry.EntryTimeout() != negTTL {
		f.t.Fatalf("kernel negative TTL = %s, want %s", entry.EntryTimeout(), negTTL)
	}
}

func (f *headMissFixture) getAttrMissing(ino uint64) {
	f.t.Helper()
	var out gofuse.AttrOut
	in := gofuse.GetAttrIn{InHeader: f.header(ino)}
	if st := f.callbacks.GetAttr(nil, &in, &out); st != gofuse.ENOENT {
		f.t.Fatalf("pathname GETATTR = %v, want ENOENT", st)
	}
}

func (f *headMissFixture) writeLocal() {
	f.t.Helper()
	file, err := f.backing.OpenFile(headMissTarget, syscall.O_CREAT|syscall.O_WRONLY|syscall.O_EXCL, 0o644)
	if err != nil {
		f.t.Fatal(err)
	}
	_, writeErr := io.WriteString(file, "local")
	if closeErr := file.Close(); writeErr != nil || closeErr != nil {
		f.t.Fatalf("prepare overlay: write %v, close %v", writeErr, closeErr)
	}
}

func TestPublishedHeadMissReusesProof(t *testing.T) {
	for _, getAttrFirst := range []bool{false, true} {
		name := "lookup-first"
		if getAttrFirst {
			name = "getattr-first"
		}
		t.Run(name, func(t *testing.T) {
			var visible atomic.Bool
			visible.Store(true)
			f := newHeadMissFixture(t, func(_ *headMissFixture, w http.ResponseWriter, r *http.Request) {
				if visible.Load() {
					// The kernel can still send a pathname GETATTR for an old inode.
					http.ServeContent(w, r, "tool", time.Time{}, strings.NewReader("previous"))
					return
				}
				writeHeadMissProof(w, headMissLayer1, headMissTag1, http.StatusNotFound)
			})
			ino := f.lookup(f.goDir, "tool", gofuse.OK).NodeId
			f.fs.Ctx.DirCache.Invalidate(headMissBinding)
			visible.Store(false)
			if getAttrFirst {
				f.getAttrMissing(ino)
			} else {
				f.lookupMissing(0)
			}
			f.expectProofCounts(2, 1)

			// Outlive v1's one-second negative TTL on the same mount.
			time.Sleep(time.Second + 20*time.Millisecond)
			for range 3 {
				f.lookupMissing(0)
				f.getAttrMissing(ino)
			}
			rust := f.lookup(gofuse.FUSE_ROOT_ID, "rust", gofuse.OK).NodeId
			if entry := f.lookup(rust, "tool", gofuse.OK); entry.Size != uint64(len("rust")) || f.otherHeads.Load() != 1 {
				t.Fatalf("other binding: size=%d, HEADs=%d", entry.Size, f.otherHeads.Load())
			}
			f.expectProofCounts(2, 1)

			changed := headMissTarget
			if getAttrFirst {
				changed = headMissBinding
			}
			f.fs.epoch.NextEpoch(changed)
			f.lookupMissing(0)
			f.expectProofCounts(3, 1)

			// A miss for the remote file must remain subordinate to local routing.
			f.ownsLocal.Store(true)
			f.lookupMissing(0)
			f.writeLocal()
			f.expectOpenBytes(f.lookup(f.goDir, "tool", gofuse.OK).NodeId, "local")
			f.expectProofCounts(3, 1)
			if f.gets.Load() != 0 {
				t.Fatal("overlay read fetched the remote file")
			}
		})
	}
}

func TestPublishedHeadMissRejectsUnprovenResponses(t *testing.T) {
	for _, tc := range []struct {
		name       string
		status     int
		writeProof func(http.Header)
		want       gofuse.Status
	}{
		{name: "generic or deleted source", status: http.StatusNotFound, want: gofuse.ENOENT},
		{name: "missing binding ETag", status: http.StatusNotFound, want: gofuse.ENOENT,
			writeProof: func(h http.Header) {
				h.Set("X-Drive9-Error-Code", "PUBLISHED_PATH_NOT_FOUND")
				h.Set("X-Drive9-Published-Layer-ID", headMissLayer1)
			}},
		{name: "weak ETag", status: http.StatusNotFound, want: gofuse.ENOENT,
			writeProof: func(h http.Header) {
				h.Set("X-Drive9-Error-Code", "PUBLISHED_PATH_NOT_FOUND")
				h.Set("X-Drive9-Published-Layer-ID", headMissLayer1)
				h.Set("X-Drive9-Binding-ETag", "W/"+headMissTag1)
			}},
		{name: "duplicate proof header", status: http.StatusNotFound, want: gofuse.ENOENT,
			writeProof: func(h http.Header) {
				h.Set("X-Drive9-Error-Code", "PUBLISHED_PATH_NOT_FOUND")
				h.Set("X-Drive9-Published-Layer-ID", headMissLayer1)
				h.Add("X-Drive9-Binding-ETag", headMissTag1)
				h.Add("X-Drive9-Binding-ETag", headMissTag1)
			}},
		{name: "temporary failure", status: http.StatusServiceUnavailable, want: gofuse.EAGAIN,
			writeProof: func(h http.Header) {
				h.Set("X-Drive9-Error-Code", "PUBLISHED_PATH_NOT_FOUND")
				h.Set("X-Drive9-Published-Layer-ID", headMissLayer1)
				h.Set("X-Drive9-Binding-ETag", headMissTag1)
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newHeadMissFixture(t, func(_ *headMissFixture, w http.ResponseWriter, _ *http.Request) {
				if tc.writeProof != nil {
					tc.writeProof(w.Header())
				}
				w.WriteHeader(tc.status)
			})
			for range 2 {
				f.fs.Ctx.DirCache.Invalidate(headMissBinding) // Expire the ordinary short cache only.
				if tc.want == gofuse.ENOENT {
					f.lookupMissing(time.Second)
				} else {
					f.lookup(f.goDir, "tool", tc.want)
				}
			}
			f.expectProofCounts(2, 0)
		})
	}
}

func TestPublishedHeadMissRetriesMismatchedBinding(t *testing.T) {
	f := newHeadMissFixture(t, func(f *headMissFixture, w http.ResponseWriter, r *http.Request) {
		if f.heads.Load() == 1 {
			writeHeadMissProof(w, headMissLayer2, headMissTag2, http.StatusNotFound)
			return
		}
		writeHeadMissFile(w, r, "current")
	})
	var out gofuse.EntryOut
	h := f.header(f.goDir)
	st := f.callbacks.Lookup(nil, &h, "tool", &out)
	if st == gofuse.EAGAIN || st == gofuse.Status(syscall.ESTALE) {
		out = f.lookup(f.goDir, "tool", gofuse.OK)
		st = gofuse.OK
	}
	if st != gofuse.OK || out.Size != uint64(len("current")) {
		t.Fatalf("LOOKUP after a mismatched proof = %v, size %d", st, out.Size)
	}
	f.expectProofCounts(2, 1)
}

func TestPublishedHeadMissRefreshesCachedBinding(t *testing.T) {
	for _, tc := range []struct {
		name, layer, tag string
	}{
		{name: "layer ID only", layer: headMissLayer2, tag: headMissTag1},
		{name: "ETag only", layer: headMissLayer1, tag: headMissTag2},
		{name: "both", layer: headMissLayer2, tag: headMissTag2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newHeadMissFixture(t, func(f *headMissFixture, w http.ResponseWriter, _ *http.Request) {
				layer, tag := headMissLayer1, headMissTag1
				if f.switched.Load() {
					layer, tag = tc.layer, tc.tag
				}
				writeHeadMissProof(w, layer, tag, http.StatusNotFound)
			})
			f.lookupMissing(0)
			f.expectProofCounts(1, 1)

			// A path revalidation retains the mount's previous binding fence.
			f.nextBinding = client.LayerBinding{LayerID: tc.layer, ETag: tc.tag}
			f.switched.Store(true)
			f.fs.epoch.NextEpoch(headMissTarget)
			f.lookupMissing(0)
			f.expectProofCounts(3, 2)

			f.lookupMissing(0)
			f.expectProofCounts(3, 2)
		})
	}
}

func TestPublishedHeadMissKeepsCurrentBindingOnStaleProof(t *testing.T) {
	var stale atomic.Bool
	f := newHeadMissFixture(t, func(_ *headMissFixture, w http.ResponseWriter, _ *http.Request) {
		if stale.Load() {
			writeHeadMissProof(w, headMissLayer2, headMissTag2, http.StatusNotFound)
			return
		}
		writeHeadMissProof(w, headMissLayer1, headMissTag1, http.StatusNotFound)
	})
	f.lookupMissing(0)
	f.expectProofCounts(1, 1)

	// Both HEAD attempts are stale, while the fresh binding GET still says L1.
	stale.Store(true)
	f.fs.epoch.NextEpoch(headMissTarget)
	f.lookup(f.goDir, "tool", gofuse.EAGAIN)
	f.expectProofCounts(3, 2)

	// The conflicting proofs cannot replace the confirmed binding or fill a miss.
	stale.Store(false)
	f.lookupMissing(0)
	f.expectProofCounts(4, 2)
	f.lookupMissing(0)
	f.expectProofCounts(4, 2)
}

func TestPublishedHeadMissDropsLateProofOnBindingRefresh(t *testing.T) {
	entered, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	f := newHeadMissFixture(t, func(f *headMissFixture, w http.ResponseWriter, r *http.Request) {
		if f.switched.Load() {
			writeHeadMissFile(w, r, "L2")
			return
		}
		close(entered)
		select {
		case <-resume:
			writeHeadMissProof(w, headMissLayer1, headMissTag1, http.StatusNotFound)
		case <-r.Context().Done():
		}
	})
	control := startViewControlFixture(t, f.switcher)
	defer release()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	lookup := make(chan gofuse.Status, 1)
	go func() {
		h := f.header(f.goDir)
		lookup <- f.callbacks.Lookup(ctx.Done(), &h, "tool", &gofuse.EntryOut{})
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("L1 HEAD did not reach the server")
	}
	layer := headMissLayer1
	if _, err := f.client.PutLayerBinding(ctx, headMissBinding, client.LayerBindingRequest{
		LayerID: headMissLayer2, ExpectedLayerID: &layer,
	}); err != nil {
		t.Fatal(err)
	}

	before := f.fs.viewGen.Load()
	refreshed := make(chan error, 1)
	go func() {
		res, err := mountcontrol.RequestBindingRefresh(ctx, control.SocketPath(), mountcontrol.BindingRefreshScope{
			Endpoint: mountcontrol.BindingRefreshEndpoint(f.client.BaseURL()), Path: headMissBinding,
		}, func() (string, error) { return headMissTenant, nil })
		if err == nil && !res.Matched {
			err = errors.New("control refresh did not match the selected binding")
		}
		refreshed <- err
	}()
	waitFor(t, 3*time.Second, func() bool {
		f.callbacks.admission.mu.Lock()
		defer f.callbacks.admission.mu.Unlock()
		return f.fs.viewGen.Load() != before && f.callbacks.admission.paused != nil
	})
	select {
	case err := <-refreshed:
		t.Fatalf("refresh acknowledged while L1 HEAD was still active: %v", err)
	default:
	}
	release()
	select {
	case st := <-lookup:
		if st != gofuse.OK && st != gofuse.EAGAIN && st != gofuse.Status(syscall.ESTALE) {
			t.Fatalf("delayed L1 LOOKUP returned %v", st)
		}
	case <-ctx.Done():
		t.Fatal("delayed L1 LOOKUP did not finish")
	}
	select {
	case err := <-refreshed:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("binding refresh did not acknowledge")
	}
	f.goDir = f.lookup(gofuse.FUSE_ROOT_ID, "go", gofuse.OK).NodeId
	f.expectOpenBytes(f.lookup(f.goDir, "tool", gofuse.OK).NodeId, "L2")
	if f.heads.Load() < 2 || f.lists.Load() != 0 {
		t.Fatalf("L2 did not revalidate the path: HEAD=%d LIST=%d", f.heads.Load(), f.lists.Load())
	}
}

func TestPublishedHeadMissDropsLateProofOnOverlayClaim(t *testing.T) {
	for _, localExists := range []bool{false, true} {
		name := "locally-missing"
		if localExists {
			name = "locally-present"
		}
		t.Run(name, func(t *testing.T) {
			entered, resume := make(chan struct{}), make(chan struct{})
			release := sync.OnceFunc(func() { close(resume) })
			f := newHeadMissFixture(t, func(f *headMissFixture, w http.ResponseWriter, r *http.Request) {
				if f.heads.Load() > 1 {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				close(entered)
				select {
				case <-resume:
					writeHeadMissProof(w, headMissLayer1, headMissTag1, http.StatusNotFound)
				case <-r.Context().Done():
				}
			})
			defer release()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			lookup := make(chan gofuse.Status, 1)
			go func() {
				h := f.header(f.goDir)
				lookup <- f.callbacks.Lookup(ctx.Done(), &h, "tool", &gofuse.EntryOut{})
			}()
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("remote HEAD did not start")
			}

			if localExists {
				f.writeLocal()
			}
			f.ownsLocal.Store(true)
			release()
			want := gofuse.ENOENT
			if localExists {
				want = gofuse.OK
			}
			select {
			case st := <-lookup:
				if st != want && st != gofuse.EAGAIN && st != gofuse.Status(syscall.ESTALE) {
					t.Fatalf("LOOKUP after local claim returned %v, want %v or retry", st, want)
				}
			case <-ctx.Done():
				t.Fatal("LOOKUP did not finish after local claim")
			}
			out := f.lookup(f.goDir, "tool", want)
			if localExists {
				f.expectOpenBytes(out.NodeId, "local")
			}
			if f.heads.Load() != 1 || f.lists.Load() != 0 || f.gets.Load() != 0 {
				t.Fatalf("local claim hit Drive9: HEAD=%d LIST=%d GET=%d", f.heads.Load(), f.lists.Load(), f.gets.Load())
			}

			// The original remote response raced the claim. Once local routing
			// is disabled, it must not supply a cached miss.
			f.ownsLocal.Store(false)
			f.lookup(f.goDir, "tool", gofuse.EAGAIN)
			f.expectProofCounts(2, 1)
		})
	}
}

func TestPublishedHeadMissSharesDirectoryBudget(t *testing.T) {
	first := publishedHeadMissKey{layer: headMissLayer1, relative: "one"}
	second := publishedHeadMissKey{layer: headMissLayer1, relative: "two"}
	b := &publishedSmallBatch{dirs: map[string]*publishedDir{
		headMissBinding: {cost: publishedDirectoryMemoBudget - first.cost()},
	}}
	pathAttrEvidence{key: first, storeHead: true}.rememberLocked(b)
	pathAttrEvidence{key: second, storeHead: true}.rememberLocked(b)
	if _, ok := b.headMisses.entries[second]; !ok || len(b.headMisses.entries) != 1 || b.headMisses.bytes != second.cost() {
		t.Fatalf("HEAD miss cache exceeds directory budget: %+v", b.headMisses)
	}
}
