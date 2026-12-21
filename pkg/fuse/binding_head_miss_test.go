//go:build linux || darwin

package fuse

import (
	"context"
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
)

const (
	headMissBinding = "/go"
	headMissTarget  = headMissBinding + "/tool"
	headMissFS1     = "tnt_01arz3ndektsv4rrffq69g5fav"
	headMissFS2     = "tnt_01arz3ndektsv4rrffq69g5faw"
)

type headMissFixture struct {
	*batchScopeFixture
	backing  *localize.Overlay
	switcher *mountViewSwitch

	ownsLocal, switched   atomic.Bool
	heads, bindings, gets atomic.Int32
	lists, otherHeads     atomic.Int32
}

func writeHeadMissProof(w http.ResponseWriter, fsID string, status int) {
	w.Header().Set("X-Drive9-Error-Code", "PUBLISHED_PATH_NOT_FOUND")
	w.Header().Set("X-Drive9-Published-FS-ID", fsID)

	w.WriteHeader(status)
}

func writeHeadMissFile(w http.ResponseWriter, r *http.Request, content string) {
	w.Header().Set("X-Dat9-Mode", "292") // 0444
	w.Header().Set("X-Dat9-Resource-ID", "published_head_proof_l2")
	w.Header().Set("X-Dat9-Revision", "2")

	w.Header().Set("ETag", `"file-revision-2"`)
	http.ServeContent(w, r, "tool", time.Time{}, strings.NewReader(content))
}

func newHeadMissFixture(t *testing.T, head func(*headMissFixture, http.ResponseWriter, *http.Request),
	combined ...func(*headMissFixture, http.ResponseWriter, *http.Request)) *headMissFixture {
	t.Helper()
	const key = "consumer-test-key"
	f := &headMissFixture{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+key {
			t.Errorf("unexpected credentials: %s %s", r.Method, r.URL)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.URL.Path == "/v1/status" {
			_, _ = io.WriteString(w, "{}")
			return
		}
		if r.URL.Path == "/v1/tokens" {
			_, _ = io.WriteString(w, `{"tokens":[]}`)
			return
		}
		if strings.HasPrefix(r.URL.Path, "/v1/layer-bindings") {
			f.bindings.Add(1)
			t.Error("unexpected old binding request")
			http.NotFound(w, r)
			return
		}
		if strings.HasPrefix(r.URL.Path, "/v1/published-fs/") {
			fsID, inner, ok := strings.Cut(strings.TrimPrefix(r.URL.Path, "/v1/published-fs/"), "/v1/fs")
			if !ok || (fsID != headMissFS1 && fsID != headMissFS2) {
				t.Errorf("wrong FS ID path %s", r.URL)
				http.NotFound(w, r)
				return
			}
			if fsID == headMissFS2 {
				f.switched.Store(true)
			}
			if inner == "/" && r.Method == http.MethodHead {
				w.Header().Set("X-Drive9-Published-FS-ID", fsID)
				w.Header().Set("X-Dat9-Resource-ID", "published_dir")
				w.Header().Set("X-Dat9-IsDir", "true")
				w.Header().Set("X-Dat9-Mode", "365")
				return
			}
			if len(combined) > 0 && (r.URL.Query().Has("lookup") || inner == ":batch-read-small") {
				w.Header().Set("X-Drive9-Published-FS-ID", fsID)
				combined[0](f, w, r)
				return
			}
			if r.Method == http.MethodHead && inner == "/tool" {
				f.heads.Add(1)
				head(f, w, r)
				return
			}
			if r.Method == http.MethodGet && inner == "/tool" && !r.URL.Query().Has("list") && fsID == headMissFS2 {
				f.gets.Add(1)
				w.Header().Set("X-Drive9-Published-FS-ID", fsID)
				writeHeadMissFile(w, r, "L2")
				return
			}
			if r.URL.Query().Has("list") {
				f.lists.Add(1)
			}
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
			http.NotFound(w, r)
			return
		}
		switch {
		case r.Method == http.MethodHead && r.URL.Path == "/v1/fs/rust":
			w.Header().Set("X-Dat9-IsDir", "true")
			w.Header().Set("X-Dat9-Mode", "365")
		case r.Method == http.MethodHead && r.URL.Path == "/v1/fs/rust/tool":
			f.otherHeads.Add(1)
			http.ServeContent(w, r, "rust", time.Time{}, strings.NewReader("rust"))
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
	installPublishedTestRoute(t, mount, cl, headMissBinding, len(combined) > 0)
	mount.publishedOpens = &publishedOpenCache{now: time.Now}
	mount.publishedBatch = &publishedSmallBatch{cache: readCache, overlay: true}
	mount.viewLocalState = true
	cb := &viewRequestFS{inner: mount}
	f.batchScopeFixture = &batchScopeFixture{t: t, client: cl, fs: mount, owner: owner, callbacks: cb}
	f.backing = localize.NewOverlay(localRoot)
	f.switcher, _, _, _ = viewSwitchFixture(t)
	f.switcher.cfg.Server, f.switcher.cfg.APIKey = srv.URL, key
	f.switcher.adapter, f.switcher.current.fs, f.switcher.baseClient = cb, mount, cl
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
					w.Header().Set("X-Drive9-Published-FS-ID", headMissFS1)
					w.Header().Set("X-Dat9-Resource-ID", "published_prior")
					http.ServeContent(w, r, "tool", time.Time{}, strings.NewReader("previous"))
					return
				}
				writeHeadMissProof(w, headMissFS1, http.StatusNotFound)
			})
			ino := f.lookup(f.goDir, "tool", gofuse.OK).NodeId
			f.fs.Ctx.DirCache.Invalidate(headMissBinding)
			visible.Store(false)
			if getAttrFirst {
				f.getAttrMissing(ino)
			} else {
				f.lookupMissing(0)
			}
			f.expectProofCounts(2, 0)

			f.fs.events.Emit(fs.Event{Kind: fs.EventCheckout, Path: "/", WorkspaceOnly: true})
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
			f.expectProofCounts(2, 0)

			changed := headMissTarget
			if getAttrFirst {
				changed = headMissBinding
			}
			f.fs.epoch.NextEpoch(changed)
			f.lookupMissing(0)
			f.expectProofCounts(3, 0)

			// A miss for the remote file must remain subordinate to local routing.
			f.ownsLocal.Store(true)
			f.lookupMissing(0)
			f.writeLocal()
			f.expectOpenBytes(f.lookup(f.goDir, "tool", gofuse.OK).NodeId, "local")
			f.expectProofCounts(3, 0)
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
		{name: "generic or deleted source", status: http.StatusNotFound, want: gofuse.EIO},
		{name: "wrong FS ID", status: 404, want: gofuse.EIO, writeProof: func(h http.Header) {
			h.Set("X-Drive9-Error-Code", "PUBLISHED_PATH_NOT_FOUND")
			h.Set("X-Drive9-Published-FS-ID", headMissFS2)
		}},
		{name: "duplicate FS ID", status: 404, want: gofuse.EIO, writeProof: func(h http.Header) {
			h.Set("X-Drive9-Error-Code", "PUBLISHED_PATH_NOT_FOUND")
			h.Add("X-Drive9-Published-FS-ID", headMissFS1)
			h.Add("X-Drive9-Published-FS-ID", headMissFS1)
		}},
		{name: "temporary failure", status: http.StatusServiceUnavailable, want: gofuse.EAGAIN,
			writeProof: func(h http.Header) {
				h.Set("X-Drive9-Error-Code", "PUBLISHED_PATH_NOT_FOUND")
				h.Set("X-Drive9-Published-FS-ID", headMissFS1)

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
				f.lookup(f.goDir, "tool", tc.want)
			}
			f.expectProofCounts(2, 0)
		})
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
					writeHeadMissProof(w, headMissFS1, http.StatusNotFound)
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

			f.fs.events.Emit(fs.Event{Kind: fs.EventCheckout, Path: "/", WorkspaceOnly: true})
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
			f.expectProofCounts(2, 0)
		})
	}
}

func TestPublishedHeadMissSharesDirectoryBudget(t *testing.T) {
	first := publishedHeadMissKey{fsID: headMissFS1, path: "one"}
	second := publishedHeadMissKey{fsID: headMissFS1, path: "two"}
	b := &publishedSmallBatch{dirs: map[string]*publishedDir{
		headMissBinding: {cost: publishedDirectoryMemoBudget - first.cost()},
	}}
	pathAttrEvidence{key: first, storeHead: true}.rememberLocked(b)
	pathAttrEvidence{key: second, storeHead: true}.rememberLocked(b)
	if _, ok := b.headMisses.entries[second]; !ok || len(b.headMisses.entries) != 1 || b.headMisses.bytes != second.cost() {
		t.Fatalf("HEAD miss cache exceeds directory budget: %+v", b.headMisses)
	}
}
