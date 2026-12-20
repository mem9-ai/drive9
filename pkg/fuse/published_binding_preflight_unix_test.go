//go:build !windows

package fuse

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/juicedata/juicefs/pkg/meta"

	"github.com/mem9-ai/drive9/internal/testbackend"
	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/extensions/extent"
	"github.com/mem9-ai/drive9/pkg/extensions/xattr"
	"github.com/mem9-ai/drive9/pkg/mountcontrol"
	"github.com/mem9-ai/drive9/pkg/mountstate"
)

const bindingFixtureFSID = "tnt_01j00000000000000000000001"

func newEmptyBindingMount(t *testing.T) *mountView {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/tokens" {
			_, _ = io.WriteString(w, `{"tokens":[]}`)
			return
		}
		if r.URL.Path == "/v1/fs/" && r.URL.Query().Has("list") {
			_, _ = io.WriteString(w, `{"entries":[]}`)
			return
		}
		if r.URL.Path == "/v1/status" {
			_, _ = io.WriteString(w, `{"tenant_id":"consumer"}`)
			return
		}
		if r.Method == http.MethodHead && r.URL.Path == "/v1/fs/slot" {
			w.Header().Set("X-Dat9-IsDir", "true")
			w.Header().Set("X-Dat9-Resource-ID", "workspace-slot")
			return
		}
		if r.Method == http.MethodHead && r.URL.Path == "/v1/published-fs/"+bindingFixtureFSID+"/v1/fs/" {
			w.Header().Set("X-Drive9-Published-FS-ID", bindingFixtureFSID)
			w.Header().Set("X-Dat9-IsDir", "true")
			w.Header().Set("X-Dat9-Resource-ID", "published_root")
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(srv.Close)
	cfg := MountConfig{Server: srv.URL, APIKey: "fixture", MountPoint: filepath.Join(t.TempDir(), "mount"),
		RemoteRoot: "/", CacheDir: t.TempDir(), Extensions: []string{"core", "xattr", "extent"}}
	view, err := prepareMountView(t.Context(), cfg, client.New(srv.URL, cfg.APIKey), "extent-review")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = view.close(context.Background()) })
	view.switcher.notifier = &viewCacheProbe{}
	return view
}

func TestPublishedBindingRefusesUncommittedExtent(t *testing.T) {
	fsID := bindingFixtureFSID
	view := newEmptyBindingMount(t)
	handlers := view.switcher.current.fs.chain.Handlers()
	if _, ok := handlers[0].(*extent.Handler); !ok {
		t.Fatalf("workspace extension order changed, first handler is %T", handlers[0])
	}
	if _, ok := handlers[1].(*xattr.Xattr); !ok {
		t.Fatalf("workspace extension order changed, second handler is %T", handlers[1])
	}
	b := view.sharedExtent.Bridge
	var ino meta.Ino
	if st := b.Create(meta.Background(), 1, "unfinished", 0o644, 0, uint32(syscall.O_CREAT), &ino, nil); st != 0 {
		t.Fatalf("extent create: %v", st)
	}
	b.MarkFreshCreate(ino)
	if err := b.FlushFileFinal(t.Context(), ino); err == nil || b.PendingCommitCount() != 1 {
		t.Fatalf("fixture needs a failed extent commit, got %v pending=%d", err, b.PendingCommitCount())
	}
	if before, err := view.switcher.fsBindings(t.Context(), &mountcontrol.FSBindingUpdate{Path: "/unfinished", FSID: fsID}); !errors.Is(err, syscall.EBUSY) {
		t.Errorf("bound over failed extent commit: %v, %v", before, err)
	}
	const sibling = "/unfinished-sibling"
	if got, err := view.switcher.fsBindings(t.Context(), &mountcontrol.FSBindingUpdate{Path: sibling, FSID: fsID}); err != nil || got[sibling] != fsID || got["/unfinished"] != "" {
		t.Fatalf("first bind outside extent path: %v, %v", got, err)
	}
}

// Signal the first blocking wait after the notifier has admitted cleanup.
// This distinguishes a parked bind from one that already returned EBUSY.
type bindingWaitContext struct {
	context.Context
	armed   atomic.Bool
	waiting chan struct{}
}

func (c *bindingWaitContext) Done() <-chan struct{} {
	if c.armed.Swap(false) {
		close(c.waiting)
	}
	return c.Context.Done()
}

func TestPublishedBindingChecksCleanupAtCommit(t *testing.T) {
	for _, tc := range []string{"forget", "release", "detached-forget", "detached-release", "detached-releasedir", "pending", "cancel"} {
		t.Run(tc, func(t *testing.T) {
			const root = "/slot"
			req := &mountcontrol.FSBindingUpdate{Path: root, FSID: bindingFixtureFSID}
			var view *mountView
			var markPending func()
			var roots atomic.Int32
			if tc == "pending" {
				view = newEmptyBindingMount(t)
				b := view.sharedExtent.Bridge
				var ino meta.Ino
				if st := b.Create(meta.Background(), 1, "slot", 0o644, 0, uint32(syscall.O_CREAT), &ino, nil); st != 0 {
					t.Fatal(st)
				}
				markPending = func() { b.MarkFreshCreate(ino) }
			} else {
				b := testbackend.NewBackend()
				b.SeedDir(root, 0o755)
				b.Seed(root+"/VERSION", []byte("B0"))
				b.Seed("/other", []byte("other"))
				const prefix = "/v1/published-fs/" + bindingFixtureFSID + "/v1/fs/"
				view = bindingWorkspace(t, b, map[string]string{}, nil, func(w http.ResponseWriter, r *http.Request) bool {
					if r.Method == http.MethodHead && r.URL.Path == prefix {
						roots.Add(1)
						return false
					}
					if r.URL.Path != prefix && r.URL.Path != prefix+"VERSION" {
						return false
					}
					w.Header().Set("X-Drive9-Published-FS-ID", bindingFixtureFSID)
					entry := client.FileInfo{Name: "VERSION", ResourceID: "published_version", Mode: 0o444, HasMode: true, Size: 2, Revision: 1}
					if r.URL.Path == prefix {
						entry = client.FileInfo{Name: "/", ResourceID: "published_root", IsDir: true, Mode: 0o555, HasMode: true}
					}
					if r.URL.Query().Has("lookup") {
						_ = json.NewEncoder(w).Encode(map[string]any{"entry": entry, "entries": []client.FileInfo{}})
					} else {
						w.Header().Set("X-Dat9-Resource-ID", entry.ResourceID)
						w.Header().Set("X-Dat9-Revision", "1")
						w.Header().Set("ETag", strconv.Quote(entry.ResourceID))
						http.ServeContent(w, r, "VERSION", time.Time{}, strings.NewReader("L1"))
					}
					return true
				})
			}
			sw := view.switcher
			f, cb := sw.current.fs, sw.adapter
			var old uint64
			var fd gofuse.OpenOut
			var dir uint64
			if tc != "pending" {
				old = lookupForTest(t, f, root+"/VERSION").NodeId
				openReadRelease(t, f, old, []byte("B0"))
				if tc == "detached-releasedir" {
					dir, _ = f.inodes.GetInode(root)
					if st := cb.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: dir}}, &fd); st != gofuse.OK {
						t.Fatal(st)
					}
				}
				if tc == "release" || tc == "detached-release" {
					if st := cb.Open(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: old}}, &fd); st != gofuse.OK {
						t.Fatal(st)
					}
				}
			}
			bounded, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			ctx := &bindingWaitContext{Context: bounded, waiting: make(chan struct{})}
			notify, proceed := make(chan struct{}), make(chan struct{})
			sw.notifier = &viewCacheProbe{entry: func(parent uint64, name string) gofuse.Status {
				if parent == 1 && name == "slot" {
					close(notify)
					select {
					case <-proceed:
					case <-bounded.Done():
						return gofuse.EINTR
					}
				}
				return gofuse.OK
			}}
			reply := make(chan error, 1)
			go func() { _, err := sw.fsBindings(ctx, req); reply <- err }()
			awaitUnlinkTest(t, notify)
			done := make(chan struct{})
			var finish func()
			if strings.HasPrefix(tc, "detached-") {
				path, ino := root+"/VERSION", old
				if dir != 0 {
					path, ino = root, dir
				}
				f.inodes.detachBindingPaths([]string{path})
				if _, live := f.inodes.GetPath(ino); live {
					t.Fatal("expected detached inode")
				}
			}
			switch tc {
			case "forget", "detached-forget":
				// Hold FORGET after it drops the last lookup, before it leaves admission.
				f.unicodeSpellingsMu.Lock()
				finish = sync.OnceFunc(f.unicodeSpellingsMu.Unlock)
				defer finish()
				go func() { cb.Forget(old, 1); close(done) }()
				waitFor(t, 2*time.Second, func() bool { return f.inodes.LookupCount(old) == 0 })
			case "detached-releasedir":
				// Freeze CollectDetached after the real directory handle is dropped.
				f.inodes.mu.RLock()
				finish = sync.OnceFunc(f.inodes.mu.RUnlock)
				defer finish()
				go func() {
					cb.ReleaseDir(&gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: dir}, Fh: fd.Fh})
					close(done)
				}()
				waitFor(t, 2*time.Second, func() bool { _, live := f.dirs.get(fd.Fh); return !live })
			case "release", "detached-release":
				finish = sync.OnceFunc(f.pathLocks.HandleLock(fd.Fh))
				defer finish()
				go func() {
					cb.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: old}, Fh: fd.Fh})
					close(done)
				}()
				waitFor(t, 2*time.Second, func() bool { _, live := f.handles.get(fd.Fh); return !live })
			default:
				finish = cb.admission.enterCleanup(viewPath{path: root})
				defer finish()
				close(done)
			}
			cb.admission.mu.Lock()
			pause := cb.admission.paused
			sibling := viewPause{gate: &cb.admission, root: "/other", top: "/other"}
			blocksSibling := sibling.busyLocked()
			cb.admission.mu.Unlock()
			if blocksSibling {
				t.Fatalf("%s blocked an unrelated subtree", tc)
			}
			if err := pause.atIdle(ctx, func() error { return nil }); !errors.Is(err, errViewCallbacksActive) {
				t.Fatalf("targeted commit allowed with %s still active: %v", tc, err)
			}
			ctx.armed.Store(true)
			close(proceed)
			select {
			case err := <-reply:
				t.Fatalf("bind finished before cleanup settled: %v", err)
			case <-ctx.waiting:
			case <-bounded.Done():
				t.Fatal("bind never waited for late cleanup")
			}
			checkEmpty := func() {
				t.Helper()
				got, err := mountstate.ReadPublishedFSBindings(sw.bindingScopeKey)
				if err != nil || len(got) != 0 || len(*f.bindings.Load()) != 0 {
					t.Fatalf("premature commit: disk=%v memory=%v err=%v", got, *f.bindings.Load(), err)
				}
			}
			checkEmpty()
			if tc != "pending" && dir == 0 {
				if st := cb.Lookup(nil, &gofuse.InHeader{NodeId: 1}, "other", &gofuse.EntryOut{}); st != gofuse.OK {
					t.Fatalf("unrelated lookup: %v", st)
				}
			}
			if tc == "cancel" {
				cancel()
				if err := awaitUnlinkTest(t, reply); !errors.Is(err, context.Canceled) {
					t.Fatalf("cancel: %v", err)
				}
				checkEmpty()
				finish()
				openReadRelease(t, f, lookupForTest(t, f, root+"/VERSION").NodeId, []byte("B0"))
				sw.notifier = &viewCacheProbe{}
				if _, err := sw.fsBindings(t.Context(), req); err != nil {
					t.Fatalf("retry after cancel: %v", err)
				}
			} else {
				if markPending != nil {
					markPending()
				}
				finish()
				awaitUnlinkTest(t, done)
				err := awaitUnlinkTest(t, reply)
				if tc == "pending" {
					if !errors.Is(err, syscall.EBUSY) {
						t.Fatalf("pending write: %v", err)
					}
					checkEmpty()
					return
				}
				if err != nil || roots.Load() != 1 {
					t.Fatalf("first bind: %v, root checks=%d", err, roots.Load())
				}
			}
			if saved, err := mountstate.ReadPublishedFSBindings(sw.bindingScopeKey); err != nil || saved[root] != bindingFixtureFSID {
				t.Fatalf("persisted map: %v %v", saved, err)
			}
			fresh := lookupForTest(t, f, root+"/VERSION").NodeId
			if fresh == old {
				t.Fatal("workspace inode survived bind")
			}
			openReadRelease(t, f, fresh, []byte("L1"))
		})
	}
}

func TestPublishedBindingHidesWorkspaceXattrs(t *testing.T) {
	view := newEmptyBindingMount(t)
	f, cb := view.switcher.current.fs, view.switcher.adapter
	const path, name, value = "/slot", "user.workspace", "workspace-value"
	old := lookupForTest(t, f, path)
	h := gofuse.InHeader{NodeId: old.NodeId}
	if st := cb.SetXAttr(nil, &gofuse.SetXAttrIn{InHeader: h}, name, []byte(value)); st != gofuse.OK {
		t.Fatal(st)
	}
	if _, err := view.switcher.fsBindings(t.Context(), &mountcontrol.FSBindingUpdate{Path: path, FSID: bindingFixtureFSID}); err != nil {
		t.Fatal(err)
	}
	h.NodeId = lookupForTest(t, f, path).NodeId
	buf := make([]byte, 64)
	if n, st := cb.GetXAttr(nil, &h, name, buf); n != 0 || st != gofuse.ENOATTR {
		t.Errorf("published xattr get: %v, %q", st, buf[:n])
	}
	if n, st := cb.ListXAttr(nil, &h, buf); n != 0 || st != gofuse.OK {
		t.Errorf("published xattr list: %v, %q", st, buf[:n])
	}
	if _, err := view.switcher.fsBindings(t.Context(), &mountcontrol.FSBindingUpdate{Path: path, ExpectedFSID: bindingFixtureFSID}); err != nil {
		t.Fatal(err)
	}
	h.NodeId = lookupForTest(t, f, path).NodeId
	if n, st := cb.GetXAttr(nil, &h, name, buf); st != gofuse.OK || string(buf[:n]) != value {
		t.Errorf("workspace xattr get after unbind: %v, %q", st, buf[:n])
	}
	if n, st := cb.ListXAttr(nil, &h, buf); st != gofuse.OK || !bytes.Contains(buf[:n], []byte(name)) {
		t.Errorf("workspace xattr list after unbind: %v, %q", st, buf[:n])
	}
}

const secondFSID = "tnt_01j00000000000000000000002"

func persistTestBindings(t *testing.T, cfg MountConfig, selection map[string]string) {
	t.Helper()
	cred := mountCredentialKind(&cfg) + ":" + sha256HexString(mountCredentialSecret(&cfg))
	scope, err := mountstate.SwitchScope(cfg.Server, cred, cfg.RemoteRoot, resolveCanonicalStateMountPoint(cfg.MountPoint))
	if err != nil {
		t.Fatal(err)
	}
	if err := mountstate.WritePublishedFSBindings(scope, selection); err != nil {
		t.Fatal(err)
	}
}

func bindingWorkspace(t *testing.T, backend *testbackend.Backend, seeds map[string]string, local []string, intercept func(http.ResponseWriter, *http.Request) bool) *mountView {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/tokens" {
			_, _ = io.WriteString(w, `{"tokens":[]}`)
			return
		}
		if intercept != nil && intercept(w, r) {
			return
		}
		if strings.HasPrefix(r.URL.Path, "/v1/layer-bindings") {
			t.Errorf("unexpected binding API: %s", r.URL)
		}
		if rest, ok := strings.CutPrefix(r.URL.Path, "/v1/published-fs/"); ok {
			fsID, inner, _ := strings.Cut(rest, "/")
			if r.Method == http.MethodHead && inner == "v1/fs/" {
				w.Header().Set("X-Drive9-Published-FS-ID", fsID)
				w.Header().Set("X-Dat9-Resource-ID", "published_"+fsID+"_root")
				w.Header().Set("X-Dat9-IsDir", "true")
				w.Header().Set("X-Dat9-Mode", "365")
				return
			}
			t.Errorf("unexpected published request: %s %s", r.Method, r.URL)
			http.NotFound(w, r)
			return
		}
		backend.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	cfg := MountConfig{Server: srv.URL, APIKey: "consumer", MountPoint: filepath.Join(t.TempDir(), "mount"), RemoteRoot: "/",
		CacheDir: t.TempDir(), Extensions: []string{"core", "writeback", "xattr", "localize", "cache"},
		Profile: "coding-agent", LocalRoot: t.TempDir(), LocalOnlyPatterns: local, CacheSize: 8 << 20,
		WriteCacheFreeRatio: -1, WritePolicy: "writeback", SyncMode: "interactive"}
	if len(seeds) != 0 {
		persistTestBindings(t, cfg, seeds)
	}
	view, err := prepareMountView(t.Context(), cfg, client.New(srv.URL, cfg.APIKey), "binding-boundaries")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = view.close(context.Background()) })
	view.switcher.notifier = &viewCacheProbe{}
	f := view.switcher.current.fs
	f.Init2(t.Context())
	if err := f.StartErr(); err != nil {
		t.Fatal(err)
	}
	f.defaultPermissions = true
	return view
}

func TestPublishedBindingFirstBindWithWorkspaceReader(t *testing.T) {
	for _, tc := range []struct {
		name, file, target string
		unlink, writer     bool
	}{
		{"root", "/slot", "/slot", false, false},
		{"child", "/repo/file", "/repo", false, false},
		{"open writer", "/repo/file", "/repo", false, true},
		{"deferred ancestor", "/deps", "/deps/go", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := testbackend.NewBackend()
			b.SeedDir("/repo", 0o755)
			b.Seed(tc.file, []byte("own"))
			view := bindingWorkspace(t, b, map[string]string{}, nil, nil)
			cb, f := view.switcher.adapter, view.switcher.current.fs
			h := gofuse.InHeader{NodeId: lookupForTest(t, f, tc.file).NodeId}
			var opened gofuse.OpenOut
			flags := uint32(syscall.O_RDONLY)
			if tc.writer {
				flags = syscall.O_WRONLY
			}
			if st := cb.Open(nil, &gofuse.OpenIn{InHeader: h, Flags: flags}, &opened); st != gofuse.OK {
				t.Fatal(st)
			}
			if tc.unlink {
				if st := cb.Unlink(nil, &gofuse.InHeader{NodeId: 1}, "deps"); st != gofuse.OK || !f.isDeferredUnlink("/deps") {
					t.Fatalf("deferred unlink %v", st)
				}
			}
			req := &mountcontrol.FSBindingUpdate{Path: tc.target, FSID: bindingFixtureFSID}
			_, err := view.switcher.fsBindings(t.Context(), req)
			if tc.unlink || tc.writer {
				if !errors.Is(err, syscall.EBUSY) {
					t.Fatalf("bind unresolved workspace state: %v", err)
				}
				if saved, err := mountstate.ReadPublishedFSBindings(view.switcher.bindingScopeKey); err != nil || len(saved) != 0 {
					t.Fatalf("rejected map committed: %v %v", saved, err)
				}
			} else if err != nil {
				t.Fatalf("clean reader blocked bind: %v", err)
			} else {
				buf := make([]byte, 3)
				res, st := cb.Read(nil, &gofuse.ReadIn{InHeader: h, Fh: opened.Fh, Size: 3}, buf)
				if st != gofuse.OK {
					t.Fatal(st)
				}
				got, st := res.Bytes(buf)
				if st != gofuse.OK || string(got) != "own" {
					t.Errorf("covered reader got %q %v", got, st)
				}
				res.Done()
			}
			cb.Release(nil, &gofuse.ReleaseIn{InHeader: h, Fh: opened.Fh})
			if tc.unlink {
				if _, ok := b.Node("/deps"); ok || f.isDeferredUnlink("/deps") {
					t.Fatal("RELEASE did not settle deferred ancestor")
				}
				if _, err := view.switcher.fsBindings(t.Context(), req); err != nil {
					t.Fatal(err)
				}
				if got := lookupForTest(t, f, "/deps"); got.Mode&syscall.S_IFMT != syscall.S_IFDIR {
					t.Fatalf("unavailable projected ancestor: %o", got.Mode)
				}
			}
		})
	}
}

func TestPublishedBindingSyntheticAncestorXattrs(t *testing.T) {
	b := testbackend.NewBackend()
	b.Seed("/slot", []byte("B"))
	b.SeedDir("/real", 0o755)
	view := bindingWorkspace(t, b, map[string]string{}, nil, nil)
	cb, f := view.switcher.adapter, view.switcher.current.fs
	const name = "user.base"
	for _, path := range []string{"/slot", "/real"} {
		h := gofuse.InHeader{NodeId: lookupForTest(t, f, path).NodeId}
		if st := cb.SetXAttr(nil, &gofuse.SetXAttrIn{InHeader: h}, name, []byte("B")); st != gofuse.OK {
			t.Fatal(st)
		}
		root := path + "/tool"
		if _, err := view.switcher.fsBindings(t.Context(), &mountcontrol.FSBindingUpdate{Path: root, FSID: bindingFixtureFSID}); err != nil {
			t.Fatal(err)
		}
		h.NodeId = lookupForTest(t, f, path).NodeId
		buf := make([]byte, 64)
		if path == "/slot" {
			if n, st := cb.GetXAttr(nil, &h, name, buf); st != gofuse.ENOATTR || n != 0 {
				t.Fatalf("hidden B attribute = %v %q", st, buf[:n])
			}
			if n, st := cb.ListXAttr(nil, &h, buf); st != gofuse.OK || n != 0 {
				t.Fatalf("hidden B list = %v %q", st, buf[:n])
			}
			if st := cb.SetXAttr(nil, &gofuse.SetXAttrIn{InHeader: h}, name, []byte("changed")); st != gofuse.Status(syscall.EROFS) {
				t.Fatalf("SetXAttr = %v", st)
			}
			if st := cb.RemoveXAttr(nil, &h, name); st != gofuse.Status(syscall.EROFS) {
				t.Fatalf("RemoveXAttr = %v", st)
			}
		} else if n, st := cb.GetXAttr(nil, &h, name, buf); st != gofuse.OK || string(buf[:n]) != "B" {
			t.Fatalf("ordinary parent xattr = %v %q", st, buf[:n])
		}
		if _, err := view.switcher.fsBindings(t.Context(), &mountcontrol.FSBindingUpdate{Path: root, ExpectedFSID: bindingFixtureFSID}); err != nil {
			t.Fatal(err)
		}
		h.NodeId = lookupForTest(t, f, path).NodeId
		if n, st := cb.GetXAttr(nil, &h, name, buf); st != gofuse.OK || string(buf[:n]) != "B" {
			t.Fatalf("attribute after unbind = %v %q", st, buf[:n])
		}
	}
}

func TestPublishedBindingOverlayOwnsTopology(t *testing.T) {
	for _, path := range []string{"/local", "/local/tool"} {
		t.Run(path, func(t *testing.T) {
			b := testbackend.NewBackend()
			view := bindingWorkspace(t, b, map[string]string{path: bindingFixtureFSID}, []string{"/local", "/moved"}, nil)
			cb := view.switcher.adapter
			root := gofuse.InHeader{NodeId: 1}
			var file gofuse.CreateOut
			if st := cb.Create(nil, &gofuse.CreateIn{InHeader: root, Flags: syscall.O_CREAT | syscall.O_WRONLY, Mode: 0o644}, "local", &file); st != gofuse.OK {
				t.Fatal(st)
			}
			cb.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: file.NodeId}, Fh: file.Fh})
			if st := cb.Unlink(nil, &root, "local"); st != gofuse.OK {
				t.Fatalf("unlink local file = %v", st)
			}
			if st := cb.Mkdir(nil, &gofuse.MkdirIn{InHeader: root, Mode: 0o755}, "local", &gofuse.EntryOut{}); st != gofuse.OK {
				t.Fatal(st)
			}
			for _, names := range [][2]string{{"local", "moved"}, {"moved", "local"}} {
				if st := cb.Rename(nil, &gofuse.RenameIn{InHeader: root, Newdir: 1}, names[0], names[1]); st != gofuse.OK {
					t.Fatalf("rename %v = %v", names, st)
				}
			}
			if st := cb.Rmdir(nil, &root, "local"); st != gofuse.OK {
				t.Fatalf("rmdir local = %v", st)
			}
			if st := cb.Lookup(nil, &root, "local", &gofuse.EntryOut{}); st != gofuse.ENOENT {
				t.Fatalf("local owner disappeared: %v", st)
			}
		})
	}
}
