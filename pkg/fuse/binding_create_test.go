package fuse

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/internal/testbackend"
	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/extensions/localize"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/mountstate"
)

func TestPublishedBindingRejectsNonexclusiveCreateBeforeOpen(t *testing.T) {
	const (
		binding     = "/deps/go"
		boundParent = binding + "/bin"
		name        = "plain-create"
		flags       = uint32(syscall.O_CREAT | syscall.O_WRONLY | syscall.O_TRUNC)
		apiKey      = "test-owner-key"
	)

	b := testbackend.NewBackend()
	for _, dir := range []string{"/deps", binding, boundParent, "/src"} {
		b.SeedDir(dir, 0o755)
	}
	b.Seed(boundParent+"/tool", []byte("published"))
	var boundUploads atomic.Int32
	var sourceDeleted, bindingRemoved atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/v1/layer-bindings"+binding {
			if bindingRemoved.Load() {
				http.NotFound(w, r)
				return
			}
			if r.Header.Get("Authorization") != "Bearer "+apiKey {
				t.Error("binding query did not use the consumer mount credential")
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("ETag", "\"consumer-binding\"")
			_, _ = io.WriteString(w, "{\"path\":\"/deps/go\",\"layer_id\":\"layer_01arz3ndektsv4rrffq69g5fav\"}")
			return
		}
		path, fsRequest := strings.CutPrefix(r.URL.Path, "/v1/fs")
		if fsRequest && (path == binding || strings.HasPrefix(path, binding+"/")) {
			switch r.Method {
			case http.MethodHead:
				if sourceDeleted.Load() {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				if n, ok := b.Node(path); ok {
					w.Header().Set("X-Dat9-IsDir", strconv.FormatBool(n.IsDir))
					w.Header().Set("X-Dat9-Resource-ID", fmt.Sprintf("bound_%x", sha256.Sum256([]byte(path))))
					w.Header().Set("X-Dat9-Revision", strconv.FormatInt(n.Rev, 10))
					w.Header().Set("X-Dat9-Mode", strconv.FormatUint(uint64(n.Mode), 10))
					w.Header().Set("Content-Length", strconv.Itoa(len(n.Data)))
					w.WriteHeader(http.StatusOK)
					return
				}
			case http.MethodPost, http.MethodPut, http.MethodPatch:
				if r.Method != http.MethodPost || !r.URL.Query().Has("create") {
					boundUploads.Add(1)
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusForbidden)
				_, _ = io.WriteString(w, "{\"error\":\"layer is read-only\",\"code\":\"LAYER_READ_ONLY\"}")
				return
			}
		}
		b.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)

	localRoot := t.TempDir()
	rt, err := buildViewRuntime(MountConfig{
		MountPoint:          t.TempDir(),
		CacheDir:            t.TempDir(),
		LocalRoot:           localRoot,
		LocalOnlyPatterns:   []string{boundParent + "/local.tmp"},
		Server:              server.URL,
		SyncMode:            "strict",
		WriteCacheFreeRatio: -1,
		Extensions:          []string{"core", "writeback", "localize"},
	}, client.New(server.URL, apiKey), "/", "binding-create-test", mountstate.SwitchBinding{}, nil, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.stop(context.Background()) })
	f := rt.fs
	f.Init2(context.Background())
	if err := f.StartErr(); err != nil {
		t.Fatal(err)
	}

	// The server lists a direct binding under its consumer parent as a synthetic directory.
	f.Ctx.DirCache.Put("/deps", []fs.DirEntryInfo{{Name: "go", IsDir: true, Nlink: 2, Mtime: time.Unix(0, 0)}})
	for _, tc := range []struct {
		name, parent             string
		synthetic, sourceDeleted bool
	}{
		{name: "synthetic listing entry", parent: binding, synthetic: true},
		{name: "published parent identity", parent: boundParent},
		{name: "deleted source with live binding", parent: binding, synthetic: true, sourceDeleted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sourceDeleted.Store(tc.sourceDeleted)
			t.Cleanup(func() { sourceDeleted.Store(false) })
			parent := gofuse.InHeader{NodeId: lookupForTest(t, f, tc.parent).NodeId}
			entry, ok := f.inodes.GetEntry(parent.NodeId)
			if !ok || (tc.synthetic && entry.ResourceID != "") ||
				(!tc.synthetic && !client.IsPublishedResourceID(entry.ResourceID)) {
				t.Fatalf("unexpected parent inode identity: %+v", entry)
			}
			var rejected gofuse.CreateOut
			if st := f.Create(nil, &gofuse.CreateIn{InHeader: parent, Flags: flags, Mode: 0o644}, name, &rejected); st != gofuse.Status(syscall.EROFS) {
				t.Fatalf("nonexclusive Create under binding = %v (fh=%d), want EROFS", st, rejected.Fh)
			}
			if rejected.Fh != 0 || rejected.NodeId != 0 || f.HandleCount() != 0 {
				t.Fatalf("rejected Create published fh=%d, inode=%d, open handles=%d", rejected.Fh, rejected.NodeId, f.HandleCount())
			}
			if st := f.Lookup(nil, &parent, name, &gofuse.EntryOut{}); st != gofuse.ENOENT {
				t.Fatalf("Lookup after rejected Create = %v, want ENOENT", st)
			}
			child := tc.parent + "/" + name
			if _, ok := f.inodes.GetInode(child); ok {
				t.Fatal("rejected Create installed an inode mapping")
			}
			if _, ok := b.Node(child); ok || rt.staging.Pending.HasPending(child) || boundUploads.Load() != 0 {
				t.Fatal("rejected Create left a remote entry, staged work, or upload")
			}
		})
	}
	if t.Failed() {
		return
	}

	tool := gofuse.InHeader{NodeId: lookupForTest(t, f, boundParent+"/tool").NodeId}
	if st := f.Open(nil, &gofuse.OpenIn{InHeader: tool, Flags: syscall.O_WRONLY | syscall.O_TRUNC}, &gofuse.OpenOut{}); st != gofuse.Status(syscall.EROFS) {
		t.Fatalf("write open of published file = %v, want EROFS", st)
	}

	before, _ := f.inodes.GetEntry(tool.NodeId)
	for _, valid := range []uint32{gofuse.FATTR_UID, gofuse.FATTR_MTIME} {
		in := &gofuse.SetAttrIn{}
		in.InHeader, in.Valid, in.Uid, in.Mtime = tool, valid, 2000, 42
		if st := f.SetAttr(nil, in, &gofuse.AttrOut{}); st != gofuse.Status(syscall.EROFS) {
			t.Fatalf("published SETATTR(%#x) = %v, want EROFS", valid, st)
		}
	}
	after, _ := f.inodes.GetEntry(tool.NodeId)
	if after.Uid != before.Uid || after.HasUID != before.HasUID || after.MtimeOverride != before.MtimeOverride {
		t.Fatal("rejected published SETATTR changed inode metadata")
	}

	parent := gofuse.InHeader{NodeId: lookupForTest(t, f, boundParent).NodeId}
	var local gofuse.CreateOut
	if st := f.Create(nil, &gofuse.CreateIn{InHeader: parent, Flags: flags, Mode: 0o644}, "local.tmp", &local); st != gofuse.OK || local.Fh == 0 {
		t.Fatalf("overlay Create under binding = %v (fh=%d), want local handle", st, local.Fh)
	}
	f.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: local.NodeId}, Fh: local.Fh})
	if _, err := localize.NewOverlay(localRoot).Lstat(boundParent + "/local.tmp"); err != nil || boundUploads.Load() != 0 {
		t.Fatalf("overlay file stat = %v, bound uploads = %d", err, boundUploads.Load())
	}

	src := gofuse.InHeader{NodeId: lookupForTest(t, f, "/src").NodeId}
	var created gofuse.CreateOut
	if st := f.Create(nil, &gofuse.CreateIn{InHeader: src, Flags: flags, Mode: 0o644}, name, &created); st != gofuse.OK || created.Fh == 0 {
		t.Fatalf("nonexclusive Create under /src = %v (fh=%d), want writable handle", st, created.Fh)
	}
	if _, ok := b.Node("/src/" + name); ok {
		t.Fatal("ordinary nonexclusive Create landed before writeback")
	}
	createdHeader := gofuse.InHeader{NodeId: created.NodeId}
	data := []byte("ordinary")
	n, st := f.Write(nil, &gofuse.WriteIn{InHeader: createdHeader, Fh: created.Fh, Size: uint32(len(data))}, data)
	if st != gofuse.OK || int(n) != len(data) {
		t.Fatalf("Write ordinary file = (%d, %v)", n, st)
	}
	if st := f.Fsync(nil, &gofuse.FsyncIn{InHeader: createdHeader, Fh: created.Fh}); st != gofuse.OK {
		t.Fatalf("Fsync ordinary file = %v", st)
	}
	f.Release(nil, &gofuse.ReleaseIn{InHeader: createdHeader, Fh: created.Fh})
	if err := rt.writeback.Drain(t.Context()); err != nil {
		t.Fatal(err)
	}
	if node, ok := b.Node("/src/" + name); !ok || string(node.Data) != string(data) {
		t.Fatalf("ordinary file contents = %q, want %q", node.Data, data)
	}

	t.Run("exclusive mount preserves read-only binding", func(t *testing.T) {
		const localFile, localDir = "exclusive-local.tmp", "exclusive-local-dir"
		localRoot := t.TempDir()
		rt, err := buildViewRuntime(MountConfig{
			MountPoint: t.TempDir(), CacheDir: t.TempDir(), Server: server.URL,
			SyncMode: "interactive", WritePolicy: "writeback", Exclusive: true, WriteCacheFreeRatio: -1,
			LocalRoot: localRoot, LocalOnlyPatterns: []string{boundParent + "/" + localFile, boundParent + "/" + localDir},
			Extensions: []string{"core", "writeback", "localize"},
		}, client.New(server.URL, apiKey), "/", "binding-exclusive-test", mountstate.SwitchBinding{}, nil, nil, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			rt.writeback.AbandonLayerForRollback()
			_ = rt.stop(context.Background())
		})
		f := rt.fs
		f.Init2(t.Context())
		if err := f.StartErr(); err != nil {
			t.Fatal(err)
		}
		h := gofuse.InHeader{NodeId: lookupForTest(t, f, boundParent).NodeId}
		// A complete directory cache makes an absent child eligible for
		// the asynchronous namespace path instead of server arbitration.
		f.Ctx.DirCache.Put(boundParent, []fs.DirEntryInfo{})
		uploads := boundUploads.Load()
		createIn := &gofuse.CreateIn{InHeader: h, Flags: syscall.O_CREAT | syscall.O_WRONLY | syscall.O_EXCL, Mode: 0o644}
		mkdirIn := &gofuse.MkdirIn{InHeader: h, Mode: 0o755}
		var file gofuse.CreateOut
		if st := f.Create(nil, createIn, "exclusive-probe", &file); st != gofuse.Status(syscall.EROFS) || file.Fh != 0 || file.NodeId != 0 {
			t.Errorf("remote O_EXCL create = %v (fh=%d node=%d), want EROFS without a handle or inode", st, file.Fh, file.NodeId)
		}
		var dir gofuse.EntryOut
		if st := f.Mkdir(nil, mkdirIn, "mkdir-probe", &dir); st != gofuse.Status(syscall.EROFS) || dir.NodeId != 0 {
			t.Errorf("remote mkdir = %v (node=%d), want EROFS without an inode", st, dir.NodeId)
		}
		if f.HandleCount() != 0 || boundUploads.Load() != uploads {
			t.Errorf("rejected operations left open handles or started uploads")
		}
		for _, name := range []string{"exclusive-probe", "mkdir-probe"} {
			if _, ok := f.inodes.GetInode(boundParent + "/" + name); ok {
				t.Errorf("rejected operation installed an inode for %s", name)
			}
		}
		if t.Failed() {
			return
		}

		if st := f.Create(nil, createIn, localFile, &file); st != gofuse.OK || file.Fh == 0 {
			t.Fatalf("local overlay O_EXCL create = %v (fh=%d)", st, file.Fh)
		}
		f.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: file.NodeId}, Fh: file.Fh})
		if st := f.Mkdir(nil, mkdirIn, localDir, &dir); st != gofuse.OK || dir.NodeId == 0 {
			t.Fatalf("local overlay mkdir = %v (node=%d)", st, dir.NodeId)
		}
		for _, name := range []string{localFile, localDir} {
			if _, err := localize.NewOverlay(localRoot).Lstat(boundParent + "/" + name); err != nil {
				t.Fatalf("missing local overlay item %s: %v", name, err)
			}
		}
		if boundUploads.Load() != uploads {
			t.Fatal("local overlay mutations reached the server")
		}
	})

	for _, remote := range []string{binding, boundParent} {
		for _, tc := range []struct {
			name            string
			deleted, rebind bool
		}{{name: "live source"}, {name: "deleted source", deleted: true}, {name: "committed rebind with no refresh", deleted: true, rebind: true}} {
			t.Run("submount "+remote+"/"+tc.name, func(t *testing.T) {
				sourceDeleted.Store(tc.deleted)
				bindingRemoved.Store(tc.rebind)
				t.Cleanup(func() {
					sourceDeleted.Store(false)
					bindingRemoved.Store(false)
				})
				rt, err := buildViewRuntime(MountConfig{
					MountPoint: t.TempDir(), CacheDir: t.TempDir(), Server: server.URL, SyncMode: "strict",
					WriteCacheFreeRatio: -1, Extensions: []string{"core", "writeback"},
				}, client.New(server.URL, apiKey), remote, "binding-submount-test", mountstate.SwitchBinding{}, nil, nil, nil, nil)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = rt.stop(context.Background()) })
				h := gofuse.InHeader{NodeId: gofuse.FUSE_ROOT_ID}
				if tc.rebind {
					var unbound gofuse.OpenOut
					if st := rt.fs.OpenDir(nil, &gofuse.OpenIn{InHeader: h}, &unbound); st != gofuse.OK || unbound.Fh == 0 {
						t.Fatalf("unbound submount OPENDIR = %v (fh=%d)", st, unbound.Fh)
					}
					rt.fs.ReleaseDir(&gofuse.ReleaseIn{InHeader: h, Fh: unbound.Fh})
					bindingRemoved.Store(false) // Server committed, local notification never arrived.
				}
				var created gofuse.CreateOut
				if st := rt.fs.Create(nil, &gofuse.CreateIn{InHeader: h, Flags: flags, Mode: 0o644}, name, &created); st != gofuse.Status(syscall.EROFS) || created.Fh != 0 || created.NodeId != 0 {
					t.Fatalf("submount Create = %v, want EROFS without inode or handle (%d/%d)", st, created.NodeId, created.Fh)
				}
				in := &gofuse.SetAttrIn{}
				in.InHeader, in.Valid, in.Uid = h, gofuse.FATTR_UID, 2000
				if st := rt.fs.SetAttr(nil, in, &gofuse.AttrOut{}); st != gofuse.Status(syscall.EROFS) {
					t.Fatalf("submount SETATTR = %v, want EROFS", st)
				}
			})
		}
	}
}
