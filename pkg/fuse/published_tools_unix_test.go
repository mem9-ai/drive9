//go:build !windows

package fuse

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/mountcontrol"
	"github.com/mem9-ai/drive9/pkg/mountstate"
)

func TestPublishedToolMountLocalSwitch(t *testing.T) {
	const l1 = "layer_01j00000000000000000000001"
	const l2 = "layer_01j00000000000000000000002"
	const mountRoot = "/deps/go"
	const bigSize = 3 << 20
	const pageSize = 512 << 10
	var l1Cold, l1Pages, l1First, batches, heads, l1Refresh, baseMkdir atomic.Int32
	var expired, unavailable, removed atomic.Bool
	var delayL1 atomic.Bool
	pageArrived, releasePage := make(chan struct{}), make(chan struct{})
	defer func() {
		select {
		case <-releasePage:
		default:
			close(releasePage)
		}
	}()
	obj := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" || r.Header.Get("If-Match") != "" || r.Header.Get("X-Drive9-Read-Context") != "" {
			t.Errorf("Drive9 selection or credentials reached object storage")
		}
		fill := byte('b')
		if strings.HasPrefix(r.URL.Path, "/"+l1+"/") {
			fill = 'a'
			if strings.HasSuffix(r.URL.Path, "/stale") && expired.CompareAndSwap(false, true) {
				w.WriteHeader(403)
				return
			}
		}
		http.ServeContent(w, r, "tool", time.Time{}, bytes.NewReader(bytes.Repeat([]byte{fill}, bigSize)))
	}))
	defer obj.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/tokens" {
			_, _ = io.WriteString(w, `{"tokens":[]}`)
			return
		}
		path := r.URL.Path
		if strings.HasPrefix(path, "/v1/layer-bindings") {
			t.Errorf("explicit view called legacy binding API: %s", r.URL)
			w.WriteHeader(500)
			return
		}
		if path == "/v1/status" {
			_, _ = io.WriteString(w, `{"tenant_id":"consumer"}`)
			return
		}
		if !strings.HasPrefix(path, "/v1/published-layers/") {
			if strings.HasPrefix(path, "/v1/fs"+mountRoot) && !removed.Load() {
				t.Errorf("tool read fell through to the workspace %s %s", r.Method, r.URL)
			}
			switch {
			case path == "/v1/fs/" && r.URL.Query().Has("list"):
				_, _ = io.WriteString(w, `{"entries":[{"name":"ordinary","mode":420,"size":1}]}`)
			case path == "/v1/fs/deps/go/small" && removed.Load():
				w.Header().Set("Content-Length", "1")
				w.Header().Set("X-Dat9-Mode", "420")
				w.Header().Set("X-Dat9-Resource-ID", "own-file")
				if r.Method != http.MethodHead {
					_, _ = io.WriteString(w, "B")
				}
			case path == "/v1/fs/business" && r.Method == http.MethodPost && r.URL.Query().Has("mkdir"):
				baseMkdir.Add(1)
				w.WriteHeader(201)
			case path == "/v1/fs/ordinary" && r.Method == http.MethodHead:
				w.Header().Set("Content-Length", "1")
				w.Header().Set("X-Dat9-Mode", "420")
			default:
				w.WriteHeader(404)
			}
			return
		}
		id, inner, _ := strings.Cut(strings.TrimPrefix(path, "/v1/published-layers/"), "/")
		if (id != l1 && id != l2) || !strings.HasPrefix(r.Header.Get("Authorization"), "Bearer consumer") ||
			r.Header.Get("X-Drive9-Read-Context") != "" {
			t.Errorf("invalid explicit published request: %s %s", r.Method, r.URL)
		}
		if id == l2 && unavailable.Load() {
			w.WriteHeader(503)
			return
		}
		relative := strings.TrimPrefix(inner, "v1/fs")
		name := strings.TrimPrefix(relative, "/")
		resource := func(name string) string { return "published_" + id + "_" + name }
		w.Header().Set("X-Drive9-Published-Layer-ID", id)
		w.Header().Set("X-Dat9-Resource-ID", resource(name))
		w.Header().Set("X-Dat9-Revision", "5")
		w.Header().Set("ETag", strconv.Quote(resource(name)))
		dir := relative == "/"
		info := func(name string, size int64) client.FileInfo {
			return client.FileInfo{Name: name, Mode: 0o644, HasMode: true, Size: size, Nlink: 1, Revision: 5, ResourceID: resource(name)}
		}
		switch {
		case r.Method == http.MethodHead && dir:
			w.Header().Set("X-Dat9-IsDir", "true")
			w.Header().Set("X-Dat9-Mode", "365")
		case r.URL.Query().Has("lookup"):
			rows := []client.FileInfo{}
			next := ""
			entry := info(name, 1)
			switch name {
			case "":
				entry = client.FileInfo{Name: "/", IsDir: true, Mode: 0o555, HasMode: true, Nlink: 2, ResourceID: resource("")}
				if r.URL.Query().Get("after") == "" {
					if id == l1 {
						l1First.Add(1)
					}
					rows, next = []client.FileInfo{info("small", 1), info("overlay", 1)}, "next"
				} else {
					if id == l1 {
						l1Pages.Add(1)
					}
					rows = []client.FileInfo{info("large", bigSize), info("missing-local", 1)}
					if id == l1 {
						marker := info("l1-only", 0)
						marker.IsDir, marker.Mode = true, 0o555
						rows = append(rows, marker)
					}
				}
			case "small", "overlay", "missing-local":
			case "large":
				entry.Size = bigSize
			case "delayed":
				if id == l1 && delayL1.CompareAndSwap(true, false) {
					close(pageArrived)
					<-releasePage
				}
				if id == l2 {
					break
				}
				fallthrough
			default:
				w.Header().Set("X-Drive9-Error-Code", "PUBLISHED_PATH_NOT_FOUND")
				w.WriteHeader(404)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"entry": entry, "entries": rows, "next": next})
		case relative == ":batch-read-small":
			batches.Add(1)
			var req struct {
				Paths []string `json:"paths"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			if len(req.Paths) != 1 || req.Paths[0] != "/small" {
				t.Errorf("unsafe or missing bulk paths: %v", req.Paths)
			}
			fill := []byte{'a'}
			if id == l2 {
				fill = []byte{'b'}
			}
			if len(req.Paths) > 0 {
				_ = json.NewEncoder(w).Encode(map[string]any{"results": []map[string]any{{"path": req.Paths[0], "status": 200, "revision": 5, "size": 1, "data": fill}}})
			}
		case relative == "/large" && r.Method == http.MethodGet:
			var start, end int64
			if _, err := fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &start, &end); err != nil {
				t.Error(err)
				w.WriteHeader(400)
				return
			}
			next := int64(0)
			if end+1-start > pageSize {
				next = start + pageSize
			}
			last := end + 1
			if next != 0 {
				last = next
			}
			if match := r.Header.Get("If-Match"); start > 0 && match != strconv.Quote(resource("large")) {
				t.Errorf("continuation has wrong If-Match: %q", match)
			}
			target := "fresh"
			if id == l1 && start >= 1<<20 {
				l1Cold.Add(1)
				if !expired.Load() {
					target = "stale"
				} else {
					l1Refresh.Add(1)
				}
			}
			w.Header().Set("X-Dat9-Content-Layout", "extent")
			w.WriteHeader(206)
			_ = json.NewEncoder(w).Encode(client.ExtentReadPlan{Size: bigSize, NextOffset: next, URLExpiresAt: time.Now().Add(time.Hour).Format(time.RFC3339), Blocks: []client.ExtentReadPlanBlock{{FileOffset: start, Length: last - start, BlockOffset: start, URL: obj.URL + "/" + id + "/" + target}}})
		case r.Method == http.MethodHead:
			heads.Add(1)
			t.Errorf("unexpected HEAD for listed file %s", r.URL)
			w.WriteHeader(404)
		default:
			t.Errorf("unexpected explicit fallback or mutation %s %s", r.Method, r.URL)
			w.WriteHeader(405)
		}
	}))
	t.Cleanup(srv.Close)

	newView := func(consumer string) (*mountView, *mountControlServer, MountConfig) {
		t.Helper()
		cfg := MountConfig{Server: srv.URL, APIKey: consumer, MountPoint: filepath.Join(t.TempDir(), "mount"), CacheDir: t.TempDir(),
			RemoteRoot: "/", PublishedTools: map[string]string{mountRoot: l1},
			CacheSize: 8 << 20, Extensions: []string{"core", "xattr", "cache", "localize"},
			LocalRoot: t.TempDir(), LocalOnlyPatterns: []string{mountRoot + "/overlay", mountRoot + "/missing-local"}}
		view, err := prepareMountView(t.Context(), cfg, client.New(srv.URL, consumer), "test-tool-"+consumer)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = view.close(context.Background()) })
		view.switcher.notifier = &viewCacheProbe{}
		ctrl, err := startMountViewControlServer(cfg.MountPoint, view.switcher)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(ctrl.Close)
		return view, ctrl, cfg
	}
	view, ctrl, cfg := newView("consumer-C")
	other, otherCtrl, _ := newView("consumer-B")
	f, cb := view.switcher.current.fs, view.switcher.adapter
	f.defaultPermissions = true
	other.switcher.current.fs.defaultPermissions = true
	query := func(server *mountControlServer, want string) {
		t.Helper()
		res, err := mountcontrol.RequestToolMounts(t.Context(), server.SocketPath(), server.mountPoint(), nil)
		if err != nil || res.ToolMounts[mountRoot] != want {
			t.Fatalf("tool map = %+v, %v", res, err)
		}
	}
	shift := func(want, expected string) error {
		_, err := mountcontrol.RequestToolMounts(t.Context(), ctrl.SocketPath(), ctrl.mountPoint(), &mountcontrol.ToolMountUpdate{Path: mountRoot, LayerID: want, ExpectedLayerID: expected})
		return err
	}
	open := func(ino uint64) gofuse.OpenOut {
		t.Helper()
		var out gofuse.OpenOut
		if st := cb.Open(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: ino}}, &out); st != gofuse.OK || out.Fh == 0 {
			t.Fatalf("open %d = %v fh=%d", ino, st, out.Fh)
		}
		t.Cleanup(func() { cb.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: ino}, Fh: out.Fh}) })
		return out
	}
	read := func(ino, fh, off uint64, length uint32) []byte {
		t.Helper()
		buf := make([]byte, length)
		r, st := cb.Read(nil, &gofuse.ReadIn{InHeader: gofuse.InHeader{NodeId: ino}, Fh: fh, Offset: off, Size: length}, buf)
		if st != gofuse.OK {
			t.Fatalf("read offset %d = %v", off, st)
		}
		data, st := r.Bytes(buf)
		r.Done()
		if st != gofuse.OK || len(data) != int(length) {
			t.Fatalf("read bytes %d %v", len(data), st)
		}
		return data
	}
	// The missing synthetic ancestor is visible, while an unrelated base path stays ordinary.
	query(ctrl, l1)
	deps := lookupForTest(t, f, "/deps")
	ordinary := lookupForTest(t, f, "/ordinary")
	if deps.Mode&syscall.S_IFMT != syscall.S_IFDIR || ordinary.Size != 1 {
		t.Fatalf("base and synthetic entries: %+v %+v", deps, ordinary)
	}
	var rootDir gofuse.OpenOut
	rootHeader := gofuse.InHeader{NodeId: 1}
	if st := cb.OpenDir(nil, &gofuse.OpenIn{InHeader: rootHeader}, &rootDir); st != gofuse.OK {
		t.Fatalf("root OPENDIR = %v", st)
	}
	rootRows := make([]byte, 4096)
	if st := cb.ReadDir(nil, &gofuse.ReadIn{InHeader: rootHeader, Fh: rootDir.Fh}, gofuse.NewDirEntryList(rootRows, 0)); st != gofuse.OK ||
		!bytes.Contains(rootRows, []byte("deps")) || !bytes.Contains(rootRows, []byte("ordinary")) {
		t.Fatalf("root READDIR %v did not merge the tool ancestor and workspace name", st)
	}
	cb.ReleaseDir(&gofuse.ReleaseIn{InHeader: rootHeader, Fh: rootDir.Fh})
	depsHeader := gofuse.InHeader{NodeId: deps.NodeId}
	var parentDir gofuse.OpenOut
	if st := cb.OpenDir(nil, &gofuse.OpenIn{InHeader: depsHeader}, &parentDir); st != gofuse.OK {
		t.Fatalf("parent OPENDIR before READDIRPLUS = %v", st)
	}
	if st := cb.ReadDirPlus(nil, &gofuse.ReadIn{InHeader: depsHeader, Fh: parentDir.Fh}, gofuse.NewDirEntryList(make([]byte, 4096), 0)); st != gofuse.OK {
		t.Fatalf("parent READDIRPLUS = %v", st)
	}
	cb.ReleaseDir(&gofuse.ReleaseIn{InHeader: depsHeader, Fh: parentDir.Fh})
	projected, _ := f.inodes.GetInode(mountRoot)
	entry, ok := f.inodes.GetEntry(projected)
	if !ok || !entry.ProjectedDir || entry.ResourceID != "" {
		t.Fatalf("expected synthetic mount root from READDIRPLUS, got %+v", entry)
	}
	head := gofuse.InHeader{NodeId: projected}
	var dir gofuse.OpenOut
	if st := cb.OpenDir(nil, &gofuse.OpenIn{InHeader: head}, &dir); st != gofuse.OK {
		t.Fatalf("open directory: %v", st)
	}
	defer cb.ReleaseDir(&gofuse.ReleaseIn{InHeader: head, Fh: dir.Fh})
	var small gofuse.EntryOut
	if st := cb.Lookup(nil, &head, "small", &small); st != gofuse.OK {
		t.Fatalf("lookup projected directory's child = %v", st)
	}
	smallFD := open(small.NodeId)
	checkToolCallbacks := func(detached bool) {
		t.Helper()
		// Observe the consumer chain itself. A no-op at Core can otherwise hide
		// an earlier wait on the workspace's asynchronous namespace.
		workspace := f.chain
		var calls []string
		gate := fs.HandlerFunc(func(ctx context.Context, op *fs.Op, next fs.Next) (fs.Result, error) {
			calls = append(calls, fmt.Sprintf("%v %q", op.Kind, op.Path))
			return next(ctx, op)
		})
		wrapped, err := fs.NewChain(append([]fs.Handler{gate}, workspace.Handlers()...)...)
		if err != nil {
			t.Fatal(err)
		}
		f.chain = wrapped
		defer func() { f.chain = workspace }()
		if st := cb.FsyncDir(nil, &gofuse.FsyncIn{InHeader: head, Fh: dir.Fh}); st != gofuse.OK {
			t.Errorf("directory sync: %v", st)
		}
		h := gofuse.InHeader{NodeId: small.NodeId}
		for _, fh := range []uint64{smallFD.Fh, 0} {
			if st := cb.Flush(nil, &gofuse.FlushIn{InHeader: h, Fh: fh}); st != gofuse.OK {
				t.Errorf("flush: %v", st)
			}
			if st := cb.Fsync(nil, &gofuse.FsyncIn{InHeader: h, Fh: fh}); st != gofuse.OK {
				t.Errorf("sync: %v", st)
			}
		}
		cb.Release(nil, &gofuse.ReleaseIn{InHeader: h})
		for _, whence := range []uint32{3, 4} { // SEEK_DATA, SEEK_HOLE
			if st := cb.Lseek(nil, &gofuse.LseekIn{InHeader: h, Fh: smallFD.Fh, Whence: whence}, &gofuse.LseekOut{}); st != gofuse.ENOSYS {
				t.Errorf("seek: %v", st)
			}
		}
		if !detached {
			if _, st := f.dispatch(t.Context(), &fs.Op{Kind: fs.OpFsync, Path: mountRoot + "/missing-local"}); st != gofuse.ENOENT {
				t.Errorf("missing overlay directory sync: %v", st)
			}
			if _, err := f.dispatchErr(t.Context(), &fs.Op{Kind: fs.OpLseek, Path: mountRoot + "/small"}); !errors.Is(err, fs.ErrUnsupported) {
				t.Errorf("unsupported operation: %v", err)
			}
		}
		if len(calls) != 0 {
			t.Errorf("workspace callbacks for published paths (detached=%t): %v", detached, calls)
		}
		calls = nil
		if st := cb.FsyncDir(nil, &gofuse.FsyncIn{InHeader: rootHeader}); st != gofuse.OK || len(calls) != 1 {
			t.Fatalf("ordinary root sync %v, calls %v", st, calls)
		}
	}
	checkToolCallbacks(false)
	if got := read(small.NodeId, smallFD.Fh, 0, 1); string(got) != "a" {
		t.Fatalf("small L1 = %q", got)
	}
	if l1First.Load() != 1 || l1Pages.Load() != 1 || batches.Load() != 1 || heads.Load() != 0 {
		t.Fatalf("combined first=%d continuation=%d batch=%d HEAD=%d", l1First.Load(), l1Pages.Load(), batches.Load(), heads.Load())
	}
	tag := "user.stage2"
	protected := gofuse.InHeader{NodeId: small.NodeId}
	if st := cb.SetXAttr(nil, &gofuse.SetXAttrIn{InHeader: protected}, tag, []byte("forbidden")); st != gofuse.Status(syscall.EROFS) {
		t.Errorf("published xattr write = %v, want EROFS", st)
	}
	if st := cb.RemoveXAttr(nil, &protected, tag); st != gofuse.Status(syscall.EROFS) {
		t.Errorf("published xattr remove = %v, want EROFS", st)
	}
	var child gofuse.EntryOut
	mkdir := &gofuse.MkdirIn{InHeader: gofuse.InHeader{NodeId: 1}, Mode: 0o755}
	if st := cb.Mkdir(nil, mkdir, "business", &child); st != gofuse.OK || baseMkdir.Load() != 1 {
		t.Fatalf("ordinary mkdir %v, requests %d", st, baseMkdir.Load())
	}
	mkdir.NodeId = head.NodeId
	if st := cb.Mkdir(nil, mkdir, "new-dir", &child); st != gofuse.Status(syscall.EROFS) {
		t.Fatalf("published mkdir = %v", st)
	}
	if st := cb.Rmdir(nil, &gofuse.InHeader{NodeId: 1}, "deps"); st != gofuse.Status(syscall.EROFS) {
		t.Fatalf("rmdir tool ancestor = %v", st)
	}
	if st := cb.Rename(nil, &gofuse.RenameIn{InHeader: gofuse.InHeader{NodeId: 1}, Newdir: 1}, "deps", "moved-deps"); st != gofuse.Status(syscall.EROFS) {
		t.Fatalf("rename tool ancestor = %v", st)
	}
	var chmod gofuse.SetAttrIn
	chmod.NodeId, chmod.Valid, chmod.Mode = small.NodeId, gofuse.FATTR_MODE, 0
	if st := cb.SetAttr(nil, &chmod, &gofuse.AttrOut{}); st != gofuse.Status(syscall.EROFS) {
		t.Fatalf("published chmod = %v", st)
	}
	if st := cb.Lookup(nil, &head, "missing-local", &child); st != gofuse.ENOENT {
		t.Fatalf("claimed missing = %v", st)
	}
	var file gofuse.CreateOut
	create := &gofuse.CreateIn{InHeader: head, Flags: syscall.O_WRONLY | syscall.O_CREAT | syscall.O_EXCL, Mode: 0o644}
	if st := cb.Create(nil, create, "new", &file); st != gofuse.Status(syscall.EROFS) || file.Fh != 0 {
		t.Fatalf("remote CREATE %v fh=%d", st, file.Fh)
	}
	if st := cb.Create(nil, create, "overlay", &file); st != gofuse.OK {
		t.Fatalf("local overlay CREATE %v", st)
	}
	if n, st := cb.Write(nil, &gofuse.WriteIn{InHeader: gofuse.InHeader{NodeId: file.NodeId}, Fh: file.Fh, Size: 1}, []byte{'x'}); n != 1 || st != gofuse.OK {
		t.Fatalf("overlay write %d %v", n, st)
	}
	cb.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: file.NodeId}, Fh: file.Fh})
	local := lookupForTest(t, f, mountRoot+"/overlay")
	if got := read(local.NodeId, open(local.NodeId).Fh, 0, 1); string(got) != "x" {
		t.Fatalf("overlay = %q", got)
	}
	// A new enumeration must merge the local replacement, omit its missing
	// local-only sibling and still show the unclaimed remote file.
	for _, plus := range []bool{false, true} {
		var listing gofuse.OpenOut
		if st := cb.OpenDir(nil, &gofuse.OpenIn{InHeader: head}, &listing); st != gofuse.OK {
			t.Fatalf("reopen overlay listing: %v", st)
		}
		buf := make([]byte, 8192)
		enumerate := cb.ReadDir
		if plus {
			enumerate = cb.ReadDirPlus
		}
		st := enumerate(nil, &gofuse.ReadIn{InHeader: head, Fh: listing.Fh}, gofuse.NewDirEntryList(buf, 0))
		cb.ReleaseDir(&gofuse.ReleaseIn{InHeader: head, Fh: listing.Fh})
		if st != gofuse.OK || bytes.Contains(buf, []byte("missing-local")) ||
			bytes.Count(buf, []byte("overlay")) != 1 || !bytes.Contains(buf, []byte("small")) {
			t.Fatalf("READDIR plus=%t status=%v overlay or missing-local misrouted", plus, st)
		}
	}
	for _, ino := range []uint64{local.NodeId, ordinary.NodeId} {
		h := gofuse.InHeader{NodeId: ino}
		if st := cb.SetXAttr(nil, &gofuse.SetXAttrIn{InHeader: h}, tag, []byte("local")); st != gofuse.OK {
			t.Fatalf("writable xattr on inode %d = %v", ino, st)
		}
		buf := make([]byte, 64)
		if n, st := cb.GetXAttr(nil, &h, tag, buf); st != gofuse.OK || string(buf[:n]) != "local" {
			t.Fatalf("read writable xattr on inode %d = %v, %q", ino, st, buf[:n])
		}
		if n, st := cb.ListXAttr(nil, &h, buf); st != gofuse.OK || !bytes.Contains(buf[:n], []byte(tag)) {
			t.Fatalf("list writable xattr on inode %d = %v, %q", ino, st, buf[:n])
		}
		if st := cb.RemoveXAttr(nil, &h, tag); st != gofuse.OK {
			t.Fatalf("remove writable xattr on inode %d = %v", ino, st)
		}
	}
	chmod.NodeId, chmod.Mode = local.NodeId, 0o600
	if st := cb.SetAttr(nil, &chmod, &gofuse.AttrOut{}); st != gofuse.OK {
		t.Fatalf("local overlay chmod = %v", st)
	}
	var businessWriter gofuse.OpenOut
	if st := cb.Open(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: ordinary.NodeId}, Flags: syscall.O_WRONLY}, &businessWriter); st != gofuse.OK {
		t.Fatalf("ordinary write open = %v", st)
	}
	_, err := mountcontrol.RequestToolMounts(t.Context(), ctrl.SocketPath(), ctrl.mountPoint(), &mountcontrol.ToolMountUpdate{Path: "/ordinary", LayerID: l1})
	if err == nil || !strings.Contains(err.Error(), "resource busy") {
		t.Fatalf("first projection over an open writer = %v", err)
	}
	cb.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: ordinary.NodeId}, Fh: businessWriter.Fh})
	big := lookupForTest(t, f, mountRoot+"/large")
	old := open(big.NodeId)
	if st := cb.Unlink(nil, &head, "large"); st != gofuse.Status(syscall.EROFS) {
		t.Fatalf("unlink open published file = %v", st)
	}

	unavailable.Store(true)
	if err := shift(l2, l1); err == nil {
		t.Fatal("unavailable L2 committed")
	}
	unavailable.Store(false)
	if err := shift(l2, ""); err == nil {
		t.Fatal("wrong expectation accepted")
	}
	view.switcher.notifier = &retryBindingNotifier{fail: true}
	if err := shift(l2, l1); err == nil {
		t.Fatal("notification failure committed")
	}
	view.switcher.notifier = &viewCacheProbe{}
	scope := view.switcher.toolScopeKey
	view.switcher.toolScopeKey = ""
	if err := shift(l2, l1); err == nil {
		t.Fatal("persistence failure committed")
	}
	view.switcher.toolScopeKey = scope
	query(ctrl, l1)

	// Advance the directory observation so this name needs a fresh wire lookup.
	f.epoch.NextEpoch(mountRoot)
	delayL1.Store(true)
	lookupDone := make(chan gofuse.Status, 1)
	go func() { var out gofuse.EntryOut; lookupDone <- cb.Lookup(nil, &head, "delayed", &out) }()
	select {
	case <-pageArrived:
	case <-time.After(5 * time.Second):
		t.Fatal("L1 lookup did not arrive")
	}
	// Drop the socket without reading the successful reply. The admitted
	// operation finishes first and its L1 negative dentry must be removed.
	conn, err := net.Dial("unix", ctrl.SocketPath())
	if err != nil {
		t.Fatal(err)
	}
	if err := json.NewEncoder(conn).Encode(mountcontrol.DrainRequest{Op: "ping"}); err != nil {
		t.Fatal(err)
	}
	var pong mountcontrol.StatusResponse
	if err := json.NewDecoder(conn).Decode(&pong); err != nil || !pong.OK || pong.Recovering || pong.MountPoint != ctrl.mountPoint() {
		t.Fatalf("unexpected negotiation: %+v, %v", pong, err)
	}
	if err := json.NewEncoder(conn).Encode(mountcontrol.DrainRequest{Op: "tool-mounts", ToolMount: &mountcontrol.ToolMountUpdate{Path: mountRoot, LayerID: l2, ExpectedLayerID: l1}}); err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
	for deadline := time.Now().Add(5 * time.Second); ; {
		cb.admission.mu.Lock()
		paused := cb.admission.paused != nil
		cb.admission.mu.Unlock()
		if paused {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("control update did not pause admission")
		}
		time.Sleep(time.Millisecond)
	}
	close(releasePage)
	if st := <-lookupDone; st != gofuse.ENOENT {
		t.Fatalf("held L1 missing = %v", st)
	}
	query(ctrl, l2)
	if err := shift(l2, l1); err != nil {
		t.Fatalf("replay after lost ack = %v", err)
	}
	query(otherCtrl, l1)
	otherFile := lookupForTest(t, other.switcher.current.fs, mountRoot+"/large")
	if identity, ok := other.switcher.current.fs.inodes.GetEntry(otherFile.NodeId); !ok || !strings.Contains(identity.ResourceID, l1) {
		t.Fatalf("consumer B lookup lost its original layer: %+v", identity)
	}
	if _, err := mountstate.ReadToolMounts(scope); err != nil {
		t.Fatal(err)
	}
	fresh := lookupForTest(t, f, mountRoot+"/large")
	oldRows := make([]byte, 4096)
	if st := cb.ReadDirPlus(nil, &gofuse.ReadIn{InHeader: head, Fh: dir.Fh}, gofuse.NewDirEntryList(oldRows, 0)); st != gofuse.OK ||
		!bytes.Contains(oldRows, []byte("l1-only")) {
		t.Fatalf("old directory snapshot = %v", st)
	}
	if mapped, _ := f.inodes.GetInode(mountRoot + "/large"); mapped != fresh.NodeId {
		t.Fatalf("old READDIRPLUS replaced the L2 path mapping with %d", mapped)
	}
	if big.NodeId == fresh.NodeId {
		t.Fatal("release versions share a live inode")
	}
	_ = lookupForTest(t, f, mountRoot+"/delayed")
	if got := read(fresh.NodeId, open(fresh.NodeId).Fh, 1<<20, 128); !bytes.Equal(got, bytes.Repeat([]byte{'b'}, 128)) {
		t.Fatalf("new fd = %.16q", got)
	}
	if got := read(big.NodeId, old.Fh, 1<<20, 1<<20); !bytes.Equal(got, bytes.Repeat([]byte{'a'}, 1<<20)) {
		t.Fatalf("old fd = %.16q", got)
	}
	if l1Cold.Load() < 3 || l1Refresh.Load() < 2 || !expired.Load() {
		t.Fatalf("L1 cold plans=%d refreshed/continued=%d expired=%t", l1Cold.Load(), l1Refresh.Load(), expired.Load())
	}

	cfg.PublishedTools = nil // A supervisor restart need not replay seed flags.
	replica, err := prepareMountView(t.Context(), cfg, client.New(srv.URL, "consumer-C"), "restart-C")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = replica.close(context.Background()) }()
	if tool, _, _ := replica.switcher.current.fs.toolScope(mountRoot); tool.layer != l2 {
		t.Fatalf("restart selected %s", tool.layer)
	}
	if err := shift("", l2); err != nil {
		t.Fatal(err)
	}
	query(ctrl, "")
	checkToolCallbacks(true)
	if got := read(small.NodeId, smallFD.Fh, 0, 1); string(got) != "a" {
		t.Fatal("old published handle changed after unbind")
	}
	unbound, err := prepareMountView(t.Context(), cfg, client.New(srv.URL, "consumer-C"), "restart-unbound")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = unbound.close(context.Background()) }()
	if got, err := unbound.switcher.toolMounts(t.Context(), nil); err != nil || len(got) != 0 {
		t.Fatalf("restart after unbind = %v, %v", got, err)
	}
	removed.Store(true)
	res, err := f.dispatchErr(t.Context(), &fs.Op{Kind: fs.OpGetAttr, Path: mountRoot + "/small"})
	if err != nil || res.Attr == nil || res.Attr.ResourceID != "own-file" {
		t.Fatalf("after unbind %v %v", res, err)
	}
}
