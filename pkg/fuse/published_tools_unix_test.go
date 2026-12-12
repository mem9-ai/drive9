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
	if got := read(small.NodeId, open(small.NodeId).Fh, 0, 1); string(got) != "a" {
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

const toolFixtureLayer = "layer_01j00000000000000000000001"

func newEmptyToolMount(t *testing.T) *mountView {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
		if r.Method == http.MethodHead && r.URL.Path == "/v1/published-layers/"+toolFixtureLayer+"/v1/fs/" {
			w.Header().Set("X-Drive9-Published-Layer-ID", toolFixtureLayer)
			w.Header().Set("X-Dat9-IsDir", "true")
			w.Header().Set("X-Dat9-Resource-ID", "published_root")
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(srv.Close)
	cfg := MountConfig{Server: srv.URL, APIKey: "fixture", MountPoint: filepath.Join(t.TempDir(), "mount"),
		RemoteRoot: "/", CacheDir: t.TempDir(), PublishedTools: map[string]string{}, Extensions: []string{"core", "xattr", "extent"}}
	view, err := prepareMountView(t.Context(), cfg, client.New(srv.URL, cfg.APIKey), "extent-review")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = view.close(context.Background()) })
	view.switcher.notifier = &viewCacheProbe{}
	return view
}

func TestPublishedToolMountRefusesUncommittedExtent(t *testing.T) {
	layer := toolFixtureLayer
	view := newEmptyToolMount(t)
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
	if before, err := view.switcher.toolMounts(t.Context(), &mountcontrol.ToolMountUpdate{Path: "/unfinished", LayerID: layer}); !errors.Is(err, syscall.EBUSY) {
		t.Errorf("bound over failed extent commit: %v, %v", before, err)
	}
	const sibling = "/unfinished-sibling"
	if got, err := view.switcher.toolMounts(t.Context(), &mountcontrol.ToolMountUpdate{Path: sibling, LayerID: layer}); err != nil || got[sibling] != layer || got["/unfinished"] != "" {
		t.Fatalf("first bind outside extent path: %v, %v", got, err)
	}
}

// Signal the first blocking wait after the notifier has admitted cleanup.
// This distinguishes a parked bind from one that already returned EBUSY.
type toolBindWaitContext struct {
	context.Context
	armed   atomic.Bool
	waiting chan struct{}
}

func (c *toolBindWaitContext) Done() <-chan struct{} {
	if c.armed.Swap(false) {
		close(c.waiting)
	}
	return c.Context.Done()
}

func TestPublishedToolMountChecksCleanupAtCommit(t *testing.T) {
	for _, tc := range []string{"forget", "release", "pending", "cancel"} {
		t.Run(tc, func(t *testing.T) {
			const root = "/slot"
			req := &mountcontrol.ToolMountUpdate{Path: root, LayerID: toolFixtureLayer}
			var view *mountView
			var markPending func()
			var roots atomic.Int32
			if tc == "pending" {
				view = newEmptyToolMount(t)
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
				const prefix = "/v1/published-layers/" + toolFixtureLayer + "/v1/fs/"
				view = toolWorkspace(t, b, map[string]string{}, nil, func(w http.ResponseWriter, r *http.Request) bool {
					if r.Method == http.MethodHead && r.URL.Path == prefix {
						roots.Add(1)
						return false
					}
					if r.URL.Path != prefix && r.URL.Path != prefix+"VERSION" {
						return false
					}
					w.Header().Set("X-Drive9-Published-Layer-ID", toolFixtureLayer)
					entry := client.FileInfo{Name: "VERSION", ResourceID: "published_version", Mode: 0o444, HasMode: true, Size: 2, Revision: 1}
					if r.URL.Path == prefix {
						entry = client.FileInfo{Name: "/", ResourceID: "published_root", IsDir: true, Mode: 0o555, HasMode: true}
					}
					if r.URL.Query().Has("lookup") {
						_ = json.NewEncoder(w).Encode(map[string]any{"entry": entry, "entries": []client.FileInfo{}})
					} else {
						w.Header().Set("X-Dat9-Resource-ID", entry.ResourceID)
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
			if tc != "pending" {
				old = lookupForTest(t, f, root+"/VERSION").NodeId
				openReadRelease(t, f, old, []byte("B0"))
				if tc == "release" {
					if st := cb.Open(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: old}}, &fd); st != gofuse.OK {
						t.Fatal(st)
					}
				}
			}
			bounded, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			ctx := &toolBindWaitContext{Context: bounded, waiting: make(chan struct{})}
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
			go func() { _, err := sw.toolMounts(ctx, req); reply <- err }()
			awaitUnlinkTest(t, notify)
			done := make(chan struct{})
			var finish func()
			switch tc {
			case "forget":
				// Hold FORGET after it drops the last lookup, before it leaves admission.
				f.unicodeSpellingsMu.Lock()
				finish = sync.OnceFunc(f.unicodeSpellingsMu.Unlock)
				defer finish()
				go func() { cb.Forget(old, 1); close(done) }()
				waitFor(t, 2*time.Second, func() bool { return f.inodes.LookupCount(old) == 0 })
			case "release":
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
				got, err := mountstate.ReadToolMounts(sw.toolScopeKey)
				if err != nil || len(got) != 0 || len(*f.tools.Load()) != 0 {
					t.Fatalf("premature commit: disk=%v memory=%v err=%v", got, *f.tools.Load(), err)
				}
			}
			checkEmpty()
			if tc != "pending" {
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
				if _, err := sw.toolMounts(t.Context(), req); err != nil {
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
			if saved, err := mountstate.ReadToolMounts(sw.toolScopeKey); err != nil || saved[root] != toolFixtureLayer {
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

func TestPublishedToolMountHidesWorkspaceXattrs(t *testing.T) {
	view := newEmptyToolMount(t)
	f, cb := view.switcher.current.fs, view.switcher.adapter
	const path, name, value = "/slot", "user.workspace", "workspace-value"
	old := lookupForTest(t, f, path)
	h := gofuse.InHeader{NodeId: old.NodeId}
	if st := cb.SetXAttr(nil, &gofuse.SetXAttrIn{InHeader: h}, name, []byte(value)); st != gofuse.OK {
		t.Fatal(st)
	}
	if _, err := view.switcher.toolMounts(t.Context(), &mountcontrol.ToolMountUpdate{Path: path, LayerID: toolFixtureLayer}); err != nil {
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
	if _, err := view.switcher.toolMounts(t.Context(), &mountcontrol.ToolMountUpdate{Path: path, ExpectedLayerID: toolFixtureLayer}); err != nil {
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

const secondToolLayer = "layer_01j00000000000000000000002"

func toolWorkspace(t *testing.T, backend *testbackend.Backend, seeds map[string]string, local []string, intercept func(http.ResponseWriter, *http.Request) bool) *mountView {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if intercept != nil && intercept(w, r) {
			return
		}
		if strings.HasPrefix(r.URL.Path, "/v1/layer-bindings") {
			t.Errorf("unexpected binding API: %s", r.URL)
		}
		if rest, ok := strings.CutPrefix(r.URL.Path, "/v1/published-layers/"); ok {
			layer, inner, _ := strings.Cut(rest, "/")
			if r.Method == http.MethodHead && inner == "v1/fs/" {
				w.Header().Set("X-Drive9-Published-Layer-ID", layer)
				w.Header().Set("X-Dat9-Resource-ID", "published_"+layer+"_root")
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
		CacheDir: t.TempDir(), PublishedTools: seeds, Extensions: []string{"core", "writeback", "xattr", "localize", "cache"},
		Profile: "coding-agent", LocalRoot: t.TempDir(), LocalOnlyPatterns: local, CacheSize: 8 << 20,
		WriteCacheFreeRatio: -1, WritePolicy: "writeback", SyncMode: "interactive"}
	view, err := prepareMountView(t.Context(), cfg, client.New(srv.URL, cfg.APIKey), "tool-boundaries")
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

func TestPublishedToolFirstBindWithWorkspaceReader(t *testing.T) {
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
			view := toolWorkspace(t, b, map[string]string{}, nil, nil)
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
			req := &mountcontrol.ToolMountUpdate{Path: tc.target, LayerID: toolFixtureLayer}
			_, err := view.switcher.toolMounts(t.Context(), req)
			if tc.unlink || tc.writer {
				if !errors.Is(err, syscall.EBUSY) {
					t.Fatalf("bind unresolved workspace state: %v", err)
				}
				if saved, err := mountstate.ReadToolMounts(view.switcher.toolScopeKey); err != nil || len(saved) != 0 {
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
				if _, err := view.switcher.toolMounts(t.Context(), req); err != nil {
					t.Fatal(err)
				}
				if got := lookupForTest(t, f, "/deps"); got.Mode&syscall.S_IFMT != syscall.S_IFDIR {
					t.Fatalf("unavailable projected ancestor: %o", got.Mode)
				}
			}
		})
	}
}

func TestPublishedToolSyntheticAncestorXattrs(t *testing.T) {
	b := testbackend.NewBackend()
	b.Seed("/slot", []byte("B"))
	b.SeedDir("/real", 0o755)
	view := toolWorkspace(t, b, map[string]string{}, nil, nil)
	cb, f := view.switcher.adapter, view.switcher.current.fs
	const name = "user.base"
	for _, path := range []string{"/slot", "/real"} {
		h := gofuse.InHeader{NodeId: lookupForTest(t, f, path).NodeId}
		if st := cb.SetXAttr(nil, &gofuse.SetXAttrIn{InHeader: h}, name, []byte("B")); st != gofuse.OK {
			t.Fatal(st)
		}
		root := path + "/tool"
		if _, err := view.switcher.toolMounts(t.Context(), &mountcontrol.ToolMountUpdate{Path: root, LayerID: toolFixtureLayer}); err != nil {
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
		if _, err := view.switcher.toolMounts(t.Context(), &mountcontrol.ToolMountUpdate{Path: root, ExpectedLayerID: toolFixtureLayer}); err != nil {
			t.Fatal(err)
		}
		h.NodeId = lookupForTest(t, f, path).NodeId
		if n, st := cb.GetXAttr(nil, &h, name, buf); st != gofuse.OK || string(buf[:n]) != "B" {
			t.Fatalf("attribute after unbind = %v %q", st, buf[:n])
		}
	}
}

func TestPublishedToolOverlayOwnsTopology(t *testing.T) {
	for _, path := range []string{"/local", "/local/tool"} {
		t.Run(path, func(t *testing.T) {
			b := testbackend.NewBackend()
			view := toolWorkspace(t, b, map[string]string{path: toolFixtureLayer}, []string{"/local", "/moved"}, nil)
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

func TestPublishedToolSwitchScopesAdmission(t *testing.T) {
	const siblingLayer = "layer_01j00000000000000000000003"
	workspace := testbackend.NewBackend()
	workspace.SeedDir("/src", 0o755)
	workspace.Seed("/src/out", []byte("base"))
	workspace.Seed("/src/slow", []byte("slow"))
	arrived, resume := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(resume) })
	var slow atomic.Bool
	var siblingRequests atomic.Int32
	view := toolWorkspace(t, workspace, map[string]string{"/deps/go": toolFixtureLayer, "/deps/rust": siblingLayer}, nil,
		func(w http.ResponseWriter, r *http.Request) bool {
			if r.URL.Path == "/v1/fs/src/slow" && slow.CompareAndSwap(true, false) {
				close(arrived)
				<-resume
			}
			rest, ok := strings.CutPrefix(r.URL.Path, "/v1/published-layers/")
			if !ok {
				return false
			}
			id, inner, _ := strings.Cut(rest, "/")
			if id == siblingLayer {
				siblingRequests.Add(1)
			}
			if r.Method == http.MethodHead && inner == "v1/fs/" {
				return false
			}
			resource := "published_" + id
			w.Header().Set("X-Drive9-Published-Layer-ID", id)
			w.Header().Set("X-Dat9-Resource-ID", resource)
			w.Header().Set("ETag", strconv.Quote(resource))
			if r.URL.Query().Has("lookup") {
				entry := client.FileInfo{Name: "bin", HasMode: true, Mode: 0o444, Size: 1, Revision: 1, Nlink: 1, ResourceID: resource}
				if inner == "v1/fs/" {
					entry = client.FileInfo{Name: "/", IsDir: true, HasMode: true, Mode: 0o555, ResourceID: resource + "_dir"}
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"entry": entry, "entries": []client.FileInfo{}})
				return true
			}
			if inner != "v1/fs/bin" || r.Method != http.MethodGet {
				t.Errorf("unexpected tool request %s %s", r.Method, r.URL)
				w.WriteHeader(500)
				return true
			}
			http.ServeContent(w, r, "bin", time.Time{}, strings.NewReader(id[len(id)-1:]))
			return true
		})
	defer unblock()
	cb, f := view.switcher.adapter, view.switcher.current.fs
	goFile := lookupForTest(t, f, "/deps/go/bin")
	rust := lookupForTest(t, f, "/deps/rust/bin")
	src := lookupForTest(t, f, "/src")
	out := lookupForTest(t, f, "/src/out")
	open := func(ino uint64, flags uint32) uint64 {
		t.Helper()
		header := gofuse.InHeader{NodeId: ino}
		var opened gofuse.OpenOut
		if st := cb.Open(nil, &gofuse.OpenIn{InHeader: header, Flags: flags}, &opened); st != gofuse.OK {
			t.Fatalf("OPEN inode %d = %v", ino, st)
		}
		t.Cleanup(func() { cb.Release(nil, &gofuse.ReleaseIn{InHeader: header, Fh: opened.Fh}) })
		return opened.Fh
	}
	read := func(ino, fh uint64, want string) {
		t.Helper()
		buf := make([]byte, 1)
		data, st := cb.Read(nil, &gofuse.ReadIn{InHeader: gofuse.InHeader{NodeId: ino}, Fh: fh, Size: 1}, buf)
		if st != gofuse.OK {
			t.Fatalf("READ %d = %v", ino, st)
		}
		defer data.Done()
		got, st := data.Bytes(buf)
		if st != gofuse.OK || string(got) != want {
			t.Fatalf("read inode %d = %q, %v", ino, got, st)
		}
	}
	old := open(goFile.NodeId, syscall.O_RDONLY)
	read(rust.NodeId, open(rust.NodeId, syscall.O_RDONLY), "3")
	warmCount := siblingRequests.Load()
	slow.Store(true)
	slowDone := make(chan gofuse.Status, 1)
	go func() { slowDone <- cb.Lookup(nil, &gofuse.InHeader{NodeId: src.NodeId}, "slow", &gofuse.EntryOut{}) }()
	select {
	case <-arrived:
	case <-time.After(5 * time.Second):
		t.Fatal("unrelated lookup did not reach the server")
	}
	notifying, release := make(chan struct{}), make(chan struct{})
	unpause := sync.OnceFunc(func() { close(release) })
	defer unpause()
	hold := sync.OnceFunc(func() { close(notifying); <-release })
	view.switcher.notifier = &viewCacheProbe{inode: func(ino uint64) gofuse.Status {
		if ino == rust.NodeId || ino == src.NodeId || ino == out.NodeId {
			t.Errorf("unrelated inode %d invalidated", ino)
		}
		hold()
		return gofuse.OK
	}}
	switched := make(chan error, 1)
	go func() {
		_, err := view.switcher.toolMounts(t.Context(), &mountcontrol.ToolMountUpdate{Path: "/deps/go", LayerID: secondToolLayer, ExpectedLayerID: toolFixtureLayer})
		switched <- err
	}()
	select {
	case <-notifying:
	case err := <-switched:
		t.Fatalf("switch never invalidated: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("switch waited for unrelated I/O")
	}
	if st := cb.Open(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: goFile.NodeId}}, &gofuse.OpenOut{}); st != gofuse.EAGAIN {
		t.Fatalf("target admission during switch: %v", st)
	}
	read(goFile.NodeId, old, "1")
	parent := uint64(1)
	for _, name := range []string{"deps", "rust", "bin"} {
		var child gofuse.EntryOut
		if st := cb.Lookup(nil, &gofuse.InHeader{NodeId: parent}, name, &child); st != gofuse.OK {
			t.Fatalf("sibling traversal blocked at %q: %v", name, st)
		}
		parent = child.NodeId
	}
	read(parent, open(parent, syscall.O_RDONLY), "3")
	writer := open(out.NodeId, syscall.O_WRONLY)
	if n, st := cb.Write(nil, &gofuse.WriteIn{InHeader: gofuse.InHeader{NodeId: out.NodeId}, Fh: writer, Size: 4}, []byte("live")); n != 4 || st != gofuse.OK {
		t.Fatalf("workspace write during switch = %d, %v", n, st)
	}
	unpause()
	select {
	case err := <-switched:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("switch blocked behind unrelated lookup")
	}
	unblock()
	if st := <-slowDone; st != gofuse.OK {
		t.Fatalf("unrelated lookup = %v", st)
	}
	fresh := lookupForTest(t, f, "/deps/go/bin")
	read(fresh.NodeId, open(fresh.NodeId, syscall.O_RDONLY), "2")
	read(goFile.NodeId, old, "1")
	sibling := lookupForTest(t, f, "/deps/rust/bin")
	read(sibling.NodeId, open(sibling.NodeId, syscall.O_RDONLY), "3")
	if n := siblingRequests.Load() - warmCount; n != 0 || sibling.NodeId != rust.NodeId {
		t.Fatalf("sibling cache lost: requests=%d inode=%d want %d", n, sibling.NodeId, rust.NodeId)
	}
	if st := cb.Fsync(nil, &gofuse.FsyncIn{InHeader: gofuse.InHeader{NodeId: out.NodeId}, Fh: writer}); st != gofuse.OK {
		t.Fatal(st)
	}
	// Interactive fsync commits to staging. Drain before inspecting the backing disk.
	if err := view.switcher.current.writeback.Drain(t.Context()); err != nil {
		t.Fatal(err)
	}
	if node, ok := workspace.Node("/src/out"); !ok || string(node.Data) != "live" {
		t.Fatalf("business write lost: %q", node.Data)
	}
}

// These tests pause an open on a child while renaming /src to /deps/go.
// A random stripe collision would serialize the two operations in the fixture.
func toolRenameChild(f *FS, dir, name string) string {
	for f.openNameLock(dir+"/"+name) == f.openNameLock("/src") || f.openNameLock(dir+"/"+name) == f.openNameLock("/deps/go") {
		name += "x"
	}
	return name
}

func TestPublishedToolOpenRechecksRenamedParent(t *testing.T) {
	b := testbackend.NewBackend()
	b.SeedDir("/src", 0o755)
	b.SeedDir("/deps", 0o755)
	v := toolWorkspace(t, b, map[string]string{}, nil, nil)
	cb, f := v.switcher.adapter, v.switcher.current.fs
	oldName := toolRenameChild(f, "/src", "file")
	newName := toolRenameChild(f, "/src", "new")
	oldPath, newPath := "/src/"+oldName, "/src/"+newName
	b.Seed(oldPath, []byte("B"))
	file := lookupForTest(t, f, oldPath)
	src := lookupForTest(t, f, "/src")
	deps := lookupForTest(t, f, "/deps")
	// Only the child's name locks are held. Its parent can move while OPEN waits.
	unlock := sync.OnceFunc(f.lockOpenNamePair(oldPath, newPath))
	defer unlock()
	var out gofuse.OpenOut
	var created gofuse.CreateOut
	createDone := make(chan gofuse.Status, 1)
	go func() {
		createDone <- cb.Create(nil, &gofuse.CreateIn{InHeader: gofuse.InHeader{NodeId: src.NodeId},
			Flags: syscall.O_CREAT | syscall.O_WRONLY | syscall.O_TRUNC, Mode: 0o644}, newName, &created)
	}()
	openDone := make(chan gofuse.Status, 1)
	go func() {
		openDone <- cb.Open(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: file.NodeId}, Flags: syscall.O_WRONLY}, &out)
	}()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	waitFor(t, 5*time.Second, func() bool {
		cb.admission.mu.Lock()
		defer cb.admission.mu.Unlock()
		return cb.admission.byPath[viewPath{path: oldPath}] > 0 && cb.admission.byPath[viewPath{path: newPath, mutation: true}] > 0
	})
	if st := cb.Rename(nil, &gofuse.RenameIn{InHeader: gofuse.InHeader{NodeId: 1}, Newdir: deps.NodeId}, "src", "go"); st != gofuse.OK {
		t.Fatalf("move parent: %v", st)
	}
	if got, ok := f.inodes.GetPath(file.NodeId); !ok || got != "/deps/go/"+oldName {
		t.Fatalf("current name = %q", got)
	}
	seen := false
	v.switcher.notifier = &viewCacheProbe{inode: func(uint64) gofuse.Status {
		if seen {
			return gofuse.OK
		}
		seen = true
		unlock()
		select {
		case st := <-openDone:
			if st != gofuse.EAGAIN || out.Fh != 0 {
				t.Errorf("OPEN escaped target pause: status=%v fh=%d", st, out.Fh)
			}
		case <-ctx.Done():
			t.Error("OPEN did not finish under the scoped pause")
		}
		select {
		case st := <-createDone:
			if st != gofuse.EAGAIN || created.Fh != 0 || created.NodeId != 0 {
				t.Errorf("CREATE escaped target pause: status=%v fh=%d inode=%d", st, created.Fh, created.NodeId)
			}
		case <-ctx.Done():
			t.Error("CREATE did not finish during the scoped pause")
		}
		return gofuse.OK
	}}
	if _, err := v.switcher.toolMounts(ctx, &mountcontrol.ToolMountUpdate{Path: "/deps/go", LayerID: toolFixtureLayer}); err != nil || !seen {
		t.Fatalf("bind and OPEN interleave: %v, notified=%t", err, seen)
	}
}

func TestPublishedToolDetachedReleaseUsesHandlePath(t *testing.T) {
	b := testbackend.NewBackend()
	b.Seed("/deps", []byte("B"))
	v := toolWorkspace(t, b, map[string]string{}, nil, nil)
	f, cb := v.switcher.current.fs, v.switcher.adapter
	h := gofuse.InHeader{NodeId: lookupForTest(t, f, "/deps").NodeId}
	var opened gofuse.OpenOut
	if st := cb.Open(nil, &gofuse.OpenIn{InHeader: h}, &opened); st != gofuse.OK {
		t.Fatal(st)
	}
	req := &mountcontrol.ToolMountUpdate{Path: "/deps", LayerID: toolFixtureLayer}
	if _, err := v.switcher.toolMounts(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	if _, ok := f.inodes.GetPath(h.NodeId); ok {
		t.Fatal("covered inode should be detached")
	}
	// Hold RELEASE after removal from the handle table but before settlement.
	unlock := sync.OnceFunc(f.pathLocks.HandleLock(opened.Fh))
	defer unlock()
	done := make(chan struct{})
	go func() { cb.Release(nil, &gofuse.ReleaseIn{InHeader: h, Fh: opened.Fh}); close(done) }()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for {
		if _, live := f.handles.get(opened.Fh); !live {
			break
		}
		if ctx.Err() != nil {
			t.Fatal("RELEASE never entered")
		}
		time.Sleep(time.Millisecond)
	}
	p, err := cb.admission.pausePath("/deps/go", "/deps")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.resume() }()
	if err := p.atIdle(ctx, func() error { return nil }); !errors.Is(err, errViewCallbacksActive) {
		t.Errorf("detached RELEASE bypassed atIdle: %v", err)
	}
	cb.Forget(h.NodeId, 1)
	unlock()
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("RELEASE did not settle")
	}
	if err := p.wait(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestPublishedToolCreateReplyAfterAncestorMove(t *testing.T) {
	b := testbackend.NewBackend()
	b.SeedDir("/src", 0o755)
	b.SeedDir("/src/lib", 0o755)
	b.SeedDir("/deps", 0o755)
	started, finish := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(finish) })
	v := toolWorkspace(t, b, map[string]string{}, nil, func(w http.ResponseWriter, r *http.Request) bool {
		if r.URL.Path == "/v1/fs/src/lib/new" && r.URL.Query().Has("create") {
			b.ServeHTTP(w, r)
			close(started)
			<-finish
			return true
		}
		return false
	})
	defer release()
	cb, f := v.switcher.adapter, v.switcher.current.fs
	src, deps := lookupForTest(t, f, "/src/lib"), lookupForTest(t, f, "/deps")
	var created gofuse.CreateOut
	done := make(chan gofuse.Status, 1)
	go func() {
		done <- cb.Create(nil, &gofuse.CreateIn{InHeader: gofuse.InHeader{NodeId: src.NodeId}, Flags: syscall.O_CREAT | syscall.O_WRONLY | syscall.O_EXCL, Mode: 0o644}, "new", &created)
	}()
	select {
	case <-started:
	case st := <-done:
		t.Fatalf("create already done %v", st)
	case <-time.After(2 * time.Second):
		t.Fatal("not started")
	}

	// The server created the child but the handle isn't registered yet.
	// An interrupted waiter must leave the same CREATE protected for retry.
	move := gofuse.RenameIn{InHeader: gofuse.InHeader{NodeId: 1}, Newdir: deps.NodeId}
	interrupted := make(chan struct{})
	close(interrupted)
	if st := cb.Rename(interrupted, &move, "src", "go"); st != gofuse.EINTR {
		t.Fatalf("interrupted rename: %v", st)
	}
	renamed := make(chan gofuse.Status, 1)
	go func() {
		renamed <- cb.Rename(nil, &move, "src", "go")
	}()
	waitFor(t, 5*time.Second, func() bool {
		cb.admission.mu.Lock()
		defer cb.admission.mu.Unlock()
		return len(renamed) > 0 || cb.admission.byPath[viewPath{path: "/deps/go", mutation: true}] > 0
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	bound := make(chan error, 1)
	go func() {
		_, err := v.switcher.toolMounts(ctx, &mountcontrol.ToolMountUpdate{Path: "/deps/go", LayerID: toolFixtureLayer})
		bound <- err
	}()
	waitFor(t, 5*time.Second, func() bool {
		cb.admission.mu.Lock()
		defer cb.admission.mu.Unlock()
		return len(bound) > 0 || cb.admission.paused != nil
	})
	if len(renamed) != 0 || len(bound) != 0 {
		t.Error("RENAME or first bind passed an unanswered CREATE")
	}
	release()
	if st := awaitUnlinkTest(t, done); st != gofuse.OK || created.Fh == 0 {
		t.Fatalf("CREATE %v, fh=%d", st, created.Fh)
	}
	defer cb.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: created.NodeId}, Fh: created.Fh})
	if st := awaitUnlinkTest(t, renamed); st != gofuse.OK {
		t.Fatalf("RENAME %v", st)
	}
	if err := awaitUnlinkTest(t, bound); !errors.Is(err, syscall.EBUSY) {
		t.Errorf("bind over moved writer: %v", err)
	}
	if path, _ := f.inodes.GetPath(created.NodeId); path != "/deps/go/lib/new" || !f.openIdx.HasOpenPath(path) {
		t.Fatalf("stale writer path %q", path)
	}
	if _, ok := b.Node("/deps/go/lib/new"); !ok {
		t.Fatal("remote child did not move")
	}
}

func TestPublishedToolAliasWriterBind(t *testing.T) {
	b := testbackend.NewBackend()
	b.SeedDir("/src", 0o755)
	b.SeedDir("/deps", 0o755)
	b.SeedDir("/deps/go", 0o755)
	b.Seed("/deps/go/a", []byte("old"))
	b.SeedHardlink("/deps/go/a", "/src/b")
	v := toolWorkspace(t, b, map[string]string{}, nil, nil)
	cb, f := v.switcher.adapter, v.switcher.current.fs
	other := lookupForTest(t, f, "/src/b")
	deps := lookupForTest(t, f, "/deps/go")
	var first gofuse.EntryOut
	if st := cb.Lookup(nil, &gofuse.InHeader{NodeId: deps.NodeId}, "a", &first); st != gofuse.OK {
		t.Fatal(st)
	}
	if first.NodeId != other.NodeId {
		t.Fatal("fixture must have shared inode")
	}
	p, _ := f.inodes.GetPath(first.NodeId)
	if p != "/src/b" {
		t.Fatalf("alias mismatch %q", p)
	}
	h := gofuse.InHeader{NodeId: first.NodeId}
	var out gofuse.OpenOut
	if st := cb.Open(nil, &gofuse.OpenIn{InHeader: h, Flags: syscall.O_WRONLY}, &out); st != gofuse.OK {
		t.Fatal(st)
	}

	req := &mountcontrol.ToolMountUpdate{Path: "/deps/go", LayerID: toolFixtureLayer}
	_, err := v.switcher.toolMounts(t.Context(), req)
	cb.Release(nil, &gofuse.ReleaseIn{InHeader: h, Fh: out.Fh})
	if !errors.Is(err, syscall.EBUSY) {
		t.Fatalf("bind over writable alias, primary %q: %v", p, err)
	}
	v.switcher.notifier = &viewCacheProbe{inode: func(uint64) gofuse.Status {
		var late gofuse.OpenOut
		if st := cb.Open(nil, &gofuse.OpenIn{InHeader: h, Flags: syscall.O_WRONLY}, &late); st != gofuse.EAGAIN || late.Fh != 0 {
			t.Errorf("late OPEN through alias: %v, fh=%d", st, late.Fh)
		}
		return gofuse.OK
	}}
	if _, err := v.switcher.toolMounts(t.Context(), req); err != nil {
		t.Fatalf("bind after close: %v", err)
	}
}

func TestPublishedToolOverlayParentListing(t *testing.T) {
	for _, target := range []string{"/deps/tool", "/deps/tool/subdir"} {
		for _, plus := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/plus=%t", target, plus), func(t *testing.T) {
				b := testbackend.NewBackend()
				b.SeedDir("/deps", 0o755)
				b.Seed("/deps/ordinary", []byte("B"))
				v := toolWorkspace(t, b, map[string]string{target: toolFixtureLayer}, []string{"/deps/tool"}, nil)
				cb, f := v.switcher.adapter, v.switcher.current.fs
				h := gofuse.InHeader{NodeId: lookupForTest(t, f, "/deps").NodeId}
				list := func() []byte {
					t.Helper()
					var out gofuse.OpenOut
					if st := cb.OpenDir(nil, &gofuse.OpenIn{InHeader: h}, &out); st != gofuse.OK {
						t.Fatal(st)
					}
					defer cb.ReleaseDir(&gofuse.ReleaseIn{InHeader: h, Fh: out.Fh})
					read := cb.ReadDir
					if plus {
						read = cb.ReadDirPlus
					}
					buf := make([]byte, 4096)
					st := read(nil, &gofuse.ReadIn{InHeader: h, Fh: out.Fh}, gofuse.NewDirEntryList(buf, 0))
					if st != gofuse.OK || !bytes.Contains(buf, []byte("ordinary")) {
						t.Fatalf("workspace entry lost, status %v", st)
					}
					return buf
				}
				if st := cb.Lookup(nil, &h, "tool", &gofuse.EntryOut{}); st != gofuse.ENOENT {
					t.Fatalf("claimed missing file: %v", st)
				}
				if bytes.Contains(list(), []byte("tool")) {
					t.Error("listed missing local-only name")
				}
				if ino, ok := f.inodes.GetInode("/deps/tool"); ok {
					t.Errorf("installed absent local entry as %d", ino)
				}
				var file gofuse.CreateOut
				if st := cb.Create(nil, &gofuse.CreateIn{InHeader: h, Flags: syscall.O_CREAT | syscall.O_WRONLY, Mode: 0o644}, "tool", &file); st != gofuse.OK {
					t.Fatal(st)
				}
				cb.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: file.NodeId}, Fh: file.Fh})
				if bytes.Count(list(), []byte("tool")) != 1 {
					t.Fatal("expected one local file")
				}
				ino, _ := f.inodes.GetInode("/deps/tool")
				e, ok := f.inodes.GetEntry(ino)
				if !ok || e.IsDir || ino != file.NodeId {
					t.Errorf("local file %d replaced with inode %d, isDir=%t", file.NodeId, ino, ok && e.IsDir)
				}
			})
		}
	}
}

func TestPublishedToolUnchangedParentAdmission(t *testing.T) {
	for _, root := range []string{"/deps/go", "/go"} {
		t.Run(root, func(t *testing.T) {
			b := testbackend.NewBackend()
			b.SeedDir("/deps", 0o755)
			v := toolWorkspace(t, b, map[string]string{"/deps/rust": toolFixtureLayer}, nil, nil)
			cb, f := v.switcher.adapter, v.switcher.current.fs
			h := gofuse.InHeader{NodeId: 1}
			deps := lookupForTest(t, f, "/deps")
			parent := h
			if root != "/go" {
				parent.NodeId = deps.NodeId
			}
			var od gofuse.OpenOut
			if st := cb.OpenDir(nil, &gofuse.OpenIn{InHeader: parent}, &od); st != gofuse.OK {
				t.Fatal(st)
			}
			defer cb.ReleaseDir(&gofuse.ReleaseIn{InHeader: parent, Fh: od.Fh})
			for _, update := range []mountcontrol.ToolMountUpdate{
				{Path: root, LayerID: toolFixtureLayer},
				{Path: root, LayerID: secondToolLayer, ExpectedLayerID: toolFixtureLayer},
				{Path: root, ExpectedLayerID: secondToolLayer},
			} {
				seen := false
				v.switcher.notifier = &viewCacheProbe{inode: func(uint64) gofuse.Status {
					if seen {
						return gofuse.OK
					}
					seen = true
					var row gofuse.EntryOut
					if st := cb.Lookup(nil, &h, "deps", &row); st != gofuse.OK || row.NodeId != deps.NodeId {
						t.Errorf("%+v: sibling traversal %v inode=%d", update, st, row.NodeId)
					}
					if st := cb.GetAttr(nil, &gofuse.GetAttrIn{InHeader: h}, &gofuse.AttrOut{}); st != gofuse.OK {
						t.Errorf("%+v: root GETATTR %v", update, st)
					}
					if st := cb.ReadDirPlus(nil, &gofuse.ReadIn{InHeader: parent, Fh: od.Fh}, gofuse.NewDirEntryList(make([]byte, 4096), 0)); st != gofuse.EAGAIN {
						t.Errorf("changed parent enumeration %v", st)
					}
					if st := cb.Lookup(nil, &parent, "go", &row); st != gofuse.EAGAIN {
						t.Errorf("target lookup %v", st)
					}
					return gofuse.OK
				}}
				if _, err := v.switcher.toolMounts(t.Context(), &update); err != nil || !seen {
					t.Fatalf("update=%v, notified=%v", err, seen)
				}
			}
		})
	}
}

func TestPublishedToolReleaseRetarget(t *testing.T) {
	for _, writable := range []bool{false, true} {
		t.Run(fmt.Sprint(writable), func(t *testing.T) {
			b := testbackend.NewBackend()
			b.SeedDir("/src", 0o755)
			b.SeedDir("/src/lib", 0o755)
			b.SeedDir("/deps", 0o755)
			b.Seed("/src/lib/out", []byte("abc"))
			v := toolWorkspace(t, b, map[string]string{}, nil, nil)
			cb, f := v.switcher.adapter, v.switcher.current.fs
			file, deps := lookupForTest(t, f, "/src/lib/out"), lookupForTest(t, f, "/deps")
			var out gofuse.OpenOut
			h := gofuse.InHeader{NodeId: file.NodeId}
			var flags uint32
			if writable {
				flags = syscall.O_WRONLY
			}
			if st := cb.Open(nil, &gofuse.OpenIn{InHeader: h, Flags: flags}, &out); st != gofuse.OK {
				t.Fatal(st)
			}
			unlock := sync.OnceFunc(f.pathLocks.HandleLock(out.Fh))
			defer unlock()
			done := make(chan struct{})
			go func() { cb.Release(nil, &gofuse.ReleaseIn{InHeader: h, Fh: out.Fh}); close(done) }()
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			waitFor(t, 3*time.Second, func() bool {
				_, live := f.handles.get(out.Fh)
				return !live
			})
			if st := cb.Rename(nil, &gofuse.RenameIn{InHeader: gofuse.InHeader{NodeId: 1}, Newdir: deps.NodeId}, "src", "go"); st != gofuse.OK {
				t.Fatal(st)
			}
			if !f.openIdx.HasOpenPath("/deps/go/lib/out") {
				t.Fatal("release lost moved handle")
			}
			_, err := v.switcher.toolMounts(ctx, &mountcontrol.ToolMountUpdate{Path: "/deps/go", LayerID: toolFixtureLayer})
			unlock()
			<-done
			if writable && !errors.Is(err, syscall.EBUSY) || !writable && err != nil {
				t.Fatalf("bind during moved RELEASE, writable=%t: %v", writable, err)
			}
		})
	}
}

func TestPublishedToolLateOpenAfterAncestorMove(t *testing.T) {
	b := testbackend.NewBackend()
	b.SeedDir("/src", 0o755)
	b.SeedDir("/src/lib", 0o755)
	b.SeedDir("/deps", 0o755)
	v := toolWorkspace(t, b, map[string]string{}, nil, nil)
	cb, f := v.switcher.adapter, v.switcher.current.fs
	path := "/src/lib/" + toolRenameChild(f, "/src/lib", "x")
	b.Seed(path, []byte("orig"))
	file, deps := lookupForTest(t, f, path), lookupForTest(t, f, "/deps")
	arrived, finish := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(finish) })
	defer release()
	gate := fs.HandlerFunc(func(ctx context.Context, op *fs.Op, next fs.Next) (fs.Result, error) {
		if op.Kind == fs.OpCreate && op.Path == path {
			close(arrived)
			<-finish
		}
		return next(ctx, op)
	})
	wrapped, err := fs.NewChain(append([]fs.Handler{gate}, f.chain.Handlers()...)...)
	if err != nil {
		t.Fatal(err)
	}
	orig := f.chain
	f.chain = wrapped
	defer func() { f.chain = orig }()
	var opened gofuse.OpenOut
	done := make(chan gofuse.Status, 1)
	go func() {
		done <- cb.Open(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: file.NodeId}, Flags: syscall.O_WRONLY}, &opened)
	}()
	select {
	case <-arrived:
	case st := <-done:
		t.Fatalf("OPEN did not reach dispatch: %v", st)
	case <-time.After(3 * time.Second):
		t.Fatal("OPEN did not reach dispatch")
	}
	if st := cb.Rename(nil, &gofuse.RenameIn{InHeader: gofuse.InHeader{NodeId: 1}, Newdir: deps.NodeId}, "src", "go"); st != gofuse.OK {
		t.Fatalf("rename %v", st)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	_, err = v.switcher.toolMounts(ctx, &mountcontrol.ToolMountUpdate{Path: "/deps/go", LayerID: toolFixtureLayer})
	release()
	st := <-done
	if err != nil {
		t.Fatal(err)
	}
	if st == gofuse.OK || opened.Fh != 0 {
		t.Error("OPEN escaped")
	}
}

func TestPublishedToolEmptyMapAllowsWorkspaceSwitch(t *testing.T) {
	sw, _, _, _ := viewSwitchFixtureWithTools(t, map[string]string{"/go": toolFixtureLayer})
	req := mountcontrol.SwitchRequest{MountID: "mount-1", OperationID: "to_layer", ExpectedGeneration: 1, Layer: "L1"}
	if r := sw.apply(t.Context(), req); r.Code != mountcontrol.CodeSwitchUnsupported {
		t.Fatalf("switched with a live map: %+v", r)
	}
	if _, err := sw.toolMounts(t.Context(), &mountcontrol.ToolMountUpdate{Path: "/go", ExpectedLayerID: toolFixtureLayer}); err != nil {
		t.Fatal(err)
	}
	if r := sw.apply(t.Context(), req); r.Receipt == nil || r.Receipt.State != mountstate.SwitchDone || sw.current.fs.tools != nil {
		t.Fatalf("working layer after unbind: %+v", r)
	}
	req.OperationID, req.ExpectedGeneration, req.Layer = "to_main", 2, "main"
	if r := sw.apply(t.Context(), req); r.Receipt == nil || r.Receipt.State != mountstate.SwitchDone {
		t.Fatalf("return to main: %+v", r)
	}
	if tools, err := sw.toolMounts(t.Context(), nil); err != nil || len(tools) != 0 {
		t.Fatalf("restored tools %v, %v", tools, err)
	}
}

func TestPublishedToolUpdateValidatesNewPaths(t *testing.T) {
	v := toolWorkspace(t, testbackend.NewBackend(), map[string]string{"/deps/go": toolFixtureLayer}, nil, nil)
	for _, path := range []string{"/deps", "/deps/go/bin", "/", "/deps/../bad", "/deps/go/"} {
		if _, err := v.switcher.toolMounts(t.Context(), &mountcontrol.ToolMountUpdate{Path: path, LayerID: secondToolLayer}); err == nil {
			t.Fatalf("accepted %q", path)
		}
	}
	if _, err := v.switcher.toolMounts(t.Context(), &mountcontrol.ToolMountUpdate{Path: "/deps/go2", LayerID: secondToolLayer}); err != nil {
		t.Fatal(err)
	}
}

func TestPublishedToolUnrelatedCreateDuringRename(t *testing.T) {
	for _, tc := range []struct {
		name  string
		tools map[string]string
	}{
		{"ordinary", nil},
		{"empty", map[string]string{}},
		{"selected", map[string]string{"/deps/go": toolFixtureLayer}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := testbackend.NewBackend()
			b.SeedDir("/jobs", 0o755)
			b.SeedDir("/src", 0o755)
			moving, finish := make(chan struct{}), make(chan struct{})
			resume := sync.OnceFunc(func() { close(finish) })
			v := toolWorkspace(t, b, tc.tools, nil, func(w http.ResponseWriter, r *http.Request) bool {
				if r.URL.Query().Has("rename") {
					close(moving)
					<-finish
				}
				return false
			})
			defer resume()
			cb, f := v.switcher.adapter, v.switcher.current.fs
			src, jobs := lookupForTest(t, f, "/src"), lookupForTest(t, f, "/jobs")
			// Hashes are seeded per process. Collide only with the ancestor,
			// keeping the ordinary child-name lock free.
			pick := func(dir, stem string, match func(int) bool) string {
				t.Helper()
				for i := range 65536 {
					name := stem + strconv.Itoa(i)
					if match(f.openNameStripe(dir + "/" + name)) {
						return name
					}
				}
				t.Fatal("no suitable stripe")
				return ""
			}
			parent := f.openNameStripe("/src")
			old := pick("/jobs", "from", func(k int) bool { return k == parent })
			dst := pick("/jobs", "to", func(k int) bool { return k != parent })
			target := f.openNameStripe("/jobs/" + dst)
			b.Seed("/jobs/"+old, []byte("job"))
			_ = lookupForTest(t, f, "/jobs/"+old)
			renamed := make(chan gofuse.Status, 1)
			go func() {
				renamed <- cb.Rename(nil, &gofuse.RenameIn{InHeader: gofuse.InHeader{NodeId: jobs.NodeId}, Newdir: jobs.NodeId}, old, dst)
			}()
			awaitUnlinkTest(t, moving)
			for _, flag := range []uint32{syscall.O_TRUNC, syscall.O_EXCL} {
				name := pick("/src", fmt.Sprintf("new%d-", flag), func(k int) bool { return k != parent && k != target })
				in := gofuse.CreateIn{InHeader: gofuse.InHeader{NodeId: src.NodeId}, Flags: syscall.O_CREAT | syscall.O_WRONLY | flag, Mode: 0o644}
				var out gofuse.CreateOut
				created := make(chan gofuse.Status, 1)
				go func() { created <- cb.Create(nil, &in, name, &out) }()
				if st := awaitUnlinkTest(t, created); st != gofuse.OK || out.Fh == 0 {
					t.Errorf("unrelated CREATE flags=%#x: %v fh=%d", in.Flags, st, out.Fh)
					continue
				}
				cb.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: out.NodeId}, Fh: out.Fh})
			}
			resume()
			if st := awaitUnlinkTest(t, renamed); st != gofuse.OK {
				t.Fatalf("RENAME: %v", st)
			}
		})
	}
}

func TestPublishedToolDirtyAliasAfterRelease(t *testing.T) {
	for _, primary := range []string{"/deps/go/a", "/src/b"} {
		t.Run(primary, func(t *testing.T) {
			b := testbackend.NewBackend()
			b.SeedDir("/src", 0o755)
			b.SeedDir("/deps", 0o755)
			b.SeedDir("/deps/go", 0o755)
			b.Seed("/deps/go/a", []byte("old"))
			if primary != "/deps/go/a" {
				b.SeedHardlink("/deps/go/a", primary)
			}
			upload, finish := make(chan string, 1), make(chan struct{})
			resume := sync.OnceFunc(func() { close(finish) })
			v := toolWorkspace(t, b, map[string]string{}, nil, func(w http.ResponseWriter, r *http.Request) bool {
				if r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/v1/fs/") {
					upload <- r.URL.Path
					<-finish
				}
				return false
			})
			defer resume()
			cb, f := v.switcher.adapter, v.switcher.current.fs
			other := lookupForTest(t, f, primary)
			dir := lookupForTest(t, f, "/deps/go")
			var file gofuse.EntryOut
			if st := cb.Lookup(nil, &gofuse.InHeader{NodeId: dir.NodeId}, "a", &file); st != gofuse.OK || file.NodeId != other.NodeId {
				t.Fatalf("expected shared inode: %v %d vs %d", st, file.NodeId, other.NodeId)
			}
			h := gofuse.InHeader{NodeId: file.NodeId}
			var out gofuse.OpenOut
			if st := cb.Open(nil, &gofuse.OpenIn{InHeader: h, Flags: syscall.O_WRONLY}, &out); st != gofuse.OK {
				t.Fatal(st)
			}
			if n, st := cb.Write(nil, &gofuse.WriteIn{InHeader: h, Fh: out.Fh, Size: 3}, []byte("new")); st != gofuse.OK || n != 3 {
				t.Fatalf("write: %d %v", n, st)
			}
			done := make(chan struct{})
			go func() { cb.Release(nil, &gofuse.ReleaseIn{InHeader: h, Fh: out.Fh}); close(done) }()
			awaitUnlinkTest(t, done)
			if p := awaitUnlinkTest(t, upload); p != "/v1/fs"+primary || f.openIdx.HasOpenInode(file.NodeId) {
				t.Fatalf("expected pending PUT after close, got %q", p)
			}
			req := &mountcontrol.ToolMountUpdate{Path: "/deps/go", LayerID: toolFixtureLayer}
			if _, err := v.switcher.toolMounts(t.Context(), req); !errors.Is(err, syscall.EBUSY) {
				t.Errorf("bind while PUT %s pending: %v", primary, err)
			}
			if saved, err := mountstate.ReadToolMounts(v.switcher.toolScopeKey); err != nil || len(saved) != 0 {
				t.Errorf("binding committed: %v, %v", saved, err)
			}
			if _, err := v.switcher.toolMounts(t.Context(), &mountcontrol.ToolMountUpdate{Path: "/unrelated", LayerID: secondToolLayer}); err != nil {
				t.Fatalf("unrelated tool blocked: %v", err)
			}
			resume()
			if err := v.switcher.current.writeback.Drain(t.Context()); err != nil {
				t.Fatal(err)
			}
			if n, ok := b.Node("/deps/go/a"); !ok || string(n.Data) != "new" {
				t.Fatalf("workspace write did not land: %q", n.Data)
			}
			if _, err := v.switcher.toolMounts(t.Context(), req); err != nil {
				t.Fatalf("bind after drain: %v", err)
			}
		})
	}
}
