//go:build !windows

package fuse

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/internal/testbackend"
	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/mountcontrol"
)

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
	// Keep the detached file release and a truly pathless callback active
	// through a complete first bind on another subtree.
	leave := cb.enterInodeCleanup(^uint64(0), 0)
	defer leave()
	if got, err := v.switcher.toolMounts(ctx, &mountcontrol.ToolMountUpdate{Path: "/other", LayerID: secondToolLayer}); err != nil || got["/other"] != secondToolLayer {
		t.Fatalf("unrelated first bind: %v %v", got, err)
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
		if r.URL.Path == "/v1/fs/src/lib/new" && (r.URL.Query().Has("create") || r.URL.Query().Has("create_mode")) {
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
