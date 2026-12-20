//go:build !windows

package fuse

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/internal/testbackend"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/mountcontrol"
	"github.com/mem9-ai/drive9/pkg/mountstate"
)

func TestPublishedBindingOverlayParentListing(t *testing.T) {
	for _, target := range []string{"/deps/tool", "/deps/tool/subdir"} {
		for _, plus := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/plus=%t", target, plus), func(t *testing.T) {
				b := testbackend.NewBackend()
				b.SeedDir("/deps", 0o755)
				b.Seed("/deps/ordinary", []byte("B"))
				v := bindingWorkspace(t, b, map[string]string{target: bindingFixtureFSID}, []string{"/deps/tool"}, nil)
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

func TestPublishedBindingUnchangedParentAdmission(t *testing.T) {
	for _, root := range []string{"/deps/go", "/go"} {
		t.Run(root, func(t *testing.T) {
			b := testbackend.NewBackend()
			b.SeedDir("/deps", 0o755)
			v := bindingWorkspace(t, b, map[string]string{"/deps/rust": bindingFixtureFSID}, nil, nil)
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
			for _, update := range []mountcontrol.FSBindingUpdate{
				{Path: root, FSID: bindingFixtureFSID},
				{Path: root, ExpectedFSID: bindingFixtureFSID},
				{Path: root, FSID: secondFSID},
				{Path: root, ExpectedFSID: secondFSID},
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
				if _, err := v.switcher.fsBindings(t.Context(), &update); err != nil || !seen {
					t.Fatalf("update=%v, notified=%v", err, seen)
				}
			}
		})
	}
}

func TestPublishedBindingReleaseRetarget(t *testing.T) {
	for _, writable := range []bool{false, true} {
		t.Run(fmt.Sprint(writable), func(t *testing.T) {
			b := testbackend.NewBackend()
			b.SeedDir("/src", 0o755)
			b.SeedDir("/src/lib", 0o755)
			b.SeedDir("/deps", 0o755)
			b.Seed("/src/lib/out", []byte("abc"))
			v := bindingWorkspace(t, b, map[string]string{}, nil, nil)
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
			_, err := v.switcher.fsBindings(ctx, &mountcontrol.FSBindingUpdate{Path: "/deps/go", FSID: bindingFixtureFSID})
			unlock()
			<-done
			if writable && !errors.Is(err, syscall.EBUSY) || !writable && err != nil {
				t.Fatalf("bind during moved RELEASE, writable=%t: %v", writable, err)
			}
		})
	}
}

func TestPublishedBindingLateOpenAfterAncestorMove(t *testing.T) {
	b := testbackend.NewBackend()
	b.SeedDir("/src", 0o755)
	b.SeedDir("/src/lib", 0o755)
	b.SeedDir("/deps", 0o755)
	v := bindingWorkspace(t, b, map[string]string{}, nil, nil)
	cb, f := v.switcher.adapter, v.switcher.current.fs
	path := "/src/lib/" + bindingRenameChild(f, "/src/lib", "x")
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
	_, err = v.switcher.fsBindings(ctx, &mountcontrol.FSBindingUpdate{Path: "/deps/go", FSID: bindingFixtureFSID})
	release()
	st := <-done
	if err != nil {
		t.Fatal(err)
	}
	if st == gofuse.OK || opened.Fh != 0 {
		t.Error("OPEN escaped")
	}
}

func TestPublishedBindingEmptyMapAllowsWorkspaceSwitch(t *testing.T) {
	sw, _, _, _ := viewSwitchFixtureWithBindings(t, map[string]string{"/go": bindingFixtureFSID})
	req := mountcontrol.SwitchRequest{MountID: "mount-1", OperationID: "to_layer", ExpectedGeneration: 1, Layer: "L1"}
	if r := sw.apply(t.Context(), req); r.Code != mountcontrol.CodeSwitchUnsupported {
		t.Fatalf("switched with a live map: %+v", r)
	}
	if _, err := sw.fsBindings(t.Context(), &mountcontrol.FSBindingUpdate{Path: "/go", ExpectedFSID: bindingFixtureFSID}); err != nil {
		t.Fatal(err)
	}
	if r := sw.apply(t.Context(), req); r.Receipt == nil || r.Receipt.State != mountstate.SwitchDone || sw.current.fs.bindings != nil {
		t.Fatalf("working layer after unbind: %+v", r)
	}
	req.OperationID, req.ExpectedGeneration, req.Layer = "to_main", 2, "main"
	if r := sw.apply(t.Context(), req); r.Receipt == nil || r.Receipt.State != mountstate.SwitchDone {
		t.Fatalf("return to main: %+v", r)
	}
	if bindings, err := sw.fsBindings(t.Context(), nil); err != nil || len(bindings) != 0 {
		t.Fatalf("restored bindings %v, %v", bindings, err)
	}
}

func TestPublishedBindingUpdateValidatesNewPaths(t *testing.T) {
	v := bindingWorkspace(t, testbackend.NewBackend(), map[string]string{"/deps/go": bindingFixtureFSID}, nil, nil)
	for _, path := range []string{"/deps", "/deps/go/bin", "/", "/deps/../bad", "/deps/go/"} {
		if _, err := v.switcher.fsBindings(t.Context(), &mountcontrol.FSBindingUpdate{Path: path, FSID: secondFSID}); err == nil {
			t.Fatalf("accepted %q", path)
		}
	}
	if _, err := v.switcher.fsBindings(t.Context(), &mountcontrol.FSBindingUpdate{Path: "/deps/go2", FSID: secondFSID}); err != nil {
		t.Fatal(err)
	}
}

func TestPublishedBindingUnrelatedCreateDuringRename(t *testing.T) {
	for _, tc := range []struct {
		name     string
		bindings map[string]string
	}{
		{"ordinary", nil},
		{"empty", map[string]string{}},
		{"selected", map[string]string{"/deps/go": bindingFixtureFSID}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := testbackend.NewBackend()
			b.SeedDir("/jobs", 0o755)
			b.SeedDir("/src", 0o755)
			moving, finish := make(chan struct{}), make(chan struct{})
			resume := sync.OnceFunc(func() { close(finish) })
			v := bindingWorkspace(t, b, tc.bindings, nil, func(w http.ResponseWriter, r *http.Request) bool {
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

func TestPublishedBindingDirtyAliasAfterRelease(t *testing.T) {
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
			v := bindingWorkspace(t, b, map[string]string{}, nil, func(w http.ResponseWriter, r *http.Request) bool {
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
			req := &mountcontrol.FSBindingUpdate{Path: "/deps/go", FSID: bindingFixtureFSID}
			if _, err := v.switcher.fsBindings(t.Context(), req); !errors.Is(err, syscall.EBUSY) {
				t.Errorf("bind while PUT %s pending: %v", primary, err)
			}
			if saved, err := mountstate.ReadPublishedFSBindings(v.switcher.bindingScopeKey); err != nil || len(saved) != 0 {
				t.Errorf("binding committed: %v, %v", saved, err)
			}
			if _, err := v.switcher.fsBindings(t.Context(), &mountcontrol.FSBindingUpdate{Path: "/unrelated", FSID: secondFSID}); err != nil {
				t.Fatalf("unrelated binding blocked: %v", err)
			}
			resume()
			if err := v.switcher.current.writeback.Drain(t.Context()); err != nil {
				t.Fatal(err)
			}
			if n, ok := b.Node("/deps/go/a"); !ok || string(n.Data) != "new" {
				t.Fatalf("workspace write did not land: %q", n.Data)
			}
			if _, err := v.switcher.fsBindings(t.Context(), req); err != nil {
				t.Fatalf("bind after drain: %v", err)
			}
		})
	}
}
