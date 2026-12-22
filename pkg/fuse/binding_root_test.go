package fuse

import (
	"context"
	"errors"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/pkg/fs"
)

func TestBoundWorkspaceRootGetAttr(t *testing.T) {
	var f *FS
	var calls int
	route := fs.HandlerFunc(func(ctx context.Context, op *fs.Op, next fs.Next) (fs.Result, error) {
		return f.routePublishedBinding(ctx, op, func(context.Context, *fs.Op) (fs.Result, error) {
			calls++
			return fs.Result{}, syscall.EACCES
		})
	})
	f = newTestFS(t, newMemCore(), route)
	f.rootTag = "/"
	f.publishedOverlayRoutes = true
	f.localDirAttrs = false
	f.attrTTL = time.Minute
	cb := &viewRequestFS{inner: f}
	root := &gofuse.GetAttrIn{InHeader: *rootHeader()}
	var out gofuse.AttrOut
	if st := cb.GetAttr(nil, root, &out); st != gofuse.EACCES || calls != 1 {
		t.Fatalf("unbound root: %v", st)
	}
	f.bindings = testBindingMap(t, nil, "/.deps", fixtureFSID)
	check := func(uid, gid uint32, mtime uint64) {
		t.Helper()
		var out gofuse.AttrOut
		if st := cb.GetAttr(nil, root, &out); st != gofuse.OK {
			t.Fatalf("bound root: %v", st)
		}
		if out.Timeout() != 0 || out.Ino != 1 || out.Mode != syscall.S_IFDIR|0755 || out.Nlink != 2 || out.Size != 0 || out.Uid != uid || out.Gid != gid || out.Mtime != mtime {
			t.Fatalf("root reply %+v", out)
		}
		if e, ok := f.inodes.GetEntry(1); !ok || !e.ProjectedDir || e.PublishedFSID != "" || e.ResourceID != "" {
			t.Fatalf("root identity: %+v", e)
		}
	}
	calls = 0
	check(1000, 1000, 0)
	if calls != 0 {
		t.Fatal("cold root called workspace")
	}
	for _, valid := range []uint32{gofuse.FATTR_MODE, gofuse.FATTR_UID} {
		in := &gofuse.SetAttrIn{}
		in.InHeader = *rootHeader()
		in.Valid = valid
		if st := cb.SetAttr(nil, in, &gofuse.AttrOut{}); st != gofuse.EROFS {
			t.Fatalf("projected root setattr %d: %v", valid, st)
		}
	}
	calls = 0
	f.inodes.UpdateOwner(1, 1001, 1002, true, true)
	f.inodes.SetLocalMtime(1, time.Unix(123, 0))
	f.inodes.UpdateMode(1, syscall.S_IFDIR|0700)
	f.events.Emit(fs.Event{Kind: fs.EventCheckout, Path: "/", WorkspaceOnly: true})
	check(1001, 1002, 123)
	if calls != 0 {
		t.Fatalf("unexpected workspace probes: %d", calls)
	}
	f.bindings.Store(&publishedBindings{})
	if st := cb.GetAttr(nil, root, &out); st != gofuse.EACCES || calls != 1 {
		t.Fatalf("after unbind: %v calls=%d", st, calls)
	}
}

func TestBoundWorkspaceRootExclusions(t *testing.T) {
	f := newTestFS(t, newMemCore())
	f.rootTag = "/"
	f.bindings = testBindingMap(t, nil, "/parent/.deps", fixtureFSID)
	in := &gofuse.GetAttrIn{InHeader: *rootHeader()}
	op := fs.Op{Kind: fs.OpGetAttr, Ino: 1, Path: "/", Kernel: in}
	deny := func(context.Context, *fs.Op) (fs.Result, error) { return fs.Result{}, syscall.EACCES }
	res, err := f.routePublishedBinding(t.Context(), &op, deny)
	if err != nil || res.Attr == nil || !res.Attr.IsProjectedDirectory() || res.Attr.Mode != 0755 || res.Attr.HasMode {
		t.Fatalf("synthetic root: %+v %v", res.Attr, err)
	}
	for _, tc := range []struct {
		name   string
		change func(*fs.Op)
	}{
		{"lookup", func(op *fs.Op) { op.Kind = fs.OpLookup }},
		{"internal", func(op *fs.Op) { op.Kernel = nil }},
		{"access", func(op *fs.Op) { op.Kernel = &gofuse.AccessIn{} }},
		{"open", func(op *fs.Op) { op.Kernel = &gofuse.OpenIn{} }},
		{"setattr", func(op *fs.Op) { op.Kind = fs.OpSetAttr }},
		{"fh", func(op *fs.Op) { op.Fh = 1 }},
		{"fh flag", func(op *fs.Op) { h := *in; h.Flags_ = gofuse.FUSE_GETATTR_FH; op.Kernel = &h }},
		{"nonroot", func(op *fs.Op) { op.Path = "/parent" }},
		{"inode", func(op *fs.Op) { op.Ino = 2 }},
		{"submount", func(op *fs.Op) { f.rootTag = "/sub" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			copyOp := op
			tc.change(&copyOp)
			if _, err := f.routePublishedBinding(t.Context(), &copyOp, deny); !errors.Is(err, syscall.EACCES) {
				t.Fatalf("bypassed workspace: %v", err)
			}
		})
	}
}

// A completed synthetic answer must still cross the facade's view fence.
func TestBoundWorkspaceRootLateReply(t *testing.T) {
	var f *FS
	entered, release := make(chan struct{}), make(chan struct{})
	var overlay atomic.Bool
	route := fs.HandlerFunc(func(ctx context.Context, op *fs.Op, next fs.Next) (fs.Result, error) {
		if overlay.Load() {
			return fs.Result{OverlayClaimed: true, Attr: &fs.Attr{Kind: fs.KindDir, HasMode: true, Mode: 0700, Nlink: 2}}, nil
		}
		res, err := f.routePublishedBinding(ctx, op, next)
		close(entered)
		<-release
		return res, err
	})
	f = newTestFS(t, newMemCore(), route)
	f.rootTag = "/"
	f.publishedOverlayRoutes = true
	f.bindings = testBindingMap(t, nil, "/.deps", fixtureFSID)
	cb := &viewRequestFS{inner: f}
	var out gofuse.AttrOut
	done := make(chan gofuse.Status, 1)
	go func() { done <- cb.GetAttr(nil, &gofuse.GetAttrIn{InHeader: *rootHeader()}, &out) }()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		close(release)
		t.Fatal("root request did not reach the route")
	}
	overlay.Store(true)
	f.events.Emit(fs.Event{Kind: fs.EventCheckout, Path: "/", WorkspaceOnly: true})
	close(release)
	select {
	case st := <-done:
		if st != gofuse.OK || out.Mode != syscall.S_IFDIR|0700 || out.Timeout() != 0 || f.projectedBindingAncestor(1) {
			t.Fatalf("stale synthetic root: %v %+v", st, out)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("root retry blocked")
	}
}
