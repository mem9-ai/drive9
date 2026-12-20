package fuse

// Ports of v1 pkg/fuse/context_test.go for the chain facade: fuseCtx derives
// a cancelable context from the FUSE interrupt channel. (v1's third test,
// TestCountFuseInterruptOncePerChannel, pinned the observeFuseInterruptFlag
// once-per-channel interrupt counter; that machinery was removed with the
// dat9fs monolith and has no successor to assert.)

import (
	"context"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/pkg/fs"
)

func TestFuseCtxNilCancel(t *testing.T) {
	ctx, cancel := fuseCtx(nil)
	defer cancel()

	select {
	case <-ctx.Done():
		t.Fatalf("fuseCtx(nil) was canceled immediately: %v", ctx.Err())
	default:
	}

	cancel()
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("cancel did not cancel fuseCtx(nil)")
	}
}

func TestFuseCtxCancelChannel(t *testing.T) {
	ch := make(chan struct{})
	ctx, cancel := fuseCtx(ch)
	defer cancel()

	close(ch)
	select {
	case <-ctx.Done():
		if err := ctx.Err(); err != context.Canceled {
			t.Fatalf("ctx err = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("cancel channel did not cancel fuseCtx")
	}
}

func TestOpenInterruptReply(t *testing.T) {
	for _, tc := range []struct {
		name      string
		kind      fs.OpKind
		flags     uint32
		interrupt bool
		nilCancel bool
		err       error
		want      gofuse.Status
	}{
		{"read-only open", fs.OpCreate, syscall.O_RDONLY, true, false, context.Canceled, gofuse.EINTR},
		{"read-only open with close-on-exec", fs.OpCreate, syscall.O_RDONLY | syscall.O_CLOEXEC, true, false, context.Canceled, gofuse.EINTR},
		{"wrapped EAGAIN", fs.OpCreate, syscall.O_RDONLY, true, false, fs.StatusErrorOf(gofuse.EAGAIN), gofuse.EINTR},
		{"ancestor check", fs.OpGetAttr, syscall.O_RDONLY, true, false, context.Canceled, gofuse.EINTR},
		{"published overlay check", fs.OpLookup, syscall.O_RDONLY, true, false, context.Canceled, gofuse.EINTR},
		{"ordinary EAGAIN", fs.OpCreate, syscall.O_RDONLY, false, false, syscall.EAGAIN, gofuse.EAGAIN},
		{"nil cancel channel", fs.OpCreate, syscall.O_RDONLY, false, true, syscall.EAGAIN, gofuse.EAGAIN},
		{"permission failure", fs.OpCreate, syscall.O_RDONLY, true, false, syscall.EACCES, gofuse.EACCES},
		{"read-write open", fs.OpCreate, syscall.O_RDWR, true, false, context.Canceled, gofuse.EAGAIN},
		{"write-only open", fs.OpCreate, syscall.O_WRONLY, true, false, context.Canceled, gofuse.EAGAIN},
		{"creating open", fs.OpCreate, syscall.O_RDONLY | syscall.O_CREAT, true, false, context.Canceled, gofuse.EAGAIN},
		{"truncating open", fs.OpCreate, syscall.O_RDONLY | syscall.O_TRUNC, true, false, context.Canceled, gofuse.EAGAIN},
	} {
		t.Run(tc.name, func(t *testing.T) {
			core := newMemCore()
			core.paths["/d"] = &memEntry{isDir: true, mode: 0o755}
			core.paths["/d/f"] = &memEntry{mode: 0o644}
			var interrupt chan struct{}
			if !tc.nilCancel {
				interrupt = make(chan struct{})
			}
			f := newTestFS(t, core, fs.HandlerFunc(func(ctx context.Context, op *fs.Op, next fs.Next) (fs.Result, error) {
				if op.Kind != tc.kind {
					return next(ctx, op)
				}
				if tc.interrupt {
					close(interrupt)
					select {
					case <-ctx.Done():
					case <-time.After(5 * time.Second):
						t.Fatal("in-flight OPEN did not observe the FUSE interrupt")
					}
				}
				return fs.Result{}, tc.err
			}))
			// Seed only the file's inode so OPEN can reach the ancestor stat.
			var ino uint64
			if tc.kind == fs.OpLookup {
				f.publishedOpens = &publishedOpenCache{}
				f.bindings = testBindingMap(t, nil, "/d", fixtureFSID)
				f.publishedBatch = &publishedSmallBatch{overlay: true}
				ino = f.inodes.LookupWithIdentity("/d/f", "published_file", 1, false, 0, time.Time{})
				f.inodes.SetPublishedFSID(ino, fixtureFSID)
			} else {
				ino = f.inodes.Lookup("/d/f", false, 0, time.Time{})
			}
			f.inodes.UpdateMode(ino, syscall.S_IFREG|0o644)
			in := &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: ino}, Flags: tc.flags}
			if got := f.Open(interrupt, in, &gofuse.OpenOut{}); got != tc.want {
				t.Fatalf("OPEN reply = %v, want %v", got, tc.want)
			}
		})
	}
}
