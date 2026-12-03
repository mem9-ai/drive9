// v1 extent_policy rows that are facade-level in the new plane: the
// non-owner chmod gate over the inode entry (kill-priv clear-setid
// allowed, other modes EPERM).
package fuse

import (
	"context"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/pkg/fs"
)

// v1 TestSetAttrModeAllowsNonOwnerClearSetid.
func TestPortSetAttrModeNonOwnerGate(t *testing.T) {
	f, err := New(Options{
		Extensions: []fs.Handler{fs.HandlerFunc(func(ctx context.Context, op *fs.Op, next fs.Next) (fs.Result, error) {
			return fs.Result{}, fs.ErrUnsupported
		})},
		Uid: 0, Gid: 0,
	})
	if err != nil {
		t.Fatal(err)
	}
	ino := f.inodes.Lookup("/suid.bin", false, 0, time.Now())
	f.inodes.UpdateMode(ino, 0o4777)
	f.inodes.UpdateOwner(ino, 0, 0, true, true)
	entry, ok := f.inodes.GetEntry(ino)
	if !ok {
		t.Fatal("missing inode")
	}

	// Non-owner (65534) clearing only SUID/SGID: the kernel kill-priv
	// merge, allowed.
	mk := func(mode uint32) *gofuse.SetAttrIn {
		in := &gofuse.SetAttrIn{}
		in.Mode = mode
		return in
	}
	nonOwner := fs.Caller{Uid: 65534, Gid: 65534}
	owner := fs.Caller{Uid: 0, Gid: 0}

	got, merr := f.checkSetAttrModeForCaller(nonOwner, entry, mk(0o777))
	if merr != nil || got&0o7777 != 0o777 {
		t.Fatalf("clear setid mode=%o err=%v, want 0777 nil", got, merr)
	}
	if _, merr := f.checkSetAttrModeForCaller(nonOwner, entry, mk(0o222)); merr == nil {
		t.Fatal("non-owner chmod 0222 accepted, want EPERM")
	}
	if _, merr := f.checkSetAttrModeForCaller(owner, entry, mk(0o600)); merr != nil {
		t.Fatalf("owner chmod rejected: %v", merr)
	}
	if _, merr := f.checkSetAttrModeForCaller(owner, entry, mk(0o4777)); merr != nil {
		t.Fatalf("root chmod rejected: %v", merr)
	}
}

func TestLayerSetAttrKeepsLocalSetidBits(t *testing.T) {
	f, err := New(Options{
		Extensions: []fs.Handler{fs.HandlerFunc(func(_ context.Context, op *fs.Op, _ fs.Next) (fs.Result, error) {
			if op.Kind != fs.OpSetAttr {
				return fs.Result{}, fs.ErrUnsupported
			}
			return fs.Result{Attr: &fs.Attr{Kind: fs.KindFile, Mode: 0o4755}}, nil
		})},
	})
	if err != nil {
		t.Fatal(err)
	}
	f.layerFence = &layerMountBinding{}
	ino := f.inodes.Lookup("/file", false, 0, time.Now())
	f.inodes.UpdateMode(ino, syscall.S_IFREG|0o755)
	in := &gofuse.SetAttrIn{}
	in.NodeId, in.Valid, in.Mtime = ino, gofuse.FATTR_MTIME, 12345
	var out gofuse.AttrOut
	if st := f.SetAttr(nil, in, &out); st != gofuse.OK || out.Mode&0o7777 != 0o755 {
		t.Fatalf("mtime-only SetAttr status %v, mode %04o, want 0755", st, out.Mode&0o7777)
	}
	in.Valid, in.Mode = gofuse.FATTR_MODE, 0o4755
	if st := f.SetAttr(nil, in, &out); st != gofuse.OK || out.Mode&0o7777 != 0o4755 {
		t.Fatalf("explicit chmod status %v, mode %04o, want 4755", st, out.Mode&0o7777)
	}
}
