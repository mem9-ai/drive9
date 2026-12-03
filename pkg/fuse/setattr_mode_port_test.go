// v1 extent_policy rows that are facade-level in the new plane: the
// non-owner chmod gate over the inode entry (kill-priv clear-setid
// allowed, other modes EPERM).
package fuse

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/internal/testbackend"
	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/extensions/core"
	"github.com/mem9-ai/drive9/pkg/extensions/writeback"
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

func TestLayerSetAttrKeepsSiblingChmod(t *testing.T) {
	const layerID = "layer_01j8z4r9w3m5n7p9q2s4t6v8xz"
	for _, mode := range []uint32{0o600, 0o000} {
		t.Run(fmt.Sprintf("%04o", mode), func(t *testing.T) {
			b := testbackend.NewBackend()
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				r.URL.Path = strings.TrimPrefix(r.URL.Path, "/v1/views/"+layerID)
				b.ServeHTTP(w, r)
			}))
			t.Cleanup(srv.Close)
			cl, err := client.New(srv.URL, "").WithView(client.ViewBinding{LayerID: layerID, Fence: 1})
			if err != nil {
				t.Fatal(err)
			}
			wb, err := writeback.New(writeback.Options{Policy: writeback.PolicyWriteSync, Client: cl})
			if err != nil {
				t.Fatal(err)
			}
			terminal, err := core.New(cl, core.Options{})
			if err != nil {
				t.Fatal(err)
			}
			f, err := New(Options{Extensions: []fs.Handler{wb, terminal}, DefaultPermissions: true})
			if err != nil {
				t.Fatal(err)
			}
			f.layerFence = &layerMountBinding{}

			create := exclusiveCreateInput()
			create.Mode = 0o755
			var first gofuse.CreateOut
			if st := f.Create(nil, create, "file", &first); st != gofuse.OK {
				t.Fatalf("create: %v", st)
			}
			header := gofuse.InHeader{NodeId: first.NodeId}
			defer f.Release(nil, &gofuse.ReleaseIn{InHeader: header, Fh: first.Fh})
			if n, st := f.Write(nil, &gofuse.WriteIn{InHeader: header, Fh: first.Fh}, []byte("data")); n != 4 || st != gofuse.OK {
				t.Fatalf("write: %d, %v", n, st)
			}
			var second gofuse.OpenOut
			if st := f.Open(nil, &gofuse.OpenIn{InHeader: header, Flags: syscall.O_RDWR}, &second); st != gofuse.OK {
				t.Fatalf("open sibling: %v", st)
			}
			var in gofuse.SetAttrIn
			in.InHeader, in.Fh, in.Valid, in.Mode = header, second.Fh, gofuse.FATTR_FH|gofuse.FATTR_MODE, mode
			if st := f.SetAttr(nil, &in, &gofuse.AttrOut{}); st != gofuse.OK {
				t.Fatalf("sibling chmod: %v", st)
			}
			if st := f.Fsync(nil, &gofuse.FsyncIn{InHeader: header, Fh: second.Fh}); st != gofuse.OK {
				t.Fatalf("sibling fsync: %v", st)
			}
			if node, ok := b.Node("/file"); !ok || node.Mode&0o7777 != mode {
				t.Fatalf("committed mode = %04o (exists %v), want %04o", node.Mode&0o7777, ok, mode)
			}

			assertAttrs := func(step string, out gofuse.AttrOut) {
				t.Helper()
				if out.Mode&0o7777 != mode || out.Size != 2 {
					t.Errorf("%s reply mode/size = %04o/%d, want %04o/2", step, out.Mode&0o7777, out.Size, mode)
				}
				entry, ok := f.inodes.GetEntry(first.NodeId)
				if !ok || !entry.HasMode || entry.Mode&0o7777 != mode || entry.Size != 2 {
					t.Errorf("%s inode = %+v, want mode %04o and size 2", step, entry, mode)
				}
				item, kind := f.Ctx.DirCache.(core.NamespaceCache).LookupNamespace("/", "file")
				if kind != fs.LookupPositive || !item.HasMode || item.Mode&0o7777 != mode || item.Size != 2 {
					t.Errorf("%s listing = %+v (kind %v), want mode %04o and size 2", step, item, kind, mode)
				}
			}
			in.Fh, in.Valid, in.Size = first.Fh, gofuse.FATTR_FH|gofuse.FATTR_SIZE, 2
			var out gofuse.AttrOut
			if st := f.SetAttr(nil, &in, &out); st != gofuse.OK {
				t.Fatalf("truncate: %v", st)
			}
			assertAttrs("truncate", out)

			f.Release(nil, &gofuse.ReleaseIn{InHeader: header, Fh: second.Fh})
			in.Valid, in.Mtime = gofuse.FATTR_FH|gofuse.FATTR_MTIME, 12345
			if st := f.SetAttr(nil, &in, &out); st != gofuse.OK {
				t.Fatalf("mtime: %v", st)
			}
			assertAttrs("mtime", out)
		})
	}
}
