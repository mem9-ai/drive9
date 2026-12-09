//go:build linux || darwin

package fuse

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/extensions/cache"
	"github.com/mem9-ai/drive9/pkg/extensions/core"
	"github.com/mem9-ai/drive9/pkg/extensions/localize"
	"github.com/mem9-ai/drive9/pkg/fs"
)

func TestPublishedOverlayRetiresSharedHardlinkInode(t *testing.T) {
	const (
		binding       = "/deps/go"
		identity      = "bound_shared_l1"
		remoteContent = "L1-source"
		localContent  = "LOCAL-src"
		token         = "selected-l1"
		contextHeader = "X-Drive9-Read-Context"
		apiKey        = "consumer-key"
	)
	for _, tc := range []struct {
		name        string
		forgetFirst bool
		missing     bool
	}{
		{name: "release then forget"},
		{name: "forget then release", forgetFirst: true},
		{name: "routed absence", forgetFirst: true, missing: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var remoteA, selectedReads atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "Bearer "+apiKey {
					t.Errorf("unexpected credentials for %s %s", r.Method, r.URL.Path)
					w.WriteHeader(http.StatusUnauthorized)
					return
				}
				switch r.URL.Path {
				case "/v1/status":
					if r.Method != http.MethodGet {
						t.Errorf("unexpected status request: %s", r.Method)
						w.WriteHeader(http.StatusMethodNotAllowed)
						return
					}
					_, _ = io.WriteString(w, `{"tenant_id":"consumer-C"}`)
				case "/v1/fs/deps", "/v1/fs" + binding:
					if r.Method != http.MethodHead {
						t.Errorf("unexpected directory request: %s %s", r.Method, r.URL.Path)
						w.WriteHeader(http.StatusMethodNotAllowed)
						return
					}
					w.Header().Set("X-Dat9-IsDir", "true")
					w.Header().Set("X-Dat9-Mode", "365") // 0555
					if r.URL.Path == "/v1/fs"+binding {
						w.Header().Set("X-Dat9-Resource-ID", "bound_directory")
					}
				case "/v1/fs" + binding + "/a", "/v1/fs" + binding + "/b":
					if r.URL.Path == "/v1/fs"+binding+"/a" {
						remoteA.Add(1)
					}
					w.Header().Set("X-Dat9-Mode", "292") // 0444
					w.Header().Set("X-Dat9-Resource-ID", identity)
					w.Header().Set("X-Dat9-Nlink", "2")
					w.Header().Set("X-Dat9-Revision", "7")
					w.Header().Set("ETag", strconv.Quote(identity))
					if r.Method == http.MethodGet {
						switch r.Header.Get(contextHeader) {
						case "new":
							if r.Header.Get("Range") != "bytes=0-0" {
								t.Errorf("selection Range = %q", r.Header.Get("Range"))
							}
						case token:
							selectedReads.Add(1)
							if r.Header.Get("If-Match") != strconv.Quote(identity) {
								t.Errorf("pinned If-Match = %q", r.Header.Get("If-Match"))
							}
						default:
							t.Errorf("unselected published read: %s", r.URL.Path)
							w.WriteHeader(http.StatusPreconditionFailed)
							return
						}
						w.Header().Set(contextHeader, token)
					}
					http.ServeContent(w, r, "", time.Time{}, strings.NewReader(remoteContent))
				default:
					t.Errorf("unexpected request: %s %s", r.Method, r.URL)
					http.NotFound(w, r)
				}
			}))
			t.Cleanup(server.Close)

			var routeLocal atomic.Bool
			localRoot := t.TempDir()
			local, err := localize.New(localize.Options{
				LocalRoot: localRoot, Profile: "coding-agent", ApplyBuiltinDefaults: true,
				DeclarativeLocal: func(_ context.Context, path string) bool {
					return path == binding+"/a" && routeLocal.Load()
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			if !tc.missing {
				image, err := localize.NewOverlay(localRoot).OpenFile(binding+"/a", syscall.O_CREAT|syscall.O_EXCL|syscall.O_WRONLY, 0o600)
				if err != nil {
					t.Fatal(err)
				}
				_, writeErr := io.WriteString(image, localContent)
				if closeErr := image.Close(); writeErr != nil || closeErr != nil {
					t.Fatalf("prepare local overlay: write %v, close %v", writeErr, closeErr)
				}
			}

			cl := client.New(server.URL, apiKey)
			bus := fs.NewEventBus()
			base, err := core.New(cl, core.Options{RemoteRoot: "/"})
			if err != nil {
				t.Fatal(err)
			}
			base.AttachEvents(bus)
			readCache, err := cache.New(cache.Options{Events: bus, MaxSize: 1 << 20, PrefetchClient: cl, RemoteRoot: "/"})
			if err != nil {
				t.Fatal(err)
			}
			user := gofuse.Owner{Uid: uint32(os.Getuid()), Gid: uint32(os.Getgid())}
			f, err := New(Options{
				Extensions: []fs.Handler{readCache, local, base},
				Events:     bus, OwnerSet: true, Uid: user.Uid, Gid: user.Gid,
				AttrTTL: time.Second, EntryTTL: time.Second,
			})
			if err != nil {
				t.Fatal(err)
			}
			base.Attach(f.Ctx.DirCache.(core.NamespaceCache))
			f.rootTag, f.publishedReadClient = "/", cl
			f.publishedOpens = &publishedOpenCache{registered: func() bool { return true }, now: time.Now}
			f.publishedBatch = &publishedSmallBatch{root: binding, cache: readCache, overlay: true}
			f.viewLocalState = true
			callbacks := &viewRequestFS{inner: f}

			header := func(ino uint64) gofuse.InHeader {
				return gofuse.InHeader{NodeId: ino, Caller: gofuse.Caller{Owner: user}}
			}
			lookup := func(parent uint64, name string, want gofuse.Status) gofuse.EntryOut {
				t.Helper()
				h := header(parent)
				var out gofuse.EntryOut
				if got := callbacks.Lookup(nil, &h, name, &out); got != want {
					t.Fatalf("LOOKUP %q = %v, want %v", name, got, want)
				}
				return out
			}
			release := func(ino, fh uint64) {
				callbacks.Release(nil, &gofuse.ReleaseIn{InHeader: header(ino), Fh: fh})
			}
			open := func(ino uint64, want gofuse.Status) uint64 {
				t.Helper()
				var out gofuse.OpenOut
				got := callbacks.Open(nil, &gofuse.OpenIn{InHeader: header(ino), Flags: syscall.O_RDONLY}, &out)
				if got != want || (out.Fh != 0) != (want == gofuse.OK) {
					if out.Fh != 0 {
						release(ino, out.Fh)
					}
					t.Fatalf("OPEN inode %d = %v, handle %d, want %v", ino, got, out.Fh, want)
				}
				return out.Fh
			}
			read := func(ino, fh uint64, want string) {
				t.Helper()
				buf := make([]byte, len(want))
				result, status := callbacks.Read(nil, &gofuse.ReadIn{InHeader: header(ino), Fh: fh, Size: uint32(len(buf))}, buf)
				if status != gofuse.OK {
					t.Fatalf("READ inode %d = %v", ino, status)
				}
				defer result.Done()
				data, status := result.Bytes(buf)
				if status != gofuse.OK || string(data) != want {
					t.Fatalf("READ inode %d = %q, %v, want %q", ino, data, status, want)
				}
			}

			deps := lookup(gofuse.FUSE_ROOT_ID, "deps", gofuse.OK).NodeId
			dir := lookup(deps, "go", gofuse.OK).NodeId
			b := lookup(dir, "b", gofuse.OK)
			a := lookup(dir, "a", gofuse.OK)
			if a.NodeId == 0 || b.NodeId != a.NodeId || a.Nlink != 2 || b.Nlink != 2 {
				t.Fatalf("before takeover: a=%d (nlink %d), b=%d (nlink %d), expected one shared inode", a.NodeId, a.Nlink, b.NodeId, b.Nlink)
			}
			old := a.NodeId
			if path, ok := f.inodes.GetPath(old); !ok || path != binding+"/b" {
				t.Fatalf("old shared inode path = %q, want untouched alias b", path)
			}
			oldFH := open(old, gofuse.OK)
			t.Cleanup(func() {
				if oldFH != 0 {
					release(old, oldFH)
				}
			})
			before := remoteA.Load()
			routeLocal.Store(true)

			// A warm kernel dentry can still submit OPEN for this old node ID.
			open(old, gofuse.Status(syscall.ESTALE))
			if tc.missing {
				lookup(dir, "a", gofuse.ENOENT)
			} else {
				a := lookup(dir, "a", gofuse.OK)
				if a.NodeId == 0 || a.NodeId == old {
					t.Fatalf("overlay reused old published inode %d", old)
				}
				fh := open(a.NodeId, gofuse.OK)
				defer release(a.NodeId, fh)
				read(a.NodeId, fh, localContent)
			}
			if got := remoteA.Load(); got != before {
				t.Fatalf("an overlay-owned name fell through to remote: %d extra requests", got-before)
			}
			if tc.missing {
				if stat, err := cl.StatCtx(t.Context(), binding+"/a"); err != nil || stat.ResourceID != identity {
					t.Fatalf("same-name remote object disappeared: %v, %v", stat, err)
				}
			}

			fresh := lookup(dir, "b", gofuse.OK).NodeId
			if fresh == 0 || fresh == old {
				t.Fatalf("non-overlaid alias b still uses retired inode %d", old)
			}
			freshFH := open(fresh, gofuse.OK)
			defer release(fresh, freshFH)
			read(fresh, freshFH, remoteContent)

			// This fd had only selected a version before takeover; the body
			// is first requested after the old inode has lost both names.
			selectedBefore := selectedReads.Load()
			if tc.forgetFirst {
				callbacks.Forget(old, 2)
			}
			var attr gofuse.AttrOut
			if status := callbacks.GetAttr(nil, &gofuse.GetAttrIn{
				InHeader: header(old), Flags_: gofuse.FUSE_GETATTR_FH, Fh_: oldFH,
			}, &attr); status != gofuse.OK || attr.Size != uint64(len(remoteContent)) || attr.Mode&0o777 != 0o444 {
				t.Fatalf("GETATTR on the retired fd = %v, size %d, mode %#o", status, attr.Size, attr.Mode)
			}
			read(old, oldFH, remoteContent)
			if selectedReads.Load() != selectedBefore+1 {
				t.Fatal("old unread fd did not perform a context-pinned read")
			}
			release(old, oldFH)
			oldFH = 0
			if !tc.forgetFirst {
				callbacks.Forget(old, 2)
			}
			if _, found := f.inodes.GetEntry(old); found {
				t.Fatalf("retired inode %d survived RELEASE and FORGET", old)
			}
			f.inodes.mu.RLock()
			byID := f.inodes.byID[identity]
			f.inodes.mu.RUnlock()
			if byID != fresh || lookup(dir, "b", gofuse.OK).NodeId != fresh {
				t.Fatalf("reaping old inode removed live identity: byID=%d, want %d", byID, fresh)
			}
		})
	}
}
