//go:build linux || darwin

package fuse

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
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
		identity      = "published_shared_l1"
		remoteContent = "L1-source"
		localContent  = "LOCAL-src"

		contextHeader = "X-Drive9-Read-Context"
		apiKey        = "consumer-key"
	)
	for _, tc := range []struct {
		name          string
		forgetFirst   bool
		missing       bool
		accessFirst   bool
		aliasInFlight bool
		ordinaryMount bool
		openInFlight  bool
	}{
		{name: "release then forget"},
		{name: "ordinary mount without staging caches", ordinaryMount: true},
		{name: "live alias added during open", ordinaryMount: true, openInFlight: true},
		{name: "access then forget then release", forgetFirst: true, accessFirst: true},
		{name: "access with routed absence", forgetFirst: true, missing: true, accessFirst: true},
		{name: "live alias added during access", accessFirst: true, aliasInFlight: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var remoteA, headB, headDir, selectedReads atomic.Int32
			openReached, resumeOpen := make(chan struct{}), make(chan struct{})
			releaseOpen := sync.OnceFunc(func() { close(resumeOpen) })
			defer releaseOpen()
			var holdOpen atomic.Bool
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "Bearer "+apiKey {
					t.Errorf("unexpected credentials for %s %s", r.Method, r.URL.Path)
					w.WriteHeader(http.StatusUnauthorized)
					return
				}
				if strings.HasPrefix(r.URL.Path, fixturePrefix) {
					w.Header().Set("X-Drive9-Published-FS-ID", fixtureFSID)
					if r.Header.Get(contextHeader) != "" {
						t.Error("unexpected read context")
					}
				}
				switch r.URL.Path {
				case "/v1/status":
					if r.Method != http.MethodGet {
						t.Errorf("unexpected status request: %s", r.Method)
						w.WriteHeader(http.StatusMethodNotAllowed)
						return
					}
					_, _ = io.WriteString(w, `{"tenant_id":"consumer-C"}`)
				case "/v1/fs/deps", fixturePrefix + "/":
					if r.Method != http.MethodHead {
						t.Errorf("unexpected directory request: %s %s", r.Method, r.URL.Path)
						w.WriteHeader(http.StatusMethodNotAllowed)
						return
					}
					w.Header().Set("X-Dat9-IsDir", "true")
					w.Header().Set("X-Dat9-Mode", "365") // 0555
					if r.URL.Path == fixturePrefix+"/" {
						headDir.Add(1)
						w.Header().Set("X-Dat9-Resource-ID", "published_directory")
					}
				case fixturePrefix + "/a", fixturePrefix + "/b":
					if r.URL.Path == fixturePrefix+"/a" {
						remoteA.Add(1)
					} else if r.Method == http.MethodHead {
						headB.Add(1)
					}
					w.Header().Set("X-Dat9-Mode", "288") // 0440
					w.Header().Set("X-Dat9-Resource-ID", identity)
					w.Header().Set("X-Dat9-Nlink", "2")
					w.Header().Set("X-Dat9-Revision", "7")
					w.Header().Set("ETag", strconv.Quote(identity))
					if r.Method == http.MethodGet {
						switch r.Header.Get("If-Match") {
						case "":
							if holdOpen.Swap(false) {
								close(openReached)
								<-resumeOpen
							}
							wantRange := "bytes=0-" + strconv.Itoa(len(remoteContent)-1)
							if tc.ordinaryMount {
								wantRange = "bytes=0-0"
							}
							if got := r.Header.Get("Range"); got != wantRange {
								t.Errorf("selection Range = %q, want %q", got, wantRange)
							}
							// A short reply supplies the pin and leaves the full
							// first cache block cold for the unread-descriptor check.
							w.Header().Set("Content-Range", "bytes 0-0/"+strconv.Itoa(len(remoteContent)))
							w.Header().Set("Content-Length", "1")

							w.WriteHeader(http.StatusPartialContent)
							_, _ = io.WriteString(w, remoteContent[:1])
							return
						case strconv.Quote(identity):
							selectedReads.Add(1)
							if r.Header.Get("If-Match") != strconv.Quote(identity) {
								t.Errorf("pinned If-Match = %q", r.Header.Get("If-Match"))
							}
						default:
							t.Errorf("unselected published read: %s", r.URL.Path)
							w.WriteHeader(http.StatusPreconditionFailed)
							return
						}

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
				image, err := localize.NewOverlay(localRoot).OpenFile(binding+"/a", syscall.O_CREAT|syscall.O_EXCL|syscall.O_WRONLY, 0o640)
				if err != nil {
					t.Fatal(err)
				}
				// Fix the fixture mode independently of the runner's umask.
				if err := image.Chmod(0o640); err != nil {
					_ = image.Close()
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
			user := gofuse.Owner{Uid: 1001, Gid: 2001}
			var holdAccess atomic.Bool
			accessReached, accessContinue := make(chan struct{}), make(chan struct{})
			resumeAccess := sync.OnceFunc(func() { close(accessContinue) })
			t.Cleanup(resumeAccess)
			gate := fs.HandlerFunc(func(ctx context.Context, op *fs.Op, next fs.Next) (fs.Result, error) {
				if op.Kind == fs.OpGetAttr && op.Path == binding+"/b" && holdAccess.Swap(false) {
					close(accessReached)
					<-accessContinue
				}
				return next(ctx, op)
			})
			f, err := New(Options{
				Extensions: []fs.Handler{gate, readCache, local, base},
				Events:     bus, OwnerSet: true, Uid: user.Uid, Gid: user.Gid,
				AttrTTL: time.Second, EntryTTL: time.Second,
			})
			if err != nil {
				t.Fatal(err)
			}
			base.Attach(f.Ctx.DirCache.(core.NamespaceCache))
			installPublishedTestRoute(t, f, cl, binding, false)
			f.publishedOverlayRoutes = true
			if !tc.ordinaryMount {
				f.publishedOpens = &publishedOpenCache{now: time.Now}
				f.publishedBatch = &publishedSmallBatch{cache: readCache, overlay: true}
			}
			f.viewLocalState = true
			callbacks := &viewRequestFS{inner: f}

			header := func(ino uint64) gofuse.InHeader {
				return gofuse.InHeader{NodeId: ino, Caller: gofuse.Caller{Owner: user}}
			}
			access := func(ino uint64, caller gofuse.Owner, mask uint32, want gofuse.Status) {
				t.Helper()
				in := &gofuse.AccessIn{
					InHeader: gofuse.InHeader{NodeId: ino, Caller: gofuse.Caller{Owner: caller}},
					Mask:     mask,
				}
				if got := callbacks.Access(nil, in); got != want {
					t.Fatalf("ACCESS inode %d as %d:%d with mask %#o = %v, want %v",
						ino, caller.Uid, caller.Gid, mask, got, want)
				}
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
			if tc.accessFirst {
				before := headDir.Load()
				for range 4 {
					access(dir, user, 0b101, gofuse.OK)
					access(dir, user, 0b010, gofuse.EACCES)
				}
				if got := headDir.Load() - before; got != 0 {
					t.Fatalf("8 warm directory ACCESS callbacks issued %d target HEADs", got)
				}
			}
			b := lookup(dir, "b", gofuse.OK)
			if !tc.aliasInFlight && !tc.openInFlight {
				a := lookup(dir, "a", gofuse.OK)
				if a.NodeId == 0 || b.NodeId != a.NodeId || a.Nlink != 2 || b.Nlink != 2 {
					t.Fatalf("before takeover: a=%d (nlink %d), b=%d (nlink %d), expected one shared inode", a.NodeId, a.Nlink, b.NodeId, b.Nlink)
				}
			}
			old := b.NodeId
			if path, ok := f.inodes.GetPath(old); !ok || path != binding+"/b" {
				t.Fatalf("old shared inode path = %q, want untouched alias b", path)
			}
			oldFH := open(old, gofuse.OK)
			t.Cleanup(func() {
				if oldFH != 0 {
					release(old, oldFH)
				}
			})
			if tc.openInFlight {
				holdOpen.Store(true)
				type openResult struct {
					fh     uint64
					status gofuse.Status
				}
				done := make(chan openResult, 1)
				go func() {
					var out gofuse.OpenOut
					status := callbacks.Open(nil, &gofuse.OpenIn{InHeader: header(old), Flags: syscall.O_RDONLY}, &out)
					done <- openResult{out.Fh, status}
				}()
				select {
				case <-openReached:
				case got := <-done:
					t.Fatalf("OPEN returned before reaching selection: %+v", got)
				case <-time.After(5 * time.Second):
					t.Fatal("OPEN did not reach selection")
				}
				if a := lookup(dir, "a", gofuse.OK); a.NodeId != old {
					t.Fatalf("concurrent alias inode = %d, want %d", a.NodeId, old)
				}
				routeLocal.Store(true)
				releaseOpen()
				select {
				case got := <-done:
					if got.status != gofuse.Status(syscall.ESTALE) || got.fh != 0 {
						t.Fatalf("opening with an unverified alias returned %+v", got)
					}
				case <-time.After(5 * time.Second):
					t.Fatal("OPEN did not finish after selection")
				}
			}
			oldOwner := gofuse.Owner{Uid: 9001, Gid: 9901}
			f.inodes.UpdateOwner(old, oldOwner.Uid, oldOwner.Gid, true, true)
			before := remoteA.Load()
			var invalidated []string
			f.onInvalidateEntry = func(parent uint64, name string) {
				if parent == dir {
					invalidated = append(invalidated, name)
				}
			}
			routeLocal.Store(true)

			// The caller supplies the former shared node ID. The preferred
			// remote alias is still b when the first post-takeover operation runs.
			if tc.accessFirst {
				headBefore := headB.Load()
				if tc.aliasInFlight {
					holdAccess.Store(true)
					result := make(chan gofuse.Status, 1)
					go func() {
						result <- callbacks.Access(nil, &gofuse.AccessIn{InHeader: header(old), Mask: 0b100})
					}()
					select {
					case <-accessReached:
					case got := <-result:
						t.Fatalf("ACCESS returned %v before seeing the changed live alias set", got)
					case <-time.After(5 * time.Second):
						t.Fatal("ACCESS did not reach the alias-fence fixture")
					}
					if ino := f.inodes.lookupWithFSID(binding+"/a", identity, fixtureFSID, 2, false, int64(len(remoteContent)), time.Time{}); ino != old {
						t.Fatalf("adding alias a produced node %d, want old node %d", ino, old)
					}
					resumeAccess()
					select {
					case got := <-result:
						if got != gofuse.Status(syscall.ESTALE) {
							t.Fatalf("ACCESS after adding a live alias = %v, want ESTALE", got)
						}
					case <-time.After(5 * time.Second):
						t.Fatal("ACCESS did not finish after checking the new alias")
					}
				} else {
					access(old, user, 0b100, gofuse.Status(syscall.ESTALE))
				}
				if got := headB.Load() - headBefore; got != 0 {
					t.Fatalf("first ACCESS on old shared inode issued %d HEADs for warm b", got)
				}
			} else {
				open(old, gofuse.Status(syscall.ESTALE))
			}
			f.onInvalidateEntry = nil
			slices.Sort(invalidated)
			if !slices.Equal(invalidated, []string{"a", "b"}) {
				t.Fatalf("after first operation invalidated %v, want both aliases", invalidated)
			}
			f.inodes.mu.RLock()
			indexA, indexB, indexID := f.inodes.byPath[binding+"/a"], f.inodes.byPath[binding+"/b"], f.inodes.byID[inodeIdentity{fixtureFSID, identity}]
			f.inodes.mu.RUnlock()
			if indexA != 0 || indexB != 0 || indexID != 0 {
				t.Fatalf("after first operation old inode points remain: a=%d b=%d identity=%d", indexA, indexB, indexID)
			}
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
				if tc.accessFirst {
					access(a.NodeId, user, 0b100, gofuse.OK)
					access(a.NodeId, oldOwner, 0b100, gofuse.EACCES)

					localOwner := gofuse.Owner{Uid: 1201, Gid: 2201}
					localGroup := gofuse.Owner{Uid: 1202, Gid: localOwner.Gid}
					f.inodes.UpdateOwner(a.NodeId, localOwner.Uid, localOwner.Gid, true, true)
					access(a.NodeId, localOwner, 0b100, gofuse.OK)
					access(a.NodeId, localGroup, 0b100, gofuse.OK)
					access(a.NodeId, user, 0b100, gofuse.EACCES)
					access(a.NodeId, oldOwner, 0b100, gofuse.EACCES)

					backing := localize.NewOverlay(localRoot)
					if err := backing.Chmod(binding+"/a", 0); err != nil {
						t.Fatal(err)
					}
					access(a.NodeId, localOwner, 0b100, gofuse.EACCES)
					access(a.NodeId, localGroup, 0b100, gofuse.EACCES)

					if err := backing.Remove(binding + "/a"); err != nil {
						t.Fatal(err)
					}
					access(a.NodeId, localOwner, 0b100, gofuse.ENOENT)
					lookup(dir, "a", gofuse.ENOENT)
				}
			}
			if got := remoteA.Load(); got != before {
				t.Fatalf("an overlay-owned name fell through to remote: %d extra requests", got-before)
			}
			if tc.missing {
				boundFS, rel, _ := f.bindingScope(binding + "/a")
				if stat, err := boundFS.client.StatCtx(t.Context(), rel); err != nil || stat.ResourceID != identity {
					t.Fatalf("same-name remote object disappeared: %v, %v", stat, err)
				}
			}

			fresh := lookup(dir, "b", gofuse.OK).NodeId
			if fresh == 0 || fresh == old {
				t.Fatalf("non-overlaid alias b still uses retired inode %d", old)
			}
			if tc.accessFirst {
				before := headB.Load()
				access(fresh, user, 0b100, gofuse.OK)
				access(fresh, gofuse.Owner{Uid: 3001, Gid: user.Gid}, 0b100, gofuse.OK)
				access(fresh, oldOwner, 0b100, gofuse.EACCES)
				if got := headB.Load() - before; got != 0 {
					t.Fatalf("warm ACCESS of b issued %d extra HEADs", got)
				}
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
			}, &attr); status != gofuse.OK || attr.Size != uint64(len(remoteContent)) || attr.Mode&0o777 != 0o440 {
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
			byID := f.inodes.byID[inodeIdentity{fixtureFSID, identity}]
			f.inodes.mu.RUnlock()
			if byID != fresh || lookup(dir, "b", gofuse.OK).NodeId != fresh {
				t.Fatalf("reaping old inode removed live identity: byID=%d, want %d", byID, fresh)
			}
		})
	}
}
