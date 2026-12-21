package fuse

import (
	"bytes"
	"context"
	"encoding/binary"
	"path"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/dircache"
)

const fixtureFSID = "tnt_01arz3ndektsv4rrffq69g5fav"

func testBindingMap(t *testing.T, base *client.Client, root, fsID string) *atomic.Pointer[publishedBindings] {
	t.Helper()
	if base == nil {
		base = client.New("http://127.0.0.1:1", "fixture")
	}
	bindings, err := makePublishedBindings(base, map[string]string{root: fsID}, nil)
	if err != nil {
		t.Fatal(err)
	}
	p := new(atomic.Pointer[publishedBindings])
	p.Store(&bindings)
	return p
}

func TestBindingRefreshRetiresSubtreeAndClearsMisses(t *testing.T) {
	f := newTestFS(t, newMemCore())
	plan, paths := f.preparePathRefresh("/deps/go", "/deps")
	if !slices.Contains(plan.entries, viewCacheEntry{1, "deps"}) || len(paths) != 0 {
		t.Fatalf("first bind with missing ancestors: %+v, %v", plan, paths)
	}

	now := time.Now()
	deps := f.inodes.Lookup("/deps", true, 0, now)
	bindings := f.inodes.Lookup("/deps/go", true, 0, now)
	old := f.inodes.LookupWithIdentity("/deps/go/bin", "published_old", 1, false, 8, now)
	f.inodes.SetPublishedFSID(old, fixtureFSID)
	sibling := f.inodes.Lookup("/deps/go2", false, 0, now)
	f.Ctx.DirCache.Put("/deps", []fs.DirEntryInfo{{Name: "go", IsDir: true}})
	dc := f.Ctx.DirCache.(*dircache.DirCache)
	dc.MarkNegative("/deps/go", "missing")
	if _, got := dc.LookupNamespace("/deps/go", "missing"); got != fs.LookupNegative {
		t.Fatalf("could not prime the negative cache: %v", got)
	}
	dh := &dirHandle{path: "/deps/go", ino: bindings, entries: []fs.Entry{{Name: "bin"}}}
	f.dirs.put(1, dh)

	plan, paths = f.preparePathRefresh("/deps/go", "/deps/go")
	for _, entry := range []viewCacheEntry{{deps, "go"}, {bindings, "bin"}} {
		if !slices.Contains(plan.entries, entry) {
			t.Errorf("missing entry invalidation %+v", entry)
		}
	}
	if !slices.Contains(plan.inodes, old) || slices.Contains(plan.inodes, sibling) {
		t.Fatalf("incorrect affected inodes: %v", plan.inodes)
	}
	f.refreshPathCaches("/deps/go", "/deps/go", paths)
	if _, ok := f.Ctx.DirCache.Get("/deps"); ok {
		t.Fatal("parent listing was retained")
	}
	if _, got := dc.LookupNamespace("/deps/go", "missing"); got != fs.LookupNone {
		t.Fatalf("bound subtree's negative cache survived: %v", got)
	}
	if _, ok := f.inodes.GetPath(old); ok {
		t.Fatal("old inode still owns the path")
	}
	if _, ok := f.inodes.GetEntry(old); !ok {
		t.Fatal("old inode disappeared while still referenced")
	}
	got := f.inodes.LookupWithIdentity("/deps/go/bin", "published_new", 1, false, 8, now)
	f.inodes.SetPublishedFSID(got, fixtureFSID)
	if got == old {
		t.Fatal("new version reused the old inode")
	}
	if p, ok := f.dirHandlePath(dh); !ok || p != "/deps/go" || dh.bindingChange.Load() != dirBindingRetired {
		t.Fatal("old directory snapshot cannot continue")
	}
}

func TestBindingRefreshRewindsOrdinaryAncestor(t *testing.T) {
	for _, tc := range []struct {
		name, dir, resourceID string
	}{
		{name: "root", dir: "/"},
		{name: "parent", dir: "/deps", resourceID: "ordinary_parent"},
		{name: "parent without identity", dir: "/deps"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			core := newMemCore()
			core.paths[tc.dir] = &memEntry{isDir: true}
			core.paths[path.Join(tc.dir, "before")] = &memEntry{}
			f := newTestFS(t, core)
			f.bindings = testBindingMap(t, nil, "/deps/go", fixtureFSID)
			f.rootTag = "/"
			f.gvisorCompat = true
			ino := f.inodes.LookupWithIdentity(tc.dir, tc.resourceID, 2, true, 0, time.Now())
			if strings.HasPrefix(tc.resourceID, "published_") {
				f.inodes.SetPublishedFSID(ino, fixtureFSID)
			}
			h := gofuse.InHeader{NodeId: ino}
			var open gofuse.OpenOut
			if st := f.OpenDir(nil, &gofuse.OpenIn{InHeader: h}, &open); st != gofuse.OK {
				t.Fatalf("OpenDir = %v", st)
			}
			read := func(offset uint64, want []string) {
				t.Helper()
				buf := make([]byte, 4096)
				in := &gofuse.ReadIn{InHeader: h, Fh: open.Fh, Offset: offset}
				if st := f.ReadDir(nil, in, gofuse.NewDirEntryList(buf, offset)); st != gofuse.OK {
					t.Fatalf("ReadDir at offset %d = %v", offset, st)
				}
				if names := parseDirentNames(buf); !slices.Equal(names, want) {
					t.Fatalf("ReadDir at offset %d returned %v, want %v", offset, names, want)
				}
			}
			read(0, []string{".", "..", "before"})
			bindingPath := path.Join(tc.dir, "binding-visible", "tool")
			core.paths[bindingPath] = &memEntry{isDir: true}
			_, retired := f.preparePathRefresh(bindingPath, bindingPath)
			f.refreshPathCaches(bindingPath, bindingPath, retired)
			read(2, []string{"before"})
			read(0, []string{".", "..", "before", "binding-visible"})
		})
	}
}

func TestPublishedDirOpenPinsUnreadSnapshot(t *testing.T) {
	for _, tc := range []struct {
		name, directoryID string
		entries           []fs.Entry
	}{
		{"with identity", "published_dir_1", []fs.Entry{{Name: "only-in-l1", Attr: fs.Attr{Kind: fs.KindFile, ResourceID: "published_file_1", PublishedFSID: fixtureFSID}}}},
		{"projected binding root", "", []fs.Entry{{Name: "only-in-l1", Attr: fs.Attr{Kind: fs.KindFile, ResourceID: "published_file_1", PublishedFSID: fixtureFSID}}}},
		{"empty directory", "published_dir_1", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const dir = "/deps/go"
			entries := tc.entries
			var lists int
			f := newTestFS(t, newMemCore(), fs.HandlerFunc(func(ctx context.Context, op *fs.Op, next fs.Next) (fs.Result, error) {
				if op.Kind != fs.OpList || op.Path != dir {
					return next(ctx, op)
				}
				lists++
				return fs.Result{Entries: entries}, nil
			}))
			f.bindings = testBindingMap(t, nil, "/deps/go", fixtureFSID)
			f.rootTag = "/"
			f.inodes.Lookup("/deps", true, 0, time.Now())
			oldInode := f.inodes.LookupWithIdentity(dir, tc.directoryID, 2, true, 0, time.Now())
			if tc.directoryID != "" {
				f.inodes.SetPublishedFSID(oldInode, fixtureFSID)
			}
			if tc.directoryID == "" {
				var out gofuse.EntryOut
				f.fillEntryOut(dir, &fs.Attr{Kind: fs.KindDir, Nlink: 2, Mtime: time.Unix(0, 0)}, true, &out)
				oldInode = out.NodeId
			}
			open := func(ino uint64) gofuse.OpenOut {
				t.Helper()
				var out gofuse.OpenOut
				if st := f.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: ino}}, &out); st != gofuse.OK {
					t.Fatalf("OpenDir = %v", st)
				}
				return out
			}
			read := func(ino, fh uint64, name string) {
				t.Helper()
				buf := make([]byte, 4096)
				out := gofuse.NewDirEntryList(buf, 0)
				if st := f.ReadDirPlus(nil, &gofuse.ReadIn{InHeader: gofuse.InHeader{NodeId: ino}, Fh: fh}, out); st != gofuse.OK {
					t.Fatalf("ReadDirPlus = %v", st)
				}
				if name != "" && !bytes.Contains(buf, []byte(name)) {
					t.Fatalf("listing does not contain %q", name)
				}
				if name == "" && out.Offset != 2 {
					t.Fatalf("empty directory returned entries after . and ..: offset %d", out.Offset)
				}
			}
			old := open(oldInode)
			f.events.Emit(fs.Event{Kind: fs.EventUnverified, Path: "/"})
			entries = []fs.Entry{{Name: "only-in-l2", Attr: fs.Attr{Kind: fs.KindFile, ResourceID: "published_file_2", PublishedFSID: fixtureFSID}}}
			_, paths := f.preparePathRefresh(dir, dir)
			f.refreshPathCaches(dir, dir, paths)
			newInode := f.inodes.LookupWithIdentity(dir, "published_dir_2", 2, true, 0, time.Now())
			f.inodes.SetPublishedFSID(newInode, fixtureFSID)
			fresh := open(newInode)
			read(newInode, fresh.Fh, "only-in-l2")
			oldName := ""
			if len(tc.entries) != 0 {
				oldName = tc.entries[0].Name
			}
			read(oldInode, old.Fh, oldName)
			if lists != 2 {
				t.Fatalf("listed %d times, want one list per open", lists)
			}
			if _, ok := f.inodes.GetInode(dir + "/only-in-l1"); ok {
				t.Fatal("old snapshot populated the current inode table")
			}
		})
	}
}

func TestPublishedDirOldPageDoesNotInstallInodesAfterLocalRebind(t *testing.T) {
	for _, plus := range []bool{false, true} {
		name := "READDIR"
		if plus {
			name = "READDIRPLUS"
		}
		t.Run(name, func(t *testing.T) {
			f := newTestFS(t, newMemCore())
			ino := f.inodes.LookupWithIdentity("/deps", "local_dir", 2, true, 0, time.Now())
			firstOld := f.inodes.LookupWithIdentity("/deps/go", "published_dir_1", 2, true, 0, time.Now())
			f.inodes.SetPublishedFSID(firstOld, fixtureFSID)
			dh := &dirHandle{path: "/deps", ino: ino, entries: []fs.Entry{
				{Name: "go", Ino: firstOld, Attr: fs.Attr{Kind: fs.KindDir, ResourceID: "published_dir_1", PublishedFSID: fixtureFSID}},
				{Name: "tool", Attr: fs.Attr{Kind: fs.KindFile, ResourceID: "published_file_1", PublishedFSID: fixtureFSID}},
			}}
			f.dirs.put(1, dh)
			// A lookup can refresh a name before the old page is replayed.
			freshDir := f.inodes.LookupWithIdentity("/deps/go", "published_dir_2", 2, true, 0, time.Now())
			f.inodes.SetPublishedFSID(freshDir, fixtureFSID)
			freshFile := f.inodes.LookupWithIdentity("/deps/tool", "published_file_2", 1, false, 8, time.Now())
			f.inodes.SetPublishedFSID(freshFile, fixtureFSID)
			if freshDir == firstOld {
				t.Fatal("revalidated directory reused the old inode")
			}
			buf := make([]byte, 4096)
			out := gofuse.NewDirEntryList(buf, 2)
			in := &gofuse.ReadIn{InHeader: gofuse.InHeader{NodeId: ino}, Fh: 1, Offset: 2}
			read := f.ReadDir
			if plus {
				read = f.ReadDirPlus
			}
			if st := read(nil, in, out); st != gofuse.OK || !bytes.Contains(buf, []byte("tool")) {
				t.Fatalf("old page was not enumerated: status %v, offset %d", st, out.Offset)
			}
			if got, _ := f.inodes.GetInode("/deps/go"); got != freshDir {
				t.Fatalf("old page remapped directory from %d to %d", freshDir, got)
			}
			if got, _ := f.inodes.GetInode("/deps/tool"); got != freshFile {
				t.Fatalf("old page remapped file from %d to %d", freshFile, got)
			}
			if old, ok := f.inodes.GetEntry(firstOld); !ok || old.Nlookup != 1 {
				t.Fatalf("old page republished its inode: %+v", old)
			}
		})
	}
}

func TestOrdinaryDirOldPageDoesNotReplaceFreshBindingLookup(t *testing.T) {
	for _, tc := range []struct {
		name string
		plus bool
	}{
		{name: "READDIR"},
		{name: "READDIRPLUS", plus: true},
	} {
		for _, emitted := range []bool{false, true} {
			rowState := "unresolved"
			if emitted {
				rowState = "previously emitted"
			}
			t.Run(tc.name+"/"+rowState, func(t *testing.T) {
				const dir, child = "/deps", "tools"
				childPath := path.Join(dir, child)
				attr := fs.Attr{Kind: fs.KindDir, Mode: 0o755, ResourceID: "ordinary_tools"}
				f := newTestFS(t, newMemCore(), fs.HandlerFunc(func(ctx context.Context, op *fs.Op, next fs.Next) (fs.Result, error) {
					switch {
					case op.Kind == fs.OpList && op.Path == dir:
						return fs.Result{Entries: []fs.Entry{{Name: child, Attr: attr}}}, nil
					case op.Kind == fs.OpLookup && op.Path == childPath:
						return fs.Result{Attr: &attr}, nil
					default:
						return next(ctx, op)
					}
				}))
				ino := f.inodes.LookupWithIdentity(dir, "ordinary_parent", 2, true, 0, time.Now())
				h := gofuse.InHeader{NodeId: ino}
				lookup := func() uint64 {
					t.Helper()
					var out gofuse.EntryOut
					if st := f.Lookup(nil, &h, child, &out); st != gofuse.OK {
						t.Fatalf("Lookup = %v", st)
					}
					return out.NodeId
				}
				old := lookup()
				var open gofuse.OpenOut
				if st := f.OpenDir(nil, &gofuse.OpenIn{InHeader: h}, &open); st != gofuse.OK {
					t.Fatalf("OpenDir = %v", st)
				}
				read := f.ReadDir
				if tc.plus {
					read = f.ReadDirPlus
				}
				in := &gofuse.ReadIn{InHeader: h, Fh: open.Fh}
				buf := make([]byte, 4096)
				first := buf[:0]
				if emitted {
					in.Offset = 2
					first = buf
				}
				if st := read(nil, in, gofuse.NewDirEntryList(first, in.Offset)); st != gofuse.OK {
					t.Fatalf("initial read = %v", st)
				}
				oldLookups := f.inodes.LookupCount(old)
				attr.ResourceID = "published_tools"
				attr.PublishedFSID = fixtureFSID
				fresh := lookup()
				if fresh == old {
					t.Fatal("binding lookup reused the ordinary inode")
				}
				clear(buf)
				in.Offset = 2
				out := gofuse.NewDirEntryList(buf, in.Offset)
				if st := read(nil, in, out); st != gofuse.OK || out.Offset != 3 || !bytes.Contains(buf, []byte(child)) {
					t.Fatalf("snapshot name missing after binding: status %v, offset %d", st, out.Offset)
				}
				if got, _ := f.inodes.GetInode(childPath); got != fresh {
					t.Fatalf("replay changed the live inode from %d to %d", fresh, got)
				}
				if got := f.inodes.LookupCount(old); got != oldLookups {
					t.Fatalf("replay added references to the old inode: %d, want %d", got, oldLookups)
				}
				// READDIR starts with dirent.ino and READDIRPLUS with EntryOut.NodeId.
				want := uint64(gofuse.FUSE_UNKNOWN_INO)
				if tc.plus {
					want = 0
				}
				if got := binary.NativeEndian.Uint64(buf); got != want {
					t.Fatalf("replay returned inode %d, want %d for a name-only result", got, want)
				}
			})
		}
	}
}

func TestOrdinaryDirOpenWithPublishedReads(t *testing.T) {
	core := newMemCore()
	core.paths["/local"] = &memEntry{isDir: true}
	f := newTestFS(t, core)
	f.bindings = testBindingMap(t, nil, "/deps/go", fixtureFSID)
	f.rootTag = "/"
	for _, id := range []string{"local_dir", ""} {
		ino := f.inodes.LookupWithIdentity("/local", id, 2, true, 0, time.Now())
		var out gofuse.OpenOut
		h := gofuse.InHeader{NodeId: ino}
		if st := f.OpenDir(nil, &gofuse.OpenIn{InHeader: h}, &out); st != gofuse.OK {
			t.Fatalf("OpenDir = %v", st)
		}
		dh, _ := f.dirs.get(out.Fh)
		if id != "" && dh.entries != nil {
			t.Fatal("opening an ordinary directory with known identity eagerly listed it")
		}
		f.inodes.RemoveDirLink("/local")
		in := &gofuse.ReadIn{InHeader: h, Fh: out.Fh}
		if st := f.ReadDir(nil, in, gofuse.NewDirEntryList(make([]byte, 4096), 0)); st != gofuse.ENOENT {
			t.Fatalf("removed ordinary directory listed with status %v", st)
		}
		f.ReleaseDir(&gofuse.ReleaseIn{InHeader: h, Fh: out.Fh})
	}
}

func TestOrdinaryDirWithoutIdentityRewindsWithPublishedReads(t *testing.T) {
	core := newMemCore()
	core.paths["/local"] = &memEntry{isDir: true}
	core.paths["/local/old"] = &memEntry{}
	f := newTestFS(t, core)
	f.bindings = testBindingMap(t, nil, "/deps/go", fixtureFSID)
	f.rootTag = "/"
	f.gvisorCompat = true
	ino := f.inodes.Lookup("/local", true, 0, time.Now())
	h := gofuse.InHeader{NodeId: ino}
	var open gofuse.OpenOut
	if st := f.OpenDir(nil, &gofuse.OpenIn{InHeader: h}, &open); st != gofuse.OK {
		t.Fatalf("OpenDir = %v", st)
	}
	read := func(want string) {
		t.Helper()
		buf := make([]byte, 4096)
		in := &gofuse.ReadIn{InHeader: h, Fh: open.Fh}
		if st := f.ReadDir(nil, in, gofuse.NewDirEntryList(buf, 0)); st != gofuse.OK || !bytes.Contains(buf, []byte(want)) {
			t.Fatalf("ReadDir = %v, missing %q", st, want)
		}
	}
	read("old")
	delete(core.paths, "/local/old")
	core.paths["/local/new"] = &memEntry{}
	read("new")
	f.events.Emit(fs.Event{Kind: fs.EventUnverified, Path: "/"})
	delete(core.paths, "/local/new")
	core.paths["/local/after-reset"] = &memEntry{}
	read("after-reset")
}

func TestPublishedDirOpenAcceptsRetryAfterUnverifiedEvent(t *testing.T) {
	const dir = "/deps/go"
	var f *FS
	lists := 0
	handler := fs.HandlerFunc(func(ctx context.Context, op *fs.Op, next fs.Next) (fs.Result, error) {
		if op.Kind != fs.OpList || op.Path != dir {
			return next(ctx, op)
		}
		lists++
		name := "current"
		if lists == 1 {
			f.events.Emit(fs.Event{Kind: fs.EventUnverified, Path: "/"})
			name = "discarded"
		}
		return fs.Result{Entries: []fs.Entry{{Name: name, Attr: fs.Attr{Kind: fs.KindFile}}}}, nil
	})
	f = newTestFS(t, newMemCore(), handler)
	f.bindings = testBindingMap(t, nil, "/deps/go", fixtureFSID)
	f.rootTag = "/"
	ino := f.inodes.LookupWithIdentity(dir, "published_dir", 2, true, 0, time.Now())
	f.inodes.SetPublishedFSID(ino, fixtureFSID)
	h := gofuse.InHeader{NodeId: ino}
	var opened gofuse.OpenOut
	if st := f.OpenDir(nil, &gofuse.OpenIn{InHeader: h}, &opened); st != gofuse.OK || opened.Fh == 0 {
		t.Fatalf("OPENDIR after retry = %v (fh=%d)", st, opened.Fh)
	}
	defer f.ReleaseDir(&gofuse.ReleaseIn{InHeader: h, Fh: opened.Fh})
	buf := make([]byte, 4096)
	if st := f.ReadDir(nil, &gofuse.ReadIn{InHeader: h, Fh: opened.Fh}, gofuse.NewDirEntryList(buf, 0)); st != gofuse.OK ||
		!bytes.Contains(buf, []byte("current")) || bytes.Contains(buf, []byte("discarded")) || lists != 2 {
		t.Fatalf("wrong snapshot after retry: status=%v, lists=%d, names=%v", st, lists, parseDirentNames(buf))
	}
}

// Hand-built handler fixtures use the same explicit terminal as buildViewRuntime.
// HEAD-specific tests suppress the combined lookup to exercise the stat path.
func installPublishedTestRoute(t *testing.T, f *FS, c *client.Client, root string, combined bool) {
	t.Helper()
	f.rootTag = "/"
	f.bindings = testBindingMap(t, c, root, fixtureFSID)
	f.publishedOverlayRoutes = true
	handlers := f.chain.Handlers()
	route := fs.HandlerFunc(func(ctx context.Context, op *fs.Op, _ fs.Next) (fs.Result, error) {
		if !combined {
			op.LookupSnapshot = nil
		}
		return f.routePublishedBinding(ctx, op, f.chain.Dispatch)
	})
	var err error
	f.bindingChain, err = fs.NewChain(append(handlers[:len(handlers)-1], route)...)
	if err != nil {
		t.Fatal(err)
	}
}

const fixturePrefix = "/v1/published-fs/" + fixtureFSID + "/v1/fs"

func TestPublishedInodeVersionIsolation(t *testing.T) {
	f := newTestFS(t, newMemCore())
	const id = "opaque"
	lookup := func(path, version string) uint64 {
		var out gofuse.EntryOut
		f.fillEntryOut(path, &fs.Attr{Kind: fs.KindFile, ResourceID: id, PublishedFSID: version, Nlink: 2}, false, &out)
		return out.NodeId
	}
	main := lookup("/local", "")
	ready := make(chan uint64, 1)
	go func() { ready <- lookup("/deps/a", "A") }()
	b := lookup("/other/b", "B")
	a := <-ready
	if main == a || main == b || a == b {
		t.Fatalf("shared inode across drives: main=%d A=%d B=%d", main, a, b)
	}
	if lookup("/deps/link", "A") != a || lookup("/deps/a", "B") != b {
		t.Fatal("same-version hardlink or replacement resolved to the wrong inode")
	}
	if lookup("/deps/link", "A") != a || lookup("/local", "") != main {
		t.Fatal("switching one alias changed an unrelated path")
	}
	row := fs.Attr{Kind: fs.KindFile, ResourceID: id, PublishedFSID: "A"}
	if got, _, _, _, _ := f.inodes.EnsureInodeFromListing("/deps/a", &row, 0); got != a {
		t.Fatalf("listing inode = %d, want A inode %d", got, a)
	}
	if lookup("/deps/a", "") != main || lookup("/other/b", "B") != b {
		t.Fatal("return to Main lost the live version index")
	}
}
