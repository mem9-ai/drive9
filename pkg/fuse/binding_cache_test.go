package fuse

import (
	"slices"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/dircache"
)

func TestBindingRefreshRetiresSubtreeAndClearsMisses(t *testing.T) {
	f := newTestFS(t, newMemCore())
	plan, paths := f.prepareBindingRefresh("/deps/go")
	if !slices.Contains(plan.entries, viewCacheEntry{1, "deps"}) || len(paths) != 0 {
		t.Fatalf("first bind with missing ancestors: %+v, %v", plan, paths)
	}

	now := time.Now()
	deps := f.inodes.Lookup("/deps", true, 0, now)
	tools := f.inodes.Lookup("/deps/go", true, 0, now)
	old := f.inodes.LookupWithIdentity("/deps/go/bin", "bound_old", 1, false, 8, now)
	sibling := f.inodes.Lookup("/deps/go2", false, 0, now)
	f.Ctx.DirCache.Put("/deps", []fs.DirEntryInfo{{Name: "go", IsDir: true}})
	dc := f.Ctx.DirCache.(*dircache.DirCache)
	dc.MarkNegative("/deps/go", "missing")
	if _, got := dc.LookupNamespace("/deps/go", "missing"); got != fs.LookupNegative {
		t.Fatalf("could not prime the negative cache: %v", got)
	}
	dh := &dirHandle{path: "/deps/go", ino: tools, entries: []fs.Entry{{Name: "bin"}}}
	f.dirs.put(1, dh)

	plan, paths = f.prepareBindingRefresh("/deps/go")
	for _, entry := range []viewCacheEntry{{1, "deps"}, {deps, "go"}, {tools, "bin"}} {
		if !slices.Contains(plan.entries, entry) {
			t.Errorf("missing entry invalidation %+v", entry)
		}
	}
	if !slices.Contains(plan.inodes, old) || slices.Contains(plan.inodes, sibling) {
		t.Fatalf("incorrect affected inodes: %v", plan.inodes)
	}
	f.refreshBindingCaches("/deps/go", paths)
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
	if got := f.inodes.LookupWithIdentity("/deps/go/bin", "bound_new", 1, false, 8, now); got == old {
		t.Fatal("new version reused the old inode")
	}
	if p, ok := f.dirHandlePath(dh); !ok || p != "/deps/go" || !dh.bindingChanged.Load() {
		t.Fatal("old directory snapshot cannot continue")
	}
}
