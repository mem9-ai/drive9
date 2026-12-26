package published

import (
	"context"
	"errors"
	"os"
	"sync"
	"testing"

	"github.com/mem9-ai/drive9/pkg/inofs"
	"github.com/mem9-ai/drive9/pkg/inofs/extensions/writeback"
)

func requireErr(t *testing.T, what string, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("%s = %v, want %v", what, err, want)
	}
}

func TestPublishedMutationGuardsAndPriority(t *testing.T) {
	ctx := context.Background()

	t.Run("published structure and real ancestor rules", func(t *testing.T) {
		main := newFakeMain()
		outer := seedMainDir(t, main, inofs.RootIno, "outer")
		oldP := seedMainDir(t, main, outer.Ino, "go")
		seedFile(t, main.mem, oldP.Ino, "old-inside.txt", "old")
		other := seedFile(t, main.mem, outer.Ino, "other.txt", "other")
		rootOther := seedFile(t, main.mem, inofs.RootIno, "root-other.txt", "root-other")

		branch := newFakeBranch()
		seedFile(t, branch.mem, inofs.RootIno, "tool.txt", "tool")
		if _, err := branch.mem.Mkdir(ctx, inofs.RootIno, "sub", 0o755); err != nil {
			t.Fatalf("branch Mkdir sub: %v", err)
		}
		readOnly := NewReadOnlyState(false)
		r := newTestRouter(t, main, func(cfg *Config) { cfg.ReadOnly = readOnly }, branch)
		bindTestTarget(t, r, branch, "/outer/go")

		outerAttr, err := r.Lookup(ctx, inofs.RootIno, "outer")
		if err != nil || outerAttr.Ino != outer.Ino {
			t.Fatalf("Lookup outer = (%+v, %v), want Main ino %d", outerAttr, err, outer.Ino)
		}
		pRoot, err := r.Lookup(ctx, outer.Ino, "go")
		if err != nil || !inofs.IsPublishedIno(pRoot.Ino) {
			t.Fatalf("Lookup P root = (%+v, %v)", pRoot, err)
		}
		tool, err := r.Lookup(ctx, pRoot.Ino, "tool.txt")
		if err != nil || !inofs.IsPublishedIno(tool.Ino) {
			t.Fatalf("Lookup tool = (%+v, %v)", tool, err)
		}

		mode := uint32(0o600)
		_, err = r.SetAttr(ctx, tool.Ino, inofs.SetAttrRequest{Mode: &mode})
		requireErr(t, "SetAttr Published", err, inofs.ErrReadOnly)
		_, err = r.WriteAt(ctx, tool.Ino, 0, []byte("x"))
		requireErr(t, "WriteAt Published", err, inofs.ErrReadOnly)
		_, _, err = r.Create(ctx, pRoot.Ino, "new", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		requireErr(t, "Create Published", err, inofs.ErrReadOnly)
		_, err = r.Mkdir(ctx, pRoot.Ino, "newdir", 0o755)
		requireErr(t, "Mkdir Published", err, inofs.ErrReadOnly)
		_, err = r.Symlink(ctx, pRoot.Ino, "newlink", "target")
		requireErr(t, "Symlink Published", err, inofs.ErrReadOnly)
		_, err = r.Link(ctx, tool.Ino, pRoot.Ino, "hard")
		requireErr(t, "Link Published->Published", err, inofs.ErrReadOnly)
		requireErr(t, "Unlink Published", r.Unlink(ctx, pRoot.Ino, "tool.txt"), inofs.ErrReadOnly)
		requireErr(t, "Rmdir Published", r.Rmdir(ctx, pRoot.Ino, "sub"), inofs.ErrReadOnly)
		requireErr(t, "Rename Published", r.Rename(ctx, pRoot.Ino, "tool.txt", pRoot.Ino, "renamed", 0), inofs.ErrReadOnly)
		if _, err := r.Open(ctx, tool.Ino, uint32(os.O_RDWR)); !errors.Is(err, inofs.ErrReadOnly) {
			t.Fatalf("Open Published writable = %v, want ErrReadOnly", err)
		}
		pubFile, err := r.Open(ctx, tool.Ino, uint32(os.O_RDONLY))
		if err != nil {
			t.Fatalf("Open Published read-only: %v", err)
		}
		_, err = pubFile.WriteAt(ctx, 0, []byte("x"))
		requireErr(t, "Published file WriteAt", err, inofs.ErrReadOnly)
		_ = pubFile.Release(ctx)

		_, _, err = r.Create(ctx, outer.Ino, "go", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		requireErr(t, "Create at P", err, inofs.ErrExist)
		_, err = r.Mkdir(ctx, outer.Ino, "go", 0o755)
		requireErr(t, "Mkdir at P", err, inofs.ErrExist)
		_, err = r.Symlink(ctx, outer.Ino, "go", "target")
		requireErr(t, "Symlink at P", err, inofs.ErrExist)
		_, err = r.Link(ctx, rootOther.Ino, outer.Ino, "go")
		requireErr(t, "Link to P", err, inofs.ErrExist)
		requireErr(t, "Rename P", r.Rename(ctx, outer.Ino, "go", outer.Ino, "moved", 0), inofs.ErrBusy)
		requireErr(t, "Rename ancestor", r.Rename(ctx, inofs.RootIno, "outer", inofs.RootIno, "moved", 0), inofs.ErrBusy)
		requireErr(t, "Rename onto P", r.Rename(ctx, inofs.RootIno, "root-other.txt", outer.Ino, "go", 0), inofs.ErrBusy)
		requireErr(t, "Rmdir P", r.Rmdir(ctx, outer.Ino, "go"), inofs.ErrBusy)
		requireErr(t, "Rmdir ancestor", r.Rmdir(ctx, inofs.RootIno, "outer"), inofs.ErrNotEmpty)
		requireErr(t, "Unlink P", r.Unlink(ctx, outer.Ino, "go"), inofs.ErrIsDir)

		if _, _, err := r.Create(ctx, outer.Ino, "sibling.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL)); err != nil {
			t.Fatalf("Create ordinary sibling: %v", err)
		}
		if _, err := r.Mkdir(ctx, outer.Ino, "sibdir", 0o755); err != nil {
			t.Fatalf("Mkdir ordinary sibling: %v", err)
		}
		if _, err := r.SetAttr(ctx, outer.Ino, inofs.SetAttrRequest{Mode: &mode}); err != nil {
			t.Fatalf("SetAttr real ancestor: %v", err)
		}
		if _, err := r.WriteAt(ctx, other.Ino, 0, []byte("new")); err != nil {
			t.Fatalf("WriteAt ordinary Main file: %v", err)
		}
		if err := r.Rename(ctx, outer.Ino, "other.txt", outer.Ino, "other2.txt", 0); err != nil {
			t.Fatalf("Rename ordinary sibling: %v", err)
		}
		if err := r.Unlink(ctx, outer.Ino, "sibling.txt"); err != nil {
			t.Fatalf("Unlink ordinary sibling: %v", err)
		}

		_, err = r.Link(ctx, tool.Ino, outer.Ino, "linked-tool")
		requireErr(t, "Link Published->Main", err, inofs.ErrCrossDev)
		_, err = r.Link(ctx, tool.Ino, outer.Ino, "go")
		requireErr(t, "Link Published->P structure priority", err, inofs.ErrExist)
		_, err = r.Link(ctx, other.Ino, pRoot.Ino, "inside")
		requireErr(t, "Link Main->Published", err, inofs.ErrReadOnly)
		requireErr(t, "Rename Main->Published", r.Rename(ctx, outer.Ino, "other2.txt", pRoot.Ino, "moved", 0), inofs.ErrReadOnly)
		requireErr(t, "Rename Published->Main", r.Rename(ctx, pRoot.Ino, "tool.txt", outer.Ino, "moved", 0), inofs.ErrReadOnly)

		mainHandle, err := r.Open(ctx, other.Ino, uint32(os.O_RDWR))
		if err != nil {
			t.Fatalf("Open Main writable: %v", err)
		}
		readOnly.Latch()
		_, _, err = r.Create(ctx, outer.Ino, "blocked", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		requireErr(t, "Create after latch", err, inofs.ErrReadOnly)
		_, err = r.SetAttr(ctx, outer.Ino, inofs.SetAttrRequest{Mode: &mode})
		requireErr(t, "SetAttr after latch", err, inofs.ErrReadOnly)
		_, err = r.WriteAt(ctx, other.Ino, 0, []byte("x"))
		requireErr(t, "WriteAt after latch", err, inofs.ErrReadOnly)
		_, err = mainHandle.WriteAt(ctx, 0, []byte("x"))
		requireErr(t, "open Main handle WriteAt after latch", err, inofs.ErrReadOnly)
		if _, err := r.GetAttr(ctx, outer.Ino); err != nil {
			t.Fatalf("read after latch: %v", err)
		}
		_ = mainHandle.Release(ctx)

		r.Unbind()
		restored, err := r.Lookup(ctx, outer.Ino, "go")
		if err != nil || restored.Ino != oldP.Ino {
			t.Fatalf("post-unbind P restored = (%+v, %v), want %d", restored, err, oldP.Ino)
		}
	})

	t.Run("synthetic ancestor is strictly read-only", func(t *testing.T) {
		main := newFakeMain()
		seedMainDir(t, main, inofs.RootIno, "real")
		branch := newFakeBranch()
		seedFile(t, branch.mem, inofs.RootIno, "tool", "tool")
		r := newTestRouter(t, main, nil, branch)
		bindTestTarget(t, r, branch, "/missing/go")
		deps, err := r.Lookup(ctx, inofs.RootIno, "missing")
		if err != nil || !inofs.IsPublishedIno(deps.Ino) {
			t.Fatalf("synthetic ancestor = (%+v, %v)", deps, err)
		}
		pRoot, err := r.Lookup(ctx, deps.Ino, "go")
		if err != nil || !inofs.IsPublishedIno(pRoot.Ino) {
			t.Fatalf("P root = (%+v, %v)", pRoot, err)
		}
		mode := uint32(0o600)
		_, err = r.SetAttr(ctx, deps.Ino, inofs.SetAttrRequest{Mode: &mode})
		requireErr(t, "SetAttr synthetic", err, inofs.ErrReadOnly)
		_, err = r.WriteAt(ctx, deps.Ino, 0, []byte("x"))
		requireErr(t, "WriteAt synthetic", err, inofs.ErrReadOnly)
		_, _, err = r.Create(ctx, deps.Ino, "new", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		requireErr(t, "Create in synthetic", err, inofs.ErrReadOnly)
		_, err = r.Mkdir(ctx, deps.Ino, "newdir", 0o755)
		requireErr(t, "Mkdir in synthetic", err, inofs.ErrReadOnly)
		_, err = r.Symlink(ctx, deps.Ino, "ln", "x")
		requireErr(t, "Symlink in synthetic", err, inofs.ErrReadOnly)
		_, err = r.Link(ctx, pRoot.Ino, deps.Ino, "go")
		requireErr(t, "Link in synthetic", err, inofs.ErrReadOnly)
		requireErr(t, "Unlink in synthetic", r.Unlink(ctx, deps.Ino, "go"), inofs.ErrReadOnly)
		requireErr(t, "Rmdir in synthetic", r.Rmdir(ctx, deps.Ino, "go"), inofs.ErrReadOnly)
		requireErr(t, "Rename in synthetic", r.Rename(ctx, deps.Ino, "go", inofs.RootIno, "moved", 0), inofs.ErrReadOnly)
	})
}

func TestPublishedShadowedAndAmbiguousMainHandles(t *testing.T) {
	ctx := context.Background()
	main := newFakeMain()
	outer := seedMainDir(t, main, inofs.RootIno, "outer")
	oldP := seedMainDir(t, main, outer.Ino, "go")
	outsideDir := seedMainDir(t, main, outer.Ino, "outside")
	oldFile := seedFile(t, main.mem, oldP.Ino, "old.txt", "olddata")
	lateFile := seedFile(t, main.mem, oldP.Ino, "late.txt", "latedata")
	late2File := seedFile(t, main.mem, oldP.Ino, "late2.txt", "late2data")
	shared := seedFile(t, main.mem, oldP.Ino, "shared.txt", "shareddata")
	if _, err := main.mem.Link(ctx, shared.Ino, outsideDir.Ino, "alias.txt"); err != nil {
		t.Fatalf("Link shared alias: %v", err)
	}
	outsideFile := seedFile(t, main.mem, outsideDir.Ino, "util.txt", "util")
	unseen := seedFile(t, main.mem, inofs.RootIno, "unseen.txt", "unseen")

	events := inofs.NewEventHub()
	branch := newFakeBranch()
	seedFile(t, branch.mem, inofs.RootIno, "tool", "tool")
	r := newTestRouter(t, main, func(cfg *Config) { cfg.MainEvents = events }, branch)

	for _, path := range [][]string{
		{"outer"}, {"outer", "go"}, {"outer", "outside"},
		{"outer", "go", "old.txt"}, {"outer", "go", "shared.txt"},
		{"outer", "outside", "alias.txt"}, {"outer", "outside", "util.txt"},
	} {
		if _, err := r.Lookup(ctx, inofs.RootIno, path[0]); err != nil && len(path) == 1 {
			t.Fatalf("observe %s: %v", path[0], err)
		}
		cur := inofs.RootIno
		for _, part := range path {
			attr, err := r.Lookup(ctx, cur, part)
			if err != nil {
				t.Fatalf("observe %v: %v", path, err)
			}
			cur = attr.Ino
		}
	}
	oldHandle, err := r.Open(ctx, oldFile.Ino, uint32(os.O_RDWR))
	if err != nil {
		t.Fatalf("Open old Main handle: %v", err)
	}
	sharedHandle, err := r.Open(ctx, shared.Ino, uint32(os.O_RDWR))
	if err != nil {
		t.Fatalf("Open shared Main handle: %v", err)
	}
	outsideHandle, err := r.Open(ctx, outsideFile.Ino, uint32(os.O_RDWR))
	if err != nil {
		t.Fatalf("Open outside Main handle: %v", err)
	}
	unseenHandle, err := r.Open(ctx, unseen.Ino, uint32(os.O_RDWR))
	if err != nil {
		t.Fatalf("Open unseen Main handle: %v", err)
	}
	r.PinIno(oldP.Ino)

	bindTestTarget(t, r, branch, "/outer/go")

	isShadowed := func(ino uint64) bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		_, ok := r.shadowed[ino]
		return ok
	}
	isAmbiguous := func(ino uint64) bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		_, ok := r.ambiguous[ino]
		return ok
	}
	if !isShadowed(oldP.Ino) || !isShadowed(oldFile.Ino) || !isShadowed(shared.Ino) {
		t.Fatalf("expected old P/file/shared shadowed: P=%v file=%v shared=%v",
			isShadowed(oldP.Ino), isShadowed(oldFile.Ino), isShadowed(shared.Ino))
	}
	if isShadowed(outsideFile.Ino) || isAmbiguous(outsideFile.Ino) {
		t.Fatalf("unrelated open file was marked: shadow=%v ambiguous=%v", isShadowed(outsideFile.Ino), isAmbiguous(outsideFile.Ino))
	}
	if !isAmbiguous(unseen.Ino) {
		t.Fatal("unseen open Main inode was not marked ambiguous")
	}

	buf := make([]byte, len("olddata"))
	if n, err := oldHandle.ReadAt(ctx, 0, buf); err != nil || string(buf[:n]) != "olddata" {
		t.Fatalf("shadowed Main read = (%d, %q, %v), want olddata", n, buf[:n], err)
	}
	_, err = oldHandle.WriteAt(ctx, 0, []byte("newdata"))
	requireErr(t, "shadowed Main handle WriteAt", err, inofs.ErrReadOnly)
	_, err = r.WriteAt(ctx, oldFile.Ino, 0, []byte("newdata"))
	requireErr(t, "shadowed Main inode WriteAt", err, inofs.ErrReadOnly)
	mode := uint32(0o600)
	_, err = r.SetAttr(ctx, oldFile.Ino, inofs.SetAttrRequest{Mode: &mode})
	requireErr(t, "shadowed Main inode SetAttr", err, inofs.ErrReadOnly)
	_, err = unseenHandle.WriteAt(ctx, 0, []byte("newdata"))
	requireErr(t, "ambiguous Main handle WriteAt", err, inofs.ErrStale)
	_, err = r.SetAttr(ctx, unseen.Ino, inofs.SetAttrRequest{Mode: &mode})
	requireErr(t, "ambiguous Main inode SetAttr", err, inofs.ErrStale)
	if _, err := outsideHandle.WriteAt(ctx, 0, []byte("new")); err != nil {
		t.Fatalf("outside Main handle WriteAt: %v", err)
	}
	if _, err := sharedHandle.WriteAt(ctx, 0, []byte("shared-ok")); err != nil {
		t.Fatalf("hardlink with outside live alias WriteAt: %v", err)
	}

	late, err := r.Lookup(ctx, oldP.Ino, "late.txt")
	if err != nil || late.Ino != lateFile.Ino {
		t.Fatalf("old Main dir Lookup late.txt = (%+v, %v)", late, err)
	}
	if !isShadowed(lateFile.Ino) {
		t.Fatal("shadowed Main dir child did not inherit shadowed mark on Lookup")
	}
	_, err = r.WriteAt(ctx, lateFile.Ino, 0, []byte("x"))
	requireErr(t, "inherited shadowed write", err, inofs.ErrReadOnly)

	entries, err := r.ReadDir(ctx, oldP.Ino)
	if err != nil {
		t.Fatalf("ReadDir shadowed old Main dir: %v", err)
	}
	foundLate2 := false
	for _, e := range entries {
		if e.Ino == late2File.Ino {
			foundLate2 = true
		}
	}
	if !foundLate2 {
		t.Fatalf("shadowed dir ReadDir missing late2 inode %d: %+v", late2File.Ino, entries)
	}
	if !isShadowed(late2File.Ino) {
		t.Fatal("shadowed Main dir child did not inherit shadowed mark on ReadDir")
	}

	r.Unbind()
	if isShadowed(oldP.Ino) || isAmbiguous(unseen.Ino) || isShadowed(oldFile.Ino) {
		t.Fatal("unbind did not clear shadowed/ambiguous marks")
	}
	if _, err := oldHandle.WriteAt(ctx, 0, []byte("ok-after")); err != nil {
		t.Fatalf("old Main handle write after unbind: %v", err)
	}
	if _, err := unseenHandle.WriteAt(ctx, 0, []byte("ok-after")); err != nil {
		t.Fatalf("ambiguous Main handle write after unbind: %v", err)
	}
	restored, err := r.Lookup(ctx, outer.Ino, "go")
	if err != nil || restored.Ino != oldP.Ino {
		t.Fatalf("Main P restoration = (%+v, %v), want %d", restored, err, oldP.Ino)
	}
}

func TestD8CheckBindBusyAndEventInvalidation(t *testing.T) {
	ctx := context.Background()
	main := newFakeMain()
	deps := seedMainDir(t, main, inofs.RootIno, "deps")
	goDir := seedMainDir(t, main, deps.Ino, "go")
	fileIn := seedFile(t, main.mem, goDir.Ino, "in.txt", "in")
	sibling := seedFile(t, main.mem, deps.Ino, "sibling.txt", "sib")
	docs := seedMainDir(t, main, inofs.RootIno, "docs")
	fileOut := seedFile(t, main.mem, docs.Ino, "out.txt", "out")
	aliasTarget := seedFile(t, main.mem, docs.Ino, "alias-target.txt", "alias")
	unseen := seedFile(t, main.mem, inofs.RootIno, "unseen.txt", "unseen")

	events := inofs.NewEventHub()
	var pendingMu sync.Mutex
	pending := writeback.PendingSnapshot{}
	setPending := func(s writeback.PendingSnapshot) {
		pendingMu.Lock()
		pending = s
		pendingMu.Unlock()
	}
	r := newTestRouter(t, main, func(cfg *Config) {
		cfg.MainEvents = events
		cfg.WritebackSnapshot = func() writeback.PendingSnapshot {
			pendingMu.Lock()
			defer pendingMu.Unlock()
			return pending
		}
	})
	for _, parts := range [][]string{
		{"deps"}, {"deps", "go"}, {"deps", "go", "in.txt"}, {"deps", "sibling.txt"},
		{"docs"}, {"docs", "out.txt"}, {"docs", "alias-target.txt"},
	} {
		cur := inofs.RootIno
		for _, part := range parts {
			attr, err := r.Lookup(ctx, cur, part)
			if err != nil {
				t.Fatalf("observe %v: %v", parts, err)
			}
			cur = attr.Ino
		}
	}

	if err := r.CheckBindBusy(ctx, "/deps/go"); err != nil {
		t.Fatalf("clean D8 check = %v, want nil", err)
	}
	readOnly, err := r.Open(ctx, fileIn.Ino, uint32(os.O_RDONLY))
	if err != nil {
		t.Fatalf("open inside P read-only: %v", err)
	}
	if err := r.CheckBindBusy(ctx, "/deps/go"); err != nil {
		t.Fatalf("read-only handle inside P blocked bind: %v", err)
	}
	_ = readOnly.Release(ctx)

	writeIn, err := r.Open(ctx, fileIn.Ino, uint32(os.O_RDWR))
	if err != nil {
		t.Fatalf("open inside P writable: %v", err)
	}
	requireErr(t, "writable handle inside P", r.CheckBindBusy(ctx, "/deps/go"), inofs.ErrBusy)
	_ = writeIn.Release(ctx)

	writeOut, err := r.Open(ctx, fileOut.Ino, uint32(os.O_RDWR))
	if err != nil {
		t.Fatalf("open outside P writable: %v", err)
	}
	if err := r.CheckBindBusy(ctx, "/deps/go"); err != nil {
		t.Fatalf("writable handle outside P blocked bind: %v", err)
	}
	_ = writeOut.Release(ctx)

	unseenHandle, err := r.Open(ctx, unseen.Ino, uint32(os.O_RDWR))
	if err != nil {
		t.Fatalf("open unseen writable: %v", err)
	}
	requireErr(t, "unknown writable ancestry", r.CheckBindBusy(ctx, "/deps/go"), inofs.ErrBusy)
	_ = unseenHandle.Release(ctx)

	if _, err := main.mem.Link(ctx, aliasTarget.Ino, goDir.Ino, "alias-in.txt"); err != nil {
		t.Fatalf("Link alias inside P: %v", err)
	}
	if _, err := r.Lookup(ctx, goDir.Ino, "alias-in.txt"); err != nil {
		t.Fatalf("observe alias-in: %v", err)
	}
	sharedHandle, err := r.Open(ctx, aliasTarget.Ino, uint32(os.O_RDWR))
	if err != nil {
		t.Fatalf("open shared writable: %v", err)
	}
	requireErr(t, "hardlink with alias inside P", r.CheckBindBusy(ctx, "/deps/go"), inofs.ErrBusy)
	_ = sharedHandle.Release(ctx)

	setPending(writeback.PendingSnapshot{Inodes: []writeback.PendingInode{{Ino: sibling.Ino}}})
	if err := r.CheckBindBusy(ctx, "/deps/go"); err != nil {
		t.Fatalf("pending inode outside P blocked bind: %v", err)
	}
	setPending(writeback.PendingSnapshot{Inodes: []writeback.PendingInode{{Ino: fileIn.Ino, InFlight: true}}})
	requireErr(t, "pending in-flight inode inside P", r.CheckBindBusy(ctx, "/deps/go"), inofs.ErrBusy)
	setPending(writeback.PendingSnapshot{Inodes: []writeback.PendingInode{{Ino: 999_999}}})
	requireErr(t, "pending inode unknown ancestry", r.CheckBindBusy(ctx, "/deps/go"), inofs.ErrBusy)

	for _, tc := range []struct {
		name     string
		dentry   writeback.PendingDentry
		wantBusy bool
	}{
		{"under P", writeback.PendingDentry{ParentIno: goDir.Ino, Name: "new"}, true},
		{"equals P", writeback.PendingDentry{ParentIno: deps.Ino, Name: "go"}, true},
		{"ancestor of P", writeback.PendingDentry{ParentIno: inofs.RootIno, Name: "deps"}, true},
		{"sibling outside P", writeback.PendingDentry{ParentIno: deps.Ino, Name: "other"}, false},
		{"unknown parent", writeback.PendingDentry{ParentIno: 999_999, Name: "x"}, true},
		{"in-flight under P", writeback.PendingDentry{ParentIno: goDir.Ino, Name: "new2", InFlight: true}, true},
	} {
		t.Run("dentry/"+tc.name, func(t *testing.T) {
			setPending(writeback.PendingSnapshot{Dentries: []writeback.PendingDentry{tc.dentry}})
			err := r.CheckBindBusy(ctx, "/deps/go")
			if tc.wantBusy {
				requireErr(t, "CheckBindBusy", err, inofs.ErrBusy)
			} else if err != nil {
				t.Fatalf("CheckBindBusy = %v, want nil", err)
			}
		})
	}

	setPending(writeback.PendingSnapshot{Inodes: []writeback.PendingInode{{Ino: sibling.Ino}}})
	if err := r.CheckBindBusy(ctx, "/deps/go"); err != nil {
		t.Fatalf("known outside before event = %v, want nil", err)
	}
	events.Publish(inofs.CacheEvent{Kind: inofs.EventEntryChanged, ParentIno: deps.Ino, Name: "sibling.txt"})
	requireErr(t, "event-invalidated ancestry", r.CheckBindBusy(ctx, "/deps/go"), inofs.ErrBusy)
	if _, err := r.Lookup(ctx, deps.Ino, "sibling.txt"); err != nil {
		t.Fatalf("re-observe sibling: %v", err)
	}
	if err := r.CheckBindBusy(ctx, "/deps/go"); err != nil {
		t.Fatalf("re-observed outside ancestry = %v, want nil", err)
	}
	events.Publish(inofs.CacheEvent{Kind: inofs.EventResetAll})
	requireErr(t, "reset-all invalidated ancestry", r.CheckBindBusy(ctx, "/deps/go"), inofs.ErrBusy)

	setPending(writeback.PendingSnapshot{})
	if err := r.CheckBindBusy(ctx, "/deps/go"); err != nil {
		t.Fatalf("clean before late write = %v, want nil", err)
	}
	lateWrite, err := r.Open(ctx, fileIn.Ino, uint32(os.O_RDWR))
	if err != nil {
		t.Fatalf("open late write: %v", err)
	}
	requireErr(t, "in-memory D8 recheck", r.CheckBindBusy(ctx, "/deps/go"), inofs.ErrBusy)
	_ = lateWrite.Release(ctx)
}
