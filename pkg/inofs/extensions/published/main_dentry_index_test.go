package published

import (
	"context"
	"os"
	"strconv"
	"testing"

	"github.com/mem9-ai/drive9/pkg/inofs"
)

func TestPublishedLookupReceiptPinMarksOldMainHandleShadowed(t *testing.T) {
	ctx := context.Background()
	main := newFakeMain()
	outer := seedMainDir(t, main, inofs.RootIno, "outer")
	oldP := seedMainDir(t, main, outer.Ino, "go")
	seedFile(t, main.mem, oldP.Ino, "late.txt", "late")
	branch := newFakeBranch()
	r := newTestRouter(t, main, nil, branch)

	outerAttr, err := r.Lookup(ctx, inofs.RootIno, "outer")
	if err != nil {
		t.Fatalf("observe outer: %v", err)
	}
	receipt := inofs.NewLookupPinReceipt()
	oldPAttr, err := r.Lookup(inofs.WithLookupPin(ctx, receipt), outerAttr.Ino, "go")
	if err != nil {
		t.Fatalf("receipt lookup old P: %v", err)
	}
	if !receipt.Take(oldPAttr.Ino) {
		t.Fatal("Main lookup did not hand off a pre-acquired lookup pin")
	}
	if got := main.pinner.count(oldPAttr.Ino); got != 1 {
		t.Fatalf("Main lookup pin count = %d, want 1", got)
	}

	bindTestTarget(t, r, branch, "/outer/go")
	r.mu.Lock()
	_, shadowed := r.shadowed[oldPAttr.Ino]
	r.mu.Unlock()
	if !shadowed {
		t.Fatal("old Main lookup-pinned inode was not marked shadowed")
	}
	mode := uint32(0o600)
	_, err = r.SetAttr(ctx, oldPAttr.Ino, inofs.SetAttrRequest{Mode: &mode})
	requireErr(t, "SetAttr on shadowed lookup-pinned inode", err, inofs.ErrReadOnly)
	late, err := r.Lookup(ctx, oldPAttr.Ino, "late.txt")
	if err != nil {
		t.Fatalf("old Main dir Lookup late.txt: %v", err)
	}
	_, err = r.WriteAt(ctx, late.Ino, 0, []byte("x"))
	requireErr(t, "inherited shadowed child WriteAt", err, inofs.ErrReadOnly)

	r.Unbind()
	// Adapter Forget releases the lookup pin through the composite pinner.
	r.UnpinIno(oldPAttr.Ino)
	if got := main.pinner.count(oldPAttr.Ino); got != 0 {
		t.Fatalf("Main lookup pin count after Forget = %d, want 0", got)
	}
	if _, err := r.SetAttr(ctx, oldPAttr.Ino, inofs.SetAttrRequest{Mode: &mode}); err != nil {
		t.Fatalf("SetAttr after unbind and Forget: %v", err)
	}
}

func TestPublishedAncestorHintsSurviveUnrelatedMainEvents(t *testing.T) {
	ctx := context.Background()
	main := newFakeMain()
	deps := seedMainDir(t, main, inofs.RootIno, "deps")
	seedMainDir(t, main, inofs.RootIno, "other")
	branch := newFakeBranch()
	events := inofs.NewEventHub()
	r := newTestRouter(t, main, func(cfg *Config) { cfg.MainEvents = events }, branch)
	bindTestTarget(t, r, branch, "/deps/go")

	rootDeps, err := r.Lookup(ctx, inofs.RootIno, "deps")
	if err != nil || rootDeps.Ino != deps.Ino {
		t.Fatalf("Lookup deps = (%+v, %v), want %d", rootDeps, err, deps.Ino)
	}
	events.Publish(inofs.CacheEvent{Kind: inofs.EventEntryChanged, ParentIno: 999_999, Name: "unrelated"})
	pRoot, err := r.Lookup(ctx, rootDeps.Ino, "go")
	if err != nil || !inofs.IsPublishedIno(pRoot.Ino) {
		t.Fatalf("P lookup after unrelated event = (%+v, %v)", pRoot, err)
	}

	events.Publish(inofs.CacheEvent{Kind: inofs.EventEntryChanged, ParentIno: inofs.RootIno, Name: "deps"})
	rootDeps2, err := r.Lookup(ctx, inofs.RootIno, "deps")
	if err != nil || rootDeps2.Ino != deps.Ino {
		t.Fatalf("re-resolved deps = (%+v, %v), want %d", rootDeps2, err, deps.Ino)
	}
	pRoot2, err := r.Lookup(ctx, rootDeps2.Ino, "go")
	if err != nil || !inofs.IsPublishedIno(pRoot2.Ino) {
		t.Fatalf("P lookup after related event = (%+v, %v)", pRoot2, err)
	}
}

func TestMainDentryIndexCapsAndProtectedEdges(t *testing.T) {
	ctx := context.Background()

	t.Run("edge cap evicts unprotected oldest edge", func(t *testing.T) {
		main := newFakeMain()
		a := seedFile(t, main.mem, inofs.RootIno, "a", "a")
		seedFile(t, main.mem, inofs.RootIno, "b", "b")
		seedFile(t, main.mem, inofs.RootIno, "c", "c")
		r := newTestRouter(t, main, func(cfg *Config) {
			cfg.MaxDentryEdges = 2
			cfg.MaxDentryNodes = 16
		}, nil)
		if _, err := r.Lookup(ctx, inofs.RootIno, "a"); err != nil {
			t.Fatal(err)
		}
		r.PinIno(a.Ino)
		if _, err := r.Lookup(ctx, inofs.RootIno, "b"); err != nil {
			t.Fatal(err)
		}
		if _, err := r.Lookup(ctx, inofs.RootIno, "c"); err != nil {
			t.Fatal(err)
		}
		r.index.mu.Lock()
		edgeCount := len(r.index.edges)
		_, hasA := r.index.edges[dentryKey{parent: inofs.RootIno, name: "a"}]
		_, hasB := r.index.edges[dentryKey{parent: inofs.RootIno, name: "b"}]
		_, hasC := r.index.edges[dentryKey{parent: inofs.RootIno, name: "c"}]
		r.index.mu.Unlock()
		if edgeCount != 2 || !hasA || hasB || !hasC {
			t.Fatalf("edges after cap: count=%d a=%v b=%v c=%v, want count=2 a=true b=false c=true", edgeCount, hasA, hasB, hasC)
		}
	})

	t.Run("node cap and reset event", func(t *testing.T) {
		main := newFakeMain()
		seedFile(t, main.mem, inofs.RootIno, "a", "a")
		seedFile(t, main.mem, inofs.RootIno, "b", "b")
		seedFile(t, main.mem, inofs.RootIno, "c", "c")
		events := inofs.NewEventHub()
		r := newTestRouter(t, main, func(cfg *Config) {
			cfg.MainEvents = events
			cfg.MaxDentryNodes = 3
			cfg.MaxDentryEdges = 16
		}, nil)
		a, err := r.Lookup(ctx, inofs.RootIno, "a")
		if err != nil {
			t.Fatal(err)
		}
		r.PinIno(a.Ino)
		if _, err := r.Lookup(ctx, inofs.RootIno, "b"); err != nil {
			t.Fatal(err)
		}
		if _, err := r.Lookup(ctx, inofs.RootIno, "c"); err != nil {
			t.Fatal(err)
		}
		r.index.mu.Lock()
		nodes := len(r.index.nodeRefs)
		_, hasA := r.index.edges[dentryKey{parent: inofs.RootIno, name: "a"}]
		_, hasB := r.index.edges[dentryKey{parent: inofs.RootIno, name: "b"}]
		r.index.mu.Unlock()
		if nodes > 3 || !hasA || hasB {
			t.Fatalf("nodes=%d a=%v b=%v, want nodes<=3 with protected a and evicted b", nodes, hasA, hasB)
		}
		events.Publish(inofs.CacheEvent{Kind: inofs.EventResetAll})
		r.index.mu.Lock()
		edgeCount := len(r.index.edges)
		r.index.mu.Unlock()
		if edgeCount != 0 {
			t.Fatalf("edges after EventResetAll = %d, want 0", edgeCount)
		}
	})
}

func TestPublishedResetWithOpenAncestor(t *testing.T) {
	ctx := t.Context()
	main := newFakeMain()
	deps := seedMainDir(t, main, inofs.RootIno, "deps")
	seedMainDir(t, main, deps.Ino, "go")
	events := inofs.NewEventHub()
	branch := newFakeBranch()
	r := newTestRouter(t, main, func(cfg *Config) { cfg.MainEvents = events }, branch)
	bindTestTarget(t, r, branch, "/deps/go")
	if _, err := r.Lookup(ctx, inofs.RootIno, "deps"); err != nil {
		t.Fatal(err)
	}
	r.PinIno(deps.Ino)
	defer r.UnpinIno(deps.Ino)
	reset := func() { events.Publish(inofs.CacheEvent{Kind: inofs.EventResetAll}) }
	reset()
	if got, err := r.Lookup(ctx, deps.Ino, "go"); err != nil || !inofs.IsPublishedIno(got.Ino) {
		t.Errorf("lookup via open ancestor after reset = %d, %v", got.Ino, err)
	}
	reset()
	if entries, err := r.ReadDir(ctx, deps.Ino); err != nil || len(entries) != 1 || entries[0].Name != "go" || !inofs.IsPublishedIno(entries[0].Ino) {
		t.Errorf("listing via open ancestor after reset = %v, %v", entries, err)
	}
	reset()
	requireErr(t, "rmdir via open ancestor after reset", r.Rmdir(ctx, deps.Ino, "go"), inofs.ErrBusy)
}

func TestD8EvictedHardlink(t *testing.T) {
	ctx := t.Context()
	main := newFakeMain()
	dir := seedMainDir(t, main, inofs.RootIno, "deps")
	file := seedFile(t, main.mem, dir.Ino, "inside", "data")
	if _, err := main.mem.Link(ctx, file.Ino, inofs.RootIno, "outside"); err != nil {
		t.Fatal(err)
	}
	r := newTestRouter(t, main, func(cfg *Config) { cfg.MaxDentryEdges = 2 }, nil)
	for _, key := range []dentryKey{{inofs.RootIno, "deps"}, {dir.Ino, "inside"}, {inofs.RootIno, "outside"}} {
		if _, err := r.Lookup(ctx, key.parent, key.name); err != nil {
			t.Fatal(err)
		}
		if key.name == "inside" {
			r.PinIno(file.Ino)
			r.UnpinIno(file.Ino)
		}
	}
	f, err := r.Open(ctx, file.Ino, uint32(os.O_RDWR))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Release(ctx) }()
	requireErr(t, "evicted inside alias", r.CheckBindBusy(ctx, "/deps"), inofs.ErrBusy)
}

func TestD8DirectoryChurn(t *testing.T) {
	idx := newMainDentryIndex(3, 2)
	for ino := uint64(2); ino < 100; ino++ {
		idx.record(inofs.RootIno, "dir", ino, true, 1)
	}
	if len(idx.byChild[2].keys) != 0 || len(idx.nodeRefs) != 2 {
		t.Error("replaced directory retained")
	}
	idx.clear()
	if len(idx.byChild) != 0 || len(idx.nodeRefs) != 0 || len(idx.edges) != 0 {
		t.Error("directory retained after reset")
	}
}

func TestD8CleanDirectoryScan(t *testing.T) {
	main := newFakeMain()
	dir := seedMainDir(t, main, inofs.RootIno, "dir")
	plain := seedFile(t, main.mem, inofs.RootIno, "plain", "x")
	r := newTestRouter(t, main, nil, nil)
	if _, err := r.ReadDir(t.Context(), inofs.RootIno); err != nil {
		t.Fatal(err)
	}
	if len(r.index.byChild[plain.Ino].keys) != 0 || len(r.index.byChild[dir.Ino].keys) != 1 {
		t.Fatal("ordinary directory scan must retain directory edges only for single-link clean entries")
	}
	r.PinIno(plain.Ino)

	r.RecordKernelEntry(inofs.RootIno, plain.Ino, "plain")
	f, err := r.Open(t.Context(), plain.Ino, uint32(os.O_RDWR))
	if err != nil {
		t.Fatal(err)
	}
	if err := r.CheckBindBusy(t.Context(), "/dir"); err != nil {
		t.Fatalf("READDIRPLUS outside binding blocked bind: %v", err)
	}
	requireErr(t, "READDIRPLUS inside binding", r.CheckBindBusy(t.Context(), "/plain"), inofs.ErrBusy)
	if err := f.Release(t.Context()); err != nil {
		t.Fatal(err)
	}
	r.UnpinIno(plain.Ino)
	if len(r.index.byChild[plain.Ino].keys) != 0 {
		t.Fatal("clean file retained after last Forget")
	}
	// A fresh page proves the file is still single-linked before READDIRPLUS pins it again.
	if _, err := r.ReadDir(t.Context(), inofs.RootIno); err != nil {
		t.Fatal(err)
	}
	r.RecordKernelEntry(inofs.RootIno, plain.Ino, "plain")
	r.recordMainOpen(plain.Ino, true)
	defer r.releaseMainOpen(plain.Ino, true)
	requireErr(t, "repeat scan outside binding", r.CheckBindBusy(t.Context(), "/dir"), nil)
}

func TestD8LostAlias(t *testing.T) {
	for name, ev := range map[string]inofs.CacheEvent{
		"reset":    {Kind: inofs.EventResetAll},
		"entry":    {Kind: inofs.EventEntryChanged, ParentIno: 2, Name: "inside"},
		"dir":      {Kind: inofs.EventDirChanged, ParentIno: 2},
		"eviction": {},
	} {
		t.Run(name, func(t *testing.T) {
			r := newTestRouter(t, newFakeMain(), func(c *Config) { c.MaxDentryEdges = 3 })
			r.index.record(1, "deps", 2, true, 1)
			r.index.record(2, "inside", 3, false, 2)
			r.index.record(1, "outside", 3, false, 2)
			if name == "eviction" {
				r.index.record(1, "x", 4, false, 1)
				r.index.record(1, "y", 5, false, 1)
			} else {
				r.recordMainOpen(3, true)
				r.index.invalidateEvent(ev)
			}
			r.index.record(1, "outside", 3, false, 2)
			if name == "eviction" {
				r.recordMainOpen(3, true)
			}
			defer r.releaseMainOpen(3, true)
			requireErr(t, "lost alias", r.CheckBindBusy(t.Context(), "/deps"), inofs.ErrBusy)
		})
	}
}

func TestD8BoundedAliasRecovery(t *testing.T) {
	idx := newMainDentryIndex(2, 4)
	for ino := uint64(2); ino <= 8; ino++ {
		idx.record(1, "alias", ino, false, 2)
		idx.clear()
	}
	if len(idx.incomplete) > idx.maxNodes {
		t.Fatal("unbounded history")
	}
	idx.record(1, "alias", 8, false, 2)
	if _, unknown := idx.aliases(8, 64); !unknown {
		t.Fatal("lost alias after overflow")
	}
	idx.record(1, "alias", 8, false, 1)
	if _, unknown := idx.aliases(8, 64); unknown {
		t.Fatal("single-link proof did not clear uncertainty")
	}
	idx.record(1, "alias", 2, false, 1)
	if _, unknown := idx.aliases(2, 64); unknown {
		t.Fatal("single-link proof left a stale marker")
	}
}

func TestD8UnknownLinkCount(t *testing.T) {
	for _, how := range []string{"entry", "reset", "evict", "forget"} {
		t.Run(how, func(t *testing.T) {
			r := newTestRouter(t, newFakeMain(), func(c *Config) { c.MaxDentryEdges = 2 })
			r.index.record(1, "deps", 2, true, 2)
			r.RecordKernelEntry(2, 3, "inside")
			switch how {
			case "entry":
				r.index.invalidateEvent(inofs.CacheEvent{Kind: inofs.EventEntryChanged, ParentIno: 2, Name: "inside"})
			case "reset":
				r.index.clear()
			case "evict":
				r.index.record(1, "other", 4, false, 1)
			case "forget":
				r.index.forgetCleanFile(3)
			}
			r.index.record(1, "outside", 3, false, 2)
			r.recordMainOpen(3, true)
			defer r.releaseMainOpen(3, true)
			requireErr(t, "lost inside alias", r.CheckBindBusy(t.Context(), "/deps"), inofs.ErrBusy)
			r.index.record(1, "outside", 3, false, 1)
			requireErr(t, "single link proof", r.CheckBindBusy(t.Context(), "/deps"), nil)
		})
	}
}

func TestD8ExchangeAliases(t *testing.T) {
	ctx := t.Context()
	main := newFakeMain()
	dir := seedMainDir(t, main, 1, "deps")
	file := seedFile(t, main.mem, 1, "source", "data")
	seedFile(t, main.mem, dir.Ino, "dest", "original")
	if _, err := main.mem.Link(ctx, file.Ino, 1, "alias"); err != nil {
		t.Fatal(err)
	}
	r := newTestRouter(t, main, nil)
	for _, k := range []dentryKey{{1, "deps"}, {1, "source"}, {1, "alias"}, {dir.Ino, "dest"}} {
		if _, err := r.Lookup(ctx, k.parent, k.name); err != nil {
			t.Fatal(err)
		}
	}
	f, err := r.Open(ctx, file.Ino, uint32(os.O_RDWR))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Release(ctx) }()
	requireErr(t, "before exchange", r.CheckBindBusy(ctx, "/deps"), nil)
	for _, want := range []error{inofs.ErrBusy, nil} {
		if err := r.Rename(ctx, 1, "source", dir.Ino, "dest", inofs.RenameExchange); err != nil {
			t.Fatal(err)
		}
		requireErr(t, "after exchange", r.CheckBindBusy(ctx, "/deps"), want)
	}
}

func fillAliasHistory(t *testing.T, idx *mainDentryIndex) {
	t.Helper()
	for i := range idx.maxNodes {
		idx.record(inofs.RootIno, "lost", uint64(100+i), false, 0)
		idx.removeParent(inofs.RootIno)
	}
	if len(idx.incomplete) != idx.maxNodes || idx.aliasOverflow {
		t.Fatal("expected full alias history before first overflow")
	}
}

func TestD8AliasOverflowBatch(t *testing.T) {
	idx := newMainDentryIndex(8, 0)
	fillAliasHistory(t, idx)
	idx.record(1, "outside", 3, false, 1)
	idx.record(1, "clean", 4, false, 1)
	for i := range 4096 {
		idx.record(2, strconv.Itoa(i), 3, false, uint32(i+2))
	}
	idx.removeParent(2)
	if paths, unknown := idx.aliases(3, 64); !unknown || len(paths) != 1 || paths[0] != "/outside" {
		t.Fatalf("after batch invalidation: paths=%v unknown=%v, want only /outside with unknown aliases", paths, unknown)
	}
	oldKey, newKey := dentryKey{1, "clean"}, dentryKey{1, "renamed"}
	src, dst := idx.renameSources(oldKey, newKey, false)
	idx.rename(oldKey, newKey, src, dst)
	if paths, unknown := idx.aliases(4, 64); unknown || len(paths) != 1 || paths[0] != "/renamed" {
		t.Fatalf("overflow affected a clean rename: paths=%v unknown=%v", paths, unknown)
	}
	idx.record(1, "outside", 3, false, 1)
	if _, unknown := idx.aliases(3, 64); unknown {
		t.Fatal("single-link proof did not restore certainty")
	}
}

type renameEventMain struct {
	*fakeMain
	duringRename func()
}

func (m *renameEventMain) Rename(ctx context.Context, oldParent uint64, oldName string, newParent uint64, newName string, flags uint32) error {
	if m.duringRename != nil {
		m.duringRename()
	}
	return m.fakeMain.Rename(ctx, oldParent, oldName, newParent, newName, flags)
}

func TestD8RenameWithLostAlias(t *testing.T) {
	for _, op := range []struct {
		name, from, to string
		flags          uint32
	}{
		{"rename", "outside", "moved", 0},
		{"exchange source", "outside", "moved", inofs.RenameExchange},
		{"exchange destination", "moved", "outside", inofs.RenameExchange},
	} {
		for _, loss := range []struct {
			name                         string
			overflow, during, loseSource bool
		}{
			{name: "before"},
			{name: "overflow before", overflow: true},
			{name: "overflow during", overflow: true, during: true},
			{name: "all edges lost during", overflow: true, during: true, loseSource: true},
		} {
			t.Run(op.name+"/"+loss.name, func(t *testing.T) {
				ctx := t.Context()
				main := newFakeMain()
				dir := seedMainDir(t, main, inofs.RootIno, "deps")
				seedFile(t, main.mem, inofs.RootIno, "outside", "data")
				events := inofs.NewEventHub()
				hook := &renameEventMain{fakeMain: main}
				r := newTestRouter(t, hook, func(c *Config) {
					c.MainEvents = events
					c.MaxDentryNodes = 8
				})
				if loss.overflow {
					fillAliasHistory(t, r.index)
				}
				if op.flags == inofs.RenameExchange {
					seedFile(t, main.mem, inofs.RootIno, "moved", "other")
					if _, err := r.Lookup(ctx, inofs.RootIno, "moved"); err != nil {
						t.Fatal(err)
					}
				}
				if _, err := r.Lookup(ctx, inofs.RootIno, "deps"); err != nil {
					t.Fatal(err)
				}
				file, err := r.Lookup(ctx, inofs.RootIno, "outside")
				if err != nil {
					t.Fatal(err)
				}
				f, err := r.Open(ctx, file.Ino, uint32(os.O_RDWR))
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = f.Release(ctx) }()
				inside, err := r.Link(ctx, file.Ino, dir.Ino, "inside")
				if err != nil || inside.Ino != file.Ino || inside.Nlink != 2 {
					t.Fatalf("link = %+v, %v, want inode %d with two links", inside, err, file.Ino)
				}
				requireErr(t, "known inside alias", r.CheckBindBusy(ctx, "/deps"), inofs.ErrBusy)
				lose := func() {
					if loss.loseSource {
						events.Publish(inofs.CacheEvent{Kind: inofs.EventEntryChanged, ParentIno: inofs.RootIno, Name: "outside"})
					}
					events.Publish(inofs.CacheEvent{Kind: inofs.EventDirChanged, ParentIno: dir.Ino})
				}
				if loss.during {
					hook.duringRename = lose
				} else {
					lose()
					requireErr(t, "lost alias", r.CheckBindBusy(ctx, "/deps"), inofs.ErrBusy)
				}
				if err := r.Rename(ctx, inofs.RootIno, op.from, inofs.RootIno, op.to, op.flags); err != nil {
					t.Fatal(err)
				}
				if _, err := r.ResolveBindingPath(ctx, "/deps"); err != nil {
					t.Fatal(err)
				}
				paths, unknown := r.index.aliases(file.Ino, 64)
				if len(paths) != 1 || paths[0] != "/moved" || !unknown {
					t.Errorf("aliases = %v, unknown = %v, want [/moved] with a lost alias", paths, unknown)
				}
				requireErr(t, "preflight", r.CheckBindBusy(ctx, "/deps"), inofs.ErrBusy)
				requireErr(t, "idle recheck", r.CheckBindBusy(ctx, "/deps"), inofs.ErrBusy)

				if err := main.mem.Unlink(ctx, dir.Ino, "inside"); err != nil {
					t.Fatal(err)
				}
				moved, err := r.Lookup(ctx, inofs.RootIno, "moved")
				if err != nil || moved.Ino != file.Ino || moved.Nlink != 1 {
					t.Fatalf("moved lookup = %+v, %v, want original inode with one link", moved, err)
				}
				requireErr(t, "fresh single-link proof", r.CheckBindBusy(ctx, "/deps"), nil)
			})
		}
	}
}

func TestD8RenameAliasRecoveryAfterOverflow(t *testing.T) {
	for _, op := range []struct {
		name, from, to string
		flags          uint32
	}{
		{"rename", "a", "c", 0},
		{"exchange source", "a", "c", inofs.RenameExchange},
		{"exchange destination", "c", "a", inofs.RenameExchange},
	} {
		t.Run(op.name, func(t *testing.T) {
			ctx := t.Context()
			main := newFakeMain()
			seedMainDir(t, main, inofs.RootIno, "deps")
			seedFile(t, main.mem, inofs.RootIno, "a", "data")
			events := inofs.NewEventHub()
			r := newTestRouter(t, main, func(c *Config) {
				c.MainEvents = events
				c.MaxDentryNodes = 8
			})
			fillAliasHistory(t, r.index)
			if op.flags == inofs.RenameExchange {
				seedFile(t, main.mem, inofs.RootIno, "c", "other")
				if _, err := r.Lookup(ctx, inofs.RootIno, "c"); err != nil {
					t.Fatal(err)
				}
			}
			a, err := r.Lookup(ctx, inofs.RootIno, "a")
			if err != nil {
				t.Fatal(err)
			}
			f, err := r.Open(ctx, a.Ino, uint32(os.O_RDWR))
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = f.Release(ctx) }()
			if _, err := r.Link(ctx, a.Ino, inofs.RootIno, "b"); err != nil {
				t.Fatal(err)
			}
			events.Publish(inofs.CacheEvent{Kind: inofs.EventEntryChanged, ParentIno: inofs.RootIno, Name: "b"})
			if !r.index.aliasOverflow {
				t.Fatal("expected alias history overflow")
			}
			if err := r.Rename(ctx, inofs.RootIno, op.from, inofs.RootIno, op.to, op.flags); err != nil {
				t.Fatal(err)
			}
			requireErr(t, "missing sibling", r.CheckBindBusy(ctx, "/deps"), inofs.ErrBusy)
			b, err := r.Lookup(ctx, inofs.RootIno, "b")
			if err != nil || b.Ino != a.Ino || b.Nlink != 2 {
				t.Fatalf("lookup b = %+v, %v, want inode %d with two links", b, err, a.Ino)
			}
			requireErr(t, "both aliases outside", r.CheckBindBusy(ctx, "/deps"), nil)
		})
	}
}

func TestD8SingleLinkEvictionAfterRename(t *testing.T) {
	ctx := t.Context()
	main := newFakeMain()
	file := seedFile(t, main.mem, inofs.RootIno, "original", "data")
	r := newTestRouter(t, main, func(c *Config) { c.MaxDentryEdges = 1 })
	if _, err := r.Lookup(ctx, inofs.RootIno, "original"); err != nil {
		t.Fatal(err)
	}
	if err := r.Rename(ctx, inofs.RootIno, "original", inofs.RootIno, "moved", 0); err != nil {
		t.Fatal(err)
	}
	other := seedFile(t, main.mem, inofs.RootIno, "other", "data")
	r.RecordKernelEntry(inofs.RootIno, other.Ino, "other")
	if paths, _ := r.index.aliases(file.Ino, 64); len(paths) != 0 {
		t.Fatalf("expected eviction, still indexed %v", paths)
	}
	if r.index.needsLinkProof(file.Ino) {
		t.Fatal("eviction lost the single-link evidence retained across rename")
	}
}

func TestD8RenameWithStaleDestination(t *testing.T) {
	ctx := t.Context()
	main := newFakeMain()
	dir := seedMainDir(t, main, inofs.RootIno, "deps")
	file := seedFile(t, main.mem, dir.Ino, "inside", "data")
	r := newTestRouter(t, main, nil)
	for _, key := range []dentryKey{{inofs.RootIno, "deps"}, {dir.Ino, "inside"}} {
		if _, err := r.Lookup(ctx, key.parent, key.name); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := r.Link(ctx, file.Ino, inofs.RootIno, "outside"); err != nil {
		t.Fatal(err)
	}
	// The destination disappeared before its invalidation reached the router.
	if err := main.mem.Unlink(ctx, inofs.RootIno, "outside"); err != nil {
		t.Fatal(err)
	}
	r.recordMainOpen(file.Ino, true)
	defer r.releaseMainOpen(file.Ino, true)
	requireErr(t, "move", r.Rename(ctx, dir.Ino, "inside", inofs.RootIno, "outside", 0), nil)
	attr, err := r.Lookup(ctx, inofs.RootIno, "outside")
	if err != nil || attr.Ino != file.Ino || attr.Nlink != 1 {
		t.Fatalf("outside = %+v, %v, want original inode with one link", attr, err)
	}
	requireErr(t, "old name gone", r.CheckBindBusy(ctx, "/deps"), nil)
}

func TestPublishedShadowedWriteAfterRenameWithStaleDestination(t *testing.T) {
	ctx := t.Context()
	main := newFakeMain()
	dir := seedMainDir(t, main, inofs.RootIno, "deps")
	file := seedFile(t, main.mem, dir.Ino, "inside", "data")
	for _, name := range []string{"a", "b"} {
		if _, err := main.mem.Link(ctx, file.Ino, inofs.RootIno, name); err != nil {
			t.Fatal(err)
		}
	}
	branch := newFakeBranch()
	r := newTestRouter(t, main, nil, branch)
	for _, key := range []dentryKey{{inofs.RootIno, "deps"}, {dir.Ino, "inside"}} {
		if _, err := r.Lookup(ctx, key.parent, key.name); err != nil {
			t.Fatal(err)
		}
	}
	r.PinIno(file.Ino)
	defer r.UnpinIno(file.Ino)
	requireErr(t, "bind with only a lookup pin", r.CheckBindBusy(ctx, "/deps"), nil)
	bindTestTarget(t, r, branch, "/deps")

	src, err := r.Lookup(ctx, inofs.RootIno, "a")
	if err != nil {
		t.Fatal(err)
	}
	f, err := r.Open(ctx, src.Ino, uint32(os.O_RDWR))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Release(ctx) }()

	// A dentry revalidation can finish its adapter notification after Unlink.
	dst, err := r.Lookup(ctx, inofs.RootIno, "b")
	if err != nil {
		t.Fatal(err)
	}
	requireErr(t, "unlink destination", r.Unlink(ctx, inofs.RootIno, "b"), nil)
	r.RecordKernelEntry(inofs.RootIno, dst.Ino, "b")
	_, err = r.Lookup(ctx, inofs.RootIno, "b")
	requireErr(t, "rename target lookup", err, inofs.ErrNotFound)
	requireErr(t, "move a to b", r.Rename(ctx, inofs.RootIno, "a", inofs.RootIno, "b", 0), nil)
	if _, err := f.WriteAt(ctx, 0, []byte("live")); err != nil {
		t.Fatalf("write while b exists: %v", err)
	}
	requireErr(t, "unlink last outside alias", r.Unlink(ctx, inofs.RootIno, "b"), nil)
	_, err = f.WriteAt(ctx, 0, []byte("bad!"))
	requireErr(t, "write with only the shadowed alias", err, inofs.ErrReadOnly)
	var buf [4]byte
	if n, err := main.mem.ReadAt(ctx, file.Ino, 0, buf[:]); err != nil || string(buf[:n]) != "live" {
		t.Fatalf("Main contents = %q, %v, want live", buf[:n], err)
	}
}
