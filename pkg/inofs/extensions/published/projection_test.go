package published

import (
	"context"
	"errors"
	"os"
	"sort"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/inofs"
	"github.com/mem9-ai/drive9/pkg/inofs/extensions/cache"
	"github.com/mem9-ai/drive9/pkg/inofs/extensions/posix"
)

func seedMainDir(t *testing.T, main *fakeMain, parent uint64, name string) inofs.Attr {
	t.Helper()
	attr, err := main.mem.Mkdir(context.Background(), parent, name, 0o755)
	if err != nil {
		t.Fatalf("mkdir %s: %v", name, err)
	}
	return attr
}

func bindTestTarget(t *testing.T, r *Router, branch *fakeBranch, path string) *Target {
	t.Helper()
	target, err := r.NewTarget(TargetSpec{FSID: "drive_a"})
	if err != nil {
		t.Fatalf("NewTarget: %v", err)
	}
	plan, err := r.ResolveBindingPath(context.Background(), path)
	if err != nil {
		t.Fatalf("ResolveBindingPath(%s): %v", path, err)
	}
	if err := r.ActivateBindingPlan(target, plan); err != nil {
		t.Fatalf("ActivateBindingPlan: %v", err)
	}
	_ = branch
	return target
}

func TestPublishedBindingProjectionAndUnbind(t *testing.T) {
	ctx := context.Background()

	t.Run("real ancestor and existing P file", func(t *testing.T) {
		main := newFakeMain()
		deps := seedMainDir(t, main, inofs.RootIno, "deps")
		oldP := seedFile(t, main.mem, deps.Ino, "go", "main-old-go")
		seedFile(t, main.mem, deps.Ino, "README.txt", "readme")

		branch := newFakeBranch()
		seedFile(t, branch.mem, inofs.RootIno, "tool.txt", "tool")
		r := newTestRouter(t, main, nil, branch)
		target := bindTestTarget(t, r, branch, "/deps/go")

		rootDeps, err := r.Lookup(ctx, inofs.RootIno, "deps")
		if err != nil {
			t.Fatalf("Lookup deps: %v", err)
		}
		if rootDeps.Ino != deps.Ino || inofs.IsPublishedIno(rootDeps.Ino) || rootDeps.Kind != inofs.KindDir {
			t.Fatalf("real ancestor attr = %+v, want Main deps ino %d", rootDeps, deps.Ino)
		}

		pRoot, err := r.Lookup(ctx, rootDeps.Ino, "go")
		if err != nil {
			t.Fatalf("Lookup P root: %v", err)
		}
		if !inofs.IsPublishedIno(pRoot.Ino) || pRoot.Ino == inofs.RootIno || pRoot.Kind != inofs.KindDir {
			t.Fatalf("P root attr = %+v, want Published dir ino", pRoot)
		}
		if pRoot.Ino == oldP.Ino {
			t.Fatal("P root reused old Main inode")
		}
		dotRoot, err := r.Lookup(ctx, pRoot.Ino, ".")
		if err != nil || dotRoot.Ino != pRoot.Ino {
			t.Fatalf("P root Lookup(.) = (%+v, %v), want ino %d", dotRoot, err, pRoot.Ino)
		}
		pParent, err := r.Lookup(ctx, pRoot.Ino, "..")
		if err != nil || pParent.Ino != deps.Ino {
			t.Fatalf("P root Lookup(..) = (%+v, %v), want Main deps ino %d", pParent, err, deps.Ino)
		}

		tool, err := r.Lookup(ctx, pRoot.Ino, "tool.txt")
		if err != nil || !inofs.IsPublishedIno(tool.Ino) {
			t.Fatalf("Lookup A child = (%+v, %v), want Published ino", tool, err)
		}
		buf := make([]byte, 4)
		if n, err := r.ReadAt(ctx, tool.Ino, 0, buf); err != nil || n != 4 || string(buf) != "tool" {
			t.Fatalf("ReadAt A child = (%d, %q, %v)", n, buf[:n], err)
		}
		toolParent, err := r.Lookup(ctx, tool.Ino, "..")
		if err != nil || toolParent.Ino != pRoot.Ino {
			t.Fatalf("A child Lookup(..) = (%+v, %v), want P root %d", toolParent, err, pRoot.Ino)
		}

		entries, err := r.ReadDir(ctx, deps.Ino)
		if err != nil {
			t.Fatalf("ReadDir deps: %v", err)
		}
		var sawReadme, sawGo bool
		for _, e := range entries {
			switch e.Name {
			case "README.txt":
				sawReadme = true
				if inofs.IsPublishedIno(e.Ino) {
					t.Fatalf("README.txt leaked Published ino %d", e.Ino)
				}
			case "go":
				sawGo = true
				if e.Ino != pRoot.Ino || e.Kind != inofs.KindDir {
					t.Fatalf("projected go entry = %+v, want P root %d", e, pRoot.Ino)
				}
				if e.Ino == oldP.Ino {
					t.Fatal("ReadDir published the shadowed Main go inode")
				}
			}
		}
		if !sawReadme || !sawGo {
			t.Fatalf("ReadDir deps entries = %+v, want README.txt and projected go", entries)
		}

		r.PinIno(pRoot.Ino)
		if got := r.Unbind(); got != target {
			t.Fatalf("Unbind = %p, want target %p", got, target)
		}
		restored, err := r.Lookup(ctx, deps.Ino, "go")
		if err != nil || restored.Ino != oldP.Ino || inofs.IsPublishedIno(restored.Ino) {
			t.Fatalf("post-unbind Lookup go = (%+v, %v), want restored Main ino %d", restored, err, oldP.Ino)
		}
		oldRoot, err := r.GetAttr(ctx, pRoot.Ino)
		if err != nil || oldRoot.Ino != pRoot.Ino {
			t.Fatalf("old Published inode after unbind = (%+v, %v), want retired target attr", oldRoot, err)
		}
		r.UnpinIno(pRoot.Ino)
	})

	t.Run("missing ancestors", func(t *testing.T) {
		main := newFakeMain()
		branch := newFakeBranch()
		seedFile(t, branch.mem, inofs.RootIno, "tool.txt", "tool")
		r := newTestRouter(t, main, nil, branch)
		bindTestTarget(t, r, branch, "/deps/go")

		deps, err := r.Lookup(ctx, inofs.RootIno, "deps")
		if err != nil {
			t.Fatalf("Lookup synthetic deps: %v", err)
		}
		if !inofs.IsPublishedIno(deps.Ino) || deps.Ino == inofs.RootIno || deps.Kind != inofs.KindDir ||
			deps.Mode != 0o555 || deps.Nlink != 2 || !deps.Mtime.Equal(time.Unix(0, 0)) {
			t.Fatalf("synthetic ancestor attr = %+v, want Published 0555/Nlink2/epoch dir", deps)
		}
		if deps.Revision != 0 || deps.StorageType != "" || deps.ContentLayout != "" {
			t.Fatalf("synthetic ancestor leaked backend identity: %+v", deps)
		}
		pRoot, err := r.Lookup(ctx, deps.Ino, "go")
		if err != nil || !inofs.IsPublishedIno(pRoot.Ino) || pRoot.Ino == deps.Ino {
			t.Fatalf("synthetic Lookup(go) = (%+v, %v)", pRoot, err)
		}
		if _, err := r.Lookup(ctx, pRoot.Ino, "tool.txt"); err != nil {
			t.Fatalf("Lookup under P root: %v", err)
		}
		depsParent, err := r.Lookup(ctx, deps.Ino, "..")
		if err != nil || depsParent.Ino != inofs.RootIno {
			t.Fatalf("synthetic deps Lookup(..) = (%+v, %v), want root", depsParent, err)
		}
		pParent, err := r.Lookup(ctx, pRoot.Ino, "..")
		if err != nil || pParent.Ino != deps.Ino {
			t.Fatalf("P root Lookup(..) = (%+v, %v), want synthetic deps %d", pParent, err, deps.Ino)
		}
		entries, err := r.ReadDir(ctx, deps.Ino)
		if err != nil || len(entries) != 1 || entries[0].Name != "go" || entries[0].Ino != pRoot.Ino {
			t.Fatalf("ReadDir synthetic deps = (%+v, %v), want only go -> %d", entries, err, pRoot.Ino)
		}
		if _, err := r.Lookup(ctx, deps.Ino, "missing"); !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("Lookup missing under synthetic deps = %v, want ErrNotFound", err)
		}
		page, err := r.ReadDirPage(ctx, deps.Ino, "cursor", 10)
		if err != nil || len(page.Entries) != 0 {
			t.Fatalf("ReadDirPage synthetic with cursor = (%+v, %v), want empty", page, err)
		}

		r.Unbind()
		if _, err := r.Lookup(ctx, inofs.RootIno, "deps"); !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("post-unbind missing Lookup = %v, want ErrNotFound", err)
		}
	})

	t.Run("existing P directory restores Main on unbind", func(t *testing.T) {
		main := newFakeMain()
		deps := seedMainDir(t, main, inofs.RootIno, "deps")
		oldP := seedMainDir(t, main, deps.Ino, "go")
		branch := newFakeBranch()
		r := newTestRouter(t, main, nil, branch)
		bindTestTarget(t, r, branch, "/deps/go")
		pRoot, err := r.Lookup(ctx, deps.Ino, "go")
		if err != nil || !inofs.IsPublishedIno(pRoot.Ino) || pRoot.Ino == oldP.Ino {
			t.Fatalf("existing P dir projection = (%+v, %v)", pRoot, err)
		}
		r.Unbind()
		restored, err := r.Lookup(ctx, deps.Ino, "go")
		if err != nil || restored.Ino != oldP.Ino || restored.Kind != inofs.KindDir {
			t.Fatalf("restored Main dir = (%+v, %v), want ino %d", restored, err, oldP.Ino)
		}
	})

	t.Run("ENOTDIR ancestor at bind", func(t *testing.T) {
		main := newFakeMain()
		seedFile(t, main.mem, inofs.RootIno, "deps", "not a dir")
		r := newTestRouter(t, main, nil)
		if _, err := r.ResolveBindingPath(ctx, "/deps/go"); !errors.Is(err, inofs.ErrNotDir) {
			t.Fatalf("ResolveBindingPath = %v, want ErrNotDir", err)
		}
	})

	t.Run("invalid binding paths", func(t *testing.T) {
		main := newFakeMain()
		r := newTestRouter(t, main, nil)
		for _, path := range []string{"", "/", "/deps/", "deps/go", "/deps/../go", "/deps//go", "/deps\\go"} {
			if _, err := r.ResolveBindingPath(ctx, path); err == nil {
				t.Fatalf("ResolveBindingPath(%q) succeeded, want error", path)
			}
		}
	})

	t.Run("external deletion and non-directory replacement keep P anchored", func(t *testing.T) {
		main := newFakeMain()
		deps := seedMainDir(t, main, inofs.RootIno, "deps")
		branch := newFakeBranch()
		seedFile(t, branch.mem, inofs.RootIno, "tool", "tool")
		r := newTestRouter(t, main, nil, branch)
		bindTestTarget(t, r, branch, "/deps/go")

		if err := main.mem.Rmdir(ctx, inofs.RootIno, "deps"); err != nil {
			t.Fatalf("external Rmdir deps: %v", err)
		}
		synthetic, err := r.Lookup(ctx, inofs.RootIno, "deps")
		if err != nil || !inofs.IsPublishedIno(synthetic.Ino) || synthetic.Mode != 0o555 || synthetic.Ino == deps.Ino {
			t.Fatalf("missing ancestor projection = (%+v, %v), want synthetic 0555", synthetic, err)
		}
		pRoot, err := r.Lookup(ctx, synthetic.Ino, "go")
		if err != nil || !inofs.IsPublishedIno(pRoot.Ino) {
			t.Fatalf("P root after external delete = (%+v, %v)", pRoot, err)
		}
		if _, err := r.Lookup(ctx, pRoot.Ino, "tool"); err != nil {
			t.Fatalf("P child after external delete: %v", err)
		}

		if _, _, err := main.mem.Create(ctx, inofs.RootIno, "deps", 0o644, uint32(os.O_RDWR|os.O_CREATE)); err != nil {
			t.Fatalf("external replace deps with file: %v", err)
		}
		synthetic2, err := r.Lookup(ctx, inofs.RootIno, "deps")
		if err != nil || !inofs.IsPublishedIno(synthetic2.Ino) || synthetic2.Mode != 0o555 {
			t.Fatalf("non-dir ancestor projection = (%+v, %v), want synthetic 0555", synthetic2, err)
		}
		pRoot2, err := r.Lookup(ctx, synthetic2.Ino, "go")
		if err != nil || !inofs.IsPublishedIno(pRoot2.Ino) {
			t.Fatalf("P root after non-dir replacement = (%+v, %v)", pRoot2, err)
		}
	})
}

func TestPublishedD9RootAndMergedPagination(t *testing.T) {
	ctx := context.Background()

	t.Run("D9 root GetAttr and dot lookup avoid Main root GetAttr", func(t *testing.T) {
		main := newFakeMain()
		seedFile(t, main.mem, inofs.RootIno, "ordinary.txt", "ordinary")
		oldDeps := seedFile(t, main.mem, inofs.RootIno, "deps", "main-deps")
		branch := newFakeBranch()
		r := newTestRouter(t, main, nil, branch)
		bindTestTarget(t, r, branch, "/deps")

		root, err := r.GetAttr(ctx, inofs.RootIno)
		if err != nil {
			t.Fatalf("GetAttr root: %v", err)
		}
		if root.Ino != inofs.RootIno || root.Kind != inofs.KindDir || root.Mode != 0o755 || root.Nlink != 2 ||
			!root.Mtime.Equal(time.Unix(0, 0)) || root.Revision != 0 || root.StorageType != "" {
			t.Fatalf("D9 root attr = %+v, want 0755/Nlink2/epoch/no identity", root)
		}
		if main.rootGetAttrCalls.Load() != 0 {
			t.Fatalf("D9 GetAttr called Main root GetAttr %d times", main.rootGetAttrCalls.Load())
		}
		dot, err := r.Lookup(ctx, inofs.RootIno, ".")
		if err != nil || dot.Mode != 0o755 || dot.Nlink != 2 {
			t.Fatalf("root Lookup(.) = (%+v, %v), want D9 attr", dot, err)
		}
		dotdot, err := r.Lookup(ctx, inofs.RootIno, "..")
		if err != nil || dotdot.Ino != inofs.RootIno {
			t.Fatalf("root Lookup(..) = (%+v, %v)", dotdot, err)
		}
		if main.rootGetAttrCalls.Load() != 0 {
			t.Fatalf("D9 dot lookups called Main root GetAttr %d times", main.rootGetAttrCalls.Load())
		}

		pRoot, err := r.Lookup(ctx, inofs.RootIno, "deps")
		if err != nil || !inofs.IsPublishedIno(pRoot.Ino) || pRoot.Ino == oldDeps.Ino {
			t.Fatalf("root projected deps = (%+v, %v)", pRoot, err)
		}
		entries, err := r.ReadDir(ctx, inofs.RootIno)
		if err != nil {
			t.Fatalf("root ReadDir: %v", err)
		}
		var sawOrdinary, sawDeps bool
		for _, e := range entries {
			switch e.Name {
			case "ordinary.txt":
				sawOrdinary = true
			case "deps":
				sawDeps = true
				if e.Ino != pRoot.Ino {
					t.Fatalf("root merged deps entry ino = %d, want %d", e.Ino, pRoot.Ino)
				}
			}
		}
		if !sawOrdinary || !sawDeps {
			t.Fatalf("root merged entries = %+v, want ordinary.txt and projected deps", entries)
		}
		if main.rootGetAttrCalls.Load() != 0 {
			t.Fatalf("D9 root ReadDir called Main root GetAttr %d times", main.rootGetAttrCalls.Load())
		}

		_, f, err := r.Create(ctx, inofs.RootIno, "new.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("Create ordinary Main child under D9 root: %v", err)
		}
		_ = f.Release(ctx)
	})

	t.Run("remoteRoot non-root delegates root GetAttr but still merges ReadDir", func(t *testing.T) {
		main := newFakeMain()
		seedMainDir(t, main, inofs.RootIno, "deps")
		branch := newFakeBranch()
		r := newTestRouter(t, main, func(cfg *Config) { cfg.RemoteRoot = "/sub" }, branch)
		bindTestTarget(t, r, branch, "/deps")
		root, err := r.GetAttr(ctx, inofs.RootIno)
		if err != nil {
			t.Fatalf("GetAttr root: %v", err)
		}
		if main.rootGetAttrCalls.Load() != 1 || inofs.IsPublishedIno(root.Ino) {
			t.Fatalf("remoteRoot != / root GetAttr calls=%d attr=%+v, want Main delegation", main.rootGetAttrCalls.Load(), root)
		}
		entries, err := r.ReadDir(ctx, inofs.RootIno)
		if err != nil {
			t.Fatalf("root ReadDir: %v", err)
		}
		found := false
		for _, e := range entries {
			if e.Name == "deps" && inofs.IsPublishedIno(e.Ino) {
				found = true
			}
		}
		if !found {
			t.Fatalf("root ReadDir did not merge binding with remoteRoot=/sub: %+v", entries)
		}
	})

	t.Run("merged pagination limit one and ordinary pages", func(t *testing.T) {
		main := newFakeMain()
		seedMainDir(t, main, inofs.RootIno, "deps")
		branch := newFakeBranch()
		rootEntries := []inofs.DirEntry{
			mainDirEntry(t, inofs.RootIno+100, "aaa", inofs.KindRegular),
			mainDirEntry(t, inofs.RootIno+101, "deps", inofs.KindRegular),
			mainDirEntry(t, inofs.RootIno+102, "bbb", inofs.KindRegular),
			mainDirEntry(t, inofs.RootIno+103, "ccc", inofs.KindRegular),
		}
		var requestedLimits []int
		main.readDirPageHook = func(_ context.Context, _ uint64, cursor string, limit int) (inofs.DirPage, error) {
			requestedLimits = append(requestedLimits, limit)
			start, _ := strconv.Atoi(cursor)
			if start > len(rootEntries) {
				start = len(rootEntries)
			}
			end := len(rootEntries)
			if limit > 0 && start+limit < end {
				end = start + limit
			}
			next := ""
			if end < len(rootEntries) {
				next = strconv.Itoa(end)
			}
			return inofs.DirPage{Entries: append([]inofs.DirEntry(nil), rootEntries[start:end]...), NextCursor: next}, nil
		}
		r := newTestRouter(t, main, nil, branch)
		bindTestTarget(t, r, branch, "/deps")

		first, err := r.ReadDirPage(ctx, inofs.RootIno, "", 1)
		if err != nil {
			t.Fatalf("ReadDirPage limit=1 first: %v", err)
		}
		if len(first.Entries) != 1 || first.Entries[0].Name != "deps" || !inofs.IsPublishedIno(first.Entries[0].Ino) || first.NextCursor == "" {
			t.Fatalf("limit=1 first page = %+v, want projected deps + cursor", first)
		}
		if len(requestedLimits) != 0 {
			t.Fatalf("limit=1 first page read Main early: limits=%v", requestedLimits)
		}

		var all []inofs.DirEntry
		all = append(all, first.Entries...)
		cursor := first.NextCursor
		for cursor != "" {
			page, err := r.ReadDirPage(ctx, inofs.RootIno, cursor, 1)
			if err != nil {
				t.Fatalf("ReadDirPage limit=1 next: %v", err)
			}
			all = append(all, page.Entries...)
			cursor = page.NextCursor
		}
		names := entryNames(all)
		want := []string{"aaa", "bbb", "ccc", "deps"}
		sort.Strings(names)
		if len(names) != len(want) {
			t.Fatalf("limit=1 merged names = %v, want %v", names, want)
		}
		for i := range want {
			if names[i] != want[i] {
				t.Fatalf("limit=1 merged names = %v, want %v", names, want)
			}
		}

		requestedLimits = nil
		page1, err := r.ReadDirPage(ctx, inofs.RootIno, "", 2)
		if err != nil {
			t.Fatalf("ReadDirPage limit=2 first: %v", err)
		}
		if len(page1.Entries) != 2 || page1.Entries[0].Name != "aaa" || page1.Entries[1].Name != "deps" || page1.NextCursor == "" {
			t.Fatalf("limit=2 first page = %+v, want aaa + projected deps", page1)
		}
		if len(requestedLimits) != 1 || requestedLimits[0] != 1 {
			t.Fatalf("limit=2 first Main page limits = %v, want [1]", requestedLimits)
		}
		page2, err := r.ReadDirPage(ctx, inofs.RootIno, page1.NextCursor, 2)
		if err != nil {
			t.Fatalf("ReadDirPage limit=2 second: %v", err)
		}
		if got := entryNames(page2.Entries); len(got) != 2 || got[0] != "bbb" || got[1] != "ccc" || page2.NextCursor != "" {
			t.Fatalf("limit=2 second page = %v cursor=%q, want [bbb ccc] EOF", got, page2.NextCursor)
		}

		pageDefault, err := r.ReadDirPage(ctx, inofs.RootIno, "", 0)
		if err != nil {
			t.Fatalf("ReadDirPage limit=0: %v", err)
		}
		if got := entryNames(pageDefault.Entries); len(got) != 4 {
			t.Fatalf("limit=0 merged entries = %v, want 4", got)
		}

		r.Unbind()
		unbound, err := r.ReadDirPage(ctx, inofs.RootIno, "", 10)
		if err != nil {
			t.Fatalf("ReadDirPage after unbind: %v", err)
		}
		foundMainDeps := false
		for _, e := range unbound.Entries {
			if e.Name == "deps" && !inofs.IsPublishedIno(e.Ino) {
				foundMainDeps = true
			}
		}
		if !foundMainDeps {
			t.Fatalf("post-unbind root entries did not restore Main deps: %+v", unbound.Entries)
		}
	})
}

func mainDirEntry(t *testing.T, ino uint64, name string, kind inofs.NodeKind) inofs.DirEntry {
	t.Helper()
	attr := inofs.Attr{Ino: ino, Kind: kind, Mode: 0o644, Nlink: 1, Revision: 1}
	if kind == inofs.KindDir {
		attr.Mode = 0o755
		attr.Nlink = 2
	}
	return inofs.DirEntry{Ino: ino, Name: name, Kind: kind, Attr: &attr}
}

func entryNames(entries []inofs.DirEntry) []string {
	out := make([]string, len(entries))
	for i, e := range entries {
		out[i] = e.Name
	}
	return out
}

func TestPublishedConcurrentDirPages(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := &Router{}
		fs := newFakeMain()
		first := &Target{router: r, branch: fs, started: true}
		second := &Target{router: r, branch: fs, started: true}
		gate := make(chan struct{})
		fs.readDirPageHook = func(ctx context.Context, ino uint64, cursor string, limit int) (inofs.DirPage, error) {
			select {
			case <-gate:
				return inofs.DirPage{NextCursor: cursor + "next"}, nil
			case <-ctx.Done():
				return inofs.DirPage{}, ctx.Err()
			}
		}
		read := func(ctx context.Context, target *Target, ino uint64, cursor string, limit int) <-chan error {
			done := make(chan error, 1)
			go func() {
				page, err := r.readBranchDirPage(ctx, target, ino, cursor, limit, nil, nil, false)
				if err == nil && page.NextCursor != cursor+"next" {
					t.Errorf("unexpected page: %+v", page)
				}
				done <- err
			}()
			return done
		}
		ctx := t.Context()
		leaderCtx, stopLeader := context.WithCancel(ctx)
		defer stopLeader()
		waitCtx, stopWait := context.WithCancel(ctx)
		defer stopWait()
		leader := read(leaderCtx, first, 1, "", 10)
		synctest.Wait()
		waiter := read(waitCtx, first, 1, "", 10)
		others := []<-chan error{
			read(ctx, first, 1, "", 10),
			read(ctx, first, 1, "", 10),
			read(ctx, first, 1, "cursor", 10),
			read(ctx, first, 1, "", 11),
			read(ctx, first, 2, "", 10),
			read(ctx, second, 1, "", 10),
		}
		synctest.Wait()
		if got := fs.readDirPageCalls.Load(); got != 5 {
			t.Errorf("backend calls = %d, want one for each of five distinct target/page keys", got)
		}
		stopWait()
		requireErr(t, "canceled waiter", <-waiter, context.Canceled)
		stopLeader()
		requireErr(t, "canceled leader", <-leader, context.Canceled)
		synctest.Wait()
		if got := fs.readDirPageCalls.Load(); got != 6 {
			t.Errorf("calls after cancellation = %d, want one replacement fetch", got)
		}
		close(gate)
		for _, done := range others {
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		}
		if err := <-read(ctx, first, 1, "", 10); err != nil || fs.readDirPageCalls.Load() != 7 {
			t.Fatalf("completed flight reused: calls=%d err=%v", fs.readDirPageCalls.Load(), err)
		}
	})
}

func TestPublishedDirPageServerCancellationIsShared(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fs := newFakeMain()
		target := &Target{router: &Router{}}
		leader, cancel := context.WithCancel(t.Context())
		defer cancel()
		serverErr := &client.PublishedError{StatusCode: 499, Code: client.V2MetaErrCodeCanceled}
		fs.readDirPageHook = func(ctx context.Context, _ uint64, _ string, _ int) (inofs.DirPage, error) {
			<-leader.Done()
			return inofs.DirPage{}, errors.Join(context.Canceled, serverErr)
		}
		done := make(chan error, 2)
		read := func(ctx context.Context) {
			_, err := target.readPage(ctx, fs, dirPageKey{ino: 1, limit: 1})
			done <- err
		}
		go read(leader)
		synctest.Wait()
		go read(t.Context())
		synctest.Wait()
		cancel()
		for range 2 {
			if err := <-done; !errors.Is(err, serverErr) {
				t.Fatalf("lost server response: %v", err)
			}
		}
		if n := fs.readDirPageCalls.Load(); n != 1 {
			t.Fatalf("server cancellation caused %d fetches", n)
		}
	})
}

func TestPublishedEnforceOpenAndSearch(t *testing.T) {
	b := newFakeBranch()
	dir, err := b.mem.Mkdir(t.Context(), 1, "private", 0o600)
	if err != nil {
		t.Fatal(err)
	}
	seedFile(t, b.mem, dir.Ino, "child", "data")
	file := seedFile(t, b.mem, 1, "secret", "data")
	mode := uint32(0o200)
	if _, err = b.mem.SetAttr(t.Context(), file.Ino, inofs.SetAttrRequest{Mode: &mode}); err != nil {
		t.Fatal(err)
	}
	r := newTestRouter(t, newFakeMain(), nil, b)
	bindTestTarget(t, r, b, "/deps")
	ctx := inofs.WithCaller(t.Context(), 1001, 1001)
	root, err := r.Lookup(ctx, 1, "deps")
	if err != nil {
		t.Fatal(err)
	}
	secret, err := r.Lookup(ctx, root.Ino, "secret")
	if err != nil {
		t.Fatal(err)
	}
	if h, err := r.Open(ctx, secret.Ino, 0); !errors.Is(err, inofs.ErrAccess) {
		if h != nil {
			_ = h.Release(ctx)
		}
		t.Errorf("read denied file: %v", err)
	}
	private, err := r.Lookup(ctx, root.Ino, "private")
	if err != nil {
		t.Fatal(err)
	}
	_, err = r.Lookup(ctx, private.Ino, "child")
	requireErr(t, "search directory without X", err, inofs.ErrAccess)
}

func TestPublishedProjectedLookupPins(t *testing.T) {
	main := newFakeMain()
	a := seedMainDir(t, main, 1, "a")
	b := seedMainDir(t, main, a.Ino, "b")
	branch := newFakeBranch()
	r := newTestRouter(t, main, func(c *Config) { c.MaxTrackedInodes = 1 }, branch)
	bindTestTarget(t, r, branch, "/a/b/missing/deps")
	r.PinIno(a.Ino)
	defer r.UnpinIno(a.Ino)
	for _, k := range []dentryKey{{b.Ino, ".."}, {1, "a"}, {a.Ino, "b"}, {b.Ino, "missing"}} {
		receipt := inofs.NewLookupPinReceipt()
		attr, err := r.Lookup(inofs.WithLookupPin(t.Context(), receipt), k.parent, k.name)
		if err != nil {
			t.Fatal(err)
		}
		if got := r.mainPins[a.Ino]; got != main.pinner.count(a.Ino) {
			t.Errorf("%s: tracked %d actual %d", k.name, got, main.pinner.count(a.Ino))
		}
		if k.name == "missing" {
			root, err := r.Lookup(inofs.WithLookupPin(t.Context(), receipt), attr.Ino, "deps")
			if err != nil {
				t.Fatal(err)
			}
			for _, ino := range []uint64{attr.Ino, root.Ino} {
				if m, ok := inspectMapping(r, ino); !ok || m.kernelPins != 1 {
					t.Errorf("missing pre-pin %d: %+v", ino, m)
				}
			}
		}
		receipt.ReleaseAll(r)
		if r.mainPins[a.Ino] != 1 || main.pinner.count(a.Ino) != 1 {
			t.Errorf("%s: damaged existing pin", k.name)
		}
	}
}

func TestPublishedLateWaiterInterrupt(t *testing.T) {
	for _, status := range []int{499, 504} {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		key := dirPageKey{ino: 1, limit: 1}
		server := &client.PublishedError{StatusCode: status}
		flight := &dirPageFlight{done: make(chan struct{}), err: server}
		close(flight.done)
		target := &Target{router: &Router{}, pages: map[dirPageKey]*dirPageFlight{key: flight}}
		_, err := target.readPage(interruptOnWait{ctx, cancel}, newFakeMain(), key)
		if !errors.Is(err, server) {
			t.Errorf("lost HTTP %d: %v", status, err)
		}
	}
}

type interruptOnWait struct {
	context.Context
	cancel context.CancelFunc
}

func (c interruptOnWait) Done() <-chan struct{} { c.cancel(); return c.Context.Done() }

func TestPublishedMainParentSearch(t *testing.T) {
	const owner = 1001
	for _, tc := range []struct {
		name      string
		mode, uid uint32
		kernel    bool
		want      error
	}{
		{"no search", 0o600, owner, false, inofs.ErrAccess},
		{"owner", 0o700, owner, false, nil},
		{"other", 0o755, 2002, false, nil},
		{"search only", 0o111, 2002, false, nil},
		{"kernel permissions", 0o600, owner, true, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := inofs.WithCaller(t.Context(), tc.uid, tc.uid)
			main := newFakeMain()
			private, err := main.mem.Mkdir(ctx, inofs.RootIno, "private", tc.mode)
			if err != nil {
				t.Fatal(err)
			}
			seedFile(t, main.mem, private.Ino, "ordinary", "data")
			uid := uint32(owner)
			cached := cache.New(main, cache.Config{Exclusive: true, AttrTTL: time.Minute, EntryTTL: time.Minute})
			stack := posix.New(cached, posix.Config{DefaultUID: &uid, DefaultGID: &uid, DefaultPermissions: tc.kernel})
			b := newFakeBranch()
			r := newTestRouter(t, stack, func(c *Config) { c.DefaultPermissions = tc.kernel }, b)
			bindTestTarget(t, r, b, "/private/deps")
			if _, err := r.Lookup(ctx, inofs.RootIno, "private"); err != nil {
				t.Fatal(err)
			}
			before := main.getAttrCalls.Load()
			attr, err := r.Lookup(ctx, private.Ino, "deps")
			if !errors.Is(err, tc.want) {
				t.Errorf("projected lookup = %v, want %v", err, tc.want)
			}
			if tc.want == nil && !inofs.IsPublishedIno(attr.Ino) {
				t.Errorf("unexpected projected inode %d", attr.Ino)
			}
			if tc.want != nil && b.startCalls.Load() != 0 {
				t.Error("denied lookup started Published target")
			}
			if got := main.getAttrCalls.Load() - before; got != 0 {
				t.Errorf("extra Main GETATTR calls = %d", got)
			}
			if _, err := r.Lookup(ctx, private.Ino, "ordinary"); !errors.Is(err, tc.want) {
				t.Errorf("ordinary lookup = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestPublishedDirectRootSearch(t *testing.T) {
	for _, remoteRoot := range []string{"/", "/sub"} {
		t.Run(remoteRoot, func(t *testing.T) {
			main := newFakeMain()
			mode := uint32(0o600)
			if _, err := main.mem.SetAttr(t.Context(), inofs.RootIno, inofs.SetAttrRequest{Mode: &mode}); err != nil {
				t.Fatal(err)
			}
			b := newFakeBranch()
			r := newTestRouter(t, posix.New(main, posix.Config{}), func(c *Config) { c.RemoteRoot = remoteRoot }, b)
			bindTestTarget(t, r, b, "/deps")
			_, err := r.Lookup(inofs.WithCaller(t.Context(), 1001, 1001), inofs.RootIno, "deps")
			if remoteRoot == "/" {
				if err != nil || main.rootGetAttrCalls.Load() != 0 {
					t.Fatalf("synthetic root lookup: err=%v Main GETATTR=%d", err, main.rootGetAttrCalls.Load())
				}
			} else {
				requireErr(t, "real root search", err, inofs.ErrAccess)
			}
		})
	}
}

func TestPublishedShallowAccess(t *testing.T) {
	uid := uint32(1001)
	ctx := inofs.WithCaller(t.Context(), uid, uid)
	main := newFakeMain()
	a := seedMainDir(t, main, inofs.RootIno, "a")
	private, err := main.mem.Mkdir(ctx, a.Ino, "private", 0600)
	if err != nil {
		t.Fatal(err)
	}
	seedFile(t, main.mem, a.Ino, "sibling", "data")
	stack := posix.New(cache.New(main, cache.Config{Exclusive: true}), posix.Config{DefaultUID: &uid, DefaultGID: &uid})
	b := newFakeBranch()
	r := newTestRouter(t, stack, nil, b)
	bindTestTarget(t, r, b, "/a/private/sub/deps")
	for _, k := range []dentryKey{{inofs.RootIno, "a"}, {a.Ino, "private"}, {a.Ino, "sibling"}} {
		want, err := stack.Lookup(ctx, k.parent, k.name)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := r.Lookup(ctx, k.parent, k.name); err != nil || got.Ino != want.Ino {
			t.Errorf("lookup %s = %d, %v, want %d", k.name, got.Ino, err, want.Ino)
		}
	}
	for _, k := range []dentryKey{{inofs.RootIno, "a"}, {a.Ino, "private"}, {private.Ino, "sub"}} {
		if err := r.Access(ctx, k.parent, inofs.AccessR); err != nil {
			t.Fatal(err)
		}
		page, err := r.ReadDirPage(ctx, k.parent, "", 1)
		if err != nil || len(page.Entries) != 1 || page.Entries[0].Name != k.name {
			t.Errorf("listing %d = %+v, %v, want %s", k.parent, page, err, k.name)
		} else if k.parent == private.Ino && (page.Entries[0].Attr != nil || page.Entries[0].Ino != 0) {
			t.Error("non-searchable directory published child attributes")
		}
	}
	if _, f, err := r.Create(ctx, a.Ino, "newfile", 0644, uint32(os.O_RDWR)); err != nil {
		t.Errorf("sibling create: %v", err)
	} else {
		_ = f.Release(ctx)
	}
	_, err = r.Lookup(ctx, private.Ino, "sub")
	requireErr(t, "search denied", err, inofs.ErrAccess)
	if got, err := r.Lookup(t.Context(), private.Ino, "sub"); err != nil || !inofs.IsPublishedIno(got.Ino) {
		t.Fatalf("deeper projected child = %d, %v", got.Ino, err)
	}
}
