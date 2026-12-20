package writeback

import (
	"testing"

	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
)

func TestFSBindingPendingWork(t *testing.T) {
	const alias = "/src/b"
	const root = "/deps/go"
	cache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	q := &CommitQueue{}
	ns := &asyncNamespaceQueue{}
	w := &Writeback{wbCache: cache, queue: q, asyncNS: ns}
	check := func(name string, want bool) {
		t.Helper()
		if got := w.HasPendingUnder(root, alias); got != want {
			t.Errorf("%s: pending=%v want %v", name, got, want)
		}
		if w.HasPendingUnder("/deps/go2", "/src/b2") {
			t.Errorf("%s blocked unrelated sibling", name)
		}
	}
	pl := cache.AcquirePathLock(alias)
	check("held cache path", true)
	cache.ReleasePathLock(alias, pl)
	check("unlocked", false)
	ns.inFlight = []*asyncNSOp{{kind: nsOpDelete, path: alias}}
	check("namespace alias", true)
	ns.inFlight = nil
	e := &CommitEntry{Path: root + "/pkg/file"}
	q.queue = []*CommitEntry{e}
	check("queued", true)
	q.queue = nil
	q.inFlight = map[string]*CommitEntry{e.Path: e}
	check("in flight", true)
	e.canceled = true
	check("canceled but still running", true)
	e.canceled = false
	q.inFlight = nil
	q.immediate = map[*CommitEntry]struct{}{e: {}}
	check("immediate", true)
	q.immediate = nil
	check("drained", false)
}

func TestFSBindingCommitCleanup(t *testing.T) {
	cq := newLineageQueue(t, "http://127.0.0.1:1")
	w := &Writeback{queue: cq}
	entry := &CommitEntry{Path: "/src/covered", Inode: 3, MutationSeq: 1}
	end, _, err := cq.beginImmediateMutationCommit(t.Context(), entry, false)
	if err != nil || end == nil {
		t.Fatal("immediate", err)
	}
	defer end()
	if !w.HasPendingUnder("/src") || !w.HasPendingUnder("/tool", entry.Path) {
		t.Error("missed pending immediate commit")
	}
	cq.OnCleanup = func(e *CommitEntry) {
		if !cq.HasPath(e.Path) {
			t.Error("test didn't reach active cleanup")
		}
		if w.HasPendingUnder("/src") || w.HasPendingUnder("/tool", e.Path) {
			t.Error("already landed commit blocked bind")
		}
	}
	if err := cq.onCommitSuccess(entry, 0, 3); err != nil {
		t.Fatal(err)
	}
}
