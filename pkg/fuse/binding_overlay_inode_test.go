package fuse

import (
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/fs"
)

func TestOverlayRetirementReplacesPublishedAliasCohort(t *testing.T) {
	for _, tc := range []struct {
		name        string
		forgetFirst bool
	}{
		{name: "forget before release", forgetFirst: true},
		{name: "release before forget"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const (
				a  = "/deps/go/a"
				b  = "/deps/go/b"
				id = "bound_tool"
			)
			now := time.Unix(123, 0)
			table := NewInodeToPath()
			old := table.LookupWithIdentity(a, id, 2, false, 7, now)
			if got := table.LookupWithIdentity(b, id, 2, false, 7, now); got != old {
				t.Fatalf("hardlink got inode %d, want %d", got, old)
			}
			table.UpdateMode(old, syscall.S_IFREG|0o444)
			table.UpdateRevision(old, 5)
			live := true
			table.HasLiveUse = func(ino uint64) bool { return ino == old && live }

			aliases := table.retirePublishedForOverlay(a, old, id)
			slices.Sort(aliases)
			if !slices.Equal(aliases, []string{a, b}) {
				t.Fatalf("retired aliases = %v, want both published names", aliases)
			}
			for _, name := range aliases {
				if got, ok := table.GetInode(name); ok {
					t.Errorf("old alias %q still maps to %d", name, got)
				}
			}
			if got, ok := table.GetPath(old); ok {
				t.Errorf("retired inode still resolves pathname %q", got)
			}

			local := table.Lookup(a, false, 8, now)
			remote := table.EnsureInodeWithIdentity(b, id, 2, false, 7, now)
			if local == old || remote == old || local == remote {
				t.Fatalf("old, local and new remote inodes = %d, %d, %d, want distinct", old, local, remote)
			}
			if got := table.LookupWithIdentity("/another-remote-alias", id, 2, false, 7, now); got != remote {
				t.Fatalf("fresh alias Lookup = %d, want %d", got, remote)
			}

			if table.AddAlias(old, b, id, 2, false, 7, now) ||
				table.AddAliasIfAbsent(old, "/orphan", id, 2, false, 7, now) {
				t.Error("a retired inode accepted a new reference")
			}
			table.SetIdentity(old, "bound_stale_identity", 9)
			table.SetIdentityWithKind(old, "bound_stale_directory", 9, true)
			row := &fs.Entry{Name: "a", Ino: old, Attr: fs.Attr{Kind: fs.KindFile, ResourceID: id}}
			if got, emitted := table.emitListingInode(a, row, table.CurrentMetaSeq(), true, func(ino uint64) bool {
				if ino != 0 {
					t.Errorf("old directory row emitted inode %d", ino)
				}
				return true
			}); got != 0 || !emitted {
				t.Fatalf("old directory row = (%d, %t), want names only", got, emitted)
			}

			expectRetired := func(wantLookups int64) {
				t.Helper()
				entry, ok := table.GetEntry(old)
				if !ok || !entry.OverlayRetired || !entry.Detached || !entry.Unlinked || len(entry.Paths) != 0 ||
					entry.Nlookup != wantLookups || entry.ResourceID != id || entry.Size != 7 ||
					entry.Mode != syscall.S_IFREG|0o444 || entry.Revision != 5 || !entry.Mtime.Equal(now) {
					t.Fatalf("old inode lost its pinned metadata or references: %+v, exists %t", entry, ok)
				}
			}
			forget := func() { table.ForgetReclaim(old, 2, true) }
			release := func() {
				live = false
				table.CollectDetached(old)
			}
			expectRetired(2)
			if tc.forgetFirst {
				forget()
				expectRetired(0)
				release()
			} else {
				release()
				expectRetired(2)
				forget()
			}
			if _, ok := table.GetEntry(old); ok {
				t.Fatal("retired inode survived after both references ended")
			}
			if got := table.LookupWithIdentity("/post-release-alias", id, 2, false, 7, now); got != remote {
				t.Fatalf("cleanup removed the fresh resource index: lookup = %d, want %d", got, remote)
			}
		})
	}
}

func TestOverlayRetirementRequiresExactLivePublishedMapping(t *testing.T) {
	const (
		path = "/deps/go/file"
		id   = "bound_tool"
	)
	table := NewInodeToPath()
	now := time.Unix(123, 0)
	published := table.EnsureInodeWithIdentity(path, id, 1, false, 7, now)
	ordinary := table.LookupWithIdentity("/ordinary", "ordinary", 1, false, 8, now)

	if aliases := table.retirePublishedForOverlay("/different-path", published, id); aliases != nil {
		t.Errorf("mismatched path retired %v", aliases)
	}
	if aliases := table.retirePublishedForOverlay(path, ordinary, id); aliases != nil {
		t.Errorf("mismatched inode retired %v", aliases)
	}
	if aliases := table.retirePublishedForOverlay(path, published, "bound_different"); aliases != nil {
		t.Errorf("mismatched identity retired %v", aliases)
	}
	if aliases := table.retirePublishedForOverlay("/ordinary", ordinary, "ordinary"); aliases != nil {
		t.Errorf("ordinary identity retired %v", aliases)
	}
	if got, _ := table.GetInode(path); got != published {
		t.Fatalf("failed attempts modified the live mapping: inode %d, want %d", got, published)
	}
	if aliases := table.retirePublishedForOverlay(path, published, id); !slices.Equal(aliases, []string{path}) {
		t.Fatalf("matching retirement = %v, want %q", aliases, path)
	}
	if _, ok := table.GetEntry(published); ok {
		t.Fatal("retired an unreferenced inode without collecting it")
	}
}
