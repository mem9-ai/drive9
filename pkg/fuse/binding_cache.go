package fuse

import (
	"strings"

	"golang.org/x/text/unicode/norm"

	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/pathutil"
)

func bindingContains(root, path string) bool {
	return root == "/" || path == root || strings.HasPrefix(path, root+"/")
}

// prepareBindingRefresh runs with FUSE admission paused. Include the ancestor
// edges even if no inode exists at the path that a lookup previously missed.
func (f *FS) prepareBindingRefresh(path string) (viewCacheInvalidation, []string) {
	var plan viewCacheInvalidation
	var retired []string
	snapshot := f.inodes.Snapshot()
	parents := make(map[string]uint64)
	for _, inode := range snapshot {
		if inode.IsDir {
			for alias := range inode.Paths {
				parents[alias] = inode.Ino
			}
		}
	}

	entries := make(map[viewCacheEntry]struct{})
	addEntry := func(child string) {
		if parent := parents[parentDir(child)]; parent != 0 && child != "/" {
			name := pathutil.BaseName(child)
			entries[viewCacheEntry{parent, name}] = struct{}{}
		}
	}
	for child := path; child != "/"; child = parentDir(child) {
		addEntry(child)
	}
	for _, inode := range snapshot {
		affected := false
		for alias := range inode.Paths {
			if bindingContains(path, alias) && alias != "/" {
				retired = append(retired, alias)
			}
			if bindingContains(path, alias) || bindingContains(alias, path) {
				affected = true
				addEntry(alias)
			}
		}
		if affected {
			plan.inodes = append(plan.inodes, inode.Ino)
		}
	}

	f.unicodeSpellingsMu.Lock()
	for entry := range entries {
		plan.entries = append(plan.entries, entry)
		nfd := norm.NFD.String(entry.name)
		if nfd != entry.name {
			plan.entries = append(plan.entries, viewCacheEntry{entry.parent, nfd})
		}
		for spelling := range f.unicodeSpellings[unicodeSpellingKey{entry.parent, entry.name}] {
			if spelling != nfd {
				plan.entries = append(plan.entries, viewCacheEntry{entry.parent, spelling})
			}
		}
	}
	f.unicodeSpellingsMu.Unlock()
	return plan, retired
}

func (f *FS) refreshBindingCaches(path string, retired []string) {
	f.events.Emit(fs.Event{Kind: fs.EventInvalidated, Path: path})
	f.viewMu.Lock()
	f.viewGen.Add(1)
	if path == "/" && f.submountRoot(path) {
		// Inode 1 survives a binding refresh. Discard its old server identity
		// so the new view can update it instead of treating it as a replacement.
		f.inodes.mu.Lock()
		if root := f.inodes.byInode[1]; root != nil {
			f.inodes.dropIdentityLocked(root)
			root.ProjectedDir, root.HasMode, root.Revision = false, false, 0
			f.inodes.bumpMetaLocked(root)
		}
		f.inodes.mu.Unlock()
	}
	if f.publishedBatch != nil {
		clear(f.publishedBatch.dirs)
		f.publishedBatch.headMisses = publishedHeadMisses{}
	}
	if f.publishedOpens != nil {
		clear(f.publishedOpens.entries)
	}
	if f.Ctx.DirCache != nil {
		for ancestor := parentDir(path); ; ancestor = parentDir(ancestor) {
			f.Ctx.DirCache.Invalidate(ancestor)
			if ancestor == "/" {
				break
			}
		}
	}
	f.viewMu.Unlock()
	for _, dh := range f.dirs.snapshot() {
		dir, live := f.inodes.GetPath(dh.ino)
		if !live {
			continue
		}
		if bindingContains(path, dir) {
			dh.bindingChange.Store(dirBindingRetired)
		} else if bindingContains(dir, path) && dh.bindingChange.Load() != dirBindingRetired {
			dh.bindingChange.Store(dirBindingChildrenChanged)
		}
	}
	f.inodes.detachBindingPaths(retired)
}
