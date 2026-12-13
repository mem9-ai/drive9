package fuse

import (
	"strings"

	"golang.org/x/text/unicode/norm"

	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/mountpath"
	"github.com/mem9-ai/drive9/pkg/pathutil"
)

func bindingContains(root, path string) bool {
	return root == "/" || path == root || strings.HasPrefix(path, root+"/")
}

// A shared ancestor or an existing workspace directory stays in place.
func (f *FS) toolRefreshTop(path string, next toolMounts, replace bool) string {
	if replace {
		return path
	}
	top := path
	f.inodes.mu.RLock()
	defer f.inodes.mu.RUnlock()
	for parent := parentDir(path); parent != "/"; parent = parentDir(parent) {
		for root := range next {
			if root != path && bindingContains(parent, root) {
				return top
			}
		}
		if e := f.inodes.byInode[f.inodes.byPath[parent]]; e != nil && e.IsDir && !e.ProjectedDir {
			break
		}
		top = parent
	}
	return top
}

// top is the outermost directory entry that can change, including projections.
func (f *FS) preparePathRefresh(path, top string) (viewCacheInvalidation, []string) {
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
		if child == top {
			break
		}
	}
	parent := parentDir(top)
	for _, inode := range snapshot {
		affected := false
		for alias := range inode.Paths {
			inside := bindingContains(path, alias)
			if inside || bindingContains(alias, path) && bindingContains(top, alias) {
				if alias != "/" {
					retired = append(retired, alias)
				}
				affected = true
				addEntry(alias)
			}
			if alias == parent {
				affected = true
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

func (f *FS) refreshPathCaches(path, top string, retired []string) {
	f.viewMu.Lock()
	f.epoch.NextEpoch(path)
	if b := f.publishedBatch; b != nil {
		for dir := range b.dirs {
			if bindingContains(path, dir) {
				delete(b.dirs, dir)
			}
		}
		for key := range b.headMisses.entries {
			if bindingContains(path, key.path) {
				b.headMisses.bytes -= key.cost()
				delete(b.headMisses.entries, key)
			}
		}
	}
	if f.publishedOpens != nil {
		root := mountpath.ToRemote(f.rootTag, path)
		for key := range f.publishedOpens.entries {
			if bindingContains(root, key.path) {
				delete(f.publishedOpens.entries, key)
			}
		}
	}
	parent := parentDir(top)
	if f.Ctx.DirCache != nil {
		for ancestor := parentDir(path); ; ancestor = parentDir(ancestor) {
			f.Ctx.DirCache.Invalidate(ancestor)
			if ancestor == "/" || ancestor == parent {
				break
			}
		}
	}
	f.viewMu.Unlock()
	// Drain stores that already passed the previous client check before
	// sweeping its bytes. Event callbacks run outside viewMu.
	f.events.Emit(fs.Event{Kind: fs.EventInvalidated, Path: path})
	for _, dh := range f.dirs.snapshot() {
		dir, live := f.inodes.GetPath(dh.ino)
		if !live {
			continue
		}
		if bindingContains(path, dir) {
			dh.bindingChange.Store(dirBindingRetired)
		} else if bindingContains(dir, path) && bindingContains(parent, dir) && dh.bindingChange.Load() != dirBindingRetired {
			dh.bindingChange.Store(dirBindingChildrenChanged)
		}
	}
	f.inodes.detachBindingPaths(retired)
}
