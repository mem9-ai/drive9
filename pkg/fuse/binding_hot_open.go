package fuse

import (
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/mountpath"
)

const maxPublishedOpenEntries = 4096

// The mount publishes this cache before serving FUSE. viewMu protects its
// contents and fences publication against a binding change.
type publishedOpenCache struct {
	now     func() time.Time
	entries map[publishedOpenKey]publishedOpenEntry
}

type publishedOpenKey struct {
	path       string
	resourceID string
	generation uint64
}

type publishedOpenEntry struct {
	ino  uint64
	attr fs.Attr
	read *client.PublishedRead
}

func (f *FS) publishedKey(path, resourceID string) publishedOpenKey {
	return publishedOpenKey{mountpath.ToRemote(f.rootTag, path), resourceID, f.publishedGen.Load()}
}

func (f *FS) publishedAttrsLocked(path string, ino uint64) (fs.Attr, bool) {
	live, ok := f.inodes.GetInode(path)
	if !ok || (ino != 0 && ino != live) {
		return fs.Attr{}, false
	}
	inode, ok := f.inodes.GetEntry(live)
	if !ok || !fs.HasPublishedFSIdentity(inode.ResourceID, inode.PublishedFSID) {
		return fs.Attr{}, false
	}
	bound, _, _ := f.bindingScope(path)
	if bound.client == nil || bound.fsID != inode.PublishedFSID {
		return fs.Attr{}, false
	}
	cache := f.publishedOpens
	entry, ok := cache.entries[f.publishedKey(path, inode.ResourceID)]
	if !ok || entry.ino != live {
		return fs.Attr{}, false
	}
	return entry.attr, true
}

func (f *FS) rememberPublishedAttrsLocked(path string, ino uint64, attr *fs.Attr) {
	if attr == nil || !attr.HasMode || (attr.Kind != fs.KindFile && attr.Kind != fs.KindDir) ||
		!fs.HasPublishedFSIdentity(attr.ResourceID, attr.PublishedFSID) {
		return
	}
	live, ok := f.inodes.GetInode(path)
	cache := f.publishedOpens
	if !ok || live != ino {
		return
	}
	key := f.publishedKey(path, attr.ResourceID)
	if cache.entries == nil {
		cache.entries = make(map[publishedOpenKey]publishedOpenEntry)
	}
	entry, exists := cache.entries[key]
	if !exists && len(cache.entries) == maxPublishedOpenEntries {
		for victim := range cache.entries {
			delete(cache.entries, victim)
			break
		}
	}
	entry.ino, entry.attr = ino, *attr
	cache.entries[key] = entry
}
