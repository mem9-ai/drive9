package fuse

import (
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/mountpath"
)

const (
	// shortcut: fs 494e0706 signs 29-minute contexts. Use only in the
	// opt-in staging run until Drive9 returns the signed context deadline.
	stagingPublishedReadWindow = 28 * time.Minute
	minPublishedOpenRemaining  = 5 * time.Minute
	maxPublishedOpenEntries    = 4096
)

// The mount publishes this cache before serving FUSE. viewMu protects its
// contents and fences publication against a binding refresh.
type publishedOpenCache struct {
	registered func() bool
	now        func() time.Time
	blocked    bool
	entries    map[publishedOpenKey]publishedOpenEntry
}

type publishedOpenKey struct {
	path       string
	resourceID string
	generation uint64
}

type publishedOpenEntry struct {
	ino      uint64
	attr     fs.Attr
	read     *client.PublishedRead
	deadline time.Time
}

func (f *FS) publishedKey(path, resourceID string) publishedOpenKey {
	return publishedOpenKey{mountpath.ToRemote(f.rootTag, path), resourceID, f.viewGen.Load()}
}

func (c *publishedOpenCache) available() bool {
	if c.blocked {
		return false
	}
	if !c.registered() {
		c.blocked = true
		clear(c.entries)
		return false
	}
	return true
}

// ino is zero for LOOKUP, which resolves the current path mapping here.
func (f *FS) publishedAttrsLocked(path string, ino uint64) (fs.Attr, bool) {
	live, ok := f.inodes.GetInode(path)
	if !ok || (ino != 0 && ino != live) {
		return fs.Attr{}, false
	}
	inode, ok := f.inodes.GetEntry(live)
	if !ok || !client.IsPublishedResourceID(inode.ResourceID) {
		return fs.Attr{}, false
	}
	cache := f.publishedOpens
	entry, ok := cache.entries[f.publishedKey(path, inode.ResourceID)]
	if !ok || entry.ino != live || !cache.available() {
		return fs.Attr{}, false
	}
	return entry.attr, true
}

func (f *FS) rememberPublishedAttrsLocked(path string, ino uint64, attr *fs.Attr) {
	if attr == nil || !attr.HasMode || (attr.Kind != fs.KindFile && attr.Kind != fs.KindDir) ||
		!client.IsPublishedResourceID(attr.ResourceID) {
		return
	}
	live, ok := f.inodes.GetInode(path)
	cache := f.publishedOpens
	if !ok || live != ino || !cache.available() {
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

// Disable reuse before the fallible admission and kernel notification steps.
func (f *FS) blockPublishedOpens() bool {
	if f.publishedOpens == nil {
		return false
	}
	f.viewMu.Lock()
	defer f.viewMu.Unlock()
	cache := f.publishedOpens
	wasEnabled := !cache.blocked
	cache.blocked = true
	clear(cache.entries)
	f.viewGen.Add(1)
	return wasEnabled
}

func (f *FS) resumePublishedOpens() {
	f.viewMu.Lock()
	defer f.viewMu.Unlock()
	f.publishedOpens.blocked = false
}
