package fuse

import (
	"context"
	"syscall"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/pathutil"
)

func (f *FS) overlayPublishedPath(path string) bool {
	return f.publishedBatchPath(path) && f.publishedBatch.overlay
}

// Recheck overlay ownership even when the published byte cache is disabled.
func (f *FS) needsPublishedOverlayCheck(path string) bool {
	if f.overlayPublishedPath(path) {
		return true
	}
	if !f.publishedOverlayRoutes {
		return false
	}
	m := f.inodes
	m.mu.RLock()
	defer m.mu.RUnlock()
	entry := m.byInode[m.byPath[path]]
	return entry != nil && fs.HasPublishedFSIdentity(entry.ResourceID, entry.PublishedFSID)
}

func (f *FS) publishedPathAttr(path string, ino uint64) (*fs.PathAttr, uint64) {
	if !f.publishedBatchPath(path) {
		return nil, 0
	}
	f.viewMu.Lock()
	defer f.viewMu.Unlock()
	if mapped, ok := f.inodes.GetInode(path); ino != 0 && (!ok || mapped != ino) {
		return nil, 0
	}
	if attr, ok := f.publishedAttrsLocked(path, ino); ok {
		return &fs.PathAttr{Path: path, Attr: attr}, 0
	}
	parent, name := parentDir(path), pathutil.BaseName(path)
	gen, epoch := f.publishedGen.Load(), f.epoch.Epoch(parent)
	if d := f.publishedBatch.dirs[parent]; d != nil && d.gen == gen && d.epoch == epoch {
		if attr, ok := d.attrs[name]; ok {
			return &fs.PathAttr{Path: path, Attr: attr}, 0
		}
		// regular includes every remote name, even overlay-owned rows.
		if _, listed := d.regular[name]; d.complete && !listed {
			if canonical, err := pathutil.Canonicalize(path); err == nil && canonical == path {
				return &fs.PathAttr{Path: path, Missing: true}, epoch
			}
		}
	}
	m := &f.publishedBatch.headMisses
	if boundFS, remote, _ := f.bindingScope(path); boundFS.client != nil && remote != "/" {
		key := publishedHeadMissKey{fsID: boundFS.fsID, path: path}
		if stamp, ok := m.entries[key]; ok && stamp == [2]uint64{f.epoch.Epoch(path), epoch} {
			return &fs.PathAttr{Path: path, Missing: true}, epoch
		}
	}
	return nil, 0
}

func (f *FS) publishedMissCurrent(hint *fs.PathAttr, parentEpoch uint64) bool {
	return hint == nil || !hint.Missing || f.epoch.Epoch(parentDir(hint.Path)) == parentEpoch
}

func (f *FS) boundInodeAt(path string) *InodeEntry {
	ino, ok := f.inodes.GetInode(path)
	if !ok {
		return nil
	}
	entry, ok := f.inodes.GetEntry(ino)
	if ok && fs.HasPublishedFSIdentity(entry.ResourceID, entry.PublishedFSID) {
		return entry
	}
	return nil
}

func (f *FS) noteOverlayClaimLocked(path string) []retiredOverlayAlias {
	if old := f.boundInodeAt(path); old != nil {
		return f.retireOverlayLocked(path, old)
	}
	if f.publishedBatch == nil {
		return nil
	}
	parent := parentDir(path)
	d := f.publishedBatch.dirs[parent]
	if d != nil && d.gen == f.publishedGen.Load() && d.epoch == f.epoch.Epoch(parent) {
		if _, ok := d.attrs[pathutil.BaseName(path)]; ok {
			f.epoch.NextEpoch(path)
			f.epoch.NextEpoch(parent)
		}
	}
	return nil
}

func (f *FS) retireOverlayLocked(path string, old *InodeEntry) []retiredOverlayAlias {
	if old == nil {
		return nil
	}
	aliases := f.inodes.retirePublishedForOverlay(path, old.Ino, old.ResourceID)
	f.invalidateOverlayAliasesLocked(aliases)
	return aliases
}

func (f *FS) advancePublishedViewLocked() {
	f.viewGen.Add(1)
	f.publishedGen.Add(1)
	if f.publishedOpens != nil {
		clear(f.publishedOpens.entries)
	}
	if f.publishedBatch != nil {
		f.publishedBatch.cache.InvalidatePublished()
		clear(f.publishedBatch.dirs)
		f.publishedBatch.headMisses = publishedHeadMisses{}
	}
}

func (f *FS) invalidateOverlayAliasesLocked(aliases []retiredOverlayAlias) {
	if len(aliases) == 0 {
		return
	}
	f.advancePublishedViewLocked()
	for _, alias := range aliases {
		p := alias.path
		f.epoch.NextEpoch(p)
		f.epoch.NextEpoch(parentDir(p))
		if f.Ctx.DirCache != nil {
			f.Ctx.DirCache.Invalidate(parentDir(p))
			f.Ctx.DirCache.Invalidate(p)
		}
	}
}

func (f *FS) notifyOverlayAliases(aliases []retiredOverlayAlias) {
	for _, alias := range aliases {
		if alias.parentIno != 0 {
			f.InvalidateEntry(alias.parentIno, pathutil.BaseName(alias.path))
			f.invalidateAlternateUnicodeSpellings(alias.parentIno, pathutil.BaseName(alias.path), alias.path)
		}
	}
}

func (f *FS) overlayRetiredStatus(ino uint64) gofuse.Status {
	if e, ok := f.inodes.GetEntry(ino); ok && e.OverlayRetired {
		return gofuse.Status(syscall.ESTALE)
	}
	return gofuse.ENOENT
}

// OPEN carries only a node ID. Any one of its live aliases may have been
// the name used by the kernel, so verify all aliases before handing out bytes.
func (f *FS) checkPublishedOverlayOpen(ctx context.Context, old *InodeEntry, caller fs.Caller, gen uint64) gofuse.Status {
	attr := entryToAttr(old)
	attr.ResourceID = old.ResourceID
	attr.HasMode = old.HasMode
	for path := range old.Paths {
		var hint *fs.PathAttr
		if attr.HasMode {
			hint = &fs.PathAttr{Path: path, Attr: attr}
		}
		res, err := f.dispatchErr(ctx, &fs.Op{Kind: fs.OpLookup, Path: path, Caller: caller, PublishedAttr: hint})
		if res.OverlayClaimed {
			var aliases []retiredOverlayAlias
			f.viewMu.Lock()
			if f.viewGen.Load() == gen {
				aliases = f.retireOverlayLocked(path, old)
			}
			f.viewMu.Unlock()
			f.notifyOverlayAliases(aliases)
			return gofuse.Status(syscall.ESTALE)
		}
		if err != nil {
			return fs.StatusOf(err)
		}
		if res.Attr == nil || res.Attr.ResourceID != old.ResourceID || res.Attr.Rev != old.Revision ||
			res.Attr.Size != old.Size || (res.Attr.Mode&0o7777) != (old.Mode&0o7777) {
			return gofuse.Status(syscall.ESTALE)
		}
	}
	if f.viewGen.Load() != gen {
		return gofuse.Status(syscall.ESTALE)
	}
	return gofuse.OK
}
