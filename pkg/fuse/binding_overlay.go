package fuse

import (
	"context"
	"syscall"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/pathutil"
)

func (f *FS) overlayPublishedPath(path string) bool {
	return f.publishedBatchPath(path) && f.publishedBatch.overlay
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
	if !f.publishedOpens.available() {
		return nil, 0
	}
	parent, name := parentDir(path), pathutil.BaseName(path)
	gen, epoch := f.viewGen.Load(), f.epoch.Epoch(parent)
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
	if m.bindingAt(gen).Path != "" {
		if _, relative, ok := f.publishedHeadPath(path); ok {
			key := publishedHeadMissKey{layer: m.binding.LayerID, relative: relative}
			if stamp, exists := m.entries[key]; exists && stamp == [2]uint64{f.epoch.Epoch(path), epoch} {
				return &fs.PathAttr{Path: path, Missing: true}, epoch
			}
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
	if ok && client.IsPublishedResourceID(entry.ResourceID) {
		return entry
	}
	return nil
}

func (f *FS) noteOverlayClaimLocked(path string) []string {
	if old := f.boundInodeAt(path); old != nil {
		return f.retireOverlayLocked(path, old)
	}
	parent := parentDir(path)
	d := f.publishedBatch.dirs[parent]
	if d != nil && d.gen == f.viewGen.Load() && d.epoch == f.epoch.Epoch(parent) {
		if _, ok := d.attrs[pathutil.BaseName(path)]; ok {
			f.epoch.NextEpoch(path)
			f.epoch.NextEpoch(parent)
		}
	}
	return nil
}

func (f *FS) retireOverlayLocked(path string, old *InodeEntry) []string {
	if old == nil {
		return nil
	}
	aliases := f.inodes.retirePublishedForOverlay(path, old.Ino, old.ResourceID)
	f.invalidateOverlayAliasesLocked(aliases)
	return aliases
}

func (f *FS) invalidateOverlayAliasesLocked(aliases []string) {
	if len(aliases) == 0 {
		return
	}
	f.viewGen.Add(1)
	clear(f.publishedOpens.entries)
	for _, p := range aliases {
		f.epoch.NextEpoch(p)
		f.epoch.NextEpoch(parentDir(p))
		if f.Ctx.DirCache != nil {
			f.Ctx.DirCache.Invalidate(parentDir(p))
		}
	}
}

func (f *FS) notifyOverlayAliases(aliases []string) {
	for _, p := range aliases {
		if parent, ok := f.inodes.GetInode(parentDir(p)); ok {
			f.InvalidateEntry(parent, pathutil.BaseName(p))
			f.invalidateAlternateUnicodeSpellings(parent, pathutil.BaseName(p), p)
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
			var aliases []string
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
