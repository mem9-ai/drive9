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

func (f *FS) publishedPathAttr(path string, ino uint64) *fs.PathAttr {
	if !f.publishedBatchPath(path) {
		return nil
	}
	f.viewMu.Lock()
	defer f.viewMu.Unlock()
	if mapped, ok := f.inodes.GetInode(path); ino != 0 && (!ok || mapped != ino) {
		return nil
	}
	if attr, ok := f.publishedAttrsLocked(path, ino); ok {
		return &fs.PathAttr{Path: path, Attr: attr}
	}
	if b := f.publishedBatch; b != nil && f.publishedOpens.available() {
		if d := b.dirs[parentDir(path)]; d != nil && d.gen == f.viewGen.Load() &&
			d.epoch == f.epoch.Epoch(parentDir(path)) {
			if attr, ok := d.attrs[pathutil.BaseName(path)]; ok {
				return &fs.PathAttr{Path: path, Attr: attr}
			}
		}
	}
	return nil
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
	if len(aliases) == 0 {
		return nil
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
	return aliases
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
