package fuse

import (
	"context"
	pathpkg "path"
	"syscall"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/pkg/fs"
)

func (f *FS) tracksOverlayPermissions() bool {
	return f.publishedBatch != nil && f.publishedBatch.overlay && f.publishedOpens != nil
}

// inPublishedPermissionScopeLocked requires the inode table lock.
func (f *FS) inPublishedPermissionScopeLocked(entry *InodeEntry, path string) bool {
	if f.publishedBatchPath(path) {
		return true
	}
	if entry != nil && !entry.Detached && f.tracksOverlayPermissions() {
		for alias := range entry.Paths {
			if f.inodes.byPath[alias] == entry.Ino && f.publishedBatchPath(alias) {
				return true
			}
		}
	}
	return false
}

func (f *FS) accessPermissionEntry(ino uint64, path string) (*InodeEntry, bool) {
	m := f.inodes
	m.mu.RLock()
	defer m.mu.RUnlock()
	entry := m.byInode[ino]
	if f.inPublishedPermissionScopeLocked(entry, path) {
		return nil, true
	}
	if entry == nil {
		return nil, false
	}
	snapshot := *entry
	snapshot.Paths = nil
	return &snapshot, false
}

func retryPermission(ctx context.Context, deadline time.Time) bool {
	remaining := time.Until(deadline)
	if remaining <= 0 {
		return false
	}
	select {
	case <-ctx.Done():
		return false
	case <-time.After(min(2*time.Millisecond, remaining)):
		return true
	}
}

func (f *FS) accessPublished(ctx context.Context, input *gofuse.AccessIn) gofuse.Status {
	deadline := time.Now().Add(namespaceViewQuietWait)
	for ctx.Err() == nil {
		if status, current := f.tryPublishedAccess(ctx, input); current {
			return status
		}
		if !retryPermission(ctx, deadline) {
			break
		}
	}
	return gofuse.EAGAIN
}

func (f *FS) tryPublishedAccess(ctx context.Context, input *gofuse.AccessIn) (gofuse.Status, bool) {
	gen := f.viewGen.Load()
	m := f.inodes
	m.mu.RLock()
	live := m.byInode[input.NodeId]
	if live == nil || live.Detached {
		m.mu.RUnlock()
		return f.overlayRetiredStatus(input.NodeId), true
	}
	if live.PermissionSeq%2 != 0 || live.unscopedPermissionWrites != 0 {
		m.mu.RUnlock()
		return gofuse.EAGAIN, false
	}
	old := copyInodeEntryLocked(live)
	for alias := range old.Paths {
		if m.byPath[alias] != old.Ino {
			delete(old.Paths, alias)
		}
	}
	m.mu.RUnlock()
	if len(old.Paths) == 0 {
		return gofuse.ENOENT, true
	}
	if _, ok := old.Paths[old.Path]; !ok {
		for alias := range old.Paths {
			old.Path = alias
			break
		}
	}

	scoped := f.publishedBatchPath(old.Path)
	epochs := make(map[string][2]uint64, len(old.Paths))
	for alias := range old.Paths {
		scoped = scoped || f.publishedBatchPath(alias)
		epochs[alias] = [2]uint64{f.epoch.Epoch(alias), f.epoch.Epoch(parentDir(alias))}
	}
	bound := scoped && fs.HasPublishedFSIdentity(old.ResourceID, old.PublishedFSID)
	checkAliases := bound && f.tracksOverlayPermissions()
	caller := fs.CallerFrom(input.InHeader)
	var attr *fs.Attr
	var observed map[string]fs.Attr
	var claimed string
	status := gofuse.OK
	for alias := range old.Paths {
		if !checkAliases && alias != old.Path {
			continue
		}
		if f.localDirAttrs && !bound && !f.overlayPublishedPath(alias) && old.HasMode && (old.Ino == 1 || old.IsDir) {
			a := entryToAttr(old)
			attr = &a
			continue
		}
		var hint *fs.PathAttr
		if bound {
			hint, _ = f.publishedPathAttr(alias, old.Ino)
			if hint != nil && (hint.Missing || !hint.Attr.HasMode ||
				publishedIdentityChanged(old.ResourceID, old.PublishedFSID, hint.Attr.ResourceID, hint.Attr.PublishedFSID)) {
				hint = nil
			}
		}
		res, st := f.dispatch(ctx, &fs.Op{
			Kind: fs.OpGetAttr, Path: alias, Mask: input.Mask, Ino: old.Ino, Kernel: input,
			Caller: caller, PublishedAttr: hint,
		})
		switch {
		case checkAliases && res.OverlayClaimed:
			claimed = alias
		case st != gofuse.OK:
			if status == gofuse.OK {
				status = st
			}
		case res.Attr == nil:
			status = gofuse.EIO
		case (bound && publishedIdentityChanged(old.ResourceID, old.PublishedFSID, res.Attr.ResourceID, res.Attr.PublishedFSID)) ||
			(scoped && !bound && fs.HasPublishedFSIdentity(res.Attr.ResourceID, res.Attr.PublishedFSID)):
			status = gofuse.Status(syscall.ESTALE)
		default:
			if bound && hint == nil && res.Attr.HasMode {
				if observed == nil {
					observed = make(map[string]fs.Attr)
				}
				observed[alias] = *res.Attr
			}
			if alias == old.Path {
				a := *res.Attr
				attr = &a
			}
		}
	}

	f.viewMu.Lock()
	m.mu.Lock()
	current := f.viewGen.Load() == gen && m.accessEntryMatchesLocked(old)
	for alias, epoch := range epochs {
		if f.epoch.Epoch(alias) != epoch[0] || f.epoch.Epoch(parentDir(alias)) != epoch[1] {
			current = false
		}
	}
	var retired []retiredOverlayAlias
	if current && claimed != "" {
		retired = m.retirePublishedForOverlayLocked(claimed, old.Ino, old.ResourceID)
		current = len(retired) != 0
	}
	m.mu.Unlock()
	if current && len(retired) == 0 && status == gofuse.OK && ctx.Err() == nil {
		for alias, a := range observed {
			f.rememberPublishedAttrsLocked(alias, old.Ino, &a)
		}
	}
	f.invalidateOverlayAliasesLocked(retired)
	f.viewMu.Unlock()
	f.notifyOverlayAliases(retired)
	switch {
	case !current:
		return gofuse.EAGAIN, false
	case len(retired) != 0:
		return gofuse.Status(syscall.ESTALE), true
	case ctx.Err() != nil:
		return gofuse.EAGAIN, true
	case status != gofuse.OK:
		return status, true
	case attr == nil:
		return gofuse.EIO, true
	default:
		return f.checkAccess(caller, input.Mask, *attr, old), true
	}
}

func samePermissionInode(old, live *InodeEntry) bool {
	return live != nil && !live.Detached &&
		!publishedIdentityChanged(old.ResourceID, old.PublishedFSID, live.ResourceID, live.PublishedFSID) &&
		live.IsDir == old.IsDir && live.PermissionSeq == old.PermissionSeq
}

func samePermissionState(old, live *InodeEntry) bool {
	return samePermissionInode(old, live) && live.Mode == old.Mode && live.HasMode == old.HasMode &&
		live.Uid == old.Uid && live.Gid == old.Gid && live.HasUID == old.HasUID && live.HasGID == old.HasGID
}

func (m *InodeToPath) accessEntryMatchesLocked(old *InodeEntry) bool {
	live := m.byInode[old.Ino]
	if !samePermissionState(old, live) || live.unscopedPermissionWrites != 0 ||
		live.unscopedPermissionSeq != old.unscopedPermissionSeq {
		return false
	}
	return m.liveAliasesMatchLocked(old, live)
}

func (m *InodeToPath) liveAliasesMatchLocked(old, live *InodeEntry) bool {
	count := 0
	for alias := range live.Paths {
		if m.byPath[alias] == old.Ino {
			if _, ok := old.Paths[alias]; !ok {
				return false
			}
			count++
		}
	}
	return count == len(old.Paths)
}

func (f *FS) beginPermissionSetAttr(ctx context.Context, ino uint64, path string) (guarded, ordinary *InodeEntry, status gofuse.Status) {
	deadline := time.Now().Add(namespaceViewQuietWait)
	m := f.inodes
	for {
		m.mu.Lock()
		live := m.byInode[ino]
		scoped := f.inPublishedPermissionScopeLocked(live, path)
		if scoped && (live == nil || live.Detached || m.byPath[path] != ino) {
			m.mu.Unlock()
			return nil, nil, gofuse.Status(syscall.ESTALE)
		}
		if live == nil {
			m.mu.Unlock()
			return nil, nil, gofuse.OK
		}
		if live.PermissionSeq%2 == 0 {
			if !scoped {
				// Keep the old write path, but let ACCESS see the update if an
				// alias joins the published subtree before this call returns.
				live.unscopedPermissionSeq++
				live.unscopedPermissionWrites++
				m.mu.Unlock()
				return nil, live, gofuse.OK
			}
			if live.unscopedPermissionWrites == 0 && ctx.Err() == nil {
				live.PermissionSeq++
				entry := *live
				entry.Paths = nil
				m.mu.Unlock()
				return &entry, nil, gofuse.OK
			}
		}
		m.mu.Unlock()
		if !retryPermission(ctx, deadline) {
			return nil, nil, gofuse.EAGAIN
		}
	}
}

func (m *InodeToPath) endUnscopedPermissionWrite(entry *InodeEntry) {
	m.mu.Lock()
	entry.unscopedPermissionWrites--
	m.mu.Unlock()
}

func (f *FS) stagePermissionSetAttr(old *InodeEntry, gen uint64, op *fs.Op) bool {
	f.viewMu.RLock()
	defer f.viewMu.RUnlock()
	m := f.inodes
	m.mu.Lock()
	defer m.mu.Unlock()
	entry := m.byInode[old.Ino]
	if f.viewGen.Load() != gen || m.byPath[op.Path] != old.Ino || !samePermissionState(old, entry) {
		return false
	}
	m.updateInodeOwnerLocked(entry, op.SetUID, op.SetGID, op.HasSetUID, op.HasSetGID)
	return true
}

func (f *FS) finishPermissionSetAttr(old *InodeEntry, gen uint64, op *fs.Op, dispatchOK, settled bool) {
	invalidateKernel := false
	defer func() {
		if invalidateKernel {
			if f.onInvalidateAttr != nil {
				f.onInvalidateAttr(old.Ino)
			}
			if s := f.currentServer(); s != nil {
				f.notifications.run(func() { _ = s.InodeNotify(old.Ino, -1, 0) })
			}
		}
	}()
	f.viewMu.Lock()
	defer f.viewMu.Unlock()
	m := f.inodes
	m.mu.Lock()
	defer m.mu.Unlock()
	entry := m.byInode[old.Ino]
	if entry == nil || entry.PermissionSeq != old.PermissionSeq {
		return
	}
	defer func() { entry.PermissionSeq++ }()
	if op == nil || entry.ResourceID != old.ResourceID {
		return
	}
	var outcome fs.LocalSetAttrOutcome
	if op.LocalSetAttr != nil {
		outcome = *op.LocalSetAttr
	}
	rolledBack := outcome == fs.LocalSetAttrModePending || (outcome == fs.LocalSetAttrClaimed && !dispatchOK)
	if rolledBack {
		invalidateKernel = op.HasSetUID || op.HasSetGID
		if op.HasSetUID {
			entry.Uid, entry.HasUID = old.Uid, old.HasUID
		}
		if op.HasSetGID {
			entry.Gid, entry.HasGID = old.Gid, old.HasGID
		}
		m.bumpMetaLocked(entry)
	}
	appliedUnsettled := outcome == fs.LocalSetAttrModeApplied && !settled
	if appliedUnsettled && !entry.Detached {
		// An unrelated view advance does not undo a completed local chmod.
		entry.HasMode = false
		m.bumpMetaLocked(entry)
		invalidateKernel = true
	}
	current := !entry.Detached && m.byPath[op.Path] == old.Ino && f.viewGen.Load() == gen
	if !current && !appliedUnsettled && !rolledBack {
		return
	}
	if current && (dispatchOK || outcome == fs.LocalSetAttrModeApplied) {
		m.updateInodeOwnerLocked(entry, op.SetUID, op.SetGID, op.HasSetUID, op.HasSetGID)
	}
	dc := f.Ctx.DirCache
	if dc == nil {
		return
	}
	invalidate := rolledBack || appliedUnsettled || !entry.HasMode || (!settled && (dispatchOK || outcome != 0))
	row := fs.DirEntryInfo{
		IsDir: entry.IsDir, Size: entry.Size, Mode: entry.Mode, HasMode: true,
		Mtime: entry.Mtime, Rev: entry.Revision, Nlink: entry.Nlink, ResourceID: entry.ResourceID, PublishedFSID: entry.PublishedFSID,
		Uid: entry.Uid, HasUID: entry.HasUID, Gid: entry.Gid, HasGID: entry.HasGID, LocalMutation: true,
	}
	for alias := range entry.Paths {
		if m.byPath[alias] != old.Ino || alias == "/" {
			continue
		}
		parent := parentDirOf(alias)
		f.epoch.NextEpoch(alias)
		if invalidate {
			// Discard the completeness proof along with the stale attributes.
			f.epoch.NextEpoch(parent)
			dc.Invalidate(parent)
		} else if settled || op.HasSetUID || op.HasSetGID {
			row.Name = pathpkg.Base(alias)
			dc.Upsert(parent, row)
		}
	}
}
