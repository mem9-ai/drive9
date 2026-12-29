package posix

import (
	"context"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* Mount-Local POSIX Ownership, Zero-Mode, and Timestamp Overlay */

// chownPreserveID is the POSIX (uid_t)-1 / (gid_t)-1 sentinel meaning "leave unchanged".
const chownPreserveID = ^uint32(0)

// lookupSupplementaryGroups is a package-level seam for unit tests.
var lookupSupplementaryGroups = processSupplementaryGroups

func callerInGroup(caller inofs.Caller, gid uint32) bool {
	if caller.GID == gid {
		return true
	}
	if caller.PID == 0 {
		return false
	}
	return slices.Contains(lookupSupplementaryGroups(caller.PID), gid)
}

type posixMetaEntry struct {
	hasOwner         bool
	uid              uint32
	gid              uint32
	hasZeroMode      bool
	hasSetID         bool
	hasCtime         bool
	ctime            time.Time
	ctimePinnedRev   int64
	hasMtimeFloor    bool
	mtimeFloor       time.Time
	hasMtimeOverride bool
	mtimeOverride    time.Time
	hasAtimeFloor    bool
	atimeFloor       time.Time
	hasAtimeOverride bool
	atimeOverride    time.Time
}

type posixMetaTable struct {
	mu      sync.RWMutex
	entries map[uint64]*posixMetaEntry
}

func newPosixMetaTable() *posixMetaTable {
	return &posixMetaTable{
		entries: make(map[uint64]*posixMetaEntry),
	}
}

func (t *posixMetaTable) getOrCreateLocked(ino uint64) *posixMetaEntry {
	e, ok := t.entries[ino]
	if !ok {
		e = &posixMetaEntry{}
		t.entries[ino] = e
	}
	return e
}

func (t *posixMetaTable) hasOwner(ino uint64) bool {
	t.mu.RLock()
	e, ok := t.entries[ino]
	has := ok && e.hasOwner
	t.mu.RUnlock()
	return has
}

func (t *posixMetaTable) hasSetID(ino uint64) bool {
	t.mu.RLock()
	e, ok := t.entries[ino]
	has := ok && e.hasSetID
	t.mu.RUnlock()
	return has
}

func (t *posixMetaTable) noteSetID(ino uint64, has bool) {
	if !has {
		t.mu.Lock()
		if e, ok := t.entries[ino]; ok {
			e.hasSetID = false
		}
		t.mu.Unlock()
		return
	}
	t.mu.Lock()
	e := t.getOrCreateLocked(ino)
	e.hasSetID = true
	t.mu.Unlock()
}

func (t *posixMetaTable) initCreated(ino uint64, uid, gid, effectiveMode, observedMode uint32, rev int64, now time.Time) {
	now = now.Truncate(time.Millisecond)
	t.mu.Lock()
	defer t.mu.Unlock()
	e := t.getOrCreateLocked(ino)
	e.hasOwner = true
	e.uid = uid
	e.gid = gid
	e.hasZeroMode = (effectiveMode&0o7777 == 0) && (observedMode&0o7777 == 0)
	e.hasSetID = (effectiveMode & 0o6000) != 0
	e.hasAtimeFloor = true
	e.atimeFloor = now
	e.hasAtimeOverride = false
	e.hasMtimeFloor = true
	e.mtimeFloor = now
	e.hasMtimeOverride = false
	e.hasCtime = true
	e.ctime = now
	e.ctimePinnedRev = rev
}

func (t *posixMetaTable) touchParent(parent uint64, now time.Time) {
	now = now.Truncate(time.Millisecond)
	t.mu.Lock()
	defer t.mu.Unlock()
	e := t.getOrCreateLocked(parent)
	e.hasMtimeOverride = false
	if !e.hasMtimeFloor || now.After(e.mtimeFloor) {
		e.mtimeFloor = now
		e.hasMtimeFloor = true
	}
	if !e.hasCtime || now.After(e.ctime) {
		e.ctime = now
		e.hasCtime = true
	}
}

func (t *posixMetaTable) touchMtimeAndCtime(ino uint64, now time.Time) {
	now = now.Truncate(time.Millisecond)
	t.mu.Lock()
	defer t.mu.Unlock()
	e := t.getOrCreateLocked(ino)
	e.hasMtimeOverride = false
	if !e.hasMtimeFloor || now.After(e.mtimeFloor) {
		e.mtimeFloor = now
		e.hasMtimeFloor = true
	}
	if !e.hasCtime || now.After(e.ctime) {
		e.ctime = now
		e.hasCtime = true
	}
	e.ctimePinnedRev = 0
}

func (t *posixMetaTable) bumpCtime(ino uint64, now time.Time) {
	now = now.Truncate(time.Millisecond)
	t.mu.Lock()
	defer t.mu.Unlock()
	e := t.getOrCreateLocked(ino)
	if !e.hasCtime || now.After(e.ctime) {
		e.ctime = now
		e.hasCtime = true
	}
	e.ctimePinnedRev = 0
}

func (t *posixMetaTable) applySetAttr(
	ino uint64,
	req inofs.SetAttrRequest,
	newUID, newGID uint32,
	observedMode uint32,
	backendMutated bool,
	now time.Time,
) {
	now = now.Truncate(time.Millisecond)
	t.mu.Lock()
	defer t.mu.Unlock()
	e := t.getOrCreateLocked(ino)
	if req.UID != nil || req.GID != nil {
		e.hasOwner = true
		e.uid = newUID
		e.gid = newGID
	}
	if req.Mode != nil {
		m := *req.Mode & 0o7777
		if req.KillSUIDGID {
			m &^= 0o6000
		}
		e.hasZeroMode = (m == 0)
		e.hasSetID = (m & 0o6000) != 0
	} else if req.KillSUIDGID {
		e.hasSetID = (observedMode & 0o6000) != 0
	}
	if req.Size != nil {
		e.hasMtimeOverride = false
		if !e.hasMtimeFloor || now.After(e.mtimeFloor) {
			e.mtimeFloor = now
			e.hasMtimeFloor = true
		}
	}
	if req.Mtime != nil {
		e.hasMtimeOverride = true
		e.mtimeOverride = *req.Mtime
		e.hasMtimeFloor = false
	}
	if req.Atime != nil {
		e.hasAtimeOverride = true
		e.atimeOverride = *req.Atime
		e.hasAtimeFloor = false
	}
	if req.Ctime != nil {
		e.hasCtime = true
		e.ctime = *req.Ctime
	} else if !e.hasCtime || now.After(e.ctime) {
		e.hasCtime = true
		e.ctime = now
	}
	if backendMutated {
		e.ctimePinnedRev = 0
	}
}

func (t *posixMetaTable) delete(ino uint64) {
	t.mu.Lock()
	delete(t.entries, ino)
	t.mu.Unlock()
}

func (t *posixMetaTable) apply(attr *inofs.Attr) {
	if attr == nil {
		return
	}
	t.mu.RLock()
	e, ok := t.entries[attr.Ino]
	if !ok {
		t.mu.RUnlock()
		if attr.Kind == inofs.KindRegular && attr.Mode&0o6000 != 0 {
			t.noteSetID(attr.Ino, true)
		}
		return
	}
	snapshot := *e
	t.mu.RUnlock()

	applyEntryToAttr(attr, snapshot)
}

func (t *posixMetaTable) applyToEntries(entries []inofs.DirEntry) {
	if len(entries) == 0 {
		return
	}
	t.mu.RLock()
	if len(t.entries) == 0 {
		t.mu.RUnlock()
		return
	}
	for i := range entries {
		if entries[i].Attr == nil || IsSpecialIno(entries[i].Ino) {
			continue
		}
		if e, ok := t.entries[entries[i].Ino]; ok {
			applyEntryToAttr(entries[i].Attr, *e)
		}
	}
	t.mu.RUnlock()
}

func applyEntryToAttr(attr *inofs.Attr, e posixMetaEntry) {
	if e.hasOwner {
		attr.UID = e.uid
		attr.GID = e.gid
		attr.HasOwner = true
	}
	if e.hasZeroMode {
		attr.Mode = 0
	}
	if e.hasAtimeOverride {
		attr.Atime = e.atimeOverride
	} else if e.hasAtimeFloor && e.atimeFloor.After(attr.Atime) {
		attr.Atime = e.atimeFloor
	}
	if e.hasMtimeOverride {
		attr.Mtime = e.mtimeOverride
	} else if e.hasMtimeFloor && e.mtimeFloor.After(attr.Mtime) {
		attr.Mtime = e.mtimeFloor
	}
	if e.hasCtime {
		// Preserve local creation ctime across deferred BatchCreate materialization
		// while the inode remains at its initial revision (so a 2s-delayed server
		// create does not advance ctime with no intervening mutation).
		if e.ctimePinnedRev > 0 && attr.Revision > 0 && attr.Revision <= e.ctimePinnedRev {
			attr.Ctime = e.ctime
		} else if e.ctime.After(attr.Ctime) {
			attr.Ctime = e.ctime
		}
	}
}

/* FS Owner and Permission Helpers */

func hasPOSIXAccess(caller inofs.Caller, isDir bool, ownerUID, ownerGID, mode, mask uint32) bool {
	mask &= inofs.AccessR | inofs.AccessW | inofs.AccessX
	if mask == 0 {
		return true
	}
	if caller.UID == 0 {
		if mask&inofs.AccessX == 0 || isDir {
			return true
		}
		return mode&0o111 != 0
	}
	shift := uint32(0)
	switch {
	case caller.UID == ownerUID:
		shift = 6
	case callerInGroup(caller, ownerGID):
		shift = 3
	}
	return ((mode >> shift) & mask) == mask
}

func openAccessMask(flags uint32) uint32 {
	var mask uint32
	switch int(flags) & (os.O_RDONLY | os.O_WRONLY | os.O_RDWR) {
	case os.O_RDONLY:
		mask = inofs.AccessR
	case os.O_WRONLY:
		mask = inofs.AccessW
	case os.O_RDWR:
		mask = inofs.AccessR | inofs.AccessW
	}
	if int(flags)&os.O_TRUNC != 0 {
		mask |= inofs.AccessW
	}
	return mask
}

func (p *FS) effectiveOwner(attr inofs.Attr) (uint32, uint32) {
	uid, gid := attr.UID, attr.GID
	if !attr.HasOwner && uid == 0 && gid == 0 {
		uid, gid = *p.cfg.DefaultUID, *p.cfg.DefaultGID
	}
	return uid, gid
}

func (p *FS) permCaller(ctx context.Context) (inofs.Caller, bool) {
	if p.cfg.DefaultPermissions {
		return inofs.Caller{}, false
	}
	return inofs.CallerFrom(ctx)
}

func (p *FS) checkDirAccess(ctx context.Context, dirIno uint64, mask uint32) (inofs.Attr, error) {
	caller, ok := p.permCaller(ctx)
	if !ok {
		return inofs.Attr{}, nil
	}
	attr, err := p.GetAttr(ctx, dirIno)
	if err != nil {
		return inofs.Attr{}, err
	}
	if attr.Kind != inofs.KindDir {
		return inofs.Attr{}, inofs.ErrNotDir
	}
	ownerUID, ownerGID := p.effectiveOwner(attr)
	if !hasPOSIXAccess(caller, true, ownerUID, ownerGID, attr.Mode&0o777, mask) {
		return inofs.Attr{}, inofs.ErrAccess
	}
	return attr, nil
}

func (p *FS) checkSticky(ctx context.Context, parentAttr, childAttr inofs.Attr) error {
	caller, ok := p.permCaller(ctx)
	if !ok || caller.UID == 0 || parentAttr.Mode&0o1000 == 0 {
		return nil
	}
	parentUID, _ := p.effectiveOwner(parentAttr)
	if caller.UID == parentUID {
		return nil
	}
	childUID, _ := p.effectiveOwner(childAttr)
	if caller.UID == childUID {
		return nil
	}
	return inofs.ErrPermission
}

func (p *FS) callerIdentity(ctx context.Context) (uid, gid uint32, caller inofs.Caller, hasCaller bool) {
	if c, ok := inofs.CallerFrom(ctx); ok {
		return c.UID, c.GID, c, true
	}
	return *p.cfg.DefaultUID, *p.cfg.DefaultGID, inofs.Caller{}, false
}

// childInitOwnerAndMode resolves the initial (uid, gid, mode) for a newly
// created node under parent following POSIX / Linux inode_init_owner rules,
// including S_ISGID group/mode inheritance from parent.
func (p *FS) childInitOwnerAndMode(ctx context.Context, parent uint64, mode uint32, isDir bool) (uid, gid, effectiveMode uint32) {
	callerUID, callerGID, caller, hasCaller := p.callerIdentity(ctx)
	uid = callerUID
	gid = callerGID
	effectiveMode = mode & 0o7777

	if parentAttr, err := p.GetAttr(ctx, parent); err == nil {
		if parentAttr.Mode&0o2000 != 0 {
			parentGID := parentAttr.GID
			if !parentAttr.HasOwner && parentGID == 0 {
				parentGID = *p.cfg.DefaultGID
			}
			gid = parentGID
			if isDir {
				effectiveMode |= 0o2000
			} else if hasCaller && caller.UID != 0 && effectiveMode&0o2000 != 0 && !callerInGroup(caller, gid) {
				effectiveMode &^= 0o2000
			}
		}
	}
	return uid, gid, effectiveMode
}

func (p *FS) clearSetIDOnWriteLocked(ctx context.Context, ino uint64) {
	attr, err := p.getAttrLocked(ctx, ino)
	if err != nil {
		return
	}
	if attr.Kind != inofs.KindRegular {
		p.meta.noteSetID(ino, false)
		return
	}
	curPerm := attr.Mode & 0o7777
	cleared := curPerm &^ 0o4000
	if cleared&0o0010 != 0 {
		cleared &^= 0o2000
	}
	if cleared == curPerm {
		p.meta.noteSetID(ino, false)
		return
	}
	if p.orphans.contains(ino) {
		_, _, _ = p.orphans.setAttr(ino, inofs.SetAttrRequest{Mode: &cleared})
		p.meta.noteSetID(ino, cleared&0o6000 != 0)
		return
	}
	if _, err := p.Inner.SetAttr(ctx, ino, inofs.SetAttrRequest{Mode: &cleared}); err == nil {
		p.meta.noteSetID(ino, cleared&0o6000 != 0)
		p.meta.bumpCtime(ino, time.Now())
	}
}

func (p *FS) clearSetIDIfNeededLocked(ctx context.Context, ino uint64) {
	if caller, has := inofs.CallerFrom(ctx); has && caller.UID != 0 && p.meta.hasSetID(ino) {
		p.clearSetIDOnWriteLocked(ctx, ino)
	}
}
