package posix

import (
	"context"
	"errors"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* FS Configuration and Layer */

// Config tunes single-mount POSIX semantics (orphan spill directory/threshold,
// special file support, default numeric ownership, and kernel default_permissions).
type Config struct {
	SpillDir           string
	SpillThreshold     int64
	EnableSpecials     *bool
	DefaultUID         *uint32
	DefaultGID         *uint32
	DefaultPermissions bool
}

func (c Config) withDefaults() Config {
	out := c
	if out.SpillDir == "" {
		out.SpillDir = os.TempDir()
	}
	if out.SpillThreshold <= 0 {
		out.SpillThreshold = DefaultSpillThreshold
	}
	if out.EnableSpecials == nil {
		enabled := true
		out.EnableSpecials = &enabled
	}
	if out.DefaultUID == nil {
		uid := uint32(os.Geteuid())
		out.DefaultUID = &uid
	}
	if out.DefaultGID == nil {
		gid := uint32(os.Getegid())
		out.DefaultGID = &gid
	}
	return out
}

type inoLockEntry struct {
	mu   sync.RWMutex
	refs int
}

// FS adds single-mount POSIX semantics on top of an inofs.Filesystem:
// open handle tracking, deleted-open orphans with disk spill, advisory
// byte-range locks, session-local xattrs, and mount-local special files.
//
// Lock ordering (strictly enforced):
// inoLock(ino) (or ascending ino order for CopyFileRange) -> handlesMu -> orphans.mu.
type FS struct {
	inofs.BaseFS

	cfg      Config
	orphans  *orphanTable
	locks    *lockTable
	xattrs   *xattrStore
	specials *specialTable
	meta     *posixMetaTable

	inoLocksMu sync.Mutex
	inoLocks   map[uint64]*inoLockEntry

	handlesMu   sync.RWMutex
	openHandles map[uint64]int
}

var (
	_ inofs.Filesystem       = (*FS)(nil)
	_ inofs.XattrFS          = (*FS)(nil)
	_ inofs.SpecialFS        = (*FS)(nil)
	_ inofs.LockFS           = (*FS)(nil)
	_ inofs.FallocateFS      = (*FS)(nil)
	_ inofs.AccessFS         = (*FS)(nil)
	_ inofs.LseekFS          = (*FS)(nil)
	_ inofs.CopyRangeFS      = (*FS)(nil)
	_ inofs.DirStreamFS      = (*FS)(nil)
	_ inofs.DirHandleTracker = (*FS)(nil)
)

// New wraps inner with FS.
func New(inner inofs.Filesystem, cfg Config) *FS {
	cfg = cfg.withDefaults()
	return &FS{
		BaseFS:      inofs.BaseFS{Inner: inner},
		cfg:         cfg,
		orphans:     newOrphanTable(cfg.SpillDir, cfg.SpillThreshold),
		locks:       newLockTable(),
		xattrs:      newXattrStore(),
		specials:    newSpecialTable(),
		meta:        newPosixMetaTable(),
		inoLocks:    make(map[uint64]*inoLockEntry),
		openHandles: make(map[uint64]int),
	}
}

func (p *FS) acquireInoLockEntry(ino uint64) *inoLockEntry {
	p.inoLocksMu.Lock()
	e, ok := p.inoLocks[ino]
	if !ok {
		e = &inoLockEntry{}
		p.inoLocks[ino] = e
	}
	e.refs++
	p.inoLocksMu.Unlock()
	return e
}

func (p *FS) releaseInoLockEntry(ino uint64, e *inoLockEntry) {
	p.inoLocksMu.Lock()
	e.refs--
	if e.refs == 0 && p.inoLocks[ino] == e {
		delete(p.inoLocks, ino)
	}
	p.inoLocksMu.Unlock()
}

func (p *FS) rlockIno(ino uint64) func() {
	e := p.acquireInoLockEntry(ino)
	e.mu.RLock()
	return func() {
		e.mu.RUnlock()
		p.releaseInoLockEntry(ino, e)
	}
}

func (p *FS) lockIno(ino uint64) func() {
	e := p.acquireInoLockEntry(ino)
	e.mu.Lock()
	return func() {
		e.mu.Unlock()
		p.releaseInoLockEntry(ino, e)
	}
}

// OrphanCount reports the number of currently active deleted-open orphan files.
func (p *FS) OrphanCount() int { return p.orphans.len() }

// HeldLockCount reports the total number of currently held POSIX locks.
func (p *FS) HeldLockCount() int { return p.locks.count() }

// SpecialCount reports the number of mount-local special files.
func (p *FS) SpecialCount() int {
	p.specials.mu.RLock()
	defer p.specials.mu.RUnlock()
	return len(p.specials.byIno)
}

// XattrCount reports the number of inodes holding session-local extended attributes.
func (p *FS) XattrCount() int {
	p.xattrs.mu.RLock()
	defer p.xattrs.mu.RUnlock()
	return len(p.xattrs.attrs)
}

// OpenHandleCount reports the number of currently open handles for ino.
func (p *FS) OpenHandleCount(ino uint64) int {
	p.handlesMu.RLock()
	defer p.handlesMu.RUnlock()
	return p.openHandles[ino]
}

func (p *FS) addOpenHandle(ino uint64) {
	p.handlesMu.Lock()
	p.openHandles[ino]++
	p.handlesMu.Unlock()
}

func (p *FS) releaseOpenHandle(ino uint64) {
	p.handlesMu.Lock()
	c := p.openHandles[ino]
	isLast := c <= 1
	if isLast {
		delete(p.openHandles, ino)
	} else {
		p.openHandles[ino] = c - 1
	}
	if isLast && p.orphans.contains(ino) {
		p.orphans.remove(ino)
		p.xattrs.DeleteInode(ino)
		p.meta.delete(ino)
	}
	p.handlesMu.Unlock()
}

// OpenDirHandle tracks an open directory handle so deleted-open directories
// keep returning Nlink=0 on GetAttr until their last handle closes.
func (p *FS) OpenDirHandle(ctx context.Context, ino uint64) error {
	defer p.rlockIno(ino)()
	p.handlesMu.Lock()
	if attr, ok := p.orphans.getAttr(ino); ok {
		if attr.Kind != inofs.KindDir {
			p.handlesMu.Unlock()
			return inofs.ErrNotDir
		}
		p.openHandles[ino]++
		p.handlesMu.Unlock()
		return nil
	}
	p.handlesMu.Unlock()

	attr, err := p.getAttrLocked(ctx, ino)
	if err != nil {
		return err
	}
	if attr.Kind != inofs.KindDir {
		return inofs.ErrNotDir
	}
	p.addOpenHandle(ino)
	return nil
}

// ReleaseDirHandle releases one directory handle acquired via OpenDirHandle,
// reclaiming any detached orphan directory on the last close.
func (p *FS) ReleaseDirHandle(ino uint64) {
	defer p.rlockIno(ino)()
	p.releaseOpenHandle(ino)
}

func (p *FS) checkNotOrphanParent(parent uint64) error {
	if attr, ok := p.orphans.getAttr(parent); ok {
		if attr.Kind == inofs.KindDir {
			return inofs.ErrNotFound
		}
		return inofs.ErrNotDir
	}
	return nil
}

func (p *FS) prepareOrphan(ctx context.Context, attr inofs.Attr) (*orphanEntry, inofs.Attr, error) {
	// Flush buffered writeback data so the snapshot captures all recent writes.
	_ = p.Inner.Flush(ctx, attr.Ino)
	if fresh, err := p.Inner.GetAttr(ctx, attr.Ino); err == nil {
		attr = fresh
	} else if errors.Is(err, inofs.ErrNotFound) {
		return nil, attr, nil
	}
	if attr.Kind != inofs.KindRegular || attr.Nlink > 1 {
		return nil, attr, nil
	}
	p.meta.apply(&attr)
	entry, err := p.orphans.prepareFrom(ctx, p.Inner, attr)
	if err != nil {
		if errors.Is(err, inofs.ErrNotFound) {
			return nil, attr, nil
		}
		return nil, attr, err
	}
	return entry, attr, nil
}

/* Core Filesystem Operations */

func (p *FS) Access(ctx context.Context, ino uint64, mask uint32) error {
	defer p.rlockIno(ino)()
	attr, err := p.getAttrLocked(ctx, ino)
	if err != nil {
		return err
	}
	caller, ok := inofs.CallerFrom(ctx)
	if !ok {
		return nil
	}
	ownerUID, ownerGID := p.effectiveOwner(attr)
	if !hasPOSIXAccess(caller, attr.Kind == inofs.KindDir, ownerUID, ownerGID, attr.Mode&0o777, mask) {
		return inofs.ErrAccess
	}
	return nil
}

func (p *FS) Lookup(ctx context.Context, parent uint64, name string) (inofs.Attr, error) {
	if len(name) > inofs.MaxNameLen {
		return inofs.Attr{}, inofs.ErrNameTooLong
	}
	if IsSpecialIno(parent) {
		return inofs.Attr{}, inofs.ErrNotDir
	}
	if err := p.checkNotOrphanParent(parent); err != nil {
		return inofs.Attr{}, err
	}
	if name != "." && name != ".." {
		if _, err := p.checkDirAccess(ctx, parent, inofs.AccessX); err != nil {
			return inofs.Attr{}, err
		}
	}
	if *p.cfg.EnableSpecials {
		if attr, ok := p.specials.lookup(parent, name); ok {
			return attr, nil
		}
	}
	attr, err := p.Inner.Lookup(ctx, parent, name)
	if err != nil {
		return inofs.Attr{}, err
	}
	p.meta.apply(&attr)
	return attr, nil
}

func (p *FS) getAttrLocked(ctx context.Context, ino uint64) (inofs.Attr, error) {
	if attr, ok := p.orphans.getAttr(ino); ok {
		return attr, nil
	}
	if IsSpecialIno(ino) {
		if !*p.cfg.EnableSpecials {
			return inofs.Attr{}, inofs.ErrNotFound
		}
		if attr, ok := p.specials.getattr(ino); ok {
			return attr, nil
		}
		return inofs.Attr{}, inofs.ErrNotFound
	}
	attr, err := p.Inner.GetAttr(ctx, ino)
	if err != nil {
		return inofs.Attr{}, err
	}
	p.meta.apply(&attr)
	return attr, nil
}

func (p *FS) GetAttr(ctx context.Context, ino uint64) (inofs.Attr, error) {
	defer p.rlockIno(ino)()
	return p.getAttrLocked(ctx, ino)
}

func (p *FS) SetAttr(ctx context.Context, ino uint64, req inofs.SetAttrRequest) (inofs.Attr, error) {
	if req.UID != nil && *req.UID == chownPreserveID {
		req.UID = nil
	}
	if req.GID != nil && *req.GID == chownPreserveID {
		req.GID = nil
	}

	defer p.rlockIno(ino)()

	isOrphan := p.orphans.contains(ino)
	isSpecial := !isOrphan && IsSpecialIno(ino)
	if isSpecial && !*p.cfg.EnableSpecials {
		return inofs.Attr{}, inofs.ErrNotFound
	}

	curAttr, err := p.getAttrLocked(ctx, ino)
	if err != nil {
		return inofs.Attr{}, err
	}
	curUID, curGID := p.effectiveOwner(curAttr)

	// Empty SetAttr (e.g. chown(path, -1, -1)) is a POSIX no-op that succeeds
	// even for non-owners and does not advance ctime.
	if req.Mode == nil && req.UID == nil && req.GID == nil &&
		req.Size == nil && req.Atime == nil && req.Mtime == nil &&
		req.Ctime == nil && !req.AtimeNow && !req.MtimeNow &&
		!req.KillSUIDGID && req.ExpectedRevision == 0 {
		return curAttr, nil
	}
	if req.AtimeNow && req.Atime == nil {
		now := time.Now()
		req.Atime = &now
	}
	if req.MtimeNow && req.Mtime == nil {
		now := time.Now()
		req.Mtime = &now
	}

	if caller, hasCaller := inofs.CallerFrom(ctx); hasCaller {
		isRoot := caller.UID == 0
		if req.Size != nil && !req.ByFH && !p.cfg.DefaultPermissions {
			if curAttr.Kind == inofs.KindDir {
				return inofs.Attr{}, inofs.ErrIsDir
			}
			if !hasPOSIXAccess(caller, false, curUID, curGID, curAttr.Mode&0o777, inofs.AccessW) {
				return inofs.Attr{}, inofs.ErrAccess
			}
		}
		if req.UID != nil && !isRoot {
			if caller.UID != curUID || *req.UID != curUID {
				return inofs.Attr{}, inofs.ErrPermission
			}
		}
		if req.GID != nil && !isRoot {
			if caller.UID != curUID {
				return inofs.Attr{}, inofs.ErrPermission
			}
			if *req.GID != curGID && !callerInGroup(caller, *req.GID) {
				return inofs.Attr{}, inofs.ErrPermission
			}
		}
		if req.Mode != nil {
			newPerm := *req.Mode & 0o7777
			curPerm := curAttr.Mode & 0o7777
			if !isRoot && caller.UID != curUID {
				if newPerm&^0o6000 != curPerm&^0o6000 || newPerm&0o6000 != 0 {
					return inofs.Attr{}, inofs.ErrPermission
				}
			}
			targetGID := curGID
			if req.GID != nil {
				targetGID = *req.GID
			}
			if !isRoot && curAttr.Kind == inofs.KindRegular && newPerm&0o2000 != 0 && !callerInGroup(caller, targetGID) {
				newPerm &^= 0o2000
			}
			req.Mode = &newPerm
		}
		if !isRoot && req.Size == nil {
			hasExplicitTime := (req.Atime != nil && !req.AtimeNow) || (req.Mtime != nil && !req.MtimeNow)
			hasNowTime := req.AtimeNow || req.MtimeNow
			// When kernel default_permissions is active, VFS setattr_prepare()
			// already enforces both EPERM (non-owner explicit timestamps) and
			// EACCES (non-owner UTIME_NOW without write access). With Linux
			// FUSE_CAP_WRITEBACK_CACHE, the kernel strips FATTR_*_NOW after
			// approving UTIME_NOW and sends explicit timestamps to userspace,
			// so userspace must not re-reject them with EPERM.
			if hasExplicitTime && caller.UID != curUID && !p.cfg.DefaultPermissions {
				return inofs.Attr{}, inofs.ErrPermission
			}
			if hasNowTime && caller.UID != curUID && !p.cfg.DefaultPermissions {
				if !hasPOSIXAccess(caller, curAttr.Kind == inofs.KindDir, curUID, curGID, curAttr.Mode&0o777, inofs.AccessW) {
					return inofs.Attr{}, inofs.ErrAccess
				}
			}
		}
	}

	// POSIX/Linux chown clears S_ISUID (and S_ISGID when group-execute is set)
	// on non-directory nodes when ownership is modified.
	if (req.UID != nil || req.GID != nil) && curAttr.Kind != inofs.KindDir && req.Mode == nil {
		curPerm := curAttr.Mode & 0o7777
		cleared := curPerm &^ 0o4000
		if cleared&0o0010 != 0 {
			cleared &^= 0o2000
		}
		if cleared != curPerm {
			req.Mode = &cleared
		}
	}

	if isOrphan {
		attr, ok, oerr := p.orphans.setAttr(ino, req)
		if oerr != nil {
			return inofs.Attr{}, oerr
		}
		if !ok {
			return inofs.Attr{}, inofs.ErrNotFound
		}
		p.meta.noteSetID(ino, attr.Mode&0o6000 != 0)
		return attr, nil
	}
	if isSpecial {
		attr, ok, serr := p.specials.setattr(ino, req)
		if serr != nil {
			return inofs.Attr{}, serr
		}
		if !ok {
			return inofs.Attr{}, inofs.ErrNotFound
		}
		return attr, nil
	}

	now := time.Now()
	newUID, newGID := curUID, curGID
	if req.UID != nil {
		newUID = *req.UID
	}
	if req.GID != nil {
		newGID = *req.GID
	}

	needsBackend := req.Mode != nil || req.Size != nil || req.Mtime != nil || req.KillSUIDGID || req.ExpectedRevision != 0
	if !needsBackend {
		p.meta.applySetAttr(ino, req, newUID, newGID, curAttr.Mode, false, now)
		attr := curAttr
		p.meta.apply(&attr)
		return attr, nil
	}

	innerReq := req
	innerReq.UID = nil
	innerReq.GID = nil
	innerReq.Atime = nil
	innerReq.AtimeNow = false
	innerReq.Ctime = nil
	attr, err := p.Inner.SetAttr(ctx, ino, innerReq)
	if err != nil {
		return inofs.Attr{}, err
	}
	p.meta.applySetAttr(ino, req, newUID, newGID, attr.Mode, true, now)
	p.meta.apply(&attr)
	return attr, nil
}

func (p *FS) ReadDir(ctx context.Context, ino uint64) ([]inofs.DirEntry, error) {
	if IsSpecialIno(ino) {
		return nil, inofs.ErrNotDir
	}
	defer p.rlockIno(ino)()
	return p.readDirLocked(ctx, ino)
}

func (p *FS) readDirLocked(ctx context.Context, ino uint64) ([]inofs.DirEntry, error) {
	if attr, ok := p.orphans.getAttr(ino); ok {
		if attr.Kind != inofs.KindDir {
			return nil, inofs.ErrNotDir
		}
		return []inofs.DirEntry{}, nil
	}
	entries, err := p.Inner.ReadDir(ctx, ino)
	if err != nil {
		return nil, err
	}
	p.meta.applyToEntries(entries)
	if !*p.cfg.EnableSpecials {
		return entries, nil
	}
	specials := p.specials.listDir(ino)
	if len(specials) == 0 {
		return entries, nil
	}
	byName := make(map[string]inofs.DirEntry, len(entries)+len(specials))
	for _, e := range entries {
		byName[e.Name] = e
	}
	for _, s := range specials {
		byName[s.Name] = s
	}
	out := make([]inofs.DirEntry, 0, len(byName))
	for _, e := range byName {
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

func (p *FS) ReadLink(ctx context.Context, ino uint64) (string, error) {
	defer p.rlockIno(ino)()
	if IsSpecialIno(ino) || p.orphans.contains(ino) {
		return "", inofs.ErrInvalid
	}
	return p.Inner.ReadLink(ctx, ino)
}

func (p *FS) Create(ctx context.Context, parent uint64, name string, mode uint32, flags uint32) (inofs.Attr, inofs.File, error) {
	if err := inofs.ValidateName(name); err != nil {
		return inofs.Attr{}, nil, err
	}
	if IsSpecialIno(parent) {
		return inofs.Attr{}, nil, inofs.ErrNotDir
	}
	if err := p.checkNotOrphanParent(parent); err != nil {
		return inofs.Attr{}, nil, err
	}
	if _, err := p.checkDirAccess(ctx, parent, inofs.AccessW|inofs.AccessX); err != nil {
		return inofs.Attr{}, nil, err
	}
	if *p.cfg.EnableSpecials && p.specials.contains(parent, name) {
		return inofs.Attr{}, nil, inofs.ErrExist
	}
	uid, gid, effectiveMode := p.childInitOwnerAndMode(ctx, parent, mode, false)
	attr, innerFile, err := p.Inner.Create(ctx, parent, name, effectiveMode, flags)
	if err != nil {
		return inofs.Attr{}, nil, err
	}
	now := time.Now()
	if !p.meta.hasOwner(attr.Ino) {
		p.meta.initCreated(attr.Ino, uid, gid, effectiveMode, attr.Mode, attr.Revision, now)
		p.meta.touchParent(parent, now)
	} else if int(flags)&os.O_TRUNC != 0 {
		p.meta.touchMtimeAndCtime(attr.Ino, now)
	}
	p.meta.apply(&attr)
	p.addOpenHandle(attr.Ino)
	return attr, &posixFile{
		fs:       p,
		ino:      attr.Ino,
		inner:    innerFile,
		writable: inofs.IsWriteFlags(flags | uint32(os.O_RDWR)),
	}, nil
}

func (p *FS) Open(ctx context.Context, ino uint64, flags uint32) (inofs.File, error) {
	defer p.rlockIno(ino)()
	if caller, ok := p.permCaller(ctx); ok {
		attr, err := p.getAttrLocked(ctx, ino)
		if err != nil {
			return nil, err
		}
		if attr.Kind == inofs.KindDir && inofs.IsWriteFlags(flags) {
			return nil, inofs.ErrIsDir
		}
		ownerUID, ownerGID := p.effectiveOwner(attr)
		if !hasPOSIXAccess(caller, attr.Kind == inofs.KindDir, ownerUID, ownerGID, attr.Mode&0o777, openAccessMask(flags)) {
			return nil, inofs.ErrAccess
		}
	}
	p.handlesMu.Lock()
	if attr, ok := p.orphans.getAttr(ino); ok {
		if attr.Kind == inofs.KindDir && inofs.IsWriteFlags(flags) {
			p.handlesMu.Unlock()
			return nil, inofs.ErrIsDir
		}
		p.openHandles[ino]++
		p.handlesMu.Unlock()
		return &posixFile{fs: p, ino: ino, writable: inofs.IsWriteFlags(flags)}, nil
	}
	p.handlesMu.Unlock()
	if IsSpecialIno(ino) {
		if _, ok := p.specials.getattr(ino); !ok {
			return nil, inofs.ErrNotFound
		}
		p.addOpenHandle(ino)
		return &posixFile{fs: p, ino: ino, writable: inofs.IsWriteFlags(flags)}, nil
	}
	innerFile, err := p.Inner.Open(ctx, ino, flags)
	if err != nil {
		return nil, err
	}
	if int(flags)&os.O_TRUNC != 0 && inofs.IsWriteFlags(flags) {
		p.meta.touchMtimeAndCtime(ino, time.Now())
	}
	p.addOpenHandle(ino)
	return &posixFile{fs: p, ino: ino, inner: innerFile, writable: inofs.IsWriteFlags(flags)}, nil
}

func (p *FS) Mkdir(ctx context.Context, parent uint64, name string, mode uint32) (inofs.Attr, error) {
	if err := inofs.ValidateName(name); err != nil {
		return inofs.Attr{}, err
	}
	if IsSpecialIno(parent) {
		return inofs.Attr{}, inofs.ErrNotDir
	}
	if err := p.checkNotOrphanParent(parent); err != nil {
		return inofs.Attr{}, err
	}
	if _, err := p.checkDirAccess(ctx, parent, inofs.AccessW|inofs.AccessX); err != nil {
		return inofs.Attr{}, err
	}
	if *p.cfg.EnableSpecials && p.specials.contains(parent, name) {
		return inofs.Attr{}, inofs.ErrExist
	}
	uid, gid, effectiveMode := p.childInitOwnerAndMode(ctx, parent, mode, true)
	attr, err := p.Inner.Mkdir(ctx, parent, name, effectiveMode)
	if err != nil {
		return inofs.Attr{}, err
	}
	now := time.Now()
	p.meta.initCreated(attr.Ino, uid, gid, effectiveMode, attr.Mode, attr.Revision, now)
	p.meta.touchParent(parent, now)
	p.meta.apply(&attr)
	return attr, nil
}

func (p *FS) Symlink(ctx context.Context, parent uint64, name, target string) (inofs.Attr, error) {
	if err := inofs.ValidateName(name); err != nil {
		return inofs.Attr{}, err
	}
	if IsSpecialIno(parent) {
		return inofs.Attr{}, inofs.ErrNotDir
	}
	if err := p.checkNotOrphanParent(parent); err != nil {
		return inofs.Attr{}, err
	}
	if _, err := p.checkDirAccess(ctx, parent, inofs.AccessW|inofs.AccessX); err != nil {
		return inofs.Attr{}, err
	}
	if *p.cfg.EnableSpecials && p.specials.contains(parent, name) {
		return inofs.Attr{}, inofs.ErrExist
	}
	uid, gid, _ := p.childInitOwnerAndMode(ctx, parent, 0o777, false)
	attr, err := p.Inner.Symlink(ctx, parent, name, target)
	if err != nil {
		return inofs.Attr{}, err
	}
	now := time.Now()
	p.meta.initCreated(attr.Ino, uid, gid, 0o777, attr.Mode, attr.Revision, now)
	p.meta.touchParent(parent, now)
	p.meta.apply(&attr)
	return attr, nil
}

func (p *FS) Link(ctx context.Context, ino, newParent uint64, newName string) (inofs.Attr, error) {
	if err := inofs.ValidateName(newName); err != nil {
		return inofs.Attr{}, err
	}
	if IsSpecialIno(newParent) {
		return inofs.Attr{}, inofs.ErrNotDir
	}
	if err := p.checkNotOrphanParent(newParent); err != nil {
		return inofs.Attr{}, err
	}
	if _, err := p.checkDirAccess(ctx, newParent, inofs.AccessW|inofs.AccessX); err != nil {
		return inofs.Attr{}, err
	}
	defer p.rlockIno(ino)()
	if p.orphans.contains(ino) {
		return inofs.Attr{}, inofs.ErrNotFound
	}
	if IsSpecialIno(ino) {
		if !*p.cfg.EnableSpecials {
			return inofs.Attr{}, inofs.ErrNotFound
		}
		parentAttr, err := p.Inner.GetAttr(ctx, newParent)
		if err != nil {
			return inofs.Attr{}, err
		}
		if parentAttr.Kind != inofs.KindDir {
			return inofs.Attr{}, inofs.ErrNotDir
		}
		if _, err := p.Inner.Lookup(ctx, newParent, newName); err == nil {
			return inofs.Attr{}, inofs.ErrExist
		} else if !errors.Is(err, inofs.ErrNotFound) {
			return inofs.Attr{}, err
		}
		attr, err := p.specials.link(ino, newParent, newName)
		if err != nil {
			return inofs.Attr{}, err
		}
		p.meta.touchParent(newParent, attr.Ctime)
		return attr, nil
	}
	if *p.cfg.EnableSpecials && p.specials.contains(newParent, newName) {
		return inofs.Attr{}, inofs.ErrExist
	}
	attr, err := p.Inner.Link(ctx, ino, newParent, newName)
	if err != nil {
		return inofs.Attr{}, err
	}
	now := time.Now()
	p.meta.bumpCtime(attr.Ino, now)
	p.meta.touchParent(newParent, now)
	p.meta.apply(&attr)
	return attr, nil
}

const maxUnlinkRelockAttempts = 8

// lockAndVerifyRemoveTarget serializes concurrent Unlink, Rmdir, and
// overwriting Rename operations on trackable targets (regular files and/or
// directories), re-verifies the dentry inside the exclusive inode lock so
// metadata is fresh, and prepares an orphan snapshot when the last link is
// about to be removed while handles remain open.
//
// When skipIno != 0 and the verified dentry resolves to skipIno (e.g. Rename of
// two hardlinks to the same inode), it unlocks immediately without preparing an
// orphan.
func (p *FS) lockAndVerifyRemoveTarget(
	ctx context.Context,
	parent uint64,
	name string,
	parentAttr inofs.Attr,
	initial inofs.Attr,
	skipIno uint64,
	allowRegular bool,
	allowDir bool,
) (target inofs.Attr, unlock func(), prepared *orphanEntry, err error) {
	target = initial
	for range maxUnlinkRelockAttempts {
		trackable := (allowRegular && target.Kind == inofs.KindRegular) ||
			(allowDir && target.Kind == inofs.KindDir)
		if !trackable {
			return target, nil, nil, nil
		}
		if skipIno != 0 && target.Ino == skipIno {
			return target, nil, nil, nil
		}
		u := p.lockIno(target.Ino)
		fresh, lerr := p.Inner.Lookup(ctx, parent, name)
		if lerr != nil {
			u()
			return inofs.Attr{}, nil, nil, lerr
		}
		p.meta.apply(&fresh)
		if fresh.Ino != target.Ino {
			u()
			if serr := p.checkSticky(ctx, parentAttr, fresh); serr != nil {
				return inofs.Attr{}, nil, nil, serr
			}
			target = fresh
			continue
		}
		if serr := p.checkSticky(ctx, parentAttr, fresh); serr != nil {
			u()
			return inofs.Attr{}, nil, nil, serr
		}
		target = fresh
		switch target.Kind {
		case inofs.KindRegular:
			if allowRegular && target.Nlink <= 1 && p.OpenHandleCount(target.Ino) > 0 && !p.orphans.contains(target.Ino) {
				prepared, target, err = p.prepareOrphan(ctx, target)
				if err != nil {
					u()
					return inofs.Attr{}, nil, nil, err
				}
			}
		case inofs.KindDir:
			if allowDir && p.OpenHandleCount(target.Ino) > 0 && !p.orphans.contains(target.Ino) {
				if freshAttr, gerr := p.Inner.GetAttr(ctx, target.Ino); gerr == nil {
					p.meta.apply(&freshAttr)
					target = freshAttr
					prepared = p.orphans.prepareDir(target)
				} else if !errors.Is(gerr, inofs.ErrNotFound) {
					prepared = p.orphans.prepareDir(target)
				}
			}
		}
		return target, u, prepared, nil
	}
	return inofs.Attr{}, nil, nil, inofs.ErrAgain
}

func (p *FS) Unlink(ctx context.Context, parent uint64, name string) error {
	if err := inofs.ValidateName(name); err != nil {
		return err
	}
	if IsSpecialIno(parent) {
		return inofs.ErrNotDir
	}
	if err := p.checkNotOrphanParent(parent); err != nil {
		return err
	}
	parentAttr, err := p.checkDirAccess(ctx, parent, inofs.AccessW|inofs.AccessX)
	if err != nil {
		return err
	}
	if *p.cfg.EnableSpecials {
		if specAttr, exists := p.specials.lookup(parent, name); exists {
			if err := p.checkSticky(ctx, parentAttr, specAttr); err != nil {
				return err
			}
			if ino, removed := p.specials.unlink(parent, name); removed {
				p.meta.touchParent(parent, time.Now())
				if _, stillExists := p.specials.getattr(ino); !stillExists {
					p.xattrs.DeleteInode(ino)
					p.meta.delete(ino)
				}
				return nil
			}
		}
	}

	var (
		detached       bool
		target         inofs.Attr
		hasTarget      bool
		unlockTarget   func()
		preparedOrphan *orphanEntry
	)
	if attr, err := p.Inner.Lookup(ctx, parent, name); err == nil {
		p.meta.apply(&attr)
		if err := p.checkSticky(ctx, parentAttr, attr); err != nil {
			return err
		}
		lockedTarget, u, prep, lerr := p.lockAndVerifyRemoveTarget(ctx, parent, name, parentAttr, attr, 0, true, false)
		if lerr != nil {
			return lerr
		}
		target = lockedTarget
		hasTarget = true
		unlockTarget = u
		preparedOrphan = prep
	}

	if err := p.Inner.Unlink(ctx, parent, name); err != nil {
		if preparedOrphan != nil {
			preparedOrphan.close()
		}
		if unlockTarget != nil {
			unlockTarget()
		}
		return err
	}
	if preparedOrphan != nil {
		p.handlesMu.RLock()
		stillOpen := p.openHandles[target.Ino] > 0
		if stillOpen {
			p.orphans.insertPrepared(preparedOrphan)
			detached = true
		}
		p.handlesMu.RUnlock()
		if !stillOpen {
			preparedOrphan.close()
		}
	}
	now := time.Now()
	if hasTarget {
		if target.Nlink > 1 {
			p.meta.bumpCtime(target.Ino, now)
		} else {
			if !detached {
				p.xattrs.DeleteInode(target.Ino)
			}
			p.meta.delete(target.Ino)
		}
	}
	if unlockTarget != nil {
		unlockTarget()
	}
	p.meta.touchParent(parent, now)
	return nil
}

func (p *FS) Rmdir(ctx context.Context, parent uint64, name string) error {
	if err := inofs.ValidateName(name); err != nil {
		return err
	}
	if IsSpecialIno(parent) {
		return inofs.ErrNotDir
	}
	if err := p.checkNotOrphanParent(parent); err != nil {
		return err
	}
	parentAttr, err := p.checkDirAccess(ctx, parent, inofs.AccessW|inofs.AccessX)
	if err != nil {
		return err
	}
	if *p.cfg.EnableSpecials && p.specials.contains(parent, name) {
		return inofs.ErrNotDir
	}
	var (
		detached       bool
		target         inofs.Attr
		hasTarget      bool
		unlockTarget   func()
		preparedOrphan *orphanEntry
	)
	if attr, err := p.Inner.Lookup(ctx, parent, name); err == nil {
		p.meta.apply(&attr)
		if err := p.checkSticky(ctx, parentAttr, attr); err != nil {
			return err
		}
		lockedTarget, u, prep, lerr := p.lockAndVerifyRemoveTarget(ctx, parent, name, parentAttr, attr, 0, false, true)
		if lerr != nil {
			return lerr
		}
		if *p.cfg.EnableSpecials && lockedTarget.Kind == inofs.KindDir && len(p.specials.listDir(lockedTarget.Ino)) > 0 {
			if prep != nil {
				prep.close()
			}
			if u != nil {
				u()
			}
			return inofs.ErrNotEmpty
		}
		target = lockedTarget
		hasTarget = true
		unlockTarget = u
		preparedOrphan = prep
	}
	if err := p.Inner.Rmdir(ctx, parent, name); err != nil {
		if preparedOrphan != nil {
			preparedOrphan.close()
		}
		if unlockTarget != nil {
			unlockTarget()
		}
		return err
	}
	if preparedOrphan != nil {
		p.handlesMu.RLock()
		stillOpen := p.openHandles[target.Ino] > 0
		if stillOpen {
			p.orphans.insertPrepared(preparedOrphan)
			detached = true
		}
		p.handlesMu.RUnlock()
		if !stillOpen {
			preparedOrphan.close()
		}
	}
	if hasTarget {
		if !detached {
			p.xattrs.DeleteInode(target.Ino)
		}
		p.meta.delete(target.Ino)
	}
	if unlockTarget != nil {
		unlockTarget()
	}
	p.meta.touchParent(parent, time.Now())
	return nil
}

func (p *FS) Rename(ctx context.Context, oldParent uint64, oldName string, newParent uint64, newName string, flags uint32) error {
	if err := inofs.ValidateName(oldName); err != nil {
		return err
	}
	if err := inofs.ValidateName(newName); err != nil {
		return err
	}
	if IsSpecialIno(oldParent) || IsSpecialIno(newParent) {
		return inofs.ErrNotDir
	}
	if err := p.checkNotOrphanParent(oldParent); err != nil {
		return err
	}
	if newParent != oldParent {
		if err := p.checkNotOrphanParent(newParent); err != nil {
			return err
		}
	}
	if flags&^(inofs.RenameNoReplace|inofs.RenameExchange) != 0 {
		return inofs.ErrInvalid
	}
	noreplace := flags&inofs.RenameNoReplace != 0
	exchange := flags&inofs.RenameExchange != 0
	if noreplace && exchange {
		return inofs.ErrInvalid
	}

	oldParentAttr, err := p.checkDirAccess(ctx, oldParent, inofs.AccessW|inofs.AccessX)
	if err != nil {
		return err
	}
	newParentAttr := oldParentAttr
	if newParent != oldParent {
		newParentAttr, err = p.checkDirAccess(ctx, newParent, inofs.AccessW|inofs.AccessX)
		if err != nil {
			return err
		}
	}

	srcSpecial := *p.cfg.EnableSpecials && p.specials.contains(oldParent, oldName)
	dstSpecial := *p.cfg.EnableSpecials && p.specials.contains(newParent, newName)

	if srcSpecial {
		if exchange && !dstSpecial {
			return inofs.ErrInvalid
		}
		if specSrc, ok := p.specials.lookup(oldParent, oldName); ok {
			if err := p.checkSticky(ctx, oldParentAttr, specSrc); err != nil {
				return err
			}
		}
		if dstSpecial {
			if specDst, ok := p.specials.lookup(newParent, newName); ok {
				if err := p.checkSticky(ctx, newParentAttr, specDst); err != nil {
					return err
				}
			}
		}
		var (
			replacedBackend    inofs.Attr
			hasReplacedBackend bool
			unlockReplaced     func()
			preparedOrphan     *orphanEntry
			detached           bool
		)
		if !exchange && !dstSpecial {
			// Replacing a regular backend file with a special node.
			if dstAttr, err := p.Inner.Lookup(ctx, newParent, newName); err == nil {
				p.meta.apply(&dstAttr)
				if err := p.checkSticky(ctx, newParentAttr, dstAttr); err != nil {
					return err
				}
				if noreplace {
					return inofs.ErrExist
				}
				if dstAttr.Kind == inofs.KindDir {
					return inofs.ErrIsDir
				}
				lockedDst, u, prep, lerr := p.lockAndVerifyRemoveTarget(ctx, newParent, newName, newParentAttr, dstAttr, 0, true, false)
				if lerr != nil {
					if !errors.Is(lerr, inofs.ErrNotFound) {
						return lerr
					}
				} else {
					if lockedDst.Kind == inofs.KindDir {
						if prep != nil {
							prep.close()
						}
						if u != nil {
							u()
						}
						return inofs.ErrIsDir
					}
					replacedBackend = lockedDst
					hasReplacedBackend = true
					unlockReplaced = u
					preparedOrphan = prep
					if uerr := p.Inner.Unlink(ctx, newParent, newName); uerr != nil {
						if preparedOrphan != nil {
							preparedOrphan.close()
						}
						if unlockReplaced != nil {
							unlockReplaced()
						}
						return uerr
					}
					if preparedOrphan != nil {
						p.handlesMu.RLock()
						stillOpen := p.openHandles[replacedBackend.Ino] > 0
						if stillOpen {
							p.orphans.insertPrepared(preparedOrphan)
							detached = true
						}
						p.handlesMu.RUnlock()
						if !stillOpen {
							preparedOrphan.close()
						}
					}
				}
			} else if !errors.Is(err, inofs.ErrNotFound) {
				return err
			}
		}
		replaced, err := p.specials.rename(oldParent, oldName, newParent, newName, flags)
		if err != nil {
			if unlockReplaced != nil {
				unlockReplaced()
			}
			return err
		}
		now := time.Now()
		if hasReplacedBackend {
			if replacedBackend.Nlink > 1 {
				p.meta.bumpCtime(replacedBackend.Ino, now)
			} else {
				if !detached {
					p.xattrs.DeleteInode(replacedBackend.Ino)
				}
				p.meta.delete(replacedBackend.Ino)
			}
		}
		if unlockReplaced != nil {
			unlockReplaced()
		}
		p.meta.touchParent(oldParent, now)
		if newParent != oldParent {
			p.meta.touchParent(newParent, now)
		}
		if replaced != 0 {
			if _, exists := p.specials.getattr(replaced); !exists {
				p.xattrs.DeleteInode(replaced)
				p.meta.delete(replaced)
			}
		}
		return nil
	}

	if dstSpecial {
		if exchange {
			return inofs.ErrInvalid
		}
		if noreplace {
			return inofs.ErrExist
		}
		srcAttr, err := p.Inner.Lookup(ctx, oldParent, oldName)
		if err != nil {
			return err
		}
		p.meta.apply(&srcAttr)
		if err := p.checkSticky(ctx, oldParentAttr, srcAttr); err != nil {
			return err
		}
		if specDst, ok := p.specials.lookup(newParent, newName); ok {
			if err := p.checkSticky(ctx, newParentAttr, specDst); err != nil {
				return err
			}
		}
		if srcAttr.Kind == inofs.KindDir {
			return inofs.ErrNotDir
		}
		if err := p.Inner.Rename(ctx, oldParent, oldName, newParent, newName, flags); err != nil {
			return err
		}
		now := time.Now()
		p.meta.touchParent(oldParent, now)
		if newParent != oldParent {
			p.meta.touchParent(newParent, now)
		}
		p.meta.bumpCtime(srcAttr.Ino, now)
		if ino, removed := p.specials.unlink(newParent, newName); removed {
			if _, exists := p.specials.getattr(ino); !exists {
				p.xattrs.DeleteInode(ino)
				p.meta.delete(ino)
			}
		}
		return nil
	}

	// Regular backend rename: verify sticky bits when needed, verify destination
	// directory does not contain mount-local specials, detach replaced open
	// destination, and track surviving hardlink / renamed inode ctime.
	var (
		detached       bool
		sameTarget     bool
		dstAttr        inofs.Attr
		hasDst         bool
		srcAttr        inofs.Attr
		hasSrc         bool
		unlockDst      func()
		preparedOrphan *orphanEntry
	)
	if oldParentAttr.Mode&0o1000 != 0 {
		if caller, ok := p.permCaller(ctx); ok && caller.UID != 0 {
			oldParentUID, _ := p.effectiveOwner(oldParentAttr)
			if caller.UID != oldParentUID {
				src, serr := p.Inner.Lookup(ctx, oldParent, oldName)
				if serr != nil {
					return serr
				}
				p.meta.apply(&src)
				if err := p.checkSticky(ctx, oldParentAttr, src); err != nil {
					return err
				}
				srcAttr = src
				hasSrc = true
			}
		}
	}
	if !hasSrc {
		if src, serr := p.Inner.Lookup(ctx, oldParent, oldName); serr == nil {
			p.meta.apply(&src)
			srcAttr = src
			hasSrc = true
		}
	}
	if !exchange {
		if dst, err := p.Inner.Lookup(ctx, newParent, newName); err == nil {
			p.meta.apply(&dst)
			if err := p.checkSticky(ctx, newParentAttr, dst); err != nil {
				return err
			}
			var src inofs.Attr
			if hasSrc {
				src = srcAttr
			} else {
				var serr error
				src, serr = p.Inner.Lookup(ctx, oldParent, oldName)
				if serr != nil {
					return serr
				}
				p.meta.apply(&src)
				srcAttr = src
				hasSrc = true
			}
			if *p.cfg.EnableSpecials && p.specials.hasAny() && dst.Kind == inofs.KindDir && len(p.specials.listDir(dst.Ino)) > 0 {
				if src.Kind != inofs.KindDir {
					return inofs.ErrIsDir
				}
				if src.Ino != dst.Ino {
					return inofs.ErrNotEmpty
				}
			}
			if src.Ino == dst.Ino {
				sameTarget = true
			} else if !noreplace {
				if dst.Kind == inofs.KindRegular || dst.Kind == inofs.KindDir {
					lockedDst, u, prep, lerr := p.lockAndVerifyRemoveTarget(ctx, newParent, newName, newParentAttr, dst, src.Ino, true, true)
					if lerr != nil {
						if !errors.Is(lerr, inofs.ErrNotFound) {
							return lerr
						}
					} else if lockedDst.Ino != src.Ino {
						if *p.cfg.EnableSpecials && p.specials.hasAny() && lockedDst.Kind == inofs.KindDir && len(p.specials.listDir(lockedDst.Ino)) > 0 {
							if prep != nil {
								prep.close()
							}
							if u != nil {
								u()
							}
							if src.Kind != inofs.KindDir {
								return inofs.ErrIsDir
							}
							return inofs.ErrNotEmpty
						}
						dstAttr = lockedDst
						hasDst = true
						unlockDst = u
						preparedOrphan = prep
					} else {
						sameTarget = true
						if prep != nil {
							prep.close()
						}
						if u != nil {
							u()
						}
					}
				} else {
					dstAttr = dst
					hasDst = true
				}
			}
		}
	} else {
		if dst, err := p.Inner.Lookup(ctx, newParent, newName); err == nil {
			p.meta.apply(&dst)
			if err := p.checkSticky(ctx, newParentAttr, dst); err != nil {
				return err
			}
			dstAttr = dst
			hasDst = true
		}
	}

	if err := p.Inner.Rename(ctx, oldParent, oldName, newParent, newName, flags); err != nil {
		if preparedOrphan != nil {
			preparedOrphan.close()
		}
		if unlockDst != nil {
			unlockDst()
		}
		return err
	}
	if preparedOrphan != nil {
		p.handlesMu.RLock()
		stillOpen := p.openHandles[dstAttr.Ino] > 0
		if stillOpen {
			p.orphans.insertPrepared(preparedOrphan)
			detached = true
		}
		p.handlesMu.RUnlock()
		if !stillOpen {
			preparedOrphan.close()
		}
	}
	now := time.Now()
	if hasSrc && !sameTarget {
		p.meta.bumpCtime(srcAttr.Ino, now)
	}
	if exchange {
		if hasDst && (!hasSrc || dstAttr.Ino != srcAttr.Ino) {
			p.meta.bumpCtime(dstAttr.Ino, now)
		}
	} else if hasDst {
		if dstAttr.Kind != inofs.KindDir && dstAttr.Nlink > 1 {
			p.meta.bumpCtime(dstAttr.Ino, now)
		} else {
			if !detached {
				p.xattrs.DeleteInode(dstAttr.Ino)
			}
			p.meta.delete(dstAttr.Ino)
		}
	}
	if unlockDst != nil {
		unlockDst()
	}
	p.meta.touchParent(oldParent, now)
	if newParent != oldParent {
		p.meta.touchParent(newParent, now)
	}
	return nil
}

func (p *FS) ReadAt(ctx context.Context, ino uint64, off int64, dst []byte) (int, error) {
	defer p.rlockIno(ino)()
	if n, ok, err := p.orphans.readAt(ino, off, dst); ok {
		return n, err
	}
	if IsSpecialIno(ino) {
		return 0, inofs.ErrInvalid
	}
	return p.Inner.ReadAt(ctx, ino, off, dst)
}

func (p *FS) WriteAt(ctx context.Context, ino uint64, off int64, data []byte) (int, error) {
	defer p.rlockIno(ino)()
	if n, ok, err := p.orphans.writeAt(ino, off, data); ok {
		if err == nil && n > 0 {
			p.clearSetIDIfNeededLocked(ctx, ino)
		}
		return n, err
	}
	if IsSpecialIno(ino) {
		return 0, inofs.ErrInvalid
	}
	n, err := p.Inner.WriteAt(ctx, ino, off, data)
	if err == nil && n > 0 {
		p.meta.touchMtimeAndCtime(ino, time.Now())
		p.clearSetIDIfNeededLocked(ctx, ino)
	}
	return n, err
}

func (p *FS) Flush(ctx context.Context, ino uint64) error {
	defer p.rlockIno(ino)()
	if p.orphans.contains(ino) || IsSpecialIno(ino) {
		return nil
	}
	return p.Inner.Flush(ctx, ino)
}

func (p *FS) Fsync(ctx context.Context, ino uint64, dataSync bool) error {
	defer p.rlockIno(ino)()
	if p.orphans.contains(ino) || IsSpecialIno(ino) {
		return nil
	}
	return p.Inner.Fsync(ctx, ino, dataSync)
}

// FsyncDir delegates strictly to Inner.FsyncDir without triggering a global Drain.
func (p *FS) FsyncDir(ctx context.Context, ino uint64) error {
	defer p.rlockIno(ino)()
	if attr, ok := p.orphans.getAttr(ino); ok {
		if attr.Kind != inofs.KindDir {
			return inofs.ErrNotDir
		}
		return nil
	}
	if IsSpecialIno(ino) {
		return inofs.ErrNotDir
	}
	return p.Inner.FsyncDir(ctx, ino)
}

func (p *FS) Stop(ctx context.Context) error {
	p.orphans.closeAll()
	return p.BaseFS.Stop(ctx)
}

/* Optional POSIX Capability Interfaces */

func (p *FS) Mknod(ctx context.Context, parent uint64, name string, mode uint32, rdev uint32) (inofs.Attr, error) {
	if err := inofs.ValidateName(name); err != nil {
		return inofs.Attr{}, err
	}
	if IsSpecialIno(parent) {
		return inofs.Attr{}, inofs.ErrNotDir
	}
	if err := p.checkNotOrphanParent(parent); err != nil {
		return inofs.Attr{}, err
	}
	kind := inofs.KindFromMode(mode)
	if kind == inofs.KindRegular {
		attr, f, err := p.Create(ctx, parent, name, mode&0o7777, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if err != nil {
			return inofs.Attr{}, err
		}
		_ = f.Release(ctx)
		return attr, nil
	}
	if !isSpecialKind(kind) {
		return inofs.Attr{}, inofs.ErrInvalid
	}
	if !*p.cfg.EnableSpecials {
		return inofs.Attr{}, inofs.ErrNoSys
	}
	if _, err := p.checkDirAccess(ctx, parent, inofs.AccessW|inofs.AccessX); err != nil {
		return inofs.Attr{}, err
	}
	parentAttr, err := p.Inner.GetAttr(ctx, parent)
	if err != nil {
		return inofs.Attr{}, err
	}
	if parentAttr.Kind != inofs.KindDir {
		return inofs.Attr{}, inofs.ErrNotDir
	}
	if _, err := p.Inner.Lookup(ctx, parent, name); err == nil {
		return inofs.Attr{}, inofs.ErrExist
	} else if !errors.Is(err, inofs.ErrNotFound) {
		return inofs.Attr{}, err
	}
	uid, gid, effectiveMode := p.childInitOwnerAndMode(ctx, parent, mode, false)
	attr, err := p.specials.insert(parent, name, kind, effectiveMode, uid, gid, rdev)
	if err != nil {
		return inofs.Attr{}, err
	}
	p.meta.touchParent(parent, attr.Ctime)
	return attr, nil
}

func (p *FS) GetXattr(ctx context.Context, ino uint64, name string) ([]byte, error) {
	defer p.rlockIno(ino)()
	if _, err := p.getAttrLocked(ctx, ino); err != nil {
		return nil, err
	}
	return p.xattrs.Get(ino, name)
}

func (p *FS) SetXattr(ctx context.Context, ino uint64, name string, value []byte, flags uint32) error {
	defer p.rlockIno(ino)()
	if _, err := p.getAttrLocked(ctx, ino); err != nil {
		return err
	}
	return p.xattrs.Set(ino, name, value, flags)
}

func (p *FS) ListXattr(ctx context.Context, ino uint64) ([]string, error) {
	defer p.rlockIno(ino)()
	if _, err := p.getAttrLocked(ctx, ino); err != nil {
		return nil, err
	}
	return p.xattrs.List(ino), nil
}

func (p *FS) RemoveXattr(ctx context.Context, ino uint64, name string) error {
	defer p.rlockIno(ino)()
	if _, err := p.getAttrLocked(ctx, ino); err != nil {
		return err
	}
	return p.xattrs.Remove(ino, name)
}

func (p *FS) GetLk(ctx context.Context, ino uint64, lk inofs.FileLock) (inofs.FileLock, bool, error) {
	return p.locks.getLk(ctx, ino, lk)
}

func (p *FS) SetLk(ctx context.Context, ino uint64, lk inofs.FileLock, blocking bool) error {
	return p.locks.setLk(ctx, ino, lk, blocking)
}

func (p *FS) Fallocate(ctx context.Context, ino uint64, off, length int64, mode uint32) error {
	defer p.rlockIno(ino)()
	modifiesData := length > 0 && (mode&(inofs.FallocPunchHole|inofs.FallocZeroRange) != 0 || mode&inofs.FallocKeepSize == 0)
	if ok, err := p.orphans.fallocate(ino, off, length, mode); ok {
		if err == nil && modifiesData {
			p.clearSetIDIfNeededLocked(ctx, ino)
		}
		return err
	}
	if IsSpecialIno(ino) {
		return inofs.ErrInvalid
	}
	if err := inofs.ForwardFallocate(ctx, p.Inner, ino, off, length, mode); err != nil {
		return err
	}
	if modifiesData {
		p.meta.touchMtimeAndCtime(ino, time.Now())
		p.clearSetIDIfNeededLocked(ctx, ino)
	}
	return nil
}

/* Orphan-Aware File Handle */

type posixFile struct {
	fs       *FS
	ino      uint64
	inner    inofs.File
	writable bool
	released atomic.Bool
}

func (f *posixFile) Ino() uint64 { return f.ino }

func (f *posixFile) ReadAt(ctx context.Context, off int64, dst []byte) (int, error) {
	defer f.fs.rlockIno(f.ino)()
	if n, ok, err := f.fs.orphans.readAt(f.ino, off, dst); ok {
		return n, err
	}
	if f.inner == nil {
		return 0, inofs.ErrNotFound
	}
	return f.inner.ReadAt(ctx, off, dst)
}

func (f *posixFile) WriteAt(ctx context.Context, off int64, data []byte) (int, error) {
	if !f.writable {
		return 0, inofs.ErrAccess
	}
	defer f.fs.rlockIno(f.ino)()
	if n, ok, err := f.fs.orphans.writeAt(f.ino, off, data); ok {
		if err == nil && n > 0 {
			f.fs.clearSetIDIfNeededLocked(ctx, f.ino)
		}
		return n, err
	}
	if f.inner == nil {
		return 0, inofs.ErrNotFound
	}
	n, err := f.inner.WriteAt(ctx, off, data)
	if err == nil && n > 0 {
		f.fs.meta.touchMtimeAndCtime(f.ino, time.Now())
		f.fs.clearSetIDIfNeededLocked(ctx, f.ino)
	}
	return n, err
}

func (f *posixFile) Flush(ctx context.Context) error {
	defer f.fs.rlockIno(f.ino)()
	if f.fs.orphans.contains(f.ino) {
		return nil
	}
	if f.inner == nil {
		return nil
	}
	return f.inner.Flush(ctx)
}

func (f *posixFile) Fsync(ctx context.Context, dataSync bool) error {
	defer f.fs.rlockIno(f.ino)()
	if f.fs.orphans.contains(f.ino) {
		return nil
	}
	if f.inner == nil {
		return nil
	}
	return f.inner.Fsync(ctx, dataSync)
}

func (f *posixFile) Release(ctx context.Context) error {
	if f.released.Swap(true) {
		return nil
	}
	unlock := f.fs.rlockIno(f.ino)
	wasOrphan := f.fs.orphans.contains(f.ino)
	f.fs.releaseOpenHandle(f.ino)
	var err error
	if f.inner != nil {
		err = f.inner.Release(ctx)
	}
	unlock()
	if !wasOrphan {
		return err
	}
	return nil
}

// BackingFD forwards zero-copy splice FD access to the underlying open file
// when this handle has not transitioned into an in-memory/spilled orphan.
func (f *posixFile) BackingFD() (uintptr, bool) {
	if f.released.Load() || f.inner == nil || f.fs.orphans.contains(f.ino) {
		return 0, false
	}
	fdp, ok := f.inner.(inofs.BackingFDProvider)
	if !ok {
		return 0, false
	}
	return fdp.BackingFD()
}

func (p *FS) Lseek(ctx context.Context, ino uint64, offset int64, whence int) (int64, error) {
	if offset < 0 || (whence != inofs.SeekData && whence != inofs.SeekHole) {
		return 0, inofs.ErrInvalid
	}
	if IsSpecialIno(ino) {
		return 0, inofs.ErrInvalid
	}
	defer p.rlockIno(ino)()
	if p.orphans.contains(ino) {
		attr, err := p.getAttrLocked(ctx, ino)
		if err != nil {
			return 0, err
		}
		if attr.Kind == inofs.KindDir {
			return 0, inofs.ErrIsDir
		}
		if offset >= attr.Size {
			return 0, inofs.ErrNXIO
		}
		if whence == inofs.SeekData {
			return offset, nil
		}
		return attr.Size, nil
	}
	return inofs.ForwardLseek(ctx, p.Inner, ino, offset, whence)
}

func (p *FS) CopyFileRange(ctx context.Context, srcIno uint64, srcOff int64, dstIno uint64, dstOff int64, length int64) (int64, error) {
	if srcOff < 0 || dstOff < 0 || length < 0 {
		return 0, inofs.ErrInvalid
	}
	if length == 0 {
		return 0, nil
	}
	if IsSpecialIno(srcIno) || IsSpecialIno(dstIno) {
		return 0, inofs.ErrInvalid
	}
	var unlockFirst, unlockSecond func()
	if srcIno == dstIno {
		unlockFirst = p.rlockIno(srcIno)
	} else if srcIno < dstIno {
		unlockFirst = p.rlockIno(srcIno)
		unlockSecond = p.rlockIno(dstIno)
	} else {
		unlockFirst = p.rlockIno(dstIno)
		unlockSecond = p.rlockIno(srcIno)
	}
	unlockAll := func() {
		if unlockSecond != nil {
			unlockSecond()
		}
		unlockFirst()
	}
	if p.orphans.contains(srcIno) || p.orphans.contains(dstIno) {
		unlockAll()
		return inofs.CopyFileRangeFallback(ctx, p, srcIno, srcOff, dstIno, dstOff, length)
	}
	defer unlockAll()
	n, err := inofs.ForwardCopyFileRange(ctx, p.Inner, srcIno, srcOff, dstIno, dstOff, length)
	if n > 0 {
		p.meta.touchMtimeAndCtime(dstIno, time.Now())
		p.clearSetIDIfNeededLocked(ctx, dstIno)
	}
	return n, err
}

func (p *FS) ReadDirPage(ctx context.Context, ino uint64, cursor string, limit int) (inofs.DirPage, error) {
	if IsSpecialIno(ino) {
		return inofs.DirPage{}, inofs.ErrNotDir
	}
	defer p.rlockIno(ino)()
	if attr, ok := p.orphans.getAttr(ino); ok {
		if attr.Kind != inofs.KindDir {
			return inofs.DirPage{}, inofs.ErrNotDir
		}
		return inofs.DirPage{Entries: []inofs.DirEntry{}}, nil
	}
	if (!*p.cfg.EnableSpecials || len(p.specials.listDir(ino)) == 0) && p.Inner != nil {
		if ds, ok := p.Inner.(inofs.DirStreamFS); ok {
			page, err := ds.ReadDirPage(ctx, ino, cursor, limit)
			if err != nil {
				return inofs.DirPage{}, err
			}
			p.meta.applyToEntries(page.Entries)
			return page, nil
		}
	}
	entries, err := p.readDirLocked(ctx, ino)
	if err != nil {
		return inofs.DirPage{}, err
	}
	return inofs.PaginateDirEntries(entries, cursor, limit)
}
