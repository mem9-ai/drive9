package posix

import (
	"context"
	"errors"
	"os"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* PosixFS Configuration and Layer */

// Config tunes single-mount POSIX semantics (orphan spill directory/threshold,
// special file support, and default numeric ownership).
type Config struct {
	SpillDir       string
	SpillThreshold int64
	EnableSpecials *bool
	DefaultUID     *uint32
	DefaultGID     *uint32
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

// PosixFS adds single-mount POSIX semantics on top of an inofs.Filesystem:
// open handle tracking, deleted-open orphans with disk spill, advisory
// byte-range locks, session-local xattrs, and mount-local special files.
type PosixFS struct {
	inofs.BaseFS

	cfg      Config
	orphans  *OrphanTable
	locks    *LockTable
	xattrs   *xattrStore
	specials *specialTable

	handlesMu   sync.RWMutex
	openHandles map[uint64]int
}

var (
	_ inofs.Filesystem  = (*PosixFS)(nil)
	_ inofs.XattrFS     = (*PosixFS)(nil)
	_ inofs.SpecialFS   = (*PosixFS)(nil)
	_ inofs.LockFS      = (*PosixFS)(nil)
	_ inofs.FallocateFS = (*PosixFS)(nil)
	_ inofs.LseekFS     = (*PosixFS)(nil)
	_ inofs.CopyRangeFS = (*PosixFS)(nil)
	_ inofs.DirStreamFS = (*PosixFS)(nil)
)

// New wraps inner with PosixFS.
func New(inner inofs.Filesystem, cfg Config) *PosixFS {
	cfg = cfg.withDefaults()
	return &PosixFS{
		BaseFS:      inofs.BaseFS{Inner: inner},
		cfg:         cfg,
		orphans:     NewOrphanTable(cfg.SpillDir, cfg.SpillThreshold),
		locks:       NewLockTable(),
		xattrs:      newXattrStore(),
		specials:    newSpecialTable(),
		openHandles: make(map[uint64]int),
	}
}

// Orphans exposes the mount's OrphanTable for diagnostics and tests.
func (p *PosixFS) Orphans() *OrphanTable { return p.orphans }

// HeldLockCount reports the total number of currently held POSIX locks.
func (p *PosixFS) HeldLockCount() int { return p.locks.Count() }

// SpecialCount reports the number of mount-local special files.
func (p *PosixFS) SpecialCount() int {
	p.specials.mu.RLock()
	defer p.specials.mu.RUnlock()
	return len(p.specials.byIno)
}

// XattrCount reports the number of inodes holding session-local extended attributes.
func (p *PosixFS) XattrCount() int {
	p.xattrs.mu.RLock()
	defer p.xattrs.mu.RUnlock()
	return len(p.xattrs.attrs)
}

// OpenHandleCount reports the number of currently open handles for ino.
func (p *PosixFS) OpenHandleCount(ino uint64) int {
	p.handlesMu.RLock()
	defer p.handlesMu.RUnlock()
	return p.openHandles[ino]
}

func (p *PosixFS) hasAnyOpenHandles() bool {
	p.handlesMu.RLock()
	defer p.handlesMu.RUnlock()
	return len(p.openHandles) > 0
}

func (p *PosixFS) addOpenHandle(ino uint64) {
	p.handlesMu.Lock()
	p.openHandles[ino]++
	p.handlesMu.Unlock()
}

func (p *PosixFS) releaseOpenHandle(ino uint64) {
	p.handlesMu.Lock()
	c := p.openHandles[ino]
	isLast := c <= 1
	if isLast {
		delete(p.openHandles, ino)
	} else {
		p.openHandles[ino] = c - 1
	}
	if isLast && p.orphans.Contains(ino) {
		p.orphans.Remove(ino)
		p.xattrs.DeleteInode(ino)
	}
	p.handlesMu.Unlock()
}

func (p *PosixFS) detachIfOpen(ctx context.Context, attr inofs.Attr) (bool, error) {
	if attr.Kind != inofs.KindRegular || attr.Nlink > 1 || p.orphans.Contains(attr.Ino) {
		return false, nil
	}
	if p.OpenHandleCount(attr.Ino) == 0 {
		return false, nil
	}
	// Flush buffered writeback data so the snapshot captures all recent writes.
	_ = p.Inner.Flush(ctx, attr.Ino)
	if fresh, err := p.Inner.GetAttr(ctx, attr.Ino); err == nil {
		attr = fresh
	}
	entry, err := p.orphans.PrepareFrom(ctx, p.Inner, attr)
	if err != nil {
		return false, err
	}

	// Re-check handle presence under handlesMu so a concurrent Release cannot
	// leave behind a leaked orphan entry.
	p.handlesMu.RLock()
	stillOpen := p.openHandles[attr.Ino] > 0
	if stillOpen {
		p.orphans.insertPrepared(entry)
	}
	p.handlesMu.RUnlock()
	if !stillOpen {
		entry.close()
		return false, nil
	}
	return true, nil
}

/* Core Filesystem Operations */

func (p *PosixFS) Lookup(ctx context.Context, parent uint64, name string) (inofs.Attr, error) {
	if len(name) > inofs.MaxNameLen {
		return inofs.Attr{}, inofs.ErrNameTooLong
	}
	if IsSpecialIno(parent) {
		return inofs.Attr{}, inofs.ErrNotDir
	}
	if *p.cfg.EnableSpecials {
		if attr, ok := p.specials.lookup(parent, name); ok {
			return attr, nil
		}
	}
	return p.Inner.Lookup(ctx, parent, name)
}

func (p *PosixFS) GetAttr(ctx context.Context, ino uint64) (inofs.Attr, error) {
	if attr, ok := p.orphans.GetAttr(ino); ok {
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
	return p.Inner.GetAttr(ctx, ino)
}

func (p *PosixFS) SetAttr(ctx context.Context, ino uint64, req inofs.SetAttrRequest) (inofs.Attr, error) {
	if attr, ok, err := p.orphans.SetAttr(ino, req); ok {
		return attr, err
	}
	if IsSpecialIno(ino) {
		if !*p.cfg.EnableSpecials {
			return inofs.Attr{}, inofs.ErrNotFound
		}
		attr, ok, err := p.specials.setattr(ino, req)
		if err != nil {
			return inofs.Attr{}, err
		}
		if !ok {
			return inofs.Attr{}, inofs.ErrNotFound
		}
		return attr, nil
	}
	return p.Inner.SetAttr(ctx, ino, req)
}

func (p *PosixFS) ReadDir(ctx context.Context, ino uint64) ([]inofs.DirEntry, error) {
	if IsSpecialIno(ino) {
		return nil, inofs.ErrNotDir
	}
	entries, err := p.Inner.ReadDir(ctx, ino)
	if err != nil {
		return nil, err
	}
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

func (p *PosixFS) ReadLink(ctx context.Context, ino uint64) (string, error) {
	if IsSpecialIno(ino) || p.orphans.Contains(ino) {
		return "", inofs.ErrInvalid
	}
	return p.Inner.ReadLink(ctx, ino)
}

func (p *PosixFS) Create(ctx context.Context, parent uint64, name string, mode uint32, flags uint32) (inofs.Attr, inofs.File, error) {
	if err := inofs.ValidateName(name); err != nil {
		return inofs.Attr{}, nil, err
	}
	if IsSpecialIno(parent) {
		return inofs.Attr{}, nil, inofs.ErrNotDir
	}
	if *p.cfg.EnableSpecials && p.specials.contains(parent, name) {
		return inofs.Attr{}, nil, inofs.ErrExist
	}
	attr, innerFile, err := p.Inner.Create(ctx, parent, name, mode, flags)
	if err != nil {
		return inofs.Attr{}, nil, err
	}
	p.addOpenHandle(attr.Ino)
	return attr, &posixFile{
		fs:       p,
		ino:      attr.Ino,
		inner:    innerFile,
		writable: inofs.IsWriteFlags(flags | uint32(os.O_RDWR)),
	}, nil
}

func (p *PosixFS) Open(ctx context.Context, ino uint64, flags uint32) (inofs.File, error) {
	if p.orphans.Contains(ino) {
		p.addOpenHandle(ino)
		return &posixFile{fs: p, ino: ino, writable: inofs.IsWriteFlags(flags)}, nil
	}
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
	p.addOpenHandle(ino)
	return &posixFile{fs: p, ino: ino, inner: innerFile, writable: inofs.IsWriteFlags(flags)}, nil
}

func (p *PosixFS) Mkdir(ctx context.Context, parent uint64, name string, mode uint32) (inofs.Attr, error) {
	if err := inofs.ValidateName(name); err != nil {
		return inofs.Attr{}, err
	}
	if IsSpecialIno(parent) {
		return inofs.Attr{}, inofs.ErrNotDir
	}
	if *p.cfg.EnableSpecials && p.specials.contains(parent, name) {
		return inofs.Attr{}, inofs.ErrExist
	}
	return p.Inner.Mkdir(ctx, parent, name, mode)
}

func (p *PosixFS) Symlink(ctx context.Context, parent uint64, name, target string) (inofs.Attr, error) {
	if err := inofs.ValidateName(name); err != nil {
		return inofs.Attr{}, err
	}
	if IsSpecialIno(parent) {
		return inofs.Attr{}, inofs.ErrNotDir
	}
	if *p.cfg.EnableSpecials && p.specials.contains(parent, name) {
		return inofs.Attr{}, inofs.ErrExist
	}
	return p.Inner.Symlink(ctx, parent, name, target)
}

func (p *PosixFS) Link(ctx context.Context, ino, newParent uint64, newName string) (inofs.Attr, error) {
	if err := inofs.ValidateName(newName); err != nil {
		return inofs.Attr{}, err
	}
	if IsSpecialIno(newParent) {
		return inofs.Attr{}, inofs.ErrNotDir
	}
	if p.orphans.Contains(ino) {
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
		return p.specials.link(ino, newParent, newName)
	}
	if *p.cfg.EnableSpecials && p.specials.contains(newParent, newName) {
		return inofs.Attr{}, inofs.ErrExist
	}
	return p.Inner.Link(ctx, ino, newParent, newName)
}

func (p *PosixFS) Unlink(ctx context.Context, parent uint64, name string) error {
	if err := inofs.ValidateName(name); err != nil {
		return err
	}
	if IsSpecialIno(parent) {
		return inofs.ErrNotDir
	}
	if *p.cfg.EnableSpecials {
		if ino, removed := p.specials.unlink(parent, name); removed {
			if _, stillExists := p.specials.getattr(ino); !stillExists {
				p.xattrs.DeleteInode(ino)
			}
			return nil
		}
	}

	var detached bool
	var target inofs.Attr
	var hasTarget bool
	if p.hasAnyOpenHandles() {
		if attr, err := p.Inner.Lookup(ctx, parent, name); err == nil {
			target = attr
			hasTarget = true
			detached, err = p.detachIfOpen(ctx, attr)
			if err != nil {
				return err
			}
		}
	}

	if err := p.Inner.Unlink(ctx, parent, name); err != nil {
		if detached {
			p.orphans.Remove(target.Ino)
		}
		return err
	}
	if hasTarget && !detached && target.Nlink <= 1 {
		p.xattrs.DeleteInode(target.Ino)
	}
	return nil
}

func (p *PosixFS) Rmdir(ctx context.Context, parent uint64, name string) error {
	if err := inofs.ValidateName(name); err != nil {
		return err
	}
	if IsSpecialIno(parent) {
		return inofs.ErrNotDir
	}
	if *p.cfg.EnableSpecials && p.specials.contains(parent, name) {
		return inofs.ErrNotDir
	}
	if *p.cfg.EnableSpecials {
		if target, err := p.Inner.Lookup(ctx, parent, name); err == nil && target.Kind == inofs.KindDir {
			if len(p.specials.listDir(target.Ino)) > 0 {
				return inofs.ErrNotEmpty
			}
		}
	}
	return p.Inner.Rmdir(ctx, parent, name)
}

func (p *PosixFS) Rename(ctx context.Context, oldParent uint64, oldName string, newParent uint64, newName string, flags uint32) error {
	if err := inofs.ValidateName(oldName); err != nil {
		return err
	}
	if err := inofs.ValidateName(newName); err != nil {
		return err
	}
	if IsSpecialIno(oldParent) || IsSpecialIno(newParent) {
		return inofs.ErrNotDir
	}

	srcSpecial := *p.cfg.EnableSpecials && p.specials.contains(oldParent, oldName)
	dstSpecial := *p.cfg.EnableSpecials && p.specials.contains(newParent, newName)
	noreplace := flags&inofs.RenameNoReplace != 0
	exchange := flags&inofs.RenameExchange != 0

	if srcSpecial {
		if exchange && !dstSpecial {
			return inofs.ErrNoSys
		}
		if !exchange && !dstSpecial {
			// Replacing a regular backend file with a special node.
			if dstAttr, err := p.Inner.Lookup(ctx, newParent, newName); err == nil {
				if noreplace {
					return inofs.ErrExist
				}
				if dstAttr.Kind == inofs.KindDir {
					return inofs.ErrIsDir
				}
				detached, derr := p.detachIfOpen(ctx, dstAttr)
				if derr != nil {
					return derr
				}
				if uerr := p.Inner.Unlink(ctx, newParent, newName); uerr != nil {
					if detached {
						p.orphans.Remove(dstAttr.Ino)
					}
					return uerr
				}
			} else if !errors.Is(err, inofs.ErrNotFound) {
				return err
			}
		}
		replaced, err := p.specials.rename(oldParent, oldName, newParent, newName, flags)
		if err == nil && replaced != 0 {
			if _, exists := p.specials.getattr(replaced); !exists {
				p.xattrs.DeleteInode(replaced)
			}
		}
		return err
	}

	if dstSpecial {
		if exchange {
			return inofs.ErrNoSys
		}
		if noreplace {
			return inofs.ErrExist
		}
		srcAttr, err := p.Inner.Lookup(ctx, oldParent, oldName)
		if err != nil {
			return err
		}
		if srcAttr.Kind == inofs.KindDir {
			return inofs.ErrNotDir
		}
		if err := p.Inner.Rename(ctx, oldParent, oldName, newParent, newName, flags); err != nil {
			return err
		}
		if ino, removed := p.specials.unlink(newParent, newName); removed {
			if _, exists := p.specials.getattr(ino); !exists {
				p.xattrs.DeleteInode(ino)
			}
		}
		return nil
	}

	// Regular backend rename: detach replaced destination if open and last link.
	var detached bool
	var dstAttr inofs.Attr
	var hasDst bool
	if !exchange && !noreplace && p.hasAnyOpenHandles() {
		if dst, err := p.Inner.Lookup(ctx, newParent, newName); err == nil {
			// Only snapshot if source is not the same inode (hardlink same-inode rename is a no-op).
			src, serr := p.Inner.Lookup(ctx, oldParent, oldName)
			if serr == nil && src.Ino != dst.Ino && dst.Kind == inofs.KindRegular {
				dstAttr = dst
				hasDst = true
				detached, err = p.detachIfOpen(ctx, dst)
				if err != nil {
					return err
				}
			}
		}
	}

	if err := p.Inner.Rename(ctx, oldParent, oldName, newParent, newName, flags); err != nil {
		if detached {
			p.orphans.Remove(dstAttr.Ino)
		}
		return err
	}
	if hasDst && !detached && dstAttr.Nlink <= 1 {
		p.xattrs.DeleteInode(dstAttr.Ino)
	}
	return nil
}

func (p *PosixFS) ReadAt(ctx context.Context, ino uint64, off int64, dst []byte) (int, error) {
	if n, ok, err := p.orphans.ReadAt(ino, off, dst); ok {
		return n, err
	}
	if IsSpecialIno(ino) {
		return 0, inofs.ErrInvalid
	}
	return p.Inner.ReadAt(ctx, ino, off, dst)
}

func (p *PosixFS) WriteAt(ctx context.Context, ino uint64, off int64, data []byte) (int, error) {
	if n, ok, err := p.orphans.WriteAt(ino, off, data); ok {
		return n, err
	}
	if IsSpecialIno(ino) {
		return 0, inofs.ErrInvalid
	}
	return p.Inner.WriteAt(ctx, ino, off, data)
}

func (p *PosixFS) Flush(ctx context.Context, ino uint64) error {
	if p.orphans.Contains(ino) || IsSpecialIno(ino) {
		return nil
	}
	return p.Inner.Flush(ctx, ino)
}

func (p *PosixFS) Fsync(ctx context.Context, ino uint64, dataSync bool) error {
	if p.orphans.Contains(ino) || IsSpecialIno(ino) {
		return nil
	}
	return p.Inner.Fsync(ctx, ino, dataSync)
}

// FsyncDir delegates strictly to Inner.FsyncDir without triggering a global Drain.
func (p *PosixFS) FsyncDir(ctx context.Context, ino uint64) error {
	if IsSpecialIno(ino) {
		return inofs.ErrNotDir
	}
	return p.Inner.FsyncDir(ctx, ino)
}

func (p *PosixFS) Stop(ctx context.Context) error {
	p.orphans.CloseAll()
	return p.Inner.Stop(ctx)
}

/* Optional POSIX Capability Interfaces */

func (p *PosixFS) Mknod(ctx context.Context, parent uint64, name string, mode uint32, rdev uint32) (inofs.Attr, error) {
	if err := inofs.ValidateName(name); err != nil {
		return inofs.Attr{}, err
	}
	if IsSpecialIno(parent) {
		return inofs.Attr{}, inofs.ErrNotDir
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
	return p.specials.insert(parent, name, kind, mode&0o7777, *p.cfg.DefaultUID, *p.cfg.DefaultGID, rdev)
}

func (p *PosixFS) GetXattr(ctx context.Context, ino uint64, name string) ([]byte, error) {
	if _, err := p.GetAttr(ctx, ino); err != nil {
		return nil, err
	}
	return p.xattrs.Get(ino, name)
}

func (p *PosixFS) SetXattr(ctx context.Context, ino uint64, name string, value []byte, flags uint32) error {
	if _, err := p.GetAttr(ctx, ino); err != nil {
		return err
	}
	return p.xattrs.Set(ino, name, value, flags)
}

func (p *PosixFS) ListXattr(ctx context.Context, ino uint64) ([]string, error) {
	if _, err := p.GetAttr(ctx, ino); err != nil {
		return nil, err
	}
	return p.xattrs.List(ino), nil
}

func (p *PosixFS) RemoveXattr(ctx context.Context, ino uint64, name string) error {
	if _, err := p.GetAttr(ctx, ino); err != nil {
		return err
	}
	return p.xattrs.Remove(ino, name)
}

func (p *PosixFS) GetLk(ctx context.Context, ino uint64, lk inofs.FileLock) (inofs.FileLock, bool, error) {
	return p.locks.GetLk(ctx, ino, lk)
}

func (p *PosixFS) SetLk(ctx context.Context, ino uint64, lk inofs.FileLock, blocking bool) error {
	return p.locks.SetLk(ctx, ino, lk, blocking)
}

func (p *PosixFS) Fallocate(ctx context.Context, ino uint64, off, length int64, mode uint32) error {
	if ok, err := p.orphans.Fallocate(ino, off, length, mode); ok {
		return err
	}
	if IsSpecialIno(ino) {
		return inofs.ErrInvalid
	}
	return inofs.ForwardFallocate(ctx, p.Inner, ino, off, length, mode)
}

/* Orphan-Aware File Handle */

type posixFile struct {
	fs       *PosixFS
	ino      uint64
	inner    inofs.File
	writable bool
	released atomic.Bool
}

func (f *posixFile) Ino() uint64 { return f.ino }

func (f *posixFile) ReadAt(ctx context.Context, off int64, dst []byte) (int, error) {
	if n, ok, err := f.fs.orphans.ReadAt(f.ino, off, dst); ok {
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
	if n, ok, err := f.fs.orphans.WriteAt(f.ino, off, data); ok {
		return n, err
	}
	if f.inner == nil {
		return 0, inofs.ErrNotFound
	}
	return f.inner.WriteAt(ctx, off, data)
}

func (f *posixFile) Flush(ctx context.Context) error {
	if f.fs.orphans.Contains(f.ino) {
		return nil
	}
	if f.inner == nil {
		return nil
	}
	return f.inner.Flush(ctx)
}

func (f *posixFile) Fsync(ctx context.Context, dataSync bool) error {
	if f.fs.orphans.Contains(f.ino) {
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
	wasOrphan := f.fs.orphans.Contains(f.ino)
	f.fs.releaseOpenHandle(f.ino)
	if f.inner != nil {
		err := f.inner.Release(ctx)
		if !wasOrphan {
			return err
		}
	}
	return nil
}

// BackingFD forwards zero-copy splice FD access to the underlying open file
// when this handle has not transitioned into an in-memory/spilled orphan.
func (f *posixFile) BackingFD() (uintptr, bool) {
	if f.released.Load() || f.inner == nil || f.fs.orphans.Contains(f.ino) {
		return 0, false
	}
	fdp, ok := f.inner.(inofs.BackingFDProvider)
	if !ok {
		return 0, false
	}
	return fdp.BackingFD()
}

type posixPlainFS struct {
	inofs.Filesystem
}

func (p *PosixFS) Lseek(ctx context.Context, ino uint64, offset int64, whence int) (int64, error) {
	if offset < 0 || (whence != inofs.SeekData && whence != inofs.SeekHole) {
		return 0, inofs.ErrInvalid
	}
	if IsSpecialIno(ino) {
		return 0, inofs.ErrInvalid
	}
	if p.orphans.Contains(ino) {
		attr, err := p.GetAttr(ctx, ino)
		if err != nil {
			return 0, err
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

func (p *PosixFS) CopyFileRange(ctx context.Context, srcIno uint64, srcOff int64, dstIno uint64, dstOff int64, length int64) (int64, error) {
	if srcOff < 0 || dstOff < 0 || length < 0 {
		return 0, inofs.ErrInvalid
	}
	if length == 0 {
		return 0, nil
	}
	if IsSpecialIno(srcIno) || IsSpecialIno(dstIno) {
		return 0, inofs.ErrInvalid
	}
	if p.orphans.Contains(srcIno) || p.orphans.Contains(dstIno) {
		return inofs.ForwardCopyFileRange(ctx, posixPlainFS{p}, srcIno, srcOff, dstIno, dstOff, length)
	}
	return inofs.ForwardCopyFileRange(ctx, p.Inner, srcIno, srcOff, dstIno, dstOff, length)
}

func (p *PosixFS) ReadDirPage(ctx context.Context, ino uint64, cursor string, limit int) (inofs.DirPage, error) {
	if IsSpecialIno(ino) {
		return inofs.DirPage{}, inofs.ErrNotDir
	}
	if (!*p.cfg.EnableSpecials || len(p.specials.listDir(ino)) == 0) && p.Inner != nil {
		if ds, ok := p.Inner.(inofs.DirStreamFS); ok {
			return ds.ReadDirPage(ctx, ino, cursor, limit)
		}
	}
	entries, err := p.ReadDir(ctx, ino)
	if err != nil {
		return inofs.DirPage{}, err
	}
	return inofs.PaginateDirEntries(entries, cursor, limit)
}
