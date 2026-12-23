//go:build !windows

package localize

import (
	"context"
	"errors"
	iofs "io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* Unix Host Identity, Stat, StatFS, Mknod, and Error Mapping */

type fileIdentity struct {
	dev uint64
	ino uint64
}

func hostFileIdentity(info iofs.FileInfo) (fileIdentity, bool) {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return fileIdentity{}, false
	}
	return fileIdentity{dev: uint64(st.Dev), ino: uint64(st.Ino)}, true
}

func linkedFileIdentity(info iofs.FileInfo) (fileIdentity, bool) {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok || st.Nlink <= 1 {
		return fileIdentity{}, false
	}
	return fileIdentity{dev: uint64(st.Dev), ino: uint64(st.Ino)}, true
}

func fileReservationKey(info iofs.FileInfo) (string, bool) {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return "", false
	}
	return "ino:" + strconv.FormatUint(uint64(st.Dev), 10) + ":" + strconv.FormatUint(uint64(st.Ino), 10), true
}

func backingLinkCount(info iofs.FileInfo) uint64 {
	if st, ok := info.Sys().(*syscall.Stat_t); ok && st.Nlink > 0 {
		return uint64(st.Nlink)
	}
	return 1
}

func statfsCapacity(root string) (int64, int64, error) {
	var stat unix.Statfs_t
	if err := unix.Statfs(root, &stat); err != nil {
		return 0, 0, err
	}
	total := int64(stat.Blocks) * int64(stat.Bsize)
	free := int64(stat.Bavail) * int64(stat.Bsize)
	return total, free, nil
}

func fillLocalAttr(attr *inofs.Attr, info iofs.FileInfo, defaultUID, defaultGID *uint32) {
	attr.Blocks = inofs.CalcBlocks(info.Size())
	attr.Nlink = 1
	if info.IsDir() {
		attr.Nlink = 2
	}
	attr.Mtime = info.ModTime()
	attr.Atime = info.ModTime()
	attr.Ctime = info.ModTime()
	if defaultUID != nil {
		attr.UID = *defaultUID
	}
	if defaultGID != nil {
		attr.GID = *defaultGID
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return
	}
	attr.Blocks = int64(st.Blocks)
	attr.Nlink = uint32(st.Nlink)
	attr.UID = st.Uid
	attr.GID = st.Gid
	attr.HasOwner = true
	attr.Rdev = uint32(st.Rdev)
	atime, mtime, ctime := statTimes(st)
	attr.Atime = atime
	attr.Mtime = mtime
	attr.Ctime = ctime
}

func mknodLocal(abs string, kind inofs.NodeKind, mode uint32, rdev uint32) error {
	perm := mode & 0o7777
	switch kind {
	case inofs.KindFifo:
		return unix.Mkfifo(abs, perm)
	case inofs.KindCharDevice, inofs.KindBlockDevice, inofs.KindSocket:
		return unix.Mknod(abs, kind.SIFMT()|perm, int(rdev))
	default:
		return inofs.ErrInvalid
	}
}

func futimesLocal(f *os.File, atime, mtime time.Time) error {
	tv := []unix.Timeval{
		unix.NsecToTimeval(atime.UnixNano()),
		unix.NsecToTimeval(mtime.UnixNano()),
	}
	return unix.Futimes(int(f.Fd()), tv)
}

func lseekLocal(f *os.File, offset int64, whence int) (int64, error) {
	if offset < 0 {
		return 0, inofs.ErrInvalid
	}
	var hostWhence int
	switch whence {
	case inofs.SeekData:
		hostWhence = unix.SEEK_DATA
	case inofs.SeekHole:
		hostWhence = unix.SEEK_HOLE
	default:
		return 0, inofs.ErrInvalid
	}
	info, err := f.Stat()
	if err != nil {
		return 0, mapOSError(err)
	}
	if info.IsDir() {
		return 0, inofs.ErrIsDir
	}
	pos, err := unix.Seek(int(f.Fd()), offset, hostWhence)
	if err == nil {
		return pos, nil
	}
	if errors.Is(err, unix.ENXIO) {
		return 0, inofs.ErrNXIO
	}
	if errors.Is(err, unix.EINVAL) || errors.Is(err, unix.EOPNOTSUPP) || errors.Is(err, unix.ENOSYS) {
		if offset >= info.Size() {
			return 0, inofs.ErrNXIO
		}
		if whence == inofs.SeekData {
			return offset, nil
		}
		return info.Size(), nil
	}
	return 0, mapOSError(err)
}

// pruneBackingDirs recursively removes empty, remote-classified scaffolding
// directories under viewPath in ov using symlink-safe directory-relative fds.
// If any local-classified or transient entry exists under viewPath, it returns
// inofs.ErrNotEmpty.
func (l *LocalizeFS) pruneBackingDirs(ctx context.Context, viewPath string) error {
	if l.overlay == nil {
		return nil
	}
	abs, err := l.overlay.abs(viewPath)
	if err != nil {
		return mapOSError(err)
	}
	rel, err := filepath.Rel(l.overlay.root, abs)
	if err != nil {
		return mapOSError(err)
	}
	if rel == "." || rel == "" {
		return nil
	}
	const flags = unix.O_RDONLY | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC
	fd, err := unix.Open(l.overlay.root, flags, 0)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return mapOSError(err)
	}
	dir := os.NewFile(uintptr(fd), l.overlay.root)
	defer func() { _ = dir.Close() }()
	for _, name := range strings.Split(rel, string(os.PathSeparator)) {
		childFD, oerr := unix.Openat(int(dir.Fd()), name, flags, 0)
		if os.IsNotExist(oerr) {
			return nil
		}
		if oerr != nil {
			return mapOSError(oerr)
		}
		_ = dir.Close()
		dir = os.NewFile(uintptr(childFD), filepath.Join(dir.Name(), name))
	}
	var prune func(parent *os.File, parentPath string) error
	prune = func(parent *os.File, parentPath string) error {
		names, rerr := parent.Readdirnames(-1)
		if rerr != nil {
			return mapOSError(rerr)
		}
		for _, name := range names {
			childPath := joinDir(parentPath, name)
			if l.classifiesLocal(ctx, childPath, true) || l.transientFor(childPath, true) != nil {
				return inofs.ErrNotEmpty
			}
			childFD, oerr := unix.Openat(int(parent.Fd()), name, flags, 0)
			if os.IsNotExist(oerr) {
				continue
			}
			if errors.Is(oerr, unix.ENOTDIR) || errors.Is(oerr, unix.ELOOP) {
				return inofs.ErrNotEmpty
			}
			if oerr != nil {
				return mapOSError(oerr)
			}
			child := os.NewFile(uintptr(childFD), filepath.Join(parent.Name(), name))
			perr := prune(child, childPath)
			_ = child.Close()
			if perr != nil {
				return perr
			}
			if uerr := unix.Unlinkat(int(parent.Fd()), name, unix.AT_REMOVEDIR); uerr != nil && !os.IsNotExist(uerr) {
				return mapOSError(uerr)
			}
		}
		return nil
	}
	return prune(dir, viewPath)
}

func mapOSError(err error) error {
	if err == nil {
		return nil
	}
	if isInofsSentinel(err) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	switch {
	case errors.Is(err, os.ErrNotExist), errors.Is(err, syscall.ENOENT):
		return inofs.ErrNotFound
	case errors.Is(err, os.ErrExist), errors.Is(err, syscall.EEXIST):
		return inofs.ErrExist
	case errors.Is(err, syscall.ENOSPC):
		return inofs.ErrNoSpace
	case errors.Is(err, syscall.ENOTDIR):
		return inofs.ErrNotDir
	case errors.Is(err, syscall.EISDIR):
		return inofs.ErrIsDir
	case errors.Is(err, syscall.ENOTEMPTY):
		return inofs.ErrNotEmpty
	case errors.Is(err, syscall.EPERM):
		return inofs.ErrPermission
	case errors.Is(err, os.ErrPermission), errors.Is(err, syscall.EACCES):
		return inofs.ErrAccess
	case errors.Is(err, syscall.EINVAL):
		return inofs.ErrInvalid
	case errors.Is(err, syscall.ENAMETOOLONG):
		return inofs.ErrNameTooLong
	case errors.Is(err, syscall.ENOSYS):
		return inofs.ErrNoSys
	case errors.Is(err, syscall.ENOTSUP), errors.Is(err, syscall.EOPNOTSUPP):
		return inofs.ErrNotSup
	case errors.Is(err, syscall.EROFS):
		return inofs.ErrReadOnly
	case errors.Is(err, syscall.EXDEV):
		return inofs.ErrCrossDev
	case errors.Is(err, syscall.EBUSY):
		return inofs.ErrBusy
	case errors.Is(err, syscall.EFBIG):
		return inofs.ErrTooBig
	case errors.Is(err, syscall.EAGAIN):
		return inofs.ErrAgain
	case errors.Is(err, syscall.ENXIO):
		return inofs.ErrNXIO
	default:
		return err
	}
}
