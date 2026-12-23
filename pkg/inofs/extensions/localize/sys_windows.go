//go:build windows

package localize

import (
	"context"
	"errors"
	iofs "io/fs"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"golang.org/x/sys/windows"

	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* Windows Host Identity, Stat, StatFS, Mknod, and Error Mapping */

type fileIdentity struct{}

func hostFileIdentity(iofs.FileInfo) (fileIdentity, bool) {
	return fileIdentity{}, false
}

func linkedFileIdentity(iofs.FileInfo) (fileIdentity, bool) {
	return fileIdentity{}, false
}

func fileReservationKey(iofs.FileInfo) (string, bool) {
	return "", false
}

func backingLinkCount(iofs.FileInfo) uint64 {
	return 1
}

func statfsCapacity(root string) (int64, int64, error) {
	ptr, err := windows.UTF16PtrFromString(root)
	if err != nil {
		return 0, 0, err
	}
	var freeAvail, totalBytes, totalFree uint64
	if err := windows.GetDiskFreeSpaceEx(ptr, &freeAvail, &totalBytes, &totalFree); err != nil {
		return 0, 0, err
	}
	return int64(totalBytes), int64(freeAvail), nil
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
}

func mknodLocal(string, inofs.NodeKind, uint32, uint32) error {
	return inofs.ErrNoSys
}

func futimesLocal(*os.File, time.Time, time.Time) error {
	return nil
}

func lseekLocal(f *os.File, offset int64, whence int) (int64, error) {
	if offset < 0 || (whence != inofs.SeekData && whence != inofs.SeekHole) {
		return 0, inofs.ErrInvalid
	}
	info, err := f.Stat()
	if err != nil {
		return 0, mapOSError(err)
	}
	if info.IsDir() {
		return 0, inofs.ErrIsDir
	}
	if offset >= info.Size() {
		return 0, inofs.ErrNXIO
	}
	if whence == inofs.SeekData {
		return offset, nil
	}
	return info.Size(), nil
}

func fallocateLocal(f *os.File, off, length int64, mode uint32) error {
	info, err := f.Stat()
	if err != nil {
		return mapOSError(err)
	}
	if info.IsDir() {
		return inofs.ErrIsDir
	}
	if length == 0 {
		return nil
	}
	if mode&inofs.FallocPunchHole != 0 {
		if mode&inofs.FallocKeepSize == 0 {
			return inofs.ErrInvalid
		}
		end := off + length
		if end > info.Size() {
			end = info.Size()
		}
		if off < end {
			zeros := make([]byte, 64*1024)
			for pos := off; pos < end; {
				step := end - pos
				if step > int64(len(zeros)) {
					step = int64(len(zeros))
				}
				if _, werr := f.WriteAt(zeros[:step], pos); werr != nil {
					return mapOSError(werr)
				}
				pos += step
			}
		}
		return nil
	}
	if mode&inofs.FallocZeroRange != 0 {
		end := off + length
		zeroEnd := min(end, info.Size())
		if off < zeroEnd {
			zeros := make([]byte, 64*1024)
			for pos := off; pos < zeroEnd; {
				step := min(zeroEnd-pos, int64(len(zeros)))
				if _, werr := f.WriteAt(zeros[:step], pos); werr != nil {
					return mapOSError(werr)
				}
				pos += step
			}
		}
		if mode&inofs.FallocKeepSize == 0 && end > info.Size() {
			return mapOSError(f.Truncate(end))
		}
		return nil
	}
	end := off + length
	if mode&inofs.FallocKeepSize == 0 && end > info.Size() {
		return mapOSError(f.Truncate(end))
	}
	return nil
}

func (l *LocalizeFS) pruneBackingDirs(ctx context.Context, viewPath string) error {
	if l.overlay == nil {
		return nil
	}
	abs, err := l.overlay.abs(viewPath)
	if err != nil {
		return mapOSError(err)
	}
	var prune func(dirAbs, dirView string) error
	prune = func(dirAbs, dirView string) error {
		entries, rerr := os.ReadDir(dirAbs)
		if os.IsNotExist(rerr) {
			return nil
		}
		if rerr != nil {
			return mapOSError(rerr)
		}
		for _, e := range entries {
			childView := joinDir(dirView, e.Name())
			if l.classifiesLocal(ctx, childView, true) || l.transientFor(childView, true) != nil {
				return inofs.ErrNotEmpty
			}
			if !e.IsDir() {
				return inofs.ErrNotEmpty
			}
			childAbs := filepath.Join(dirAbs, e.Name())
			if perr := prune(childAbs, childView); perr != nil {
				return perr
			}
			if uerr := os.Remove(childAbs); uerr != nil && !os.IsNotExist(uerr) {
				return mapOSError(uerr)
			}
		}
		return nil
	}
	return prune(abs, viewPath)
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
	case errors.Is(err, syscall.ENOSPC), errors.Is(err, windows.ERROR_DISK_FULL):
		return inofs.ErrNoSpace
	case errors.Is(err, syscall.ENOTDIR):
		return inofs.ErrNotDir
	case errors.Is(err, syscall.EISDIR):
		return inofs.ErrIsDir
	case errors.Is(err, windows.ERROR_DIR_NOT_EMPTY):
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
	case errors.Is(err, syscall.EROFS):
		return inofs.ErrReadOnly
	case errors.Is(err, syscall.EXDEV):
		return inofs.ErrCrossDev
	case errors.Is(err, syscall.EBUSY):
		return inofs.ErrBusy
	default:
		return err
	}
}
