package inofs

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"syscall"
)

/* POSIX Sentinel Errors */

var (
	ErrNotFound         = errors.New("inofs: not found")
	ErrExist            = errors.New("inofs: already exists")
	ErrNotDir           = errors.New("inofs: not a directory")
	ErrIsDir            = errors.New("inofs: is a directory")
	ErrNotEmpty         = errors.New("inofs: directory not empty")
	ErrPermission       = errors.New("inofs: operation not permitted")
	ErrAccess           = errors.New("inofs: permission denied")
	ErrInvalid          = errors.New("inofs: invalid argument")
	ErrNameTooLong      = errors.New("inofs: file name too long")
	ErrNoSys            = errors.New("inofs: function not implemented")
	ErrNotSup           = errors.New("inofs: operation not supported")
	ErrReadOnly         = errors.New("inofs: read-only filesystem")
	ErrNoSpace          = errors.New("inofs: no space left on device")
	ErrNoMem            = errors.New("inofs: out of memory")
	ErrStale            = errors.New("inofs: stale file handle")
	ErrAgain            = errors.New("inofs: resource temporarily unavailable")
	ErrRange            = errors.New("inofs: result too large")
	ErrTooBig           = errors.New("inofs: file too large")
	ErrConflictRevision    = errors.New("inofs: revision conflict")
	ErrIdempotencyConflict = errors.New("inofs: idempotency conflict")
	ErrLayoutConflict      = errors.New("inofs: content layout conflict")
	ErrNoAttr           = errors.New("inofs: attribute not found")
	ErrDeadlock         = errors.New("inofs: resource deadlock avoided")
	ErrCrossDev         = errors.New("inofs: cross-device link")
	ErrBusy             = errors.New("inofs: device or resource busy")
	ErrNXIO             = errors.New("inofs: no such device or address")
)

// ErrLocalCanceled distinguishes a canceled client request from a server
// cancellation when both carry ECANCELED.
var ErrLocalCanceled = fmt.Errorf("inofs: local request: %w", context.Canceled)

// ToErrno maps an inofs or context error into a POSIX syscall.Errno.
func ToErrno(err error) syscall.Errno {
	if err == nil {
		return 0
	}
	var errno syscall.Errno
	if errors.As(err, &errno) {
		return errno
	}
	switch {
	case errors.Is(err, context.Canceled):
		return syscall.EINTR
	case errors.Is(err, context.DeadlineExceeded):
		return syscall.ETIMEDOUT
	case errors.Is(err, ErrNotFound):
		return syscall.ENOENT
	case errors.Is(err, ErrExist):
		return syscall.EEXIST
	case errors.Is(err, ErrNotDir):
		return syscall.ENOTDIR
	case errors.Is(err, ErrIsDir):
		return syscall.EISDIR
	case errors.Is(err, ErrNotEmpty):
		return syscall.ENOTEMPTY
	case errors.Is(err, ErrPermission):
		return syscall.EPERM
	case errors.Is(err, ErrAccess):
		return syscall.EACCES
	case errors.Is(err, ErrInvalid):
		return syscall.EINVAL
	case errors.Is(err, ErrNameTooLong):
		return syscall.ENAMETOOLONG
	case errors.Is(err, ErrNoSys):
		return syscall.ENOSYS
	case errors.Is(err, ErrNotSup):
		return syscall.EOPNOTSUPP
	case errors.Is(err, ErrReadOnly):
		return syscall.EROFS
	case errors.Is(err, ErrNoSpace):
		return syscall.ENOSPC
	case errors.Is(err, ErrNoMem):
		return syscall.ENOMEM
	case errors.Is(err, ErrStale):
		return syscall.ESTALE
	case errors.Is(err, ErrAgain):
		return syscall.EAGAIN
	case errors.Is(err, ErrRange):
		return syscall.ERANGE
	case errors.Is(err, ErrTooBig):
		return syscall.EFBIG
	case errors.Is(err, ErrConflictRevision):
		return syscall.EAGAIN
	case errors.Is(err, ErrIdempotencyConflict):
		return syscall.EINVAL
	case errors.Is(err, ErrLayoutConflict):
		return syscall.EAGAIN
	case errors.Is(err, ErrNoAttr):
		return syscall.ENODATA
	case errors.Is(err, ErrDeadlock):
		return syscall.EDEADLK
	case errors.Is(err, ErrCrossDev):
		return syscall.EXDEV
	case errors.Is(err, ErrBusy):
		return syscall.EBUSY
	case errors.Is(err, ErrNXIO):
		return syscall.ENXIO
	default:
		return syscall.EIO
	}
}

// ValidateName checks that name is a valid single POSIX directory entry name.
func ValidateName(name string) error {
	if name == "" || name == "." || name == ".." ||
		strings.ContainsRune(name, '/') || strings.ContainsRune(name, 0) {
		return ErrInvalid
	}
	if len(name) > MaxNameLen {
		return ErrNameTooLong
	}
	return nil
}
