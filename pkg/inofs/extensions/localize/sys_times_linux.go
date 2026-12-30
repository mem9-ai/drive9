//go:build linux

package localize

import (
	"errors"
	"os"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/mem9-ai/drive9/pkg/inofs"
)

func statTimes(st *syscall.Stat_t) (atime, mtime, ctime time.Time) {
	return time.Unix(int64(st.Atim.Sec), int64(st.Atim.Nsec)),
		time.Unix(int64(st.Mtim.Sec), int64(st.Mtim.Nsec)),
		time.Unix(int64(st.Ctim.Sec), int64(st.Ctim.Nsec))
}

func fallocateLocal(f *os.File, off, length int64, mode uint32) error {
	if length == 0 {
		return nil
	}
	err := unix.Fallocate(int(f.Fd()), mode, off, length)
	if err == nil {
		return nil
	}
	if errors.Is(err, unix.EOPNOTSUPP) || errors.Is(err, unix.ENOSYS) {
		return emulateFallocateFile(f, off, length, mode)
	}
	return mapOSError(err)
}

func emulateFallocateFile(f *os.File, off, length int64, mode uint32) error {
	info, err := f.Stat()
	if err != nil {
		return mapOSError(err)
	}
	if info.IsDir() {
		return inofs.ErrIsDir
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
