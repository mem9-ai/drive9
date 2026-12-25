//go:build darwin || freebsd || netbsd || openbsd

package localize

import (
	"os"
	"syscall"
	"time"

	"github.com/mem9-ai/drive9/pkg/inofs"
)

func statTimes(st *syscall.Stat_t) (atime, mtime, ctime time.Time) {
	return time.Unix(int64(st.Atimespec.Sec), int64(st.Atimespec.Nsec)),
		time.Unix(int64(st.Mtimespec.Sec), int64(st.Mtimespec.Nsec)),
		time.Unix(int64(st.Ctimespec.Sec), int64(st.Ctimespec.Nsec))
}

func fallocateLocal(f *os.File, off, length int64, mode uint32) error {
	return emulateFallocateFile(f, off, length, mode)
}

func emulateFallocateFile(f *os.File, off, length int64, mode uint32) error {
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
