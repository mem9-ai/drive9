//go:build windows

package writeback

import (
	"errors"
	"math"
	"os"

	"golang.org/x/sys/windows"
)

/* Windows Disk Free-Space and Directory Sync Helpers */

func diskSpaceStats(dir string) (availBytes, totalBytes int64, err error) {
	pathPtr, err := windows.UTF16PtrFromString(dir)
	if err != nil {
		return 0, 0, err
	}
	var freeAvail, total, totalFree uint64
	if err := windows.GetDiskFreeSpaceEx(pathPtr, &freeAvail, &total, &totalFree); err != nil {
		return 0, 0, err
	}
	return clampUint64ToInt64(freeAvail), clampUint64ToInt64(total), nil
}

func clampUint64ToInt64(v uint64) int64 {
	if v > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(v)
}

func syncDir(string) error {
	// Windows does not support fsync on directory handles.
	return nil
}

// syncExistingFile fsyncs an existing file on Windows (FlushFileBuffers
// requires GENERIC_WRITE access), returning (false, nil) if it no longer exists.
func syncExistingFile(path string) (bool, error) {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	syncErr := f.Sync()
	closeErr := f.Close()
	if syncErr != nil {
		if errors.Is(syncErr, os.ErrNotExist) {
			return false, nil
		}
		return false, syncErr
	}
	return true, closeErr
}
