//go:build windows

package writeback

import (
	"math"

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
