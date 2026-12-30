//go:build windows

// Package diskutil provides shared host filesystem free-space helpers for
// inofs extensions (cache, remote, writeback, localize).
package diskutil

import (
	"math"

	"golang.org/x/sys/windows"
)

// FreeRatio returns the caller-available free-space ratio on the volume
// containing dir, or (0, false) if GetDiskFreeSpaceEx fails or reports zero
// total bytes.
func FreeRatio(dir string) (float64, bool) {
	pathPtr, err := windows.UTF16PtrFromString(dir)
	if err != nil {
		return 0, false
	}
	var freeBytesAvail, totalBytes, totalFreeBytes uint64
	if err := windows.GetDiskFreeSpaceEx(pathPtr, &freeBytesAvail, &totalBytes, &totalFreeBytes); err != nil || totalBytes == 0 {
		return 0, false
	}
	ratio := float64(freeBytesAvail) / float64(totalBytes)
	if ratio > 1 {
		return 1, true
	}
	return ratio, true
}

// SpaceStats returns caller-available and total bytes on the volume containing dir.
func SpaceStats(dir string) (availBytes, totalBytes int64, err error) {
	pathPtr, err := windows.UTF16PtrFromString(dir)
	if err != nil {
		return 0, 0, err
	}
	var freeBytesAvail, total, totalFree uint64
	if err := windows.GetDiskFreeSpaceEx(pathPtr, &freeBytesAvail, &total, &totalFree); err != nil {
		return 0, 0, err
	}
	return clampUint64Int64(freeBytesAvail), clampUint64Int64(total), nil
}

func clampUint64Int64(v uint64) int64 {
	if v > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(v)
}
