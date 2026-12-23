//go:build windows

package remote

import "golang.org/x/sys/windows"

// hostDiskFreeRatio returns the caller-available free-space ratio on the
// volume containing dir, or (0, false) if GetDiskFreeSpaceEx fails or reports
// zero total bytes.
func hostDiskFreeRatio(dir string) (float64, bool) {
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
