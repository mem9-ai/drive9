//go:build !windows

package remote

import "syscall"

// hostDiskFreeRatio returns the caller-available free-space ratio on the
// filesystem containing dir, or (0, false) if statfs fails or reports zero
// total blocks.
func hostDiskFreeRatio(dir string) (float64, bool) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(dir, &st); err != nil || st.Blocks == 0 {
		return 0, false
	}
	ratio := float64(st.Bavail) / float64(st.Blocks)
	if ratio < 0 {
		return 0, true
	}
	if ratio > 1 {
		return 1, true
	}
	return ratio, true
}
