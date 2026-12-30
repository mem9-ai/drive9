//go:build unix

// Package diskutil provides shared host filesystem free-space helpers for
// inofs extensions (cache, remote, writeback, localize).
package diskutil

import (
	"math"

	"golang.org/x/sys/unix"
)

// FreeRatio returns the caller-available free-space ratio on the filesystem
// containing dir, or (0, false) if statfs fails or reports zero total blocks.
func FreeRatio(dir string) (float64, bool) {
	var st unix.Statfs_t
	if err := unix.Statfs(dir, &st); err != nil || st.Blocks == 0 {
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

// SpaceStats returns caller-available and total bytes on the filesystem
// containing dir.
func SpaceStats(dir string) (availBytes, totalBytes int64, err error) {
	var st unix.Statfs_t
	if err := unix.Statfs(dir, &st); err != nil {
		return 0, 0, err
	}
	bsize := int64(st.Bsize)
	if bsize <= 0 {
		return 0, 0, nil
	}
	ubsize := uint64(bsize)
	return mulClampInt64(uint64(st.Bavail), ubsize), mulClampInt64(uint64(st.Blocks), ubsize), nil
}

func mulClampInt64(a, b uint64) int64 {
	if a == 0 || b == 0 {
		return 0
	}
	if a > math.MaxInt64/b {
		return math.MaxInt64
	}
	return int64(a * b)
}
