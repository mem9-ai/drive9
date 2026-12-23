//go:build unix

package writeback

import (
	"math"
	"os"

	"golang.org/x/sys/unix"
)

/* Unix Disk Free-Space and Directory Sync Helpers */

func diskSpaceStats(dir string) (availBytes, totalBytes int64, err error) {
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

func syncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := f.Sync()
	closeErr := f.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}
