//go:build !windows

package writeback

import "syscall"

// hasSyncOpenFlag reports whether open flags include O_SYNC or O_DSYNC.
func hasSyncOpenFlag(flags uint32) bool {
	return flags&uint32(syscall.O_SYNC|syscall.O_DSYNC) != 0
}
