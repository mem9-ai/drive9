//go:build linux

package adapter

import "syscall"

// directOpenFlag holds the Linux architecture-specific O_DIRECT open flag.
const directOpenFlag uint32 = syscall.O_DIRECT

// hasSyncWriteFlag reports whether open or FUSE write flags request a
// synchronous durability barrier (O_SYNC or O_DSYNC).
func hasSyncWriteFlag(flags uint32) bool {
	return flags&uint32(syscall.O_SYNC|syscall.O_DSYNC) != 0
}

// hasFullSyncFlag reports whether flags include full O_SYNC (as opposed to
// O_DSYNC alone, which on Linux is a subset bit of O_SYNC).
func hasFullSyncFlag(flags uint32) bool {
	return flags&uint32(syscall.O_SYNC) == uint32(syscall.O_SYNC)
}
