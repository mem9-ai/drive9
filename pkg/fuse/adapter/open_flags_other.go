//go:build !linux

package adapter

// directOpenFlag is 0 outside Linux because O_DIRECT is not passed as an open(2)
// flag on macOS/other targets.
const directOpenFlag uint32 = 0

func hasSyncWriteFlag(uint32) bool { return false }

func hasFullSyncFlag(uint32) bool { return false }
