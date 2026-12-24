package inofs

/* Virtual Inode Address-Space Partition Table
 *
 * All layers in a composed inofs stack share one 64-bit FUSE inode namespace.
 * Defining every non-overlapping partition here guarantees that no two layers
 * ever allocate colliding inode numbers:
 *
 *   [1]               RootIno (fixed root directory)
 *   [2, 1<<58)        Remote backend inodes (RemoteInoMin .. RemoteInoMax)
 *   [1<<58, 1<<59)    Git virtual workspace inodes (GitInoBase .. GitInoEnd)
 *   [1<<59, 1<<60)    Localize overlay inodes (LocalInoBase .. LocalInoEnd)
 *   [1<<60, 1<<61)    POSIX mount-local special inodes (SpecialInoBase .. SpecialInoEnd)
 *   [1<<61, 1<<62)    Reserved for future virtual planes
 *   [1<<62, 1<<63)    Writeback deferred-create temporary inodes (TempInoBase .. TempInoEnd)
 */

const (
	// RemoteInoMin is the first local inode assigned to non-root remote nodes.
	RemoteInoMin uint64 = RootIno + 1
	// RemoteInoMax is the highest local inode reserved for remote backend nodes.
	RemoteInoMax uint64 = (1 << 58) - 1

	// GitInoBase and GitInoEnd bound the half-open [base, end) range for git workspace inodes.
	GitInoBase uint64 = 1 << 58
	GitInoEnd  uint64 = 1 << 59

	// LocalInoBase and LocalInoEnd bound the half-open [base, end) range for localized overlay inodes.
	LocalInoBase uint64 = 1 << 59
	LocalInoEnd  uint64 = 1 << 60

	// SpecialInoBase and SpecialInoEnd bound the half-open [base, end) range for POSIX special inodes.
	SpecialInoBase uint64 = 1 << 60
	SpecialInoEnd  uint64 = 1 << 61

	// TempInoBase and TempInoEnd bound the half-open [base, end) range for writeback temporary inodes.
	TempInoBase uint64 = 1 << 62
	TempInoEnd  uint64 = 1 << 63
)

// IsGitIno reports whether ino belongs to the git virtual inode partition.
func IsGitIno(ino uint64) bool {
	return ino >= GitInoBase && ino < GitInoEnd
}

// IsLocalIno reports whether ino belongs to the localize overlay inode partition.
func IsLocalIno(ino uint64) bool {
	return ino >= LocalInoBase && ino < LocalInoEnd
}

// IsSpecialIno reports whether ino belongs to the POSIX special inode partition.
func IsSpecialIno(ino uint64) bool {
	return ino >= SpecialInoBase && ino < SpecialInoEnd
}

// IsTempIno reports whether ino belongs to the writeback temporary inode partition.
func IsTempIno(ino uint64) bool {
	return ino >= TempInoBase && ino < TempInoEnd
}
