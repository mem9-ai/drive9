package localize

import (
	"context"

	"go.uber.org/zap"
)

/* Local Inode Bit Partition */

const (
	// LocalInoBit reserves the [1<<59, 1<<60) inode space for local overlay
	// and transient sidecar nodes, strictly disjoint from remote (< 1<<58),
	// git (1<<58), posix.SpecialInoBase (1<<60), and writeback.TempInoBit (1<<62).
	LocalInoBit uint64 = 1 << 59

	// localInoEnd is the exclusive upper bound of the localize inode partition.
	localInoEnd uint64 = 1 << 60

	// transientInoSubBit distinguishes transient SQLite -shm sidecar inodes
	// inside the [LocalInoBit, localInoEnd) partition.
	transientInoSubBit uint64 = 1 << 57

	// DefaultFreeRatio is the default minimum host filesystem free-space ratio
	// preserved before local overlay writes fail with inofs.ErrNoSpace.
	DefaultFreeRatio = 0.10
)

// IsLocalIno reports whether ino belongs to the localize inode partition.
func IsLocalIno(ino uint64) bool {
	return ino >= LocalInoBit && ino < localInoEnd
}

// IsTransientIno reports whether ino belongs to the transient sidecar plane.
func IsTransientIno(ino uint64) bool {
	return IsLocalIno(ino) && (ino&transientInoSubBit) != 0
}

/* Configuration */

// Config configures LocalizeFS.
type Config struct {
	// LocalRoot anchors the persistent host-disk overlay (<LocalRoot>/overlay).
	// Blank disables the persistent local overlay.
	LocalRoot                   string
	LocalOnlyPatterns           []string
	LocalGitignoreAwarePatterns []string
	RemoteOnlyPatterns          []string

	// Profile names the mount profile ("coding-agent", "coding-agent-extent",
	// "portable", "none", "extent", "interactive", or a custom profile name).
	// When ApplyBuiltinDefaults is true, the profile's built-in local-only and
	// gitignore-aware defaults are merged ahead of the explicit pattern lists.
	Profile              string
	ApplyBuiltinDefaults bool

	// DeclarativeLocal marks view paths that another layer (for example the git
	// workspace extension) routes locally outside static pattern rules.
	DeclarativeLocal func(ctx context.Context, viewPath string) bool

	// TransientRoot anchors the transient sidecar plane (<TransientRoot>/overlay)
	// for SQLite WAL-index -shm scratch files. Blank disables transient routing.
	TransientRoot string

	// QuotaBytes caps total bytes stored in the persistent overlay. Zero
	// disables the byte cap.
	QuotaBytes int64

	// FreeRatio is the minimum host filesystem free-space ratio preserved
	// before overlay writes fail with inofs.ErrNoSpace. Zero applies
	// DefaultFreeRatio (0.10); a negative value disables the free-space guard.
	FreeRatio float64

	// DefaultUID and DefaultGID supply fallback ownership when the host OS
	// does not expose numeric IDs.
	DefaultUID *uint32
	DefaultGID *uint32

	// Logger overrides the package default zap logger when non-nil.
	Logger *zap.Logger
}

func (c Config) effectiveFreeRatio() float64 {
	if c.FreeRatio < 0 {
		return 0
	}
	if c.FreeRatio == 0 {
		return DefaultFreeRatio
	}
	return c.FreeRatio
}
