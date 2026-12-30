// Package inofs provides an inode-keyed POSIX filesystem abstraction, event
// invalidation bus, composable BaseFS passthrough, and an in-memory reference
// implementation for testing.
package inofs

import (
	"context"
	"syscall"
	"time"
)

/* Core Constants */

const (
	// RootIno is the well-known inode number of the filesystem root directory.
	RootIno uint64 = 1

	// MaxNameLen is the maximum POSIX single path component length in bytes.
	MaxNameLen = 255

	// MaxPathLen is the maximum symlink target or path length in bytes.
	MaxPathLen = 8192

	// RenameNoReplace matches Linux RENAME_NOREPLACE (fail if destination exists).
	RenameNoReplace uint32 = 1 << 0

	// RenameExchange matches Linux RENAME_EXCHANGE (atomically swap two entries).
	RenameExchange uint32 = 1 << 1

	// RenameWhiteout matches Linux RENAME_WHITEOUT.
	RenameWhiteout uint32 = 1 << 2

	// XattrCreate fails SetXattr with ErrExist if the attribute already exists.
	XattrCreate uint32 = 1 << 0

	// XattrReplace fails SetXattr with ErrNoAttr if the attribute does not exist.
	XattrReplace uint32 = 1 << 1

	// FallocKeepSize keeps file size unchanged when preallocating past EOF.
	FallocKeepSize uint32 = 0x01

	// FallocPunchHole deallocates/zeroes a range (requires FallocKeepSize).
	FallocPunchHole uint32 = 0x02

	// FallocZeroRange zeroes a range and extends file size unless FallocKeepSize is set.
	FallocZeroRange uint32 = 0x10

	// AccessR, AccessW, and AccessX match POSIX R_OK, W_OK, and X_OK access masks.
	AccessR uint32 = 4
	AccessW uint32 = 2
	AccessX uint32 = 1
)

/* Caller Identity Context */

// Caller carries the numeric POSIX caller identity from a FUSE request header.
type Caller struct {
	UID   uint32
	GID   uint32
	PID   uint32
	Valid bool
}

type callerCtxKey struct{}

// WithCaller attaches caller UID and GID to ctx.
func WithCaller(ctx context.Context, uid, gid uint32) context.Context {
	return context.WithValue(ctx, callerCtxKey{}, Caller{
		UID:   uid,
		GID:   gid,
		Valid: true,
	})
}

// WithCallerPID attaches caller UID, GID, and PID to ctx.
func WithCallerPID(ctx context.Context, uid, gid, pid uint32) context.Context {
	return context.WithValue(ctx, callerCtxKey{}, Caller{
		UID:   uid,
		GID:   gid,
		PID:   pid,
		Valid: true,
	})
}

// CallerFrom extracts the POSIX caller identity from ctx, if present.
func CallerFrom(ctx context.Context) (Caller, bool) {
	if ctx == nil {
		return Caller{}, false
	}
	c, ok := ctx.Value(callerCtxKey{}).(Caller)
	if !ok || !c.Valid {
		return Caller{}, false
	}
	return c, true
}

/* Node Kinds and Lock Types */

// NodeKind identifies the POSIX file type of an inode.
type NodeKind string

const (
	KindRegular     NodeKind = "regular"
	KindDir         NodeKind = "dir"
	KindSymlink     NodeKind = "symlink"
	KindFifo        NodeKind = "fifo"
	KindSocket      NodeKind = "socket"
	KindCharDevice  NodeKind = "char"
	KindBlockDevice NodeKind = "block"
)

// SIFMT returns the POSIX S_IFMT file-type mode bits for k.
func (k NodeKind) SIFMT() uint32 {
	switch k {
	case KindDir:
		return syscall.S_IFDIR
	case KindSymlink:
		return syscall.S_IFLNK
	case KindFifo:
		return syscall.S_IFIFO
	case KindSocket:
		return syscall.S_IFSOCK
	case KindCharDevice:
		return syscall.S_IFCHR
	case KindBlockDevice:
		return syscall.S_IFBLK
	default:
		return syscall.S_IFREG
	}
}

// KindFromMode extracts a NodeKind from a POSIX mode containing S_IFMT bits.
func KindFromMode(mode uint32) NodeKind {
	switch mode & syscall.S_IFMT {
	case syscall.S_IFDIR:
		return KindDir
	case syscall.S_IFLNK:
		return KindSymlink
	case syscall.S_IFIFO:
		return KindFifo
	case syscall.S_IFSOCK:
		return KindSocket
	case syscall.S_IFCHR:
		return KindCharDevice
	case syscall.S_IFBLK:
		return KindBlockDevice
	default:
		return KindRegular
	}
}

// LockType identifies a POSIX advisory byte-range lock mode.
type LockType uint32

const (
	LockRead   LockType = 1
	LockWrite  LockType = 2
	LockUnlock LockType = 3
)

/* Metadata and I/O Types */

// Attr describes the POSIX attributes and drive9 storage metadata of an inode.
type Attr struct {
	Ino           uint64
	Kind          NodeKind
	Size          int64
	Blocks        int64
	Mode          uint32
	Nlink         uint32
	UID           uint32
	GID           uint32
	HasOwner      bool
	Rdev          uint32
	Atime         time.Time
	Mtime         time.Time
	Ctime         time.Time
	Revision      int64
	StorageType   string
	ContentLayout string
	Virtual       bool
}

// FullMode returns the combined S_IFMT file type bits and permission bits.
func (a Attr) FullMode() uint32 {
	return a.Kind.SIFMT() | (a.Mode & 0o7777)
}

// CalcBlocks returns the number of 512-byte blocks needed for size bytes.
func CalcBlocks(size int64) int64 {
	if size <= 0 {
		return 0
	}
	return (size + 511) / 512
}

// DirEntry represents one child entry returned by ReadDir.
type DirEntry struct {
	Ino  uint64
	Name string
	Kind NodeKind
	Attr *Attr
}

// SetAttrRequest specifies optional attribute updates for SetAttr.
type SetAttrRequest struct {
	Mode             *uint32
	UID              *uint32
	GID              *uint32
	Size             *int64
	Atime            *time.Time
	Mtime            *time.Time
	Ctime            *time.Time
	AtimeNow         bool
	MtimeNow         bool
	ExpectedRevision int64
	KillSUIDGID      bool
	ByFH             bool
}

// StatFS holds filesystem capacity statistics for statfs/statvfs.
type StatFS struct {
	Blocks  uint64
	Bfree   uint64
	Bavail  uint64
	Files   uint64
	Ffree   uint64
	Bsize   uint32
	NameLen uint32
	Frsize  uint32
}

// DefaultStatFS returns synthetic 1 TiB capacity statistics suitable for
// virtual or network filesystems without fixed quotas.
func DefaultStatFS() StatFS {
	const bsize = 4096
	const blocks = (uint64(1) << 40) / bsize
	return StatFS{
		Blocks:  blocks,
		Bfree:   blocks,
		Bavail:  blocks,
		Files:   100_000_000,
		Ffree:   100_000_000,
		Bsize:   bsize,
		NameLen: MaxNameLen,
		Frsize:  bsize,
	}
}

// FileLock describes a POSIX byte-range lock on [Start, End] (inclusive).
type FileLock struct {
	Start uint64
	End   uint64
	Type  LockType
	PID   uint32
	Owner uint64
}

// EffectiveOwner returns Owner if non-zero, falling back to PID.
func (l FileLock) EffectiveOwner() uint64 {
	if l.Owner != 0 {
		return l.Owner
	}
	return uint64(l.PID)
}

// PublishedNameCheck compares a page entry with its branch's live evidence.
type PublishedNameCheck = func(name, id string, attr Attr) bool

// PublishedPageAction validates one pending page or commits it after the
// traversal accepts its cursor. An aggregate shares aliases across its pages.
type PublishedPageAction = func(commit bool, aliases map[string]Attr) (DirPage, error)

// PublishedAttrMatches checks an incoming directory observation against a
// live attribute for the same node. An unknown revision cannot widen access.
func PublishedAttrMatches(old, next Attr) bool {
	if old.Kind != next.Kind {
		return false
	}
	if next.Size < 0 {
		return true
	} // name only
	if (old.Revision == 0 || next.Revision == 0) && (next.Mode&07777)&^old.Mode != 0 {
		return false
	}
	if next.Revision > 0 && next.Revision < old.Revision || next.Revision <= old.Revision && next.Size != old.Size {
		return false
	}
	return next.Revision != old.Revision || (next.Mode&07777 == old.Mode&07777 &&
		(next.StorageType == "" || old.StorageType == "" || next.StorageType == old.StorageType) &&
		(next.ContentLayout == "" || old.ContentLayout == "" || next.ContentLayout == old.ContentLayout))
}

// PublishedRead identifies one expected version within a Published target.
type PublishedRead struct {
	Ino      uint64
	NodeID   string
	Revision int64
	Size     int64
}

// PublishedResult is valid only during delivery of a verified batch shard.
// ErrAgain marks a member that needs an ordinary read.
type PublishedResult struct {
	PublishedRead
	Data []byte
	Err  error
}

// BatchCreateItem describes one node creation in a BatchCreate RPC.
type BatchCreateItem struct {
	ParentIno     uint64
	Name          string
	Kind          NodeKind
	Mode          uint32
	UID           uint32
	GID           uint32
	Exclusive     bool
	Data          []byte
	Target        string
	Mtime         *time.Time
	MtimeExplicit bool
}

// BatchCreateResult carries the per-item outcome of a BatchCreate call.
type BatchCreateResult struct {
	Attr Attr
	Err  error
}

// WriteSegment represents one contiguous byte range to commit to an inode.
type WriteSegment struct {
	Offset int64
	Data   []byte
}

// Stats reports queue depth and flush counters for asynchronous layers.
type Stats struct {
	PendingOps     int64
	PendingBytes   int64
	InFlightOps    int64
	CompletedOps   int64
	FailedOps      int64
	BatchesFlushed int64
}
