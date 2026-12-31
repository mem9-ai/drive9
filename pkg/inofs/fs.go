package inofs

import (
	"context"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

/* Core Filesystem and File Interfaces */

// File represents an open handle to an inode.
// ReadAt returns (0, nil) at or beyond EOF.
type File interface {
	Ino() uint64
	ReadAt(ctx context.Context, off int64, dst []byte) (int, error)
	WriteAt(ctx context.Context, off int64, data []byte) (int, error)
	Flush(ctx context.Context) error
	Fsync(ctx context.Context, dataSync bool) error
	Release(ctx context.Context) error
}

// Filesystem is the core inode-keyed POSIX filesystem interface.
// ReadAt returns (0, nil) at or beyond EOF.
type Filesystem interface {
	Lookup(ctx context.Context, parent uint64, name string) (Attr, error)
	GetAttr(ctx context.Context, ino uint64) (Attr, error)
	SetAttr(ctx context.Context, ino uint64, req SetAttrRequest) (Attr, error)
	ReadDir(ctx context.Context, ino uint64) ([]DirEntry, error)
	ReadLink(ctx context.Context, ino uint64) (string, error)
	Create(ctx context.Context, parent uint64, name string, mode uint32, flags uint32) (Attr, File, error)
	Open(ctx context.Context, ino uint64, flags uint32) (File, error)
	Mkdir(ctx context.Context, parent uint64, name string, mode uint32) (Attr, error)
	Symlink(ctx context.Context, parent uint64, name, target string) (Attr, error)
	Link(ctx context.Context, ino, newParent uint64, newName string) (Attr, error)
	Unlink(ctx context.Context, parent uint64, name string) error
	Rmdir(ctx context.Context, parent uint64, name string) error
	Rename(ctx context.Context, oldParent uint64, oldName string, newParent uint64, newName string, flags uint32) error
	ReadAt(ctx context.Context, ino uint64, off int64, dst []byte) (int, error)
	WriteAt(ctx context.Context, ino uint64, off int64, data []byte) (int, error)
	Fsync(ctx context.Context, ino uint64, dataSync bool) error
	FsyncDir(ctx context.Context, ino uint64) error
	Flush(ctx context.Context, ino uint64) error
	StatFS(ctx context.Context) (StatFS, error)
	Start(ctx context.Context) error
	Drain(ctx context.Context) error
	Stop(ctx context.Context) error
}

/* Optional Capability Interfaces */

// XattrFS provides extended attribute operations on inodes.
type XattrFS interface {
	GetXattr(ctx context.Context, ino uint64, name string) ([]byte, error)
	SetXattr(ctx context.Context, ino uint64, name string, value []byte, flags uint32) error
	ListXattr(ctx context.Context, ino uint64) ([]string, error)
	RemoveXattr(ctx context.Context, ino uint64, name string) error
}

// SpecialFS supports creating special nodes (FIFOs, sockets, devices).
type SpecialFS interface {
	Mknod(ctx context.Context, parent uint64, name string, mode uint32, rdev uint32) (Attr, error)
}

// LockFS provides advisory POSIX byte-range locks.
type LockFS interface {
	GetLk(ctx context.Context, ino uint64, lk FileLock) (FileLock, bool, error)
	SetLk(ctx context.Context, ino uint64, lk FileLock, blocking bool) error
}

// FallocateFS supports space preallocation and hole punching.
type FallocateFS interface {
	Fallocate(ctx context.Context, ino uint64, off, length int64, mode uint32) error
}

// AccessFS checks POSIX permission bits on an inode for the caller in ctx.
type AccessFS interface {
	Access(ctx context.Context, ino uint64, mask uint32) error
}

// BatchCreator creates multiple nodes in a single RPC.
type BatchCreator interface {
	BatchCreate(ctx context.Context, items []BatchCreateItem) ([]BatchCreateResult, error)
}

// BatchWriter commits multiple coalesced dirty byte segments to one inode in a single call.
type BatchWriter interface {
	WriteSegments(ctx context.Context, ino uint64, segments []WriteSegment, expectedSize *int64) (Attr, error)
}

// BatchReader reads complete small-file payloads for multiple inodes in a single call.
type BatchReader interface {
	BatchRead(ctx context.Context, inos []uint64) (map[uint64][]byte, error)
}

// QueueMetrics reports async writeback / flush queue telemetry.
type QueueMetrics interface {
	QueueStats() Stats
}

// RemoteSyncer forces all buffered dirty data, metadata, and deferred creation
// state for ino to be durably committed to the remote backend (not merely
// staged to a local WAL). Cross-plane publishers such as localize atomic
// rename use this barrier before exposing a replacement via Rename.
type RemoteSyncer interface {
	SyncRemote(ctx context.Context, ino uint64) error
}

// NodeIDResolver maps volatile local inode numbers to persistent backend node
// identifiers and back across process restarts (used by writeback crash
// recovery).
type NodeIDResolver interface {
	ResolveNodeID(ino uint64) (string, bool)
	InternNodeID(ctx context.Context, nodeID string) (uint64, error)
}

// InodePinner pins local inode identity mappings in the underlying node table
// while upper layers hold live references (open handles, dirty/staged buffers,
// or FUSE kernel lookup references) so LRU eviction cannot break identity.
type InodePinner interface {
	PinIno(ino uint64)
	UnpinIno(ino uint64)
}

// TryInodePinner is an optional extension of InodePinner that atomically pins
// ino only if its identity is currently live in the underlying node table.
// Cache and adapter layers use TryPinIno to detect an evicted identity and
// fall through to re-intern the node before publishing it to the kernel.
type TryInodePinner interface {
	InodePinner
	TryPinIno(ino uint64) bool
}

// LookupPinReceipt is carried via WithLookupPin so the layer that interns or
// resolves an inode identity can acquire a pin atomically while holding its
// table lock—closing the race between returning Attr and the FUSE adapter
// acquiring a kernel lookup reference.
type LookupPinReceipt struct {
	mu     sync.Mutex
	counts map[uint64]int
}

// NewLookupPinReceipt constructs an empty receipt for one entry-publishing call.
func NewLookupPinReceipt() *LookupPinReceipt {
	return &LookupPinReceipt{}
}

// RecordPinned records one live pin acquired on behalf of the caller for ino.
func (r *LookupPinReceipt) RecordPinned(ino uint64) {
	if r == nil || ino <= RootIno {
		return
	}
	r.mu.Lock()
	if r.counts == nil {
		r.counts = make(map[uint64]int, 1)
	}
	r.counts[ino]++
	r.mu.Unlock()
}

// Take consumes one recorded pin for ino, returning true when the caller takes
// ownership of a pre-acquired pin.
func (r *LookupPinReceipt) Take(ino uint64) bool {
	if r == nil || ino <= RootIno {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if n := r.counts[ino]; n > 0 {
		if n == 1 {
			delete(r.counts, ino)
		} else {
			r.counts[ino] = n - 1
		}
		return true
	}
	return false
}

// ReleaseAll unpins any unclaimed pins remaining in the receipt (for example on
// an error path or when an entry was not published to the kernel).
func (r *LookupPinReceipt) ReleaseAll(p InodePinner) {
	if r == nil || p == nil {
		return
	}
	r.mu.Lock()
	left := r.counts
	r.counts = nil
	r.mu.Unlock()
	for ino, n := range left {
		for i := 0; i < n; i++ {
			p.UnpinIno(ino)
		}
	}
}

type lookupPinCtxKey struct{}

// WithLookupPin derives a context carrying receipt for atomic lookup-to-pin handoff.
func WithLookupPin(ctx context.Context, receipt *LookupPinReceipt) context.Context {
	if receipt == nil {
		return ctx
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, lookupPinCtxKey{}, receipt)
}

// LookupPinFrom extracts any LookupPinReceipt attached to ctx.
func LookupPinFrom(ctx context.Context) *LookupPinReceipt {
	if ctx == nil {
		return nil
	}
	r, _ := ctx.Value(lookupPinCtxKey{}).(*LookupPinReceipt)
	return r
}

// OpenAttrReceipt is carried via WithOpenAttrReceipt so a backend performing
// Open(O_TRUNC) can report the exact post-truncate Attr (including its
// server-assigned Revision) directly to upper layers (such as writeback)
// without a racy follow-up GetAttr RPC.
type OpenAttrReceipt struct {
	mu   sync.Mutex
	attr Attr
	set  bool
}

// NewOpenAttrReceipt constructs an empty receipt for one Open call.
func NewOpenAttrReceipt() *OpenAttrReceipt {
	return &OpenAttrReceipt{}
}

// RecordAttr records the authoritative post-open/post-truncate Attr observed by
// the backend for the open operation.
func (r *OpenAttrReceipt) RecordAttr(attr Attr) {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.attr = attr
	r.set = true
	r.mu.Unlock()
}

// Attr returns the recorded Attr and true if the backend reported one.
func (r *OpenAttrReceipt) Attr() (Attr, bool) {
	if r == nil {
		return Attr{}, false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.attr, r.set
}

type openAttrReceiptCtxKey struct{}

// WithOpenAttrReceipt derives a context carrying receipt for Open(O_TRUNC)
// revision handoff.
func WithOpenAttrReceipt(ctx context.Context, receipt *OpenAttrReceipt) context.Context {
	if receipt == nil {
		return ctx
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, openAttrReceiptCtxKey{}, receipt)
}

// OpenAttrReceiptFrom extracts any OpenAttrReceipt attached to ctx.
func OpenAttrReceiptFrom(ctx context.Context) *OpenAttrReceipt {
	if ctx == nil {
		return nil
	}
	r, _ := ctx.Value(openAttrReceiptCtxKey{}).(*OpenAttrReceipt)
	return r
}

// WriteCASOptions attaches optional server-enforced compare-and-swap,
// idempotency, and timestamp controls to a context passed through Filesystem
// write paths (WriteSegments, WriteAt, SetAttr) without bypassing middleware
// wrappers.
type WriteCASOptions struct {
	// ExpectedRevision, when > 0 with Strict=true, pins the write to that
	// exact remote revision; backends MUST NOT silently refresh and retry on
	// revision conflict, returning ErrConflictRevision instead.
	ExpectedRevision int64
	Strict           bool
	// IdempotencyKey, when non-empty, provides a stable client-chosen key for
	// resumable extent allocations across crash/retry windows.
	IdempotencyKey string
	// Mtime, when non-nil, requests that the remote commit persist this client
	// modification time (millisecond precision) atomically with the data commit,
	// avoiding a redundant SetAttr RPC and preventing background flush clock drift.
	Mtime *time.Time
}

type writeCASCtxKey struct{}

// WithWriteCAS returns a derived context carrying opts for downstream backends.
func WithWriteCAS(ctx context.Context, opts WriteCASOptions) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, writeCASCtxKey{}, opts)
}

// WriteCASFrom extracts any WriteCASOptions attached to ctx.
func WriteCASFrom(ctx context.Context) (WriteCASOptions, bool) {
	if ctx == nil {
		return WriteCASOptions{}, false
	}
	opts, ok := ctx.Value(writeCASCtxKey{}).(WriteCASOptions)
	return opts, ok
}

type bypassCacheCtxKey struct{}

// WithBypassCache returns a derived context instructing caching layers to
// bypass cached metadata and fetch fresh attributes from the underlying backend.
func WithBypassCache(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, bypassCacheCtxKey{}, true)
}

// BypassCacheFrom reports whether ctx requests bypassing cached metadata.
func BypassCacheFrom(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(bypassCacheCtxKey{}).(bool)
	return v
}

// DirPage holds one cursor-paginated slice of directory entries.
type DirPage struct {
	Entries    []DirEntry
	NextCursor string
}

// DirStreamFS exposes cursor-paginated directory listing so large directories
// can be streamed page-by-page without materializing every entry upfront.
type DirStreamFS interface {
	ReadDirPage(ctx context.Context, ino uint64, cursor string, limit int) (DirPage, error)
}

// DirHandleTracker is optionally implemented by layers (such as posix) that
// track open directory file descriptors so deleted-open directories continue
// returning Nlink=0 on fstat until the last directory handle closes.
type DirHandleTracker interface {
	OpenDirHandle(ctx context.Context, ino uint64) error
	ReleaseDirHandle(ino uint64)
}

// CopyRangeFS implements byte-range copies between two inodes (FUSE
// COPY_FILE_RANGE), letting backends reuse extents or avoid user-space bounce.
type CopyRangeFS interface {
	CopyFileRange(ctx context.Context, srcIno uint64, srcOff int64, dstIno uint64, dstOff int64, length int64) (int64, error)
}

// POSIX lseek whence values for sparse-file data/hole discovery.
const (
	SeekData = 3 // SEEK_DATA
	SeekHole = 4 // SEEK_HOLE
)

// LseekFS locates the next data or hole offset in sparse files (FUSE LSEEK).
type LseekFS interface {
	Lseek(ctx context.Context, ino uint64, offset int64, whence int) (int64, error)
}

// BackingFDProvider may be implemented by an open File backed by a host OS
// file descriptor that stays valid until Release, enabling zero-copy splice
// reads in FUSE adapters.
type BackingFDProvider interface {
	BackingFD() (fd uintptr, ok bool)
}

// Unwrapper allows walking a composed Filesystem chain to locate optional interfaces.
type Unwrapper interface {
	Unwrap() Filesystem
}

// As walks a Filesystem chain via Unwrapper and returns the first layer
// implementing T.
func As[T any](fs Filesystem) (T, bool) {
	var zero T
	for cur := fs; cur != nil; {
		if target, ok := cur.(T); ok {
			return target, true
		}
		u, ok := cur.(Unwrapper)
		if !ok {
			break
		}
		cur = u.Unwrap()
	}
	return zero, false
}

/* BaseFS Composable Passthrough */

// BaseFS embeds an Inner Filesystem and forwards every Filesystem method to it.
// Middleware layers embed BaseFS and override only the operations they intercept.
type BaseFS struct {
	Inner Filesystem
}

// Unwrap returns the wrapped inner Filesystem.
func (b *BaseFS) Unwrap() Filesystem {
	if b == nil {
		return nil
	}
	return b.Inner
}

func (b *BaseFS) Lookup(ctx context.Context, parent uint64, name string) (Attr, error) {
	if b.Inner == nil {
		return Attr{}, ErrNoSys
	}
	return b.Inner.Lookup(ctx, parent, name)
}

func (b *BaseFS) GetAttr(ctx context.Context, ino uint64) (Attr, error) {
	if b.Inner == nil {
		return Attr{}, ErrNoSys
	}
	return b.Inner.GetAttr(ctx, ino)
}

func (b *BaseFS) SetAttr(ctx context.Context, ino uint64, req SetAttrRequest) (Attr, error) {
	if b.Inner == nil {
		return Attr{}, ErrNoSys
	}
	return b.Inner.SetAttr(ctx, ino, req)
}

func (b *BaseFS) ReadDir(ctx context.Context, ino uint64) ([]DirEntry, error) {
	if b.Inner == nil {
		return nil, ErrNoSys
	}
	return b.Inner.ReadDir(ctx, ino)
}

func (b *BaseFS) ReadLink(ctx context.Context, ino uint64) (string, error) {
	if b.Inner == nil {
		return "", ErrNoSys
	}
	return b.Inner.ReadLink(ctx, ino)
}

func (b *BaseFS) Create(ctx context.Context, parent uint64, name string, mode uint32, flags uint32) (Attr, File, error) {
	if b.Inner == nil {
		return Attr{}, nil, ErrNoSys
	}
	return b.Inner.Create(ctx, parent, name, mode, flags)
}

func (b *BaseFS) Open(ctx context.Context, ino uint64, flags uint32) (File, error) {
	if b.Inner == nil {
		return nil, ErrNoSys
	}
	return b.Inner.Open(ctx, ino, flags)
}

func (b *BaseFS) Mkdir(ctx context.Context, parent uint64, name string, mode uint32) (Attr, error) {
	if b.Inner == nil {
		return Attr{}, ErrNoSys
	}
	return b.Inner.Mkdir(ctx, parent, name, mode)
}

func (b *BaseFS) Symlink(ctx context.Context, parent uint64, name, target string) (Attr, error) {
	if b.Inner == nil {
		return Attr{}, ErrNoSys
	}
	return b.Inner.Symlink(ctx, parent, name, target)
}

func (b *BaseFS) Link(ctx context.Context, ino, newParent uint64, newName string) (Attr, error) {
	if b.Inner == nil {
		return Attr{}, ErrNoSys
	}
	return b.Inner.Link(ctx, ino, newParent, newName)
}

func (b *BaseFS) Unlink(ctx context.Context, parent uint64, name string) error {
	if b.Inner == nil {
		return ErrNoSys
	}
	return b.Inner.Unlink(ctx, parent, name)
}

func (b *BaseFS) Rmdir(ctx context.Context, parent uint64, name string) error {
	if b.Inner == nil {
		return ErrNoSys
	}
	return b.Inner.Rmdir(ctx, parent, name)
}

func (b *BaseFS) Rename(ctx context.Context, oldParent uint64, oldName string, newParent uint64, newName string, flags uint32) error {
	if b.Inner == nil {
		return ErrNoSys
	}
	return b.Inner.Rename(ctx, oldParent, oldName, newParent, newName, flags)
}

func (b *BaseFS) ReadAt(ctx context.Context, ino uint64, off int64, dst []byte) (int, error) {
	if b.Inner == nil {
		return 0, ErrNoSys
	}
	return b.Inner.ReadAt(ctx, ino, off, dst)
}

func (b *BaseFS) WriteAt(ctx context.Context, ino uint64, off int64, data []byte) (int, error) {
	if b.Inner == nil {
		return 0, ErrNoSys
	}
	return b.Inner.WriteAt(ctx, ino, off, data)
}

func (b *BaseFS) Fsync(ctx context.Context, ino uint64, dataSync bool) error {
	if b.Inner == nil {
		return ErrNoSys
	}
	return b.Inner.Fsync(ctx, ino, dataSync)
}

func (b *BaseFS) FsyncDir(ctx context.Context, ino uint64) error {
	if b.Inner == nil {
		return nil
	}
	return b.Inner.FsyncDir(ctx, ino)
}

func (b *BaseFS) Flush(ctx context.Context, ino uint64) error {
	if b.Inner == nil {
		return nil
	}
	return b.Inner.Flush(ctx, ino)
}

func (b *BaseFS) StatFS(ctx context.Context) (StatFS, error) {
	if b.Inner == nil {
		return DefaultStatFS(), nil
	}
	return b.Inner.StatFS(ctx)
}

func (b *BaseFS) Start(ctx context.Context) error {
	if b.Inner == nil {
		return nil
	}
	return b.Inner.Start(ctx)
}

func (b *BaseFS) Drain(ctx context.Context) error {
	if b.Inner == nil {
		return nil
	}
	return b.Inner.Drain(ctx)
}

func (b *BaseFS) Stop(ctx context.Context) error {
	if b.Inner == nil {
		return nil
	}
	return b.Inner.Stop(ctx)
}

/* Optional Operation Helpers */

// IsWriteFlags reports whether POSIX open flags permit writing.
func IsWriteFlags(flags uint32) bool {
	acc := int(flags) & (os.O_RDONLY | os.O_WRONLY | os.O_RDWR)
	return acc == os.O_WRONLY || acc == os.O_RDWR || (int(flags)&(os.O_TRUNC|os.O_APPEND|os.O_CREATE)) != 0
}

// ForwardAccess invokes AccessFS on fs if available, otherwise verifies inode
// existence via GetAttr.
func ForwardAccess(ctx context.Context, fs Filesystem, ino uint64, mask uint32) error {
	if fs == nil {
		return ErrNoSys
	}
	if afs, ok := fs.(AccessFS); ok {
		return afs.Access(ctx, ino, mask)
	}
	_, err := fs.GetAttr(ctx, ino)
	return err
}

// ForwardBatchCreate invokes BatchCreator on fs if available, otherwise falls
// back to individual Create/Mkdir/Symlink/WriteAt operations.
func ForwardBatchCreate(ctx context.Context, fs Filesystem, items []BatchCreateItem) ([]BatchCreateResult, error) {
	if fs == nil {
		return nil, ErrNoSys
	}
	if bc, ok := fs.(BatchCreator); ok {
		return bc.BatchCreate(ctx, items)
	}
	results := make([]BatchCreateResult, len(items))
	for i, item := range items {
		results[i] = createSingleItem(ctx, fs, item)
	}
	return results, nil
}

func createSingleItem(ctx context.Context, fs Filesystem, item BatchCreateItem) BatchCreateResult {
	switch item.Kind {
	case KindDir:
		attr, err := fs.Mkdir(ctx, item.ParentIno, item.Name, item.Mode)
		return BatchCreateResult{Attr: attr, Err: err}
	case KindSymlink:
		attr, err := fs.Symlink(ctx, item.ParentIno, item.Name, item.Target)
		return BatchCreateResult{Attr: attr, Err: err}
	default:
		flags := uint32(os.O_RDWR | os.O_CREATE)
		if item.Exclusive {
			flags |= uint32(os.O_EXCL)
		}
		attr, f, err := fs.Create(ctx, item.ParentIno, item.Name, item.Mode, flags)
		if err != nil {
			return BatchCreateResult{Err: err}
		}
		if len(item.Data) > 0 {
			if _, werr := f.WriteAt(ctx, 0, item.Data); werr != nil {
				_ = f.Release(ctx)
				return BatchCreateResult{Err: werr}
			}
		}
		if err := f.Flush(ctx); err != nil {
			_ = f.Release(ctx)
			return BatchCreateResult{Err: err}
		}
		_ = f.Release(ctx)
		if item.Mtime != nil {
			updated, serr := fs.SetAttr(ctx, attr.Ino, SetAttrRequest{Mtime: item.Mtime})
			if serr == nil {
				attr = updated
			}
		} else if len(item.Data) > 0 {
			if updated, gerr := fs.GetAttr(ctx, attr.Ino); gerr == nil {
				attr = updated
			}
		}
		return BatchCreateResult{Attr: attr}
	}
}

// ForwardWriteSegments invokes BatchWriter on fs if available, otherwise
// applies segments and optional truncation via WriteAt and SetAttr.
func ForwardWriteSegments(ctx context.Context, fs Filesystem, ino uint64, segments []WriteSegment, expectedSize *int64) (Attr, error) {
	if fs == nil {
		return Attr{}, ErrNoSys
	}
	if bw, ok := fs.(BatchWriter); ok {
		return bw.WriteSegments(ctx, ino, segments, expectedSize)
	}
	for _, seg := range segments {
		if len(seg.Data) == 0 {
			continue
		}
		if _, err := fs.WriteAt(ctx, ino, seg.Offset, seg.Data); err != nil {
			return Attr{}, err
		}
	}
	if expectedSize != nil {
		return fs.SetAttr(ctx, ino, SetAttrRequest{Size: expectedSize})
	}
	return fs.GetAttr(ctx, ino)
}

// ForwardFallocate invokes FallocateFS on fs if available, otherwise emulates
// standard preallocation, hole punching, and zero-range via SetAttr and WriteAt.
func ForwardFallocate(ctx context.Context, fs Filesystem, ino uint64, off, length int64, mode uint32) error {
	if fs == nil {
		return ErrNoSys
	}
	if fa, ok := fs.(FallocateFS); ok {
		return fa.Fallocate(ctx, ino, off, length, mode)
	}
	if off < 0 || length < 0 {
		return ErrInvalid
	}
	if mode&^(FallocKeepSize|FallocPunchHole|FallocZeroRange) != 0 {
		return ErrNotSup
	}
	if mode&FallocPunchHole != 0 && mode&FallocZeroRange != 0 {
		return ErrNotSup
	}
	attr, err := fs.GetAttr(ctx, ino)
	if err != nil {
		return err
	}
	if attr.Kind == KindDir {
		return ErrIsDir
	}
	if length == 0 {
		return nil
	}
	if mode&FallocPunchHole != 0 {
		if mode&FallocKeepSize == 0 {
			return ErrInvalid
		}
		end := min(off+length, attr.Size)
		if off < end {
			return writeZeroRange(ctx, fs, ino, off, end)
		}
		return nil
	}
	end := off + length
	if mode&FallocZeroRange != 0 {
		zeroEnd := min(end, attr.Size)
		if off < zeroEnd {
			if err := writeZeroRange(ctx, fs, ino, off, zeroEnd); err != nil {
				return err
			}
		}
		if mode&FallocKeepSize == 0 && end > attr.Size {
			_, err = fs.SetAttr(ctx, ino, SetAttrRequest{Size: &end})
			return err
		}
		return nil
	}
	if mode&FallocKeepSize == 0 && end > attr.Size {
		_, err = fs.SetAttr(ctx, ino, SetAttrRequest{Size: &end})
		return err
	}
	return nil
}

func writeZeroRange(ctx context.Context, fs Filesystem, ino uint64, start, end int64) error {
	zeros := make([]byte, 64*1024)
	for pos := start; pos < end; {
		step := min(end-pos, int64(len(zeros)))
		if _, err := fs.WriteAt(ctx, ino, pos, zeros[:step]); err != nil {
			return err
		}
		pos += step
	}
	return nil
}

// ForwardCopyFileRange delegates to CopyRangeFS when implemented by fs, or
// performs a chunked ReadAt/WriteAt copy fallback (handling overlapping
// same-inode ranges safely).
func ForwardCopyFileRange(ctx context.Context, fs Filesystem, srcIno uint64, srcOff int64, dstIno uint64, dstOff int64, length int64) (int64, error) {
	if fs == nil {
		return 0, ErrNoSys
	}
	if srcOff < 0 || dstOff < 0 || length < 0 {
		return 0, ErrInvalid
	}
	if length == 0 {
		return 0, nil
	}
	if cr, ok := fs.(CopyRangeFS); ok {
		return cr.CopyFileRange(ctx, srcIno, srcOff, dstIno, dstOff, length)
	}
	return CopyFileRangeFallback(ctx, fs, srcIno, srcOff, dstIno, dstOff, length)
}

// CopyFileRangeFallback copies length bytes from (srcIno, srcOff) to
// (dstIno, dstOff) using fs.ReadAt and fs.WriteAt without re-entering
// CopyRangeFS. When copying forward into an overlapping range on the same
// inode (srcOff < dstOff && srcOff+length > dstOff), it copies chunks backward
// so unread source bytes are never clobbered.
func CopyFileRangeFallback(ctx context.Context, fs Filesystem, srcIno uint64, srcOff int64, dstIno uint64, dstOff int64, length int64) (int64, error) {
	if fs == nil {
		return 0, ErrNoSys
	}
	if srcOff < 0 || dstOff < 0 || length < 0 {
		return 0, ErrInvalid
	}
	if length == 0 {
		return 0, nil
	}
	const copyBufSize = 256 * 1024

	// Same-inode forward overlap: copy backward from the end of the available
	// source range so earlier chunks never overwrite unread bytes.
	if srcIno == dstIno && srcOff < dstOff && srcOff+length > dstOff {
		attr, err := fs.GetAttr(ctx, srcIno)
		if err != nil {
			return 0, err
		}
		if attr.Kind == KindDir {
			return 0, ErrIsDir
		}
		if srcOff >= attr.Size {
			return 0, nil
		}
		toCopy := min(length, attr.Size-srcOff)
		if toCopy <= 0 {
			return 0, nil
		}
		buf := make([]byte, min(toCopy, int64(copyBufSize)))
		var copied int64
		for rem := toCopy; rem > 0; {
			step := min(rem, int64(len(buf)))
			pos := rem - step
			n, rerr := fs.ReadAt(ctx, srcIno, srcOff+pos, buf[:step])
			if rerr != nil {
				return copied, rerr
			}
			if n == 0 {
				return copied, nil
			}
			wn, werr := fs.WriteAt(ctx, dstIno, dstOff+pos, buf[:n])
			copied += int64(wn)
			if werr != nil {
				return copied, werr
			}
			if int64(wn) < int64(n) {
				return copied, nil
			}
			rem = pos
		}
		return copied, nil
	}

	buf := make([]byte, min(length, int64(copyBufSize)))
	var copied int64
	for copied < length {
		want := min(length-copied, int64(len(buf)))
		n, rerr := fs.ReadAt(ctx, srcIno, srcOff+copied, buf[:want])
		if rerr != nil {
			return copied, rerr
		}
		if n == 0 {
			break
		}
		wn, werr := fs.WriteAt(ctx, dstIno, dstOff+copied, buf[:n])
		copied += int64(wn)
		if werr != nil {
			return copied, werr
		}
		if wn < n {
			break
		}
	}
	return copied, nil
}

// ForwardLseek delegates to LseekFS when implemented by fs, or treats the file
// as a single dense data extent [0, size) with a virtual hole at EOF.
func ForwardLseek(ctx context.Context, fs Filesystem, ino uint64, offset int64, whence int) (int64, error) {
	if fs == nil {
		return 0, ErrNoSys
	}
	if offset < 0 {
		return 0, ErrInvalid
	}
	if whence != SeekData && whence != SeekHole {
		return 0, ErrInvalid
	}
	if lf, ok := fs.(LseekFS); ok {
		return lf.Lseek(ctx, ino, offset, whence)
	}
	attr, err := fs.GetAttr(ctx, ino)
	if err != nil {
		return 0, err
	}
	if attr.Kind == KindDir {
		return 0, ErrIsDir
	}
	if offset >= attr.Size {
		return 0, ErrNXIO
	}
	if whence == SeekData {
		return offset, nil
	}
	return attr.Size, nil
}

// PaginateDirEntries slices a complete directory listing into one cursor page.
// Cursors accept either plain non-negative integers or "idx:<n>" tokens.
func PaginateDirEntries(entries []DirEntry, cursor string, limit int) (DirPage, error) {
	start := 0
	if cursor != "" {
		raw := strings.TrimPrefix(cursor, "idx:")
		idx, err := strconv.Atoi(raw)
		if err != nil || idx < 0 {
			return DirPage{}, ErrInvalid
		}
		start = idx
	}
	if start >= len(entries) {
		return DirPage{}, nil
	}
	end := len(entries)
	if limit > 0 && start+limit < end {
		end = start + limit
	}
	nextCursor := ""
	if end < len(entries) {
		nextCursor = "idx:" + strconv.Itoa(end)
	}
	page := make([]DirEntry, end-start)
	copy(page, entries[start:end])
	return DirPage{Entries: page, NextCursor: nextCursor}, nil
}

/* Stateless File Handle Adapter */

type statelessFile struct {
	fs       Filesystem
	ino      uint64
	writable bool
}

// NewStatelessFile builds a lightweight File handle delegating all I/O to fs.
func NewStatelessFile(fs Filesystem, ino uint64, flags uint32) File {
	return &statelessFile{
		fs:       fs,
		ino:      ino,
		writable: IsWriteFlags(flags),
	}
}

func (f *statelessFile) Ino() uint64 { return f.ino }

func (f *statelessFile) ReadAt(ctx context.Context, off int64, dst []byte) (int, error) {
	return f.fs.ReadAt(ctx, f.ino, off, dst)
}

func (f *statelessFile) WriteAt(ctx context.Context, off int64, data []byte) (int, error) {
	if !f.writable {
		return 0, ErrAccess
	}
	return f.fs.WriteAt(ctx, f.ino, off, data)
}

func (f *statelessFile) Flush(ctx context.Context) error {
	return f.fs.Flush(ctx, f.ino)
}

func (f *statelessFile) Fsync(ctx context.Context, dataSync bool) error {
	return f.fs.Fsync(ctx, f.ino, dataSync)
}

func (f *statelessFile) Release(context.Context) error {
	return nil
}
