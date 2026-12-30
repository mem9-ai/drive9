package adapter

import (
	"context"
	"errors"
	"math"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"go.uber.org/zap"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fusecomp/perf"
	"github.com/mem9-ai/drive9/pkg/inofs"
	"github.com/mem9-ai/drive9/pkg/inofs/extensions/published"
)

/* Zero-Allocation FUSE Cancel Context */

type cancelCtx struct {
	cancel <-chan struct{}
}

func reqContext(cancel <-chan struct{}) context.Context {
	if cancel == nil {
		return context.Background()
	}
	return cancelCtx{cancel: cancel}
}

func reqContextWithHeader(cancel <-chan struct{}, h *gofuse.InHeader) context.Context {
	ctx := reqContext(cancel)
	if h == nil {
		return ctx
	}
	return inofs.WithCallerPID(ctx, h.Uid, h.Gid, h.Pid)
}

func (c cancelCtx) Deadline() (time.Time, bool) { return time.Time{}, false }
func (c cancelCtx) Done() <-chan struct{}       { return c.cancel }
func (c cancelCtx) Value(any) any               { return nil }

func (c cancelCtx) Err() error {
	select {
	case <-c.cancel:
		return context.Canceled
	default:
		return nil
	}
}

/* RawFileSystem Facade */

type openFileEntry struct {
	file      inofs.File
	ino       uint64
	directIO  bool
	openFlags uint32
}

const (
	dirMutShards       = 256
	maxInoWriteEntries = 65_536
)

type dirMutSlot struct {
	gen    atomic.Uint64
	active atomic.Int32
}

type openDirStream struct {
	mu             sync.Mutex
	ino            uint64
	entries        []inofs.DirEntry // starts with ".", ".."
	nextCursor     string
	cursors        map[string]bool
	names          map[string]bool
	cursorErr      error
	exhausted      bool
	streaming      bool
	hasRead        bool
	pinned         bool
	dirTracked     bool
	stale          bool
	snapGen        uint64
	snapReset      uint64
	snapWriteSeq   uint64
	snapWriteReset uint64
	entriesFresh   bool
}

type dirInitialSnapshot struct {
	entries        []inofs.DirEntry
	nextCursor     string
	exhausted      bool
	streaming      bool
	snapGen        uint64
	snapReset      uint64
	snapWriteSeq   uint64
	snapWriteReset uint64
	entriesFresh   bool
}

// Adapter is an ultra-thin go-fuse RawFileSystem facade over an inofs.Filesystem.
// Every request maps directly by inode number with no path reconstruction.
type Adapter struct {
	gofuse.RawFileSystem

	fs  inofs.Filesystem
	cfg Config

	mu                sync.Mutex
	server            *gofuse.Server
	notifier          kernelNotifier
	directIOAllowMmap atomic.Bool
	started           bool
	stopped  bool
	startErr error
	unsub    func()

	drainMu  sync.Mutex
	notifies notifyTracker

	nextFH    atomic.Uint64
	filesMu   sync.RWMutex
	openFiles map[uint64]openFileEntry

	dirsMu      sync.RWMutex
	dirsStopped bool
	openDirs    map[uint64]*openDirStream

	dirMuts     [dirMutShards]dirMutSlot
	dirResetGen atomic.Uint64

	inoMutMu         sync.Mutex
	inoWriteSeq      uint64
	inoWriteResetGen uint64
	inoWriteGen      map[uint64]uint64
	inoActiveWrites  map[uint64]int

	dirTracker    inofs.DirHandleTracker
	pinner        inofs.InodePinner
	pinMu         sync.Mutex
	pinStopped    bool
	pinnedLookups map[uint64]uint64
	pinnedDirs    map[uint64]int
}

var _ gofuse.RawFileSystem = (*Adapter)(nil)

// New builds an Adapter serving fs through go-fuse RawFileSystem.
func New(fs inofs.Filesystem, cfg Config) *Adapter {
	cfg = cfg.withDefaults()
	pinner, _ := inofs.As[inofs.InodePinner](fs)
	dirTracker, _ := inofs.As[inofs.DirHandleTracker](fs)
	a := &Adapter{
		RawFileSystem:    gofuse.NewDefaultRawFileSystem(),
		fs:               fs,
		cfg:              cfg,
		dirTracker:       dirTracker,
		pinner:           pinner,
		openFiles:        make(map[uint64]openFileEntry),
		openDirs:         make(map[uint64]*openDirStream),
		inoWriteResetGen: 1,
		inoWriteGen:      make(map[uint64]uint64),
		inoActiveWrites:  make(map[uint64]int),
	}
	if pinner != nil {
		a.pinnedLookups = make(map[uint64]uint64)
		a.pinnedDirs = make(map[uint64]int)
	}
	return a
}

func (a *Adapter) String() string { return a.cfg.FSName }

func (a *Adapter) dirMutSlot(dirIno uint64) *dirMutSlot {
	idx := (dirIno ^ (dirIno >> 32) ^ (dirIno >> 16)) & (dirMutShards - 1)
	return &a.dirMuts[idx]
}

// beginDirMut marks a namespace mutation on dirIno as in-flight and advances
// its mutation generation before and after the underlying operation so
// concurrent or previously opened ReadDirPlus streams never re-insert stale
// dentries into the kernel dcache.
func (a *Adapter) beginDirMut(dirIno uint64) func() {
	slot := a.dirMutSlot(dirIno)
	slot.active.Add(1)
	slot.gen.Add(1)
	return func() {
		slot.gen.Add(1)
		slot.active.Add(-1)
	}
}

func (a *Adapter) beginDirMutPair(dirA, dirB uint64) func() {
	endA := a.beginDirMut(dirA)
	if dirB == dirA {
		return endA
	}
	endB := a.beginDirMut(dirB)
	return func() {
		endB()
		endA()
	}
}

func (a *Adapter) bumpDirMut(dirIno uint64) {
	if dirIno != 0 {
		a.dirMutSlot(dirIno).gen.Add(1)
	}
}

func (a *Adapter) snapshotDirMut(dirIno uint64) (gen, resetGen uint64, busy bool) {
	slot := a.dirMutSlot(dirIno)
	resetGen = a.dirResetGen.Load()
	gen = slot.gen.Load()
	busy = slot.active.Load() > 0
	return gen, resetGen, busy
}

func (a *Adapter) dirMutUnchanged(dirIno, snapGen, snapReset uint64) bool {
	slot := a.dirMutSlot(dirIno)
	return a.dirResetGen.Load() == snapReset &&
		slot.active.Load() == 0 &&
		slot.gen.Load() == snapGen
}

func (a *Adapter) recordInoWriteLocked(ino uint64) {
	if a.inoWriteGen == nil {
		a.inoWriteGen = make(map[uint64]uint64)
	}
	if _, exists := a.inoWriteGen[ino]; !exists && len(a.inoWriteGen) >= maxInoWriteEntries {
		clear(a.inoWriteGen)
		a.inoWriteResetGen++
	}
	a.inoWriteSeq++
	a.inoWriteGen[ino] = a.inoWriteSeq
}

// beginInoWrite marks a content or attribute mutation on ino as in-flight and
// advances its per-inode write sequence before and after the underlying
// operation so concurrent or previously opened ReadDirPlus streams never push
// stale child attributes (such as an older i_size) into the kernel inode cache.
func (a *Adapter) beginInoWrite(ino uint64) func() {
	if ino == 0 {
		return func() {}
	}
	a.inoMutMu.Lock()
	if a.inoActiveWrites == nil {
		a.inoActiveWrites = make(map[uint64]int)
	}
	a.inoActiveWrites[ino]++
	a.recordInoWriteLocked(ino)
	a.inoMutMu.Unlock()

	return func() {
		a.inoMutMu.Lock()
		if cur := a.inoActiveWrites[ino]; cur <= 1 {
			delete(a.inoActiveWrites, ino)
		} else {
			a.inoActiveWrites[ino] = cur - 1
		}
		a.recordInoWriteLocked(ino)
		a.inoMutMu.Unlock()
	}
}

func (a *Adapter) bumpInoWrite(ino uint64) {
	if ino == 0 {
		return
	}
	a.inoMutMu.Lock()
	a.recordInoWriteLocked(ino)
	a.inoMutMu.Unlock()
}

func (a *Adapter) resetInoWrites() {
	a.inoMutMu.Lock()
	a.inoWriteResetGen++
	a.inoWriteSeq++
	if a.inoWriteGen != nil {
		clear(a.inoWriteGen)
	}
	a.inoMutMu.Unlock()
}

func (a *Adapter) snapshotInoWrite() (seq, resetGen uint64) {
	a.inoMutMu.Lock()
	seq = a.inoWriteSeq
	resetGen = a.inoWriteResetGen
	a.inoMutMu.Unlock()
	return seq, resetGen
}

func (a *Adapter) inoWriteUnchanged(ino, snapSeq, snapReset uint64) bool {
	if ino == 0 {
		return false
	}
	a.inoMutMu.Lock()
	unchanged := a.inoWriteResetGen == snapReset &&
		a.inoActiveWrites[ino] == 0 &&
		a.inoWriteGen[ino] <= snapSeq
	a.inoMutMu.Unlock()
	return unchanged
}

/* Lifecycle, Server Binding, and Observability Hooks */

// SetServer attaches the go-fuse Server used to push kernel cache invalidations
// and detects negotiated FUSE_INIT capabilities (such as CAP_DIRECT_IO_ALLOW_MMAP).
func (a *Adapter) SetServer(srv *gofuse.Server) {
	directIOMmap := false
	if srv != nil && a.cfg.EnableDirectIOMmap {
		if ks := srv.KernelSettings(); ks != nil {
			directIOMmap = ks.Flags64()&gofuse.CAP_DIRECT_IO_ALLOW_MMAP != 0
		}
	}
	a.mu.Lock()
	a.server = srv
	a.directIOAllowMmap.Store(directIOMmap)
	a.mu.Unlock()
}

// Server returns the currently attached go-fuse Server (may be nil).
func (a *Adapter) Server() *gofuse.Server {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.server
}

// Init satisfies gofuse.RawFileSystem. It binds srv and starts the underlying
// filesystem chain once (non-blocking if Start was already called before Serve).
func (a *Adapter) Init(srv *gofuse.Server) {
	a.SetServer(srv)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	_ = a.Start(ctx)
}

// Start initializes the underlying inofs.Filesystem and subscribes to cache
// invalidation events once. Subsequent calls return the initial Start result.
func (a *Adapter) Start(ctx context.Context) error {
	a.mu.Lock()
	if a.started {
		err := a.startErr
		a.mu.Unlock()
		return err
	}
	a.started = true
	a.mu.Unlock()

	err := a.fs.Start(ctx)

	a.mu.Lock()
	a.startErr = err
	if err == nil && a.unsub == nil {
		evSrc := a.cfg.Events
		if evSrc == nil {
			if src, ok := inofs.As[inofs.EventSource](a.fs); ok {
				evSrc = src
			}
		}
		if evSrc != nil {
			a.unsub = evSrc.Subscribe(a.onCacheEvent)
		}
	}
	a.mu.Unlock()
	return err
}

// StartErr returns the error recorded by Start/Init, if any.
func (a *Adapter) StartErr() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.startErr
}

// Drain flushes all open file handles, drains the underlying filesystem chain,
// and waits for all in-flight asynchronous kernel notifications to complete.
func (a *Adapter) Drain(ctx context.Context) error {
	a.drainMu.Lock()
	defer a.drainMu.Unlock()

	a.filesMu.RLock()
	files := make([]inofs.File, 0, len(a.openFiles))
	for _, entry := range a.openFiles {
		files = append(files, entry.file)
	}
	a.filesMu.RUnlock()

	for _, f := range files {
		if err := f.Flush(ctx); err != nil {
			return err
		}
	}
	if err := a.fs.Drain(ctx); err != nil {
		return err
	}
	return a.notifies.wait(ctx)
}

// Stop unsubscribes from cache events, drains pending state, releases any open
// handles, and stops the underlying filesystem chain.
func (a *Adapter) Stop(ctx context.Context) error {
	a.mu.Lock()
	if a.stopped {
		a.mu.Unlock()
		return nil
	}
	a.stopped = true
	unsub := a.unsub
	a.unsub = nil
	a.mu.Unlock()

	if unsub != nil {
		unsub()
	}

	drainErr := a.Drain(ctx)

	a.filesMu.Lock()
	remaining := a.openFiles
	a.openFiles = make(map[uint64]openFileEntry)
	a.filesMu.Unlock()
	for _, entry := range remaining {
		_ = entry.file.Release(ctx)
	}

	a.dirsMu.Lock()
	a.dirsStopped = true
	remainingDirs := a.openDirs
	a.openDirs = make(map[uint64]*openDirStream)
	a.dirsMu.Unlock()
	if a.dirTracker != nil {
		for _, stream := range remainingDirs {
			if stream != nil && stream.dirTracked {
				a.dirTracker.ReleaseDirHandle(stream.ino)
			}
		}
	}

	if a.pinner != nil {
		a.pinMu.Lock()
		a.pinStopped = true
		for ino, count := range a.pinnedDirs {
			for range count {
				a.pinner.UnpinIno(ino)
			}
		}
		clear(a.pinnedDirs)
		for ino := range a.pinnedLookups {
			a.pinner.UnpinIno(ino)
		}
		clear(a.pinnedLookups)
		a.pinMu.Unlock()
	}

	stopErr := a.fs.Stop(ctx)
	if drainErr != nil {
		a.cfg.Logger.Warn("fuse adapter drain failed during stop", zap.Error(drainErr))
		return drainErr
	}
	return stopErr
}

// OnUnmount satisfies gofuse.RawFileSystem.
func (a *Adapter) OnUnmount() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_ = a.Stop(ctx)
}

// HandleCount returns the number of currently open file handles.
func (a *Adapter) HandleCount() int {
	a.filesMu.RLock()
	defer a.filesMu.RUnlock()
	return len(a.openFiles)
}

// DirCount returns the number of currently open directory handles.
func (a *Adapter) DirCount() int {
	a.dirsMu.RLock()
	defer a.dirsMu.RUnlock()
	return len(a.openDirs)
}

// PerfCounters returns the adapter's performance counter set (may be nil).
func (a *Adapter) PerfCounters() *perf.Counters { return a.cfg.Perf }

/* Conversion Helpers */

func toStatus(err error) gofuse.Status {
	if err == nil {
		return gofuse.OK
	}
	if errors.Is(err, inofs.ErrNoAttr) {
		return gofuse.ENOATTR
	}
	return gofuse.Status(inofs.ToErrno(err))
}

// Only a FUSE interrupt on this request makes a locally canceled read retryable.
func readStatus(cancel <-chan struct{}, err error) gofuse.Status {
	st := toStatus(err)
	if st == gofuse.Status(syscall.ECANCELED) && reqContext(cancel).Err() != nil && errors.Is(err, inofs.ErrLocalCanceled) {
		return gofuse.EINTR
	}
	return st
}

func setFuseTime(sec *uint64, nsec *uint32, t time.Time) {
	if t.IsZero() {
		return
	}
	s := t.Unix()
	if s < 0 {
		s = 0
	}
	*sec = uint64(s)
	*nsec = uint32(t.Nanosecond())
}

func (a *Adapter) fillAttr(attr inofs.Attr, out *gofuse.Attr) {
	out.Ino = attr.Ino
	if attr.Size > 0 {
		out.Size = uint64(attr.Size)
	} else {
		out.Size = 0
	}
	blocks := attr.Blocks
	if blocks == 0 && attr.Size > 0 {
		blocks = inofs.CalcBlocks(attr.Size)
	}
	if blocks > 0 {
		out.Blocks = uint64(blocks)
	} else {
		out.Blocks = 0
	}
	out.Mode = attr.FullMode()
	out.Nlink = attr.Nlink
	out.Rdev = attr.Rdev
	out.Blksize = 4096

	uid := attr.UID
	gid := attr.GID
	if !attr.HasOwner {
		if uid == 0 && a.cfg.DefaultUID != nil {
			uid = *a.cfg.DefaultUID
		}
		if gid == 0 && a.cfg.DefaultGID != nil {
			gid = *a.cfg.DefaultGID
		}
	}
	out.Owner = gofuse.Owner{Uid: uid, Gid: gid}

	setFuseTime(&out.Atime, &out.Atimensec, attr.Atime)
	setFuseTime(&out.Mtime, &out.Mtimensec, attr.Mtime)
	setFuseTime(&out.Ctime, &out.Ctimensec, attr.Ctime)
}

func (a *Adapter) fillEntryOut(attr inofs.Attr, out *gofuse.EntryOut) {
	out.NodeId = attr.Ino
	out.Generation = 0
	out.SetEntryTimeout(a.cfg.EntryTTL)
	out.SetAttrTimeout(a.cfg.AttrTTL)
	a.fillAttr(attr, &out.Attr)
}

func (a *Adapter) fillAttrOut(attr inofs.Attr, out *gofuse.AttrOut) {
	out.SetTimeout(a.cfg.AttrTTL)
	a.fillAttr(attr, &out.Attr)
}

func openOutFlagsFor(goos string, keepCache, directOpen, writable, directIOMmap bool) uint32 {
	if goos == "linux" && directOpen && directIOMmap {
		// Only set FOPEN_DIRECT_IO (+ FOPEN_PARALLEL_DIRECT_WRITES) when
		// CAP_DIRECT_IO_ALLOW_MMAP (Linux 6.6+) has been negotiated:
		//   1. Preserves mmap(MAP_SHARED) on FOPEN_DIRECT_IO handles (kernels
		//      without CAP_DIRECT_IO_ALLOW_MMAP reject MAP_SHARED with ENODEV).
		//   2. Guarantees fuse_direct_io flushes dirty page-cache pages
		//      (filemap_write_and_wait_range, upstream commit 1ce120dcefc)
		//      before direct reads/writes when --kernel-writeback-cache is on.
		//   3. Pairs FOPEN_DIRECT_IO with FOPEN_PARALLEL_DIRECT_WRITES so
		//      Linux >= 6.12 retains parallel direct writes (fs/fuse/iomode.c),
		//      and keeps FOPEN_DIRECT_IO on read-only O_DIRECT opens so they do
		//      not enter FUSE_I_CACHE_IO_MODE.
		var flags uint32 = gofuse.FOPEN_DIRECT_IO
		if writable {
			flags |= gofuse.FOPEN_PARALLEL_DIRECT_WRITES
		}
		return flags
	}
	if keepCache {
		return gofuse.FOPEN_KEEP_CACHE
	}
	return 0
}

func (a *Adapter) openOutFlags(inFlags uint32) uint32 {
	directOpen := directOpenFlag != 0 && inFlags&directOpenFlag != 0
	writable := !a.cfg.ReadOnly && inofs.IsWriteFlags(inFlags)
	return openOutFlagsFor(runtime.GOOS, *a.cfg.KeepCache, directOpen, writable, a.directIOAllowMmap.Load())
}

func (a *Adapter) openDirOutFlags() uint32 {
	if a.cfg.Exclusive && *a.cfg.KeepCache {
		return gofuse.FOPEN_KEEP_CACHE | gofuse.FOPEN_CACHE_DIR
	}
	return 0
}

func (a *Adapter) allocFH() uint64 {
	return a.nextFH.Add(1)
}

func (a *Adapter) record(op string, start time.Time, status gofuse.Status, n uint64) {
	a.cfg.Perf.RecordFuseOpByName(op, status, time.Since(start), n)
}

/* Metadata and Namespace Syscalls */

func (a *Adapter) notifyEntryLookupWithReceipt(parent, child uint64, name string, receipt *inofs.LookupPinReceipt) {
	if child <= inofs.RootIno {
		return
	}
	prePinned := receipt.Take(child)
	if a.pinner != nil {
		a.pinMu.Lock()
		switch {
		case a.pinStopped:
			if prePinned {
				a.pinner.UnpinIno(child)
			}
		case a.pinnedLookups[child] == 0:
			if !prePinned {
				a.pinner.PinIno(child)
			}
			a.pinnedLookups[child] = 1
		default:
			a.pinnedLookups[child]++
			if prePinned {
				a.pinner.UnpinIno(child)
			}
		}
		a.pinMu.Unlock()
	}
	if a.cfg.OnEntryLookup != nil {
		a.cfg.OnEntryLookup(parent, child, name)
	}
}

func (a *Adapter) Lookup(cancel <-chan struct{}, header *gofuse.InHeader, name string, out *gofuse.EntryOut) gofuse.Status {
	start := time.Now()
	snapGen, snapReset, busy := a.snapshotDirMut(header.NodeId)
	snapWriteSeq, snapWriteReset := a.snapshotInoWrite()
	receipt := inofs.NewLookupPinReceipt()
	defer receipt.ReleaseAll(a.pinner)
	ctx := inofs.WithLookupPin(reqContextWithHeader(cancel, header), receipt)
	attr, err := a.fs.Lookup(ctx, header.NodeId, name)
	unchanged := !busy && a.dirMutUnchanged(header.NodeId, snapGen, snapReset)
	if err != nil {
		if errors.Is(err, inofs.ErrNotFound) && a.cfg.NegEntryTTL > 0 && unchanged {
			out.NodeId = 0
			out.SetEntryTimeout(a.cfg.NegEntryTTL)
		}
		st := readStatus(cancel, err)
		a.record("lookup", start, st, 0)
		return st
	}
	a.fillEntryOut(attr, out)
	if !unchanged {
		out.SetEntryTimeout(0)
	}
	if !a.inoWriteUnchanged(attr.Ino, snapWriteSeq, snapWriteReset) {
		out.SetAttrTimeout(0)
	}
	a.notifyEntryLookupWithReceipt(header.NodeId, attr.Ino, name, receipt)
	a.record("lookup", start, gofuse.OK, 0)
	return gofuse.OK
}

func (a *Adapter) Forget(nodeid, nlookup uint64) {
	if a.pinner != nil && nodeid > inofs.RootIno && nlookup > 0 {
		a.pinMu.Lock()
		if cur := a.pinnedLookups[nodeid]; cur > 0 {
			if nlookup >= cur {
				delete(a.pinnedLookups, nodeid)
				a.pinner.UnpinIno(nodeid)
			} else {
				a.pinnedLookups[nodeid] = cur - nlookup
			}
		}
		a.pinMu.Unlock()
	}
	if a.cfg.OnForget != nil {
		a.cfg.OnForget(nodeid, nlookup)
	}
}

func (a *Adapter) GetAttr(cancel <-chan struct{}, input *gofuse.GetAttrIn, out *gofuse.AttrOut) gofuse.Status {
	start := time.Now()
	snapWriteSeq, snapWriteReset := a.snapshotInoWrite()
	attr, err := a.fs.GetAttr(reqContextWithHeader(cancel, &input.InHeader), input.NodeId)
	if err != nil {
		st := readStatus(cancel, err)
		a.record("getattr", start, st, 0)
		return st
	}
	a.fillAttrOut(attr, out)
	if !a.inoWriteUnchanged(input.NodeId, snapWriteSeq, snapWriteReset) {
		out.SetTimeout(0)
	}
	a.record("getattr", start, gofuse.OK, 0)
	return gofuse.OK
}

func (a *Adapter) SetAttr(cancel <-chan struct{}, input *gofuse.SetAttrIn, out *gofuse.AttrOut) gofuse.Status {
	start := time.Now()
	if a.cfg.ReadOnly {
		a.record("setattr", start, gofuse.EROFS, 0)
		return gofuse.EROFS
	}
	const chownPreserveID = ^uint32(0)
	var req inofs.SetAttrRequest
	if mode, ok := input.GetMode(); ok {
		req.Mode = &mode
	}
	if uid, ok := input.GetUID(); ok && uid != chownPreserveID {
		req.UID = &uid
	}
	if gid, ok := input.GetGID(); ok && gid != chownPreserveID {
		req.GID = &gid
	}
	if sz, ok := input.GetSize(); ok {
		if sz > math.MaxInt64 {
			a.record("setattr", start, gofuse.EINVAL, 0)
			return gofuse.EINVAL
		}
		s := int64(sz)
		req.Size = &s
	}
	if input.Valid&gofuse.FATTR_ATIME_NOW != 0 {
		now := time.Now()
		req.Atime = &now
		req.AtimeNow = true
	} else if at, ok := input.GetATime(); ok {
		req.Atime = &at
	}
	if input.Valid&gofuse.FATTR_MTIME_NOW != 0 {
		now := time.Now()
		req.Mtime = &now
		req.MtimeNow = true
	} else if mt, ok := input.GetMTime(); ok {
		req.Mtime = &mt
	}
	if ct, ok := input.GetCTime(); ok {
		req.Ctime = &ct
	}
	if input.Valid&gofuse.FATTR_KILL_SUIDGID != 0 {
		req.KillSUIDGID = true
	}
	req.ByFH = input.Valid&gofuse.FATTR_FH != 0 || input.Fh != 0

	defer a.beginInoWrite(input.NodeId)()
	attr, err := a.fs.SetAttr(reqContextWithHeader(cancel, &input.InHeader), input.NodeId, req)
	if err != nil {
		st := toStatus(err)
		a.record("setattr", start, st, 0)
		return st
	}
	a.fillAttrOut(attr, out)
	a.record("setattr", start, gofuse.OK, 0)
	return gofuse.OK
}

func (a *Adapter) Mknod(cancel <-chan struct{}, input *gofuse.MknodIn, name string, out *gofuse.EntryOut) gofuse.Status {
	start := time.Now()
	if a.cfg.ReadOnly {
		a.record("mknod", start, gofuse.EROFS, 0)
		return gofuse.EROFS
	}
	defer a.beginDirMut(input.NodeId)()
	receipt := inofs.NewLookupPinReceipt()
	defer receipt.ReleaseAll(a.pinner)
	ctx := inofs.WithLookupPin(reqContextWithHeader(cancel, &input.InHeader), receipt)
	mode := (input.Mode & syscall.S_IFMT) | ((input.Mode &^ input.Umask) & 0o7777)

	var (
		attr inofs.Attr
		err  error
	)
	if sfs, ok := inofs.As[inofs.SpecialFS](a.fs); ok {
		attr, err = sfs.Mknod(ctx, input.NodeId, name, mode, input.Rdev)
	} else if inofs.KindFromMode(mode) == inofs.KindRegular {
		var f inofs.File
		attr, f, err = a.fs.Create(ctx, input.NodeId, name, mode&0o7777, uint32(syscall.O_RDWR|syscall.O_CREAT|syscall.O_EXCL))
		if err == nil && f != nil {
			_ = f.Release(ctx)
		}
	} else {
		err = inofs.ErrNoSys
	}
	if err != nil {
		st := toStatus(err)
		a.record("mknod", start, st, 0)
		return st
	}
	a.bumpInoWrite(attr.Ino)
	a.fillEntryOut(attr, out)
	a.notifyEntryLookupWithReceipt(input.NodeId, attr.Ino, name, receipt)
	a.record("mknod", start, gofuse.OK, 0)
	return gofuse.OK
}

func (a *Adapter) Mkdir(cancel <-chan struct{}, input *gofuse.MkdirIn, name string, out *gofuse.EntryOut) gofuse.Status {
	start := time.Now()
	if a.cfg.ReadOnly {
		a.record("mkdir", start, gofuse.EROFS, 0)
		return gofuse.EROFS
	}
	defer a.beginDirMut(input.NodeId)()
	receipt := inofs.NewLookupPinReceipt()
	defer receipt.ReleaseAll(a.pinner)
	ctx := inofs.WithLookupPin(reqContextWithHeader(cancel, &input.InHeader), receipt)
	mode := (input.Mode &^ input.Umask) & 0o7777
	attr, err := a.fs.Mkdir(ctx, input.NodeId, name, mode)
	if err != nil {
		st := toStatus(err)
		a.record("mkdir", start, st, 0)
		return st
	}
	a.fillEntryOut(attr, out)
	a.notifyEntryLookupWithReceipt(input.NodeId, attr.Ino, name, receipt)
	a.record("mkdir", start, gofuse.OK, 0)
	return gofuse.OK
}

func (a *Adapter) Unlink(cancel <-chan struct{}, header *gofuse.InHeader, name string) gofuse.Status {
	start := time.Now()
	if a.cfg.ReadOnly {
		a.record("unlink", start, gofuse.EROFS, 0)
		return gofuse.EROFS
	}
	defer a.beginDirMut(header.NodeId)()
	st := toStatus(a.fs.Unlink(reqContextWithHeader(cancel, header), header.NodeId, name))
	a.record("unlink", start, st, 0)
	return st
}

func (a *Adapter) Rmdir(cancel <-chan struct{}, header *gofuse.InHeader, name string) gofuse.Status {
	start := time.Now()
	if a.cfg.ReadOnly {
		a.record("rmdir", start, gofuse.EROFS, 0)
		return gofuse.EROFS
	}
	defer a.beginDirMut(header.NodeId)()
	st := toStatus(a.fs.Rmdir(reqContextWithHeader(cancel, header), header.NodeId, name))
	a.record("rmdir", start, st, 0)
	return st
}

func (a *Adapter) Rename(cancel <-chan struct{}, input *gofuse.RenameIn, oldName string, newName string) gofuse.Status {
	start := time.Now()
	if a.cfg.ReadOnly {
		a.record("rename", start, gofuse.EROFS, 0)
		return gofuse.EROFS
	}
	defer a.beginDirMutPair(input.NodeId, input.Newdir)()
	st := toStatus(a.fs.Rename(reqContextWithHeader(cancel, &input.InHeader), input.NodeId, oldName, input.Newdir, newName, input.Flags))
	if st == gofuse.OK {
		a.dirResetGen.Add(1)
	}
	a.record("rename", start, st, 0)
	return st
}

func (a *Adapter) Link(cancel <-chan struct{}, input *gofuse.LinkIn, filename string, out *gofuse.EntryOut) gofuse.Status {
	start := time.Now()
	if a.cfg.ReadOnly {
		a.record("link", start, gofuse.EROFS, 0)
		return gofuse.EROFS
	}
	defer a.beginDirMut(input.NodeId)()
	defer a.beginInoWrite(input.Oldnodeid)()
	receipt := inofs.NewLookupPinReceipt()
	defer receipt.ReleaseAll(a.pinner)
	ctx := inofs.WithLookupPin(reqContextWithHeader(cancel, &input.InHeader), receipt)
	attr, err := a.fs.Link(ctx, input.Oldnodeid, input.NodeId, filename)
	if err != nil {
		st := toStatus(err)
		a.record("link", start, st, 0)
		return st
	}
	a.fillEntryOut(attr, out)
	a.notifyEntryLookupWithReceipt(input.NodeId, attr.Ino, filename, receipt)
	a.record("link", start, gofuse.OK, 0)
	return gofuse.OK
}

func (a *Adapter) Symlink(cancel <-chan struct{}, header *gofuse.InHeader, pointedTo string, linkName string, out *gofuse.EntryOut) gofuse.Status {
	start := time.Now()
	if a.cfg.ReadOnly {
		a.record("symlink", start, gofuse.EROFS, 0)
		return gofuse.EROFS
	}
	defer a.beginDirMut(header.NodeId)()
	receipt := inofs.NewLookupPinReceipt()
	defer receipt.ReleaseAll(a.pinner)
	ctx := inofs.WithLookupPin(reqContextWithHeader(cancel, header), receipt)
	attr, err := a.fs.Symlink(ctx, header.NodeId, linkName, pointedTo)
	if err != nil {
		st := toStatus(err)
		a.record("symlink", start, st, 0)
		return st
	}
	a.fillEntryOut(attr, out)
	a.notifyEntryLookupWithReceipt(header.NodeId, attr.Ino, linkName, receipt)
	a.record("symlink", start, gofuse.OK, 0)
	return gofuse.OK
}

func (a *Adapter) Readlink(cancel <-chan struct{}, header *gofuse.InHeader) ([]byte, gofuse.Status) {
	start := time.Now()
	target, err := a.fs.ReadLink(reqContextWithHeader(cancel, header), header.NodeId)
	if err != nil {
		st := readStatus(cancel, err)
		a.record("readlink", start, st, 0)
		return nil, st
	}
	a.record("readlink", start, gofuse.OK, uint64(len(target)))
	return []byte(target), gofuse.OK
}

func (a *Adapter) Access(cancel <-chan struct{}, input *gofuse.AccessIn) gofuse.Status {
	start := time.Now()
	ctx := reqContextWithHeader(cancel, &input.InHeader)
	if a.cfg.ReadOnly && input.Mask&gofuse.W_OK != 0 {
		if _, err := a.fs.GetAttr(ctx, input.NodeId); err != nil {
			st := readStatus(cancel, err)
			a.record("access", start, st, 0)
			return st
		}
		a.record("access", start, gofuse.EROFS, 0)
		return gofuse.EROFS
	}
	if err := inofs.ForwardAccess(ctx, a.fs, input.NodeId, input.Mask); err != nil {
		st := readStatus(cancel, err)
		a.record("access", start, st, 0)
		return st
	}
	a.record("access", start, gofuse.OK, 0)
	return gofuse.OK
}

/* File Handle and Data I/O Syscalls */

func (a *Adapter) Create(cancel <-chan struct{}, input *gofuse.CreateIn, name string, out *gofuse.CreateOut) gofuse.Status {
	start := time.Now()
	if a.cfg.ReadOnly {
		a.record("create", start, gofuse.EROFS, 0)
		return gofuse.EROFS
	}
	defer a.beginDirMut(input.NodeId)()
	receipt := inofs.NewLookupPinReceipt()
	defer receipt.ReleaseAll(a.pinner)
	ctx := inofs.WithLookupPin(reqContextWithHeader(cancel, &input.InHeader), receipt)
	mode := (input.Mode &^ input.Umask) & 0o7777
	attr, f, err := a.fs.Create(ctx, input.NodeId, name, mode, input.Flags)
	if err != nil {
		if int(input.Flags)&os.O_TRUNC != 0 && int(input.Flags)&os.O_EXCL == 0 {
			a.resetInoWrites()
		}
		st := toStatus(err)
		a.record("create", start, st, 0)
		return st
	}
	a.bumpInoWrite(attr.Ino)
	openFlags := a.openOutFlags(input.Flags)
	fh := a.allocFH()
	a.filesMu.Lock()
	a.openFiles[fh] = openFileEntry{
		file:      f,
		ino:       attr.Ino,
		directIO:  openFlags&gofuse.FOPEN_DIRECT_IO != 0,
		openFlags: input.Flags,
	}
	a.filesMu.Unlock()

	a.fillEntryOut(attr, &out.EntryOut)
	a.notifyEntryLookupWithReceipt(input.NodeId, attr.Ino, name, receipt)
	out.Fh = fh
	out.OpenFlags = openFlags
	a.record("create", start, gofuse.OK, 0)
	return gofuse.OK
}

func (a *Adapter) Open(cancel <-chan struct{}, input *gofuse.OpenIn, out *gofuse.OpenOut) gofuse.Status {
	start := time.Now()
	if a.cfg.ReadOnly && inofs.IsWriteFlags(input.Flags) {
		a.record("open", start, gofuse.EROFS, 0)
		return gofuse.EROFS
	}
	if int(input.Flags)&os.O_TRUNC != 0 && inofs.IsWriteFlags(input.Flags) {
		defer a.beginInoWrite(input.NodeId)()
	}
	f, err := a.fs.Open(reqContextWithHeader(cancel, &input.InHeader), input.NodeId, input.Flags)
	if err != nil {
		st := readStatus(cancel, err)
		a.record("open", start, st, 0)
		return st
	}
	openFlags := a.openOutFlags(input.Flags)
	fh := a.allocFH()
	a.filesMu.Lock()
	a.openFiles[fh] = openFileEntry{
		file:      f,
		ino:       input.NodeId,
		directIO:  openFlags&gofuse.FOPEN_DIRECT_IO != 0,
		openFlags: input.Flags,
	}
	a.filesMu.Unlock()

	out.Fh = fh
	out.OpenFlags = openFlags
	a.record("open", start, gofuse.OK, 0)
	return gofuse.OK
}

func (a *Adapter) lookupFile(fh uint64) (openFileEntry, bool) {
	if fh == 0 {
		return openFileEntry{}, false
	}
	a.filesMu.RLock()
	entry, ok := a.openFiles[fh]
	a.filesMu.RUnlock()
	return entry, ok
}

func (a *Adapter) Read(cancel <-chan struct{}, input *gofuse.ReadIn, buf []byte) (gofuse.ReadResult, gofuse.Status) {
	start := time.Now()
	ctx := reqContextWithHeader(cancel, &input.InHeader)
	if input.Offset > math.MaxInt64 {
		a.record("read", start, gofuse.EINVAL, 0)
		return nil, gofuse.EINVAL
	}
	var (
		n   int
		err error
	)
	if entry, ok := a.lookupFile(input.Fh); ok {
		if fdp, hasFD := entry.file.(inofs.BackingFDProvider); hasFD {
			if fd, valid := fdp.BackingFD(); valid {
				if cerr := ctx.Err(); cerr != nil {
					st := toStatus(cerr)
					a.record("read", start, st, 0)
					return nil, st
				}
				sz := len(buf)
				if input.Size > 0 && (sz == 0 || uint64(sz) > uint64(input.Size)) {
					if uint64(input.Size) > uint64(math.MaxInt) {
						sz = math.MaxInt
					} else {
						sz = int(input.Size)
					}
				}
				a.record("read", start, gofuse.OK, uint64(sz))
				return gofuse.ReadResultFd(fd, int64(input.Offset), sz), gofuse.OK
			}
		}
		n, err = entry.file.ReadAt(ctx, int64(input.Offset), buf)
	} else {
		n, err = a.fs.ReadAt(ctx, input.NodeId, int64(input.Offset), buf)
	}
	if err != nil {
		st := readStatus(cancel, err)
		a.record("read", start, st, 0)
		return nil, st
	}
	a.record("read", start, gofuse.OK, uint64(n))
	return gofuse.ReadResultData(buf[:n]), gofuse.OK
}

func (a *Adapter) Write(cancel <-chan struct{}, input *gofuse.WriteIn, data []byte) (uint32, gofuse.Status) {
	start := time.Now()
	if a.cfg.ReadOnly {
		a.record("write", start, gofuse.EROFS, 0)
		return 0, gofuse.EROFS
	}
	if input.Offset > math.MaxInt64 {
		a.record("write", start, gofuse.EINVAL, 0)
		return 0, gofuse.EINVAL
	}
	ctx := reqContextWithHeader(cancel, &input.InHeader)
	entry, ok := a.lookupFile(input.Fh)
	ino := input.NodeId
	if ino == 0 && ok {
		ino = entry.ino
	}
	defer a.beginInoWrite(ino)()
	var (
		n   int
		err error
	)
	if ok {
		n, err = entry.file.WriteAt(ctx, int64(input.Offset), data)
	} else {
		n, err = a.fs.WriteAt(ctx, input.NodeId, int64(input.Offset), data)
	}
	if err != nil {
		st := toStatus(err)
		a.record("write", start, st, 0)
		return 0, st
	}
	// On Linux FOPEN_DIRECT_IO handles, fuse_direct_write_iter does not call
	// generic_write_sync; enforce the durability barrier here whenever O_SYNC
	// or O_DSYNC (including RWF_SYNC/RWF_DSYNC propagated in WriteIn.Flags) is
	// active on the handle/write.
	if ok && entry.directIO && n > 0 {
		syncFlags := input.Flags | entry.openFlags
		if hasSyncWriteFlag(syncFlags) {
			dataSync := !hasFullSyncFlag(syncFlags)
			if serr := entry.file.Fsync(ctx, dataSync); serr != nil {
				st := toStatus(serr)
				a.record("write", start, st, 0)
				return 0, st
			}
		}
	}
	a.record("write", start, gofuse.OK, uint64(n))
	return uint32(n), gofuse.OK
}

func (a *Adapter) Flush(cancel <-chan struct{}, input *gofuse.FlushIn) gofuse.Status {
	start := time.Now()
	ctx := reqContextWithHeader(cancel, &input.InHeader)
	if input.LockOwner != 0 {
		if lfs, ok := inofs.As[inofs.LockFS](a.fs); ok {
			_ = lfs.SetLk(ctx, input.NodeId, inofs.FileLock{
				Start: 0,
				End:   math.MaxUint64,
				Type:  inofs.LockUnlock,
				Owner: input.LockOwner,
			}, false)
		}
	}
	entry, ok := a.lookupFile(input.Fh)
	ino := input.NodeId
	if ino == 0 && ok {
		ino = entry.ino
	}
	defer a.beginInoWrite(ino)()
	var err error
	if ok {
		err = entry.file.Flush(ctx)
	} else {
		err = a.fs.Flush(ctx, input.NodeId)
	}
	st := toStatus(err)
	a.record("flush", start, st, 0)
	return st
}

func (a *Adapter) Fsync(cancel <-chan struct{}, input *gofuse.FsyncIn) gofuse.Status {
	start := time.Now()
	ctx := reqContextWithHeader(cancel, &input.InHeader)
	dataSync := input.FsyncFlags&1 != 0
	entry, ok := a.lookupFile(input.Fh)
	ino := input.NodeId
	if ino == 0 && ok {
		ino = entry.ino
	}
	defer a.beginInoWrite(ino)()
	var err error
	if ok {
		err = entry.file.Fsync(ctx, dataSync)
	} else {
		err = a.fs.Fsync(ctx, input.NodeId, dataSync)
	}
	st := toStatus(err)
	a.record("fsync", start, st, 0)
	return st
}

func (a *Adapter) Release(cancel <-chan struct{}, input *gofuse.ReleaseIn) {
	start := time.Now()
	ctx := reqContextWithHeader(cancel, &input.InHeader)
	if input.LockOwner != 0 {
		if lfs, ok := inofs.As[inofs.LockFS](a.fs); ok {
			_ = lfs.SetLk(ctx, input.NodeId, inofs.FileLock{
				Start: 0,
				End:   math.MaxUint64,
				Type:  inofs.LockUnlock,
				Owner: input.LockOwner,
			}, false)
		}
	}
	a.filesMu.Lock()
	entry, ok := a.openFiles[input.Fh]
	delete(a.openFiles, input.Fh)
	a.filesMu.Unlock()

	var st gofuse.Status
	if ok {
		st = toStatus(entry.file.Release(ctx))
	}
	a.record("release", start, st, 0)
}

func (a *Adapter) Fallocate(cancel <-chan struct{}, input *gofuse.FallocateIn) gofuse.Status {
	if a.cfg.ReadOnly {
		return gofuse.EROFS
	}
	if input.Offset > math.MaxInt64 || input.Length > math.MaxInt64 {
		return gofuse.EINVAL
	}
	defer a.beginInoWrite(input.NodeId)()
	return toStatus(inofs.ForwardFallocate(reqContextWithHeader(cancel, &input.InHeader), a.fs, input.NodeId, int64(input.Offset), int64(input.Length), input.Mode))
}

func (a *Adapter) CopyFileRange(cancel <-chan struct{}, input *gofuse.CopyFileRangeIn) (uint32, gofuse.Status) {
	if a.cfg.ReadOnly {
		return 0, gofuse.EROFS
	}
	if input.Flags != 0 {
		return 0, gofuse.EINVAL
	}
	cr, ok := a.fs.(inofs.CopyRangeFS)
	if !ok {
		return 0, gofuse.ENOSYS
	}
	if input.OffIn > math.MaxInt64 || input.OffOut > math.MaxInt64 {
		return 0, gofuse.EINVAL
	}
	if input.Len == 0 {
		return 0, gofuse.OK
	}
	defer a.beginInoWrite(input.NodeIdOut)()
	reqLen := input.Len
	if reqLen > math.MaxUint32 {
		reqLen = math.MaxUint32
	}
	n, err := cr.CopyFileRange(reqContextWithHeader(cancel, &input.InHeader), input.NodeId, int64(input.OffIn), input.NodeIdOut, int64(input.OffOut), int64(reqLen))
	if err != nil {
		return 0, toStatus(err)
	}
	if n < 0 {
		n = 0
	}
	if n > math.MaxUint32 {
		n = math.MaxUint32
	}
	return uint32(n), gofuse.OK
}

func (a *Adapter) Lseek(cancel <-chan struct{}, in *gofuse.LseekIn, out *gofuse.LseekOut) gofuse.Status {
	lf, ok := a.fs.(inofs.LseekFS)
	if !ok {
		return gofuse.ENOSYS
	}
	if in.Offset > math.MaxInt64 {
		return gofuse.EINVAL
	}
	whence := int(in.Whence)
	if whence != inofs.SeekData && whence != inofs.SeekHole {
		return gofuse.EINVAL
	}
	off, err := lf.Lseek(reqContextWithHeader(cancel, &in.InHeader), in.NodeId, int64(in.Offset), whence)
	if err != nil {
		return readStatus(cancel, err)
	}
	if off < 0 {
		return gofuse.EIO
	}
	out.Offset = uint64(off)
	return gofuse.OK
}

/* Directory Syscalls */

func (a *Adapter) resolveParentIno(ctx context.Context, ino uint64) uint64 {
	if ino == inofs.RootIno {
		return ino
	}
	if pAttr, perr := a.fs.Lookup(ctx, ino, ".."); perr == nil {
		return pAttr.Ino
	}
	return ino
}

// loadDirInitial fetches either the first page (when the top a.fs directly
// implements inofs.DirStreamFS) or the full directory listing (for overlay
// layers that merge planes via ReadDir). Never uses inofs.As, which would
// bypass upper overlay layers.
func (a *Adapter) loadDirInitial(ctx context.Context, ino uint64) (dirInitialSnapshot, error) {
	snapGen, snapReset, busy := a.snapshotDirMut(ino)
	snapWriteSeq, snapWriteReset := a.snapshotInoWrite()
	if ds, ok := a.fs.(inofs.DirStreamFS); ok {
		page, err := ds.ReadDirPage(ctx, ino, "", a.cfg.DirPageSize)
		if err != nil {
			return dirInitialSnapshot{}, err
		}
		parentIno := a.resolveParentIno(ctx, ino)
		entries := make([]inofs.DirEntry, 0, len(page.Entries)+2)
		entries = append(entries,
			inofs.DirEntry{Ino: ino, Name: ".", Kind: inofs.KindDir},
			inofs.DirEntry{Ino: parentIno, Name: "..", Kind: inofs.KindDir},
		)
		entries = append(entries, page.Entries...)
		fresh := !busy && a.dirMutUnchanged(ino, snapGen, snapReset)
		return dirInitialSnapshot{
			entries:        entries,
			nextCursor:     page.NextCursor,
			exhausted:      page.NextCursor == "",
			streaming:      true,
			snapGen:        snapGen,
			snapReset:      snapReset,
			snapWriteSeq:   snapWriteSeq,
			snapWriteReset: snapWriteReset,
			entriesFresh:   fresh,
		}, nil
	}

	children, err := a.fs.ReadDir(ctx, ino)
	if err != nil {
		return dirInitialSnapshot{}, err
	}
	parentIno := a.resolveParentIno(ctx, ino)
	entries := make([]inofs.DirEntry, 0, len(children)+2)
	entries = append(entries,
		inofs.DirEntry{Ino: ino, Name: ".", Kind: inofs.KindDir},
		inofs.DirEntry{Ino: parentIno, Name: "..", Kind: inofs.KindDir},
	)
	entries = append(entries, children...)
	fresh := !busy && a.dirMutUnchanged(ino, snapGen, snapReset)
	return dirInitialSnapshot{
		entries:        entries,
		nextCursor:     "",
		exhausted:      true,
		streaming:      false,
		snapGen:        snapGen,
		snapReset:      snapReset,
		snapWriteSeq:   snapWriteSeq,
		snapWriteReset: snapWriteReset,
		entriesFresh:   fresh,
	}, nil
}

func (a *Adapter) rewindDirStreamLocked(ctx context.Context, stream *openDirStream) error {
	snap, err := a.loadDirInitial(ctx, stream.ino)
	if err != nil {
		return err
	}
	stream.entries = snap.entries
	stream.nextCursor = snap.nextCursor
	stream.cursors, stream.names, stream.cursorErr = nil, nil, nil
	stream.exhausted = snap.exhausted
	stream.streaming = snap.streaming
	stream.snapGen = snap.snapGen
	stream.snapReset = snap.snapReset
	stream.snapWriteSeq = snap.snapWriteSeq
	stream.snapWriteReset = snap.snapWriteReset
	stream.entriesFresh = snap.entriesFresh
	stream.stale = false
	return nil
}

func (a *Adapter) ensureDirIndexLocked(ctx context.Context, stream *openDirStream, idx int) (bool, error) {
	for idx >= len(stream.entries) && !stream.exhausted {
		ds, ok := a.fs.(inofs.DirStreamFS)
		if !ok {
			stream.exhausted = true
			break
		}
		prevCursor := stream.nextCursor
		var page inofs.DirPage
		var err error
		if router, ok := ds.(*published.Router); ok && inofs.IsPublishedIno(stream.ino) {
			if stream.cursorErr != nil {
				return false, stream.cursorErr
			}
			if stream.cursors == nil {
				stream.cursors = make(map[string]bool)
				stream.names = make(map[string]bool, len(stream.entries))
				for _, entry := range stream.entries {
					stream.names[entry.Name] = true
				}
			}
			stream.cursors[prevCursor] = true
			page, err = router.ReadDirPageInStream(ctx, stream.ino, prevCursor, a.cfg.DirPageSize, stream.cursors, stream.names)
			var protocol *client.PublishedError
			if errors.As(err, &protocol) && protocol.Kind == client.PublishedErrorProtocol {
				// A partial reply can mask this error until the next read.
				stream.cursorErr = err
			}
		} else {
			page, err = ds.ReadDirPage(ctx, stream.ino, prevCursor, a.cfg.DirPageSize)
		}
		if err != nil {
			return false, err
		}
		if stream.entriesFresh && !a.dirMutUnchanged(stream.ino, stream.snapGen, stream.snapReset) {
			stream.entriesFresh = false
		}
		if stream.names != nil {
			for _, entry := range page.Entries {
				stream.names[entry.Name] = true
			}
		}
		stream.entries = append(stream.entries, page.Entries...)
		stream.nextCursor = page.NextCursor
		if page.NextCursor == "" || (len(page.Entries) == 0 && page.NextCursor == prevCursor) {
			stream.exhausted = true
		}
	}
	return idx < len(stream.entries), nil
}

func (a *Adapter) lookupDirStream(fh uint64) (*openDirStream, bool) {
	a.dirsMu.RLock()
	stream, ok := a.openDirs[fh]
	a.dirsMu.RUnlock()
	return stream, ok
}

func (a *Adapter) OpenDir(cancel <-chan struct{}, input *gofuse.OpenIn, out *gofuse.OpenOut) gofuse.Status {
	start := time.Now()
	ctx := reqContextWithHeader(cancel, &input.InHeader)
	if !a.cfg.DefaultPermissions {
		if err := inofs.ForwardAccess(ctx, a.fs, input.NodeId, inofs.AccessR); err != nil {
			st := readStatus(cancel, err)
			a.record("opendir", start, st, 0)
			return st
		}
	}
	snap, err := a.loadDirInitial(ctx, input.NodeId)
	if err != nil {
		st := readStatus(cancel, err)
		a.record("opendir", start, st, 0)
		return st
	}
	dirTracked := false
	if a.dirTracker != nil {
		if err := a.dirTracker.OpenDirHandle(ctx, input.NodeId); err != nil {
			st := readStatus(cancel, err)
			a.record("opendir", start, st, 0)
			return st
		}
		dirTracked = true
	}

	stream := &openDirStream{
		ino:            input.NodeId,
		entries:        snap.entries,
		nextCursor:     snap.nextCursor,
		exhausted:      snap.exhausted,
		streaming:      snap.streaming,
		dirTracked:     dirTracked,
		snapGen:        snap.snapGen,
		snapReset:      snap.snapReset,
		snapWriteSeq:   snap.snapWriteSeq,
		snapWriteReset: snap.snapWriteReset,
		entriesFresh:   snap.entriesFresh,
	}
	if a.pinner != nil && input.NodeId > inofs.RootIno {
		a.pinMu.Lock()
		if !a.pinStopped {
			if a.pinnedDirs == nil {
				a.pinnedDirs = make(map[uint64]int)
			}
			a.pinner.PinIno(input.NodeId)
			a.pinnedDirs[input.NodeId]++
			stream.pinned = true
		}
		a.pinMu.Unlock()
	}

	fh := a.allocFH()
	a.dirsMu.Lock()
	if a.dirsStopped {
		a.dirsMu.Unlock()
		if stream.dirTracked && a.dirTracker != nil {
			a.dirTracker.ReleaseDirHandle(stream.ino)
		}
		if stream.pinned && a.pinner != nil {
			a.pinMu.Lock()
			if !a.pinStopped && a.pinnedDirs[stream.ino] > 0 {
				if a.pinnedDirs[stream.ino] == 1 {
					delete(a.pinnedDirs, stream.ino)
				} else {
					a.pinnedDirs[stream.ino]--
				}
				a.pinner.UnpinIno(stream.ino)
			}
			a.pinMu.Unlock()
		}
		a.record("opendir", start, gofuse.EIO, 0)
		return gofuse.EIO
	}
	a.openDirs[fh] = stream
	a.dirsMu.Unlock()

	out.Fh = fh
	out.OpenFlags = a.openDirOutFlags()
	a.record("opendir", start, gofuse.OK, 0)
	return gofuse.OK
}

func (a *Adapter) ReadDir(cancel <-chan struct{}, input *gofuse.ReadIn, out *gofuse.DirEntryList) gofuse.Status {
	start := time.Now()
	stream, ok := a.lookupDirStream(input.Fh)
	if !ok {
		a.record("readdir", start, gofuse.EBADF, 0)
		return gofuse.EBADF
	}

	ctx := reqContextWithHeader(cancel, &input.InHeader)
	stream.mu.Lock()
	defer stream.mu.Unlock()

	if input.Offset > uint64(math.MaxInt) {
		a.record("readdir", start, gofuse.OK, 0)
		return gofuse.OK
	}
	if stream.stale || (input.Offset == 0 && (stream.hasRead || !stream.entriesFresh || !a.dirMutUnchanged(stream.ino, stream.snapGen, stream.snapReset))) {
		if err := a.rewindDirStreamLocked(ctx, stream); err != nil {
			st := readStatus(cancel, err)
			a.record("readdir", start, st, 0)
			return st
		}
	}

	added := 0
	for idx := int(input.Offset); ; idx++ {
		avail, err := a.ensureDirIndexLocked(ctx, stream, idx)
		if err != nil {
			if added > 0 {
				break
			}
			st := readStatus(cancel, err)
			a.record("readdir", start, st, 0)
			return st
		}
		if !avail {
			break
		}
		e := stream.entries[idx]
		ok := out.AddDirEntry(gofuse.DirEntry{
			Ino:  e.Ino,
			Name: e.Name,
			Mode: e.Kind.SIFMT(),
			Off:  uint64(idx + 1),
		})
		if !ok {
			break
		}
		added++
	}
	stream.hasRead = true
	a.record("readdir", start, gofuse.OK, 0)
	return gofuse.OK
}

type pendingDirPlusEntry struct {
	entryOut  *gofuse.EntryOut
	parentIno uint64
	ino       uint64
	name      string
	receipt   *inofs.LookupPinReceipt
	snapSeq   uint64
	snapReset uint64
}

func (a *Adapter) ReadDirPlus(cancel <-chan struct{}, input *gofuse.ReadIn, out *gofuse.DirEntryList) gofuse.Status {
	start := time.Now()
	stream, ok := a.lookupDirStream(input.Fh)
	if !ok {
		a.record("readdirplus", start, gofuse.EBADF, 0)
		return gofuse.EBADF
	}

	ctx := reqContextWithHeader(cancel, &input.InHeader)
	stream.mu.Lock()
	defer stream.mu.Unlock()

	if input.Offset > uint64(math.MaxInt) {
		a.record("readdirplus", start, gofuse.OK, 0)
		return gofuse.OK
	}
	if stream.stale || (input.Offset == 0 && (stream.hasRead || !stream.entriesFresh || !a.dirMutUnchanged(stream.ino, stream.snapGen, stream.snapReset))) {
		if err := a.rewindDirStreamLocked(ctx, stream); err != nil {
			st := readStatus(cancel, err)
			a.record("readdirplus", start, st, 0)
			return st
		}
	}

	var pending []pendingDirPlusEntry
	added := 0
	for idx := int(input.Offset); ; idx++ {
		avail, err := a.ensureDirIndexLocked(ctx, stream, idx)
		if err != nil {
			if added > 0 {
				break
			}
			st := readStatus(cancel, err)
			a.record("readdirplus", start, st, 0)
			return st
		}
		if !avail {
			break
		}
		e := stream.entries[idx]
		if e.Name == "." || e.Name == ".." {
			entryOut := out.AddDirLookupEntry(gofuse.DirEntry{
				Ino:  e.Ino,
				Name: e.Name,
				Mode: e.Kind.SIFMT(),
				Off:  uint64(idx + 1),
			})
			if entryOut == nil {
				break
			}
			added++
			continue
		}

		// Only populate kernel dcache EntryOut when the directory snapshot is
		// guaranteed unmodified since fetch. Leaving entryOut.NodeId == 0 tells
		// Linux fuse_direntplus_link to return the name to getdents64 without
		// resurrecting deleted/renamed dentries or rolling back inode->i_size.
		allowDcache := stream.entriesFresh && a.dirMutUnchanged(stream.ino, stream.snapGen, stream.snapReset)
		receipt := inofs.NewLookupPinReceipt()
		var (
			attr      inofs.Attr
			snapSeq   uint64
			snapReset uint64
			hasAttr   bool
		)
		if allowDcache {
			attr, snapSeq, snapReset, hasAttr = a.resolveDirPlusAttr(ctx, input.NodeId, stream, e, receipt)
		}

		dirEntry := gofuse.DirEntry{
			Ino:  e.Ino,
			Name: e.Name,
			Mode: e.Kind.SIFMT(),
			Off:  uint64(idx + 1),
		}
		if hasAttr {
			dirEntry.Ino = attr.Ino
			dirEntry.Mode = attr.Kind.SIFMT()
			if attr.Ino != e.Ino {
				attrCopy := attr
				stream.entries[idx].Ino = attr.Ino
				stream.entries[idx].Kind = attr.Kind
				stream.entries[idx].Attr = &attrCopy
			}
		}

		entryOut := out.AddDirLookupEntry(dirEntry)
		if entryOut == nil {
			receipt.ReleaseAll(a.pinner)
			break
		}
		added++
		if hasAttr {
			a.fillEntryOut(attr, entryOut)
			pending = append(pending, pendingDirPlusEntry{
				entryOut:  entryOut,
				parentIno: input.NodeId,
				ino:       attr.Ino,
				name:      e.Name,
				receipt:   receipt,
				snapSeq:   snapSeq,
				snapReset: snapReset,
			})
		} else {
			receipt.ReleaseAll(a.pinner)
		}
	}

	// Revalidate all serialized EntryOuts once no further a.fs.* calls will run
	// in this ReadDirPlus reply so mutations racing while resolving later entries
	// cannot leave earlier entries with stale attributes in kernel cache.
	if len(pending) > 0 {
		dirUnchanged := stream.entriesFresh && a.dirMutUnchanged(stream.ino, stream.snapGen, stream.snapReset)
		if !dirUnchanged {
			stream.entriesFresh = false
		}
		for _, item := range pending {
			if dirUnchanged && a.inoWriteUnchanged(item.ino, item.snapSeq, item.snapReset) {
				a.notifyEntryLookupWithReceipt(item.parentIno, item.ino, item.name, item.receipt)
			} else {
				*item.entryOut = gofuse.EntryOut{}
			}
			item.receipt.ReleaseAll(a.pinner)
		}
	}

	stream.hasRead = true
	a.record("readdirplus", start, gofuse.OK, 0)
	return gofuse.OK
}

func (a *Adapter) resolveDirPlusAttr(
	ctx context.Context,
	parentIno uint64,
	stream *openDirStream,
	e inofs.DirEntry,
	receipt *inofs.LookupPinReceipt,
) (inofs.Attr, uint64, uint64, bool) {
	childIno := e.Ino
	if e.Attr != nil && e.Attr.Ino != 0 {
		childIno = e.Attr.Ino
	}
	// Do not emit EntryOut when this child inode has an in-flight or post-snapshot
	// content/attr mutation: Linux fuse_direntplus_link -> fuse_change_attributes
	// would otherwise roll inode->i_size backwards to the OpenDir snapshot.
	if childIno != 0 && !a.inoWriteUnchanged(childIno, stream.snapWriteSeq, stream.snapWriteReset) {
		return inofs.Attr{}, 0, 0, false
	}

	var (
		attr          inofs.Attr
		hasAttr       bool
		attrSnapSeq   = stream.snapWriteSeq
		attrSnapReset = stream.snapWriteReset
	)
	lookupFresh := func() {
		preWSeq, preWReset := a.snapshotInoWrite()
		if lAttr, lerr := a.fs.Lookup(inofs.WithLookupPin(ctx, receipt), parentIno, e.Name); lerr == nil {
			attr = lAttr
			attrSnapSeq, attrSnapReset = preWSeq, preWReset
			hasAttr = true
		}
	}
	getAttrFresh := func(ino uint64) {
		preWSeq, preWReset := a.snapshotInoWrite()
		if gAttr, gerr := a.fs.GetAttr(ctx, ino); gerr == nil {
			attr = gAttr
			attrSnapSeq, attrSnapReset = preWSeq, preWReset
			hasAttr = true
		}
	}

	if e.Attr != nil && e.Attr.Ino != 0 {
		if e.Attr.Ino > inofs.RootIno {
			if tp, ok := a.pinner.(inofs.TryInodePinner); ok {
				if tp.TryPinIno(e.Attr.Ino) {
					receipt.RecordPinned(e.Attr.Ino)
					attr = *e.Attr
					hasAttr = true
				} else {
					lookupFresh()
				}
			} else {
				attr = *e.Attr
				hasAttr = true
			}
		} else {
			attr = *e.Attr
			hasAttr = true
		}
	} else if e.Ino == 0 {
		lookupFresh()
	} else if e.Ino > inofs.RootIno {
		if tp, ok := a.pinner.(inofs.TryInodePinner); ok {
			if tp.TryPinIno(e.Ino) {
				receipt.RecordPinned(e.Ino)
				getAttrFresh(e.Ino)
			} else {
				lookupFresh()
			}
		} else {
			getAttrFresh(e.Ino)
		}
	} else {
		getAttrFresh(e.Ino)
	}

	if !hasAttr {
		return inofs.Attr{}, 0, 0, false
	}
	if !a.dirMutUnchanged(stream.ino, stream.snapGen, stream.snapReset) {
		stream.entriesFresh = false
		return inofs.Attr{}, 0, 0, false
	}
	if !a.inoWriteUnchanged(attr.Ino, attrSnapSeq, attrSnapReset) {
		return inofs.Attr{}, 0, 0, false
	}
	return attr, attrSnapSeq, attrSnapReset, true
}

func (a *Adapter) ReleaseDir(input *gofuse.ReleaseIn) {
	a.dirsMu.Lock()
	stream := a.openDirs[input.Fh]
	delete(a.openDirs, input.Fh)
	a.dirsMu.Unlock()
	if stream == nil {
		return
	}
	if stream.dirTracked && a.dirTracker != nil {
		a.dirTracker.ReleaseDirHandle(stream.ino)
	}
	if !stream.pinned || a.pinner == nil {
		return
	}
	a.pinMu.Lock()
	if !a.pinStopped && a.pinnedDirs[stream.ino] > 0 {
		if a.pinnedDirs[stream.ino] == 1 {
			delete(a.pinnedDirs, stream.ino)
		} else {
			a.pinnedDirs[stream.ino]--
		}
		a.pinner.UnpinIno(stream.ino)
	}
	a.pinMu.Unlock()
}

// MarkDirsStale forces already-open directory streams for the listed inodes to
// reload the current namespace on their next ReadDir or ReadDirPlus, even when
// the kernel resumes at a non-zero offset. Published target streams are never
// passed here; they keep serving their pinned target generation.
func (a *Adapter) MarkDirsStale(inos []uint64) {
	if a == nil || len(inos) == 0 {
		return
	}
	targets := make(map[uint64]struct{}, len(inos))
	for _, ino := range inos {
		if ino != 0 {
			targets[ino] = struct{}{}
		}
	}
	if len(targets) == 0 {
		return
	}
	a.dirsMu.RLock()
	var streams []*openDirStream
	for _, stream := range a.openDirs {
		if _, ok := targets[stream.ino]; ok {
			streams = append(streams, stream)
		}
	}
	a.dirsMu.RUnlock()
	for _, stream := range streams {
		stream.mu.Lock()
		stream.stale = true
		stream.entriesFresh = false
		stream.mu.Unlock()
	}
}

func (a *Adapter) FsyncDir(cancel <-chan struct{}, input *gofuse.FsyncIn) gofuse.Status {
	start := time.Now()
	st := toStatus(a.fs.FsyncDir(reqContextWithHeader(cancel, &input.InHeader), input.NodeId))
	a.record("fsyncdir", start, st, 0)
	return st
}

/* Extended Attributes, Locks, StatFS, and SyncFS */

func (a *Adapter) GetXAttr(cancel <-chan struct{}, header *gofuse.InHeader, attr string, dest []byte) (uint32, gofuse.Status) {
	xfs, ok := inofs.As[inofs.XattrFS](a.fs)
	if !ok {
		return 0, gofuse.ENOTSUP
	}
	val, err := xfs.GetXattr(reqContextWithHeader(cancel, header), header.NodeId, attr)
	if err != nil {
		return 0, toStatus(err)
	}
	if len(dest) == 0 {
		return uint32(len(val)), gofuse.OK
	}
	if len(dest) < len(val) {
		return uint32(len(val)), gofuse.ERANGE
	}
	copy(dest, val)
	return uint32(len(val)), gofuse.OK
}

func (a *Adapter) ListXAttr(cancel <-chan struct{}, header *gofuse.InHeader, dest []byte) (uint32, gofuse.Status) {
	xfs, ok := inofs.As[inofs.XattrFS](a.fs)
	if !ok {
		return 0, gofuse.ENOTSUP
	}
	names, err := xfs.ListXattr(reqContextWithHeader(cancel, header), header.NodeId)
	if err != nil {
		return 0, toStatus(err)
	}
	total := 0
	for _, n := range names {
		total += len(n) + 1
	}
	if len(dest) == 0 {
		return uint32(total), gofuse.OK
	}
	if len(dest) < total {
		return uint32(total), gofuse.ERANGE
	}
	pos := 0
	for _, n := range names {
		pos += copy(dest[pos:], n)
		dest[pos] = 0
		pos++
	}
	return uint32(total), gofuse.OK
}

func (a *Adapter) SetXAttr(cancel <-chan struct{}, input *gofuse.SetXAttrIn, attr string, data []byte) gofuse.Status {
	if a.cfg.ReadOnly {
		return gofuse.EROFS
	}
	xfs, ok := inofs.As[inofs.XattrFS](a.fs)
	if !ok {
		return gofuse.ENOTSUP
	}
	defer a.beginInoWrite(input.NodeId)()
	return toStatus(xfs.SetXattr(reqContextWithHeader(cancel, &input.InHeader), input.NodeId, attr, data, input.Flags))
}

func (a *Adapter) RemoveXAttr(cancel <-chan struct{}, header *gofuse.InHeader, attr string) gofuse.Status {
	if a.cfg.ReadOnly {
		return gofuse.EROFS
	}
	xfs, ok := inofs.As[inofs.XattrFS](a.fs)
	if !ok {
		return gofuse.ENOTSUP
	}
	defer a.beginInoWrite(header.NodeId)()
	return toStatus(xfs.RemoveXattr(reqContextWithHeader(cancel, header), header.NodeId, attr))
}

func fuseLockToInoFS(input *gofuse.LkIn) (inofs.FileLock, bool) {
	var typ inofs.LockType
	switch input.Lk.Typ {
	case uint32(syscall.F_RDLCK):
		typ = inofs.LockRead
	case uint32(syscall.F_WRLCK):
		typ = inofs.LockWrite
	case uint32(syscall.F_UNLCK):
		typ = inofs.LockUnlock
	default:
		return inofs.FileLock{}, false
	}
	owner := input.Owner
	if owner == 0 && input.Lk.Pid != 0 {
		owner = uint64(input.Lk.Pid)
	}
	if owner == 0 {
		owner = input.Fh
	}
	return inofs.FileLock{
		Start: input.Lk.Start,
		End:   input.Lk.End,
		Type:  typ,
		PID:   input.Lk.Pid,
		Owner: owner,
	}, true
}

func inofsLockTypeToFuse(t inofs.LockType) uint32 {
	switch t {
	case inofs.LockRead:
		return uint32(syscall.F_RDLCK)
	case inofs.LockWrite:
		return uint32(syscall.F_WRLCK)
	default:
		return uint32(syscall.F_UNLCK)
	}
}

func (a *Adapter) GetLk(cancel <-chan struct{}, input *gofuse.LkIn, out *gofuse.LkOut) gofuse.Status {
	lfs, ok := inofs.As[inofs.LockFS](a.fs)
	if !ok {
		return gofuse.ENOSYS
	}
	lk, valid := fuseLockToInoFS(input)
	if !valid {
		return gofuse.EINVAL
	}
	conflict, hasConflict, err := lfs.GetLk(reqContextWithHeader(cancel, &input.InHeader), input.NodeId, lk)
	if err != nil {
		return toStatus(err)
	}
	if !hasConflict {
		out.Lk = input.Lk
		out.Lk.Typ = uint32(syscall.F_UNLCK)
		return gofuse.OK
	}
	out.Lk = gofuse.FileLock{
		Start: conflict.Start,
		End:   conflict.End,
		Typ:   inofsLockTypeToFuse(conflict.Type),
		Pid:   conflict.PID,
	}
	return gofuse.OK
}

func (a *Adapter) SetLk(cancel <-chan struct{}, input *gofuse.LkIn) gofuse.Status {
	return a.setLk(cancel, input, false)
}

func (a *Adapter) SetLkw(cancel <-chan struct{}, input *gofuse.LkIn) gofuse.Status {
	return a.setLk(cancel, input, true)
}

func (a *Adapter) setLk(cancel <-chan struct{}, input *gofuse.LkIn, blocking bool) gofuse.Status {
	lfs, ok := inofs.As[inofs.LockFS](a.fs)
	if !ok {
		return gofuse.ENOSYS
	}
	lk, valid := fuseLockToInoFS(input)
	if !valid {
		return gofuse.EINVAL
	}
	return toStatus(lfs.SetLk(reqContextWithHeader(cancel, &input.InHeader), input.NodeId, lk, blocking))
}

func (a *Adapter) StatFs(cancel <-chan struct{}, header *gofuse.InHeader, out *gofuse.StatfsOut) gofuse.Status {
	st, err := a.fs.StatFS(reqContextWithHeader(cancel, header))
	if err != nil {
		return toStatus(err)
	}
	out.Blocks = st.Blocks
	out.Bfree = st.Bfree
	out.Bavail = st.Bavail
	out.Files = st.Files
	out.Ffree = st.Ffree
	out.Bsize = st.Bsize
	out.NameLen = st.NameLen
	out.Frsize = st.Frsize
	return gofuse.OK
}

func (a *Adapter) SyncFs(cancel <-chan struct{}, header *gofuse.InHeader) gofuse.Status {
	start := time.Now()
	st := toStatus(a.Drain(reqContextWithHeader(cancel, header)))
	a.record("syncfs", start, st, 0)
	return st
}
