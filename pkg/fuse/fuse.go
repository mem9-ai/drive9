// Package fuse provides the gofuse.RawFilesystem facade kernel for the
// pkg/fs composition framework. It owns kernel request translation, the
// inode and handle tables, and fs.Context assembly: namespace operations
// dispatch through the fs.Chain, data operations dispatch through fs.Handle
// decorator chains captured at open time.
package fuse

import (
	"context"
	"errors"
	"fmt"
	"hash/maphash"
	"io"
	"math"
	"net"
	"os"
	pathpkg "path"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unicode/utf8"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"go.uber.org/zap"
	"golang.org/x/text/unicode/norm"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/extensions/core"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/dircache"
	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
	"github.com/mem9-ai/drive9/pkg/fusecomp/perf"
	"github.com/mem9-ai/drive9/pkg/logger"
	"github.com/mem9-ai/drive9/pkg/mountcontrol"
	"github.com/mem9-ai/drive9/pkg/pathutil"
)

// Options configures a facade.
type Options struct {
	// OwnerSet marks Uid/Gid as explicitly configured: an explicit 0:0 is
	// a valid (root) identity and must not fall back to the mounting
	// process.
	OwnerSet bool
	// Extensions wrap the core in registration order: Extensions[0] is
	// the outermost handler.
	Extensions []fs.Handler

	// Staging is the engine-provided staging ledger exposed through the
	// Context. Pass a nil interface to leave the slot empty.
	Staging fs.StagingLedger
	// Events overrides the facade-owned event bus (shared with plugins
	// constructed before the facade). Nil creates a fresh bus.
	Events *fs.EventBus

	// Uid/Gid fill attribute ownership (fs.Attr carries no owner). Zero
	// defaults to the current process owner.
	Uid uint32
	Gid uint32

	// Kernel cache TTLs (v1 defaults: attr/entry 60s — 30s attr on the
	// coding-agent profile —, negative entries 1s, listings 10s). Zero
	// fields fall back to those defaults.
	AttrTTL            time.Duration
	EntryTTL           time.Duration
	NegEntryTTL        time.Duration
	DirTTL             time.Duration
	DirCacheMaxEntries int

	// Perf enables the fuse perf counters (v1: PerfCounters || a perf
	// samples path); the continuous recorder and Prometheus metrics read
	// them.
	Perf bool
	// PerfCounters injects a pre-built counter set (the chain's
	// extensions reference it before the FS exists); nil builds fresh.
	PerfCounters *perf.Counters

	// Debug arms the application-level trace (v1 --debug): mutation
	// boundaries and slow operations log to stderr.
	Debug bool

	// GVisorCompat refreshes listing snapshots on offset-0 restarts: gVisor
	// directfs rewinds and reuses one host directory FD, and the kernel
	// snapshot reuse would hide concurrent changes from it (v1).
	GVisorCompat bool

	// DefaultPermissions reports that the mount options make the kernel enforce the
	// mode bits (the default_permissions mount option, which Linux and macFUSE both
	// accept), so the daemon's open gate would be redundant.
	DefaultPermissions bool
	// LocalDirAttrs answers GetAttr for the root and directories from the
	// inode table without a remote stat (v1: dirs never revalidate). View
	// extensions that own directories (localize, layer) need their overlay
	// consulted instead, so mount clears it for those stacks.
	LocalDirAttrs bool

	// Exclusive enables single-mount sole-writer behavior in the facade:
	// keeps full kernel TTLs on extent and *.lock entries and allows caching
	// *.lock misses in DirCache.
	Exclusive bool

	// MemoryBudget is the process-wide memory budget. The facade charges the
	// inode table to it and injects it into every extension that retains
	// in-memory write buffers. Nil disables the budget.
	MemoryBudget *membudget.Budget
}

// FS is the gofuse facade kernel: RawFilesystem translation, identity
// tables, fs.Context, and dispatch into the op and handle chains.
type FS struct {
	layerFence             *layerMountBinding
	gofuse.RawFileSystem   // ENOSYS defaults for opcodes outside the fs vocabulary
	bindings               *atomic.Pointer[publishedBindings]
	publishedOpens         *publishedOpenCache
	publishedBatch         *publishedSmallBatch
	interruptiblePublished bool
	writeState             *mountWriteState
	statusClient           *client.Client

	chain, bindingChain *fs.Chain
	// Ctx is the framework Context shared with every plugin. Its Inodes,
	// Locks, and Notify members are implemented by this facade; Staging
	// comes from Options; Events is owned here for anyone to emit into.
	Ctx *fs.Context

	inodes  *InodeToPath
	bypass  *kernelCacheBypassTable
	openIdx *OpenHandleIndex
	// Opens share a stripe until both the data plane and the facade have
	// registered their handle. Unlink takes it exclusively for publication.
	openNames [256]sync.RWMutex
	// Entries remain registered until remote deletion and cache updates finish.
	// Each entry serializes its last-close and same-name replacement callers.
	deferredUnlinks map[string]*deferredUnlink
	perf            *perf.Counters
	mountPt         string
	rootTag         string
	srvTag          string
	// viewLocalState is set by the runtime builder when LocalRoot is scoped per view.
	viewLocalState bool
	locks          *fuseLockTable
	handles        *handleTable
	dirs           *dirTable
	// viewGen fences listing installs across view resets: a READDIR that
	// started before a checkout must not install its pre-reset page.
	// viewMu makes the generation CHECK and the cache publication ATOMIC
	// with respect to the reset: a plain Load before Put let a reset clear
	// the cache in between and the old listing land afterwards.
	viewGen atomic.Uint64
	// publishedGen fences immutable cache fills independently of D's SSE cursor.
	publishedGen atomic.Uint64
	// readViewGen fences file replies only when the file view is replaced,
	// not when event-stream continuity is lost and caches need revalidation.
	readViewGen atomic.Uint64
	viewMu      sync.RWMutex
	// modeRevertMu serializes async-chmod revert callbacks against FS.SetAttr's
	// per-inode modeRevertGen check + UpdateMode + DirCache update so a
	// rejected chmod can never re-publish its optimistic mode after a revert.
	modeRevertMu sync.Mutex
	pathLocks    *lockTable
	events       *fs.EventBus

	nextFh atomic.Uint64

	mu            sync.Mutex
	releaseWaitCh chan struct{}
	server        *gofuse.Server
	startErr      error
	// unmounted records that the go-fuse serve loop finished (OnUnmount
	// fires unconditionally, clean or abnormal — the mount-exit
	// classification uses the kernel mountinfo instead).
	unmounted atomic.Bool
	// shutdownRequested records that OUR signal handler initiated the
	// shutdown (flush → drain → Unmount/ForceUnmount): a serve end after
	// a requested shutdown is a clean worker exit even when the lazy
	// unmount fallback leaves the mountinfo row past the loop's death —
	// only a SPONTANEOUS serve exit with the row still present is the
	// abnormal /dev/fuse disconnect the supervisor restarts.
	shutdownRequested atomic.Bool
	started           bool

	uid uint32
	gid uint32

	attrTTL  time.Duration
	entryTTL time.Duration
	// ttlHinters clamp the kernel attr TTL for paths claimed by data planes
	// with their own revalidation cadence (v1 extentAttrTimeoutFor).
	ttlHinters []interface {
		EntryTTLHint(path string) (time.Duration, bool)
	}
	negEntryTTL time.Duration
	epoch       *epochTable

	localDirAttrs          bool
	publishedOverlayRoutes bool
	exclusive              bool
	// defaultPermissions mirrors the kernel mount option: when the kernel
	// enforces permission checks, the daemon's open gate is redundant.
	defaultPermissions bool
	gvisorCompat       bool
	debug              bool

	// nativeSyncFSSeen records that the kernel actually dispatched a
	// SyncFs request (v1: protocol support alone must not advertise it).
	nativeSyncFSSeen atomic.Bool
	// notifications tracks in-flight kernel notifications so drain can wait
	// them out (v1 notifications phase).
	notifications kernelNotifications
	// drainMu serializes concurrent drains (v1): syncfs(2) and the mount
	// control socket must not interleave quiesce phases.
	drainMu sync.Mutex
	// budget is the process-wide memory budget (nil when disabled). Retained
	// for the drain/status snapshot.
	budget *membudget.Budget

	unicodeSpellingsMu sync.Mutex
	unicodeSpellings   map[unicodeSpellingKey]map[string]uint64
	// onInvalidateEntry is a test-only seam (like CommitQueue.testGate) set by
	// acceptance_facade_test.go to observe kernel dentry invalidation calls
	// without mounting a kernel FUSE server; nil in production.
	onInvalidateEntry func(parentIno uint64, name string)
	onInvalidateAttr  func(ino uint64) // optional callback for attribute invalidation tests
	// testUnlinkSurvivorRetryHook is an optional test-only callback invoked
	// inside FS.Unlink's survivor convergence loop right before acquiring
	// lockOpenNamePair(child, surv0). Nil in production.
	testUnlinkSurvivorRetryHook func(attempt int, surv0 string)
}

type unicodeSpellingKey struct {
	parentIno uint64
	canonName string
}

// New assembles the facade: chain, Context, and identity tables. Register
// the returned value as the RawFilesystem of a gofuse.Server. The chain has
// no privileged core — core below is simply the last handler, wrapped by
// Extensions.
// New assembles the facade over opts.Extensions, ordered outermost first
// with the terminal (core) last — the caller guarantees the terminal is
// present; an empty list is rejected.
func New(opts Options) (*FS, error) {
	handlers := opts.Extensions
	if len(handlers) == 0 {
		return nil, fmt.Errorf("fuse: no handlers in extension chain (need at least the core terminal)")
	}
	ch, err := fs.NewChain(handlers...)
	if err != nil {
		return nil, fmt.Errorf("fuse: assemble chain: %w", err)
	}
	uid, gid := opts.Uid, opts.Gid
	if !opts.OwnerSet && uid == 0 && gid == 0 {
		// Zero/zero is the "unset" default only when the caller did not
		// configure an owner: `--owner 0:0` is a real sandbox identity.
		uid, gid = uint32(os.Getuid()), uint32(os.Getgid())
	}
	f := &FS{
		RawFileSystem:   gofuse.NewDefaultRawFileSystem(),
		chain:           ch,
		inodes:          NewInodeToPath(),
		locks:           newFuseLockTable(),
		handles:         &handleTable{m: map[uint64]*fileHandle{}},
		dirs:            &dirTable{m: map[uint64]*dirHandle{}},
		pathLocks:       &lockTable{},
		deferredUnlinks: make(map[string]*deferredUnlink),
		uid:             uid,
		gid:             gid,
	}
	// Options.Events is the mount-wide bus plugins were constructed with;
	// subscribing on a fresh one here would silently detach the facade from
	// every plugin emission (writeback commits, SSE resets).
	f.events = opts.Events
	if f.events == nil {
		f.events = fs.NewEventBus()
	}
	f.bypass = newKernelCacheBypassTable()
	f.openIdx = NewOpenHandleIndex()
	// A detached unreferenced entry must survive while an open descriptor
	// still resolves through its nodeid (a forgotten dentry with a live fd
	// holds no Nlookup reference the release check could see).
	f.budget = opts.MemoryBudget
	f.inodes.SetMemoryBudget(f.budget)
	f.inodes.HasLiveUse = func(ino uint64) bool {
		if f.openIdx.HasOpenInode(ino) {
			return true
		}
		// Directory descriptors (opendir handles) resolve through their
		// nodeid exactly like file descriptors do.
		for _, d := range f.dirs.snapshot() {
			if d.ino == ino {
				return true
			}
		}
		return false
	}
	f.perf = perf.NewCounters(false)
	f.attrTTL = opts.AttrTTL
	if f.attrTTL <= 0 {
		f.attrTTL = defaultAttrTTL
	}
	f.entryTTL = opts.EntryTTL
	if f.entryTTL <= 0 {
		f.entryTTL = defaultEntryTTL
	}
	f.negEntryTTL = opts.NegEntryTTL
	if f.negEntryTTL <= 0 {
		f.negEntryTTL = defaultNegEntryTTL
	}
	dirTTL := opts.DirTTL
	if dirTTL <= 0 {
		dirTTL = defaultDirTTL
	}
	f.localDirAttrs = opts.LocalDirAttrs
	f.exclusive = opts.Exclusive
	f.defaultPermissions = opts.DefaultPermissions
	f.gvisorCompat = opts.GVisorCompat
	f.debug = opts.Debug
	f.perf = opts.PerfCounters
	if f.perf == nil {
		f.perf = perf.NewCounters(opts.Perf)
	}
	f.epoch = &epochTable{m: f.inodes, epoch: map[string]uint64{}}
	dc := dircache.NewNamespaceCache(dirTTL, f.negEntryTTL, opts.DirCacheMaxEntries)
	if opts.Exclusive {
		dc.SetCacheLockFiles(true)
	}
	f.Ctx = &fs.Context{
		Inodes:  f.epoch,
		Locks:   f.pathLocks,
		Staging: opts.Staging,
		Notify:  f,
		Events:  f.events,
		// v1 always ran one namespace-listing cache (per-name freshness,
		// negative entries, bounded LRU); owners may swap it through the
		// Context slot.
		DirCache: dc,
		Bypass:   f,
	}
	// Extensions carrying truncate/commit boundaries arm the kernel-cache
	// bypass window through the Context slot (v1 arming points: setattr
	// size, open-truncate, truncate-write, sync-commit).
	for _, h := range handlers {
		if ba, ok := h.(interface{ SetBypassArmer(fs.CacheBypassArmer) }); ok {
			ba.SetBypassArmer(f)
		}
		if nc, ok := h.(interface{ SetNamespaceCache(fs.DirListingCache) }); ok {
			// The cache extension's directory-neighborhood prefetch reads
			// and seeds the namespace listing cache.
			nc.SetNamespaceCache(f.Ctx.DirCache)
		}
		if sl, ok := h.(interface {
			SetSurvivorLookup(func(path string) (string, bool))
		}); ok {
			sl.SetSurvivorLookup(f.SurvivorAlias)
		}
		if it, ok := h.(interface{ SetInodeTable(fs.InodeTable) }); ok {
			// Alias-truncate sync walks the inode's hardlink paths.
			it.SetInodeTable(f.Ctx.Inodes)
		}
		if mb, ok := h.(interface {
			SetMemoryBudget(*membudget.Budget)
		}); ok && f.budget != nil {
			// Data planes that buffer per-file writes charge the process
			// memory budget: N open large files otherwise pin N buffers.
			mb.SetMemoryBudget(f.budget)
		}
		if th, ok := h.(interface {
			EntryTTLHint(path string) (time.Duration, bool)
		}); ok {
			// Data planes with their own revalidation cadence (extent files
			// revalidate at the JuiceFS ~1s rate) clamp the kernel TTLs.
			f.ttlHinters = append(f.ttlHinters, th)
		}
		if rp, ok := h.(interface {
			SetRemoteOpRecorder(func(name string, err error, dur time.Duration, bytes uint64))
		}); ok {
			// Remote-op perf feed (v1 perfRecordRemote): the terminal and
			// the write plane report their HTTP families.
			rp.SetRemoteOpRecorder(f.recordRemoteOp)
		}
		if ch, ok := h.(interface {
			SetCacheHitRecorder(func(kind string, hit bool))
		}); ok {
			// Read-tier hit/miss feed (v1 readCacheHit/DirCache counters).
			ch.SetCacheHitRecorder(f.recordCacheHit)
		}
	}
	// v1 refreshes cached views after every mutation: directory listings
	// for local namespace ops and data-plane commits, kernel entry drops
	// only for removals and remote-origin changes. The facade subscribes
	// once; every emitter (facade.mutated, writeback commits,
	// the async queue, SSE) flows through here.
	f.events.On(fs.EventWrite, f.onLocalMutation)
	f.events.On(fs.EventLanded, f.onLocalMutation)
	f.events.On(fs.EventResourceCreated, func(e fs.Event) {
		f.inodes.adoptCreatedResource(e.Path, e.CreatedInode, e.CreatedResourceID)
	})
	f.events.On(fs.EventDelete, f.onRemovedPath)
	f.events.On(fs.EventInvalidated, f.onRemovedPath)
	// A checkout/reset (SSE stream reset or disconnect) drops the local
	// namespace view too (v1 resetMountViewWithInitialSync /
	// markStatCacheUnverified cleared the dir cache): stale listings must
	// not answer lookups after the view restarted.
	invalidateView := func(e fs.Event) {
		if e.KernelInvalidate {
			// A revoked credential may address a different namespace:
			// userspace-only invalidation left the same fd serving the old
			// bytes from the kernel page cache.
			f.InvalidateAll()
		}
		// A reset or loss of event continuity makes cached listings
		// unverified. Bump the fence and drop the open
		// directory handles' snapshots (a live enumeration would otherwise
		// replay the pre-reset entries for the rest of its pages).
		f.viewMu.Lock()
		if e.WorkspaceOnly && !e.KernelInvalidate {
			f.viewGen.Add(1)
		} else {
			f.advancePublishedViewLocked()
		}
		if e.Kind == fs.EventCheckout {
			f.readViewGen.Add(1)
		}
		if f.Ctx.DirCache != nil {
			f.Ctx.DirCache.InvalidateAll()
		}
		f.viewMu.Unlock()
		for _, dh := range f.dirs.snapshot() {
			// Published snapshots are private to the open descriptor. They can
			// still serve names after an event gap without repopulating dentries.
			if e.Kind != fs.EventUnverified || !dh.pinnedAtOpen {
				dh.resetEntries()
			}
		}
	}
	f.events.On(fs.EventCheckout, invalidateView)
	f.events.On(fs.EventUnverified, invalidateView)
	return f, nil
}

// onLocalMutation keeps the inode's size and the cached listing entry
// coherent after a local commit (v1 UpdateSize + cacheFileForPath). It must
// not invalidate the parent listing — the server's listings lag commits, so
// an invalidate-and-refetch would hide the fresh entry (v1 never invalidates
// listings on data commits) — nor drop the kernel entry (v1 updates attrs
// in place).
func (f *FS) onLocalMutation(e fs.Event) {
	if e.Path == "" {
		return
	}
	// Commit settles (EventLanded) publish the remote size and v1 settled
	// inode + listing unconditionally — zero included (empty creates and
	// truncations commit size 0; v1 cacheFileForPath has no zero guard).
	// Size-less EventWrite emissions are the facade's namespace mutations;
	// their cache effects happen at their own call sites (dirCacheUpsert /
	// onRemovedPath), so they stop here.
	if e.Kind != fs.EventLanded && e.Size <= 0 {
		return
	}
	ino, ok := f.inodes.GetInode(e.Path)
	if !ok {
		return
	}
	f.inodes.UpdateSize(ino, e.Size)
	entry, hasEntry := f.inodes.GetEntry(ino)
	if e.Kind == fs.EventLanded && e.Rev > 0 && (!hasEntry || e.Rev >= entry.Revision) {
		f.inodes.UpdateRevision(ino, e.Rev)
	}
	if f.Ctx.DirCache != nil {
		upsertAlias := func(p string) {
			item := fs.DirEntryInfo{Name: pathutil.BaseName(p), Size: e.Size, Rev: e.Rev, Mtime: time.Now(), LocalMutation: true}
			if hasEntry {
				if entry.HasMode {
					item.Mode = entry.Mode
					item.HasMode = true
				}
				// Ownership is mount-local (v1: the backend has no chown verb):
				// a settled row without it makes class checks (renameguard's
				// sticky ownership test) read the remote default owner and
				// EACCES a rename the local view allows (rename/09).
				if entry.HasUID {
					item.Uid = entry.Uid
					item.HasUID = true
				}
				if entry.HasGID {
					item.Gid = entry.Gid
					item.HasGID = true
				}
				if entry.Nlink > item.Nlink {
					// The settle row keeps the tracked link count — a
					// listing rebuilt from it must not flatten hardlinks
					// to nlink 1.
					item.Nlink = entry.Nlink
				}
				if entry.ResourceID != "" {
					item.ResourceID = entry.ResourceID
				}
			}
			f.Ctx.DirCache.Upsert(parentDirOf(p), item)
		}
		seenEventPath := false
		if hasEntry {
			for p := range entry.Paths {
				if p == e.Path {
					seenEventPath = true
				}
				upsertAlias(p)
			}
		}
		if !seenEventPath {
			upsertAlias(e.Path)
		}
	}
}

// onRemovedPath drops the cached listings of a path that no longer
// resolves (unlink/rename targets, remote-origin changes). The kernel
// maintains dentries for the mount's OWN namespace ops itself (v1 never
// notifies entries for local mutations — only SSE does for remote ones),
// so this stays listing-level.
func (f *FS) onRemovedPath(e fs.Event) {
	if e.Path == "" {
		return
	}
	if e.Kind == fs.EventInvalidated && e.ClearMode {
		var invalidateIno uint64
		var invalidateParentIno uint64
		var invalidateBase string
		f.modeRevertMu.Lock()
		if ino, ok := f.inodes.GetInode(e.Path); ok {
			f.inodes.RecordModeRevert(ino, e.Epoch)
			f.inodes.InvalidateRevision(ino)
			if e.TargetNotFound {
				if entry, eok := f.inodes.GetEntry(ino); eok && entry.IsDir && ino != 1 {
					// Retire the vanished directory binding so localDirAttrs
					// stops serving the deleted directory as existing without
					// issuing a remote directory HEAD.
					f.inodes.RemoveDirLink(e.Path)
				} else {
					f.inodes.ClearMode(ino)
				}
				if pIno, pok := f.inodes.GetInode(parentDirOf(e.Path)); pok {
					if base := pathpkg.Base(e.Path); base != "" && base != "/" && base != "." {
						invalidateParentIno = pIno
						invalidateBase = base
					}
				}
			} else if e.HasRestoreMode {
				f.inodes.RestoreMode(ino, e.RestoreMode)
			} else {
				f.inodes.ClearMode(ino)
			}
			invalidateIno = ino
		}
		if f.Ctx.DirCache != nil {
			f.Ctx.DirCache.Invalidate(parentDirOf(e.Path))
			f.Ctx.DirCache.InvalidatePrefix(e.Path)
		}
		f.modeRevertMu.Unlock()
		if invalidateParentIno != 0 {
			f.InvalidateEntry(invalidateParentIno, invalidateBase)
		} else if invalidateIno != 0 {
			f.InvalidateAttr(invalidateIno)
		}
		return
	}
	if e.Kind == fs.EventInvalidated {
		if ino, ok := f.inodes.GetInode(e.Path); ok {
			// Clear the cached revision and record an invalidation sequence so
			// neither a racing read-only Open nor an older directory-listing
			// snapshot can restore a stale (rev, size) pair across a remote
			// change or rename replacement.
			f.inodes.InvalidateRevision(ino)
		}
	}
	if f.Ctx.DirCache != nil {
		if f.exclusive && !e.KernelInvalidate && (e.Kind == fs.EventDelete || e.PreserveParentListing) {
			// Exclusive single-mount mode has no foreign writers, so local
			// unlink (EventDelete) and inode-backed local rename
			// (EventInvalidated with PreserveParentListing) update the parent
			// listing surgically instead of wiping the directory's complete or
			// session-created state. Any other EventInvalidated (extent
			// promotion, git, remote, or inode-less rename) still invalidates
			// parentDirOf(e.Path).
			if dc, ok := f.Ctx.DirCache.(*dircache.DirCache); ok {
				if e.Kind == fs.EventDelete {
					if parent, name := parentDirOf(e.Path), pathpkg.Base(e.Path); name != "" && name != "/" && name != "." {
						dc.Remove(parent, name)
					}
				}
				dc.InvalidatePrefix(e.Path)
			} else {
				f.Ctx.DirCache.Invalidate(parentDirOf(e.Path))
				f.Ctx.DirCache.InvalidatePrefix(e.Path)
			}
		} else {
			f.Ctx.DirCache.Invalidate(parentDirOf(e.Path))
			f.Ctx.DirCache.InvalidatePrefix(e.Path)
		}
	}
}

// markNameNegative records a genuinely-deleted name as a negative cache
// entry (v1 cacheNegativePath): a creator of the same name then resolves
// ENOENT locally instead of racing backend replica lag with a remote stat.
// Only real deletions — a rename's EventDelete must NOT poison the old name.
func (f *FS) markNameNegative(path string) {
	if dc, ok := f.Ctx.DirCache.(*dircache.DirCache); ok {
		parent, name := parentDirOf(path), pathpkg.Base(path)
		// Order matters: DirCache.Remove clears BOTH the positive row and a
		// negative marker for the name (and drops an entry left with no
		// state), so marking before removing would erase the marker in the
		// same breath — every later lookup would miss the cache entirely and
		// race backend replica lag on the just-deleted remote entry.
		dc.Remove(parent, name)
		// v1 dirCache.Remove: this mount deleted the name — remove it from
		// the cached listing too (permanent local knowledge; a fresh
		// listing re-adds it), so creators probing through the chain do
		// not race backend replica lag on the stale remote entry.
		dc.MarkNegative(parent, name)
	}
}

// dirCacheUpsert installs a freshly created entry into its parent's cached
// listing (v1 Create/Mkdir Upsert): the server's directory listings lag
// creation, so a plain invalidate-and-refetch would hide the new entry.
func (f *FS) dirCacheUpsert(child string, attr *fs.Attr) {
	parent := parentDirOf(child)
	name := pathpkg.Base(child)
	if name == "" || name == "/" || name == "." {
		return
	}
	if attr == nil {
		return
	}
	if f.Ctx.DirCache != nil {
		mode := attr.Mode & 0o7777
		if attr.Mode&syscall.S_IFMT != 0 && attr.Mode&syscall.S_IFMT != syscall.S_IFREG {
			// Typed modes (specials, symlinks) keep their type bits: a
			// permission-only row retypes the entry on the next cache
			// read and every later stat replies a regular file.
			mode = attr.Mode
		} else if attr.Kind == fs.KindSymlink {
			mode = uint32(syscall.S_IFLNK) | mode&0o777
		}
		f.Ctx.DirCache.Upsert(parent, fs.DirEntryInfo{
			LocalMutation: true,
			Name:          name,
			Size:          attr.Size,
			IsDir:         attr.IsDir(),
			Mtime:         attr.Mtime,
			Rev:           attr.Rev,
			Mode:          mode,
			HasMode:       true,
			Nlink:         attr.Nlink,
			ResourceID:    attr.ResourceID,
			PublishedFSID: attr.PublishedFSID,
		})
	}
}

type dirCacheModeUpdater interface {
	UpdateMode(parentPath, name string, mode uint32, mtime time.Time) bool
}

// dirCacheUpdateMode updates an already-cached DirCache entry's permission bits
// (and optional explicit mtime) in place without promoting listing-derived rows
// to LocalMutation or stripping their FreshUntil deadline.
func (f *FS) dirCacheUpdateMode(child string, attr *fs.Attr, explicitMtime time.Time) {
	if attr == nil || f.Ctx.DirCache == nil {
		return
	}
	parent := parentDirOf(child)
	name := pathpkg.Base(child)
	if name == "" || name == "/" || name == "." {
		return
	}
	mode := attr.Mode & 0o7777
	if attr.Mode&syscall.S_IFMT != 0 && attr.Mode&syscall.S_IFMT != syscall.S_IFREG {
		mode = attr.Mode
	} else if attr.Kind == fs.KindSymlink {
		mode = uint32(syscall.S_IFLNK) | mode&0o777
	}
	if updater, ok := f.Ctx.DirCache.(dirCacheModeUpdater); ok {
		updater.UpdateMode(parent, name, mode, explicitMtime)
		return
	}
	f.dirCacheUpsert(child, attr)
}

// stampOwner records the creating caller's identity on a freshly created
// inode (v1 mount-local ownership: the backend protocol carries no owner,
// so lstat serves the creator — chmod/chown permission checks and the
// pjdfstest -u 65534 rows depend on it).
func (f *FS) stampOwner(ino uint64, caller fs.Caller) {
	f.inodes.UpdateOwner(ino, caller.Uid, caller.Gid, true, true)
	if entry, ok := f.inodes.GetEntry(ino); ok && f.Ctx.DirCache != nil {
		parent, name := parentDirOf(entry.Path), pathpkg.Base(entry.Path)
		// Merge into whatever the cache already knows: overwriting the
		// entry wholesale would drop a symlink's type bits (and retype the
		// link as a regular file for every later stat).
		mode, hasMode, isDir, size := entry.Mode, entry.HasMode, entry.IsDir, entry.Size
		if ns, ok := f.Ctx.DirCache.(core.NamespaceCache); ok {
			if item, kind := ns.LookupNamespace(parent, name); kind == fs.LookupPositive {
				if item.HasMode {
					mode, hasMode = item.Mode, true
				}
				isDir, size = item.IsDir, item.Size
			}
		}
		f.Ctx.DirCache.Upsert(parent, fs.DirEntryInfo{
			Name: name, IsDir: isDir, Size: size,
			Mtime: time.Now(), Mode: mode, HasMode: hasMode,
			Uid: caller.Uid, Gid: caller.Gid, HasUID: true, HasGID: true,
			LocalMutation: true,
		})
	}
}

type deferredUnlink struct {
	resourceID     string
	neverPublished bool // prepare-time proof that the original create never published
	retryOnActive  bool // guarded by the entry lock
	once           sync.Once
	lockCh         chan struct{}
	path           string
	ino            uint64
}

func (d *deferredUnlink) sem() chan struct{} {
	d.once.Do(func() {
		d.lockCh = make(chan struct{}, 1)
		d.lockCh <- struct{}{}
	})
	return d.lockCh
}

func (d *deferredUnlink) lock() {
	<-d.sem()
}

func (d *deferredUnlink) lockContext(ctx context.Context) error {
	select {
	case <-d.sem():
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (d *deferredUnlink) unlock() {
	d.sem() <- struct{}{}
}

// isDeferredUnlink also includes deletions whose remote request is in flight.
func (f *FS) isDeferredUnlink(path string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.deferredUnlinks[path] != nil
}

// maybeRunDeferredUnlink fires postponed remote deletions once the last
// handle of the unlinked inode closes. Each hardlink alias owns its deletion.
func (f *FS) maybeRunDeferredUnlink(ino uint64) {
	f.mu.Lock()
	var pending []*deferredUnlink
	for _, entry := range f.deferredUnlinks {
		if entry.ino == ino {
			pending = append(pending, entry)
		}
	}
	f.mu.Unlock()
	for _, entry := range pending {
		if err := f.runDeferredUnlink(entry, true); err != nil {
			// Release cannot return an error to the unlink caller. Keep the
			// pending entry so a replacement retries cleanup before proceeding.
			logger.L().Error("deferred unlink failed", zap.String("path", entry.path), zap.Error(err))
		}
	}
}

// writeStateStatusChanged reconciles tombstones that were blocked by a
// read-only refusal when the authoritative lifecycle changes again.
func (f *FS) writeStateStatusChanged(status string) {
	switch status {
	case "active":
		// A failed publish may reopen the mount. Retry deferred remote deletes
		// without waiting for an unrelated later operation or another close.
		f.mu.Lock()
		hasPending := len(f.deferredUnlinks) > 0
		f.mu.Unlock()
		if hasPending {
			go f.retryDeferredUnlinksAfterReadOnly()
		}
	case "published":
		// The publication is permanent: the server still has the names whose
		// deferred DELETE was refused. Drop the dead tombstones and make the
		// authoritative server entries visible again.
		f.clearDeferredUnlinksAfterPublish()
	}
}

func (f *FS) retryDeferredUnlinksAfterReadOnly() {
	if f == nil || f.publishedWritesBlocked() {
		return
	}
	f.mu.Lock()
	pending := make([]*deferredUnlink, 0, len(f.deferredUnlinks))
	for _, entry := range f.deferredUnlinks {
		pending = append(pending, entry)
	}
	f.mu.Unlock()
	for _, entry := range pending {
		entry.lock()
		if !entry.retryOnActive {
			entry.unlock()
			continue
		}
		err := f.runDeferredUnlinkLocked(context.Background(), entry, true)
		entry.unlock()
		if err != nil {
			if fs.StatusOf(err) == gofuse.Status(syscall.EROFS) {
				continue
			}
			logger.L().Error("deferred unlink failed after read-only rollback", zap.String("path", entry.path), zap.Error(err))
		}
	}
}

func (f *FS) clearDeferredUnlinksAfterPublish() {
	f.mu.Lock()
	pending := make([]*deferredUnlink, 0, len(f.deferredUnlinks))
	for path, entry := range f.deferredUnlinks {
		pending = append(pending, entry)
		delete(f.deferredUnlinks, path)
	}
	f.mu.Unlock()
	for _, entry := range pending {
		f.revealDeferredName(entry.path)
	}
}

func (f *FS) revealDeferredName(path string) {
	// A cached negative or complete parent listing can hide the current occupant.
	parent, name := parentDirOf(path), pathpkg.Base(path)
	if f.Ctx.DirCache != nil {
		f.Ctx.DirCache.Invalidate(parent)
	}
	if parentIno, ok := f.inodes.GetInode(parent); ok {
		f.InvalidateEntry(parentIno, name)
	}
	f.epoch.NextEpoch(path)
}

// runDeferredUnlink serializes cleanup without holding the filesystem mutex
// during I/O. Waiters recheck ownership after acquiring the entry's lock: a
// completed deletion must never run again against a replacement object.
func (f *FS) runDeferredUnlink(pending *deferredUnlink, requireClosed bool) error {
	pending.lock()
	defer pending.unlock()
	// Detached budget: release completes deletion before replying, even if the
	// caller's original request has already been cancelled.
	return f.runDeferredUnlinkLocked(context.Background(), pending, requireClosed)
}

func (f *FS) runDeferredUnlinkWithContext(parentCtx context.Context, pending *deferredUnlink, requireClosed bool) error {
	if err := pending.lockContext(parentCtx); err != nil {
		return err
	}
	defer pending.unlock()
	return f.runDeferredUnlinkLocked(parentCtx, pending, requireClosed)
}

func (f *FS) runDeferredUnlinkLocked(parentCtx context.Context, pending *deferredUnlink, requireClosed bool) error {
	f.mu.Lock()
	current := f.deferredUnlinks[pending.path] == pending
	f.mu.Unlock()
	if !current || (requireClosed && f.openIdx.HasOpenInode(pending.ino)) {
		return nil
	}
	pending.retryOnActive = f.publishedWritesBlocked()
	if pending.retryOnActive {
		return syscall.EROFS
	}
	path := pending.path
	replaced := false
	reveal := pending.neverPublished
	// A name rebound to a newer inode is not the old object's to delete.
	if cur, ok := f.inodes.GetInode(path); !ok || cur == pending.ino {
		ctx, cancel := context.WithTimeout(parentCtx, 30*time.Second)
		defer cancel()
		op := &fs.Op{Kind: fs.OpUnlink, Path: path, DeferredUnlinkNeverPublished: pending.neverPublished}
		if f.layerFence == nil && f.statusClient.ViewBinding().LayerID == "" {
			op.DeferredUnlinkID = &pending.resourceID
		}
		_, err := f.dispatchErr(ctx, op)
		replaced = errors.Is(err, client.ErrResourceMismatch)
		reveal = replaced || pending.neverPublished
		if err != nil && !replaced && fs.StatusOf(err) != gofuse.ENOENT {
			pending.retryOnActive = isFSReadOnlyError(err) || errors.Is(err, syscall.EROFS)
			return err
		}
		if !reveal {
			f.markNameNegative(path)
		}
	}
	f.mu.Lock()
	if f.deferredUnlinks[path] == pending {
		delete(f.deferredUnlinks, path)
	}
	f.mu.Unlock()
	if reveal {
		f.revealDeferredName(path)
	}
	return nil
}

func handleCreatedResource(h fs.Handle) string {
	for i := 0; h != nil && i < 8; i++ {
		if hr, ok := h.(fs.HandleCreatedResource); ok {
			if id := hr.CreatedResourceID(); id != "" {
				return id
			}
		}
		switch u := h.(type) {
		case interface{ UnwrapHandle() fs.Handle }:
			h = u.UnwrapHandle()
		case interface{ Unwrap() fs.Handle }:
			h = u.Unwrap()
		default:
			return ""
		}
	}
	return ""
}

// recordCreatedResource binds a handle's own creation receipt to the original
// inode, including a deferred unlink whose path has already been removed.
func (f *FS) recordCreatedResource(path string, ino uint64, id string) {
	if id == "" || ino == 0 {
		return
	}
	f.inodes.adoptCreatedResource(path, ino, id)
	f.mu.Lock()
	var pending []*deferredUnlink
	for _, entry := range f.deferredUnlinks {
		if entry != nil && entry.ino == ino {
			pending = append(pending, entry)
		}
	}
	f.mu.Unlock()
	for _, entry := range pending {
		entry.lock()
		f.mu.Lock()
		current := f.deferredUnlinks[entry.path] == entry
		f.mu.Unlock()
		if current && entry.resourceID == "" {
			entry.resourceID = id
			entry.neverPublished = false
		}
		entry.unlock()
	}
}

// flushDeferredUnlink lands a postponed deletion now: a fresh creator of
// the same name (create/mkdir/mknod/symlink/link/rename target) must not
// collide with the old entry's not-yet-deleted remote inode.
func (f *FS) flushDeferredUnlink(path string) error {
	f.mu.Lock()
	pending := f.deferredUnlinks[path]
	f.mu.Unlock()
	if pending == nil {
		return nil
	}
	return f.runDeferredUnlink(pending, false)
}

// flushDeferredUnlinksUnder lands every postponed deletion under dir/ —
// removing the directory itself must not race the last-close deferral
// (rmdir would otherwise hit ENOTEMPTY against a name that is already gone
// from the namespace).
func (f *FS) flushDeferredUnlinksUnder(dir string) error {
	prefix := strings.TrimSuffix(dir, "/") + "/"
	f.mu.Lock()
	var pending []*deferredUnlink
	for path, entry := range f.deferredUnlinks {
		if strings.HasPrefix(path, prefix) {
			pending = append(pending, entry)
		}
	}
	f.mu.Unlock()
	for _, entry := range pending {
		if err := f.runDeferredUnlink(entry, false); err != nil {
			return err
		}
	}
	return nil
}

func (f *FS) drainDeferredUnlinks(ctx context.Context) error {
	f.mu.Lock()
	var pending []*deferredUnlink
	for _, entry := range f.deferredUnlinks {
		if !f.openIdx.HasOpenInode(entry.ino) {
			pending = append(pending, entry)
		}
	}
	f.mu.Unlock()
	for _, entry := range pending {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := f.runDeferredUnlinkWithContext(ctx, entry, true); err != nil {
			return err
		}
	}
	return nil
}

func (f *FS) closedDeferredUnlinkCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, entry := range f.deferredUnlinks {
		if !f.openIdx.HasOpenInode(entry.ino) {
			n++
		}
	}
	return n
}

// touchParentMtime advances the parent directory's mtime after a namespace
// mutation inside it (v1 touchDirectoryChangeTime): rmdir/mkdir rows compare
// parent mtimes around child changes.
func (f *FS) touchParentMtime(parentIno uint64) {
	if parentIno == 0 || parentIno == 1 {
		return
	}
	// Locally generated mtimes are second-granular (v1): the wire's stat
	// mtime is Unix seconds, and a sub-second local clock that later
	// falls back to the server's row flips the served stat — git flags
	// the file modified once per landing.
	f.inodes.UpdateMtime(parentIno, time.Now().Truncate(time.Second))
	// The kernel caches directory attrs for the attr TTL; rmdir/mkdir rows
	// compare parent mtimes immediately after the child change, so the
	// cached view must be dropped (v1 notifyInode on the parent).
	f.InvalidateContent(parentIno, 0)
}

func (f *FS) touchParentMtimeByName(childPath string) {
	if p, ok := f.inodes.GetInode(parentDirOf(childPath)); ok {
		f.touchParentMtime(p)
	}
}

// readProcessStatusFile is stubbed in tests.
var readProcessStatusFile = os.ReadFile

// processSupplementaryGroups ports v1: FUSE requests carry only the primary
// gid, so gid-change permission checks read the caller's groups from
// /proc/<pid>/status.
func processSupplementaryGroups(pid uint32) []uint32 {
	if pid == 0 {
		return nil
	}
	status, err := readProcessStatusFile(fmt.Sprintf("/proc/%d/status", pid))
	if err != nil {
		return nil
	}
	return procStatusGroups(status)
}

func procStatusGroups(status []byte) []uint32 {
	for _, line := range strings.Split(string(status), "\n") {
		if !strings.HasPrefix(line, "Groups:") {
			continue
		}
		fields := strings.Fields(strings.TrimPrefix(line, "Groups:"))
		out := make([]uint32, 0, len(fields))
		for _, field := range fields {
			v, err := strconv.ParseUint(field, 10, 32)
			if err != nil {
				continue
			}
			out = append(out, uint32(v))
		}
		return out
	}
	return nil
}

func parentDirOf(p string) string {
	dir := pathpkg.Dir(p)
	if dir == "." || dir == "" {
		return "/"
	}
	return dir
}

// publishWriteLength refreshes the inode's size and the cached listing
// entry when a buffered write grew the file (v1 UpdateLength /
// cacheFileForPath at write time): stats racing the commit boundary must
// observe the writer's length, not the pre-write remote image.
func (f *FS) publishWriteLength(ino uint64, eof int64) {
	entry, ok := f.inodes.GetEntry(ino)
	if !ok || eof <= entry.Size {
		return
	}
	f.inodes.UpdateSize(ino, eof)
	if f.Ctx.DirCache != nil {
		f.Ctx.DirCache.Upsert(parentDirOf(entry.Path), fs.DirEntryInfo{
			Name:          pathpkg.Base(entry.Path),
			Size:          eof,
			IsDir:         false,
			Mtime:         time.Now(),
			Mode:          entry.Mode,
			HasMode:       entry.HasMode,
			LocalMutation: true,
		})
	}
}

// StartErr reports the error from chain Start, once Init has run.
func (f *FS) StartErr() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.startErr
}

// classifyDrainErr sorts a phase failure into v1's drain error kinds —
// timeout, remote_timeout_or_retryable, canceled — which the syncfs errno
// mapping (ETIMEDOUT/EAGAIN/EINTR) reads.
func classifyDrainErr(err error) string {
	if err == nil {
		return ""
	}
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return "remote_timeout_or_retryable"
	}
	return "drain"
}

// MemoryBudget reports the process-wide memory budget (nil when disabled).
func (f *FS) MemoryBudget() *membudget.Budget {
	if f == nil {
		return nil
	}
	return f.budget
}

// Drain quiesces the mount for `drive9 mount drain` (v1 phase shape): open
// handles flush first (an fd held open across drain must have its buffered
// image committed), the plugin chain drains its queues (debounced uploads +
// commit queue inside writeback), and kernel notifications are waited out.
// The pending snapshot and syncfs support fields mirror v1's response.
func (f *FS) Drain(ctx context.Context) mountcontrol.DrainResponse {
	// v1 drainMu: a syncfs(2) and a `drive9 mount drain` racing the same
	// quiesce must serialize, not interleave phases.
	f.drainMu.Lock()
	defer f.drainMu.Unlock()
	startedAt := time.Now().UTC()
	resp := mountcontrol.NewDrainResponse(f.mountPt, startedAt)
	f.populateNativeSyncFSSupport(&resp)
	runPhase := func(name string, fn func() error) bool {
		phaseStart := time.Now()
		err := fn()
		phase := mountcontrol.DrainPhase{Name: name, DurationMS: time.Since(phaseStart).Milliseconds()}
		if err != nil {
			phase.Error = err.Error()
		}
		resp.Phases = append(resp.Phases, phase)
		if err == nil {
			return true
		}
		resp.Fail(classifyDrainErr(err), f.mountPt, err)
		return false
	}
	if !runPhase("flush_open_handles", func() error { return f.flushOpenHandles(ctx) }) {
		resp.Finish(time.Now().UTC())
		return resp
	}
	if !runPhase("writeback_uploader", func() error { return f.chain.Drain(ctx) }) {
		resp.Finish(time.Now().UTC())
		return resp
	}
	// v1's drain JSON carried the commit-queue wait as its own phase; the
	// chain drain above already covered the work, and WaitIdle is
	// idempotent — the restated phase keeps the contract stable.
	queueIdle := func(context.Context) error { return nil }
	for _, h := range f.chain.Handlers() {
		if q, is := h.(interface{ WaitCommitQueueIdle(context.Context) error }); is {
			queueIdle = q.WaitCommitQueueIdle
			break
		}
	}
	if !runPhase("commit_queue", func() error { return queueIdle(ctx) }) {
		resp.Finish(time.Now().UTC())
		return resp
	}
	if !runPhase("deferred_unlinks", func() error { return f.drainDeferredUnlinks(ctx) }) {
		resp.Finish(time.Now().UTC())
		return resp
	}
	if !runPhase("notifications", func() error { return f.notifications.wait(ctx) }) {
		resp.Finish(time.Now().UTC())
		return resp
	}
	// v1 drainPendingWorkError: a drain that leaves write-side work behind
	// (conflicted commits, uploader-cached snapshots, dirty handles) fails
	// — syncfs(2) and `drive9 mount drain` must not report success over
	// abandoned data.
	for _, h := range f.chain.Handlers() {
		if p, is := h.(interface{ DrainPending() (string, int) }); is {
			if reason, n := p.DrainPending(); n > 0 {
				resp.Fail("pending_work_remaining", f.mountPt, fmt.Errorf("%s: %d entries remain", reason, n))
			}
			break
		}
	}
	if resp.OK {
		if n := f.closedDeferredUnlinkCount(); n > 0 {
			resp.Fail("pending_work_remaining", f.mountPt, fmt.Errorf("deferred_unlinks: %d entries remain", n))
		}
	}
	f.snapshotDrainPending(&resp)
	resp.Finish(time.Now().UTC())
	return resp
}

// populateNativeSyncFSSupport fills the FUSE protocol version and the
// native-syncfs support flag (v1: only after a real SyncFs was observed).
func (f *FS) populateNativeSyncFSSupport(resp *mountcontrol.DrainResponse) {
	if resp == nil {
		return
	}
	if s := f.currentServer(); s != nil {
		if settings := s.KernelSettings(); settings != nil {
			resp.FUSEProtocolMajor = settings.Major
			resp.FUSEProtocolMinor = settings.Minor
		}
	}
	resp.NativeSyncFSSupported = f.nativeSyncFSSeen.Load()
}

// snapshotDrainPending reports undrained work (v1 snapshotDrainPending).
func (f *FS) snapshotDrainPending(resp *mountcontrol.DrainResponse) {
	resp.Pending.OpenHandles = f.handles.len()
	for _, h := range f.chain.Handlers() {
		if ds, is := h.(interface {
			DrainSnapshot() (int, int, int, int, int, int64, int, int, int, int64)
		}); is {
			dirty, qPending, qInFlight, qDelayed, qConflicts, qBytes, uQueued, uInFlight, uCached, uCachedBytes := ds.DrainSnapshot()
			resp.Pending.DirtyHandles = dirty
			resp.Pending.CommitQueuePending = qPending
			resp.Pending.CommitQueueBytes = qBytes
			resp.Pending.CommitQueueInFlight = qInFlight
			resp.Pending.CommitQueueDelayed = qDelayed
			resp.Pending.CommitQueueConflicts = qConflicts
			resp.Pending.UploaderQueued = uQueued
			resp.Pending.UploaderInFlight = uInFlight
			resp.Pending.UploaderCached = uCached
			resp.Pending.UploaderCachedBytes = uCachedBytes
			return
		}
	}
	if pending, bytes, ok := f.chainPendingStats(); ok {
		resp.Pending.CommitQueuePending = pending
		resp.Pending.CommitQueueBytes = bytes
	}
}

// chainPendingStats asks the write plane for queue depths. The
// capability is the stats method itself: matching on Queue()'s return
// type can never succeed (Go return types are invariant, so the real
// *CommitQueue does not implement an interface{} variant) and the drain
// snapshot always answered zero.
func (f *FS) chainPendingStats() (pending int, bytes int64, ok bool) {
	for _, h := range f.chain.Handlers() {
		if q, is := h.(interface {
			QueuePendingStats() (int, int64)
		}); is {
			pending, bytes = q.QueuePendingStats()
			return pending, bytes, true
		}
	}
	return 0, 0, false
}

// SyncFs serves syncfs(2) with a full drain (v1): records the observation
// so the drain response may advertise native support afterwards.
func (f *FS) SyncFs(cancel <-chan struct{}, header *gofuse.InHeader) gofuse.Status {
	start := time.Now()
	f.nativeSyncFSSeen.Store(true)
	ctx, cf := fuseCtx(cancel)
	defer cf()
	resp := f.Drain(ctx)
	st := gofuse.OK
	if !resp.OK {
		st = drainResponseStatus(resp)
	}
	f.recordFuseOp("syncfs", st, time.Since(start), 0)
	return st
}

// drainResponseStatus maps drain failures onto kernel errnos (v1).
func drainResponseStatus(resp mountcontrol.DrainResponse) gofuse.Status {
	switch resp.ErrorKind {
	case "timeout":
		return gofuse.Status(syscall.ETIMEDOUT)
	case "remote_timeout_or_retryable":
		return gofuse.Status(syscall.EAGAIN)
	case "canceled":
		return gofuse.Status(syscall.EINTR)
	default:
		return gofuse.EIO
	}
}

// flushOpenHandles commits every live kernel handle's buffered image with a
// per-handle deadline, mirroring v1's FlushAll walk over fileHandles.
func (f *FS) flushOpenHandles(ctx context.Context) error {
	f.handles.mu.Lock()
	snapshot := make([]*fileHandle, 0, len(f.handles.m))
	for _, h := range f.handles.m {
		snapshot = append(snapshot, h)
	}
	f.handles.mu.Unlock()
	var err error
	for _, h := range snapshot {
		if h.h == nil {
			continue
		}
		hctx, cf := context.WithTimeout(ctx, 30*time.Second)
		if ferr := h.h.Flush(hctx); ferr != nil {
			err = errors.Join(err, fmt.Errorf("flush open handle %s: %w", f.openIdx.CurrentOrLastPath(h), ferr))
		}
		cf()
	}
	return err
}

func (f *FS) String() string { return "fuse" }

func (f *FS) SetDebug(debug bool) {}

// debugf logs the application-level trace (v1 --debug): mounted behind
// Options.Debug; zero cost when off.
func (f *FS) debugf(format string, args ...any) {
	if !f.debug {
		return
	}
	fmt.Fprintf(os.Stderr, "dat9 debug: "+format+"\n", args...)
}

func (f *FS) Init(s *gofuse.Server) {
	f.mu.Lock()
	f.server = s
	f.mu.Unlock()
	// Plugins start off the serve loop: go-fuse invokes Init synchronously
	// in the reader goroutine, and a slow plugin Start (HTTP reloads) would
	// stall every subsequent kernel request behind it. Mount already ran
	// Init2 before Serve; the once-guard keeps a second FUSE_INIT (or a
	// serve-loop replay) from starting every plugin twice — SSE layers a
	// second stream and leaks the first goroutine otherwise.
	f.startPluginsOnce()
}

func (f *FS) startPluginsOnce() {
	f.mu.Lock()
	if f.started {
		f.mu.Unlock()
		return
	}
	f.started = true
	f.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	err := f.chain.Start(ctx)
	f.mu.Lock()
	f.startErr = err
	f.mu.Unlock()
	cancel()
}

func (f *FS) pluginsStarted() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.started
}

// Init2 lets the mount entry start plugins with its own bounded context
// before serve begins (tests use it deterministically).
func (f *FS) Init2(ctx context.Context) {
	f.mu.Lock()
	if f.started {
		f.mu.Unlock()
		return
	}
	f.started = true
	f.mu.Unlock()
	err := f.chain.Start(ctx)
	f.mu.Lock()
	f.startErr = err
	f.mu.Unlock()
}

func (f *FS) OnUnmount() {
	f.unmounted.Store(true)
	// v1 printed the perf summary at unmount (printSummary on stderr):
	// "drive9: FUSE perf summary uptime=..." plus the counter blocks the
	// git-ops budget guard greps (workspace refresh accounting).
	if summary := f.perf.SummaryString(); summary != "" {
		fmt.Fprintf(os.Stderr, "drive9: FUSE perf summary uptime=%s\n%s",
			f.perf.UptimeString(), summary)
	}
	if line := f.perf.GitWorkspaceLine(); line != "" {
		fmt.Fprintln(os.Stderr, line)
	}
	for _, line := range f.perf.PerfLines() {
		fmt.Fprintln(os.Stderr, line)
	}
	if line := f.perf.CommitLine(); line != "" {
		fmt.Fprintln(os.Stderr, line)
	}
	_ = f.chain.Stop(context.Background())
}

func (f *FS) Forget(nodeid, nlookup uint64) {
	entry, ok := f.inodes.GetEntry(nodeid)
	// v1 shouldPreserveForgottenInode: a forgotten inode with open handles
	// or pending write-plane state keeps its path mapping, so fds of
	// unlinked files keep resolving and the inode number stays stable until
	// the state drains. Metadata-only specials are kept inside the table.
	keep := ok && !entry.IsDir && f.shouldPreserveForgotten(entry)
	if forgotten, lastLookup := f.inodes.ForgetReclaim(nodeid, nlookup, keep); lastLookup {
		f.reclaimForgottenUnicodeSpellings(forgotten)
	}
}

func (f *FS) shouldPreserveForgotten(entry *InodeEntry) bool {
	if len(f.openIdx.SnapshotInode(entry.Ino)) > 0 {
		return true
	}
	for _, h := range f.chain.Handlers() {
		if k, ok := h.(fs.ForgetKeeper); ok && k.KeepForgotten(entry.Path) {
			return true
		}
	}
	return false
}

// ---------------------------------------------------------------------------
// Identity tables
// ---------------------------------------------------------------------------

type fileHandle struct {
	ino   uint64
	path  string // view path as known to the kernel
	flags uint32
	h     fs.Handle // decorator chain head
	// direct records an open that replied FOPEN_DIRECT_IO: its writes
	// bypass the kernel page cache, so pages a KEEP_CACHE sibling of the
	// inode holds must be dropped by the facade (see Write).
	direct bool
	// flushedAtNano records the UnixNano timestamp of the most recent
	// FUSE_FLUSH on this descriptor; releasing records that FUSE_RELEASE has
	// started. Keeping the two distinct lets Rmdir avoid stalling on a dup'd
	// descriptor where one reference flushed/closed while another remains open.
	flushedAtNano atomic.Int64
	releasing     atomic.Bool
}

type handleTable struct {
	mu sync.Mutex
	m  map[uint64]*fileHandle
}

func (t *handleTable) put(fh uint64, h *fileHandle) {
	t.mu.Lock()
	t.m[fh] = h
	t.mu.Unlock()
}

func (t *handleTable) get(fh uint64) (*fileHandle, bool) {
	t.mu.Lock()
	h, ok := t.m[fh]
	t.mu.Unlock()
	return h, ok
}

func (t *handleTable) len() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.m)
}

func (t *handleTable) drop(fh uint64) (*fileHandle, bool) {
	t.mu.Lock()
	h, ok := t.m[fh]
	delete(t.m, fh)
	t.mu.Unlock()
	return h, ok
}

const (
	dirBindingCurrent uint32 = iota
	dirBindingChildrenChanged
	dirBindingRetired
)

type dirHandle struct {
	readOnce     sync.Once
	readToken    chan struct{}
	path         string
	ino          uint64
	attr         fs.Attr
	entries      []fs.Entry // stable snapshot for one enumeration sequence
	snapshotSeq  uint64     // inode metadata sequence captured before snapshot load
	pinnedAtOpen bool
	listed       bool // guarded by the read token

	snapshotGen   uint64
	snapshotEpoch uint64
	bindingChange atomic.Uint32

	// stale records a reset that could not take the read token: the next
	// enumeration (which holds it) must drop the snapshot.
	staleMu sync.Mutex
	stale   bool
}

// resetEntries drops the enumeration snapshot. A page in flight keeps its
// token (the caller may be the very goroutine that triggered the reset, so
// blocking would deadlock): that page's install is fenced by viewGen and
// the next enumeration refetches.
func (dh *dirHandle) resetEntries() {
	if !dh.tryLockRead() {
		// The page in flight will release the token after this reset
		// passed; without a durable mark the (possibly already installed)
		// snapshot would survive until closedir.
		dh.staleMu.Lock()
		dh.stale = true
		dh.staleMu.Unlock()
		return
	}
	dh.entries = nil
	dh.unlockRead()
}

// takeStale reports and clears a reset that arrived while the handle was
// busy; callers hold the read token.
func (dh *dirHandle) takeStale() bool {
	dh.staleMu.Lock()
	stale := dh.stale
	dh.stale = false
	dh.staleMu.Unlock()
	return stale
}

// tryLockRead is lockRead without blocking.
func (dh *dirHandle) tryLockRead() bool {
	dh.readOnce.Do(func() {
		dh.readToken = make(chan struct{}, 1)
		dh.readToken <- struct{}{}
	})
	select {
	case <-dh.readToken:
		return true
	default:
		return false
	}
}

// lockRead serializes READDIR/READDIRPLUS on one handle and honors kernel
// interrupts (v1 DirHandle.lockRead -> EINTR).
func (dh *dirHandle) lockRead(ctx context.Context) bool {
	dh.readOnce.Do(func() {
		dh.readToken = make(chan struct{}, 1)
		dh.readToken <- struct{}{}
	})
	if ctx.Err() != nil {
		return false
	}
	select {
	case <-ctx.Done():
		return false
	case <-dh.readToken:
		if ctx.Err() != nil {
			dh.readToken <- struct{}{}
			return false
		}
		return true
	}
}

func (dh *dirHandle) unlockRead() {
	dh.readToken <- struct{}{}
}

type dirTable struct {
	mu sync.Mutex
	m  map[uint64]*dirHandle
}

func (t *dirTable) put(fh uint64, d *dirHandle) {
	t.mu.Lock()
	t.m[fh] = d
	t.mu.Unlock()
}

// snapshot returns the open directory handles for a reset sweep.
func (t *dirTable) snapshot() []*dirHandle {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make([]*dirHandle, 0, len(t.m))
	for _, d := range t.m {
		out = append(out, d)
	}
	return out
}

func (t *dirTable) get(fh uint64) (*dirHandle, bool) {
	t.mu.Lock()
	d, ok := t.m[fh]
	t.mu.Unlock()
	return d, ok
}

func (t *dirTable) len() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.m)
}

func (t *dirTable) drop(fh uint64) (*dirHandle, bool) {
	t.mu.Lock()
	d, ok := t.m[fh]
	delete(t.m, fh)
	t.mu.Unlock()
	return d, ok
}

// lockTable implements fs.LockTable. HandleLock is taken by this facade
// around mutating data operations; every handle decorator below the facade
// assumes it held (the framework's concurrency contract).
type lockTable struct {
	paths   stripe[string]
	handles stripe[uint64]
}

func (l *lockTable) PathLock(path string) func() { return l.paths.lock(path) }

func (l *lockTable) HandleLock(fh uint64) func() { return l.handles.lock(fh) }

// stripe is a lock-per-key table without eviction; a mount observes a
// bounded set of paths and handles.
type stripe[K comparable] struct {
	mu sync.Mutex
	m  map[K]*sync.Mutex
}

func (s *stripe[K]) lock(k K) func() {
	s.mu.Lock()
	if s.m == nil {
		s.m = map[K]*sync.Mutex{}
	}
	l := s.m[k]
	if l == nil {
		l = &sync.Mutex{}
		s.m[k] = l
	}
	s.mu.Unlock()
	l.Lock()
	return l.Unlock
}

func parentDir(p string) string {
	if i := strings.LastIndexByte(p, '/'); i > 0 {
		return p[:i]
	}
	return "/"
}

// fillAttr ports v1's fillAttr: ownership falls back to the mount owner
// unless the entry carries one (chown is mount-local); zero times fall back
// to now; explicit SetAttr time overrides win over server stats; nlink
// prefers the inode's live alias count (hardlinks) with the v1 floors; rdev
// rides specials.
func (f *FS) fillAttr(a fs.Attr, ino uint64, out *gofuse.Attr) {
	var entry *InodeEntry
	if ino != 0 {
		entry, _ = f.inodes.GetEntry(ino)
	}
	size := a.Size
	if size < 0 {
		size = 0
	}
	out.Ino = ino
	out.Size = uint64(size)
	if out.Size > 0 {
		out.Blocks = (out.Size + 511) / 512
	}
	out.Mode = modeBitsOf(a)
	if entry != nil && entry.HasMode && out.Mode&syscall.S_IFMT == syscall.S_IFREG {
		// The chain below can degrade a symlink/special to a plain
		// regular attr (namespace rows rebuilt from bookkeeping carry no
		// kind); the entry's recorded type bits are the inode's identity —
		// a reply that retypes the inode makes the kernel mark it bad.
		switch entry.Mode & syscall.S_IFMT {
		case syscall.S_IFLNK, syscall.S_IFIFO, syscall.S_IFCHR,
			syscall.S_IFBLK, syscall.S_IFSOCK, syscall.S_IFDIR:
			out.Mode = entry.Mode&syscall.S_IFMT | out.Mode&0o777
		}
	}
	out.Uid, out.Gid = f.uid, f.gid
	if a.HasUID || a.HasGID {
		// The kernel's chown may set only one field; the other keeps the
		// mount/entry fallback instead of the request's preserve sentinel.
		if a.HasUID {
			out.Uid = a.Uid
		}
		if a.HasGID {
			out.Gid = a.Gid
		}
	} else if a.HasOwner {
		out.Uid, out.Gid = a.Uid, a.Gid
	}
	if entry != nil {
		if entry.HasUID {
			out.Uid = entry.Uid
		}
		if entry.HasGID {
			out.Gid = entry.Gid
		}
	}
	mtime := a.Mtime
	if entry != nil && entry.MtimeOverride != nil {
		mtime = *entry.MtimeOverride
	} else if entry != nil && entry.Mtime.After(mtime) {
		// Locally advanced mtimes (parent touch on child changes, setattr
		// settles) outrank the chain/listing value they race (v1 serves
		// dir mtimes from the inode table).
		mtime = entry.Mtime
	}
	if mtime.IsZero() {
		mtime = time.Now().Truncate(time.Second)
	}
	atime := a.Atime
	if entry != nil && entry.AtimeOverride != nil {
		atime = *entry.AtimeOverride
	}
	if atime.IsZero() {
		atime = mtime
	}
	ctime := mtime
	if entry != nil && entry.Ctime.After(ctime) {
		// v1 serves ctime from the entry: link-count changes (link/unlink)
		// and metadata settles advance it without touching mtime.
		ctime = entry.Ctime
	}
	out.SetTimes(&atime, &mtime, &ctime)
	out.Rdev = a.Rdev
	if entry != nil && entry.Rdev != 0 {
		// A tracked Rdev overrides the reply (local mknod state); a zero
		// entry value is simply "none recorded" and must not erase the
		// stat's authoritative device number.
		out.Rdev = entry.Rdev
	}
	nlink := a.Nlink
	if entry != nil {
		// The tracked path count and the recorded count both describe the
		// same server object; the larger one is the fresher view (a
		// listing row pre-dating an in-mount unlink says 2 while Paths
		// already dropped to 1 — and a freshly listed alias row says 2
		// before this mount has walked the sibling directory).
		if entry.Nlink > nlink {
			nlink = entry.Nlink
		}
		if n := uint32(len(entry.Paths)); n > nlink && !entry.IsDir {
			nlink = n
		}
	}
	if a.IsDir() {
		if nlink == 0 {
			nlink = 2
		}
	} else if nlink == 0 && (entry == nil || !entry.Unlinked) {
		nlink = 1
	}
	out.Nlink = nlink
}

// attrTTLFor clamps the mount TTL for paths a data plane revalidates on
// its own cadence (v1 extentAttrTimeoutFor + clampExtentTTL: a JuiceFS
// ~1s hint must not lengthen what the user configured, and the mount TTL
// stays the upper bound).
func (f *FS) attrTTLFor(path string) time.Duration {
	if f.exclusive {
		return f.attrTTL
	}
	for _, h := range f.ttlHinters {
		if ttl, ok := h.EntryTTLHint(path); ok {
			if ttl > 0 && ttl < f.attrTTL {
				return ttl
			}
			return f.attrTTL
		}
	}
	return f.attrTTL
}

// ownerPresence resolves the split owner-presence flags. HasOwner is the
// coarse "either field" form and is used only when neither split flag is
// present; OR-ing it into both fields marked an absent owner authoritative.
func ownerPresence(a *fs.Attr) (hasUID, hasGID bool) {
	if a == nil {
		return false, false
	}
	if a.HasUID || a.HasGID {
		return a.HasUID, a.HasGID
	}
	if a.HasOwner {
		return true, true
	}
	return false, false
}

func (f *FS) fillEntryOut(path string, a *fs.Attr, isDir bool, out *gofuse.EntryOut) {
	var size int64
	if a != nil {
		size = a.Size
	}
	// v1 passes `now` when the chain carries no timestamp; a chain mtime
	// (git clean-tree files serve a stable per-commit time) seeds the
	// entry so repeated stats answer the same instant — git's index trust
	// depends on it. The table never rewinds a locally advanced clock.
	seed := time.Now().Truncate(time.Second)
	if a != nil && !a.Mtime.IsZero() {
		seed = a.Mtime
	}
	var ino uint64
	if a != nil && a.ResourceID != "" {
		// Hardlink paths sharing one server object in the same drive
		// share one FUSE inode (stable st_ino, shared page cache).
		ino = f.inodes.lookupWithFSID(path, a.ResourceID, a.PublishedFSID, a.Nlink, isDir, size, seed)
	} else {
		ino = f.inodes.Lookup(path, isDir, size, seed)
	}
	out.NodeId = ino
	if isDir {
		f.inodes.setProjectedDir(ino, a != nil && a.IsProjectedDirectory())
	}
	if a != nil {
		hasUID, hasGID := ownerPresence(a)
		if hasUID || hasGID {
			// A lookup reply is authoritative for ownership too. Persisting it
			// here is what lets the open gate use the real owner instead of the
			// mount default (extent files owned by another uid are the concrete
			// case: the reply carries Uid/Gid, but only the mode was stored).
			f.inodes.UpdateOwner(ino, a.Uid, a.Gid, hasUID, hasGID)
		}
		// Keep the inode's CAS base in sync with the reply. Read-only Open
		// may answer from a revision-bound row without re-stating; without
		// persisting it here that row would carry revision 0 and every
		// Lookup → Open would pay the stat Lookup had just answered.
		if a.Rev > 0 {
			f.inodes.UpdateRevision(ino, a.Rev)
		}
		f.fillAttr(*a, ino, &out.Attr)
		mode := a.Mode
		if mode&syscall.S_IFMT == 0 || mode&syscall.S_IFMT == syscall.S_IFREG {
			if a.Kind == fs.KindSymlink {
				mode = syscall.S_IFLNK | mode&0o777
			}
		}
		if mode&syscall.S_IFMT != 0 && mode&syscall.S_IFMT != syscall.S_IFREG {
			// keep the type bits on the identity so Forget keeps the
			// entry alive (metadata-only specials) and later bookkeeping
			// (chown listing refreshes) cannot degrade the entry to a
			// plain regular mode — a retyped reply makes the kernel mark
			// the live inode bad (the lchown EIO class).
			f.inodes.UpdateMode(ino, mode)
		} else if isDir {
			// A directory's permission set is authoritative too, a ZERO
			// set included: the ancestor SEARCH check reads the entry, and
			// skipping 000 kept the old 0755 authorizing traversal after a
			// remote chmod(000). Keep the directory type.
			f.inodes.UpdateMode(ino, syscall.S_IFDIR|mode&0o7777)
		} else {
			// Regular files record their permission bits too — a ZERO set
			// included: the open access gate (no default_permissions) keys
			// on entry.HasMode, and skipping 000 left the old 0644
			// authorizing an open after a remote chmod(000). The terminal
			// only answers a zero mode when it is authoritative.
			f.inodes.UpdateMode(ino, syscall.S_IFREG|mode&0o7777)
		}
	} else {
		out.Ino = ino
		out.Nlink = 1
		if isDir {
			out.Mode = syscall.S_IFDIR | 0o755
		} else {
			out.Mode = syscall.S_IFREG | 0o644
		}
	}
	entryTTL := f.entryTTL
	if !f.exclusive && isLockFilePath(path) {
		// v1: lock files carry no entry cache — O_CREAT|O_EXCL probes must
		// revalidate immediately instead of trusting a cached ENOENT.
		entryTTL = 0
	}
	attrTTL := f.attrTTLFor(path)
	if attrTTL < entryTTL {
		entryTTL = attrTTL
	}
	if f.overlayPublishedPath(path) {
		attrTTL, entryTTL = 0, 0
	}
	out.SetAttrTimeout(attrTTL)
	out.SetEntryTimeout(entryTTL)
}

// isLockFilePath matches v1: any basename ending in .lock.
func isLockFilePath(p string) bool {
	return strings.HasSuffix(pathpkg.Base(p), ".lock")
}

// entryTTLFor is fillEntryOut's rule for per-name listings.
func (f *FS) entryTTLFor(name string) time.Duration {
	if !f.exclusive && strings.HasSuffix(name, ".lock") {
		return 0
	}
	return f.entryTTL
}

// mutated records a kernel-initiated namespace mutation: advance the path
// epoch (cross-plugin handoffs must re-check freshness) and emit the event
// for observers such as caches and overlay layers. Deleted paths only get
// the event — bumping their epoch would re-materialize inode state for a
// path that no longer exists. (v1 equivalents: dirCache.Remove/Upsert,
// cacheNegativePath, invalidateReadCacheAndTargets — all event-driven here.)
// mutatedRename emits the successful-rename signal: a plain EventWrite on
// the destination carrying RenamedTo, so plane-local stores (xattrs)
// follow the move even when an outer extension claimed the dispatch —
// the same bookkeeping v1 did in shared rename handling.
func (f *FS) mutatedRename(oldPath, newPath string) {
	f.epoch.NextEpoch(newPath)
	f.epoch.NextEpoch(oldPath)
	f.events.Emit(fs.Event{Kind: fs.EventWrite, Path: oldPath, RenamedTo: newPath})
}

func (f *FS) mutated(kind fs.EventKind, paths ...string) {
	for _, p := range paths {
		if p == "" {
			continue
		}
		if kind != fs.EventDelete && kind != fs.EventInvalidated {
			f.epoch.NextEpoch(p)
		}
		f.events.Emit(fs.Event{Kind: kind, Path: p})
	}
}

// ---------------------------------------------------------------------------
// Namespace operations
// ---------------------------------------------------------------------------

func (f *FS) Lookup(cancel <-chan struct{}, header *gofuse.InHeader, name string, out *gofuse.EntryOut) gofuse.Status {
	child, st := f.childOf(header.NodeId, name)
	if st != gofuse.OK {
		return st
	}
	if f.isDeferredUnlink(child) {
		out.SetEntryTimeout(f.negEntryTTL)
		return gofuse.ENOENT
	}
	ctx, cf := fuseCtx(cancel)
	defer cf()
	start := time.Now()
	cache := f.publishedOpens
	routed := f.needsPublishedOverlayCheck(child)
	lockView := cache != nil || routed
	var retired []retiredOverlayAlias
	if routed {
		gate := f.openNameLock(child)
		gate.Lock()
		defer func() {
			gate.Unlock()
			f.notifyOverlayAliases(retired)
		}()
	}
	if cache != nil && !routed {
		f.viewMu.Lock()
		if attr, ok := f.publishedAttrsLocked(child, 0); ok {
			f.fillEntryOut(child, &attr, attr.IsDir(), out)
			f.viewMu.Unlock()
			f.recordUnicodeSpelling(header.NodeId, name, child)
			f.recordHandleOp(fs.OpLookup, start, nil, 0)
			return gofuse.OK
		}
		f.viewMu.Unlock()
	}
	var res fs.Result
	var err error
	var evidence pathAttrEvidence
	negTTL := f.negEntryTTL
	deadline := time.Now().Add(namespaceViewQuietWait)
	for attempt := 0; ; attempt++ {
		op := fs.Op{Kind: fs.OpLookup, Path: child, Ino: header.NodeId, Kernel: header, Caller: fs.CallerFrom(*header)}
		res, evidence, err = f.dispatchPathAttr(ctx, &op, cache != nil)
		if lockView {
			f.viewMu.Lock()
		}
		if evidence.currentLocked(f, &op, routed) {
			evidence.rememberLocked(f.publishedBatch)
			if op.PublishedAttr != nil && op.PublishedAttr.Missing {
				// Recheck the binding and overlay on the next kernel lookup.
				negTTL = 0
			}
			if lockView {
				defer f.viewMu.Unlock()
			}
			if routed && res.OverlayClaimed {
				retired = f.noteOverlayClaimLocked(child)
			}
			break
		}
		if lockView {
			f.viewMu.Unlock()
		}
		// A stale reply is retried regardless of its status: a delayed 404
		// from the replaced view must not be cached as a negative entry
		// while the new view has the file.
		if attempt >= 120 || (attempt >= statViewRetries && time.Now().After(deadline)) {
			// The reply kept describing a replaced view: EAGAIN so the
			// caller retries instead of caching pre-reset identity.
			f.recordHandleOp(fs.OpLookup, start, nil, 0)
			return gofuse.EAGAIN
		}
		time.Sleep(2 * time.Millisecond)
	}
	f.recordHandleOp(fs.OpLookup, start, err, 0)
	if err != nil {
		// v1 cached the negative entry only for genuine misses; other
		// failures must not poison the name for the negative TTL.
		if fs.IsNotFound(err) {
			out.SetEntryTimeout(negTTL)
		}
		return fs.StatusOf(err)
	}
	isDir := res.Attr != nil && res.Attr.IsDir()
	f.fillEntryOut(child, res.Attr, isDir, out)
	if cache != nil {
		f.rememberPublishedAttrsLocked(child, out.NodeId, res.Attr)
		f.rememberLookupPageLocked(child, out.NodeId, evidence.lookup, evidence)
	}
	f.recordUnicodeSpelling(header.NodeId, name, child)
	return gofuse.OK
}

func (f *FS) GetAttr(cancel <-chan struct{}, input *gofuse.GetAttrIn, out *gofuse.AttrOut) gofuse.Status {
	// dispatchPath: a detached inode answers by descriptor only — the fd's
	// fstat keeps serving the entry attrs (Unlinked branch below); without
	// a descriptor the tombstone answers ENOENT like every pathname op.
	path, ok := f.dispatchPath(input.NodeId, input.Fh())
	if !ok {
		return f.overlayRetiredStatus(input.NodeId)
	}
	routed := f.needsPublishedOverlayCheck(path)
	// An unlinked-while-open inode serves attrs from the entry (v1): the
	// name is gone (negative row), but the open fd's fstat must keep
	// answering with nlink=0 and the remembered size/mode.
	handle, hasHandle := f.handles.get(input.Fh())
	pinned := false
	if hasHandle && handle.ino == input.NodeId {
		_, pinned = handle.h.(*publishedFileHandle)
	}
	if entry, ok := f.inodes.GetEntry(input.NodeId); ok && (entry.Unlinked || pinned) {
		f.fillAttr(entryToAttr(entry), input.NodeId, &out.Attr)
		out.SetTimeout(f.attrTTL)
		return gofuse.OK
	}
	// v1: the root and directories answer from the inode entry — directory
	// attrs come from mkdir time and never revalidate (some deployments
	// reject HEAD on directories outright). Only files refresh remotely.
	boundFS, _, bindingAncestor := f.bindingScope(path)
	if f.localDirAttrs && !routed && boundFS.client == nil && !bindingAncestor {
		if entry, ok := f.inodes.GetEntry(input.NodeId); ok && (input.NodeId == 1 || entry.IsDir) {
			f.fillAttr(entryToAttr(entry), input.NodeId, &out.Attr)
			out.SetTimeout(f.attrTTL)
			return gofuse.OK
		}
	}
	cachePathAttrs := !hasHandle && f.publishedOpens != nil
	lockView := cachePathAttrs || routed
	if cachePathAttrs && !routed {
		f.viewMu.Lock()
		if attr, ok := f.publishedAttrsLocked(path, input.NodeId); ok {
			f.fillAttr(attr, input.NodeId, &out.Attr)
			out.SetTimeout(f.attrTTL)
			f.viewMu.Unlock()
			return gofuse.OK
		}
		f.viewMu.Unlock()
	}
	ctx, cf := fuseCtx(cancel)
	defer cf()
	preModeRevertGen := f.inodes.ModeRevertGen(input.NodeId)
	var res fs.Result
	var st gofuse.Status
	deadline := time.Now().Add(namespaceViewQuietWait)
	for attempt := 0; ; attempt++ {
		op := fs.Op{Kind: fs.OpGetAttr, Path: path, Ino: input.NodeId, Fh: input.Fh(), Kernel: input, Caller: fs.CallerFrom(input.InHeader)}
		start := time.Now()
		result, evidence, err := f.dispatchPathAttr(ctx, &op, cachePathAttrs)
		res, st = result, fs.StatusOf(err)
		f.recordFuseOp(fs.OpGetAttr.String(), st, time.Since(start), 0)
		if lockView {
			f.viewMu.Lock()
		}
		if evidence.currentLocked(f, &op, routed) {
			// This attempt dispatched against the CURRENT view: its
			// result OR error (ENOENT/EACCES) is the answer.
			var retired []retiredOverlayAlias
			if lockView {
				defer func() {
					f.viewMu.Unlock()
					f.notifyOverlayAliases(retired)
				}()
			}
			if routed || (op.PublishedAttr != nil && op.PublishedAttr.Missing) {
				if mapped, ok := f.inodes.GetInode(path); !ok || mapped != input.NodeId {
					return gofuse.Status(syscall.ESTALE)
				}
			}
			if cachePathAttrs {
				evidence.rememberLocked(f.publishedBatch)
			}
			if routed && res.OverlayClaimed {
				retired = f.noteOverlayClaimLocked(path)
				if len(retired) != 0 {
					return gofuse.Status(syscall.ESTALE)
				}
			}
			break
		}
		if lockView {
			f.viewMu.Unlock()
		}
		// A stale reply is retried regardless of its status: a delayed 404
		// from the replaced view must not hide the new view's file.
		if attempt >= 120 || (attempt >= statViewRetries && time.Now().After(deadline)) {
			return gofuse.EAGAIN
		}
		time.Sleep(2 * time.Millisecond)
	}
	if st != gofuse.OK {
		return st
	}
	if res.Attr == nil {
		return gofuse.EIO
	}
	if entry, ok := f.inodes.GetEntry(input.NodeId); ok && publishedIdentityChanged(entry.ResourceID, entry.PublishedFSID, res.Attr.ResourceID, res.Attr.PublishedFSID) {
		return gofuse.Status(syscall.ESTALE)
	}
	// v1 getAttrOnce wrote the fresh stat back into the inode entry: size,
	// revision, mode, and identity update so later listing-driven views
	// (readdir's live-size rule, CAS bases) do not serve stale entry state.
	f.inodes.UpdateSize(input.NodeId, res.Attr.Size)
	if res.Attr.Rev > 0 {
		f.inodes.UpdateRevision(input.NodeId, res.Attr.Rev)
	}
	// A stat's permissions are authoritative, a zero permission set
	// included: skipping 000 here left a stale 0644 entry keeping the open
	// gate open after a remote chmod(000). The reply may carry permission
	// bits only, so restore the inode's immutable type.
	mode := res.Attr.Mode
	if mode&syscall.S_IFMT == 0 {
		if entry, eok := f.inodes.GetEntry(input.NodeId); eok && entry.HasMode && entry.Mode&syscall.S_IFMT != 0 {
			mode |= entry.Mode & syscall.S_IFMT
		} else if res.Attr.IsDir() {
			mode |= syscall.S_IFDIR
		} else if res.Attr.Kind == fs.KindSymlink {
			mode |= syscall.S_IFLNK
		} else {
			mode |= syscall.S_IFREG
		}
	}
	f.modeRevertMu.Lock()
	modeReverted := f.inodes.ModeRevertGen(input.NodeId) != preModeRevertGen
	if !modeReverted {
		f.inodes.UpdateMode(input.NodeId, mode)
	}
	if f.bindings != nil && res.Attr.IsDir() {
		f.inodes.setProjectedDir(input.NodeId, res.Attr.IsProjectedDirectory())
	}
	if res.Attr.ResourceID != "" || res.Attr.Nlink > 0 {
		f.inodes.SetIdentityWithKind(input.NodeId, res.Attr.ResourceID, res.Attr.Nlink, res.Attr.IsDir())
	}
	if cachePathAttrs && !modeReverted {
		f.rememberPublishedAttrsLocked(path, input.NodeId, res.Attr)
	}
	f.modeRevertMu.Unlock()
	f.fillAttr(*res.Attr, input.NodeId, &out.Attr)
	if routed || modeReverted {
		out.SetTimeout(0)
	} else {
		out.SetTimeout(f.attrTTL)
	}
	return gofuse.OK
}

// entryToAttr projects an inode-table entry onto the framework attr shape.
func entryToAttr(e *InodeEntry) fs.Attr {
	kind := fs.KindFile
	if e.IsDir {
		kind = fs.KindDir
	} else if e.HasMode && e.Mode&syscall.S_IFMT == syscall.S_IFLNK {
		kind = fs.KindSymlink
	}
	mode := e.Mode
	if !e.HasMode {
		mode = 0o644
		if e.IsDir {
			mode = 0o755
		}
	}
	return fs.Attr{Kind: kind, Mode: mode & 0o7777, Size: e.Size, Rev: e.Revision, Mtime: e.Mtime,
		Atime: e.Atime, Rdev: e.Rdev, Nlink: e.Nlink,
		Uid: e.Uid, Gid: e.Gid, HasOwner: e.HasUID || e.HasGID, HasUID: e.HasUID, HasGID: e.HasGID}
}

// posixNameMax is the kernel NAME_MAX the facade enforces (v1).
const posixNameMax = 255

// chownPreserveID is the kernel's uint32(-1) sentinel for "do not change
// this field" in chown calls (v1 resolveSetAttrOwner).
const chownPreserveID = ^uint32(0)

// resolveSetAttrOwner ports v1 resolveSetAttrOwner: normalize the preserve
// sentinel away.
func resolveSetAttrOwner(input *gofuse.SetAttrIn) (uid uint32, hasUID bool, gid uint32, hasGID bool) {
	uid, hasUID = input.GetUID()
	gid, hasGID = input.GetGID()
	if hasUID && uid == chownPreserveID {
		hasUID = false
	}
	if hasGID && gid == chownPreserveID {
		hasGID = false
	}
	return uid, hasUID, gid, hasGID
}

// checkSetAttrOwnerForCaller ports v1's EPERM rules (supplementary-group
// lookup aside — the caller's primary gid must match for group changes).
func (f *FS) checkSetAttrOwnerForCaller(caller fs.Caller, entry *InodeEntry, uid uint32, hasUID bool, gid uint32, hasGID bool) error {
	if !hasUID && !hasGID {
		return nil
	}
	curUid, curGid := f.uid, f.gid
	if entry != nil {
		if entry.HasUID {
			curUid = entry.Uid
		}
		if entry.HasGID {
			curGid = entry.Gid
		}
	}
	if hasUID && uid != curUid && caller.Uid != 0 {
		return syscall.EPERM
	}
	if hasGID && gid != curGid && caller.Uid != 0 {
		if caller.Uid != curUid {
			return syscall.EPERM
		}
		if caller.Gid != gid && !containsUint32(processSupplementaryGroups(caller.Pid), gid) {
			return syscall.EPERM
		}
	}
	return nil
}

// checkSetAttrModeForCaller ports v1 setAttrModeForCaller: a non-root,
// non-owner caller may only change the mode in the kernel's kill-priv form
// (SUID/SGID cleared alongside a write); anything else is EPERM. A non-root
// owner requesting SGID on a regular file keeps it only when their primary
// or supplementary groups include the file's group.
func (f *FS) checkSetAttrModeForCaller(caller fs.Caller, entry *InodeEntry, input *gofuse.SetAttrIn) (uint32, error) {
	mode := input.Mode & 0o7777
	ownerUid, ownerGid := f.uid, f.gid
	isRegular := true
	var oldMode uint32
	if entry != nil {
		if entry.HasUID {
			ownerUid = entry.Uid
		}
		if entry.HasGID {
			ownerGid = entry.Gid
		}
		if entry.HasMode {
			oldMode = entry.Mode & 0o7777
		}
		isRegular = !entry.IsDir && (entry.Mode&syscall.S_IFMT == syscall.S_IFREG || entry.Mode&syscall.S_IFMT == 0)
	}
	if caller.Uid != 0 && caller.Uid != ownerUid {
		cleared := mode &^ 0o6000
		oldCleared := oldMode &^ 0o6000
		if cleared == oldCleared && mode&0o6000 == 0 {
			return mode, nil
		}
		return 0, syscall.EPERM
	}
	if caller.Uid != 0 && isRegular && mode&0o2000 != 0 &&
		caller.Gid != ownerGid && !containsUint32(processSupplementaryGroups(caller.Pid), ownerGid) {
		mode &^= 0o2000
	}
	return mode, nil
}

func (f *FS) SetAttr(cancel <-chan struct{}, input *gofuse.SetAttrIn, out *gofuse.AttrOut) gofuse.Status {
	// A detached inode has no name to mutate, and the backend has no
	// object-bound metadata capability: a descriptor's recorded path names
	// the REPLACEMENT object at best (Core.setAttrOp dispatches by op.Path
	// even with a handle), so executing the mutation could chmod the
	// directory that took the name. Reject instead — ESTALE for the
	// descriptor form, ENOENT for the pathname form.
	setattrFH := uint64(0)
	if input.Valid&gofuse.FATTR_FH != 0 {
		setattrFH = input.Fh
	}
	const attrMutation = gofuse.FATTR_MODE | gofuse.FATTR_UID | gofuse.FATTR_GID | gofuse.FATTR_SIZE |
		gofuse.FATTR_ATIME | gofuse.FATTR_MTIME | gofuse.FATTR_ATIME_NOW | gofuse.FATTR_MTIME_NOW
	mutating := input.Valid&attrMutation != 0
	if _, pinned := f.openHandle(setattrFH).(*publishedFileHandle); mutating && pinned {
		return gofuse.Status(syscall.EROFS)
	}
	if mutating && f.publishedWritesBlocked() {
		return gofuse.Status(syscall.EROFS)
	}
	path, ok := f.inodes.GetPath(input.NodeId)
	if !ok {
		if setattrFH != 0 {
			return gofuse.Status(syscall.ESTALE)
		}
		return gofuse.ENOENT
	}
	if f.layerFenced() {
		return gofuse.EIO
	}
	entry, _ := f.inodes.GetEntry(input.NodeId)
	caller := fs.CallerFrom(input.InHeader)
	ctx, cf := fuseCtx(cancel)
	defer cf()
	if mutating && f.bindings != nil {
		boundFS, _, ancestor := f.bindingScope(path)
		if (boundFS.client != nil || ancestor && entry != nil && entry.ProjectedDir) && f.bindingRemoteOwned(ctx, path, caller) {
			return gofuse.Status(syscall.EROFS)
		}
		// A projected root can become local. Only a published inode must
		// be retired before the overlay can take its place.
		if boundFS.client != nil && entry != nil && fs.HasPublishedFSIdentity(entry.ResourceID, entry.PublishedFSID) {
			if st := f.checkPublishedOverlayOpen(ctx, entry, caller, f.viewGen.Load()); st != gofuse.OK {
				return st
			}
			return gofuse.Status(syscall.EROFS)
		}
	}
	// A path-level setattr (chmod/chown/truncate addressed by inode, no
	// FATTR_FH) is a mutation of the name: without default_permissions the
	// kernel does not check the path prefix, so the caller must hold SEARCH
	// permission on every ancestor — a chmod previously succeeded for a
	// caller that could not traverse the parent. Descriptor ops were gated
	// at open and stay exempt.
	if !f.defaultPermissions && input.Valid&gofuse.FATTR_FH == 0 && input.Fh == 0 {
		if st := f.checkAncestorSearch(ctx, path, caller); st != gofuse.OK {
			return st
		}
	}
	if f.layerFenced() {
		return gofuse.EIO
	}
	uid, hasUID, gid, hasGID := resolveSetAttrOwner(input)
	guarded := false
	var issued *fs.Op
	var dispatchOK, settled bool
	var localOutcome fs.LocalSetAttrOutcome
	var permissionGen uint64
	if f.tracksOverlayPermissions() && (hasUID || hasGID || input.Valid&gofuse.FATTR_MODE != 0) {
		scoped, ordinary, st := f.beginPermissionSetAttr(ctx, input.NodeId, path)
		if st != gofuse.OK {
			return st
		}
		if scoped != nil {
			guarded, entry = true, scoped
			permissionGen = f.viewGen.Load()
			defer func() { f.finishPermissionSetAttr(entry, permissionGen, issued, dispatchOK, settled) }()
		} else if ordinary != nil {
			defer f.inodes.endUnscopedPermissionWrite(ordinary)
		}
	}
	// v1: times and ownership are mount-local (the backend derives mtimes
	// from writes and has no chown verb). Apply them before anything else
	// so utimensat/chown never wait behind remote work, arming the local
	// overrides that later stats and commit refreshes must not clobber.
	if mtime, ok := input.GetMTime(); ok {
		f.inodes.SetLocalMtime(input.NodeId, mtime)
	}
	if atime, ok := input.GetATime(); ok {
		f.inodes.SetLocalAtime(input.NodeId, atime)
	}
	if hasUID || hasGID {
		if err := f.checkSetAttrOwnerForCaller(caller, entry, uid, hasUID, gid, hasGID); err != nil {
			return gofuse.Status(err.(syscall.Errno))
		}
		if !guarded {
			f.inodes.UpdateOwner(input.NodeId, uid, gid, hasUID, hasGID)
			// Ownership is mount-local (v1): chown must also refresh the cached
			// listing entry so chain-level stats (renameguard class checks)
			// resolve the entry's class by its real owner, not the mount's.
			if e, ok := f.inodes.GetEntry(input.NodeId); ok {
				f.Ctx.DirCache.Upsert(parentDirOf(e.Path), fs.DirEntryInfo{
					Name: pathpkg.Base(e.Path), IsDir: e.IsDir, Size: e.Size,
					Mtime: time.Now(), Mode: e.Mode, HasMode: e.HasMode,
					Uid: uid, Gid: gid, HasUID: hasUID, HasGID: hasGID,
					LocalMutation: true,
				})
			}
		}
	}
	op := &fs.Op{Kind: fs.OpSetAttr, Path: path, Ino: input.NodeId, Fh: input.Fh, Kernel: input, Caller: fs.CallerFrom(input.InHeader), Size: -1}
	if !guarded && entry != nil && !entry.Unlinked && !entry.Detached && !entry.ProjectedDir && !fs.HasPublishedFSIdentity(entry.ResourceID, entry.PublishedFSID) {
		kind := fs.KindFile
		if entry.IsDir {
			kind = fs.KindDir
		} else if entry.HasMode && entry.Mode&syscall.S_IFMT == syscall.S_IFLNK {
			kind = fs.KindSymlink
		}
		nlink := entry.Nlink
		if nlink == 0 {
			nlink = uint32(len(entry.Paths))
		}
		op.KnownAttr = &fs.Attr{
			Kind:       kind,
			Size:       entry.Size,
			Mode:       entry.Mode,
			HasMode:    entry.HasMode,
			Mtime:      entry.Mtime,
			Rev:        entry.Revision,
			Nlink:      nlink,
			ResourceID: entry.ResourceID,
			ExtentIno:  entry.ExtentIno,
		}
	}
	if owner := f.openHandle(input.Fh); owner != nil {
		// The owning plane's guards key on op.Handle; leaving it unset
		// classified the local plane's own open files as foreign and
		// forwarded ftruncate to the remote chain (ENOENT on
		// local-only files).
		op.Handle = owner
	}

	if hasUID || hasGID {
		op.SetUID, op.SetGID, op.HasSetUID, op.HasSetGID = uid, gid, hasUID, hasGID
	}
	if input.Valid&gofuse.FATTR_MODE != 0 {
		// v1 setAttrModeForCaller: enforce the owner/EPERM rules first (a
		// non-owner may only clear SUID/SGID; a non-root owner outside the
		// file's group loses a requested SGID bit), then the kernel
		// file_remove_privs note: when a chown arrives with a mode that only
		// differs from the current one by cleared SUID/SGID, the kernel
		// merged its kill-priv into the SETATTR — that is not a chmod by the
		// caller. Apply the ownership change but keep the file's privilege
		// bits (a privileged chown preserves them).
		mode, merr := f.checkSetAttrModeForCaller(caller, entry, input)
		if merr != nil {
			return gofuse.Status(merr.(syscall.Errno))
		}
		if input.Valid&(gofuse.FATTR_UID|gofuse.FATTR_GID) != 0 && entry != nil && entry.HasMode {
			cur := entry.Mode & 0o7777
			switch {
			case mode == cur&^0o6000 && cur&0o6000 != 0 && caller.Uid == 0:
				// Privileged chown: the kernel's kill-priv merge is not the
				// caller's chmod — keep the privilege bits.
				op.HasMode = false
			default:
				op.Mode, op.HasMode = mode, true
			}
		} else {
			op.Mode, op.HasMode = mode, true
		}
	}
	if input.Valid&gofuse.FATTR_SIZE != 0 {
		// v1 guard: sizes beyond int64 (e.g. ftruncate(-1) arriving as
		// 0xFFFFFFFFFFFFFFFF) are EFBIG before any int64 conversion or
		// buffer allocation can overflow.
		if input.Size > uint64(math.MaxInt64) {
			return gofuse.Status(syscall.EFBIG)
		}
		op.Size = int64(input.Size)
		op.HasSize = true
	}
	if input.Valid&(gofuse.FATTR_MTIME|gofuse.FATTR_MTIME_NOW) != 0 {
		if input.Valid&gofuse.FATTR_MTIME_NOW != 0 {
			op.Mtime = time.Now()
		} else {
			op.Mtime = time.Unix(int64(input.Mtime), int64(input.Mtimensec))
		}
	}
	if guarded {
		if ctx.Err() != nil {
			return gofuse.EAGAIN
		}
		op.LocalSetAttr = &localOutcome
		if !f.stagePermissionSetAttr(entry, permissionGen, op) {
			return gofuse.Status(syscall.ESTALE)
		}
		issued = op
	}
	res, st := f.dispatch(ctx, op)
	if st != gofuse.OK {
		return st
	}
	dispatchOK = true
	f.mutated(fs.EventWrite, path)
	if res.Attr == nil {
		if res, st = f.dispatch(ctx, &fs.Op{Kind: fs.OpGetAttr, Path: path, Ino: input.NodeId}); st != gofuse.OK {
			return st
		}
	}
	if res.Attr == nil {
		return gofuse.EIO
	}
	if guarded {
		f.viewMu.RLock()
		defer f.viewMu.RUnlock()
		live, _ := f.inodes.GetEntry(input.NodeId)
		ino, _ := f.inodes.GetInode(path)
		readID := res.Attr.ResourceID
		if ino != input.NodeId || f.viewGen.Load() != permissionGen || !samePermissionInode(entry, live) ||
			publishedIdentityChanged(entry.ResourceID, entry.PublishedFSID, readID, res.Attr.PublishedFSID) ||
			(f.overlayPublishedPath(path) && fs.HasPublishedFSIdentity(readID, res.Attr.PublishedFSID) && entry.ResourceID != readID) {
			return gofuse.Status(syscall.ESTALE)
		}
		settled = true
	}
	// A chmod — or the mode the kernel merges into a chown for its
	// kill-priv — arrives as permission bits, and the chain's probe reply
	// may carry them without the file-type bits (a namespace row rebuilt
	// from bookkeeping, a permission-only remote stat). The inode's type is
	// immutable under setattr: restore it from the entry before settling
	// the mode anywhere (entry, listing row, reply), or a stripped type
	// retypes the live kernel inode and every later op on it dies with EIO.
	if e, eok := f.inodes.GetEntry(input.NodeId); eok && e.HasMode && e.Mode&syscall.S_IFMT != 0 && res.Attr.Mode&syscall.S_IFMT == 0 {
		res.Attr.Mode = e.Mode&syscall.S_IFMT | res.Attr.Mode&0o7777
	}
	// v1 settles a setattr in place (UpdateMode/UpdateSize +
	// cacheEntryForPath): the inode entry and the cached listing entry must
	// carry the new mode/size immediately, or the next GetAttr inside the
	// attr TTL serves the pre-setattr values from the namespace cache.
	// Serialize the per-inode revert check, inode mode write, and DirCache
	// update under modeRevertMu so a concurrent async chmod revert callback
	// for this inode cannot revert between the check and publication. Comparing
	// by AsyncChmodSeq guarantees an earlier chmod's rollback never suppresses
	// a subsequent synchronous or newer async chmod.
	f.modeRevertMu.Lock()
	modeReverted := op.HasMode && !op.HasSize && res.AsyncChmodSeq > 0 && f.inodes.ModeRevertSeq(input.NodeId) >= res.AsyncChmodSeq
	if !modeReverted {
		f.inodes.UpdateMode(input.NodeId, res.Attr.Mode)
		if input.Valid&gofuse.FATTR_MODE != 0 {
			// A successful chmod advances ctime only (v1): bumping the entry
			// mtime made a pure permission change look like a content change
			// (backup/build tools re-copy on mtime) and clobbered an mtime the
			// caller had just set in the same request.
			f.inodes.UpdateCtime(input.NodeId, time.Now().Truncate(time.Second))
		}
	}
	if input.Valid&gofuse.FATTR_SIZE != 0 {
		f.inodes.UpdateSize(input.NodeId, res.Attr.Size)
		// A truncation is a metadata change: bump the entry mtime so the
		// ctime/mtime comparisons around truncate(2)/ftruncate(2) see it
		// (v1 updates ctime on truncate).
		f.inodes.UpdateMtime(input.NodeId, time.Now().Truncate(time.Second))
	}
	if !guarded && !modeReverted {
		if op.HasMode && !op.HasSize && !op.HasSetUID && !op.HasSetGID {
			f.dirCacheUpdateMode(path, res.Attr, op.Mtime)
		} else {
			f.dirCacheUpsert(path, res.Attr)
		}
	}
	f.modeRevertMu.Unlock()
	f.fillAttr(*res.Attr, input.NodeId, &out.Attr)
	if modeReverted {
		out.SetTimeout(0)
	} else {
		out.SetTimeout(f.attrTTL)
	}
	return gofuse.OK
}

func (f *FS) Mknod(cancel <-chan struct{}, input *gofuse.MknodIn, name string, out *gofuse.EntryOut) gofuse.Status {
	child, st := f.childOf(input.NodeId, name)
	if st != gofuse.OK {
		return st
	}
	if child, st = canonicalizeNamespaceTarget(child, false); st != gofuse.OK {
		return st
	}
	if err := f.flushDeferredUnlink(child); err != nil {
		return fs.StatusOf(err)
	}
	ctx, cf := fuseCtx(cancel)
	defer cf()
	start := time.Now()
	res, err := f.dispatchErr(ctx, &fs.Op{Kind: fs.OpMknod, Path: child, Mode: input.Mode, Rdev: input.Rdev, Ino: input.NodeId, Kernel: input, Caller: fs.CallerFrom(input.InHeader)})
	f.recordHandleOp(fs.OpMknod, start, err, 0)
	if err != nil {
		return fs.StatusOf(err)
	}
	f.mutated(fs.EventWrite, child)
	f.fillEntryOut(child, res.Attr, false, out)
	f.recordUnicodeSpelling(input.NodeId, name, child)
	if res.Attr != nil && res.Attr.Mode&syscall.S_IFMT != 0 && res.Attr.Mode&syscall.S_IFMT != syscall.S_IFREG {
		out.Mode = res.Attr.Mode // specials carry their own S_IFMT
		// The device number rides the record (mknod/11 major,minor rows):
		// stamp both the kernel reply and the inode entry.
		out.Rdev = res.Attr.Rdev
		f.inodes.UpdateRdev(out.NodeId, res.Attr.Rdev)
	} else {
		// v1 mknodRegular upserted the fresh entry into the parent listing
		// (server listings lag creation).
		f.dirCacheUpsert(child, res.Attr)
	}
	caller := fs.CallerFrom(input.InHeader)
	f.stampOwner(out.NodeId, caller)
	out.Uid, out.Gid = caller.Uid, caller.Gid
	f.touchParentMtime(input.NodeId)
	return gofuse.OK
}

func (f *FS) Mkdir(cancel <-chan struct{}, input *gofuse.MkdirIn, name string, out *gofuse.EntryOut) gofuse.Status {
	child, st := f.childOf(input.NodeId, name)
	if st != gofuse.OK {
		return st
	}
	if child, st = canonicalizeNamespaceTarget(child, true); st != gofuse.OK {
		return st
	}
	if err := f.flushDeferredUnlink(child); err != nil {
		return fs.StatusOf(err)
	}
	ctx, cf := fuseCtx(cancel)
	defer cf()
	mode := fs.Attr{Kind: fs.KindDir, Mode: input.Mode & 0o7777}
	// Install the empty-directory marker BEFORE the remote mkdir can
	// return. A foreign child created immediately after the mkdir can be
	// invalidated while this call is still finishing; installing the marker
	// afterwards would recreate the complete/session-miss authority over
	// that invalidation and hide the child for a full directory TTL. With
	// the marker in place first, the invalidation simply clears it.
	dc, _ := f.Ctx.DirCache.(*dircache.DirCache)
	if dc != nil {
		dc.MarkSessionCreatedDir(child)
	}
	op := fs.Op{Kind: fs.OpMkdir, Path: child, Mode: input.Mode & 0o7777, Ino: input.NodeId, Kernel: input, Caller: fs.CallerFrom(input.InHeader)}
	if _, st := f.dispatch(ctx, &op); st != gofuse.OK {
		if dc != nil {
			dc.Invalidate(child)
		}
		return st
	}
	f.mutated(fs.EventWrite, child)
	f.fillEntryOut(child, &mode, true, out)
	f.recordUnicodeSpelling(input.NodeId, name, child)
	f.dirCacheUpsert(child, &mode)
	caller := fs.CallerFrom(input.InHeader)
	f.stampOwner(out.NodeId, caller)
	out.Uid, out.Gid = caller.Uid, caller.Gid
	f.inodes.AdjustLinkCount(input.NodeId, 1) // a new subdirectory bumps the parent dir nlink (v1)
	f.touchParentMtime(input.NodeId)
	return gofuse.OK
}

var openNameSeed = maphash.MakeSeed()

func (f *FS) openNameStripe(path string) int {
	return int(maphash.String(openNameSeed, path) % uint64(len(f.openNames)))
}

func (f *FS) openNameLock(path string) *sync.RWMutex {
	return &f.openNames[f.openNameStripe(path)]
}

func (f *FS) lockOpenNamePair(a, b string) func() {
	sa, sb := f.openNameStripe(a), f.openNameStripe(b)
	if sa == sb {
		mu := &f.openNames[sa]
		mu.Lock()
		return mu.Unlock
	}
	if sa > sb {
		sa, sb = sb, sa
	}
	first, second := &f.openNames[sa], &f.openNames[sb]
	first.Lock()
	second.Lock()
	return func() {
		second.Unlock()
		first.Unlock()
	}
}

func (f *FS) Unlink(cancel <-chan struct{}, header *gofuse.InHeader, name string) gofuse.Status {
	child, st := f.childOf(header.NodeId, name)
	if st != gofuse.OK {
		return st
	}
	if f.layerFenced() {
		return gofuse.EIO
	}
	if f.publishedWritesBlocked() {
		return gofuse.Status(syscall.EROFS)
	}
	if f.bindings != nil {
		if boundFS, _, ancestor := f.bindingScope(child); ancestor || boundFS.client != nil {
			ctxBinding, cancelBinding := fuseCtx(cancel)
			readOnly := f.bindingRemoteOwned(ctxBinding, child, fs.CallerFrom(*header))
			cancelBinding()
			if readOnly {
				return gofuse.Status(syscall.EROFS)
			}
		}
	}
	// Let existing transfers finish while a second open can still join the
	// old name. Recheck the open set under the stripe before choosing how
	// to unlink; an open already in dispatch must publish its handle first.
	if f.openIdx.HasOpenPath(child) {
		for _, h := range f.chain.Handlers() {
			if waiter, ok := h.(interface{ WaitPathUnlinkUploads(string) }); ok {
				waiter.WaitPathUnlinkUploads(child)
			}
		}
	}
	unlockGate := func() func() {
		mu := f.openNameLock(child)
		mu.Lock()
		return mu.Unlock
	}()
	survivor := ""
	candSurv := ""
	resolved := false
	for attempt := 0; attempt < 64; attempt++ {
		if !f.openIdx.HasOpenPath(child) {
			survivor = ""
			resolved = true
			break
		}
		ino0, ok0 := f.inodes.GetInode(child)
		if !ok0 {
			survivor = ""
			resolved = true
			break
		}
		surv0 := candSurv
		if surv0 == "" || surv0 == child {
			surv0, _ = f.inodes.SurvivorOfInode(ino0, child)
		}
		if surv0 == "" || surv0 == child {
			survivor = ""
			resolved = true
			break
		}
		unlockGate()
		if f.testUnlinkSurvivorRetryHook != nil {
			f.testUnlinkSurvivorRetryHook(attempt, surv0)
		}
		unlockGate = f.lockOpenNamePair(child, surv0)
		if !f.openIdx.HasOpenPath(child) {
			survivor = ""
			resolved = true
			break
		}
		ino1, ok1 := f.inodes.GetInode(child)
		if !ok1 {
			survivor = ""
			resolved = true
			break
		}
		if survIno, sok := f.inodes.GetInode(surv0); sok && survIno == ino1 {
			survivor = surv0
			resolved = true
			break
		}
		surv1, _ := f.inodes.SurvivorOfInode(ino1, child)
		if surv1 == "" || surv1 == child {
			survivor = ""
			resolved = true
			break
		}
		candSurv = surv1
	}
	defer unlockGate()
	if !resolved {
		return gofuse.EAGAIN
	}
	f.debugf("unlink start path=%s parent_ino=%d name=%s", child, header.NodeId, name)
	ctx, cf := fuseCtx(cancel)
	defer cf()
	if f.openIdx.HasOpenPath(child) {
		// POSIX unlink-of-open-file (v1 survivor): the name disappears now,
		// the open fd keeps reading its data, and the remote entry dies with
		// the last close — deferring the delete keeps fd reads working in a
		// sync core with no local data plane.
		ino, iok := f.inodes.GetInode(child)
		pending := &deferredUnlink{path: child, ino: ino}
		if entry, ok := f.inodes.GetEntry(ino); iok && ok {
			pending.resourceID = entry.ResourceID
		}
		if !iok || survivor == child {
			survivor = ""
		} else if survivor != "" {
			if survIno, sok := f.inodes.GetInode(survivor); !sok || survIno != ino {
				if alt, ok := f.inodes.SurvivorOfInode(ino, child); ok && alt != "" && alt != child {
					return gofuse.EAGAIN
				}
				survivor = ""
			}
		}
		// Preparation may block on an upload or a clean reader. Keep the
		// name, open index and replayable staged writes intact meanwhile.
		var (
			acquireLock    func(func() bool) error
			commitUnlink   func(func() bool, func() bool) error
			finalizeUnlink func()
			abortUnlink    func()
			neverPublished func() bool
			finishLegacy   func(bool) error
		)
		for _, h := range f.chain.Handlers() {
			if prep, ok := h.(interface {
				PrepareOpenUnlink(string, string) (func(func() bool) error, func(func() bool, func() bool) error, func(), func(), func() bool)
			}); ok {
				acquireLock, commitUnlink, finalizeUnlink, abortUnlink, neverPublished = prep.PrepareOpenUnlink(child, survivor)
				break
			}
			if prep, ok := h.(interface {
				PreparePathUnlink(string, bool) func(bool) error
			}); ok {
				rawFinish := prep.PreparePathUnlink(child, survivor != "")
				var once sync.Once
				var legacyErr error
				finishLegacy = func(commit bool) error {
					once.Do(func() { legacyErr = rawFinish(commit) })
					return legacyErr
				}
				break
			}
		}
		binding := f.layerFence
		isFenced := func() bool {
			return binding != nil && binding.fenced.Load()
		}
		linearizeNoWAL := func() bool {
			if binding == nil {
				return true
			}
			binding.fenceMu.Lock()
			fenced := binding.fenced.Load()
			binding.fenceMu.Unlock()
			return !fenced
		}
		if isFenced() {
			if abortUnlink != nil {
				abortUnlink()
			} else if finishLegacy != nil {
				_ = finishLegacy(false)
			}
			return gofuse.EIO
		}
		// Step 1 (off binding.fenceMu): cancel in-flight uploads and acquire
		// the per-path lock(s) with ZERO WAL writes and ZERO mutations to
		// handles, Shadow, Pending, wbCache, or landed state.
		if acquireLock != nil {
			if err := acquireLock(isFenced); err != nil {
				if abortUnlink != nil {
					abortUnlink()
				}
				if isFenced() {
					return gofuse.EIO
				}
				return fs.StatusOf(err)
			}
		}
		// Step 2 (under binding.fenceMu, zero handle/disk locks): linearize
		// lease validity before any durable or in-memory mutation.
		if !linearizeNoWAL() {
			if abortUnlink != nil {
				abortUnlink()
			} else if finishLegacy != nil {
				_ = finishLegacy(false)
			}
			return gofuse.EIO
		}
		// Step 3 (off binding.fenceMu, while holding openNameLock + per-path
		// lock): persist WAL JournalUnlink / survivor migration BEFORE mutating
		// handles, openIdx, inodes, or deferredUnlinks. When no WAL/Pending
		// write occurs, commitUnlink re-checks linearizeNoWAL() before mutating
		// handles or wbCache so self-fence never drops local recovery state.
		if f.publishedWritesBlocked() {
			if abortUnlink != nil {
				abortUnlink()
			} else if finishLegacy != nil {
				_ = finishLegacy(false)
			}
			return gofuse.Status(syscall.EROFS)
		}
		if neverPublished != nil && pending.resourceID == "" {
			// Must run while acquireLock still holds the writeback path lock and
			// before commitUnlink clears pending/landed state.
			pending.neverPublished = neverPublished()
		}
		if commitUnlink != nil {
			if err := commitUnlink(isFenced, linearizeNoWAL); err != nil {
				if isFenced() {
					return gofuse.EIO
				}
				return fs.StatusOf(err)
			}
		} else if finishLegacy != nil {
			if err := finishLegacy(true); err != nil {
				if isFenced() {
					return gofuse.EIO
				}
				return fs.StatusOf(err)
			}
		} else if !linearizeNoWAL() {
			return gofuse.EIO
		}
		if pending.resourceID == "" {
			if entry, ok := f.inodes.GetEntry(ino); iok && ok {
				pending.resourceID = entry.createdResourceID
			}
		}
		if pending.resourceID == "" && iok {
			for _, h := range f.openIdx.SnapshotPath(child) {
				if h == nil || h.ino != ino {
					continue
				}
				if id := handleCreatedResource(h.h); id != "" {
					pending.resourceID = id
					break
				}
			}
		}
		if pending.resourceID != "" {
			pending.neverPublished = false
		}
		pending.lock()
		if survivor != "" {
			f.openIdx.RetargetPath(child, survivor)
		} else {
			f.openIdx.UnlinkPath(child)
		}
		// Register before detaching the path so a concurrent Release's receipt
		// either lands in the inode entry (re-read here) or waits on pending.lock.
		if iok {
			f.mu.Lock()
			f.deferredUnlinks[child] = pending
			f.mu.Unlock()
			if pending.resourceID == "" {
				if entry, ok := f.inodes.GetEntry(ino); ok && entry.createdResourceID != "" {
					pending.resourceID = entry.createdResourceID
					pending.neverPublished = false
				}
			}
		}
		siblings := f.inodes.SurvivingAliases(child)
		f.inodes.RemoveLinkPreserve(child)
		f.dropSiblingRows(child, siblings)
		for _, h := range f.chain.Handlers() {
			if survivor != "" {
				if rt, ok := h.(interface{ RetargetPath(string, string) }); ok {
					rt.RetargetPath(child, survivor)
				}
			}
			if mark, ok := h.(interface{ MarkPathUnlinked(string) }); ok {
				mark.MarkPathUnlinked(child)
			}
		}
		if finalizeUnlink != nil {
			finalizeUnlink()
		}
		f.markNameNegative(child)
		f.touchParentMtime(header.NodeId)
		f.mutated(fs.EventDelete, child)
		f.invalidateAlternateUnicodeSpellings(header.NodeId, name, child)
		pending.unlock()
		// The last Release may have completed while PrepareOpenUnlink was
		// preparing the anonymous handle state, before registration existed.
		// Recheck after publication so that close cannot strand the delete.
		if iok {
			f.maybeRunDeferredUnlink(ino)
		}
		return gofuse.OK
	}
	if _, st := f.dispatch(ctx, &fs.Op{Kind: fs.OpUnlink, Path: child, Ino: header.NodeId, Kernel: header, Caller: fs.CallerFrom(*header)}); st != gofuse.OK {
		return st
	}
	f.openIdx.UnlinkPath(child)
	// Capture the surviving aliases BEFORE the removal drops the path
	// mapping (their cached rows hold the pre-unlink link count).
	siblings := f.inodes.SurvivingAliases(child)
	f.inodes.RemoveLink(child)
	f.dropSiblingRows(child, siblings)
	f.touchParentMtime(header.NodeId)
	f.mutated(fs.EventDelete, child)
	f.markNameNegative(child)
	f.invalidateAlternateUnicodeSpellings(header.NodeId, name, child)
	return gofuse.OK
}

// dropSiblingRows invalidates the cached listing rows of a hardlink's
// surviving aliases after one alias is removed: their recorded link count
// is stale. Invalidate the parent as well so a missing row cannot become an
// authoritative ENOENT in a complete listing or a session-created directory.
func (f *FS) dropSiblingRows(removed string, siblings []string) {
	if f.Ctx.DirCache == nil {
		return
	}
	for _, p := range siblings {
		if p == removed {
			continue
		}
		f.Ctx.DirCache.Invalidate(parentDirOf(p))
	}
}

func (f *FS) Rmdir(cancel <-chan struct{}, header *gofuse.InHeader, name string) gofuse.Status {
	child, st := f.childOf(header.NodeId, name)
	if st != gofuse.OK {
		return st
	}
	ctx, cf := fuseCtx(cancel)
	defer cf()
	f.waitFlushedDeferredUnlinksUnder(ctx, child)
	if err := f.flushDeferredUnlinksUnder(child); err != nil {
		return fs.StatusOf(err)
	}
	if _, st := f.dispatch(ctx, &fs.Op{Kind: fs.OpRmdir, Path: child, Ino: header.NodeId, Kernel: header, Caller: fs.CallerFrom(*header)}); st != gofuse.OK {
		return st
	}
	f.inodes.AdjustLinkCount(header.NodeId, -1)
	f.clearUnicodeSpellingsForSubtree(child)
	// Detach the removed directory's NAME while keeping its inode for the
	// references that outlive it (an open descriptor, a process cwd). Left
	// mapped, the name would hand the removed object's nodeid to a later
	// mkdir, and every pathname operation the tombstone answers would
	// resolve to the replacement — an open directory descriptor silently
	// switching to a different directory is the visible consequence.
	f.inodes.RemoveDirLink(child)
	f.touchParentMtime(header.NodeId)
	f.mutated(fs.EventDelete, child)
	f.markNameNegative(child)
	f.invalidateAlternateUnicodeSpellings(header.NodeId, name, child)
	return gofuse.OK
}

func (f *FS) Rename(cancel <-chan struct{}, input *gofuse.RenameIn, oldName string, newName string) gofuse.Status {
	return f.rename(cancel, input, oldName, newName, "", "")
}

func (f *FS) rename(cancel <-chan struct{}, input *gofuse.RenameIn, oldName, newName, admittedFrom, admittedTo string) gofuse.Status {
	// renameat2 flags are not implemented (v1): drive9 rename always
	// replaces the target, so doing a plain rename for RENAME_NOREPLACE
	// would silently clobber the destination and RENAME_EXCHANGE would
	// destroy one side instead of swapping the two. The kernel forwards
	// the flags on any mount that negotiated RENAME2, so refuse them here;
	// callers that probe with RENAME_NOREPLACE (GNU mv, some rename
	// fallbacks) expect EINVAL and retry without flags.
	if input.Flags != 0 {
		return gofuse.Status(syscall.EINVAL)
	}
	oldPath, st := f.childOf(input.NodeId, oldName)
	if st != gofuse.OK {
		return st
	}
	newPath, st := f.childOf(input.Newdir, newName)
	if st != gofuse.OK {
		return st
	}
	if newPath, st = canonicalizeNamespaceTarget(newPath, false); st != gofuse.OK {
		return st
	}
	// A parent may itself have moved while we waited for CREATE.
	if admittedFrom != "" && (oldPath != admittedFrom || newPath != admittedTo) {
		return gofuse.EAGAIN
	}
	// v1: rename onto the same path is an immediate success — no remote
	// round trip, no cache churn. Drop alternate Unicode dentries other than
	// newName (which the kernel moves oldName onto) and record newName.
	if oldPath == newPath {
		f.invalidateAlternateUnicodeSpellings(input.Newdir, newName, newPath)
		f.recordUnicodeSpelling(input.Newdir, newName, newPath)
		return gofuse.OK
	}
	unlockNames := f.lockOpenNamePair(oldPath, newPath)
	defer unlockNames()
	f.debugf("rename start old=%s new=%s", oldPath, newPath)
	// Land hidden children before their parent moves (or is replaced).
	// The unlink handlers preserve open descriptors' anonymous data. A
	// failed cleanup leaves the directory in place and remains retryable.
	for _, dir := range []string{oldPath, newPath} {
		if err := f.flushDeferredUnlinksUnder(dir); err != nil {
			return fs.StatusOf(err)
		}
	}
	if err := f.flushDeferredUnlink(newPath); err != nil {
		return fs.StatusOf(err)
	}
	ctx, cf := fuseCtx(cancel)
	defer cf()
	start := time.Now()
	_, rerr := f.dispatchErr(ctx, &fs.Op{Kind: fs.OpRename, Path: oldPath, Path2: newPath, Ino: input.NodeId, Ino2: input.Newdir, Kernel: input, Caller: fs.CallerFrom(input.InHeader)})
	f.recordHandleOp(fs.OpRename, start, rerr, 0)
	if rerr != nil {
		return fs.StatusOf(rerr)
	}
	if dstIno, ok := f.inodes.GetInode(newPath); ok {
		if de, eok := f.inodes.GetEntry(dstIno); eok && de.IsDir {
			f.clearUnicodeSpellingsForSubtree(newPath)
		}
	}
	f.inodes.Rename(oldPath, newPath)
	f.openIdx.RenamePathPrefix(oldPath, newPath)

	// A renamed directory moves its parent link: -1 old parent, +1 new
	// (v1 adjustDirectoryLinkCount both sides).
	if ino, ok := f.inodes.GetInode(newPath); ok {
		if e, eok := f.inodes.GetEntry(ino); eok && e.IsDir {
			f.inodes.AdjustLinkCount(input.NodeId, -1)
			f.inodes.AdjustLinkCount(input.Newdir, 1)
		}
	}
	f.touchParentMtime(input.NodeId)
	f.touchParentMtimeByName(newPath)
	// The rename migration precedes the old-name delete: a delete-first
	// order removes the source attributes before any mover observes them
	// (xattr subscribers), losing the attributes entirely.
	f.mutatedRename(oldPath, newPath)
	f.mutated(fs.EventDelete, oldPath)
	// Capture the renamed inode before EventInvalidated so we know whether we
	// can surgically upsert the destination into DirCache (preserving exclusive
	// parent completeness) or must let EventInvalidated invalidate the parent.
	var renamedEntry *InodeEntry
	if ino, iok := f.inodes.GetInode(newPath); iok {
		if e, eok := f.inodes.GetEntry(ino); eok {
			renamedEntry = e
		}
	}
	// A rename that REPLACED a destination swaps the object behind the
	// name: the read caches (whole-file and attribute tiers) still hold
	// the replaced file's images under that path, so a post-close read
	// would serve the old bytes instead of the new extent source (the
	// rename suite's H2). EventInvalidated sweeps the path's tiers
	// without bumping the namespace epoch.
	if f.exclusive && renamedEntry != nil {
		if f.events != nil {
			f.events.Emit(fs.Event{Kind: fs.EventInvalidated, Path: newPath, PreserveParentListing: true})
		}
	} else {
		f.mutated(fs.EventInvalidated, newPath)
	}
	// v1 notifyRenameTarget: invalidate ONLY the rename TARGET — the kernel
	// moves the old name's dentry natively, and dropping it from userspace
	// disturbs the bookkeeping for the next create of the same name in
	// rename-churn loops. Alternate Unicode spellings of oldPath (sp != oldName)
	// were NOT moved by the kernel and must be invalidated so they cannot keep
	// resolving oldPath. At the destination, invalidate both canonical and
	// alternate Unicode spellings of the replaced entry, then record newName.
	f.invalidateAlternateUnicodeSpellings(input.NodeId, oldName, oldPath)
	f.InvalidateEntry(input.Newdir, pathpkg.Base(newPath))
	f.invalidateAlternateUnicodeSpellings(input.Newdir, pathpkg.Base(newPath), newPath)
	f.recordUnicodeSpelling(input.Newdir, newName, newPath)
	// A rename that REPLACED a destination must also drop the destination
	// inode's cached data: the kernel keeps the old name's pages and attrs
	// under the still-live inode id, so a post-close read of the new name
	// would serve the replaced file's bytes (H2: extent source renamed
	// over an open classic destination).
	if ino2, ok := f.inodes.GetInode(newPath); ok {
		if e, eok := f.inodes.GetEntry(ino2); eok {
			f.InvalidateContent(ino2, uint64(e.Size))
		} else {
			f.InvalidateContent(ino2, 0)
		}
	}
	// v1 surgical rename bookkeeping, applied after the events so their
	// invalidations don't wipe it: remove the old name and upsert the new
	// one in the cached listings — the next stat then answers locally
	// instead of racing backend replica lag (create-after-rename EEXIST).
	if dc, ok := f.Ctx.DirCache.(*dircache.DirCache); ok {
		// v1 finishLocalRename: the old name is removed AND marked negative —
		// a plain remove leaves the next stat to race backend replica lag,
		// and a lagging replica still showing the moved entry resurrects the
		// old name (rename/09-10: re-create EEXIST, 258 rows in close-sync).
		oldParent, oldName := parentDirOf(oldPath), pathpkg.Base(oldPath)
		dc.Remove(oldParent, oldName)
		dc.MarkNegative(oldParent, oldName)
		newParent, newBase := parentDirOf(newPath), pathpkg.Base(newPath)
		if renamedEntry != nil {
			// Drop any replaced destination row first so stale Uid/Gid/Rev/ResourceID
			// from an overwritten target cannot bleed through mergeCachedOwner.
			dc.Remove(newParent, newBase)
			dc.Upsert(newParent, fs.DirEntryInfo{
				Name: newBase, IsDir: renamedEntry.IsDir, Size: renamedEntry.Size,
				Mtime: time.Now(), Mode: renamedEntry.Mode, HasMode: renamedEntry.HasMode,
				Uid: renamedEntry.Uid, Gid: renamedEntry.Gid,
				HasUID: renamedEntry.HasUID, HasGID: renamedEntry.HasGID,
				Nlink: renamedEntry.Nlink, ResourceID: renamedEntry.ResourceID, PublishedFSID: renamedEntry.PublishedFSID,
			})
			if renamedEntry.IsDir {
				dc.InvalidatePrefix(oldPath)
			}
		} else {
			dc.Invalidate(newParent)
		}
	}
	return gofuse.OK
}

func (f *FS) Link(cancel <-chan struct{}, input *gofuse.LinkIn, filename string, out *gofuse.EntryOut) gofuse.Status {
	newPath, st := f.childOf(input.NodeId, filename)
	if st != gofuse.OK {
		return st
	}
	if newPath, st = canonicalizeNamespaceTarget(newPath, false); st != gofuse.OK {
		return st
	}
	livePathOf := func(ino uint64) (string, bool) {
		p, ok := f.inodes.GetPath(ino)
		if !ok || p == "" {
			return "", false
		}
		if curIno, iok := f.inodes.GetInode(p); iok && curIno == ino {
			return p, true
		}
		entry, eok := f.inodes.GetEntry(ino)
		if !eok || len(entry.Paths) == 0 {
			return "", false
		}
		for alias := range entry.Paths {
			if curIno, iok := f.inodes.GetInode(alias); iok && curIno == ino {
				return alias, true
			}
		}
		return "", false
	}
	var (
		oldPath     string
		unlockNames func()
		resolved    bool
	)
	for attempt := 0; attempt < 64; attempt++ {
		candOld, ok := livePathOf(input.Oldnodeid)
		if !ok {
			return gofuse.ENOENT
		}
		unlock := f.lockOpenNamePair(candOld, newPath)
		if curIno, iok := f.inodes.GetInode(candOld); iok && curIno == input.Oldnodeid {
			oldPath = candOld
			unlockNames = unlock
			resolved = true
			break
		}
		unlock()
		if _, stillAlive := livePathOf(input.Oldnodeid); !stillAlive {
			return gofuse.ENOENT
		}
	}
	if !resolved {
		return gofuse.EAGAIN
	}
	defer unlockNames()
	if err := f.flushDeferredUnlink(newPath); err != nil {
		return fs.StatusOf(err)
	}
	ctx, cf := fuseCtx(cancel)
	defer cf()
	res, st := f.dispatch(ctx, &fs.Op{Kind: fs.OpLink, Path: oldPath, Path2: newPath, Ino: input.NodeId, Ino2: input.Oldnodeid, Kernel: input, Caller: fs.CallerFrom(input.InHeader)})
	if st != gofuse.OK {
		return st
	}
	f.touchParentMtime(input.NodeId)
	f.mutated(fs.EventWrite, newPath)
	// v1 Link: the new name is an alias of the SOURCE inode — shared nodeid
	// and one Paths set — so lookups of either name resolve to the same
	// kernel inode (shared page cache) and unlink-survivor can rebind open
	// writers onto a surviving hardlink later. The alias must be mapped
	// BEFORE fillEntryOut: the fill allocates a private inode for an
	// unmapped path, and AddAliasIfAbsent would then no-op on the busy path,
	// leaving the alias on its own inode (stale reads through the source).
	if entry, ok := f.inodes.GetEntry(input.Oldnodeid); ok {
		f.inodes.AddAliasIfAbsent(input.Oldnodeid, newPath, entry.ResourceID, entry.Nlink, entry.IsDir, entry.Size, entry.Mtime)
	}
	// v1 Link advances the source inode's ctime: unlink/00's hard-link rows
	// compare the survivor's ctime across link+unlink cycles.
	f.inodes.UpdateCtime(input.Oldnodeid, time.Now())
	f.fillEntryOut(newPath, res.Attr, false, out)
	f.recordUnicodeSpelling(input.NodeId, filename, newPath)
	if res.Attr != nil {
		f.dirCacheUpsert(newPath, res.Attr)
	}
	return gofuse.OK
}

// SurvivorAlias reports a surviving hardlink alias of path (v1
// appendReadPaths minus the unlinked name) — the unlink-survivor target for
// open writeback writers.
func (f *FS) SurvivorAlias(path string) (string, bool) {
	ino, ok := f.inodes.GetInode(path)
	if !ok {
		return "", false
	}
	entry, ok := f.inodes.GetEntry(ino)
	if !ok || len(entry.Paths) <= 1 {
		return "", false
	}
	for p := range entry.Paths {
		if p != path {
			return p, true
		}
	}
	return "", false
}

func (f *FS) Symlink(cancel <-chan struct{}, header *gofuse.InHeader, pointedTo string, linkName string, out *gofuse.EntryOut) gofuse.Status {
	child, st := f.childOf(header.NodeId, linkName)
	if st != gofuse.OK {
		return st
	}
	if child, st = canonicalizeNamespaceTarget(child, false); st != gofuse.OK {
		return st
	}
	if err := f.flushDeferredUnlink(child); err != nil {
		return fs.StatusOf(err)
	}
	ctx, cf := fuseCtx(cancel)
	defer cf()
	if _, st := f.dispatch(ctx, &fs.Op{Kind: fs.OpSymlink, Path: child, Target: pointedTo, Ino: header.NodeId, Kernel: header, Caller: fs.CallerFrom(*header)}); st != gofuse.OK {
		return st
	}
	f.mutated(fs.EventWrite, child)
	// The link's own identity: S_IFLNK mode, size = target length. The
	// entry and the cached listing entry both need the type bits, or a
	// later stat retypes the link as a regular file (kernel EIO on the
	// attr/dentry type mismatch).
	attr := &fs.Attr{Kind: fs.KindSymlink, Mode: uint32(syscall.S_IFLNK) | 0o777, Size: int64(len(pointedTo))}
	f.fillEntryOut(child, attr, false, out)
	f.recordUnicodeSpelling(header.NodeId, linkName, child)
	f.inodes.UpdateMode(out.NodeId, attr.Mode)
	f.dirCacheUpsert(child, attr)
	caller := fs.CallerFrom(*header)
	f.stampOwner(out.NodeId, caller)
	out.Uid, out.Gid = caller.Uid, caller.Gid
	f.touchParentMtime(header.NodeId)
	return gofuse.OK
}

func (f *FS) Readlink(cancel <-chan struct{}, header *gofuse.InHeader) ([]byte, gofuse.Status) {
	path, ok := f.inodes.GetPath(header.NodeId)
	if !ok {
		return nil, gofuse.ENOENT
	}
	ctx, cf := fuseCtx(cancel)
	defer cf()
	res, st := f.dispatch(ctx, &fs.Op{Kind: fs.OpReadlink, Path: path, Ino: header.NodeId, Kernel: header, Caller: fs.CallerFrom(*header)})
	if st != gofuse.OK {
		return nil, st
	}
	return res.Data, gofuse.OK
}

// hasPOSIXAccess applies the POSIX permission classes to a FUSE caller: root first,
// then owner, group (the caller's primary gid and the supplementary groups read from
// /proc/<pid>/status) and other, using the mode bits the mount reports. When the group
// list cannot be read the caller counts as a non-member, so group bits are never
// granted on a guess.
func hasPOSIXAccess(caller fs.Caller, ownerUid, ownerGid uint32, mode uint32, mask uint32) bool {
	if caller.Uid == 0 {
		// POSIX root rule: R_OK/W_OK always granted; X_OK granted when
		// ANY execute bit is set. (Testing mask&0b011 made a pure
		// W_OK/R_OK request fall through to the execute-bit check, and
		// root was denied O_WRONLY/O_RDWR of a 0600 file.)
		if mask&0b001 == 0 {
			return true
		}
		return mode&0o111 != 0
	}
	shift := uint32(0)
	switch {
	case caller.Uid == ownerUid:
		shift = 6
	case caller.Gid == ownerGid, containsUint32(processSupplementaryGroups(caller.Pid), ownerGid):
		// The file's group may arrive only as a supplementary group of
		// the caller (v1 consulted /proc/<pid>/status too); testing the
		// other bits there returned EACCES for granted access.
		shift = 3
	}
	return mode>>shift&mask == mask
}

func (f *FS) Access(cancel <-chan struct{}, input *gofuse.AccessIn) gofuse.Status {
	path, ok := f.inodes.GetPath(input.NodeId)
	if !ok {
		return f.overlayRetiredStatus(input.NodeId)
	}
	if input.Mask&2 != 0 && f.publishedWritesBlocked() {
		return gofuse.Status(syscall.EROFS)
	}
	ctx, cf := fuseCtx(cancel)
	defer cf()
	entry, scoped := f.accessPermissionEntry(input.NodeId, path)
	if scoped {
		return f.accessPublished(ctx, input)
	}
	// Local directory attrs are owned by the inode entry (GetAttr's
	// localDirAttrs rule): dispatching a remote stat for ACCESS on a
	// directory some deployments reject/route elsewhere returned EACCES or
	// ENOENT for a perfectly readable directory.
	var attr fs.Attr
	caller := fs.CallerFrom(input.InHeader)
	if f.localDirAttrs && entry != nil && (input.NodeId == 1 || entry.IsDir) {
		attr = entryToAttr(entry)
	} else {
		res, st := f.dispatch(ctx, &fs.Op{Kind: fs.OpGetAttr, Path: path, Mask: input.Mask, Ino: input.NodeId, Kernel: input, Caller: caller})
		entry, scoped = f.accessPermissionEntry(input.NodeId, path)
		if scoped {
			return f.accessPublished(ctx, input)
		}
		if st != gofuse.OK {
			return st
		}
		if res.Attr == nil {
			return gofuse.EIO
		}
		attr = *res.Attr
	}
	return f.checkAccess(caller, input.Mask, attr, entry)
}

func (f *FS) checkAccess(caller fs.Caller, mask uint32, attr fs.Attr, entry *InodeEntry) gofuse.Status {
	ownerUid, ownerGid := f.uid, f.gid
	hasUID, hasGID := ownerPresence(&attr)
	if hasUID {
		ownerUid = attr.Uid
	}
	if hasGID {
		ownerGid = attr.Gid
	}
	if entry != nil {
		if entry.HasUID {
			ownerUid = entry.Uid
		}
		if entry.HasGID {
			ownerGid = entry.Gid
		}
	}
	if !hasPOSIXAccess(caller, ownerUid, ownerGid, attr.Mode&0o777, mask) {
		return gofuse.EACCES
	}
	return gofuse.OK
}

// statViewRetries bounds a namespace read's re-dispatch after losing the
// view-generation race. A reset is common right after mount (the SSE stream
// reconnects) and the kernel does NOT retry LOOKUP/GETATTR on EAGAIN, so a
// single stale answer must not surface as an application error: the retry
// fetches the NEW view. Only a view that keeps resetting answers EAGAIN.
const statViewRetries = 3

// namespaceViewQuietWait bounds how long a namespace read waits for a QUIET
// view generation before giving up. Resets cluster around mount time (SSE
// reconnects); an EAGAIN from LOOKUP/GETATTR is not retried by the kernel
// and surfaces as an application error (a write_text() failing with
// BlockingIOError), so the wait is generous and a lost race retries after a
// short pause instead of hammering the chain.
const namespaceViewQuietWait = 500 * time.Millisecond

// checkAncestorSearch verifies SEARCH (x) permission on every ancestor of
// path for the caller, the base's pre-dispatch check.
func (f *FS) checkAncestorSearch(ctx context.Context, path string, caller fs.Caller) gofuse.Status {
	if path == "/" || path == "" {
		return gofuse.OK
	}
	dir := parentDirOf(path)
	for {
		// A mount-local chown/chmod records the new owner on the inode
		// entry; a remote stat does not carry it (the server still has the
		// old owner), so the entry is authoritative when it has one.
		uid, gid := f.uid, f.gid
		uidSet, gidSet := false, false
		mode := uint32(0o755)
		known := false
		if ino, iok := f.inodes.GetInode(dir); iok {
			if entry, eok := f.inodes.GetEntry(ino); eok {
				// A chown may set only one of UID/GID: apply each presence
				// flag independently (Access/fillAttr do), or a UID-only
				// chown's owner override is dropped and the mount's uid
				// picks the wrong permission class.
				if entry.HasUID {
					uid, uidSet = entry.Uid, true
				}
				if entry.HasGID {
					gid, gidSet = entry.Gid, true
				}
				if entry.HasMode {
					mode, known = entry.Mode&0o777, true
				}
			}
		}
		if !known {
			res, err := f.dispatchErr(ctx, &fs.Op{Kind: fs.OpGetAttr, Path: dir, Caller: caller})
			if err != nil {
				if fs.IsNotFound(err) {
					return gofuse.ENOENT
				}
				return fs.StatusOf(err)
			}
			if res.Attr == nil {
				return gofuse.EIO
			}
			if ino, iok := f.inodes.GetInode(dir); iok {
				f.inodes.ApplyObservedAttr(ino, res.Attr)
			}
			if res.Attr.HasUID || res.Attr.HasGID {
				if res.Attr.HasUID && !uidSet {
					uid = res.Attr.Uid
				}
				if res.Attr.HasGID && !gidSet {
					gid = res.Attr.Gid
				}
			} else if res.Attr.HasOwner {
				if !uidSet {
					uid = res.Attr.Uid
				}
				if !gidSet {
					gid = res.Attr.Gid
				}
			}
			mode = res.Attr.Mode & 0o777
		}
		if !hasPOSIXAccess(caller, uid, gid, mode, 0b001) {
			return gofuse.EACCES
		}
		if dir == "/" {
			break
		}
		dir = parentDirOf(dir)
	}
	return gofuse.OK
}

// ---------------------------------------------------------------------------
// Extended attributes
// ---------------------------------------------------------------------------

func (f *FS) GetXAttr(cancel <-chan struct{}, header *gofuse.InHeader, attr string, dest []byte) (uint32, gofuse.Status) {
	path, ok := f.inodes.GetPath(header.NodeId)
	if !ok {
		return 0, gofuse.ENOENT
	}
	ctx, cf := fuseCtx(cancel)
	defer cf()
	res, err := f.dispatchErr(ctx, &fs.Op{Kind: fs.OpGetXattr, Path: path, Name: attr, Ino: header.NodeId, Kernel: header, Caller: fs.CallerFrom(*header)})
	if err != nil {
		return 0, fs.StatusOf(err)
	}
	// A zero-length destination is the standard size probe: it must
	// succeed with the byte count so callers can allocate the follow-up
	// buffer (returning ERANGE there left every probe failing).
	if len(dest) == 0 {
		return uint32(len(res.Data)), gofuse.OK
	}
	if len(dest) < len(res.Data) {
		return uint32(len(res.Data)), gofuse.Status(syscall.ERANGE)
	}
	copy(dest, res.Data)
	return uint32(len(res.Data)), gofuse.OK
}

func (f *FS) ListXAttr(cancel <-chan struct{}, header *gofuse.InHeader, dest []byte) (uint32, gofuse.Status) {
	path, ok := f.inodes.GetPath(header.NodeId)
	if !ok {
		return 0, gofuse.ENOENT
	}
	ctx, cf := fuseCtx(cancel)
	defer cf()
	res, err := f.dispatchErr(ctx, &fs.Op{Kind: fs.OpListXattr, Path: path, Ino: header.NodeId, Kernel: header, Caller: fs.CallerFrom(*header)})
	if err != nil {
		return 0, fs.StatusOf(err)
	}
	// Size probe: same as GetXAttr — success with the required size.
	if len(dest) == 0 {
		return uint32(len(res.Data)), gofuse.OK
	}
	if len(dest) < len(res.Data) {
		return uint32(len(res.Data)), gofuse.Status(syscall.ERANGE)
	}
	copy(dest, res.Data)
	return uint32(len(res.Data)), gofuse.OK
}

func (f *FS) SetXAttr(cancel <-chan struct{}, input *gofuse.SetXAttrIn, attr string, data []byte) gofuse.Status {
	path, ok := f.inodes.GetPath(input.NodeId)
	if !ok {
		return gofuse.ENOENT
	}
	ctx, cf := fuseCtx(cancel)
	defer cf()
	if _, st := f.dispatch(ctx, &fs.Op{Kind: fs.OpSetXattr, Path: path, Name: attr, Data: data, Flags: input.Flags, Ino: input.NodeId, Kernel: input, Caller: fs.CallerFrom(input.InHeader)}); st != gofuse.OK {
		return st
	}
	f.mutated(fs.EventWrite, path)
	return gofuse.OK
}

func (f *FS) RemoveXAttr(cancel <-chan struct{}, header *gofuse.InHeader, attr string) gofuse.Status {
	path, ok := f.inodes.GetPath(header.NodeId)
	if !ok {
		return gofuse.ENOENT
	}
	ctx, cf := fuseCtx(cancel)
	defer cf()
	if _, st := f.dispatch(ctx, &fs.Op{Kind: fs.OpRemoveXattr, Path: path, Name: attr, Ino: header.NodeId, Kernel: header, Caller: fs.CallerFrom(*header)}); st != gofuse.OK {
		return st
	}
	f.mutated(fs.EventWrite, path)
	return gofuse.OK
}

// ---------------------------------------------------------------------------
// Open / create and the handle chain
// ---------------------------------------------------------------------------

func (f *FS) Create(cancel <-chan struct{}, input *gofuse.CreateIn, name string, out *gofuse.CreateOut) gofuse.Status {
	return f.create(cancel, input, name, out, "", nil)
}

func (f *FS) create(cancel <-chan struct{}, input *gofuse.CreateIn, name string, out *gofuse.CreateOut, admitted string, admission *viewAdmission) gofuse.Status {
	child, st := f.childOf(input.NodeId, name)
	if st != gofuse.OK {
		return st
	}
	if child, st = canonicalizeNamespaceTarget(child, false); st != gofuse.OK {
		return st
	}
	ctx, cf := fuseCtx(cancel)
	defer cf()
	gate := f.openNameLock(child)
	gate.RLock()
	defer gate.RUnlock()
	if admission != nil {
		finish := admission.beginCreate(child)
		if finish == nil {
			return gofuse.EAGAIN
		}
		defer finish()
		if current, ok := f.inodes.GetPath(input.NodeId); !ok || admitted != child || current != parentDir(child) {
			return gofuse.EAGAIN
		}
	}
	if err := f.flushDeferredUnlink(child); err != nil {
		return fs.StatusOf(err)
	}
	start := time.Now()
	op := fs.Op{Kind: fs.OpCreate, Path: child, Flags: input.Flags, Mode: input.Mode & 0o7777, HasMode: true, Ino: input.NodeId, Kernel: input, Caller: fs.CallerFrom(input.InHeader)}
	res, err := f.dispatchErr(ctx, &op)
	f.recordHandleOp(fs.OpCreate, start, err, 0)
	if err != nil {
		return fs.StatusOf(err)
	}
	f.mutated(fs.EventWrite, child)
	isDir := res.Attr != nil && res.Attr.IsDir()
	f.fillEntryOut(child, res.Attr, isDir, &out.EntryOut)
	f.recordUnicodeSpelling(input.NodeId, name, child)
	f.dirCacheUpsert(child, res.Attr)
	// v1 Create records the create mode on the inode entry
	// (inodes.UpdateMode): the entry's mode is what later Landed settles and
	// namespace-cache rows preserve — without it, a create-mode file (chmod/12:
	// 04777) answers every later stat as the 0644 default (HasMode=false).
	if res.Attr != nil && res.Attr.Mode != 0 {
		kind := uint32(syscall.S_IFREG)
		if isDir {
			kind = uint32(syscall.S_IFDIR)
		}
		f.inodes.UpdateMode(out.NodeId, kind|res.Attr.Mode&0o7777)
	}
	if res.Handle != nil {
		fh := f.nextFh.Add(1)
		hnd := &fileHandle{ino: out.NodeId, path: child, flags: input.Flags, h: res.Handle}
		f.handles.put(fh, hnd)
		f.openIdx.Add(hnd)
		out.Fh = fh
	}
	out.OpenFlags = res.OpenFlags
	// v1 mount-local ownership: the fresh entry belongs to its creator —
	// including the reply attrs, which the kernel caches for the attr TTL.
	caller := fs.CallerFrom(input.InHeader)
	f.stampOwner(out.NodeId, caller)
	out.Uid, out.Gid = caller.Uid, caller.Gid
	f.touchParentMtime(input.NodeId)
	return gofuse.OK
}

func (f *FS) Open(cancel <-chan struct{}, input *gofuse.OpenIn, out *gofuse.OpenOut) gofuse.Status {
	return f.open(cancel, input, out, "")
}

func (f *FS) open(cancel <-chan struct{}, input *gofuse.OpenIn, out *gofuse.OpenOut, admitted string) (status gofuse.Status) {
	path, ok := f.inodes.GetPath(input.NodeId)
	for ok {
		gate := f.openNameLock(path)
		gate.RLock()
		if ino, exists := f.inodes.GetInode(path); exists && ino == input.NodeId {
			defer gate.RUnlock()
			// A rename or surviving alias can change the name while OPEN waits.
			if admitted != "" && path != admitted {
				return gofuse.EAGAIN
			}
			break
		}
		gate.RUnlock()
		// A removed name can still be recorded for an anonymous descriptor.
		// If the inode has another hardlink, open its surviving name.
		previous := path
		path, ok = f.inodes.GetPath(input.NodeId)
		ok = ok && path != previous
	}
	if !ok {
		return f.overlayRetiredStatus(input.NodeId)
	}
	if (&fs.Op{Kind: fs.OpCreate, Flags: input.Flags}).MutatesFile() && f.publishedWritesBlocked() {
		// The read-only refusal is the state of the filesystem, not the
		// caller's permission to this inode: do not let the userspace
		// permission gate below turn it into EACCES.
		return gofuse.Status(syscall.EROFS)
	}
	ctx, cf := fuseCtx(cancel)
	defer cf()
	caller := fs.CallerFrom(input.InHeader)
	var checkedPublished *InodeEntry
	gen := f.viewGen.Load()
	if f.needsPublishedOverlayCheck(path) {
		if old := f.boundInodeAt(path); old != nil && old.Ino == input.NodeId {
			checkedPublished = old
			if st := f.checkPublishedOverlayOpen(ctx, old, caller, gen); st != gofuse.OK {
				return openInterruptStatus(cancel, input.Flags, st)
			}
		}
	}
	// Userspace permission gate for mounts without default_permissions:
	// the chain's OpCreate carries no mode context of its own, so a chmod
	// 000 file or a write open of a read-only mode would sail through.
	if !f.defaultPermissions {
		mode, modeKnown := uint32(0), false
		ownerUid, ownerGid := f.uid, f.gid
		if entry, eok := f.inodes.GetEntry(input.NodeId); eok {
			if entry.HasUID {
				ownerUid = entry.Uid
			}
			if entry.HasGID {
				ownerGid = entry.Gid
			}
			if entry.HasMode {
				mode, modeKnown = entry.Mode&0o777, true
			}
		}
		if !modeKnown {
			// A mode-less inode (a chain reply with mode 0 is ambiguous — a
			// real chmod 000 and "unknown" are indistinguishable) needs one
			// stat: a plain Lookup → Open of a remote chmod(000) file would
			// otherwise read the contents. Ownership does NOT need a probe:
			// v1 entryOwner fell back to the mount's uid/gid, and re-statting
			// on every open of a remote file added a HEAD the kernel had
			// already resolved.
			beforeSeq := f.inodes.CurrentMetaSeq()
			if st, serr := f.dispatchErr(ctx, &fs.Op{Kind: fs.OpGetAttr, Path: path, Ino: input.NodeId, Kernel: input, Caller: caller}); serr == nil && st.Attr != nil {
				// A successful stat is authoritative — including a real
				// chmod(000) answer of zero (requiring nonzero would skip
				// the gate for exactly the mode it exists to enforce). Apply
				// size, revision, and mode atomically so a delayed GetAttr
				// cannot overwrite a newer committed size while keeping the
				// newer revision.
				if entry, ok := f.inodes.GetEntry(input.NodeId); ok && publishedIdentityChanged(entry.ResourceID, entry.PublishedFSID, st.Attr.ResourceID, st.Attr.PublishedFSID) {
					return gofuse.Status(syscall.ESTALE)
				}
				mode, ownerUid, ownerGid = f.inodes.ApplyObservedOpenStat(input.NodeId, st.Attr, beforeSeq, ownerUid, ownerGid)
				modeKnown = true
			}
		}
		if modeKnown {
			// The requested access class comes from O_ACCMODE: O_RDONLY
			// needs the read bit, O_WRONLY the write bit, O_RDWR both. A
			// write-only test let a chmod 000 O_RDONLY open and an O_RDWR
			// open of a 0200 mode through (v1 checked the full mask).
			mask := uint32(0)
			switch input.Flags & uint32(syscall.O_ACCMODE) {
			case uint32(syscall.O_RDONLY):
				mask = 0b100
			case uint32(syscall.O_WRONLY):
				mask = 0b010
			default: // O_RDWR (and O_ACCMODE's spare value)
				mask = 0b110
			}
			if input.Flags&uint32(syscall.O_TRUNC) != 0 {
				// O_RDONLY|O_TRUNC truncates: it needs W_OK even though the
				// access mode says read-only (v1 openAccessMask added it).
				mask |= 0b010
			}
			if !hasPOSIXAccess(caller, ownerUid, ownerGid, mode, mask) {
				return gofuse.EACCES
			}
		}
		// Every ancestor needs SEARCH permission: without
		// default_permissions the kernel does not walk the prefix checks
		// for us, so a caller could open a file it cannot traverse to
		// (v1 checked each ancestor before dispatching the open).
		if st := f.checkAncestorSearch(ctx, path, caller); st != gofuse.OK {
			return openInterruptStatus(cancel, input.Flags, st)
		}
	}
	var openAttr *fs.Attr
	entry, hasEntry := f.inodes.GetEntry(input.NodeId)
	if checkedPublished != nil && (!hasEntry || entry.OverlayRetired || entry.ResourceID != checkedPublished.ResourceID) {
		return gofuse.Status(syscall.ESTALE)
	}
	if hasEntry && entry.HasMode && !entry.Unlinked {
		kind := fs.KindFile
		if entry.IsDir {
			kind = fs.KindDir
		}
		openAttr = &fs.Attr{
			Kind: kind, Mode: entry.Mode & 0o7777, Size: entry.Size,
			Rev: entry.Revision, Mtime: entry.Mtime, Nlink: entry.Nlink,
			ResourceID: entry.ResourceID, PublishedFSID: entry.PublishedFSID, ExtentIno: entry.ExtentIno,
			Uid: entry.Uid, HasUID: entry.HasUID,
			Gid: entry.Gid, HasGID: entry.HasGID,
			HasOwner: entry.HasUID || entry.HasGID,
		}
	}
	start := time.Now()
	defer func() {
		f.recordFuseOp(fs.OpCreate.String(), status, time.Since(start), 0)
	}()
	var res fs.Result
	var err error
	if f.bindings != nil && hasEntry && fs.HasPublishedFSIdentity(entry.ResourceID, entry.PublishedFSID) {
		res, err = f.openPublishedFile(ctx, path, entry, input.Flags, caller)
		if err != nil && !f.interruptiblePublished {
			// Preserve the pin failure even if an unrelated interrupt arrived.
			return fs.StatusOf(err)
		}
	} else {
		res, err = f.dispatchErr(ctx, &fs.Op{Kind: fs.OpCreate, Path: path, Flags: input.Flags, Ino: input.NodeId, Kernel: input, Caller: caller, OpenAttr: openAttr})
	}
	if err != nil {
		return openInterruptStatus(cancel, input.Flags, fs.StatusOf(err))
	}
	if admitted != "" && checkedPublished == nil {
		// A parent directory may have moved without taking this child's lock.
		f.inodes.mu.RLock()
		if f.inodes.byPath[path] != input.NodeId {
			f.inodes.mu.RUnlock()
			fs.ReleaseRejectedOpen(ctx, res.Handle)
			return gofuse.Status(syscall.ESTALE)
		}
		defer f.inodes.mu.RUnlock()
	}
	if checkedPublished != nil {
		f.viewMu.RLock()
		m := f.inodes
		m.mu.RLock()
		live := m.byInode[input.NodeId]
		if f.viewGen.Load() != gen || m.byPath[path] != input.NodeId ||
			live == nil || live.OverlayRetired || live.ResourceID != checkedPublished.ResourceID ||
			!m.liveAliasesMatchLocked(checkedPublished, live) {
			m.mu.RUnlock()
			f.viewMu.RUnlock()
			fs.ReleaseRejectedOpen(ctx, res.Handle)
			return gofuse.Status(syscall.ESTALE)
		}
		defer f.viewMu.RUnlock()
		defer m.mu.RUnlock()
	}
	var hnd *fileHandle
	if res.Handle != nil {
		fh := f.nextFh.Add(1)
		hnd = &fileHandle{ino: input.NodeId, path: path, flags: input.Flags, h: res.Handle}
		f.handles.put(fh, hnd)
		f.openIdx.Add(hnd)
		out.Fh = fh
	}
	// v1 openFlagsForHandle: KEEP_CACHE unless the data plane asked for
	// DIRECT_IO or a bypass window is armed — the two are mutually
	// exclusive replies, never ORed together.
	out.OpenFlags = res.OpenFlags
	// A plane that explicitly requires the page cache dropped at close
	// (JuiceFS KeepCache=false between mounts sharing a file) wins over
	// the default: strip the marker and leave KEEP_CACHE off.
	dropCache := out.OpenFlags&fs.OpenFlagDropKernelCache != 0
	out.OpenFlags &^= fs.OpenFlagDropKernelCache
	if !dropCache && !f.bypass.active(input.NodeId) && out.OpenFlags&gofuse.FOPEN_DIRECT_IO == 0 {
		out.OpenFlags |= gofuse.FOPEN_KEEP_CACHE
	}
	if f.bypass.active(input.NodeId) {
		out.OpenFlags = (out.OpenFlags &^ gofuse.FOPEN_KEEP_CACHE) | gofuse.FOPEN_DIRECT_IO
	}
	if hnd != nil {
		// The kernel learns fh from this reply, so no Write can observe the
		// field before it is set.
		hnd.direct = out.OpenFlags&gofuse.FOPEN_DIRECT_IO != 0
	}
	return gofuse.OK
}

func openInterruptStatus(cancel <-chan struct{}, flags uint32, st gofuse.Status) gofuse.Status {
	if st != gofuse.EAGAIN || flags&uint32(syscall.O_ACCMODE|syscall.O_CREAT|syscall.O_TRUNC) != syscall.O_RDONLY {
		return st
	}
	// An EINTR reply lets the caller retry an interrupted read-only OPEN.
	select {
	case <-cancel:
		return gofuse.EINTR
	default:
		return st
	}
}

// openHandle returns the handle chain head for fh, or nil to fall back to
// path-addressed dispatch.
// dispatchPath resolves the path an inode-addressed DATA-plane operation
// should dispatch with. It is the GetPath escape hatch for live
// descriptors: a detached inode (its name taken over by a different-kind
// object) refuses pathname resolution, but the descriptor's own recorded
// path still keys the write plane's ORIGINAL-object handle (its buffer,
// flush and deferred delete), keeping fd reads/writes and their final
// release functional. Mutating operations that the backend executes
// PATH-side (SetAttr, Fallocate, CopyFileRange) must NOT use this
// fallback: the path can name the replacement object, and the backend has
// no object-bound capability for them — they resolve through GetPath
// alone and reject when it refuses.
func (f *FS) dispatchPath(nodeid, fh uint64) (string, bool) {
	if path, ok := f.inodes.GetPath(nodeid); ok {
		return path, true
	}
	if fh != 0 {
		// The inode guard keeps a number from one handle table from
		// answering for the other when the two fh spaces collide.
		if h, ok := f.handles.get(fh); ok && h.ino == nodeid {
			return f.openIdx.CurrentOrLastPath(h), true
		}
		// Directory descriptors (opendir handles) resolve the same way: an
		// fstat by dirfd on a detached directory keeps answering from its
		// handle. The recorded path may name a RECYCLED name by now, so this
		// fallback must stay limited to inode-addressed metadata operations:
		// GetAttr answers a detached inode from the entry itself (its
		// Unlinked branch) without consulting the path, SetAttr rejects a
		// detached inode before dispatching (ESTALE for the descriptor form),
		// and the remaining users (flush, fsync, release, lseek) either
		// ignore the path or fail harmlessly against a name that is gone.
		// Pathname mutations never come through here.
		if d, ok := f.dirs.get(fh); ok && d.ino == nodeid {
			return d.path, true
		}
	}
	return "", false
}

func (f *FS) openHandle(fh uint64) fs.Handle {
	if fh == 0 {
		return nil
	}
	if h, ok := f.handles.get(fh); ok {
		return h.h
	}
	return nil
}

// ---------------------------------------------------------------------------
// Data operations
// ---------------------------------------------------------------------------

func (f *FS) Read(cancel <-chan struct{}, input *gofuse.ReadIn, buf []byte) (gofuse.ReadResult, gofuse.Status) {
	ctx, cf := fuseCtx(cancel)
	defer cf()
	if h := f.openHandle(input.Fh); h != nil {
		start := time.Now()
		gen := f.readViewGen.Load()
		n, err := h.Read(ctx, int64(input.Offset), buf)
		f.recordHandleOp(fs.OpRead, start, err, uint64(n))
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, fs.StatusOf(err)
		}
		// EVERY successful reply is fenced — a zero-byte EOF included: an
		// old-view EOF makes the kernel stop reading where the new view has
		// data.
		if f.readViewGen.Load() != gen {
			// Reject bytes from the replaced view rather than install them
			// in the kernel page cache. Applications may observe EAGAIN.
			return nil, gofuse.EAGAIN
		}
		// The result must be NON-NIL even at EOF: go-fuse only adjusts
		// outPayload when ReadResult != nil, so a nil result (with OK)
		// ships the whole request buffer as zero bytes instead of EOF.
		return gofuse.ReadResultData(buf[:n]), gofuse.OK
	}
	path, ok := f.dispatchPath(input.NodeId, input.Fh)
	if !ok {
		return nil, gofuse.ENOENT
	}
	gen := f.readViewGen.Load()
	res, st := f.dispatch(ctx, &fs.Op{Kind: fs.OpRead, Path: path, Ino: input.NodeId, Fh: input.Fh, Offset: int64(input.Offset), Limit: int64(input.Size), Kernel: input, Caller: fs.CallerFrom(input.InHeader)})
	if st != gofuse.OK {
		return nil, st
	}
	if f.readViewGen.Load() != gen {
		// Empty (EOF) replies are fenced too: see the handle path.
		return nil, gofuse.EAGAIN
	}
	return gofuse.ReadResultData(res.Data), gofuse.OK
}

func (f *FS) layerFenced() bool {
	return f.layerFence != nil && f.layerFence.fenced.Load()
}

func (f *FS) writableHandleFenced(fh uint64) bool {
	if !f.layerFenced() {
		return false
	}
	h, ok := f.handles.get(fh)
	return !ok || h.flags&uint32(syscall.O_WRONLY|syscall.O_RDWR|syscall.O_CREAT|syscall.O_TRUNC) != 0
}

func (f *FS) Write(cancel <-chan struct{}, input *gofuse.WriteIn, data []byte) (uint32, gofuse.Status) {
	ctx, cf := fuseCtx(cancel)
	defer cf()
	if h := f.openHandle(input.Fh); h != nil {
		start := time.Now()
		unlock := f.pathLocks.HandleLock(input.Fh)
		if f.layerFenced() {
			unlock()
			return 0, gofuse.EIO
		}
		if f.publishedWritesBlocked() {
			unlock()
			return 0, gofuse.Status(syscall.EROFS)
		}
		err := h.Write(ctx, int64(input.Offset), data)
		f.noteWriteError(err)
		if err == nil && f.layerFenced() {
			err = ErrLayerLeaseSelfFenced
		}
		unlock()
		f.recordHandleOp(fs.OpWrite, start, err, uint64(len(data)))
		if err != nil {
			return 0, fs.StatusOf(err)
		}
		// A successful data write retires explicit utimens times: the
		// post-landing server mtime must govern again.
		f.inodes.MarkDataMutation(input.NodeId)
		// v1 writer-vs-attr (UpdateLength): publish a grown size at WRITE
		// time so a GETATTR racing the close-time commit cannot pin the
		// pre-write size for the attr TTL. Shrinks publish at their own
		// truncate/commit boundaries; a same-size overwrite changes nothing.
		f.publishWriteLength(input.NodeId, int64(input.Offset)+int64(len(data)))
		// Mixed page-cache modes on one inode: this descriptor's open replied
		// DIRECT_IO (a large writable base) while read-only opens keep the
		// kernel page cache — including pages left behind by a descriptor
		// that has since closed. A direct write bypasses those pages, and
		// kernels before the 2026 "fuse: invalidate the page cache after
		// FOPEN_DIRECT_IO write" fix leave them stale for the next reader.
		// Drop the written range unconditionally, as that fix does: without
		// cached readers it is one async notify, and the open-handle count
		// proves nothing about pages a closed KEEP_CACHE open left behind.
		// The notify runs off the request goroutine (the kernel's page locks
		// are not reentrant from the request that holds them).
		if hnd, ok := f.handles.get(input.Fh); ok && hnd.direct {
			f.InvalidateRange(input.NodeId, int64(input.Offset), int64(len(data)))
		}
		// v1's Write never stamps a local mtime: the clock advances only
		// through the server's post-landing stat (ConfirmedAt). A local
		// now() outruns the row and every later cache-expiry stat flips
		// the served mtime back — git flags the file modified per landing.
		// POSIX SUID/SGID clearing on non-owner writes (chmod/12): the
		// privilege bits die with the first write by a non-owner.
		if e, ok := f.inodes.GetEntry(input.NodeId); ok && e.Mode&0o6000 != 0 {
			if c := fs.CallerFrom(input.InHeader); c.Uid != 0 && (!e.HasUID || c.Uid != e.Uid) {
				cleared := e.Mode &^ 0o6000
				f.inodes.UpdateMode(input.NodeId, cleared)
				if p, pok := f.inodes.GetPath(input.NodeId); pok {
					f.dirCacheUpsert(p, &fs.Attr{Kind: fs.KindFile, Mode: cleared, Size: e.Size})
				}
			}
		}
		return uint32(len(data)), gofuse.OK
	}
	path, ok := f.inodes.GetPath(input.NodeId)
	if !ok {
		return 0, gofuse.ENOENT
	}
	res, st := f.dispatch(ctx, &fs.Op{Kind: fs.OpWrite, Path: path, Ino: input.NodeId, Fh: input.Fh, Offset: int64(input.Offset), Data: data, Kernel: input, Caller: fs.CallerFrom(input.InHeader)})
	if st != gofuse.OK {
		return 0, st
	}
	f.inodes.MarkDataMutation(input.NodeId)
	if res.Written != 0 {
		return res.Written, gofuse.OK
	}
	return uint32(len(data)), gofuse.OK
}

func (f *FS) Flush(cancel <-chan struct{}, input *gofuse.FlushIn) gofuse.Status {
	ctx, cf := fuseCtx(cancel)
	defer cf()
	if lockOwner := fuseLockOwner(input.LockOwner, input.Pid, input.Fh); lockOwner != 0 {
		f.locks.release(input.NodeId, lockOwner)
	}
	if fhEntry, ok := f.handles.get(input.Fh); ok && fhEntry.h != nil {
		h := fhEntry.h
		unlock := f.pathLocks.HandleLock(input.Fh)
		// The kernel's lock owner rides the context: close-time
		// F_UNLCK must target exactly this owner (dup + close of one
		// descriptor), not whoever opened the handle.
		start := time.Now()
		// Flush still releases locks and preserves local recovery data on a fenced mount.
		err := h.Flush(fs.WithFlushOwner(ctx, input.LockOwner))
		f.noteWriteError(err)
		fhEntry.flushedAtNano.Store(time.Now().UnixNano())
		if err == nil && f.writableHandleFenced(input.Fh) {
			err = ErrLayerLeaseSelfFenced
		}
		if err == nil && f.publishedWritesBlocked() && f.writableHandleForReadOnly(input.Fh) {
			err = syscall.EROFS
		}
		unlock()
		f.recordHandleOp(fs.OpFlush, start, err, 0)
		return fs.StatusOf(err)
	}
	path, _ := f.dispatchPath(input.NodeId, input.Fh)
	_, st := f.dispatch(ctx, &fs.Op{Kind: fs.OpFlush, Path: path, Ino: input.NodeId, Fh: input.Fh, Kernel: input, Caller: fs.CallerFrom(input.InHeader)})
	if st == gofuse.OK && f.writableHandleFenced(input.Fh) {
		return gofuse.EIO
	}
	return st
}

func (f *FS) Fsync(cancel <-chan struct{}, input *gofuse.FsyncIn) gofuse.Status {
	ctx, cf := fuseCtx(cancel)
	defer cf()
	if h := f.openHandle(input.Fh); h != nil {
		start := time.Now()
		unlock := f.pathLocks.HandleLock(input.Fh)
		if f.writableHandleFenced(input.Fh) {
			unlock()
			return gofuse.EIO
		}
		err := h.Sync(ctx)
		f.noteWriteError(err)
		if err == nil && f.writableHandleFenced(input.Fh) {
			err = ErrLayerLeaseSelfFenced
		}
		if err == nil && f.publishedWritesBlocked() && f.writableHandleForReadOnly(input.Fh) {
			err = syscall.EROFS
		}
		unlock()
		f.recordHandleOp(fs.OpFsync, start, err, 0)
		return fs.StatusOf(err)
	}
	if f.writableHandleFenced(input.Fh) {
		return gofuse.EIO
	}
	path, _ := f.dispatchPath(input.NodeId, input.Fh)
	_, st := f.dispatch(ctx, &fs.Op{Kind: fs.OpFsync, Path: path, Ino: input.NodeId, Fh: input.Fh, Kernel: input, Caller: fs.CallerFrom(input.InHeader)})
	if st == gofuse.OK && f.writableHandleFenced(input.Fh) {
		return gofuse.EIO
	}
	return st
}

func (f *FS) Release(cancel <-chan struct{}, input *gofuse.ReleaseIn) {
	ctx, cf := fuseCtx(cancel)
	defer cf()
	if lockOwner := fuseLockOwner(input.LockOwner, input.Pid, input.Fh); lockOwner != 0 {
		f.locks.release(input.NodeId, lockOwner)
	}
	if h, ok := f.handles.drop(input.Fh); ok {
		h.releasing.Store(true)
		var rerr error
		var createdID string
		start := time.Now()
		if h.h != nil {
			unlock := f.pathLocks.HandleLock(input.Fh)
			rerr = h.h.Release(ctx)
			f.noteWriteError(rerr)
			createdID = handleCreatedResource(h.h)
			unlock()
		}
		if createdID != "" {
			f.recordCreatedResource(h.path, h.ino, createdID)
		}
		f.openIdx.Remove(h)
		f.recordHandleOp(fs.OpRelease, start, rerr, 0)
		f.maybeRunDeferredUnlink(h.ino)
		f.notifyReleaseCompleted()
		// The final descriptor may be the last live reference to an
		// already-detached inode whose FORGET arrived before the detach.
		f.inodes.CollectDetached(h.ino)
		return
	}
	path, _ := f.dispatchPath(input.NodeId, input.Fh)
	_, _ = f.dispatch(ctx, &fs.Op{Kind: fs.OpRelease, Path: path, Ino: input.NodeId, Fh: input.Fh, Kernel: input, Caller: fs.CallerFrom(input.InHeader)})
}

func (f *FS) Lseek(cancel <-chan struct{}, in *gofuse.LseekIn, out *gofuse.LseekOut) gofuse.Status {
	path, ok := f.dispatchPath(in.NodeId, in.Fh)
	if !ok {
		return gofuse.ENOENT
	}
	ctx, cf := fuseCtx(cancel)
	defer cf()
	res, st := f.dispatch(ctx, &fs.Op{Kind: fs.OpLseek, Path: path, Ino: in.NodeId, Fh: in.Fh, Offset: int64(in.Offset), Flags: in.Whence, Kernel: in, Caller: fs.CallerFrom(in.InHeader)})
	if st != gofuse.OK {
		return st
	}
	out.Offset = uint64(res.Offset)
	return gofuse.OK
}

func lockPayloadOf(input *gofuse.LkIn) fs.FileLock {
	return fs.FileLock{
		Start: int64(input.Lk.Start),
		End:   int64(input.Lk.End),
		Type:  input.Lk.Typ,
		Pid:   input.Lk.Pid,
		Owner: input.Owner,
		Flock: input.LkFlags&gofuse.FUSE_LK_FLOCK != 0,
	}
}

// handleLockOps returns the open handle's foreign lock namespace, if any.
func (f *FS) handleLockOps(fh uint64) fs.HandleLockOps {
	if h, ok := f.handles.get(fh); ok && h.h != nil {
		// Wrapper planes (the read cache) expose their terminal; probing
		// the wrapper itself would find no capability and silently drop
		// the terminal plane's distributed locks.
		cur := h.h
		for i := 0; i < 8; i++ {
			if lo, is := cur.(fs.HandleLockOps); is {
				return lo
			}
			u, is := cur.(interface{ UnwrapHandle() fs.Handle })
			if !is || u == nil {
				return nil
			}
			cur = u.UnwrapHandle()
			if cur == nil {
				return nil
			}
		}
	}
	return nil
}

func (f *FS) GetLk(cancel <-chan struct{}, input *gofuse.LkIn, out *gofuse.LkOut) gofuse.Status {
	if lo := f.handleLockOps(input.Fh); lo != nil {
		ctx, cf := fuseCtx(cancel)
		defer cf()
		lk, err := lo.GetLk(ctx, lockPayloadOf(input))
		if err != nil {
			return fs.StatusOf(err)
		}
		out.Lk = gofuse.FileLock{Start: uint64(lk.Start), End: uint64(lk.End), Typ: lk.Type, Pid: lk.Pid}
		return gofuse.OK
	}
	owner := fuseLockOwner(input.Owner, input.Pid, input.Fh)
	if lock, ok := f.locks.conflict(input.NodeId, owner, input.Lk); ok {
		out.Lk = gofuse.FileLock{Start: lock.start, End: lock.end, Typ: lock.typ, Pid: lock.pid}
		return gofuse.OK
	}
	out.Lk = input.Lk
	out.Lk.Typ = uint32(syscall.F_UNLCK)
	return gofuse.OK
}

func (f *FS) SetLk(cancel <-chan struct{}, input *gofuse.LkIn) gofuse.Status {
	if lo := f.handleLockOps(input.Fh); lo != nil {
		ctx, cf := fuseCtx(cancel)
		defer cf()
		return fs.StatusOf(lo.SetLk(ctx, lockPayloadOf(input), false))
	}
	owner := fuseLockOwner(input.Owner, input.Pid, input.Fh)
	return f.locks.set(cancel, input.NodeId, owner, input.Pid, input.Lk, false)
}

func (f *FS) SetLkw(cancel <-chan struct{}, input *gofuse.LkIn) gofuse.Status {
	if lo := f.handleLockOps(input.Fh); lo != nil {
		ctx, cf := fuseCtx(cancel)
		defer cf()
		return fs.StatusOf(lo.SetLk(ctx, lockPayloadOf(input), true))
	}
	owner := fuseLockOwner(input.Owner, input.Pid, input.Fh)
	return f.locks.set(cancel, input.NodeId, owner, input.Pid, input.Lk, true)
}

func (f *FS) Fallocate(cancel <-chan struct{}, input *gofuse.FallocateIn) gofuse.Status {
	// Mutating op: a detached inode's descriptor cannot preserve the
	// opened object's identity (see SetAttr) — reject, never mutate the
	// replacement the old path may name now.
	path, ok := f.inodes.GetPath(input.NodeId)
	if !ok {
		if input.Fh != 0 {
			return gofuse.Status(syscall.ESTALE)
		}
		return gofuse.ENOENT
	}
	ctx, cf := fuseCtx(cancel)
	defer cf()
	_, st := f.dispatch(ctx, &fs.Op{Kind: fs.OpFallocate, Path: path, Ino: input.NodeId, Fh: input.Fh, Handle: f.openHandle(input.Fh), Offset: int64(input.Offset), Size: int64(input.Length), Flags: input.Mode, Kernel: input, Caller: fs.CallerFrom(input.InHeader)})
	if st != gofuse.OK {
		return st
	}
	f.mutated(fs.EventWrite, path)
	return gofuse.OK
}

func (f *FS) CopyFileRange(cancel <-chan struct{}, input *gofuse.CopyFileRangeIn) (uint32, gofuse.Status) {
	// Mutating op (see SetAttr): a detached endpoint's descriptor cannot
	// preserve the opened object's identity — reject rather than copy
	// through a path that may name the replacement object.
	srcPath, ok := f.inodes.GetPath(input.NodeId)
	if !ok {
		if input.FhIn != 0 {
			return 0, gofuse.Status(syscall.ESTALE)
		}
		return 0, gofuse.ENOENT
	}
	dstPath, ok := f.inodes.GetPath(input.NodeIdOut)
	if !ok {
		if input.FhOut != 0 {
			return 0, gofuse.Status(syscall.ESTALE)
		}
		return 0, gofuse.ENOENT
	}
	ctx, cf := fuseCtx(cancel)
	defer cf()
	res, st := f.dispatch(ctx, &fs.Op{
		Kind:    fs.OpCopyFileRange,
		Path:    srcPath,
		Path2:   dstPath,
		Ino:     input.NodeId,
		Ino2:    input.NodeIdOut,
		Fh:      input.FhIn,
		Fh2:     input.FhOut,
		Handle:  f.openHandle(input.FhIn),
		Handle2: f.openHandle(input.FhOut),
		Offset:  int64(input.OffIn),
		Offset2: int64(input.OffOut),
		Limit:   int64(input.Len),
		Flags:   uint32(input.Flags),
		Kernel:  input,
		Caller:  fs.CallerFrom(input.InHeader),
	})
	if st != gofuse.OK {
		return 0, st
	}
	written := res.Written
	if written > 0 {
		f.inodes.MarkDataMutation(input.NodeIdOut)
		f.publishWriteLength(input.NodeIdOut, int64(input.OffOut)+int64(written))
		if hnd, ok := f.handles.get(input.FhOut); ok && hnd.direct {
			f.InvalidateRange(input.NodeIdOut, int64(input.OffOut), int64(written))
		}
		f.mutated(fs.EventWrite, dstPath)
	}
	return written, gofuse.OK
}

// ---------------------------------------------------------------------------
// Directory listing
// ---------------------------------------------------------------------------

func (f *FS) OpenDir(cancel <-chan struct{}, input *gofuse.OpenIn, out *gofuse.OpenOut) gofuse.Status {
	path, ok := f.inodes.GetPath(input.NodeId)
	if !ok {
		return gofuse.ENOENT
	}
	dh := &dirHandle{path: path, ino: input.NodeId, attr: fs.Attr{Kind: fs.KindDir, Mode: 0o755}}
	if f.bindings != nil {
		if entry, _ := f.inodes.GetEntry(input.NodeId); f.publishedDirectoryCandidate(path, entry) {
			ctx, cf := fuseCtx(cancel)
			defer cf()
			dh.pinnedAtOpen = true
			op := fs.Op{Kind: fs.OpList, Path: path, Ino: input.NodeId, Kernel: input, Caller: fs.CallerFrom(input.InHeader)}
			if st := f.loadDirEntries(ctx, dh, op); st != gofuse.OK {
				return st
			}
			f.viewMu.RLock()
			defer f.viewMu.RUnlock()
			if ino, ok := f.inodes.GetInode(path); !ok || ino != input.NodeId || f.viewGen.Load() != dh.snapshotGen || f.epoch.Epoch(path) != dh.snapshotEpoch {
				return gofuse.EAGAIN
			}
		}
	}
	fh := f.nextFh.Add(1)
	f.dirs.put(fh, dh)
	out.Fh = fh
	out.OpenFlags = gofuse.FOPEN_KEEP_CACHE
	f.recordFuseOp("opendir", gofuse.OK, 0, 0)
	return gofuse.OK
}

// loadDirEntries captures the listing that this enumeration will replay.
func (f *FS) loadDirEntries(ctx context.Context, dh *dirHandle, op fs.Op) gofuse.Status {
	if dh.pinnedAtOpen && !f.interruptiblePublished {
		// Keep the waiter, fallback LIST and snapshot publication on one budget.
		var stop context.CancelFunc
		ctx, stop = core.DetachedNamespaceContext(ctx)
		defer stop()
	}
	// Capture the inode metadata sequence BEFORE reading DirCache or listing
	// the backend so a later replay of this snapshot cannot overwrite a chmod
	// or local commit that completed after the snapshot was taken.
	dh.snapshotSeq = f.inodes.CurrentMetaSeq()
	// The snapshot holds REAL entries only (v1 DirHandle.Entries): "." and
	// ".." are synthesized at emit time with their fixed offsets, so index
	// math and the v1 offset scheme (dots at 1/2, entry i at i+3) stay
	// aligned.
	_, _, bindingAncestor := f.bindingScope(op.Path)
	if bindingAncestor {
		// This directory handle belongs to the facade. A projected parent
		// needs Localize's path-based merge even when B owns the parent.
		op.Fh = 0
	} else if !dh.pinnedAtOpen && f.Ctx.DirCache != nil {
		if cached, ok := f.Ctx.DirCache.Get(op.Path); ok {
			entries := make([]fs.Entry, 0, len(cached))
			for _, ci := range cached {
				kind := fs.KindFile
				if ci.IsDir {
					kind = fs.KindDir
				}
				entries = append(entries, fs.Entry{Name: ci.Name, Attr: fs.Attr{
					Kind: kind, Mode: ci.Mode, HasMode: ci.HasMode, Size: ci.Size, Mtime: ci.Mtime, Nlink: ci.Nlink,
					// The row was written with the server identity; dropping
					// it here split hardlinked aliases (ResourceID) and
					// published stale revs (Rev) on cached READDIRPLUS.
					Rev:        ci.Rev,
					ResourceID: ci.ResourceID, PublishedFSID: ci.PublishedFSID,
					Uid:      ci.Uid,
					Gid:      ci.Gid,
					HasOwner: ci.HasUID || ci.HasGID,
				}})
			}
			dh.entries = entries
			return gofuse.OK
		}
	}
	// Fence against a view reset racing the dispatch: a listing fetched
	// before a checkout describes the replaced view, so installing it (in
	// the handle snapshot or the namespace cache) would serve pre-reset
	// entries until the next invalidation.
	for attempt := 0; ; attempt++ {
		gen := f.viewGen.Load()
		epoch := f.epoch.Epoch(op.Path)
		request := op
		var published *publishedDirRequest
		if dh.pinnedAtOpen {
			published = f.publishedDirectory(op.Path, dh.ino, gen, op.Caller)
			if published != nil {
				snapshot := &fs.ListSnapshot{Path: op.Path}
				snapshot.Load = func(ctx context.Context) []fs.Entry {
					entries := published.load(ctx)
					snapshot.PositiveOnly = published.acceptedPrefix
					return entries
				}
				request.ListSnapshot = snapshot
			}
		}
		res, st := f.dispatch(ctx, &request)
		if published != nil {
			ok := st == gofuse.OK && !res.OverlayClaimed
			used := request.ListSnapshot.Used && ok
			if accepted := published.finish(ctx, used, ok, res.Entries); used && !accepted {
				return gofuse.EAGAIN
			}
		}
		if st != gofuse.OK {
			return st
		}
		// Check and publish under the read side of viewMu: a reset cannot
		// clear the cache between the generation check and the Put, so a
		// pre-reset page can never be re-installed after the sweep.
		f.viewMu.RLock()
		if f.viewGen.Load() != gen ||
			(dh.pinnedAtOpen && f.epoch.Epoch(op.Path) != epoch) {
			f.viewMu.RUnlock()
			if attempt < 2 {
				continue
			}
			// A reset kept winning: report EAGAIN so the kernel retries
			// instead of accepting a stale page.
			return gofuse.EAGAIN
		}
		if !dh.pinnedAtOpen && f.Ctx.DirCache != nil {
			f.Ctx.DirCache.Put(op.Path, dirEntriesFrom(res.Entries))
		}
		dh.entries = append([]fs.Entry{}, res.Entries...)
		dh.snapshotGen, dh.snapshotEpoch = gen, epoch
		f.viewMu.RUnlock()
		return gofuse.OK
	}
}

// childPathOf resolves the kernel path of a directory entry name relative
// to the listed directory.
func childPathOf(dir, name string) string {
	switch name {
	case ".":
		return dir
	case "..":
		return pathutil.DirOf(dir)
	}
	return pathutil.JoinPath(dir, name)
}

// dirHandlePath resolves the directory an open READDIR descriptor names, BY
// INODE instead of the path captured at opendir. Two behaviours depend on it:
//
//   - A renamed directory keeps enumerating through its new name; the
//     open-time path would answer ENOENT for a directory that still exists.
//   - A removed directory has no name left. Linux answers ENOENT for
//     getdents, except that an already captured binding snapshot can
//     still be enumerated without doing a lookup at the recycled name.
//
// The resolved path is RETURNED, never written back: dirHandle.path is
// published under dirTable's lock and is read WITHOUT the handle's read token
// by dispatchPath (fstat on a detached directory descriptor, SetAttr,
// flush/release), so mutating it here would race with those readers. Callers
// thread the returned path through their enumeration.
//
// The caller holds the handle's read token.
func (f *FS) dirHandlePath(dh *dirHandle) (string, bool) {
	if dh.bindingChange.Load() == dirBindingRetired && dh.entries != nil {
		return dh.path, true
	}
	path, ok := f.inodes.GetPath(dh.ino)
	if !ok && dh.pinnedAtOpen && dh.entries != nil {
		if entry, exists := f.inodes.GetEntry(dh.ino); exists && fs.HasPublishedFSIdentity(entry.ResourceID, entry.PublishedFSID) {
			return dh.path, true
		}
	}
	return path, ok
}

// directoryForRead runs while holding the handle's read token.
func (f *FS) directoryForRead(ctx context.Context, input *gofuse.ReadIn, dh *dirHandle) (string, bool, gofuse.Status) {
	if dh.takeStale() {
		dh.entries = nil
	}
	bindingChange := dh.bindingChange.Load()
	rewind := f.gvisorCompat && input.Offset == 0
	refresh := rewind && !dh.pinnedAtOpen
	if dh.pinnedAtOpen && (dh.entries == nil || (rewind && (dh.listed || bindingChange == dirBindingChildrenChanged))) {
		entry, ok := f.inodes.GetEntry(dh.ino)
		bound := bindingChange == dirBindingRetired || (ok && fs.HasPublishedFSIdentity(entry.ResourceID, entry.PublishedFSID))
		if dh.entries == nil && (bound || input.Offset != 0) {
			return "", false, gofuse.Status(syscall.ESTALE)
		}
		// A directory without a server identity may be local. A rewind starts
		// a fresh enumeration for a still-live name.
		refresh = rewind && !bound
	}
	dirPath, ok := f.dirHandlePath(dh)
	if !ok {
		return "", false, gofuse.ENOENT
	}
	if dh.entries == nil || (refresh && bindingChange != dirBindingRetired) {
		// gVisor reuses one host fd and rewinds to start a new enumeration.
		if rewind && f.Ctx.DirCache != nil {
			f.Ctx.DirCache.Invalidate(dirPath)
		}
		dh.entries = nil
		op := fs.Op{Kind: fs.OpList, Path: dirPath, Ino: input.NodeId, Fh: input.Fh, Kernel: input, Caller: fs.CallerFrom(input.InHeader)}
		if st := f.loadDirEntries(ctx, dh, op); st != gofuse.OK {
			return "", false, st
		}
		if bindingChange == dirBindingChildrenChanged {
			dh.bindingChange.Store(dirBindingCurrent)
			bindingChange = dirBindingCurrent
		}
	}
	dh.listed = true
	return dirPath, dh.pinnedAtOpen || bindingChange != dirBindingCurrent, gofuse.OK
}

// A directory handle can outlive a binding change. Let LOOKUP bind those names.
func (f *FS) listNameOnly(entry *fs.Entry) bool {
	return fs.HasPublishedFSIdentity(entry.Attr.ResourceID, entry.Attr.PublishedFSID)
}

func (f *FS) ReadDir(cancel <-chan struct{}, input *gofuse.ReadIn, out *gofuse.DirEntryList) gofuse.Status {
	dh, ok := f.dirs.get(input.Fh)
	if !ok {
		return gofuse.ENOENT
	}
	ctx, cf := fuseCtx(cancel)
	defer cf()
	if !dh.lockRead(ctx) {
		return gofuse.EINTR
	}
	defer dh.unlockRead()
	dirPath, snapshotOnly, st := f.directoryForRead(ctx, input, dh)
	if st != gofuse.OK {
		return st
	}
	// POSIX readdir yields "." and ".." first: they occupy offsets 1 and 2,
	// real entry i occupies i+3, so the kernel can resume past the synthetic
	// entries without skipping children (v1 offset scheme).
	dots := f.dotDotEntries(dh, dirPath)
	for d := int(input.Offset); d < len(dots); d++ {
		if !out.AddDirEntry(dots[d]) {
			return gofuse.OK
		}
	}
	realStart := int(input.Offset) - len(dots)
	if realStart < 0 {
		realStart = 0
	}
	for i := realStart; i < len(dh.entries); i++ {
		e := &dh.entries[i]
		if !validDirEntryName(e.Name) {
			continue
		}
		dirent := gofuse.DirEntry{Name: e.Name, Mode: modeBitsOf(e.Attr), Off: uint64(i + len(dots) + 1)}
		if snapshotOnly || f.listNameOnly(e) {
			if !out.AddDirEntry(dirent) {
				break
			}
			continue
		}
		_, emitted := f.inodes.emitListingInode(childPathOf(dirPath, e.Name), e, dh.snapshotSeq, false, func(ino uint64) bool {
			dirent.Ino, dirent.Mode = ino, modeBitsOf(e.Attr)
			return out.AddDirEntry(dirent)
		})
		if !emitted {
			break
		}
	}
	return gofuse.OK
}

func (f *FS) ReadDirPlus(cancel <-chan struct{}, input *gofuse.ReadIn, out *gofuse.DirEntryList) gofuse.Status {
	dh, ok := f.dirs.get(input.Fh)
	if !ok {
		return gofuse.ENOENT
	}
	ctx, cf := fuseCtx(cancel)
	defer cf()
	if !dh.lockRead(ctx) {
		return gofuse.EINTR
	}
	defer dh.unlockRead()
	dirPath, snapshotOnly, st := f.directoryForRead(ctx, input, dh)
	if st != gofuse.OK {
		return st
	}
	// READDIRPLUS treats a known inode as a lookup reference the kernel will
	// FORGET later. Emit "." / ".." with FUSE_UNKNOWN_INO and no attributes
	// (go-fuse nodefs behavior, v1): the kernel builds no dentry for them and
	// the directory/parent Nlookup accounting stays correct.
	dots := f.dotDotEntries(dh, dirPath)
	for d := int(input.Offset); d < len(dots); d++ {
		e := dots[d]
		e.Ino = 0 // AddDirLookupEntry maps 0 -> FUSE_UNKNOWN_INO; no lookup ref.
		entryOut := out.AddDirLookupEntry(e)
		if entryOut == nil {
			return gofuse.OK
		}
		entryOut.NodeId = gofuse.FUSE_UNKNOWN_INO
	}
	realStart := int(input.Offset) - len(dots)
	if realStart < 0 {
		realStart = 0
	}
	for i := realStart; i < len(dh.entries); i++ {
		e := &dh.entries[i]
		if !validDirEntryName(e.Name) {
			continue
		}
		dirent := gofuse.DirEntry{Name: e.Name, Mode: modeBitsOf(e.Attr), Off: uint64(i + len(dots) + 1)}
		if snapshotOnly || f.listNameOnly(e) {
			if out.AddDirLookupEntry(dirent) == nil {
				break
			}
			continue
		}
		var eo *gofuse.EntryOut
		ino, emitted := f.inodes.emitListingInode(childPathOf(dirPath, e.Name), e, dh.snapshotSeq, true, func(ino uint64) bool {
			dirent.Ino, dirent.Mode = ino, modeBitsOf(e.Attr)
			eo = out.AddDirLookupEntry(dirent)
			if eo == nil {
				return false
			}
			eo.NodeId = ino
			return true
		})
		if !emitted {
			break
		}
		if ino == 0 {
			continue
		}
		f.fillAttr(e.Attr, ino, &eo.Attr)
		eo.SetAttrTimeout(f.attrTTL)
		eo.SetEntryTimeout(f.entryTTLFor(e.Name))
	}
	return gofuse.OK
}

// dotDotEntries returns the synthetic "." and ".." entries for a directory
// handle. Inodes resolve best-effort: unknown parents serialize as
// FUSE_UNKNOWN_INO, which the kernel accepts without a lookup refcount.
func (f *FS) dotDotEntries(dh *dirHandle, dirPath string) []gofuse.DirEntry {
	dirMode := uint32(syscall.S_IFDIR) | 0o755
	parentIno := uint64(0)
	if parent := parentDirOf(dirPath); parent != dirPath {
		if ino, ok := f.inodes.GetInode(parent); ok {
			parentIno = ino
		}
	} else if ino, ok := f.inodes.GetInode(dirPath); ok {
		parentIno = ino // root is its own parent
	}
	return []gofuse.DirEntry{
		{Name: ".", Ino: dh.ino, Mode: dirMode, Off: 1},
		{Name: "..", Ino: parentIno, Mode: dirMode, Off: 2},
	}
}

// validDirEntryName filters server listing rows the kernel cannot represent
// (v1): empty, dot names, separators, or embedded NULs.
func validDirEntryName(name string) bool {
	return name != "" &&
		name != "." &&
		name != ".." &&
		!strings.ContainsRune(name, '/') &&
		!strings.ContainsRune(name, 0)
}

func (f *FS) ReleaseDir(input *gofuse.ReleaseIn) {
	f.dirs.drop(input.Fh)
	// Mirror FS.Release: a released directory descriptor may be the last
	// live reference to a detached tombstone no FORGET will reap.
	f.inodes.CollectDetached(input.NodeId)
}

func (f *FS) FsyncDir(cancel <-chan struct{}, input *gofuse.FsyncIn) gofuse.Status {
	path, _ := f.inodes.GetPath(input.NodeId)
	ctx, cf := fuseCtx(cancel)
	defer cf()
	start := time.Now()
	_, err := f.dispatchErr(ctx, &fs.Op{Kind: fs.OpFsync, Path: path, Ino: input.NodeId, Fh: input.Fh, Kernel: input, Caller: fs.CallerFrom(input.InHeader)})
	f.recordHandleOp(fs.OpFsync, start, err, 0)
	if err != nil {
		if fs.StatusOf(err) == gofuse.Status(syscall.ENOSYS) {
			return gofuse.OK // fsync on directories is advisory
		}
		return fs.StatusOf(err)
	}
	return gofuse.OK
}

// ---------------------------------------------------------------------------
// Statfs
// ---------------------------------------------------------------------------

func (f *FS) StatFs(cancel <-chan struct{}, input *gofuse.InHeader, out *gofuse.StatfsOut) gofuse.Status {
	// v1 answers statfs from constants: a synthetic 1 TiB volume. Never
	// dispatch — an unhandled op here wedges getfsstat consumers (macOS
	// `mount`) on the kernel side.
	const blockSize = 4096
	const totalBlocks = (1 << 40) / blockSize // 1 TiB
	out.Blocks = totalBlocks
	out.Bfree = totalBlocks - 1
	out.Bavail = totalBlocks - 1
	out.Bsize = blockSize
	out.NameLen = 255
	out.Frsize = blockSize
	return gofuse.OK
}

// Kernel/listing cache TTL defaults, ported from v1 (pkg/fuse/read.go
// defaults and mount.go setDefaults; coding-agent attr handled in mount).
const (
	defaultAttrTTL     = 60 * time.Second
	defaultEntryTTL    = 60 * time.Second
	defaultNegEntryTTL = 1 * time.Second
	defaultDirTTL      = 10 * time.Second
)

func dirEntriesFrom(entries []fs.Entry) []fs.DirEntryInfo {
	out := make([]fs.DirEntryInfo, 0, len(entries))
	for _, e := range entries {
		mode := e.Attr.Mode
		if e.Attr.Kind == fs.KindSymlink {
			mode = uint32(syscall.S_IFLNK) | mode&0o777
		}
		item := fs.DirEntryInfo{
			Name: e.Name, Size: e.Attr.Size, IsDir: e.Attr.IsDir(),
			Mode: mode, HasMode: e.Attr.HasMode || (!fs.HasPublishedFSIdentity(e.Attr.ResourceID, e.Attr.PublishedFSID) && !e.Attr.IsProjectedDirectory()), Nlink: e.Attr.Nlink,
			// The server's mtime/revision/identity ride the row too:
			// dropping them made namespace-cache stats answer zero revs and
			// split hardlink aliases (ResourceID) after a READDIR.
			Mtime:      e.Attr.Mtime,
			Rev:        e.Attr.Rev,
			ResourceID: e.Attr.ResourceID, PublishedFSID: e.Attr.PublishedFSID,
			// Listing rows are remote-observed, never this mount's own
			// mutation.
			LocalMutation: false,
		}
		if e.Attr.HasUID || e.Attr.HasGID {
			item.Uid, item.Gid, item.HasUID, item.HasGID = e.Attr.Uid, e.Attr.Gid, e.Attr.HasUID, e.Attr.HasGID
		} else if e.Attr.HasOwner {
			item.Uid, item.Gid, item.HasUID, item.HasGID = e.Attr.Uid, e.Attr.Gid, true, true
		}
		out = append(out, item)
	}
	return out
}

func modeBitsOf(a fs.Attr) uint32 {
	if a.Mode&syscall.S_IFMT != 0 && a.Mode&syscall.S_IFMT != syscall.S_IFREG {
		return a.Mode // specials carry their own type bits (FIFO/CHR/BLK/SOCK)
	}
	switch a.Kind {
	case fs.KindDir:
		return syscall.S_IFDIR | (a.Mode & 0o7777)
	case fs.KindSymlink:
		return syscall.S_IFLNK | 0o777
	default:
		return syscall.S_IFREG | (a.Mode & 0o7777)
	}
}

func (f *FS) childOf(parentIno uint64, name string) (string, gofuse.Status) {
	// v1 posixNameMax: names longer than 255 bytes are ENAMETOOLONG before
	// any remote round trip (the backend's own long-name behavior is not a
	// contract).
	if len(name) > posixNameMax {
		return "", gofuse.Status(syscall.ENAMETOOLONG)
	}
	// Normalize valid UTF-8 names to NFC (matching drive9-server and
	// pathutil.Canonicalize) across every FUSE operation so NFD spellings from
	// macOS callers address the exact same inode, openIdx, and staging keys as
	// Create/Rename; invalid UTF-8 bytes stay untouched so creation rejects them
	// with EINVAL while Unlink/Rmdir can still clean up legacy local state.
	if utf8.ValidString(name) && !norm.NFC.IsNormalString(name) {
		name = norm.NFC.String(name)
		if len(name) > posixNameMax {
			return "", gofuse.Status(syscall.ENAMETOOLONG)
		}
	}
	parent, ok := f.inodes.GetPath(parentIno)
	if !ok {
		return "", gofuse.ENOENT
	}
	if parent == "/" {
		return "/" + name, gofuse.OK
	}
	return parent + "/" + name, gofuse.OK
}

// canonicalizeNamespaceTarget enforces drive9 path canonicalization rules
// synchronously at namespace creation / destination entrypoints (Create,
// Mkdir, Mknod, Symlink link path, Link destination, Rename destination),
// returning the NFC-normalized mount path so inode and staging keys always use
// canonical spellings and invalid paths fail immediately with EINVAL.
func canonicalizeNamespaceTarget(path string, isDir bool) (string, gofuse.Status) {
	if isDir {
		canon, err := pathutil.CanonicalizeDir(path)
		if err != nil {
			return "", gofuse.Status(syscall.EINVAL)
		}
		if canon != "/" {
			canon = strings.TrimSuffix(canon, "/")
		}
		return canon, gofuse.OK
	}
	canon, err := pathutil.Canonicalize(path)
	if err != nil {
		return "", gofuse.Status(syscall.EINVAL)
	}
	return canon, gofuse.OK
}

func (f *FS) notifyReleaseCompleted() {
	f.mu.Lock()
	if f.releaseWaitCh != nil {
		close(f.releaseWaitCh)
		f.releaseWaitCh = nil
	}
	f.mu.Unlock()
}

func (f *FS) releaseChanged() <-chan struct{} {
	f.mu.Lock()
	if f.releaseWaitCh == nil {
		f.releaseWaitCh = make(chan struct{})
	}
	ch := f.releaseWaitCh
	f.mu.Unlock()
	return ch
}

const deferredUnlinkFlushDispatchGrace = 25 * time.Millisecond

// waitFlushedDeferredUnlinksUnder waits before Rmdir when deferred unlinks
// under dir/ belong to handles with an in-flight FUSE_RELEASE (up to 500ms) or
// within the brief kernel dispatch grace after FUSE_FLUSH (up to 25ms). A
// dup'd descriptor that flushed one reference while another reference stays
// open exits after the short dispatch grace instead of stalling Rmdir.
func (f *FS) waitFlushedDeferredUnlinksUnder(ctx context.Context, dir string) {
	prefix := strings.TrimSuffix(dir, "/") + "/"
	deadline := time.Now().Add(500 * time.Millisecond)
	for {
		f.mu.Lock()
		var inos []uint64
		for path, entry := range f.deferredUnlinks {
			if strings.HasPrefix(path, prefix) && entry.ino != 0 {
				inos = append(inos, entry.ino)
			}
		}
		f.mu.Unlock()
		if len(inos) == 0 {
			return
		}
		now := time.Now()
		hasConfirmedRelease := false
		hasFlushGraceOnly := false
		for _, ino := range inos {
			openHandles := f.openIdx.SnapshotInode(ino)
			if len(openHandles) == 0 {
				hasConfirmedRelease = true
				continue
			}
			allClosingOrFlushed := true
			inodeReleasing := false
			for _, oh := range openHandles {
				if oh.releasing.Load() {
					inodeReleasing = true
					continue
				}
				flushedAt := oh.flushedAtNano.Load()
				if flushedAt != 0 && now.Sub(time.Unix(0, flushedAt)) <= deferredUnlinkFlushDispatchGrace {
					continue
				}
				allClosingOrFlushed = false
				break
			}
			if allClosingOrFlushed {
				if inodeReleasing {
					hasConfirmedRelease = true
				} else {
					hasFlushGraceOnly = true
				}
			}
		}
		if (!hasConfirmedRelease && !hasFlushGraceOnly) || now.After(deadline) || ctx.Err() != nil {
			return
		}
		waitCh := f.releaseChanged()
		timer := time.NewTimer(5 * time.Millisecond)
		select {
		case <-waitCh:
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return
		}
		timer.Stop()
	}
}

// InvalidateAll flushes kernel caches for every inode the facade knows.
// v1 resetMountViewWithInitialSync: every inode gets an attr refresh, but
// ENTRY invalidation is reserved for files — dropping a directory's dentry
// kills the cwd of any process inside it (getcwd ENOENT).
func (f *FS) InvalidateAll() {
	s := f.currentServer()
	if s == nil {
		return
	}
	f.invalidateAllWithNotifier(s)
}

func (f *FS) invalidateAllWithNotifier(s viewCacheNotifier) {
	entries := f.inodes.Snapshot()
	type target struct {
		ino       uint64
		parentIno uint64
		name      string
	}
	targets := make([]target, 0, len(entries))
	for _, entry := range entries {
		if entry.Path == "/" {
			continue
		}
		t := target{ino: entry.Ino}
		if !entry.IsDir {
			if parentIno, ok := f.inodes.GetInode(parentDir(entry.Path)); ok {
				t.parentIno, t.name = parentIno, pathutil.BaseName(entry.Path)
			}
		}
		targets = append(targets, t)
	}
	f.notifications.run(func() {
		for _, t := range targets {
			_ = s.InodeNotify(t.ino, -1, 0)
			_ = s.InodeNotify(t.ino, 0, 0)
			if t.name != "" {
				_ = s.EntryNotify(t.parentIno, t.name)
			}
		}
	})
}

func fuseCtx(cancel <-chan struct{}) (context.Context, context.CancelFunc) {
	ctx, cf := context.WithCancel(context.Background())
	if cancel == nil {
		return ctx, cf
	}
	go func() {
		select {
		case <-cancel:
			cf()
		case <-ctx.Done():
		}
	}()
	return ctx, cf
}

func (f *FS) dispatch(ctx context.Context, op *fs.Op) (fs.Result, gofuse.Status) {
	start := time.Now()
	res, err := f.dispatchErr(ctx, op)
	st := gofuse.OK
	if err != nil {
		st = fs.StatusOf(err)
	}
	f.recordFuseOp(op.Kind.String(), st, time.Since(start), opBytes(op, res))
	return res, st
}

// recordFuseOp feeds the perf counters (v1 perfRecordFuse); facade-only ops
// (directory walks) call it directly with their v1 counter names.
func (f *FS) recordFuseOp(name string, st gofuse.Status, dur time.Duration, bytes uint64) {
	if f.perf != nil {
		f.perf.RecordFuseOpByName(name, st, dur, bytes)
	}
}

// recordHandleOp times one handle fast-path call with the same counter the
// chain dispatch of that op kind would feed: the fast path bypasses dispatch,
// so a mounted buffered read/write/flush/fsync/release used to leave the FUSE
// counters empty (remote rows only).
func (f *FS) recordHandleOp(kind fs.OpKind, start time.Time, err error, bytes uint64) {
	st := gofuse.OK
	if err != nil {
		st = fs.StatusOf(err)
	}
	f.recordFuseOp(kind.String(), st, time.Since(start), bytes)
}

// recordRemoteOp feeds the remote-op perf counters (v1 perfRecordRemote):
// extensions report their HTTP families through the recorder hook.
func (f *FS) recordRemoteOp(name string, err error, dur time.Duration, bytes uint64) {
	if f.perf != nil {
		f.perf.RecordRemoteOpByName(name, err, dur, bytes)
	}
}

// recordCacheHit feeds the read-tier hit/miss counters (v1
// readCacheHit/DirCache).
func (f *FS) recordCacheHit(kind string, hit bool) {
	if f.perf != nil {
		f.perf.RecordCacheHit(kind, hit)
	}
}

func opBytes(op *fs.Op, res fs.Result) uint64 {
	switch op.Kind {
	case fs.OpWrite:
		return uint64(len(op.Data))
	case fs.OpRead:
		return uint64(len(res.Data))
	}
	return 0
}

func (f *FS) dispatchErr(ctx context.Context, op *fs.Op) (fs.Result, error) {
	if f.layerFenced() && op.MutatesFile() {
		return fs.Result{}, ErrLayerLeaseSelfFenced
	}
	if op.MutatesFile() && f.publishedWritesBlocked() {
		return fs.Result{}, syscall.EROFS
	}
	chain := f.chain
	if f.bindingChain != nil {
		// A missing handle on a detached inode has no workspace path to settle.
		if op.Path == "" && (op.Kind == fs.OpFlush || op.Kind == fs.OpFsync || op.Kind == fs.OpRelease) {
			return fs.Result{}, nil
		}
		// After unbind the old handle's path may name a different workspace file.
		if op.Kind == fs.OpLseek {
			if _, pinned := f.openHandle(op.Fh).(*publishedFileHandle); pinned {
				return fs.Result{}, fs.ErrUnsupported
			}
		}
		source, _, ancestor := f.bindingScope(op.Path)
		target, _, targetAncestor := f.bindingScope(op.Path2)
		switch op.Kind {
		case fs.OpGetXattr, fs.OpListXattr, fs.OpSetXattr, fs.OpRemoveXattr:
			if source.client != nil || ancestor && f.projectedBindingAncestor(op.Ino) {
				overlay, err := f.bindingOverlayLookup(ctx, op.Path, op.Caller)
				if err != nil {
					return fs.Result{}, err
				}
				if !overlay.OverlayClaimed {
					switch op.Kind {
					case fs.OpGetXattr:
						return fs.Result{}, fs.StatusErrorOf(gofuse.ENOATTR)
					case fs.OpListXattr:
						return fs.Result{}, nil
					default:
						return fs.Result{}, syscall.EROFS
					}
				}
			}
		default:
			if source.client != nil && op.Kind != fs.OpCopyFileRange || target.client != nil || (ancestor || targetAncestor) &&
				(op.Kind == fs.OpUnlink || op.Kind == fs.OpRmdir || op.Kind == fs.OpRename || op.Kind == fs.OpLink) {
				chain = f.bindingChain
			}
		}
	}
	result, err := chain.Dispatch(ctx, op)
	f.noteWriteError(err)
	if err == nil && f.layerFenced() && op.MutatesFile() {
		fs.ReleaseRejectedOpen(ctx, result.Handle)
		return fs.Result{}, ErrLayerLeaseSelfFenced
	}
	return result, err
}

// ArmBypass flags an inode for a short DIRECT_IO window on its next open
// (v1 armKernelCacheBypass).
func (f *FS) ArmBypass(path string, rev, size int64, reason string) {
	if ino, ok := f.inodes.GetInode(path); ok {
		f.bypass.arm(ino, path, rev, size, reason)
	}
}

// OwnerOf resolves a path's ownership from the local inode table (v1's
// chown authority): the sticky-bit rename comparison and class checks test
// against it, not a chain stat that may race listing invalidation or
// backend replica lag.
func (f *FS) OwnerOf(path string) (uid, gid uint32, hasUID, hasGID bool) {
	ino, ok := f.inodes.GetInode(path)
	if !ok {
		return 0, 0, false, false
	}
	e, ok := f.inodes.GetEntry(ino)
	if !ok {
		return 0, 0, false, false
	}
	return e.Uid, e.Gid, e.HasUID, e.HasGID
}

// InvalidateEntry drops the kernel's cached dentry for parent/name.
func (f *FS) InvalidateEntry(parentIno uint64, name string) {
	if f.onInvalidateEntry != nil {
		f.onInvalidateEntry(parentIno, name)
	}
	if s := f.currentServer(); s != nil {
		f.notifications.run(func() {
			_ = s.EntryNotify(parentIno, name)
		})
	}
}

func (f *FS) recordUnicodeSpelling(parentIno uint64, rawName, canonChild string) {
	canonName := pathpkg.Base(canonChild)
	if parentIno == 0 || rawName == "" || canonName == "" || canonName == "/" || canonName == "." || rawName == canonName {
		return
	}
	childIno, _ := f.inodes.GetInode(canonChild)
	key := unicodeSpellingKey{parentIno: parentIno, canonName: canonName}
	f.unicodeSpellingsMu.Lock()
	if f.unicodeSpellings == nil {
		f.unicodeSpellings = make(map[unicodeSpellingKey]map[string]uint64)
	}
	set := f.unicodeSpellings[key]
	if set == nil {
		set = make(map[string]uint64)
		f.unicodeSpellings[key] = set
	}
	set[rawName] = childIno
	f.unicodeSpellingsMu.Unlock()
}

func (f *FS) clearUnicodeSpellingsUnderDir(dirIno uint64) {
	if dirIno == 0 {
		return
	}
	f.unicodeSpellingsMu.Lock()
	for k := range f.unicodeSpellings {
		if k.parentIno == dirIno {
			delete(f.unicodeSpellings, k)
		}
	}
	f.unicodeSpellingsMu.Unlock()
}

func (f *FS) clearUnicodeSpellingsForSubtree(dirPath string) {
	for _, dirIno := range f.inodes.DirInodesUnderPrefix(dirPath) {
		f.clearUnicodeSpellingsUnderDir(dirIno)
	}
}

// reclaimForgottenUnicodeSpellings drops recorded non-canonical spellings once
// the kernel drops its last lookup reference to entry: with Nlookup == 0 no
// positive dentry for this inode remains in the kernel dcache under any
// spelling, so keeping the map entry would accumulate across the mount's life.
func (f *FS) reclaimForgottenUnicodeSpellings(entry *InodeEntry) {
	if entry == nil {
		return
	}
	if entry.IsDir && (entry.Unlinked || entry.Path == "" || len(entry.Paths) == 0) {
		f.unicodeSpellingsMu.Lock()
		if f.inodes.LookupCount(entry.Ino) == 0 {
			for k := range f.unicodeSpellings {
				if k.parentIno == entry.Ino {
					delete(f.unicodeSpellings, k)
				}
			}
		}
		f.unicodeSpellingsMu.Unlock()
	}
	reclaimPath := func(p string) {
		if p == "" || p == "/" {
			return
		}
		parentPath := parentDirOf(p)
		var parentIno uint64
		if parentPath == "/" {
			parentIno = 1
		} else if pino, ok := f.inodes.GetInode(parentPath); ok {
			parentIno = pino
		}
		if parentIno == 0 {
			return
		}
		key := unicodeSpellingKey{parentIno: parentIno, canonName: pathpkg.Base(p)}
		f.unicodeSpellingsMu.Lock()
		if f.inodes.LookupCount(entry.Ino) == 0 {
			if set := f.unicodeSpellings[key]; set != nil {
				for raw, ownerIno := range set {
					if ownerIno == entry.Ino {
						delete(set, raw)
					}
				}
				if len(set) == 0 {
					delete(f.unicodeSpellings, key)
				}
			}
		}
		f.unicodeSpellingsMu.Unlock()
	}
	reclaimPath(entry.Path)
	for p := range entry.Paths {
		if p != entry.Path {
			reclaimPath(p)
		}
	}
}

// invalidateAlternateUnicodeSpellings drops cached kernel dentries for NFC,
// NFD, and any previously recorded mixed Unicode spellings of an entry under
// parentIno when they differ from rawName so an earlier Lookup/Create/Symlink/
// Link/Mknod/Mkdir/Rename cannot stay positively cached (including across
// ancestor directory renames, since parentIno stays stable).
func (f *FS) invalidateAlternateUnicodeSpellings(parentIno uint64, rawName, canonChild string) {
	canonName := pathpkg.Base(canonChild)
	if parentIno == 0 || canonName == "" || canonName == "/" || canonName == "." {
		return
	}
	notified := map[string]struct{}{rawName: {}}
	notify := func(sp string) {
		if sp == "" {
			return
		}
		if _, dup := notified[sp]; dup {
			return
		}
		notified[sp] = struct{}{}
		f.InvalidateEntry(parentIno, sp)
	}
	key := unicodeSpellingKey{parentIno: parentIno, canonName: canonName}
	f.unicodeSpellingsMu.Lock()
	recorded := f.unicodeSpellings[key]
	delete(f.unicodeSpellings, key)
	f.unicodeSpellingsMu.Unlock()

	notify(canonName)
	if utf8.ValidString(canonName) {
		notify(norm.NFD.String(canonName))
	}
	for sp := range recorded {
		notify(sp)
	}
}

// InvalidateAttr drops the kernel's cached attributes for ino without
// evicting its page cache.
func (f *FS) InvalidateAttr(ino uint64) {
	if s := f.currentServer(); s != nil {
		f.notifications.run(func() {
			_ = s.InodeNotify(ino, -1, 0)
		})
	}
}

// InvalidateContent drops the kernel's cached attributes and data for ino.
func (f *FS) InvalidateContent(ino uint64, size uint64) {
	if s := f.currentServer(); s != nil {
		f.notifications.run(func() {
			_ = s.InodeNotify(ino, -1, 0) // attributes only (empty range)
			_ = s.InodeNotify(ino, 0, int64(size))
		})
	}
}

// InvalidateRange drops the kernel's cached data for [off, off+length) of
// ino, leaving its attributes and the rest of its pages alone.
func (f *FS) InvalidateRange(ino uint64, off, length int64) {
	if length <= 0 {
		return
	}
	if s := f.currentServer(); s != nil {
		f.notifications.run(func() {
			_ = s.InodeNotify(ino, off, length)
		})
	}
}

func (f *FS) currentServer() *gofuse.Server {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.server
}

func (f *FS) mountPoint() string    { return f.mountPt }
func (f *FS) remoteRootTag() string { return f.rootTag }
func (f *FS) serverTag() string     { return f.srvTag }

// PerfSnapshotJSON exposes the perf snapshot for the continuous recorder.
func (f *FS) PerfSnapshotJSON() ([]byte, bool) {
	if f.perf == nil {
		return nil, false
	}
	return f.perf.SnapshotJSON()
}

// HandleCount reports live file handles (queue stats probe).
func (f *FS) HandleCount() int { return f.handles.len() }

// InodeOf returns the FUSE inode currently owning path.
func (f *FS) InodeOf(path string) (uint64, bool) { return f.inodes.GetInode(path) }

// EnsureInodeForTest registers a live inode with a size (writer view).
func (f *FS) EnsureInodeForTest(path string, isDir bool, size int64, mtime time.Time) uint64 {
	return f.inodes.EnsureInode(path, isDir, size, mtime)
}

// LiveInodeSizeForTest reports the live inode-table size of a path.
func (f *FS) LiveInodeSizeForTest(path string) int64 {
	ino, ok := f.inodes.GetInode(path)
	if !ok {
		return 0
	}
	entry, ok := f.inodes.GetEntry(ino)
	if !ok {
		return 0
	}
	return entry.Size
}

// DirCount reports live directory handles (queue stats probe).
func (f *FS) DirCount() int { return f.dirs.len() }
