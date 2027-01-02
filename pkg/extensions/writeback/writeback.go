// Package writeback is the write-plane extension. The write buffer
// (writebuffer.WriteBuffer) and the staging ledger (staging.ShadowStore /
// staging.PendingIndex / staging.Journal) back its handles, and the commit
// queue drains them. It implements the three durability policies around a
// buffered handle — write-sync commits on every Write, close-sync commits
// on Flush/Release, and writeback defers commits to the queue's own
// scheduling, bounded by flush debounce and drain.
package writeback

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unicode/utf8"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/text/unicode/norm"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fs"
	flushdebounce "github.com/mem9-ai/drive9/pkg/fusecomp/debounce"
	"github.com/mem9-ai/drive9/pkg/fusecomp/httperr"
	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
	"github.com/mem9-ai/drive9/pkg/fusecomp/writebuffer"
	"github.com/mem9-ai/drive9/pkg/pathfilter"
	"github.com/mem9-ai/drive9/pkg/pathutil"
)

const (
	// PolicyWriteBack buffers writes and commits asynchronously (staged
	// now, async queue pending).
	PolicyWriteBack Policy = iota
	// PolicyCloseSync commits the buffer when the handle closes.
	PolicyCloseSync
	// PolicyWriteSync commits on every Write before returning.
	PolicyWriteSync
)

const (
	commitRetries        = 3
	bufferedMaxTotal     = 10 << 30 // streamingWriteMaxSize, ported default
	writeBackThresholdIO = 0        // buffer every writable handle
	// commitInlineStreamThreshold is v1's writeBackThreshold: images at or
	// above it never materialize whole (Bytes()/LoadMissingParts) — a sparse
	// 2GiB pwrite (open/25) would OOM small hosts. They stream chunk-by-chunk
	// through a part-loading reader instead, committing inline.
	commitInlineStreamThreshold = 10 << 20
	// defaultUploadConcurrency ports the uploader worker count.
	defaultUploadConcurrency = 16
)

var errWriteCacheBypass = errors.New("writeback: image requires queue or streaming staging")

// Policy selects when a buffered handle commits.
type Policy int

// Options configures the extension.
type Options struct {
	Policy     Policy
	Client     *client.Client
	RemoteRoot string
	Events     *fs.EventBus
	// staging.Staging wires the async commit queue (writeback policy): staged
	// bytes and metadata land in the ledger and workers commit them.
	Staging *staging.Staging
	// FlushDebounce coalesces rapid flushes of one path under the
	// writeback policy (FlushDebounce; 0 disables, <0 = 2s default).
	FlushDebounce time.Duration
	// PreloadLimit caps how much existing content is preloaded into the
	// write buffer at open; larger files open unbuffered. Zero uses the
	// ported writebuffer.MaxPreloadSize.
	PreloadLimit int64

	// UploadConcurrency bounds the commit queue's workers (default 16).
	UploadConcurrency int
	// CommitQueueMaxPending bounds queued entries (default 500; 0 =
	// ported default).
	CommitQueueMaxPending int
	// Batch window knobs (WriteBackBatch*): rapid small commits merge
	// into one upload. Zero leaves batching off.
	BatchWindow   time.Duration
	BatchMaxFiles int
	BatchMaxBytes int64

	// RemoteCommitWaitTimeout bounds metadata-op waits for a path's pending
	// commit (v1 lockWritableRemoteCommitPath budget): 0 uses the 5s
	// default, negative disables the timeout for cancelable callers.
	RemoteCommitWaitTimeout time.Duration

	// InterruptibleCommits keeps commit contexts bound to the FUSE cancel
	// channel (--legacy-interruptible-mutations; default off — commits
	// detach so a kernel interrupt cannot cancel a server-side write that
	// already applied).
	InterruptibleCommits bool

	// ExtentMinSize is the extent promotion threshold in bytes: staged
	// images at or above it route to the commit queue (whose extent branch
	// promotes them to the extent plane) instead of the small-file
	// writeback cache track. 0 disables.
	ExtentMinSize int64
	// ExtentPatterns are explicit path globs (--extent / the profile
	// [extent] section). When set, the layout is pattern-owned on this
	// plane: a staged image promotes only when its path matches, whatever
	// its size; non-matching images stay classic (create-time
	// stickiness). Empty means hybrid promotion at ExtentMinSize.
	ExtentPatterns []string
	// ExtentThreshold is the size cutoff used WITH patterns (matched
	// paths promote at or above it; 0 with patterns means every match).
	ExtentThreshold int64
	// ExtentTakeover arms the extent content-layout commit branch: fresh
	// large files are created through extent sequential sessions and
	// existing extent files commit incrementally through PATCH dirty
	// blocks (one layout-probing stat per commit). Classic targets keep
	// the multipart path. The mount wires this together with the extent
	// extension; zero keeps the classic routing only.
	ExtentTakeover bool
	// ExtentOpener hands out a live extent-plane handle for a path that a
	// promotion JUST moved to extent layout. Without it an open descriptor
	// keeps writing through this plane forever: the remote is extent, but
	// the handle never learns, so every fsync re-uploads the whole image.
	// nil keeps the pre-migration behaviour (classic handle, whole-image
	// commits).
	ExtentOpener ExtentOpener

	// SyncMode selects fsync durability: "strict" (default) waits the
	// remote commit; "interactive" (RTT > 10ms mounts) serves fsync
	// from the local staging ledger — stage + async enqueue, no queue wait.
	SyncMode string

	// LazyStaging ports v1 --writeback-lazy-staging (issue #964): close
	// stages into the page cache and the background syncer bounds the
	// power-loss window, instead of fsyncing the shadow and every WAL
	// frame at each staging boundary. SyncWindow (v1
	// --writeback-sync-window) bounds that syncer's interval; 0 disables
	// the syncer entirely.
	LazyStaging bool
	SyncWindow  time.Duration
	// Exclusive enables single-mount sole-writer mode: all directories and
	// *.lock files may use local O_CREAT|O_EXCL arbitration + PendingNew, and
	// non-truncating O_CREAT skips redundant remote re-probing after a local
	// DirCache ENOENT.
	Exclusive bool

	// WriteCacheDir arms the small-file writeback track: flushes stage
	// .dat/.meta images on disk and a 16-worker WriteBackUploader lands
	// them asynchronously.
	WriteCacheDir       string
	WriteCacheSizeMB    int64
	WriteCacheFreeRatio float64
	// WriteCache injects an existing cache instance (tests); it wins over
	// WriteCacheDir.
	WriteCache *staging.WriteBackCache
}

// ExtentOpener hands out an extent-plane handle for a path whose remote
// layout was just promoted. Implemented by the extent plane's Handler.
//
// expectRevision is the revision the promotion produced: the opener must
// refuse (ok=false) when the name now holds a different revision, because a
// replacement landing in between is a DIFFERENT object and migrating a live
// descriptor onto it would adopt its bytes.
type ExtentOpener interface {
	OpenExisting(ctx context.Context, path string, flags uint32, expectResourceID string, expectRevision int64, c fs.Caller) (fs.Handle, bool, error)
	TryClaimExistingOpen(ctx context.Context, op *fs.Op) (fs.Result, bool, error)
}

func (w *Writeback) tryClaimExtentOpen(ctx context.Context, op *fs.Op) (fs.Result, bool, error) {
	if w == nil || w.opts.ExtentOpener == nil {
		return fs.Result{}, false, nil
	}
	return w.opts.ExtentOpener.TryClaimExistingOpen(ctx, op)
}

// Writeback is the fs.Handler middleware installing buffered handles.
type Writeback struct {
	// rolledBack fences every inline commit after a layer rollback.
	rolledBack atomic.Bool
	opts       Options
	// migrationLogged/migrationLogMu rate-limit the migration-refusal line
	// to one per path per minute.
	migrationLogged          map[string]time.Time
	migrationLogMu           sync.Mutex
	testBeforeAdoptModeFlush func()
	// extentGlobs/extentMatchCutoff are the compiled pattern-owned
	// promotion rules (see Options.ExtentPatterns).
	extentGlobs       []globMatcher
	extentMatchCutoff int64
	// interactive mirrors SyncMode == "interactive".
	interactive bool
	debounce    *flushdebounce.FlushDebouncer
	root        string
	preload     int64
	commitLocks stripedLocks
	queue       *CommitQueue
	// bypass arms kernel-cache DIRECT_IO windows after truncate-first
	// commits (attached by the facade).
	bypass fs.CacheBypassArmer
	// survivorOf resolves a surviving hardlink alias for unlink-survivor
	// (attached by the facade; nil disables).
	survivorOf func(path string) (string, bool)
	// inodes is the facade's identity table (alias-truncate sync; optional).
	inodes fs.InodeTable
	// namespace is the facade's directory-listing cache (attached via
	// SetNamespaceCache); used to recognize session-created directories for
	// local O_CREAT|O_EXCL deferral.
	namespace fs.DirListingCache
	// classicObsMu guards classicEpochFn and classicLandedObserver, which notify
	// the extent plane when a non-extent (classic) commit lands at an observation
	// epoch captured before the upload RPC so delayed callbacks are fenced
	// against intervening invalidations.
	classicObsMu          sync.RWMutex
	classicEpochFn        func() uint64
	classicLandedObserver func(path string, rev int64, resourceID string, epoch uint64)
	// classicTargetChecker optionally verifies whether path at rev is known
	// to use classic (non-extent) layout for exclusive rename coalescing.
	classicTargetChecker func(path string, rev int64) bool
	// asyncNS executes asynchronous Chmod in all PolicyWriteBack mounts and
	// exclusive-mode namespace mutations (Mkdir/Unlink/Rmdir) with causal
	// ordering; nil unless PolicyWriteBack && Client != nil.
	asyncNS          *asyncNamespaceQueue
	chmodInFlight    sync.Map // path -> chan struct{}, only while an explicit chmod owns the path
	modeBindings     sync.Map // path -> chan struct{}, while binding a stage across co-open handles
	stagingMoves     sync.Map // completion channel -> [source, destination] during local rename
	chmodForbidden   atomic.Bool
	chmodRevertGen   atomic.Uint64
	authResetPending atomic.Bool
	// promotedMu/promotedAt tracks paths recently promoted to extent layout so
	// an open racing between extent.Do and writeback.Do still re-checks extent.
	promotedMu sync.Mutex
	promotedAt map[string]time.Time
	// budget is the process-wide memory budget the per-handle write buffers
	// charge (nil disables the charge).
	budget *membudget.Budget

	// wbCache/uploader form the small-file writeback track (.dat/.meta
	// disk cache + 16-worker uploader), active when WriteCacheDir is set.
	wbCache         *staging.WriteBackCache
	wbCacheMaxBytes int64
	uploader        *WriteBackUploader
	// pathLocks serializes queue callbacks against same-path staging.
	pathLocks stripedLocks
	// live maps path → *bufferingHandle for open writers (Setattr deferral
	// looks the current writer up by path).
	live sync.Map
	// liveSet tracks every open bufferingHandle so unlink/rename can walk
	// them; keeps this per-handle on FileHandle.
	liveSet sync.Map
	// liveByPath indexes open handles by path so create/release do not scan
	// the whole liveSet (100k-file unzip made each close O(open handles)).
	liveByPath map[string]map[*bufferingHandle]struct{}
	// liveByObj indexes open handles sharing a creation-lineage objGen (under
	// regMu) so co-open sibling write propagation and O_TRUNC sweeps bind to
	// object identity across landings and renames.
	liveByObj    map[uint64]map[*bufferingHandle]struct{}
	nextObjGen   atomic.Uint64
	objLandedMu  sync.Mutex
	objLandedSeq map[uint64]uint64
	// landedMu/landed is the recently-landed table (landedAt).
	landedMu         sync.Mutex
	landed           map[string]landedInfo
	landedBytes      int64
	landedClearEpoch atomic.Uint64
	// mutEpoch orders handle mutations mount-wide (v1 fs.dirtySeq): the
	// sibling-visibility tiers pick an inode's newest uncommitted image by
	// it, no matter which fd produced the image.
	mutEpoch      atomic.Uint64
	unlinkWatchMu sync.Mutex
	unlinkWatch   map[string]*unlinkPathWatch
	// regMu serializes the handle-registry protocol (release vs rename
	// retarget vs survivor promotion), mirroring the layer registry.
	regMu sync.Mutex
	// perfShim forwards the queue/uploader remote-op observations to the
	// facade's perf counters (v1 perfRecordRemote).
	perfShim *fusePerfCounters
	// unlinkedMu/unlinkedShadow track per-path unlink snapshots staged into
	// the shadow for anonymous clean fds (v1
	// snapshotUnlinkedRemoteToShadow). unlinkClaimMu linearizes Pass 1 batch
	// claiming in markUnlinkedSnapshot so overlapping scans form a strict DAG
	// without cyclic waits.
	unlinkClaimMu     sync.Mutex
	unlinkSnapTimeout time.Duration // 0 uses defaultUnlinkSnapTimeout
	unlinkedMu        sync.Mutex
	unlinkedShadow    map[string]struct{}
	// unlinkedShadowGen is the CONTENT generation the snapshot captured:
	// `RemoveIfGeneration` compares write generations, so the drop must use
	// this value (not the pin token).
	unlinkedShadowGen map[string]staging.ContentGen
	// unlinkedShadowPin is the shadow LIFECYCLE token returned by
	// Shadow.Pin (pinned once per path; every snapshot shares it).
	unlinkedShadowPin map[string]staging.PinGen
	// lazy mirrors Options.LazyStaging; syncerCancel stops the background
	// WAL syncer that bounds the lazy staging power-loss window.
	// unverified is set while the change-event stream has lost continuity
	// (EventUnverified, cleared by EventVerified — a checkout is NOT
	// verification): same-origin watermarks prove nothing then, so the
	// landed table is dropped at the break and watermark adoption stays
	// suspended until the stream re-verifies.
	unverified atomic.Bool
	// recoveryCacheGens snapshots the write-cache generations present at
	// recovery start. The queue's recovery may land a ledger-owned path
	// whose older .dat/.meta pair survived a crash (published after the
	// ledger put, before the enqueue's cache removal); retiring that pair
	// at the queue's success is generation-safe against exactly this
	// snapshot — a flush staged after it carries a newer generation and
	// survives.
	recoveryCacheGens map[string]uint64
	lazy              bool
	syncerCancel      context.CancelFunc
	// commitSeeder caches the just-committed image (readCache.Put at
	// commit settle) so reads racing backend replica lag see this mount's
	// own writes; nil disables seeding.
	commitSeeder  func(path string, data []byte, rev int64)
	pendingSeeder func(path string, data []byte)
	// commitSeedMax bounds the image a settle may hand the read cache (its
	// admission limit): reading a multi-GiB spill into memory only to have
	// the cache reject it would defeat the bounded-memory commit path.
	commitSeedMax int64
	// baseReader serves a write-side base preload from the read cache (
	// preloaded through the read-cache path): a just-committed image answers
	// locally instead of racing backend replica lag with a remote GET.
	baseReader func(path string) ([]byte, bool)
	// coOpenLocks serializes non-append Write + sibling propagation and
	// open(O_TRUNC) sibling rebases across co-open handles sharing an unlanded
	// creation so concurrent sibling writes and truncations linearize cleanly.
	coOpenLocks stripedLocks
	// testGateHook notifies deterministic unit tests when a goroutine reaches a
	// synchronization gate (nil in production).
	testGateHook atomic.Pointer[func(string)]
}

func (w *Writeback) notifyTestGate(gate string) {
	if w == nil {
		return
	}
	if fn := w.testGateHook.Load(); fn != nil && *fn != nil {
		(*fn)(gate)
	}
}

type stripedLocks struct {
	mu sync.Mutex
	m  map[string]pathLock
}

type unlinkPathWatch struct {
	refs int
	seq  uint64
}

func (w *Writeback) acquireUnlinkWatch(path string) *unlinkPathWatch {
	if w == nil || path == "" {
		return nil
	}
	w.unlinkWatchMu.Lock()
	defer w.unlinkWatchMu.Unlock()
	if w.unlinkWatch == nil {
		w.unlinkWatch = make(map[string]*unlinkPathWatch)
	}
	entry, ok := w.unlinkWatch[path]
	if !ok {
		entry = &unlinkPathWatch{}
		w.unlinkWatch[path] = entry
	}
	entry.refs++
	return entry
}

func (w *Writeback) releaseUnlinkWatch(path string, entry *unlinkPathWatch) {
	if w == nil || entry == nil || path == "" {
		return
	}
	w.unlinkWatchMu.Lock()
	defer w.unlinkWatchMu.Unlock()
	cur, ok := w.unlinkWatch[path]
	if !ok || cur != entry {
		return
	}
	cur.refs--
	if cur.refs <= 0 {
		delete(w.unlinkWatch, path)
	}
}

func (w *Writeback) bumpUnlinkWatchSeq(path string) {
	if w == nil || path == "" {
		return
	}
	w.unlinkWatchMu.Lock()
	if entry, ok := w.unlinkWatch[path]; ok && entry != nil {
		entry.seq++
	}
	w.unlinkWatchMu.Unlock()
}

func (w *Writeback) currentUnlinkWatchSeq(path string) uint64 {
	if w == nil || path == "" {
		return 0
	}
	w.unlinkWatchMu.Lock()
	defer w.unlinkWatchMu.Unlock()
	if entry, ok := w.unlinkWatch[path]; ok && entry != nil {
		return entry.seq
	}
	return 0
}

// bufferingHandle accumulates writes in a writebuffer.WriteBuffer (read-your-writes
// without round trips) and commits whole images per policy. New files are
// created lazily: the remote sees nothing until the commit boundary, and
// reads of never-written regions return zeros, matching the terminal.
// pendingGenSource identifies which staging track issued a generation
// number. The write-back cache and the commit-queue pending index use
// independent counters, so a bare uint64 comparison can match a generation
// from the other track.
type pendingGenSource uint8

const (
	pendingGenNone pendingGenSource = iota
	pendingGenCache
	pendingGenQueue
)

type stagedImageID struct {
	source pendingGenSource
	gen    uint64
}

// mergeCacheAncestorGens returns a newest-first, deduplicated ancestor list.
// The list must not have a fixed count cap: an outstanding upload can remain
// in flight across an unbounded number of later stages, and evicting its
// generation would lose the acknowledgement's CAS lineage.
func mergeCacheAncestorGens(base []uint64, add ...uint64) []uint64 {
	out := make([]uint64, 0, len(base)+len(add))
	seen := make(map[uint64]struct{}, len(base)+len(add))
	for _, gen := range append(append([]uint64(nil), add...), base...) {
		if gen == 0 {
			continue
		}
		if _, ok := seen[gen]; ok {
			continue
		}
		seen[gen] = struct{}{}
		out = append(out, gen)
	}
	return out
}

func cacheGenInList(list []uint64, gen uint64) bool {
	if gen == 0 {
		return false
	}
	for _, g := range list {
		if g == gen {
			return true
		}
	}
	return false
}

func removeCacheAncestorGen(list []uint64, gen uint64) []uint64 {
	if gen == 0 {
		return list
	}
	out := list[:0]
	for _, g := range list {
		if g != gen {
			out = append(out, g)
		}
	}
	return out
}

// inlineCreate keeps the original creation permissions and the server's
// reservation across failures of the legacy chmod or conditional upload.
type inlineCreate struct {
	mode      uint32
	seq       uint64
	createID  string
	created   client.CreateFileResult
	rebased   bool
	sentSize  int64
	sentSum   [sha256.Size]byte
	sentValid bool
}

func (c *inlineCreate) ownsReservation() bool {
	return c != nil && (c.createID != "" || c.rebased)
}

type bufferingHandle struct {
	w    *Writeback
	path string
	// The inode returned by open/create. Revisions can repeat after replacement.
	resourceID string
	// baseLoaded marks a buffer that published a real base (or the lazy
	// seed): a provisional buffer whose preload failed is discarded so a
	// retried write re-initializes instead of committing a replacement
	// with only the retry's bytes.
	baseLoaded bool
	// appendSnapshot marks a handle participating in append composition
	// (v1 fh.appendSnapshot): its buffer adopted a sibling's records, so
	// later writes and staging boundaries must keep composing onto the
	// file's newest image (#1023).
	appendSnapshot bool
	// landedEpoch captures w.landedClearEpoch at open/rebase so exclusive-mode
	// append fences know whether w.landed still holds every local landing
	// since this descriptor opened.
	landedEpoch uint64
	// wgen fences flush completion against mutations acknowledged while
	// an upload was in flight (Drain flushes without the per-FH write
	// lock): a completion from an older buffer must not clear the newer
	// write's dirty flag.
	wgen uint64
	// isNew marks O_CREAT claims that have not reached the remote yet.
	isNew bool
	// reopenedNoCreat marks a handle opened without O_CREAT against a
	// still-unlanded local creation. Unlike the original O_CREAT handle it
	// does not owe an empty-file publication if closed without mutations.
	reopenedNoCreat bool
	// objGen identifies the file object incarnation for co-open handles born
	// from a local creation (survives isNew->false landings and renames).
	objGen uint64
	// linkedReadCount / linkedReadsIdle / unlinkSnap fence linked Read tiers
	// against unlink/rename-over under h.mu alone (no multi-handle lock order).
	linkedReadCount int32
	linkedReadsIdle chan struct{}
	unlinkSnap      *unlinkSnapState
	unlinkOwner     *unlinkSnapState
	pendingRetarget string
	// fencedSnap marks a read-only handle created by openFencedReader holding a
	// private snapshot of a fenced writer's uncommitted bytes.
	fencedSnap bool
	// delegatedDirty marks a handle whose dirty buffer was discarded on a
	// sibling propagation budget error because a co-open writer's buffer already
	// holds a superset of its acknowledged bytes; Flush/Sync/Release flushes
	// remaining dirty siblings of objGen instead of publishing stale bytes.
	delegatedDirty bool
	// hasMinTrunc and minTruncSize record the lowest ftruncate watermark
	// since the last shadow spill on this handle so shrink-then-regrow clears
	// stale shadow ranges before extending sparsely.
	hasMinTrunc  bool
	minTruncSize int64
	// pendingShadowGen pins the pending shadow generation for a read-only
	// re-open whose image is too large to capture: commit cleanup retires
	// (but keeps readable) the pinned generation, so the still-open fd keeps
	// serving its own image after the upload lands.
	pendingShadowGen staging.PinGen
	// pendingImage is an immutable captured pending image: reads of a
	// pending-overlay handle serve exactly these bytes.
	pendingImage []byte
	// supersededPendingGen is the pending-index generation this handle's
	// content provably INCLUDES: the generation this handle's own queue
	// staging published (stageAndEnqueueOpt) or the pending image a re-open
	// materialized. Only this generation — never whatever happens to be
	// registered at the path when a write-cache image is stamped — may be
	// claimed as superseded by a landing, so a foreign writer's conflict
	// marker cannot be retired by an image that never contained its bytes.
	supersededPendingGen uint64
	// supersededPendingPutGen keeps the composed pending entry's immutable
	// PutGeneration across UpdateMode/rebase generation bumps.
	supersededPendingPutGen uint64
	// supersededPendingSource binds the generation above to its track.
	supersededPendingSource pendingGenSource
	// modeImage follows the inode's latest stage, including a sibling's
	// write. It makes no claim about the contents of this handle's buffer.
	modeImage        stagedImageID
	modeAppliedImage stagedImageID // image carrying this handle's pending chmod
	// cacheLineageGen is the write-back-cache generation root this handle's
	// content descends from (its own staging when it has no pending parent).
	cacheLineageGen uint64
	// cacheAncestorGens lists the cache generations this handle's content
	// composed over, newest first. It survives removal of the predecessor's
	// cache entry before its upload acknowledgement.
	cacheAncestorGens []uint64
	// pendingFile backs a snapshot larger than the memory bound: the old
	// object's bytes are streamed to a temp file (closed with the handle),
	// so a 65MiB anonymous fd keeps its identity instead of falling back
	// to the reused pathname.
	pendingFile     *os.File
	pendingFileSize int64
	// snapshotFile keeps a disk snapshot alive for the buffer's lazy part
	// loader after the snapshot itself stopped serving reads directly.
	// snapshotQuotaBytes tracks any ShadowStore.ReserveTempBytes charge owned
	// by snapshotFile so close/spill releases the exact byte quota.
	snapshotFile       *os.File
	snapshotQuotaBytes int64
	// liveSpillFile backs evicted full parts during pre-close sequential writes
	// past commitInlineStreamThreshold so multi-GiB files never accumulate in
	// Go heap RAM before Flush/Release.
	liveSpillFile *os.File
	// flags is the open mode: O_APPEND writes track the buffer tail.
	flags uint32
	// pendingMode defers a chmod past a dirty handle to its commit (
	// pendingMode: applying it remotely mid-buffer would race the upload).
	// modeMu + modeSeq serialize explicit chmod with extent migration so
	// adoption cannot overwrite a newer acknowledged chmod.
	modeMu             sync.Mutex
	modeSeq            uint64
	pendingMode        uint32
	hasPendingMode     bool
	pendingModeByInode bool
	retryMode          bool // content landed but the deferred chmod still needs applying
	create             *inlineCreate
	// baseRev is the remote revision the buffer was opened against.
	baseRev int64
	// ino is the kernel inode of the opened file (0 = unresolved; claimed
	// lazily from the facade's table). Sibling visibility is keyed by
	// inode — hardlink aliases share it (#984).
	ino uint64
	// mutSeq is the mutation epoch of this handle's newest change (v1
	// fh.DirtySeq): the sibling-visibility tiers compare epochs across
	// handles to serve an inode's newest uncommitted image.
	mutSeq uint64
	// visTrunc marks a buffer holding a visible uncommitted fd-truncate
	// (#984 WriteBuffer.visibleTruncate): reads through every other handle
	// of the inode serve this image before staged or remote bytes, and the
	// append-composition fence must not adopt older landed images over it.
	visTrunc bool
	// inner is nil for isNew handles until commit adopts a terminal.
	inner    fs.Handle
	baseSize int64
	// extent, once set, is the engine handle this descriptor MIGRATED to
	// after a promotion moved the remote to extent layout. From that moment
	// every data operation is forwarded to it and this plane's buffering is
	// bypassed: the file's bytes belong to JuiceFS, whose writer commits a
	// slice only when a chunk fills or the file is flushed. Without the
	// migration a long-lived writer kept re-uploading its whole image on
	// every fsync, because it was still a classic buffering handle over an
	// extent object.
	//
	// It is written exactly once, under mu, by migration from a queue
	// success callback running under this path's lock (the same lock the
	// staging path takes), so no staging can be in flight across the swap.
	extent fs.Handle
	// migrationDone closes when the latest scheduled extent handle migration
	// completes, allowing strict fsync to return only after migration finishes.
	migrationDone chan struct{}
	// releasing marks a descriptor whose teardown has begun. Migration must
	// not adopt it: the engine handle it opened would then have no releaser.
	releasing bool
	// closed marks a descriptor whose Release commit/submit phase (or migrated
	// engine release) has completed; late internal Flush/DrainFlush/commit
	// callers must treat the handle as settled.
	closed bool
	// migratedFlushing counts in-flight migrated Flush/DrainFlush calls so
	// releaseMigrated waits for active engine flushes before e.Release(ctx);
	// migratedFlushIdle closes when migratedFlushing drops to zero, and
	// migratedReleaseDone closes once releaseMigrated finishes e.Release(ctx).
	// releaseDone plays the same role for classic Release so pathname-directed
	// SetAttr callers can wait with ctx cancellation instead of blocking on
	// flushMu.
	migratedFlushing    int
	migratedFlushIdle   chan struct{}
	migratedReleaseDone chan struct{}
	releaseDone         chan struct{}
	// flushMu serializes classic Flush against Release's full commit/submit
	// phase and DrainFlush's cache-staging inspection across internal handle
	// lookups (O_RDONLY open, Link, Rename, Drain) that do not hold the kernel
	// per-FH lock.
	flushMu sync.Mutex
	// inlineCommitMu serializes non-queued inline commits (commitPatched /
	// commitInline) when DrainFlush and Release overlap without a commit queue.
	inlineCommitMu sync.Mutex

	mu    sync.Mutex
	buf   *writebuffer.WriteBuffer
	dirty bool
	// landed records that a commit has already published this handle's
	// image remotely (guards Release's empty materialization).
	landed bool
	// stagedToCache records that Flush snapshotted the image into the
	// .dat/.meta track; Release owes the uploader a Submit for it (v1: the
	// write-back cache fast path — Flush persists locally, the upload is
	// enqueued once, at the close boundary). stagedCacheGen identifies the
	// exact wbCache generation this handle most recently staged, and
	// stagedCacheWgen records the handle write generation it captured.
	stagedCacheGen  uint64
	stagedCacheWgen uint64
	// hasLandedGen/landedGen track the highest handle write generation that
	// has landed remotely so an out-of-order stale conflict cannot re-arm
	// conflictRejected after a newer generation already succeeded.
	hasLandedGen bool
	landedGen    uint64
	// conflictRejected records that a close-sync Flush already surfaced a
	// genuine CAS conflict (409 -> EIO) for conflictRejectedGen and removed
	// its staged wbCache entry. It stays active until a replacement generation
	// lands remotely (or the handle becomes anonymous/unlinked): Release uses
	// conflictRejectedGen == h.wgen to avoid re-materializing the rejected
	// generation, while durability barriers (Sync, DrainFlush, repeat
	// close-sync Flush) continue surfacing conflictRejectedErr.
	conflictRejected    bool
	conflictRejectedGen uint64
	conflictRejectedErr error
	// drainFlight tracks an in-flight synchronous wbCache upload started by
	// DrainFlush so concurrent DrainFlush callers await the same landing and
	// observe its outcome instead of returning early while the upload is running.
	drainFlight *drainUploadFlight
	// selfLandSize/selfLandSum remember THIS handle's last streamed inline
	// commit when the stream protocol reported no revision: the next write
	// on the same descriptor needs a continuation base, and only a verified
	// read-back (the row equals those exact bytes) can attribute a revision
	// to it. Zero size = none pending.
	selfLandSize int64
	selfLandSum  [sha256.Size]byte
	// ledgerShadowGen pins the shadow generation backing this handle's
	// lazy ledger view (a spilled pending image): the queue's landing
	// removes the ACTIVE generation, and the pinned file must outlive the
	// buffer reading it. Released when the buffer materializes fully or
	// the handle goes away.
	ledgerShadowGen staging.PinGen
	// lastStageSize/stageSeq track the handle's own queue staging history:
	// a landed record whose size equals the last staged image's is this
	// handle's own landing, and the next staging may continue from its
	// revision (same-origin table + size match; divergence stays a CAS
	// conflict).
	lastStageSize int64
	stagedHist    uint64
	stagedToCache bool
	submitDone    chan struct{}
	// unlinked marks the handle anonymous (fh.Unlinked): the buffer
	// keeps serving the fd, commits are discarded.
	unlinked bool
	// stageNameChanged wakes a stage waiting for the old pathname's lock.
	// Accessed under mu and allocated only on contention.
	stageNameChanged chan struct{}
	// trunc records an open(O_TRUNC): the buffer starts empty and dirty so
	// a close with no writes still publishes size 0 (ZeroBase).
	trunc bool
	// stream is the StreamUploader for large sequential writes: parts
	// upload in parallel while the write stream continues, releasing
	// memory per part.
	stream *StreamUploader
	// streamArmed guards one-time streaming setup on the first write.
	streamArmed bool
	// forceSync marks O_SYNC/O_DSYNC opens: every Write commits inline
	// regardless of the mount policy (writePolicyForOpen).
	forceSync bool
	// storageClass is the observed server-side storage class of the open
	// object, learned from stats and commit outcomes. Empty means unknown
	// — a patch is still attempted (the server's rejection is the
	// authoritative answer) and remembered from then on.
	storageClass client.StorageType
	// Staged-snapshot lineage (v1 ensureStagedSnapshotLineageLocked /
	// publishStagedSnapshotLineageLocked): consecutive stagings of one
	// handle chain snapshot IDs — the queue's direct-parent merge and
	// growth-rebase decisions need real lineage instead of fail-closed
	// empties.
	stageSeq          int64
	stagedSnapshotID  string
	stagedParentID    string
	stagedSnapshotSeq int64
	contentSnapshotID string
	// stagedContentVersion is the buffer's content generation when the
	// current staged snapshot was minted. A landing may only arm the remote
	// restore for a buffer whose generation is unchanged: any later
	// Write/Truncate/Reset (including an unstaged truncate-regrow) makes the
	// live image diverge from what landed.
	stagedContentVersion uint64
	// stagedSnapshotRegs is the set of snapshot IDs this handle has
	// registered (atomic map copy): entries are consumed by their landings
	// and the remainder is dropped at untrack.
	stagedSnapshotRegs atomic.Value
}

// lineageSeq mints process-unique snapshot IDs (v1 generateMountID): the
// queue only needs uniqueness within its landed table and pending index.
var lineageSeq atomic.Uint64

func newSnapshotID() string {
	return fmt.Sprintf("snap-%d-%d", os.Getpid(), lineageSeq.Add(1))
}

// New constructs the write plane.
func New(opts Options) (*Writeback, error) {
	// Compile the pattern-owned promotion rules once.
	extentGlobs := compileExtentGlobs(opts.ExtentPatterns)
	if opts.Client == nil {
		return nil, fmt.Errorf("writeback: client is required")
	}
	root := strings.TrimSpace(opts.RemoteRoot)
	if root == "" || root == "/" {
		root = "/"
	} else {
		root = "/" + strings.Trim(root, "/")
	}
	preload := opts.PreloadLimit
	if preload <= 0 {
		preload = writebuffer.MaxPreloadSize
	}
	w := &Writeback{opts: opts, root: root, preload: preload, interactive: opts.SyncMode == "interactive",
		perfShim:     &fusePerfCounters{},
		liveByPath:   make(map[string]map[*bufferingHandle]struct{}),
		liveByObj:    make(map[uint64]map[*bufferingHandle]struct{}),
		objLandedSeq: make(map[uint64]uint64)}
	w.extentGlobs = extentGlobs
	w.extentMatchCutoff = opts.ExtentThreshold
	w.perfShim.enabled.Store(true)
	// Start landedClearEpoch at 1 so 0 uniquely denotes a handle whose
	// observation epoch was not verified before baseRev was captured.
	w.landedClearEpoch.Store(1)
	// A view checkout (layer restore/switch, SSE reset) retargets the base:
	// open handles with CLEAN buffers would keep serving the abandoned
	// view's bytes forever. Drop clean buffers so the next read reloads
	// from the new base; DIRTY buffers keep their local writes (they are
	// this mount's own acknowledged data and still commit) — review.
	if opts.Events != nil {
		dropCleanBuffers := func(fs.Event) {
			// liveSet keys on the handle; the value is the identity
			// snapshot — asserting the value never matched a handle, so
			// the sweep silently visited nothing and clean buffers kept
			// serving the abandoned view's bytes.
			w.liveSet.Range(func(key, _ any) bool {
				if h, ok := key.(*bufferingHandle); ok {
					h.checkoutDropCleanBuffer()
				}
				return true
			})
		}
		opts.Events.On(fs.EventCheckout, dropCleanBuffers)
		opts.Events.On(fs.EventUnverified, dropCleanBuffers)
		// The landed table is a SAME-ORIGIN proof: "revision r at this path
		// is one THIS mount wrote". A remote-origin change ends that proof
		// for the path — most dangerously a foreign delete+recreate, whose
		// replacement starts at a LOW revision while our stale watermark
		// sits high; adopting it would replace a fresh handle's correct
		// base with the dead incarnation's revision and the conditional
		// upload would conflict forever (v1 forgot its committed-revision
		// watermark at exactly these namespace changes). A checkout resets
		// the whole view: no landing is provably ours anymore — and a
		// checkout is NOT stream verification (401 view resets and layer
		// switches emit it while the stream may still be down), so it must
		// not end the unverified suspension; only a real SSE catch-up does
		// (the reset path emits EventVerified once its revalidation
		// completes).
		opts.Events.On(fs.EventInvalidated, func(ev fs.Event) {
			w.forgetLanded(ev.Path)
			w.landedClearEpoch.Add(1)
		})
		opts.Events.On(fs.EventDelete, func(ev fs.Event) { w.forgetLanded(ev.Path) })
		opts.Events.On(fs.EventCheckout, func(fs.Event) { w.clearLanded() })
		// Stream continuity lost: ordinary file API keeps working while
		// change events stop, so a foreign delete+recreate can replace a
		// path with a LOW revision under a stale high watermark and no
		// invalidation is ever observed. Every same-origin proof is
		// suspended — drop the table (it can only refill from landings
		// that happen after the break, all provably ours) and keep
		// adoption off until EventVerified; delayed event delivery cannot
		// retrofit a base a staging already persisted during the gap.
		opts.Events.On(fs.EventUnverified, func(fs.Event) {
			w.unverified.Store(true)
			w.clearLanded()
		})
		opts.Events.On(fs.EventVerified, func(fs.Event) { w.unverified.Store(false) })
	}
	// FlushDebounce semantics: 0 disables, negative means unset (2s
	// default — the CLI's default -1 must land on the default, not on 0).
	debounce := opts.FlushDebounce
	if debounce < 0 {
		debounce = flushdebounce.DefaultFlushDebounce
	}
	if debounce != 0 {
		w.debounce = flushdebounce.NewFlushDebouncer(debounce)
	}
	if opts.WriteCacheSizeMB > 0 {
		w.wbCacheMaxBytes = opts.WriteCacheSizeMB << 20
	}
	if opts.WriteCache != nil {
		w.wbCache = opts.WriteCache
	}
	if w.wbCache == nil {
		if dir := strings.TrimSpace(opts.WriteCacheDir); dir != "" {
			cache, cerr := staging.NewWriteBackCache(dir)
			if cerr != nil {
				return nil, fmt.Errorf("writeback: write cache: %w", cerr)
			}
			w.wbCache = cache
		}
	}
	if opts.Policy == PolicyWriteBack && opts.Client != nil {
		w.asyncNS = newAsyncNamespaceQueue(opts.Client, root, opts.UploadConcurrency, w.perfShim)
		w.asyncNS.onChmodRevert = w.onAsyncChmodRevert
		w.asyncNS.onUnauthorized = w.onAsyncNSUnauthorized
	}
	if w.wbCache != nil {
		// A staged pair dropped by a plain read (Get/GetView/ListPending) is the
		// same loss a barrier must not report as success. The cache writes the
		// durable marker itself and is the SINGLE source of truth for write-cache
		// losses; mirroring it into the commit queue's in-memory map only
		// created two records that could disagree after a restart, so nothing is
		// wired here. pathTerminalFailure consults both.
		workers := opts.UploadConcurrency
		if workers <= 0 {
			workers = defaultUploadConcurrency
		}
		up := NewWriteBackUploader(opts.Client, w.wbCache, workers, root)
		up.closeSync = opts.Policy == PolicyCloseSync
		up.TerminalFailureForPath = w.pathTerminalFailure
		up.TerminalFailureSeq = func(localPath string) uint64 {
			if w.queue == nil {
				return 0
			}
			return w.queue.PathTerminalFailureSeq(localPath)
		}
		// The snapshot callback runs under the write-back cache's path lock at
		// upload time: the failure stamp it captures is the one this landing
		// may clear, and never a failure recorded after the upload started.
		up.SnapshotStagingGens = func(path string) StagingGens {
			gens := StagingGens{}
			if opts.Staging != nil {
				if opts.Staging.Pending != nil {
					gens.PendingIndexGen = opts.Staging.Pending.Generation(path)
				}
				if opts.Staging.Shadow != nil {
					gens.ShadowGen = opts.Staging.Shadow.ActiveGeneration(path)
				}
			}
			if w.queue != nil {
				gens.TerminalFailureSeq = w.queue.PathTerminalFailureSeq(path)
			}
			gens.ClassicEpoch = w.currentClassicEpoch()
			return gens
		}
		up.ResolveConflict = func(path string, meta *staging.WriteBackMeta, data []byte, conflictedBase int64) (int64, bool) {
			// Same-origin AND same-payload proof, byte-exact. The landed
			// record keeps the bytes its revision ACTUALLY uploaded (read
			// under the uploader's generation gate), and a conflicted entry
			// rebases only when its payload is that landing's own DUPLICATE
			// — the duplicate-commit race (the kernel's asynchronous RELEASE
			// racing a handoff flush of one handle, the loser staging the
			// same image at the pre-landing base). Everything else refuses:
			// a divergent image (rebasing it would overwrite the winner's
			// bytes), a foreign advance (never in the table), and any
			// landing whose payload identity is unknown (the ledger track
			// and streamed images record no bytes — checksums and sizes
			// alone prove nothing). The proof obeys the same continuity
			// restriction as every other watermark use: while the event
			// stream is unverified the table may hold revisions recorded
			// DURING the gap, and a foreign recreation whose events have
			// not arrived could sit at a coincidentally equal revision.
			if w.unverified.Load() {
				return 0, false
			}
			rev, _, _, ok := w.landedRecord(path)
			if !ok || rev <= conflictedBase || rev <= meta.BaseRev {
				return 0, false
			}
			img, known := w.landedImage(path)
			if !known || len(data) != len(img) {
				return 0, false
			}
			for i := range data {
				if data[i] != img[i] {
					return 0, false
				}
			}
			if !w.wbCache.RebaseBaseRevIfGeneration(path, meta.Generation, rev) {
				return 0, false
			}
			return rev, true
		}
		up.LedgerOwned = func(path string) bool {
			return w.opts.Staging != nil && w.opts.Staging.Pending.HasPending(path)
		}
		up.RecordLanding = func(path string, data []byte, committedRev int64, meta *staging.WriteBackMeta) {
			// The identity is recorded at the uploader's success point, for
			// exactly the bytes that were published — capturing it outside
			// the upload's generation gate could pair one generation's
			// payload with another's revision and let a later conflict
			// "prove" the wrong image.
			w.landedAt(path, committedRev, int64(len(data)), crc32.ChecksumIEEE(data), data)
		}
		up.OnSuccess = func(meta staging.WriteBackMeta, committedRev int64, gens StagingGens) {
			unlock := w.pathLocks.lock(meta.Path)
			defer unlock()
			// A landing supersedes a loss record for the path — but only when it
			// landed a generation at or above the lost one: an older upload
			// finishing says nothing about an image that died after it. This runs
			// before the chmod early return: a chmod lands the image too.
			w.wbCache.ClearViewLossIfGeneration(meta.Path, meta.Generation)
			if meta.Kind == staging.PendingChmod {
				// A retry only settled the old inode's permissions. It
				// cannot acknowledge a new handle now using this name.
				return
			}
			// A staged chmod advances Generation, but the live handle tracks
			// the payload it staged, including any O_TRUNC it must retire.
			image := stagedImageID{pendingGenCache, meta.ImageGen()}
			w.acknowledgeUploadedCreateWithResource(meta.Path, committedRev, meta.Generation, image, meta.PutGen(), gens.ResourceID)
			w.bumpUnlinkWatchSeq(meta.Path)
			w.clearLinkedReaderPendingImages(meta.Path)
			// meta.Path is ALREADY the write-back cache's local key (the
			// uploader maps to the remote name only at the HTTP boundary).
			// Running it through the remote→local translation again
			// rewrote the settle target (root "/": "/team/f" became "/";
			// root "/team": "/f"), so landedAt/inode-settle updated the
			// wrong path and the uploaded file missed its own landing.
			// The landed record itself is written by RecordLanding at the
			// upload's success point, with the published bytes.
			if w.commitSeeder != nil && committedRev > 0 && meta.Size > 0 && w.commitSeedAllowed(meta.Size) {
				if current, data, ok := w.wbCache.GetMetaAndView(meta.Path); ok && current.Generation == meta.Generation && int64(len(data)) == meta.Size {
					w.commitSeeder(meta.Path, data, committedRev)
				}
			}
			if committedRev > 0 {
				w.observeClassicLanded(meta.Path, committedRev, gens.ResourceID, gens.ClassicEpoch)
			}
			if opts.Events != nil {
				// a local commit settle updates
				// the committed entry in place (inode size + dir cache via
				// Landed carrying the size) — never the parent listing, the
				// kernel view, or unrelated cached data.
				opts.Events.Emit(fs.Event{Kind: fs.EventLanded, Path: meta.Path, Rev: committedRev, Size: meta.Size, HasSize: true})
			}
			// The write-back track's async landing (Release submits the Flush
			// snapshot) is a real remote landing of the path's newest image:
			// it must retire a terminal failure the commit queue recorded for
			// an older image, or a recovered writer keeps answering EIO
			// forever. Seq-guarded so a failure recorded after this upload
			// started (a newer queue generation) survives; generation-fenced
			// on the pending side for the same reason.
			if w.queue != nil {
				w.queue.ClearTerminalFailureIfSeq(meta.Path, gens.TerminalFailureSeq)
				w.queue.ResolveSupersededConflict(meta.Path, meta.SupersedesPendingGen)
				if (w.opts.Staging == nil || !w.opts.Staging.Pending.HasPending(meta.Path)) && !w.hasLiveHandleAtPath(meta.Path) {
					w.queue.ReclaimRetainedShadow(meta.Path, gens.ShadowGen)
				}
			}
		}
		w.uploader = up
		up.BeforeUpload = w.beforeAsyncUpload
		up.SetPerfCounters(w.perfShim)
		if opts.BatchWindow > 0 || opts.BatchMaxFiles > 0 || opts.BatchMaxBytes > 0 {
			up.ConfigureBatchWrite(opts.BatchWindow, opts.BatchMaxFiles, opts.BatchMaxBytes)
		}
	}
	if opts.Staging != nil {
		workers := opts.UploadConcurrency
		if workers <= 0 {
			workers = defaultUploadConcurrency
		}
		q := NewCommitQueue(opts.Client, opts.Staging.Shadow, opts.Staging.Pending, opts.Staging.Journal, workers, opts.CommitQueueMaxPending, root)
		q.closeSync = opts.Policy == PolicyCloseSync
		// Arm the extent plane's promotion rules on the queue: this is what
		// turns a promotion-sized staged image into an extent sequential
		// session (or an incremental PATCH) instead of a classic upload.
		q.SetExtentTakeover(opts.ExtentTakeover)
		q.SetExtentRouting(opts.ExtentPatterns, opts.ExtentThreshold, opts.ExtentMinSize)
		q.BeforeUpload = w.beforeAsyncUpload
		q.SetPerfCounters(w.perfShim)
		if opts.BatchWindow > 0 || opts.BatchMaxFiles > 0 || opts.BatchMaxBytes > 0 {
			q.ConfigureBatchWrite(opts.BatchWindow, opts.BatchMaxFiles, opts.BatchMaxBytes)
		}
		// The commit callbacks collapse into events here:
		// success settles the committed entry in place (Landed carries the
		// size for the inode/dir-cache refresh, onCommitQueueSuccess);
		// PathLock keeps queue cleanup serialized with same-path staging.
		q.OnSuccess = func(entry *CommitEntry, committedRev int64) {
			// A landing that left this path in EXTENT layout migrates the
			// staging descriptor onto an engine handle. Without it the fd
			// keeps its classic buffering forever: every later fsync then
			// re-stages and re-uploads the whole image to an object that is
			// already extent (the 32 MiB x 2600-fsync quota exhaustion).
			// Hand the landing to the handle that STAGED this image, found by
			// the entry's snapshot ID: the newest handle at the path may be an
			// unrelated writer, and the staging handle must learn its shadow is
			// about to be reclaimed. Without this the still-open buffer keeps
			// RestorePart pointed at a shadow generation the queue deletes.
			if entry.SnapshotID != "" {
				if h := w.handleForStagedSnapshot(entry.SnapshotID); h != nil {
					if !h.completeStagedLanding(committedRev, entry.Size, entry.SnapshotID, entry.LandedResourceID, false) {
						// The buffer moved past the staged image, but its
						// still-unchanged evicted parts reference THIS
						// shadow generation and have no other restore
						// source until their own landing: the queue's
						// cleanup must keep the shadow.
						w.queue.RetainShadowForLanding(entry.Path, entry.ShadowGen)
					}
					// AFTER completeStagedLanding, because the migration
					// refuses a descriptor whose landing it cannot see
					// (h.landed) — and ON THE HANDLE already resolved above,
					// because completeStagedLanding retires the snapshot
					// registration the lookup depends on. Blocking here would
					// re-introduce the queue/extent lock cycle, so the handoff
					// is scheduled, not awaited.
					w.scheduleExtentMigration(h, entry.Path, entry.LandedResourceID, committedRev)
				}
			}
			// A recovery landing retires the superseded .dat/.meta pair it
			// overtook (see recoveryCacheGens): without this the stale pair
			// keeps answering pending reads and future recoveries long
			// after its successor landed. Generation-guarded against any
			// flush staged after the snapshot.
			if w.recoveryCacheGens != nil && w.wbCache != nil {
				if putGen, ok := w.recoveryCacheGens[entry.Path]; ok {
					w.wbCache.RemoveIfPutGeneration(entry.Path, putGen)
				}
			}
			if entry.Kind == staging.PendingChmod {
				// A recovered chmod cannot certify the old shadow for reads.
				return
			}
			// Queue entries carry PendingIndexGen, a generation space separate from
			// the .dat/.meta cache; only use it for live-handle lineage, never
			// to rebase a cache entry that merely shares the number.
			gen := entry.putGen()
			if meta, ok := opts.Staging.Pending.GetMeta(entry.Path); ok && meta.PutGen() == gen {
				gen = meta.ImageGen()
			}
			image := stagedImageID{pendingGenQueue, gen}
			w.acknowledgeUploadedCreateWithResource(entry.Path, committedRev, entry.putGen(), image, 0, entry.LandedResourceID)
			w.clearLinkedReaderPendingImages(entry.Path)
			if w.opts.Policy == PolicyWriteSync || w.opts.Policy == PolicyCloseSync {
				w.armBypass(entry.Path, committedRev, entry.Size, "sync-commit")
			}
			// v1 onCommitQueueSuccess seeds the read cache from the shadow
			// image before cleanup removes it: reads racing the just-landed
			// revision (row updated, backend replicas still converging) then
			// serve this mount's own bytes instead of a lagging replica.
			if committedRev > 0 {
				w.landedAt(entry.Path, committedRev, entry.Size, 0, nil)
			}
			if w.commitSeeder != nil && committedRev > 0 && entry.Size > 0 && w.commitSeedAllowed(entry.Size) {
				if data, derr := opts.Staging.Shadow.ReadAll(entry.Path); derr == nil && int64(len(data)) == entry.Size {
					w.commitSeeder(entry.Path, data, committedRev)
				}
			}
			if entry.ExtentCommitted {
				w.notePromoted(entry.Path)
			}
			if !entry.ExtentCommitted && committedRev > 0 {
				w.observeClassicLanded(entry.Path, committedRev, entry.LandedResourceID, entry.ClassicObsEpoch)
			}
			if opts.Events != nil {
				// a local async commit completion is not an external
				// change — no kernel notify, no listing invalidation.
				opts.Events.Emit(fs.Event{Kind: fs.EventLanded, Path: entry.Path, Rev: committedRev, Size: entry.Size, HasSize: true})
			}
		}
		q.PathLock = w.pathLocks.lock
		q.ClassicEpoch = w.currentClassicEpoch
		q.testGate = w.notifyTestGate
		w.queue = q
		if opts.LazyStaging {
			opts.Staging.Pending.SetJournalSyncOnPut(false)
		}
	}
	// v1 lazy-staging wiring (issue #964): close stages into the page cache
	// and background syncers bound the power-loss window on both the WAL
	// ledger track and the small-file .dat/.meta cache track.
	w.lazy = opts.LazyStaging
	if opts.LazyStaging && opts.SyncWindow > 0 && (opts.Staging != nil || w.wbCache != nil) {
		syncerCtx, cancel := context.WithCancel(context.Background())
		w.syncerCancel = cancel
		if opts.Staging != nil && opts.Staging.Journal != nil {
			go opts.Staging.Journal.SyncLoop(syncerCtx, opts.SyncWindow)
		}
		if w.wbCache != nil {
			go w.wbCache.SyncLoop(syncerCtx, opts.SyncWindow)
		}
	}
	return w, nil
}

// String returns the policy name.
func (p Policy) String() string {
	switch p {
	case PolicyCloseSync:
		return "close-sync"
	case PolicyWriteSync:
		return "write-sync"
	default:
		return "writeback"
	}
}

// SetCommitSeeder wires the read-cache seeding hook (the cache extension's
// SeedCommit); called by the mount when both extensions are present.
// AbandonLayerForRollback fences the whole write plane after the mounted
// layer rolled back: the commit queue halts (in-flight uploads fail and
// their staged bytes stay for manual recovery) and later inline commits
// fail with the rolled-back error instead of publishing into the base.
func (w *Writeback) AbandonLayerForRollback() {
	if w == nil {
		return
	}
	w.rolledBack.Store(true)
	if w.uploader != nil {
		w.uploader.abandonLayer()
	}
	if w.queue != nil {
		w.queue.AbandonLayer()
	}
	if w.asyncNS != nil {
		w.asyncNS.Abandon()
	}
}

func (w *Writeback) SetCommitSeeder(fn func(path string, data []byte, rev int64)) {
	w.commitSeeder = fn
}

// SetCommitSeedLimit mirrors the read cache's per-file admission bound so a
// settle never materializes an image the cache would reject (v1 checked the
// limit before reading the shadow).
func (w *Writeback) SetCommitSeedLimit(maxBytes int64) {
	w.commitSeedMax = maxBytes
}

// commitSeedAllowed reports whether an image of size may be read for the
// commit seeder.
func (w *Writeback) commitSeedAllowed(size int64) bool {
	return w.commitSeedMax <= 0 || size <= w.commitSeedMax
}

// SetPendingSeeder wires the flush-time pending-seed hook (the cache
// extension's SeedPending).
func (w *Writeback) SetPendingSeeder(fn func(path string, data []byte)) {
	w.pendingSeeder = fn
}

// SetNamespaceCache wires the facade-owned directory-listing cache.
func (w *Writeback) SetNamespaceCache(nc fs.DirListingCache) {
	w.namespace = nc
}

// SetClassicLandedObserver wires an epoch-fenced callback invoked after a
// classic (non-extent) upload lands with a positive revision. epochFn is
// sampled before each upload RPC and passed to fn on landing so intervening
// invalidations reject delayed layout observations.
func (w *Writeback) SetClassicLandedObserver(epochFn func() uint64, fn func(path string, rev int64, resourceID string, epoch uint64)) {
	w.classicObsMu.Lock()
	w.classicEpochFn = epochFn
	w.classicLandedObserver = fn
	w.classicObsMu.Unlock()
}

func (w *Writeback) currentClassicEpoch() uint64 {
	if w == nil {
		return 0
	}
	w.classicObsMu.RLock()
	fn := w.classicEpochFn
	w.classicObsMu.RUnlock()
	if fn == nil {
		return 0
	}
	return fn()
}

func (w *Writeback) observeClassicLanded(path string, rev int64, resourceID string, epoch uint64) {
	if w == nil || path == "" || rev <= 0 {
		return
	}
	w.classicObsMu.RLock()
	epochFn := w.classicEpochFn
	obs := w.classicLandedObserver
	w.classicObsMu.RUnlock()
	if obs == nil || (epochFn != nil && epoch == 0) {
		return
	}
	obs(path, rev, resourceID, epoch)
}

const recentPromotionWindow = 5 * time.Second

func (w *Writeback) notePromoted(path string) {
	if w == nil || path == "" {
		return
	}
	now := time.Now()
	w.promotedMu.Lock()
	if w.promotedAt == nil {
		w.promotedAt = make(map[string]time.Time)
	}
	w.promotedAt[path] = now
	if len(w.promotedAt) > 64 {
		for p, ts := range w.promotedAt {
			if now.Sub(ts) > recentPromotionWindow {
				delete(w.promotedAt, p)
			}
		}
	}
	w.promotedMu.Unlock()
}

func (w *Writeback) wasRecentlyPromoted(path string) bool {
	if w == nil || path == "" {
		return false
	}
	now := time.Now()
	w.promotedMu.Lock()
	ts, ok := w.promotedAt[path]
	if ok && now.Sub(ts) > recentPromotionWindow {
		delete(w.promotedAt, path)
		ok = false
	}
	w.promotedMu.Unlock()
	return ok
}

// canDeferExclusiveCreate reports whether a kernel O_CREAT|O_EXCL create may
// use the lazy PendingNew path (deduped locally and uploaded with
// expected_revision=0) instead of a synchronous server POST ?create.
//
// Only --exclusive single-mount mode (where the caller guarantees no concurrent
// external writers) qualifies; pre-existing occupants are still caught by local
// probeExisting / EEXIST. Default multi-mount mode, O_SYNC/O_DSYNC opens, and
// write-sync mounts always keep synchronous server arbitration.
func (w *Writeback) canDeferExclusiveCreate(flags, mode uint32) bool {
	if w == nil || !w.opts.Exclusive || w.opts.Policy == PolicyWriteSync || hasSyncOpenFlag(flags) {
		return false
	}
	// Only the staged writeback paths can batch a non-default mode and
	// recover a denied item with a mode-bearing create. Empty files need
	// the queue even on mounts with a small-file write cache.
	return mode&posixPermissionModeMask == defaultRegularFileMode ||
		(w.opts.Policy == PolicyWriteBack && w.queue != nil && w.opts.Client.CachedBatchWriteModeSupported())
}

func (w *Writeback) createExclusive(ctx context.Context, op *fs.Op, next fs.Next) (fs.Result, error) {
	if w.exclusiveAsyncNS() {
		if err := w.asyncNS.WaitPath(ctx, op.Path); err != nil {
			return fs.Result{}, mapErr(err)
		}
	}
	createEpoch := w.landedClearEpoch.Load()
	res, err := next(ctx, op)
	if err != nil || res.Handle == nil {
		return res, err
	}
	if w.exclusiveAsyncNS() {
		w.asyncNS.ClearTombstone(op.Path)
		w.asyncNS.MarkAncestorsRemoteMayExist(op.Path)
	}
	h := &bufferingHandle{w: w, path: op.Path, inner: res.Handle, flags: op.Flags,
		objGen: w.nextObjGen.Add(1), resourceID: attrResourceID(res),
		baseSize: attrSize(res), baseRev: attrRev(res), landedEpoch: createEpoch, forceSync: hasSyncOpenFlag(op.Flags)}
	// The terminal already applied the creation mode, including any
	// legacy chmod fallback. Only a subsequent setattr is pending.
	w.track(h)
	res.Handle = h
	return res, nil
}

// SetMemoryBudget wires the process-wide memory budget the handle write
// buffers charge their retained bytes to. It must be called before the mount
// serves requests (the mount does this at stack construction).
func (w *Writeback) SetMemoryBudget(b *membudget.Budget) {
	if w == nil {
		return
	}
	w.budget = b
	// The small-file write-back payload cache holds bytes in memory too, so
	// it charges the same budget.
	if w.wbCache != nil {
		w.wbCache.SetMemoryBudget(b)
	}
}

// SetBaseReader wires the read-cache base-preload hook; nil keeps the
// direct remote preload.
func (w *Writeback) SetBaseReader(fn func(path string) ([]byte, bool)) {
	w.baseReader = fn
}

// Lifecycle: the facade chain starts/drains/stops the queue with the mount.
// Start ports the v1 crash-recovery wiring: rebuild the pending index from
// its .meta files, then re-enqueue persisted pending commits. When the
// commit queue is absent (write-sync/close-sync stacks) the uploader owns
// recovery of the .dat/.meta track instead (v1: "Recover pending uploads
// only when the newer commit queue is unavailable").
func (w *Writeback) Start(ctx context.Context) error {
	if w == nil {
		return nil
	}
	if w.opts.Staging != nil && w.opts.Staging.Pending != nil {
		if err := w.opts.Staging.Pending.RecoverFromDisk(); err != nil {
			fmt.Fprintf(os.Stderr, "drive9: pending index recovery: %v\n", err)
		}
	}
	// Recovery ownership is snapshotted BEFORE either track starts: the
	// queue's workers begin inside RecoverPending, and a path they land and
	// remove before the uploader's filter evaluates would pass a live
	// HasPending check and get the stale .dat/.meta submitted as a second
	// recovery owner — a permanent conflict, or a same-origin rebase
	// republishing the stale bytes. The immutable snapshot owns the split,
	// and the queue's success retires exactly the snapshotted pair (a
	// crash can leave it behind between the ledger publication and the
	// enqueue's cache removal; anything staged after the snapshot carries
	// a newer generation and survives).
	var ledgerOwned map[string]struct{}
	if w.opts.Staging != nil && w.opts.Staging.Pending != nil {
		ledgerOwned = w.opts.Staging.Pending.ListUncommittedPaths()
	}
	if w.queue != nil {
		if w.wbCache != nil && len(ledgerOwned) > 0 {
			w.recoveryCacheGens = make(map[string]uint64, len(ledgerOwned))
			for _, m := range w.wbCache.ListPendingMetas() {
				w.recoveryCacheGens[m.Path] = m.PutGen()
			}
		}
		w.queue.RecoverPending()
	}
	if w.uploader != nil {
		if ledgerOwned != nil {
			w.uploader.RecoverPendingFilter(func(p string) bool {
				_, ok := ledgerOwned[p]
				return ok
			})
		} else {
			w.uploader.RecoverPending()
		}
	}
	return nil
}

// pathTerminalFailure reports the recorded terminal failure for a path. The
// write cache's durable view-loss marker answers first (it outlives the process,
// and a queue-recorded error must not mask a lost image); the commit queue's
// failure map is consulted next, so queue-only stacks and transfer records still
// answer.
func (w *Writeback) pathTerminalFailure(path string) error {
	if w == nil {
		return nil
	}
	if w.wbCache != nil {
		// The durable marker answers first: it outlives the process, and a
		// queue-recorded error for another reason must not mask the lost image
		// (the barrier needs the ErrStagedViewLost reason to fail closed).
		if err := w.wbCache.ViewLoss(path); err != nil {
			return err
		}
	}
	if w.queue != nil {
		return w.queue.PathTerminalFailure(path)
	}
	return nil
}

// WaitCommitQueueIdle waits the async commit queue — the separate
// commit_queue drain phase; idempotent after Drain.
func (w *Writeback) WaitCommitQueueIdle(ctx context.Context) error {
	if w.queue != nil {
		return w.queue.WaitIdle(ctx)
	}
	return nil
}

// Drain quiesces the flush debouncer, the uploader, and the commit queue.
func (w *Writeback) Drain(ctx context.Context) error {
	// v1 FlushAll: an OPEN handle has no Release boundary coming, so its
	// buffered image must publish now. The walk happens here — inside the
	// plane that owns the buffering handles — because the facade sees only
	// the outermost decorator (the cache extension's handle) and a plain
	// Flush on it merely snapshots locally under the write-back policy.
	// A handle flush can fail with a durable reason (a staged pair that was
	// pruned has nothing left to land). Draining the remaining handles and
	// waiting out the uploader/queue is still worth doing, but the drain as a
	// whole must not report success: syncfs(2) would certify a file whose image
	// never landed.
	var firstErr error
	w.liveSet.Range(func(key, _ any) bool {
		if h, ok := key.(*bufferingHandle); ok {
			hctx, cf := context.WithTimeout(ctx, 30*time.Second)
			// A drain must not certify a file whose bytes it could not publish.
			// The one exception is a path whose image is durably preserved for
			// manual recovery (a recorded conflict): that handle reports the
			// failure on its own Sync, and the drain's job is to settle the rest.
			if err := h.DrainFlush(hctx); err != nil && firstErr == nil {
				h.mu.Lock()
				path := h.path
				h.mu.Unlock()
				// A lost image (or a wait timeout) is never excused by an older
				// conflict record: it says nothing about the image being drained.
				if errors.Is(err, staging.ErrStagedViewLost) || isStatusEAGAIN(err) || !w.preservedForRecovery(path) {
					firstErr = err
				}
			}
			cf()
		}
		return true
	})
	// drain order: flush debounced uploads first, then async namespace ops
	// (which uploads may depend on via BeforeUpload), then the uploader and
	// the commit queue.
	if w.debounce != nil {
		w.debounce.FlushAll()
	}
	if w.asyncNS != nil {
		if err := w.asyncNS.WaitIdle(ctx); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if w.uploader != nil {
		if err := w.uploader.WaitIdle(ctx); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if w.queue != nil {
		if err := w.queue.WaitIdle(ctx); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if w.asyncNS != nil {
		if err := w.asyncNS.WaitIdle(ctx); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if firstErr == nil && w.wbCache != nil {
		if n := w.wbCache.ViewLossCount(); n > 0 {
			// Nothing holds the work any more, but a pruned pair left a durable
			// loss: the drain must not certify it (FS.Drain reports the same
			// state through DrainPending).
			firstErr = fmt.Errorf("writeback: %d staged image(s) were lost before they landed: %w", n, staging.ErrStagedViewLost)
		}
	}
	if firstErr == nil && w.rolledBack.Load() {
		if reason, n := w.DrainPending(); n > 0 {
			return fmt.Errorf("%w: %s (%d)", errLayerRolledBack, reason, n)
		}
	}
	return firstErr
}

// Stop tears the extension down after Drain.
func (w *Writeback) Stop(ctx context.Context) error {
	if w.syncerCancel != nil {
		w.syncerCancel()
	}
	if w.asyncNS != nil {
		_ = w.asyncNS.WaitIdle(ctx)
	}
	if w.uploader != nil {
		w.uploader.DrainAll()
	}
	if w.queue != nil {
		w.queue.DrainAll()
	}
	if w.asyncNS != nil {
		w.asyncNS.Stop()
	}
	if w.wbCache != nil {
		_ = w.wbCache.SyncPending()
		w.wbCache.SetMemoryBudget(nil)
	}
	return nil
}

// MarkPathUnlinked marks every live handle of p anonymous (survivor
// bookkeeping) without touching the remote: the facade defers the actual
// deletion to the last close of an open file. It reports an error when the
// path's staged state provably stays replayable (WAL marker failed AND the
// fallback cleanup could not remove the recovery source): the facade must
// then fail the unlink instead of acknowledging a deletion that a restart
// would undo. The anonymous marking is rolled back on that path.
func (w *Writeback) MarkPathUnlinked(p string) error {
	rb, serr := w.markUnlinkedSnapshot(p, false)
	if serr != nil {
		w.submitOrphanedCacheForRollback(p, false)
		return serr
	}
	release, err := w.lockUnlinkUploader(context.Background(), p)
	if err != nil {
		rb.Rollback()
		w.submitOrphanedCacheForRollback(p, false)
		return err
	}
	// The name is going away NOW (the facade invokes this before FS.Unlink
	// replies OK): the pending overlays must stop answering lookups for it,
	// or a re-creator racing the deferred remote DELETE reads the old entry
	// (unlink/14 row 4's EEXIST against the resurrected name). Pin any active
	// shadow in place before CancelPath retires it — zero-copy, preserves
	// sparse holes without inflating quotaBytes, and CancelPath immediately
	// releases quotaBytes while keeping the retired fd readable for open
	// anonymous fds through ReadAtGen(pin).
	var pinnedHere bool
	if w.opts.Staging != nil && w.queue != nil {
		if w.hasLiveHandleAtPath(p) && w.opts.Staging.Shadow != nil {
			w.unlinkedMu.Lock()
			_, alreadyPinned := w.unlinkedShadowPin[p]
			w.unlinkedMu.Unlock()
			if !alreadyPinned {
				contentGen := w.opts.Staging.Shadow.ActiveGeneration(p)
				if pin, ok := w.opts.Staging.Shadow.PinIfExists(p); ok && pin != 0 {
					w.recordUnlinkedSnapshot(p, contentGen, pin)
					pinnedHere = true
				}
			}
		}
		if err := w.queue.CancelPath(p); err != nil {
			// The unlink is failing: the descriptors must go on serving
			// their name, and — the failed premise being that the durable
			// staging survived — the replayable frames now correctly
			// describe a file that was never unlinked.
			if pinnedHere {
				w.unpinUnlinkedShadowPreserveActive(p)
			}
			rb.Rollback()
			release()
			w.submitOrphanedCacheForRollback(p, false)
			return err
		}
		if !w.hasLiveHandleAtPath(p) {
			w.queue.ReclaimOrphanRetainedShadow(p)
		}
	}
	defer release()
	w.uploader.CancelQueued(p)
	rb.Commit()
	if w.wbCache != nil {
		pUnlock := w.pathLocks.lock(p)
		w.wbCache.Remove(p)
		w.wbCache.ClearViewLoss(p)
		pUnlock()
	}
	// If the last open descriptor finished Release concurrently while we were
	// pinning/cancelling above, reclaim the retired pin immediately so it
	// cannot leak past the closed descriptor.
	if !w.hasLiveHandleAtPath(p) && w.unlinkedShadowServed(p) {
		w.dropUnlinkedShadow(p)
	}
	w.forgetLanded(p)
	return nil
}

// WaitPathUnlinkUploads lets an active transfer settle before the facade
// excludes opens. Queued work can be canceled once unlink owns the name.
func (w *Writeback) WaitPathUnlinkUploads(ctx context.Context, path string) error {
	if w.uploader == nil {
		return nil
	}
	ctx, cancel := w.uploadWaitContext(ctx)
	defer cancel()
	if err := w.waitUploaderSubmit(ctx, path); err != nil {
		return err
	}
	return w.uploader.WaitPathCtx(ctx, path)
}

// Take the gate before pathLocks, just like a worker. A retry scheduled by
// the last attempt can now be canceled without racing another PUT.
func (w *Writeback) lockUnlinkUploader(ctx context.Context, path string) (func(), error) {
	if w.uploader == nil {
		return func() {}, nil
	}
	ctx, cancel := w.uploadWaitContext(ctx)
	defer cancel()
	if err := w.waitUploaderSubmit(ctx, path); err != nil {
		return nil, err
	}
	return w.uploader.acquirePathCtx(ctx, path)
}

// PrepareOpenUnlink coordinates open-file unlink across both anonymous
// last-link unlinks (survivor == "") and hardlink-survivor unlinks
// (survivor != ""):
//  1. acquireLock (runs off binding.fenceMu): cancels queued uploads on p and
//     acquires w.pathLocks(p) (or w.lockRenamePaths(p, survivor)) with ZERO WAL
//     writes and ZERO mutations to handles, Shadow, Pending, wbCache, or landed
//     state.
//  2. commit (runs off binding.fenceMu after lease validity is confirmed, while
//     holding the FUSE name gate + path lock(s), BEFORE mutating openIdx,
//     inodes, or deferredUnlinks):
//     - For survivor == "": runs FinishCancelPathLocked first; if that fails,
//     releases locks and leaves all in-memory state untouched. Only after
//     durable WAL persistence succeeds does it mark open handles anonymous,
//     wake stage-name waiters, install clean-reader snapshots (never
//     clobbering a newer staged shadow, and falling back to in-memory
//     pendingImage if best-effort Shadow.WriteFull fails), pin the shadow
//     linearized under regMu against Release, and remove wbCache[p].
//     - For survivor != "": migrates Pending/Shadow/CommitQueue and wbCache
//     state from p onto survivor under lockRenamePaths(p, survivor) without
//     marking handles anonymous or pinning unlinkedShadow[p], keeping both
//     path locks held across RetargetPath until finalize.
//  3. finalize (runs after FUSE updates openIdx/inodes and invokes
//     RetargetPath/MarkPathUnlinked): rebinds stagedCacheGen on migrated
//     handles, releases path lock(s), and submits migrated wbCache if no open
//     handle still owns it.
//  4. abort (runs on lease-loss or pre-commit failure): preserves any stripped
//     queued entry as PendingConflict on rollback, releases path lock(s), and
//     closes unused prepared tempfiles.
func (w *Writeback) PrepareOpenUnlink(ctx context.Context, p, survivor string) (
	acquireLock func(aborted func() bool) error,
	commit func(aborted func() bool, linearizeNoWAL func() bool) error,
	finalize func(),
	abort func(),
) {
	hasSurvivor := survivor != "" && survivor != p
	var (
		prepared         []preparedUnlinkSnapshot
		snapshotErr      error
		prepStamp        unlinkContentStamp
		extAborted       func() bool
		pathUnlock       func()
		movedCache       bool
		canceledSurvivor bool
		oldCacheGen      uint64
		newCacheGen      uint64
		unlinkWatch      *unlinkPathWatch
		queueSeqWin      *CommitSeqWindow
		releaseUpload    func()
		releaseWatchOnce sync.Once
	)
	releaseUnlinkWatch := func() {
		releaseWatchOnce.Do(func() {
			if releaseUpload != nil {
				releaseUpload()
			}
			if queueSeqWin != nil {
				queueSeqWin.End()
				queueSeqWin = nil
			}
			if unlinkWatch != nil {
				w.releaseUnlinkWatch(p, unlinkWatch)
				unlinkWatch = nil
			}
		})
	}
	snapshotErr = w.WaitPathUnlinkUploads(ctx, p)
	if snapshotErr == nil && !hasSurvivor {
		unlinkWatch = w.acquireUnlinkWatch(p)
		if w.queue != nil {
			queueSeqWin = w.queue.BeginCommitSeqWindow(p, "")
		}
		prepStamp = w.currentUnlinkContentStamp(p)
		_, prepared, snapshotErr = w.prepareUnlinkSnapshots(ctx, p)
	}
	isAborted := func() bool {
		return w.rolledBack.Load() || (w.queue != nil && w.queue.isAbandoned()) || (extAborted != nil && extAborted())
	}
	releasePathLock := func() {
		if pathUnlock != nil {
			u := pathUnlock
			pathUnlock = nil
			u()
		}
	}
	closePrepared := func() {
		for i := range prepared {
			if prepared[i].file != nil {
				_ = prepared[i].file.Close()
				prepared[i].file = nil
			}
		}
		prepared = nil
	}
	reenqueueCanceledPathLocked := func(targetPath string) {
		if isAborted() {
			if w.queue != nil {
				w.queue.PreserveAbortedUnlinkLocked(targetPath)
			}
			return
		}
		if w.opts.Staging == nil || w.queue == nil {
			return
		}
		st := w.opts.Staging
		if m, mok := st.Pending.GetMeta(targetPath); mok && m != nil && m.Kind != staging.PendingConflict && st.Shadow != nil && st.Shadow.Has(targetPath) && !w.queue.HasUncanceledPath(targetPath) {
			if entry := w.queue.pendingEntry(targetPath, false); entry != nil {
				entry.PayloadBaseRev, entry.PayloadBaseRevSet = 0, false
				if enqErr := w.queue.Enqueue(entry); enqErr != nil {
					if errors.Is(enqErr, errLayerRolledBack) || isAborted() {
						w.queue.PreserveAbortedUnlinkLocked(targetPath)
					} else {
						safeLogPrintf("writeback: re-driving %s after failed open unlink: %v", targetPath, enqErr)
					}
				}
			}
		}
	}
	abort = func() {
		hadLock := pathUnlock != nil
		fenced := isAborted()
		if hadLock {
			if fenced {
				if w.queue != nil {
					w.queue.PreserveAbortedUnlinkLocked(p)
					if hasSurvivor && canceledSurvivor {
						w.queue.PreserveAbortedUnlinkLocked(survivor)
					}
				}
			} else {
				reenqueueCanceledPathLocked(p)
				if hasSurvivor && canceledSurvivor {
					reenqueueCanceledPathLocked(survivor)
				}
			}
		}
		releasePathLock()
		releaseUnlinkWatch()
		if hadLock && !fenced && !isAborted() {
			w.submitOrphanedCacheForRollback(p, false)
			if hasSurvivor {
				w.submitOrphanedCacheForRollback(survivor, false)
			}
		}
		closePrepared()
	}
	rollbackFailedCommit := func() {
		fenced := isAborted()
		if fenced {
			if w.queue != nil {
				w.queue.PreserveAbortedUnlinkLocked(p)
				if hasSurvivor && canceledSurvivor {
					w.queue.PreserveAbortedUnlinkLocked(survivor)
				}
			}
		} else {
			reenqueueCanceledPathLocked(p)
			if hasSurvivor && canceledSurvivor {
				reenqueueCanceledPathLocked(survivor)
			}
		}
		releasePathLock()
		releaseUnlinkWatch()
		if !fenced && !isAborted() {
			w.submitOrphanedCacheForRollback(p, false)
			if hasSurvivor {
				w.submitOrphanedCacheForRollback(survivor, false)
			}
		}
		closePrepared()
	}
	acquireLock = func(aborted func() bool) error {
		if aborted != nil {
			extAborted = aborted
		}
		if isAborted() {
			releaseUnlinkWatch()
			return errLayerRolledBack
		}
		if snapshotErr != nil {
			releaseUnlinkWatch()
			return snapshotErr
		}
		if hasSurvivor {
			if err := w.waitUploaderPath(ctx, survivor); err != nil {
				releaseUnlinkWatch()
				return err
			}
		}
		var err error
		releaseUpload, err = w.lockUnlinkUploader(ctx, p)
		if err != nil {
			releaseUnlinkWatch()
			return err
		}
		if hasSurvivor {
			cancelStaleSurvivor := func() {
				if w.opts.Staging == nil || w.opts.Staging.Pending == nil || w.queue == nil {
					return
				}
				srcGen, _, srcConflict, srcLive := w.pendingImageState(p)
				dstGen, _, dstConflict, dstLive := w.pendingImageState(survivor)
				if (srcLive || srcConflict) && (dstLive || dstConflict) && dstGen <= srcGen {
					cancels := w.queue.cancelPathEntries(survivor)
					if len(cancels) > 0 || dstLive {
						canceledSurvivor = true
					}
					for _, cancel := range cancels {
						cancel()
					}
				}
			}
			if w.queue != nil {
				for _, cancel := range w.queue.cancelPathEntries(p) {
					cancel()
				}
				cancelStaleSurvivor()
			}
			pathUnlock = w.lockRenamePaths(p, survivor)
			if w.queue != nil {
				for _, cancel := range w.queue.cancelPathEntries(p) {
					cancel()
				}
				cancelStaleSurvivor()
			}
			if isAborted() {
				if w.queue != nil {
					w.queue.PreserveAbortedUnlinkLocked(p)
					if canceledSurvivor {
						w.queue.PreserveAbortedUnlinkLocked(survivor)
					}
				}
				releasePathLock()
				releaseUnlinkWatch()
				return errLayerRolledBack
			}
			return nil
		}
		const maxUnlinkSnapshotRefreshes = 4
		for refresh := 0; ; refresh++ {
			if w.opts.Staging != nil && w.queue != nil {
				unlock, err := w.queue.AcquireCancelPathLock(p, isAborted)
				if err != nil {
					releaseUnlinkWatch()
					return err
				}
				pathUnlock = unlock
			} else {
				unlock := w.pathLocks.lock(p)
				if isAborted() {
					unlock()
					releaseUnlinkWatch()
					return errLayerRolledBack
				}
				pathUnlock = unlock
			}
			if isAborted() {
				if w.queue != nil {
					w.queue.PreserveAbortedUnlinkLocked(p)
				}
				releasePathLock()
				releaseUnlinkWatch()
				return errLayerRolledBack
			}
			curStamp := w.currentUnlinkContentStamp(p)
			if curStamp == prepStamp || curStamp.hasPending {
				return nil
			}
			if refresh >= maxUnlinkSnapshotRefreshes {
				reenqueueCanceledPathLocked(p)
				releasePathLock()
				releaseUnlinkWatch()
				if !isAborted() {
					w.submitOrphanedCacheForRollback(p, false)
				}
				closePrepared()
				return syscall.EAGAIN
			}
			// A sibling flushed to wbCache or landed an upload on p before
			// pathLocks(p) was acquired; refresh clean-reader snapshots off pathLocks(p).
			reenqueueCanceledPathLocked(p)
			releasePathLock()
			closePrepared()
			prepStamp = w.currentUnlinkContentStamp(p)
			_, prepared, snapshotErr = w.prepareUnlinkSnapshots(ctx, p)
			if snapshotErr != nil {
				releaseUnlinkWatch()
				return snapshotErr
			}
			if isAborted() {
				releaseUnlinkWatch()
				return errLayerRolledBack
			}
		}
	}
	commit = func(aborted func() bool, linearizeNoWAL func() bool) error {
		if aborted != nil {
			extAborted = aborted
		}
		if isAborted() {
			rollbackFailedCommit()
			return errLayerRolledBack
		}
		if hasSurvivor {
			walCommitted := false
			committedStagingTransfer := false
			dropCachedAtSource := false
			needMoveCache := false
			var candidateOldCacheGen uint64
			if w.wbCache != nil {
				if remMeta, ok := w.wbCache.GetMeta(p); ok && remMeta != nil {
					srcPutGen := remMeta.PutGen()
					dstMeta, dstOK := w.wbCache.GetMeta(survivor)
					if dstOK && dstMeta != nil && dstMeta.PutGen() > srcPutGen {
						dropCachedAtSource = true
					} else {
						// Verify wbCache source payload exists before touching
						// Staging so a missing .dat never causes a partial commit.
						if remMeta.Kind != staging.PendingChmod {
							if _, serr := os.Stat(w.wbCache.DatFile(p)); serr != nil {
								rollbackFailedCommit()
								return fmt.Errorf("writeback: staged cache payload for %s unavailable: %w", p, serr)
							}
						}
						needMoveCache = true
						candidateOldCacheGen = remMeta.Generation
					}
				}
			}
			if w.opts.Staging != nil && w.opts.Staging.Pending != nil {
				st := w.opts.Staging
				srcGen, _, srcConflict, srcLive := w.pendingImageState(p)
				dstGen, _, dstConflict, dstLive := w.pendingImageState(survivor)
				switch {
				case (srcLive || srcConflict) && ((!dstLive && !dstConflict) || dstGen <= srcGen):
					fence := renameFence{movedAt: time.Now()}
					if dstGen != 0 {
						fence.preGen = map[string]uint64{survivor: dstGen}
					}
					_, dstConflictNow, dstLiveNow, dstProtected := w.dstProtected(survivor, fence)
					if (dstConflictNow || dstLiveNow) && dstProtected {
						rollbackFailedCommit()
						return fmt.Errorf("writeback: newer image already sits at %s", survivor)
					}
					if isAborted() {
						rollbackFailedCommit()
						return errLayerRolledBack
					}
					if st.Shadow != nil && !st.Shadow.Has(p) {
						rollbackFailedCommit()
						return fmt.Errorf("writeback: staged image of %s has no payload to move to %s", p, survivor)
					}
					var origKind staging.PendingKind
					if origMeta, mok := st.Pending.GetMeta(p); mok && origMeta != nil {
						origKind = origMeta.Kind
					}
					if w.queue != nil {
						for _, cancel := range w.queue.cancelPathEntries(p) {
							cancel()
						}
						if dstConflictNow || dstLiveNow {
							cancels := w.queue.cancelPathEntries(survivor)
							if len(cancels) > 0 || dstLiveNow {
								canceledSurvivor = true
							}
							for _, cancel := range cancels {
								cancel()
							}
						}
					}
					expectedDstGen := uint64(0)
					if dstConflictNow || dstLiveNow {
						expectedDstGen = dstGen
					}
					transfer, ok, terr := st.Pending.BeginConflictTransfer(p, survivor, srcGen, expectedDstGen, st.Shadow)
					if terr != nil || !ok {
						if !isAborted() && srcLive && origKind != staging.PendingConflict {
							st.Pending.RestoreKindIfGeneration(p, srcGen, origKind)
						}
						rollbackFailedCommit()
						if terr != nil {
							return terr
						}
						return fmt.Errorf("writeback: begin survivor transfer %s -> %s failed", p, survivor)
					}
					if !transfer.MovePayloadReversible() {
						transfer.RollbackPrePublish()
						rollbackFailedCommit()
						return fmt.Errorf("writeback: staged image of %s could not move to %s", p, survivor)
					}
					if isAborted() {
						transfer.RollbackPrePublish()
						rollbackFailedCommit()
						return errLayerRolledBack
					}
					if w.queue != nil {
						if _, jerr := w.queue.JournalRenameMarkerLocked(p, isAborted); jerr != nil {
							transfer.RollbackPrePublish()
							rollbackFailedCommit()
							return jerr
						}
					}
					committed, cerr := transfer.CommitReversible()
					if cerr != nil || !committed {
						rollbackFailedCommit()
						if cerr != nil {
							return cerr
						}
						return fmt.Errorf("writeback: survivor transfer %s -> %s lost fence", p, survivor)
					}
					canceledSurvivor = false
					walCommitted = true
					committedStagingTransfer = true
					if srcLive {
						newPendingGen := transfer.PreparedGeneration()
						if isAborted() {
							_, _ = st.Pending.MarkConflictIfGeneration(survivor, newPendingGen)
						} else if w.queue != nil {
							if entry := w.queue.pendingEntry(survivor, false); entry != nil {
								entry.PayloadBaseRev, entry.PayloadBaseRevSet = 0, false
								if enqErr := w.queue.Enqueue(entry); enqErr != nil {
									if errors.Is(enqErr, errLayerRolledBack) || isAborted() {
										_, _ = st.Pending.MarkConflictIfGeneration(survivor, newPendingGen)
									} else {
										safeLogPrintf("writeback: re-driving %s after survivor migration: %v", survivor, enqErr)
									}
								}
							}
						}
					}
				default:
					if w.queue != nil {
						wrote, ferr := w.queue.FinishCancelPathLockedWithAbort(p, false, isAborted)
						if ferr != nil {
							rollbackFailedCommit()
							return ferr
						}
						if wrote {
							walCommitted = true
						}
					}
				}
			}
			if !walCommitted && linearizeNoWAL != nil && !linearizeNoWAL() {
				rollbackFailedCommit()
				return errLayerRolledBack
			}
			if needMoveCache && w.wbCache != nil {
				movedCache = w.wbCache.RenamePending(p, survivor)
				if !movedCache {
					if !committedStagingTransfer {
						rollbackFailedCommit()
						return fmt.Errorf("writeback: moving staged cache %s -> %s failed", p, survivor)
					}
					dropCachedAtSource = true
				} else {
					oldCacheGen = candidateOldCacheGen
					if survMeta, sok := w.wbCache.GetMeta(survivor); sok && survMeta != nil {
						newCacheGen = survMeta.Generation
					}
				}
			}
			if canceledSurvivor {
				reenqueueCanceledPathLocked(survivor)
				canceledSurvivor = false
			}
			if w.queue != nil {
				w.queue.RenameTerminalFailure(p, survivor, nil)
			}
			if w.wbCache != nil {
				if dropCachedAtSource {
					w.wbCache.Remove(p)
				}
				w.wbCache.RekeyViewLoss(p, survivor)
			}
			w.forgetLanded(p)
			return nil
		}

		// No surviving hardlink: persist WAL JournalUnlink / shadow cancel
		// BEFORE mutating handles or snapshots in memory. Pin any pre-existing
		// staged shadow BEFORE FinishCancelPathLockedWithAbort so a destructive
		// WAL fallback retires (rather than deletes) its backing fd for open
		// clean readers.
		w.regMu.Lock()
		hasLiveBefore := len(w.liveByPath[p]) > 0
		w.regMu.Unlock()

		var (
			prePin          staging.PinGen
			prePinned       bool
			preContentGen   staging.ContentGen
			hadPendingImage bool
			walCommitted    bool
		)
		if w.opts.Staging != nil && w.queue != nil {
			st := w.opts.Staging
			if _, ok := st.Pending.GetMeta(p); ok && st.Shadow != nil && st.Shadow.Has(p) {
				hadPendingImage = true
				preContentGen = st.Shadow.EnsureActiveGeneration(p)
				if hasLiveBefore {
					prePin, prePinned = st.Shadow.PinIfExists(p)
				}
			}
			var err error
			walCommitted, err = w.queue.FinishCancelPathLockedWithAbort(p, hasLiveBefore, isAborted)
			if err != nil {
				if prePinned {
					st.Shadow.Unpin(prePin)
				}
				rollbackFailedCommit()
				return err
			}
		}
		if !walCommitted && linearizeNoWAL != nil && !linearizeNoWAL() {
			if prePinned && w.opts.Staging != nil && w.opts.Staging.Shadow != nil {
				w.opts.Staging.Shadow.Unpin(prePin)
			}
			rollbackFailedCommit()
			return errLayerRolledBack
		}

		hasStagedShadow := hadPendingImage
		stagedGen := preContentGen
		if !hasStagedShadow && w.opts.Staging != nil && w.queue != nil {
			st := w.opts.Staging
			if _, ok := st.Pending.GetMeta(p); ok && st.Shadow != nil && st.Shadow.Has(p) {
				hasStagedShadow = true
				stagedGen = st.Shadow.EnsureActiveGeneration(p)
			}
		}

		for i := range prepared {
			snap := prepared[i]
			h := snap.h
			baseRev := snap.baseRev
			h.mu.Lock()
			if h.closed || h.buf != nil || h.dirty || h.mutSeq != snap.seq || hasStagedShadow {
				h.mu.Unlock()
				if snap.file != nil {
					_ = snap.file.Close()
				}
				continue
			}
			if snap.file != nil {
				h.pendingFile, h.pendingFileSize = snap.file, snap.size
				h.mu.Unlock()
				continue
			}
			if h.pendingImage == nil {
				h.pendingImage = snap.buf
			}
			h.mu.Unlock()
			if snap.staged && snap.size > 0 && !hasStagedShadow && w.opts.Staging != nil && w.opts.Staging.Shadow != nil {
				st := w.opts.Staging
				if werr := st.Shadow.WriteFull(p, snap.buf, baseRev); werr != nil {
					// Clean up any partial shadow file so Shadow.PendingBytes()
					// never blocks view switches; h.pendingImage serves reads.
					st.Shadow.Remove(p)
				} else {
					hasStagedShadow = true
					stagedGen = st.Shadow.EnsureActiveGeneration(p)
				}
			}
		}
		prepared = nil

		// Linearize handle anonymous marking + shadow pinning under regMu so a
		// concurrent last-handle Release (untrackAndLast under regMu) cannot
		// miss dropUnlinkedShadow or drop the shadow before we pin it.
		var (
			dropOrphanedLocal bool
			unpinUnusedPrePin bool
		)
		w.regMu.Lock()
		liveSet := w.liveByPath[p]
		if len(liveSet) > 0 {
			for h := range liveSet {
				h.mu.Lock()
				if !h.unlinked && !h.closed && h.path == p {
					h.unlinked = true
					h.wakeStageNameWaitersLocked()
				}
				h.mu.Unlock()
			}
			if hasStagedShadow && w.opts.Staging != nil && w.opts.Staging.Shadow != nil {
				pin := w.unlinkedShadowPinFor(p)
				if pin == 0 {
					if prePinned {
						pin = prePin
					} else {
						pin = w.opts.Staging.Shadow.Pin(p)
					}
				} else if prePinned && pin != prePin {
					unpinUnusedPrePin = true
				}
				w.recordUnlinkedSnapshot(p, stagedGen, pin)
			} else {
				unpinUnusedPrePin = prePinned
				w.recordUnlinkedSnapshot(p, 0, 0)
			}
		} else {
			unpinUnusedPrePin = prePinned
			dropOrphanedLocal = true
		}
		w.regMu.Unlock()

		if unpinUnusedPrePin && w.opts.Staging != nil && w.opts.Staging.Shadow != nil {
			w.opts.Staging.Shadow.Unpin(prePin)
		}
		if w.opts.Staging != nil {
			if dropOrphanedLocal && w.opts.Staging.Shadow != nil {
				if stagedGen != 0 {
					w.opts.Staging.Shadow.RemoveIfGeneration(p, stagedGen)
				} else {
					w.opts.Staging.Shadow.Remove(p)
				}
			}
			// Anonymous handles read strictly via unlinkedShadowPin (ReadAtGen),
			// never via PendingIndex; keeping Pending[p] alive wedges view
			// switches and corrupts same-name recreation.
			if w.opts.Staging.Pending != nil {
				w.opts.Staging.Pending.Remove(p)
			}
		}
		if w.wbCache != nil {
			w.wbCache.Remove(p)
		}
		w.forgetLanded(p)
		return nil
	}
	finalize = func() {
		w.uploader.CancelQueued(p)
		if hasSurvivor && movedCache && oldCacheGen != 0 && newCacheGen != 0 {
			w.regMu.Lock()
			cands := make([]*bufferingHandle, 0, len(w.liveByPath[survivor]))
			for cand := range w.liveByPath[survivor] {
				cands = append(cands, cand)
			}
			w.regMu.Unlock()
			for _, cand := range cands {
				cand.mu.Lock()
				if cand.path == survivor && cand.stagedCacheGen == oldCacheGen {
					cand.stagedCacheGen = newCacheGen
				}
				cand.mu.Unlock()
			}
		}
		releasePathLock()
		releaseUnlinkWatch()
		if hasSurvivor && movedCache && !isAborted() && w.uploader != nil && !w.hasUnclosedStagedCacheOwner(survivor) {
			w.uploader.Submit(survivor)
		}
	}
	return acquireLock, commit, finalize, abort
}

// PreparePathUnlink captures live readers and waits for active transfers
// before the facade decides whether the name may be removed. Clean-handle
// snapshots are buffered locally until commit so a lease-loss rejection never
// leaves stale snapshots installed on handles that must continue serving live
// writes.
func (w *Writeback) PreparePathUnlink(p string, hasSurvivor bool) func(bool) error {
	survivor := ""
	if hasSurvivor && w.survivorOf != nil {
		survivor, _ = w.survivorOf(p)
	}
	acquireLock, commit, finalize, abort := w.PrepareOpenUnlink(context.Background(), p, survivor)
	return func(doCommit bool) error {
		if !doCommit {
			abort()
			return errLayerRolledBack
		}
		if err := acquireLock(nil); err != nil {
			abort()
			return err
		}
		if err := commit(nil, nil); err != nil {
			return err
		}
		finalize()
		return nil
	}
}

type unlinkContentStamp struct {
	watchSeq       uint64
	queueCommitSeq uint64
	pendingGen     uint64
	hasPending     bool
	cacheGen       uint64
	hasCache       bool
}

func (w *Writeback) currentUnlinkContentStamp(p string) unlinkContentStamp {
	st := unlinkContentStamp{watchSeq: w.currentUnlinkWatchSeq(p)}
	if w.queue != nil {
		st.queueCommitSeq = w.queue.CommitSeq(p)
	}
	if w.opts.Staging != nil && w.opts.Staging.Pending != nil {
		if m, ok := w.opts.Staging.Pending.GetMeta(p); ok && m != nil {
			st.hasPending = true
			st.pendingGen = m.Generation
		}
	}
	if w.wbCache != nil {
		if m, ok := w.wbCache.GetMeta(p); ok && m != nil {
			st.hasCache = true
			st.cacheGen = m.PutGen()
		}
	}
	return st
}

type preparedUnlinkSnapshot struct {
	h       *bufferingHandle
	seq     uint64
	baseRev int64
	buf     []byte
	file    *os.File
	size    int64
	staged  bool
}

func (w *Writeback) prepareUnlinkSnapshots(ctx context.Context, p string) ([]*bufferingHandle, []preparedUnlinkSnapshot, error) {
	snapCtx, cancel := w.withUnlinkSnapTimeout(ctx)
	defer cancel()

	var clean []cleanSnapTarget
	var handles []*bufferingHandle
	var submitting []chan struct{}
	w.liveSet.Range(func(key, _ any) bool {
		h := key.(*bufferingHandle)
		h.mu.Lock()
		if h.path == p {
			if h.submitDone != nil {
				submitting = append(submitting, h.submitDone)
			}
			if !h.unlinked {
				handles = append(handles, h)
				if h.buf == nil && (!h.isNew || h.reopenedNoCreat) && !h.dirty && h.pendingImage == nil && h.pendingFile == nil && h.pendingShadowGen == 0 {
					clean = append(clean, cleanSnapTarget{
						h:        h,
						path:     h.path,
						baseRev:  h.baseRev,
						baseSize: h.baseSize,
						objGen:   h.objGen,
						inner:    h.inner,
					})
				}
			}
		}
		h.mu.Unlock()
		return true
	})
	for _, ch := range submitting {
		select {
		case <-ch:
		case <-snapCtx.Done():
			return nil, nil, snapCtx.Err()
		}
	}
	var prepared []preparedUnlinkSnapshot
	var firstErr error
	for _, t := range clean {
		if err := snapCtx.Err(); err != nil {
			if firstErr == nil {
				firstErr = err
			}
			break
		}
		staged := w.opts.Staging != nil
		if staged && w.opts.Staging.Pending.HasPending(t.path) {
			continue
		}
		size := w.liveObjectSizeForTarget(snapCtx, t)
		if size < 0 {
			continue
		}
		if t.inner == nil && w.opts.Client == nil {
			if _, hasStaged := w.stagedImage(t.path, size); !hasStaged {
				if sib, _ := w.newestBufferedSiblingByObj(t.objGen, t.h); sib == nil {
					continue
				}
			}
		}
		t.h.mu.Lock()
		seq, baseRev, stillClean := t.h.mutSeq, t.h.baseRev, t.h.buf == nil && !t.h.dirty && t.h.path == t.path && !t.h.unlinked
		t.h.mu.Unlock()
		if !stillClean {
			continue
		}
		buf, file, err := w.captureSnapshotForTarget(snapCtx, t, size)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		prepared = append(prepared, preparedUnlinkSnapshot{
			h: t.h, seq: seq, baseRev: baseRev, buf: buf, file: file, size: size, staged: staged,
		})
	}
	return handles, prepared, firstErr
}

// SetSurvivorLookup wires the facade's hardlink-alias probe.
func (w *Writeback) SetSurvivorLookup(fn func(path string) (string, bool)) { w.survivorOf = fn }

// SetInodeTable wires the facade's identity table (alias-truncate sync).
func (w *Writeback) SetInodeTable(t fs.InodeTable) { w.inodes = t }

// SetRemoteOpRecorder wires the facade-owned remote-op perf feed: the
// commit queue's and uploader's HTTP observations flow into the mount
// counters (v1 perfRecordRemote).
func (w *Writeback) SetRemoteOpRecorder(fn func(name string, err error, dur time.Duration, bytes uint64)) {
	w.perfShim.setForward(fn)
}

// smallFileShadowThreshold is the cached-I/O cutoff (v1): handles of bases
// at or above it open DIRECT_IO so the kernel never page-caches a file the
// shadow plane owns.
const smallFileShadowThreshold = 64 << 20

// isSQLiteDirectIOPath approximates v1's predicate: a sqlite main database
// (a same-path sidecar is open) or a persistent journal path opens
// DIRECT_IO — the kernel must not cache pages of a file whose sidecar
// traffic can change the image underneath.
func (w *Writeback) isSQLiteDirectIOPath(path string) bool {
	base := baseNameOf(path)
	if strings.HasSuffix(base, "-journal") {
		return true
	}
	stem := strings.TrimSuffix(base, extOf(base))
	if stem == "" {
		return false
	}
	dir := strings.TrimSuffix(path, base)
	found := false
	w.liveSet.Range(func(key, v any) bool {
		h, ok := key.(*bufferingHandle)
		if !ok {
			return true
		}
		// Identity comes from the lock-free registry snapshot: a bare
		// h.path read races a concurrent rename retarget's write under
		// h.mu (found by -race in the release-registry suite).
		info, iok := v.(*handleInfo)
		if !iok {
			info = h.infoSnapshot()
		}
		hp := info.path
		for _, suffix := range []string{"-wal", "-shm", "-journal"} {
			if hp == dir+stem+suffix {
				found = true
				return false
			}
		}
		return true
	})
	return found
}

func baseNameOf(p string) string {
	if i := strings.LastIndexByte(p, '/'); i >= 0 {
		return p[i+1:]
	}
	return p
}

func extOf(base string) string {
	if i := strings.IndexByte(base, '.'); i > 0 {
		return base[i:]
	}
	return ""
}

// openDirectIO reports whether a freshly opened handle should reply
// FOPEN_DIRECT_IO (v1 remoteOpenFlagsForHandle): sqlite-coherent paths,
// shadow-backed staged images, and WRITABLE opens of a base at or above
// the 64MB threshold. v1 gated the size rule on a buffer-backed handle
// (fh.Dirty != nil); applying it to read-only opens too dropped the page
// cache for every large file, so a kernel-warm re-read went through FUSE
// instead of the page cache.
func (w *Writeback) openDirectIO(path string, flags uint32, baseSize int64) bool {
	if w.isSQLiteDirectIOPath(path) {
		return true
	}
	if w.opts.Staging != nil && w.opts.Staging.Pending.HasPending(path) {
		return true
	}
	if flags&(uint32(syscall.O_WRONLY)|uint32(syscall.O_RDWR)) == 0 {
		return false
	}
	return baseSize >= smallFileShadowThreshold
}

// nextMutSeq stamps a handle mutation with the mount-wide ordering epoch
// (v1 fs.dirtySeq): whichever local image carries the highest epoch is the
// inode's newest uncommitted truth, regardless of which fd produced it.
func (w *Writeback) nextMutSeq() uint64 {
	return w.mutEpoch.Add(1)
}

// Queue exposes the commit queue for the mount's queue-stats probe.
func (w *Writeback) Queue() *CommitQueue { return w.queue }

// QueuePendingStats reports the queue's pending depth and bytes for the
// facade's drain snapshot (nil queue answers zero).
func (w *Writeback) QueuePendingStats() (int, int64) {
	if w.queue == nil {
		return 0, 0
	}
	return w.queue.PendingStats()
}

// UploaderSnapshot reports the .dat/.meta track depths for the
// continuous-perf queue sample (nil-safe).
func (w *Writeback) UploaderSnapshot() (queued, inFlight int) {
	if w.uploader != nil {
		snap := w.uploader.Snapshot()
		return snap.Queued, snap.InFlight
	}
	return 0, 0
}

// DrainSnapshot reports write-plane depths across handles, commit queue, and
// the write-back cache uploader for `drive9 mount drain` observability.
func (w *Writeback) DrainSnapshot() (dirtyHandles, queuePending, queueInFlight, queueDelayed, queueConflicts int, queueBytes int64, uploaderQueued, uploaderInFlight, uploaderCached int, uploaderCachedBytes int64) {
	dirtyHandles = w.DirtyHandleCount()
	if w.queue != nil {
		qs := w.queue.Snapshot()
		queuePending = qs.Pending
		queueBytes = qs.Bytes
		queueInFlight = qs.InFlight
		queueDelayed = qs.Delayed
		queueConflicts = qs.Conflicts
	}
	if w.uploader != nil {
		us := w.uploader.Snapshot()
		uploaderQueued = us.Queued
		uploaderInFlight = us.InFlight
		uploaderCached = us.Cached
		uploaderCachedBytes = us.CachedBytes
	} else if w.wbCache != nil {
		uploaderCached, uploaderCachedBytes, _ = w.wbCache.PendingSummary()
	}
	return
}

// DirtyHandleCount reports open buffering handles with uncommitted images
// (v1 dirty-inode accounting for the continuous-perf queue sample).
func (w *Writeback) DirtyHandleCount() int {
	n := 0
	// liveSet keys on the handle (the value is the identity snapshot).
	w.liveSet.Range(func(key, _ any) bool {
		if h, ok := key.(*bufferingHandle); ok {
			h.mu.Lock()
			if h.dirty {
				n++
			}
			h.mu.Unlock()
		}
		return true
	})
	return n
}

// SetBypassArmer wires the facade-owned bypass table (Context.Bypass).
func (w *Writeback) SetBypassArmer(a fs.CacheBypassArmer) { w.bypass = a }

// ReexecRefusal ports the v1 writeback re-exec gates: queued/in-flight/
// delayed/conflicted commits, uploader work, staged pending entries, and
// resident shadow bytes all hold state a re-exec would lose. (The v1
// journal uncommitted-frame gate is subsumed by the pending-index count —
// the index is the reconciled view of the replayed journal.)
func (w *Writeback) ReexecRefusal() (string, int) {
	if w == nil {
		return "", 0
	}
	if w.queue != nil {
		if snap := w.queue.Snapshot(); snap.Pending > 0 || snap.InFlight > 0 || snap.Delayed > 0 || snap.Conflicts > 0 {
			return "commit_queue_pending", snap.Pending + snap.InFlight + snap.Delayed + snap.Conflicts
		}
	}
	if w.uploader != nil {
		if snap := w.uploader.Snapshot(); snap.Queued > 0 || snap.InFlight > 0 || snap.Cached > 0 {
			return "uploader_queued", snap.Queued + snap.InFlight + snap.Cached
		}
	}
	if w.opts.Staging != nil {
		if w.opts.Staging.Pending != nil {
			if n := w.opts.Staging.Pending.Count(); n > 0 {
				return "pending_index", n
			}
		}
		if w.opts.Staging.Shadow != nil {
			if n := w.opts.Staging.Shadow.PendingBytes(); n > 0 {
				return "shadow_store", int(n)
			}
		}
	}
	return "", 0
}

func normalizePathNFCIfValid(p string) string {
	if p == "" || p == "/" || !utf8.ValidString(p) || norm.NFC.IsNormalString(p) {
		return p
	}
	return norm.NFC.String(p)
}

func normalizeOpNFC(op *fs.Op) *fs.Op {
	if op == nil {
		return nil
	}
	p1 := normalizePathNFCIfValid(op.Path)
	p2 := normalizePathNFCIfValid(op.Path2)
	if p1 == op.Path && p2 == op.Path2 {
		return op
	}
	cp := *op
	cp.Path = p1
	cp.Path2 = p2
	return &cp
}

// Do implements fs.Handler.
func (w *Writeback) Do(ctx context.Context, op *fs.Op, next fs.Next) (fs.Result, error) {
	op = normalizeOpNFC(op)
	if w.fencesMutation(op) {
		return fs.Result{}, errLayerRolledBack
	}
	result, err := w.dispatch(ctx, op, next)
	if err == nil && w.fencesMutation(op) {
		// A slow operation crossed lease loss. A rejected open will never get a kernel Release.
		fs.ReleaseRejectedOpen(ctx, result.Handle)
		return fs.Result{}, errLayerRolledBack
	}
	return result, err
}

func (w *Writeback) fencesMutation(op *fs.Op) bool {
	return w.rolledBack.Load() && op.MutatesFile()
}

func (w *Writeback) dispatch(ctx context.Context, op *fs.Op, next fs.Next) (fs.Result, error) {
	switch op.Kind {
	case fs.OpLookup, fs.OpGetAttr:
		// pendingIndex overlay: a lazily created file exists from Create
		// until its commit boundary, so path resolutions against the open
		// file (git's chmod on .git/config.lock, a competing stat) answer
		// locally instead of ENOENT against a remote that has not seen it.
		for h := w.handleFor(op.Path); h != nil; {
			h.mu.Lock()
			closed := h.closed
			if !closed && !h.unlinked && h.isNew {
				size := h.baseSize
				if h.buf != nil {
					size = h.buf.Size()
				}
				mode, hasMode := h.attrModeLocked()
				h.mu.Unlock()
				return modeResult(modeOr644(mode, hasMode), size), nil
			}
			h.mu.Unlock()
			if closed {
				if nextH := w.handleFor(op.Path); nextH != h {
					h = nextH
					continue
				}
			}
			break
		}
		// A staged-but-not-landed image is newer than anything the remote can
		// serve: answer with its pending size/mode. A PendingOverwrite without
		// a pending mode must NOT answer — the remote still owns the mode, and
		// a default 0644 reply would clobber it (chmod/12: chmod 0777, write,
		// fstat → 0644).
		if attr, ok := w.pendingAttr(op.Path); ok {
			return fs.Result{Attr: &attr}, nil
		}
		if w.exclusiveAsyncNS() {
			if mode, ok := w.asyncNS.IsPendingDir(op.Path); ok {
				return fs.Result{Attr: &fs.Attr{Kind: fs.KindDir, Mode: mode}}, nil
			}
			if w.asyncNS.IsTombstoned(op.Path) {
				return fs.Result{}, fs.ErrNotFound
			}
		}
		if op.Path != "/" {
			if _, cerr := pathutil.Canonicalize(op.Path); cerr != nil {
				return fs.Result{}, fs.ErrNotFound
			}
		}
		chmodTok := w.asyncNS.BeginChmodStat(op.Path)
		res, err := next(ctx, op)
		chmodMode, hasChmodMode := w.asyncNS.EndChmodStat(chmodTok)
		if err == nil && res.Attr != nil {
			// An overwrite without a pending mode cannot synthesize the
			// whole attr (the remote owns the mode), but its SIZE is newer
			// than the remote row until the commit lands. The namespace
			// cache used to carry that write-time size; with stat
			// revalidation the close-time commit race would otherwise pin
			// the pre-write size for the whole attr TTL (append is 20 on
			// the mount, 22 remotely).
			if meta, ok := w.pendingImageMeta(op.Path); ok && res.Attr.Kind != fs.KindDir {
				res.Attr.Size = meta.Size
			}
			// #984 stat visibility: a live writer's uncommitted image —
			// an fd-truncate's new size above all — is the path's newest
			// truth; the remote row underneath still describes the
			// pre-mutation image until the commit boundary (v1
			// dirtyHandleSize). Hardlink aliases resolve the writer
			// through the inode.
			if size, ok := w.liveDirtySizeForInode(0, op.Path); ok {
				res.Attr.Size = size
			}
			if hasChmodMode {
				res.Attr.Mode = (res.Attr.Mode &^ 0o7777) | (chmodMode & 0o7777)
			}
			return res, err
		}
		if err == nil || !fs.IsNotFound(err) {
			return res, err
		}
		// A just-landed commit our own replica lag can hide: the chain stat
		// 404'd against a converging replica. Rescue from the landed table
		// instead of letting the miss poison the namespace cache with a
		// negative row (close/write-sync's ENOENT source). Rescue-only — a
		// successful remote stat always wins, and paths deleted after their
		// landing drop out of the table at unlink/rename.
		if attr, ok := w.landedAttr(op.Path); ok {
			if w.asyncNS != nil {
				if mode, ok := w.asyncNS.PendingChmod(op.Path); ok {
					attr.Mode = (attr.Mode &^ 0o7777) | (mode & 0o7777)
				}
			}
			return fs.Result{Attr: &attr}, nil
		}
		return res, err
	case fs.OpList:
		if w.exclusiveAsyncNS() {
			if w.asyncNS.IsTombstoned(op.Path) {
				return fs.Result{}, fs.ErrNotFound
			}
			if _, remoteMayExist, ok := w.asyncNS.PendingDirState(op.Path); ok {
				if !remoteMayExist {
					entries := w.overlayAsyncNSList(op.Path, nil)
					entries = w.overlayPendingListAttrs(op.Path, entries)
					return fs.Result{Entries: entries}, nil
				}
				// A child upload may have already materialized the directory
				// remotely and removed its staged metadata from wbCache; query
				// the remote so landed children stay visible, falling back to
				// local overlays only if the directory still returns 404.
				res, err := next(ctx, op)
				if err != nil {
					if fs.IsNotFound(err) {
						entries := w.overlayAsyncNSList(op.Path, nil)
						entries = w.overlayPendingListAttrs(op.Path, entries)
						return fs.Result{Entries: entries}, nil
					}
					return res, err
				}
				res.Entries = w.overlayAsyncNSList(op.Path, res.Entries)
				res.Entries = w.overlayPendingListAttrs(op.Path, res.Entries)
				return res, nil
			}
		}
		res, err := next(ctx, op)
		if err != nil {
			return res, err
		}
		if w.exclusiveAsyncNS() {
			res.Entries = w.overlayAsyncNSList(op.Path, res.Entries)
		}
		// v1/#918 resolve-dirty-and-pending-before-publication: a listing
		// row describes the remote image, but a file whose newest image is
		// still staged or live in a writer's buffer must not publish that
		// stale size/mode through READDIRPLUS — the stat path answers from
		// pendingAttr, and a listing that races a cache invalidation would
		// otherwise serve the pre-write image while the commit is in
		// flight.
		res.Entries = w.overlayPendingListAttrs(op.Path, res.Entries)
		return res, nil
	case fs.OpMkdir:
		canonDir, cerr := pathutil.CanonicalizeDir(op.Path)
		if cerr != nil {
			return fs.Result{}, syscall.EINVAL
		}
		if canonDir != "/" {
			canonDir = strings.TrimSuffix(canonDir, "/")
		}
		op.Path = canonDir
		if w.exclusiveAsyncNS() {
			return w.handleExclusiveAsyncMkdir(ctx, op, canonDir, next)
		}
		return next(ctx, op)
	case fs.OpMknod, fs.OpSymlink:
		canon, cerr := pathutil.Canonicalize(op.Path)
		if cerr != nil {
			return fs.Result{}, syscall.EINVAL
		}
		op.Path = canon
		if w.exclusiveAsyncNS() {
			if err := w.asyncNS.WaitPath(ctx, op.Path); err != nil {
				return fs.Result{}, mapErr(err)
			}
			res, err := next(ctx, op)
			if err == nil {
				w.asyncNS.ClearTombstone(op.Path)
				w.asyncNS.MarkAncestorsRemoteMayExist(op.Path)
			}
			return res, err
		}
		return next(ctx, op)
	case fs.OpCreate:
		flags := op.Flags
		if flags&uint32(syscall.O_CREAT) != 0 {
			canon, cerr := pathutil.Canonicalize(op.Path)
			if cerr != nil {
				return fs.Result{}, syscall.EINVAL
			}
			op.Path = canon
			if flags&uint32(syscall.O_EXCL) != 0 && (w.hasLiveUnlandedCreate(op.Path) || w.hasPendingNewState(op.Path)) {
				return fs.Result{}, syscall.EEXIST
			}
			if w.exclusiveAsyncNS() {
				if _, isDir := w.asyncNS.IsPendingDir(op.Path); isDir {
					if flags&uint32(syscall.O_EXCL) != 0 {
						return fs.Result{}, syscall.EEXIST
					}
					return fs.Result{}, syscall.EISDIR
				}
			}
		}
		// A writable reopen (especially append) can restage the recovered
		// bytes and mode as a fresh Put, losing their recovery provenance.
		if op.MutatesFile() && w.recoveredModeConflict(op.Path, false) {
			return fs.Result{}, client.ErrResourceMismatch
		}
		// When an active unlanded creation (PendingNew / live bufferingHandle)
		// owns op.Path and has not yet been flushed to wbCache (or carries
		// newer dirty bytes), a second open without O_CREAT (O_RDONLY,
		// O_WRONLY, O_RDWR, with O_TRUNC or O_APPEND) must materialize/serve
		// locally instead of falling through to a remote 404 ENOENT or
		// blocking open(2) on a synchronous remote PUT.
		if flags&uint32(syscall.O_CREAT) == 0 {
			if res, ok, lerr := w.openLiveUnlandedHandle(ctx, op); lerr != nil {
				return fs.Result{}, lerr
			} else if ok {
				return res, nil
			}
		}
		// A re-open whose newest image is still staged locally must serve that
		// image, not probe the remote and wait for the previous upload. v1
		// loaded the write-back cache here; #1026 dropped it, so append/reopen
		// paid a 404 HEAD plus waitPathCommit/UploadSync per close.
		if res, ok := w.openPendingWritable(op); ok {
			return res, nil
		}
		exclusiveCreate := op.KernelCreate() && flags&uint32(syscall.O_EXCL) != 0
		if exclusiveCreate && !w.canDeferExclusiveCreate(flags, op.Mode) {
			return w.createExclusive(ctx, op, next)
		}
		waitedForCommit := false
		isWritableOpen := flags&(uint32(syscall.O_WRONLY)|uint32(syscall.O_RDWR)) != 0 ||
			flags&uint32(syscall.O_TRUNC) != 0
		if !op.KernelCreate() && flags&uint32(syscall.O_CREAT) == 0 && flags&uint32(syscall.O_APPEND) != 0 &&
			w.uploader != nil && w.wbCache != nil {
			// The fast path declined a PendingOverwrite. Do not let the
			// ordinary HEAD-open capture its pre-upload base: land the
			// pending image synchronously (this also covers a queued upload
			// that has not acquired the worker gate yet), then open the
			// committed remote revision.
			if meta, ok := w.wbCache.GetMeta(op.Path); ok && meta != nil && meta.Kind != staging.PendingNew {
				if err := w.uploader.UploadSync(ctx, op.Path); err != nil && !w.uploader.IsLedgerOwnedError(err) {
					return fs.Result{}, mapErr(err)
				}
				waitedForCommit = true
				if op.OpenAttr != nil {
					cp := *op
					cp.OpenAttr = nil
					op = &cp
				}
			}
		}
		if isWritableOpen {
			// Settle any active overwrite staged under a sibling hardlink
			// alias (different localPath key) before probing this path's base
			// revision; same-path active overwrites bind cache lineage below
			// without blocking open(2).
			fileIno := w.fileInoOf(op.Path, op.Ino, !op.KernelCreate() && flags&uint32(syscall.O_CREAT) == 0)
			landedAlias, err := w.landSiblingAliasOverwriteForWrite(ctx, fileIno, op.Path)
			if err != nil {
				return fs.Result{}, err
			}
			if landedAlias {
				waitedForCommit = true
			}
			if landedAlias && op.OpenAttr != nil {
				cp := *op
				cp.OpenAttr = nil
				op = &cp
			}
		}
		preOverwrite := w.snapshotPendingOverwrite(op.Path, isWritableOpen)
		if flags&uint32(syscall.O_CREAT) == 0 {
			// Read-visibility across fds (v1 flushPendingWriteBack): a
			// live writer's image exists only in its buffer — a second
			// opener would wrap the stale remote base and read past the
			// writer's bytes (git's index-pack preads the tmp_pack a
			// concurrent fd just wrote). Flush the writer BEFORE checking
			// pendingAttr/hasPendingLocalState so the pending serve below
			// immediately sees the staged image and updated size.
			if h := w.dirtyLiveWriterAtPath(op.Path, nil); h != nil && op.Flags&uint32(syscall.O_ACCMODE) == uint32(syscall.O_RDONLY) && !w.rolledBack.Load() {
				if ferr := h.Flush(ctx); ferr != nil {
					if errors.Is(ferr, errLayerRolledBack) && w.rolledBack.Load() {
						return w.dispatch(ctx, op, next)
					}
					// The flush is what makes the writer's newest bytes
					// visible to this read; continuing would serve the
					// stale remote image as success (ENOSPC staging, a
					// failed journal append, an upload error).
					return fs.Result{}, ferr
				}
			}
			// v1 close-to-open: a read-only re-open of a path whose image
			// has not landed serves the pending bytes — the kernel's LOOKUP
			// already answered from the pending overlay and v1's open never
			// re-stat the remote. Waiting out the async landing instead
			// turns a slow upload into an open failure (open/25: a 2GiB
			// spill re-opened before the stream lands).
			if flags&uint32(syscall.O_ACCMODE) == uint32(syscall.O_RDONLY) {
				if w.rolledBack.Load() {
					if writer := w.handleFor(op.Path); writer != nil {
						if res, claimed, err := writer.openFencedReader(ctx, op, next); claimed {
							return res, err
						}
					}
				}
				if attr, ok := w.pendingAttr(op.Path); ok {
					h := &bufferingHandle{w: w, path: op.Path, flags: op.Flags,
						objGen:   w.activeObjGenAtPath(op.Path),
						baseSize: attr.Size, forceSync: hasSyncOpenFlag(op.Flags),
						pendingImage:     w.capturePendingImage(op.Path),
						pendingShadowGen: w.pinPendingShadow(op.Path)}
					// The handle serves this pending generation's image, so a
					// later staging through it contains that generation — and
					// only it.
					if meta, track := w.pendingMetaTrack(op.Path); meta != nil {
						h.bindPendingImage(meta, track)
					}
					if pb, ok := w.pendingBaseRevOf(op.Path); ok {
						h.baseRev = pb
					}
					w.track(h)
					attrCopy := attr
					return fs.Result{Attr: &attrCopy, Handle: h}, nil
				}
				// An overwrite's pending image owns the path too: its
				// .dat/shadow bytes are what a re-open must read — pinning
				// the remote instead races the async landing (a checksum
				// spanning the landing mixes the old and new images; the
				// tier-transition 8MiB smoke row). pendingAttr declines
				// mode-less overwrites for LOOKUP replies; reads do not
				// need the mode.
				if w.hasPendingLocalState(op.Path) {
					size := int64(0)
					meta, track := w.pendingMetaTrack(op.Path)
					if meta != nil {
						size = meta.Size
					}
					shadowGen := w.pinPendingShadow(op.Path)
					image := w.capturePendingImage(op.Path)
					if image != nil || shadowGen != 0 {
						h := &bufferingHandle{w: w, path: op.Path, flags: op.Flags,
							objGen:   w.activeObjGenAtPath(op.Path),
							baseSize: size, forceSync: hasSyncOpenFlag(op.Flags),
							pendingImage: image, pendingShadowGen: shadowGen}
						// Same fence as the pendingAttr open above: the
						// captured image IS this generation's content.
						if meta != nil {
							h.bindPendingImage(meta, track)
						}
						if pb, ok := w.pendingBaseRevOf(op.Path); ok {
							h.baseRev = pb
						}
						w.track(h)
						return fs.Result{Attr: &fs.Attr{Kind: fs.KindFile, Mode: 0o644, Size: size}, Handle: h}, nil
					}
					if shadowGen != 0 && w.opts.Staging != nil {
						w.opts.Staging.Shadow.Unpin(shadowGen)
					}
				}
			}
			if w.exclusiveAsyncNS() && w.asyncNS.IsTombstoned(op.Path) && !w.hasPendingLocalState(op.Path) {
				return fs.Result{}, fs.ErrNotFound
			}
			if w.asyncNS != nil && isWritableOpen && w.asyncNS.HasActiveChmod(op.Path) {
				if err := w.asyncNS.WaitExactPathIgnoringChmodFailures(ctx, op.Path); err != nil {
					return fs.Result{}, mapErr(err)
				}
			}
			// pending-cache visibility (plain opens too): a path flushed
			// into the async queue but not yet landed waits for its own
			// image before the chain below stats it. When extent takeover
			// is active, writable opens also wait on queued overwrites that
			// may promote a placeholder onto extent layout.
			if w.queue != nil && w.queue.HasPath(op.Path) {
				_, serr := w.opts.Client.StatCtx(ctx, w.remotePath(op.Path))
				if client.IsNotFound(serr) || (w.opts.ExtentOpener != nil && flags&uint32(syscall.O_WRONLY|syscall.O_RDWR) != 0) {
					if !w.waitPathCommitCtx(ctx, op.Path) {
						return fs.Result{}, fs.StatusErrorOf(gofuse.EAGAIN)
					}
					waitedForCommit = true
				}
			}
			// Same visibility for the .dat/.meta track: a staged image is
			// this mount's own file — land it instead of letting the chain
			// below stat a remote that has not seen it (v1: read-only
			// re-opens of a lagging close read the pending bytes, never a
			// 404). Ledger-owned paths are exempt: the pair under the
			// ledger entry may be a superseded image, and the queue's own
			// recovery owns the landing.
			if w.wbCache != nil && w.uploader != nil &&
				(w.opts.Staging == nil || !w.opts.Staging.Pending.HasPending(op.Path)) {
				if _, ok := w.wbCache.GetMeta(op.Path); ok {
					if _, serr := w.opts.Client.StatCtx(ctx, w.remotePath(op.Path)); serr != nil && client.IsNotFound(serr) {
						if err := w.uploader.UploadSync(ctx, op.Path); err == nil {
							// Landed; fall through so the chain below opens
							// the fresh remote image.
							waitedForCommit = true
							_ = serr
						}
					}
				}
			}
			// A local commit we waited on above advanced the remote revision
			// and size past the pre-open OpenAttr captured by FS.Open; drop
			// the stale OpenAttr before extent re-check or core reuseOpenAttr.
			if waitedForCommit && op.OpenAttr != nil {
				cp := *op
				cp.OpenAttr = nil
				op = &cp
			}
			// Re-probe extent layout when we waited on a local commit, a
			// promotion just landed on this mount, or the outer extent plane
			// could not confirm a classic layout (e.g. transient 503 on its
			// initial StatLocal). Skip only when extent.Handler positively
			// confirmed classic layout.
			if waitedForCommit || w.wasRecentlyPromoted(op.Path) || !op.ExtentClassicConfirmed {
				if res, claimed, cerr := w.tryClaimExtentOpen(ctx, op); claimed || cerr != nil {
					return res, cerr
				}
			}
			// open of an existing file: the chain below serves it, wrap
			// the returned handle with buffering on first write. Snapshot
			// landedClearEpoch BEFORE calling next(ctx, op) so any epoch bump
			// between observing baseRev and registering h invalidates skipping
			// the remote append fence. When next reuses FS.Open's cached
			// OpenAttr (captured before writeback.Do), trust it without a
			// remote check only if no clear/forget/rev-less landing has ever
			// occurred (probeEpoch == 1).
			probeEpoch := w.landedClearEpoch.Load()
			reusedCachedOpenAttr := op.OpenAttr != nil && op.OpenAttr.Rev > 0
			chmodTok := w.asyncNS.BeginChmodStat(op.Path)
			res, err := next(ctx, op)
			chmodMode, hasChmodMode := w.asyncNS.EndChmodStat(chmodTok)
			if err != nil || res.Handle == nil {
				return res, err
			}
			if res.Attr != nil {
				// #984: the open-time stat must not pin the pre-truncate
				// remote row — the inode's live writer (the truncating fd,
				// possibly on a hardlink alias pathname) owns the newest
				// size, and the kernel would otherwise cache it for the
				// attr TTL.
				if size, ok := w.liveDirtySizeForInode(0, op.Path); ok {
					res.Attr.Size = size
					res.Attr.Rev = 0
				}
				if hasChmodMode {
					res.Attr.Mode = (res.Attr.Mode &^ 0o7777) | (chmodMode & 0o7777)
				}
			}
			// open(O_TRUNC) without O_CREAT truncates locally.
			trunc := flags&uint32(syscall.O_TRUNC) != 0 &&
				flags&(uint32(syscall.O_WRONLY)|uint32(syscall.O_RDWR)) != 0
			h := &bufferingHandle{w: w, path: op.Path, inner: res.Handle, flags: op.Flags,
				objGen: w.activeObjGenAtPath(op.Path), resourceID: attrResourceID(res),
				baseSize: attrSize(res), baseRev: attrRev(res), trunc: trunc,
				forceSync: hasSyncOpenFlag(op.Flags)}
			adoptedPendingRev := false
			if h.baseRev == 0 {
				// A pending image (not yet landed) is this mount's own base:
				// adopt its CAS lineage so the eventual overwrite commits.
				if pb, ok := w.pendingBaseRevOf(op.Path); ok {
					h.baseRev = pb
					adoptedPendingRev = true
				}
			}
			if !reusedCachedOpenAttr && !adoptedPendingRev && h.baseRev > 0 {
				h.landedEpoch = probeEpoch
			} else if probeEpoch == 1 {
				h.landedEpoch = 1
			}
			w.registerExistingOpenHandle(h, isWritableOpen, preOverwrite)
			res.Handle = h
			if w.openDirectIO(op.Path, flags, h.baseSize) {
				// v1 remoteOpenFlagsForHandle: shadow-backed/sqlite paths and
				// large writable bases reply DIRECT_IO; the facade keeps the
				// flag and skips KEEP_CACHE.
				res.OpenFlags |= gofuse.FOPEN_DIRECT_IO
			}
			if trunc && res.Attr != nil {
				res.Attr.Size = 0
			}
			if trunc {
				w.armBypass(op.Path, attrRev(res), 0, "open-truncate")
			}
			if res.Attr != nil && w.hasPendingLocalState(op.Path) {
				// The authoritative image is local staging, not the remote
				// row this stat came from: a stale rev would let read caches
				// serve the previous revision's bytes (the tier-B overwrite
				// mixed 64 blocks of the old image into the readback).
				res.Attr.Rev = 0
			}
			return res, nil
		}
		// IsNew is existence, not the O_CREAT flag: an O_CREAT open of
		// an existing path (bash `>>` passes O_CREAT|O_APPEND) buffers over
		// the real base so appends and read-modify-writes keep existing
		// content. Only a genuinely missing path is claimed for lazy
		// creation — nothing reaches the remote until the policy's commit
		// boundary; O_EXCL must still see the backend's existing entry.
		// The existence probe goes through the chain (dircache negative rows
		// answer locally): a raw remote stat races backend replica lag right
		// after this mount's own DELETE and resurrects the name as EEXIST
		// (unlink/14's re-create).
		var st fs.Attr
		var statErr error
		probeEpoch := w.landedClearEpoch.Load()
		remoteProbed := false
		if op.OpenAttr != nil && op.OpenAttr.Rev > 0 {
			// An outer plane (e.g. extent.Handler on a pattern-matched kernel
			// CREATE) already probed the remote and observed a live classic or
			// multipart occupant; reuse its authoritative attributes directly.
			w.invalidateRev(op.Path, op.OpenAttr.Rev, op.OpenAttr.Size)
			st, statErr = *op.OpenAttr, nil
		} else {
			if w.opts.ExtentOpener != nil && w.queue != nil && w.queue.HasPath(op.Path) {
				if !w.waitPathCommitCtx(ctx, op.Path) {
					return fs.Result{}, fs.StatusErrorOf(gofuse.EAGAIN)
				}
				waitedForCommit = true
			}
			probeEpoch = w.landedClearEpoch.Load()
			if w.exclusiveAsyncNS() && w.asyncNS.IsTombstoned(op.Path) {
				// Deleted asynchronously on this exclusive mount; skip remote
				// probe so recreate never races the queued DELETE.
				statErr = fs.ErrNotFound
			} else {
				// A nonexclusive kernel CREATE goes through the chain first so
				// dircache negative rows, complete listings, and session-created
				// directories (unzip/tar/cp) answer locally with zero remote HEADs,
				// while uncached existing rows reconcile onto their real base.
				st, statErr = w.probeExisting(ctx, next, op.Path)
				if !w.opts.Exclusive && op.KernelCreate() && flags&uint32(syscall.O_EXCL) == 0 && flags&uint32(syscall.O_TRUNC) == 0 &&
					statErr != nil && fs.IsNotFound(statErr) {
					probeEpoch = w.landedClearEpoch.Load()
					if rst, rerr := w.probeRemoteAuthoritative(ctx, op.Path); rerr == nil {
						w.invalidateRev(op.Path, rst.Rev, rst.Size)
						st, statErr = rst, nil
						remoteProbed = true
					} else if !fs.IsNotFound(rerr) {
						statErr = rerr
					}
				}
			}
		}
		if statErr != nil && fs.IsNotFound(statErr) && w.queue != nil && w.queue.HasPath(op.Path) {
			// pending-cache visibility: the path was flushed into the
			// async queue but has not landed yet. Wait for OUR entry (it is
			// this mount's own data) instead of claiming a fresh empty
			// create that would race the queued image.
			if !w.waitPathCommitCtx(ctx, op.Path) {
				return fs.Result{}, fs.StatusErrorOf(gofuse.EAGAIN)
			}
			waitedForCommit = true
			probeEpoch = w.landedClearEpoch.Load()
			remoteProbed = false
			st, statErr = w.probeExisting(ctx, next, op.Path)
		}
		if statErr != nil && client.IsNotFound(statErr) && w.wbCache != nil && w.uploader != nil {
			// Same pending-cache visibility for the .dat/.meta track: a
			// staged image is this mount's own file — land it instead of
			// claiming a fresh create that would double-own the name.
			if _, ok := w.wbCache.GetMeta(op.Path); ok {
				if err := w.uploader.UploadSync(ctx, op.Path); err == nil {
					waitedForCommit = true
					probeEpoch = w.landedClearEpoch.Load()
					remoteProbed = false
					st, statErr = w.probeExisting(ctx, next, op.Path)
				}
			}
		}
		if exclusiveCreate && fs.StatusOf(statErr) == gofuse.EACCES {
			// A write-only grant cannot probe for absence. Let the server
			// arbitrate O_EXCL instead of treating a denied stat as a miss.
			return w.createExclusive(ctx, op, next)
		}
		if statErr == nil && flags&uint32(syscall.O_EXCL) != 0 {
			return fs.Result{}, syscall.EEXIST
		}
		if statErr != nil && !fs.IsNotFound(statErr) {
			return fs.Result{}, statErr
		}
		if statErr == nil {
			if w.asyncNS != nil && isWritableOpen && w.asyncNS.HasActiveChmod(op.Path) {
				if err := w.asyncNS.WaitExactPathIgnoringChmodFailures(ctx, op.Path); err != nil {
					return fs.Result{}, mapErr(err)
				}
			}
			if waitedForCommit && op.OpenAttr != nil {
				cp := *op
				cp.OpenAttr = nil
				op = &cp
			}
			extentSkippedStat := op.OpenAttr == nil && op.KernelCreate() &&
				flags&uint32(syscall.O_CREAT) != 0 &&
				(w.opts.Exclusive || (flags&uint32(syscall.O_EXCL) == 0 && flags&uint32(syscall.O_TRUNC) != 0))
			if waitedForCommit || w.wasRecentlyPromoted(op.Path) || extentSkippedStat {
				if res, claimed, cerr := w.tryClaimExtentOpen(ctx, op); claimed || cerr != nil {
					return res, cerr
				}
			}
			nextOp := op
			if op.KernelCreate() {
				// This CREATE lost the negative-lookup race. Re-enter the
				// chain as a synthesized existing open with the fresh probe
				// attrs; leaving KernelCreate set would make the terminal
				// issue another create and pay a second HEAD to discover the
				// same conflict.
				cp := *op
				attr := st
				cp.Kernel = nil
				cp.OpenAttr = &attr
				nextOp = &cp
			}
			chmodTok := w.asyncNS.BeginChmodStat(op.Path)
			res, err := next(ctx, nextOp)
			chmodMode, hasChmodMode := w.asyncNS.EndChmodStat(chmodTok)
			if err != nil || res.Handle == nil {
				return res, err
			}
			if res.Attr != nil && hasChmodMode {
				res.Attr.Mode = (res.Attr.Mode &^ 0o7777) | (chmodMode & 0o7777)
			}
			// open(O_TRUNC) truncates locally: the buffer rebases to
			// empty and the commit boundary publishes the truncation — the
			// remote keeps the pre-truncation image until then.
			trunc := flags&uint32(syscall.O_TRUNC) != 0 &&
				flags&(uint32(syscall.O_WRONLY)|uint32(syscall.O_RDWR)) != 0
			h := &bufferingHandle{w: w, path: op.Path, inner: res.Handle, flags: op.Flags,
				objGen: w.activeObjGenAtPath(op.Path), resourceID: attrResourceID(res),
				baseSize: st.Size, baseRev: st.Rev, trunc: trunc,
				forceSync: hasSyncOpenFlag(op.Flags)}
			adoptedPendingRev := false
			if h.baseRev == 0 {
				if pb, ok := w.pendingBaseRevOf(op.Path); ok {
					h.baseRev = pb
					adoptedPendingRev = true
				}
			}
			if remoteProbed && !adoptedPendingRev && h.baseRev > 0 {
				h.landedEpoch = probeEpoch
			} else if probeEpoch == 1 {
				h.landedEpoch = 1
			}
			w.registerExistingOpenHandle(h, isWritableOpen, preOverwrite)
			res.Handle = h
			if w.openDirectIO(op.Path, flags, h.baseSize) {
				res.OpenFlags |= gofuse.FOPEN_DIRECT_IO
			}
			if trunc && res.Attr != nil {
				res.Attr.Size = 0
			}
			if trunc {
				w.armBypass(op.Path, st.Rev, 0, "open-truncate")
			}
			return res, nil
		}
		// Carry non-default permissions through staging, including an explicit
		// 0000. Synthesized creates with no mode keep the server default.
		mode := op.Mode & posixPermissionModeMask
		h := &bufferingHandle{w: w, path: op.Path, flags: op.Flags, isNew: true, baseRev: 0,
			objGen:      w.nextObjGen.Add(1),
			landedEpoch: probeEpoch,
			forceSync:   hasSyncOpenFlag(op.Flags)}
		if perm := remoteChmodMode(mode); perm != defaultRegularFileMode && (perm != 0 || op.HasMode) {
			h.pendingMode = mode
			h.hasPendingMode = true
		}
		if w.exclusiveAsyncNS() {
			w.asyncNS.ClearTombstone(op.Path)
		}
		w.track(h)
		return fs.Result{Attr: &fs.Attr{Kind: fs.KindFile, Mode: mode}, Handle: h}, nil
	case fs.OpUnlink, fs.OpRmdir:
		if w.exclusiveAsyncNS() {
			if op.Kind == fs.OpUnlink {
				if res, err, handled := w.handleExclusiveAsyncUnlink(ctx, op); handled {
					return res, err
				}
			} else {
				if res, err, handled := w.handleExclusiveAsyncRmdir(ctx, op); handled {
					return res, err
				}
			}
		}
		// Mark open handles anonymous (the fd keeps serving its buffer but
		// Release must not resurrect the name), serialize DELETE with any
		// active upload, then discard the staged image. A failed DELETE rolls
		// the anonymous marking back and leaves buffered writes intact.
		// Under the writeback policy, an unlink of a hardlinked file with
		// live writers rebinds them onto a verified
		// surviving alias (after flushing their pending image) instead of
		// discarding the buffer — the fd keeps writing to the survivor.
		if op.Kind == fs.OpUnlink && w.opts.Policy == PolicyWriteBack && w.survivorOf != nil {
			if survivor, ok := w.survivorOf(op.Path); ok && survivor != "" {
				if h := w.handleFor(op.Path); h != nil {
					// Synchronous publish (flushPendingWriteBack): every live
					// writer at op.Path must publish its buffered/staged image
					// BEFORE the alias is deleted remotely and handles move to
					// survivor — swallowing an upload error would delete the
					// name while leaving stale bytes on survivor and stranding
					// wbCache[op.Path].
					w.regMu.Lock()
					writers := make([]*bufferingHandle, 0, len(w.liveByPath[op.Path]))
					for cand := range w.liveByPath[op.Path] {
						writers = append(writers, cand)
					}
					w.regMu.Unlock()
					if len(writers) == 0 {
						writers = []*bufferingHandle{h}
					}
					for _, wr := range writers {
						if cerr := wr.commitLocked(ctx); cerr != nil {
							return fs.Result{}, cerr
						}
					}
					if w.queue != nil {
						if !w.waitPathCommitCtx(ctx, op.Path) {
							return fs.Result{}, fs.StatusErrorOf(gofuse.Status(syscall.EAGAIN))
						}
					}
					if err := w.WaitPathUnlinkUploads(ctx, op.Path); err != nil {
						return fs.Result{}, err
					}
					if w.wbCache != nil && w.uploader != nil {
						if m, ok := w.wbCache.GetMeta(op.Path); ok && m != nil {
							putGen := m.PutGen()
							initialGen := m.Generation
							supersedesGen := m.SupersedesPendingGen
							failureSeq := uint64(0)
							if w.queue != nil {
								failureSeq = w.queue.PathTerminalFailureSeq(op.Path)
							}
							rev, meta, uerr := w.uploader.uploadSyncWithMetadata(ctx, op.Path)
							if uerr != nil {
								if w.uploader.IsLedgerOwnedError(uerr) {
									if !w.waitPathCommitCtx(ctx, op.Path) {
										return fs.Result{}, fs.StatusErrorOf(gofuse.Status(syscall.EAGAIN))
									}
									if ferr := w.pathTerminalFailure(op.Path); ferr != nil {
										return fs.Result{}, fs.StatusErrorOf(gofuse.Status(syscall.EIO))
									}
									if w.opts.Staging == nil || !w.opts.Staging.Pending.HasPending(op.Path) {
										w.wbCache.RemoveIfPutGeneration(op.Path, putGen)
									}
								} else {
									return fs.Result{}, mapErr(uerr)
								}
							} else {
								if err := w.uploader.WaitPathCtx(ctx, op.Path); err != nil {
									return fs.Result{}, err
								}
								landedGen := initialGen
								if meta != nil {
									landedGen = meta.Generation
								}
								if meta != nil || !w.wbCache.HasMeta(op.Path) {
									for _, wr := range writers {
										wr.mu.Lock()
										if wr.path == op.Path {
											if !wr.dirty && wr.stagedCacheGen == landedGen {
												wr.stagedToCache = false
											}
											if meta != nil {
												wr.landed = true
												wr.isNew = false
												if rev > 0 && rev > wr.baseRev {
													wr.baseRev = rev
												}
												if wr.stagedCacheGen == landedGen {
													wr.recordLandedGenLocked(wr.stagedCacheWgen)
												}
											}
										}
										wr.mu.Unlock()
									}
								}
								if meta != nil {
									w.resolveLandedStaging(op.Path, rev, supersedesGen, failureSeq)
								}
							}
						}
					}
					// Check sticky terminal failure AFTER landing any staged wbCache
					// replacement above (matching strict Sync): a newer replacement
					// retires superseded failures via resolveLandedStaging.
					// Hold lockRenamePaths(op.Path, survivor) across the final pending /
					// wbCache inspection, RenamePending, and w.retarget so no live writer
					// can stage a new snapshot under op.Path between the cache move and
					// the handle retarget (lockStagePath re-checks h.path under the path
					// lock and re-targets its staging onto survivor).
					var handoffUnlock func()
					for {
						if w.queue != nil && w.queue.HasPath(op.Path) {
							if !w.waitPathCommitCtx(ctx, op.Path) {
								return fs.Result{}, fs.StatusErrorOf(gofuse.Status(syscall.EAGAIN))
							}
						}
						if err := w.waitUploaderPath(ctx, op.Path); err != nil {
							return fs.Result{}, err
						}
						if ferr := w.pathTerminalFailure(op.Path); ferr != nil {
							return fs.Result{}, fs.StatusErrorOf(gofuse.Status(syscall.EIO))
						}
						handoffUnlock = w.lockRenamePaths(op.Path, survivor)
						if (w.queue != nil && w.queue.HasPath(op.Path)) || w.hasUploaderActivity(op.Path) {
							handoffUnlock()
							continue
						}
						if ferr := w.pathTerminalFailure(op.Path); ferr != nil {
							handoffUnlock()
							return fs.Result{}, fs.StatusErrorOf(gofuse.Status(syscall.EIO))
						}
						break
					}
					rebindCacheGen := func(path string, fromGen, toGen uint64) {
						if fromGen == 0 || toGen == 0 {
							return
						}
						w.regMu.Lock()
						cands := make([]*bufferingHandle, 0, len(w.liveByPath[path]))
						for cand := range w.liveByPath[path] {
							cands = append(cands, cand)
						}
						w.regMu.Unlock()
						for _, cand := range cands {
							cand.mu.Lock()
							if cand.path == path && cand.stagedCacheGen == fromGen {
								cand.stagedCacheGen = toGen
							}
							cand.mu.Unlock()
						}
					}
					var movedCache bool
					var oldCacheGen, newCacheGen uint64
					if w.wbCache != nil {
						if remMeta, ok := w.wbCache.GetMeta(op.Path); ok && remMeta != nil {
							oldCacheGen = remMeta.Generation
							movedCache = w.wbCache.RenamePending(op.Path, survivor)
							if movedCache {
								if survMeta, sok := w.wbCache.GetMeta(survivor); sok && survMeta != nil {
									newCacheGen = survMeta.Generation
								}
							}
						}
					}
					w.notifyTestGate("survivor:beforeRetarget")
					w.retarget(op.Path, survivor)
					if movedCache {
						rebindCacheGen(survivor, oldCacheGen, newCacheGen)
					}
					handoffUnlock()
					rollbackSurvivor := func() {
						rbUnlock := w.lockRenamePaths(op.Path, survivor)
						w.retarget(survivor, op.Path)
						if movedCache && w.wbCache.RenamePending(survivor, op.Path) {
							if backMeta, bok := w.wbCache.GetMeta(op.Path); bok && backMeta != nil {
								rebindCacheGen(op.Path, newCacheGen, backMeta.Generation)
							}
						}
						rbUnlock()
					}
					if w.asyncNS != nil {
						if err := w.asyncNS.WaitPathIgnoringChmodFailures(ctx, op.Path, false); err != nil {
							rollbackSurvivor()
							return fs.Result{}, mapErr(err)
						}
					}
					if _, err := next(ctx, op); err != nil {
						// DELETE failed: bind back atomically so nothing is lost.
						rollbackSurvivor()
						return fs.Result{}, err
					}
					if w.asyncNS != nil {
						w.asyncNS.CancelQueuedChmods(op.Path, false)
					}
					if movedCache && w.uploader != nil && !w.hasUnclosedStagedCacheOwner(survivor) {
						w.uploader.Submit(survivor)
					}
					return fs.Result{}, nil
				}
			}
		}
		under := op.Kind == fs.OpRmdir
		prefix := strings.TrimSuffix(op.Path, "/") + "/"
		if under && w.queue != nil {
			if !w.waitPathCommitCtx(ctx, op.Path) || !w.waitPrefixCommitCtx(ctx, prefix) {
				return fs.Result{}, fs.StatusErrorOf(gofuse.EAGAIN)
			}
		}
		waitDescendants := func() error {
			if under && w.wbCache != nil {
				for _, entry := range w.wbCache.ListByPrefix(prefix) {
					if err := w.waitUploaderPath(ctx, entry.Path); err != nil {
						return err
					}
				}
			}
			return nil
		}
		if err := w.WaitPathUnlinkUploads(ctx, op.Path); err != nil {
			return fs.Result{}, err
		}
		if err := waitDescendants(); err != nil {
			return fs.Result{}, err
		}
		if w.asyncNS != nil {
			if err := w.asyncNS.WaitPathIgnoringChmodFailures(ctx, op.Path, under); err != nil {
				return fs.Result{}, mapErr(err)
			}
		}
		// A pending ledger retry must not start between stat and DELETE.
		// Keep its entry intact until deletion succeeds, so a failed unlink
		// simply releases the path to the original worker.
		var commitUnlock func()
		cancelCommit := func() error {
			if commitUnlock == nil {
				return w.queue.CancelPath(op.Path)
			}
			for _, cancel := range w.queue.cancelPathEntries(op.Path) {
				cancel()
			}
			err := w.queue.FinishCancelPathLocked(op.Path, false)
			commitUnlock()
			commitUnlock = nil
			return err
		}
		// Staged entries die with their path — but only AFTER the remote
		// delete succeeds: wbCache/queue cleanup is irreversible, and a
		// 503'd DELETE with the staging already removed lost the only
		// retry source (the closed writer's overwrite vanished with it).
		// The queue cancel (when it runs) precedes the survivor snapshot:
		// CancelPath also removes the shadow an anonymous clean fd reads.
		purgeStaging := func() error {
			if !w.hasLiveHandleAtPath(op.Path) && w.unlinkedShadowServed(op.Path) {
				w.dropUnlinkedShadow(op.Path)
			}
			if under {
				w.dropOrphanUnlinkedShadowsPrefix(prefix)
			}
			if w.queue != nil {
				if w.unlinkedShadowServed(op.Path) && w.unlinkedShadowPinFor(op.Path) == 0 &&
					w.opts.Staging != nil && w.opts.Staging.Shadow != nil {
					// Pin any active shadow in place before CancelPath retires it and
					// clears Pending, so open anonymous fds retain their retired fd
					// via ReadAtGen(pin) without leaving a leftover Pending entry at
					// the unlinked pathname.
					contentGen := w.opts.Staging.Shadow.ActiveGeneration(op.Path)
					if pin, ok := w.opts.Staging.Shadow.PinIfExists(op.Path); ok && pin != 0 {
						w.recordUnlinkedSnapshot(op.Path, contentGen, pin)
					}
				}
				cancelErr := cancelCommit()
				if cancelErr != nil {
					// The remote DELETE already succeeded, so the handles
					// stay anonymous — but a replayable local image would
					// re-create the name after a crash: report the unlink
					// as failed rather than acknowledge that.
					return cancelErr
				}
				if !w.hasLiveHandleAtPath(op.Path) {
					w.queue.ReclaimOrphanRetainedShadow(op.Path)
				}
				if under {
					w.queue.CancelPrefix(prefix)
				}
			}
			if w.wbCache != nil {
				uUnlock := w.pathLocks.lock(op.Path)
				if under {
					for _, entry := range w.wbCache.ListByPrefix(prefix) {
						cUnlock := w.pathLocks.lock(entry.Path)
						w.wbCache.Remove(entry.Path)
						cUnlock()
					}
				}
				w.wbCache.Remove(op.Path)
				uUnlock()
			}
			return nil
		}
		var statErr error
		invalidPath := false
		if op.Path != "/" {
			if _, cerr := pathutil.Canonicalize(op.Path); cerr != nil {
				// Invalid drive9 paths can never exist remotely; skip StatCtx
				// and discard any local-only staged/conflicted state so
				// unlinking a bad entry unblocks unmount drain.
				invalidPath = true
				statErr = fs.ErrNotFound
			}
		}
		var rb *unlinkSnapRollback
		if invalidPath {
			rb = w.markUnlinkedLocalOnly(op.Path, under)
		} else {
			var serr error
			rb, serr = w.markUnlinkedSnapshotCtx(ctx, op.Path, under)
			if serr != nil {
				w.submitOrphanedCacheForRollback(op.Path, under)
				return fs.Result{}, mapErr(serr)
			}
		}
		// Register rollback before either lock's defer. An orphaned cache
		// upload may run synchronously and must be able to take both locks.
		defer func() {
			if rb != nil {
				rb.Rollback()
				w.submitOrphanedCacheForRollback(op.Path, under)
			}
		}()
		commitUnlink := func() {
			rb.Commit()
			rb = nil
			w.uploader.CancelQueued(op.Path)
		}
		if err := waitDescendants(); err != nil {
			return fs.Result{}, err
		}
		release, err := w.lockUnlinkUploader(ctx, op.Path)
		if err != nil {
			return fs.Result{}, err
		}
		defer release()
		if w.asyncNS != nil {
			if err := w.asyncNS.WaitPathIgnoringChmodFailures(ctx, op.Path, under); err != nil {
				return fs.Result{}, mapErr(err)
			}
		}
		if !under && w.queue != nil && w.queue.HasPath(op.Path) {
			waitCtx, cancel := w.uploadWaitContext(ctx)
			lock := w.pathLocks.forPath(op.Path)
			select {
			case lock <- struct{}{}:
				commitUnlock = lock.unlock
			case <-waitCtx.Done():
				cancel()
				return fs.Result{}, waitCtx.Err()
			}
			cancel()
			defer func() {
				if commitUnlock != nil {
					commitUnlock()
				}
			}()
		}
		if !invalidPath {
			_, statErr = w.opts.Client.StatCtx(ctx, w.remotePath(op.Path))
			if statErr != nil && !client.IsNotFound(statErr) {
				return fs.Result{}, mapErr(statErr)
			}
			if statErr != nil && w.everLanded(op.Path) {
				// We landed this path ourselves moments ago; a 404 here is a
				// lagging replica, not truth (close/write-sync land constantly,
				// so this race is their dominant EEXIST source: the skipped
				// DELETE resurrects on re-create). Issue the DELETE anyway —
				// next()'s terminal tolerates a genuine 404.
				statErr = nil
			}
		}
		if statErr != nil {
			if w.rolledBack.Load() {
				return fs.Result{}, errLayerRolledBack
			}
			// nothing remote; a lazy-created path never landed. Local
			// discard is enough, but queued entries must still die.
			if !w.hasLiveHandleAtPath(op.Path) && w.unlinkedShadowServed(op.Path) {
				w.dropUnlinkedShadow(op.Path)
			}
			if under {
				w.dropOrphanUnlinkedShadowsPrefix(prefix)
			}
			if w.queue != nil {
				if err := cancelCommit(); err != nil {
					// The local image provably stayed replayable (WAL and
					// cleanup both failed): fail the unlink and put the
					// writers back on their name instead of acknowledging a
					// deletion a restart would undo.
					return fs.Result{}, err
				}
				if !w.hasLiveHandleAtPath(op.Path) {
					w.queue.ReclaimOrphanRetainedShadow(op.Path)
				}
				if under {
					w.queue.CancelPrefix(prefix)
				}
			}
			if w.wbCache != nil {
				uUnlock := w.pathLocks.lock(op.Path)
				if w.rolledBack.Load() {
					uUnlock()
					return fs.Result{}, errLayerRolledBack
				}
				w.wbCache.Remove(op.Path)
				w.wbCache.ClearViewLoss(op.Path)
				uUnlock()
				if under {
					for _, entry := range w.wbCache.ListByPrefix(prefix) {
						cUnlock := w.pathLocks.lock(entry.Path)
						w.wbCache.Remove(entry.Path)
						cUnlock()
					}
					// Loss records are not .meta entries: the subtree's names are
					// gone, so a stale record would fail barriers on re-created
					// paths forever.
					w.wbCache.ClearViewLossPrefix(prefix)
				}
			}
			commitUnlink()
			if w.asyncNS != nil {
				w.asyncNS.CancelQueuedChmods(op.Path, under)
			}
			w.forgetLanded(op.Path)
			return fs.Result{}, nil
		}
		if w.rolledBack.Load() {
			return fs.Result{}, errLayerRolledBack
		}
		res, err := next(ctx, op)
		if err != nil {
			return res, err
		}
		commitUnlink()
		if err := purgeStaging(); err != nil {
			return res, err
		}
		if w.asyncNS != nil {
			w.asyncNS.CancelQueuedChmods(op.Path, under)
		}
		if w.wbCache != nil {
			if under {
				w.wbCache.ClearViewLossPrefix(prefix)
			}
			w.wbCache.ClearViewLoss(op.Path)
		}
		w.forgetLanded(op.Path)
		return res, nil
	case fs.OpLink:
		canon2, cerr := pathutil.Canonicalize(op.Path2)
		if cerr != nil {
			return fs.Result{}, syscall.EINVAL
		}
		op.Path2 = canon2
		// v1 Link: the hardlink commit needs the source's pending data landed
		// first — flush a live writer, wait the queued commit, land a staged
		// .dat/.meta image — otherwise the remote link ENOENTs against a
		// path the server has not seen yet (link/00: create, write, close,
		// link). Walk all existing hardlink aliases of the source inode too.
		srcAliases := w.inodeAliasPaths(w.fileInoOf(op.Path, op.Ino2, true), op.Path)
		for _, p := range srcAliases {
			if h := w.handleFor(p); h != nil {
				_ = h.Flush(ctx)
			}
		}
		if w.queue != nil {
			for _, p := range srcAliases {
				if !w.waitPathCommitCtx(ctx, p) {
					return fs.Result{}, fs.StatusErrorOf(gofuse.EAGAIN)
				}
			}
			if !w.waitPathCommitCtx(ctx, op.Path2) {
				return fs.Result{}, fs.StatusErrorOf(gofuse.EAGAIN)
			}
		}
		if w.wbCache != nil && w.uploader != nil {
			for _, p := range srcAliases {
				if _, ok := w.wbCache.GetMeta(p); ok {
					if err := w.uploader.UploadSync(ctx, p); err != nil && !w.uploader.IsLedgerOwnedError(err) {
						return fs.Result{}, mapErr(err)
					}
				} else if w.uploader.InFlight(p) {
					if err := w.uploader.WaitPathCtx(ctx, p); err != nil {
						return fs.Result{}, err
					}
				}
			}
		}
		if w.asyncNS != nil {
			for _, p := range srcAliases {
				if err := w.asyncNS.WaitPath(ctx, p); err != nil {
					return fs.Result{}, mapErr(err)
				}
			}
			if err := w.asyncNS.WaitPath(ctx, op.Path2); err != nil {
				return fs.Result{}, mapErr(err)
			}
		}
		res, err := next(ctx, op)
		if err == nil && w.exclusiveAsyncNS() {
			w.asyncNS.ClearTombstone(op.Path2)
			w.asyncNS.MarkAncestorsRemoteMayExist(op.Path2)
		}
		return res, err

	case fs.OpRename:
		if w.recoveredModeConflict(op.Path, false) {
			return fs.Result{}, client.ErrResourceMismatch
		}
		if op.Path2 != "/" && strings.HasSuffix(op.Path2, "/") {
			canonDir2, cerr := pathutil.CanonicalizeDir(op.Path2)
			if cerr != nil {
				return fs.Result{}, syscall.EINVAL
			}
			op.Path2 = strings.TrimSuffix(canonDir2, "/") + "/"
		} else {
			canon2, cerr := pathutil.Canonicalize(op.Path2)
			if cerr != nil {
				return fs.Result{}, syscall.EINVAL
			}
			op.Path2 = canon2
		}
		if w.exclusiveAsyncNS() {
			if res, err, handled := w.tryExclusiveCoalescedRename(op); handled {
				return res, err
			}
		}
		if w.asyncNS != nil {
			if err := w.asyncNS.WaitPath(ctx, op.Path); err != nil {
				return fs.Result{}, mapErr(err)
			}
			if err := w.asyncNS.WaitPath(ctx, op.Path2); err != nil {
				return fs.Result{}, mapErr(err)
			}
		}
		// A staged .dat/.meta image for the old path lands there first,
		// then the remote rename moves it. In-flight uploads drain, the
		// image lands synchronously, duplicates drain again, and the old
		// name's staged entry dies: a straggler landing after the remote
		// rename resurrects the old name (git's lock→config rename left
		// config.lock behind and the next lock create EEXISTs).
		landedRev, landedSize := int64(0), int64(0)
		land := func(p string) error {
			if w.wbCache == nil || w.uploader == nil {
				return nil
			}
			// The landing fence must be captured BEFORE the upload: the
			// image's superseded pending generation and the failure stamp a
			// landing may retire (664d8c46), read from the snapshot the
			// uploader is about to consume.
			supersedesGen := uint64(0)
			if m, ok := w.wbCache.GetMeta(p); ok && m != nil {
				supersedesGen = m.SupersedesPendingGen
			}
			failureSeq := uint64(0)
			if w.queue != nil {
				failureSeq = w.queue.PathTerminalFailureSeq(p)
			}
			rev, meta, err := w.uploader.uploadSyncWithMetadata(ctx, p)
			if err != nil {
				if w.uploader.IsLedgerOwnedError(err) {
					// The ledger owns this image; the queue lands it. Wait
					// for THAT instead of publishing the superseded pair.
					if !w.waitPathCommitCtx(ctx, p) {
						return fs.StatusErrorOf(gofuse.EAGAIN)
					}
					return nil
				}
				return err
			}
			if err := w.uploader.WaitPathCtx(ctx, p); err != nil {
				return err
			}
			if meta != nil && rev > 0 {
				landedRev, landedSize = rev, meta.Size
				w.landedAt(p, rev, meta.Size, 0, nil)
			}
			w.resolveLandedStaging(p, rev, supersedesGen, failureSeq)
			return nil
		}
		if err := w.waitUploaderPath(ctx, op.Path); err != nil {
			return fs.Result{}, err
		}
		if err := w.waitUploaderPath(ctx, op.Path2); err != nil {
			return fs.Result{}, err
		}
		if err := land(op.Path); err != nil {
			// The staged image is the acknowledged content of the old name;
			// losing it to a failed upload and letting the rename move the
			// stale remote image would drop the write with no retry source.
			// Fail the rename — the staging stays for the retry.
			return fs.Result{}, fmt.Errorf("land staged image before rename %s: %w", op.Path, err)
		}
		// renames only after the old path's pending data landed:
		// flush live writers (staging + enqueue), wait the queue out for
		// the old path, then rename remotely — otherwise a queued commit
		// would resurrect the old name after the rename.
		//
		// The flush may create a NEW pending generation under the OLD path
		// (the small-file .dat/.meta track stages without uploading and
		// clears the buffer's dirty flag): that image must land here too,
		// or the rename moves the stale remote image, retargets the handle,
		// and every later fsync/release looks for staging under the NEW
		// path and reports success without publishing the acknowledged
		// write. Flush/landing failures abort the rename.
		if h := w.handleFor(op.Path); h != nil {
			if err := h.Flush(ctx); err != nil {
				return fs.Result{}, fmt.Errorf("flush writer before rename %s: %w", op.Path, err)
			}
		}
		if w.queue != nil {
			// A wait failure means the queue still owns the old path (or a
			// descendant): renaming now would let that commit resurrect the
			// OLD name after the move, so fail the rename retryably.
			if !w.waitPathCommitCtx(ctx, op.Path) || !w.waitPathCommitCtx(ctx, op.Path2) {
				return fs.Result{}, &fs.StatusError{Path: op.Path, Status: gofuse.EAGAIN}
			}
			// A DIRECTORY rename must drain its descendants too: a child's
			// in-flight commit would otherwise re-create the old subtree
			// after the move.
			prefix := strings.TrimSuffix(op.Path, "/") + "/"
			if !w.waitPrefixCommitCtx(ctx, prefix) {
				return fs.Result{}, &fs.StatusError{Path: op.Path, Status: gofuse.EAGAIN}
			}
		}
		// A pruned descendant has no .meta entry for ListByPrefix to find; its
		// loss record is the only witness. Moving the stale remote subtree over
		// it would silently certify bytes that never landed, so the rename fails
		// exactly like the single-file case. This check runs for every policy:
		// the landing loop below only exists where a queue owns the descendants.
		if w.wbCache != nil {
			prefix := strings.TrimSuffix(op.Path, "/") + "/"
			if w.wbCache.HasViewLossPrefix(prefix) {
				return fs.Result{}, fmt.Errorf("rename %s: descendant image was lost: %w", op.Path, staging.ErrStagedViewLost)
			}
			// Land staged descendant images BEFORE the move so the rename carries
			// their committed bytes. A queue-less stack keeps them staged and
			// migrates them with the rename below instead.
			if w.queue != nil && w.uploader != nil {
				for _, entry := range w.wbCache.ListByPrefix(prefix) {
					if err := land(entry.Path); err != nil {
						return fs.Result{}, fmt.Errorf("land descendant %s before rename: %w", entry.Path, err)
					}
				}
			}
		}
		if err := land(op.Path); err != nil {
			return fs.Result{}, fmt.Errorf("land flushed image before rename %s: %w", op.Path, err)
		}
		// A lazy-created writer that never landed has no remote entry to
		// rename: its buffer simply moves (PrepareRename's local
		// phase). Otherwise the remote rename runs first and the open
		// writers follow it onto the new path (fh.Path + SetPath).
		_, statErr := w.opts.Client.StatCtx(ctx, w.remotePath(op.Path))
		if statErr != nil {
			if !client.IsNotFound(statErr) {
				return fs.Result{}, mapErr(statErr)
			}
			if w.handleFor(op.Path) == nil {
				return fs.Result{}, fs.ErrNotFound
			}
			w.retarget(op.Path, op.Path2)
			return fs.Result{}, nil
		}
		// The commit-stamp obligation window opens here and closes when the
		// flow's LAST stamp comparison runs (settleOldPrefixAfterMove): every
		// stamp snapshot below and every landing recorded inside the window's
		// universe is pinned to the window, so the commit-stamp table's
		// reclamation can never hide a landing a delta comparison or rekey
		// fence still has to observe. The defer covers every exit below,
		// including the EIO-returning transition failures.
		var commitSeqWin *CommitSeqWindow
		if w.queue != nil {
			commitSeqWin = w.queue.BeginCommitSeqWindow(op.Path, op.Path2)
			defer commitSeqWin.End()
		}
		// The destination's pending-generation snapshot, taken BEFORE the
		// RPC: pending generations come from one global counter, so a
		// destination entry still carrying the snapshotted generation is
		// provably the pre-rename (replaced incumbent's) entry and may be
		// retired; any other generation was published during the rename
		// window and belongs to the renamed object's new incarnation.
		// The destination's landed-landmark snapshot, taken with the pending
		// snapshot: the failure-record rekey below runs after the transfer
		// released its locks, and a destination whose re-driven upload landed
		// meanwhile has fulfilled the source record's obligation — the rekey
		// declines instead of re-installing stale EIO over the landing.
		dstLandedSnaps := commitSeqWin.LandedSnapshotsForRename(op.Path2, strings.TrimSuffix(op.Path2, "/")+"/")
		dstPreGen := map[string]uint64{}
		if w.opts.Staging != nil && w.opts.Staging.Pending != nil {
			if m, ok := w.opts.Staging.Pending.GetMeta(op.Path2); ok && m != nil {
				dstPreGen[op.Path2] = m.Generation
			}
			dstPrefix := strings.TrimSuffix(op.Path2, "/") + "/"
			for path := range w.opts.Staging.Pending.ListPendingPaths() {
				if strings.HasPrefix(path, dstPrefix) {
					if m, ok := w.opts.Staging.Pending.GetMeta(path); ok && m != nil {
						dstPreGen[path] = m.Generation
					}
				}
			}
		}
		// The pre-drain's own landings must not read as in-window work below:
		// forget the old name's and the old prefix's watermarks entirely, so
		// that any watermark re-appearing there during the RPC counts — a
		// worker can finish (and resurrect the old name) before the response
		// even arrives leaving the queue idle, and a child that had already
		// landed before can land AGAIN in place, which a set snapshot cannot
		// tell from the pre-existing landing.
		w.forgetLanded(op.Path)
		w.forgetLandedPrefix(strings.TrimSuffix(op.Path, "/") + "/")
		// The writeback landed table can be cleared mid-window by the event
		// stream (EventUnverified/EventCheckout from #1080 drop every
		// watermark, disconnects emit them regardless of actors), and the
		// queue's landed LANDMARKS are only a selective lineage cache (no
		// snapshot ID, no checksum above 1MiB ⇒ deleted). The queue's
		// commit sequence stamps EVERY successful commit per path with no
		// payload conditions: that is the durable witness for "completed
		// during the window". Snapshot it for the old prefix.
		queueLandedSnap := map[string]uint64{}
		// The endpoint's own pre-RPC baseline, read separately: the old name
		// is never under its own prefix (no trailing slash), so the
		// descendant snapshot below carries no stamp for it. Without this
		// baseline every previously committed source reads as "landed during
		// the window" against a zero, and a legitimate remote recreation of
		// the old name by another client would fail a clean rename with EIO
		// and a false destination witness.
		preRPCCommitSeq := uint64(0)
		if w.queue != nil {
			queueLandedSnap = commitSeqWin.CommitSeqsUnderPrefix(strings.TrimSuffix(op.Path, "/") + "/")
			preRPCCommitSeq = w.queue.CommitSeq(op.Path)
		}
		// A rename over an OPEN target replaces the object its descriptors
		// were reading: mark them anonymous BEFORE the remote rename (their
		// clean images are snapshotted for post-overwrite reads), or they
		// keep reading /b and silently see the source's bytes.
		rb, serr := w.markUnlinkedSnapshotCtx(ctx, op.Path2, true)
		if serr != nil {
			// The overwritten target's descriptors have no read source:
			// abort instead of switching them to the source's bytes.
			w.submitOrphanedCacheForRollback(op.Path2, true)
			return fs.Result{}, serr
		}
		rollbackTarget := func() {
			rb.Rollback()
			w.submitOrphanedCacheForRollback(op.Path2, true)
		}
		if err := w.waitUploaderPath(ctx, op.Path2); err != nil {
			rollbackTarget()
			return fs.Result{}, err
		}
		var dstPreCachePutGen uint64
		var dstPreCacheDescendants map[string]uint64
		if w.wbCache != nil {
			p2Unlock := w.pathLocks.lock(op.Path2)
			if m, ok := w.wbCache.GetMeta(op.Path2); ok && m != nil {
				dstPreCachePutGen = m.PutGen()
			}
			p2Unlock()
			dstPrefix := strings.TrimSuffix(op.Path2, "/") + "/"
			for _, entry := range w.wbCache.ListByPrefix(dstPrefix) {
				if err := w.waitUploaderPath(ctx, entry.Path); err != nil {
					rollbackTarget()
					return fs.Result{}, err
				}
				dUnlock := w.pathLocks.lock(entry.Path)
				if m, ok := w.wbCache.GetMeta(entry.Path); ok && m != nil {
					if dstPreCacheDescendants == nil {
						dstPreCacheDescendants = make(map[string]uint64)
					}
					dstPreCacheDescendants[entry.Path] = m.PutGen()
				}
				dUnlock()
			}
		}
		res, err := next(ctx, op)
		if err != nil {
			// The rename failed: the target's descriptors are still bound
			// to its object, so restore their writable/visible state and
			// discard any pre-rename snapshots/pins installed on them.
			rollbackTarget()
			return res, err
		}
		rb.Commit()
		if w.wbCache != nil {
			if dstPreCachePutGen != 0 {
				w.wbCache.RemoveIfPutGeneration(op.Path2, dstPreCachePutGen)
			}
			for p, putGen := range dstPreCacheDescendants {
				w.wbCache.RemoveIfPutGeneration(p, putGen)
			}
			// The destination's replaced incarnations lose their loss records
			// here — with the rest of the incumbent cleanup, BEFORE the handles are
			// retargeted — so a loss recorded by a retargeted writer afterwards is
			// never cleared by this rename.
			w.wbCache.ClearViewLoss(op.Path2)
			w.wbCache.ClearViewLossPrefix(strings.TrimSuffix(op.Path2, "/") + "/")
		}
		// The instant the rename RESPONSE arrived: pending state published
		// at either name after this belongs to the NEW incarnation (the
		// retargeted writer's own flush, or a fresh opener's) and must never
		// be retired as the replaced incumbent's. Publications between the
		// server-side change and this instant are fenced by revision instead
		// (see renameFence).
		movedAt := time.Now()
		// The old name's unconditional commit stamp, read ONCE for both the
		// first window's delta and the second pass's baseline: two separate
		// reads would leave a landing between them invisible to both.
		pathCommitSeq := uint64(0)
		if w.queue != nil {
			pathCommitSeq = w.queue.CommitSeq(op.Path)
		}
		// Whether any in-window work existed for the old name: the pre-drain
		// left the path idle, so anything now queued or in-flight was staged
		// during the RPC — and a worker that already FINISHED (landing, and
		// possibly resurrecting, the obsolete name before the response
		// arrived) left the queue idle but a landed watermark behind.
		windowWork := (w.queue != nil && w.queue.HasPath(op.Path)) || w.everLanded(op.Path) ||
			(w.queue != nil && pathCommitSeq > preRPCCommitSeq)
		// The same for the old prefix's children: the pending set right after
		// the rename plus any child that landed during the RPC (its pending
		// entry is gone, so only the landed watermark records it); a child
		// missing from both by the time the descendant loop runs may have
		// landed under the dead prefix and needs the strict check below.
		windowDescendants := map[string]bool{}
		if w.opts.Staging != nil && w.opts.Staging.Pending != nil {
			prefix := strings.TrimSuffix(op.Path, "/") + "/"
			for p := range w.opts.Staging.Pending.ListPendingPaths() {
				if strings.HasPrefix(p, prefix) {
					windowDescendants[p] = true
				}
			}
			for p := range w.landedPathsUnderPrefix(prefix) {
				windowDescendants[p] = true
			}
			// Commit-seq deltas survive event-stream clears and carry no
			// payload conditions: a child whose watermark was wiped (or
			// whose landmark was never recorded — large payloads, recovered
			// entries) still shows here.
			if w.queue != nil {
				for p, cur := range w.queue.CommitSeqsUnderPrefix(prefix) {
					if cur > queueLandedSnap[p] {
						windowDescendants[p] = true
					}
				}
			}
		}
		// Both pathname incarnations ended (source moved, target replaced),
		// so neither name may keep answering EIO for the previous
		// incumbent's terminally failed image — and the DURABLE state must
		// follow the rename, because PathTerminalFailure answers from the
		// PendingConflict marker whenever the in-memory record is gone:
		//   - a conflicted SOURCE moves its marker (and preserved bytes) to
		//     the new name — the unlanded data it describes now lives there;
		//   - otherwise the replaced TARGET's marker describes a name that
		//     no longer exists and is retired.
		// The transition re-derives the generations under the path locks, so
		// an image staged (and terminally failed) while the remote rename was
		// in flight follows the name too. In-memory records are cleared only
		// after those transitions, and only when they succeeded: a rename
		// whose unlanded image could not be re-paired with the new name must
		// answer EIO rather than let a later fsync certify bytes that are
		// still only under the old name.
		// File entries can move before their handle, descendants afterwards.
		// A chmod must not mistake that gap for a completed upload.
		moved := make(chan struct{})
		w.stagingMoves.Store(moved, [2]string{nsCleanPath(op.Path), nsCleanPath(op.Path2)})
		defer close(moved)
		defer w.stagingMoves.Delete(moved)
		installedGen, terr := w.retargetConflictMarkers(ctx, op.Path, op.Path2, renameFence{movedAt: movedAt, preGen: dstPreGen}, windowWork)
		if terr != nil {
			// The remote rename already succeeded; the local staging
			// transition did not. The handles still point at the source
			// object, whose preserved image never landed — keep it that
			// way and report the failure.
			return fs.Result{}, fs.StatusErrorOf(gofuse.Status(syscall.EIO))
		}
		if w.queue != nil {
			// The in-memory records follow the object rather than being
			// wiped: a standalone record at the source (its unlanded bytes
			// under an even older name) is the only witness for the
			// retargeted handle's barrier, and the destination's previous
			// record dies with its replaced incarnation.
			w.queue.RenameTerminalFailure(op.Path, op.Path2, dstLandedSnaps)
		}
		w.retarget(op.Path, op.Path2)
		// The object moved: the source's obligation follows the name — a prune of
		// the source inside this window must not read as a landed image at the
		// destination. (The replaced destination's records were cleared with the
		// rest of the incumbent cleanup, before the handles moved.)
		if w.wbCache != nil {
			w.wbCache.RekeyViewLoss(op.Path, op.Path2)
		}
		// The final publication fence: between the transition above and the
		// handle move just done, an open writer could still stage (and
		// enqueue, clearing its dirty flag) under the OLD name — the one
		// publication window no earlier snapshot covers. Handles now publish
		// only at the new name, so anything still pending at the old name is
		// provably stranded and moves in a second pass. That pass may replace
		// exactly the destination entry this rename's first pass installed
		// (identified by its generation); anything else published at the new
		// name meanwhile keeps its protection. Failures are logged and
		// recorded rather than failing the rename: the remote move and the
		// handle retarget already happened, and the transition's failure
		// records answer EIO at the new name.
		secondFence := renameFence{movedAt: movedAt, preGen: dstPreGen, ownGen: installedGen}
		secondWork := w.renameWindowWork(op.Path, pathCommitSeq)
		if _, terr := w.retargetConflictMarkers(ctx, op.Path, op.Path2, secondFence, secondWork); terr != nil {
			safeLogPrintf("writeback: rename %s -> %s could not carry a late old-name publication: %v", op.Path, op.Path2, terr)
		}
		// The landed image's revision is the new base for every retargeted
		// writer, and the new path's committed watermark: without it the
		// next flush CASed on the pre-rename revision and the upload
		// conflicted, silently dropping the acknowledged bytes.
		if landedRev > 0 {
			w.settleRenamedHandle(op.Path2, landedRev, landedSize)
			w.landedAt(op.Path2, landedRev, landedSize, 0, nil)
		}
		// staged descendants migrate to the new
		// prefix alongside the remote rename.
		if w.wbCache != nil {
			prefix := strings.TrimSuffix(op.Path, "/") + "/"
			// Loss records are not .meta entries, so the ListByPrefix loop below
			// cannot see them. The destination subtree's records die with the
			// incarnations it replaces; the source subtree's follow the names
			// AFTER the loop, so a child pruned by a concurrent reader while the
			// loop runs is carried over too instead of stranding its marker on the
			// dead source name.
			dstLossPrefix := strings.TrimSuffix(op.Path2, "/") + "/"
			for _, entry := range w.wbCache.ListByPrefix(prefix) {
				target := op.Path2 + strings.TrimPrefix(entry.Path, op.Path)
				moved := w.wbCache.RenamePending(entry.Path, target)
				if w.opts.Staging != nil {
					_ = w.opts.Staging.Shadow.Rename(entry.Path, target)
				}
				if moved && w.uploader != nil && !w.hasUnclosedStagedCacheOwner(target) {
					w.uploader.Submit(target)
				}
			}
			w.wbCache.RekeyViewLossPrefix(prefix, dstLossPrefix)
		}
		// Pending descendants follow the same rule as the renamed path
		// itself: the write-cache loop above moves the .dat/.meta track,
		// while the queue's pending entries would stay keyed under the dead
		// prefix — a conflict marker keeps answering EIO for names a
		// recreator now owns, and a LIVE queued child's upload would run
		// against (or recreate) the dead prefix instead of carrying its
		// durability obligation to the new one. Failures here are
		// per-descendant: the directory rename as a whole still succeeded
		// remotely, so the error is logged and the failure recorded at the
		// child's new name rather than rolled back.
		if w.opts.Staging != nil && w.opts.Staging.Pending != nil {
			prefix := strings.TrimSuffix(op.Path, "/") + "/"
			for path := range w.opts.Staging.Pending.ListPendingPaths() {
				if !strings.HasPrefix(path, prefix) {
					continue
				}
				meta, ok := w.opts.Staging.Pending.GetMeta(path)
				if !ok || meta == nil {
					continue
				}
				target := op.Path2 + strings.TrimPrefix(path, op.Path)
				var terr error
				if meta.Kind == staging.PendingConflict {
					// Same locked two-phase transfer as the renamed path
					// itself; conflict entries carry no live queue
					// bookkeeping (the worker left, recovery skips them), so
					// a fenced move is safe.
					_, terr = w.transferConflictMarker(ctx, path, target, renameFence{movedAt: movedAt, preGen: dstPreGen}, true)
				} else {
					_, terr = w.retargetQueuedImage(path, target, renameFence{movedAt: movedAt, preGen: dstPreGen})
				}
				if terr != nil {
					safeLogPrintf("writeback: pending descendant %s did not follow the rename: %v", path, terr)
				}
			}
		}
		w.settleOldPrefixAfterMove(ctx, op, movedAt, dstPreGen, dstLandedSnaps, queueLandedSnap, windowDescendants)
		return res, nil

	case fs.OpSetAttr:
		if (op.HasMode || op.Size >= 0) && w.recoveredModeConflict(op.Path, op.HasMode) {
			return fs.Result{}, client.ErrResourceMismatch
		}
		if op.HasMode && op.HasSize {
			// A combined request (FATTR_FH | FATTR_MODE | FATTR_SIZE)
			// carries both fields: the mode branch's early returns dropped
			// the truncation half. Keep the mode half synchronous on clean
			// landed files so a denied chmod (e.g. HTTP 403) fails before
			// the truncation runs, then answer with the size path's attrs.
			modeOp := *op
			modeOp.Size = -1
			modeOp.HasSize = false
			mres, merr := w.doSetAttrMode(ctx, &modeOp, next, false)
			if merr != nil {
				return mres, merr
			}
			sizeOp := *op
			sizeOp.HasMode = false
			sres, serr := w.Do(ctx, &sizeOp, next)
			if serr != nil {
				return sres, serr
			}
			if sres.Attr != nil && mres.Attr != nil && sres.Attr.Mode == 0 {
				sres.Attr.Mode = mres.Attr.Mode
			}
			return sres, nil
		}
		if op.HasMode {
			return w.doSetAttrMode(ctx, op, next, true)
		}
		if op.Size >= 0 {
			// A size change on a path with a live writer is local:
			// the kernel delivers open(O_TRUNC) on an existing file as
			// OPEN + SETATTR(size=0, fh) — the handle's buffer must
			// rebase to the new size and the commit publishes it. Sending
			// it to the remote now would leave the handle preloading the
			// pre-truncation base and republish it at close.
			h := w.handleFor(op.Path)
			namedHandle := false
			if op.Handle != nil {
				// FATTR_FH: the kernel named ITS handle. After an
				// unlink+recreate the path's newest handle belongs to a
				// different object — resolving by pathname truncated the
				// replacement through the old descriptor.
				if own, ok := op.Handle.(fs.Handle); ok {
					if bh := writebackHandleOf(own); bh != nil {
						h, namedHandle = bh, true
					}
				}
			}
			for h != nil {
				h.mu.Lock()
				closed := h.closed
				releasing := h.releasing
				migrated := h.extent != nil
				done := h.releaseDoneLocked()
				unlinked := h.unlinked
				mode, hasMode := h.attrModeLocked()
				h.mu.Unlock()
				if !namedHandle && (closed || releasing) {
					if err := waitReleaseDone(ctx, done); err != nil {
						return fs.Result{}, err
					}
					// Release's untrackAndLast promotes any surviving writable
					// sibling into w.live before closing done; recheck so we
					// never bypass admitFtruncate while another live writer
					// still holds the path.
					if nextH := w.handleFor(op.Path); nextH != h {
						h = nextH
						continue
					}
					h = nil
					break
				}
				if unlinked && namedHandle {
					// The named handle is anonymous (its name was
					// unlinked): truncate only this descriptor's buffer —
					// the recycled path belongs to another object now.
					if err := h.truncateLocal(ctx, op.Size); err == nil {
						return fs.Result{Attr: &fs.Attr{Kind: fs.KindFile, Mode: modeOr644(mode, hasMode), Size: op.Size}}, nil
					}
					break
				}
				if migrated && !unlinked {
					// A migrated handle's data plane lives on the extent
					// handler; delegate when available instead of leaking
					// EAGAIN to a caller that raced the promotion handoff.
					if eh, ok := w.opts.ExtentOpener.(fs.Handler); ok {
						return eh.Do(ctx, op, next)
					}
					return fs.Result{}, fs.StatusErrorOf(gofuse.Status(syscall.EAGAIN))
				}
				if !unlinked {
					// #984 fd-truncate admission: refuse while an
					// independently dirty sibling holds the inode (two
					// uncommitted branches cannot merge), then truncate the
					// owner and rebase every clean sibling handle — the
					// whole inode, hardlink aliases included, observes the
					// new image at once instead of at the commit boundary.
					if aerr := w.admitFtruncate(ctx, h, op.Ino, op.Path, op.Size); aerr == nil {
						// Publish the new size (UpdateSize +
						// cacheFileForPath at setattr-on-handle): the FUSE
						// SETATTR reply reflects it, and the kernel drops
						// its stale tail pages instead of stitching them
						// into the next writeback. The reply must carry the
						// permission bits — a Mode-less settle poisons the
						// kernel's 30s attr cache with 0000 and every later
						// open EACCESes under default_permissions.
						if !hasMode {
							// A size-only SETATTR must preserve the object's
							// permissions: 0644 here overwrote a 0600 file's
							// mode in the facade's inode write-back.
							mode = w.currentModeOf(ctx, op.Path)
						}
						w.invalidate(op.Path, op.Size)
						return fs.Result{Attr: &fs.Attr{Kind: fs.KindFile, Mode: mode, Size: op.Size}}, nil
					} else {
						// A refused admission (dirty sibling, busy set, or
						// a failed base preload) leaves every image
						// untouched; the caller retries.
						return fs.Result{}, aerr
					}
				}
				break
			}
			// A clean-path truncate must not race the path's (or any hardlink
			// alias's) pending landings: a queued commit or a staged .dat/.meta
			// image landing mid-truncate 409s the conditional write (EIO) or
			// resurrects the pre-truncation size after it. Land everything
			// first, then let the terminal truncate a settled base.
			truncAliases := w.inodeAliasPaths(w.fileInoOf(op.Path, op.Ino, true), op.Path)
			if w.queue != nil {
				for _, p := range truncAliases {
					if w.queue.HasPath(p) && !w.waitPathCommitCtx(ctx, p) {
						return fs.Result{}, fs.StatusErrorOf(gofuse.Status(syscall.EAGAIN))
					}
				}
			}
			if w.wbCache != nil && w.uploader != nil {
				for _, p := range truncAliases {
					if p != op.Path && !w.uploader.QueuedOrActive(p) {
						continue
					}
					if _, ok := w.wbCache.GetMeta(p); ok {
						if err := w.uploader.UploadSync(ctx, p); err != nil {
							if w.uploader.IsLedgerOwnedError(err) {
								// The ledger owns this image; its queue entry
								// lands it. Truncating below would race the
								// landing — wait it out first.
								if !w.waitPathCommitCtx(ctx, p) {
									return fs.Result{}, fs.StatusErrorOf(gofuse.Status(syscall.EAGAIN))
								}
							} else {
								return fs.Result{}, mapErr(err)
							}
						}
					} else if w.uploader.InFlight(p) {
						if err := w.uploader.WaitPathCtx(ctx, p); err != nil {
							return fs.Result{}, err
						}
					}
				}
			}
			if w.asyncNS != nil {
				for _, p := range truncAliases {
					if err := w.asyncNS.WaitExactPathIgnoringChmodFailures(ctx, p); err != nil {
						return fs.Result{}, mapErr(err)
					}
				}
			}
			// A clean-path truncate beyond the in-memory threshold streams
			// remotely (v1 applyRemoteTruncate's >64MB branch): the kept
			// prefix is fetched lazily part-by-part through a ReaderAt, so
			// truncating a huge file never materializes the image.
			if op.Size > maxPathTruncateInMemoryBytes {
				if st, ok := w.statForTruncate(ctx, op.Path); ok {
					if st.ContentLayout == client.ContentLayoutExtent {
						updated, err := w.opts.Client.TruncateExtentConditional(ctx, w.remotePath(op.Path), st, op.Size)
						if err != nil {
							return fs.Result{}, mapErr(err)
						}
						rev := int64(0)
						if updated != nil {
							rev = updated.Revision
						}
						w.landedAt(op.Path, rev, op.Size, 0, nil)
						w.invalidateRev(op.Path, rev, op.Size)
						var mode uint32
						if st.HasMode {
							mode = st.Mode & 0o7777
						} else {
							mode = w.currentModeOf(ctx, op.Path)
						}
						return fs.Result{Attr: &fs.Attr{Kind: fs.KindFile, Mode: mode, Size: op.Size, Rev: rev}}, nil
					}
					if err := uploadRemoteTruncateFile(ctx, w.opts.Client, w.remotePath(op.Path), st.Size, op.Size, -1); err != nil {
						return fs.Result{}, mapErr(err)
					}
					w.landedAt(op.Path, 0, op.Size, 0, nil)
					w.invalidate(op.Path, op.Size)
					// Same rule on the streamed branch: a Mode-less reply
					// let the facade record 0000 and the owner's next open
					// fail with EACCES.
					return fs.Result{Attr: &fs.Attr{Kind: fs.KindFile, Mode: w.currentModeOf(ctx, op.Path), Size: op.Size}}, nil
				}
				// No remote entry (lazy-created or already gone): fall
				// through and let the terminal answer.
			}
			res, err := next(ctx, op)
			if err == nil {
				rev := int64(0)
				if res.Attr != nil {
					rev = res.Attr.Rev
				}
				w.landedAt(op.Path, rev, op.Size, 0, nil)
				w.invalidate(op.Path, op.Size)
			}
			return res, err
		}
		if !op.HasSetUID && !op.HasSetGID {
			for h := w.handleFor(op.Path); h != nil; {
				h.mu.Lock()
				closed := h.closed
				unlinked := h.unlinked
				migrated := h.extent != nil
				isNew := h.isNew
				mode, hasMode := h.attrModeLocked()
				size := h.baseSize
				if h.buf != nil {
					size = h.buf.Size()
				}
				h.mu.Unlock()
				if closed {
					if nextH := w.handleFor(op.Path); nextH != h {
						h = nextH
						continue
					}
					break
				}
				if !unlinked && !migrated {
					if !hasMode && !isNew {
						mode = w.currentModeOf(ctx, op.Path)
						hasMode = true
					}
					return fs.Result{Attr: &fs.Attr{Kind: fs.KindFile, Mode: modeOr644(mode, hasMode), Size: size, Mtime: op.Mtime}}, nil
				}
				break
			}
			if w.wbCache != nil {
				if meta, ok := w.wbCache.GetMeta(op.Path); ok && meta != nil {
					mode, hasMode := meta.Mode, meta.HasMode
					if !hasMode && meta.Kind != staging.PendingNew {
						mode = w.currentModeOf(ctx, op.Path)
						hasMode = true
					}
					return fs.Result{Attr: &fs.Attr{Kind: fs.KindFile, Mode: modeOr644(mode, hasMode), Size: meta.Size, Mtime: op.Mtime}}, nil
				}
			}
			if w.opts.Staging != nil && w.opts.Staging.Pending != nil {
				if meta, ok := w.opts.Staging.Pending.GetMeta(op.Path); ok && meta != nil {
					mode, hasMode := meta.Mode, meta.HasMode
					if !hasMode && meta.Kind != staging.PendingNew {
						mode = w.currentModeOf(ctx, op.Path)
						hasMode = true
					}
					return fs.Result{Attr: &fs.Attr{Kind: fs.KindFile, Mode: modeOr644(mode, hasMode), Size: meta.Size, Mtime: op.Mtime}}, nil
				}
			}
			if w.exclusiveAsyncNS() {
				if mode, ok := w.asyncNS.IsPendingDir(op.Path); ok {
					return fs.Result{Attr: &fs.Attr{Kind: fs.KindDir, Mode: mode, Mtime: op.Mtime}}, nil
				}
			}
			if w.asyncNS != nil {
				chmodTok := w.asyncNS.BeginChmodStat(op.Path)
				res, err := next(ctx, op)
				chmodMode, hasChmodMode := w.asyncNS.EndChmodStat(chmodTok)
				if err == nil && res.Attr != nil && hasChmodMode {
					res.Attr.Mode = (res.Attr.Mode &^ 0o7777) | (chmodMode & 0o7777)
				}
				return res, err
			}
		}
	case fs.OpFsync:
		if w.asyncNS != nil {
			if err := w.asyncNS.WaitPath(ctx, op.Path); err != nil {
				return fs.Result{}, mapErr(err)
			}
		}
	}
	return next(ctx, op)
}

// Return the requested mode even when publication is deferred, so the
// facade does not re-stat and cache stale remote permissions.
func modeResult(mode uint32, size int64) fs.Result {
	return fs.Result{Attr: &fs.Attr{Kind: fs.KindFile, Mode: mode, Size: size}}
}

func (w *Writeback) updateModeIfImage(path string, image stagedImageID, mode uint32) (bool, error) {
	switch image.source {
	case pendingGenQueue:
		return w.opts.Staging.Pending.UpdateModeIfImage(path, image.gen, mode)
	case pendingGenCache:
		_, updated, err := w.wbCache.UpdateModeIfImage(path, image.gen, mode)
		return updated, err
	}
	return false, nil
}

// setHandleMode revalidates after the uploader gate, which covers cache
// retirement through the live handle's ResourceID acknowledgement. Never
// wait for it with h.mu held. The queue worker holds w.pathLocks through
// upload, so use only the stores' own metadata locks for the conditional edit.
func (h *bufferingHandle) setHandleMode(ctx context.Context, path string, mode uint32, descriptor, deferred bool) (seq uint64, apply bool, err error) {
	w := h.w
	if deferred && w.uploader != nil {
		release, err := w.uploader.acquirePathCtx(ctx, path)
		if err != nil {
			return 0, false, err
		}
		defer release()
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	closing := h.releasing && !h.closed || h.closed && !descriptor
	if h.path != path || h.unlinked || closing || w.stagingHandoff(path) != nil {
		return 0, false, errChmodRetargeted
	}

	// The descriptor follows only its own image. A pathname chmod selects
	// the current image while retarget and unlink are excluded by h.mu.
	var updated bool
	var applied stagedImageID
	if deferred && h.extent == nil {
		image := h.modeImage
		if !descriptor {
			if meta, track := w.pendingMetaTrack(path); meta != nil {
				image = stagedImageID{track, meta.ImageGen()}
			}
		}
		if image.gen != 0 {
			updated, err = w.updateModeIfImage(path, image, mode)
			if err != nil {
				return 0, false, err
			}
			if updated {
				applied = image
			}
			// A stage or move can replace the index entry before updating
			// the handle. Resolve the descriptor again after the handoff.
			if !updated && w.stagingHandoff(path) != nil {
				return 0, false, errChmodRetargeted
			}
		}
	}

	// A miss can mean the worker already published the old mode. Only a
	// handle that still has bytes to publish can defer past that boundary.
	canPublish := !h.closed && h.extent == nil && (h.dirty || h.isNew || h.trunc && h.buf == nil)
	if !h.closed && (updated || canPublish) {
		h.deferModeLocked(mode, descriptor && w.sharedMain())
	}
	h.modeAppliedImage = applied
	// A stage can inherit the latest chmod from a different descriptor.
	h.modeSeq = w.nextMutSeq()
	return h.modeSeq, !updated && !canPublish, nil
}

func (h *bufferingHandle) deferModeLocked(mode uint32, byInode bool) {
	// Keep original create permissions separate from explicit chmod.
	if h.modeSeq == 0 {
		h.create = h.inlineCreateLocked()
	}
	h.pendingMode, h.hasPendingMode = mode, true
	h.pendingModeByInode, h.retryMode = byInode, false
}

// Neither binding nor rename waits for chmodInFlight. Wait for the handoff
// without handle, uploader or staging locks, then resolve the image again.
func (w *Writeback) stagingHandoff(path string) <-chan struct{} {
	if done, ok := w.modeBindings.Load(path); ok {
		return done.(chan struct{})
	}
	var done chan struct{}
	w.stagingMoves.Range(func(key, value any) bool {
		paths := value.([2]string)
		if nsPathsOverlap(path, paths[0]) || nsPathsOverlap(path, paths[1]) {
			done = key.(chan struct{})
			return false
		}
		return true
	})
	return done
}

func (w *Writeback) doSetAttrMode(ctx context.Context, op *fs.Op, next fs.Next, allowAsyncChmod bool) (fs.Result, error) {
	var own *bufferingHandle
	if op.Handle != nil {
		handle, _ := op.Handle.(fs.Handle)
		own = writebackHandleOf(handle)
		if own == nil {
			// A different plane owns this descriptor.
			return next(ctx, op)
		}
	}

	// Order explicit chmods across Release's handoff to the path. Drop the
	// old key before following a renamed descriptor to a different key.
	var locked string
	var done chan struct{}
	unlock := func() {
		if done != nil {
			w.chmodInFlight.Delete(locked)
			close(done)
			done = nil
		}
	}
	defer unlock()

	mode := op.Mode & 0o7777
	gated := false
	for {
		h, path := own, op.Path
		if h == nil {
			h = w.handleFor(path)
		} else {
			h.mu.Lock()
			path = h.path
			anonymous := h.unlinked
			h.mu.Unlock()
			if anonymous {
				return modeResult(mode, h.sizeForAttr()), nil
			}
		}
		if done == nil || locked != path {
			unlock()
			ch := make(chan struct{})
			if prev, busy := w.chmodInFlight.LoadOrStore(path, ch); busy {
				if err := waitReleaseDone(ctx, prev.(chan struct{})); err != nil {
					return fs.Result{}, err
				}
				continue
			}
			locked, done = path, ch
		}
		if handoff := w.stagingHandoff(path); handoff != nil {
			if err := waitReleaseDone(ctx, handoff); err != nil {
				return fs.Result{}, err
			}
			continue
		}
		if h == nil {
			break
		}
		h.mu.Lock()
		if h.path != path || h.unlinked {
			h.mu.Unlock()
			if own == nil && w.handleFor(path) == h {
				break
			}
			continue
		}
		if h.releasing && !h.closed || h.closed && own == nil {
			released := h.releaseDoneLocked()
			h.mu.Unlock()
			if err := waitReleaseDone(ctx, released); err != nil {
				return fs.Result{}, err
			}
			if own == nil && w.handleFor(path) == h {
				break
			}
			continue
		}
		awaitingID := h.resourceID == "" && h.modeImage.source == pendingGenCache && w.uploader.InFlight(path)
		deferred := h.extent == nil && (h.dirty || h.isNew || h.trunc || awaitingID || w.hasPendingLocalState(path))
		h.mu.Unlock()
		if deferred && !gated {
			gated = true
			w.notifyTestGate("chmod:beforeStagedMode")
			continue
		}
		seq, apply, err := h.setHandleMode(ctx, path, mode, own != nil, deferred)
		if errors.Is(err, errChmodRetargeted) {
			continue
		}
		if err != nil {
			return fs.Result{}, err
		}
		if !apply {
			return modeResult(mode, h.sizeForAttr()), nil
		}
		// A preceding pathname chmod may have returned after enqueue.
		if w.asyncNS.HasActiveChmod(path) {
			if err := w.asyncNS.WaitExactPathIgnoringChmodFailures(ctx, path); err != nil {
				return fs.Result{}, mapErr(err)
			}
		}
		if err := h.applyExplicitMode(ctx, path, mode, seq, own != nil && w.sharedMain()); errors.Is(err, errChmodRetargeted) {
			continue
		} else if err != nil {
			return fs.Result{}, mapErr(err)
		}
		size := h.sizeForAttr()
		h.mu.Lock()
		current, linked := h.path, !h.unlinked
		h.mu.Unlock()
		if linked && current == path {
			w.invalidate(current, size)
		}
		return modeResult(mode, size), nil
	}
	// v1 Setattr: a chmod on a queued path first waits for its own
	// commit to land — the queue entry snapshotted its mode at
	// enqueue, so journaling past an in-flight upload would be lost
	// and a remote chmod would 404 a path the server has not seen.
	if w.queue != nil && w.queue.HasPath(op.Path) {
		if !w.waitPathCommitCtx(ctx, op.Path) {
			return fs.Result{}, fs.StatusErrorOf(gofuse.Status(syscall.EAGAIN))
		}
	}
	if w.wbCache != nil {
		var release func()
		if w.uploader != nil {
			var err error
			release, err = w.uploader.acquirePathCtx(ctx, op.Path)
			if err != nil {
				return fs.Result{}, err
			}
		}
		size, updated, err := w.wbCache.UpdateModeIfPending(op.Path, mode)
		if release != nil {
			release()
		}
		if err != nil {
			return fs.Result{}, err
		}
		if updated {
			return modeResult(mode, size), nil
		}
	}
	if w.exclusiveAsyncNS() {
		if w.asyncNS.UpdatePendingDirMode(op.Path, mode) {
			return fs.Result{Attr: &fs.Attr{Kind: fs.KindDir, Mode: mode}}, nil
		}
	}
	if allowAsyncChmod {
		if res, err, handled := w.tryAsyncChmod(op); handled {
			return res, err
		}
	}
	var prevChmodFailSeq uint64
	if w.asyncNS != nil {
		var werr error
		prevChmodFailSeq, werr = w.asyncNS.WaitPathForSyncChmod(ctx, op.Path)
		if werr != nil {
			return fs.Result{}, mapErr(werr)
		}
	}
	res, err := next(ctx, op)
	if err != nil && fs.IsNotFound(err) {
		if w.queue != nil && w.queue.HasPath(op.Path) {
			// The chmod raced the path's own enqueue (RELEASE is
			// processed asynchronously, so the queue entry can appear
			// after the checks above): wait for the landing and retry
			// the remote chmod once.
			if !w.waitPathCommitCtx(ctx, op.Path) {
				return fs.Result{}, fs.StatusErrorOf(gofuse.EAGAIN)
			}
			res, err = next(ctx, op)
		} else if w.uploader != nil && w.uploader.InFlight(op.Path) {
			if err := w.uploader.WaitPathCtx(ctx, op.Path); err != nil {
				return fs.Result{}, err
			}
			res, err = next(ctx, op)
		}
	}
	if err == nil {
		if w.asyncNS != nil && prevChmodFailSeq > 0 {
			w.asyncNS.ClearChmodFailureIfSeq(op.Path, prevChmodFailSeq)
		}
		if res.Attr != nil && !res.Attr.IsDir() {
			w.landedAt(op.Path, res.Attr.Rev, res.Attr.Size, 0, nil)
			w.invalidateRev(op.Path, res.Attr.Rev, res.Attr.Size)
		} else {
			if res.Attr == nil {
				w.landedClearEpoch.Add(1)
			}
			if w.opts.Events != nil {
				w.opts.Events.Emit(fs.Event{Kind: fs.EventWrite, Path: op.Path})
			}
		}
	}
	return res, err
}

// KeepForgotten reports live writers or queued commits for a path (// hasPendingLocalState || hasQueuedCommit): their inode mapping must
// survive a kernel FORGET until the state drains.
func (w *Writeback) KeepForgotten(path string) bool {
	if w.handleFor(path) != nil {
		return true
	}
	if w.asyncNS != nil {
		if _, ok := w.asyncNS.IsPendingDir(path); ok {
			return true
		}
		if w.asyncNS.HasPendingChmod(path) {
			return true
		}
	}
	return w.queue != nil && w.queue.HasPath(path)
}

// migrateHandleToExtent gives the handle that staged a just-landed image an
// engine handle, when that landing moved the path to extent layout.
//
// It is the missing half of promotion: the remote layout was already being
// promoted, but the DESCRIPTOR stayed on this plane, so a long-lived writer
// re-staged and re-uploaded its whole image at every fsync — correct, but
// quadratic in fsync count and fatal to the write-back quota for a 32 MiB
// file with a few thousand fsyncs.
//
// Preconditions and ordering, all under the caller's path lock:
//   - the staged image has just landed (committedRev > 0), so the buffer's
//     content is on the remote and the engine handle opens that same object;
//   - the buffer must be CERTIFIED clean (nothing written while the upload
//     was in flight). A dirty buffer means local bytes exist that the remote
//     does not hold; migrating then would drop them, so the handle keeps its
//     own buffering and migrates on a later landing;
//   - the opener refuses a different revision, so a replacement landing in
//     between leaves this handle where it is.
//
// scheduleExtentMigration defers the handoff off the queue worker's stack.
// It is intentionally fire-and-forget: a lost migration only means this
// descriptor keeps its old (correct, if more expensive) publish path.
func (w *Writeback) scheduleExtentMigration(h *bufferingHandle, path, landedID string, committedRev int64) {
	if w.opts.ExtentOpener == nil || committedRev <= 0 || h == nil {
		return
	}
	done := make(chan struct{})
	h.mu.Lock()
	h.migrationDone = done
	h.mu.Unlock()
	go func() {
		defer close(done)
		defer func() {
			if r := recover(); r != nil {
				safeLogPrintf("writeback: extent migration for %s panicked: %v", path, r)
			}
		}()
		w.migrateHandleToExtent(h, path, landedID, committedRev)
	}()
}

// logMigrationRefusal records WHY a descriptor stayed on this plane. Without
// it, "the migration did not engage" is indistinguishable from "nothing tried",
// which is exactly how a silent whole-image re-upload survived a local test
// and only showed up against a remote server.
//
// At most one line per path per minute: the migration is retried on every
// landing, and a busy writer would otherwise flood the log.
func (w *Writeback) logMigrationRefusal(path, reason string) {
	if w == nil {
		return
	}
	now := time.Now()
	w.migrationLogMu.Lock()
	if last, ok := w.migrationLogged[path]; ok && now.Sub(last) < time.Minute {
		w.migrationLogMu.Unlock()
		return
	}
	if w.migrationLogged == nil {
		w.migrationLogged = make(map[string]time.Time)
	}
	w.migrationLogged[path] = now
	w.migrationLogMu.Unlock()
	safeLogPrintf("writeback: extent migration for %s deferred: %s", path, reason)
}

func (w *Writeback) migrateHandleToExtent(h *bufferingHandle, path, landedID string, committedRev int64) {
	if w.opts.ExtentOpener == nil || committedRev <= 0 || h == nil {
		return
	}
	// Serialized against same-path staging (and therefore against anything
	// that could replace this descriptor's image) WITHOUT holding the
	// extent plane's lock: the opener is lock-free for exactly this reason.
	// Lock order: writeback path lock, then whatever the engine takes
	// internally — never the reverse.
	unlock := w.pathLocks.lock(path)
	declined := w.adoptExtentLocked(h, path, landedID, committedRev)
	unlock()
	// The engine handle is released only AFTER the writeback path lock is
	// gone. Its Release takes the EXTENT path lock, and holding the
	// writeback lock across that wait recreates the cycle this ordering
	// exists to avoid: rename holds the extent lock and waits for the
	// writeback lock while it flushes this very writer.
	if declined != nil {
		_ = declined.Release(context.Background())
	}
}

// adoptExtentLocked is the migration body. The caller holds the writeback
// path lock. It returns an engine handle that must be released OUTSIDE that
// lock (the caller did not adopt it).
func (w *Writeback) adoptExtentLocked(h *bufferingHandle, path, landedID string, committedRev int64) fs.Handle {
	// Cheap gate before taking any heavier state: only a promotion-sized
	// image at a routed path can be extent.
	if !h.extentRoutesImage() {
		w.logMigrationRefusal(path, "path or size not routed to extent")
		return nil
	}
	h.mu.Lock()
	switch {
	case h.extent != nil:
		h.mu.Unlock()
		return nil // already migrated: nothing to report
	case h.unlinked:
		h.mu.Unlock()
		w.logMigrationRefusal(path, "descriptor unlinked")
		return nil
	case h.releasing:
		h.mu.Unlock()
		w.logMigrationRefusal(path, "descriptor releasing")
		return nil
	case h.pendingImage != nil || h.pendingFile != nil:
		h.mu.Unlock()
		w.logMigrationRefusal(path, "descriptor still has a pending snapshot")
		return nil
	case !h.landed:
		h.mu.Unlock()
		w.logMigrationRefusal(path, "landing not recorded on the handle yet")
		return nil
	}
	// Local bytes the remote does not hold must not be dropped by the swap.
	// ContentVersion covers writes that landed during the upload; dirty
	// covers the flag without a buffer.
	if h.dirty || (h.buf != nil && h.buf.ContentVersion() != h.stagedContentVersion) {
		h.mu.Unlock()
		w.logMigrationRefusal(path, "buffer holds bytes the landing did not carry")
		return nil
	}
	flags, callerIno := h.flags, h.ino
	h.mu.Unlock()
	_ = callerIno

	handle, ok, err := w.opts.ExtentOpener.OpenExisting(
		context.Background(), path, flags, landedID, committedRev, fs.Caller{})
	if err != nil {
		w.logMigrationRefusal(path, fmt.Sprintf("opening an engine handle failed: %v", err))
		return nil
	}
	if !ok {
		// Not extent (an existing classic target is never converted), a
		// replacement took the name, or the open failed: keep this plane's
		// buffering. A later landing retries.
		w.logMigrationRefusal(path, "engine declined: layout not extent, or the name now holds another object")
		return nil
	}
	if !w.adoptExtentHandle(h, handle, landedID) {
		return handle
	}
	return nil
}

// adoptExtentHandle installs e as the handle's data plane and drops the
// buffering state the engine now supersedes. It re-checks the cleanliness
// invariant under h.mu: a write that slipped in between the caller's gate
// and this call keeps the handle on its own buffer.
func (w *Writeback) adoptExtentHandle(h *bufferingHandle, e fs.Handle, landedID string) bool {
	h.mu.Lock()
	if h.extent != nil || h.unlinked || h.releasing || !h.landed {
		h.mu.Unlock()
		return false
	}
	if h.dirty || (h.buf != nil && h.buf.ContentVersion() != h.stagedContentVersion) {
		h.mu.Unlock()
		return false
	}
	h.extent = e
	if h.resourceID == "" {
		h.resourceID = landedID
	}
	// A chmod that arrived while the buffer was dirty was deferred to the
	// next publication boundary (`pendingMode`). The engine handle does not
	// know about it and this plane will never see another boundary for this
	// descriptor, so the deferred mode has to be captured here and pushed
	// out by the caller — otherwise a promoted file keeps the permissions
	// it had before the chmod.
	//
	// Keep pendingMode/hasPendingMode armed on h until flushMigratedMode
	// succeeds below; modeMu + modeSeq order this best-effort apply against
	// any concurrent migrated chmod, and Sync/Flush/Release retry on error.
	hasPendingMode := h.hasPendingMode
	// The engine owns the bytes now: retire the local staging state so a
	// later flush cannot publish this stale image over the engine's.
	h.dirty = false
	h.visTrunc = false
	h.trunc = false
	if h.buf != nil {
		h.buf.ClearDirty()
	}
	pendingShadow := h.pendingShadowGen
	pendingFile := h.pendingFile
	snapshotFile, snapshotQuota := h.takeSnapshotFileLocked()
	liveSpillFile := h.liveSpillFile
	h.pendingShadowGen = 0
	h.pendingImage = nil
	h.pendingFile = nil
	h.pendingFileSize = 0
	h.liveSpillFile = nil
	h.mu.Unlock()

	if pendingShadow != 0 && w.opts.Staging != nil {
		w.opts.Staging.Shadow.Unpin(pendingShadow)
	}
	if pendingFile != nil {
		_ = pendingFile.Close()
	}
	h.releaseSnapshotFile(snapshotFile, snapshotQuota)
	if liveSpillFile != nil {
		_ = liveSpillFile.Close()
	}
	if hasPendingMode {
		if w.testBeforeAdoptModeFlush != nil {
			w.testBeforeAdoptModeFlush()
		}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		if err := h.flushMigratedMode(ctx); err != nil {
			safeLogPrintf("writeback: apply deferred chmod after extent migration for %s: %v", h.path, err)
		}
		cancel()
	}
	return true
}

func (w *Writeback) sharedMain() bool {
	return !w.opts.Exclusive && (w.opts.Client == nil || w.opts.Client.ViewBinding().LayerID == "")
}

func (w *Writeback) setRemoteMode(ctx context.Context, path, resourceID string, mode uint32, byInode bool) error {
	perm := remoteChmodMode(mode)
	if !byInode {
		return retryPostUploadMode(ctx, func() error {
			return w.opts.Client.ChmodCtx(ctx, w.remotePath(path), perm)
		})
	}
	if resourceID == "" {
		return syscall.ESTALE
	}
	// A descriptor must keep targeting the original inode even if its
	// pathname now names a different file.
	_, err := w.opts.Client.V2MetaSetAttr(ctx, client.V2MetaSetAttrRequest{NodeID: resourceID, Mode: &perm})
	var me *client.V2MetaError
	if errors.As(err, &me) {
		if me.Code == client.V2MetaErrCodeNotFound {
			return syscall.ESTALE
		}
		if setAttrUnsupported(me) {
			return syscall.EOPNOTSUPP
		}
	}
	return err
}

func modeForbidden(err error) bool {
	var me *client.V2MetaError
	return client.IsForbidden(err) || errors.As(err, &me) && me.StatusCode == http.StatusForbidden
}

func (h *bufferingHandle) clearPendingMode(seq uint64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.modeSeq == seq {
		h.clearPendingModeLocked()
	}
}

func (h *bufferingHandle) clearPendingModeLocked() {
	h.pendingMode, h.hasPendingMode = 0, false
	h.modeAppliedImage, h.retryMode = stagedImageID{}, false
}

var errChmodRetargeted = errors.New("chmod handle retargeted")

func (h *bufferingHandle) applyExplicitMode(ctx context.Context, path string, mode uint32, mySeq uint64, byInode bool) error {
	if h.w == nil || h.w.opts.Client == nil {
		return nil
	}
	h.modeMu.Lock()
	defer h.modeMu.Unlock()
	h.mu.Lock()
	if h.path != path {
		h.mu.Unlock()
		return errChmodRetargeted
	}
	objGen, resourceID, modeImage, unlinked := h.objGen, h.resourceID, h.modeImage, h.unlinked
	superseded := h.modeSeq != mySeq
	h.mu.Unlock()
	if unlinked || superseded {
		return nil
	}
	err := h.w.setRemoteMode(ctx, path, resourceID, mode, byInode)
	// A token denied chmod cannot satisfy an older deferred mode either.
	// Always report the denial to the explicit caller.
	if err == nil || modeForbidden(err) {
		h.clearPendingMode(mySeq)
	}
	if err == nil {
		h.w.retireOlderUnstagedModes(path, h, objGen, resourceID, modeImage, mySeq)
	}
	return err
}

// A known resource ID takes precedence over local object or image identity.
func (h *bufferingHandle) sameModeObjectLocked(objGen uint64, resourceID string, images ...stagedImageID) bool {
	if resourceID != "" && h.resourceID != "" {
		return h.resourceID == resourceID
	}
	return objGen != 0 && h.objGen == objGen || h.modeImage.gen != 0 && slices.Contains(images, h.modeImage)
}

// A successful remote chmod supersedes older deferred chmods and retries
// that a sibling could otherwise publish on its next write or close.
func (w *Writeback) retireOlderUnstagedModes(path string, h *bufferingHandle, objGen uint64, resourceID string, modeImage stagedImageID, seq uint64) {
	w.regMu.Lock()
	siblings := maps.Clone(w.liveByPath[path])
	w.regMu.Unlock()
	delete(siblings, h)
	for sib := range siblings {
		sib.mu.Lock()
		if sib.path == path && !sib.unlinked && sib.sameModeObjectLocked(objGen, resourceID, modeImage) &&
			sib.hasPendingMode && sib.modeAppliedImage.gen == 0 && sib.modeSeq > 0 && sib.modeSeq < seq {
			sib.clearPendingModeLocked()
		}
		sib.mu.Unlock()
	}
}

func (h *bufferingHandle) flushMigratedMode(ctx context.Context) error {
	if h.w == nil || h.w.opts.Client == nil {
		return nil
	}
	h.modeMu.Lock()
	defer h.modeMu.Unlock()
	h.mu.Lock()
	mode, has, seq := h.pendingMode, h.hasPendingMode, h.modeSeq
	path, resourceID, unlinked := h.path, h.resourceID, h.unlinked
	h.mu.Unlock()
	if !has || unlinked {
		return nil
	}
	err := h.w.setRemoteMode(ctx, path, resourceID, mode, h.w.sharedMain())
	if err != nil && !modeForbidden(err) {
		return err
	}
	h.clearPendingMode(seq)
	return nil
}

// Unwrap exposes the terminal handle below so inner extensions can resolve
// their own handle type for FD-directed operations.
func (h *bufferingHandle) Unwrap() fs.Handle {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.extent != nil {
		return h.extent
	}
	return h.inner
}

// UnwrapHandle is the name the FUSE facade's capability probes follow (it is
// how the lock namespace is found). Without it the probe stops at this handle,
// so a MIGRATED descriptor would never reach the engine's lock table and would
// fall back to the facade's — two tables for one file, each blind to the
// other.
func (h *bufferingHandle) UnwrapHandle() fs.Handle { return h.Unwrap() }

// extentHandle returns the engine handle after a promotion migration, or nil
// while this descriptor still owns its own buffering. Callers that MUTATE
// state must not use this: read h.extent under the same lock that guards the
// mutation (see Write and Release), or adoption can land in between.
func (h *bufferingHandle) extentHandle() fs.Handle {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.extent
}

// migratedLocked reports the engine handle once this descriptor migrated.
// The caller holds h.mu.
func (h *bufferingHandle) migratedLocked() fs.Handle {
	return h.extent
}

// Anonymous reports that the handle's name is gone/replaced and its bytes// Anonymous reports that the handle's name is gone/replaced and its bytes
// come from a private snapshot: outer path-keyed caches must not answer for
// it.
func (h *bufferingHandle) Anonymous() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.unlinked
}

// IsRemoteNamespaceReadable reports whether a read through this handle
// serves the ORDINARY remote namespace right now — the claim the outer
// cache needs before its sequential prefetcher fetches blocks from the
// remote behind the handle (v1 armed it for clean read-only opens and
// served every local tier before a prefetch hit). It is false whenever a
// tier of Read would answer from local bytes: this descriptor's buffer or
// snapshot, or a path-level image (a live dirty writer, a staged or
// pending image on the path or a hardlink alias). Otherwise the terminal's
// own claim is forwarded, so a plane that does not read the remote
// namespace (an overlay token, an extent handle) stays excluded.
func (h *bufferingHandle) IsRemoteNamespaceReadable() bool {
	h.mu.Lock()
	inner := h.inner
	local := inner == nil || h.buf != nil || h.dirty || h.isNew || h.trunc || h.unlinked ||
		h.pendingImage != nil || h.pendingFile != nil || h.pendingShadowGen != 0
	h.mu.Unlock()
	if local || h.w.pathHasLocalImage(h) {
		return false
	}
	r, ok := inner.(interface{ IsRemoteNamespaceReadable() bool })
	return ok && r.IsRemoteNamespaceReadable()
}

// pathHasLocalImage reports whether a clean descriptor's read would be
// answered by a local tier of Read instead of the remote namespace — the
// path-level state no handle field records: a staged .dat/.meta image, a
// dirty buffer on any live sibling of the inode (same-path fds and
// hardlink aliases, the set readLiveWriter/readVisibleSiblingImage serve
// from), or a pending (released, not yet landed) image on the path or an
// alias (readAliasStagedImage). A sibling mid-mutation (its lock held) is
// treated as a local image: fail closed, the tier below decides.
func (w *Writeback) pathHasLocalImage(h *bufferingHandle) bool {
	ino, path := w.identityOf(h)
	if w.wbCache != nil {
		if _, ok := w.wbCache.GetMeta(path); ok {
			return true
		}
	}
	for _, sib := range w.inodeHandles(ino, path) {
		if sib == h {
			continue
		}
		if !sib.mu.TryLock() {
			return true
		}
		dirty := sib.dirty && sib.buf != nil && !sib.unlinked
		sib.mu.Unlock()
		if dirty {
			return true
		}
	}
	if w.opts.Staging != nil {
		for _, alias := range w.inodeAliasPaths(ino, path) {
			if w.opts.Staging.Pending.HasPending(alias) {
				return true
			}
		}
	}
	return false
}

type unlinkSnapState struct {
	done chan struct{}
	err  error
}

func (h *bufferingHandle) endLinkedRead() {
	h.mu.Lock()
	h.linkedReadCount--
	if h.linkedReadCount <= 0 && h.linkedReadsIdle != nil {
		close(h.linkedReadsIdle)
		h.linkedReadsIdle = nil
	}
	h.mu.Unlock()
}

// Read implements fs.Handle.
func (h *bufferingHandle) Read(ctx context.Context, off int64, dest []byte) (int, error) {
	// A migrated descriptor reads through the engine: its bytes are the
	// engine's, and the local buffer was drained at migration time.
	if e := h.extentHandle(); e != nil {
		return e.Read(ctx, off, dest)
	}
	linkedReadActive := false
	finishLinkedRead := func() {
		if linkedReadActive {
			linkedReadActive = false
			h.endLinkedRead()
		}
	}
	defer finishLinkedRead()

	for {
		h.mu.Lock()
		if h.unlinked && h.unlinkSnap != nil {
			waitSnap := h.unlinkSnap.done
			select {
			case <-waitSnap:
			default:
				h.mu.Unlock()
				select {
				case <-waitSnap:
				case <-ctx.Done():
					return 0, ctx.Err()
				}
				continue
			}
		}
		if !h.unlinked {
			h.linkedReadCount++
			linkedReadActive = true
		}
		break
	}
	if !linkedReadActive && h.buf == nil && h.objGen != 0 {
		myObjGen := h.objGen
		h.mu.Unlock()
		if n, ok, derr := h.w.readDirtySiblingByObj(ctx, myObjGen, h, off, dest); derr != nil {
			return 0, derr
		} else if ok {
			return n, nil
		}
		h.mu.Lock()
	}
	if (h.unlinked || h.fencedSnap) && h.pendingImage != nil {
		if off < 0 || off >= int64(len(h.pendingImage)) {
			h.mu.Unlock()
			return 0, nil
		}
		n := copy(dest, h.pendingImage[off:])
		h.mu.Unlock()
		return n, nil
	}
	if (h.unlinked || h.fencedSnap) && h.pendingFile != nil {
		f, size := h.pendingFile, h.pendingFileSize
		h.mu.Unlock()
		if off < 0 || off >= size {
			return 0, nil
		}
		return f.ReadAt(dest, off)
	}
	if h.buf == nil {
		isNew := h.isNew
		reopenedNoCreat := h.reopenedNoCreat
		path := h.path
		unlinked := h.unlinked
		if !isNew && !unlinked && h.flags&uint32(syscall.O_ACCMODE) != uint32(syscall.O_RDONLY) {
			// OpenWritable preload: the first touch materializes the staged
			// .dat/.meta image (newer than the remote) instead of serving the
			// remote's stale bytes. Read-only handles stay bufferless so later
			// reads always consult live sibling writers first. Never acquire
			// sibling handle mutexes while h.mu is held.
			if h.w.wbCache != nil {
				if _, ok := h.w.wbCache.GetMeta(path); ok && !h.w.hasDirtySiblingTry(path, h) {
					if err := h.ensureBufferLocked(ctx); err == nil && h.buf != nil {
						if err := h.buf.EnsurePartsForWrite(off, int64(len(dest))); err != nil {
							h.mu.Unlock()
							return 0, err
						}
						n := h.buf.ReadAt(off, dest)
						if end := h.buf.Size() - off; end < int64(len(dest)) {
							if end < 0 {
								end = 0
							}
							n = int(end)
						}
						h.mu.Unlock()
						return n, nil
					}
				}
			}
		}
		h.mu.Unlock()
		if !unlinked {
			h.w.notifyTestGate("read:beforeLiveWriter")
			// Read-your-writes across fds (v1 readSamePathDirtyHandleVisibleRange):
			// an unflushed dirty buffer is POSIX-visible to every fd of the
			// file — including sibling handles opened on a still-unlanded create.
			if n, ok, lerr := h.readLiveWriter(ctx, off, dest); lerr != nil {
				return 0, lerr
			} else if ok {
				return n, nil
			}
			// #984 sibling visibility: the inode's newest uncommitted image —
			// an fd-truncate owner's buffer, or any dirty sibling writer's —
			// serves readers on ANY pathname of the inode (hardlink aliases
			// included). Fail-closed EAGAIN after a bounded retry when the
			// image holder stays busy; never stale bytes.
			if n, ok, err := h.w.readVisibleSiblingImage(ctx, h, off, dest); err != nil {
				return 0, err
			} else if ok {
				return n, nil
			}
		}
		if isNew && !reopenedNoCreat {
			return 0, nil // nothing written yet
		}
		if !unlinked && h.w.wbCache != nil && (h.w.opts.Staging == nil || !h.w.opts.Staging.Pending.HasPending(path)) {
			if data, ok := h.w.wbCache.Get(path); ok {
				if off < 0 || off >= int64(len(data)) {
					return 0, nil
				}
				return copy(dest, data[off:]), nil
			}
		}
		// An ANONYMOUS fd (its name was unlinked or overwritten) reads its
		// own unlink snapshot FIRST: the pending/shadow tiers below now
		// describe a REPLACEMENT object that may have reused the name, and
		// consulting them first would serve the new file's bytes on the old fd.
		// Pre-unlink admitted reads (linkedReadActive == true && !unlinked)
		// keep serving the original object while markUnlinkedSnapshot waits on
		// readDrains before deleting or replacing the name.
		if unlinked || !linkedReadActive {
			if h.w.opts.Staging != nil && h.w.unlinkedShadowServed(path) {
				if pin := h.w.unlinkedShadowPinFor(path); pin != 0 {
					n, rerr := h.w.opts.Staging.Shadow.ReadAtGen(pin, off, dest)
					if rerr == nil || rerr == io.EOF {
						return n, nil
					}
					return 0, fs.ErrNotFound
				}
				return 0, fs.ErrNotFound
			}
			if h.inner == nil {
				if h.pendingShadowGen != 0 && h.w.opts.Staging != nil {
					n, rerr := h.w.opts.Staging.Shadow.ReadAtGen(h.pendingShadowGen, off, dest)
					if rerr == nil || rerr == io.EOF {
						return n, nil
					}
				}
				return 0, fs.ErrNotFound
			}
			return h.inner.Read(ctx, off, dest)
		}
		// Read-your-staged-writes (v1 pendingIndex overlay): a released handle's
		// image lives in the shadow store until the queue lands it — the remote
		// still 404s inside that window and the .dat/.meta entry is gone (the
		// queue owns the upload), so serve the staged bytes. The pending
		// meta's size is the image's size — the open-time base size is the
		// pre-mutation remote row and would reject a truncated image. A
		// witness-only marker supplies none of that (its Size is deliberately
		// zero and it has no shadow): it must not answer the read at all —
		// the remote image under this fd is the data, and the witness only
		// fails fsync barriers closed.
		if h.w.opts.Staging != nil && h.w.opts.Staging.Pending.HasPending(path) {
			if meta, mok := h.w.pendingImageMeta(path); mok && meta != nil {
				// The pending image is authoritative for this path: a read AT or
				// beyond its size is EOF, not a fall-through to the stale
				// remote/session tiers (a ftruncate to 5 then a read at 5 served
				// four bytes of the pre-truncate remote).
				if off >= meta.Size {
					return 0, nil
				}
				if n, kok, rerr := readShadowRangeFenced(h.w.opts.Staging.Shadow, path, meta.Size, off, dest); rerr != nil {
					return 0, rerr
				} else if kok {
					return n, nil
				}
			}
		}
		// #984 staged alias tier: a truncating sibling flushed on ITS
		// pathname — while that entry is still pending it is the inode's
		// newest durable image, and this fd must not fall through to the
		// stale remote base underneath.
		if n, ok := h.w.readAliasStagedImage(h, off, dest); ok {
			return n, nil
		}
		if h.inner == nil {
			h.mu.Lock()
			curPath := h.path
			stillNew := h.isNew
			h.mu.Unlock()
			// For linked handles without a terminal commit failure, prefer a
			// landed remote image ahead of an open-time pendingImage/pendingShadowGen
			// capture so a sibling write that subsequently landed and drained is
			// visible. If the pending write terminally failed (never landed), keep
			// serving the captured local image below instead of stale remote bytes.
			// linkedReadCount fences OpUnlink/rename-over until this read returns.
			if !stillNew && !h.w.hasLiveUnlandedCreate(curPath) && h.w.pathTerminalFailure(curPath) == nil {
				if n, ok, rerr := h.w.readRemoteRangeFallback(ctx, curPath, off, dest); ok || rerr != nil {
					return n, rerr
				}
			}
			h.mu.Lock()
			if h.pendingImage != nil {
				if off < 0 || off >= int64(len(h.pendingImage)) {
					h.mu.Unlock()
					return 0, nil
				}
				n := copy(dest, h.pendingImage[off:])
				h.mu.Unlock()
				return n, nil
			}
			h.mu.Unlock()
			if h.pendingShadowGen != 0 && h.w.opts.Staging != nil {
				gen := h.pendingShadowGen
				n, rerr := h.w.opts.Staging.Shadow.ReadAtGen(gen, off, dest)
				if rerr == nil || rerr == io.EOF {
					return n, nil
				}
			}
			if stillNew || h.w.hasLiveUnlandedCreate(curPath) {
				return 0, nil
			}
			return 0, fs.ErrNotFound
		}
		h.mu.Lock()
		if h.pendingImage != nil {
			if off < 0 || off >= int64(len(h.pendingImage)) {
				h.mu.Unlock()
				return 0, nil
			}
			n := copy(dest, h.pendingImage[off:])
			h.mu.Unlock()
			return n, nil
		}
		h.mu.Unlock()
		if h.pendingShadowGen != 0 && h.w.opts.Staging != nil {
			gen := h.pendingShadowGen
			n, rerr := h.w.opts.Staging.Shadow.ReadAtGen(gen, off, dest)
			if rerr == nil || rerr == io.EOF {
				return n, nil
			}
		}
		return h.inner.Read(ctx, off, dest)
	}
	// If this handle only holds a clean preloaded buffer, let any newer dirty
	// sibling writer answer first before serving our cached copy.
	if !h.dirty && !h.unlinked {
		h.mu.Unlock()
		if n, ok, lerr := h.readLiveWriter(ctx, off, dest); lerr != nil {
			return 0, lerr
		} else if ok {
			return n, nil
		}
		if n, ok, err := h.w.readVisibleSiblingImage(ctx, h, off, dest); err != nil {
			return 0, err
		} else if ok {
			return n, nil
		}
		h.mu.Lock()
		if h.buf == nil {
			h.mu.Unlock()
			finishLinkedRead()
			return h.Read(ctx, off, dest)
		}
	}
	// Load every part the read touches before serving: ReadAt zero-fills
	// unloaded parts, which is only correct for regions beyond the remote
	// base (EnsureLoaded-before-read).
	if err := h.buf.EnsurePartsForWrite(off, int64(len(dest))); err != nil {
		h.mu.Unlock()
		return 0, err
	}
	n := h.buf.ReadAt(off, dest)
	if end := h.buf.Size() - off; end < int64(len(dest)) {
		if end < 0 {
			end = 0
		}
		n = int(end)
	}
	h.mu.Unlock()
	return n, nil
}

// readLiveWriter serves a clean handle's read from the live writer's dirty
// buffer (v1 readSamePathDirtyHandleVisibleRange): POSIX makes an unflushed
// write visible to every fd of the file. ok=false when no live writer holds
// a dirty buffer (fall through to the staged/remote tiers).
func (h *bufferingHandle) readLiveWriter(ctx context.Context, off int64, dest []byte) (int, bool, error) {
	h.mu.Lock()
	path := h.path
	unlinked := h.unlinked
	myObjGen := h.objGen
	h.mu.Unlock()
	if unlinked {
		return 0, false, nil
	}
	writer := h.w.dirtyLiveWriterAtPath(path, h)
	if writer == nil {
		return 0, false, nil
	}
	writer.mu.Lock()
	defer writer.mu.Unlock()
	if !writer.dirty || writer.buf == nil || writer.unlinked {
		return 0, false, nil
	}
	if myObjGen != 0 && writer.objGen != 0 && writer.objGen != myObjGen {
		return 0, false, nil
	}
	if err := writer.ensureBufferLocked(ctx); err != nil || writer.buf == nil {
		return 0, false, nil
	}
	// Lazy base parts must load before the read: ReadAt zero-fills unloaded
	// parts, which is only correct beyond the retained remote image (a
	// 12MiB file with a 1MiB preload served four NULs at 8MiB).
	if err := writer.buf.EnsurePartsForWrite(off, int64(len(dest))); err != nil {
		return 0, false, err
	}
	n := writer.buf.ReadAt(off, dest)
	if end := writer.buf.Size() - off; end < int64(len(dest)) {
		if end < 0 {
			end = 0
		}
		n = int(end)
	}
	return n, true, nil
}

// Write implements fs.Handle.
func (h *bufferingHandle) Write(ctx context.Context, off int64, data []byte) error {
	if h.w.rolledBack.Load() {
		return errLayerRolledBack
	}
	err := h.write(ctx, off, data)
	if err == nil && h.w.rolledBack.Load() {
		return errLayerRolledBack
	}
	return err
}

func (h *bufferingHandle) write(ctx context.Context, off int64, data []byte) error {
	// The plane choice and the buffer mutation share ONE critical section.
	// Adoption takes h.mu, so a write either observes the migration and
	// forwards to the engine, or it completes on the buffer BEFORE adoption
	// can inspect it — and adoption then sees a dirty/advanced buffer and
	// refuses. Selecting the plane outside the lock let this sequence slip
	// through: writer reads nil, adoption installs the engine handle while
	// the buffer still looks clean, writer then mutates the OLD buffer, and
	// every later Sync/Flush/Release publishes through the engine and never
	// carries those acknowledged bytes.
	var coUnlock func()
	var coObjGen uint64
	releaseCoOpen := func() {
		if coUnlock != nil {
			coUnlock()
			coUnlock = nil
		}
	}
	defer releaseCoOpen()
	for {
		h.mu.Lock()
		if e := h.migratedLocked(); e != nil {
			h.mu.Unlock()
			releaseCoOpen()
			return e.Write(ctx, off, data)
		}
		needCoOpen := h.objGen != 0 && !h.unlinked && !h.appendParticipant()
		if !needCoOpen || coObjGen == h.objGen {
			break
		}
		targetObj := h.objGen
		h.mu.Unlock()
		releaseCoOpen()
		coObjGen = targetObj
		h.w.notifyTestGate("write:coOpenEntering")
		if h.w.testGateHook.Load() != nil {
			if u, ok := h.w.coOpenLocks.tryLock(objLockKey(coObjGen)); ok {
				coUnlock = u
			} else {
				h.w.notifyTestGate("write:coOpenContended")
				coUnlock = h.w.coOpenLocks.lock(objLockKey(coObjGen))
			}
		} else {
			coUnlock = h.w.coOpenLocks.lock(objLockKey(coObjGen))
		}
		h.w.notifyTestGate("write:coOpenAcquired")
	}
	if coObjGen != 0 && h.buf == nil && !h.trunc && !h.unlinked && !h.appendParticipant() {
		// Pre-seed from any dirty co-open sibling outside h.mu while holding
		// coOpenLocks(coObjGen), restoring spilled parts (or wiring lazy part
		// loads above the materialization cap) so evicted regions never turn
		// into zeros.
		h.mu.Unlock()
		if serr := h.seedFromDirtySiblingForObj(ctx, coObjGen); serr != nil {
			return serr
		}
		h.mu.Lock()
		if e := h.migratedLocked(); e != nil {
			h.mu.Unlock()
			return e.Write(ctx, off, data)
		}
	}
	if err := h.ensureBufferLocked(ctx); err != nil {
		h.mu.Unlock()
		return err
	}
	// #1023: an append composes onto the file's CURRENT image — a
	// sibling writer's buffer or a sibling's landed commit may hold
	// records this handle's buffer has never seen (including everything
	// this handle's empty buffer has yet to write). Refresh before the
	// write lands; a diverged composition retains data and rejects the
	// write.
	if h.appendParticipant() {
		h.mu.Unlock()
		image, landedRev, err := h.w.refreshAppendBase(ctx, h)
		if err != nil {
			return err
		}
		h.mu.Lock()
		if h.w.rolledBack.Load() {
			h.mu.Unlock()
			return errLayerRolledBack
		}
		if e := h.migratedLocked(); e != nil {
			h.mu.Unlock()
			return e.Write(ctx, off, data)
		}
		if image != nil && (!bytes.Equal(image, h.buf.Bytes()) || landedRev > h.baseRev) {
			if err := h.adoptAppendImageLocked(image, landedRev); err != nil {
				h.mu.Unlock()
				return err
			}
		}
	}
	if h.w.rolledBack.Load() {
		h.mu.Unlock()
		return errLayerRolledBack
	}
	// O_APPEND: the kernel may deliver off=0; the write lands at the
	// buffer tail (append semantics for buffered handles).
	if h.flags&uint32(syscall.O_APPEND) != 0 && off == 0 {
		off = h.buf.Size()
	}
	if err := h.maybeArmStreaming(); err != nil {
		h.mu.Unlock()
		return err
	}
	if _, err := h.buf.Write(off, data); err != nil {
		h.mu.Unlock()
		return err
	}
	h.maybeSpillLivePartsLocked(off)
	h.wgen++
	h.dirty = true
	h.delegatedDirty = false
	// Stamp the mutation epoch (#984): sibling readers compare epochs to
	// serve the inode's newest uncommitted image.
	h.mutSeq = h.w.nextMutSeq()
	propagate := h.objGen != 0 && !h.unlinked && !h.appendParticipant()
	writeObjGen := h.objGen
	writeOff := off
	writeSeq := h.mutSeq
	policy := h.w.opts.Policy
	forceSync := h.forceSync
	h.mu.Unlock()

	if propagate {
		h.w.notifyTestGate("write:beforePropagate")
		h.w.propagateSiblingWriteByObj(writeObjGen, h, writeOff, data, writeSeq)
	}
	releaseCoOpen()

	if policy == PolicyWriteSync || forceSync {
		return h.commitLocked(ctx)
	}
	return nil
}

// DrainFlush publishes the buffered image through the durable track for a
// mount-drain of an OPEN handle (v1 FlushAll): unlike the kernel Flush —
// which only snapshots locally and lets Release own the upload — no close
// boundary is coming, so the image stages into the ledger now and the
// facade's chain drain waits for the landing.
// flushLiveExtent flushes h's migrated engine handle when h has migrated and
// has not yet entered/completed Release. It tracks migratedFlushing so
// releaseMigrated waits for active engine flushes before calling e.Release,
// preventing post-release e.Flush calls across late/deferred Flush or
// DrainFlush boundaries.
func (h *bufferingHandle) flushLiveExtent(ctx context.Context, waitReleasing bool) (bool, error) {
	h.mu.Lock()
	if h.extent == nil {
		h.mu.Unlock()
		return false, nil
	}
	if h.closed {
		h.mu.Unlock()
		return true, nil
	}
	if h.releasing {
		done := h.migratedReleaseDone
		h.mu.Unlock()
		if waitReleasing && done != nil {
			select {
			case <-done:
			case <-ctx.Done():
				return true, ctx.Err()
			}
		}
		return true, nil
	}
	e := h.extent
	h.migratedFlushing++
	h.mu.Unlock()
	defer func() {
		h.mu.Lock()
		h.migratedFlushing--
		if h.migratedFlushing == 0 && h.migratedFlushIdle != nil {
			close(h.migratedFlushIdle)
			h.migratedFlushIdle = nil
		}
		h.mu.Unlock()
	}()
	if err := e.Flush(ctx); err != nil {
		return true, err
	}
	return true, h.flushMigratedMode(ctx)
}

type drainUploadFlight struct {
	done chan struct{}
	gen  uint64
	err  error
}

func (h *bufferingHandle) DrainFlush(ctx context.Context) (err error) {
	if handled, ferr := h.flushLiveExtent(ctx, true); handled {
		return ferr
	}
	callerCtx := ctx
	defer func() {
		if err != nil {
			return
		}
		if handled, ferr := h.flushLiveExtent(callerCtx, true); handled {
			err = ferr
		}
	}()
	for {
		h.w.notifyTestGate("drain:flushMu")
		h.flushMu.Lock()
		flushUnlocked := false
		unlockFlush := func() {
			if !flushUnlocked {
				flushUnlocked = true
				h.flushMu.Unlock()
			}
		}
		if handled, ferr := h.flushLiveExtent(ctx, true); handled {
			unlockFlush()
			return ferr
		}
		h.mu.Lock()
		flight := h.drainFlight
		curPath := h.path
		curDirty, curGen := h.dirty, h.wgen
		if flight != nil {
			h.mu.Unlock()
			unlockFlush()
			h.w.notifyTestGate("drain:flight")
			select {
			case <-flight.done:
			case <-ctx.Done():
				return ctx.Err()
			}
			if flight.err != nil {
				return flight.err
			}
			if !curDirty && curGen <= flight.gen {
				if !h.w.waitPathCommitCtx(ctx, curPath) {
					return fs.StatusErrorOf(gofuse.Status(syscall.EAGAIN))
				}
				if ferr := h.w.pathTerminalFailure(curPath); ferr != nil {
					return ferr
				}
				h.mu.Lock()
				conflictErr := h.unresolvedConflictErrLocked()
				h.mu.Unlock()
				if conflictErr != nil {
					return conflictErr
				}
				return nil
			}
			continue
		}
		if h.closed {
			h.mu.Unlock()
			unlockFlush()
			if !h.w.waitPathCommitCtx(ctx, curPath) {
				return fs.StatusErrorOf(gofuse.Status(syscall.EAGAIN))
			}
			if ferr := h.w.pathTerminalFailure(curPath); ferr != nil {
				return ferr
			}
			return nil
		}
		staged, unlinked := h.stagedToCache, h.unlinked
		dirty, uploadGen := h.dirty, h.wgen
		if !dirty && staged {
			uploadGen = h.stagedCacheWgen
		}
		uploadPath := h.path
		h.stagedToCache = false
		h.mu.Unlock()

		landWriteCache := func(stageGen uint64) error {
			myFlight := &drainUploadFlight{
				done: make(chan struct{}),
				gen:  stageGen,
			}
			h.mu.Lock()
			h.drainFlight = myFlight
			h.mu.Unlock()
			var landErr error
			defer func() {
				if landErr != nil && h.w.wbCache != nil {
					if _, ok := h.w.wbCache.GetMeta(uploadPath); ok {
						submit := false
						h.mu.Lock()
						if h.path == uploadPath && !h.unlinked {
							if !h.closed && !h.releasing {
								h.stagedToCache = true
							} else {
								submit = true
							}
						}
						h.mu.Unlock()
						if submit && h.w.uploader != nil {
							h.w.uploader.Submit(uploadPath)
						}
					}
				}
				h.mu.Lock()
				myFlight.err = landErr
				if h.drainFlight == myFlight {
					h.drainFlight = nil
				}
				h.mu.Unlock()
				close(myFlight.done)
			}()
			supersedesGen, failureSeq := h.stagedLandingFence(uploadPath)
			unlockFlush()
			rev, meta, uploadErr := h.w.uploader.uploadSyncWithMetadata(ctx, uploadPath)
			if uploadErr != nil {
				landErr = mapErr(uploadErr)
				return landErr
			}
			if meta != nil {
				h.mu.Lock()
				if h.path == uploadPath {
					h.retireDirtyLocked(stageGen)
					if h.stagedCacheGen == 0 || h.stagedCacheGen == meta.Generation {
						h.markLandedGenLocked(rev, stageGen)
					} else {
						h.markLandedLocked(rev)
					}
				}
				h.mu.Unlock()
				h.w.resolveLandedStaging(uploadPath, rev, supersedesGen, failureSeq)
			}
			h.mu.Lock()
			conflictErr := h.unresolvedConflictErrLocked()
			h.mu.Unlock()
			if conflictErr != nil {
				landErr = conflictErr
				return landErr
			}
			return nil
		}

		retainBuffer := false
		if staged && !unlinked && h.w.uploader != nil && h.w.wbCache != nil {
			// No GetMeta pre-gate: the uploader's state lookup distinguishes
			// "another upload consumed it" from "its only copy was pruned", and
			// skipping on the latter would report a durable drain that never
			// happened.
			useCache := true
			if dirty {
				snapshot, stageErr := h.stageToWriteCache(ctx, stageFullDurable)
				if errors.Is(stageErr, errWriteCacheBypass) {
					useCache = false
					retainBuffer = true
				} else if stageErr != nil {
					if _, stillOK := h.w.wbCache.GetMeta(uploadPath); stillOK {
						h.mu.Lock()
						if h.path == uploadPath && !h.unlinked && !h.closed && !h.releasing {
							h.stagedToCache = true
						}
						h.mu.Unlock()
					}
					unlockFlush()
					return stageErr
				}
				if snapshot != nil {
					uploadGen = snapshot.wgen
				}
			}
			if useCache {
				return landWriteCache(uploadGen)
			}
		}
		// Hold flushMu through commitLocked on the normal path so neither Flush nor
		// Release can slip in between the stagedToCache check above and commitLocked.
		// On the sparse-growth bypass path (retainBuffer == true, buffer >= stream
		// threshold), unlock before stageAndEnqueueOpt so a concurrent truncate+Flush
		// triggered from EventStaged can queue on pathLocks ahead of the async upload;
		// pathLocks serializes any concurrent Release's stageAndEnqueue on the same
		// generation.
		if retainBuffer && h.w.queue != nil && h.w.opts.Staging != nil {
			unlockFlush()
			err = h.stageAndEnqueueOpt(ctx, !h.w.lazy, false, true)
		} else {
			err = h.commitLocked(ctx)
			unlockFlush()
		}
		if err != nil {
			return err
		}
		if !h.w.waitPathCommitCtx(ctx, uploadPath) {
			return fs.StatusErrorOf(gofuse.Status(syscall.EAGAIN))
		}
		// The queue finished the path, but "finished" includes a terminal
		// failure: reporting success here would certify a file whose image never
		// landed.
		if ferr := h.w.pathTerminalFailure(uploadPath); ferr != nil {
			return ferr
		}
		h.mu.Lock()
		conflictErr := h.unresolvedConflictErrLocked()
		h.mu.Unlock()
		if conflictErr != nil {
			return conflictErr
		}
		return nil
	}
}

// syncWaitDeadlineSizeLocked reports the image a strict Sync may have to wait
// out on the queue: the handle's buffer when one exists, otherwise the staged
// pending image a re-opened handle serves (buf stays nil there — a 2GiB spill
// re-opened mid-upload must scale the wait like the writer's own fsync, not
// fall back to the 60s floor).
func (h *bufferingHandle) syncWaitDeadlineSizeLocked() int64 {
	var size int64
	switch {
	case h.buf != nil:
		size = h.buf.Size()
	case h.pendingImage != nil:
		size = int64(len(h.pendingImage))
	default:
		size = h.baseSize
	}
	if h.lastStageSize > size {
		size = h.lastStageSize
	}
	return size
}

// resolveLandedStaging retires path-scoped terminal-failure state after a
// staged write-cache image landed remotely: the landing image contains every
// pending generation at or below the one it composed over at staging time
// (supersedesGen, 0 = unknown → only the in-memory record is considered), and
// failureSeq is the failure stamp observed before the landing attempt — a
// failure recorded after it belongs to a newer generation and must keep
// answering EIO. landedRev <= 0 means the upload no-oped (the entry vanished
// under a queue takeover); nothing landed, so nothing is retired.
func (w *Writeback) resolveLandedStaging(path string, landedRev int64, supersedesGen, failureSeq uint64) {
	if w.queue == nil || landedRev <= 0 {
		return
	}
	w.queue.ClearTerminalFailureIfSeq(path, failureSeq)
	w.queue.ResolveSupersededConflict(path, supersedesGen)
}

// pendingImageState classifies the pending entry at path for a rename's
// terminal-failure transition: a conflict marker (the terminal failure's
// durable record), a LIVE queued image (staged, not yet landed or terminally
// failed), or nothing (resolved). A live entry is NOT durability: it is
// un-landed local state the rename must settle, not certify.
func (w *Writeback) pendingImageState(path string) (gen uint64, size int64, conflict, live bool) {
	if w.opts.Staging == nil || w.opts.Staging.Pending == nil {
		return 0, 0, false, false
	}
	meta, ok := w.opts.Staging.Pending.GetMeta(path)
	if !ok || meta == nil {
		return 0, 0, false, false
	}
	if meta.Kind == staging.PendingConflict {
		return meta.Generation, meta.Size, true, false
	}
	return meta.Generation, meta.Size, false, true
}

// retargetConflictMarkers moves the durable terminal-failure state of a
// completed rename: a conflicted SOURCE's pending entry (and its preserved
// shadow bytes) transfers to the new name — the unlanded image it describes
// now lives there — while without a source conflict the replaced TARGET's
// marker describes a name that no longer exists and is retired.
//
// The transition is decided from generations read UNDER both writeback path
// locks, never from a pre-rename snapshot: the remote rename RPC runs without
// those locks, so a writer can stage a newer image under the old name (and
// terminally fail it) while the rename is in flight. That image's marker must
// follow the name exactly like the captured one's — reporting a fenced-out
// transfer as success would let the caller clear the failure records and
// retarget the handle while the newer unlanded image stays stranded under the
// dead name. When the payload move fails the destination still receives a
// marker (PublishDestination): the remote name has already moved, so
// reporting success there would claim durability for bytes that are still
// only under the old name.
func (w *Writeback) retargetConflictMarkers(ctx context.Context, oldPath, newPath string, fence renameFence, windowWork bool) (uint64, error) {
	return w.transferConflictMarker(ctx, oldPath, newPath, fence, windowWork)
}

// renameWindowWork reports whether a rename pass may find in-window work left
// at oldPath: a queue entry still keyed there, a landed watermark, or an
// unconditional commit stamp advanced past baseline (0 = detect any stamp).
// The stamp is the durable witness the watermarks are not: a landing that
// completed fully (queue and pending cleanup done) and whose watermark the
// event stream then wiped (EventUnverified/EventCheckout clear every
// landed entry) still shows here, so the pass runs its strict old-name
// check instead of taking the no-work early return.
func (w *Writeback) renameWindowWork(oldPath string, baseline uint64) bool {
	if w.queue != nil && w.queue.HasPath(oldPath) {
		return true
	}
	if w.everLanded(oldPath) {
		return true
	}
	return w.queue != nil && w.queue.CommitSeq(oldPath) > baseline
}

// conflictTransferAttempts bounds the fenced-out retries of one locked
// transition pass. Same-path publications are excluded by the writeback path
// locks, so a fence loss means a mutator that publishes without them; the
// bound only keeps a pathological publisher from spinning the rename forever.
const conflictTransferAttempts = 4

// transferConflictMarker drives the durable terminal-failure transition for a
// completed rename (the renamed path itself, or a pending descendant): it
// takes both writeback path locks, re-decides the transition from the LIVE
// generations — a newer conflict under the old name belongs to the object that
// now lives at the new name, so its marker must be the one that moves — and
// runs the locked two-phase transaction (prepare, payload move, commit).
// fence carries the destination-incarnation boundary (response time and
// the renamed object's revision); windowWork reports whether in-window work
// existed for oldPath (staged during the RPC, or already landed before the
// response arrived): only then can a worker have landed the in-window image
// under the obsolete name, so only then is the old name statted for
// resurrection.
func (w *Writeback) transferConflictMarker(ctx context.Context, oldPath, newPath string, fence renameFence, windowWork bool) (uint64, error) {
	st := w.opts.Staging
	if st == nil || st.Pending == nil {
		return 0, nil
	}
	unlock := w.lockRenamePaths(oldPath, newPath)
	defer unlock()
	return w.conflictTransitionLocked(ctx, oldPath, newPath, fence, windowWork)
}

// conflictTransitionLocked runs one locked pass of the durable
// terminal-failure transition. The caller holds both writeback path locks;
// a fenced-out begin is retried against fresh reads inside the pass.
// movedAt is the instant the remote rename completed: destination state
// published after it belongs to the new incarnation and must never be
// retired as the replaced incumbent's.
func (w *Writeback) conflictTransitionLocked(ctx context.Context, oldPath, newPath string, fence renameFence, windowWork bool) (uint64, error) {
	st := w.opts.Staging
	for attempt := 0; attempt < conflictTransferAttempts; attempt++ {
		srcPendingGen, _, srcConflict, srcLive := w.pendingImageState(oldPath)
		dstPendingGen, dstConflict, dstLive, dstProtectedEntry := w.dstProtected(newPath, fence)
		if srcLive {
			// A queued image is un-landed local state, and its upload runs
			// against entry.Path — the dead old name: an acknowledgement
			// there is not durability for the renamed object, and its
			// not-found retry would recreate the name. Move the whole
			// obligation to the new name instead.
			installed, rerr := w.retargetQueuedImageLocked(oldPath, newPath, fence)
			if rerr != nil {
				safeLogPrintf("writeback: moving the staged image of %s to %s failed: %v", oldPath, newPath, rerr)
				w.recordTransferFailure(newPath, rerr)
				return 0, rerr
			}
			// Nothing un-landed remains under the old name: the obligation
			// now lives at the new one, and the retargeted handle's strict
			// Sync waits the re-driven landing out itself.
			return installed, nil
		}
		if !srcConflict {
			// Nothing un-landed remains under the old name locally (a
			// landing resolved it): the only marker left to retire is the
			// replaced target's — and only when it is provably the old
			// incumbent's (protected entries keep answering at the name),
			// and never this rename's own installation: the second pass may
			// REPLACE it with a newer publication, but retiring it outright
			// would strip the witness the first pass just installed.
			if dstConflict && !dstProtectedEntry && (fence.ownGen == 0 || dstPendingGen != fence.ownGen) {
				st.Pending.RemoveIfGeneration(newPath, dstPendingGen)
			}
			if !windowWork {
				return 0, nil // nothing was staged in-window: no worker could resurrect
			}
			// The source's local state being gone is not yet proof of
			// durability, though — a worker that reached the old name before
			// these locks may have landed the in-window successor THERE, its
			// not-found retry recreating the dead name. An upload
			// acknowledged at the obsolete pathname cannot count, and a Stat
			// that cannot decide (timeout, 5xx) proves nothing either: the
			// barrier keeps the obligation instead of silently accepting.
			stat, serr := w.opts.Client.StatCtx(ctx, w.remotePath(oldPath))
			switch {
			case serr == nil && stat != nil:
				err := fmt.Errorf("writeback: rename %s -> %s left staged data landed under the obsolete name %s", oldPath, newPath, oldPath)
				safeLogPrintf("%v", err)
				w.recordTransferFailure(newPath, err)
				return 0, err
			case client.IsNotFound(serr):
				return 0, nil // the old name stayed gone
			default:
				err := fmt.Errorf("writeback: rename %s -> %s could not confirm the old name stayed gone: %v", oldPath, newPath, serr)
				safeLogPrintf("%v", err)
				w.recordTransferFailure(newPath, err)
				return 0, err
			}
		}
		if (dstConflict || dstLive) && dstProtectedEntry {
			// The destination already carries an image of the renamed
			// object's NEW incarnation (published after the response, staged
			// over the renamed object's revision, or unreadable): moving the
			// older image over it would discard acknowledged writes. Leave
			// both sides alone and answer EIO at the new name until the
			// newer image settles.
			err := fmt.Errorf("writeback: a newer image already sits at %s; the preserved marker of %s stayed under the old name", newPath, oldPath)
			safeLogPrintf("%v", err)
			w.recordTransferFailure(newPath, err)
			return 0, err
		}
		transfer, ok, berr := st.Pending.BeginConflictTransfer(oldPath, newPath, srcPendingGen, dstPendingGen, st.Shadow)
		if berr != nil {
			// Nothing durable moved: the old name keeps its marker and bytes, but
			// the new name must still refuse to certify the unlanded image.
			safeLogPrintf("writeback: begin conflict transfer %s -> %s failed: %v", oldPath, newPath, berr)
			w.recordTransferFailure(newPath, berr)
			return 0, berr
		}
		if ok {
			return w.finishConflictTransfer(transfer, oldPath, newPath)
		}
		// Fenced out: an endpoint advanced past the generation this attempt
		// fenced on. Retry with the live state.
	}
	err := fmt.Errorf("writeback: conflict transfer %s -> %s could not converge under a racing publication", oldPath, newPath)
	safeLogPrintf("%v", err)
	w.recordTransferFailure(newPath, err)
	return 0, err
}

// renameFence carries what a completed rename knows about the destination's
// incarnation boundary. movedAt is the instant the rename RESPONSE arrived:
// pending state published at either name after it belongs to the renamed
// object's new incarnation (the retargeted writer's own flush, or a fresh
// opener's). srcRev is the renamed object's revision as statted before the
// RPC: a destination staging that carries it composed over the RENAMED
// object — the publication that can happen between the server-side change
// and the response, which no client-side timestamp can place — and can never
// be the replaced incumbent's leftover. Both fences protect; neither retires:
// a destination entry is only provably the replaced incumbent's when it
// matches neither.
type renameFence struct {
	movedAt time.Time
	// preGen is the pending-index generation snapshot of the destination
	// name and every pending entry under the destination prefix, taken
	// BEFORE the remote RPC: pending generations come from one global
	// counter, so a destination entry whose generation equals the snapshot
	// is PROVABLY the pre-rename entry (the replaced incumbent's) and may
	// be retired; any other generation was published during the window and
	// belongs to the renamed object's new incarnation. Revisions cannot do
	// this job: they are per-inode counters, so two objects can carry the
	// same number, and a post-rename opener can even stage create-shaped
	// (its open's revision was cleared for a live dirty sibling).
	preGen map[string]uint64
	// ownGen is the destination generation this rename's own first pass
	// installed (0 = none): the post-retarget second pass may replace
	// exactly that entry — anything else published at the destination
	// meanwhile keeps its protection.
	ownGen uint64
}

// dstProtected classifies the destination's pending entry and reports whether
// it must be treated as the renamed object's NEW incarnation: published after
// the response arrived, or staged against the renamed object's own revision.
// Merely sharing the target pathname — or a timestamp before the response —
// is not evidence of the old object, and a create-shaped base (0) can be
// either side's same-handle succession, so only the two positive fences
// above protect and the rest of the discrimination falls to retirement being
// the exceptional, provable case below them.
func (w *Writeback) dstProtected(path string, fence renameFence) (gen uint64, conflict, live, protected bool) {
	gen, _, conflict, live = w.pendingImageState(path)
	if !conflict && !live {
		return gen, false, false, false
	}
	meta, ok := w.opts.Staging.Pending.GetMeta(path)
	if meta == nil || !ok {
		return gen, conflict, live, true // an entry we cannot read is never retired
	}
	if !meta.CreatedAt.IsZero() && meta.CreatedAt.After(fence.movedAt) {
		return gen, conflict, live, true // published after the response arrived
	}
	if fence.ownGen != 0 && gen == fence.ownGen {
		// This rename's own first-pass installation: the second pass may
		// replace exactly it.
		return gen, conflict, live, false
	}
	// Retirement requires identity evidence, not numerics: the entry's
	// generation must equal the pre-RPC snapshot of this very path (see
	// renameFence). Anything else was published during the window and stays
	// protected.
	if fence.preGen != nil && gen != 0 && fence.preGen[path] == gen {
		return gen, conflict, live, false // provably the pre-rename entry
	}
	return gen, conflict, live, true
}

// settleOldPrefixAfterMove closes the directory rename's final window: a
// child can stage AND COMPLETELY LAND its successor under the obsolete
// prefix between the in-window snapshot and the handle retarget — its
// pending entry is then gone and only the landed watermark remains, which
// the pre-retarget snapshot never contained. The prefix's watermarks were
// wiped before the RPC, so the set read HERE (after the handles moved;
// nothing publishes under the old prefix anymore) contains exactly the
// in-window child landings, completed in the RPC or in the gap alike, and
// each entry-less child gets the same strict old-name check as the renamed
// path itself. In-memory failure records follow the move unconditionally:
// standalone ones (a descendant transfer that could not install its marker,
// bytes left under the pre-move name) have no pending entry, so neither
// prefix loop above carries them.
func (w *Writeback) settleOldPrefixAfterMove(ctx context.Context, op *fs.Op, movedAt time.Time, dstPreGen, dstLandedSnaps, queueLandedSnap map[string]uint64, windowDescendants map[string]bool) {
	prefix := strings.TrimSuffix(op.Path, "/") + "/"
	for p := range w.landedPathsUnderPrefix(prefix) {
		windowDescendants[p] = true
	}
	// The commit-seq deltas again, read at settle time: a child that
	// completed between the response and the handle retarget is here even
	// if the event stream cleared the writeback watermarks meanwhile, and
	// regardless of payload size or entry provenance.
	if w.queue != nil {
		for p, cur := range w.queue.CommitSeqsUnderPrefix(prefix) {
			if cur > queueLandedSnap[p] {
				windowDescendants[p] = true
			}
		}
	}
	hasLedger := w.opts.Staging != nil && w.opts.Staging.Pending != nil
	for path := range windowDescendants {
		if hasLedger && w.opts.Staging.Pending.HasPending(path) {
			continue // the descendant loop moved it
		}
		target := op.Path2 + strings.TrimPrefix(path, op.Path)
		if !hasLedger {
			// No staging ledger (write-sync mounts): there is no pending
			// state to move and no queue to record a failure into. The
			// strict check degrades to existence: an in-window child whose
			// inline write landed under the already-renamed old name is
			// surfaced loudly instead of panicking on the nil ledger.
			if _, serr := w.opts.Client.StatCtx(ctx, w.remotePath(path)); serr == nil {
				safeLogPrintf("writeback: in-window descendant %s landed under the old name after the rename", path)
			}
			continue
		}
		if _, terr := w.transferConflictMarker(ctx, path, target, renameFence{movedAt: movedAt, preGen: dstPreGen}, true); terr != nil {
			safeLogPrintf("writeback: in-window descendant %s did not stay gone: %v", path, terr)
		}
	}
	if w.queue != nil {
		w.queue.RenameTerminalFailuresPrefix(prefix, strings.TrimSuffix(op.Path2, "/")+"/", dstLandedSnaps)
	}
}

// retargetQueuedImage is retargetQueuedImageLocked plus the writeback path
// locks, for callers that do not already hold them (the directory-rename
// descendant loop).
func (w *Writeback) retargetQueuedImage(oldPath, newPath string, fence renameFence) (uint64, error) {
	unlock := w.lockRenamePaths(oldPath, newPath)
	defer unlock()
	installed, err := w.retargetQueuedImageLocked(oldPath, newPath, fence)
	if err != nil {
		w.recordTransferFailure(newPath, err)
		return 0, err
	}
	return installed, nil
}

// retargetQueuedImageLocked moves a LIVE queued image — pending entry, shadow
// bytes, and queue work — from oldPath to newPath while the caller holds both
// writeback path locks, preserving the image's durability obligation at the
// new name: the remote rename is metadata-only, so the object at newPath
// still carries the base revision the image was staged against and the
// re-driven upload CASes cleanly there. Letting the old entry run instead
// would acknowledge the image at the obsolete pathname (or recreate it via
// the upload's not-found retry) while the retargeted handle certifies a
// remote image that never contained the staged bytes.
//
// The move reuses the conflict transfer's two-phase discipline so every
// crash point keeps a recoverable metadata/payload pair: the prepared .meta
// is persisted at the destination while the old name still holds BOTH its
// .meta and its payload, the payload rename follows, and the commit drops
// the old .meta only once the destination pair is durable. A failed payload
// move aborts back to the old name (the prepared .meta is removed, the
// source stays intact) and marks the source entry a conflict so recovery
// preserves it for manual re-drive instead of re-uploading the dead name.
func (w *Writeback) retargetQueuedImageLocked(oldPath, newPath string, fence renameFence) (uint64, error) {
	st := w.opts.Staging
	if w.queue == nil {
		return 0, fmt.Errorf("writeback: no queue to carry the staged image of %s to %s", oldPath, newPath)
	}
	if st.Shadow != nil && !st.Shadow.Has(oldPath) {
		// A live entry without a payload has nothing to pair at the new
		// name; leave it in place for the caller's failure answer.
		return 0, fmt.Errorf("writeback: staged image of %s has no payload to move to %s", oldPath, newPath)
	}
	srcGen, _, srcConflict, srcLive := w.pendingImageState(oldPath)
	if !srcLive && !srcConflict {
		return 0, fmt.Errorf("writeback: staged image of %s vanished before its move to %s", oldPath, newPath)
	}
	dstGen, dstConflict, dstLive, dstProtectedEntry := w.dstProtected(newPath, fence)
	if (dstConflict || dstLive) && dstProtectedEntry {
		// The destination already carries an image of the renamed object's
		// NEW incarnation (published after the response arrived, staged over
		// the renamed object's revision, or unreadable): retiring it as the
		// replaced incumbent would discard acknowledged writes, and landing
		// the older image over it would rewind them. Stop the old name's work
		// (nothing may upload there), preserve the older image under the old
		// name as a conflict (recovery must not re-drive it at the dead
		// name), and answer EIO at the new name until the newer image lands
		// and clears the record.
		if err := w.preserveImageUnderOldName(oldPath, srcGen); err != nil {
			return 0, err
		}
		return 0, fmt.Errorf("writeback: a newer image already sits at %s; the staged image of %s stayed preserved under the old name", newPath, oldPath)
	}
	// Stop the old name's queue work and fence its earlier fsync frames: the
	// worker uploads to entry.Path, and a restart would replay the frames
	// back under the dead name.
	if err := w.queue.CancelQueuedForRename(oldPath); err != nil {
		return 0, err
	}
	// A destination entry that is provably the replaced incumbent's belongs
	// to the object incarnation the completed remote rename already retired:
	// stop its queue work, retire its payload (confirmed, so the incoming
	// metadata can never describe the dead bytes) and drop the entry,
	// leaving the name clean.
	if dstConflict || dstLive {
		if err := w.queue.CancelQueuedForRename(newPath); err != nil {
			return 0, err
		}
		if st.Shadow != nil {
			st.Shadow.Remove(newPath)
			if verr := st.Shadow.VerifyRemoved(newPath); verr != nil {
				return 0, fmt.Errorf("retiring the replaced image of %s: %w", newPath, verr)
			}
		}
		st.Pending.RemoveIfGeneration(newPath, dstGen)
	}
	// Two-phase move (prepare persists the destination .meta first; a crash
	// leaves the old name fully intact, and the committed state leaves the
	// destination pair durable before the old .meta dies).
	transfer, ok, err := st.Pending.BeginConflictTransfer(oldPath, newPath, srcGen, 0, st.Shadow)
	if err != nil || !ok {
		return 0, fmt.Errorf("writeback: begin live-image transfer %s -> %s: ok=%v err=%v", oldPath, newPath, ok, err)
	}
	if !transfer.MovePayload() {
		transfer.Abort()
		if _, merr := st.Pending.MarkConflictIfGeneration(oldPath, srcGen); merr != nil {
			safeLogPrintf("writeback: preserving %s after a failed move failed: %v", oldPath, merr)
		}
		return 0, fmt.Errorf("writeback: staged image of %s could not move to %s", oldPath, newPath)
	}
	committed, cerr := transfer.Commit()
	if cerr != nil || !committed {
		return 0, fmt.Errorf("writeback: committing the live-image transfer %s -> %s: committed=%v err=%v", oldPath, newPath, committed, cerr)
	}
	// Re-drive the landing at the new name from the moved state.
	entry := w.queue.pendingEntry(newPath, false)
	if entry == nil {
		return 0, fmt.Errorf("writeback: staged image of %s could not be re-driven at %s", oldPath, newPath)
	}
	// The moved image keeps its LIVE staging semantics: pendingEntry stamps
	// the restart-conservative payload-base fence (PayloadBaseRevSet), whose
	// LWW refusal would terminally fail this entry where its original queue
	// shape auto-resolved — a metadata-only rename must not change the
	// image's conflict behavior. payloadBaseRevision() falls back to BaseRev,
	// so clearing the stamp keeps the same provenance the stager recorded.
	entry.PayloadBaseRev, entry.PayloadBaseRevSet = 0, false
	if err := w.queue.Enqueue(entry); err != nil {
		return 0, fmt.Errorf("writeback: re-driving %s after the rename: %w", newPath, err)
	}
	safeLogPrintf("writeback: staged image moved %s -> %s after the rename (pending gen %d, landing re-driven)", oldPath, newPath, entry.putGen())
	return entry.putGen(), nil
}

// preserveImageUnderOldName retires a staged image's queue work and marks its
// pending entry a conflict while leaving bytes and metadata in place: the
// image stays recoverable under the (now dead) old name, nothing re-drives
// it there, and recovery preserves it for manual re-drive instead of
// re-uploading the dead pathname.
func (w *Writeback) preserveImageUnderOldName(oldPath string, gen uint64) error {
	if err := w.queue.CancelQueuedForRename(oldPath); err != nil {
		return err
	}
	if _, merr := w.opts.Staging.Pending.MarkConflictIfGeneration(oldPath, gen); merr != nil {
		safeLogPrintf("writeback: preserving %s under the old name failed: %v", oldPath, merr)
	}
	return nil
}

// finishConflictTransfer drives an opened transfer through its payload move
// and commit. A failed payload move publishes the marker at the destination
// instead of restoring silence there — the remote name has already moved, so
// that name must keep answering EIO for the image that never landed — and
// additionally records the failure in memory: when the destination kept its
// own live entry no durable marker could be installed, leaving that record
// as the only witness for later barriers.
func (w *Writeback) finishConflictTransfer(transfer *staging.PendingConflictTransfer, oldPath, newPath string) (uint64, error) {
	if !transfer.MovePayload() {
		// The remote rename already happened but the preserved bytes could
		// not follow it. They stay at the old name with their own entry; the
		// destination must also answer EIO — the object there whose newest
		// image never landed must not report success.
		if perr := transfer.PublishDestination(); perr != nil {
			safeLogPrintf("writeback: publishing the failed transfer marker at %s failed: %v", newPath, perr)
			w.recordTransferFailure(newPath, perr)
			return 0, perr
		}
		err := fmt.Errorf("writeback: preserved image for %s could not follow the rename to %s", oldPath, newPath)
		w.recordTransferFailure(newPath, err)
		return 0, err
	}
	committed, cerr := transfer.Commit()
	if cerr != nil {
		// The payload moved but its metadata could not be persisted: report
		// the failure so barriers still answer EIO, and let restart prune the
		// half-written pair.
		safeLogPrintf("writeback: committing conflict transfer %s -> %s failed: %v", oldPath, newPath, cerr)
		w.recordTransferFailure(newPath, cerr)
		return 0, cerr
	}
	if !committed {
		safeLogPrintf("writeback: conflict transfer %s -> %s lost a fence; markers left in place", oldPath, newPath)
	}
	return transfer.PreparedGeneration(), nil
}

// recordTransferFailure records an in-memory terminal failure for a path whose
// durable marker could not be installed: barriers on the new name must keep
// answering EIO rather than certify data that never landed.
func (w *Writeback) recordTransferFailure(path string, err error) {
	if w.queue == nil {
		return
	}
	w.queue.RecordTerminalFailureForPath(path, err)
	// The in-memory record dies with the process, and a standalone failure
	// has no pending entry at its path to carry a durable marker: install a
	// shadowless conflict witness so a restart still answers EIO at the new
	// name instead of certifying the stale destination image. An existing
	// entry (a real marker or a live image) is left alone.
	if w.opts.Staging != nil && w.opts.Staging.Pending != nil {
		if terr := w.opts.Staging.Pending.EnsureConflictMarker(path); terr != nil {
			safeLogPrintf("writeback: durable witness for the transfer failure at %s: %v", path, terr)
		}
	}
}

// Finish local staging and descriptor cleanup even on a fenced mount. A
// writable handle cannot report that boundary as successful after lease loss.
func (h *bufferingHandle) reportFencedBoundary(err *error) {
	if *err == nil && h.w.rolledBack.Load() && h.flags&uint32(syscall.O_WRONLY|syscall.O_RDWR|syscall.O_CREAT|syscall.O_TRUNC) != 0 {
		*err = errLayerRolledBack
	}
}

// Sync implements fs.Handle.
func (h *bufferingHandle) Sync(ctx context.Context) (boundaryErr error) {
	defer h.reportFencedBoundary(&boundaryErr)
	if err := h.flushDelegatedDirtySiblings(ctx, true); err != nil {
		return err
	}
	return h.syncOwnState(ctx)
}

func (h *bufferingHandle) syncOwnState(ctx context.Context) error {
	// Migrated: fsync publishes through the engine (JuiceFS close-to-open).
	if e := h.extentHandle(); e != nil {
		if err := e.Sync(ctx); err != nil {
			return err
		}
		return h.flushMigratedMode(ctx)
	}
	// interactive mode: fsync is a durability barrier served by
	// the local staging ledger — stage + async enqueue, and the queue lands the
	// remote commit; no full-queue wait (WAN mounts would otherwise block
	// every fsync behind unrelated uploads). Without a ledger nothing is
	// locally durable, so strict applies.
	if h.w.interactive && h.w.opts.Policy == PolicyWriteBack && h.w.queue != nil && h.w.opts.Staging != nil {
		// Interactive fsync makes the full pending record durable before enqueue.
		if err := h.stageAndEnqueueOpt(ctx, true, true, false); err != nil {
			return err
		}
		// Any queued in-memory async namespace op (such as an async chmod on
		// this path) is not in the staging ledger; wait for it to settle so
		// fsync(fd) never reports durability ahead of a pending or failed chmod.
		h.mu.Lock()
		syncPath, unlinked := h.path, h.unlinked
		h.mu.Unlock()
		if !unlinked && h.w.asyncNS != nil {
			if err := h.w.asyncNS.WaitPath(ctx, syncPath); err != nil {
				return mapErr(err)
			}
		}
		return nil
	}
	if h.w.opts.Policy == PolicyCloseSync {
		if err := h.prepareEmptyCreate(ctx); err != nil {
			return err
		}
	}
	if err := h.commitLocked(ctx); err != nil {
		return err
	}
	// fsync is a durability barrier: under the async queue policy the image
	// is staged+enqueued — wait for THIS path to land, not the whole queue
	// (a foreign path's slow upload must not hold this fsync hostage). The
	// deadline scales with the image like the queue worker's own shadow-spill
	// attempt (releaseTimeout): a fixed cap would give up on large uploads
	// that the worker is still successfully streaming (v1 fsync waited out
	// the size-scaled upload synchronously).
	if h.w.queue != nil {
		h.mu.Lock()
		deadlineSize := h.syncWaitDeadlineSizeLocked()
		path := h.path
		h.mu.Unlock()
		// The idle wait is followed by the terminal-failure check below,
		// which answers EIO for a path whose upload failed rather than
		// landed — so an idle path is never mistaken for durability here.
		if !h.w.queue.WaitPathContext(ctx, path, releaseTimeout(deadlineSize)) {
			return fs.StatusErrorOf(gofuse.Status(syscall.EAGAIN))
		}
	}
	// A staged .dat/.meta snapshot is only locally durable; strict fsync
	// pays the remote landing synchronously (v1 fsync on the write-back
	// cache fast path). This landing also RETIRES a recorded terminal
	// failure for the path: the staged image is a replacement the writer
	// published after the failure, and landing it is the recovery — so it
	// must run before the sticky-failure check below, or a rewritten file
	// could never fsync successfully again.
	h.mu.Lock()
	staged, syncPath := h.stagedToCache, h.path
	h.mu.Unlock()
	if staged && h.w.uploader != nil {
		supersedesGen, failureSeq := h.stagedLandingFence(syncPath)
		rev, meta, err := h.w.uploader.uploadSyncWithMetadata(ctx, syncPath)
		if err != nil {
			return mapErr(err)
		}
		h.mu.Lock()
		if h.path == syncPath {
			matchedStaged := meta != nil && (h.stagedCacheGen == 0 || h.stagedCacheGen == meta.Generation)
			if meta == nil || h.stagedCacheGen == meta.Generation {
				h.stagedToCache = false
			}
			if matchedStaged {
				h.markLandedGenLocked(rev, h.stagedCacheWgen)
			} else if meta != nil {
				h.markLandedLocked(rev)
			}
		}
		h.mu.Unlock()
		h.w.resolveLandedStaging(syncPath, rev, supersedesGen, failureSeq)
	}
	// The wait above also ends when the commit terminally failed and was
	// dropped with local state preserved: an idle path is then
	// indistinguishable from a landed commit, so consult the failure
	// record and answer EIO — fsync must not claim remote durability for
	// data that exists only locally. Anything a landing above already
	// retired has been cleared (or generation-fenced out) by then.
	if err := h.w.pathTerminalFailure(syncPath); err != nil {
		return fs.StatusErrorOf(gofuse.Status(syscall.EIO))
	}
	h.mu.Lock()
	conflictErr := h.unresolvedConflictErrLocked()
	migDone := h.migrationDone
	h.mu.Unlock()
	if conflictErr != nil {
		return conflictErr
	}
	if migDone != nil {
		select {
		case <-migDone:
		case <-ctx.Done():
		}
	}
	if h.w.asyncNS != nil {
		if err := h.w.asyncNS.WaitPath(ctx, syncPath); err != nil {
			return mapErr(err)
		}
	}
	return nil
}

// stagedLandingFence snapshots the fence state a synchronous staged landing
// needs before it starts: the staged image's superseded pending generation
// and the currently recorded terminal-failure stamp for path.
func (h *bufferingHandle) stagedLandingFence(path string) (supersedesGen, failureSeq uint64) {
	if h.w.wbCache != nil {
		if meta, ok := h.w.wbCache.GetMeta(path); ok && meta != nil {
			supersedesGen = meta.SupersedesPendingGen
		}
	}
	if h.w.queue != nil {
		failureSeq = h.w.queue.PathTerminalFailureSeq(path)
	}
	return supersedesGen, failureSeq
}

// waitQueuedCommit follows the open handle through renames. An unlinked
// handle no longer owns the queue entry or terminal error at its old name.
func (h *bufferingHandle) waitQueuedCommit(ctx context.Context) error {
	h.mu.Lock()
	deadlineSize := h.syncWaitDeadlineSizeLocked()
	h.mu.Unlock()
	deadline := time.Now().Add(releaseTimeout(deadlineSize))
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		h.mu.Lock()
		path, anonymous := h.path, h.unlinked
		h.mu.Unlock()
		if anonymous {
			return nil
		}
		h.w.notifyTestGate("flush:queueOutcome")
		idle := h.w.queue.WaitPathTimeout(path, 0)
		var failure error
		if idle {
			failure = h.w.queue.PathTerminalFailure(path)
		}

		// Namespace changes can run during either queue lookup. Accept its
		// result only while the descriptor still names the observed file.
		h.mu.Lock()
		same, anonymous := h.path == path, h.unlinked
		h.mu.Unlock()
		if anonymous {
			return nil
		}
		if same && idle && failure == nil {
			return nil
		}
		if (same && failure != nil) || !time.Now().Before(deadline) {
			return fs.StatusErrorOf(gofuse.Status(syscall.EIO))
		}
		if same {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(50 * time.Millisecond):
			}
		}
	}
}

// prepareEmptyCreate makes an unwritten O_CREAT visible at Flush or Sync.
// A reopened descriptor must not publish over a sibling's staged or dirty image.
func (h *bufferingHandle) prepareEmptyCreate(ctx context.Context) error {
	h.mu.Lock()
	path := h.path
	empty := h.isNew && !h.landed && h.buf == nil && !h.reopenedNoCreat && !h.unlinked && !h.closed
	h.mu.Unlock()
	if !empty || h.w.hasPendingLocalState(path) || h.w.dirtyLiveWriterAtPath(path, h) != nil {
		return nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.path != path || !h.isNew || h.landed || h.buf != nil || h.unlinked || h.closed {
		return nil
	}
	if err := h.ensureBufferLocked(ctx); err != nil {
		return err
	}
	h.dirty = true
	return nil
}

// Flush implements fs.Handle.
func (h *bufferingHandle) Flush(ctx context.Context) (err error) {
	defer h.reportFencedBoundary(&err)
	if ferr := h.flushDelegatedDirtySiblings(ctx, false); ferr != nil {
		return ferr
	}
	return h.flushOwnState(ctx)
}

func (h *bufferingHandle) flushOwnState(ctx context.Context) (err error) {
	// Migrated: a flush is the engine's flush, which publishes the slices
	// the community writer has frozen. Reimplementing the close-to-open
	// boundary here would upload the image a second time. If adoption installs
	// h.extent while the classic path runs (which requires the classic buffer
	// to be clean and landed), the deferred recheck flushes any write that
	// entered the engine handle during that window without touching a released
	// engine handle.
	if handled, ferr := h.flushLiveExtent(ctx, false); handled {
		return ferr
	}
	callerCtx := ctx
	defer func() {
		if err != nil {
			return
		}
		if handled, ferr := h.flushLiveExtent(callerCtx, false); handled {
			err = ferr
		}
	}()
	h.w.notifyTestGate("flush:flushMu")
	h.flushMu.Lock()
	defer h.flushMu.Unlock()
	if handled, ferr := h.flushLiveExtent(ctx, false); handled {
		return ferr
	}
	h.mu.Lock()
	closed := h.closed
	h.mu.Unlock()
	if closed {
		return nil
	}
	// Inline-path writeback coalesces rapid flushes of one path into one
	// upload (flushHandleDebounced): without a staging ledger every
	// Flush would otherwise PUT synchronously. Release cancels the pending
	// callback and commits synchronously, so close(2) semantics hold.
	if h.w.opts.Policy == PolicyCloseSync {
		if err := h.prepareEmptyCreate(ctx); err != nil {
			return err
		}
		h.mu.Lock()
		dirty, unlinked, truncPending := h.dirty, h.unlinked, h.trunc && h.buf == nil
		conflictErr := h.unresolvedConflictErrLocked()
		retryMode, retryCreate := h.retryMode, h.isNew && h.stagedToCache
		reserved := h.create.ownsReservation()
		commitSize := h.syncWaitDeadlineSizeLocked()
		large := h.buf != nil && h.buf.Size() >= commitInlineStreamThreshold
		h.mu.Unlock()
		if unlinked {
			return nil
		}
		if !dirty && !truncPending {
			if conflictErr == nil && retryCreate {
				// A failed upload still owns the staged create and its reservation.
				return h.syncOwnState(ctx)
			}
			if conflictErr == nil && retryMode {
				return h.applyPendingMode(ctx)
			}
			return conflictErr
		}
		if reserved {
			// A previous Sync may already own the remote reservation.
			return h.commitLocked(ctx)
		}
		if large && h.w.queue != nil && h.w.opts.Staging != nil {
			// v1 close-sync large files (uploadCloseSyncShadow): stage
			// through the shadow spill path — bounded memory, no whole-image
			// materialization — and land synchronously through the queue's
			// streaming upload, waiting for THIS path only.
			if err := h.stageAndEnqueueOpt(ctx, true, false, false); err != nil {
				return err
			}
			return h.waitQueuedCommit(callerCtx)
		}
		// close-sync owes remote durability at close(2) itself (its
		// defining contract): the .dat snapshot + a synchronous landing.
		// Deferring to Release would leave remote listings lagging closes,
		// and rmdir/rename preflights then read stale emptiness (461
		// pjdfstest rows in close-sync mode). The commit context detaches
		// from the FUSE cancel channel under interrupt-safe mutations (v1
		// syncDataCommitContext): a kernel interrupt after the PUT hit the
		// wire must not cancel it into an ambiguous server-side state.
		if h.w.uploader != nil && h.w.wbCache != nil {
			if !h.w.opts.InterruptibleCommits {
				var detachCancel context.CancelFunc
				ctx, detachCancel = h.w.detachCommitContext(ctx, commitSize)
				defer detachCancel()
			}
			snapshot, err := h.stageToWriteCache(ctx, stageFullDurable)
			if errors.Is(err, errWriteCacheBypass) {
				if h.w.queue != nil && h.w.opts.Staging != nil {
					if err := h.stageAndEnqueueOpt(ctx, true, false, false); err != nil {
						return err
					}
					return h.waitQueuedCommit(callerCtx)
				}
				return h.commitLocked(ctx)
			}
			if err != nil {
				return err
			}
			if snapshot == nil {
				return nil
			}
			h.mu.Lock()
			flushPath := h.path
			stagedGen := h.stagedCacheGen
			h.stagedToCache = true
			h.mu.Unlock()
			supersedesGen, failureSeq := h.stagedLandingFence(flushPath)
			rev, meta, err := h.w.uploader.uploadSyncWithMetadata(ctx, flushPath)
			if err != nil {
				mappedErr := mapErr(err)
				if errors.Is(err, client.ErrConflict) {
					// close(2) is surfacing a genuine CAS conflict as EIO (same-origin
					// duplicate repair inside uploadSyncWithMetadata already failed).
					// Drop only the generation staged by this Flush so Release does not
					// re-PUT it in the background and strand a permanently conflicting
					// .dat/.meta against subsequent opens, truncates, or renames, while
					// preserving this rejected generation's error for subsequent
					// durability barriers until a newer generation successfully lands.
					h.mu.Lock()
					if h.path == flushPath {
						if h.stagedCacheGen == stagedGen {
							h.stagedToCache = false
						}
						if !h.hasLandedGen || snapshot.wgen > h.landedGen {
							h.conflictRejected = true
							h.conflictRejectedGen = snapshot.wgen
							h.conflictRejectedErr = mappedErr
						}
					}
					h.mu.Unlock()
					if stagedGen != 0 {
						h.w.wbCache.RemoveIfGeneration(flushPath, stagedGen)
						if h.w.opts.Events != nil {
							h.w.opts.Events.Emit(fs.Event{Kind: fs.EventWrite, Path: flushPath})
						}
					}
				}
				return mappedErr
			}
			// Only metadata consumed by this upload can settle this image;
			// its landed record was written at the upload's success point
			// (the uploader's RecordLanding callback). This side retires
			// exactly the failure state the image superseded.
			h.w.resolveLandedStaging(flushPath, rev, supersedesGen, failureSeq)
			h.mu.Lock()
			if h.path == flushPath {
				if meta == nil || h.stagedCacheGen == meta.Generation {
					h.stagedToCache = false
				}
				h.retireDirtyLocked(snapshot.wgen)
				if meta != nil {
					if meta.Generation == stagedGen || h.stagedCacheGen == meta.Generation {
						h.markLandedGenLocked(rev, snapshot.wgen)
					} else {
						h.markLandedLocked(rev)
					}
				}
			}
			h.mu.Unlock()
			return nil
		}
		// No write-cache track: fall through to the inline commit below.
	}
	if h.w.opts.Policy == PolicyWriteBack && h.w.uploader != nil && h.w.wbCache != nil {
		// small-file writeback track: the flush stages a durable
		// .dat/.meta image on disk and the uploader lands it async; the
		// commit queue keeps serving the large-file/shadow track.
		h.mu.Lock()
		dirty, unlinked, closed := h.dirty, h.unlinked, h.closed
		h.mu.Unlock()
		if !dirty || unlinked || closed {
			return nil
		}
		snapshot, err := h.stageToWriteCache(ctx, stageV1Ladder)
		if !errors.Is(err, errWriteCacheBypass) {
			if err != nil {
				return err
			}
			if snapshot == nil {
				return nil
			}
			// v1 small-file contract (write-back policy): the Flush
			// snapshot is local-only. Uploading here would publish transient
			// mid-stream states as their own commits (an O_TRUNC open
			// delivers OPEN + SETATTR(size=0) + FLUSH before the first
			// WRITE: the empty image landed first and the final image's CAS
			// at the open-time base revision then conflicts forever —
			// fuse-smoke's overwrite step). Release submits the final
			// snapshot exactly once.
			h.mu.Lock()
			h.stagedToCache = true
			h.mu.Unlock()
			return nil
		}
		// v1 writeBackThreshold: large images skip the whole-image .dat/.meta
		// track and stage through the shadow spill path instead — bounded
		// memory, local durability at close(2), and the queue streams the
		// upload asynchronously (the re-open read path serves the staged
		// image from the shadow pending overlay).
		if h.w.queue != nil && h.w.opts.Staging != nil {
			return h.stageAndEnqueue(ctx)
		}
		return h.commitInline(ctx)
	}
	if h.w.opts.Policy == PolicyWriteBack && h.w.debounce != nil && h.w.queue != nil && h.w.opts.Staging != nil {
		// flush-debounce coalescing applies ONLY with a locally durable
		// staging ledger: flush stages synchronously and the debounced
		// callback only coalesces the remote landing. Without local
		// durability a debounced flush would return before the data exists
		// anywhere — close(2) semantics break and reads inside the window
		// see nothing (or race backend replica lag with 404s).
		h.mu.Lock()
		dirty, unlinked := h.dirty, h.unlinked
		schedPath := h.path
		h.mu.Unlock()
		if !dirty || unlinked {
			return nil
		}
		h.w.debounce.ScheduleWithOwner(schedPath, h, func() {
			bgctx, cancel := context.WithTimeout(context.Background(), uploadTimeout)
			defer cancel()
			_ = h.commitLocked(bgctx)
		})
		return nil
	}
	if h.w.opts.Policy == PolicyWriteSync || h.forceSync {
		h.mu.Lock()
		dirty, unlinked := h.dirty, h.unlinked
		isNew, landed, buffered := h.isNew, h.landed, h.buf != nil
		reopenedNoCreat := h.reopenedNoCreat
		curPath := h.path
		h.mu.Unlock()
		if unlinked {
			return nil
		}
		// An O_CREAT claim that never wrote materializes at the flush
		// boundary like v1's createEmptyHandleRemote — same contract as
		// close-sync: close(2) returns with the name existing remotely.
		emptyCreate := isNew && !landed && !buffered && !reopenedNoCreat &&
			!h.w.hasPendingLocalState(curPath) && h.w.dirtyLiveWriterAtPath(curPath, h) == nil
		if !dirty && !emptyCreate {
			return nil // already durable per Write
		}
		if !dirty {
			if err := h.ensureBuffer(ctx); err != nil {
				return err
			}
			h.mu.Lock()
			h.dirty = true
			h.mu.Unlock()
		}
		// A truncation-at-open with no writes is the only other dirty
		// state the write path leaves behind; publish it at the flush
		// boundary.
	}
	return h.commitLocked(ctx)
}

// releaseDoneLocked returns the channel closed when an in-flight Release
// completes its final untrack and close handoff. Caller must hold h.mu.
func (h *bufferingHandle) releaseDoneLocked() <-chan struct{} {
	if h.extent != nil {
		return h.migratedReleaseDone
	}
	return h.releaseDone
}

// waitReleaseDone waits for an in-flight Release completion channel while
// honoring ctx cancellation so metadata calls do not wedge behind detached
// release uploads.
func waitReleaseDone(ctx context.Context, done <-chan struct{}) error {
	if done == nil {
		return nil
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return fs.StatusErrorOf(gofuse.Status(syscall.EINTR))
	}
}

// Release implements fs.Handle.
func (h *bufferingHandle) Release(ctx context.Context) (boundaryErr error) {
	defer h.reportFencedBoundary(&boundaryErr)
	// Migrated: the engine handle owns the bytes, but THIS plane still owns
	// the descriptor's lifecycle. Returning early here skipped the ledger
	// unpin, the core terminal release and — worst — untrackAndLast, which
	// left the handle in the live registry forever: a stale live entry makes
	// the plane believe a writer is still open at the path, so the mount's
	// drain never completes and later namespace work blocks on it.
	// Selecting the plane and claiming the teardown share ONE critical
	// section: a migration that runs between the check and the flag would
	// install an engine handle this Release never sees, leaving it with no
	// releaser at all. adoptExtentHandle refuses while `releasing` is set.
	h.mu.Lock()
	if e := h.extent; e != nil {
		h.releasing = true
		if h.migratedReleaseDone == nil {
			h.migratedReleaseDone = make(chan struct{})
		}
		h.mu.Unlock()
		return h.releaseMigrated(ctx, e)
	}
	h.mu.Unlock()
	_ = h.flushDelegatedDirtySiblings(ctx, false)
	h.w.notifyTestGate("release:flushMu")
	h.flushMu.Lock()
	flushUnlocked := false
	var uploadUnlock func()
	untrackAndReleaseBacking := func() {
		if uploadUnlock != nil {
			uploadUnlock()
			uploadUnlock = nil
		}
		// 1. Untrack from w.live and promote any surviving writable sibling
		//    BEFORE marking h.closed = true, discarding h.buf, or closing
		//    h.releaseDone. Otherwise callers woken by releaseDone (or seeing
		//    h.closed while inner.Release runs) still observe h in w.live and
		//    miss the surviving sibling.
		//    The last handle of an unlinked name also releases its snapshot
		//    atomically with untrack inside the registry.
		p := h.infoSnapshot().path
		last := h.w.untrackAndLast(h)
		if last {
			if h.w.unlinkedShadowServed(p) {
				h.w.dropUnlinkedShadow(p)
			}
			h.w.reclaimOrphanShadowOnLastClose(p)
		}
		// 2. Drop the lazy ledger pin and discard the handle buffer only after
		//    every durability path has finished with it and h is no longer
		//    registered in w.live.
		h.mu.Lock()
		if !h.unlinked && h.buf != nil {
			h.baseSize = h.buf.Size()
		}
		h.closed = true
		gen := h.ledgerShadowGen
		h.ledgerShadowGen = 0
		lf := h.liveSpillFile
		h.liveSpillFile = nil
		sf, sq := h.takeSnapshotFileLocked()
		// The descriptor is closed: the buffer's bytes are retained by nobody,
		// so its memory-budget charge goes back (Discard resets it).
		writebuffer.Discard(&h.buf)
		h.mu.Unlock()
		if gen != 0 && h.w.opts.Staging != nil {
			h.w.opts.Staging.Shadow.Unpin(gen)
		}
		if lf != nil {
			_ = lf.Close()
		}
		h.releaseSnapshotFile(sf, sq)
	}
	finishWritebackClose := func() {
		if flushUnlocked {
			return
		}
		untrackAndReleaseBacking()
		h.mu.Lock()
		h.closed = true
		h.wakeStageNameWaitersLocked()
		if h.releaseDone != nil {
			close(h.releaseDone)
			h.releaseDone = nil
		}
		h.mu.Unlock()
		flushUnlocked = true
		h.flushMu.Unlock()
	}
	defer finishWritebackClose()
	h.mu.Lock()
	if e := h.extent; e != nil {
		h.releasing = true
		if h.migratedReleaseDone == nil {
			h.migratedReleaseDone = make(chan struct{})
		}
		h.mu.Unlock()
		flushUnlocked = true
		h.flushMu.Unlock()
		return h.releaseMigrated(ctx, e)
	}
	h.releasing = true
	if h.releaseDone == nil {
		h.releaseDone = make(chan struct{})
	}
	h.mu.Unlock()
	// One identity snapshot for the whole close (a concurrent retarget
	// rewrites h.path under h.mu — bare reads were a data race and could
	// split a single Release's cancel/cleanup/submit across two names).
	path := h.infoSnapshot().path
	if h.pendingShadowGen != 0 && h.w.opts.Staging != nil {
		h.w.opts.Staging.Shadow.Unpin(h.pendingShadowGen)
	}
	// The handle stays DISCOVERABLE until its final durability boundary:
	// unregistering first let a concurrent rename conclude "no live
	// writer", move the remote name, and then publish this Release's
	// captured image right back under the old name.

	if h.w.debounce != nil && !fs.IsRejectedOpen(ctx) {
		h.w.debounce.Cancel(path)
	}
	// Wait for the upload's create acknowledgement before restaging, or
	// retrying a chmod whose cache image retired before binding. The latter
	// needs the landed inode and must not materialize the create again.
	h.mu.Lock()
	waitForUpload := h.dirty || (h.retryMode && h.modeImage.source == pendingGenCache)
	h.mu.Unlock()
	if waitForUpload && h.w.uploader != nil {
		uploadUnlock = h.w.uploader.acquirePath(path)
	}
	// A file-backed anonymous snapshot dies with its descriptor (snapshotFile
	// stays open until finishWritebackClose so Release's own commitLocked
	// can stream lazy parts from it).
	h.mu.Lock()
	if h.pendingFile != nil {
		_ = h.pendingFile.Close()
		h.pendingFile = nil
	}
	h.mu.Unlock()
	if fs.IsRejectedOpen(ctx) {
		finishWritebackClose()
		if h.inner != nil {
			return h.inner.Release(ctx)
		}
		return nil
	}
	// An O_CREAT claim that never landed must still materialize as a remote
	// file (stages it in pendingIndex at Create): git probes the
	// filesystem by creating and unlinking `.git/ä` with no writes, and a
	// vanished create breaks the unlink and every later step. Keyed on
	// landed, not dirty: write-sync commits mid-stream and clears dirty,
	// and re-materializing then would clobber the committed image with an
	// empty buffer.
	h.mu.Lock()
	materialize := h.isNew && !h.landed && !h.unlinked && !h.reopenedNoCreat &&
		(!h.conflictRejected || h.conflictRejectedGen != h.wgen)
	staged, unlinked := h.stagedToCache, h.unlinked
	dirty := h.dirty
	h.stagedToCache = false
	h.mu.Unlock()
	if staged && !unlinked && h.w.uploader != nil && h.w.wbCache != nil {
		var hasStagedMeta bool
		if checkPath, checkUnlock := h.lockLinkedStagePath(); checkUnlock != nil {
			_, hasStagedMeta = h.w.wbCache.GetMeta(checkPath)
			checkUnlock()
		}
		if hasStagedMeta {
			useCache := true
			if dirty {
				// A write landed between Flush and Release: the staged
				// snapshot is stale — refresh it from the current buffer
				// before submitting (v1: the latest image always wins;
				// submitting the stale snapshot loses the newer write).
				if _, err := h.stageToWriteCache(ctx, stageFullDurable); errors.Is(err, errWriteCacheBypass) {
					useCache = false
				} else if err != nil {
					return err
				}
			}
			// v1 write-back cache fast path at Release: the Flush snapshot
			// owns the close upload — submit it exactly once instead of
			// re-committing (commitLocked would publish a second image and
			// race the uploader's CAS on the same base).
			if useCache {
				// Submit can upload synchronously when stopped or backpressured.
				if uploadUnlock != nil {
					uploadUnlock()
					uploadUnlock = nil
				}
				submitPath, submitPathUnlock := h.lockLinkedStagePath()
				if submitPathUnlock == nil {
					finishWritebackClose()
					if h.inner != nil {
						_ = h.inner.Release(ctx)
					}
					return nil
				}
				h.mu.Lock()
				if h.unlinked {
					h.mu.Unlock()
					submitPathUnlock()
					finishWritebackClose()
					if h.inner != nil {
						_ = h.inner.Release(ctx)
					}
					return nil
				}
				submitDone := make(chan struct{})
				h.submitDone = submitDone
				h.dirty = false
				h.visTrunc = false
				if h.buf != nil {
					h.buf.ClearDirty()
				}
				h.landed = true
				h.mu.Unlock()
				submitPathUnlock()
				h.w.uploader.Submit(submitPath)
				h.mu.Lock()
				h.submitDone = nil
				h.mu.Unlock()
				close(submitDone)
				finishWritebackClose()
				if h.inner != nil {
					_ = h.inner.Release(ctx)
				}
				return nil
			}
		}
	}
	h.mu.Lock()
	lazyWritebackTrunc := !unlinked && h.trunc && h.buf == nil && !h.landed && h.stagedHist == 0 &&
		h.w.opts.Policy == PolicyWriteBack && h.w.uploader != nil && h.w.wbCache != nil
	h.mu.Unlock()
	if lazyWritebackTrunc {
		if err := h.ensureBuffer(ctx); err != nil {
			return err
		}
		if snap, err := h.stageToWriteCache(ctx, stageFullDurable); err == nil && snap != nil {
			if uploadUnlock != nil {
				uploadUnlock()
				uploadUnlock = nil
			}
			submitPath, submitPathUnlock := h.lockLinkedStagePath()
			if submitPathUnlock == nil {
				finishWritebackClose()
				if h.inner != nil {
					_ = h.inner.Release(ctx)
				}
				return nil
			}
			h.mu.Lock()
			if h.unlinked {
				h.mu.Unlock()
				submitPathUnlock()
				finishWritebackClose()
				if h.inner != nil {
					_ = h.inner.Release(ctx)
				}
				return nil
			}
			submitDone := make(chan struct{})
			h.submitDone = submitDone
			h.dirty = false
			h.visTrunc = false
			if h.buf != nil {
				h.buf.ClearDirty()
			}
			h.landed = true
			h.mu.Unlock()
			submitPathUnlock()
			h.w.uploader.Submit(submitPath)
			h.mu.Lock()
			h.submitDone = nil
			h.mu.Unlock()
			close(submitDone)
			finishWritebackClose()
			if h.inner != nil {
				_ = h.inner.Release(ctx)
			}
			return nil
		} else if err != nil && !errors.Is(err, errWriteCacheBypass) {
			return err
		}
	}
	if materialize {
		h.mu.Lock()
		stillMaterialize := h.isNew && !h.landed && !h.unlinked &&
			(!h.conflictRejected || h.conflictRejectedGen != h.wgen)
		h.mu.Unlock()
		// Do not clobber an image a sibling handle already wrote or staged on
		// this path. When no pending staging and no dirty live sibling exist,
		// either publish this handle's retained unlanded buffer (for example if
		// a redundant wbCache copy was pruned) or synthesize the 0-byte O_CREAT.
		if stillMaterialize && !h.w.hasPendingLocalState(path) && h.w.dirtyLiveWriterAtPath(path, h) == nil {
			if err := h.ensureBuffer(ctx); err == nil {
				h.mu.Lock()
				if !h.landed && !h.unlinked && !h.w.hasPendingLocalState(path) {
					h.dirty = true
				}
				h.mu.Unlock()
			}
		}
	}
	err := h.commitLocked(ctx)
	finishWritebackClose()
	if h.inner != nil {
		if relErr := h.inner.Release(ctx); err == nil {
			err = relErr
		}
	}
	return err
}

// releaseMigrated retires a descriptor whose data plane moved to the engine.
// It mirrors Release's teardown exactly — the engine release is ADDITIONAL,
// never a replacement: this plane created the core terminal handle and owns
// the registry entry, so both must still be retired here.
func (h *bufferingHandle) releaseMigrated(ctx context.Context, e fs.Handle) error {
	untracked := false
	untrackMigrated := func() {
		if untracked {
			return
		}
		untracked = true
		p := h.infoSnapshot().path
		// An anonymous descriptor still owns its unlink snapshot; the LAST one
		// reclaims it.
		last := h.w.untrackAndLast(h)
		if last {
			if h.w.unlinkedShadowServed(p) {
				h.w.dropUnlinkedShadow(p)
			}
			h.w.reclaimOrphanShadowOnLastClose(p)
		}
	}
	defer func() {
		untrackMigrated()
		h.mu.Lock()
		h.closed = true
		h.wakeStageNameWaitersLocked()
		if h.migratedReleaseDone != nil {
			close(h.migratedReleaseDone)
			h.migratedReleaseDone = nil
		}
		h.mu.Unlock()
	}()
	h.mu.Lock()
	if h.migratedFlushing > 0 {
		if h.migratedFlushIdle == nil {
			h.migratedFlushIdle = make(chan struct{})
		}
		idle := h.migratedFlushIdle
		h.mu.Unlock()
		h.w.notifyTestGate("migrated:flushIdle")
		<-idle
	} else {
		h.mu.Unlock()
	}
	path := h.infoSnapshot().path
	var modeErr error
	if !fs.IsRejectedOpen(ctx) {
		modeErr = h.flushMigratedMode(ctx)
	}
	err := e.Release(ctx)
	if err == nil && modeErr != nil {
		err = modeErr
	}

	if h.w.debounce != nil && !fs.IsRejectedOpen(ctx) {
		h.w.debounce.Cancel(path)
	}
	// Untrack and promote any surviving sibling BEFORE marking h.closed and
	// discarding h.buf, so Lookup/GetAttr/SetAttr never observe h.closed in
	// w.live while an unpromoted sibling still holds the path.
	untrackMigrated()

	h.mu.Lock()
	if !h.unlinked && h.buf != nil {
		h.baseSize = h.buf.Size()
	}
	h.closed = true
	ledgerGen := h.ledgerShadowGen
	h.ledgerShadowGen = 0
	pendingShadow := h.pendingShadowGen
	h.pendingShadowGen = 0
	pendingFile := h.pendingFile
	h.pendingFile = nil
	h.pendingFileSize = 0
	snapshotFile, snapshotQuota := h.takeSnapshotFileLocked()
	writebuffer.Discard(&h.buf)
	inner := h.inner
	h.mu.Unlock()

	if ledgerGen != 0 && h.w.opts.Staging != nil {
		h.w.opts.Staging.Shadow.Unpin(ledgerGen)
	}
	if pendingShadow != 0 && h.w.opts.Staging != nil {
		h.w.opts.Staging.Shadow.Unpin(pendingShadow)
	}
	if pendingFile != nil {
		_ = pendingFile.Close()
	}
	h.releaseSnapshotFile(snapshotFile, snapshotQuota)
	// The descriptor was OPENED through the core plane, which registered a
	// terminal handle of its own. The engine handle is a second, separate
	// one; releasing only that leaves this registration behind.
	if inner != nil {
		if relErr := inner.Release(ctx); err == nil {
			err = relErr
		}
	}
	return err
}

// pendingServeMaterializeBytes bounds the images a pending-overlay open
// materializes into its own buffer: the fd then survives the staged
// entry's removal (unlink) like any buffered handle. Larger images stay
// views over the shared staged bytes (a 2GiB spill must not allocate).
const pendingServeMaterializeBytes = 16 << 20

// capturePendingImage grabs the pending image as an immutable slice. The
// serve handle reads ONLY this slice — routing it through the write
// buffer let EnsurePartsForWrite re-fetch "missing" parts from the remote
// base (still the pre-landing image), and an unfenced shadow read raced
// concurrent restages (the tier-transition reader served the PREVIOUS
// image under the fresh staging).
func (w *Writeback) capturePendingImage(path string) []byte {
	size := int64(0)
	if meta, ok := w.pendingImageMeta(path); ok && meta != nil {
		size = meta.Size
	}
	if size <= 0 || size > pendingServeMaterializeBytes {
		return nil
	}
	// Ledger-owned paths (an in-flight enqueue or the recovery window)
	// read their pending image from the SHADOW only: the write-cache pair
	// under such a path may be a superseded image that merely matches the
	// ledger entry's size — serving it would hand readers the stale bytes
	// even after the ledger's image lands and the pair is retired.
	if w.opts.Staging != nil && w.opts.Staging.Pending.HasPending(path) {
		if data, ok := readShadowGenerationFenced(w.opts.Staging.Shadow, path, size); ok {
			return data
		}
		return nil
	}
	if w.wbCache != nil {
		if data, ok := w.wbCache.Get(path); ok && int64(len(data)) == size {
			return data
		}
	}
	return nil
}

// pinPendingShadow pins the path's shadow generation for a pending reader;
// zero when no shadow exists.
func (w *Writeback) pinPendingShadow(path string) staging.PinGen {
	if w.opts.Staging == nil || w.opts.Staging.Shadow == nil {
		return 0
	}
	gen, ok := w.opts.Staging.Shadow.PinIfExists(path)
	if !ok {
		return 0
	}
	return gen
}

// readShadowRangeFenced serves [off, off+len(dest)) from the active shadow
// only while its content generation matches, without materializing the file
// (v1 range-shaped shadow reads). ok=false means no usable pending bytes.
func readShadowRangeFenced(shadows *staging.ShadowStore, path string, size, off int64, dest []byte) (int, bool, error) {
	if shadows == nil || len(dest) == 0 || off < 0 || off >= size {
		return 0, false, nil
	}
	want := int64(len(dest))
	if off+want > size {
		want = size - off
	}
	if want <= 0 {
		return 0, false, nil
	}
	firstErr := error(nil)
	for attempt := 0; attempt < 2; attempt++ {
		gen := shadows.ActiveGeneration(path)
		if gen == 0 {
			return 0, false, nil
		}
		n, err := shadows.ReadAtIfGeneration(path, gen, off, dest[:want])
		if err == nil {
			return n, true, nil
		}
		firstErr = err
	}
	return 0, false, firstErr
}

// readShadowGenerationFenced reads the shadow only while its content
// generation is stable across the read, retrying once when a concurrent
// restage moved it.
func readShadowGenerationFenced(shadows *staging.ShadowStore, path string, size int64) ([]byte, bool) {
	if shadows == nil {
		return nil, false
	}
	for attempt := 0; attempt < 2; attempt++ {
		gen := shadows.ActiveGeneration(path)
		if gen == 0 {
			return nil, false
		}
		data, err := shadows.ReadAllIfGeneration(path, gen)
		if err == nil && int64(len(data)) == size {
			return data, true
		}
	}
	return nil, false
}

// markLanded records a successful remote landing for this handle: the
// name exists now, so later stagings are overwrites carrying the landed
// revision as their CAS base (v1 cleared fh.IsNew at every commit settle
// — a stale isNew staged a create-CAS against the just-landed name and
// the rewrite conflicted forever).
// checkoutDropCleanBuffer retires a CLEAN buffered image at a view
// checkout: the buffer was only a read cache of the abandoned base, and
// serving it forever would hide the new view's bytes. A dirty buffer (or a
// pending local truncation) is this mount's own data and survives; the
// next read reloads from the new base through the terminal.
func (h *bufferingHandle) checkoutDropCleanBuffer() {
	h.mu.Lock()
	// A locally created handle has no terminal from which to reload its bytes.
	if h.inner == nil || h.unlinked || h.dirty || h.pendingImage != nil {
		h.mu.Unlock()
		return
	}
	sf, sq := h.discardBufferTakeSnapshotLocked()
	// The buffer that carried the base is gone: the next ensureBuffer must
	// initialize it again.
	h.baseLoaded = false
	h.mu.Unlock()
	h.releaseSnapshotFile(sf, sq)
}

func (w *Writeback) acknowledgeUploadedCreate(path string, rev int64, generation uint64, source pendingGenSource, cacheGeneration uint64) {
	w.acknowledgeUploadedCreateWithResource(path, rev, generation, stagedImageID{source, generation}, cacheGeneration, "")
}

func (w *Writeback) acknowledgeUploadedCreateWithResource(path string, rev int64, generation uint64, image stagedImageID, cacheGeneration uint64, resourceID string) {
	source := image.source
	// Retire the name claim and, for an append opener composed over this
	// generation, advance its CAS base. A pending-overwrite opener captured
	// BaseRev R while the upload was in flight; leaving it at R stages its
	// append against R after this mount already published R+1, which the
	// uploader refuses as a conflict (only a byte-identical duplicate is
	// rebased).
	w.regMu.Lock()
	handles := make([]*bufferingHandle, 0, len(w.liveByPath[path]))
	for h := range w.liveByPath[path] {
		handles = append(handles, h)
	}
	w.regMu.Unlock()
	for _, h := range handles {
		h.mu.Lock()
		if h.path != path || h.unlinked {
			h.mu.Unlock()
			continue
		}
		// A sibling or renamed image can identify the inode without proving
		// that this handle's bytes derive from the new CAS revision.
		if h.resourceID == "" && image.gen != 0 && h.modeImage == image {
			h.resourceID = resourceID
		}
		// Retire only permissions carried by this landing. A later chmod
		// may already belong to a replacement image or still need a retry.
		if image.gen != 0 && h.modeAppliedImage == image {
			h.clearPendingModeLocked()
		}
		switch {
		case h.isNew:
			h.landed = true
			h.isNew = false
			if rev > 0 {
				h.baseRev = rev
			}
			if resourceID != "" && h.resourceID == "" {
				h.resourceID = resourceID
			}
		case source == pendingGenCache && cacheGeneration != 0 &&
			(h.cacheLineageGen == cacheGeneration ||
				cacheGenInList(h.cacheAncestorGens, cacheGeneration) ||
				(h.supersededPendingSource == pendingGenCache &&
					(h.supersededPendingGen == cacheGeneration || h.supersededPendingGen == generation))):
			// This handle descends from the cache lineage the upload just
			// published (possibly through several staged descendants). Its
			// next append/overwrite is derived from that revision, not the
			// pre-upload base.
			if rev > h.baseRev {
				h.baseRev = rev
			}
			if resourceID != "" && h.resourceID == "" {
				h.resourceID = resourceID
			}
			if !h.dirty && h.stagedCacheGen == cacheGeneration {
				h.trunc = false
			}
			h.cacheAncestorGens = removeCacheAncestorGen(h.cacheAncestorGens, cacheGeneration)
		case source == pendingGenQueue && generation != 0 && h.supersededPendingGen == generation && h.supersededPendingSource == source:
			if rev > 0 {
				h.baseRev = rev
			}
			if resourceID != "" && h.resourceID == "" {
				h.resourceID = resourceID
			}
		case h.objGen != 0 && !h.appendParticipant() && rev > h.baseRev:
			// Co-open handles sharing a creation objGen keep their buffers
			// synchronized under coOpenLocks, so a sibling landing advances
			// their CAS base to the landed revision.
			h.baseRev = rev
			if resourceID != "" && h.resourceID == "" {
				h.resourceID = resourceID
			}
		}
		if source == pendingGenCache && cacheGeneration != 0 && h.stagedCacheGen == cacheGeneration {
			h.recordLandedGenLocked(h.stagedCacheWgen)
		}
		h.mu.Unlock()
	}
	if w.wbCache != nil {
		if err := w.wbCache.RebasePendingNew(path, rev, resourceID, cacheGeneration); err != nil {
			safeLogPrintf("writeback: rebase pending create %s on revision %d: %v", path, rev, err)
		}
	}
}

func (h *bufferingHandle) markLandedLocked(rev int64) {
	h.landed = true
	h.isNew = false
	if rev > 0 {
		h.baseRev = rev
	}
}

func (h *bufferingHandle) markLandedGenLocked(rev int64, gen uint64) {
	h.markLandedLocked(rev)
	h.recordLandedGenLocked(gen)
}

func (h *bufferingHandle) recordLandedGenLocked(gen uint64) {
	if !h.hasLandedGen || gen >= h.landedGen {
		h.hasLandedGen = true
		h.landedGen = gen
	}
	if h.conflictRejected && h.landedGen >= h.conflictRejectedGen {
		h.clearConflictRejectedLocked()
	}
}

func (h *bufferingHandle) clearConflictRejectedLocked() {
	h.conflictRejected = false
	h.conflictRejectedGen = 0
	h.conflictRejectedErr = nil
}

func (h *bufferingHandle) unresolvedConflictErrLocked() error {
	if !h.conflictRejected || h.unlinked {
		return nil
	}
	if h.conflictRejectedErr != nil {
		return h.conflictRejectedErr
	}
	return fs.StatusErrorOf(gofuse.Status(syscall.EIO))
}

func attrSize(res fs.Result) int64 {
	if res.Attr != nil {
		return res.Attr.Size
	}
	return 0
}

// pendingAttr answers a lookup/getattr from the write-side pending state —
// the staging pendingIndex (commit-queue track, keyed by local path) and the
// .dat/.meta cache (uploader track, keyed by remote path). The pendingIndex
// entry wins: both tracks can hold the same path transiently (Flush staged
// the cache image, then a strict fsync staged the ledger image), and the
// queue's landing is the authoritative one.
func (w *Writeback) pendingAttr(path string) (fs.Attr, bool) {
	if meta, ok := w.pendingImageMeta(path); ok {
		return attrFromPendingMeta(meta)
	}
	return fs.Attr{}, false
}

// Once bound, the image reflects chmods by all descriptors. Only a mode
// this handle has yet to publish takes precedence over it.
func (h *bufferingHandle) useStagedModeLocked() bool {
	return h.modeImage.gen != 0 && (!h.hasPendingMode || h.modeAppliedImage == h.modeImage)
}

func (h *bufferingHandle) attrModeLocked() (uint32, bool) {
	if !h.unlinked && h.useStagedModeLocked() {
		if attr, ok := h.w.pendingAttr(h.path); ok {
			return attr.Mode, true
		}
	}
	return h.pendingMode, h.hasPendingMode
}

// A recovered overwrite without an inode cannot safely carry a chmod,
// including one added after restart. The queue preserves it as a conflict
// while the cache leaves the overwrite in place. Keep both readable.
func (w *Writeback) recoveredModeConflict(path string, addingMode bool) bool {
	m, _ := w.pendingMeta(path)
	if !m.Recovered() || m.LayerClean || !m.HasMode && !addingMode {
		return false
	}
	return m.Kind == staging.PendingOverwrite && m.BaseResourceID == "" ||
		m.Kind == staging.PendingConflict && m.HasMode && m.BaseRev > 0 && m.InodeID() == ""
}

// pendingMeta returns the staged image's metadata from either pending
// track (ledger first, mirroring pendingAttr's precedence).
func (w *Writeback) pendingMeta(path string) (*staging.WriteBackMeta, bool) {
	meta, _ := w.pendingMetaTrack(path)
	return meta, meta != nil
}

// pendingMetaTrack is pendingMeta plus the generation's source track.
func (w *Writeback) pendingMetaTrack(path string) (*staging.WriteBackMeta, pendingGenSource) {
	if w.opts.Staging != nil {
		if meta, ok := w.opts.Staging.Pending.GetMeta(path); ok {
			return meta, pendingGenQueue
		}
	}
	if w.wbCache != nil {
		if meta, ok := w.wbCache.GetMeta(path); ok {
			return meta, pendingGenCache
		}
	}
	return nil, pendingGenNone
}

// An opener inherits the staged image's identity even if an earlier chmod
// or rename has already changed the metadata generation.
func (h *bufferingHandle) bindPendingImage(meta *staging.WriteBackMeta, track pendingGenSource) {
	h.modeImage = stagedImageID{track, meta.ImageGen()}
	if meta.HasMode {
		// A mode copied on reopen is already part of this image.
		h.modeAppliedImage = h.modeImage
	}
	if h.resourceID == "" {
		h.resourceID = meta.InodeID()
	}
	h.supersededPendingGen = meta.Generation
	h.supersededPendingSource = track
	switch track {
	case pendingGenCache:
		h.cacheLineageGen = meta.CacheLineageGen
		if h.cacheLineageGen == 0 {
			h.cacheLineageGen = meta.Generation
		}
		h.cacheAncestorGens = mergeCacheAncestorGens(meta.CacheAncestorGens, meta.Generation)
	case pendingGenQueue:
		h.supersededPendingPutGen = meta.PutGen()
		if meta.LineageTrusted() && meta.SnapshotID != "" && h.contentSnapshotID == "" {
			h.contentSnapshotID = meta.SnapshotID
		}
	}
}

// attrFromPendingMeta builds the overlay reply for a staged image. Only a
// PendingNew (the server default 0644 applies at create) or an entry with an
// explicit pending mode can answer — an overwrite without a mode leaves the
// remote's mode authoritative and must fall through to the chain.
func attrFromPendingMeta(meta *staging.WriteBackMeta) (fs.Attr, bool) {
	if meta == nil {
		return fs.Attr{}, false
	}
	if !meta.HasMode && meta.Kind != staging.PendingNew {
		return fs.Attr{}, false
	}
	mode := uint32(0o644)
	if meta.HasMode {
		mode = meta.Mode & 0o7777
	}
	return fs.Attr{Kind: fs.KindFile, Mode: mode, Size: meta.Size}, true
}

// overlayPendingListAttrs rewrites and completes listing rows with this
// mount's pending write state before the caller publishes them (the OpList
// half of the LOOKUP/GetAttr pending overlay above). Size is authoritative
// from the pending image — a staged image is newer than anything the remote
// can serve, including a smaller one — while mode follows attrFromPendingMeta's
// rule: only a PendingNew (server default 0644) or an explicit pending
// mode answers, so a mode-less overwrite keeps the row's remote mode.
//
// Names are completed too: a fresh listing after a cache invalidation
// cannot carry a file whose commit has not landed, and readdir must not
// hide it for the landing's duration (the v1/#918 resolve-before-directory-
// conversion contract) — staged tracks and live writers both contribute.
func (w *Writeback) overlayPendingListAttrs(dir string, entries []fs.Entry) []fs.Entry {
	seen := make(map[string]struct{}, len(entries))
	for i := range entries {
		e := &entries[i]
		seen[e.Name] = struct{}{}
		childPath := pathutil.JoinPath(dir, e.Name)
		if e.Attr.IsDir() {
			if w.asyncNS != nil {
				if mode, ok := w.asyncNS.PendingChmod(childPath); ok {
					e.Attr.Mode = (e.Attr.Mode &^ 0o7777) | (mode & 0o7777)
				}
			}
			continue
		}
		if size, mode, hasMode, ok := w.pendingListAttr(childPath); ok {
			e.Attr.Size = size
			if hasMode {
				e.Attr.Mode = mode
			} else if w.asyncNS != nil {
				if cmode, cok := w.asyncNS.PendingChmod(childPath); cok {
					e.Attr.Mode = (e.Attr.Mode &^ 0o7777) | (cmode & 0o7777)
				}
			}
		} else if w.asyncNS != nil {
			if cmode, cok := w.asyncNS.PendingChmod(childPath); cok {
				e.Attr.Mode = (e.Attr.Mode &^ 0o7777) | (cmode & 0o7777)
			}
		}
	}
	for _, name := range w.pendingNamesUnder(dir, seen) {
		size, mode, _, ok := w.pendingListAttr(pathutil.JoinPath(dir, name))
		if !ok {
			continue
		}
		entries = append(entries, fs.Entry{Name: name, Attr: fs.Attr{Kind: fs.KindFile, Mode: mode, Size: size}})
	}
	return entries
}

// pendingListAttr resolves the newest write-plane state for one path: a
// staged image's metadata, overridden by a live writer's buffer (its bytes
// may not have reached staging yet — v1 snapshotted published write-back
// metadata per listing).
// pendingImageMeta is pendingMeta for callers that serve file METADATA from
// the pending overlay: a witness-only marker (a rename's shadowless failure
// evidence — no payload, Size deliberately zero) must not masquerade as a
// staged image and overwrite the remote's real size in stat/list replies.
func (w *Writeback) pendingImageMeta(path string) (*staging.WriteBackMeta, bool) {
	meta, ok := w.pendingMeta(path)
	if !ok || meta == nil {
		return nil, false
	}
	if meta.Kind == staging.PendingConflict && meta.WitnessOnly {
		return nil, false
	}
	return meta, true
}

func (w *Writeback) pendingListAttr(p string) (size int64, mode uint32, hasMode, ok bool) {
	size = -1
	if meta, mok := w.pendingImageMeta(p); mok && meta != nil {
		size = meta.Size
		if meta.HasMode {
			mode, hasMode = meta.Mode&0o7777, true
		} else if meta.Kind == staging.PendingNew {
			mode, hasMode = 0o644, true
		}
	}
	handledByLive := false
	for h := w.handleFor(p); h != nil; {
		h.mu.Lock()
		closed := h.closed
		// Only genuinely pending live state may answer: a closed handle has
		// already handed off its state, an unlinked handle belongs to an
		// anonymous prior object (allowing the inode-alias fallback below),
		// and a successful Sync leaves a clean buffer allocated whose stale
		// size must not overwrite a fresher remote listing.
		if !closed && !h.unlinked {
			handledByLive = true
			if h.buf != nil && h.dirty {
				size = h.buf.Size()
			}
			if h.hasPendingMode && !h.useStagedModeLocked() {
				mode, hasMode = h.pendingMode&0o7777, true
			} else if h.isNew && !hasMode {
				mode, hasMode = 0o644, true
			}
		}
		h.mu.Unlock()
		if closed {
			if nextH := w.handleFor(p); nextH != h {
				h = nextH
				continue
			}
		}
		break
	}
	if !handledByLive && w.inodes != nil {
		// #984 alias projection: the live writer may sit on a hardlink
		// alias pathname — the truncating fd's new size is the entry's
		// newest truth here too (v1 readdir's dirtyHandleSize over the
		// alias set).
		if ino, iok := w.inodes.Ino(p); iok && ino != 0 {
			if aliasSize, aok := w.liveDirtySizeForInode(ino, p); aok {
				size = aliasSize
			}
		}
	}
	if size < 0 {
		return 0, 0, false, false
	}
	return size, mode, hasMode, true
}

// pendingNamesUnder collects the direct children of dir the write plane
// still owns that the listing did not carry, in deterministic order.
func (w *Writeback) pendingNamesUnder(dir string, seen map[string]struct{}) []string {
	var names []string
	// The facade dispatches directory paths WITHOUT a trailing slash
	// (`/d`), while ParentPath answers WITH one (`/d/`) — normalize both
	// sides or every pending child of a non-root directory is dropped.
	dirNorm := strings.TrimSuffix(dir, "/") + "/"
	add := func(p string) {
		if parent := pathutil.ParentPath(p); parent != dir && parent != dirNorm {
			return
		}
		name := pathutil.BaseName(p)
		if _, dup := seen[name]; dup {
			return
		}
		seen[name] = struct{}{}
		names = append(names, name)
	}
	if w.wbCache != nil {
		for p := range w.wbCache.ListPendingPaths() {
			add(p)
		}
	}
	if w.opts.Staging != nil && w.opts.Staging.Pending != nil {
		for p := range w.opts.Staging.Pending.ListPendingPaths() {
			add(p)
		}
	}
	w.live.Range(func(key, _ any) bool {
		if p, ok := key.(string); ok {
			add(p)
		}
		return true
	})
	sort.Strings(names)
	return names
}

func attrResourceID(res fs.Result) string {
	if res.Attr != nil {
		return res.Attr.ResourceID
	}
	return ""
}

func attrRev(res fs.Result) int64 {
	if res.Attr != nil {
		return res.Attr.Rev
	}
	return 0
}

// mapErr keeps the errno table (httperr.HTTPStatusOf): 404 → fs.ErrNotFound,
// revision-conflict 409 → EIO, quota 507 → EDQUOT/EFBIG, 5xx/499 → EAGAIN.
func mapErr(err error) error {
	if err == nil {
		return nil
	}
	var se *client.StatusError
	if !errors.As(err, &se) {
		return err
	}
	if se.StatusCode == http.StatusNotFound {
		return fs.ErrNotFound
	}
	return &fs.StatusError{Status: httperr.HTTPStatusOf(err), Err: err}
}

// statForTruncate resolves a path's remote size for the streaming-truncate
// claim. ok=false (missing remote entry or a lookup error other than
// not-found defers the decision) lets the op continue down the chain.
// currentModeOf resolves a file's current permission bits for a size-only
// SETATTR reply: the staged metadata wins (it carries a deferred chmod),
// then a remote stat; a lazy-created file has no remote entry and keeps the
// create default.
func (w *Writeback) currentModeOf(ctx context.Context, path string) uint32 {
	if w.wbCache != nil {
		if meta, ok := w.wbCache.GetMeta(path); ok && meta != nil && meta.HasMode {
			return meta.Mode & 0o7777
		}
	}
	if w.opts.Staging != nil && w.opts.Staging.Pending != nil {
		if meta, ok := w.opts.Staging.Pending.GetMeta(path); ok && meta != nil && meta.HasMode {
			return meta.Mode & 0o7777
		}
	}
	if w.asyncNS != nil {
		if mode, ok := w.asyncNS.PendingChmod(path); ok {
			return mode & 0o7777
		}
	}
	if st, err := w.opts.Client.StatCtx(ctx, w.remotePath(path)); err == nil && st != nil && st.HasMode {
		return st.Mode & 0o7777
	}
	return 0o644
}

func (w *Writeback) statForTruncate(ctx context.Context, path string) (*client.StatResult, bool) {
	st, err := w.opts.Client.StatCtx(ctx, w.remotePath(path))
	if err != nil || st == nil {
		return nil, false
	}
	return st, true
}

func (w *Writeback) armBypass(path string, rev, size int64, reason string) {
	if w.bypass != nil {
		w.bypass.ArmBypass(path, rev, size, reason)
	}
}

// handleForStagedSnapshot finds the open handle that staged the given
// snapshot ID (nil when that handle has since closed).
func (w *Writeback) handleForStagedSnapshot(id string) *bufferingHandle {
	var found *bufferingHandle
	w.liveSet.Range(func(key, _ any) bool {
		h, ok := key.(*bufferingHandle)
		if !ok {
			return true
		}
		h.mu.Lock()
		regs, _ := h.stagedSnapshotRegs.Load().(map[string]uint64)
		_, registered := regs[id]
		h.mu.Unlock()
		if registered {
			found = h
			return false
		}
		return true
	})
	return found
}

// armRemoteRestoreLocked gives the handle a REMOTE loader for its evicted
// parts. Once the queue reclaims the shadow generation that backed them,
// this is the only restore source the open buffer has; without it the next
// read or partial write of an evicted part fails on a missing shadow. h.mu
// must be held: every field read and every WriteBuffer mutation below
// shares the buffer's single synchronization domain.
func (h *bufferingHandle) armRemoteRestoreLocked(size int64) {
	buf, cli, path := h.buf, h.w.opts.Client, h.path
	partSize := int64(0)
	if buf != nil {
		partSize = buf.PartSize()
		if size <= 0 {
			size = buf.Size()
		}
	}
	if buf == nil || cli == nil || partSize <= 0 || size <= 0 {
		return
	}
	remote := h.w.remotePath(path)
	landed := size
	buf.LoadPart = func(partNum int) ([]byte, error) {
		start := int64(partNum-1) * partSize
		if start >= landed {
			return nil, nil
		}
		end := start + partSize
		if end > landed {
			end = landed
		}
		ctx, cancel := context.WithTimeout(context.Background(), uploadTimeout)
		defer cancel()
		rc, err := cli.ReadStreamRange(ctx, remote, start, end-start)
		if err != nil {
			return nil, err
		}
		data, rerr := io.ReadAll(rc)
		_ = rc.Close()
		if rerr != nil {
			return nil, rerr
		}
		return data, nil
	}
	buf.SetRemoteSize(landed)
	// The landed remote image now holds every retained byte: evicted
	// parts may fall back to it once the queue reclaims the shadow.
	buf.MarkRemoteAuthoritative()
}

// completeStagedLanding applies a landing completion ATOMICALLY: the
// metadata (landed / isNew retirement / base revision) always advances —
// the server really holds that revision — while the buffer is certified
// (visTrunc cleared, remote restore armed) only when it still holds exactly
// the staged image the landing acknowledged. A newer mutation keeps its own
// state. An empty snapshotID certifies nothing: substituting the CURRENT
// staging would certify an in-progress image over the one that landed.
func (h *bufferingHandle) completeStagedLanding(rev, size int64, snapshotID, resourceID string, resetDirty bool) (certified bool) {
	if snapshotID == "" {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.landed = true
	h.isNew = false
	if rev > 0 {
		h.baseRev = rev
	}
	if resourceID != "" {
		h.resourceID = resourceID
	}
	certified = h.stagedSnapshotID == snapshotID &&
		(h.buf == nil || h.buf.ContentVersion() == h.stagedContentVersion)
	if certified {
		h.trunc = false
		h.visTrunc = false
		h.armRemoteRestoreLocked(size)
		if resetDirty {
			h.dirty = false
		}
	}
	if landedGen, ok := h.retireStagedSnapshotLocked(snapshotID); ok {
		h.recordLandedGenLocked(landedGen)
	}
	return certified
}

// registerStagedSnapshotLocked adds a snapshot ID and its write generation to
// the handle's set. h.mu must be held.
func (h *bufferingHandle) registerStagedSnapshotLocked(id string, wgen uint64) {
	if id == "" {
		return
	}
	regs, _ := h.stagedSnapshotRegs.Load().(map[string]uint64)
	next := make(map[string]uint64, len(regs)+1)
	for k, v := range regs {
		next[k] = v
	}
	next[id] = wgen
	h.stagedSnapshotRegs.Store(next)
}

// retireStagedSnapshotLocked drops a completed snapshot ID from the
// per-handle registration set: only in-flight landings need to find it, and
// a long-lived descriptor with repeated write/fsync cycles must not
// accumulate them. h.mu must be held.
func (h *bufferingHandle) retireStagedSnapshotLocked(id string) (uint64, bool) {
	if id == "" {
		return 0, false
	}
	regs, _ := h.stagedSnapshotRegs.Load().(map[string]uint64)
	wgen, ok := regs[id]
	if !ok {
		return 0, false
	}
	next := make(map[string]uint64, len(regs))
	for k, v := range regs {
		if k != id {
			next[k] = v
		}
	}
	h.stagedSnapshotRegs.Store(next)
	return wgen, true
}

func (w *Writeback) remotePath(p string) string {
	if w.root == "/" {
		return p
	}
	if p == "/" {
		return w.root
	}
	return w.root + p
}

// track registers an open writer by path (newest wins, matching 's
// per-path Setattr deferral) and in the walk set for unlink/rename.
func (w *Writeback) track(h *bufferingHandle) {
	// Opens join the registry protocol: without regMu here, a release-side
	// survivor promotion or a concurrent rename move could observe a
	// half-registered handle and overwrite/duplicate its slot.
	w.regMu.Lock()
	defer w.regMu.Unlock()
	w.trackLocked(h)
}

func (h *bufferingHandle) isWritableCapableLocked() bool {
	return h.isNew || h.trunc || h.flags&(uint32(syscall.O_WRONLY)|uint32(syscall.O_RDWR)|uint32(syscall.O_TRUNC)) != 0
}

// trackLocked registers a handle under a held regMu. Read-only descriptors
// join liveSet/liveByPath for unlink snapshotting and sibling truncation
// sweeps, while w.live maps each path strictly to its newest writable owner.
func (w *Writeback) trackLocked(h *bufferingHandle) {
	h.mu.Lock()
	writable := h.isWritableCapableLocked()
	h.mu.Unlock()
	if writable {
		w.live.Store(h.path, h)
	}
	w.liveSet.Store(h, h.infoSnapshot())
	set := w.liveByPath[h.path]
	if set == nil {
		set = make(map[*bufferingHandle]struct{})
		w.liveByPath[h.path] = set
	}
	set[h] = struct{}{}
	if h.objGen != 0 {
		oset := w.liveByObj[h.objGen]
		if oset == nil {
			oset = make(map[*bufferingHandle]struct{})
			w.liveByObj[h.objGen] = oset
		}
		oset[h] = struct{}{}
	}
}

// hasOtherTrackedHandle reports whether any handle other than except is
// currently registered under path (identity from the lock-free snapshot).
func (w *Writeback) hasOtherTrackedHandle(path string, except *bufferingHandle) bool {
	for other := range w.liveByPath[path] {
		if other != except {
			return true
		}
	}
	return false
}

// handleInfo is the immutable registry snapshot carried in liveSet: the
// sibling sweeps enumerate the set WITHOUT taking handle mutexes (a
// stalled holder must not hang an enumeration), so identity fields are
// read from this atomically-swapped pointer instead of the handle.
type handleInfo struct {
	path string
	ino  uint64
}

func (h *bufferingHandle) infoSnapshot() *handleInfo {
	h.mu.Lock()
	defer h.mu.Unlock()
	return &handleInfo{path: h.path, ino: h.ino}
}

// untrackAndLast removes h from the registry and reports whether it was
// the LAST tracked handle at its path (the whole decision under regMu, so
// concurrent Releases elect exactly one closer).
func (w *Writeback) untrackAndLast(h *bufferingHandle) bool {
	path := h.infoSnapshot().path
	w.regMu.Lock()
	w.retireLocked(h)
	last := !w.hasOtherTrackedHandle(path, h)
	w.regMu.Unlock()
	return last
}

// retireLocked is untrack's body; the caller holds regMu.
func (w *Writeback) retireLocked(h *bufferingHandle) {
	// Identity is captured INSIDE the registry lock: a retarget that moved
	// the fd between an outside snapshot and this lock would strand the
	// slot it actually owns (the snapshot's path no longer maps us, the
	// CAS misses, and the new-name slot leaks pointing at a releasing
	// handle). retarget also runs under regMu, so the read is stable.
	h.mu.Lock()
	path := h.path
	h.mu.Unlock()
	set := w.liveByPath[path]
	delete(set, h)
	if len(set) == 0 {
		delete(w.liveByPath, path)
	}
	if w.live.CompareAndDelete(path, h) {
		for other := range set {
			other.mu.Lock()
			eligible := !other.unlinked && !other.closed && other.isWritableCapableLocked()
			other.mu.Unlock()
			if eligible {
				w.live.Store(path, other)
				break
			}
		}
	}
	if h.objGen != 0 {
		if oset := w.liveByObj[h.objGen]; oset != nil {
			delete(oset, h)
			if len(oset) == 0 {
				delete(w.liveByObj, h.objGen)
				w.objLandedMu.Lock()
				delete(w.objLandedSeq, h.objGen)
				w.objLandedMu.Unlock()
			}
		}
	}
	w.liveSet.Delete(h)
}

func (w *Writeback) untrack(h *bufferingHandle) {
	// The path index maps the path to its newest tracked handle — which
	// need not be THIS one (a recreate tracked a newer writer over it).
	// Dropping the entry unconditionally hid the surviving writer from
	// handleFor: its bytes could no longer be flushed or served. The whole
	// release-side registry update runs under regMu with the slot cleared
	// by compare-and-delete and the survivor promoted only into an ABSENT
	// slot (a newer claim is never overwritten).
	w.regMu.Lock()
	defer w.regMu.Unlock()
	w.retireLocked(h)
}

// retireDirtyLocked clears the handle's dirty state only when the write
// generation still matches the image the completion carried: a mutation
// acknowledged after that snapshot keeps its own dirty flag for the next
// durability barrier (Drain flushes without the per-FH write lock).
// h.mu must be held.
func (h *bufferingHandle) retireDirtyLocked(stagedGen uint64) {
	if h.wgen == stagedGen {
		h.dirty = false
		h.visTrunc = false
		if h.buf != nil {
			h.buf.ClearDirty()
		}
	}
}

// liveHandles tracks open buffering handles so SetAttr/unlink can find the
// writer that owns a path.
func (w *Writeback) handleFor(path string) *bufferingHandle {
	h, ok := w.live.Load(path)
	if !ok {
		return nil
	}
	return h.(*bufferingHandle)
}

// markUnlinked flags live handles at p (or, for a removed directory, under
// unlinkedSnapshotMaxBytes caps the clean-fd unlink snapshot (v1 read the
// whole image; larger files keep relying on their buffer, and a
// multi-gigabyte read-only fd must not OOM the mount at unlink).
const unlinkedSnapshotMaxBytes = 64 << 20

// defaultUnlinkSnapTimeout bounds how long markUnlinkedSnapshot waits on
// in-flight reads, Release->Submit handoffs, overlapping unlink batches, and
// remote clean-fd snapshot fetches so a slow backend or stalled reader cannot
// wedge unlink/rename-over (and readers queued behind batchSnap.done) forever.
const defaultUnlinkSnapTimeout = 30 * time.Second

func (w *Writeback) withUnlinkSnapTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	d := defaultUnlinkSnapTimeout
	if w != nil && w.unlinkSnapTimeout > 0 {
		d = w.unlinkSnapTimeout
	}
	return context.WithTimeout(ctx, d)
}

// markUnlinked makes every live writer of p (or, under, its subtree)
// anonymous for local-only discard paths where no remote backing exists.
// Namespace removal paths (MarkPathUnlinked, OpUnlink, OpRmdir, OpRename)
// call markUnlinkedSnapshot / markUnlinkedSnapshotCtx directly so snapshot
// errors abort and roll back before acknowledging removal.
func (w *Writeback) markUnlinked(p string, under bool) {
	rb := w.markUnlinkedLocalOnly(p, under)
	rb.Commit()
}

type cleanSnapTarget struct {
	h        *bufferingHandle
	path     string
	baseRev  int64
	baseSize int64
	objGen   uint64
	inner    fs.Handle
}

type installedHandleSnap struct {
	h      *bufferingHandle
	file   *os.File
	hadImg bool
}

type installedShadowSnap struct {
	path       string
	contentGen staging.ContentGen
	pin        staging.PinGen
}

// unlinkSnapRollback owns the reversible state installed by a single
// markUnlinkedSnapshotCtx / markUnlinkedLocalOnly batch. Rollback is fenced by
// batch identity (h.unlinkOwner == rb.batch) and shadow generation/pin so a
// failed operation can never clobber a concurrent or subsequent Unlink/Rename.
type unlinkSnapRollback struct {
	once       sync.Once
	w          *Writeback
	owner      *unlinkSnapState
	marked     []*bufferingHandle
	installed  []installedHandleSnap
	shadows    []installedShadowSnap
	hadShadows map[string]bool
}

func (rb *unlinkSnapRollback) Rollback() {
	if rb == nil {
		return
	}
	rb.once.Do(func() {
		w := rb.w
		for _, ins := range rb.installed {
			var closeFile *os.File
			ins.h.mu.Lock()
			if ins.h.unlinkOwner == rb.owner {
				if ins.file != nil && ins.h.pendingFile == ins.file {
					closeFile = ins.h.pendingFile
					ins.h.pendingFile = nil
					ins.h.pendingFileSize = 0
				}
				if ins.hadImg && ins.h.buf == nil && !ins.h.dirty {
					ins.h.pendingImage = nil
				}
			}
			ins.h.mu.Unlock()
			if closeFile != nil {
				_ = closeFile.Close()
			}
		}
		for _, sh := range rb.shadows {
			if rb.hadShadows[sh.path] {
				continue
			}
			w.rollbackUnlinkedShadow(sh.path, sh.contentGen, sh.pin, rb.owner)
		}
		var deferredRetarget []*bufferingHandle
		w.unlinkClaimMu.Lock()
		for _, m := range rb.marked {
			m.mu.Lock()
			if m.unlinkOwner == rb.owner {
				m.unlinked = false
				m.unlinkSnap = nil
				m.unlinkOwner = nil
				if m.pendingRetarget != "" {
					deferredRetarget = append(deferredRetarget, m)
				}
			}
			m.mu.Unlock()
		}
		w.unlinkClaimMu.Unlock()
		if len(deferredRetarget) > 0 {
			w.applyDeferredRetargets(deferredRetarget)
		}
	})
}

func (rb *unlinkSnapRollback) Commit() {
	if rb == nil {
		return
	}
	rb.once.Do(func() {
		rb.w.unlinkClaimMu.Lock()
		for _, m := range rb.marked {
			m.mu.Lock()
			if m.unlinkOwner == rb.owner {
				m.unlinkOwner = nil
				m.pendingRetarget = ""
			}
			m.mu.Unlock()
		}
		rb.w.unlinkClaimMu.Unlock()
	})
}

func (w *Writeback) markUnlinkedLocalOnly(p string, under bool) *unlinkSnapRollback {
	prefix := strings.TrimSuffix(p, "/") + "/"
	owner := &unlinkSnapState{done: make(chan struct{})}
	close(owner.done)
	rb := &unlinkSnapRollback{
		w:          w,
		owner:      owner,
		hadShadows: make(map[string]bool),
	}
	w.unlinkClaimMu.Lock()
	w.liveSet.Range(func(key, _ any) bool {
		h := key.(*bufferingHandle)
		h.mu.Lock()
		match := h.path == p || (under && strings.HasPrefix(h.path, prefix))
		if match && !h.unlinked {
			h.unlinked = true
			h.unlinkOwner = owner
			h.pendingRetarget = ""
			h.wakeStageNameWaitersLocked()
			rb.marked = append(rb.marked, h)
		}
		h.mu.Unlock()
		return true
	})
	w.unlinkClaimMu.Unlock()
	return rb
}

// markUnlinkedSnapshot marks the descriptors anonymous and snapshots their
// clean images, returning the first snapshot failure. A CALLER that is
// about to replace the name (rename-over) must use the error to abort;
// internal snapshot failures are already rolled back before returning.
func (w *Writeback) markUnlinkedSnapshot(p string, under bool) (*unlinkSnapRollback, error) {
	return w.markUnlinkedSnapshotCtx(context.Background(), p, under)
}

func (w *Writeback) markUnlinkedSnapshotCtx(ctx context.Context, p string, under bool) (*unlinkSnapRollback, error) {
	snapCtx, cancel := w.withUnlinkSnapTimeout(ctx)
	defer cancel()

	prefix := strings.TrimSuffix(p, "/") + "/"
	owner := &unlinkSnapState{done: make(chan struct{})}
	close(owner.done)
	rb := &unlinkSnapRollback{
		w:          w,
		owner:      owner,
		hadShadows: make(map[string]bool),
	}

	const maxPeerRollbackRetries = 4
	for attempt := 0; ; attempt++ {
		batchSnap := &unlinkSnapState{done: make(chan struct{})}
		var attemptMarked []*bufferingHandle
		var clean []cleanSnapTarget
		var submitting, readDrains []chan struct{}
		var otherSnapWaits []*unlinkSnapState
		seenWaits := make(map[*unlinkSnapState]struct{})

		w.unlinkClaimMu.Lock()
		w.liveSet.Range(func(key, _ any) bool {
			h := key.(*bufferingHandle)
			h.mu.Lock()
			match := h.path == p || (under && strings.HasPrefix(h.path, prefix))
			if !match {
				h.mu.Unlock()
				return true
			}
			if h.submitDone != nil {
				submitting = append(submitting, h.submitDone)
			}
			// A descriptor that is ALREADY anonymous serves another object's
			// snapshot (or an earlier attempt of this rb): do not re-mark it.
			if !h.unlinked {
				h.unlinked = true
				h.unlinkSnap = batchSnap
				h.unlinkOwner = owner
				h.pendingRetarget = ""
				h.wakeStageNameWaitersLocked()
				rb.marked = append(rb.marked, h)
				attemptMarked = append(attemptMarked, h)
				if h.buf == nil && (!h.isNew || h.reopenedNoCreat) && !h.dirty && h.pendingImage == nil && h.pendingFile == nil && h.pendingShadowGen == 0 {
					clean = append(clean, cleanSnapTarget{
						h:        h,
						path:     h.path,
						baseRev:  h.baseRev,
						baseSize: h.baseSize,
						objGen:   h.objGen,
						inner:    h.inner,
					})
				}
			} else if h.unlinkOwner != owner && h.unlinkSnap != nil {
				if _, dup := seenWaits[h.unlinkSnap]; !dup {
					seenWaits[h.unlinkSnap] = struct{}{}
					otherSnapWaits = append(otherSnapWaits, h.unlinkSnap)
				}
			}
			if h.linkedReadCount > 0 {
				if h.linkedReadsIdle == nil {
					h.linkedReadsIdle = make(chan struct{})
				}
				readDrains = append(readDrains, h.linkedReadsIdle)
			}
			h.mu.Unlock()
			return true
		})
		w.unlinkClaimMu.Unlock()

		var firstErr error
		for _, ch := range submitting {
			select {
			case <-ch:
			case <-snapCtx.Done():
				if firstErr == nil {
					firstErr = snapCtx.Err()
				}
			}
			if firstErr != nil {
				break
			}
		}
		if firstErr == nil && len(readDrains) > 0 {
			w.notifyTestGate("unlink:waitingLinkedReads")
			for _, ch := range readDrains {
				select {
				case <-ch:
				case <-snapCtx.Done():
					if firstErr == nil {
						firstErr = snapCtx.Err()
					}
				}
				if firstErr != nil {
					break
				}
			}
		}
		for _, t := range clean {
			if firstErr != nil {
				break
			}
			if _, seen := rb.hadShadows[t.path]; !seen {
				rb.hadShadows[t.path] = w.unlinkedShadowServed(t.path)
			}
			var (
				hSnap installedHandleSnap
				sSnap *installedShadowSnap
				err   error
			)
			if w.opts.Staging != nil {
				hSnap, sSnap, err = w.snapshotUnlinkedClean(snapCtx, owner, t)
			} else {
				hSnap, sSnap, err = w.snapshotUnlinkedImage(snapCtx, owner, t)
			}
			if hSnap.h != nil {
				rb.installed = append(rb.installed, hSnap)
			}
			if sSnap != nil {
				rb.shadows = append(rb.shadows, *sSnap)
			}
			if err != nil {
				firstErr = err
				break
			}
		}
		if firstErr != nil {
			batchSnap.err = firstErr
			rb.Rollback()
			close(batchSnap.done)
			return nil, firstErr
		}

		var peerErr error
		for _, st := range otherSnapWaits {
			select {
			case <-st.done:
				if st.err != nil && peerErr == nil {
					peerErr = st.err
				}
			case <-snapCtx.Done():
				firstErr = snapCtx.Err()
			}
			if firstErr != nil {
				break
			}
		}
		if firstErr != nil {
			batchSnap.err = firstErr
			rb.Rollback()
			close(batchSnap.done)
			return nil, firstErr
		}

		// Close this attempt's wait channel BEFORE any retry so the pass-1 wait
		// graph stays strictly acyclic across concurrent callers.
		for _, m := range attemptMarked {
			m.mu.Lock()
			if m.unlinkSnap == batchSnap {
				m.unlinkSnap = nil
			}
			m.mu.Unlock()
		}
		close(batchSnap.done)

		if peerErr == nil {
			return rb, nil
		}
		// An overlapping batch rolled back its handles (e.g. its caller's own
		// context expired); re-scan under our healthy snapCtx to claim and
		// snapshot any handles it restored.
		if err := snapCtx.Err(); err != nil {
			rb.Rollback()
			return nil, err
		}
		if attempt >= maxPeerRollbackRetries {
			rb.Rollback()
			return nil, peerErr
		}
	}
}

// hasUploaderActivity reports whether any live handle at path is currently in
// its Release->Submit handoff or the background uploader has path queued,
// active, or in flight.
func (w *Writeback) hasUploaderActivity(path string) bool {
	if w == nil || w.uploader == nil {
		return false
	}
	w.regMu.Lock()
	submitting := false
	for h := range w.liveByPath[path] {
		h.mu.Lock()
		if h.path == path && h.submitDone != nil {
			submitting = true
		}
		h.mu.Unlock()
		if submitting {
			break
		}
	}
	w.regMu.Unlock()
	if submitting {
		return true
	}
	return w.uploader.IsQueuedOrActive(path)
}

// Bound metadata waits independently of the lifetime of the upload.
func (w *Writeback) uploadWaitContext(ctx context.Context) (context.Context, context.CancelFunc) {
	budget := w.opts.RemoteCommitWaitTimeout
	if budget < 0 && ctx.Done() != nil {
		return context.WithCancel(ctx)
	}
	if budget <= 0 {
		budget = 5 * time.Second
	}
	return context.WithTimeout(ctx, budget)
}

// waitUploaderPath includes the Release -> Submit handoff in the same budget.
func (w *Writeback) waitUploaderPath(ctx context.Context, path string) error {
	if w.uploader == nil {
		return nil
	}
	ctx, cancel := w.uploadWaitContext(ctx)
	defer cancel()
	if err := w.waitUploaderSubmit(ctx, path); err != nil {
		return err
	}
	return w.uploader.WaitQueuedOrActiveCtx(ctx, path)
}

func (w *Writeback) waitUploaderSubmit(ctx context.Context, path string) error {
	w.regMu.Lock()
	var submitting []chan struct{}
	for h := range w.liveByPath[path] {
		h.mu.Lock()
		if h.path == path && h.submitDone != nil {
			submitting = append(submitting, h.submitDone)
		}
		h.mu.Unlock()
	}
	w.regMu.Unlock()
	for _, ch := range submitting {
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return ctx.Err()
}

// hasUnclosedStagedCacheOwner reports whether an open (non-releasing,
// non-unlinked) handle at path holds a Flush-staged wbCache snapshot that its
// future Release will submit. Read-only handles and handles already inside
// Release do not own future submissions.
func (w *Writeback) hasUnclosedStagedCacheOwner(path string) bool {
	if w == nil {
		return false
	}
	w.regMu.Lock()
	handles := make([]*bufferingHandle, 0, len(w.liveByPath[path]))
	for h := range w.liveByPath[path] {
		handles = append(handles, h)
	}
	w.regMu.Unlock()
	for _, h := range handles {
		h.mu.Lock()
		owns := h.path == path && !h.unlinked && !h.releasing && h.stagedToCache
		h.mu.Unlock()
		if owns {
			return true
		}
	}
	return false
}

// submitOrphanedCacheForRollback re-submits any wbCache snapshot at path (or
// under path+"/" when under is true) whose staging writer closed while marked
// anonymous during a failed namespace operation.
func (w *Writeback) submitOrphanedCacheForRollback(path string, under bool) {
	if w == nil || w.wbCache == nil || w.uploader == nil {
		return
	}
	// Submit promotes a parked retry to fresh work. Leave existing workers
	// and their backoff alone when the namespace operation rolls back.
	submit := func(p string) {
		if !w.hasUnclosedStagedCacheOwner(p) && !w.uploader.QueuedOrActive(p) {
			w.uploader.Submit(p)
		}
	}
	if w.wbCache.HasMeta(path) {
		submit(path)
	}
	if under {
		prefix := strings.TrimSuffix(path, "/") + "/"
		for _, entry := range w.wbCache.ListByPrefix(prefix) {
			submit(entry.Path)
		}
	}
}

// liveObjectSize is the size the snapshot must capture: the staged image
// when the path has one (it can be newer than the remote), else the CURRENT
// remote stat — never the handle's open-time baseSize, which a sibling
// write may have outgrown. A witness-only marker carries no payload (Size
// zero by design), so it falls to the remote stat like any path without a
// staged image.
// liveObjectSizeForTarget returns the size the snapshot must capture: the
// staged image when the path has one (it can be newer than the remote), else
// the CURRENT remote stat — never the handle's open-time baseSize, which a
// sibling write may have outgrown.
func (w *Writeback) liveObjectSizeForTarget(ctx context.Context, t cleanSnapTarget) int64 {
	if meta, ok := w.pendingImageMeta(t.path); ok && meta != nil {
		return meta.Size
	}
	if sib, sibSize := w.newestBufferedSiblingByObj(t.objGen, t.h); sib != nil {
		return sibSize
	}
	if w.opts.Client != nil {
		if st, err := w.opts.Client.StatCtx(ctx, w.remotePath(t.path)); err == nil && st != nil {
			return st.Size
		}
	}
	return t.baseSize
}

// stagedImage returns the pending/staged image for path when it matches
// size (the same version liveObjectSizeForTarget measured).
func (w *Writeback) stagedImage(path string, size int64) ([]byte, bool) {
	if w.opts.Staging != nil {
		if data, ok := readShadowGenerationFenced(w.opts.Staging.Shadow, path, size); ok {
			return data, true
		}
	}
	if w.wbCache != nil {
		if data, ok := w.wbCache.Get(path); ok && int64(len(data)) == size {
			return data, true
		}
	}
	return nil, false
}

// captureSnapshotForTarget streams size bytes of the handle's object into
// memory or a temp file using only fields snapshotted under h.mu.
func (w *Writeback) captureSnapshotForTarget(snapCtx context.Context, t cleanSnapTarget, size int64) ([]byte, *os.File, error) {
	if data, ok := w.stagedImage(t.path, size); ok {
		return data, nil, nil
	}
	sibSrc, _ := w.newestBufferedSiblingByObj(t.objGen, t.h)
	if snapCtx == nil {
		snapCtx = context.Background()
	}
	ctx, cancel := context.WithTimeout(snapCtx, uploadTimeout)
	defer cancel()
	readChunk := func(off int64, dst []byte) (int, error) {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		if sibSrc != nil {
			n, ok, serr := readFromSiblingHandle(ctx, sibSrc, off, dst)
			if serr != nil {
				return n, serr
			}
			if ok {
				return n, nil
			}
		}
		if t.inner != nil {
			return t.inner.Read(ctx, off, dst)
		}
		n, ok, rerr := w.readRemoteRangeFallback(ctx, t.path, off, dst)
		if rerr != nil {
			return n, rerr
		}
		if !ok {
			t.h.mu.Lock()
			unlandedReopen := t.h.reopenedNoCreat && !t.h.landed
			t.h.mu.Unlock()
			if unlandedReopen && size == 0 {
				return 0, nil
			}
			return 0, fs.ErrNotFound
		}
		return n, nil
	}
	if size <= unlinkedSnapshotMaxBytes {
		buf := make([]byte, size)
		if size > 0 {
			n, err := readChunk(0, buf)
			if err != nil || int64(n) != size {
				if err == nil {
					err = io.ErrUnexpectedEOF
				}
				return nil, nil, err
			}
		}
		return buf, nil, nil
	}
	tmp, err := os.CreateTemp("", "drive9-anon-*")
	if err != nil {
		return nil, nil, err
	}
	_ = os.Remove(tmp.Name()) // the open fd is the only reference
	for off := int64(0); off < size; {
		chunk := int64(4 << 20)
		if off+chunk > size {
			chunk = size - off
		}
		part := make([]byte, chunk)
		n, rerr := readChunk(off, part)
		if int64(n) != chunk || (rerr != nil && rerr != io.EOF) {
			_ = tmp.Close()
			if rerr != nil {
				return nil, nil, rerr
			}
			return nil, nil, io.ErrUnexpectedEOF
		}
		if _, werr := tmp.WriteAt(part, off); werr != nil {
			_ = tmp.Close()
			return nil, nil, werr
		}
		off += chunk
	}
	return nil, tmp, nil
}

func captureHandleImage(ctx context.Context, source fs.Handle, size int64) ([]byte, *os.File, error) {
	if size <= unlinkedSnapshotMaxBytes {
		buf := make([]byte, size)
		if size > 0 {
			n, err := source.Read(ctx, 0, buf)
			if err != nil || int64(n) != size {
				if err == nil {
					err = io.ErrUnexpectedEOF
				}
				return nil, nil, err
			}
		}
		return buf, nil, nil
	}
	tmp, err := os.CreateTemp("", "drive9-anon-*")
	if err != nil {
		return nil, nil, err
	}
	_ = os.Remove(tmp.Name()) // the open fd is the only reference
	for off := int64(0); off < size; {
		chunk := int64(4 << 20)
		if off+chunk > size {
			chunk = size - off
		}
		part := make([]byte, chunk)
		n, rerr := source.Read(ctx, off, part)
		if int64(n) != chunk || (rerr != nil && rerr != io.EOF) {
			_ = tmp.Close()
			if rerr != nil {
				return nil, nil, rerr
			}
			return nil, nil, io.ErrUnexpectedEOF
		}
		if _, werr := tmp.WriteAt(part, off); werr != nil {
			_ = tmp.Close()
			return nil, nil, werr
		}
		off += chunk
	}
	return nil, tmp, nil
}

// A fenced writer cannot publish for read visibility. Give the reader a
// private copy of its accepted bytes before a concurrent close frees them.
func (h *bufferingHandle) openFencedReader(ctx context.Context, op *fs.Op, next fs.Next) (fs.Result, bool, error) {
	h.flushMu.Lock()
	defer h.flushMu.Unlock()
	h.mu.Lock()
	hasLocalImage := h.dirty || (!h.landed && (h.isNew || h.trunc))
	if h.closed || h.releasing || h.unlinked || h.path != op.Path || !hasLocalImage {
		h.mu.Unlock()
		return fs.Result{}, false, nil
	}
	var size int64
	if h.buf != nil {
		size = h.buf.Size()
	}
	mode := uint32(0o644)
	if h.hasPendingMode {
		mode = h.pendingMode
	}
	newFile := h.isNew
	h.mu.Unlock()

	res := fs.Result{Attr: &fs.Attr{Kind: fs.KindFile, Mode: mode}}
	if attr, ok := h.w.pendingAttr(op.Path); ok {
		res.Attr = &attr
	} else if !newFile {
		var err error
		res, err = next(ctx, op)
		if err != nil {
			return fs.Result{}, true, err
		}
	}
	image, file, err := captureHandleImage(ctx, h, size)
	if err != nil {
		fs.ReleaseRejectedOpen(ctx, res.Handle)
		return fs.Result{}, true, err
	}
	reader := &bufferingHandle{w: h.w, path: op.Path, inner: res.Handle, flags: op.Flags,
		fencedSnap: true,
		baseSize:   size, pendingImage: image, pendingFile: file, pendingFileSize: size}
	h.w.track(reader)
	res.Handle = reader
	if res.Attr != nil {
		res.Attr.Size, res.Attr.Rev = size, 0
	}
	return res, true, nil
}

// snapshotUnlinkedClean stages one clean handle's remote image into the
// shadow for post-delete reads.
func (w *Writeback) snapshotUnlinkedClean(ctx context.Context, batch *unlinkSnapState, t cleanSnapTarget) (installedHandleSnap, *installedShadowSnap, error) {
	st := w.opts.Staging
	if st.Pending.HasPending(t.path) {
		return installedHandleSnap{}, nil, nil // a staged image already serves post-delete reads
	}
	t.h.mu.Lock()
	owned := t.h.unlinkOwner == batch
	alreadySnap := t.h.pendingImage != nil || t.h.pendingFile != nil || t.h.pendingShadowGen != 0
	isNew := t.h.isNew
	reopened := t.h.reopenedNoCreat
	t.h.mu.Unlock()
	if !owned || alreadySnap {
		return installedHandleSnap{}, nil, nil
	}
	if t.inner == nil && (w.opts.Client == nil || (isNew && !reopened)) {
		return installedHandleSnap{}, nil, nil
	}
	size := w.liveObjectSizeForTarget(ctx, t)
	if size < 0 {
		if err := ctx.Err(); err != nil {
			return installedHandleSnap{}, nil, err
		}
		return installedHandleSnap{}, nil, nil
	}
	t.h.mu.Lock()
	seq, clean := t.h.mutSeq, t.h.unlinkOwner == batch && t.h.buf == nil && !t.h.dirty
	t.h.mu.Unlock()
	if !clean {
		return installedHandleSnap{}, nil, nil
	}
	buf, file, err := w.captureSnapshotForTarget(ctx, t, size)
	if err != nil {
		return installedHandleSnap{}, nil, err
	}
	// A write may have completed during the unlocked read: installing the
	// pre-write image over a dirty buffer would hide it (Read prefers the
	// snapshot), so re-validate before publishing.
	t.h.mu.Lock()
	if t.h.unlinkOwner != batch || t.h.buf != nil || t.h.dirty || t.h.mutSeq != seq {
		t.h.mu.Unlock()
		if file != nil {
			_ = file.Close()
		}
		return installedHandleSnap{}, nil, nil
	}
	var hSnap installedHandleSnap
	if file != nil {
		t.h.pendingFile, t.h.pendingFileSize = file, size
		hSnap = installedHandleSnap{h: t.h, file: file}
	} else if t.h.pendingImage == nil {
		t.h.pendingImage = buf
		hSnap = installedHandleSnap{h: t.h, hadImg: true}
	}
	t.h.mu.Unlock()
	if size == 0 || file != nil {
		// Empty image (marker only) or a file-backed snapshot: nothing is
		// written to the shadow.
		w.recordUnlinkedSnapshot(t.path, 0, 0)
		return hSnap, &installedShadowSnap{path: t.path, contentGen: 0, pin: 0}, nil
	}
	if err := st.Shadow.WriteFull(t.path, buf, t.baseRev); err != nil {
		return hSnap, nil, err
	}
	contentGen := st.Shadow.ActiveGeneration(t.path)
	w.unlinkedMu.Lock()
	pin, pinned := w.unlinkedShadowPin[t.path]
	w.unlinkedMu.Unlock()
	if !pinned {
		pin = st.Shadow.Pin(t.path)
	}
	w.recordUnlinkedSnapshot(t.path, contentGen, pin)
	return hSnap, &installedShadowSnap{path: t.path, contentGen: contentGen, pin: pin}, nil
}

// snapshotUnlinkedImage is the no-staging form of
// snapshotUnlinkedClean: the clean fd's current image is captured into the
// handle itself, so a rename-over or unlink keeps serving the OLD object's
// bytes without a shadow plane.
func (w *Writeback) snapshotUnlinkedImage(ctx context.Context, batch *unlinkSnapState, t cleanSnapTarget) (installedHandleSnap, *installedShadowSnap, error) {
	t.h.mu.Lock()
	owned := t.h.unlinkOwner == batch
	alreadySnap := t.h.pendingImage != nil || t.h.pendingFile != nil
	isNew := t.h.isNew
	reopened := t.h.reopenedNoCreat
	t.h.mu.Unlock()
	if !owned || alreadySnap {
		return installedHandleSnap{}, nil, nil
	}
	if t.inner == nil && (w.opts.Client == nil || (isNew && !reopened)) {
		return installedHandleSnap{}, nil, nil
	}
	size := w.liveObjectSizeForTarget(ctx, t)
	if size < 0 {
		if err := ctx.Err(); err != nil {
			return installedHandleSnap{}, nil, err
		}
		return installedHandleSnap{}, nil, nil
	}
	buf, file, err := w.captureSnapshotForTarget(ctx, t, size)
	if err != nil {
		return installedHandleSnap{}, nil, err
	}
	t.h.mu.Lock()
	if t.h.unlinkOwner != batch || t.h.buf != nil || t.h.dirty {
		t.h.mu.Unlock()
		if file != nil {
			_ = file.Close()
		}
		return installedHandleSnap{}, nil, nil
	}
	var hSnap installedHandleSnap
	if file != nil {
		t.h.pendingFile, t.h.pendingFileSize = file, size
		hSnap = installedHandleSnap{h: t.h, file: file}
	} else if t.h.pendingImage == nil {
		t.h.pendingImage = buf
		hSnap = installedHandleSnap{h: t.h, hadImg: true}
	}
	t.h.mu.Unlock()
	w.recordUnlinkedSnapshot(t.path, 0, 0)
	return hSnap, &installedShadowSnap{path: t.path, contentGen: 0, pin: 0}, nil
}

// settleRenamedHandle rebases the writers retargeted onto path onto the
// revision the rename landed: their next commit must CAS on it (the
// pre-rename revision no longer exists server-side, so every commit
// conflicted and the acknowledged bytes silently never landed).
func (w *Writeback) settleRenamedHandle(path string, rev, size int64) {
	if rev <= 0 {
		return
	}
	w.liveSet.Range(func(key, _ any) bool {
		h, ok := key.(*bufferingHandle)
		if !ok {
			return true
		}
		h.mu.Lock()
		if h.path == path && !h.unlinked {
			if rev > h.baseRev {
				h.baseRev = rev
			}
			if size >= 0 {
				h.baseSize = size
			}
		}
		h.mu.Unlock()
		return true
	})
}

// recordUnlinkedSnapshot installs the unlink-snapshot marker with the
// shadow generation the snapshot captured, so a later drop only removes
// bytes that are still the snapshot's own.
func (w *Writeback) recordUnlinkedSnapshot(path string, contentGen staging.ContentGen, pin staging.PinGen) {
	w.unlinkedMu.Lock()
	defer w.unlinkedMu.Unlock()
	if w.unlinkedShadow == nil {
		w.unlinkedShadow = map[string]struct{}{}
	}
	w.unlinkedShadow[path] = struct{}{}
	if contentGen != 0 {
		if w.unlinkedShadowGen == nil {
			w.unlinkedShadowGen = map[string]staging.ContentGen{}
		}
		w.unlinkedShadowGen[path] = contentGen
	}
	if pin != 0 {
		if w.unlinkedShadowPin == nil {
			w.unlinkedShadowPin = map[string]staging.PinGen{}
		}
		w.unlinkedShadowPin[path] = pin
	}
}

// unlinkedShadowPinFor returns the LIFECYCLE token that keeps the unlink
// snapshot's backing readable after a replacement retires it. Readings of an
// anonymous descriptor go through this token; the content generation is only
// for the generation-fenced cleanup.
func (w *Writeback) unlinkedShadowPinFor(path string) staging.PinGen {
	w.unlinkedMu.Lock()
	defer w.unlinkedMu.Unlock()
	return w.unlinkedShadowPin[path]
}

// unlinkedShadowServed reports whether a path has an unlink snapshot in the
// shadow (the read fallback for anonymous clean fds).
func (w *Writeback) unlinkedShadowServed(path string) bool {
	w.unlinkedMu.Lock()
	defer w.unlinkedMu.Unlock()
	_, ok := w.unlinkedShadow[path]
	return ok
}

// dropUnlinkedShadow releases a path's unlink snapshot once its last
// handle is gone.
func (w *Writeback) dropUnlinkedShadow(path string) {
	w.unlinkedMu.Lock()
	delete(w.unlinkedShadow, path)
	contentGen := w.unlinkedShadowGen[path]
	delete(w.unlinkedShadowGen, path)
	pin := w.unlinkedShadowPin[path]
	delete(w.unlinkedShadowPin, path)
	w.unlinkedMu.Unlock()
	if w.opts.Staging == nil {
		return
	}
	// The pin token and the content generation are DIFFERENT values:
	// Unpin takes the token, RemoveIfGeneration the content generation.
	if pin != 0 {
		w.opts.Staging.Shadow.Unpin(pin)
	}
	// Generation-fenced removal: when the path was re-created after the
	// unlink, its new staging replaced the snapshot's generation, and the
	// old object's cleanup must leave the new bytes for their own commit
	// (a plain Remove here rejected the replacement's upload as a stale
	// payload and terminally conflicted it). A zero content generation
	// means nothing was ever written (empty snapshot): leave the store
	// alone.
	if contentGen == 0 || (w.rolledBack.Load() && w.opts.Staging.Pending.HasPending(path)) {
		return
	}
	w.opts.Staging.Shadow.RemoveIfGeneration(path, contentGen)
}

func (w *Writeback) hasAnonymousHandleOtherBatch(path string, batch *unlinkSnapState) bool {
	if w == nil || path == "" {
		return false
	}
	w.regMu.Lock()
	handles := make([]*bufferingHandle, 0, len(w.liveByPath[path]))
	for h := range w.liveByPath[path] {
		handles = append(handles, h)
	}
	w.regMu.Unlock()
	for _, h := range handles {
		h.mu.Lock()
		other := h.path == path && !h.closed && h.unlinked && h.unlinkOwner != batch
		h.mu.Unlock()
		if other {
			return true
		}
	}
	return false
}

// rollbackUnlinkedShadow drops an unlinkedShadow entry installed by batch iff
// no concurrent operation has replaced its generation/pin or claimed another
// anonymous handle at path.
func (w *Writeback) rollbackUnlinkedShadow(path string, contentGen staging.ContentGen, pin staging.PinGen, batch *unlinkSnapState) {
	if w.hasAnonymousHandleOtherBatch(path, batch) {
		return
	}
	w.unlinkedMu.Lock()
	_, exists := w.unlinkedShadow[path]
	curGen := w.unlinkedShadowGen[path]
	curPin := w.unlinkedShadowPin[path]
	if !exists || curGen != contentGen || curPin != pin {
		w.unlinkedMu.Unlock()
		return
	}
	delete(w.unlinkedShadow, path)
	delete(w.unlinkedShadowGen, path)
	delete(w.unlinkedShadowPin, path)
	w.unlinkedMu.Unlock()
	if w.opts.Staging == nil || w.opts.Staging.Shadow == nil {
		return
	}
	if pin != 0 {
		w.opts.Staging.Shadow.Unpin(pin)
	}
	if contentGen == 0 || (w.opts.Staging.Pending != nil && w.opts.Staging.Pending.HasPending(path)) {
		return
	}
	w.opts.Staging.Shadow.RemoveIfGeneration(path, contentGen)
}

// unpinUnlinkedShadowPreserveActive rolls back an unlink snapshot pin recorded
// by MarkPathUnlinked when CancelPath fails, releasing only the pin and map
// entries without deleting the active shadow generation that replayable pending
// frames still reference.
func (w *Writeback) unpinUnlinkedShadowPreserveActive(path string) {
	w.unlinkedMu.Lock()
	delete(w.unlinkedShadow, path)
	delete(w.unlinkedShadowGen, path)
	pin := w.unlinkedShadowPin[path]
	delete(w.unlinkedShadowPin, path)
	w.unlinkedMu.Unlock()
	if w.opts.Staging != nil && pin != 0 {
		w.opts.Staging.Shadow.Unpin(pin)
	}
}

// DrainPending reports undrained write-side work after a drain (v1
// drainPendingHasUndrainedWork): conflicted queue entries, uploader-cached
// snapshots, and dirty open handles each fail the drain — syncfs(2) and
// `drive9 mount drain` must not report success over abandoned data.
func (w *Writeback) DrainPending() (string, int) {
	if w.queue != nil {
		if snap := w.queue.Snapshot(); snap.Conflicts > 0 {
			return "commit_queue_conflicts", snap.Conflicts
		}
	}
	if w.uploader != nil {
		if snap := w.uploader.Snapshot(); snap.Cached > 0 {
			if w.wbCache != nil {
				for _, m := range w.wbCache.ListPendingMetas() {
					safeLogPrintf("writeback: drain pending uploader_cached entry: path=%s kind=%v size=%d base_rev=%d gen=%d put_gen=%d has_mode=%v",
						m.Path, m.Kind, m.Size, m.BaseRev, m.Generation, m.PutGen(), m.HasMode)
				}
			}
			// Name the path: a stranded staged image is diagnosed from the drain
			// artifact, and a bare count sends the reader through the whole log.
			if snap.FirstPath != "" {
				return "uploader_cached " + snap.FirstPath, snap.Cached
			}
			return "uploader_cached", snap.Cached
		}
	}
	if n := w.DirtyHandleCount(); n > 0 {
		return "dirty_handles", n
	}
	// A pruned pair whose path no longer has an open handle (closed, or a fresh
	// process after a restart) is invisible to every counter above: the durable
	// marker is the only evidence that its bytes never landed.
	if w.wbCache != nil {
		if n := w.wbCache.ViewLossCount(); n > 0 {
			return "lost_staged_images", n
		}
	}
	if w.asyncNS != nil {
		if n := w.asyncNS.PendingCount(); n > 0 {
			return "async_namespace_pending", n
		}
		if n := w.asyncNS.FailedCount(); n > 0 {
			return "async_namespace_errors", n
		}
	}
	if w.rolledBack.Load() && w.opts.Staging != nil && w.opts.Staging.Pending != nil {
		if n := len(w.opts.Staging.Pending.ListUncommittedPaths()); n != 0 {
			return "fenced_pending_writes", n
		}
	}
	return "", 0
}

// preservedForRecovery reports whether the path's unlanded image is durably
// preserved as a conflict for manual recovery.
func (w *Writeback) preservedForRecovery(path string) bool {
	if w == nil || w.opts.Staging == nil || w.opts.Staging.Pending == nil {
		return false
	}
	meta, ok := w.opts.Staging.Pending.GetMeta(path)
	if !ok || meta == nil {
		return false
	}
	// A witness-only record (a shadowless transfer marker) preserves no local
	// payload, so it cannot excuse a failed flush.
	return meta.Kind == staging.PendingConflict && !meta.WitnessOnly
}

// markLinked is markUnlinked's rollback: a failed remote DELETE must not
// leave live writers anonymous, or their buffers would be discarded at the
// next commit boundary (the unmark pass).
func (w *Writeback) markLinked(p string, under bool) {
	prefix := strings.TrimSuffix(p, "/") + "/"
	w.unlinkClaimMu.Lock()
	defer w.unlinkClaimMu.Unlock()
	w.liveSet.Range(func(key, _ any) bool {
		h := key.(*bufferingHandle)
		h.mu.Lock()
		if h.path == p || (under && strings.HasPrefix(h.path, prefix)) {
			h.unlinked = false
			h.unlinkSnap = nil
			h.unlinkOwner = nil
			h.pendingRetarget = ""
		}
		h.mu.Unlock()
		return true
	})
}

func (w *Writeback) applyDeferredRetargets(handles []*bufferingHandle) {
	w.regMu.Lock()
	defer w.regMu.Unlock()
	for _, h := range handles {
		h.mu.Lock()
		next := h.pendingRetarget
		h.pendingRetarget = ""
		if h.closed || h.unlinked || next == "" || next == h.path {
			h.mu.Unlock()
			continue
		}
		slotOld := h.path
		h.path = next
		h.wakeStageNameWaitersLocked()
		w.liveSet.Store(h, &handleInfo{path: next, ino: h.ino})
		if rt, ok := h.inner.(interface{ RetargetTo(newPath string) }); ok {
			rt.RetargetTo(next)
		}
		h.mu.Unlock()
		if set := w.liveByPath[slotOld]; set != nil {
			delete(set, h)
			if len(set) == 0 {
				delete(w.liveByPath, slotOld)
			}
		}
		dstSet := w.liveByPath[next]
		if dstSet == nil {
			dstSet = make(map[*bufferingHandle]struct{})
			w.liveByPath[next] = dstSet
		}
		dstSet[h] = struct{}{}
		if w.live.CompareAndDelete(slotOld, h) {
			w.live.Store(next, h)
		}
	}
}

// retarget moves live handles onto the renamed path (renames fh.Path and
// retargets its streamer), including handles nested under a renamed
// directory, and re-keys the per-path writer index.
func (w *Writeback) retarget(oldPath, newPath string) {
	prefix := strings.TrimSuffix(oldPath, "/") + "/"
	// The WHOLE move — identity rewrite and slot migration — runs under
	// one regMu section (lock order regMu → handle mutex everywhere, so
	// the release-side survivor scan cannot invert against it). With the
	// identity update outside the registry lock, a concurrent untrack
	// snapshotting between the two steps missed the real slot and left
	// the new name pointing at a releasing handle.
	w.regMu.Lock()
	defer w.regMu.Unlock()
	w.liveSet.Range(func(key, _ any) bool {
		h := key.(*bufferingHandle)
		h.mu.Lock()
		basePath := h.path
		if h.unlinked && h.pendingRetarget != "" {
			basePath = h.pendingRetarget
		}
		next := ""
		var slotOld string
		switch {
		case basePath == oldPath:
			next = newPath
			slotOld = h.path
		case strings.HasPrefix(basePath, prefix):
			next = newPath + strings.TrimPrefix(basePath, oldPath)
			slotOld = h.path
		}
		if next != "" {
			if h.unlinked {
				// Anonymous descriptors no longer belong to the directory tree
				// and key their unlink snapshot/pin at their unlinked pathname.
				// Record next only while an in-flight unlink may still roll back.
				if h.unlinkOwner != nil {
					h.pendingRetarget = next
				}
				h.mu.Unlock()
				return true
			}
			h.path = next
			h.wakeStageNameWaitersLocked()
			// Refresh the registry snapshot under the same lock: the
			// lock-free sibling sweeps read identity from it.
			w.liveSet.Store(h, &handleInfo{path: next, ino: h.ino})
			// The wrapped read handle is path-bound too (core's SyncHandle
			// fetches by its own path): rebind it or the fd keeps reading
			// the doomed name — which a later replacement owns (#1029).
			if rt, ok := h.inner.(interface{ RetargetTo(newPath string) }); ok {
				rt.RetargetTo(next)
			}
		}
		h.mu.Unlock()
		if slotOld != "" {
			if set := w.liveByPath[slotOld]; set != nil {
				delete(set, h)
				if len(set) == 0 {
					delete(w.liveByPath, slotOld)
				}
			}
			dstSet := w.liveByPath[next]
			if dstSet == nil {
				dstSet = make(map[*bufferingHandle]struct{})
				w.liveByPath[next] = dstSet
			}
			dstSet[h] = struct{}{}
			// Compare-and-delete: a newer claim that took the slot is
			// never evicted by an older fd's rename.
			if w.live.CompareAndDelete(slotOld, h) {
				w.live.Store(next, h)
			}
		}
		return true
	})
}

// writebackHandleOf resolves the write plane's own handle from a chain
// handle, unwrapping decorators (the read cache wraps handles; bulkfile
// may sit between) — FD-named mutations must reach the descriptor's own
// buffer, not the newest handle at a possibly recycled path.
func writebackHandleOf(h fs.Handle) *bufferingHandle {
	for range 8 {
		if bh, ok := h.(*bufferingHandle); ok {
			return bh
		}
		u, ok := h.(interface{ UnwrapHandle() fs.Handle })
		if !ok {
			return nil
		}
		h = u.UnwrapHandle()
	}
	return nil
}

func modeOr644(mode uint32, hasMode bool) uint32 {
	if !hasMode {
		return 0o644
	}
	return mode
}

// RetargetPath rebinds open write-plane handles keyed at oldPath onto
// newPath — the facade's deferred-unlink survivor hook. FUSE OPEN carries
// only the nodeid, so a hardlinked inode's open may have keyed the handle
// at any of its names; a handle left on a name that is later unlinked and
// recreated would read the replacement object's write state through the
// read-your-writers overlay (#1029).
func (w *Writeback) RetargetPath(oldPath, newPath string) {
	w.retarget(oldPath, newPath)
}

// probeExisting resolves a path's existence through the chain — the
// namespace cache answers both "exists with rev" and "this mount deleted
// the name" locally, where a raw remote stat races backend replica lag
// (unlink/14's re-create after a just-committed DELETE sees the stale
// replica and answers EEXIST).
func (w *Writeback) probeExisting(ctx context.Context, next fs.Next, path string) (fs.Attr, error) {
	// v1 interrupt-safe mutations: the probe detaches from the FUSE cancel
	// channel (bounded by its own deadline). A kernel-interrupted create
	// must finish resolving the base it wraps — an aborted probe surfaces
	// EAGAIN to open(2), which nothing retries (#1034).
	base := context.WithoutCancel(ctx)
	probeCtx, cancel := context.WithTimeout(base, probeDeadline)
	if dl, ok := ctx.Deadline(); ok && dl.Before(time.Now().Add(probeDeadline)) {
		probeCtx, cancel = context.WithDeadline(base, dl)
	}
	defer cancel()
	res, err := next(probeCtx, &fs.Op{Kind: fs.OpGetAttr, Path: path})
	if err != nil {
		return fs.Attr{}, err
	}
	if res.Attr == nil {
		return fs.Attr{}, fs.ErrNotFound
	}
	return *res.Attr, nil
}

func (w *Writeback) probeRemoteAuthoritative(ctx context.Context, path string) (fs.Attr, error) {
	if w == nil || w.opts.Client == nil {
		return fs.Attr{}, fs.ErrNotFound
	}
	base := context.WithoutCancel(ctx)
	probeCtx, cancel := context.WithTimeout(base, probeDeadline)
	if dl, ok := ctx.Deadline(); ok && dl.Before(time.Now().Add(probeDeadline)) {
		probeCtx, cancel = context.WithDeadline(base, dl)
	}
	defer cancel()
	st, err := w.opts.Client.StatCtx(probeCtx, w.remotePath(path))
	if err != nil {
		if client.IsNotFound(err) {
			return fs.Attr{}, fs.ErrNotFound
		}
		return fs.Attr{}, err
	}
	attr := fs.Attr{
		Kind:       fs.KindFile,
		Size:       st.Size,
		Rev:        st.Revision,
		ResourceID: st.ResourceID,
		Mtime:      st.Mtime,
		Nlink:      st.Nlink,
		ExtentIno:  st.ExtentIno,
	}
	if st.IsDir {
		attr.Kind = fs.KindDir
		attr.Mode = 0o755
	} else {
		attr.Mode = 0o644
	}
	if st.HasMode {
		attr.Mode = st.Mode
	}
	return attr, nil
}

// openPendingWritable serves a writable re-open from the path's staged
// image before any remote probe. v1's loadWritableHandleFromWriteBackLocked
// did this; without it an append over a still-uploading close paid a 404
// HEAD and then waited for the previous commit (or forced UploadSync).
func (w *Writeback) openPendingWritable(op *fs.Op) (fs.Result, bool) {
	if w == nil || op == nil || !w.hasPendingLocalState(op.Path) {
		return fs.Result{}, false
	}
	flags := op.Flags
	if flags&uint32(syscall.O_TRUNC) != 0 || flags&uint32(syscall.O_EXCL) != 0 {
		return fs.Result{}, false
	}
	if flags&uint32(syscall.O_ACCMODE) == uint32(syscall.O_RDONLY) {
		// The read-only pending path below owns this shape.
		return fs.Result{}, false
	}
	if flags&uint32(syscall.O_APPEND) == 0 {
		// Only append re-opens take this fast path. A second O_RDWR open
		// owns the image's write side and must keep the existing
		// handoff/upload ordering (the P2 upload-ack gate depends on it).
		return fs.Result{}, false
	}
	// Serialize with the uploader's OnSuccess path: it removes the cache
	// entry, runs acknowledgeUploadedCreate over liveSet, and rebases the
	// pending create. Capturing the image before registering the handle
	// (the old order) let a completion slip in between and leave the
	// opener with isNew=true and no committed base revision.
	unlock := w.pathLocks.lock(op.Path)
	defer unlock()
	openEpoch := w.landedClearEpoch.Load()
	if !w.hasPendingLocalState(op.Path) {
		return fs.Result{}, false
	}
	meta, track := w.pendingMetaTrack(op.Path)
	if meta != nil && meta.Kind != staging.PendingNew && w.uploader != nil && w.uploader.InFlight(op.Path) {
		// A PendingOverwrite whose PUT may already have published its own
		// revision must not be opened from the pre-upload base. The
		// uploader flag is released only after OnSuccess has advanced the
		// cache entry and live handles.
		return fs.Result{}, false
	}
	size := int64(0)
	if meta != nil {
		size = meta.Size
	}
	image := w.capturePendingImage(op.Path)
	if image == nil && meta != nil && meta.Kind == staging.PendingNew && meta.Size == 0 {
		// A zero-byte create is a complete base. capturePendingImage
		// rejects size<=0, but an empty append image must still stay on
		// this fast path (touch; echo x >> file before the create lands).
		image = []byte{}
	}
	shadowGen := w.pinPendingShadow(op.Path)
	ledgerOwned := w.opts.Staging != nil && w.opts.Staging.Pending.HasPending(op.Path)
	if image == nil {
		// A pending OVERWRITE can still preload from the write-back cache
		// in ensureBuffer. A ledger-owned path must not: the pair under
		// the ledger entry may be a superseded image, and a recovered
		// spill larger than the materialization cap has no safe base here.
		// A pending NEW image or queue-track shadow without a materialized
		// copy is likewise rejected — do not turn a partial write into a
		// replacement.
		if ledgerOwned || meta == nil || meta.Kind == staging.PendingNew || w.wbCache == nil {
			if shadowGen != 0 && w.opts.Staging != nil {
				w.opts.Staging.Shadow.Unpin(shadowGen)
			}
			return fs.Result{}, false
		}
		if _, ok := w.wbCache.Get(op.Path); !ok {
			if shadowGen != 0 && w.opts.Staging != nil {
				w.opts.Staging.Shadow.Unpin(shadowGen)
			}
			return fs.Result{}, false
		}
	}
	attr, ok := w.pendingAttr(op.Path)
	if !ok {
		attr = fs.Attr{Kind: fs.KindFile, Mode: 0o644, Size: size}
	}
	h := &bufferingHandle{w: w, path: op.Path, flags: flags,
		objGen:   w.activeObjGenAtPath(op.Path),
		baseSize: size, forceSync: hasSyncOpenFlag(flags),
		pendingImage: image, pendingShadowGen: shadowGen}
	if meta != nil {
		h.bindPendingImage(meta, track)
		h.isNew = meta.Kind == staging.PendingNew
		if meta.HasMode {
			h.pendingMode, h.hasPendingMode = meta.Mode, true
		}
	}
	if pb, ok := w.pendingBaseRevOf(op.Path); ok {
		h.baseRev = pb
	}
	if h.isNew && h.baseRev == 0 {
		h.landedEpoch = openEpoch
	} else if openEpoch == 1 {
		h.landedEpoch = 1
	}
	w.track(h)
	attrCopy := attr
	return fs.Result{Attr: &attrCopy, Handle: h}, true
}

// hasPendingLocalState reports whether a not-yet-landed image owns the path
// on either staging track.
func (w *Writeback) hasPendingLocalState(path string) bool {
	if w.queue != nil && w.queue.HasPath(path) {
		return true
	}
	if w.wbCache != nil {
		if _, ok := w.wbCache.GetMeta(path); ok {
			return true
		}
	}
	return w.opts.Staging != nil && w.opts.Staging.Pending.HasPending(path)
}

// hasLiveUnlandedCreate reports whether any open, non-unlinked handle at path
// is an unlanded local creation (isNew && !landed).
func (w *Writeback) hasLiveUnlandedCreate(path string) bool {
	if w == nil {
		return false
	}
	w.regMu.Lock()
	handles := make([]*bufferingHandle, 0, len(w.liveByPath[path]))
	for h := range w.liveByPath[path] {
		handles = append(handles, h)
	}
	w.regMu.Unlock()
	for _, h := range handles {
		h.mu.Lock()
		match := h.path == path && h.isNew && !h.landed && !h.unlinked && !h.closed && !h.conflictRejected
		h.mu.Unlock()
		if match {
			return true
		}
	}
	return false
}

// dirtyLiveWriterAtPath returns the newest dirty live handle at path (excluding
// skip), or nil when no live handle holds dirty buffered writes.
func (w *Writeback) dirtyLiveWriterAtPath(path string, skip *bufferingHandle) *bufferingHandle {
	if w == nil {
		return nil
	}
	w.regMu.Lock()
	handles := make([]*bufferingHandle, 0, len(w.liveByPath[path]))
	for h := range w.liveByPath[path] {
		if h != skip {
			handles = append(handles, h)
		}
	}
	w.regMu.Unlock()
	var best *bufferingHandle
	var bestSeq uint64
	for _, h := range handles {
		h.mu.Lock()
		ok := h.path == path && h.dirty && h.buf != nil && !h.unlinked && !h.closed
		seq := h.mutSeq
		h.mu.Unlock()
		if ok && (best == nil || seq >= bestSeq) {
			best = h
			bestSeq = seq
		}
	}
	return best
}

// snapshotDirtySiblingBytes copies the newest dirty sibling buffer at path when
// it can be materialized in memory, enumerating w.liveSet lock-free and using
// non-blocking TryLock so callers holding h.mu (or admitFtruncate holding all
// sibling mutexes) never acquire regMu or invert lock order.
func (w *Writeback) snapshotDirtySiblingBytes(path string, skip *bufferingHandle) ([]byte, bool) {
	if w == nil || path == "" {
		return nil, false
	}
	var best []byte
	var bestSeq uint64
	found := false
	w.liveSet.Range(func(key, val any) bool {
		sib, ok := key.(*bufferingHandle)
		if !ok || sib == skip {
			return true
		}
		if info, iok := val.(*handleInfo); iok && info != nil && info.path != path {
			return true
		}
		if !sib.mu.TryLock() {
			return true
		}
		if sib.path == path && sib.dirty && sib.buf != nil && !sib.unlinked && !sib.closed {
			sibSize := sib.buf.Size()
			if sib.buf.CanMaterializeFull() {
				if !found || sib.mutSeq >= bestSeq {
					best = append([]byte(nil), sib.buf.Bytes()...)
					bestSeq = sib.mutSeq
					found = true
				}
			} else if sibSize >= 0 && sibSize <= pendingServeMaterializeBytes {
				if !found || sib.mutSeq >= bestSeq {
					out := make([]byte, sibSize)
					if _, err := readWriteBufferRangePreservingEviction(sib.buf, 0, out); err == nil {
						best = out
						bestSeq = sib.mutSeq
						found = true
					}
				}
			}
		}
		sib.mu.Unlock()
		return true
	})
	return best, found
}

// readRemoteRangeFallback reads [off, off+len(dest)) directly from the remote
// client when a locally opened handle (inner == nil) outlives the async
// landing of its creation.
func (w *Writeback) readRemoteRangeFallback(ctx context.Context, path string, off int64, dest []byte) (int, bool, error) {
	if w == nil || w.opts.Client == nil || off < 0 {
		return 0, false, nil
	}
	if len(dest) == 0 {
		return 0, true, nil
	}
	w.notifyTestGate("read:remoteFallback")
	rp := w.remotePath(path)
	rc, err := w.opts.Client.ReadStreamRange(ctx, rp, off, int64(len(dest)))
	if err != nil {
		if client.IsNotFound(err) {
			return 0, false, nil
		}
		return 0, false, mapErr(err)
	}
	defer func() { _ = rc.Close() }()
	total := 0
	for total < len(dest) {
		n, rerr := rc.Read(dest[total:])
		if n > 0 {
			total += n
		}
		if rerr == io.EOF {
			return total, true, nil
		}
		if rerr != nil {
			return total, false, mapErr(rerr)
		}
	}
	return total, true, nil
}

// openLiveUnlandedHandle serves an open(2) (without O_CREAT) of a path that is
// still owned by a live unlanded creation handle (isNew && !landed) whose
// newest state has not yet been flushed to staging (or under policies without
// async staging, where the creation has not closed yet). Under PolicyWriteBack
// it materializes the active handle's current image into local pending staging
// first, then serves O_RDONLY, O_WRONLY, and O_RDWR (including O_TRUNC and
// O_APPEND) purely locally without remote 404s or synchronous uploads.
func (w *Writeback) openLiveUnlandedHandle(ctx context.Context, op *fs.Op) (fs.Result, bool, error) {
	if w == nil || op == nil || w.rolledBack.Load() {
		return fs.Result{}, false, nil
	}
	flags := op.Flags
	isReadOnly := flags&uint32(syscall.O_ACCMODE) == uint32(syscall.O_RDONLY) &&
		flags&uint32(syscall.O_TRUNC) == 0
	trunc := flags&uint32(syscall.O_TRUNC) != 0

	var (
		src       *bufferingHandle
		srcDirty  bool
		unlock    func()
		size      int64
		mode      uint32
		hasMode   bool
		srcObjGen uint64
		openEpoch uint64
	)
	for attempt := 0; ; attempt++ {
		w.regMu.Lock()
		candidates := make([]*bufferingHandle, 0, len(w.liveByPath[op.Path]))
		for h := range w.liveByPath[op.Path] {
			candidates = append(candidates, h)
		}
		w.regMu.Unlock()
		if len(candidates) == 0 {
			return fs.Result{}, false, nil
		}

		src = nil
		srcDirty = false
		var srcSeq uint64
		hasPendingBefore := w.hasPendingLocalState(op.Path)
		for _, cand := range candidates {
			cand.mu.Lock()
			eligible := cand.path == op.Path && cand.isNew && !cand.landed && !cand.unlinked && !cand.closed && !cand.conflictRejected
			dirty := cand.dirty && cand.buf != nil
			seq := cand.mutSeq
			stagedClean := cand.stagedToCache && !dirty && hasPendingBefore
			cand.mu.Unlock()
			if !eligible || stagedClean {
				continue
			}
			if src == nil || (dirty && !srcDirty) || (dirty == srcDirty && seq >= srcSeq) {
				src = cand
				srcDirty = dirty
				srcSeq = seq
			}
		}
		if src == nil {
			return fs.Result{}, false, nil
		}

		// Under PolicyWriteBack, materialize the active handle's current local
		// state into the writeback pending layer without triggering a remote upload.
		if w.opts.Policy == PolicyWriteBack && !trunc {
			if srcDirty {
				if ferr := src.flushLocalForReopen(ctx); ferr != nil {
					return fs.Result{}, false, ferr
				}
			} else if w.wbCache != nil {
				snap, serr := src.stageToWriteCache(ctx, stageFullDurable)
				if serr != nil && !errors.Is(serr, errWriteCacheBypass) {
					return fs.Result{}, false, serr
				}
				if snap != nil {
					src.mu.Lock()
					if src.path == op.Path && !src.unlinked && !src.closed {
						src.stagedToCache = true
					}
					src.mu.Unlock()
				}
			}
		}

		unlock = w.pathLocks.lock(op.Path)
		openEpoch = w.landedClearEpoch.Load()
		w.regMu.Lock()
		_, stillRegistered := w.liveByPath[op.Path][src]
		w.regMu.Unlock()
		src.mu.Lock()
		if !stillRegistered || src.path != op.Path || src.unlinked || src.closed {
			src.mu.Unlock()
			unlock()
			if attempt == 0 {
				continue
			}
			return fs.Result{}, false, nil
		}
		if src.landed || !src.isNew || src.conflictRejected {
			// Landed concurrently (or create rejected on conflict); let the
			// normal open path serve the committed/remote file.
			src.mu.Unlock()
			unlock()
			return fs.Result{}, false, nil
		}
		size = src.baseSize
		if src.buf != nil {
			size = src.buf.Size()
		}
		mode, hasMode = src.pendingMode, src.hasPendingMode && !src.useStagedModeLocked()
		srcObjGen = src.objGen
		if srcObjGen == 0 {
			srcObjGen = w.nextObjGen.Add(1)
			src.objGen = srcObjGen
		}
		src.mu.Unlock()
		break
	}

	attr, ok := w.pendingAttr(op.Path)
	if !ok {
		m := mode
		if !hasMode {
			m = 0o644
		}
		attr = fs.Attr{Kind: fs.KindFile, Mode: m, Size: size}
	} else if srcDirty && size != attr.Size {
		attr.Size = size
	}
	if trunc {
		attr.Size = 0
	}

	h := &bufferingHandle{
		w:                w,
		path:             op.Path,
		flags:            flags,
		isNew:            !isReadOnly,
		reopenedNoCreat:  true,
		objGen:           srcObjGen,
		baseSize:         attr.Size,
		baseRev:          0,
		trunc:            trunc,
		forceSync:        hasSyncOpenFlag(flags),
		pendingShadowGen: w.pinPendingShadow(op.Path),
	}
	if hasMode {
		h.pendingMode, h.hasPendingMode = mode, true
	}
	if meta, track := w.pendingMetaTrack(op.Path); meta != nil {
		h.bindPendingImage(meta, track)
		if !h.hasPendingMode && meta.HasMode {
			h.pendingMode, h.hasPendingMode = meta.Mode, true
		}
	}
	if pb, ok := w.pendingBaseRevOf(op.Path); ok && pb > 0 {
		h.baseRev = pb
		h.isNew = false
	}
	if h.isNew && h.baseRev == 0 {
		h.landedEpoch = openEpoch
	} else if openEpoch == 1 {
		h.landedEpoch = 1
	}
	w.track(h)
	unlock()

	if trunc {
		// Serialize with co-open sibling Write + propagation by object identity
		// (h.objGen) so only handles belonging to the truncated object discard
		// pre-truncate bytes — even if a concurrent rename moves h/src and a
		// new file replaces op.Path before coOpenLocks is acquired.
		coUnlock := w.coOpenLocks.lock(objLockKey(h.objGen))
		w.notifyTestGate("openTrunc:coOpenLocked")
		if err := h.ensureBuffer(ctx); err != nil {
			coUnlock()
			_ = h.Release(ctx)
			return fs.Result{}, false, err
		}
		h.mu.Lock()
		h.dirty = true
		h.visTrunc = true
		h.wgen++
		h.mutSeq = w.nextMutSeq()
		h.mu.Unlock()
		w.rebaseSiblingsOnOpenTrunc(h.objGen, h)
		coUnlock()
		if w.opts.Policy == PolicyWriteBack && w.wbCache != nil {
			if _, serr := h.stageToWriteCache(ctx, stageFullDurable); serr == nil {
				h.mu.Lock()
				if !h.unlinked && !h.closed {
					h.stagedToCache = true
				}
				h.mu.Unlock()
			}
		}
	}
	attrCopy := attr
	return fs.Result{Attr: &attrCopy, Handle: h}, true, nil
}

// flushLocalForReopen stages a dirty unlanded handle into the local writeback
// cache or local staging ledger under flushMu without ever falling back to a
// synchronous remote upload (commitInline) during open(2).
func (h *bufferingHandle) flushLocalForReopen(ctx context.Context) error {
	h.w.notifyTestGate("flush:flushMu")
	h.flushMu.Lock()
	defer h.flushMu.Unlock()

	h.mu.Lock()
	dirty, unlinked, closed := h.dirty, h.unlinked, h.closed
	h.mu.Unlock()
	if !dirty || unlinked || closed {
		return nil
	}
	if h.w.wbCache != nil {
		snap, err := h.stageToWriteCache(ctx, stageV1Ladder)
		if err == nil {
			if snap != nil {
				h.mu.Lock()
				if !h.unlinked && !h.closed {
					h.stagedToCache = true
				}
				h.mu.Unlock()
			}
			return nil
		}
		if !errors.Is(err, errWriteCacheBypass) {
			return err
		}
	}
	if h.w.queue != nil && h.w.opts.Staging != nil {
		return h.stageAndEnqueue(ctx)
	}
	// No local staging ledger is configured and the buffer bypassed wbCache
	// (e.g. >= commitInlineStreamThreshold or wbCacheMaxBytes): keep the bytes
	// in memory on h rather than blocking open(2) on a remote PUT.
	return nil
}

// hasPendingNewState reports whether a staged PendingNew creation (not a
// PendingOverwrite or PendingConflict marker) currently owns path.
func (w *Writeback) hasPendingNewState(path string) bool {
	if w == nil || path == "" {
		return false
	}
	meta, ok := w.pendingMeta(path)
	return ok && meta != nil && meta.Kind == staging.PendingNew
}

// hasDirtySiblingTry performs a non-blocking check (safe while another handle's
// mutex is held, without acquiring regMu) for whether any sibling handle at
// path currently holds a dirty buffer.
func (w *Writeback) hasDirtySiblingTry(path string, exclude *bufferingHandle) bool {
	if w == nil || path == "" {
		return false
	}
	foundDirty := false
	w.liveSet.Range(func(key, val any) bool {
		sib, ok := key.(*bufferingHandle)
		if !ok || sib == exclude {
			return true
		}
		if info, iok := val.(*handleInfo); iok && info != nil && info.path != path {
			return true
		}
		if !sib.mu.TryLock() {
			foundDirty = true
			return false
		}
		dirty := sib.path == path && !sib.unlinked && !sib.closed && sib.dirty && sib.buf != nil
		sib.mu.Unlock()
		if dirty {
			foundDirty = true
			return false
		}
		return true
	})
	return foundDirty
}

// clearLinkedReaderPendingImages drops open-time pendingImage captures on
// linked (non-unlinked) read-only descriptors at path once a landing succeeds
// so subsequent reads serve the newly landed content instead of a stale capture.
func (w *Writeback) clearLinkedReaderPendingImages(path string) {
	if w == nil || path == "" {
		return
	}
	w.regMu.Lock()
	handles := make([]*bufferingHandle, 0, len(w.liveByPath[path]))
	for h := range w.liveByPath[path] {
		handles = append(handles, h)
	}
	w.regMu.Unlock()
	for _, h := range handles {
		h.mu.Lock()
		if h.path == path && !h.unlinked && h.flags&uint32(syscall.O_ACCMODE) == uint32(syscall.O_RDONLY) {
			h.pendingImage = nil
		}
		h.mu.Unlock()
	}
}

func objLockKey(objGen uint64) string {
	return strconv.FormatUint(objGen, 10)
}

func (w *Writeback) activeObjGenAtPath(path string) uint64 {
	if w == nil || path == "" {
		return 0
	}
	w.regMu.Lock()
	handles := make([]*bufferingHandle, 0, len(w.liveByPath[path]))
	for h := range w.liveByPath[path] {
		handles = append(handles, h)
	}
	w.regMu.Unlock()
	for _, h := range handles {
		h.mu.Lock()
		ok := h.path == path && !h.unlinked && !h.closed && h.objGen != 0
		gen := h.objGen
		h.mu.Unlock()
		if ok {
			return gen
		}
	}
	return 0
}

func (w *Writeback) recordObjLandedSeq(objGen, seq uint64) {
	if w == nil || objGen == 0 || seq == 0 {
		return
	}
	w.objLandedMu.Lock()
	if seq > w.objLandedSeq[objGen] {
		w.objLandedSeq[objGen] = seq
	}
	w.objLandedMu.Unlock()
}

func (w *Writeback) objLandedMutSeq(objGen uint64) uint64 {
	if w == nil || objGen == 0 {
		return 0
	}
	w.objLandedMu.Lock()
	seq := w.objLandedSeq[objGen]
	w.objLandedMu.Unlock()
	return seq
}

type stagedModeSnapshot struct {
	mode          uint32
	hasMode       bool
	fromMeta      bool   // Put inherited a mode from the previous image
	modeSatisfied bool   // Previous rebased image already applied its creation mode
	seq           uint64 // pending chmod sequence or cutoff before reading metadata
}

func (h *bufferingHandle) stageModeLocked() stagedModeSnapshot {
	if !h.useStagedModeLocked() {
		// Without a shared image, only this handle's pending chmod can
		// supersede a sibling's. modeSeq outlives the pending mode.
		if !h.hasPendingMode {
			return stagedModeSnapshot{}
		}
		return stagedModeSnapshot{mode: h.pendingMode, hasMode: true, seq: h.modeSeq}
	}
	prev := h.modeImage
	// setHandleMode edits the image before advancing the epoch. Take the
	// cutoff first so bindStagedImage catches any chmod the read misses.
	seq := h.w.mutEpoch.Load()
	var meta *staging.WriteBackMeta
	switch prev.source {
	case pendingGenQueue:
		meta, _ = h.w.opts.Staging.Pending.GetMeta(h.path)
	case pendingGenCache:
		meta, _ = h.w.wbCache.GetMeta(h.path)
	}
	if meta == nil || meta.ImageGen() != prev.gen || meta.Kind == staging.PendingConflict || meta.LayerClean || !meta.HasMode {
		// The image may have landed with a newer sibling chmod before
		// its acknowledgement. Our applied copy cannot authorize a replay.
		if h.hasPendingMode {
			h.clearPendingModeLocked()
		}
		satisfied := meta != nil && meta.ImageGen() == prev.gen && !meta.HasMode && meta.ReservedOverwriteResource() != ""
		return stagedModeSnapshot{modeSatisfied: satisfied, seq: seq}
	}
	if h.hasPendingMode {
		// A sibling may have superseded our applied mode. Keep retries in sync.
		h.pendingMode = meta.Mode
	}
	return stagedModeSnapshot{mode: meta.Mode, hasMode: true, fromMeta: true, seq: seq}
}

// Capture co-open handles before the mode snapshot. Even a sibling that
// closes during Put can have acknowledged a chmod on the unlanded file.
func (h *bufferingHandle) stageSiblings(path string, source pendingGenSource) map[*bufferingHandle]struct{} {
	h.mu.Lock()
	obj := h.objGen
	shareCache := source == pendingGenCache && obj != 0 && !h.appendParticipant()
	h.mu.Unlock()

	siblings := make(map[*bufferingHandle]struct{})
	h.addStageSiblings(siblings, path, obj, shareCache)
	return siblings
}

func (h *bufferingHandle) addStageSiblings(siblings map[*bufferingHandle]struct{}, path string, obj uint64, shareCache bool) {
	w := h.w
	w.regMu.Lock()
	maps.Copy(siblings, w.liveByPath[path])
	// Content ancestry also spans co-open handles at hardlink aliases.
	if shareCache {
		maps.Copy(siblings, w.liveByObj[obj])
	}
	w.regMu.Unlock()
	delete(siblings, h)
}

// bindStagedImage runs under the staging path lock. Keep new chmods out
// through the handoff. An earlier setHandleMode holds its own mu through
// the edit, so the scan needs neither nested handle locks nor chmodInFlight.
func (h *bufferingHandle) bindStagedImage(path string, id stagedImageID, snap stagedModeSnapshot, siblings map[*bufferingHandle]struct{}) error {
	w := h.w
	w.notifyTestGate("stage:beforeBind")
	done := make(chan struct{})
	w.modeBindings.Store(path, done)
	defer close(done)
	defer w.modeBindings.Delete(path)

	h.mu.Lock()
	obj, resource, prev := h.objGen, h.resourceID, h.modeImage
	var hModeSeq uint64
	if h.hasPendingMode {
		hModeSeq = h.modeSeq
	}
	shareCache := id.source == pendingGenCache && obj != 0 && !h.appendParticipant()
	h.mu.Unlock()
	// A reader may have opened the new image during Put.
	h.addStageSiblings(siblings, path, obj, shareCache)

	var matched []*bufferingHandle
	var seq uint64
	var mode uint32
	var applied stagedImageID
	var hasWinner, byInode bool
	for sib := range siblings {
		sib.mu.Lock()
		if sib.path == path && !sib.unlinked && sib.sameModeObjectLocked(obj, resource, prev, id) {
			matched = append(matched, sib)
			// A retired image may already have published its applied modes.
			// If Put inherited no mode, also carry an unstaged chmod or
			// retry even when it predates the metadata read.
			unstaged := !snap.fromMeta && sib.modeAppliedImage.gen == 0 && sib.modeSeq > hModeSeq
			if sib.hasPendingMode && (sib.modeSeq > snap.seq || unstaged) && sib.modeSeq > seq {
				hasWinner = true
				seq, mode = sib.modeSeq, sib.pendingMode
				applied, byInode = sib.modeAppliedImage, sib.pendingModeByInode
			}
		}
		if shareCache && !sib.unlinked && !sib.closed && sib.objGen == obj && !sib.appendParticipant() {
			sib.cacheAncestorGens = mergeCacheAncestorGens(sib.cacheAncestorGens, id.gen)
		}
		sib.mu.Unlock()
	}

	retryMode := false
	h.mu.Lock()
	h.modeImage = id
	adopted := false
	if hasWinner && (!h.hasPendingMode || seq > h.modeSeq) {
		// Keep the winner on the writer too, including across failed stages.
		h.deferModeLocked(mode, byInode)
		h.modeSeq, h.modeAppliedImage = seq, applied
		adopted = true
	}
	needUpdate := adopted || h.modeSeq > snap.seq
	if h.hasPendingMode && needUpdate && h.modeAppliedImage != id {
		updated, err := w.updateModeIfImage(path, id, h.pendingMode)
		if err != nil {
			h.mu.Unlock()
			return err
		}
		if !updated {
			if id.source != pendingGenCache || w.wbCache.HasMeta(path) {
				h.mu.Unlock()
				return syscall.EAGAIN
			}
			// The uploader retires the pair before taking pathLocks to
			// acknowledge the landing. Retry only the chmod on clean close.
			h.retryMode, retryMode = true, true
		}
	}
	if !retryMode && h.hasPendingMode {
		h.modeAppliedImage, h.retryMode = id, false
	}
	h.mu.Unlock()

	// Only after success does the image (or the writer's retry) own the
	// winner. Retire every sibling copy, including inherited create modes
	// and older chmods, so a later write reads the image's current mode.
	for _, sib := range matched {
		sib.mu.Lock()
		sib.modeImage = id
		sib.clearPendingModeLocked()
		sib.mu.Unlock()
	}
	return nil
}

func (w *Writeback) acknowledgeObjGenLanding(objGen uint64, rev int64, seq uint64, resourceID string) {
	if w == nil || objGen == 0 {
		return
	}
	w.recordObjLandedSeq(objGen, seq)
	w.regMu.Lock()
	siblings := make([]*bufferingHandle, 0, len(w.liveByObj[objGen]))
	for h := range w.liveByObj[objGen] {
		siblings = append(siblings, h)
	}
	w.regMu.Unlock()
	for _, sib := range siblings {
		sib.mu.Lock()
		if !sib.unlinked && !sib.closed && !sib.appendParticipant() {
			sib.landed = true
			sib.isNew = false
			if resourceID != "" && sib.resourceID == "" {
				sib.resourceID = resourceID
			}
			if rev > sib.baseRev {
				sib.baseRev = rev
			}
			if seq >= sib.mutSeq {
				sib.recordLandedGenLocked(sib.wgen)
			}
		}
		sib.mu.Unlock()
	}
}

func readWriteBufferRangePreservingEviction(buf *writebuffer.WriteBuffer, off int64, dst []byte) (int, error) {
	return buf.CopyRange(off, dst)
}

func (h *bufferingHandle) takeSnapshotFileLocked() (*os.File, int64) {
	f, q := h.snapshotFile, h.snapshotQuotaBytes
	h.snapshotFile = nil
	h.snapshotQuotaBytes = 0
	return f, q
}

func (h *bufferingHandle) discardBufferTakeSnapshotLocked() (*os.File, int64) {
	writebuffer.Discard(&h.buf)
	return h.takeSnapshotFileLocked()
}

func (h *bufferingHandle) releaseSnapshotFile(f *os.File, quota int64) {
	if f != nil {
		_ = f.Close()
	}
	if quota > 0 && h != nil && h.w != nil && h.w.opts.Staging != nil && h.w.opts.Staging.Shadow != nil {
		h.w.opts.Staging.Shadow.ReleaseTempBytes(quota)
	}
}

func readFromSiblingHandle(ctx context.Context, sib *bufferingHandle, off int64, dst []byte) (int, bool, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return 0, false, err
		}
	}
	sib.mu.Lock()
	defer sib.mu.Unlock()
	if sib.closed || sib.buf == nil {
		return 0, false, nil
	}
	total := sib.buf.Size()
	if off < 0 || off >= total {
		return 0, true, nil
	}
	want := int64(len(dst))
	if off+want > total {
		want = total - off
	}
	n, err := readWriteBufferRangePreservingEviction(sib.buf, off, dst[:want])
	if err != nil {
		return 0, false, err
	}
	return n, true, nil
}

func (w *Writeback) newestBufferedSiblingByObj(objGen uint64, skip *bufferingHandle) (*bufferingHandle, int64) {
	if w == nil || objGen == 0 {
		return nil, 0
	}
	w.regMu.Lock()
	handles := make([]*bufferingHandle, 0, len(w.liveByObj[objGen]))
	for h := range w.liveByObj[objGen] {
		if h != skip {
			handles = append(handles, h)
		}
	}
	w.regMu.Unlock()
	var best *bufferingHandle
	var bestSeq uint64
	var bestSize int64
	for _, sib := range handles {
		sib.mu.Lock()
		if !sib.closed && sib.buf != nil && (sib.dirty || sib.isNew) {
			if best == nil || sib.mutSeq >= bestSeq {
				best = sib
				bestSeq = sib.mutSeq
				bestSize = sib.buf.Size()
			}
		}
		sib.mu.Unlock()
	}
	return best, bestSize
}

func (w *Writeback) readDirtySiblingByObj(ctx context.Context, objGen uint64, skip *bufferingHandle, off int64, dest []byte) (int, bool, error) {
	if w == nil || objGen == 0 {
		return 0, false, nil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return 0, false, err
		}
	}
	w.regMu.Lock()
	handles := make([]*bufferingHandle, 0, len(w.liveByObj[objGen]))
	for h := range w.liveByObj[objGen] {
		if h != skip {
			handles = append(handles, h)
		}
	}
	w.regMu.Unlock()
	var best *bufferingHandle
	var bestSeq uint64
	for _, sib := range handles {
		sib.mu.Lock()
		if !sib.closed && sib.dirty && sib.buf != nil {
			if best == nil || sib.mutSeq >= bestSeq {
				best = sib
				bestSeq = sib.mutSeq
			}
		}
		sib.mu.Unlock()
	}
	if best == nil {
		return 0, false, nil
	}
	return readFromSiblingHandle(ctx, best, off, dest)
}

func (h *bufferingHandle) seedFromDirtySiblingForObj(ctx context.Context, objGen uint64) error {
	if h.w == nil || objGen == 0 {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	h.w.regMu.Lock()
	handles := make([]*bufferingHandle, 0, len(h.w.liveByObj[objGen]))
	for sib := range h.w.liveByObj[objGen] {
		if sib != h {
			handles = append(handles, sib)
		}
	}
	h.w.regMu.Unlock()

	var best *bufferingHandle
	var bestSeq uint64
	var bestSize int64
	for _, sib := range handles {
		sib.mu.Lock()
		if !sib.unlinked && !sib.closed && sib.dirty && sib.buf != nil {
			if best == nil || sib.mutSeq >= bestSeq {
				best = sib
				bestSeq = sib.mutSeq
				bestSize = sib.buf.Size()
			}
		}
		sib.mu.Unlock()
	}
	if best == nil {
		return nil
	}

	if bestSize <= pendingServeMaterializeBytes {
		best.mu.Lock()
		if best.unlinked || best.closed || !best.dirty || best.buf == nil {
			best.mu.Unlock()
			return nil
		}
		curSize := best.buf.Size()
		var img []byte
		if curSize > 0 {
			img = make([]byte, curSize)
			if _, err := readWriteBufferRangePreservingEviction(best.buf, 0, img); err != nil {
				best.mu.Unlock()
				return err
			}
		} else {
			img = []byte{}
		}
		best.mu.Unlock()

		h.mu.Lock()
		defer h.mu.Unlock()
		if h.buf == nil && !h.trunc && !h.unlinked && !h.appendParticipant() {
			return h.seedBufferFromBytesLocked(img)
		}
		return nil
	}

	// Oversize sibling buffer (> pendingServeMaterializeBytes, e.g. spilled to
	// liveSpillFile): snapshot best's image into an unlinked temp file rooted
	// in Shadow.Dir() (when staging is configured) and charge its written bytes
	// against ShadowStore's write-back quota so multi-GiB co-open snapshots
	// stay on the configured cache filesystem and respect writeCacheMaxBytes.
	var shadow *staging.ShadowStore
	spillDir := ""
	if h.w.opts.Staging != nil && h.w.opts.Staging.Shadow != nil {
		shadow = h.w.opts.Staging.Shadow
		spillDir = shadow.Dir()
	}
	tmp, err := os.CreateTemp(spillDir, "drive9-sib-*")
	if err != nil {
		return err
	}
	_ = os.Remove(tmp.Name())
	var reservedQuota int64
	abortSnapshot := func(retErr error) error {
		h.releaseSnapshotFile(tmp, reservedQuota)
		return retErr
	}
	chunkBuf := make([]byte, 8<<20)
	var copied int64
	for copied < bestSize {
		if err := ctx.Err(); err != nil {
			return abortSnapshot(err)
		}
		want := int64(len(chunkBuf))
		if copied+want > bestSize {
			want = bestSize - copied
		}
		n, ok, rerr := readFromSiblingHandle(ctx, best, copied, chunkBuf[:want])
		if rerr != nil {
			return abortSnapshot(rerr)
		}
		if !ok || int64(n) != want {
			return abortSnapshot(fmt.Errorf("co-open sibling snapshot at %d of %s unavailable", copied, h.path))
		}
		if shadow != nil {
			if qerr := shadow.ReserveTempBytes(int64(n)); qerr != nil {
				if errors.Is(qerr, syscall.ENOSPC) && h.w.waitForShadowQuota(ctx, int64(n)) {
					qerr = shadow.ReserveTempBytes(int64(n))
				}
				if qerr != nil {
					return abortSnapshot(qerr)
				}
			}
			reservedQuota += int64(n)
		}
		if _, werr := tmp.WriteAt(chunkBuf[:n], copied); werr != nil {
			return abortSnapshot(werr)
		}
		copied += int64(n)
	}

	h.mu.Lock()
	if h.buf != nil || h.trunc || h.unlinked || h.appendParticipant() {
		h.mu.Unlock()
		h.releaseSnapshotFile(tmp, reservedQuota)
		return nil
	}
	oldSF, oldSQ := h.takeSnapshotFileLocked()
	h.snapshotFile = tmp
	h.snapshotQuotaBytes = reservedQuota
	buf := writebuffer.NewWriteBuffer(h.path, bufferedMaxTotal, 0)
	buf.SetMemoryBudget(h.w.budget)
	partSize := buf.PartSize()
	lazySize := bestSize
	buf.SeedRemote(lazySize)
	buf.LoadPart = func(partNum int) ([]byte, error) {
		start := int64(partNum-1) * partSize
		end := start + partSize
		if end > lazySize {
			end = lazySize
		}
		if end <= start {
			return nil, nil
		}
		part := make([]byte, end-start)
		n, rerr := tmp.ReadAt(part, start)
		if (rerr != nil && !errors.Is(rerr, io.EOF)) || int64(n) != end-start {
			if rerr != nil {
				return nil, rerr
			}
			return nil, io.ErrUnexpectedEOF
		}
		return part, nil
	}
	h.buf = buf
	h.baseLoaded = true
	h.mu.Unlock()
	h.releaseSnapshotFile(oldSF, oldSQ)
	return nil
}

func (h *bufferingHandle) flushDelegatedDirtySiblings(ctx context.Context, syncBarrier bool) error {
	h.mu.Lock()
	delegated := h.delegatedDirty
	objGen := h.objGen
	unlinked := h.unlinked
	h.mu.Unlock()
	if !delegated || objGen == 0 || unlinked {
		return nil
	}
	h.w.regMu.Lock()
	siblings := make([]*bufferingHandle, 0, len(h.w.liveByObj[objGen]))
	for sib := range h.w.liveByObj[objGen] {
		if sib != h {
			siblings = append(siblings, sib)
		}
	}
	h.w.regMu.Unlock()
	for _, sib := range siblings {
		sib.mu.Lock()
		sibPath := sib.path
		needFlush := !sib.unlinked && !sib.closed && sib.isWritableCapableLocked() &&
			((sib.dirty && sib.buf != nil) ||
				((syncBarrier || h.w.opts.Policy == PolicyCloseSync) && sib.conflictRejected) ||
				(syncBarrier && (sib.stagedToCache || (!sib.delegatedDirty && h.w.hasPendingLocalState(sibPath)))))
		sib.mu.Unlock()
		if !needFlush {
			continue
		}
		// Invoke syncOwnState / flushOwnState directly so delegated siblings
		// never re-enter flushDelegatedDirtySiblings recursively.
		var ferr error
		if syncBarrier {
			ferr = sib.syncOwnState(ctx)
		} else {
			ferr = sib.flushOwnState(ctx)
		}
		if ferr != nil {
			return ferr
		}
	}
	if syncBarrier {
		h.mu.Lock()
		h.delegatedDirty = false
		h.mu.Unlock()
	}
	return nil
}

// propagateSiblingWriteByObj mirrors an acknowledged non-append write onto
// co-open buffered sibling handles sharing objGen (both before and after the
// creation's initial remote landing). Callers hold w.coOpenLocks.lock(objLockKey(objGen)).
func (w *Writeback) propagateSiblingWriteByObj(objGen uint64, writer *bufferingHandle, off int64, data []byte, writeSeq uint64) {
	if w == nil || objGen == 0 || len(data) == 0 {
		return
	}
	w.regMu.Lock()
	siblings := make([]*bufferingHandle, 0, len(w.liveByObj[objGen]))
	for h := range w.liveByObj[objGen] {
		if h != writer {
			siblings = append(siblings, h)
		}
	}
	w.regMu.Unlock()
	for _, sib := range siblings {
		var sf *os.File
		var sq int64
		sib.mu.Lock()
		eligible := sib.objGen == objGen && !sib.unlinked && !sib.closed &&
			sib.extent == nil && sib.buf != nil && !sib.appendParticipant() &&
			sib.flags&uint32(syscall.O_ACCMODE) != uint32(syscall.O_RDONLY)
		if eligible {
			wasDirty := sib.dirty
			pErr := sib.buf.EnsurePartsForWrite(off, int64(len(data)))
			if pErr == nil {
				_, pErr = sib.buf.Write(off, data)
			}
			if pErr == nil {
				sib.wgen++
				if !wasDirty {
					sib.buf.ClearDirty()
				}
				if writeSeq > sib.mutSeq {
					sib.mutSeq = writeSeq
				}
			} else {
				// writer.buf already holds a strict superset of sib's earlier
				// co-open writes plus this new write. Discard sib's incomplete
				// buffer so it frees duplicate budget memory and can never
				// overwrite writer's landed bytes with a stale image.
				sf, sq = sib.discardBufferTakeSnapshotLocked()
				sib.baseLoaded = false
				sib.dirty = false
				sib.visTrunc = false
				if wasDirty {
					sib.delegatedDirty = true
				}
			}
		}
		sib.mu.Unlock()
		sib.releaseSnapshotFile(sf, sq)
	}
}

// rebaseSiblingsOnOpenTrunc resets buffered bytes on sibling handles sharing
// objGen when an open(O_TRUNC) truncates a still-local file to zero. Callers
// hold w.coOpenLocks.lock(objLockKey(objGen)), so sibling writes are strictly
// ordered either before or after this reset and unrelated handles at a
// recycled pathname are never touched.
func (w *Writeback) rebaseSiblingsOnOpenTrunc(objGen uint64, owner *bufferingHandle) {
	if w == nil || objGen == 0 {
		return
	}
	w.regMu.Lock()
	siblings := make([]*bufferingHandle, 0, len(w.liveByObj[objGen]))
	for h := range w.liveByObj[objGen] {
		if h != owner {
			siblings = append(siblings, h)
		}
	}
	w.regMu.Unlock()
	for _, sib := range siblings {
		var sf *os.File
		var sq int64
		sib.mu.Lock()
		if sib.objGen == objGen && !sib.unlinked && !sib.closed {
			sf, sq = sib.discardBufferTakeSnapshotLocked()
			sib.baseLoaded = false
			sib.dirty = false
			sib.delegatedDirty = false
			sib.visTrunc = false
			sib.pendingImage = nil
			sib.baseSize = 0
		}
		sib.mu.Unlock()
		sib.releaseSnapshotFile(sf, sq)
	}
}

// hasLiveHandleAtPath reports whether any open bufferingHandle is still
// registered at path.
func (w *Writeback) hasLiveHandleAtPath(path string) bool {
	if w == nil || path == "" {
		return false
	}
	w.regMu.Lock()
	n := len(w.liveByPath[path])
	w.regMu.Unlock()
	return n > 0
}

// reclaimOrphanShadowOnLastClose releases any shadow retained for an open
// handle once the last handle at path has closed and no pending entry or
// unlinked snapshot still references it.
func (w *Writeback) reclaimOrphanShadowOnLastClose(path string) {
	if w == nil || w.queue == nil || path == "" {
		return
	}
	if w.unlinkedShadowServed(path) {
		return
	}
	if w.opts.Staging != nil && w.opts.Staging.Pending != nil && w.opts.Staging.Pending.HasPending(path) {
		return
	}
	w.queue.ReclaimOrphanRetainedShadow(path)
}

// dropOrphanUnlinkedShadowsPrefix drops unlinked shadow snapshots under prefix
// that have no remaining live handles.
func (w *Writeback) dropOrphanUnlinkedShadowsPrefix(prefix string) {
	if w == nil || prefix == "" {
		return
	}
	w.unlinkedMu.Lock()
	var candidates []string
	for p := range w.unlinkedShadow {
		if strings.HasPrefix(p, prefix) {
			candidates = append(candidates, p)
		}
	}
	w.unlinkedMu.Unlock()
	for _, p := range candidates {
		if !w.hasLiveHandleAtPath(p) {
			w.dropUnlinkedShadow(p)
		}
	}
}

const shadowQuotaBackpressureTimeout = 30 * time.Second

func (w *Writeback) hasDrainableShadowWork() bool {
	if w == nil {
		return false
	}
	if w.queue != nil && w.queue.HasDrainableWork() {
		return true
	}
	if w.uploader != nil {
		snap := w.uploader.Snapshot()
		if snap.Cached > 0 || w.uploader.active.Load() > 0 {
			return true
		}
	}
	return false
}

// waitForShadowQuota applies backpressure when ShadowStore.quotaBytes would
// reject requiredBytes while background commits are still queued or in flight.
// Must be called WITHOUT holding pathLocks or handle mutexes so background
// commit completions can acquire them freely. Returns true if some space freed
// up or became available, false if unrecoverable (exceeds total quota, no
// background work to drain, context canceled, or stall timeout).
func (w *Writeback) waitForShadowQuota(ctx context.Context, requiredBytes int64) bool {
	if w == nil || w.opts.Staging == nil || w.opts.Staging.Shadow == nil || requiredBytes <= 0 {
		return false
	}
	sh := w.opts.Staging.Shadow
	maxQuota := sh.MaxByteQuota()
	if maxQuota <= 0 || sh.ByteQuotaAvailable(requiredBytes) {
		return true
	}
	if requiredBytes > maxQuota {
		// Single live image exceeds the entire byte quota: draining cannot make
		// it fit, so fail fast with ENOSPC.
		return false
	}
	stallDeadline := time.Now().Add(shadowQuotaBackpressureTimeout)
	absDeadline := time.Now().Add(2 * shadowQuotaBackpressureTimeout)
	lastQuota := sh.QuotaBytes()
	notifiedGate := false
	for !sh.ByteQuotaAvailable(requiredBytes) {
		if !w.hasDrainableShadowWork() {
			return sh.ByteQuotaAvailable(requiredBytes)
		}
		if !notifiedGate {
			notifiedGate = true
			w.notifyTestGate("shadow:quotaWait")
		}
		now := time.Now()
		if ctx.Err() != nil || now.After(absDeadline) {
			return false
		}
		curQuota := sh.QuotaBytes()
		if curQuota < lastQuota {
			lastQuota = curQuota
			stallDeadline = now.Add(shadowQuotaBackpressureTimeout)
		} else if now.After(stallDeadline) {
			return false
		}
		waitCh := sh.QuotaChanged()
		timer := time.NewTimer(10 * time.Millisecond)
		select {
		case <-waitCh:
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return false
		}
		timer.Stop()
	}
	return true
}

// fileInoOf resolves a regular file's inode from the facade table first (safe
// even on kernel CREATE ops whose op.Ino names the parent directory), falling
// back to hintIno only when the caller guarantees hintIno is the file's inode.
func (w *Writeback) fileInoOf(path string, hintIno uint64, hintIsFile bool) uint64 {
	if w != nil && w.inodes != nil {
		if resolved, ok := w.inodes.Ino(path); ok && resolved != 0 {
			return resolved
		}
	}
	if hintIsFile {
		return hintIno
	}
	return 0
}

type pendingOverwriteSnap struct {
	valid    bool
	metaGen  uint64
	inFlight bool
}

func (w *Writeback) snapshotPendingOverwrite(path string, writable bool) pendingOverwriteSnap {
	if !writable || w == nil || w.wbCache == nil {
		return pendingOverwriteSnap{}
	}
	if meta, ok := w.wbCache.GetMeta(path); ok && meta != nil && meta.Kind != staging.PendingNew {
		return pendingOverwriteSnap{
			valid:    true,
			metaGen:  meta.Generation,
			inFlight: w.uploader != nil && w.uploader.QueuedOrActive(path),
		}
	}
	if w.uploader != nil && w.uploader.InFlight(path) {
		return pendingOverwriteSnap{valid: true, inFlight: true}
	}
	return pendingOverwriteSnap{}
}

func (w *Writeback) registerExistingOpenHandle(h *bufferingHandle, writable bool, pre pendingOverwriteSnap) {
	if !writable || w == nil || (w.wbCache == nil && w.opts.Staging == nil) {
		w.track(h)
		return
	}
	unlock := w.pathLocks.lock(h.path)
	defer unlock()
	// A plain writable open can share a staged overwrite's inode without
	// adopting its buffer or the pending snapshot's revision.
	if writer := w.handleFor(h.path); writer != nil && h.resourceID != "" {
		writer.mu.Lock()
		if !writer.unlinked && writer.path == h.path && writer.resourceID == h.resourceID {
			h.modeImage = writer.modeImage
		}
		writer.mu.Unlock()
	}
	// The queue can outlive its writer and the pathname can be reused.
	// Only a proven inode match lets this opener share the staged mode.
	var pending *staging.WriteBackMeta
	if w.opts.Staging != nil {
		pending, _ = w.opts.Staging.Pending.GetMeta(h.path)
	}
	if h.modeImage.gen == 0 && pending != nil &&
		pending.Kind != staging.PendingNew && pending.Kind != staging.PendingConflict && !pending.LayerClean &&
		h.resourceID != "" && pending.InodeID() == h.resourceID {
		h.modeImage = stagedImageID{pendingGenQueue, pending.ImageGen()}
	}
	if w.wbCache != nil && pending == nil {
		curMeta, curOK := w.wbCache.GetMeta(h.path)
		if pre.valid && pre.inFlight && (!curOK || (pre.metaGen != 0 && curMeta.Generation != pre.metaGen)) && !w.unverified.Load() {
			if rev, _, _, lok := w.landedRecord(h.path); lok && rev > h.baseRev {
				h.baseRev = rev
			}
		}
		// A replacement can start at the same revision as the old inode.
		cacheID := curMeta.InodeID()
		if curOK && curMeta != nil && curMeta.Kind != staging.PendingNew &&
			(cacheID == "" || h.resourceID == "" || cacheID == h.resourceID) &&
			(curMeta.BaseRev == 0 || h.baseRev <= curMeta.BaseRev) {
			if curMeta.BaseRev == 0 || w.uploader == nil || w.uploader.QueuedOrActive(h.path) {
				h.bindPendingImage(curMeta, pendingGenCache)
				if cacheID == "" {
					// Recovery can preserve content lineage without proving
					// that a descriptor chmod belongs to this image.
					h.modeImage, h.modeAppliedImage = stagedImageID{}, stagedImageID{}
				}
				if h.baseRev == 0 && curMeta.BaseRev > 0 {
					h.baseRev = curMeta.BaseRev
				}
			}
		}
	}
	w.track(h)
}

// landSiblingAliasOverwriteForWrite settles any active overwrite queued or in
// flight under a DIFFERENT hardlink alias pathname of fileIno so path-keyed
// staging on path does not race an earlier write through its sibling alias.
func (w *Writeback) landSiblingAliasOverwriteForWrite(ctx context.Context, fileIno uint64, path string) (bool, error) {
	if w == nil || w.uploader == nil || w.wbCache == nil || fileIno == 0 {
		return false, nil
	}
	landed := false
	for _, p := range w.inodeAliasPaths(fileIno, path) {
		if p == path || !w.uploader.QueuedOrActive(p) {
			continue
		}
		if meta, ok := w.wbCache.GetMeta(p); ok && meta != nil && meta.Kind != staging.PendingNew {
			if err := w.uploader.UploadSync(ctx, p); err != nil && !w.uploader.IsLedgerOwnedError(err) {
				return landed, err
			}
			landed = true
		} else if w.uploader.InFlight(p) {
			if err := w.uploader.WaitPathCtx(ctx, p); err != nil {
				return landed, err
			}
			landed = true
		}
	}
	return landed, nil
}

// landedAt records this mount's own just-landed commits (queue/uploader
// success): path → revision+size with a settle time. Lookups inside the
// window answer from local knowledge — the backend replicas converge
// asynchronously, and a chain stat racing the landing reads the stale
// replica and poisons the namespace cache with a negative row (the
// close/write-sync modes land on every close, so this seam dominates
// their ENOENT counts).
func (w *Writeback) landedAt(path string, rev, size int64, crc uint32, image []byte) {
	w.bumpUnlinkWatchSeq(path)
	if w.asyncNS != nil {
		w.asyncNS.MarkAncestorsRemoteMayExist(path)
	}
	if rev <= 0 {
		w.landedClearEpoch.Add(1)
		return
	}
	if len(image) > landedImageBudget {
		image = nil
	}
	w.landedMu.Lock()
	if w.landed == nil {
		w.landed = map[string]landedInfo{}
	}
	// Retained landing bytes are bounded AGGREGATELY: when this record's
	// image would push the total past the budget, the oldest retained
	// images are evicted first (their metadata stays — only the payload
	// proof goes; a proof-less record authorizes nothing). This keeps the
	// identity store finite no matter how many paths land.
	if old, ok := w.landed[path]; ok {
		w.landedBytes -= int64(len(old.image))
		// Clear the replaced image IN THE MAP before the eviction scan
		// below: leaving it set lets the scan select it again and subtract
		// its bytes a second time, corrupting the accounting.
		old.image = nil
		w.landed[path] = old
	}
	w.landedBytes += int64(len(image))
	for w.landedBytes > landedImageBudget {
		var oldestPath string
		var oldestAt time.Time
		found := false
		for p2, info := range w.landed {
			if info.image == nil {
				continue
			}
			if !found || info.at.Before(oldestAt) {
				oldestPath, oldestAt, found = p2, info.at, true
			}
		}
		if !found {
			break
		}
		info := w.landed[oldestPath]
		w.landedBytes -= int64(len(info.image))
		info.image = nil
		w.landed[oldestPath] = info
	}
	w.landed[path] = landedInfo{rev: rev, size: size, crc: crc, image: image, at: time.Now()}
	w.landedMu.Unlock()
	// A publication of this pathname SUCCEEDED, so a failure recorded for an
	// earlier publication of the same name must not keep surfacing: the
	// record is keyed by pathname for want of a better handle, not because it
	// describes every future file at that name. Taken AFTER releasing
	// landedMu because the queue has its own lock (order: landedMu, then the
	// queue's mu, never the reverse).
	if w.queue != nil {
		w.queue.ClearPathCommitErr(path)
	}
}

func (w *Writeback) forgetLanded(path string) {
	w.landedMu.Lock()
	if info, ok := w.landed[path]; ok {
		w.landedBytes -= int64(len(info.image))
		delete(w.landed, path)
		w.landedClearEpoch.Add(1)
	}
	w.landedMu.Unlock()
}

// clearLanded drops every same-origin watermark (a view checkout/reset:
// none of the recorded landings is provably this view's anymore).
func (w *Writeback) clearLanded() {
	w.landedMu.Lock()
	w.landed = nil
	w.landedBytes = 0
	w.landedClearEpoch.Add(1)
	w.landedMu.Unlock()
}

func (w *Writeback) everLanded(path string) bool {
	w.landedMu.Lock()
	_, ok := w.landed[path]
	w.landedMu.Unlock()
	return ok
}

// landedPathsUnderPrefix lists the paths under prefix that have a landed
// watermark in this process: the rename flow forgets the prefix's watermarks
// before the remote RPC, so every path present in this set afterwards landed
// DURING the RPC — including a REPEAT landing of a child that had already
// landed before (the watermark is replaced in place, so set subtraction
// could not see it) and ones whose worker finished before the response
// arrived.
func (w *Writeback) landedPathsUnderPrefix(prefix string) map[string]bool {
	out := map[string]bool{}
	w.landedMu.Lock()
	for path := range w.landed {
		if strings.HasPrefix(path, prefix) {
			out[path] = true
		}
	}
	w.landedMu.Unlock()
	return out
}

// forgetLandedPrefix drops every landed watermark under prefix: the rename
// flow clears the old prefix's landings before the remote RPC (the names are
// dying anyway) so that any watermark re-appearing under it afterwards is
// provably an in-window landing.
func (w *Writeback) forgetLandedPrefix(prefix string) {
	w.landedMu.Lock()
	removed := false
	for path, info := range w.landed {
		if strings.HasPrefix(path, prefix) {
			w.landedBytes -= int64(len(info.image))
			delete(w.landed, path)
			removed = true
		}
	}
	if removed {
		w.landedClearEpoch.Add(1)
	}
	w.landedMu.Unlock()
}

// landedAttr answers a lookup from the recently-landed table (30s window).
// landedCoversInode reports whether rev is at or below the newest revision
// THIS mount landed for the path's inode (hardlink aliases included): the
// row has not advanced past our own commits, so a whole-image write may
// compose on it. A FOREIGN write lands above every revision we recorded and
// is still refused.
func (w *Writeback) landedCoversInode(path string, rev int64) bool {
	if rev <= 0 {
		return false
	}
	if w.landedRevisionIs(path, rev) {
		return true
	}
	if w.inodes == nil {
		return false
	}
	ino, ok := w.inodes.Ino(path)
	if !ok || ino == 0 {
		return false
	}
	newest := int64(0)
	for _, alias := range w.inodeAliasPaths(ino, path) {
		if r, ok := w.landedRevision(alias); ok && r > newest {
			newest = r
		}
	}
	return newest > 0 && newest >= rev
}

// landedRevision returns this mount's newest recorded landing revision at
// path.
func (w *Writeback) landedRevision(path string) (int64, bool) {
	rev, _, _, ok := w.landedRecord(path)
	return rev, ok
}

// landedRecord returns the newest landing record at path: revision, size,
// payload CRC, presence.
func (w *Writeback) landedRecord(path string) (rev, size int64, crc uint32, ok bool) {
	w.landedMu.Lock()
	info, has := w.landed[path]
	w.landedMu.Unlock()
	return info.rev, info.size, info.crc, has
}

// landedImage returns the bytes the newest landing at path uploaded, when
// the record kept them. ok=false means the payload identity is unknown and
// NOTHING may be proved from the record — not a size match, not a
// checksum, and not the revision alone.
func (w *Writeback) landedImage(path string) ([]byte, bool) {
	w.landedMu.Lock()
	info, has := w.landed[path]
	w.landedMu.Unlock()
	if !has || info.image == nil {
		return nil, false
	}
	return info.image, true
}

// landedRevisionIs reports whether rev is a revision THIS mount landed at
// path (same-origin proof for advancing a stale CAS base).
func (w *Writeback) landedRevisionIs(path string, rev int64) bool {
	if rev <= 0 {
		return false
	}
	w.landedMu.Lock()
	info, ok := w.landed[path]
	w.landedMu.Unlock()
	return ok && info.rev == rev
}

func (w *Writeback) landedAttr(path string) (fs.Attr, bool) {
	w.landedMu.Lock()
	info, ok := w.landed[path]
	w.landedMu.Unlock()
	if !ok || time.Since(info.at) > 30*time.Second {
		return fs.Attr{}, false
	}
	return fs.Attr{Kind: fs.KindFile, Mode: 0o644, Size: info.size, Rev: info.rev}, true
}

// landedImageBudget bounds the payload bytes landing records retain for
// identity proofs (prefix/equality), AGGREGATELY across all paths: beyond
// it the oldest retained images are evicted (their records stay, proof-
// less). Landings whose image exceeds a per-record sanity share record
// the checksum only and can prove nothing to adoption or repair.
const landedImageBudget = 1 << 20

type landedInfo struct {
	rev   int64
	size  int64
	crc   uint32 // payload CRC32 of the bytes actually uploaded
	image []byte // the uploaded bytes while budget allows (nil = unknown)
	at    time.Time
}

// pendingBaseRevOf resolves the CAS lineage for opening a path whose image
// is still pending locally (staged ledger or .dat/.meta): the eventual
// overwrite must CAS against the pending image's base revision, not 0 — the
// uploader refuses base-less overwrites and the write would never land
// ("writeback upload skipped: base revision required", chmod/12).
func (w *Writeback) pendingBaseRevOf(path string) (int64, bool) {
	if w.opts.Staging != nil {
		if meta, ok := w.opts.Staging.Pending.GetMeta(path); ok {
			return meta.BaseRev, true
		}
	}
	if w.wbCache != nil {
		if meta, ok := w.wbCache.GetMeta(path); ok {
			return meta.BaseRev, true
		}
	}
	return 0, false
}

// Preserve the directory wait cap while respecting a shorter metadata budget.
func (w *Writeback) waitPrefixCommitCtx(ctx context.Context, prefix string) bool {
	timeout := 10 * time.Second
	if budget := w.opts.RemoteCommitWaitTimeout; budget > 0 {
		timeout = min(timeout, budget)
	}
	return w.queue.WaitPrefixContext(ctx, prefix, timeout)
}

// waitPathCommit waits for a path's pending commits under the metadata budget.
func (w *Writeback) waitPathCommit(path string) bool {
	return w.waitPathCommitCtx(context.Background(), path)
}

func (w *Writeback) waitPathCommitCtx(ctx context.Context, path string) bool {
	if w.queue == nil {
		return true // no async queue: nothing to wait for (nil-safe)
	}
	switch budget := w.opts.RemoteCommitWaitTimeout; {
	case budget == 0 || (budget < 0 && ctx.Done() == nil):
		// Default 5s slice (bounded at 15s total, cancelable via ctx): extend
		// only when path's own commit sequence advances or path is still queued
		// behind actively draining work. Once path itself is in flight and made
		// no progress in 5s, stop instead of letting unrelated commits stall
		// this FUSE worker.
		maxDeadline := time.Now().Add(15 * time.Second)
		for {
			prevClock := w.queue.CommitClock()
			prevPathSeq := w.queue.CommitSeq(path)
			wasInFlight := w.queue.InFlight(path)
			if w.queue.WaitPathContext(ctx, path, 5*time.Second) {
				return true
			}
			if ctx.Err() != nil || time.Now().After(maxDeadline) {
				return false
			}
			if w.queue.CommitSeq(path) > prevPathSeq {
				continue
			}
			if wasInFlight || w.queue.CommitClock() == prevClock {
				return false
			}
		}
	default:
		return w.queue.WaitPathContext(ctx, path, budget)
	}
}

func (w *Writeback) invalidate(path string, size int64) {
	w.invalidateRev(path, 0, size)
}

func (w *Writeback) invalidateRev(path string, rev, size int64) {
	if w.opts.Events != nil {
		// A local commit refreshes views (Landed): the size rides along so
		// listing caches update the entry (cacheFileForPath) instead of
		// serving the pre-commit image's attributes; the committed revision
		// keys the read-cache seed (rev>0 commits settle in place).
		w.opts.Events.Emit(fs.Event{Kind: fs.EventLanded, Path: path, Rev: rev, Size: size, HasSize: true})
	}
}

// bufferReader streams a WriteBuffer's image chunk-by-chunk: each Read
// loads only the parts it touches (EnsurePartsForWrite + ReadAt), so
// committing a sparse multi-GiB image never materializes the whole image
// in memory (open/25's pwrite at 2^31 OOM-killed small hosts).
type bufferReader struct {
	h    *bufferingHandle
	off  int64
	size int64
}

func (r *bufferReader) Read(p []byte) (int, error) {
	n, err := r.ReadAt(p, r.off)
	if n > 0 {
		r.off += int64(n)
	}
	return n, err
}

// ReadAt satisfies the client's large-upload contract: multipart uploads
// type-assert io.ReaderAt and seek per part — a plain sequential Reader is
// rejected with "large uploads require an io.ReaderAt".
func (r *bufferReader) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 || off >= r.size {
		return 0, io.EOF
	}
	n := int64(len(p))
	if off+n > r.size {
		n = r.size - off
	}
	if n <= 0 {
		return 0, io.EOF
	}
	r.h.mu.Lock()
	defer r.h.mu.Unlock()
	if r.h.buf == nil {
		return 0, fs.ErrUnsupported
	}
	if err := r.h.buf.EnsurePartsForWrite(off, n); err != nil {
		return 0, err
	}
	got := r.h.buf.ReadAt(off, p[:n])
	if got <= 0 {
		return 0, io.EOF
	}
	return got, nil
}

// inlineCreateLocked snapshots creation permissions independently of later
// explicit chmods. Only a missing file has an absence precondition.
func (h *bufferingHandle) inlineCreateLocked() *inlineCreate {
	if h.create != nil {
		return new(*h.create)
	}
	if !h.isNew || h.baseRev != 0 {
		return nil
	}
	if h.modeSeq != 0 || !shouldApplyRemoteMode(staging.PendingNew, h.hasPendingMode, h.pendingMode) {
		return nil
	}
	return &inlineCreate{mode: h.pendingMode, seq: h.modeSeq}
}

func (h *bufferingHandle) overwriteModeResourceLocked() string {
	if !h.isNew && h.hasPendingMode {
		return h.resourceID
	}
	return ""
}

// Check a chmod that joined the upload before adopting its completion ID.
func (h *bufferingHandle) acceptUploadResource(expected, landed string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	expected = cmp.Or(expected, h.overwriteModeResourceLocked())
	if expected != "" && landed != expected {
		return client.ErrResourceMismatch
	}
	if landed != "" {
		h.resourceID = landed
	}
	return nil
}

// commitInline publishes the buffer without the staging ledger, streaming
// images at or above commitInlineStreamThreshold instead of materializing
// them. Used by the sync policies' close path and by the async policy when
// the image is too large for the whole-image tracks (v1's large-file
// bypass of the .dat/.meta track).
func (h *bufferingHandle) commitInline(ctx context.Context) error {
	h.mu.Lock()
	commitPath := h.path
	size := int64(0)
	if h.buf != nil {
		size = h.buf.Size()
	}
	isNew := h.isNew
	baseRev := h.baseRev
	expectedRes := h.overwriteModeResourceLocked()
	create := h.inlineCreateLocked()
	commitGen := h.wgen
	commitMutSeq := h.mutSeq
	commitObjGen := h.objGen
	var newReader func() io.Reader
	var image []byte
	if size >= commitInlineStreamThreshold {
		newReader = func() io.Reader { return &bufferReader{h: h, size: size} }
	} else {
		if err := h.buf.LoadMissingParts(); err != nil {
			h.mu.Unlock()
			return err
		}
		image = h.buf.Bytes()
		newReader = func() io.Reader { return bytes.NewReader(image) }
	}
	h.mu.Unlock()

	// The write-cache state this landing supersedes is read under the path name
	// snapshot, before the remote write: a newer image that dies while the upload
	// is on the wire keeps its loss record.
	var cachePutGen, landBoundGen uint64
	if h.w.wbCache != nil {
		if meta, ok := h.w.wbCache.GetMeta(commitPath); ok && meta != nil {
			// PutGen identifies the payload for RemoveIfPutGeneration; the LOSS
			// record is stamped with Generation, which in-place metadata updates
			// (UpdateMode, MarkChmodPending, ...) bump above it.
			cachePutGen = meta.PutGen()
			landBoundGen = meta.Generation
		}
		landBoundGen = h.w.wbCache.LossGenerationBound(commitPath, landBoundGen)
	}

	var streamSum [sha256.Size]byte
	computeStreamSum := func() {
		d := sha256.New()
		var cerr error
		if image != nil {
			_, cerr = d.Write(image)
		} else {
			_, cerr = io.Copy(d, newReader())
		}
		if cerr == nil {
			copy(streamSum[:], d.Sum(nil))
		}
	}
	computeStreamSum()

	supersededBySibling := false
	onSelfConflict := func() (func() io.Reader, int64, bool) {
		h.mu.Lock()
		if h.wgen != commitGen && h.buf != nil {
			newSize := h.buf.Size()
			if newSize < commitInlineStreamThreshold {
				if err := h.buf.LoadMissingParts(); err == nil {
					image = h.buf.Bytes()
					size = int64(len(image))
					commitGen = h.wgen
					commitMutSeq = h.mutSeq
					newReader = func() io.Reader { return bytes.NewReader(image) }
					h.mu.Unlock()
					computeStreamSum()
					return newReader, size, false
				}
			} else {
				image = nil
				size = newSize
				commitGen = h.wgen
				commitMutSeq = h.mutSeq
				newReader = func() io.Reader { return &bufferReader{h: h, size: size} }
				h.mu.Unlock()
				computeStreamSum()
				return newReader, size, false
			}
		}
		h.mu.Unlock()
		if commitObjGen != 0 && h.w.objLandedMutSeq(commitObjGen) > commitMutSeq {
			// A co-open sibling already landed a strictly newer mutation that
			// incorporates our earlier write; do not republish our stale buffer.
			supersededBySibling = true
			return nil, 0, true
		}
		return newReader, size, false
	}

	var landedResourceID string
	commitCtx := client.WithCompletedResourceSink(ctx, &landedResourceID)
	committedRev, err := h.commitReaderOptHook(commitCtx, commitPath, newReader, size, streamSum, isNew && size == 0, create, baseRev, expectedRes, onSelfConflict)
	if create == nil && isStatusEAGAIN(err) {
		// The conflict path could not attribute the row. If this handle
		// streamed a previous image the server still holds byte-exactly,
		// that proof attributes the row to US: adopt it as the continuation
		// base and retry this commit against it once.
		if h.mu.TryLock() {
			selfSize, selfSum := h.selfLandSize, h.selfLandSum
			h.mu.Unlock()
			if selfSize > 0 {
				if rev, aerr := verifySelfLanding(ctx, h.w.opts.Client, h.w.remotePath(commitPath), selfSize, selfSum, baseRev, expectedRes, nil); aerr == nil && rev > 0 {
					h.w.landedAt(commitPath, rev, selfSize, 0, nil)
					h.mu.Lock()
					h.baseRev = rev
					h.selfLandSize, h.selfLandSum = 0, [sha256.Size]byte{}
					h.mu.Unlock()
					landedResourceID = ""
					committedRev, err = h.commitReaderOptHook(commitCtx, commitPath, newReader, size, streamSum, false, nil, rev, expectedRes, onSelfConflict)
				}
			}
		}
	}
	if err == nil {
		if !supersededBySibling {
			if create != nil {
				// Only a reservation can supply an omitted completion ID.
				expectedRes = create.created.ResourceID
				landedResourceID = cmp.Or(landedResourceID, expectedRes)
			}
			if err := h.acceptUploadResource(expectedRes, landedResourceID); err != nil {
				return err
			}
			if create != nil && create.created.ModeApplied(remoteChmodMode(create.mode)) {
				h.clearPendingMode(create.seq)
			}
			if cachePutGen != 0 {
				h.w.wbCache.RemoveIfPutGeneration(commitPath, cachePutGen)
			}
			h.w.wbCache.ClearViewLossIfGeneration(commitPath, landBoundGen)
			if committedRev <= 0 && h.w.queue != nil {
				h.w.queue.ClearPathCommitErr(commitPath)
			}
			var crc uint32
			var img []byte
			if image != nil {
				crc = crc32.ChecksumIEEE(image)
				img = image
			}
			h.w.landedAt(commitPath, committedRev, size, crc, img)
			h.w.clearLinkedReaderPendingImages(commitPath)
			h.w.acknowledgeObjGenLanding(commitObjGen, committedRev, commitMutSeq, landedResourceID)
			if h.w.commitSeeder != nil && image != nil && h.w.commitSeedAllowed(int64(len(image))) {
				h.w.commitSeeder(commitPath, image, committedRev)
			}
		}
		h.mu.Lock()
		h.retireDirtyLocked(commitGen)
		if !supersededBySibling {
			h.trunc = false
		}
		h.landed = true
		h.isNew = false
		h.create = nil
		h.recordLandedGenLocked(commitGen)
		if committedRev > 0 {
			if committedRev > h.baseRev {
				h.baseRev = committedRev
			}
			h.selfLandSize, h.selfLandSum = 0, [sha256.Size]byte{}
		} else if !supersededBySibling {
			// Rev-less streamed success: remember the content identity for
			// the next write's continuation proof.
			h.selfLandSize = size
			h.selfLandSum = streamSum
		}
		h.mu.Unlock()
		if !supersededBySibling {
			if h.w.opts.Policy == PolicyWriteSync || h.w.opts.Policy == PolicyCloseSync {
				h.w.armBypass(commitPath, 0, size, "sync-commit")
			}
			h.w.invalidateRev(commitPath, committedRev, size)
		}
		err = h.applyPendingMode(ctx)
	}
	return err
}

// selfLandVerifyWindow bounds each verified read-back REQUEST; the row is
// hashed window by window, so the verification itself has no size budget.
const selfLandVerifyWindow = 1 << 20

// verifySelfLanding returns a newer revision only if the same remote file
// holds the whole image. A legacy create may have no inode to compare.
func verifySelfLanding(ctx context.Context, c *client.Client, rp string, size int64, want [sha256.Size]byte, baseRev int64, resourceID string, expectedMode *uint32) (int64, error) {
	modeMatches := func(st *client.StatResult) bool {
		return resourceID != "" || expectedMode == nil || st.HasMode && remoteChmodMode(st.Mode) == remoteChmodMode(*expectedMode)
	}
	st, err := c.StatCtx(ctx, rp)
	if err != nil {
		return 0, err
	}
	if resourceID != "" && st.ResourceID != resourceID {
		return 0, client.ErrResourceMismatch
	}
	if !modeMatches(st) {
		return 0, client.ErrConflict
	}
	if st.Revision <= baseRev {
		return 0, nil
	}
	if st.Size != size {
		return 0, client.ErrConflict
	}
	d := sha256.New()
	for off := int64(0); off < size; off += selfLandVerifyWindow {
		wantN := selfLandVerifyWindow
		if off+int64(wantN) > size {
			wantN = int(size - off)
		}
		chunk, rerr := c.ReadAtCtx(ctx, rp, off, int64(wantN))
		if rerr != nil {
			return 0, rerr
		}
		if len(chunk) != wantN {
			return 0, io.ErrUnexpectedEOF
		}
		if _, werr := d.Write(chunk); werr != nil {
			return 0, werr
		}
	}
	if !bytes.Equal(d.Sum(nil), want[:]) {
		return 0, client.ErrConflict
	}
	// Range reads are path-based. Reject a replacement or a concurrent
	// write during the read-back, even if the bytes happen to match.
	after, err := c.StatCtx(ctx, rp)
	if err != nil {
		return 0, err
	}
	if !modeMatches(after) {
		return 0, client.ErrConflict
	}
	if after.ResourceID != st.ResourceID {
		return 0, client.ErrResourceMismatch
	}
	if after.Revision != st.Revision || after.Size != size {
		return 0, client.ErrConflict
	}
	return st.Revision, nil
}

// isStatusEAGAIN reports an fs.StatusError carrying EAGAIN.
func isStatusEAGAIN(err error) bool {
	var se *fs.StatusError
	return errors.As(err, &se) && se.Status == gofuse.Status(syscall.EAGAIN)
}

// detachCommitContext ports v1 syncDataCommitContext: under interrupt-safe
// mutations the commit detaches from the FUSE cancel channel and keeps a
// size-proportional budget; the legacy mode stays bound to the caller.
func (w *Writeback) detachCommitContext(parent context.Context, size int64) (context.Context, context.CancelFunc) {
	if w.opts.InterruptibleCommits {
		return parent, func() {}
	}
	budget := releaseTimeout(size)
	if deadline, ok := parent.Deadline(); ok {
		if remaining := time.Until(deadline); remaining < budget {
			budget = remaining
		}
	}
	if budget <= 0 {
		budget = time.Nanosecond
	}
	return context.WithTimeout(context.WithoutCancel(parent), budget)
}

// commitReaderOptHook serializes creation and the conditional content write.
// Only a default-mode empty create can fall back to ordinary revision discovery.
func (h *bufferingHandle) commitReaderOptHook(
	ctx context.Context, path string, newReader func() io.Reader, size int64, streamSum [sha256.Size]byte,
	emptyCreate bool, create *inlineCreate, expectedRev int64, expectedRes string, onSelfConflict func() (func() io.Reader, int64, bool),
) (int64, error) {
	w := h.w
	rp := w.remotePath(path)
	// syncDataCommitContext + releaseTimeout: commits detach from the
	// FUSE cancel channel (a kernel interrupt must not fail a server-side
	// write that already applied) and get a size-proportional budget.
	if !w.opts.InterruptibleCommits {
		detached, cancel := context.WithTimeout(context.WithoutCancel(ctx), releaseTimeout(size))
		defer cancel()
		ctx = detached
	}
	unlockCommit := w.commitLocks.lock(path)
	defer unlockCommit()
	ctx = client.WithExpectedResource(ctx, expectedRes)
	verifyCreate := func() (int64, error) {
		return verifySelfLanding(ctx, w.opts.Client, rp, size, streamSum, create.created.Revision, create.created.ResourceID, &create.mode)
	}
	var priorReadErr error
	if create != nil && create.created.Revision > 0 && create.created.ModeApplied(remoteChmodMode(create.mode)) {
		if create.created.ResourceID == "" {
			// Without a reserved inode identity, a replacement carrying the
			// same mode and bytes cannot be distinguished from our lost reply.
			return 0, client.ErrResourceMismatch
		}
		// If the buffer changed after a lost PUT reply (including a truncate
		// to zero or a second lost reply after a rebase), only the attempted
		// image on the reserved inode can establish a new conditional base.
		if resID := create.created.ResourceID; create.sentValid && (size != create.sentSize || streamSum != create.sentSum) {
			rev, err := verifySelfLanding(ctx, w.opts.Client, rp, create.sentSize, create.sentSum, create.created.Revision, resID, &create.mode)
			if err != nil {
				if size <= 0 || !client.IsForbidden(err) {
					return 0, mapErr(err)
				}
				priorReadErr = err
			} else if rev > 0 {
				create.created.Revision = rev
				create.createID = ""
				create.rebased = true
				create.sentSize, create.sentSum, create.sentValid = 0, [sha256.Size]byte{}, false
				h.mu.Lock()
				h.baseRev, h.resourceID = rev, resID
				h.isNew = false
				h.create = new(*create)
				if h.modeSeq == create.seq {
					h.pendingMode, h.hasPendingMode, h.retryMode = 0, false, false
				}
				h.mu.Unlock()
				emptyCreate = false
				expectedRev = rev
				ctx = client.WithExpectedResource(ctx, resID)
			}
		} else if size > 0 || create.rebased {
			if rev, err := verifyCreate(); rev > 0 || errors.Is(err, client.ErrResourceMismatch) || errors.Is(err, client.ErrConflict) {
				return rev, err
			}
		}
	}
	if create != nil {
		// Never discover a new base for a mode-bearing create: a raced
		// occupant belongs to someone else, even at the same revision.
		saveCreate := func() {
			h.mu.Lock()
			if create.createID == "" && create.created == (client.CreateFileResult{}) && h.modeSeq == create.seq {
				h.create = nil
			} else {
				h.create = new(*create)
			}
			h.mu.Unlock()
		}
		if !create.rebased {
			err := createForUpload(ctx, w.opts.Client, rp, client.ContentLayoutSingle, create.mode, size == 0, &create.createID, &create.created, func() error {
				saveCreate()
				return nil
			})
			if err != nil {
				return 0, mapErr(err)
			}
			if size == 0 {
				w.bumpUnlinkWatchSeq(path)
				return create.created.Revision, nil
			}
		}
		expectedRev = create.created.Revision
		ctx = client.WithExpectedResource(ctx, create.created.ResourceID)
		if create.created.ResourceID != "" && priorReadErr == nil {
			create.sentSize, create.sentSum, create.sentValid = size, streamSum, true
			saveCreate()
		}
	} else if emptyCreate {
		// v1 fallback order: create endpoint first; any failure (conflict
		// against a raced create included) falls back to the conditional
		// write below.
		if rev, err := w.opts.Client.CreateFileCtx(ctx, rp); err == nil {
			w.bumpUnlinkWatchSeq(path)
			return rev, nil
		}
	}
	// Upload through the size-aware client path (commitWhole): inline
	// PUTs below the threshold, multipart above it — the server rejects
	// large plain PUTs with "missing X-Dat9-Part-Checksums".
	for attempt := 0; attempt <= commitRetries; attempt++ {
		// The conditional write carries the image's CAPTURED base. Only a
		// missing lineage discovers the remote revision, and a conflict may
		// advance the base only on same-origin proof: refreshing it blindly
		// republished a stale image over a foreign write (the CAS it was
		// meant to be).
		expected := expectedRev
		if expected <= 0 {
			st, err := w.opts.Client.StatCtx(ctx, rp)
			if overwriteTargetChanged(expectedRes, st, err) {
				return 0, client.ErrResourceMismatch
			}
			if err == nil {
				expected = st.Revision
			} else if !client.IsNotFound(err) {
				return 0, mapErr(err)
			}
		}
		// (see the routing comment above)
		var werr error
		if w.opts.ExtentTakeover && size == 0 && !emptyCreate && expected > 0 {
			if st, serr := w.opts.Client.StatCtx(ctx, rp); serr == nil && st != nil && st.ContentLayout == client.ContentLayoutExtent {
				var landedRev int64
				pctx := client.WithCompletedRevisionSink(ctx, &landedRev)
				if perr := w.opts.Client.CommitExtentPatch(pctx, rp, 0, nil, expected); perr == nil {
					w.bumpUnlinkWatchSeq(path)
					return landedRev, nil
				} else {
					werr = perr
				}
			}
		}
		if werr == nil {
			if threshold := w.opts.Client.CachedSmallFileThreshold(); threshold > 0 && size < threshold {
				data := make([]byte, size)
				if n, rerr := io.ReadFull(newReader(), data); rerr == nil && int64(n) == size {
					rev, perr := w.opts.Client.WriteCtxConditionalWithRevision(ctx, rp, data, expected)
					if perr == nil {
						w.bumpUnlinkWatchSeq(path)
						return rev, nil
					}
					werr = perr
				}
			}
		}
		var streamedRev int64
		if werr == nil {
			sctx := client.WithCompletedRevisionSink(ctx, &streamedRev)
			werr = w.opts.Client.WriteStreamConditional(sctx, rp, newReader(), size, nil, expected)
		}
		if werr != nil {
			if errors.Is(werr, client.ErrConflict) {
				if create != nil {
					if priorReadErr != nil {
						return 0, mapErr(priorReadErr)
					}
					// A stale preflight can miss a committed PUT. Never rebase
					// a reservation onto a newer revision and write over it.
					if rev, err := verifyCreate(); rev > 0 || errors.Is(err, client.ErrResourceMismatch) || client.IsForbidden(err) {
						return rev, mapErr(err)
					}
					return 0, mapErr(werr)
				}
				st, serr := w.opts.Client.StatCtx(ctx, rp)
				if overwriteTargetChanged(expectedRes, st, serr) {
					return 0, client.ErrResourceMismatch
				}
				if serr == nil && st != nil {
					if st.Revision == expected || w.landedCoversInode(path, st.Revision) {
						if st.Revision != expected && onSelfConflict != nil {
							refreshedReader, refreshedSize, superseded := onSelfConflict()
							if superseded {
								return st.Revision, nil
							}
							newReader = refreshedReader
							size = refreshedSize
						}
						expectedRev = st.Revision
						continue
					}
				}
				return 0, &fs.StatusError{Path: path, Status: gofuse.EAGAIN}
			}
			return 0, mapErr(werr)
		}
		w.bumpUnlinkWatchSeq(path)
		return streamedRev, nil
	}
	return 0, &fs.StatusError{Path: path, Status: gofuse.EAGAIN}
}

// truncateLocal rebases a live writer onto a new size: the buffer loads the
// current base (so a growing truncate zero-fills and a shrinking one drops
// the tail), then truncates locally; the commit boundary publishes it (// Setattr-on-open-handle semantics).
func (h *bufferingHandle) truncateLocal(ctx context.Context, size int64) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if err := h.ensureBufferLocked(ctx); err != nil {
		return err
	}
	// v1: a truncate invalidates everything the streamer already uploaded —
	// reset the streamed-part bookkeeping and abandon the active stream so
	// finishStreaming cannot publish pre-truncation bytes past the new size.
	if h.stream != nil {
		h.stream = nil
		h.buf.ResetStreamingState()
	}
	if err := h.buf.Truncate(size); err != nil {
		return err
	}
	h.noteMinTruncLocked(size)
	if h.liveSpillFile != nil {
		_ = h.liveSpillFile.Truncate(size)
	}
	h.wgen++
	h.dirty = true
	h.visTrunc = true
	h.mutSeq = h.w.nextMutSeq()
	h.w.armBypass(h.path, h.baseRev, size, "setattr-size")
	return nil
}

func (h *bufferingHandle) noteMinTruncLocked(size int64) {
	if !h.hasMinTrunc || size < h.minTruncSize {
		h.hasMinTrunc = true
		h.minTruncSize = size
	}
}

func (h *bufferingHandle) shadowWaitQuotaBytesLocked() int64 {
	if h.buf == nil {
		return 0
	}
	reqBytes := h.buf.Size()
	if reqBytes >= commitInlineStreamThreshold && (h.isNew || h.trunc || reqBytes > h.buf.RemoteSize()) {
		if mem := h.buf.MemoryUsage(); mem > 0 && mem < reqBytes {
			reqBytes = mem
		} else if ps := h.buf.PartSize(); ps > 0 && ps < reqBytes {
			reqBytes = ps
		}
	}
	return reqBytes
}

func (h *bufferingHandle) ensureBuffer(ctx context.Context) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.ensureBufferLocked(ctx)
}

func (h *bufferingHandle) seedBufferFromBytesLocked(data []byte) error {
	if h.buf != nil {
		return nil
	}
	buf := writebuffer.NewWriteBuffer(h.path, bufferedMaxTotal, 0)
	buf.SetMemoryBudget(h.w.budget)
	if len(data) > 0 {
		if _, err := buf.Write(0, data); err != nil {
			writebuffer.Discard(&buf)
			return err
		}
		buf.ClearDirty()
	}
	h.buf = buf
	h.baseLoaded = true
	return nil
}

func (h *bufferingHandle) ensureBufferLocked(ctx context.Context) error {
	if h.buf != nil {
		return nil
	}
	h.buf = writebuffer.NewWriteBuffer(h.path, bufferedMaxTotal, 0)
	h.buf.SetMemoryBudget(h.w.budget)
	// baseLoaded is this ATTEMPT's marker: a checkout or a reuse can leave it
	// set from the previous buffer, and the failure defer below keys on it.
	h.baseLoaded = false
	// A failed base preload must not leave this provisional buffer
	// behind: the next Write on the same descriptor would skip
	// initialization entirely and commit a replacement containing only
	// the retry's bytes (review) — the buffer publishes only after it
	// holds the real base.
	defer func() {
		// A preload that failed part-way (the memory budget refuses a part
		// after earlier parts landed) leaves a buffer holding SOME of the
		// base: publishing it would let the next commit replace the file
		// with an image missing the rest. Discard on any failed preload, and
		// return its memory-budget charge with it.
		if !h.baseLoaded {
			writebuffer.Discard(&h.buf)
		}
	}()
	if (h.unlinked || h.fencedSnap) && h.pendingFile != nil {
		// Keep the snapshot on DISK and load parts on demand: materializing
		// a 128MiB (or multi-GiB) anonymous file on the first small write
		// exhausted the mount's heap. The file is closed with the handle.
		oldSF, oldSQ := h.takeSnapshotFileLocked()
		h.releaseSnapshotFile(oldSF, oldSQ)
		f, size := h.pendingFile, h.pendingFileSize
		h.snapshotFile = f
		h.pendingFile = nil
		h.pendingFileSize = 0
		h.buf.SeedRemote(size)
		h.buf.LoadPart = func(partNum int) ([]byte, error) {
			partSize := h.buf.PartSize()
			start := int64(partNum-1) * partSize
			end := start + partSize
			if end > size {
				end = size
			}
			if end <= start {
				return nil, nil
			}
			part := make([]byte, end-start)
			if _, rerr := f.ReadAt(part, start); rerr != nil && rerr != io.EOF {
				return nil, rerr
			}
			return part, nil
		}
		h.baseLoaded = true
		return nil
	}
	if h.pendingImage != nil {
		// An anonymous fd's snapshot (read-only OR writable) is its base:
		// a writable fd that had not written yet adopts the OLD object's
		// image, so its first commit and reads compose on those bytes
		// instead of the replacement that reused the name.
		if _, err := h.buf.Write(0, h.pendingImage); err != nil {
			return err
		}
		h.buf.ClearDirty()
		h.baseLoaded = true
		h.pendingImage = nil
		return nil
	}
	if h.unlinked && h.w.opts.Staging != nil && h.w.unlinkedShadowServed(h.path) {
		// v1 survivor: an anonymous fd's base is its unlink snapshot, not
		// the deleted remote or any replacement that reused the pathname.
		// Prefer the lifecycle pin so retired/replaced shadows stay readable.
		if pin := h.w.unlinkedShadowPinFor(h.path); pin != 0 {
			sz := h.w.opts.Staging.Shadow.SizeGen(pin)
			if sz <= pendingServeMaterializeBytes {
				data := make([]byte, sz)
				if sz > 0 {
					n, rerr := h.w.opts.Staging.Shadow.ReadAtGen(pin, 0, data)
					if rerr != nil && rerr != io.EOF {
						return rerr
					}
					data = data[:n]
					if _, err := h.buf.Write(0, data); err != nil {
						return err
					}
				}
				h.buf.ClearDirty()
				h.baseLoaded = true
				return nil
			}
			h.buf.SeedRemote(sz)
			partSize := h.buf.PartSize()
			h.buf.LoadPart = func(partNum int) ([]byte, error) {
				start := int64(partNum-1) * partSize
				end := start + partSize
				if end > sz {
					end = sz
				}
				if end <= start {
					return nil, nil
				}
				part := make([]byte, end-start)
				n, rerr := h.w.opts.Staging.Shadow.ReadAtGen(pin, start, part)
				if (rerr != nil && rerr != io.EOF) || int64(n) != end-start {
					return nil, fmt.Errorf("anonymous shadow part %d of %s unavailable", partNum, h.path)
				}
				return part, nil
			}
			h.baseLoaded = true
			return nil
		}
		// No lifecycle pin was recorded for this anonymous handle; keep the
		// zero-length base rather than reading a replacement file's active shadow.
		h.baseLoaded = true
		return nil
	}
	// Ledger-owned paths (in-flight enqueue or the recovery window) must
	// not preload from the write-cache pair beneath the ledger entry: it
	// may be a superseded image — the ledger shadow branch below owns
	// their bytes. Anonymous handles never adopt a replacement's ledger.
	ledgerOwned := !h.unlinked && h.w.opts.Staging != nil && h.w.opts.Staging.Pending.HasPending(h.path)
	if h.trunc {
		// O_TRUNC: empty base, marked dirty so a write-less close still
		// commits the truncation (ZeroBase + commit at boundary). Checked
		// before wbCache.Get so a still-cached pre-truncation payload does
		// not repopulate the truncated buffer.
		h.dirty = true
		h.baseLoaded = true
		return nil
	}
	if h.reopenedNoCreat && !h.unlinked {
		if sibImg, ok := h.w.snapshotDirtySiblingBytes(h.path, h); ok && len(sibImg) > 0 {
			if _, err := h.buf.Write(0, sibImg); err != nil {
				return err
			}
			h.buf.ClearDirty()
			h.baseLoaded = true
			return nil
		}
	}
	if (!h.isNew || h.reopenedNoCreat) && !h.unlinked && h.w.wbCache != nil && !ledgerOwned {
		// The write cache is LOCAL-path keyed (stageToWriteCache Put uses
		// h.path): querying the remote name under a RemoteRoot subtree
		// missed every not-yet-uploaded image and served the stale remote
		// base as the next overwrite's base.
		if data, ok := h.w.wbCache.Get(h.path); ok && int64(len(data)) > 0 {
			// The staged image is newer than the remote (it has not
			// landed yet): preload from the cache so read-your-writes and
			// the next commit see the pending bytes (OpenWritable
			// preload).
			if _, err := h.buf.Write(0, data); err != nil {
				return err
			}
			h.buf.ClearDirty()
			h.baseLoaded = true
			return nil
		}
	}
	if !h.unlinked && (h.isNew || h.inner == nil || ledgerOwned) && h.w.opts.Staging != nil {
		// A pending image owns this path (queue track): preload the
		// staged bytes so the handle reads its own image. Ledger-owned
		// existing handles preload here too — their remote row may not
		// exist yet (recovery window) or lags the ledger image, and the
		// cache pair beneath the ledger entry is not theirs to read.
		if meta, ok := h.w.opts.Staging.Pending.GetMeta(h.path); ok && meta != nil && meta.Size > 0 {
			if meta.Size <= pendingServeMaterializeBytes {
				// The ledger retains authority even when its shadow read
				// fails or disagrees on length: falling through to the
				// remote below would compose with the pre-ledger row, so a
				// failed materialization is an error, not a fallback.
				data, err := h.w.opts.Staging.Shadow.ReadAll(h.path)
				if err != nil {
					return fmt.Errorf("ledger shadow for %s: %w", h.path, err)
				}
				if int64(len(data)) != meta.Size {
					return fmt.Errorf("ledger shadow %s: %d bytes, pending entry claims %d", h.path, len(data), meta.Size)
				}
				if _, werr := h.buf.Write(0, data); werr != nil {
					return werr
				}
				h.buf.ClearDirty()
				h.baseLoaded = true
				return nil
			}
			// A spilled ledger image stays a lazy view — over the SHADOW,
			// never the remote: the remote row is either the pre-ledger
			// image or absent, and composing a partial write with it would
			// expose superseded bytes under the ledger's acknowledged
			// image. The backing generation is PINNED: the queue's landing
			// removes the active generation and retires its file, and the
			// acknowledged partial edit must keep reading the exact image
			// it was opened over — the pin keeps the retired file's bytes
			// readable until this buffer releases it.
			if h.ledgerShadowGen == 0 {
				h.ledgerShadowGen = h.w.opts.Staging.Shadow.Pin(h.path)
			}
			pinGen := h.ledgerShadowGen
			lazySize := meta.Size
			h.buf.SeedRemote(lazySize)
			partSize := h.buf.PartSize()
			h.buf.LoadPart = func(partNum int) ([]byte, error) {
				start := int64(partNum-1) * partSize
				end := start + partSize
				if end > lazySize {
					end = lazySize
				}
				if end <= start {
					return nil, nil
				}
				part := make([]byte, end-start)
				n, err := h.w.opts.Staging.Shadow.ReadAtGen(pinGen, start, part)
				if err != nil || int64(n) != end-start {
					return nil, fmt.Errorf("ledger shadow part %d of %s unavailable", partNum, h.path)
				}
				return part, nil
			}
			h.baseLoaded = true
			return nil
		}
	}
	if !h.isNew && h.inner == nil && !h.unlinked && h.w.opts.Client != nil {
		// A handle reopened while a creation was still unlanded has h.inner == nil.
		// Once that creation lands remotely and its local staging retires, load
		// the landed base from the read cache or remote client so partial writes
		// compose over the committed bytes instead of an empty buffer.
		remoteSize := h.baseSize
		if lattr, lok := h.w.landedAttr(h.path); lok {
			remoteSize = lattr.Size
			if h.baseRev <= 0 && lattr.Rev > 0 {
				h.baseRev = lattr.Rev
			}
		} else if st, serr := h.w.opts.Client.StatCtx(ctx, h.w.remotePath(h.path)); serr == nil && st != nil {
			remoteSize = st.Size
			if h.baseRev <= 0 && st.Revision > 0 {
				h.baseRev = st.Revision
			}
		}
		h.baseSize = remoteSize
		if remoteSize <= 0 {
			h.baseLoaded = true
			return nil
		}
		if remoteSize <= h.w.preload && (h.w.budget == nil || h.w.budget.CanFit(remoteSize)) {
			if h.w.baseReader != nil {
				if data, ok := h.w.baseReader(h.path); ok && int64(len(data)) >= remoteSize {
					if _, err := h.buf.Write(0, data[:remoteSize]); err != nil {
						return err
					}
					h.buf.ClearDirty()
					h.baseLoaded = true
					return nil
				}
			}
			rc, rerr := h.w.opts.Client.ReadStreamRange(ctx, h.w.remotePath(h.path), 0, remoteSize)
			if rerr != nil {
				return rerr
			}
			base, rerr := io.ReadAll(rc)
			_ = rc.Close()
			if rerr != nil {
				return rerr
			}
			if _, err := h.buf.Write(0, base); err != nil {
				return err
			}
			h.buf.ClearDirty()
			h.baseLoaded = true
			return nil
		}
		h.buf.SeedRemote(remoteSize)
		h.armRemoteRestoreLocked(remoteSize)
		h.baseLoaded = true
		return nil
	}
	if h.isNew || h.inner == nil || h.baseSize <= 0 {
		// Nothing to preload (fresh claim or empty base): the empty buffer
		// is the initialized base, not a failed one.
		h.baseLoaded = true
		return nil
	}
	if h.baseSize <= h.w.preload && (h.w.budget == nil || h.w.budget.CanFit(h.baseSize)) {
		// Preload the base cache-first (read its preload through the
		// read cache): a just-committed image answers locally, so the
		// materialization cannot 404 inside backend replica lag.
		if h.w.baseReader != nil {
			data, ok := h.w.baseReader(h.path)
			if ok && int64(len(data)) >= h.baseSize {
				if _, err := h.buf.Write(0, data); err != nil {
					return err
				}
				h.buf.ClearDirty()
				h.baseLoaded = true
				return nil
			}
		}
		// preload the remote base so reads and commits see full images
		base := make([]byte, h.baseSize)
		if _, err := h.inner.Read(ctx, 0, base); err != nil {
			return err
		}
		if _, err := h.buf.Write(0, base); err != nil {
			return err
		}
		h.buf.ClearDirty()
		h.baseLoaded = true
		return nil
	}
	// Large bases stay lazy (preloadWritableHandle): parts load from the
	// remote on first touch, so memory stays O(touched parts) and untouched
	// regions are served from the remote image instead of zero-filled holes.
	partSize := h.buf.PartSize()
	remoteSize := h.baseSize
	inner := h.inner
	h.buf.LoadPart = func(partNum int) ([]byte, error) {
		start := int64(partNum-1) * partSize
		end := start + partSize
		if end > remoteSize {
			end = remoteSize
		}
		if end <= start {
			return nil, nil
		}
		part := make([]byte, end-start)
		if _, err := inner.Read(ctx, start, part); err != nil {
			return nil, err
		}
		return part, nil
	}
	// Seed the base extent: Size() answers the base size (reads and
	// O_APPEND tails see the full file) while parts stay unloaded.
	h.buf.SeedRemote(remoteSize)
	h.baseLoaded = true
	return nil
}

// stageAndEnqueue publishes the buffered image through the staging ledger
// and hands it to the async commit queue (the true writeback path). The
// close boundary stages durably unless lazy staging is on (v1).
func (h *bufferingHandle) stageAndEnqueue(ctx context.Context) error {
	return h.stageAndEnqueueOpt(ctx, !h.w.lazy, false, false)
}

// stageAndEnqueueOpt is stageAndEnqueue with explicit durability controls:
// durable forces the shadow fsync even under lazy staging, and journalFsync
// syncs the pending WAL frame before the async commit can be dispatched.
func (h *bufferingHandle) stageAndEnqueueOpt(ctx context.Context, durable, journalFsync, retainBuffer bool) error {
	h.mu.Lock()
	closed := h.closed
	h.mu.Unlock()
	if closed {
		return nil
	}
	// #1023 staging fence: an append handle must not publish an image a
	// sibling's landed commit already superseded — compose (or reject)
	// before this staging owns the path (v1 adoptLandedAppendSnapshot at
	// the stageShadow fence).
	if h.appendParticipant() {
		image, landedRev, err := h.w.fenceRefreshAppendBase(ctx, h)
		if err != nil {
			return err
		}
		if image != nil {
			h.mu.Lock()
			if h.closed || h.buf == nil {
				h.mu.Unlock()
				return nil
			}
			if !h.unlinked && (landedRev > h.baseRev || !bytes.Equal(image, h.buf.Bytes())) {
				if err := h.adoptAppendImageLocked(image, landedRev); err != nil {
					h.mu.Unlock()
					return err
				}
			}
			h.mu.Unlock()
		}
	}
	w := h.w
	st := w.opts.Staging
	// Apply quota backpressure BEFORE acquiring pathLocks or h.mu: if the
	// shadow store is near writeCacheMaxBytes while background commits are
	// queued/in-flight (including on this very path), wait for them to drain
	// and release quotaBytes instead of immediately failing with ENOSPC.
	if st != nil && st.Shadow != nil {
		h.mu.Lock()
		reqBytes := h.shadowWaitQuotaBytesLocked()
		h.mu.Unlock()
		w.waitForShadowQuota(ctx, reqBytes)
	}
	for quotaAttempt := 0; ; quotaAttempt++ {
		// Queue cleanup and survivor/rename retargets use this lock order too;
		// lockLinkedStagePath re-verifies h.path after acquiring pathLocks so a concurrent
		// atomic retarget + cache move never races a stage onto the old pathname.
		stagePath, unlock := h.lockLinkedStagePath()
		if unlock == nil {
			return nil
		}
		siblings := h.stageSiblings(stagePath, pendingGenQueue)
		h.mu.Lock()
		needRevProbe := !h.isNew && h.baseRev <= 0 && !h.unlinked && !h.closed && h.dirty
		h.mu.Unlock()
		if needRevProbe && w.opts.Client != nil {
			if rst, rerr := w.opts.Client.StatCtx(ctx, w.remotePath(stagePath)); rerr == nil && rst != nil && rst.Revision > 0 {
				h.mu.Lock()
				if h.baseRev <= 0 {
					h.baseRev = rst.Revision
				}
				if h.resourceID == "" {
					h.resourceID = rst.ResourceID
				}
				h.mu.Unlock()
			}
		}
		var cachePutGen uint64
		var cacheMeta *staging.WriteBackMeta
		if w.wbCache != nil {
			if meta, ok := w.wbCache.GetMeta(stagePath); ok && meta != nil {
				cachePutGen = meta.PutGen()
				cacheMeta = meta
			}
		}
		h.mu.Lock()
		if h.closed {
			h.mu.Unlock()
			unlock()
			return nil
		}
		if h.unlinked {
			h.dirty = false
			h.visTrunc = false
			if h.buf != nil {
				h.buf.ClearDirty()
			}
			h.mu.Unlock()
			unlock()
			return nil
		}
		if !h.dirty || h.buf == nil {
			h.mu.Unlock()
			unlock()
			return nil
		}
		size := h.buf.Size()
		spill := size >= commitInlineStreamThreshold
		if !spill {
			// Materialize every remote-backed part first: Bytes zero-fills
			// unloaded parts, which would publish a corrupted image.
			if err := h.buf.LoadMissingParts(); err != nil {
				h.mu.Unlock()
				unlock()
				return err
			}
		}
		isNew, baseRev := h.isNew, h.baseRev
		resourceID := h.resourceID
		cacheLineage := h.cacheLineageGen
		cacheAncestors := append([]uint64(nil), h.cacheAncestorGens...)
		if h.supersededPendingSource == pendingGenCache {
			cacheAncestors = mergeCacheAncestorGens(cacheAncestors, h.supersededPendingGen)
		}
		var sourcePendingPutGen uint64
		if h.supersededPendingSource == pendingGenQueue {
			sourcePendingPutGen = cmp.Or(h.supersededPendingPutGen, h.supersededPendingGen)
		}
		// A zero-based image (fresh create, or O_TRUNC discarding the base)
		// holds only zeros beyond its written parts — its spill stays sparse.
		zeroBase := isNew || h.trunc
		snap := h.stageModeLocked()
		// Fresh creates that never carried an explicit chmod still need the
		// POSIX create mode published. The extent session does not take a mode
		// field, so without this the promoted inode lands mode 000 and even
		// root cannot reopen it (the file becomes invisible to fio/verify).
		// Skip synthesizing 0644 when a rebased create already satisfied its
		// initial mode on the remote inode.
		defaultModeOnly := false
		if isNew && !snap.hasMode && !snap.modeSatisfied {
			snap.mode, snap.hasMode = 0o644, true
			defaultModeOnly = true
		}
		// Lineage (v1 ensureStagedSnapshotLineageLocked): a fresh snapshot ID
		// per staging, parented on this handle's current content snapshot.
		if h.stagedSnapshotID == "" || h.stagedSnapshotSeq != h.stageSeq {
			h.stagedSnapshotID = newSnapshotID()
			h.stagedParentID = h.contentSnapshotID
			h.stagedSnapshotSeq = h.stageSeq
		}
		h.stageSeq++
		snapshotID, parentSnapshotID := h.stagedSnapshotID, h.stagedParentID
		buf := h.buf
		// Record the content generation this staging represents, and register
		// the ID so the landing can find this handle by the entry's snapshot
		// rather than by whichever handle currently owns the path (a newer
		// handle at the same name is an unrelated writer).
		if buf != nil {
			h.stagedContentVersion = buf.ContentVersion()
		} else {
			h.stagedContentVersion = 0
		}
		stageGen := h.wgen
		h.registerStagedSnapshotLocked(snapshotID, stageGen)
		kind := staging.PendingOverwrite
		if isNew {
			kind = staging.PendingNew
			baseRev = 0
			resourceID = ""
		}
		var image []byte
		var stageErr error
		if spill {
			// v1 stageLargeAtClose + shadow-spill staging: bounded memory — each
			// part is written to the shadow and evicted from the in-memory
			// buffer as it completes; RestorePart re-reads evicted parts from
			// the shadow (v1 bindShadowSpillEvictionLocked /
			// restoreWriteBufferPartFromShadow), so the handle stays usable and
			// later sequential writes keep spilling through OnPartFull. The
			// enqueued entry carries ShadowSpill and the queue streams the
			// upload asynchronously: close(2) returns after the LOCAL durable
			// stage (the write-back policy's defining contract), not after the
			// network transfer.
			stageErr = h.spillToShadow(st, stagePath, buf, baseRev, zeroBase, retainBuffer)
			if stageErr == nil && durable {
				stageErr = st.Shadow.Sync(stagePath)
			}
		} else {
			image = buf.Bytes()
			stageErr = st.Shadow.WriteFull(stagePath, image, baseRev)
			if stageErr == nil && durable {
				// v1 stageShadowLocked(durable): the staged content is fsynced
				// BEFORE the pending meta is published — Put's WAL record promises
				// the bytes are durable (journal replay rebuilds the pending entry
				// and the commit queue re-uploads from the shadow).
				stageErr = st.Shadow.Sync(stagePath)
			}
		}
		if stageErr != nil {
			retryWaitBytes := h.shadowWaitQuotaBytesLocked()
			h.mu.Unlock()
			unlock()
			if errors.Is(stageErr, syscall.ENOSPC) && quotaAttempt < 4 && w.waitForShadowQuota(ctx, retryWaitBytes) {
				continue
			}
			return stageErr
		}
		shadowGen := st.Shadow.ActiveGeneration(stagePath)
		h.mu.Unlock()
		if image != nil && w.pendingSeeder != nil {
			w.pendingSeeder(stagePath, image)
		}
		pendingMeta := staging.WriteBackMeta{
			Path: stagePath, Size: size, Kind: kind, ShadowSpill: spill,
			BaseRev: baseRev, BaseResourceID: resourceID, Mode: snap.mode, HasMode: snap.hasMode,
			SnapshotID: snapshotID, ParentSnapshotID: parentSnapshotID,
			SourcePutGen: sourcePendingPutGen, DefaultModeOnly: defaultModeOnly,
		}
		if kind == staging.PendingNew && baseRev == 0 && cacheMeta != nil &&
			(cacheLineage != 0 && cacheMeta.CacheLineageGen == cacheLineage ||
				slices.Contains(cacheAncestors, cacheMeta.Generation) ||
				slices.Contains(cacheAncestors, cacheMeta.PutGen())) {
			if cacheMeta.HasCreate() {
				pendingMeta.CreateID = cacheMeta.CreateID
				pendingMeta.CreatedRev = cacheMeta.CreatedRev
				pendingMeta.CreatedResourceID = cacheMeta.CreatedResourceID
				pendingMeta.CreatedLayout = cacheMeta.CreatedLayout
				if cacheMeta.CreatedMode != nil {
					pendingMeta.CreatedMode = new(*cacheMeta.CreatedMode)
				}
				pendingMeta.CreatedSentSize = cacheMeta.CreatedSentSize
				pendingMeta.CreatedSentSHA256 = cacheMeta.CreatedSentSHA256
			} else if cacheMeta.Kind == staging.PendingOverwrite && cacheMeta.BaseRev > 0 && cacheMeta.BaseResourceID != "" {
				kind = staging.PendingOverwrite
				baseRev = cacheMeta.BaseRev
				resourceID = cacheMeta.BaseResourceID
				pendingMeta.Kind = kind
				pendingMeta.BaseRev = baseRev
				pendingMeta.BaseResourceID = resourceID
				if cacheMeta.CreatedMode != nil {
					pendingMeta.CreatedMode = new(*cacheMeta.CreatedMode)
					pendingMeta.CreatedLayout = cacheMeta.CreatedLayout
					pendingMeta.CreatedSentSize = cacheMeta.CreatedSentSize
					pendingMeta.CreatedSentSHA256 = cacheMeta.CreatedSentSHA256
					if defaultModeOnly || (pendingMeta.HasMode && pendingMeta.Mode&posixPermissionModeMask == *cacheMeta.CreatedMode&posixPermissionModeMask) {
						pendingMeta.Mode = 0
						pendingMeta.HasMode = false
					}
				}
			}
		}
		pendingGen, err := st.Pending.PutLiveSnapshot(pendingMeta)
		if err != nil {
			unlock()
			return err
		}
		id := stagedImageID{pendingGenQueue, pendingGen}
		if err := h.bindStagedImage(stagePath, id, snap, siblings); err != nil {
			unlock()
			return err
		}
		if journalFsync && st.Journal != nil {
			// Sync the full pending record directly. Older readers would let
			// a trailing JournalFsync hide its inode and mode.
			if err := st.Journal.FsyncShared(); err != nil {
				unlock()
				// The mode stays armed (it is consumed after Enqueue), so the retry
				// this error provokes restages with the chmod still attached.
				return fmt.Errorf("journal fsync fence for %s: %w", stagePath, err)
			}
		}
		// The queue now owns this image: drop a same-image .dat/.meta snapshot
		// the Flush left, or Release's Submit double-publishes it as a second
		// track and one side always 409s (the create case: queue lands the
		// PendingNew, the uploader's expect-absent CAS then conflicts forever).
		if cachePutGen != 0 {
			w.wbCache.RemoveIfPutGeneration(stagePath, cachePutGen)
		}
		// This staging publishes the path's newest image, so a loss record from an
		// earlier pruned pair is superseded — cacheGen == 0 means exactly that the
		// pruned pair had no .meta left to gate the clear.
		w.wbCache.ClearViewLoss(stagePath)
		entry := &CommitEntry{
			Path:             stagePath,
			Size:             size,
			Kind:             kind,
			BaseRev:          baseRev,
			BaseResourceID:   resourceID,
			Mode:             snap.mode,
			HasMode:          snap.hasMode,
			ShadowGen:        shadowGen,
			PendingIndexGen:  pendingGen,
			ShadowSpill:      spill,
			SnapshotID:       snapshotID,
			ParentSnapshotID: parentSnapshotID,
		}
		if w.opts.Events != nil {
			w.opts.Events.Emit(fs.Event{Kind: fs.EventStaged, Path: stagePath, Size: entry.Size})
		}
		// Include edits made during binding, the journal fence or EventStaged,
		// plus any inherited create checkpoint or rebased landing.
		// The worker rechecks this same payload's metadata on completion.
		if meta, ok := st.Pending.GetMeta(stagePath); ok && meta.ImageGen() == pendingGen {
			entry.Mode, entry.HasMode = meta.Mode, meta.HasMode
			if meta.HasCreate() {
				entry.createID = meta.CreateID
				entry.created = meta.CreatedFile()
				entry.LandedResourceID = entry.created.ResourceID
				entry.DisableAutoResolveLWW = true
				entry.createdAttemptSize, entry.createdAttemptSum, entry.createdAttemptValid = meta.CreatedAttempt()
			} else if id := meta.ReservedOverwriteResource(); id != "" {
				entry.Kind = meta.Kind
				entry.BaseRev = meta.BaseRev
				entry.BaseResourceID = id
				entry.reservedResourceID = id
				entry.reservedLayout = meta.CreatedLayout
				if meta.CreatedMode != nil {
					entry.reservedMode = new(*meta.CreatedMode)
				}
				entry.DisableAutoResolveLWW = true
				entry.createdAttemptSize, entry.createdAttemptSum, entry.createdAttemptValid = meta.CreatedAttempt()
			} else if entry.Kind == staging.PendingNew && meta.Kind == staging.PendingOverwrite && meta.BaseRev > 0 {
				entry.Kind = meta.Kind
				entry.BaseRev = meta.BaseRev
				entry.BaseResourceID = meta.BaseResourceID
				entry.DisableAutoResolveLWW = true
			}
		}
		if err := w.queue.Enqueue(entry); err != nil {
			unlock()
			return err
		}
		h.mu.Lock()
		h.lastStageSize = size
		h.stagedHist++
		h.retireDirtyLocked(stageGen)
		if h.wgen == stageGen {
			// A failed fence or enqueue must leave the chmod armed for retry.
			if h.modeAppliedImage == id {
				h.pendingMode, h.hasPendingMode = 0, false
			}
			h.stagedToCache = false
		}
		h.landed = true
		// This staging's image is now part of this handle's content: a later
		// write-cache staging of the same handle provably contains it (and only
		// it — never a foreign writer's generation, which the handle's buffer
		// was never composed over).
		h.supersededPendingGen = pendingGen
		h.supersededPendingPutGen = pendingGen
		h.supersededPendingSource = pendingGenQueue
		h.cacheLineageGen = 0
		// v1 publishStagedSnapshotLineageLocked: the staged snapshot becomes
		// this handle's content identity — the next staging parents on it.
		h.contentSnapshotID = snapshotID
		h.mu.Unlock()
		unlock()
		return nil
	}
}

// spillToShadow stages the buffer's complete image into the shadow store
// part-by-part with bounded memory (v1 large-file close staging). Parts are
// loaded, written, and evicted; RestorePart and OnPartFull keep the
// shadow as the buffer's authoritative backing from here on.
func (h *bufferingHandle) spillToShadow(st *staging.Staging, stagePath string, buf *writebuffer.WriteBuffer, baseRev int64, zeroBase, retainBuffer bool) error {
	partSize := buf.PartSize()
	if partSize <= 0 {
		return fmt.Errorf("writeback: spill without part size: %s", stagePath)
	}
	size := buf.Size()
	hadShadowBefore := st.Shadow.Has(stagePath)
	// Clear stale shadow bytes beyond any shrink watermark, or whenever this
	// buffer has no lazy base (`h.trunc`, or `zeroBase && buf.RemoteSize() == 0`)
	// and is not itself backed by the active shadow (`buf.RestorePart == nil`).
	// Checking `buf.RemoteSize() == 0` rather than `!st.Pending.HasPending`:
	//   - A co-open handle that lazy-loads untouched parts from an active pending
	//     shadow has `buf.RemoteSize() > 0` (via SeedRemote) AND pins that shadow
	//     (`ledgerShadowGen`), while ShadowStore.Truncate rotates any pinned
	//     generation into retired storage before truncating the fresh active file.
	//   - Conversely, if CancelPathPreserveLocal left a pending entry + shadow
	//     from an unlinked prior incarnation at stagePath, a new zero-base create
	//     has `buf.RemoteSize() == 0` and skips unloaded hole parts below, so it
	//     MUST truncate the leftover active shadow to 0 instead of publishing the
	//     previous incarnation's bytes inside sparse holes.
	if (h.trunc || (zeroBase && buf.RemoteSize() == 0)) && buf.RestorePart == nil {
		if st.Shadow.Size(stagePath) > 0 {
			if err := st.Shadow.Truncate(stagePath, 0, baseRev); err != nil {
				return err
			}
		}
		h.hasMinTrunc = false
		h.minTruncSize = 0
	} else if h.hasMinTrunc {
		if st.Shadow.Size(stagePath) > h.minTruncSize {
			if err := st.Shadow.Truncate(stagePath, h.minTruncSize, baseRev); err != nil {
				return err
			}
		}
		h.hasMinTrunc = false
		h.minTruncSize = 0
	}
	preLoopShadowSize := st.Shadow.Size(stagePath)
	// v1's spill wrote only the parts the writer touched: a one-byte
	// write at 2GiB+1 or an ftruncate(1GiB) never materialized 1-2GiB of
	// zeros on disk, keeping both disk blocks and ShadowStore.quotaBytes
	// proportional to actual written data. Note that WriteBuffer.Truncate
	// marks extended parts in dirtyParts even when unloaded: unloaded,
	// non-streamed parts at or beyond RemoteSize() are pure zero holes and
	// are served by the final st.Shadow.Truncate(stagePath, size, baseRev).
	remoteLimit := buf.RemoteSize()
	if h.trunc {
		remoteLimit = 0
	}
	streamed := buf.StreamedPartIndices()
	preEvicted := make(map[int]bool, len(streamed))
	for k, v := range streamed {
		if v {
			preEvicted[k] = true
		}
	}
	var deferredEvict []int
	rollbackPartialSpill := func() {
		if !hadShadowBefore {
			st.Shadow.Remove(stagePath)
		} else if preLoopShadowSize >= 0 && st.Shadow.Size(stagePath) > preLoopShadowSize {
			_ = st.Shadow.Truncate(stagePath, preLoopShadowSize, baseRev)
		}
	}
	for start := int64(0); start < size; start += partSize {
		partIdx := int(start / partSize)
		partNum := partIdx + 1
		if start >= remoteLimit && !buf.IsPartLoaded(partIdx) && (h.liveSpillFile == nil || !preEvicted[partIdx]) {
			continue
		}
		end := start + partSize
		if end > size {
			end = size
		}
		wasLoadedBeforeSpill := buf.IsPartLoaded(partIdx)
		// The image was admitted by Write; the spill cannot stage it without
		// these parts, so charge them past the budget instead of refusing the
		// close (a refusal left the file unclosable until other memory freed).
		if err := buf.ForceEnsurePartsForWrite(start, end-start); err != nil {
			rollbackPartialSpill()
			return err
		}
		data := buf.PartData(partNum)
		if int64(len(data)) < end-start {
			rollbackPartialSpill()
			return fmt.Errorf("writeback: spill short part %d of %s", partNum, stagePath)
		}
		if _, err := st.Shadow.WriteAt(stagePath, start, data[:end-start], baseRev); err != nil {
			rollbackPartialSpill()
			return err
		}
		if !retainBuffer {
			if preEvicted[partIdx] && !wasLoadedBeforeSpill {
				// RestorePart / liveSpillFile already holds this unmodified part on
				// disk; evicting immediately bounds spill memory while keeping it
				// recoverable on retry. Back-written preEvicted parts were already
				// loaded in memory and stay in deferredEvict until Truncate commits.
				buf.EvictPart(partIdx)
			} else {
				// ReleaseCleanPart drops newly-hydrated clean remote-backed parts
				// immediately (keeping multi-GiB spills O(1 part) in RAM), while
				// pre-spill resident parts (dirty or seeded clean without LoadPart)
				// stay until st.Shadow.Truncate succeeds below so rollback is lossless.
				if !wasLoadedBeforeSpill {
					buf.ReleaseCleanPart(partIdx)
				}
				deferredEvict = append(deferredEvict, partIdx)
			}
		}
	}
	if err := st.Shadow.Truncate(stagePath, size, baseRev); err != nil {
		rollbackPartialSpill()
		return err
	}
	// Switch the buffer's authoritative backing onto st.Shadow AFTER copying
	// any pre-close liveSpillFile parts into st.Shadow, then close the
	// temporary liveSpillFile so its disk blocks are reclaimed immediately.
	if !retainBuffer {
		for _, partIdx := range deferredEvict {
			buf.EvictPart(partIdx)
		}
		if h.liveSpillFile != nil {
			_ = h.liveSpillFile.Close()
			h.liveSpillFile = nil
		}
		sf, sq := h.takeSnapshotFileLocked()
		h.releaseSnapshotFile(sf, sq)
		buf.RestorePart = func(partNum int) ([]byte, error) {
			if h.unlinked {
				if pin := h.w.unlinkedShadowPinFor(h.path); pin != 0 {
					return restorePinnedShadowPart(st.Shadow, pin, buf, partNum)
				}
			}
			return restoreShadowPart(st.Shadow, h.path, buf, partNum)
		}
		buf.OnPartFull = func(partIdx int, data []byte) {
			if _, err := st.Shadow.WriteAt(h.path, int64(partIdx)*partSize, data, baseRev); err != nil {
				safeLogPrintf("writeback: shadow spill of part %d for %s failed: %v", partIdx, h.path, err)
				return
			}
			buf.EvictPart(partIdx)
		}
	}
	return nil
}

func restorePinnedShadowPart(store *staging.ShadowStore, pin staging.PinGen, wb *writebuffer.WriteBuffer, partNum int) ([]byte, error) {
	partSize := wb.PartSize()
	if store == nil || pin == 0 || wb == nil || partNum < 1 || partSize <= 0 {
		return nil, fmt.Errorf("invalid pinned shadow part restore")
	}
	start := int64(partNum-1) * partSize
	end := start + partSize
	if total := wb.Size(); total > 0 && end > total {
		end = total
	}
	if end <= start {
		return nil, fmt.Errorf("empty pinned shadow part %d", partNum)
	}
	buf := make([]byte, end-start)
	n, err := store.ReadAtGen(pin, start, buf)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	if int64(n) != end-start {
		return nil, fmt.Errorf("pinned shadow part %d short read n=%d want=%d", partNum, n, end-start)
	}
	return buf, nil
}

// restoreShadowPart re-reads one evicted buffer part from the shadow (v1
// restoreWriteBufferPartFromShadow). partNum is 1-based.
func restoreShadowPart(store *staging.ShadowStore, path string, wb *writebuffer.WriteBuffer, partNum int) ([]byte, error) {
	partSize := wb.PartSize()
	if store == nil || wb == nil || partNum < 1 || partSize <= 0 {
		return nil, fmt.Errorf("invalid shadow part restore")
	}
	start := int64(partNum-1) * partSize
	end := start + partSize
	if total := wb.Size(); total > 0 && end > total {
		end = total
	}
	if end <= start {
		return nil, fmt.Errorf("empty shadow part %d", partNum)
	}
	buf := make([]byte, end-start)
	n, err := store.ReadAt(path, start, buf)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	if int64(n) != end-start {
		return nil, fmt.Errorf("shadow part %d short read n=%d want=%d", partNum, n, end-start)
	}
	return buf, nil
}

// commitLocked publishes the buffered image per policy: with a staging
// ledger and the async policy it stages and enqueues (returning before
// the remote commit); otherwise it uploads inline with compare-and-set
// and revision-conflict retries. An unlinked handle never commits — the
// anonymous fd's data dies at Release (semantics).
func (h *bufferingHandle) commitLocked(ctx context.Context) error {
	h.mu.Lock()
	closed := h.closed
	h.mu.Unlock()
	if closed {
		return nil
	}
	// The #1023 fence for the inline-commit track (no write cache): the
	// commit's CAS base is the CURRENT remote revision — composing with
	// the file's newest state first is what keeps a foreign append from
	// being silently overwritten by an older local image.
	if h.appendParticipant() {
		image, landedRev, err := h.w.fenceRefreshAppendBase(ctx, h)
		if err != nil {
			return err
		}
		if image != nil {
			h.mu.Lock()
			if h.closed || h.buf == nil {
				h.mu.Unlock()
				return nil
			}
			if !h.unlinked && (landedRev > h.baseRev || !bytes.Equal(image, h.buf.Bytes())) {
				if err := h.adoptAppendImageLocked(image, landedRev); err != nil {
					h.mu.Unlock()
					return err
				}
			}
			h.mu.Unlock()
		}
	}
	if h.w.rolledBack.Load() {
		h.mu.Lock()
		readOnly := !h.isWritableCapableLocked() && !h.dirty && !h.hasPendingMode
		h.mu.Unlock()
		if readOnly {
			return nil
		}
		return errLayerRolledBack
	}
	h.mu.Lock()
	unlinked, closed := h.unlinked, h.closed
	h.mu.Unlock()
	if closed {
		return nil
	}
	if unlinked {
		h.mu.Lock()
		h.dirty = false
		h.visTrunc = false
		if h.buf != nil {
			h.buf.ClearDirty()
		}
		h.mu.Unlock()
		return nil
	}
	// A truncation-at-open materializes its empty dirty buffer lazily; the
	// write-less close still publishes size 0 (ZeroBase).
	h.mu.Lock()
	truncPending := h.trunc && h.buf == nil
	h.mu.Unlock()
	if truncPending {
		if err := h.ensureBuffer(ctx); err != nil {
			return err
		}
	}
	h.mu.Lock()
	if h.closed || !h.dirty || h.buf == nil {
		retryMode := !h.closed && h.retryMode
		h.mu.Unlock()
		if retryMode {
			return h.applyPendingMode(ctx)
		}
		return nil
	}
	reserved := h.create.ownsReservation()
	h.mu.Unlock()
	if err := h.finishStreaming(ctx); err != nil {
		return err
	}
	// An image the extent rules would promote must reach the QUEUE at any
	// durability policy — write-sync and close-sync included. Those paths
	// previously fell straight through to the classic inline/multipart
	// publication, so a promotion-sized fresh file never became extent on
	// them. Staging there and waiting for the landing keeps the policy's
	// synchronous contract while still routing through the extent branch.
	if !reserved && h.w.queue != nil && h.w.opts.Staging != nil && h.extentRoutesImage() {
		if err := h.stageAndEnqueue(ctx); err != nil {
			return err
		}
		if h.w.opts.Policy != PolicyWriteBack {
			// The synchronous policies promise remote durability here, so a
			// terminally failed upload must be reported rather than read as
			// idle.
			return h.waitQueuedCommit(ctx)
		}
		return nil
	}
	if h.w.opts.Policy == PolicyWriteBack && h.w.queue != nil && h.w.opts.Staging != nil {
		// Large images stage through the shadow spill path (bounded memory)
		// and land asynchronously — v1 never materialized a large image for
		// the whole-image tracks (a sparse 2GiB pwrite OOM-killed small
		// hosts), and close(2) returned after the local durable stage.
		return h.stageAndEnqueue(ctx)
	}
	h.inlineCommitMu.Lock()
	defer h.inlineCommitMu.Unlock()
	h.mu.Lock()
	if h.closed || h.unlinked || !h.dirty || h.buf == nil {
		h.mu.Unlock()
		return nil
	}
	patchGen := h.wgen
	h.mu.Unlock()
	// Commit dispatch: a partial edit of an existing large file patches
	// only the dirty parts (the server copies the rest from the current
	// object); everything else falls through to the full-write path.
	if _, attempted, perr := h.commitPatched(ctx); attempted {
		if perr != nil {
			return perr
		}
		h.mu.Lock()
		h.dirty = false
		h.visTrunc = false
		h.buf.ClearDirty()
		h.landed = true
		h.isNew = false
		h.recordLandedGenLocked(patchGen)
		size := h.buf.Size()
		h.mu.Unlock()
		// only sync-durability policies arm the post-commit bypass —
		// writeback's async commits never did, and arming them turns every
		// following clean reader DIRECT_IO.
		if h.w.opts.Policy == PolicyWriteSync || h.w.opts.Policy == PolicyCloseSync {
			h.w.armBypass(h.path, 0, size, "sync-commit")
		}
		// A patch reply carries no revision; caches invalidate without a
		// read-cache seed, and open exclusive append handles must fall back
		// to the remote fence because w.landed has no entry for this landing.
		h.w.landedClearEpoch.Add(1)
		h.w.invalidateRev(h.path, 0, size)
		// This publication SUCCEEDED, so a failure remembered for an earlier
		// publication of the same name must not keep surfacing: the PATCH
		// path does not reach landedAt (it has no revision to report), and a
		// Sync after a recovering edit would otherwise return EIO despite
		// the bytes having landed.
		if h.w.queue != nil {
			h.w.queue.ClearPathCommitErr(h.path)
		}
		return h.applyPendingMode(ctx)
	}
	return h.commitInline(ctx)
}

// commitPatched lands a partial edit of an existing large file as a
// part-level patch: only the dirty parts transfer, the server copies the
// rest from the current object. It reports attempted=false when the
// dispatch does not apply — a small file (direct PUT lands it inline), a
// fresh create or a growth past the original (no object to copy from), an
// active part stream (its own finish path), or an observed non-patchable
// storage class — leaving the caller the full-write path.
func (h *bufferingHandle) commitPatched(ctx context.Context) (rev int64, attempted bool, err error) {
	threshold := h.w.opts.Client.CachedSmallFileThreshold()
	h.mu.Lock()
	size := h.buf.Size()
	directPUT := size == 0 || (threshold > 0 && size < threshold)
	// Classic PATCH has no inode precondition. Publish a pending chmod's
	// image through the identity-bound whole-file path instead.
	applicable := !directPUT && threshold > 0 && !h.isNew && h.overwriteModeResourceLocked() == "" &&
		h.baseSize >= threshold && size <= h.baseSize &&
		h.storageClass != client.StorageTypeDB9 &&
		(h.stream == nil || !h.stream.Started())
	var dirty []int
	var snapshots map[int][]byte
	var partSize int64
	patchPath := h.path
	if applicable {
		dirty = h.buf.DirtyPartNumbers()
		if len(dirty) > 0 {
			applicable = true
			snapshots = make(map[int][]byte, len(dirty))
			partSize = h.buf.PartSize()
			for _, pn := range dirty {
				start := int64(pn-1) * partSize
				if start >= size {
					continue
				}
				data := make([]byte, min(partSize, size-start))
				if _, err := h.buf.CopyRange(start, data); err != nil {
					h.mu.Unlock()
					return 0, true, err
				}
				snapshots[pn] = data
			}
		} else {
			applicable = false
		}
	}
	h.mu.Unlock()
	if !applicable {
		return 0, false, nil
	}
	// Read after the applicability gate and outside h.mu: the loss bound may hit
	// the disk, and a non-applicable write must not pay for it.
	patchBoundGen := uint64(0)
	if h.w.wbCache != nil {
		if meta, ok := h.w.wbCache.GetMeta(patchPath); ok && meta != nil {
			// Generation, not PutGen: in-place metadata updates bump it above the
			// payload generation the loss record is stamped with.
			patchBoundGen = meta.Generation
		}
		patchBoundGen = h.w.wbCache.LossGenerationBound(patchPath, patchBoundGen)
	}
	rp := h.w.remotePath(patchPath)
	expected := int64(0)
	if st, serr := h.w.opts.Client.StatCtx(ctx, rp); serr == nil {
		expected = st.Revision
		if st.StorageType != "" {
			h.mu.Lock()
			h.storageClass = st.StorageType
			h.mu.Unlock()
			if st.StorageType == client.StorageTypeDB9 {
				return 0, false, nil
			}
		}
	} else if client.IsNotFound(serr) {
		// The object vanished; the full-write path recreates it.
		return 0, false, nil
	} else {
		return 0, false, mapErr(serr)
	}
	var landedResourceID string
	ctx = client.WithCompletedResourceSink(ctx, &landedResourceID)
	perr := h.w.opts.Client.PatchFile(ctx, rp, size, dirty,
		func(partNumber int, partSize int64, origData []byte) ([]byte, error) {
			if d, ok := snapshots[partNumber]; ok {
				return d, nil
			}
			return origData, nil
		},
		nil,
		client.WithPartSize(partSize),
		client.WithExpectedRevision(expected),
	)
	if perr != nil {
		if client.IsUnsupportedStorageTargetErr(perr) {
			// Observed: this object does not accept partial updates;
			// remember the class and land the edit as a full write.
			h.mu.Lock()
			h.storageClass = client.StorageTypeDB9
			h.mu.Unlock()
			return 0, false, nil
		}
		return 0, true, mapErr(perr)
	}
	// A chmod may have joined the unbound patch during upload.
	h.mu.Lock()
	if id := h.overwriteModeResourceLocked(); id != "" && id != landedResourceID {
		h.mu.Unlock()
		return 0, true, client.ErrResourceMismatch
	}
	h.storageClass = client.StorageTypeS3
	h.mu.Unlock()
	// The patched image is published: a loss record for the name is superseded
	// up to the generation this patch covers (a newer loss survives).
	h.w.wbCache.ClearViewLossIfGeneration(patchPath, patchBoundGen)
	return 0, true, nil
}

// maybeArmStreaming ports the streaming-upload arming: sequential writes
// on large existing files (beyond the preload cap, no local base) upload
// parts in parallel while the write stream continues. Parts flow through
// WriteBuffer.OnPartFull; FinishStreaming publishes at the commit boundary.
func (h *bufferingHandle) maybeArmStreaming() error {
	if h.streamArmed || h.isNew || h.w.opts.Policy == PolicyWriteSync || h.forceSync {
		return nil
	}
	h.streamArmed = true
	// Streaming stays size-driven. The budget only decides whether the base is
	// preloaded whole or stays lazy; re-checking it here would arm streaming
	// for a file whose base is ALREADY resident (preloaded bytes are charged),
	// and a streamed commit uploads only parts submitted through OnPartFull
	// plus dirty parts — it would silently omit the untouched preloaded ones.
	if h.baseSize <= h.w.preload {
		return nil // small files buffer whole
	}
	h.stream = NewStreamUploader(h.w.opts.Client, h.path, h.baseRev, h.w.root)
	h.buf.OnPartFull = func(partIdx int, data []byte) {
		if h.stream != nil {
			// onDone releases the buffered part once the parallel upload
			// finishes (memory model: O(in-flight parts)).
			part := partIdx
			onDone := func(done int) { h.buf.EvictPart(done) }
			ctx, cancel := context.WithTimeout(context.Background(), uploadTimeout)
			defer cancel()
			_ = h.stream.SubmitPart(ctx, part+1, data, onDone)
		}
	}
	return nil
}

// maybeSpillLivePartsLocked bounds Go heap usage to commitInlineStreamThreshold
// (64 MiB) during large buffered writes before Flush/Release — even when Linux
// FUSE worker goroutines deliver 128 KiB writes slightly out of offset order
// (which disables WriteBuffer.sequential and OnPartFull). Caller holds h.mu.
func (h *bufferingHandle) maybeSpillLivePartsLocked(currentOff int64) {
	if h.w.opts.Policy == PolicyWriteSync || h.forceSync || h.stream != nil {
		return
	}
	buf := h.buf
	if buf == nil || buf.MemoryUsage() < commitInlineStreamThreshold {
		return
	}
	partSize := buf.PartSize()
	if partSize <= 0 {
		return
	}
	if h.liveSpillFile == nil {
		if buf.RestorePart != nil {
			// Already backed by st.Shadow (post-Flush/Sync): spill resident
			// parts directly to st.Shadow if Staging is present.
			if h.w.opts.Staging != nil && h.w.opts.Staging.Shadow != nil {
				st := h.w.opts.Staging
				baseRev := h.baseRev
				skipIdx := int(currentOff / partSize)
				buf.SpillResidentParts(skipIdx, func(partIdx int, partData []byte) bool {
					_, err := st.Shadow.WriteAt(h.path, int64(partIdx)*partSize, partData, baseRev)
					return err == nil
				})
			}
			return
		}
		spillDir := ""
		if h.w.opts.Staging != nil && h.w.opts.Staging.Shadow != nil {
			spillDir = h.w.opts.Staging.Shadow.Dir()
		}
		if spillDir == "" {
			return
		}
		f, err := os.CreateTemp(spillDir, "wb-live-*")
		if err != nil {
			return
		}
		_ = os.Remove(f.Name())
		h.liveSpillFile = f
		buf.RestorePart = func(partNum int) ([]byte, error) {
			start := int64(partNum-1) * partSize
			end := start + partSize
			if sz := buf.Size(); end > sz {
				end = sz
			}
			if end <= start {
				return nil, nil
			}
			out := make([]byte, end-start)
			_, rerr := f.ReadAt(out, start)
			if rerr != nil && !errors.Is(rerr, io.EOF) {
				return nil, rerr
			}
			return out, nil
		}
	}
	f := h.liveSpillFile
	skipIdx := int(currentOff / partSize)
	buf.SpillResidentParts(skipIdx, func(partIdx int, partData []byte) bool {
		_, werr := f.WriteAt(partData, int64(partIdx)*partSize)
		return werr == nil
	})
}

// finishStreaming publishes the streamed multipart image (// FinishStreaming at the commit boundary); non-streamed handles fall back
// to the whole-image path.
func (h *bufferingHandle) finishStreaming(ctx context.Context) error {
	h.mu.Lock()
	stream := h.stream
	h.stream = nil
	if h.buf != nil {
		h.buf.OnPartFull = nil
	}
	h.mu.Unlock()
	if stream == nil || !stream.Started() {
		return nil
	}
	h.mu.Lock()
	size := int64(0)
	var dirtyParts map[int][]byte
	expectedRes := h.overwriteModeResourceLocked()
	if h.buf != nil {
		size = h.buf.Size()
		dirtyParts = h.buf.DirtyStreamedParts()
	}
	h.mu.Unlock()
	var landedResourceID string
	ctx = client.WithExpectedResource(ctx, expectedRes)
	if err := stream.FinishStreaming(client.WithCompletedResourceSink(ctx, &landedResourceID), size, 0, nil, dirtyParts); err != nil {
		return err
	}
	return h.acceptUploadResource(expectedRes, landedResourceID)
}

type writeCacheSnapshot struct {
	wgen uint64
}

// stageToWriteCache writes the buffered image into the .dat/.meta cache
// (small-stage) and clears the in-memory buffer's dirty state. A nil result
// means no image was staged; a snapshot remains valid after buffer invalidation.
// stageDurability selects the .dat/.meta snapshot's crash cost at the
// staging boundary, restoring v1's close-path budget: v1 paid two barriers
// (durable shadow Sync + WAL fsync) and wrote the write-back snapshot
// cache itself NoSync.
type stageDurability uint8

const (
	// stageFullDurable fsyncs each file and its directory rename — four
	// barriers. For boundaries where the pair is the only durable authority
	// (close-sync's flush, which owes remote durability at close(2) right
	// after, and Release's final-image refresh).
	stageFullDurable stageDurability = iota
	// stageV1Ladder is v1's close-path cost scaled to this track's pair:
	// both files' contents fsynced plus one directory fsync — three
	// barriers instead of four. Lazy staging deliberately does NOT reach
	// this tier: on this track the snapshot is the payload's only durable
	// copy and nothing syncs it later (the background WAL syncer doesn't
	// cover cache files), so a NoSync branch would turn the configured
	// --writeback-sync-window into an unbounded power-loss window whenever
	// the async upload is slow or unavailable. Lazy staging keeps
	// governing the ledger track exactly as before.
	stageV1Ladder
)

// putWriteCacheSnapshot writes the .dat/.meta snapshot at the selected
// durability: the v1 ladder uses the three-barrier stage put (both file
// contents + one directory sync); full durability keeps the four-barrier
// put for the boundaries where the pair is the only authority.
func (w *Writeback) putWriteCacheSnapshot(meta staging.WriteBackMeta, image []byte, dur stageDurability) (uint64, error) {
	syncMode := staging.CacheSyncFull
	if dur == stageV1Ladder {
		syncMode = staging.CacheSyncDirOnce
		if w.lazy {
			syncMode = staging.CacheSyncNone
		}
	}
	return w.wbCache.PutSnapshot(meta, image, syncMode)
}

func (h *bufferingHandle) wakeStageNameWaitersLocked() {
	if h.stageNameChanged != nil {
		close(h.stageNameChanged)
		h.stageNameChanged = nil
	}
}

// lockLinkedStagePath returns no lock once unlink makes this handle anonymous.
// A replacement's uploader may hold the old name lock throughout a remote PUT.
func (h *bufferingHandle) lockLinkedStagePath() (string, func()) {
	for {
		h.w.notifyTestGate("stage:pathLock")
		h.mu.Lock()
		if h.unlinked || h.closed {
			h.mu.Unlock()
			return "", nil
		}
		path := h.path
		lock := h.w.pathLocks.forPath(path)
		select {
		case lock <- struct{}{}:
			h.mu.Unlock()
			return path, lock.unlock
		default:
		}
		if h.stageNameChanged == nil {
			h.stageNameChanged = make(chan struct{})
		}
		changed := h.stageNameChanged
		h.mu.Unlock()
		select {
		case <-changed:
			continue
		case lock <- struct{}{}:
		}
		h.mu.Lock()
		valid := !h.unlinked && !h.closed && h.path == path
		h.mu.Unlock()
		if valid {
			return path, lock.unlock
		}
		lock.unlock()
	}
}

func (h *bufferingHandle) stageToWriteCache(ctx context.Context, dur stageDurability) (*writeCacheSnapshot, error) {
	h.mu.Lock()
	anonymousOrClosed := h.unlinked || h.closed
	h.mu.Unlock()
	if anonymousOrClosed {
		return nil, nil
	}
	// The #1023 fence for the writeback-cache track (close-sync and the
	// small-file write-back flush both stage here): compose with the
	// file's newest state before this staging refreshes the CAS base —
	// adopting a foreign revision without its bytes would let the
	// conditional PUT overwrite a concurrent append.
	if h.appendParticipant() {
		image, landedRev, err := h.w.fenceRefreshAppendBase(ctx, h)
		if err != nil {
			return nil, err
		}
		if image != nil {
			h.mu.Lock()
			if h.unlinked || h.closed || h.buf == nil {
				h.mu.Unlock()
				return nil, nil
			}
			if landedRev > h.baseRev || !bytes.Equal(image, h.buf.Bytes()) {
				if err := h.adoptAppendImageLocked(image, landedRev); err != nil {
					h.mu.Unlock()
					return nil, err
				}
			}
			h.mu.Unlock()
		}
	}
	path, unlock := h.lockLinkedStagePath()
	if unlock == nil {
		return nil, nil
	}
	defer unlock()
	hasPending := h.w.opts.Staging != nil && h.w.opts.Staging.Pending.HasPending(path)
	siblings := h.stageSiblings(path, pendingGenCache)
	h.mu.Lock()
	if h.unlinked || h.closed {
		h.mu.Unlock()
		return nil, nil
	}
	// A pending upload for a reused name belongs to its new handle.
	if hasPending {
		h.mu.Unlock()
		return nil, errWriteCacheBypass
	}
	if dur == stageV1Ladder && !h.dirty {
		h.mu.Unlock()
		return nil, nil
	}
	// Captured under h.mu, and re-checked after the materialization below: the
	// create-only path must see the state the publish callbacks would have set.
	isNew := h.isNew
	if h.buf == nil {
		if !h.isNew {
			h.mu.Unlock()
			return nil, nil
		}
		if h.landed {
			// The handle's image already landed (a streamed inline commit, or a
			// queue landing that published it). Materializing the empty buffer
			// now would stage a zero-byte image over the real content — the same
			// reason Release keys its empty materialization on landed — and if it
			// landed it would truncate the file; if it did not, it stranded a
			// bogus pending entry that failed the unmount drain.
			h.mu.Unlock()
			return nil, nil
		}
		// An O_CREAT claim that never wrote stages as a zero-byte image
		// (v1 createEmptyHandleRemote): its existence must land at the
		// durability boundary, not only at Release.
		//
		// Materialize under h.mu: acknowledgeUploadedCreate and
		// completeStagedLanding retire an empty create using only h.mu, so
		// dropping it across ensureBuffer would let one of them publish this
		// handle's image and then have a 0-byte PendingNew staged over it.
		if err := h.ensureBufferLocked(ctx); err != nil {
			h.mu.Unlock()
			return nil, err
		}
		if h.unlinked || h.closed || h.buf == nil || h.landed {
			h.mu.Unlock()
			return nil, nil
		}
		isNew = h.isNew
	}
	// A promotion-sized EXTENT image must bypass the small-file write-cache
	// track at whatever cutoff the extent rules name — not only at the fixed
	// 10 MiB one. With a server inline threshold below 10 MiB (50 KiB by
	// default) a 100 KiB image would otherwise ride the write cache and land
	// as classic multipart, never reaching the extent queue. The extent
	// decision is the more specific rule, so it wins in either direction.
	size := h.buf.Size()
	promoteToExtent := h.w.extentRouteAllowed(path, size)
	if size >= commitInlineStreamThreshold || promoteToExtent {
		h.mu.Unlock()
		return nil, errWriteCacheBypass
	}
	if h.w.wbCacheMaxBytes > 0 && h.w.wbCache != nil && h.w.wbCache.PendingBytes()+size > h.w.wbCacheMaxBytes && !h.w.wbCache.HasMeta(path) {
		h.mu.Unlock()
		return nil, errWriteCacheBypass
	}
	if err := h.buf.LoadMissingParts(); err != nil {
		h.mu.Unlock()
		return nil, err
	}
	image := h.buf.Bytes()
	snapshot := &writeCacheSnapshot{wgen: h.wgen}
	baseRev := h.baseRev
	snap := h.stageModeLocked()
	baseID := h.resourceID
	// Read the supersession fence in the SAME lock window that captured the
	// image: it describes this handle's content, not whatever staging happens
	// to be registered at the path when the meta is written.
	supersedesGen := h.supersededPendingGen
	supersedesSource := h.supersededPendingSource
	cacheLineage := h.cacheLineageGen
	cacheAncestors := append([]uint64(nil), h.cacheAncestorGens...)
	if supersedesSource == pendingGenCache {
		cacheAncestors = mergeCacheAncestorGens(cacheAncestors, supersedesGen)
	}
	h.mu.Unlock()
	if isNew {
		baseRev = 0
	} else {
		// No watermark advancement here, by design. Even a byte-carrying
		// landed record cannot prove THIS buffer derives from its revision:
		// a prefix match is not lineage (a handle over the pre-truncation
		// image of a landing that shrank the file passes the prefix test,
		// and adopting the landing's revision would let its upload restore
		// the truncated-away bytes without ever surfacing a 409). A handle
		// that produced a landing has its own base set at that boundary;
		// every other handle keeps its open-time base, stages against it,
		// and lets the conflict path decide (the repair there IS byte-
		// exact, on the uploader's own payload). While the event stream is
		// UNVERIFIED the table proves nothing anyway — an unobserved
		// foreign delete+recreate may sit above the recorded incarnation.
		if baseRev <= 0 {
			// Lineage is MISSING: a second writable open of a live writer's
			// path answers Attr.Rev 0 (#984 stat visibility zeroes the
			// revision), so the handle carries no base and neither the
			// open-time probe nor the watermark can recover one. v1
			// discovered the authoritative revision at exactly this seam
			// ("If BaseRev is still 0... fetch the authoritative revision");
			// without it the writeback tier strands the entry (a
			// PendingOverwrite without a base is rejected before upload,
			// and recovery skips it) while close-sync degrades to an
			// UNCONDITIONAL put that overwrites even a known-foreign row.
			// One remote HEAD, only on this rare lineage-less path — and a
			// failed or unusable discovery must not stage: persisting an
			// unguarded PendingOverwrite would route close-sync through
			// that same unconditional fallback. Only an unbound image
			// can stage as a fresh create on a 404.
			st, serr := h.w.opts.Client.StatCtx(ctx, h.w.remotePath(path))
			if snap.hasMode && overwriteTargetChanged(baseID, st, serr) {
				return nil, client.ErrResourceMismatch
			}
			switch {
			case serr == nil && st != nil && st.Revision > 0:
				h.mu.Lock()
				h.baseRev = st.Revision
				if h.resourceID == "" {
					h.resourceID = st.ResourceID
				}
				h.mu.Unlock()
				baseRev = st.Revision
			case serr == nil:
				// A stat without a usable revision (header missing or
				// unparsable) is an unusable answer, not a success: staging
				// anyway would silently skip both the local snapshot and
				// the remote write below while reporting success.
				return nil, fs.ErrUnsupported
			case client.IsNotFound(serr):
				isNew = true
				baseRev = 0
			default:
				return nil, serr
			}
		}
	}
	h.mu.Lock()
	if h.unlinked || h.closed {
		h.mu.Unlock()
		return nil, nil
	}
	resourceID := h.resourceID
	h.mu.Unlock()
	kind := staging.PendingOverwrite
	if isNew {
		kind = staging.PendingNew
		resourceID = ""
	}
	// supersedesGen was read under the image-capture lock above: the staged
	// image composed over every pending generation this handle's content
	// actually includes — recorded when the handle staged through the queue
	// or materialized a pending image on open. It is deliberately NOT a fresh
	// Pending.Generation read here, because a writer that staged a newer
	// generation after the capture would otherwise be stamped as superseded
	// by an image that never contained its bytes.
	// The write cache is LOCAL-path keyed; the uploader maps to the
	// remote name itself (a remote key here made every subtree mount's
	// upload silently no-op — the git-ops clone's config.lock never
	// landed).
	wbGen, err := h.w.putWriteCacheSnapshot(staging.WriteBackMeta{
		Path: path, Kind: kind, BaseRev: baseRev, BaseResourceID: resourceID,
		Mode: snap.mode, HasMode: snap.hasMode,
		CacheLineageGen: cacheLineage, CacheAncestorGens: cacheAncestors,
	}, image, dur)
	if err != nil {
		return nil, err
	}
	if err := h.bindStagedImage(path, stagedImageID{pendingGenCache, wbGen}, snap, siblings); err != nil {
		return nil, err
	}
	if supersedesSource == pendingGenQueue {
		if supersedesGen != 0 {
			h.w.wbCache.MarkSupersedesPendingGen(path, supersedesGen, wbGen)
		}
		// A queue-derived handle can later stage its buffer into the cache.
		// That cache image is now its own newest content: keep the queue
		// supersession marker, but remember the cache generation so the cache
		// upload's ack still advances the handle.
		h.mu.Lock()
		h.cacheLineageGen = wbGen
		h.cacheAncestorGens = mergeCacheAncestorGens(h.cacheAncestorGens, wbGen)
		h.mu.Unlock()
	} else {
		// Cache lineage is a separate generation space from the pending
		// index. The put persisted the root in the same meta write (no
		// extra fsync); never stamp it into SupersedesPendingGen, or the
		// uploader would retire a pending-index conflict marker it never
		// owned.
		lineage := cacheLineage
		if lineage == 0 {
			lineage = wbGen
		}
		h.mu.Lock()
		if h.cacheLineageGen == 0 {
			h.cacheLineageGen = lineage
		}
		// The staged image is now this handle's content; its next stage
		// composes over this generation, and an ack for this image must
		// advance the handle even though the cache lineage root is older.
		h.supersededPendingGen = wbGen
		h.supersededPendingSource = pendingGenCache
		h.cacheAncestorGens = mergeCacheAncestorGens(cacheAncestors, wbGen)
		h.mu.Unlock()
	}
	// v1 seeded the read cache with the staged image at the flush
	// boundary: readers during the async landing serve these bytes instead
	// of racing the staging's publication against the stale remote.
	if h.w.pendingSeeder != nil {
		h.w.pendingSeeder(path, image)
	}
	h.mu.Lock()
	if !h.unlinked && !h.closed {
		h.stagedCacheGen = wbGen
		h.stagedCacheWgen = snapshot.wgen
		if dur == stageV1Ladder {
			h.stagedToCache = true
		}
	}
	h.retireDirtyLocked(snapshot.wgen)
	h.mu.Unlock()
	return snapshot, nil
}

// applyPendingMode publishes a deferred chmod once the image it describes
// has landed. A failed chmod can be retried without republishing the bytes.
func (h *bufferingHandle) applyPendingMode(ctx context.Context) error {
	h.modeMu.Lock()
	defer h.modeMu.Unlock()
	h.mu.Lock()
	if !h.hasPendingMode || h.unlinked {
		h.mu.Unlock()
		return nil
	}
	mode, seq, byInode := h.pendingMode, h.modeSeq, h.pendingModeByInode
	path, resourceID := h.path, h.resourceID
	h.mu.Unlock()
	if err := h.w.setRemoteMode(ctx, path, resourceID, mode, byInode); err != nil {
		h.mu.Lock()
		if h.modeSeq == seq {
			h.retryMode = true
		}
		h.mu.Unlock()
		return mapErr(err)
	}
	h.clearPendingMode(seq)
	return nil
}

type pathLock chan struct{}

func (m pathLock) unlock() { <-m }

func (l *stripedLocks) forPath(path string) pathLock {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.m == nil {
		l.m = make(map[string]pathLock)
	}
	m := l.m[path]
	if m == nil {
		m = make(pathLock, 1)
		l.m[path] = m
	}
	return m
}

func (l *stripedLocks) lock(path string) func() {
	m := l.forPath(path)
	m <- struct{}{}
	return m.unlock
}

func (l *stripedLocks) tryLock(path string) (func(), bool) {
	m := l.forPath(path)
	select {
	case m <- struct{}{}:
		return m.unlock, true
	default:
		return nil, false
	}
}

// extentRoutesImage reports whether THIS handle's current image is one the
// extent rules would promote.
func (h *bufferingHandle) extentRoutesImage() bool {
	h.mu.Lock()
	size := int64(0)
	if h.buf != nil {
		size = h.buf.Size()
	}
	path := h.path
	h.mu.Unlock()
	return h.w.extentRouteAllowed(path, size)
}

// extentRouteAllowed reports whether the extent rules would promote an image
// of this size at this path, independent of whether the caller can route it.
// Used by the write-cache bypass decision, which must not send a
// promotion-sized image down the classic track just because it is below the
// fixed 10 MiB inline-stream threshold.
func (w *Writeback) extentRouteAllowed(path string, size int64) bool {
	if !w.opts.ExtentTakeover || size <= 0 {
		return false
	}
	if len(w.extentGlobs) > 0 && matchExtentPattern(w.extentGlobs, path) {
		return size >= w.extentMatchCutoff
	}
	return w.opts.ExtentMinSize > 0 && size >= w.opts.ExtentMinSize
}

// matchExtentPattern reports whether path matches any compiled extent
// glob. Globs match the whole path; a trailing /* covers subtrees.
func matchExtentPattern(globs []globMatcher, path string) bool {
	for _, g := range globs {
		if g(path) {
			return true
		}
	}
	return false
}

// compileExtentGlobs compiles the profile's [extent] patterns with the
// SAME filter the extent plane uses for its fresh-create claims
// (pathfilter over canonicalized, root-relative paths), so the write
// plane's promotion decision can never disagree with the plane's
// create-time decision.
type globMatcher func(path string) bool

// hasSegmentPattern reports whether any raw pattern is a single-segment
// (no '/') glob — those also match by basename at any depth.
func hasSegmentPattern(patterns []string) bool {
	for _, raw := range patterns {
		raw = strings.TrimSpace(raw)
		if raw != "" && !strings.Contains(raw, "/") {
			return true
		}
	}
	return false
}

func compileExtentGlobs(patterns []string) []globMatcher {
	// An EMPTY pattern list must stay empty: the caller's hybrid routing
	// (size-cutoff promotion) keys on len(globs) == 0, and a vacuous
	// matcher here would disable default-mount promotion entirely.
	if len(pathfilter.CompileAll(patterns)) == 0 && !hasSegmentPattern(patterns) {
		return nil
	}
	compiled := pathfilter.CompileAll(patterns)
	// A single-segment pattern (no '/') also matches by BASENAME at any
	// depth: the profile's [extent] globs follow the suite's contract
	// that "*.db" covers mix/a.db, while a pathfilter segment never
	// crosses a separator.
	var names []string
	for _, raw := range patterns {
		raw = strings.TrimSpace(raw)
		if raw == "" || strings.Contains(raw, "/") {
			continue
		}
		names = append(names, raw)
	}
	return []globMatcher{func(path string) bool {
		cleaned, err := pathutil.Canonicalize(path)
		if err != nil {
			return false
		}
		cleaned = strings.TrimPrefix(cleaned, "/")
		for _, p := range compiled {
			if p.MatchCanonical(cleaned) {
				return true
			}
		}
		base := pathutil.BaseName(cleaned)
		for _, n := range names {
			if ok, _ := filepath.Match(n, base); ok {
				return true
			}
		}
		return false
	}}
}

// lockRenamePaths takes both pathname locks in a stable (lexicographic) order,
// matching the queue's batch committer, so same-path staging and commits are
// excluded for the duration and two renames cannot deadlock.
func (w *Writeback) lockRenamePaths(a, b string) func() {
	if a == b {
		return w.pathLocks.lock(a)
	}
	first, second := a, b
	if second < first {
		first, second = second, first
	}
	u1 := w.pathLocks.lock(first)
	u2 := w.pathLocks.lock(second)
	return func() {
		u2()
		u1()
	}
}

// sizeForAttr reports the handle's current logical size for an attribute
// reply.
func (h *bufferingHandle) sizeForAttr() int64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.buf != nil {
		return h.buf.Size()
	}
	return h.baseSize
}
