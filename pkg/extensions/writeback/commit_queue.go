package writeback

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
	"github.com/mem9-ai/drive9/pkg/mountpath"
)

const (
	zeroTruncateCommitQueueDelay = 50 * time.Millisecond
	defaultCommitBatchMaxItems   = 64
	defaultCommitBatchMaxBytes   = client.MaxBatchWriteBytes
)

// shadowSpillCompareChunk bounds memory during the streaming idempotency
// comparison of large ShadowSpill files in conflict auto-resolve.
const shadowSpillCompareChunk = 8 << 20

var errCommitPostUpload = errors.New("commit post-upload step failed")

var errCommitPayloadStale = errors.New("commit payload generation is stale")

// CommitEntry represents a pending remote commit.
type CommitEntry struct {
	Path                 string
	Inode                uint64
	MutationSeq          uint64
	BaseRev              int64  // revision when we started editing
	BaseResourceID       string // inode when we started editing, independent of the upload reply
	Size                 int64
	Kind                 staging.PendingKind
	ShadowSpill          bool // true when data is only in shadow file (auto-resolve would OOM)
	Mode                 uint32
	HasMode              bool
	CoalesceZeroTruncate bool
	// PayloadBaseRev is the revision that the local bytes were derived from.
	// It is intentionally separate from BaseRev (the CAS revision sent to the
	// server): a stale writeback entry must never pair rev2-era bytes with a
	// later BaseRev just because a sibling handle committed rev3.
	PayloadBaseRev    int64
	PayloadBaseRevSet bool
	// SnapshotID identifies the exact full local image represented by this
	// entry. ParentSnapshotID identifies the immediately preceding staged
	// image from which these bytes were derived. Unlike size or staging
	// generation, the direct-parent relationship is a causal proof: two
	// handles that fork from the same image produce siblings, not descendants.
	SnapshotID       string
	ParentSnapshotID string
	// ShadowGen and PendingIndexGen bind this entry to the exact path-local
	// staging generations that existed when the entry was enqueued. Upload and
	// cleanup use these tokens so a later same-path write cannot swap in newer
	// shadow bytes or have its pending metadata removed by an older entry.
	// Use putGen() for payload guards across in-place mode changes.
	//
	// ShadowGen is a CONTENT generation, not a pin token: it gates uploads and
	// cleanup by "is this still the same bytes", which is what every caller
	// does with it. Reads of the entry's bytes must go through the
	// content-generation APIs (ReadAllIfGeneration / OpenIfGeneration /
	// ReadAtIfGeneration); the pin-generation APIs (ReadAtGen) live in a
	// different number space and reject a content generation outright.
	ShadowGen       staging.ContentGen
	PendingIndexGen uint64
	WriteBackGen    uint64
	// DurableWatermarkRev is the newest revision that Dat9FS knows was already
	// made durable (for example by a strict fsync). Entries whose payload was
	// based on an older revision are stale and must fail instead of overwriting
	// that watermark through Release/CommitQueue.
	DurableWatermarkRev int64
	// LandedResourceID identifies the inode echoed by upload completion or
	// verified across an idempotent read. A replacement can reuse a revision.
	LandedResourceID string
	// Keep the create request and then its reservation across retries
	// without changing the staged payload base.
	createID                  string
	created                   client.CreateFileResult
	reservedResourceID        string
	reservedLayout            client.ContentLayout
	reservedMode              *uint32
	createdAttemptSize        int64
	createdAttemptSum         [sha256.Size]byte
	createdAttemptValid       bool
	createdAttemptMatchesSelf bool
	// A recovered reservation can have a newer metadata snapshot in
	// PendingIndexGen after UpdateMode. Keep its original payload token.
	pendingPutGen uint64
	// ExtentCommitted reports that this entry landed through the extent
	// content-layout path (promotion or incremental PATCH), not classic PUT.
	ExtentCommitted bool
	// ClassicObsEpoch snapshots the extent plane's classic-layout invalidation
	// epoch immediately before a classic upload RPC so delayed OnSuccess
	// callbacks cannot seed classic layout after an intervening invalidation.
	ClassicObsEpoch uint64
	// DirtyRanges carries the write buffer's dirty part ranges at enqueue
	// time, coalesced and clipped to Size. Extent-layout commits upload only
	// these ranges as dirty blocks (incremental PATCH); classic commits
	// ignore them and send the whole image.
	DirtyRanges []ByteRange
	// DisableAutoResolveLWW forces conflicts for fenced entries to stay
	// terminal. Re-basing old bytes with a new BaseRev is exactly the silent
	// rollback class this fence prevents.
	DisableAutoResolveLWW bool
	// growthRebaseRev records a one-shot authorization to pair a descendant
	// payload (#896 base-zero growth, #935 live same-path rewrite) with the revision it is safe to overwrite. PayloadBaseRev
	// intentionally remains unchanged for auditability, so repeated
	// validation must consult this state instead of re-authorizing.
	growthRebaseRev              int64
	growthRebaseParentSnapshotID string
	recovered                    bool
	liveLineageProof             bool
	liveAncestors                []string // immutable, process-local snapshot ancestry
	dispatched                   bool
	retryDelay                   time.Duration
	modeRetryRev                 *int64 // data landed, resume at chmod without replaying the PUT
	successNotified              bool   // OnSuccess runs once across mode retries
	settled                      bool   // under cq.mu, upload and post-upload metadata landed
	canceled                     bool
	cancelCommit                 context.CancelFunc
	cancelUpload                 context.CancelFunc
	payload                      []byte
	payloadBound                 bool
}

func (entry *CommitEntry) putGen() uint64 {
	return cmp.Or(entry.pendingPutGen, entry.PendingIndexGen)
}

func (entry *CommitEntry) reservedBase() (int64, string, *uint32, client.ContentLayout, bool) {
	if entry.created.Revision > 0 {
		return entry.created.Revision, entry.created.ResourceID, entry.created.Mode, entry.created.ContentLayout, true
	}
	if entry.Kind == staging.PendingOverwrite && entry.reservedResourceID != "" && entry.BaseRev > 0 {
		return entry.BaseRev, entry.reservedResourceID, entry.reservedMode, entry.reservedLayout, true
	}
	return 0, "", nil, "", false
}

// CommitSuccessFunc is called after a commit queue entry is successfully
// uploaded. committedRev is the server-returned revision (>0 for direct PUT,
// 0 for multipart where the revision is not returned inline).
type CommitSuccessFunc func(entry *CommitEntry, committedRev int64)

// CommitCleanupFunc is called after a successful commit's local shadow/index
// state has been removed but before the queue entry is dequeued.
type CommitCleanupFunc func(entry *CommitEntry)

// CommitSupersededFunc reports whether a queued live-handle snapshot has been
// overtaken by a newer mutation and must not reach remote storage.
type CommitSupersededFunc func(entry *CommitEntry) bool

// pathCommitFailure is the most recent terminal commit failure recorded for a
// path: the last upload error and a monotonic stamp for bounded trimming.
// standalone marks records installed by RecordTerminalFailureForPath: no
// queue entry backs them and the unlanded bytes stay under a DIFFERENT (old)
// pathname, so their own path typically carries no pending state at all —
// nothing durable can re-derive them, and only an explicit clear may drop
// them.
type pathCommitFailure struct {
	err        error
	seq        uint64
	standalone bool
}

// CommitQueue manages ordered background remote commits with baseRev tracking.
// It provides backpressure when the queue exceeds maxPending items.
type CommitQueue struct {
	mu           sync.Mutex
	queue        []*CommitEntry
	queuedByPath map[string]map[*CommitEntry]struct{}
	inFlight     map[string]*CommitEntry   // paths currently being processed by workers
	immediate    map[*CommitEntry]struct{} // synchronous live commits participating in inode ordering
	parked       []*CommitEntry            // dequeued entries waiting for same-path/inode in-flight work to finish
	parkedWake   chan struct{}             // level-triggered wakeup when a parked entry may become runnable
	delayed      map[*CommitEntry]*time.Timer
	// landed is an intentionally process-local map of exact snapshots this
	// queue has committed. Shadow bytes and JSON metadata are not atomically
	// replaced across a crash, so persisting this proof would be unsafe.
	landed      map[string]pathCommitLandmark
	landedClock uint64
	// commitClock/commitSeq record EVERY successful commit per path with no
	// payload conditions — unlike the landed landmarks, which are a
	// selective lineage/rebase cache (no snapshot ID, no checksum above
	// 1MiB ⇒ no landmark). The rename flow's in-window detection and
	// failure-record rekey fences read these: they must observe a completed
	// upload regardless of size, entry provenance, or event-stream state.
	// The table is BOUNDED (trimCommitSeqLocked): a stamp carries no
	// obligation once no rename window may still compare it, so pins — not
	// retention — define the lifecycle (BeginCommitSeqWindow).
	commitClock uint64
	commitSeq   map[string]uint64
	// commitSeqPins refcounts the stamps the OPEN windows may still compare
	// (each window holds its own pin set; the refcount aggregates them for
	// trimCommitSeqLocked's O(1) membership test). Pins are only ever taken
	// for stamped paths, so the key set is a subset of commitSeq's.
	commitSeqPins map[string]int
	// commitSeqWindows holds the open windows keyed by their id.
	commitSeqWindows map[uint64]*CommitSeqWindow
	// commitSeqWindowSeq mints window ids.
	commitSeqWindowSeq uint64
	// terminalFailures records the most recent terminal commit failure per
	// path so a durability barrier that waited on the path can report EIO
	// instead of success: after onCommitTerminalFailure the path looks
	// idle to WaitPath* exactly like a landed commit. Recorded before the
	// entry leaves in-flight, cleared by the next successful commit of the
	// path (onCommitSuccessWithOptions), mirroring landed's lifecycle.
	terminalFailures map[string]pathCommitFailure
	failureClock     uint64
	maxPending       int
	client           *client.Client
	closeSync        bool
	remoteRoot       string
	shadows          *staging.ShadowStore
	// retainedShadows marks a path whose landed entry must NOT have its
	// shadow reclaimed: the staging handle refused certification (its
	// buffer moved on), but the shadow is still the only restore source for
	// the landing's unchanged evicted parts. Consumed by the cleanup pass.
	retainedShadows sync.Map
	// retainedLiveShadows tracks shadow generations kept alive by
	// retainedShadows after their PendingIndex entry was retired, so a
	// subsequent non-shadow commit (wbCache), unlink, or final close can
	// reclaim the orphaned shadow and release its quotaBytes.
	retainedLiveShadows sync.Map
	extentGlobs         []globMatcher
	extentMatchCutoff   int64
	extentMinSize       int64
	index               *staging.PendingIndex
	journal             *staging.Journal
	wg                  sync.WaitGroup
	stopped             bool
	// abandoned is set by AbandonLayer when the mounted layer was rolled
	// back. When true, Enqueue returns errLayerRolledBack and commitOne
	// skips tryAutoResolveConflict, going straight to terminal failure so
	// pending writes are preserved as staging.PendingConflict.
	abandoned bool

	// OnSuccess is called after successful upload with the committed
	// revision. Used by dat9fs to seed readCache and update inode revision.
	OnSuccess CommitSuccessFunc

	// OnUploaded reports the data landing once, before the remote chmod,
	// commit marker, and cleanup.
	OnUploaded CommitSuccessFunc

	// OnCleanup is called after local commit state has been removed.
	OnCleanup CommitCleanupFunc

	// OnDiscard is called after a superseded entry's owned staging and queue
	// state have been removed without publishing commit success.
	OnDiscard CommitCleanupFunc

	// IsSuperseded is an optional upload-boundary guard. Sequence-zero path and
	// recovery entries remain unfiltered by the Dat9FS implementation.
	IsSuperseded CommitSupersededFunc

	// BeforeUpload optionally waits for causal async-namespace prerequisites
	// before issuing a remote write.
	BeforeUpload func(ctx context.Context, localPath string) error

	// serializeMutationInodes enables gVisor's newer-mutation supersession.
	// Live content commits always order by inode, including hardlink aliases.
	serializeMutationInodes bool

	// PathLock serializes upload and cleanup against Dat9FS same-path shadow
	// mutations. When unset, the queue still serializes same-path entries.
	PathLock func(path string) func()
	// DurableWatermark returns the latest path revision that Dat9FS has
	// observed as committed/durable. It is consulted while the path lock is
	// held so an entry that was fresh at enqueue time cannot LWW-rebase stale
	// payload bytes after a sibling strict fsync advances the same path.
	DurableWatermark func(path string) int64
	// ClassicEpoch returns the current classic-layout invalidation epoch from
	// the extent plane (optional) for fencing delayed classic OnSuccess seeding.
	ClassicEpoch func() uint64

	// workCh dispatches entries to upload workers. The buffer is always
	// larger than maxPending so Enqueue never blocks.
	workCh chan *CommitEntry

	zeroTruncateDelay time.Duration
	testGate          func(string)
	// extentTakeover arms the extent content-layout commit branch
	// (SetExtentTakeover).
	extentTakeover bool
	batchWindow    time.Duration
	batchMaxItems  int
	batchMaxBytes  int64

	perf *fusePerfCounters
}

// CommitQueueSnapshot is one queue-depth observation.
type CommitQueueSnapshot struct {
	Pending       int
	Bytes         int64
	InFlight      int
	Delayed       int
	Conflicts     int
	ConflictBytes int64
	FirstPath     string
}

type commitBatchConfig struct {
	window   time.Duration
	maxItems int
	maxBytes int64
}

// NewCommitQueue creates a CommitQueue with background workers.
func NewCommitQueue(c *client.Client, shadows *staging.ShadowStore, index *staging.PendingIndex, journal *staging.Journal, numWorkers int, maxPending int, remoteRoot ...string) *CommitQueue {
	index.SetShadowStore(shadows)
	if numWorkers <= 0 {
		numWorkers = 4
	}
	if maxPending <= 0 {
		maxPending = maxCommitQueuePending
	}
	root := "/"
	if len(remoteRoot) > 0 && remoteRoot[0] != "" {
		root = remoteRoot[0]
	}
	// Buffer must be > maxPending so Enqueue's send never blocks.
	bufSize := maxPending * 2
	if bufSize < 256 {
		bufSize = 256
	}
	cq := &CommitQueue{
		maxPending:        maxPending,
		client:            c,
		remoteRoot:        root,
		shadows:           shadows,
		index:             index,
		journal:           journal,
		inFlight:          make(map[string]*CommitEntry),
		immediate:         make(map[*CommitEntry]struct{}),
		parkedWake:        make(chan struct{}, 1),
		queuedByPath:      make(map[string]map[*CommitEntry]struct{}),
		delayed:           make(map[*CommitEntry]*time.Timer),
		landed:            make(map[string]pathCommitLandmark),
		terminalFailures:  make(map[string]pathCommitFailure),
		workCh:            make(chan *CommitEntry, bufSize),
		zeroTruncateDelay: zeroTruncateCommitQueueDelay,
	}
	for i := 0; i < numWorkers; i++ {
		cq.wg.Add(1)
		go cq.worker()
	}
	return cq
}

// SetPerfCounters attaches the commit counters shim.
func (cq *CommitQueue) SetPerfCounters(perf *fusePerfCounters) {
	cq.perf = perf
}

// SetExtentTakeover arms the extent content-layout branch: large commits
// are probed (one stat per commit) and routed to extent block sessions.
// It is the v2 cutover kill-switch; queues without it keep the classic
// direct-PUT/multipart routing byte-for-byte.
func (cq *CommitQueue) SetExtentTakeover(enabled bool) {
	if cq == nil {
		return
	}
	cq.mu.Lock()
	cq.extentTakeover = enabled
	cq.mu.Unlock()
}

func (cq *CommitQueue) extentTakeoverEnabled() bool {
	cq.mu.Lock()
	defer cq.mu.Unlock()
	return cq.extentTakeover
}

// SetExtentPatterns arms pattern-only extent routing with zero size fallback.
func (cq *CommitQueue) SetExtentPatterns(patterns []string, matchedCutoff int64) {
	cq.SetExtentRouting(patterns, matchedCutoff, 0)
}

// SetExtentRouting arms both pattern-matched extent routing (at matchedCutoff)
// and optional hybrid size-cutoff fallback (minSize > 0) for non-matching paths.
func (cq *CommitQueue) SetExtentRouting(patterns []string, matchedCutoff, minSize int64) {
	if cq == nil {
		return
	}
	globs := compileExtentGlobs(patterns)
	cq.mu.Lock()
	cq.extentGlobs = globs
	cq.extentMatchCutoff = matchedCutoff
	cq.extentMinSize = minSize
	cq.mu.Unlock()
}

// extentRouteFor reports the extent routing decision for a queued path.
func (cq *CommitQueue) extentRouteFor(path string, size int64) bool {
	cq.mu.Lock()
	globs, cutoff, minSize := cq.extentGlobs, cq.extentMatchCutoff, cq.extentMinSize
	cq.mu.Unlock()
	if len(globs) > 0 {
		if matchExtentPattern(globs, path) {
			return size >= cutoff
		}
		return minSize > 0 && size >= minSize
	}
	threshold := cq.directPutThreshold()
	if threshold <= 0 {
		// Unknown cutoff (cache cold): the historical behavior routes to
		// the extent plane rather than guessing classic.
		return true
	}
	return size >= threshold
}

// RetainShadowForLanding asks the success cleanup to keep this path's
// shadow generation: the handle that staged the landed image refused
// certification (newer local mutations), and its unchanged evicted parts
// still reference the shadow as their only restore source. The next
// staging overwrites the shadow and the next landing reclaims it.
func (cq *CommitQueue) RetainShadowForLanding(path string, gen staging.ContentGen) {
	if cq == nil {
		return
	}
	cq.retainedShadows.Store(path, gen)
}

// ReclaimRetainedShadow removes a shadow generation previously kept alive by
// RetainShadowForLanding if it has not been replaced by a newer shadow write.
func (cq *CommitQueue) ReclaimRetainedShadow(path string, gen staging.ContentGen) {
	if cq == nil || cq.shadows == nil || path == "" {
		return
	}
	if gen == 0 {
		if stored, ok := cq.retainedLiveShadows.Load(path); ok {
			gen, _ = stored.(staging.ContentGen)
		}
	}
	if gen == 0 {
		return
	}
	cq.retainedShadows.CompareAndDelete(path, gen)
	cq.retainedLiveShadows.CompareAndDelete(path, gen)
	cq.shadows.RemoveIfGeneration(path, gen)
}

// ReclaimOrphanRetainedShadow removes any shadow generation retained for an
// open handle once the last handle at path has closed and no pending entry
// owns path.
func (cq *CommitQueue) ReclaimOrphanRetainedShadow(path string) {
	if cq == nil || cq.shadows == nil || path == "" {
		return
	}
	if stored, ok := cq.retainedLiveShadows.Load(path); ok {
		if gen, gok := stored.(staging.ContentGen); gok && gen != 0 {
			cq.retainedShadows.CompareAndDelete(path, gen)
			cq.retainedLiveShadows.CompareAndDelete(path, gen)
			cq.shadows.RemoveIfGeneration(path, gen)
			return
		}
	}
	if cur, ok := cq.retainedShadows.Load(path); ok {
		if gen, gok := cur.(staging.ContentGen); gok && gen != 0 && !cq.HasPath(path) {
			if cq.retainedShadows.CompareAndDelete(path, gen) {
				cq.shadows.RemoveIfGeneration(path, gen)
			}
		}
	}
}

// HasDrainableWork reports whether queued, in-flight, or immediate commits
// exist that may release shadow byte quota upon completion.
func (cq *CommitQueue) HasDrainableWork() bool {
	if cq == nil {
		return false
	}
	cq.mu.Lock()
	busy := len(cq.queue) > 0 || len(cq.inFlight) > 0 || len(cq.immediate) > 0
	cq.mu.Unlock()
	return busy
}

// CommitClock returns the monotonic count of completed commits across all
// paths, allowing callers to distinguish active queue drain progress from a
// stalled backend.
func (cq *CommitQueue) CommitClock() uint64 {
	if cq == nil {
		return 0
	}
	cq.mu.Lock()
	c := cq.commitClock
	cq.mu.Unlock()
	return c
}

// ConfigureBatchWrite enables a small writeback-only direct-PUT batch window.
// A non-positive window disables batching.
func (cq *CommitQueue) ConfigureBatchWrite(window time.Duration, maxItems int, maxBytes int64) {
	if cq == nil {
		return
	}
	if maxItems <= 0 {
		maxItems = defaultCommitBatchMaxItems
	}
	maxAllowed := client.MaxBatchWriteItems
	if cq.client != nil && cq.client.ViewBinding().LayerID != "" {
		maxAllowed = client.MaxLayerViewBatchWriteItems
	}
	if maxItems > maxAllowed {
		maxItems = maxAllowed
	}
	if maxBytes <= 0 {
		maxBytes = defaultCommitBatchMaxBytes
	}
	if maxBytes > client.MaxBatchWriteBytes {
		maxBytes = client.MaxBatchWriteBytes
	}
	cq.mu.Lock()
	defer cq.mu.Unlock()
	if window <= 0 || maxItems <= 1 || maxBytes <= 0 {
		cq.batchWindow = 0
		cq.batchMaxItems = 0
		cq.batchMaxBytes = 0
		return
	}
	cq.batchWindow = window
	cq.batchMaxItems = maxItems
	cq.batchMaxBytes = maxBytes
}

// Enqueue adds a commit entry to the queue. Returns an error if the queue
// is full (backpressure).
func (cq *CommitQueue) Enqueue(entry *CommitEntry) error {
	cq.mu.Lock()
	defer cq.mu.Unlock()
	if cq.stopped {
		if cq.perf != nil {
			cq.perf.commitEnqueueError.add(1)
		}
		if cq.abandoned {
			return errLayerRolledBack
		}
		return fmt.Errorf("commit queue stopped")
	}
	if len(cq.queue) >= cq.maxPending {
		if cq.perf != nil {
			cq.perf.commitEnqueueError.add(1)
		}
		return fmt.Errorf("commit queue full (%d pending)", cq.maxPending)
	}
	cq.queue = append(cq.queue, entry)
	cq.addQueuedLocked(entry)
	cq.coalesceDirectParentQueuedLocked(entry)
	// Recheck a sleeping predecessor's generation now. A replacement must
	// not sit behind up to 30 seconds of backoff for a stale image.
	for prior := range cq.queuedByPath[entry.Path] {
		if prior.dispatched && cq.isDelayedLocked(prior) {
			cq.dispatchDelayedLocked(prior)
		}
	}
	if cq.perf != nil {
		cq.perf.commitEnqueue.add(1)
	}

	if cq.shouldDelayZeroTruncateLocked(entry) {
		cq.delayLocked(entry, cq.zeroTruncateDelay)
		return nil
	}
	cq.dispatchLocked(entry)
	return nil
}

// Dispatch under mu to serialize with shutdown. Canceled work can still be
// buffered in workCh after it stops counting toward maxPending. In that case
// use the existing parked list instead of blocking the workers behind mu.
func (cq *CommitQueue) dispatchLocked(entry *CommitEntry) {
	entry.dispatched = true
	select {
	case cq.workCh <- entry:
	default:
		cq.parked = append(cq.parked, entry)
		cq.notifyParkedLocked()
	}
}

// Pending returns the number of pending commits.
func (cq *CommitQueue) Pending() int {
	cq.mu.Lock()
	defer cq.mu.Unlock()
	return len(cq.queue)
}

// PendingStats returns the number of unique pending entries and the sum
// of their sizes. Used by unmount to display drain progress.
//
// Subtleties:
// 1. In-flight entries remain in cq.queue until the worker calls
// removeFromQueue *after* cleanup (see line 692). The same
// *CommitEntry pointer is stored in both cq.queue and cq.inFlight
// during that window.
// 2. Enqueue does NOT dedupe by Path (line 153 just appends). A path
// written + closed twice yields two distinct entries with the same
// Path string but different pointers.
//
// We dedupe by entry pointer: collapses (1) without collapsing (2).
func (cq *CommitQueue) PendingStats() (count int, bytes int64) {
	cq.mu.Lock()
	defer cq.mu.Unlock()
	seen := make(map[*CommitEntry]struct{}, len(cq.queue))
	for _, e := range cq.queue {
		if _, ok := seen[e]; ok {
			continue
		}
		seen[e] = struct{}{}
		count++
		bytes += e.Size
	}
	for _, e := range cq.inFlight {
		if _, ok := seen[e]; ok {
			continue
		}
		seen[e] = struct{}{}
		count++
		bytes += e.Size
	}
	for e := range cq.immediate {
		if _, ok := seen[e]; ok {
			continue
		}
		seen[e] = struct{}{}
		count++
		bytes += e.Size
	}
	return
}

// Snapshot captures the current queue depths.
func (cq *CommitQueue) Snapshot() CommitQueueSnapshot {
	if cq == nil {
		return CommitQueueSnapshot{}
	}
	cq.mu.Lock()
	defer cq.mu.Unlock()
	return cq.snapshotLocked()
}

// WaitIdle blocks until every queued entry has settled.
func (cq *CommitQueue) WaitIdle(ctx context.Context) error {
	if cq == nil {
		return nil
	}
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	// Wake once per drain. Polling must not defeat subsequent backoff.
	cq.mu.Lock()
	cq.forceAllDelayedLocked()
	cq.mu.Unlock()
	for {
		snap := cq.Snapshot()
		if snap.Pending == 0 && snap.InFlight == 0 && snap.Delayed == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// IsFull reports whether the queue has reached its backpressure limit.
func (cq *CommitQueue) IsFull() bool {
	cq.mu.Lock()
	defer cq.mu.Unlock()
	return len(cq.queue) >= cq.maxPending
}

// AbandonLayer preserves queued generations for recovery. In-flight writes
// settle from their own publication result, which may already be committed.
func (cq *CommitQueue) AbandonLayer() {
	if cq == nil {
		return
	}
	cq.mu.Lock()
	if cq.abandoned {
		cq.mu.Unlock()
		return
	}
	cq.abandoned = true
	if !cq.stopped {
		cq.stopped = true
		close(cq.workCh)
	}
	var dropped []*CommitEntry
	for _, entry := range cq.queue {
		if entry != nil && !entry.canceled && cq.inFlight[entry.Path] != entry {
			entry.canceled = true
			dropped = append(dropped, entry)
		}
	}
	cq.forceAllDelayedLocked()
	cq.queue = nil
	cq.parked = nil
	cq.queuedByPath = make(map[string]map[*CommitEntry]struct{})
	cq.notifyParkedLocked()
	cq.mu.Unlock()
	for _, entry := range dropped {
		if cq.index != nil && entry.putGen() != 0 {
			if _, err := cq.index.MarkConflictIfPutGeneration(entry.Path, entry.putGen()); err != nil {
				safeLogPrintf("commit queue: preserving fenced write for %s: %v", entry.Path, err)
			}
		}
	}
}

// DrainAll stops accepting new entries and waits for all workers to finish.
func (cq *CommitQueue) DrainAll() {
	start := time.Now()
	defer func() {
		if cq.perf != nil {
			cq.perf.commitDrainCount.add(1)
			cq.perf.commitDrainTotalNS.add(uint64(time.Since(start)))
		}
	}()
	cq.mu.Lock()
	if cq.stopped {
		cq.mu.Unlock()
		cq.wg.Wait()
		return
	}
	// Stop parked retries without touching the recovery journal. Only
	// never-dispatched (coalesced truncate) entries still need a first try.
	for entry := range cq.delayed {
		if entry.dispatched {
			cq.removeFromQueueLocked(entry)
		}
	}
	cq.forceAllDelayedLocked()
	cq.stopped = true
	// Close workCh under the lock so no concurrent Enqueue can send after close.
	close(cq.workCh)
	cq.notifyParkedLocked()
	cq.mu.Unlock()
	cq.wg.Wait()
}

// RecoverPending re-enqueues any locally persisted pending commits on startup.
func (cq *CommitQueue) RecoverPending() {
	if cq.index == nil {
		return
	}
	// Startup only: reconcile cold disk accounting before the first enqueue
	// lets workers mutate or remove any recovered payload.
	if cq.shadows != nil {
		cq.shadows.RecoverPendingBytes()
	}
	for path := range cq.index.ListUncommittedPaths() {
		entry := cq.recoveredEntry(path)
		if entry == nil {
			continue
		}
		if err := cq.Enqueue(entry); err != nil {
			safeLogPrintf("commit queue: recover enqueue failed for %s: %v", path, err)
		}
	}
}

// WaitPath blocks until any in-flight or queued commit for the given path
// completes (including post-commit cleanup). This prevents namespace
// operations from racing with background commits.
func (cq *CommitQueue) WaitPath(path string) {
	cq.WaitPathContext(context.Background(), path, -1)
}

// WaitPathTimeout is like WaitPath but returns false if the path is still
// busy after pollInterval. Returns true immediately if the path is idle.
// Callers should use this in a loop with their own deadline to bound wait time.
func (cq *CommitQueue) WaitPathTimeout(path string, pollInterval time.Duration) bool {
	cq.mu.Lock()
	// Repeated polling must not bypass retry backoff. Only flush an
	// initial coalesced truncate here.
	cq.forceDelayedPathLocked(path)
	_, inflight := cq.inFlight[path]
	queued := cq.hasQueuedPathLocked(path)
	immediate := cq.hasImmediatePathLocked(path)
	cq.mu.Unlock()
	if !inflight && !queued && !immediate {
		return true
	}
	time.Sleep(pollInterval)
	return false
}

// WaitPathDeadline waits until the path is idle, polling at 50ms, and
// returns false only if it is still busy after timeout. WaitPathTimeout
// alone is a single check plus one sleep — a caller passing a 10s interval
// sleeps the whole 10s even when the path lands milliseconds later, so
// busy-path metadata ops (chmod/unlink/rename on just-written files) must
// use this deadline loop instead.
func (cq *CommitQueue) WaitPathDeadline(path string, timeout time.Duration) bool {
	return cq.WaitPathContext(context.Background(), path, timeout)
}

// WaitPathContext waits until path is idle, respecting ctx cancellation and
// timeout, and returns false if path remains busy when either expires.
func (cq *CommitQueue) WaitPathContext(ctx context.Context, path string, timeout time.Duration) bool {
	if ctx.Err() != nil {
		return false
	}
	cq.mu.Lock()
	cq.forceDelayedPathLocked(path)
	cq.mu.Unlock()
	return waitCommitIdle(ctx, timeout, func() bool { return cq.HasPath(path) })
}

// A negative timeout disables the deadline but still honors cancellation.
func waitCommitIdle(ctx context.Context, timeout time.Duration, busy func() bool) bool {
	if !busy() {
		return true
	}
	if timeout >= 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return !busy()
		case <-ticker.C:
			if !busy() {
				return true
			}
		}
	}
}

// InFlight reports whether a worker is actively committing path right now.
func (cq *CommitQueue) InFlight(path string) bool {
	if cq == nil {
		return false
	}
	cq.mu.Lock()
	_, ok := cq.inFlight[path]
	cq.mu.Unlock()
	return ok
}

// ClearPathCommitErr retires a remembered terminal failure for a pathname
// after a publication of that name SUCCEEDED outside the queue (an inline
// PUT, the write-cache uploader, a synchronous commit). Without this a
// recreated or re-published file keeps inheriting its predecessor's error.
func (cq *CommitQueue) ClearPathCommitErr(path string) {
	if cq == nil || path == "" {
		return
	}
	cq.mu.Lock()
	delete(cq.terminalFailures, path)
	cq.mu.Unlock()
}

// WaitPathOutcome waits like WaitPathDeadline and then reports whether the
// path's last commit actually succeeded. A path can be idle because its
// entry terminally failed (the queue removed it) — sync-durability callers
// need that distinction.
//
// The failure itself is read from PathTerminalFailure, which also covers the
// durable PendingConflict marker a previous process left behind; a bare
// in-memory map would silently lose that across restarts.
func (cq *CommitQueue) WaitPathOutcome(path string, timeout time.Duration) error {
	if !cq.WaitPathDeadline(path, timeout) {
		return fmt.Errorf("commit for %s still in flight after %s", path, timeout)
	}
	return cq.PathTerminalFailure(path)
}

// HasPath reports whether a path is queued or currently in flight.
func (cq *CommitQueue) HasPath(path string) bool {
	if cq == nil {
		return false
	}
	cq.mu.Lock()
	defer cq.mu.Unlock()
	if _, inflight := cq.inFlight[path]; inflight {
		return true
	}
	return cq.hasQueuedPathLocked(path) || cq.hasImmediatePathLocked(path)
}

// Binding can ignore bookkeeping after a landing. WaitPath and HasPath
// still include that cleanup, since other callers depend on its completion.
func (cq *CommitQueue) hasUnsettled(matches func(string) bool) bool {
	if cq == nil {
		return false
	}
	cq.mu.Lock()
	defer cq.mu.Unlock()
	pending := func(e *CommitEntry) bool {
		return e != nil && !e.settled && matches(e.Path)
	}
	for _, e := range cq.queue {
		if pending(e) && !e.canceled {
			return true
		}
	}
	// Cancellation can race a successful upload. Only the worker can
	// finish an already running commit.
	for _, e := range cq.inFlight {
		if pending(e) {
			return true
		}
	}
	for e := range cq.immediate {
		if pending(e) {
			return true
		}
	}
	return false
}

// HasUncanceledPath reports whether path has at least one non-canceled entry in
// flight, immediate execution, or the pending queue. Callers that re-enqueue
// staged data after canceling an entry use HasUncanceledPath so a dying worker
// between unlockPath() and endInFlight() cannot suppress re-enqueueing.
func (cq *CommitQueue) HasUncanceledPath(path string) bool {
	if cq == nil || path == "" {
		return false
	}
	cq.mu.Lock()
	defer cq.mu.Unlock()
	if cur := cq.inFlight[path]; cur != nil && !cur.canceled {
		return true
	}
	for entry := range cq.immediate {
		if entry != nil && entry.Path == path && !entry.canceled {
			return true
		}
	}
	if cq.queuedByPath != nil {
		for entry := range cq.queuedByPath[path] {
			if entry != nil && !entry.canceled {
				return true
			}
		}
		return false
	}
	for _, entry := range cq.queue {
		if entry != nil && entry.Path == path && !entry.canceled {
			return true
		}
	}
	return false
}

// WaitPrefix blocks until all in-flight or queued commits under the given
// prefix complete. Used by Rename to wait for descendant commits.
func (cq *CommitQueue) WaitPrefix(prefix string) {
	cq.WaitPrefixContext(context.Background(), prefix, -1)
}

// WaitPrefixTimeout waits for all commits under prefix to drain within timeout.
func (cq *CommitQueue) WaitPrefixTimeout(prefix string, timeout time.Duration) bool {
	return cq.WaitPrefixContext(context.Background(), prefix, timeout)
}

// WaitPrefixContext is the cancelable version of WaitPrefixTimeout.
func (cq *CommitQueue) WaitPrefixContext(ctx context.Context, prefix string, timeout time.Duration) bool {
	if ctx.Err() != nil {
		return false
	}
	cq.mu.Lock()
	cq.forceDelayedPrefixLocked(prefix)
	cq.mu.Unlock()
	return waitCommitIdle(ctx, timeout, func() bool {
		cq.mu.Lock()
		defer cq.mu.Unlock()
		for p := range cq.inFlight {
			if strings.HasPrefix(p, prefix) {
				return true
			}
		}
		for _, e := range cq.queue {
			if strings.HasPrefix(e.Path, prefix) {
				return true
			}
		}
		return cq.hasImmediatePrefixLocked(prefix)
	})
}

// CancelPath marks currently queued or in-flight entries for path as canceled,
// removes queued entries, and cleans up shadow/index state. Cancellation is
// entry-scoped so future files that reuse the same path (for example git's
// config.lock) are not poisoned by an old cancellation. It reports an error
// only when the path's local state could not be made non-replayable.
func (cq *CommitQueue) CancelPath(path string) error {
	return cq.cancelPath(path, false)
}

// CancelPathPreserveLocal cancels queued or in-flight uploads for path without
// removing the local shadow/index state. Unlink uses this when an open fd
// still serves the staged image: the upload must stop, but the bytes survive
// until the last close. The WAL done marker is still journaled (the name is
// gone) so a crash before that close cannot replay the staged frames.
func (cq *CommitQueue) CancelPathPreserveLocal(path string) error {
	return cq.cancelPath(path, true)
}

// isAbandoned reports whether layer lease loss abandoned queued commits.
func (cq *CommitQueue) isAbandoned() bool {
	if cq == nil {
		return false
	}
	cq.mu.Lock()
	defer cq.mu.Unlock()
	return cq.abandoned
}

// PreserveAbortedUnlinkLocked marks any live non-conflict PendingIndex entry
// on path as PendingConflict while the caller holds cq.lockPath(path). Used
// when AcquireCancelPathLock stripped queued entries before lease loss aborted
// an unlink: AbandonLayer() no longer sees those stripped entries in cq.queue,
// so the caller must preserve the generation as a conflict to prevent restart
// recovery from auto-uploading an abandoned generation.
func (cq *CommitQueue) PreserveAbortedUnlinkLocked(path string) {
	if cq == nil || cq.index == nil {
		return
	}
	meta, ok := cq.index.GetMeta(path)
	if !ok || meta == nil || meta.Generation == 0 || meta.Kind == staging.PendingConflict {
		return
	}
	if _, err := cq.index.MarkConflictIfGeneration(path, meta.Generation); err != nil {
		safeLogPrintf("commit queue: preserving fenced write for %s: %v", path, err)
	}
}

// AcquireCancelPathLock cancels queued or in-flight uploads for path and
// acquires the per-path lock WITHOUT writing any WAL marker or mutating local
// shadow/index state. Callers then decide (e.g. under a fast lease fence)
// whether to proceed to FinishCancelPathLocked or release the lock and abort
// with zero WAL/local side effects.
func (cq *CommitQueue) AcquireCancelPathLock(path string, aborted func() bool) (func(), error) {
	isAborted := func() bool {
		return cq.isAbandoned() || (aborted != nil && aborted())
	}
	if isAborted() {
		return nil, errLayerRolledBack
	}
	// First pass without the path lock: an in-flight upload holds that lock
	// for its whole transfer, and aborting it here is what releases it.
	for _, cancel := range cq.cancelPathEntries(path) {
		cancel()
	}
	unlock := cq.lockPath(path)
	if isAborted() {
		cq.PreserveAbortedUnlinkLocked(path)
		unlock()
		return nil, errLayerRolledBack
	}
	for _, cancel := range cq.cancelPathEntries(path) {
		cancel()
	}
	if isAborted() {
		cq.PreserveAbortedUnlinkLocked(path)
		unlock()
		return nil, errLayerRolledBack
	}
	return unlock, nil
}

// FinishCancelPathLocked journals the unlink fence (and removes local state
// when !preserveLocal) while the caller holds the per-path lock returned by
// AcquireCancelPathLock.
func (cq *CommitQueue) FinishCancelPathLocked(path string, preserveLocal bool) error {
	_, err := cq.finishCancelPathLocked(path, preserveLocal, nil)
	return err
}

// FinishCancelPathLockedWithAbort is FinishCancelPathLocked with an external
// lease-loss predicate checked before any WAL or disk mutation. It reports
// whether a durable WAL marker or durable shadow removal was committed.
func (cq *CommitQueue) FinishCancelPathLockedWithAbort(path string, preserveLocal bool, aborted func() bool) (bool, error) {
	return cq.finishCancelPathLocked(path, preserveLocal, aborted)
}

// JournalRenameMarkerLocked cancels any remaining queue entries for path and
// appends a durable JournalUnlink marker while the caller already holds the
// path lock. Returns (false, nil) when no WAL journal is configured.
func (cq *CommitQueue) JournalRenameMarkerLocked(path string, aborted func() bool) (bool, error) {
	if cq == nil {
		return false, nil
	}
	if cq.isAbandoned() || (aborted != nil && aborted()) {
		return false, errLayerRolledBack
	}
	for _, cancel := range cq.cancelPathEntries(path) {
		cancel()
	}
	if cq.journal == nil {
		return false, nil
	}
	if err := cq.journal.AppendSync(staging.JournalEntry{Op: staging.JournalUnlink, Path: path}); err != nil {
		return false, fmt.Errorf("journal rename marker for %s: %w", path, err)
	}
	return true, nil
}

// CancelEntryInFlight cancels EXACTLY the given entry — the targeted
// counterpart of the pathname-wide CancelPath* family. Used by a staging
// that observed the unlink marking after its enqueue: the name may have
// been recreated by the time this runs, so nothing but this entry may be
// touched (no pathname sweep, no journal fence — the unlink's own cancel
// owns those).
func (cq *CommitQueue) CancelEntryInFlight(entry *CommitEntry) {
	if cq == nil || entry == nil {
		return
	}
	cq.mu.Lock()
	entry.canceled = true
	cancel := entry.cancelCommit
	if cancel == nil || cq.isDelayedLocked(entry) {
		// Not picked up by a worker yet: retire it from EVERY waitable
		// set — the queue slice, the immediate set, and the queuedByPath
		// index (WaitPath/WaitPathDeadline consult the index; leaving the
		// membership behind keeps the path busy forever, since a worker
		// that never sees the entry can never repair it).
		cq.stopDelayedLocked(entry)
		for i, e := range cq.queue {
			if e == entry {
				cq.queue = append(cq.queue[:i], cq.queue[i+1:]...)
				break
			}
		}
		delete(cq.immediate, entry)
		cq.removeQueuedLocked(entry)
	}
	cq.notifyParkedLocked()
	cq.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// CancelPathIfInode cancels queued or in-flight uploads for path whose entries
// were staged by the given inode, leaving entries owned by other inodes (e.g.
// a replacement file that reused the pathname after an unlink) untouched.
// Local shadow/index state is always preserved — the caller performs its own
// generation-scoped cleanup.
func (cq *CommitQueue) CancelPathIfInode(path string, ino uint64) {
	if cq == nil || path == "" {
		return
	}
	var cancels []context.CancelFunc
	seen := make(map[*CommitEntry]struct{})
	markCanceled := func(e *CommitEntry) {
		if e == nil || e.Inode != ino {
			return
		}
		e.canceled = true
		cq.stopDelayedLocked(e)
		if _, ok := seen[e]; ok {
			return
		}
		seen[e] = struct{}{}
		if e.cancelCommit != nil {
			cancels = append(cancels, e.cancelCommit)
		}
		if e.cancelUpload != nil {
			cancels = append(cancels, e.cancelUpload)
		}
	}

	cq.mu.Lock()
	// The canceled inode may be the old incarnation of a path that has already
	// been recreated. Never let its successful-commit proof authorize a later
	// growth rebase for that pathname.
	delete(cq.landed, path)
	if e, ok := cq.inFlight[path]; ok {
		markCanceled(e)
	}
	for e := range cq.immediate {
		if e != nil && e.Path == path {
			markCanceled(e)
		}
	}
	if cq.queuedByPath != nil {
		for e := range cq.queuedByPath[path] {
			markCanceled(e)
		}
		if len(seen) > 0 {
			remaining := cq.queue[:0]
			for _, e := range cq.queue {
				if _, drop := seen[e]; drop {
					continue
				}
				remaining = append(remaining, e)
			}
			cq.queue = remaining
			for e := range seen {
				if set, ok := cq.queuedByPath[path]; ok {
					delete(set, e)
					if len(set) == 0 {
						delete(cq.queuedByPath, path)
					}
				}
			}
		}
	} else {
		remaining := cq.queue[:0]
		for _, e := range cq.queue {
			if e.Path == path && e.Inode == ino {
				markCanceled(e)
				continue
			}
			remaining = append(remaining, e)
		}
		cq.queue = remaining
	}
	cq.notifyParkedLocked()
	cq.mu.Unlock()

	for _, cancel := range cancels {
		cancel()
	}
}

// CancelQueuedZeroTruncatePreserveLocal cancels queued, not in-flight,
// zero-byte overwrite entries for path without removing shadow/pending state.
// It returns true only when no in-flight or other queued same-path entry remains.
func (cq *CommitQueue) CancelQueuedZeroTruncatePreserveLocal(path string) bool {
	if cq == nil || path == "" {
		return true
	}
	cq.mu.Lock()
	defer cq.mu.Unlock()
	if cq.inFlight[path] != nil || cq.hasImmediatePathLocked(path) {
		return false
	}
	otherQueued := false
	remaining := cq.queue[:0]
	for _, entry := range cq.queue {
		if entry == nil || entry.Path != path {
			remaining = append(remaining, entry)
			continue
		}
		if isQueuedZeroTruncateEntry(entry) && cq.isDelayedLocked(entry) && !entry.dispatched {
			entry.canceled = true
			cq.stopDelayedLocked(entry)
			continue
		}
		otherQueued = true
		remaining = append(remaining, entry)
	}
	cq.queue = remaining
	if cq.queuedByPath != nil {
		cq.rebuildQueuedIndexLocked()
	}
	cq.notifyParkedLocked()
	return !otherQueued
}

// CancelPrefix marks queued or in-flight entries under prefix as canceled,
// removes queued entries, and cleans up their shadow/index state. Cancellation
// is entry-scoped, so future entries under the same prefix are unaffected.
func (cq *CommitQueue) CancelPrefix(prefix string) {
	type cancelTarget struct {
		path        string
		retainedGen staging.ContentGen
		failureSeq  uint64
		hasFailure  bool
		shadowGen   staging.ContentGen
		hasShadow   bool
		pendingGen  uint64
		hasPending  bool
	}

	cq.mu.Lock()
	var maxPendingAtCancel uint64
	if cq.index != nil {
		maxPendingAtCancel = cq.index.MaxGeneration()
	}
	var maxShadowAtCancel staging.ContentGen
	if cq.shadows != nil {
		maxShadowAtCancel = cq.shadows.MaxContentGeneration()
	}
	for path := range cq.landed {
		if strings.HasPrefix(path, prefix) {
			delete(cq.landed, path)
		}
	}
	var remaining []*CommitEntry
	targetsByPath := make(map[string]*cancelTarget)
	var targetOrder []string
	ensureTarget := func(p string) *cancelTarget {
		if p == "" || !strings.HasPrefix(p, prefix) {
			return nil
		}
		if t, exists := targetsByPath[p]; exists {
			return t
		}
		t := &cancelTarget{path: p}
		targetsByPath[p] = t
		targetOrder = append(targetOrder, p)
		return t
	}
	var cancels []context.CancelFunc
	seen := make(map[*CommitEntry]struct{})
	markCanceled := func(e *CommitEntry) {
		if e == nil {
			return
		}
		e.canceled = true
		cq.stopDelayedLocked(e)
		if _, ok := seen[e]; ok {
			return
		}
		seen[e] = struct{}{}
		if e.cancelCommit != nil {
			cancels = append(cancels, e.cancelCommit)
		}
		if e.cancelUpload != nil {
			cancels = append(cancels, e.cancelUpload)
		}
	}
	for p, e := range cq.inFlight {
		if strings.HasPrefix(p, prefix) {
			markCanceled(e)
			ensureTarget(p)
		}
	}
	for e := range cq.immediate {
		if e != nil && strings.HasPrefix(e.Path, prefix) {
			markCanceled(e)
			ensureTarget(e.Path)
		}
	}
	for _, e := range cq.queue {
		if strings.HasPrefix(e.Path, prefix) {
			markCanceled(e)
			ensureTarget(e.Path)
		} else {
			remaining = append(remaining, e)
		}
	}
	cq.queue = remaining
	if cq.queuedByPath != nil {
		cq.rebuildQueuedIndexLocked()
	}
	for p, f := range cq.terminalFailures {
		if strings.HasPrefix(p, prefix) {
			if t := ensureTarget(p); t != nil {
				t.failureSeq = f.seq
				t.hasFailure = true
			}
			delete(cq.terminalFailures, p)
		}
	}
	if cq.index != nil {
		for p := range cq.index.ListPendingPaths() {
			ensureTarget(p)
		}
	}
	if cq.shadows != nil {
		for _, p := range cq.shadows.PathsWithPrefix(prefix) {
			ensureTarget(p)
		}
	}
	cq.retainedShadows.Range(func(key, val any) bool {
		if p, ok := key.(string); ok && strings.HasPrefix(p, prefix) {
			if gen, gok := val.(staging.ContentGen); gok && gen != 0 && (maxShadowAtCancel == 0 || gen <= maxShadowAtCancel) {
				cq.retainedShadows.CompareAndDelete(p, val)
				if t := ensureTarget(p); t != nil && t.retainedGen == 0 {
					t.retainedGen = gen
				}
			}
		}
		return true
	})
	cq.retainedLiveShadows.Range(func(key, val any) bool {
		if p, ok := key.(string); ok && strings.HasPrefix(p, prefix) {
			if gen, gok := val.(staging.ContentGen); gok && gen != 0 && (maxShadowAtCancel == 0 || gen <= maxShadowAtCancel) {
				cq.retainedLiveShadows.CompareAndDelete(p, val)
				if t := ensureTarget(p); t != nil && t.retainedGen == 0 {
					t.retainedGen = gen
				}
			}
		}
		return true
	})
	cq.notifyParkedLocked()
	cq.mu.Unlock()
	if cq.testGate != nil {
		cq.testGate("cancelPrefix:afterSnapshot")
	}

	for _, cancel := range cancels {
		cancel()
	}

	// Lock candidate paths in deterministic lexicographic order AFTER releasing
	// cq.mu (respecting pathLocks -> cq.mu lock order) so each path's pending
	// metadata and active shadow generation are observed coherently from the
	// exact same staged write, and any write staged after maxPendingAtCancel /
	// maxShadowAtCancel is left completely untouched. targetOrder contains only
	// unlanded pending/shadow entries under the removed/renamed prefix (bounded
	// by active local staging, not total remote files in the directory).
	sort.Strings(targetOrder)
	var eligible []*cancelTarget
	var heldUnlocks []func()
	for _, p := range targetOrder {
		t := targetsByPath[p]
		unlockPath := cq.lockPath(p)
		var meta *staging.WriteBackMeta
		if cq.index != nil {
			if m, ok := cq.index.GetMeta(p); ok && m != nil {
				meta = m
			}
		}
		var shadowGen staging.ContentGen
		if cq.shadows != nil {
			shadowGen = cq.shadows.ActiveGeneration(p)
		}
		if shadowGen == 0 && t.retainedGen != 0 {
			shadowGen = t.retainedGen
		}
		if (meta != nil && meta.Generation > maxPendingAtCancel) ||
			(shadowGen != 0 && shadowGen > maxShadowAtCancel) {
			// A newer write staged after CancelPrefix's snapshot owns this path:
			// keep both its pending metadata and its shadow intact.
			unlockPath()
			continue
		}
		if meta != nil && meta.Generation != 0 {
			t.pendingGen = meta.Generation
			t.hasPending = true
		}
		if shadowGen != 0 {
			t.shadowGen = shadowGen
			t.hasShadow = true
		}
		eligible = append(eligible, t)
		heldUnlocks = append(heldUnlocks, unlockPath)
	}
	defer func() {
		for i := len(heldUnlocks) - 1; i >= 0; i-- {
			heldUnlocks[i]()
		}
	}()

	// One fsync for the whole subtree: the markers are only a fence once they
	// are on disk, and a cancel usually arrives as one rename/rmdir of a tree.
	markerDurable := false
	if cq.journal != nil && len(eligible) > 0 {
		appended := true
		for _, t := range eligible {
			if err := cq.journal.Append(staging.JournalEntry{
				Op:   staging.JournalCommit,
				Path: t.path,
			}); err != nil {
				appended = false
				safeLogPrintf("commit queue: journal cancel marker failed for %s: %v", t.path, err)
			}
		}
		// Unconditional: one failed append must not leave the other subtree
		// markers in the page cache while their shadows are dropped below. A
		// crash before the background sync window would then replay the
		// descendants and bring the deleted names back.
		if err := cq.journal.FsyncShared(); err != nil {
			safeLogPrintf("commit queue: journal cancel markers not durable: %v", err)
			appended = false
		}
		markerDurable = appended
	}
	for _, t := range eligible {
		if cq.shadows != nil && t.hasShadow && t.shadowGen != 0 {
			if markerDurable {
				cq.shadows.RemoveIfGeneration(t.path, t.shadowGen)
			} else {
				if _, err := cq.shadows.RemoveIfGenerationDurable(t.path, t.shadowGen); err != nil {
					safeLogPrintf("commit queue: subtree shadow removal for %s was not durable: %v", t.path, err)
				}
			}
		}
		if cq.index != nil && t.hasPending && t.pendingGen != 0 {
			cq.index.RemoveIfGeneration(t.path, t.pendingGen)
		}
		if t.hasFailure {
			cq.ClearTerminalFailureIfSeq(t.path, t.failureSeq)
		}
	}
}

// RecoverPendingSync synchronously commits every recoverable pending entry,
// for use after the async queue has already been drained and stopped at
// unmount (issue #964): late FUSE Release arrivals and drain timeouts leave
// staged entries behind, and this path uploads them without needing live
// workers. Returns the number of successfully committed entries.
func (cq *CommitQueue) RecoverPendingSync(ctx context.Context) int {
	if cq == nil || cq.index == nil {
		return 0
	}
	committed := 0
	for path := range cq.index.ListUncommittedPaths() {
		if ctx.Err() != nil {
			break
		}
		entry := cq.recoveredEntry(path)
		if entry == nil {
			continue
		}
		if err := cq.CommitNow(ctx, entry); err != nil {
			safeLogPrintf("commit queue: late sync commit failed for %s: %v", path, err)
			continue
		}
		committed++
	}
	return committed
}

// CommitNow uploads an entry synchronously through the same commit path used
// by workers. It is used as a fallback when the async queue rejects an entry
// after local state has already moved to the final path.
func (cq *CommitQueue) CommitNow(ctx context.Context, entry *CommitEntry) error {
	if err := cq.rejectAbandonedLayer(); err != nil {
		return err
	}
	release, discard, err := cq.beginImmediateMutationCommit(ctx, entry, false)
	if err != nil {
		return err
	}
	if discard {
		cq.discardEntry(entry)
		return nil
	}
	if release != nil {
		defer release()
	}
	unlockPath := cq.lockPath(entry.Path)
	defer unlockPath()
	return cq.commitNowClaimedPathLocked(ctx, entry)
}

func isQueuedZeroTruncateEntry(entry *CommitEntry) bool {
	return entry != nil && entry.Kind == staging.PendingOverwrite && entry.Size == 0
}

func isBatchWriteUnsupported(err error) bool {
	var statusErr *client.StatusError
	if !errors.As(err, &statusErr) {
		return false
	}
	return statusErr.StatusCode == http.StatusNotFound || statusErr.StatusCode == http.StatusMethodNotAllowed
}

func batchWriteResultError(result client.BatchWriteResult) error {
	return &client.StatusError{StatusCode: result.Status, Message: result.Error}
}

func committedRevisionForExpectedRevision(expectedRevision, committedRev int64) int64 {
	if committedRev > 0 {
		return committedRev
	}
	if revision, ok := committedRevisionFromExpectedRevision(expectedRevision); ok {
		return revision
	}
	return 0
}

func classifyCommitTerminalReason(lastErr error) string {
	switch {
	case lastErr == nil:
		return "conflict"
	case errors.Is(lastErr, errLayerRolledBack):
		return "abandoned"
	case errors.Is(lastErr, client.ErrConflict), errors.Is(lastErr, client.ErrResourceMismatch), errors.Is(lastErr, errCommitPayloadStale):
		return "conflict"
	default:
		return "upload_failure"
	}
}

func (cq *CommitQueue) remotePath(localPath string) string {
	root := "/"
	if cq != nil && cq.remoteRoot != "" {
		root = cq.remoteRoot
	}
	return mountpath.ToRemote(root, localPath)
}

func (cq *CommitQueue) lockPath(path string) func() {
	if cq != nil && cq.PathLock != nil {
		return cq.PathLock(path)
	}
	return func() {}
}

func (cq *CommitQueue) shouldDelayZeroTruncateLocked(entry *CommitEntry) bool {
	if cq == nil || entry == nil || entry.canceled || !entry.CoalesceZeroTruncate || !isQueuedZeroTruncateEntry(entry) {
		return false
	}
	return cq.zeroTruncateDelay > 0
}

func (cq *CommitQueue) isDelayedLocked(entry *CommitEntry) bool {
	if cq == nil || entry == nil || cq.delayed == nil {
		return false
	}
	return cq.delayed[entry] != nil
}

func (cq *CommitQueue) delayLocked(entry *CommitEntry, delay time.Duration) {
	if cq.delayed == nil {
		cq.delayed = make(map[*CommitEntry]*time.Timer)
	}
	var timer *time.Timer
	timer = time.AfterFunc(delay, func() {
		cq.mu.Lock()
		defer cq.mu.Unlock()
		// Stop can race a callback already waiting for mu. Never dispatch a
		// later retry for the same entry on the old timer's behalf.
		if cq.delayed[entry] == timer {
			cq.dispatchDelayedLocked(entry)
		}
	})
	cq.delayed[entry] = timer
}

func (cq *CommitQueue) dispatchDelayedLocked(entry *CommitEntry) {
	cq.stopDelayedLocked(entry)
	if !cq.stopped && !entry.canceled {
		cq.dispatchLocked(entry)
	}
}

func (cq *CommitQueue) stopDelayedLocked(entry *CommitEntry) {
	if cq == nil || entry == nil || cq.delayed == nil {
		return
	}
	if timer := cq.delayed[entry]; timer != nil {
		timer.Stop()
		delete(cq.delayed, entry)
	}
}

// Metadata waits force a coalesced truncate, but leave retry timers alone.
func (cq *CommitQueue) forceDelayedPathLocked(path string) {
	for entry := range cq.delayed {
		if entry.Path == path && !entry.dispatched {
			cq.dispatchDelayedLocked(entry)
		}
	}
}

func (cq *CommitQueue) forceDelayedPrefixLocked(prefix string) {
	for entry := range cq.delayed {
		if !entry.dispatched && strings.HasPrefix(entry.Path, prefix) {
			cq.dispatchDelayedLocked(entry)
		}
	}
}

func (cq *CommitQueue) forceAllDelayedLocked() {
	for entry := range cq.delayed {
		cq.dispatchDelayedLocked(entry)
	}
}

func (cq *CommitQueue) snapshotLocked() CommitQueueSnapshot {
	var snap CommitQueueSnapshot
	seen := make(map[*CommitEntry]struct{}, len(cq.queue))
	for _, e := range cq.queue {
		if e == nil {
			continue
		}
		if snap.FirstPath == "" {
			snap.FirstPath = e.Path
		}
		if _, ok := seen[e]; ok {
			continue
		}
		seen[e] = struct{}{}
		snap.Pending++
		snap.Bytes += e.Size
	}
	for _, e := range cq.inFlight {
		if e == nil {
			continue
		}
		if snap.FirstPath == "" {
			snap.FirstPath = e.Path
		}
		if _, ok := seen[e]; ok {
			continue
		}
		seen[e] = struct{}{}
		snap.Pending++
		snap.Bytes += e.Size
	}
	for e := range cq.immediate {
		if e == nil {
			continue
		}
		if snap.FirstPath == "" {
			snap.FirstPath = e.Path
		}
		if _, ok := seen[e]; ok {
			continue
		}
		seen[e] = struct{}{}
		snap.Pending++
		snap.Bytes += e.Size
	}
	for e := range cq.delayed {
		if e != nil && snap.FirstPath == "" {
			snap.FirstPath = e.Path
		}
	}
	snap.InFlight = len(cq.inFlight) + len(cq.immediate)
	snap.Delayed = len(cq.delayed)
	if cq.index != nil {
		var firstConflictPath string
		snap.Conflicts, snap.ConflictBytes, firstConflictPath = cq.index.ConflictSummary()
		if snap.FirstPath == "" {
			snap.FirstPath = firstConflictPath
		}
	}
	return snap
}

// recoveredEntry classifies and fences a recovered publication identically
// for startup and late shutdown recovery. Unusable bytes become conflicts.
func (cq *CommitQueue) recoveredEntry(path string) *CommitEntry {
	return cq.pendingEntry(path, true)
}

// Rename and unlink rollback also rebuild entries from the index. A live
// payload on a legacy server can still be retried without a resource ID.
func (cq *CommitQueue) pendingEntry(path string, recovering bool) *CommitEntry {
	meta, ok := cq.index.GetMeta(path)
	if !ok || meta.LayerClean {
		return nil
	}
	if meta.Kind == staging.PendingConflict {
		// A conflict marker is preserved even without a shadow: the
		// transfer transaction stages one at the destination deliberately
		// (a crash mid-move must leave the renamed name refusing to certify
		// the image that never landed, with the bytes preserved under the
		// old name) — pruning it as "orphaned" would erase the only durable
		// witness. Entries WITH a shadow are the ordinary preserved-for-
		// manual-recovery case.
		safeLogPrintf("commit queue: skipping conflicted entry for %s (preserved for manual recovery)", path)
		return nil
	}
	entry := &CommitEntry{
		Path:              path,
		BaseRev:           meta.BaseRev,
		BaseResourceID:    meta.BaseResourceID,
		Size:              meta.Size,
		Kind:              meta.Kind,
		ShadowSpill:       meta.ShadowSpill,
		Mode:              meta.Mode,
		HasMode:           meta.HasMode,
		PayloadBaseRev:    meta.BaseRev,
		PayloadBaseRevSet: true,
		PendingIndexGen:   meta.PutGen(),
		recovered:         recovering || meta.Recovered(),
	}
	if meta.Kind == staging.PendingChmod {
		// The shadow is only needed for generation-scoped cleanup. Never
		// publish its contents again, even if the remote file disappeared.
		entry.LandedResourceID = meta.ResourceID
		if cq.shadows != nil {
			entry.ShadowGen = cq.shadows.EnsureActiveGeneration(path)
		}
		entry.modeRetryRev = &entry.BaseRev // MarkUploaded recorded the landed revision.
		return entry
	}
	if meta.HasCreate() {
		entry.PendingIndexGen = meta.Generation
		entry.pendingPutGen = meta.PutGen()
		entry.createID = meta.CreateID
		entry.created = meta.CreatedFile()
		entry.LandedResourceID = entry.created.ResourceID
		entry.DisableAutoResolveLWW = true
		entry.createdAttemptSize, entry.createdAttemptSum, entry.createdAttemptValid = meta.CreatedAttempt()
	} else if id := meta.ReservedOverwriteResource(); id != "" {
		entry.reservedResourceID = id
		entry.reservedLayout = meta.CreatedLayout
		if meta.CreatedMode != nil {
			entry.reservedMode = new(*meta.CreatedMode)
		}
		entry.DisableAutoResolveLWW = true
		entry.createdAttemptSize, entry.createdAttemptSum, entry.createdAttemptValid = meta.CreatedAttempt()
	}
	if cq.shadows != nil && !cq.shadows.Has(path) {
		// Shadow file missing — prune orphaned pending index entry so
		// Lookup/GetAttr don't serve stale metadata.
		safeLogPrintf("commit queue: pruning orphaned pending entry for %s (shadow missing)", path)
		cq.index.RemoveIfPutGeneration(path, meta.PutGen())
		return nil
	}
	shadowGen := cq.index.RecoverShadowSource(path, meta.PutGen(), cq.shadows)
	if entry.recovered && meta.Kind == staging.PendingOverwrite && meta.HasMode && meta.BaseResourceID == "" {
		// A positive revision alone cannot identify the pre-crash inode.
		cq.onCommitTerminalFailure(entry, client.ErrResourceMismatch)
		return nil
	}
	if meta.Kind == staging.PendingOverwrite && meta.BaseRev <= 0 {
		safeLogPrintf("commit queue: skip legacy pending overwrite without base revision for %s", path)
		return nil
	}
	// The shadow file is the data actually uploaded; its size is
	// authoritative. Meta size can be stale (memory-only updates, or a
	// WAL-resurrected entry from an older fsync) and would mis-route the
	// direct-PUT vs multipart decision in uploadEntry.
	if cq.shadows != nil {
		if shadowSize := cq.shadows.Size(path); shadowSize >= 0 {
			entry.Size = shadowSize
		}
		entry.ShadowGen = shadowGen
		if entry.ShadowGen == 0 {
			safeLogPrintf("commit queue: skipping recovered pending entry for %s (shadow missing, short, or metadata replaced)", path)
			if _, err := cq.index.MarkConflictIfPutGeneration(path, meta.PutGen()); err != nil {
				safeLogPrintf("commit queue: mark recovered pending conflict failed for %s: %v", path, err)
			}
			return nil
		}
	}
	return entry
}

func (cq *CommitQueue) hasImmediatePathLocked(path string) bool {
	for entry := range cq.immediate {
		if entry != nil && entry.Path == path {
			return true
		}
	}
	return false
}

func (cq *CommitQueue) hasImmediatePrefixLocked(prefix string) bool {
	for entry := range cq.immediate {
		if entry != nil && strings.HasPrefix(entry.Path, prefix) {
			return true
		}
	}
	return false
}

// cancelPathEntries marks every queued, immediate, or in-flight entry for
// path canceled, drops the queued ones, and returns their cancel funcs for
// the caller to fire outside cq.mu.
func (cq *CommitQueue) cancelPathEntries(path string) []context.CancelFunc {
	var cancels []context.CancelFunc
	seen := make(map[*CommitEntry]struct{})
	markCanceled := func(e *CommitEntry) {
		if e == nil {
			return
		}
		e.canceled = true
		cq.stopDelayedLocked(e)
		if _, ok := seen[e]; ok {
			return
		}
		seen[e] = struct{}{}
		if e.cancelCommit != nil {
			cancels = append(cancels, e.cancelCommit)
		}
		if e.cancelUpload != nil {
			cancels = append(cancels, e.cancelUpload)
		}
	}

	cq.mu.Lock()
	defer cq.mu.Unlock()
	delete(cq.landed, path)
	// The remembered failure belongs to the PUBLICATION that failed, not to
	// the pathname: a cancel (unlink/rename/delete) retires it, or a
	// recreated file would inherit its predecessor's EIO on every Sync until
	// an unrelated queue success happened to clear it.
	if e, ok := cq.inFlight[path]; ok {
		markCanceled(e)
	}
	for e := range cq.immediate {
		if e != nil && e.Path == path {
			markCanceled(e)
		}
	}
	if cq.queuedByPath != nil {
		for e := range cq.queuedByPath[path] {
			markCanceled(e)
		}
	}
	if cq.queuedByPath == nil {
		remaining := cq.queue[:0]
		for _, e := range cq.queue {
			if e.Path == path {
				markCanceled(e)
				continue
			}
			remaining = append(remaining, e)
		}
		cq.queue = remaining
	} else if len(cq.queuedByPath[path]) > 0 {
		remaining := cq.queue[:0]
		for _, e := range cq.queue {
			if e.Path != path {
				remaining = append(remaining, e)
			}
		}
		cq.queue = remaining
		delete(cq.queuedByPath, path)
	}
	cq.notifyParkedLocked()
	return cancels
}

// cancelPath is the shared Unlink/Rmdir cancel. It returns an error when the
// path's local state provably stays replayable — the marker could not be
// journaled AND the fallback cleanup could not remove the recovery source —
// so the caller must not acknowledge a successful unlink on the assumption
// that the void removal APIs below did their job. A successful cancel also
// drops the path's recorded terminal failure: the pathname incarnation ended,
// and a later reuse of the name (a renamed-in file) must not inherit an EIO
// for data the recreator never wrote. The failure-free error return keeps the
// record — the name survived, and so did its unlanded data.
func (cq *CommitQueue) cancelPath(path string, preserveLocal bool) error {
	unlock, err := cq.AcquireCancelPathLock(path, nil)
	if err != nil {
		return err
	}
	defer unlock()
	_, err = cq.finishCancelPathLocked(path, preserveLocal, nil)
	return err
}

func (cq *CommitQueue) finishCancelPathLocked(path string, preserveLocal bool, aborted func() bool) (bool, error) {
	if cq.isAbandoned() || (aborted != nil && aborted()) {
		cq.PreserveAbortedUnlinkLocked(path)
		return false, errLayerRolledBack
	}
	hadLocal := false
	var removalErr error
	hadShadow := cq.shadows != nil && cq.shadows.Has(path)
	if cq.shadows != nil && (hadShadow || cq.shadows.VerifyRemoved(path) != nil) {
		// Has() reports false on a stat error (EACCES/EIO); the verifier proves
		// absence instead, so a failing cache filesystem cannot take the
		// "nothing staged" fast path.
		hadLocal = true
		// The actual removal is deferred below: while the WAL marker is still
		// unwritten, the shadow is the only recovery source, and removing it
		// first would both lose the image and (worse) leave the name replayable
		// from frames that nothing fences.
	}
	// The pending entry dies only once the recovery source is CONFIRMED
	// gone: it is the overlay lookups serve from, and a failed unlink must
	// leave the fsynced publication discoverable and retryable.
	pendingHad := false
	if cq.index != nil && cq.index.HasPending(path) {
		hadLocal = true
		pendingHad = true
	}
	dropPending := func() {
		if !preserveLocal && pendingHad && cq.index != nil {
			cq.index.Remove(path)
		}
	}
	// staging.Journal a "done" marker so crash recovery does not resurrect the
	// unlinked path from earlier fsync frames, and so those frames compact.
	// Only when local pending state existed, to avoid a WAL frame per unlink.
	// A preserve-local cancel journals it too: the in-memory shadow/index stay
	// for the anonymous fd's reads, but the name is gone. The facade's
	// unlink-of-open-file path defers the non-preserving cancel to the last
	// close plus a remote HEAD, and a crash inside that window replayed the
	// fsync'd frames and re-committed the unlinked file (#1065).
	// No WAL (or nothing staged): without frames there is nothing to fence,
	// and a journal-less queue keeps the preserve-local contract verbatim.
	if cq.journal == nil || !hadLocal {
		if !preserveLocal && hadShadow {
			// No frames to fence: the unlink itself is the only authority, so it
			// must be durable. There is no replay source without a WAL, so a
			// failure is logged rather than failing the unlink (which would keep
			// a name the caller was allowed to drop).
			if _, rerr := cq.shadows.RemoveIfGenerationDurable(path, 0); rerr != nil {
				safeLogPrintf("commit queue: shadow removal for %s was not durable: %v", path, rerr)
			}
		}
		dropPending()
		cq.clearTerminalFailure(path)
		return false, nil
	}
	// AppendSync, not Append: the marker is what fences the frames of this
	// name after a power loss, so it has to be on disk before the local state
	// it protects is dropped.
	appendErr := cq.journal.AppendSync(staging.JournalEntry{
		Op:   staging.JournalUnlink,
		Path: path,
	})
	if appendErr == nil {
		// The marker fences every frame published before it, so the local image
		// can go. A non-preserving cancel removes it durably here, after the
		// fence exists.
		if !preserveLocal && hadShadow {
			_, _ = cq.shadows.RemoveIfGenerationDurable(path, 0)
		}
		dropPending()
		cq.clearTerminalFailure(path)
		return true, nil
	}
	safeLogPrintf("commit queue: journal cancel marker failed for %s: %v", path, appendErr)
	// A marker that could not be fsynced fences nothing, so BOTH policies must
	// fall back to the durable unlink: the shadow cannot stay (a crash would
	// replay it) and it cannot be removed with a page-cache unlink alone (power
	// loss would revert that).
	removed := false
	if cq.shadows != nil {
		// Durable removal: this path is the fallback for a marker that could not
		// be fsynced, so the unlink itself must survive a power loss or replay
		// resurrects the deleted name.
		removed, removalErr = cq.shadows.RemoveIfGenerationDurable(path, 0)
	}
	// Absence is only proven by the durable removal plus a verifier that cannot
	// mistake "stat failed" for "file is gone" (EACCES/EIO on an unwritable
	// directory).
	absent := cq.shadows == nil
	if cq.shadows != nil && removalErr == nil && (removed || cq.shadows.VerifyRemoved(path) == nil) {
		absent = true
	}
	if absent {
		// Confirmed gone — finish the degrade-to-non-preserving cleanup
		// (the anonymous fd loses its staged image on a failing WAL, but
		// the unlink cannot resurrect).
		if pendingHad && cq.index != nil {
			cq.index.Remove(path)
		}
		cq.clearTerminalFailure(path)
		return true, nil
	}
	// The recovery source survived or its absence cannot be proven. Keep the
	// pending entry (the overlay stays discoverable), re-drive the upload
	// when the shadow is still stat-able so the fsynced publication is
	// retryable without a restart, and report the unlink as failed — the
	// caller must not acknowledge a deletion a restart would undo.
	if cq.index != nil && cq.shadows.Has(path) {
		if entry := cq.pendingEntry(path, false); entry != nil {
			if enqErr := cq.Enqueue(entry); enqErr != nil {
				safeLogPrintf("commit queue: re-driving %s after the failed unlink rollback failed: %v", path, enqErr)
			}
		}
	}
	return false, fmt.Errorf("commit queue: unlink of %s is not crash-durable: WAL marker failed (%v) and the staged image could not be confirmed removed", path, appendErr)
}

// isEntryCanceled checks whether this specific entry was canceled by
// Unlink/Rmdir. It intentionally does not key by path; git repeatedly reuses
// config.lock, and an old cancellation must not affect a newer entry.
func (cq *CommitQueue) isEntryCanceled(entry *CommitEntry) bool {
	cq.mu.Lock()
	defer cq.mu.Unlock()
	if entry == nil {
		return false
	}
	return entry.canceled
}

func (cq *CommitQueue) isCanceledImmediateEntry(entry *CommitEntry) bool {
	if cq == nil || entry == nil {
		return false
	}
	cq.mu.Lock()
	defer cq.mu.Unlock()
	_, immediate := cq.immediate[entry]
	return immediate && entry.canceled
}

func (cq *CommitQueue) discardSupersededEntry(entry *CommitEntry) bool {
	if cq == nil || entry == nil || cq.IsSuperseded == nil || !cq.IsSuperseded(entry) {
		return false
	}
	cq.discardEntry(entry)
	return true
}

func (cq *CommitQueue) discardEntry(entry *CommitEntry) {
	if cq == nil || entry == nil {
		return
	}
	if cq.index != nil && entry.putGen() != 0 {
		cq.index.RemoveIfPutGeneration(entry.Path, entry.putGen())
	}
	if cq.shadows != nil && entry.ShadowGen != 0 {
		cq.shadows.RemoveIfGeneration(entry.Path, entry.ShadowGen)
	}
	cq.removeFromQueue(entry)
	if cq.OnDiscard != nil {
		cq.OnDiscard(entry)
	}
	safeLogPrintf("commit queue: discarded superseded entry for %s (inode=%d seq=%d)", entry.Path, entry.Inode, entry.MutationSeq)
}

func (cq *CommitQueue) worker() {
	defer cq.wg.Done()
	wake := cq.parkedWakeCh()
	for {
		if entry, ready := cq.claimReadyParked(); ready {
			cq.runClaimedEntry(entry)
			continue
		}
		select {
		case entry, ok := <-cq.workCh:
			if !ok {
				cq.drainRemainingParked(wake)
				return
			}
			cq.processEntry(entry)
		case <-wake:
		}
	}
}

func (cq *CommitQueue) parkedWakeCh() <-chan struct{} {
	cq.mu.Lock()
	if cq.parkedWake == nil {
		cq.parkedWake = make(chan struct{}, 1)
	}
	ch := cq.parkedWake
	cq.mu.Unlock()
	return ch
}

// notifyParkedLocked wakes a worker to re-evaluate parked entries whose
// blocking path/inode may have finished or been canceled. Caller holds cq.mu.
func (cq *CommitQueue) notifyParkedLocked() {
	if cq == nil || cq.parkedWake == nil {
		return
	}
	select {
	case cq.parkedWake <- struct{}{}:
	default:
	}
}

func (cq *CommitQueue) processEntry(entry *CommitEntry) {
	if !cq.tryClaimOrPark(entry) {
		return
	}
	cq.runClaimedEntry(entry)
}

func (cq *CommitQueue) runClaimedEntry(entry *CommitEntry) {
	handled, deferred := cq.tryCommitBatch(entry)
	if !handled {
		cq.commitOne(entry)
		cq.endInFlight(entry)
	}
	for _, next := range deferred {
		cq.processEntry(next)
	}
}

// tryClaimOrPark claims entry into inFlight immediately when its path and
// inode are free. When blocked behind an active same-path or same-inode entry,
// it parks entry without pinning the worker goroutine so unrelated paths can
// keep making progress.
func (cq *CommitQueue) tryClaimOrPark(entry *CommitEntry) bool {
	if cq == nil || entry == nil {
		return false
	}
	cq.mu.Lock()
	if entry.canceled {
		cq.mu.Unlock()
		cq.removeFromQueue(entry)
		safeLogPrintf("commit queue: skipping canceled entry for %s", entry.Path)
		return false
	}
	if cq.inFlight == nil {
		cq.inFlight = make(map[string]*CommitEntry)
	}
	if cq.canBeginInFlightLocked(entry) {
		cq.inFlight[entry.Path] = entry
		cq.mu.Unlock()
		return true
	}
	cq.parked = append(cq.parked, entry)
	cq.mu.Unlock()
	return false
}

// claimReadyParked scans parked entries, dropping any canceled ones and
// claiming the first entry that can now enter inFlight.
func (cq *CommitQueue) claimReadyParked() (*CommitEntry, bool) {
	if cq == nil {
		return nil, false
	}
	var canceled []*CommitEntry
	cq.mu.Lock()
	if len(cq.parked) == 0 {
		cq.mu.Unlock()
		return nil, false
	}
	if cq.inFlight == nil {
		cq.inFlight = make(map[string]*CommitEntry)
	}
	var claimed *CommitEntry
	kept := cq.parked[:0]
	for _, entry := range cq.parked {
		if entry == nil {
			continue
		}
		if entry.canceled {
			canceled = append(canceled, entry)
			continue
		}
		if claimed == nil && cq.canBeginInFlightLocked(entry) {
			cq.inFlight[entry.Path] = entry
			claimed = entry
			continue
		}
		kept = append(kept, entry)
	}
	// Clear trailing references so dropped entries can be GC'd.
	for i := len(kept); i < len(cq.parked); i++ {
		cq.parked[i] = nil
	}
	cq.parked = kept
	if (claimed != nil && len(cq.parked) > 0) || (cq.stopped && len(cq.parked) == 0) {
		cq.notifyParkedLocked()
	}
	cq.mu.Unlock()
	for _, entry := range canceled {
		cq.removeFromQueue(entry)
		safeLogPrintf("commit queue: skipping canceled parked entry for %s", entry.Path)
	}
	return claimed, claimed != nil
}

func (cq *CommitQueue) drainRemainingParked(wake <-chan struct{}) {
	for {
		if entry, ready := cq.claimReadyParked(); ready {
			cq.runClaimedEntry(entry)
			continue
		}
		cq.mu.Lock()
		hasParked := len(cq.parked) > 0
		cq.mu.Unlock()
		if !hasParked {
			return
		}
		select {
		case <-wake:
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func (cq *CommitQueue) beginInFlight(entry *CommitEntry) bool {
	if cq == nil || entry == nil {
		return false
	}
	for {
		cq.mu.Lock()
		if entry.canceled {
			cq.mu.Unlock()
			return false
		}
		if cq.inFlight == nil {
			cq.inFlight = make(map[string]*CommitEntry)
		}
		if cq.canBeginInFlightLocked(entry) {
			cq.inFlight[entry.Path] = entry
			cq.mu.Unlock()
			return true
		}
		cq.mu.Unlock()
		time.Sleep(50 * time.Millisecond)
	}
}

func (cq *CommitQueue) tryBeginInFlight(entry *CommitEntry) bool {
	if cq == nil || entry == nil {
		return false
	}
	cq.mu.Lock()
	defer cq.mu.Unlock()
	if entry.canceled {
		return false
	}
	if cq.inFlight == nil {
		cq.inFlight = make(map[string]*CommitEntry)
	}
	if !cq.canBeginInFlightLocked(entry) {
		return false
	}
	cq.inFlight[entry.Path] = entry
	return true
}

func (cq *CommitQueue) canBeginInFlightLocked(entry *CommitEntry) bool {
	if cq == nil || entry == nil || cq.inFlight[entry.Path] != nil {
		return false
	}
	if oldest := cq.oldestQueuedForPathLocked(entry.Path); oldest != nil && oldest != entry {
		return false
	}
	if entry.Inode == 0 || entry.MutationSeq == 0 {
		return true
	}
	for _, active := range cq.inFlight {
		if active != nil && active != entry && active.Inode == entry.Inode && active.MutationSeq != 0 {
			return false
		}
	}
	for active := range cq.immediate {
		if active != nil && !active.canceled && active != entry && active.Inode == entry.Inode && active.MutationSeq != 0 {
			return false
		}
	}
	for _, queued := range cq.queue {
		if queued == nil || queued.canceled || queued.Inode != entry.Inode || queued.MutationSeq == 0 {
			continue
		}
		return queued == entry
	}
	return true
}

func (cq *CommitQueue) oldestQueuedForPathLocked(path string) *CommitEntry {
	if cq == nil || path == "" {
		return nil
	}
	for _, queued := range cq.queue {
		if queued == nil || queued.Path != path || queued.canceled {
			continue
		}
		return queued
	}
	return nil
}

func (cq *CommitQueue) endInFlight(entry *CommitEntry) {
	if cq == nil || entry == nil {
		return
	}
	cq.mu.Lock()
	if cq.inFlight[entry.Path] == entry {
		// Release cancellation hooks with the claim. A batch's other
		// members can still be running when this entry retries.
		entry.cancelCommit = nil
		entry.cancelUpload = nil
		delete(cq.inFlight, entry.Path)
	}
	cq.pruneLandedLocked()
	cq.notifyParkedLocked()
	cq.mu.Unlock()
}

// retryCommit leaves the original entry in queue and queuedByPath, preserving
// path/inode order and pending accounting while the worker returns to the pool.
func (cq *CommitQueue) retryCommit(entry *CommitEntry, err error) bool {
	delay := writebackRetryDelay(err, entry.retryDelay)
	if delay == 0 {
		return false
	}
	cq.mu.Lock()
	defer cq.mu.Unlock()
	if cq.abandoned || cq.inFlight[entry.Path] != entry {
		return false
	}
	if cq.stopped || entry.canceled {
		// No terminal marker: the staged image remains replayable.
		cq.removeFromQueueLocked(entry)
		return true
	}
	entry.retryDelay = delay
	cq.delayLocked(entry, delay)
	if cq.perf != nil {
		cq.perf.commitRetry.add(1)
	}
	return true
}

// commitOne performs one attempt. Backoff never holds a worker or path lock.
func (cq *CommitQueue) commitOne(entry *CommitEntry) {
	entryCtx, entryCancel := context.WithCancel(context.Background())
	defer entryCancel()
	cq.mu.Lock()
	entry.cancelCommit = entryCancel
	cq.mu.Unlock()

	unlockPath := cq.lockPath(entry.Path)
	defer unlockPath()
	if cq.isEntryCanceled(entry) {
		cq.removeFromQueue(entry)
		return
	}
	if err := cq.rejectAbandonedLayer(); err != nil {
		cq.onCommitTerminalFailure(entry, err)
		return
	}
	if cq.discardSupersededEntry(entry) {
		return
	}
	// Both data and chmod retries belong to the original payload. A new
	// pending Put supersedes it even if the shadow generation hasn't changed.
	if entry.retryDelay != 0 {
		if entry.ShadowGen != 0 && cq.shadows != nil && cq.shadows.ActiveGeneration(entry.Path) != entry.ShadowGen {
			cq.removeFromQueue(entry)
			return
		}
		if entry.putGen() != 0 && cq.index != nil {
			if meta, ok := cq.index.GetMeta(entry.Path); !ok || meta.PutGen() != entry.putGen() {
				cq.removeFromQueue(entry)
				return
			}
		}
	}
	if entry.modeRetryRev != nil {
		if err := cq.finishCommit(entry, *entry.modeRetryRev, nil); err != nil {
			cq.onCommitPostUploadFailure(entry, err)
		}
		return
	}
	if cq.discardLandedAncestor(entryCtx, entry) {
		return
	}
	ctx, cancel, ok := cq.entryUploadContext(entryCtx, entry, releaseTimeout(entry.Size))
	if !ok {
		cq.removeFromQueue(entry)
		return
	}
	committedRev, err := cq.uploadEntry(ctx, entry)
	cancel()
	// An unlink may have canceled the entry even if the upload succeeded.
	// Its replacement owns the path-scoped staging and cleanup.
	if cq.isEntryCanceled(entry) {
		cq.removeFromQueue(entry)
		return
	}
	if err == nil {
		if err := cq.onCommitSuccess(entry, entry.BaseRev, committedRev); err != nil {
			cq.onCommitPostUploadFailure(entry, err)
		}
		return
	}
	if errors.Is(err, errCommitPayloadStale) {
		// Keep the path lock across both the equality proof and bookkeeping.
		if resolved, _ := cq.resolveStalePayloadAsIdempotent(entryCtx, entry); resolved {
			return
		}
		cq.onCommitTerminalFailure(entry, err)
		return
	}
	if fenceErr := cq.rejectAbandonedLayer(); fenceErr != nil {
		cq.onCommitTerminalFailure(entry, fenceErr)
		return
	}
	if errors.Is(err, client.ErrConflict) && !errors.Is(err, client.ErrResourceMismatch) && !entry.DisableAutoResolveLWW {
		if err := cq.validateEntryPayloadFreshCtx(entryCtx, entry); err != nil {
			cq.finishResolveFailure(entryCtx, entry, err)
			return
		}
		safeLogPrintf("commit queue: conflict committing %s at base revision %d, attempting auto-resolve", entry.Path, entry.BaseRev)
		cq.tryAutoResolveConflict(entryCtx, entry)
		return
	}
	if !cq.retryCommit(entry, err) {
		cq.onCommitTerminalFailure(entry, err)
	}
}

func (cq *CommitQueue) entrySHA256(ctx context.Context, entry *CommitEntry) ([sha256.Size]byte, error) {
	// Hash the exact upload image. Drop the shadow lock before network I/O
	// and success cleanup, including on a spilled upload.
	if entry.Size == 0 {
		return sha256.Sum256(nil), nil
	}
	if entry.payloadBound {
		if int64(len(entry.payload)) != entry.Size {
			return [sha256.Size]byte{}, errCommitPayloadStale
		}
		return sha256.Sum256(entry.payload), nil
	}
	reader, release, err := cq.entryReaderAt(ctx, entry)
	if err != nil {
		return [sha256.Size]byte{}, err
	}
	d := sha256.New()
	n, err := io.Copy(d, io.NewSectionReader(reader, 0, entry.Size))
	release()
	if err != nil {
		return [sha256.Size]byte{}, shadowReadError(entry.Path, err)
	}
	if n != entry.Size {
		return [sha256.Size]byte{}, errCommitPayloadStale
	}
	return [sha256.Size]byte(d.Sum(nil)), nil
}

func (cq *CommitQueue) verifyReservedUpload(ctx context.Context, entry *CommitEntry, baseRev int64, baseRes string, baseMode *uint32) (int64, error) {
	sum, err := cq.entrySHA256(ctx, entry)
	if err != nil {
		return 0, err
	}
	return verifySelfLanding(ctx, cq.client, cq.remotePath(entry.Path), entry.Size, sum, baseRev, baseRes, baseMode)
}

func (cq *CommitQueue) batchConfigSnapshot() commitBatchConfig {
	if cq == nil {
		return commitBatchConfig{}
	}
	cq.mu.Lock()
	defer cq.mu.Unlock()
	return commitBatchConfig{
		window:   cq.batchWindow,
		maxItems: cq.batchMaxItems,
		maxBytes: cq.batchMaxBytes,
	}
}

func (cq *CommitQueue) tryCommitBatch(first *CommitEntry) (bool, []*CommitEntry) {
	cfg := cq.batchConfigSnapshot()
	if cfg.window <= 0 || cfg.maxItems <= 1 || cfg.maxBytes <= 0 || !cq.batchWriteEligible(first) {
		return false, nil
	}
	entries, deferred := cq.collectBatchEntries(first, cfg)
	if len(entries) < 2 {
		return false, deferred
	}
	cq.commitBatch(entries)
	return true, deferred
}

func (cq *CommitQueue) collectBatchEntries(first *CommitEntry, cfg commitBatchConfig) ([]*CommitEntry, []*CommitEntry) {
	entries := []*CommitEntry{first}
	deferred := []*CommitEntry{}
	seenPaths := map[string]struct{}{first.Path: {}}
	totalBytes := first.Size
	timer := time.NewTimer(cfg.window)
	defer timer.Stop()
	for len(entries) < cfg.maxItems && totalBytes < cfg.maxBytes {
		select {
		case <-timer.C:
			return entries, deferred
		case candidate, ok := <-cq.workCh:
			if !ok {
				return entries, deferred
			}
			if cq.isEntryCanceled(candidate) {
				cq.removeFromQueue(candidate)
				safeLogPrintf("commit queue: skipping canceled entry for %s", candidate.Path)
				continue
			}
			if !cq.canAddToBatch(candidate, seenPaths, totalBytes, cfg) {
				deferred = append(deferred, candidate)
				continue
			}
			if !cq.tryBeginInFlight(candidate) {
				deferred = append(deferred, candidate)
				continue
			}
			entries = append(entries, candidate)
			seenPaths[candidate.Path] = struct{}{}
			totalBytes += candidate.Size
		}
	}
	return entries, deferred
}

func (cq *CommitQueue) canAddToBatch(entry *CommitEntry, seenPaths map[string]struct{}, totalBytes int64, cfg commitBatchConfig) bool {
	if !cq.batchWriteEligible(entry) {
		return false
	}
	if _, ok := seenPaths[entry.Path]; ok {
		return false
	}
	return totalBytes+entry.Size <= cfg.maxBytes
}

// UpdateMode can attach a chmod to the same payload after enqueue. Live
// writes to older servers can lack an ID, but replay cannot safely infer
// the original inode from a new stat or the upload reply.
func resolveOverwriteModeResource(baseID string, hasMode, recovered bool, cur *staging.WriteBackMeta) (string, error) {
	if cur != nil {
		baseID = cmp.Or(baseID, cur.BaseResourceID)
		hasMode = hasMode || cur.HasMode
		recovered = recovered || cur.Recovered()
	}
	if !hasMode {
		return "", nil
	}
	if recovered && baseID == "" {
		return "", client.ErrResourceMismatch
	}
	return baseID, nil
}

func (cq *CommitQueue) overwriteModeResource(entry *CommitEntry) (string, error) {
	if entry == nil || entry.Kind != staging.PendingOverwrite {
		return "", nil
	}
	if entry.reservedResourceID != "" {
		return entry.reservedResourceID, nil
	}
	if entry.HasMode && entry.BaseResourceID != "" {
		return entry.BaseResourceID, nil
	}
	var cur *staging.WriteBackMeta
	if cq.index != nil && entry.putGen() != 0 {
		if m, ok := cq.index.GetMeta(entry.Path); ok && m.PutGen() == entry.putGen() {
			cur = m
		}
	}
	if id := cur.ReservedOverwriteResource(); id != "" {
		return id, nil
	}
	return resolveOverwriteModeResource(entry.BaseResourceID, entry.HasMode, entry.recovered, cur)
}

func (cq *CommitQueue) batchWriteEligible(entry *CommitEntry) bool {
	if cq == nil || entry == nil || cq.isEntryCanceled(entry) || entry.retryDelay != 0 || entry.modeRetryRev != nil || entry.ShadowSpill || cq.shadows == nil || cq.client == nil {
		return false
	}
	// Batch items cannot bind the upload to an inode.
	if id, err := cq.overwriteModeResource(entry); err != nil || id != "" || entry.createID != "" || entry.created.Revision > 0 {
		return false
	}
	if cq.closeSync && !cq.client.CachedBatchWriteModeSupported() && needsModeCreate(entry.Kind, entry.BaseRev, entry.HasMode, entry.Mode) {
		return false
	}
	if entry.Kind == staging.PendingOverwrite && entry.BaseRev <= 0 {
		return false
	}
	if entry.Kind != staging.PendingNew && entry.Kind != staging.PendingOverwrite {
		return false
	}
	threshold := cq.directPutThreshold()
	return entry.Size == 0 || (threshold > 0 && entry.Size < threshold)
}

func (cq *CommitQueue) commitBatch(entries []*CommitEntry) {
	allEntries := append([]*CommitEntry(nil), entries...)
	entryCtx, entryCancel := context.WithCancel(context.Background())
	cq.mu.Lock()
	for _, entry := range allEntries {
		entry.cancelCommit = entryCancel
	}
	cq.mu.Unlock()
	defer entryCancel()

	var maxSize int64
	for _, entry := range entries {
		if entry.Size > maxSize {
			maxSize = entry.Size
		}
	}
	timeout := releaseTimeout(maxSize)
	ctx, cancel := context.WithTimeout(entryCtx, timeout)
	cq.mu.Lock()
	for _, entry := range entries {
		if entry.canceled {
			continue
		}
		entry.cancelUpload = cancel
	}
	cq.mu.Unlock()
	unlockPaths := cq.lockBatchPaths(entries)
	active := entries[:0]
	for _, entry := range entries {
		if cq.discardSupersededEntry(entry) || cq.discardLandedAncestor(ctx, entry) {
			cq.endInFlight(entry)
			continue
		}
		active = append(active, entry)
	}
	entries = active
	if len(entries) == 0 {
		cancel()
		unlockPaths()
		return
	}
	if len(entries) == 1 {
		cancel()
		unlockPaths()
		cq.fallbackBatchEntries(entries)
		return
	}

	remoteItems, err := cq.prepareBatchWriteItems(ctx, entries)
	if err != nil {
		unlockPaths()
		cancel()
		if errors.Is(err, errCommitPayloadStale) {
			for _, entry := range entries {
				if entry == nil {
					continue
				}
				verr := cq.validateEntryPayloadFreshCtx(entryCtx, entry)
				if cq.isEntryCanceled(entry) {
					cq.removeFromQueue(entry)
					cq.endInFlight(entry)
					continue
				}
				if errors.Is(verr, errCommitPayloadStale) {
					// The batch released its path locks before this point, so
					// reacquire this entry's lock: the resolver's equality
					// proof and its success bookkeeping must not straddle a
					// synchronous same-path commit.
					unlockEntry := cq.lockPath(entry.Path)
					resolved, _ := cq.resolveStalePayloadAsIdempotent(entryCtx, entry)
					unlockEntry()
					if resolved {
						cq.endInFlight(entry)
						continue
					}
					safeLogPrintf("commit queue: stale batched payload rejected for %s: %v", entry.Path, verr)
					cq.onCommitTerminalFailure(entry, verr)
					cq.endInFlight(entry)
					continue
				}
				cq.fallbackBatchEntries([]*CommitEntry{entry})
			}
			return
		}
		cq.fallbackBatchEntries(entries)
		return
	}

	start := time.Now()
	var results []client.BatchWriteResult
	err = cq.rejectAbandonedLayer()
	if err == nil && cq.BeforeUpload != nil {
		for _, entry := range entries {
			if berr := cq.BeforeUpload(ctx, entry.Path); berr != nil {
				err = berr
				break
			}
		}
	}
	if err == nil {
		obsEpoch := cq.currentClassicEpoch()
		for _, entry := range entries {
			// UpdateMode can run while the batch waits for its path locks.
			var id string
			id, err = cq.overwriteModeResource(entry)
			if err != nil {
				break
			}
			if id != "" {
				err = fmt.Errorf("batch write cannot bind %s to its inode", entry.Path)
				break
			}
			entry.ClassicObsEpoch = obsEpoch
		}
	}
	if err == nil {
		results, err = cq.client.BatchWriteCtx(ctx, remoteItems)
	}
	if cq.perf != nil {
		var bytes uint64
		for _, item := range remoteItems {
			bytes += uint64(len(item.Data))
		}
		cq.perf.recordRemoteOp(perfRemoteWrite, err, time.Since(start), bytes)
	}
	cq.mu.Lock()
	for _, entry := range entries {
		entry.cancelUpload = nil
	}
	cq.mu.Unlock()
	cancel()

	if err != nil {
		unlockPaths()
		if isBatchWriteUnsupported(err) {
			cq.ConfigureBatchWrite(0, 0, 0)
		}
		safeLogPrintf("commit queue: batch write failed for %d entries, falling back to single commits: %v", len(entries), err)
		cq.fallbackBatchEntries(entries)
		return
	}
	if len(results) != len(entries) {
		unlockPaths()
		safeLogPrintf("commit queue: batch write returned %d results for %d entries, falling back to single commits", len(results), len(entries))
		cq.fallbackBatchEntries(entries)
		return
	}
	type failedBatchEntry struct {
		entry *CommitEntry
		err   error
	}
	failed := make([]failedBatchEntry, 0)
	for i, result := range results {
		entry := entries[i]
		if cq.isEntryCanceled(entry) {
			cq.removeFromQueue(entry)
			cq.endInFlight(entry)
			safeLogPrintf("commit queue: entry for %s was canceled after batch upload, skipping cleanup to preserve newer staged data", entry.Path)
			continue
		}
		if result.OK() {
			entry.LandedResourceID = result.ResourceID
			if err := cq.onCommitSuccessWithOptions(entry, entry.BaseRev, result.Revision, remoteItems[i].HasMode); err != nil {
				safeLogPrintf("commit queue: batch post-upload failed for %s: %v", entry.Path, err)
				cq.onCommitPostUploadFailure(entry, err)
			}
			cq.endInFlight(entry)
			continue
		}
		resultErr := batchWriteResultError(result)
		failed = append(failed, failedBatchEntry{entry: entry, err: resultErr})
	}
	unlockPaths()
	for _, failure := range failed {
		entry := failure.entry
		resultErr := failure.err
		// A batch shares one transport cancellation context. Retry each failed
		// item through commitOne so cancellation of one path cannot poison a
		// sibling's conflict validation or auto-resolve with that shared context.
		safeLogPrintf("commit queue: batch write result failed for %s, retrying with an independent single commit: %v", entry.Path, resultErr)
		cq.commitOne(entry)
		cq.endInFlight(entry)
	}
}

func (cq *CommitQueue) prepareBatchWriteItems(ctx context.Context, entries []*CommitEntry) ([]client.BatchWriteItem, error) {
	items := make([]client.BatchWriteItem, len(entries))
	for i, entry := range entries {
		data, err := cq.readEntryPayloadCtx(ctx, entry)
		if err != nil {
			return nil, fmt.Errorf("read shadow %s: %w", entry.Path, err)
		}
		item := client.BatchWriteItem{
			Path:             cq.remotePath(entry.Path),
			ExpectedRevision: entry.BaseRev,
			Data:             data,
		}
		// Older batch endpoints may accept mode without enforcing chmod's
		// authorization policy. Without the advertised contract, commit content
		// only and let onCommitSuccessWithOptions apply the pending chmod.
		if cq.client.CachedBatchWriteModeSupported() && shouldApplyRemoteMode(entry.Kind, entry.HasMode, entry.Mode) {
			item.Mode = remoteChmodMode(entry.Mode & posixPermissionModeMask)
			item.HasMode = true
		}
		items[i] = item
	}
	return items, nil
}

func (cq *CommitQueue) lockBatchPaths(entries []*CommitEntry) func() {
	paths := make([]string, 0, len(entries))
	for _, entry := range entries {
		paths = append(paths, entry.Path)
	}
	sort.Strings(paths)
	unlocks := make([]func(), 0, len(paths))
	var last string
	for _, path := range paths {
		if path == last {
			continue
		}
		last = path
		unlocks = append(unlocks, cq.lockPath(path))
	}
	return func() {
		for i := len(unlocks) - 1; i >= 0; i-- {
			unlocks[i]()
		}
	}
}

func (cq *CommitQueue) fallbackBatchEntries(entries []*CommitEntry) {
	for _, entry := range entries {
		if cq.isEntryCanceled(entry) {
			cq.removeFromQueue(entry)
			cq.endInFlight(entry)
			continue
		}
		cq.commitOne(entry)
		cq.endInFlight(entry)
	}
}

func (cq *CommitQueue) validateEntryPayloadFreshCtx(ctx context.Context, entry *CommitEntry) error {
	if entry == nil {
		return nil
	}
	// Single uploads and both conflict resolvers validate before probing
	// the remote. Never use a replacement's stat as proof of identity.
	if entry.Kind == staging.PendingOverwrite && entry.BaseResourceID == "" {
		if _, err := cq.overwriteModeResource(entry); err != nil {
			return err
		}
	}
	payloadBaseRev := entry.payloadBaseRevision()
	watermark := cq.effectiveDurableWatermark(entry)
	if watermark > 0 && payloadBaseRev >= 0 && payloadBaseRev < watermark {
		if entry.growthRebaseRev > 0 {
			if entry.growthRebaseRev != watermark || entry.BaseRev != watermark ||
				entry.growthRebaseParentSnapshotID != entry.ParentSnapshotID {
				entry.DisableAutoResolveLWW = true
				return fmt.Errorf("%w: %s direct-child rebase was authorized at rev %d but durable watermark is rev %d",
					errCommitPayloadStale, entry.Path, entry.growthRebaseRev, watermark)
			}
		} else if rebased, err := cq.maybeRebaseGrownPayloadOntoWatermark(ctx, entry, watermark); err != nil {
			return err
		} else if rebased {
			// Keep going: this is a later growth of the same path, not a
			// stale sibling snapshot. Authorization is recorded on entry so
			// nested payload reads do not repeat the remote identity proof.
		} else if ctx != nil && ctx.Err() != nil {
			// Cancellation is not evidence that the payload is stale. Preserve
			// it as a transient caller outcome so unlink/rollback does not turn
			// an intentionally canceled entry into staging.PendingConflict.
			return ctx.Err()
		} else {
			entry.DisableAutoResolveLWW = true
			return fmt.Errorf("%w: %s payload base rev %d is older than durable watermark rev %d",
				errCommitPayloadStale, entry.Path, payloadBaseRev, watermark)
		}
	}
	if entry.ShadowGen != 0 && cq != nil && cq.shadows != nil {
		if activeGen := cq.shadows.ActiveGeneration(entry.Path); activeGen != entry.ShadowGen {
			return fmt.Errorf("%w: %s shadow generation changed from %d to %d",
				errCommitPayloadStale, entry.Path, entry.ShadowGen, activeGen)
		}
	}
	return nil
}

// effectiveDurableWatermark returns the freshest known durable revision for
// entry.Path, combining the enqueue-time fence stored on the entry with the
// live filesystem tracker. It also writes the live watermark back to the entry
// so later conflict handling cannot auto-resolve with a stale snapshot.
func (cq *CommitQueue) effectiveDurableWatermark(entry *CommitEntry) int64 {
	if entry == nil {
		return 0
	}
	watermark := entry.DurableWatermarkRev
	if cq != nil && cq.DurableWatermark != nil {
		if live := cq.DurableWatermark(entry.Path); live > watermark {
			watermark = live
			entry.DurableWatermarkRev = live
		}
	}
	return watermark
}

func (cq *CommitQueue) readEntryPayloadCtx(ctx context.Context, entry *CommitEntry) ([]byte, error) {
	if entry == nil {
		return nil, fmt.Errorf("nil commit entry")
	}
	if err := cq.validateEntryPayloadFreshCtx(ctx, entry); err != nil {
		return nil, err
	}
	return cq.readEntryPayloadRaw(entry)
}

// A short local read is corrupt staging, even though the same EOF from
// the HTTP transport would be retryable.
func shadowReadError(path string, err error) error {
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return fmt.Errorf("incomplete shadow for %s: %v", path, err)
	}
	return err
}

// readEntryPayloadRaw reads the staged payload without running the generation
// and watermark preflight, so callers decide for themselves whether the bytes
// are still the ones the entry is responsible for. It exists for the one case
// that must look at rejected bytes: proving that a payload the preflight
// called stale is byte-identical to the durable remote image, which makes the
// entry a redundant upload rather than a conflict.
func (cq *CommitQueue) readEntryPayloadRaw(entry *CommitEntry) ([]byte, error) {
	if entry == nil {
		return nil, fmt.Errorf("nil commit entry")
	}
	if entry.payloadBound {
		return entry.payload, nil
	}
	if cq == nil || cq.shadows == nil {
		return nil, fmt.Errorf("no shadow store")
	}
	data, err := cq.shadows.ReadAllIfGeneration(entry.Path, entry.ShadowGen)
	if err != nil {
		return nil, shadowReadError(entry.Path, err)
	}
	return entry.bindPayload(data), nil
}

func (cq *CommitQueue) entryUploadContext(parent context.Context, entry *CommitEntry, timeout time.Duration) (context.Context, context.CancelFunc, bool) {
	uploadCtx, uploadCancel := context.WithTimeout(parent, timeout)
	cq.mu.Lock()
	if entry.canceled {
		cq.mu.Unlock()
		uploadCancel()
		return nil, nil, false
	}
	entry.cancelUpload = uploadCancel
	cq.mu.Unlock()
	cleanup := func() {
		cq.mu.Lock()
		entry.cancelUpload = nil
		cq.mu.Unlock()
		uploadCancel()
	}
	return uploadCtx, cleanup, true
}

func (cq *CommitQueue) rejectAbandonedLayer() error {
	cq.mu.Lock()
	abandoned := cq.abandoned
	cq.mu.Unlock()
	if abandoned {
		return errLayerRolledBack
	}
	return nil
}

func (cq *CommitQueue) commitNowPathLocked(ctx context.Context, entry *CommitEntry) error {
	if err := cq.rejectAbandonedLayer(); err != nil {
		return err
	}
	release, discard, err := cq.beginImmediateMutationCommit(ctx, entry, true)
	if err != nil {
		return err
	}
	if discard {
		cq.discardEntry(entry)
		return nil
	}
	if release != nil {
		defer release()
	}
	return cq.commitNowClaimedPathLocked(ctx, entry)
}

func (cq *CommitQueue) commitNowClaimedPathLocked(ctx context.Context, entry *CommitEntry) error {
	if cq.isCanceledImmediateEntry(entry) {
		cq.removeFromQueue(entry)
		return nil
	}
	if cq.discardSupersededEntry(entry) || cq.discardLandedAncestor(ctx, entry) {
		return nil
	}
	if entry.modeRetryRev != nil {
		return cq.finishCommit(entry, *entry.modeRetryRev, nil)
	}
	committedRev, err := cq.uploadEntry(ctx, entry)
	if err != nil {
		if errors.Is(err, errCommitPayloadStale) {
			// Report a partial resolution: the bytes are durable, but if the
			// entry's post-commit bookkeeping (its pending chmod, for
			// instance) failed, a strict synchronous caller must not be told
			// durability succeeded.
			if resolved, postErr := cq.resolveStalePayloadAsIdempotent(ctx, entry); resolved {
				return postErr
			}
		}
		if cq.perf != nil {
			cq.perf.commitFailure.add(1)
		}
		return err
	}
	if cq.isCanceledImmediateEntry(entry) {
		cq.removeFromQueue(entry)
		return nil
	}
	if err := cq.onCommitSuccess(entry, entry.BaseRev, committedRev); err != nil {
		if cq.perf != nil {
			cq.perf.commitFailure.add(1)
		}
		return err
	}
	return nil
}

func (cq *CommitQueue) beginImmediateMutationCommit(ctx context.Context, entry *CommitEntry, pathLocked bool) (func(), bool, error) {
	if cq == nil || entry == nil || entry.Inode == 0 || entry.MutationSeq == 0 {
		return nil, false, nil
	}
	for {
		cq.mu.Lock()
		newer := false
		older := false
		samePathWorker := pathLocked && cq.inFlight[entry.Path] != nil
		for _, active := range cq.inFlight {
			if active == nil || active.canceled || active == entry || (pathLocked && active.Path == entry.Path) || active.Inode != entry.Inode || active.MutationSeq == 0 {
				continue
			}
			if active.MutationSeq > entry.MutationSeq {
				newer = true
			} else if active.MutationSeq <= entry.MutationSeq {
				older = true
			}
		}
		for active := range cq.immediate {
			if active == nil || active.canceled || active == entry || (pathLocked && active.Path == entry.Path) || active.Inode != entry.Inode || active.MutationSeq == 0 {
				continue
			}
			if active.MutationSeq > entry.MutationSeq {
				newer = true
			} else if active.MutationSeq <= entry.MutationSeq {
				older = true
			}
		}
		for _, queued := range cq.queue {
			if queued == nil || queued.canceled || queued == entry || (pathLocked && queued.Path == entry.Path) || queued.Inode != entry.Inode || queued.MutationSeq == 0 {
				continue
			}
			if samePathWorker && queued.MutationSeq < entry.MutationSeq {
				continue
			}
			if queued.MutationSeq > entry.MutationSeq {
				newer = true
			} else if queued.MutationSeq <= entry.MutationSeq {
				older = true
			}
		}
		if newer && cq.serializeMutationInodes {
			cq.mu.Unlock()
			return nil, true, nil
		}
		if !older && !newer && (pathLocked || cq.inFlight[entry.Path] == nil) {
			if cq.immediate == nil {
				cq.immediate = make(map[*CommitEntry]struct{})
			}
			cq.immediate[entry] = struct{}{}
			cq.mu.Unlock()
			return func() { cq.endImmediate(entry) }, false, nil
		}
		cq.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, false, ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func (cq *CommitQueue) endImmediate(entry *CommitEntry) {
	if cq == nil || entry == nil {
		return
	}
	cq.mu.Lock()
	delete(cq.immediate, entry)
	cq.pruneLandedLocked()
	cq.notifyParkedLocked()
	cq.mu.Unlock()
}

// uploadEntry uploads entry data to the server. Returns (committedRev, error).
// committedRev is the revision the server attributed to this publication,
// from either the direct-PUT response or the multipart completion echo. It is
// 0 when the server did not expose one, in which case the caller falls back to
// expectedRevision+1.
func (cq *CommitQueue) uploadEntry(ctx context.Context, entry *CommitEntry) (int64, error) {
	if cq.shadows == nil {
		return 0, fmt.Errorf("no shadow store")
	}

	if cq.BeforeUpload != nil {
		if err := cq.BeforeUpload(ctx, entry.Path); err != nil {
			return 0, err
		}
	}
	apiPath := cq.remotePath(entry.Path)
	if err := cq.validateEntryPayloadFreshCtx(ctx, entry); err != nil {
		return 0, err
	}
	// Validation may safely authorize a base-zero staging.PendingNew direct child to
	// overwrite the exact parent revision this live queue just landed.
	expectedRevision := entry.BaseRev
	if entry.Kind == staging.PendingOverwrite && expectedRevision <= 0 {
		resolvedRev, emptied, err := cq.reclaimEmptyOccupant(ctx, entry, apiPath)
		if err != nil {
			return 0, err
		}
		if !emptied {
			// Not empty (or not statable): the base revision is genuinely
			// required and genuinely missing. Refuse rather than overwrite an
			// object whose revision cannot be named.
			return 0, fmt.Errorf("missing base revision for overwrite: %s", entry.Path)
		}
		expectedRevision = resolvedRev
	}

	var selfSum [sha256.Size]byte
	var selfSumValid bool
	var priorReadErr error
	if baseRev, baseRes, baseMode, baseLayout, ok := entry.reservedBase(); ok && baseMode != nil && entry.createdAttemptValid && !entry.createdAttemptMatchesSelf {
		differs := entry.Size != entry.createdAttemptSize
		if !differs {
			sum, err := cq.entrySHA256(ctx, entry)
			if err != nil {
				return 0, err
			}
			selfSum, selfSumValid = sum, true
			differs = sum != entry.createdAttemptSum
		}
		if !differs {
			entry.createdAttemptMatchesSelf = true
		} else {
			if baseRes == "" {
				return 0, client.ErrResourceMismatch
			}
			rev, verr := verifySelfLanding(ctx, cq.client, apiPath, entry.createdAttemptSize, entry.createdAttemptSum, baseRev, baseRes, baseMode)
			if verr != nil {
				if entry.Size <= 0 || !client.IsForbidden(verr) {
					return 0, verr
				}
				priorReadErr = verr
			} else if rev > 0 {
				if cq.index != nil && entry.putGen() != 0 {
					if err := cq.index.RebaseCreatedLandingIfGeneration(entry.Path, entry.putGen(), rev, baseRes); err != nil {
						return 0, err
					}
				}
				if entry.HasMode && remoteChmodMode(entry.Mode) == remoteChmodMode(*baseMode) {
					entry.Mode = 0
					entry.HasMode = false
				}
				entry.Kind = staging.PendingOverwrite
				entry.BaseRev = rev
				entry.BaseResourceID = baseRes
				entry.reservedResourceID = baseRes
				entry.reservedLayout = baseLayout
				entry.reservedMode = new(*baseMode)
				entry.LandedResourceID = baseRes
				entry.createID = ""
				entry.created = client.CreateFileResult{}
				entry.createdAttemptSize = 0
				entry.createdAttemptSum = [sha256.Size]byte{}
				entry.createdAttemptValid = false
				entry.createdAttemptMatchesSelf = false
				expectedRevision = rev
			}
		}
	}

	createMode := needsModeCreate(entry.Kind, expectedRevision, entry.HasMode, entry.Mode)
	if entry.createID != "" || entry.created.Revision > 0 || createMode && (cq.closeSync || cq.client.CachedBatchWriteModeSupported()) {
		layout := client.ContentLayoutSingle
		if cq.extentTakeoverEnabled() && entry.Size > 0 && cq.extentRouteFor(entry.Path, entry.Size) {
			layout = client.ContentLayoutExtent
		}
		// A conflicting occupant is never a safe target for this create.
		entry.DisableAutoResolveLWW = true
		err := createForUpload(ctx, cq.client, apiPath, layout, entry.Mode, entry.Size == 0, &entry.createID, &entry.created, func() error {
			entry.LandedResourceID = entry.created.ResourceID
			if cq.index == nil {
				return nil
			}
			return cq.index.RecordCreateIfGeneration(entry.Path, entry.putGen(), entry.createID, entry.created)
		})
		if err != nil {
			return 0, err
		}
		if entry.Size == 0 {
			return entry.created.Revision, nil
		}
		expectedRevision = entry.created.Revision
	}

	if priorReadErr == nil {
		if _, baseRes, _, _, ok := entry.reservedBase(); ok && baseRes != "" && !entry.createdAttemptMatchesSelf {
			if !selfSumValid {
				sum, err := cq.entrySHA256(ctx, entry)
				if err != nil {
					return 0, err
				}
				selfSum = sum
			}
			if cq.index != nil && entry.putGen() != 0 {
				if err := cq.index.RecordCreateAttemptIfGeneration(entry.Path, entry.putGen(), entry.Size, selfSum); err != nil {
					return 0, err
				}
			}
			entry.createdAttemptSize = entry.Size
			entry.createdAttemptSum = selfSum
			entry.createdAttemptValid = true
			entry.createdAttemptMatchesSelf = true
		}
	}

	expectedRes, err := cq.overwriteModeResource(entry)
	if err != nil {
		return 0, err
	}
	expectedRes = cmp.Or(entry.created.ResourceID, expectedRes)
	ctx = client.WithExpectedResource(ctx, expectedRes)
	// Seed the sink from the reservation. Older completion replies may
	// omit the ID, including when an extent session falls back to classic.
	entry.LandedResourceID = cmp.Or(entry.created.ResourceID, entry.reservedResourceID)
	rev, err := cq.uploadContent(ctx, entry, apiPath, expectedRevision)
	if entry.Kind == staging.PendingOverwrite && expectedRes != "" && client.IsNotFound(err) {
		return 0, client.ErrResourceMismatch
	}
	if err == nil && expectedRes != "" && entry.LandedResourceID != expectedRes {
		return 0, client.ErrResourceMismatch
	}
	if baseRev, baseRes, baseMode, baseLayout, ok := entry.reservedBase(); ok && errors.Is(err, client.ErrConflict) && !errors.Is(err, client.ErrResourceMismatch) {
		if priorReadErr != nil {
			return 0, priorReadErr
		}
		// A lost response leaves the next PUT fenced at the prior revision.
		// Both workers and CommitNow must prove equality before settling it.
		if landed, verifyErr := cq.verifyReservedUpload(ctx, entry, baseRev, baseRes, baseMode); landed > 0 {
			entry.ClassicObsEpoch = 0
			entry.ExtentCommitted = baseLayout == client.ContentLayoutExtent
			entry.modeRetryRev = &landed
			return landed, nil
		} else if client.IsTransientWriteError(verifyErr) || client.IsForbidden(verifyErr) {
			return 0, verifyErr
		}
	}
	return rev, err
}

func (cq *CommitQueue) uploadContent(ctx context.Context, entry *CommitEntry, apiPath string, expectedRevision int64) (int64, error) {
	// Extent content layout: route large commits through the extent block
	// plane before the classic direct-PUT/multipart decision. Fresh
	// large files are taken over by extent sessions here; existing extent
	// files commit incrementally through PATCH dirty blocks.
	entry.ClassicObsEpoch = 0
	if committedRev, handled, err := cq.uploadExtentEntry(ctx, entry, apiPath, expectedRevision); handled {
		return committedRev, err
	}
	entry.ClassicObsEpoch = cq.currentClassicEpoch()
	ctx = client.WithCompletedResourceSink(ctx, &entry.LandedResourceID)

	// ShadowSpill entries: stream directly from shadow file to avoid loading
	// multi-GiB files into memory. Uses io.SectionReader over the shadow fd.
	if entry.ShadowSpill {
		start := time.Now()
		committedRev, err := cq.uploadShadowSpill(ctx, entry, expectedRevision)
		if cq.perf != nil {
			var bytes uint64
			if entry.Size > 0 {
				bytes = uint64(entry.Size)
			}
			cq.perf.recordRemoteOp(perfRemoteWrite, err, time.Since(start), bytes)
		}
		return committedRev, err
	}

	// Non-ShadowSpill: read full content into memory.
	data, err := cq.readEntryPayloadCtx(ctx, entry)
	if err != nil {
		return 0, fmt.Errorf("read shadow: %w", err)
	}

	// Route based on entry.Size (metadata at enqueue time), NOT len(data).
	// Files under directPutThreshold use direct PUT to skip the multipart
	// initiate/presign/complete/finalize overhead (~440ms). When threshold
	// is 0 (no server value cached) we deliberately do not direct-PUT
	// non-empty files: the server may be configured below 50KB and would
	// reject the simple PUT. Zero-byte files keep direct PUT because V2
	// initiate rejects total_size=0.
	threshold := cq.directPutThreshold()
	useDirectPUT := entry.Size == 0 || (threshold > 0 && entry.Size < threshold)
	if useDirectPUT {
		start := time.Now()
		committedRev, err := cq.client.WriteCtxConditionalWithRevision(ctx, apiPath, data, expectedRevision)
		if cq.perf != nil {
			cq.perf.recordRemoteOp(perfRemoteWrite, err, time.Since(start), uint64(len(data)))
		}
		return committedRev, err
	}

	// Larger non-ShadowSpill files: multipart upload.
	start := time.Now()
	committedRev, err := uploadBufferedRemoteFileWithRevision(ctx, cq.client, apiPath, data, expectedRevision)
	if cq.perf != nil {
		cq.perf.recordRemoteOp(perfRemoteWrite, err, time.Since(start), uint64(len(data)))
	}
	return committedRev, err
}

func (cq *CommitQueue) removeFromQueue(entry *CommitEntry) {
	cq.mu.Lock()
	defer cq.mu.Unlock()
	cq.removeFromQueueLocked(entry)
}

func (cq *CommitQueue) removeFromQueueLocked(entry *CommitEntry) {
	cq.stopDelayedLocked(entry)
	for i, e := range cq.queue {
		if e == entry {
			cq.queue = append(cq.queue[:i], cq.queue[i+1:]...)
			cq.removeQueuedLocked(entry)
			cq.pruneLandedLocked()
			cq.notifyParkedLocked()
			return
		}
	}
}

func (cq *CommitQueue) addQueuedLocked(entry *CommitEntry) {
	if cq.queuedByPath == nil || entry == nil {
		return
	}
	entries := cq.queuedByPath[entry.Path]
	if entries == nil {
		entries = make(map[*CommitEntry]struct{})
		cq.queuedByPath[entry.Path] = entries
	}
	entries[entry] = struct{}{}
}

func (cq *CommitQueue) removeQueuedLocked(entry *CommitEntry) {
	if cq.queuedByPath == nil || entry == nil {
		return
	}
	entries := cq.queuedByPath[entry.Path]
	if entries == nil {
		return
	}
	delete(entries, entry)
	if len(entries) == 0 {
		delete(cq.queuedByPath, entry.Path)
	}
}

func (cq *CommitQueue) hasQueuedPathLocked(path string) bool {
	if cq.queuedByPath != nil {
		return len(cq.queuedByPath[path]) > 0
	}
	for _, e := range cq.queue {
		if e.Path == path {
			return true
		}
	}
	return false
}

func (cq *CommitQueue) rebuildQueuedIndexLocked() {
	if cq.queuedByPath == nil {
		return
	}
	cq.queuedByPath = make(map[string]map[*CommitEntry]struct{}, len(cq.queue))
	for _, e := range cq.queue {
		cq.addQueuedLocked(e)
	}
}

func (cq *CommitQueue) onCommitSuccess(entry *CommitEntry, expectedRevision, committedRev int64) error {
	if entry.created.Revision > 0 && entry.Size > 0 {
		expectedRevision = entry.created.Revision
	}
	return cq.onCommitSuccessWithOptions(entry, expectedRevision, committedRev, false)
}

func (cq *CommitQueue) onCommitSuccessWithOptions(entry *CommitEntry, expectedRevision, committedRev int64, remoteModeAlreadyApplied bool) error {
	committedRev = committedRevisionForExpectedRevision(expectedRevision, committedRev)
	// Only the initial create can assume 0644. Once a chmod has run, a
	// later change back to 0644 must be applied, including after restart.
	appliedMode := uploadedMode(entry.Kind, entry.Mode, entry.created, remoteModeAlreadyApplied)
	if cq.index != nil && entry.putGen() != 0 {
		if err := cq.index.MarkUploaded(entry.Path, entry.putGen(), committedRev, entry.LandedResourceID, appliedMode); err != nil {
			if errors.Is(err, client.ErrResourceMismatch) {
				return err
			}
			safeLogPrintf("commit queue: cannot persist pending chmod for %s: %v (continuing cleanup)", entry.Path, err)
		}
	}
	cq.rememberLanded(entry.Path, committedRev, entry.Size, cq.checksumLandedPayload(entry), entry.SnapshotID, entry.liveAncestors...)
	cq.recordCommitSeq(entry.Path)
	// The image landed remotely: a previously recorded terminal failure for
	// this path must not fail later durability barriers. Clear it before the
	// entry leaves the queue (same visibility window as rememberLanded).
	cq.clearTerminalFailure(entry.Path)
	if cq.OnUploaded != nil {
		cq.OnUploaded(entry, committedRev)
	}

	return cq.finishCommit(entry, committedRev, appliedMode)
}

// finishCommit resumes post-upload work without repeating publication callbacks.
func (cq *CommitQueue) finishCommit(entry *CommitEntry, committedRev int64, appliedMode *uint32) error {
	// Handle chmods take the index path lock independently of cq.PathLock.
	// PutGen identifies the payload. Generation identifies the mode we applied.
	var markerErr error
	policy := initialChmodPolicy(entry.created)
	if entry.modeRetryRev != nil || entry.Kind == staging.PendingChmod {
		policy = chmodRetry
	}
	for {
		mode, hasMode := entry.Mode, entry.HasMode
		var meta *staging.WriteBackMeta
		var appliedMetaGen uint64
		if cq.index != nil {
			meta, _ = cq.index.GetMeta(entry.Path)
			if entry.putGen() != 0 {
				if meta.PutGen() != entry.putGen() {
					// A replacement owns the path, including its journal and shadow.
					cq.removeFromQueue(entry)
					return nil
				}
				appliedMetaGen = meta.Generation
			}
			if meta != nil && meta.HasMode {
				mode, hasMode = meta.Mode, true
			}
		}

		if hasMode && entry.Kind == staging.PendingOverwrite {
			id, err := resolveOverwriteModeResource(entry.BaseResourceID, hasMode, entry.recovered, meta)
			if err != nil || id != "" && entry.LandedResourceID != id {
				return client.ErrResourceMismatch
			}
		}
		if hasMode && (appliedMode == nil || mode != *appliedMode) {
			if err := applyPostUploadMode(context.Background(), cq.client, cq.perf, cq.remotePath(entry.Path), entry.LandedResourceID, mode, policy); err != nil {
				entry.modeRetryRev = &committedRev
				return fmt.Errorf("%w: %w", errCommitPostUpload, err)
			}
			appliedMode = &mode
		}
		policy = chmodRetry

		// A path-wide marker must never mask a newer pending WAL frame.
		if cq.journal != nil {
			if appliedMetaGen != 0 {
				var matched bool
				matched, markerErr = cq.index.AppendCommitIfGeneration(entry.Path, appliedMetaGen, cq.journal)
				if !matched {
					continue
				}
			} else {
				markerErr = cq.journal.AppendSync(staging.JournalEntry{Op: staging.JournalCommit, Path: entry.Path})
			}
			if markerErr != nil {
				safeLogPrintf("commit queue: journal commit marker not durable for %s: %v (continuing cleanup)", entry.Path, markerErr)
			}
		}

		// Seed the read cache and let the staging handle retain its shadow
		// once, even if UpdateMode wins the race with retirement below.
		if cq.OnSuccess != nil && !entry.successNotified {
			cq.OnSuccess(entry, committedRev)
			entry.successNotified = true
		}
		if appliedMetaGen == 0 {
			break
		}
		if markerErr == nil {
			if cq.index.RemoveIfGeneration(entry.Path, appliedMetaGen) {
				break
			}
			continue
		}

		// The fence itself retires the pending entry. Keep the shadow until
		// the generation matches so a racing chmod can still be retried.
		marked, err := cq.index.MarkCommittedIfGeneration(entry.Path, appliedMetaGen, entry.ShadowGen)
		if err != nil {
			safeLogPrintf("commit queue: replay fence for %s failed: %v (pending entry kept)", entry.Path, err)
			break
		}
		if marked {
			break
		}
	}

	if cq.shadows != nil {
		retained := false
		if keep, ok := cq.retainedShadows.LoadAndDelete(entry.Path); ok && keep == entry.ShadowGen {
			// The staging handle kept newer local bytes: the shadow stays as
			// the restore source for this landing's evicted parts.
			retained = true
			if entry.ShadowGen != 0 {
				cq.retainedLiveShadows.Store(entry.Path, entry.ShadowGen)
			}
		} else if prev, pok := cq.retainedLiveShadows.LoadAndDelete(entry.Path); pok {
			if prevGen, gok := prev.(staging.ContentGen); gok && prevGen != 0 && prevGen != entry.ShadowGen {
				cq.shadows.RemoveIfGeneration(entry.Path, prevGen)
			}
		}
		if !retained && entry.ShadowGen != 0 {
			if markerErr != nil {
				// Without a durable marker, make the unlink durable too.
				removed, derr := cq.shadows.RemoveIfGenerationDurable(entry.Path, entry.ShadowGen)
				if removed && derr != nil {
					safeLogPrintf("commit queue: shadow removal for %s was not made durable: %v", entry.Path, derr)
				}
			} else {
				cq.shadows.RemoveIfGeneration(entry.Path, entry.ShadowGen)
			}
		}
	}
	cq.mu.Lock()
	entry.settled = true
	cq.mu.Unlock()
	if cq.OnCleanup != nil {
		cq.OnCleanup(entry)
	}

	// Remove from queue AFTER all cleanup so WaitPath sees the entry
	// until bookkeeping is complete.
	cq.removeFromQueue(entry)

	if cq.perf != nil {
		cq.perf.commitSuccess.add(1)
	}
	safeLogPrintf("commit queue: successfully uploaded %s (%d bytes, rev=%d)", entry.Path, entry.Size, committedRev)
	return nil
}

func overwriteTargetChanged(expectedRes string, st *client.StatResult, err error) bool {
	return expectedRes != "" && (client.IsNotFound(err) || err == nil && st.ResourceID != expectedRes)
}

// A resource precondition can fail with the same 409 as a revision conflict.
// Only the original inode can justify adopting or retrying a chmod overwrite.
func (cq *CommitQueue) statForConflict(ctx context.Context, entry *CommitEntry, apiPath string) (*client.StatResult, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	start := time.Now()
	st, err := cq.client.StatCtx(ctx, apiPath)
	cq.perf.recordRemoteOp(perfRemoteStat, err, time.Since(start), 0)
	if id, resourceErr := cq.overwriteModeResource(entry); resourceErr != nil || overwriteTargetChanged(id, st, err) {
		return nil, client.ErrResourceMismatch
	}
	return st, err
}

// tryAutoResolveConflict attempts to resolve a 409 conflict automatically.
// It fetches the server's current revision and content, then:
// - If local shadow matches server content → idempotent (mark success)
// - If local shadow differs → LWW re-upload with the new revision
// - If re-upload also 409s or any step fails → fall back to terminal failure
//
// This covers ~80% of agent conflict scenarios (whole-file overwrites) without
// requiring 3-way merge. Max 1 retry to avoid write amplification.
func (cq *CommitQueue) tryAutoResolveConflict(entryCtx context.Context, entry *CommitEntry) {
	if cq.discardSupersededEntry(entry) {
		return
	}
	// Bail early if the file was deleted locally while queued.
	if cq.isEntryCanceled(entry) || entryCtx.Err() != nil {
		cq.removeFromQueue(entry)
		safeLogPrintf("commit queue: auto-resolve skipped for %s (canceled)", entry.Path)
		return
	}

	// Both the create retry and LWW overwrite bypass uploadEntry.
	entryCtx = client.WithCompletedResourceSink(entryCtx, &entry.LandedResourceID)
	// ShadowSpill large files: full-memory ReadAll + bytes.Equal would OOM
	// for multi-GiB files, so no LWW. But the idempotent case (crash after
	// upload completed, before the local cleanup — the common large-file
	// crash window) is resolvable with a bounded-memory chunked compare.
	if entry.ShadowSpill {
		cq.tryResolveShadowSpillIdempotent(entryCtx, entry)
		return
	}

	if cq.shadows == nil {
		cq.finishResolveFailure(entryCtx, entry, nil)
		return
	}

	// Read local shadow content.
	localData, err := cq.readEntryPayloadCtx(entryCtx, entry)
	if err != nil {
		// Shadow may have been removed by a concurrent CancelPath/CancelPrefix
		// (Unlink/Rmdir). Treat as canceled rather than a true conflict.
		if cq.isEntryCanceled(entry) || entryCtx.Err() != nil {
			cq.removeFromQueue(entry)
			safeLogPrintf("commit queue: auto-resolve skipped for %s (canceled mid-read)", entry.Path)
			return
		}
		if errors.Is(err, errCommitPayloadStale) {
			safeLogPrintf("commit queue: auto-resolve rejected stale payload for %s: %v", entry.Path, err)
			cq.finishResolveFailure(entryCtx, entry, err)
			return
		}
		safeLogPrintf("commit queue: auto-resolve failed for %s: read shadow: %v", entry.Path, err)
		cq.finishResolveFailure(entryCtx, entry, err)
		return
	}
	apiPath := cq.remotePath(entry.Path)

	// Fetch server's current state: revision + content.
	// Use per-RPC timeouts so that a slow Read doesn't starve the Upload budget.
	stat, err := cq.statForConflict(entryCtx, entry, apiPath)
	if err != nil {
		if client.IsNotFound(err) {
			// 409 but no committed remote file: the conflict came from
			// upload-session state (e.g. a session orphaned by a crashed
			// client), not content — or the file was deleted remotely, in
			// which case LWW means the local write wins anyway. Retry once
			// as a create; terminal only if the retry also fails.
			if cq.isEntryCanceled(entry) || entryCtx.Err() != nil {
				cq.removeFromQueue(entry)
				safeLogPrintf("commit queue: auto-resolve skipped for %s (canceled before create retry)", entry.Path)
				return
			}
			safeLogPrintf("commit queue: conflict for %s but remote file not found, retrying upload as create", entry.Path)
			uploadCtx, uploadCancel, ok := cq.entryUploadContext(entryCtx, entry, releaseTimeout(int64(len(localData))))
			if !ok {
				cq.removeFromQueue(entry)
				safeLogPrintf("commit queue: auto-resolve skipped for %s (canceled before create retry upload)", entry.Path)
				return
			}
			uploadStart := time.Now()
			var committedRev int64
			var uploadErr error
			entry.ClassicObsEpoch = cq.currentClassicEpoch()
			if len(localData) == 0 {
				committedRev, uploadErr = cq.client.WriteCtxConditionalWithRevision(uploadCtx, apiPath, localData, 0)
			} else {
				committedRev, uploadErr = uploadBufferedRemoteFileWithRevision(uploadCtx, cq.client, apiPath, localData, 0)
			}
			uploadCancel()
			if cq.perf != nil {
				cq.perf.recordRemoteOp(perfRemoteWrite, uploadErr, time.Since(uploadStart), uint64(len(localData)))
			}
			if cq.isEntryCanceled(entry) || entryCtx.Err() != nil {
				cq.removeFromQueue(entry)
				safeLogPrintf("commit queue: auto-resolve skipped for %s (canceled during create retry upload)", entry.Path)
				return
			}
			if uploadErr != nil {
				safeLogPrintf("commit queue: create retry failed for %s: %v", entry.Path, uploadErr)
				cq.finishResolveFailure(entryCtx, entry, uploadErr)
				return
			}
			safeLogPrintf("commit queue: auto-resolved conflict for %s via create retry (no remote file)", entry.Path)
			if err := cq.onCommitSuccess(entry, 0, committedRev); err != nil {
				cq.onCommitPostUploadFailure(entry, err)
			}
			return
		}
		safeLogPrintf("commit queue: auto-resolve failed for %s: stat: %v", entry.Path, err)
		cq.finishResolveFailure(entryCtx, entry, err)
		return
	}
	serverRev := stat.Revision

	readCtx, readCancel := context.WithTimeout(entryCtx, uploadTimeout)
	readStart := time.Now()
	serverData, err := cq.client.ReadCtx(readCtx, apiPath)
	readCancel()
	if cq.perf != nil {
		cq.perf.recordRemoteOp(perfRemoteRead, err, time.Since(readStart), uint64(len(serverData)))
	}
	if err != nil {
		safeLogPrintf("commit queue: auto-resolve failed for %s: read server: %v", entry.Path, err)
		cq.finishResolveFailure(entryCtx, entry, err)
		return
	}
	if cq.maybeRebaseGrownPayloadAgainstRemote(entry, serverRev, stat.Size, serverData) {
		cq.commitGrownPayload(entryCtx, entry)
		return
	}

	// Branch 1: idempotent — content already matches server.
	if bytes.Equal(localData, serverData) {
		cq.resolveMatchingConflict(entryCtx, entry, stat)
		return
	}

	// Branch 2: LWW — re-upload local shadow with new base revision.
	if entry.DisableAutoResolveLWW {
		safeLogPrintf("commit queue: fenced conflict for %s will not LWW-rebase payload from base rev %d onto server rev %d", entry.Path, entry.payloadBaseRevision(), serverRev)
		cq.finishResolveFailure(entryCtx, entry, nil)
		return
	}
	if entry.PayloadBaseRevSet && entry.payloadBaseRevision() < serverRev {
		safeLogPrintf("commit queue: refusing LWW rebase for %s: payload base rev %d is older than server rev %d", entry.Path, entry.payloadBaseRevision(), serverRev)
		cq.finishResolveFailure(entryCtx, entry, nil)
		return
	}
	if err := cq.validateEntryPayloadFreshCtx(entryCtx, entry); err != nil {
		if cq.isEntryCanceled(entry) || entryCtx.Err() != nil {
			cq.removeFromQueue(entry)
			return
		}
		safeLogPrintf("commit queue: auto-resolve rejected stale payload for %s before LWW: %v", entry.Path, err)
		cq.finishResolveFailure(entryCtx, entry, err)
		return
	}
	if cq.discardSupersededEntry(entry) {
		return
	}
	// Re-check cancelation before the potentially expensive upload.
	if cq.isEntryCanceled(entry) || entryCtx.Err() != nil {
		cq.removeFromQueue(entry)
		safeLogPrintf("commit queue: auto-resolve aborted for %s before LWW upload (canceled)", entry.Path)
		return
	}
	expectedRes, err := cq.overwriteModeResource(entry)
	if err != nil || expectedRes != "" && stat.ResourceID != expectedRes {
		cq.finishResolveFailure(entryCtx, entry, client.ErrResourceMismatch)
		return
	}
	safeLogPrintf("commit queue: auto-resolving conflict for %s via LWW (base rev %d → server rev %d)", entry.Path, entry.BaseRev, serverRev)
	uploadCtx, uploadCancel, ok := cq.entryUploadContext(entryCtx, entry, releaseTimeout(int64(len(localData))))
	if !ok {
		cq.removeFromQueue(entry)
		safeLogPrintf("commit queue: auto-resolve aborted for %s before LWW upload (canceled)", entry.Path)
		return
	}
	uploadStart := time.Now()
	entry.ClassicObsEpoch = cq.currentClassicEpoch()
	entry.LandedResourceID = ""
	uploadCtx = client.WithExpectedResource(uploadCtx, expectedRes)
	committedRev, err := uploadBufferedRemoteFileWithRevision(uploadCtx, cq.client, apiPath, localData, serverRev)
	uploadCancel()
	if err == nil && expectedRes != "" && entry.LandedResourceID != expectedRes {
		err = client.ErrResourceMismatch
	}
	if cq.perf != nil {
		cq.perf.recordRemoteOp(perfRemoteWrite, err, time.Since(uploadStart), uint64(len(localData)))
	}
	if err != nil {
		safeLogPrintf("commit queue: auto-resolve LWW re-upload failed for %s: %v", entry.Path, err)
		cq.finishResolveFailure(entryCtx, entry, err)
		return
	}
	if cq.isEntryCanceled(entry) || entryCtx.Err() != nil {
		cq.removeFromQueue(entry)
		safeLogPrintf("commit queue: auto-resolve skipped for %s (canceled during LWW upload)", entry.Path)
		return
	}

	safeLogPrintf("commit queue: auto-resolved conflict for %s via LWW (overwrote rev %d → new upload based on rev %d)", entry.Path, entry.BaseRev, serverRev)
	if err := cq.onCommitSuccess(entry, serverRev, committedRev); err != nil {
		cq.onCommitPostUploadFailure(entry, err)
	}
}

// tryResolveShadowSpillIdempotent resolves a 409 for a ShadowSpill entry only
// in the idempotent direction: if the server content already equals the local
// shadow byte-for-byte (crash after a completed upload, before local cleanup),
// the commit is marked successful. Any divergence is a terminal conflict —
// LWW re-upload is intentionally not attempted for large files.
func (cq *CommitQueue) tryResolveShadowSpillIdempotent(entryCtx context.Context, entry *CommitEntry) {
	if cq.shadows == nil || cq.client == nil {
		cq.finishResolveFailure(entryCtx, entry, nil)
		return
	}
	if err := cq.validateEntryPayloadFreshCtx(entryCtx, entry); err != nil {
		if cq.isEntryCanceled(entry) || entryCtx.Err() != nil {
			cq.removeFromQueue(entry)
			return
		}
		safeLogPrintf("commit queue: ShadowSpill stale payload rejected for %s: %v", entry.Path, err)
		cq.finishResolveFailure(entryCtx, entry, err)
		return
	}
	apiPath := cq.remotePath(entry.Path)

	stat, err := cq.statForConflict(entryCtx, entry, apiPath)
	if err != nil {
		if client.IsNotFound(err) {
			// 409 but no committed remote file: the conflict came from
			// upload-session state (e.g. a session orphaned by a crashed
			// client mid-multipart — exactly the crash-recovery window),
			// not content. Retry once as a create; terminal only if the
			// retry also fails.
			if cq.isEntryCanceled(entry) || entryCtx.Err() != nil {
				cq.removeFromQueue(entry)
				safeLogPrintf("commit queue: ShadowSpill auto-resolve skipped for %s (canceled before create retry)", entry.Path)
				return
			}
			safeLogPrintf("commit queue: ShadowSpill conflict for %s but remote file not found, retrying upload as create", entry.Path)
			uploadCtx, uploadCancel, ok := cq.entryUploadContext(entryCtx, entry, releaseTimeout(entry.Size))
			if !ok {
				cq.removeFromQueue(entry)
				safeLogPrintf("commit queue: ShadowSpill auto-resolve skipped for %s (canceled before create retry upload)", entry.Path)
				return
			}
			uploadStart := time.Now()
			entry.ClassicObsEpoch = cq.currentClassicEpoch()
			committedRev, uploadErr := cq.uploadShadowSpill(uploadCtx, entry, 0)
			uploadCancel()
			if cq.perf != nil {
				var bytes uint64
				if entry.Size > 0 {
					bytes = uint64(entry.Size)
				}
				cq.perf.recordRemoteOp(perfRemoteWrite, uploadErr, time.Since(uploadStart), bytes)
			}
			if cq.isEntryCanceled(entry) || entryCtx.Err() != nil {
				cq.removeFromQueue(entry)
				safeLogPrintf("commit queue: ShadowSpill auto-resolve skipped for %s (canceled during create retry upload)", entry.Path)
				return
			}
			if uploadErr != nil {
				safeLogPrintf("commit queue: ShadowSpill create retry failed for %s: %v", entry.Path, uploadErr)
				cq.finishResolveFailure(entryCtx, entry, uploadErr)
				return
			}
			safeLogPrintf("commit queue: auto-resolved ShadowSpill conflict for %s via create retry (no remote file)", entry.Path)
			if err := cq.onCommitSuccess(entry, 0, committedRev); err != nil {
				cq.onCommitPostUploadFailure(entry, err)
			}
			return
		}
		safeLogPrintf("commit queue: ShadowSpill auto-resolve failed for %s: stat: %v", entry.Path, err)
		cq.finishResolveFailure(entryCtx, entry, err)
		return
	}

	fd, localSize, release, err := cq.shadows.OpenIfGeneration(entry.Path, entry.ShadowGen)
	if err != nil {
		// Shadow gone — likely canceled by a concurrent Unlink/Rmdir.
		if cq.isEntryCanceled(entry) || entryCtx.Err() != nil {
			cq.removeFromQueue(entry)
			safeLogPrintf("commit queue: ShadowSpill auto-resolve skipped for %s (canceled)", entry.Path)
			return
		}
		if errors.Is(err, errCommitPayloadStale) {
			safeLogPrintf("commit queue: ShadowSpill auto-resolve rejected stale payload for %s: %v", entry.Path, err)
		} else {
			safeLogPrintf("commit queue: ShadowSpill auto-resolve failed for %s: open shadow: %v", entry.Path, err)
		}
		cq.finishResolveFailure(entryCtx, entry, err)
		return
	}
	defer func() {
		if fd != nil {
			_ = fd.Close()
		}
		if release != nil {
			release()
		}
	}()
	if stat.Size != localSize {
		if localSize > stat.Size && stat.Size >= 0 && stat.Size <= maxLandedPayloadBytes {
			// Reuse the bounded, caller-cancelable identity read. A failed read
			// is not permission to overwrite, nor evidence of a genuine conflict.
			rev, size, body, readErr := cq.readRemoteSnapshot(entryCtx, entry.Path)
			if readErr != nil {
				cq.finishResolveFailure(entryCtx, entry, readErr)
				return
			}
			if cq.maybeRebaseGrownPayloadAgainstRemote(entry, rev, size, body) {
				_ = fd.Close()
				fd = nil
				release()
				release = nil
				cq.commitGrownPayload(entryCtx, entry)
				return
			}
		}
		cq.finishResolveFailure(entryCtx, entry, nil)
		return
	}

	buf := make([]byte, shadowSpillCompareChunk)
	for off := int64(0); off < localSize; off += shadowSpillCompareChunk {
		// Chunk-boundary cancel check bounds wasted work on multi-GiB
		// compares when the file is unlinked mid-resolve.
		if cq.isEntryCanceled(entry) || entryCtx.Err() != nil {
			cq.removeFromQueue(entry)
			safeLogPrintf("commit queue: ShadowSpill auto-resolve skipped for %s (canceled mid-compare)", entry.Path)
			return
		}
		n := int64(shadowSpillCompareChunk)
		if off+n > localSize {
			n = localSize - off
		}
		readCtx, readCancel := context.WithTimeout(entryCtx, uploadTimeout)
		readStart := time.Now()
		serverChunk, err := cq.client.ReadAtCtx(readCtx, apiPath, off, n)
		readCancel()
		if cq.perf != nil {
			cq.perf.recordRemoteOp(perfRemoteRead, err, time.Since(readStart), uint64(len(serverChunk)))
		}
		if err != nil {
			safeLogPrintf("commit queue: ShadowSpill auto-resolve failed for %s: read server @%d: %v", entry.Path, off, err)
			cq.finishResolveFailure(entryCtx, entry, err)
			return
		}
		ln, err := fd.ReadAt(buf[:n], off)
		if err != nil || int64(ln) != n {
			if cq.isEntryCanceled(entry) || entryCtx.Err() != nil {
				cq.removeFromQueue(entry)
				safeLogPrintf("commit queue: ShadowSpill auto-resolve skipped for %s (canceled mid-read)", entry.Path)
				return
			}
			safeLogPrintf("commit queue: ShadowSpill auto-resolve failed for %s: read shadow @%d: n=%d err=%v", entry.Path, off, ln, err)
			cq.finishResolveFailure(entryCtx, entry, shadowReadError(entry.Path, err))
			return
		}
		if int64(len(serverChunk)) != n || !bytes.Equal(serverChunk, buf[:n]) {
			safeLogPrintf("commit queue: ShadowSpill conflict for %s is genuine (content differs @%d), terminal failure", entry.Path, off)
			cq.finishResolveFailure(entryCtx, entry, nil)
			return
		}
	}

	// onCommitSuccess removes the shadow generation. Release the OpenIfGeneration
	// path lock first to avoid self-deadlock on generation-scoped cleanup.
	_ = fd.Close()
	fd = nil
	release()
	release = nil
	cq.resolveMatchingConflict(entryCtx, entry, stat)
}

func (cq *CommitQueue) resolveMatchingConflict(ctx context.Context, entry *CommitEntry, stat *client.StatResult) {
	confirmed, err := cq.confirmIdempotentRead(ctx, entry.Path, stat)
	if err != nil {
		cq.finishResolveFailure(ctx, entry, err)
		return
	}
	safeLogPrintf("commit queue: auto-resolved conflict for %s (idempotent, content matches server rev %d)", entry.Path, stat.Revision)
	entry.LandedResourceID = confirmed.ResourceID
	cq.finishIdempotentCommit(ctx, entry, confirmed.Revision)
}

// finishIdempotentCommit runs only after a successful equality read. Cancellation
// may have happened after that read returned, so recheck before removing staging.
func (cq *CommitQueue) finishIdempotentCommit(ctx context.Context, entry *CommitEntry, rev int64) {
	if cq.isEntryCanceled(entry) || ctx.Err() != nil {
		cq.removeFromQueue(entry)
		return
	}
	// Idempotent conflict resolution verified content bytes without proving the
	// server object is still in classic layout; do not seed classic cache here.
	entry.ClassicObsEpoch = 0
	// An equality read is not a fresh PUT that permits a pathname chmod.
	entry.modeRetryRev = &rev
	if err := cq.onCommitSuccess(entry, rev, rev); err != nil {
		cq.onCommitPostUploadFailure(entry, err)
	}
}

func (cq *CommitQueue) currentClassicEpoch() uint64 {
	if cq == nil || cq.ClassicEpoch == nil {
		return 0
	}
	return cq.ClassicEpoch()
}

func (cq *CommitQueue) onCommitPostUploadFailure(entry *CommitEntry, err error) {
	if errors.Is(err, client.ErrResourceMismatch) {
		cq.onCommitTerminalFailure(entry, err)
		return
	}
	if entry.modeRetryRev != nil && cq.retryCommit(entry, err) {
		return
	}
	if cq.perf != nil {
		cq.perf.commitFailure.add(1)
	}
	// The DATA landed but the post-upload work (deferred chmod, tags) did
	// not, so the requested outcome was never achieved. Record it for
	// outcome-aware waiters: a close-sync/strict-fsync caller that waited on
	// this path must not report success for a mode that was never committed.
	// The record is the same terminal-failure channel the data-failure path
	// uses — both mean "this path did not reach the requested state" — and it
	// is retired by the next successful commit of the path.
	cq.mu.Lock()
	if cq.terminalFailures == nil {
		cq.terminalFailures = make(map[string]pathCommitFailure)
	}
	if err == nil {
		err = errCommitPostUploadUnknown
	}
	cq.failureClock++
	cq.terminalFailures[entry.Path] = pathCommitFailure{err: err, seq: cq.failureClock}
	cq.pruneTerminalFailuresLocked()
	cq.mu.Unlock()
	cq.removeFromQueue(entry)
	safeLogPrintf("commit queue: post-upload failure for %s; local pending state preserved for retry: %v", entry.Path, err)
}

// errCommitPostUploadUnknown backs a post-upload failure that carried no
// error value: the requested metadata was not applied either way.
var errCommitPostUploadUnknown = errors.New("commit queue: post-upload work failed")

func (cq *CommitQueue) onCommitTerminalFailure(entry *CommitEntry, lastErr error) {
	// Mark the entry as conflicted in the pending index so that crash
	// recovery (RecoverPending) skips it instead of retrying forever.
	// Preserve both the shadow file and the pending metadata so the user
	// can recover their local edits manually — deleting them here would
	// silently discard the only durable copy of unsynchronised data.
	//
	// The conflict marker MUST be durable before we journal or dequeue;
	// otherwise a restart could re-enqueue the same upload.
	if cq.index != nil {
		if entry.putGen() != 0 {
			marked, err := cq.index.MarkConflictIfPutGeneration(entry.Path, entry.putGen())
			if err != nil {
				safeLogPrintf("commit queue: failed to mark conflict for %s: %v (pending data preserved; in-memory queue entry removed)", entry.Path, err)
				cq.removeFromQueue(entry)
				cq.recordCommitTerminalFailure(entry, lastErr)
				return
			}
			if !marked {
				safeLogPrintf("commit queue: stale terminal failure for %s skipped conflict marker; newer pending generation exists", entry.Path)
				cq.removeFromQueue(entry)
				return
			}
		} else if err := cq.index.MarkConflict(entry.Path); err != nil {
			// Conflict marker not durable. The in-memory queue entry is still
			// removed; RecoverPending can retry from preserved pending/shadow.
			safeLogPrintf("commit queue: failed to mark conflict for %s: %v (pending data preserved; in-memory queue entry removed)", entry.Path, err)
			cq.removeFromQueue(entry)
			cq.recordCommitTerminalFailure(entry, lastErr)
			return
		}
	}
	if cq.journal != nil {
		// "Done" is also a fence: unsynced, a restart re-enqueues the entry
		// this terminal failure just settled.
		if err := cq.journal.AppendSync(staging.JournalEntry{
			Op:   staging.JournalCommit, // treated as "done" so recovery won't re-enqueue
			Path: entry.Path,
		}); err != nil {
			safeLogPrintf("commit queue: journal done marker failed for %s: %v", entry.Path, err)
		}
	}

	// Remove from queue AFTER all cleanup so WaitPath sees the entry
	// until bookkeeping is complete.
	cq.removeFromQueue(entry)
	cq.recordCommitTerminalFailure(entry, lastErr)
}

func (cq *CommitQueue) recordCommitTerminalFailure(entry *CommitEntry, lastErr error) {
	if cq.perf != nil {
		cq.perf.commitFailure.add(1)
		cq.perf.commitTerminalFailure.add(1)
	}
	// Record the failure before this worker returns (the entry is already
	// dequeued; endInFlight follows commitOne) so any durability barrier that
	// observes the path idle through WaitPath* necessarily sees the failure.
	if lastErr == nil {
		// The data still never landed remotely; report a concrete error to
		// barriers instead of a nil that would read as success.
		lastErr = errCommitTerminalUnknown
	}
	cq.mu.Lock()
	if cq.terminalFailures == nil {
		cq.terminalFailures = make(map[string]pathCommitFailure)
	}
	cq.failureClock++
	cq.terminalFailures[entry.Path] = pathCommitFailure{err: lastErr, seq: cq.failureClock}
	cq.pruneTerminalFailuresLocked()
	cq.mu.Unlock()
	// Alertable FUSE-local error. Collectors should match
	// "drive9: error event=commit_terminal_failure" on stderr / mount-log
	// files (typically ~/.cache/drive9/mount-logs/). The drive9 server never
	// sees this line; collect it outside the sandbox. lastErr may be nil.
	// reason= distinguishes retryable upload loss from concurrency conflict
	// and layer-abandonment so alert severity can differ.
	safeLogPrintf("drive9: error event=commit_terminal_failure path=%s reason=%s err=%v detail=local_data_preserved", entry.Path, classifyCommitTerminalReason(lastErr), lastErr)
}

// RecordTerminalFailureForPath records an in-memory terminal failure for path
// without a queue entry behind it. Callers use it when a failure happened
// outside the commit worker (a rename whose preserved payload could not be
// re-paired with its new name): barriers on the path must still answer EIO
// even though nothing can be re-driven from the queue. The record is
// standalone — the unlanded bytes stay under the old pathname, so this path
// usually carries no pending entry the pruner could treat as a durable
// fallback or as proof of staleness.
func (cq *CommitQueue) RecordTerminalFailureForPath(path string, err error) {
	if cq == nil {
		return
	}
	if err == nil {
		err = errCommitTerminalUnknown
	}
	cq.mu.Lock()
	if cq.terminalFailures == nil {
		cq.terminalFailures = make(map[string]pathCommitFailure)
	}
	cq.failureClock++
	cq.terminalFailures[path] = pathCommitFailure{err: err, seq: cq.failureClock, standalone: true}
	cq.pruneTerminalFailuresLocked()
	cq.mu.Unlock()
}

// errCommitTerminalUnknown backs PathTerminalFailure when a terminal commit
// failure carried no upload error: the data never landed either way, so the
// barrier must still report failure.
var errCommitTerminalUnknown = errors.New("commit queue: terminal commit failure without a recorded upload error")

// errCommitTerminalRecovered backs PathTerminalFailure's durable fallback: the
// in-memory record died with the previous process, but the conflict-marked
// pending entry it left behind still describes data that never landed.
var errCommitTerminalRecovered = errors.New("commit queue: pending entry preserved for manual recovery after a terminal commit failure")

// terminalFailuresLimit bounds terminalFailures the way landedLimit bounds
// landed. Eviction is only allowed for records the barrier can still
// re-derive: one whose path still carries a PendingConflict marker (the
// fallback below reports it), plus — for worker records only — one whose
// pending state is already gone (stale). A standalone record with no marker
// at its path must stay regardless: its bytes sit under a different (old)
// pathname, so the absence of pending state here is not staleness but the
// record's normal shape, and evicting it would let fsync claim durability for
// data that never landed.
const terminalFailuresLimit = 64

func (cq *CommitQueue) pruneTerminalFailuresLocked() {
	if cq.index == nil {
		// No durable marker backs any record; evicting one would lose the
		// only copy of an unresolved failure.
		return
	}
	for len(cq.terminalFailures) > terminalFailuresLimit {
		// Evict the oldest EVICTABLE record: one whose path still carries a
		// PendingConflict marker (the fallback in PathTerminalFailure keeps
		// answering it — standalone or not), or a worker record whose pending
		// state is already gone (stale). A record with a live non-conflict
		// entry, and a standalone record with no marker at all, are the only
		// witnesses of an unresolved failure and are skipped, not dropped.
		var oldestPath string
		var oldestSeq uint64
		first := true
		for path, failure := range cq.terminalFailures {
			meta, hasMeta := cq.index.GetMeta(path)
			if hasMeta && meta != nil && meta.Kind != staging.PendingConflict {
				continue // live non-conflict entry: the record is the only witness
			}
			markerBacked := hasMeta && meta != nil
			if failure.standalone && !markerBacked {
				continue // nothing at this path can re-derive a standalone record
			}
			if first || failure.seq < oldestSeq {
				oldestPath, oldestSeq, first = path, failure.seq, false
			}
		}
		if first {
			return // nothing evictable
		}
		delete(cq.terminalFailures, oldestPath)
	}
}

// clearTerminalFailure drops the recorded terminal failure for path: a newer
// commit landed, so later durability barriers must not keep reporting EIO.
func (cq *CommitQueue) clearTerminalFailure(path string) {
	cq.mu.Lock()
	delete(cq.terminalFailures, path)
	cq.mu.Unlock()
}

// CancelQueuedForRename stops every queued or in-flight entry for path and
// journals the rename's done marker fencing the path's earlier fsync frames.
// Unlike CancelPath the caller already holds the writeback path locks, so no
// staging or worker can publish in between — a worker blocked ahead of the
// upload aborts on the cancelled entry context once it gets the lock. Local
// shadow/pending state is preserved: the caller moves it to the new name,
// where the re-driven landing carries the durability obligation. Without the
// marker a restart would replay the old frames and re-upload the dead name.
func (cq *CommitQueue) CancelQueuedForRename(path string) error {
	if cq == nil {
		return nil
	}
	if cq.isAbandoned() {
		return errLayerRolledBack
	}
	for _, cancel := range cq.cancelPathEntries(path) {
		cancel()
	}
	if cq.journal == nil {
		return nil
	}
	if err := cq.journal.AppendSync(staging.JournalEntry{Op: staging.JournalUnlink, Path: path}); err != nil {
		return fmt.Errorf("journal rename marker for %s: %w", path, err)
	}
	return nil
}

// recordCommitSeq stamps path's commit sequence — every successful commit,
// unconditionally (see commitSeq). Guarded by cq.mu. A stamp recorded while
// a rename window is open may be the very landing that window's delta
// comparisons or rekey fences still have to observe, so every window whose
// universe covers the path pins it for its own lifetime.
func (cq *CommitQueue) recordCommitSeq(path string) {
	cq.mu.Lock()
	defer cq.mu.Unlock()
	cq.commitClock++
	if cq.commitSeq == nil {
		cq.commitSeq = make(map[string]uint64)
	}
	cq.commitSeq[path] = cq.commitClock
	for _, win := range cq.commitSeqWindows {
		if win.covers(path) {
			cq.pinCommitSeqToLocked(win, path)
		}
	}
	cq.trimCommitSeqLocked()
}

// maxCommitSeqStamps bounds the unconditional commit-stamp table. Every
// successful upload inserts its pathname, so an unbounded table would retain
// every distinct name a long-lived mount ever committed — and each
// CommitSeqsUnderPrefix/LandedSnapshotsForRename snapshot would scan all of
// them under cq.mu, stalling queue work on already-deleted files.
const maxCommitSeqStamps = 4096

// commitSeqLimitLocked mirrors landedLimitLocked's bound rule.
func (cq *CommitQueue) commitSeqLimitLocked() int {
	limit := maxCommitSeqStamps
	if cq.maxPending > limit/2 && cq.maxPending <= int(^uint(0)>>1)/2 {
		limit = 2 * cq.maxPending
	}
	return limit
}

// trimCommitSeqLocked bounds the commit-stamp table: pinned paths (an open
// rename window may still compare them) are never evicted; the oldest
// UNPINNED stamps go first. Pins are only ever taken for stamped paths, so
// the reclaimable mass is derivable WITHOUT a scan: when the unpinned
// remainder already fits the target — the all-pinned case of a wide rename
// window included — the O(n) candidate pass is skipped entirely, and a
// later commit must not rescan an unreclaimable table under the mutex.
// Otherwise the trim amortizes: one sorted batch per overflow, evicting down
// to half the bound instead of rescanning on every later record.
func (cq *CommitQueue) trimCommitSeqLocked() {
	limit := cq.commitSeqLimitLocked()
	if len(cq.commitSeq) <= limit {
		return
	}
	// Evict down to half the bound (see the comment above).
	overflow := len(cq.commitSeq) - limit/2
	if len(cq.commitSeq)-len(cq.commitSeqPins) <= limit/2 {
		return // nothing reclaimable can reach the target: skip the scan
	}
	type stamp struct {
		path string
		seq  uint64
	}
	candidates := make([]stamp, 0, len(cq.commitSeq))
	for path, seq := range cq.commitSeq {
		if _, pinned := cq.commitSeqPins[path]; pinned {
			continue
		}
		candidates = append(candidates, stamp{path: path, seq: seq})
	}
	sort.Slice(candidates, func(i, j int) bool { return candidates[i].seq < candidates[j].seq })
	if overflow > len(candidates) {
		overflow = len(candidates)
	}
	for _, s := range candidates[:overflow] {
		delete(cq.commitSeq, s.path)
	}
}

// CommitSeqWindow scopes one rename flow's commit-stamp obligations. The
// rename flow snapshots unconditional stamps before its remote RPC and
// compares them after it (in-window landing detection, failure-record rekey
// fences): the window pins, for its OWN lifetime — not a global union —
// every stamp recorded for its endpoints or under either rename prefix plus
// every stamp its snapshots return, so trimming can never hide a landing the
// flow still has to observe while finished sibling windows reclaim freely.
type CommitSeqWindow struct {
	cq        *CommitQueue
	id        uint64
	oldPath   string
	newPath   string
	oldPrefix string
	newPrefix string
	pins      map[string]struct{}
}

// covers reports whether path belongs to the window's obligation universe:
// one of the renamed endpoints, or any path under either non-empty endpoint prefix.
func (win *CommitSeqWindow) covers(path string) bool {
	if path == "" {
		return false
	}
	return (win.oldPath != "" && path == win.oldPath) ||
		(win.newPath != "" && path == win.newPath) ||
		(win.oldPrefix != "" && strings.HasPrefix(path, win.oldPrefix)) ||
		(win.newPrefix != "" && strings.HasPrefix(path, win.newPrefix))
}

// BeginCommitSeqWindow opens a rename or single-endpoint commit-stamp obligation
// window. Empty endpoints are omitted so single-path callers (newPath == "") do
// not synthesize a "/" prefix that would pin unrelated mount commits.
func (cq *CommitQueue) BeginCommitSeqWindow(oldPath, newPath string) *CommitSeqWindow {
	if cq == nil {
		return nil
	}
	cq.mu.Lock()
	defer cq.mu.Unlock()
	cq.commitSeqWindowSeq++
	if cq.commitSeqWindows == nil {
		cq.commitSeqWindows = make(map[uint64]*CommitSeqWindow)
	}
	var oldPrefix, newPrefix string
	if oldPath != "" {
		oldPrefix = strings.TrimSuffix(oldPath, "/") + "/"
	}
	if newPath != "" {
		newPrefix = strings.TrimSuffix(newPath, "/") + "/"
	}
	win := &CommitSeqWindow{
		cq:        cq,
		id:        cq.commitSeqWindowSeq,
		oldPath:   oldPath,
		newPath:   newPath,
		oldPrefix: oldPrefix,
		newPrefix: newPrefix,
		pins:      make(map[string]struct{}),
	}
	cq.commitSeqWindows[win.id] = win
	// The endpoints' PRE-EXISTING stamps feed the flow's delta baselines and
	// must stay readable for the window's lifetime.
	for _, p := range []string{oldPath, newPath} {
		if p == "" {
			continue
		}
		if _, ok := cq.commitSeq[p]; ok {
			cq.pinCommitSeqToLocked(win, p)
		}
	}
	return win
}

// End closes the window: exactly ITS pins die with it (overlapping windows
// keep theirs), and the table is trimmed right away so the bound is restored
// without waiting for unrelated future commits.
func (win *CommitSeqWindow) End() {
	if win == nil || win.cq == nil {
		return
	}
	cq := win.cq
	cq.mu.Lock()
	defer cq.mu.Unlock()
	if _, ok := cq.commitSeqWindows[win.id]; !ok {
		return // already ended
	}
	delete(cq.commitSeqWindows, win.id)
	for path := range win.pins {
		cq.unpinCommitSeqLocked(path)
	}
	cq.trimCommitSeqLocked()
}

// CommitSeqsUnderPrefix is the window-scoped variant of the queue's method:
// every stamp the snapshot returns is pinned to THIS window, so the flow's
// later delta comparisons still observe it even once trimming would
// otherwise reclaim it.
func (win *CommitSeqWindow) CommitSeqsUnderPrefix(prefix string) map[string]uint64 {
	if win == nil || win.cq == nil {
		return nil
	}
	cq := win.cq
	cq.mu.Lock()
	defer cq.mu.Unlock()
	out := map[string]uint64{}
	for path, seq := range cq.commitSeq {
		if strings.HasPrefix(path, prefix) {
			out[path] = seq
		}
	}
	for path := range out {
		cq.pinCommitSeqToLocked(win, path)
	}
	return out
}

// LandedSnapshotsForRename is the window-scoped variant of the queue's
// method: every stamp the snapshot returns is pinned to THIS window for the
// flow's later rekey-fence comparisons.
func (win *CommitSeqWindow) LandedSnapshotsForRename(newPath, newPrefix string) map[string]uint64 {
	if win == nil || win.cq == nil {
		return nil
	}
	cq := win.cq
	cq.mu.Lock()
	defer cq.mu.Unlock()
	out := map[string]uint64{}
	for path, seq := range cq.commitSeq {
		if path == newPath || strings.HasPrefix(path, newPrefix) {
			out[path] = seq
		}
	}
	for path := range out {
		cq.pinCommitSeqToLocked(win, path)
	}
	return out
}

// pinCommitSeqToLocked adds path to the window's pin set and bumps the
// global refcount on first pin.
func (cq *CommitQueue) pinCommitSeqToLocked(win *CommitSeqWindow, path string) {
	if _, ok := win.pins[path]; ok {
		return
	}
	win.pins[path] = struct{}{}
	if cq.commitSeqPins == nil {
		cq.commitSeqPins = make(map[string]int)
	}
	cq.commitSeqPins[path]++
}

// unpinCommitSeqLocked drops one window's pin: the stamp becomes reclaimable
// when the last interested window released it.
func (cq *CommitQueue) unpinCommitSeqLocked(path string) {
	if n, ok := cq.commitSeqPins[path]; ok {
		if n <= 1 {
			delete(cq.commitSeqPins, path)
		} else {
			cq.commitSeqPins[path] = n - 1
		}
	}
}

// CommitSeq reports path's unconditional commit stamp (0 when none). Unlike
// LandedSeq this counts every completed upload: recovered/re-driven entries
// and payloads above the checksum limit included.
func (cq *CommitQueue) CommitSeq(path string) uint64 {
	if cq == nil {
		return 0
	}
	cq.mu.Lock()
	defer cq.mu.Unlock()
	return cq.commitSeq[path]
}

// CommitSeqsUnderPrefix snapshots every unconditional commit stamp under
// prefix. The snapshot pins nothing: a rename flow whose later comparisons
// must survive trimming takes it through its CommitSeqWindow instead.
func (cq *CommitQueue) CommitSeqsUnderPrefix(prefix string) map[string]uint64 {
	if cq == nil {
		return nil
	}
	cq.mu.Lock()
	defer cq.mu.Unlock()
	out := map[string]uint64{}
	for path, seq := range cq.commitSeq {
		if strings.HasPrefix(path, prefix) {
			out[path] = seq
		}
	}
	return out
}

// LandedSeq reports the landed landmark stamp for path (0 when none): the
// rename flow snapshots it before the transfer so the failure-record rekey
// can decline to move a record onto a destination whose re-driven upload
// has already landed — the landing fulfilled the obligation the record
// describes, and re-installing it after the fact would answer stale EIO
// forever.
func (cq *CommitQueue) LandedSeq(path string) uint64 {
	if cq == nil {
		return 0
	}
	cq.mu.Lock()
	defer cq.mu.Unlock()
	return cq.landed[path].lastUsed
}

// LandedSnapshotsForRename snapshots the commit stamps a rename's
// failure-record rekeys fence against: the destination name itself (no
// trailing slash, so a prefix scan alone misses it) plus every path under
// the destination prefix. These are the UNCONDITIONAL commit stamps — a
// re-driven upload that succeeds always advances them, whether or not the
// selective landed landmark was ever recorded (no snapshot ID, payloads
// above the checksum limit). The snapshot pins nothing: a rename flow whose
// rekey comparisons must survive trimming takes it through its
// CommitSeqWindow instead.
func (cq *CommitQueue) LandedSnapshotsForRename(newPath, newPrefix string) map[string]uint64 {
	if cq == nil {
		return nil
	}
	cq.mu.Lock()
	defer cq.mu.Unlock()
	out := map[string]uint64{}
	for path, seq := range cq.commitSeq {
		if path == newPath || strings.HasPrefix(path, newPrefix) {
			out[path] = seq
		}
	}
	return out
}

// LandedSeqsUnderPrefix snapshots every landed landmark stamp under prefix.
func (cq *CommitQueue) LandedSeqsUnderPrefix(prefix string) map[string]uint64 {
	if cq == nil {
		return nil
	}
	cq.mu.Lock()
	defer cq.mu.Unlock()
	out := map[string]uint64{}
	for path, landmark := range cq.landed {
		if strings.HasPrefix(path, prefix) {
			out[path] = landmark.lastUsed
		}
	}
	return out
}

// RenameTerminalFailure moves a completed rename's endpoint records with the
// object: the source's record (standalone ones included — their bytes sit
// under an even older name, and the retargeted handle's next barrier checks
// the NEW path) transfers to the destination, and the destination's previous
// record dies with its replaced incarnation. Clearing both the way the caller
// once did would strand a standalone witness at the dead source name.
func (cq *CommitQueue) RenameTerminalFailure(oldPath, newPath string, landedSnaps map[string]uint64) {
	if cq == nil || oldPath == newPath {
		return
	}
	cq.mu.Lock()
	defer cq.mu.Unlock()
	// The rekey runs after the transfer released its locks: the destination
	// worker may have landed the re-driven replacement in between, which
	// fulfills the source record's obligation (and clears the destination
	// record). Moving the record onto that landing would reinstall stale
	// EIO. A non-nil snapshot map arms the fence for the whole destination
	// universe (a path absent from the map simply had no landing yet: stamp
	// 0, and any landing since declines the move).
	if landedSnaps != nil && cq.commitSeq[newPath] > landedSnaps[newPath] {
		delete(cq.terminalFailures, oldPath)
		return
	}
	failure, ok := cq.terminalFailures[oldPath]
	dst, dstOK := cq.terminalFailures[newPath]
	delete(cq.terminalFailures, oldPath)
	delete(cq.terminalFailures, newPath)
	switch {
	case !ok:
		return
	case dstOK && dst.seq > failure.seq:
		// A newer failure was recorded at the destination meanwhile (the
		// re-driven upload terminally failed again): it is the live truth.
		cq.terminalFailures[newPath] = dst
	default:
		cq.terminalFailures[newPath] = failure
	}
}

// RenameTerminalFailuresPrefix rekeys every terminal-failure record under a
// renamed directory prefix. Standalone records have no pending entry at their
// own path (their bytes remain under the pre-move name), so neither the
// write-cache nor the pending-index prefix loop carries them — without this
// rekey, a retargeted handle's next strict Sync would check a dead name and
// certify data that never landed.
func (cq *CommitQueue) RenameTerminalFailuresPrefix(oldPrefix, newPrefix string, landedSnaps map[string]uint64) {
	if cq == nil || oldPrefix == newPrefix {
		return
	}
	cq.mu.Lock()
	defer cq.mu.Unlock()
	moved := make(map[string]pathCommitFailure, len(cq.terminalFailures))
	for path, failure := range cq.terminalFailures {
		if strings.HasPrefix(path, oldPrefix) {
			target := newPrefix + strings.TrimPrefix(path, oldPrefix)
			// Same landing fence as the endpoint rekey: a child's re-driven
			// upload that landed after the snapshot fulfilled that record's
			// obligation — drop the record instead of re-installing it over
			// the landing (absent from the map = no landing yet = stamp 0).
			if landedSnaps != nil && cq.commitSeq[target] > landedSnaps[target] {
				delete(cq.terminalFailures, path)
				continue
			}
			if dst, ok := cq.terminalFailures[target]; ok && dst.seq > failure.seq {
				delete(cq.terminalFailures, path)
				continue
			}
			moved[target] = failure
			delete(cq.terminalFailures, path)
		}
	}
	for path, failure := range moved {
		cq.terminalFailures[path] = failure
	}
}

// PathTerminalFailureSeq reports the monotonic stamp of the recorded terminal
// failure for path (0 when none). Callers capture it before a landing attempt
// and hand it to ClearTerminalFailureIfSeq so the landing cannot erase a
// failure recorded after it started.
func (cq *CommitQueue) PathTerminalFailureSeq(path string) uint64 {
	if cq == nil {
		return 0
	}
	cq.mu.Lock()
	defer cq.mu.Unlock()
	if failure, ok := cq.terminalFailures[path]; ok {
		return failure.seq
	}
	return 0
}

// ClearTerminalFailureIfSeq drops the recorded terminal failure only when it
// is still the one stamped seq: a record with a newer stamp belongs to a
// generation the just-landed image does not cover, and must keep answering
// EIO.
func (cq *CommitQueue) ClearTerminalFailureIfSeq(path string, seq uint64) {
	if cq == nil || seq == 0 {
		return
	}
	cq.mu.Lock()
	if failure, ok := cq.terminalFailures[path]; ok && failure.seq == seq {
		delete(cq.terminalFailures, path)
	}
	cq.mu.Unlock()
}

// ResolveSupersededConflict retires the durable conflict marker for path when
// a landed image provably contains it: supersedeGen is the pending-index
// generation the landing image composed over at staging time, and a conflict
// entry at or below that generation is obsolete once the image is remote. The
// generation fence keeps a newer staging's entry (and its preserved recovery
// bytes) untouched. The conflict entry's shadow bytes are intentionally left
// behind: the pending meta carries no shadow generation to fence a removal
// with, and a stale recovery copy is safe where a wrong removal is not.
func (cq *CommitQueue) ResolveSupersededConflict(path string, supersedeGen uint64) {
	if cq == nil || cq.index == nil || supersedeGen == 0 {
		return
	}
	meta, ok := cq.index.GetMeta(path)
	if !ok || meta == nil || meta.Kind != staging.PendingConflict {
		return
	}
	// A moved marker carries its own minted generation AND the source
	// generation of the failed image it describes (a rename move mints a
	// fresh generation without changing the image): a landing which
	// superseded EITHER generation recovered that image — most importantly
	// the source one every retained handle and pre-staged cache snapshot
	// recorded before the move.
	if meta.Generation > supersedeGen && (meta.SupersedesPendingGen == 0 || meta.SupersedesPendingGen > supersedeGen) {
		return
	}
	cq.index.RemoveIfGeneration(path, meta.Generation)
	safeLogPrintf("commit queue: resolved conflict marker for %s superseded by a landed image (gen %d <= %d)", path, meta.Generation, supersedeGen)
}

// PathTerminalFailure returns the most recent terminal commit failure recorded
// for path whose data never landed remotely (local pending state is
// preserved). Durability barriers consult it once the path goes idle: without
// it, a terminally failed path is indistinguishable from a landed commit and
// fsync would report success for data that exists only locally. When the
// in-memory record is absent (a fresh process, or eviction above the map
// bound), the durable PendingConflict marker onCommitTerminalFailure left
// behind answers instead: it survives restarts and re-enqueues nothing, so it
// is exactly the state a barrier must refuse to certify.
func (cq *CommitQueue) PathTerminalFailure(path string) error {
	if cq == nil {
		return nil
	}
	cq.mu.Lock()
	failure, ok := cq.terminalFailures[path]
	cq.mu.Unlock()
	if ok {
		return failure.err
	}
	if cq.index != nil {
		if meta, found := cq.index.GetMeta(path); found && meta != nil && meta.Kind == staging.PendingConflict {
			return errCommitTerminalRecovered
		}
	}
	return nil
}

// directPutThreshold returns the size limit below which commit queue workers
// use direct PUT (WriteCtxConditionalWithRevision) instead of multipart
// upload. Must match the server's inline_threshold — the server rejects
// simple PUTs for files at or above the threshold on S3-configured backends
// by requiring X-Dat9-Part-Checksums (multipart protocol). Read from the
// client's cached value to avoid surprise GET //status calls in the hot
// commit path; the FS layer is expected to have warmed the cache via the
// startup inlineThreshold call.
//
// Returns 0 when no server value has been negotiated yet. Callers that
// route on the result must treat 0 as "force multipart": the server may
// be configured below the historical 50KB default, and a fixed fallback
// would direct-PUT files the server then rejects. Multipart is always
// accepted.
func (cq *CommitQueue) directPutThreshold() int64 {
	if cq.client != nil {
		return cq.client.CachedSmallFileThreshold()
	}
	return 0
}

func (entry *CommitEntry) payloadBaseRevision() int64 {
	if entry == nil {
		return 0
	}
	if entry.PayloadBaseRevSet {
		return entry.PayloadBaseRev
	}
	return entry.BaseRev
}

func (entry *CommitEntry) bindPayload(data []byte) []byte {
	if entry == nil {
		return data
	}
	if !entry.payloadBound {
		entry.payload = append([]byte(nil), data...)
		entry.payloadBound = true
	}
	return entry.payload
}

// reclaimEmptyOccupant deletes a 0-byte object at apiPath so the caller can
// publish a fresh create over that name. It reports whether it did.
//
// Only a genuinely EMPTY object is reclaimed: a 0-byte file has no content a
// concurrent writer could be relying on, and the drive9 create path assigns
// such a file revision 1 with no bytes, so re-creating it loses nothing. A
// non-empty object — or one we cannot stat — is left alone and the caller
// keeps refusing.
func (cq *CommitQueue) reclaimEmptyOccupant(ctx context.Context, entry *CommitEntry, apiPath string) (int64, bool, error) {
	if cq == nil || cq.client == nil {
		return 0, false, nil
	}
	st, err := cq.client.StatCtx(ctx, apiPath)
	expectedRes, resourceErr := cq.overwriteModeResource(entry)
	if resourceErr != nil || overwriteTargetChanged(expectedRes, st, err) {
		return 0, false, client.ErrResourceMismatch
	}
	if err != nil {
		if client.IsNotFound(err) {
			// The path is already gone: the create can proceed on its own.
			return 0, true, nil
		}
		if client.IsTransientWriteError(err) {
			return 0, false, err
		}
		return 0, false, nil
	}
	if st.IsDir || st.Size != 0 {
		return 0, false, nil
	}
	if expectedRes != "" {
		// Even a matching empty inode must survive the overwrite.
		return st.Revision, st.Revision > 0, nil
	}
	promoteExtent := cq.extentTakeoverEnabled() && entry != nil && entry.Size > 0 &&
		cq.extentRouteFor(entry.Path, entry.Size) && st.ContentLayout != client.ContentLayoutExtent
	if st.Revision > 0 && !promoteExtent {
		// CAS directly against the empty file's current revision instead of
		// issuing a separate DELETE.
		return st.Revision, true, nil
	}
	if err := cq.client.DeleteFileConditionalCtx(ctx, apiPath, st.Revision, st.ResourceID); err != nil {
		return 0, false, fmt.Errorf("reclaim empty occupant of %s: %w", apiPath, err)
	}
	return 0, true, nil
}
