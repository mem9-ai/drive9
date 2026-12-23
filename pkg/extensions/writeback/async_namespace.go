package writeback

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	pathpkg "path"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/mountpath"
)

type asyncNSOpKind uint8

const (
	nsOpMkdir asyncNSOpKind = iota + 1
	nsOpDelete
	nsOpRmdir
	nsOpChmod
)

type asyncChmodOutcome uint8

const (
	chmodOutcomeNone asyncChmodOutcome = iota
	chmodOutcomeApplied
	chmodOutcomeForbidden
	chmodOutcomeNotFoundDropped
	chmodOutcomeFailed
)

const (
	asyncNSOpTimeout        = 30 * time.Second
	asyncNSMaxRetries       = 3
	asyncNSRetryBaseDelay   = 150 * time.Millisecond
	asyncNSDirNotEmptyTries = 5
	asyncNSDirNotEmptyDelay = 100 * time.Millisecond
	asyncNSChmod404Tries    = 3
	asyncNSChmod404Delay    = 100 * time.Millisecond
)

type asyncNSOp struct {
	seq            uint64
	kind           asyncNSOpKind
	path           string
	mode           uint32
	prevMode       uint32
	hasPrevMode    bool
	isDir          bool
	remoteMayExist bool
	reverting      bool
}

type pendingDirState struct {
	seq            uint64
	mode           uint32
	remoteMayExist bool
}

type pendingChmodState struct {
	seq   uint64
	mode  uint32
	isDir bool
}

type appliedChmodState struct {
	seq  uint64
	mode uint32
}

type chmodStatToken struct {
	path   string
	minSeq uint64
}

// asyncNamespaceQueue executes asynchronous namespace/metadata mutations
// (Chmod in all writeback mounts; Mkdir, Unlink, Rmdir in exclusive writeback
// mounts) in causal order across a bounded worker pool.
//
// Ordering rule: two operations conflict when they touch the same path, or when
// they have an ancestor/descendant relationship and at least one is a structural
// mutation (Mkdir/Delete/Rmdir). Independent Chmod ops on distinct paths (even
// parent/child directories) run concurrently. Conflicting operations execute
// strictly in enqueue (seq) order.
//
// Lock hierarchy: file uploaders (WriteBackUploader, CommitQueue) may wait on
// asyncNamespaceQueue via WaitBeforeUpload, while asyncNamespaceQueue workers
// never wait on uploaders. That one-way dependency prevents deadlocks.
type asyncNSFailure struct {
	seq  uint64
	kind asyncNSOpKind
	err  error
}

type asyncNamespaceQueue struct {
	client         *client.Client
	remoteRoot     string
	perf           *fusePerfCounters
	workerCount    int
	onChmodRevert  func(path string, seq uint64, outcome asyncChmodOutcome, stillCurrent bool, prevMode uint32, hasPrevMode bool)
	onUnauthorized func()
	onReadOnly     func(error)
	refusal        *publishedRefusal
	cancelRetries  context.CancelFunc
	cancelCtx      context.Context
	cancel         context.CancelFunc

	mu               sync.Mutex
	cond             *sync.Cond
	waiters          int
	nextSeq          uint64
	workersStarted   bool
	queued           []*asyncNSOp
	lastQueuedByPath map[string]*asyncNSOp
	inFlight         []*asyncNSOp
	pendingDirs      map[string]*pendingDirState
	pendingChmods    map[string]*pendingChmodState
	statReaders      map[string]int
	statApplied      map[string]appliedChmodState
	tombstones       map[string]uint64
	failedByPath     map[string]asyncNSFailure
	lastErrPath      string
	lastErr          error
	stopped          bool
	abandoned        bool
	wg               sync.WaitGroup
}

func newAsyncNamespaceQueue(cl *client.Client, remoteRoot string, workers int, perf *fusePerfCounters) *asyncNamespaceQueue {
	if cl == nil {
		return nil
	}
	if workers <= 0 {
		workers = 4
	}
	if workers < 2 {
		workers = 2
	}
	if workers > 8 {
		workers = 8
	}
	if remoteRoot == "" {
		remoteRoot = "/"
	}
	cancelCtx, cancel := context.WithCancel(context.Background())
	q := &asyncNamespaceQueue{
		client:           cl,
		remoteRoot:       remoteRoot,
		perf:             perf,
		workerCount:      workers,
		refusal:          &publishedRefusal{},
		cancelCtx:        cancelCtx,
		cancel:           cancel,
		lastQueuedByPath: make(map[string]*asyncNSOp),
		pendingDirs:      make(map[string]*pendingDirState),
		pendingChmods:    make(map[string]*pendingChmodState),
		statReaders:      make(map[string]int),
		statApplied:      make(map[string]appliedChmodState),
		tombstones:       make(map[string]uint64),
		failedByPath:     make(map[string]asyncNSFailure),
	}
	q.cond = sync.NewCond(&q.mu)
	return q
}

func (q *asyncNamespaceQueue) enqueueLocked(op *asyncNSOp) {
	q.queued = append(q.queued, op)
	q.lastQueuedByPath[op.path] = op
}

func (q *asyncNamespaceQueue) clearChmodFailureLocked(p string, maxSeq uint64) {
	if prev, ok := q.failedByPath[p]; ok && prev.kind == nsOpChmod && (maxSeq == 0 || prev.seq <= maxSeq) {
		delete(q.failedByPath, p)
		if q.lastErrPath == p {
			q.lastErrPath = ""
			q.lastErr = nil
		}
	}
}

func (q *asyncNamespaceQueue) refreshLastQueuedForPathLocked(p string) {
	for i := len(q.queued) - 1; i >= 0; i-- {
		if q.queued[i].path == p {
			q.lastQueuedByPath[p] = q.queued[i]
			return
		}
	}
	delete(q.lastQueuedByPath, p)
}

func (q *asyncNamespaceQueue) ensureWorkersLocked() {
	if q.workersStarted {
		return
	}
	q.workersStarted = true
	retries, cancel := context.WithCancel(q.cancelCtx)
	q.cancelRetries = cancel
	for range q.workerCount {
		q.wg.Add(1)
		go q.worker(retries)
	}
}

// nsOpsConflict reports whether a and b must be serialized by seq order.
// Independent Chmod ops on distinct paths (including parent/child directories,
// such as tar restoring modes bottom-up across a directory tree) do not
// conflict on the server and may execute concurrently.
func nsOpsConflict(a, b *asyncNSOp) bool {
	if a.path == b.path {
		return true
	}
	if a.kind == nsOpChmod && b.kind == nsOpChmod {
		return false
	}
	return nsPathsOverlap(a.path, b.path)
}

func nsCleanPath(p string) string {
	if p == "" || p == "/" {
		return "/"
	}
	if !strings.HasPrefix(p, "/") {
		p = "/" + p
	}
	p = strings.TrimSuffix(p, "/")
	if p == "" {
		return "/"
	}
	return p
}

// nsPathsOverlap reports whether canonical paths a and b refer to the same
// node or have an ancestor/descendant relationship.
func nsPathsOverlap(a, b string) bool {
	if a == b || a == "/" || b == "/" {
		return true
	}
	return strings.HasPrefix(a, b+"/") || strings.HasPrefix(b, a+"/")
}

// nsOpOverlapsTarget reports whether an async namespace operation at opPath
// with kind opKind must settle before an operation targeting target.
// An ancestor directory's Chmod does not affect operations on a child path
// (the directory already exists, or any pending Mkdir carries kind nsOpMkdir),
// whereas a descendant's Chmod does overlap operations on its ancestor
// (such as rename, rmdir, or fsync of the directory).
func nsOpOverlapsTarget(opPath string, opKind asyncNSOpKind, target string) bool {
	if opPath == target {
		return true
	}
	if opKind == nsOpChmod {
		return nsIsDescendant(opPath, target)
	}
	return nsPathsOverlap(opPath, target)
}

func nsIsDescendant(candidate, dir string) bool {
	if dir == "/" {
		return candidate != "/" && strings.HasPrefix(candidate, "/")
	}
	return strings.HasPrefix(candidate, dir+"/")
}

func (q *asyncNamespaceQueue) remotePath(localPath string) string {
	return mountpath.ToRemote(q.remoteRoot, localPath)
}

func (q *asyncNamespaceQueue) EnqueueMkdir(path string, mode uint32) error {
	if q == nil {
		return nil
	}
	p := nsCleanPath(path)
	m := mode & 0o7777
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.abandoned {
		return errLayerRolledBack
	}
	if q.stopped {
		return fmt.Errorf("writeback async namespace queue stopped")
	}
	q.nextSeq++
	seq := q.nextSeq
	delete(q.tombstones, p)
	delete(q.failedByPath, p)
	op := &asyncNSOp{
		seq:  seq,
		kind: nsOpMkdir,
		path: p,
		mode: m,
	}
	q.pendingDirs[p] = &pendingDirState{seq: seq, mode: m}
	q.enqueueLocked(op)
	q.ensureWorkersLocked()
	q.cond.Broadcast()
	return nil
}

func (q *asyncNamespaceQueue) EnqueueChmod(path string, isDir bool, mode uint32) error {
	return q.EnqueueChmodWithPrev(path, isDir, mode, 0, false)
}

func (q *asyncNamespaceQueue) EnqueueChmodWithPrev(path string, isDir bool, mode, prevMode uint32, hasPrevMode bool) error {
	_, _, err := q.EnqueueChmodChecked(path, isDir, mode, prevMode, hasPrevMode, nil)
	return err
}

// EnqueueChmodChecked enqueues an async chmod like EnqueueChmodWithPrev,
// returning its assigned (or coalesced) sequence number. If a predecessor
// chmod for path has already claimed rollback ownership (reverting), or no
// predecessor remains in flight and isBaselineStale reports true, it declines
// to enqueue and returns (0, false, nil) so the caller falls back
// synchronously instead of admitting across a rollback or recording a rejected
// mode as prevMode.
func (q *asyncNamespaceQueue) EnqueueChmodChecked(path string, isDir bool, mode, prevMode uint32, hasPrevMode bool, isBaselineStale func() bool) (uint64, bool, error) {
	if q == nil {
		return 0, true, nil
	}
	p := nsCleanPath(path)
	m := mode & 0o7777
	pm := prevMode & 0o7777
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.abandoned {
		return 0, false, errLayerRolledBack
	}
	if q.stopped {
		return 0, false, fmt.Errorf("writeback async namespace queue stopped")
	}
	// Coalesce into the latest queued op on the exact same path in O(1):
	// - queued Mkdir (dir only): fold mode directly into the mkdir (0 extra HTTP).
	// - queued Chmod: overwrite the target mode in place (0 extra HTTP) while
	//   preserving the original pre-chmod remote mode for rollback.
	// Preserve any recorded structural failure (Mkdir/Delete/Rmdir); only a
	// prior chmod failure is superseded by a new chmod.
	if last := q.lastQueuedByPath[p]; last != nil {
		if last.kind == nsOpMkdir && isDir {
			last.mode = m
			if st, ok := q.pendingDirs[p]; ok && st.seq == last.seq {
				st.mode = m
			}
			q.clearChmodFailureLocked(p, 0)
			return last.seq, true, nil
		}
		if last.kind == nsOpChmod {
			last.mode = m
			last.isDir = isDir
			if st, ok := q.pendingChmods[p]; ok && st.seq == last.seq {
				st.mode = m
				st.isDir = isDir
			}
			q.clearChmodFailureLocked(p, 0)
			return last.seq, true, nil
		}
	}
	// If an earlier chmod on the same path is already in flight, inherit its
	// pre-chmod baseline so a rollback restores the remote mode rather than
	// the earlier chmod's unapplied optimistic mode. If the earlier chmod
	// succeeds on the server, worker completion advances this op's prevMode
	// to the earlier chmod's applied mode.
	inheritedInFlight := false
	for _, act := range q.inFlight {
		if act.path == p && act.kind == nsOpChmod {
			if act.reverting {
				// A predecessor already claimed rollback ownership and is
				// executing its revert callback outside q.mu; decline async
				// admission so the caller falls back synchronously and waits
				// until rollback settles.
				return 0, false, nil
			}
			pm = act.prevMode
			hasPrevMode = act.hasPrevMode
			inheritedInFlight = true
			break
		}
	}
	if !inheritedInFlight && isBaselineStale != nil && isBaselineStale() {
		return 0, false, nil
	}
	q.nextSeq++
	seq := q.nextSeq
	q.clearChmodFailureLocked(p, 0)
	op := &asyncNSOp{
		seq:         seq,
		kind:        nsOpChmod,
		path:        p,
		mode:        m,
		prevMode:    pm,
		hasPrevMode: hasPrevMode,
		isDir:       isDir,
	}
	q.pendingChmods[p] = &pendingChmodState{seq: seq, mode: m, isDir: isDir}
	if isDir {
		if st, ok := q.pendingDirs[p]; ok {
			st.mode = m
		}
	}
	q.enqueueLocked(op)
	q.ensureWorkersLocked()
	q.cond.Broadcast()
	return seq, true, nil
}

func (q *asyncNamespaceQueue) PendingChmod(path string) (uint32, bool) {
	if q == nil {
		return 0, false
	}
	p := nsCleanPath(path)
	q.mu.Lock()
	defer q.mu.Unlock()
	if st, ok := q.pendingChmods[p]; ok && !q.isTombstonedLocked(p) {
		return st.mode, true
	}
	return 0, false
}

func (q *asyncNamespaceQueue) HasPendingChmod(path string) bool {
	_, ok := q.PendingChmod(path)
	return ok
}

// HasActiveChmod reports whether path has a pending chmod overlay or an
// in-flight chmod (including one currently running its rollback callback after
// retiring pendingChmods). Used by writable-open ordering gates so opens do
// not slip past an active rollback and observe a rejected mode.
func (q *asyncNamespaceQueue) HasActiveChmod(path string) bool {
	if q == nil {
		return false
	}
	p := nsCleanPath(path)
	q.mu.Lock()
	defer q.mu.Unlock()
	if _, ok := q.pendingChmods[p]; ok && !q.isTombstonedLocked(p) {
		return true
	}
	for _, act := range q.inFlight {
		if act.kind == nsOpChmod && act.path == p {
			return true
		}
	}
	return false
}

// BeginChmodStat registers an in-flight remote stat/lookup/open for path so
// EndChmodStat can still overlay an async chmod that was pending when the
// remote stat started (or started concurrently) and finished before the stat's
// response was processed. Without this fence, a HEAD that observed the server
// before POST ?chmod landed could return the stale pre-chmod mode if the
// chmod worker completed and cleared pendingChmods in between.
func (q *asyncNamespaceQueue) BeginChmodStat(path string) chmodStatToken {
	if q == nil || path == "" {
		return chmodStatToken{}
	}
	p := nsCleanPath(path)
	q.mu.Lock()
	defer q.mu.Unlock()
	q.statReaders[p]++
	minSeq := q.nextSeq + 1
	if _, ok := q.pendingChmods[p]; ok && !q.isTombstonedLocked(p) {
		for _, op := range q.inFlight {
			if op.kind == nsOpChmod && op.path == p && op.seq < minSeq {
				minSeq = op.seq
			}
		}
		for _, op := range q.queued {
			if op.kind == nsOpChmod && op.path == p && op.seq < minSeq {
				minSeq = op.seq
			}
		}
	}
	return chmodStatToken{path: p, minSeq: minSeq}
}

// EndChmodStat releases the reader registered by BeginChmodStat and reports
// whether a pending or concurrently-applied async chmod should overlay the
// stat's mode.
func (q *asyncNamespaceQueue) EndChmodStat(tok chmodStatToken) (uint32, bool) {
	if q == nil || tok.path == "" {
		return 0, false
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	applied, hasApplied := q.statApplied[tok.path]
	if n := q.statReaders[tok.path]; n <= 1 {
		delete(q.statReaders, tok.path)
		delete(q.statApplied, tok.path)
	} else {
		q.statReaders[tok.path] = n - 1
	}
	if st, ok := q.pendingChmods[tok.path]; ok && !q.isTombstonedLocked(tok.path) {
		return st.mode, true
	}
	if hasApplied && applied.seq >= tok.minSeq {
		return applied.mode, true
	}
	return 0, false
}

// CancelQueuedChmods drops still-queued (not yet started) Chmod ops matching
// path (and descendants when recursive is true) and clears any superseded
// chmod-only terminal failures for those paths. Already in-flight Chmod ops
// continue to completion and are ordered by WaitPath/pickNextLocked.
func (q *asyncNamespaceQueue) CancelQueuedChmods(path string, recursive bool) {
	if q == nil {
		return
	}
	p := nsCleanPath(path)
	q.mu.Lock()
	q.cancelQueuedChmodsLocked(p, recursive)
	q.cond.Broadcast()
	q.mu.Unlock()
}

func (q *asyncNamespaceQueue) cancelQueuedChmodsLocked(p string, recursive bool) {
	matches := func(cand string) bool {
		if cand == p {
			return true
		}
		return recursive && nsIsDescendant(cand, p)
	}
	removedAny := false
	dst := q.queued[:0]
	for _, op := range q.queued {
		if op.kind == nsOpChmod && matches(op.path) {
			if st, ok := q.pendingChmods[op.path]; ok && st.seq == op.seq {
				delete(q.pendingChmods, op.path)
			}
			removedAny = true
			continue
		}
		dst = append(dst, op)
	}
	for i := len(dst); i < len(q.queued); i++ {
		q.queued[i] = nil
	}
	q.queued = dst
	if removedAny {
		clear(q.lastQueuedByPath)
		for _, op := range q.queued {
			q.lastQueuedByPath[op.path] = op
		}
	}
	for sp := range q.statApplied {
		if matches(sp) {
			delete(q.statApplied, sp)
		}
	}
	for fp, f := range q.failedByPath {
		if f.kind == nsOpChmod && matches(fp) {
			delete(q.failedByPath, fp)
			if q.lastErrPath == fp {
				q.lastErrPath = ""
				q.lastErr = nil
			}
		}
	}
}

func (q *asyncNamespaceQueue) EnqueueDelete(path string) error {
	if q == nil {
		return nil
	}
	p := nsCleanPath(path)
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.abandoned {
		return errLayerRolledBack
	}
	if q.stopped {
		return fmt.Errorf("writeback async namespace queue stopped")
	}
	q.cancelQueuedChmodsLocked(p, false)
	q.markAncestorsRemoteMayExistLocked(p)
	q.nextSeq++
	seq := q.nextSeq
	delete(q.failedByPath, p)
	q.tombstones[p] = seq
	q.enqueueLocked(&asyncNSOp{
		seq:  seq,
		kind: nsOpDelete,
		path: p,
	})
	q.ensureWorkersLocked()
	q.cond.Broadcast()
	return nil
}

func (q *asyncNamespaceQueue) EnqueueRmdir(path string) error {
	if q == nil {
		return nil
	}
	p := nsCleanPath(path)
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.abandoned {
		return errLayerRolledBack
	}
	if q.stopped {
		return fmt.Errorf("writeback async namespace queue stopped")
	}
	q.cancelQueuedChmodsLocked(p, true)
	q.markAncestorsRemoteMayExistLocked(p)
	q.nextSeq++
	seq := q.nextSeq
	delete(q.pendingDirs, p)
	delete(q.failedByPath, p)
	q.tombstones[p] = seq
	q.enqueueLocked(&asyncNSOp{
		seq:  seq,
		kind: nsOpRmdir,
		path: p,
	})
	q.ensureWorkersLocked()
	q.cond.Broadcast()
	return nil
}

// TryCancelPendingMkdir attempts to cancel a queued (not-yet-started) Mkdir
// for path during Rmdir. When canceled is true and needRemoteRmdir is false,
// the directory was created and removed purely locally without touching the
// server (0 HTTP calls). When canceled is true and needRemoteRmdir is true,
// the redundant Mkdir was dropped, but a child upload or earlier remote state
// may have materialized the directory remotely so the caller must still issue
// an async Rmdir.
func (q *asyncNamespaceQueue) TryCancelPendingMkdir(path string) (canceled bool, needRemoteRmdir bool) {
	if q == nil {
		return false, true
	}
	p := nsCleanPath(path)
	q.mu.Lock()
	defer q.mu.Unlock()

	last := q.lastQueuedByPath[p]
	if last == nil || last.kind != nsOpMkdir {
		return false, true
	}
	idx := -1
	for i := len(q.queued) - 1; i >= 0; i-- {
		if q.queued[i] == last {
			idx = i
			break
		}
	}
	if idx < 0 {
		return false, true
	}
	op := q.queued[idx]
	remoteMayExist := op.remoteMayExist
	if st, ok := q.pendingDirs[p]; ok && st.seq == op.seq {
		if st.remoteMayExist {
			remoteMayExist = true
		}
		delete(q.pendingDirs, p)
	}
	// Remove the queued Mkdir.
	copy(q.queued[idx:], q.queued[idx+1:])
	q.queued[len(q.queued)-1] = nil
	q.queued = q.queued[:len(q.queued)-1]
	q.refreshLastQueuedForPathLocked(p)

	// Check whether any remaining queued or in-flight op exists under p/ or
	// earlier on p itself.
	var earlierDeleteSeq uint64
	hasDescendantOrPriorMkdir := false
	for _, other := range q.inFlight {
		if nsIsDescendant(other.path, p) {
			hasDescendantOrPriorMkdir = true
		} else if other.path == p {
			if other.kind == nsOpRmdir || other.kind == nsOpDelete {
				if other.seq > earlierDeleteSeq {
					earlierDeleteSeq = other.seq
				}
			} else {
				hasDescendantOrPriorMkdir = true
			}
		}
	}
	for _, other := range q.queued {
		if nsIsDescendant(other.path, p) {
			hasDescendantOrPriorMkdir = true
		} else if other.path == p {
			if other.kind == nsOpRmdir || other.kind == nsOpDelete {
				if other.seq > earlierDeleteSeq {
					earlierDeleteSeq = other.seq
				}
			} else {
				hasDescendantOrPriorMkdir = true
			}
		}
	}

	if remoteMayExist || hasDescendantOrPriorMkdir {
		q.cond.Broadcast()
		return true, true
	}
	if earlierDeleteSeq > 0 {
		// An earlier Rmdir/Delete on p is still queued/in-flight (e.g.
		// rmdir /d -> mkdir /d -> rmdir /d): dropping our Mkdir lets that
		// earlier removal finish cleaning the old remote directory.
		q.tombstones[p] = earlierDeleteSeq
	}
	q.cancelQueuedChmodsLocked(p, true)
	q.cond.Broadcast()
	return true, false
}

// UpdatePendingDirMode updates the mode of a queued (not-yet-started) Mkdir
// in place, saving a remote chmod round trip.
func (q *asyncNamespaceQueue) UpdatePendingDirMode(path string, mode uint32) bool {
	if q == nil {
		return false
	}
	p := nsCleanPath(path)
	m := mode & 0o7777
	q.mu.Lock()
	defer q.mu.Unlock()

	last := q.lastQueuedByPath[p]
	if last == nil || last.kind != nsOpMkdir {
		return false
	}
	last.mode = m
	if st, ok := q.pendingDirs[p]; ok && st.seq == last.seq {
		st.mode = m
	}
	return true
}

func (q *asyncNamespaceQueue) IsPendingDir(path string) (uint32, bool) {
	mode, _, ok := q.PendingDirState(path)
	return mode, ok
}

func (q *asyncNamespaceQueue) PendingDirState(path string) (mode uint32, remoteMayExist bool, ok bool) {
	if q == nil {
		return 0, false, false
	}
	p := nsCleanPath(path)
	q.mu.Lock()
	defer q.mu.Unlock()
	if st, exists := q.pendingDirs[p]; exists && !q.isTombstonedLocked(p) {
		return st.mode, st.remoteMayExist, true
	}
	return 0, false, false
}

func (q *asyncNamespaceQueue) HasPendingDirUnderPrefix(prefix string) bool {
	if q == nil {
		return false
	}
	dir := nsCleanPath(prefix)
	q.mu.Lock()
	defer q.mu.Unlock()
	for p := range q.pendingDirs {
		if nsIsDescendant(p, dir) && !q.isTombstonedLocked(p) {
			return true
		}
	}
	return false
}

// PendingDirsUnder returns direct child pending directories of dir (sorted by
// name) for OpList overlay.
func (q *asyncNamespaceQueue) PendingDirsUnder(dir string) []fs.Entry {
	if q == nil {
		return nil
	}
	cleanDir := nsCleanPath(dir)
	prefix := cleanDir + "/"
	if cleanDir == "/" {
		prefix = "/"
	}
	q.mu.Lock()
	var out []fs.Entry
	for p, st := range q.pendingDirs {
		if !strings.HasPrefix(p, prefix) {
			continue
		}
		name := strings.TrimPrefix(p, prefix)
		if name == "" || strings.Contains(name, "/") {
			continue
		}
		if q.isTombstonedLocked(p) {
			continue
		}
		out = append(out, fs.Entry{
			Name: name,
			Attr: fs.Attr{Kind: fs.KindDir, Mode: st.mode},
		})
	}
	q.mu.Unlock()
	if len(out) > 1 {
		sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	}
	return out
}

func (q *asyncNamespaceQueue) IsTombstoned(path string) bool {
	if q == nil {
		return false
	}
	p := nsCleanPath(path)
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.isTombstonedLocked(p)
}

func (q *asyncNamespaceQueue) isTombstonedLocked(p string) bool {
	if len(q.tombstones) == 0 {
		return false
	}
	cur := p
	for cur != "" && cur != "/" {
		if _, ok := q.tombstones[cur]; ok {
			return true
		}
		cur = pathpkg.Dir(cur)
	}
	return false
}

// TombstoneSetUnder returns the set of direct-child paths under dir that are
// currently tombstoned (for DirCache.HasPositiveEntriesExceptTombstones).
func (q *asyncNamespaceQueue) TombstoneSetUnder(dir string) map[string]struct{} {
	if q == nil {
		return nil
	}
	cleanDir := nsCleanPath(dir)
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.tombstones) == 0 {
		return nil
	}
	var out map[string]struct{}
	for p := range q.tombstones {
		if nsIsDescendant(p, cleanDir) {
			if out == nil {
				out = make(map[string]struct{})
			}
			out[p] = struct{}{}
		}
	}
	return out
}

func (q *asyncNamespaceQueue) ClearTombstone(path string) {
	if q == nil {
		return
	}
	p := nsCleanPath(path)
	q.mu.Lock()
	delete(q.tombstones, p)
	q.mu.Unlock()
}

// LatestPendingDeleteSeq returns the sequence number of the latest queued or
// in-flight Delete/Rmdir covering path (0 if none).
func (q *asyncNamespaceQueue) LatestPendingDeleteSeq(path string) uint64 {
	if q == nil {
		return 0
	}
	p := nsCleanPath(path)
	q.mu.Lock()
	defer q.mu.Unlock()
	var best uint64
	for _, op := range q.inFlight {
		if (op.kind == nsOpDelete || op.kind == nsOpRmdir) && (op.path == p || nsIsDescendant(p, op.path)) && op.seq > best {
			best = op.seq
		}
	}
	for _, op := range q.queued {
		if (op.kind == nsOpDelete || op.kind == nsOpRmdir) && (op.path == p || nsIsDescendant(p, op.path)) && op.seq > best {
			best = op.seq
		}
	}
	return best
}

func (q *asyncNamespaceQueue) RearmTombstone(path string, seq uint64) {
	if q == nil || seq == 0 {
		return
	}
	p := nsCleanPath(path)
	q.mu.Lock()
	// Only re-arm if the referenced delete/rmdir is still pending.
	stillLive := false
	for _, op := range q.inFlight {
		if op.seq == seq {
			stillLive = true
			break
		}
	}
	if !stillLive {
		for _, op := range q.queued {
			if op.seq == seq {
				stillLive = true
				break
			}
		}
	}
	if stillLive {
		q.tombstones[p] = seq
	}
	q.mu.Unlock()
}

// MarkAncestorsRemoteMayExist notes that a remote write/mutation under path
// may auto-create ancestor directories (via server EnsureParentDirsTx), so a
// later Rmdir of any pending ancestor directory cannot skip the remote Rmdir.
func (q *asyncNamespaceQueue) MarkAncestorsRemoteMayExist(path string) {
	if q == nil {
		return
	}
	p := nsCleanPath(path)
	q.mu.Lock()
	q.markAncestorsRemoteMayExistLocked(p)
	q.mu.Unlock()
}

func (q *asyncNamespaceQueue) markAncestorsRemoteMayExistLocked(p string) {
	if len(q.pendingDirs) == 0 {
		return
	}
	cur := pathpkg.Dir(p)
	for cur != "" && cur != "." && cur != "/" {
		if st, ok := q.pendingDirs[cur]; ok && !st.remoteMayExist {
			st.remoteMayExist = true
			for _, op := range q.queued {
				if op.seq == st.seq {
					op.remoteMayExist = true
					break
				}
			}
		}
		cur = pathpkg.Dir(cur)
	}
}

func (q *asyncNamespaceQueue) hasBlockingBeforeUploadLocked(p string) bool {
	for _, op := range q.inFlight {
		if (op.kind == nsOpMkdir || op.kind == nsOpChmod) && op.path != p {
			continue
		}
		if nsPathsOverlap(op.path, p) {
			return true
		}
	}
	for _, op := range q.queued {
		if (op.kind == nsOpMkdir || op.kind == nsOpChmod) && op.path != p {
			continue
		}
		if nsPathsOverlap(op.path, p) {
			return true
		}
	}
	return false
}

func (q *asyncNamespaceQueue) hasExactPathLocked(p string) bool {
	for _, op := range q.inFlight {
		if op.path == p {
			return true
		}
	}
	for _, op := range q.queued {
		if op.path == p {
			return true
		}
	}
	return false
}

// WaitExactPathIgnoringChmodFailures blocks until every queued or in-flight
// operation on the exact path completes (ignoring unrelated ancestor directory
// ops such as a pending parent chmod), returning context errors and structural
// failures while ignoring settled chmod-only errors so truncate and writable
// opens can proceed after a failed chmod has already reverted/settled.
func (q *asyncNamespaceQueue) WaitExactPathIgnoringChmodFailures(ctx context.Context, path string) error {
	if q == nil {
		return nil
	}
	p := nsCleanPath(path)
	q.mu.Lock()
	defer q.mu.Unlock()
	if err := q.waitCondLocked(ctx, func() bool {
		return !q.hasExactPathLocked(p)
	}); err != nil {
		return err
	}
	if f, ok := q.failedByPath[p]; ok && f.kind != nsOpChmod {
		return f.err
	}
	return nil
}

// WaitPathIgnoringChmodFailures waits for all overlapping queued/in-flight ops
// on path to finish, returning non-chmod failures while ignoring prior
// chmod-only failures on path (and descendants when recursive is true) so a
// failed earlier chmod does not prevent deleting the target. Callers clear
// those ignored chmod failures via CancelQueuedChmods once the delete commits.
func (q *asyncNamespaceQueue) WaitPathIgnoringChmodFailures(ctx context.Context, path string, recursive bool) error {
	_, err := q.waitUnlinkNamespace(ctx, path, recursive)
	return err
}

// waitUnlinkNamespace also records the exact-path chmod failure that preceded
// the delete so a replacement result can retire only that failure.
func (q *asyncNamespaceQueue) waitUnlinkNamespace(ctx context.Context, path string, recursive bool) (uint64, error) {
	if q == nil {
		return 0, nil
	}
	p := nsCleanPath(path)
	q.mu.Lock()
	defer q.mu.Unlock()
	if err := q.waitCondLocked(ctx, func() bool {
		return !q.hasAnyOverlapLocked(p)
	}); err != nil {
		return 0, err
	}
	var chmodFailSeq uint64
	for fp, f := range q.failedByPath {
		if !nsOpOverlapsTarget(fp, f.kind, p) {
			continue
		}
		if f.kind == nsOpChmod && (fp == p || (recursive && nsIsDescendant(fp, p))) {
			if fp == p {
				chmodFailSeq = f.seq
			}
			continue
		}
		return 0, f.err
	}
	return chmodFailSeq, nil
}

// WaitPathForSyncChmod waits for overlapping queued/in-flight ops on path to
// settle before a synchronous fallback chmod executes, returning any structural
// failure while ignoring prior chmod-only failures. When an earlier chmod
// failure exists on path itself, its seq is returned so the caller can clear
// only that superseded failure via ClearChmodFailureIfSeq if the sync chmod
// succeeds.
func (q *asyncNamespaceQueue) WaitPathForSyncChmod(ctx context.Context, path string) (uint64, error) {
	if q == nil {
		return 0, nil
	}
	p := nsCleanPath(path)
	q.mu.Lock()
	defer q.mu.Unlock()
	if err := q.waitCondLocked(ctx, func() bool {
		return !q.hasAnyOverlapLocked(p)
	}); err != nil {
		return 0, err
	}
	var chmodFailSeq uint64
	for fp, f := range q.failedByPath {
		if !nsOpOverlapsTarget(fp, f.kind, p) {
			continue
		}
		if f.kind == nsOpChmod {
			if fp == p {
				chmodFailSeq = f.seq
			}
			continue
		}
		return 0, f.err
	}
	return chmodFailSeq, nil
}

// ClearChmodFailureIfSeq removes a recorded chmod-only terminal failure at
// path if its sequence number is at most maxSeq, preserving structural
// failures and any newer failure recorded concurrently.
func (q *asyncNamespaceQueue) ClearChmodFailureIfSeq(path string, maxSeq uint64) {
	if q == nil || maxSeq == 0 {
		return
	}
	p := nsCleanPath(path)
	q.mu.Lock()
	q.clearChmodFailureLocked(p, maxSeq)
	q.cond.Broadcast()
	q.mu.Unlock()
}

func (q *asyncNamespaceQueue) hasAnyOverlapLocked(p string) bool {
	for _, op := range q.inFlight {
		if nsOpOverlapsTarget(op.path, op.kind, p) {
			return true
		}
	}
	for _, op := range q.queued {
		if nsOpOverlapsTarget(op.path, op.kind, p) {
			return true
		}
	}
	return false
}

func (q *asyncNamespaceQueue) waitCondLocked(ctx context.Context, ready func() bool) error {
	if ready() {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var stop func() bool
	if ctx.Done() != nil {
		stop = context.AfterFunc(ctx, func() {
			q.mu.Lock()
			q.cond.Broadcast()
			q.mu.Unlock()
		})
		defer stop()
	}
	for !ready() {
		if q.abandoned {
			return errLayerRolledBack
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		q.waiters++
		q.cond.Wait()
		q.waiters--
	}
	if q.abandoned {
		return errLayerRolledBack
	}
	return nil
}

// WaitBeforeUpload blocks until any queued/in-flight destructive namespace op
// overlapping path completes, then marks pending ancestors as potentially
// materialized remotely (server PUT/batch-write auto-creates parent dirs).
// Plain ancestor Mkdir ops without an earlier Delete/Rmdir do NOT block
// uploads, preserving full small-file batch-write parallelism.
func (q *asyncNamespaceQueue) WaitBeforeUpload(ctx context.Context, path string) error {
	if q == nil {
		return nil
	}
	p := nsCleanPath(path)
	q.mu.Lock()
	defer q.mu.Unlock()
	if err := q.waitCondLocked(ctx, func() bool {
		return !q.hasBlockingBeforeUploadLocked(p)
	}); err != nil {
		return err
	}
	q.markAncestorsRemoteMayExistLocked(p)
	return nil
}

// WaitPath blocks until every queued or in-flight namespace operation
// overlapping path completes, and returns any recorded terminal failure for
// overlapping paths.
func (q *asyncNamespaceQueue) WaitPath(ctx context.Context, path string) error {
	if q == nil {
		return nil
	}
	p := nsCleanPath(path)
	q.mu.Lock()
	defer q.mu.Unlock()
	if err := q.waitCondLocked(ctx, func() bool {
		return !q.hasAnyOverlapLocked(p)
	}); err != nil {
		return err
	}
	for fp, f := range q.failedByPath {
		if nsOpOverlapsTarget(fp, f.kind, p) {
			return f.err
		}
	}
	return nil
}

// WaitIdle blocks until all queued and in-flight namespace operations settle,
// returning the first terminal error if any operation failed permanently.
func (q *asyncNamespaceQueue) WaitIdle(ctx context.Context) error {
	if q == nil {
		return nil
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if err := q.waitCondLocked(ctx, func() bool {
		return len(q.queued) == 0 && len(q.inFlight) == 0
	}); err != nil {
		return err
	}
	return q.terminalErrorLocked()
}

func (q *asyncNamespaceQueue) terminalErrorLocked() error {
	if len(q.failedByPath) == 0 {
		q.lastErr = nil
		q.lastErrPath = ""
		return nil
	}
	if q.lastErr != nil && q.lastErrPath != "" {
		if f, ok := q.failedByPath[q.lastErrPath]; ok {
			q.lastErr = f.err
			return f.err
		}
	}
	for p, f := range q.failedByPath {
		q.lastErrPath = p
		q.lastErr = f.err
		return f.err
	}
	return nil
}

func (q *asyncNamespaceQueue) PendingCount() int {
	if q == nil {
		return 0
	}
	q.mu.Lock()
	n := len(q.queued) + len(q.inFlight)
	q.mu.Unlock()
	return n
}

func (q *asyncNamespaceQueue) WaiterCount() int {
	if q == nil {
		return 0
	}
	q.mu.Lock()
	n := q.waiters
	q.mu.Unlock()
	return n
}

func (q *asyncNamespaceQueue) FailedCount() int {
	if q == nil {
		return 0
	}
	q.mu.Lock()
	n := len(q.failedByPath)
	q.mu.Unlock()
	return n
}

func (q *asyncNamespaceQueue) TerminalError() error {
	if q == nil {
		return nil
	}
	q.mu.Lock()
	err := q.terminalErrorLocked()
	q.mu.Unlock()
	return err
}

func (q *asyncNamespaceQueue) Abandon() {
	if q == nil {
		return
	}
	q.mu.Lock()
	q.abandoned = true
	q.stopped = true
	q.queued = nil
	clear(q.lastQueuedByPath)
	clear(q.pendingDirs)
	clear(q.pendingChmods)
	clear(q.statApplied)
	clear(q.tombstones)
	cancel := q.cancel
	q.cond.Broadcast()
	q.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	q.wg.Wait()
}

func (q *asyncNamespaceQueue) stopRetries() {
	q.mu.Lock()
	q.stopped = true
	cancel := q.cancelRetries
	q.cond.Broadcast()
	q.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (q *asyncNamespaceQueue) Stop() {
	if q == nil {
		return
	}
	q.stopRetries()
	q.wg.Wait()
	if q.cancel != nil {
		q.cancel()
	}
}

// pickNextLocked selects the earliest queued op that does not conflict with any
// in-flight op or any earlier queued op. Caller holds q.mu.
func (q *asyncNamespaceQueue) pickNextLocked() (*asyncNSOp, bool) {
	for i, cand := range q.queued {
		blocked := false
		for _, act := range q.inFlight {
			if nsOpsConflict(act, cand) {
				blocked = true
				break
			}
		}
		if blocked {
			continue
		}
		for j := 0; j < i; j++ {
			if nsOpsConflict(q.queued[j], cand) {
				blocked = true
				break
			}
		}
		if blocked {
			continue
		}
		copy(q.queued[i:], q.queued[i+1:])
		q.queued[len(q.queued)-1] = nil
		q.queued = q.queued[:len(q.queued)-1]
		// Same-path ops always conflict, so cand is the earliest queued op for
		// cand.path; if it is also the latest, no queued op remains for that path.
		if q.lastQueuedByPath[cand.path] == cand {
			delete(q.lastQueuedByPath, cand.path)
		}
		q.inFlight = append(q.inFlight, cand)
		return cand, true
	}
	return nil, false
}

func (q *asyncNamespaceQueue) worker(retries context.Context) {
	defer q.wg.Done()
	for {
		q.mu.Lock()
		var op *asyncNSOp
		for {
			if q.abandoned {
				q.mu.Unlock()
				return
			}
			var ok bool
			if op, ok = q.pickNextLocked(); ok {
				break
			}
			if q.stopped && len(q.queued) == 0 {
				q.mu.Unlock()
				return
			}
			q.cond.Wait()
		}
		q.mu.Unlock()

		chmodOutcome, err := q.executeOp(retries, op)
		if err != nil && !q.isAbandoned() {
			q.notifyUnauthorizedIf401(err)
		}

		// Run chmod rollback/invalidation callbacks OUTSIDE q.mu while op is
		// still in q.inFlight so WaitPath/WaitIdle/Drain cannot observe
		// completion until chmodForbidden (for 403) and cache/inode reverts
		// have settled. Retire pendingChmods BEFORE invoking the rollback so
		// an overlapping EndChmodStat cannot republish the rejected mode while
		// rollback is running.
		if op.kind == nsOpChmod && (chmodOutcome == chmodOutcomeForbidden ||
			chmodOutcome == chmodOutcomeFailed ||
			chmodOutcome == chmodOutcomeNotFoundDropped) {
			var notifyRevert func(path string, seq uint64, outcome asyncChmodOutcome, stillCurrent bool, prevMode uint32, hasPrevMode bool)
			stillCurrentChmod := false
			q.mu.Lock()
			if !q.abandoned {
				notifyRevert = q.onChmodRevert
				if st, ok := q.pendingChmods[op.path]; ok && st.seq == op.seq &&
					!q.isTombstonedLocked(op.path) && q.lastQueuedByPath[op.path] == nil {
					stillCurrentChmod = true
					for _, act := range q.inFlight {
						if act != op && act.path == op.path {
							stillCurrentChmod = false
							break
						}
					}
				}
				if stillCurrentChmod {
					op.reverting = true
				}
				if st, ok := q.pendingChmods[op.path]; ok && st.seq == op.seq {
					delete(q.pendingChmods, op.path)
				}
			}
			q.mu.Unlock()
			if notifyRevert != nil {
				notifyRevert(op.path, op.seq, chmodOutcome, stillCurrentChmod, op.prevMode, op.hasPrevMode)
			}
		}

		q.mu.Lock()
		for i, act := range q.inFlight {
			if act == op {
				copy(q.inFlight[i:], q.inFlight[i+1:])
				q.inFlight[len(q.inFlight)-1] = nil
				q.inFlight = q.inFlight[:len(q.inFlight)-1]
				break
			}
		}
		switch op.kind {
		case nsOpMkdir:
			if st, ok := q.pendingDirs[op.path]; ok && st.seq == op.seq {
				delete(q.pendingDirs, op.path)
			}
		case nsOpDelete, nsOpRmdir:
			delete(q.statApplied, op.path)
			if seq, ok := q.tombstones[op.path]; ok && seq == op.seq {
				delete(q.tombstones, op.path)
			}
		case nsOpChmod:
			if chmodOutcome == chmodOutcomeNotFoundDropped {
				delete(q.statApplied, op.path)
			}
			if st, ok := q.pendingChmods[op.path]; ok && st.seq == op.seq {
				delete(q.pendingChmods, op.path)
			}
		}
		if err != nil && !q.abandoned {
			if prev, ok := q.failedByPath[op.path]; !ok || (op.seq >= prev.seq && (op.kind != nsOpChmod || prev.kind == nsOpChmod)) {
				q.failedByPath[op.path] = asyncNSFailure{seq: op.seq, kind: op.kind, err: err}
			}
			if q.lastErr == nil {
				q.lastErrPath = op.path
				q.lastErr = err
			}
			safeLogPrintf("writeback async namespace op failed (kind=%d path=%s): %v", op.kind, op.path, err)
		} else if err == nil {
			if op.kind == nsOpChmod {
				// A chmod succeeding or dropping on 404 must never erase an
				// earlier structural failure (Mkdir/Delete/Rmdir).
				if op.seq > 1 {
					q.clearChmodFailureLocked(op.path, op.seq-1)
				}
				// When this chmod genuinely took effect on the server, record
				// it for any overlapping remote stat reader and advance the
				// rollback baseline of any immediately queued chmod on the
				// same path to op.mode (stopping at any structural op).
				if chmodOutcome == chmodOutcomeApplied {
					if q.statReaders[op.path] > 0 {
						q.statApplied[op.path] = appliedChmodState{seq: op.seq, mode: op.mode}
					}
					for _, qop := range q.queued {
						if qop.path != op.path {
							continue
						}
						if qop.kind != nsOpChmod {
							break
						}
						qop.prevMode = op.mode
						qop.hasPrevMode = true
					}
				}
			} else if prev, ok := q.failedByPath[op.path]; ok && op.seq > prev.seq {
				delete(q.failedByPath, op.path)
				if q.lastErrPath == op.path {
					q.lastErrPath = ""
					q.lastErr = nil
				}
			}
		}
		q.cond.Broadcast()
		q.mu.Unlock()
	}
}

func (q *asyncNamespaceQueue) notifyUnauthorizedIf401(err error) {
	if err == nil || q.onUnauthorized == nil {
		return
	}
	var se *client.StatusError
	if errors.As(err, &se) && se.StatusCode == http.StatusUnauthorized {
		q.onUnauthorized()
	}
}

func (q *asyncNamespaceQueue) waitRetry(d time.Duration) bool {
	if q.isAbandoned() {
		return false
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return !q.isAbandoned()
	case <-q.cancelCtx.Done():
		return false
	}
}

// Keep the original operation in flight across a publication freeze. Retry
// only this RPC, so a refused chmod cannot replay the preceding mkdir.
func (q *asyncNamespaceQueue) mutate(retries context.Context, call func(context.Context) error) error {
	for {
		err := q.refusal.check(retries, q.client)
		if q.isAbandoned() {
			return errLayerRolledBack
		}
		if err == permanentlyPublished {
			return err
		}
		if err == nil {
			ctx, cancel := context.WithTimeout(q.cancelCtx, asyncNSOpTimeout)
			start := time.Now()
			err = call(ctx)
			cancel()
			if q.perf != nil {
				q.perf.recordRemoteOp(perfRemoteMutation, err, time.Since(start), 0)
			}
			if !isFSReadOnlyError(err) {
				return err
			}
			q.refusal.note(err, q.onReadOnly)
		}
		select {
		case <-retries.Done():
			return err
		case <-time.After(publishedReadOnlyRetryDelay):
		}
	}
}

func (q *asyncNamespaceQueue) executeOp(retries context.Context, op *asyncNSOp) (asyncChmodOutcome, error) {
	rp := q.remotePath(op.path)
	switch op.kind {
	case nsOpMkdir:
		return chmodOutcomeNone, q.executeMkdir(retries, rp, op.mode)
	case nsOpDelete:
		return chmodOutcomeNone, q.executeDelete(retries, rp, false)
	case nsOpRmdir:
		return chmodOutcomeNone, q.executeDelete(retries, rp, true)
	case nsOpChmod:
		return q.executeChmod(retries, rp, op.isDir, op.mode)
	default:
		return chmodOutcomeNone, nil
	}
}

func (q *asyncNamespaceQueue) executeChmod(retries context.Context, rp string, isDir bool, mode uint32) (asyncChmodOutcome, error) {
	target := rp
	if isDir && target != "/" && !strings.HasSuffix(target, "/") {
		target += "/"
	}
	wireMode := remoteChmodMode(mode)
	var lastErr error
	notFoundTries := 0
	for attempt := 0; attempt <= asyncNSMaxRetries; attempt++ {
		if attempt > 0 {
			if !q.waitRetry(asyncNSRetryBaseDelay * time.Duration(1<<(attempt-1))) {
				return chmodOutcomeNone, errLayerRolledBack
			}
		}
		err := q.mutate(retries, func(ctx context.Context) error {
			return q.client.ChmodCtx(ctx, target, wireMode)
		})
		if err == nil {
			return chmodOutcomeApplied, nil
		}
		if q.isAbandoned() {
			return chmodOutcomeNone, errLayerRolledBack
		}
		if isFSReadOnlyError(err) {
			return chmodOutcomeFailed, err
		}
		if client.IsForbidden(err) {
			safeLogPrintf("writeback async chmod denied for %s (token may not chmod); invalidating local mode and falling back to synchronous chmod", target)
			return chmodOutcomeForbidden, nil
		}
		if client.IsNotFound(err) {
			if notFoundTries < asyncNSChmod404Tries {
				// Replica lag right after a recent upload/mkdir: retry boundedly.
				notFoundTries++
				if !q.waitRetry(asyncNSChmod404Delay) {
					return chmodOutcomeNone, errLayerRolledBack
				}
				attempt--
				continue
			}
			safeLogPrintf("writeback async chmod %s (%o): target not found; dropping stale chmod", target, wireMode)
			return chmodOutcomeNotFoundDropped, nil
		}
		lastErr = err
		if !isAsyncTransientErr(err) {
			return chmodOutcomeFailed, fmt.Errorf("async chmod %s (%o): %w", target, wireMode, err)
		}
	}
	return chmodOutcomeFailed, fmt.Errorf("async chmod %s (%o): %w", target, wireMode, lastErr)
}

func (q *asyncNamespaceQueue) executeMkdir(retries context.Context, rp string, mode uint32) error {
	var lastErr error
	for attempt := 0; attempt <= asyncNSMaxRetries; attempt++ {
		if attempt > 0 {
			if !q.waitRetry(asyncNSRetryBaseDelay * time.Duration(1<<(attempt-1))) {
				return errLayerRolledBack
			}
		}
		err := q.mutate(retries, func(ctx context.Context) error {
			return q.client.MkdirCtx(ctx, rp, mode)
		})
		if err == nil {
			return nil
		}
		if q.isAbandoned() {
			return errLayerRolledBack
		}
		if isAsyncConflictErr(err) {
			// A child upload may have already auto-created this directory via
			// EnsureParentDirsTx with default 0755 mode. Preserve non-default
			// directory permission bits via ChmodCtx.
			if mode&0o777 != 0o755 {
				cerr := q.mutate(retries, func(ctx context.Context) error {
					return q.client.ChmodCtx(ctx, rp, mode&0o777)
				})
				if q.isAbandoned() {
					return errLayerRolledBack
				}
				if isFSReadOnlyError(cerr) || cerr != nil && !client.IsForbidden(cerr) && !client.IsNotFound(cerr) {
					return fmt.Errorf("async mkdir chmod %s (%o): %w", rp, mode&0o777, cerr)
				}
			}
			return nil
		}
		lastErr = err
		if !isAsyncTransientErr(err) {
			return fmt.Errorf("async mkdir %s: %w", rp, err)
		}
	}
	return fmt.Errorf("async mkdir %s: %w", rp, lastErr)
}

func (q *asyncNamespaceQueue) executeDelete(retries context.Context, rp string, isDir bool) error {
	var lastErr error
	dirNotEmptyTries := 0
	for attempt := 0; attempt <= asyncNSMaxRetries; attempt++ {
		if attempt > 0 {
			if !q.waitRetry(asyncNSRetryBaseDelay * time.Duration(1<<(attempt-1))) {
				return errLayerRolledBack
			}
		}
		err := q.mutate(retries, func(ctx context.Context) error {
			if isDir {
				return q.client.DeleteDirCtx(ctx, rp)
			}
			return q.client.DeleteFileCtx(ctx, rp)
		})
		if err == nil || client.IsNotFound(err) {
			return nil
		}
		if q.isAbandoned() {
			return errLayerRolledBack
		}
		if isDir && isAsyncDirNotEmptyErr(err) && dirNotEmptyTries < asyncNSDirNotEmptyTries {
			// Replica lag right after child deletes: retry boundedly.
			dirNotEmptyTries++
			if !q.waitRetry(asyncNSDirNotEmptyDelay) {
				return errLayerRolledBack
			}
			attempt--
			continue
		}
		lastErr = err
		if !isAsyncTransientErr(err) {
			if isDir {
				return fmt.Errorf("async rmdir %s: %w", rp, err)
			}
			return fmt.Errorf("async unlink %s: %w", rp, err)
		}
	}
	if isDir {
		return fmt.Errorf("async rmdir %s: %w", rp, lastErr)
	}
	return fmt.Errorf("async unlink %s: %w", rp, lastErr)
}

func (q *asyncNamespaceQueue) isAbandoned() bool {
	q.mu.Lock()
	ab := q.abandoned
	q.mu.Unlock()
	return ab
}

func isAsyncConflictErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, client.ErrConflict) {
		return true
	}
	var se *client.StatusError
	return errors.As(err, &se) && se.StatusCode == http.StatusConflict
}

func isAsyncDirNotEmptyErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.Contains(strings.ToLower(err.Error()), "not empty")
	var se *client.StatusError
	if errors.As(err, &se) {
		return se.StatusCode == http.StatusConflict && msg
	}
	return msg
}

func isAsyncTransientErr(err error) bool {
	if err == nil || errors.Is(err, errLayerRolledBack) {
		return false
	}
	var se *client.StatusError
	if errors.As(err, &se) {
		return se.StatusCode >= 500 || se.StatusCode == http.StatusTooManyRequests || se.StatusCode == http.StatusRequestTimeout
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	// Network errors without an HTTP StatusError are treated as transient.
	return !errors.Is(err, client.ErrConflict) && !client.IsNotFound(err) && !client.IsForbidden(err)
}

func (q *asyncNamespaceQueue) hasPendingOverlap(path string) bool {
	if q == nil {
		return false
	}
	p := nsCleanPath(path)
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.hasAnyOverlapLocked(p)
}
