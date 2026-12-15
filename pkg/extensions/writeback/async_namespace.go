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
)

const (
	asyncNSOpTimeout        = 30 * time.Second
	asyncNSMaxRetries       = 3
	asyncNSRetryBaseDelay   = 150 * time.Millisecond
	asyncNSDirNotEmptyTries = 5
	asyncNSDirNotEmptyDelay = 100 * time.Millisecond
)

type asyncNSOp struct {
	seq            uint64
	kind           asyncNSOpKind
	path           string
	mode           uint32
	remoteMayExist bool
}

type pendingDirState struct {
	seq            uint64
	mode           uint32
	remoteMayExist bool
}

// asyncNamespaceQueue executes exclusive-mode namespace mutations (Mkdir,
// Unlink, Rmdir) asynchronously in strict causal order.
//
// Ordering rule: two operations overlap when their paths are equal or one is an
// ancestor of the other. Overlapping operations execute strictly in enqueue
// (seq) order, while non-overlapping operations (for example deleting sibling
// files during `rm -rf`) execute concurrently across the worker pool.
//
// Lock hierarchy: file uploaders (WriteBackUploader, CommitQueue) may wait on
// asyncNamespaceQueue via WaitBeforeUpload, while asyncNamespaceQueue workers
// never wait on uploaders. That one-way dependency prevents deadlocks.
type asyncNSFailure struct {
	seq uint64
	err error
}

type asyncNamespaceQueue struct {
	client     *client.Client
	remoteRoot string
	perf       *fusePerfCounters

	mu           sync.Mutex
	cond         *sync.Cond
	nextSeq      uint64
	queued       []*asyncNSOp
	inFlight     []*asyncNSOp
	pendingDirs  map[string]*pendingDirState
	tombstones   map[string]uint64
	failedByPath map[string]asyncNSFailure
	lastErrPath  string
	lastErr      error
	stopped      bool
	abandoned    bool
	wg           sync.WaitGroup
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
	q := &asyncNamespaceQueue{
		client:       cl,
		remoteRoot:   remoteRoot,
		perf:         perf,
		pendingDirs:  make(map[string]*pendingDirState),
		tombstones:   make(map[string]uint64),
		failedByPath: make(map[string]asyncNSFailure),
	}
	q.cond = sync.NewCond(&q.mu)
	for range workers {
		q.wg.Add(1)
		go q.worker()
	}
	return q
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
	q.queued = append(q.queued, op)
	q.cond.Broadcast()
	return nil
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
	q.markAncestorsRemoteMayExistLocked(p)
	q.nextSeq++
	seq := q.nextSeq
	delete(q.failedByPath, p)
	q.tombstones[p] = seq
	q.queued = append(q.queued, &asyncNSOp{
		seq:  seq,
		kind: nsOpDelete,
		path: p,
	})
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
	q.markAncestorsRemoteMayExistLocked(p)
	q.nextSeq++
	seq := q.nextSeq
	delete(q.pendingDirs, p)
	delete(q.failedByPath, p)
	q.tombstones[p] = seq
	q.queued = append(q.queued, &asyncNSOp{
		seq:  seq,
		kind: nsOpRmdir,
		path: p,
	})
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

	idx := -1
	for i := len(q.queued) - 1; i >= 0; i-- {
		if q.queued[i].path == p {
			if q.queued[i].kind == nsOpMkdir {
				idx = i
			}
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

	for i := len(q.queued) - 1; i >= 0; i-- {
		if q.queued[i].path == p {
			if q.queued[i].kind != nsOpMkdir {
				return false
			}
			q.queued[i].mode = m
			if st, ok := q.pendingDirs[p]; ok && st.seq == q.queued[i].seq {
				st.mode = m
			}
			return true
		}
	}
	return false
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
		if op.kind == nsOpMkdir && op.path != p {
			continue
		}
		if nsPathsOverlap(op.path, p) {
			return true
		}
	}
	for _, op := range q.queued {
		if op.kind == nsOpMkdir && op.path != p {
			continue
		}
		if nsPathsOverlap(op.path, p) {
			return true
		}
	}
	return false
}

func (q *asyncNamespaceQueue) hasAnyOverlapLocked(p string) bool {
	for _, op := range q.inFlight {
		if nsPathsOverlap(op.path, p) {
			return true
		}
	}
	for _, op := range q.queued {
		if nsPathsOverlap(op.path, p) {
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
		q.cond.Wait()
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
		if nsPathsOverlap(fp, p) {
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
	clear(q.pendingDirs)
	clear(q.tombstones)
	q.cond.Broadcast()
	q.mu.Unlock()
	q.wg.Wait()
}

func (q *asyncNamespaceQueue) Stop() {
	if q == nil {
		return
	}
	q.mu.Lock()
	q.stopped = true
	q.cond.Broadcast()
	q.mu.Unlock()
	q.wg.Wait()
}

// pickNextLocked selects the earliest queued op that does not overlap any
// in-flight op or any earlier queued op. Caller holds q.mu.
func (q *asyncNamespaceQueue) pickNextLocked() (*asyncNSOp, bool) {
	for i, cand := range q.queued {
		blocked := false
		for _, act := range q.inFlight {
			if nsPathsOverlap(act.path, cand.path) {
				blocked = true
				break
			}
		}
		if blocked {
			continue
		}
		for j := 0; j < i; j++ {
			if nsPathsOverlap(q.queued[j].path, cand.path) {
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
		q.inFlight = append(q.inFlight, cand)
		return cand, true
	}
	return nil, false
}

func (q *asyncNamespaceQueue) worker() {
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

		err := q.executeOp(op)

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
			if seq, ok := q.tombstones[op.path]; ok && seq == op.seq {
				delete(q.tombstones, op.path)
			}
		}
		if err != nil && !q.abandoned {
			if prev, ok := q.failedByPath[op.path]; !ok || op.seq >= prev.seq {
				q.failedByPath[op.path] = asyncNSFailure{seq: op.seq, err: err}
			}
			if q.lastErr == nil {
				q.lastErrPath = op.path
				q.lastErr = err
			}
			safeLogPrintf("writeback async namespace op failed (kind=%d path=%s): %v", op.kind, op.path, err)
		} else if err == nil {
			if prev, ok := q.failedByPath[op.path]; ok && op.seq > prev.seq {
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

func (q *asyncNamespaceQueue) executeOp(op *asyncNSOp) error {
	rp := q.remotePath(op.path)
	switch op.kind {
	case nsOpMkdir:
		return q.executeMkdir(rp, op.mode)
	case nsOpDelete:
		return q.executeDelete(rp, false)
	case nsOpRmdir:
		return q.executeDelete(rp, true)
	default:
		return nil
	}
}

func (q *asyncNamespaceQueue) executeMkdir(rp string, mode uint32) error {
	var lastErr error
	for attempt := 0; attempt <= asyncNSMaxRetries; attempt++ {
		if q.isAbandoned() {
			return errLayerRolledBack
		}
		if attempt > 0 {
			time.Sleep(asyncNSRetryBaseDelay * time.Duration(1<<(attempt-1)))
		}
		ctx, cancel := context.WithTimeout(context.Background(), asyncNSOpTimeout)
		start := time.Now()
		err := q.client.MkdirCtx(ctx, rp, mode)
		cancel()
		if q.perf != nil {
			q.perf.recordRemoteOp(perfRemoteMutation, err, time.Since(start), 0)
		}
		if err == nil {
			return nil
		}
		if isAsyncConflictErr(err) {
			// A child upload may have already auto-created this directory via
			// EnsureParentDirsTx with default 0755 mode. Preserve non-default
			// directory permission bits via ChmodCtx.
			if mode&0o777 != 0o755 {
				cctx, ccancel := context.WithTimeout(context.Background(), asyncNSOpTimeout)
				cstart := time.Now()
				cerr := q.client.ChmodCtx(cctx, rp, mode&0o777)
				ccancel()
				if q.perf != nil {
					q.perf.recordRemoteOp(perfRemoteMutation, cerr, time.Since(cstart), 0)
				}
				if cerr != nil && !client.IsForbidden(cerr) && !client.IsNotFound(cerr) {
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

func (q *asyncNamespaceQueue) executeDelete(rp string, isDir bool) error {
	var lastErr error
	dirNotEmptyTries := 0
	for attempt := 0; attempt <= asyncNSMaxRetries; attempt++ {
		if q.isAbandoned() {
			return errLayerRolledBack
		}
		if attempt > 0 {
			time.Sleep(asyncNSRetryBaseDelay * time.Duration(1<<(attempt-1)))
		}
		ctx, cancel := context.WithTimeout(context.Background(), asyncNSOpTimeout)
		start := time.Now()
		var err error
		if isDir {
			err = q.client.DeleteDirCtx(ctx, rp)
		} else {
			err = q.client.DeleteFileCtx(ctx, rp)
		}
		cancel()
		if q.perf != nil {
			q.perf.recordRemoteOp(perfRemoteMutation, err, time.Since(start), 0)
		}
		if err == nil || client.IsNotFound(err) {
			return nil
		}
		if isDir && isAsyncDirNotEmptyErr(err) && dirNotEmptyTries < asyncNSDirNotEmptyTries {
			// Replica lag right after child deletes: retry boundedly.
			dirNotEmptyTries++
			time.Sleep(asyncNSDirNotEmptyDelay)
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
	if err == nil {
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
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.hasAnyOverlapLocked(path)
}
