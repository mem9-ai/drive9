package published

import (
	"container/list"
	"context"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/mem9-ai/drive9/pkg/inofs"
)

// Target is one immutable Published FS target generation (FSID + generation).
// Its branch is started lazily and stopped only after every reference is gone.
type Target struct {
	router         *Router
	fsid           string
	generation     uint64
	cacheDir       string
	branch         inofs.Filesystem
	branchPinner   inofs.InodePinner
	branchResolver inofs.NodeIDResolver

	startMu  sync.Mutex
	started  bool
	closing  atomic.Bool
	stopped  chan struct{}
	stopDone bool
	stopErr  error

	// Protected by router.mu.
	activated         bool
	refs              int
	retired           bool
	bindingPath       string
	bindingComponents []string
	pages             map[dirPageKey]*dirPageFlight
	byNode            map[string]*inoMapping
	byBranch          map[uint64]*inoMapping
	synth             map[string]*inoMapping
	order             *list.List
}

// FSID returns the target's published drive ID.
func (t *Target) FSID() string {
	if t == nil {
		return ""
	}
	return t.fsid
}

// Generation returns the target's unique generation number.
func (t *Target) Generation() uint64 {
	if t == nil {
		return 0
	}
	return t.generation
}

// Probe starts the target branch and runs its fresh capabilities + root
// verification without changing the live route. A failed probe leaves the
// target unstarted so it can be discarded or retried.
func (t *Target) Probe(ctx context.Context) error {
	if t == nil {
		return inofs.ErrStale
	}
	return t.ensureStarted(ctx)
}

func (t *Target) ensureStarted(ctx context.Context) error {
	if t == nil || t.branch == nil {
		return inofs.ErrStale
	}
	t.startMu.Lock()
	defer t.startMu.Unlock()
	if t.closing.Load() {
		return inofs.ErrStale
	}
	if t.started {
		return nil
	}
	if err := t.branch.Start(ctx); err != nil {
		return err
	}
	t.started = true
	return nil
}

func (t *Target) stop(ctx context.Context) error {
	t.startMu.Lock()
	defer t.startMu.Unlock()
	if t.stopDone {
		return t.stopErr
	}
	t.stopDone = true
	if t.branch != nil {
		t.stopErr = t.branch.Stop(ctx)
	}
	if t.cacheDir != "" {
		t.router.releaseDisk(t.cacheDir)
	}
	close(t.stopped)
	return t.stopErr
}

func (t *Target) resolveNodeKey(branchIno uint64) string {
	if t.branchResolver != nil {
		if nodeID, ok := t.branchResolver.ResolveNodeID(branchIno); ok && nodeID != "" {
			return "node:" + nodeID
		}
	}
	return "ino:" + strconv.FormatUint(branchIno, 10)
}
