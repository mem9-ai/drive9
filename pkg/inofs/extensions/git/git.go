package git

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"path"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"
	"golang.org/x/sync/semaphore"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fusecomp/debounce"
	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
	"github.com/mem9-ai/drive9/pkg/gitcache"
	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* Workspace Data Structures */

type overlayEntry struct {
	Op                string // "upsert" | "whiteout"
	Kind              string // "file" | "dir" | "symlink"
	Mode              string
	remote            bool
	size              int64
	Content           []byte
	Materialized      bool
	mtime             time.Time
	serverUpdatedAt   time.Time
	serverChecksum    string
	serverStorageType string
	serverStorageRef  string
}

type workspace struct {
	id            string
	root          string // canonical mount-local root ("/" or "/repo")
	headCommit    string
	repoURL       string
	fastBlobless  bool
	workspaceKind string
	commonID      string
	gitDirRel     string
	worktreeName  string
	createdAt     time.Time

	mu                  sync.RWMutex
	uploadMu            sync.Mutex
	metadataMu          *semaphore.Weighted     // serializes overlay and tree loads for this workspace
	overlay             map[string]overlayEntry // rel path (no leading slash) -> entry
	remoteOverlay       map[string]overlayEntry // server-confirmed remote overlay entries only
	remoteOverlayLoaded bool
	remoteUncertain     map[string]bool
	tree                map[string]client.GitTreeNode
	treeLoaded          string
	dirMtimes           map[string]time.Time // monotonic mtime/ctime bumps for dirs mutated in this workspace
	rootBaseMtime       time.Time
	restoreWait         chan struct{}
	restoreLatched      bool
	// lastCheckpoint is accessed under FS.ckptMu.
	lastCheckpoint string
}

var gitCleanTreeDefaultMtime = time.Unix(1, 0).UTC()

func (w *workspace) isRestoreLatched() bool {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.restoreLatched
}

func (w *workspace) markRestoreLatched() {
	w.mu.Lock()
	w.restoreLatched = true
	w.mu.Unlock()
}

func (w *workspace) acquireRestore(ctx context.Context) bool {
	for {
		w.mu.Lock()
		if w.restoreWait == nil {
			w.restoreWait = make(chan struct{})
			w.mu.Unlock()
			return true
		}
		wait := w.restoreWait
		w.mu.Unlock()
		select {
		case <-wait:
		case <-ctx.Done():
			return false
		}
	}
}

func (w *workspace) releaseRestore() {
	w.mu.Lock()
	wait := w.restoreWait
	w.restoreWait = nil
	w.mu.Unlock()
	if wait != nil {
		close(wait)
	}
}

func (w *workspace) noteTreeSize(rel, sha string, size int64) {
	if size < 0 {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if n, ok := w.tree[rel]; ok && n.ObjectSHA == sha && n.SizeBytes < 0 {
		n.SizeBytes = size
		w.tree[rel] = n
	}
}

func (w *workspace) hasEntriesUnder(prefix string) bool {
	w.mu.RLock()
	defer w.mu.RUnlock()
	for rel, e := range w.overlay {
		if e.Op != "whiteout" && strings.HasPrefix(rel, prefix) {
			return true
		}
	}
	for rel := range w.tree {
		if !strings.HasPrefix(rel, prefix) {
			continue
		}
		if ov, ok := w.overlay[rel]; ok && ov.Op == "whiteout" {
			continue
		}
		return true
	}
	return false
}

func (w *workspace) lookup(rel string) (overlayEntry, bool) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	e, ok := w.overlay[rel]
	return e, ok
}

func (w *workspace) set(rel string, e overlayEntry) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.overlay == nil {
		w.overlay = make(map[string]overlayEntry)
	}
	w.overlay[rel] = e
}

// relDir returns the workspace-relative parent directory of rel, or "" when
// rel is a direct child of the workspace root. Leading and trailing whitespace
// in path components is significant and must be preserved.
func relDir(rel string) string {
	rel = strings.Trim(rel, "/")
	if rel == "" {
		return ""
	}
	idx := strings.LastIndexByte(rel, '/')
	if idx <= 0 {
		return ""
	}
	return rel[:idx]
}

func (w *workspace) observeRootBaseMtime(t time.Time) {
	if t.IsZero() {
		return
	}
	w.mu.RLock()
	need := t.After(w.rootBaseMtime)
	w.mu.RUnlock()
	if !need {
		return
	}
	w.mu.Lock()
	if t.After(w.rootBaseMtime) {
		w.rootBaseMtime = t
	}
	w.mu.Unlock()
}

func (w *workspace) dirMtime(rel string) (time.Time, bool) {
	w.mu.RLock()
	t, ok := w.dirMtimes[rel]
	w.mu.RUnlock()
	return t, ok
}

func (w *workspace) clearDirMtime(rel string) {
	w.mu.Lock()
	delete(w.dirMtimes, rel)
	w.mu.Unlock()
}

func (w *workspace) resetRootMtime(t time.Time) {
	w.mu.Lock()
	delete(w.dirMtimes, "")
	w.rootBaseMtime = t
	w.mu.Unlock()
}

// touchDirMtime monotonically advances the directory mtime/ctime for rel
// ("" for the workspace root) so POSIX directory-mtime consumers such as
// git's core.untrackedCache observe a strictly newer timestamp after any
// directory entry mutation (Create, Mkdir, Symlink, Unlink, Rmdir, Rename).
func (w *workspace) touchDirMtime(rel string) time.Time {
	now := time.Now().UTC()
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.touchDirMtimeLocked(rel, now)
}

func (w *workspace) touchDirMtimeLocked(rel string, now time.Time) time.Time {
	if w.dirMtimes == nil {
		w.dirMtimes = make(map[string]time.Time)
	}
	prev := w.dirMtimes[rel]
	if rel == "" {
		if w.rootBaseMtime.After(prev) {
			prev = w.rootBaseMtime
		}
	} else if e, ok := w.overlay[rel]; ok && e.mtime.After(prev) {
		prev = e.mtime
	}
	clean := w.createdAt
	if clean.IsZero() {
		clean = gitCleanTreeDefaultMtime
	} else {
		clean = clean.UTC().Truncate(time.Second)
	}
	if clean.After(prev) {
		prev = clean
	}
	if !now.After(prev) {
		now = prev.Add(time.Microsecond)
	}
	w.dirMtimes[rel] = now
	return now
}

func (w *workspace) effectiveDirMtime(rel string, base time.Time) time.Time {
	if dm, ok := w.dirMtime(rel); ok && dm.After(base) {
		return dm
	}
	return base
}

func applyDirMtime(w *workspace, rel string, attr inofs.Attr) inofs.Attr {
	if w == nil || attr.Kind != inofs.KindDir {
		return attr
	}
	if rel == "" && !attr.Mtime.IsZero() {
		w.observeRootBaseMtime(attr.Mtime)
	}
	if dm, ok := w.dirMtime(rel); ok && dm.After(attr.Mtime) {
		attr.Mtime = dm
		if dm.After(attr.Ctime) {
			attr.Ctime = dm
		}
	}
	return attr
}

func (w *workspace) setRemoteOverlayConfirmed(rel string, e overlayEntry) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.remoteOverlay == nil {
		w.remoteOverlay = make(map[string]overlayEntry)
	}
	w.remoteOverlay[rel] = e
	delete(w.remoteUncertain, rel)
}

func (w *workspace) deleteRemoteOverlayConfirmed(rel string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	delete(w.remoteOverlay, rel)
	delete(w.remoteUncertain, rel)
}

func (w *workspace) markRemoteUncertain(rel string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.remoteUncertain == nil {
		w.remoteUncertain = make(map[string]bool)
	}
	w.remoteUncertain[rel] = true
}

func (w *workspace) buildRemotePreconditionLocked(rel string, requireUpdatedAt bool) *client.GitOverlayPrecondition {
	if e, ok := w.remoteOverlay[rel]; ok {
		if requireUpdatedAt && e.serverUpdatedAt.IsZero() {
			return nil
		}
		sz := int64(len(e.Content))
		if e.Op == "whiteout" {
			sz = 0
		} else if e.remote {
			sz = e.size
		}
		cs := e.serverChecksum
		if cs == "" && e.serverStorageType == "" && e.Op != "whiteout" && !e.remote {
			sum := sha256.Sum256(e.Content)
			cs = hex.EncodeToString(sum[:])
		}
		var ts string
		if !e.serverUpdatedAt.IsZero() {
			ts = e.serverUpdatedAt.UTC().Format(time.RFC3339Nano)
		}
		return &client.GitOverlayPrecondition{
			Exists:         true,
			Op:             e.Op,
			Mode:           e.Mode,
			StorageType:    e.serverStorageType,
			StorageRef:     e.serverStorageRef,
			ChecksumSHA256: cs,
			SizeBytes:      &sz,
			UpdatedAt:      ts,
		}
	}
	if w.remoteOverlayLoaded {
		return &client.GitOverlayPrecondition{Exists: false}
	}
	return nil
}

func (w *workspace) remotePrecondition(rel string) *client.GitOverlayPrecondition {
	w.mu.RLock()
	defer w.mu.RUnlock()
	if w.remoteUncertain[rel] {
		return nil
	}
	return w.buildRemotePreconditionLocked(rel, false)
}

// lastConfirmedRemotePrecondition returns the precondition for the last
// server-confirmed overlay row at rel (or {Exists: false} once the remote
// overlay has been loaded and rel is absent), even when w.remoteUncertain[rel]
// is true. Because UpsertGitOverlayEntry and RenameGitOverlayEntry enforce
// strictly monotonic millisecond updated_at timestamps, a matching precondition
// on AbortGitOverlayRename proves neither an ambiguous write nor the rename
// ever committed to rel.
func (w *workspace) lastConfirmedRemotePrecondition(rel string) *client.GitOverlayPrecondition {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.buildRemotePreconditionLocked(rel, true)
}

func (w *workspace) rootPath() string {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.root
}

func (w *workspace) head() string {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.headCommit
}

func (w *workspace) repo() string {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.repoURL
}

func (w *workspace) linked() bool {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.workspaceKind == "linked" || (w.commonID != "" && w.gitDirRel != "")
}

func (w *workspace) gitDirRelPath() string {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.gitDirRel
}

func (w *workspace) worktreeAdminName() string {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.worktreeName
}

func (w *workspace) withFrozenLinkedTarget(fn func(commonID, gitDirRel, worktreeName, root string) error) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return fn(w.commonID, w.gitDirRel, w.worktreeName, w.root)
}

func (w *workspace) commonWorkspaceID() string {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.commonID
}

func (w *workspace) blobless() bool {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.fastBlobless
}

func (w *workspace) setMeta(root, head, repo string, blobless bool, createdAt time.Time) {
	w.mu.Lock()
	w.root, w.headCommit, w.repoURL, w.fastBlobless = root, head, repo, blobless
	if !createdAt.IsZero() {
		w.createdAt = createdAt
	}
	w.mu.Unlock()
}

func (w *workspace) setLinkedMeta(kind, commonID, gitDirRel, worktreeName string) {
	w.mu.Lock()
	w.workspaceKind, w.commonID, w.gitDirRel, w.worktreeName = kind, commonID, gitDirRel, worktreeName
	w.mu.Unlock()
}

func (w *workspace) cleanTreeMtime() time.Time {
	w.mu.RLock()
	base, commit := w.createdAt, w.headCommit
	w.mu.RUnlock()
	if base.IsZero() {
		base = gitCleanTreeDefaultMtime
	}
	commit = strings.TrimSpace(commit)
	if commit == "" {
		return base
	}
	sum := sha256.Sum256([]byte(strings.ToLower(commit)))
	raw := uint32(sum[0])<<24 | uint32(sum[1])<<16 | uint32(sum[2])<<8 | uint32(sum[3])
	nsec := int64(raw % uint32(time.Second))
	return time.Unix(base.Unix(), nsec).UTC()
}

func (w *workspace) topLevelChildNames(limit int) []string {
	w.mu.RLock()
	defer w.mu.RUnlock()
	seen := make(map[string]struct{})
	add := func(rel string) {
		if rel == "" {
			return
		}
		name := rel
		if idx := strings.IndexByte(rel, '/'); idx >= 0 {
			name = rel[:idx]
		}
		if name != "" {
			seen[name] = struct{}{}
		}
	}
	for rel := range w.tree {
		add(rel)
		if limit > 0 && len(seen) >= limit {
			break
		}
	}
	if limit <= 0 || len(seen) < limit {
		for rel := range w.overlay {
			add(rel)
			if limit > 0 && len(seen) >= limit {
				break
			}
		}
	}
	if len(seen) == 0 {
		return nil
	}
	out := make([]string, 0, len(seen))
	for name := range seen {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

/* Virtual Inode and Directory Path Mapping */

type gitNode struct {
	ino             uint64
	wsID            string
	rel             string
	viewPath        string
	virtualAncestor bool
	innerIno        uint64
	unlinked        bool
}

/* FS Middleware */

// Once the registry is known, missing workspace data can only affect
// names routed to that workspace.
const (
	bootstrapReady uint32 = iota
	bootstrapDiscover
	bootstrapPartial
)

// FS wraps an inofs.Filesystem with inode-native git-workspace fast-clone
// support. When no git workspaces exist, every hot-path operation forwards
// straight to Inner via a single atomic load with zero mutex contention or
// allocations.
type FS struct {
	inofs.BaseFS

	cfg         Config
	cl          *client.Client
	localRoot   string
	remoteRoot  string
	syncPolicy  string
	hub         *inofs.EventHub
	checkpoints *debounce.FlushDebouncer

	// hasWorkspaces gates the zero-overhead fast path.
	hasWorkspaces atomic.Bool
	// bootstrapState gates discovery only when startup deferred the index read.
	bootstrapState atomic.Uint32
	// hasPendingRoots is true while at least one mount-local workspace root has
	// been observed with a pre-registration pending marker and is not yet
	// loaded in workspaces.
	hasPendingRoots atomic.Bool

	budgetMu sync.RWMutex
	budget   *membudget.Budget

	unsubMu sync.Mutex
	unsub   func()

	ensureMu *semaphore.Weighted
	ckptMu   sync.Mutex

	mu               sync.RWMutex
	workspaces       []*workspace
	loaded           bool
	armed            bool
	dormantConfirmed bool
	forceNext        bool
	lastListAt       time.Time
	localArmGen      string
	localArmScanAt   time.Time
	indexRevision    int64
	indexMtime       time.Time
	indexScanAt      time.Time
	freshRestored    map[string]bool
	pendingRoots     map[string]struct{}

	nodeMu     sync.RWMutex
	nextGitSeq uint64
	dirPaths   map[uint64]string
	dirInos    map[string]uint64
	nodesByIno map[uint64]*gitNode
	inoByPath  map[string]uint64

	lockOwnersMu  sync.Mutex
	gitLockOwners map[uint64]map[uint64]struct{}

	backgroundMu sync.Mutex
	backgroundWG sync.WaitGroup
	background   map[*gitBackgroundTask]struct{}
	started      bool
	stopping     bool
	stopAttempt  *gitStopAttempt
	bgRestoreSem chan struct{}

	// bufMu protects inodeBufs (live linked buffers), unlinkedBufs
	// (detached buffers kept alive while open handles still reference an
	// unlinked or overwritten inode), and mutatingPaths (per-(wsID, rel)
	// gates held across remote Unlink/Rename-overwrite PUTs so late opens
	// cannot slip in without a verified snapshot).
	// Strict lock hierarchy across git:
	//   mutatingPaths (sorted keys) -> sb.commitMu (sorted by ino) ->
	//   w.uploadMu -> g.bufMu -> sb.mu -> w.mu -> g.pendingMu
	//   (g.nodeMu is also a leaf lock below g.bufMu / sb.mu)
	bufMu         sync.Mutex
	inodeBufs     map[uint64]*sharedGitBuf
	unlinkedBufs  map[uint64]*sharedGitBuf
	mutatingPaths map[string]chan struct{}
	// openHandles tracks every open gitFile descriptor (ViewSwitchRefusal).
	openHandles sync.Map

	pendingMu        sync.Mutex
	pendingCommits   map[string]*pendingOverlayCommit
	latestPendingGen map[string]uint64
	pendingRenames   []*pendingOverlayRename
	pendingWG        sync.WaitGroup

	blobReads    singleFlight
	blobCacheMu  sync.Mutex
	blobCache    map[string][]byte
	batchMu      sync.Mutex
	batchReaders map[string]*catFileBatch
}

var (
	_ inofs.Filesystem       = (*FS)(nil)
	_ inofs.EventSource      = (*FS)(nil)
	_ inofs.XattrFS          = (*FS)(nil)
	_ inofs.SpecialFS        = (*FS)(nil)
	_ inofs.LockFS           = (*FS)(nil)
	_ inofs.FallocateFS      = (*FS)(nil)
	_ inofs.AccessFS         = (*FS)(nil)
	_ inofs.LseekFS          = (*FS)(nil)
	_ inofs.CopyRangeFS      = (*FS)(nil)
	_ inofs.DirStreamFS      = (*FS)(nil)
	_ inofs.DirHandleTracker = (*FS)(nil)
)

// New constructs a git FS wrapping inner with the provided configuration.
func New(inner inofs.Filesystem, cfg Config) (*FS, error) {
	if cfg.Client == nil {
		return nil, errors.New("git: client is required")
	}
	cfg = cfg.withDefaults()
	g := &FS{
		BaseFS:        inofs.BaseFS{Inner: inner},
		ensureMu:      semaphore.NewWeighted(1),
		cfg:           cfg,
		cl:            cfg.Client,
		localRoot:     cfg.LocalRoot,
		remoteRoot:    cfg.RemoteRoot,
		syncPolicy:    cfg.SyncPolicy,
		hub:           inofs.NewEventHub(),
		budget:        cfg.Budget,
		nextGitSeq:    1,
		dirPaths:      map[uint64]string{inofs.RootIno: "/"},
		dirInos:       map[string]uint64{"/": inofs.RootIno},
		nodesByIno:    make(map[uint64]*gitNode),
		inoByPath:     make(map[string]uint64),
		pendingRoots:  make(map[string]struct{}),
		gitLockOwners: make(map[uint64]map[uint64]struct{}),
		inodeBufs:     make(map[uint64]*sharedGitBuf),
		unlinkedBufs:  make(map[uint64]*sharedGitBuf),
		mutatingPaths: make(map[string]chan struct{}),
		bgRestoreSem:  make(chan struct{}, 2),
		blobCache:     make(map[string][]byte),
	}
	if cfg.IndexAbsentAtMount {
		g.bootstrapState.Store(bootstrapDiscover)
	}
	if g.localRoot != "" {
		g.checkpoints = debounce.NewFlushDebouncer(cfg.CheckpointDebounce)
	}

	evSource := cfg.Events
	if evSource == nil && inner != nil {
		if src, ok := inofs.As[inofs.EventSource](inner); ok {
			evSource = src
		}
	}
	if evSource != nil {
		g.unsub = evSource.Subscribe(g.onInnerEvent)
	}
	return g, nil
}

// HasWorkspaces reports whether any git workspaces are currently discovered.
func (g *FS) HasWorkspaces() bool {
	if g == nil {
		return false
	}
	return g.hasWorkspaces.Load()
}

// Subscribe registers an inode cache invalidation subscriber on FS's EventHub.
func (g *FS) Subscribe(fn func(inofs.CacheEvent)) func() {
	if g == nil || g.hub == nil {
		return func() {}
	}
	return g.hub.Subscribe(fn)
}

// EventHub returns FS's cache invalidation hub.
func (g *FS) EventHub() *inofs.EventHub {
	if g == nil {
		return nil
	}
	return g.hub
}

// SetMemoryBudget updates the process-wide memory budget charged by workspace
// handle write buffers.
func (g *FS) SetMemoryBudget(b *membudget.Budget) {
	if g == nil {
		return
	}
	g.budgetMu.Lock()
	g.budget = b
	g.budgetMu.Unlock()
}

func (g *FS) currentBudget() *membudget.Budget {
	g.budgetMu.RLock()
	b := g.budget
	g.budgetMu.RUnlock()
	return b
}

func (g *FS) onInnerEvent(ev inofs.CacheEvent) {
	if ev.Kind == inofs.EventResetAll {
		g.mu.Lock()
		g.loaded = false
		g.forceNext = true
		g.dormantConfirmed = false
		g.mu.Unlock()
		g.runBackground(func(ctx context.Context) {
			refreshCtx, cancel := context.WithTimeout(ctx, defaultStartProbeTimeout)
			defer cancel()
			g.tryArmFromLocalSignals(true)
			g.mu.RLock()
			armed := g.armed
			g.mu.RUnlock()
			if !armed {
				armed = g.maybeArmFromIndex(refreshCtx)
			}
			if armed {
				g.refreshWorkspaces(refreshCtx, true)
			}
		})
	}
	if g.hub != nil {
		g.hub.Publish(ev)
	}
}

func (g *FS) emitEvent(ev inofs.CacheEvent) {
	if g.hub != nil {
		g.hub.Publish(ev)
	}
}

/* Declarative Local Routing */

// RoutesLocal reports view paths that must land on the local overlay
// (<LocalRoot>/overlay) rather than remote storage.
func (g *FS) RoutesLocal(viewPath string) bool {
	return g.RoutesLocalCtx(context.Background(), viewPath)
}

func (g *FS) hasRelevantWorkspace(idx *client.GitWorkspaceIndex) bool {
	if idx == nil {
		return false
	}
	for _, e := range idx.Workspaces {
		if strings.TrimSpace(e.RootPath) == "" {
			continue
		}
		if _, ok := g.localPathOf(e.RootPath); ok {
			return true
		}
	}
	return false
}

// A deferred mount needs fresh evidence of dormancy. Leave bootstrap
// untouched: loading the registry would launch background restores.
func (g *FS) routeSnapshotReady(ctx context.Context) bool {
	signal, gen := gitcache.LocalArmSignal(ctx, g.localRoot)
	if !signal && g.bootstrapState.Load() == bootstrapDiscover {
		idx, _, err := g.cl.ReadGitWorkspaceIndex(ctx)
		if err != nil || g.hasRelevantWorkspace(idx) {
			return false
		}
		g.mu.RLock()
		defer g.mu.RUnlock()
		return !g.armed && g.bootstrapState.Load() == bootstrapDiscover
	}
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.bootstrapState.Load() == bootstrapReady && (g.loaded || g.dormantConfirmed) &&
		(!signal || g.armed && gen == g.localArmGen)
}

// RoutesLocalCtx reports view paths the git workspace plane declares local
// (<wsRoot>/.git and <wsRoot>/.git/...), keeping dormant mounts at zero
// ListGitWorkspaces refreshes while discovering newly registered local
// workspaces immediately even while a pending marker remains present.
func (g *FS) RoutesLocalCtx(ctx context.Context, viewPath string) bool {
	if g == nil || !pathHasGitDirSegment(viewPath) {
		return false
	}
	if reject := inofs.RouteQueryFrom(ctx); reject != nil {
		root, ok := mountRootForGitDirPath(viewPath)
		if !ok {
			return false
		}
		if !g.routeSnapshotReady(ctx) {
			reject(inofs.ErrAgain)
			return false
		}
		if gitcache.WorkspacePending(ctx, g.localRoot, root) {
			return true
		}
		_, rel, found := g.workspaceFor(canonicalViewPath(viewPath))
		if !found && g.needsWorkspaceRefresh() {
			reject(inofs.ErrAgain)
		}
		return found && (rel == ".git" || strings.HasPrefix(rel, ".git/"))
	}
	if err := g.resolveBootstrapIndex(ctx); err != nil {
		return false
	}
	if !g.hasWorkspaces.Load() && g.localRoot == "" {
		g.mu.RLock()
		dormant := !g.armed && g.dormantConfirmed
		loaded := g.loaded
		g.mu.RUnlock()
		if dormant || loaded {
			return false
		}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	root, ok := mountRootForGitDirPath(viewPath)
	if !ok {
		return false
	}

	pending := g.localRoot != "" && gitcache.WorkspacePending(ctx, g.localRoot, root)
	knownRoot := g.isKnownWorkspaceRoot(root)
	if pending && !knownRoot {
		g.notePendingRoot(root)
	} else if !pending {
		g.clearPendingRoot(root)
	}

	if g.localRoot != "" {
		// Bypass the DiscoveryWindow throttle when a pending workspace root is
		// not yet registered (or another pending root is awaiting discovery) so
		// `drive9 git clone --fast` registration markers are picked up
		// immediately instead of waiting for DiscoveryWindow or RescanInterval.
		bypassThrottle := (pending && !knownRoot) || g.hasActivePendingRoot(ctx)
		g.tryArmFromLocalSignals(bypassThrottle)
		g.ensureLoaded(ctx)
	}

	if pending {
		cleaned := canonicalViewPath(viewPath)
		if w, rel, found := g.workspaceFor(cleaned); found && w != nil && (rel == ".git" || strings.HasPrefix(rel, ".git/")) {
			if g.localRoot != "" && !w.isRestoreLatched() {
				_ = g.ensureWorkspaceState(ctx, w)
			}
		}
		return true
	}

	g.mu.RLock()
	armed := g.armed
	dormantConfirmed := g.dormantConfirmed
	loaded := g.loaded
	g.mu.RUnlock()
	if !armed && !dormantConfirmed {
		if g.maybeArmFromIndex(ctx) {
			armed = true
			loaded = false
		}
	}
	if !armed {
		return false
	}
	if !loaded {
		g.ensureLoaded(ctx)
	}

	cleaned := canonicalViewPath(viewPath)
	w, rel, found := g.workspaceFor(cleaned)
	if !found || w == nil {
		g.reloadIfStale(ctx)
		w, rel, found = g.workspaceFor(cleaned)
		if !found || w == nil {
			return false
		}
	}
	if rel != ".git" && !strings.HasPrefix(rel, ".git/") {
		return false
	}
	if g.localRoot != "" && !w.isRestoreLatched() {
		_ = g.ensureWorkspaceState(ctx, w)
	}
	return true
}

/* Lifecycle: Start and Drain */

// Start initializes Inner, arms from local signals or the remote workspace
// index if workspaces exist under RemoteRoot (staying dormant with zero
// ListGitWorkspaces calls otherwise), and launches the periodic rescan loop.
func (g *FS) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := g.BaseFS.Start(ctx); err != nil {
		return err
	}

	g.backgroundMu.Lock()
	if g.stopping {
		g.backgroundMu.Unlock()
		return errGitRuntimeStopped
	}
	if g.started {
		g.backgroundMu.Unlock()
		return nil
	}
	g.started = true
	g.backgroundMu.Unlock()

	probeCtx, cancel := context.WithTimeout(ctx, defaultStartProbeTimeout)
	g.tryArmFromLocalSignals(true)
	g.mu.RLock()
	armed := g.armed
	g.mu.RUnlock()
	// A workspace may have appeared between bootstrap and Start. Defer
	// the probe only until the first operation that needs to route a name.
	if !armed && g.bootstrapState.Load() != bootstrapDiscover {
		armed = g.maybeArmFromIndex(probeCtx)
	}
	if armed {
		g.ensureLoaded(probeCtx)
	}
	cancel()

	g.runBackground(func(rescanCtx context.Context) {
		ticker := time.NewTicker(g.cfg.RescanInterval)
		defer ticker.Stop()
		for {
			select {
			case <-rescanCtx.Done():
				return
			case <-ticker.C:
				tickCtx, tickCancel := context.WithTimeout(rescanCtx, defaultStartProbeTimeout)
				localArmed := g.tryArmFromLocalSignals(false)
				g.mu.RLock()
				isArmed := g.armed
				g.mu.RUnlock()
				if g.bootstrapState.Load() == bootstrapDiscover {
					// Also cover idle mounts without an SSE reset or local marker.
					_ = g.resolveBootstrapIndex(tickCtx)
				} else if isArmed {
					indexAdvanced := g.maybeRescanRemoteIndex(tickCtx)
					if localArmed || indexAdvanced || g.hasWorkspaces.Load() {
						g.refreshWorkspaces(tickCtx, localArmed || indexAdvanced)
					}
				}
				tickCancel()
			}
		}
	})
	return nil
}

// Drain commits all dirty workspace handles and pending writeback overlays,
// flushes debounced .git checkpoints, persists local .git state, and drains
// Inner.
func (g *FS) Drain(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	// Discover any workspace registered locally right before Drain so its
	// local .git state is included in checkpointAllGitWorkspaces.
	if g.localRoot != "" && g.tryArmFromLocalSignals(true) {
		g.ensureLoaded(ctx)
	}
	var errs []error
	if err := g.flushOpenHandles(ctx); err != nil {
		errs = append(errs, err)
	}
	if err := g.drainPendingCommits(ctx); err != nil {
		errs = append(errs, err)
	}
	if g.checkpoints != nil {
		g.checkpoints.FlushAll()
	}
	if err := g.checkpointAllGitWorkspaces(ctx); err != nil {
		errs = append(errs, err)
	}
	if err := g.BaseFS.Drain(ctx); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

/* Workspace Discovery and Refresh */

// Reload forces a synchronous refresh of the git workspace list, overlays, and
// HEAD trees.
func (g *FS) Reload(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}
	g.mu.Lock()
	g.armed = true
	g.dormantConfirmed = false
	g.loaded = false
	g.forceNext = true
	g.mu.Unlock()
	g.refreshWorkspaces(ctx, true)
}

// A canceled waiter must be able to leave without waiting for registry
// or workspace I/O to complete.
func lockDiscovery(ctx context.Context, mu *semaphore.Weighted) error {
	if err := mu.Acquire(ctx, 1); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		mu.Release(1)
		return err
	}
	return nil
}

func (g *FS) ensureLoaded(ctx context.Context) {
	g.mu.RLock()
	loaded := g.loaded
	armed := g.armed
	g.mu.RUnlock()
	if loaded || !armed {
		return
	}
	if err := lockDiscovery(ctx, g.ensureMu); err != nil {
		return
	}
	g.mu.RLock()
	loaded = g.loaded
	armed = g.armed
	g.mu.RUnlock()
	if loaded || !armed {
		g.ensureMu.Release(1)
		return
	}
	g.refreshWorkspacesLocked(ctx, false)
}

func (g *FS) needsWorkspaceRefresh() bool {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.armed && (!g.loaded || time.Since(g.lastListAt) >= g.cfg.DiscoveryWindow)
}

func (g *FS) reloadIfStale(ctx context.Context) {
	if !g.needsWorkspaceRefresh() {
		return
	}
	g.refreshWorkspaces(ctx, false)
}

func (g *FS) tryArmFromLocalSignals(bypassThrottle bool) bool {
	if g.localRoot == "" {
		return false
	}
	now := time.Now()
	if !bypassThrottle {
		g.mu.RLock()
		lastScan := g.localArmScanAt
		g.mu.RUnlock()
		if !lastScan.IsZero() && now.Sub(lastScan) < g.cfg.DiscoveryWindow {
			return false
		}
	}
	signal, gen := gitcache.LocalArmSignal(context.Background(), g.localRoot)
	g.mu.Lock()
	defer g.mu.Unlock()
	g.localArmScanAt = now
	if !signal {
		return false
	}
	genAdvanced := gen != "" && gen != g.localArmGen
	if gen != "" {
		g.localArmGen = gen
	}
	if !g.armed || genAdvanced {
		g.armed = true
		g.dormantConfirmed = false
		g.forceNext = true
		g.loaded = false
		return true
	}
	return false
}

// resolveBootstrapIndex serializes initial discovery. A failed registry
// request cannot establish that any path is safe to forward to the base.
func (g *FS) resolveBootstrapIndex(ctx context.Context) error {
	if g.bootstrapState.Load() != bootstrapDiscover {
		return nil
	}
	return g.runForeground(ctx, func(ctx context.Context) error {
		probeCtx, cancel := context.WithTimeout(ctx, defaultStartProbeTimeout)
		defer cancel()
		if err := lockDiscovery(probeCtx, g.ensureMu); err != nil {
			return err
		}
		if g.bootstrapState.Load() == bootstrapDiscover && g.maybeArmFromIndex(probeCtx) {
			g.refreshWorkspacesLocked(probeCtx, false) // releases ensureMu
		} else {
			g.ensureMu.Release(1)
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if g.bootstrapState.Load() == bootstrapDiscover {
			return inofs.ErrAgain
		}
		return nil
	})
}

func (w *workspace) bootstrapReady() bool {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.remoteOverlayLoaded && (w.headCommit == "" || w.treeLoaded == w.headCommit)
}

// Serialize publication against registry changes and other workspaces
// finishing their initial loads. The hot path needs only the atomic check.
func (g *FS) updateBootstrapState() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.bootstrapState.Load() == bootstrapReady {
		return
	}
	for _, w := range g.workspaces {
		if !w.bootstrapReady() {
			g.bootstrapState.Store(bootstrapPartial)
			return
		}
	}
	g.bootstrapState.Store(bootstrapReady)
}

// An empty name checks the directory itself. Use the same longest-prefix
// resolution as the operation, including both endpoints of a rename.
func (g *FS) resolveBootstrapPath(ctx context.Context, parent uint64, name string) error {
	state := g.bootstrapState.Load()
	if state == bootstrapReady {
		return nil
	}
	if state == bootstrapDiscover {
		if err := g.resolveBootstrapIndex(ctx); err != nil || g.bootstrapState.Load() == bootstrapReady {
			return err
		}
	}
	p, ok := g.dirPathOf(parent)
	if !ok {
		return inofs.ErrAgain
	}
	if name != "" {
		p = joinViewPath(p, name)
	}
	w, _, found := g.workspaceFor(p)
	if !found || w.bootstrapReady() {
		return nil
	}
	return g.runForeground(ctx, func(ctx context.Context) error {
		probeCtx, cancel := context.WithTimeout(ctx, defaultStartProbeTimeout)
		defer cancel()
		if err := lockDiscovery(probeCtx, w.metadataMu); err != nil {
			return err
		}
		needsLoad := !w.bootstrapReady()
		if needsLoad {
			w.mu.RLock()
			needOverlay := !w.remoteOverlayLoaded
			w.mu.RUnlock()
			if needOverlay {
				g.loadRemoteOverlay(probeCtx, w)
			}
			g.refreshTree(probeCtx, w, false)
		}
		w.metadataMu.Release(1)
		if err := ctx.Err(); err != nil {
			return err
		}
		// A concurrent registry refresh can remove or replace this root.
		if current, _, _ := g.workspaceFor(p); current != w || !w.bootstrapReady() {
			return inofs.ErrAgain
		}
		g.updateBootstrapState()
		// The registry already bound the root. Invalidate the children
		// that only became known when this workspace finished loading.
		if needsLoad {
			if ino, ok := g.dirInoForPath(w.rootPath()); ok {
				for _, ev := range w.appendChildInvalidations(nil, ino) {
					g.emitEvent(ev)
				}
			}
		}
		return nil
	})
}

// maybeArmFromIndex probes the remote workspace index once while dormant: an
// entry rooted under RemoteRoot arms discovery; an absent (404) or
// root-empty index confirms dormancy so ordinary traffic emits zero
// ListGitWorkspaces calls until a local arm signal or reset arrives.
func (g *FS) maybeArmFromIndex(ctx context.Context) bool {
	g.mu.RLock()
	confirmed := g.dormantConfirmed
	armed := g.armed
	g.mu.RUnlock()
	if confirmed || armed {
		return armed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	indexCtx := ctx
	if g.bootstrapState.Load() == bootstrapDiscover {
		// The index is only a hint. Reserve half of the remaining discovery
		// budget for the registry, including when the caller has a shorter deadline.
		budget := defaultStartProbeTimeout
		if deadline, ok := ctx.Deadline(); ok {
			budget = min(budget, time.Until(deadline))
		}
		var cancel context.CancelFunc
		indexCtx, cancel = context.WithTimeout(ctx, budget/2)
		defer cancel()
	}
	idx, rev, err := g.cl.ReadGitWorkspaceIndex(indexCtx)
	if err != nil {
		g.cfg.Logger.Debug("read git workspace index failed", zap.Error(err))
		if ctx.Err() != nil || g.bootstrapState.Load() != bootstrapDiscover {
			return false
		}
		// A failed or timed-out hint cannot establish dormancy. Use the
		// authoritative registry with the original discovery context.
		g.mu.Lock()
		g.armed = true
		g.dormantConfirmed = false
		g.mu.Unlock()
		return true
	}
	relevant := g.hasRelevantWorkspace(idx)
	g.mu.Lock()
	defer g.mu.Unlock()
	if rev > 0 {
		g.indexRevision = rev
		g.indexScanAt = time.Now()
	}
	if relevant {
		g.armed = true
		g.dormantConfirmed = false
		g.forceNext = true
		g.loaded = false
		return true
	}
	if !g.armed {
		g.dormantConfirmed = true
		g.bootstrapState.Store(bootstrapReady)
	}
	return g.armed
}

func (g *FS) maybeRescanRemoteIndex(ctx context.Context) bool {
	g.mu.RLock()
	armed := g.armed
	lastScan := g.indexScanAt
	prevRev := g.indexRevision
	prevMT := g.indexMtime
	g.mu.RUnlock()
	if !armed {
		return false
	}
	if !lastScan.IsZero() && time.Since(lastScan) < g.cfg.RescanInterval {
		return false
	}
	exists, rev, mtime, err := g.cl.StatGitWorkspaceIndex(ctx)
	g.mu.Lock()
	defer g.mu.Unlock()
	g.indexScanAt = time.Now()
	if err != nil || !exists {
		return false
	}
	advanced := rev != prevRev || (!mtime.IsZero() && !prevMT.IsZero() && mtime.After(prevMT)) || (prevRev == 0 && prevMT.IsZero())
	g.indexRevision = rev
	g.indexMtime = mtime
	if advanced {
		g.forceNext = true
		g.loaded = false
	}
	return advanced
}

func (g *FS) isKnownWorkspaceRoot(root string) bool {
	root = canonicalViewPath(root)
	g.mu.RLock()
	defer g.mu.RUnlock()
	for _, w := range g.workspaces {
		if canonicalViewPath(w.rootPath()) == root {
			return true
		}
	}
	return false
}

func (g *FS) notePendingRoot(root string) {
	root = canonicalViewPath(root)
	g.mu.Lock()
	if g.pendingRoots == nil {
		g.pendingRoots = make(map[string]struct{})
	}
	g.pendingRoots[root] = struct{}{}
	g.hasPendingRoots.Store(true)
	g.mu.Unlock()
}

func (g *FS) clearPendingRoot(root string) {
	if !g.hasPendingRoots.Load() {
		return
	}
	root = canonicalViewPath(root)
	g.mu.Lock()
	delete(g.pendingRoots, root)
	if len(g.pendingRoots) == 0 {
		g.hasPendingRoots.Store(false)
	}
	g.mu.Unlock()
}

func (g *FS) hasActivePendingRoot(ctx context.Context) bool {
	if !g.hasPendingRoots.Load() {
		return false
	}
	g.mu.RLock()
	roots := make([]string, 0, len(g.pendingRoots))
	for r := range g.pendingRoots {
		roots = append(roots, r)
	}
	g.mu.RUnlock()
	if len(roots) == 0 {
		g.hasPendingRoots.Store(false)
		return false
	}
	var stale []string
	active := false
	for _, r := range roots {
		if g.isKnownWorkspaceRoot(r) || (g.localRoot != "" && !gitcache.WorkspacePending(ctx, g.localRoot, r)) {
			stale = append(stale, r)
			continue
		}
		active = true
	}
	if len(stale) > 0 {
		g.mu.Lock()
		for _, r := range stale {
			delete(g.pendingRoots, r)
		}
		if len(g.pendingRoots) == 0 {
			g.hasPendingRoots.Store(false)
		}
		g.mu.Unlock()
	}
	return active
}

// maybeDiscoverForMiss checks for newly registered local workspaces when a path
// falls outside all known workspaces (or while hasWorkspaces is false).
// Returns true if workspaces may have been updated.
func (g *FS) maybeDiscoverForMiss(ctx context.Context, parentPath, childPath string, checkPendingOnDisk bool) bool {
	if g.localRoot == "" || inofs.RouteQueryFrom(ctx) != nil {
		return false
	}
	if ctx == nil {
		ctx = context.Background()
	}
	bypass := g.hasActivePendingRoot(ctx)
	if !bypass && pathHasGitDirSegment(childPath) {
		bypass = true
	}
	if !bypass && checkPendingOnDisk {
		if parentPath != "" && !g.isKnownWorkspaceRoot(parentPath) && gitcache.WorkspacePending(ctx, g.localRoot, parentPath) {
			g.notePendingRoot(parentPath)
			bypass = true
		} else if childPath != "" && childPath != "/" && !g.isKnownWorkspaceRoot(childPath) && gitcache.WorkspacePending(ctx, g.localRoot, childPath) {
			g.notePendingRoot(childPath)
			bypass = true
		}
	}
	if g.tryArmFromLocalSignals(bypass) {
		g.ensureLoaded(ctx)
		return true
	}
	g.mu.RLock()
	needWait := g.armed && !g.loaded
	g.mu.RUnlock()
	if needWait {
		g.ensureLoaded(ctx)
		return true
	}
	return false
}

const maxWorkspaceInvalidationChildEvents = 256

func (w *workspace) appendChildInvalidations(events []inofs.CacheEvent, ino uint64) []inofs.CacheEvent {
	for _, name := range w.topLevelChildNames(maxWorkspaceInvalidationChildEvents) {
		events = append(events, inofs.CacheEvent{
			Kind:             inofs.EventEntryChanged,
			ParentIno:        ino,
			Name:             name,
			KernelInvalidate: true,
		})
	}
	return events
}

func (g *FS) bindAndCollectWorkspaceInvalidations(w *workspace) []inofs.CacheEvent {
	if w == nil {
		return nil
	}
	root := canonicalViewPath(w.rootPath())
	var events []inofs.CacheEvent

	if root == "/" {
		events = append(events, inofs.CacheEvent{
			Kind:             inofs.EventDirChanged,
			ParentIno:        inofs.RootIno,
			Ino:              inofs.RootIno,
			KernelInvalidate: true,
		})
		events = w.appendChildInvalidations(events, inofs.RootIno)
		return events
	}

	dirIno, hasDirIno := g.dirInoForPath(root)
	if hasDirIno && dirIno != 0 && dirIno != inofs.RootIno {
		g.internWorkspaceNode(w.id, "", root, true, dirIno, false)
		events = append(events, inofs.CacheEvent{
			Kind:             inofs.EventDirChanged,
			ParentIno:        dirIno,
			Ino:              dirIno,
			KernelInvalidate: true,
		})
		events = w.appendChildInvalidations(events, dirIno)
	}

	parentPath := parentViewPath(root)
	if parentIno, hasParent := g.dirInoForPath(parentPath); hasParent && parentIno != 0 {
		events = append(events, inofs.CacheEvent{
			Kind:             inofs.EventEntryChanged,
			ParentIno:        parentIno,
			Name:             path.Base(root),
			Ino:              dirIno,
			KernelInvalidate: true,
		})
		if !hasDirIno {
			events = append(events, inofs.CacheEvent{
				Kind:             inofs.EventDirChanged,
				ParentIno:        parentIno,
				Ino:              parentIno,
				KernelInvalidate: true,
			})
		}
	}
	return events
}

func (g *FS) refreshWorkspaces(ctx context.Context, forced bool) {
	if err := lockDiscovery(ctx, g.ensureMu); err != nil {
		return
	}
	g.refreshWorkspacesLocked(ctx, forced)
}

func (g *FS) refreshWorkspacesLocked(ctx context.Context, forced bool) {
	g.mu.Lock()
	if g.forceNext {
		forced = true
		g.forceNext = false
	}
	g.mu.Unlock()

	list, err := g.cl.ListGitWorkspaces(ctx)
	if err != nil {
		g.cfg.Logger.Debug("list git workspaces failed", zap.Error(err))
		g.ensureMu.Release(1)
		if g.cfg.OnWorkspaceRefresh != nil {
			g.cfg.OnWorkspaceRefresh(forced)
		}
		return
	}

	g.mu.Lock()
	prev := make(map[string]*workspace, len(g.workspaces))
	for _, w := range g.workspaces {
		prev[w.id] = w
	}
	var ws []*workspace
	var newlyAdded []*workspace
	var changed []*workspace
	for _, gw := range list {
		if gw.WorkspaceID == "" || strings.TrimSpace(gw.RootPath) == "" {
			continue
		}
		if gw.Status == "deleted" {
			continue
		}
		root, ok := g.localPathOf(gw.RootPath)
		if !ok {
			continue
		}
		var w *workspace
		if existing, exists := prev[gw.WorkspaceID]; exists {
			prevHead := existing.head()
			prevRoot := existing.rootPath()
			w = existing
			w.setMeta(root, gw.HeadCommit, gw.RepoURL, gw.Mode == "fast-blobless", gw.CreatedAt)
			w.setLinkedMeta(gw.WorkspaceKind, gw.CommonWorkspaceID, gw.GitDirRel, gw.WorktreeName)
			delete(prev, gw.WorkspaceID)
			if prevHead != gw.HeadCommit || prevRoot != root {
				changed = append(changed, w)
			}
		} else {
			w = &workspace{
				metadataMu:    semaphore.NewWeighted(1),
				id:            gw.WorkspaceID,
				root:          root,
				headCommit:    gw.HeadCommit,
				repoURL:       gw.RepoURL,
				fastBlobless:  gw.Mode == "fast-blobless",
				createdAt:     gw.CreatedAt,
				workspaceKind: gw.WorkspaceKind,
				commonID:      gw.CommonWorkspaceID,
				gitDirRel:     gw.GitDirRel,
				worktreeName:  gw.WorktreeName,
			}
			newlyAdded = append(newlyAdded, w)
		}
		ws = append(ws, w)
		if g.pendingRoots != nil {
			delete(g.pendingRoots, canonicalViewPath(root))
		}
	}
	g.workspaces = ws
	g.loaded = true
	g.lastListAt = time.Now()
	if len(g.pendingRoots) == 0 {
		g.hasPendingRoots.Store(false)
	}
	g.mu.Unlock()

	// A deferred first lookup needs the registry to route names. Publish it
	// without waiting for unrelated workspaces. Their first matching path
	// loads metadata on demand, and periodic refresh still covers idle roots.
	if g.bootstrapState.Load() != bootstrapDiscover {
		for _, w := range ws {
			if err := lockDiscovery(ctx, w.metadataMu); err != nil {
				break
			}
			g.loadRemoteOverlay(ctx, w)
			g.refreshTree(ctx, w, forced)
			w.metadataMu.Release(1)
		}
	}

	var invalidations []inofs.CacheEvent
	for _, w := range newlyAdded {
		invalidations = append(invalidations, g.bindAndCollectWorkspaceInvalidations(w)...)
	}
	for _, w := range changed {
		invalidations = append(invalidations, g.bindAndCollectWorkspaceInvalidations(w)...)
	}
	for _, dw := range prev {
		if dirIno, ok := g.dirInoForPath(dw.rootPath()); ok && dirIno != 0 {
			invalidations = append(invalidations, inofs.CacheEvent{
				Kind:             inofs.EventDirChanged,
				ParentIno:        dirIno,
				Ino:              dirIno,
				KernelInvalidate: true,
			})
		}
	}

	g.hasWorkspaces.Store(len(ws) > 0)
	g.updateBootstrapState()
	g.ensureMu.Release(1)

	for _, ev := range invalidations {
		g.emitEvent(ev)
	}

	if g.cfg.OnWorkspaceRefresh != nil {
		g.cfg.OnWorkspaceRefresh(forced)
	}

	if g.localRoot != "" {
		for _, w := range ws {
			wsItem := w
			g.runBackground(func(restoreCtx context.Context) {
				if g.bgRestoreSem != nil {
					select {
					case g.bgRestoreSem <- struct{}{}:
						defer func() { <-g.bgRestoreSem }()
					case <-restoreCtx.Done():
						return
					}
				}
				_ = g.ensureWorkspaceState(restoreCtx, wsItem)
			})
		}
	}
}

func (g *FS) refreshTree(ctx context.Context, w *workspace, forced bool) {
	head := w.head()
	if head == "" {
		return
	}
	w.mu.RLock()
	loadedFor := w.treeLoaded
	hasNodes := len(w.tree) > 0
	w.mu.RUnlock()
	if !forced && loadedFor == head && hasNodes {
		return
	}
	g.loadTree(ctx, w, head)
}

/* Workspace Path Resolution */

func (g *FS) localPathOf(remote string) (string, bool) {
	p := strings.TrimSuffix(strings.TrimSpace(remote), "/")
	if p == "" {
		p = "/"
	}
	if !strings.HasPrefix(p, "/") {
		p = "/" + p
	}
	root := g.remoteRoot
	if root == "" || root == "/" {
		return p, true
	}
	if p == root {
		return "/", true
	}
	if strings.HasPrefix(p, root+"/") {
		return p[len(root):], true
	}
	return "", false
}

func (g *FS) remotePathOf(viewPath string) string {
	root := g.remoteRoot
	if root == "" || root == "/" {
		return viewPath
	}
	if viewPath == "/" {
		return root
	}
	return root + viewPath
}

func (g *FS) workspaceByID(id string) *workspace {
	if id == "" {
		return nil
	}
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.workspaceByIDLocked(id)
}

func (g *FS) workspaceByIDLocked(id string) *workspace {
	if id == "" {
		return nil
	}
	for _, w := range g.workspaces {
		if w.id == id {
			return w
		}
	}
	return nil
}

func (g *FS) withRegistryReadLock(fn func() error) error {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return fn()
}

// workspaceFor returns the workspace whose root is the longest prefix of
// viewPath, plus the workspace-relative path (no leading slash).
func (g *FS) workspaceFor(viewPath string) (*workspace, string, bool) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	var best *workspace
	bestRoot := ""
	for _, w := range g.workspaces {
		root := w.rootPath()
		if root == "/" || viewPath == root || strings.HasPrefix(viewPath, root+"/") {
			if best == nil || len(root) > len(bestRoot) {
				best, bestRoot = w, root
			}
		}
	}
	if best == nil {
		return nil, "", false
	}
	if bestRoot == "/" {
		return best, strings.TrimPrefix(viewPath, "/"), true
	}
	if viewPath == bestRoot {
		return best, "", true
	}
	return best, strings.TrimPrefix(viewPath[len(bestRoot):], "/"), true
}

// workspaceChildDirs returns sorted immediate child directory names under
// dirPath that are either a workspace root or an ancestor of a workspace root.
func (g *FS) workspaceChildDirs(dirPath string) []string {
	dirPath = canonicalViewPath(dirPath)
	g.mu.RLock()
	defer g.mu.RUnlock()
	seen := make(map[string]struct{})
	for _, w := range g.workspaces {
		root := w.rootPath()
		if root == "/" || root == dirPath {
			continue
		}
		var rest string
		if dirPath == "/" {
			rest = strings.TrimPrefix(root, "/")
		} else if strings.HasPrefix(root, dirPath+"/") {
			rest = root[len(dirPath)+1:]
		} else {
			continue
		}
		if rest == "" {
			continue
		}
		child := rest
		if idx := strings.IndexByte(rest, '/'); idx >= 0 {
			child = rest[:idx]
		}
		if child != "" {
			seen[child] = struct{}{}
		}
	}
	if len(seen) == 0 {
		return nil
	}
	out := make([]string, 0, len(seen))
	for name := range seen {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// isWorkspaceAncestor reports whether viewPath is a strict ancestor of at least
// one discovered workspace root.
func (g *FS) isWorkspaceAncestor(viewPath string) bool {
	viewPath = canonicalViewPath(viewPath)
	if viewPath == "/" {
		return g.hasWorkspaces.Load()
	}
	prefix := viewPath + "/"
	g.mu.RLock()
	defer g.mu.RUnlock()
	for _, w := range g.workspaces {
		if strings.HasPrefix(w.rootPath(), prefix) {
			return true
		}
	}
	return false
}

/* Inode and Directory Path Table Helpers */

func (g *FS) dirPathOf(dirIno uint64) (string, bool) {
	if dirIno == inofs.RootIno {
		return "/", true
	}
	g.nodeMu.RLock()
	p, ok := g.dirPaths[dirIno]
	g.nodeMu.RUnlock()
	return p, ok
}

func (g *FS) dirInoForPath(viewPath string) (uint64, bool) {
	viewPath = canonicalViewPath(viewPath)
	if viewPath == "/" {
		return inofs.RootIno, true
	}
	g.nodeMu.RLock()
	ino, ok := g.dirInos[viewPath]
	g.nodeMu.RUnlock()
	return ino, ok
}

func (g *FS) recordDirPath(dirIno uint64, viewPath string) {
	if dirIno == 0 || viewPath == "" {
		return
	}
	viewPath = canonicalViewPath(viewPath)
	g.nodeMu.Lock()
	if prevPath, ok := g.dirPaths[dirIno]; ok && prevPath != viewPath {
		if cur, exists := g.dirInos[prevPath]; exists && cur == dirIno {
			delete(g.dirInos, prevPath)
		}
	}
	g.dirPaths[dirIno] = viewPath
	if g.dirInos == nil {
		g.dirInos = map[string]uint64{"/": inofs.RootIno}
	}
	g.dirInos[viewPath] = dirIno
	g.nodeMu.Unlock()
}

func (g *FS) removeDirPath(viewPath string) {
	viewPath = canonicalViewPath(viewPath)
	if viewPath == "/" {
		return
	}
	g.nodeMu.Lock()
	if ino, ok := g.dirInos[viewPath]; ok {
		delete(g.dirInos, viewPath)
		if cur, exists := g.dirPaths[ino]; exists && cur == viewPath {
			delete(g.dirPaths, ino)
		}
	}
	g.nodeMu.Unlock()
}

func (g *FS) renameDirPath(oldPath, newPath string) {
	oldPath = canonicalViewPath(oldPath)
	newPath = canonicalViewPath(newPath)
	if oldPath == "/" || newPath == "/" || oldPath == newPath {
		return
	}
	g.nodeMu.Lock()
	defer g.nodeMu.Unlock()
	if dstIno, ok := g.dirInos[newPath]; ok {
		delete(g.dirInos, newPath)
		if cur, exists := g.dirPaths[dstIno]; exists && cur == newPath {
			delete(g.dirPaths, dstIno)
		}
	}
	oldPrefix := oldPath + "/"
	type dirMove struct {
		ino  uint64
		oldP string
		newP string
	}
	var moves []dirMove
	if srcIno, ok := g.dirInos[oldPath]; ok {
		moves = append(moves, dirMove{ino: srcIno, oldP: oldPath, newP: newPath})
	}
	for p, ino := range g.dirInos {
		if strings.HasPrefix(p, oldPrefix) {
			moves = append(moves, dirMove{ino: ino, oldP: p, newP: newPath + p[len(oldPath):]})
		}
	}
	for _, m := range moves {
		if cur, ok := g.dirInos[m.oldP]; ok && cur == m.ino {
			delete(g.dirInos, m.oldP)
		}
	}
	for _, m := range moves {
		g.dirPaths[m.ino] = m.newP
		g.dirInos[m.newP] = m.ino
	}
}

func (g *FS) nodeForIno(ino uint64) (*gitNode, bool) {
	g.nodeMu.RLock()
	n, ok := g.nodesByIno[ino]
	if !ok {
		g.nodeMu.RUnlock()
		return nil, false
	}
	cp := *n
	g.nodeMu.RUnlock()
	return &cp, true
}

func (g *FS) inoForPath(viewPath string) (uint64, bool) {
	viewPath = canonicalViewPath(viewPath)
	if viewPath == "/" {
		return inofs.RootIno, true
	}
	g.nodeMu.RLock()
	ino, ok := g.inoByPath[viewPath]
	g.nodeMu.RUnlock()
	return ino, ok
}

// internWorkspaceNode returns the stable inode for viewPath inside workspace w,
// allocating a GitInoBit inode if none exists yet. If innerIno is non-zero, it
// is associated with the node (or used directly if no inode is bound yet).
func (g *FS) internWorkspaceNode(wsID, rel, viewPath string, isDir bool, innerIno uint64, virtualAncestor bool) uint64 {
	viewPath = canonicalViewPath(viewPath)
	if viewPath == "/" {
		return inofs.RootIno
	}
	g.nodeMu.Lock()
	defer g.nodeMu.Unlock()

	if existingIno, ok := g.inoByPath[viewPath]; ok {
		if n, nok := g.nodesByIno[existingIno]; nok {
			if wsID != "" {
				n.wsID = wsID
				n.rel = rel
				n.virtualAncestor = virtualAncestor
			}
			if innerIno != 0 && n.innerIno == 0 {
				n.innerIno = innerIno
			}
		}
		if isDir {
			g.dirPaths[existingIno] = viewPath
			if g.dirInos == nil {
				g.dirInos = map[string]uint64{"/": inofs.RootIno}
			}
			g.dirInos[viewPath] = existingIno
		}
		return existingIno
	}

	var ino uint64
	if innerIno != 0 && !IsGitIno(innerIno) {
		if prev, exists := g.nodesByIno[innerIno]; !exists || !prev.unlinked {
			ino = innerIno
		}
	}
	if ino == 0 {
		ino = inofs.GitInoBase | g.nextGitSeq
		g.nextGitSeq++
	}
	n := &gitNode{
		ino:             ino,
		wsID:            wsID,
		rel:             rel,
		viewPath:        viewPath,
		virtualAncestor: virtualAncestor,
		innerIno:        innerIno,
	}
	g.nodesByIno[ino] = n
	g.inoByPath[viewPath] = ino
	if isDir {
		g.dirPaths[ino] = viewPath
		if g.dirInos == nil {
			g.dirInos = map[string]uint64{"/": inofs.RootIno}
		}
		g.dirInos[viewPath] = ino
	}
	return ino
}

func (g *FS) unlinkPathMapping(viewPath string) uint64 {
	viewPath = canonicalViewPath(viewPath)
	g.nodeMu.Lock()
	defer g.nodeMu.Unlock()
	ino, ok := g.inoByPath[viewPath]
	if !ok {
		return 0
	}
	delete(g.inoByPath, viewPath)
	delete(g.dirPaths, ino)
	if cur, exists := g.dirInos[viewPath]; exists && cur == ino {
		delete(g.dirInos, viewPath)
	}
	if n, nok := g.nodesByIno[ino]; nok {
		n.unlinked = true
	}
	return ino
}

func (g *FS) renamePathMapping(oldViewPath, newViewPath, wsID, newRel string, isDir bool) (movedIno, replacedIno uint64) {
	oldViewPath = canonicalViewPath(oldViewPath)
	newViewPath = canonicalViewPath(newViewPath)
	g.nodeMu.Lock()
	defer g.nodeMu.Unlock()

	if dstIno, ok := g.inoByPath[newViewPath]; ok {
		replacedIno = dstIno
		delete(g.inoByPath, newViewPath)
		delete(g.dirPaths, dstIno)
		if cur, exists := g.dirInos[newViewPath]; exists && cur == dstIno {
			delete(g.dirInos, newViewPath)
		}
		if dn, nok := g.nodesByIno[dstIno]; nok {
			dn.unlinked = true
		}
	}

	if srcIno, ok := g.inoByPath[oldViewPath]; ok {
		movedIno = srcIno
		delete(g.inoByPath, oldViewPath)
		g.inoByPath[newViewPath] = srcIno
		if sn, nok := g.nodesByIno[srcIno]; nok {
			sn.wsID = wsID
			sn.rel = newRel
			sn.viewPath = newViewPath
			sn.unlinked = false
		}
		if isDir {
			if cur, exists := g.dirInos[oldViewPath]; exists && cur == srcIno {
				delete(g.dirInos, oldViewPath)
			}
			g.dirPaths[srcIno] = newViewPath
			if g.dirInos == nil {
				g.dirInos = map[string]uint64{"/": inofs.RootIno}
			}
			g.dirInos[newViewPath] = srcIno
		}
	}
	return movedIno, replacedIno
}
