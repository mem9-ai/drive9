package git

import (
	"context"
	"crypto/sha256"
	"errors"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fusecomp/debounce"
	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
	"github.com/mem9-ai/drive9/pkg/gitcache"
	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* Workspace Data Structures */

type overlayEntry struct {
	Op           string // "upsert" | "whiteout"
	Kind         string // "file" | "dir" | "symlink"
	Mode         string
	remote       bool
	size         int64
	Content      []byte
	Materialized bool
	mtime        time.Time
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

	mu             sync.RWMutex
	uploadMu       sync.Mutex
	overlay        map[string]overlayEntry // rel path (no leading slash) -> entry
	tree           map[string]client.GitTreeNode
	treeLoaded     string
	restoreWait    chan struct{}
	restoreLatched bool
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

	budgetMu sync.RWMutex
	budget   *membudget.Budget

	unsubMu sync.Mutex
	unsub   func()

	ensureMu sync.Mutex
	ckptMu   sync.Mutex

	mu             sync.RWMutex
	workspaces     []*workspace
	loaded         bool
	forceNext      bool
	lastListAt     time.Time
	localArmGen    string
	localArmScanAt time.Time
	indexRevision  int64
	indexMtime     time.Time
	indexScanAt    time.Time
	freshRestored  map[string]bool

	nodeMu     sync.RWMutex
	nextGitSeq uint64
	dirPaths   map[uint64]string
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

	// bufMu protects inodeBufs (live linked buffers) and unlinkedBufs
	// (detached buffers kept alive while open handles still reference an
	// unlinked or overwritten inode).
	// Strict lock hierarchy across git:
	//   sb.commitMu -> w.uploadMu -> g.bufMu -> sb.mu -> (w.mu, g.pendingMu, g.nodeMu)
	bufMu        sync.Mutex
	inodeBufs    map[uint64]*sharedGitBuf
	unlinkedBufs map[uint64]*sharedGitBuf
	// openHandles tracks every open gitFile descriptor (ViewSwitchRefusal).
	openHandles sync.Map

	pendingMu        sync.Mutex
	pendingCommits   map[string]*pendingOverlayCommit
	latestPendingGen map[string]uint64
	pendingWG        sync.WaitGroup

	blobReads    singleFlight
	blobCacheMu  sync.Mutex
	blobCache    map[string][]byte
	batchMu      sync.Mutex
	batchReaders map[string]*catFileBatch
}

var (
	_ inofs.Filesystem  = (*FS)(nil)
	_ inofs.EventSource = (*FS)(nil)
	_ inofs.XattrFS     = (*FS)(nil)
	_ inofs.SpecialFS   = (*FS)(nil)
	_ inofs.LockFS      = (*FS)(nil)
	_ inofs.FallocateFS = (*FS)(nil)
	_ inofs.AccessFS    = (*FS)(nil)
	_ inofs.LseekFS     = (*FS)(nil)
	_ inofs.CopyRangeFS = (*FS)(nil)
	_ inofs.DirStreamFS = (*FS)(nil)
)

// New constructs a git FS wrapping inner with the provided configuration.
func New(inner inofs.Filesystem, cfg Config) (*FS, error) {
	if cfg.Client == nil {
		return nil, errors.New("git: client is required")
	}
	cfg = cfg.withDefaults()
	g := &FS{
		BaseFS:        inofs.BaseFS{Inner: inner},
		cfg:           cfg,
		cl:            cfg.Client,
		localRoot:     cfg.LocalRoot,
		remoteRoot:    cfg.RemoteRoot,
		syncPolicy:    cfg.SyncPolicy,
		hub:           inofs.NewEventHub(),
		budget:        cfg.Budget,
		nextGitSeq:    1,
		dirPaths:      map[uint64]string{inofs.RootIno: "/"},
		nodesByIno:    make(map[uint64]*gitNode),
		inoByPath:     make(map[string]uint64),
		gitLockOwners: make(map[uint64]map[uint64]struct{}),
		inodeBufs:     make(map[uint64]*sharedGitBuf),
		unlinkedBufs:  make(map[uint64]*sharedGitBuf),
		bgRestoreSem:  make(chan struct{}, 2),
		blobCache:     make(map[string][]byte),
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
		g.mu.Unlock()
		g.runBackground(func(ctx context.Context) {
			refreshCtx, cancel := context.WithTimeout(ctx, defaultStartProbeTimeout)
			defer cancel()
			g.refreshWorkspaces(refreshCtx, true)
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

// RoutesLocalCtx reports view paths the git workspace plane declares local
// (<wsRoot>/.git and <wsRoot>/.git/...), returning false immediately via an
// atomic load when no workspaces exist.
func (g *FS) RoutesLocalCtx(ctx context.Context, viewPath string) bool {
	if g == nil || !pathHasGitDirSegment(viewPath) {
		return false
	}
	if !g.hasWorkspaces.Load() {
		if g.localRoot != "" {
			if root, ok := mountRootForGitDirPath(viewPath); ok && gitcache.WorkspacePending(ctx, g.localRoot, root) {
				return true
			}
			if g.tryArmFromLocalSignals() {
				if ctx == nil {
					ctx = context.Background()
				}
				g.refreshWorkspaces(ctx, true)
			}
		}
		if !g.hasWorkspaces.Load() {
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
	if g.localRoot != "" && gitcache.WorkspacePending(ctx, g.localRoot, root) {
		return true
	}
	cleaned := canonicalViewPath(viewPath)
	w, rel, ok := g.workspaceFor(cleaned)
	if !ok || w == nil {
		g.reloadIfStale(ctx)
		w, rel, ok = g.workspaceFor(cleaned)
		if !ok || w == nil {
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

// Start initializes Inner, discovers any active git workspaces under
// RemoteRoot, and launches the periodic workspace rescan loop.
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

	g.tryArmFromLocalSignals()
	probeCtx, cancel := context.WithTimeout(ctx, defaultStartProbeTimeout)
	g.refreshWorkspaces(probeCtx, false)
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
				localArmed := g.tryArmFromLocalSignals()
				indexAdvanced := g.maybeRescanRemoteIndex(tickCtx)
				if localArmed || indexAdvanced || g.hasWorkspaces.Load() {
					g.refreshWorkspaces(tickCtx, localArmed || indexAdvanced)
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
	g.loaded = false
	g.forceNext = true
	g.mu.Unlock()
	g.refreshWorkspaces(ctx, true)
}

func (g *FS) reloadIfStale(ctx context.Context) {
	g.mu.RLock()
	stale := !g.loaded || time.Since(g.lastListAt) >= g.cfg.DiscoveryWindow
	g.mu.RUnlock()
	if !stale {
		return
	}
	g.refreshWorkspaces(ctx, false)
}

func (g *FS) tryArmFromLocalSignals() bool {
	if g.localRoot == "" {
		return false
	}
	now := time.Now()
	g.mu.RLock()
	lastScan := g.localArmScanAt
	g.mu.RUnlock()
	if !lastScan.IsZero() && now.Sub(lastScan) < g.cfg.DiscoveryWindow {
		return false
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
	if genAdvanced || !g.loaded {
		g.forceNext = true
		g.loaded = false
		return true
	}
	return false
}

func (g *FS) maybeRescanRemoteIndex(ctx context.Context) bool {
	g.mu.RLock()
	lastScan := g.indexScanAt
	prevRev := g.indexRevision
	prevMT := g.indexMtime
	g.mu.RUnlock()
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
	advanced := rev != prevRev || (!mtime.IsZero() && mtime.After(prevMT))
	g.indexRevision = rev
	g.indexMtime = mtime
	if advanced {
		g.forceNext = true
		g.loaded = false
	}
	return advanced
}

func (g *FS) refreshWorkspaces(ctx context.Context, forced bool) {
	g.ensureMu.Lock()
	g.mu.Lock()
	if g.forceNext {
		forced = true
		g.forceNext = false
	}
	g.mu.Unlock()

	list, err := g.cl.ListGitWorkspaces(ctx)
	if err != nil {
		g.cfg.Logger.Debug("list git workspaces failed", zap.Error(err))
		g.ensureMu.Unlock()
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
			w = existing
			w.setMeta(root, gw.HeadCommit, gw.RepoURL, gw.Mode == "fast-blobless", gw.CreatedAt)
			w.setLinkedMeta(gw.WorkspaceKind, gw.CommonWorkspaceID, gw.GitDirRel, gw.WorktreeName)
			delete(prev, gw.WorkspaceID)
		} else {
			w = &workspace{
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
		}
		ws = append(ws, w)
	}
	g.workspaces = ws
	g.loaded = true
	g.lastListAt = time.Now()
	g.mu.Unlock()

	for _, w := range ws {
		g.loadRemoteOverlay(ctx, w)
		g.refreshTree(ctx, w, forced)
	}

	g.hasWorkspaces.Store(len(ws) > 0)
	g.ensureMu.Unlock()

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

func (g *FS) recordDirPath(dirIno uint64, viewPath string) {
	if dirIno == 0 || viewPath == "" {
		return
	}
	viewPath = canonicalViewPath(viewPath)
	g.nodeMu.Lock()
	g.dirPaths[dirIno] = viewPath
	g.nodeMu.Unlock()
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
			g.dirPaths[srcIno] = newViewPath
		}
	}
	return movedIno, replacedIno
}
