package published

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"

	"go.uber.org/zap"

	"github.com/mem9-ai/drive9/pkg/inofs"
	"github.com/mem9-ai/drive9/pkg/inofs/extensions/posix"
)

// Router composes Main with at most one active Published target. It implements
// the inode interfaces explicitly and deliberately has no Unwrap method, so
// inofs.As cannot leak Main-only capabilities through the router.
type Router struct {
	cfg    Config
	main   inofs.Filesystem
	logger *zap.Logger

	mainPinner    inofs.InodePinner
	mainTryPinner inofs.TryInodePinner
	readOnly      *ReadOnlyState

	mu               sync.Mutex
	stopped          bool
	stopDone         chan struct{}
	active           *Target
	activePath       string
	activeComponents []string
	ancestorHints    []uint64
	shadowed         map[uint64]struct{}
	ambiguous        map[uint64]struct{}
	retired          map[*Target]struct{}
	targets          map[*Target]struct{}
	byGlobal         map[uint64]*inoMapping
	nextIno          uint64
	nextTargetGen    uint64
	diskInUse        bool
	mainOpen         map[uint64]int
	mainWritable     map[uint64]int
	mainPins         map[uint64]int
	index            *mainDentryIndex
	locks            inofs.LockFS
	fallbackLocks    *posix.FS
	unsubMainEvents  func()
	closeWG          sync.WaitGroup
}

var (
	_ inofs.Filesystem     = (*Router)(nil)
	_ inofs.DirStreamFS    = (*Router)(nil)
	_ inofs.InodePinner    = (*Router)(nil)
	_ inofs.TryInodePinner = (*Router)(nil)
)

// New constructs a router with Main but no active Published binding.
func New(cfg Config) (*Router, error) {
	cfg = cfg.withDefaults()
	if cfg.Main == nil {
		return nil, errors.New("published: nil main filesystem")
	}
	r := &Router{
		cfg:          cfg,
		main:         cfg.Main,
		logger:       cfg.Logger,
		readOnly:     cfg.ReadOnly,
		retired:      make(map[*Target]struct{}),
		targets:      make(map[*Target]struct{}),
		byGlobal:     make(map[uint64]*inoMapping),
		nextIno:      inofs.PublishedInoBase,
		shadowed:     make(map[uint64]struct{}),
		ambiguous:    make(map[uint64]struct{}),
		mainOpen:     make(map[uint64]int),
		mainWritable: make(map[uint64]int),
		mainPins:     make(map[uint64]int),
		index:        newMainDentryIndex(cfg.MaxDentryNodes, cfg.MaxDentryEdges),
	}
	r.locks, _ = inofs.As[inofs.LockFS](cfg.Main)
	if r.locks == nil {
		r.fallbackLocks = posix.New(cfg.Main, posix.Config{})
		r.locks = r.fallbackLocks
	}
	r.mainPinner, _ = inofs.As[inofs.InodePinner](cfg.Main)
	r.mainTryPinner, _ = inofs.As[inofs.TryInodePinner](cfg.Main)
	if cfg.MainEvents != nil {
		r.unsubMainEvents = cfg.MainEvents.Subscribe(r.index.invalidateEvent)
	}
	return r, nil
}

// NewTarget constructs an unactivated Published target generation. The branch
// is not started until the first target operation.
func (r *Router) NewTarget(spec TargetSpec) (*Target, error) {
	if r == nil {
		return nil, inofs.ErrNoSys
	}
	if spec.FSID == "" {
		return nil, fmt.Errorf("published: empty fs_id: %w", inofs.ErrInvalid)
	}
	r.mu.Lock()
	if r.stopped {
		r.mu.Unlock()
		return nil, inofs.ErrStale
	}
	if spec.CacheBase == "" {
		spec.CacheBase = r.cfg.CacheBase
	}
	spec.CacheBase = strings.TrimSpace(spec.CacheBase)
	r.nextTargetGen++
	generation := r.nextTargetGen
	// A retired generation may still serve pinned handles. Overlapping
	// generations use memory only rather than multiplying the mount limit.
	disk := !r.diskInUse && r.cfg.Cache.DiskCacheMaxBytes > 0 && spec.CacheBase != ""
	if disk {
		r.diskInUse = true
	}
	r.mu.Unlock()

	spec.Generation = generation
	if spec.Scope == "" {
		spec.Scope = r.cfg.Scope
	}
	if spec.Budget == nil {
		spec.Budget = r.cfg.Budget
	}
	if spec.DefaultUID == nil {
		spec.DefaultUID = r.cfg.DefaultUID
	}
	if spec.DefaultGID == nil {
		spec.DefaultGID = r.cfg.DefaultGID
	}
	if spec.Client == nil {
		spec.Client = r.cfg.Client
	}
	if spec.Logger == nil {
		spec.Logger = r.cfg.Logger
	}
	spec.Cache = r.cfg.Cache
	spec.CacheDir = ""
	if disk {
		dir, err := newTargetCacheDir(spec.CacheBase, spec.Scope, spec.FSID, generation)
		if err != nil {
			r.releaseDisk("")
			r.logger.Warn("published disk cache unavailable", zap.Error(err))
		} else {
			spec.CacheDir = dir
		}
	}

	branch, err := r.cfg.buildBranch(spec)
	if err != nil {
		if spec.CacheDir != "" {
			r.releaseDisk(spec.CacheDir)
		}
		return nil, err
	}
	t := &Target{
		router:     r,
		fsid:       spec.FSID,
		generation: generation,
		cacheDir:   spec.CacheDir,
		branch:     branch,
		stopped:    make(chan struct{}),
		byNode:     make(map[string]*inoMapping),
		byBranch:   make(map[uint64]*inoMapping),
		synth:      make(map[string]*inoMapping),
		order:      list.New(),
	}
	t.branchPinner, _ = inofs.As[inofs.InodePinner](branch)
	t.branchResolver, _ = inofs.As[inofs.NodeIDResolver](branch)
	r.mu.Lock()
	if r.stopped {
		r.mu.Unlock()
		_ = t.stop(context.Background())
		return nil, inofs.ErrStale
	}
	r.targets[t] = struct{}{}
	r.mu.Unlock()
	return t, nil
}

func (r *Router) releaseDisk(dir string) {
	if dir != "" {
		if err := os.RemoveAll(dir); err != nil {
			r.logger.Warn("cannot remove published target cache", zap.Error(err))
			return
		}
	}
	r.mu.Lock()
	r.diskInUse = false
	r.mu.Unlock()
}

// DiscardTarget stops an unactivated target (for example a failed bind).
func (r *Router) DiscardTarget(ctx context.Context, t *Target) error {
	if r == nil || t == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	r.mu.Lock()
	if t.router != r {
		r.mu.Unlock()
		return inofs.ErrStale
	}
	if t.activated || t.refs > 0 {
		r.mu.Unlock()
		return inofs.ErrStale
	}
	if t.closing.Load() {
		r.mu.Unlock()
		return nil
	}
	t.closing.Store(true)
	r.closeWG.Add(1)
	r.mu.Unlock()

	err := t.stop(ctx)
	r.mu.Lock()
	delete(r.targets, t)
	r.mu.Unlock()
	r.closeWG.Done()
	return err
}

// ActivateTarget installs t as the live target and retires any previous one.
func (r *Router) ActivateTarget(t *Target) error {
	return r.activateTarget(t, "", nil, nil)
}

func (r *Router) activateTarget(t *Target, bindingPath string, components []string, realAncestors []uint64) error {
	if r == nil || t == nil {
		return inofs.ErrInvalid
	}
	var closeTargets []*Target
	var pins []branchPin
	r.mu.Lock()
	if r.stopped || t.router != r || t.activated || t.closing.Load() {
		r.mu.Unlock()
		return inofs.ErrStale
	}
	if old := r.active; old != nil && old != t {
		r.active = nil
		old.retired = true
		if old.refs > 0 {
			old.refs--
		}
		if old.refs == 0 {
			pins = append(pins, r.beginTargetCloseLocked(old)...)
			closeTargets = append(closeTargets, old)
		} else {
			r.retired[old] = struct{}{}
		}
	}
	t.activated = true
	t.retired = false
	t.refs++
	t.bindingPath = bindingPath
	t.bindingComponents = append([]string(nil), components...)
	r.active = t
	r.activePath = bindingPath
	r.activeComponents = append([]string(nil), components...)
	r.ancestorHints = append([]uint64(nil), realAncestors...)
	r.recomputeBindingMarksLocked(bindingPath)
	delete(r.retired, t)
	r.mu.Unlock()
	r.launchTargetCloses(closeTargets, pins)
	return nil
}

// RetireActiveTarget removes the live binding while allowing retired target
// references to keep serving old handles.
func (r *Router) RetireActiveTarget() *Target {
	return r.retireActiveTarget(true)
}

// RetireActiveTargetDeferred removes the live binding but leaves a zero-ref
// target open until FinishRetiredTargetClose runs outside the admission lock.
func (r *Router) RetireActiveTargetDeferred() *Target {
	return r.retireActiveTarget(false)
}

func (r *Router) retireActiveTarget(closeNow bool) *Target {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	t := r.active
	if t == nil {
		r.mu.Unlock()
		return nil
	}
	r.active = nil
	r.activePath = ""
	r.activeComponents = nil
	r.ancestorHints = nil
	r.shadowed = make(map[uint64]struct{})
	r.ambiguous = make(map[uint64]struct{})
	t.retired = true
	if t.refs > 0 {
		t.refs--
	}
	var pins []branchPin
	shouldClose := false
	if t.refs == 0 && closeNow {
		pins = r.beginTargetCloseLocked(t)
		shouldClose = true
	} else {
		r.retired[t] = struct{}{}
	}
	r.mu.Unlock()
	if shouldClose {
		r.launchTargetCloses([]*Target{t}, pins)
	}
	return t
}

// FinishRetiredTargetClose starts teardown for a zero-ref target retired by
// RetireActiveTargetDeferred. A target with live references closes from the
// final Unpin/Release path instead.
func (r *Router) FinishRetiredTargetClose(t *Target) {
	if r == nil || t == nil {
		return
	}
	r.mu.Lock()
	if t.router != r || !t.retired || t.closing.Load() || t.refs > 0 {
		r.mu.Unlock()
		return
	}
	pins := r.beginTargetCloseLocked(t)
	r.mu.Unlock()
	r.launchTargetCloses([]*Target{t}, pins)
}

// ActiveTarget returns the currently live target, if any.
func (r *Router) ActiveTarget() *Target {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.active
}

func (r *Router) launchTargetCloses(targets []*Target, pins []branchPin) {
	r.releaseBranchPins(pins)
	for _, t := range targets {
		if t == nil {
			continue
		}
		go r.finishTargetClose(t)
	}
}

func (r *Router) finishTargetClose(t *Target) {
	defer r.closeWG.Done()
	if err := t.stop(context.Background()); err != nil {
		r.logger.Warn("published target stop failed",
			zap.String("fs_id", t.fsid),
			zap.Uint64("generation", t.generation),
			zap.Error(err))
	}
	r.mu.Lock()
	delete(r.targets, t)
	delete(r.retired, t)
	r.mu.Unlock()
}

// PinIno pins Main inodes on the Main pinner and Published inodes on their
// target mapping.
func (r *Router) PinIno(ino uint64) {
	if r == nil {
		return
	}
	if !inofs.IsPublishedIno(ino) {
		if ino == 0 {
			return
		}
		r.mu.Lock()
		r.mainPins[ino]++
		r.updateMainProtectedLocked(ino)
		r.mu.Unlock()
		if r.mainPinner != nil {
			r.mainPinner.PinIno(ino)
		}
		return
	}
	r.mu.Lock()
	if m := r.byGlobal[ino]; m != nil && m.target != nil && !m.target.closing.Load() {
		m.kernelPins++
		m.target.refs++
	}
	r.mu.Unlock()
}

// TryPinIno pins an existing mapping without allocating one or reviving a
// retired target as the live route.
func (r *Router) TryPinIno(ino uint64) bool {
	if r == nil {
		return false
	}
	if !inofs.IsPublishedIno(ino) {
		if ino == 0 {
			return false
		}
		if r.mainTryPinner != nil {
			if !r.mainTryPinner.TryPinIno(ino) {
				return false
			}
		} else if r.mainPinner != nil {
			r.mainPinner.PinIno(ino)
		}
		r.mu.Lock()
		r.mainPins[ino]++
		r.updateMainProtectedLocked(ino)
		r.mu.Unlock()
		return true
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	m := r.byGlobal[ino]
	if m == nil || m.target == nil || m.target.closing.Load() {
		return false
	}
	m.kernelPins++
	m.target.refs++
	return true
}

// UnpinIno releases one pin previously acquired on ino.
func (r *Router) UnpinIno(ino uint64) {
	if r == nil {
		return
	}
	if !inofs.IsPublishedIno(ino) {
		if r.mainPinner != nil {
			r.mainPinner.UnpinIno(ino)
		}
		pending := r.cfg.HasPendingWrite != nil && r.cfg.HasPendingWrite(ino)
		r.mu.Lock()
		if r.mainPins[ino] <= 1 {
			delete(r.mainPins, ino)
		} else {
			r.mainPins[ino]--
		}
		r.updateMainProtectedLocked(ino)
		if !pending {
			r.index.forgetCleanFile(ino)
		}
		r.mu.Unlock()
		return
	}
	var pins []branchPin
	var closeTarget *Target
	r.mu.Lock()
	m := r.byGlobal[ino]
	if m == nil || m.kernelPins <= 0 {
		r.mu.Unlock()
		return
	}
	m.kernelPins--
	if t := m.target; t != nil && !t.closing.Load() {
		if t.refs > 0 {
			t.refs--
		}
		if t.retired && t.refs == 0 {
			pins = r.beginTargetCloseLocked(t)
			closeTarget = t
		}
	}
	r.mu.Unlock()
	if closeTarget != nil {
		r.launchTargetCloses([]*Target{closeTarget}, pins)
	}
}

func (r *Router) recordMainOpen(ino uint64, writable bool) {
	r.mu.Lock()
	r.mainOpen[ino]++
	if writable {
		r.mainWritable[ino]++
	}
	r.updateMainProtectedLocked(ino)
	r.mu.Unlock()
}

func (r *Router) releaseMainOpen(ino uint64, writable bool) {
	r.mu.Lock()
	if c := r.mainOpen[ino]; c <= 1 {
		delete(r.mainOpen, ino)
	} else {
		r.mainOpen[ino] = c - 1
	}
	if writable {
		if c := r.mainWritable[ino]; c <= 1 {
			delete(r.mainWritable, ino)
		} else {
			r.mainWritable[ino] = c - 1
		}
	}
	r.updateMainProtectedLocked(ino)
	r.mu.Unlock()
}

func (r *Router) releasePublishedOpen(m *inoMapping) {
	if r == nil || m == nil {
		return
	}
	var pins []branchPin
	var closeTarget *Target
	r.mu.Lock()
	if m.openRefs > 0 {
		m.openRefs--
	}
	if t := m.target; t != nil && !t.closing.Load() {
		if t.refs > 0 {
			t.refs--
		}
		if t.retired && t.refs == 0 {
			pins = r.beginTargetCloseLocked(t)
			closeTarget = t
		}
	}
	r.mu.Unlock()
	if closeTarget != nil {
		r.launchTargetCloses([]*Target{closeTarget}, pins)
	}
}

func (r *Router) mainReadOnly() bool {
	return r.readOnly != nil && r.readOnly.Active()
}

// observeMainError latches the mount when a Main mutation reports READ_ONLY.
// Published branch errors are deliberately never passed here.
func (r *Router) observeMainError(err error) error {
	if err != nil && r != nil && r.readOnly != nil && errors.Is(err, inofs.ErrReadOnly) {
		r.readOnly.Latch()
	}
	return err
}

func (r *Router) mappingSnapshot(ino uint64) (*inoMapping, *Target, uint64, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	m := r.byGlobal[ino]
	if m == nil {
		return nil, nil, 0, false
	}
	return m, m.target, m.branch, true
}

// Start starts Main only. Published targets start lazily on first access.
func (r *Router) Start(ctx context.Context) error {
	if r == nil || r.main == nil {
		return nil
	}
	return r.main.Start(ctx)
}

// Drain drains Main. Published targets are read-only and hold no dirty state.
func (r *Router) Drain(ctx context.Context) error {
	if r == nil || r.main == nil {
		return nil
	}
	return r.main.Drain(ctx)
}

// Stop retires and stops all targets, waits for in-flight target closes, then
// stops Main.
func (r *Router) Stop(ctx context.Context) error {
	if r == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	r.mu.Lock()
	if r.stopped {
		done := r.stopDone
		r.mu.Unlock()
		if done != nil {
			select {
			case <-done:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}
	r.stopped = true
	done := make(chan struct{})
	r.stopDone = done
	unsub := r.unsubMainEvents
	r.unsubMainEvents = nil
	r.active = nil
	r.activePath = ""
	r.activeComponents = nil
	r.ancestorHints = nil
	r.shadowed = make(map[uint64]struct{})
	r.ambiguous = make(map[uint64]struct{})
	var closeTargets []*Target
	var pins []branchPin
	for t := range r.targets {
		if t.closing.Load() {
			continue
		}
		t.retired = true
		pins = append(pins, r.beginTargetCloseLocked(t)...)
		closeTargets = append(closeTargets, t)
	}
	r.mu.Unlock()
	if unsub != nil {
		unsub()
	}

	r.launchTargetCloses(closeTargets, pins)
	waitDone := make(chan struct{})
	go func() {
		r.closeWG.Wait()
		close(waitDone)
	}()
	var waitErr error
	select {
	case <-waitDone:
	case <-ctx.Done():
		waitErr = ctx.Err()
	}
	var mainErr error
	if r.main != nil {
		mainErr = r.main.Stop(ctx)
	}
	close(done)
	if waitErr != nil {
		return waitErr
	}
	return mainErr
}

func (r *Router) Lookup(ctx context.Context, parent uint64, name string) (inofs.Attr, error) {
	if inofs.IsPublishedIno(parent) {
		return r.lookupPublished(ctx, parent, name)
	}
	if r.main == nil {
		return inofs.Attr{}, inofs.ErrNoSys
	}
	if name == "." {
		return r.GetAttr(ctx, parent)
	}
	if name == ".." {
		if parent == inofs.RootIno {
			return r.GetAttr(ctx, inofs.RootIno)
		}
		attr, err := r.main.Lookup(ctx, parent, "..")
		r.trackMainReceiptPin(ctx, attr.Ino)
		if err != nil {
			return inofs.Attr{}, err
		}
		if attr.Ino == inofs.RootIno {
			return r.GetAttr(ctx, inofs.RootIno)
		}
		return attr, nil
	}
	if err := inofs.ValidateName(name); err != nil {
		return inofs.Attr{}, err
	}
	if b, ok := r.activeBindingSnapshot(); ok {
		root := parent == inofs.RootIno
		if (root && name == b.components[0]) || (!root && r.mayBeAncestor(parent)) {
			positions, err := r.resolveAncestors(ctx, b)
			if err != nil {
				return inofs.Attr{}, err
			}
			if depth, ok := ancestorDepthForIno(positions, parent); ok && name == b.components[depth] {
				// Main.Lookup checks each intermediate parent, but the final
				// component comes from Published. The synthetic root is 0755.
				syntheticRoot := root && r.cfg.RemoteRoot == "/"
				if depth+1 == len(b.components) && !syntheticRoot {
					if err := r.checkProjectedAccess(ctx, parent, inofs.AccessX); err != nil {
						return inofs.Attr{}, err
					}
				}
				return r.projectedChildAttr(ctx, b, positions, depth)
			}
		}
	}
	attr, err := r.main.Lookup(ctx, parent, name)
	if err != nil {
		return inofs.Attr{}, err
	}
	r.observeMainEdge(parent, name, attr)
	r.inheritMainMark(parent, attr.Ino)
	r.trackMainReceiptPin(ctx, attr.Ino)
	return attr, nil
}

func (r *Router) GetAttr(ctx context.Context, ino uint64) (inofs.Attr, error) {
	if ino == inofs.RootIno && r.rootIsD9Synthetic() {
		return syntheticRootAttr(), nil
	}
	if inofs.IsPublishedIno(ino) {
		m, t, branch, ok := r.mappingSnapshot(ino)
		if !ok {
			return inofs.Attr{}, inofs.ErrStale
		}
		if branch == 0 {
			return m.synthAttr, nil
		}
		if branch == inofs.RootIno {
			return r.targetRootAttr(ctx, t)
		}
		if err := t.ensureStarted(ctx); err != nil {
			return inofs.Attr{}, err
		}
		attr, err := t.branch.GetAttr(ctx, branch)
		if err != nil {
			return inofs.Attr{}, err
		}
		if attr.Kind != "" {
			r.mu.Lock()
			m.kind = attr.Kind
			r.mu.Unlock()
		}
		attr.Ino = ino
		return attr, nil
	}
	if r.main == nil {
		return inofs.Attr{}, inofs.ErrNoSys
	}
	return r.main.GetAttr(ctx, ino)
}

func (r *Router) SetAttr(ctx context.Context, ino uint64, req inofs.SetAttrRequest) (inofs.Attr, error) {
	if inofs.IsPublishedIno(ino) {
		return inofs.Attr{}, inofs.ErrReadOnly
	}
	if err := r.guardMainInodeMutation(ino); err != nil {
		return inofs.Attr{}, err
	}
	if r.main == nil {
		return inofs.Attr{}, inofs.ErrNoSys
	}
	attr, err := r.main.SetAttr(ctx, ino, req)
	return attr, r.observeMainError(err)
}

func (r *Router) globalizeBranchEntries(ctx context.Context, t *Target, entries []inofs.DirEntry) ([]inofs.DirEntry, error) {
	out := make([]inofs.DirEntry, len(entries))
	for i, entry := range entries {
		out[i] = entry
		if entry.Attr != nil {
			attr, _, err := r.internBranchAttr(t, *entry.Attr, nil)
			if err != nil {
				return nil, err
			}
			out[i].Ino = attr.Ino
			attrCopy := attr
			out[i].Attr = &attrCopy
			continue
		}
		r.mu.Lock()
		var global uint64
		if m := t.byBranch[entry.Ino]; m != nil {
			global = m.global
		}
		r.mu.Unlock()
		if global != 0 {
			out[i].Ino = global
			continue
		}
		attr, err := t.branch.GetAttr(ctx, entry.Ino)
		if err != nil {
			return nil, err
		}
		attr.Ino = entry.Ino
		globalAttr, _, err := r.internBranchAttr(t, attr, nil)
		if err != nil {
			return nil, err
		}
		out[i].Ino = globalAttr.Ino
	}
	return out, nil
}

func (r *Router) ReadLink(ctx context.Context, ino uint64) (string, error) {
	if inofs.IsPublishedIno(ino) {
		_, t, branch, ok := r.mappingSnapshot(ino)
		if !ok {
			return "", inofs.ErrStale
		}
		if branch == 0 {
			return "", inofs.ErrInvalid
		}
		if err := t.ensureStarted(ctx); err != nil {
			return "", err
		}
		return t.branch.ReadLink(ctx, branch)
	}
	if r.main == nil {
		return "", inofs.ErrNoSys
	}
	return r.main.ReadLink(ctx, ino)
}

func (r *Router) Create(ctx context.Context, parent uint64, name string, mode, flags uint32) (inofs.Attr, inofs.File, error) {
	if err := inofs.ValidateName(name); err != nil {
		return inofs.Attr{}, nil, err
	}
	state, err := r.prepareMainParentMutation(ctx, parent)
	if err != nil {
		return inofs.Attr{}, nil, err
	}
	if state.realAncestor && name == state.nextName {
		return inofs.Attr{}, nil, inofs.ErrExist
	}
	if r.main == nil {
		return inofs.Attr{}, nil, inofs.ErrNoSys
	}
	attr, inner, err := r.main.Create(ctx, state.mainIno, name, mode, flags)
	if err != nil {
		return inofs.Attr{}, nil, r.observeMainError(err)
	}
	r.observeMainEdge(state.mainIno, name, attr)
	r.inheritMainMark(state.mainIno, attr.Ino)
	r.trackMainReceiptPin(ctx, attr.Ino)
	r.recordMainOpen(attr.Ino, true)
	return attr, &mainFile{router: r, ino: attr.Ino, inner: inner, writable: true}, nil
}

func (r *Router) checkProjectedAccess(ctx context.Context, ino uint64, mask uint32) error {
	if _, ok := inofs.CallerFrom(ctx); !ok || r.cfg.DefaultPermissions {
		return nil
	}
	return r.Access(ctx, ino, mask)
}

func (r *Router) Open(ctx context.Context, ino uint64, flags uint32) (inofs.File, error) {
	if inofs.IsPublishedIno(ino) {
		if inofs.IsWriteFlags(flags) {
			return nil, inofs.ErrReadOnly
		}
		r.mu.Lock()
		m := r.byGlobal[ino]
		if m == nil || m.target == nil || m.target.closing.Load() {
			r.mu.Unlock()
			return nil, inofs.ErrStale
		}
		if m.branch == 0 {
			r.mu.Unlock()
			return nil, inofs.ErrIsDir
		}
		t := m.target
		branch := m.branch
		m.openRefs++
		t.refs++
		r.mu.Unlock()
		if err := t.ensureStarted(ctx); err != nil {
			r.releasePublishedOpen(m)
			return nil, err
		}
		if err := r.checkProjectedAccess(ctx, ino, inofs.AccessR); err != nil {
			r.releasePublishedOpen(m)
			return nil, err
		}
		inner, err := t.branch.Open(ctx, branch, flags)
		if err != nil {
			r.releasePublishedOpen(m)
			return nil, err
		}
		return &publishedFile{router: r, mapping: m, target: t, inner: inner, ino: ino}, nil
	}
	if r.main == nil {
		return nil, inofs.ErrNoSys
	}
	writable := inofs.IsWriteFlags(flags)
	if writable {
		if err := r.guardMainInodeMutation(ino); err != nil {
			return nil, err
		}
	}
	inner, err := r.main.Open(ctx, ino, flags)
	if err != nil {
		if writable {
			err = r.observeMainError(err)
		}
		return nil, err
	}
	r.recordMainOpen(ino, writable)
	return &mainFile{router: r, ino: ino, inner: inner, writable: writable}, nil
}

func (r *Router) Mkdir(ctx context.Context, parent uint64, name string, mode uint32) (inofs.Attr, error) {
	if err := inofs.ValidateName(name); err != nil {
		return inofs.Attr{}, err
	}
	state, err := r.prepareMainParentMutation(ctx, parent)
	if err != nil {
		return inofs.Attr{}, err
	}
	if state.realAncestor && name == state.nextName {
		return inofs.Attr{}, inofs.ErrExist
	}
	if r.main == nil {
		return inofs.Attr{}, inofs.ErrNoSys
	}
	attr, err := r.main.Mkdir(ctx, state.mainIno, name, mode)
	if err != nil {
		return inofs.Attr{}, r.observeMainError(err)
	}
	r.observeMainEdge(state.mainIno, name, attr)
	r.inheritMainMark(state.mainIno, attr.Ino)
	r.trackMainReceiptPin(ctx, attr.Ino)
	return attr, nil
}

func (r *Router) Symlink(ctx context.Context, parent uint64, name, target string) (inofs.Attr, error) {
	if err := inofs.ValidateName(name); err != nil {
		return inofs.Attr{}, err
	}
	state, err := r.prepareMainParentMutation(ctx, parent)
	if err != nil {
		return inofs.Attr{}, err
	}
	if state.realAncestor && name == state.nextName {
		return inofs.Attr{}, inofs.ErrExist
	}
	if r.main == nil {
		return inofs.Attr{}, inofs.ErrNoSys
	}
	attr, err := r.main.Symlink(ctx, state.mainIno, name, target)
	if err != nil {
		return inofs.Attr{}, r.observeMainError(err)
	}
	r.observeMainEdge(state.mainIno, name, attr)
	r.inheritMainMark(state.mainIno, attr.Ino)
	r.trackMainReceiptPin(ctx, attr.Ino)
	return attr, nil
}

func (r *Router) Link(ctx context.Context, ino, newParent uint64, newName string) (inofs.Attr, error) {
	if err := inofs.ValidateName(newName); err != nil {
		return inofs.Attr{}, err
	}
	dest, err := r.classifyParent(ctx, newParent)
	if err != nil {
		return inofs.Attr{}, err
	}
	if dest.kind == parentSynthetic {
		return inofs.Attr{}, inofs.ErrReadOnly
	}
	if r.mainReadOnly() {
		return inofs.Attr{}, inofs.ErrReadOnly
	}
	if dest.kind == parentMain {
		if err := r.guardMainInodeMutation(dest.mainIno); err != nil {
			return inofs.Attr{}, err
		}
	}
	if dest.kind == parentMain && dest.realAncestor && newName == dest.nextName {
		return inofs.Attr{}, inofs.ErrExist
	}
	if dest.kind == parentPublished {
		return inofs.Attr{}, inofs.ErrReadOnly
	}
	if inofs.IsPublishedIno(ino) {
		_, _, branch, ok := r.mappingSnapshot(ino)
		if !ok {
			return inofs.Attr{}, inofs.ErrStale
		}
		if branch == 0 {
			return inofs.Attr{}, inofs.ErrReadOnly
		}
		return inofs.Attr{}, inofs.ErrCrossDev
	}
	if err := r.guardMainInodeMutation(ino); err != nil {
		return inofs.Attr{}, err
	}
	if r.main == nil {
		return inofs.Attr{}, inofs.ErrNoSys
	}
	attr, err := r.main.Link(ctx, ino, dest.mainIno, newName)
	if err != nil {
		return inofs.Attr{}, r.observeMainError(err)
	}
	r.observeMainEdge(dest.mainIno, newName, attr)
	r.inheritMainMark(dest.mainIno, attr.Ino)
	r.trackMainReceiptPin(ctx, attr.Ino)
	return attr, nil
}

func (r *Router) Unlink(ctx context.Context, parent uint64, name string) error {
	if err := inofs.ValidateName(name); err != nil {
		return err
	}
	state, err := r.prepareMainParentMutation(ctx, parent)
	if err != nil {
		return err
	}
	if state.realAncestor && name == state.nextName {
		return inofs.ErrIsDir
	}
	if r.main == nil {
		return inofs.ErrNoSys
	}
	err = r.main.Unlink(ctx, state.mainIno, name)
	if err == nil {
		r.index.removeKey(state.mainIno, name)
	}
	return r.observeMainError(err)
}

func (r *Router) Rmdir(ctx context.Context, parent uint64, name string) error {
	if err := inofs.ValidateName(name); err != nil {
		return err
	}
	state, err := r.prepareMainParentMutation(ctx, parent)
	if err != nil {
		return err
	}
	if state.realAncestor && name == state.nextName {
		if b, ok := r.activeBindingSnapshot(); ok && state.depth+1 == len(b.components) {
			return inofs.ErrBusy
		}
		return inofs.ErrNotEmpty
	}
	if r.main == nil {
		return inofs.ErrNoSys
	}
	err = r.main.Rmdir(ctx, state.mainIno, name)
	if err == nil {
		r.index.removeKey(state.mainIno, name)
	}
	return r.observeMainError(err)
}

func (r *Router) Rename(ctx context.Context, oldParent uint64, oldName string, newParent uint64, newName string, flags uint32) error {
	if err := inofs.ValidateName(oldName); err != nil {
		return err
	}
	if err := inofs.ValidateName(newName); err != nil {
		return err
	}
	oldState, err := r.classifyParent(ctx, oldParent)
	if err != nil {
		return err
	}
	newState, err := r.classifyParent(ctx, newParent)
	if err != nil {
		return err
	}
	if oldState.kind == parentSynthetic || newState.kind == parentSynthetic {
		return inofs.ErrReadOnly
	}
	if r.mainReadOnly() {
		return inofs.ErrReadOnly
	}
	var markErr error
	for _, state := range []parentState{oldState, newState} {
		if state.kind != parentMain {
			continue
		}
		if err := r.guardMainInodeMutation(state.mainIno); err != nil {
			if markErr == nil || (errors.Is(err, inofs.ErrReadOnly) && !errors.Is(markErr, inofs.ErrReadOnly)) {
				markErr = err
			}
		}
	}
	if markErr != nil {
		return markErr
	}
	if oldState.kind == parentMain && oldState.realAncestor && oldName == oldState.nextName {
		return inofs.ErrBusy
	}
	if newState.kind == parentMain && newState.realAncestor && newName == newState.nextName {
		return inofs.ErrBusy
	}
	if oldState.kind == parentPublished || newState.kind == parentPublished {
		return inofs.ErrReadOnly
	}
	if r.main == nil {
		return inofs.ErrNoSys
	}
	srcIno, srcDir, srcNlink := r.index.source(oldState.mainIno, oldName)
	err = r.main.Rename(ctx, oldState.mainIno, oldName, newState.mainIno, newName, flags)
	if err != nil {
		return r.observeMainError(err)
	}
	r.index.removeKey(oldState.mainIno, oldName)
	r.index.removeKey(newState.mainIno, newName)
	if flags&inofs.RenameExchange == 0 && srcIno != 0 {
		r.index.record(newState.mainIno, newName, srcIno, srcDir, srcNlink)
		r.inheritMainMark(newState.mainIno, srcIno)
	}
	return nil
}

func (r *Router) ReadAt(ctx context.Context, ino uint64, off int64, dst []byte) (int, error) {
	if inofs.IsPublishedIno(ino) {
		_, t, branch, ok := r.mappingSnapshot(ino)
		if !ok {
			return 0, inofs.ErrStale
		}
		if branch == 0 {
			return 0, inofs.ErrIsDir
		}
		if err := t.ensureStarted(ctx); err != nil {
			return 0, err
		}
		return t.branch.ReadAt(ctx, branch, off, dst)
	}
	if r.main == nil {
		return 0, inofs.ErrNoSys
	}
	return r.main.ReadAt(ctx, ino, off, dst)
}

func (r *Router) WriteAt(ctx context.Context, ino uint64, off int64, data []byte) (int, error) {
	if inofs.IsPublishedIno(ino) {
		return 0, inofs.ErrReadOnly
	}
	if err := r.guardMainInodeMutation(ino); err != nil {
		return 0, err
	}
	if r.main == nil {
		return 0, inofs.ErrNoSys
	}
	n, err := r.main.WriteAt(ctx, ino, off, data)
	return n, r.observeMainError(err)
}

func (r *Router) Fsync(ctx context.Context, ino uint64, dataSync bool) error {
	if inofs.IsPublishedIno(ino) {
		return nil
	}
	if r.main == nil {
		return nil
	}
	return r.observeMainError(r.main.Fsync(ctx, ino, dataSync))
}

func (r *Router) FsyncDir(ctx context.Context, ino uint64) error {
	if inofs.IsPublishedIno(ino) {
		return nil
	}
	if r.main == nil {
		return nil
	}
	return r.observeMainError(r.main.FsyncDir(ctx, ino))
}

func (r *Router) Flush(ctx context.Context, ino uint64) error {
	if inofs.IsPublishedIno(ino) {
		return nil
	}
	if r.main == nil {
		return nil
	}
	return r.observeMainError(r.main.Flush(ctx, ino))
}

func (r *Router) StatFS(ctx context.Context) (inofs.StatFS, error) {
	if r.main == nil {
		return inofs.DefaultStatFS(), nil
	}
	return r.main.StatFS(ctx)
}
