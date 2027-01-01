//go:build !windows

package fuse

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sort"
	"strings"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/inofs"
	inofspublished "github.com/mem9-ai/drive9/pkg/inofs/extensions/published"
	"github.com/mem9-ai/drive9/pkg/mountcontrol"
	"github.com/mem9-ai/drive9/pkg/mountstate"
)

type fsBindingControlError struct {
	kind string
	err  error
}

func (e *fsBindingControlError) Error() string {
	if e == nil || e.err == nil {
		return "published fs binding error"
	}
	return e.err.Error()
}

func (e *fsBindingControlError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.err
}

func newFSBindingControlError(kind, format string, args ...any) error {
	return &fsBindingControlError{kind: kind, err: fmt.Errorf(format, args...)}
}

func fsBindingErrorKind(err error) string {
	var bindingErr *fsBindingControlError
	if errors.As(err, &bindingErr) {
		return bindingErr.kind
	}
	var controlErr *mountcontrol.FSBindingError
	if errors.As(err, &controlErr) {
		return controlErr.Kind
	}
	return ""
}

func loadPersistedFSBinding(ctx context.Context, scope string, cfg MountConfig) (*publishedBindingInput, error) {
	if scope == "" {
		return nil, nil
	}
	binding, err := mountstate.ReadFSBinding(scope)
	if err != nil {
		return nil, ExitStartupPermanentErr("read persisted published fs binding", err)
	}
	if binding == nil {
		return nil, nil
	}
	update := &mountcontrol.FSBindingUpdate{Path: binding.Path, FSID: binding.FSID}
	if err := verifyBindingCredential(ctx, cfg, update); err != nil {
		const detail = "verify persisted published fs binding"
		if fsBindingErrorKind(err) == "transient" {
			return nil, ExitStartupTransientErr(detail, err)
		}
		return nil, ExitStartupPermanentErr(detail, err)
	}
	return &publishedBindingInput{Path: binding.Path, FSID: binding.FSID}, nil
}

// Git sandboxes cannot list owner tokens. The prefix selects a proof protocol,
// never an authorization result. Bind still probes the actual v2 target.
func verifyBindingCredential(ctx context.Context, cfg MountConfig, update *mountcontrol.FSBindingUpdate) error {
	if cfg.Token == "" && strings.HasPrefix(cfg.APIKey, "d9gitmnt_") {
		if update.Path != "/.deps" || mountstate.ValidatePublishedFSID(update.FSID) != nil {
			return newFSBindingControlError("permanent", "Git dependencies require a valid FS at /.deps")
		}
		ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, http.MethodHead, strings.TrimRight(cfg.Server, "/")+"/v1/published-fs/"+update.FSID+"/v1/fs/", nil)
		if err != nil {
			return newFSBindingControlError("permanent", "invalid Git dependency endpoint")
		}
		req.Header.Set("Authorization", "Bearer "+cfg.APIKey)
		resp, err := http.DefaultTransport.RoundTrip(req)
		if err != nil {
			return newFSBindingControlError("transient", "Git dependency check failed")
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
			return newFSBindingControlError("transient", "Git dependency unavailable")
		}
		if resp.StatusCode != http.StatusOK || client.ValidateV2MetaPublishedHeader(resp.Header.Values(client.V2MetaPublishedFSIDHeader), update.FSID) != nil {
			return newFSBindingControlError("permanent", "Git dependency not authorized")
		}
		return nil
	}

	result := checkPublishedCredential(ctx, cfg)
	if result.scope == publishedScopeOwner {
		return nil
	}
	if result.transient {
		return &fsBindingControlError{kind: "transient", err: result.err}
	}
	if result.err == nil {
		return newFSBindingControlError("permanent", "published fs binding requires verified whole-drive owner credentials")
	}
	return &fsBindingControlError{kind: "permanent", err: result.err}
}

func classifyBindingProbeError(err error) error {
	if err == nil {
		return nil
	}
	var publishedErr *client.PublishedError
	if errors.As(err, &publishedErr) {
		switch publishedErr.Kind {
		case client.PublishedErrorTransient:
			return &fsBindingControlError{kind: "transient", err: err}
		case client.PublishedErrorUnsupported:
			return &fsBindingControlError{kind: "unsupported", err: err}
		default:
			return &fsBindingControlError{kind: "permanent", err: err}
		}
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return &fsBindingControlError{kind: "transient", err: err}
	}
	return &fsBindingControlError{kind: "conflict", err: err}
}

func classifyMainBindingError(action string, err error) error {
	if err == nil {
		return nil
	}
	var metaErr *client.V2MetaError
	if errors.As(err, &metaErr) {
		switch {
		case metaErr.StatusCode == 401 || metaErr.StatusCode == 403:
			return &fsBindingControlError{kind: "permanent", err: fmt.Errorf("%s: %w", action, err)}
		case metaErr.StatusCode == 429 || metaErr.StatusCode >= 500:
			return &fsBindingControlError{kind: "transient", err: fmt.Errorf("%s: %w", action, err)}
		}
	}
	if errors.Is(err, inofs.ErrAccess) {
		return &fsBindingControlError{kind: "permanent", err: fmt.Errorf("%s: %w", action, err)}
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return &fsBindingControlError{kind: "transient", err: fmt.Errorf("%s: %w", action, err)}
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return &fsBindingControlError{kind: "transient", err: fmt.Errorf("%s: %w", action, err)}
	}
	return &fsBindingControlError{kind: "conflict", err: fmt.Errorf("%s: %w", action, err)}
}

func bindingFromState(path, fsid string, bound bool) *mountcontrol.FSBinding {
	if !bound {
		return nil
	}
	return &mountcontrol.FSBinding{Path: path, FSID: fsid}
}

func (s *mountViewSwitch) liveMainBindingRuntimeLocked() (*v2RuntimeFS, error) {
	if s == nil || s.current == nil || s.current.stopped {
		return nil, newFSBindingControlError("conflict", "mount is not ready")
	}
	rfs := s.current.runtimeFS()
	if rfs == nil || rfs.Unmounted() || rfs.ShutdownRequested() {
		return nil, newFSBindingControlError("conflict", "mount is shutting down or unmounted")
	}
	if mv, ok := s.notifier.(*mountView); ok && mv.server.Load() != nil && !mv.ready.Load() {
		return nil, newFSBindingControlError("conflict", "mount is not ready")
	}
	if s.journal == nil {
		return nil, newFSBindingControlError("conflict", "mount switch state is unavailable")
	}
	snap := s.journal.Snapshot()
	if s.journal.Uncertain() || snap.Pending != nil || s.recoveringPaused.Load() {
		return nil, newFSBindingControlError("conflict", "mount view is recovering or has a pending switch")
	}
	if s.current.binding.LayerID != "" || snap.Binding.LayerID != "" {
		return nil, newFSBindingControlError("unsupported", "published fs bindings require the main view")
	}
	v2, ok := rfs.(*v2RuntimeFS)
	if !ok || v2.publishedFS == nil {
		return nil, newFSBindingControlError("unsupported", "mount does not use the v2 main runtime")
	}
	return v2, nil
}

func (s *mountViewSwitch) captureMainBindingLocked() (*v2RuntimeFS, *mountRuntime, uint64, string, string, bool, error) {
	v2, err := s.liveMainBindingRuntimeLocked()
	if err != nil {
		return nil, nil, 0, "", "", false, err
	}
	path, fsid, bound := v2.publishedFS.ActiveBinding()
	return v2, s.current, s.journal.Snapshot().Generation, path, fsid, bound, nil
}

func (s *mountViewSwitch) recheckMainBindingLocked(
	expectedRuntime *mountRuntime,
	expectedV2 *v2RuntimeFS,
	expectedGeneration uint64,
	expectedPath, expectedFSID string,
	expectedTarget *inofspublished.Target,
	expectBound bool,
) error {
	if expectedRuntime == nil || s.current != expectedRuntime {
		return newFSBindingControlError("conflict", "mount runtime changed during fs binding operation")
	}
	v2, err := s.liveMainBindingRuntimeLocked()
	if err != nil {
		return err
	}
	if expectedV2 != nil && v2 != expectedV2 {
		return newFSBindingControlError("conflict", "mount runtime changed during fs binding operation")
	}
	if s.journal.Snapshot().Generation != expectedGeneration {
		return newFSBindingControlError("conflict", "mount view generation changed during fs binding operation")
	}
	path, fsid, bound := v2.publishedFS.ActiveBinding()
	if bound != expectBound || expectBound && (path != expectedPath || fsid != expectedFSID) {
		return newFSBindingControlError("conflict", "published fs binding changed during fs binding operation")
	}
	if expectBound {
		if expectedTarget == nil || v2.publishedFS.ActiveTarget() != expectedTarget {
			return newFSBindingControlError("conflict", "published fs target changed during fs binding operation")
		}
	} else if v2.publishedFS.ActiveTarget() != nil {
		return newFSBindingControlError("conflict", "published fs binding changed during fs binding operation")
	}
	return nil
}

func (s *mountViewSwitch) probePublishedBinding(ctx context.Context, router *inofspublished.Router, fsid string) error {
	if router == nil {
		return newFSBindingControlError("conflict", "published router is unavailable")
	}
	target, err := router.NewTarget(inofspublished.TargetSpec{FSID: fsid})
	if err != nil {
		return newFSBindingControlError("conflict", "create published target for probe: %v", err)
	}
	defer func() { _ = router.DiscardTarget(context.Background(), target) }()
	if err := target.Probe(ctx); err != nil {
		return classifyBindingProbeError(err)
	}
	return nil
}

func (s *mountViewSwitch) pathPolicies(ctx context.Context, req mountcontrol.DrainRequest) (*mountcontrol.FSBinding, []mountcontrol.PathPolicy, error) {
	if err := req.ValidatePolicyPaths(); err != nil {
		return nil, nil, newFSBindingControlError("conflict", "%v", err)
	}
	if s.toolScopeKey == "" {
		return nil, nil, newFSBindingControlError("unsupported", "mount state scope is unavailable")
	}
	// Capture binding and immutable policy together. Matching needs neither inode pins nor admission.
	s.mu.Lock()
	v2, _, _, path, id, bound, err := s.captureMainBindingLocked()
	s.mu.Unlock()
	if err != nil {
		return nil, nil, err
	}
	results := make([]mountcontrol.PathPolicy, len(req.Paths))
	for i, p := range req.Paths {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		published := bound && bindingContains(path, p)
		local := !published && v2.localize.UnconditionallyLocal(p)
		results[i] = mountcontrol.PathPolicy{Path: p, LocalOnly: &local}
	}
	return bindingFromState(path, id, bound), results, nil
}

func (s *mountViewSwitch) fsBindings(ctx context.Context, update *mountcontrol.FSBindingUpdate) (*mountcontrol.FSBinding, error) {
	if s == nil {
		return nil, newFSBindingControlError("unsupported", "mount view is unavailable")
	}
	if err := update.Validate(); err != nil {
		return nil, newFSBindingControlError("conflict", "%v", err)
	}
	scope := s.toolScopeKey
	if scope == "" {
		return nil, newFSBindingControlError("unsupported", "mount state scope is unavailable")
	}

	s.mu.Lock()
	v2, liveRuntime, generation, livePath, liveFSID, liveBound, err := s.captureMainBindingLocked()
	if err != nil {
		s.mu.Unlock()
		return nil, err
	}
	liveTarget := v2.publishedFS.ActiveTarget()
	if update == nil {
		s.mu.Unlock()
		return bindingFromState(livePath, liveFSID, liveBound), nil
	}

	if update.FSID != "" {
		if liveBound {
			if livePath != update.Path || liveFSID != update.FSID {
				s.mu.Unlock()
				return nil, newFSBindingControlError("conflict", "mount already has a published fs binding at %q; unbind it first", livePath)
			}
			s.mu.Unlock()
			if err := verifyBindingCredential(ctx, s.cfg, update); err != nil {
				return nil, err
			}
			if err := s.probePublishedBinding(ctx, v2.publishedFS, update.FSID); err != nil {
				return nil, err
			}
			s.mu.Lock()
			err := s.recheckMainBindingLocked(liveRuntime, v2, generation, update.Path, update.FSID, liveTarget, true)
			s.mu.Unlock()
			if err != nil {
				return nil, err
			}
			return &mountcontrol.FSBinding{Path: update.Path, FSID: update.FSID}, nil
		}

		s.mu.Unlock()
		if err := verifyBindingCredential(ctx, s.cfg, update); err != nil {
			return nil, err
		}
		target, err := v2.publishedFS.NewTarget(inofspublished.TargetSpec{FSID: update.FSID})
		if err != nil {
			return nil, newFSBindingControlError("conflict", "create published target: %v", err)
		}
		discard := true
		defer func() {
			if discard {
				_ = v2.publishedFS.DiscardTarget(context.Background(), target)
			}
		}()
		if err := target.Probe(ctx); err != nil {
			return nil, classifyBindingProbeError(err)
		}
		s.mu.Lock()
		binding, activated, err := s.commitBindLocked(ctx, scope, v2, liveRuntime, generation, update, target)
		s.mu.Unlock()
		discard = !activated
		return binding, err
	}

	if !liveBound || livePath != update.Path {
		s.mu.Unlock()
		return nil, newFSBindingControlError("conflict", "no published fs binding at %q", update.Path)
	}
	if liveFSID != update.ExpectedFSID {
		s.mu.Unlock()
		return nil, newFSBindingControlError("conflict", "published fs binding at %q is %q, not %q", update.Path, liveFSID, update.ExpectedFSID)
	}
	binding, err := s.commitUnbindLocked(ctx, scope, v2, liveRuntime, generation, update.Path, update.ExpectedFSID, liveTarget)
	s.mu.Unlock()
	return binding, err
}

func (s *mountViewSwitch) commitBindLocked(
	ctx context.Context,
	scope string,
	v2 *v2RuntimeFS,
	liveRuntime *mountRuntime,
	generation uint64,
	update *mountcontrol.FSBindingUpdate,
	target *inofspublished.Target,
) (*mountcontrol.FSBinding, bool, error) {
	if err := s.recheckMainBindingLocked(liveRuntime, v2, generation, "", "", nil, false); err != nil {
		return nil, false, err
	}
	if s.adapter == nil {
		return nil, false, newFSBindingControlError("conflict", "mount admission is unavailable")
	}
	pause, err := s.adapter.admission.pause()
	if err != nil {
		return nil, false, newFSBindingControlError("conflict", "pause mount admission: %v", err)
	}
	resumed := false
	defer func() {
		if !resumed {
			_ = pause.resume()
		}
	}()
	if err := pause.wait(ctx); err != nil {
		return nil, false, newFSBindingControlError("conflict", "wait for in-flight FUSE requests: %v", err)
	}

	plan, err := v2.publishedFS.ResolveBindingPath(ctx, update.Path)
	if err != nil {
		return nil, false, classifyMainBindingError("resolve binding path", err)
	}
	if err := v2.publishedFS.CheckBindBusy(ctx, update.Path); err != nil {
		if errors.Is(err, inofs.ErrBusy) {
			return nil, false, newFSBindingControlError("busy", "binding path %q has pending writes: %v", update.Path, err)
		}
		return nil, false, newFSBindingControlError("conflict", "check binding busy: %v", err)
	}

	invalidation, staleDirs := v2.bindingCachePlan(update.Path, plan.RealAncestorInodes(), nil)
	if err := invalidation.invalidate(ctx, s.notifier); err != nil {
		return nil, false, newFSBindingControlError("conflict", "invalidate mount cache: %v", err)
	}
	v2.MarkDirsStale(staleDirs)

	activated := false
	for {
		commitErr := pause.atIdle(ctx, func() error {
			if err := s.recheckMainBindingLocked(liveRuntime, v2, generation, "", "", nil, false); err != nil {
				return err
			}
			if err := v2.publishedFS.CheckBindBusy(ctx, update.Path); err != nil {
				return err
			}
			if err := mountstate.WriteFSBinding(scope, mountstate.FSBinding{Path: update.Path, FSID: update.FSID}); err != nil {
				return newFSBindingControlError("conflict", "persist published fs binding: %v", err)
			}
			if err := v2.publishedFS.ActivateBindingPlan(target, plan); err != nil {
				if rerr := mountstate.RemoveFSBinding(scope); rerr != nil {
					return newFSBindingControlError("conflict", "activate published fs binding: %v (rollback state: %v)", err, rerr)
				}
				return newFSBindingControlError("conflict", "activate published fs binding: %v", err)
			}
			activated = true
			return nil
		})
		if commitErr == errViewCallbacksActive {
			if err := pause.wait(ctx); err != nil {
				return nil, activated, newFSBindingControlError("conflict", "wait for cleanup callbacks: %v", err)
			}
			continue
		}
		if commitErr != nil {
			if errors.Is(commitErr, inofs.ErrBusy) {
				return nil, activated, newFSBindingControlError("busy", "binding path %q has pending writes: %v", update.Path, commitErr)
			}
			var typed *fsBindingControlError
			if errors.As(commitErr, &typed) {
				return nil, activated, typed
			}
			return nil, activated, newFSBindingControlError("conflict", "commit published fs binding: %v", commitErr)
		}
		break
	}
	if err := pause.resume(); err != nil {
		return nil, activated, newFSBindingControlError("conflict", "resume mount admission: %v", err)
	}
	resumed = true
	return &mountcontrol.FSBinding{Path: update.Path, FSID: update.FSID}, activated, nil
}

func (s *mountViewSwitch) commitUnbindLocked(
	ctx context.Context,
	scope string,
	v2 *v2RuntimeFS,
	liveRuntime *mountRuntime,
	generation uint64,
	path, fsid string,
	liveTarget *inofspublished.Target,
) (*mountcontrol.FSBinding, error) {
	if err := s.recheckMainBindingLocked(liveRuntime, v2, generation, path, fsid, liveTarget, true); err != nil {
		return nil, err
	}
	if s.adapter == nil {
		return nil, newFSBindingControlError("conflict", "mount admission is unavailable")
	}
	pause, err := s.adapter.admission.pause()
	if err != nil {
		return nil, newFSBindingControlError("conflict", "pause mount admission: %v", err)
	}
	resumed := false
	defer func() {
		if !resumed {
			_ = pause.resume()
		}
	}()
	if err := pause.wait(ctx); err != nil {
		return nil, newFSBindingControlError("conflict", "wait for in-flight FUSE requests: %v", err)
	}

	projectedPath, projectedFSID, ancestorInos, rootIno, ok := v2.publishedFS.ActiveProjectionInodes()
	if !ok || projectedPath != path || projectedFSID != fsid {
		return nil, newFSBindingControlError("conflict", "published fs binding disappeared before unbind")
	}
	var extraP []uint64
	if rootIno != 0 {
		extraP = []uint64{rootIno}
	}
	invalidation, staleDirs := v2.bindingCachePlan(path, ancestorInos, extraP)
	if err := invalidation.invalidate(ctx, s.notifier); err != nil {
		return nil, newFSBindingControlError("conflict", "invalidate mount cache: %v", err)
	}
	v2.MarkDirsStale(staleDirs)

	var retired *inofspublished.Target
	for {
		commitErr := pause.atIdle(ctx, func() error {
			if err := s.recheckMainBindingLocked(liveRuntime, v2, generation, path, fsid, liveTarget, true); err != nil {
				return err
			}
			if err := mountstate.RemoveFSBinding(scope); err != nil {
				return newFSBindingControlError("conflict", "remove published fs binding state: %v", err)
			}
			retired = v2.publishedFS.UnbindDeferred()
			return nil
		})
		if commitErr == errViewCallbacksActive {
			if err := pause.wait(ctx); err != nil {
				return nil, newFSBindingControlError("conflict", "wait for cleanup callbacks: %v", err)
			}
			continue
		}
		if commitErr != nil {
			var typed *fsBindingControlError
			if errors.As(commitErr, &typed) {
				return nil, typed
			}
			return nil, newFSBindingControlError("conflict", "commit published fs unbind: %v", commitErr)
		}
		break
	}
	resumeErr := pause.resume()
	if resumeErr == nil {
		resumed = true
	}
	if retired != nil {
		v2.publishedFS.FinishRetiredTargetClose(retired)
	}
	if resumeErr != nil {
		return nil, newFSBindingControlError("conflict", "resume mount admission: %v", resumeErr)
	}
	return nil, nil
}

// bindingCachePlan builds the local kernel invalidation set for path and the
// adapter directory streams that must reload their merged namespace. The
// binding path's own P inode is invalidated but never marked as a stale dir
// stream, preserving old Main/P and retired Published directory handles.
func (v *v2RuntimeFS) bindingCachePlan(path string, extraAncestorInos, extraPInos []uint64) (viewCacheInvalidation, []uint64) {
	inoSet := map[uint64]struct{}{gofuse.FUSE_ROOT_ID: {}}
	staleSet := map[uint64]struct{}{gofuse.FUSE_ROOT_ID: {}}
	entrySet := make(map[viewCacheEntry]struct{})
	for _, ino := range extraAncestorInos {
		if ino > inofs.RootIno {
			inoSet[ino] = struct{}{}
			staleSet[ino] = struct{}{}
		}
	}
	for _, ino := range extraPInos {
		if ino > inofs.RootIno {
			inoSet[ino] = struct{}{}
		}
	}

	reverse := make(map[viewCacheEntry][]uint64)
	if v != nil {
		v.refMu.Lock()
		for child, entries := range v.kernelEntries {
			if child <= inofs.RootIno {
				continue
			}
			for entry := range entries {
				reverse[entry] = append(reverse[entry], child)
			}
		}
		v.refMu.Unlock()
	}

	components := strings.Split(strings.TrimPrefix(path, "/"), "/")
	parents := map[uint64]struct{}{gofuse.FUSE_ROOT_ID: {}}
	for i, component := range components {
		if component == "" || len(parents) == 0 {
			break
		}
		nextParents := make(map[uint64]struct{})
		for parent := range parents {
			inoSet[parent] = struct{}{}
			entry := viewCacheEntry{parent: parent, name: component}
			entrySet[entry] = struct{}{}
			children := reverse[entry]
			sort.Slice(children, func(a, b int) bool { return children[a] < children[b] })
			for _, child := range children {
				inoSet[child] = struct{}{}
				if i < len(components)-1 {
					staleSet[child] = struct{}{}
					nextParents[child] = struct{}{}
				}
			}
		}
		parents = nextParents
	}

	plan := viewCacheInvalidation{
		inodes:  make([]uint64, 0, len(inoSet)),
		entries: make([]viewCacheEntry, 0, len(entrySet)),
	}
	for ino := range inoSet {
		plan.inodes = append(plan.inodes, ino)
	}
	for entry := range entrySet {
		plan.entries = append(plan.entries, entry)
	}
	sort.Slice(plan.inodes, func(i, j int) bool { return plan.inodes[i] < plan.inodes[j] })
	sort.Slice(plan.entries, func(i, j int) bool {
		a, b := plan.entries[i], plan.entries[j]
		return a.parent < b.parent || a.parent == b.parent && a.name < b.name
	})
	staleDirs := make([]uint64, 0, len(staleSet))
	for ino := range staleSet {
		staleDirs = append(staleDirs, ino)
	}
	sort.Slice(staleDirs, func(i, j int) bool { return staleDirs[i] < staleDirs[j] })
	return plan, staleDirs
}
