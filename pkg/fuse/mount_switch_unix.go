//go:build !windows

package fuse

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/mountcontrol"
	"github.com/mem9-ai/drive9/pkg/mountstate"
	"github.com/mem9-ai/drive9/pkg/viewprotocol"
)

type mountViewSwitch struct {
	mu              sync.Mutex
	goos            string
	cfg             MountConfig
	baseClient      *client.Client
	remoteRoot      string
	actorID         string
	journalPath     string
	bindingScopeKey string
	journal         *mountstate.SwitchJournal
	adapter         *viewRequestFS
	current         *mountRuntime
	notifier        viewCacheNotifier
	fence           func(context.Context) error
	timing          layerLeaseTiming
	buildRuntime    func(context.Context, mountstate.SwitchBinding, *layerMountBinding) (*mountRuntime, error)
	onSwitchDone    func(mountstate.SwitchBinding)

	pendingPause     *viewPause
	pendingPlan      viewCacheInvalidation
	pendingLease     *layerMountBinding
	pendingTarget    *mountRuntime
	pendingInstalled bool
	outgoingStopped  bool
	recoveringPaused atomic.Bool

	asyncUnbindMu      sync.Mutex
	asyncUnbindRunning bool
	asyncUnbindStopped bool
	asyncUnbindStop    chan struct{}
	asyncUnbindWg      sync.WaitGroup
}

func (s *mountViewSwitch) supported() bool {
	if s == nil {
		return false
	}
	goos := s.goos
	if goos == "" {
		goos = runtime.GOOS
	}
	return goos == "linux"
}

func (s *mountViewSwitch) currentRuntime() *mountRuntime {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.current
}

func (s *mountViewSwitch) fsBindings(ctx context.Context, update *mountcontrol.FSBindingUpdate) (map[string]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	f := s.current.fs
	if f.bindings == nil {
		return nil, errors.New("mount does not support Published FS bindings")
	}
	var selection map[string]string
	var next publishedBindings
	var path, fsID, before string
	var sameID bool
	for verified := false; ; verified = true {
		if s.current.fs != f || s.current.stopped || f.shutdownRequested.Load() {
			return nil, syscall.ESTALE
		}
		if s.journal != nil && s.journal.Uncertain() {
			return nil, mountstate.ErrSwitchUncertain
		}
		if s.recoveringPaused.Load() || s.journal != nil && s.journal.Snapshot().Pending != nil {
			return nil, mountstate.ErrSwitchPending
		}
		current := *f.bindings.Load()
		selection = make(map[string]string, len(current))
		for path, boundFS := range current {
			selection[path] = boundFS.fsID
		}
		if update == nil {
			return selection, nil
		}
		path, fsID = update.Path, update.FSID
		if canon, err := viewprotocol.CanonicalizeViewPath(path); err != nil || canon != path || path == "/" {
			return nil, fmt.Errorf("invalid Published FS binding path %q", path)
		}
		before = selection[path]
		if verified && sameID && before != fsID {
			// A same-ID probe is an idempotent confirmation, not permission to
			// recreate a binding that another actor removed (or replaced)
			// while the root HEAD was in flight. Fail and leave the live map
			// alone instead of re-applying the old selection.
			return nil, fmt.Errorf("published FS binding conflict at %q: binding changed during root validation (current fs is %q)", path, before)
		}
		if fsID != "" {
			if update.ExpectedFSID != "" {
				return nil, fmt.Errorf("bind must not carry expected_fs_id")
			}
			if before == fsID {
				// Same-ID binds are idempotent only after a fresh root probe
				// and a post-probe recheck of the live mapping.
				if verified {
					return selection, nil
				}
				sameID = true
			} else if before != "" {
				return nil, fmt.Errorf("published FS binding conflict at %q: current fs is %q; unbind before binding another version", path, before)
			}
		} else {
			if before == "" {
				return nil, fmt.Errorf("no Published FS is bound at %q", path)
			}
			if update.ExpectedFSID == "" || before != update.ExpectedFSID {
				return nil, fmt.Errorf("published FS binding conflict at %q: current fs is %q", path, before)
			}
		}
		if fsID != "" {
			selection[path] = fsID
		} else {
			delete(selection, path)
		}
		var err error
		next, err = makePublishedBindings(s.baseClient, selection, current)
		if err != nil {
			return nil, err
		}
		if fsID == "" || verified {
			break
		}
		// Keep queries and drain available during the remote probe. Rebuild
		// against the live selection before committing, including sibling edits.
		s.mu.Unlock()
		if len(current) == 0 && verifyPublishedCredential(ctx, s.cfg) != publishedScopeOwner {
			err = errors.New("published FS bindings require verified whole-drive credentials")
		} else {
			err = next[path].verifyRoot(ctx)
		}
		s.mu.Lock()
		if err != nil {
			return nil, err
		}
	}
	top := f.bindingRefreshTop(path, next)
	pause, err := s.adapter.admission.pausePath(path, top)
	if err != nil {
		return nil, err
	}
	defer func() { _ = pause.resume() }()
	if err := pause.wait(ctx); err != nil {
		return nil, err
	}
	checkWrites := func() error {
		if fsID != "" && before == "" && s.current.hasBindingWrites(path) {
			return fmt.Errorf("published FS binding conflict at %q: %w", path, syscall.EBUSY)
		}
		return nil
	}
	if err := checkWrites(); err != nil {
		return nil, err
	}
	// An already admitted rename may have removed a real parent while
	// draining. Do not commit with a narrower fence than the projection.
	if top != f.bindingRefreshTop(path, next) {
		return nil, syscall.EBUSY
	}
	plan, retired := f.preparePathRefresh(path, top)
	if err := plan.invalidate(ctx, s.notifier); err != nil {
		return nil, err
	}
	commit := func() error {
		if err := checkWrites(); err != nil {
			return err
		}
		if err := mountstate.WritePublishedFSBindings(s.bindingScopeKey, selection); err != nil {
			return err
		}
		f.bindings.Store(&next)
		return nil
	}
	if fsID != "" && before == "" {
		// Invalidation can trigger FORGET or RELEASE after the first wait.
		// Only wait if atIdle didn't enter commit. A real write conflict is final.
		for {
			err = pause.atIdle(ctx, commit)
			if err != errViewCallbacksActive {
				break
			}
			if err := pause.wait(ctx); err != nil {
				return nil, err
			}
		}
	} else if err = ctx.Err(); err == nil {
		err = commit()
	}
	if err != nil {
		return nil, err
	}
	f.refreshPathCaches(path, top, retired)
	return selection, nil
}

func (s *mountViewSwitch) executeUnbind(ctx context.Context, item mountstate.PendingUnbind) error {
	callCtx, cancel := context.WithTimeout(ctx, s.leaseCallTimeout())
	defer cancel()
	_, err := s.baseClient.UnbindLayerMount(callCtx, item.LayerID, client.LayerMountUnbindRequest{
		MountID:     item.MountID,
		Kind:        item.Kind,
		OperationID: item.OperationID,
		Fence:       item.Fence,
	})
	if client.IsNotFound(err) {
		return nil
	}
	return err
}

func (s *mountViewSwitch) leaseCallTimeout() time.Duration {
	if s.timing.callTimeout > 0 {
		return s.timing.callTimeout
	}
	return defaultLayerLeaseCallTimeout
}

func (s *mountViewSwitch) drainPendingUnbindsLocked(ctx context.Context) error {
	return s.journal.DrainPendingUnbinds(ctx, s.executeUnbind)
}

func (s *mountViewSwitch) stopAsyncUnbinds() {
	s.asyncUnbindMu.Lock()
	if !s.asyncUnbindStopped {
		s.asyncUnbindStopped = true
		if s.asyncUnbindStop == nil {
			s.asyncUnbindStop = make(chan struct{})
		}
		close(s.asyncUnbindStop)
	}
	s.asyncUnbindMu.Unlock()
	s.asyncUnbindWg.Wait()
}

func (s *mountViewSwitch) kickAsyncDrainUnbinds() {
	s.asyncUnbindMu.Lock()
	if s.asyncUnbindStopped || s.asyncUnbindRunning {
		s.asyncUnbindMu.Unlock()
		return
	}
	if s.asyncUnbindStop == nil {
		s.asyncUnbindStop = make(chan struct{})
	}
	stopCh := s.asyncUnbindStop
	s.asyncUnbindRunning = true
	s.asyncUnbindWg.Add(1)
	s.asyncUnbindMu.Unlock()

	go func() {
		defer s.asyncUnbindWg.Done()
		defer func() {
			s.asyncUnbindMu.Lock()
			s.asyncUnbindRunning = false
			s.asyncUnbindMu.Unlock()
		}()
		for attempt := 0; attempt < 5; attempt++ {
			select {
			case <-stopCh:
				return
			default:
			}
			s.mu.Lock()
			if s.journal == nil || s.journal.Uncertain() {
				s.mu.Unlock()
				return
			}
			items := s.journal.Snapshot().PendingUnbinds
			s.mu.Unlock()
			if len(items) == 0 {
				return
			}
			allDone := true
			for _, item := range items {
				callCtx, cancel := context.WithTimeout(context.Background(), s.leaseCallTimeout())
				watchDone := make(chan struct{})
				go func() {
					select {
					case <-stopCh:
						cancel()
					case <-watchDone:
					}
				}()
				uerr := s.executeUnbind(callCtx, item)
				close(watchDone)
				cancel()
				if uerr != nil {
					allDone = false
					continue
				}
				s.mu.Lock()
				if s.journal == nil || s.journal.Uncertain() {
					s.mu.Unlock()
					return
				}
				if aerr := s.journal.AppendUnbindDone(item); aerr != nil {
					s.mu.Unlock()
					return
				}
				s.mu.Unlock()
			}
			if allDone {
				s.mu.Lock()
				empty := s.journal == nil || len(s.journal.Snapshot().PendingUnbinds) == 0
				s.mu.Unlock()
				if empty {
					return
				}
			}
			select {
			case <-stopCh:
				return
			case <-time.After(500 * time.Millisecond):
			}
		}
	}()
}

func (s *mountViewSwitch) query(req mountcontrol.SwitchRequest) mountcontrol.SwitchResponse {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := req.Validate(); err != nil {
		return switchErrResp(req, viewprotocol.CodeInvalidArgument, "INVALID", err)
	}
	if s.journal.Uncertain() {
		return switchErrResp(req, mountcontrol.CodeSwitchRecovering, "RECOVERING", mountstate.ErrSwitchUncertain)
	}
	snap := s.journal.Snapshot()
	if req.MountID != snap.MountID {
		return switchErrResp(req, viewprotocol.CodeConflict, "CONFLICT", errors.New("mount incarnation mismatch"))
	}
	prior, ok := s.journal.Operation(req.OperationID)
	if !ok {
		return switchErrResp(req, viewprotocol.CodeLayerNotFound, "NOT_FOUND", fmt.Errorf("switch operation %q not found", req.OperationID))
	}
	if prior.State == mountstate.SwitchTargetRevoked {
		return mountcontrol.SwitchResponse{
			MountID:     snap.MountID,
			OperationID: req.OperationID,
			Receipt:     &prior,
			Code:        mountcontrol.CodeSwitchTargetRevoked,
			ErrorKind:   "TARGET_REVOKED",
			Error:       "target layer or lease was revoked",
		}
	}
	return mountcontrol.SwitchResponse{
		MountID:     snap.MountID,
		OperationID: req.OperationID,
		Receipt:     &prior,
	}
}

func (s *mountViewSwitch) drain(ctx context.Context) mountcontrol.DrainResponse {
	resp := mountcontrol.NewDrainResponse("", time.Now().UTC())
	if !s.mu.TryLock() {
		resp.Fail("BUSY", "", errors.New("mount switch in progress"))
		resp.Finish(time.Now().UTC())
		return resp
	}
	defer s.mu.Unlock()
	if s.journal.Uncertain() {
		resp.Fail("RECOVERING", "", mountstate.ErrSwitchUncertain)
		resp.Finish(time.Now().UTC())
		return resp
	}
	snap := s.journal.Snapshot()
	if snap.Pending != nil {
		if snap.Pending.State == mountstate.SwitchTargetRevoked {
			// Outgoing view was 100% drained prior to Decide and ordinary FUSE
			// stayed closed with zero new writes (v36 §6.3 #4 umount path).
			resp.Finish(time.Now().UTC())
			return resp
		}
		resp.Fail("RECOVERING", "", mountstate.ErrSwitchPending)
		resp.Finish(time.Now().UTC())
		return resp
	}
	if s.recoveringPaused.Load() {
		resp.Finish(time.Now().UTC())
		return resp
	}
	return s.current.fs.Drain(ctx)
}

// A lifecycle probe never grants a lease. Keep I/O outside the idle callback.
func (s *mountViewSwitch) switchReady(ctx context.Context) bool {
	return s.cfg.ReadOnly || s.cfg.writeState.refresh(ctx, s.baseClient)
}

func (s *mountViewSwitch) apply(ctx context.Context, req mountcontrol.SwitchRequest) mountcontrol.SwitchResponse {
	s.mu.Lock()
	defer s.mu.Unlock()

	if err := req.Validate(); err != nil {
		return switchErrResp(req, viewprotocol.CodeInvalidArgument, "INVALID", err)
	}
	if s.journal.Uncertain() {
		return switchErrResp(req, mountcontrol.CodeSwitchRecovering, "RECOVERING", mountstate.ErrSwitchUncertain)
	}
	snap := s.journal.Snapshot()
	if req.MountID != snap.MountID {
		return switchErrResp(req, viewprotocol.CodeConflict, "CONFLICT", errors.New("mount incarnation mismatch"))
	}
	if !s.supported() {
		return switchErrResp(req, mountcontrol.CodeSwitchUnsupported, "UNSUPPORTED", mountcontrol.ErrSwitchUnsupported)
	}
	isMain, layerRef, _ := req.NormalizedTarget()
	if !isMain && s.cfg.fsBindings != nil && len(*s.cfg.fsBindings.Load()) != 0 {
		return switchErrResp(req, mountcontrol.CodeSwitchUnsupported, "UNSUPPORTED", errors.New("published FS bindings require the main view"))
	}

	if prior, ok := s.journal.Operation(req.OperationID); ok {
		if prior.FromGeneration != req.ExpectedGeneration || req.Recover != prior.Recovery {
			return switchErrResp(req, viewprotocol.CodeConflict, "CONFLICT", mountstate.ErrSwitchConflict)
		}
		matched, matchErr := s.targetMatchesReplay(ctx, isMain, layerRef, prior)
		if matchErr != nil {
			return switchErrResp(req, mountcontrol.CodeSwitchRecovering, "RECOVERING", matchErr)
		}
		if !matched {
			return switchErrResp(req, viewprotocol.CodeConflict, "CONFLICT", mountstate.ErrSwitchConflict)
		}
		if prior.State == mountstate.SwitchTargetRevoked {
			return mountcontrol.SwitchResponse{MountID: snap.MountID, OperationID: req.OperationID, Receipt: &prior, Code: mountcontrol.CodeSwitchTargetRevoked, ErrorKind: "TARGET_REVOKED", Error: "target layer or lease was revoked"}
		}
		if prior.State == mountstate.SwitchRecovering && snap.Pending != nil && snap.Pending.OperationID == req.OperationID {
			return s.finishPendingLocked(ctx, req.OperationID)
		}
		if prior.State == mountstate.SwitchDone {
			return mountcontrol.SwitchResponse{MountID: snap.MountID, OperationID: req.OperationID, Receipt: &prior}
		}
		return switchErrResp(req, viewprotocol.CodeConflict, "CONFLICT", mountstate.ErrSwitchConflict)
	}

	recoveringFromRevoked := s.recoveringPaused.Load()
	if req.Recover {
		if snap.Pending != nil {
			if snap.Pending.State != mountstate.SwitchTargetRevoked {
				return switchErrResp(req, viewprotocol.CodeConflict, "CONFLICT", mountstate.ErrSwitchNotRevoked)
			}
			if req.ExpectedGeneration != snap.Generation {
				return switchErrResp(req, viewprotocol.CodeConflict, "CONFLICT", fmt.Errorf("expected_generation %d != current %d", req.ExpectedGeneration, snap.Generation))
			}
			if !s.switchReady(ctx) {
				return classifyPreDecisionError(req, syscall.EBUSY)
			}
			if s.pendingPause == nil {
				p, perr := s.adapter.admission.pause()
				if perr != nil {
					return switchErrResp(req, mountcontrol.CodeSwitchRecovering, "RECOVERING", perr)
				}
				s.pendingPause = p
			}
			if s.pendingLease != nil {
				s.pendingLease.StopRenew()
				s.pendingLease = nil
			}
			if s.current != nil && s.current.layerLease != nil {
				s.current.layerLease.StopRenew()
			}
			if s.pendingTarget != nil {
				if s.pendingInstalled {
					s.current = s.pendingTarget
					s.pendingTarget = nil
					s.pendingInstalled = false
					s.outgoingStopped = false
				} else {
					if serr := s.pendingTarget.stop(ctx); serr != nil {
						return switchErrResp(req, mountcontrol.CodeSwitchRecovering, "RECOVERING", serr)
					}
					s.pendingTarget = nil
				}
			}
			s.pendingInstalled = false
			if _, aerr := s.journal.AbortPendingForRecover(snap.Pending.OperationID); aerr != nil {
				if errors.Is(aerr, mountstate.ErrSwitchUncertain) {
					return switchErrResp(req, mountcontrol.CodeSwitchRecovering, "RECOVERING", aerr)
				}
				return switchErrResp(req, viewprotocol.CodeConflict, "CONFLICT", aerr)
			}
			s.recoveringPaused.Store(true)
			recoveringFromRevoked = true
			snap = s.journal.Snapshot()
		} else if !recoveringFromRevoked {
			return switchErrResp(req, viewprotocol.CodeConflict, "CONFLICT", mountstate.ErrSwitchNotRevoked)
		}
	} else if snap.Pending != nil || recoveringFromRevoked {
		if recoveringFromRevoked || snap.Pending != nil && snap.Pending.State == mountstate.SwitchTargetRevoked {
			return switchErrResp(req, mountcontrol.CodeSwitchTargetRevoked, "TARGET_REVOKED",
				errors.New("pending switch target was revoked; use --recover or unmount"))
		}
		return switchErrResp(req, mountcontrol.CodeSwitchRecovering, "RECOVERING",
			errors.New("another switch operation is recovering"))
	}

	if req.ExpectedGeneration != snap.Generation {
		return switchErrResp(req, viewprotocol.CodeConflict, "CONFLICT", fmt.Errorf("expected_generation %d != current %d", req.ExpectedGeneration, snap.Generation))
	}
	if err := s.drainPendingUnbindsLocked(ctx); err != nil || len(s.journal.Snapshot().PendingUnbinds) > 0 {
		s.kickAsyncDrainUnbinds()
		return switchErrResp(req, mountcontrol.CodeSwitchUnbindCleanupPending, "CLEANUP_PENDING", mountstate.ErrSwitchUnbindPending)
	}
	return s.executeSwitchPrecheckedLocked(ctx, req, snap, isMain, layerRef, recoveringFromRevoked)
}

func (s *mountViewSwitch) targetMatchesReplay(ctx context.Context, isMain bool, layerRef string, prior mountstate.SwitchReceipt) (bool, error) {
	target := prior.Target
	if isMain {
		return target.LayerID == "", nil
	}
	if target.LayerID == "" {
		return false, nil
	}
	if viewprotocol.IsCanonicalLayerID(layerRef) {
		return target.LayerID == layerRef, nil
	}
	callCtx, cancel := context.WithTimeout(ctx, s.leaseCallTimeout())
	info, err := s.baseClient.GetLayer(callCtx, layerRef)
	cancel()
	if err != nil {
		if client.IsNotFound(err) {
			return layerRef == prior.RequestedLayerRef, nil
		}
		return false, err
	}
	return info != nil && info.LayerID == target.LayerID, nil
}

func (s *mountViewSwitch) executeSwitchPrecheckedLocked(
	ctx context.Context,
	req mountcontrol.SwitchRequest,
	snap mountstate.SwitchSnapshot,
	isMain bool,
	layerRef string,
	recoveringFromRevoked bool,
) mountcontrol.SwitchResponse {
	var targetInfo *client.LayerInfo
	var baseRoot string
	var observedEvenFence int64
	if !s.switchReady(ctx) {
		return classifyPreDecisionError(req, syscall.EBUSY)
	}

	if isMain {
		if !recoveringFromRevoked && snap.Binding.LayerID == "" {
			return switchErrResp(req, viewprotocol.CodeConflict, "CONFLICT", errors.New("mount is already serving main"))
		}
		if err := validateRemoteRoot(ctx, s.baseClient, s.remoteRoot); err != nil {
			return classifyPreDecisionError(req, err)
		}
	} else {
		info, err := s.baseClient.GetLayer(ctx, layerRef)
		if err != nil {
			return classifyPreDecisionError(req, err)
		}
		if !recoveringFromRevoked && info.LayerID == snap.Binding.LayerID {
			return switchErrResp(req, viewprotocol.CodeConflict, "CONFLICT", fmt.Errorf("mount is already serving layer %s", info.LayerID))
		}
		canonBase, cerr := viewprotocol.CanonicalizeViewPath(info.BaseRootPath)
		if cerr != nil {
			return switchErrResp(req, viewprotocol.CodeInvalidArgument, "INVALID", cerr)
		}
		if !viewprotocol.PathWithinBaseRoot(canonBase, s.remoteRoot) {
			return switchErrResp(req, viewprotocol.CodeForbiddenOutsideBase, "FORBIDDEN",
				fmt.Errorf("mount remote root %q is outside layer %s base_root_path %q", s.remoteRoot, info.LayerID, canonBase))
		}
		baseRoot = canonBase
		targetInfo = info

		if !s.cfg.ReadOnly {
			if info.Fence%2 == 1 && !info.MountExpired {
				return switchErrResp(req, viewprotocol.CodeLayerMountConflict, "CONFLICT",
					fmt.Errorf("layer %s already has an active exclusive mount lease", info.LayerID))
			}
			observedEvenFence = info.Fence
			if observedEvenFence%2 == 1 && info.MountExpired {
				unb, uerr := s.baseClient.UnbindLayerMount(ctx, info.LayerID, client.LayerMountUnbindRequest{
					MountID: snap.MountID,
					Kind:    mountstate.UnbindKindExpire,
				})
				if uerr != nil {
					return classifyPreDecisionError(req, uerr)
				}
				if unb != nil {
					observedEvenFence = unb.Fence
				}
			}
			if observedEvenFence < 0 || observedEvenFence%2 != 0 {
				return switchErrResp(req, viewprotocol.CodeLayerMountConflict, "CONFLICT",
					fmt.Errorf("layer %s did not settle to a non-negative even fence (got %d)", info.LayerID, observedEvenFence))
			}
		} else {
			vc, verr := s.baseClient.WithView(client.ViewBinding{LayerID: info.LayerID, Fence: 0})
			if verr != nil {
				return switchErrResp(req, viewprotocol.CodeInvalidArgument, "INVALID", verr)
			}
			if err := validateRemoteRoot(ctx, vc, s.remoteRoot); err != nil {
				return classifyPreDecisionError(req, err)
			}
		}
	}

	var pause *viewPause
	var plan viewCacheInvalidation
	if recoveringFromRevoked {
		pause = s.pendingPause
		if pause == nil {
			p, perr := s.adapter.admission.pause()
			if perr != nil {
				return switchErrResp(req, mountcontrol.CodeSwitchRecovering, "RECOVERING", perr)
			}
			pause = p
			s.pendingPause = p
		}
		plan = s.pendingPlan
		if len(plan.inodes) == 0 && s.current != nil && s.current.fs != nil {
			var perr error
			plan, perr = prepareViewCacheInvalidation(s.current.fs.inodes.Snapshot())
			if perr != nil {
				return switchErrResp(req, mountcontrol.CodeSwitchPrepareFailed, "PREPARE_FAILED", perr)
			}
		}
	} else {
		var perr error
		pause, plan, perr = s.adapter.prepareViewSwitch(ctx, s.current.fs, s.notifier, s.fence)
		if perr != nil {
			return classifyPreDecisionError(req, perr)
		}
	}

	rollbackPreDecision := func(cause error) mountcontrol.SwitchResponse {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), s.leaseCallTimeout())
		derr := s.drainPendingUnbindsLocked(cleanupCtx)
		cancel()
		stillPending := len(s.journal.Snapshot().PendingUnbinds) > 0
		if !recoveringFromRevoked && !s.journal.Uncertain() {
			_ = pause.resume()
		}
		if s.journal.Uncertain() {
			s.pendingPause = pause
			return switchErrResp(req, mountcontrol.CodeSwitchRecovering, "RECOVERING", mountstate.ErrSwitchUncertain)
		}
		if derr != nil || stillPending {
			s.kickAsyncDrainUnbinds()
			return switchErrResp(req, mountcontrol.CodeSwitchBindCleanupPending, "CLEANUP_PENDING",
				fmt.Errorf("rollback unbind pending after %v", cause))
		}
		return classifyPreDecisionError(req, cause)
	}

	targetBinding := mountstate.SwitchBinding{ReadOnly: s.cfg.ReadOnly}
	var newLease *layerMountBinding
	if !isMain {
		targetBinding.LayerID = targetInfo.LayerID
		targetBinding.BaseRootPath = baseRoot
		if !s.cfg.ReadOnly {
			if ierr := s.journal.AppendBindIntent(mountstate.PendingUnbind{
				LayerID:     targetInfo.LayerID,
				MountID:     snap.MountID,
				Kind:        mountstate.UnbindKindOp,
				OperationID: req.OperationID,
				Fence:       observedEvenFence,
			}); ierr != nil {
				if errors.Is(ierr, mountstate.ErrSwitchUncertain) {
					s.pendingPause = pause
					return switchErrResp(req, mountcontrol.CodeSwitchRecovering, "RECOVERING", ierr)
				}
				if !recoveringFromRevoked {
					_ = pause.resume()
				}
				return switchErrResp(req, viewprotocol.CodeConflict, "CONFLICT", ierr)
			}
			bindStart := time.Now()
			leaseResp, berr := s.baseClient.BindLayerMount(ctx, targetInfo.LayerID, client.LayerMountBindRequest{
				MountID:       snap.MountID,
				OperationID:   req.OperationID,
				ExpectedFence: observedEvenFence,
			})
			if berr != nil {
				return rollbackPreDecision(berr)
			}
			targetBinding.Fence = leaseResp.Fence
			newLease = &layerMountBinding{
				BaseClient:   s.baseClient,
				LayerID:      targetInfo.LayerID,
				BaseRootPath: baseRoot,
				RemoteRoot:   s.remoteRoot,
				MountID:      snap.MountID,
				OperationID:  req.OperationID,
				Fence:        leaseResp.Fence,
			}
			vc, verr := s.baseClient.WithView(client.ViewBinding{
				LayerID:    targetInfo.LayerID,
				Fence:      leaseResp.Fence,
				WriteGuard: newLease.checkWriteAllowed, ReadUnfenced: newLease.fenced.Load,
			})
			if verr != nil {
				return rollbackPreDecision(verr)
			}
			if rerr := validateRemoteRoot(ctx, vc, s.remoteRoot); rerr != nil {
				return rollbackPreDecision(rerr)
			}
			newLease.ViewClient = vc
			newLease.startRenewLoop(bindStart, leaseResp.MountLeaseTTLMS, s.timing)
		}
	}

	state := s.cfg.writeState
	var epoch uint64
	if !s.cfg.ReadOnly {
		epoch = state.refusalEpoch.Load()
	}
	ready := s.switchReady(ctx)
	var decideErr error
	idleErr := pause.atIdle(ctx, func() error {
		if !ready || !s.cfg.ReadOnly && (state.writesBlocked() || state.refusalEpoch.Load() != epoch) {
			return syscall.EBUSY
		}
		if !recoveringFromRevoked {
			if cerr := s.adapter.checkViewSwitch(s.current.fs); cerr != nil {
				return cerr
			}
		}
		_, _, decideErr = s.journal.DecideWithLayerRef(req.OperationID, snap.Generation, targetBinding, layerRef)
		return decideErr
	})
	if idleErr != nil {
		if newLease != nil {
			newLease.StopRenew()
		}
		if errors.Is(idleErr, mountstate.ErrSwitchUncertain) || s.journal.Uncertain() {
			s.pendingPause = pause
			return switchErrResp(req, mountcontrol.CodeSwitchRecovering, "RECOVERING", idleErr)
		}
		return rollbackPreDecision(idleErr)
	}

	s.pendingPause = pause
	s.pendingPlan = plan
	s.pendingLease = newLease
	if s.pendingTarget != nil {
		_ = s.pendingTarget.stop(context.Background())
		s.pendingTarget = nil
	}
	s.pendingInstalled = false
	if !recoveringFromRevoked {
		s.outgoingStopped = false
	}
	return s.finishPendingLocked(ctx, req.OperationID)
}
