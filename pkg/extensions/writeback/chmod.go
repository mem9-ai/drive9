package writeback

import (
	"context"
	"errors"
	"syscall"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
)

func (w *Writeback) chmodHandleFor(path string) *bufferingHandle {
	preferred := w.handleFor(path)
	w.regMu.Lock()
	set := w.liveByPath[path]
	var cands []*bufferingHandle
	if len(set) > 0 {
		cands = make([]*bufferingHandle, 0, len(set))
		for h := range set {
			if h != preferred {
				cands = append(cands, h)
			}
		}
	}
	w.regMu.Unlock()
	if preferred == nil && len(cands) == 0 {
		return nil
	}
	var cleanFallback *bufferingHandle
	inspect := func(h *bufferingHandle) (eligible, uncommitted bool) {
		h.mu.Lock()
		defer h.mu.Unlock()
		if h.closed || h.releasing || h.unlinked || h.path != path || !h.isWritableCapableLocked() {
			return false, false
		}
		return true, h.dirty || h.isNew || (!h.landed && h.trunc)
	}
	if preferred != nil {
		if ok, uncomm := inspect(preferred); ok {
			if uncomm {
				return preferred
			}
			cleanFallback = preferred
		}
	}
	for _, h := range cands {
		if ok, uncomm := inspect(h); ok {
			if uncomm {
				return h
			}
			if cleanFallback == nil {
				cleanFallback = h
			}
		}
	}
	return cleanFallback
}

func (w *Writeback) lockChmodTarget(ctx context.Context, path string) (func(), error) {
	var release func()
	if w.wbCache != nil && w.uploader != nil {
		var err error
		release, err = w.uploader.acquirePathContext(ctx, path)
		if err != nil {
			return nil, fs.StatusErrorOf(gofuse.EAGAIN)
		}
		w.notifyTestGate("chmod:afterUploaderLock")
	}
	lock := w.pathLocks.forPath(path)
	select {
	case lock <- struct{}{}:
	case <-ctx.Done():
		if release != nil {
			release()
		}
		return nil, fs.StatusErrorOf(gofuse.EAGAIN)
	}
	unlock := func() {
		lock.unlock()
		if release != nil {
			release()
		}
	}
	if ctx.Err() != nil {
		unlock()
		return nil, fs.StatusErrorOf(gofuse.EAGAIN)
	}
	return unlock, nil
}

// lockBoundChmodTarget acquires lockChmodTarget for h's current path (or
// fallbackPath when h.path is empty), cancelling and retrying whenever a
// concurrent OpRename retargets h via stageNameChanged. When h is unlinked (or
// closed when abortOnClose is true), it returns ("", no-op, nil) without
// holding locks.
func (w *Writeback) lockBoundChmodTarget(
	ctx context.Context,
	h *bufferingHandle,
	fallbackPath string,
	abortOnClose bool,
	afterLock func(path string),
) (string, func(), error) {
	for {
		h.mu.Lock()
		if h.unlinked || (abortOnClose && h.closed) {
			h.mu.Unlock()
			return "", func() {}, nil
		}
		path := h.path
		if path == "" {
			path = fallbackPath
		}
		if path == "" {
			h.mu.Unlock()
			return "", func() {}, nil
		}
		if h.stageNameChanged == nil {
			h.stageNameChanged = make(chan struct{})
		}
		changed := h.stageNameChanged
		h.mu.Unlock()

		wait, cancel := context.WithCancel(ctx)
		stopped := make(chan struct{})
		go func() {
			defer close(stopped)
			select {
			case <-changed:
				cancel()
			case <-wait.Done():
			}
		}()
		unlock, err := w.lockChmodTarget(wait, path)
		cancel()
		<-stopped
		if err != nil {
			if ctx.Err() != nil {
				return "", nil, err
			}
			select {
			case <-changed:
				continue
			default:
				return "", nil, err
			}
		}
		if afterLock != nil {
			afterLock(path)
		}
		h.mu.Lock()
		if h.unlinked || (abortOnClose && h.closed) {
			h.mu.Unlock()
			unlock()
			return "", func() {}, nil
		}
		curPath := h.path
		if curPath == "" {
			curPath = fallbackPath
		}
		h.mu.Unlock()
		if curPath == path {
			return path, unlock, nil
		}
		unlock()
	}
}

func (w *Writeback) chmodPendingMode(path string, mode uint32) (*staging.WriteBackMeta, pendingGenSource, error) {
	var prevSource pendingGenSource
	var prevPutGen uint64
	for {
		meta, source := w.pendingMetaTrack(path)
		if meta == nil {
			return nil, pendingGenNone, nil
		}
		if meta.Kind == staging.PendingConflict || meta.ModeOutcomeUnknown {
			return nil, pendingGenNone, errCommitTerminalRecovered
		}
		putGen := meta.PutGen()
		if prevSource != pendingGenNone && prevSource == source && prevPutGen == putGen {
			return nil, pendingGenNone, fs.StatusErrorOf(gofuse.EAGAIN)
		}
		prevSource = source
		prevPutGen = putGen
		var updated bool
		var err error
		if source == pendingGenCache {
			updated, err = w.wbCache.UpdateModeIfPutGeneration(path, putGen, mode&0o7777)
		} else {
			updated, err = w.opts.Staging.Pending.UpdateModeIfPutGeneration(path, putGen, mode&0o7777)
		}
		if err != nil {
			return nil, pendingGenNone, err
		}
		if updated {
			return meta, source, nil
		}
	}
}

func (w *Writeback) chmodWaitContext(ctx context.Context) (context.Context, context.CancelFunc) {
	budget := w.opts.RemoteCommitWaitTimeout
	if budget < 0 {
		return context.WithCancel(ctx)
	}
	if budget == 0 {
		budget = 5 * time.Second
	}
	return context.WithTimeout(ctx, budget)
}

func (w *Writeback) waitChmodCommit(ctx context.Context, path string) bool {
	w.notifyTestGate("chmod:beforeCommitWait")
	if ctx.Err() != nil {
		return false
	}
	if deadline, ok := ctx.Deadline(); ok {
		return w.queue.WaitPathDeadline(path, time.Until(deadline))
	}
	w.queue.WaitPath(path)
	return true
}

// chmodHandle accepts a mode only for the still-bound descriptor and current
// payload. Staging, migration and upload acknowledgements share this path fence.
// handled=false asks the caller to resolve a pathname again through the backend.
func (w *Writeback) chmodHandle(ctx, waitCtx context.Context, op *fs.Op, h *bufferingHandle) (fs.Result, bool, error) {
	if w.opts.Staging != nil && w.testBeforeSetAttrPendingLock != nil {
		w.testBeforeSetAttrPendingLock(op.Path)
	}
	var unlock func()
	if op.Handle == nil {
		var err error
		unlock, err = w.lockChmodTarget(waitCtx, op.Path)
		if err != nil {
			return fs.Result{}, true, err
		}
		if w.testAfterChmodPathLock != nil {
			w.testAfterChmodPathLock(op.Path)
		}
	} else {
		var err error
		_, unlock, err = w.lockBoundChmodTarget(waitCtx, h, "", true, w.testAfterChmodPathLock)
		if err != nil {
			return fs.Result{}, true, err
		}
	}
	defer unlock()

	h.mu.Lock()
	if op.Handle == nil && (h.closed || h.unlinked || h.path != op.Path) {
		h.mu.Unlock()
		return fs.Result{}, false, nil
	}
	if h.closed {
		h.mu.Unlock()
		return fs.Result{}, true, fs.StatusErrorOf(gofuse.Status(syscall.EBADF))
	}
	modePath := h.path
	size := h.baseSize
	if h.buf != nil {
		size = h.buf.Size()
	} else if h.isNew || (h.trunc && !h.landed) {
		size = 0
	}
	if h.unlinked {
		// An anonymous descriptor owns local state, never the replacement name.
		h.modeSeq++
		h.pendingMode, h.hasPendingMode = op.Mode&0o7777, true
		h.adoptedModePutGen, h.adoptedModeGen, h.adoptedModeSource = 0, 0, pendingGenNone
		h.mu.Unlock()
		return fs.Result{Attr: &fs.Attr{Kind: fs.KindFile, Mode: op.Mode & 0o7777, Size: size}}, true, nil
	}
	expectedPath := ""
	if op.Handle == nil {
		expectedPath = op.Path
	}
	if h.extent != nil {
		h.modeSeq++
		seq := h.modeSeq
		h.mu.Unlock()
		handled, err := h.applyExplicitMigratedMode(ctx, op.Mode&0o7777, seq, expectedPath)
		if err != nil || !handled {
			return fs.Result{}, handled, err
		}
		size = h.sizeForAttr()
		w.invalidate(modePath, size)
		return fs.Result{Attr: &fs.Attr{Kind: fs.KindFile, Mode: op.Mode & 0o7777, Size: size}}, true, nil
	}
	h.mu.Unlock()

	h.modeMu.Lock()
	w.notifyTestGate("chmod:beforePendingMode")
	meta, metaSource, err := w.chmodPendingMode(modePath, op.Mode)
	updated := meta != nil && err == nil
	var propagateObjGen uint64
	propagatePath := modePath
	h.mu.Lock()
	if updated {
		size = meta.Size
		curPath := h.path
		adoptedPutGen := meta.PutGen()
		if !h.closed && !h.unlinked && curPath != modePath && curPath != "" && metaSource == pendingGenCache && w.wbCache != nil {
			h.mu.Unlock()
			if movedMeta, ok := w.wbCache.GetMeta(curPath); ok && movedMeta != nil && movedMeta.OriginPutGen() == meta.OriginPutGen() {
				adoptedPutGen = movedMeta.PutGen()
			}
			h.mu.Lock()
			curPath = h.path
		}
		switch {
		case op.Handle == nil && (h.closed || h.unlinked):
			h.mu.Unlock()
			h.modeMu.Unlock()
			return fs.Result{}, false, nil
		case h.closed:
			h.mu.Unlock()
			h.modeMu.Unlock()
			return fs.Result{}, true, fs.StatusErrorOf(gofuse.Status(syscall.EBADF))
		case h.unlinked:
			h.modeSeq++
			h.pendingMode, h.hasPendingMode = op.Mode&0o7777, true
			h.adoptedModePutGen, h.adoptedModeGen, h.adoptedModeSource = 0, 0, pendingGenNone
		default:
			h.modeSeq++
			h.adoptedModePutGen = adoptedPutGen
			h.adoptedModeGen = meta.ModeGeneration
			h.adoptedModeSource = metaSource
			if h.dirty || (!h.landed && (h.isNew || h.trunc)) {
				h.pendingMode, h.hasPendingMode = op.Mode&0o7777, true
			} else {
				h.pendingMode, h.hasPendingMode = 0, false
				h.noteSettledModeSeqLocked(h.modeSeq)
			}
			propagateObjGen = h.objGen
			if curPath != "" {
				propagatePath = curPath
			}
			if adoptedPutGen != meta.PutGen() {
				cp := *meta
				cp.PutGeneration = adoptedPutGen
				meta = &cp
			}
		}
	}
	h.mu.Unlock()
	h.modeMu.Unlock()
	if err != nil {
		return fs.Result{}, true, err
	}
	if updated {
		w.propagateSiblingDeferredModeWithMeta(propagateObjGen, propagatePath, h, op.Mode&0o7777, true, meta, metaSource)
	}
	if !updated {
		if w.testBeforeSetAttrApplyMode != nil {
			w.testBeforeSetAttrApplyMode(modePath)
		}
		handled, err := h.applyPendingModeGuarded(ctx, true, expectedPath, &op.Mode)
		if err != nil || !handled {
			return fs.Result{}, handled, err
		}
	}
	if w.opts.Events != nil {
		w.opts.Events.Emit(fs.Event{Kind: fs.EventWrite, Path: propagatePath})
	}
	return fs.Result{Attr: &fs.Attr{Kind: fs.KindFile, Mode: op.Mode & 0o7777, Size: size}}, true, nil
}

// applyPendingMode publishes a deferred chmod once the image it describes
// has landed (flush-time mode application). The server may briefly 404 a
// path chmod right after its create upload — retries (postUploadMode).
func (h *bufferingHandle) applyPendingMode(ctx context.Context) error {
	_, err := h.applyPendingModeGuarded(ctx, false, "", nil)
	return err
}

func (h *bufferingHandle) applyPendingModeGuarded(ctx context.Context, requireClean bool, expectedPath string, requestedMode *uint32) (bool, error) {
	h.modeMu.Lock()
	defer h.modeMu.Unlock()
	h.mu.Lock()
	// A pathname chmod must resolve the path again if its selected handle
	// lost the name. Check while consuming the mode, so Release cannot slip
	// between an earlier identity check and a silent clean-mode skip.
	if expectedPath != "" && (h.closed || h.unlinked || h.path != expectedPath) {
		h.mu.Unlock()
		return false, nil
	}
	if requireClean && h.closed {
		h.mu.Unlock()
		return true, fs.StatusErrorOf(gofuse.Status(syscall.EBADF))
	}
	previousMode, hadPreviousMode := h.pendingMode, h.hasPendingMode
	prevAdoptedPutGen, prevAdoptedGen, prevAdoptedSource := h.adoptedModePutGen, h.adoptedModeGen, h.adoptedModeSource
	mySeq := h.modeSeq
	if requestedMode != nil {
		// Accept deferred local state only after the pathname/descriptor
		// checks. Clean remote attempts consume it before dropping h.mu.
		h.modeSeq++
		mySeq = h.modeSeq
		h.pendingMode, h.hasPendingMode = *requestedMode&0o7777, true
		h.adoptedModePutGen, h.adoptedModeGen, h.adoptedModeSource = 0, 0, pendingGenNone
	}
	if requireClean && (h.dirty || h.isNew || (!h.landed && h.trunc) || h.unlinked || h.extent != nil) {
		doPropagate := false
		propagateObjGen := uint64(0)
		propagatePath := ""
		propagateMode := uint32(0)
		if requestedMode != nil && !h.unlinked && h.extent == nil {
			doPropagate = true
			propagateObjGen = h.objGen
			propagatePath = h.path
			propagateMode = h.pendingMode
		}
		h.mu.Unlock()
		if doPropagate {
			h.w.propagateSiblingDeferredMode(propagateObjGen, propagatePath, h, propagateMode, false)
		}
		return true, nil
	}
	mode, has, unlinked := h.pendingMode, h.hasPendingMode, h.unlinked
	if !h.dirty {
		h.pendingMode, h.hasPendingMode = 0, false
	}
	h.mu.Unlock()
	// The presence bit alone gates publication: mode == 0 is a genuine
	// chmod(000), not "no pending mode" (chmod 000 on a dirty open handle
	// was silently dropped at this boundary).
	if !has || unlinked {
		return true, nil
	}
	if requireClean {
		h.mu.Lock()
		curPath, curUnlinked := h.path, h.unlinked
		savedFailSeq := h.postCommitFailureSeq
		h.mu.Unlock()
		if curUnlinked {
			return true, nil
		}
		if ferr := h.w.pathTerminalFailureExcludingSeq(curPath, savedFailSeq); ferr != nil {
			h.mu.Lock()
			if h.modeSeq == mySeq {
				h.pendingMode, h.hasPendingMode = previousMode, hadPreviousMode
				h.adoptedModePutGen, h.adoptedModeGen, h.adoptedModeSource = prevAdoptedPutGen, prevAdoptedGen, prevAdoptedSource
			}
			h.mu.Unlock()
			return true, ferr
		}
	}
	err := h.applyRemoteModeForHandle(ctx, mode, expectedPath)
	if errors.Is(err, errHandleLostExpectedPath) {
		h.mu.Lock()
		if h.modeSeq == mySeq {
			h.pendingMode, h.hasPendingMode = previousMode, hadPreviousMode
			h.adoptedModePutGen, h.adoptedModeGen, h.adoptedModeSource = prevAdoptedPutGen, prevAdoptedGen, prevAdoptedSource
		}
		h.mu.Unlock()
		return false, nil
	}
	if errors.Is(err, errHandleUnlinkedDuringChmod) {
		return true, nil
	}
	if err != nil {
		if requestedMode != nil || !client.IsForbidden(err) {
			h.mu.Lock()
			if h.modeSeq == mySeq {
				h.pendingMode, h.hasPendingMode = previousMode, hadPreviousMode
			}
			h.mu.Unlock()
		} else {
			h.mu.Lock()
			h.noteSettledModeSeqLocked(mySeq)
			retirePath := h.path
			failSeq, supGen := h.postCommitFailureSeq, h.postCommitSupersedesGen
			h.postCommitFailureSeq, h.postCommitSupersedesGen = 0, 0
			h.mu.Unlock()
			if failSeq != 0 || supGen != 0 {
				h.w.retireSnapQueueState(retirePath, failSeq, supGen)
			}
		}
	} else {
		h.mu.Lock()
		h.noteSettledModeSeqLocked(mySeq)
		retirePath := h.path
		failSeq, supGen := h.postCommitFailureSeq, h.postCommitSupersedesGen
		h.postCommitFailureSeq, h.postCommitSupersedesGen = 0, 0
		doPropagate := false
		propagateObjGen := uint64(0)
		propagatePath := ""
		if requestedMode != nil && h.modeSeq == mySeq && !h.unlinked && h.extent == nil {
			doPropagate = true
			propagateObjGen = h.objGen
			propagatePath = h.path
		}
		h.mu.Unlock()
		if failSeq != 0 || supGen != 0 {
			h.w.retireSnapQueueState(retirePath, failSeq, supGen)
		}
		if doPropagate {
			h.w.propagateSiblingDeferredMode(propagateObjGen, propagatePath, h, mode, true)
		}
	}
	return true, err
}

func (w *Writeback) chmod(ctx context.Context, op *fs.Op, next fs.Next) (fs.Result, error) {
	// A chmod on a dirty path is deferred to the handle's commit
	// boundary (pendingMode); clean paths apply immediately. The
	// deferral must answer with the REQUESTED mode (v1 settles
	// entry.Mode locally): an empty reply makes the facade re-stat
	// the chain, which reads the not-yet-published remote mode and
	// settles the stale value into the kernel's 30s attr cache
	// (killpriv SETATTR 0777 replying 04777 — chmod/12).
	waitCtx, cancelWait := w.chmodWaitContext(ctx)
	defer cancelWait()
	retried := false
resolvePath:
	h := w.chmodHandleFor(op.Path)
	if op.Handle != nil {
		// FATTR_FH: apply the mode to the naming descriptor's own
		// handle — after an unlink+recreate the path's newest
		// handle is a different object, and journaling onto it
		// chmod'd the replacement through the old descriptor.
		if own, ok := op.Handle.(fs.Handle); ok {
			if bh := writebackHandleOf(own); bh != nil {
				h = bh
			}
		}
	}
	tried := make(map[*bufferingHandle]bool)
	for h != nil && !tried[h] {
		tried[h] = true
		res, handled, err := w.chmodHandle(ctx, waitCtx, op, h)
		if handled || err != nil {
			return res, err
		}
		// A replacement can still be a lazy local create. Resolve the
		// current handle before consulting a backend that cannot see it.
		h = w.chmodHandleFor(op.Path)
	}
	modeOp := *op
	modeOp.Size = -1
	op = &modeOp
	// v1 Setattr: a chmod on a queued path first waits for its own
	// commit to land — the queue entry snapshotted its mode at
	// enqueue, so journaling past an in-flight upload would be lost
	// and a remote chmod would 404 a path the server has not seen.
	if w.queue != nil && w.queue.HasPath(op.Path) {
		if !w.waitChmodCommit(waitCtx, op.Path) {
			return fs.Result{}, fs.StatusErrorOf(gofuse.Status(syscall.EAGAIN))
		}
	}
	unlockPending, err := w.lockChmodTarget(waitCtx, op.Path)
	if err != nil {
		return fs.Result{}, err
	}
	if w.testAfterChmodPathLock != nil {
		w.testAfterChmodPathLock(op.Path)
	}
	// A lazy writer can appear while the handle-less caller waits for the
	// path gate. Resolve it before falling through to the remote object.
	if op.Handle == nil && w.chmodHandleFor(op.Path) != nil {
		unlockPending()
		goto resolvePath
	}
	meta, metaSource, err := w.chmodPendingMode(op.Path, op.Mode)
	if err == nil && meta == nil {
		err = w.pathTerminalFailure(op.Path)
	}
	unlockPending()
	if err != nil {
		return fs.Result{}, err
	}
	if meta != nil {
		w.propagateSiblingDeferredModeWithMeta(0, op.Path, nil, op.Mode&0o7777, true, meta, metaSource)
		if w.opts.Events != nil {
			w.opts.Events.Emit(fs.Event{Kind: fs.EventWrite, Path: op.Path})
		}
		return fs.Result{Attr: &fs.Attr{Kind: fs.KindFile, Mode: op.Mode & 0o7777, Size: meta.Size}}, nil
	}
	res, err := next(ctx, op)
	if !retried && err != nil && fs.IsNotFound(err) {
		if w.queue != nil && w.queue.HasPath(op.Path) {
			// The chmod raced the path's own enqueue (RELEASE is
			// processed asynchronously, so the queue entry can appear
			// after the checks above): wait for the landing and retry
			// the remote chmod once.
			if !w.waitChmodCommit(waitCtx, op.Path) {
				return fs.Result{}, fs.StatusErrorOf(gofuse.Status(syscall.EAGAIN))
			}
			retried = true
			goto resolvePath
		} else if (w.uploader != nil && w.uploader.QueuedOrActive(op.Path)) || (w.wbCache != nil && w.wbCache.HasMeta(op.Path)) {
			w.notifyTestGate("chmod:beforeUploaderWait")
			if w.uploader != nil {
				release, waitErr := w.uploader.acquirePathContext(waitCtx, op.Path)
				if waitErr != nil {
					return fs.Result{}, fs.StatusErrorOf(gofuse.Status(syscall.EAGAIN))
				}
				release()
			}
			retried = true
			goto resolvePath
		}
	}
	if err == nil {
		w.propagateSiblingDeferredMode(0, op.Path, nil, op.Mode&0o7777, true)
		if res.Attr != nil && !res.Attr.IsDir() {
			w.invalidateRev(op.Path, res.Attr.Rev, res.Attr.Size)
		} else if w.opts.Events != nil {
			w.opts.Events.Emit(fs.Event{Kind: fs.EventWrite, Path: op.Path})
		}
	}
	return res, err
}

var (
	errHandleUnlinkedDuringChmod = errors.New("handle unlinked during remote chmod")
	errHandleLostExpectedPath    = errors.New("handle lost expected path during remote chmod")
)

func (h *bufferingHandle) applyRemoteModeForHandle(ctx context.Context, mode uint32, expectedPath string) error {
	err := retryPostUploadMode(ctx, func() error {
		h.mu.Lock()
		curPath, curUnlinked := h.path, h.unlinked
		h.mu.Unlock()
		if expectedPath != "" && (curUnlinked || curPath != expectedPath) {
			return errHandleLostExpectedPath
		}
		if curUnlinked {
			return errHandleUnlinkedDuringChmod
		}
		// v1 remoteChmodMode: the wire chmod carries permission bits
		// only; the full 0o7777 stays in the local view.
		return h.w.opts.Client.ChmodCtx(ctx, h.w.remotePath(curPath), mode&0o777)
	})
	if errors.Is(err, errHandleLostExpectedPath) || errors.Is(err, errHandleUnlinkedDuringChmod) {
		return err
	}
	if err != nil && client.IsNotFound(err) {
		h.mu.Lock()
		curPath, curUnlinked := h.path, h.unlinked
		h.mu.Unlock()
		if expectedPath != "" && (curUnlinked || curPath != expectedPath) {
			return errHandleLostExpectedPath
		}
		if curUnlinked {
			return errHandleUnlinkedDuringChmod
		}
		// Existence alone cannot confirm chmod. A retry may have landed,
		// but only an explicit matching remote mode proves that outcome.
		if stat, serr := h.w.opts.Client.StatCtx(ctx, h.w.remotePath(curPath)); serr == nil && stat.HasMode && stat.Mode&0o777 == mode&0o777 {
			return nil
		}
	}
	return err
}

func (h *bufferingHandle) applyExplicitMigratedMode(ctx context.Context, mode uint32, mySeq uint64, expectedPath string) (bool, error) {
	if h.w == nil || h.w.opts.Client == nil {
		return true, nil
	}
	h.modeMu.Lock()
	defer h.modeMu.Unlock()
	h.mu.Lock()
	if expectedPath != "" && (h.closed || h.unlinked || h.path != expectedPath) {
		h.mu.Unlock()
		return false, nil
	}
	if h.closed {
		h.mu.Unlock()
		return true, fs.StatusErrorOf(gofuse.Status(syscall.EBADF))
	}
	if h.unlinked {
		h.pendingMode, h.hasPendingMode = mode&0o7777, true
		h.mu.Unlock()
		return true, nil
	}
	h.mu.Unlock()
	err := h.applyRemoteModeForHandle(ctx, mode, expectedPath)
	if errors.Is(err, errHandleLostExpectedPath) {
		return false, nil
	}
	if errors.Is(err, errHandleUnlinkedDuringChmod) {
		h.mu.Lock()
		if h.modeSeq == mySeq {
			h.pendingMode, h.hasPendingMode = mode&0o7777, true
		}
		h.mu.Unlock()
		return true, nil
	}
	if err != nil {
		if client.IsForbidden(err) {
			// A token that cannot chmod can never satisfy an older pre-migration
			// deferred mode either, so clear that stale obligation, but ALWAYS
			// propagate the 403 denial to the explicit chmod caller.
			h.mu.Lock()
			h.noteSettledModeSeqLocked(mySeq)
			if h.modeSeq == mySeq {
				h.pendingMode = 0
				h.hasPendingMode = false
			}
			h.mu.Unlock()
		}
		return true, err
	}
	h.mu.Lock()
	h.noteSettledModeSeqLocked(mySeq)
	if h.modeSeq == mySeq {
		h.pendingMode = 0
		h.hasPendingMode = false
	}
	h.mu.Unlock()
	return true, nil
}

func (h *bufferingHandle) flushMigratedMode(ctx context.Context) error {
	if h.w == nil || h.w.opts.Client == nil {
		return nil
	}
	h.modeMu.Lock()
	defer h.modeMu.Unlock()
	h.mu.Lock()
	mode, has, seq := h.pendingMode, h.hasPendingMode, h.modeSeq
	unlinked := h.unlinked
	h.mu.Unlock()
	if !has || unlinked {
		return nil
	}
	err := h.applyRemoteModeForHandle(ctx, mode, "")
	if errors.Is(err, errHandleUnlinkedDuringChmod) {
		return nil
	}
	if err != nil {
		if client.IsForbidden(err) {
			h.mu.Lock()
			h.noteSettledModeSeqLocked(seq)
			if h.modeSeq == seq {
				h.pendingMode = 0
				h.hasPendingMode = false
			}
			h.mu.Unlock()
			return nil
		}
		return err
	}
	h.mu.Lock()
	h.noteSettledModeSeqLocked(seq)
	if h.modeSeq == seq {
		h.pendingMode = 0
		h.hasPendingMode = false
	}
	h.mu.Unlock()
	return nil
}

// propagateSiblingDeferredMode keeps deferred chmod state synchronized across
// live non-anonymous writable-capable sibling handles sharing objGen or bound
// to modePath (including existing-file handles with objGen == 0 and hardlink
// aliases). Callers must not hold any handle mutex.
func (w *Writeback) collectSiblingHandles(objGen uint64, modePath string, src *bufferingHandle) ([]*bufferingHandle, []string) {
	if w == nil || (objGen == 0 && modePath == "") {
		return nil, nil
	}
	var aliasPaths []string
	if modePath != "" {
		var hintIno uint64
		if src != nil {
			hintIno = w.inoOf(src)
		}
		aliasPaths = w.inodeAliasPaths(w.fileInoOf(modePath, hintIno, src != nil), modePath)
	}
	w.regMu.Lock()
	seen := make(map[*bufferingHandle]struct{})
	var siblings []*bufferingHandle
	add := func(sib *bufferingHandle) {
		if sib == nil || sib == src {
			return
		}
		if _, dup := seen[sib]; dup {
			return
		}
		seen[sib] = struct{}{}
		siblings = append(siblings, sib)
	}
	if objGen != 0 {
		for sib := range w.liveByObj[objGen] {
			add(sib)
		}
	}
	for _, p := range aliasPaths {
		for sib := range w.liveByPath[p] {
			add(sib)
		}
	}
	w.regMu.Unlock()
	return siblings, aliasPaths
}

func pathInList(p string, paths []string) bool {
	for _, ap := range paths {
		if ap == p {
			return true
		}
	}
	return false
}

func (w *Writeback) propagateSiblingDeferredMode(objGen uint64, modePath string, src *bufferingHandle, mode uint32, settledOrPending bool) {
	w.propagateSiblingDeferredModeWithMeta(objGen, modePath, src, mode, settledOrPending, nil, pendingGenNone)
}

func (w *Writeback) propagateSiblingDeferredModeWithMeta(objGen uint64, modePath string, src *bufferingHandle, mode uint32, settledOrPending bool, meta *staging.WriteBackMeta, metaSource pendingGenSource) {
	siblings, aliasPaths := w.collectSiblingHandles(objGen, modePath, src)
	for _, sib := range siblings {
		sib.mu.Lock()
		sameObj := objGen != 0 && sib.objGen == objGen
		samePath := !sameObj && (objGen == 0 || sib.objGen == 0) && pathInList(sib.path, aliasPaths)
		if (sameObj || samePath) && !sib.unlinked && sib.extent == nil && sib.isWritableCapableLocked() {
			clean := !sib.dirty && (sib.landed || (!sib.isNew && !sib.trunc))
			if settledOrPending && clean {
				sib.modeSeq++
				sib.pendingMode, sib.hasPendingMode = 0, false
				sib.noteSettledModeSeqLocked(sib.modeSeq)
				if meta != nil && meta.PutGen() != 0 {
					sib.adoptedModePutGen = meta.PutGen()
					sib.adoptedModeGen = meta.ModeGeneration
					sib.adoptedModeSource = metaSource
				}
			} else if !sib.closed && (!clean || sameObj || sib.hasPendingMode) {
				sib.modeSeq++
				sib.pendingMode, sib.hasPendingMode = mode, true
				if meta != nil && meta.PutGen() != 0 {
					sib.adoptedModePutGen = meta.PutGen()
					sib.adoptedModeGen = meta.ModeGeneration
					sib.adoptedModeSource = metaSource
				} else {
					sib.adoptedModePutGen, sib.adoptedModeGen, sib.adoptedModeSource = 0, 0, pendingGenNone
				}
			}
		}
		sib.mu.Unlock()
	}
}

func (w *Writeback) clearCleanSiblingPendingMode(objGen uint64, modePath string, src *bufferingHandle) {
	siblings, aliasPaths := w.collectSiblingHandles(objGen, modePath, src)
	for _, sib := range siblings {
		sib.mu.Lock()
		sameObj := objGen != 0 && sib.objGen == objGen
		samePath := !sameObj && (objGen == 0 || sib.objGen == 0) && pathInList(sib.path, aliasPaths)
		if (sameObj || samePath) && !sib.unlinked && sib.extent == nil &&
			!sib.dirty && (sib.landed || (!sib.isNew && !sib.trunc)) {
			sib.pendingMode, sib.hasPendingMode = 0, false
			sib.noteSettledModeSeqLocked(sib.modeSeq)
		}
		sib.mu.Unlock()
	}
}

func (h *bufferingHandle) noteSettledModeSeqLocked(seq uint64) {
	if seq > h.settledModeSeq {
		h.settledModeSeq = seq
	}
}

// stagingModeLocked keeps a journaled mode with a derived payload without
// leaving it armed on a clean handle after that pending record is consumed.
func (h *bufferingHandle) stagingModeLocked(meta *staging.WriteBackMeta, source pendingGenSource) (uint32, bool) {
	if h.hasPendingMode {
		return h.pendingMode, true
	}
	if meta == nil || meta.WitnessOnly || meta.ModeOutcomeUnknown || !meta.HasMode {
		return 0, false
	}
	if h.containsPendingPayloadLocked(meta, source) ||
		(h.adoptedModeSource == source && h.adoptedModePutGen != 0 &&
			(h.adoptedModePutGen == meta.PutGen() ||
				(source == pendingGenCache && cacheGenInList(meta.CacheAncestorGens, h.adoptedModePutGen)))) {
		return meta.Mode, true
	}
	if !h.isNew && (meta.Kind == staging.PendingChmod ||
		(meta.Kind != staging.PendingConflict && source == pendingGenCache && cacheGenInList(h.truncExcludedGens, meta.PutGen()))) {
		return meta.Mode, true
	}
	return 0, false
}

func (h *bufferingHandle) adoptPendingPayloadMetaLocked(meta *staging.WriteBackMeta, source pendingGenSource) {
	if meta == nil || meta.PutGen() == 0 || meta.WitnessOnly || meta.ModeOutcomeUnknown {
		return
	}
	putGen := meta.PutGen()
	switch source {
	case pendingGenCache:
		h.supersededPendingGen = putGen
		if meta.SupersedesPendingGen > h.supersededQueueGen {
			h.supersededQueueGen = meta.SupersedesPendingGen
		}
		h.supersededPendingSource = pendingGenCache
		if h.cacheLineageGen == 0 {
			if meta.CacheLineageGen != 0 {
				h.cacheLineageGen = meta.CacheLineageGen
			} else {
				h.cacheLineageGen = putGen
			}
		}
		h.cacheAncestorGens = mergeCacheAncestorGens(h.cacheAncestorGens, meta.CacheAncestorGens...)
		h.cacheAncestorGens = mergeCacheAncestorGens(h.cacheAncestorGens, putGen)
		if h.baseRev == 0 && meta.BaseRev > 0 {
			h.baseRev = meta.BaseRev
		}
	case pendingGenQueue:
		if putGen > h.supersededQueueGen {
			h.supersededQueueGen = putGen
			h.supersededQueueOriginGen = meta.OriginPutGen()
		}
		if h.supersededPendingSource != pendingGenCache {
			h.supersededPendingGen = putGen
			h.supersededPendingSource = pendingGenQueue
		}
		if h.baseRev == 0 && meta.BaseRev > 0 {
			h.baseRev = meta.BaseRev
		}
	}
}

func (h *bufferingHandle) adoptTruncCacheLineageLocked(meta *staging.WriteBackMeta) {
	if meta == nil || meta.PutGen() == 0 || meta.Kind == staging.PendingChmod || meta.WitnessOnly || meta.ModeOutcomeUnknown {
		return
	}
	h.cacheLineageGen = meta.CacheLineageGen
	if h.cacheLineageGen == 0 {
		h.cacheLineageGen = meta.PutGen()
	}
	h.cacheAncestorGens = mergeCacheAncestorGens(meta.CacheAncestorGens, meta.PutGen())
	h.truncExcludedGens = append([]uint64(nil), h.cacheAncestorGens...)
	if h.baseRev == 0 && meta.BaseRev > 0 {
		h.baseRev = meta.BaseRev
	}
}

func (h *bufferingHandle) containsPendingPayloadLocked(meta *staging.WriteBackMeta, source pendingGenSource) bool {
	if meta == nil {
		return false
	}
	putGen := meta.PutGen()
	if putGen == 0 {
		return false
	}
	switch source {
	case pendingGenQueue:
		var qGen uint64
		if h.supersededPendingSource == pendingGenQueue {
			qGen = h.supersededPendingGen
		}
		if h.supersededQueueGen > qGen {
			qGen = h.supersededQueueGen
		}
		if qGen == 0 {
			return false
		}
		qOrigin := h.supersededQueueOriginGen
		if qOrigin == 0 {
			qOrigin = qGen
		}
		originGen := meta.OriginPutGen()
		return qGen == putGen ||
			(originGen != 0 && (originGen == qGen || originGen == qOrigin)) ||
			(meta.Kind == staging.PendingConflict && meta.SupersedesPendingGen != 0 &&
				(meta.SupersedesPendingGen == qGen || meta.SupersedesPendingGen == qOrigin))
	case pendingGenCache:
		// Only exact cache payload generations this handle staged or composed
		// over qualify; a shared CacheLineageGen root alone is not evidence that
		// this buffer contains a newer payload.
		return (h.supersededPendingSource == pendingGenCache && h.supersededPendingGen == putGen) ||
			h.stagedCacheGen == putGen ||
			(cacheGenInList(h.cacheAncestorGens, putGen) && !cacheGenInList(h.truncExcludedGens, putGen))
	}
	return false
}
