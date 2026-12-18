package writeback

import (
	"context"
	pathpkg "path"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
	"github.com/mem9-ai/drive9/pkg/pathutil"
)

type exclusiveLookupCache interface {
	LookupNamespace(parentPath, name string) (fs.DirEntryInfo, fs.LookupKind)
}

type exclusiveModeUpdater interface {
	UpdateMode(parentPath, name string, mode uint32, mtime time.Time) bool
}

type exclusiveRmdirCache interface {
	CanAnswerMisses(dirPath string) bool
	HasPositiveEntriesExceptTombstones(dirPath string, tombstones map[string]struct{}) bool
}

func (w *Writeback) exclusiveAsyncNS() bool {
	return w != nil && w.opts.Exclusive && w.opts.Policy == PolicyWriteBack && w.asyncNS != nil
}

// SetClassicTargetChecker wires a predicate reporting whether path at rev was
// recently verified as a non-extent (classic) file. Used by exclusive-mode
// atomic-replace rename coalescing to verify overwrite targets safely.
func (w *Writeback) SetClassicTargetChecker(fn func(path string, rev int64) bool) {
	if w == nil {
		return
	}
	w.classicTargetChecker = fn
}

// SetDisallowClassicOverwrite wires a predicate identifying paths (such as
// append-log patterns) that must never be overwritten via classic PUT during
// exclusive-mode rename coalescing, even when present in wbCache or landed.
func (w *Writeback) SetDisallowClassicOverwrite(fn func(path string) bool) {
	if w == nil {
		return
	}
	w.disallowClassicOverwrite = fn
}

// WaitAsyncNamespacePath blocks until every queued or in-flight exclusive async
// namespace operation overlapping path completes. Safe to call when exclusive
// async namespace mode is disabled (no-op).
func (w *Writeback) WaitAsyncNamespacePath(ctx context.Context, path string) error {
	if w == nil || w.asyncNS == nil {
		return nil
	}
	return w.asyncNS.WaitPath(ctx, path)
}

// AsyncNamespaceWaiterCount reports how many callers are currently parked in
// asyncNamespaceQueue waits. Safe to call when asyncNS is nil.
func (w *Writeback) AsyncNamespaceWaiterCount() int {
	if w == nil || w.asyncNS == nil {
		return 0
	}
	return w.asyncNS.WaiterCount()
}

// ClearAsyncNamespaceTombstone drops any exclusive-mode async-delete tombstone
// for path after an upper data plane (such as extent) creates a fresh object
// at path above writeback. Safe to call when exclusive async namespace mode is
// disabled (no-op).
func (w *Writeback) ClearAsyncNamespaceTombstone(path string) {
	if w == nil || w.asyncNS == nil {
		return
	}
	w.asyncNS.ClearTombstone(path)
}

// HasPendingClassicImage reports whether the classic small-file writeback cache
// currently holds an unlanded staged image for path (not promoted to extent).
// Used in exclusive mode so extent.Handler skips redundant remote layout HEADs
// when immediately reopening a locally staged or coalesced-renamed file.
func (w *Writeback) HasPendingClassicImage(path string) bool {
	if w == nil || w.wbCache == nil || w.wasRecentlyPromoted(path) {
		return false
	}
	meta, ok := w.wbCache.GetMeta(path)
	if !ok || meta == nil {
		return false
	}
	return !w.extentRouteAllowed(path, meta.Size)
}

func (w *Writeback) beforeAsyncUpload(ctx context.Context, localPath string) error {
	if w == nil || w.asyncNS == nil {
		return nil
	}
	return w.asyncNS.WaitBeforeUpload(ctx, localPath)
}

func splitParentBaseLocal(p string) (string, string) {
	clean := nsCleanPath(p)
	if clean == "/" {
		return "", ""
	}
	dir := pathpkg.Dir(clean)
	if dir == "." || dir == "" {
		dir = "/"
	}
	return dir, pathpkg.Base(clean)
}

func (w *Writeback) handleExclusiveAsyncMkdir(ctx context.Context, op *fs.Op, canonDir string, next fs.Next) (fs.Result, error) {
	if w.rolledBack.Load() {
		return fs.Result{}, errLayerRolledBack
	}
	if canonDir == "/" {
		return fs.Result{}, syscall.EEXIST
	}
	if w.hasLiveUnlandedCreate(canonDir) || w.hasPendingNewState(canonDir) {
		return fs.Result{}, syscall.EEXIST
	}
	if _, ok := w.asyncNS.IsPendingDir(canonDir); ok {
		return fs.Result{}, syscall.EEXIST
	}
	parent, base := splitParentBaseLocal(canonDir)
	nc, _ := w.namespace.(exclusiveLookupCache)
	parentPending := false
	parentRemoteMayExist := false
	if parent != "" && parent != "/" {
		if w.asyncNS.IsTombstoned(parent) {
			return fs.Result{}, syscall.ENOENT
		}
		if w.hasLiveUnlandedCreate(parent) || w.hasPendingNewState(parent) {
			return fs.Result{}, syscall.ENOTDIR
		}
		_, parentRemoteMayExist, parentPending = w.asyncNS.PendingDirState(parent)
	}
	if nc != nil {
		if base != "" {
			if _, kind := nc.LookupNamespace(parent, base); kind == fs.LookupPositive && !w.asyncNS.IsTombstoned(canonDir) {
				return fs.Result{}, syscall.EEXIST
			}
		}
		if parent != "" && parent != "/" && !parentPending {
			gp, pbase := splitParentBaseLocal(parent)
			if pbase != "" {
				item, kind := nc.LookupNamespace(gp, pbase)
				if kind == fs.LookupPositive && !item.IsDir {
					return fs.Result{}, syscall.ENOTDIR
				}
				if kind == fs.LookupNegative || kind == fs.LookupCompleteMiss || kind == fs.LookupSessionMiss {
					return fs.Result{}, syscall.ENOENT
				}
			}
		}
	}

	// Only enqueue asynchronously when canonDir is provably absent locally; on
	// a cold unlisted parent, fall back synchronously so pre-existing remote
	// files or directories return EEXIST instead of being swallowed or chmodded.
	provablyAbsent := w.asyncNS.IsTombstoned(canonDir) || (parentPending && !parentRemoteMayExist)
	if !provablyAbsent && nc != nil && base != "" {
		if _, kind := nc.LookupNamespace(parent, base); kind == fs.LookupNegative || kind == fs.LookupCompleteMiss || kind == fs.LookupSessionMiss {
			provablyAbsent = true
		}
	}
	if !provablyAbsent {
		if err := w.asyncNS.WaitPath(ctx, canonDir); err != nil {
			return fs.Result{}, mapErr(err)
		}
		res, err := next(ctx, op)
		if err == nil {
			w.asyncNS.ClearTombstone(canonDir)
			w.asyncNS.MarkAncestorsRemoteMayExist(canonDir)
		}
		return res, err
	}

	mode := op.Mode & 0o7777
	if err := w.asyncNS.EnqueueMkdir(canonDir, mode); err != nil {
		return fs.Result{}, mapErr(err)
	}
	return fs.Result{Attr: &fs.Attr{Kind: fs.KindDir, Mode: mode}}, nil
}

func (w *Writeback) handleExclusiveAsyncUnlink(ctx context.Context, op *fs.Op) (fs.Result, error, bool) {
	if op.Path != "/" {
		if _, cerr := pathutil.Canonicalize(op.Path); cerr != nil {
			return fs.Result{}, nil, false
		}
	}
	if w.rolledBack.Load() {
		return fs.Result{}, errLayerRolledBack, true
	}
	if w.survivorOf != nil {
		if surv, ok := w.survivorOf(op.Path); ok && surv != "" {
			if err := w.asyncNS.WaitPathIgnoringChmodFailures(ctx, op.Path, false); err != nil {
				return fs.Result{}, mapErr(err), true
			}
			if err := w.asyncNS.WaitPath(ctx, surv); err != nil {
				return fs.Result{}, mapErr(err), true
			}
			return fs.Result{}, nil, false
		}
	}
	if w.hasLiveHandleAtPath(op.Path) {
		if err := w.asyncNS.WaitPathIgnoringChmodFailures(ctx, op.Path, false); err != nil {
			return fs.Result{}, mapErr(err), true
		}
		return fs.Result{}, nil, false
	}
	if w.debounce != nil {
		w.debounce.Cancel(op.Path)
	}
	// If already tombstoned with no local recreation staged, this is an
	// idempotent delete of an already-deleted entry (0 HTTP calls).
	if w.asyncNS.IsTombstoned(op.Path) && !w.hasPendingLocalState(op.Path) {
		return fs.Result{}, nil, true
	}

	// Cancel any queued CommitQueue work outside pathLocks (matching sync
	// unlink's lock order) and detect whether the queue held an unlanded
	// PendingNew entry that never committed.
	canceledQueueUnlandedNew := false
	if w.queue != nil && w.queue.HasPath(op.Path) {
		preSeq := w.queue.CommitSeq(op.Path)
		wasQueueNew := false
		if w.opts.Staging != nil && w.opts.Staging.Pending != nil {
			if pm, ok := w.opts.Staging.Pending.GetMeta(op.Path); ok && pm != nil && pm.Kind == staging.PendingNew {
				wasQueueNew = true
			}
		}
		if err := w.queue.CancelPath(op.Path); err != nil {
			return fs.Result{}, err, true
		}
		w.queue.ReclaimOrphanRetainedShadow(op.Path)
		if wasQueueNew && w.queue.CommitSeq(op.Path) == preSeq {
			canceledQueueUnlandedNew = true
		}
	}

	// Claim the uploader's per-path gate BEFORE pathLocks (matching OnSuccess's
	// lock order: inflight gate -> pathLocks). Succeeding here proves no worker
	// has begun reading or uploading op.Path even if it already popped op.Path
	// into a batch-collection window.
	releaseUp, gotGate := w.uploader.TryAcquirePath(op.Path)
	if gotGate {
		uUnlock := w.pathLocks.lock(op.Path)
		if w.rolledBack.Load() {
			uUnlock()
			releaseUp()
			return fs.Result{}, errLayerRolledBack, true
		}
		if w.uploader != nil {
			w.uploader.CancelQueued(op.Path)
		}
		var cacheMeta *staging.WriteBackMeta
		var hasCacheMeta bool
		if w.wbCache != nil {
			cacheMeta, hasCacheMeta = w.wbCache.GetMeta(op.Path)
		}
		// Coalesce create+unlink when the file was created locally as PendingNew
		// and never landed or began uploading remotely: 0 PUTs, 0 HEADs, 0 DELETEs.
		if !w.everLanded(op.Path) &&
			((hasCacheMeta && cacheMeta != nil && cacheMeta.Kind == staging.PendingNew) || canceledQueueUnlandedNew) {
			if w.wbCache != nil {
				w.wbCache.Remove(op.Path)
				w.wbCache.ClearViewLoss(op.Path)
			}
			w.asyncNS.CancelQueuedChmods(op.Path, false)
			if seq := w.asyncNS.LatestPendingDeleteSeq(op.Path); seq > 0 {
				w.asyncNS.RearmTombstone(op.Path, seq)
			}
			uUnlock()
			releaseUp()
			if !w.hasLiveHandleAtPath(op.Path) && w.unlinkedShadowServed(op.Path) {
				w.dropUnlinkedShadow(op.Path)
			}
			return fs.Result{}, nil, true
		}
		if w.wbCache != nil {
			w.wbCache.Remove(op.Path)
			w.wbCache.ClearViewLoss(op.Path)
		}
		w.forgetLanded(op.Path)
		err := w.asyncNS.EnqueueDelete(op.Path)
		uUnlock()
		releaseUp()
		if !w.hasLiveHandleAtPath(op.Path) && w.unlinkedShadowServed(op.Path) {
			w.dropUnlinkedShadow(op.Path)
		}
		if err != nil {
			return fs.Result{}, mapErr(err), true
		}
		return fs.Result{}, nil, true
	}

	// An upload for op.Path is genuinely in flight on the wire: wait for it to
	// settle so its OnSuccess callback cannot resurrect landed/cache state
	// after Unlink returns, then enqueue the remote DELETE asynchronously.
	w.waitUploaderPath(op.Path)
	uUnlock := w.pathLocks.lock(op.Path)
	if w.rolledBack.Load() {
		uUnlock()
		return fs.Result{}, errLayerRolledBack, true
	}
	if w.wbCache != nil {
		w.wbCache.Remove(op.Path)
		w.wbCache.ClearViewLoss(op.Path)
	}
	w.forgetLanded(op.Path)
	err := w.asyncNS.EnqueueDelete(op.Path)
	uUnlock()
	if !w.hasLiveHandleAtPath(op.Path) && w.unlinkedShadowServed(op.Path) {
		w.dropUnlinkedShadow(op.Path)
	}
	if err != nil {
		return fs.Result{}, mapErr(err), true
	}
	return fs.Result{}, nil, true
}

func (w *Writeback) hasLiveHandleUnderPrefix(prefix string) bool {
	w.regMu.Lock()
	defer w.regMu.Unlock()
	for p, set := range w.liveByPath {
		if len(set) > 0 && strings.HasPrefix(p, prefix) {
			return true
		}
	}
	return false
}

// HasPendingUnder checks a subtree and exact hardlink aliases without
// waiting on uploads or taking writeback path locks.
func (w *Writeback) HasPendingUnder(path string, aliases ...string) bool {
	if w.wbCache != nil && w.wbCache.HasPendingUnder(path, aliases...) || w.asyncNS.hasPendingOverlap(path) {
		return true
	}
	for _, alias := range aliases {
		if w.asyncNS.hasPendingOverlap(alias) {
			return true
		}
	}
	matches := func(p string) bool { return nsPathsOverlap(path, p) || slices.Contains(aliases, p) }
	if w.queue.hasUnsettled(matches) {
		return true
	}
	// live contains writable owners only. liveByPath also contains clean readers.
	busy := false
	w.live.Range(func(key, _ any) bool {
		busy = matches(key.(string))
		return !busy
	})
	if !busy && w.opts.Staging != nil && w.opts.Staging.Pending != nil {
		for p := range w.opts.Staging.Pending.ListPendingPaths() {
			if matches(p) {
				return true
			}
		}
	}
	return busy
}

func (w *Writeback) hasPendingUnderPrefix(prefix string) bool {
	if w.wbCache != nil && len(w.wbCache.ListByPrefix(prefix)) > 0 {
		return true
	}
	if w.opts.Staging != nil && w.opts.Staging.Pending != nil {
		for p := range w.opts.Staging.Pending.ListPendingPaths() {
			if strings.HasPrefix(p, prefix) {
				return true
			}
		}
	}
	return false
}

func (w *Writeback) handleExclusiveAsyncRmdir(ctx context.Context, op *fs.Op) (fs.Result, error, bool) {
	dir := nsCleanPath(op.Path)
	if dir == "/" {
		return fs.Result{}, nil, false
	}
	if _, cerr := pathutil.CanonicalizeDir(dir); cerr != nil {
		return fs.Result{}, nil, false
	}
	if w.rolledBack.Load() {
		return fs.Result{}, errLayerRolledBack, true
	}
	if w.asyncNS.IsTombstoned(dir) {
		return fs.Result{}, nil, true
	}
	prefix := dir + "/"
	if w.hasLiveHandleUnderPrefix(prefix) || w.hasPendingUnderPrefix(prefix) || w.asyncNS.HasPendingDirUnderPrefix(dir) {
		return fs.Result{}, syscall.ENOTEMPTY, true
	}

	_, remoteMayExist, isPendingDir := w.asyncNS.PendingDirState(dir)
	pureLocalPendingDir := isPendingDir && !remoteMayExist
	if dc, ok := w.namespace.(exclusiveRmdirCache); ok {
		tombstones := w.asyncNS.TombstoneSetUnder(dir)
		if dc.HasPositiveEntriesExceptTombstones(dir, tombstones) {
			return fs.Result{}, syscall.ENOTEMPTY, true
		}
		if !pureLocalPendingDir && !dc.CanAnswerMisses(dir) {
			// Unknown cold remote directory (including a pending directory
			// materialized remotely by a landed child): cannot prove emptiness
			// locally, so drain overlapping async ops and fall back to
			// synchronous rmdir.
			if err := w.asyncNS.WaitPathIgnoringChmodFailures(ctx, dir, true); err != nil {
				return fs.Result{}, mapErr(err), true
			}
			return fs.Result{}, nil, false
		}
	} else if !pureLocalPendingDir {
		if err := w.asyncNS.WaitPathIgnoringChmodFailures(ctx, dir, true); err != nil {
			return fs.Result{}, mapErr(err), true
		}
		return fs.Result{}, nil, false
	}

	// Coalesce mkdir+rmdir before the mkdir even started when nothing under
	// the directory touched the server: 0 HTTP requests.
	if canceled, needRemote := w.asyncNS.TryCancelPendingMkdir(dir); canceled && !needRemote {
		return fs.Result{}, nil, true
	}

	if err := w.asyncNS.EnqueueRmdir(dir); err != nil {
		return fs.Result{}, mapErr(err), true
	}
	return fs.Result{}, nil, true
}

func (w *Writeback) allLiveHandlesPureNew(path string) bool {
	w.regMu.Lock()
	set := w.liveByPath[path]
	handles := make([]*bufferingHandle, 0, len(set))
	for h := range set {
		handles = append(handles, h)
	}
	w.regMu.Unlock()
	if len(handles) == 0 {
		return false
	}
	for _, h := range handles {
		h.mu.Lock()
		pure := h.isNew && !h.landed && !h.unlinked && h.extent == nil
		h.mu.Unlock()
		if !pure {
			return false
		}
	}
	return true
}

func (w *Writeback) isExclusiveRenameTargetAbsent(newPath string) bool {
	if w.everLanded(newPath) {
		return false
	}
	if w.asyncNS.IsTombstoned(newPath) {
		return true
	}
	parent, base := splitParentBaseLocal(newPath)
	if nc, ok := w.namespace.(exclusiveLookupCache); ok && base != "" {
		_, kind := nc.LookupNamespace(parent, base)
		switch kind {
		case fs.LookupPositive:
			return false
		case fs.LookupNegative, fs.LookupCompleteMiss, fs.LookupSessionMiss:
			return true
		}
	}
	if parent != "" {
		if _, remoteMayExist, ok := w.asyncNS.PendingDirState(parent); ok && !remoteMayExist {
			return true
		}
	}
	return false
}

// provableSingleLinkClassicBaseRev returns the remote revision of newPath when
// this mount can prove locally that newPath is an existing single-link classic
// regular file (not a directory, symlink, hardlink, extent file, or append-log).
func (w *Writeback) provableSingleLinkClassicBaseRev(newPath string) (int64, bool) {
	if w.disallowClassicOverwrite != nil && w.disallowClassicOverwrite(newPath) {
		return 0, false
	}
	if w.wasRecentlyPromoted(newPath) {
		return 0, false
	}
	if w.survivorOf != nil {
		if surv, ok := w.survivorOf(newPath); ok && surv != "" {
			return 0, false
		}
	}
	parent, base := splitParentBaseLocal(newPath)
	var (
		hasItem bool
		item    fs.DirEntryInfo
	)
	if nc, ok := w.namespace.(exclusiveLookupCache); ok && base != "" {
		var kind fs.LookupKind
		item, kind = nc.LookupNamespace(parent, base)
		if kind == fs.LookupPositive {
			hasItem = true
			if item.IsDir || (item.HasMode && item.Mode&uint32(syscall.S_IFMT) == uint32(syscall.S_IFLNK)) || item.Nlink > 1 {
				return 0, false
			}
		}
	}
	if w.wbCache != nil {
		if dstMeta, ok := w.wbCache.GetMeta(newPath); ok && dstMeta != nil {
			if dstMeta.Kind == staging.PendingOverwrite && dstMeta.BaseRev > 0 {
				return dstMeta.BaseRev, true
			}
			return 0, false
		}
	}
	if rev, _, _, ok := w.landedRecord(newPath); ok && rev > 0 {
		// This mount's classic writeback landed newPath itself.
		return rev, true
	}
	if hasItem && item.Rev > 0 {
		if w.classicTargetChecker != nil {
			if w.classicTargetChecker(newPath, item.Rev) {
				return item.Rev, true
			}
			return 0, false
		}
		if w.opts.ExtentOpener == nil {
			return item.Rev, true
		}
	}
	return 0, false
}

// tryExclusiveCoalescedRename rekeys an unlanded local PendingNew file directly
// onto newPath in wbCache (saving PUT(oldPath) + HEAD(oldPath) + POST ?rename).
//
// Two safe cases are coalesced:
//  1. Target absent (or itself an unlanded PendingNew): rekey PendingNew to newPath.
//  2. Target is a provably single-link classic regular file with known BaseRev:
//     rekey as PendingOverwrite(BaseRev) with the source's mode (1 atomic PUT).
//
// Everything else (already-landed sources, directories, open destination fds,
// hardlinks, extent files, unknown remote targets) returns handled=false so
// OpRename drains overlapping async ops and executes synchronously.
func (w *Writeback) tryExclusiveCoalescedRename(op *fs.Op) (fs.Result, error, bool) {
	if w.rolledBack.Load() {
		return fs.Result{}, errLayerRolledBack, true
	}
	oldPath := nsCleanPath(op.Path)
	newPath := nsCleanPath(op.Path2)
	if oldPath == newPath || oldPath == "/" || newPath == "/" {
		return fs.Result{}, nil, false
	}
	if w.disallowClassicOverwrite != nil && w.disallowClassicOverwrite(newPath) {
		return fs.Result{}, nil, false
	}
	if w.wbCache == nil || w.uploader == nil {
		return fs.Result{}, nil, false
	}
	if w.hasLiveHandleAtPath(newPath) {
		return fs.Result{}, nil, false
	}
	if w.survivorOf != nil {
		if surv, ok := w.survivorOf(oldPath); ok && surv != "" {
			return fs.Result{}, nil, false
		}
		if surv, ok := w.survivorOf(newPath); ok && surv != "" {
			return fs.Result{}, nil, false
		}
	}
	if w.queue != nil && (w.queue.HasPath(oldPath) || w.queue.HasPath(newPath)) {
		return fs.Result{}, nil, false
	}
	if w.opts.Staging != nil && w.opts.Staging.Pending != nil &&
		(w.opts.Staging.Pending.HasPending(oldPath) || w.opts.Staging.Pending.HasPending(newPath)) {
		return fs.Result{}, nil, false
	}
	if _, ok := w.asyncNS.IsPendingDir(oldPath); ok {
		return fs.Result{}, nil, false
	}
	if _, ok := w.asyncNS.IsPendingDir(newPath); ok {
		return fs.Result{}, nil, false
	}
	if w.debounce != nil {
		w.debounce.Cancel(oldPath)
		w.debounce.Cancel(newPath)
	}

	tryAcquirePair := func(a, b string) (func(), bool) {
		first, second := a, b
		if second < first {
			first, second = second, first
		}
		rel1, ok1 := w.uploader.TryAcquirePath(first)
		if !ok1 {
			return nil, false
		}
		rel2, ok2 := w.uploader.TryAcquirePath(second)
		if !ok2 {
			rel1()
			return nil, false
		}
		return func() {
			rel2()
			rel1()
		}, true
	}

	// Open unlanded create renamed onto an absent target before close.
	if w.hasLiveHandleAtPath(oldPath) {
		if w.everLanded(oldPath) || !w.allLiveHandlesPureNew(oldPath) || !w.isExclusiveRenameTargetAbsent(newPath) {
			return fs.Result{}, nil, false
		}
		releaseGates, gotGates := tryAcquirePair(oldPath, newPath)
		if !gotGates {
			return fs.Result{}, nil, false
		}
		unlock := w.lockRenamePaths(oldPath, newPath)
		w.uploader.CancelQueued(oldPath)
		if w.everLanded(oldPath) {
			unlock()
			releaseGates()
			return fs.Result{}, nil, false
		}
		if oldMeta, ok := w.wbCache.GetMeta(oldPath); ok && oldMeta != nil {
			if oldMeta.Kind != staging.PendingNew || w.extentRouteAllowed(newPath, oldMeta.Size) {
				unlock()
				releaseGates()
				return fs.Result{}, nil, false
			}
			w.uploader.CancelQueued(newPath)
			if !w.wbCache.RenamePending(oldPath, newPath) {
				unlock()
				releaseGates()
				return fs.Result{}, nil, false
			}
			w.retarget(oldPath, newPath)
			w.asyncNS.ClearTombstone(newPath)
			shouldSubmit := !w.hasUnclosedStagedCacheOwner(newPath)
			unlock()
			releaseGates()
			if shouldSubmit {
				w.uploader.Submit(newPath)
			}
			return fs.Result{}, nil, true
		}
		w.retarget(oldPath, newPath)
		w.asyncNS.ClearTombstone(newPath)
		unlock()
		releaseGates()
		return fs.Result{}, nil, true
	}

	// Closed unlanded PendingNew in wbCache. Claim uploader gates BEFORE
	// pathLocks so workers waiting in a batch window do not start uploading
	// oldPath while we rekey it onto newPath.
	releaseGates, gotGates := tryAcquirePair(oldPath, newPath)
	if !gotGates {
		return fs.Result{}, nil, false
	}
	unlock := w.lockRenamePaths(oldPath, newPath)
	w.uploader.CancelQueued(oldPath)
	oldMeta, ok := w.wbCache.GetMeta(oldPath)
	if !ok || oldMeta == nil || oldMeta.Kind != staging.PendingNew || w.everLanded(oldPath) {
		unlock()
		releaseGates()
		return fs.Result{}, nil, false
	}
	if w.extentRouteAllowed(newPath, oldMeta.Size) {
		unlock()
		releaseGates()
		return fs.Result{}, nil, false
	}

	// Subcase A: destination is absent remotely or is itself an unlanded PendingNew.
	dstMeta, dstHasMeta := w.wbCache.GetMeta(newPath)
	dstIsUnlandedNew := dstHasMeta && dstMeta != nil && dstMeta.Kind == staging.PendingNew && !w.everLanded(newPath)
	if dstIsUnlandedNew || (!dstHasMeta && w.isExclusiveRenameTargetAbsent(newPath)) {
		w.uploader.CancelQueued(newPath)
		if !w.wbCache.RenamePending(oldPath, newPath) {
			unlock()
			releaseGates()
			return fs.Result{}, nil, false
		}
		w.asyncNS.CancelQueuedChmods(newPath, false)
		w.asyncNS.ClearTombstone(newPath)
		unlock()
		releaseGates()
		w.uploader.Submit(newPath)
		return fs.Result{}, nil, true
	}

	// Subcase B: destination exists remotely and is provably a single-link
	// classic file with known revision. Convert the rename into a single
	// atomic PendingOverwrite PUT on newPath (0 POST ?rename, 0 PUT oldPath).
	if baseRev, ok := w.provableSingleLinkClassicBaseRev(newPath); ok && baseRev > 0 {
		srcMode := uint32(0o644)
		if oldMeta.HasMode {
			srcMode = oldMeta.Mode & 0o7777
		}
		w.uploader.CancelQueued(newPath)
		if !w.wbCache.RenamePendingAsOverwrite(oldPath, newPath, baseRev, srcMode) {
			unlock()
			releaseGates()
			return fs.Result{}, nil, false
		}
		w.asyncNS.CancelQueuedChmods(newPath, false)
		w.asyncNS.ClearTombstone(newPath)
		unlock()
		releaseGates()
		w.uploader.Submit(newPath)
		return fs.Result{}, nil, true
	}

	unlock()
	releaseGates()
	return fs.Result{}, nil, false
}

// overlayAsyncNSList filters out tombstoned remote entries and merges locally
// pending directories before overlayPendingListAttrs overlays pending files.
func (w *Writeback) overlayAsyncNSList(dir string, entries []fs.Entry) []fs.Entry {
	if w.asyncNS == nil {
		return entries
	}
	out := make([]fs.Entry, 0, len(entries))
	seen := make(map[string]struct{}, len(entries))
	for _, e := range entries {
		childPath := pathutil.JoinPath(dir, e.Name)
		if w.asyncNS.IsTombstoned(childPath) && !w.hasPendingLocalState(childPath) && !w.hasLiveUnlandedCreate(childPath) {
			continue
		}
		seen[e.Name] = struct{}{}
		out = append(out, e)
	}
	for _, pd := range w.asyncNS.PendingDirsUnder(dir) {
		if _, dup := seen[pd.Name]; dup {
			continue
		}
		seen[pd.Name] = struct{}{}
		out = append(out, pd)
	}
	return out
}

func isRegularOrDirModeBits(mode uint32) bool {
	ft := mode & uint32(syscall.S_IFMT)
	return ft == 0 || ft == uint32(syscall.S_IFREG) || ft == uint32(syscall.S_IFDIR)
}

func (w *Writeback) hasLiveAliasHandle(ino uint64, path string) bool {
	if w.inodes == nil {
		return false
	}
	fileIno := w.fileInoOf(path, ino, false)
	if fileIno == 0 {
		return false
	}
	for _, alias := range w.inodeAliasPaths(fileIno, path) {
		if alias == path {
			continue
		}
		if w.hasLiveHandleAtPath(alias) {
			return true
		}
	}
	return false
}

type localChmodTarget struct {
	isDir          bool
	size           int64
	rev            int64
	mtime          time.Time
	prevMode       uint32
	hasPrevMode    bool
	baseItem       fs.DirEntryInfo
	hasBaseItem    bool
	fromPendingDir bool
}

func (w *Writeback) resolveLocalChmodTarget(op *fs.Op) (localChmodTarget, bool) {
	// 1. In-flight exclusive async Mkdir for this directory (a still-queued
	//    Mkdir is folded in-place by UpdatePendingDirMode / EnqueueChmod).
	if pmode, _, pendingDir := w.asyncNS.PendingDirState(op.Path); pendingDir {
		return localChmodTarget{
			isDir:          true,
			prevMode:       pmode & 0o7777,
			hasPrevMode:    true,
			fromPendingDir: true,
		}, true
	}

	if op.KnownAttr != nil && !op.KnownAttr.IsDir() && op.KnownAttr.Nlink > 1 {
		return localChmodTarget{}, false
	}

	// 2. Fresh positive DirCache entry.
	parent, base := splitParentBaseLocal(op.Path)
	if nc, canLookup := w.namespace.(exclusiveLookupCache); canLookup && base != "" {
		if item, kind := nc.LookupNamespace(parent, base); kind == fs.LookupPositive {
			if item.HasMode && !isRegularOrDirModeBits(item.Mode) {
				return localChmodTarget{}, false
			}
			if !item.IsDir && item.Nlink > 1 {
				return localChmodTarget{}, false
			}
			sz := item.Size
			r := item.Rev
			if !item.IsDir {
				if la, lok := w.landedAttr(op.Path); lok && !la.IsDir() && la.Rev >= r {
					sz = la.Size
					if la.Rev > r {
						r = la.Rev
					}
				}
			}
			pm, hpm := item.Mode&0o7777, item.HasMode
			if !hpm && op.KnownAttr != nil && op.KnownAttr.HasMode {
				pm, hpm = op.KnownAttr.Mode&0o7777, true
			}
			return localChmodTarget{
				isDir:       item.IsDir,
				size:        sz,
				rev:         r,
				mtime:       item.Mtime,
				prevMode:    pm,
				hasPrevMode: hpm,
				baseItem:    item,
				hasBaseItem: true,
			}, true
		}
	}

	// 3. Recently landed regular file on this mount.
	if la, lok := w.landedAttr(op.Path); lok && !la.IsDir() {
		if op.KnownAttr != nil && (op.KnownAttr.IsDir() || op.KnownAttr.Kind == fs.KindSymlink || op.KnownAttr.Nlink > 1 || !isRegularOrDirModeBits(op.KnownAttr.Mode)) {
			return localChmodTarget{}, false
		}
		var pm uint32
		var hpm bool
		if op.KnownAttr != nil && op.KnownAttr.HasMode {
			pm, hpm = op.KnownAttr.Mode&0o7777, true
		}
		return localChmodTarget{
			isDir:       false,
			size:        la.Size,
			rev:         la.Rev,
			mtime:       la.Mtime,
			prevMode:    pm,
			hasPrevMode: hpm,
		}, true
	}

	// 4. Facade's live kernel inode entry (survives past DirCache TTL during
	//    long tar/unzip/build runs). Directories are always safe; regular files
	//    require Nlink <= 1 and either a non-invalidated Rev > 0 or exclusive mode.
	if ka := op.KnownAttr; ka != nil {
		if ka.Kind != fs.KindDir && ka.Kind != fs.KindFile {
			return localChmodTarget{}, false
		}
		if !isRegularOrDirModeBits(ka.Mode) {
			return localChmodTarget{}, false
		}
		if ka.IsDir() {
			return localChmodTarget{
				isDir:       true,
				rev:         ka.Rev,
				mtime:       ka.Mtime,
				prevMode:    ka.Mode & 0o7777,
				hasPrevMode: ka.HasMode,
			}, true
		}
		if ka.Nlink > 1 {
			return localChmodTarget{}, false
		}
		if ka.Rev > 0 || w.opts.Exclusive {
			return localChmodTarget{
				isDir:       false,
				size:        ka.Size,
				rev:         ka.Rev,
				mtime:       ka.Mtime,
				prevMode:    ka.Mode & 0o7777,
				hasPrevMode: ka.HasMode,
			}, true
		}
	}

	return localChmodTarget{}, false
}

// tryAsyncChmod handles a clean-path chmod asynchronously in PolicyWriteBack
// (both default and --exclusive mounts) when the target node's kind and size
// are already known locally. Cold paths, symlinks, special files, hardlinked
// files (nlink > 1 or live sibling alias), root "/", published-layer guarded
// entries, combined mode+size requests, and mounts whose token was refused
// chmod (HTTP 403) fall back synchronously to next(ctx, op).
func (w *Writeback) tryAsyncChmod(op *fs.Op) (fs.Result, error, bool) {
	if w.asyncNS == nil || w.opts.Policy != PolicyWriteBack || op.Path == "" || op.Path == "/" {
		return fs.Result{}, nil, false
	}
	if op.LocalSetAttr != nil || w.chmodForbidden.Load() {
		return fs.Result{}, nil, false
	}
	if w.rolledBack.Load() {
		return fs.Result{}, errLayerRolledBack, true
	}
	if w.asyncNS.IsTombstoned(op.Path) {
		return fs.Result{}, fs.ErrNotFound, true
	}
	if w.opts.Staging != nil && w.opts.Staging.Pending != nil && w.opts.Staging.Pending.HasPending(op.Path) {
		return fs.Result{}, nil, false
	}
	if w.survivorOf != nil {
		if surv, ok := w.survivorOf(op.Path); ok && surv != "" {
			return fs.Result{}, nil, false
		}
	}
	if w.hasLiveAliasHandle(op.Ino, op.Path) {
		return fs.Result{}, nil, false
	}

	// Capture revert generation BEFORE sampling DirCache/KnownAttr so if an
	// earlier chmod fails and reverts between sampling and enqueue,
	// EnqueueChmodChecked detects the stale baseline and falls back
	// synchronously instead of recording the rejected mode as prevMode.
	preRevertGen := w.chmodRevertGen.Load()
	target, ok := w.resolveLocalChmodTarget(op)
	if !ok {
		return fs.Result{}, nil, false
	}
	mtime := target.mtime
	if !op.Mtime.IsZero() {
		mtime = op.Mtime
	}

	mode := op.Mode & 0o7777
	chmodSeq, enqueued, err := w.asyncNS.EnqueueChmodChecked(op.Path, target.isDir, mode, target.prevMode, target.hasPrevMode, func() bool {
		return w.chmodRevertGen.Load() != preRevertGen || w.chmodForbidden.Load()
	})
	if err != nil {
		return fs.Result{}, mapErr(err), true
	}
	if !enqueued {
		return fs.Result{}, nil, false
	}

	var nlink uint32
	var resourceID string
	if target.hasBaseItem {
		nlink = target.baseItem.Nlink
		resourceID = target.baseItem.ResourceID
	} else if op.KnownAttr != nil {
		nlink = op.KnownAttr.Nlink
		resourceID = op.KnownAttr.ResourceID
	}
	if !target.isDir && nlink == 0 {
		nlink = 1
	}

	// Keep an already-cached DirCache entry's mode consistent without altering
	// its LocalMutation flag or FreshUntil deadline (a chmod must never turn a
	// listing-derived Size/Rev into a trusted LocalMutation row). Only a
	// locally pending async Mkdir with no DirCache row yet uses Upsert.
	if w.namespace != nil {
		parent, base := splitParentBaseLocal(op.Path)
		if base != "" && !w.chmodForbidden.Load() && w.chmodRevertGen.Load() == preRevertGen {
			updated := false
			if mu, ok := w.namespace.(exclusiveModeUpdater); ok {
				updated = mu.UpdateMode(parent, base, mode, op.Mtime)
			}
			if !updated && target.fromPendingDir {
				w.namespace.Upsert(parent, fs.DirEntryInfo{
					Name:          base,
					IsDir:         true,
					Mode:          mode,
					HasMode:       true,
					Mtime:         mtime,
					LocalMutation: true,
				})
			}
			// Dekker check against a fast 403/500/404 revert callback that
			// bumped chmodRevertGen and invalidated parent concurrently above.
			if w.chmodForbidden.Load() || w.chmodRevertGen.Load() != preRevertGen {
				w.namespace.Invalidate(parent)
			}
		}
	}

	kind := fs.KindFile
	size := target.size
	if target.isDir {
		kind = fs.KindDir
		size = 0
	}
	return fs.Result{
		Attr: &fs.Attr{
			Kind:       kind,
			Mode:       mode,
			Size:       size,
			Rev:        target.rev,
			Mtime:      mtime,
			Nlink:      nlink,
			ResourceID: resourceID,
		},
		AsyncChmodSeq: chmodSeq,
	}, nil, true
}

func (w *Writeback) onAsyncChmodRevert(path string, seq uint64, outcome asyncChmodOutcome, stillCurrent bool, prevMode uint32, hasPrevMode bool) {
	if outcome == chmodOutcomeForbidden {
		w.chmodForbidden.Store(true)
	}
	if !stillCurrent || path == "" {
		return
	}
	// Do not disturb a path that has since acquired a live writable handle or
	// newer staged local state. Clean O_RDONLY readers must not suppress
	// rollback of rejected or vanished chmods.
	if w.handleFor(path) != nil || w.hasPendingLocalState(path) {
		return
	}
	w.chmodRevertGen.Add(1)
	if outcome == chmodOutcomeNotFoundDropped {
		w.forgetLanded(path)
	}
	if w.namespace != nil {
		parent, _ := splitParentBaseLocal(path)
		if parent != "" {
			w.namespace.Invalidate(parent)
		}
	}
	if w.opts.Events != nil {
		ev := fs.Event{
			Kind:      fs.EventInvalidated,
			Path:      path,
			Epoch:     seq,
			ClearMode: true,
		}
		// For 403 or terminal errors, restore the last known remote mode so
		// directories (served from f.inodes under localDirAttrs) reflect real
		// permissions without a remote directory HEAD. For a 404-dropped chmod,
		// the target vanished remotely, so mark TargetNotFound=true so the
		// facade detaches a vanished directory binding and invalidates dentries.
		if outcome == chmodOutcomeNotFoundDropped {
			ev.TargetNotFound = true
		} else if hasPrevMode {
			ev.RestoreMode = prevMode
			ev.HasRestoreMode = true
		}
		w.opts.Events.Emit(ev)
	}
}

func (w *Writeback) onAsyncNSUnauthorized() {
	if w == nil || w.opts.Events == nil {
		return
	}
	if !w.authResetPending.CompareAndSwap(false, true) {
		return
	}
	go func() {
		defer w.authResetPending.Store(false)
		w.opts.Events.Emit(fs.Event{Kind: fs.EventCheckout, Path: "/", KernelInvalidate: true})
	}()
}
