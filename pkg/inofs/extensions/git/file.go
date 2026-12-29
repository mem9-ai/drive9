package git

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fusecomp/writebuffer"
	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* Shared Coherent Per-Inode Mutable Buffer */

// sharedGitBuf holds the single coherent mutable byte buffer and metadata state
// shared by all open descriptors and inode-level operations targeting a given
// workspace inode.
//
// Strict lock order:
//
//	mutatingPaths (sorted keys) -> sb.commitMu (sorted by ino) ->
//	w.uploadMu -> g.bufMu -> sb.mu (sorted by ino) -> w.mu -> g.pendingMu
//	(g.nodeMu is also a leaf lock below g.bufMu / sb.mu)
//
// Never acquire g.bufMu while holding sb.mu, and never hold sb.mu across remote
// overlay uploads.
type sharedGitBuf struct {
	g   *FS
	w   *workspace
	ino uint64

	// commitMu serializes remote whole-file overlay commits for this inode
	// without holding mu across network I/O.
	commitMu sync.Mutex

	mu sync.Mutex

	innerIno uint64
	path     string
	rel      string
	mode     uint32
	mtime    time.Time

	// Clean-tree base snapshot captured at first open so renames or tree
	// refreshes cannot lose the original blob identity before materialization.
	treeSHA  string
	treeHead string
	treeRel  string

	wb           *writebuffer.WriteBuffer
	refs         int
	writableRefs int
	dirty        bool
	dirtyGen     uint64
	committedGen uint64
	fresh        bool
	unlinked     bool
	unlinkedErr  error
	snapshotted  bool
	unlinkedAttr inofs.Attr
}

/* Open Workspace File Handle */

type gitFile struct {
	g        *FS
	sb       *sharedGitBuf
	ino      uint64
	flags    uint32
	writable bool

	released atomic.Bool
}

var _ inofs.File = (*gitFile)(nil)

func (g *FS) isGlobalSyncPolicy() bool {
	return g.syncPolicy == "write-sync" || g.syncPolicy == "strict"
}

func (g *FS) trackHandle(h *gitFile) {
	g.openHandles.Store(h, h.ino)
}

func (g *FS) untrackHandle(h *gitFile) {
	g.openHandles.Delete(h)
	if IsGitIno(h.ino) {
		g.releaseGitLocksIfDead(h.ino)
	}
}

/* Shared Inode Buffer Table Operations */

func (g *FS) sharedBufForIno(ino uint64) *sharedGitBuf {
	g.bufMu.Lock()
	sb := g.inodeBufs[ino]
	if sb != nil {
		sb.mu.Lock()
		unlinked := sb.unlinked
		sb.mu.Unlock()
		if unlinked {
			sb = nil
		}
	}
	g.bufMu.Unlock()
	return sb
}

func (g *FS) sharedBufOrUnlinkedForIno(ino uint64) *sharedGitBuf {
	g.bufMu.Lock()
	sb := g.inodeBufs[ino]
	if sb != nil {
		sb.mu.Lock()
		unlinked := sb.unlinked
		sb.mu.Unlock()
		if unlinked {
			sb = nil
		}
	}
	if sb == nil {
		sb = g.unlinkedBufs[ino]
	}
	g.bufMu.Unlock()
	return sb
}

func (g *FS) sharedBufForPath(wsID, rel string) *sharedGitBuf {
	g.bufMu.Lock()
	defer g.bufMu.Unlock()
	for _, sb := range g.inodeBufs {
		sb.mu.Lock()
		match := !sb.unlinked && sb.w != nil && sb.w.id == wsID && sb.rel == rel
		sb.mu.Unlock()
		if match {
			return sb
		}
	}
	return nil
}

func (g *FS) sharedBufsForPath(wsID, rel string) []*sharedGitBuf {
	g.bufMu.Lock()
	defer g.bufMu.Unlock()
	var out []*sharedGitBuf
	for _, sb := range g.inodeBufs {
		sb.mu.Lock()
		match := !sb.unlinked && sb.w != nil && sb.w.id == wsID && sb.rel == rel
		sb.mu.Unlock()
		if match {
			out = append(out, sb)
		}
	}
	return out
}

func (g *FS) sharedBufsForWorkspace(wsID string) []*sharedGitBuf {
	g.bufMu.Lock()
	defer g.bufMu.Unlock()
	var out []*sharedGitBuf
	for _, sb := range g.inodeBufs {
		sb.mu.Lock()
		match := !sb.unlinked && sb.w != nil && sb.w.id == wsID
		sb.mu.Unlock()
		if match {
			out = append(out, sb)
		}
	}
	return out
}

// acquireMutationGates acquires per-(wsID, rel) mutation gates in sorted
// lexicographic key order so concurrent Rename(a, b) + Rename(b, a) or
// Rename + Unlink can never deadlock.
//
// Caller MUST NOT hold sb.commitMu, w.uploadMu, g.bufMu, or sb.mu.
// The returned release closure is idempotent and releases every acquired gate.
func (g *FS) acquireMutationGates(ctx context.Context, keys ...string) (func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if len(keys) == 0 {
		return func() {}, nil
	}
	sorted := make([]string, 0, len(keys))
	for _, k := range keys {
		if k != "" {
			sorted = append(sorted, k)
		}
	}
	if len(sorted) == 0 {
		return func() {}, nil
	}
	sort.Strings(sorted)
	unique := sorted[:0]
	for _, k := range sorted {
		if len(unique) == 0 || unique[len(unique)-1] != k {
			unique = append(unique, k)
		}
	}

	type heldGate struct {
		key  string
		gate chan struct{}
	}
	acquired := make([]heldGate, 0, len(unique))
	releaseAll := func() {
		g.bufMu.Lock()
		for _, h := range acquired {
			if g.mutatingPaths[h.key] == h.gate {
				delete(g.mutatingPaths, h.key)
			}
		}
		g.bufMu.Unlock()
		for _, h := range acquired {
			close(h.gate)
		}
	}

	for _, key := range unique {
		for {
			g.bufMu.Lock()
			if existing := g.mutatingPaths[key]; existing != nil {
				g.bufMu.Unlock()
				select {
				case <-existing:
					continue
				case <-ctx.Done():
					releaseAll()
					return nil, ctx.Err()
				}
			}
			if g.mutatingPaths == nil {
				g.mutatingPaths = make(map[string]chan struct{})
			}
			gate := make(chan struct{})
			g.mutatingPaths[key] = gate
			acquired = append(acquired, heldGate{key: key, gate: gate})
			g.bufMu.Unlock()
			break
		}
	}

	var once sync.Once
	return func() {
		once.Do(releaseAll)
	}, nil
}

// waitMutationGate blocks until any in-flight mutation gate on (wsID, rel)
// closes. It returns waited=true when it blocked so callers can re-read
// nodeForIno in case the inode moved or was unlinked while gated.
//
// Caller MUST NOT hold sb.commitMu, w.uploadMu, g.bufMu, or sb.mu.
func (g *FS) waitMutationGate(ctx context.Context, wsID, rel string) (bool, error) {
	if rel == "" {
		return false, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	key := pendingKey(wsID, rel)
	g.bufMu.Lock()
	gate := g.mutatingPaths[key]
	g.bufMu.Unlock()
	if gate == nil {
		return false, nil
	}
	select {
	case <-gate:
		return true, nil
	case <-ctx.Done():
		return false, ctx.Err()
	}
}

// snapshotLiveBufsForPath snapshots all live open buffers targeting (w.id, rel)
// so cold descriptors retain the original content and metadata before an Unlink
// whiteout or Rename overwrite mutates remote or local overlay state.
//
// Caller MUST already hold the mutation gate for (w.id, rel) and w.uploadMu,
// and MUST NOT hold g.bufMu or sb.mu.
func (g *FS) snapshotLiveBufsForPath(ctx context.Context, w *workspace, rel string) error {
	for {
		g.bufMu.Lock()
		var needSnapshot []*sharedGitBuf
		for _, sb := range g.inodeBufs {
			sb.mu.Lock()
			match := !sb.unlinked && sb.w != nil && sb.w.id == w.id && sb.rel == rel
			needs := match && sb.refs > 0 && (!sb.snapshotted || sb.wb == nil || !sb.wb.CanMaterializeFull())
			sb.mu.Unlock()
			if needs {
				needSnapshot = append(needSnapshot, sb)
			}
		}
		g.bufMu.Unlock()
		if len(needSnapshot) == 0 {
			return nil
		}
		for _, sb := range needSnapshot {
			if err := sb.snapshotForUnlink(ctx); err != nil {
				return err
			}
		}
		if err := ctx.Err(); err != nil {
			return err
		}
	}
}

// commitUnlinkOrReplaceLocalState atomically finalizes local state after a
// remote Unlink whiteout or Rename destination overwrite succeeds:
//  1. Defense-in-depth: snapshots any live open buffer not yet fully
//     snapshotted (while w.overlay[rel] still holds the pre-mutation entry);
//     if a snapshot fails, records sb.unlinkedErr rather than silently turning
//     later reads into 0-byte EOF.
//  2. Under g.bufMu, marks all matching buffers unlinked, moves still-open
//     buffers into g.unlinkedBufs (discarding zero-ref buffers), atomically
//     sets w.overlay[rel] = entry while bumping g.latestPendingGen, and unlinks
//     viewPath from the inode path table.
//
// Caller MUST hold w.uploadMu and MUST NOT hold g.bufMu or sb.mu.
type detachTarget struct {
	rel      string
	viewPath string
	entry    *overlayEntry
}

func (g *FS) commitUnlinkOrReplaceLocalState(
	ctx context.Context,
	w *workspace,
	rel, viewPath string,
	entry overlayEntry,
) uint64 {
	inos, _ := g.commitDetachTargets(ctx, w, []detachTarget{
		{rel: rel, viewPath: viewPath, entry: &entry},
	}, false)
	if len(inos) == 0 {
		return 0
	}
	return inos[0]
}

// commitDetachTargets atomically snapshots and detaches all live buffers across
// the given workspace targets, updates each target's overlay entry while
// bumping its pending generation, and unlinks each target's path mapping.
//
// When abortIfUnsynced is true, the check-and-detach is atomic across ALL
// targets: while holding w.uploadMu, g.bufMu, and every matching sb.mu (in
// ascending sb.ino order), it verifies that NO target has a live dirty buffer
// or a retained pending writeback commit before mutating any buffer, overlay
// entry, or path mapping. If any target has unsynced local data, it returns
// (nil, false) without detaching any path.
//
// Caller MUST hold w.uploadMu and MUST NOT hold g.bufMu, sb.mu, w.mu, or
// g.pendingMu.
func (g *FS) commitDetachTargets(
	ctx context.Context,
	w *workspace,
	targets []detachTarget,
	abortIfUnsynced bool,
) ([]uint64, bool) {
	if len(targets) == 0 {
		return nil, true
	}
	targetRels := make(map[string]struct{}, len(targets))
	for _, t := range targets {
		targetRels[t.rel] = struct{}{}
	}

	var snapErrs map[*sharedGitBuf]error
	for {
		g.bufMu.Lock()
		var needSnapshot []*sharedGitBuf
		var matching []*sharedGitBuf
		for _, sb := range g.inodeBufs {
			sb.mu.Lock()
			match := !sb.unlinked && sb.w != nil && sb.w.id == w.id
			if match {
				_, match = targetRels[sb.rel]
			}
			dirty := match && sb.dirty
			needs := match && sb.refs > 0 && (!sb.snapshotted || sb.wb == nil || !sb.wb.CanMaterializeFull())
			sb.mu.Unlock()
			if !match {
				continue
			}
			if abortIfUnsynced && dirty {
				g.bufMu.Unlock()
				return nil, false
			}
			matching = append(matching, sb)
			if needs {
				if _, failed := snapErrs[sb]; !failed {
					needSnapshot = append(needSnapshot, sb)
				}
			}
		}
		if abortIfUnsynced {
			for _, t := range targets {
				if g.hasPendingCommit(w.id, t.rel) {
					g.bufMu.Unlock()
					return nil, false
				}
			}
		}
		if len(needSnapshot) > 0 {
			g.bufMu.Unlock()
			if snapErrs == nil {
				snapErrs = make(map[*sharedGitBuf]error, len(needSnapshot))
			}
			snapCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			for _, sb := range needSnapshot {
				if err := sb.snapshotForUnlink(snapCtx); err != nil {
					snapErrs[sb] = err
				}
			}
			cancel()
			continue
		}

		sort.Slice(matching, func(i, j int) bool { return matching[i].ino < matching[j].ino })
		for _, sb := range matching {
			sb.mu.Lock()
		}
		if abortIfUnsynced {
			unsynced := false
			for _, sb := range matching {
				if sb.dirty {
					unsynced = true
					break
				}
			}
			if !unsynced {
				for _, t := range targets {
					if g.hasPendingCommit(w.id, t.rel) {
						unsynced = true
						break
					}
				}
			}
			if unsynced {
				for i := len(matching) - 1; i >= 0; i-- {
					matching[i].mu.Unlock()
				}
				g.bufMu.Unlock()
				return nil, false
			}
		}

		if g.unlinkedBufs == nil {
			g.unlinkedBufs = make(map[uint64]*sharedGitBuf)
		}
		for _, sb := range matching {
			sb.unlinked = true
			if err := snapErrs[sb]; err != nil {
				sb.unlinkedErr = err
			} else if sb.refs > 0 && (!sb.snapshotted || sb.wb == nil || !sb.wb.CanMaterializeFull()) {
				sb.unlinkedErr = inofs.ErrStale
			}
			if sb.wb != nil {
				sb.wb.LoadPart = nil
			}
			if sb.unlinkedAttr.Ino == 0 {
				mt := sb.mtime
				if mt.IsZero() {
					mt = w.cleanTreeMtime()
				}
				sz := int64(0)
				if sb.wb != nil {
					sz = sb.wb.Size()
				} else if sb.unlinkedErr != nil && !sb.fresh {
					if e, hit := w.lookup(sb.rel); hit && e.Op == "upsert" {
						if e.remote {
							sz = e.size
						} else {
							sz = int64(len(e.Content))
						}
					} else if sb.treeSHA != "" {
						if n, _, ok := w.treeLookup(sb.rel); ok && n.ObjectSHA == sb.treeSHA && n.SizeBytes >= 0 {
							sz = n.SizeBytes
						}
					}
				}
				sb.unlinkedAttr = inofs.Attr{
					Ino:      sb.ino,
					Kind:     inofs.KindRegular,
					Size:     sz,
					Blocks:   inofs.CalcBlocks(sz),
					UID:      *g.cfg.DefaultUID,
					GID:      *g.cfg.DefaultGID,
					Atime:    mt,
					Mtime:    mt,
					Ctime:    mt,
					Revision: 1,
				}
			}
			if sb.wb != nil {
				sz := sb.wb.Size()
				sb.unlinkedAttr.Size = sz
				sb.unlinkedAttr.Blocks = inofs.CalcBlocks(sz)
			} else if sb.unlinkedErr == nil {
				sb.unlinkedAttr.Size = 0
				sb.unlinkedAttr.Blocks = 0
			}
			sb.unlinkedAttr.Mode = sb.mode
			sb.unlinkedAttr.Nlink = 0
			if !sb.mtime.IsZero() && !sb.mtime.Equal(sb.unlinkedAttr.Mtime) {
				sb.unlinkedAttr.Mtime = sb.mtime
				sb.unlinkedAttr.Ctime = sb.mtime
				sb.unlinkedAttr.Atime = sb.mtime
			}
			if cur, ok := g.inodeBufs[sb.ino]; ok && cur == sb {
				delete(g.inodeBufs, sb.ino)
			}
			if sb.refs > 0 {
				g.unlinkedBufs[sb.ino] = sb
			} else {
				if cur, ok := g.unlinkedBufs[sb.ino]; ok && cur == sb {
					delete(g.unlinkedBufs, sb.ino)
				}
				writebuffer.Discard(&sb.wb)
			}
		}
		for i := len(matching) - 1; i >= 0; i-- {
			matching[i].mu.Unlock()
		}

		detachedInos := make([]uint64, len(targets))
		for i, t := range targets {
			if t.entry != nil {
				g.setOverlayAndBumpPendingGen(w, t.rel, *t.entry)
			} else {
				g.deleteOverlayAndBumpPendingGen(w, t.rel)
			}
			detachedInos[i] = g.unlinkPathMapping(t.viewPath)
		}
		g.bufMu.Unlock()
		return detachedInos, true
	}
}

// commitRenameFinishLocalState atomically retargets live source buffers to the
// destination path, applies the source whiteout, and updates the inode path
// table under g.bufMu.
//
// Caller MUST hold w.uploadMu and MUST NOT hold g.bufMu or sb.mu.
func (g *FS) commitRenameFinishLocalState(
	w *workspace,
	relOld, relNew, oldPath, newPath string,
	isDir bool,
	whiteoutOld overlayEntry,
) (movedIno, replacedIno uint64) {
	g.bufMu.Lock()
	for _, sb := range g.inodeBufs {
		sb.mu.Lock()
		if !sb.unlinked && sb.w != nil && sb.w.id == w.id && sb.rel == relOld {
			sb.path = newPath
			sb.rel = relNew
		}
		sb.mu.Unlock()
	}
	movedIno, replacedIno = g.renamePathMapping(oldPath, newPath, w.id, relNew, isDir)
	g.setOverlayAndBumpPendingGen(w, relOld, whiteoutOld)
	g.bufMu.Unlock()
	return movedIno, replacedIno
}

func (g *FS) maybeEvictSharedBuf(sb *sharedGitBuf) {
	if sb == nil {
		return
	}
	g.bufMu.Lock()
	sb.mu.Lock()
	if sb.refs == 0 && (!sb.dirty || sb.unlinked) {
		if cur, ok := g.inodeBufs[sb.ino]; ok && cur == sb {
			delete(g.inodeBufs, sb.ino)
		}
		if cur, ok := g.unlinkedBufs[sb.ino]; ok && cur == sb {
			delete(g.unlinkedBufs, sb.ino)
		}
		writebuffer.Discard(&sb.wb)
	}
	sb.mu.Unlock()
	g.bufMu.Unlock()
}

func (g *FS) releaseSharedBufRef(sb *sharedGitBuf, writable bool) {
	if sb == nil {
		return
	}
	g.bufMu.Lock()
	sb.mu.Lock()
	if writable && sb.writableRefs > 0 {
		sb.writableRefs--
	}
	if sb.refs > 0 {
		sb.refs--
	}
	if sb.refs == 0 && (!sb.dirty || sb.unlinked) {
		if cur, ok := g.inodeBufs[sb.ino]; ok && cur == sb {
			delete(g.inodeBufs, sb.ino)
		}
		if cur, ok := g.unlinkedBufs[sb.ino]; ok && cur == sb {
			delete(g.unlinkedBufs, sb.ino)
		}
		writebuffer.Discard(&sb.wb)
	}
	sb.mu.Unlock()
	g.bufMu.Unlock()
}

func (g *FS) abortNewSharedBuf(sb *sharedGitBuf, writable bool) {
	if sb == nil {
		return
	}
	g.bufMu.Lock()
	sb.mu.Lock()
	if writable && sb.writableRefs > 0 {
		sb.writableRefs--
	}
	if sb.refs > 0 {
		sb.refs--
	}
	if sb.refs == 0 {
		if cur, ok := g.inodeBufs[sb.ino]; ok && cur == sb {
			delete(g.inodeBufs, sb.ino)
		}
		if cur, ok := g.unlinkedBufs[sb.ino]; ok && cur == sb {
			delete(g.unlinkedBufs, sb.ino)
		}
		writebuffer.Discard(&sb.wb)
	}
	sb.mu.Unlock()
	g.bufMu.Unlock()
}

func (g *FS) acquireSharedBuf(
	ctx context.Context,
	w *workspace,
	ino, innerIno uint64,
	viewPath, rel string,
	flags, mode uint32,
	newlyCreated, pinPath bool,
) (sb *sharedGitBuf, createdNew bool, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	writable := inofs.IsWriteFlags(flags)
	isCreate := flags&uint32(os.O_CREATE) != 0
	wantTrunc := writable && flags&uint32(os.O_TRUNC) != 0
	origRel := rel

	for {
		g.bufMu.Lock()
		if node, ok := g.nodeForIno(ino); ok {
			if node.unlinked {
				g.bufMu.Unlock()
				return nil, false, inofs.ErrNotFound
			}
			if node.rel != "" {
				if pinPath && node.rel != origRel {
					g.bufMu.Unlock()
					return nil, false, inofs.ErrNotFound
				}
				rel = node.rel
				viewPath = node.viewPath
			}
		}
		if gate := g.mutatingPaths[pendingKey(w.id, rel)]; gate != nil {
			g.bufMu.Unlock()
			select {
			case <-gate:
				continue
			case <-ctx.Done():
				return nil, false, ctx.Err()
			}
		}
		break
	}
	defer g.bufMu.Unlock()

	if g.inodeBufs == nil {
		g.inodeBufs = make(map[uint64]*sharedGitBuf)
	}
	if existing, ok := g.inodeBufs[ino]; ok {
		existing.mu.Lock()
		if !existing.unlinked {
			existing.refs++
			if writable {
				existing.writableRefs++
			}
			if existing.innerIno == 0 && innerIno != 0 {
				existing.innerIno = innerIno
			}
			existing.mu.Unlock()
			return existing, false, nil
		}
		existing.mu.Unlock()
	}

	e, hit := w.lookup(rel)
	if hit && e.Op == "whiteout" && !isCreate && !newlyCreated {
		return nil, false, inofs.ErrNotFound
	}
	if hit && e.Op != "whiteout" && e.Kind == "dir" {
		return nil, false, inofs.ErrIsDir
	}
	fresh := newlyCreated || (hit && e.Op == "whiteout") || wantTrunc
	if hit && e.Op == "whiteout" {
		hit = false
	}

	sb = &sharedGitBuf{
		g:        g,
		w:        w,
		ino:      ino,
		innerIno: innerIno,
		path:     viewPath,
		rel:      rel,
		fresh:    fresh,
		mtime:    time.Now(),
		refs:     1,
	}
	if writable {
		sb.writableRefs = 1
	}
	if hit {
		sb.mode = parseMode(e.Mode)
		if !e.mtime.IsZero() {
			sb.mtime = e.mtime
		}
	}
	if sb.mode == 0 {
		sb.mode = mode & 0o777
	}
	if n, head, ok := w.treeLookup(rel); ok {
		if n.Kind == "dir" && !hit && !fresh {
			return nil, false, inofs.ErrIsDir
		}
		if sb.mode == 0 {
			sb.mode = parseMode(n.Mode)
		}
		if !hit && !fresh && n.Kind == "file" {
			sb.treeSHA, sb.treeHead, sb.treeRel = n.ObjectSHA, head, rel
		}
	}
	if sb.mode == 0 {
		sb.mode = 0o644
	}
	if fresh {
		sb.dirty = true
		sb.dirtyGen = 1
	}

	g.inodeBufs[ino] = sb
	return sb, true, nil
}

func (g *FS) openWorkspaceHandle(
	ctx context.Context,
	w *workspace,
	ino, innerIno uint64,
	viewPath, rel string,
	flags, mode uint32,
	newlyCreated, pinPath bool,
) (*gitFile, error) {
	writable := inofs.IsWriteFlags(flags)
	wantTrunc := writable && flags&uint32(os.O_TRUNC) != 0

	sb, createdNew, err := g.acquireSharedBuf(ctx, w, ino, innerIno, viewPath, rel, flags, mode, newlyCreated, pinPath)
	if err != nil {
		return nil, err
	}

	if !createdNew && wantTrunc {
		if terr := sb.truncateToZero(); terr != nil {
			g.releaseSharedBufRef(sb, writable)
			return nil, terr
		}
	}

	h := &gitFile{
		g:        g,
		sb:       sb,
		ino:      ino,
		flags:    flags,
		writable: writable,
	}

	if (newlyCreated || wantTrunc) && h.isSyncIntent() {
		if cerr := sb.commit(ctx); cerr != nil {
			if createdNew {
				g.abortNewSharedBuf(sb, writable)
			} else {
				g.releaseSharedBufRef(sb, writable)
			}
			return nil, cerr
		}
		if g.syncPolicy == "writeback" {
			if derr := g.drainPendingCommitFor(ctx, sb.w.id, sb.currentRel()); derr != nil {
				if createdNew {
					g.abortNewSharedBuf(sb, writable)
				} else {
					g.releaseSharedBufRef(sb, writable)
				}
				return nil, derr
			}
		}
	}

	g.trackHandle(h)
	return h, nil
}

/* sharedGitBuf Operations */

func (sb *sharedGitBuf) attr(ctx context.Context) inofs.Attr {
	sb.mu.Lock()
	unlinked := sb.unlinked
	unlinkedAttr := sb.unlinkedAttr
	rel := sb.rel
	mode := sb.mode
	mtime := sb.mtime
	hasBuf := sb.wb != nil
	var bufSize int64
	if hasBuf {
		bufSize = sb.wb.Size()
	}
	fresh := sb.fresh
	treeSHA, treeHead, treeRel := sb.treeSHA, sb.treeHead, sb.treeRel
	innerIno := sb.innerIno
	sb.mu.Unlock()

	if unlinked {
		a := unlinkedAttr
		if a.Ino == 0 {
			a = inofs.Attr{
				Ino:      sb.ino,
				Kind:     inofs.KindRegular,
				UID:      *sb.g.cfg.DefaultUID,
				GID:      *sb.g.cfg.DefaultGID,
				Revision: 1,
			}
		}
		size := a.Size
		if hasBuf {
			size = bufSize
		}
		if size < 0 {
			size = 0
		}
		a.Size = size
		a.Blocks = inofs.CalcBlocks(size)
		a.Mode = mode
		a.Nlink = 0
		if !mtime.IsZero() && !mtime.Equal(a.Mtime) {
			a.Mtime = mtime
			a.Ctime = mtime
			a.Atime = mtime
		}
		return a
	}

	size := int64(0)
	if mtime.IsZero() {
		mtime = sb.w.cleanTreeMtime()
	}
	if hasBuf {
		size = bufSize
	} else if !fresh {
		if e, hit := sb.w.lookup(rel); hit && e.Op == "upsert" {
			if e.remote {
				size = e.size
			} else {
				size = int64(len(e.Content))
			}
			if !e.mtime.IsZero() {
				mtime = e.mtime
			}
		} else if treeSHA != "" {
			if n, _, ok := sb.w.treeLookup(rel); ok && n.ObjectSHA == treeSHA && n.SizeBytes >= 0 {
				size = n.SizeBytes
			} else {
				resolved := sb.g.resolveTreeNodeSize(ctx, sb.w, treeHead, treeRel, treeSHA)
				sb.w.noteTreeSize(rel, treeSHA, resolved)
				if resolved >= 0 {
					size = resolved
				}
			}
		} else if innerIno != 0 && !IsGitIno(innerIno) {
			if a, err := sb.g.BaseFS.GetAttr(ctx, innerIno); err == nil {
				size = a.Size
				if !a.Mtime.IsZero() {
					mtime = a.Mtime
				}
			}
		}
	}
	if size < 0 {
		size = 0
	}
	return inofs.Attr{
		Ino:      sb.ino,
		Kind:     inofs.KindRegular,
		Size:     size,
		Blocks:   inofs.CalcBlocks(size),
		Mode:     mode,
		Nlink:    1,
		UID:      *sb.g.cfg.DefaultUID,
		GID:      *sb.g.cfg.DefaultGID,
		Atime:    mtime,
		Mtime:    mtime,
		Ctime:    mtime,
		Revision: 1,
	}
}

// captureAttrLocked builds the current pre-unlink Attr snapshot while holding
// sb.mu, syncing sb.mtime from the active backing entry when needed.
func (sb *sharedGitBuf) captureAttrLocked(ctx context.Context) inofs.Attr {
	mode := sb.mode
	mtime := sb.mtime
	if mtime.IsZero() {
		mtime = sb.w.cleanTreeMtime()
	}
	size := int64(0)
	uid := *sb.g.cfg.DefaultUID
	gid := *sb.g.cfg.DefaultGID
	atime := mtime
	ctime := mtime
	if sb.wb != nil {
		size = sb.wb.Size()
	} else if !sb.fresh {
		if e, hit := sb.w.lookup(sb.rel); hit && e.Op == "upsert" {
			if e.remote {
				size = e.size
			} else {
				size = int64(len(e.Content))
			}
			if !e.mtime.IsZero() {
				mtime = e.mtime
				atime = mtime
				ctime = mtime
			}
		} else if sb.treeSHA != "" {
			if n, _, ok := sb.w.treeLookup(sb.rel); ok && n.ObjectSHA == sb.treeSHA && n.SizeBytes >= 0 {
				size = n.SizeBytes
			}
		} else if sb.innerIno != 0 && !IsGitIno(sb.innerIno) {
			if a, err := sb.g.BaseFS.GetAttr(ctx, sb.innerIno); err == nil {
				size = a.Size
				if !a.Mtime.IsZero() {
					mtime = a.Mtime
					atime = a.Atime
					ctime = a.Ctime
				}
				if a.HasOwner {
					uid = a.UID
					gid = a.GID
				}
			}
		}
	}
	if size < 0 {
		size = 0
	}
	sb.mtime = mtime
	return inofs.Attr{
		Ino:      sb.ino,
		Kind:     inofs.KindRegular,
		Size:     size,
		Blocks:   inofs.CalcBlocks(size),
		Mode:     mode,
		Nlink:    0,
		UID:      uid,
		GID:      gid,
		Atime:    atime,
		Mtime:    mtime,
		Ctime:    ctime,
		Revision: 1,
	}
}

// snapshotForUnlink materializes the original content and metadata into sb
// before an Unlink or overwriting Rename mutates w.overlay or remote state.
// Caller MUST NOT hold g.bufMu or sb.mu.
func (sb *sharedGitBuf) snapshotForUnlink(ctx context.Context) error {
	sb.mu.Lock()
	defer sb.mu.Unlock()
	if sb.refs == 0 {
		return nil
	}
	origAttr := sb.captureAttrLocked(ctx)
	if err := sb.ensureBufferLocked(ctx); err != nil {
		return err
	}
	if sb.wb != nil {
		if !sb.wb.CanMaterializeFull() {
			if err := sb.wb.LoadMissingParts(); err != nil {
				return err
			}
		}
		origAttr.Size = sb.wb.Size()
		origAttr.Blocks = inofs.CalcBlocks(origAttr.Size)
	}
	origAttr.Nlink = 0
	sb.unlinkedAttr = origAttr
	sb.snapshotted = true
	return nil
}

func (sb *sharedGitBuf) loadTreeBlob(ctx context.Context, head, rel, sha string) ([]byte, error) {
	data, err := sb.g.materializeTreeEntry(ctx, sb.w, head, rel, sha)
	if err != nil && !gitReadInterrupted(err) && sb.g.localRoot != "" {
		if restoreErr := sb.g.ensureWorkspaceState(ctx, sb.w); restoreErr == nil {
			return sb.g.materializeTreeEntry(ctx, sb.w, head, rel, sha)
		}
	}
	return data, err
}

func (sb *sharedGitBuf) readAt(ctx context.Context, off int64, dst []byte) (int, error) {
	if off < 0 {
		return 0, inofs.ErrInvalid
	}
	if len(dst) == 0 {
		return 0, nil
	}
	sb.mu.Lock()
	defer sb.mu.Unlock()

	if sb.unlinked && sb.unlinkedErr != nil {
		return 0, sb.unlinkedErr
	}

	if sb.wb != nil {
		if off >= sb.wb.Size() {
			return 0, nil
		}
		readLen := int64(len(dst))
		if rem := sb.wb.Size() - off; rem < readLen {
			readLen = rem
		}
		if readLen <= 0 {
			return 0, nil
		}
		if err := sb.wb.EnsurePartsForWrite(off, readLen); err != nil {
			return 0, err
		}
		target := dst[:readLen]
		clear(target)
		return sb.wb.ReadAt(off, target), nil
	}

	if sb.unlinked || sb.fresh {
		return 0, nil
	}

	if e, hit := sb.w.lookup(sb.rel); hit {
		if e.Op == "whiteout" {
			return 0, inofs.ErrNotFound
		}
		if !e.remote {
			if off >= int64(len(e.Content)) {
				return 0, nil
			}
			return copy(dst, e.Content[off:]), nil
		}
	}

	if sb.treeSHA != "" {
		data, err := sb.loadTreeBlob(ctx, sb.treeHead, sb.treeRel, sb.treeSHA)
		if err == nil {
			sb.w.noteTreeSize(sb.rel, sb.treeSHA, int64(len(data)))
			if off >= int64(len(data)) {
				return 0, nil
			}
			return copy(dst, data[off:]), nil
		}
		if gitReadInterrupted(err) {
			return 0, err
		}
	}

	if sb.innerIno != 0 && !IsGitIno(sb.innerIno) {
		return sb.g.BaseFS.ReadAt(ctx, sb.innerIno, off, dst)
	}
	return sb.g.readRemoteStream(ctx, sb.path, off, dst)
}

func (sb *sharedGitBuf) writeAt(ctx context.Context, off int64, data []byte, flags uint32, syncCommit, writebackNow bool) (int, error) {
	if off < 0 {
		return 0, inofs.ErrInvalid
	}
	sb.mu.Lock()
	if sb.unlinked && sb.unlinkedErr != nil {
		sb.mu.Unlock()
		return 0, sb.unlinkedErr
	}
	if err := sb.ensureBufferLocked(ctx); err != nil {
		sb.mu.Unlock()
		return 0, err
	}
	// Under Linux FUSE_CAP_WRITEBACK_CACHE, the kernel resolves O_APPEND in the
	// page cache and flushes dirty page 0 of < 4 KiB files at off == 0 with the
	// full page image, so off == 0 must stay positional (rewriting to EOF would
	// duplicate the file). Without kernel writeback cache, direct FUSE O_APPEND
	// writes use the kernel's cached i_size, which can be stale at 0 after a
	// peer append, so off == 0 redirects to EOF to avoid clobbering peer data.
	if !sb.g.cfg.KernelWritebackCache && flags&uint32(os.O_APPEND) != 0 && off == 0 {
		off = sb.wb.Size()
	}
	if _, err := sb.wb.Write(off, data); err != nil {
		sb.mu.Unlock()
		return 0, err
	}
	sb.dirty = true
	sb.dirtyGen++
	sb.mtime = time.Now()
	gen := sb.dirtyGen
	if sb.unlinked {
		syncCommit = false
		writebackNow = false
	}
	sb.mu.Unlock()

	if syncCommit {
		if err := sb.commitUpTo(ctx, gen); err != nil {
			return 0, err
		}
		if sb.g.syncPolicy == "writeback" {
			if err := sb.g.drainPendingCommitFor(ctx, sb.w.id, sb.currentRel()); err != nil {
				return 0, err
			}
		}
	} else if writebackNow {
		if err := sb.enqueueWriteback(ctx); err != nil {
			return 0, err
		}
	}
	return len(data), nil
}

func (sb *sharedGitBuf) inodeWriteAt(ctx context.Context, off int64, data []byte) (int, error) {
	sb.mu.Lock()
	noWriter := sb.writableRefs == 0
	unlinked := sb.unlinked
	sb.mu.Unlock()

	if unlinked {
		return sb.writeAt(ctx, off, data, 0, false, false)
	}

	syncCommit := sb.g.isGlobalSyncPolicy()
	writebackNow := false
	if !syncCommit && noWriter {
		if sb.g.syncPolicy == "writeback" {
			writebackNow = true
		} else {
			syncCommit = true
		}
	}
	return sb.writeAt(ctx, off, data, 0, syncCommit, writebackNow)
}

func (sb *sharedGitBuf) truncateToZero() error {
	sb.mu.Lock()
	defer sb.mu.Unlock()
	if sb.wb != nil {
		if err := sb.wb.Truncate(0); err != nil {
			return err
		}
	} else {
		sb.fresh = true
	}
	sb.dirty = true
	sb.dirtyGen++
	sb.mtime = time.Now()
	return nil
}

func (sb *sharedGitBuf) applySetAttr(ctx context.Context, req inofs.SetAttrRequest) (inofs.Attr, error) {
	if req.Size != nil && *req.Size < 0 {
		return inofs.Attr{}, inofs.ErrInvalid
	}
	sb.mu.Lock()
	if req.Size != nil && sb.unlinked && sb.unlinkedErr != nil {
		sb.mu.Unlock()
		return inofs.Attr{}, sb.unlinkedErr
	}
	mutated := false
	if req.Size != nil {
		size := *req.Size
		if size == 0 && sb.wb == nil && !sb.unlinked {
			sb.fresh = true
		} else {
			if err := sb.ensureBufferLocked(ctx); err != nil {
				sb.mu.Unlock()
				return inofs.Attr{}, err
			}
			if err := sb.wb.Truncate(size); err != nil {
				sb.mu.Unlock()
				return inofs.Attr{}, err
			}
		}
		mutated = true
	}
	if req.Mode != nil {
		sb.mode = *req.Mode & 0o777
		mutated = true
	}
	if req.Mtime != nil {
		sb.mtime = *req.Mtime
	} else if mutated {
		sb.mtime = time.Now()
	}

	var gen uint64
	var syncNow, writebackNow bool
	if mutated {
		sb.dirty = true
		sb.dirtyGen++
		gen = sb.dirtyGen
		if !sb.unlinked {
			if sb.g.isGlobalSyncPolicy() {
				syncNow = true
			} else if sb.writableRefs == 0 {
				if sb.g.syncPolicy == "writeback" {
					writebackNow = true
				} else {
					syncNow = true
				}
			}
		}
	}
	sb.mu.Unlock()

	if syncNow {
		if err := sb.commitUpTo(ctx, gen); err != nil {
			return inofs.Attr{}, err
		}
		if sb.g.syncPolicy == "writeback" {
			if err := sb.g.drainPendingCommitFor(ctx, sb.w.id, sb.currentRel()); err != nil {
				return inofs.Attr{}, err
			}
		}
	} else if writebackNow {
		if err := sb.enqueueWriteback(ctx); err != nil {
			return inofs.Attr{}, err
		}
	}
	return sb.attr(ctx), nil
}

func (sb *sharedGitBuf) currentRel() string {
	sb.mu.Lock()
	rel := sb.rel
	sb.mu.Unlock()
	return rel
}

func (sb *sharedGitBuf) isUnlinked() bool {
	sb.mu.Lock()
	u := sb.unlinked
	sb.mu.Unlock()
	return u
}

func (sb *sharedGitBuf) commit(ctx context.Context) error {
	sb.mu.Lock()
	if sb.unlinked || !sb.dirty {
		sb.mu.Unlock()
		return nil
	}
	targetGen := sb.dirtyGen
	sb.mu.Unlock()
	return sb.commitUpTo(ctx, targetGen)
}

func (sb *sharedGitBuf) commitUpTo(ctx context.Context, targetGen uint64) error {
	if !sb.isUnlinked() {
		if err := sb.g.reconcilePendingRenamesFor(ctx, sb.w.id, sb.currentRel()); err != nil {
			return err
		}
	}
	sb.commitMu.Lock()
	err := sb.commitLocked(ctx, targetGen)
	sb.commitMu.Unlock()
	if err == nil {
		sb.g.maybeEvictSharedBuf(sb)
	}
	return err
}

// commitLocked serializes remote whole-file uploads for this inode.
// Caller MUST hold sb.commitMu and MUST NOT hold sb.mu or g.bufMu.
func (sb *sharedGitBuf) commitLocked(ctx context.Context, targetGen uint64) error {
	for {
		sb.mu.Lock()
		if sb.unlinked || !sb.dirty {
			sb.mu.Unlock()
			return nil
		}
		if targetGen > 0 && sb.committedGen >= targetGen {
			sb.mu.Unlock()
			return nil
		}
		if sb.wb == nil {
			if err := sb.ensureBufferLocked(ctx); err != nil {
				sb.mu.Unlock()
				return err
			}
			if sb.wb == nil {
				sb.mu.Unlock()
				return nil
			}
		}
		if err := sb.wb.LoadMissingParts(); err != nil {
			sb.mu.Unlock()
			return err
		}
		image := append([]byte(nil), sb.wb.Bytes()...)
		mode := formatFileMode(sb.mode)
		rel := sb.rel
		viewPath := sb.path
		gen := sb.dirtyGen
		sb.mu.Unlock()

		ws := sb.w
		ws.uploadMu.Lock()
		// Re-check unlinked under uploadMu so an Unlink or Rename overwrite
		// that already landed cannot be resurrected by an in-flight commit.
		if sb.isUnlinked() {
			ws.uploadMu.Unlock()
			return nil
		}
		if sb.g.hasPendingRenameFor(ws.id, rel) {
			ws.uploadMu.Unlock()
			if err := sb.g.reconcilePendingRenamesFor(ctx, ws.id, rel); err != nil {
				return err
			}
			continue
		}
		putErr := sb.g.putOverlay(ctx, ws, rel, overlayEntry{
			Op:           "upsert",
			Kind:         "file",
			Content:      image,
			Mode:         mode,
			Materialized: true,
		})
		ws.uploadMu.Unlock()
		if putErr != nil {
			return putErr
		}

		sb.mu.Lock()
		if gen > sb.committedGen {
			sb.committedGen = gen
		}
		if sb.dirtyGen == gen {
			sb.dirty = false
			if sb.wb != nil {
				sb.wb.ClearDirty()
			}
		}
		done := targetGen == 0 || sb.committedGen >= targetGen || !sb.dirty || sb.unlinked
		sb.mu.Unlock()

		sb.g.emitEvent(inofs.CacheEvent{Kind: inofs.EventDataChanged, Ino: sb.ino})
		sb.g.scheduleGitStateCheckpoint(viewPath)

		if done {
			return nil
		}
	}
}

func (sb *sharedGitBuf) enqueueWriteback(ctx context.Context) error {
	if !sb.isUnlinked() {
		if err := sb.g.reconcilePendingRenamesFor(ctx, sb.w.id, sb.currentRel()); err != nil {
			return err
		}
	}
	sb.commitMu.Lock()
	err := sb.enqueueWritebackLocked(ctx)
	sb.commitMu.Unlock()
	if err == nil {
		sb.g.maybeEvictSharedBuf(sb)
	}
	return err
}

func (sb *sharedGitBuf) enqueueWritebackLocked(ctx context.Context) error {
	for {
		sb.mu.Lock()
		if sb.unlinked || !sb.dirty {
			sb.mu.Unlock()
			return nil
		}
		if sb.g.hasPendingRenameFor(sb.w.id, sb.rel) {
			rel := sb.rel
			sb.mu.Unlock()
			if err := sb.g.reconcilePendingRenamesFor(ctx, sb.w.id, rel); err != nil {
				return err
			}
			continue
		}
		if sb.wb == nil {
			if err := sb.ensureBufferLocked(ctx); err != nil {
				sb.mu.Unlock()
				return err
			}
			if sb.wb == nil {
				sb.mu.Unlock()
				return nil
			}
		}
		if err := sb.wb.LoadMissingParts(); err != nil {
			sb.mu.Unlock()
			return err
		}
		image := append([]byte(nil), sb.wb.Bytes()...)
		mode := formatFileMode(sb.mode)
		rel := sb.rel
		viewPath := sb.path
		entry := overlayEntry{
			Op:           "upsert",
			Kind:         "file",
			Content:      image,
			Mode:         mode,
			Materialized: true,
			mtime:        time.Now(),
		}
		// Publish w.overlay[rel] and pending commit generation atomically while
		// holding sb.mu (sb.commitMu -> sb.mu -> w.mu -> g.pendingMu) before
		// clearing sb.dirty so Release cannot evict sb ahead of w.overlay and an
		// Unlink/Rename cannot race past sb.unlinked to be resurrected.
		sb.g.enqueueWritebackCommit(sb.w, rel, viewPath, sb.ino, entry)
		sb.dirty = false
		if sb.wb != nil {
			sb.wb.ClearDirty()
		}
		sb.mu.Unlock()
		return nil
	}
}

func (sb *sharedGitBuf) ensureBufferLocked(ctx context.Context) (err error) {
	if sb.wb != nil {
		return nil
	}
	buf := writebuffer.NewWriteBuffer(sb.path, bufferedMaxTotal, 0)
	buf.SetMemoryBudget(sb.g.currentBudget())
	defer func() {
		if err != nil {
			buf.Reset()
			return
		}
		sb.wb = buf
		sb.fresh = false
	}()

	if sb.fresh {
		return nil
	}
	if e, hit := sb.w.lookup(sb.rel); hit && e.Op == "upsert" && e.Materialized {
		if _, err := buf.Write(0, e.Content); err != nil {
			return err
		}
		buf.ClearDirty()
		return nil
	}
	head, rel, sha := sb.treeHead, sb.treeRel, sb.treeSHA
	if sha == "" {
		if n, current, ok := sb.w.treeLookup(sb.rel); ok && n.Kind == "file" {
			head, rel, sha = current, sb.rel, n.ObjectSHA
		}
	}
	if sha != "" {
		data, lerr := sb.loadTreeBlob(ctx, head, rel, sha)
		if lerr == nil {
			if _, werr := buf.Write(0, data); werr != nil {
				return werr
			}
			buf.ClearDirty()
			return nil
		}
		if sb.treeSHA != "" || gitReadInterrupted(lerr) {
			return lerr
		}
	}

	// Preload from Inner if backed by an inner inode (works for both MemFS and remote.FS).
	if sb.innerIno != 0 && !IsGitIno(sb.innerIno) {
		attr, gerr := sb.g.BaseFS.GetAttr(ctx, sb.innerIno)
		if gerr != nil && !errors.Is(gerr, inofs.ErrNotFound) {
			return gerr
		}
		if gerr == nil && attr.Size > 0 {
			partSize := buf.PartSize()
			remoteSize := attr.Size
			innerIno := sb.innerIno
			g := sb.g
			loadCtx := context.Background()
			buf.LoadPart = func(partNum int) ([]byte, error) {
				start := int64(partNum-1) * partSize
				end := start + partSize
				if end > remoteSize {
					end = remoteSize
				}
				if end <= start {
					return nil, nil
				}
				part := make([]byte, end-start)
				total := 0
				for total < len(part) {
					n, rerr := g.BaseFS.ReadAt(loadCtx, innerIno, start+int64(total), part[total:])
					if rerr != nil {
						return nil, rerr
					}
					if n == 0 {
						break
					}
					total += n
				}
				return part[:total], nil
			}
			buf.SeedRemote(remoteSize)
		}
		return nil
	}

	// Fallback to remote client stat/range read when no innerIno is bound.
	st, statErr := sb.g.cl.StatCtx(ctx, sb.g.remotePathOf(sb.path))
	if statErr != nil && !client.IsNotFound(statErr) {
		return mapClientError(statErr)
	}
	if statErr == nil && st != nil && st.Size > 0 {
		partSize := buf.PartSize()
		remoteSize := st.Size
		g := sb.g
		remotePath := sb.g.remotePathOf(sb.path)
		loadCtx := context.Background()
		buf.LoadPart = func(partNum int) ([]byte, error) {
			start := int64(partNum-1) * partSize
			end := start + partSize
			if end > remoteSize {
				end = remoteSize
			}
			if end <= start {
				return nil, nil
			}
			part := make([]byte, end-start)
			rc, err := g.cl.ReadStreamRange(loadCtx, remotePath, start, end-start)
			if err != nil {
				return nil, err
			}
			defer func() { _ = rc.Close() }()
			n, rerr := io.ReadFull(rc, part)
			if errors.Is(rerr, io.ErrUnexpectedEOF) || errors.Is(rerr, io.EOF) {
				rerr = nil
			}
			return part[:n], rerr
		}
		buf.SeedRemote(remoteSize)
	}
	return nil
}

/* gitFile Methods */

func (h *gitFile) Ino() uint64 { return h.ino }

func (h *gitFile) attr(ctx context.Context) inofs.Attr {
	return h.sb.attr(ctx)
}

func (h *gitFile) isSyncIntent() bool {
	return h.flags&uint32(os.O_SYNC) != 0 ||
		isDSyncFlag(h.flags) ||
		h.g.isGlobalSyncPolicy()
}

func (h *gitFile) ReadAt(ctx context.Context, off int64, dst []byte) (int, error) {
	return h.sb.readAt(ctx, off, dst)
}

func (h *gitFile) WriteAt(ctx context.Context, off int64, data []byte) (int, error) {
	if !h.writable {
		return 0, inofs.ErrAccess
	}
	return h.sb.writeAt(ctx, off, data, h.flags, h.isSyncIntent(), false)
}

func (h *gitFile) Flush(ctx context.Context) error {
	if !h.writable || h.sb.isUnlinked() {
		return nil
	}
	if h.g.syncPolicy == "writeback" && !h.isSyncIntent() {
		return h.sb.enqueueWriteback(ctx)
	}
	if err := h.sb.commit(ctx); err != nil {
		return err
	}
	if h.isSyncIntent() && h.g.syncPolicy == "writeback" {
		return h.g.drainPendingCommitFor(ctx, h.sb.w.id, h.sb.currentRel())
	}
	return nil
}

func (h *gitFile) Fsync(ctx context.Context, _ bool) error {
	if h.sb.isUnlinked() {
		return nil
	}
	if err := h.sb.commit(ctx); err != nil {
		return err
	}
	return h.g.drainPendingCommitFor(ctx, h.sb.w.id, h.sb.currentRel())
}

func (h *gitFile) Release(ctx context.Context) error {
	if h.released.Swap(true) {
		return nil
	}
	h.g.untrackHandle(h)

	sb := h.sb
	useWriteback := h.g.syncPolicy == "writeback" && !h.isSyncIntent()

	commitFn := func() error {
		if sb.isUnlinked() {
			return nil
		}
		if useWriteback {
			return sb.enqueueWriteback(ctx)
		}
		if err := sb.commit(ctx); err != nil {
			return err
		}
		if h.isSyncIntent() && h.g.syncPolicy == "writeback" {
			return h.g.drainPendingCommitFor(ctx, sb.w.id, sb.currentRel())
		}
		return nil
	}

	var commitErr error
	if h.writable {
		commitErr = commitFn()
	}

	for {
		h.g.bufMu.Lock()
		sb.mu.Lock()
		if sb.refs == 1 && sb.dirty && !sb.unlinked && commitErr == nil &&
			(h.writable || !h.g.onlyIndeterminatePendingPath(sb.w.id, sb.rel)) {
			// Last open handle while dirty data still remains (e.g. a concurrent
			// write/SetAttr landed during commit above, or a read-only handle
			// outlived an inode-level mutation). Flush before releasing the last
			// ref so dirty writes are not stranded; skip flushing on read-only
			// recovery handles over a preserved indeterminate rename so read-only
			// inspection closes cleanly while dirty bytes stay preserved.
			sb.mu.Unlock()
			h.g.bufMu.Unlock()
			commitErr = commitFn()
			continue
		}
		if h.writable && sb.writableRefs > 0 {
			sb.writableRefs--
		}
		if sb.refs > 0 {
			sb.refs--
		}
		if sb.refs == 0 && (!sb.dirty || sb.unlinked) {
			if cur, ok := h.g.inodeBufs[sb.ino]; ok && cur == sb {
				delete(h.g.inodeBufs, sb.ino)
			}
			if cur, ok := h.g.unlinkedBufs[sb.ino]; ok && cur == sb {
				delete(h.g.unlinkedBufs, sb.ino)
			}
			writebuffer.Discard(&sb.wb)
		}
		sb.mu.Unlock()
		h.g.bufMu.Unlock()
		break
	}

	return commitErr
}

/* Async Writeback Overlay Commit Queue */

var (
	errPendingRenameBlocked = errors.New("git: overlay write blocked by unresolved rename")
	// ErrRenameOutcomeIndeterminate is returned when an ambiguous git overlay
	// rename cannot be proven committed or aborted by the server while unsynced
	// local source or destination data exists. The unsynced bytes remain
	// preserved locally for recovery rather than being silently discarded or
	// blindly uploaded over remote state.
	ErrRenameOutcomeIndeterminate = fmt.Errorf("%w: indeterminate git overlay rename outcome; unsynced local data preserved", inofs.ErrBusy)
)

type pendingOverlayCommit struct {
	ws       *workspace
	rel      string
	viewPath string
	ino      uint64
	entry    overlayEntry
	gen      uint64
	done     chan struct{}
	err      error
}

type pendingOverlayRename struct {
	ws               *workspace
	opID             string
	relOld           string
	relNew           string
	oldPath          string
	newPath          string
	oldParent        uint64
	oldName          string
	newParent        uint64
	newName          string
	isDir            bool
	dstFallback      overlayEntry
	whiteoutOld      overlayEntry
	expectedSrc      *client.GitOverlayPrecondition
	expectedDst      *client.GitOverlayPrecondition
	srcFenceReq      *client.GitOverlayEntryRequest
	indeterminate    bool
	indeterminateSrc *client.GitOverlayEntry
	indeterminateDst *client.GitOverlayEntry
}

func (g *FS) addPendingRename(pr *pendingOverlayRename) {
	g.pendingMu.Lock()
	g.pendingRenames = append(g.pendingRenames, pr)
	g.pendingMu.Unlock()
}

func (g *FS) removePendingRename(pr *pendingOverlayRename) {
	g.pendingMu.Lock()
	for i, cur := range g.pendingRenames {
		if cur == pr {
			copy(g.pendingRenames[i:], g.pendingRenames[i+1:])
			g.pendingRenames[len(g.pendingRenames)-1] = nil
			g.pendingRenames = g.pendingRenames[:len(g.pendingRenames)-1]
			break
		}
	}
	g.pendingMu.Unlock()
}

func (g *FS) isPendingRenamePresentLocked(pr *pendingOverlayRename) bool {
	for _, cur := range g.pendingRenames {
		if cur == pr {
			return true
		}
	}
	return false
}

func (g *FS) onlyIndeterminatePendingPath(wsID, rel string) bool {
	g.pendingMu.Lock()
	defer g.pendingMu.Unlock()
	found := false
	for _, pr := range g.pendingRenames {
		if pr.ws.id != wsID {
			continue
		}
		if pr.relOld == rel || pr.relNew == rel {
			if !pr.indeterminate {
				return false
			}
			found = true
		}
	}
	return found
}

// hasUnsyncedLocalPathData reports whether any of the given workspace paths has
// unsynced local data in either a live dirty shared buffer or a retained
// pending writeback commit. Caller MUST hold w.uploadMu and MUST NOT hold
// g.bufMu or sb.mu.
func (g *FS) hasUnsyncedLocalPathData(wsID string, rels ...string) bool {
	g.bufMu.Lock()
	defer g.bufMu.Unlock()
	return g.hasUnsyncedLocalPathDataLocked(wsID, rels...)
}

// hasUnsyncedLocalPathDataLocked checks for unsynced local data while the
// caller holds w.uploadMu and g.bufMu (and MUST NOT hold sb.mu, w.mu, or
// g.pendingMu). Checking live dirty buffers before pendingCommits prevents
// missing a concurrent enqueueWritebackLocked handoff from sb.dirty to pc.
func (g *FS) hasUnsyncedLocalPathDataLocked(wsID string, rels ...string) bool {
	for _, sb := range g.inodeBufs {
		sb.mu.Lock()
		dirtyLive := !sb.unlinked && sb.dirty && sb.w != nil && sb.w.id == wsID
		sbRel := sb.rel
		sb.mu.Unlock()
		if dirtyLive {
			for _, rel := range rels {
				if rel != "" && sbRel == rel {
					return true
				}
			}
		}
	}
	for _, rel := range rels {
		if rel != "" && g.hasPendingCommit(wsID, rel) {
			return true
		}
	}
	return false
}

func (g *FS) hasPendingRenameForLocked(wsID, rel string) bool {
	for _, pr := range g.pendingRenames {
		if pr.ws.id == wsID && (pr.relOld == rel || pr.relNew == rel) {
			return true
		}
	}
	return false
}

func (g *FS) hasPendingRenameFor(wsID, rel string) bool {
	g.pendingMu.Lock()
	defer g.pendingMu.Unlock()
	return g.hasPendingRenameForLocked(wsID, rel)
}

func (g *FS) waitPendingCommitDone(ctx context.Context, wsID, rel string) error {
	key := pendingKey(wsID, rel)
	g.pendingMu.Lock()
	pc := g.pendingCommits[key]
	g.pendingMu.Unlock()
	if pc == nil {
		return nil
	}
	select {
	case <-pc.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// finalizeLocalRenameLocked applies a confirmed atomic rename to local inode,
// buffer, and overlay tables. Caller MUST hold w.uploadMu and MUST NOT hold
// g.bufMu or sb.mu.
func (g *FS) finalizeLocalRenameLocked(
	ctx context.Context,
	w *workspace,
	relOld, relNew, oldPath, newPath string,
	isDir bool,
	committedNew, committedOld overlayEntry,
) (movedIno, replacedIno uint64) {
	defer func() {
		oldParentRel := relDir(relOld)
		newParentRel := relDir(relNew)
		w.touchDirMtime(oldParentRel)
		if newParentRel != oldParentRel {
			w.touchDirMtime(newParentRel)
		}
		if isDir {
			w.clearDirMtime(relOld)
		}
	}()
	if committedNew.Op == "whiteout" {
		replacedIno = g.commitUnlinkOrReplaceLocalState(ctx, w, relNew, newPath, committedNew)
		movedIno = g.commitUnlinkOrReplaceLocalState(ctx, w, relOld, oldPath, committedOld)
		return movedIno, replacedIno
	}
	replacedIno = g.commitUnlinkOrReplaceLocalState(ctx, w, relNew, newPath, committedNew)
	var r2 uint64
	movedIno, r2 = g.commitRenameFinishLocalState(w, relOld, relNew, oldPath, newPath, isDir, committedOld)
	if replacedIno == 0 {
		replacedIno = r2
	}
	return movedIno, replacedIno
}

// tryFinalizeIndeterminateRenameLocked safely reconciles local state when
// AbortGitOverlayRename returns terminal outcome "indeterminate" ONLY if
// neither the source nor destination path has unsynced local data (neither a
// retained pending writeback commit nor a live dirty shared buffer).
//
// When unsynced bytes exist on either path, it leaves local state, pending
// commits, and live buffers intact on both paths and returns preserved=true so
// the caller fails closed with ErrRenameOutcomeIndeterminate instead of
// silently discarding unsynced bytes or blindly uploading them over unknown
// remote state.
//
// Caller MUST hold w.uploadMu and MUST NOT hold g.bufMu or sb.mu.
func (g *FS) tryFinalizeIndeterminateRenameLocked(
	ctx context.Context,
	w *workspace,
	relOld, relNew, oldPath, newPath string,
	remoteSrc, remoteDst *client.GitOverlayEntry,
) (oldIno, newIno uint64, preserved bool) {
	if g.hasUnsyncedLocalPathData(w.id, relOld, relNew) {
		return 0, 0, true
	}

	var srcEntryPtr, dstEntryPtr *overlayEntry
	if remoteSrc != nil {
		srcEntry := overlayEntryFromClient(*remoteSrc)
		if srcEntry.mtime.IsZero() {
			srcEntry.mtime = time.Now()
		}
		srcEntryPtr = &srcEntry
	}
	if remoteDst != nil {
		dstEntry := overlayEntryFromClient(*remoteDst)
		if dstEntry.mtime.IsZero() {
			dstEntry.mtime = time.Now()
		}
		dstEntryPtr = &dstEntry
	}

	inos, ok := g.commitDetachTargets(ctx, w, []detachTarget{
		{rel: relOld, viewPath: oldPath, entry: srcEntryPtr},
		{rel: relNew, viewPath: newPath, entry: dstEntryPtr},
	}, true)
	if !ok {
		return 0, 0, true
	}
	if srcEntryPtr != nil {
		w.setRemoteOverlayConfirmed(relOld, *srcEntryPtr)
	} else {
		w.deleteRemoteOverlayConfirmed(relOld)
	}
	if dstEntryPtr != nil {
		w.setRemoteOverlayConfirmed(relNew, *dstEntryPtr)
	} else {
		w.deleteRemoteOverlayConfirmed(relNew)
	}
	return inos[0], inos[1], false
}

func (g *FS) emitIndeterminateRenameEvents(
	oldParent uint64, oldName string,
	newParent uint64, newName string,
	oldPath, newPath string,
	oldIno, newIno uint64,
) {
	if IsGitIno(oldIno) {
		g.releaseGitLocksIfDead(oldIno)
	}
	if IsGitIno(newIno) {
		g.releaseGitLocksIfDead(newIno)
	}
	g.emitEvent(inofs.CacheEvent{Kind: inofs.EventEntryChanged, ParentIno: oldParent, Name: oldName, Ino: oldIno})
	if oldIno != 0 {
		g.emitEvent(inofs.CacheEvent{Kind: inofs.EventInodeRemoved, ParentIno: oldParent, Name: oldName, Ino: oldIno})
	}
	g.emitEvent(inofs.CacheEvent{Kind: inofs.EventEntryChanged, ParentIno: newParent, Name: newName, Ino: newIno})
	if newIno != 0 {
		g.emitEvent(inofs.CacheEvent{Kind: inofs.EventInodeRemoved, ParentIno: newParent, Name: newName, Ino: newIno})
	}
	g.scheduleGitStateCheckpoint(oldPath)
	g.scheduleGitStateCheckpoint(newPath)
}

func (g *FS) emitRenameEvents(
	oldParent uint64, oldName string,
	newParent uint64, newName string,
	oldPath, newPath string,
	movedIno, replacedIno uint64,
) {
	if IsGitIno(replacedIno) {
		g.releaseGitLocksIfDead(replacedIno)
	}
	g.emitEvent(inofs.CacheEvent{Kind: inofs.EventEntryChanged, ParentIno: oldParent, Name: oldName, Ino: movedIno})
	g.emitEvent(inofs.CacheEvent{Kind: inofs.EventEntryChanged, ParentIno: newParent, Name: newName, Ino: movedIno})
	if replacedIno != 0 {
		g.emitEvent(inofs.CacheEvent{Kind: inofs.EventInodeRemoved, ParentIno: newParent, Name: newName, Ino: replacedIno})
	}
	g.scheduleGitStateCheckpoint(oldPath)
	g.scheduleGitStateCheckpoint(newPath)
}

func (g *FS) reconcilePendingRenamesFor(ctx context.Context, wsID string, rels ...string) error {
	if wsID == "" || len(rels) == 0 {
		return nil
	}
	return g.reconcilePendingRenamesMatching(ctx, func(pr *pendingOverlayRename) bool {
		if pr.ws.id != wsID {
			return false
		}
		for _, r := range rels {
			if r != "" && (pr.relOld == r || pr.relNew == r) {
				return true
			}
		}
		return false
	})
}

func (g *FS) reconcileAllPendingRenames(ctx context.Context) error {
	return g.reconcilePendingRenamesMatching(ctx, func(*pendingOverlayRename) bool { return true })
}

func (g *FS) reconcilePendingRenamesMatching(ctx context.Context, match func(*pendingOverlayRename) bool) error {
	g.pendingMu.Lock()
	var toCheck []*pendingOverlayRename
	for _, pr := range g.pendingRenames {
		if match(pr) {
			toCheck = append(toCheck, pr)
		}
	}
	g.pendingMu.Unlock()
	if len(toCheck) == 0 {
		return nil
	}

	var (
		errs       []error
		failedKeys map[string]bool
	)
	recordFailure := func(oldKey, newKey string, err error) {
		if failedKeys == nil {
			failedKeys = make(map[string]bool)
		}
		failedKeys[oldKey] = true
		failedKeys[newKey] = true
		errs = append(errs, err)
	}
	for _, pr := range toCheck {
		oldKey := pendingKey(pr.ws.id, pr.relOld)
		newKey := pendingKey(pr.ws.id, pr.relNew)
		if failedKeys != nil && (failedKeys[oldKey] || failedKeys[newKey]) {
			continue
		}

		pr.ws.uploadMu.Lock()
		g.pendingMu.Lock()
		present := g.isPendingRenamePresentLocked(pr)
		isIndeterminate := pr.indeterminate
		indetSrc := pr.indeterminateSrc
		indetDst := pr.indeterminateDst
		g.pendingMu.Unlock()
		if !present {
			pr.ws.uploadMu.Unlock()
			continue
		}

		if isIndeterminate {
			oldIno, newIno, preserved := g.tryFinalizeIndeterminateRenameLocked(
				ctx, pr.ws, pr.relOld, pr.relNew, pr.oldPath, pr.newPath,
				indetSrc, indetDst,
			)
			if preserved {
				pr.ws.uploadMu.Unlock()
				recordFailure(oldKey, newKey, fmt.Errorf("%w (op=%s, %s -> %s)", ErrRenameOutcomeIndeterminate, pr.opID, pr.relOld, pr.relNew))
				continue
			}
			g.removePendingRename(pr)
			pr.ws.uploadMu.Unlock()
			g.emitIndeterminateRenameEvents(pr.oldParent, pr.oldName, pr.newParent, pr.newName, pr.oldPath, pr.newPath, oldIno, newIno)
			continue
		}

		abortResp, err := g.cl.AbortGitOverlayRename(ctx, pr.ws.id, client.GitOverlayRenameAbortRequest{
			OpID:          pr.opID,
			SrcPath:       pr.relOld,
			DstPath:       pr.relNew,
			ExpectedSrc:   pr.expectedSrc,
			ExpectedDst:   pr.expectedDst,
			SrcFenceEntry: pr.srcFenceReq,
		})
		if err != nil {
			pr.ws.uploadMu.Unlock()
			recordFailure(oldKey, newKey, mapClientError(err))
			continue
		}
		if abortResp == nil {
			pr.ws.uploadMu.Unlock()
			recordFailure(oldKey, newKey, fmt.Errorf("git overlay rename abort %s: empty response", pr.opID))
			continue
		}

		switch abortResp.Outcome {
		case "committed":
			committedNew := pr.dstFallback
			if abortResp.DstEntry != nil {
				committedNew = overlayEntryFromClient(*abortResp.DstEntry)
				if committedNew.mtime.IsZero() {
					committedNew.mtime = time.Now()
				}
				pr.ws.setRemoteOverlayConfirmed(pr.relNew, committedNew)
			} else {
				if committedNew.mtime.IsZero() {
					committedNew.mtime = time.Now()
				}
			}

			committedOld := pr.whiteoutOld
			if abortResp.SrcEntry != nil {
				committedOld = overlayEntryFromClient(*abortResp.SrcEntry)
				if committedOld.mtime.IsZero() {
					committedOld.mtime = time.Now()
				}
				pr.ws.setRemoteOverlayConfirmed(pr.relOld, committedOld)
			} else {
				if committedOld.mtime.IsZero() {
					committedOld.mtime = time.Now()
				}
			}

			movedIno, replacedIno := g.finalizeLocalRenameLocked(
				ctx, pr.ws, pr.relOld, pr.relNew, pr.oldPath, pr.newPath,
				pr.isDir, committedNew, committedOld,
			)
			g.removePendingRename(pr)
			pr.ws.uploadMu.Unlock()
			g.emitRenameEvents(pr.oldParent, pr.oldName, pr.newParent, pr.newName, pr.oldPath, pr.newPath, movedIno, replacedIno)

		case "aborted":
			if abortResp.SrcEntry != nil {
				pr.ws.setRemoteOverlayConfirmed(pr.relOld, overlayEntryFromClient(*abortResp.SrcEntry))
			} else {
				pr.ws.markRemoteUncertain(pr.relOld)
			}
			if abortResp.DstEntry != nil && !g.hasPendingCommit(pr.ws.id, pr.relNew) {
				pr.ws.setRemoteOverlayConfirmed(pr.relNew, overlayEntryFromClient(*abortResp.DstEntry))
			}
			// Rename is terminally aborted and fenced at the server: leave any
			// retained pending writeback on dst intact so Drain/Stop flushes it.
			g.removePendingRename(pr)
			pr.ws.uploadMu.Unlock()

		case "indeterminate":
			oldIno, newIno, preserved := g.tryFinalizeIndeterminateRenameLocked(
				ctx, pr.ws, pr.relOld, pr.relNew, pr.oldPath, pr.newPath,
				abortResp.SrcEntry, abortResp.DstEntry,
			)
			if preserved {
				g.pendingMu.Lock()
				pr.indeterminate = true
				pr.indeterminateSrc = abortResp.SrcEntry
				pr.indeterminateDst = abortResp.DstEntry
				g.pendingMu.Unlock()
				pr.ws.markRemoteUncertain(pr.relOld)
				pr.ws.markRemoteUncertain(pr.relNew)
				pr.ws.uploadMu.Unlock()
				recordFailure(oldKey, newKey, fmt.Errorf("%w (op=%s, %s -> %s)", ErrRenameOutcomeIndeterminate, pr.opID, pr.relOld, pr.relNew))
				continue
			}
			g.removePendingRename(pr)
			pr.ws.uploadMu.Unlock()
			g.emitIndeterminateRenameEvents(pr.oldParent, pr.oldName, pr.newParent, pr.newName, pr.oldPath, pr.newPath, oldIno, newIno)

		default:
			pr.ws.uploadMu.Unlock()
			recordFailure(oldKey, newKey, fmt.Errorf("git overlay rename abort %s: unexpected outcome %q", pr.opID, abortResp.Outcome))
		}
	}
	return errors.Join(errs...)
}

func pendingKey(wsID, rel string) string {
	return wsID + "\x00" + rel
}

func (g *FS) currentPendingGen(wsID, rel string) uint64 {
	key := pendingKey(wsID, rel)
	g.pendingMu.Lock()
	gen := g.latestPendingGen[key]
	g.pendingMu.Unlock()
	return gen
}

func (g *FS) commitOverlayIfUnchanged(w *workspace, rel string, preGen uint64, entry overlayEntry) bool {
	key := pendingKey(w.id, rel)
	w.mu.Lock()
	g.pendingMu.Lock()
	unchanged := g.latestPendingGen[key] == preGen
	if unchanged {
		if w.overlay == nil {
			w.overlay = make(map[string]overlayEntry)
		}
		w.overlay[rel] = entry
		if g.latestPendingGen == nil {
			g.latestPendingGen = make(map[string]uint64)
		}
		g.latestPendingGen[key]++
		if cur, ok := g.pendingCommits[key]; ok && cur.gen <= preGen {
			delete(g.pendingCommits, key)
		}
	}
	g.pendingMu.Unlock()
	w.mu.Unlock()
	return unchanged
}

func (g *FS) setOverlayAndBumpPendingGen(w *workspace, rel string, entry overlayEntry) {
	key := pendingKey(w.id, rel)
	w.mu.Lock()
	g.pendingMu.Lock()
	if w.overlay == nil {
		w.overlay = make(map[string]overlayEntry)
	}
	w.overlay[rel] = entry
	if g.latestPendingGen == nil {
		g.latestPendingGen = make(map[string]uint64)
	}
	g.latestPendingGen[key]++
	newGen := g.latestPendingGen[key]
	if cur, ok := g.pendingCommits[key]; ok && cur.gen < newGen {
		delete(g.pendingCommits, key)
	}
	g.pendingMu.Unlock()
	w.mu.Unlock()
}

func (g *FS) deleteOverlayAndBumpPendingGen(w *workspace, rel string) {
	key := pendingKey(w.id, rel)
	w.mu.Lock()
	g.pendingMu.Lock()
	delete(w.overlay, rel)
	if g.latestPendingGen == nil {
		g.latestPendingGen = make(map[string]uint64)
	}
	g.latestPendingGen[key]++
	newGen := g.latestPendingGen[key]
	if cur, ok := g.pendingCommits[key]; ok && cur.gen < newGen {
		delete(g.pendingCommits, key)
	}
	g.pendingMu.Unlock()
	w.mu.Unlock()
}

func (g *FS) hasPendingCommit(wsID, rel string) bool {
	key := pendingKey(wsID, rel)
	g.pendingMu.Lock()
	pc, ok := g.pendingCommits[key]
	active := ok && pc != nil && g.latestPendingGen[key] == pc.gen
	g.pendingMu.Unlock()
	return active
}

func (g *FS) enqueueWritebackCommit(w *workspace, rel, viewPath string, ino uint64, entry overlayEntry) {
	key := pendingKey(w.id, rel)
	w.mu.Lock()
	g.pendingMu.Lock()
	if w.overlay == nil {
		w.overlay = make(map[string]overlayEntry)
	}
	w.overlay[rel] = entry
	if g.pendingCommits == nil {
		g.pendingCommits = make(map[string]*pendingOverlayCommit)
	}
	if g.latestPendingGen == nil {
		g.latestPendingGen = make(map[string]uint64)
	}
	g.latestPendingGen[key]++
	gen := g.latestPendingGen[key]
	pc := &pendingOverlayCommit{
		ws:       w,
		rel:      rel,
		viewPath: viewPath,
		ino:      ino,
		entry:    entry,
		gen:      gen,
		done:     make(chan struct{}),
	}
	g.pendingCommits[key] = pc
	g.pendingWG.Add(1)
	g.pendingMu.Unlock()
	w.mu.Unlock()

	go func() {
		defer g.pendingWG.Done()
		defer close(pc.done)

		ctx, cancel := context.WithTimeout(context.Background(), defaultCheckpointTimeout)
		defer cancel()

		w.uploadMu.Lock()
		g.pendingMu.Lock()
		superseded := g.latestPendingGen[key] > pc.gen
		blockedByRename := !superseded && g.hasPendingRenameForLocked(w.id, rel)
		g.pendingMu.Unlock()
		var (
			committed overlayEntry
			err       error
		)
		if blockedByRename {
			err = errPendingRenameBlocked
		} else if !superseded {
			committed, err = g.putOverlayRemoteOnly(ctx, w, rel, entry)
		}
		if !superseded && err == nil {
			w.mu.Lock()
			g.pendingMu.Lock()
			if g.latestPendingGen[key] == pc.gen {
				if w.overlay == nil {
					w.overlay = make(map[string]overlayEntry)
				}
				w.overlay[rel] = committed
			} else {
				superseded = true
			}
			pc.err = nil
			if cur, ok := g.pendingCommits[key]; ok && cur == pc {
				delete(g.pendingCommits, key)
			}
			g.pendingMu.Unlock()
			w.mu.Unlock()
		} else {
			g.pendingMu.Lock()
			pc.err = err
			if cur, ok := g.pendingCommits[key]; ok && cur == pc && err == nil {
				delete(g.pendingCommits, key)
			}
			g.pendingMu.Unlock()
		}
		w.uploadMu.Unlock()

		if superseded {
			return
		}
		if err != nil {
			g.cfg.Logger.Warn("async git overlay commit failed",
				zap.String("workspace_id", w.id),
				zap.String("rel", rel),
				zap.Error(err))
			return
		}
		if ino != 0 {
			g.emitEvent(inofs.CacheEvent{Kind: inofs.EventDataChanged, Ino: ino})
		}
		g.scheduleGitStateCheckpoint(viewPath)
	}()
}

func (g *FS) drainPendingCommitFor(ctx context.Context, wsID, rel string) error {
	for {
		if err := g.reconcilePendingRenamesFor(ctx, wsID, rel); err != nil {
			return err
		}
		key := pendingKey(wsID, rel)
		g.pendingMu.Lock()
		pc := g.pendingCommits[key]
		g.pendingMu.Unlock()
		if pc == nil {
			return nil
		}
		select {
		case <-pc.done:
		case <-ctx.Done():
			return ctx.Err()
		}
		if pc.err == nil {
			return nil
		}
		// Retry synchronously on explicit Fsync/Drain boundary unless a newer
		// commit/unlink/rename has already superseded this snapshot or a
		// concurrent unresolved rename now fences this path.
		pc.ws.uploadMu.Lock()
		g.pendingMu.Lock()
		superseded := g.latestPendingGen[key] > pc.gen || g.pendingCommits[key] != pc
		blockedByRename := !superseded && g.hasPendingRenameForLocked(pc.ws.id, pc.rel)
		g.pendingMu.Unlock()
		if blockedByRename {
			pc.ws.uploadMu.Unlock()
			continue
		}
		var (
			committed overlayEntry
			err       error
		)
		if !superseded {
			committed, err = g.putOverlayRemoteOnly(ctx, pc.ws, pc.rel, pc.entry)
		}
		if !superseded && err == nil {
			pc.ws.mu.Lock()
			g.pendingMu.Lock()
			if g.latestPendingGen[key] == pc.gen {
				if pc.ws.overlay == nil {
					pc.ws.overlay = make(map[string]overlayEntry)
				}
				pc.ws.overlay[pc.rel] = committed
			}
			if cur, ok := g.pendingCommits[key]; ok && cur == pc {
				delete(g.pendingCommits, key)
			}
			g.pendingMu.Unlock()
			pc.ws.mu.Unlock()
		} else if err == nil {
			g.pendingMu.Lock()
			if cur, ok := g.pendingCommits[key]; ok && cur == pc {
				delete(g.pendingCommits, key)
			}
			g.pendingMu.Unlock()
		}
		pc.ws.uploadMu.Unlock()
		return err
	}
}

func (g *FS) flushOpenHandles(ctx context.Context) error {
	g.bufMu.Lock()
	bufs := make([]*sharedGitBuf, 0, len(g.inodeBufs))
	for _, sb := range g.inodeBufs {
		bufs = append(bufs, sb)
	}
	g.bufMu.Unlock()

	var errs []error
	for _, sb := range bufs {
		if err := sb.commit(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (g *FS) drainPendingCommits(ctx context.Context) error {
	var errs []error
	if err := g.reconcileAllPendingRenames(ctx); err != nil {
		errs = append(errs, err)
	}

	waitDone := make(chan struct{})
	go func() {
		g.pendingWG.Wait()
		close(waitDone)
	}()
	select {
	case <-waitDone:
	case <-ctx.Done():
		errs = append(errs, ctx.Err())
		return errors.Join(errs...)
	}

	g.pendingMu.Lock()
	remaining := make([]*pendingOverlayCommit, 0, len(g.pendingCommits))
	for _, pc := range g.pendingCommits {
		remaining = append(remaining, pc)
	}
	g.pendingMu.Unlock()

	for _, pc := range remaining {
		if g.hasPendingRenameFor(pc.ws.id, pc.rel) {
			continue
		}
		if err := g.drainPendingCommitFor(ctx, pc.ws.id, pc.rel); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
