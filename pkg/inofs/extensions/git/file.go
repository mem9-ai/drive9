package git

import (
	"context"
	"errors"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fusecomp/writebuffer"
	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* Open Workspace File Handle */

type gitFile struct {
	g        *GitFS
	w        *workspace
	ino      uint64
	innerIno uint64
	flags    uint32
	writable bool

	// Clean-tree base snapshot captured at open so renames or tree refreshes
	// cannot lose the original blob identity before first materialization.
	treeSHA  string
	treeHead string
	treeRel  string

	mu       sync.Mutex
	path     string
	rel      string
	mode     uint32
	buf      *writebuffer.WriteBuffer
	dirty    bool
	unlinked bool
	fresh    bool
	mtime    time.Time
	wgen     uint64

	released atomic.Bool
}

var _ inofs.File = (*gitFile)(nil)

func (g *GitFS) trackHandle(h *gitFile) {
	g.liveByIno.Store(h.ino, h)
	g.openHandles.Store(h, h.ino)
}

func (g *GitFS) untrackHandle(h *gitFile) {
	g.openHandles.Delete(h)
	g.liveByIno.CompareAndDelete(h.ino, h)
}

func (g *GitFS) liveHandleForIno(ino uint64) *gitFile {
	if v, ok := g.liveByIno.Load(ino); ok {
		h := v.(*gitFile)
		h.mu.Lock()
		unlinked := h.unlinked
		h.mu.Unlock()
		if !unlinked {
			return h
		}
	}
	return nil
}

func (g *GitFS) liveHandleForPath(wsID, rel string) *gitFile {
	var found *gitFile
	g.openHandles.Range(func(key, _ any) bool {
		h, ok := key.(*gitFile)
		if !ok {
			return true
		}
		h.mu.Lock()
		match := !h.unlinked && h.w != nil && h.w.id == wsID && h.rel == rel
		h.mu.Unlock()
		if match {
			found = h
			return false
		}
		return true
	})
	return found
}

func (g *GitFS) claimWorkspaceOpen(w *workspace, ino, innerIno uint64, viewPath, rel string, flags, mode uint32) (*gitFile, error) {
	e, hit := w.lookup(rel)
	isCreate := flags&uint32(os.O_CREATE) != 0
	if hit && e.Op == "whiteout" && !isCreate {
		return nil, inofs.ErrNotFound
	}
	if hit && e.Op != "whiteout" && e.Kind == "dir" {
		return nil, inofs.ErrIsDir
	}
	fresh := (hit && e.Op == "whiteout") || (flags&uint32(os.O_TRUNC) != 0 && inofs.IsWriteFlags(flags))
	if hit && e.Op == "whiteout" {
		hit = false
	}

	h := &gitFile{
		g:        g,
		w:        w,
		ino:      ino,
		innerIno: innerIno,
		path:     viewPath,
		rel:      rel,
		flags:    flags,
		writable: inofs.IsWriteFlags(flags),
		fresh:    fresh,
		mtime:    time.Now(),
	}
	if hit {
		h.mode = parseMode(e.Mode)
		if !e.mtime.IsZero() {
			h.mtime = e.mtime
		}
	}
	if h.mode == 0 {
		h.mode = mode & 0o777
	}
	if n, head, ok := w.treeLookup(rel); ok {
		if n.Kind == "dir" && !hit && !fresh {
			return nil, inofs.ErrIsDir
		}
		if h.mode == 0 {
			h.mode = parseMode(n.Mode)
		}
		if !hit && !fresh && n.Kind == "file" {
			h.treeSHA, h.treeHead, h.treeRel = n.ObjectSHA, head, rel
		}
	}
	if h.mode == 0 {
		h.mode = 0o644
	}
	return h, nil
}

func (h *gitFile) Ino() uint64 { return h.ino }

func (h *gitFile) attr(ctx context.Context) inofs.Attr {
	h.mu.Lock()
	rel := h.rel
	mode := h.mode
	mtime := h.mtime
	hasBuf := h.buf != nil
	var bufSize int64
	if hasBuf {
		bufSize = h.buf.Size()
	}
	fresh := h.fresh
	treeSHA, treeHead, treeRel := h.treeSHA, h.treeHead, h.treeRel
	h.mu.Unlock()

	size := int64(0)
	if mtime.IsZero() {
		mtime = h.w.cleanTreeMtime()
	}
	if hasBuf {
		size = bufSize
	} else if !fresh {
		if e, hit := h.w.lookup(rel); hit && e.Op == "upsert" {
			if e.remote {
				size = e.size
			} else {
				size = int64(len(e.Content))
			}
			if !e.mtime.IsZero() {
				mtime = e.mtime
			}
		} else if treeSHA != "" {
			if n, _, ok := h.w.treeLookup(rel); ok && n.ObjectSHA == treeSHA && n.SizeBytes >= 0 {
				size = n.SizeBytes
			} else {
				resolved := h.g.resolveTreeNodeSize(ctx, h.w, treeHead, treeRel, treeSHA)
				h.w.noteTreeSize(rel, treeSHA, resolved)
				if resolved >= 0 {
					size = resolved
				}
			}
		} else if h.innerIno != 0 && !IsGitIno(h.innerIno) {
			if a, err := h.g.BaseFS.GetAttr(ctx, h.innerIno); err == nil {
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
		Ino:      h.ino,
		Kind:     inofs.KindRegular,
		Size:     size,
		Blocks:   inofs.CalcBlocks(size),
		Mode:     mode,
		Nlink:    1,
		UID:      *h.g.cfg.DefaultUID,
		GID:      *h.g.cfg.DefaultGID,
		Atime:    mtime,
		Mtime:    mtime,
		Ctime:    mtime,
		Revision: 1,
	}
}

func (h *gitFile) loadTreeBlob(ctx context.Context, head, rel, sha string) ([]byte, error) {
	data, err := h.g.materializeTreeEntry(ctx, h.w, head, rel, sha)
	if err != nil && !gitReadInterrupted(err) && h.g.localRoot != "" {
		if restoreErr := h.g.ensureWorkspaceState(ctx, h.w); restoreErr == nil {
			return h.g.materializeTreeEntry(ctx, h.w, head, rel, sha)
		}
	}
	return data, err
}

func (h *gitFile) ReadAt(ctx context.Context, off int64, dst []byte) (int, error) {
	if off < 0 {
		return 0, inofs.ErrInvalid
	}
	if len(dst) == 0 {
		return 0, nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.buf != nil {
		if off >= h.buf.Size() {
			return 0, nil
		}
		if err := h.buf.EnsurePartsForWrite(off, int64(len(dst))); err != nil {
			return 0, err
		}
		clear(dst)
		n := h.buf.ReadAt(off, dst)
		if rem := h.buf.Size() - off; rem < int64(n) {
			if rem < 0 {
				rem = 0
			}
			n = int(rem)
		}
		return n, nil
	}

	if h.fresh {
		return 0, nil
	}

	if e, hit := h.w.lookup(h.rel); hit {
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

	if h.treeSHA != "" {
		data, err := h.loadTreeBlob(ctx, h.treeHead, h.treeRel, h.treeSHA)
		if err == nil {
			h.w.noteTreeSize(h.rel, h.treeSHA, int64(len(data)))
			if off >= int64(len(data)) {
				return 0, nil
			}
			return copy(dst, data[off:]), nil
		}
		if gitReadInterrupted(err) {
			return 0, err
		}
	}

	if h.innerIno != 0 && !IsGitIno(h.innerIno) {
		return h.g.BaseFS.ReadAt(ctx, h.innerIno, off, dst)
	}
	return h.g.readRemoteStream(ctx, h.path, off, dst)
}

func (h *gitFile) WriteAt(ctx context.Context, off int64, data []byte) (int, error) {
	if !h.writable {
		return 0, inofs.ErrAccess
	}
	if off < 0 {
		return 0, inofs.ErrInvalid
	}
	h.mu.Lock()
	if err := h.ensureBufferLocked(ctx); err != nil {
		h.mu.Unlock()
		return 0, err
	}
	if h.flags&uint32(os.O_APPEND) != 0 && off == 0 {
		off = h.buf.Size()
	}
	if _, err := h.buf.Write(off, data); err != nil {
		h.mu.Unlock()
		return 0, err
	}
	h.dirty = true
	h.mtime = time.Now()
	h.wgen++
	syncIntent := h.isSyncIntent()
	h.mu.Unlock()

	if syncIntent {
		if err := h.commit(ctx); err != nil {
			return 0, err
		}
	}
	return len(data), nil
}

func (h *gitFile) isSyncIntent() bool {
	return h.flags&uint32(os.O_SYNC) != 0 ||
		isDSyncFlag(h.flags) ||
		h.g.syncPolicy == "write-sync" ||
		h.g.syncPolicy == "strict"
}

func (h *gitFile) Flush(ctx context.Context) error {
	if h.g.syncPolicy == "writeback" && !h.isSyncIntent() {
		return h.enqueueWriteback(ctx)
	}
	return h.commit(ctx)
}

func (h *gitFile) Fsync(ctx context.Context, _ bool) error {
	if err := h.commit(ctx); err != nil {
		return err
	}
	return h.g.drainPendingCommitFor(ctx, h.w.id, h.currentRel())
}

func (h *gitFile) Release(ctx context.Context) error {
	if h.released.Swap(true) {
		return nil
	}
	defer h.releaseBuffer()
	h.g.untrackHandle(h)

	h.mu.Lock()
	unlinked := h.unlinked
	h.mu.Unlock()
	if unlinked {
		return nil
	}
	if h.g.syncPolicy == "writeback" && !h.isSyncIntent() {
		return h.enqueueWriteback(ctx)
	}
	return h.commit(ctx)
}

func (h *gitFile) releaseBuffer() {
	h.mu.Lock()
	defer h.mu.Unlock()
	writebuffer.Discard(&h.buf)
}

func (h *gitFile) currentRel() string {
	h.mu.Lock()
	rel := h.rel
	h.mu.Unlock()
	return rel
}

func (h *gitFile) truncate(ctx context.Context, size int64) error {
	if size < 0 {
		return inofs.ErrInvalid
	}
	h.mu.Lock()
	if err := h.ensureBufferLocked(ctx); err != nil {
		h.mu.Unlock()
		return err
	}
	if err := h.buf.Truncate(size); err != nil {
		h.mu.Unlock()
		return err
	}
	h.dirty = true
	h.mtime = time.Now()
	h.wgen++
	syncIntent := h.isSyncIntent()
	h.mu.Unlock()
	if syncIntent {
		return h.commit(ctx)
	}
	return nil
}

func (h *gitFile) setMode(ctx context.Context, mode uint32) error {
	h.mu.Lock()
	h.mode = mode & 0o777
	h.dirty = true
	h.mtime = time.Now()
	h.wgen++
	syncIntent := h.isSyncIntent()
	h.mu.Unlock()
	if syncIntent {
		return h.commit(ctx)
	}
	return nil
}

func (h *gitFile) setMtime(t time.Time) {
	h.mu.Lock()
	h.mtime = t
	h.mu.Unlock()
}

func (h *gitFile) markUnlinked() {
	h.mu.Lock()
	h.unlinked = true
	h.mu.Unlock()
}

func (h *gitFile) retarget(newPath, newRel string) {
	h.mu.Lock()
	h.path = newPath
	h.rel = newRel
	h.mu.Unlock()
}

func (h *gitFile) snapshotForCommit(ctx context.Context) (image []byte, mode, rel, viewPath string, wgen uint64, ok bool, err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.unlinked || !h.dirty {
		return nil, "", "", "", 0, false, nil
	}
	if h.buf == nil {
		if err := h.ensureBufferLocked(ctx); err != nil {
			return nil, "", "", "", 0, false, err
		}
		if h.buf == nil {
			return nil, "", "", "", 0, false, nil
		}
	}
	if err := h.buf.LoadMissingParts(); err != nil {
		return nil, "", "", "", 0, false, err
	}
	image = append([]byte(nil), h.buf.Bytes()...)
	mode = formatFileMode(h.mode)
	return image, mode, h.rel, h.path, h.wgen, true, nil
}

func (h *gitFile) commit(ctx context.Context) error {
	image, mode, rel, viewPath, wgen, ok, err := h.snapshotForCommit(ctx)
	if err != nil || !ok {
		return err
	}
	ws := h.w
	ws.uploadMu.Lock()
	putErr := h.g.putOverlay(ctx, ws, rel, overlayEntry{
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
	h.mu.Lock()
	if h.wgen == wgen {
		h.dirty = false
		if h.buf != nil {
			h.buf.ClearDirty()
		}
	}
	h.mu.Unlock()
	h.g.emitEvent(inofs.CacheEvent{Kind: inofs.EventDataChanged, Ino: h.ino})
	h.g.scheduleGitStateCheckpoint(viewPath)
	return nil
}

func (h *gitFile) enqueueWriteback(ctx context.Context) error {
	image, mode, rel, viewPath, wgen, ok, err := h.snapshotForCommit(ctx)
	if err != nil || !ok {
		return err
	}
	entry := overlayEntry{
		Op:           "upsert",
		Kind:         "file",
		Content:      image,
		Mode:         mode,
		Materialized: true,
		mtime:        time.Now(),
	}
	h.w.set(rel, entry)
	h.mu.Lock()
	if h.wgen == wgen {
		h.dirty = false
		if h.buf != nil {
			h.buf.ClearDirty()
		}
	}
	h.mu.Unlock()
	h.g.enqueueWritebackCommit(h.w, rel, viewPath, h.ino, entry)
	return nil
}

func (h *gitFile) ensureBufferLocked(ctx context.Context) (err error) {
	if h.buf != nil {
		return nil
	}
	buf := writebuffer.NewWriteBuffer(h.path, bufferedMaxTotal, 0)
	buf.SetMemoryBudget(h.g.currentBudget())
	defer func() {
		if err != nil {
			buf.Reset()
			return
		}
		h.buf = buf
	}()

	if h.fresh {
		return nil
	}
	if e, hit := h.w.lookup(h.rel); hit && e.Op == "upsert" && e.Materialized {
		if _, err := buf.Write(0, e.Content); err != nil {
			return err
		}
		buf.ClearDirty()
		return nil
	}
	head, rel, sha := h.treeHead, h.treeRel, h.treeSHA
	if sha == "" {
		if n, current, ok := h.w.treeLookup(h.rel); ok && n.Kind == "file" {
			head, rel, sha = current, h.rel, n.ObjectSHA
		}
	}
	if sha != "" {
		data, lerr := h.loadTreeBlob(ctx, head, rel, sha)
		if lerr == nil {
			if _, werr := buf.Write(0, data); werr != nil {
				return werr
			}
			buf.ClearDirty()
			return nil
		}
		if h.treeSHA != "" || gitReadInterrupted(lerr) {
			return lerr
		}
	}

	// Preload from Inner if backed by an inner inode (works for both MemFS and remote.FS).
	if h.innerIno != 0 && !IsGitIno(h.innerIno) {
		attr, gerr := h.g.BaseFS.GetAttr(ctx, h.innerIno)
		if gerr != nil && !errors.Is(gerr, inofs.ErrNotFound) {
			return gerr
		}
		if gerr == nil && attr.Size > 0 {
			partSize := buf.PartSize()
			remoteSize := attr.Size
			innerIno := h.innerIno
			g := h.g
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
	st, statErr := h.g.cl.StatCtx(ctx, h.g.remotePathOf(h.path))
	if statErr != nil && !client.IsNotFound(statErr) {
		return mapClientError(statErr)
	}
	if statErr == nil && st != nil && st.Size > 0 {
		partSize := buf.PartSize()
		remoteSize := st.Size
		g := h.g
		remotePath := h.g.remotePathOf(h.path)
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

/* Async Writeback Overlay Commit Queue */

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

func pendingKey(wsID, rel string) string {
	return wsID + "\x00" + rel
}

func (g *GitFS) hasPendingCommit(wsID, rel string) bool {
	g.pendingMu.Lock()
	_, ok := g.pendingCommits[pendingKey(wsID, rel)]
	g.pendingMu.Unlock()
	return ok
}

func (g *GitFS) enqueueWritebackCommit(w *workspace, rel, viewPath string, ino uint64, entry overlayEntry) {
	key := pendingKey(w.id, rel)
	g.pendingMu.Lock()
	if g.pendingCommits == nil {
		g.pendingCommits = make(map[string]*pendingOverlayCommit)
	}
	gen := uint64(1)
	if prev, ok := g.pendingCommits[key]; ok {
		gen = prev.gen + 1
	}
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

	go func() {
		defer g.pendingWG.Done()
		defer close(pc.done)

		ctx, cancel := context.WithTimeout(context.Background(), defaultCheckpointTimeout)
		defer cancel()

		w.uploadMu.Lock()
		err := g.putOverlay(ctx, w, rel, entry)
		w.uploadMu.Unlock()

		g.pendingMu.Lock()
		pc.err = err
		if cur, ok := g.pendingCommits[key]; ok && cur == pc && err == nil {
			delete(g.pendingCommits, key)
		}
		g.pendingMu.Unlock()

		if err != nil {
			g.cfg.Logger.Warn("async git overlay commit failed",
				zap.String("workspace_id", w.id),
				zap.String("rel", rel),
				zap.Error(err))
			return
		}
		g.emitEvent(inofs.CacheEvent{Kind: inofs.EventDataChanged, Ino: ino})
		g.scheduleGitStateCheckpoint(viewPath)
	}()
}

func (g *GitFS) drainPendingCommitFor(ctx context.Context, wsID, rel string) error {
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
	if pc.err != nil {
		// Retry synchronously on explicit Fsync/Drain boundary.
		pc.ws.uploadMu.Lock()
		err := g.putOverlay(ctx, pc.ws, pc.rel, pc.entry)
		pc.ws.uploadMu.Unlock()
		if err != nil {
			return err
		}
		g.pendingMu.Lock()
		if cur, ok := g.pendingCommits[key]; ok && cur == pc {
			delete(g.pendingCommits, key)
		}
		g.pendingMu.Unlock()
	}
	return nil
}

func (g *GitFS) flushOpenHandles(ctx context.Context) error {
	var handles []*gitFile
	g.openHandles.Range(func(key, _ any) bool {
		if h, ok := key.(*gitFile); ok {
			handles = append(handles, h)
		}
		return true
	})
	var errs []error
	for _, h := range handles {
		if err := h.commit(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (g *GitFS) drainPendingCommits(ctx context.Context) error {
	waitDone := make(chan struct{})
	go func() {
		g.pendingWG.Wait()
		close(waitDone)
	}()
	select {
	case <-waitDone:
	case <-ctx.Done():
		return ctx.Err()
	}

	g.pendingMu.Lock()
	remaining := make([]*pendingOverlayCommit, 0, len(g.pendingCommits))
	for _, pc := range g.pendingCommits {
		remaining = append(remaining, pc)
	}
	g.pendingMu.Unlock()

	var errs []error
	for _, pc := range remaining {
		if err := g.drainPendingCommitFor(ctx, pc.ws.id, pc.rel); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
