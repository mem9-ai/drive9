package published

import (
	"context"
	"errors"
	"os"

	"github.com/mem9-ai/drive9/pkg/inofs"
)

var (
	_ inofs.AccessFS     = (*Router)(nil)
	_ inofs.XattrFS      = (*Router)(nil)
	_ inofs.SpecialFS    = (*Router)(nil)
	_ inofs.LockFS       = (*Router)(nil)
	_ inofs.FallocateFS  = (*Router)(nil)
	_ inofs.BatchCreator = (*Router)(nil)
	_ inofs.BatchWriter  = (*Router)(nil)
	_ inofs.BatchReader  = (*Router)(nil)
	_ inofs.CopyRangeFS  = (*Router)(nil)
	_ inofs.LseekFS          = (*Router)(nil)
	_ inofs.RemoteSyncer     = (*Router)(nil)
	_ inofs.DirHandleTracker = (*Router)(nil)
)

func checkMountAccess(ctx context.Context, attr inofs.Attr, mask uint32, defaultUID, defaultGID *uint32) error {
	caller, ok := inofs.CallerFrom(ctx)
	if !ok {
		return nil
	}
	return inofs.CheckAccess(attr, caller, mask, defaultUID, defaultGID, nil)
}

func (r *Router) Access(ctx context.Context, ino uint64, mask uint32) error {
	if r == nil {
		return inofs.ErrNoSys
	}
	if inofs.IsPublishedIno(ino) {
		if mask&inofs.AccessW != 0 {
			return inofs.ErrReadOnly
		}
		attr, err := r.GetAttr(ctx, ino)
		if err != nil {
			return err
		}
		return checkMountAccess(ctx, attr, mask, r.cfg.DefaultUID, r.cfg.DefaultGID)
	}
	if r.main == nil {
		return inofs.ErrNoSys
	}
	if mask&inofs.AccessW != 0 {
		if err := r.guardMainInodeMutation(ino); err != nil {
			return err
		}
	}
	if afs, ok := inofs.As[inofs.AccessFS](r.main); ok {
		err := afs.Access(ctx, ino, mask)
		if mask&inofs.AccessW != 0 {
			err = r.observeMainError(err)
		}
		return err
	}
	attr, err := r.main.GetAttr(ctx, ino)
	if err != nil {
		return err
	}
	return checkMountAccess(ctx, attr, mask, r.cfg.DefaultUID, r.cfg.DefaultGID)
}

func (r *Router) GetXattr(ctx context.Context, ino uint64, name string) ([]byte, error) {
	if r == nil {
		return nil, inofs.ErrNoSys
	}
	if inofs.IsPublishedIno(ino) {
		if _, _, _, ok := r.mappingSnapshot(ino); !ok {
			return nil, inofs.ErrStale
		}
		if name == "" {
			return nil, inofs.ErrInvalid
		}
		return nil, inofs.ErrNoAttr
	}
	if r.main == nil {
		return nil, inofs.ErrNoSys
	}
	if xfs, ok := inofs.As[inofs.XattrFS](r.main); ok {
		return xfs.GetXattr(ctx, ino, name)
	}
	if _, err := r.main.GetAttr(ctx, ino); err != nil {
		return nil, err
	}
	if name == "" {
		return nil, inofs.ErrInvalid
	}
	return nil, inofs.ErrNoAttr
}

func (r *Router) SetXattr(ctx context.Context, ino uint64, name string, value []byte, flags uint32) error {
	if r == nil {
		return inofs.ErrNoSys
	}
	if inofs.IsPublishedIno(ino) {
		return inofs.ErrReadOnly
	}
	if err := r.guardMainInodeMutation(ino); err != nil {
		return err
	}
	if r.main == nil {
		return inofs.ErrNoSys
	}
	if xfs, ok := inofs.As[inofs.XattrFS](r.main); ok {
		return r.observeMainError(xfs.SetXattr(ctx, ino, name, value, flags))
	}
	if _, err := r.main.GetAttr(ctx, ino); err != nil {
		return err
	}
	if name == "" {
		return inofs.ErrInvalid
	}
	return inofs.ErrNotSup
}

func (r *Router) ListXattr(ctx context.Context, ino uint64) ([]string, error) {
	if r == nil {
		return nil, inofs.ErrNoSys
	}
	if inofs.IsPublishedIno(ino) {
		if _, _, _, ok := r.mappingSnapshot(ino); !ok {
			return nil, inofs.ErrStale
		}
		return nil, nil
	}
	if r.main == nil {
		return nil, inofs.ErrNoSys
	}
	if xfs, ok := inofs.As[inofs.XattrFS](r.main); ok {
		return xfs.ListXattr(ctx, ino)
	}
	if _, err := r.main.GetAttr(ctx, ino); err != nil {
		return nil, err
	}
	return nil, nil
}

func (r *Router) RemoveXattr(ctx context.Context, ino uint64, name string) error {
	if r == nil {
		return inofs.ErrNoSys
	}
	if inofs.IsPublishedIno(ino) {
		return inofs.ErrReadOnly
	}
	if err := r.guardMainInodeMutation(ino); err != nil {
		return err
	}
	if r.main == nil {
		return inofs.ErrNoSys
	}
	if xfs, ok := inofs.As[inofs.XattrFS](r.main); ok {
		return r.observeMainError(xfs.RemoveXattr(ctx, ino, name))
	}
	if _, err := r.main.GetAttr(ctx, ino); err != nil {
		return err
	}
	if name == "" {
		return inofs.ErrInvalid
	}
	return inofs.ErrNoAttr
}

func (r *Router) finishMainCreate(ctx context.Context, parent uint64, name string, attr inofs.Attr) {
	r.observeMainEdge(parent, name, attr)
	r.inheritMainMark(parent, attr.Ino)
	r.trackMainReceiptPin(ctx, attr.Ino)
}

func (r *Router) Mknod(ctx context.Context, parent uint64, name string, mode, rdev uint32) (inofs.Attr, error) {
	if r == nil {
		return inofs.Attr{}, inofs.ErrNoSys
	}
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
	if sfs, ok := inofs.As[inofs.SpecialFS](r.main); ok {
		attr, err := sfs.Mknod(ctx, state.mainIno, name, mode, rdev)
		if err != nil {
			return inofs.Attr{}, r.observeMainError(err)
		}
		r.finishMainCreate(ctx, state.mainIno, name, attr)
		return attr, nil
	}
	if inofs.KindFromMode(mode) != inofs.KindRegular {
		return inofs.Attr{}, inofs.ErrNoSys
	}
	attr, fh, err := r.main.Create(ctx, state.mainIno, name, mode&0o7777, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		return inofs.Attr{}, r.observeMainError(err)
	}
	if fh != nil {
		_ = fh.Release(ctx)
	}
	r.finishMainCreate(ctx, state.mainIno, name, attr)
	return attr, nil
}

func (r *Router) GetLk(ctx context.Context, ino uint64, lk inofs.FileLock) (inofs.FileLock, bool, error) {
	if r == nil || r.locks == nil {
		return inofs.FileLock{}, false, inofs.ErrNoSys
	}
	return r.locks.GetLk(ctx, ino, lk)
}

func (r *Router) SetLk(ctx context.Context, ino uint64, lk inofs.FileLock, blocking bool) error {
	if r == nil || r.locks == nil {
		return inofs.ErrNoSys
	}
	if lk.Start > lk.End {
		return inofs.ErrInvalid
	}
	switch lk.Type {
	case inofs.LockRead, inofs.LockWrite, inofs.LockUnlock:
	default:
		return inofs.ErrInvalid
	}
	if lk.Type == inofs.LockWrite {
		if inofs.IsPublishedIno(ino) {
			return inofs.ErrReadOnly
		}
		if err := r.guardMainInodeMutation(ino); err != nil {
			return err
		}
	}
	return r.locks.SetLk(ctx, ino, lk, blocking)
}

// LocalHeldLockCount reports locks held only in the router fallback table.
// When Main implements LockFS, all locks (including Published read locks) live
// in Main's mount-local table and are counted by that layer instead.
func (r *Router) LocalHeldLockCount() int {
	if r == nil || r.fallbackLocks == nil {
		return 0
	}
	return r.fallbackLocks.HeldLockCount()
}

func (r *Router) Fallocate(ctx context.Context, ino uint64, off, length int64, mode uint32) error {
	if r == nil {
		return inofs.ErrNoSys
	}
	if inofs.IsPublishedIno(ino) {
		return inofs.ErrReadOnly
	}
	if err := r.guardMainInodeMutation(ino); err != nil {
		return err
	}
	if r.main == nil {
		return inofs.ErrNoSys
	}
	if fa, ok := inofs.As[inofs.FallocateFS](r.main); ok {
		return r.observeMainError(fa.Fallocate(ctx, ino, off, length, mode))
	}
	return r.observeMainError(inofs.ForwardFallocate(ctx, r.main, ino, off, length, mode))
}

func (r *Router) BatchCreate(ctx context.Context, items []inofs.BatchCreateItem) ([]inofs.BatchCreateResult, error) {
	if r == nil || r.main == nil {
		return nil, inofs.ErrNoSys
	}
	results := make([]inofs.BatchCreateResult, len(items))
	if len(items) == 0 {
		return results, nil
	}
	type safeItem struct {
		index  int
		parent uint64
		item   inofs.BatchCreateItem
	}
	safe := make([]safeItem, 0, len(items))
	for i, item := range items {
		if err := inofs.ValidateName(item.Name); err != nil {
			results[i].Err = err
			continue
		}
		state, err := r.prepareMainParentMutation(ctx, item.ParentIno)
		if err != nil {
			results[i].Err = err
			continue
		}
		if state.realAncestor && item.Name == state.nextName {
			results[i].Err = inofs.ErrExist
			continue
		}
		safe = append(safe, safeItem{index: i, parent: state.mainIno, item: item})
	}
	if len(safe) == 0 {
		return results, nil
	}
	mainItems := make([]inofs.BatchCreateItem, len(safe))
	for i, s := range safe {
		item := s.item
		item.ParentIno = s.parent
		mainItems[i] = item
	}
	var mainResults []inofs.BatchCreateResult
	var err error
	if bc, ok := inofs.As[inofs.BatchCreator](r.main); ok {
		mainResults, err = bc.BatchCreate(ctx, mainItems)
	} else {
		mainResults, err = inofs.ForwardBatchCreate(ctx, r.main, mainItems)
	}
	err = r.observeMainError(err)
	for i, s := range safe {
		if i >= len(mainResults) {
			results[s.index].Err = inofs.ErrInvalid
			continue
		}
		res := mainResults[i]
		if res.Err != nil {
			res.Err = r.observeMainError(res.Err)
		}
		results[s.index] = res
		if res.Err == nil && res.Attr.Ino != 0 {
			r.finishMainCreate(ctx, s.parent, s.item.Name, res.Attr)
		}
	}
	return results, err
}

func (r *Router) WriteSegments(ctx context.Context, ino uint64, segments []inofs.WriteSegment, expectedSize *int64) (inofs.Attr, error) {
	if r == nil {
		return inofs.Attr{}, inofs.ErrNoSys
	}
	if inofs.IsPublishedIno(ino) {
		return inofs.Attr{}, inofs.ErrReadOnly
	}
	if err := r.guardMainInodeMutation(ino); err != nil {
		return inofs.Attr{}, err
	}
	if r.main == nil {
		return inofs.Attr{}, inofs.ErrNoSys
	}
	if bw, ok := inofs.As[inofs.BatchWriter](r.main); ok {
		attr, err := bw.WriteSegments(ctx, ino, segments, expectedSize)
		return attr, r.observeMainError(err)
	}
	attr, err := inofs.ForwardWriteSegments(ctx, r.main, ino, segments, expectedSize)
	return attr, r.observeMainError(err)
}

func batchReadFromFS(ctx context.Context, fs inofs.Filesystem, inos []uint64) (map[uint64][]byte, error) {
	if br, ok := inofs.As[inofs.BatchReader](fs); ok {
		return br.BatchRead(ctx, inos)
	}
	out := make(map[uint64][]byte, len(inos))
	for _, ino := range inos {
		attr, err := fs.GetAttr(ctx, ino)
		if err != nil {
			if errors.Is(err, inofs.ErrNotFound) {
				continue
			}
			return out, err
		}
		if attr.Kind == inofs.KindDir {
			continue
		}
		if attr.Size <= 0 {
			out[ino] = []byte{}
			continue
		}
		buf := make([]byte, int(attr.Size))
		total := 0
		for total < len(buf) {
			n, rerr := fs.ReadAt(ctx, ino, int64(total), buf[total:])
			total += n
			if rerr != nil {
				return out, rerr
			}
			if n == 0 {
				break
			}
		}
		out[ino] = buf[:total]
	}
	return out, nil
}

func (r *Router) BatchRead(ctx context.Context, inos []uint64) (map[uint64][]byte, error) {
	if r == nil {
		return nil, inofs.ErrNoSys
	}
	out := make(map[uint64][]byte, len(inos))
	if len(inos) == 0 {
		return out, nil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}

	type targetRead struct {
		target   *Target
		branches []uint64
		byBranch map[uint64]uint64
	}
	mainInos := make([]uint64, 0, len(inos))
	groups := make(map[*Target]*targetRead)
	var order []*Target
	seen := make(map[uint64]struct{}, len(inos))
	for _, ino := range inos {
		if _, dup := seen[ino]; dup {
			continue
		}
		seen[ino] = struct{}{}
		if !inofs.IsPublishedIno(ino) {
			mainInos = append(mainInos, ino)
			continue
		}
		m, t, branch, ok := r.mappingSnapshot(ino)
		if !ok || t == nil {
			continue
		}
		if m.branch == 0 || branch == inofs.RootIno || m.kind == inofs.KindDir {
			continue
		}
		g := groups[t]
		if g == nil {
			g = &targetRead{target: t, byBranch: make(map[uint64]uint64)}
			groups[t] = g
			order = append(order, t)
		}
		g.branches = append(g.branches, branch)
		g.byBranch[branch] = ino
	}

	if len(mainInos) > 0 {
		if r.main == nil {
			return nil, inofs.ErrNoSys
		}
		data, err := batchReadFromFS(ctx, r.main, mainInos)
		if err != nil {
			return out, err
		}
		for ino, payload := range data {
			out[ino] = payload
		}
	}
	for _, t := range order {
		g := groups[t]
		if err := t.ensureStarted(ctx); err != nil {
			return out, err
		}
		data, err := batchReadFromFS(ctx, t.branch, g.branches)
		if err != nil {
			return out, err
		}
		for branch, payload := range data {
			if global, ok := g.byBranch[branch]; ok {
				out[global] = payload
			}
		}
	}
	return out, nil
}

func (r *Router) Lseek(ctx context.Context, ino uint64, offset int64, whence int) (int64, error) {
	if r == nil {
		return 0, inofs.ErrNoSys
	}
	if offset < 0 || (whence != inofs.SeekData && whence != inofs.SeekHole) {
		return 0, inofs.ErrInvalid
	}
	if inofs.IsPublishedIno(ino) {
		m, t, branch, ok := r.mappingSnapshot(ino)
		if !ok || t == nil {
			return 0, inofs.ErrStale
		}
		if m.branch == 0 || m.kind == inofs.KindDir {
			return 0, inofs.ErrIsDir
		}
		if err := t.ensureStarted(ctx); err != nil {
			return 0, err
		}
		if lf, ok := inofs.As[inofs.LseekFS](t.branch); ok {
			return lf.Lseek(ctx, branch, offset, whence)
		}
		return inofs.ForwardLseek(ctx, t.branch, branch, offset, whence)
	}
	if r.main == nil {
		return 0, inofs.ErrNoSys
	}
	if lf, ok := inofs.As[inofs.LseekFS](r.main); ok {
		return lf.Lseek(ctx, ino, offset, whence)
	}
	return inofs.ForwardLseek(ctx, r.main, ino, offset, whence)
}

func (r *Router) copyEndpointKind(ctx context.Context, ino uint64) (inofs.NodeKind, error) {
	if inofs.IsPublishedIno(ino) {
		m, t, _, ok := r.mappingSnapshot(ino)
		if !ok || t == nil {
			return "", inofs.ErrStale
		}
		if m.kind != "" {
			return m.kind, nil
		}
		attr, err := r.GetAttr(ctx, ino)
		if err != nil {
			return "", err
		}
		return attr.Kind, nil
	}
	if r.main == nil {
		return "", inofs.ErrNoSys
	}
	attr, err := r.main.GetAttr(ctx, ino)
	if err != nil {
		return "", err
	}
	return attr.Kind, nil
}

func (r *Router) CopyFileRange(ctx context.Context, srcIno uint64, srcOff int64, dstIno uint64, dstOff int64, length int64) (int64, error) {
	if r == nil {
		return 0, inofs.ErrNoSys
	}
	if srcOff < 0 || dstOff < 0 || length < 0 {
		return 0, inofs.ErrInvalid
	}
	if length == 0 {
		return 0, nil
	}
	dstPublished := inofs.IsPublishedIno(dstIno)
	if !dstPublished {
		if err := r.guardMainInodeMutation(dstIno); err != nil {
			return 0, err
		}
	}
	srcKind, err := r.copyEndpointKind(ctx, srcIno)
	if err != nil {
		return 0, err
	}
	dstKind, err := r.copyEndpointKind(ctx, dstIno)
	if err != nil {
		return 0, err
	}
	if srcKind == inofs.KindDir || dstKind == inofs.KindDir {
		return 0, inofs.ErrIsDir
	}
	if dstPublished {
		return 0, inofs.ErrReadOnly
	}
	if inofs.IsPublishedIno(srcIno) {
		return 0, inofs.ErrCrossDev
	}
	if r.main == nil {
		return 0, inofs.ErrNoSys
	}
	if cr, ok := inofs.As[inofs.CopyRangeFS](r.main); ok {
		n, err := cr.CopyFileRange(ctx, srcIno, srcOff, dstIno, dstOff, length)
		return n, r.observeMainError(err)
	}
	n, err := inofs.CopyFileRangeFallback(ctx, r.main, srcIno, srcOff, dstIno, dstOff, length)
	return n, r.observeMainError(err)
}

func (r *Router) SyncRemote(ctx context.Context, ino uint64) error {
	if r == nil {
		return inofs.ErrNoSys
	}
	if inofs.IsPublishedIno(ino) {
		return inofs.ErrReadOnly
	}
	if r.main == nil {
		return inofs.ErrNoSys
	}
	if rs, ok := inofs.As[inofs.RemoteSyncer](r.main); ok {
		return r.observeMainError(rs.SyncRemote(ctx, ino))
	}
	return r.observeMainError(r.main.Fsync(ctx, ino, false))
}

func (r *Router) OpenDirHandle(ctx context.Context, ino uint64) error {
	if r == nil || inofs.IsPublishedIno(ino) || r.main == nil {
		return nil
	}
	if tracker, ok := inofs.As[inofs.DirHandleTracker](r.main); ok {
		return tracker.OpenDirHandle(ctx, ino)
	}
	return nil
}

func (r *Router) ReleaseDirHandle(ino uint64) {
	if r == nil || inofs.IsPublishedIno(ino) || r.main == nil {
		return
	}
	if tracker, ok := inofs.As[inofs.DirHandleTracker](r.main); ok {
		tracker.ReleaseDirHandle(ino)
	}
}
