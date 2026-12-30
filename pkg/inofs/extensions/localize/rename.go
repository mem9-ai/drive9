package localize

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	iofs "io/fs"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/mem9-ai/drive9/pkg/inofs"
	"github.com/mem9-ai/drive9/pkg/pathutil"
)

const remoteRenameTempPrefix = ".drive9-rename-"

const remoteRenameCleanupTimeout = 5 * time.Second

var renameTempSeq atomic.Uint64

func randomRenameTempName() string {
	var b [12]byte
	if _, err := rand.Read(b[:]); err == nil {
		return remoteRenameTempPrefix + hex.EncodeToString(b[:]) + ".tmp"
	}
	return fmt.Sprintf("%s%x-%d.tmp", remoteRenameTempPrefix, time.Now().UnixNano(), renameTempSeq.Add(1))
}

func (l *FS) cleanupRemoteTemp(ctx context.Context, remoteParent uint64, tmpName string) {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), remoteRenameCleanupTimeout)
	defer cancel()
	_ = l.Inner.Unlink(cleanupCtx, remoteParent, tmpName)
}

/* Four-Direction Rename (Local<->Local, Remote<->Remote, Local<->Remote) */

func (l *FS) Rename(ctx context.Context, oldParent uint64, oldName string, newParent uint64, newName string, flags uint32) error {
	if err := inofs.ValidateName(oldName); err != nil {
		return err
	}
	if err := inofs.ValidateName(newName); err != nil {
		return err
	}
	if flags&inofs.RenameWhiteout != 0 {
		return inofs.ErrInvalid
	}
	if flags&^(inofs.RenameNoReplace|inofs.RenameExchange) != 0 {
		return inofs.ErrInvalid
	}
	if flags&inofs.RenameNoReplace != 0 && flags&inofs.RenameExchange != 0 {
		return inofs.ErrInvalid
	}

	if l.overlay == nil && l.transient == nil {
		return l.renameRemoteOnly(ctx, oldParent, oldName, newParent, newName, flags)
	}

	oldParentLocal, oldParentPlane, oldParentPath, oldParentOK, err := l.resolveParentDir(oldParent)
	if err != nil {
		return err
	}
	newParentLocal, newParentPlane, newParentPath, newParentOK, err := l.resolveParentDir(newParent)
	if err != nil {
		return err
	}

	if !oldParentLocal && !newParentLocal && (!oldParentOK || !newParentOK) {
		return l.renameRemoteOnly(ctx, oldParent, oldName, newParent, newName, flags)
	}

	oldPath := joinDir(oldParentPath, oldName)
	newPath := joinDir(newParentPath, newName)

	// Classify source plane and whether source is a directory.
	srcPlane, srcIsDir, srcAttr, hasSrcAttr, err := l.classifyRenameSource(
		ctx, oldParent, oldName, oldParentLocal, oldParentPlane, oldPath,
	)
	if err != nil {
		return err
	}

	// Same path is a POSIX no-op once source existence is verified.
	if oldPath == newPath && oldParent == newParent {
		if srcPlane != planeRemote {
			if _, serr := l.overlayForPlane(srcPlane).Lstat(oldPath); serr != nil {
				return mapOSError(serr)
			}
			return nil
		}
		if !hasSrcAttr {
			if _, lerr := l.Inner.Lookup(ctx, oldParent, oldName); lerr != nil {
				return lerr
			}
		}
		return nil
	}

	// If source is remote and destination might be local, probe source kind
	// once so directory-anchored ignore rules evaluate with the true dirHint.
	if srcPlane == planeRemote && !hasSrcAttr && (newParentLocal || l.mightClassifyLocal(ctx, newPath) || l.transientFor(newPath, false) != nil) {
		attr, lerr := l.Inner.Lookup(ctx, oldParent, oldName)
		if lerr != nil {
			return lerr
		}
		srcAttr = attr
		hasSrcAttr = true
		srcIsDir = attr.Kind == inofs.KindDir
	}

	dstPlane := l.classifyRenameDest(ctx, newParentLocal, newParentPlane, newPath, srcIsDir)

	switch {
	case srcPlane != planeRemote && dstPlane != planeRemote:
		return l.renameLocalToLocal(ctx, srcPlane, dstPlane, oldPath, newPath, flags)
	case srcPlane == planeRemote && dstPlane == planeRemote:
		return l.renameRemoteToRemote(ctx, oldParent, oldName, newParent, newName, oldPath, newPath, flags)
	case srcPlane != planeRemote && dstPlane == planeRemote:
		return l.renameLocalToRemote(ctx, srcPlane, oldPath, newParent, newName, newPath, flags)
	default:
		if !hasSrcAttr {
			attr, lerr := l.Inner.Lookup(ctx, oldParent, oldName)
			if lerr != nil {
				return lerr
			}
			srcAttr = attr
		}
		return l.renameRemoteToLocal(ctx, oldParent, oldName, oldPath, srcAttr, dstPlane, newPath, flags)
	}
}

func (l *FS) resolveParentDir(ino uint64) (isLocal bool, plane localPlane, viewPath string, ok bool, err error) {
	if IsLocalIno(ino) {
		snap, found := l.localNodes.snapshot(ino)
		if !found || snap.path == "" {
			return true, planeRemote, "", false, inofs.ErrNotFound
		}
		ov := l.overlayForPlane(snap.plane)
		info, lerr := ov.Lstat(snap.path)
		if lerr != nil {
			return true, snap.plane, "", false, mapOSError(lerr)
		}
		if !info.IsDir() {
			return true, snap.plane, "", false, inofs.ErrNotDir
		}
		return true, snap.plane, snap.path, true, nil
	}
	p, found := l.dirs.pathOf(ino)
	return false, planeRemote, p, found, nil
}

func (l *FS) classifyRenameSource(
	ctx context.Context,
	oldParent uint64,
	oldName string,
	oldParentLocal bool,
	oldParentPlane localPlane,
	oldPath string,
) (plane localPlane, isDir bool, remoteAttr inofs.Attr, hasRemoteAttr bool, err error) {
	if tr := l.transientFor(oldPath, false); tr != nil {
		return planeTransient, false, inofs.Attr{}, false, nil
	}
	if oldParentLocal {
		if oldParentPlane == planeOverlay && l.policy.HasRemoteOnly() &&
			!l.classifiesLocal(ctx, oldPath, false) && !l.classifiesLocal(ctx, oldPath, true) {
			if _, lerr := l.overlay.Lstat(oldPath); errors.Is(lerr, os.ErrNotExist) {
				return planeRemote, false, inofs.Attr{}, false, nil
			}
		}
		ov := l.overlayForPlane(oldParentPlane)
		info, lerr := ov.Lstat(oldPath)
		if lerr != nil {
			return oldParentPlane, false, inofs.Attr{}, false, mapOSError(lerr)
		}
		return oldParentPlane, info.IsDir(), inofs.Attr{}, false, nil
	}

	if l.overlay != nil && l.mightClassifyLocal(ctx, oldPath) {
		info, lerr := l.overlay.Lstat(oldPath)
		dirHint := lerr == nil && info.IsDir()
		if l.classifiesLocal(ctx, oldPath, dirHint) {
			if lerr != nil {
				return planeOverlay, false, inofs.Attr{}, false, mapOSError(lerr)
			}
			return planeOverlay, info.IsDir(), inofs.Attr{}, false, nil
		}
		// Handle directory-only gitignore rules when the overlay does not have
		// the entry yet, shadowing a matching remote directory.
		if lerr != nil && l.classifiesLocal(ctx, oldPath, true) {
			attr, rerr := l.Inner.Lookup(ctx, oldParent, oldName)
			if rerr != nil {
				return planeRemote, false, inofs.Attr{}, false, rerr
			}
			if attr.Kind == inofs.KindDir {
				return planeOverlay, true, inofs.Attr{}, false, inofs.ErrNotFound
			}
			return planeRemote, false, attr, true, nil
		}
	}
	return planeRemote, false, inofs.Attr{}, false, nil
}

func (l *FS) classifyRenameDest(ctx context.Context, newParentLocal bool, newParentPlane localPlane, newPath string, srcIsDir bool) localPlane {
	if l.transientFor(newPath, srcIsDir) != nil {
		return planeTransient
	}
	if l.classifiesLocal(ctx, newPath, srcIsDir) {
		return planeOverlay
	}
	if newParentLocal {
		if newParentPlane == planeOverlay && l.policy.HasRemoteOnly() && !l.classifiesLocal(ctx, newPath, srcIsDir) {
			return planeRemote
		}
		return newParentPlane
	}
	return planeRemote
}

func (l *FS) renameRemoteOnly(ctx context.Context, oldParent uint64, oldName string, newParent uint64, newName string, flags uint32) error {
	if l.Inner == nil {
		return inofs.ErrNoSys
	}
	if err := l.Inner.Rename(ctx, oldParent, oldName, newParent, newName, flags); err != nil {
		return err
	}
	oldParentPath, oldOK := l.dirs.pathOf(oldParent)
	newParentPath, newOK := l.dirs.pathOf(newParent)
	if oldOK && newOK {
		oldPath := joinDir(oldParentPath, oldName)
		newPath := joinDir(newParentPath, newName)
		if flags&inofs.RenameExchange != 0 {
			l.dirs.exchangePrefix(oldPath, newPath)
		} else {
			l.dirs.renamePrefix(oldPath, newPath)
			l.renameSQLiteCandidatePrefix(oldPath, newPath)
		}
		l.invalidateGitIgnoreForPath(oldPath, true)
		l.invalidateGitIgnoreForPath(newPath, true)
	} else {
		l.invalidateGitIgnoreAll()
	}
	return nil
}

/* Local -> Local Rename */

func (l *FS) renameLocalToLocal(ctx context.Context, srcPlane, dstPlane localPlane, oldPath, newPath string, flags uint32) error {
	if flags&inofs.RenameExchange != 0 {
		return inofs.ErrInvalid
	}
	noReplace := flags&inofs.RenameNoReplace != 0
	if srcPlane == dstPlane {
		ov := l.overlayForPlane(srcPlane)
		srcInfo, err := ov.Lstat(oldPath)
		if err != nil {
			return mapOSError(err)
		}
		if err := ov.Rename(oldPath, newPath, noReplace); err != nil {
			return mapOSError(err)
		}
		l.localNodes.renamePrefix(srcPlane, oldPath, newPath)
		if srcPlane == planeTransient {
			l.pruneTransientParents(oldPath)
		}
		l.invalidateGitIgnoreForPath(oldPath, srcInfo.IsDir())
		l.invalidateGitIgnoreForPath(newPath, srcInfo.IsDir())
		return nil
	}

	// Cross-plane between overlay and transient (rare): copy then remove.
	srcOv := l.overlayForPlane(srcPlane)
	dstOv := l.overlayForPlane(dstPlane)
	srcInfo, err := srcOv.Lstat(oldPath)
	if err != nil {
		return mapOSError(err)
	}
	if noReplace {
		if _, derr := dstOv.Lstat(newPath); derr == nil {
			return inofs.ErrExist
		}
	}
	if err := l.copyLocalToLocalOverlay(srcOv, dstOv, oldPath, newPath, srcInfo); err != nil {
		return err
	}
	if err := l.removeLocalSubtree(srcOv, srcPlane, oldPath); err != nil {
		return err
	}
	if srcPlane == planeTransient {
		l.pruneTransientParents(oldPath)
	}
	l.invalidateGitIgnoreForPath(oldPath, srcInfo.IsDir())
	l.invalidateGitIgnoreForPath(newPath, srcInfo.IsDir())
	return nil
}

func (l *FS) copyLocalToLocalOverlay(srcOv, dstOv *overlay, oldPath, newPath string, srcInfo iofs.FileInfo) error {
	if srcInfo.IsDir() {
		return inofs.ErrIsDir
	}
	if srcInfo.Mode()&iofs.ModeSymlink != 0 {
		target, err := srcOv.Readlink(oldPath)
		if err != nil {
			return mapOSError(err)
		}
		_ = dstOv.Remove(newPath)
		return mapOSError(dstOv.Symlink(target, newPath))
	}
	srcFile, err := srcOv.OpenFile(oldPath, os.O_RDONLY, 0)
	if err != nil {
		return mapOSError(err)
	}
	defer func() { _ = srcFile.Close() }()

	if err := l.writeStreamToOverlay(dstOv, newPath, localFileMode(srcInfo.Mode()), srcInfo.Size(), srcInfo.ModTime(), func(w io.Writer) (int64, error) {
		return io.Copy(w, srcFile)
	}); err != nil {
		return err
	}
	return nil
}

/* Remote -> Remote Rename With Backing Subtree Coherence */

func (l *FS) renameRemoteToRemote(
	ctx context.Context,
	oldParent uint64,
	oldName string,
	newParent uint64,
	newName string,
	oldPath string,
	newPath string,
	flags uint32,
) error {
	if l.Inner == nil {
		return inofs.ErrNoSys
	}
	if flags&inofs.RenameExchange == 0 {
		if err := l.pruneRenameDestParents(ctx, oldParent, oldName, newParent, newName, newPath); err != nil {
			return err
		}
	}
	if err := l.Inner.Rename(ctx, oldParent, oldName, newParent, newName, flags); err != nil {
		return err
	}
	if flags&inofs.RenameExchange != 0 {
		l.dirs.exchangePrefix(oldPath, newPath)
		l.invalidateGitIgnoreForPath(oldPath, true)
		l.invalidateGitIgnoreForPath(newPath, true)
		return nil
	}

	l.dirs.renamePrefix(oldPath, newPath)
	l.renameSQLiteCandidatePrefix(oldPath, newPath)
	if err := l.migrateOverlaySubtree(l.overlay, planeOverlay, oldPath, newPath); err != nil {
		// Remote rename already committed; retry once before surfacing error.
		if retryErr := l.migrateOverlaySubtree(l.overlay, planeOverlay, oldPath, newPath); retryErr != nil {
			return mapOSError(retryErr)
		}
	}
	_ = l.migrateOverlaySubtree(l.transient, planeTransient, oldPath, newPath)
	l.invalidateGitIgnoreForPath(oldPath, true)
	l.invalidateGitIgnoreForPath(newPath, true)
	return nil
}

func (l *FS) pruneRenameDestParents(
	ctx context.Context,
	oldParent uint64,
	oldName string,
	newParent uint64,
	newName string,
	newPath string,
) error {
	if l.overlay == nil {
		return nil
	}
	if _, err := l.overlay.Lstat(newPath); err != nil {
		return nil
	}
	oldAttr, err := l.Inner.Lookup(ctx, oldParent, oldName)
	if err != nil {
		return err
	}
	if oldAttr.Kind != inofs.KindDir {
		return nil
	}
	if st, err := l.Inner.Lookup(ctx, newParent, newName); err == nil && st.Kind != inofs.KindDir {
		return nil
	}
	if err := l.pruneBackingDirs(ctx, newPath); err != nil {
		if errors.Is(err, inofs.ErrNotEmpty) || errors.Is(err, inofs.ErrExist) {
			return inofs.ErrNotEmpty
		}
		return err
	}
	return nil
}

func (l *FS) migrateOverlaySubtree(ov *overlay, plane localPlane, oldPath, newPath string) error {
	if ov == nil {
		return nil
	}
	if strings.HasPrefix(newPath, oldPath+"/") || strings.HasPrefix(oldPath, newPath+"/") {
		return nil
	}
	info, err := ov.Lstat(oldPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if !info.IsDir() {
		return nil
	}
	entries, err := ov.ReadDir(oldPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if len(entries) == 0 {
		return nil
	}
	if err := ov.Rename(oldPath, newPath, false); err != nil {
		return err
	}
	l.localNodes.renamePrefix(plane, oldPath, newPath)
	return nil
}

/* Local -> Remote Rename */

func (l *FS) renameLocalToRemote(
	ctx context.Context,
	srcPlane localPlane,
	oldPath string,
	newParent uint64,
	newName string,
	newPath string,
	flags uint32,
) error {
	if flags&inofs.RenameExchange != 0 {
		return inofs.ErrInvalid
	}
	if l.Inner == nil {
		return inofs.ErrNoSys
	}
	srcOv := l.overlayForPlane(srcPlane)
	srcInfo, err := srcOv.Lstat(oldPath)
	if err != nil {
		return mapOSError(err)
	}

	remoteNewParent := newParent
	if IsLocalIno(newParent) {
		parentPath := pathutil.DirOf(newPath)
		resolved, ok := l.resolveRemoteDir(ctx, parentPath)
		if !ok {
			return inofs.ErrNotFound
		}
		remoteNewParent = resolved
	}

	noReplace := flags&inofs.RenameNoReplace != 0
	var existingDst *inofs.Attr
	if dstAttr, derr := l.Inner.Lookup(ctx, remoteNewParent, newName); derr == nil {
		if noReplace {
			return inofs.ErrExist
		}
		if srcInfo.IsDir() && dstAttr.Kind != inofs.KindDir {
			return inofs.ErrNotDir
		}
		if !srcInfo.IsDir() && dstAttr.Kind == inofs.KindDir {
			return inofs.ErrIsDir
		}
		if srcInfo.IsDir() && dstAttr.Kind == inofs.KindDir {
			entries, rerr := l.Inner.ReadDir(ctx, dstAttr.Ino)
			if rerr != nil {
				return rerr
			}
			if len(entries) > 0 {
				return inofs.ErrNotEmpty
			}
			if perr := l.pruneBackingDirs(ctx, newPath); perr != nil {
				return perr
			}
		}
		existingDst = &dstAttr
	} else if !errors.Is(derr, inofs.ErrNotFound) {
		return derr
	}

	if srcInfo.IsDir() {
		if err := l.copyLocalDirToRemote(ctx, srcOv, srcPlane, oldPath, remoteNewParent, newName, newPath, srcInfo, existingDst); err != nil {
			return err
		}
	} else {
		if err := l.copyLocalLeafToRemote(ctx, srcOv, oldPath, remoteNewParent, newName, srcInfo, flags&inofs.RenameNoReplace); err != nil {
			return err
		}
	}

	if err := l.removeLocalSubtree(srcOv, srcPlane, oldPath); err != nil {
		return err
	}
	if srcPlane == planeTransient {
		l.pruneTransientParents(oldPath)
	}
	l.invalidateGitIgnoreForPath(oldPath, srcInfo.IsDir())
	l.invalidateGitIgnoreForPath(newPath, srcInfo.IsDir())
	return nil
}

func (l *FS) copyLocalLeafToRemote(
	ctx context.Context,
	srcOv *overlay,
	oldPath string,
	remoteParent uint64,
	newName string,
	srcInfo iofs.FileInfo,
	renameFlags uint32,
) error {
	// Validate and open the local source BEFORE touching the remote plane so
	// any source read/open failure leaves an existing remote destination intact.
	if srcInfo.Mode()&iofs.ModeSymlink != 0 {
		target, err := srcOv.Readlink(oldPath)
		if err != nil {
			return mapOSError(err)
		}
		tmpName := randomRenameTempName()
		if _, err := l.Inner.Symlink(ctx, remoteParent, tmpName, target); err != nil {
			return err
		}
		if err := l.Inner.Rename(ctx, remoteParent, tmpName, remoteParent, newName, renameFlags); err != nil {
			l.cleanupRemoteTemp(ctx, remoteParent, tmpName)
			return err
		}
		return nil
	}
	if !srcInfo.Mode().IsRegular() {
		return inofs.ErrNoSys
	}

	srcFile, err := srcOv.OpenFile(oldPath, os.O_RDONLY, 0)
	if err != nil {
		return mapOSError(err)
	}
	defer func() { _ = srcFile.Close() }()

	tmpName := randomRenameTempName()
	mode := localFileMode(srcInfo.Mode())
	attr, rf, err := l.Inner.Create(ctx, remoteParent, tmpName, mode, uint32(os.O_WRONLY|os.O_CREATE|os.O_EXCL))
	if err != nil {
		return err
	}
	staged := false
	defer func() {
		if !staged {
			l.cleanupRemoteTemp(ctx, remoteParent, tmpName)
		}
	}()

	buf := make([]byte, 64*1024)
	var off int64
	for {
		n, rerr := srcFile.Read(buf)
		for pos := 0; pos < n; {
			written, werr := rf.WriteAt(ctx, off, buf[pos:n])
			if werr != nil {
				_ = rf.Release(ctx)
				return werr
			}
			if written <= 0 {
				_ = rf.Release(ctx)
				return io.ErrShortWrite
			}
			pos += written
			off += int64(written)
		}
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			_ = rf.Release(ctx)
			return mapOSError(rerr)
		}
	}
	if err := rf.Flush(ctx); err != nil {
		_ = rf.Release(ctx)
		return err
	}
	if err := rf.Release(ctx); err != nil {
		return err
	}
	mtime := srcInfo.ModTime()
	_, _ = l.Inner.SetAttr(ctx, attr.Ino, inofs.SetAttrRequest{
		Mode:  &mode,
		Mtime: &mtime,
	})
	if rs, ok := inofs.As[inofs.RemoteSyncer](l.Inner); ok {
		if err := rs.SyncRemote(ctx, attr.Ino); err != nil {
			return err
		}
	} else if err := l.Inner.Fsync(ctx, attr.Ino, false); err != nil && !errors.Is(err, inofs.ErrNoSys) {
		return err
	}
	if err := l.Inner.Rename(ctx, remoteParent, tmpName, remoteParent, newName, renameFlags); err != nil {
		return err
	}
	staged = true
	return nil
}

func (l *FS) copyLocalDirToRemote(
	ctx context.Context,
	srcOv *overlay,
	srcPlane localPlane,
	oldPath string,
	remoteParent uint64,
	newName string,
	newPath string,
	srcInfo iofs.FileInfo,
	existingDst *inofs.Attr,
) error {
	var dstDirIno uint64
	createdDir := false
	mode := localFileMode(srcInfo.Mode())
	if existingDst != nil {
		dstDirIno = existingDst.Ino
		mtime := srcInfo.ModTime()
		_, _ = l.Inner.SetAttr(ctx, dstDirIno, inofs.SetAttrRequest{Mode: &mode, Mtime: &mtime})
	} else {
		attr, err := l.Inner.Mkdir(ctx, remoteParent, newName, mode)
		if err != nil {
			return err
		}
		dstDirIno = attr.Ino
		createdDir = true
	}
	l.dirs.record(dstDirIno, newPath)

	entries, err := srcOv.ReadDir(oldPath)
	if err != nil {
		if createdDir {
			_ = l.Inner.Rmdir(ctx, remoteParent, newName)
			l.dirs.removePrefix(newPath)
		}
		return mapOSError(err)
	}

	for _, e := range entries {
		if strings.HasPrefix(e.Name(), xplaneTempPrefix) {
			continue
		}
		childOldPath := joinDir(oldPath, e.Name())
		childNewPath := joinDir(newPath, e.Name())
		childInfo, ierr := srcOv.Lstat(childOldPath)
		if ierr != nil {
			if errors.Is(ierr, os.ErrNotExist) {
				continue
			}
			return mapOSError(ierr)
		}
		// If a descendant inside the moved directory still classifies local at
		// its destination path (e.g. nested node_modules), move it in the
		// local overlay so it remains visible after the move.
		if srcPlane == planeOverlay && l.classifiesLocal(ctx, childNewPath, childInfo.IsDir()) {
			if rerr := srcOv.Rename(childOldPath, childNewPath, false); rerr != nil {
				return mapOSError(rerr)
			}
			l.localNodes.renamePrefix(planeOverlay, childOldPath, childNewPath)
			continue
		}
		if childInfo.IsDir() {
			if cerr := l.copyLocalDirToRemote(ctx, srcOv, srcPlane, childOldPath, dstDirIno, e.Name(), childNewPath, childInfo, nil); cerr != nil {
				if createdDir {
					_ = l.removeRemoteSubtree(ctx, remoteParent, newName, dstDirIno)
					l.dirs.removePrefix(newPath)
				}
				return cerr
			}
		} else {
			if cerr := l.copyLocalLeafToRemote(ctx, srcOv, childOldPath, dstDirIno, e.Name(), childInfo, 0); cerr != nil {
				if createdDir {
					_ = l.removeRemoteSubtree(ctx, remoteParent, newName, dstDirIno)
					l.dirs.removePrefix(newPath)
				}
				return cerr
			}
		}
	}
	return nil
}

/* Remote -> Local Rename (With Quota Enforcement and Rollback) */

func (l *FS) renameRemoteToLocal(
	ctx context.Context,
	oldParent uint64,
	oldName string,
	oldPath string,
	srcAttr inofs.Attr,
	dstPlane localPlane,
	newPath string,
	flags uint32,
) error {
	if flags&inofs.RenameExchange != 0 {
		return inofs.ErrInvalid
	}
	if l.Inner == nil {
		return inofs.ErrNoSys
	}
	dstOv := l.overlayForPlane(dstPlane)
	noReplace := flags&inofs.RenameNoReplace != 0

	dstInfo, dstErr := dstOv.Lstat(newPath)
	dstExisted := dstErr == nil
	if dstErr != nil && !errors.Is(dstErr, os.ErrNotExist) {
		return mapOSError(dstErr)
	}
	if dstExisted {
		if noReplace {
			return inofs.ErrExist
		}
		if srcAttr.Kind == inofs.KindDir && !dstInfo.IsDir() {
			return inofs.ErrNotDir
		}
		if srcAttr.Kind != inofs.KindDir && dstInfo.IsDir() {
			return inofs.ErrIsDir
		}
		if srcAttr.Kind == inofs.KindDir && dstInfo.IsDir() {
			entries, rerr := dstOv.ReadDir(newPath)
			if rerr != nil {
				return mapOSError(rerr)
			}
			if len(entries) > 0 {
				return inofs.ErrNotEmpty
			}
		}
	}

	var rollbackPaths []string
	rollback := func() {
		for i := len(rollbackPaths) - 1; i >= 0; i-- {
			_ = l.removeLocalSubtree(dstOv, dstPlane, rollbackPaths[i])
		}
	}

	if srcAttr.Kind == inofs.KindDir {
		if err := l.copyRemoteDirToLocal(ctx, srcAttr, oldPath, dstOv, dstPlane, newPath, dstExisted, &rollbackPaths); err != nil {
			rollback()
			return err
		}
	} else {
		if err := l.copyRemoteLeafToLocal(ctx, srcAttr, dstOv, dstPlane, newPath, dstExisted); err != nil {
			return err
		}
	}

	// Copy succeeded; now remove the remote source.
	if srcAttr.Kind == inofs.KindDir {
		if err := l.removeRemoteSubtree(ctx, oldParent, oldName, srcAttr.Ino); err != nil {
			return err
		}
		l.dirs.removePrefix(oldPath)
		// Also move any local overlay descendants that lived under the remote
		// source directory into the new local directory.
		if l.overlay != nil && dstPlane == planeOverlay {
			_ = l.mergeOverlayDescendants(oldPath, newPath)
		}
	} else {
		if err := l.Inner.Unlink(ctx, oldParent, oldName); err != nil && !errors.Is(err, inofs.ErrNotFound) {
			return err
		}
	}

	l.forgetSQLiteCandidatePath(oldPath)
	l.invalidateGitIgnoreForPath(oldPath, srcAttr.Kind == inofs.KindDir)
	l.invalidateGitIgnoreForPath(newPath, srcAttr.Kind == inofs.KindDir)
	return nil
}

func (l *FS) copyRemoteLeafToLocal(
	ctx context.Context,
	srcAttr inofs.Attr,
	dstOv *overlay,
	dstPlane localPlane,
	newPath string,
	dstExisted bool,
) error {
	switch srcAttr.Kind {
	case inofs.KindSymlink:
		target, err := l.Inner.ReadLink(ctx, srcAttr.Ino)
		if err != nil {
			return err
		}
		if dstExisted {
			if err := l.removeLocalFileQuotaAware(dstOv, dstPlane, newPath); err != nil {
				return err
			}
		}
		if err := dstOv.Symlink(target, newPath); err != nil {
			return mapOSError(err)
		}
		if info, lerr := dstOv.Lstat(newPath); lerr == nil {
			l.localNodes.resolve(dstPlane, newPath, info)
		}
		return nil

	case inofs.KindRegular:
		err := l.writeStreamToOverlay(dstOv, newPath, srcAttr.Mode&0o7777, srcAttr.Size, srcAttr.Mtime, func(w io.Writer) (int64, error) {
			buf := make([]byte, 64*1024)
			var off int64
			for {
				n, rerr := l.Inner.ReadAt(ctx, srcAttr.Ino, off, buf)
				if n > 0 {
					wn, werr := w.Write(buf[:n])
					off += int64(wn)
					if werr != nil {
						return off, werr
					}
				}
				if rerr != nil {
					return off, rerr
				}
				if n == 0 {
					break
				}
			}
			return off, nil
		})
		if err != nil {
			return err
		}
		if info, lerr := dstOv.Lstat(newPath); lerr == nil {
			l.localNodes.resolve(dstPlane, newPath, info)
		}
		return nil

	default:
		return inofs.ErrNoSys
	}
}

// writeStreamToOverlay atomically writes a regular file into dstOv via a
// sibling temp file while enforcing byte quota and free-space ratio before
// replacing the destination.
func (l *FS) writeStreamToOverlay(
	dstOv *overlay,
	newPath string,
	mode uint32,
	expectedSize int64,
	mtime time.Time,
	writeFn func(w io.Writer) (int64, error),
) error {
	unlock := func() {}
	oldSize := int64(0)
	oldSingleLink := false
	if dstOv.Quota() != nil {
		unlock = dstOv.ReplaceLock(newPath)
		if fi, err := dstOv.Lstat(newPath); err == nil && fi.Mode().IsRegular() {
			oldSize = fi.Size()
			oldSingleLink = backingLinkCount(fi) <= 1
		}
	}
	defer unlock()

	if expectedSize < 0 {
		expectedSize = 0
	}
	chargeBase := int64(0)
	if oldSingleLink {
		chargeBase = oldSize
	}
	preGrowth := expectedSize - chargeBase
	if preGrowth < 0 {
		preGrowth = 0
	}
	tok, err := dstOv.ChargeGrowth(newPath, preGrowth)
	if err != nil {
		return mapOSError(err)
	}
	extraTokens := []chargeToken{}
	cleanupCharges := func() {
		dstOv.ResolveCharge(tok, 0)
		for _, et := range extraTokens {
			dstOv.ResolveCharge(et, 0)
		}
	}

	tmpFile, tmpAbs, err := dstOv.CreateTempSibling(newPath)
	if err != nil {
		cleanupCharges()
		return mapOSError(err)
	}
	removeTmp := true
	defer func() {
		if tmpFile != nil {
			_ = tmpFile.Close()
		}
		if removeTmp {
			_ = os.Remove(tmpAbs)
		}
	}()

	// Wrap writer so bytes exceeding expectedSize are also admitted against
	// the quota before being written to host disk.
	admittedCap := chargeBase + preGrowth
	var writtenTotal int64
	qw := &quotaStreamWriter{
		w: tmpFile,
		beforeWrite: func(n int64) error {
			if writtenTotal+n <= admittedCap {
				writtenTotal += n
				return nil
			}
			extra := (writtenTotal + n) - admittedCap
			et, qerr := dstOv.ChargeGrowth(newPath, extra)
			if qerr != nil {
				return mapOSError(qerr)
			}
			extraTokens = append(extraTokens, et)
			admittedCap += extra
			writtenTotal += n
			return nil
		},
	}

	landedBytes, werr := writeFn(qw)
	if werr != nil {
		cleanupCharges()
		return mapOSError(werr)
	}
	if mode != 0 {
		_ = tmpFile.Chmod(posixFileMode(mode))
	}
	if cerr := tmpFile.Close(); cerr != nil {
		tmpFile = nil
		cleanupCharges()
		return mapOSError(cerr)
	}
	tmpFile = nil

	if !mtime.IsZero() {
		_ = os.Chtimes(tmpAbs, mtime, mtime)
	}

	dstAbs, err := dstOv.abs(newPath)
	if err != nil {
		cleanupCharges()
		return mapOSError(err)
	}
	if err := os.Rename(tmpAbs, dstAbs); err != nil {
		cleanupCharges()
		return mapOSError(err)
	}
	removeTmp = false

	// Settle quota charges against the exact bytes that landed.
	remainingLanded := landedBytes - chargeBase
	if remainingLanded < 0 {
		remainingLanded = 0
	}
	resolveOne := func(t chargeToken) {
		used := remainingLanded
		if used > t.amount {
			used = t.amount
		}
		dstOv.ResolveCharge(t, used)
		remainingLanded -= used
	}
	resolveOne(tok)
	for _, et := range extraTokens {
		resolveOne(et)
	}
	if oldSingleLink {
		if residual := oldSize - landedBytes; residual > 0 {
			dstOv.ReleaseBytes(residual)
		}
		dstOv.RetireMutation(newPath, oldSize, landedBytes)
	} else {
		dstOv.RetireMutation(newPath, 0, landedBytes)
	}
	return nil
}

type quotaStreamWriter struct {
	w           io.Writer
	beforeWrite func(n int64) error
}

func (q *quotaStreamWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if err := q.beforeWrite(int64(len(p))); err != nil {
		return 0, err
	}
	return q.w.Write(p)
}

func (l *FS) copyRemoteDirToLocal(
	ctx context.Context,
	srcAttr inofs.Attr,
	oldPath string,
	dstOv *overlay,
	dstPlane localPlane,
	newPath string,
	dstExisted bool,
	rollbackPaths *[]string,
) error {
	mode := srcAttr.Mode & 0o7777
	if mode == 0 {
		mode = 0o755
	}
	if !dstExisted {
		if err := dstOv.Mkdir(newPath, mode); err != nil {
			return mapOSError(err)
		}
		*rollbackPaths = append(*rollbackPaths, newPath)
	} else {
		_ = dstOv.Chmod(newPath, mode)
	}
	if info, lerr := dstOv.Lstat(newPath); lerr == nil {
		l.localNodes.resolve(dstPlane, newPath, info)
	}

	entries, err := l.Inner.ReadDir(ctx, srcAttr.Ino)
	if err != nil {
		return err
	}
	for _, e := range entries {
		childOldPath := joinDir(oldPath, e.Name)
		childNewPath := joinDir(newPath, e.Name)
		var childAttr inofs.Attr
		if e.Attr != nil {
			childAttr = *e.Attr
		} else {
			a, lerr := l.Inner.Lookup(ctx, srcAttr.Ino, e.Name)
			if lerr != nil {
				return lerr
			}
			childAttr = a
		}
		if childAttr.Kind == inofs.KindDir {
			if cerr := l.copyRemoteDirToLocal(ctx, childAttr, childOldPath, dstOv, dstPlane, childNewPath, false, rollbackPaths); cerr != nil {
				return cerr
			}
		} else {
			if cerr := l.copyRemoteLeafToLocal(ctx, childAttr, dstOv, dstPlane, childNewPath, false); cerr != nil {
				return cerr
			}
			*rollbackPaths = append(*rollbackPaths, childNewPath)
		}
	}
	if !srcAttr.Mtime.IsZero() {
		_ = dstOv.ChtimesPair(newPath, srcAttr.Mtime, srcAttr.Mtime)
	}
	return nil
}

func (l *FS) mergeOverlayDescendants(oldPath, newPath string) error {
	if l.overlay == nil {
		return nil
	}
	entries, err := l.overlay.ReadDir(oldPath)
	if err != nil {
		return nil
	}
	for _, e := range entries {
		childOld := joinDir(oldPath, e.Name())
		childNew := joinDir(newPath, e.Name())
		if _, derr := l.overlay.Lstat(childNew); derr == nil {
			continue
		}
		if rerr := l.overlay.Rename(childOld, childNew, true); rerr == nil {
			l.localNodes.renamePrefix(planeOverlay, childOld, childNew)
		}
	}
	_ = l.overlay.Remove(oldPath)
	return nil
}

/* Subtree Cleanup Helpers */

func (l *FS) removeLocalFileQuotaAware(ov *overlay, plane localPlane, viewPath string) error {
	unlock := func() {}
	if ov.Quota() != nil {
		unlock = ov.ReplaceLock(viewPath)
	}
	defer unlock()

	info, err := ov.Lstat(viewPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return mapOSError(err)
	}
	if err := ov.Remove(viewPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return mapOSError(err)
	}
	if info.Mode().IsRegular() {
		baseline := int64(0)
		if backingLinkCount(info) > 1 {
			baseline = info.Size()
		}
		ov.RetireFile(info, "", viewPath, info.Size(), baseline)
		if backingLinkCount(info) <= 1 {
			ov.ReleaseBytes(info.Size())
		}
	}
	l.localNodes.unlinkPath(plane, viewPath)
	return nil
}

func (l *FS) removeLocalSubtree(ov *overlay, plane localPlane, viewPath string) error {
	info, err := ov.Lstat(viewPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			l.localNodes.unlinkPrefix(plane, viewPath)
			return nil
		}
		return mapOSError(err)
	}
	if !info.IsDir() {
		return l.removeLocalFileQuotaAware(ov, plane, viewPath)
	}
	entries, err := ov.ReadDir(viewPath)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return mapOSError(err)
	}
	for _, e := range entries {
		childPath := joinDir(viewPath, e.Name())
		if rerr := l.removeLocalSubtree(ov, plane, childPath); rerr != nil {
			return rerr
		}
	}
	if err := ov.Remove(viewPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return mapOSError(err)
	}
	l.localNodes.unlinkPath(plane, viewPath)
	return nil
}

func (l *FS) removeRemoteSubtree(ctx context.Context, parent uint64, name string, dirIno uint64) error {
	entries, err := l.Inner.ReadDir(ctx, dirIno)
	if err != nil {
		if errors.Is(err, inofs.ErrNotFound) {
			return nil
		}
		return err
	}
	for _, e := range entries {
		if e.Kind == inofs.KindDir {
			if rerr := l.removeRemoteSubtree(ctx, dirIno, e.Name, e.Ino); rerr != nil {
				return rerr
			}
		} else {
			if uerr := l.Inner.Unlink(ctx, dirIno, e.Name); uerr != nil && !errors.Is(uerr, inofs.ErrNotFound) {
				return uerr
			}
		}
	}
	if err := l.Inner.Rmdir(ctx, parent, name); err != nil && !errors.Is(err, inofs.ErrNotFound) {
		return err
	}
	return nil
}
