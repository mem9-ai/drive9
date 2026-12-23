// Package localize provides an inode-native inofs.Filesystem middleware that
// routes policy-classified local subtrees (such as node_modules, .venv,
// .gitignore-gated target, and DeclarativeLocal paths like .git) to a
// persistent host-disk overlay, and routes live SQLite WAL-index (-shm)
// sidecars to an ephemeral transient plane.
package localize

import (
	"context"
	"errors"
	"fmt"
	"io"
	iofs "io/fs"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"

	"go.uber.org/zap"

	"github.com/mem9-ai/drive9/pkg/inofs"
	"github.com/mem9-ai/drive9/pkg/logger"
	"github.com/mem9-ai/drive9/pkg/pathutil"
)

/* LocalizeFS Layer */

// LocalizeFS wraps an inner inofs.Filesystem with a bit-partitioned host-disk
// local overlay ([LocalInoBit, 1<<60)), disk quota enforcement, a transient
// SQLite -shm sidecar plane, and hybrid directory merging.
type LocalizeFS struct {
	inofs.BaseFS

	cfg       Config
	log       *zap.Logger
	policy    *Policy
	overlay   *overlay
	transient *overlay

	localNodes *localTable
	dirs       *dirCache

	openDBMu sync.Mutex
	openDBs  map[string]int
	unlinked map[string]bool

	sqliteMu         sync.RWMutex
	sqliteCandidates map[uint64]string

	ignoreMu       sync.Mutex
	repoRoots      map[string]string
	ignoreFiles    map[string]cachedIgnoreFile
	ignoreSets     map[string]*ignoreRuleset
	ignoreFileInos map[uint64]string

	unsubMu sync.Mutex
	unsub   func()
}

var (
	_ inofs.Filesystem   = (*LocalizeFS)(nil)
	_ inofs.SpecialFS    = (*LocalizeFS)(nil)
	_ inofs.FallocateFS  = (*LocalizeFS)(nil)
	_ inofs.AccessFS     = (*LocalizeFS)(nil)
	_ inofs.LseekFS      = (*LocalizeFS)(nil)
	_ inofs.CopyRangeFS  = (*LocalizeFS)(nil)
	_ inofs.DirStreamFS  = (*LocalizeFS)(nil)
	_ inofs.BatchCreator = (*LocalizeFS)(nil)
	_ inofs.BatchWriter  = (*LocalizeFS)(nil)
	_ inofs.BatchReader  = (*LocalizeFS)(nil)
)

// New constructs a LocalizeFS wrapping inner with cfg. The persistent overlay
// directory (<LocalRoot>/overlay) is created and its quota initialized when
// LocalRoot is set and either pattern rules or DeclarativeLocal are active.
func New(inner inofs.Filesystem, cfg Config) (*LocalizeFS, error) {
	log := cfg.Logger
	if log == nil {
		log = logger.L()
	}
	policy := NewPolicy(
		cfg.Profile,
		cfg.LocalOnlyPatterns,
		cfg.LocalGitignoreAwarePatterns,
		cfg.RemoteOnlyPatterns,
		cfg.ApplyBuiltinDefaults,
	)
	ov := newOverlay(cfg.LocalRoot)
	tr := newOverlay(cfg.TransientRoot)

	if ov != nil && (policy.Enabled() || cfg.DeclarativeLocal != nil) {
		if err := ov.EnsureRoot(); err != nil {
			return nil, fmt.Errorf("localize: overlay root: %w", err)
		}
		if err := ov.SetQuota(cfg.QuotaBytes, cfg.effectiveFreeRatio(), log); err != nil {
			return nil, fmt.Errorf("localize: overlay quota: %w", err)
		}
	}
	if tr != nil {
		if err := tr.EnsureRoot(); err != nil {
			tr = nil
		}
	}

	l := &LocalizeFS{
		BaseFS:           inofs.BaseFS{Inner: inner},
		cfg:              cfg,
		log:              log,
		policy:           policy,
		overlay:          ov,
		transient:        tr,
		localNodes:       newLocalTable(),
		dirs:             newDirCache(),
		openDBs:          make(map[string]int),
		unlinked:         make(map[string]bool),
		sqliteCandidates: make(map[uint64]string),
		repoRoots:        make(map[string]string),
		ignoreFiles:      make(map[string]cachedIgnoreFile),
		ignoreSets:       make(map[string]*ignoreRuleset),
		ignoreFileInos:   make(map[uint64]string),
	}

	if inner != nil {
		if evSource, ok := inofs.As[inofs.EventSource](inner); ok {
			l.unsub = evSource.Subscribe(l.onInnerEvent)
		}
	}
	return l, nil
}

// OverlayRoot returns the persistent host-disk overlay directory path
// (<LocalRoot>/overlay), or empty string if LocalRoot was blank.
func (l *LocalizeFS) OverlayRoot() string {
	return l.overlay.Root()
}

// TransientOverlayRoot returns the transient sidecar backing directory path,
// or empty string if the transient plane is disabled.
func (l *LocalizeFS) TransientOverlayRoot() string {
	return l.transient.Root()
}

// OverlayQuotaUsed reports the bytes currently accounted to the persistent
// overlay quota (0 when quota is disabled).
func (l *LocalizeFS) OverlayQuotaUsed() int64 {
	return l.overlay.Quota().Used()
}

// OverlayQuotaRefusals reports how many local writes were refused by quota.
func (l *LocalizeFS) OverlayQuotaRefusals() int64 {
	return l.overlay.Quota().Refusals()
}

/* Routing Helpers */

func (l *LocalizeFS) overlayForPlane(plane localPlane) *overlay {
	if plane == planeTransient {
		return l.transient
	}
	return l.overlay
}

func (l *LocalizeFS) mightClassifyLocal(ctx context.Context, viewPath string) bool {
	if l.overlay == nil || reservedViewPath(viewPath) {
		return false
	}
	if l.policy.MightMatchLocal(viewPath) {
		return true
	}
	return l.cfg.DeclarativeLocal != nil && l.cfg.DeclarativeLocal(ctx, viewPath)
}

func (l *LocalizeFS) classifiesLocal(ctx context.Context, viewPath string, dirHint bool) bool {
	if l.overlay == nil || reservedViewPath(viewPath) {
		return false
	}
	if l.policy.Enabled() {
		oracle := func(vp string, dh bool) (bool, bool) {
			return l.gitIgnoreCheck(ctx, vp, dh)
		}
		if l.policy.Classify(viewPath, oracle, dirHint) == LayerLocalOnly {
			return true
		}
	}
	return l.cfg.DeclarativeLocal != nil && l.cfg.DeclarativeLocal(ctx, viewPath)
}

func (l *LocalizeFS) overlayFor(ctx context.Context, viewPath string, dirHint bool) (*overlay, localPlane) {
	if tr := l.transientFor(viewPath, dirHint); tr != nil {
		return tr, planeTransient
	}
	if l.classifiesLocal(ctx, viewPath, dirHint) {
		return l.overlay, planeOverlay
	}
	return nil, planeRemote
}

func (l *LocalizeFS) targetOverlayFor(ctx context.Context, parent uint64, viewPath string, dirHint bool) (*overlay, localPlane) {
	if ov, plane := l.overlayFor(ctx, viewPath, dirHint); ov != nil {
		return ov, plane
	}
	if IsLocalIno(parent) {
		snap, ok := l.localNodes.snapshot(parent)
		if !ok {
			return nil, planeRemote
		}
		if snap.plane == planeOverlay && l.policy.HasRemoteOnly() && !l.classifiesLocal(ctx, viewPath, dirHint) {
			return nil, planeRemote
		}
		return l.overlayForPlane(snap.plane), snap.plane
	}
	return nil, planeRemote
}

func (l *LocalizeFS) attrFromLocalInfo(ino uint64, info iofs.FileInfo) inofs.Attr {
	attr := inofs.Attr{
		Ino:      ino,
		Kind:     kindFromFileInfo(info),
		Size:     info.Size(),
		Mode:     localFileMode(info.Mode()),
		Revision: 1,
	}
	fillLocalAttr(&attr, info, l.cfg.DefaultUID, l.cfg.DefaultGID)
	return attr
}

func reservedViewPath(viewPath string) bool {
	return viewPath == "/.drive9" || strings.HasPrefix(viewPath, "/.drive9/")
}

/* Core inofs.Filesystem Implementation */

func (l *LocalizeFS) Lookup(ctx context.Context, parent uint64, name string) (inofs.Attr, error) {
	if IsLocalIno(parent) {
		return l.lookupInLocalDir(ctx, parent, name)
	}
	if name == "." || name == ".." {
		return l.BaseFS.Lookup(ctx, parent, name)
	}
	if err := inofs.ValidateName(name); err != nil {
		return inofs.Attr{}, err
	}
	if l.overlay == nil && l.transient == nil {
		return l.BaseFS.Lookup(ctx, parent, name)
	}

	parentPath, hasPath := l.dirs.pathOf(parent)
	if !hasPath {
		return l.BaseFS.Lookup(ctx, parent, name)
	}
	childPath := joinDir(parentPath, name)

	// Transient sidecar plane takes precedence while DB handle is open.
	if tr := l.transientFor(childPath, false); tr != nil {
		info, err := tr.Lstat(childPath)
		if err != nil {
			return inofs.Attr{}, mapOSError(err)
		}
		ino := l.localNodes.resolve(planeTransient, childPath, info)
		return l.attrFromLocalInfo(ino, info), nil
	}

	// Persistent local overlay: probe only when policy or DeclarativeLocal can
	// match so non-local remote lookups incur zero host-disk syscalls.
	if l.mightClassifyLocal(ctx, childPath) {
		info, lerr := l.overlay.Lstat(childPath)
		dirHint := lerr == nil && info.IsDir()
		if l.classifiesLocal(ctx, childPath, dirHint) {
			if lerr != nil {
				return inofs.Attr{}, mapOSError(lerr)
			}
			ino := l.localNodes.resolve(planeOverlay, childPath, info)
			return l.attrFromLocalInfo(ino, info), nil
		}
	}

	attr, err := l.BaseFS.Lookup(ctx, parent, name)
	if err != nil {
		return inofs.Attr{}, err
	}
	switch attr.Kind {
	case inofs.KindDir:
		// Directory-only gitignore rules (e.g. "target/") shadow a remote dir
		// even before it exists in the local overlay.
		if l.mightClassifyLocal(ctx, childPath) && l.classifiesLocal(ctx, childPath, true) {
			return inofs.Attr{}, inofs.ErrNotFound
		}
		l.dirs.record(attr.Ino, childPath)
	case inofs.KindRegular:
		if isGitIgnoreFileName(childPath) {
			l.trackIgnoreFileIno(attr.Ino, childPath)
		}
		if l.transient != nil && isSQLiteDBOrSidecarName(name) {
			l.trackSQLiteCandidate(attr.Ino, childPath)
		}
	}
	return attr, nil
}

func (l *LocalizeFS) lookupInLocalDir(ctx context.Context, parent uint64, name string) (inofs.Attr, error) {
	snap, ok := l.localNodes.snapshot(parent)
	if !ok || snap.path == "" {
		return inofs.Attr{}, inofs.ErrNotFound
	}
	parentOv := l.overlayForPlane(snap.plane)
	parentInfo, err := parentOv.Lstat(snap.path)
	if err != nil {
		return inofs.Attr{}, mapOSError(err)
	}
	if !parentInfo.IsDir() {
		return inofs.Attr{}, inofs.ErrNotDir
	}
	switch name {
	case ".":
		return l.attrFromLocalInfo(parent, parentInfo), nil
	case "..":
		gp := pathutil.DirOf(snap.path)
		if gp == "/" {
			return l.BaseFS.GetAttr(ctx, inofs.RootIno)
		}
		if l.classifiesLocal(ctx, gp, true) {
			if info, lerr := l.overlay.Lstat(gp); lerr == nil {
				gpIno := l.localNodes.resolve(planeOverlay, gp, info)
				return l.attrFromLocalInfo(gpIno, info), nil
			}
		}
		if gpIno, found := l.dirs.inoOf(gp); found {
			return l.BaseFS.GetAttr(ctx, gpIno)
		}
		return l.attrFromLocalInfo(parent, parentInfo), nil
	}
	if err := inofs.ValidateName(name); err != nil {
		return inofs.Attr{}, err
	}

	childPath := joinDir(snap.path, name)
	if tr := l.transientFor(childPath, false); tr != nil {
		info, lerr := tr.Lstat(childPath)
		if lerr != nil {
			return inofs.Attr{}, mapOSError(lerr)
		}
		ino := l.localNodes.resolve(planeTransient, childPath, info)
		return l.attrFromLocalInfo(ino, info), nil
	}

	// Respect RemoteOnlyPatterns carve-outs underneath a local directory.
	if snap.plane == planeOverlay && l.policy.HasRemoteOnly() &&
		!l.classifiesLocal(ctx, childPath, false) && !l.classifiesLocal(ctx, childPath, true) {
		if remoteParent, ok := l.resolveRemoteDir(ctx, snap.path); ok {
			attr, rerr := l.BaseFS.Lookup(ctx, remoteParent, name)
			if rerr == nil && attr.Kind == inofs.KindDir {
				l.dirs.record(attr.Ino, childPath)
			}
			return attr, rerr
		}
		return inofs.Attr{}, inofs.ErrNotFound
	}

	info, lerr := parentOv.Lstat(childPath)
	if lerr != nil {
		return inofs.Attr{}, mapOSError(lerr)
	}
	ino := l.localNodes.resolve(snap.plane, childPath, info)
	return l.attrFromLocalInfo(ino, info), nil
}

func (l *LocalizeFS) GetAttr(ctx context.Context, ino uint64) (inofs.Attr, error) {
	if !IsLocalIno(ino) {
		return l.BaseFS.GetAttr(ctx, ino)
	}
	snap, ok := l.localNodes.snapshot(ino)
	if !ok {
		return inofs.Attr{}, inofs.ErrNotFound
	}
	ov := l.overlayForPlane(snap.plane)
	if snap.path != "" {
		info, err := ov.Lstat(snap.path)
		if err == nil {
			return l.attrFromLocalInfo(ino, info), nil
		}
		if errors.Is(err, os.ErrNotExist) && len(snap.paths) > 1 {
			for _, alt := range snap.paths[1:] {
				if altInfo, altErr := ov.Lstat(alt); altErr == nil {
					return l.attrFromLocalInfo(ino, altInfo), nil
				} else if !errors.Is(altErr, os.ErrNotExist) {
					return inofs.Attr{}, mapOSError(altErr)
				}
			}
		}
		if !errors.Is(err, os.ErrNotExist) || snap.openAny == nil {
			return inofs.Attr{}, mapOSError(err)
		}
	}
	if snap.openAny != nil {
		info, err := snap.openAny.file.Stat()
		if err != nil {
			return inofs.Attr{}, mapOSError(err)
		}
		attr := l.attrFromLocalInfo(ino, info)
		attr.Nlink = 0
		return attr, nil
	}
	return inofs.Attr{}, inofs.ErrNotFound
}

func (l *LocalizeFS) SetAttr(ctx context.Context, ino uint64, req inofs.SetAttrRequest) (inofs.Attr, error) {
	if !IsLocalIno(ino) {
		attr, err := l.BaseFS.SetAttr(ctx, ino, req)
		if err == nil && req.Size != nil {
			l.invalidateIfGitIgnoreIno(ino)
		}
		return attr, err
	}

	snap, ok := l.localNodes.snapshot(ino)
	if !ok {
		return inofs.Attr{}, inofs.ErrNotFound
	}
	if snap.path == "" && snap.openAny == nil {
		return inofs.Attr{}, inofs.ErrNotFound
	}
	ov := l.overlayForPlane(snap.plane)

	// Protect against following local symlinks on host disk during SetAttr.
	isSymlink := false
	if snap.path != "" {
		if info, lerr := ov.Lstat(snap.path); lerr == nil && info.Mode()&iofs.ModeSymlink != 0 {
			isSymlink = true
		}
	}
	if isSymlink {
		if req.Size != nil {
			return inofs.Attr{}, inofs.ErrInvalid
		}
		if req.Mode != nil {
			return inofs.Attr{}, inofs.ErrNoSys
		}
		if req.UID != nil || req.GID != nil {
			uid, gid := -1, -1
			if req.UID != nil {
				uid = int(*req.UID)
			}
			if req.GID != nil {
				gid = int(*req.GID)
			}
			if err := ov.Lchown(snap.path, uid, gid); err != nil {
				return inofs.Attr{}, mapOSError(err)
			}
		}
		return l.GetAttr(ctx, ino)
	}

	// Size truncation with quota admission and settlement.
	if req.Size != nil {
		newSize := *req.Size
		if newSize < 0 {
			return inofs.Attr{}, inofs.ErrInvalid
		}
		if snap.path != "" {
			info, lerr := ov.Lstat(snap.path)
			if lerr == nil && info.IsDir() {
				return inofs.Attr{}, inofs.ErrIsDir
			}
			if lerr == nil {
				if err := l.truncateLocalPath(ov, snap.path, newSize); err != nil {
					return inofs.Attr{}, err
				}
			} else if errors.Is(lerr, os.ErrNotExist) && snap.openAny != nil {
				if err := l.truncateLocalOpenFile(ov, snap.openWritable, snap.openAny, newSize); err != nil {
					return inofs.Attr{}, err
				}
			} else {
				return inofs.Attr{}, mapOSError(lerr)
			}
		} else {
			if err := l.truncateLocalOpenFile(ov, snap.openWritable, snap.openAny, newSize); err != nil {
				return inofs.Attr{}, err
			}
		}
	}

	// Mode update (with optional KillSUIDGID).
	if req.Mode != nil || req.KillSUIDGID {
		var targetMode uint32
		if req.Mode != nil {
			targetMode = *req.Mode & 0o7777
			if req.KillSUIDGID {
				targetMode &^= 0o6000
			}
		} else {
			curAttr, gerr := l.GetAttr(ctx, ino)
			if gerr != nil {
				return inofs.Attr{}, gerr
			}
			targetMode = curAttr.Mode & 0o7777
			targetMode &^= 0o4000
			if targetMode&0o0010 != 0 {
				targetMode &^= 0o2000
			}
		}
		if snap.path != "" {
			err := ov.Chmod(snap.path, targetMode)
			if errors.Is(err, os.ErrNotExist) && snap.openAny != nil {
				err = snap.openAny.file.Chmod(posixFileMode(targetMode))
			}
			if err != nil {
				return inofs.Attr{}, mapOSError(err)
			}
		} else {
			if err := snap.openAny.file.Chmod(posixFileMode(targetMode)); err != nil {
				return inofs.Attr{}, mapOSError(err)
			}
		}
	}

	// Ownership update.
	if req.UID != nil || req.GID != nil {
		uid, gid := -1, -1
		if req.UID != nil {
			uid = int(*req.UID)
		}
		if req.GID != nil {
			gid = int(*req.GID)
		}
		if snap.path != "" {
			err := ov.Lchown(snap.path, uid, gid)
			if errors.Is(err, os.ErrNotExist) && snap.openAny != nil {
				err = snap.openAny.file.Chown(uid, gid)
			}
			if err != nil {
				return inofs.Attr{}, mapOSError(err)
			}
		} else {
			if err := snap.openAny.file.Chown(uid, gid); err != nil {
				return inofs.Attr{}, mapOSError(err)
			}
		}
	}

	// Timestamps update (tolerating ENOENT on unlinked open handles, matching
	// SQLite WAL -shm writeback time flushes).
	if req.Atime != nil || req.Mtime != nil {
		curAttr, gerr := l.GetAttr(ctx, ino)
		if gerr != nil {
			return inofs.Attr{}, gerr
		}
		atime := curAttr.Atime
		mtime := curAttr.Mtime
		if req.Atime != nil {
			atime = *req.Atime
		}
		if req.Mtime != nil {
			mtime = *req.Mtime
		}
		if snap.path != "" {
			err := ov.ChtimesPair(snap.path, atime, mtime)
			if err != nil {
				if errors.Is(err, os.ErrNotExist) {
					if snap.openAny != nil {
						_ = futimesLocal(snap.openAny.file, atime, mtime)
					} else if !l.wasUnlinked(snap.path) {
						return inofs.Attr{}, mapOSError(err)
					}
				} else {
					return inofs.Attr{}, mapOSError(err)
				}
			}
		} else if snap.openAny != nil {
			_ = futimesLocal(snap.openAny.file, atime, mtime)
		}
	}

	if snap.path != "" && req.Size != nil {
		l.invalidateGitIgnoreForPath(snap.path, false)
	}
	return l.GetAttr(ctx, ino)
}

func (l *LocalizeFS) truncateLocalPath(ov *overlay, viewPath string, newSize int64) error {
	unlock := func() {}
	if ov.Quota() != nil {
		unlock = ov.ReplaceLock(viewPath)
	}
	defer unlock()

	res, err := ov.AdmitResize(viewPath, newSize)
	if err != nil {
		return mapOSError(err)
	}
	if err := ov.Truncate(viewPath, newSize); err != nil {
		ov.ReconcileResize(res)
		return mapOSError(err)
	}
	ov.ResolveCharge(res.charge, res.admitted)
	ov.RetireMutation(viewPath, res.preSize, newSize)
	return nil
}

func (l *LocalizeFS) truncateLocalOpenFile(ov *overlay, openWritable, openAny *localFile, newSize int64) error {
	target := openWritable
	if target == nil {
		target = openAny
	}
	if target == nil {
		return inofs.ErrNotFound
	}
	res, err := ov.AdmitFileResize(target.file, newSize)
	if err != nil {
		return mapOSError(err)
	}
	if err := target.file.Truncate(newSize); err != nil {
		ov.ReconcileResize(res)
		return mapOSError(err)
	}
	ov.ResolveCharge(res.charge, res.admitted)
	return nil
}

func (l *LocalizeFS) ReadDir(ctx context.Context, ino uint64) ([]inofs.DirEntry, error) {
	if IsLocalIno(ino) {
		return l.readLocalDir(ctx, ino)
	}

	remoteEntries, err := l.BaseFS.ReadDir(ctx, ino)
	if err != nil {
		return nil, err
	}
	dirPath, hasPath := l.dirs.pathOf(ino)
	if hasPath {
		for _, e := range remoteEntries {
			if e.Kind == inofs.KindDir {
				l.dirs.record(e.Ino, joinDir(dirPath, e.Name))
			}
		}
	}
	if !hasPath || (l.overlay == nil && l.transient == nil) {
		return remoteEntries, nil
	}

	byName := make(map[string]inofs.DirEntry, len(remoteEntries))
	shadowed := make(map[string]struct{})

	// Persistent local overlay children that classify local shadow remote rows.
	if l.overlay != nil {
		if extras, oerr := l.overlay.ReadDir(dirPath); oerr == nil {
			for _, e := range extras {
				if strings.HasPrefix(e.Name(), xplaneTempPrefix) {
					continue
				}
				info, ierr := e.Info()
				if ierr != nil {
					continue
				}
				childPath := joinDir(dirPath, e.Name())
				if !l.classifiesLocal(ctx, childPath, info.IsDir()) && l.transientFor(childPath, info.IsDir()) == nil {
					continue
				}
				childIno := l.localNodes.resolve(planeOverlay, childPath, info)
				attr := l.attrFromLocalInfo(childIno, info)
				byName[e.Name()] = inofs.DirEntry{
					Ino:  childIno,
					Name: e.Name(),
					Kind: attr.Kind,
					Attr: &attr,
				}
				shadowed[e.Name()] = struct{}{}
			}
		}
	}

	// Transient sidecar files join the remote parent listing (scaffolding dirs
	// in the transient tree are skipped so they never shadow remote directories).
	if l.transient != nil {
		if extras, terr := l.transient.ReadDir(dirPath); terr == nil {
			for _, e := range extras {
				if strings.HasPrefix(e.Name(), xplaneTempPrefix) {
					continue
				}
				if _, dup := shadowed[e.Name()]; dup {
					continue
				}
				info, ierr := e.Info()
				if ierr != nil || info.IsDir() {
					continue
				}
				childPath := joinDir(dirPath, e.Name())
				childIno := l.localNodes.resolve(planeTransient, childPath, info)
				attr := l.attrFromLocalInfo(childIno, info)
				byName[e.Name()] = inofs.DirEntry{
					Ino:  childIno,
					Name: e.Name(),
					Kind: attr.Kind,
					Attr: &attr,
				}
				shadowed[e.Name()] = struct{}{}
			}
		}
	}

	// Add non-shadowed remote entries. Remote entries whose path is owned by
	// the local overlay remain shadowed even if absent from host disk so
	// ReadDir and Lookup stay coherent.
	for _, e := range remoteEntries {
		if _, isShadowed := shadowed[e.Name]; isShadowed {
			continue
		}
		childPath := joinDir(dirPath, e.Name)
		if l.transientFor(childPath, e.Kind == inofs.KindDir) != nil {
			continue
		}
		if l.mightClassifyLocal(ctx, childPath) && l.classifiesLocal(ctx, childPath, e.Kind == inofs.KindDir) {
			continue
		}
		byName[e.Name] = e
	}

	out := make([]inofs.DirEntry, 0, len(byName))
	for _, e := range byName {
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

func (l *LocalizeFS) readLocalDir(ctx context.Context, ino uint64) ([]inofs.DirEntry, error) {
	snap, ok := l.localNodes.snapshot(ino)
	if !ok || snap.path == "" {
		return nil, inofs.ErrNotFound
	}
	ov := l.overlayForPlane(snap.plane)
	info, err := ov.Lstat(snap.path)
	if err != nil {
		return nil, mapOSError(err)
	}
	if !info.IsDir() {
		return nil, inofs.ErrNotDir
	}
	entries, err := ov.ReadDir(snap.path)
	if err != nil {
		return nil, mapOSError(err)
	}
	out := make([]inofs.DirEntry, 0, len(entries))
	seen := make(map[string]struct{}, len(entries))
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), xplaneTempPrefix) {
			continue
		}
		childInfo, ierr := e.Info()
		if ierr != nil {
			if errors.Is(ierr, os.ErrNotExist) {
				continue
			}
			return nil, mapOSError(ierr)
		}
		childPath := joinDir(snap.path, e.Name())
		if snap.plane == planeOverlay && !l.classifiesLocal(ctx, childPath, childInfo.IsDir()) && l.transientFor(childPath, childInfo.IsDir()) == nil {
			continue
		}
		childIno := l.localNodes.resolve(snap.plane, childPath, childInfo)
		attr := l.attrFromLocalInfo(childIno, childInfo)
		out = append(out, inofs.DirEntry{
			Ino:  childIno,
			Name: e.Name(),
			Kind: attr.Kind,
			Attr: &attr,
		})
		seen[e.Name()] = struct{}{}
	}
	// If RemoteOnlyPatterns carve out remote entries beneath this local dir,
	// merge those remote-classified entries if a matching remote dir exists.
	if snap.plane == planeOverlay && l.policy.HasRemoteOnly() {
		if remoteIno, ok := l.resolveRemoteDir(ctx, snap.path); ok {
			if remoteEntries, rerr := l.BaseFS.ReadDir(ctx, remoteIno); rerr == nil {
				for _, e := range remoteEntries {
					if _, dup := seen[e.Name]; dup {
						continue
					}
					childPath := joinDir(snap.path, e.Name)
					if l.classifiesLocal(ctx, childPath, e.Kind == inofs.KindDir) {
						continue
					}
					if e.Kind == inofs.KindDir {
						l.dirs.record(e.Ino, childPath)
					}
					out = append(out, e)
				}
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

func (l *LocalizeFS) ReadLink(ctx context.Context, ino uint64) (string, error) {
	if !IsLocalIno(ino) {
		return l.BaseFS.ReadLink(ctx, ino)
	}
	snap, ok := l.localNodes.snapshot(ino)
	if !ok || snap.path == "" {
		return "", inofs.ErrNotFound
	}
	target, err := l.overlayForPlane(snap.plane).Readlink(snap.path)
	if err != nil {
		return "", mapOSError(err)
	}
	return target, nil
}

func (l *LocalizeFS) Create(ctx context.Context, parent uint64, name string, mode uint32, flags uint32) (inofs.Attr, inofs.File, error) {
	if err := inofs.ValidateName(name); err != nil {
		return inofs.Attr{}, nil, err
	}
	if !IsLocalIno(parent) && l.overlay == nil && l.transient == nil {
		return l.BaseFS.Create(ctx, parent, name, mode, flags)
	}

	parentLocal, _, parentPath, parentOK, err := l.resolveParentDir(parent)
	if err != nil {
		return inofs.Attr{}, nil, err
	}
	if !parentLocal && !parentOK {
		return l.BaseFS.Create(ctx, parent, name, mode, flags)
	}

	viewPath := joinDir(parentPath, name)
	ov, plane := l.targetOverlayFor(ctx, parent, viewPath, false)
	if ov != nil {
		return l.createLocal(ov, plane, viewPath, mode, flags)
	}

	// Remote create (track DB open references for transient -shm routing and
	// invalidate .gitignore cache if needed).
	remoteParent := parent
	if parentLocal {
		resolved, ok := l.resolveRemoteDir(ctx, parentPath)
		if !ok {
			return inofs.Attr{}, nil, inofs.ErrNotFound
		}
		remoteParent = resolved
	}
	trackDB := l.transient != nil && (inofs.IsWriteFlags(flags) || isSQLiteDBOrSidecarName(name))
	isIgnore := isGitIgnoreFileName(viewPath)
	if trackDB {
		l.noteDBOpen(viewPath)
	}
	attr, f, cerr := l.BaseFS.Create(ctx, remoteParent, name, mode, flags)
	if cerr != nil {
		if trackDB {
			l.noteDBClose(viewPath)
		}
		return inofs.Attr{}, nil, cerr
	}
	if isIgnore {
		l.trackIgnoreFileIno(attr.Ino, viewPath)
		l.invalidateGitIgnoreForPath(viewPath, false)
	} else if name == ".git" {
		l.invalidateGitIgnoreForPath(viewPath, false)
	}
	if l.transient != nil && isSQLiteDBOrSidecarName(name) {
		l.trackSQLiteCandidate(attr.Ino, viewPath)
	}
	if trackDB || isIgnore {
		dbPath := ""
		if trackDB {
			dbPath = viewPath
		}
		return attr, &remoteTrackedFile{
			fs:       l,
			inner:    f,
			ino:      attr.Ino,
			dbPath:   dbPath,
			isIgnore: isIgnore,
		}, nil
	}
	return attr, f, nil
}

func isPermOrAccessErr(err error) bool {
	return errors.Is(err, os.ErrPermission) ||
		errors.Is(err, syscall.EACCES) ||
		errors.Is(err, syscall.EPERM)
}

// openOverlayFileWithWritebackUpgrade upgrades O_WRONLY opens to O_RDWR when
// permitted so Linux FUSE_CAP_WRITEBACK_CACHE read-modify-write page fills do
// not fail with EBADF on write-only handles. If the host file denies read
// access (EACCES/EPERM), it falls back to the original O_WRONLY flags.
func openOverlayFileWithWritebackUpgrade(ov *overlay, viewPath string, openFlags int, mode uint32) (*os.File, int, error) {
	acc := openFlags & (os.O_RDONLY | os.O_WRONLY | os.O_RDWR)
	if acc == os.O_WRONLY {
		rwFlags := (openFlags &^ os.O_WRONLY) | os.O_RDWR
		file, err := ov.OpenFile(viewPath, rwFlags, mode)
		if err == nil {
			return file, rwFlags, nil
		}
		if !isPermOrAccessErr(err) {
			return nil, openFlags, err
		}
	}
	file, err := ov.OpenFile(viewPath, openFlags, mode)
	return file, openFlags, err
}

func (l *LocalizeFS) createLocal(ov *overlay, plane localPlane, viewPath string, mode uint32, flags uint32) (inofs.Attr, inofs.File, error) {
	openFlags := (int(flags) &^ os.O_APPEND) | os.O_CREATE
	if flags == 0 {
		openFlags = os.O_RDWR | os.O_CREATE
	}
	truncating := ov.Quota() != nil && openFlags&os.O_TRUNC != 0
	oldSize := int64(0)
	unlock := func() {}
	if truncating {
		unlock = ov.ReplaceLock(viewPath)
		oldSize, _ = ov.Size(viewPath)
	}
	file, actualFlags, err := openOverlayFileWithWritebackUpgrade(ov, viewPath, openFlags, mode&0o7777)
	if truncating {
		if err == nil && oldSize > 0 {
			ov.RetireMutation(viewPath, oldSize, 0)
			ov.ReleaseBytes(oldSize)
		}
		unlock()
	}
	if err != nil {
		return inofs.Attr{}, nil, mapOSError(err)
	}
	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return inofs.Attr{}, nil, mapOSError(err)
	}
	ino := l.localNodes.resolve(plane, viewPath, info)
	acc := actualFlags & (os.O_RDONLY | os.O_WRONLY | os.O_RDWR)
	lf := &localFile{
		fs:       l,
		ino:      ino,
		plane:    plane,
		ov:       ov,
		file:     file,
		origPath: viewPath,
		writable: acc == os.O_WRONLY || acc == os.O_RDWR,
		readable: acc == os.O_RDONLY || acc == os.O_RDWR,
	}
	l.localNodes.attachOpenFile(ino, lf)
	l.noteDBOpen(viewPath)
	l.invalidateGitIgnoreForPath(viewPath, false)
	return l.attrFromLocalInfo(ino, info), lf, nil
}

func (l *LocalizeFS) Open(ctx context.Context, ino uint64, flags uint32) (inofs.File, error) {
	if IsLocalIno(ino) {
		return l.openLocal(ino, flags)
	}
	dbPath, isDB := l.lookupSQLiteCandidate(ino)
	isIgnore := l.isTrackedIgnoreFileIno(ino)
	if !isDB && !isIgnore {
		return l.BaseFS.Open(ctx, ino, flags)
	}
	if isDB {
		l.noteDBOpen(dbPath)
	}
	f, err := l.BaseFS.Open(ctx, ino, flags)
	if err != nil {
		if isDB {
			l.noteDBClose(dbPath)
		}
		return nil, err
	}
	if isIgnore && int(flags)&os.O_TRUNC != 0 {
		l.invalidateIfGitIgnoreIno(ino)
	}
	return &remoteTrackedFile{
		fs:       l,
		inner:    f,
		ino:      ino,
		dbPath:   dbPath,
		isIgnore: isIgnore,
	}, nil
}

func (l *LocalizeFS) openLocal(ino uint64, flags uint32) (inofs.File, error) {
	snap, ok := l.localNodes.snapshot(ino)
	if !ok {
		return nil, inofs.ErrNotFound
	}
	if snap.path == "" {
		return nil, inofs.ErrNotFound
	}
	ov := l.overlayForPlane(snap.plane)
	openFlags := int(flags) &^ (os.O_APPEND | os.O_CREATE | os.O_EXCL)
	truncating := ov.Quota() != nil && openFlags&os.O_TRUNC != 0
	oldSize := int64(0)
	unlock := func() {}
	if truncating {
		unlock = ov.ReplaceLock(snap.path)
		oldSize, _ = ov.Size(snap.path)
	}
	file, actualFlags, err := openOverlayFileWithWritebackUpgrade(ov, snap.path, openFlags, 0)
	if truncating {
		if err == nil && oldSize > 0 {
			ov.RetireMutation(snap.path, oldSize, 0)
			ov.ReleaseBytes(oldSize)
		}
		unlock()
	}
	if err != nil {
		return nil, mapOSError(err)
	}
	acc := actualFlags & (os.O_RDONLY | os.O_WRONLY | os.O_RDWR)
	lf := &localFile{
		fs:       l,
		ino:      ino,
		plane:    snap.plane,
		ov:       ov,
		file:     file,
		origPath: snap.path,
		writable: acc == os.O_WRONLY || acc == os.O_RDWR,
		readable: acc == os.O_RDONLY || acc == os.O_RDWR,
	}
	l.localNodes.attachOpenFile(ino, lf)
	l.noteDBOpen(snap.path)
	if openFlags&os.O_TRUNC != 0 {
		l.invalidateGitIgnoreForPath(snap.path, false)
	}
	return lf, nil
}

func (l *LocalizeFS) Mkdir(ctx context.Context, parent uint64, name string, mode uint32) (inofs.Attr, error) {
	if err := inofs.ValidateName(name); err != nil {
		return inofs.Attr{}, err
	}
	if !IsLocalIno(parent) && l.overlay == nil && l.transient == nil {
		attr, err := l.BaseFS.Mkdir(ctx, parent, name, mode)
		if err == nil {
			if p, ok := l.dirs.pathOf(parent); ok {
				l.dirs.record(attr.Ino, joinDir(p, name))
			}
		}
		return attr, err
	}

	parentLocal, _, parentPath, parentOK, err := l.resolveParentDir(parent)
	if err != nil {
		return inofs.Attr{}, err
	}
	if !parentLocal && !parentOK {
		return l.BaseFS.Mkdir(ctx, parent, name, mode)
	}

	viewPath := joinDir(parentPath, name)
	ov, plane := l.targetOverlayFor(ctx, parent, viewPath, true)
	if ov != nil {
		if err := ov.Mkdir(viewPath, mode&0o7777); err != nil {
			return inofs.Attr{}, mapOSError(err)
		}
		info, err := ov.Lstat(viewPath)
		if err != nil {
			return inofs.Attr{}, mapOSError(err)
		}
		ino := l.localNodes.resolve(plane, viewPath, info)
		if name == ".git" {
			l.invalidateGitIgnoreForPath(viewPath, true)
		}
		return l.attrFromLocalInfo(ino, info), nil
	}

	remoteParent := parent
	if parentLocal {
		resolved, ok := l.resolveRemoteDir(ctx, parentPath)
		if !ok {
			return inofs.Attr{}, inofs.ErrNotFound
		}
		remoteParent = resolved
	}
	attr, err := l.BaseFS.Mkdir(ctx, remoteParent, name, mode)
	if err == nil {
		l.dirs.record(attr.Ino, viewPath)
		if name == ".git" {
			l.invalidateGitIgnoreForPath(viewPath, true)
		}
	}
	return attr, err
}

func (l *LocalizeFS) Symlink(ctx context.Context, parent uint64, name, target string) (inofs.Attr, error) {
	if err := inofs.ValidateName(name); err != nil {
		return inofs.Attr{}, err
	}
	if target == "" {
		return inofs.Attr{}, inofs.ErrInvalid
	}
	if len(target) > inofs.MaxPathLen {
		return inofs.Attr{}, inofs.ErrNameTooLong
	}
	if !IsLocalIno(parent) && l.overlay == nil && l.transient == nil {
		return l.BaseFS.Symlink(ctx, parent, name, target)
	}

	parentLocal, _, parentPath, parentOK, err := l.resolveParentDir(parent)
	if err != nil {
		return inofs.Attr{}, err
	}
	if !parentLocal && !parentOK {
		return l.BaseFS.Symlink(ctx, parent, name, target)
	}

	viewPath := joinDir(parentPath, name)
	ov, plane := l.targetOverlayFor(ctx, parent, viewPath, false)
	if ov != nil {
		if err := ov.Symlink(target, viewPath); err != nil {
			return inofs.Attr{}, mapOSError(err)
		}
		info, err := ov.Lstat(viewPath)
		if err != nil {
			return inofs.Attr{}, mapOSError(err)
		}
		ino := l.localNodes.resolve(plane, viewPath, info)
		l.invalidateGitIgnoreForPath(viewPath, false)
		return l.attrFromLocalInfo(ino, info), nil
	}

	remoteParent := parent
	if parentLocal {
		resolved, ok := l.resolveRemoteDir(ctx, parentPath)
		if !ok {
			return inofs.Attr{}, inofs.ErrNotFound
		}
		remoteParent = resolved
	}
	attr, err := l.BaseFS.Symlink(ctx, remoteParent, name, target)
	if err == nil {
		l.invalidateGitIgnoreForPath(viewPath, false)
	}
	return attr, err
}

func (l *LocalizeFS) Link(ctx context.Context, ino, newParent uint64, newName string) (inofs.Attr, error) {
	if err := inofs.ValidateName(newName); err != nil {
		return inofs.Attr{}, err
	}
	srcLocal := IsLocalIno(ino)
	if !srcLocal && !IsLocalIno(newParent) && l.overlay == nil && l.transient == nil {
		return l.BaseFS.Link(ctx, ino, newParent, newName)
	}

	parentLocal, _, parentPath, parentOK, err := l.resolveParentDir(newParent)
	if err != nil {
		return inofs.Attr{}, err
	}
	if !srcLocal && !parentLocal && !parentOK {
		return l.BaseFS.Link(ctx, ino, newParent, newName)
	}

	dstPath := joinDir(parentPath, newName)
	dstOv, dstPlane := l.targetOverlayFor(ctx, newParent, dstPath, false)
	dstLocal := dstOv != nil
	if srcLocal != dstLocal {
		return inofs.Attr{}, inofs.ErrCrossDev
	}
	if !srcLocal {
		attr, lerr := l.BaseFS.Link(ctx, ino, newParent, newName)
		if lerr == nil {
			l.invalidateGitIgnoreForPath(dstPath, false)
		}
		return attr, lerr
	}

	snap, ok := l.localNodes.snapshot(ino)
	if !ok || snap.path == "" {
		return inofs.Attr{}, inofs.ErrNotFound
	}
	if snap.plane != dstPlane {
		return inofs.Attr{}, inofs.ErrCrossDev
	}
	unlock := func() {}
	if dstOv.Quota() != nil {
		unlock = dstOv.ReplaceLocks(snap.path, dstPath)
	}
	lerr := dstOv.Link(snap.path, dstPath)
	unlock()
	if lerr != nil {
		return inofs.Attr{}, mapOSError(lerr)
	}
	info, serr := dstOv.Lstat(dstPath)
	if serr != nil {
		return inofs.Attr{}, mapOSError(serr)
	}
	l.localNodes.addAlias(ino, dstPath, info)
	l.invalidateGitIgnoreForPath(dstPath, false)
	return l.attrFromLocalInfo(ino, info), nil
}

func (l *LocalizeFS) Unlink(ctx context.Context, parent uint64, name string) error {
	if err := inofs.ValidateName(name); err != nil {
		return err
	}
	if !IsLocalIno(parent) && l.overlay == nil && l.transient == nil {
		return l.BaseFS.Unlink(ctx, parent, name)
	}

	parentLocal, _, parentPath, parentOK, err := l.resolveParentDir(parent)
	if err != nil {
		return err
	}
	if !parentLocal && !parentOK {
		return l.BaseFS.Unlink(ctx, parent, name)
	}

	viewPath := joinDir(parentPath, name)
	ov, plane := l.targetOverlayFor(ctx, parent, viewPath, false)
	// Allow unlinking a residual -shm file from the transient plane even if
	// the DB handle was already closed.
	if ov == nil && l.transient != nil && name != "-shm" && strings.HasSuffix(name, "-shm") {
		if _, lerr := l.transient.Lstat(viewPath); lerr == nil {
			ov, plane = l.transient, planeTransient
		}
	}
	if ov != nil {
		unlock := func() {}
		if ov.Quota() != nil {
			unlock = ov.ReplaceLock(viewPath)
		}
		defer unlock()

		info, lerr := ov.Lstat(viewPath)
		if lerr != nil {
			return mapOSError(lerr)
		}
		if info.IsDir() {
			return inofs.ErrIsDir
		}
		if rerr := ov.Remove(viewPath); rerr != nil {
			return mapOSError(rerr)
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
		l.noteUnlinked(viewPath)
		l.localNodes.unlinkPath(plane, viewPath)
		if plane == planeTransient {
			l.pruneTransientParents(viewPath)
		}
		l.invalidateGitIgnoreForPath(viewPath, false)
		return nil
	}

	remoteParent := parent
	if parentLocal {
		resolved, ok := l.resolveRemoteDir(ctx, parentPath)
		if !ok {
			return inofs.ErrNotFound
		}
		remoteParent = resolved
	}
	if err := l.BaseFS.Unlink(ctx, remoteParent, name); err != nil {
		return err
	}
	l.forgetSQLiteCandidatePath(viewPath)
	l.invalidateGitIgnoreForPath(viewPath, false)
	return nil
}

func (l *LocalizeFS) Rmdir(ctx context.Context, parent uint64, name string) error {
	if err := inofs.ValidateName(name); err != nil {
		return err
	}
	if !IsLocalIno(parent) && l.overlay == nil && l.transient == nil {
		err := l.BaseFS.Rmdir(ctx, parent, name)
		if err == nil {
			if p, ok := l.dirs.pathOf(parent); ok {
				l.dirs.removePrefix(joinDir(p, name))
			}
		}
		return err
	}

	parentLocal, _, parentPath, parentOK, err := l.resolveParentDir(parent)
	if err != nil {
		return err
	}
	if !parentLocal && !parentOK {
		return l.BaseFS.Rmdir(ctx, parent, name)
	}

	viewPath := joinDir(parentPath, name)
	ov, plane := l.targetOverlayFor(ctx, parent, viewPath, true)
	if ov != nil {
		info, lerr := ov.Lstat(viewPath)
		if lerr != nil {
			return mapOSError(lerr)
		}
		if !info.IsDir() {
			return inofs.ErrNotDir
		}
		if rerr := ov.Remove(viewPath); rerr != nil {
			return mapOSError(rerr)
		}
		l.localNodes.unlinkPath(plane, viewPath)
		if name == ".git" {
			l.invalidateGitIgnoreForPath(viewPath, true)
		}
		return nil
	}

	// Refuse removing a remote directory whose backing still holds real local
	// entries; prune empty remote-classified scaffolding first.
	if err := l.pruneBackingDirs(ctx, viewPath); err != nil {
		return err
	}
	remoteParent := parent
	if parentLocal {
		resolved, ok := l.resolveRemoteDir(ctx, parentPath)
		if !ok {
			return inofs.ErrNotFound
		}
		remoteParent = resolved
	}
	if err := l.BaseFS.Rmdir(ctx, remoteParent, name); err != nil {
		return err
	}
	if l.overlay != nil {
		_ = l.overlay.Remove(viewPath)
	}
	l.dirs.removePrefix(viewPath)
	l.forgetSQLiteCandidatePath(viewPath)
	l.invalidateGitIgnoreForPath(viewPath, true)
	return nil
}

func (l *LocalizeFS) ReadAt(ctx context.Context, ino uint64, off int64, dst []byte) (int, error) {
	if !IsLocalIno(ino) {
		return l.BaseFS.ReadAt(ctx, ino, off, dst)
	}
	if off < 0 {
		return 0, inofs.ErrInvalid
	}
	if len(dst) == 0 {
		return 0, nil
	}
	snap, ok := l.localNodes.snapshot(ino)
	if !ok {
		return 0, inofs.ErrNotFound
	}
	if snap.openReadable != nil {
		return snap.openReadable.ReadAt(ctx, off, dst)
	}
	if snap.path == "" {
		return 0, inofs.ErrNotFound
	}
	ov := l.overlayForPlane(snap.plane)
	f, err := ov.OpenFile(snap.path, os.O_RDONLY, 0)
	if err != nil {
		return 0, mapOSError(err)
	}
	n, rerr := f.ReadAt(dst, off)
	_ = f.Close()
	if errors.Is(rerr, io.EOF) {
		return n, nil
	}
	if rerr != nil {
		return n, mapOSError(rerr)
	}
	return n, nil
}

func (l *LocalizeFS) WriteAt(ctx context.Context, ino uint64, off int64, data []byte) (int, error) {
	if !IsLocalIno(ino) {
		n, err := l.BaseFS.WriteAt(ctx, ino, off, data)
		if err == nil {
			l.invalidateIfGitIgnoreIno(ino)
		}
		return n, err
	}
	if off < 0 {
		return 0, inofs.ErrInvalid
	}
	if len(data) == 0 {
		return 0, nil
	}
	snap, ok := l.localNodes.snapshot(ino)
	if !ok {
		return 0, inofs.ErrNotFound
	}
	if snap.openWritable != nil {
		return snap.openWritable.WriteAt(ctx, off, data)
	}
	if snap.path == "" {
		return 0, inofs.ErrNotFound
	}
	ov := l.overlayForPlane(snap.plane)
	f, err := ov.OpenFile(snap.path, os.O_WRONLY, 0)
	if err != nil {
		return 0, mapOSError(err)
	}
	defer func() { _ = f.Close() }()

	end := off + int64(len(data))
	res, aerr := ov.AdmitFileWrite(f, snap.path, end, int64(len(data)))
	if aerr != nil {
		return 0, mapOSError(aerr)
	}
	n, werr := f.WriteAt(data, off)
	ov.SettleWrite(res)
	if werr != nil {
		return n, mapOSError(werr)
	}
	l.invalidateGitIgnoreForPath(snap.path, false)
	return n, nil
}

func (l *LocalizeFS) Fsync(ctx context.Context, ino uint64, dataSync bool) error {
	if !IsLocalIno(ino) {
		return l.BaseFS.Fsync(ctx, ino, dataSync)
	}
	snap, ok := l.localNodes.snapshot(ino)
	if !ok {
		return inofs.ErrNotFound
	}
	if snap.openAny != nil {
		return snap.openAny.Fsync(ctx, dataSync)
	}
	if snap.path == "" {
		return inofs.ErrNotFound
	}
	return mapOSError(l.overlayForPlane(snap.plane).SyncDir(snap.path))
}

func (l *LocalizeFS) FsyncDir(ctx context.Context, ino uint64) error {
	if !IsLocalIno(ino) {
		return l.BaseFS.FsyncDir(ctx, ino)
	}
	snap, ok := l.localNodes.snapshot(ino)
	if !ok || snap.path == "" {
		return inofs.ErrNotFound
	}
	ov := l.overlayForPlane(snap.plane)
	info, err := ov.Lstat(snap.path)
	if err != nil {
		return mapOSError(err)
	}
	if !info.IsDir() {
		return inofs.ErrNotDir
	}
	return mapOSError(ov.SyncDir(snap.path))
}

func (l *LocalizeFS) Flush(ctx context.Context, ino uint64) error {
	if !IsLocalIno(ino) {
		return l.BaseFS.Flush(ctx, ino)
	}
	if _, ok := l.localNodes.snapshot(ino); !ok {
		return inofs.ErrNotFound
	}
	return nil
}

/* Lifecycle and ViewSwitch / Reexec Gates */

func (l *LocalizeFS) Start(ctx context.Context) error {
	return l.BaseFS.Start(ctx)
}

func (l *LocalizeFS) Drain(ctx context.Context) error {
	return l.BaseFS.Drain(ctx)
}

func (l *LocalizeFS) Stop(ctx context.Context) error {
	l.unsubMu.Lock()
	unsub := l.unsub
	l.unsub = nil
	l.unsubMu.Unlock()
	if unsub != nil {
		unsub()
	}
	l.localNodes.closeAllOpenFiles()
	l.clearTransientRoot()
	return l.BaseFS.Stop(ctx)
}

// ReexecRefusal reports overlay state a process re-exec would strand. An
// enabled persistent overlay refuses re-exec; otherwise ViewSwitchRefusal is
// consulted for open handles and transient entries.
func (l *LocalizeFS) ReexecRefusal() (string, int) {
	if l.overlay != nil {
		return "user/profile local overlay is enabled", 1
	}
	return l.ViewSwitchRefusal()
}

// ViewSwitchRefusal permits ordinary disk-backed persistent overlay files to
// remain across a view switch, refusing only when open handles or transient
// sidecar state would be stranded.
func (l *LocalizeFS) ViewSwitchRefusal() (string, int) {
	openLocal := l.localNodes.openHandleCount()
	l.openDBMu.Lock()
	openDB := len(l.openDBs)
	l.openDBMu.Unlock()
	if openLocal > 0 {
		return "local overlay has open handles", openLocal
	}
	if openDB > 0 {
		return "local overlay has open handles", openDB
	}
	if n := l.transientEntryCount(); n != 0 {
		if n < 0 {
			return "transient local overlay root cannot be read", 1
		}
		return "transient local overlay has entries", n
	}
	return "", 0
}

/* Optional Interface Implementations */

func (l *LocalizeFS) Mknod(ctx context.Context, parent uint64, name string, mode uint32, rdev uint32) (inofs.Attr, error) {
	if err := inofs.ValidateName(name); err != nil {
		return inofs.Attr{}, err
	}
	parentLocal, _, parentPath, parentOK, err := l.resolveParentDir(parent)
	if err != nil {
		return inofs.Attr{}, err
	}
	if !parentLocal && !parentOK {
		return l.forwardMknod(ctx, parent, name, mode, rdev)
	}
	viewPath := joinDir(parentPath, name)
	ov, plane := l.targetOverlayFor(ctx, parent, viewPath, false)
	if ov == nil {
		remoteParent := parent
		if parentLocal {
			resolved, ok := l.resolveRemoteDir(ctx, parentPath)
			if !ok {
				return inofs.Attr{}, inofs.ErrNotFound
			}
			remoteParent = resolved
		}
		return l.forwardMknod(ctx, remoteParent, name, mode, rdev)
	}

	kind := inofs.KindFromMode(mode)
	if kind == inofs.KindRegular {
		attr, f, cerr := l.createLocal(ov, plane, viewPath, mode&0o7777, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if cerr != nil {
			return inofs.Attr{}, cerr
		}
		_ = f.Release(ctx)
		return attr, nil
	}
	if err := ov.Mknod(viewPath, kind, mode, rdev); err != nil {
		return inofs.Attr{}, mapOSError(err)
	}
	info, err := ov.Lstat(viewPath)
	if err != nil {
		return inofs.Attr{}, mapOSError(err)
	}
	ino := l.localNodes.resolve(plane, viewPath, info)
	return l.attrFromLocalInfo(ino, info), nil
}

func (l *LocalizeFS) forwardMknod(ctx context.Context, parent uint64, name string, mode uint32, rdev uint32) (inofs.Attr, error) {
	if l.Inner == nil {
		return inofs.Attr{}, inofs.ErrNoSys
	}
	if sp, ok := inofs.As[inofs.SpecialFS](l.Inner); ok {
		return sp.Mknod(ctx, parent, name, mode, rdev)
	}
	if inofs.KindFromMode(mode) == inofs.KindRegular {
		attr, f, err := l.Inner.Create(ctx, parent, name, mode&0o7777, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if err != nil {
			return inofs.Attr{}, err
		}
		_ = f.Release(ctx)
		return attr, nil
	}
	return inofs.Attr{}, inofs.ErrNoSys
}

func (l *LocalizeFS) Access(ctx context.Context, ino uint64, mask uint32) error {
	if !IsLocalIno(ino) {
		return inofs.ForwardAccess(ctx, l.Inner, ino, mask)
	}
	attr, err := l.GetAttr(ctx, ino)
	if err != nil {
		return err
	}
	caller, ok := inofs.CallerFrom(ctx)
	if !ok {
		return nil
	}
	m := mask & (inofs.AccessR | inofs.AccessW | inofs.AccessX)
	if m == 0 {
		return nil
	}
	if caller.UID == 0 {
		if m&inofs.AccessX == 0 || attr.Kind == inofs.KindDir || attr.Mode&0o111 != 0 {
			return nil
		}
		return inofs.ErrAccess
	}
	uid, gid := attr.UID, attr.GID
	if !attr.HasOwner && uid == 0 && gid == 0 {
		if l.cfg.DefaultUID != nil {
			uid = *l.cfg.DefaultUID
		}
		if l.cfg.DefaultGID != nil {
			gid = *l.cfg.DefaultGID
		}
	}
	shift := uint32(0)
	switch {
	case caller.UID == uid:
		shift = 6
	case caller.GID == gid:
		shift = 3
	}
	if ((attr.Mode >> shift) & m) != m {
		return inofs.ErrAccess
	}
	return nil
}

func (l *LocalizeFS) Fallocate(ctx context.Context, ino uint64, off, length int64, mode uint32) error {
	if !IsLocalIno(ino) {
		if l.Inner == nil {
			return inofs.ErrNoSys
		}
		return inofs.ForwardFallocate(ctx, l.Inner, ino, off, length, mode)
	}
	if off < 0 || length < 0 {
		return inofs.ErrInvalid
	}
	if mode&^(inofs.FallocKeepSize|inofs.FallocPunchHole|inofs.FallocZeroRange) != 0 {
		return inofs.ErrNotSup
	}
	if mode&inofs.FallocPunchHole != 0 && mode&inofs.FallocZeroRange != 0 {
		return inofs.ErrNotSup
	}
	if mode&inofs.FallocPunchHole != 0 && mode&inofs.FallocKeepSize == 0 {
		return inofs.ErrInvalid
	}
	snap, ok := l.localNodes.snapshot(ino)
	if !ok {
		return inofs.ErrNotFound
	}
	ov := l.overlayForPlane(snap.plane)

	var (
		f        *os.File
		closeF   bool
		openPath string
	)
	if snap.openWritable != nil {
		f = snap.openWritable.file
		openPath = snap.path
	} else if snap.path != "" {
		var err error
		f, err = ov.OpenFile(snap.path, os.O_RDWR, 0)
		if err != nil {
			return mapOSError(err)
		}
		closeF = true
		openPath = snap.path
	} else {
		return inofs.ErrNotFound
	}
	if closeF {
		defer func() { _ = f.Close() }()
	}

	if length == 0 {
		info, err := f.Stat()
		if err != nil {
			return mapOSError(err)
		}
		if info.IsDir() {
			return inofs.ErrIsDir
		}
		return nil
	}

	// Enforce byte quota and free-space floor when fallocate may grow the file.
	if mode&inofs.FallocPunchHole == 0 && mode&inofs.FallocKeepSize == 0 {
		end := off + length
		res, err := ov.AdmitFileWrite(f, openPath, end, length)
		if err != nil {
			return mapOSError(err)
		}
		ferr := fallocateLocal(f, off, length, mode)
		ov.SettleWrite(res)
		return ferr
	}
	return fallocateLocal(f, off, length, mode)
}

func (l *LocalizeFS) ReadDirPage(ctx context.Context, ino uint64, cursor string, limit int) (inofs.DirPage, error) {
	if !IsLocalIno(ino) && l.Inner != nil {
		if ds, ok := l.Inner.(inofs.DirStreamFS); ok {
			dirPath, hasPath := l.dirs.pathOf(ino)
			hasLocalChildren := false
			if hasPath {
				if l.overlay != nil {
					if ents, err := l.overlay.ReadDir(dirPath); err == nil && len(ents) > 0 {
						hasLocalChildren = true
					}
				}
				if !hasLocalChildren && l.transient != nil {
					if ents, err := l.transient.ReadDir(dirPath); err == nil && len(ents) > 0 {
						hasLocalChildren = true
					}
				}
			}
			if !hasLocalChildren {
				page, err := ds.ReadDirPage(ctx, ino, cursor, limit)
				if err != nil {
					return inofs.DirPage{}, err
				}
				if hasPath {
					for _, e := range page.Entries {
						if e.Kind == inofs.KindDir {
							l.dirs.record(e.Ino, joinDir(dirPath, e.Name))
						}
					}
				}
				return page, nil
			}
		}
	}
	entries, err := l.ReadDir(ctx, ino)
	if err != nil {
		return inofs.DirPage{}, err
	}
	return inofs.PaginateDirEntries(entries, cursor, limit)
}

func (l *LocalizeFS) Lseek(ctx context.Context, ino uint64, offset int64, whence int) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if offset < 0 || (whence != inofs.SeekData && whence != inofs.SeekHole) {
		return 0, inofs.ErrInvalid
	}
	if !IsLocalIno(ino) {
		if l.Inner == nil {
			return 0, inofs.ErrNoSys
		}
		return inofs.ForwardLseek(ctx, l.Inner, ino, offset, whence)
	}
	snap, ok := l.localNodes.snapshot(ino)
	if !ok {
		return 0, inofs.ErrNotFound
	}
	ov := l.overlayForPlane(snap.plane)
	if snap.path != "" {
		f, err := ov.OpenFile(snap.path, os.O_RDONLY, 0)
		if err == nil {
			defer func() { _ = f.Close() }()
			return lseekLocal(f, offset, whence)
		}
		if (!errors.Is(err, os.ErrNotExist) && !isPermOrAccessErr(err)) || snap.openAny == nil {
			return 0, mapOSError(err)
		}
	}
	if snap.openAny != nil {
		return snap.openAny.lseek(offset, whence)
	}
	return 0, inofs.ErrNotFound
}

// plainFilesystem exposes only the core inofs.Filesystem methods so
// inofs.ForwardCopyFileRange falls back to chunked ReadAt/WriteAt through l
// without recursing back into LocalizeFS.CopyFileRange.
type plainFilesystem struct {
	inofs.Filesystem
}

func (l *LocalizeFS) CopyFileRange(ctx context.Context, srcIno uint64, srcOff int64, dstIno uint64, dstOff int64, length int64) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if srcOff < 0 || dstOff < 0 || length < 0 {
		return 0, inofs.ErrInvalid
	}
	if length == 0 {
		return 0, nil
	}
	if !IsLocalIno(srcIno) && !IsLocalIno(dstIno) {
		if l.Inner == nil {
			return 0, inofs.ErrNoSys
		}
		n, err := inofs.ForwardCopyFileRange(ctx, l.Inner, srcIno, srcOff, dstIno, dstOff, length)
		if n > 0 {
			l.invalidateIfGitIgnoreIno(dstIno)
		}
		return n, err
	}

	srcAttr, err := l.GetAttr(ctx, srcIno)
	if err != nil {
		return 0, err
	}
	if srcAttr.Kind == inofs.KindDir {
		return 0, inofs.ErrIsDir
	}
	dstAttr, err := l.GetAttr(ctx, dstIno)
	if err != nil {
		return 0, err
	}
	if dstAttr.Kind == inofs.KindDir {
		return 0, inofs.ErrIsDir
	}
	if srcOff >= srcAttr.Size {
		return 0, nil
	}
	wantLen := length
	if avail := srcAttr.Size - srcOff; wantLen > avail {
		wantLen = avail
	}
	if srcIno == dstIno && srcOff < dstOff && srcOff+wantLen > dstOff {
		return l.copyFileRangeBackward(ctx, srcIno, srcOff, dstOff, wantLen)
	}
	return inofs.ForwardCopyFileRange(ctx, plainFilesystem{l}, srcIno, srcOff, dstIno, dstOff, wantLen)
}

func (l *LocalizeFS) copyFileRangeBackward(ctx context.Context, ino uint64, srcOff, dstOff, length int64) (int64, error) {
	const copyBufSize = 256 * 1024
	bufSize := copyBufSize
	if length < int64(bufSize) {
		bufSize = int(length)
	}
	buf := make([]byte, bufSize)
	var copied int64
	for rem := length; rem > 0; {
		step := int64(len(buf))
		if rem < step {
			step = rem
		}
		pos := rem - step
		n, rerr := l.ReadAt(ctx, ino, srcOff+pos, buf[:step])
		if rerr != nil {
			return copied, rerr
		}
		if n == 0 {
			break
		}
		wn, werr := l.WriteAt(ctx, ino, dstOff+pos, buf[:n])
		copied += int64(wn)
		if werr != nil {
			return copied, werr
		}
		rem -= step
	}
	return copied, nil
}

func (l *LocalizeFS) BatchCreate(ctx context.Context, items []inofs.BatchCreateItem) ([]inofs.BatchCreateResult, error) {
	if l.Inner == nil {
		return nil, inofs.ErrNoSys
	}
	if len(items) == 0 {
		return nil, nil
	}
	hasLocal := false
	if l.overlay != nil || l.transient != nil {
		for _, item := range items {
			if IsLocalIno(item.ParentIno) {
				hasLocal = true
				break
			}
			if parentPath, ok := l.dirs.pathOf(item.ParentIno); ok {
				vp := joinDir(parentPath, item.Name)
				if l.transientFor(vp, item.Kind == inofs.KindDir) != nil || l.mightClassifyLocal(ctx, vp) {
					hasLocal = true
					break
				}
			}
		}
	}
	if !hasLocal {
		results, err := inofs.ForwardBatchCreate(ctx, l.Inner, items)
		for i, item := range items {
			if err != nil || i >= len(results) || results[i].Err != nil {
				continue
			}
			if parentPath, ok := l.dirs.pathOf(item.ParentIno); ok {
				vp := joinDir(parentPath, item.Name)
				if item.Kind == inofs.KindDir {
					l.dirs.record(results[i].Attr.Ino, vp)
				}
				l.invalidateGitIgnoreForPath(vp, item.Kind == inofs.KindDir)
			}
		}
		return results, err
	}

	results := make([]inofs.BatchCreateResult, len(items))
	var remoteItems []inofs.BatchCreateItem
	var remoteIdx []int
	for i, item := range items {
		isLocal := IsLocalIno(item.ParentIno)
		if !isLocal {
			if parentPath, ok := l.dirs.pathOf(item.ParentIno); ok {
				vp := joinDir(parentPath, item.Name)
				ov, _ := l.overlayFor(ctx, vp, item.Kind == inofs.KindDir)
				isLocal = ov != nil
			}
		}
		if isLocal {
			results[i] = l.createSingleBatchItem(ctx, item)
		} else {
			remoteItems = append(remoteItems, item)
			remoteIdx = append(remoteIdx, i)
		}
	}
	if len(remoteItems) > 0 {
		remRes, err := inofs.ForwardBatchCreate(ctx, l.Inner, remoteItems)
		if err != nil {
			return results, err
		}
		for j, r := range remRes {
			idx := remoteIdx[j]
			results[idx] = r
			if r.Err == nil {
				item := remoteItems[j]
				if parentPath, ok := l.dirs.pathOf(item.ParentIno); ok {
					vp := joinDir(parentPath, item.Name)
					if item.Kind == inofs.KindDir {
						l.dirs.record(r.Attr.Ino, vp)
					}
					l.invalidateGitIgnoreForPath(vp, item.Kind == inofs.KindDir)
				}
			}
		}
	}
	return results, nil
}

func (l *LocalizeFS) createSingleBatchItem(ctx context.Context, item inofs.BatchCreateItem) inofs.BatchCreateResult {
	switch item.Kind {
	case inofs.KindDir:
		attr, err := l.Mkdir(ctx, item.ParentIno, item.Name, item.Mode)
		return inofs.BatchCreateResult{Attr: attr, Err: err}
	case inofs.KindSymlink:
		attr, err := l.Symlink(ctx, item.ParentIno, item.Name, item.Target)
		return inofs.BatchCreateResult{Attr: attr, Err: err}
	default:
		flags := uint32(os.O_RDWR | os.O_CREATE)
		if item.Exclusive {
			flags |= uint32(os.O_EXCL)
		}
		attr, f, err := l.Create(ctx, item.ParentIno, item.Name, item.Mode, flags)
		if err != nil {
			return inofs.BatchCreateResult{Err: err}
		}
		if len(item.Data) > 0 {
			if _, werr := f.WriteAt(ctx, 0, item.Data); werr != nil {
				_ = f.Release(ctx)
				return inofs.BatchCreateResult{Err: werr}
			}
		}
		_ = f.Release(ctx)
		if item.Mtime != nil {
			if updated, serr := l.SetAttr(ctx, attr.Ino, inofs.SetAttrRequest{Mtime: item.Mtime}); serr == nil {
				attr = updated
			}
		} else if len(item.Data) > 0 {
			if updated, gerr := l.GetAttr(ctx, attr.Ino); gerr == nil {
				attr = updated
			}
		}
		return inofs.BatchCreateResult{Attr: attr}
	}
}

func (l *LocalizeFS) WriteSegments(ctx context.Context, ino uint64, segments []inofs.WriteSegment, expectedSize *int64) (inofs.Attr, error) {
	if !IsLocalIno(ino) {
		if l.Inner == nil {
			return inofs.Attr{}, inofs.ErrNoSys
		}
		attr, err := inofs.ForwardWriteSegments(ctx, l.Inner, ino, segments, expectedSize)
		if err == nil {
			l.invalidateIfGitIgnoreIno(ino)
		}
		return attr, err
	}
	for _, seg := range segments {
		if len(seg.Data) == 0 {
			continue
		}
		if _, err := l.WriteAt(ctx, ino, seg.Offset, seg.Data); err != nil {
			return inofs.Attr{}, err
		}
	}
	if expectedSize != nil {
		return l.SetAttr(ctx, ino, inofs.SetAttrRequest{Size: expectedSize})
	}
	return l.GetAttr(ctx, ino)
}

func (l *LocalizeFS) BatchRead(ctx context.Context, inos []uint64) (map[uint64][]byte, error) {
	if len(inos) == 0 {
		return map[uint64][]byte{}, nil
	}
	var remoteInos, localInos []uint64
	for _, ino := range inos {
		if IsLocalIno(ino) {
			localInos = append(localInos, ino)
		} else {
			remoteInos = append(remoteInos, ino)
		}
	}
	if len(localInos) == 0 && l.Inner != nil {
		if br, ok := inofs.As[inofs.BatchReader](l.Inner); ok {
			return br.BatchRead(ctx, remoteInos)
		}
	}
	out := make(map[uint64][]byte, len(inos))
	if len(remoteInos) > 0 && l.Inner != nil {
		if br, ok := inofs.As[inofs.BatchReader](l.Inner); ok {
			rem, err := br.BatchRead(ctx, remoteInos)
			if err != nil {
				return nil, err
			}
			for k, v := range rem {
				out[k] = v
			}
		} else {
			for _, ino := range remoteInos {
				data, err := readWholeInode(ctx, l.Inner, ino)
				if err != nil {
					if errors.Is(err, inofs.ErrNotFound) || errors.Is(err, inofs.ErrIsDir) {
						continue
					}
					return nil, err
				}
				out[ino] = data
			}
		}
	}
	for _, ino := range localInos {
		data, err := readWholeInode(ctx, l, ino)
		if err != nil {
			if errors.Is(err, inofs.ErrNotFound) || errors.Is(err, inofs.ErrIsDir) {
				continue
			}
			return nil, err
		}
		out[ino] = data
	}
	return out, nil
}

func readWholeInode(ctx context.Context, fs inofs.Filesystem, ino uint64) ([]byte, error) {
	attr, err := fs.GetAttr(ctx, ino)
	if err != nil {
		return nil, err
	}
	if attr.Kind == inofs.KindDir {
		return nil, inofs.ErrIsDir
	}
	if attr.Size <= 0 {
		return nil, nil
	}
	buf := make([]byte, attr.Size)
	var off int64
	for off < attr.Size {
		n, rerr := fs.ReadAt(ctx, ino, off, buf[off:])
		if n > 0 {
			off += int64(n)
		}
		if rerr != nil {
			return nil, rerr
		}
		if n == 0 {
			break
		}
	}
	return buf[:off], nil
}

/* Open File Handles */

// localFile is an *os.File-backed inofs.File for local overlay and transient
// files, preserving native kernel deleted-open semantics when unlinked while
// open.
type localFile struct {
	fs       *LocalizeFS
	ino      uint64
	plane    localPlane
	ov       *overlay
	mu       sync.RWMutex
	file     *os.File
	origPath string
	writable bool
	readable bool
	released atomic.Bool
}

var (
	_ inofs.File              = (*localFile)(nil)
	_ inofs.BackingFDProvider = (*localFile)(nil)
)

func (f *localFile) Ino() uint64 { return f.ino }

// BackingFD implements inofs.BackingFDProvider so FUSE adapters can serve
// reads via zero-copy splice directly from the open host file descriptor.
func (f *localFile) BackingFD() (uintptr, bool) {
	if f == nil || !f.readable {
		return 0, false
	}
	f.mu.RLock()
	defer f.mu.RUnlock()
	if f.released.Load() || f.file == nil {
		return 0, false
	}
	fd := f.file.Fd()
	if fd == ^uintptr(0) {
		return 0, false
	}
	return fd, true
}

func (f *localFile) lseek(offset int64, whence int) (int64, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if f.released.Load() || f.file == nil {
		return 0, inofs.ErrNotFound
	}
	return lseekLocal(f.file, offset, whence)
}

func (f *localFile) ReadAt(ctx context.Context, off int64, dst []byte) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if off < 0 {
		return 0, inofs.ErrInvalid
	}
	if len(dst) == 0 {
		return 0, nil
	}
	n, err := f.file.ReadAt(dst, off)
	if errors.Is(err, io.EOF) {
		return n, nil
	}
	if err != nil {
		return n, mapOSError(err)
	}
	return n, nil
}

func (f *localFile) WriteAt(ctx context.Context, off int64, data []byte) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if !f.writable {
		return 0, inofs.ErrAccess
	}
	if off < 0 {
		return 0, inofs.ErrInvalid
	}
	if len(data) == 0 {
		return 0, nil
	}
	curPath := f.fs.localNodes.firstPath(f.ino)
	if curPath == "" {
		curPath = f.origPath
	}
	end := off + int64(len(data))
	res, err := f.ov.AdmitFileWrite(f.file, curPath, end, int64(len(data)))
	if err != nil {
		return 0, mapOSError(err)
	}
	n, werr := f.file.WriteAt(data, off)
	f.ov.SettleWrite(res)
	if werr != nil {
		return n, mapOSError(werr)
	}
	f.fs.invalidateGitIgnoreForPath(curPath, false)
	return n, nil
}

func (f *localFile) Flush(context.Context) error {
	return nil
}

func (f *localFile) Fsync(ctx context.Context, _ bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return mapOSError(f.file.Sync())
}

func (f *localFile) Release(context.Context) error {
	return f.closeUnderlying()
}

func (f *localFile) closeUnderlying() error {
	f.mu.Lock()
	if f.released.Swap(true) {
		f.mu.Unlock()
		return nil
	}
	err := f.file.Close()
	f.mu.Unlock()
	f.fs.localNodes.detachOpenFile(f.ino, f)
	f.fs.noteDBClose(f.origPath)
	return mapOSError(err)
}

// remoteTrackedFile decorates a remote inofs.File ONLY for SQLite database
// candidates (tracking openDBs for transient -shm routing) or .gitignore files
// (invalidating cached ignore rules on write). Ordinary remote files return
// the inner handle unwrapped.
type remoteTrackedFile struct {
	fs       *LocalizeFS
	inner    inofs.File
	ino      uint64
	dbPath   string
	isIgnore bool
	released atomic.Bool
}

var (
	_ inofs.File              = (*remoteTrackedFile)(nil)
	_ inofs.BackingFDProvider = (*remoteTrackedFile)(nil)
)

func (f *remoteTrackedFile) Ino() uint64 { return f.ino }

func (f *remoteTrackedFile) BackingFD() (uintptr, bool) {
	if f == nil || f.released.Load() || f.inner == nil {
		return 0, false
	}
	if fdp, ok := f.inner.(inofs.BackingFDProvider); ok {
		return fdp.BackingFD()
	}
	return 0, false
}

func (f *remoteTrackedFile) ReadAt(ctx context.Context, off int64, dst []byte) (int, error) {
	return f.inner.ReadAt(ctx, off, dst)
}

func (f *remoteTrackedFile) WriteAt(ctx context.Context, off int64, data []byte) (int, error) {
	n, err := f.inner.WriteAt(ctx, off, data)
	if err == nil && f.isIgnore {
		f.fs.invalidateIfGitIgnoreIno(f.ino)
	}
	return n, err
}

func (f *remoteTrackedFile) Flush(ctx context.Context) error {
	return f.inner.Flush(ctx)
}

func (f *remoteTrackedFile) Fsync(ctx context.Context, dataSync bool) error {
	return f.inner.Fsync(ctx, dataSync)
}

func (f *remoteTrackedFile) Release(ctx context.Context) error {
	if f.released.Swap(true) {
		return nil
	}
	err := f.inner.Release(ctx)
	if f.dbPath != "" {
		f.fs.noteDBClose(f.dbPath)
	}
	return err
}
