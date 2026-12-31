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
	"math"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"go.uber.org/zap"

	"github.com/mem9-ai/drive9/pkg/inofs"
	"github.com/mem9-ai/drive9/pkg/logger"
	"github.com/mem9-ai/drive9/pkg/pathutil"
)

/* FS Layer */

// FS wraps an inner inofs.Filesystem with a bit-partitioned host-disk
// local overlay ([inofs.LocalInoBase, inofs.LocalInoEnd)), disk quota
// enforcement, a transient SQLite -shm sidecar plane, and hybrid directory
// merging.
type FS struct {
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

	lockOwnersMu    sync.Mutex
	localLockOwners map[uint64]map[uint64]struct{}

	unsubMu sync.Mutex
	unsub   func()
}

var (
	_ inofs.Filesystem       = (*FS)(nil)
	_ inofs.XattrFS          = (*FS)(nil)
	_ inofs.SpecialFS        = (*FS)(nil)
	_ inofs.LockFS           = (*FS)(nil)
	_ inofs.FallocateFS      = (*FS)(nil)
	_ inofs.AccessFS         = (*FS)(nil)
	_ inofs.LseekFS          = (*FS)(nil)
	_ inofs.CopyRangeFS      = (*FS)(nil)
	_ inofs.DirStreamFS      = (*FS)(nil)
	_ inofs.DirHandleTracker = (*FS)(nil)
)

// New constructs a localize FS wrapping inner with cfg. The persistent overlay
// directory (<LocalRoot>/overlay) is created and its quota initialized when
// LocalRoot is set and either pattern rules or DeclarativeLocal are active.
func New(inner inofs.Filesystem, cfg Config) (*FS, error) {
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

	l := &FS{
		BaseFS:           inofs.BaseFS{Inner: inner},
		cfg:              cfg,
		log:              log,
		policy:           policy,
		overlay:          ov,
		transient:        tr,
		dirs:             newDirCache(),
		openDBs:          make(map[string]int),
		unlinked:         make(map[string]bool),
		sqliteCandidates: make(map[uint64]string),
		repoRoots:        make(map[string]string),
		ignoreFiles:      make(map[string]cachedIgnoreFile),
		ignoreSets:       make(map[string]*ignoreRuleset),
		ignoreFileInos:   make(map[uint64]string),
		localLockOwners:  make(map[uint64]map[uint64]struct{}),
	}
	l.localNodes = newLocalTable(l.releaseLocalLocks)

	if inner != nil {
		if evSource, ok := inofs.As[inofs.EventSource](inner); ok {
			l.unsub = evSource.Subscribe(l.onInnerEvent)
		}
	}
	return l, nil
}

// OverlayRoot returns the persistent host-disk overlay directory path
// (<LocalRoot>/overlay), or empty string if LocalRoot was blank.
func (l *FS) OverlayRoot() string {
	return l.overlay.Root()
}

// TransientOverlayRoot returns the transient sidecar backing directory path,
// or empty string if the transient plane is disabled.
func (l *FS) TransientOverlayRoot() string {
	return l.transient.Root()
}

// OverlayQuotaUsed reports the bytes currently accounted to the persistent
// overlay quota (0 when quota is disabled).
func (l *FS) OverlayQuotaUsed() int64 {
	return l.overlay.Quota().Used()
}

// OverlayQuotaRefusals reports how many local writes were refused by quota.
func (l *FS) OverlayQuotaRefusals() int64 {
	return l.overlay.Quota().Refusals()
}

/* Routing Helpers */

func (l *FS) overlayForPlane(plane localPlane) *overlay {
	if plane == planeTransient {
		return l.transient
	}
	return l.overlay
}

func (l *FS) mightClassifyLocal(ctx context.Context, viewPath string) bool {
	if l.overlay == nil || reservedViewPath(viewPath) {
		return false
	}
	if l.policy.MightMatchLocal(viewPath) {
		return true
	}
	return l.cfg.DeclarativeLocal != nil && l.cfg.DeclarativeLocal(ctx, viewPath)
}

func (l *FS) classifiesLocal(ctx context.Context, viewPath string, dirHint bool) bool {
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

func (l *FS) overlayFor(ctx context.Context, viewPath string, dirHint bool) (*overlay, localPlane) {
	if tr := l.transientFor(viewPath, dirHint); tr != nil {
		return tr, planeTransient
	}
	if l.classifiesLocal(ctx, viewPath, dirHint) {
		return l.overlay, planeOverlay
	}
	return nil, planeRemote
}

func (l *FS) targetOverlayFor(ctx context.Context, parent uint64, viewPath string, dirHint bool) (*overlay, localPlane) {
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

func (l *FS) attrFromLocalInfo(ino uint64, info iofs.FileInfo) inofs.Attr {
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

func (l *FS) Lookup(ctx context.Context, parent uint64, name string) (inofs.Attr, error) {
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

func (l *FS) lookupInLocalDir(ctx context.Context, parent uint64, name string) (inofs.Attr, error) {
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

func (l *FS) GetAttr(ctx context.Context, ino uint64) (inofs.Attr, error) {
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
		info, err := snap.openAny.stat()
		if err != nil {
			return inofs.Attr{}, mapOSError(err)
		}
		attr := l.attrFromLocalInfo(ino, info)
		attr.Nlink = 0
		return attr, nil
	}
	return inofs.Attr{}, inofs.ErrNotFound
}

func (l *FS) SetAttr(ctx context.Context, ino uint64, req inofs.SetAttrRequest) (inofs.Attr, error) {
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
				err = snap.openAny.chmod(targetMode)
			}
			if err != nil {
				return inofs.Attr{}, mapOSError(err)
			}
		} else {
			if err := snap.openAny.chmod(targetMode); err != nil {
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
				err = snap.openAny.chown(uid, gid)
			}
			if err != nil {
				return inofs.Attr{}, mapOSError(err)
			}
		} else {
			if err := snap.openAny.chown(uid, gid); err != nil {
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
						_ = snap.openAny.futimes(atime, mtime)
					} else if !l.wasUnlinked(snap.path) {
						return inofs.Attr{}, mapOSError(err)
					}
				} else {
					return inofs.Attr{}, mapOSError(err)
				}
			}
		} else if snap.openAny != nil {
			_ = snap.openAny.futimes(atime, mtime)
		}
	}

	if snap.path != "" && req.Size != nil {
		l.invalidateGitIgnoreForPath(snap.path, false)
	}
	return l.GetAttr(ctx, ino)
}

func (l *FS) truncateLocalPath(ov *overlay, viewPath string, newSize int64) error {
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

func (l *FS) truncateLocalOpenFile(ov *overlay, openWritable, openAny *localFile, newSize int64) error {
	target := openWritable
	if target == nil {
		target = openAny
	}
	if target == nil {
		return inofs.ErrNotFound
	}
	return target.truncate(ov, newSize)
}

func (l *FS) ReadDir(ctx context.Context, ino uint64) ([]inofs.DirEntry, error) {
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

func (l *FS) readLocalDir(ctx context.Context, ino uint64) ([]inofs.DirEntry, error) {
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

func (l *FS) ReadLink(ctx context.Context, ino uint64) (string, error) {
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

func (l *FS) Create(ctx context.Context, parent uint64, name string, mode uint32, flags uint32) (inofs.Attr, inofs.File, error) {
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

func (l *FS) createLocal(ov *overlay, plane localPlane, viewPath string, mode uint32, flags uint32) (inofs.Attr, inofs.File, error) {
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

func (l *FS) Open(ctx context.Context, ino uint64, flags uint32) (inofs.File, error) {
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

func (l *FS) openLocal(ino uint64, flags uint32) (inofs.File, error) {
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

func (l *FS) Mkdir(ctx context.Context, parent uint64, name string, mode uint32) (inofs.Attr, error) {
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

// SymlinkStorage classifies a non-directory leaf without following or creating it.
func (l *FS) SymlinkStorage(ctx context.Context, parent uint64, viewPath string) (string, error) {
	if inofs.RouteQueryFrom(ctx) == nil {
		var cancel context.CancelCauseFunc
		ctx, cancel = inofs.WithRouteQuery(ctx)
		defer cancel(nil)
	}
	dir, _ := pathutil.SplitParent(viewPath)
	local, _, actual, ok, err := l.resolveParentDir(parent)
	if err != nil {
		return "", err
	}
	if !ok || actual != dir {
		return "", inofs.ErrStale
	}
	ov, plane := l.targetOverlayFor(ctx, parent, viewPath, false)
	if err := context.Cause(ctx); err != nil {
		return "", err
	}
	if ov == nil {
		if local {
			_, lookupErr := l.lookupRemoteDir(ctx, dir)
			if err := context.Cause(ctx); err != nil {
				return "", err
			}
			if lookupErr != nil {
				return "", lookupErr
			}
		}
		return "remote-persistent", nil
	}
	// A verified miss disables only the gitignore-gated rules.
	miss := func(string, bool) (bool, bool) { return false, true }
	if plane == planeOverlay && l.overlay != nil && !reservedViewPath(viewPath) && l.policy.Classify(viewPath, miss, false) == LayerLocalOnly {
		return "local-only", nil
	}
	return "local-conditional", nil
}

func (l *FS) Symlink(ctx context.Context, parent uint64, name, target string) (inofs.Attr, error) {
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

func (l *FS) Link(ctx context.Context, ino, newParent uint64, newName string) (inofs.Attr, error) {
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

func (l *FS) Unlink(ctx context.Context, parent uint64, name string) error {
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
		cutoffSeq := ov.QuotaSnapshotSeq()
		if rerr := ov.Remove(viewPath); rerr != nil {
			return mapOSError(rerr)
		}
		if info.Mode().IsRegular() {
			baseline := int64(0)
			if backingLinkCount(info) > 1 {
				baseline = info.Size()
			}
			ov.RetireFileBefore(info, "", viewPath, info.Size(), baseline, cutoffSeq)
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

func (l *FS) Rmdir(ctx context.Context, parent uint64, name string) error {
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

func (l *FS) ReadAt(ctx context.Context, ino uint64, off int64, dst []byte) (int, error) {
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

func (l *FS) WriteAt(ctx context.Context, ino uint64, off int64, data []byte) (int, error) {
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

func (l *FS) Fsync(ctx context.Context, ino uint64, dataSync bool) error {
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

func (l *FS) FsyncDir(ctx context.Context, ino uint64) error {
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

func (l *FS) Flush(ctx context.Context, ino uint64) error {
	if !IsLocalIno(ino) {
		return l.BaseFS.Flush(ctx, ino)
	}
	if _, ok := l.localNodes.snapshot(ino); !ok {
		return inofs.ErrNotFound
	}
	return nil
}

/* Lifecycle and ViewSwitch / Reexec Gates */

func (l *FS) Stop(ctx context.Context) error {
	l.unsubMu.Lock()
	unsub := l.unsub
	l.unsub = nil
	l.unsubMu.Unlock()
	if unsub != nil {
		unsub()
	}
	l.localNodes.closeAllOpenFiles()
	l.releaseAllLocalLocks()
	l.clearTransientRoot()
	return l.BaseFS.Stop(ctx)
}

// ReexecRefusal reports overlay state a process re-exec would strand. An
// enabled persistent overlay refuses re-exec; otherwise ViewSwitchRefusal is
// consulted for open handles and transient entries.
func (l *FS) ReexecRefusal() (string, int) {
	if l.overlay != nil {
		return "user/profile local overlay is enabled", 1
	}
	return l.ViewSwitchRefusal()
}

// ViewSwitchRefusal permits ordinary disk-backed persistent overlay files to
// remain across a view switch, refusing only when open handles or transient
// sidecar state would be stranded.
func (l *FS) ViewSwitchRefusal() (string, int) {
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

func (l *FS) Mknod(ctx context.Context, parent uint64, name string, mode uint32, rdev uint32) (inofs.Attr, error) {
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

func (l *FS) forwardMknod(ctx context.Context, parent uint64, name string, mode uint32, rdev uint32) (inofs.Attr, error) {
	if l.Inner == nil {
		return inofs.Attr{}, inofs.ErrNoSys
	}
	if sp, ok := l.Inner.(inofs.SpecialFS); ok {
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

func (l *FS) OpenDirHandle(ctx context.Context, ino uint64) error {
	if IsLocalIno(ino) {
		return nil
	}
	if tracker, ok := inofs.As[inofs.DirHandleTracker](l.Inner); ok {
		return tracker.OpenDirHandle(ctx, ino)
	}
	return nil
}

func (l *FS) ReleaseDirHandle(ino uint64) {
	if IsLocalIno(ino) {
		return
	}
	if tracker, ok := inofs.As[inofs.DirHandleTracker](l.Inner); ok {
		tracker.ReleaseDirHandle(ino)
	}
}

func (l *FS) GetXattr(ctx context.Context, ino uint64, name string) ([]byte, error) {
	if !IsLocalIno(ino) {
		if xfs, ok := inofs.As[inofs.XattrFS](l.Inner); ok {
			return xfs.GetXattr(ctx, ino, name)
		}
	}
	if _, err := l.GetAttr(ctx, ino); err != nil {
		return nil, err
	}
	if name == "" {
		return nil, inofs.ErrInvalid
	}
	return nil, inofs.ErrNoAttr
}

func (l *FS) SetXattr(ctx context.Context, ino uint64, name string, value []byte, flags uint32) error {
	if !IsLocalIno(ino) {
		if xfs, ok := inofs.As[inofs.XattrFS](l.Inner); ok {
			return xfs.SetXattr(ctx, ino, name, value, flags)
		}
	}
	if _, err := l.GetAttr(ctx, ino); err != nil {
		return err
	}
	if name == "" {
		return inofs.ErrInvalid
	}
	return inofs.ErrNotSup
}

func (l *FS) ListXattr(ctx context.Context, ino uint64) ([]string, error) {
	if !IsLocalIno(ino) {
		if xfs, ok := inofs.As[inofs.XattrFS](l.Inner); ok {
			return xfs.ListXattr(ctx, ino)
		}
	}
	if _, err := l.GetAttr(ctx, ino); err != nil {
		return nil, err
	}
	return nil, nil
}

func (l *FS) RemoveXattr(ctx context.Context, ino uint64, name string) error {
	if !IsLocalIno(ino) {
		if xfs, ok := inofs.As[inofs.XattrFS](l.Inner); ok {
			return xfs.RemoveXattr(ctx, ino, name)
		}
	}
	if _, err := l.GetAttr(ctx, ino); err != nil {
		return err
	}
	if name == "" {
		return inofs.ErrInvalid
	}
	return inofs.ErrNoAttr
}

func (l *FS) GetLk(ctx context.Context, ino uint64, lk inofs.FileLock) (inofs.FileLock, bool, error) {
	lfs, ok := inofs.As[inofs.LockFS](l.Inner)
	if !ok {
		return inofs.FileLock{}, false, inofs.ErrNoSys
	}
	if IsLocalIno(ino) {
		if _, err := l.GetAttr(ctx, ino); err != nil {
			return inofs.FileLock{}, false, err
		}
	}
	return lfs.GetLk(ctx, ino, lk)
}

func (l *FS) SetLk(ctx context.Context, ino uint64, lk inofs.FileLock, blocking bool) error {
	lfs, ok := inofs.As[inofs.LockFS](l.Inner)
	if !ok {
		return inofs.ErrNoSys
	}
	if !IsLocalIno(ino) {
		return lfs.SetLk(ctx, ino, lk, blocking)
	}
	owner := lk.EffectiveOwner()
	if lk.Type == inofs.LockUnlock {
		err := lfs.SetLk(ctx, ino, lk, blocking)
		if err == nil && lk.Start == 0 && lk.End == math.MaxUint64 {
			l.lockOwnersMu.Lock()
			if owners := l.localLockOwners[ino]; owners != nil {
				delete(owners, owner)
				if len(owners) == 0 {
					delete(l.localLockOwners, ino)
				}
			}
			l.lockOwnersMu.Unlock()
		}
		return err
	}
	if _, err := l.GetAttr(ctx, ino); err != nil {
		return err
	}
	if err := lfs.SetLk(ctx, ino, lk, blocking); err != nil {
		return err
	}
	l.lockOwnersMu.Lock()
	if _, alive := l.localNodes.snapshot(ino); !alive {
		l.lockOwnersMu.Unlock()
		_ = lfs.SetLk(context.Background(), ino, inofs.FileLock{
			Start: 0,
			End:   math.MaxUint64,
			Type:  inofs.LockUnlock,
			Owner: owner,
		}, false)
		return inofs.ErrNotFound
	}
	if l.localLockOwners == nil {
		l.localLockOwners = make(map[uint64]map[uint64]struct{})
	}
	owners := l.localLockOwners[ino]
	if owners == nil {
		owners = make(map[uint64]struct{}, 1)
		l.localLockOwners[ino] = owners
	}
	owners[owner] = struct{}{}
	l.lockOwnersMu.Unlock()
	return nil
}

func (l *FS) releaseLocalLocks(ino uint64) {
	l.lockOwnersMu.Lock()
	owners := l.localLockOwners[ino]
	delete(l.localLockOwners, ino)
	l.lockOwnersMu.Unlock()
	if len(owners) == 0 || l.Inner == nil {
		return
	}
	lfs, ok := inofs.As[inofs.LockFS](l.Inner)
	if !ok {
		return
	}
	for owner := range owners {
		_ = lfs.SetLk(context.Background(), ino, inofs.FileLock{
			Start: 0,
			End:   math.MaxUint64,
			Type:  inofs.LockUnlock,
			Owner: owner,
		}, false)
	}
}

func (l *FS) releaseAllLocalLocks() {
	l.lockOwnersMu.Lock()
	all := l.localLockOwners
	l.localLockOwners = make(map[uint64]map[uint64]struct{})
	l.lockOwnersMu.Unlock()
	if len(all) == 0 || l.Inner == nil {
		return
	}
	lfs, ok := inofs.As[inofs.LockFS](l.Inner)
	if !ok {
		return
	}
	for ino, owners := range all {
		for owner := range owners {
			_ = lfs.SetLk(context.Background(), ino, inofs.FileLock{
				Start: 0,
				End:   math.MaxUint64,
				Type:  inofs.LockUnlock,
				Owner: owner,
			}, false)
		}
	}
}

func (l *FS) Access(ctx context.Context, ino uint64, mask uint32) error {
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
	return inofs.CheckAccess(attr, caller, mask, l.cfg.DefaultUID, l.cfg.DefaultGID, nil)
}

func (l *FS) Fallocate(ctx context.Context, ino uint64, off, length int64, mode uint32) error {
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

	if snap.openWritable != nil {
		err := snap.openWritable.fallocate(ov, snap.path, off, length, mode)
		if !errors.Is(err, inofs.ErrStale) || snap.path == "" {
			return err
		}
	}
	if snap.path == "" {
		return inofs.ErrNotFound
	}
	f, err := ov.OpenFile(snap.path, os.O_RDWR, 0)
	if err != nil {
		return mapOSError(err)
	}
	defer func() { _ = f.Close() }()

	if length == 0 {
		info, serr := f.Stat()
		if serr != nil {
			return mapOSError(serr)
		}
		if info.IsDir() {
			return inofs.ErrIsDir
		}
		return nil
	}

	// Enforce byte quota and free-space floor when fallocate may grow the file.
	if mode&inofs.FallocPunchHole == 0 && mode&inofs.FallocKeepSize == 0 {
		end := off + length
		res, aerr := ov.AdmitFileWrite(f, snap.path, end, length)
		if aerr != nil {
			return mapOSError(aerr)
		}
		ferr := fallocateLocal(f, off, length, mode)
		ov.SettleWrite(res)
		return ferr
	}
	return fallocateLocal(f, off, length, mode)
}

func (l *FS) ReadDirPage(ctx context.Context, ino uint64, cursor string, limit int) (inofs.DirPage, error) {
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

func (l *FS) Lseek(ctx context.Context, ino uint64, offset int64, whence int) (int64, error) {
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

func (l *FS) CopyFileRange(ctx context.Context, srcIno uint64, srcOff int64, dstIno uint64, dstOff int64, length int64) (int64, error) {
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
	wantLen := min(length, srcAttr.Size-srcOff)
	return inofs.CopyFileRangeFallback(ctx, l, srcIno, srcOff, dstIno, dstOff, wantLen)
}

/* Open File Handles */

// localFile is an *os.File-backed inofs.File for local overlay and transient
// files, preserving native kernel deleted-open semantics when unlinked while
// open.
type localFile struct {
	fs       *FS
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

func (f *localFile) stat() (iofs.FileInfo, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if f.released.Load() || f.file == nil {
		return nil, inofs.ErrNotFound
	}
	return f.file.Stat()
}

func (f *localFile) chmod(mode uint32) error {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if f.released.Load() || f.file == nil {
		return inofs.ErrNotFound
	}
	return f.file.Chmod(posixFileMode(mode))
}

func (f *localFile) chown(uid, gid int) error {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if f.released.Load() || f.file == nil {
		return inofs.ErrNotFound
	}
	return f.file.Chown(uid, gid)
}

func (f *localFile) futimes(atime, mtime time.Time) error {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if f.released.Load() || f.file == nil {
		return inofs.ErrNotFound
	}
	return futimesLocal(f.file, atime, mtime)
}

func (f *localFile) truncate(ov *overlay, newSize int64) error {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if f.released.Load() || f.file == nil {
		return inofs.ErrNotFound
	}
	res, err := ov.AdmitFileResize(f.file, newSize)
	if err != nil {
		return mapOSError(err)
	}
	if err := f.file.Truncate(newSize); err != nil {
		ov.ReconcileResize(res)
		return mapOSError(err)
	}
	ov.ResolveCharge(res.charge, res.admitted)
	return nil
}

func (f *localFile) fallocate(ov *overlay, openPath string, off, length int64, mode uint32) error {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if f.released.Load() || f.file == nil {
		return inofs.ErrStale
	}
	if length == 0 {
		info, err := f.file.Stat()
		if err != nil {
			return mapOSError(err)
		}
		if info.IsDir() {
			return inofs.ErrIsDir
		}
		return nil
	}
	if mode&inofs.FallocPunchHole == 0 && mode&inofs.FallocKeepSize == 0 {
		end := off + length
		res, err := ov.AdmitFileWrite(f.file, openPath, end, length)
		if err != nil {
			return mapOSError(err)
		}
		ferr := fallocateLocal(f.file, off, length, mode)
		ov.SettleWrite(res)
		return ferr
	}
	return fallocateLocal(f.file, off, length, mode)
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
	f.mu.RLock()
	defer f.mu.RUnlock()
	if f.released.Load() || f.file == nil {
		return 0, inofs.ErrStale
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
	f.mu.RLock()
	if f.released.Load() || f.file == nil {
		f.mu.RUnlock()
		return 0, inofs.ErrStale
	}
	end := off + int64(len(data))
	res, err := f.ov.AdmitFileWrite(f.file, curPath, end, int64(len(data)))
	if err != nil {
		f.mu.RUnlock()
		return 0, mapOSError(err)
	}
	n, werr := f.file.WriteAt(data, off)
	f.ov.SettleWrite(res)
	f.mu.RUnlock()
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
	f.mu.RLock()
	defer f.mu.RUnlock()
	if f.released.Load() || f.file == nil {
		return inofs.ErrStale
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
	file := f.file
	f.file = nil
	var err error
	if file != nil {
		err = file.Close()
	}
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
	fs       *FS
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
