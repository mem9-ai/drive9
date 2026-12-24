package localize

import (
	"errors"
	"hash/fnv"
	iofs "io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"go.uber.org/zap"

	"github.com/mem9-ai/drive9/pkg/inofs"
	"github.com/mem9-ai/drive9/pkg/pathutil"
)

/* Host-Disk Backing Overlay Store */

const xplaneTempPrefix = ".drive9-xplane-tmp-"

// overlay manages the host-disk backing tree under <LocalRoot>/overlay, using
// the exact on-disk layout of pkg/extensions/localize for full remount and
// pack/unpack binary compatibility.
type overlay struct {
	root      string
	nameLocks [64]sync.Mutex
	idLocks   [64]sync.Mutex
	quota     *overlayQuota
}

func newOverlay(localRoot string) *overlay {
	localRoot = strings.TrimSpace(localRoot)
	if localRoot == "" {
		return nil
	}
	return &overlay{root: filepath.Join(localRoot, "overlay")}
}

func (o *overlay) Root() string {
	if o == nil {
		return ""
	}
	return o.root
}

func (o *overlay) EnsureRoot() error {
	if o == nil {
		return nil
	}
	return os.MkdirAll(o.root, 0o755)
}

func (o *overlay) SetQuota(limit int64, freeRatio float64, log *zap.Logger) error {
	if o == nil {
		return nil
	}
	q, err := newOverlayQuota(o.root, limit, freeRatio, log)
	if err != nil {
		return err
	}
	o.quota = q
	return nil
}

func (o *overlay) Quota() *overlayQuota {
	if o == nil {
		return nil
	}
	return o.quota
}

/* Two-Level Mutation Lock Striping */

func (o *overlay) ReplaceLock(viewPath string) func() {
	return o.ReplaceLocks(viewPath)
}

// ReplaceLocks acquires every name stripe bucket first, then every identity
// stripe bucket in ascending bucket-index order so concurrent mutations and
// crossing renames cannot deadlock.
func (o *overlay) ReplaceLocks(viewPaths ...string) func() {
	if o == nil {
		return func() {}
	}
	nameIdx := make([]uint32, 0, len(viewPaths))
	seen := make(map[uint32]struct{}, len(viewPaths))
	for _, p := range viewPaths {
		idx := lockStripeIndex("path:"+p, len(o.nameLocks))
		if _, dup := seen[idx]; dup {
			continue
		}
		seen[idx] = struct{}{}
		nameIdx = append(nameIdx, idx)
	}
	sort.Slice(nameIdx, func(i, j int) bool { return nameIdx[i] < nameIdx[j] })
	held := make([]*sync.Mutex, 0, len(nameIdx)+len(viewPaths))
	for _, idx := range nameIdx {
		mu := &o.nameLocks[idx]
		mu.Lock()
		held = append(held, mu)
	}

	idIdx := make([]uint32, 0, len(viewPaths))
	seen = make(map[uint32]struct{}, len(viewPaths))
	for _, p := range viewPaths {
		info, err := o.Lstat(p)
		if err != nil {
			continue
		}
		id, ok := fileReservationKey(info)
		if !ok {
			continue
		}
		idx := lockStripeIndex(id, len(o.idLocks))
		if _, dup := seen[idx]; dup {
			continue
		}
		seen[idx] = struct{}{}
		idIdx = append(idIdx, idx)
	}
	sort.Slice(idIdx, func(i, j int) bool { return idIdx[i] < idIdx[j] })
	for _, idx := range idIdx {
		mu := &o.idLocks[idx]
		mu.Lock()
		held = append(held, mu)
	}

	return func() {
		for i := len(held) - 1; i >= 0; i-- {
			held[i].Unlock()
		}
	}
}

func lockStripeIndex(key string, buckets int) uint32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return h.Sum32() % uint32(buckets)
}

/* Quota Bridge Methods */

func (o *overlay) ChargeGrowth(viewPath string, growth int64) (chargeToken, error) {
	var tok chargeToken
	err := o.withQuota(viewPath, func(q *overlayQuota, _ string) error {
		var qerr error
		tok, qerr = q.charge(growth)
		return qerr
	})
	return tok, err
}

func (o *overlay) ResolveCharge(tok chargeToken, landed int64) {
	if o == nil || o.quota == nil {
		return
	}
	o.quota.resolveCharge(tok, landed)
}

func (o *overlay) AdmitFileWrite(f *os.File, viewPath string, end, writeLen int64) (writeReservation, error) {
	var res writeReservation
	err := o.withQuota(viewPath, func(q *overlayQuota, rel string) error {
		var qerr error
		res, qerr = q.admitFileWrite(f, rel, end, writeLen)
		return qerr
	})
	return res, err
}

func (o *overlay) SettleWrite(res writeReservation) {
	if o == nil || o.quota == nil {
		return
	}
	o.quota.settleWrite(res)
}

func (o *overlay) QuotaSnapshotSeq() uint64 {
	if o == nil || o.quota == nil {
		return 0
	}
	return o.quota.SnapshotSeq()
}

func (o *overlay) RetireFile(info iofs.FileInfo, key, viewPath string, size, baseline int64) {
	o.RetireFileBefore(info, key, viewPath, size, baseline, 0)
}

func (o *overlay) RetireFileBefore(info iofs.FileInfo, key, viewPath string, size, baseline int64, cutoffSeq uint64) {
	if o == nil || o.quota == nil {
		return
	}
	rel, err := o.rel(viewPath)
	if err != nil {
		rel = ""
	}
	if key == "" && info != nil {
		if id, ok := fileReservationKey(info); ok {
			key = id
		}
	}
	o.quota.retireIdentityBefore(key, rel, size, baseline, cutoffSeq)
}

func (o *overlay) RetireMutation(viewPath string, size, baseline int64) {
	if o == nil || o.quota == nil {
		return
	}
	var info iofs.FileInfo
	if fi, err := o.Lstat(viewPath); err == nil {
		info = fi
	}
	o.RetireFile(info, "", viewPath, size, baseline)
}

func (o *overlay) RetirePathNow(viewPath string) {
	if o == nil || o.quota == nil {
		return
	}
	size := int64(0)
	if rel, err := o.rel(viewPath); err == nil {
		if cur, serr := statBackingSize(o.root, rel); serr == nil {
			size = cur
		}
	}
	if rel, err := o.rel(viewPath); err == nil {
		o.quota.retirePath(rel, size, size)
	}
}

func (o *overlay) AdmitResize(viewPath string, newSize int64) (resizeReservation, error) {
	var res resizeReservation
	err := o.withQuota(viewPath, func(q *overlayQuota, rel string) error {
		var qerr error
		res, qerr = q.resize(rel, newSize)
		return qerr
	})
	return res, err
}

func (o *overlay) AdmitFileResize(f *os.File, newSize int64) (resizeReservation, error) {
	if o == nil || o.quota == nil {
		return resizeReservation{}, nil
	}
	return o.quota.resizeFile(f, newSize)
}

func (o *overlay) ReconcileResize(res resizeReservation) {
	if o == nil || o.quota == nil {
		return
	}
	o.quota.resolveCharge(res.charge, 0)
	if res.released > 0 {
		o.quota.forceAdmit(res.released)
	}
}

func (o *overlay) Size(viewPath string) (int64, error) {
	if o == nil {
		return 0, syscall.EIO
	}
	rel, err := o.rel(viewPath)
	if err != nil {
		return 0, err
	}
	return statBackingSize(o.root, rel)
}

func (o *overlay) ReleaseBytes(n int64) {
	if o == nil || o.quota == nil {
		return
	}
	o.quota.release(n)
}

func (o *overlay) withQuota(viewPath string, fn func(*overlayQuota, string) error) error {
	if o == nil || o.quota == nil {
		return nil
	}
	rel, err := o.rel(viewPath)
	if err != nil {
		return err
	}
	return fn(o.quota, rel)
}

func (o *overlay) rel(viewPath string) (string, error) {
	abs, err := o.abs(viewPath)
	if err != nil {
		return "", err
	}
	return filepath.Rel(o.root, abs)
}

/* Host Filesystem Operations With Long-Path Fallback */

func (o *overlay) abs(viewPath string) (string, error) {
	if o == nil {
		return "", syscall.EIO
	}
	canonical, err := pathutil.Canonicalize(viewPath)
	if err != nil {
		return "", inofs.ErrInvalid
	}
	rel := strings.TrimPrefix(canonical, "/")
	if rel == "" {
		return o.root, nil
	}
	return filepath.Join(o.root, filepath.FromSlash(rel)), nil
}

func (o *overlay) openPathRoot(abs string) (*os.Root, string, error) {
	rel, err := filepath.Rel(o.root, abs)
	if err != nil {
		return nil, "", err
	}
	root, err := os.OpenRoot(o.root)
	return root, rel, err
}

func (o *overlay) ensureParent(abs string) error {
	err := os.MkdirAll(filepath.Dir(abs), 0o755)
	if !errors.Is(err, syscall.ENAMETOOLONG) {
		return err
	}
	root, rel, err := o.openPathRoot(abs)
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	return root.MkdirAll(filepath.Dir(rel), 0o755)
}

func (o *overlay) Lstat(viewPath string) (iofs.FileInfo, error) {
	abs, err := o.abs(viewPath)
	if err != nil {
		return nil, err
	}
	info, err := os.Lstat(abs)
	if !errors.Is(err, syscall.ENAMETOOLONG) {
		return info, err
	}
	root, rel, err := o.openPathRoot(abs)
	if err != nil {
		return nil, err
	}
	defer func() { _ = root.Close() }()
	return root.Lstat(rel)
}

func (o *overlay) Mkdir(viewPath string, mode uint32) error {
	abs, err := o.abs(viewPath)
	if err != nil {
		return err
	}
	if err := o.ensureParent(abs); err != nil {
		return err
	}
	err = os.Mkdir(abs, posixFileMode(mode))
	if !errors.Is(err, syscall.ENAMETOOLONG) {
		return err
	}
	root, rel, err := o.openPathRoot(abs)
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	return root.Mkdir(rel, posixFileMode(mode))
}

func (o *overlay) Mknod(viewPath string, kind inofs.NodeKind, mode uint32, rdev uint32) error {
	abs, err := o.abs(viewPath)
	if err != nil {
		return err
	}
	if err := o.ensureParent(abs); err != nil {
		return err
	}
	return mknodLocal(abs, kind, mode, rdev)
}

func (o *overlay) OpenFile(viewPath string, flags int, mode uint32) (*os.File, error) {
	abs, err := o.abs(viewPath)
	if err != nil {
		return nil, err
	}
	if flags&os.O_CREATE != 0 {
		if err := o.ensureParent(abs); err != nil {
			return nil, err
		}
	}
	return o.openFile(abs, flags, posixFileMode(mode))
}

func (o *overlay) openFile(abs string, flags int, mode os.FileMode) (*os.File, error) {
	file, err := os.OpenFile(abs, flags, mode)
	if !errors.Is(err, syscall.ENAMETOOLONG) {
		return file, err
	}
	root, rel, err := o.openPathRoot(abs)
	if err != nil {
		return nil, err
	}
	defer func() { _ = root.Close() }()
	return root.OpenFile(rel, flags, mode)
}

func (o *overlay) CreateTempSibling(viewPath string) (*os.File, string, error) {
	abs, err := o.abs(viewPath)
	if err != nil {
		return nil, "", err
	}
	if err := o.ensureParent(abs); err != nil {
		return nil, "", err
	}
	f, err := os.CreateTemp(filepath.Dir(abs), xplaneTempPrefix+"*")
	if err != nil {
		return nil, "", err
	}
	return f, f.Name(), nil
}

func (o *overlay) ReadDir(viewPath string) ([]os.DirEntry, error) {
	abs, err := o.abs(viewPath)
	if err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(abs)
	if !errors.Is(err, syscall.ENAMETOOLONG) {
		return entries, err
	}
	root, rel, err := o.openPathRoot(abs)
	if err != nil {
		return nil, err
	}
	defer func() { _ = root.Close() }()
	return iofs.ReadDir(root.FS(), rel)
}

func (o *overlay) Readlink(viewPath string) (string, error) {
	abs, err := o.abs(viewPath)
	if err != nil {
		return "", err
	}
	target, err := os.Readlink(abs)
	if !errors.Is(err, syscall.ENAMETOOLONG) {
		return target, err
	}
	root, rel, err := o.openPathRoot(abs)
	if err != nil {
		return "", err
	}
	defer func() { _ = root.Close() }()
	return root.Readlink(rel)
}

func (o *overlay) Symlink(target, viewPath string) error {
	abs, err := o.abs(viewPath)
	if err != nil {
		return err
	}
	if err := o.ensureParent(abs); err != nil {
		return err
	}
	err = os.Symlink(target, abs)
	if !errors.Is(err, syscall.ENAMETOOLONG) {
		return err
	}
	root, rel, err := o.openPathRoot(abs)
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	return root.Symlink(target, rel)
}

func (o *overlay) Link(oldPath, newPath string) error {
	oldAbs, err := o.abs(oldPath)
	if err != nil {
		return err
	}
	newAbs, err := o.abs(newPath)
	if err != nil {
		return err
	}
	if err := o.ensureParent(newAbs); err != nil {
		return err
	}
	err = os.Link(oldAbs, newAbs)
	if !errors.Is(err, syscall.ENAMETOOLONG) {
		return err
	}
	root, oldRel, err := o.openPathRoot(oldAbs)
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	newRel, err := filepath.Rel(o.root, newAbs)
	if err != nil {
		return err
	}
	return root.Link(oldRel, newRel)
}

func (o *overlay) Remove(viewPath string) error {
	abs, err := o.abs(viewPath)
	if err != nil {
		return err
	}
	err = os.Remove(abs)
	if !errors.Is(err, syscall.ENAMETOOLONG) {
		return err
	}
	root, rel, err := o.openPathRoot(abs)
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	return root.Remove(rel)
}

func (o *overlay) Rename(oldPath, newPath string, noReplace bool) error {
	defer o.ReplaceLocks(oldPath, newPath)()
	oldAbs, err := o.abs(oldPath)
	if err != nil {
		return err
	}
	newAbs, err := o.abs(newPath)
	if err != nil {
		return err
	}
	if noReplace {
		if _, derr := o.Lstat(newPath); derr == nil {
			return inofs.ErrExist
		} else if !errors.Is(derr, os.ErrNotExist) {
			return derr
		}
	}
	if err := o.ensureParent(newAbs); err != nil {
		return err
	}

	replacedBytes, releaseDest := int64(0), false
	srcSize, srcKnown := int64(0), false
	dstSize, dstKnown := int64(0), false
	var srcInfo, dstInfo iofs.FileInfo
	if o.quota != nil {
		if fi, serr := o.Lstat(oldPath); serr == nil && fi.Mode().IsRegular() {
			srcInfo = fi
			srcSize, srcKnown = fi.Size(), true
		}
		if fi, derr := o.Lstat(newPath); derr == nil && fi.Mode().IsRegular() {
			dstInfo = fi
			dstSize, dstKnown = fi.Size(), true
			sameInode := srcInfo != nil && os.SameFile(srcInfo, dstInfo)
			if !sameInode && backingLinkCount(dstInfo) <= 1 {
				replacedBytes, releaseDest = dstInfo.Size(), true
			}
		}
	}

	cutoffSeq := uint64(0)
	if o.quota != nil {
		cutoffSeq = o.quota.SnapshotSeq()
	}

	err = os.Rename(oldAbs, newAbs)
	if errors.Is(err, syscall.ENAMETOOLONG) {
		err = o.renameLongPath(oldAbs, newAbs)
	}
	if err == nil {
		if releaseDest {
			o.ReleaseBytes(replacedBytes)
		}
		if srcKnown {
			o.RetireFileBefore(srcInfo, "", oldPath, srcSize, srcSize, cutoffSeq)
		}
		if dstKnown {
			dstBaseline := int64(0)
			if !releaseDest {
				dstBaseline = dstSize
			}
			o.RetireFileBefore(dstInfo, "", newPath, dstSize, dstBaseline, cutoffSeq)
		} else if !srcKnown {
			o.RetirePathNow(newPath)
		}
	}
	return err
}

func (o *overlay) renameLongPath(oldAbs, newAbs string) error {
	root, oldRel, err := o.openPathRoot(oldAbs)
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	newRel, err := filepath.Rel(o.root, newAbs)
	if err != nil {
		return err
	}
	return root.Rename(oldRel, newRel)
}

func (o *overlay) Chmod(viewPath string, mode uint32) error {
	abs, err := o.abs(viewPath)
	if err != nil {
		return err
	}
	err = os.Chmod(abs, posixFileMode(mode))
	if !errors.Is(err, syscall.ENAMETOOLONG) {
		return err
	}
	root, rel, err := o.openPathRoot(abs)
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	return root.Chmod(rel, posixFileMode(mode))
}

func (o *overlay) Lchown(viewPath string, uid, gid int) error {
	abs, err := o.abs(viewPath)
	if err != nil {
		return err
	}
	err = os.Lchown(abs, uid, gid)
	if !errors.Is(err, syscall.ENAMETOOLONG) {
		return err
	}
	root, rel, err := o.openPathRoot(abs)
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	return root.Lchown(rel, uid, gid)
}

func (o *overlay) ChtimesPair(viewPath string, atime, mtime time.Time) error {
	abs, err := o.abs(viewPath)
	if err != nil {
		return err
	}
	err = os.Chtimes(abs, atime, mtime)
	if !errors.Is(err, syscall.ENAMETOOLONG) {
		return err
	}
	root, rel, err := o.openPathRoot(abs)
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	return root.Chtimes(rel, atime, mtime)
}

func (o *overlay) Truncate(viewPath string, size int64) error {
	abs, err := o.abs(viewPath)
	if err != nil {
		return err
	}
	err = os.Truncate(abs, size)
	if !errors.Is(err, syscall.ENAMETOOLONG) {
		return err
	}
	file, err := o.openFile(abs, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	defer func() { _ = file.Close() }()
	return file.Truncate(size)
}

func (o *overlay) SyncDir(viewPath string) error {
	abs, err := o.abs(viewPath)
	if err != nil {
		return err
	}
	dir, err := o.openFile(abs, os.O_RDONLY, 0)
	if err != nil {
		return err
	}
	defer func() { _ = dir.Close() }()
	return dir.Sync()
}

/* POSIX Mode Conversions */

func posixFileMode(mode uint32) iofs.FileMode {
	fm := iofs.FileMode(mode & 0o777)
	if mode&0o4000 != 0 {
		fm |= iofs.ModeSetuid
	}
	if mode&0o2000 != 0 {
		fm |= iofs.ModeSetgid
	}
	if mode&0o1000 != 0 {
		fm |= iofs.ModeSticky
	}
	return fm
}

func localFileMode(fm iofs.FileMode) uint32 {
	mode := uint32(fm.Perm())
	if fm&iofs.ModeSetuid != 0 {
		mode |= 0o4000
	}
	if fm&iofs.ModeSetgid != 0 {
		mode |= 0o2000
	}
	if fm&iofs.ModeSticky != 0 {
		mode |= 0o1000
	}
	return mode
}

func kindFromFileInfo(info iofs.FileInfo) inofs.NodeKind {
	m := info.Mode()
	switch {
	case m&iofs.ModeDir != 0:
		return inofs.KindDir
	case m&iofs.ModeSymlink != 0:
		return inofs.KindSymlink
	case m&iofs.ModeNamedPipe != 0:
		return inofs.KindFifo
	case m&iofs.ModeSocket != 0:
		return inofs.KindSocket
	case m&iofs.ModeCharDevice != 0:
		return inofs.KindCharDevice
	case m&iofs.ModeDevice != 0:
		return inofs.KindBlockDevice
	default:
		return inofs.KindRegular
	}
}
