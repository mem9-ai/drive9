package localize

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/inofs"
)

type faultyRemoteFS struct {
	*inofs.MemFS

	mu            sync.Mutex
	failCreate    error
	failSymlink   error
	failWriteAt   error
	failFlush     error
	failRelease   error
	failRename    error
	unlinkedNames []string
	createdNames  []string
}

func newFaultyRemoteFS() *faultyRemoteFS {
	return &faultyRemoteFS{MemFS: inofs.NewMemFS()}
}

func (f *faultyRemoteFS) Create(ctx context.Context, parent uint64, name string, mode, flags uint32) (inofs.Attr, inofs.File, error) {
	f.mu.Lock()
	err := f.failCreate
	if err == nil {
		f.createdNames = append(f.createdNames, name)
	}
	writeErr := f.failWriteAt
	flushErr := f.failFlush
	releaseErr := f.failRelease
	f.mu.Unlock()
	if err != nil {
		return inofs.Attr{}, nil, err
	}
	attr, inner, cerr := f.MemFS.Create(ctx, parent, name, mode, flags)
	if cerr != nil {
		return inofs.Attr{}, nil, cerr
	}
	return attr, &faultyRemoteFile{
		File:        inner,
		failWriteAt: writeErr,
		failFlush:   flushErr,
		failRelease: releaseErr,
	}, nil
}

func (f *faultyRemoteFS) Symlink(ctx context.Context, parent uint64, name, target string) (inofs.Attr, error) {
	f.mu.Lock()
	err := f.failSymlink
	f.mu.Unlock()
	if err != nil {
		return inofs.Attr{}, err
	}
	return f.MemFS.Symlink(ctx, parent, name, target)
}

func (f *faultyRemoteFS) Rename(ctx context.Context, oldParent uint64, oldName string, newParent uint64, newName string, flags uint32) error {
	f.mu.Lock()
	err := f.failRename
	f.mu.Unlock()
	if err != nil {
		return err
	}
	return f.MemFS.Rename(ctx, oldParent, oldName, newParent, newName, flags)
}

func (f *faultyRemoteFS) Unlink(ctx context.Context, parent uint64, name string) error {
	f.mu.Lock()
	f.unlinkedNames = append(f.unlinkedNames, name)
	f.mu.Unlock()
	return f.MemFS.Unlink(ctx, parent, name)
}

func (f *faultyRemoteFS) hasUnlinked(name string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, n := range f.unlinkedNames {
		if n == name {
			return true
		}
	}
	return false
}

type faultyRemoteFile struct {
	inofs.File
	failWriteAt error
	failFlush   error
	failRelease error
}

func (f *faultyRemoteFile) WriteAt(ctx context.Context, off int64, data []byte) (int, error) {
	if f.failWriteAt != nil {
		return 0, f.failWriteAt
	}
	return f.File.WriteAt(ctx, off, data)
}

func (f *faultyRemoteFile) Flush(ctx context.Context) error {
	if f.failFlush != nil {
		return f.failFlush
	}
	return f.File.Flush(ctx)
}

func (f *faultyRemoteFile) Release(ctx context.Context) error {
	err := f.File.Release(ctx)
	if f.failRelease != nil {
		return f.failRelease
	}
	return err
}

func assertNoRenameTempFiles(t *testing.T, fs inofs.Filesystem, dirIno uint64) {
	t.Helper()
	entries, err := fs.ReadDir(context.Background(), dirIno)
	if err != nil {
		t.Fatalf("ReadDir(%d): %v", dirIno, err)
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name, remoteRenameTempPrefix) {
			t.Fatalf("orphan temp file left behind in remote dir: %q", e.Name)
		}
	}
}

func setupAtomicRenameFixture(t *testing.T) (context.Context, *faultyRemoteFS, *FS, inofs.Attr, inofs.Attr, string) {
	t.Helper()
	ctx := context.Background()
	remote := newFaultyRemoteFS()
	localRoot := t.TempDir()
	l := mustNewLocalize(t, remote, Config{
		LocalRoot:            localRoot,
		Profile:              "coding-agent",
		ApplyBuiltinDefaults: true,
	})
	repoDir, err := l.Mkdir(ctx, inofs.RootIno, "repo", 0o755)
	if err != nil {
		t.Fatalf("Mkdir repo: %v", err)
	}
	nmDir, err := l.Mkdir(ctx, repoDir.Ino, "node_modules", 0o755)
	if err != nil {
		t.Fatalf("Mkdir node_modules: %v", err)
	}
	mustWriteFile(t, remote, repoDir.Ino, "target.txt", []byte("original-remote-content"))
	remote.mu.Lock()
	remote.createdNames = nil
	remote.unlinkedNames = nil
	remote.mu.Unlock()
	return ctx, remote, l, repoDir, nmDir, localRoot
}

func assertRemoteTargetIntact(t *testing.T, remote *faultyRemoteFS, repoDirIno uint64, want string) {
	t.Helper()
	ctx := context.Background()
	attr, err := remote.Lookup(ctx, repoDirIno, "target.txt")
	if err != nil {
		t.Fatalf("remote target.txt disappeared: %v", err)
	}
	if got := string(mustReadFile(t, remote, attr.Ino)); got != want {
		t.Fatalf("remote target.txt content = %q, want %q", got, want)
	}
	if remote.hasUnlinked("target.txt") {
		t.Fatal("target.txt must never be unlinked up front during local-to-remote replacement")
	}
	assertNoRenameTempFiles(t, remote, repoDirIno)
}

func TestLocalToRemoteAtomicReplaceFailurePreservesDestination(t *testing.T) {
	injectedErr := errors.New("injected remote failure")

	t.Run("local source open fails via chmod", func(t *testing.T) {
		if runtime.GOOS == "windows" || os.Geteuid() == 0 {
			t.Skip("requires non-root Unix permission enforcement")
		}
		ctx, remote, l, repoDir, nmDir, localRoot := setupAtomicRenameFixture(t)
		mustWriteFile(t, l, nmDir.Ino, "src.txt", []byte("new-local-content"))

		hostSrc := filepath.Join(localRoot, "overlay", "repo", "node_modules", "src.txt")
		if err := os.Chmod(hostSrc, 0o000); err != nil {
			t.Fatalf("Chmod 0000: %v", err)
		}
		t.Cleanup(func() { _ = os.Chmod(hostSrc, 0o644) })

		err := l.Rename(ctx, nmDir.Ino, "src.txt", repoDir.Ino, "target.txt", 0)
		if err == nil {
			t.Fatal("expected Rename to fail when local source cannot be opened")
		}
		assertRemoteTargetIntact(t, remote, repoDir.Ino, "original-remote-content")
		if len(remote.createdNames) != 0 {
			t.Fatalf("remote Create should not have been called when local open failed: %v", remote.createdNames)
		}
	})

	t.Run("local source vanishes before open", func(t *testing.T) {
		ctx, remote, l, repoDir, nmDir, _ := setupAtomicRenameFixture(t)
		mustWriteFile(t, l, nmDir.Ino, "vanished.txt", []byte("new-local-content"))
		info, err := l.overlay.Lstat("/repo/node_modules/vanished.txt")
		if err != nil {
			t.Fatalf("Lstat: %v", err)
		}
		if err := l.overlay.Remove("/repo/node_modules/vanished.txt"); err != nil {
			t.Fatalf("Remove: %v", err)
		}

		err = l.copyLocalLeafToRemote(ctx, l.overlay, "/repo/node_modules/vanished.txt", repoDir.Ino, "target.txt", info, 0)
		if !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("copyLocalLeafToRemote missing source err = %v, want ErrNotFound", err)
		}
		assertRemoteTargetIntact(t, remote, repoDir.Ino, "original-remote-content")
		if len(remote.createdNames) != 0 {
			t.Fatalf("remote Create should not have been called when local open failed: %v", remote.createdNames)
		}
	})

	t.Run("remote Create fails", func(t *testing.T) {
		ctx, remote, l, repoDir, nmDir, _ := setupAtomicRenameFixture(t)
		mustWriteFile(t, l, nmDir.Ino, "src.txt", []byte("new-local-content"))
		remote.failCreate = injectedErr

		err := l.Rename(ctx, nmDir.Ino, "src.txt", repoDir.Ino, "target.txt", 0)
		if !errors.Is(err, injectedErr) {
			t.Fatalf("Rename err = %v, want %v", err, injectedErr)
		}
		assertRemoteTargetIntact(t, remote, repoDir.Ino, "original-remote-content")
		if _, lerr := l.Lookup(ctx, nmDir.Ino, "src.txt"); lerr != nil {
			t.Fatalf("local source lost after failed Create: %v", lerr)
		}
	})

	t.Run("remote WriteAt fails", func(t *testing.T) {
		ctx, remote, l, repoDir, nmDir, _ := setupAtomicRenameFixture(t)
		mustWriteFile(t, l, nmDir.Ino, "src.txt", []byte("new-local-content"))
		remote.failWriteAt = injectedErr

		err := l.Rename(ctx, nmDir.Ino, "src.txt", repoDir.Ino, "target.txt", 0)
		if !errors.Is(err, injectedErr) {
			t.Fatalf("Rename err = %v, want %v", err, injectedErr)
		}
		assertRemoteTargetIntact(t, remote, repoDir.Ino, "original-remote-content")
		if _, lerr := l.Lookup(ctx, nmDir.Ino, "src.txt"); lerr != nil {
			t.Fatalf("local source lost after failed WriteAt: %v", lerr)
		}
	})

	t.Run("remote Flush fails", func(t *testing.T) {
		ctx, remote, l, repoDir, nmDir, _ := setupAtomicRenameFixture(t)
		mustWriteFile(t, l, nmDir.Ino, "src.txt", []byte("new-local-content"))
		remote.failFlush = injectedErr

		err := l.Rename(ctx, nmDir.Ino, "src.txt", repoDir.Ino, "target.txt", 0)
		if !errors.Is(err, injectedErr) {
			t.Fatalf("Rename err = %v, want %v", err, injectedErr)
		}
		assertRemoteTargetIntact(t, remote, repoDir.Ino, "original-remote-content")
		if _, lerr := l.Lookup(ctx, nmDir.Ino, "src.txt"); lerr != nil {
			t.Fatalf("local source lost after failed Flush: %v", lerr)
		}
	})

	t.Run("remote Release fails", func(t *testing.T) {
		ctx, remote, l, repoDir, nmDir, _ := setupAtomicRenameFixture(t)
		mustWriteFile(t, l, nmDir.Ino, "src.txt", []byte("new-local-content"))
		remote.failRelease = injectedErr

		err := l.Rename(ctx, nmDir.Ino, "src.txt", repoDir.Ino, "target.txt", 0)
		if !errors.Is(err, injectedErr) {
			t.Fatalf("Rename err = %v, want %v", err, injectedErr)
		}
		assertRemoteTargetIntact(t, remote, repoDir.Ino, "original-remote-content")
		if _, lerr := l.Lookup(ctx, nmDir.Ino, "src.txt"); lerr != nil {
			t.Fatalf("local source lost after failed Release: %v", lerr)
		}
	})

	t.Run("remote Rename fails for regular file", func(t *testing.T) {
		ctx, remote, l, repoDir, nmDir, _ := setupAtomicRenameFixture(t)
		mustWriteFile(t, l, nmDir.Ino, "src.txt", []byte("new-local-content"))
		remote.failRename = injectedErr

		err := l.Rename(ctx, nmDir.Ino, "src.txt", repoDir.Ino, "target.txt", 0)
		if !errors.Is(err, injectedErr) {
			t.Fatalf("Rename err = %v, want %v", err, injectedErr)
		}
		assertRemoteTargetIntact(t, remote, repoDir.Ino, "original-remote-content")
		if _, lerr := l.Lookup(ctx, nmDir.Ino, "src.txt"); lerr != nil {
			t.Fatalf("local source lost after failed Rename: %v", lerr)
		}
	})

	t.Run("remote Rename fails for symlink", func(t *testing.T) {
		ctx, remote, l, repoDir, nmDir, _ := setupAtomicRenameFixture(t)
		if _, err := l.Symlink(ctx, nmDir.Ino, "src-link", "dest/path"); err != nil {
			t.Fatalf("Symlink: %v", err)
		}
		remote.failRename = injectedErr

		err := l.Rename(ctx, nmDir.Ino, "src-link", repoDir.Ino, "target.txt", 0)
		if !errors.Is(err, injectedErr) {
			t.Fatalf("Rename symlink err = %v, want %v", err, injectedErr)
		}
		assertRemoteTargetIntact(t, remote, repoDir.Ino, "original-remote-content")
		if _, lerr := l.Lookup(ctx, nmDir.Ino, "src-link"); lerr != nil {
			t.Fatalf("local symlink source lost after failed Rename: %v", lerr)
		}
	})

	t.Run("replacing remote directory with non-directory returns ErrIsDir", func(t *testing.T) {
		ctx, remote, l, repoDir, nmDir, _ := setupAtomicRenameFixture(t)
		dirDst, err := remote.Mkdir(ctx, repoDir.Ino, "subdir", 0o755)
		if err != nil {
			t.Fatalf("Mkdir subdir: %v", err)
		}
		mustWriteFile(t, remote, dirDst.Ino, "inside.txt", []byte("keep-dir"))
		mustWriteFile(t, l, nmDir.Ino, "src.txt", []byte("file-over-dir"))

		err = l.Rename(ctx, nmDir.Ino, "src.txt", repoDir.Ino, "subdir", 0)
		if !errors.Is(err, inofs.ErrIsDir) {
			t.Fatalf("Rename file over remote dir err = %v, want ErrIsDir", err)
		}
		if inside, lerr := remote.Lookup(ctx, dirDst.Ino, "inside.txt"); lerr != nil || string(mustReadFile(t, remote, inside.Ino)) != "keep-dir" {
			t.Fatalf("remote directory damaged: attr=%+v err=%v", inside, lerr)
		}
		assertNoRenameTempFiles(t, remote, repoDir.Ino)
	})

	t.Run("RenameNoReplace enforces ErrExist and cleans up temp file on TOCTOU", func(t *testing.T) {
		ctx, remote, l, repoDir, nmDir, _ := setupAtomicRenameFixture(t)
		mustWriteFile(t, l, nmDir.Ino, "src.txt", []byte("new-local-content"))

		// High-level Rename rejects upfront without touching remote.
		if err := l.Rename(ctx, nmDir.Ino, "src.txt", repoDir.Ino, "target.txt", inofs.RenameNoReplace); !errors.Is(err, inofs.ErrExist) {
			t.Fatalf("Rename(RenameNoReplace) err = %v, want ErrExist", err)
		}
		assertRemoteTargetIntact(t, remote, repoDir.Ino, "original-remote-content")
		if len(remote.createdNames) != 0 {
			t.Fatalf("upfront RenameNoReplace should not stage temp file: %v", remote.createdNames)
		}

		// Even if destination appeared concurrently between Lookup and Rename,
		// copyLocalLeafToRemote passes RenameNoReplace to Inner.Rename and removes its temp file.
		info, err := l.overlay.Lstat("/repo/node_modules/src.txt")
		if err != nil {
			t.Fatalf("Lstat: %v", err)
		}
		if err := l.copyLocalLeafToRemote(ctx, l.overlay, "/repo/node_modules/src.txt", repoDir.Ino, "target.txt", info, inofs.RenameNoReplace); !errors.Is(err, inofs.ErrExist) {
			t.Fatalf("copyLocalLeafToRemote(RenameNoReplace) err = %v, want ErrExist", err)
		}
		assertRemoteTargetIntact(t, remote, repoDir.Ino, "original-remote-content")
	})
}

func TestLocalToRemoteAtomicReplaceHappyPath(t *testing.T) {
	t.Run("replace regular file preserves mode and mtime", func(t *testing.T) {
		ctx, remote, l, repoDir, nmDir, _ := setupAtomicRenameFixture(t)
		srcAttr := mustWriteFile(t, l, nmDir.Ino, "src.txt", []byte("replacement-bytes"))
		wantMode := uint32(0o751)
		wantMtime := time.Unix(1712345678, 0).UTC()
		if _, err := l.SetAttr(ctx, srcAttr.Ino, inofs.SetAttrRequest{
			Mode:  &wantMode,
			Mtime: &wantMtime,
		}); err != nil {
			t.Fatalf("SetAttr src: %v", err)
		}

		if err := l.Rename(ctx, nmDir.Ino, "src.txt", repoDir.Ino, "target.txt", 0); err != nil {
			t.Fatalf("Rename: %v", err)
		}
		if remote.hasUnlinked("target.txt") {
			t.Fatal("target.txt should be replaced atomically via Rename, never pre-unlinked")
		}
		if _, err := l.Lookup(ctx, nmDir.Ino, "src.txt"); !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("local source still exists after rename: %v", err)
		}
		attr, err := remote.Lookup(ctx, repoDir.Ino, "target.txt")
		if err != nil {
			t.Fatalf("Lookup target.txt: %v", err)
		}
		if got := string(mustReadFile(t, remote, attr.Ino)); got != "replacement-bytes" {
			t.Fatalf("replaced content = %q, want %q", got, "replacement-bytes")
		}
		if attr.Mode&0o777 != wantMode {
			t.Fatalf("replaced mode = %o, want %o", attr.Mode&0o777, wantMode)
		}
		if attr.Mtime.Unix() != wantMtime.Unix() {
			t.Fatalf("replaced mtime = %d, want %d", attr.Mtime.Unix(), wantMtime.Unix())
		}
		assertNoRenameTempFiles(t, remote, repoDir.Ino)
	})

	t.Run("replace existing remote file with local symlink", func(t *testing.T) {
		ctx, remote, l, repoDir, nmDir, _ := setupAtomicRenameFixture(t)
		if _, err := l.Symlink(ctx, nmDir.Ino, "src-link", "../other.txt"); err != nil {
			t.Fatalf("Symlink: %v", err)
		}

		if err := l.Rename(ctx, nmDir.Ino, "src-link", repoDir.Ino, "target.txt", 0); err != nil {
			t.Fatalf("Rename symlink: %v", err)
		}
		if remote.hasUnlinked("target.txt") {
			t.Fatal("target.txt should be replaced atomically via Rename, never pre-unlinked")
		}
		if _, err := l.Lookup(ctx, nmDir.Ino, "src-link"); !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("local symlink still exists after rename: %v", err)
		}
		attr, err := remote.Lookup(ctx, repoDir.Ino, "target.txt")
		if err != nil {
			t.Fatalf("Lookup target.txt: %v", err)
		}
		if attr.Kind != inofs.KindSymlink {
			t.Fatalf("replaced kind = %v, want symlink", attr.Kind)
		}
		target, err := remote.ReadLink(ctx, attr.Ino)
		if err != nil || target != "../other.txt" {
			t.Fatalf("ReadLink = (%q, %v), want ../other.txt", target, err)
		}
		assertNoRenameTempFiles(t, remote, repoDir.Ino)
	})
}

type barrierSpyFS struct {
	*inofs.MemFS

	mu             sync.Mutex
	events         []string
	createdTmpIno  uint64
	createdTmpName string
	syncRemoteIno  uint64
	fsyncIno       uint64
	fsyncDataSync  bool
	renameCalls    int
	unlinkedNames  []string
	failSyncRemote error
	failFsync      error
}

func newBarrierSpyFS() *barrierSpyFS {
	return &barrierSpyFS{MemFS: inofs.NewMemFS()}
}

func (s *barrierSpyFS) record(ev string) {
	s.mu.Lock()
	s.events = append(s.events, ev)
	s.mu.Unlock()
}

func (s *barrierSpyFS) Create(ctx context.Context, parent uint64, name string, mode, flags uint32) (inofs.Attr, inofs.File, error) {
	attr, f, err := s.MemFS.Create(ctx, parent, name, mode, flags)
	if err != nil {
		return inofs.Attr{}, nil, err
	}
	s.mu.Lock()
	if strings.HasPrefix(name, remoteRenameTempPrefix) {
		s.createdTmpIno = attr.Ino
		s.createdTmpName = name
		s.events = append(s.events, "Create")
	}
	s.mu.Unlock()
	return attr, &barrierSpyFile{File: f, spy: s, track: strings.HasPrefix(name, remoteRenameTempPrefix)}, nil
}

func (s *barrierSpyFS) SetAttr(ctx context.Context, ino uint64, req inofs.SetAttrRequest) (inofs.Attr, error) {
	s.mu.Lock()
	if ino == s.createdTmpIno && ino != 0 {
		s.events = append(s.events, "SetAttr")
	}
	s.mu.Unlock()
	return s.MemFS.SetAttr(ctx, ino, req)
}

func (s *barrierSpyFS) Fsync(ctx context.Context, ino uint64, dataSync bool) error {
	s.mu.Lock()
	if ino == s.createdTmpIno && ino != 0 {
		s.events = append(s.events, "Fsync")
		s.fsyncIno = ino
		s.fsyncDataSync = dataSync
	}
	err := s.failFsync
	s.mu.Unlock()
	if err != nil {
		return err
	}
	return s.MemFS.Fsync(ctx, ino, dataSync)
}

func (s *barrierSpyFS) Rename(ctx context.Context, oldParent uint64, oldName string, newParent uint64, newName string, flags uint32) error {
	s.mu.Lock()
	s.events = append(s.events, "Rename")
	s.renameCalls++
	s.mu.Unlock()
	return s.MemFS.Rename(ctx, oldParent, oldName, newParent, newName, flags)
}

func (s *barrierSpyFS) Unlink(ctx context.Context, parent uint64, name string) error {
	s.mu.Lock()
	s.unlinkedNames = append(s.unlinkedNames, name)
	s.events = append(s.events, "Unlink:"+name)
	s.mu.Unlock()
	return s.MemFS.Unlink(ctx, parent, name)
}

func (s *barrierSpyFS) hasUnlinked(name string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, n := range s.unlinkedNames {
		if n == name {
			return true
		}
	}
	return false
}

func (s *barrierSpyFS) eventIndex(want string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, ev := range s.events {
		if ev == want {
			return i
		}
	}
	return -1
}

type barrierSpyFile struct {
	inofs.File
	spy   *barrierSpyFS
	track bool
}

func (f *barrierSpyFile) WriteAt(ctx context.Context, off int64, data []byte) (int, error) {
	if f.track {
		f.spy.record("WriteAt")
	}
	return f.File.WriteAt(ctx, off, data)
}

func (f *barrierSpyFile) Flush(ctx context.Context) error {
	if f.track {
		f.spy.record("Flush")
	}
	return f.File.Flush(ctx)
}

func (f *barrierSpyFile) Release(ctx context.Context) error {
	if f.track {
		f.spy.record("Release")
	}
	return f.File.Release(ctx)
}

type remoteSyncerSpyFS struct {
	*barrierSpyFS
}

var _ inofs.RemoteSyncer = (*remoteSyncerSpyFS)(nil)

func (s *remoteSyncerSpyFS) SyncRemote(_ context.Context, ino uint64) error {
	s.mu.Lock()
	s.events = append(s.events, "SyncRemote")
	s.syncRemoteIno = ino
	err := s.failSyncRemote
	s.mu.Unlock()
	return err
}

func TestLocalToRemoteAtomicReplaceSyncRemoteBarrier(t *testing.T) {
	ctx := context.Background()

	setupWithInner := func(t *testing.T, inner inofs.Filesystem, underlying inofs.Filesystem) (*FS, inofs.Attr, inofs.Attr) {
		t.Helper()
		l := mustNewLocalize(t, inner, Config{
			LocalRoot:            t.TempDir(),
			Profile:              "coding-agent",
			ApplyBuiltinDefaults: true,
		})
		repoDir, err := l.Mkdir(ctx, inofs.RootIno, "repo", 0o755)
		if err != nil {
			t.Fatalf("Mkdir repo: %v", err)
		}
		nmDir, err := l.Mkdir(ctx, repoDir.Ino, "node_modules", 0o755)
		if err != nil {
			t.Fatalf("Mkdir node_modules: %v", err)
		}
		mustWriteFile(t, underlying, repoDir.Ino, "target.txt", []byte("old"))
		mustWriteFile(t, l, nmDir.Ino, "src.txt", []byte("new"))
		return l, repoDir, nmDir
	}

	assertBarrierOrdering := func(t *testing.T, spy *barrierSpyFS, barrierEvent string) {
		t.Helper()
		idxWrite := spy.eventIndex("WriteAt")
		idxFlush := spy.eventIndex("Flush")
		idxRelease := spy.eventIndex("Release")
		idxSetAttr := spy.eventIndex("SetAttr")
		idxBarrier := spy.eventIndex(barrierEvent)
		idxRename := spy.eventIndex("Rename")
		if idxWrite < 0 || idxFlush < 0 || idxRelease < 0 || idxSetAttr < 0 || idxBarrier < 0 || idxRename < 0 {
			t.Fatalf("missing expected lifecycle events (barrier=%s): %v", barrierEvent, spy.events)
		}
		if idxWrite >= idxFlush || idxFlush >= idxRelease || idxRelease >= idxSetAttr || idxSetAttr >= idxBarrier || idxBarrier >= idxRename {
			t.Fatalf("unexpected barrier ordering: events=%v", spy.events)
		}
	}

	t.Run("RemoteSyncer called strictly after WriteAt/Flush/Release/SetAttr and before Rename", func(t *testing.T) {
		spy := &remoteSyncerSpyFS{barrierSpyFS: newBarrierSpyFS()}
		l, repoDir, nmDir := setupWithInner(t, spy, spy)

		if err := l.Rename(ctx, nmDir.Ino, "src.txt", repoDir.Ino, "target.txt", 0); err != nil {
			t.Fatalf("Rename: %v", err)
		}
		assertBarrierOrdering(t, spy.barrierSpyFS, "SyncRemote")
		if spy.syncRemoteIno == 0 || spy.syncRemoteIno != spy.createdTmpIno {
			t.Fatalf("SyncRemote ino = %d, want tmp ino %d", spy.syncRemoteIno, spy.createdTmpIno)
		}
		if spy.eventIndex("Fsync") != -1 {
			t.Fatalf("Fsync should not be called when RemoteSyncer is present: events=%v", spy.events)
		}
		attr, err := spy.Lookup(ctx, repoDir.Ino, "target.txt")
		if err != nil {
			t.Fatalf("Lookup target.txt: %v", err)
		}
		if got := string(mustReadFile(t, spy, attr.Ino)); got != "new" {
			t.Fatalf("target.txt = %q, want %q", got, "new")
		}
		if _, err := l.Lookup(ctx, nmDir.Ino, "src.txt"); !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("local source still exists after rename: %v", err)
		}
		assertNoRenameTempFiles(t, spy, repoDir.Ino)
	})

	t.Run("RemoteSyncer discovered through BaseFS middleware wrapper", func(t *testing.T) {
		spy := &remoteSyncerSpyFS{barrierSpyFS: newBarrierSpyFS()}
		wrapped := &inofs.BaseFS{Inner: spy}
		l, repoDir, nmDir := setupWithInner(t, wrapped, spy)

		if err := l.Rename(ctx, nmDir.Ino, "src.txt", repoDir.Ino, "target.txt", 0); err != nil {
			t.Fatalf("Rename: %v", err)
		}
		assertBarrierOrdering(t, spy.barrierSpyFS, "SyncRemote")
		if spy.syncRemoteIno == 0 || spy.syncRemoteIno != spy.createdTmpIno {
			t.Fatalf("SyncRemote ino = %d, want tmp ino %d", spy.syncRemoteIno, spy.createdTmpIno)
		}
	})

	t.Run("SyncRemote failure aborts Rename, cleans up tmp, preserves remote target and local source", func(t *testing.T) {
		injectedErr := errors.New("remote sync barrier failed")
		spy := &remoteSyncerSpyFS{barrierSpyFS: newBarrierSpyFS()}
		l, repoDir, nmDir := setupWithInner(t, spy, spy)
		spy.failSyncRemote = injectedErr

		err := l.Rename(ctx, nmDir.Ino, "src.txt", repoDir.Ino, "target.txt", 0)
		if !errors.Is(err, injectedErr) {
			t.Fatalf("Rename err = %v, want %v", err, injectedErr)
		}
		if spy.renameCalls != 0 {
			t.Fatalf("Inner.Rename must not be called when SyncRemote fails: calls=%d events=%v", spy.renameCalls, spy.events)
		}
		if spy.createdTmpName == "" || !spy.hasUnlinked(spy.createdTmpName) {
			t.Fatalf("temp file %q was not cleaned up: unlinked=%v", spy.createdTmpName, spy.unlinkedNames)
		}
		if spy.hasUnlinked("target.txt") {
			t.Fatal("original remote target.txt must never be unlinked on SyncRemote failure")
		}
		assertNoRenameTempFiles(t, spy, repoDir.Ino)

		remoteDst, err := spy.Lookup(ctx, repoDir.Ino, "target.txt")
		if err != nil {
			t.Fatalf("Lookup remote target.txt: %v", err)
		}
		if got := string(mustReadFile(t, spy, remoteDst.Ino)); got != "old" {
			t.Fatalf("remote target.txt = %q, want %q", got, "old")
		}
		localSrc, err := l.Lookup(ctx, nmDir.Ino, "src.txt")
		if err != nil {
			t.Fatalf("local source src.txt lost after SyncRemote failure: %v", err)
		}
		if got := string(mustReadFile(t, l, localSrc.Ino)); got != "new" {
			t.Fatalf("local source src.txt = %q, want %q", got, "new")
		}
	})

	t.Run("fallback Fsync barrier when Inner has no RemoteSyncer", func(t *testing.T) {
		spy := newBarrierSpyFS()
		l, repoDir, nmDir := setupWithInner(t, spy, spy)

		if err := l.Rename(ctx, nmDir.Ino, "src.txt", repoDir.Ino, "target.txt", 0); err != nil {
			t.Fatalf("Rename: %v", err)
		}
		assertBarrierOrdering(t, spy, "Fsync")
		if spy.fsyncIno == 0 || spy.fsyncIno != spy.createdTmpIno || spy.fsyncDataSync {
			t.Fatalf("Fsync args = (ino=%d, dataSync=%v), want (ino=%d, dataSync=false)",
				spy.fsyncIno, spy.fsyncDataSync, spy.createdTmpIno)
		}
		assertNoRenameTempFiles(t, spy, repoDir.Ino)
	})

	t.Run("fallback Fsync ErrNoSys is tolerated", func(t *testing.T) {
		spy := newBarrierSpyFS()
		l, repoDir, nmDir := setupWithInner(t, spy, spy)
		spy.failFsync = inofs.ErrNoSys

		if err := l.Rename(ctx, nmDir.Ino, "src.txt", repoDir.Ino, "target.txt", 0); err != nil {
			t.Fatalf("Rename with Fsync=ErrNoSys: %v", err)
		}
		assertBarrierOrdering(t, spy, "Fsync")
		attr, err := spy.Lookup(ctx, repoDir.Ino, "target.txt")
		if err != nil || string(mustReadFile(t, spy, attr.Ino)) != "new" {
			t.Fatalf("target.txt after ErrNoSys Fsync = (%+v, %v)", attr, err)
		}
	})

	t.Run("fallback Fsync failure aborts Rename and preserves both planes", func(t *testing.T) {
		injectedErr := errors.New("fsync barrier failed")
		spy := newBarrierSpyFS()
		l, repoDir, nmDir := setupWithInner(t, spy, spy)
		spy.failFsync = injectedErr

		err := l.Rename(ctx, nmDir.Ino, "src.txt", repoDir.Ino, "target.txt", 0)
		if !errors.Is(err, injectedErr) {
			t.Fatalf("Rename err = %v, want %v", err, injectedErr)
		}
		if spy.renameCalls != 0 {
			t.Fatalf("Inner.Rename must not be called when Fsync fails: calls=%d", spy.renameCalls)
		}
		assertNoRenameTempFiles(t, spy, repoDir.Ino)
		remoteDst, err := spy.Lookup(ctx, repoDir.Ino, "target.txt")
		if err != nil || string(mustReadFile(t, spy, remoteDst.Ino)) != "old" {
			t.Fatalf("remote target damaged after Fsync failure: attr=%+v err=%v", remoteDst, err)
		}
		localSrc, err := l.Lookup(ctx, nmDir.Ino, "src.txt")
		if err != nil || string(mustReadFile(t, l, localSrc.Ino)) != "new" {
			t.Fatalf("local source damaged after Fsync failure: attr=%+v err=%v", localSrc, err)
		}
	})
}
