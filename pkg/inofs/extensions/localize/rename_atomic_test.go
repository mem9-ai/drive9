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

func setupAtomicRenameFixture(t *testing.T) (context.Context, *faultyRemoteFS, *LocalizeFS, inofs.Attr, inofs.Attr, string) {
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
