package localize

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* Test Helpers */

type countingFS struct {
	*inofs.MemFS
	ops atomic.Int64
}

func newCountingFS() *countingFS {
	return &countingFS{MemFS: inofs.NewMemFS()}
}

func (c *countingFS) resetCount()  { c.ops.Store(0) }
func (c *countingFS) count() int64 { return c.ops.Load() }

func (c *countingFS) Lookup(ctx context.Context, parent uint64, name string) (inofs.Attr, error) {
	c.ops.Add(1)
	return c.MemFS.Lookup(ctx, parent, name)
}

func (c *countingFS) GetAttr(ctx context.Context, ino uint64) (inofs.Attr, error) {
	c.ops.Add(1)
	return c.MemFS.GetAttr(ctx, ino)
}

func (c *countingFS) ReadDir(ctx context.Context, ino uint64) ([]inofs.DirEntry, error) {
	c.ops.Add(1)
	return c.MemFS.ReadDir(ctx, ino)
}

func (c *countingFS) Create(ctx context.Context, parent uint64, name string, mode uint32, flags uint32) (inofs.Attr, inofs.File, error) {
	c.ops.Add(1)
	return c.MemFS.Create(ctx, parent, name, mode, flags)
}

func (c *countingFS) Mkdir(ctx context.Context, parent uint64, name string, mode uint32) (inofs.Attr, error) {
	c.ops.Add(1)
	return c.MemFS.Mkdir(ctx, parent, name, mode)
}

func (c *countingFS) ReadAt(ctx context.Context, ino uint64, off int64, dst []byte) (int, error) {
	c.ops.Add(1)
	return c.MemFS.ReadAt(ctx, ino, off, dst)
}

func (c *countingFS) WriteAt(ctx context.Context, ino uint64, off int64, data []byte) (int, error) {
	c.ops.Add(1)
	return c.MemFS.WriteAt(ctx, ino, off, data)
}

type specialRecordingFS struct {
	*inofs.MemFS
	mknodCalls int
	lastName   string
}

func (s *specialRecordingFS) Mknod(_ context.Context, parent uint64, name string, mode uint32, rdev uint32) (inofs.Attr, error) {
	s.mknodCalls++
	s.lastName = name
	return inofs.Attr{
		Ino:   9001,
		Kind:  inofs.KindFromMode(mode),
		Mode:  mode & 0o7777,
		Nlink: 1,
		Rdev:  rdev,
	}, nil
}

func mustNewLocalize(t *testing.T, inner inofs.Filesystem, cfg Config) *FS {
	t.Helper()
	if cfg.FreeRatio == 0 {
		cfg.FreeRatio = -1
	}
	l, err := New(inner, cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() {
		_ = l.Stop(context.Background())
	})
	return l
}

func mustWriteFile(t *testing.T, fs inofs.Filesystem, parent uint64, name string, content []byte) inofs.Attr {
	t.Helper()
	ctx := context.Background()
	attr, f, err := fs.Create(ctx, parent, name, 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_TRUNC))
	if err != nil {
		t.Fatalf("Create(%s): %v", name, err)
	}
	if len(content) > 0 {
		n, werr := f.WriteAt(ctx, 0, content)
		if werr != nil || n != len(content) {
			_ = f.Release(ctx)
			t.Fatalf("WriteAt(%s): n=%d err=%v", name, n, werr)
		}
	}
	if err := f.Flush(ctx); err != nil {
		_ = f.Release(ctx)
		t.Fatalf("Flush(%s): %v", name, err)
	}
	if err := f.Release(ctx); err != nil {
		t.Fatalf("Release(%s): %v", name, err)
	}
	updated, err := fs.GetAttr(ctx, attr.Ino)
	if err != nil {
		t.Fatalf("GetAttr(%s): %v", name, err)
	}
	return updated
}

func mustReadFile(t *testing.T, fs inofs.Filesystem, ino uint64) []byte {
	t.Helper()
	ctx := context.Background()
	attr, err := fs.GetAttr(ctx, ino)
	if err != nil {
		t.Fatalf("GetAttr(%d): %v", ino, err)
	}
	buf := make([]byte, attr.Size+16)
	n, err := fs.ReadAt(ctx, ino, 0, buf)
	if err != nil {
		t.Fatalf("ReadAt(%d): %v", ino, err)
	}
	return buf[:n]
}

/* 1. Inode Bit Partition */

func TestInodeBitPartitionDisjoint(t *testing.T) {
	if LocalInoBit != uint64(1)<<59 {
		t.Fatalf("LocalInoBit = %#x, want 1<<59", LocalInoBit)
	}
	const (
		gitInoBit       uint64 = 1 << 58
		posixSpecialBit uint64 = 1 << 60
		wbTempBit       uint64 = 1 << 62
	)
	if IsLocalIno(inofs.RootIno) || IsLocalIno(gitInoBit|1) || IsLocalIno(posixSpecialBit|1) || IsLocalIno(wbTempBit|1) {
		t.Fatal("LocalInoBit overlaps another inode partition")
	}
	overlayIno := LocalInoBit | 42
	transientIno := LocalInoBit | transientInoSubBit | 42
	if !IsLocalIno(overlayIno) || IsTransientIno(overlayIno) {
		t.Fatalf("overlay ino classification mismatch: %#x", overlayIno)
	}
	if !IsLocalIno(transientIno) || !IsTransientIno(transientIno) {
		t.Fatalf("transient ino classification mismatch: %#x", transientIno)
	}
	if transientIno >= posixSpecialBit {
		t.Fatalf("transient ino %#x spilled into posix partition", transientIno)
	}
}

/* 2. Policy & Built-in Defaults Parity */

func TestPolicyProfilesAndPrecedence(t *testing.T) {
	for _, profile := range []string{"coding-agent", "coding-agent-extent", "portable"} {
		p := NewPolicy(profile, nil, nil, nil, true)
		if !p.Enabled() {
			t.Fatalf("profile %q with ApplyBuiltinDefaults=true should be enabled", profile)
		}
		if got := p.Classify("/repo/node_modules/pkg/index.js", nil, false); got != LayerLocalOnly {
			t.Fatalf("profile %q node_modules = %v, want local", profile, got)
		}
		if got := p.Classify("/repo/.venv/bin/python", nil, false); got != LayerLocalOnly {
			t.Fatalf("profile %q .venv = %v, want local", profile, got)
		}
		if got := p.Classify("/repo/target/debug/app", nil, false); got != LayerLocalOnly {
			t.Fatalf("profile %q target (nil oracle) = %v, want local", profile, got)
		}
		deny := GitIgnoreOracle(func(string, bool) (bool, bool) { return false, true })
		if got := p.Classify("/repo/target/debug/app", deny, false); got != LayerRemotePersistent {
			t.Fatalf("profile %q denied target = %v, want remote", profile, got)
		}
		if got := p.Classify("/repo/node_modules/pkg/index.js", deny, false); got != LayerLocalOnly {
			t.Fatalf("profile %q node_modules must not be demoted by gitignore oracle", profile)
		}
		if got := p.Classify("/repo/src/main.go", nil, false); got != LayerRemotePersistent {
			t.Fatalf("profile %q src/main.go = %v, want remote", profile, got)
		}
	}

	// ApplyBuiltinDefaults=false must not silently inject builtins.
	pOff := NewPolicy("coding-agent", nil, nil, nil, false)
	if pOff.Enabled() {
		t.Fatal("coding-agent without patterns and ApplyBuiltinDefaults=false must stay disabled")
	}

	// Disabled profiles without explicit lists stay disabled.
	for _, profile := range []string{"", "none", "interactive", "extent"} {
		p := NewPolicy(profile, nil, nil, nil, true)
		if p.Enabled() {
			t.Fatalf("profile %q must not enable local routing by default", profile)
		}
	}

	// RemoteOnlyPatterns wins over both localOnly and localGitignoreAware.
	pOverride := NewPolicy("coding-agent", nil, nil, []string{"**/node_modules/keep/**", "**/target/keep/**"}, true)
	if got := pOverride.Classify("/repo/node_modules/keep/x.js", nil, false); got != LayerRemotePersistent {
		t.Fatalf("remoteOnly carve-out failed for node_modules/keep: %v", got)
	}
	if got := pOverride.Classify("/repo/target/keep/x.rs", nil, false); got != LayerRemotePersistent {
		t.Fatalf("remoteOnly carve-out failed for target/keep: %v", got)
	}
	if got := pOverride.Classify("/repo/node_modules/other/x.js", nil, false); got != LayerLocalOnly {
		t.Fatalf("non-carved node_modules should remain local: %v", got)
	}

	// Surrounding whitespace in runtime paths is significant.
	pWS := NewPolicy("", []string{"**/node_modules/**"}, nil, nil, false)
	if got := pWS.Classify("/repo/node_modules /x.js", nil, false); got != LayerRemotePersistent {
		t.Fatalf("trailing space in segment must not match node_modules: %v", got)
	}
}

/* 3. Coding-Agent Defaults + .gitignore Gate + Live Invalidation */

func TestCodingAgentDefaultsAndGitignoreGate(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	localRoot := t.TempDir()

	l := mustNewLocalize(t, mem, Config{
		LocalRoot:            localRoot,
		Profile:              "coding-agent",
		ApplyBuiltinDefaults: true,
		RemoteOnlyPatterns:   []string{"**/node_modules/keep/**"},
	})

	repoAttr, err := l.Mkdir(ctx, inofs.RootIno, "repo", 0o755)
	if err != nil {
		t.Fatalf("Mkdir repo: %v", err)
	}
	if IsLocalIno(repoAttr.Ino) {
		t.Fatalf("repo dir should be remote, got %#x", repoAttr.Ino)
	}

	// node_modules and .venv route to local overlay on host disk.
	nmAttr, err := l.Mkdir(ctx, repoAttr.Ino, "node_modules", 0o755)
	if err != nil {
		t.Fatalf("Mkdir node_modules: %v", err)
	}
	if !IsLocalIno(nmAttr.Ino) {
		t.Fatalf("node_modules should have LocalInoBit, got %#x", nmAttr.Ino)
	}
	jsAttr := mustWriteFile(t, l, nmAttr.Ino, "index.js", []byte("export default 1;\n"))
	if !IsLocalIno(jsAttr.Ino) {
		t.Fatalf("node_modules/index.js should be local, got %#x", jsAttr.Ino)
	}
	if _, err := mem.Lookup(ctx, repoAttr.Ino, "node_modules"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("node_modules leaked to MemFS: %v", err)
	}
	hostFile := filepath.Join(localRoot, "overlay", "repo", "node_modules", "index.js")
	if data, err := os.ReadFile(hostFile); err != nil || string(data) != "export default 1;\n" {
		t.Fatalf("host overlay file = (%q, %v), want exact payload", string(data), err)
	}

	venvAttr, err := l.Mkdir(ctx, repoAttr.Ino, ".venv", 0o755)
	if err != nil || !IsLocalIno(venvAttr.Ino) {
		t.Fatalf("Mkdir .venv: attr=%+v err=%v", venvAttr, err)
	}

	// Without .git, gitignore-gated target stays local (unverified -> keep local).
	targetNoGit, err := l.Mkdir(ctx, repoAttr.Ino, "target", 0o755)
	if err != nil || !IsLocalIno(targetNoGit.Ino) {
		t.Fatalf("target without .git should be local: attr=%+v err=%v", targetNoGit, err)
	}
	if err := l.Rmdir(ctx, repoAttr.Ino, "target"); err != nil {
		t.Fatalf("Rmdir target: %v", err)
	}

	// Add .git and an empty .gitignore -> target is now VERIFIED NOT ignored, so it routes REMOTE!
	if _, err := l.Mkdir(ctx, repoAttr.Ino, ".git", 0o755); err != nil {
		t.Fatalf("Mkdir .git: %v", err)
	}
	igAttr := mustWriteFile(t, l, repoAttr.Ino, ".gitignore", []byte("dist/\n"))

	targetRemote, err := l.Mkdir(ctx, repoAttr.Ino, "target", 0o755)
	if err != nil {
		t.Fatalf("Mkdir tracked target: %v", err)
	}
	if IsLocalIno(targetRemote.Ino) {
		t.Fatalf("non-gitignored target must stay remote, got local %#x", targetRemote.Ino)
	}
	if err := l.Rmdir(ctx, repoAttr.Ino, "target"); err != nil {
		t.Fatalf("Rmdir remote target: %v", err)
	}

	// Update .gitignore through FS (testing live cache invalidation) to ignore target/.
	igFile, err := l.Open(ctx, igAttr.Ino, uint32(os.O_RDWR|os.O_TRUNC))
	if err != nil {
		t.Fatalf("Open .gitignore: %v", err)
	}
	if _, err := igFile.WriteAt(ctx, 0, []byte("target/\n")); err != nil {
		t.Fatalf("WriteAt .gitignore: %v", err)
	}
	if err := igFile.Release(ctx); err != nil {
		t.Fatalf("Release .gitignore: %v", err)
	}

	// Now target/ AND descendants target/debug/app MUST route local!
	targetLocal, err := l.Mkdir(ctx, repoAttr.Ino, "target", 0o755)
	if err != nil {
		t.Fatalf("Mkdir ignored target: %v", err)
	}
	if !IsLocalIno(targetLocal.Ino) {
		t.Fatalf("gitignored target must route local, got %#x", targetLocal.Ino)
	}
	debugDir, err := l.Mkdir(ctx, targetLocal.Ino, "debug", 0o755)
	if err != nil || !IsLocalIno(debugDir.Ino) {
		t.Fatalf("target/debug: attr=%+v err=%v", debugDir, err)
	}
	appAttr := mustWriteFile(t, l, debugDir.Ino, "app", []byte("elf-binary"))
	if !IsLocalIno(appAttr.Ino) {
		t.Fatalf("target/debug/app should be local, got %#x", appAttr.Ino)
	}

	// Unlinking .gitignore invalidates cache immediately: a fresh target2 check
	// would see empty rules. Verify reserved /.drive9 never routes local.
	d9Dir, err := l.Mkdir(ctx, inofs.RootIno, ".drive9", 0o755)
	if err != nil || IsLocalIno(d9Dir.Ino) {
		t.Fatalf(".drive9 must stay remote: attr=%+v err=%v", d9Dir, err)
	}
	d9NM, err := l.Mkdir(ctx, d9Dir.Ino, "node_modules", 0o755)
	if err != nil || IsLocalIno(d9NM.Ino) {
		t.Fatalf("/.drive9/node_modules must stay remote: attr=%+v err=%v", d9NM, err)
	}
}

/* 4. DeclarativeLocal (.git Workspace) + Zero Remote RPCs */

func TestDeclarativeLocalGitRouting(t *testing.T) {
	ctx := context.Background()
	counter := newCountingFS()
	localRoot := t.TempDir()

	l := mustNewLocalize(t, counter, Config{
		LocalRoot:            localRoot,
		Profile:              "coding-agent",
		ApplyBuiltinDefaults: true,
		DeclarativeLocal: func(_ context.Context, viewPath string) bool {
			return viewPath == "/repo/.git" || strings.HasPrefix(viewPath, "/repo/.git/")
		},
	})

	repoAttr, err := l.Mkdir(ctx, inofs.RootIno, "repo", 0o755)
	if err != nil {
		t.Fatalf("Mkdir repo: %v", err)
	}
	mustWriteFile(t, l, repoAttr.Ino, "main.go", []byte("package main\n"))

	counter.resetCount()

	// Everything under /repo/.git must route 100% locally with ZERO remote RPCs!
	gitDir, err := l.Mkdir(ctx, repoAttr.Ino, ".git", 0o755)
	if err != nil || !IsLocalIno(gitDir.Ino) {
		t.Fatalf("Mkdir .git: attr=%+v err=%v", gitDir, err)
	}
	headAttr := mustWriteFile(t, l, gitDir.Ino, "HEAD", []byte("ref: refs/heads/main\n"))
	if !IsLocalIno(headAttr.Ino) {
		t.Fatalf(".git/HEAD should be local, got %#x", headAttr.Ino)
	}
	objDir, err := l.Mkdir(ctx, gitDir.Ino, "objects", 0o755)
	if err != nil || !IsLocalIno(objDir.Ino) {
		t.Fatalf("Mkdir .git/objects: attr=%+v err=%v", objDir, err)
	}
	abDir, err := l.Mkdir(ctx, objDir.Ino, "ab", 0o755)
	if err != nil || !IsLocalIno(abDir.Ino) {
		t.Fatalf("Mkdir .git/objects/ab: attr=%+v err=%v", abDir, err)
	}
	blobAttr := mustWriteFile(t, l, abDir.Ino, "cdef01", []byte("zlib-object"))
	if !IsLocalIno(blobAttr.Ino) {
		t.Fatalf(".git/objects/ab/cdef01 should be local, got %#x", blobAttr.Ino)
	}
	if got := string(mustReadFile(t, l, headAttr.Ino)); got != "ref: refs/heads/main\n" {
		t.Fatalf(".git/HEAD content = %q", got)
	}
	if _, err := l.ReadDir(ctx, gitDir.Ino); err != nil {
		t.Fatalf("ReadDir .git: %v", err)
	}

	if ops := counter.count(); ops != 0 {
		t.Fatalf("expected 0 remote RPCs for local .git subtree, got %d", ops)
	}

	// Verify local .git/info/exclude also anchors gitignore-aware target/.
	infoDir, err := l.Mkdir(ctx, gitDir.Ino, "info", 0o755)
	if err != nil {
		t.Fatalf("Mkdir .git/info: %v", err)
	}
	mustWriteFile(t, l, infoDir.Ino, "exclude", []byte("target/\n"))

	targetAttr, err := l.Mkdir(ctx, repoAttr.Ino, "target", 0o755)
	if err != nil || !IsLocalIno(targetAttr.Ino) {
		t.Fatalf("target excluded via local .git/info/exclude should be local: attr=%+v err=%v", targetAttr, err)
	}
}

/* 5. Transient SQLite -shm Sidecar Routing */

func TestTransientSQLiteShmSidecarRouting(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	transientRoot := t.TempDir()

	l := mustNewLocalize(t, mem, Config{
		LocalRoot:            t.TempDir(),
		TransientRoot:        transientRoot,
		Profile:              "coding-agent",
		ApplyBuiltinDefaults: true,
	})

	dataDir, err := l.Mkdir(ctx, inofs.RootIno, "data", 0o755)
	if err != nil {
		t.Fatalf("Mkdir data: %v", err)
	}

	// 1. Open/Create app.db on remote MemFS.
	dbAttr, dbFile, err := l.Create(ctx, dataDir.Ino, "app.db", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("Create app.db: %v", err)
	}
	if IsLocalIno(dbAttr.Ino) {
		t.Fatalf("app.db must stay remote, got %#x", dbAttr.Ino)
	}

	// 2. While app.db is open, app.db-shm routes to the transient plane!
	if storage, err := l.SymlinkStorage(ctx, dataDir.Ino, "/data/app.db-shm"); err != nil || storage != "local-conditional" {
		t.Fatalf("transient route: %s %v", storage, err)
	}
	shmAttr, shmFile, err := l.Create(ctx, dataDir.Ino, "app.db-shm", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("Create app.db-shm: %v", err)
	}
	if !IsLocalIno(shmAttr.Ino) || !IsTransientIno(shmAttr.Ino) {
		t.Fatalf("app.db-shm should have LocalInoBit|transientInoSubBit, got %#x", shmAttr.Ino)
	}
	if _, err := mem.Lookup(ctx, dataDir.Ino, "app.db-shm"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("app.db-shm leaked to remote MemFS: %v", err)
	}
	if _, err := shmFile.WriteAt(ctx, 0, []byte("wal-index-header")); err != nil {
		t.Fatalf("WriteAt app.db-shm: %v", err)
	}

	// 3. ReadDir on /data lists BOTH remote app.db and transient app.db-shm,
	// while ReadDir on / keeps remote /data (transient scaffolding dir must not shadow).
	entries, err := l.ReadDir(ctx, dataDir.Ino)
	if err != nil {
		t.Fatalf("ReadDir /data: %v", err)
	}
	foundDB, foundSHM := false, false
	for _, e := range entries {
		switch e.Name {
		case "app.db":
			foundDB = !IsLocalIno(e.Ino)
		case "app.db-shm":
			foundSHM = IsTransientIno(e.Ino)
		}
	}
	if !foundDB || !foundSHM {
		t.Fatalf("hybrid /data listing missing entries: foundDB=%v foundSHM=%v entries=%+v", foundDB, foundSHM, entries)
	}
	rootEntries, err := l.ReadDir(ctx, inofs.RootIno)
	if err != nil {
		t.Fatalf("ReadDir /: %v", err)
	}
	for _, e := range rootEntries {
		if e.Name == "data" && IsLocalIno(e.Ino) {
			t.Fatalf("transient scaffolding shadowed remote /data dir: %#x", e.Ino)
		}
	}

	// 4. SQLite unlinks app.db-shm while still open and kernel flushes mtime.
	if err := l.Unlink(ctx, dataDir.Ino, "app.db-shm"); err != nil {
		t.Fatalf("Unlink app.db-shm: %v", err)
	}
	now := time.Now()
	if _, err := l.SetAttr(ctx, shmAttr.Ino, inofs.SetAttrRequest{Mtime: &now}); err != nil {
		t.Fatalf("post-unlink SetAttr on open -shm failed: %v", err)
	}
	if err := shmFile.Release(ctx); err != nil {
		t.Fatalf("Release app.db-shm: %v", err)
	}
	if err := dbFile.Release(ctx); err != nil {
		t.Fatalf("Release app.db: %v", err)
	}

	// After both close and -shm unlinked, transient parent dirs were pruned and
	// ViewSwitchRefusal allows switching!
	if reason, n := l.ViewSwitchRefusal(); n != 0 || reason != "" {
		t.Fatalf("ViewSwitchRefusal after clean SQLite close = (%q, %d), want empty", reason, n)
	}

	// 5. Reopen existing remote app.db via Lookup + Open -> app.db-shm routes transient again!
	lookedDB, err := l.Lookup(ctx, dataDir.Ino, "app.db")
	if err != nil {
		t.Fatalf("Lookup app.db: %v", err)
	}
	reopenedDB, err := l.Open(ctx, lookedDB.Ino, uint32(os.O_RDWR))
	if err != nil {
		t.Fatalf("Open app.db: %v", err)
	}
	shm2Attr, shm2File, err := l.Create(ctx, dataDir.Ino, "app.db-shm", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("Create app.db-shm after reopen: %v", err)
	}
	if !IsTransientIno(shm2Attr.Ino) {
		t.Fatalf("app.db-shm after Lookup+Open should be transient, got %#x", shm2Attr.Ino)
	}
	_ = shm2File.Release(ctx)
	_ = l.Unlink(ctx, dataDir.Ino, "app.db-shm")
	_ = reopenedDB.Release(ctx)

	// 6. Verify *.sqlite3-shm works via -wal parent tracking too.
	walAttr, walFile, err := l.Create(ctx, dataDir.Ino, "store.sqlite3-wal", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil || IsLocalIno(walAttr.Ino) {
		t.Fatalf("Create store.sqlite3-wal: attr=%+v err=%v", walAttr, err)
	}
	s3Shm, s3File, err := l.Create(ctx, dataDir.Ino, "store.sqlite3-shm", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil || !IsTransientIno(s3Shm.Ino) {
		t.Fatalf("Create store.sqlite3-shm via -wal: attr=%+v err=%v", s3Shm, err)
	}
	_ = s3File.Release(ctx)
	_ = l.Unlink(ctx, dataDir.Ino, "store.sqlite3-shm")
	_ = walFile.Release(ctx)
}

/* 6. Hybrid ReadDir Merging, Shadowing, and Directory-Only Path Cache */

func TestHybridReadDirMergeAndShadowing(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	localRoot := t.TempDir()

	// Seed remote MemFS with /repo/main.go and a stale remote /repo/node_modules/stale.js.
	repoRemote, err := mem.Mkdir(ctx, inofs.RootIno, "repo", 0o755)
	if err != nil {
		t.Fatal(err)
	}
	mainRemote := mustWriteFile(t, mem, repoRemote.Ino, "main.go", []byte("package main"))
	staleNM, err := mem.Mkdir(ctx, repoRemote.Ino, "node_modules", 0o755)
	if err != nil {
		t.Fatal(err)
	}
	mustWriteFile(t, mem, staleNM.Ino, "stale.js", []byte("stale"))

	// Seed remote staging dir holding a local-only descendant.
	stagingRemote, err := mem.Mkdir(ctx, repoRemote.Ino, "staging", 0o755)
	if err != nil {
		t.Fatal(err)
	}

	l := mustNewLocalize(t, mem, Config{
		LocalRoot:            localRoot,
		Profile:              "coding-agent",
		ApplyBuiltinDefaults: true,
	})

	repoAttr, err := l.Lookup(ctx, inofs.RootIno, "repo")
	if err != nil {
		t.Fatalf("Lookup repo: %v", err)
	}

	// Before local node_modules exists, remote node_modules MUST be shadowed!
	if _, err := l.Lookup(ctx, repoAttr.Ino, "node_modules"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("shadowed remote node_modules lookup = %v, want ErrNotFound", err)
	}
	entriesBefore, err := l.ReadDir(ctx, repoAttr.Ino)
	if err != nil {
		t.Fatalf("ReadDir repo before: %v", err)
	}
	for _, e := range entriesBefore {
		if e.Name == "node_modules" {
			t.Fatal("shadowed remote node_modules appeared in ReadDir before local creation")
		}
	}

	// Create local node_modules and a local child under /repo/staging/node_modules.
	localNM, err := l.Mkdir(ctx, repoAttr.Ino, "node_modules", 0o755)
	if err != nil || !IsLocalIno(localNM.Ino) {
		t.Fatalf("Mkdir local node_modules: %+v err=%v", localNM, err)
	}
	mustWriteFile(t, l, localNM.Ino, "fresh.js", []byte("fresh"))

	stagingAttr, err := l.Lookup(ctx, repoAttr.Ino, "staging")
	if err != nil || stagingAttr.Ino != stagingRemote.Ino {
		t.Fatalf("Lookup staging: %+v err=%v", stagingAttr, err)
	}
	stagingNM, err := l.Mkdir(ctx, stagingAttr.Ino, "node_modules", 0o755)
	if err != nil || !IsLocalIno(stagingNM.Ino) {
		t.Fatalf("Mkdir staging/node_modules: %+v err=%v", stagingNM, err)
	}

	// Hybrid ReadDir(/repo) must list: main.go (remote), node_modules (local ONCE),
	// staging (remote, NOT shadowed by scaffolding dir!).
	entriesAfter, err := l.ReadDir(ctx, repoAttr.Ino)
	if err != nil {
		t.Fatalf("ReadDir repo after: %v", err)
	}
	byName := map[string]inofs.DirEntry{}
	for _, e := range entriesAfter {
		if _, dup := byName[e.Name]; dup {
			t.Fatalf("duplicate entry %q in hybrid ReadDir", e.Name)
		}
		byName[e.Name] = e
	}
	if len(byName) != 3 {
		t.Fatalf("expected 3 entries, got %+v", entriesAfter)
	}
	if IsLocalIno(byName["main.go"].Ino) || byName["main.go"].Ino != mainRemote.Ino {
		t.Fatalf("main.go should be remote %d, got %+v", mainRemote.Ino, byName["main.go"])
	}
	if !IsLocalIno(byName["node_modules"].Ino) || byName["node_modules"].Ino != localNM.Ino {
		t.Fatalf("node_modules should be local %#x, got %+v", localNM.Ino, byName["node_modules"])
	}
	if IsLocalIno(byName["staging"].Ino) || byName["staging"].Ino != stagingRemote.Ino {
		t.Fatalf("staging should stay remote %d, got %+v", stagingRemote.Ino, byName["staging"])
	}

	// Verify dirPaths cache contains ONLY remote directories, NEVER remote files!
	if _, ok := l.dirs.pathOf(mainRemote.Ino); ok {
		t.Fatal("dirPaths must NEVER cache remote regular files")
	}
	if p, ok := l.dirs.pathOf(stagingRemote.Ino); !ok || p != "/repo/staging" {
		t.Fatalf("dirPaths[staging] = (%q, %v), want /repo/staging", p, ok)
	}
}

/* 7. Local CRUD, Hardlinks, Symlinks, SetAttr, and Native Deleted-Open */

func TestLocalCRUDHardlinksSymlinksSetAttrDeletedOpen(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	l := mustNewLocalize(t, mem, Config{
		LocalRoot:            t.TempDir(),
		Profile:              "coding-agent",
		ApplyBuiltinDefaults: true,
	})

	nmDir, err := l.Mkdir(ctx, inofs.RootIno, "node_modules", 0o755)
	if err != nil {
		t.Fatalf("Mkdir node_modules: %v", err)
	}

	// Create + Write + ReadAt (incl. EOF returns (0, nil)) + Fsync + FsyncDir + Flush.
	attrA, fA, err := l.Create(ctx, nmDir.Ino, "a.txt", 0o640, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("Create a.txt: %v", err)
	}
	if _, err := fA.WriteAt(ctx, 0, []byte("hello world")); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}
	if err := fA.Fsync(ctx, false); err != nil {
		t.Fatalf("Fsync: %v", err)
	}
	if err := l.FsyncDir(ctx, nmDir.Ino); err != nil {
		t.Fatalf("FsyncDir: %v", err)
	}
	if err := fA.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	eofBuf := make([]byte, 8)
	n, err := fA.ReadAt(ctx, 100, eofBuf)
	if err != nil || n != 0 {
		t.Fatalf("ReadAt beyond EOF = (%d, %v), want (0, nil)", n, err)
	}
	if err := fA.Release(ctx); err != nil {
		t.Fatalf("Release: %v", err)
	}

	// O_EXCL on existing local file returns ErrExist.
	if _, _, err := l.Create(ctx, nmDir.Ino, "a.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL)); !errors.Is(err, inofs.ErrExist) {
		t.Fatalf("O_EXCL existing = %v, want ErrExist", err)
	}

	// Hardlink inside local overlay shares identical LocalInoBit inode & Nlink == 2.
	linkAttr, err := l.Link(ctx, attrA.Ino, nmDir.Ino, "b.txt")
	if err != nil {
		t.Fatalf("Link a.txt -> b.txt: %v", err)
	}
	if linkAttr.Ino != attrA.Ino {
		t.Fatalf("hardlink ino = %#x, want %#x", linkAttr.Ino, attrA.Ino)
	}
	if runtime.GOOS != "windows" && linkAttr.Nlink != 2 {
		t.Fatalf("hardlink nlink = %d, want 2", linkAttr.Nlink)
	}
	// Cross-plane hardlink refused with ErrCrossDev.
	if _, err := l.Link(ctx, attrA.Ino, inofs.RootIno, "cross.txt"); !errors.Is(err, inofs.ErrCrossDev) {
		t.Fatalf("cross-plane Link = %v, want ErrCrossDev", err)
	}

	// Unlinking a.txt leaves b.txt readable via the SAME inode.
	if err := l.Unlink(ctx, nmDir.Ino, "a.txt"); err != nil {
		t.Fatalf("Unlink a.txt: %v", err)
	}
	if got := string(mustReadFile(t, l, attrA.Ino)); got != "hello world" {
		t.Fatalf("read surviving hardlink = %q, want hello world", got)
	}

	// SetAttr: chmod, truncate, utimens.
	newMode := uint32(0o750)
	newSize := int64(5)
	newMtime := time.Unix(1700000000, 0)
	updated, err := l.SetAttr(ctx, attrA.Ino, inofs.SetAttrRequest{
		Mode:  &newMode,
		Size:  &newSize,
		Mtime: &newMtime,
	})
	if err != nil {
		t.Fatalf("SetAttr: %v", err)
	}
	if updated.Mode&0o777 != 0o750 {
		t.Fatalf("chmod mode = %o, want 0750", updated.Mode)
	}
	if updated.Size != 5 {
		t.Fatalf("truncate size = %d, want 5", updated.Size)
	}
	if updated.Mtime.Unix() != newMtime.Unix() {
		t.Fatalf("mtime = %d, want %d", updated.Mtime.Unix(), newMtime.Unix())
	}
	if got := string(mustReadFile(t, l, attrA.Ino)); got != "hello" {
		t.Fatalf("truncated content = %q, want hello", got)
	}

	// Symlink + ReadLink.
	symAttr, err := l.Symlink(ctx, nmDir.Ino, "sym", "b.txt")
	if err != nil || !IsLocalIno(symAttr.Ino) || symAttr.Kind != inofs.KindSymlink {
		t.Fatalf("Symlink: attr=%+v err=%v", symAttr, err)
	}
	target, err := l.ReadLink(ctx, symAttr.Ino)
	if err != nil || target != "b.txt" {
		t.Fatalf("ReadLink = (%q, %v), want b.txt", target, err)
	}
	// SetAttr Mode on symlink must not follow symlink (returns ErrNoSys).
	symMode := uint32(0o777)
	if _, err := l.SetAttr(ctx, symAttr.Ino, inofs.SetAttrRequest{Mode: &symMode}); !errors.Is(err, inofs.ErrNoSys) {
		t.Fatalf("SetAttr Mode on symlink = %v, want ErrNoSys", err)
	}

	// Deleted-open on host *os.File handle.
	delAttr, delFile, err := l.Create(ctx, nmDir.Ino, "ephemeral.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("Create ephemeral.txt: %v", err)
	}
	if _, err := delFile.WriteAt(ctx, 0, []byte("still-alive")); err != nil {
		t.Fatalf("WriteAt ephemeral: %v", err)
	}
	if err := l.Unlink(ctx, nmDir.Ino, "ephemeral.txt"); err != nil {
		t.Fatalf("Unlink ephemeral: %v", err)
	}
	if _, err := l.Lookup(ctx, nmDir.Ino, "ephemeral.txt"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("Lookup unlinked ephemeral = %v, want ErrNotFound", err)
	}
	st, err := l.GetAttr(ctx, delAttr.Ino)
	if err != nil {
		t.Fatalf("GetAttr deleted-open: %v", err)
	}
	if st.Size != 11 || st.Nlink != 0 {
		t.Fatalf("deleted-open attr = (size=%d, nlink=%d), want (11, 0)", st.Size, st.Nlink)
	}
	if got := string(mustReadFile(t, l, delAttr.Ino)); got != "still-alive" {
		t.Fatalf("inode ReadAt on deleted-open = %q, want still-alive", got)
	}
	if _, err := delFile.WriteAt(ctx, 11, []byte("!")); err != nil {
		t.Fatalf("WriteAt on deleted-open handle: %v", err)
	}
	truncSz := int64(5)
	if st2, err := l.SetAttr(ctx, delAttr.Ino, inofs.SetAttrRequest{Size: &truncSz}); err != nil || st2.Size != 5 {
		t.Fatalf("SetAttr truncate on deleted-open = (%+v, %v)", st2, err)
	}
	if err := delFile.Release(ctx); err != nil {
		t.Fatalf("Release deleted-open: %v", err)
	}
	if _, err := l.GetAttr(ctx, delAttr.Ino); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("GetAttr after last Release = %v, want ErrNotFound", err)
	}
}

/* 8. All Four Rename Directions */

func TestRenameAllFourDirections(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	l := mustNewLocalize(t, mem, Config{
		LocalRoot:            t.TempDir(),
		Profile:              "coding-agent",
		ApplyBuiltinDefaults: true,
		QuotaBytes:           200,
	})

	repoDir, err := l.Mkdir(ctx, inofs.RootIno, "repo", 0o755)
	if err != nil {
		t.Fatal(err)
	}
	nmDir, err := l.Mkdir(ctx, repoDir.Ino, "node_modules", 0o755)
	if err != nil {
		t.Fatal(err)
	}

	// Direction 1: Local -> Local (file & dir subtree + RenameNoReplace + RenameExchange).
	subDir, err := l.Mkdir(ctx, nmDir.Ino, "pkgA", 0o755)
	if err != nil {
		t.Fatal(err)
	}
	f1 := mustWriteFile(t, l, subDir.Ino, "mod.js", []byte("console.log(1)"))
	mustWriteFile(t, l, nmDir.Ino, "existing.js", []byte("keep"))

	if err := l.Rename(ctx, nmDir.Ino, "pkgA", nmDir.Ino, "existing.js", inofs.RenameNoReplace); !errors.Is(err, inofs.ErrExist) {
		t.Fatalf("local RenameNoReplace existing = %v, want ErrExist", err)
	}
	if err := l.Rename(ctx, nmDir.Ino, "pkgA", nmDir.Ino, "existing.js", inofs.RenameExchange); !errors.Is(err, inofs.ErrInvalid) {
		t.Fatalf("local RenameExchange = %v, want ErrInvalid", err)
	}
	if err := l.Rename(ctx, nmDir.Ino, "pkgA", nmDir.Ino, "pkgB", 0); err != nil {
		t.Fatalf("local->local dir rename: %v", err)
	}
	// Inodes stay stable across local rename!
	movedSub, err := l.Lookup(ctx, nmDir.Ino, "pkgB")
	if err != nil || movedSub.Ino != subDir.Ino {
		t.Fatalf("moved local dir ino = %#x, want %#x (err=%v)", movedSub.Ino, subDir.Ino, err)
	}
	movedF1, err := l.Lookup(ctx, movedSub.Ino, "mod.js")
	if err != nil || movedF1.Ino != f1.Ino {
		t.Fatalf("moved local file ino = %#x, want %#x (err=%v)", movedF1.Ino, f1.Ino, err)
	}
	if got := string(mustReadFile(t, l, movedF1.Ino)); got != "console.log(1)" {
		t.Fatalf("moved local file body = %q", got)
	}

	// Direction 2: Remote -> Remote (migrates local overlay descendants + updates dirPaths).
	stageDir, err := l.Mkdir(ctx, repoDir.Ino, "staging", 0o755)
	if err != nil {
		t.Fatal(err)
	}
	stageNM, err := l.Mkdir(ctx, stageDir.Ino, "node_modules", 0o755)
	if err != nil {
		t.Fatal(err)
	}
	stageFile := mustWriteFile(t, l, stageNM.Ino, "dep.js", []byte("dep"))

	if err := l.Rename(ctx, repoDir.Ino, "staging", repoDir.Ino, "prod", 0); err != nil {
		t.Fatalf("remote->remote rename: %v", err)
	}
	if p, ok := l.dirs.pathOf(stageDir.Ino); !ok || p != "/repo/prod" {
		t.Fatalf("dirPaths after remote rename = (%q, %v), want /repo/prod", p, ok)
	}
	prodNM, err := l.Lookup(ctx, stageDir.Ino, "node_modules")
	if err != nil || !IsLocalIno(prodNM.Ino) {
		t.Fatalf("migrated local subtree lookup: %+v err=%v", prodNM, err)
	}
	prodFile, err := l.Lookup(ctx, prodNM.Ino, "dep.js")
	if err != nil || prodFile.Ino != stageFile.Ino {
		t.Fatalf("migrated local child: %+v err=%v", prodFile, err)
	}
	if got := string(mustReadFile(t, l, prodFile.Ino)); got != "dep" {
		t.Fatalf("migrated local child body = %q", got)
	}
	// Clean up prod/node_modules/dep.js so quota headroom is clear for subsequent sub-tests.
	if err := l.Unlink(ctx, prodNM.Ino, "dep.js"); err != nil {
		t.Fatal(err)
	}
	if err := l.Rmdir(ctx, stageDir.Ino, "node_modules"); err != nil {
		t.Fatal(err)
	}

	// Direction 3: Local -> Remote (file, symlink, directory subtree, RenameNoReplace, RenameExchange).
	mustWriteFile(t, l, repoDir.Ino, "occupied.txt", []byte("remote-original"))
	if err := l.Rename(ctx, nmDir.Ino, "existing.js", repoDir.Ino, "occupied.txt", inofs.RenameNoReplace); !errors.Is(err, inofs.ErrExist) {
		t.Fatalf("local->remote RenameNoReplace = %v, want ErrExist", err)
	}
	if err := l.Rename(ctx, nmDir.Ino, "existing.js", repoDir.Ino, "occupied.txt", inofs.RenameExchange); !errors.Is(err, inofs.ErrInvalid) {
		t.Fatalf("local->remote RenameExchange = %v, want ErrInvalid", err)
	}
	// Overwrite remote file from local.
	quotaBefore := l.OverlayQuotaUsed()
	if err := l.Rename(ctx, nmDir.Ino, "existing.js", repoDir.Ino, "occupied.txt", 0); err != nil {
		t.Fatalf("local->remote file rename: %v", err)
	}
	if l.OverlayQuotaUsed() >= quotaBefore {
		t.Fatalf("local->remote rename did not release quota: before=%d after=%d", quotaBefore, l.OverlayQuotaUsed())
	}
	if _, err := l.Lookup(ctx, nmDir.Ino, "existing.js"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("local source still exists after local->remote rename: %v", err)
	}
	occAttr, err := l.Lookup(ctx, repoDir.Ino, "occupied.txt")
	if err != nil || IsLocalIno(occAttr.Ino) {
		t.Fatalf("occupied.txt should be remote: %+v err=%v", occAttr, err)
	}
	if got := string(mustReadFile(t, l, occAttr.Ino)); got != "keep" {
		t.Fatalf("remote body after local->remote = %q, want keep", got)
	}

	// Local -> Remote directory subtree with symlink.
	if _, err := l.Symlink(ctx, movedSub.Ino, "link.js", "mod.js"); err != nil {
		t.Fatal(err)
	}
	if err := l.Rename(ctx, nmDir.Ino, "pkgB", repoDir.Ino, "exported", 0); err != nil {
		t.Fatalf("local->remote dir rename: %v", err)
	}
	if _, err := l.Lookup(ctx, nmDir.Ino, "pkgB"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("local dir source still exists: %v", err)
	}
	expDir, err := l.Lookup(ctx, repoDir.Ino, "exported")
	if err != nil || IsLocalIno(expDir.Ino) {
		t.Fatalf("exported dir should be remote: %+v err=%v", expDir, err)
	}
	expMod, err := l.Lookup(ctx, expDir.Ino, "mod.js")
	if err != nil || string(mustReadFile(t, l, expMod.Ino)) != "console.log(1)" {
		t.Fatalf("exported/mod.js mismatch: %+v err=%v", expMod, err)
	}
	expLink, err := l.Lookup(ctx, expDir.Ino, "link.js")
	if err != nil || expLink.Kind != inofs.KindSymlink {
		t.Fatalf("exported/link.js mismatch: %+v err=%v", expLink, err)
	}
	if tgt, err := l.ReadLink(ctx, expLink.Ino); err != nil || tgt != "mod.js" {
		t.Fatalf("exported symlink target = (%q, %v)", tgt, err)
	}

	// Direction 4: Remote -> Local (directory subtree + symlink + RenameNoReplace + quota enforcement & rollback).
	if err := l.Rename(ctx, repoDir.Ino, "exported", nmDir.Ino, "imported", 0); err != nil {
		t.Fatalf("remote->local dir rename: %v", err)
	}
	if _, err := mem.Lookup(ctx, repoDir.Ino, "exported"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("remote source still exists after remote->local rename: %v", err)
	}
	impDir, err := l.Lookup(ctx, nmDir.Ino, "imported")
	if err != nil || !IsLocalIno(impDir.Ino) {
		t.Fatalf("imported dir should be local: %+v err=%v", impDir, err)
	}
	impMod, err := l.Lookup(ctx, impDir.Ino, "mod.js")
	if err != nil || !IsLocalIno(impMod.Ino) || string(mustReadFile(t, l, impMod.Ino)) != "console.log(1)" {
		t.Fatalf("imported/mod.js mismatch: %+v err=%v", impMod, err)
	}
	impLink, err := l.Lookup(ctx, impDir.Ino, "link.js")
	if err != nil || !IsLocalIno(impLink.Ino) || impLink.Kind != inofs.KindSymlink {
		t.Fatalf("imported/link.js mismatch: %+v err=%v", impLink, err)
	}
	if err := l.Rename(ctx, repoDir.Ino, "occupied.txt", nmDir.Ino, "imported", inofs.RenameNoReplace); !errors.Is(err, inofs.ErrExist) {
		t.Fatalf("remote->local RenameNoReplace = %v, want ErrExist", err)
	}

	// Remote -> Local exceeding QuotaBytes (200) must fail with ErrNoSpace,
	// roll back partial directory copy, and leave remote source intact!
	bigDir, err := l.Mkdir(ctx, repoDir.Ino, "bigdir", 0o755)
	if err != nil {
		t.Fatal(err)
	}
	mustWriteFile(t, l, bigDir.Ino, "part1.bin", bytes.Repeat([]byte("A"), 120))
	mustWriteFile(t, l, bigDir.Ino, "part2.bin", bytes.Repeat([]byte("B"), 120))

	usedBeforeFail := l.OverlayQuotaUsed()
	if err := l.Rename(ctx, repoDir.Ino, "bigdir", nmDir.Ino, "bigdir", 0); !errors.Is(err, inofs.ErrNoSpace) {
		t.Fatalf("over-quota remote->local rename = %v, want ErrNoSpace", err)
	}
	if l.OverlayQuotaUsed() != usedBeforeFail {
		t.Fatalf("quota leaked after rolled-back remote->local rename: got %d, want %d", l.OverlayQuotaUsed(), usedBeforeFail)
	}
	if _, err := l.Lookup(ctx, nmDir.Ino, "bigdir"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("partial local dest not rolled back: %v", err)
	}
	if _, err := mem.Lookup(ctx, repoDir.Ino, "bigdir"); err != nil {
		t.Fatalf("remote source damaged on failed rename: %v", err)
	}
}

/* 9. Disk Quota & Free-Space Ratio Enforcement */

func TestDiskQuotaEnforcement(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	localRoot := t.TempDir()

	// Invalid FreeRatio rejected by New.
	if _, err := New(mem, Config{LocalRoot: localRoot, Profile: "coding-agent", ApplyBuiltinDefaults: true, FreeRatio: 1.0}); err == nil {
		t.Fatal("FreeRatio=1.0 must be rejected")
	}
	if _, err := New(mem, Config{LocalRoot: localRoot, Profile: "coding-agent", ApplyBuiltinDefaults: true, FreeRatio: math.NaN()}); err == nil {
		t.Fatal("FreeRatio=NaN must be rejected")
	}

	l := mustNewLocalize(t, mem, Config{
		LocalRoot:            localRoot,
		Profile:              "coding-agent",
		ApplyBuiltinDefaults: true,
		QuotaBytes:           100,
		FreeRatio:            -1,
	})
	nmDir, err := l.Mkdir(ctx, inofs.RootIno, "node_modules", 0o755)
	if err != nil {
		t.Fatal(err)
	}

	attr, f, err := l.Create(ctx, nmDir.Ino, "q.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(ctx, 0, bytes.Repeat([]byte("x"), 80)); err != nil {
		t.Fatalf("80-byte write should fit in 100B quota: %v", err)
	}
	if got := l.OverlayQuotaUsed(); got != 80 {
		t.Fatalf("OverlayQuotaUsed = %d, want 80", got)
	}

	// Growing past 100B must fail with inofs.ErrNoSpace.
	if _, err := f.WriteAt(ctx, 80, bytes.Repeat([]byte("y"), 30)); !errors.Is(err, inofs.ErrNoSpace) {
		t.Fatalf("over-quota write = %v, want ErrNoSpace", err)
	}
	if l.OverlayQuotaRefusals() != 1 || l.OverlayQuotaUsed() != 80 {
		t.Fatalf("after refusal: used=%d refusals=%d", l.OverlayQuotaUsed(), l.OverlayQuotaRefusals())
	}

	// Overwriting inside existing 80B succeeds.
	if _, err := f.WriteAt(ctx, 0, bytes.Repeat([]byte("z"), 40)); err != nil {
		t.Fatalf("in-place overwrite should succeed: %v", err)
	}

	// Truncate grow past 100B fails with ErrNoSpace, shrink frees bytes.
	tooBig := int64(150)
	if _, err := l.SetAttr(ctx, attr.Ino, inofs.SetAttrRequest{Size: &tooBig}); !errors.Is(err, inofs.ErrNoSpace) {
		t.Fatalf("over-quota truncate = %v, want ErrNoSpace", err)
	}
	smaller := int64(30)
	if _, err := l.SetAttr(ctx, attr.Ino, inofs.SetAttrRequest{Size: &smaller}); err != nil {
		t.Fatalf("shrink truncate: %v", err)
	}
	if l.OverlayQuotaUsed() != 30 {
		t.Fatalf("used after shrink = %d, want 30", l.OverlayQuotaUsed())
	}
	if err := f.Release(ctx); err != nil {
		t.Fatal(err)
	}

	// Hardlink keeps bytes charged until last link is removed.
	if _, err := l.Link(ctx, attr.Ino, nmDir.Ino, "q2.bin"); err != nil {
		t.Fatal(err)
	}
	if err := l.Unlink(ctx, nmDir.Ino, "q.bin"); err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" && l.OverlayQuotaUsed() != 30 {
		t.Fatalf("unlinking one of two hardlinks released bytes early: used=%d", l.OverlayQuotaUsed())
	}

	// Remount over existing localRoot must seed quota usage accurately (counting hardlink once).
	l2 := mustNewLocalize(t, mem, Config{
		LocalRoot:            localRoot,
		Profile:              "coding-agent",
		ApplyBuiltinDefaults: true,
		QuotaBytes:           100,
		FreeRatio:            -1,
	})
	if got := l2.OverlayQuotaUsed(); got != 30 {
		t.Fatalf("remount seeded quota = %d, want 30", got)
	}

	// Free-space ratio enforcement using injected statfs stub.
	l3 := mustNewLocalize(t, mem, Config{
		LocalRoot:            t.TempDir(),
		Profile:              "coding-agent",
		ApplyBuiltinDefaults: true,
		FreeRatio:            0.10,
	})
	l3.overlay.Quota().statfs = func(string) (int64, int64, error) {
		return 1000, 95, nil // 9.5% free < 10% threshold
	}
	nm3, err := l3.Mkdir(ctx, inofs.RootIno, "node_modules", 0o755)
	if err != nil {
		t.Fatal(err)
	}
	_, f3, err := l3.Create(ctx, nm3.Ino, "blocked.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f3.WriteAt(ctx, 0, []byte("x")); !errors.Is(err, inofs.ErrNoSpace) {
		t.Fatalf("free-ratio breach = %v, want ErrNoSpace", err)
	}
	_ = f3.Release(ctx)
}

/* 10. ViewSwitchRefusal & ReexecRefusal */

func TestViewSwitchAndReexecRefusal(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	localRoot := t.TempDir()
	transientRoot := t.TempDir()

	l := mustNewLocalize(t, mem, Config{
		LocalRoot:            localRoot,
		TransientRoot:        transientRoot,
		Profile:              "coding-agent",
		ApplyBuiltinDefaults: true,
	})

	// Create persistent local file and close handle.
	nmDir, err := l.Mkdir(ctx, inofs.RootIno, "node_modules", 0o755)
	if err != nil {
		t.Fatal(err)
	}
	mustWriteFile(t, l, nmDir.Ino, "persist.js", []byte("keep"))

	// Persistent closed files MUST allow view switch, while refusing re-exec.
	if reason, n := l.ViewSwitchRefusal(); n != 0 || reason != "" {
		t.Fatalf("persistent closed files blocked ViewSwitchRefusal: (%q, %d)", reason, n)
	}
	if _, n := l.ReexecRefusal(); n == 0 {
		t.Fatal("ReexecRefusal must refuse when persistent overlay is enabled")
	}

	// Open handle refuses view switch until closed.
	attr, f, err := l.Create(ctx, nmDir.Ino, "open.js", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatal(err)
	}
	if _, n := l.ViewSwitchRefusal(); n == 0 {
		t.Fatal("open local handle must refuse ViewSwitchRefusal")
	}
	_ = attr
	_ = f.Release(ctx)
	if reason, n := l.ViewSwitchRefusal(); n != 0 || reason != "" {
		t.Fatalf("after closing handle, ViewSwitchRefusal = (%q, %d), want empty", reason, n)
	}

	// Residual transient file refuses view switch.
	if err := os.WriteFile(filepath.Join(l.TransientOverlayRoot(), "leftover.db-shm"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, n := l.ViewSwitchRefusal(); n == 0 {
		t.Fatal("transient entry must refuse ViewSwitchRefusal")
	}

	// Stop cleans up transient entries while keeping persistent overlay files intact.
	if err := l.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if _, err := os.Stat(filepath.Join(l.TransientOverlayRoot(), "leftover.db-shm")); !os.IsNotExist(err) {
		t.Fatalf("Stop did not clean transient entry: %v", err)
	}
	if _, err := os.Stat(filepath.Join(l.OverlayRoot(), "node_modules", "persist.js")); err != nil {
		t.Fatalf("Stop damaged persistent overlay file: %v", err)
	}

	// Transient-only mount (LocalRoot == ""): empty passes both gates.
	tOnly := mustNewLocalize(t, mem, Config{TransientRoot: t.TempDir()})
	if reason, n := tOnly.ViewSwitchRefusal(); n != 0 || reason != "" {
		t.Fatalf("empty transient-only ViewSwitchRefusal = (%q, %d)", reason, n)
	}
	if reason, n := tOnly.ReexecRefusal(); n != 0 || reason != "" {
		t.Fatalf("empty transient-only ReexecRefusal = (%q, %d)", reason, n)
	}
}

/* 11. Optional Interfaces: SpecialFS, FallocateFS, XattrFS, LockFS */

func TestOptionalInterfacesSpecialFallocate(t *testing.T) {
	ctx := context.Background()
	inner := &specialRecordingFS{MemFS: inofs.NewMemFS()}
	l := mustNewLocalize(t, inner, Config{
		LocalRoot:            t.TempDir(),
		Profile:              "coding-agent",
		ApplyBuiltinDefaults: true,
		QuotaBytes:           4096,
	})

	nmDir, err := l.Mkdir(ctx, inofs.RootIno, "node_modules", 0o755)
	if err != nil {
		t.Fatal(err)
	}

	// Mknod on remote dir forwards to Inner's SpecialFS.
	remSpecial, err := l.Mknod(ctx, inofs.RootIno, "rfifo", syscall.S_IFIFO|0o644, 0)
	if err != nil || inner.mknodCalls != 1 || remSpecial.Kind != inofs.KindFifo {
		t.Fatalf("remote Mknod: attr=%+v calls=%d err=%v", remSpecial, inner.mknodCalls, err)
	}

	// Mknod FIFO in local dir creates a real host FIFO on Unix without calling Inner.
	if runtime.GOOS != "windows" {
		locFifo, err := l.Mknod(ctx, nmDir.Ino, "lfifo", syscall.S_IFIFO|0o640, 0)
		if err != nil || !IsLocalIno(locFifo.Ino) || locFifo.Kind != inofs.KindFifo {
			t.Fatalf("local Mknod FIFO: attr=%+v err=%v", locFifo, err)
		}
		if inner.mknodCalls != 1 {
			t.Fatalf("local Mknod called Inner unexpectedly: calls=%d", inner.mknodCalls)
		}
		if err := l.Unlink(ctx, nmDir.Ino, "lfifo"); err != nil {
			t.Fatalf("Unlink local FIFO: %v", err)
		}
	}

	// Fallocate on local file: preallocate + hole punch + quota enforcement.
	fAttr := mustWriteFile(t, l, nmDir.Ino, "alloc.bin", []byte("abcdefghij"))
	if err := l.Fallocate(ctx, fAttr.Ino, 0, 100, 0); err != nil {
		t.Fatalf("local Fallocate grow: %v", err)
	}
	if st, err := l.GetAttr(ctx, fAttr.Ino); err != nil || st.Size != 100 {
		t.Fatalf("after Fallocate grow: attr=%+v err=%v", st, err)
	}
	if err := l.Fallocate(ctx, fAttr.Ino, 2, 4, inofs.FallocKeepSize|inofs.FallocPunchHole); err != nil {
		t.Fatalf("local Fallocate punch hole: %v", err)
	}
	got := mustReadFile(t, l, fAttr.Ino)
	if string(got[:10]) != "ab\x00\x00\x00\x00ghij" {
		t.Fatalf("after punch hole = %q", got[:10])
	}
	if err := l.Fallocate(ctx, fAttr.Ino, 0, 8192, 0); !errors.Is(err, inofs.ErrNoSpace) {
		t.Fatalf("over-quota Fallocate = %v, want ErrNoSpace", err)
	}

	// Fallocate on remote file forwards to Inner.
	remFile := mustWriteFile(t, l, inofs.RootIno, "rem.bin", []byte("1234"))
	if err := l.Fallocate(ctx, remFile.Ino, 0, 16, 0); err != nil {
		t.Fatalf("remote Fallocate: %v", err)
	}
	if st, err := l.GetAttr(ctx, remFile.Ino); err != nil || st.Size != 16 {
		t.Fatalf("remote Fallocate size = %d err=%v", st.Size, err)
	}
}

/* 12. Concurrency & Race Safety */

func TestConcurrentLocalOperationsRace(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	l := mustNewLocalize(t, mem, Config{
		LocalRoot:            t.TempDir(),
		Profile:              "coding-agent",
		ApplyBuiltinDefaults: true,
		QuotaBytes:           1 << 20,
	})

	nmDir, err := l.Mkdir(ctx, inofs.RootIno, "node_modules", 0o755)
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				name := fmt.Sprintf("w%d-%d.js", id, i)
				renamed := fmt.Sprintf("w%d-%d-moved.js", id, i)
				attr, f, err := l.Create(ctx, nmDir.Ino, name, 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_TRUNC))
				if err != nil {
					t.Errorf("Create %s: %v", name, err)
					return
				}
				payload := []byte(fmt.Sprintf("worker-%d-iter-%d", id, i))
				if _, err := f.WriteAt(ctx, 0, payload); err != nil {
					_ = f.Release(ctx)
					t.Errorf("WriteAt %s: %v", name, err)
					return
				}
				if err := f.Release(ctx); err != nil {
					t.Errorf("Release %s: %v", name, err)
					return
				}
				if _, err := l.GetAttr(ctx, attr.Ino); err != nil {
					t.Errorf("GetAttr %s: %v", name, err)
					return
				}
				if err := l.Rename(ctx, nmDir.Ino, name, nmDir.Ino, renamed, 0); err != nil {
					t.Errorf("Rename %s -> %s: %v", name, renamed, err)
					return
				}
				if err := l.Unlink(ctx, nmDir.Ino, renamed); err != nil {
					t.Errorf("Unlink %s: %v", renamed, err)
					return
				}
			}
		}(g)
	}
	wg.Wait()

	if used := l.OverlayQuotaUsed(); used != 0 {
		t.Fatalf("quota used after all concurrent unlinks = %d, want 0", used)
	}
}

func TestQuotaRetireDoesNotClobberRecycledInodeReservation(t *testing.T) {
	dir := t.TempDir()
	q, err := newOverlayQuota(dir, 1<<20, 0, nil)
	if err != nil {
		t.Fatalf("newOverlayQuota: %v", err)
	}

	// Simulate file A created and written (16 bytes) under host inode key "dev:42".
	const recycledKey = "dev:42"
	fA, err := os.Create(filepath.Join(dir, "a.js"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fA.Write([]byte("0123456789abcdef")); err != nil {
		t.Fatal(err)
	}
	q.mu.Lock()
	resA, err := q.admitLocked(recycledKey, "a.js", 0, 16, 16)
	q.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	resA.file = fA
	q.settleWrite(resA)
	_ = fA.Close()

	// Unlink snapshots cutoffSeq BEFORE os.Remove frees the inode.
	cutoff := q.SnapshotSeq()
	if err := os.Remove(filepath.Join(dir, "a.js")); err != nil {
		t.Fatal(err)
	}

	// Before unlink calls retireIdentityBefore, another worker creates file B
	// which recycles the exact same host inode key "dev:42" and starts writing.
	fB, err := os.Create(filepath.Join(dir, "b.js"))
	if err != nil {
		t.Fatal(err)
	}
	q.mu.Lock()
	resB, err := q.admitLocked(recycledKey, "b.js", 0, 16, 16)
	q.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fB.Write([]byte("fedcba9876543210")); err != nil {
		t.Fatal(err)
	}
	resB.file = fB

	// File A's unlink now finishes retiring and releasing its 16 bytes.
	// Because file B's booking was admitted after cutoff, it must NOT be retired
	// or have its paid mark cleared.
	q.retireIdentityBefore(recycledKey, "a.js", 16, 0, cutoff)
	q.release(16)

	// File B settles its write and is later unlinked.
	q.settleWrite(resB)
	_ = fB.Close()
	if used := q.Used(); used != 16 {
		t.Fatalf("quota used while file B is live = %d, want 16", used)
	}

	cutoffB := q.SnapshotSeq()
	if err := os.Remove(filepath.Join(dir, "b.js")); err != nil {
		t.Fatal(err)
	}
	q.retireIdentityBefore(recycledKey, "b.js", 16, 0, cutoffB)
	q.release(16)

	if used := q.Used(); used != 0 {
		t.Fatalf("quota used after both unlinks = %d, want 0", used)
	}
}

/* 13. Remote Scaffolding Pruning, Rmdir Guard, RemoteOnly Carve-Out, and Event Invalidation */

func TestRemoteRenameScaffoldingAndRmdirGuard(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	l := mustNewLocalize(t, mem, Config{
		LocalRoot:            t.TempDir(),
		Profile:              "coding-agent",
		ApplyBuiltinDefaults: true,
	})

	repo, err := l.Mkdir(ctx, inofs.RootIno, "repo", 0o755)
	if err != nil {
		t.Fatal(err)
	}
	src, err := l.Mkdir(ctx, repo.Ino, "src", 0o755)
	if err != nil {
		t.Fatal(err)
	}
	dst, err := l.Mkdir(ctx, repo.Ino, "dst", 0o755)
	if err != nil {
		t.Fatal(err)
	}
	_ = src

	// Live local content under remote dst rejects remote rename over dst AND rejects remote Rmdir(dst).
	dstNM, err := l.Mkdir(ctx, dst.Ino, "node_modules", 0o755)
	if err != nil {
		t.Fatal(err)
	}
	mustWriteFile(t, l, dstNM.Ino, "keep.js", []byte("keep"))

	if err := l.Rename(ctx, repo.Ino, "src", repo.Ino, "dst", 0); !errors.Is(err, inofs.ErrNotEmpty) {
		t.Fatalf("remote rename onto local content = %v, want ErrNotEmpty", err)
	}
	if err := l.Rmdir(ctx, repo.Ino, "dst"); !errors.Is(err, inofs.ErrNotEmpty) {
		t.Fatalf("Rmdir remote dir holding local content = %v, want ErrNotEmpty", err)
	}

	// Removing local content leaves only empty scaffolding; now rename over dst succeeds!
	if err := l.Unlink(ctx, dstNM.Ino, "keep.js"); err != nil {
		t.Fatal(err)
	}
	if err := l.Rmdir(ctx, dst.Ino, "node_modules"); err != nil {
		t.Fatal(err)
	}
	if err := l.Rename(ctx, repo.Ino, "src", repo.Ino, "dst", 0); err != nil {
		t.Fatalf("remote rename over empty scaffolding: %v", err)
	}
}

func TestRemoteOnlyCarveOutInsideLocalDirAndEventInvalidation(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	l := mustNewLocalize(t, mem, Config{
		LocalRoot:            t.TempDir(),
		Profile:              "coding-agent",
		ApplyBuiltinDefaults: true,
		RemoteOnlyPatterns:   []string{"**/node_modules/keep/**"},
	})

	// Pre-create remote /repo/node_modules/keep/pinned.js on MemFS.
	repoRemote, err := mem.Mkdir(ctx, inofs.RootIno, "repo", 0o755)
	if err != nil {
		t.Fatal(err)
	}
	nmRemote, err := mem.Mkdir(ctx, repoRemote.Ino, "node_modules", 0o755)
	if err != nil {
		t.Fatal(err)
	}
	keepRemote, err := mem.Mkdir(ctx, nmRemote.Ino, "keep", 0o755)
	if err != nil {
		t.Fatal(err)
	}
	mustWriteFile(t, mem, keepRemote.Ino, "pinned.js", []byte("from-remote"))

	repoAttr, err := l.Lookup(ctx, inofs.RootIno, "repo")
	if err != nil {
		t.Fatal(err)
	}
	localNM, err := l.Mkdir(ctx, repoAttr.Ino, "node_modules", 0o755)
	if err != nil || !IsLocalIno(localNM.Ino) {
		t.Fatalf("Mkdir local node_modules: %+v err=%v", localNM, err)
	}
	mustWriteFile(t, l, localNM.Ino, "local.js", []byte("from-local"))

	// Lookup keep inside local node_modules resolves to remote carved-out dir!
	keepAttr, err := l.Lookup(ctx, localNM.Ino, "keep")
	if err != nil || IsLocalIno(keepAttr.Ino) {
		t.Fatalf("carved-out keep dir should be remote: %+v err=%v", keepAttr, err)
	}
	pinnedAttr, err := l.Lookup(ctx, keepAttr.Ino, "pinned.js")
	if err != nil || IsLocalIno(pinnedAttr.Ino) {
		t.Fatalf("carved-out pinned.js should be remote: %+v err=%v", pinnedAttr, err)
	}
	if got := string(mustReadFile(t, l, pinnedAttr.Ino)); got != "from-remote" {
		t.Fatalf("carved-out content = %q, want from-remote", got)
	}

	// ReadDir on local node_modules merges local.js AND carved-out remote keep.
	entries, err := l.ReadDir(ctx, localNM.Ino)
	if err != nil {
		t.Fatal(err)
	}
	seenLocal, seenKeep := false, false
	for _, e := range entries {
		if e.Name == "local.js" && IsLocalIno(e.Ino) {
			seenLocal = true
		}
		if e.Name == "keep" && !IsLocalIno(e.Ino) {
			seenKeep = true
		}
	}
	if !seenLocal || !seenKeep {
		t.Fatalf("carve-out ReadDir missing entries: local=%v keep=%v entries=%+v", seenLocal, seenKeep, entries)
	}

	// EventSource invalidation clears cached .gitignore rules when inner mutates directly.
	if _, err := mem.Mkdir(ctx, repoRemote.Ino, ".git", 0o755); err != nil {
		t.Fatal(err)
	}
	igAttr := mustWriteFile(t, mem, repoRemote.Ino, ".gitignore", []byte(""))
	if l.classifiesLocal(ctx, "/repo/target", true) {
		t.Fatal("target should stay remote with empty .gitignore")
	}
	// Mutate .gitignore directly on MemFS and publish EventDataChanged.
	if _, err := mem.WriteAt(ctx, igAttr.Ino, 0, []byte("target/\n")); err != nil {
		t.Fatal(err)
	}
	mem.EventHub().Publish(inofs.CacheEvent{Kind: inofs.EventDataChanged, Ino: igAttr.Ino})
	if !l.classifiesLocal(ctx, "/repo/target", true) {
		t.Fatal("EventDataChanged should have invalidated cached .gitignore rules")
	}
}

func TestDisabledZeroOverheadPassthrough(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	l := mustNewLocalize(t, mem, Config{})

	dir, err := l.Mkdir(ctx, inofs.RootIno, "node_modules", 0o755)
	if err != nil || IsLocalIno(dir.Ino) {
		t.Fatalf("disabled localize must pass through to remote: %+v err=%v", dir, err)
	}
	f := mustWriteFile(t, l, dir.Ino, "a.js", []byte("remote"))
	if IsLocalIno(f.Ino) || string(mustReadFile(t, mem, f.Ino)) != "remote" {
		t.Fatalf("disabled localize did not write to MemFS: %+v", f)
	}
	if err := l.Rename(ctx, dir.Ino, "a.js", dir.Ino, "b.js", 0); err != nil {
		t.Fatalf("disabled Rename: %v", err)
	}
	if _, err := mem.Lookup(ctx, dir.Ino, "b.js"); err != nil {
		t.Fatalf("disabled Rename did not reach MemFS: %v", err)
	}
}

func TestLocalTableRecycledHostInodeDoesNotAliasDyingPath(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "a.js")
	if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	info, err := os.Lstat(p)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := hostFileIdentity(info); !ok {
		t.Skip("platform does not expose host file identity")
	}

	tbl := newLocalTable(nil)
	oldIno := tbl.resolve(planeOverlay, "/node_modules/a.js", info)
	// Simulate Linux reusing the same host (dev, ino) with Nlink == 1 for a
	// newly created file before the concurrent Unlink calls unlinkPath.
	newIno := tbl.resolve(planeOverlay, "/node_modules/b.js", info)
	if newIno == oldIno {
		t.Fatalf("recycled single-link host inode aliased dying node: ino=%d", newIno)
	}
	snap, ok := tbl.snapshot(newIno)
	if !ok || snap.path != "/node_modules/b.js" {
		t.Fatalf("unexpected snapshot for recycled inode: ok=%v snap=%+v", ok, snap)
	}
	// Finishing the delayed unlinkPath on the old path must not disturb newIno.
	tbl.unlinkPath(planeOverlay, "/node_modules/a.js")
	snap, ok = tbl.snapshot(newIno)
	if !ok || snap.path != "/node_modules/b.js" {
		t.Fatalf("delayed unlinkPath corrupted recycled inode: ok=%v snap=%+v", ok, snap)
	}
}

type mockXattrLockFS struct {
	*inofs.MemFS
	mu     sync.Mutex
	xattrs map[uint64]map[string][]byte
	locks  map[uint64]map[uint64]inofs.FileLock // ino -> owner -> lock
}

func newMockXattrLockFS() *mockXattrLockFS {
	return &mockXattrLockFS{
		MemFS:  inofs.NewMemFS(),
		xattrs: make(map[uint64]map[string][]byte),
		locks:  make(map[uint64]map[uint64]inofs.FileLock),
	}
}

func (m *mockXattrLockFS) GetXattr(_ context.Context, ino uint64, name string) ([]byte, error) {
	if IsLocalIno(ino) {
		return nil, inofs.ErrStale
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if attrs := m.xattrs[ino]; attrs != nil {
		if v, ok := attrs[name]; ok {
			return append([]byte(nil), v...), nil
		}
	}
	return nil, inofs.ErrNoAttr
}

func (m *mockXattrLockFS) SetXattr(_ context.Context, ino uint64, name string, value []byte, _ uint32) error {
	if IsLocalIno(ino) {
		return inofs.ErrStale
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.xattrs[ino] == nil {
		m.xattrs[ino] = make(map[string][]byte)
	}
	m.xattrs[ino][name] = append([]byte(nil), value...)
	return nil
}

func (m *mockXattrLockFS) ListXattr(_ context.Context, ino uint64) ([]string, error) {
	if IsLocalIno(ino) {
		return nil, inofs.ErrStale
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	attrs := m.xattrs[ino]
	if len(attrs) == 0 {
		return nil, nil
	}
	names := make([]string, 0, len(attrs))
	for k := range attrs {
		names = append(names, k)
	}
	return names, nil
}

func (m *mockXattrLockFS) RemoveXattr(_ context.Context, ino uint64, name string) error {
	if IsLocalIno(ino) {
		return inofs.ErrStale
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	attrs := m.xattrs[ino]
	if attrs == nil {
		return inofs.ErrNoAttr
	}
	if _, ok := attrs[name]; !ok {
		return inofs.ErrNoAttr
	}
	delete(attrs, name)
	return nil
}

func (m *mockXattrLockFS) GetLk(_ context.Context, ino uint64, lk inofs.FileLock) (inofs.FileLock, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	owner := lk.EffectiveOwner()
	for o, held := range m.locks[ino] {
		if o != owner && held.Start <= lk.End && lk.Start <= held.End && (held.Type == inofs.LockWrite || lk.Type == inofs.LockWrite) {
			return held, true, nil
		}
	}
	return inofs.FileLock{}, false, nil
}

func (m *mockXattrLockFS) SetLk(_ context.Context, ino uint64, lk inofs.FileLock, _ bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	owner := lk.EffectiveOwner()
	if lk.Type == inofs.LockUnlock {
		if owners := m.locks[ino]; owners != nil {
			delete(owners, owner)
			if len(owners) == 0 {
				delete(m.locks, ino)
			}
		}
		return nil
	}
	for o, held := range m.locks[ino] {
		if o != owner && held.Start <= lk.End && lk.Start <= held.End && (held.Type == inofs.LockWrite || lk.Type == inofs.LockWrite) {
			return inofs.ErrAgain
		}
	}
	if m.locks[ino] == nil {
		m.locks[ino] = make(map[uint64]inofs.FileLock)
	}
	m.locks[ino][owner] = lk
	return nil
}

func (m *mockXattrLockFS) lockCount(ino uint64) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.locks[ino])
}

func TestLocalizeXattrNoStaleAndRemoteDelegation(t *testing.T) {
	ctx := context.Background()
	inner := newMockXattrLockFS()
	l := mustNewLocalize(t, inner, Config{
		LocalRoot:         t.TempDir(),
		LocalOnlyPatterns: []string{"node_modules"},
	})

	nmDir, err := l.Mkdir(ctx, inofs.RootIno, "node_modules", 0o755)
	if err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	locFile := mustWriteFile(t, l, nmDir.Ino, "local.js", []byte("hi"))

	// Local inodes must be intercepted by localize.FS and never reach Inner to return ErrStale.
	if _, err := l.GetXattr(ctx, locFile.Ino, "user.foo"); !errors.Is(err, inofs.ErrNoAttr) {
		t.Fatalf("GetXattr(local) = %v, want ErrNoAttr", err)
	}
	if names, err := l.ListXattr(ctx, locFile.Ino); err != nil || names != nil {
		t.Fatalf("ListXattr(local) = (%v, %v), want (nil, nil)", names, err)
	}
	if err := l.SetXattr(ctx, locFile.Ino, "user.foo", []byte("bar"), 0); !errors.Is(err, inofs.ErrNotSup) {
		t.Fatalf("SetXattr(local) = %v, want ErrNotSup", err)
	}
	if err := l.RemoveXattr(ctx, locFile.Ino, "user.foo"); !errors.Is(err, inofs.ErrNoAttr) {
		t.Fatalf("RemoveXattr(local) = %v, want ErrNoAttr", err)
	}

	// Deleted local inode must return ErrNotFound.
	if err := l.Unlink(ctx, nmDir.Ino, "local.js"); err != nil {
		t.Fatalf("Unlink: %v", err)
	}
	if _, err := l.GetXattr(ctx, locFile.Ino, "user.foo"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("GetXattr(deleted local) = %v, want ErrNotFound", err)
	}

	// Remote inodes delegate to inner XattrFS.
	remFile := mustWriteFile(t, l, inofs.RootIno, "remote.txt", []byte("rem"))
	if err := l.SetXattr(ctx, remFile.Ino, "user.tag", []byte("v1"), 0); err != nil {
		t.Fatalf("SetXattr(remote): %v", err)
	}
	val, err := l.GetXattr(ctx, remFile.Ino, "user.tag")
	if err != nil || string(val) != "v1" {
		t.Fatalf("GetXattr(remote) = (%q, %v), want (\"v1\", nil)", val, err)
	}
	names, err := l.ListXattr(ctx, remFile.Ino)
	if err != nil || len(names) != 1 || names[0] != "user.tag" {
		t.Fatalf("ListXattr(remote) = (%v, %v), want [user.tag]", names, err)
	}
	if err := l.RemoveXattr(ctx, remFile.Ino, "user.tag"); err != nil {
		t.Fatalf("RemoveXattr(remote): %v", err)
	}
	if _, err := l.GetXattr(ctx, remFile.Ino, "user.tag"); !errors.Is(err, inofs.ErrNoAttr) {
		t.Fatalf("GetXattr(remote after remove) = %v, want ErrNoAttr", err)
	}
}

func TestLocalizeLockFSUnlinkCleanup(t *testing.T) {
	ctx := context.Background()
	inner := newMockXattrLockFS()
	l := mustNewLocalize(t, inner, Config{
		LocalRoot:         t.TempDir(),
		LocalOnlyPatterns: []string{"node_modules"},
	})

	nmDir, err := l.Mkdir(ctx, inofs.RootIno, "node_modules", 0o755)
	if err != nil {
		t.Fatalf("Mkdir: %v", err)
	}

	// 1. Unlink with no open handles immediately cleans up local locks.
	locFile := mustWriteFile(t, l, nmDir.Ino, "locked.db", []byte("data"))
	if err := l.SetLk(ctx, locFile.Ino, inofs.FileLock{Start: 0, End: 10, Type: inofs.LockWrite, Owner: 1}, false); err != nil {
		t.Fatalf("SetLk local: %v", err)
	}
	if _, conflict, err := l.GetLk(ctx, locFile.Ino, inofs.FileLock{Start: 5, End: 8, Type: inofs.LockRead, Owner: 2}); err != nil || !conflict {
		t.Fatalf("GetLk conflict = (%v, %v), want (true, nil)", conflict, err)
	}
	if err := l.Unlink(ctx, nmDir.Ino, "locked.db"); err != nil {
		t.Fatalf("Unlink: %v", err)
	}
	if n := inner.lockCount(locFile.Ino); n != 0 {
		t.Fatalf("stale locks left after local Unlink: %d", n)
	}

	// 2. Unlinked-while-open retains lock until final Release, then cleans it up.
	openAttr, f, err := l.Create(ctx, nmDir.Ino, "open-locked.db", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_TRUNC))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := l.SetLk(ctx, openAttr.Ino, inofs.FileLock{Start: 0, End: 10, Type: inofs.LockWrite, Owner: 7}, false); err != nil {
		t.Fatalf("SetLk open local: %v", err)
	}
	if err := l.Unlink(ctx, nmDir.Ino, "open-locked.db"); err != nil {
		t.Fatalf("Unlink open local: %v", err)
	}
	if n := inner.lockCount(openAttr.Ino); n != 1 {
		t.Fatalf("lock dropped prematurely while handle still open: count=%d", n)
	}
	if err := f.Release(ctx); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if n := inner.lockCount(openAttr.Ino); n != 0 {
		t.Fatalf("stale lock left after final Release of unlinked local file: %d", n)
	}
}

type nonSpecialPassthroughFS struct {
	inofs.BaseFS
}

func TestLocalizeForwardMknodDoesNotBypassIntermediateLayer(t *testing.T) {
	ctx := context.Background()
	specialInner := &specialRecordingFS{MemFS: inofs.NewMemFS()}
	middle := &nonSpecialPassthroughFS{BaseFS: inofs.BaseFS{Inner: specialInner}}
	l := mustNewLocalize(t, middle, Config{
		LocalRoot:         t.TempDir(),
		LocalOnlyPatterns: []string{"node_modules"},
	})

	// Special FIFO on remote dir must NOT jump past `middle` into `specialInner`.
	if _, err := l.Mknod(ctx, inofs.RootIno, "pipe", syscall.S_IFIFO|0o644, 0); !errors.Is(err, inofs.ErrNoSys) {
		t.Fatalf("Mknod FIFO past non-SpecialFS middle = %v, want ErrNoSys", err)
	}
	if specialInner.mknodCalls != 0 {
		t.Fatalf("forwardMknod bypassed intermediate layer: specialInner.mknodCalls = %d", specialInner.mknodCalls)
	}
}

func TestSymlinkRouteReplacedParent(t *testing.T) {
	ctx := t.Context()
	inner := inofs.NewMemFS()
	l := mustNewLocalize(t, inner, Config{LocalRoot: t.TempDir(), Profile: "coding-agent", ApplyBuiltinDefaults: true})
	old, err := l.Mkdir(ctx, inofs.RootIno, "project", 0755)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := l.SymlinkStorage(ctx, old.Ino, "/project/node_modules"); err != nil || got != "local-only" {
		t.Fatalf("before replacement: %s %v", got, err)
	}
	if err = inner.Rename(ctx, inofs.RootIno, "project", inofs.RootIno, "moved", 0); err != nil {
		t.Fatal(err)
	}
	if _, err = inner.Mkdir(ctx, inofs.RootIno, "project", 0755); err != nil {
		t.Fatal(err)
	}
	fresh, err := l.Lookup(ctx, inofs.RootIno, "project")
	if err != nil || fresh.Ino == old.Ino {
		t.Fatalf("replacement %v: %v", fresh, err)
	}
	if _, err := l.SymlinkStorage(ctx, old.Ino, "/project/node_modules"); !errors.Is(err, inofs.ErrStale) {
		t.Fatalf("lost mapping: %v", err)
	}
	// Observe the ordinary write separately. A stale query cannot authorize it.
	a, err := l.Symlink(ctx, old.Ino, "node_modules", "/.deps")
	got, lookupErr := inner.Lookup(ctx, old.Ino, "node_modules")
	t.Logf("old=%d new=%d link=%d err=%v inner=%d err=%v", old.Ino, fresh.Ino, a.Ino, err, got.Ino, lookupErr)
}

func TestSymlinkStorageInherited(t *testing.T) {
	ctx := t.Context()
	inner := inofs.NewMemFS()
	l := mustNewLocalize(t, inner, Config{LocalRoot: t.TempDir(), DeclarativeLocal: func(_ context.Context, p string) bool { return p == "/parent" }})
	parent, err := l.Mkdir(ctx, inofs.RootIno, "parent", 0755)
	if err != nil || !IsLocalIno(parent.Ino) {
		t.Fatalf("parent: %+v %v", parent, err)
	}
	if got, err := l.SymlinkStorage(ctx, parent.Ino, "/parent/link"); err != nil || got != "local-conditional" {
		t.Fatalf("inherited storage: %s %v", got, err)
	}
	a, err := l.Symlink(ctx, parent.Ino, "link", "/target")
	if err != nil || !IsLocalIno(a.Ino) {
		t.Fatalf("inherited link: %+v %v", a, err)
	}
}

func TestSymlinkStorage(t *testing.T) {
	for _, tc := range []struct{ name, leaf, ignore, want string }{
		{"default", "node_modules", "", "local-only"},
		{"venv", ".venv", "", "local-only"},
		{"override", "node_modules", "", "remote-persistent"},
		{"no overlay", "node_modules", "", "remote-persistent"},
		{"verified", "target", "target\n", "local-conditional"},
		{"directory only", "target", "target/\n", "remote-persistent"},
		{"unverified", "target", "", "local-conditional"},
		{"ordinary", "src", "", "remote-persistent"},
		{"declarative", ".git", "", "local-conditional"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			inner := inofs.NewMemFS()
			cfg := Config{LocalRoot: t.TempDir(), Profile: "coding-agent", ApplyBuiltinDefaults: true}
			switch tc.name {
			case "override":
				cfg.RemoteOnlyPatterns = []string{"**/node_modules/**"}
			case "no overlay":
				cfg.LocalRoot = ""
			case "declarative":
				cfg.DeclarativeLocal = func(_ context.Context, p string) bool { return p == "/repo/.git" }
			}
			l := mustNewLocalize(t, inner, cfg)
			parent, err := l.Mkdir(ctx, inofs.RootIno, "repo", 0755)
			if err != nil {
				t.Fatal(err)
			}
			if tc.ignore != "" {
				if _, err = l.Mkdir(ctx, parent.Ino, ".git", 0755); err != nil {
					t.Fatal(err)
				}
				mustWriteFile(t, l, parent.Ino, ".gitignore", []byte(tc.ignore))
			}
			p := "/repo/" + tc.leaf
			for i := 0; i < 2; i++ {
				if got, err := l.SymlinkStorage(ctx, parent.Ino, p); got != tc.want || err != nil {
					t.Fatalf("storage %s, %v want %s", got, err, tc.want)
				}
				if i == 0 {
					a, err := l.Symlink(ctx, parent.Ino, tc.leaf, "/dangling")
					if err != nil || IsLocalIno(a.Ino) != (tc.want != "remote-persistent") {
						t.Fatalf("actual link: %+v %v", a, err)
					}
					if _, err = inner.Lookup(ctx, parent.Ino, tc.leaf); (tc.want == "remote-persistent" && err != nil) || (tc.want != "remote-persistent" && !errors.Is(err, inofs.ErrNotFound)) {
						t.Fatalf("inner lookup: %v", err)
					}
				}
			}
		})
	}
}
