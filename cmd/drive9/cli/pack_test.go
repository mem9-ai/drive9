package cli

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/mountcontrol"
	"github.com/mem9-ai/drive9/pkg/mountstate"
	"github.com/stretchr/testify/require"
)

func TestPackArchiveRoundTripCodingAgentDefaults(t *testing.T) {
	srcLocalRoot := t.TempDir()
	repoRoot := filepath.Join(srcLocalRoot, "overlay", "repo")
	mustWriteFile(t, filepath.Join(repoRoot, ".git", "config"), []byte("[core]\n\trepositoryformatversion = 0\n"), 0o600)
	mustWriteFile(t, filepath.Join(repoRoot, ".git", "HEAD"), []byte("ref: refs/heads/main\n"), 0o644)
	mustWriteFile(t, filepath.Join(repoRoot, "dist", "app.js"), []byte("console.log('packed')\n"), 0o644)
	mustWriteFile(t, filepath.Join(repoRoot, "src", "main.go"), []byte("package main\n"), 0o644)
	if runtime.GOOS != "windows" {
		if err := os.Symlink("config", filepath.Join(repoRoot, ".git", "config.link")); err != nil {
			t.Fatalf("symlink: %v", err)
		}
	}

	var buf bytes.Buffer
	manifest, err := writePackArchive(context.Background(), &buf, packOptions{
		LocalRoot:        srcLocalRoot,
		RemoteRoot:       "/remote/root",
		LocalPrefix:      "repo",
		Profile:          "coding-agent",
		ProfilePackPaths: []string{".git", "dist", "build", "target"},
	})
	if err != nil {
		t.Fatalf("writePackArchive: %v", err)
	}
	wantPaths := []string{"/repo/.git", "/repo/dist"}
	if !reflect.DeepEqual(manifest.Paths, wantPaths) {
		t.Fatalf("manifest paths = %v, want %v", manifest.Paths, wantPaths)
	}

	dstLocalRoot := t.TempDir()
	mustWriteFile(t, filepath.Join(dstLocalRoot, "overlay", "repo", ".git", "stale"), []byte("old"), 0o644)
	gotManifest, err := extractPackArchive(context.Background(), bytes.NewReader(buf.Bytes()), unpackOptions{
		LocalRoot: dstLocalRoot,
		Replace:   true,
	})
	if err != nil {
		t.Fatalf("extractPackArchive: %v", err)
	}
	if !reflect.DeepEqual(gotManifest.Paths, wantPaths) {
		t.Fatalf("unpacked manifest paths = %v, want %v", gotManifest.Paths, wantPaths)
	}
	assertFileContent(t, filepath.Join(dstLocalRoot, "overlay", "repo", ".git", "config"), "[core]\n\trepositoryformatversion = 0\n")
	assertFileContent(t, filepath.Join(dstLocalRoot, "overlay", "repo", "dist", "app.js"), "console.log('packed')\n")
	if _, err := os.Lstat(filepath.Join(dstLocalRoot, "overlay", "repo", ".git", "stale")); !os.IsNotExist(err) {
		t.Fatalf("stale file still exists after replace: err=%v", err)
	}
	if _, err := os.Lstat(filepath.Join(dstLocalRoot, "overlay", "repo", "src", "main.go")); !os.IsNotExist(err) {
		t.Fatalf("non-profile source file was unexpectedly packed: err=%v", err)
	}
	if runtime.GOOS != "windows" {
		link, err := os.Readlink(filepath.Join(dstLocalRoot, "overlay", "repo", ".git", "config.link"))
		if err != nil {
			t.Fatalf("read restored symlink: %v", err)
		}
		if link != "config" {
			t.Fatalf("restored symlink = %q, want config", link)
		}
	}
}

func TestPackArchivePortablePacksExistingLocalOverlayOnly(t *testing.T) {
	srcLocalRoot := t.TempDir()
	repoRoot := filepath.Join(srcLocalRoot, "overlay", "repo")
	mustWriteFile(t, filepath.Join(repoRoot, ".git", "config"), []byte("git\n"), 0o600)
	mustWriteFile(t, filepath.Join(repoRoot, "dist", "app.js"), []byte("bundle\n"), 0o644)
	mustWriteFile(t, filepath.Join(repoRoot, "src", "main.go"), []byte("package main\n"), 0o644)
	mustWriteFile(t, filepath.Join(srcLocalRoot, "cache", "remote-managed.txt"), []byte("not overlay\n"), 0o644)

	var buf bytes.Buffer
	manifest, err := writePackArchive(context.Background(), &buf, packOptions{
		LocalRoot:        srcLocalRoot,
		RemoteRoot:       "/remote/root",
		Profile:          "portable",
		ProfilePackPaths: []string{"/"},
	})
	if err != nil {
		t.Fatalf("writePackArchive: %v", err)
	}
	wantPaths := []string{"/repo"}
	if !reflect.DeepEqual(manifest.Paths, wantPaths) {
		t.Fatalf("manifest paths = %v, want %v", manifest.Paths, wantPaths)
	}
	if !reflect.DeepEqual(manifest.ReplacePaths, wantPaths) {
		t.Fatalf("manifest replace_paths = %v, want %v", manifest.ReplacePaths, wantPaths)
	}
	entries := map[string]bool{}
	for _, entry := range manifest.Entries {
		entries[entry.Path] = true
		if strings.Contains(entry.Path, "remote-managed") || strings.HasPrefix(entry.Path, "/cache/") {
			t.Fatalf("portable packed non-overlay entry: %#v", entry)
		}
	}
	for _, want := range []string{"/repo/.git/config", "/repo/dist/app.js", "/repo/src/main.go"} {
		if !entries[want] {
			t.Fatalf("portable archive missing local overlay entry %s; entries=%v", want, manifest.Entries)
		}
	}

	dstLocalRoot := t.TempDir()
	mustWriteFile(t, filepath.Join(dstLocalRoot, "overlay", "repo", "stale.txt"), []byte("stale\n"), 0o644)
	if _, err := extractPackArchive(context.Background(), bytes.NewReader(buf.Bytes()), unpackOptions{
		LocalRoot: dstLocalRoot,
		Replace:   true,
	}); err != nil {
		t.Fatalf("extractPackArchive: %v", err)
	}
	assertFileContent(t, filepath.Join(dstLocalRoot, "overlay", "repo", ".git", "config"), "git\n")
	assertFileContent(t, filepath.Join(dstLocalRoot, "overlay", "repo", "dist", "app.js"), "bundle\n")
	assertFileContent(t, filepath.Join(dstLocalRoot, "overlay", "repo", "src", "main.go"), "package main\n")
	if _, err := os.Lstat(filepath.Join(dstLocalRoot, "overlay", "repo", "stale.txt")); !os.IsNotExist(err) {
		t.Fatalf("stale portable file still exists after replace: err=%v", err)
	}
}

func TestPackArchiveDefaultReplacePathsRemoveMissingSiblings(t *testing.T) {
	srcLocalRoot := t.TempDir()
	mustWriteFile(t, filepath.Join(srcLocalRoot, "overlay", "repo", ".git", "config"), []byte("git\n"), 0o644)

	var buf bytes.Buffer
	manifest, err := writePackArchive(context.Background(), &buf, packOptions{
		LocalRoot:        srcLocalRoot,
		RemoteRoot:       "/remote/root",
		LocalPrefix:      "repo",
		Profile:          "coding-agent",
		ProfilePackPaths: []string{".git", "dist", "build", "target"},
	})
	if err != nil {
		t.Fatalf("writePackArchive: %v", err)
	}
	wantReplacePaths := []string{"/repo/.git", "/repo/build", "/repo/dist", "/repo/target"}
	if !reflect.DeepEqual(manifest.ReplacePaths, wantReplacePaths) {
		t.Fatalf("manifest replace_paths = %v, want %v", manifest.ReplacePaths, wantReplacePaths)
	}

	dstLocalRoot := t.TempDir()
	mustWriteFile(t, filepath.Join(dstLocalRoot, "overlay", "repo", "dist", "app.js"), []byte("stale\n"), 0o644)
	if _, err := extractPackArchive(context.Background(), bytes.NewReader(buf.Bytes()), unpackOptions{
		LocalRoot: dstLocalRoot,
		Replace:   true,
	}); err != nil {
		t.Fatalf("extractPackArchive: %v", err)
	}
	assertFileContent(t, filepath.Join(dstLocalRoot, "overlay", "repo", ".git", "config"), "git\n")
	if _, err := os.Lstat(filepath.Join(dstLocalRoot, "overlay", "repo", "dist")); !os.IsNotExist(err) {
		t.Fatalf("stale dist still exists after replace_paths tombstone: err=%v", err)
	}
}

func TestPackArchiveRequiresPathsWhenProfileHasNoPackPaths(t *testing.T) {
	var buf bytes.Buffer
	_, err := writePackArchive(context.Background(), &buf, packOptions{
		LocalRoot:  t.TempDir(),
		RemoteRoot: "/remote/root",
		Profile:    "coding-agent",
	})
	if err == nil || !strings.Contains(err.Error(), "[pack] paths") {
		t.Fatalf("writePackArchive error = %v, want missing pack paths error", err)
	}
}

func TestPackRemoteArchivePreservesReplacePathsWhenDefaultRootsAllDeleted(t *testing.T) {
	remoteRoot := "/workspace"
	defaultArchive, err := defaultPackArchivePath(remoteRoot, "coding-agent")
	if err != nil {
		t.Fatalf("defaultPackArchivePath: %v", err)
	}

	var stored []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET /v1/fs" + defaultArchive:
			if len(stored) == 0 {
				http.NotFound(w, r)
				return
			}
			_, _ = w.Write(stored)
		case "PUT /v1/fs" + defaultArchive:
			var err error
			stored, err = io.ReadAll(r.Body)
			if err != nil {
				t.Fatalf("read upload body: %v", err)
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"revision":1}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := client.New(srv.URL, "sk-test")
	c.SetSmallFileThresholdForTests(1 << 30)

	archiveA := t.TempDir()
	mustWriteFile(t, filepath.Join(archiveA, "overlay", "repo", ".git", "config"), []byte("git\n"), 0o644)
	if err := packRemoteArchive(context.Background(), c, defaultArchive, packOptions{
		LocalRoot:        archiveA,
		RemoteRoot:       remoteRoot,
		Profile:          "coding-agent",
		ProfilePackPaths: []string{".git", "dist", "build", "target"},
	}); err != nil {
		t.Fatalf("pack archive A: %v", err)
	}

	archiveB := t.TempDir()
	mustWriteFile(t, filepath.Join(archiveB, "overlay", "repo", "src", "main.go"), []byte("package main\n"), 0o644)
	if err := packRemoteArchive(context.Background(), c, defaultArchive, packOptions{
		LocalRoot:        archiveB,
		RemoteRoot:       remoteRoot,
		Profile:          "coding-agent",
		ProfilePackPaths: []string{".git", "dist", "build", "target"},
	}); err != nil {
		t.Fatalf("pack archive B: %v", err)
	}

	manifest, err := readPackArchiveManifest(context.Background(), bytes.NewReader(stored))
	if err != nil {
		t.Fatalf("read uploaded manifest: %v", err)
	}
	if len(manifest.Paths) != 0 {
		t.Fatalf("archive B paths = %v, want empty after all default roots deleted", manifest.Paths)
	}
	if len(manifest.Entries) != 0 {
		t.Fatalf("archive B entries = %v, want empty after all default roots deleted", manifest.Entries)
	}
	wantReplacePaths := []string{"/repo/.git", "/repo/build", "/repo/dist", "/repo/target"}
	if !reflect.DeepEqual(manifest.ReplacePaths, wantReplacePaths) {
		t.Fatalf("archive B replace_paths = %v, want %v", manifest.ReplacePaths, wantReplacePaths)
	}

	dstLocalRoot := t.TempDir()
	mustWriteFile(t, filepath.Join(dstLocalRoot, "overlay", "repo", ".git", "config"), []byte("stale git\n"), 0o644)
	mustWriteFile(t, filepath.Join(dstLocalRoot, "overlay", "repo", "src", "main.go"), []byte("keep source\n"), 0o644)
	if _, err := extractPackArchive(context.Background(), bytes.NewReader(stored), unpackOptions{
		LocalRoot: dstLocalRoot,
		Replace:   true,
	}); err != nil {
		t.Fatalf("extract archive B: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(dstLocalRoot, "overlay", "repo", ".git")); !os.IsNotExist(err) {
		t.Fatalf("stale .git still exists after replace tombstone: err=%v", err)
	}
	assertFileContent(t, filepath.Join(dstLocalRoot, "overlay", "repo", "src", "main.go"), "keep source\n")
}

func TestResolvePackSourcesMapsRemoteRootToLocalOverlay(t *testing.T) {
	localRoot := t.TempDir()
	mustWriteFile(t, filepath.Join(localRoot, "overlay", "repo", ".git", "config"), []byte("git"), 0o644)

	sources, err := resolvePackSources(packOptions{
		LocalRoot:  localRoot,
		RemoteRoot: "/remote/root",
		Paths:      []string{"/remote/root/repo/.git"},
	})
	if err != nil {
		t.Fatalf("resolvePackSources: %v", err)
	}
	if len(sources) != 1 {
		t.Fatalf("sources = %v, want one", sources)
	}
	if sources[0].ArchivePath != "/repo/.git" {
		t.Fatalf("ArchivePath = %q, want /repo/.git", sources[0].ArchivePath)
	}
	if sources[0].RemotePath != "/remote/root/repo/.git" {
		t.Fatalf("RemotePath = %q, want /remote/root/repo/.git", sources[0].RemotePath)
	}
	wantLocal := filepath.Join(localRoot, "overlay", "repo", ".git")
	if sources[0].LocalPath != wantLocal {
		t.Fatalf("LocalPath = %q, want %q", sources[0].LocalPath, wantLocal)
	}
}

func TestExtractPackArchiveRejectsUnsafeEntry(t *testing.T) {
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	manifest := []byte(`{"format":"drive9.pack.v1","version":1,"paths":["/repo/.git"]}`)
	if err := tw.WriteHeader(&tar.Header{Name: packManifestEntryName, Mode: 0o644, Size: int64(len(manifest))}); err != nil {
		t.Fatalf("manifest header: %v", err)
	}
	if _, err := tw.Write(manifest); err != nil {
		t.Fatalf("manifest write: %v", err)
	}
	data := []byte("escape")
	if err := tw.WriteHeader(&tar.Header{Name: packArchiveEntryPrefix + "../escape", Typeflag: tar.TypeReg, Mode: 0o644, Size: int64(len(data))}); err != nil {
		t.Fatalf("unsafe header: %v", err)
	}
	if _, err := tw.Write(data); err != nil {
		t.Fatalf("unsafe write: %v", err)
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("tar close: %v", err)
	}
	if err := gz.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}

	_, err := extractPackArchive(context.Background(), bytes.NewReader(buf.Bytes()), unpackOptions{
		LocalRoot: t.TempDir(),
		Replace:   true,
	})
	if err == nil || !strings.Contains(err.Error(), "unsafe pack entry path") {
		t.Fatalf("extractPackArchive error = %v, want unsafe path error", err)
	}
}

func TestExtractPackArchiveDoesNotReplaceUntilArchiveValidated(t *testing.T) {
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	manifest := []byte(`{"format":"drive9.pack.v1","version":1,"paths":["/repo/.git"]}`)
	if err := tw.WriteHeader(&tar.Header{Name: packManifestEntryName, Mode: 0o644, Size: int64(len(manifest))}); err != nil {
		t.Fatalf("manifest header: %v", err)
	}
	if _, err := tw.Write(manifest); err != nil {
		t.Fatalf("manifest write: %v", err)
	}
	data := []byte("escape")
	if err := tw.WriteHeader(&tar.Header{Name: packArchiveEntryPrefix + "../escape", Typeflag: tar.TypeReg, Mode: 0o644, Size: int64(len(data))}); err != nil {
		t.Fatalf("unsafe header: %v", err)
	}
	if _, err := tw.Write(data); err != nil {
		t.Fatalf("unsafe write: %v", err)
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("tar close: %v", err)
	}
	if err := gz.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}

	localRoot := t.TempDir()
	mustWriteFile(t, filepath.Join(localRoot, "overlay", "repo", ".git", "config"), []byte("old\n"), 0o644)
	_, err := extractPackArchive(context.Background(), bytes.NewReader(buf.Bytes()), unpackOptions{
		LocalRoot: localRoot,
		Replace:   true,
	})
	if err == nil || !strings.Contains(err.Error(), "unsafe pack entry path") {
		t.Fatalf("extractPackArchive error = %v, want unsafe path error", err)
	}
	assertFileContent(t, filepath.Join(localRoot, "overlay", "repo", ".git", "config"), "old\n")
}

// A symlink target is resolved relative to the link's own directory, so a
// nested relative target inside the overlay is restored while an absolute or
// climbing one is refused: the archive is tenant-writable input and a link to
// /etc/passwd (or to the user's home) would be followed by later local tooling.
func TestExtractPackArchiveSymlinkTargetConfinement(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink semantics differ on Windows")
	}
	build := func(t *testing.T, links map[string]string) []byte {
		t.Helper()
		var buf bytes.Buffer
		gz := gzip.NewWriter(&buf)
		tw := tar.NewWriter(gz)
		manifest := []byte(`{"format":"drive9.pack.v1","version":1,"paths":["/repo"]}`)
		if err := tw.WriteHeader(&tar.Header{Name: packManifestEntryName, Mode: 0o644, Size: int64(len(manifest))}); err != nil {
			t.Fatalf("manifest header: %v", err)
		}
		if _, err := tw.Write(manifest); err != nil {
			t.Fatalf("manifest write: %v", err)
		}
		for name, target := range links {
			if err := tw.WriteHeader(&tar.Header{Name: packArchiveEntryPrefix + name, Typeflag: tar.TypeSymlink, Linkname: target, Mode: 0o777}); err != nil {
				t.Fatalf("symlink header %s: %v", name, err)
			}
		}
		if err := tw.Close(); err != nil {
			t.Fatalf("tar close: %v", err)
		}
		if err := gz.Close(); err != nil {
			t.Fatalf("gzip close: %v", err)
		}
		return buf.Bytes()
	}

	for _, tc := range []struct {
		name   string
		links  map[string]string
		wantOK bool
	}{
		{name: "absolute target", links: map[string]string{"repo/absolute": "/opt/tool/bin/python"}},
		{name: "parent escape", links: map[string]string{"repo/pkg-link": "../../../outside/pkg"}},
		{name: "sibling escape", links: map[string]string{"repo/deep/pkg-link": "../../../../store/pkg"}},
		{name: "safe nested relative", links: map[string]string{"repo/pkg-link": "../store/pkg"}, wantOK: true},
		{name: "safe sibling relative", links: map[string]string{"repo/deep/pkg-link": "../store/pkg"}, wantOK: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			localRoot := t.TempDir()
			_, err := extractPackArchive(context.Background(), bytes.NewReader(build(t, tc.links)), unpackOptions{
				LocalRoot: localRoot,
				Replace:   true,
			})
			if tc.wantOK {
				if err != nil {
					t.Fatalf("extractPackArchive: %v", err)
				}
				for name, want := range tc.links {
					got, readErr := os.Readlink(filepath.Join(localRoot, "overlay", filepath.FromSlash(name)))
					if readErr != nil {
						t.Fatalf("readlink %s: %v", name, readErr)
					}
					if got != want {
						t.Fatalf("symlink %s = %q, want %q", name, got, want)
					}
				}
				return
			}
			if err == nil {
				t.Fatalf("extractPackArchive accepted an escaping symlink target")
			}
			if !strings.Contains(err.Error(), "pack symlink") {
				t.Fatalf("error = %v, want a pack symlink confinement error", err)
			}
			// Nothing may be materialized outside the overlay by the failed unpack.
			if _, statErr := os.Lstat(filepath.Join(localRoot, "outside")); statErr == nil {
				t.Fatal("unpack created a path outside the overlay")
			}
		})
	}
}

func TestExtractPackArchiveRejectsInvalidSymlinkTarget(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink semantics differ on Windows")
	}
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	manifest := []byte(`{"format":"drive9.pack.v1","version":1,"paths":["/repo/link"]}`)
	if err := tw.WriteHeader(&tar.Header{Name: packManifestEntryName, Mode: 0o644, Size: int64(len(manifest))}); err != nil {
		t.Fatalf("manifest header: %v", err)
	}
	if _, err := tw.Write(manifest); err != nil {
		t.Fatalf("manifest write: %v", err)
	}
	if err := tw.WriteHeader(&tar.Header{Name: packArchiveEntryPrefix + "repo/link", Typeflag: tar.TypeSymlink, Linkname: "", Mode: 0o777}); err != nil {
		t.Fatalf("symlink header: %v", err)
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("tar close: %v", err)
	}
	if err := gz.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}

	_, err := extractPackArchive(context.Background(), bytes.NewReader(buf.Bytes()), unpackOptions{
		LocalRoot: t.TempDir(),
		Replace:   true,
	})
	if err == nil || !strings.Contains(err.Error(), "unsafe pack symlink target") {
		t.Fatalf("extractPackArchive error = %v, want unsafe symlink target error", err)
	}
}

func TestExtractPackArchiveRejectsSymlinkAncestor(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink semantics differ on Windows")
	}
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	manifest := []byte(`{"format":"drive9.pack.v1","version":1,"paths":["/repo"]}`)
	if err := tw.WriteHeader(&tar.Header{Name: packManifestEntryName, Mode: 0o644, Size: int64(len(manifest))}); err != nil {
		t.Fatalf("manifest header: %v", err)
	}
	if _, err := tw.Write(manifest); err != nil {
		t.Fatalf("manifest write: %v", err)
	}
	if err := tw.WriteHeader(&tar.Header{Name: packArchiveEntryPrefix + "repo", Typeflag: tar.TypeSymlink, Linkname: "safe", Mode: 0o777}); err != nil {
		t.Fatalf("symlink header: %v", err)
	}
	data := []byte("content")
	if err := tw.WriteHeader(&tar.Header{Name: packArchiveEntryPrefix + "repo/file.txt", Typeflag: tar.TypeReg, Mode: 0o644, Size: int64(len(data))}); err != nil {
		t.Fatalf("file header: %v", err)
	}
	if _, err := tw.Write(data); err != nil {
		t.Fatalf("file write: %v", err)
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("tar close: %v", err)
	}
	if err := gz.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}

	_, err := extractPackArchive(context.Background(), bytes.NewReader(buf.Bytes()), unpackOptions{
		LocalRoot: t.TempDir(),
		Replace:   true,
	})
	if err == nil || !strings.Contains(err.Error(), "refusing to unpack through symlink") {
		t.Fatalf("extractPackArchive error = %v, want symlink ancestor error", err)
	}
}

func TestExtractPackArchiveRejectsSymlinkOverlayRoot(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink semantics differ on Windows")
	}
	srcLocalRoot := t.TempDir()
	mustWriteFile(t, filepath.Join(srcLocalRoot, "overlay", "repo", ".git", "config"), []byte("git\n"), 0o644)
	var buf bytes.Buffer
	if _, err := writePackArchive(context.Background(), &buf, packOptions{
		LocalRoot:  srcLocalRoot,
		RemoteRoot: "/remote/root",
		Paths:      []string{"repo/.git"},
	}); err != nil {
		t.Fatalf("writePackArchive: %v", err)
	}

	dstLocalRoot := t.TempDir()
	outside := t.TempDir()
	if err := os.Symlink(outside, filepath.Join(dstLocalRoot, "overlay")); err != nil {
		t.Fatalf("symlink overlay: %v", err)
	}
	_, err := extractPackArchive(context.Background(), bytes.NewReader(buf.Bytes()), unpackOptions{
		LocalRoot: dstLocalRoot,
		Replace:   true,
	})
	if err == nil || !strings.Contains(err.Error(), "refusing to unpack through symlink") {
		t.Fatalf("extractPackArchive error = %v, want symlink overlay error", err)
	}
}

func TestExtractPackArchiveRequiresManifest(t *testing.T) {
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	data := []byte("content")
	if err := tw.WriteHeader(&tar.Header{Name: packArchiveEntryPrefix + "repo/.git/config", Typeflag: tar.TypeReg, Mode: 0o644, Size: int64(len(data))}); err != nil {
		t.Fatalf("entry header: %v", err)
	}
	if _, err := tw.Write(data); err != nil {
		t.Fatalf("entry write: %v", err)
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("tar close: %v", err)
	}
	if err := gz.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}

	_, err := extractPackArchive(context.Background(), bytes.NewReader(buf.Bytes()), unpackOptions{
		LocalRoot: t.TempDir(),
		Replace:   true,
	})
	if err == nil || !strings.Contains(err.Error(), "missing leading") {
		t.Fatalf("extractPackArchive error = %v, want missing manifest error", err)
	}
}

func TestPackRemoteArchiveUploadsPackFile(t *testing.T) {
	localRoot := t.TempDir()
	mustWriteFile(t, filepath.Join(localRoot, "overlay", "repo", "dist", "app.js"), []byte("bundle\n"), 0o644)

	var uploaded []byte
	var gotTags []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "PUT /v1/fs/packs/archive.tar.gz":
			gotTags = append([]string(nil), r.Header.Values("X-Dat9-Tag")...)
			var err error
			uploaded, err = io.ReadAll(r.Body)
			if err != nil {
				t.Fatalf("read upload body: %v", err)
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"revision":1}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := client.New(srv.URL, "sk-test")
	c.SetSmallFileThresholdForTests(1 << 30)
	if err := packRemoteArchive(context.Background(), c, "/packs/archive.tar.gz", packOptions{
		LocalRoot:  localRoot,
		RemoteRoot: "/remote",
		Profile:    "coding-agent",
		Paths:      []string{"repo/dist"},
	}); err != nil {
		t.Fatalf("packRemoteArchive: %v", err)
	}
	if len(uploaded) == 0 {
		t.Fatal("server did not receive archive bytes")
	}
	wantTags := []string{"drive9.pack.format=drive9.pack.v1", "drive9.pack.profile=coding-agent"}
	if !reflect.DeepEqual(gotTags, wantTags) {
		t.Fatalf("X-Dat9-Tag = %v, want %v", gotTags, wantTags)
	}

	dstLocalRoot := t.TempDir()
	if _, err := extractPackArchive(context.Background(), bytes.NewReader(uploaded), unpackOptions{
		LocalRoot: dstLocalRoot,
		Replace:   true,
	}); err != nil {
		t.Fatalf("extract uploaded archive: %v", err)
	}
	assertFileContent(t, filepath.Join(dstLocalRoot, "overlay", "repo", "dist", "app.js"), "bundle\n")
}

func TestDefaultPackArchivePath(t *testing.T) {
	got, err := defaultPackArchivePath("/remote/root", "coding-agent")
	if err != nil {
		t.Fatalf("defaultPackArchivePath: %v", err)
	}
	if !strings.HasPrefix(got, defaultPackRoot+"/root-") || !strings.HasSuffix(got, ".tar.gz") {
		t.Fatalf("default archive path = %q, want hidden pack path", got)
	}
	if strings.Contains(got, "coding-agent") {
		t.Fatalf("default archive path = %q, should not include profile name", got)
	}
	custom, err := defaultPackArchivePath("/remote/root", "with-pack")
	if err != nil {
		t.Fatalf("defaultPackArchivePath custom: %v", err)
	}
	if !strings.HasPrefix(custom, defaultPackRoot+"/root-") || !strings.HasSuffix(custom, ".tar.gz") {
		t.Fatalf("custom default archive path = %q, want flat hidden pack path", custom)
	}
	if strings.Contains(custom, "with-pack") {
		t.Fatalf("custom default archive path = %q, should not include profile name", custom)
	}
	if custom == got {
		t.Fatalf("custom default archive path = %q, want profile-isolated path distinct from %q", custom, got)
	}
}

func TestDefaultPackArchivePathSeparatesProfilesForSameRemoteRoot(t *testing.T) {
	remoteRoot := "/remote/root"
	codingArchive, err := defaultPackArchivePath(remoteRoot, "coding-agent")
	if err != nil {
		t.Fatalf("defaultPackArchivePath coding-agent: %v", err)
	}
	customArchive, err := defaultPackArchivePath(remoteRoot, "with-pack")
	if err != nil {
		t.Fatalf("defaultPackArchivePath custom: %v", err)
	}
	if codingArchive == customArchive {
		t.Fatalf("default archive path collision for same remote root: %q", codingArchive)
	}

	stored := map[string][]byte{}
	var readErr error
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut || !strings.HasPrefix(r.URL.Path, "/v1/fs"+defaultPackRoot+"/") {
			http.NotFound(w, r)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			readErr = err
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		stored[strings.TrimPrefix(r.URL.Path, "/v1/fs")] = append([]byte(nil), body...)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"revision":1}`))
	}))
	defer srv.Close()

	localRoot := t.TempDir()
	mustWriteFile(t, filepath.Join(localRoot, "overlay", ".git", "config"), []byte("git\n"), 0o644)
	mustWriteFile(t, filepath.Join(localRoot, "overlay", "dist", "app.js"), []byte("bundle\n"), 0o644)
	c := client.New(srv.URL, "sk-test")
	c.SetSmallFileThresholdForTests(1 << 30)

	if err := packRemoteArchive(context.Background(), c, codingArchive, packOptions{
		LocalRoot:        localRoot,
		RemoteRoot:       remoteRoot,
		Profile:          "coding-agent",
		ProfilePackPaths: []string{".git"},
	}); err != nil {
		t.Fatalf("pack coding-agent archive: %v", err)
	}
	if err := packRemoteArchive(context.Background(), c, customArchive, packOptions{
		LocalRoot:        localRoot,
		RemoteRoot:       remoteRoot,
		Profile:          "with-pack",
		ProfilePackPaths: []string{"dist"},
	}); err != nil {
		t.Fatalf("pack custom archive: %v", err)
	}
	if readErr != nil {
		t.Fatalf("read upload body: %v", readErr)
	}
	if len(stored) != 2 {
		t.Fatalf("stored archive count = %d, want 2; paths=%v", len(stored), reflect.ValueOf(stored).MapKeys())
	}

	codingManifest, err := readPackArchiveManifest(context.Background(), bytes.NewReader(stored[codingArchive]))
	if err != nil {
		t.Fatalf("read coding-agent manifest: %v", err)
	}
	if codingManifest.Profile != "coding-agent" || !reflect.DeepEqual(codingManifest.Paths, []string{"/.git"}) {
		t.Fatalf("coding-agent manifest profile/paths = %q/%v, want coding-agent/[/.git]", codingManifest.Profile, codingManifest.Paths)
	}
	customManifest, err := readPackArchiveManifest(context.Background(), bytes.NewReader(stored[customArchive]))
	if err != nil {
		t.Fatalf("read custom manifest: %v", err)
	}
	if customManifest.Profile != "with-pack" || !reflect.DeepEqual(customManifest.Paths, []string{"/dist"}) {
		t.Fatalf("custom manifest profile/paths = %q/%v, want with-pack/[/dist]", customManifest.Profile, customManifest.Paths)
	}
}

func TestPackMountProfileOverrideUsesEffectiveProfilePackPaths(t *testing.T) {
	writeTestProfile(t, "with-pack", "[pack]\ndist\n")

	mountPoint := t.TempDir()
	localRoot := t.TempDir()
	mustWriteFile(t, filepath.Join(localRoot, "overlay", ".git", "config"), []byte("git\n"), 0o644)
	mustWriteFile(t, filepath.Join(localRoot, "overlay", "dist", "app.js"), []byte("bundle\n"), 0o644)
	_, err := mountstate.WriteProcessState(mountPoint, mountstate.ProcessState{
		ControlSocket: fixedArchiveSocket(t, ""),
		PID:           os.Getpid(),
		MountPoint:    mountPoint,
		RemoteRoot:    "/remote",
		Profile:       "coding-agent",
		LocalRoot:     localRoot,
		PackPaths:     []string{".git"},
	})
	if err != nil {
		t.Fatalf("WriteProcessState: %v", err)
	}

	var uploaded []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET /v1/fs/packs/custom.tar.gz":
			http.NotFound(w, r)
		case "PUT /v1/fs/packs/custom.tar.gz":
			var err error
			uploaded, err = io.ReadAll(r.Body)
			if err != nil {
				t.Fatalf("read upload body: %v", err)
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"revision":1}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	c := client.New(srv.URL, "sk-test")
	c.SetSmallFileThresholdForTests(1 << 30)

	if err := Pack(c, []string{"--mount", mountPoint, "--profile", "with-pack", ":/packs/custom.tar.gz"}); err != nil {
		t.Fatalf("Pack: %v", err)
	}
	manifest, err := readPackArchiveManifest(context.Background(), bytes.NewReader(uploaded))
	if err != nil {
		t.Fatalf("read uploaded manifest: %v", err)
	}
	if manifest.Profile != "with-pack" {
		t.Fatalf("manifest profile = %q, want with-pack", manifest.Profile)
	}
	if !reflect.DeepEqual(manifest.Paths, []string{"/dist"}) {
		t.Fatalf("manifest paths = %v, want custom profile pack path only", manifest.Paths)
	}
	for _, entry := range manifest.Entries {
		if strings.HasPrefix(entry.Path, "/.git") {
			t.Fatalf("mounted coding-agent pack path leaked into custom profile archive: %#v", entry)
		}
	}
}

func TestPackMountProfileNoneDoesNotUseMountPackPaths(t *testing.T) {
	mountPoint := t.TempDir()
	localRoot := t.TempDir()
	mustWriteFile(t, filepath.Join(localRoot, "overlay", ".git", "config"), []byte("git\n"), 0o644)
	_, err := mountstate.WriteProcessState(mountPoint, mountstate.ProcessState{
		ControlSocket: fixedArchiveSocket(t, ""),
		PID:           os.Getpid(),
		MountPoint:    mountPoint,
		RemoteRoot:    "/remote",
		Profile:       "coding-agent",
		LocalRoot:     localRoot,
		PackPaths:     []string{".git"},
	})
	if err != nil {
		t.Fatalf("WriteProcessState: %v", err)
	}

	uploadCalled := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut {
			uploadCalled = true
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()
	c := client.New(srv.URL, "sk-test")
	c.SetSmallFileThresholdForTests(1 << 30)

	err = Pack(c, []string{"--mount", mountPoint, "--profile", "none", ":/packs/none.tar.gz"})
	if err == nil || !strings.Contains(err.Error(), "[pack] paths") {
		t.Fatalf("Pack error = %v, want missing pack paths error", err)
	}
	if uploadCalled {
		t.Fatal("pack uploaded archive using mount-state pack paths despite --profile=none")
	}
}

func TestRunUmountPacksAfterUnmount(t *testing.T) {
	state := mountstate.ProcessState{
		ControlSocket: "fixture.sock",
		PID:           1234,
		MountPoint:    "/mnt/drive9",
		RemoteRoot:    "/remote",
		Profile:       "coding-agent",
		LocalRoot:     filepath.Join(t.TempDir(), "local"),
		PackPaths:     []string{".git"},
	}
	var calls []string
	var gotPaths []string
	deps := umountDeps{
		requestStatus: fixedArchiveStatus(""),
		goos:          "linux",
		lookPath:      fakeLookPath(map[string]bool{"fusermount3": true}),
		run: func(argv []string) error {
			calls = append(calls, "run")
			return nil
		},
		readProcessState: func(mountPoint string) (mountstate.ProcessState, string, error) {
			if mountPoint != "/mnt/drive9" {
				t.Fatalf("readProcessState mountPoint = %q", mountPoint)
			}
			return state, "/tmp/drive9.pid", nil
		},
		readPID: func(mountPoint string) (int, string, error) {
			if mountPoint != "/mnt/drive9" {
				t.Fatalf("readPID mountPoint = %q", mountPoint)
			}
			return state.PID, "/tmp/drive9.pid", nil
		},
		pidAlive: func(pid int) bool {
			if pid != state.PID {
				t.Fatalf("pidAlive pid = %d", pid)
			}
			return false
		},
		packAfterUnmount: func(ctx context.Context, gotState mountstate.ProcessState, archives []string, paths []string) error {
			calls = append(calls, "pack")
			if !reflect.DeepEqual(gotState, state) {
				t.Fatalf("pack state = %#v, want %#v", gotState, state)
			}
			defaultArchive, err := defaultPackArchivePath(state.RemoteRoot, state.Profile)
			if err != nil {
				t.Fatal(err)
			}
			wantArchives := []string{":" + defaultArchive, ":/packs/archive.tar.gz"}
			if !reflect.DeepEqual(archives, wantArchives) {
				t.Fatalf("archives = %v, want %v", archives, wantArchives)
			}
			gotPaths = append([]string(nil), paths...)
			return nil
		},
		now:       time.Now,
		sleep:     func(time.Duration) {},
		printErrf: func(string, ...any) {},
	}
	if err := runUmount([]string{"--pack", ":/packs/archive.tar.gz", "--pack-path", ".git", "/mnt/drive9"}, deps); err != nil {
		t.Fatalf("runUmount: %v", err)
	}
	if !reflect.DeepEqual(calls, []string{"run", "pack"}) {
		t.Fatalf("calls = %v, want run then pack", calls)
	}
	if !reflect.DeepEqual(gotPaths, []string{".git"}) {
		t.Fatalf("pack paths = %v, want [.git]", gotPaths)
	}
}

func TestRunUmountAutoPacksLegacyMainMount(t *testing.T) {
	state := mountstate.ProcessState{
		ControlSocket: "fixture.sock",
		PID:           1234,
		MountPoint:    "/mnt/drive9",
		RemoteRoot:    "/remote",
		Profile:       "coding-agent",
		LocalRoot:     filepath.Join(t.TempDir(), "local"),
		PackPaths:     []string{".git"},
	}
	var gotArchives []string
	deps := umountDeps{
		requestStatus: func(context.Context, string, time.Duration) (*mountcontrol.StatusResponse, error) {
			return &mountcontrol.StatusResponse{OK: true, MountPoint: state.MountPoint, PID: state.PID}, nil
		},
		goos:     "linux",
		lookPath: fakeLookPath(map[string]bool{"fusermount3": true}),
		run:      func(argv []string) error { return nil },
		readProcessState: func(string) (mountstate.ProcessState, string, error) {
			return state, "/tmp/drive9.pid", nil
		},
		readPID: func(string) (int, string, error) {
			return state.PID, "/tmp/drive9.pid", nil
		},
		pidAlive: func(int) bool { return false },
		packAfterUnmount: func(ctx context.Context, gotState mountstate.ProcessState, archives []string, paths []string) error {
			gotArchives = append([]string(nil), archives...)
			if len(paths) != 0 {
				t.Fatalf("auto pack paths = %v, want profile defaults", paths)
			}
			return nil
		},
		now:       time.Now,
		sleep:     func(time.Duration) {},
		printErrf: func(string, ...any) {},
	}
	if err := runUmount([]string{"/mnt/drive9"}, deps); err != nil {
		t.Fatalf("runUmount: %v", err)
	}
	defaultArchive, err := defaultPackArchivePath(state.RemoteRoot, state.Profile)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(gotArchives, []string{":" + defaultArchive}) {
		t.Fatalf("archives = %v, want default archive", gotArchives)
	}
}

func TestRunUmountDoesNotAutoPackWhenProfileHasNoPackPaths(t *testing.T) {
	state := mountstate.ProcessState{
		PID:        1234,
		MountPoint: "/mnt/drive9",
		RemoteRoot: "/remote",
		Profile:    "coding-agent",
		LocalRoot:  filepath.Join(t.TempDir(), "local"),
	}
	packCalled := false
	deps := umountDeps{
		goos:     "linux",
		lookPath: fakeLookPath(map[string]bool{"fusermount3": true}),
		run:      func(argv []string) error { return nil },
		readProcessState: func(string) (mountstate.ProcessState, string, error) {
			return state, "/tmp/drive9.pid", nil
		},
		readPID: func(string) (int, string, error) {
			return state.PID, "/tmp/drive9.pid", nil
		},
		pidAlive: func(int) bool { return false },
		packAfterUnmount: func(context.Context, mountstate.ProcessState, []string, []string) error {
			packCalled = true
			return nil
		},
		now:       time.Now,
		sleep:     func(time.Duration) {},
		printErrf: func(string, ...any) {},
	}
	if err := runUmount([]string{"/mnt/drive9"}, deps); err != nil {
		t.Fatalf("runUmount: %v", err)
	}
	if packCalled {
		t.Fatal("packAfterUnmount was called for a profile with no pack paths")
	}
}

func TestPackAuthFromMountStateUsesCredentialSnapshot(t *testing.T) {
	state := mountstate.ProcessState{
		Server:         "https://mounted.example",
		CredentialKind: mountstate.CredentialKindToken,
		Token:          "mounted-token",
	}
	got, err := packAuthFromMountState(state)
	if err != nil {
		t.Fatalf("packAuthFromMountState: %v", err)
	}
	want := mountPackAuth{Server: "https://mounted.example", Token: "mounted-token"}
	if got != want {
		t.Fatalf("pack auth = %#v, want %#v", got, want)
	}
}

func TestMountCmdUnpacksBeforeFuseMount(t *testing.T) {
	stubMountProfileAppendLogProbe(t)
	oldMountFuse := mountFuse
	t.Cleanup(func() { mountFuse = oldMountFuse })

	srcLocalRoot := t.TempDir()
	mustWriteFile(t, filepath.Join(srcLocalRoot, "overlay", "repo", ".git", "config"), []byte("restored\n"), 0o644)
	var archive bytes.Buffer
	if _, err := writePackArchive(context.Background(), &archive, packOptions{
		LocalRoot:  srcLocalRoot,
		RemoteRoot: "/remote",
		Paths:      []string{"repo/.git"},
	}); err != nil {
		t.Fatalf("writePackArchive: %v", err)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET /v1/fs/packs/archive.tar.gz":
			_, _ = w.Write(archive.Bytes())
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	localRoot := t.TempDir()
	var got *mountFuseOptions
	mountFuse = func(opts *mountFuseOptions) error {
		copied := *opts
		got = &copied
		return nil
	}

	if err := MountCmd([]string{
		"--foreground",
		"--mode", "fuse",
		"--server", srv.URL,
		"--api-key", "sk-test",
		"--profile", "coding-agent",
		"--local-root", localRoot,
		"--unpack", ":/packs/archive.tar.gz",
		t.TempDir(),
	}); err != nil {
		t.Fatalf("MountCmd: %v", err)
	}
	if got == nil {
		t.Fatal("mountFuse was not called")
	}
	assertFileContent(t, filepath.Join(localRoot, "overlay", "repo", ".git", "config"), "restored\n")
}

func TestMountCmdAutoUnpacksCodingAgentPackBeforeFuseMount(t *testing.T) {
	stubMountProfileAppendLogProbe(t)
	oldMountFuse := mountFuse
	t.Cleanup(func() { mountFuse = oldMountFuse })
	writeTestProfile(t, "with-pack", "[pack]\n.git\n")

	srcLocalRoot := t.TempDir()
	mustWriteFile(t, filepath.Join(srcLocalRoot, "overlay", "repo", ".git", "config"), []byte("auto-restored\n"), 0o644)
	var archive bytes.Buffer
	if _, err := writePackArchive(context.Background(), &archive, packOptions{
		LocalRoot:  srcLocalRoot,
		RemoteRoot: "/remote",
		Paths:      []string{"repo/.git"},
	}); err != nil {
		t.Fatalf("writePackArchive: %v", err)
	}
	defaultArchive, err := defaultPackArchivePath("/remote", "with-pack")
	if err != nil {
		t.Fatal(err)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET /v1/fs" + defaultArchive:
			_, _ = w.Write(archive.Bytes())
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	localRoot := t.TempDir()
	mountFuse = func(opts *mountFuseOptions) error { return nil }

	if err := MountCmd([]string{
		"--foreground",
		"--mode", "fuse",
		"--server", srv.URL,
		"--api-key", "sk-test",
		"--profile", "with-pack",
		"--local-root", localRoot,
		":/remote",
		t.TempDir(),
	}); err != nil {
		t.Fatalf("MountCmd: %v", err)
	}
	assertFileContent(t, filepath.Join(localRoot, "overlay", "repo", ".git", "config"), "auto-restored\n")
}

func writeTestProfile(t *testing.T, name string, body string) {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	dir := filepath.Join(home, ".drive9", "profiles")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("MkdirAll(%s): %v", dir, err)
	}
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatalf("WriteFile(%s): %v", path, err)
	}
}

func mustWriteFile(t *testing.T, path string, data []byte, mode os.FileMode) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("MkdirAll(%s): %v", filepath.Dir(path), err)
	}
	if err := os.WriteFile(path, data, mode); err != nil {
		t.Fatalf("WriteFile(%s): %v", path, err)
	}
}

func assertFileContent(t *testing.T, path string, want string) {
	t.Helper()
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", path, err)
	}
	if string(got) != want {
		t.Fatalf("ReadFile(%s) = %q, want %q", path, got, want)
	}
}

// A link graph can compose into an escape even when every target is lexically
// inside the overlay: "repo/s -> .." and "repo/a -> s/../outside" cleans to
// overlay/repo/outside but resolves one level above the overlay once "s" is
// followed. The staged graph is validated with the links materialized.
func TestExtractPackArchiveRejectsComposedSymlinkEscape(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink semantics differ on Windows")
	}
	build := func(t *testing.T, forward bool) []byte {
		t.Helper()
		type entry struct{ name, target string }
		entries := []entry{
			{"repo/s", ".."},
			{"repo/a", "s/../outside"},
		}
		if forward {
			entries = []entry{
				{"repo/a", "s/../outside"},
				{"repo/s", ".."},
			}
		}
		var buf bytes.Buffer
		gz := gzip.NewWriter(&buf)
		tw := tar.NewWriter(gz)
		manifest := []byte(`{"format":"drive9.pack.v1","version":1,"paths":["/repo"]}`)
		if err := tw.WriteHeader(&tar.Header{Name: packManifestEntryName, Mode: 0o644, Size: int64(len(manifest))}); err != nil {
			t.Fatalf("manifest header: %v", err)
		}
		if _, err := tw.Write(manifest); err != nil {
			t.Fatalf("manifest write: %v", err)
		}
		for _, e := range entries {
			if err := tw.WriteHeader(&tar.Header{Name: packArchiveEntryPrefix + e.name, Typeflag: tar.TypeSymlink, Linkname: e.target, Mode: 0o777}); err != nil {
				t.Fatalf("symlink header %s: %v", e.name, err)
			}
		}
		if err := tw.Close(); err != nil {
			t.Fatalf("tar close: %v", err)
		}
		if err := gz.Close(); err != nil {
			t.Fatalf("gzip close: %v", err)
		}
		return buf.Bytes()
	}

	for _, forward := range []bool{false, true} {
		name := "backward reference"
		if forward {
			name = "forward reference"
		}
		t.Run(name, func(t *testing.T) {
			localRoot := t.TempDir()
			_, err := extractPackArchive(context.Background(), bytes.NewReader(build(t, forward)), unpackOptions{
				LocalRoot: localRoot,
				Replace:   true,
			})
			if err == nil {
				t.Fatal("extractPackArchive accepted a composed symlink escape")
			}
			if !strings.Contains(err.Error(), "resolves outside the local overlay root") {
				t.Fatalf("error = %v, want a composed escape error", err)
			}
			// Nothing was installed.
			if _, statErr := os.Lstat(filepath.Join(localRoot, "overlay", "repo")); statErr == nil {
				t.Fatal("rejected archive was installed anyway")
			}
		})
	}
}

// A composed chain that stays inside the overlay must still restore.
func TestExtractPackArchiveAllowsComposedSymlinkInsideOverlay(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink semantics differ on Windows")
	}
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	manifest := []byte(`{"format":"drive9.pack.v1","version":1,"paths":["/repo"]}`)
	if err := tw.WriteHeader(&tar.Header{Name: packManifestEntryName, Mode: 0o644, Size: int64(len(manifest))}); err != nil {
		t.Fatalf("manifest header: %v", err)
	}
	if _, err := tw.Write(manifest); err != nil {
		t.Fatalf("manifest write: %v", err)
	}
	for _, e := range [][2]string{
		{"repo/dir", "."},
		{"repo/link", "dir/../dir"},
	} {
		if err := tw.WriteHeader(&tar.Header{Name: packArchiveEntryPrefix + e[0], Typeflag: tar.TypeSymlink, Linkname: e[1], Mode: 0o777}); err != nil {
			t.Fatalf("symlink header %s: %v", e[0], err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("tar close: %v", err)
	}
	if err := gz.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}

	localRoot := t.TempDir()
	if _, err := extractPackArchive(context.Background(), bytes.NewReader(buf.Bytes()), unpackOptions{
		LocalRoot: localRoot,
		Replace:   true,
	}); err != nil {
		t.Fatalf("extractPackArchive: %v", err)
	}
	if got, err := os.Readlink(filepath.Join(localRoot, "overlay", "repo", "link")); err != nil || got != "dir/../dir" {
		t.Fatalf("link = %q, %v", got, err)
	}
}

// The staged tree cannot see links the destination already keeps, so an archive
// whose only link composes with a retained one must be refused by validating the
// overlay that remains after installation.
func TestExtractPackArchiveRejectsEscapeViaRetainedLink(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink semantics differ on Windows")
	}
	localRoot := t.TempDir()
	// A safe link already present in the destination.
	if err := os.MkdirAll(filepath.Join(localRoot, "overlay", "repo"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("..", filepath.Join(localRoot, "overlay", "repo", "s")); err != nil {
		t.Fatalf("plant retained link: %v", err)
	}

	archive := buildPackTestArchive(t, `{"format":"drive9.pack.v1","version":1,"paths":["/repo/a"]}`,
		packTestEntry{path: "repo/a", link: "s/../outside"})
	_, err := extractPackArchive(context.Background(), bytes.NewReader(archive), unpackOptions{
		LocalRoot: localRoot,
		Replace:   true,
	})
	if err == nil {
		t.Fatal("extractPackArchive accepted a link that escapes through a retained link")
	}
	if !strings.Contains(err.Error(), "resolves outside the local overlay root") {
		t.Fatalf("error = %v, want a composed escape error", err)
	}
	if _, statErr := os.Lstat(filepath.Join(localRoot, "overlay", "repo", "a")); statErr == nil {
		t.Fatal("the escaping link stayed live after the rejection")
	}
	if got, readErr := os.Readlink(filepath.Join(localRoot, "overlay", "repo", "s")); readErr != nil || got != ".." {
		t.Fatalf("retained link changed: %q, %v", got, readErr)
	}
}

// packTestEntry describes one archive member: a symlink when link is set, a
// regular file otherwise.
type packTestEntry struct {
	path string
	link string
	body string
}

func buildPackTestArchive(t *testing.T, manifest string, entries ...packTestEntry) []byte {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	if err := tw.WriteHeader(&tar.Header{Name: packManifestEntryName, Mode: 0o644, Size: int64(len(manifest))}); err != nil {
		t.Fatalf("manifest header: %v", err)
	}
	if _, err := tw.Write([]byte(manifest)); err != nil {
		t.Fatalf("manifest write: %v", err)
	}
	for _, e := range entries {
		hdr := &tar.Header{Name: packArchiveEntryPrefix + e.path, Mode: 0o644}
		if e.link != "" {
			hdr.Typeflag = tar.TypeSymlink
			hdr.Linkname = e.link
			hdr.Mode = 0o777
		} else {
			hdr.Typeflag = tar.TypeReg
			hdr.Size = int64(len(e.body))
		}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatalf("archive header %s: %v", e.path, err)
		}
		if e.link == "" {
			if _, err := tw.Write([]byte(e.body)); err != nil {
				t.Fatalf("archive write %s: %v", e.path, err)
			}
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("tar close: %v", err)
	}
	if err := gz.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}
	return buf.Bytes()
}

// Validating only the links an archive carries misses a retained link that the
// archive re-targets: replacing a directory with "s -> .." changes what a
// pre-existing "a -> s/../outside" resolves to even though the archive never
// names "a".
func TestExtractPackArchiveRejectsEscapeFromRetargetedRetainedLink(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink semantics differ on Windows")
	}
	localRoot := t.TempDir()
	repoDir := filepath.Join(localRoot, "overlay", "repo")
	if err := os.MkdirAll(filepath.Join(repoDir, "s"), 0o755); err != nil {
		t.Fatal(err)
	}
	// Safe while "s" is a directory: s/../outside resolves inside overlay/repo.
	if err := os.Symlink("s/../outside", filepath.Join(repoDir, "a")); err != nil {
		t.Fatalf("plant retained link: %v", err)
	}

	archive := buildPackTestArchive(t, `{"format":"drive9.pack.v1","version":1,"paths":["/repo/s"]}`,
		packTestEntry{path: "repo/s", link: ".."})
	_, err := extractPackArchive(context.Background(), bytes.NewReader(archive), unpackOptions{
		LocalRoot: localRoot,
		Replace:   true,
	})
	if err == nil {
		t.Fatal("extractPackArchive accepted an archive that re-targeted a retained link out of the overlay")
	}
	if !strings.Contains(err.Error(), "resolves outside the local overlay root") {
		t.Fatalf("error = %v, want a resolution error for the retained link", err)
	}
	if _, statErr := os.Lstat(filepath.Join(repoDir, "a")); statErr == nil {
		t.Fatal("the retained link the archive made unsafe stayed live")
	}
	if got, readErr := os.Readlink(filepath.Join(repoDir, "s")); readErr != nil || got != ".." {
		t.Fatalf("installed link = %q, %v", got, readErr)
	}
}

// Rejection must unwind every escaping link, not just the first one the walk
// happens to reach: the others are already installed and would stay live.
func TestExtractPackArchiveRemovesEveryEscapingLink(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink semantics differ on Windows")
	}
	localRoot := t.TempDir()
	repoDir := filepath.Join(localRoot, "overlay", "repo")
	if err := os.MkdirAll(repoDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("..", filepath.Join(repoDir, "s")); err != nil {
		t.Fatalf("plant retained link: %v", err)
	}

	archive := buildPackTestArchive(t, `{"format":"drive9.pack.v1","version":1,"paths":["/repo/a","/repo/b"]}`,
		packTestEntry{path: "repo/a", link: "s/../outside-a"},
		packTestEntry{path: "repo/b", link: "s/../outside-b"})
	_, err := extractPackArchive(context.Background(), bytes.NewReader(archive), unpackOptions{
		LocalRoot: localRoot,
		Replace:   true,
	})
	if err == nil {
		t.Fatal("extractPackArchive accepted two links that escape through a retained link")
	}
	if !strings.Contains(err.Error(), "2 symlink(s)") {
		t.Fatalf("error = %v, want both offenders reported", err)
	}
	for _, name := range []string{"a", "b"} {
		if _, statErr := os.Lstat(filepath.Join(repoDir, name)); statErr == nil {
			t.Fatalf("escaping link %s stayed live after the rejection", name)
		}
	}
	if got, readErr := os.Readlink(filepath.Join(repoDir, "s")); readErr != nil || got != ".." {
		t.Fatalf("retained link changed: %q, %v", got, readErr)
	}
}

// A failed installation has already written part of the archive, so the sweep
// has to run on that path too instead of returning the install error straight
// away.
func TestExtractPackArchiveSweepsEscapesAfterInstallFailure(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink semantics differ on Windows")
	}
	localRoot := t.TempDir()
	repoDir := filepath.Join(localRoot, "overlay", "repo")
	if err := os.MkdirAll(repoDir, 0o755); err != nil {
		t.Fatal(err)
	}
	// Retained link that makes the archive's link escape during installation.
	if err := os.Symlink("..", filepath.Join(repoDir, "s")); err != nil {
		t.Fatalf("plant retained link: %v", err)
	}
	// A symlinked parent makes the second merge fail after the first path is
	// installed, which is exactly the window the sweep has to cover.
	if err := os.Symlink(".", filepath.Join(repoDir, "out")); err != nil {
		t.Fatalf("plant blocking link: %v", err)
	}

	archive := buildPackTestArchive(t, `{"format":"drive9.pack.v1","version":1,"paths":["/repo/a","/repo/out/x"]}`,
		packTestEntry{path: "repo/a", link: "s/../outside"},
		packTestEntry{path: "repo/out/x", body: "payload\n"})
	_, err := extractPackArchive(context.Background(), bytes.NewReader(archive), unpackOptions{
		LocalRoot: localRoot,
	})
	if err == nil {
		t.Fatal("extractPackArchive accepted a link that escapes through a retained link")
	}
	if !strings.Contains(err.Error(), "resolves outside the local overlay root") {
		t.Fatalf("error = %v, want the installed escape reported alongside the install failure", err)
	}
	if _, statErr := os.Lstat(filepath.Join(repoDir, "a")); statErr == nil {
		t.Fatal("a link installed before the failure stayed live after the rejection")
	}
	if got, readErr := os.Readlink(filepath.Join(repoDir, "out")); readErr != nil || got != "." {
		t.Fatalf("unrelated retained link changed: %q, %v", got, readErr)
	}
}

// The audit is scoped to what the unpack writes. An unrelated link that already
// pointed outside the overlay is local state this archive neither installs nor
// changes, so a valid unpack must neither delete it nor fail because of it.
func TestExtractPackArchiveLeavesUnrelatedRetainedLinksAlone(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink semantics differ on Windows")
	}
	for _, replace := range []bool{true, false} {
		name := "replace"
		if !replace {
			name = "merge"
		}
		t.Run(name, func(t *testing.T) {
			localRoot := t.TempDir()
			overlay := filepath.Join(localRoot, "overlay")
			if err := os.MkdirAll(filepath.Join(overlay, "other"), 0o755); err != nil {
				t.Fatal(err)
			}
			unrelated := filepath.Join(overlay, "other", "cache")
			if err := os.Symlink("/opt/shared-cache", unrelated); err != nil {
				t.Fatalf("plant unrelated link: %v", err)
			}

			archive := buildPackTestArchive(t, `{"format":"drive9.pack.v1","version":1,"paths":["/repo/new.txt"]}`,
				packTestEntry{path: "repo/new.txt", body: "hello\n"})
			if _, err := extractPackArchive(context.Background(), bytes.NewReader(archive), unpackOptions{
				LocalRoot: localRoot,
				Replace:   replace,
			}); err != nil {
				t.Fatalf("a valid unpack must not fail over an unrelated local link: %v", err)
			}
			if got, err := os.Readlink(unrelated); err != nil || got != "/opt/shared-cache" {
				t.Fatalf("unrelated retained link changed: %q, %v", got, err)
			}
			if body, err := os.ReadFile(filepath.Join(overlay, "repo", "new.txt")); err != nil || string(body) != "hello\n" {
				t.Fatalf("installed file = %q, %v", body, err)
			}
		})
	}
}

// A traversal error must not abort the audit: returning it would stop the walk
// and leave an escape that was installed earlier in it live.
func TestExtractPackArchiveAuditSurvivesUnreadableSubtree(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink semantics differ on Windows")
	}
	if os.Geteuid() == 0 {
		t.Skip("root ignores mode 000")
	}
	localRoot := t.TempDir()
	overlay := filepath.Join(localRoot, "overlay")
	if err := os.MkdirAll(filepath.Join(overlay, "z"), 0o755); err != nil {
		t.Fatal(err)
	}
	// Retained link the archive's own link escapes through.
	if err := os.Symlink("..", filepath.Join(overlay, "z", "s")); err != nil {
		t.Fatalf("plant retained link: %v", err)
	}
	// Sorts before "z", so the walk hits it first.
	private := filepath.Join(overlay, "a-private")
	if err := os.MkdirAll(private, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(private, 0o000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(private, 0o755) })

	archive := buildPackTestArchive(t, `{"format":"drive9.pack.v1","version":1,"paths":["/z/a"]}`,
		packTestEntry{path: "z/a", link: "s/../outside"})
	_, err := extractPackArchive(context.Background(), bytes.NewReader(archive), unpackOptions{
		LocalRoot: localRoot,
		Replace:   true,
	})
	if err == nil {
		t.Fatal("extractPackArchive accepted a link that escapes through a retained link")
	}
	if !strings.Contains(err.Error(), "resolves outside the local overlay root") {
		t.Fatalf("error = %v, want the installed escape reported alongside the scan error", err)
	}
	if _, statErr := os.Lstat(filepath.Join(overlay, "z", "a")); statErr == nil {
		t.Fatal("the installed escape stayed live after the walk hit an unreadable directory")
	}
}

// Selecting a directory does not make its untouched descendants the archive's
// business: merging /repo into an existing directory must preserve a retained
// child link the archive never names.
func TestExtractPackArchivePreservesUntouchedDescendantOnDirectoryMerge(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink semantics differ on Windows")
	}
	localRoot := t.TempDir()
	repoDir := filepath.Join(localRoot, "overlay", "repo")
	if err := os.MkdirAll(repoDir, 0o755); err != nil {
		t.Fatal(err)
	}
	retained := filepath.Join(repoDir, "cache")
	if err := os.Symlink("/opt/shared-cache", retained); err != nil {
		t.Fatalf("plant retained link: %v", err)
	}

	archive := buildPackTestArchive(t, `{"format":"drive9.pack.v1","version":1,"paths":["/repo"]}`,
		packTestEntry{path: "repo/new.txt", body: "hello\n"})
	if _, err := extractPackArchive(context.Background(), bytes.NewReader(archive), unpackOptions{
		LocalRoot: localRoot,
	}); err != nil {
		t.Fatalf("merging into a directory must not fail over an untouched child link: %v", err)
	}
	if got, err := os.Readlink(retained); err != nil || got != "/opt/shared-cache" {
		t.Fatalf("untouched descendant link changed: %q, %v", got, err)
	}
	if body, err := os.ReadFile(filepath.Join(repoDir, "new.txt")); err != nil || string(body) != "hello\n" {
		t.Fatalf("installed file = %q, %v", body, err)
	}
}

// Scope matching must follow the destination filesystem's own name semantics:
// on a case-insensitive filesystem the installed entry can be reached through a
// spelling the archive never wrote, and a literal comparison would classify the
// archive's own link as unrelated and leave it live.
func TestPackPathWithinUsesFilesystemIdentity(t *testing.T) {
	dir := t.TempDir()
	realDir := filepath.Join(dir, "Repo")
	if err := os.MkdirAll(realDir, 0o755); err != nil {
		t.Fatal(err)
	}
	installed := filepath.Join(realDir, "a")
	if err := os.WriteFile(installed, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	// An aliased ancestor is the portable stand-in for the case-insensitive
	// lookup: same directory entry, different spelling.
	aliasDir := filepath.Join(dir, "repo")
	if err := os.Symlink(realDir, aliasDir); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	aliased := filepath.Join(aliasDir, "a")
	if aliased == installed {
		t.Fatal("test setup produced identical spellings")
	}
	if !packPathWithin(aliased, []string{installed}) {
		t.Fatal("a differently spelled alias of an installed path was treated as unrelated")
	}
	if !packPathWithin(installed, []string{aliased}) {
		t.Fatal("scope entry reached through an alias was not matched")
	}

	unrelated := filepath.Join(dir, "other")
	if err := os.WriteFile(unrelated, []byte("y"), 0o644); err != nil {
		t.Fatal(err)
	}
	if packPathWithin(unrelated, []string{installed}) {
		t.Fatal("distinct filesystem objects compared equal")
	}
	if packPathWithin(filepath.Join(realDir, "missing"), []string{installed}) {
		t.Fatal("a path that does not exist matched an unrelated scope entry")
	}
	if !packPathUnder(filepath.Join(installed, "child"), installed) {
		t.Fatal("descendant of a scope entry was not matched")
	}
}

func TestLayerMountUnpacksIntoSelectedOverlay(t *testing.T) {
	stubMountProfileAppendLogProbe(t)
	oldMount := mountFuse
	t.Cleanup(func() { mountFuse = oldMount })
	writeTestProfile(t, "layer-pack", "[pack]\n.git\n")
	const id = "layer_01j8z6kh2m9q7w3r5t6y8v0p1a"
	const base = "/repo"
	const file = ".git/config"
	src := t.TempDir()
	mustWriteFile(t, filepath.Join(src, "overlay", file), []byte("layer data"), 0600)
	var archive bytes.Buffer
	if _, err := writePackArchive(context.Background(), &archive, packOptions{LocalRoot: src, RemoteRoot: base, Paths: []string{".git"}}); err != nil {
		t.Fatal(err)
	}
	defaultPath, err := defaultPackArchivePath(base, "layer-pack")
	if err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		name, archivePath string
		args              []string
	}{
		{"automatic", base + defaultPath, nil},
		{"explicit", base + "/packs/explicit.tar.gz", []string{"--no-auto-unpack", "--unpack", ":/repo/packs/explicit.tar.gz"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/v1/layers/task=auth":
					_, _ = io.WriteString(w, `{"layer_id":"`+id+`","base_root_path":"/repo"}`)
				case "/v1/views/" + id + "/v1/fs" + tt.archivePath:
					_, _ = w.Write(archive.Bytes())
				default:
					if strings.HasPrefix(r.URL.Path, "/v1/fs/") {
						t.Errorf("unexpected main read %s", r.URL.Path)
					}
					http.NotFound(w, r)
				}
			}))
			defer srv.Close()
			local := t.TempDir()
			mustWriteFile(t, filepath.Join(local, "overlay", file), []byte("main data"), 0600)
			mounted := false
			mountFuse = func(opts *mountFuseOptions) error {
				mounted = true
				if opts.LayerRef != id || opts.RemoteRoot != base || opts.LocalRoot != local {
					t.Errorf("unexpected mount roots or identity")
				}
				return nil
			}
			args := []string{"--foreground", "--mode=fuse", "--server", srv.URL, "--api-key", "test", "--layer=task=auth", "--profile=layer-pack", "--local-root", local}
			args = append(args, tt.args...)
			if err := MountCmd(append(args, t.TempDir())); err != nil {
				t.Fatal(err)
			}
			if !mounted {
				t.Fatal("mount not reached")
			}
			assertFileContent(t, filepath.Join(local, "overlay", file), "main data")
			viewLocal, err := mountstate.LayerLocalRoot(local, id)
			if err != nil {
				t.Fatal(err)
			}
			assertFileContent(t, filepath.Join(viewLocal, "overlay", file), "layer data")
			mountPoint := t.TempDir()
			state := mountstate.ProcessState{PID: os.Getpid(), MountPoint: mountPoint, Server: srv.URL, LocalRoot: local, RemoteRoot: base, Profile: "layer-pack", LayerID: id, LayerReadOnly: true}
			state.ControlSocket = fixedArchiveSocket(t, id)
			pidFile, err := mountstate.WriteProcessState(mountPoint, state)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.Remove(pidFile) })
			if err := os.Remove(filepath.Join(viewLocal, "overlay", file)); err != nil {
				t.Fatal(err)
			}
			c := client.New(srv.URL, "test")
			if err := Unpack(c, []string{"--mount", mountPoint, ":" + tt.archivePath}); err != nil {
				t.Fatal(err)
			}
			assertFileContent(t, filepath.Join(viewLocal, "overlay", file), "layer data")
			if err := Pack(c, []string{"--mount", mountPoint, ":" + tt.archivePath}); err == nil || !strings.Contains(err.Error(), "read-only") {
				t.Fatalf("pack into read-only layer: %v", err)
			}
			if err := Unpack(client.New("https://example.invalid", ""), []string{"--mount", mountPoint, ":" + tt.archivePath}); err == nil || !strings.Contains(err.Error(), "different servers") {
				t.Fatalf("foreign server selected: %v", err)
			}
		})
	}
}

func TestLayerUnmountPacksOnlyTheLayerOverlay(t *testing.T) {
	const id = "layer_01j8z6kh2m9q7w3r5t6y8v0p1a"
	const file = "dist/file"
	uploaded := make(chan []byte, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/status" {
			_, _ = io.WriteString(w, `{"inline_threshold":1048576,"max_upload_bytes":10485760}`)
			return
		}
		if r.Method == http.MethodPut && r.URL.Path == "/v1/views/"+id+"/v1/fs/repo/archive" {
			data, err := io.ReadAll(r.Body)
			if err != nil {
				t.Error(err)
			}
			uploaded <- data
			_, _ = io.WriteString(w, `{"revision":1}`)
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()
	base := t.TempDir()
	viewRoot, err := mountstate.LayerLocalRoot(base, id)
	if err != nil {
		t.Fatal(err)
	}
	mustWriteFile(t, filepath.Join(base, "overlay", file), []byte("main file"), 0600)
	mustWriteFile(t, filepath.Join(viewRoot, "overlay", file), []byte("layer file"), 0600)
	state := mountstate.ProcessState{Server: srv.URL, CredentialKind: mountstate.CredentialKindAPIKey, APIKey: "test", LocalRoot: base, RemoteRoot: "/repo", Profile: "coding-agent", LayerID: id}
	if err := defaultPackAfterUnmount(context.Background(), state, []string{":/repo/archive"}, []string{"dist"}); err != nil {
		t.Fatal(err)
	}
	dst := t.TempDir()
	select {
	case data := <-uploaded:
		if _, err := extractPackArchive(context.Background(), bytes.NewReader(data), unpackOptions{LocalRoot: dst}); err != nil {
			t.Fatal(err)
		}
	default:
		t.Fatal("layer upload missing")
	}
	assertFileContent(t, filepath.Join(dst, "overlay", file), "layer file")
}

func TestSupervisedLayerPinsResolvedArchiveIdentity(t *testing.T) {
	stubMountProfileAppendLogProbe(t)
	const id = "layer_01j8z6kh2m9q7w3r5t6y8v0p1a"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/layers/task=auth" {
			_, _ = io.WriteString(w, `{"layer_id":"`+id+`","base_root_path":"/repo"}`)
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()
	old := runSuperviseForeground
	t.Cleanup(func() { runSuperviseForeground = old })
	base := t.TempDir()
	for _, flags := range [][]string{{"--layer", "task=auth"}, {"--layer=task=auth"}} {
		t.Setenv(EnvMountLocalOnlyPatterns, "**/.agent-cache/**")
		t.Setenv(EnvMountRemoteOnlyPatterns, "**/results/**")
		var got mountSuperviseStartRequest
		runSuperviseForeground = func(req mountSuperviseStartRequest) error { got = req; return nil }
		args := []string{"--supervise-foreground", "--mode=fuse", "--auth", "local", "--read-only", "--profile=coding-agent", "--local-root", base, "--server", srv.URL, "--api-key", "test"}
		args = append(args, flags...)
		if err := MountCmd(append(args, t.TempDir())); err != nil {
			t.Fatal(err)
		}
		if got.LayerID != id || !got.LayerReadOnly || got.LocalRoot != base || got.RemoteRoot != "/repo" {
			t.Fatalf("incorrect supervisor layer metadata")
		}
		worker := workerArgsForSupervise(got.OriginalArgs)
		wantLayer := []string{"--layer", id}
		if len(flags) == 1 {
			wantLayer = []string{"--layer=" + id}
		}
		wantFlags := []string{"--foreground", "--supervised", "--local-only=**/.agent-cache/**", "--remote-only=**/results/**", "--auth=local", "--mode=fuse", "--read-only", "--profile=coding-agent", "--local-root", base, "--server", srv.URL}
		// sanitize drops credentials; the target mountpoint remains the last argument.
		want := append([]string{"mount"}, wantFlags...)
		want = append(want, wantLayer...)
		want = append(want, got.MountPoint)
		if !reflect.DeepEqual(worker, want) {
			t.Errorf("worker args differ: got %q, want %q", worker, want)
		}
	}
}

func TestLayerDefaultRootUsesResolvedRemoteRoot(t *testing.T) {
	stubMountProfileAppendLogProbe(t)
	const id = "layer_01j8z6kh2m9q7w3r5t6y8v0p1a"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/layers/work" {
			_, _ = io.WriteString(w, `{"layer_id":"`+id+`","base_root_path":"/repo"}`)
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()
	t.Setenv("XDG_CACHE_HOME", t.TempDir())
	old := runSuperviseForeground
	t.Cleanup(func() { runSuperviseForeground = old })
	var roots []string
	runSuperviseForeground = func(req mountSuperviseStartRequest) error {
		roots = append(roots, req.LocalRoot)
		if req.RemoteRoot != "/repo" || req.LayerID != id {
			t.Fatalf("layer metadata %q %q", req.RemoteRoot, req.LayerID)
		}
		return nil
	}
	for _, remote := range [][]string{nil, {":/repo"}} {
		args := []string{"--supervise-foreground", "--mode=fuse", "--auth", "server", "--no-auto-unpack", "--profile=coding-agent", "--layer", "work", "--server", srv.URL, "--api-key", "test"}
		args = append(args, remote...)
		if err := MountCmd(append(args, t.TempDir())); err != nil {
			t.Fatal(err)
		}
	}
	if len(roots) != 2 || roots[0] == "" || roots[0] != roots[1] {
		t.Fatalf("default roots %v", roots)
	}
}

func startFakeMountStatusSocket(t *testing.T, getStatus func() mountcontrol.StatusResponse) string {
	t.Helper()
	shortDir, err := os.MkdirTemp("/tmp", "d9cli")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(shortDir) })
	sockPath := filepath.Join(shortDir, "ctrl.sock")
	ln, err := net.Listen("unix", sockPath)
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })

	go func() {
		for {
			conn, aerr := ln.Accept()
			if aerr != nil {
				return
			}
			go func(c net.Conn) {
				defer func() { _ = c.Close() }()
				var req mountcontrol.DrainRequest
				if json.NewDecoder(c).Decode(&req) != nil {
					return
				}
				_ = json.NewEncoder(c).Encode(getStatus())
			}(conn)
		}
	}()
	return sockPath
}

func fixedArchiveSocket(t *testing.T, layer string) string {
	t.Helper()
	if runtime.GOOS == "windows" {
		return ""
	}
	return startFakeMountStatusSocket(t, func() mountcontrol.StatusResponse { return mountcontrol.StatusResponse{OK: true, Layer: &layer} })
}

func fixedArchiveStatus(layer string) func(context.Context, string, time.Duration) (*mountcontrol.StatusResponse, error) {
	return func(context.Context, string, time.Duration) (*mountcontrol.StatusResponse, error) {
		return &mountcontrol.StatusResponse{OK: true, Layer: &layer}, nil
	}
}

// packTarEntry is one decoded archive member, used by the format-version tests
// to mutate an archive the way an incompatible or damaged writer would.
type packTarEntry struct {
	name     string
	mode     int64
	typeflag byte
	linkname string
	body     []byte
}

func decodePackTarEntries(t *testing.T, data []byte) []packTarEntry {
	t.Helper()
	gz, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		t.Fatalf("gzip reader: %v", err)
	}
	tr := tar.NewReader(gz)
	var out []packTarEntry
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("tar next: %v", err)
		}
		body, err := io.ReadAll(tr)
		if err != nil {
			t.Fatalf("tar read %s: %v", hdr.Name, err)
		}
		out = append(out, packTarEntry{name: hdr.Name, mode: hdr.Mode, typeflag: hdr.Typeflag, linkname: hdr.Linkname, body: body})
	}
	return out
}

func encodePackTarEntries(t *testing.T, entries []packTarEntry) []byte {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	for _, entry := range entries {
		hdr := &tar.Header{
			Name:     entry.name,
			Mode:     entry.mode,
			Typeflag: entry.typeflag,
			Linkname: entry.linkname,
			ModTime:  time.Now().UTC(),
		}
		if entry.typeflag == tar.TypeReg || entry.typeflag == 0 {
			hdr.Size = int64(len(entry.body))
		}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatalf("write header %s: %v", entry.name, err)
		}
		if len(entry.body) > 0 {
			if _, err := tw.Write(entry.body); err != nil {
				t.Fatalf("write body %s: %v", entry.name, err)
			}
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("tar close: %v", err)
	}
	if err := gz.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}
	return buf.Bytes()
}

// mutatePackArchive rewrites manifest JSON with mutateManifest and drops the
// trailing checksum entry so a test can build the write shapes older or newer
// binaries produce.
func mutatePackArchive(t *testing.T, data []byte, mutateManifest func(map[string]any), dropChecksums bool) []byte {
	t.Helper()
	entries := decodePackTarEntries(t, data)
	var out []packTarEntry
	for _, entry := range entries {
		switch entry.name {
		case packChecksumEntryName:
			if dropChecksums {
				continue
			}
		case packManifestEntryName:
			var manifest map[string]any
			if err := json.Unmarshal(entry.body, &manifest); err != nil {
				t.Fatalf("decode manifest: %v", err)
			}
			if mutateManifest != nil {
				mutateManifest(manifest)
			}
			body, err := json.Marshal(manifest)
			if err != nil {
				t.Fatalf("encode manifest: %v", err)
			}
			entry.body = body
		}
		out = append(out, entry)
	}
	return encodePackTarEntries(t, out)
}

func writeSmallPackArchive(t *testing.T) []byte {
	t.Helper()
	localRoot := t.TempDir()
	repo := filepath.Join(localRoot, "overlay", "repo")
	mustWriteFile(t, filepath.Join(repo, "a.txt"), []byte("alpha\n"), 0o644)
	mustWriteFile(t, filepath.Join(repo, "nested", "b.txt"), []byte("bravo\n"), 0o644)
	var buf bytes.Buffer
	if _, err := writePackArchive(context.Background(), &buf, packOptions{
		LocalRoot:        localRoot,
		RemoteRoot:       "/",
		LocalPrefix:      "repo",
		ProfilePackPaths: []string{"/"},
	}); err != nil {
		t.Fatalf("writePackArchive: %v", err)
	}
	return buf.Bytes()
}

func TestPackArchiveWritesFormatVersionAndChecksums(t *testing.T) {
	archive := writeSmallPackArchive(t)
	entries := decodePackTarEntries(t, archive)
	var manifest packManifest
	var sums *packChecksums
	for _, entry := range entries {
		switch entry.name {
		case packManifestEntryName:
			if err := json.Unmarshal(entry.body, &manifest); err != nil {
				t.Fatalf("decode manifest: %v", err)
			}
		case packChecksumEntryName:
			var decoded packChecksums
			if err := json.Unmarshal(entry.body, &decoded); err != nil {
				t.Fatalf("decode checksums: %v", err)
			}
			sums = &decoded
		}
	}
	if manifest.Version != packFormatVersion {
		t.Fatalf("archive version = %d, want %d", manifest.Version, packFormatVersion)
	}
	if sums == nil {
		t.Fatalf("archive has no %s entry", packChecksumEntryName)
	}
	if sums.Version != packFormatVersion || sums.Format != packArchiveFormat {
		t.Fatalf("checksum header = %+v, want format %q version %d", sums, packArchiveFormat, packFormatVersion)
	}
	if len(sums.Entries) != 2 {
		t.Fatalf("checksum entries = %d, want 2 (%+v)", len(sums.Entries), sums.Entries)
	}
	want := sha256.Sum256([]byte("alpha\n"))
	if got := sums.Entries["/repo/a.txt"]; got.SHA256 != hex.EncodeToString(want[:]) || got.Size != int64(len("alpha\n")) {
		t.Fatalf("checksum for /repo/a.txt = %+v, want sha256 %x size %d", got, want, len("alpha\n"))
	}
}

func TestExtractPackArchiveVerifiesChecksums(t *testing.T) {
	archive := writeSmallPackArchive(t)
	entries := decodePackTarEntries(t, archive)
	corrupted := false
	for i := range entries {
		if entries[i].name == packArchiveEntryPrefix+"repo/a.txt" {
			entries[i].body = []byte("alphx\n")
			corrupted = true
		}
	}
	if !corrupted {
		t.Fatalf("archive has no %srepo/a.txt entry", packArchiveEntryPrefix)
	}
	_, err := extractPackArchive(context.Background(), bytes.NewReader(encodePackTarEntries(t, entries)), unpackOptions{
		LocalRoot: t.TempDir(),
		Replace:   true,
	})
	if err == nil {
		t.Fatal("unpack accepted an archive whose content does not match its checksum")
	}
	if !strings.Contains(err.Error(), "pack content mismatch") {
		t.Fatalf("unpack error = %v, want a checksum mismatch", err)
	}
}

func TestExtractPackArchiveRejectsFutureFormatVersion(t *testing.T) {
	archive := writeSmallPackArchive(t)
	archive = mutatePackArchive(t, archive, func(manifest map[string]any) {
		manifest["version"] = float64(packFormatVersion + 1)
	}, false)
	_, err := extractPackArchive(context.Background(), bytes.NewReader(archive), unpackOptions{
		LocalRoot: t.TempDir(),
		Replace:   true,
	})
	if err == nil {
		t.Fatal("unpack accepted an archive written by a newer format version")
	}
	want := fmt.Sprintf("unsupported pack archive version %d", packFormatVersion+1)
	if !strings.Contains(err.Error(), want) {
		t.Fatalf("unpack error = %v, want %q", err, want)
	}
}

func TestExtractPackArchiveRequiresChecksumsForVersion2(t *testing.T) {
	archive := mutatePackArchive(t, writeSmallPackArchive(t), nil, true)
	_, err := extractPackArchive(context.Background(), bytes.NewReader(archive), unpackOptions{
		LocalRoot: t.TempDir(),
		Replace:   true,
	})
	if err == nil {
		t.Fatal("unpack accepted a version 2 archive without its checksum entry")
	}
	if !strings.Contains(err.Error(), packChecksumEntryName) {
		t.Fatalf("unpack error = %v, want it to name %s", err, packChecksumEntryName)
	}
}

func TestExtractPackArchiveAcceptsLegacyVersion1Archive(t *testing.T) {
	// Version 1 archives carry no checksum entry: the format predates it.
	// They MUST still unpack, or an upgrade would strand every archive a
	// customer packed with an older drive9.
	archive := mutatePackArchive(t, writeSmallPackArchive(t), func(manifest map[string]any) {
		manifest["version"] = 1.0
	}, true)
	localRoot := t.TempDir()
	manifest, err := extractPackArchive(context.Background(), bytes.NewReader(archive), unpackOptions{
		LocalRoot: localRoot,
		Replace:   true,
	})
	if err != nil {
		t.Fatalf("extract legacy archive: %v", err)
	}
	if manifest.Version != packMinFormatVersion {
		t.Fatalf("legacy manifest version = %d, want %d", manifest.Version, packMinFormatVersion)
	}
	assertFileContent(t, filepath.Join(localRoot, "overlay", "repo", "a.txt"), "alpha\n")
}

func TestExtractPackArchiveRejectsMissingPerFileChecksum(t *testing.T) {
	archive := writeSmallPackArchive(t)
	entries := decodePackTarEntries(t, archive)
	for i := range entries {
		if entries[i].name != packChecksumEntryName {
			continue
		}
		var sums packChecksums
		if err := json.Unmarshal(entries[i].body, &sums); err != nil {
			t.Fatalf("decode checksums: %v", err)
		}
		delete(sums.Entries, "/repo/nested/b.txt")
		body, err := json.Marshal(sums)
		if err != nil {
			t.Fatalf("encode checksums: %v", err)
		}
		entries[i].body = body
	}
	_, err := extractPackArchive(context.Background(), bytes.NewReader(encodePackTarEntries(t, entries)), unpackOptions{
		LocalRoot: t.TempDir(),
		Replace:   true,
	})
	if err == nil {
		t.Fatal("unpack accepted an archive missing a file's checksum")
	}
	if !strings.Contains(err.Error(), "/repo/nested/b.txt") {
		t.Fatalf("unpack error = %v, want it to name the unchecked file", err)
	}
}

func TestExtractPackArchiveRejectsManifestSizeMismatch(t *testing.T) {
	// The manifest carries its own size. Accepting the checksum's size instead
	// would let an archive declare one length in the manifest and another in the
	// checksums without ever comparing the manifest claim to the staged bytes.
	archive := mutatePackArchive(t, writeSmallPackArchive(t), func(manifest map[string]any) {
		entries, ok := manifest["entries"].([]any)
		if !ok {
			t.Fatalf("manifest entries is %T", manifest["entries"])
		}
		for _, raw := range entries {
			entry, ok := raw.(map[string]any)
			if !ok {
				t.Fatalf("manifest entry is %T", raw)
			}
			if entry["path"] == "/repo/a.txt" {
				entry["size"] = 7.0
			}
		}
	}, false)
	_, err := extractPackArchive(context.Background(), bytes.NewReader(archive), unpackOptions{
		LocalRoot: t.TempDir(),
		Replace:   true,
	})
	if err == nil || !strings.Contains(err.Error(), "manifest declares") {
		t.Fatalf("unpack error = %v, want a manifest-size mismatch rejection", err)
	}
}

func TestExtractPackArchiveRejectsStagedFileMissingFromManifest(t *testing.T) {
	// The mirror image of the missing-manifest-file case: the file, its tar
	// member, and its checksum entry are all intact, but the manifest never
	// declares it. installStagedPack moves whole roots, so this file would be
	// installed even though no manifest entry covers it.
	archive := mutatePackArchive(t, writeSmallPackArchive(t), func(manifest map[string]any) {
		entries, ok := manifest["entries"].([]any)
		if !ok {
			t.Fatalf("manifest entries is %T", manifest["entries"])
		}
		kept := make([]any, 0, len(entries))
		for _, raw := range entries {
			entry, ok := raw.(map[string]any)
			if !ok {
				t.Fatalf("manifest entry is %T", raw)
			}
			if entry["path"] == "/repo/nested/b.txt" {
				continue
			}
			kept = append(kept, raw)
		}
		manifest["entries"] = kept
	}, false)
	localRoot := t.TempDir()
	_, err := extractPackArchive(context.Background(), bytes.NewReader(archive), unpackOptions{
		LocalRoot: localRoot,
		Replace:   true,
	})
	if err == nil || !strings.Contains(err.Error(), "/repo/nested/b.txt") {
		t.Fatalf("unpack error = %v, want the undeclared staged file named", err)
	}
	if _, err := os.Stat(filepath.Join(localRoot, "overlay")); !os.IsNotExist(err) {
		t.Fatalf("failed unpack installed content (overlay exists): err=%v", err)
	}
}

func TestExtractPackArchiveUnpacksFileWithoutOwnerRead(t *testing.T) {
	// A privileged packer can record mode 0o600-free modes such as 0o000.
	// Verification hashes the staged copy, so staging must stay owner-readable
	// and installation must restore the declared mode.
	entries := decodePackTarEntries(t, writeSmallPackArchive(t))
	for i := range entries {
		if entries[i].name == packArchiveEntryPrefix+"repo/a.txt" {
			entries[i].mode = 0
		}
	}
	localRoot := t.TempDir()
	if _, err := extractPackArchive(context.Background(), bytes.NewReader(encodePackTarEntries(t, entries)), unpackOptions{
		LocalRoot: localRoot,
		Replace:   true,
	}); err != nil {
		t.Fatalf("unpack a mode 0o000 file: %v", err)
	}
	target := filepath.Join(localRoot, "overlay", "repo", "a.txt")
	info, err := os.Lstat(target)
	if err != nil {
		t.Fatalf("Lstat(%s): %v", target, err)
	}
	if perm := info.Mode().Perm(); perm != 0 {
		t.Fatalf("installed mode = %#o, want the archived 0o000", perm)
	}
	if err := os.Chmod(target, 0o600); err != nil {
		t.Fatalf("Chmod(%s): %v", target, err)
	}
	assertFileContent(t, target, "alpha\n")
}

func TestExtractPackArchiveRejectsDuplicateManifest(t *testing.T) {
	// A second manifest could otherwise downgrade the declared version and skip
	// verification for the bytes that came before it.
	entries := decodePackTarEntries(t, writeSmallPackArchive(t))
	var out []packTarEntry
	for _, entry := range entries {
		out = append(out, entry)
		if entry.name == packManifestEntryName {
			var manifest map[string]any
			if err := json.Unmarshal(entry.body, &manifest); err != nil {
				t.Fatalf("decode manifest: %v", err)
			}
			manifest["version"] = 1.0
			body, err := json.Marshal(manifest)
			if err != nil {
				t.Fatalf("encode manifest: %v", err)
			}
			out = append(out, packTarEntry{name: packManifestEntryName, mode: 0o644, typeflag: tar.TypeReg, body: body})
		}
	}
	_, err := extractPackArchive(context.Background(), bytes.NewReader(encodePackTarEntries(t, out)), unpackOptions{
		LocalRoot: t.TempDir(),
		Replace:   true,
	})
	if err == nil || !strings.Contains(err.Error(), "duplicate "+packManifestEntryName) {
		t.Fatalf("unpack error = %v, want a duplicate manifest rejection", err)
	}
}

func TestExtractPackArchiveRejectsDuplicateChecksums(t *testing.T) {
	entries := decodePackTarEntries(t, writeSmallPackArchive(t))
	var out []packTarEntry
	for _, entry := range entries {
		out = append(out, entry)
		if entry.name == packChecksumEntryName {
			out = append(out, packTarEntry{name: packChecksumEntryName, mode: 0o644, typeflag: tar.TypeReg, body: []byte(`{"format":"drive9.pack.v1","version":2,"entries":{}}`)})
		}
	}
	_, err := extractPackArchive(context.Background(), bytes.NewReader(encodePackTarEntries(t, out)), unpackOptions{
		LocalRoot: t.TempDir(),
		Replace:   true,
	})
	if err == nil || !strings.Contains(err.Error(), "duplicate "+packChecksumEntryName) {
		t.Fatalf("unpack error = %v, want a duplicate checksum rejection", err)
	}
}

func TestExtractPackArchiveRejectsUnlistedStagedFile(t *testing.T) {
	// An entry the manifest never names must not be installed unverified.
	entries := decodePackTarEntries(t, writeSmallPackArchive(t))
	entries = append(entries, packTarEntry{
		name:     packArchiveEntryPrefix + "repo/nested/evil.txt",
		mode:     0o644,
		typeflag: tar.TypeReg,
		body:     []byte("not in the manifest\n"),
	})
	_, err := extractPackArchive(context.Background(), bytes.NewReader(encodePackTarEntries(t, entries)), unpackOptions{
		LocalRoot: t.TempDir(),
		Replace:   true,
	})
	if err == nil || !strings.Contains(err.Error(), "/repo/nested/evil.txt") {
		t.Fatalf("unpack error = %v, want the unlisted file named", err)
	}
}

func TestExtractPackArchiveAcceptsVersionZeroArchive(t *testing.T) {
	// Archives written before the version field existed decode as 0; they are
	// version 1 by definition and must still unpack.
	entries := decodePackTarEntries(t, writeSmallPackArchive(t))
	for i := range entries {
		switch entries[i].name {
		case packChecksumEntryName:
			entries[i].body = nil
		case packManifestEntryName:
			var manifest map[string]any
			if err := json.Unmarshal(entries[i].body, &manifest); err != nil {
				t.Fatalf("decode manifest: %v", err)
			}
			delete(manifest, "version")
			body, err := json.Marshal(manifest)
			if err != nil {
				t.Fatalf("encode manifest: %v", err)
			}
			entries[i].body = body
		}
	}
	var kept []packTarEntry
	for _, entry := range entries {
		if entry.name == packChecksumEntryName {
			continue
		}
		kept = append(kept, entry)
	}
	localRoot := t.TempDir()
	manifest, err := extractPackArchive(context.Background(), bytes.NewReader(encodePackTarEntries(t, kept)), unpackOptions{
		LocalRoot: localRoot,
		Replace:   true,
	})
	if err != nil {
		t.Fatalf("extract version-zero archive: %v", err)
	}
	if manifest.Version != packMinFormatVersion {
		t.Fatalf("version-zero manifest resolved to %d, want %d", manifest.Version, packMinFormatVersion)
	}
	assertFileContent(t, filepath.Join(localRoot, "overlay", "repo", "a.txt"), "alpha\n")
}

func TestExtractPackArchiveLeavesDestinationUntouchedOnChecksumFailure(t *testing.T) {
	entries := decodePackTarEntries(t, writeSmallPackArchive(t))
	for i := range entries {
		if entries[i].name == packArchiveEntryPrefix+"repo/a.txt" {
			entries[i].body = []byte("alphx\n")
		}
	}
	localRoot := t.TempDir()
	if _, err := extractPackArchive(context.Background(), bytes.NewReader(encodePackTarEntries(t, entries)), unpackOptions{
		LocalRoot: localRoot,
		Replace:   true,
	}); err == nil {
		t.Fatal("unpack accepted an archive whose content does not match its checksum")
	}
	if _, err := os.Stat(filepath.Join(localRoot, "overlay")); !os.IsNotExist(err) {
		t.Fatalf("failed unpack installed content (overlay exists): err=%v", err)
	}
}

func TestWritePackRejectsSourceChangedToSameSize(t *testing.T) {
	// A file rewritten to the same length between the walk and the read must not
	// produce an entry whose header describes bytes it does not contain.
	src := t.TempDir()
	repo := filepath.Join(src, "overlay", "repo")
	target := filepath.Join(repo, "a.txt")
	mustWriteFile(t, target, []byte("alpha\n"), 0o644)
	sources, err := resolveExplicitPackSources(packOptions{LocalRoot: src, RemoteRoot: "/"}, []string{"/repo"}, false)
	if err != nil {
		t.Fatalf("resolve sources: %v", err)
	}
	items, err := collectPackItems(context.Background(), sources)
	if err != nil {
		t.Fatalf("collect items: %v", err)
	}
	var fileItem *packItem
	for i := range items {
		if items[i].Type == "file" {
			fileItem = &items[i]
			break
		}
	}
	if fileItem == nil {
		t.Fatal("no file item collected")
	}
	// Same length, different bytes, newer mtime: the case a size-only check misses.
	mustWriteFile(t, target, []byte("bravo\n"), 0o644)
	future := time.Now().Add(2 * time.Second)
	if err := os.Chtimes(target, future, future); err != nil {
		t.Fatalf("chtimes: %v", err)
	}
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	if _, err := writePackItem(tw, *fileItem); err == nil {
		t.Fatal("pack accepted a source that changed after collection")
	} else if !strings.Contains(err.Error(), "changed while packing") {
		t.Fatalf("pack error = %v, want a changed-source rejection", err)
	}
	_ = tw.Close()
}

func TestWritePackRejectsChecksumMetadataOverReadLimit(t *testing.T) {
	// The writer must not emit an archive this binary would refuse to read.
	oversized := packChecksums{Format: packArchiveFormat, Version: packFormatVersion, Entries: map[string]packChecksum{}}
	long := strings.Repeat("x", 1<<10)
	for i := int64(0); i < (maxPackChecksumBytes/int64(len(long)))+2; i++ {
		oversized.Entries[fmt.Sprintf("/repo/%06d-%s", i, long)] = packChecksum{SHA256: strings.Repeat("a", 64), Size: 1}
	}
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	err := writePackChecksums(tw, oversized)
	_ = tw.Close()
	_ = gz.Close()
	if err == nil {
		t.Fatal("writePackChecksums accepted metadata over the read limit")
	}
	if !strings.Contains(err.Error(), "over the") {
		t.Fatalf("error = %v, want an over-limit rejection", err)
	}
}

func TestExtractPackArchiveRejectsManifestFileMissingFromArchive(t *testing.T) {
	// A manifest entry whose file never arrived and whose checksum was dropped
	// must not install a root that silently lacks the declared file.
	entries := decodePackTarEntries(t, writeSmallPackArchive(t))
	var out []packTarEntry
	for _, entry := range entries {
		switch entry.name {
		case packArchiveEntryPrefix + "repo/nested/b.txt":
			continue
		case packChecksumEntryName:
			var sums packChecksums
			if err := json.Unmarshal(entry.body, &sums); err != nil {
				t.Fatalf("decode checksums: %v", err)
			}
			delete(sums.Entries, "/repo/nested/b.txt")
			body, err := json.Marshal(sums)
			if err != nil {
				t.Fatalf("encode checksums: %v", err)
			}
			entry.body = body
		}
		out = append(out, entry)
	}
	_, err := extractPackArchive(context.Background(), bytes.NewReader(encodePackTarEntries(t, out)), unpackOptions{
		LocalRoot: t.TempDir(),
		Replace:   true,
	})
	if err == nil || !strings.Contains(err.Error(), "/repo/nested/b.txt") {
		t.Fatalf("unpack error = %v, want the missing manifest file named", err)
	}
}

func TestWritePackRejectsSymlinkSwapAfterCollection(t *testing.T) {
	// Replacing the source with a symlink after the walk must be refused rather
	// than followed or packed as the link target.
	src := t.TempDir()
	repo := filepath.Join(src, "overlay", "repo")
	target := filepath.Join(repo, "a.txt")
	mustWriteFile(t, target, []byte("alpha\n"), 0o644)
	sources, err := resolveExplicitPackSources(packOptions{LocalRoot: src, RemoteRoot: "/"}, []string{"/repo"}, false)
	if err != nil {
		t.Fatalf("resolve sources: %v", err)
	}
	items, err := collectPackItems(context.Background(), sources)
	if err != nil {
		t.Fatalf("collect items: %v", err)
	}
	var fileItem *packItem
	for i := range items {
		if items[i].Type == "file" {
			fileItem = &items[i]
			break
		}
	}
	if fileItem == nil {
		t.Fatal("no file item collected")
	}
	outside := filepath.Join(t.TempDir(), "outside.txt")
	mustWriteFile(t, outside, []byte("outside\n"), 0o644)
	if err := os.Remove(target); err != nil {
		t.Fatalf("remove: %v", err)
	}
	if err := os.Symlink(outside, target); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	if _, err := writePackItem(tw, *fileItem); err == nil {
		t.Fatal("pack followed a symlink that replaced the source after collection")
	}
	_ = tw.Close()
}
