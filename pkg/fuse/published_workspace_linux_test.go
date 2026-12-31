//go:build linux

package fuse

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/sys/unix"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/inofs"
	"github.com/mem9-ai/drive9/pkg/mountcontrol"
)

type workspaceTrace struct {
	t                                      *testing.T
	lookups, remoteLookups, links, renames atomic.Int32
}

func (f *publishedKernelRawFS) Lookup(cancel <-chan struct{}, h *gofuse.InHeader, name string, out *gofuse.EntryOut) gofuse.Status {
	status := f.viewRequestFS.Lookup(cancel, h, name, out)
	if tr := f.workspace; tr != nil {
		tr.lookups.Add(1)
		tr.t.Logf("kernel Lookup parent=%d name=%s ino=%d status=%v ttl=%v", h.NodeId, name, out.NodeId, status, out.EntryTimeout())
	}
	return status
}

// Only the workspace fixture needs these extra Main operations.
func (tr *workspaceTrace) handleMain(m *v2MockMetaServer, w http.ResponseWriter, r *http.Request, body []byte) bool {
	switch r.URL.Path {
	case "/v2/meta/lookup":
		tr.remoteLookups.Add(1)
		tr.t.Logf("Main lookup %s", body)
		return false
	case "/v2/meta/readlink":
		var req client.V2MetaReadLinkRequest
		if err := json.Unmarshal(body, &req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return true
		}
		m.mu.Lock()
		defer m.mu.Unlock()
		if n := m.nodes[req.NodeID]; n != nil && n.kind == client.V2MetaKindSymlink {
			writeV2TestJSON(w, http.StatusOK, client.V2MetaReadLinkResponse{Target: n.target})
		} else {
			writeV2TestErr(w, http.StatusNotFound, client.V2MetaErrCodeNotFound, 2, "missing symlink")
		}
	case "/v2/meta/rename-dir":
		tr.renames.Add(1)
		var req client.V2MetaRenameDirRequest
		if err := json.Unmarshal(body, &req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return true
		}
		m.mu.Lock()
		defer m.mu.Unlock()
		src, dst := m.nodes[req.SrcParentID], m.nodes[req.DstParentID]
		if src == nil || dst == nil || src.children[req.SrcName] == "" || dst.children[req.DstName] != "" {
			http.Error(w, "invalid rename", http.StatusConflict)
			return true
		}
		dst.children[req.DstName] = src.children[req.SrcName]
		delete(src.children, req.SrcName)
		writeV2TestJSON(w, http.StatusOK, client.V2MetaOKResponse{OK: true})
	case "/v2/meta/symlink":
		var req client.V2MetaSymlinkRequest
		if err := json.Unmarshal(body, &req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return true
		}
		tr.links.Add(1)
		tr.t.Logf("Main Symlink parent=%s name=%s", req.ParentID, req.Name)
		m.mu.Lock()
		defer m.mu.Unlock()
		p := m.nodes[req.ParentID]
		if p == nil || p.children == nil || p.children[req.Name] != "" {
			http.Error(w, "invalid symlink", http.StatusConflict)
			return true
		}
		m.nextID++
		n := &v2TestNode{id: fmt.Sprintf("sym_%d", m.nextID), kind: client.V2MetaKindSymlink, mode: 0777, nlink: 1, revision: 1, target: req.Target}
		m.nodes[n.id] = n
		p.children[req.Name] = n.id
		writeV2TestJSON(w, http.StatusOK, client.V2MetaAttrResponse{Attr: m.attrLocked(n)})
	default:
		return false
	}
	return true
}

var workspaceDirs = []string{"project", "project/app", "project/app/web", "project/api", "other", "other/app"}
var workspacePaths = []string{"/node_modules", "/.venv", "/project/node_modules", "/project/.venv", "/project/app/.venv", "/project/app/web/node_modules", "/project/api/.venv"}

type workspaceFixture struct {
	*publishedKernelStack
	other   *client.Client
	ids     map[string]string
	allIDs  []string
	renames int32
}

func (f *workspaceFixture) populate(t *testing.T, replace string) {
	t.Helper()
	for _, dir := range workspaceDirs {
		if replace != "" && dir != replace && !strings.HasPrefix(dir, replace+"/") {
			continue
		}
		resp, err := f.other.V2MetaMkdir(t.Context(), client.V2MetaMkdirRequest{ParentID: f.ids[filepath.Dir(dir)], Name: filepath.Base(dir)})
		if err != nil {
			t.Fatal(err)
		}
		f.ids[dir] = resp.Attr.NodeID
		f.allIDs = append(f.allIDs, resp.Attr.NodeID)
	}
}

func newWorkspaceFixture(t *testing.T, exclusive, guest bool) *workspaceFixture {
	t.Helper()
	short, mp := newShortFuseTestEnv(t)
	mock := newPublishedKernelMock(t)
	mock.workspace = &workspaceTrace{t: t}
	other := client.New(mock.srv.URL, "owner-key")
	other.SetActor("foreign-mount")
	f := &workspaceFixture{other: other, ids: map[string]string{".": "root"}, allIDs: []string{"root"}}
	f.populate(t, "")
	cfg := MountConfig{
		Server: mock.srv.URL, APIKey: "owner-key", MountPoint: mp, RemoteRoot: "/",
		CacheDir: filepath.Join(short, "cache"), LocalRoot: filepath.Join(short, "local"),
		Profile: "coding-agent", Exclusive: exclusive, SyncMode: "strict", WritePolicy: "write-sync",
		WriteCacheFreeRatio: -1, DiskReadCacheFreeRatio: -1, LocalizeFreeRatio: -1,
		DefaultOwner: &Owner{UID: uint32(os.Getuid()), GID: uint32(os.Getgid())},
	}
	if guest {
		// Keep the control directory private while allowing the dropped UID to reach Main.
		accessible, err := os.MkdirTemp("/tmp", "d9ws")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.RemoveAll(accessible) })
		if err = os.Chmod(accessible, 0711); err != nil {
			t.Fatal(err)
		}
		cfg.MountPoint = filepath.Join(accessible, "workspace")
		if err = os.Mkdir(cfg.MountPoint, 0755); err != nil {
			t.Fatal(err)
		}
		cfg.AllowOther = true
		cfg.DefaultOwner = &Owner{UID: 1000, GID: 1000}
	}
	f.publishedKernelStack = mountPublishedKernelStack(t, mock, cfg)
	if !exclusive {
		mock.base.waitSSE(t)
		mock.base.pushSSE("heartbeat", client.HeartbeatEvent{Seq: 1})
	}
	if err := f.requestBind("/.deps", "drive_a"); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(f.ctrl.SocketPath())
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("control socket %v %v", info, err)
	}
	mock.base.sseMu.Lock()
	subs := len(mock.base.sseChans)
	mock.base.sseMu.Unlock()
	t.Logf("exclusive=%v SSE subscribers=%d mount=%s ids=%v", f.cfg.Exclusive, subs, f.mp, f.ids)
	if f.cfg.Exclusive != exclusive || (subs > 0) == exclusive {
		t.Fatal("unexpected mount mode")
	}
	return f
}

func (f *workspaceFixture) move(t *testing.T, dir, dst string) {
	t.Helper()
	parent, name := f.ids[filepath.Dir(dir)], filepath.Base(dir)
	resp, err := f.other.V2MetaRenameDir(t.Context(), client.V2MetaRenameDirRequest{SrcParentID: parent, SrcName: name, DstParentID: parent, DstName: dst})
	if err != nil || !resp.OK {
		t.Fatalf("rename %s to %s: %v %v", dir, dst, resp, err)
	}
	got, err := f.other.V2MetaLookup(t.Context(), client.V2MetaLookupRequest{ParentID: parent, Name: dst})
	if err != nil || got.Attr.NodeID != f.ids[dir] {
		t.Fatalf("verify rename %s to %s: %v %v", dir, dst, got, err)
	}
	f.renames++
	t.Logf("Main rename %s -> %s node=%s", dir, dst, got.Attr.NodeID)
}

func (f *workspaceFixture) alias(t *testing.T) {
	t.Helper()
	for _, pair := range [][2]string{{"other", "archive"}, {"project", "other"}} {
		src, dst := pair[0], pair[1]
		f.move(t, src, dst)
		if !f.cfg.Exclusive {
			f.notifyRename(t, "root", src, dst, f.ids[src], true)
		}
	}
	f.populate(t, "project")
}

func (f *workspaceFixture) replace(t *testing.T, dir string, symlink, notify bool) {
	t.Helper()
	parent, name := f.ids[filepath.Dir(dir)], filepath.Base(dir)
	old := f.ids[dir]
	f.move(t, dir, "moved")
	if symlink {
		link, err := f.other.V2MetaSymlink(t.Context(), client.V2MetaSymlinkRequest{ParentID: parent, Name: name, Target: "moved"})
		if err != nil {
			t.Fatal(err)
		}
		f.ids[dir] = link.Attr.NodeID
	} else {
		f.populate(t, dir)
	}
	t.Logf("replaced %s old=%s new=%s symlink=%v notify=%v", dir, old, f.ids[dir], symlink, notify)
	if notify {
		f.notifyRename(t, parent, name, "moved", old, false)
	}
}

func (f *workspaceFixture) notifyRename(t *testing.T, parent, name, dst, old string, structural bool) {
	t.Helper()
	watch := name
	if structural {
		watch = dst
	}
	v := f.raw.currentTarget().fs.(*v2RuntimeFS)
	seen := make(chan inofs.CacheEvent, 1)
	unsub := v.remote.Subscribe(func(ev inofs.CacheEvent) {
		if ev.Kind == inofs.EventEntryChanged && ev.Name == watch {
			select {
			case seen <- ev:
			default:
			}
		}
	})
	defer unsub()
	meta := &client.FSEventMeta{SrcName: name, DstParentNodeID: parent, DstName: dst}
	seq := uint64(f.renames) + 1
	if structural {
		f.mock.base.pushSSE("reset", client.ResetEvent{Reason: "structural_change", Seq: seq, Path: "/" + dst, Op: "rename", Actor: "foreign-mount", NodeID: old, ParentNodeID: parent, EventMeta: meta})
	} else {
		f.mock.base.pushSSE("file_changed", client.ChangeEvent{Seq: seq, Op: "rename_dir", Actor: "foreign-mount", NodeID: old, ParentNodeID: parent, EventMeta: meta})
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	select {
	case ev := <-seen:
		t.Logf("SSE user cache event %+v", ev)
		if !ev.KernelInvalidate {
			t.Error("no kernel invalidation requested")
		}
		if err := v.Adapter.Drain(ctx); err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("no SSE entry invalidation")
	}
}

func (f *workspaceFixture) verifyMain(t *testing.T, expectedLinks int32) {
	t.Helper()
	tr := f.mock.workspace
	t.Logf("kernel lookups=%d Main lookups=%d Main symlinks=%d fixture links=%d", tr.lookups.Load(), tr.remoteLookups.Load(), tr.links.Load(), expectedLinks)
	if tr.renames.Load() != f.renames {
		t.Errorf("Main rename calls=%d fixture=%d", tr.renames.Load(), f.renames)
	}
	if tr.links.Load() != expectedLinks || f.mock.mutations.Load() != 0 || f.mock.base.remoteMutations.Load() != int64(len(f.allIDs)-1) {
		t.Errorf("unexpected remote mutation: symlinks=%d Published=%d Main other=%d fixture mkdir=%d", tr.links.Load(), f.mock.mutations.Load(), f.mock.base.remoteMutations.Load(), len(f.allIDs)-1)
	}
	for _, id := range f.allIDs {
		for _, leaf := range []string{"node_modules", ".venv"} {
			a, err := f.other.V2MetaLookup(t.Context(), client.V2MetaLookupRequest{ParentID: id, Name: leaf})
			if !client.IsV2MetaNotFound(err) {
				t.Errorf("Main %s/%s: %v %v", id, leaf, a, err)
			}
		}
	}
}

func TestInodePublishedFSBindKernelWorkspace(t *testing.T) {
	requirePublishedKernelFuse(t)
	for _, exclusive := range []bool{true, false} {
		t.Run(fmt.Sprintf("exclusive=%t", exclusive), func(t *testing.T) {
			t.Run("routes", func(t *testing.T) {
				f := newWorkspaceFixture(t, exclusive, false)
				target := filepath.Join(f.mp, ".deps", "tool.txt")
				if err := os.Symlink(target, filepath.Join(f.mp, "node_modules")); err != nil {
					t.Fatal(err)
				}
				if got, err := os.Readlink(filepath.Join(f.cfg.LocalRoot, "overlay", "node_modules")); err != nil || got != target {
					t.Fatalf("overlay %s %v", got, err)
				}
				assertKernelReadOnly(t, os.Symlink(target, filepath.Join(f.mp, ".deps", "nested", "node_modules")))
				resp, err := mountcontrol.RequestFSBindings(t.Context(), f.ctrl.SocketPath(), f.mp, nil, "/node_modules", "/.deps", "/.deps/nested/node_modules", "/.deps2", "/project/.venv", "/target")
				if err != nil {
					t.Fatal(err)
				}
				for i, want := range []string{"local-only", "published", "published", "remote-persistent", "local-only", "local-conditional"} {
					if resp.Paths[i].Storage != want {
						t.Errorf("got %+v want %s", resp.Paths[i], want)
					}
				}
				f.verifyMain(t, 0)
				if err := os.Symlink(target, filepath.Join(f.mp, "src")); err != nil {
					t.Fatal(err)
				}
				a, err := f.other.V2MetaLookup(t.Context(), client.V2MetaLookupRequest{ParentID: "root", Name: "src"})
				if err != nil || a.Attr.Kind != client.V2MetaKindSymlink || f.mock.workspace.links.Load() != 1 {
					t.Fatalf("remote control %v %v", a, err)
				}
			})
			for _, order := range []string{"normal", "reverse"} {
				t.Run(order, func(t *testing.T) {
					runWorkspaceLinks(t, newWorkspaceFixture(t, exclusive, false), order, "", false, false)
				})
			}
			for _, window := range []string{"alias", "alias-nested"} {
				t.Run(window, func(t *testing.T) {
					runWorkspaceLinks(t, newWorkspaceFixture(t, exclusive, false), window, "project", false, !exclusive)
				})
			}
			for _, window := range []string{"query", "ancestor", "preflight", "no-event"} {
				if window == "no-event" && exclusive {
					continue
				}
				for _, dir := range []string{"project", "project/app"} {
					for _, symlink := range []bool{false, true} {
						if symlink && window == "no-event" {
							continue
						}
						t.Run(fmt.Sprintf("%s/%s/symlink=%t", window, dir, symlink), func(t *testing.T) {
							runWorkspaceLinks(t, newWorkspaceFixture(t, exclusive, false), window, dir, symlink, !exclusive && window != "no-event")
						})
					}
				}
			}
			if binary := os.Getenv("DRIVE9_TEST_GUEST_BINARY"); binary != "" {
				t.Run("guest", func(t *testing.T) { runWorkspaceGuest(t, newWorkspaceFixture(t, exclusive, true), binary) })
			}
		})
	}
}

// TestWorkspaceRefresh1245 deliberately re-walks the replaced path outside Guest.
func TestWorkspaceRefresh1245(t *testing.T) {
	if os.Getenv("DRIVE9_REPRO_1245") != "1" {
		t.Skip("set DRIVE9_REPRO_1245=1 for the forced refresh reproducer")
	}
	requirePublishedKernelFuse(t)
	for _, exclusive := range []bool{true, false} {
		for _, dir := range []string{"project", "project/app"} {
			t.Run(fmt.Sprintf("exclusive=%t/%s", exclusive, dir), func(t *testing.T) {
				runWorkspaceLinks(t, newWorkspaceFixture(t, exclusive, false), "refresh", dir, false, !exclusive)
			})
		}
	}
}

func workspaceSiblingPaths(nested bool) []string {
	if nested {
		return []string{"/project/app/node_modules", "/other/app/.venv"}
	}
	return []string{"/project/node_modules", "/other/.venv"}
}

func runWorkspaceLinks(t *testing.T, f *workspaceFixture, window, dir string, symlink, notify bool) {
	t.Helper()
	paths := slices.Clone(workspacePaths)
	alias := window == "alias" || window == "alias-nested"
	wantDirs := 5
	if alias {
		paths = workspaceSiblingPaths(window == "alias-nested")
		if window == "alias" {
			wantDirs = 3
		}
	}
	if window == "reverse" {
		slices.Reverse(paths)
	}
	resp, err := mountcontrol.RequestFSBindings(t.Context(), f.ctrl.SocketPath(), f.mp, nil, paths...)
	if err != nil || resp.FSBinding == nil || resp.FSBinding.FSID != "drive_a" || resp.FSBinding.Path != "/.deps" {
		t.Fatalf("query %v %v", resp, err)
	}
	for _, item := range resp.Paths {
		if item.Storage != "local-only" {
			t.Fatal(item)
		}
	}
	var fixtureLinks int32
	if symlink {
		fixtureLinks = 1
	}
	defer f.verifyMain(t, fixtureLinks)
	if dir != "" {
		defer func() {
			if f.renames == 0 {
				t.Error("rename window not reached")
			}
		}()
	}
	if window == "query" {
		f.replace(t, dir, symlink, notify)
	}
	flags := unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC | unix.O_PATH
	root, err := unix.Open(f.mp, flags, 0)
	if err != nil {
		t.Fatal(err)
	}
	dirs := map[string]int{"/": root}
	defer func() {
		for _, fd := range dirs {
			_ = unix.Close(fd)
		}
	}()
	tr := f.mock.workspace
	for _, p := range paths {
		parent := "/"
		for _, name := range strings.Split(strings.Trim(filepath.Dir(p), "/"), "/") {
			if name == "" {
				continue
			}
			next := filepath.Join(parent, name)
			if _, ok := dirs[next]; !ok {
				before, remote := tr.lookups.Load(), tr.remoteLookups.Load()
				fd, err := unix.Openat(dirs[parent], name, flags, 0)
				if err != nil {
					if f.renames == 0 {
						t.Fatal(err)
					}
					t.Logf("preflight rejected %s: %v", next, err)
					return
				}
				dirs[next] = fd
				var st unix.Stat_t
				if err = unix.Fstat(fd, &st); err != nil {
					t.Fatal(err)
				}
				t.Logf("opened %s inode=%d kernel Lookup delta=%d Main lookup delta=%d", next, st.Ino, tr.lookups.Load()-before, tr.remoteLookups.Load()-remote)
				if next == "/project" {
					if alias {
						f.alias(t)
					} else if window == "ancestor" {
						f.replace(t, dir, symlink, notify)
					}
				}
			}
			parent = next
		}
		var stat unix.Stat_t
		if err = unix.Fstatat(dirs[parent], filepath.Base(p), &stat, unix.AT_SYMLINK_NOFOLLOW); !errors.Is(err, unix.ENOENT) {
			if f.renames != 0 {
				t.Logf("preflight rejected %s: %v", p, err)
				return
			}
			t.Fatalf("preflight %s: %v", p, err)
		}
	}
	if len(dirs) != wantDirs {
		t.Fatalf("opened %d prefixes", len(dirs))
	}
	if window == "preflight" || window == "refresh" || window == "no-event" {
		f.replace(t, dir, symlink, notify)
	}
	v := f.raw.currentTarget().fs.(*v2RuntimeFS)
	if window == "refresh" {
		// Artificial re-walk only. The normal case never reopens a cached ancestor.
		var fresh unix.Stat_t
		if err = unix.Fstatat(root, dir, &fresh, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			t.Fatal(err)
		}
		var held unix.Stat_t
		if err = unix.Fstat(dirs["/"+dir], &held); err != nil {
			t.Fatal(err)
		}
		t.Logf("forced root traversal %s held=%d observed=%d refreshed=%v", dir, held.Ino, fresh.Ino, held.Ino != fresh.Ino)
		if notify && held.Ino == fresh.Ino {
			t.Error("invalidation did not expose replacement")
		}
	}
	target := filepath.Join(f.mp, ".deps", "tool.txt")
	for _, p := range paths {
		fd := dirs[filepath.Dir(p)]
		var st unix.Stat_t
		if err = unix.Fstat(fd, &st); err != nil {
			t.Fatal(err)
		}
		route, routeErr := v.localize.SymlinkStorage(t.Context(), st.Ino, p)
		t.Logf("held parent=%d path=%s route=%s err=%v", st.Ino, p, route, routeErr)
		if err = unix.Symlinkat(target, fd, filepath.Base(p)); err != nil {
			if f.renames == 0 {
				t.Fatal(err)
			}
			t.Logf("creation rejected %s: %v", p, err)
			return
		}
	}
	if f.renames != 0 && window != "refresh" {
		return
	}
	for _, p := range paths {
		if got, err := os.Readlink(filepath.Join(f.cfg.LocalRoot, "overlay", p)); err != nil || got != target {
			t.Errorf("overlay %s=%q %v", p, got, err)
		}
		if got, err := os.Readlink(filepath.Join(f.mp, p)); err != nil || got != target {
			t.Errorf("after creation %s=%q %v", p, got, err)
		} else if window != "refresh" {
			assertKernelFile(t, filepath.Join(f.mp, p), "published-A")
		}
	}
}

func runWorkspaceGuest(t *testing.T, f *workspaceFixture, binary string) {
	t.Helper()
	cli := os.Getenv("DRIVE9_TEST_CLI")
	if !filepath.IsAbs(cli) || !filepath.IsAbs(binary) {
		t.Fatal("provide absolute DRIVE9_TEST_CLI and DRIVE9_TEST_GUEST_BINARY")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, binary, "-test.run=^TestAgentCoreMountedWorkspace$", "-test.v")
	cmd.Env = append(os.Environ(), fmt.Sprintf("EXCLUSIVE=%t", f.cfg.Exclusive), "DRIVE9_TEST_WORKSPACE="+f.mp, "DRIVE9_TEST_CLI="+cli, "DRIVE9_TEST_DEPS_ID=drive_a")
	window := os.Getenv("DRIVE9_TEST_WINDOW")
	dir := os.Getenv("DRIVE9_TEST_REPLACE")
	mode := os.Getenv("TEST_MODE")
	if !slices.Contains([]string{"", "link", "alias"}, mode) || mode == "alias" && window != "" && (window != "ancestor" || dir != "project") || mode == "link" && window == "" {
		t.Fatalf("invalid guest mode %q for %s %s", mode, window, dir)
	}
	syncDir := ""
	if window != "" {
		if !slices.Contains([]string{"query", "ancestor", "preflight"}, window) || (dir != "project" && dir != "project/app") {
			t.Fatal("invalid guest window or replacement")
		}
		var err error
		syncDir, err = os.MkdirTemp("/tmp", "d9sync")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.RemoveAll(syncDir) })
		if err := os.Chown(syncDir, 1000, 1000); err != nil {
			t.Fatal(err)
		}
		cmd.Env = append(cmd.Env, "DRIVE9_TEST_SYNC_DIR="+syncDir)
	}
	var expectedLinks int32
	if mode == "link" {
		expectedLinks = 1
	}
	defer f.verifyMain(t, expectedLinks)
	var output strings.Builder
	cmd.Stdout = &output
	cmd.Stderr = &output
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		err := cmd.Wait()
		t.Log(output.String())
		if syncDir == "" {
			paths := workspacePaths
			if mode == "alias" {
				paths = workspaceSiblingPaths(os.Getenv("NESTED") == "yes")
			}
			for _, p := range paths {
				link, linkErr := os.Readlink(filepath.Join(f.cfg.LocalRoot, "overlay", p))
				if linkErr == nil {
					t.Logf("guest overlay %s -> %s", p, link)
				} else {
					t.Error(linkErr)
				}
			}
		}
		if err != nil || !strings.Contains(output.String(), "--- PASS: TestAgentCoreMountedWorkspace") {
			t.Errorf("guest failed or skipped: %v", err)
		}
	}()
	if syncDir != "" {
		tick := time.NewTicker(5 * time.Millisecond)
		defer tick.Stop()
		for {
			if _, err := os.Stat(filepath.Join(syncDir, "ready")); err == nil {
				break
			} else if !os.IsNotExist(err) {
				t.Fatal(err)
			}
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-tick.C:
			}
		}
		if mode == "alias" {
			f.alias(t)
		} else {
			f.replace(t, dir, mode == "link", !f.cfg.Exclusive)
		}
		done, err := os.OpenFile(filepath.Join(syncDir, "done"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			t.Fatal(err)
		}
		if err := done.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
