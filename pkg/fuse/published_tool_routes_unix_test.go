//go:build !windows

package fuse

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/juicedata/juicefs/pkg/meta"

	"github.com/mem9-ai/drive9/internal/testbackend"
	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/mountcontrol"
	"github.com/mem9-ai/drive9/pkg/mountstate"
)

func TestPublishedToolCredentialActivation(t *testing.T) {
	b := testbackend.NewBackend()
	var probes atomic.Int32
	var status atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/tokens" {
			b.ServeHTTP(w, r)
			return
		}
		probes.Add(1)
		w.WriteHeader(int(status.Load()))
		if status.Load() == 200 {
			_, _ = io.WriteString(w, `{"tokens":[]}`)
		} else {
			_, _ = io.WriteString(w, `{"error":"scoped token cannot manage tokens"}`)
		}
	}))
	t.Cleanup(srv.Close)
	cfg := MountConfig{Server: srv.URL, APIKey: "consumer", MountPoint: t.TempDir(), RemoteRoot: "/", CacheDir: t.TempDir(), Extensions: []string{"core"}}
	check := func(code int32, wantTools int, wantError bool, wantProbes int32) {
		t.Helper()
		status.Store(code)
		probes.Store(0)
		v, err := prepareMountView(t.Context(), cfg, client.New(srv.URL, cfg.APIKey), "credential-test")
		if v != nil {
			defer func() { _ = v.close(context.Background()) }()
		}
		if (err != nil) != wantError || probes.Load() != wantProbes {
			t.Errorf("scope %d: error=%v probes=%d, want error=%t probes=%d", code, err, probes.Load(), wantError, wantProbes)
		}
		if err == nil {
			tools, err := v.switcher.toolMounts(t.Context(), nil)
			if err != nil || len(tools) != wantTools {
				t.Errorf("scope %d: tools=%v error=%v, want %d bindings", code, tools, err, wantTools)
			}
		}
	}
	check(503, 0, false, 0)
	var scope string
	for _, code := range []int32{403, 503} {
		status.Store(code)
		probes.Store(0)
		v, err := prepareMountView(t.Context(), cfg, client.New(srv.URL, cfg.APIKey), "credential-test")
		if err != nil {
			t.Fatal(err)
		}
		scope = v.switcher.toolScopeKey
		_, err = v.switcher.toolMounts(t.Context(), &mountcontrol.ToolMountUpdate{Path: "/tools", LayerID: toolFixtureLayer})
		got, _ := v.switcher.toolMounts(t.Context(), nil)
		_ = v.close(context.Background())
		if err == nil || !strings.Contains(err.Error(), "verified whole-drive") || probes.Load() != 1 || len(got) != 0 {
			t.Fatalf("status %d: err=%v probes=%d tools=%v", code, err, probes.Load(), got)
		}
	}
	// Unbinding the last tool persists an empty selection that overrides seeds.
	if err := mountstate.WriteToolMounts(scope, map[string]string{}); err != nil {
		t.Fatal(err)
	}
	cfg.PublishedTools = map[string]string{"/tools": toolFixtureLayer}
	check(503, 0, false, 0)
	cfg.PublishedTools = nil
	check(403, 0, false, 0)
	if err := mountstate.WriteToolMounts(scope, map[string]string{"/tools": toolFixtureLayer}); err != nil {
		t.Fatal(err)
	}
	check(503, 0, true, 1)
	check(403, 0, true, 1)
	check(200, 1, false, 1)
}

func TestPublishedToolInternalRead(t *testing.T) {
	b := testbackend.NewBackend()
	b.Seed("/tool/.gitignore", []byte("workspace"))
	var workspace atomic.Int32
	v := toolWorkspace(t, b, map[string]string{"/tool": toolFixtureLayer}, []string{"/tool/local", "/tool/absent"}, func(w http.ResponseWriter, r *http.Request) bool {
		if r.Method != http.MethodGet {
			return false
		}
		if strings.HasPrefix(r.URL.Path, "/v1/fs/tool/") {
			workspace.Add(1)
		}
		const prefix = "/v1/published-layers/" + toolFixtureLayer + "/v1/fs/"
		if !strings.HasPrefix(r.URL.Path, prefix) {
			return false
		}
		if r.URL.Path != prefix+".gitignore" {
			http.NotFound(w, r)
			return true
		}
		w.Header().Set("X-Drive9-Published-Layer-ID", toolFixtureLayer)
		w.Header().Set("X-Dat9-Resource-ID", "published_rules")
		w.Header().Set("ETag", `"rules"`)
		http.ServeContent(w, r, ".gitignore", time.Time{}, strings.NewReader("published"))
		return true
	})
	f := v.switcher.current.fs
	for _, tc := range []struct {
		off, limit int64
		want       string
	}{{0, 0, "published"}, {2, 3, "bli"}, {5, 0, "shed"}, {20, 0, ""}} {
		res, st := f.dispatch(t.Context(), &fs.Op{Kind: fs.OpRead, Path: "/tool/.gitignore", Offset: tc.off, Limit: tc.limit})
		if st != gofuse.OK || string(res.Data) != tc.want {
			t.Fatalf("read %d/%d = %s %q", tc.off, tc.limit, st, res.Data)
		}
	}
	dir := filepath.Join(v.switcher.cfg.LocalRoot, "overlay", "tool")
	if err := os.MkdirAll(dir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "local"), []byte("local"), 0600); err != nil {
		t.Fatal(err)
	}
	if result, st := f.dispatch(t.Context(), &fs.Op{Kind: fs.OpRead, Path: "/tool/local", Offset: 1, Limit: 3}); st != gofuse.OK || string(result.Data) != "oca" {
		t.Fatalf("local: %v %q", st, result.Data)
	}
	for _, path := range []string{"/tool/absent", "/tool/not-there"} {
		if _, st := f.dispatch(t.Context(), &fs.Op{Kind: fs.OpRead, Path: path}); st != gofuse.ENOENT {
			t.Errorf("%s: %v", path, st)
		}
	}
	if workspace.Load() != 0 {
		t.Fatalf("workspace reads %d", workspace.Load())
	}
}

func TestPublishedToolPauseHardlinkMetadata(t *testing.T) {
	b := testbackend.NewBackend()
	b.SeedDir("/src", 0755)
	b.SeedDir("/tools", 0755)
	b.Seed("/src/b", []byte("B"))
	b.SeedHardlink("/src/b", "/tools/a")
	v := toolWorkspace(t, b, map[string]string{}, nil, nil)
	cb, f := v.switcher.adapter, v.switcher.current.fs
	id := lookupForTest(t, f, "/src/b").NodeId
	if got := lookupForTest(t, f, "/tools/a").NodeId; got != id {
		t.Fatal("missing alias")
	}
	if p, _ := f.inodes.GetPath(id); p != "/src/b" {
		t.Fatalf("unexpected primary %s", p)
	}
	h := gofuse.InHeader{NodeId: id}
	in := &gofuse.SetAttrIn{}
	in.InHeader, in.Valid = h, gofuse.FATTR_SIZE
	var called bool
	v.switcher.notifier = &viewCacheProbe{entry: func(parent uint64, name string) gofuse.Status {
		if parent == 1 && name == "tools" {
			called = true
			if st := cb.SetAttr(nil, in, &gofuse.AttrOut{}); st != gofuse.EAGAIN {
				t.Errorf("truncate during bind: %v", st)
			}
			if st := cb.SetXAttr(nil, &gofuse.SetXAttrIn{InHeader: h}, "user.tool", []byte("x")); st != gofuse.EAGAIN {
				t.Errorf("setxattr during bind: %v", st)
			}
			if st := cb.RemoveXAttr(nil, &h, "user.tool"); st != gofuse.EAGAIN {
				t.Errorf("removexattr during bind: %v", st)
			}
		}
		return gofuse.OK
	}}
	if _, err := v.switcher.toolMounts(t.Context(), &mountcontrol.ToolMountUpdate{Path: "/tools", LayerID: toolFixtureLayer}); err != nil || !called {
		t.Fatalf("notify=%t err=%v", called, err)
	}
	if node, ok := b.Node("/src/b"); !ok || string(node.Data) != "B" {
		t.Fatal("workspace was truncated")
	}
}

func TestPublishedToolDirtyExtentAlias(t *testing.T) {
	v := newEmptyToolMount(t)
	b, f := v.sharedExtent.Bridge, v.switcher.current.fs
	var ino meta.Ino
	if st := b.Create(meta.Background(), 1, "outside", 0644, 0, uint32(syscall.O_CREAT), &ino, nil); st != 0 {
		t.Fatal(st)
	}
	id := f.inodes.LookupWithIdentity("/outside", "shared", 2, false, 0, time.Now())
	if got := f.inodes.LookupWithIdentity("/slot/a", "shared", 2, false, 0, time.Now()); got != id {
		t.Fatal("missing alias")
	}
	f.inodes.SetExtentIno(id, uint64(ino))
	b.MarkFreshCreate(ino)
	if err := b.FlushFileFinal(t.Context(), ino); err == nil || !b.RetainClosedIfUncommitted("/outside", ino) {
		t.Fatal("expected retained failed commit")
	}
	req := &mountcontrol.ToolMountUpdate{Path: "/slot", LayerID: toolFixtureLayer}
	if _, err := v.switcher.toolMounts(t.Context(), req); !errors.Is(err, syscall.EBUSY) {
		t.Fatalf("dirty alias escaped: %v", err)
	}
	if f.tools.Load() == nil || len(*f.tools.Load()) != 0 {
		t.Fatal("failed bind changed mapping")
	}
}

func TestPublishedToolProbeDoesNotOwnSwitch(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	v := toolWorkspace(t, testbackend.NewBackend(), map[string]string{}, nil, func(w http.ResponseWriter, r *http.Request) bool {
		if r.Method == http.MethodHead && strings.HasPrefix(r.URL.Path, "/v1/published-layers/"+toolFixtureLayer+"/") {
			close(started)
			select {
			case <-release:
			case <-r.Context().Done():
			}
		}
		return false
	})
	defer unblock()
	sw := v.switcher
	bind := func(path, layer string) error {
		_, err := sw.toolMounts(t.Context(), &mountcontrol.ToolMountUpdate{Path: path, LayerID: layer})
		return err
	}
	done := make(chan error, 1)
	go func() { done <- bind("/go", toolFixtureLayer) }()
	awaitUnlinkTest(t, started)
	if !sw.mu.TryLock() {
		t.Fatal("root verification held the switch lock")
	}
	sw.mu.Unlock()
	if got, err := sw.toolMounts(t.Context(), nil); err != nil || len(got) != 0 {
		t.Fatalf("read during verification: %v %v", got, err)
	}
	if err := bind("/rust", secondToolLayer); err != nil {
		t.Fatal(err)
	}
	if err := bind("/go", secondToolLayer); err != nil {
		t.Fatal(err)
	}
	unblock()
	if err := awaitUnlinkTest(t, done); err == nil {
		t.Fatal("late verification overwrote newer selection")
	}
	if got, err := sw.toolMounts(t.Context(), nil); err != nil || got["/go"] != secondToolLayer || got["/rust"] != secondToolLayer {
		t.Fatalf("stale update: %v %v", got, err)
	}
}

func TestPublishedToolProbeDuringRecovery(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	v := toolWorkspace(t, testbackend.NewBackend(), map[string]string{}, nil, func(_ http.ResponseWriter, r *http.Request) bool {
		if r.Method == http.MethodHead && strings.HasPrefix(r.URL.Path, "/v1/published-layers/") {
			close(started)
			select {
			case <-release:
			case <-r.Context().Done():
			}
		}
		return false
	})
	defer unblock()
	sw := v.switcher
	req := &mountcontrol.ToolMountUpdate{Path: "/tool", LayerID: toolFixtureLayer}
	sw.recoveringPaused.Store(true)
	_, err := sw.toolMounts(t.Context(), req)
	sw.recoveringPaused.Store(false)
	if !errors.Is(err, mountstate.ErrSwitchPending) {
		t.Fatalf("during recovery: %v", err)
	}

	// A whole-view switch can decide after the ping but before HEAD returns.
	done := make(chan error, 1)
	go func() { _, err := sw.toolMounts(t.Context(), req); done <- err }()
	awaitUnlinkTest(t, started)
	target := mountstate.SwitchBinding{LayerID: secondToolLayer, ReadOnly: true, BaseRootPath: "/"}
	if _, _, err := sw.journal.Decide("pending-view", sw.journal.Snapshot().Generation, target); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sw.journal.AbortPendingForUnmount() }()
	unblock()
	if err := awaitUnlinkTest(t, done); !errors.Is(err, mountstate.ErrSwitchPending) || len(*sw.current.fs.tools.Load()) != 0 {
		t.Fatalf("accepted late probe: %v", err)
	}
	if saved, err := mountstate.ReadToolMounts(sw.toolScopeKey); err != nil || len(saved) != 0 {
		t.Fatalf("saved after conflict: %v %v", saved, err)
	}
}

func TestPublishedToolRefreshProjectedAncestor(t *testing.T) {
	b := testbackend.NewBackend()
	b.SeedDir("/slot", 0755)
	var hide atomic.Bool
	v := toolWorkspace(t, b, map[string]string{"/slot/tool": toolFixtureLayer}, nil, func(w http.ResponseWriter, r *http.Request) bool {
		if hide.Load() && r.Method == http.MethodHead && strings.TrimSuffix(r.URL.Path, "/") == "/v1/fs/slot" {
			w.Header().Set("X-Dat9-Resource-ID", "file")
			w.Header().Set("X-Dat9-Mode", "420")
			return true
		}
		return false
	})
	f, cb := v.switcher.current.fs, v.switcher.adapter
	h := gofuse.InHeader{NodeId: lookupForTest(t, f, "/slot").NodeId}
	set := func() gofuse.Status {
		return cb.SetXAttr(nil, &gofuse.SetXAttrIn{InHeader: h}, "user.base", []byte("B"))
	}
	if st := set(); st != gofuse.OK {
		t.Fatal(st)
	}
	for _, masked := range []bool{true, false} {
		hide.Store(masked)
		f.Ctx.DirCache.Invalidate("/")
		var out gofuse.AttrOut
		if st := cb.GetAttr(nil, &gofuse.GetAttrIn{InHeader: h}, &out); st != gofuse.OK || out.Mode&syscall.S_IFMT != syscall.S_IFDIR {
			t.Fatalf("getattr: %v mode %o", st, out.Mode)
		}
		if got := f.projectedToolAncestor(h.NodeId); got != masked {
			t.Fatalf("projected=%t want %t", got, masked)
		}
		_, st := cb.GetXAttr(nil, &h, "user.base", make([]byte, 8))
		if masked && (st != gofuse.ENOATTR || set() != gofuse.Status(syscall.EROFS)) || !masked && st != gofuse.OK {
			t.Fatalf("masked=%t xattr=%v", masked, st)
		}
	}
}

func TestPublishedToolOverlayTakesProjectedRoot(t *testing.T) {
	v := toolWorkspace(t, testbackend.NewBackend(), map[string]string{"/tool": toolFixtureLayer}, []string{"/tool"}, nil)
	f, cb := v.switcher.current.fs, v.switcher.adapter
	var projected gofuse.EntryOut
	f.fillEntryOut("/tool", &toolAncestorAttr, true, &projected)
	dir := filepath.Join(v.switcher.cfg.LocalRoot, "overlay", "tool")
	if err := os.MkdirAll(dir, 0755); err != nil {
		t.Fatal(err)
	}
	var in gofuse.SetAttrIn
	in.NodeId, in.Valid, in.Mode = projected.NodeId, gofuse.FATTR_MODE, 0700
	if st := cb.SetAttr(nil, &in, &gofuse.AttrOut{}); st != gofuse.OK {
		t.Fatalf("chmod overlay: %v", st)
	}
	if info, err := os.Stat(dir); err != nil || info.Mode().Perm() != 0700 {
		t.Fatalf("local chmod: %v %v", info, err)
	}
}

func TestPublishedToolOpenDirAcceptsFreshRetry(t *testing.T) {
	var f *FS
	var pages atomic.Int32
	v := toolWorkspace(t, testbackend.NewBackend(), map[string]string{"/tool": toolFixtureLayer}, nil, func(w http.ResponseWriter, r *http.Request) bool {
		if r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/v1/published-layers/") && r.URL.Query().Has("list") {
			if pages.Add(1) == 1 {
				f.epoch.NextEpoch("/tool")
			}
			w.Header().Set("X-Drive9-Published-Layer-ID", toolFixtureLayer)
			_, _ = io.WriteString(w, `{"entries":[]}`)
			return true
		}
		return false
	})
	f = v.switcher.current.fs
	f.publishedBatch = nil // ordinary LIST fallback also retries a lost observation
	var projected gofuse.EntryOut
	f.fillEntryOut("/tool", &toolAncestorAttr, true, &projected)
	var out gofuse.OpenOut
	h := gofuse.InHeader{NodeId: projected.NodeId}
	if st := v.switcher.adapter.OpenDir(nil, &gofuse.OpenIn{InHeader: h}, &out); st != gofuse.OK || pages.Load() != 2 {
		t.Fatalf("opendir: %v, %d pages", st, pages.Load())
	}
	v.switcher.adapter.ReleaseDir(&gofuse.ReleaseIn{InHeader: h, Fh: out.Fh})
}

func TestPublishedToolCacheRetirement(t *testing.T) {
	v := toolWorkspace(t, testbackend.NewBackend(), map[string]string{"/tool": toolFixtureLayer}, nil, nil)
	sw := v.switcher
	f := sw.current.fs
	c := f.publishedBatch.cache
	c.StoreOwned("/src/app", []byte("B"), 1)
	key := f.publishedSmallCacheKey("/tool/a", "published_a", f.viewGen.Load())
	// Simulate a read holding the view lock after it validated the previous
	// client. Its store must finish before the binding sweep can complete.
	done := make(chan error, 1)
	f.viewMu.RLock()
	old := f.tools.Load()
	go func() {
		_, err := sw.toolMounts(t.Context(), &mountcontrol.ToolMountUpdate{Path: "/tool", ExpectedLayerID: toolFixtureLayer, LayerID: secondToolLayer})
		done <- err
	}()
	func() {
		defer f.viewMu.RUnlock()
		waitFor(t, 3*time.Second, func() bool { return f.tools.Load() != old })
		c.StorePublishedOwned(key, []byte("L1"), 1)
	}()
	if err := awaitUnlinkTest(t, done); err != nil {
		t.Fatal(err)
	}
	if _, hit := c.ReadPublishedCached(key, 1); hit {
		t.Fatal("old read survived switch")
	}
	key = f.publishedSmallCacheKey("/tool/a", "published_b", f.viewGen.Load())
	c.StorePublishedOwned(key, []byte("L2"), 1)
	f.viewMu.Lock()
	f.invalidateOverlayAliasesLocked([]retiredOverlayAlias{{path: "/tool/a"}})
	f.viewMu.Unlock()
	if _, hit := c.ReadPublishedCached(key, 1); hit {
		t.Fatal("obsolete overlay generation retained")
	}
	if data, hit := c.ReadCached("/src/app", 1); !hit || string(data) != "B" {
		t.Fatal("retired ordinary workspace bytes")
	}
}

func TestPublishedToolWaitsForActiveAliasTruncate(t *testing.T) {
	b := testbackend.NewBackend()
	b.SeedDir("/src", 0755)
	b.SeedDir("/tools", 0755)
	b.Seed("/src/b", []byte("B"))
	b.SeedHardlink("/src/b", "/tools/a")
	entered, resume := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(resume) })
	v := toolWorkspace(t, b, map[string]string{}, nil, func(w http.ResponseWriter, r *http.Request) bool {
		if r.Method == http.MethodPut && r.URL.Path == "/v1/fs/src/b" {
			close(entered)
			select {
			case <-resume:
			case <-r.Context().Done():
			}
		}
		return false
	})
	defer unblock()
	f, cb := v.switcher.current.fs, v.switcher.adapter
	var in gofuse.SetAttrIn
	in.NodeId, in.Valid = lookupForTest(t, f, "/src/b").NodeId, gofuse.FATTR_SIZE
	if got := lookupForTest(t, f, "/tools/a").NodeId; got != in.NodeId {
		t.Fatal("expected shared inode")
	}
	done := make(chan gofuse.Status, 1)
	go func() { done <- cb.SetAttr(nil, &in, &gofuse.AttrOut{}) }()
	awaitUnlinkTest(t, entered)
	// Keep the writer inside the actual workspace PUT through the idle check.
	pause, err := cb.admission.pausePath("/tools", "/tools")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = pause.resume() }()
	if err := pause.atIdle(t.Context(), func() error { return nil }); !errors.Is(err, errViewCallbacksActive) {
		t.Fatalf("did not wait for outside alias: %v", err)
	}
	unblock()
	if st := awaitUnlinkTest(t, done); st != gofuse.OK {
		t.Fatalf("truncate=%v", st)
	}
	if err := pause.atIdle(t.Context(), func() error { return nil }); err != nil {
		t.Fatal(err)
	}
}

func TestPublishedToolRequiresNegotiation(t *testing.T) {
	v := toolWorkspace(t, testbackend.NewBackend(), map[string]string{}, nil, nil)
	ctrl, err := startMountViewControlServer(v.switcher.cfg.MountPoint, v.switcher)
	if err != nil {
		t.Fatal(err)
	}
	defer ctrl.Close()
	conn, err := net.Dial("unix", ctrl.SocketPath())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	if err := conn.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	update := &mountcontrol.ToolMountUpdate{Path: "/tool", LayerID: toolFixtureLayer}
	if err := json.NewEncoder(conn).Encode(mountcontrol.DrainRequest{Op: "tool-mounts", ToolMount: update}); err != nil {
		t.Fatal(err)
	}
	var resp mountcontrol.DrainResponse
	if err := json.NewDecoder(conn).Decode(&resp); err != nil || resp.OK {
		t.Fatalf("unnegotiated update: %+v %v", resp, err)
	}
	if got, err := mountcontrol.RequestToolMounts(t.Context(), ctrl.SocketPath(), ctrl.mountPoint(), nil); err != nil || len(got.ToolMounts) != 0 {
		t.Fatalf("mapping changed: %v %v", got, err)
	}
}
