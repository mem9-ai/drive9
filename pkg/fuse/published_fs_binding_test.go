package fuse

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/inofs"
	"github.com/mem9-ai/drive9/pkg/mountstate"
)

func requireMountExitCode(t *testing.T, err error, want int) {
	t.Helper()
	var exitErr *MountExitError
	if !errors.As(err, &exitErr) {
		t.Fatalf("err = %v, want *MountExitError code %d", err, want)
	}
	if exitErr.ExitCode() != want {
		t.Fatalf("MountExitError code = %d, want %d (%v)", exitErr.ExitCode(), want, err)
	}
}

func TestV2StartupStatusGateClassification(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name     string
		code     int
		status   string
		raw      string
		wantV2   bool
		wantExit int
	}{
		{name: "active", code: http.StatusOK, status: "active", wantV2: true},
		{name: "published", code: http.StatusOK, status: "published", wantV2: true},
		{name: "read_only migration", code: http.StatusOK, status: "read_only", wantV2: true},
		{name: "publishing", code: http.StatusOK, status: "publishing", wantExit: ExitStartupTransient},
		{name: "pending", code: http.StatusOK, status: "pending", wantExit: ExitStartupTransient},
		{name: "provisioning", code: http.StatusOK, status: "provisioning", wantExit: ExitStartupTransient},
		{name: "restoring", code: http.StatusOK, status: "restoring", wantExit: ExitStartupTransient},
		{name: "unknown", code: http.StatusOK, status: "mystery", wantExit: ExitStartupTransient},
		{name: "empty status", code: http.StatusOK, status: "", wantExit: ExitStartupTransient},
		{name: "invalid json", code: http.StatusOK, raw: "{", wantExit: ExitStartupTransient},
		{name: "trailing json", code: http.StatusOK, raw: `{"status":"active"}{"x":1}`, wantExit: ExitStartupTransient},
		{name: "not found", code: http.StatusNotFound, wantExit: ExitStartupTransient},
		{name: "service unavailable", code: http.StatusServiceUnavailable, wantExit: ExitStartupTransient},
		{name: "too many requests", code: http.StatusTooManyRequests, wantExit: ExitStartupTransient},
		{name: "failed", code: http.StatusOK, status: "failed", wantExit: ExitStartupPermanent},
		{name: "suspended", code: http.StatusOK, status: "suspended", wantExit: ExitStartupPermanent},
		{name: "deleting", code: http.StatusOK, status: "deleting", wantExit: ExitStartupPermanent},
		{name: "deleted", code: http.StatusOK, status: "deleted", wantExit: ExitStartupPermanent},
		{name: "unauthorized", code: http.StatusUnauthorized, wantExit: ExitStartupPermanent},
		{name: "forbidden", code: http.StatusForbidden, wantExit: ExitStartupPermanent},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := newV2MockMetaServer(t)
			srv.setStatus(tc.code, tc.status, tc.raw)
			cl := client.New(srv.srv.URL, "test-key")
			caps, useV2, err := shouldUseV2MainRuntime(ctx, MountConfig{Server: srv.srv.URL}, cl, "/", "", "", mountstate.SwitchBinding{})
			if tc.wantV2 {
				if err != nil || !useV2 || caps == nil {
					t.Fatalf("selection = (%v, %v, %v), want v2 caps", caps, useV2, err)
				}
			} else {
				if useV2 || caps != nil {
					t.Fatalf("selection = (%v, %v), want legacy/failure", caps, useV2)
				}
				requireMountExitCode(t, err, tc.wantExit)
			}
			if got := srv.capProbes.Load(); got != 1 {
				t.Fatalf("capability probes = %d, want 1", got)
			}
			if got := srv.statusCalls.Load(); got != 1 {
				t.Fatalf("status calls = %d, want 1", got)
			}
			if tc.name == "active" {
				reqs := srv.requestsSnapshot()
				capIdx, statusIdx := -1, -1
				for i, path := range reqs {
					switch path {
					case "/v2/meta/capabilities":
						if capIdx < 0 {
							capIdx = i
						}
					case "/v1/status":
						if statusIdx < 0 {
							statusIdx = i
						}
					}
				}
				if capIdx < 0 || statusIdx < 0 || capIdx >= statusIdx {
					t.Fatalf("request order = %v, want capabilities before fresh status", reqs)
				}
			}
		})
	}

	t.Run("legacy runtime skips the status gate", func(t *testing.T) {
		srv := newV2MockMetaServer(t)
		srv.setStatus(http.StatusServiceUnavailable, "", "")
		cl := client.New(srv.srv.URL, "test-key")
		caps, useV2, err := shouldUseV2MainRuntime(ctx, MountConfig{Server: srv.srv.URL, Extensions: []string{"core"}}, cl, "/", "", "", mountstate.SwitchBinding{})
		if err != nil || useV2 || caps != nil {
			t.Fatalf("legacy selection = (%v, %v, %v)", caps, useV2, err)
		}
		if srv.capProbes.Load() != 0 || srv.statusCalls.Load() != 0 {
			t.Fatalf("legacy runtime probed v2/status: caps=%d status=%d", srv.capProbes.Load(), srv.statusCalls.Load())
		}
	})

	t.Run("status gate runs even with CLI read-only", func(t *testing.T) {
		srv := newV2MockMetaServer(t)
		srv.setStatus(http.StatusOK, "publishing", "")
		cl := client.New(srv.srv.URL, "test-key")
		_, useV2, err := shouldUseV2MainRuntime(ctx, MountConfig{Server: srv.srv.URL, ReadOnly: true}, cl, "/", "", "", mountstate.SwitchBinding{})
		if useV2 {
			t.Fatal("publishing status selected v2 runtime")
		}
		requireMountExitCode(t, err, ExitStartupTransient)
		if srv.statusCalls.Load() != 1 {
			t.Fatalf("status calls = %d, want 1", srv.statusCalls.Load())
		}
	})
}

func TestV2RuntimePublishedStatusLatchesAndPreservesWAL(t *testing.T) {
	ctx := context.Background()
	srv := newV2MockMetaServer(t)
	srv.setStatus(http.StatusOK, "published", "")
	cl := client.New(srv.srv.URL, "test-key")
	cfg := MountConfig{
		Server:                 srv.srv.URL,
		APIKey:                 "test-key",
		MountPoint:             t.TempDir(),
		CacheDir:               t.TempDir(),
		Exclusive:              true,
		WritePolicy:            "writeback",
		SyncMode:               "strict",
		WriteCacheFreeRatio:    -1,
		DiskReadCacheFreeRatio: -1,
		DefaultOwner:           &Owner{UID: 1000, GID: 1000},
	}
	mountHash, _, err := mountRuntimeCacheHashes(cfg, "/", mountstate.SwitchBinding{})
	if err != nil {
		t.Fatalf("cache hash: %v", err)
	}
	if mountHash != MountHash(cfg.Server, cfg.MountPoint, "/") {
		t.Fatal("fixture does not target the writeback WAL")
	}
	walDir := v2StagingDir(cfg.CacheDir, mountHash)
	if err := os.MkdirAll(walDir, 0o755); err != nil {
		t.Fatalf("mkdir WAL dir: %v", err)
	}
	walPath := filepath.Join(walDir, "00000000000000000001-00000001.wal")
	walContent := []byte("D9WBWAL\x00preserve-me")
	if err := os.WriteFile(walPath, walContent, 0o600); err != nil {
		t.Fatalf("write WAL: %v", err)
	}

	rt, err := buildViewRuntime(cfg, cl, "/", "published-status-actor", mountstate.SwitchBinding{}, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("buildViewRuntime: %v", err)
	}
	t.Cleanup(func() { _ = rt.stop(context.Background()) })
	v2, ok := rt.runtimeFS().(*v2RuntimeFS)
	if !ok {
		t.Fatalf("runtime = %T, want *v2RuntimeFS", rt.runtimeFS())
	}
	if v2.wb != nil {
		t.Fatal("published startup constructed writeback")
	}
	if v2.readOnly == nil || !v2.readOnly.Initial() || !v2.readOnly.Latched() || !v2.readOnly.Active() {
		t.Fatalf("published read-only state initial=%v latched=%v active=%v",
			v2.readOnly.Initial(), v2.readOnly.Latched(), v2.readOnly.Active())
	}
	if v2.publishedFS == nil {
		t.Fatal("v2 runtime did not construct the published router")
	}
	if got := srv.statusCalls.Load(); got != 1 {
		t.Fatalf("status calls = %d, want 1", got)
	}
	gotWAL, err := os.ReadFile(walPath)
	if err != nil || !bytes.Equal(gotWAL, walContent) {
		t.Fatalf("old WAL changed or removed: data=%q err=%v", gotWAL, err)
	}

	mountCfg := cfg
	mountCfg.ReadOnly = v2.readOnly.Initial()
	opts := newGoFuseMountOptionsFor("linux", mountCfg)
	if !slices.Contains(opts.Options, "ro") || opts.EnableWriteback {
		t.Fatalf("published mount options = ro:%v writeback:%v", slices.Contains(opts.Options, "ro"), opts.EnableWriteback)
	}
	ready := readyMessage(cfg.MountPoint, cfg.Server, "published-status-actor", v2.readOnly.Initial(), "writeback", "cache", "shadow", true)
	if !strings.Contains(ready, "readonly: true") {
		t.Fatalf("ready message = %q, want readonly: true", ready)
	}

	v2.Init2(ctx)
	if err := v2.StartErr(); err != nil {
		t.Fatalf("Init2: %v", err)
	}
	var out gofuse.EntryOut
	if st := v2.Mkdir(nil, &gofuse.MkdirIn{InHeader: gofuse.InHeader{NodeId: gofuse.FUSE_ROOT_ID}, Mode: 0o755}, "denied", &out); st != gofuse.EROFS {
		t.Fatalf("Mkdir on published startup = %v, want EROFS", st)
	}
}

func TestV2RuntimeReadOnlyMigrationLatchesOnMainReadOnly(t *testing.T) {
	ctx := context.Background()
	srv := newV2MockMetaServer(t)
	srv.setStatus(http.StatusOK, "read_only", "")
	cl := client.New(srv.srv.URL, "test-key")
	cfg := MountConfig{
		Server:                 srv.srv.URL,
		APIKey:                 "test-key",
		MountPoint:             t.TempDir(),
		CacheDir:               t.TempDir(),
		Exclusive:              true,
		WritePolicy:            "write-sync",
		SyncMode:               "strict",
		WriteCacheFreeRatio:    -1,
		DiskReadCacheFreeRatio: -1,
		DefaultOwner:           &Owner{UID: 1000, GID: 1000},
	}
	rt, err := buildViewRuntime(cfg, cl, "/", "read-only-migration-actor", mountstate.SwitchBinding{}, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("buildViewRuntime: %v", err)
	}
	t.Cleanup(func() { _ = rt.stop(context.Background()) })
	v2, ok := rt.runtimeFS().(*v2RuntimeFS)
	if !ok {
		t.Fatalf("runtime = %T, want *v2RuntimeFS", rt.runtimeFS())
	}
	if v2.wb == nil {
		t.Fatal("read_only migration startup omitted writeback")
	}
	if v2.readOnly.Active() || v2.readOnly.Latched() {
		t.Fatalf("read_only migration latched at startup: active=%v latched=%v", v2.readOnly.Active(), v2.readOnly.Latched())
	}
	v2.Init2(ctx)
	if err := v2.StartErr(); err != nil {
		t.Fatalf("Init2: %v", err)
	}

	srv.readOnlyMutations.Store(true)
	caller := gofuse.Caller{Owner: gofuse.Owner{Uid: 1000, Gid: 1000}, Pid: 42}
	var cout gofuse.CreateOut
	st := v2.Create(nil, &gofuse.CreateIn{
		InHeader: gofuse.InHeader{NodeId: gofuse.FUSE_ROOT_ID, Caller: caller},
		Mode:     0o644,
		Flags:    uint32(syscall.O_RDWR | syscall.O_CREAT | syscall.O_EXCL),
	}, "migration.txt", &cout)
	if st != gofuse.EROFS {
		t.Fatalf("Create on read_only migration = %v, want EROFS", st)
	}
	if !v2.readOnly.Latched() || !v2.readOnly.Active() {
		t.Fatal("Main READ_ONLY did not latch the shared mount state")
	}
	afterFirst := srv.remoteMutations.Load()
	var mkdirOut gofuse.EntryOut
	if st := v2.Mkdir(nil, &gofuse.MkdirIn{
		InHeader: gofuse.InHeader{NodeId: gofuse.FUSE_ROOT_ID, Caller: caller},
		Mode:     0o755,
	}, "blocked", &mkdirOut); st != gofuse.EROFS {
		t.Fatalf("Mkdir after latch = %v, want EROFS", st)
	}
	if got := srv.remoteMutations.Load(); got != afterFirst {
		t.Fatalf("latched runtime sent another Main mutation: before=%d after=%d", afterFirst, got)
	}
}

func TestV2RuntimeReadOnlyMigrationLatchesOnWritebackFlush(t *testing.T) {
	ctx := context.Background()
	srv := newV2MockMetaServer(t)
	srv.setStatus(http.StatusOK, "read_only", "")
	cl := client.New(srv.srv.URL, "test-key")
	cfg := MountConfig{
		Server:                 srv.srv.URL,
		APIKey:                 "test-key",
		MountPoint:             t.TempDir(),
		CacheDir:               t.TempDir(),
		Exclusive:              true,
		WritePolicy:            "writeback",
		SyncMode:               "interactive",
		FlushDebounce:          time.Hour,
		WriteCacheFreeRatio:    -1,
		DiskReadCacheFreeRatio: -1,
		DefaultOwner:           &Owner{UID: 1000, GID: 1000},
	}
	rt, err := buildViewRuntime(cfg, cl, "/", "read-only-flush-actor", mountstate.SwitchBinding{}, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("buildViewRuntime: %v", err)
	}
	t.Cleanup(func() { _ = rt.stop(context.Background()) })
	v2, ok := rt.runtimeFS().(*v2RuntimeFS)
	if !ok || v2.wb == nil {
		t.Fatalf("runtime = %T, want v2 with writeback", rt.runtimeFS())
	}
	v2.Init2(ctx)
	if err := v2.StartErr(); err != nil {
		t.Fatalf("Init2: %v", err)
	}
	caller := gofuse.Caller{Owner: gofuse.Owner{Uid: 1000, Gid: 1000}, Pid: 43}
	var cout gofuse.CreateOut
	if st := v2.Create(nil, &gofuse.CreateIn{
		InHeader: gofuse.InHeader{NodeId: gofuse.FUSE_ROOT_ID, Caller: caller},
		Mode:     0o644,
		Flags:    uint32(syscall.O_RDWR | syscall.O_CREAT | syscall.O_EXCL),
	}, "flush.txt", &cout); st != gofuse.OK {
		t.Fatalf("Create writeback file = %v", st)
	}
	if n, st := v2.Write(nil, &gofuse.WriteIn{
		InHeader: gofuse.InHeader{NodeId: cout.NodeId, Caller: caller},
		Fh:       cout.Fh,
		Offset:   0,
	}, []byte("writeback-payload")); st != gofuse.OK || n != uint32(len("writeback-payload")) {
		t.Fatalf("Write writeback file = (%d, %v)", n, st)
	}
	srv.readOnlyMutations.Store(true)
	if err := v2.wb.Drain(ctx); err == nil {
		t.Fatal("writeback Drain succeeded after server became READ_ONLY")
	}
	if !v2.readOnly.Latched() || !v2.readOnly.Active() {
		t.Fatal("writeback READ_ONLY did not latch shared mount state")
	}
	afterDrain := srv.remoteMutations.Load()
	var out gofuse.EntryOut
	if st := v2.Mkdir(nil, &gofuse.MkdirIn{
		InHeader: gofuse.InHeader{NodeId: gofuse.FUSE_ROOT_ID, Caller: caller},
		Mode:     0o755,
	}, "blocked-after-flush", &out); st != gofuse.EROFS {
		t.Fatalf("Mkdir after writeback latch = %v, want EROFS", st)
	}
	if got := srv.remoteMutations.Load(); got != afterDrain {
		t.Fatalf("latched runtime forwarded another mutation: before=%d after=%d", afterDrain, got)
	}
}

func TestV2RuntimeSharedReadOnlyStateSurvivesRebuild(t *testing.T) {
	srv := newV2MockMetaServer(t)
	cl := client.New(srv.srv.URL, "test-key")
	// Match mountWithConfig: legacy extent settings share the warmed client.
	cl.Warm(t.Context())
	wantStatusCalls := srv.statusCalls.Load() + 1
	startup := newMountStartupState(false)
	cfg := MountConfig{
		Server:                 srv.srv.URL,
		APIKey:                 "test-key",
		MountPoint:             t.TempDir(),
		CacheDir:               t.TempDir(),
		Exclusive:              true,
		SyncMode:               "strict",
		WriteCacheFreeRatio:    -1,
		DiskReadCacheFreeRatio: -1,
		startup:                startup,
	}
	rt, err := buildViewRuntime(cfg, cl, "/", "shared-state-actor", mountstate.SwitchBinding{}, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("build initial runtime: %v", err)
	}
	t.Cleanup(func() { _ = rt.stop(context.Background()) })
	v2, ok := rt.runtimeFS().(*v2RuntimeFS)
	if !ok {
		t.Fatalf("runtime = %T, want *v2RuntimeFS", rt.runtimeFS())
	}
	if v2.readOnly.Active() {
		t.Fatal("initial runtime unexpectedly read-only")
	}
	if srv.statusCalls.Load() != wantStatusCalls || srv.capProbes.Load() != 1 {
		t.Fatalf("initial startup requests: caps=%d status=%d", srv.capProbes.Load(), srv.statusCalls.Load())
	}
	v2.readOnly.Latch()

	rt2, err := buildViewRuntime(cfg, cl, "/", "shared-state-actor", mountstate.SwitchBinding{}, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("build rebuilt runtime: %v", err)
	}
	t.Cleanup(func() { _ = rt2.stop(context.Background()) })
	v2b, ok := rt2.runtimeFS().(*v2RuntimeFS)
	if !ok {
		t.Fatalf("rebuild runtime = %T, want *v2RuntimeFS", rt2.runtimeFS())
	}
	if v2b.readOnly != v2.readOnly || !v2b.readOnly.Active() || v2b.wb != nil {
		t.Fatalf("rebuild read-only state mismatch: same=%v active=%v wb=%v", v2b.readOnly == v2.readOnly, v2b.readOnly.Active(), v2b.wb != nil)
	}
	if srv.statusCalls.Load() != wantStatusCalls || srv.capProbes.Load() != 1 {
		t.Fatalf("rebuild refetched startup state: caps=%d status=%d", srv.capProbes.Load(), srv.statusCalls.Load())
	}

	layerID := "layer_01j00000000000000000000001"
	legacy, err := buildViewRuntime(cfg, cl, "/", "shared-state-actor", mountstate.SwitchBinding{LayerID: layerID}, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("build layer runtime: %v", err)
	}
	t.Cleanup(func() { _ = legacy.stop(context.Background()) })
	if legacy.fs == nil || legacy.writeback != nil || !legacy.binding.ReadOnly {
		t.Fatalf("latched layer build: fs=%v writeback=%v binding_readonly=%v", legacy.fs != nil, legacy.writeback != nil, legacy.binding.ReadOnly)
	}
	if srv.statusCalls.Load() != wantStatusCalls {
		t.Fatalf("layer build refetched status: %d", srv.statusCalls.Load())
	}
}

func TestInodePublishedFSRuntimeRestoresUnprobedBindingAndD9(t *testing.T) {
	ctx := context.Background()
	srv := newV2MockMetaServer(t)
	cl := client.New(srv.srv.URL, "test-key")
	cfg := MountConfig{
		Server:                 srv.srv.URL,
		APIKey:                 "test-key",
		MountPoint:             t.TempDir(),
		CacheDir:               t.TempDir(),
		Exclusive:              true,
		SyncMode:               "strict",
		WriteCacheFreeRatio:    -1,
		DiskReadCacheFreeRatio: -1,
		publishedBinding:       &publishedBindingInput{Path: "/deps/go", FSID: "drive_a"},
	}
	rt, err := buildViewRuntime(cfg, cl, "/", "published-binding-actor", mountstate.SwitchBinding{}, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("buildViewRuntime with restored binding: %v", err)
	}
	t.Cleanup(func() { _ = rt.stop(context.Background()) })
	v2, ok := rt.runtimeFS().(*v2RuntimeFS)
	if !ok || v2.publishedFS == nil {
		t.Fatalf("runtime = %T publishedFS=%v", rt.runtimeFS(), ok && v2.publishedFS != nil)
	}
	path, fsid, bound := v2.publishedFS.ActiveBinding()
	if !bound || path != "/deps/go" || fsid != "drive_a" {
		t.Fatalf("restored binding = (%q, %q, %v)", path, fsid, bound)
	}
	if got := srv.capProbes.Load(); got != 1 {
		t.Fatalf("restore probed Published target at mount start: caps=%d", got)
	}
	v2.Init2(ctx)
	if err := v2.StartErr(); err != nil {
		t.Fatalf("Init2: %v", err)
	}
	if got := srv.capProbes.Load(); got != 1 {
		t.Fatalf("Main Start probed Published target: caps=%d", got)
	}

	rootGetAttrsBefore := srv.rootGetAttrCalls.Load()
	var rootAttr gofuse.AttrOut
	if st := v2.GetAttr(nil, &gofuse.GetAttrIn{InHeader: gofuse.InHeader{NodeId: gofuse.FUSE_ROOT_ID}}, &rootAttr); st != gofuse.OK {
		t.Fatalf("D9 root GetAttr = %v, want OK", st)
	}
	if rootAttr.Ino != gofuse.FUSE_ROOT_ID || rootAttr.Mode&syscall.S_IFMT != syscall.S_IFDIR || rootAttr.Mode&0o7777 != 0o755 || rootAttr.Nlink != 2 {
		t.Fatalf("D9 root attr = %+v, want 0755 dir/Nlink2", rootAttr.Attr)
	}
	var dot gofuse.EntryOut
	if st := v2.Lookup(nil, &gofuse.InHeader{NodeId: gofuse.FUSE_ROOT_ID}, ".", &dot); st != gofuse.OK {
		t.Fatalf("D9 root Lookup(.) = %v, want OK", st)
	}
	if dot.NodeId != gofuse.FUSE_ROOT_ID || dot.Mode != rootAttr.Mode || dot.Nlink != rootAttr.Nlink {
		t.Fatalf("D9 root Lookup(.) returned different identity or attrs: %+v", dot)
	}
	if got := srv.rootGetAttrCalls.Load(); got != rootGetAttrsBefore {
		t.Fatalf("D9 root operations issued %d Main root GETATTR calls", got-rootGetAttrsBefore)
	}

	var entry gofuse.EntryOut
	if st := v2.Lookup(nil, &gofuse.InHeader{NodeId: gofuse.FUSE_ROOT_ID}, "deps", &entry); st != gofuse.OK {
		t.Fatalf("Lookup synthetic binding ancestor = %v", st)
	}
	if !inofs.IsPublishedIno(entry.NodeId) || entry.Mode&0o7777 != 0o555 || entry.Nlink != 2 {
		t.Fatalf("synthetic ancestor entry = %+v, want Published 0555 dir", entry)
	}
	if got := srv.capProbes.Load(); got != 1 {
		t.Fatalf("synthetic ancestor lookup started Published target: caps=%d", got)
	}
}

func TestPublishedCredentialTrailingData(t *testing.T) {
	for _, code := range []int{429, 503, 200} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(code)
			_, _ = w.Write([]byte(`{"tokens":[]} {}`))
		}))
		result := checkPublishedCredential(t.Context(), MountConfig{Server: srv.URL, APIKey: "test-key"})
		srv.Close()
		if result.transient != (code != 200) || result.scope == publishedScopeOwner {
			t.Errorf("HTTP %d: %+v", code, result)
		}
	}
}

func TestV2MainDiskBudget(t *testing.T) {
	// Main keeps the full pre-binding split, including the minimum block allowance.
	for _, tc := range []struct{ total, blocks, inline int64 }{
		{0, 0, 0},
		{1 << 20, 768 << 10, 256 << 10},
		{4 << 20, 4 << 20, 0},
		{5 << 20, 4 << 20, 1 << 20},
		{16 << 20, 12 << 20, 4 << 20},
		{1 << 30, 768 << 20, 256 << 20},
	} {
		blocks, inline := splitV2DiskBudget(tc.total)
		if blocks != tc.blocks || inline != tc.inline {
			t.Errorf("total %d: Main budgets %d/%d, want %d/%d", tc.total, blocks, inline, tc.blocks, tc.inline)
		}
	}
}
