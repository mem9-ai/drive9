package fuse

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/internal/testbackend"
	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/dircache"
	"github.com/mem9-ai/drive9/pkg/mountstate"
)

func newDefaultWritebackChmodRuntime(
	t *testing.T,
	b *testbackend.Backend,
	hook func(w http.ResponseWriter, r *http.Request) bool,
) (*mountRuntime, *asyncNSTraffic) {
	t.Helper()
	counts := &asyncNSTraffic{}
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hook != nil && hook(w, r) {
			return
		}
		switch {
		case r.URL.Path == "/v1/events":
			http.Error(w, "SSE disabled in test", http.StatusForbidden)
			return
		case r.URL.Path == "/v1/status" && r.Method == http.MethodGet:
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status":           "ok",
				"max_upload_bytes": 1 << 30,
				"inline_threshold": 50000,
				"storage_capabilities": map[string]any{
					"extent_content_layout_v2": true,
					"batch_write_mode_v1":      true,
				},
			})
			return
		case r.Method == http.MethodHead:
			counts.heads.Add(1)
			counts.recordHeadPath(strings.TrimPrefix(r.URL.Path, "/v1/fs"))
		case r.Method == http.MethodGet && r.URL.Query().Has("list"):
			counts.lists.Add(1)
		case r.Method == http.MethodPut:
			counts.puts.Add(1)
			counts.recordPutPath(strings.TrimPrefix(r.URL.Path, "/v1/fs"))
		case r.Method == http.MethodPost && r.URL.Query().Has("mkdir"):
			counts.mkdirs.Add(1)
		case r.Method == http.MethodPost && r.URL.Query().Has("rename"):
			counts.renames.Add(1)
		case r.Method == http.MethodPost && r.URL.Query().Has("chmod"):
			counts.chmods.Add(1)
		case r.Method == http.MethodDelete:
			counts.deletes.Add(1)
		}
		b.ServeHTTP(w, r)
	}))
	t.Cleanup(ts.Close)

	cl := client.New(ts.URL, "")
	cfg := MountConfig{
		Server:                 ts.URL,
		MountPoint:             t.TempDir(),
		CacheDir:               t.TempDir(),
		Extensions:             []string{"core", "sse", "writeback", "xattr", "specials", "extent", "renameguard", "cache"},
		WritePolicy:            "writeback",
		SyncMode:               "strict",
		Exclusive:              false,
		ReadDirPrefetch:        true,
		WriteCacheFreeRatio:    -1,
		DiskReadCacheSize:      0,
		ExtentCacheSize:        0,
		WritebackLazyStaging:   true,
		UploadConcurrency:      2,
		DefaultOwner:           &Owner{UID: 1000, GID: 1000},
	}
	rt, err := buildViewRuntime(cfg, cl, "/", "test-actor", mountstate.SwitchBinding{}, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("buildViewRuntime: %v", err)
	}
	t.Cleanup(func() {
		_ = rt.stop(context.Background())
	})
	return rt, counts
}

func TestFuseDefaultWritebackAsyncChmodZeroHeadsAndSurvivesDirCacheExpiry(t *testing.T) {
	b := testbackend.NewBackend()
	b.SeedDir("/pkg", 0o755)
	b.SeedDir("/pkg/bin", 0o755)
	b.Seed("/pkg/bin/tool", []byte("#!/bin/sh\necho ok\n"))
	b.SetNodeMode("/pkg/bin/tool", 0o644)

	var (
		mu          sync.Mutex
		chmodPaths  []string
		chmodGate   = make(chan struct{})
		chmodOnce   sync.Once
		chmodHit    = make(chan struct{}, 4)
		gateBlocked atomic.Bool
	)
	gateBlocked.Store(true)
	unlockChmod := func() {
		gateBlocked.Store(false)
		chmodOnce.Do(func() { close(chmodGate) })
	}

	rt, counts := newDefaultWritebackChmodRuntime(t, b, func(w http.ResponseWriter, r *http.Request) bool {
		if r.Method == http.MethodHead {
			p := strings.TrimPrefix(r.URL.Path, "/v1/fs")
			if n, ok := b.Node(p); ok && n.IsDir {
				// Mirror production server: directories always report Nlink=2.
				w.Header().Set("X-Dat9-Nlink", "2")
			}
		}
		if r.Method == http.MethodPost && r.URL.Query().Has("chmod") {
			p := strings.TrimPrefix(r.URL.Path, "/v1/fs")
			mu.Lock()
			chmodPaths = append(chmodPaths, p)
			mu.Unlock()
			chmodHit <- struct{}{}
			if gateBlocked.Load() {
				<-chmodGate
			}
		}
		return false
	})
	// Register after runtime cleanup so LIFO releases the HTTP gate before rt.stop/ts.Close.
	t.Cleanup(unlockChmod)
	f := rt.fs
	caller := gofuse.Caller{Owner: gofuse.Owner{Uid: 1000, Gid: 1000}}

	// Warm kernel inodes for /pkg, /pkg/bin (with production Nlink=2), /pkg/bin/tool.
	var pkgOut, binOut, toolOut gofuse.EntryOut
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: 1, Caller: caller}, "pkg", &pkgOut); st != gofuse.OK {
		t.Fatalf("Lookup(/pkg) = %v", st)
	}
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: pkgOut.NodeId, Caller: caller}, "bin", &binOut); st != gofuse.OK {
		t.Fatalf("Lookup(/pkg/bin) = %v", st)
	}
	if binEntry, ok := f.inodes.GetEntry(binOut.NodeId); !ok || binEntry.Nlink != 2 {
		t.Fatalf("expected /pkg/bin inode to carry production Nlink=2, got ok=%v entry=%+v", ok, binEntry)
	}
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: binOut.NodeId, Caller: caller}, "tool", &toolOut); st != gofuse.OK {
		t.Fatalf("Lookup(/pkg/bin/tool) = %v", st)
	}

	// Expire DirCache completely (simulating a long tar/IDF install past the 30s TTL).
	f.Ctx.DirCache.InvalidateAll()
	counts.reset()

	// Chmod both file and directory while remote POST ?chmod is blocked behind chmodGate.
	var fileAttr, dirAttr gofuse.AttrOut
	if st := f.SetAttr(nil, &gofuse.SetAttrIn{
		SetAttrInCommon: gofuse.SetAttrInCommon{
			InHeader: gofuse.InHeader{NodeId: toolOut.NodeId, Caller: caller},
			Valid:    gofuse.FATTR_MODE,
			Mode:     0o755,
		},
	}, &fileAttr); st != gofuse.OK {
		t.Fatalf("SetAttr(file 0755) = %v", st)
	}
	if fileAttr.Mode&0o777 != 0o755 || fileAttr.Size != 18 {
		t.Fatalf("SetAttr(file) reply mode=%o size=%d, want 0755/18", fileAttr.Mode, fileAttr.Size)
	}

	if st := f.SetAttr(nil, &gofuse.SetAttrIn{
		SetAttrInCommon: gofuse.SetAttrInCommon{
			InHeader: gofuse.InHeader{NodeId: binOut.NodeId, Caller: caller},
			Valid:    gofuse.FATTR_MODE,
			Mode:     0o700,
		},
	}, &dirAttr); st != gofuse.OK {
		t.Fatalf("SetAttr(dir 0700) = %v", st)
	}
	if dirAttr.Mode&0o777 != 0o700 {
		t.Fatalf("SetAttr(dir) reply mode=%o, want 0700", dirAttr.Mode)
	}

	// Both chmods must reach the server asynchronously with 0 HEADs.
	for range 2 {
		select {
		case <-chmodHit:
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for async chmod requests")
		}
	}
	if got := counts.heads.Load(); got != 0 {
		t.Errorf("HEAD calls during async chmod after DirCache expiry = %d, want 0 (headPaths=%v)", got, counts.snapshotHeadPaths())
	}

	// Verify immediate GetAttr visibility while remote POST ?chmod is still blocked.
	// /pkg/bin/tool was seeded remotely (not written by this mount), so after
	// DirCache expiry GetAttr properly revalidates Size/Rev (1 HEAD) while
	// Writeback overlays the pending chmod mode 0755. /pkg/bin is served from
	// localDirAttrs (0 HEADs).
	var gaFile, gaDir gofuse.AttrOut
	if st := f.GetAttr(nil, &gofuse.GetAttrIn{InHeader: gofuse.InHeader{NodeId: toolOut.NodeId, Caller: caller}}, &gaFile); st != gofuse.OK {
		t.Fatalf("GetAttr(file) = %v", st)
	}
	if gaFile.Mode&0o777 != 0o755 || gaFile.Size != 18 {
		t.Errorf("GetAttr(file) mode=%o size=%d, want 0755/18", gaFile.Mode, gaFile.Size)
	}
	counts.reset()
	if st := f.GetAttr(nil, &gofuse.GetAttrIn{InHeader: gofuse.InHeader{NodeId: binOut.NodeId, Caller: caller}}, &gaDir); st != gofuse.OK {
		t.Fatalf("GetAttr(dir) = %v", st)
	}
	if gaDir.Mode&0o777 != 0o700 {
		t.Errorf("GetAttr(dir) mode=%o, want 0700", gaDir.Mode)
	}

	// Release gate and drain; confirm remote modes, trailing slash for dir, and 0 HEADs during dir GetAttr + drain.
	unlockChmod()
	if resp := f.Drain(context.Background()); !resp.OK {
		t.Fatalf("f.Drain: %+v", resp)
	}
	if got := counts.heads.Load(); got != 0 {
		t.Errorf("HEAD calls during dir GetAttr + drain = %d, want 0 (headPaths=%v)", got, counts.snapshotHeadPaths())
	}
	if got := counts.chmods.Load(); got != 2 {
		t.Errorf("total POST ?chmod calls = %d, want 2", got)
	}
	if n, ok := b.Node("/pkg/bin/tool"); !ok || n.Mode&0o777 != 0o755 {
		t.Errorf("remote /pkg/bin/tool mode=%o (ok=%v), want 0755", n.Mode, ok)
	}
	if n, ok := b.Node("/pkg/bin"); !ok || n.Mode&0o777 != 0o700 {
		t.Errorf("remote /pkg/bin mode=%o (ok=%v), want 0700", n.Mode, ok)
	}
	mu.Lock()
	sawDirSlash := false
	for _, p := range chmodPaths {
		if p == "/pkg/bin/" {
			sawDirSlash = true
		}
	}
	mu.Unlock()
	if !sawDirSlash {
		t.Errorf("expected directory chmod on '/pkg/bin/', got %v", chmodPaths)
	}
}

func TestFuseExclusiveWritebackAsyncMkdirAndChmodCoalesce(t *testing.T) {
	b := testbackend.NewBackend()
	mkdirHit := make(chan struct{})
	mkdirGate := make(chan struct{})
	var (
		mkdirOnce     sync.Once
		mkdirGateOnce sync.Once
		mu            sync.Mutex
		chmodPaths    []string
	)
	unlockMkdir := func() { mkdirGateOnce.Do(func() { close(mkdirGate) }) }
	rt, counts := newExclusiveAsyncNSTestRuntime(t, b, 0, 50*time.Millisecond, func(w http.ResponseWriter, r *http.Request) bool {
		p := strings.TrimPrefix(r.URL.Path, "/v1/fs")
		if r.Method == http.MethodPost && r.URL.Query().Has("mkdir") && p == "/tree" {
			mkdirOnce.Do(func() { close(mkdirHit) })
			<-mkdirGate
		}
		if r.Method == http.MethodPost && r.URL.Query().Has("chmod") {
			mu.Lock()
			chmodPaths = append(chmodPaths, p)
			mu.Unlock()
		}
		return false
	})
	// Register after runtime cleanup so LIFO releases mkdirGate before rt.stop/ts.Close.
	t.Cleanup(unlockMkdir)
	f := rt.fs
	caller := gofuse.Caller{Owner: gofuse.Owner{Uid: 1000, Gid: 1000}}

	var preLookup gofuse.EntryOut
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: 1, Caller: caller}, "tree", &preLookup); st != gofuse.ENOENT {
		t.Fatalf("Lookup(/tree) = %v, want ENOENT", st)
	}
	counts.reset()

	var treeOut, subOut gofuse.EntryOut
	if st := f.Mkdir(nil, &gofuse.MkdirIn{
		InHeader: gofuse.InHeader{NodeId: 1, Caller: caller},
		Mode:     0o755,
	}, "tree", &treeOut); st != gofuse.OK {
		t.Fatalf("Mkdir(/tree) = %v", st)
	}
	select {
	case <-mkdirHit:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for /tree mkdir to reach server")
	}

	// /tree/sub stays queued behind /tree; chmod 0700 folds directly into the queued Mkdir.
	if st := f.Mkdir(nil, &gofuse.MkdirIn{
		InHeader: gofuse.InHeader{NodeId: treeOut.NodeId, Caller: caller},
		Mode:     0o755,
	}, "sub", &subOut); st != gofuse.OK {
		t.Fatalf("Mkdir(/tree/sub) = %v", st)
	}
	var attrOut gofuse.AttrOut
	if st := f.SetAttr(nil, &gofuse.SetAttrIn{
		SetAttrInCommon: gofuse.SetAttrInCommon{
			InHeader: gofuse.InHeader{NodeId: subOut.NodeId, Caller: caller},
			Valid:    gofuse.FATTR_MODE,
			Mode:     0o700,
		},
	}, &attrOut); st != gofuse.OK {
		t.Fatalf("SetAttr(/tree/sub 0700) = %v", st)
	}
	if attrOut.Mode&0o777 != 0o700 {
		t.Fatalf("SetAttr reply mode = %o, want 0700", attrOut.Mode)
	}

	unlockMkdir()
	if resp := f.Drain(context.Background()); !resp.OK {
		t.Fatalf("drain 1: %+v", resp)
	}
	if got := counts.chmods.Load(); got != 0 {
		t.Errorf("chmod calls after coalescing into queued mkdir = %d, want 0", got)
	}
	if got := counts.heads.Load(); got != 0 {
		t.Errorf("HEAD calls after mkdir+coalesced chmod = %d, want 0", got)
	}
	if n, ok := b.Node("/tree/sub"); !ok || n.Mode&0o777 != 0o700 {
		t.Errorf("remote /tree/sub mode=%o (ok=%v), want 0700", n.Mode, ok)
	}

	// Post-drain chmod on the landed directory executes async with 0 HEADs and trailing slash.
	counts.reset()
	if st := f.SetAttr(nil, &gofuse.SetAttrIn{
		SetAttrInCommon: gofuse.SetAttrInCommon{
			InHeader: gofuse.InHeader{NodeId: subOut.NodeId, Caller: caller},
			Valid:    gofuse.FATTR_MODE,
			Mode:     0o750,
		},
	}, &attrOut); st != gofuse.OK {
		t.Fatalf("SetAttr(/tree/sub 0750) = %v", st)
	}
	if resp := f.Drain(context.Background()); !resp.OK {
		t.Fatalf("drain 2: %+v", resp)
	}
	if got := counts.heads.Load(); got != 0 {
		t.Errorf("HEAD calls for post-drain dir chmod = %d, want 0", got)
	}
	if got := counts.chmods.Load(); got != 1 {
		t.Errorf("POST ?chmod calls for post-drain dir chmod = %d, want 1", got)
	}
	if n, ok := b.Node("/tree/sub"); !ok || n.Mode&0o777 != 0o750 {
		t.Errorf("remote /tree/sub mode=%o (ok=%v), want 0750", n.Mode, ok)
	}
	mu.Lock()
	gotPaths := append([]string(nil), chmodPaths...)
	mu.Unlock()
	if len(gotPaths) != 1 || gotPaths[0] != "/tree/sub/" {
		t.Errorf("post-drain dir chmod paths = %v, want [/tree/sub/]", gotPaths)
	}
}

func TestFusePublishedResourceInodeSkipsKnownAttrShortcut(t *testing.T) {
	if got := chmodKnownAttr(t, "opaque-1", fixtureFSID); got != nil {
		t.Fatalf("published inode supplied KnownAttr: %+v", got)
	}
	const ordinaryID = "published_layer_1_bin"
	if got := chmodKnownAttr(t, ordinaryID, ""); got == nil || got.ResourceID != ordinaryID {
		t.Fatalf("ordinary inode with a legacy prefix lost KnownAttr: %+v", got)
	}
}

func chmodKnownAttr(t *testing.T, resourceID, fsID string) *fs.Attr {
	t.Helper()
	var seenKnownAttr *fs.Attr
	var dispatched bool
	f, err := New(Options{
		Extensions: []fs.Handler{fs.HandlerFunc(func(ctx context.Context, op *fs.Op, next fs.Next) (fs.Result, error) {
			switch op.Kind {
			case fs.OpLookup:
				return fs.Result{Attr: &fs.Attr{
					Kind:          fs.KindFile,
					Mode:          0o644,
					Size:          4,
					Rev:           1,
					Nlink:         1,
					ResourceID:    resourceID,
					PublishedFSID: fsID,
				}}, nil
			case fs.OpSetAttr:
				dispatched = true
				seenKnownAttr = op.KnownAttr
				return fs.Result{Attr: &fs.Attr{Kind: fs.KindFile, Mode: op.Mode, Size: 4}}, nil
			default:
				return fs.Result{}, fs.ErrUnsupported
			}
		})},
		Uid: 1000, Gid: 1000,
	})
	if err != nil {
		t.Fatalf("fuse.New: %v", err)
	}
	caller := gofuse.Caller{Owner: gofuse.Owner{Uid: 1000, Gid: 1000}}
	var entryOut gofuse.EntryOut
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: 1, Caller: caller}, "bin", &entryOut); st != gofuse.OK {
		t.Fatalf("Lookup = %v", st)
	}

	var out gofuse.AttrOut
	if st := f.SetAttr(nil, &gofuse.SetAttrIn{
		SetAttrInCommon: gofuse.SetAttrInCommon{
			InHeader: gofuse.InHeader{NodeId: entryOut.NodeId, Caller: caller},
			Valid:    gofuse.FATTR_MODE,
			Mode:     0o755,
		},
	}, &out); st != gofuse.OK {
		t.Fatalf("SetAttr = %v", st)
	}
	if !dispatched {
		t.Fatal("SetAttr did not reach the handler")
	}
	return seenKnownAttr
}

func TestFuseAsyncChmodForbiddenRevertsOptimisticLocalMode(t *testing.T) {
	b := testbackend.NewBackend()
	b.Seed("/a.txt", []byte("hello"))
	b.SetNodeMode("/a.txt", 0o644)
	b.Seed("/b.txt", []byte("world"))
	b.SetNodeMode("/b.txt", 0o644)
	b.SeedDir("/grpdir", 0o770)

	rt, counts := newDefaultWritebackChmodRuntime(t, b, func(w http.ResponseWriter, r *http.Request) bool {
		if r.Method == http.MethodHead {
			p := strings.TrimPrefix(r.URL.Path, "/v1/fs")
			if n, ok := b.Node(p); ok && n.IsDir {
				w.Header().Set("X-Dat9-Nlink", "2")
			}
		}
		if r.Method == http.MethodPost && r.URL.Query().Has("chmod") {
			http.Error(w, `{"error":"chmod is owner-only"}`, http.StatusForbidden)
			return true
		}
		return false
	})
	f := rt.fs
	caller := gofuse.Caller{Owner: gofuse.Owner{Uid: 1000, Gid: 1000}}

	var aOut, bOut, dOut gofuse.EntryOut
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: 1, Caller: caller}, "a.txt", &aOut); st != gofuse.OK {
		t.Fatalf("Lookup(/a.txt) = %v", st)
	}
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: 1, Caller: caller}, "b.txt", &bOut); st != gofuse.OK {
		t.Fatalf("Lookup(/b.txt) = %v", st)
	}
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: 1, Caller: caller}, "grpdir", &dOut); st != gofuse.OK {
		t.Fatalf("Lookup(/grpdir) = %v", st)
	}

	// Queue both a file chmod and a non-0755 directory chmod (0770 -> 0700)
	// before either 403 arrives; Drain must not return until 403 revert
	// callbacks have finished updating chmodForbidden and local inode/cache state.
	var attrOut gofuse.AttrOut
	if st := f.SetAttr(nil, &gofuse.SetAttrIn{
		SetAttrInCommon: gofuse.SetAttrInCommon{
			InHeader: gofuse.InHeader{NodeId: dOut.NodeId, Caller: caller},
			Valid:    gofuse.FATTR_MODE,
			Mode:     0o700,
		},
	}, &attrOut); st != gofuse.OK {
		t.Fatalf("SetAttr(/grpdir) = %v", st)
	}
	if resp := f.Drain(context.Background()); !resp.OK {
		t.Fatalf("Drain after 403 dir chmod should succeed, got %+v", resp)
	}

	// Directory mode must be restored to its pre-chmod 0770 (not 0755 default
	// and not rejected 0700) without issuing a remote directory HEAD, and
	// Access(W_OK) for a non-owner group member must succeed.
	counts.reset()
	var dGA gofuse.AttrOut
	if st := f.GetAttr(nil, &gofuse.GetAttrIn{InHeader: gofuse.InHeader{NodeId: dOut.NodeId, Caller: caller}}, &dGA); st != gofuse.OK {
		t.Fatalf("GetAttr(/grpdir) after 403 revert = %v", st)
	}
	if dGA.Mode&0o777 != 0o770 {
		t.Fatalf("GetAttr(/grpdir) mode after 403 = %o, want restored 0770", dGA.Mode&0o777)
	}
	if got := counts.heads.Load(); got != 0 {
		t.Errorf("GetAttr(/grpdir) after 403 revert issued %d HEADs, want 0", got)
	}
	groupMember := gofuse.Caller{Owner: gofuse.Owner{Uid: 2000, Gid: 1000}}
	if st := f.Access(nil, &gofuse.AccessIn{
		InHeader: gofuse.InHeader{NodeId: dOut.NodeId, Caller: groupMember},
		Mask:     2, // W_OK
	}); st != gofuse.OK {
		t.Fatalf("Access(W_OK) on restored 0770 /grpdir for group member = %v, want OK", st)
	}

	// Immediately after Drain, chmodForbidden is already visible, so the next
	// chmod falls back synchronously and fails without mutating local mode.
	if st := f.SetAttr(nil, &gofuse.SetAttrIn{
		SetAttrInCommon: gofuse.SetAttrInCommon{
			InHeader: gofuse.InHeader{NodeId: bOut.NodeId, Caller: caller},
			Valid:    gofuse.FATTR_MODE,
			Mode:     0o755,
		},
	}, &attrOut); st == gofuse.OK {
		t.Fatalf("SetAttr(/b.txt) immediately after Drain succeeded, want synchronous denial")
	}
	var bGA gofuse.AttrOut
	if st := f.GetAttr(nil, &gofuse.GetAttrIn{InHeader: gofuse.InHeader{NodeId: bOut.NodeId, Caller: caller}}, &bGA); st != gofuse.OK {
		t.Fatalf("GetAttr(/b.txt) = %v", st)
	}
	if bGA.Mode&0o777 != 0o644 {
		t.Fatalf("GetAttr(/b.txt) mode after sync 403 = %o, want 0644", bGA.Mode&0o777)
	}

	// Also verify file 403 revert on a fresh runtime where the first 403 is on a file.
	rt2, _ := newDefaultWritebackChmodRuntime(t, b, func(w http.ResponseWriter, r *http.Request) bool {
		if r.Method == http.MethodPost && r.URL.Query().Has("chmod") {
			http.Error(w, `{"error":"chmod is owner-only"}`, http.StatusForbidden)
			return true
		}
		return false
	})
	f2 := rt2.fs
	var aOut2 gofuse.EntryOut
	if st := f2.Lookup(nil, &gofuse.InHeader{NodeId: 1, Caller: caller}, "a.txt", &aOut2); st != gofuse.OK {
		t.Fatalf("Lookup(/a.txt) on rt2 = %v", st)
	}
	if st := f2.SetAttr(nil, &gofuse.SetAttrIn{
		SetAttrInCommon: gofuse.SetAttrInCommon{
			InHeader: gofuse.InHeader{NodeId: aOut2.NodeId, Caller: caller},
			Valid:    gofuse.FATTR_MODE,
			Mode:     0o755,
		},
	}, &attrOut); st != gofuse.OK {
		t.Fatalf("first SetAttr(/a.txt) on rt2 = %v", st)
	}
	if resp := f2.Drain(context.Background()); !resp.OK {
		t.Fatalf("Drain on rt2 after 403 file chmod should succeed, got %+v", resp)
	}
	var gaOut gofuse.AttrOut
	if st := f2.GetAttr(nil, &gofuse.GetAttrIn{InHeader: gofuse.InHeader{NodeId: aOut2.NodeId, Caller: caller}}, &gaOut); st != gofuse.OK {
		t.Fatalf("GetAttr(/a.txt) after 403 revert = %v", st)
	}
	if gaOut.Mode&0o777 != 0o644 {
		t.Fatalf("GetAttr(/a.txt) mode after 403 = %o, want reverted remote mode 0644", gaOut.Mode&0o777)
	}
}

func TestFuseAsyncChmodPerInodeRollbackTerminal500AndListingRevalidation(t *testing.T) {
	b := testbackend.NewBackend()
	b.SeedDir("/left", 0o755)
	b.Seed("/left/a.txt", []byte("a"))
	b.SetNodeMode("/left/a.txt", 0o644)
	b.SeedDir("/right", 0o755)
	b.Seed("/right/b.txt", []byte("b"))
	b.SetNodeMode("/right/b.txt", 0o644)
	b.SeedDir("/errdir", 0o770)
	b.SeedDir("/listed", 0o755)
	b.Seed("/listed/f.txt", []byte("old"))
	b.SetNodeMode("/listed/f.txt", 0o644)

	rt, _ := newDefaultWritebackChmodRuntime(t, b, func(w http.ResponseWriter, r *http.Request) bool {
		if r.Method == http.MethodPost && r.URL.Query().Has("chmod") {
			p := strings.TrimPrefix(r.URL.Path, "/v1/fs")
			if p == "/errdir/" || p == "/errdir" {
				http.Error(w, "server error", http.StatusInternalServerError)
				return true
			}
		}
		return false
	})
	f := rt.fs
	caller := gofuse.Caller{Owner: gofuse.Owner{Uid: 1000, Gid: 1000}}

	// 1. Per-inode rollback isolation: reverting /left/a.txt must NOT suppress
	//    SetAttr's mode update or attrTTL on unrelated /right/b.txt.
	var leftOut, rightOut, aOut, bOut gofuse.EntryOut
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: 1, Caller: caller}, "left", &leftOut); st != gofuse.OK {
		t.Fatalf("Lookup(/left) = %v", st)
	}
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: leftOut.NodeId, Caller: caller}, "a.txt", &aOut); st != gofuse.OK {
		t.Fatalf("Lookup(/left/a.txt) = %v", st)
	}
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: 1, Caller: caller}, "right", &rightOut); st != gofuse.OK {
		t.Fatalf("Lookup(/right) = %v", st)
	}
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: rightOut.NodeId, Caller: caller}, "b.txt", &bOut); st != gofuse.OK {
		t.Fatalf("Lookup(/right/b.txt) = %v", st)
	}
	// Trigger a ClearMode rollback event on /left/a.txt while checking ModeRevertGen on /right/b.txt.
	bPreGen := f.inodes.ModeRevertGen(bOut.NodeId)
	aPreGen := f.inodes.ModeRevertGen(aOut.NodeId)
	f.events.Emit(fs.Event{
		Kind:           fs.EventInvalidated,
		Path:           "/left/a.txt",
		ClearMode:      true,
		RestoreMode:    0o644,
		HasRestoreMode: true,
	})
	if f.inodes.ModeRevertGen(aOut.NodeId) == aPreGen {
		t.Fatal("ModeRevertGen did not advance on /left/a.txt rollback")
	}
	if f.inodes.ModeRevertGen(bOut.NodeId) != bPreGen {
		t.Fatal("ModeRevertGen on unrelated /right/b.txt advanced during /left/a.txt rollback")
	}
	var rightAttr gofuse.AttrOut
	if st := f.SetAttr(nil, &gofuse.SetAttrIn{
		SetAttrInCommon: gofuse.SetAttrInCommon{
			InHeader: gofuse.InHeader{NodeId: bOut.NodeId, Caller: caller},
			Valid:    gofuse.FATTR_MODE,
			Mode:     0o755,
		},
	}, &rightAttr); st != gofuse.OK {
		t.Fatalf("SetAttr(/right/b.txt) = %v", st)
	}
	if rightAttr.AttrValid == 0 && rightAttr.AttrValidNsec == 0 {
		t.Fatal("SetAttr(/right/b.txt) returned zero attr timeout")
	}
	if e, ok := f.inodes.GetEntry(bOut.NodeId); !ok || e.Mode&0o777 != 0o755 {
		t.Fatalf("/right/b.txt inode mode = %o (ok=%v), want 0755", e.Mode&0o777, ok)
	}

	// 2. Listing-derived file chmodded via FUSE must NOT promote LocalMutation
	//    or hide a remote content update from GetAttr.
	var listedDirOut, listedFileOut gofuse.EntryOut
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: 1, Caller: caller}, "listed", &listedDirOut); st != gofuse.OK {
		t.Fatalf("Lookup(/listed) = %v", st)
	}
	// Populate DirCache via OpenDir + ReadDir (listing-derived row, LocalMutation=false).
	var odOut gofuse.OpenOut
	if st := f.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: listedDirOut.NodeId, Caller: caller}}, &odOut); st != gofuse.OK {
		t.Fatalf("OpenDir(/listed) = %v", st)
	}
	dl := gofuse.NewDirEntryList(make([]byte, 4096), 0)
	if st := f.ReadDir(nil, &gofuse.ReadIn{InHeader: gofuse.InHeader{NodeId: listedDirOut.NodeId, Caller: caller}, Fh: odOut.Fh, Size: 4096}, dl); st != gofuse.OK {
		t.Fatalf("ReadDir(/listed) = %v", st)
	}
	f.ReleaseDir(&gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: listedDirOut.NodeId, Caller: caller}, Fh: odOut.Fh})
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: listedDirOut.NodeId, Caller: caller}, "f.txt", &listedFileOut); st != gofuse.OK {
		t.Fatalf("Lookup(/listed/f.txt) = %v", st)
	}
	// Another client writes longer content remotely.
	b.Seed("/listed/f.txt", []byte("longer-content"))
	b.SetNodeMode("/listed/f.txt", 0o644)

	var listedAttr gofuse.AttrOut
	if st := f.SetAttr(nil, &gofuse.SetAttrIn{
		SetAttrInCommon: gofuse.SetAttrInCommon{
			InHeader: gofuse.InHeader{NodeId: listedFileOut.NodeId, Caller: caller},
			Valid:    gofuse.FATTR_MODE,
			Mode:     0o755,
		},
	}, &listedAttr); st != gofuse.OK {
		t.Fatalf("SetAttr(/listed/f.txt) = %v", st)
	}
	if dc, ok := f.Ctx.DirCache.(*dircache.DirCache); ok {
		if item, kind := dc.LookupNamespace("/listed", "f.txt"); kind != fs.LookupPositive || item.LocalMutation || item.Mode&0o777 != 0o755 {
			t.Fatalf("DirCache(/listed/f.txt) after FUSE SetAttr = (%+v, %v), want LocalMutation=false mode=0755", item, kind)
		}
	}
	var listedGA gofuse.AttrOut
	if st := f.GetAttr(nil, &gofuse.GetAttrIn{InHeader: gofuse.InHeader{NodeId: listedFileOut.NodeId, Caller: caller}}, &listedGA); st != gofuse.OK {
		t.Fatalf("GetAttr(/listed/f.txt) = %v", st)
	}
	if listedGA.Size != 14 || listedGA.Mode&0o777 != 0o755 {
		t.Fatalf("GetAttr(/listed/f.txt) = size=%d mode=%o, want size=14 mode=0755", listedGA.Size, listedGA.Mode&0o777)
	}

	// 3. Terminal 500 directory chmod reverts local inode mode under localDirAttrs
	//    while still surfacing the error on Drain.
	var errDirOut gofuse.EntryOut
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: 1, Caller: caller}, "errdir", &errDirOut); st != gofuse.OK {
		t.Fatalf("Lookup(/errdir) = %v", st)
	}
	var errDirAttr gofuse.AttrOut
	if st := f.SetAttr(nil, &gofuse.SetAttrIn{
		SetAttrInCommon: gofuse.SetAttrInCommon{
			InHeader: gofuse.InHeader{NodeId: errDirOut.NodeId, Caller: caller},
			Valid:    gofuse.FATTR_MODE,
			Mode:     0o700,
		},
	}, &errDirAttr); st != gofuse.OK {
		t.Fatalf("SetAttr(/errdir) = %v", st)
	}
	if resp := f.Drain(context.Background()); resp.OK {
		t.Fatal("Drain succeeded after terminal 500 dir chmod, want error")
	}
	var errDirGA gofuse.AttrOut
	if st := f.GetAttr(nil, &gofuse.GetAttrIn{InHeader: gofuse.InHeader{NodeId: errDirOut.NodeId, Caller: caller}}, &errDirGA); st != gofuse.OK {
		t.Fatalf("GetAttr(/errdir) after 500 revert = %v", st)
	}
	if errDirGA.Mode&0o777 != 0o770 {
		t.Fatalf("GetAttr(/errdir) mode after terminal 500 = %o, want reverted 0770", errDirGA.Mode&0o777)
	}
}

func TestFuseAsyncChmodVanishedDir404DetachesAndGetAttrRespectsRollback(t *testing.T) {
	b := testbackend.NewBackend()
	b.SeedDir("/vanished", 0o755)
	b.Seed("/race.txt", []byte("race-bytes"))
	b.SetNodeMode("/race.txt", 0o644)

	var (
		vanishedRemote atomic.Bool
		headHookActive atomic.Bool
		headHit        = make(chan struct{}, 2)
		headGate       = make(chan struct{})
		headOnce       sync.Once
	)
	unlockHead := func() { headOnce.Do(func() { close(headGate) }) }

	rt, _ := newDefaultWritebackChmodRuntime(t, b, func(w http.ResponseWriter, r *http.Request) bool {
		p := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v1/fs"), "/")
		if p == "/vanished" && vanishedRemote.Load() {
			http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
			return true
		}
		if r.Method == http.MethodHead && p == "/race.txt" && headHookActive.Load() {
			headHookActive.Store(false)
			headHit <- struct{}{}
			<-headGate
		}
		return false
	})
	t.Cleanup(unlockHead)
	f := rt.fs
	caller := gofuse.Caller{Owner: gofuse.Owner{Uid: 1000, Gid: 1000}}

	// 1. Vanished directory: 404-dropped async chmod detaches the directory
	//    binding so localDirAttrs no longer serves it as existing.
	var dirOut gofuse.EntryOut
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: 1, Caller: caller}, "vanished", &dirOut); st != gofuse.OK {
		t.Fatalf("Lookup(/vanished) = %v", st)
	}
	// Simulate another client deleting /vanished on the server.
	vanishedRemote.Store(true)

	var attrOut gofuse.AttrOut
	if st := f.SetAttr(nil, &gofuse.SetAttrIn{
		SetAttrInCommon: gofuse.SetAttrInCommon{
			InHeader: gofuse.InHeader{NodeId: dirOut.NodeId, Caller: caller},
			Valid:    gofuse.FATTR_MODE,
			Mode:     0o700,
		},
	}, &attrOut); st != gofuse.OK {
		t.Fatalf("SetAttr(/vanished) = %v", st)
	}
	if dr := f.Drain(context.Background()); !dr.OK {
		t.Fatalf("Drain after 404-dropped dir chmod should succeed, got %+v", dr)
	}
	var gaDir gofuse.AttrOut
	if st := f.GetAttr(nil, &gofuse.GetAttrIn{InHeader: gofuse.InHeader{NodeId: dirOut.NodeId, Caller: caller}}, &gaDir); st != gofuse.ENOENT {
		t.Fatalf("GetAttr(/vanished) after 404-dropped chmod = %v, want ENOENT (localDirAttrs must not keep serving vanished dir)", st)
	}
	var reLookup gofuse.EntryOut
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: 1, Caller: caller}, "vanished", &reLookup); st != gofuse.ENOENT {
		t.Fatalf("Lookup(/vanished) after 404-dropped chmod = %v, want ENOENT", st)
	}

	// 2. Concurrent GetAttr racing a ClearMode rollback must NOT overwrite the
	//    restored inode mode or grant a non-zero attrTTL.
	var raceOut gofuse.EntryOut
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: 1, Caller: caller}, "race.txt", &raceOut); st != gofuse.OK {
		t.Fatalf("Lookup(/race.txt) = %v", st)
	}
	// Make server temporarily report 0600 on HEAD while rollback restores 0644 mid-GetAttr.
	b.SetNodeMode("/race.txt", 0o600)
	f.Ctx.DirCache.InvalidateAll()
	headHookActive.Store(true)

	type gaRes struct {
		st  gofuse.Status
		out gofuse.AttrOut
	}
	gaCh := make(chan gaRes, 1)
	go func() {
		var out gofuse.AttrOut
		st := f.GetAttr(nil, &gofuse.GetAttrIn{InHeader: gofuse.InHeader{NodeId: raceOut.NodeId, Caller: caller}}, &out)
		gaCh <- gaRes{st: st, out: out}
	}()
	select {
	case <-headHit:
	case <-time.After(3 * time.Second):
		unlockHead()
		t.Fatal("timed out waiting for HEAD /race.txt")
	}
	// Emit rollback restoring 0644 while GetAttr is in flight.
	f.events.Emit(fs.Event{
		Kind:           fs.EventInvalidated,
		Path:           "/race.txt",
		ClearMode:      true,
		RestoreMode:    0o644,
		HasRestoreMode: true,
	})
	unlockHead()
	res := <-gaCh
	if res.st != gofuse.OK {
		t.Fatalf("GetAttr(/race.txt) = %v", res.st)
	}
	if res.out.AttrValid != 0 || res.out.AttrValidNsec != 0 {
		t.Fatalf("GetAttr(/race.txt) returned non-zero timeout (%d.%d) across concurrent rollback, want 0", res.out.AttrValid, res.out.AttrValidNsec)
	}
	if e, ok := f.inodes.GetEntry(raceOut.NodeId); !ok || !e.HasMode || e.Mode&0o777 != 0o644 {
		t.Fatalf("/race.txt inode mode after concurrent rollback = (ok=%v has=%v mode=%o), want restored 0644", ok, e.HasMode, e.Mode&0o777)
	}
}

type blockingInvalidateDirCache struct {
	*dircache.DirCache
	onInvalidate func(dir string)
}

func (b *blockingInvalidateDirCache) Invalidate(dir string) {
	if b.onInvalidate != nil {
		b.onInvalidate(dir)
	}
	b.DirCache.Invalidate(dir)
}

func TestFuseAsyncChmodSuccessorDuringActiveRollbackPublishesNewMode(t *testing.T) {
	b := testbackend.NewBackend()
	b.SeedDir("/d", 0o770)

	aChmodGate := make(chan struct{})
	var aGateOnce sync.Once
	unlockAChmod := func() { aGateOnce.Do(func() { close(aChmodGate) }) }

	var failFirst atomic.Bool
	failFirst.Store(true)
	rt, _ := newDefaultWritebackChmodRuntime(t, b, func(w http.ResponseWriter, r *http.Request) bool {
		if r.Method == http.MethodPost && r.URL.Query().Has("chmod") {
			if failFirst.Load() {
				<-aChmodGate
				// Return non-transient 400 so chmod A fails immediately without 1s retry backoff.
				http.Error(w, `{"error":"bad mode"}`, http.StatusBadRequest)
				return true
			}
		}
		return false
	})
	t.Cleanup(unlockAChmod)
	f := rt.fs
	caller := gofuse.Caller{Owner: gofuse.Owner{Uid: 1000, Gid: 1000}}

	var dOut gofuse.EntryOut
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: 1, Caller: caller}, "d", &dOut); st != gofuse.OK {
		t.Fatalf("Lookup(/d) = %v", st)
	}

	// Intercept Writeback's namespace.Invalidate("/") inside onAsyncChmodRevert,
	// which executes AFTER A claims rollback (op.reverting=true, pendingChmods
	// retired) and STRICTLY BEFORE w.opts.Events.Emit(EventInvalidated) triggers
	// f.onRemovedPath (RecordModeRevert + RestoreMode).
	dc, ok := f.Ctx.DirCache.(*dircache.DirCache)
	if !ok {
		t.Fatalf("unexpected DirCache type %T", f.Ctx.DirCache)
	}
	revertHit := make(chan struct{}, 1)
	revertGate := make(chan struct{})
	var revertOnce sync.Once
	unlockRevert := func() { revertOnce.Do(func() { close(revertGate) }) }
	t.Cleanup(unlockRevert)

	var armed atomic.Bool
	var pauseOnce sync.Once
	rt.writeback.SetNamespaceCache(&blockingInvalidateDirCache{
		DirCache: dc,
		onInvalidate: func(dir string) {
			if dir == "/" && armed.Load() {
				pauseOnce.Do(func() {
					revertHit <- struct{}{}
					<-revertGate
				})
			}
		},
	})

	// Chmod A (0700) returns optimistically while its HTTP POST ?chmod is held
	// behind aChmodGate, so f.inodes is guaranteed to settle at 0700 first.
	var aOut gofuse.AttrOut
	if st := f.SetAttr(nil, &gofuse.SetAttrIn{
		SetAttrInCommon: gofuse.SetAttrInCommon{
			InHeader: gofuse.InHeader{NodeId: dOut.NodeId, Caller: caller},
			Valid:    gofuse.FATTR_MODE,
			Mode:     0o700,
		},
	}, &aOut); st != gofuse.OK {
		t.Fatalf("SetAttr A (0700) = %v", st)
	}

	// Now arm the pre-onRemovedPath rollback pause and let A fail with HTTP 400.
	armed.Store(true)
	unlockAChmod()
	select {
	case <-revertHit:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for chmod A to reach onAsyncChmodRevert before onRemovedPath")
	}

	// Prove f.onRemovedPath has NOT executed yet: ModeRevertGen/ModeRevertSeq
	// are still 0 and f.inodes still holds A's optimistic 0700.
	if got := f.inodes.ModeRevertGen(dOut.NodeId); got != 0 {
		t.Fatalf("ModeRevertGen before onRemovedPath = %d, want 0", got)
	}
	if got := f.inodes.ModeRevertSeq(dOut.NodeId); got != 0 {
		t.Fatalf("ModeRevertSeq before onRemovedPath = %d, want 0", got)
	}
	if e, ok := f.inodes.GetEntry(dOut.NodeId); !ok || e.Mode&0o777 != 0o700 {
		t.Fatalf("inode mode before onRemovedPath = %o (ok=%v), want 0700", e.Mode&0o777, ok)
	}

	// Allow successor chmod B (0750) to succeed on the server while A is paused
	// inside onAsyncChmodRevert BEFORE f.onRemovedPath runs.
	// - Without op.reverting: B would be admitted asynchronously and complete
	//   immediately while revertGate is still closed (caught below), and A's
	//   delayed onRemovedPath would clobber B's 0750 back to 0770.
	// - Without AsyncChmodSeq/ModeRevertSeq: B enters FS.SetAttr while
	//   ModeRevertGen == 0, blocks in WaitPathForSyncChmod, A's onRemovedPath
	//   bumps ModeRevertGen to 1, and B's FS.SetAttr would misclassify its own
	//   succeeding sync fallback as reverted and leave GetAttr(/d) at 0770.
	failFirst.Store(false)
	bDone := make(chan gofuse.Status, 1)
	var bAttr gofuse.AttrOut
	go func() {
		bDone <- f.SetAttr(nil, &gofuse.SetAttrIn{
			SetAttrInCommon: gofuse.SetAttrInCommon{
				InHeader: gofuse.InHeader{NodeId: dOut.NodeId, Caller: caller},
				Valid:    gofuse.FATTR_MODE,
				Mode:     0o750,
			},
		}, &bAttr)
	}()

	// Deterministically wait until B has entered FS.SetAttr and parked inside
	// WaitPathForSyncChmod, failing immediately if B slipped through early.
	waitDeadline := time.Now().Add(3 * time.Second)
	for rt.writeback.AsyncNamespaceWaiterCount() == 0 {
		select {
		case st := <-bDone:
			t.Fatalf("successor chmod B returned (%v) before A's rollback finished (admitted across active rollback)", st)
		default:
		}
		if time.Now().After(waitDeadline) {
			t.Fatal("timed out waiting for successor chmod B to park in WaitPathForSyncChmod")
		}
		time.Sleep(time.Millisecond)
	}

	// Release A's rollback: f.onRemovedPath now runs WHILE B is inside FS.SetAttr,
	// advancing ModeRevertGen/ModeRevertSeq and restoring 0770 before waking B.
	unlockRevert()

	select {
	case st := <-bDone:
		if st != gofuse.OK {
			t.Fatalf("SetAttr B (0750) = %v", st)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for successor SetAttr B")
	}
	if got := f.inodes.ModeRevertGen(dOut.NodeId); got == 0 {
		t.Fatal("expected A's onRemovedPath to advance ModeRevertGen during B's SetAttr")
	}
	if got := f.inodes.ModeRevertSeq(dOut.NodeId); got == 0 {
		t.Fatal("expected A's onRemovedPath to record ModeRevertSeq during B's SetAttr")
	}
	if bAttr.AttrValid == 0 && bAttr.AttrValidNsec == 0 {
		t.Fatal("SetAttr B returned zero attr timeout (misclassified as reverted)")
	}
	if dr := f.Drain(context.Background()); !dr.OK {
		t.Fatalf("Drain after succeeding B should succeed, got %+v", dr)
	}
	if n, ok := b.Node("/d"); !ok || n.Mode&0o777 != 0o750 {
		t.Fatalf("remote /d mode = %o (ok=%v), want 0750", n.Mode, ok)
	}
	var gaDir gofuse.AttrOut
	if st := f.GetAttr(nil, &gofuse.GetAttrIn{InHeader: gofuse.InHeader{NodeId: dOut.NodeId, Caller: caller}}, &gaDir); st != gofuse.OK {
		t.Fatalf("GetAttr(/d) = %v", st)
	}
	if gaDir.Mode&0o777 != 0o750 {
		t.Fatalf("GetAttr(/d) mode after A rollback + B success = %o, want 0750", gaDir.Mode&0o777)
	}
}
