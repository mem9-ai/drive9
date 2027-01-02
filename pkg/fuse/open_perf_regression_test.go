package fuse

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/internal/testbackend"
	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/mountstate"
)

type httpTrafficCounters struct {
	heads          atomic.Int32
	gets           atomic.Int32
	lists          atomic.Int32
	postCreates    atomic.Int32
	puts           atomic.Int32
	batchReadSmall atomic.Int32
	batchWrite     atomic.Int32
}

func (c *httpTrafficCounters) reset() {
	c.heads.Store(0)
	c.gets.Store(0)
	c.lists.Store(0)
	c.postCreates.Store(0)
	c.puts.Store(0)
	c.batchReadSmall.Store(0)
	c.batchWrite.Store(0)
}

func newDefaultStackTestRuntime(t *testing.T, b *testbackend.Backend, batchWindow time.Duration) (*mountRuntime, *httpTrafficCounters) {
	t.Helper()
	counts := &httpTrafficCounters{}
	var bwMu sync.Mutex
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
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
		case r.URL.Path == "/v1/fs:batch-read-small" && r.Method == http.MethodPost:
			counts.batchReadSmall.Add(1)
			b.ServeHTTP(w, r)
			return
		case r.URL.Path == "/v1/fs:batch-write" && r.Method == http.MethodPost:
			counts.batchWrite.Add(1)
			var req struct {
				Items []struct {
					Path             string `json:"path"`
					ExpectedRevision int64  `json:"expected_revision"`
					Data             []byte `json:"data"`
					Mode             uint32 `json:"mode"`
					HasMode          bool   `json:"hasMode"`
				} `json:"items"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			type itemRes struct {
				Path     string `json:"path"`
				Status   int    `json:"status"`
				Revision int64  `json:"revision,omitempty"`
				Error    string `json:"error,omitempty"`
			}
			bwMu.Lock()
			results := make([]itemRes, 0, len(req.Items))
			for _, it := range req.Items {
				if _, ok := b.Node(it.Path); ok && it.ExpectedRevision == 0 {
					results = append(results, itemRes{Path: it.Path, Status: http.StatusConflict, Error: "revision conflict"})
					continue
				}
				b.Seed(it.Path, it.Data)
				if it.HasMode {
					b.SetNodeMode(it.Path, it.Mode)
				}
				node, _ := b.Node(it.Path)
				results = append(results, itemRes{Path: it.Path, Status: http.StatusOK, Revision: node.Rev})
			}
			bwMu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"results": results})
			return
		case r.Method == http.MethodHead:
			counts.heads.Add(1)
		case r.Method == http.MethodGet && r.URL.Query().Has("list"):
			counts.lists.Add(1)
		case r.Method == http.MethodGet && r.URL.Path == "/v1/events":
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
			<-r.Context().Done()
			return
		case r.Method == http.MethodGet && r.URL.Path != "/v1/events":
			counts.gets.Add(1)
		case r.Method == http.MethodPost && (r.URL.Query().Has("create") || r.URL.Query().Has("create_mode")):
			counts.postCreates.Add(1)
		case r.Method == http.MethodPut:
			counts.puts.Add(1)
		}
		b.ServeHTTP(w, r)
	}))
	t.Cleanup(ts.Close)

	cl := client.New(ts.URL, "")
	cfg := MountConfig{
		Server:                 ts.URL,
		MountPoint:             t.TempDir(),
		CacheDir:               t.TempDir(),
		Extensions:             []string{"core", "writeback", "xattr", "specials", "extent", "renameguard", "cache", "sse"},
		WritePolicy:            "writeback",
		SyncMode:               "strict",
		ReadDirPrefetch:        true,
		WriteCacheFreeRatio:    -1,
		DiskReadCacheSize:      0,
		ExtentCacheSize:        0,
		WriteBackBatchWindow:   batchWindow,
		WriteBackBatchMaxFiles: 32,
		WriteBackBatchMaxBytes: 1 << 20,
		DefaultOwner:           &Owner{UID: 1000, GID: 1000},
	}
	rt, err := buildViewRuntime(cfg, cl, "/", "test-actor", mountstate.SwitchBinding{}, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("buildViewRuntime: %v", err)
	}
	t.Cleanup(func() {
		_ = rt.stop(context.Background())
	})
	// buildViewRuntime does not call rt.start(ctx); mark initial SSE catch-up
	// complete for steady-state default-stack performance tests.
	rt.fs.events.Emit(fs.Event{Kind: fs.EventVerified, Path: "/"})
	return rt, counts
}

func testCaller() gofuse.Caller {
	return gofuse.Caller{Owner: gofuse.Owner{Uid: 1000, Gid: 1000}, Pid: 1}
}

func runReadDirPlus(t *testing.T, f *FS, dirIno uint64) {
	t.Helper()
	var oout gofuse.OpenOut
	if st := f.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: dirIno, Caller: testCaller()}}, &oout); st != gofuse.OK {
		t.Fatalf("OpenDir(%d) = %v", dirIno, st)
	}
	defer f.ReleaseDir(&gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: dirIno}, Fh: oout.Fh})

	out := gofuse.NewDirEntryList(make([]byte, 1<<16), 0)
	if st := f.ReadDirPlus(nil, &gofuse.ReadIn{
		InHeader: gofuse.InHeader{NodeId: dirIno, Caller: testCaller()},
		Fh:       oout.Fh,
		Size:     1 << 16,
	}, out); st != gofuse.OK {
		t.Fatalf("ReadDirPlus(%d) = %v", dirIno, st)
	}
}

func openReadRelease(t *testing.T, f *FS, ino uint64, want []byte) {
	t.Helper()
	var openOut gofuse.OpenOut
	if st := f.Open(nil, &gofuse.OpenIn{
		InHeader: gofuse.InHeader{NodeId: ino, Caller: testCaller()},
		Flags:    uint32(syscall.O_RDONLY),
	}, &openOut); st != gofuse.OK {
		t.Fatalf("Open(%d) = %v", ino, st)
	}
	defer f.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: ino}, Fh: openOut.Fh})

	buf := make([]byte, len(want)+64)
	res, st := f.Read(nil, &gofuse.ReadIn{
		InHeader: gofuse.InHeader{NodeId: ino, Caller: testCaller()},
		Fh:       openOut.Fh,
		Offset:   0,
		Size:     uint32(len(buf)),
	}, buf)
	if st != gofuse.OK {
		t.Fatalf("Read(%d) = %v", ino, st)
	}
	got, _ := res.Bytes(buf)
	if !bytes.Equal(got, want) {
		t.Fatalf("Read(%d) got %d bytes, want %d bytes", ino, len(got), len(want))
	}
}

// TestReadDirPlusOpenReadEliminatesRedundantHeadsAndHitsPrefetch exercises the
// full default extension stack (cache -> extent -> writeback -> core) on Linux
// non-allow-other semantics (defaultPermissions=false) for both cold and warm
// ReadDirPlus -> Open -> Read -> Release sweeps.
func TestReadDirPlusOpenReadEliminatesRedundantHeadsAndHitsPrefetch(t *testing.T) {
	b := testbackend.NewBackend()
	b.SeedDir("/repo", 0o755)
	b.SeedDir("/repo/src", 0o755)
	smallPayloads := make(map[string][]byte, 8)
	for i := range 8 {
		p := fmt.Sprintf("/repo/src/f%d.go", i)
		data := bytes.Repeat([]byte{byte('a' + i)}, 1024)
		smallPayloads[p] = data
		b.Seed(p, data)
	}
	mediumPath := "/repo/src/big.bin"
	mediumData := bytes.Repeat([]byte("M"), 80*1024) // > 50KB batch-read-small limit
	b.Seed(mediumPath, mediumData)

	rt, counts := newDefaultStackTestRuntime(t, b, 0)
	f := rt.fs
	if f.defaultPermissions {
		t.Fatal("expected defaultPermissions=false to exercise userspace Open/ancestor permission gate")
	}

	// Discover /repo -> /repo/src -> children via ReadDirPlus (like rg/find).
	runReadDirPlus(t, f, 1)
	repoIno, ok := f.inodes.GetInode("/repo")
	if !ok {
		t.Fatal("/repo not mapped by ReadDirPlus")
	}
	runReadDirPlus(t, f, repoIno)
	srcIno, ok := f.inodes.GetInode("/repo/src")
	if !ok {
		t.Fatal("/repo/src not mapped by ReadDirPlus")
	}
	counts.reset()
	runReadDirPlus(t, f, srcIno)
	if counts.lists.Load() != 1 || counts.batchReadSmall.Load() != 1 {
		t.Fatalf("ReadDirPlus(/repo/src) traffic: lists=%d batchReadSmall=%d, want 1/1",
			counts.lists.Load(), counts.batchReadSmall.Load())
	}

	// Cold open+read of all 8 small files: 0 HEADs and 0 individual GETs.
	counts.reset()
	for i := range 8 {
		p := fmt.Sprintf("/repo/src/f%d.go", i)
		ino, ok := f.inodes.GetInode(p)
		if !ok {
			t.Fatalf("%s not mapped by ReadDirPlus", p)
		}
		openReadRelease(t, f, ino, smallPayloads[p])
	}
	if counts.heads.Load() != 0 || counts.gets.Load() != 0 {
		t.Fatalf("cold small-file open+read traffic: HEAD=%d GET=%d, want 0/0",
			counts.heads.Load(), counts.gets.Load())
	}

	// Cold open+read of the 80KB file (not covered by batch-read-small):
	// exactly 1 HEAD (single layout check by extent) and 1 GET.
	counts.reset()
	medIno, ok := f.inodes.GetInode(mediumPath)
	if !ok {
		t.Fatal("medium file not mapped")
	}
	openReadRelease(t, f, medIno, mediumData)
	if counts.heads.Load() != 1 || counts.gets.Load() != 1 {
		t.Fatalf("cold 80KB file open+read traffic: HEAD=%d GET=%d, want 1/1",
			counts.heads.Load(), counts.gets.Load())
	}

	// Warm second sweep across ALL 9 files: 0 HEADs and 0 GETs.
	counts.reset()
	for i := range 8 {
		p := fmt.Sprintf("/repo/src/f%d.go", i)
		ino, _ := f.inodes.GetInode(p)
		openReadRelease(t, f, ino, smallPayloads[p])
	}
	openReadRelease(t, f, medIno, mediumData)
	if counts.heads.Load() != 0 || counts.gets.Load() != 0 {
		t.Fatalf("warm repeat open+read traffic across 9 files: HEAD=%d GET=%d, want 0/0",
			counts.heads.Load(), counts.gets.Load())
	}
}

// TestLookupOpenClassicFileDoesNotReHead verifies that a cold Lookup -> Open ->
// Read on a file > 50KB reuses Lookup's server-authoritative HEAD observation
// so Open issues 0 additional HEADs and warm re-opens issue 0 HEADs / 0 GETs.
func TestLookupOpenClassicFileDoesNotReHead(t *testing.T) {
	b := testbackend.NewBackend()
	payload := bytes.Repeat([]byte("D"), 80*1024)
	b.Seed("/direct.bin", payload)

	rt, counts := newDefaultStackTestRuntime(t, b, 0)
	f := rt.fs

	counts.reset()
	var lout gofuse.EntryOut
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: 1, Caller: testCaller()}, "direct.bin", &lout); st != gofuse.OK {
		t.Fatalf("Lookup = %v", st)
	}
	if counts.heads.Load() != 1 {
		t.Fatalf("Lookup HEADs = %d, want 1", counts.heads.Load())
	}

	counts.reset()
	openReadRelease(t, f, lout.NodeId, payload)
	if counts.heads.Load() != 0 || counts.gets.Load() != 1 {
		t.Fatalf("first Open+Read after Lookup: HEAD=%d GET=%d, want 0/1",
			counts.heads.Load(), counts.gets.Load())
	}

	counts.reset()
	openReadRelease(t, f, lout.NodeId, payload)
	if counts.heads.Load() != 0 || counts.gets.Load() != 0 {
		t.Fatalf("warm Open+Read: HEAD=%d GET=%d, want 0/0",
			counts.heads.Load(), counts.gets.Load())
	}
}

// TestReadDirPlusChmodZeroStillEnforcedOnOpen verifies that persisting modes in
// ReadDirPlus still enforces POSIX EACCES for chmod(000) files and directories
// without needing extra stat HEADs on Open.
func TestReadDirPlusChmodZeroStillEnforcedOnOpen(t *testing.T) {
	// testbackend's ?list coerces mode==0 to 0644; serve real server semantics
	// (Mode: 0, HasMode: true) directly for the chmod(000) paths here.
	var heads atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/v1/status":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status":           "ok",
				"max_upload_bytes": 1 << 30,
				"inline_threshold": 50000,
				"storage_capabilities": map[string]any{
					"extent_content_layout_v2": true,
				},
			})
		case r.Method == http.MethodHead:
			heads.Add(1)
			http.NotFound(w, r)
		case r.Method == http.MethodGet && r.URL.Query().Has("list"):
			w.Header().Set("Content-Type", "application/json")
			switch r.URL.Path {
			case "/v1/fs/", "/v1/fs":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"entries": []map[string]any{
						{"name": "priv", "isDir": true, "mode": 0o755, "hasMode": true, "revision": 1, "mtime": 1},
						{"name": "locked", "isDir": true, "mode": 0o000, "hasMode": true, "revision": 1, "mtime": 1},
					},
				})
			case "/v1/fs/priv", "/v1/fs/priv/":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"entries": []map[string]any{
						{"name": "secret.txt", "isDir": false, "size": 10, "mode": 0o000, "hasMode": true, "revision": 1, "mtime": 1},
					},
				})
			case "/v1/fs/locked", "/v1/fs/locked/":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"entries": []map[string]any{
						{"name": "a.txt", "isDir": false, "size": 4, "mode": 0o644, "hasMode": true, "revision": 1, "mtime": 1},
					},
				})
			default:
				_ = json.NewEncoder(w).Encode(map[string]any{"entries": []any{}})
			}
		case r.URL.Path == "/v1/fs:batch-read-small":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"results": []any{}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer ts.Close()

	cl := client.New(ts.URL, "")
	rt, err := buildViewRuntime(MountConfig{
		Server:              ts.URL,
		MountPoint:          t.TempDir(),
		CacheDir:            t.TempDir(),
		Extensions:          []string{"core", "writeback", "xattr", "specials", "extent", "renameguard", "cache"},
		WritePolicy:         "writeback",
		SyncMode:            "strict",
		ReadDirPrefetch:     false,
		WriteCacheFreeRatio: -1,
		DiskReadCacheSize:   0,
		ExtentCacheSize:     0,
		DefaultOwner:        &Owner{UID: 1000, GID: 1000},
	}, cl, "/", "test-actor", mountstate.SwitchBinding{}, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("buildViewRuntime: %v", err)
	}
	defer func() { _ = rt.stop(context.Background()) }()
	f := rt.fs

	runReadDirPlus(t, f, 1)
	privIno, _ := f.inodes.GetInode("/priv")
	lockedIno, _ := f.inodes.GetInode("/locked")
	runReadDirPlus(t, f, privIno)
	runReadDirPlus(t, f, lockedIno)

	secretIno, ok := f.inodes.GetInode("/priv/secret.txt")
	if !ok {
		t.Fatal("/priv/secret.txt not mapped")
	}
	lockedFileIno, ok := f.inodes.GetInode("/locked/a.txt")
	if !ok {
		t.Fatal("/locked/a.txt not mapped")
	}

	heads.Store(0)
	var openOut gofuse.OpenOut
	if st := f.Open(nil, &gofuse.OpenIn{
		InHeader: gofuse.InHeader{NodeId: secretIno, Caller: testCaller()},
		Flags:    uint32(syscall.O_RDONLY),
	}, &openOut); st != gofuse.EACCES {
		t.Fatalf("Open(chmod 000 file) = %v, want EACCES", st)
	}
	if st := f.Open(nil, &gofuse.OpenIn{
		InHeader: gofuse.InHeader{NodeId: lockedFileIno, Caller: testCaller()},
		Flags:    uint32(syscall.O_RDONLY),
	}, &openOut); st != gofuse.EACCES {
		t.Fatalf("Open(under chmod 000 dir) = %v, want EACCES", st)
	}
	if heads.Load() != 0 {
		t.Fatalf("EACCES Open checks added HEADs = %d, want 0", heads.Load())
	}
}

// TestMultiMountExclusiveCreateArbitratesRemotelyInSessionDir verifies that in
// default multi-mount mode, O_CREAT|O_EXCL inside a session-created directory
// still arbitrates remotely so foreign files created before SSE catches up
// properly fail with EEXIST instead of silently succeeding.
func TestMultiMountExclusiveCreateArbitratesRemotelyInSessionDir(t *testing.T) {
	b := testbackend.NewBackend()
	rt, counts := newDefaultStackTestRuntime(t, b, 20*time.Millisecond)
	f := rt.fs

	var mkdirOut gofuse.EntryOut
	if st := f.Mkdir(nil, &gofuse.MkdirIn{
		InHeader: gofuse.InHeader{NodeId: 1, Caller: testCaller()},
		Mode:     0o755,
	}, "shared", &mkdirOut); st != gofuse.OK {
		t.Fatalf("Mkdir /shared = %v", st)
	}

	// Foreign client creates /shared/race.txt before SSE delivers invalidation.
	b.Seed("/shared/race.txt", []byte("foreign"))
	counts.reset()
	var out gofuse.CreateOut
	if st := f.Create(nil, &gofuse.CreateIn{
		InHeader: gofuse.InHeader{NodeId: mkdirOut.NodeId, Caller: testCaller()},
		Flags:    uint32(syscall.O_WRONLY | syscall.O_CREAT | syscall.O_EXCL),
		Mode:     0o644,
	}, "race.txt", &out); st != gofuse.Status(syscall.EEXIST) {
		t.Fatalf("multi-mount O_CREAT|O_EXCL on foreign occupant = %v, want EEXIST", st)
	}
	if n, ok := b.Node("/shared/race.txt"); !ok || string(n.Data) != "foreign" {
		t.Fatalf("foreign occupant clobbered: ok=%v data=%q", ok, string(n.Data))
	}
}

// TestNonExclusiveCreateInSessionDirUsesPendingNewAndBatchWrite verifies that
// non-exclusive O_CREAT|O_TRUNC creates inside a session-created directory
// skip remote HEAD probes and batch small-file uploads via batch-write.
func TestNonExclusiveCreateInSessionDirUsesPendingNewAndBatchWrite(t *testing.T) {
	b := testbackend.NewBackend()
	counts := &httpTrafficCounters{}
	var bwMu sync.Mutex
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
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
		case r.URL.Path == "/v1/fs:batch-write" && r.Method == http.MethodPost:
			counts.batchWrite.Add(1)
			var req struct {
				Items []struct {
					Path             string `json:"path"`
					ExpectedRevision int64  `json:"expected_revision"`
					Data             []byte `json:"data"`
					Mode             uint32 `json:"mode"`
					HasMode          bool   `json:"hasMode"`
				} `json:"items"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			type itemRes struct {
				Path     string `json:"path"`
				Status   int    `json:"status"`
				Revision int64  `json:"revision,omitempty"`
				Error    string `json:"error,omitempty"`
			}
			bwMu.Lock()
			results := make([]itemRes, 0, len(req.Items))
			for _, it := range req.Items {
				if _, ok := b.Node(it.Path); ok && it.ExpectedRevision == 0 {
					results = append(results, itemRes{Path: it.Path, Status: http.StatusConflict, Error: "revision conflict"})
					continue
				}
				b.Seed(it.Path, it.Data)
				if it.HasMode {
					b.SetNodeMode(it.Path, it.Mode)
				}
				node, _ := b.Node(it.Path)
				results = append(results, itemRes{Path: it.Path, Status: http.StatusOK, Revision: node.Rev})
			}
			bwMu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"results": results})
			return
		case r.Method == http.MethodHead:
			counts.heads.Add(1)
		case r.Method == http.MethodPost && (r.URL.Query().Has("create") || r.URL.Query().Has("create_mode")):
			counts.postCreates.Add(1)
		case r.Method == http.MethodPut:
			counts.puts.Add(1)
		}
		b.ServeHTTP(w, r)
	}))
	t.Cleanup(ts.Close)

	cl := client.New(ts.URL, "")
	cfg := MountConfig{
		Server:                 ts.URL,
		MountPoint:             t.TempDir(),
		CacheDir:               t.TempDir(),
		Extensions:             []string{"core", "writeback", "xattr", "specials", "extent", "renameguard", "cache", "sse"},
		WritePolicy:            "writeback",
		SyncMode:               "strict",
		WriteCacheFreeRatio:    -1,
		DiskReadCacheSize:      0,
		ExtentCacheSize:        0,
		WriteBackBatchWindow:   50 * time.Millisecond,
		WriteBackBatchMaxFiles: 32,
		WriteBackBatchMaxBytes: 1 << 20,
		WritebackLazyStaging:   true,
		UploadConcurrency:      1,
		DefaultOwner:           &Owner{UID: 1000, GID: 1000},
	}
	rt, err := buildViewRuntime(cfg, cl, "/", "test-actor", mountstate.SwitchBinding{}, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("buildViewRuntime: %v", err)
	}
	t.Cleanup(func() { _ = rt.stop(context.Background()) })
	f := rt.fs

	var mkdirOut gofuse.EntryOut
	if st := f.Mkdir(nil, &gofuse.MkdirIn{
		InHeader: gofuse.InHeader{NodeId: 1, Caller: testCaller()},
		Mode:     0o755,
	}, "copied", &mkdirOut); st != gofuse.OK {
		t.Fatalf("Mkdir /copied = %v", st)
	}

	counts.reset()
	for i := range 6 {
		name := fmt.Sprintf("f%d.txt", i)
		var lout gofuse.EntryOut
		if st := f.Lookup(nil, &gofuse.InHeader{NodeId: mkdirOut.NodeId, Caller: testCaller()}, name, &lout); st != gofuse.ENOENT {
			t.Fatalf("Lookup(%s) = %v, want ENOENT", name, st)
		}
		var cout gofuse.CreateOut
		if st := f.Create(nil, &gofuse.CreateIn{
			InHeader: gofuse.InHeader{NodeId: mkdirOut.NodeId, Caller: testCaller()},
			Flags:    uint32(syscall.O_WRONLY | syscall.O_CREAT | syscall.O_TRUNC),
			Mode:     0o644,
		}, name, &cout); st != gofuse.OK {
			t.Fatalf("Create(%s) = %v", name, st)
		}
		payload := []byte(fmt.Sprintf("payload-%d", i))
		if _, st := f.Write(nil, &gofuse.WriteIn{
			InHeader: gofuse.InHeader{NodeId: cout.NodeId, Caller: testCaller()},
			Fh:       cout.Fh,
		}, payload); st != gofuse.OK {
			t.Fatalf("Write(%s) = %v", name, st)
		}
		if st := f.Flush(nil, &gofuse.FlushIn{
			InHeader: gofuse.InHeader{NodeId: cout.NodeId, Caller: testCaller()},
			Fh:       cout.Fh,
		}); st != gofuse.OK {
			t.Fatalf("Flush(%s) = %v", name, st)
		}
		f.Release(nil, &gofuse.ReleaseIn{
			InHeader: gofuse.InHeader{NodeId: cout.NodeId, Caller: testCaller()},
			Fh:       cout.Fh,
		})
	}
	if counts.heads.Load() != 0 || counts.postCreates.Load() != 0 {
		t.Fatalf("session-dir O_CREAT|O_TRUNC traffic: HEAD=%d POST?create=%d, want 0/0",
			counts.heads.Load(), counts.postCreates.Load())
	}

	if resp := f.Drain(context.Background()); !resp.OK {
		t.Fatalf("Drain failed: %+v", resp)
	}
	for i := range 6 {
		p := fmt.Sprintf("/copied/f%d.txt", i)
		if node, ok := b.Node(p); !ok || string(node.Data) != fmt.Sprintf("payload-%d", i) {
			t.Fatalf("remote %s mismatch: ok=%v", p, ok)
		}
	}
	if counts.batchWrite.Load() == 0 {
		t.Fatalf("expected batch-write to be used (batchWrite=%d, puts=%d)", counts.batchWrite.Load(), counts.puts.Load())
	}
}

// TestStaleReadDirReplayPreservesCommittedSizeAndChmod verifies that replaying
// a directory handle snapshot taken before a local append and chmod neither
// overwrites the inode's committed Size while keeping its newer Revision (which
// would cause a cold read-only Open to cache a truncated prefix) nor restores
// the pre-chmod permission bits.
func TestStaleReadDirReplayPreservesCommittedSizeAndChmod(t *testing.T) {
	b := testbackend.NewBackend()
	b.SeedDir("/snap", 0o755)
	b.Seed("/snap/appended.txt", []byte("OLD"))
	b.Seed("/snap/locked.txt", []byte("secret"))

	rt, _ := newDefaultStackTestRuntime(t, b, 0)
	f := rt.fs
	caller := testCaller()

	var dirOut gofuse.EntryOut
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: 1, Caller: caller}, "snap", &dirOut); st != gofuse.OK {
		t.Fatalf("Lookup /snap = %v", st)
	}
	// Open two directory handles (one for ReadDirPlus, one for plain ReadDir)
	// and read only "."/".." so both hold pre-append, pre-chmod snapshots while
	// real entries still have Ino==0.
	openDirSnap := func() uint64 {
		t.Helper()
		var out gofuse.OpenOut
		if st := f.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: dirOut.NodeId, Caller: caller}}, &out); st != gofuse.OK {
			t.Fatalf("OpenDir = %v", st)
		}
		t.Cleanup(func() {
			f.ReleaseDir(&gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: dirOut.NodeId, Caller: caller}, Fh: out.Fh})
		})
		tinyBuf := make([]byte, 128)
		tinyList := gofuse.NewDirEntryList(tinyBuf, 0)
		if st := f.ReadDirPlus(nil, &gofuse.ReadIn{
			InHeader: gofuse.InHeader{NodeId: dirOut.NodeId, Caller: caller},
			Fh:       out.Fh,
			Offset:   0,
			Size:     uint32(len(tinyBuf)),
		}, tinyList); st != gofuse.OK {
			t.Fatalf("initial partial ReadDirPlus = %v", st)
		}
		return out.Fh
	}
	rdPlusFh := openDirSnap()
	rdPlainFh := openDirSnap()

	// Now append to /snap/appended.txt and commit so inode holds (Rev=new, Size=6).
	var appOut gofuse.EntryOut
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: dirOut.NodeId, Caller: caller}, "appended.txt", &appOut); st != gofuse.OK {
		t.Fatalf("Lookup appended.txt = %v", st)
	}
	var wOpen gofuse.OpenOut
	if st := f.Open(nil, &gofuse.OpenIn{
		InHeader: gofuse.InHeader{NodeId: appOut.NodeId, Caller: caller},
		Flags:    uint32(syscall.O_WRONLY | syscall.O_APPEND),
	}, &wOpen); st != gofuse.OK {
		t.Fatalf("Open append = %v", st)
	}
	if _, st := f.Write(nil, &gofuse.WriteIn{
		InHeader: gofuse.InHeader{NodeId: appOut.NodeId, Caller: caller},
		Fh:       wOpen.Fh,
		Offset:   3,
	}, []byte("XYZ")); st != gofuse.OK {
		t.Fatalf("Write append = %v", st)
	}
	if st := f.Flush(nil, &gofuse.FlushIn{InHeader: gofuse.InHeader{NodeId: appOut.NodeId, Caller: caller}, Fh: wOpen.Fh}); st != gofuse.OK {
		t.Fatalf("Flush append = %v", st)
	}
	f.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: appOut.NodeId, Caller: caller}, Fh: wOpen.Fh})
	if resp := f.Drain(context.Background()); !resp.OK {
		t.Fatalf("Drain append failed: %+v", resp)
	}

	// Chmod /snap/locked.txt to 0000 after the snapshot was taken.
	var lockOut gofuse.EntryOut
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: dirOut.NodeId, Caller: caller}, "locked.txt", &lockOut); st != gofuse.OK {
		t.Fatalf("Lookup locked.txt = %v", st)
	}
	var saOut gofuse.AttrOut
	if st := f.SetAttr(nil, &gofuse.SetAttrIn{
		SetAttrInCommon: gofuse.SetAttrInCommon{
			InHeader: gofuse.InHeader{NodeId: lockOut.NodeId, Caller: caller},
			Valid:    gofuse.FATTR_MODE,
			Mode:     0o000,
		},
	}, &saOut); st != gofuse.OK {
		t.Fatalf("SetAttr chmod 000 = %v", st)
	}

	// Replay the first stale snapshot via ReadDirPlus.
	bigBuf := make([]byte, 64<<10)
	bigList := gofuse.NewDirEntryList(bigBuf, 2)
	if st := f.ReadDirPlus(nil, &gofuse.ReadIn{
		InHeader: gofuse.InHeader{NodeId: dirOut.NodeId, Caller: caller},
		Fh:       rdPlusFh,
		Offset:   2,
		Size:     uint32(len(bigBuf)),
	}, bigList); st != gofuse.OK {
		t.Fatalf("replay ReadDirPlus = %v", st)
	}

	// Inode for appended.txt must keep coherent Size=6 (never clobbered to 3).
	ae, ok := f.inodes.GetEntry(appOut.NodeId)
	if !ok || ae.Size != 6 {
		t.Fatalf("appended.txt inode after stale ReadDirPlus replay = (ok=%v size=%d rev=%d), want size 6", ok, ae.Size, ae.Revision)
	}
	// Inode for locked.txt must keep Mode 0000 (never restored to 0644).
	le, ok := f.inodes.GetEntry(lockOut.NodeId)
	if !ok || !le.HasMode || le.Mode&0o777 != 0o000 {
		t.Fatalf("locked.txt inode after stale ReadDirPlus replay = (ok=%v hasMode=%v mode=%o), want 0000", ok, le.HasMode, le.Mode&0o777)
	}

	// Replay the second untouched stale snapshot via plain ReadDir.
	plainList := gofuse.NewDirEntryList(make([]byte, 64<<10), 2)
	if st := f.ReadDir(nil, &gofuse.ReadIn{
		InHeader: gofuse.InHeader{NodeId: dirOut.NodeId, Caller: caller},
		Fh:       rdPlainFh,
		Offset:   2,
		Size:     64 << 10,
	}, plainList); st != gofuse.OK {
		t.Fatalf("replay ReadDir = %v", st)
	}
	if ae2, ok := f.inodes.GetEntry(appOut.NodeId); !ok || ae2.Size != 6 {
		t.Fatalf("appended.txt inode after stale ReadDir replay = (ok=%v size=%d rev=%d), want size 6", ok, ae2.Size, ae2.Revision)
	}
	if le2, ok := f.inodes.GetEntry(lockOut.NodeId); !ok || !le2.HasMode || le2.Mode&0o777 != 0o000 {
		t.Fatalf("locked.txt inode after stale ReadDir replay = (ok=%v hasMode=%v mode=%o), want 0000", ok, le2.HasMode, le2.Mode&0o777)
	}

	// Evict ONLY the read cache (leaving inode Revision/Size intact) so the
	// cold read-only Open exercises the restored OpenAttr.Size fast path.
	for _, h := range f.chain.Handlers() {
		if inv, ok := h.(interface{ Invalidate(string) }); ok {
			inv.Invalidate("/snap/appended.txt")
		}
	}
	openReadRelease(t, f, appOut.NodeId, []byte("OLDXYZ"))
}

// TestClassicCacheInvalidatedOnRemoteReplacementAndUnverified verifies that
// SSE EventInvalidated and EventUnverified clear cached classic-layout entries
// and cached inode revisions so the next Open re-probes the server.
func TestClassicCacheInvalidatedOnRemoteReplacementAndUnverified(t *testing.T) {
	b := testbackend.NewBackend()
	payload := bytes.Repeat([]byte("C"), 64*1024)
	b.Seed("/evolve.bin", payload)

	rt, counts := newDefaultStackTestRuntime(t, b, 0)
	f := rt.fs

	var lout gofuse.EntryOut
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: 1, Caller: testCaller()}, "evolve.bin", &lout); st != gofuse.OK {
		t.Fatalf("Lookup = %v", st)
	}
	// Warm open hits classic cache with 0 HEADs.
	counts.reset()
	openReadRelease(t, f, lout.NodeId, payload)
	if counts.heads.Load() != 0 {
		t.Fatalf("warm open HEADs = %d, want 0", counts.heads.Load())
	}

	// Remote invalidation clears both inode cached revision and extent classic
	// cache so a racing Open before Lookup/GetAttr must re-probe the server.
	f.events.Emit(fs.Event{Kind: fs.EventInvalidated, Path: "/evolve.bin"})
	counts.reset()
	openReadRelease(t, f, lout.NodeId, payload)
	if counts.heads.Load() == 0 {
		t.Fatal("Open after EventInvalidated skipped remote HEAD probe")
	}

	// Re-establish cached revision via Lookup, then emit EventUnverified.
	var lout2 gofuse.EntryOut
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: 1, Caller: testCaller()}, "evolve.bin", &lout2); st != gofuse.OK {
		t.Fatalf("Lookup2 = %v", st)
	}
	f.events.Emit(fs.Event{Kind: fs.EventUnverified, Path: "/"})
	counts.reset()
	openReadRelease(t, f, lout2.NodeId, payload)
	if counts.heads.Load() == 0 {
		t.Fatal("Open after EventUnverified skipped remote HEAD probe")
	}
}

// TestListingSnapshotInitialSeqZeroEventInvalidatedAndZeroSizeTruncate covers:
//  1. A first root listing taken before any lookup/mutation captures a non-zero
//     sequence so a subsequent chmod(0000) is never clobbered by replaying it.
//  2. EventInvalidated clearing an inode's revision prevents an earlier
//     directory snapshot from restoring the pre-invalidation revision or size.
//  3. A fresh listing carrying a strictly newer revision with size 0 (remote
//     truncate) adopts size 0 instead of keeping the old positive size.
func TestListingSnapshotInitialSeqZeroEventInvalidatedAndZeroSizeTruncate(t *testing.T) {
	b := testbackend.NewBackend()
	b.Seed("/secret.txt", []byte("topsecret"))
	b.Seed("/trunc.txt", []byte("abcdef"))
	rt, _ := newDefaultStackTestRuntime(t, b, 0)
	f := rt.fs

	// 1. Capture root directory snapshot BEFORE any lookup or mutation on f.
	// Using a 128-byte buffer at offset 0 loads the snapshot while only emitting
	// "." and "..", leaving /secret.txt and /trunc.txt unresolved in the handle.
	var openDirOut gofuse.OpenOut
	if st := f.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: 1, Caller: testCaller()}}, &openDirOut); st != gofuse.OK {
		t.Fatalf("OpenDir(/) = %v", st)
	}
	defer f.ReleaseDir(&gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: 1, Caller: testCaller()}, Fh: openDirOut.Fh})
	if f.inodes.CurrentMetaSeq() == 0 {
		t.Fatal("initial CurrentMetaSeq() = 0, want > 0 so first root snapshot is fenceable")
	}
	tinyBuf := make([]byte, 128)
	tinyList := gofuse.NewDirEntryList(tinyBuf, 0)
	if st := f.ReadDirPlus(nil, &gofuse.ReadIn{
		InHeader: gofuse.InHeader{NodeId: 1, Caller: testCaller()},
		Fh:       openDirOut.Fh,
		Offset:   0,
		Size:     uint32(len(tinyBuf)),
	}, tinyList); st != gofuse.OK {
		t.Fatalf("initial partial ReadDirPlus(/) = %v", st)
	}

	// Now Lookup /secret.txt and chmod(0000) AFTER the snapshot was captured.
	var secOut gofuse.EntryOut
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: 1, Caller: testCaller()}, "secret.txt", &secOut); st != gofuse.OK {
		t.Fatalf("Lookup(/secret.txt) = %v", st)
	}
	var setOut gofuse.AttrOut
	if st := f.SetAttr(nil, &gofuse.SetAttrIn{
		SetAttrInCommon: gofuse.SetAttrInCommon{
			InHeader: gofuse.InHeader{NodeId: secOut.NodeId, Caller: testCaller()},
			Valid:    gofuse.FATTR_MODE,
			Mode:     0,
		},
	}, &setOut); st != gofuse.OK {
		t.Fatalf("SetAttr(0000) = %v", st)
	}

	// Also Lookup /trunc.txt and then emit EventInvalidated (clearing Revision to 0).
	var trOut gofuse.EntryOut
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: 1, Caller: testCaller()}, "trunc.txt", &trOut); st != gofuse.OK {
		t.Fatalf("Lookup(/trunc.txt) = %v", st)
	}
	f.events.Emit(fs.Event{Kind: fs.EventInvalidated, Path: "/trunc.txt"})

	// Replaying the pre-lookup / pre-invalidation snapshot from offset 2 must
	// neither restore mode 0644 on /secret.txt nor restore the invalidated
	// revision on /trunc.txt.
	dl := gofuse.NewDirEntryList(make([]byte, 64<<10), 2)
	if st := f.ReadDirPlus(nil, &gofuse.ReadIn{
		InHeader: gofuse.InHeader{NodeId: 1, Caller: testCaller()},
		Fh:       openDirOut.Fh,
		Offset:   2,
		Size:     64 << 10,
	}, dl); st != gofuse.OK {
		t.Fatalf("ReadDirPlus replay = %v", st)
	}
	if e, ok := f.inodes.GetEntry(secOut.NodeId); !ok || !e.HasMode || e.Mode&0o777 != 0 {
		t.Errorf("replayed initial root snapshot clobbered chmod(0000): ok=%v entry=%+v", ok, e)
	}
	if e, ok := f.inodes.GetEntry(trOut.NodeId); !ok || e.Revision != 0 {
		t.Errorf("replayed pre-invalidation snapshot restored Revision on /trunc.txt: ok=%v rev=%d", ok, e.Revision)
	}

	// 3. A fresh listing carrying a strictly newer revision with size 0 adopts size 0.
	ino, size, rev, _, _ := f.inodes.EnsureInodeFromListing("/zero.txt", &fs.Attr{
		Kind: fs.KindFile, Size: 6, Rev: 4, Mode: 0o644,
	}, f.inodes.CurrentMetaSeq())
	if ino == 0 || size != 6 || rev != 4 {
		t.Fatalf("initial /zero.txt = (ino=%d size=%d rev=%d), want (nonzero, 6, 4)", ino, size, rev)
	}
	_, size2, rev2, _, _ := f.inodes.EnsureInodeFromListing("/zero.txt", &fs.Attr{
		Kind: fs.KindFile, Size: 0, Rev: 5, Mode: 0o644,
	}, f.inodes.CurrentMetaSeq())
	if size2 != 0 || rev2 != 5 {
		t.Errorf("truncated /zero.txt from newer rev listing = (size=%d rev=%d), want (0, 5)", size2, rev2)
	}
}

// TestEnsureInodeFromListingAdoptsZeroSizeAfterInvalidateRevision verifies that
// after InvalidateRevision clears Revision to 0 (leaving the pre-truncate
// positive size), a fresh post-invalidation listing row with (rev=5, size=0)
// adopts size 0 instead of preserving the pre-truncate positive size, while a
// pre-invalidation snapshot is still rejected.
func TestEnsureInodeFromListingAdoptsZeroSizeAfterInvalidateRevision(t *testing.T) {
	inodes := NewInodeToPath()
	ino, size, rev, _, _ := inodes.EnsureInodeFromListing("/trunc-inv.txt", &fs.Attr{
		Kind: fs.KindFile, Size: 6, Rev: 4, Mode: 0o644,
	}, inodes.CurrentMetaSeq())
	if ino == 0 || size != 6 || rev != 4 {
		t.Fatalf("initial = (ino=%d size=%d rev=%d), want (nonzero, 6, 4)", ino, size, rev)
	}

	preInvSeq := inodes.CurrentMetaSeq()
	inodes.InvalidateRevision(ino)

	// Stale pre-invalidation snapshot must not restore rev=4.
	_, staleSize, staleRev, _, _ := inodes.EnsureInodeFromListing("/trunc-inv.txt", &fs.Attr{
		Kind: fs.KindFile, Size: 6, Rev: 4, Mode: 0o644,
	}, preInvSeq)
	if staleRev != 0 || staleSize != 6 {
		t.Errorf("pre-invalidation replay = (size=%d rev=%d), want (6, 0)", staleSize, staleRev)
	}

	// Fresh post-invalidation listing carrying remote truncate (rev=5, size=0)
	// must adopt size=0 and rev=5.
	_, freshSize, freshRev, _, _ := inodes.EnsureInodeFromListing("/trunc-inv.txt", &fs.Attr{
		Kind: fs.KindFile, Size: 0, Rev: 5, Mode: 0o644,
	}, inodes.CurrentMetaSeq())
	if freshSize != 0 || freshRev != 5 {
		t.Errorf("post-invalidation truncate listing = (size=%d rev=%d), want (0, 5)", freshSize, freshRev)
	}
}

type openFallbackProbeHandler struct {
	onGetAttr func(ctx context.Context, op *fs.Op) (fs.Result, error)
	onCreate  func(ctx context.Context, op *fs.Op) (fs.Result, error)
}

func (h *openFallbackProbeHandler) Name() string { return "open-fallback-probe" }
func (h *openFallbackProbeHandler) Do(ctx context.Context, op *fs.Op, next fs.Next) (fs.Result, error) {
	if op.Kind == fs.OpGetAttr && h.onGetAttr != nil {
		return h.onGetAttr(ctx, op)
	}
	if op.Kind == fs.OpCreate && h.onCreate != nil {
		return h.onCreate(ctx, op)
	}
	return next(ctx, op)
}

type noopProbeHandle struct{}

func (noopProbeHandle) Read(context.Context, int64, []byte) (int, error) { return 0, nil }
func (noopProbeHandle) Write(context.Context, int64, []byte) error       { return nil }
func (noopProbeHandle) Sync(context.Context) error                       { return nil }
func (noopProbeHandle) Flush(context.Context) error                      { return nil }
func (noopProbeHandle) Release(context.Context) error                    { return nil }

// TestFallbackOpenGetAttrRejectsStaleSizeAfterConcurrentLanding verifies that
// FS.Open's mode-less fallback OpGetAttr applies size and revision atomically:
// when a concurrent local landing advances the inode to (rev=5, size=6) before
// the fallback GetAttr returns stale (rev=4, size=3), Open preserves coherent
// (rev=5, size=6) instead of pairing rev=5 with size=3 on OpenAttr.
func TestFallbackOpenGetAttrRejectsStaleSizeAfterConcurrentLanding(t *testing.T) {
	bus := fs.NewEventBus()
	var seenOpenAttr *fs.Attr
	var f *FS
	probe := &openFallbackProbeHandler{
		onGetAttr: func(_ context.Context, _ *fs.Op) (fs.Result, error) {
			// Concurrent local append lands (rev=5, size=6) while fallback
			// OpGetAttr is still returning pre-landing (rev=4, size=3).
			bus.Emit(fs.Event{Kind: fs.EventLanded, Path: "/ml.txt", Rev: 5, Size: 6, HasSize: true})
			return fs.Result{Attr: &fs.Attr{Kind: fs.KindFile, Mode: 0o644, Size: 3, Rev: 4}}, nil
		},
		onCreate: func(_ context.Context, op *fs.Op) (fs.Result, error) {
			if op.OpenAttr != nil {
				cp := *op.OpenAttr
				seenOpenAttr = &cp
			}
			return fs.Result{Handle: noopProbeHandle{}}, nil
		},
	}
	var err error
	f, err = New(Options{
		Extensions:         []fs.Handler{probe},
		Events:             bus,
		DefaultPermissions: false,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	// Seed a mode-less inode (HasMode == false) at (rev=4, size=3).
	ino := f.inodes.EnsureInode("/ml.txt", false, 3, time.Now())
	f.inodes.UpdateRevision(ino, 4)

	var out gofuse.OpenOut
	if st := f.Open(nil, &gofuse.OpenIn{
		InHeader: gofuse.InHeader{NodeId: ino, Caller: testCaller()},
		Flags:    uint32(syscall.O_RDONLY),
	}, &out); st != gofuse.OK {
		t.Fatalf("Open = %v", st)
	}
	defer f.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: ino, Caller: testCaller()}, Fh: out.Fh})

	if seenOpenAttr == nil || seenOpenAttr.Rev != 5 || seenOpenAttr.Size != 6 {
		t.Errorf("OpenAttr = %+v, want coherent (Rev=5, Size=6)", seenOpenAttr)
	}
	if entry, ok := f.inodes.GetEntry(ino); !ok || entry.Revision != 5 || entry.Size != 6 || !entry.HasMode {
		t.Errorf("inode after fallback Open = (ok=%v rev=%d size=%d hasMode=%v), want (true, 5, 6, true)",
			ok, entry.Revision, entry.Size, entry.HasMode)
	}
}

// TestClassicCacheDisabledWithoutForeignInvalidationCoverage verifies that
// mounts without foreign-change invalidation coverage (no sse extension and
// no pinned layer view) do not enable classic-layout open-skips, so opens
// continue probing the server instead of trusting stale classic entries.
func TestClassicCacheDisabledWithoutForeignInvalidationCoverage(t *testing.T) {
	b := testbackend.NewBackend()
	payload := bytes.Repeat([]byte("N"), 64*1024)
	b.Seed("/no-sse.bin", payload)
	var heads atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/v1/status" && r.Method == http.MethodGet:
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status":           "ok",
				"max_upload_bytes": 1 << 30,
				"inline_threshold": 50000,
				"storage_capabilities": map[string]any{
					"extent_content_layout_v2": true,
				},
			})
			return
		case r.Method == http.MethodHead && r.URL.Path == "/v1/fs/no-sse.bin":
			heads.Add(1)
		}
		b.ServeHTTP(w, r)
	}))
	t.Cleanup(ts.Close)

	cl := client.New(ts.URL, "")
	rt, err := buildViewRuntime(MountConfig{
		Server:              ts.URL,
		MountPoint:          t.TempDir(),
		CacheDir:            t.TempDir(),
		Extensions:          []string{"core", "writeback", "extent", "cache"},
		WritePolicy:         "writeback",
		SyncMode:            "strict",
		WriteCacheFreeRatio: -1,
		DiskReadCacheSize:   0,
		ExtentCacheSize:     0,
		DefaultOwner:        &Owner{UID: 1000, GID: 1000},
	}, cl, "/", "test-actor", mountstate.SwitchBinding{}, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("buildViewRuntime: %v", err)
	}
	t.Cleanup(func() { _ = rt.stop(context.Background()) })
	f := rt.fs

	var lout gofuse.EntryOut
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: 1, Caller: testCaller()}, "no-sse.bin", &lout); st != gofuse.OK {
		t.Fatalf("Lookup = %v", st)
	}
	heads.Store(0)
	openReadRelease(t, f, lout.NodeId, payload)
	if got := heads.Load(); got == 0 {
		t.Errorf("first Open without SSE skipped remote HEAD probe (HEADs=%d)", got)
	}
	heads.Store(0)
	openReadRelease(t, f, lout.NodeId, payload)
	if got := heads.Load(); got == 0 {
		t.Errorf("second Open without SSE skipped remote HEAD probe (HEADs=%d)", got)
	}
}

// TestExtentInodeAcceptedShrinkInFallbackOpenAndPostInvalidationListing
// verifies that authoritative shrinking observations (both FS.Open's fallback
// OpGetAttr and post-invalidation EnsureInodeFromListing zero-length truncates)
// update size atomically with revision on extent-backed inodes (ExtentIno != 0)
// as well as classic inodes.
func TestExtentInodeAcceptedShrinkInFallbackOpenAndPostInvalidationListing(t *testing.T) {
	t.Run("fallback-open-shrink-extent-inode", func(t *testing.T) {
		var seenOpenAttr *fs.Attr
		probe := &openFallbackProbeHandler{
			onGetAttr: func(_ context.Context, _ *fs.Op) (fs.Result, error) {
				return fs.Result{Attr: &fs.Attr{
					Kind:      fs.KindFile,
					Mode:      0o644,
					Size:      3,
					Rev:       5,
					ExtentIno: 42,
				}}, nil
			},
			onCreate: func(_ context.Context, op *fs.Op) (fs.Result, error) {
				if op.OpenAttr != nil {
					cp := *op.OpenAttr
					seenOpenAttr = &cp
				}
				return fs.Result{Handle: noopProbeHandle{}}, nil
			},
		}
		f, err := New(Options{
			Extensions:         []fs.Handler{probe},
			Events:             fs.NewEventBus(),
			DefaultPermissions: false,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}

		// Clean, mode-less extent inode at (rev=4, size=6, ExtentIno=42).
		ino := f.inodes.EnsureInode("/ext.bin", false, 6, time.Now())
		f.inodes.UpdateRevision(ino, 4)
		f.inodes.SetExtentIno(ino, 42)

		var out gofuse.OpenOut
		if st := f.Open(nil, &gofuse.OpenIn{
			InHeader: gofuse.InHeader{NodeId: ino, Caller: testCaller()},
			Flags:    uint32(syscall.O_RDONLY),
		}, &out); st != gofuse.OK {
			t.Fatalf("Open = %v", st)
		}
		defer f.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: ino, Caller: testCaller()}, Fh: out.Fh})

		if seenOpenAttr == nil || seenOpenAttr.Rev != 5 || seenOpenAttr.Size != 3 {
			t.Errorf("OpenAttr for shrunk extent inode = %+v, want (Rev=5, Size=3)", seenOpenAttr)
		}
		if entry, ok := f.inodes.GetEntry(ino); !ok || entry.Revision != 5 || entry.Size != 3 {
			t.Errorf("extent inode after fallback Open shrink = (ok=%v rev=%d size=%d), want (true, 5, 3)",
				ok, entry.Revision, entry.Size)
		}
	})

	t.Run("post-invalidation-zero-truncate-extent-inode", func(t *testing.T) {
		inodes := NewInodeToPath()
		ino, size, rev, _, _ := inodes.EnsureInodeFromListing("/ext-trunc.bin", &fs.Attr{
			Kind: fs.KindFile, Size: 6, Rev: 4, Mode: 0o644, ExtentIno: 42,
		}, inodes.CurrentMetaSeq())
		if ino == 0 || size != 6 || rev != 4 {
			t.Fatalf("initial extent inode = (ino=%d size=%d rev=%d), want (nonzero, 6, 4)", ino, size, rev)
		}

		// Lagging same-rev size=0 listing must still preserve live extent size=6.
		_, lagSize, lagRev, _, _ := inodes.EnsureInodeFromListing("/ext-trunc.bin", &fs.Attr{
			Kind: fs.KindFile, Size: 0, Rev: 4, Mode: 0o644, ExtentIno: 42,
		}, inodes.CurrentMetaSeq())
		if lagSize != 6 || lagRev != 4 {
			t.Errorf("lagging same-rev extent listing = (size=%d rev=%d), want (6, 4)", lagSize, lagRev)
		}

		// After InvalidateRevision, a fresh post-invalidation (rev=5, size=0)
		// listing must adopt size=0 and rev=5 on the extent inode too.
		inodes.InvalidateRevision(ino)
		_, truncSize, truncRev, _, _ := inodes.EnsureInodeFromListing("/ext-trunc.bin", &fs.Attr{
			Kind: fs.KindFile, Size: 0, Rev: 5, Mode: 0o644, ExtentIno: 42,
		}, inodes.CurrentMetaSeq())
		if truncSize != 0 || truncRev != 5 {
			t.Errorf("post-invalidation zero-truncate extent listing = (size=%d rev=%d), want (0, 5)", truncSize, truncRev)
		}
	})

	t.Run("local-growth-after-listing-snapshot-not-shrunk-by-newer-rev-row", func(t *testing.T) {
		inodes := NewInodeToPath()
		ino, _, _, _, _ := inodes.EnsureInodeFromListing("/ext-grow.bin", &fs.Attr{
			Kind: fs.KindFile, Size: 6, Rev: 4, Mode: 0o644, ExtentIno: 42,
		}, inodes.CurrentMetaSeq())

		// Listing snapshot captured before a local write raised size from 6 to 9.
		snapSeq := inodes.CurrentMetaSeq()
		inodes.UpdateSize(ino, 9)

		_, gotSize, _, _, _ := inodes.EnsureInodeFromListing("/ext-grow.bin", &fs.Attr{
			Kind: fs.KindFile, Size: 6, Rev: 5, Mode: 0o644, ExtentIno: 42,
		}, snapSeq)
		if gotSize != 9 {
			t.Errorf("listing row with newer rev shrunk post-snapshot local write size: got %d, want 9", gotSize)
		}
	})
}

// TestSSEClassicCacheStaysUnverifiedUntilFirstCatchup verifies that an
// SSE-backed mount keeps its classic-layout open-skip cache unverified until
// the first SSE catch-up heartbeat emits EventVerified: while the initial
// /v1/events response is held open before catch-up, opens continue probing the
// server; after catch-up completes, warm opens take the classic shortcut.
func TestSSEClassicCacheStaysUnverifiedUntilFirstCatchup(t *testing.T) {
	b := testbackend.NewBackend()
	payload := bytes.Repeat([]byte("S"), 64*1024)
	b.Seed("/catchup.bin", payload)

	var heads atomic.Int32
	sseConnected := make(chan struct{})
	releaseCatchup := make(chan struct{})
	var connOnce, relOnce sync.Once
	release := func() { relOnce.Do(func() { close(releaseCatchup) }) }

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/v1/status" && r.Method == http.MethodGet:
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status":           "ok",
				"max_upload_bytes": 1 << 30,
				"inline_threshold": 50000,
				"storage_capabilities": map[string]any{
					"extent_content_layout_v2": true,
				},
			})
			return
		case r.URL.Path == "/v1/events" && r.Method == http.MethodGet:
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
			connOnce.Do(func() { close(sseConnected) })
			select {
			case <-releaseCatchup:
				_, _ = w.Write([]byte("event: heartbeat\ndata: {\"seq\":1}\n\n"))
				if fl, ok := w.(http.Flusher); ok {
					fl.Flush()
				}
				<-r.Context().Done()
			case <-r.Context().Done():
			}
			return
		case r.Method == http.MethodHead && r.URL.Path == "/v1/fs/catchup.bin":
			heads.Add(1)
		}
		b.ServeHTTP(w, r)
	}))
	t.Cleanup(ts.Close)
	t.Cleanup(release)

	cl := client.New(ts.URL, "")
	rt, err := buildViewRuntime(MountConfig{
		Server:              ts.URL,
		MountPoint:          t.TempDir(),
		CacheDir:            t.TempDir(),
		Extensions:          []string{"core", "writeback", "extent", "cache", "sse"},
		WritePolicy:         "writeback",
		SyncMode:            "strict",
		WriteCacheFreeRatio: -1,
		DiskReadCacheSize:   0,
		ExtentCacheSize:     0,
		DefaultOwner:        &Owner{UID: 1000, GID: 1000},
	}, cl, "/", "test-actor", mountstate.SwitchBinding{}, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("buildViewRuntime: %v", err)
	}
	t.Cleanup(func() { _ = rt.stop(context.Background()) })

	var classicVerifier interface{ ClassicVerified() bool }
	for _, h := range rt.fs.chain.Handlers() {
		if cv, ok := h.(interface{ ClassicVerified() bool }); ok {
			classicVerifier = cv
			break
		}
	}
	if classicVerifier == nil {
		t.Fatal("extent handler missing ClassicVerified probe")
	}
	if err := rt.fs.chain.Start(context.Background()); err != nil {
		t.Fatalf("rt.fs.chain.Start: %v", err)
	}
	select {
	case <-sseConnected:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for SSE stream connection")
	}

	if classicVerifier.ClassicVerified() {
		t.Errorf("ClassicVerified() = true before first SSE catch-up, want false")
	}
	f := rt.fs
	var lout gofuse.EntryOut
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: 1, Caller: testCaller()}, "catchup.bin", &lout); st != gofuse.OK {
		t.Fatalf("Lookup before catch-up = %v", st)
	}
	// Before the first SSE catch-up heartbeat arrives, classic cache must stay
	// unverified so Open continues probing the server.
	heads.Store(0)
	openReadRelease(t, f, lout.NodeId, payload)
	if got := heads.Load(); got == 0 {
		t.Errorf("Open before first SSE catch-up skipped remote HEAD (HEADs=%d)", got)
	}

	// Release the first catch-up heartbeat and wait for ClassicVerified().
	release()
	deadline := time.Now().Add(3 * time.Second)
	for !classicVerifier.ClassicVerified() {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for ClassicVerified() after initial SSE catch-up")
		}
		time.Sleep(10 * time.Millisecond)
	}

	// After initial catch-up, first Open seeds classic cache and second skips HEAD.
	heads.Store(0)
	openReadRelease(t, f, lout.NodeId, payload)
	heads.Store(0)
	openReadRelease(t, f, lout.NodeId, payload)
	if got := heads.Load(); got != 0 {
		t.Errorf("warm Open after initial SSE catch-up HEADs = %d, want 0", got)
	}
}
