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
		case r.Method == http.MethodGet && r.URL.Path != "/v1/events":
			counts.gets.Add(1)
		case r.Method == http.MethodPost && r.URL.Query().Has("create"):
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
		Extensions:             []string{"core", "writeback", "xattr", "specials", "extent", "renameguard", "cache"},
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

// TestExclusiveCreateInSessionDirUsesPendingNewAndBatchWrite tests Plan B1 on
// the full default FUSE stack (the cp -r O_CREAT|O_EXCL pattern).
func TestExclusiveCreateInSessionDirUsesPendingNewAndBatchWrite(t *testing.T) {
	b := testbackend.NewBackend()
	b.SeedDir("/preexisting", 0o755)
	b.Seed("/preexisting/exists.txt", []byte("old"))

	rt, counts := newDefaultStackTestRuntime(t, b, 20*time.Millisecond)
	f := rt.fs

	// 1. mkdir /copied (marks session-created directory).
	var mkdirOut gofuse.EntryOut
	if st := f.Mkdir(nil, &gofuse.MkdirIn{
		InHeader: gofuse.InHeader{NodeId: 1, Caller: testCaller()},
		Mode:     0o755,
	}, "copied", &mkdirOut); st != gofuse.OK {
		t.Fatalf("Mkdir /copied = %v", st)
	}

	// 2. cp -r pattern: O_WRONLY|O_CREAT|O_EXCL for 6 ordinary files.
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
			Flags:    uint32(syscall.O_WRONLY | syscall.O_CREAT | syscall.O_EXCL),
			Mode:     0o644,
		}, name, &cout); st != gofuse.OK {
			t.Fatalf("Create(%s) = %v", name, st)
		}
		// Duplicate O_EXCL while live/unlanded must fail with EEXIST locally.
		if i == 0 {
			var dupOut gofuse.CreateOut
			if st := f.Create(nil, &gofuse.CreateIn{
				InHeader: gofuse.InHeader{NodeId: mkdirOut.NodeId, Caller: testCaller()},
				Flags:    uint32(syscall.O_WRONLY | syscall.O_CREAT | syscall.O_EXCL),
				Mode:     0o644,
			}, name, &dupOut); st != gofuse.Status(syscall.EEXIST) {
				t.Fatalf("duplicate unlanded O_EXCL = %v, want EEXIST", st)
			}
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
		t.Fatalf("session-dir O_EXCL creates traffic: HEAD=%d POST?create=%d, want 0/0",
			counts.heads.Load(), counts.postCreates.Load())
	}

	// Wait for background uploads to settle.
	deadline := time.Now().Add(5 * time.Second)
	for {
		allLanded := true
		for i := range 6 {
			p := fmt.Sprintf("/copied/f%d.txt", i)
			if node, ok := b.Node(p); !ok || string(node.Data) != fmt.Sprintf("payload-%d", i) {
				allLanded = false
				break
			}
		}
		if allLanded {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for copied files to upload")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if counts.batchWrite.Load() == 0 {
		t.Fatalf("expected batch-write to be used for session-dir O_EXCL uploads (batchWrite=%d, puts=%d)",
			counts.batchWrite.Load(), counts.puts.Load())
	}

	// 3. Duplicate O_EXCL AFTER landing still returns EEXIST.
	var dupLanded gofuse.CreateOut
	if st := f.Create(nil, &gofuse.CreateIn{
		InHeader: gofuse.InHeader{NodeId: mkdirOut.NodeId, Caller: testCaller()},
		Flags:    uint32(syscall.O_WRONLY | syscall.O_CREAT | syscall.O_EXCL),
		Mode:     0o644,
	}, "f0.txt", &dupLanded); st != gofuse.Status(syscall.EEXIST) {
		t.Fatalf("duplicate landed O_EXCL = %v, want EEXIST", st)
	}

	// 4. *.lock inside session-created dir MUST still arbitrate synchronously on server.
	b.Seed("/copied/index.lock", []byte("held"))
	counts.reset()
	var lockOut gofuse.CreateOut
	if st := f.Create(nil, &gofuse.CreateIn{
		InHeader: gofuse.InHeader{NodeId: mkdirOut.NodeId, Caller: testCaller()},
		Flags:    uint32(syscall.O_WRONLY | syscall.O_CREAT | syscall.O_EXCL),
		Mode:     0o644,
	}, "index.lock", &lockOut); st != gofuse.Status(syscall.EEXIST) {
		t.Fatalf("O_EXCL /copied/index.lock = %v, want EEXIST", st)
	}
	if counts.postCreates.Load() != 1 {
		t.Fatalf("lockfile POST ?create count = %d, want 1", counts.postCreates.Load())
	}

	// 5. Pre-existing directory MUST still arbitrate synchronously on server.
	var preDirOut gofuse.EntryOut
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: 1, Caller: testCaller()}, "preexisting", &preDirOut); st != gofuse.OK {
		t.Fatalf("Lookup /preexisting = %v", st)
	}
	counts.reset()
	var preOut gofuse.CreateOut
	if st := f.Create(nil, &gofuse.CreateIn{
		InHeader: gofuse.InHeader{NodeId: preDirOut.NodeId, Caller: testCaller()},
		Flags:    uint32(syscall.O_WRONLY | syscall.O_CREAT | syscall.O_EXCL),
		Mode:     0o644,
	}, "exists.txt", &preOut); st != gofuse.Status(syscall.EEXIST) {
		t.Fatalf("O_EXCL /preexisting/exists.txt = %v, want EEXIST", st)
	}
	if counts.postCreates.Load() != 1 {
		t.Fatalf("pre-existing dir POST ?create count = %d, want 1", counts.postCreates.Load())
	}

	// 6. SSE invalidation revokes session-created dir deferral.
	b.Seed("/copied/foreign.txt", []byte("other-mount"))
	f.events.Emit(fs.Event{Kind: fs.EventInvalidated, Path: "/copied/foreign.txt"})
	counts.reset()
	var foreignOut gofuse.CreateOut
	if st := f.Create(nil, &gofuse.CreateIn{
		InHeader: gofuse.InHeader{NodeId: mkdirOut.NodeId, Caller: testCaller()},
		Flags:    uint32(syscall.O_WRONLY | syscall.O_CREAT | syscall.O_EXCL),
		Mode:     0o644,
	}, "foreign.txt", &foreignOut); st != gofuse.Status(syscall.EEXIST) {
		t.Fatalf("O_EXCL after SSE invalidation = %v, want EEXIST", st)
	}
	if counts.postCreates.Load() != 1 {
		t.Fatalf("post-SSE-invalidation POST ?create count = %d, want 1", counts.postCreates.Load())
	}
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
