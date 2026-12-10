package fuse

import (
	"context"
	"encoding/json"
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

func newExclusiveTestRuntime(t *testing.T, b *testbackend.Backend, batchWindow time.Duration) (*mountRuntime, *httpTrafficCounters, *atomic.Int32) {
	t.Helper()
	counts := &httpTrafficCounters{}
	var sseHits atomic.Int32
	var bwMu sync.Mutex
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/v1/events":
			sseHits.Add(1)
			http.Error(w, "SSE should not connect in --exclusive mode", http.StatusForbidden)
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
		case r.Method == http.MethodGet:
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
		Extensions:             []string{"core", "sse", "writeback", "xattr", "specials", "extent", "renameguard", "cache"},
		WritePolicy:            "writeback",
		SyncMode:               "strict",
		Exclusive:              true,
		ReadDirPrefetch:        true,
		WriteCacheFreeRatio:    -1,
		DiskReadCacheSize:      0,
		ExtentCacheSize:        0,
		WriteBackBatchWindow:   batchWindow,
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
	t.Cleanup(func() {
		_ = rt.stop(context.Background())
	})
	return rt, counts, &sseHits
}

type fixedOneSecondHinter struct{}

func (fixedOneSecondHinter) EntryTTLHint(string) (time.Duration, bool) { return time.Second, true }

func TestExclusiveModeTTLsAndNoSSEAndLockCache(t *testing.T) {
	b := testbackend.NewBackend()
	rt, _, sseHits := newExclusiveTestRuntime(t, b, 0)
	f := rt.fs

	if err := f.chain.Start(context.Background()); err != nil {
		t.Fatalf("chain.Start: %v", err)
	}
	if sseHits.Load() != 0 {
		t.Fatalf("SSE requests in --exclusive mode = %d, want 0", sseHits.Load())
	}
	if f.attrTTL != exclusiveCacheTTL || f.entryTTL != exclusiveCacheTTL || f.negEntryTTL != exclusiveCacheTTL {
		t.Fatalf("exclusive TTLs = (attr=%v entry=%v neg=%v), want %v",
			f.attrTTL, f.entryTTL, f.negEntryTTL, exclusiveCacheTTL)
	}

	// Exclusive mode ignores extent ~1s TTL clamp and *.lock entryTTL=0 clamp.
	f.ttlHinters = append(f.ttlHinters, fixedOneSecondHinter{})
	if got := f.attrTTLFor("/big.bin"); got != exclusiveCacheTTL {
		t.Fatalf("attrTTLFor in exclusive = %v, want %v", got, exclusiveCacheTTL)
	}
	if got := f.entryTTLFor("index.lock"); got != exclusiveCacheTTL {
		t.Fatalf("entryTTLFor(index.lock) in exclusive = %v, want %v", got, exclusiveCacheTTL)
	}
	var eo gofuse.EntryOut
	f.fillEntryOut("/repo/.git/index.lock", &fs.Attr{Kind: fs.KindFile, Mode: 0o644, Rev: 1}, false, &eo)
	if eo.EntryValid != uint64(exclusiveCacheTTL/time.Second) {
		t.Fatalf("EntryOut.EntryValid for .lock = %d, want %d", eo.EntryValid, uint64(exclusiveCacheTTL/time.Second))
	}

	// Explicit TTLs win over exclusive defaults.
	attr, entry, dir := resolveKernelTTLDefaultsFor("coding-agent", true, 5*time.Second, 7*time.Second, 9*time.Second)
	if attr != 5*time.Second || entry != 7*time.Second || dir != 9*time.Second {
		t.Fatalf("explicit overrides = (%v, %v, %v), want (5s, 7s, 9s)", attr, entry, dir)
	}
}

func TestExclusiveModeSkipsWriteOpenHeadLockAndAppendProbes(t *testing.T) {
	b := testbackend.NewBackend()
	b.SeedDir("/existing", 0o755)
	b.Seed("/existing/data.txt", []byte("initial-data"))

	rt, counts, _ := newExclusiveTestRuntime(t, b, 100*time.Millisecond)
	f := rt.fs

	// Discover /existing and /existing/data.txt via ReadDirPlus (+ batch-read-small).
	runReadDirPlus(t, f, 1)
	dirIno, ok := f.inodes.GetInode("/existing")
	if !ok {
		t.Fatal("/existing not mapped")
	}
	runReadDirPlus(t, f, dirIno)
	fileIno, ok := f.inodes.GetInode("/existing/data.txt")
	if !ok {
		t.Fatal("/existing/data.txt not mapped")
	}

	// 1. GetAttr on cached listing entry serves from DirCache with 0 HEADs.
	counts.reset()
	var gaOut gofuse.AttrOut
	if st := f.GetAttr(nil, &gofuse.GetAttrIn{InHeader: gofuse.InHeader{NodeId: fileIno, Caller: testCaller()}}, &gaOut); st != gofuse.OK {
		t.Fatalf("GetAttr = %v", st)
	}
	if counts.heads.Load() != 0 {
		t.Fatalf("exclusive GetAttr HEADs = %d, want 0", counts.heads.Load())
	}

	// 2. Writable Open (O_RDWR and O_WRONLY|O_TRUNC) reuses OpenAttr with 0 HEADs.
	counts.reset()
	var rwOut gofuse.OpenOut
	if st := f.Open(nil, &gofuse.OpenIn{
		InHeader: gofuse.InHeader{NodeId: fileIno, Caller: testCaller()},
		Flags:    uint32(syscall.O_RDWR),
	}, &rwOut); st != gofuse.OK {
		t.Fatalf("Open(O_RDWR) = %v", st)
	}
	f.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: fileIno}, Fh: rwOut.Fh})
	if counts.heads.Load() != 0 {
		t.Fatalf("exclusive O_RDWR Open HEADs = %d, want 0", counts.heads.Load())
	}

	// 3. Pre-existing dir: O_CREAT|O_EXCL for BOTH *.lock and ordinary files
	// takes PendingNew + batch-write with 0 HEADs and 0 POST ?create.
	counts.reset()
	for _, name := range []string{"index.lock", "copied1.txt", "copied2.txt"} {
		var lout gofuse.EntryOut
		if st := f.Lookup(nil, &gofuse.InHeader{NodeId: dirIno, Caller: testCaller()}, name, &lout); st != gofuse.ENOENT {
			t.Fatalf("Lookup(%s) = %v, want ENOENT", name, st)
		}
		var cout gofuse.CreateOut
		if st := f.Create(nil, &gofuse.CreateIn{
			InHeader: gofuse.InHeader{NodeId: dirIno, Caller: testCaller()},
			Flags:    uint32(syscall.O_WRONLY | syscall.O_CREAT | syscall.O_EXCL),
			Mode:     0o644,
		}, name, &cout); st != gofuse.OK {
			t.Fatalf("Create(%s) = %v", name, st)
		}
		if _, st := f.Write(nil, &gofuse.WriteIn{InHeader: gofuse.InHeader{NodeId: cout.NodeId, Caller: testCaller()}, Fh: cout.Fh}, []byte("body-"+name)); st != gofuse.OK {
			t.Fatalf("Write(%s) = %v", name, st)
		}
		if st := f.Flush(nil, &gofuse.FlushIn{InHeader: gofuse.InHeader{NodeId: cout.NodeId, Caller: testCaller()}, Fh: cout.Fh}); st != gofuse.OK {
			t.Fatalf("Flush(%s) = %v", name, st)
		}
		f.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: cout.NodeId, Caller: testCaller()}, Fh: cout.Fh})
	}
	// 4. Non-truncating O_CREAT|O_APPEND in pre-existing dir also pays 0 HEADs / 0 POST ?create.
	var appendLookup gofuse.EntryOut
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: dirIno, Caller: testCaller()}, "appended.log", &appendLookup); st != gofuse.ENOENT {
		t.Fatalf("Lookup(appended.log) = %v, want ENOENT", st)
	}
	var appendCreate gofuse.CreateOut
	if st := f.Create(nil, &gofuse.CreateIn{
		InHeader: gofuse.InHeader{NodeId: dirIno, Caller: testCaller()},
		Flags:    uint32(syscall.O_WRONLY | syscall.O_CREAT | syscall.O_APPEND),
		Mode:     0o644,
	}, "appended.log", &appendCreate); st != gofuse.OK {
		t.Fatalf("Create(O_CREAT|O_APPEND) = %v", st)
	}
	if _, st := f.Write(nil, &gofuse.WriteIn{InHeader: gofuse.InHeader{NodeId: appendCreate.NodeId, Caller: testCaller()}, Fh: appendCreate.Fh}, []byte("line1\n")); st != gofuse.OK {
		t.Fatalf("Write(appended.log) = %v", st)
	}
	if st := f.Flush(nil, &gofuse.FlushIn{InHeader: gofuse.InHeader{NodeId: appendCreate.NodeId, Caller: testCaller()}, Fh: appendCreate.Fh}); st != gofuse.OK {
		t.Fatalf("Flush(appended.log) = %v", st)
	}
	f.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: appendCreate.NodeId, Caller: testCaller()}, Fh: appendCreate.Fh})

	if counts.heads.Load() != 0 || counts.postCreates.Load() != 0 {
		t.Fatalf("exclusive pre-existing dir creates: HEAD=%d POST?create=%d, want 0/0",
			counts.heads.Load(), counts.postCreates.Load())
	}

	// 5. O_CREAT|O_EXCL against an existing file in the pre-existing dir still returns EEXIST.
	var dupOut gofuse.CreateOut
	if st := f.Create(nil, &gofuse.CreateIn{
		InHeader: gofuse.InHeader{NodeId: dirIno, Caller: testCaller()},
		Flags:    uint32(syscall.O_WRONLY | syscall.O_CREAT | syscall.O_EXCL),
		Mode:     0o644,
	}, "data.txt", &dupOut); st != gofuse.Status(syscall.EEXIST) {
		t.Fatalf("O_EXCL on existing /existing/data.txt = %v, want EEXIST", st)
	}

	// Wait for all 3 new files to land via background batch-write.
	deadline := time.Now().Add(5 * time.Second)
	wantFiles := map[string]string{
		"/existing/index.lock":   "body-index.lock",
		"/existing/copied1.txt":  "body-copied1.txt",
		"/existing/copied2.txt":  "body-copied2.txt",
		"/existing/appended.log": "line1\n",
	}
	for {
		done := true
		for p, want := range wantFiles {
			if node, ok := b.Node(p); !ok || string(node.Data) != want {
				done = false
				break
			}
		}
		if done {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for exclusive creates to upload")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if counts.batchWrite.Load() == 0 {
		t.Fatalf("expected batch-write for exclusive creates (batchWrite=%d, puts=%d)",
			counts.batchWrite.Load(), counts.puts.Load())
	}
}
