package fuse

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/internal/testbackend"
	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/dircache"
	"github.com/mem9-ai/drive9/pkg/mountstate"
)

type asyncNSTraffic struct {
	heads      atomic.Int64
	lists      atomic.Int64
	puts       atomic.Int64
	batchWrite atomic.Int64
	mkdirs     atomic.Int64
	deletes    atomic.Int64
	renames    atomic.Int64
	chmods     atomic.Int64

	mu        sync.Mutex
	putPaths  []string
	headPaths []string
}

func (c *asyncNSTraffic) reset() {
	c.heads.Store(0)
	c.lists.Store(0)
	c.puts.Store(0)
	c.batchWrite.Store(0)
	c.mkdirs.Store(0)
	c.deletes.Store(0)
	c.renames.Store(0)
	c.chmods.Store(0)
	c.mu.Lock()
	c.putPaths = nil
	c.headPaths = nil
	c.mu.Unlock()
}

func (c *asyncNSTraffic) recordHeadPath(p string) {
	c.mu.Lock()
	c.headPaths = append(c.headPaths, p)
	c.mu.Unlock()
}

func (c *asyncNSTraffic) snapshotHeadPaths() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.headPaths...)
}

func (c *asyncNSTraffic) recordPutPath(p string) {
	c.mu.Lock()
	c.putPaths = append(c.putPaths, p)
	c.mu.Unlock()
}

func (c *asyncNSTraffic) snapshotPutPaths() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.putPaths...)
}

func newExclusiveAsyncNSTestRuntime(
	t *testing.T,
	b *testbackend.Backend,
	flushDebounce time.Duration,
	batchWindow time.Duration,
	hook func(w http.ResponseWriter, r *http.Request) bool,
) (*mountRuntime, *asyncNSTraffic) {
	t.Helper()
	counts := &asyncNSTraffic{}
	var bwMu sync.Mutex
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hook != nil && hook(w, r) {
			return
		}
		switch {
		case r.URL.Path == "/v1/events":
			http.Error(w, "SSE disabled in exclusive mode", http.StatusForbidden)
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
				counts.recordPutPath(it.Path)
				if existing, ok := b.Node(it.Path); ok && it.ExpectedRevision == 0 {
					results = append(results, itemRes{Path: it.Path, Status: http.StatusConflict, Error: "revision conflict"})
					continue
				} else if ok && it.ExpectedRevision > 0 && existing.Rev != it.ExpectedRevision {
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
		Exclusive:              true,
		ReadDirPrefetch:        true,
		WriteCacheFreeRatio:    -1,
		DiskReadCacheSize:      0,
		ExtentCacheSize:        0,
		FlushDebounce:          flushDebounce,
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
	return rt, counts
}

func TestExclusiveAsyncMkdirAndCpRTree(t *testing.T) {
	b := testbackend.NewBackend()
	rt, counts := newExclusiveAsyncNSTestRuntime(t, b, 0, 50*time.Millisecond, nil)
	f := rt.fs
	caller := gofuse.Caller{Owner: gofuse.Owner{Uid: 1000, Gid: 1000}}

	mkdir := func(parent uint64, name string, mode uint32) uint64 {
		t.Helper()
		var out gofuse.EntryOut
		st := f.Mkdir(nil, &gofuse.MkdirIn{
			InHeader: gofuse.InHeader{NodeId: parent, Caller: caller},
			Mode:     mode,
		}, name, &out)
		if st != gofuse.OK {
			t.Fatalf("Mkdir(%d, %q) = %v", parent, name, st)
		}
		return out.NodeId
	}
	writeFile := func(parent uint64, name string, body []byte, mode uint32) {
		t.Helper()
		var out gofuse.CreateOut
		st := f.Create(nil, &gofuse.CreateIn{
			InHeader: gofuse.InHeader{NodeId: parent, Caller: caller},
			Flags:    uint32(syscall.O_CREAT | syscall.O_EXCL | syscall.O_WRONLY),
			Mode:     mode,
		}, name, &out)
		if st != gofuse.OK {
			t.Fatalf("Create(%q) = %v", name, st)
		}
		if _, wst := f.Write(nil, &gofuse.WriteIn{
			InHeader: gofuse.InHeader{NodeId: out.NodeId, Caller: caller},
			Fh:       out.Fh,
		}, body); wst != gofuse.OK {
			t.Fatalf("Write(%q) = %v", name, wst)
		}
		if fst := f.Flush(nil, &gofuse.FlushIn{
			InHeader: gofuse.InHeader{NodeId: out.NodeId, Caller: caller},
			Fh:       out.Fh,
		}); fst != gofuse.OK {
			t.Fatalf("Flush(%q) = %v", name, fst)
		}
		f.Release(nil, &gofuse.ReleaseIn{
			InHeader: gofuse.InHeader{NodeId: out.NodeId, Caller: caller},
			Fh:       out.Fh,
		})
	}

	// Mirror kernel VFS: Lookup before Mkdir establishes negative cache on cold root.
	var preLookup gofuse.EntryOut
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: 1, Caller: caller}, "tree", &preLookup); st != gofuse.ENOENT {
		t.Fatalf("Lookup(/tree) = %v, want ENOENT", st)
	}

	counts.reset()
	treeIno := mkdir(1, "tree", 0o755)
	sub1Ino := mkdir(treeIno, "sub1", 0o700)
	sub2Ino := mkdir(treeIno, "sub2", 0o755)
	emptyIno := mkdir(treeIno, "empty", 0o750)

	// Chmod on a newly created directory updates mode locally (coalesced into
	// the pending mkdir or applied cleanly before drain).
	var attrOut gofuse.AttrOut
	if st := f.SetAttr(nil, &gofuse.SetAttrIn{
		SetAttrInCommon: gofuse.SetAttrInCommon{
			InHeader: gofuse.InHeader{NodeId: emptyIno, Caller: caller},
			Valid:    gofuse.FATTR_MODE,
			Mode:     0o711,
		},
	}, &attrOut); st != gofuse.OK {
		t.Fatalf("SetAttr(/tree/empty, 0711) = %v", st)
	}

	for i := range 4 {
		writeFile(sub1Ino, fmt.Sprintf("a%d.txt", i), []byte(fmt.Sprintf("sub1-%d", i)), 0o644)
		writeFile(sub2Ino, fmt.Sprintf("b%d.txt", i), []byte(fmt.Sprintf("sub2-%d", i)), 0o640)
	}

	if got := counts.heads.Load(); got != 0 {
		t.Fatalf("expected 0 HEADs during cp -r tree creation, got %d", got)
	}

	resp := f.Drain(context.Background())
	if !resp.OK {
		t.Fatalf("Drain failed: %+v", resp)
	}

	for _, check := range []struct {
		path string
		mode uint32
	}{
		{"/tree", 0o755},
		{"/tree/sub1", 0o700},
		{"/tree/sub2", 0o755},
		{"/tree/empty", 0o711},
	} {
		node, ok := b.Node(check.path)
		if !ok || !node.IsDir {
			t.Fatalf("expected remote dir %s after Drain, ok=%v node=%+v", check.path, ok, node)
		}
		if node.Mode&0o777 != check.mode {
			t.Fatalf("remote dir %s mode = %o, want %o", check.path, node.Mode&0o777, check.mode)
		}
	}
	for i := range 4 {
		p1 := fmt.Sprintf("/tree/sub1/a%d.txt", i)
		if n, ok := b.Node(p1); !ok || string(n.Data) != fmt.Sprintf("sub1-%d", i) {
			t.Fatalf("remote %s mismatch: ok=%v", p1, ok)
		}
		p2 := fmt.Sprintf("/tree/sub2/b%d.txt", i)
		if n, ok := b.Node(p2); !ok || string(n.Data) != fmt.Sprintf("sub2-%d", i) || n.Mode&0o777 != 0o640 {
			t.Fatalf("remote %s mismatch: ok=%v node=%+v", p2, ok, n)
		}
	}
	if counts.batchWrite.Load() == 0 {
		t.Fatalf("expected small files to land via batch-write (batchWrite=%d, puts=%d)", counts.batchWrite.Load(), counts.puts.Load())
	}
}

func TestExclusiveTempFileCreateRenameCoalescingAbsentAndOverwrite(t *testing.T) {
	b := testbackend.NewBackend()
	// Use a realistic batch window (150ms) so temp-file writes stay in the
	// batch window when the immediate rename arrives (matching production
	// WriteBackBatchWindow).
	rt, counts := newExclusiveAsyncNSTestRuntime(t, b, 0, 150*time.Millisecond, nil)
	f := rt.fs
	caller := gofuse.Caller{Owner: gofuse.Owner{Uid: 1000, Gid: 1000}}

	var workLookup gofuse.EntryOut
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: 1, Caller: caller}, "work", &workLookup); st != gofuse.ENOENT {
		t.Fatalf("Lookup(/work) = %v, want ENOENT", st)
	}
	var workOut gofuse.EntryOut
	if st := f.Mkdir(nil, &gofuse.MkdirIn{
		InHeader: gofuse.InHeader{NodeId: 1, Caller: caller},
		Mode:     0o755,
	}, "work", &workOut); st != gofuse.OK {
		t.Fatalf("Mkdir(/work) = %v", st)
	}
	workIno := workOut.NodeId

	createWriteClose := func(name string, body []byte, mode uint32) {
		t.Helper()
		var out gofuse.CreateOut
		if st := f.Create(nil, &gofuse.CreateIn{
			InHeader: gofuse.InHeader{NodeId: workIno, Caller: caller},
			Flags:    uint32(syscall.O_CREAT | syscall.O_EXCL | syscall.O_WRONLY),
			Mode:     mode,
		}, name, &out); st != gofuse.OK {
			t.Fatalf("Create(%q) = %v", name, st)
		}
		if _, st := f.Write(nil, &gofuse.WriteIn{
			InHeader: gofuse.InHeader{NodeId: out.NodeId, Caller: caller},
			Fh:       out.Fh,
		}, body); st != gofuse.OK {
			t.Fatalf("Write(%q) = %v", name, st)
		}
		if st := f.Flush(nil, &gofuse.FlushIn{
			InHeader: gofuse.InHeader{NodeId: out.NodeId, Caller: caller},
			Fh:       out.Fh,
		}); st != gofuse.OK {
			t.Fatalf("Flush(%q) = %v", name, st)
		}
		f.Release(nil, &gofuse.ReleaseIn{
			InHeader: gofuse.InHeader{NodeId: out.NodeId, Caller: caller},
			Fh:       out.Fh,
		})
	}

	readFull := func(name string) string {
		t.Helper()
		var lookupOut gofuse.EntryOut
		if st := f.Lookup(nil, &gofuse.InHeader{NodeId: workIno, Caller: caller}, name, &lookupOut); st != gofuse.OK {
			t.Fatalf("Lookup(%q) = %v", name, st)
		}
		var openOut gofuse.OpenOut
		if st := f.Open(nil, &gofuse.OpenIn{
			InHeader: gofuse.InHeader{NodeId: lookupOut.NodeId, Caller: caller},
			Flags:    uint32(syscall.O_RDONLY),
		}, &openOut); st != gofuse.OK {
			t.Fatalf("Open(%q) = %v", name, st)
		}
		buf := make([]byte, 128)
		rr, st := f.Read(nil, &gofuse.ReadIn{
			InHeader: gofuse.InHeader{NodeId: lookupOut.NodeId, Caller: caller},
			Fh:       openOut.Fh,
			Size:     uint32(len(buf)),
		}, buf)
		if st != gofuse.OK {
			t.Fatalf("Read(%q) = %v", name, st)
		}
		data, st := rr.Bytes(buf)
		if st != gofuse.OK {
			t.Fatalf("ReadResult.Bytes(%q) = %v", name, st)
		}
		f.Release(nil, &gofuse.ReleaseIn{
			InHeader: gofuse.InHeader{NodeId: lookupOut.NodeId, Caller: caller},
			Fh:       openOut.Fh,
		})
		return string(data)
	}

	// Subcase A: write out.tmp -> close -> rename onto absent /work/out.
	counts.reset()
	createWriteClose("out.tmp", []byte("payload-a"), 0o600)
	if st := f.Rename(nil, &gofuse.RenameIn{
		InHeader: gofuse.InHeader{NodeId: workIno, Caller: caller},
		Newdir:   workIno,
	}, "out.tmp", "out"); st != gofuse.OK {
		t.Fatalf("Rename(out.tmp -> out) = %v", st)
	}
	if got := readFull("out"); got != "payload-a" {
		t.Fatalf("immediate read of /work/out = %q, want payload-a", got)
	}
	if resp := f.Drain(context.Background()); !resp.OK {
		t.Fatalf("Drain Subcase A failed: %+v", resp)
	}
	if counts.renames.Load() != 0 {
		t.Fatalf("expected 0 POST ?rename for coalesced new-target rename, got %d", counts.renames.Load())
	}
	for _, p := range counts.snapshotPutPaths() {
		if p == "/work/out.tmp" {
			t.Fatalf("temp file /work/out.tmp should never have been uploaded, puts=%v", counts.snapshotPutPaths())
		}
	}
	if _, exists := b.Node("/work/out.tmp"); exists {
		t.Fatalf("/work/out.tmp must not exist remotely")
	}
	if n, ok := b.Node("/work/out"); !ok || string(n.Data) != "payload-a" || n.Mode&0o777 != 0o600 {
		t.Fatalf("remote /work/out = (ok=%v, node=%+v), want payload-a mode 0600", ok, n)
	}

	// Subcase B: atomic replace of existing single-link classic /work/out
	// (the git config.lock -> config pattern).
	counts.reset()
	createWriteClose("out.lock", []byte("payload-b-atomic"), 0o640)
	if st := f.Rename(nil, &gofuse.RenameIn{
		InHeader: gofuse.InHeader{NodeId: workIno, Caller: caller},
		Newdir:   workIno,
	}, "out.lock", "out"); st != gofuse.OK {
		t.Fatalf("Rename(out.lock -> out) = %v", st)
	}
	if got := readFull("out"); got != "payload-b-atomic" {
		t.Fatalf("immediate read of replaced /work/out = %q, want payload-b-atomic", got)
	}
	if resp := f.Drain(context.Background()); !resp.OK {
		t.Fatalf("Drain Subcase B failed: %+v", resp)
	}
	if counts.renames.Load() != 0 {
		t.Fatalf("expected 0 POST ?rename for coalesced classic overwrite rename, got %d", counts.renames.Load())
	}
	if counts.heads.Load() != 0 {
		t.Fatalf("expected 0 HEADs during coalesced classic overwrite rename, got %d", counts.heads.Load())
	}
	for _, p := range counts.snapshotPutPaths() {
		if p == "/work/out.lock" {
			t.Fatalf("temp file /work/out.lock should never have been uploaded, puts=%v", counts.snapshotPutPaths())
		}
	}
	if _, exists := b.Node("/work/out.lock"); exists {
		t.Fatalf("/work/out.lock must not exist remotely")
	}
	if n, ok := b.Node("/work/out"); !ok || string(n.Data) != "payload-b-atomic" || n.Mode&0o777 != 0o640 {
		t.Fatalf("remote /work/out after replace = (ok=%v, node=%+v), want payload-b-atomic mode 0640", ok, n)
	}
}

func TestExclusiveAsyncRmRfBurstAndColdNonEmptyDirGuard(t *testing.T) {
	b := testbackend.NewBackend()
	b.SeedDir("/rmtest", 0o755)
	for i := range 8 {
		b.Seed(fmt.Sprintf("/rmtest/f%d.txt", i), []byte("data"))
	}
	b.SeedDir("/colddir", 0o755)
	b.Seed("/colddir/keep.txt", []byte("stay"))

	// Enforce server-side directory non-empty check for DELETE ?kind=dir.
	hook := func(w http.ResponseWriter, r *http.Request) bool {
		if r.Method == http.MethodDelete && r.URL.Query().Get("kind") == "dir" {
			p := strings.TrimPrefix(r.URL.Path, "/v1/fs")
			prefix := strings.TrimSuffix(p, "/") + "/"
			for k := range b.Snapshot() {
				if strings.HasPrefix(k, prefix) {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusConflict)
					_ = json.NewEncoder(w).Encode(map[string]any{"error": "directory not empty"})
					return true
				}
			}
		}
		return false
	}

	rt, counts := newExclusiveAsyncNSTestRuntime(t, b, 0, 0, hook)
	f := rt.fs
	caller := gofuse.Caller{Owner: gofuse.Owner{Uid: 1000, Gid: 1000}}

	// Lookup and list /rmtest so DirCache holds the complete listing (mirroring rm -rf).
	var rmDirOut gofuse.EntryOut
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: 1, Caller: caller}, "rmtest", &rmDirOut); st != gofuse.OK {
		t.Fatalf("Lookup(/rmtest) = %v", st)
	}
	var openDirOut gofuse.OpenOut
	if st := f.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: rmDirOut.NodeId, Caller: caller}}, &openDirOut); st != gofuse.OK {
		t.Fatalf("OpenDir(/rmtest) = %v", st)
	}
	dirList := gofuse.NewDirEntryList(make([]byte, 64<<10), 0)
	if st := f.ReadDirPlus(nil, &gofuse.ReadIn{
		InHeader: gofuse.InHeader{NodeId: rmDirOut.NodeId, Caller: caller},
		Fh:       openDirOut.Fh,
		Size:     64 << 10,
	}, dirList); st != gofuse.OK {
		t.Fatalf("ReadDirPlus(/rmtest) = %v", st)
	}
	f.ReleaseDir(&gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: rmDirOut.NodeId, Caller: caller}, Fh: openDirOut.Fh})

	counts.reset()
	for i := range 8 {
		if st := f.Unlink(nil, &gofuse.InHeader{NodeId: rmDirOut.NodeId, Caller: caller}, fmt.Sprintf("f%d.txt", i)); st != gofuse.OK {
			t.Fatalf("Unlink(f%d.txt) = %v", i, st)
		}
	}
	if st := f.Rmdir(nil, &gofuse.InHeader{NodeId: 1, Caller: caller}, "rmtest"); st != gofuse.OK {
		t.Fatalf("Rmdir(/rmtest) = %v", st)
	}

	// Lookup immediately sees ENOENT locally (0 HEAD).
	var gone gofuse.EntryOut
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: 1, Caller: caller}, "rmtest", &gone); st != gofuse.ENOENT {
		t.Fatalf("Lookup(/rmtest) after async rmdir = %v, want ENOENT", st)
	}

	if resp := f.Drain(context.Background()); !resp.OK {
		t.Fatalf("Drain after rm -rf failed: %+v", resp)
	}
	if counts.heads.Load() != 0 {
		t.Fatalf("expected 0 HEADs during exclusive async rm -rf (got %d: %v)", counts.heads.Load(), counts.snapshotHeadPaths())
	}
	if _, ok := b.Node("/rmtest"); ok {
		t.Fatalf("/rmtest should be deleted remotely after Drain")
	}
	for i := range 8 {
		if _, ok := b.Node(fmt.Sprintf("/rmtest/f%d.txt", i)); ok {
			t.Fatalf("/rmtest/f%d.txt should be deleted remotely after Drain", i)
		}
	}

	// Cold unlisted non-empty directory /colddir must fall back synchronously and return ENOTEMPTY.
	var coldOut gofuse.EntryOut
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: 1, Caller: caller}, "colddir", &coldOut); st != gofuse.OK {
		t.Fatalf("Lookup(/colddir) = %v", st)
	}
	if st := f.Rmdir(nil, &gofuse.InHeader{NodeId: 1, Caller: caller}, "colddir"); st != gofuse.Status(syscall.ENOTEMPTY) {
		t.Fatalf("Rmdir(/colddir) on cold non-empty dir = %v, want ENOTEMPTY", st)
	}
	if _, ok := b.Node("/colddir/keep.txt"); !ok {
		t.Fatalf("/colddir/keep.txt must still exist")
	}
}

func TestExclusiveFsyncDirWaitsForAsyncNamespace(t *testing.T) {
	b := testbackend.NewBackend()
	mkdirStarted := make(chan struct{})
	releaseMkdir := make(chan struct{})
	hook := func(w http.ResponseWriter, r *http.Request) bool {
		if r.Method == http.MethodPost && r.URL.Query().Has("mkdir") && r.URL.Path == "/v1/fs/syncdir" {
			close(mkdirStarted)
			<-releaseMkdir
		}
		return false
	}

	rt, _ := newExclusiveAsyncNSTestRuntime(t, b, 0, 0, hook)
	defer func() {
		select {
		case <-releaseMkdir:
		default:
			close(releaseMkdir)
		}
	}()
	f := rt.fs
	caller := gofuse.Caller{Owner: gofuse.Owner{Uid: 1000, Gid: 1000}}

	// Mirror kernel VFS Lookup before Mkdir so cold root proves /syncdir absent.
	var lookupOut gofuse.EntryOut
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: 1, Caller: caller}, "syncdir", &lookupOut); st != gofuse.ENOENT {
		t.Fatalf("Lookup(/syncdir) = %v, want ENOENT", st)
	}

	var out gofuse.EntryOut
	if st := f.Mkdir(nil, &gofuse.MkdirIn{
		InHeader: gofuse.InHeader{NodeId: 1, Caller: caller},
		Mode:     0o755,
	}, "syncdir", &out); st != gofuse.OK {
		t.Fatalf("Mkdir(/syncdir) = %v", st)
	}
	<-mkdirStarted

	fsyncDone := make(chan gofuse.Status, 1)
	go func() {
		fsyncDone <- f.FsyncDir(nil, &gofuse.FsyncIn{
			InHeader: gofuse.InHeader{NodeId: out.NodeId, Caller: caller},
		})
	}()

	select {
	case st := <-fsyncDone:
		t.Fatalf("FsyncDir returned %v before async Mkdir finished", st)
	case <-time.After(40 * time.Millisecond):
	}

	close(releaseMkdir)
	select {
	case st := <-fsyncDone:
		if st != gofuse.OK {
			t.Fatalf("FsyncDir = %v, want OK", st)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("FsyncDir did not finish after async Mkdir released")
	}
	if node, ok := b.Node("/syncdir"); !ok || !node.IsDir {
		t.Fatalf("expected /syncdir remotely after FsyncDir")
	}
}

func TestExclusiveAsyncMkdirZeroModeTombstonedParentAndColdEExist(t *testing.T) {
	b := testbackend.NewBackend()
	b.Seed("/coldfile", []byte("keep"))
	b.SetNodeMode("/coldfile", 0o640)
	b.SeedDir("/colddir", 0o700)
	b.SeedDir("/tombparent", 0o755)

	rmdirStarted := make(chan struct{})
	releaseRmdir := make(chan struct{})
	var rmdirOnce sync.Once
	hook := func(w http.ResponseWriter, r *http.Request) bool {
		p := strings.TrimPrefix(r.URL.Path, "/v1/fs")
		if r.Method == http.MethodPost && r.URL.Query().Has("mkdir") {
			if _, exists := b.Node(p); exists {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusConflict)
				_ = json.NewEncoder(w).Encode(map[string]any{"error": "already exists"})
				return true
			}
		}
		if r.Method == http.MethodDelete && p == "/tombparent" {
			rmdirOnce.Do(func() { close(rmdirStarted) })
			<-releaseRmdir
		}
		return false
	}

	rt, counts := newExclusiveAsyncNSTestRuntime(t, b, 0, 0, hook)
	defer func() {
		select {
		case <-releaseRmdir:
		default:
			close(releaseRmdir)
		}
	}()
	f := rt.fs
	caller := gofuse.Caller{Owner: gofuse.Owner{Uid: 1000, Gid: 1000}}

	// 1. Cold remote existing file and dir without prior listing must return EEXIST
	// and must not chmod the existing remote nodes.
	var coldFileOut gofuse.EntryOut
	if st := f.Mkdir(nil, &gofuse.MkdirIn{
		InHeader: gofuse.InHeader{NodeId: 1, Caller: caller},
		Mode:     0o755,
	}, "coldfile", &coldFileOut); st != gofuse.Status(syscall.EEXIST) {
		t.Fatalf("Mkdir(/coldfile) on cold existing file = %v, want EEXIST", st)
	}
	var coldDirOut gofuse.EntryOut
	if st := f.Mkdir(nil, &gofuse.MkdirIn{
		InHeader: gofuse.InHeader{NodeId: 1, Caller: caller},
		Mode:     0o755,
	}, "colddir", &coldDirOut); st != gofuse.Status(syscall.EEXIST) {
		t.Fatalf("Mkdir(/colddir) on cold existing dir = %v, want EEXIST", st)
	}
	if counts.chmods.Load() != 0 {
		t.Fatalf("expected 0 chmods on cold EEXIST mkdir, got %d", counts.chmods.Load())
	}
	if n, ok := b.Node("/coldfile"); !ok || n.IsDir || n.Mode&0o777 != 0o640 {
		t.Fatalf("/coldfile corrupted after EEXIST mkdir: ok=%v node=%+v", ok, n)
	}
	if n, ok := b.Node("/colddir"); !ok || !n.IsDir || n.Mode&0o777 != 0o700 {
		t.Fatalf("/colddir mode corrupted after EEXIST mkdir: ok=%v node=%+v", ok, n)
	}

	// 2. Explicit mkdir(path, 0000) preserves zero mode locally and remotely.
	var negLookup gofuse.EntryOut
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: 1, Caller: caller}, "locked", &negLookup); st != gofuse.ENOENT {
		t.Fatalf("Lookup(/locked) = %v, want ENOENT", st)
	}
	var lockedOut gofuse.EntryOut
	if st := f.Mkdir(nil, &gofuse.MkdirIn{
		InHeader: gofuse.InHeader{NodeId: 1, Caller: caller},
		Mode:     0,
	}, "locked", &lockedOut); st != gofuse.OK {
		t.Fatalf("Mkdir(/locked, 0000) = %v", st)
	}
	if lockedOut.Mode&0o777 != 0 {
		t.Fatalf("immediate Mkdir(/locked, 0000) mode = %o, want 0", lockedOut.Mode&0o777)
	}

	// 3. Mkdir under a tombstoned parent must fail with ENOENT.
	var tpLookup gofuse.EntryOut
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: 1, Caller: caller}, "tombparent", &tpLookup); st != gofuse.OK {
		t.Fatalf("Lookup(/tombparent) = %v", st)
	}
	runReadDirPlus(t, f, tpLookup.NodeId)
	if st := f.Rmdir(nil, &gofuse.InHeader{NodeId: 1, Caller: caller}, "tombparent"); st != gofuse.OK {
		t.Fatalf("Rmdir(/tombparent) = %v", st)
	}
	select {
	case <-rmdirStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for async Rmdir(/tombparent)")
	}
	if _, err := f.chain.Dispatch(context.Background(), &fs.Op{
		Kind: fs.OpMkdir,
		Path: "/tombparent/child",
		Mode: 0o755,
	}); fs.StatusOf(err) != gofuse.ENOENT {
		t.Fatalf("OpMkdir under tombstoned parent = %v, want ENOENT", err)
	}

	close(releaseRmdir)
	if resp := f.Drain(context.Background()); !resp.OK {
		t.Fatalf("Drain failed: %+v", resp)
	}
	if n, ok := b.Node("/locked"); !ok || !n.IsDir || n.Mode&0o777 != 0 {
		t.Fatalf("remote /locked after Drain = (ok=%v, node=%+v), want dir mode 0000", ok, n)
	}
}

func TestExclusiveRenameInCachedDirUpdatesDirCacheAndBlocksRmdir(t *testing.T) {
	b := testbackend.NewBackend()
	b.SeedDir("/d", 0o755)
	b.Seed("/d/a", []byte("alpha"))
	b.SetNodeMode("/d/a", 0o640)
	b.SeedDir("/d2", 0o755)
	b.Seed("/d2/src", []byte("new-small"))
	b.SetNodeMode("/d2/src", 0o644)
	b.Seed("/d2/dst", []byte("old-much-larger-body"))
	b.SetNodeMode("/d2/dst", 0o600)
	b.SeedDir("/d3", 0o755)
	b.Seed("/d3/x", []byte("xxx"))

	hook := func(w http.ResponseWriter, r *http.Request) bool {
		if r.Method == http.MethodDelete && r.URL.Query().Get("kind") == "dir" {
			p := strings.TrimPrefix(r.URL.Path, "/v1/fs")
			prefix := strings.TrimSuffix(p, "/") + "/"
			for k := range b.Snapshot() {
				if strings.HasPrefix(k, prefix) {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusConflict)
					_ = json.NewEncoder(w).Encode(map[string]any{"error": "directory not empty"})
					return true
				}
			}
		}
		return false
	}

	rt, _ := newExclusiveAsyncNSTestRuntime(t, b, 0, 0, hook)
	f := rt.fs
	caller := gofuse.Caller{Owner: gofuse.Owner{Uid: 1000, Gid: 1000}}

	// Case 1: rename /d/a -> /d/b inside complete-listed /d.
	var dOut gofuse.EntryOut
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: 1, Caller: caller}, "d", &dOut); st != gofuse.OK {
		t.Fatalf("Lookup(/d) = %v", st)
	}
	runReadDirPlus(t, f, dOut.NodeId)
	if st := f.Rename(nil, &gofuse.RenameIn{
		InHeader: gofuse.InHeader{NodeId: dOut.NodeId, Caller: caller},
		Newdir:   dOut.NodeId,
	}, "a", "b"); st != gofuse.OK {
		t.Fatalf("Rename(/d/a -> /d/b) = %v", st)
	}
	var bOut gofuse.EntryOut
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: dOut.NodeId, Caller: caller}, "b", &bOut); st != gofuse.OK {
		t.Fatalf("Lookup(/d/b) after rename = %v, want OK", st)
	}
	if bOut.Size != uint64(len("alpha")) || bOut.Mode&0o777 != 0o640 {
		t.Fatalf("Lookup(/d/b) attr = (size=%d mode=%o), want (size=%d mode=640)", bOut.Size, bOut.Mode&0o777, len("alpha"))
	}
	if st := f.Rmdir(nil, &gofuse.InHeader{NodeId: 1, Caller: caller}, "d"); st != gofuse.Status(syscall.ENOTEMPTY) {
		t.Fatalf("Rmdir(/d) with renamed /d/b present = %v, want ENOTEMPTY", st)
	}
	if st := f.Unlink(nil, &gofuse.InHeader{NodeId: dOut.NodeId, Caller: caller}, "b"); st != gofuse.OK {
		t.Fatalf("Unlink(/d/b) = %v", st)
	}
	if st := f.Rmdir(nil, &gofuse.InHeader{NodeId: 1, Caller: caller}, "d"); st != gofuse.OK {
		t.Fatalf("Rmdir(/d) after removing /d/b = %v, want OK", st)
	}

	// Case 2: rename /d2/src replacing existing /d2/dst updates cached attrs.
	var d2Out gofuse.EntryOut
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: 1, Caller: caller}, "d2", &d2Out); st != gofuse.OK {
		t.Fatalf("Lookup(/d2) = %v", st)
	}
	runReadDirPlus(t, f, d2Out.NodeId)
	if st := f.Rename(nil, &gofuse.RenameIn{
		InHeader: gofuse.InHeader{NodeId: d2Out.NodeId, Caller: caller},
		Newdir:   d2Out.NodeId,
	}, "src", "dst"); st != gofuse.OK {
		t.Fatalf("Rename(/d2/src -> /d2/dst) = %v", st)
	}
	var dstOut gofuse.EntryOut
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: d2Out.NodeId, Caller: caller}, "dst", &dstOut); st != gofuse.OK {
		t.Fatalf("Lookup(/d2/dst) after replacement rename = %v, want OK", st)
	}
	if dstOut.Size != uint64(len("new-small")) || dstOut.Mode&0o777 != 0o644 {
		t.Fatalf("replaced /d2/dst attr = (size=%d mode=%o), want (size=%d mode=644)",
			dstOut.Size, dstOut.Mode&0o777, len("new-small"))
	}

	// Case 3: inode-less rename AND non-rename EventInvalidated invalidate parent DirCache.
	var d3Out gofuse.EntryOut
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: 1, Caller: caller}, "d3", &d3Out); st != gofuse.OK {
		t.Fatalf("Lookup(/d3) = %v", st)
	}
	dc := f.Ctx.DirCache.(*dircache.DirCache)
	tok := dc.BeginObservation("/d3")
	dc.InstallListing("/d3", []fs.DirEntryInfo{{Name: "x", Size: 3, Mode: 0o644, HasMode: true}}, tok)
	if !dc.CanAnswerMisses("/d3") {
		t.Fatal("expected /d3 to be complete after InstallListing")
	}
	// /d3/x has no inode entry in f.inodes; Rename must invalidate /d3 instead of hiding /d3/y.
	if st := f.Rename(nil, &gofuse.RenameIn{
		InHeader: gofuse.InHeader{NodeId: d3Out.NodeId, Caller: caller},
		Newdir:   d3Out.NodeId,
	}, "x", "y"); st != gofuse.OK {
		t.Fatalf("inode-less Rename(/d3/x -> /d3/y) = %v", st)
	}
	var yOut gofuse.EntryOut
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: d3Out.NodeId, Caller: caller}, "y", &yOut); st != gofuse.OK {
		t.Fatalf("Lookup(/d3/y) after inode-less rename = %v, want OK", st)
	}
	if st := f.Rmdir(nil, &gofuse.InHeader{NodeId: 1, Caller: caller}, "d3"); st != gofuse.Status(syscall.ENOTEMPTY) {
		t.Fatalf("Rmdir(/d3) after inode-less rename = %v, want ENOTEMPTY", st)
	}

	// Non-rename EventInvalidated must still invalidate parent DirCache.
	runReadDirPlus(t, f, d3Out.NodeId)
	if !dc.CanAnswerMisses("/d3") {
		t.Fatal("expected /d3 complete after ReadDirPlus")
	}
	f.events.Emit(fs.Event{Kind: fs.EventInvalidated, Path: "/d3/y"})
	if dc.CanAnswerMisses("/d3") {
		t.Fatal("non-rename EventInvalidated left parent /d3 DirCache complete")
	}
}

func TestExclusiveRenameDoesNotCoalesceOverwriteOntoAppendLogTarget(t *testing.T) {
	runCase := func(t *testing.T, withExtent bool) {
		t.Helper()
		b := testbackend.NewBackend()
		counts := &asyncNSTraffic{}
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.URL.Path == "/v1/status" && r.Method == http.MethodGet:
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]any{
					"status":           "ok",
					"max_upload_bytes": 1 << 30,
					"inline_threshold": 50000,
					"storage_capabilities": map[string]any{
						"extent_content_layout_v2": withExtent,
						"batch_write_mode_v1":      true,
					},
				})
				return
			case r.Method == http.MethodPost && r.URL.Query().Has("rename"):
				counts.renames.Add(1)
			case r.Method == http.MethodPut:
				counts.puts.Add(1)
			}
			b.ServeHTTP(w, r)
		}))
		defer ts.Close()

		exts := []string{"core", "writeback", "appendlog", "xattr", "specials", "renameguard", "cache"}
		if withExtent {
			exts = append(exts, "extent")
		}
		cl := client.New(ts.URL, "")
		cfg := MountConfig{
			Server:                 ts.URL,
			MountPoint:             t.TempDir(),
			CacheDir:               t.TempDir(),
			Extensions:             exts,
			WritePolicy:            "writeback",
			SyncMode:               "strict",
			Exclusive:              true,
			AppendLogPatterns:      []string{"**/*.log"},
			WriteCacheFreeRatio:    -1,
			DiskReadCacheSize:      0,
			ExtentCacheSize:        0,
			WriteBackBatchWindow:   150 * time.Millisecond,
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
		caller := gofuse.Caller{Owner: gofuse.Owner{Uid: 1000, Gid: 1000}}

		// Create /work and a landed classic/append-log target /work/app.log.
		var wLookup gofuse.EntryOut
		if st := f.Lookup(nil, &gofuse.InHeader{NodeId: 1, Caller: caller}, "work", &wLookup); st != gofuse.ENOENT {
			t.Fatalf("Lookup(/work) = %v", st)
		}
		var workOut gofuse.EntryOut
		if st := f.Mkdir(nil, &gofuse.MkdirIn{
			InHeader: gofuse.InHeader{NodeId: 1, Caller: caller},
			Mode:     0o755,
		}, "work", &workOut); st != gofuse.OK {
			t.Fatalf("Mkdir(/work) = %v", st)
		}
		workIno := workOut.NodeId

		createWriteClose := func(name string, body []byte) {
			t.Helper()
			var out gofuse.CreateOut
			if st := f.Create(nil, &gofuse.CreateIn{
				InHeader: gofuse.InHeader{NodeId: workIno, Caller: caller},
				Flags:    uint32(syscall.O_CREAT | syscall.O_EXCL | syscall.O_WRONLY),
				Mode:     0o644,
			}, name, &out); st != gofuse.OK {
				t.Fatalf("Create(%q) = %v", name, st)
			}
			if _, st := f.Write(nil, &gofuse.WriteIn{
				InHeader: gofuse.InHeader{NodeId: out.NodeId, Caller: caller},
				Fh:       out.Fh,
			}, body); st != gofuse.OK {
				t.Fatalf("Write(%q) = %v", name, st)
			}
			if st := f.Flush(nil, &gofuse.FlushIn{
				InHeader: gofuse.InHeader{NodeId: out.NodeId, Caller: caller},
				Fh:       out.Fh,
			}); st != gofuse.OK {
				t.Fatalf("Flush(%q) = %v", name, st)
			}
			f.Release(nil, &gofuse.ReleaseIn{
				InHeader: gofuse.InHeader{NodeId: out.NodeId, Caller: caller},
				Fh:       out.Fh,
			})
		}

		// Seed /work/app.log and drain so landedRecord + DirCache know it.
		createWriteClose("app.log", []byte("orig-log\n"))
		if resp := f.Drain(context.Background()); !resp.OK {
			t.Fatalf("Drain seed failed: %+v", resp)
		}

		// Rename an unlanded temp file onto /work/app.log; must NOT coalesce
		// into a classic PUT overwrite (must execute synchronous POST ?rename).
		counts.reset()
		createWriteClose("app.tmp", []byte("replaced-log\n"))
		if st := f.Rename(nil, &gofuse.RenameIn{
			InHeader: gofuse.InHeader{NodeId: workIno, Caller: caller},
			Newdir:   workIno,
		}, "app.tmp", "app.log"); st != gofuse.OK {
			t.Fatalf("Rename(app.tmp -> app.log) = %v", st)
		}
		if resp := f.Drain(context.Background()); !resp.OK {
			t.Fatalf("Drain after rename failed: %+v", resp)
		}
		if counts.renames.Load() == 0 {
			t.Fatalf("expected synchronous POST ?rename for append-log target (withExtent=%v), got renames=0", withExtent)
		}
		if n, ok := b.Node("/work/app.log"); !ok || string(n.Data) != "replaced-log\n" {
			t.Fatalf("remote /work/app.log = (%v, %q), want replaced-log\\n", ok, string(n.Data))
		}
	}

	t.Run("with-extent-plane", func(t *testing.T) {
		runCase(t, true)
	})
	t.Run("without-extent-plane", func(t *testing.T) {
		runCase(t, false)
	})
}

func TestExclusiveAppendLogUnlinkRecreateWaitsAsyncDelete(t *testing.T) {
	b := testbackend.NewBackend()
	b.SeedWithLayout("/app.log", []byte("old-log-bytes\n"), "append_log")

	deleteHit := make(chan struct{})
	allowDelete := make(chan struct{})
	var hitOnce, releaseOnce sync.Once
	releaseDelete := func() { releaseOnce.Do(func() { close(allowDelete) }) }

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete && r.URL.Path == "/v1/fs/app.log" {
			hitOnce.Do(func() { close(deleteHit) })
			<-allowDelete
		}
		b.ServeHTTP(w, r)
	}))
	t.Cleanup(ts.Close)
	t.Cleanup(releaseDelete)

	cl := client.New(ts.URL, "")
	cfg := MountConfig{
		Server:                 ts.URL,
		MountPoint:             t.TempDir(),
		CacheDir:               t.TempDir(),
		Extensions:             []string{"core", "writeback", "appendlog", "cache"},
		WritePolicy:            "writeback",
		SyncMode:               "interactive",
		Exclusive:              true,
		AppendLogPatterns:      []string{"**/*.log"},
		WriteCacheFreeRatio:    -1,
		DiskReadCacheSize:      0,
		ExtentCacheSize:        0,
		WriteBackBatchWindow:   0,
		WritebackLazyStaging:   true,
		UploadConcurrency:      2,
		DefaultOwner:           &Owner{UID: 1000, GID: 1000},
	}
	rt, err := buildViewRuntime(cfg, cl, "/", "test-actor", mountstate.SwitchBinding{}, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("buildViewRuntime: %v", err)
	}
	t.Cleanup(func() {
		releaseDelete()
		_ = rt.stop(context.Background())
	})
	f := rt.fs
	caller := gofuse.Caller{Owner: gofuse.Owner{Uid: 1000, Gid: 1000}}

	// Warm lookup so inode exists, then async-unlink /app.log.
	var lu gofuse.EntryOut
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: 1, Caller: caller}, "app.log", &lu); st != gofuse.OK {
		t.Fatalf("Lookup(/app.log) = %v", st)
	}
	if st := f.Unlink(nil, &gofuse.InHeader{NodeId: 1, Caller: caller}, "app.log"); st != gofuse.OK {
		t.Fatalf("Unlink(/app.log) = %v", st)
	}
	select {
	case <-deleteHit:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for async DELETE /app.log")
	}

	// Recreate /app.log while async DELETE is still in flight; appendlog must
	// wait for the pending DELETE before StatCtx so it creates a clean new file.
	createDone := make(chan gofuse.Status, 1)
	var createOut gofuse.CreateOut
	go func() {
		createDone <- f.Create(nil, &gofuse.CreateIn{
			InHeader: gofuse.InHeader{NodeId: 1, Caller: caller},
			Flags:    uint32(syscall.O_CREAT | syscall.O_RDWR),
			Mode:     0o644,
		}, "app.log", &createOut)
	}()

	select {
	case st := <-createDone:
		t.Fatalf("Create(/app.log) returned (%v) before pending async DELETE finished", st)
	case <-time.After(60 * time.Millisecond):
	}

	releaseDelete()
	if st := <-createDone; st != gofuse.OK {
		t.Fatalf("Create(/app.log) after DELETE = %v", st)
	}
	if _, st := f.Write(nil, &gofuse.WriteIn{
		InHeader: gofuse.InHeader{NodeId: createOut.NodeId, Caller: caller},
		Fh:       createOut.Fh,
	}, []byte("new-log\n")); st != gofuse.OK {
		t.Fatalf("Write(/app.log) = %v", st)
	}
	if st := f.Flush(nil, &gofuse.FlushIn{
		InHeader: gofuse.InHeader{NodeId: createOut.NodeId, Caller: caller},
		Fh:       createOut.Fh,
	}); st != gofuse.OK {
		t.Fatalf("Flush(/app.log) = %v", st)
	}
	f.Release(nil, &gofuse.ReleaseIn{
		InHeader: gofuse.InHeader{NodeId: createOut.NodeId, Caller: caller},
		Fh:       createOut.Fh,
	})
	if resp := f.Drain(context.Background()); !resp.OK {
		t.Fatalf("Drain failed: %+v", resp)
	}
	if n, ok := b.Node("/app.log"); !ok || string(n.Data) != "new-log\n" {
		t.Errorf("remote /app.log = (%v, %q), want new-log\\n", ok, string(n.Data))
	}
}

func TestExclusiveAppendLogPathTruncateWaitsAsyncDelete(t *testing.T) {
	b := testbackend.NewBackend()
	b.SeedWithLayout("/trunc.log", []byte("old-log-bytes\n"), "append_log")

	deleteHit := make(chan struct{})
	allowDelete := make(chan struct{})
	var hitOnce, releaseOnce sync.Once
	releaseDelete := func() { releaseOnce.Do(func() { close(allowDelete) }) }

	var remoteWrites atomic.Int64
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete && r.URL.Path == "/v1/fs/trunc.log" {
			hitOnce.Do(func() { close(deleteHit) })
			<-allowDelete
		}
		if r.Method == http.MethodPut && r.URL.Path == "/v1/fs/trunc.log" {
			remoteWrites.Add(1)
		}
		b.ServeHTTP(w, r)
	}))
	t.Cleanup(ts.Close)
	t.Cleanup(releaseDelete)

	cl := client.New(ts.URL, "")
	cfg := MountConfig{
		Server:               ts.URL,
		MountPoint:           t.TempDir(),
		CacheDir:             t.TempDir(),
		Extensions:           []string{"core", "writeback", "appendlog", "cache"},
		WritePolicy:          "writeback",
		SyncMode:             "interactive",
		Exclusive:            true,
		AppendLogPatterns:    []string{"**/*.log"},
		WriteCacheFreeRatio:  -1,
		DiskReadCacheSize:    0,
		ExtentCacheSize:      0,
		WriteBackBatchWindow: 0,
		WritebackLazyStaging: true,
		UploadConcurrency:    2,
		DefaultOwner:         &Owner{UID: 1000, GID: 1000},
	}
	rt, err := buildViewRuntime(cfg, cl, "/", "test-actor", mountstate.SwitchBinding{}, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("buildViewRuntime: %v", err)
	}
	t.Cleanup(func() {
		releaseDelete()
		_ = rt.stop(context.Background())
	})
	f := rt.fs
	caller := gofuse.Caller{Owner: gofuse.Owner{Uid: 1000, Gid: 1000}}

	// Warm lookup, then queue an async DELETE in writeback.asyncNS.
	var lu gofuse.EntryOut
	if st := f.Lookup(nil, &gofuse.InHeader{NodeId: 1, Caller: caller}, "trunc.log", &lu); st != gofuse.OK {
		t.Fatalf("Lookup(/trunc.log) = %v", st)
	}
	if st := f.Unlink(nil, &gofuse.InHeader{NodeId: 1, Caller: caller}, "trunc.log"); st != gofuse.OK {
		t.Fatalf("Unlink(/trunc.log) = %v", st)
	}
	select {
	case <-deleteHit:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for async DELETE /trunc.log")
	}

	// A handle-less OpSetAttr(Size >= 0) racing the in-flight async DELETE must
	// wait for the pending delete in appendlog.truncatePath and return ENOENT
	// instead of rewriting the doomed remote object.
	truncDone := make(chan error, 1)
	go func() {
		_, terr := f.chain.Dispatch(context.Background(), &fs.Op{
			Kind: fs.OpSetAttr,
			Path: "/trunc.log",
			Size: 2,
		})
		truncDone <- terr
	}()

	select {
	case terr := <-truncDone:
		t.Fatalf("OpSetAttr(Size=2) returned (%v) before pending async DELETE finished", terr)
	case <-time.After(60 * time.Millisecond):
	}

	releaseDelete()
	select {
	case terr := <-truncDone:
		if fs.StatusOf(terr) != gofuse.ENOENT {
			t.Errorf("OpSetAttr(Size=2) after DELETE = %v (status=%v), want ENOENT", terr, fs.StatusOf(terr))
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for OpSetAttr(Size=2) after DELETE released")
	}

	if resp := f.Drain(context.Background()); !resp.OK {
		t.Fatalf("Drain failed: %+v", resp)
	}
	if got := remoteWrites.Load(); got != 0 {
		t.Errorf("remote PUT count during doomed path truncate = %d, want 0", got)
	}
	if _, ok := b.Node("/trunc.log"); ok {
		t.Errorf("remote /trunc.log should remain deleted")
	}
}
