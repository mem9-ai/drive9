//go:build linux || darwin

package fuse

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/extensions/cache"
	"github.com/mem9-ai/drive9/pkg/extensions/core"
	"github.com/mem9-ai/drive9/pkg/extensions/localize"
	"github.com/mem9-ai/drive9/pkg/fs"
)

const (
	batchScopeGo    = "/deps/go"
	batchScopeRust  = "/deps/rust"
	batchScopeA     = batchScopeGo + "/a.go"
	batchScopeB     = batchScopeGo + "/b.go"
	batchScopeRustA = batchScopeRust + "/a.go"

	batchScopeAttrTTL  = 3 * time.Second
	batchScopeEntryTTL = 5 * time.Second
)

func TestPublishedDirectoryMemoUsesByteBudget(t *testing.T) {
	fixture := newBatchScopeFixture(t)
	f := fixture.fs
	rows := make([]client.FileInfo, 40)
	for i := range rows {
		name := "file" + strconv.Itoa(i)
		rows[i] = client.FileInfo{
			Name: name, ResourceID: "published_" + name, PublishedFSID: fixtureFSID, Revision: 8,
			Size: 1, Mode: 0o444, HasMode: true,
		}
	}
	publish := func(name string, entries []client.FileInfo) int {
		t.Helper()
		path := batchScopeGo + "/" + name
		ino := f.inodes.LookupWithIdentity(path, batchScopeIdentity(path), 2, true, 0, time.Now())
		f.inodes.SetPublishedFSID(ino, fixtureFSID)
		request := f.publishedDirectory(path, ino, f.viewGen.Load(), fs.Caller{})
		raw := request.directory(client.PublishedSmallDir{
			FSID:     fixtureFSID,
			Complete: true, Entries: entries,
		})
		if memo, ok := request.publish(t.Context(), raw, raw.entries, nil); !ok || memo == nil {
			t.Fatalf("publish %s: memo %v, accepted %v", path, memo != nil, ok)
		}
		return raw.cost
	}

	total := publish("empty", nil)
	if total <= 0 {
		t.Fatal("empty directory used no memo budget")
	}
	const workingSet = 60
	for i := range workingSet {
		total += publish("pkg"+strconv.Itoa(i), rows)
	}
	dirs := f.publishedBatch.dirs
	if len(dirs) != workingSet+1 || total >= publishedDirectoryMemoBudget {
		t.Fatalf("retained %d of %d directories at estimated %d bytes", len(dirs), workingSet+1, total)
	}

	added := workingSet + 1
	for total <= publishedDirectoryMemoBudget {
		total += publish("pkg"+strconv.Itoa(added), rows)
		added++
	}
	used := 0
	for _, memo := range dirs {
		used += memo.cost
	}
	if len(dirs) >= added || used > publishedDirectoryMemoBudget {
		t.Fatalf("after adding %d directories (%d bytes), retained %d using %d bytes", added, total, len(dirs), used)
	}
}

func TestPublishedSmallBatchOnlyRoutesSelectedBinding(t *testing.T) {
	f := newBatchScopeFixture(t)
	rust := f.lookup(f.deps, "rust", gofuse.OK).NodeId
	a := f.lookup(rust, "a.go", gofuse.OK)
	f.expectOpenBytes(a.NodeId, "remote-rust")

	again := f.lookup(rust, "a.go", gofuse.OK)
	if again.NodeId != a.NodeId || again.EntryTimeout() != batchScopeAttrTTL || again.AttrTimeout() != batchScopeAttrTTL {
		t.Fatalf("unselected binding LOOKUP: inode %d (want %d), entry TTL %v, attr TTL %v",
			again.NodeId, a.NodeId, again.EntryTimeout(), again.AttrTimeout())
	}
	var attr gofuse.AttrOut
	if status := f.callbacks.GetAttr(nil, &gofuse.GetAttrIn{InHeader: f.header(a.NodeId)}, &attr); status != gofuse.OK ||
		attr.Timeout() != batchScopeAttrTTL {
		t.Fatalf("unselected binding GETATTR: status %v, TTL %v", status, attr.Timeout())
	}
	f.expectOpenBytes(a.NodeId, "remote-rust")
	if entry, ok := f.fs.inodes.GetEntry(a.NodeId); !ok || entry.OverlayRetired {
		t.Fatal("unselected binding's existing inode was retired")
	}
	f.expectBatches()
	if f.listings.Load() != 0 {
		t.Fatal("unselected binding triggered a staged listing")
	}
}

func TestPublishedSmallBatchNeverFetchesLocallyClaimedMissingFile(t *testing.T) {
	for _, tc := range []struct {
		name  string
		stage int
	}{
		{name: "before cold OPENDIR", stage: 0},
		{name: "before memo hit OPENDIR", stage: 1},
		{name: "after memo hit OPENDIR", stage: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newBatchScopeFixture(t)
			f.localGo.Store(tc.stage == 0)
			f.openDirectory()

			if tc.stage != 0 {
				f.localGo.Store(tc.stage == 1)
				f.openDirectory()
				if f.listings.Load() != 1 {
					t.Fatalf("memoized OPENDIR did not reuse remote listing: %d requests", f.listings.Load())
				}
				f.localGo.Store(true)
			}
			f.expectBatches()

			b := f.lookup(f.goDir, "b.go", gofuse.OK).NodeId
			f.expectOpenBytes(b, "remote-b")
			f.expectBatches(batchScopeB)

			before := f.remoteA.Load()
			f.lookup(f.goDir, "a.go", gofuse.ENOENT)
			if f.remoteA.Load() != before {
				t.Fatal("a lookup with an authoritative overlay miss reached the server")
			}
			boundFS, rel, _ := f.fs.bindingScope(batchScopeA)
			if stat, err := boundFS.client.StatCtx(t.Context(), rel); err != nil || stat.ResourceID != batchScopeIdentity(batchScopeA) {
				t.Fatalf("same-name remote a should still exist: %v, %v", stat, err)
			}
		})
	}
}

func TestPublishedSmallBatchRepeatedOverlayMissDoesNotInterruptNextEpoch(t *testing.T) {
	f := newBatchScopeFixture(t)
	f.openDirectory()
	f.localGo.Store(true)
	oldEpoch := f.fs.epoch.Epoch(batchScopeGo)
	f.lookup(f.goDir, "a.go", gofuse.ENOENT)
	parentEpoch := f.fs.epoch.Epoch(batchScopeGo)
	if parentEpoch == oldEpoch {
		t.Fatal("first overlay claim left the old positive directory proof current")
	}
	pathEpoch := f.fs.epoch.Epoch(batchScopeA)

	type result struct {
		out    gofuse.OpenOut
		status gofuse.Status
	}
	next := make(chan result, 1)
	f.holdList.Store(true)
	go func() {
		var out gofuse.OpenOut
		status := f.callbacks.OpenDir(nil, &gofuse.OpenIn{InHeader: f.header(f.goDir)}, &out)
		next <- result{out, status}
	}()
	select {
	case <-f.listHeld:
	case <-time.After(3 * time.Second):
		t.Fatal("next epoch OPENDIR did not issue the held LIST")
	}
	for range 3 {
		f.lookup(f.goDir, "a.go", gofuse.ENOENT)
	}
	if got := f.fs.epoch.Epoch(batchScopeGo); got != parentEpoch {
		t.Errorf("repeated routed miss advanced parent epoch from %d to %d", parentEpoch, got)
	}
	if got := f.fs.epoch.Epoch(batchScopeA); got != pathEpoch {
		t.Errorf("repeated routed miss advanced path epoch from %d to %d", pathEpoch, got)
	}
	f.releaseList()
	select {
	case r := <-next:
		if r.status != gofuse.OK || r.out.Fh == 0 {
			t.Fatalf("next epoch OPENDIR: status %v, handle %d", r.status, r.out.Fh)
		}
		f.callbacks.ReleaseDir(&gofuse.ReleaseIn{InHeader: f.header(f.goDir), Fh: r.out.Fh})
	case <-time.After(3 * time.Second):
		t.Fatal("LIST completed but OPENDIR did not return")
	}
	if got := f.listings.Load(); got != 2 {
		t.Fatalf("remote LISTs = %d, want initial and next epoch without retry", got)
	}
	f.expectBatches()
	f.expectOpenBytes(f.lookup(f.goDir, "b.go", gofuse.OK).NodeId, "remote-b")
	f.expectBatches(batchScopeB)
}

func TestPublishedSmallBatchRetriesAfterFailureAndEviction(t *testing.T) {
	f := newBatchScopeFixture(t)
	f.openDirectory()
	b := f.lookup(f.goDir, "b.go", gofuse.OK)
	f.failBatch.Store(true)
	var out gofuse.OpenOut
	header := f.header(b.NodeId)
	if st := f.callbacks.Open(nil, &gofuse.OpenIn{InHeader: header}, &out); st != gofuse.OK || out.Fh == 0 {
		t.Fatalf("fallback OPEN = %v, handle %d", st, out.Fh)
	}
	// Evict the cold OPEN seed while the same signed context is still hot.
	f.callbacks.Release(nil, &gofuse.ReleaseIn{InHeader: header, Fh: out.Fh})
	cache := f.fs.publishedBatch.cache
	key := f.fs.publishedSmallCacheKey(batchScopeB, batchScopeIdentity(batchScopeB), f.fs.viewGen.Load())
	cache.Invalidate(key)
	if st := f.callbacks.Open(nil, &gofuse.OpenIn{InHeader: header}, &out); st != gofuse.OK || out.Fh == 0 {
		t.Fatalf("hot unread OPEN = %v, handle %d", st, out.Fh)
	}
	f.expectBatches(batchScopeA, batchScopeB)
	f.callbacks.Release(nil, &gofuse.ReleaseIn{InHeader: header, Fh: out.Fh})
	f.expectOpenBytes(b.NodeId, "remote-b")
	cache.Invalidate(key)
	f.expectOpenBytes(b.NodeId, "remote-b")
	f.batchMu.Lock()
	defer f.batchMu.Unlock()
	if len(f.batches) != 3 ||
		!slices.Equal(f.batches[0], []string{batchScopeA, batchScopeB}) ||
		!slices.Equal(f.batches[1], []string{batchScopeA, batchScopeB}) ||
		!slices.Equal(f.batches[2], []string{batchScopeB}) {
		t.Fatalf("POSTs = %v, want failed batch, retry, and refill of evicted b", f.batches)
	}
}

type batchScopeFixture struct {
	t           *testing.T
	client      *client.Client
	fs          *FS
	callbacks   *viewRequestFS
	owner       gofuse.Owner
	deps, goDir uint64
	localGo     atomic.Bool
	localRust   atomic.Bool
	remoteA     atomic.Int32
	listings    atomic.Int32
	holdList    atomic.Bool
	listHeld    chan struct{}
	releaseList func()
	batchMu     sync.Mutex
	failBatch   atomic.Bool
	holdBatch   atomic.Bool
	batches     [][]string
}

func batchScopeIdentity(path string) string {
	if strings.HasPrefix(path, batchScopeRust) {
		return "workspace_" + path
	}
	return "published_" + strings.ReplaceAll(path, "/", "_")
}

func newBatchScopeFixture(t *testing.T) *batchScopeFixture {
	t.Helper()
	const (
		key           = "consumer-key"
		contextHeader = "X-Drive9-Read-Context"
		revision      = 8
	)
	f := &batchScopeFixture{
		t: t, listHeld: make(chan struct{}),
		owner: gofuse.Owner{Uid: uint32(os.Getuid()), Gid: uint32(os.Getgid())},
	}
	release := make(chan struct{})
	f.releaseList = sync.OnceFunc(func() { close(release) })
	files := map[string]string{batchScopeA: "remote-a", batchScopeB: "remote-b", batchScopeRustA: "remote-rust"}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+key {
			t.Errorf("unexpected credential for %s %s", r.Method, r.URL)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		path := strings.TrimPrefix(r.URL.Path, "/v1/fs")
		if rel, ok := strings.CutPrefix(r.URL.Path, fixturePrefix); ok {
			w.Header().Set("X-Drive9-Published-FS-ID", fixtureFSID)
			path = batchScopeGo + strings.TrimSuffix(rel, "/")
		} else if strings.HasPrefix(path, batchScopeGo) {
			t.Errorf("unexpected B lookup for published name %q", path)
		}

		body, isFile := files[path]
		writeJSON := func(data any) {
			w.Header().Set("Content-Type", "application/json")
			if err := json.NewEncoder(w).Encode(data); err != nil {
				t.Errorf("encode %s: %v", r.URL, err)
			}
		}
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/status":
			writeJSON(map[string]string{"tenant_id": "consumer-C"})
		case r.Method == http.MethodHead && (path == "/deps" || path == batchScopeGo || path == batchScopeRust):
			w.Header().Set("X-Dat9-IsDir", "true")
			w.Header().Set("X-Dat9-Mode", "365") // 0555
			if path != "/deps" {
				w.Header().Set("X-Dat9-Resource-ID", batchScopeIdentity(path))
			}
		case r.Method == http.MethodGet && path == batchScopeGo && r.URL.Query().Get("list") == "1":
			f.listings.Add(1)
			if f.holdList.Swap(false) {
				close(f.listHeld)
				select {
				case <-release:
				case <-r.Context().Done():
					return
				}
			}
			entries := []client.FileInfo{
				{Name: "a.go", ResourceID: batchScopeIdentity(batchScopeA), Revision: revision, Mode: 0o444, HasMode: true, Size: int64(len(files[batchScopeA]))},
				{Name: "b.go", ResourceID: batchScopeIdentity(batchScopeB), Revision: revision, Mode: 0o444, HasMode: true, Size: int64(len(files[batchScopeB]))},
			}
			writeJSON(map[string]any{"entry": client.FileInfo{Name: "go", IsDir: true, HasMode: true, Mode: 0o555, ResourceID: batchScopeIdentity(batchScopeGo)}, "entries": entries})
		case r.Method == http.MethodPost && r.URL.Path == fixturePrefix+":batch-read-small":
			var req struct {
				Paths []string `json:"paths"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Errorf("decode batch: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			visible := make([]string, len(req.Paths))
			for i, p := range req.Paths {
				visible[i] = batchScopeGo + p
			}
			f.batchMu.Lock()
			f.batches = append(f.batches, visible)
			f.batchMu.Unlock()
			if f.holdBatch.Swap(false) {
				close(f.listHeld)
				select {
				case <-release:
				case <-r.Context().Done():
					return
				}
			}
			if f.failBatch.Swap(false) {
				http.Error(w, "temporary batch failure", http.StatusServiceUnavailable)
				return
			}
			results := make([]client.BatchReadSmallResult, 0, len(req.Paths))
			for _, path := range req.Paths {
				data := files[batchScopeGo+path]
				results = append(results, client.BatchReadSmallResult{Path: path, Status: http.StatusOK, Data: []byte(data), Size: int64(len(data)), Revision: revision})
			}
			writeJSON(map[string]any{"results": results})
		case isFile && (r.Method == http.MethodHead || r.Method == http.MethodGet):
			if path == batchScopeA {
				f.remoteA.Add(1)
			}
			identity := batchScopeIdentity(path)
			w.Header().Set("X-Dat9-Mode", "292") // 0444
			w.Header().Set("X-Dat9-Resource-ID", identity)
			w.Header().Set("X-Dat9-Revision", strconv.Itoa(revision))
			w.Header().Set("ETag", strconv.Quote(identity))
			if r.Method == http.MethodGet {
				if r.Header.Get(contextHeader) != "" {
					t.Error("unexpected read context")
				}
			}
			http.ServeContent(w, r, "", time.Time{}, strings.NewReader(body))
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	t.Cleanup(f.releaseList)

	f.client = client.New(server.URL, key)
	bus := fs.NewEventBus()
	base, err := core.New(f.client, core.Options{RemoteRoot: "/"})
	if err != nil {
		t.Fatal(err)
	}
	base.AttachEvents(bus)
	local, err := localize.New(localize.Options{
		LocalRoot: t.TempDir(), Profile: "coding-agent", ApplyBuiltinDefaults: true,
		DeclarativeLocal: func(_ context.Context, path string) bool {
			return (path == batchScopeA && f.localGo.Load()) || (path == batchScopeRustA && f.localRust.Load())
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	readCache, err := cache.New(cache.Options{
		Events: bus, MaxSize: 1 << 20, PrefetchClient: f.client, RemoteRoot: "/",
		PrefetchMaxFiles: 8, PrefetchTimeout: 3 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	f.fs, err = New(Options{
		Extensions: []fs.Handler{readCache, local, base}, Events: bus,
		OwnerSet: true, Uid: f.owner.Uid, Gid: f.owner.Gid,
		AttrTTL: batchScopeAttrTTL, EntryTTL: batchScopeEntryTTL,
	})
	if err != nil {
		t.Fatal(err)
	}
	base.Attach(f.fs.Ctx.DirCache.(core.NamespaceCache))
	installPublishedTestRoute(t, f.fs, f.client, batchScopeGo, false)
	f.fs.publishedOpens = &publishedOpenCache{now: time.Now}
	f.fs.publishedBatch = &publishedSmallBatch{cache: readCache, overlay: true}
	f.fs.viewLocalState = true
	f.callbacks = &viewRequestFS{inner: f.fs}
	f.deps = f.lookup(gofuse.FUSE_ROOT_ID, "deps", gofuse.OK).NodeId
	f.goDir = f.lookup(f.deps, "go", gofuse.OK).NodeId
	return f
}

func (f *batchScopeFixture) header(ino uint64) gofuse.InHeader {
	return gofuse.InHeader{NodeId: ino, Caller: gofuse.Caller{Owner: f.owner}}
}

func (f *batchScopeFixture) lookup(parent uint64, name string, wanted gofuse.Status) gofuse.EntryOut {
	f.t.Helper()
	var out gofuse.EntryOut
	h := f.header(parent)
	if got := f.callbacks.Lookup(nil, &h, name, &out); got != wanted {
		f.t.Fatalf("LOOKUP %q = %v, want %v", name, got, wanted)
	}
	return out
}

func (f *batchScopeFixture) openDirectory() {
	f.t.Helper()
	var out gofuse.OpenOut
	h := f.header(f.goDir)
	if status := f.callbacks.OpenDir(nil, &gofuse.OpenIn{InHeader: h}, &out); status != gofuse.OK || out.Fh == 0 {
		f.t.Fatalf("OPENDIR = %v, handle %d", status, out.Fh)
	}
	f.callbacks.ReleaseDir(&gofuse.ReleaseIn{InHeader: h, Fh: out.Fh})
}

func (f *batchScopeFixture) expectOpenBytes(ino uint64, want string) {
	f.t.Helper()
	var out gofuse.OpenOut
	header := f.header(ino)
	if status := f.callbacks.Open(nil, &gofuse.OpenIn{InHeader: header}, &out); status != gofuse.OK || out.Fh == 0 {
		f.t.Fatalf("OPEN inode %d = %v, handle %d", ino, status, out.Fh)
	}
	defer f.callbacks.Release(nil, &gofuse.ReleaseIn{InHeader: header, Fh: out.Fh})
	buf := make([]byte, len(want))
	result, status := f.callbacks.Read(nil, &gofuse.ReadIn{InHeader: header, Fh: out.Fh, Size: uint32(len(buf))}, buf)
	if status != gofuse.OK {
		f.t.Fatalf("READ inode %d = %v", ino, status)
	}
	defer result.Done()
	data, status := result.Bytes(buf)
	if status != gofuse.OK || string(data) != want {
		f.t.Fatalf("READ inode %d = %q, %v, want %q", ino, data, status, want)
	}
}

func (f *batchScopeFixture) expectBatches(want ...string) {
	f.t.Helper()
	f.batchMu.Lock()
	defer f.batchMu.Unlock()
	if len(want) == 0 && len(f.batches) == 0 {
		return
	}
	if len(f.batches) != 1 || !slices.Equal(f.batches[0], want) {
		f.t.Fatalf("batch POSTs = %v, want just %v", f.batches, want)
	}
}

func TestPublishedInterruptedDirectoryWaiter(t *testing.T) {
	x := newBatchScopeFixture(t)
	x.holdList.Store(true)
	ctx, interrupt := context.WithCancel(t.Context())
	defer interrupt()
	done := make(chan gofuse.Status, 1)
	go func() {
		dh := &dirHandle{ino: x.goDir, path: batchScopeGo, pinnedAtOpen: true}
		done <- x.fs.loadDirEntries(ctx, dh, fs.Op{Kind: fs.OpList, Path: batchScopeGo, Ino: x.goDir, Caller: fs.CallerFrom(x.header(x.goDir))})
	}()
	awaitUnlinkTest(t, x.listHeld)
	boundFS, _, _ := x.fs.bindingScope(batchScopeGo)
	key := fmt.Sprintf("dir:%p:%d:%d:%s", boundFS.client, x.fs.viewGen.Load(), x.fs.epoch.Epoch(batchScopeGo), batchScopeGo)
	follower := x.fs.publishedBatch.flight.DoChan(key, func() (any, error) { return nil, nil })
	interrupt()
	x.releaseList()
	if st := awaitUnlinkTest(t, done); st != gofuse.OK {
		t.Errorf("directory load: %v", st)
	}
	if r := awaitUnlinkTest(t, follower); r.Err != nil || !r.Shared || r.Val == nil {
		t.Errorf("shared list: %+v", r)
	}
	if got := x.listings.Load(); got != 1 {
		t.Errorf("got %d lists, want one shared request without fallback", got)
	}
}

func TestPublishedInterruptBeforeDirectoryPublication(t *testing.T) {
	x := newBatchScopeFixture(t)
	ctx, interrupt := context.WithCancel(t.Context())
	defer interrupt()
	orig := x.fs.bindingChain
	chain, err := fs.NewChain(fs.HandlerFunc(func(inner context.Context, op *fs.Op, _ fs.Next) (fs.Result, error) {
		res, err := orig.Dispatch(inner, op)
		if op.Kind == fs.OpList && op.ListSnapshot != nil && op.ListSnapshot.Used {
			interrupt()
		}
		return res, err
	}))
	if err != nil {
		t.Fatal(err)
	}
	x.fs.bindingChain = chain
	dh := &dirHandle{ino: x.goDir, path: batchScopeGo, pinnedAtOpen: true}
	st := x.fs.loadDirEntries(ctx, dh, fs.Op{Kind: fs.OpList, Path: batchScopeGo, Ino: x.goDir, Caller: fs.CallerFrom(x.header(x.goDir))})
	if ctx.Err() == nil || st != gofuse.OK || len(dh.entries) != 2 {
		t.Errorf("interrupt=%v status=%v entries=%d", ctx.Err(), st, len(dh.entries))
	}
	x.openDirectory()
	if got := x.listings.Load(); got != 1 {
		t.Errorf("snapshot was not reused: %d lists", got)
	}
}

func TestPublishedInterruptedPathAttr(t *testing.T) {
	for _, kind := range []fs.OpKind{fs.OpLookup, fs.OpGetAttr} {
		t.Run(kind.String(), func(t *testing.T) {
			x := newBatchScopeFixture(t)
			ctx, interrupt := context.WithCancel(t.Context())
			interrupt()
			op := fs.Op{Kind: kind, Path: batchScopeA, Ino: x.goDir, Caller: fs.CallerFrom(x.header(x.goDir))}
			if kind == fs.OpGetAttr {
				op.Ino = x.lookup(x.goDir, "a.go", gofuse.OK).NodeId
			}
			res, _, err := x.fs.dispatchPathAttr(ctx, &op, false)
			if err != nil || res.Attr == nil || res.Attr.ResourceID != batchScopeIdentity(batchScopeA) {
				t.Errorf("attr=%+v err=%v", res.Attr, err)
			}
		})
	}
}

func TestPublishedWorkspaceSweep(t *testing.T) {
	x := newBatchScopeFixture(t)
	f := x.fs
	x.openDirectory()
	b := x.lookup(x.goDir, "b.go", gofuse.OK)
	x.expectOpenBytes(b.NodeId, "remote-b")
	cache := f.publishedBatch.cache
	id := batchScopeIdentity(batchScopeB)
	gen := f.publishedGen.Load()
	key := f.publishedSmallCacheKey(batchScopeB, id, gen)
	for _, kind := range []fs.EventKind{fs.EventCheckout, fs.EventUnverified, fs.EventUnverified} {
		cache.StoreOwned(batchScopeB, []byte("ordinary"), 8)
		f.events.Emit(fs.Event{Kind: kind, Path: "/", WorkspaceOnly: true})
		if _, hit := cache.ReadCached(batchScopeB, 8); hit {
			t.Fatal("D survived sweep")
		}
		if data, hit := cache.ReadPublishedCached(key, 8); !hit || string(data) != "remote-b" {
			t.Fatal("lost A bytes")
		}
		x.openDirectory()
		x.expectOpenBytes(b.NodeId, "remote-b")
	}
	x.expectBatches(batchScopeA, batchScopeB)
	if x.listings.Load() != 1 {
		t.Fatalf("repeated source LIST: %d", x.listings.Load())
	}
	f.events.Emit(fs.Event{Kind: fs.EventCheckout, Path: "/", KernelInvalidate: true})
	if _, hit := cache.ReadPublishedCached(key, 8); hit || f.publishedGen.Load() == gen ||
		len(f.publishedOpens.entries) != 0 || len(f.publishedBatch.dirs) != 0 {
		t.Fatal("auth checkout retained published state")
	}
}

func TestPublishedWorkspaceLateDirectory(t *testing.T) {
	x := newBatchScopeFixture(t)
	f := x.fs
	req := f.publishedDirectory(batchScopeGo, x.goDir, f.viewGen.Load(), fs.Caller{})
	rows := req.load(t.Context())
	if len(rows) != 2 {
		t.Fatalf("rows = %d", len(rows))
	}
	f.events.Emit(fs.Event{Kind: fs.EventCheckout, Path: "/", WorkspaceOnly: true})
	if req.finish(t.Context(), true, true, rows) {
		t.Fatal("pre-reset listing installed a merged view")
	}
	x.openDirectory()
	if x.listings.Load() != 2 {
		t.Fatal("late result crossed workspace reset")
	}
}

func TestPublishedWorkspaceKeyIsolation(t *testing.T) {
	x := newBatchScopeFixture(t)
	f := x.fs
	cache := f.publishedBatch.cache
	gen := f.publishedGen.Load()
	old := f.publishedSmallCacheKey(batchScopeB, "same", gen)
	cache.StorePublishedOwned(old, []byte("A"), 8)
	cache.StoreOwned(batchScopeB, []byte("D"), 8)
	f.bindings.Store(testBindingMap(t, x.client, batchScopeGo, secondFSID).Load())
	next := f.publishedSmallCacheKey(batchScopeB, "same", gen)
	if _, hit := cache.ReadPublishedCached(next, 8); hit {
		t.Fatal("B reused A after switch")
	}
	cache.StorePublishedOwned(next, []byte("B"), 8)
	for k, want := range map[string]string{batchScopeB: "D", old: "A", next: "B"} {
		if data, hit := cache.ReadCached(k, 8); !hit || string(data) != want {
			t.Fatalf("%q = %q, want %s", k, data, want)
		}
	}
}

func TestPublishedWorkspaceBatchInFlight(t *testing.T) {
	for _, tc := range []struct {
		name string
		e    fs.Event
		want bool
	}{
		{"workspace", fs.Event{Kind: fs.EventCheckout, WorkspaceOnly: true}, true},
		{"gap", fs.Event{Kind: fs.EventUnverified, WorkspaceOnly: true}, true},
		{"auth", fs.Event{Kind: fs.EventCheckout, KernelInvalidate: true}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			x := newBatchScopeFixture(t)
			x.openDirectory()
			b := x.lookup(x.goDir, "b.go", gofuse.OK)
			entry, _ := x.fs.inodes.GetEntry(b.NodeId)
			gen := x.fs.publishedGen.Load()
			key := x.fs.publishedSmallCacheKey(batchScopeB, entry.ResourceID, gen)
			x.holdBatch.Store(true)
			done := make(chan struct{})
			go func() {
				defer close(done)
				x.fs.fetchPublishedSmallOpen(t.Context(), batchScopeB, entry, fs.CallerFrom(x.header(b.NodeId)), gen)
			}()
			select {
			case <-x.listHeld:
			case <-time.After(3 * time.Second):
				t.Fatal("batch not started")
			}
			tc.e.Path = "/"
			x.fs.events.Emit(tc.e)
			x.releaseList()
			select {
			case <-done:
			case <-time.After(3 * time.Second):
				t.Fatal("batch still held")
			}
			data, hit := x.fs.publishedBatch.cache.ReadPublishedCached(key, 8)
			if hit != tc.want || hit && string(data) != "remote-b" {
				t.Fatalf("late batch hit=%t data=%q", hit, data)
			}
		})
	}
}
