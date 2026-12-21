//go:build linux || darwin

package fuse

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/extensions/cache"
	"github.com/mem9-ai/drive9/pkg/fs"
)

const (
	extentTestBinding = "/deps/go"
	extentTestFile    = extentTestBinding + "/tool"
	extentTestBlock   = 1 << 20
	extentTestSize    = 8 * extentTestBlock
)

type publishedExtentTestRequest struct {
	fsID, span string
}

type publishedExtentTestFixture struct {
	t                 *testing.T
	f                 *FS
	cb                *viewRequestFS
	switcher          *mountViewSwitch
	server            *httptest.Server
	cache             *cache.Cache
	now               time.Time
	advance           atomic.Int64
	expired, rejected atomic.Bool
	forceHole         atomic.Bool
	mu                sync.Mutex
	plans, objects    []publishedExtentTestRequest
	holdObjects       atomic.Bool
	objectWaiters     atomic.Int32
	bothObjects       chan struct{}
	data              [2][]byte
}

func newPublishedExtentTest(t *testing.T, optimized, paged bool) *publishedExtentTestFixture {
	t.Helper()
	const contextHeader = "X-Drive9-Read-Context"
	const apiKey = "consumer-test"
	x := &publishedExtentTestFixture{t: t, now: time.Now(), bothObjects: make(chan struct{})}
	x.data = [2][]byte{bytes.Repeat([]byte{'a'}, extentTestSize), bytes.Repeat([]byte{'b'}, extentTestSize)}
	const hole = extentTestBlock + extentTestBlock/2
	const holeEnd = hole + extentTestBlock/4
	if paged {
		clear(x.data[0][hole:holeEnd])
		clear(x.data[1][hole:holeEnd])
	}
	x.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case "/v1/status":
			_, _ = w.Write([]byte(`{"tenant_id":"consumer"}`))
		case fixturePrefix + "/tool", "/v1/published-fs/" + secondFSID + "/v1/fs/tool":
			fsID := fixtureFSID
			version := "1"
			if !strings.HasPrefix(req.URL.Path, fixturePrefix) {
				fsID, version = secondFSID, "2"
			}
			w.Header().Set("X-Drive9-Published-FS-ID", fsID)
			if req.Header.Get(contextHeader) != "" {
				t.Error("unexpected read token")
			}
			tag := req.Header.Get("If-Match")
			span := req.Header.Get("Range")
			x.mu.Lock()
			x.plans = append(x.plans, publishedExtentTestRequest{fsID, span})
			x.mu.Unlock()
			var first, last int64
			if _, err := fmt.Sscanf(span, "bytes=%d-%d", &first, &last); err != nil || req.Method != http.MethodGet ||
				req.Header.Get("Authorization") != "Bearer "+apiKey || req.Header.Get("X-Dat9-Extent-Read-Plan") != "1" {
				t.Errorf("invalid plan request: %s range=%q", req.Method, span)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if tag != "" && tag != strconv.Quote("published_file_"+version) {
				t.Errorf("wrong If-Match %q", tag)
			}
			if version == "1" && x.expired.Load() {
				w.WriteHeader(http.StatusPreconditionFailed)
				return
			}
			end := min(last+1, extentTestSize)
			var next int64
			if paged && tag != "" && end-first > extentTestBlock/2 {
				end = first + extentTestBlock/2
				next = end
			}
			plan := client.ExtentReadPlan{
				Size: extentTestSize, NextOffset: next,
				URLExpiresAt: x.time().Add(15 * time.Minute).Format(time.RFC3339),
			}
			for offset := first; offset < end; {
				until := end
				zero := paged && offset >= hole && offset < holeEnd
				switch {
				case paged && offset < hole:
					until = min(until, hole)
				case zero:
					until = min(until, holeEnd)
				}
				if x.forceHole.Load() && x.rejected.Load() {
					zero = true
				}
				block := client.ExtentReadPlanBlock{FileOffset: offset, Length: until - offset, Zero: zero}
				if !zero {
					block.BlockOffset = offset
					block.URL = "http://" + req.Host + "/objects/" + version
				}
				plan.Blocks = append(plan.Blocks, block)
				offset = until
			}
			w.Header().Set("X-Dat9-Resource-ID", "published_file_"+version)
			w.Header().Set("X-Dat9-Revision", "5")
			w.Header().Set("ETag", strconv.Quote("published_file_"+version))
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Dat9-Content-Layout", "extent")
			w.WriteHeader(http.StatusPartialContent)
			if err := json.NewEncoder(w).Encode(plan); err != nil {
				t.Errorf("write plan: %v", err)
			}
		case "/objects/1", "/objects/2":
			span := req.Header.Get("Range")
			version := strings.TrimPrefix(req.URL.Path, "/objects/")
			x.mu.Lock()
			x.objects = append(x.objects, publishedExtentTestRequest{version, span})
			x.mu.Unlock()
			if req.Header.Get("Authorization") != "" || req.Header.Get(contextHeader) != "" || req.Header.Get("If-Match") != "" || span == "" {
				t.Errorf("invalid object request: range=%q, authorization/context leaked", span)
			}
			if x.forceHole.Load() && !x.rejected.Swap(true) {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			if paged && version == "1" && span == fmt.Sprintf("bytes=%d-%d", holeEnd, 2*extentTestBlock-1) && !x.rejected.Swap(true) {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			if x.holdObjects.Load() {
				if x.objectWaiters.Add(1) == 2 {
					close(x.bothObjects)
				}
				select {
				case <-x.bothObjects:
				case <-req.Context().Done():
					return
				case <-time.After(3 * time.Second):
					t.Error("the concurrent READ did not independently reach the object server")
				}
			}
			index, _ := strconv.Atoi(version)
			http.ServeContent(w, req, "tool", time.Time{}, bytes.NewReader(x.data[index-1]))
		default:
			t.Errorf("unexpected request %s %s", req.Method, req.URL)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(x.server.Close)
	x.f = newTestFS(t, newMemCore())
	x.f.defaultPermissions = true
	cl := client.New(x.server.URL, apiKey)
	x.f.rootTag = "/"
	x.f.bindings = testBindingMap(t, cl, extentTestBinding, fixtureFSID)
	if optimized {
		var err error
		x.cache, err = cache.New(cache.Options{MaxSize: 16 << 20, RemoteRoot: "/"})
		if err != nil {
			t.Fatal(err)
		}
		x.f.publishedBatch = &publishedSmallBatch{cache: x.cache}
		x.f.publishedOpens = &publishedOpenCache{now: x.time}
	}
	x.cb = &viewRequestFS{inner: x.f}
	x.switcher = &mountViewSwitch{baseClient: cl, remoteRoot: "/", adapter: x.cb, current: &mountRuntime{fs: x.f}, notifier: &viewCacheProbe{}}
	return x
}

func (x *publishedExtentTestFixture) time() time.Time {
	return x.now.Add(time.Duration(x.advance.Load()))
}

type publishedExtentTestFD struct {
	ino, fh uint64
}

func (x *publishedExtentTestFixture) open(version string) publishedExtentTestFD {
	x.t.Helper()
	x.f.inodes.Lookup("/deps", true, 0, x.now)
	x.f.inodes.Lookup(extentTestBinding, true, 0, x.now)
	fsID := fixtureFSID
	if version == "2" {
		fsID = secondFSID
	}
	ino := x.f.inodes.lookupWithFSID(extentTestFile, "published_file_"+version, fsID, 1, false, extentTestSize, x.now)
	x.f.inodes.UpdateRevision(ino, 5)
	in := gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: ino}}
	var out gofuse.OpenOut
	if st := x.cb.Open(nil, &in, &out); st != gofuse.OK || out.Fh == 0 {
		x.t.Fatalf("OPEN %s = %v, fh=%d", version, st, out.Fh)
	}
	x.t.Cleanup(func() { x.cb.Release(nil, &gofuse.ReleaseIn{InHeader: in.InHeader, Fh: out.Fh}) })
	return publishedExtentTestFD{ino, out.Fh}
}

func (x *publishedExtentTestFixture) read(fd publishedExtentTestFD, off uint64, size int, version int) gofuse.Status {
	x.t.Helper()
	buf := make([]byte, size)
	in := gofuse.ReadIn{InHeader: gofuse.InHeader{NodeId: fd.ino}, Fh: fd.fh, Offset: off, Size: uint32(size)}
	result, st := x.cb.Read(nil, &in, buf)
	if st != gofuse.OK {
		return st
	}
	defer result.Done()
	got, status := result.Bytes(buf)
	if status != gofuse.OK || !bytes.Equal(got, x.data[version-1][int(off):int(off)+size]) {
		x.t.Errorf("READ %d+%d returned wrong L%d bytes or %v", off, size, version, status)
	}
	return status
}

func (x *publishedExtentTestFixture) counts() (int, int) {
	x.mu.Lock()
	defer x.mu.Unlock()
	return len(x.plans), len(x.objects)
}

func TestPublishedExtentPlanReuse(t *testing.T) {
	for _, tc := range []struct {
		name      string
		optimized bool
		plans     int
	}{{"exact ranges", false, 9}, {"reuse", true, 3}} {
		t.Run(tc.name, func(t *testing.T) {
			x := newPublishedExtentTest(t, tc.optimized, false)
			fd := x.open("1")
			for i := range 8 {
				if st := x.read(fd, uint64(i*extentTestBlock), extentTestBlock, 1); st != gofuse.OK {
					t.Fatalf("READ block %d = %v", i, st)
				}
			}
			if plans, objects := x.counts(); plans != tc.plans || objects != 8 {
				t.Fatalf("Drive9 plan GETs=%d object Range GETs=%d, want %d and 8", plans, objects, tc.plans)
			}
			if !tc.optimized {
				return
			}
			x.cache.InvalidateAll()
			x.holdObjects.Store(true)
			done := make(chan gofuse.Status, 2)
			for range 2 {
				go func() { done <- x.read(fd, 2*extentTestBlock, 256, 1) }()
			}
			for range 2 {
				if st := <-done; st != gofuse.OK {
					t.Fatalf("random concurrent READ = %v", st)
				}
			}
			if plans, objects := x.counts(); plans != 4 || objects != 10 {
				t.Fatalf("random concurrent READs used %d plans and %d object GETs, want 4 and 10", plans, objects)
			}
			x.holdObjects.Store(false)
			x.cache.InvalidateAll()
			x.advance.Store(int64(16 * time.Minute))
			if st := x.read(fd, 2*extentTestBlock, 256, 1); st != gofuse.OK {
				t.Fatalf("READ after URL deadline = %v", st)
			}
			if plans, objects := x.counts(); plans != 5 || objects != 11 {
				t.Fatalf("expired URL used %d plans and %d object GETs, want 5 and 11", plans, objects)
			}
		})
	}
}

func TestPublishedExtentColdOpenSurvivesRebind(t *testing.T) {
	x := newPublishedExtentTest(t, true, true)
	old := x.open("1")
	if plans, objects := x.counts(); plans != 1 || objects != 0 {
		t.Fatalf("unread OPEN used %d Drive9 and %d object GETs, want 1 and 0", plans, objects)
	}
	_, retired := x.f.preparePathRefresh(extentTestBinding, extentTestBinding)
	x.f.bindings.Store(testBindingMap(t, x.switcher.baseClient, extentTestBinding, secondFSID).Load())
	x.f.refreshPathCaches(extentTestBinding, extentTestBinding, retired)
	fresh := x.open("2")
	if fresh.ino == old.ino || x.read(fresh, 4096, 256, 2) != gofuse.OK {
		t.Fatal("first nonzero read did not use the new binding")
	}
	if plans, objects := x.counts(); plans != 2 || objects != 1 {
		t.Fatalf("first L2 READ used another Drive9 GET: plans %d, objects %d", plans, objects)
	}
	if st := x.read(old, extentTestBlock, extentTestBlock, 1); st != gofuse.OK || !x.rejected.Load() {
		t.Fatalf("unread L1 fd did not span the hole and refresh its URL: %v", st)
	}
	if plans, objects := x.counts(); plans != 5 || objects != 4 {
		t.Fatalf("cross-page and 403 L1 read: plans %d, objects %d, want 5 and 4", plans, objects)
	}
	x.expired.Store(true)
	x.advance.Store(int64(29 * time.Minute))
	if st := x.read(old, extentTestBlock, 256, 1); st != gofuse.Status(syscall.ESTALE) {
		t.Fatalf("expired original pin READ = %v, want ESTALE", st)
	}
	if plans, objects := x.counts(); plans != 6 || objects != 4 {
		t.Fatalf("expired pin READ fetched object bytes: plans %d, objects %d", plans, objects)
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	for _, req := range x.plans[2:] {
		if req.fsID != fixtureFSID {
			t.Errorf("old-fd range %s used FS ID %q", req.span, req.fsID)
		}
	}
}

func TestPublishedExtentRefreshRejectsHole(t *testing.T) {
	x := newPublishedExtentTest(t, true, false)
	fd := x.open("1")
	h := x.f.openHandle(fd.fh).(*publishedFileHandle)
	before, _ := x.counts()
	x.forceHole.Store(true)
	if n, err := h.readWithPlan(t.Context(), 0, make([]byte, 4)); err == nil || n != 0 {
		t.Fatalf("replacement hole returned n=%d err=%v", n, err)
	}
	if plans, objects := x.counts(); plans != before+1 || objects != 1 {
		t.Fatalf("plans=%d before=%d objects=%d", plans, before, objects)
	}
	if _, ok := h.cachedExtentBlock(0, x.time()); ok {
		t.Fatal("cached a hole after a data block failed")
	}
}

func TestPublishedExtentPageBudget(t *testing.T) {
	x := newPublishedExtentTest(t, true, false)
	fd := x.open("1")
	handle := x.f.openHandle(fd.fh).(*publishedFileHandle)
	handle.discardExtentPageLocked()
	x.f.publishedBatch.planBytes = publishedExtentMemoBudget
	before, _ := x.counts()
	if st := x.read(fd, 6*extentTestBlock, 128, 1); st != gofuse.OK {
		t.Fatal(st)
	}
	if handle.page != nil {
		t.Fatal("unexpectedly cached the plan")
	}
	if plans, objects := x.counts(); plans != before+1 || objects != 1 {
		t.Fatalf("budget fallback: %d extra plans, %d object reads", plans-before, objects)
	}
}

func TestPublishedWorkspaceReadFence(t *testing.T) {
	for _, workspace := range []bool{true, false} {
		t.Run(fmt.Sprintf("workspace=%t", workspace), func(t *testing.T) {
			x := newPublishedExtentTest(t, true, false)
			fd := x.open("1")
			x.holdObjects.Store(true)
			done := make(chan gofuse.Status, 1)
			go func() { done <- x.read(fd, 0, 4096, 1) }()
			waitFor(t, 2*time.Second, func() bool { return x.objectWaiters.Load() == 1 })
			x.f.events.Emit(fs.Event{Kind: fs.EventCheckout, Path: "/", WorkspaceOnly: workspace})
			x.holdObjects.Store(false)
			close(x.bothObjects)
			if st := <-done; st != gofuse.EAGAIN {
				t.Fatalf("stale kernel response = %v", st)
			}
			if st := x.read(fd, 0, 4096, 1); st != gofuse.OK {
				t.Fatalf("pinned retry = %v", st)
			}
			want := 2
			if workspace {
				want = 1
			}
			if _, got := x.counts(); got != want {
				t.Fatalf("object GETs = %d, want %d", got, want)
			}
		})
	}
}
