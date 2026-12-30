package published

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
	"github.com/mem9-ai/drive9/pkg/inofs"
	"github.com/mem9-ai/drive9/pkg/inofs/extensions/cache"
	"github.com/mem9-ai/drive9/pkg/inofs/extensions/remote"
	"github.com/mem9-ai/drive9/pkg/inofs/extensions/writeback"
)

// Record HTTP attempts, including retries. Logical groups are asserted at Open.
type demandRequest struct {
	Op           string            `json:"-"`
	View         client.V2MetaView `json:"view"`
	NodeID       string            `json:"node_id"`
	NodeIDs      []string          `json:"node_ids"`
	Name         string            `json:"name"`
	DirID        string            `json:"dir_id"`
	Limit        int               `json:"limit"`
	Cursor       string            `json:"cursor"`
	IncludeAttrs bool              `json:"include_attrs"`
}

type demandServer struct {
	driveID   string
	t         *testing.T
	files     int
	mu        sync.Mutex
	requests  []demandRequest
	intercept func(http.ResponseWriter, demandRequest) bool
}

func (s *demandServer) batchCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, req := range s.requests {
		if req.Op == "batch-read" {
			n++
		}
	}
	return n
}

func (s *demandServer) calls(op string) []demandRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	var calls []demandRequest
	for _, req := range s.requests {
		if req.Op == op {
			calls = append(calls, req)
		}
	}
	return calls
}

func demandID(i int) string { return fmt.Sprintf("f%04d", i) }

func demandData(id string) []byte {
	return bytes.Repeat([]byte(id+"..."), 128)
}

func demandAttr(id string) client.V2MetaAttr {
	if id == "root" {
		return client.V2MetaAttr{NodeID: id, Kind: client.V2MetaKindDir, Revision: 1, Mode: 0755, Nlink: 2}
	}
	return client.V2MetaAttr{NodeID: id, Kind: client.V2MetaKindFile, Revision: 2, Mode: 0644, Nlink: 1, Size: 1024, StorageType: "db9", ContentLayout: "single"}
}

func (s *demandServer) attr(id string) client.V2MetaAttr {
	a := demandAttr(id)
	if s.files == 781 && id == demandID(781) {
		a.Size = 50001
	}
	return a
}

func (s *demandServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var req demandRequest
	if r.Method == http.MethodGet {
		req.View = client.V2MetaView{Kind: client.V2MetaViewKind(r.URL.Query().Get("view")), DriveID: r.URL.Query().Get("drive_id"), LayerID: r.URL.Query().Get("layer_id")}
	} else if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		s.t.Error(err)
		w.WriteHeader(400)
		return
	}
	req.Op = strings.TrimPrefix(r.URL.Path, "/v2/meta/")
	if req.View != (client.V2MetaView{Kind: client.V2MetaViewPublished, DriveID: s.driveID}) {
		s.t.Errorf("unexpected view %+v for %s", req.View, req.Op)
	}
	s.mu.Lock()
	s.requests = append(s.requests, req)
	hook := s.intercept
	s.mu.Unlock()
	w.Header().Set(client.V2MetaPublishedFSIDHeader, req.View.DriveID)
	w.Header().Set("Content-Type", "application/json")
	if hook != nil && hook(w, req) {
		return
	}
	var body any
	switch req.Op {
	case "capabilities":
		body = client.V2MetaCapabilitiesResponse{
			DriveID: req.View.DriveID, View: req.View, RootID: "root", ReadOnly: true, BaseRootPath: "/",
			SupportedViews: []string{"published"}, PseudoRoots: []string{},
			Capabilities: client.V2MetaCapabilities{
				MaxBatchReadItems: 128, MaxBatchReadBytes: 4 << 20, InlineThreshold: 50000,
				MaxInlineBytes: 50000, MaxBlockSize: 1 << 20, MaxReadPlanBlocks: 8, ChunkWindowSize: 1 << 20,
			},
		}
	case "getattr":
		body = client.V2MetaGetAttrResponse{Attr: s.attr(req.NodeID)}
	case "lookup":
		body = client.V2MetaLookupResponse{Attr: s.attr(req.Name)}
	case "readdir":
		if !req.IncludeAttrs || req.DirID != "root" || req.Limit <= 0 {
			s.t.Errorf("bad readdir %+v", req)
			w.WriteHeader(400)
			return
		}
		start := 0
		if req.Cursor != "" {
			var err error
			start, err = strconv.Atoi(strings.TrimPrefix(req.Cursor, "after/"))
			if err != nil || start <= 0 || start >= s.files {
				s.t.Errorf("bad cursor %q", req.Cursor)
				w.WriteHeader(400)
				return
			}
		}
		page := client.V2MetaReadDirResponse{Entries: []client.V2MetaDirEntry{}}
		end := min(s.files, start+min(128, req.Limit))
		for i := start + 1; i <= end; i++ {
			a := s.attr(demandID(i))
			page.Entries = append(page.Entries, client.V2MetaDirEntry{Name: a.NodeID, NodeID: a.NodeID, Kind: a.Kind, Attr: &a})
		}
		if end < s.files {
			page.NextCursor = fmt.Sprintf("after/%d", end)
		}
		body = page
	case "read-plan":
		a := s.attr(req.NodeID)
		data := demandData(req.NodeID)
		if a.Size == 50001 {
			data = bytes.Repeat([]byte("L"), 50001)
		}
		body = client.V2MetaReadPlanResponse{Attr: a, InlineDataBase64: base64.StdEncoding.EncodeToString(data)}
	case "batch-read":
		resp := client.V2MetaBatchReadResponse{}
		for _, id := range req.NodeIDs {
			a := demandAttr(id)
			resp.Items = append(resp.Items, client.V2MetaBatchItem{NodeID: id, Status: client.V2MetaBatchStatusOK, Revision: a.Revision, Attr: &a, InlineDataBase64: base64.StdEncoding.EncodeToString(demandData(id))})
		}
		body = resp
	default:
		s.t.Errorf("unexpected request %s", req.Op)
		w.WriteHeader(400)
		return
	}
	_ = json.NewEncoder(w).Encode(body)
}

func newDemandRouter(t *testing.T, n int, configure func(*Config)) (*Router, uint64, *demandServer) {
	t.Helper()
	s := &demandServer{t: t, files: n, driveID: "drive_a"}
	srv := httptest.NewServer(s)
	t.Cleanup(srv.Close)
	prefetch := false
	cfg := Config{Main: newFakeMain(), Client: client.New(srv.URL, "test"), Cache: cache.Config{
		PrefetchOnReadDir: &prefetch, PrefetchMaxFiles: 32, PrefetchMaxFileBytes: 50000, PrefetchMaxBytes: 1048576,
		MaxDataBytes: 1 << 20, BlockSize: 64 << 10, ParallelReadConcurrency: 2,
	}}
	if configure != nil {
		configure(&cfg)
	}
	r, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := r.Stop(context.Background()); err != nil {
			t.Error(err)
		}
	})
	target, err := r.NewTarget(TargetSpec{FSID: "drive_a"})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.ActivateBinding(target, "/deps"); err != nil {
		t.Fatal(err)
	}
	root, err := r.Lookup(t.Context(), inofs.RootIno, "deps")
	if err != nil {
		t.Fatal(err)
	}
	if c := r.cfg.Cache; configure == nil && (*c.PrefetchOnReadDir || c.PrefetchMaxFiles != 32 || c.PrefetchMaxFileBytes != 50000 || c.PrefetchMaxBytes != 1048576) {
		t.Fatalf("unexpected cache config %+v", c)
	}
	if configure == nil {
		// Inspect the constructed branch without exposing private cache tuning in production.
		c := reflect.ValueOf(target.branch.(*cache.FS)).Elem().FieldByName("cfg")
		flag := c.FieldByName("PrefetchOnReadDir")
		if flag.IsNil() || flag.Elem().Bool() || c.FieldByName("PrefetchMaxFiles").Int() != 32 ||
			c.FieldByName("PrefetchMaxFileBytes").Int() != 50000 || c.FieldByName("PrefetchMaxBytes").Int() != 1048576 {
			t.Fatal("effective Published cache settings differ from the fixed test configuration")
		}
	}
	return r, root.Ino, s
}

func checkDemandRead(t *testing.T, f inofs.File, id string) {
	t.Helper()
	buf := make([]byte, 1024)
	if n, err := f.ReadAt(t.Context(), 0, buf); err != nil || n != len(buf) || !bytes.Equal(buf, demandData(id)) {
		t.Fatalf("read %s n=%d err=%v, bad content or count", id, n, err)
	}
}

func checkGroup(t *testing.T, req demandRequest, first, last int) {
	t.Helper()
	var want []string
	for i := first; i <= last; i++ {
		want = append(want, demandID(i))
	}
	if !slices.Equal(req.NodeIDs, want) {
		t.Fatalf("batch %v, want %v", req.NodeIDs, want)
	}
}

func TestDemandFirstOpen(t *testing.T) {
	r, root, s := newDemandRouter(t, 96, nil)
	ctx := inofs.WithCaller(t.Context(), 1001, 1001)
	entries, err := r.ReadDir(ctx, root)
	if err != nil || len(entries) != 96 {
		t.Fatalf("list n=%d err=%v", len(entries), err)
	}
	for range 2 {
		if _, err := r.ReadDir(ctx, root); err != nil {
			t.Fatal(err)
		}
	}
	if len(s.calls("batch-read"))+len(s.calls("read-plan")) != 0 {
		t.Fatal("listing fetched content")
	}
	order := []int{1, 2, 31, 33, 65}
	for i := 1; i <= 96; i++ {
		order = append(order, i)
	}
	for step, i := range order {
		f, err := r.Open(ctx, entries[i-1].Ino, 0)
		if err != nil {
			t.Fatal(err)
		}
		before := len(s.calls("batch-read"))
		want := 1
		if step >= 3 {
			want = 2
		}
		if step >= 4 {
			want = 3
		}
		if before != want {
			t.Errorf("Open #%d file %d: batches=%d want %d", step, i, before, want)
		}
		checkDemandRead(t, f, demandID(i))
		if len(s.calls("batch-read")) != before {
			t.Fatal("batch started on Read")
		}
		if err := f.Release(ctx); err != nil {
			t.Fatal(err)
		}
		if len(s.calls("batch-read")) != before {
			t.Fatal("batch started on Release")
		}
	}
	batches := s.calls("batch-read")
	plans := s.calls("read-plan")
	t.Logf("caller permission checks via %d opens, getattr=%d lookup=%d readdir=%d batches=%d read-plan=%d", len(order), len(s.calls("getattr")), len(s.calls("lookup")), len(s.calls("readdir")), len(batches), len(plans))
	if len(batches) != 3 || len(plans) != 0 {
		t.Fatal("want exactly three batches, zero read-plan")
	}
	for i, req := range batches {
		checkGroup(t, req, i*32+1, i*32+32)
	}
}

type demandMain struct {
	*countingBatchMain
	reads atomic.Int32
}

func (m *demandMain) ReadAt(ctx context.Context, ino uint64, off int64, dst []byte) (int, error) {
	m.reads.Add(1)
	return m.mem.ReadAt(ctx, ino, off, dst)
}

func TestDemandMainControl(t *testing.T) {
	for _, mode := range []string{"writable", "read-only", "exclusive"} {
		for _, active := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/active=%v", mode, active), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					ctx := t.Context()
					main := &demandMain{countingBatchMain: &countingBatchMain{fakeMain: newFakeMain()}}
					a := seedFile(t, main.mem, inofs.RootIno, "f0001", "main")
					var top inofs.Filesystem = cache.New(main, cache.Config{Exclusive: mode == "exclusive", PrefetchOnReadDir: &active, MaxDataBytes: 1 << 20})
					ro := mode == "read-only"
					if !ro {
						wb, err := writeback.New(top, writeback.Config{Policy: writeback.PolicyCloseSync, Exclusive: mode == "exclusive"})
						if err != nil {
							t.Fatal(err)
						}
						top = wb
					}
					r, err := New(Config{Main: top, ReadOnly: NewReadOnlyState(ro)})
					if err != nil {
						t.Fatal(err)
					}
					defer func() {
						if err := r.Stop(context.Background()); err != nil {
							t.Error(err)
						}
					}()
					if err := r.Start(ctx); err != nil {
						t.Fatal(err)
					}
					if _, err := r.ReadDir(ctx, inofs.RootIno); err != nil {
						t.Fatal(err)
					}
					var batches int32
					if active {
						batches = 1
					}
					check := func(stage string, reads int32) {
						t.Helper()
						synctest.Wait()
						t.Logf("%s: pages=%d batch=%d single=%d", stage, main.readDirPageCalls.Load(), main.batchReadCalls.Load(), main.reads.Load())
						if main.readDirPageCalls.Load() != 1 || main.batchReadCalls.Load() != batches || main.reads.Load() != reads {
							t.Fatalf("unexpected Main requests at %s", stage)
						}
					}
					check("list", 0)
					f, err := r.Open(ctx, a.Ino, 0)
					if err != nil {
						t.Fatal(err)
					}
					check("open", 0)
					buf := make([]byte, 4)
					if n, err := f.ReadAt(ctx, 0, buf); err != nil || n != 4 || string(buf) != "main" {
						t.Fatalf("main n=%d err=%v data=%q", n, err, buf)
					}
					check("read", 1-batches)
					if err := f.Release(ctx); err != nil {
						t.Fatal(err)
					}
					check("release", 1-batches)
					f, err = r.Open(ctx, a.Ino, uint32(os.O_RDWR))
					if ro {
						if !errors.Is(err, inofs.ErrReadOnly) {
							t.Fatalf("read-only open: %v", err)
						}
						return
					}
					if err != nil {
						t.Fatal(err)
					}
					if n, err := f.WriteAt(ctx, 0, []byte("next")); err != nil || n != 4 {
						t.Fatalf("write %d %v", n, err)
					}
					if n, err := main.mem.ReadAt(ctx, a.Ino, 0, buf); err != nil || n != 4 || string(buf) != "main" {
						t.Fatal("premature writeback", err)
					}
					if err := f.Flush(ctx); err != nil {
						t.Fatal(err)
					}
					if n, err := main.mem.ReadAt(ctx, a.Ino, 0, buf); err != nil || n != 4 || string(buf) != "next" {
						t.Fatal("Flush did not persist write", err)
					}
					if err := f.Release(ctx); err != nil {
						t.Fatal(err)
					}
					if n, err := main.mem.ReadAt(ctx, a.Ino, 0, buf); err != nil || n != 4 || string(buf) != "next" {
						t.Fatal("missing writeback", err)
					}
					check("writeback", 1-batches)
				})
			})
		}
	}
}

func (s *demandServer) onRequest(fn func(http.ResponseWriter, demandRequest) bool) {
	s.mu.Lock()
	s.intercept = fn
	s.mu.Unlock()
}

func awaitDemand[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case result := <-ch:
		return result
	case <-time.After(5 * time.Second):
		t.Fatal("blocked waiting for demand test observation")
		var zero T
		return zero
	}
}

func TestDemandWithoutDirectory(t *testing.T) {
	r, root, s := newDemandRouter(t, 2, nil)
	ctx := t.Context()
	id := demandID(1)
	a, err := r.Lookup(ctx, root, id)
	if err != nil {
		t.Fatal(err)
	}
	f, err := r.Open(ctx, a.Ino, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Release(ctx) }()
	if len(s.calls("read-plan"))+len(s.calls("batch-read"))+len(s.calls("readdir")) != 0 {
		t.Fatal("unlisted Open did I/O")
	}
	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	signal := sync.OnceFunc(func() { close(entered) })
	s.onRequest(func(_ http.ResponseWriter, req demandRequest) bool {
		if req.Op == "read-plan" {
			signal()
			<-release
		}
		return false
	})
	read := func(ctx context.Context, done chan<- error) {
		buf := make([]byte, 1024)
		n, err := f.ReadAt(ctx, 0, buf)
		if err == nil && (n != len(buf) || !bytes.Equal(buf, demandData(id))) {
			err = errors.New("wrong bytes")
		}
		done <- err
	}
	done := make(chan error, 2)
	go read(ctx, done)
	awaitDemand(t, entered)
	joined := make(chan struct{})
	go read(interruptOnWait{ctx, sync.OnceFunc(func() { close(joined) })}, done)
	awaitDemand(t, joined)
	unblock()
	for range 2 {
		if err := awaitDemand(t, done); err != nil {
			t.Fatal(err)
		}
	}
	if len(s.calls("read-plan")) != 1 || len(s.calls("batch-read"))+len(s.calls("readdir")) != 0 {
		t.Fatal("unlisted concurrent read must share a single read-plan")
	}
}

func TestDemandFullDirectoryRejectsCycle(t *testing.T) {
	r, root, s := newDemandRouter(t, 3, nil)
	s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
		if req.Op != "readdir" {
			return false
		}
		next := map[string]string{"": "A", "A": "B", "B": "A"}[req.Cursor]
		n := len(s.calls("readdir"))
		if n > 3 {
			next = ""
		}
		a := demandAttr(demandID(n))
		_ = json.NewEncoder(w).Encode(client.V2MetaReadDirResponse{NextCursor: next, Entries: []client.V2MetaDirEntry{{Name: a.NodeID, NodeID: a.NodeID, Kind: a.Kind, Attr: &a}}})
		return true
	})
	entries, err := r.ReadDir(t.Context(), root)
	if err == nil || len(entries) != 0 || len(s.calls("readdir")) != 3 {
		t.Errorf("loop returned %d entries err=%v, %d calls", len(entries), err, len(s.calls("readdir")))
	}
	s.onRequest(nil)
	for _, i := range []int{1, 3} {
		if _, err := r.Lookup(t.Context(), root, demandID(i)); err != nil {
			t.Fatal(err)
		}
	}
	if got := len(s.calls("lookup")); got != 2 {
		t.Errorf("partial directory satisfied lookups, calls=%d", got)
	}
}

func TestDemandPageAdmissionPerStream(t *testing.T) {
	for _, invalidLeader := range []bool{false, true} {
		t.Run(fmt.Sprintf("invalidLeader=%v", invalidLeader), func(t *testing.T) {
			r, root, s := newDemandRouter(t, 3, nil)
			entered, release, joined := make(chan struct{}), make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			signal := sync.OnceFunc(func() { close(entered) })
			s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
				if req.Op != "readdir" {
					return false
				}
				if req.Cursor != "B" {
					t.Errorf("bad cursor %q", req.Cursor)
				}
				signal()
				<-release
				a := demandAttr(demandID(3))
				_ = json.NewEncoder(w).Encode(client.V2MetaReadDirResponse{NextCursor: "A", Entries: []client.V2MetaDirEntry{{Name: a.NodeID, NodeID: a.NodeID, Kind: a.Kind, Attr: &a}}})
				return true
			})
			read := func(ctx context.Context, invalid bool, done chan<- struct{}) {
				p, err := r.ReadDirPageInStream(ctx, root, "B", 128, map[string]bool{"A": invalid, "B": true}, nil)
				if invalid {
					if !errors.Is(err, remote.ErrPublishedCursor) || len(p.Entries) > 0 {
						t.Errorf("invalid stream accepted %+v %v", p, err)
					}
				} else if err != nil || len(p.Entries) != 1 || p.Entries[0].Name != demandID(3) || p.NextCursor != "A" {
					t.Errorf("valid stream rejected %+v %v", p, err)
				}
				done <- struct{}{}
			}
			done := make(chan struct{}, 2)
			go read(t.Context(), invalidLeader, done)
			awaitDemand(t, entered)
			go read(interruptOnWait{t.Context(), sync.OnceFunc(func() { close(joined) })}, !invalidLeader, done)
			awaitDemand(t, joined)
			unblock()
			awaitDemand(t, done)
			awaitDemand(t, done)
			if len(s.calls("readdir")) != 1 {
				t.Fatal("expected one shared page")
			}
			if _, err := r.Lookup(t.Context(), root, demandID(3)); err != nil || len(s.calls("lookup")) != 0 {
				t.Fatal("valid observation missing", err)
			}
		})
	}
}

func TestDemandInvalidContinuationIsNotVisible(t *testing.T) {
	r, root, s := newDemandRouter(t, 3, nil)
	s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
		if req.Op != "readdir" {
			return false
		}
		next := map[string]string{"": "cache-idx:1", "cache-idx:1": "B", "B": "cache-idx:1"}[req.Cursor]
		a := demandAttr(demandID(len(s.calls("readdir"))))
		_ = json.NewEncoder(w).Encode(client.V2MetaReadDirResponse{NextCursor: next, Entries: []client.V2MetaDirEntry{{Name: a.NodeID, NodeID: a.NodeID, Kind: a.Kind, Attr: &a}}})
		return true
	})
	seen := make(map[string]bool)
	cursor := ""
	for i := 1; i <= 3; i++ {
		page, err := r.ReadDirPageInStream(t.Context(), root, cursor, 128, seen, nil)
		if i == 3 {
			if !errors.Is(err, remote.ErrPublishedCursor) || len(page.Entries) > 0 {
				t.Fatalf("loop page %+v err=%v", page, err)
			}
			break
		}
		if err != nil || len(page.Entries) != 1 || page.Entries[0].Name != demandID(i) || page.NextCursor == "" {
			t.Fatalf("invalid page %+v err=%v", page, err)
		}
		cursor = page.NextCursor
		seen[cursor] = true
	}
	if got := s.calls("readdir"); len(got) != 3 || got[1].Cursor != "cache-idx:1" || got[2].Cursor != "B" {
		t.Fatalf("opaque token changed: %+v", got)
	}
	for i := 1; i <= 3; i++ {
		a, err := r.Lookup(t.Context(), root, demandID(i))
		if err != nil {
			t.Fatal(err)
		}
		if i == 3 {
			readDemandFile(t, r, s, a.Ino, 3, 0)
			if len(s.calls("read-plan")) != 1 {
				t.Fatal("invalid page gave X a hint")
			}
		}
	}
	if calls := s.calls("lookup"); len(calls) != 1 || calls[0].Name != demandID(3) {
		t.Fatalf("bad prefix visibility %+v", calls)
	}
}

func TestDemandOpenDoesNotListAfterLookupMisses(t *testing.T) {
	for _, open := range []bool{false, true} {
		t.Run(fmt.Sprintf("open=%v", open), func(t *testing.T) {
			r, root, s := newDemandRouter(t, 3, nil)
			entered, release := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			signal := sync.OnceFunc(func() { close(entered) })
			s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
				if req.Op == "readdir" {
					signal()
					<-release
				}
				return false
			})
			var a inofs.Attr
			for i := 1; i <= 2; i++ {
				var err error
				a, err = r.Lookup(t.Context(), root, demandID(i))
				if err != nil {
					t.Fatal(err)
				}
			}
			awaitDemand(t, entered)
			if open {
				done := make(chan error, 1)
				go func() {
					f, err := r.Open(t.Context(), a.Ino, 0)
					if err == nil {
						err = f.Release(t.Context())
					}
					done <- err
				}()
				if err := awaitDemand(t, done); err != nil {
					t.Fatal(err)
				}
			}
			if len(s.calls("readdir")) != 1 || len(s.calls("batch-read")) != 0 {
				t.Fatal("changed lookup prefetch baseline")
			}
			unblock()
		})
	}
}

func readDemandFile(t *testing.T, r *Router, s *demandServer, ino uint64, i, batches int) {
	t.Helper()
	ctx := inofs.WithCaller(t.Context(), 1001, 1001)
	f, err := r.Open(ctx, ino, 0)
	if err != nil {
		t.Fatal(err)
	}
	check := func(phase string) {
		t.Helper()
		if n := s.batchCount(); n != batches {
			t.Fatalf("%s file %d: batches=%d want %d", phase, i, n, batches)
		}
	}
	defer func() {
		if err := f.Release(ctx); err != nil {
			t.Error(err)
		}
		check("release")
	}()
	check("open")
	checkDemandRead(t, f, demandID(i))
	check("read")
}

func TestDemandPagedPrefix(t *testing.T) {
	for _, tc := range []struct {
		name          string
		files, prefix int
		fail          bool
	}{
		{"third-blocked", 417, 256, false},
		{"third-failed", 417, 256, true},
		{"fifth-blocked", 781, 512, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, root, s := newDemandRouter(t, tc.files, nil)
			entered, release := make(chan struct{}), make(chan struct{})
			signal := sync.OnceFunc(func() { close(entered) })
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
				if req.Op != "readdir" || req.Cursor != fmt.Sprintf("after/%d", tc.prefix) {
					return false
				}
				signal()
				<-release
				if !tc.fail {
					return false
				}
				w.Header().Del(client.V2MetaPublishedFSIDHeader)
				w.WriteHeader(504)
				_ = json.NewEncoder(w).Encode(client.V2MetaErrorResponse{Code: client.V2MetaErrCodeTimeout, Errno: 110, Message: "list timeout"})
				return true
			})
			var entries []inofs.DirEntry
			cursor := ""
			for len(entries) < tc.prefix {
				p, err := r.ReadDirPage(t.Context(), root, cursor, 128)
				if err != nil || len(p.Entries) != 128 || p.NextCursor != fmt.Sprintf("after/%d", len(entries)+128) {
					t.Fatalf("prefix %d: len=%d next=%q err=%v", len(entries), len(p.Entries), p.NextCursor, err)
				}
				entries = append(entries, p.Entries...)
				cursor = p.NextCursor
			}
			type result struct {
				page inofs.DirPage
				err  error
			}
			done := make(chan result, 1)
			go func() {
				p, err := r.ReadDirPage(t.Context(), root, cursor, 128)
				done <- result{p, err}
			}()
			awaitDemand(t, entered)
			if len(s.calls("batch-read"))+len(s.calls("read-plan")) != 0 {
				t.Fatal("page fetch read file contents")
			}
			for _, i := range []int{1, tc.prefix} {
				a, err := r.Lookup(t.Context(), root, demandID(i))
				if err != nil || a.Ino != entries[i-1].Ino || len(s.calls("lookup")) != 0 {
					t.Fatalf("lost prefix entry %d: %v", i, err)
				}
			}
			readDemandFile(t, r, s, entries[0].Ino, 1, 1)
			if calls := s.calls("batch-read"); len(calls) != 1 {
				t.Fatalf("first Open made %d calls", len(calls))
			} else {
				checkGroup(t, calls[0], 1, 32)
			}
			if tc.files == 417 {
				for i, e := range entries {
					readDemandFile(t, r, s, e.Ino, i+1, i/32+1)
				}
				if len(s.calls("batch-read")) != 8 || len(s.calls("read-plan")) != 0 {
					t.Fatal("confirmed prefix must cost eight batches")
				}
			}
			unblock()
			got := awaitDemand(t, done)
			if tc.fail {
				var pe *client.PublishedError
				if !errors.As(got.err, &pe) || pe.StatusCode != 504 || len(got.page.Entries) != 0 {
					t.Fatalf("lost page failure: %v", got.err)
				}
				a, err := r.Lookup(t.Context(), root, demandID(tc.prefix+1))
				if err != nil || len(s.calls("lookup")) != 1 {
					t.Fatal("unknown suffix hidden", err)
				}
				readDemandFile(t, r, s, a.Ino, tc.prefix+1, 8)
				if plans := s.calls("read-plan"); len(plans) != 1 || plans[0].NodeID != demandID(tc.prefix+1) {
					t.Fatal("unknown suffix did not single read")
				}
				return
			}
			if got.err != nil || len(got.page.Entries) != 128 || got.page.Entries[0].Name != demandID(tc.prefix+1) {
				t.Fatalf("bad continuation: %v", got.err)
			}
			entries = append(entries, got.page.Entries...)
			for cursor = got.page.NextCursor; cursor != ""; {
				p, err := r.ReadDirPage(t.Context(), root, cursor, 128)
				if err != nil || len(p.Entries) != min(128, tc.files-len(entries)) {
					t.Fatal("wrong page size", err)
				}
				entries = append(entries, p.Entries...)
				cursor = p.NextCursor
			}
			if len(entries) != tc.files {
				t.Fatal("missing entries")
			}
			small, want, wantPlans := 417, 14, 0
			if tc.files == 781 {
				small, want, wantPlans = 780, 25, 1
				readDemandFile(t, r, s, entries[768].Ino, 769, 2)
				checkGroup(t, s.calls("batch-read")[1], 769, 780)
				f, err := r.Open(t.Context(), entries[780].Ino, 0)
				if err != nil {
					t.Fatal(err)
				}
				readDemandResult(t.Context(), f, 50002).check(t, bytes.Repeat([]byte("L"), 50001))
				if err := f.Release(t.Context()); err != nil {
					t.Fatal(err)
				}
				if plans := s.calls("read-plan"); len(plans) != 1 || plans[0].NodeID != demandID(781) || len(s.calls("batch-read")) != 2 {
					t.Fatal("large file did not use its own plan")
				}
			}
			for pass := 0; pass < 2; pass++ {
				for i, e := range entries[:small] {
					n := max(8, i/32+1)
					if tc.files == 781 {
						n = min(25, i/32+2)
					}
					if pass > 0 {
						n = want
					}
					readDemandFile(t, r, s, e.Ino, i+1, n)
				}
			}
			calls := s.calls("batch-read")
			if len(calls) != want || len(s.calls("read-plan")) != wantPlans {
				t.Fatalf("batches=%d plans=%d", len(calls), len(s.calls("read-plan")))
			}
			for i, call := range calls {
				idx := i
				if tc.files == 781 && i > 0 {
					idx = i - 1
					if i == 1 {
						idx = 24
					}
				}
				checkGroup(t, call, idx*32+1, min(small, idx*32+32))
			}
			t.Logf("files=%d batches=%d plans=%d", tc.files, len(calls), wantPlans)
		})
	}
}

func TestDemandListingTargetLifetime(t *testing.T) {
	for _, pinned := range []bool{false, true} {
		t.Run(fmt.Sprintf("pinned=%v", pinned), func(t *testing.T) {
			r, root, s := newDemandRouter(t, 129, nil)
			target := r.ActiveTarget()
			if pinned {
				r.PinIno(root)
				defer r.UnpinIno(root)
			}
			entered, release := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			s.onRequest(func(_ http.ResponseWriter, req demandRequest) bool {
				if req.Op == "readdir" && req.Cursor == "" {
					close(entered)
					<-release
				}
				return false
			})
			done := make(chan error, 1)
			go func() {
				entries, err := r.ReadDir(t.Context(), root)
				if err == nil && len(entries) != 129 {
					err = fmt.Errorf("got %d entries", len(entries))
				}
				done <- err
			}()
			awaitDemand(t, entered)
			r.Unbind()
			if !pinned {
				awaitDemand(t, target.stopped)
			}
			unblock()
			err := awaitDemand(t, done)
			n := len(s.calls("readdir"))
			if pinned {
				if err != nil || n != 2 {
					t.Fatalf("retired target: calls=%d err=%v", n, err)
				}
			} else if !errors.Is(err, inofs.ErrStale) || n != 1 {
				t.Fatalf("closed target: calls=%d err=%v", n, err)
			}
			if !pinned {
				if _, exists := target.branchResolver.ResolveNodeID(2); exists {
					t.Fatal("closed target accepted page")
				}
			}
		})
	}
}

func tinyNodeCache(cfg *Config)                   { tinyNodeCacheSize(cfg, 1) }
func tinyNodeCacheSize(cfg *Config, maxNodes int) { configureDemandBranch(cfg, maxNodes, nil) }
func configureDemandBranch(cfg *Config, maxNodes int, beforeCheck func()) {
	cfg.newBranch = func(spec TargetSpec) (inofs.Filesystem, error) {
		var branch *cache.FS
		fs, err := remote.New(remote.Config{Client: spec.Client, Exclusive: true, ReadOnly: true, MaxNodes: maxNodes,
			View:                client.V2MetaView{Kind: client.V2MetaViewPublished, DriveID: spec.FSID},
			OnPublishedRevision: func(a inofs.Attr) { branch.RefreshPublished(a) },
			WithPublishedPage: func(parent uint64, apply func(inofs.PublishedNameCheck) error) error {
				if beforeCheck != nil {
					beforeCheck()
				}
				return branch.WithPublishedPage(parent, apply)
			},
		})
		if err != nil {
			return nil, err
		}
		c := spec.Cache
		c.Exclusive = true
		c.PreparePublishedPage = fs.PreparePublishedPage
		c.PublishedSnapshot = fs.PublishedSnapshot
		c.PublishedBatchRead = fs.PublishedBatchRead
		c.Budget = spec.Budget
		branch = cache.New(fs, c)
		return branch, nil
	}
}

func TestDemandFullListingPinsEachAcceptedPage(t *testing.T) {
	r, root, s := newDemandRouter(t, 2, tinyNodeCache)
	s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
		if req.Op != "readdir" {
			return false
		}
		page := client.V2MetaReadDirResponse{Entries: []client.V2MetaDirEntry{}}
		if req.Cursor == "" {
			page.NextCursor = "A"
		}
		a := demandAttr(demandID(len(s.calls("readdir"))))
		page.Entries = []client.V2MetaDirEntry{{Name: a.NodeID, NodeID: a.NodeID, Kind: a.Kind, Attr: &a}}
		_ = json.NewEncoder(w).Encode(page)
		return true
	})
	entries, err := r.ReadDir(t.Context(), root)
	if err != nil || len(entries) != 2 {
		t.Fatal("listing failed", err)
	}
	for i, e := range entries {
		f, err := r.Open(t.Context(), e.Ino, 0)
		if err != nil {
			t.Fatalf("open entry %d: %v", i, err)
		}
		checkDemandRead(t, f, demandID(i+1))
		if err := f.Release(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
}

func TestDemandLookupAndPageOrder(t *testing.T) {
	for _, mode := range []string{"missing-attr", "compatible", "compatible-active"} {
		t.Run(mode, func(t *testing.T) {
			active := mode == "compatible-active"
			r, root, s := newDemandRouter(t, 2, func(cfg *Config) { cfg.Cache.PrefetchOnReadDir = &active })
			compatible := strings.HasPrefix(mode, "compatible")
			x := demandID(1)
			entered, release, batch := make(chan struct{}), make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			batchSeen := sync.OnceFunc(func() { close(batch) })
			s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
				if req.Op == "batch-read" {
					batchSeen()
					return false
				}
				if req.Op == "readdir" && len(s.calls("readdir")) == 1 {
					close(entered)
					<-release
				}
				if req.Op != "readdir" || compatible {
					return false
				}
				id := demandID(2)

				a := demandAttr(id)
				e := client.V2MetaDirEntry{Name: x, NodeID: id, Kind: a.Kind, Attr: &a}
				if mode == "missing-attr" && req.Cursor != "new" {
					e.Attr = nil
				}
				_ = json.NewEncoder(w).Encode(client.V2MetaReadDirResponse{Entries: []client.V2MetaDirEntry{e}})
				return true
			})
			type result struct {
				a   inofs.Attr
				err error
			}
			page := func(cursor string) result {
				p, err := r.ReadDirPage(t.Context(), root, cursor, 128)
				if err != nil {
					return result{err: err}
				}
				if len(p.Entries) == 0 || p.Entries[0].Attr == nil {
					return result{err: errors.New("absent page attr")}
				}
				return result{a: *p.Entries[0].Attr}
			}
			lookup := func() result { a, err := r.Lookup(t.Context(), root, x); return result{a, err} }
			done := make(chan result, 1)
			go func() {

				if compatible {
					done <- page("")
				} else {
					done <- page("old")
				}
			}()
			awaitDemand(t, entered)
			var live result
			if compatible {
				live = lookup()
			} else {
				live = page("new")
			}
			if live.err != nil {
				t.Fatal(live.err)
			}
			unblock()
			late := awaitDemand(t, done)
			if late.err != nil || late.a.Ino != live.a.Ino || late.a.Revision != 2 || late.a.Size != 1024 {
				t.Errorf("late observation delivered ino=%d rev=%d size=%d err=%v want=%d/2/1024", late.a.Ino, late.a.Revision, late.a.Size, late.err, live.a.Ino)
			}
			if got := lookup(); got.err != nil || got.a.Ino != live.a.Ino || got.a.Revision != 2 {
				t.Errorf("new mapping overwritten: %+v", got)
			}
			if compatible {
				if _, err := r.Lookup(t.Context(), root, demandID(2)); err != nil || len(s.calls("lookup")) != 1 {
					t.Errorf("missing sibling metadata: %v", err)
				}
				if active {
					awaitDemand(t, batch)
					if len(s.calls("batch-read")) != 1 {
						t.Fatal("repeated prefetch")
					}
					checkGroup(t, s.calls("batch-read")[0], 1, 2)
				} else if len(s.calls("batch-read")) != 0 {
					t.Fatal("unexpected prefetch")
				}
			}
		})
	}
}

func TestDemandRevisionZeroPermissions(t *testing.T) {
	r, root, s := newDemandRouter(t, 1, nil)
	ctx := inofs.WithCaller(t.Context(), 1001, 1001)
	id := demandID(1)
	old, err := r.Lookup(ctx, root, id)
	if err != nil || old.Mode != 0644 {
		t.Fatal("seed lookup", old, err)
	}
	s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
		if req.Op != "readdir" {
			return false
		}
		a := demandAttr(id)
		a.Revision, a.Mode = 0, 0
		_ = json.NewEncoder(w).Encode(client.V2MetaReadDirResponse{Entries: []client.V2MetaDirEntry{{Name: id, NodeID: id, Kind: a.Kind, Attr: &a}}})
		return true
	})
	p, err := r.ReadDirPage(ctx, root, "", 128)
	if err != nil || len(p.Entries) != 1 {
		t.Fatal("page", err)
	}
	if a := p.Entries[0].Attr; a == nil || a.Revision != 0 || a.Mode != 0 {
		t.Errorf("lost explicit mode 0000: %+v", a)
	}
	f, err := r.Open(ctx, old.Ino, 0)
	if f != nil {
		_ = f.Release(ctx)
	}
	if !errors.Is(err, inofs.ErrAccess) || len(s.calls("batch-read")) != 0 {
		t.Fatalf("read should be denied: %v", err)
	}
}

func TestDemandOlderSubsetDoesNotReplaceFullDirectory(t *testing.T) {
	for _, count := range []int{0, 1} {
		t.Run(fmt.Sprintf("older-size=%d", count), func(t *testing.T) {
			r, root, s := newDemandRouter(t, 2, func(cfg *Config) { cfg.Cache.MaxEntryEntries = 1 })
			entered, release := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
				if req.Op != "readdir" || req.Limit != 64 {
					return false
				}
				close(entered)
				<-release
				page := client.V2MetaReadDirResponse{Entries: []client.V2MetaDirEntry{}}
				if count == 1 {
					a := demandAttr(demandID(2))
					page.Entries = []client.V2MetaDirEntry{{Name: a.NodeID, NodeID: a.NodeID, Kind: a.Kind, Attr: &a}}
				}
				_ = json.NewEncoder(w).Encode(page)
				return true
			})
			done := make(chan error, 1)
			go func() { _, err := r.ReadDirPage(t.Context(), root, "", 64); done <- err }()
			awaitDemand(t, entered)
			if p, err := r.ReadDirPage(t.Context(), root, "", 128); err != nil || len(p.Entries) != 2 {
				t.Fatal("new listing failed", err)
			}
			unblock()
			if err := awaitDemand(t, done); err != nil {
				t.Fatal(err)
			}
			if p, err := r.ReadDirPage(t.Context(), root, "", 128); err != nil || len(p.Entries) != 2 || len(s.calls("readdir")) != 2 {
				t.Errorf("old listing replaced newer snapshot: len=%d err=%v", len(p.Entries), err)
			}
			if _, err := r.Lookup(t.Context(), root, demandID(1)); err != nil || len(s.calls("lookup")) != 0 {
				t.Fatalf("lost positive entry: %v", err)
			}
		})
	}
}

func TestDemandNameOnlyAliasDoesNotSupersedeLookup(t *testing.T) {
	r, root, s := newDemandRouter(t, 1, nil)
	lookup, getattr, deliverLookup, deliverAttr := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
	releaseLookup := sync.OnceFunc(func() { close(deliverLookup) })
	releaseAttr := sync.OnceFunc(func() { close(deliverAttr) })
	defer releaseLookup()
	defer releaseAttr()
	a := demandAttr(demandID(1))
	a.Mode = 0
	s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
		switch req.Op {
		case "lookup":
			close(lookup)
			<-deliverLookup
			_ = json.NewEncoder(w).Encode(client.V2MetaLookupResponse{Attr: a})
		case "readdir":
			_ = json.NewEncoder(w).Encode(client.V2MetaReadDirResponse{Entries: []client.V2MetaDirEntry{{NodeID: a.NodeID, Name: "y", Kind: a.Kind}}, NextCursor: "next"})
		case "getattr":
			close(getattr)
			<-deliverAttr
			_ = json.NewEncoder(w).Encode(client.V2MetaGetAttrResponse{Attr: a})
		default:
			return false
		}
		return true
	})
	ctx := inofs.WithCaller(t.Context(), 1001, 1001)
	found := make(chan inofs.Attr, 1)
	go func() {
		x, err := r.Lookup(ctx, root, "x")
		if err != nil {
			t.Error(err)
		}
		found <- x
	}()
	awaitDemand(t, lookup)
	done := make(chan error, 1)
	go func() { _, err := r.ReadDirPage(ctx, root, "", 128); done <- err }()
	awaitDemand(t, getattr)
	releaseLookup()
	x := awaitDemand(t, found)
	if x.Revision != a.Revision || x.Size != a.Size || x.Mode != 0 {
		t.Errorf("lookup received placeholder: %+v", x)
	}
	if got, err := r.GetAttr(ctx, x.Ino); err != nil || got != x || got.Revision != a.Revision || got.Mode != 0 {
		t.Errorf("cached attributes: %+v %v", got, err)
	}
	if f, err := r.Open(ctx, x.Ino, 0); !errors.Is(err, inofs.ErrAccess) {
		if f != nil {
			_ = f.Release(ctx)
		}
		t.Errorf("open ignored current mode: %v", err)
	}
	releaseAttr()
	if err := awaitDemand(t, done); err != nil {
		t.Fatal(err)
	}
}

func TestDemandLookupRetirement(t *testing.T) {
	for _, pinned := range []bool{false, true} {
		t.Run(fmt.Sprintf("pinned=%v", pinned), func(t *testing.T) {
			r, root, s := newDemandRouter(t, 1, nil)
			target := r.ActiveTarget()
			if pinned {
				r.PinIno(root)
				defer r.UnpinIno(root)
			}
			entered, release := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
				if req.Op == "lookup" && len(s.calls("lookup")) == 1 {
					close(entered)
					<-release
				}
				return false
			})
			done := make(chan error, 1)
			go func() { _, err := r.Lookup(t.Context(), root, demandID(1)); done <- err }()
			awaitDemand(t, entered)
			r.Unbind()
			if !pinned {
				awaitDemand(t, target.stopped)
			}
			unblock()
			err := awaitDemand(t, done)
			if n := len(s.calls("lookup")); n != 1 || (pinned && err != nil) || (!pinned && !errors.Is(err, inofs.ErrStale)) {
				t.Fatalf("lookup requests=%d err=%v", n, err)
			}
		})
	}
}

func TestDemandListingDoesNotRestoreEvictedAttributes(t *testing.T) {
	r, root, s := newDemandRouter(t, 3, func(cfg *Config) { cfg.Cache.MaxAttrEntries = 1 })
	s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
		if req.Op != "readdir" {
			return false
		}
		p := client.V2MetaReadDirResponse{Entries: []client.V2MetaDirEntry{}}
		if req.Cursor == "" {
			a := demandAttr(demandID(0))
			p.Entries = append(p.Entries, client.V2MetaDirEntry{Name: a.NodeID, NodeID: a.NodeID, Kind: a.Kind, Attr: &a})
		}
		if req.Limit == 1 {
			p.NextCursor = "tail"
		} else {
			for i := 1; i <= 2; i++ {
				a := demandAttr(demandID(i))
				if req.Cursor == "tail" && i == 1 {
					a.Revision = 7
					a.Mode = 0
				}
				p.Entries = append(p.Entries, client.V2MetaDirEntry{Name: a.NodeID, NodeID: a.NodeID, Kind: a.Kind, Attr: &a})
			}
		}
		_ = json.NewEncoder(w).Encode(p)
		return true
	})
	ctx := t.Context()
	prefix, err := r.ReadDirPage(ctx, root, "", 1)
	if err != nil || prefix.NextCursor == "" || len(prefix.Entries) != 1 || prefix.Entries[0].Name != demandID(0) {
		t.Fatal(err)
	}
	if p, err := r.ReadDirPage(ctx, root, "", 128); err != nil || len(p.Entries) != 3 || p.Entries[1].Name != demandID(1) || p.Entries[1].Attr.Mode != 0644 {
		t.Fatal("first page", err)
	}
	live, err := r.ReadDirPage(ctx, root, prefix.NextCursor, 128)
	if err != nil || len(live.Entries) != 2 || live.Entries[0].Attr.Mode != 0 {
		t.Fatal("new mode", err)
	}
	hit, err := r.ReadDirPage(ctx, root, "", 128)
	if err != nil || len(hit.Entries) != 3 || len(s.calls("readdir")) != 3 {
		t.Fatal("expected cached listing", err)
	}
	if x := hit.Entries[1]; x.Ino != live.Entries[0].Ino || x.Attr != nil {
		t.Fatalf("stale attribute copy: %+v", x.Attr)
	}
}

func TestDemandConcurrentSameVersionGetAttr(t *testing.T) {
	r, root, s := newDemandRouter(t, 1, func(cfg *Config) { cfg.Cache.AttrTTL = -1 })
	ctx := t.Context()
	id := demandID(1)
	a, err := r.Lookup(ctx, root, id)
	if err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	var calls atomic.Int32
	s.onRequest(func(_ http.ResponseWriter, req demandRequest) bool {
		if req.Op == "getattr" && req.NodeID == id && calls.Add(1) == 1 {
			close(entered)
			<-release
		}
		return false
	})
	read := func() error {
		got, err := r.GetAttr(ctx, a.Ino)
		if err == nil && got != a {
			return errors.New("different attributes for frozen inode")
		}
		return err
	}
	done := make(chan error, 1)
	go func() { done <- read() }()
	awaitDemand(t, entered)
	if err := read(); err != nil {
		t.Fatal(err)
	}
	unblock()
	if err := awaitDemand(t, done); err != nil {
		t.Fatal("matching late getattr must succeed", err)
	}
	if calls.Load() != 2 {
		t.Errorf("GetAttr calls=%d", calls.Load())
	}
}

func TestDemandRejectsContradictoryLateListing(t *testing.T) {
	r, root, s := newDemandRouter(t, 1, nil)
	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
		if req.Op != "readdir" {
			return false
		}
		page := client.V2MetaReadDirResponse{Entries: []client.V2MetaDirEntry{}}
		if req.Cursor == "A" {
			close(entered)
			<-release
		} else {
			a := demandAttr(demandID(1))
			if req.Limit == 128 {
				a.NodeID = demandID(2)
			} else {
				page.NextCursor = "A"
			}
			page.Entries = []client.V2MetaDirEntry{{Name: "x", NodeID: a.NodeID, Kind: a.Kind, Attr: &a}}
		}
		_ = json.NewEncoder(w).Encode(page)
		return true
	})
	done := make(chan error, 1)
	go func() { _, err := r.ReadDir(t.Context(), root); done <- err }()
	awaitDemand(t, entered)
	page, err := r.ReadDirPage(t.Context(), root, "", 128)
	if err != nil || len(page.Entries) != 1 {
		t.Fatal("new observation failed", err)
	}
	unblock()
	if err := awaitDemand(t, done); !errors.Is(err, inofs.ErrAgain) {
		t.Fatalf("contradictory page must not escape: %v", err)
	}
	got, err := r.Lookup(t.Context(), root, "x")
	if err != nil || got.Ino != page.Entries[0].Ino || len(s.calls("lookup")) != 0 {
		t.Fatalf("late page replaced new dentry, ino=%d want=%d err=%v", got.Ino, page.Entries[0].Ino, err)
	}
}

func TestDemandReenumerateAfterLocalInodeEviction(t *testing.T) {
	r, root, s := newDemandRouter(t, 3, func(cfg *Config) { tinyNodeCache(cfg); cfg.MaxTrackedInodes = 2 })
	r.PinIno(root)
	defer r.UnpinIno(root)
	ctx := t.Context()
	for range 2 {
		cursor := ""
		for i := 1; i <= 3; i++ {
			p, err := r.ReadDirPage(ctx, root, cursor, 1)
			if err != nil || len(p.Entries) != 1 || p.Entries[0].Name != demandID(i) {
				t.Fatalf("page %d: %+v %v", i, p, err)
			}
			cursor = p.NextCursor
			if i == 1 {
				f, err := r.Open(ctx, p.Entries[0].Ino, 0)
				if err != nil {
					t.Fatal(err)
				}
				checkDemandRead(t, f, demandID(i))
				if err := f.Release(ctx); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	if len(s.calls("readdir")) != 6 {
		t.Fatal("unexpected listing count")
	}
}

func TestDemandOlderListingCannotNegateConfirmedPrefix(t *testing.T) {
	for _, viaLookup := range []bool{false, true} {
		t.Run(fmt.Sprintf("lookup=%v", viaLookup), func(t *testing.T) {
			r, root, s := newDemandRouter(t, 3, func(cfg *Config) { cfg.Cache.MaxEntryEntries = 1 })
			entered, release := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
				if req.Op != "readdir" || req.Limit != 64 {
					return false
				}
				close(entered)
				<-release
				a := demandAttr(demandID(2))
				_ = json.NewEncoder(w).Encode(client.V2MetaReadDirResponse{Entries: []client.V2MetaDirEntry{{Name: a.NodeID, NodeID: a.NodeID, Kind: a.Kind, Attr: &a}}})
				return true
			})
			ctx := t.Context()
			done := make(chan error, 1)
			go func() { _, err := r.ReadDirPage(ctx, root, "", 64); done <- err }()
			awaitDemand(t, entered)
			var ino uint64
			if viaLookup {
				a, err := r.Lookup(ctx, root, demandID(1))
				if err != nil {
					t.Fatal(err)
				}
				ino = a.Ino
			} else {
				p, err := r.ReadDirPage(ctx, root, "", 1)
				if err != nil || len(p.Entries) != 1 || p.NextCursor == "" {
					t.Fatal(err)
				}
				ino = p.Entries[0].Ino
			}
			unblock()
			if err := awaitDemand(t, done); err != nil && !errors.Is(err, inofs.ErrAgain) {
				t.Fatal(err)
			}
			if a, err := r.Lookup(ctx, root, demandID(1)); err != nil || a.Ino != ino {
				t.Fatalf("confirmed prefix hidden: %v %v", a, err)
			}
		})
	}
}

func TestDemandCachedDirectoryRevalidatesEvictedChild(t *testing.T) {
	r, root, s := newDemandRouter(t, 3, func(cfg *Config) {
		tinyNodeCache(cfg)
		cfg.MaxTrackedInodes = 3
		cfg.Cache.MaxAttrEntries = 1
		cfg.Cache.DisableLookupDirPrefetch = true
	})
	ctx := t.Context()
	r.PinIno(root)
	defer r.UnpinIno(root)
	s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
		if req.Op != "readdir" {
			return false
		}
		p := client.V2MetaReadDirResponse{Entries: []client.V2MetaDirEntry{}}
		a := demandAttr(demandID(1))
		if req.DirID == "root" {
			a = demandAttr("root")
			a.NodeID = "dir"
			p.NextCursor = "more"
		}
		p.Entries = []client.V2MetaDirEntry{{Name: a.NodeID, NodeID: a.NodeID, Kind: a.Kind, Attr: &a}}
		_ = json.NewEncoder(w).Encode(p)
		return true
	})
	first, err := r.ReadDirPage(ctx, root, "", 1)
	if err != nil || len(first.Entries) != 1 {
		t.Fatal(err)
	}
	dir := first.Entries[0].Ino
	r.PinIno(dir)
	defer r.UnpinIno(dir)
	p, err := r.ReadDirPage(ctx, dir, "", 128)
	if err != nil || len(p.Entries) != 1 {
		t.Fatal(err)
	}
	for _, i := range []int{2, 3} {
		if _, err := r.Lookup(ctx, root, demandID(i)); err != nil {
			t.Fatal(err)
		}
	}
	fresh, err := r.ReadDirPage(ctx, dir, "", 128)
	if err != nil || len(fresh.Entries) != 1 || fresh.Entries[0].Name != demandID(1) || len(s.calls("readdir")) != 3 {
		t.Fatalf("failed to revalidate after eviction: %+v %v", fresh, err)
	}
	f, err := r.Open(ctx, fresh.Entries[0].Ino, 0)
	if err != nil {
		t.Fatal(err)
	}
	checkDemandRead(t, f, demandID(1))
	if err := f.Release(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestDemandDuplicateNamesRejectedBeforeAdmission(t *testing.T) {
	for _, active := range []bool{false, true} {
		for _, kind := range []string{"duplicate", "across-pages", "hardlink"} {
			t.Run(fmt.Sprintf("%s/active=%v", kind, active), func(t *testing.T) {
				r, root, s := newDemandRouter(t, 2, func(cfg *Config) { *cfg.Cache.PrefetchOnReadDir = active; cfg.Cache.DisableLookupDirPrefetch = true })
				s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
					if req.Op != "readdir" {
						return false
					}
					p := client.V2MetaReadDirResponse{Entries: []client.V2MetaDirEntry{}}
					add := func(name string, i int) {
						a := demandAttr(demandID(i))
						p.Entries = append(p.Entries, client.V2MetaDirEntry{Name: name, NodeID: a.NodeID, Kind: a.Kind, Attr: &a})
					}
					if req.Cursor == "" {
						add(demandID(1), 1)
					}
					switch kind {
					case "duplicate":
						add(demandID(1), 2)
					case "across-pages":
						if req.Cursor == "" {
							p.NextCursor = "tail"
						} else {
							add(demandID(1), 1)
						}
					case "hardlink":
						add(demandID(2), 1)
					}
					_ = json.NewEncoder(w).Encode(p)
					return true
				})
				ctx := t.Context()
				for range 2 {
					p, err := r.ReadDir(ctx, root)
					if kind == "hardlink" {
						if err != nil || len(p) != 2 || p[0].Ino != p[1].Ino {
							t.Fatalf("hardlink lost %+v %v", p, err)
						}
					} else if err == nil || len(p) != 0 {
						t.Errorf("accepted duplicate %+v %v", p, err)
					}
				}
				if kind == "hardlink" {
					return
				}
				for i := 1; i <= 2; i++ {
					if _, err := r.Lookup(ctx, root, demandID(i)); err != nil {
						t.Errorf("lookup %d: %v", i, err)
					}
				}
				want := 2
				if kind == "across-pages" {
					want = 4
				}
				if err := r.Stop(context.Background()); err != nil {
					t.Fatal(err)
				}
				if len(s.calls("readdir")) != want || len(s.calls("lookup")) != 2 || len(s.calls("batch-read"))+len(s.calls("read-plan")) != 0 {
					t.Fatal("invalid page published or prefetched")
				}
			})
		}
	}
}

func TestDemandNameOnlyObservationKeepsMappingLive(t *testing.T) {
	r, root, s := newDemandRouter(t, 4, func(cfg *Config) {
		tinyNodeCacheSize(cfg, 2)
		cfg.MaxTrackedInodes = 2
		cfg.Cache.AttrTTL = -1
		cfg.Cache.DisableLookupDirPrefetch = true
	})
	ctx := t.Context()
	r.PinIno(root)
	defer r.UnpinIno(root)
	for _, i := range []int{1, 3, 4} {
		if _, err := r.Lookup(ctx, root, demandID(i)); err != nil {
			t.Fatal(err)
		}
	}
	s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
		if req.Op != "readdir" {
			return false
		}
		a := demandAttr(demandID(2))
		_ = json.NewEncoder(w).Encode(client.V2MetaReadDirResponse{NextCursor: "next", Entries: []client.V2MetaDirEntry{
			{Name: demandID(1), NodeID: demandID(1), Kind: a.Kind}, {Name: a.NodeID, NodeID: a.NodeID, Kind: a.Kind, Attr: &a},
		}})
		return true
	})
	p, err := r.ReadDirPage(ctx, root, "", 2)
	if err != nil || len(p.Entries) != 2 || p.Entries[0].Name != demandID(1) {
		t.Fatalf("name-only mapping evicted: %+v %v", p, err)
	}
}

func TestDemandLateListingChecksDirectoryWithEntryTTLDisabled(t *testing.T) {
	r, root, s := newDemandRouter(t, 2, func(cfg *Config) { cfg.Cache.EntryTTL = -1; *cfg.Cache.PrefetchOnReadDir = true })
	entered, release, prefetched := make(chan struct{}), make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	signal := sync.OnceFunc(func() { close(prefetched) })
	name := demandID(2)
	s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
		if req.Op == "batch-read" {
			signal()
			return false
		}
		if req.Op != "readdir" {
			return false
		}
		a := demandAttr(name)
		if req.Limit == 64 {
			close(entered)
			<-release
			a = demandAttr(demandID(1))
		}
		_ = json.NewEncoder(w).Encode(client.V2MetaReadDirResponse{Entries: []client.V2MetaDirEntry{{Name: name, NodeID: a.NodeID, Kind: a.Kind, Attr: &a}}})
		return true
	})
	ctx := t.Context()
	done := make(chan error, 1)
	go func() { _, err := r.ReadDirPage(ctx, root, "", 64); done <- err }()
	awaitDemand(t, entered)
	live, err := r.ReadDirPage(ctx, root, "", 128)
	if err != nil || len(live.Entries) != 1 {
		t.Fatal(err)
	}
	awaitDemand(t, prefetched)
	unblock()
	if err := awaitDemand(t, done); !errors.Is(err, inofs.ErrAgain) {
		t.Errorf("late page should be rejected: %v", err)
	}
	if a, err := r.Lookup(ctx, root, name); err != nil || a.Ino != live.Entries[0].Ino || len(s.calls("lookup")) != 1 {
		t.Fatal("ordinary positive cache must stay disabled", err)
	}
	if err := r.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	calls := s.calls("batch-read")
	if len(calls) != 1 || !slices.Equal(calls[0].NodeIDs, []string{name}) {
		t.Errorf("prefetched stale content: %+v", calls)
	}
}

func TestDemandLateAggregateCannotDisplaceLiveMapping(t *testing.T) {
	for _, tc := range []struct{ third, alias bool }{{false, false}, {true, false}, {true, true}} {
		third := tc.third
		t.Run(fmt.Sprintf("third=%v/alias=%v", third, tc.alias), func(t *testing.T) {
			r, root, s := newDemandRouter(t, 3, func(cfg *Config) {
				if third {
					tinyNodeCache(cfg)
				}
				cfg.Cache.MaxEntryEntries = 1
				if tc.alias {
					cfg.Cache.MaxEntryEntries = 2
				}
				cfg.Cache.DisableLookupDirPrefetch = true
			})
			entered, release := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
				if req.Op != "readdir" {
					return false
				}
				name, id, next := "a", 1, "tail"
				if req.Cursor == "tail" {
					name, id, next = "x", 2, ""
					if third {
						next = "last"
					} else {
						close(entered)
						<-release
					}
				} else if req.Cursor == "last" {
					close(entered)
					<-release
					name, id, next = "z", 4, ""
				} else if req.Limit == 128 {
					name, id, next = "x", 3, "more"
				}
				a := demandAttr(demandID(id))
				p := client.V2MetaReadDirResponse{NextCursor: next, Entries: []client.V2MetaDirEntry{{Name: name, NodeID: a.NodeID, Kind: a.Kind, Attr: &a}}}
				if tc.alias && req.Limit == 128 {
					p.Entries = append(p.Entries, client.V2MetaDirEntry{Name: "y", NodeID: a.NodeID, Kind: a.Kind, Attr: &a})
				}
				_ = json.NewEncoder(w).Encode(p)
				return true
			})
			ctx := t.Context()
			done := make(chan error, 1)
			go func() {
				p, err := r.ReadDir(ctx, root)
				if len(p) != 0 {
					t.Error("old aggregate escaped")
				}
				done <- err
			}()
			awaitDemand(t, entered)
			current, err := r.ReadDirPage(ctx, root, "", 128)
			want := 1
			if tc.alias {
				want = 2
			}
			if err != nil || len(current.Entries) != want || (tc.alias && current.Entries[0].Ino != current.Entries[1].Ino) {
				t.Fatal(err)
			}
			unblock()
			if err := awaitDemand(t, done); !errors.Is(err, inofs.ErrAgain) {
				t.Errorf("expected rejected stale aggregate: %v", err)
			}
			if x, err := r.Lookup(ctx, root, "x"); err != nil || x.Ino != current.Entries[0].Ino {
				t.Errorf("lost new identity %+v %v", x, err)
			}
		})
	}
}

func TestDemandMalformedListingCannotProveAbsence(t *testing.T) {
	for _, bad := range []string{`{"entries":null,"next_cursor":""}`, `{"next_cursor":""}`, `{"entries":[]}`, `{"entries":[],"next_cursor":null}`, `{"entries":[{"name":"x","node_id":"x","kind":"file","attr":{"node_id":"x","kind":"file","size":1,"revision":1}}],"next_cursor":""}`} {
		t.Run(bad, func(t *testing.T) {
			r, root, s := newDemandRouter(t, 1, nil)
			s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
				if req.Op != "readdir" {
					return false
				}
				_, _ = w.Write([]byte(bad))
				return true
			})
			if p, err := r.ReadDirPage(t.Context(), root, "", 128); err == nil || len(p.Entries) != 0 {
				t.Error("accepted malformed listing")
			}
			if _, err := r.Lookup(t.Context(), root, demandID(1)); err != nil || len(s.calls("lookup")) != 1 {
				t.Errorf("unproven negative: %v", err)
			}
			if len(s.calls("batch-read")) != 0 {
				t.Fatal("malformed page initiated prefetch")
			}
		})
	}
}

type observedListing struct {
	*remote.FS
	done chan<- error
}

func (f *observedListing) ReadDir(ctx context.Context, ino uint64) ([]inofs.DirEntry, error) {
	entries, err := f.FS.ReadDir(ctx, ino)
	f.done <- err
	return entries, err
}

func TestDemandRejectedPageDoesNotBlockRelist(t *testing.T) {
	for _, route := range []string{"page", "full", "background"} {
		t.Run(route, func(t *testing.T) {
			r, root, s := newDemandRouter(t, 3, func(cfg *Config) {
				tinyNodeCache(cfg)
				cfg.Cache.MaxEntryEntries = 2
			})
			entered, release := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
				if req.Op != "readdir" {
					return false
				}
				id := demandID(3)
				names := []string{"x", "y"}
				if req.Limit != 128 {
					close(entered)
					<-release
					id = demandID(2)
					names = names[:1]
				}
				p := client.V2MetaReadDirResponse{NextCursor: "more"}
				if req.Limit != 128 {
					p.NextCursor = ""
				}
				a := demandAttr(id)
				for _, name := range names {
					p.Entries = append(p.Entries, client.V2MetaDirEntry{Name: name, NodeID: id, Kind: a.Kind, Attr: &a})
				}
				_ = json.NewEncoder(w).Encode(p)
				return true
			})
			ctx := t.Context()
			done := make(chan error, 1)
			branch := r.ActiveTarget().branch.(*cache.FS)
			switch route {
			case "page":
				go func() { _, err := r.ReadDirPage(ctx, root, "", 64); done <- err }()
			case "full":
				go func() { _, err := branch.ReadDir(ctx, inofs.RootIno); done <- err }()
			case "background":
				branch.Inner = &observedListing{FS: branch.Inner.(*remote.FS), done: done}
				for _, i := range []int{4, 5} {
					if _, err := r.Lookup(ctx, root, demandID(i)); err != nil {
						t.Fatal(err)
					}
				}
			}
			awaitDemand(t, entered)
			current, err := r.ReadDirPage(ctx, root, "", 128)
			if err != nil || len(current.Entries) != 2 {
				t.Fatal(err)
			}
			unblock()
			if err := awaitDemand(t, done); !errors.Is(err, inofs.ErrAgain) {
				t.Fatal("expected conflict", err)
			}
			for range 2 {
				p, err := r.ReadDirPage(ctx, root, "", 128)
				if err != nil || len(p.Entries) != 2 || p.Entries[0].Ino != current.Entries[0].Ino || p.Entries[1].Ino != current.Entries[0].Ino {
					t.Fatalf("legal relist failed: %+v %v", p, err)
				}
			}
		})
	}
}

func TestDemandPublishedRequiredAttributes(t *testing.T) {
	for _, key := range []string{"size", "revision", "mode", "nlink", "mtime_ms", "ctime_ms", "node_id", "kind"} {
		for _, null := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/null=%v", key, null), func(t *testing.T) {
				r, root, s := newDemandRouter(t, 1, nil)
				s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
					if req.Op != "readdir" {
						return false
					}
					id := demandID(1)
					a := map[string]any{"node_id": id, "kind": "file", "size": 1024, "revision": 2, "mode": 0644, "nlink": 1, "mtime_ms": 0, "ctime_ms": 0}
					if null {
						a[key] = nil
					} else {
						delete(a, key)
					}
					e := map[string]any{"node_id": id, "name": id, "kind": "file", "attr": a}
					_ = json.NewEncoder(w).Encode(map[string]any{"next_cursor": "", "entries": []any{e}})
					return true
				})
				if _, err := r.ReadDirPage(t.Context(), root, "", 128); err == nil {
					t.Error("incomplete attr was accepted")
				}
				a, err := r.Lookup(t.Context(), root, demandID(1))
				if err != nil || len(s.calls("lookup")) != 1 || a.Size != 1024 || a.Revision != 2 {
					t.Fatalf("incomplete page cached as file: size=%d rev=%d err=%v", a.Size, a.Revision, err)
				}
				f, err := r.Open(t.Context(), a.Ino, 0)
				if err != nil {
					t.Fatal(err)
				}
				checkDemandRead(t, f, demandID(1))
				if err := f.Release(t.Context()); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

func TestDemandCandidateTargetIsolation(t *testing.T) {
	budget := membudget.New(2<<20, membudget.ModeEnforce, nil)
	slots := make(chan struct{}, 2)
	r, root, s := newDemandRouter(t, 96, func(cfg *Config) { cfg.Budget = budget; cfg.Cache.DemandSlots = slots })
	ctx := t.Context()
	old := r.ActiveTarget()
	r.PinIno(root)
	list := func(ino uint64, want int64) uint64 {
		t.Helper()
		p, err := r.ReadDirPage(ctx, ino, "", 128)
		if err != nil || len(p.Entries) != 96 {
			t.Fatalf("listing len=%d err=%v", len(p.Entries), err)
		}
		if got := budget.UsedBy(membudget.ClassInodeTable); got != want {
			t.Fatalf("index charge=%d want=%d", got, want)
		}
		if len(slots) != 0 || len(s.calls("batch-read"))+len(s.calls("read-plan")) != 0 {
			t.Fatal("idle directory consumed content or slots")
		}
		c := r.ActiveTarget().branch.(*cache.FS)
		if reflect.ValueOf(c).Elem().FieldByName("cfg").FieldByName("DemandSlots").Pointer() != reflect.ValueOf(slots).Pointer() {
			t.Fatal("different mount semaphore")
		}
		return p.Entries[0].Ino
	}
	const perTarget = 3*128 + 96*(128+5)
	a := list(root, perTarget)
	if list(root, perTarget) != a || len(s.calls("readdir")) != 1 {
		t.Fatal("hot enumeration changed identities")
	}
	r.Unbind()
	next, err := r.NewTarget(TargetSpec{FSID: "drive_a"})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.ActivateBinding(next, "/deps"); err != nil {
		t.Fatal(err)
	}
	b, err := r.Lookup(ctx, 1, "deps")
	if err != nil {
		t.Fatal(err)
	}
	if list(b.Ino, 2*perTarget) == a || old.Generation() == next.Generation() {
		t.Fatal("cross-generation alias")
	}
	r.UnpinIno(root)
	awaitDemand(t, old.stopped)
	if got := budget.UsedBy(membudget.ClassInodeTable); got != perTarget {
		t.Fatalf("retired index residue %d", got)
	}
	if err := r.Stop(context.Background()); err != nil || budget.Used() != 0 {
		t.Fatalf("stop=%v budget=%d", err, budget.Used())
	}
}

func TestDemandLateSizeConflict(t *testing.T) {
	for _, rev := range []int64{2, 0} {
		t.Run(fmt.Sprintf("revision=%d", rev), func(t *testing.T) {
			budget := membudget.New(1<<20, membudget.ModeEnforce, nil)
			r, root, s := newDemandRouter(t, 2, func(cfg *Config) { cfg.Budget = budget })
			entered, release := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
				if req.Op != "readdir" || req.Limit != 64 {
					return false
				}
				close(entered)
				<-release
				a := demandAttr(demandID(1))
				a.Size = 0
				a.Revision = rev
				_ = json.NewEncoder(w).Encode(client.V2MetaReadDirResponse{Entries: []client.V2MetaDirEntry{{Name: a.NodeID, NodeID: a.NodeID, Kind: a.Kind, Attr: &a}}})
				return true
			})
			ctx := t.Context()
			done := make(chan error, 1)
			go func() { _, err := r.ReadDirPage(ctx, root, "", 64); done <- err }()
			awaitDemand(t, entered)
			p, err := r.ReadDirPage(ctx, root, "", 128)
			if err != nil || len(p.Entries) != 2 {
				t.Fatal(err)
			}
			unblock()
			if err := awaitDemand(t, done); !errors.Is(err, inofs.ErrAgain) {
				t.Errorf("expected rejected size conflict, got %v", err)
			}
			if got := budget.UsedBy(membudget.ClassInodeTable); got != 128+2*(128+5) {
				t.Errorf("group changed, charge=%d", got)
			}
			a, err := r.Lookup(ctx, root, demandID(1))
			if err != nil || a.Size != 1024 || a.Revision != 2 || a.Ino != p.Entries[0].Ino {
				t.Errorf("bad identity after stale response: %+v %v", a, err)
			}
			f, err := r.Open(ctx, a.Ino, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = f.Release(ctx) }()
			checkDemandRead(t, f, demandID(1))
		})
	}
}

func TestDemandAliasProofBeforeSideEffects(t *testing.T) {
	for _, active := range []bool{false, true} {
		for _, fault := range []string{"size", "revision", "mode", "kind", "layout", "none"} {
			t.Run(fmt.Sprintf("%s/active=%v", fault, active), func(t *testing.T) {
				budget := membudget.New(1<<20, membudget.ModeEnforce, nil)
				r, root, s := newDemandRouter(t, 2, func(cfg *Config) {
					cfg.Budget = budget
					*cfg.Cache.PrefetchOnReadDir = active
					cfg.Cache.DisableLookupDirPrefetch = true
				})
				s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
					if req.Op != "readdir" {
						return false
					}
					a := demandAttr(demandID(1))
					b := a
					switch fault {
					case "size":
						b.Size = 0
					case "revision":
						b.Revision++
					case "mode":
						b.Mode = 0
					case "kind":
						b.Kind = client.V2MetaKindSymlink
					case "layout":
						b.ContentLayout = "extent"
					}
					_ = json.NewEncoder(w).Encode(client.V2MetaReadDirResponse{Entries: []client.V2MetaDirEntry{
						{NodeID: a.NodeID, Name: a.NodeID, Kind: a.Kind, Attr: &a}, {NodeID: b.NodeID, Name: "alias", Kind: b.Kind, Attr: &b},
					}})
					return true
				})
				ctx := t.Context()
				p, err := r.ReadDirPage(ctx, root, "", 128)
				used := budget.UsedBy(membudget.ClassInodeTable)
				if fault == "none" {
					if err != nil || len(p.Entries) != 2 || p.Entries[0].Ino != p.Entries[1].Ino || used != 261 {
						t.Fatalf("valid alias: %v %v bytes=%d", p, err, used)
					}
					return
				}
				if err == nil || len(p.Entries) != 0 || used != 0 {
					t.Errorf("bad alias admitted: %v err=%v bytes=%d", p, err, used)
				}
				for i := 1; i <= 2; i++ {
					if a, err := r.Lookup(ctx, root, demandID(i)); err != nil || a.Size != 1024 || a.Revision != 2 {
						t.Errorf("polluted lookup %d: %+v %v", i, a, err)
					}
				}
				if err := r.Stop(context.Background()); err != nil {
					t.Fatal(err)
				}
				if len(s.calls("lookup")) != 2 || len(s.calls("batch-read")) != 0 {
					t.Error("cache or prefetch side effect")
				}
			})
		}
	}
}

func TestDemandCrossPageAliasProof(t *testing.T) {
	for _, route := range []string{"router", "branch", "background"} {
		for _, conflict := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/conflict=%v", route, conflict), func(t *testing.T) {
				budget := membudget.New(1<<20, membudget.ModeEnforce, nil)
				r, root, s := newDemandRouter(t, 2, func(cfg *Config) { cfg.Budget = budget; cfg.Cache.DisableLookupDirPrefetch = route != "background" })
				s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
					if req.Op != "readdir" {
						return false
					}
					a := demandAttr(demandID(1))
					name, next := a.NodeID, "alias"
					if req.Cursor != "" {
						name, next = "second", ""
						if conflict {
							a.Size = 0
						}
					}
					_ = json.NewEncoder(w).Encode(client.V2MetaReadDirResponse{NextCursor: next, Entries: []client.V2MetaDirEntry{{Name: name, NodeID: a.NodeID, Kind: a.Kind, Attr: &a}}})
					return true
				})
				ctx := t.Context()
				branch := r.ActiveTarget().branch.(*cache.FS)
				var err error
				switch route {
				case "router":
					_, err = r.ReadDir(ctx, root)
				case "branch":
					_, err = branch.ReadDir(ctx, 1)
				case "background":
					done := make(chan error, 1)
					branch.Inner = &observedListing{FS: branch.Inner.(*remote.FS), done: done}
					for _, id := range []string{demandID(3), demandID(4)} {
						if _, err := r.Lookup(ctx, root, id); err != nil {
							t.Fatal(err)
						}
					}
					err = awaitDemand(t, done)
				}
				if !conflict {
					if err != nil {
						t.Fatalf("valid alias rejected %v", err)
					}
					if route != "background" && budget.UsedBy(membudget.ClassInodeTable) != 261 {
						t.Fatal("valid hardlink not deduplicated")
					}
					return
				}
				if err == nil || budget.UsedBy(membudget.ClassInodeTable) != 0 {
					t.Errorf("accepted conflicting aggregate: %v, bytes=%d", err, budget.UsedBy(membudget.ClassInodeTable))
				}
				before := len(s.calls("lookup"))
				for i := 1; i <= 2; i++ {
					a, err := r.Lookup(ctx, root, demandID(i))
					if err != nil || a.Size != 1024 {
						t.Fatalf("incorrect lookup %v, size=%d", err, a.Size)
					}
					if i == 1 {
						f, err := r.Open(ctx, a.Ino, 0)
						if err != nil {
							t.Fatal(err)
						}
						checkDemandRead(t, f, demandID(1))
						if err := f.Release(ctx); err != nil {
							t.Fatal(err)
						}
					}
				}
				if len(s.calls("lookup")) != before+2 || len(s.calls("batch-read")) != 0 {
					t.Fatal("bad aggregate left metadata or candidates")
				}
			})
		}
	}
}

func TestDemandLengthConflictAfterLocalEviction(t *testing.T) {
	for _, wrongID := range []bool{false, true} {
		t.Run(fmt.Sprintf("wrongID=%v", wrongID), func(t *testing.T) {
			budget := membudget.New(1<<20, membudget.ModeEnforce, nil)
			r, root, s := newDemandRouter(t, 2, func(cfg *Config) { cfg.Budget = budget })
			entered, release := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
				if req.Op != "readdir" || req.Limit != 64 {
					return false
				}
				close(entered)
				<-release
				a := demandAttr(demandID(1))
				if wrongID {
					a.NodeID = demandID(2)
				} else {
					a.Size = 0
				}
				_ = json.NewEncoder(w).Encode(client.V2MetaReadDirResponse{Entries: []client.V2MetaDirEntry{{Name: demandID(1), NodeID: a.NodeID, Kind: a.Kind, Attr: &a}}})
				return true
			})
			ctx := t.Context()
			done := make(chan error, 1)
			go func() { _, err := r.ReadDirPage(ctx, root, "", 64); done <- err }()
			awaitDemand(t, entered)
			branch := r.ActiveTarget().branch.(*cache.FS)
			valid, err := branch.ReadDir(ctx, 1)
			if err != nil || len(valid) != 2 {
				t.Fatal(err)
			}
			fs := branch.Inner.(*remote.FS)
			fs.ForgetIno(valid[0].Ino)
			if _, ok := fs.ResolveNodeID(valid[0].Ino); ok {
				t.Fatal("expected local eviction")
			}
			unblock()
			if err := awaitDemand(t, done); !errors.Is(err, inofs.ErrAgain) {
				t.Errorf("late size conflict: %v", err)
			}
			if used := budget.UsedBy(membudget.ClassInodeTable); used != 394 {
				t.Errorf("changed index cost %d", used)
			}
			a, err := r.Lookup(ctx, root, demandID(1))
			if err != nil || a.Size != 1024 || a.Revision != 2 {
				t.Errorf("stale metadata: %+v %v", a, err)
			}
			f, err := r.Open(ctx, a.Ino, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = f.Release(ctx) }()
			checkDemandRead(t, f, demandID(1))
		})
	}
}

func TestDemandStreamAliasPermissions(t *testing.T) {
	for _, tc := range []struct {
		name          string
		first, second int64
		conflict      bool
	}{
		{"compatible", 2, 2, false}, {"same-version", 2, 2, true}, {"unknown-version", 2, 0, true},
		{"both-unknown", 0, 0, true}, {"compatible-unknown", 0, 0, false}, {"initial-unknown", 0, 2, true},
	} {
		conflict := tc.conflict
		t.Run(tc.name, func(t *testing.T) {
			r, root, s := newDemandRouter(t, 2, nil)
			s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
				if req.Op != "readdir" {
					return false
				}
				a := demandAttr(demandID(1))
				a.Mode = 0
				a.Revision = tc.first
				name, next := "x", "more"
				if req.Cursor != "" {
					name, next = "y", ""
					a.Revision = tc.second
					if conflict {
						a.Mode = 0644
					}
				}
				_ = json.NewEncoder(w).Encode(client.V2MetaReadDirResponse{NextCursor: next, Entries: []client.V2MetaDirEntry{{Name: name, NodeID: a.NodeID, Kind: a.Kind, Attr: &a}}})
				return true
			})
			ctx := inofs.WithCaller(t.Context(), 1001, 1001)
			p, err := r.ReadDirPageInStream(ctx, root, "", 1, nil, nil)
			if err != nil || len(p.Entries) != 1 || p.NextCursor == "" {
				t.Fatal(err)
			}
			check := func() {
				t.Helper()
				f, err := r.Open(ctx, p.Entries[0].Ino, 0)
				if f != nil {
					_ = f.Release(ctx)
				}
				if !errors.Is(err, inofs.ErrAccess) || len(s.calls("batch-read")) != 0 {
					t.Errorf("first alias mode changed: %v", err)
				}
			}
			check()
			rest, err := r.ReadDirPageInStream(ctx, root, p.NextCursor, 1, map[string]bool{"more": true}, map[string]bool{"x": true})
			if conflict {
				if err == nil || len(rest.Entries) != 0 {
					t.Error("conflicting alias accepted")
				}
			} else if err != nil || len(rest.Entries) != 1 || rest.Entries[0].Ino != p.Entries[0].Ino {
				t.Error("consistent alias rejected", err)
			}
			check()
		})
	}
}

func TestDemandPermissionAfterLocalEviction(t *testing.T) {
	for _, conflict := range []bool{true, false} {
		t.Run(fmt.Sprint(conflict), func(t *testing.T) {
			r, root, s := newDemandRouter(t, 1, nil)
			entered, release := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
				a := demandAttr(demandID(1))
				a.Mode = 0
				switch req.Op {
				case "readdir":
					if req.Limit == 64 {
						close(entered)
						<-release
						if conflict {
							a.Mode = 0644
						}
					}
					_ = json.NewEncoder(w).Encode(client.V2MetaReadDirResponse{Entries: []client.V2MetaDirEntry{{Name: a.NodeID, NodeID: a.NodeID, Kind: a.Kind, Attr: &a}}})
				case "lookup":
					_ = json.NewEncoder(w).Encode(client.V2MetaLookupResponse{Attr: a})
				case "getattr":
					_ = json.NewEncoder(w).Encode(client.V2MetaGetAttrResponse{Attr: a})
				default:
					return false
				}
				return true
			})
			ctx := inofs.WithCaller(t.Context(), 1001, 1001)
			done := make(chan error, 1)
			go func() { _, err := r.ReadDirPage(ctx, root, "", 64); done <- err }()
			awaitDemand(t, entered)
			branch := r.ActiveTarget().branch.(*cache.FS)
			entries, err := branch.ReadDir(ctx, 1)
			if err != nil || len(entries) != 1 {
				t.Fatal(err)
			}
			branch.Inner.(*remote.FS).ForgetIno(entries[0].Ino)
			unblock()
			if err := awaitDemand(t, done); (conflict && !errors.Is(err, inofs.ErrAgain)) || (!conflict && err != nil) {
				t.Errorf("remap result: %v", err)
			}
			a, err := r.Lookup(ctx, root, demandID(1))
			if err != nil {
				t.Fatal(err)
			}
			f, err := r.Open(ctx, a.Ino, 0)
			if f != nil {
				_ = f.Release(ctx)
			}
			if !errors.Is(err, inofs.ErrAccess) || len(s.calls("batch-read"))+len(s.calls("read-plan")) != 0 {
				t.Errorf("retained mode: %o open=%v", a.Mode, err)
			}
		})
	}
}

func TestDemandConcurrentPageCommit(t *testing.T) {
	for _, scenario := range []string{"default", "no-positive-cache", "evicted", "evicted-relist", "evicted-refused", "evicted-refused-relist", "evicted-refused-dir"} {
		t.Run(scenario, func(t *testing.T) {
			evicted := strings.HasPrefix(scenario, "evicted")
			entered, release := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			var checks atomic.Int32
			limit, want := int64(1<<20), int64(261)
			if strings.Contains(scenario, "refused") {
				limit, want = 260, 0
			}
			budget := membudget.New(limit, membudget.ModeEnforce, nil)
			r, root, s := newDemandRouter(t, 2, func(cfg *Config) {
				cfg.Budget = budget
				maxNodes := 32
				if evicted {
					maxNodes = 1
					cfg.MaxTrackedInodes = 2
					cfg.Cache.DisableLookupDirPrefetch = true
				}
				if scenario == "evicted-refused-dir" {
					cfg.Cache.NegativeTTL = -1
				}
				if scenario == "no-positive-cache" || scenario == "evicted-refused-dir" {
					cfg.Cache.EntryTTL = -1
				}
				configureDemandBranch(cfg, maxNodes, func() {
					// Pause between the old page's preflight and its atomic commit.
					if checks.Add(1) == 2 {
						close(entered)
						<-release
					}
				})
			})
			s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
				if req.Op != "readdir" {
					return false
				}
				a := demandAttr(demandID(1))
				if req.Limit == 64 {
					a.NodeID = demandID(2)
				}
				next := "more"
				if scenario == "evicted-refused-dir" && req.Limit == 128 {
					next = ""
				}
				_ = json.NewEncoder(w).Encode(client.V2MetaReadDirResponse{NextCursor: next, Entries: []client.V2MetaDirEntry{{Name: demandID(1), NodeID: a.NodeID, Kind: a.Kind, Attr: &a}}})
				return true
			})
			ctx := t.Context()
			r.PinIno(root)
			defer r.UnpinIno(root)
			done := make(chan error, 1)
			go func() {
				p, err := r.ReadDirPage(ctx, root, "", 64)
				if len(p.Entries) != 0 {
					t.Error("stale entry escaped")
				}
				done <- err
			}()
			awaitDemand(t, entered)
			live, err := r.ReadDirPage(ctx, root, "", 128)
			if err != nil || len(live.Entries) != 1 {
				t.Fatal(err)
			}
			if want == 0 && budget.Refusals() == 0 {
				t.Fatal("missing budget rejection")
			}
			if evicted {
				for _, id := range []int{2, 3} {
					if _, err := r.Lookup(ctx, root, demandID(id)); err != nil {
						t.Fatal(err)
					}
				}
				if r.TryPinIno(live.Entries[0].Ino) {
					r.UnpinIno(live.Entries[0].Ino)
					t.Fatal("missing eviction")
				}
			}
			unblock()
			if err := awaitDemand(t, done); !errors.Is(err, inofs.ErrAgain) {
				t.Errorf("expected conflict: %v", err)
			}
			wantIno := live.Entries[0].Ino
			if evicted {
				if used := budget.UsedBy(membudget.ClassInodeTable); used != want {
					t.Errorf("unexpected charge %d", used)
				}
				if strings.HasSuffix(scenario, "relist") {
					p, err := r.ReadDirPage(ctx, root, "", 128)
					if err != nil || len(p.Entries) != 1 {
						t.Fatalf("immediate relist %v %v", p, err)
					}
				}
				a, err := r.Lookup(ctx, root, demandID(1))
				if err != nil {
					t.Fatal(err)
				}
				wantIno = a.Ino
			}
			p, err := r.ReadDirPage(ctx, root, "", 128)
			if err != nil || len(p.Entries) != 1 || p.Entries[0].Ino != wantIno || budget.UsedBy(membudget.ClassInodeTable) != want {
				t.Errorf("inconsistent re-list %v %v used=%d", p, err, budget.UsedBy(membudget.ClassInodeTable))
			}
			f, err := r.Open(ctx, wantIno, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = f.Release(ctx) }()
			checkDemandRead(t, f, demandID(1))
		})
	}
}

func TestDemandTargetOnlyClient(t *testing.T) {
	s := &demandServer{t: t, files: 2, driveID: "drive_a"}
	srv := httptest.NewServer(s)
	t.Cleanup(srv.Close)
	off := false
	r, err := New(Config{Main: newFakeMain(), Cache: cache.Config{PrefetchOnReadDir: &off}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := r.Stop(context.Background()); err != nil {
			t.Error(err)
		}
	})
	spec := TargetSpec{FSID: s.driveID, Client: client.New(srv.URL, "test")}
	for round := 1; round <= 2; round++ {
		target, err := r.NewTarget(spec)
		if err != nil {
			t.Fatal(err)
		}
		if err := r.ActivateBinding(target, "/deps"); err != nil {
			t.Fatal(err)
		}
		root, err := r.Lookup(t.Context(), inofs.RootIno, "deps")
		if err != nil {
			t.Fatal(err)
		}
		entries := demandEntries(t, r, root.Ino, 2)
		if s.batchCount() != round-1 || len(s.calls("read-plan")) != 0 {
			t.Fatal("listing fetched content")
		}
		f := openDemand(t, r, entries[0].Ino)
		if s.batchCount() != round {
			t.Fatalf("round %d: first Open batches=%d", round, s.batchCount())
		}
		checkDemandRead(t, f, demandID(1))
		checkDemandRead(t, openDemand(t, r, entries[1].Ino), demandID(2))
		if s.batchCount() != round || len(s.calls("read-plan")) != 0 {
			t.Fatal("did not reuse batch")
		}
		slots := reflect.ValueOf(target.branch.(*cache.FS)).Elem().FieldByName("cfg").FieldByName("DemandSlots")
		if cap(r.cfg.Cache.DemandSlots) != 4 || slots.Pointer() != reflect.ValueOf(r.cfg.Cache.DemandSlots).Pointer() {
			t.Fatal("target did not inherit the router slots")
		}
		r.Unbind()
	}
}
