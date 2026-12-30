package published

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
	"github.com/mem9-ai/drive9/pkg/inofs"
	"github.com/mem9-ai/drive9/pkg/inofs/extensions/cache"
)

func holdDemandRequest(t *testing.T, s *demandServer, op string) (<-chan struct{}, func()) {
	t.Helper()
	entered, release := make(chan struct{}), make(chan struct{})
	signal := sync.OnceFunc(func() { close(entered) })
	unblock := sync.OnceFunc(func() { close(release) })
	t.Cleanup(unblock)
	s.onRequest(func(_ http.ResponseWriter, req demandRequest) bool {
		if req.Op == op {
			signal()
			<-release
		}
		return false
	})
	return entered, unblock
}

func TestDemandConcurrentOpens(t *testing.T) {
	for _, which := range []string{"none", "leader", "follower", "all"} {
		t.Run(which, func(t *testing.T) {
			r, root, s := newDemandRouter(t, 20, nil)
			entries := demandEntries(t, r, root, 20)
			target := r.ActiveTarget()
			if target.refs != 1 {
				t.Fatal("expected one active binding")
			}
			entered, unblock := holdDemandRequest(t, s, "batch-read")
			defer unblock()
			pending := make([]<-chan demandOpenResult, 20)
			cancel := make([]context.CancelFunc, 20)
			for i, e := range entries {
				ctx, stop := context.WithCancel(t.Context())
				cancel[i] = stop
				defer stop()
				ready := make(chan struct{})
				pending[i] = openDemandAsync(interruptOnWait{ctx, sync.OnceFunc(func() { close(ready) })}, r, e.Ino)
				awaitDemand(t, ready)
				if i == 0 {
					awaitDemand(t, entered)
				}
			}
			for i, stop := range cancel {
				if which == "all" || which == "leader" && i == 0 || which == "follower" && i == 1 {
					stop()
					got := awaitDemand(t, pending[i])
					if got.f != nil || !errors.Is(got.err, context.Canceled) {
						t.Fatalf("cancel %d: %v", i, got.err)
					}
					pending[i] = nil
				}
			}
			if s.batchCount() != 1 || len(s.calls("read-plan")) != 0 {
				t.Fatal("not sharing one RPC")
			}
			unblock()
			for i, result := range pending {
				if result == nil {
					continue
				}
				got := awaitDemand(t, result)
				if got.err != nil {
					t.Fatal(got.err)
				}
				checkDemandRead(t, got.f, demandID(i+1))
				if err := got.f.Release(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			readDemandFile(t, r, s, entries[0].Ino, 1, 1)
			checkGroup(t, s.calls("batch-read")[0], 1, 20)
			if target.refs != 1 {
				t.Fatal("unbalanced opens", target.refs)
			}
			r.Unbind()
			awaitDemand(t, target.stopped)
			if len(s.calls("read-plan")) != 0 || target.refs != 0 {
				t.Fatal("remaining references or single reads", target.refs)
			}
		})
	}
}

func TestDemandReadCoordination(t *testing.T) {
	const limit = 262144
	for _, via := range []string{"fd", "router"} {
		for _, order := range []string{"batch", "evict", "single", "before-list"} {
			for _, size := range []int{limit - 1, limit, limit + 1} {
				t.Run(fmt.Sprintf("%s/%s/%d", via, order, size), func(t *testing.T) {
					budget := membudget.New(demandBudgetLimit, membudget.ModeEnforce, nil)
					r, root, s := newDemandRouter(t, 2, func(c *Config) { c.Budget = budget })
					cfg := reflect.ValueOf(r.ActiveTarget().branch.(*cache.FS)).Elem().FieldByName("cfg")
					if cfg.FieldByName("BlockSize").Int() != 65536 || cfg.FieldByName("MaxDataBytes").Int() != 1<<20 || cfg.FieldByName("ParallelReadConcurrency").Int() != 2 {
						t.Fatal("unexpected bypass configuration")
					}
					ctx := t.Context()
					prior, err := r.Lookup(ctx, root, demandID(2))
					if err != nil {
						t.Fatal(err)
					}
					old := openDemand(t, r, prior.Ino)
					list := func() []inofs.DirEntry {
						entries := demandEntries(t, r, root, 2)
						if entries[1].Ino != prior.Ino || s.batchCount() != 0 {
							t.Fatal("old FD lost")
						}
						return entries
					}
					var entries []inofs.DirEntry
					if order != "before-list" {
						entries = list()
					}
					read := func(ctx context.Context, off int64, n int) demandReadResult {
						if via == "fd" && off == 0 {
							return readDemandResult(ctx, old, n)
						}
						dst := bytes.Repeat([]byte{0xcc}, n)
						var err error
						if via == "fd" {
							n, err = old.ReadAt(ctx, off, dst)
						} else {
							n, err = r.ReadAt(ctx, prior.Ino, off, dst)
						}
						return demandReadResult{n, err, dst}
					}
					op := "batch-read"
					if order == "single" || order == "before-list" {
						op = "read-plan"
					}
					entered, unblock := holdDemandRequest(t, s, op)
					defer unblock()
					var results []<-chan demandReadResult
					start := func(ctx context.Context) {
						done := make(chan demandReadResult, 1)
						results = append(results, done)
						go func() { done <- read(ctx, 0, size) }()
					}
					plans := 0
					if order == "single" || order == "before-list" {
						start(ctx)
						awaitDemand(t, entered)
						if order == "before-list" {
							entries = list()
						}
						f := openDemand(t, r, entries[0].Ino)
						checkDemandRead(t, f, demandID(1))
						checkGroup(t, s.calls("batch-read")[0], 1, 1)
						unblock()
						plans = 1
					} else {
						a := openDemandAsync(ctx, r, entries[0].Ino)
						awaitDemand(t, entered)
						read(ctx, 0, 0).check(t, nil)
						read(ctx, 1024, size).check(t, nil)
						ready, resume := make(chan struct{}, 8), make(chan struct{})
						wake := sync.OnceFunc(func() { close(resume) })
						defer wake()
						for range 8 {
							start(interruptOnWait{ctx, sync.OnceFunc(func() { ready <- struct{}{}; <-resume })})
							awaitDemand(t, ready)
						}
						if len(s.calls("read-plan")) != 0 {
							t.Fatal("single read while batch in progress")
						}
						unblock()
						opened := awaitDemand(t, a)
						if opened.err != nil {
							t.Fatal(opened.err)
						}
						if err := opened.f.Release(ctx); err != nil {
							t.Fatal(err)
						}
						if order == "evict" {
							reclaimDemand(t, budget, 1024)
							plans = 1
						}
						wake()
						checkGroup(t, s.calls("batch-read")[0], 1, 2)
					}
					for _, done := range results {
						awaitDemand(t, done).check(t, demandData(demandID(2)))
					}
					read(ctx, 991, size).check(t, demandData(demandID(2))[991:])
					read(ctx, 1<<62, size).check(t, nil)
					if got := s.calls("read-plan"); len(got) != plans || plans > 0 && got[0].NodeID != demandID(2) || s.batchCount() != 1 {
						t.Fatalf("plans=%v wanted=%d batches=%d", got, plans, s.batchCount())
					}
				})
			}
		}
	}
}

func TestDemandOverlapsPrefetch(t *testing.T) {
	for _, activeFirst := range []bool{true, false} {
		t.Run(fmt.Sprint(activeFirst), func(t *testing.T) {
			r, root, s := newDemandRouter(t, 3, func(c *Config) {
				*c.Cache.PrefetchOnReadDir = true
				c.Cache.PrefetchMaxFiles = 2
			})
			entered, release := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			var posts atomic.Int32
			second := make(chan struct{})
			s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
				switch req.Op {
				case "readdir":
					// The confirmed prefix [B,C] is one group. A complete listing triggers [A,B].
					if req.Limit == 2 {
						page := client.V2MetaReadDirResponse{NextCursor: "tail"}
						for _, id := range []string{demandID(2), demandID(3)} {
							a := demandAttr(id)
							page.Entries = append(page.Entries, client.V2MetaDirEntry{Name: id, NodeID: id, Kind: a.Kind, Attr: &a})
						}
						_ = json.NewEncoder(w).Encode(page)
						return true
					}
				case "batch-read":
					switch posts.Add(1) {
					case 1:
						close(entered)
						<-release
					case 2:
						close(second)
					}
				}
				return false
			})
			ctx := t.Context()
			p, err := r.ReadDirPage(ctx, root, "", 2)
			if err != nil || len(p.Entries) != 2 {
				t.Fatal(err)
			}
			var c <-chan demandOpenResult
			if activeFirst {
				demandEntries(t, r, root, 3)
				awaitDemand(t, entered)
				c = openDemandAsync(ctx, r, p.Entries[1].Ino)
			} else {
				c = openDemandAsync(ctx, r, p.Entries[1].Ino)
				awaitDemand(t, entered)
				demandEntries(t, r, root, 3)
			}
			awaitDemand(t, second)
			joined := make(chan struct{})
			b := openDemandAsync(interruptOnWait{ctx, sync.OnceFunc(func() { close(joined) })}, r, p.Entries[0].Ino)
			awaitDemand(t, joined)
			unblock()
			for i, done := range []<-chan demandOpenResult{b, c} {
				got := awaitDemand(t, done)
				if got.err != nil {
					t.Fatal(got.err)
				}
				checkDemandRead(t, got.f, demandID(i+2))
				if err := got.f.Release(ctx); err != nil {
					t.Fatal(err)
				}
			}
			calls := s.calls("batch-read")
			if len(calls) != 2 || len(s.calls("read-plan")) != 0 {
				t.Fatalf("wrong calls %+v", calls)
			}
			if activeFirst {
				checkGroup(t, calls[0], 1, 2)
				checkGroup(t, calls[1], 3, 3)
			} else {
				checkGroup(t, calls[0], 2, 3)
				checkGroup(t, calls[1], 1, 1)
			}
		})
	}
}

func activateDemandTarget(t *testing.T, r *Router) uint64 {
	t.Helper()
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
	return root.Ino
}

func TestDemandMountSlots(t *testing.T) {
	for _, n := range []int{1, 4} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			slots := make(chan struct{}, n)
			budget := membudget.New(demandBudgetLimit, membudget.ModeEnforce, nil)
			r, root, s := newDemandRouter(t, n+1, func(cfg *Config) { cfg.Budget = budget; cfg.Cache.DemandSlots = slots; cfg.Cache.PrefetchMaxFiles = 1 })
			old := r.ActiveTarget()
			entries := demandEntries(t, r, root, n+1)
			entered, release := make(chan struct{}, n+1), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			s.onRequest(func(_ http.ResponseWriter, req demandRequest) bool {
				if req.Op == "batch-read" {
					entered <- struct{}{}
					<-release
				}
				return false
			})
			var pending []<-chan demandOpenResult
			for i := range n {
				pending = append(pending, openDemandAsync(t.Context(), r, entries[i].Ino))
				awaitDemand(t, entered)
				if len(slots) != i+1 {
					t.Fatal("wrong concurrent usage", len(slots))
				}
				if i == 0 {
					r.Unbind()
					entries = demandEntries(t, r, activateDemandTarget(t, r), n+1)
				}
			}
			extra := awaitDemand(t, openDemandAsync(t.Context(), r, entries[0].Ino))
			if extra.err != nil || s.batchCount() != n || len(slots) != n {
				t.Fatal("saturation must immediately fall back", extra.err)
			}
			checkDemandRead(t, extra.f, demandID(1))
			if err := extra.f.Release(t.Context()); err != nil {
				t.Fatal(err)
			}
			if plans := s.calls("read-plan"); len(plans) != 1 || plans[0].NodeID != demandID(1) {
				t.Fatal("wrong saturated target")
			}
			unblock()
			for i, p := range pending {
				got := awaitDemand(t, p)
				if got.err != nil {
					t.Fatal(got.err)
				}
				checkDemandRead(t, got.f, demandID(i+1))
				if err := got.f.Release(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			awaitDemand(t, old.stopped)
			if len(slots) != 0 {
				t.Fatal("slot leaked")
			}
			readDemandFile(t, r, s, entries[n].Ino, n+1, n+1)
			if err := r.Stop(context.Background()); err != nil || budget.Used() != 0 || len(slots) != 0 {
				t.Fatal("stop", err, budget.Used(), len(slots))
			}
		})
	}
}

func TestDemandLateBatchAcrossRefresh(t *testing.T) {
	for _, size := range []int{1024, 1234} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			r, root, s := newDemandRouter(t, 2, nil)
			entries := demandEntries(t, r, root, 2)
			ctx := t.Context()
			entered, release := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			fresh := demandAttr(demandID(1))
			fresh.Revision, fresh.Size = 7, int64(size)
			data := bytes.Repeat([]byte("7"), size)
			s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
				switch req.Op {
				case "batch-read":
					if len(req.NodeIDs) == 2 {
						close(entered)
						<-release
						return false
					}
					publishRevisionReply(w, fresh, data, true)
				case "read-plan":
					_ = json.NewEncoder(w).Encode(client.V2MetaReadPlanResponse{Attr: fresh, InlineDataBase64: base64.StdEncoding.EncodeToString(data)})
				default:
					return false
				}
				return true
			})
			old := openDemandAsync(ctx, r, entries[0].Ino)
			awaitDemand(t, entered)
			if got, err := r.BatchRead(ctx, []uint64{entries[0].Ino}); err != nil || !bytes.Equal(got[entries[0].Ino], data) {
				t.Fatal("refresh", err)
			}
			next := openDemand(t, r, entries[0].Ino)
			readDemandResult(ctx, next, 1400).check(t, data)
			unblock()
			got := awaitDemand(t, old)
			if got.err != nil {
				t.Fatal(got.err)
			}
			defer func() { _ = got.f.Release(ctx) }()
			readDemandResult(ctx, got.f, 1400).check(t, data)
			readDemandFile(t, r, s, entries[1].Ino, 2, 2)
			readDemandResult(ctx, openDemand(t, r, entries[0].Ino), 1400).check(t, data)
			if s.batchCount() != 2 || len(s.calls("read-plan")) != 1 || len(s.calls("getattr")) != 1 {
				t.Error("late install destroyed new cache")
			}
		})
	}
}

func TestDemandTriggerSurvivesShards(t *testing.T) {
	r, _, s := newDemandRouter(t, 2, func(c *Config) { c.Cache.MaxDataBytes = 1024 })
	s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
		if req.Op != "capabilities" {
			return false
		}
		_ = json.NewEncoder(w).Encode(client.V2MetaCapabilitiesResponse{DriveID: req.View.DriveID, View: req.View, RootID: "root", ReadOnly: true, BaseRootPath: "/", SupportedViews: []string{"published"}, PseudoRoots: []string{}, Capabilities: client.V2MetaCapabilities{MaxBatchReadItems: 1, MaxBatchReadBytes: 1024}})
		return true
	})
	// The initial root probe has already read capabilities. Apply the lower
	// advertised limit to a fresh target.
	r.Unbind()
	root := activateDemandTarget(t, r)
	entries := demandEntries(t, r, root, 2)
	readDemandFile(t, r, s, entries[0].Ino, 1, 2)
	checkGroup(t, s.calls("batch-read")[0], 1, 1)
	checkGroup(t, s.calls("batch-read")[1], 2, 2)
	if len(s.calls("read-plan")) != 0 {
		t.Error("a later shard evicted the opener")
	}
}

func TestDemandMemberStatusIsolation(t *testing.T) {
	r, root, s := newDemandRouter(t, 3, nil)
	entries := demandEntries(t, r, root, 3)
	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
		if req.Op != "batch-read" {
			return false
		}
		close(entered)
		<-release
		_ = json.NewEncoder(w).Encode(client.V2MetaBatchReadResponse{Items: []client.V2MetaBatchItem{
			{NodeID: demandID(3), Status: client.V2MetaBatchStatusNotFound},
			{NodeID: demandID(2), Status: client.V2MetaBatchStatusAccessDenied}, demandItem(demandID(1)),
		}})
		return true
	})
	ctx := t.Context()
	owner := openDemandAsync(ctx, r, entries[0].Ino)
	awaitDemand(t, entered)
	var pending []<-chan demandOpenResult
	for _, entry := range entries[1:] {
		joined := make(chan struct{})
		pending = append(pending, openDemandAsync(interruptOnWait{ctx, sync.OnceFunc(func() { close(joined) })}, r, entry.Ino))
		awaitDemand(t, joined)
	}
	unblock()
	got := awaitDemand(t, owner)
	if got.err != nil {
		t.Fatal(got.err)
	}
	checkDemandRead(t, got.f, demandID(1))
	if err := got.f.Release(ctx); err != nil {
		t.Fatal(err)
	}
	for i, expected := range []error{inofs.ErrAccess, inofs.ErrNotFound} {
		got := awaitDemand(t, pending[i])
		if got.f != nil || !errors.Is(got.err, expected) {
			t.Errorf("sibling %d err %v", i, got.err)
		}
	}
	if r.ActiveTarget().refs != 1 || s.batchCount() != 1 || len(s.calls("read-plan")) != 0 {
		t.Fatal("incorrect lifetime or requests")
	}
}

func TestDemandStopBeforeWaiterDelivery(t *testing.T) {
	b := membudget.New(demandBudgetLimit, membudget.ModeEnforce, nil)
	r, root, s := newDemandRouter(t, 3, func(c *Config) { c.Budget = b })
	ctx := t.Context()
	a, err := r.Lookup(ctx, root, demandID(2))
	if err != nil {
		t.Fatal(err)
	}
	old := openDemand(t, r, a.Ino)
	entries := demandEntries(t, r, root, 3)
	target := r.ActiveTarget()
	m := r.byGlobal[entries[2].Ino]
	entered, unblock := holdDemandRequest(t, s, "batch-read")
	defer unblock()
	leader := openDemandAsync(ctx, r, entries[0].Ino)
	awaitDemand(t, entered)
	ready, resume := make(chan struct{}, 2), make(chan struct{})
	wake := sync.OnceFunc(func() { close(resume) })
	defer wake()
	paused := func() context.Context {
		return interruptOnWait{ctx, sync.OnceFunc(func() { ready <- struct{}{}; <-resume })}
	}
	reader := make(chan demandReadResult, 1)
	go func() { reader <- readDemandResult(paused(), old, 1024) }()
	follower := openDemandAsync(paused(), r, entries[2].Ino)
	awaitDemand(t, ready)
	awaitDemand(t, ready)
	unblock()
	first := awaitDemand(t, leader)
	if first.err != nil {
		t.Fatal(first.err)
	}
	if err := first.f.Release(ctx); err != nil {
		t.Fatal(err)
	}
	if err := r.Stop(ctx); err != nil || b.Used() != 0 {
		t.Fatal("stop", err, b.Used())
	}
	wake()
	if got := awaitDemand(t, reader); got.n != 0 || !errors.Is(got.err, inofs.ErrStale) {
		t.Errorf("resumed read %d %v", got.n, got.err)
	}
	got := awaitDemand(t, follower)
	if got.f != nil {
		_ = got.f.Release(ctx)
	}
	if !errors.Is(got.err, inofs.ErrStale) || got.f != nil || m.openRefs != 0 || target.refs != 0 {
		t.Errorf("resumed open err=%v refs=%d/%d", got.err, m.openRefs, target.refs)
	}
	if len(s.calls("read-plan")) != 0 || s.batchCount() != 1 || b.Used() != 0 {
		t.Errorf("post-stop plans=%d budget=%d", len(s.calls("read-plan")), b.Used())
	}
}

func TestDemandNonInlineDoesNotJoinActive(t *testing.T) {
	for _, kind := range []string{"s3", "extent"} {
		t.Run(kind, func(t *testing.T) {
			r, root, s := newDemandRouter(t, 1, func(c *Config) { *c.Cache.PrefetchOnReadDir = true })
			entered, release := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
				switch req.Op {
				case "readdir":
					a := demandAttr(demandID(1))
					a.StorageType = kind
					_ = json.NewEncoder(w).Encode(client.V2MetaReadDirResponse{Entries: []client.V2MetaDirEntry{{Name: a.NodeID, NodeID: a.NodeID, Kind: a.Kind, Attr: &a}}})
				case "batch-read":
					close(entered)
					<-release
					demandHTTPError(w, 504, client.V2MetaErrCodeTimeout)
				default:
					return false
				}
				return true
			})
			e := demandEntries(t, r, root, 1)
			awaitDemand(t, entered)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			// The only wait here would be joining active prefetch.
			f, err := r.Open(interruptOnWait{ctx, cancel}, e[0].Ino, 0)
			if err != nil {
				t.Fatal("non-inline open joined prefetch", err)
			}
			defer func() { _ = f.Release(t.Context()) }()
			checkDemandRead(t, f, demandID(1))
			if s.batchCount() != 1 || len(s.calls("read-plan")) != 1 {
				t.Fatal("non-inline read lost ordinary path")
			}
			unblock()
		})
	}
}

func TestDemandHotWhileInFlight(t *testing.T) {
	for _, op := range []string{"read-plan", "batch-read"} {
		t.Run(op, func(t *testing.T) {
			r, root, s := newDemandRouter(t, 2, nil)
			e := demandEntries(t, r, root, 2)
			entered, release := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			var failed atomic.Bool
			s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
				if req.Op == "batch-read" && s.batchCount() == 1 {
					demandHTTPError(w, 500, "INTERNAL")
					return true
				}
				if req.Op == op && !failed.Swap(true) {
					close(entered)
					<-release
					demandHTTPError(w, 500, "INTERNAL")
					return true
				}
				return false
			})
			original := openDemand(t, r, e[0].Ino)
			done := make(chan error, 1)
			go func() {
				if op == "read-plan" {
					done <- readDemandResult(t.Context(), original, 1024).err
					return
				}
				f, err := r.Open(t.Context(), e[1].Ino, 0)
				if err == nil {
					err = f.Release(t.Context())
				}
				done <- err
			}()
			awaitDemand(t, entered)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			hot, err := r.Open(interruptOnWait{ctx, cancel}, e[0].Ino, 0)
			if err != nil {
				t.Fatal("hot Open prematurely joined", err)
			}
			defer func() { _ = hot.Release(t.Context()) }()
			before := s.batchCount()
			unblock()
			if err := awaitDemand(t, done); (op == "read-plan") != (err != nil) {
				t.Fatal("wrong earlier outcome", err)
			}
			checkDemandRead(t, hot, demandID(1))
			if s.batchCount() != before+1 {
				t.Fatalf("lost hot retry posts=%d prior=%d", s.batchCount(), before)
			}
			checkGroup(t, s.calls("batch-read")[before], 1, 2)
		})
	}
}
