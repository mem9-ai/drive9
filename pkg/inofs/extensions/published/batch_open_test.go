package published

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
	"github.com/mem9-ai/drive9/pkg/inofs"
	"github.com/mem9-ai/drive9/pkg/inofs/extensions/cache"
)

func demandEntries(t *testing.T, r *Router, root uint64, n int) []inofs.DirEntry {
	t.Helper()
	entries, err := r.ReadDir(t.Context(), root)
	if err != nil || len(entries) != n {
		t.Fatalf("list count=%d want %d err=%v", len(entries), n, err)
	}
	return entries
}
func openDemand(t *testing.T, r *Router, ino uint64) inofs.File {
	t.Helper()
	f, err := r.Open(inofs.WithCaller(t.Context(), 1001, 1001), ino, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := f.Release(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return f
}

type demandOpenResult struct {
	f   inofs.File
	err error
}

func openDemandAsync(ctx context.Context, r *Router, ino uint64) <-chan demandOpenResult {
	done := make(chan demandOpenResult, 1)
	go func() { f, err := r.Open(ctx, ino, 0); done <- demandOpenResult{f, err} }()
	return done
}

func demandHTTPError(w http.ResponseWriter, status int, code string) {
	w.Header().Del(client.V2MetaPublishedFSIDHeader)
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(client.V2MetaErrorResponse{Code: code, Message: code})
}

type releaseProbe struct {
	inofs.Filesystem
	count atomic.Int32
}
type releaseFile struct {
	inofs.File
	probe *releaseProbe
}

func (b *releaseProbe) Open(ctx context.Context, ino uint64, flags uint32) (inofs.File, error) {
	f, err := b.Filesystem.Open(ctx, ino, flags)
	if err != nil {
		return nil, err
	}
	return &releaseFile{f, b}, nil
}
func (f *releaseFile) Release(ctx context.Context) error {
	f.probe.count.Add(1)
	return f.File.Release(ctx)
}

func TestDemandOpenErrors(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		code   string
		posts  int
		want   error
		single bool
	}{
		{"retry", 503, client.V2MetaErrCodePublishedFSUnavailable, 2, nil, false},
		{"exhausted", 503, client.V2MetaErrCodePublishedFSUnavailable, 3, nil, true},
		{"transport", 0, "", 2, nil, false},
		{"transport-exhausted", 0, "", 3, nil, true},
		{"canceled", 499, client.V2MetaErrCodeCanceled, 1, syscall.ECANCELED, false},
		{"timeout", 504, client.V2MetaErrCodeTimeout, 1, syscall.ETIMEDOUT, false},
		{"auth", 401, "UNAUTHORIZED", 1, inofs.ErrAccess, false},
		{"deleted", 404, client.V2MetaErrCodePublishedFSNotFound, 1, syscall.EIO, false},
		{"proof", 200, "", 1, syscall.EIO, false},
		{"denied", 200, client.V2MetaBatchStatusAccessDenied, 1, inofs.ErrAccess, false},
		{"missing", 200, client.V2MetaBatchStatusNotFound, 1, inofs.ErrNotFound, false},
		{"not-inline", 200, client.V2MetaBatchStatusNotInline, 1, nil, true},
		{"too-large", 200, client.V2MetaBatchStatusTooLarge, 1, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, root, s := newDemandRouter(t, 2, nil)
			entries := demandEntries(t, r, root, 2)
			target := r.ActiveTarget()
			b := target.branch.(*cache.FS)
			probe := &releaseProbe{Filesystem: b.Inner}
			b.Inner = probe
			before := target.refs
			s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
				if req.Op != "batch-read" {
					return false
				}
				if (tc.name == "retry" || tc.name == "transport") && s.batchCount() == 2 {
					return false
				}
				switch tc.status {
				case 0:
					panic(http.ErrAbortHandler)
				case 200:
					if tc.name == "proof" {
						w.Header().Set(client.V2MetaPublishedFSIDHeader, "drive_b")
						return false
					}
					_ = json.NewEncoder(w).Encode(client.V2MetaBatchReadResponse{Items: []client.V2MetaBatchItem{
						{NodeID: demandID(1), Status: tc.code}, demandItem(demandID(2)),
					}})
				default:
					demandHTTPError(w, tc.status, tc.code)
				}
				return true
			})
			f, err := r.Open(t.Context(), entries[0].Ino, 0)
			if !errors.Is(err, tc.want) || s.batchCount() != tc.posts || len(s.calls("read-plan")) != 0 {
				t.Fatalf("open err=%v posts=%d want=%d", err, s.batchCount(), tc.posts)
			}
			for _, call := range s.calls("batch-read") {
				checkGroup(t, call, 1, 2)
			}
			if tc.want != nil {
				if f != nil || target.refs != before || r.byGlobal[entries[0].Ino].openRefs != 0 || probe.count.Load() != 1 || errors.Is(err, inofs.ErrLocalCanceled) {
					t.Fatal("failed open retained a handle or changed error")
				}
			} else {
				readDemandResult(t.Context(), f, 1025).check(t, demandData(demandID(1)))
				if err := f.Release(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			if tc.status == 200 && tc.code != "" {
				readDemandFile(t, r, s, entries[1].Ino, 2, 1)
			}
			plans := s.calls("read-plan")
			if tc.single && (len(plans) != 1 || plans[0].NodeID != demandID(1)) || !tc.single && len(plans) != 0 || s.batchCount() != tc.posts {
				t.Fatal("wrong fallback", plans, s.batchCount())
			}
		})
	}
}

func demandItem(id string) client.V2MetaBatchItem {
	a := demandAttr(id)
	return client.V2MetaBatchItem{NodeID: id, Status: client.V2MetaBatchStatusOK, Revision: a.Revision, Attr: &a, InlineDataBase64: base64.StdEncoding.EncodeToString(demandData(id))}
}

const demandBudgetLimit = 1 << 20

func reclaimDemand(t *testing.T, b *membudget.Budget, amount int64) {
	t.Helper()
	before := b.UsedBy(membudget.ClassReadCache)
	n := int64(demandBudgetLimit) - b.Used() + amount
	if err := b.Acquire(membudget.ClassWriteBuffer, n); err != nil {
		t.Fatal("reclaim", err)
	}
	b.Release(membudget.ClassWriteBuffer, n)
	if got := before - b.UsedBy(membudget.ClassReadCache); got != amount {
		t.Fatalf("reclaimed %d want %d", got, amount)
	}
}

func TestDemandHotOpen(t *testing.T) {
	for _, scenario := range []string{"sibling", "filled", "retry", "direct"} {
		t.Run(scenario, func(t *testing.T) {
			budget := membudget.New(demandBudgetLimit, membudget.ModeEnforce, nil)
			r, root, s := newDemandRouter(t, 2, func(c *Config) { c.Budget = budget })
			entries := demandEntries(t, r, root, 2)
			a, b := entries[0].Ino, entries[1].Ino
			s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
				if scenario != "direct" && req.Op == "batch-read" && s.batchCount() == 1 {
					demandHTTPError(w, 500, "INTERNAL")
					return true
				}
				return false
			})
			check := func(batch, plan int) {
				t.Helper()
				if s.batchCount() != batch || len(s.calls("read-plan")) != plan {
					t.Fatalf("got batches=%d plans=%d want %d/%d", s.batchCount(), len(s.calls("read-plan")), batch, plan)
				}
			}
			first := openDemand(t, r, a)
			check(1, 0)
			checkGroup(t, s.calls("batch-read")[0], 1, 2)
			reads := 0
			if scenario == "filled" {
				checkDemandRead(t, first, demandID(1))
				reads = 1
			}
			if err := first.Release(t.Context()); err != nil {
				t.Fatal(err)
			}
			check(1, reads)
			if scenario == "sibling" {
				readDemandFile(t, r, s, b, 2, 2)
				checkGroup(t, s.calls("batch-read")[1], 1, 2)
				check(2, 0)
				return
			}
			if scenario == "filled" {
				readDemandFile(t, r, s, a, 1, 1)
				check(1, 1)
				return
			}
			batches := 1
			if scenario == "retry" {
				idle := openDemand(t, r, a)
				check(1, 0)
				if err := idle.Release(t.Context()); err != nil {
					t.Fatal(err)
				}
				check(1, 0)
				f := openDemand(t, r, a)
				check(1, 0)
				for _, off := range []int64{-1, 0, 1024, 1025} {
					dst := []byte{0xcc}
					if off == 0 {
						dst = nil
					}
					n, err := f.ReadAt(t.Context(), off, dst)
					if n != 0 || (off < 0 && !errors.Is(err, inofs.ErrInvalid)) || (off >= 0 && err != nil) {
						t.Fatalf("offset %d: %d %v", off, n, err)
					}
					check(1, 0)
				}
				checkDemandRead(t, f, demandID(1))
				check(2, 0)
				checkGroup(t, s.calls("batch-read")[1], 1, 2)
				if err := f.Release(t.Context()); err != nil {
					t.Fatal(err)
				}
				check(2, 0)
				batches = 2
			}
			readDemandFile(t, r, s, b, 2, batches)
			reclaimDemand(t, budget, 1024)
			next := openDemand(t, r, a)
			if scenario == "retry" {
				check(batches, 0)
			} else {
				check(batches+1, 0)
			}
			checkDemandRead(t, next, demandID(1))
			check(batches+1, 0)
			checkGroup(t, s.calls("batch-read")[batches], 1, 1)
			if err := next.Release(t.Context()); err != nil {
				t.Fatal(err)
			}
			check(batches+1, 0)
		})
	}
}

func TestDemandEmptyEOFAndUncached(t *testing.T) {
	for _, scenario := range []string{"empty", "disabled", "refused", "active-refused"} {
		t.Run(scenario, func(t *testing.T) {
			b := membudget.New(260, membudget.ModeEnforce, nil)
			r, root, s := newDemandRouter(t, 1, func(cfg *Config) {
				if scenario == "disabled" {
					cfg.Cache.MaxDataBytes = -1
				}
				if scenario == "refused" || scenario == "active-refused" {
					cfg.Budget = b
				}
				if scenario == "active-refused" {
					*cfg.Cache.PrefetchOnReadDir = true
				}
			})
			var started chan struct{}
			if scenario == "active-refused" {
				started = make(chan struct{})
			}
			s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
				if req.Op == "batch-read" && started != nil {
					close(started)
				}
				if req.Op != "readdir" || scenario != "empty" {
					return false
				}
				a := demandAttr(demandID(1))
				a.Size = 0
				_ = json.NewEncoder(w).Encode(client.V2MetaReadDirResponse{Entries: []client.V2MetaDirEntry{{Name: a.NodeID, Kind: a.Kind, NodeID: a.NodeID, Attr: &a}}})
				return true
			})
			entries := demandEntries(t, r, root, 1)
			if started != nil {
				awaitDemand(t, started)
			}
			f := openDemand(t, r, entries[0].Ino)
			if scenario == "empty" {
				readDemandResult(t.Context(), f, 1).check(t, nil)
				if s.batchCount() != 0 || len(s.calls("read-plan")) != 0 {
					t.Fatal("read empty contents")
				}
			} else {
				checkDemandRead(t, f, demandID(1))
				expected := 0
				if started != nil {
					expected = 1
				}
				if s.batchCount() != expected || len(s.calls("read-plan")) != 1 || b.UsedBy(membudget.ClassInodeTable) != 0 {
					t.Fatal("uncached fallback wrong")
				}
			}
		})
	}
}

func TestDemandInterruptedAuthorization(t *testing.T) {
	r, root, s := newDemandRouter(t, 1, func(cfg *Config) { cfg.Cache.AttrTTL = -1 })
	e := demandEntries(t, r, root, 1)[0]
	entered, unblock := holdDemandRequest(t, s, "getattr")
	defer unblock()
	ctx, cancel := context.WithCancel(inofs.WithCaller(t.Context(), 1001, 1001))
	defer cancel()
	target := r.ActiveTarget()
	started := openDemandAsync(ctx, r, e.Ino)
	awaitDemand(t, entered)
	cancel()
	got := awaitDemand(t, started)
	if got.f != nil || !errors.Is(got.err, inofs.ErrLocalCanceled) || target.refs != 1 || r.byGlobal[e.Ino].openRefs != 0 {
		t.Fatalf("authorization interruption f=%v err=%v refs=%d", got.f != nil, got.err, target.refs)
	}
	if s.batchCount() != 0 || len(s.calls("read-plan")) != 0 {
		t.Fatal("content requested before authorization")
	}
	unblock()
	readDemandFile(t, r, s, e.Ino, 1, 1)
	if len(s.calls("read-plan")) != 0 {
		t.Fatal("cancellation poisoned retry")
	}
}

func TestDemandFullListRejectsFailedThirdPage(t *testing.T) {
	r, root, s := newDemandRouter(t, 417, func(c *Config) { c.Cache.DisableLookupDirPrefetch = true })
	s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
		if req.Op != "readdir" || req.Cursor != "after/256" {
			return false
		}
		demandHTTPError(w, 504, client.V2MetaErrCodeTimeout)
		return true
	})
	ctx := t.Context()
	es, err := r.ReadDir(ctx, root)
	if !errors.Is(err, syscall.ETIMEDOUT) || len(es) != 0 || len(s.calls("readdir")) != 3 {
		t.Fatal("partial listing", len(es), err)
	}
	for _, i := range []int{1, 257} {
		a, err := r.Lookup(ctx, root, demandID(i))
		if err != nil {
			t.Fatal(err)
		}
		readDemandFile(t, r, s, a.Ino, i, 0)
	}
	if len(s.calls("lookup")) != 2 || len(s.calls("read-plan")) != 2 {
		t.Fatal("failure cached a prefix or a miss")
	}
}

func TestDemandSameCursorAcrossTargets(t *testing.T) {
	r, old, s := newDemandRouter(t, 2, nil)
	r.PinIno(old)
	defer r.UnpinIno(old)
	r.Unbind()
	current := activateDemandTarget(t, r)
	ctx := t.Context()
	var pages []inofs.DirPage
	for _, root := range []uint64{old, current} {
		p, err := r.ReadDirPageInStream(ctx, root, "", 1, nil, nil)
		if err != nil || len(p.Entries) != 1 || p.NextCursor != "after/1" {
			t.Fatal("first page", p, err)
		}
		pages = append(pages, p)
	}
	if pages[0].Entries[0].Ino == pages[1].Entries[0].Ino {
		t.Fatal("shared target inode")
	}
	for i, root := range []uint64{current, old} {
		p, err := r.ReadDirPageInStream(ctx, root, "after/1", 1, map[string]bool{"after/1": true}, nil)
		if err != nil || len(p.Entries) != 1 || p.NextCursor != "" {
			t.Fatal("last page", p, err)
		}
		readDemandFile(t, r, s, p.Entries[0].Ino, 2, i+1)
	}
	if len(s.calls("readdir")) != 4 || len(s.calls("read-plan")) != 0 {
		t.Fatal("cursor crossed target")
	}
	for _, req := range s.calls("batch-read") {
		checkGroup(t, req, 2, 2)
	}
}

func TestDemandMainShadowSameName(t *testing.T) {
	main := newFakeMain()
	parent := seedMainDir(t, main, 1, "deps")
	seedFile(t, main.mem, parent.Ino, demandID(1), "main")
	r, root, s := newDemandRouter(t, 2, func(c *Config) { c.Main = main })
	ctx := t.Context()
	es := demandEntries(t, r, root, 2)
	readDemandFile(t, r, s, es[0].Ino, 1, 1)
	checkGroup(t, s.calls("batch-read")[0], 1, 2)
	r.Unbind()
	child, err := r.Lookup(ctx, parent.Ino, demandID(1))
	if err != nil || inofs.IsPublishedIno(child.Ino) {
		t.Fatal("missing Main child", err)
	}
	mainFD, err := r.Open(ctx, child.Ino, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = mainFD.Release(ctx) }()
	readDemandResult(ctx, mainFD, 5).check(t, []byte("main"))
	if s.batchCount() != 1 || len(s.calls("read-plan")) != 0 {
		t.Fatal("same-name Main reached Published")
	}
}

func TestDemandRejectsPartialOrTrailingListing(t *testing.T) {
	for _, bad := range []string{"206", "trailing"} {
		for _, afterPrefix := range []bool{false, true} {
			t.Run(bad+map[bool]string{true: "/continuation", false: "/first"}[afterPrefix], func(t *testing.T) {
				r, root, s := newDemandRouter(t, 3, func(c *Config) { c.Cache.DisableLookupDirPrefetch = true })
				ctx := t.Context()
				cursor := ""
				var first inofs.DirEntry
				if afterPrefix {
					p, err := r.ReadDirPage(ctx, root, "", 1)
					if err != nil || len(p.Entries) != 1 || p.NextCursor == "" {
						t.Fatal(p, err)
					}
					first, cursor = p.Entries[0], p.NextCursor
				}
				s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
					if req.Op != "readdir" {
						return false
					}
					if bad == "206" {
						w.WriteHeader(http.StatusPartialContent)
					}
					a := demandAttr(demandID(2))
					_ = json.NewEncoder(w).Encode(client.V2MetaReadDirResponse{Entries: []client.V2MetaDirEntry{{NodeID: a.NodeID, Kind: a.Kind, Name: a.NodeID, Attr: &a}}})
					if bad == "trailing" {
						_, _ = w.Write([]byte("{}"))
					}
					return true
				})
				p, err := r.ReadDirPage(ctx, root, cursor, 128)
				if !errors.Is(err, syscall.EIO) || len(p.Entries) != 0 {
					t.Errorf("partial page accepted err=%v", err)
				}
				for _, i := range []int{2, 3} {
					a, err := r.Lookup(ctx, root, demandID(i))
					if err != nil {
						t.Fatal("false negative", err)
					}
					readDemandFile(t, r, s, a.Ino, i, 0)
				}
				if len(s.calls("lookup")) != 2 || len(s.calls("read-plan")) != 2 {
					t.Error("invalid listing installed")
				}
				if afterPrefix {
					readDemandFile(t, r, s, first.Ino, 1, 1)
					checkGroup(t, s.calls("batch-read")[0], 1, 1)
				}
			})
		}
	}
}
