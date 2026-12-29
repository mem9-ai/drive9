package published

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
	"github.com/mem9-ai/drive9/pkg/inofs"
	"github.com/mem9-ai/drive9/pkg/inofs/extensions/cache"
	"github.com/mem9-ai/drive9/pkg/inofs/extensions/remote"
)

type demandReadResult struct {
	n    int
	err  error
	data []byte
}

func readDemandResult(ctx context.Context, f inofs.File, size int) demandReadResult {
	b := bytes.Repeat([]byte{0xcc}, size)
	n, err := f.ReadAt(ctx, 0, b)
	return demandReadResult{n, err, b}
}

func (r demandReadResult) check(t *testing.T, want []byte) {
	t.Helper()
	if r.err != nil || r.n != len(want) || !bytes.Equal(r.data[:r.n], want) || !bytes.Equal(r.data[r.n:], bytes.Repeat([]byte{0xcc}, len(r.data)-r.n)) {
		t.Fatalf("read n=%d err=%v, expected %d bytes and untouched tail", r.n, r.err, len(want))
	}
}
func (r demandReadResult) conflict(t *testing.T) {
	t.Helper()
	if r.n != 0 || !errors.Is(r.err, inofs.ErrConflictRevision) || !bytes.Equal(r.data, bytes.Repeat([]byte{0xcc}, len(r.data))) {
		t.Errorf("stale result n=%d err=%v changed-dst=%t", r.n, r.err, r.data[0] != 0xcc)
	}
}

func publishRevisionReply(w http.ResponseWriter, a client.V2MetaAttr, data []byte, withAttr bool) {
	item := client.V2MetaBatchItem{NodeID: a.NodeID, Revision: a.Revision, Status: client.V2MetaBatchStatusOK, InlineDataBase64: base64.StdEncoding.EncodeToString(data)}
	if withAttr {
		item.Attr = &a
	}
	_ = json.NewEncoder(w).Encode(client.V2MetaBatchReadResponse{Items: []client.V2MetaBatchItem{item}})
}

func TestDemandUnpinnedRevision(t *testing.T) {
	for _, stage := range []string{"resident", "waiting", "finished", "no-attr", "refused"} {
		for _, size := range []int{1024, 1350, 641} {
			t.Run(fmt.Sprintf("%s/%d", stage, size), func(t *testing.T) {
				budget := membudget.New(1<<20, membudget.ModeEnforce, nil)
				if stage == "refused" {
					budget = membudget.New(512, membudget.ModeEnforce, nil)
				}
				r, root, s := newDemandRouter(t, 1, func(cfg *Config) { cfg.Budget = budget })
				ctx := inofs.WithCaller(t.Context(), 1001, 1001)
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
				fresh := demandAttr(id)
				fresh.Revision, fresh.Size = 7, int64(size)
				next := bytes.Repeat([]byte("N"), size)
				var advanced atomic.Bool
				entered, release := make(chan struct{}), make(chan struct{})
				unblock := sync.OnceFunc(func() { close(release) })
				defer unblock()
				first := sync.OnceFunc(func() { close(entered); <-release })
				s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
					switch req.Op {
					case "batch-read":
						if len(req.NodeIDs) != 1 || req.NodeIDs[0] != id {
							t.Error("unexpected batch", req)
						}
						publishRevisionReply(w, fresh, next, stage != "no-attr")
					case "read-plan":
						if !advanced.Load() {
							if stage == "waiting" || stage == "finished" {
								first()
							}
							return false
						}
						_ = json.NewEncoder(w).Encode(client.V2MetaReadPlanResponse{Attr: fresh, InlineDataBase64: base64.StdEncoding.EncodeToString(next)})
					default:
						return false
					}
					return true
				})
				leader, follower := make(chan demandReadResult, 1), make(chan demandReadResult, 1)
				joined, resume := make(chan struct{}), make(chan struct{})
				wake := sync.OnceFunc(func() { close(resume) })
				defer wake()
				if stage == "waiting" || stage == "finished" {
					go func() { leader <- readDemandResult(ctx, f, 1536) }()
					awaitDemand(t, entered)
					followerCtx := interruptOnWait{ctx, sync.OnceFunc(func() {
						close(joined)
						if stage == "finished" {
							<-resume
						}
					})}
					go func() { follower <- readDemandResult(followerCtx, f, 1536) }()
					awaitDemand(t, joined)
					if stage == "finished" {
						unblock()
						awaitDemand(t, leader).check(t, demandData(id))
					}
				} else {
					readDemandResult(ctx, f, 1536).check(t, demandData(id))
				}
				if stage != "waiting" && stage != "refused" && budget.UsedBy(membudget.ClassReadCache) != 1024 {
					t.Fatal("missing old L1")
				}
				if stage == "refused" && (budget.UsedBy(membudget.ClassReadCache) != 0 || budget.Refusals() == 0) {
					t.Fatal("missing admission failure")
				}
				metaCalls := len(s.calls("getattr"))
				got, err := r.BatchRead(ctx, []uint64{a.Ino})
				if err != nil || !bytes.Equal(got[a.Ino], next) {
					t.Fatal("explicit refresh", err)
				}
				advanced.Store(true)
				if budget.UsedBy(membudget.ClassReadCache) != 0 {
					t.Error("old L1 still resident")
				}
				unblock()
				wake()
				if stage == "waiting" {
					awaitDemand(t, leader).conflict(t)
				}
				if stage == "waiting" || stage == "finished" {
					awaitDemand(t, follower).conflict(t)
				}
				if budget.UsedBy(membudget.ClassReadCache) != 0 {
					t.Error("late result repopulated L1")
				}
				_, target, branch, ok := r.mappingSnapshot(a.Ino)
				if !ok {
					t.Fatal("mapping lost")
				}
				local := target.branch.(*cache.FS).Inner.(*remote.FS)
				if node, m, ok := local.PublishedSnapshot(branch); !ok || node != id || m.Revision != 7 || m.Size != int64(size) {
					t.Error("node did not retain rev7", node, m)
				}
				freshFD, err := r.Open(ctx, a.Ino, 0)
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = freshFD.Release(ctx) }()
				readDemandResult(ctx, freshFD, 1536).check(t, next)
				readDemandResult(ctx, f, 1536).check(t, next)
				if len(s.calls("getattr")) != metaCalls || len(s.calls("batch-read")) != 1 || len(s.calls("read-plan")) != 2 {
					t.Errorf("getattr=%d/%d plans=%d batches=%d", len(s.calls("getattr")), metaCalls, len(s.calls("read-plan")), len(s.calls("batch-read")))
				}
				want := int64(size)
				if stage == "refused" {
					want = 0
				}
				if budget.UsedBy(membudget.ClassReadCache) != want {
					t.Error("incorrect refreshed charge", budget.UsedBy(membudget.ClassReadCache))
				}
			})
		}
	}
}

func TestDemandExplicitRevisionRechecksPermission(t *testing.T) {
	for _, rev := range []int64{7, 0} {
		t.Run(fmt.Sprint(rev), func(t *testing.T) {
			r, root, s := newDemandRouter(t, 1, nil)
			ctx := inofs.WithCaller(t.Context(), 1001, 1001)
			id := demandID(1)
			a, err := r.Lookup(ctx, root, id)
			if err != nil {
				t.Fatal(err)
			}
			before := len(s.calls("getattr"))
			s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
				if req.Op != "batch-read" {
					return false
				}
				denied := demandAttr(id)
				denied.Revision = rev
				denied.Mode = 0
				publishRevisionReply(w, denied, demandData(id), true)
				return true
			})
			if _, err := r.BatchRead(ctx, []uint64{a.Ino}); err != nil {
				t.Fatal(err)
			}
			f, err := r.Open(ctx, a.Ino, 0)
			if f != nil {
				_ = f.Release(ctx)
			}
			if !errors.Is(err, inofs.ErrAccess) || len(s.calls("getattr")) != before || len(s.calls("batch-read")) != 1 || len(s.calls("read-plan")) != 0 {
				t.Fatalf("permission not refreshed err=%v", err)
			}
			_, target, branch, ok := r.mappingSnapshot(a.Ino)
			if !ok {
				t.Fatal("lost mapping")
			}
			_, node, ok := target.branch.(*cache.FS).Inner.(*remote.FS).PublishedSnapshot(branch)
			cached, err := r.GetAttr(ctx, a.Ino)
			if !ok || node.Mode != 0 || node.Revision != max(rev, 2) || err != nil || cached.Revision != node.Revision || cached.Mode != 0 || len(s.calls("getattr")) != before {
				t.Fatalf("node %+v cached %+v err=%v", node, cached, err)
			}
		})
	}

}

type pausedObservation struct {
	*remote.FS
	stop func(string, int64)
}

func (b *pausedObservation) GetAttr(ctx context.Context, ino uint64) (inofs.Attr, error) {
	a, err := b.FS.GetAttr(ctx, ino)
	b.stop("getattr", a.Revision)
	return a, err
}
func (b *pausedObservation) Lookup(ctx context.Context, ino uint64, name string) (inofs.Attr, error) {
	a, err := b.FS.Lookup(ctx, ino, name)
	b.stop("lookup", a.Revision)
	return a, err
}
func (b *pausedObservation) ReadDir(ctx context.Context, ino uint64) ([]inofs.DirEntry, error) {
	entries, err := b.FS.ReadDir(ctx, ino)
	if len(entries) == 1 && entries[0].Attr != nil {
		b.stop("list", entries[0].Attr.Revision)
	}
	return entries, err
}

func TestDemandLateObservationCannotAuthorizeOpen(t *testing.T) {
	for _, op := range []string{"getattr", "lookup", "list"} {
		t.Run(op, func(t *testing.T) {
			r, root, s := newDemandRouter(t, 2, func(cfg *Config) { cfg.Cache.MaxAttrEntries = 1; cfg.Cache.DisableLookupDirPrefetch = true })
			ctx := inofs.WithCaller(t.Context(), 1001, 1001)
			a, err := r.Lookup(ctx, root, demandID(1))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := r.Lookup(ctx, root, demandID(2)); err != nil {
				t.Fatal(err)
			}
			b := r.ActiveTarget().branch.(*cache.FS)
			entered, release := make(chan struct{}), make(chan struct{})
			resume := sync.OnceFunc(func() { close(release) })
			defer resume()
			pause := sync.OnceFunc(func() { close(entered); <-release })
			b.Inner = &pausedObservation{b.Inner.(*remote.FS), func(method string, rev int64) {
				if method == op && rev == 2 {
					pause()
				}
			}}
			var advanced atomic.Bool
			fresh := demandAttr(demandID(1))
			fresh.Revision, fresh.Mode = 7, 0
			s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
				switch req.Op {
				case "lookup":
					if req.Name != "alias" {
						return false
					}
					_ = json.NewEncoder(w).Encode(client.V2MetaLookupResponse{Attr: demandAttr(demandID(1))})
				case "readdir":
					x := demandAttr(demandID(1))
					_ = json.NewEncoder(w).Encode(client.V2MetaReadDirResponse{Entries: []client.V2MetaDirEntry{{Name: x.NodeID, NodeID: x.NodeID, Kind: x.Kind, Attr: &x}}})
				case "getattr":
					if !advanced.Load() {
						return false
					}
					_ = json.NewEncoder(w).Encode(client.V2MetaGetAttrResponse{Attr: fresh})
				case "batch-read":
					publishRevisionReply(w, fresh, demandData(fresh.NodeID), true)
				default:
					return false
				}
				return true
			})
			done := make(chan error, 1)
			go func() {
				var err error
				switch op {
				case "getattr":
					_, err = r.GetAttr(ctx, a.Ino)
				case "lookup":
					_, err = r.Lookup(t.Context(), root, "alias")
				case "list":
					_, err = b.ReadDir(ctx, 1)
				}
				done <- err
			}()
			awaitDemand(t, entered)
			if _, err := r.BatchRead(ctx, []uint64{a.Ino}); err != nil {
				t.Fatal(err)
			}
			advanced.Store(true)
			resume()
			if err := awaitDemand(t, done); err != nil && !errors.Is(err, inofs.ErrAgain) {
				t.Error(err)
			}
			f, err := r.Open(ctx, a.Ino, 0)
			if f != nil {
				_ = f.Release(ctx)
			}
			if !errors.Is(err, inofs.ErrAccess) {
				t.Errorf("old observation authorized new open: %v", err)
			}
			if attr, err := r.GetAttr(ctx, a.Ino); err != nil || attr.Revision != 7 || attr.Mode != 0 {
				t.Errorf("stale attr %+v %v", attr, err)
			}
		})
	}
}

func TestDemandUnknownPageCannotUndoRefresh(t *testing.T) {
	r, root, s := newDemandRouter(t, 1, nil)
	id := demandID(1)
	ctx := t.Context()
	a, err := r.Lookup(ctx, root, id)
	if err != nil {
		t.Fatal(err)
	}
	f, err := r.Open(ctx, a.Ino, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Release(ctx) }()
	entered, release := make(chan struct{}), make(chan struct{})
	resume := sync.OnceFunc(func() { close(release) })
	defer resume()
	s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
		x := demandAttr(id)
		switch req.Op {
		case "batch-read":
			x.Revision = 7
			publishRevisionReply(w, x, bytes.Repeat([]byte("7"), 1024), true)
		case "readdir":
			close(entered)
			<-release
			x.Revision = 0
			_ = json.NewEncoder(w).Encode(client.V2MetaReadDirResponse{Entries: []client.V2MetaDirEntry{{Name: id, NodeID: id, Kind: x.Kind, Attr: &x}}})
		default:
			return false
		}
		return true
	})
	done := make(chan error, 1)
	go func() { _, err := r.ReadDirPage(ctx, root, "", 128); done <- err }()
	awaitDemand(t, entered)
	if _, err := r.BatchRead(ctx, []uint64{a.Ino}); err != nil {
		t.Fatal(err)
	}
	resume()
	if err := awaitDemand(t, done); err != nil && !errors.Is(err, inofs.ErrAgain) {
		t.Fatal(err)
	}
	readDemandResult(ctx, f, 1024).conflict(t)
	_, target, branch, _ := r.mappingSnapshot(a.Ino)
	if _, e, ok := target.branch.(*cache.FS).Inner.(*remote.FS).PublishedSnapshot(branch); !ok || e.Revision != 7 {
		t.Error("lost known revision", e)
	}
}

func TestDemandExplicitRefreshNeedsMode(t *testing.T) {
	for _, replacement := range []string{"", `"mode":null,`} {
		t.Run(replacement, func(t *testing.T) {
			r, root, s := newDemandRouter(t, 1, func(c *Config) {
				owner := uint32(2002)
				c.DefaultUID, c.DefaultGID = &owner, &owner
			})
			ctx := inofs.WithCaller(t.Context(), 1001, 1001)
			id := demandID(1)
			s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
				a := demandAttr(id)
				a.Mode = 0600
				switch req.Op {
				case "lookup":
					_ = json.NewEncoder(w).Encode(client.V2MetaLookupResponse{Attr: a})
				case "batch-read":
					a.Revision = 7
					raw, _ := json.Marshal(client.V2MetaBatchReadResponse{Items: []client.V2MetaBatchItem{{NodeID: id, Attr: &a, Status: client.V2MetaBatchStatusOK, Revision: 7, InlineDataBase64: base64.StdEncoding.EncodeToString(demandData(id))}}})
					_, _ = w.Write([]byte(strings.Replace(string(raw), `"mode":384,`, replacement, 1)))
				default:
					return false
				}
				return true
			})
			a, err := r.Lookup(ctx, root, id)
			if err != nil {
				t.Fatal(err)
			}
			for i := range 2 {
				if i == 1 {
					got, err := r.BatchRead(ctx, []uint64{a.Ino})
					if !errors.Is(err, syscall.EIO) || len(got) != 0 {
						t.Errorf("malformed attr accepted %v", err)
					}
				}
				f, err := r.Open(ctx, a.Ino, 0)
				if f != nil {
					_ = f.Release(ctx)
				}
				if !errors.Is(err, inofs.ErrAccess) {
					t.Errorf("permission changed at %d: %v", i, err)
				}
			}
		})
	}
}

func TestDemandShortPlanDoesNotPoisonNextRead(t *testing.T) {
	r, root, s := newDemandRouter(t, 1, nil)
	id := demandID(1)
	a, err := r.Lookup(t.Context(), root, id)
	if err != nil {
		t.Fatal(err)
	}
	f, err := r.Open(t.Context(), a.Ino, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Release(t.Context()) }()
	s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
		if req.Op != "read-plan" || len(s.calls("read-plan")) > 1 {
			return false
		}
		_ = json.NewEncoder(w).Encode(client.V2MetaReadPlanResponse{Attr: demandAttr(id), InlineDataBase64: base64.StdEncoding.EncodeToString(demandData(id)[:1023])})
		return true
	})
	readDemandResult(t.Context(), f, 1024).conflict(t)
	readDemandResult(t.Context(), f, 1024).check(t, demandData(id))
	if len(s.calls("read-plan")) != 2 {
		t.Error("did not discard short plan")
	}
}

func TestDemandExplicitLengthProof(t *testing.T) {
	for _, rev := range []int64{2, 7} {
		fields := []string{"missing", "null", "wrong", "empty", "no-attr"}
		if rev == 2 {
			fields = append(fields, "same-rev-empty", "same-rev-empty-no-attr")
		}
		for _, field := range fields {
			t.Run(fmt.Sprintf("%d/%s", rev, field), func(t *testing.T) {
				r, root, s := newDemandRouter(t, 1, nil)
				ctx := t.Context()
				id := demandID(1)
				if field == "empty" {
					s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
						if req.Op != "lookup" {
							return false
						}
						a := demandAttr(id)
						a.Size = 0
						_ = json.NewEncoder(w).Encode(client.V2MetaLookupResponse{Attr: a})
						return true
					})
				}
				a, err := r.Lookup(ctx, root, id)
				if err != nil {
					t.Fatal(err)
				}
				unfixed := openDemand(t, r, a.Ino)
				if field != "empty" {
					checkDemandRead(t, unfixed, id)
				}
				s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
					if req.Op != "batch-read" {
						return false
					}
					item := demandItem(id)
					item.Revision, item.Attr.Revision = rev, rev
					if field == "empty" || strings.HasPrefix(field, "same-rev-empty") {
						item.Attr.Size = 0
						item.InlineDataBase64 = ""
					}
					if field == "no-attr" || field == "same-rev-empty-no-attr" {
						item.Attr = nil
					}
					raw, err := json.Marshal(client.V2MetaBatchReadResponse{Items: []client.V2MetaBatchItem{item}})
					if err != nil {
						t.Error(err)
					}
					if replacement, ok := map[string]string{"missing": "", "null": `"size":null,`, "wrong": `"size":0,`}[field]; ok {
						raw = bytes.Replace(raw, []byte(`"size":1024,`), []byte(replacement), 1)
					}
					_, _ = w.Write(raw)
					return true
				})
				got, err := r.BatchRead(ctx, []uint64{a.Ino})
				if field == "empty" || field == "no-attr" {
					if _, ok := got[a.Ino]; err != nil || !ok {
						t.Fatalf("valid result rejected %v", err)
					}
					if field == "empty" && len(got[a.Ino]) != 0 || field == "no-attr" && !bytes.Equal(got[a.Ino], demandData(id)) {
						t.Fatal("bad explicit result")
					}
					return
				}
				if !errors.Is(err, syscall.EIO) || len(got) != 0 {
					t.Errorf("invalid explicit result accepted err=%v", err)
				}
				_, target, branch, _ := r.mappingSnapshot(a.Ino)
				node, live, ok := target.branch.(*cache.FS).Inner.(*remote.FS).PublishedSnapshot(branch)
				if !ok || node != id || live.Revision != 2 || live.Size != 1024 {
					t.Errorf("changed snapshot %+v", live)
				}
				readDemandResult(ctx, unfixed, 1024).check(t, demandData(id))
				checkDemandRead(t, openDemand(t, r, a.Ino), id)
				if s.batchCount() != 1 || len(s.calls("read-plan")) != 1 {
					t.Fatal("invalid response displaced valid data")
				}
			})
		}
	}
}

func TestDemandExplicitUnrequestedKnownNode(t *testing.T) {
	r, root, s := newDemandRouter(t, 2, func(c *Config) {
		owner := uint32(2002)
		c.DefaultUID, c.DefaultGID = &owner, &owner
		c.Cache.DisableLookupDirPrefetch = true
	})
	ctx := inofs.WithCaller(t.Context(), 1001, 1001)
	s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
		switch req.Op {
		case "lookup":
			if req.Name != demandID(2) {
				return false
			}
			a := demandAttr(req.Name)
			a.Mode = 0600
			_ = json.NewEncoder(w).Encode(client.V2MetaLookupResponse{Attr: a})
		case "batch-read":
			if len(req.NodeIDs) != 1 || req.NodeIDs[0] != demandID(1) {
				t.Error("unexpected request", req.NodeIDs)
			}
			a, b := demandItem(demandID(1)), demandItem(demandID(2))
			a.Revision, a.Attr.Revision = 7, 7
			b.Attr.Mode = 0644
			_ = json.NewEncoder(w).Encode(client.V2MetaBatchReadResponse{Items: []client.V2MetaBatchItem{a, b}})
		default:
			return false
		}
		return true
	})
	a, err := r.Lookup(ctx, root, demandID(1))
	if err != nil {
		t.Fatal(err)
	}
	b, err := r.Lookup(ctx, root, demandID(2))
	if err != nil {
		t.Fatal(err)
	}
	checkDenied := func() {
		t.Helper()
		f, err := r.Open(ctx, b.Ino, 0)
		if f != nil {
			_ = f.Release(ctx)
		}
		if !errors.Is(err, inofs.ErrAccess) {
			t.Errorf("unexpected Open B: %v", err)
		}
	}
	checkDenied()
	got, err := r.BatchRead(ctx, []uint64{a.Ino})
	if err != nil || len(got) != 1 || !bytes.Equal(got[a.Ino], demandData(demandID(1))) {
		t.Fatal("requested A lost", err)
	}
	if current, err := r.GetAttr(ctx, a.Ino); err != nil || current.Revision != 7 {
		t.Fatal("A did not refresh", err)
	}
	checkDenied()
	_, target, branch, _ := r.mappingSnapshot(b.Ino)
	_, live, ok := target.branch.(*cache.FS).Inner.(*remote.FS).PublishedSnapshot(branch)
	if !ok || live.Mode != 0600 || live.Revision != 2 {
		t.Errorf("extra B changed node: mode=%o rev=%d", live.Mode, live.Revision)
	}
}

func TestDemandNewerFirstPlan(t *testing.T) {
	for _, size := range []int{1024, 1350, 641, 0} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			r, root, s := newDemandRouter(t, 1, nil)
			ino := demandEntries(t, r, root, 1)[0].Ino
			a := demandAttr(demandID(1))
			a.Revision, a.Size = 7, int64(size)
			data := bytes.Repeat([]byte("N"), size)
			s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
				switch req.Op {
				case "batch-read":
					publishRevisionReply(w, a, data, true)
				case "read-plan":
					_ = json.NewEncoder(w).Encode(client.V2MetaReadPlanResponse{Attr: a, InlineDataBase64: base64.StdEncoding.EncodeToString(data)})
				default:
					return false
				}
				return true
			})
			f := openDemand(t, r, ino)
			readDemandResult(t.Context(), f, 1536).check(t, data)
			if got, err := r.GetAttr(t.Context(), ino); err != nil || got.Revision != 7 || got.Size != a.Size {
				t.Fatal("metadata did not advance", got, err)
			}
			readDemandResult(t.Context(), openDemand(t, r, ino), 1536).check(t, data)
			if plans := len(s.calls("read-plan")); s.batchCount() != 1 || plans < 1 || plans > 2 {
				t.Fatalf("batches=%d plans=%d", s.batchCount(), plans)
			}
		})
	}
}

func TestDemandNewerFirstPlanBounded(t *testing.T) {
	r, root, s := newDemandRouter(t, 1, nil)
	id := demandID(1)
	a, err := r.Lookup(t.Context(), root, id)
	if err != nil {
		t.Fatal(err)
	}
	f := openDemand(t, r, a.Ino)
	s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
		if req.Op != "read-plan" {
			return false
		}
		fresh := demandAttr(id)
		fresh.Revision += int64(len(s.calls("read-plan")))
		_ = json.NewEncoder(w).Encode(client.V2MetaReadPlanResponse{Attr: fresh, InlineDataBase64: base64.StdEncoding.EncodeToString(demandData(id))})
		return true
	})
	readDemandResult(t.Context(), f, 1024).conflict(t)
	if n := len(s.calls("read-plan")); n != 2 {
		t.Fatalf("expected a single retry, got %d plans", n)
	}
}
