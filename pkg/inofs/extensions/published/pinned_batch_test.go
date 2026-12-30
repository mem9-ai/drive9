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
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
	"github.com/mem9-ai/drive9/pkg/inofs"
	"github.com/mem9-ai/drive9/pkg/inofs/extensions/cache"
)

func demandPinnedPressure(t *testing.T, b *membudget.Budget, n int64) {
	t.Helper()
	prior := b.Used()
	take := int64(demandBudgetLimit) - prior + 1
	err := b.Acquire(membudget.ClassWriteBuffer, take)
	if err == nil {
		b.Release(membudget.ClassWriteBuffer, take)
	}
	if !errors.Is(err, membudget.ErrExceeded) || b.Used() != prior || b.UsedBy(membudget.ClassReadCache) != n {
		t.Errorf("prematurely reclaimed pinned data: %d want %d, err=%v", b.UsedBy(membudget.ClassReadCache), n, err)
	}
}

func TestDemandPinnedAcrossRefresh(t *testing.T) {
	for _, size := range []int{1024, 700, 1300} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			budget := membudget.New(demandBudgetLimit, membudget.ModeEnforce, nil)
			r, root, s := newDemandRouter(t, 1, func(c *Config) { c.Budget = budget })
			a := demandEntries(t, r, root, 1)[0]
			old := openDemand(t, r, a.Ino)
			twin := openDemand(t, r, a.Ino)
			if s.batchCount() != 1 || budget.UsedBy(membudget.ClassReadCache) != 1024 {
				t.Fatal("FD did not share block")
			}
			next := bytes.Repeat([]byte("N"), size)
			fresh := demandAttr(a.Name)
			fresh.Revision, fresh.Size = 7, int64(size)
			s.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
				switch req.Op {
				case "batch-read":
					publishRevisionReply(w, fresh, next, true)
				case "read-plan":
					_ = json.NewEncoder(w).Encode(client.V2MetaReadPlanResponse{Attr: fresh, InlineDataBase64: base64.StdEncoding.EncodeToString(next)})
				default:
					return false
				}
				return true
			})
			ctx := t.Context()
			if data, err := r.BatchRead(ctx, []uint64{a.Ino}); err != nil || !bytes.Equal(data[a.Ino], next) {
				t.Fatal("revision refresh", err)
			}
			if budget.UsedBy(membudget.ClassReadCache) != 1024 {
				t.Error("rev2 debited too early")
			}
			newFD := openDemand(t, r, a.Ino)
			readDemandResult(ctx, newFD, 1600).check(t, next)
			checkDemandRead(t, old, a.Name)
			if err := old.Release(ctx); err != nil {
				t.Fatal(err)
			}
			checkDemandRead(t, twin, a.Name)
			if s.batchCount() != 2 || len(s.calls("read-plan")) != 1 || len(s.calls("getattr")) != 1 || budget.UsedBy(membudget.ClassReadCache) != int64(1024+size) {
				t.Fatal("old bytes or new charge were lost")
			}
			if err := twin.Release(ctx); err != nil || budget.UsedBy(membudget.ClassReadCache) != int64(size) {
				t.Fatal("twin release", err, budget.Used())
			}
			if err := newFD.Release(ctx); err != nil {
				t.Fatal(err)
			}
			if err := r.Stop(ctx); err != nil || budget.Used() != 0 {
				t.Fatal("stop", err, budget.Used())
			}
		})
	}
}

func TestDemandPinnedAcrossTargets(t *testing.T) {
	budget := membudget.New(demandBudgetLimit, membudget.ModeEnforce, nil)
	events := inofs.NewEventHub()
	r, root, s := newDemandRouter(t, 2, func(c *Config) { c.Budget = budget; c.Cache.PrefetchMaxFiles = 1; c.MainEvents = events })
	ctx := t.Context()
	a1 := r.ActiveTarget()
	entry, err := r.Lookup(ctx, root, demandID(2))
	if err != nil {
		t.Fatal(err)
	}
	unpinned := openDemand(t, r, entry.Ino)
	entries := demandEntries(t, r, root, 2)
	first := openDemand(t, r, entries[0].Ino)
	for _, kernel := range []bool{false, true} {
		events.Publish(inofs.CacheEvent{Kind: inofs.EventResetAll, KernelInvalidate: kernel})
		readDemandFile(t, r, s, entries[0].Ino, 1, 1)
		if r.ActiveTarget() != a1 {
			t.Fatal("Main reset replaced Published target")
		}
	}
	demandPinnedPressure(t, budget, 1024)
	// All three clients use the same inode, revision and length, but distinct bytes.
	replace := func(id, key string, byteValue byte) (*Target, inofs.File, *demandServer) {
		t.Helper()
		r.Unbind()
		peer := &demandServer{t: t, driveID: id, files: 1}
		peer.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
			if req.Op != "batch-read" {
				return false
			}
			a := demandAttr(demandID(1))
			publishRevisionReply(w, a, bytes.Repeat([]byte{byteValue}, 1024), true)
			return true
		})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if req.Header.Get("Authorization") != "Bearer "+key {
				t.Error("credential crossed targets")
			}
			peer.ServeHTTP(w, req)
		}))
		t.Cleanup(srv.Close)
		target, err := r.NewTarget(TargetSpec{FSID: id, Client: client.New(srv.URL, key)})
		if err != nil {
			t.Fatal(err)
		}
		if err := r.ActivateBinding(target, "/deps"); err != nil {
			t.Fatal(err)
		}
		root, err := r.Lookup(ctx, 1, "deps")
		if err != nil {
			t.Fatal(err)
		}
		e := demandEntries(t, r, root.Ino, 1)[0]
		f := openDemand(t, r, e.Ino)
		if peer.batchCount() != 1 || e.Ino == entries[0].Ino {
			t.Fatal("reused across generations")
		}
		return target, f, peer
	}
	b, second, sb := replace("drive_b", "test-b", 'B')
	a2, third, sa := replace("drive_a", "test-new-a", 'C')
	if a1.Generation() == a2.Generation() || b.Generation() == a2.Generation() {
		t.Fatal("missing new generation")
	}
	demandPinnedPressure(t, budget, 3072)
	checkDemandRead(t, first, demandID(1))
	readDemandResult(ctx, second, 1100).check(t, bytes.Repeat([]byte("B"), 1024))
	readDemandResult(ctx, third, 1100).check(t, bytes.Repeat([]byte("C"), 1024))
	if len(s.calls("read-plan"))+len(sb.calls("read-plan"))+len(sa.calls("read-plan")) != 0 || s.batchCount()+sb.batchCount()+sa.batchCount() != 3 {
		t.Fatal("refetched pinned data")
	}
	checkDemandRead(t, unpinned, demandID(2))
	if p := s.calls("read-plan"); len(p) != 1 || p[0].NodeID != demandID(2) || len(sa.calls("read-plan"))+len(sb.calls("read-plan")) != 0 {
		t.Fatal("unfixed FD did not read old target")
	}
	if err := first.Release(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-a1.stopped:
		t.Fatal("old target still referenced")
	default:
	}
	if err := unpinned.Release(ctx); err != nil {
		t.Fatal(err)
	}
	awaitDemand(t, a1.stopped)
	if budget.UsedBy(membudget.ClassReadCache) != 2048 {
		t.Fatal("other target's bytes released")
	}
	if err := second.Release(ctx); err != nil {
		t.Fatal(err)
	}
	awaitDemand(t, b.stopped)
	if budget.UsedBy(membudget.ClassReadCache) != 1024 {
		t.Fatal("second release affected new target")
	}
	if err := third.Release(ctx); err != nil {
		t.Fatal(err)
	}
	if err := r.Stop(context.Background()); err != nil || budget.Used() != 0 {
		t.Fatal(err, budget.Used())
	}
}

func TestDemandPinnedSkipsNewBatch(t *testing.T) {
	budget := membudget.New(demandBudgetLimit, membudget.ModeEnforce, nil)
	r, root, s := newDemandRouter(t, 1, func(c *Config) { c.Budget = budget })
	ino := demandEntries(t, r, root, 1)[0].Ino
	f := openDemand(t, r, ino)
	demandPinnedPressure(t, budget, 1024)
	entered, unblock := holdDemandRequest(t, s, "batch-read")
	defer unblock()
	next := openDemandAsync(t.Context(), r, ino)
	awaitDemand(t, entered)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	readDemandResult(interruptOnWait{ctx, sync.OnceFunc(cancel)}, f, 262145).check(t, demandData(demandID(1)))
	if len(s.calls("read-plan")) != 0 {
		t.Fatal("old FD waited or issued a plan")
	}
	unblock()
	result := awaitDemand(t, next)
	if result.err != nil {
		t.Fatal(result.err)
	}
	if err := result.f.Release(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestDemandPinnedLateBatchAcrossCredentials(t *testing.T) {
	budget := membudget.New(demandBudgetLimit, membudget.ModeEnforce, nil)
	events := inofs.NewEventHub()
	r, root, s := newDemandRouter(t, 1, func(c *Config) { c.Budget = budget; c.MainEvents = events })
	old := r.ActiveTarget()
	entries := demandEntries(t, r, root, 1)
	entered, unblock := holdDemandRequest(t, s, "batch-read")
	defer unblock()
	ctx := t.Context()
	first := openDemandAsync(ctx, r, entries[0].Ino)
	awaitDemand(t, entered)
	events.Publish(inofs.CacheEvent{Kind: inofs.EventResetAll, KernelInvalidate: true})
	r.Unbind()
	peer := &demandServer{t: t, driveID: "drive_a", files: 1}
	nextBytes := bytes.Repeat([]byte("n"), 1024)
	peer.onRequest(func(w http.ResponseWriter, req demandRequest) bool {
		if req.Op != "batch-read" {
			return false
		}
		publishRevisionReply(w, demandAttr(demandID(1)), nextBytes, true)
		return true
	})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Header.Get("Authorization") != "Bearer second" {
			t.Error("wrong credentials")
		}
		peer.ServeHTTP(w, req)
	}))
	t.Cleanup(srv.Close)
	next, err := r.NewTarget(TargetSpec{FSID: "drive_a", Client: client.New(srv.URL, "second")})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.ActivateBinding(next, "/deps"); err != nil {
		t.Fatal(err)
	}
	root2, err := r.Lookup(ctx, 1, "deps")
	if err != nil {
		t.Fatal(err)
	}
	newEntry := demandEntries(t, r, root2.Ino, 1)[0]
	current := openDemand(t, r, newEntry.Ino)
	unblock()
	previous := awaitDemand(t, first)
	if previous.err != nil {
		t.Fatal(previous.err)
	}
	events.Publish(inofs.CacheEvent{Kind: inofs.EventResetAll})
	checkDemandRead(t, previous.f, demandID(1))
	readDemandResult(ctx, current, 1024).check(t, nextBytes)
	readDemandResult(ctx, openDemand(t, r, newEntry.Ino), 1024).check(t, nextBytes)
	if s.batchCount() != 1 || peer.batchCount() != 1 || len(s.calls("read-plan"))+len(peer.calls("read-plan")) != 0 || budget.UsedBy(membudget.ClassReadCache) != 2048 {
		t.Error("old task crossed credential boundary")
	}
	if err := previous.f.Release(ctx); err != nil {
		t.Fatal(err)
	}
	awaitDemand(t, old.stopped)
	if budget.UsedBy(membudget.ClassReadCache) != 1024 {
		t.Error("new generation lost its budget")
	}
}

type ttlBranch struct {
	*fakeBranch
	file         inofs.Attr
	attrs, reads int
}

func (b *ttlBranch) GetAttr(ctx context.Context, ino uint64) (inofs.Attr, error) {
	if ino != b.file.Ino {
		return b.fakeBranch.GetAttr(ctx, ino)
	}
	b.attrs++
	return b.file, nil
}
func (b *ttlBranch) ReadAt(ctx context.Context, ino uint64, off int64, dst []byte) (int, error) {
	b.reads++
	return b.fakeBranch.ReadAt(ctx, ino, off, dst)
}
func (b *ttlBranch) ReadDir(context.Context, uint64) ([]inofs.DirEntry, error) {
	return []inofs.DirEntry{{Name: "f", Ino: b.file.Ino, Kind: b.file.Kind, Attr: &b.file}}, nil
}

func TestDemandPinnedOpenPermissionTTL(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := &ttlBranch{fakeBranch: newFakeBranch()}
		a := seedFile(t, b.mem, 1, "f", "abcd")
		b.file = inofs.Attr{Ino: a.Ino, Kind: inofs.KindRegular, Size: 4, Revision: 2, StorageType: "db9", ContentLayout: "single", HasOwner: true, UID: 1001, GID: 1001, Mode: 0600}
		var batches int
		active := false
		c := cache.New(b, cache.Config{
			Exclusive: true, AttrTTL: time.Second, DataTTL: 4 * time.Second, PrefetchOnReadDir: &active,
			DemandSlots: make(chan struct{}, 1),
			PublishedSnapshot: func(ino uint64) (string, inofs.Attr, bool) {
				id, ok := b.ResolveNodeID(ino)
				return id, b.file, ok && ino == a.Ino
			},
			PublishedBatchRead: func(_ context.Context, files []inofs.PublishedRead, demand bool, emit func([]inofs.PublishedResult)) error {
				batches++
				if !demand || len(files) != 1 || files[0].Ino != a.Ino {
					t.Error("wrong batch", files)
				}
				emit([]inofs.PublishedResult{{PublishedRead: files[0], Data: []byte("abcd")}})
				return nil
			},
		})
		r := newTestRouter(t, newFakeMain(), func(cfg *Config) { cfg.newBranch = func(TargetSpec) (inofs.Filesystem, error) { return c, nil } })
		root := activateDemandTarget(t, r)
		if _, err := c.ReadDir(t.Context(), 1); err != nil {
			t.Fatal(err)
		}
		entry, err := r.Lookup(t.Context(), root, "f")
		if err != nil {
			t.Fatal(err)
		}
		owner, other := inofs.WithCaller(t.Context(), 1001, 1001), inofs.WithCaller(t.Context(), 1002, 1002)
		check := func(stage string, attr, posts int) {
			t.Helper()
			if b.attrs != attr || batches != posts || b.reads != 0 {
				t.Fatalf("%s got getattr/batch/read=%d/%d/%d want=%d/%d/0", stage, b.attrs, batches, b.reads, attr, posts)
			}
		}
		old, err := r.Open(owner, entry.Ino, 0)
		if err != nil {
			t.Fatal(err)
		}
		check("old Open", 0, 1)
		time.Sleep(1100 * time.Millisecond)
		if denied, err := r.Open(other, entry.Ino, 0); denied != nil || !errors.Is(err, inofs.ErrAccess) {
			t.Fatal("stale permission", err)
		}
		check("denied Open", 1, 1)
		for i := 1; i <= 2; i++ {
			if i == 2 {
				time.Sleep(3200 * time.Millisecond)
			}
			fresh, err := r.Open(owner, entry.Ino, 0)
			if err != nil {
				t.Fatal(err)
			}
			check("owner Open", i, i)
			readDemandResult(owner, fresh, 5).check(t, []byte("abcd"))
			check("first Read", i, i)
			if err := fresh.Release(owner); err != nil {
				t.Fatal(err)
			}
			check("Release", i, i)
		}
		readDemandResult(owner, old, 5).check(t, []byte("abcd"))
		check("old first Read", 2, 2)
		if err := old.Release(owner); err != nil {
			t.Fatal(err)
		}
		check("old Release", 2, 2)
	})
}
