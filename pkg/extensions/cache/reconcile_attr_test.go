package cache

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"syscall"
	"testing"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/internal/testbackend"
	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/extensions/core"
	"github.com/mem9-ai/drive9/pkg/fs"
)

// TestGetAttrReconcilesOpenHandleAfterMissedForeignAppend proves that
// preserving the inode's revision-paired size on read-only FUSE opens keeps
// whole-file caching active while a post-open GetAttr (refreshing the inode
// after a missed foreign append) reconciles the open handle and sweeps stale
// tiers so Read never serves a truncated prefix as EOF.
func TestGetAttrReconcilesOpenHandleAfterMissedForeignAppend(t *testing.T) {
	b := testbackend.NewBackend()
	b.Seed("/f", []byte("OLD"))
	ts := httptest.NewServer(b)
	defer ts.Close()

	cl := client.New(ts.URL, "")
	c, err := New(Options{MaxSize: 1 << 20, MaxFileSize: 1 << 20, PrefetchClient: cl})
	if err != nil {
		t.Fatal(err)
	}
	terminal, err := core.New(cl, core.Options{})
	if err != nil {
		t.Fatal(err)
	}
	ch, err := fs.NewChain(c, terminal)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	// Seed whole-file cache at Rev=1 (e.g. from batch-read-small prefetch).
	c.mem.PutOwned("/f", []byte("OLD"), 1)

	openRes, err := ch.Dispatch(ctx, &fs.Op{
		Kind:     fs.OpCreate,
		Path:     "/f",
		Flags:    uint32(syscall.O_RDONLY),
		Kernel:   &gofuse.OpenIn{},
		OpenAttr: &fs.Attr{Kind: fs.KindFile, Mode: 0o644, Size: 3, Rev: 1},
	})
	if err != nil || openRes.Handle == nil {
		t.Fatalf("open: res=%+v err=%v", openRes, err)
	}
	defer func() { _ = openRes.Handle.Release(ctx) }()

	// Initial read hits c.mem with zero GETs.
	buf := make([]byte, 8)
	n, err := openRes.Handle.Read(ctx, 0, buf)
	if err != nil {
		t.Fatalf("warm read: %v", err)
	}
	if got := string(buf[:n]); got != "OLD" {
		t.Fatalf("warm read = %q, want OLD", got)
	}
	if gets := b.Requests()["GET /v1/fs/f"]; gets != 0 {
		t.Fatalf("warm read GETs = %d, want 0 (must hit read cache)", gets)
	}

	// Foreign client appends without delivering an SSE event (Rev 1 -> 2).
	if err := cl.WriteCtx(ctx, "/f", []byte("OLDXYZ")); err != nil {
		t.Fatalf("foreign append: %v", err)
	}

	// GetAttr refreshes the inode to Rev=2, Size=6 and must reconcile the
	// already-open cachingHandle and sweep the stale Rev=1 image.
	gaRes, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpGetAttr, Path: "/f"})
	if err != nil {
		t.Fatalf("getattr: %v", err)
	}
	if gaRes.Attr == nil || gaRes.Attr.Size != 6 || gaRes.Attr.Rev <= 1 {
		t.Fatalf("getattr = %+v, want size 6 rev > 1", gaRes.Attr)
	}

	buf = make([]byte, 8)
	n, err = openRes.Handle.Read(ctx, 0, buf)
	if err != nil {
		t.Fatalf("post-getattr read: %v", err)
	}
	if got := string(buf[:n]); got != "OLDXYZ" {
		t.Fatalf("post-getattr read = %q, want OLDXYZ (must not serve truncated prefix)", got)
	}
}

// TestLookupDoesNotRewindOpenHandleRevision ensures a stale listing-backed
// OpLookup carrying an older revision never rewinds a live handle that already
// holds a newer revision for the same object.
func TestLookupDoesNotRewindOpenHandleRevision(t *testing.T) {
	c, err := New(Options{MaxSize: 1 << 20, MaxFileSize: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	gh := &gatedHandle{gate: make(chan struct{}), release: make(chan struct{}), data: []byte("FRESH")}
	close(gh.release)
	h := &cachingHandle{cache: c, inner: gh, path: "/f", rev: 5, size: 5, objectID: "obj-1"}
	c.open.Store(h, struct{}{})
	defer c.open.Delete(h)
	c.mem.PutOwned("/f", []byte("FRESH"), 5)

	_, err = c.Do(context.Background(), &fs.Op{Kind: fs.OpLookup, Path: "/f"}, func(context.Context, *fs.Op) (fs.Result, error) {
		return fs.Result{Attr: &fs.Attr{Kind: fs.KindFile, Size: 3, Rev: 4, ResourceID: "obj-1"}}, nil
	})
	if err != nil {
		t.Fatalf("lookup: %v", err)
	}
	h.mu.Lock()
	gotRev, gotSize := h.rev, h.size
	h.mu.Unlock()
	if gotRev != 5 || gotSize != 5 {
		t.Fatalf("handle after stale lookup = (rev=%d size=%d), want (5, 5)", gotRev, gotSize)
	}
	if _, ok := c.mem.Get("/f", 5); !ok {
		t.Fatal("stale lookup swept newer cached revision")
	}
}

// TestDelayedGetAttrAfterEventLandedDoesNotRewindReader verifies that an
// in-flight OpGetAttr which observed pre-commit (Rev=4, Size=3) and completes
// AFTER a local append lands (EventLanded + SeedCommit advancing open handles
// to Rev=5, Size=6) does not rewind the reader or sweep the freshly seeded bytes.
func TestDelayedGetAttrAfterEventLandedDoesNotRewindReader(t *testing.T) {
	bus := fs.NewEventBus()
	c, err := New(Options{Events: bus, MaxSize: 1 << 20, MaxFileSize: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	gh := &gatedHandle{gate: make(chan struct{}), release: make(chan struct{}), data: []byte("OLDXYZ")}
	close(gh.release)
	h := &cachingHandle{cache: c, inner: gh, path: "/f", rev: 4, size: 3, objectID: "obj-1"}
	c.open.Store(h, struct{}{})
	defer c.open.Delete(h)
	c.mem.PutOwned("/f", []byte("OLD"), 4)

	// Start OpGetAttr BEFORE the local commit lands, then land (Rev=5, Size=6)
	// while the remote GetAttr is still in flight.
	_, err = c.Do(context.Background(), &fs.Op{Kind: fs.OpGetAttr, Path: "/f"}, func(context.Context, *fs.Op) (fs.Result, error) {
		c.SeedCommit("/f", []byte("OLDXYZ"), 5)
		bus.Emit(fs.Event{Kind: fs.EventLanded, Path: "/f", Rev: 5, Size: 6, HasSize: true})
		return fs.Result{Attr: &fs.Attr{Kind: fs.KindFile, Size: 3, Rev: 4, ResourceID: "obj-1"}}, nil
	})
	if err != nil {
		t.Fatalf("delayed getattr: %v", err)
	}

	h.mu.Lock()
	gotRev, gotSize := h.rev, h.size
	h.mu.Unlock()
	if gotRev != 5 || gotSize != 6 {
		t.Fatalf("handle after delayed GetAttr = (rev=%d size=%d), want (5, 6)", gotRev, gotSize)
	}
	gotBytes, ok := c.mem.Get("/f", 5)
	if !ok || string(gotBytes) != "OLDXYZ" {
		t.Fatalf("seeded Rev=5 bytes after delayed GetAttr = (%v, %q), want (true, OLDXYZ)", ok, string(gotBytes))
	}
}

// TestUnrelatedLandingDoesNotDiscardFreshGetAttrReconciliation verifies that a
// local commit/landing on an unrelated path /b while GetAttr(/a) is in flight
// does not suppress reconciliation of /a's fresh foreign attributes.
func TestUnrelatedLandingDoesNotDiscardFreshGetAttrReconciliation(t *testing.T) {
	bus := fs.NewEventBus()
	c, err := New(Options{Events: bus, MaxSize: 1 << 20, MaxFileSize: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	gh := &gatedHandle{gate: make(chan struct{}), release: make(chan struct{}), data: []byte("OLDXYZ")}
	close(gh.release)
	h := &cachingHandle{cache: c, inner: gh, path: "/a", rev: 4, size: 3, objectID: "obj-a"}
	c.open.Store(h, struct{}{})
	defer c.open.Delete(h)
	c.mem.PutOwned("/a", []byte("OLD"), 4)

	_, err = c.Do(context.Background(), &fs.Op{Kind: fs.OpGetAttr, Path: "/a"}, func(context.Context, *fs.Op) (fs.Result, error) {
		// Unrelated path /b commits locally while /a's GetAttr is in flight.
		c.SeedCommit("/b", []byte("other"), 2)
		bus.Emit(fs.Event{Kind: fs.EventLanded, Path: "/b", Rev: 2, Size: 5, HasSize: true})
		return fs.Result{Attr: &fs.Attr{Kind: fs.KindFile, Size: 6, Rev: 5, ResourceID: "obj-a"}}, nil
	})
	if err != nil {
		t.Fatalf("getattr /a: %v", err)
	}

	h.mu.Lock()
	gotRev, gotSize := h.rev, h.size
	h.mu.Unlock()
	if gotRev != 5 || gotSize != 6 {
		t.Errorf("handle /a after unrelated /b landing = (rev=%d size=%d), want (5, 6)", gotRev, gotSize)
	}
	if _, ok := c.mem.Get("/a", 4); ok {
		t.Errorf("stale Rev=4 image for /a was not swept after foreign GetAttr")
	}
}

// TestActiveReconcileBoundedMemoryAfterChurn verifies that reconciliation
// tracking retains zero per-path metadata once requests complete, even after
// thousands of distinct create/seed/invalidate/delete paths.
func TestActiveReconcileBoundedMemoryAfterChurn(t *testing.T) {
	bus := fs.NewEventBus()
	c, err := New(Options{Events: bus, MaxSize: 1024, MaxFileSize: 1024})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 2000 {
		p := fmt.Sprintf("/churn/file-%d.txt", i)
		c.SeedCommit(p, []byte("x"), 1)
		bus.Emit(fs.Event{Kind: fs.EventWrite, Path: p})
		bus.Emit(fs.Event{Kind: fs.EventLanded, Path: p, Rev: 2, Size: 1, HasSize: true})
		c.Invalidate(p)
		bus.Emit(fs.Event{Kind: fs.EventDelete, Path: p})
		if i%100 == 0 {
			_, _ = c.Do(context.Background(), &fs.Op{Kind: fs.OpGetAttr, Path: p}, func(context.Context, *fs.Op) (fs.Result, error) {
				return fs.Result{Attr: &fs.Attr{Kind: fs.KindFile, Size: 1, Rev: 2}}, nil
			})
		}
	}
	c.resetMu.RLock()
	active := len(c.activeReconcile)
	c.resetMu.RUnlock()
	if active != 0 {
		t.Errorf("retained activeReconcile entries after churn = %d, want 0", active)
	}
}

// TestDelayedGetAttrWithoutResourceIDAfterReadTimeRevalidationDoesNotRewind
// verifies that when read-time revalidateRevision advances an invalidated
// handle to (rev=5, size=6) while a delayed GetAttr observing (rev=4, size=3)
// without ResourceID is in flight, the delayed GetAttr does not rewind the
// handle back to (rev=4, size=3).
func TestDelayedGetAttrWithoutResourceIDAfterReadTimeRevalidationDoesNotRewind(t *testing.T) {
	b := testbackend.NewBackend()
	b.Seed("/f", []byte("OLD"))
	ts := httptest.NewServer(b)
	defer ts.Close()

	bus := fs.NewEventBus()
	cl := client.New(ts.URL, "")
	c, err := New(Options{Events: bus, MaxSize: 1 << 20, MaxFileSize: 1 << 20, PrefetchClient: cl})
	if err != nil {
		t.Fatal(err)
	}
	terminal, err := core.New(cl, core.Options{})
	if err != nil {
		t.Fatal(err)
	}
	ch, err := fs.NewChain(c, terminal)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	openRes, err := ch.Dispatch(ctx, &fs.Op{
		Kind:     fs.OpCreate,
		Path:     "/f",
		Flags:    uint32(syscall.O_RDONLY),
		Kernel:   &gofuse.OpenIn{},
		OpenAttr: &fs.Attr{Kind: fs.KindFile, Mode: 0o644, Size: 3, Rev: 1},
	})
	if err != nil || openRes.Handle == nil {
		t.Fatalf("open: res=%+v err=%v", openRes, err)
	}
	defer func() { _ = openRes.Handle.Release(ctx) }()

	// Simulate SSE invalidation and remote advance from Rev=1 to Rev=2, Size=6.
	bus.Emit(fs.Event{Kind: fs.EventInvalidated, Path: "/f"})
	if err := cl.WriteCtx(ctx, "/f", []byte("OLDXYZ")); err != nil {
		t.Fatalf("remote write: %v", err)
	}
	wantRev := int64(2)
	if n, ok := b.Node("/f"); ok {
		wantRev = n.Rev
	}

	// Start OpGetAttr AFTER invalidation; while it is in flight, Read triggers
	// revalidateRevision to advance the handle to (wantRev, Size=6). Then the
	// delayed GetAttr returns pre-update (Rev=1, Size=3) with empty ResourceID.
	_, err = c.Do(ctx, &fs.Op{Kind: fs.OpGetAttr, Path: "/f"}, func(context.Context, *fs.Op) (fs.Result, error) {
		buf := make([]byte, 16)
		n, rerr := openRes.Handle.Read(ctx, 0, buf)
		if rerr != nil {
			t.Errorf("revalidating read failed: %v", rerr)
		} else if got := string(buf[:n]); got != "OLDXYZ" {
			t.Errorf("revalidating read = %q, want OLDXYZ", got)
		}
		return fs.Result{Attr: &fs.Attr{Kind: fs.KindFile, Size: 3, Rev: 1}}, nil
	})
	if err != nil {
		t.Fatalf("delayed getattr: %v", err)
	}

	h := openRes.Handle.(*cachingHandle)
	h.mu.Lock()
	gotRev, gotSize, gotReval := h.rev, h.size, h.revalidate
	h.mu.Unlock()
	if gotRev != wantRev || gotSize != 6 || gotReval {
		t.Errorf("handle after delayed GetAttr = (rev=%d size=%d reval=%v), want (%d, 6, false)", gotRev, gotSize, gotReval, wantRev)
	}
	buf := make([]byte, 16)
	n, err := openRes.Handle.Read(ctx, 0, buf)
	if err != nil {
		t.Fatalf("post-getattr read: %v", err)
	}
	if got := string(buf[:n]); got != "OLDXYZ" {
		t.Errorf("post-getattr read = %q, want OLDXYZ", got)
	}
}

// TestConcurrentGetAttrRev5ThenRev6DoesNotDropNewerObservation verifies that
// when two concurrent GetAttr calls start against a rev=4 handle and rev=5
// finishes first, the subsequent rev=6 observation is still adopted (not
// discarded by rev=5's reconciliation fence).
func TestConcurrentGetAttrRev5ThenRev6DoesNotDropNewerObservation(t *testing.T) {
	c, err := New(Options{MaxSize: 1 << 20, MaxFileSize: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	gh := &gatedHandle{gate: make(chan struct{}), release: make(chan struct{}), data: []byte("123456789")}
	close(gh.release)
	h := &cachingHandle{cache: c, inner: gh, path: "/f", rev: 4, size: 3}
	c.open.Store(h, struct{}{})
	defer c.open.Delete(h)
	c.mem.PutOwned("/f", []byte("123"), 4)

	bothInFlight := make(chan struct{})
	rev5Done := make(chan struct{})
	var entered sync.WaitGroup
	entered.Add(2)

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, gerr := c.Do(context.Background(), &fs.Op{Kind: fs.OpGetAttr, Path: "/f"}, func(context.Context, *fs.Op) (fs.Result, error) {
			entered.Done()
			<-bothInFlight
			return fs.Result{Attr: &fs.Attr{Kind: fs.KindFile, Size: 6, Rev: 5}}, nil
		})
		if gerr != nil {
			t.Errorf("getattr rev=5: %v", gerr)
		}
		// Simulate rev=5 image cached before rev=6 arrives.
		c.mem.PutOwned("/f", []byte("123456"), 5)
		close(rev5Done)
	}()
	go func() {
		defer wg.Done()
		_, gerr := c.Do(context.Background(), &fs.Op{Kind: fs.OpGetAttr, Path: "/f"}, func(context.Context, *fs.Op) (fs.Result, error) {
			entered.Done()
			<-rev5Done
			return fs.Result{Attr: &fs.Attr{Kind: fs.KindFile, Size: 9, Rev: 6}}, nil
		})
		if gerr != nil {
			t.Errorf("getattr rev=6: %v", gerr)
		}
	}()

	entered.Wait()
	close(bothInFlight)
	wg.Wait()

	h.mu.Lock()
	gotRev, gotSize, gotReval := h.rev, h.size, h.revalidate
	h.mu.Unlock()
	if gotRev != 6 || gotSize != 9 || gotReval {
		t.Errorf("handle after concurrent rev=5 then rev=6 = (rev=%d size=%d reval=%v), want (6, 9, false)", gotRev, gotSize, gotReval)
	}
	if _, ok := c.mem.Get("/f", 5); ok {
		t.Errorf("stale rev=5 cached bytes survived rev=6 reconciliation")
	}
}

// TestSeedCommitBumpsReadPublicationEpoch verifies that SeedCommit advances
// c.epoch so an earlier in-flight read cannot overwrite the committed seed
// via publishIfCurrent.
func TestSeedCommitBumpsReadPublicationEpoch(t *testing.T) {
	c, err := New(Options{MaxSize: 1 << 20, MaxFileSize: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	staleEpoch := c.epoch.Load()
	c.SeedCommit("/f", []byte("NEW-COMMITTED"), 5)
	c.publishIfCurrent(staleEpoch, func() {
		c.mem.PutOwned("/f", []byte("OLD-READ"), 4)
	})
	got, ok := c.mem.Get("/f", 5)
	if !ok || string(got) != "NEW-COMMITTED" {
		t.Errorf("c.mem.Get(/f, 5) after stale read publication = (%v, %q), want (true, NEW-COMMITTED)", ok, string(got))
	}
}

// TestReconcileObservedAttrPreservesPendingSeed verifies that attribute
// reconciliation sweeps only revision-keyed stable entries and leaves a
// revision-0 pending seed (SeedPending) intact in memory.
func TestReconcileObservedAttrPreservesPendingSeed(t *testing.T) {
	c, err := New(Options{MaxSize: 1 << 20, MaxFileSize: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	gh := &gatedHandle{gate: make(chan struct{}), release: make(chan struct{}), data: []byte("STAGED")}
	close(gh.release)
	h := &cachingHandle{cache: c, inner: gh, path: "/f", rev: 4, size: 3}
	c.open.Store(h, struct{}{})
	defer c.open.Delete(h)

	// Plant a revision-0 pending seed (e.g. staged 6-byte overwrite of a 3-byte file).
	c.SeedPending("/f", []byte("STAGED"))

	// Writeback overlays size=6 on top of remote rev=4; reconciliation runs.
	_, err = c.Do(context.Background(), &fs.Op{Kind: fs.OpGetAttr, Path: "/f"}, func(context.Context, *fs.Op) (fs.Result, error) {
		return fs.Result{Attr: &fs.Attr{Kind: fs.KindFile, Size: 6, Rev: 4}}, nil
	})
	if err != nil {
		t.Fatalf("getattr: %v", err)
	}
	got, ok := c.mem.GetPending("/f")
	if !ok || string(got) != "STAGED" {
		t.Errorf("pending seed after reconcileObservedAttr = (%v, %q), want (true, STAGED)", ok, string(got))
	}

	// Ordinary revision-0 remote read entries (Put(..., 0), not PutPendingOwned)
	// must NOT be treated as pending seeds and MUST be evicted by reconciliation.
	h2 := &cachingHandle{cache: c, inner: gh, path: "/f2", rev: 4, size: 3}
	c.open.Store(h2, struct{}{})
	defer c.open.Delete(h2)
	c.mem.Put("/f2", []byte("OLD"), 0)
	if _, pending := c.mem.GetPending("/f2"); pending {
		t.Errorf("GetPending(/f2) = true for ordinary rev-0 Put entry, want false")
	}
	_, err = c.Do(context.Background(), &fs.Op{Kind: fs.OpGetAttr, Path: "/f2"}, func(context.Context, *fs.Op) (fs.Result, error) {
		return fs.Result{Attr: &fs.Attr{Kind: fs.KindFile, Size: 6, Rev: 5}}, nil
	})
	if err != nil {
		t.Fatalf("getattr /f2: %v", err)
	}
	if _, ok := c.mem.Get("/f2", 0); ok {
		t.Errorf("ordinary rev-0 remote cache entry survived reconcileObservedAttr")
	}
}

// TestEventLandedDoesNotRollBackHandleWithNewerObservedRev verifies that an
// EventLanded carrying rev=5 does not roll back an open handle that already
// observed a newer rev=6 (e.g. a post-commit foreign append), and forces
// read-time revalidation so a lower-rev commit onto a foreign replacement
// cannot keep serving a stale size.
func TestEventLandedDoesNotRollBackHandleWithNewerObservedRev(t *testing.T) {
	bus := fs.NewEventBus()
	c, err := New(Options{Events: bus, MaxSize: 1 << 20, MaxFileSize: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	gh := &gatedHandle{gate: make(chan struct{}), release: make(chan struct{}), data: []byte("123456789")}
	close(gh.release)
	h := &cachingHandle{cache: c, inner: gh, path: "/f", rev: 6, size: 9, objectID: "obj-1"}
	c.open.Store(h, struct{}{})
	defer c.open.Delete(h)

	bus.Emit(fs.Event{Kind: fs.EventLanded, Path: "/f", Rev: 5, Size: 6, HasSize: true})

	h.mu.Lock()
	gotRev, gotSize, gotReval := h.rev, h.size, h.revalidate
	h.mu.Unlock()
	if gotRev != 6 || gotSize != 9 || !gotReval {
		t.Errorf("handle after older EventLanded = (rev=%d size=%d reval=%v), want (6, 9, true)", gotRev, gotSize, gotReval)
	}
}

// TestNonAuthoritativeLookupDoesNotRepinReaderToDifferentResourceID verifies
// that a stale cached OpLookup row for an older replaced object (objectID="A",
// rev=4, size=3) cannot repin an open reader already pinned to replacement
// object B (objectID="B", rev=1, size=6), while an authoritative remote
// OpLookup (AttrAuthoritative=true from a remote HEAD) DOES repin the reader.
func TestNonAuthoritativeLookupDoesNotRepinReaderToDifferentResourceID(t *testing.T) {
	c, err := New(Options{MaxSize: 1 << 20, MaxFileSize: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	gh := &gatedHandle{gate: make(chan struct{}), release: make(chan struct{}), data: []byte("NEWOBJ")}
	close(gh.release)
	h := &cachingHandle{cache: c, inner: gh, path: "/f", rev: 1, size: 6, objectID: "obj-B"}
	c.open.Store(h, struct{}{})
	defer c.open.Delete(h)
	c.mem.PutOwned("/f", []byte("NEWOBJ"), 1)

	_, err = c.Do(context.Background(), &fs.Op{Kind: fs.OpLookup, Path: "/f"}, func(context.Context, *fs.Op) (fs.Result, error) {
		return fs.Result{Attr: &fs.Attr{Kind: fs.KindFile, Size: 3, Rev: 4, ResourceID: "obj-A"}}, nil
	})
	if err != nil {
		t.Fatalf("cached lookup: %v", err)
	}

	h.mu.Lock()
	gotRev, gotSize, gotObj := h.rev, h.size, h.objectID
	h.mu.Unlock()
	if gotRev != 1 || gotSize != 6 || gotObj != "obj-B" {
		t.Errorf("handle after stale cross-object OpLookup = (rev=%d size=%d obj=%q), want (1, 6, obj-B)", gotRev, gotSize, gotObj)
	}
	if _, ok := c.mem.Get("/f", 1); !ok {
		t.Errorf("stale cross-object OpLookup swept cached image for obj-B")
	}

	// An authoritative remote HEAD OpLookup reporting a real replacement object
	// C (rev=1, size=9) must repin the reader and sweep obj-B's cached image.
	_, err = c.Do(context.Background(), &fs.Op{Kind: fs.OpLookup, Path: "/f"}, func(context.Context, *fs.Op) (fs.Result, error) {
		return fs.Result{
			Attr:              &fs.Attr{Kind: fs.KindFile, Size: 9, Rev: 1, ResourceID: "obj-C"},
			AttrAuthoritative: true,
		}, nil
	})
	if err != nil {
		t.Fatalf("remote lookup: %v", err)
	}
	h.mu.Lock()
	gotRev, gotSize, gotObj = h.rev, h.size, h.objectID
	h.mu.Unlock()
	if gotRev != 1 || gotSize != 9 || gotObj != "obj-C" {
		t.Errorf("handle after authoritative remote OpLookup = (rev=%d size=%d obj=%q), want (1, 9, obj-C)", gotRev, gotSize, gotObj)
	}
	if _, ok := c.mem.Get("/f", 1); ok {
		t.Errorf("authoritative remote replacement OpLookup did not sweep stale obj-B image")
	}
}

// TestRevalidateRevisionAdvancesIdentityGenAgainstParallelStaleHead verifies
// that when two parallel revalidateRevision HEADs start with the same
// identityGen and the newer (rev=6, size=6) commits first, identityGen advances
// so the delayed (rev=5, size=3) HEAD cannot overwrite the newer pin.
func TestRevalidateRevisionAdvancesIdentityGenAgainstParallelStaleHead(t *testing.T) {
	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	var callMu sync.Mutex
	calls := 0
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		callMu.Lock()
		calls++
		n := calls
		callMu.Unlock()
		if n == 1 {
			close(firstStarted)
			<-releaseFirst
			w.Header().Set("X-Dat9-Revision", "5")
			w.Header().Set("Content-Length", "3")
			w.WriteHeader(http.StatusOK)
			return
		}
		w.Header().Set("X-Dat9-Revision", "6")
		w.Header().Set("Content-Length", "6")
		w.WriteHeader(http.StatusOK)
	}))
	defer ts.Close()
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseFirst) }) }
	defer release()

	cl := client.New(ts.URL, "")
	c, err := New(Options{MaxSize: 1 << 20, MaxFileSize: 1 << 20, PrefetchClient: cl})
	if err != nil {
		t.Fatal(err)
	}
	gh := &gatedHandle{gate: make(chan struct{}), release: make(chan struct{}), data: []byte("123456")}
	close(gh.release)
	h := &cachingHandle{cache: c, inner: gh, path: "/f", rev: 4, size: 3, revalidate: true}
	c.open.Store(h, struct{}{})
	defer c.open.Delete(h)

	firstDone := make(chan bool, 1)
	go func() {
		pinned, _ := h.revalidateRevision(context.Background(), "/f")
		firstDone <- pinned
	}()
	<-firstStarted

	// Second HEAD starts with the same initial identityGen and finishes first.
	pinned2, err := h.revalidateRevision(context.Background(), "/f")
	if err != nil || !pinned2 {
		t.Fatalf("second revalidateRevision = (%v, %v), want (true, nil)", pinned2, err)
	}

	// Now release the delayed first HEAD (rev=5, size=3): it must see the
	// bumped identityGen and refuse to overwrite (rev=6, size=6).
	release()
	if pinned1 := <-firstDone; pinned1 {
		t.Errorf("delayed first revalidateRevision returned pinned=true, want false")
	}

	h.mu.Lock()
	gotRev, gotSize := h.rev, h.size
	h.mu.Unlock()
	if gotRev != 6 || gotSize != 6 {
		t.Errorf("handle after delayed parallel revalidateRevision = (rev=%d size=%d), want (6, 6)", gotRev, gotSize)
	}
}
