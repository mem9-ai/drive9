package cache

import (
	"context"
	"net/http/httptest"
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
