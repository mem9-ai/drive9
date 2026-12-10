package extent

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"syscall"
	"testing"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/internal/testbackend"
	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fs"
)

func TestClassicLayoutCacheSkipsRepeatHeadAndFencesInvalidation(t *testing.T) {
	b := testbackend.NewBackend()
	b.Seed("/a.txt", []byte("hello"))
	var heads atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead && r.URL.Path == "/v1/fs/a.txt" {
			heads.Add(1)
		}
		b.ServeHTTP(w, r)
	}))
	defer ts.Close()

	bus := fs.NewEventBus()
	eng := NewEngine(EngineConfig{Client: client.New(ts.URL, ""), RemoteRoot: "/"})
	h := New(Options{Engine: eng, Threshold: 1, Events: bus})
	ctx := context.Background()

	passNext := func(context.Context, *fs.Op) (fs.Result, error) {
		return fs.Result{}, nil
	}
	openOp := func(rev int64, resID string) *fs.Op {
		return &fs.Op{
			Kind:     fs.OpCreate,
			Path:     "/a.txt",
			Flags:    uint32(syscall.O_RDONLY),
			Kernel:   &gofuse.OpenIn{},
			OpenAttr: &fs.Attr{Kind: fs.KindFile, Mode: 0o644, Size: 5, Rev: rev, ResourceID: resID},
		}
	}

	// First open probes once and caches classic layout for (rev=1).
	if _, err := h.Do(ctx, openOp(1, ""), passNext); err != nil {
		t.Fatalf("first open: %v", err)
	}
	if got := heads.Load(); got != 1 {
		t.Fatalf("first open HEADs = %d, want 1", got)
	}

	// Warm repeat open with matching rev skips StatLocal completely.
	if _, err := h.Do(ctx, openOp(1, ""), passNext); err != nil {
		t.Fatalf("second open: %v", err)
	}
	if got := heads.Load(); got != 1 {
		t.Fatalf("warm open HEADs = %d, want 1", got)
	}

	// A different revision must miss and re-probe.
	if _, err := h.Do(ctx, openOp(2, ""), passNext); err != nil {
		t.Fatalf("new-rev open: %v", err)
	}
	if got := heads.Load(); got != 2 {
		t.Fatalf("new-rev open HEADs = %d, want 2", got)
	}

	// EventInvalidated drops the cached classic entry so the next open probes.
	bus.Emit(fs.Event{Kind: fs.EventInvalidated, Path: "/a.txt"})
	if _, err := h.Do(ctx, openOp(1, ""), passNext); err != nil {
		t.Fatalf("post-invalidation open: %v", err)
	}
	if got := heads.Load(); got != 3 {
		t.Fatalf("post-invalidation open HEADs = %d, want 3", got)
	}

	// EventUnverified clears and suspends caching until EventVerified.
	bus.Emit(fs.Event{Kind: fs.EventUnverified, Path: "/"})
	h.MarkClassic("/a.txt", 1, "")
	if _, err := h.Do(ctx, openOp(1, ""), passNext); err != nil {
		t.Fatalf("unverified open: %v", err)
	}
	if got := heads.Load(); got != 4 {
		t.Fatalf("unverified open HEADs = %d, want 4", got)
	}
	bus.Emit(fs.Event{Kind: fs.EventVerified, Path: "/"})
	h.MarkClassic("/a.txt", 1, "")
	if _, err := h.Do(ctx, openOp(1, ""), passNext); err != nil {
		t.Fatalf("post-verified open: %v", err)
	}
	if got := heads.Load(); got != 4 {
		t.Fatalf("post-verified open HEADs = %d, want 4", got)
	}
}

func TestClassicLayoutCacheEpochFencingAndRenamePrefix(t *testing.T) {
	c := newClassicLayoutCache(2)

	// Stale observation captured before an invalidation must be rejected.
	epoch := c.currentEpoch()
	c.forget("/a.txt")
	c.markAtEpoch("/a.txt", 1, "r1", epoch)
	if c.matches("/a.txt", 1, "r1") {
		t.Fatal("stale-epoch observation was admitted after forget")
	}

	// ResourceID mismatch must miss even when revision matches.
	c.mark("/d/x.txt", 1, "r1")
	if c.matches("/d/x.txt", 1, "r2") {
		t.Fatal("mismatched resourceID matched cached classic entry")
	}
	if !c.matches("/d/x.txt", 1, "r1") {
		t.Fatal("matching (rev, resourceID) did not hit")
	}

	// Prefix invalidation drops descendants.
	c.mark("/d/sub/y.txt", 2, "r2")
	c.forgetPrefix("/d")
	if c.matches("/d/x.txt", 1, "r1") || c.matches("/d/sub/y.txt", 2, "r2") {
		t.Fatal("forgetPrefix left child entries behind")
	}

	// LRU bound evicts oldest untouched entry.
	c.mark("/k1", 1, "")
	c.mark("/k2", 1, "")
	if !c.matches("/k1", 1, "") {
		t.Fatal("expected /k1 hit")
	}
	c.mark("/k3", 1, "")
	if c.matches("/k2", 1, "") {
		t.Fatal("expected /k2 to be evicted by LRU cap")
	}
	if !c.matches("/k1", 1, "") || !c.matches("/k3", 1, "") {
		t.Fatal("expected /k1 and /k3 to remain in cache")
	}
}

func TestKernelExclusiveCreateProbesRemoteWhileTruncateCreateSkips(t *testing.T) {
	f := newFakeV2(t)
	f.setDir("/d", true)
	var heads atomic.Int32
	orig := f.Config.Handler
	f.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			heads.Add(1)
		}
		orig.ServeHTTP(w, r)
	})

	bus := fs.NewEventBus()
	eng := NewEngine(EngineConfig{Client: client.New(f.URL, ""), RemoteRoot: "/"})
	h := New(Options{Engine: eng, Threshold: 1, Patterns: []string{"*.db"}, Events: bus})

	// Non-matching O_CREAT|O_TRUNC skips remote StatLocal and passes to classic.
	var passed bool
	_, err := h.Do(context.Background(), &fs.Op{
		Kind:    fs.OpCreate,
		Path:    "/d/copied.txt",
		Flags:   uint32(syscall.O_WRONLY | syscall.O_CREAT | syscall.O_TRUNC),
		Mode:    0o644,
		HasMode: true,
		Kernel:  &gofuse.CreateIn{},
		Caller:  fs.Caller{Pid: 1},
	}, func(context.Context, *fs.Op) (fs.Result, error) {
		passed = true
		return fs.Result{}, nil
	})
	if err != nil {
		t.Fatalf("non-matching O_CREAT|O_TRUNC: %v", err)
	}
	if !passed {
		t.Fatal("non-matching O_CREAT|O_TRUNC should pass through to classic plane")
	}
	if got := heads.Load(); got != 0 {
		t.Errorf("non-matching O_CREAT|O_TRUNC HEADs = %d, want 0", got)
	}

	// Default multi-mount O_CREAT|O_EXCL must still probe remote StatLocal to
	// detect foreign extent occupants before returning success.
	heads.Store(0)
	passed = false
	_, err = h.Do(context.Background(), &fs.Op{
		Kind:    fs.OpCreate,
		Path:    "/d/exclusive.txt",
		Flags:   uint32(syscall.O_WRONLY | syscall.O_CREAT | syscall.O_EXCL),
		Mode:    0o644,
		HasMode: true,
		Kernel:  &gofuse.CreateIn{},
		Caller:  fs.Caller{Pid: 1},
	}, func(context.Context, *fs.Op) (fs.Result, error) {
		passed = true
		return fs.Result{}, nil
	})
	if err != nil {
		t.Fatalf("non-matching O_CREAT|O_EXCL: %v", err)
	}
	if !passed {
		t.Fatal("non-matching O_CREAT|O_EXCL on absent file should pass through to classic plane")
	}
	if got := heads.Load(); got != 1 {
		t.Errorf("multi-mount O_CREAT|O_EXCL HEADs = %d, want 1", got)
	}

	// A still-local bridge file must still return EEXIST on O_CREAT|O_EXCL.
	if _, cerr, p := dispatchCreate(context.Background(), h, "/d/local.db", syscall.O_RDWR|syscall.O_CREAT); cerr != nil || p {
		t.Fatalf("create local.db: err=%v passed=%v", cerr, p)
	}
	hNoPat := New(Options{Engine: eng, Threshold: 1, Events: bus})
	_, err = hNoPat.Do(context.Background(), &fs.Op{
		Kind:    fs.OpCreate,
		Path:    "/d/local.db",
		Flags:   uint32(syscall.O_WRONLY | syscall.O_CREAT | syscall.O_EXCL),
		Mode:    0o644,
		HasMode: true,
		Kernel:  &gofuse.CreateIn{},
		Caller:  fs.Caller{Pid: 1},
	}, func(context.Context, *fs.Op) (fs.Result, error) {
		t.Fatal("still-local bridge file should not pass through on O_EXCL")
		return fs.Result{}, nil
	})
	if !errors.Is(err, syscall.EEXIST) {
		t.Fatalf("O_EXCL on still-local bridge file = %v, want EEXIST", err)
	}
}

func TestTransient503LeavesExtentClassicUnconfirmed(t *testing.T) {
	b := testbackend.NewBackend()
	b.Seed("/flaky.bin", []byte("payload"))
	var failFirst atomic.Bool
	failFirst.Store(true)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead && r.URL.Path == "/v1/fs/flaky.bin" && failFirst.CompareAndSwap(true, false) {
			http.Error(w, "service unavailable", http.StatusServiceUnavailable)
			return
		}
		b.ServeHTTP(w, r)
	}))
	defer ts.Close()

	eng := NewEngine(EngineConfig{Client: client.New(ts.URL, ""), RemoteRoot: "/"})
	h := New(Options{Engine: eng, Threshold: 1, Events: fs.NewEventBus()})

	var gotConfirmed bool
	_, err := h.Do(context.Background(), &fs.Op{
		Kind:   fs.OpCreate,
		Path:   "/flaky.bin",
		Flags:  uint32(syscall.O_RDONLY),
		Kernel: &gofuse.OpenIn{},
		Caller: fs.Caller{Pid: 1},
	}, func(_ context.Context, nextOp *fs.Op) (fs.Result, error) {
		gotConfirmed = nextOp.ExtentClassicConfirmed
		return fs.Result{}, nil
	})
	if err != nil {
		t.Fatalf("transient 503 open: %v", err)
	}
	if gotConfirmed {
		t.Errorf("ExtentClassicConfirmed = true after transient 503 StatLocal, want false")
	}

	_, err = h.Do(context.Background(), &fs.Op{
		Kind:   fs.OpCreate,
		Path:   "/flaky.bin",
		Flags:  uint32(syscall.O_RDONLY),
		Kernel: &gofuse.OpenIn{},
		Caller: fs.Caller{Pid: 1},
	}, func(_ context.Context, nextOp *fs.Op) (fs.Result, error) {
		gotConfirmed = nextOp.ExtentClassicConfirmed
		return fs.Result{}, nil
	})
	if err != nil {
		t.Fatalf("recovered classic open: %v", err)
	}
	if !gotConfirmed {
		t.Errorf("ExtentClassicConfirmed = false after confirmed classic StatLocal, want true")
	}
}

func TestMarkClassicLandedAtFencedAgainstInterveningInvalidation(t *testing.T) {
	newHarness := func(t *testing.T) (*Handler, *fs.EventBus, *atomic.Int32) {
		t.Helper()
		b := testbackend.NewBackend()
		b.Seed("/a.txt", []byte("hello"))
		var heads atomic.Int32
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodHead && r.URL.Path == "/v1/fs/a.txt" {
				heads.Add(1)
			}
			b.ServeHTTP(w, r)
		}))
		t.Cleanup(ts.Close)

		bus := fs.NewEventBus()
		eng := NewEngine(EngineConfig{Client: client.New(ts.URL, ""), RemoteRoot: "/"})
		h := New(Options{Engine: eng, Threshold: 1, Events: bus})
		return h, bus, &heads
	}
	passNext := func(context.Context, *fs.Op) (fs.Result, error) { return fs.Result{}, nil }
	openOp := func(rev int64) *fs.Op {
		return &fs.Op{
			Kind:     fs.OpCreate,
			Path:     "/a.txt",
			Flags:    uint32(syscall.O_RDWR),
			Kernel:   &gofuse.OpenIn{},
			OpenAttr: &fs.Attr{Kind: fs.KindFile, Mode: 0o644, Size: 5, Rev: rev},
		}
	}

	t.Run("fresh-landing-preserved-and-fences-delayed-head", func(t *testing.T) {
		h, bus, heads := newHarness(t)
		preLandHeadEpoch := h.ClassicEpoch()
		uploadEpoch := h.ClassicEpoch()

		h.MarkClassicLandedAt("/a.txt", 2, "", uploadEpoch)
		bus.Emit(fs.Event{Kind: fs.EventLanded, Path: "/a.txt", Rev: 2, Size: 5, HasSize: true})
		if !h.classic.matches("/a.txt", 2, "") {
			t.Errorf("fresh classic landing was not preserved across matching EventLanded")
		}

		// A delayed pre-landing HEAD observing rev=1 must be rejected by the
		// path fence advanced when EventLanded preserved rev=2.
		h.MarkClassicAt("/a.txt", 1, "", preLandHeadEpoch)
		if !h.classic.matches("/a.txt", 2, "") {
			t.Errorf("delayed pre-landing HEAD overwrote preserved rev=2 classic entry")
		}

		if _, err := h.Do(context.Background(), openOp(2), passNext); err != nil {
			t.Fatalf("warm writable open after classic landing: %v", err)
		}
		if got := heads.Load(); got != 0 {
			t.Errorf("warm writable open HEADs = %d, want 0", got)
		}
	})

	t.Run("intervening-invalidation-rejects-delayed-landing", func(t *testing.T) {
		h, bus, heads := newHarness(t)
		staleEpoch := h.ClassicEpoch()
		bus.Emit(fs.Event{Kind: fs.EventInvalidated, Path: "/a.txt"})
		h.MarkClassicLandedAt("/a.txt", 3, "", staleEpoch)
		bus.Emit(fs.Event{Kind: fs.EventLanded, Path: "/a.txt", Rev: 3, Size: 5, HasSize: true})
		if h.classic.matches("/a.txt", 3, "") {
			t.Errorf("delayed classic landing after EventInvalidated was admitted into classic cache")
		}
		if _, err := h.Do(context.Background(), openOp(3), passNext); err != nil {
			t.Fatalf("writable open after fenced delayed landing: %v", err)
		}
		if got := heads.Load(); got != 1 {
			t.Errorf("writable open after fenced delayed landing HEADs = %d, want 1", got)
		}
	})
}
