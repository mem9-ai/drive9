package writeback

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/internal/testbackend"
	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/extensions/core"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
)

func newExclusiveAppendTestChain(t *testing.T, cl *client.Client, policy Policy) (*Writeback, *fs.Chain) {
	t.Helper()
	opts := Options{
		Policy:    policy,
		Client:    cl,
		Exclusive: true,
	}
	if policy == PolicyWriteBack {
		wbcache, err := staging.NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatalf("staging.NewWriteBackCache: %v", err)
		}
		st, err := staging.NewStagingWithQuota(t.TempDir(), -1, 0)
		if err != nil {
			t.Fatalf("staging.NewStagingWithQuota: %v", err)
		}
		t.Cleanup(st.Close)
		opts.WriteCache = wbcache
		opts.Staging = st
	}
	wb, err := New(opts)
	if err != nil {
		t.Fatalf("writeback.New: %v", err)
	}
	terminal, err := core.New(cl, core.Options{Exclusive: true})
	if err != nil {
		t.Fatalf("core.New: %v", err)
	}
	ch, err := fs.NewChain(wb, terminal)
	if err != nil {
		t.Fatalf("fs.NewChain: %v", err)
	}
	ctx := context.Background()
	if err := ch.Start(ctx); err != nil {
		t.Fatalf("chain.Start: %v", err)
	}
	t.Cleanup(func() { _ = ch.Stop(context.Background()) })
	return wb, ch
}

func TestExclusiveAppendPreservesEarlierLocalAppendAfterLandedAttrTTL(t *testing.T) {
	runPolicy := func(t *testing.T, policy Policy) {
		t.Helper()
		b := testbackend.NewBackend()
		var headCount atomic.Int32
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodHead && r.URL.Path == "/v1/fs/app.log" {
				headCount.Add(1)
			}
			b.ServeHTTP(w, r)
		}))
		t.Cleanup(ts.Close)

		cl := client.New(ts.URL, "")
		ctx := context.Background()
		if err := cl.WriteCtx(ctx, "/app.log", []byte("init\n")); err != nil {
			t.Fatal(err)
		}
		wb, ch := newExclusiveAppendTestChain(t, cl, policy)

		// Descriptor A opens O_APPEND, appends "A1\n", and commits.
		resA, err := ch.Dispatch(ctx, &fs.Op{
			Kind:  fs.OpCreate,
			Path:  "/app.log",
			Flags: uint32(syscall.O_WRONLY | syscall.O_APPEND),
		})
		if err != nil {
			t.Fatalf("open A: %v", err)
		}
		if err := resA.Handle.Write(ctx, 0, []byte("A1\n")); err != nil {
			t.Fatalf("write A1: %v", err)
		}
		if err := resA.Handle.Flush(ctx); err != nil {
			t.Fatalf("flush A1: %v", err)
		}
		if err := wb.Drain(ctx); err != nil {
			t.Fatalf("drain A1: %v", err)
		}

		// Descriptor B opens O_APPEND, appends "B1\n", commits, and closes.
		resB, err := ch.Dispatch(ctx, &fs.Op{
			Kind:  fs.OpCreate,
			Path:  "/app.log",
			Flags: uint32(syscall.O_WRONLY | syscall.O_APPEND),
		})
		if err != nil {
			t.Fatalf("open B: %v", err)
		}
		if err := resB.Handle.Write(ctx, 0, []byte("B1\n")); err != nil {
			t.Fatalf("write B1: %v", err)
		}
		if err := resB.Handle.Flush(ctx); err != nil {
			t.Fatalf("flush B1: %v", err)
		}
		if err := resB.Handle.Release(ctx); err != nil {
			t.Fatalf("release B: %v", err)
		}
		if err := wb.Drain(ctx); err != nil {
			t.Fatalf("drain B1: %v", err)
		}
		if node, ok := b.Node("/app.log"); !ok || string(node.Data) != "init\nA1\nB1\n" {
			t.Fatalf("after B commit: got (%v, %q), want %q", ok, string(node.Data), "init\nA1\nB1\n")
		}

		// Age landed["/app.log"] past landedAttr's 30s TTL.
		wb.landedMu.Lock()
		info := wb.landed["/app.log"]
		info.at = time.Now().Add(-2 * time.Minute)
		wb.landed["/app.log"] = info
		wb.landedMu.Unlock()
		if _, ok := wb.landedAttr("/app.log"); ok {
			t.Fatal("expected landedAttr to be expired past 30s TTL")
		}

		// Descriptor A appends "A2\n" >30s later and commits.
		if err := resA.Handle.Write(ctx, 0, []byte("A2\n")); err != nil {
			t.Fatalf("write A2: %v", err)
		}
		if err := resA.Handle.Flush(ctx); err != nil {
			t.Fatalf("flush A2: %v", err)
		}
		if err := wb.Drain(ctx); err != nil {
			t.Fatalf("drain A2: %v", err)
		}
		if node, ok := b.Node("/app.log"); !ok || string(node.Data) != "init\nA1\nB1\nA2\n" {
			t.Fatalf("after A2 commit (>30s idle): got (%v, %q), want %q", ok, string(node.Data), "init\nA1\nB1\nA2\n")
		}

		// Steady-state consecutive append on A with no intervening sibling pays 0 HEADs.
		headCount.Store(0)
		if err := resA.Handle.Write(ctx, 0, []byte("A3\n")); err != nil {
			t.Fatalf("write A3: %v", err)
		}
		if err := resA.Handle.Flush(ctx); err != nil {
			t.Fatalf("flush A3: %v", err)
		}
		if err := wb.Drain(ctx); err != nil {
			t.Fatalf("drain A3: %v", err)
		}
		if headCount.Load() != 0 {
			t.Fatalf("steady-state exclusive append HEADs = %d, want 0", headCount.Load())
		}
		if node, ok := b.Node("/app.log"); !ok || string(node.Data) != "init\nA1\nB1\nA2\nA3\n" {
			t.Fatalf("after A3 commit: got (%v, %q), want %q", ok, string(node.Data), "init\nA1\nB1\nA2\nA3\n")
		}
		if err := resA.Handle.Release(ctx); err != nil {
			t.Fatalf("release A: %v", err)
		}
	}

	t.Run("write-sync", func(t *testing.T) {
		runPolicy(t, PolicyWriteSync)
	})
	t.Run("writeback", func(t *testing.T) {
		runPolicy(t, PolicyWriteBack)
	})

	t.Run("unmaterializable-over-1mib-returns-eagain-after-30s", func(t *testing.T) {
		b := testbackend.NewBackend()
		ts := httptest.NewServer(b)
		t.Cleanup(ts.Close)
		cl := client.New(ts.URL, "")
		ctx := context.Background()

		base2m := bytes.Repeat([]byte("A"), 2<<20)
		if err := cl.WriteCtx(ctx, "/big.log", base2m); err != nil {
			t.Fatal(err)
		}
		wb, ch := newExclusiveAppendTestChain(t, cl, PolicyCloseSync)

		resA, err := ch.Dispatch(ctx, &fs.Op{
			Kind:  fs.OpCreate,
			Path:  "/big.log",
			Flags: uint32(syscall.O_WRONLY | syscall.O_APPEND),
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := resA.Handle.Write(ctx, 2<<20, []byte(":A-tail")); err != nil {
			t.Fatal(err)
		}
		bhA := writebackHandleOf(resA.Handle)
		bhA.mu.Lock()
		bhA.buf.EvictPart(0)
		if bhA.buf.CanMaterializeFull() {
			bhA.mu.Unlock()
			t.Fatal("expected >1MiB CanMaterializeFull()=false after EvictPart(0)")
		}
		bhA.mu.Unlock()

		// Sibling descriptor B appends and commits a newer revision, then closes.
		resB, err := ch.Dispatch(ctx, &fs.Op{
			Kind:  fs.OpCreate,
			Path:  "/big.log",
			Flags: uint32(syscall.O_WRONLY | syscall.O_APPEND),
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := resB.Handle.Write(ctx, 2<<20, []byte(":B-tail")); err != nil {
			t.Fatal(err)
		}
		if err := resB.Handle.Flush(ctx); err != nil {
			t.Fatal(err)
		}
		if err := resB.Handle.Release(ctx); err != nil {
			t.Fatal(err)
		}

		// Age landed["/big.log"] past 30s TTL if B recorded a positive rev,
		// otherwise B took the rev-less PATCH path which bumps landedClearEpoch.
		wb.landedMu.Lock()
		if info, ok := wb.landed["/big.log"]; ok {
			info.at = time.Now().Add(-2 * time.Minute)
			wb.landed["/big.log"] = info
		}
		wb.landedMu.Unlock()

		// Flushing unmaterializable A must detect B's landed commit and fail closed with EAGAIN.
		if ferr := resA.Handle.Flush(ctx); !errors.Is(ferr, syscall.EAGAIN) {
			t.Fatalf("Flush unmaterializable append after >30s = %v, want EAGAIN", ferr)
		}
		want := append(append([]byte(nil), base2m...), []byte(":B-tail")...)
		if n, ok := b.Node("/big.log"); !ok || !bytes.Equal(n.Data, want) {
			t.Fatalf("B's committed >1MiB append was overwritten: len=%d", len(n.Data))
		}
		bhA.mu.Lock()
		bhA.dirty = false
		bhA.mu.Unlock()
		_ = resA.Handle.Release(ctx)
	})

	t.Run("unmaterializable-over-1mib-aged-landed-rev-returns-eagain-with-0-heads", func(t *testing.T) {
		b := testbackend.NewBackend()
		var headCount atomic.Int32
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodHead && r.URL.Path == "/v1/fs/big-rev.log" {
				headCount.Add(1)
			}
			b.ServeHTTP(w, r)
		}))
		t.Cleanup(ts.Close)
		cl := client.New(ts.URL, "")
		ctx := context.Background()

		base2m := bytes.Repeat([]byte("A"), 2<<20)
		if err := cl.WriteCtx(ctx, "/big-rev.log", base2m); err != nil {
			t.Fatal(err)
		}
		wb, ch := newExclusiveAppendTestChain(t, cl, PolicyCloseSync)

		resA, err := ch.Dispatch(ctx, &fs.Op{
			Kind:  fs.OpCreate,
			Path:  "/big-rev.log",
			Flags: uint32(syscall.O_WRONLY | syscall.O_APPEND),
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := resA.Handle.Write(ctx, 2<<20, []byte(":A-tail")); err != nil {
			t.Fatal(err)
		}
		bhA := writebackHandleOf(resA.Handle)
		bhA.mu.Lock()
		bhA.buf.EvictPart(0)
		baseRev := bhA.baseRev
		if bhA.buf.CanMaterializeFull() {
			bhA.mu.Unlock()
			t.Fatal("expected >1MiB CanMaterializeFull()=false after EvictPart(0)")
		}
		bhA.mu.Unlock()

		// Record a sibling landing with a positive rev and age it >30s past landedAttr TTL.
		wb.landedAt("/big-rev.log", baseRev+1, int64(len(base2m)+7), 0, nil)
		wb.landedMu.Lock()
		info := wb.landed["/big-rev.log"]
		info.at = time.Now().Add(-2 * time.Minute)
		wb.landed["/big-rev.log"] = info
		wb.landedMu.Unlock()
		if _, ok := wb.landedAttr("/big-rev.log"); ok {
			t.Fatal("expected landedAttr to be expired past 30s TTL")
		}

		headCount.Store(0)
		if ferr := resA.Handle.Flush(ctx); !errors.Is(ferr, syscall.EAGAIN) {
			t.Fatalf("Flush unmaterializable append with aged landed rev = %v, want EAGAIN", ferr)
		}
		if headCount.Load() != 0 {
			t.Fatalf("expected 0 remote HEADs when aged non-expiring landed rev triggers EAGAIN, got %d", headCount.Load())
		}
		bhA.mu.Lock()
		bhA.dirty = false
		bhA.mu.Unlock()
		_ = resA.Handle.Release(ctx)
	})

	t.Run("forget-landed-falls-back-to-remote-fence", func(t *testing.T) {
		b := testbackend.NewBackend()
		ts := httptest.NewServer(b)
		t.Cleanup(ts.Close)
		cl := client.New(ts.URL, "")
		ctx := context.Background()
		if err := cl.WriteCtx(ctx, "/forgotten.log", []byte("init\n")); err != nil {
			t.Fatal(err)
		}
		wb, ch := newExclusiveAppendTestChain(t, cl, PolicyWriteSync)

		resA, err := ch.Dispatch(ctx, &fs.Op{
			Kind:  fs.OpCreate,
			Path:  "/forgotten.log",
			Flags: uint32(syscall.O_WRONLY | syscall.O_APPEND),
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := resA.Handle.Write(ctx, 0, []byte("A1\n")); err != nil {
			t.Fatal(err)
		}

		resB, err := ch.Dispatch(ctx, &fs.Op{
			Kind:  fs.OpCreate,
			Path:  "/forgotten.log",
			Flags: uint32(syscall.O_WRONLY | syscall.O_APPEND),
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := resB.Handle.Write(ctx, 0, []byte("B1\n")); err != nil {
			t.Fatal(err)
		}
		if err := resB.Handle.Release(ctx); err != nil {
			t.Fatal(err)
		}

		// Simulate an invalidation/rename dropping the local landed record.
		wb.forgetLanded("/forgotten.log")

		// A writes "A2\n": refreshAppendBase misses the forgotten landed entry,
		// producing a diverged buffer ("init\nA1\nA2\n"), and commitLocked's
		// fenceRefreshAppendBase MUST re-enable the remote fence (epoch mismatch)
		// and fail closed with EAGAIN rather than overwriting B1.
		err = resA.Handle.Write(ctx, 0, []byte("A2\n"))
		if !errors.Is(err, syscall.EAGAIN) {
			t.Fatalf("Write after forgetLanded = %v, want EAGAIN (remote fence active)", err)
		}
		if node, ok := b.Node("/forgotten.log"); !ok || string(node.Data) != "init\nA1\nB1\n" {
			t.Fatalf("B1 was overwritten after forgetLanded: got (%v, %q), want %q", ok, string(node.Data), "init\nA1\nB1\n")
		}
		bhA := writebackHandleOf(resA.Handle)
		bhA.mu.Lock()
		bhA.dirty = false
		bhA.mu.Unlock()
		_ = resA.Handle.Release(ctx)
	})
}

func TestExclusiveAppendDetectsCleanPathAliasTruncate(t *testing.T) {
	t.Run("diverged-growth-truncate-returns-eagain", func(t *testing.T) {
		b := testbackend.NewBackend()
		b.Seed("/a", []byte("hello"))
		b.SeedHardlink("/a", "/b")
		ts := httptest.NewServer(b)
		t.Cleanup(ts.Close)

		cl := client.New(ts.URL, "")
		wb, ch := newExclusiveAppendTestChain(t, cl, PolicyWriteBack)
		wb.SetInodeTable(&fakeInodeTable{
			byPath:  map[string]uint64{"/a": 7, "/b": 7},
			aliases: map[uint64][]string{7: {"/a", "/b"}},
		})
		ctx := context.Background()

		resA, err := ch.Dispatch(ctx, &fs.Op{
			Kind:  fs.OpCreate,
			Path:  "/a",
			Flags: uint32(syscall.O_WRONLY | syscall.O_APPEND),
		})
		if err != nil {
			t.Fatalf("open /a: %v", err)
		}
		// Buffer local append "!" ("hello!") before clean-path alias truncate runs.
		if err := resA.Handle.Write(ctx, 5, []byte("!")); err != nil {
			t.Fatalf("Write /a = %v", err)
		}

		// Clean-path truncate on hardlink alias /b grows file to 10 bytes and bumps remote rev.
		if _, err := ch.Dispatch(ctx, &fs.Op{
			Kind: fs.OpSetAttr,
			Path: "/b",
			Size: 10,
		}); err != nil {
			t.Fatalf("clean-path truncate /b: %v", err)
		}

		// Flushing "hello!" against remote "hello\x00\x00\x00\x00\x00" must fail closed with EAGAIN.
		if ferr := resA.Handle.Flush(ctx); !errors.Is(ferr, syscall.EAGAIN) {
			t.Fatalf("Flush /a after clean-path alias truncate = %v, want EAGAIN", ferr)
		}
		want := append([]byte("hello"), make([]byte, 5)...)
		if n, ok := b.Node("/b"); !ok || !bytes.Equal(n.Data, want) {
			t.Fatalf("/b after EAGAIN = (ok=%v data=%q), want %q", ok, string(n.Data), string(want))
		}
		bhA := writebackHandleOf(resA.Handle)
		bhA.mu.Lock()
		bhA.dirty = false
		bhA.mu.Unlock()
		_ = resA.Handle.Release(ctx)
	})

	t.Run("unmaterializable-over-1mib-alias-truncate-returns-eagain", func(t *testing.T) {
		b := testbackend.NewBackend()
		base2m := bytes.Repeat([]byte("A"), 2<<20)
		b.Seed("/big-a", base2m)
		b.SeedHardlink("/big-a", "/big-b")
		ts := httptest.NewServer(b)
		t.Cleanup(ts.Close)

		cl := client.New(ts.URL, "")
		wb, ch := newExclusiveAppendTestChain(t, cl, PolicyWriteBack)
		wb.SetInodeTable(&fakeInodeTable{
			byPath:  map[string]uint64{"/big-a": 8, "/big-b": 8},
			aliases: map[uint64][]string{8: {"/big-a", "/big-b"}},
		})
		ctx := context.Background()

		resA, err := ch.Dispatch(ctx, &fs.Op{
			Kind:  fs.OpCreate,
			Path:  "/big-a",
			Flags: uint32(syscall.O_WRONLY | syscall.O_APPEND),
		})
		if err != nil {
			t.Fatalf("open /big-a: %v", err)
		}
		if err := resA.Handle.Write(ctx, 2<<20, []byte(":A-tail")); err != nil {
			t.Fatalf("write /big-a: %v", err)
		}
		bhA := writebackHandleOf(resA.Handle)
		bhA.mu.Lock()
		bhA.buf.EvictPart(0)
		if bhA.buf.CanMaterializeFull() {
			bhA.mu.Unlock()
			t.Fatal("expected >1MiB CanMaterializeFull()=false after EvictPart(0)")
		}
		bhA.mu.Unlock()

		// Clean-path truncate on hardlink alias /big-b advances remote rev.
		if _, err := ch.Dispatch(ctx, &fs.Op{
			Kind: fs.OpSetAttr,
			Path: "/big-b",
			Size: (2 << 20) + 16,
		}); err != nil {
			t.Fatalf("clean-path truncate /big-b: %v", err)
		}

		if ferr := resA.Handle.Flush(ctx); !errors.Is(ferr, syscall.EAGAIN) {
			t.Fatalf("Flush unmaterializable /big-a after clean-path alias truncate = %v, want EAGAIN", ferr)
		}
		bhA.mu.Lock()
		bhA.dirty = false
		bhA.mu.Unlock()
		_ = resA.Handle.Release(ctx)
	})
}

func TestExclusiveAppendSurvivesCleanPathAliasChmod(t *testing.T) {
	for _, tc := range []struct {
		name   string
		policy Policy
	}{
		{"writeback", PolicyWriteBack},
		{"write-sync", PolicyWriteSync},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := testbackend.NewBackend()
			b.Seed("/ca", []byte("hello"))
			b.SeedHardlink("/ca", "/cb")
			ts := httptest.NewServer(b)
			t.Cleanup(ts.Close)

			cl := client.New(ts.URL, "")
			wb, ch := newExclusiveAppendTestChain(t, cl, tc.policy)
			wb.SetInodeTable(&fakeInodeTable{
				byPath:  map[string]uint64{"/ca": 9, "/cb": 9},
				aliases: map[uint64][]string{9: {"/ca", "/cb"}},
			})
			ctx := context.Background()

			resA, err := ch.Dispatch(ctx, &fs.Op{
				Kind:  fs.OpCreate,
				Path:  "/ca",
				Flags: uint32(syscall.O_WRONLY | syscall.O_APPEND),
			})
			if err != nil {
				t.Fatalf("open /ca: %v", err)
			}

			// Clean-path chmod on hardlink alias /cb bumps remote rev on the shared inode.
			if _, err := ch.Dispatch(ctx, &fs.Op{
				Kind:    fs.OpSetAttr,
				Path:    "/cb",
				Size:    -1,
				HasMode: true,
				Mode:    0o600,
			}); err != nil {
				t.Fatalf("clean-path chmod /cb: %v", err)
			}

			if err := resA.Handle.Write(ctx, 5, []byte(" world")); err != nil {
				t.Fatalf("write /ca after alias chmod: %v", err)
			}
			if err := resA.Handle.Flush(ctx); err != nil {
				t.Fatalf("flush /ca after alias chmod: %v", err)
			}
			if err := resA.Handle.Release(ctx); err != nil {
				t.Fatalf("release /ca after alias chmod: %v", err)
			}
			if err := wb.Drain(ctx); err != nil {
				t.Fatalf("drain after alias chmod: %v", err)
			}
			if n, ok := b.Node("/ca"); !ok || string(n.Data) != "hello world" {
				t.Fatalf("/ca after append + alias chmod = (ok=%v data=%q), want %q", ok, string(n.Data), "hello world")
			}
		})
	}
}

type epochBumpInterceptHandler struct {
	onCreate func(ctx context.Context, op *fs.Op, next fs.Next) (fs.Result, error)
}

func (h *epochBumpInterceptHandler) Name() string { return "epoch-bump-intercept" }
func (h *epochBumpInterceptHandler) Do(ctx context.Context, op *fs.Op, next fs.Next) (fs.Result, error) {
	if op.Kind == fs.OpCreate && h.onCreate != nil {
		return h.onCreate(ctx, op, next)
	}
	return next(ctx, op)
}

func TestExclusiveAppendEpochCapturedBeforeObservationNotInTrackLocked(t *testing.T) {
	t.Run("probe-to-track-toctou", func(t *testing.T) {
		b := testbackend.NewBackend()
		b.Seed("/toctou.log", []byte("init\n"))
		ts := httptest.NewServer(b)
		t.Cleanup(ts.Close)

		cl := client.New(ts.URL, "")
		ctx := context.Background()
		wb, err := New(Options{Policy: PolicyWriteSync, Client: cl, Exclusive: true})
		if err != nil {
			t.Fatalf("writeback.New: %v", err)
		}
		terminal, err := core.New(cl, core.Options{Exclusive: true})
		if err != nil {
			t.Fatalf("core.New: %v", err)
		}
		var injected atomic.Bool
		interceptor := &epochBumpInterceptHandler{
			onCreate: func(ctx context.Context, op *fs.Op, next fs.Next) (fs.Result, error) {
				res, err := next(ctx, op)
				if err == nil && injected.CompareAndSwap(false, true) {
					// Simulate another goroutine advancing the remote file and
					// bumping landedClearEpoch AFTER next(ctx, op) observed
					// baseRev=1 but BEFORE writeback calls trackLocked(h).
					if werr := cl.WriteCtx(ctx, "/toctou.log", []byte("init\nB1\n")); werr != nil {
						t.Errorf("concurrent write: %v", werr)
					}
					wb.landedAt("/toctou.log", 0, 8, 0, nil)
				}
				return res, err
			},
		}
		ch, err := fs.NewChain(wb, interceptor, terminal)
		if err != nil {
			t.Fatalf("fs.NewChain: %v", err)
		}
		if err := ch.Start(ctx); err != nil {
			t.Fatalf("chain.Start: %v", err)
		}
		t.Cleanup(func() { _ = ch.Stop(context.Background()) })

		resA, err := ch.Dispatch(ctx, &fs.Op{
			Kind:  fs.OpCreate,
			Path:  "/toctou.log",
			Flags: uint32(syscall.O_WRONLY | syscall.O_APPEND),
		})
		if err != nil {
			t.Fatalf("open /toctou.log: %v", err)
		}
		bhA := writebackHandleOf(resA.Handle)
		if wb.canSkipRemoteAppendFence(bhA) {
			t.Fatal("canSkipRemoteAppendFence = true despite epoch bump between baseRev observation and trackLocked")
		}
		// Pre-populate stale base ("init\n") on hA then write "A1\n": because
		// the remote fence is active (epoch mismatch), commitLocked detects
		// diverged "init\nB1\n" and fails closed with EAGAIN instead of overwriting B1.
		if err := resA.Handle.Write(ctx, 0, []byte("A1\n")); !errors.Is(err, syscall.EAGAIN) {
			t.Fatalf("write A1 after TOCTOU epoch bump = %v, want EAGAIN", err)
		}
		if n, ok := b.Node("/toctou.log"); !ok || string(n.Data) != "init\nB1\n" {
			t.Fatalf("/toctou.log after TOCTOU EAGAIN = (ok=%v data=%q), want %q", ok, string(n.Data), "init\nB1\n")
		}
		bhA.mu.Lock()
		bhA.dirty = false
		bhA.mu.Unlock()
		_ = resA.Handle.Release(ctx)
	})

	t.Run("cached-openattr-after-prior-epoch-bump", func(t *testing.T) {
		b := testbackend.NewBackend()
		b.Seed("/cached-oa.log", []byte("init\n"))
		ts := httptest.NewServer(b)
		t.Cleanup(ts.Close)

		cl := client.New(ts.URL, "")
		wb, ch := newExclusiveAppendTestChain(t, cl, PolicyWriteSync)
		ctx := context.Background()

		// Simulate a prior clearLanded/rev-less landing after FS.Open already
		// snapshotted OpenAttr{Rev: 1} and remote advanced to Rev=2.
		if err := cl.WriteCtx(ctx, "/cached-oa.log", []byte("init\nB1\n")); err != nil {
			t.Fatal(err)
		}
		wb.clearLanded()

		resA, err := ch.Dispatch(ctx, &fs.Op{
			Kind:     fs.OpCreate,
			Path:     "/cached-oa.log",
			Flags:    uint32(syscall.O_WRONLY | syscall.O_APPEND),
			Kernel:   &gofuse.OpenIn{},
			OpenAttr: &fs.Attr{Kind: fs.KindFile, Mode: 0o644, Size: 5, Rev: 1, Nlink: 1},
		})
		if err != nil {
			t.Fatalf("open with stale OpenAttr: %v", err)
		}
		bhA := writebackHandleOf(resA.Handle)
		if wb.canSkipRemoteAppendFence(bhA) {
			t.Fatal("canSkipRemoteAppendFence = true for cached OpenAttr after prior landedClearEpoch bump")
		}
		if err := resA.Handle.Write(ctx, 0, []byte("A1\n")); !errors.Is(err, syscall.EAGAIN) {
			t.Fatalf("write A1 with stale OpenAttr = %v, want EAGAIN", err)
		}
		if n, ok := b.Node("/cached-oa.log"); !ok || string(n.Data) != "init\nB1\n" {
			t.Fatalf("/cached-oa.log after cached-OpenAttr EAGAIN = (ok=%v data=%q), want %q", ok, string(n.Data), "init\nB1\n")
		}
		bhA.mu.Lock()
		bhA.dirty = false
		bhA.mu.Unlock()
		_ = resA.Handle.Release(ctx)
	})
}
