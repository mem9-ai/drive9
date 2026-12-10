package writeback

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/internal/testbackend"
	"github.com/mem9-ai/drive9/pkg/extensions/core"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
)

// An open writer that stages into the write cache at the exact old name while
// a regular-file rename RPC is in flight must not strand that image: it follows
// the retargeted handle and lands at the new name.
func TestRenameMigratesInWindowCacheImageAtExactOldPath(t *testing.T) {
	ctx := context.Background()
	backend := testbackend.NewBackend()
	var bh atomic.Pointer[bufferingHandle]
	var inWindow atomic.Bool
	inWindowErr := make(chan error, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		if req.Method == http.MethodPost && strings.Contains(req.URL.RawQuery, "rename") &&
			strings.HasSuffix(req.URL.Path, "/rf-dst") && inWindow.CompareAndSwap(true, false) {
			h := bh.Load()
			err := h.Write(ctx, 0, []byte("IN_WINDOW"))
			if err == nil {
				err = h.Flush(ctx)
			}
			inWindowErr <- err
		}
		backend.ServeHTTP(rw, req)
	}))
	t.Cleanup(srv.Close)

	cacheDir := t.TempDir()
	cache, err := staging.NewWriteBackCache(cacheDir)
	if err != nil {
		t.Fatal(err)
	}
	w, err := New(Options{Client: newTestClient(srv.URL), Policy: PolicyWriteBack, WriteCache: cache})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Stop(ctx) })
	term, err := core.New(w.opts.Client, core.Options{})
	if err != nil {
		t.Fatal(err)
	}
	ch, err := fs.NewChain(w, term)
	if err != nil {
		t.Fatal(err)
	}
	backend.Seed("/rf-src", []byte("BASE"))
	res, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/rf-src", Flags: uint32(syscall.O_WRONLY)})
	if err != nil {
		t.Fatal(err)
	}
	bh.Store(writebackHandleOf(res.Handle))

	inWindow.Store(true)
	if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: "/rf-src", Path2: "/rf-dst"}); err != nil {
		t.Fatalf("OpRename /rf-src -> /rf-dst failed: %v", err)
	}
	select {
	case ferr := <-inWindowErr:
		if ferr != nil {
			t.Fatalf("in-window write+flush failed: %v", ferr)
		}
	default:
		t.Fatal("rename RPC never ran the in-window flush")
	}
	if m, ok := cache.GetMeta("/rf-src"); ok {
		t.Fatalf("in-window image stranded at old name: %+v", m)
	}
	if err := bh.Load().DrainFlush(ctx); err != nil {
		t.Fatalf("DrainFlush after rename failed: %v", err)
	}
	if node, ok := backend.Node("/rf-dst"); !ok || string(node.Data) != "IN_WINDOW" {
		t.Fatalf("in-window write did not land at /rf-dst: node=%+v ok=%v", node, ok)
	}
	if node, ok := backend.Node("/rf-src"); ok {
		t.Fatalf("old name resurrected: %+v", node)
	}
	if intents, _ := filepath.Glob(filepath.Join(cacheDir, "*.intent")); len(intents) != 0 {
		t.Fatalf("expected rename intent retired, got %v", intents)
	}
	if err := res.Handle.Release(ctx); err != nil {
		t.Fatalf("Release after rename failed: %v", err)
	}
}

// DrainFlush's queue-backed tail must wait on the name the commit was actually
// enqueued under after a concurrent parent rename retargeted the stage.
func TestDrainFlushQueueTailWaitsOnRetargetedPath(t *testing.T) {
	ctx := context.Background()
	backend := testbackend.NewBackend()
	var pauseStat, pauseUpload atomic.Bool
	statEntered := make(chan struct{})
	statRelease := make(chan struct{})
	uploadEntered := make(chan struct{})
	uploadRelease := make(chan struct{})
	var statOnce, uploadOnce sync.Once
	unblockStat := func() { statOnce.Do(func() { close(statRelease) }) }
	unblockUpload := func() { uploadOnce.Do(func() { close(uploadRelease) }) }
	srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		if req.Method == http.MethodHead && strings.HasSuffix(req.URL.Path, "/dq-src/f") && pauseStat.CompareAndSwap(true, false) {
			close(statEntered)
			<-statRelease
		}
		if req.Method != http.MethodHead && req.Method != http.MethodGet &&
			strings.HasSuffix(req.URL.Path, "/dq-dst/f") && pauseUpload.CompareAndSwap(true, false) {
			close(uploadEntered)
			<-uploadRelease
		}
		backend.ServeHTTP(rw, req)
	}))
	t.Cleanup(srv.Close)

	ledger, err := staging.NewStaging(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ledger.Close)
	w, err := New(Options{Client: newTestClient(srv.URL), Policy: PolicyWriteBack, Staging: ledger})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Stop(ctx) })
	term, err := core.New(w.opts.Client, core.Options{})
	if err != nil {
		t.Fatal(err)
	}
	ch, err := fs.NewChain(w, term)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpMkdir, Path: "/dq-src", Mode: 0o755}); err != nil {
		t.Fatal(err)
	}
	backend.Seed("/dq-src/f", []byte("BASE"))
	res, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/dq-src/f", Flags: uint32(syscall.O_WRONLY)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = res.Handle.Release(ctx) })
	// Registered last so LIFO teardown releases paused HTTP handlers first.
	t.Cleanup(unblockStat)
	t.Cleanup(unblockUpload)
	if err := res.Handle.Write(ctx, 0, []byte("Q_RETARGETED")); err != nil {
		t.Fatal(err)
	}
	bh := writebackHandleOf(res.Handle)
	bh.mu.Lock()
	bh.baseRev = 0
	if bh.stageNameChanged == nil {
		bh.stageNameChanged = make(chan struct{})
	}
	retargetedSig := bh.stageNameChanged
	bh.mu.Unlock()

	pauseStat.Store(true)
	drainDone := make(chan error, 1)
	go func() { drainDone <- bh.DrainFlush(ctx) }()
	<-statEntered
	renameDone := make(chan error, 1)
	go func() {
		_, rerr := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: "/dq-src", Path2: "/dq-dst"})
		renameDone <- rerr
	}()
	<-retargetedSig
	pauseUpload.Store(true)
	unblockStat()
	if rerr := <-renameDone; rerr != nil {
		t.Fatalf("OpRename /dq-src -> /dq-dst failed: %v", rerr)
	}
	select {
	case <-uploadEntered:
	case derr := <-drainDone:
		t.Fatalf("DrainFlush returned %v before the retargeted commit started", derr)
	case <-time.After(10 * time.Second):
		t.Fatal("retargeted commit never reached /dq-dst/f")
	}
	select {
	case derr := <-drainDone:
		t.Fatalf("DrainFlush returned %v while the retargeted commit was still in flight", derr)
	case <-time.After(300 * time.Millisecond):
	}
	unblockUpload()
	if derr := <-drainDone; derr != nil {
		t.Fatalf("DrainFlush failed: %v", derr)
	}
	if node, ok := backend.Node("/dq-dst/f"); !ok || string(node.Data) != "Q_RETARGETED" {
		t.Fatalf("retargeted commit did not land at /dq-dst/f: node=%+v ok=%v", node, ok)
	}
}

// A path-addressed rename /a -> /b whose RPC window sees another client move
// /other onto /a: a descriptor opened at /a during that window names the
// replacement, keeps its own write at /a, and never overwrites /b.
func TestRenameLeavesIndependentOldNameWriterInPlace(t *testing.T) {
	ctx := context.Background()
	backend := testbackend.NewBackend()
	ch, w, cache := newWriteCacheStack(t, PolicyWriteBack, backend)
	defer func() { _ = w.Stop(ctx) }()
	term, err := core.New(w.opts.Client, core.Options{})
	if err != nil {
		t.Fatal(err)
	}
	backend.Seed("/a", []byte("ORIGINAL"))
	backend.Seed("/other", []byte("SEPARATE"))
	var writer fs.Handle
	_, err = w.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/a", Path2: "/b"}, func(ctx context.Context, op *fs.Op) (fs.Result, error) {
		res, err := term.Do(ctx, op, nil)
		if err != nil {
			return res, err
		}
		if _, err := term.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/other", Path2: "/a"}, nil); err != nil {
			return res, err
		}
		opened, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/a", Flags: uint32(syscall.O_RDWR)})
		if err != nil {
			return res, err
		}
		writer = opened.Handle
		if err := writer.Write(ctx, 0, []byte("EDITED_A")); err != nil {
			return res, err
		}
		if err := writer.Flush(ctx); err != nil {
			return res, err
		}
		if _, ok := cache.GetMeta("/a"); !ok {
			t.Error("replacement write was not staged at /a")
		}
		return res, nil
	})
	if err != nil {
		t.Fatalf("rename with interleaved replacement failed: %v", err)
	}
	bh := writebackHandleOf(writer)
	bh.mu.Lock()
	gotPath := bh.path
	bh.mu.Unlock()
	if gotPath != "/a" {
		t.Fatalf("independent writer moved to %q, want /a", gotPath)
	}
	if err := bh.DrainFlush(ctx); err != nil {
		t.Fatalf("DrainFlush on independent writer failed: %v", err)
	}
	a, _ := backend.Node("/a")
	b, _ := backend.Node("/b")
	if string(a.Data) != "EDITED_A" || string(b.Data) != "ORIGINAL" {
		t.Fatalf("expected /a=EDITED_A /b=ORIGINAL; got /a=%q /b=%q", a.Data, b.Data)
	}
	if err := writer.Release(ctx); err != nil {
		t.Fatalf("Release independent writer: %v", err)
	}
}

// The mirror of the case above: a descriptor opened at /a after the
// path-addressed rename was issued but before the server moved the object
// opened the moved object itself, so its write follows the rename to /b.
func TestRenameMovesWindowWriterOfSourceObject(t *testing.T) {
	ctx := context.Background()
	backend := testbackend.NewBackend()
	ch, w, _ := newWriteCacheStack(t, PolicyWriteBack, backend)
	defer func() { _ = w.Stop(ctx) }()
	term, err := core.New(w.opts.Client, core.Options{})
	if err != nil {
		t.Fatal(err)
	}
	backend.Seed("/a", []byte("ORIGINAL"))
	var writer fs.Handle
	_, err = w.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/a", Path2: "/b"}, func(ctx context.Context, op *fs.Op) (fs.Result, error) {
		opened, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/a", Flags: uint32(syscall.O_RDWR)})
		if err != nil {
			return fs.Result{}, err
		}
		writer = opened.Handle
		if err := writer.Write(ctx, 0, []byte("EDITED_A")); err != nil {
			return fs.Result{}, err
		}
		if err := writer.Flush(ctx); err != nil {
			return fs.Result{}, err
		}
		return term.Do(ctx, op, nil)
	})
	if err != nil {
		t.Fatalf("rename with window writer failed: %v", err)
	}
	bh := writebackHandleOf(writer)
	bh.mu.Lock()
	gotPath := bh.path
	bh.mu.Unlock()
	if gotPath != "/b" {
		t.Fatalf("window writer of the moved object stayed at %q, want /b", gotPath)
	}
	if err := bh.DrainFlush(ctx); err != nil {
		t.Fatalf("DrainFlush on moved writer failed: %v", err)
	}
	if b, ok := backend.Node("/b"); !ok || string(b.Data) != "EDITED_A" {
		t.Fatalf("expected /b=EDITED_A, got %+v (ok=%v)", b, ok)
	}
	if a, ok := backend.Node("/a"); ok {
		t.Fatalf("old name resurrected: %+v", a)
	}
	if err := writer.Release(ctx); err != nil {
		t.Fatalf("Release moved writer: %v", err)
	}
}
