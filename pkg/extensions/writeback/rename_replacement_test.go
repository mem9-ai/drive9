package writeback

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/internal/testbackend"
	"github.com/mem9-ai/drive9/pkg/extensions/core"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
)

type renameTestStack struct {
	ch       *fs.Chain
	w        *Writeback
	term     *core.Core
	cache    *staging.WriteBackCache
	cacheDir string
}

func newRenameTestStack(t *testing.T, h http.Handler) renameTestStack {
	t.Helper()
	srv := httptest.NewServer(h)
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
	t.Cleanup(func() { _ = w.Stop(context.Background()) })
	term, err := core.New(w.opts.Client, core.Options{})
	if err != nil {
		t.Fatal(err)
	}
	ch, err := fs.NewChain(w, term)
	if err != nil {
		t.Fatal(err)
	}
	return renameTestStack{ch: ch, w: w, term: term, cache: cache, cacheDir: cacheDir}
}

func waitBackendData(t *testing.T, backend *testbackend.Backend, path, want string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		if n, ok := backend.Node(path); ok && string(n.Data) == want {
			return
		}
		if time.Now().After(deadline) {
			n, ok := backend.Node(path)
			t.Fatalf("%s never became %q: node=%+v ok=%v", path, want, n, ok)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// A pre-rename writer that stages at the old name during the RPC and then
// closes, or stages again at the new name, before the cache migration runs
// still has its in-window image carried to the new name.
func TestRenameMigratesInWindowImageAfterWriterClosesOrRestages(t *testing.T) {
	for _, tc := range []struct {
		name    string
		atGate  func(ctx context.Context, h fs.Handle) error
		wantDst string
	}{
		{
			name:    "closed",
			atGate:  func(ctx context.Context, h fs.Handle) error { return h.Release(ctx) },
			wantDst: "IN_WINDOW",
		},
		{
			name: "restaged",
			atGate: func(ctx context.Context, h fs.Handle) error {
				if err := h.Write(ctx, 0, []byte("RESTAGED_")); err != nil {
					return err
				}
				return h.Flush(ctx)
			},
			wantDst: "RESTAGED_",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			backend := testbackend.NewBackend()
			st := newRenameTestStack(t, backend)
			backend.Seed("/a", []byte("ORIGINAL"))
			res, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/a", Flags: uint32(syscall.O_RDWR)})
			if err != nil {
				t.Fatal(err)
			}
			gateErr := make(chan error, 1)
			var fired atomic.Bool
			gateFn := func(gate string) {
				if gate == "rename:cacheMigrate" && fired.CompareAndSwap(false, true) {
					gateErr <- tc.atGate(ctx, res.Handle)
				}
			}
			st.w.testGateHook.Store(&gateFn)
			defer st.w.testGateHook.Store(nil)

			_, err = st.w.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/a", Path2: "/b"}, func(ctx context.Context, op *fs.Op) (fs.Result, error) {
				if err := res.Handle.Write(ctx, 0, []byte("IN_WINDOW")); err != nil {
					return fs.Result{}, err
				}
				if err := res.Handle.Flush(ctx); err != nil {
					return fs.Result{}, err
				}
				return st.term.Do(ctx, op, nil)
			})
			if err != nil {
				t.Fatalf("rename failed: %v", err)
			}
			if gerr := <-gateErr; gerr != nil {
				t.Fatalf("gate action failed: %v", gerr)
			}
			if m, ok := st.cache.GetMeta("/a"); ok {
				t.Fatalf("moved writer's image stranded at /a: %+v", m)
			}
			if tc.name == "restaged" {
				if err := res.Handle.Release(ctx); err != nil {
					t.Fatalf("Release: %v", err)
				}
			}
			waitBackendData(t, backend, "/b", tc.wantDst)
			if n, ok := backend.Node("/a"); ok {
				t.Fatalf("old name resurrected: %+v", n)
			}
		})
	}
}

// A file created at the old name (O_CREAT) after the server moved the source
// is a replacement: it stays at /a with its own write and /b is untouched.
func TestRenameLeavesCreatedReplacementInPlace(t *testing.T) {
	ctx := context.Background()
	backend := testbackend.NewBackend()
	st := newRenameTestStack(t, backend)
	backend.Seed("/a", []byte("ORIGINAL"))
	var writer fs.Handle
	_, err := st.w.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/a", Path2: "/b"}, func(ctx context.Context, op *fs.Op) (fs.Result, error) {
		res, err := st.term.Do(ctx, op, nil)
		if err != nil {
			return res, err
		}
		opened, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/a", Flags: uint32(syscall.O_RDWR | syscall.O_CREAT), Mode: 0o644})
		if err != nil {
			return res, err
		}
		writer = opened.Handle
		if err := writer.Write(ctx, 0, []byte("CREATED_A")); err != nil {
			return res, err
		}
		return res, writer.Flush(ctx)
	})
	if err != nil {
		t.Fatalf("rename failed: %v", err)
	}
	bh := writebackHandleOf(writer)
	bh.mu.Lock()
	gotPath := bh.path
	bh.mu.Unlock()
	if gotPath != "/a" {
		t.Fatalf("created replacement moved to %q, want /a", gotPath)
	}
	if err := bh.DrainFlush(ctx); err != nil {
		t.Fatalf("DrainFlush: %v", err)
	}
	a, _ := backend.Node("/a")
	b, _ := backend.Node("/b")
	if string(a.Data) != "CREATED_A" || string(b.Data) != "ORIGINAL" {
		t.Fatalf("expected /a=CREATED_A /b=ORIGINAL; got /a=%q /b=%q", a.Data, b.Data)
	}
	if err := writer.Release(ctx); err != nil {
		t.Fatalf("Release: %v", err)
	}
}

// With the rename intent armed (a pre-rename handle on /a) and a replacement
// staging at /a during the RPC, the intent retires and a remount fences
// neither name.
func TestRenameIntentIgnoresStayingReplacementOnRemount(t *testing.T) {
	ctx := context.Background()
	backend := testbackend.NewBackend()
	st := newRenameTestStack(t, backend)
	backend.Seed("/a", []byte("ORIGINAL"))
	backend.Seed("/other", []byte("SEPARATE"))
	pre, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/a", Flags: uint32(syscall.O_RDWR)})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = pre.Handle.Release(ctx) }()
	var writer fs.Handle
	_, err = st.w.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/a", Path2: "/b"}, func(ctx context.Context, op *fs.Op) (fs.Result, error) {
		res, err := st.term.Do(ctx, op, nil)
		if err != nil {
			return res, err
		}
		if _, err := st.term.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/other", Path2: "/a"}, nil); err != nil {
			return res, err
		}
		opened, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/a", Flags: uint32(syscall.O_RDWR)})
		if err != nil {
			return res, err
		}
		writer = opened.Handle
		if err := writer.Write(ctx, 0, []byte("EDITED_A")); err != nil {
			return res, err
		}
		return res, writer.Flush(ctx)
	})
	if err != nil {
		t.Fatalf("rename failed: %v", err)
	}
	defer func() { _ = writer.Release(ctx) }()
	if m, ok := st.cache.GetMeta("/a"); !ok || m.Kind == staging.PendingConflict {
		t.Fatalf("expected replacement image kept at /a, got %+v (ok=%v)", m, ok)
	}
	if intents, _ := filepath.Glob(filepath.Join(st.cacheDir, "*.intent")); len(intents) != 0 {
		t.Fatalf("rename intent retained with a staying replacement: %v", intents)
	}
	remounted, err := staging.NewWriteBackCache(st.cacheDir)
	if err != nil {
		t.Fatal(err)
	}
	if m, ok := remounted.GetMeta("/a"); !ok || m.Kind == staging.PendingConflict || m.UncontainedFence {
		t.Fatalf("remount fenced the replacement at /a: %+v (ok=%v)", m, ok)
	}
	if m, ok := remounted.GetMeta("/b"); ok {
		t.Fatalf("remount installed a witness at /b: %+v", m)
	}
}

// A never-landed local file renamed over a target with a newer cached
// incumbent replaces it: the incumbent retires first, so the moved writer's
// in-window image survives at the target.
func TestLocalOnlyRenameRetiresTargetIncumbent(t *testing.T) {
	ctx := context.Background()
	backend := testbackend.NewBackend()
	var st renameTestStack
	var bh atomic.Pointer[bufferingHandle]
	var hookArmed atomic.Bool
	hookErr := make(chan error, 1)
	st = newRenameTestStack(t, http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		if req.Method == http.MethodHead && req.URL.Path != "" && hookArmed.CompareAndSwap(true, false) {
			h := bh.Load()
			err := h.Write(ctx, 0, []byte("LOCAL_NEW"))
			if err == nil {
				err = h.Flush(ctx)
			}
			if err == nil {
				err = st.cache.Put("/t", []byte("INCUMBENT"), 9, staging.PendingOverwrite)
			}
			hookErr <- err
		}
		backend.ServeHTTP(rw, req)
	}))
	res, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/n", Flags: uint32(syscall.O_RDWR | syscall.O_CREAT), Mode: 0o644})
	if err != nil {
		t.Fatal(err)
	}
	bh.Store(writebackHandleOf(res.Handle))
	hookArmed.Store(true)
	if _, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: "/n", Path2: "/t"}); err != nil {
		t.Fatalf("local-only rename failed: %v", err)
	}
	select {
	case herr := <-hookErr:
		if herr != nil {
			t.Fatalf("in-window stage failed: %v", herr)
		}
	default:
		t.Fatal("source stat never ran the in-window stage")
	}
	if m, ok := st.cache.GetMeta("/n"); ok {
		t.Fatalf("moved image stranded at /n: %+v", m)
	}
	if err := bh.Load().DrainFlush(ctx); err != nil {
		t.Fatalf("DrainFlush: %v", err)
	}
	waitBackendData(t, backend, "/t", "LOCAL_NEW")
	if n, ok := backend.Node("/n"); ok {
		t.Fatalf("old name resurrected: %+v", n)
	}
	if err := res.Handle.Release(ctx); err != nil {
		t.Fatalf("Release: %v", err)
	}
}

// Renaming a never-landed file onto its own name is a no-op: the target
// cleanup must not anonymize the source's own handle.
func TestLocalOnlyRenameToSameNameKeepsWriter(t *testing.T) {
	ctx := context.Background()
	backend := testbackend.NewBackend()
	ch, w, _ := newWriteCacheStack(t, PolicyWriteBack, backend)
	defer func() { _ = w.Stop(ctx) }()
	h := open(t, ch, "/self")
	if _, ok := backend.Node("/self"); ok {
		t.Fatal("expected a never-landed file")
	}
	if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: "/self", Path2: "/self"}); err != nil {
		t.Fatalf("self rename: %v", err)
	}
	if err := h.Write(ctx, 0, []byte("kept")); err != nil {
		t.Fatal(err)
	}
	if err := writebackHandleOf(h).DrainFlush(ctx); err != nil {
		t.Fatalf("DrainFlush: %v", err)
	}
	if err := h.Release(ctx); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if err := w.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	if n, ok := backend.Node("/self"); !ok || string(n.Data) != "kept" {
		t.Fatalf("self-renamed writer's data lost: node=%+v ok=%v", n, ok)
	}
}
