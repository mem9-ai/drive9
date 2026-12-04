package writeback

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/internal/testbackend"
	"github.com/mem9-ai/drive9/pkg/extensions/core"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/dircache"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
)

func TestLookupDuringPendingOverwriteLandingPreservesCommittedSizeAndRev(t *testing.T) {
	backend := testbackend.NewBackend()
	backend.Seed("/config.lock", []byte{})

	headObservedPrePut := make(chan struct{})
	allowHeadReturn := make(chan struct{})
	var headOnce sync.Once
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		backend.ServeHTTP(rw, r)
		if r.Method == http.MethodHead && r.URL.Path == "/v1/fs/config.lock" {
			headOnce.Do(func() {
				close(headObservedPrePut)
				<-allowHeadReturn
			})
		}
	}))
	t.Cleanup(server.Close)
	t.Cleanup(func() {
		select {
		case <-allowHeadReturn:
		default:
			close(allowHeadReturn)
		}
	})

	cache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const payload = "[core]\n\trepositoryformatversion = 0\n"
	if err := cache.PutWithBaseRevAndMode("/config.lock", []byte(payload), int64(len(payload)), staging.PendingOverwrite, 1, 0, false); err != nil {
		t.Fatal(err)
	}

	cl := newTestClient(server.URL)
	w, err := New(Options{Client: cl, Policy: PolicyWriteBack, WriteCache: cache})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Stop(context.Background()) })

	type lookupOutcome struct {
		res fs.Result
		err error
	}
	lookupCh := make(chan lookupOutcome, 1)
	go func() {
		res, lerr := w.Do(context.Background(), &fs.Op{Kind: fs.OpLookup, Path: "/config.lock"}, func(ctx context.Context, op *fs.Op) (fs.Result, error) {
			st, serr := cl.StatCtx(ctx, op.Path)
			if serr != nil {
				return fs.Result{}, serr
			}
			return fs.Result{Attr: &fs.Attr{Kind: fs.KindFile, Mode: st.Mode & 0o7777, Size: st.Size, Rev: st.Revision}}, nil
		})
		lookupCh <- lookupOutcome{res: res, err: lerr}
	}()

	select {
	case <-headObservedPrePut:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Lookup HEAD against pre-PUT remote row")
	}

	if err := w.uploader.UploadSync(context.Background(), "/config.lock"); err != nil {
		t.Fatalf("UploadSync failed: %v", err)
	}
	if cache.HasMeta("/config.lock") {
		t.Fatal("expected UploadSync to retire /config.lock from wbCache")
	}

	node, ok := backend.Node("/config.lock")
	if !ok || node.Rev <= 1 {
		t.Fatalf("remote /config.lock = %+v (ok=%v), want committed rev > 1", node, ok)
	}

	close(allowHeadReturn)

	select {
	case out := <-lookupCh:
		if out.err != nil {
			t.Fatalf("OpLookup failed: %v", out.err)
		}
		if out.res.Attr == nil || out.res.Attr.Size != int64(len(payload)) || out.res.Attr.Rev != node.Rev {
			t.Fatalf("OpLookup attr = %+v, want Size=%d Rev=%d", out.res.Attr, len(payload), node.Rev)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for OpLookup completion")
	}

	t.Run("foreign-same-path-replacement-preserves-replacement-attr", func(t *testing.T) {
		for _, opKind := range []fs.OpKind{fs.OpLookup, fs.OpGetAttr} {
			backend := testbackend.NewBackend()
			backend.Seed("/f", []byte{})
			backend.Seed("/b", []byte("b"))

			headEntered := make(chan struct{})
			allowHeadReturn := make(chan struct{})
			var hooked atomic.Bool
			server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodHead && r.URL.Path == "/v1/fs/f" && hooked.CompareAndSwap(false, true) {
					close(headEntered)
					<-allowHeadReturn
				}
				backend.ServeHTTP(rw, r)
			}))
			t.Cleanup(server.Close)
			t.Cleanup(func() {
				select {
				case <-allowHeadReturn:
				default:
					close(allowHeadReturn)
				}
			})

			cache, err := staging.NewWriteBackCache(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			const fileA = "[core]\n\trepositoryformatversion = 0\n"
			if err := cache.PutWithBaseRevAndMode("/f", []byte(fileA), int64(len(fileA)), staging.PendingOverwrite, 1, 0, false); err != nil {
				t.Fatal(err)
			}

			cl := newTestClient(server.URL)
			w, err := New(Options{Client: cl, Policy: PolicyWriteBack, WriteCache: cache})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = w.Stop(context.Background()) })

			type statOut struct {
				res fs.Result
				err error
			}
			outCh := make(chan statOut, 1)
			go func() {
				res, serr := w.Do(context.Background(), &fs.Op{Kind: opKind, Path: "/f"}, func(ctx context.Context, op *fs.Op) (fs.Result, error) {
					st, rerr := cl.StatCtx(ctx, op.Path)
					if rerr != nil {
						return fs.Result{}, rerr
					}
					return fs.Result{Attr: &fs.Attr{Kind: fs.KindFile, Mode: st.Mode & 0o7777, Size: st.Size, Rev: st.Revision, ResourceID: st.ResourceID}}, nil
				})
				outCh <- statOut{res: res, err: serr}
			}()

			select {
			case <-headEntered:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for first HEAD")
			}

			// File A finishes uploading (populating w.landed["/f"] = {size: 36, rev: 10}),
			// and then another client renames 1-byte File B (rev = 1) onto "/f".
			if err := w.uploader.UploadSync(context.Background(), "/f"); err != nil {
				t.Fatalf("UploadSync A failed: %v", err)
			}
			stA, err := cl.StatCtx(context.Background(), "/f")
			if err != nil {
				t.Fatalf("StatCtx A failed: %v", err)
			}
			if err := cl.RenameCtx(context.Background(), "/b", "/f"); err != nil {
				t.Fatalf("foreign RenameCtx(/b -> /f) failed: %v", err)
			}
			stB, err := cl.StatCtx(context.Background(), "/f")
			if err != nil || stB.Revision != 1 || stB.Size != 1 || stB.ResourceID == "" || stB.ResourceID == stA.ResourceID {
				t.Fatalf("replaced stB = %+v (err=%v, stA=%+v), want 1 byte rev=1 distinct ResourceID", stB, err, stA)
			}

			close(allowHeadReturn)

			select {
			case out := <-outCh:
				if out.err != nil {
					t.Fatalf("%v failed: %v", opKind, out.err)
				}
				if out.res.Attr == nil || out.res.Attr.Size != 1 || out.res.Attr.Rev != 1 || out.res.Attr.ResourceID != stB.ResourceID {
					t.Fatalf("%v attr = %+v, want Size=1 Rev=1 ResourceID=%q", opKind, out.res.Attr, stB.ResourceID)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for stat completion")
			}
		}
	})

	t.Run("refetch-propagates-error-and-rejects-nil-attr", func(t *testing.T) {
		for _, opKind := range []fs.OpKind{fs.OpLookup, fs.OpGetAttr} {
			for _, refetchErr := range []error{fs.ErrNotFound, syscall.EIO, nil} {
				cache, err := staging.NewWriteBackCache(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				if err := cache.PutWithBaseRev("/f", []byte("landed"), 6, staging.PendingOverwrite, 1); err != nil {
					t.Fatal(err)
				}
				w := &Writeback{opts: Options{Client: newTestClient("http://127.0.0.1:1"), Policy: PolicyCloseSync}, wbCache: cache}
				w.landed = map[string]landedInfo{"/f": {rev: 10, size: 6, at: time.Now()}}
				calls := 0
				res, gotErr := w.Do(context.Background(), &fs.Op{Kind: opKind, Path: "/f"}, func(context.Context, *fs.Op) (fs.Result, error) {
					calls++
					if calls == 1 {
						cache.Remove("/f")
						return fs.Result{Attr: &fs.Attr{Kind: fs.KindFile, Mode: 0o644, Size: 0, Rev: 0}}, nil
					}
					if refetchErr == nil {
						return fs.Result{}, nil
					}
					return fs.Result{}, refetchErr
				})
				if calls != 2 {
					t.Fatalf("%v calls = %d, want 2", opKind, calls)
				}
				wantErr := refetchErr
				if wantErr == nil {
					wantErr = syscall.EIO
				}
				if !errors.Is(gotErr, wantErr) {
					t.Fatalf("%v refetch err = %v (attr=%+v), want %v", opKind, gotErr, res.Attr, wantErr)
				}
			}
		}
	})

	t.Run("retire-during-post-stat-inode-probe-refetches-committed-attr", func(t *testing.T) {
		for _, opKind := range []fs.OpKind{fs.OpLookup, fs.OpGetAttr} {
			backend := testbackend.NewBackend()
			backend.Seed("/config.lock", []byte{})

			probeEntered := make(chan struct{})
			allowProbeResume := make(chan struct{})
			gate := &gatedInodeTable{entered: probeEntered, resume: allowProbeResume}
			server := httptest.NewServer(backend)
			t.Cleanup(server.Close)
			t.Cleanup(func() {
				select {
				case <-allowProbeResume:
				default:
					close(allowProbeResume)
				}
			})

			cache, err := staging.NewWriteBackCache(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			const payload = "[core]\n\trepositoryformatversion = 0\n"
			if err := cache.PutWithBaseRevAndMode("/config.lock", []byte(payload), int64(len(payload)), staging.PendingOverwrite, 1, 0, false); err != nil {
				t.Fatal(err)
			}

			cl := newTestClient(server.URL)
			w, err := New(Options{Client: cl, Policy: PolicyWriteBack, WriteCache: cache})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = w.Stop(context.Background()) })
			w.SetInodeTable(gate)

			var armOnce sync.Once
			type statOut struct {
				res fs.Result
				err error
			}
			outCh := make(chan statOut, 1)
			go func() {
				res, serr := w.Do(context.Background(), &fs.Op{Kind: opKind, Path: "/config.lock"}, func(ctx context.Context, op *fs.Op) (fs.Result, error) {
					st, rerr := cl.StatCtx(ctx, op.Path)
					if rerr != nil {
						return fs.Result{}, rerr
					}
					armOnce.Do(func() { gate.armed.Store(true) })
					return fs.Result{Attr: &fs.Attr{Kind: fs.KindFile, Mode: st.Mode & 0o7777, Size: st.Size, Rev: st.Revision, ResourceID: st.ResourceID}}, nil
				})
				outCh <- statOut{res: res, err: serr}
			}()

			select {
			case <-probeEntered:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for post-stat inode probe")
			}

			if err := w.uploader.UploadSync(context.Background(), "/config.lock"); err != nil {
				t.Fatalf("UploadSync failed: %v", err)
			}
			node, ok := backend.Node("/config.lock")
			if !ok || node.Rev <= 1 {
				t.Fatalf("remote /config.lock = %+v (ok=%v), want committed rev > 1", node, ok)
			}

			close(allowProbeResume)

			select {
			case out := <-outCh:
				if out.err != nil {
					t.Fatalf("%v failed: %v", opKind, out.err)
				}
				if out.res.Attr == nil || out.res.Attr.Size != int64(len(payload)) || out.res.Attr.Rev != node.Rev {
					t.Fatalf("%v attr = %+v, want Size=%d Rev=%d", opKind, out.res.Attr, len(payload), node.Rev)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for stat completion")
			}
		}
	})
}

type gatedInodeTable struct {
	fakeInodeTable
	armed           atomic.Bool
	entered, resume chan struct{}
}

func (g *gatedInodeTable) Ino(p string) (uint64, bool) {
	if g.armed.CompareAndSwap(true, false) {
		close(g.entered)
		<-g.resume
	}
	return g.fakeInodeTable.Ino(p)
}

func TestLookupConcurrentPendingRetireRefreshesPopulatedCoreDirCache(t *testing.T) {
	for _, opKind := range []fs.OpKind{fs.OpLookup, fs.OpGetAttr} {
		backend := testbackend.NewBackend()
		backend.Seed("/regular.txt", []byte{})

		probeEntered := make(chan struct{})
		allowProbeResume := make(chan struct{})
		gate := &gatedInodeTable{entered: probeEntered, resume: allowProbeResume}
		var headCalls atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodHead && r.URL.Path == "/v1/fs/regular.txt" {
				headCalls.Add(1)
			}
			backend.ServeHTTP(rw, r)
		}))
		t.Cleanup(server.Close)
		t.Cleanup(func() {
			select {
			case <-allowProbeResume:
			default:
				close(allowProbeResume)
			}
		})

		cache, err := staging.NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		const payload = "committed-contents"
		if err := cache.PutWithBaseRevAndMode("/regular.txt", []byte(payload), int64(len(payload)), staging.PendingOverwrite, 1, 0, false); err != nil {
			t.Fatal(err)
		}

		cl := newTestClient(server.URL)
		w, err := New(Options{Client: cl, Policy: PolicyWriteBack, WriteCache: cache})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = w.Stop(context.Background()) })
		w.SetInodeTable(gate)

		term, err := core.New(cl, core.Options{TrustLocalEvents: true})
		if err != nil {
			t.Fatal(err)
		}
		dc := dircache.NewNamespaceCache(5*time.Minute, 5*time.Minute, 0)
		dc.Upsert("/", fs.DirEntryInfo{Name: "regular.txt", Size: 0, Rev: 1, Mode: 0o644, HasMode: true})
		term.Attach(dc)

		var armOnce sync.Once
		armPostStat := fs.HandlerFunc(func(ctx context.Context, op *fs.Op, next fs.Next) (fs.Result, error) {
			res, err := next(ctx, op)
			armOnce.Do(func() { gate.armed.Store(true) })
			return res, err
		})
		chain, err := fs.NewChain(w, armPostStat, term)
		if err != nil {
			t.Fatal(err)
		}

		type statOut struct {
			res fs.Result
			err error
		}
		outCh := make(chan statOut, 1)
		go func() {
			res, serr := chain.Dispatch(context.Background(), &fs.Op{Kind: opKind, Path: "/regular.txt"})
			outCh <- statOut{res: res, err: serr}
		}()

		select {
		case <-probeEntered:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for post-next() inode probe")
		}
		if gotHeads := headCalls.Load(); gotHeads != 0 {
			t.Fatalf("expected initial stat to hit DirCache without remote HEAD, got %d HEADs", gotHeads)
		}

		if err := w.uploader.UploadSync(context.Background(), "/regular.txt"); err != nil {
			t.Fatalf("UploadSync failed: %v", err)
		}
		node, ok := backend.Node("/regular.txt")
		if !ok || node.Rev <= 1 {
			t.Fatalf("remote /regular.txt = %+v (ok=%v), want committed rev > 1", node, ok)
		}

		close(allowProbeResume)

		select {
		case out := <-outCh:
			if out.err != nil {
				t.Fatalf("%v failed: %v", opKind, out.err)
			}
			if out.res.Attr == nil || out.res.Attr.Size != int64(len(payload)) || out.res.Attr.Rev != node.Rev {
				t.Fatalf("%v attr = %+v, want Size=%d Rev=%d", opKind, out.res.Attr, len(payload), node.Rev)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for stat completion")
		}
		if gotHeads := headCalls.Load(); gotHeads != 1 {
			t.Fatalf("expected BypassNamespaceCache refetch to issue 1 remote HEAD, got %d", gotHeads)
		}
		item, kind := dc.LookupNamespace("/", "regular.txt")
		if kind != fs.LookupPositive || item.Size != int64(len(payload)) || item.Rev != node.Rev {
			t.Fatalf("DirCache after BypassNamespaceCache refetch = (%+v, %v), want Size=%d Rev=%d", item, kind, len(payload), node.Rev)
		}
	}
}
