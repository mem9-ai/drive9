package git

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/inofs"
)

func newDeferredGitFS(t *testing.T, mem inofs.Filesystem, handler http.HandlerFunc) *FS {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	g, err := New(mem, Config{
		Client:             client.New(srv.URL, ""),
		IndexAbsentAtMount: true,
		RescanInterval:     time.Hour,
		SyncPolicy:         "close-sync",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := g.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = g.Stop(context.Background()) })
	return g
}

func TestBootstrapUnreadableIndexUsesRegistry(t *testing.T) {
	for _, tc := range []struct {
		name       string
		registered bool
	}{
		{"malformed", false},
		{"oversized", true},
		{"timeout-empty", false},
		{"timeout-registered", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			mock, _ := newMockGitServer(t)
			mem := inofs.NewMemFS()
			repo, err := mem.Mkdir(ctx, inofs.RootIno, "repo", 0o755)
			if err != nil {
				t.Fatal(err)
			}
			if tc.registered {
				mock.addWorkspace(client.GitWorkspace{WorkspaceID: "ws", RootPath: "/repo"})
			}
			timeout := tc.name == "timeout-empty" || tc.name == "timeout-registered"
			var registryDown atomic.Bool
			registryDown.Store(!timeout)
			var indexReads atomic.Int32
			g := newDeferredGitFS(t, mem, func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/v1/fs" + client.GitWorkspaceIndexPath:
					if timeout {
						indexReads.Add(1)
						<-r.Context().Done()
						return
					}
					if tc.name == "oversized" {
						w.Header().Set("Content-Length", strconv.Itoa(client.MaxGitWorkspaceIndexBytes+1))
					} else if r.Method == http.MethodGet {
						_, _ = w.Write([]byte("{broken"))
					}
					return
				case "/v1/git-workspaces":
					if registryDown.Load() {
						http.Error(w, "registry unavailable", http.StatusForbidden)
						return
					}
				}
				mock.ServeHTTP(w, r)
			})
			g.recordDirPath(repo.Ino, "/repo")
			create := func() (inofs.Attr, inofs.File, error) {
				return g.Create(ctx, repo.Ino, "new", 0o644, uint32(os.O_CREATE|os.O_RDWR))
			}
			if timeout {
				// The index never responds. Reserve enough of the caller's
				// deadline to discover the registry and finish the write.
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, time.Second)
				defer cancel()
			} else {
				if _, _, err := create(); !errors.Is(err, inofs.ErrAgain) {
					t.Fatalf("create before list = %v, want EAGAIN", err)
				}
				registryDown.Store(false)
			}
			attr, fh, err := create()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := fh.WriteAt(ctx, 0, []byte("ok")); err != nil {
				t.Fatal(err)
			}
			if err := fh.Release(ctx); err != nil {
				t.Fatal(err)
			}
			if timeout && (indexReads.Load() != 1 || ctx.Err() != nil) {
				t.Fatalf("index attempts = %d, caller error = %v", indexReads.Load(), ctx.Err())
			}
			if IsGitIno(attr.Ino) != tc.registered || mock.listCalls.Load() != 1 {
				t.Fatalf("git inode = %v, registry calls = %d", IsGitIno(attr.Ino), mock.listCalls.Load())
			}
			_, err = mem.Lookup(ctx, repo.Ino, "new")
			if tc.registered {
				if !errors.Is(err, inofs.ErrNotFound) || string(mock.overlaySnapshot("ws")["new"].Content) != "ok" {
					t.Fatalf("workspace write missed the overlay, base lookup = %v", err)
				}
			} else if err != nil {
				t.Fatalf("empty registry blocked ordinary create: %v", err)
			}
		})
	}
}

func TestBootstrapPartialWorkspaceIsolation(t *testing.T) {
	for _, failed := range []string{"tree", "overlay"} {
		t.Run(failed, func(t *testing.T) {
			ctx := t.Context()
			mock, _ := newMockGitServer(t)
			mem := inofs.NewMemFS()
			dirs := make(map[string]uint64)
			const head = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
			for _, id := range []string{"bad", "good"} {
				dir, err := mem.Mkdir(ctx, inofs.RootIno, id, 0o755)
				if err != nil {
					t.Fatal(err)
				}
				dirs[id] = dir.Ino
				mock.addWorkspace(client.GitWorkspace{WorkspaceID: id, RootPath: "/" + id, HeadCommit: head})
				mock.setTree(id, head, []client.GitTreeNode{
					{Path: "tracked", Kind: "file", Mode: "100644", SizeBytes: 7, ObjectSHA: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"},
				})
			}
			const flags = uint32(os.O_CREATE | os.O_RDWR)
			_, plain, err := mem.Create(ctx, inofs.RootIno, "plain", 0o644, flags)
			if err != nil {
				t.Fatal(err)
			}
			if err := plain.Release(ctx); err != nil {
				t.Fatal(err)
			}
			var failures atomic.Int32
			var recovered atomic.Bool
			g := newDeferredGitFS(t, mem, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/v1/git-workspaces/bad/"+failed && !recovered.Load() {
					failures.Add(1)
					http.Error(w, "unavailable", http.StatusForbidden)
					return
				}
				mock.ServeHTTP(w, r)
			})
			for name, ino := range dirs {
				g.recordDirPath(ino, "/"+name)
			}
			var invalidated atomic.Bool
			unsubscribe := g.Subscribe(func(ev inofs.CacheEvent) {
				if ev.Kind == inofs.EventEntryChanged && ev.ParentIno == dirs["good"] && ev.Name == "tracked" && ev.KernelInvalidate {
					invalidated.Store(true)
				}
			})
			defer unsubscribe()
			if _, err := g.Lookup(ctx, inofs.RootIno, "plain"); err != nil {
				t.Fatal(err)
			}
			if failures.Load() != 0 || mock.listCalls.Load() != 1 {
				t.Fatal("first ordinary lookup should load the registry without workspace metadata")
			}
			if _, err := g.ReadDir(ctx, dirs["bad"]); !errors.Is(err, inofs.ErrAgain) {
				t.Fatalf("first incomplete listing = %v", err)
			}
			if _, err := g.ReadDirPage(ctx, inofs.RootIno, "", 20); err != nil {
				t.Fatal(err)
			}
			if err := g.Rename(ctx, inofs.RootIno, "plain", inofs.RootIno, "moved", 0); err != nil {
				t.Fatal(err)
			}
			if attr, err := g.Lookup(ctx, dirs["good"], "tracked"); err != nil || !IsGitIno(attr.Ino) {
				t.Fatalf("healthy lookup = %+v, %v", attr, err)
			}
			if !invalidated.Load() {
				t.Error("missing invalidation for child discovered on first workspace lookup")
			}
			if failures.Load() != 1 || mock.listCalls.Load() != 1 {
				t.Fatalf("unrelated activity retried discovery: failures=%d lists=%d", failures.Load(), mock.listCalls.Load())
			}
			if _, err := g.ReadDir(ctx, dirs["bad"]); !errors.Is(err, inofs.ErrAgain) {
				t.Fatalf("incomplete listing = %v", err)
			}
			if err := g.Rename(ctx, inofs.RootIno, "moved", dirs["bad"], "dest", 0); !errors.Is(err, inofs.ErrAgain) {
				t.Fatalf("rename into incomplete workspace = %v", err)
			}
			if _, _, err := g.Create(ctx, dirs["bad"], "new", 0o644, flags); !errors.Is(err, inofs.ErrAgain) {
				t.Fatalf("incomplete create = %v", err)
			}
			if _, err := mem.Lookup(ctx, dirs["bad"], "new"); !errors.Is(err, inofs.ErrNotFound) {
				t.Fatalf("incomplete create reached base: %v", err)
			}
			recovered.Store(true)
			if attr, err := g.Lookup(ctx, dirs["bad"], "tracked"); err != nil || !IsGitIno(attr.Ino) {
				t.Fatalf("recovered lookup = %+v, %v", attr, err)
			}
			if mock.listCalls.Load() != 1 || g.bootstrapState.Load() != bootstrapReady {
				t.Fatalf("recovery lists=%d state=%d", mock.listCalls.Load(), g.bootstrapState.Load())
			}
		})
	}
}

func TestBootstrapWaiterCancellation(t *testing.T) {
	for _, stage := range []string{"index", "partial"} {
		t.Run(stage, func(t *testing.T) {
			ctx := t.Context()
			mock, _ := newMockGitServer(t)
			mock.addWorkspace(client.GitWorkspace{WorkspaceID: "ws", RootPath: "/repo"})
			blocked := make(chan struct{})
			release := make(chan struct{})
			var calls atomic.Int32
			g := newDeferredGitFS(t, inofs.NewMemFS(), func(w http.ResponseWriter, r *http.Request) {
				index := r.URL.Path == "/v1/fs"+client.GitWorkspaceIndexPath && r.Method == http.MethodHead
				overlay := r.URL.Path == "/v1/git-workspaces/ws/overlay"
				if (stage == "index" && index) || (stage == "partial" && overlay) {
					n := calls.Add(1)
					if stage == "partial" && n == 1 {
						http.Error(w, "overlay unavailable", http.StatusForbidden)
						return
					}
					select {
					case blocked <- struct{}{}:
						<-release
					case <-release:
					}
				}
				mock.ServeHTTP(w, r)
			})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			lookup := func(ctx context.Context) error {
				_, err := g.Lookup(ctx, inofs.RootIno, "repo")
				return err
			}
			if stage == "partial" {
				if err := lookup(ctx); !errors.Is(err, inofs.ErrAgain) {
					t.Fatalf("initial lookup = %v, want EAGAIN", err)
				}
			}
			owner := make(chan error, 1)
			go func() { owner <- lookup(ctx) }()
			select {
			case <-blocked:
			case err := <-owner:
				t.Fatalf("owner returned before probe: %v", err)
			case <-time.After(3 * time.Second):
				t.Fatal("owner did not reach probe")
			}

			// The owner still holds the discovery lock when the waiter expires.
			waiterCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
			defer cancel()
			waiter := make(chan error, 1)
			go func() { waiter <- lookup(waiterCtx) }()
			select {
			case err := <-waiter:
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("waiter returned %v, want deadline exceeded", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("expired lookup waited for the owner to release discovery")
			}
			unblock()
			if err := <-owner; err != nil {
				t.Fatalf("owner lookup after cancellation: %v", err)
			}
		})
	}
}

func TestBootstrapStalledWorkspace(t *testing.T) {
	for _, stage := range []string{"overlay", "tree"} {
		t.Run(stage, func(t *testing.T) {
			ctx := t.Context()
			mock, _ := newMockGitServer(t)
			mem := inofs.NewMemFS()
			if _, err := mem.Mkdir(ctx, inofs.RootIno, "plain", 0o755); err != nil {
				t.Fatal(err)
			}
			const head = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
			for _, id := range []string{"slow", "healthy"} {
				mock.addWorkspace(client.GitWorkspace{WorkspaceID: id, RootPath: "/" + id, HeadCommit: head})
			}
			blocked := make(chan struct{})
			release := make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			g := newDeferredGitFS(t, mem, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/v1/git-workspaces/slow/"+stage {
					select {
					case blocked <- struct{}{}:
						<-release
					case <-release:
					}
				}
				mock.ServeHTTP(w, r)
			})
			lookup := func(name string) <-chan error {
				done := make(chan error, 1)
				go func() {
					attr, err := g.Lookup(ctx, inofs.RootIno, name)
					if err == nil && IsGitIno(attr.Ino) != (name != "plain") {
						err = errors.New("unexpected lookup routing")
					}
					done <- err
				}()
				return done
			}
			owner := lookup("slow")
			select {
			case <-blocked:
			case err := <-owner:
				t.Fatalf("slow workspace lookup returned before probe: %v", err)
			case <-time.After(3 * time.Second):
				t.Fatal("workspace metadata request did not start")
			}
			for _, name := range []string{"plain", "healthy"} {
				select {
				case err := <-lookup(name):
					if err != nil {
						t.Fatalf("%s lookup: %v", name, err)
					}
				case <-time.After(2 * time.Second):
					t.Fatalf("%s lookup waited for the slow workspace", name)
				}
			}
			unblock()
			if err := <-owner; err != nil {
				t.Fatalf("slow workspace after release: %v", err)
			}
			if mock.listCalls.Load() != 1 {
				t.Fatalf("registry calls = %d, want 1", mock.listCalls.Load())
			}
		})
	}
}
