//go:build !windows

package fuse

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/inofs"
)

const bootstrapBody = `{"tenant":{"tenant_id":"d","status":"active","inline_threshold":1024,"max_upload_bytes":8192},
"capabilities":{"drive_id":"d","view":{"kind":"main"},"supported_views":["main"],"root_id":"root","base_root_path":"/"},
"root":{"node_id":"root","kind":"dir","mode":493},
"page":{"entries":[{"name":"hello","node_id":"n","kind":"file","attr":{"node_id":"n","kind":"file","mode":420,"size":5}}],"next_cursor":""},
"git_index_absent":true}`

func TestMountBootstrapExplicitFsyncSingleRequest(t *testing.T) {
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.Method == http.MethodHead && r.URL.Path == "/v1/fs"+client.GitWorkspaceIndexPath {
			http.NotFound(w, r)
			return
		}
		if r.URL.Path != "/v1/mounts:bootstrap" || r.Method != "POST" {
			t.Errorf("extra startup request %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write([]byte(bootstrapBody))
	}))
	defer srv.Close()
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	cfg := MountConfig{
		BootstrapMain: true, Exclusive: true, Server: srv.URL, APIKey: "test",
		MountPoint: t.TempDir(), CacheDir: t.TempDir(), RemoteRoot: "/",
		SyncMode: "strict", EnableGitWorkspaces: true,
		AttrTTL: time.Minute, DirTTL: time.Minute, EntryTTL: time.Minute,
	}
	mv, err := prepareMountView(t.Context(), cfg, client.New(srv.URL, "test"), "boot-actor")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = mv.close(context.Background()) }()
	if got := mv.switcher.current.syncMode; got != "strict" {
		t.Fatalf("explicit fsync selected %q, want strict", got)
	}
	if mv.switcher.cfg.initialBootstrap != nil {
		t.Fatal("snapshot leaked to runtime rebuild")
	}
	v2 := mv.switcher.current.runtimeFS().(*v2RuntimeFS)
	v2.Init2(t.Context())
	if err := v2.StartErr(); err != nil {
		t.Fatal(err)
	}
	if got := requests.Load(); got != 1 {
		t.Fatalf("startup requests=%d, want only bootstrap", got)
	}
	// Concurrent first lookups must share the deferred index check. A
	// confirmed miss then leaves the seeded listing and attributes usable.
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			attr, err := v2.git.Lookup(t.Context(), inofs.RootIno, "hello")
			if err != nil || attr.Size != 5 {
				t.Errorf("lookup=%+v err=%v", attr, err)
			}
		})
	}
	wg.Wait()
	entries, err := v2.git.ReadDir(t.Context(), inofs.RootIno)
	if err != nil || len(entries) != 1 || entries[0].Name != "hello" {
		t.Fatalf("listing=%+v err=%v", entries, err)
	}
	attr, err := v2.git.GetAttr(t.Context(), entries[0].Ino)
	if err != nil || attr.Size != 5 || requests.Load() != 2 {
		t.Fatalf("attr=%+v err=%v requests=%d", attr, err, requests.Load())
	}
}

func TestMountBootstrapAutoUsesHeadLatency(t *testing.T) {
	var heads atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/mounts:bootstrap":
			_, _ = w.Write([]byte(bootstrapBody))
		case r.Method == http.MethodHead && r.URL.Path == "/":
			heads.Add(1)
			// Delay the response after connection setup, past the 10 ms threshold.
			time.Sleep(25 * time.Millisecond)
			w.WriteHeader(http.StatusOK)
		default:
			t.Errorf("unexpected startup request %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	cfg := MountConfig{
		BootstrapMain: true, Exclusive: true, Server: srv.URL, APIKey: "test",
		MountPoint: t.TempDir(), CacheDir: t.TempDir(), RemoteRoot: "/", SyncMode: "auto",
	}
	mv, err := prepareMountView(t.Context(), cfg, client.New(srv.URL, "test"), "boot-auto")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = mv.close(context.Background()) }()
	if got := mv.switcher.current.syncMode; got != "interactive" || heads.Load() != 1 {
		t.Fatalf("mode=%q HEAD requests=%d, want interactive after one HEAD", got, heads.Load())
	}
}

func TestSyncModeForRTTThreshold(t *testing.T) {
	if got := syncModeForRTT(10 * time.Millisecond); got != "strict" {
		t.Errorf("10 ms selected %q, want strict", got)
	}
	if got := syncModeForRTT(10*time.Millisecond + time.Nanosecond); got != "interactive" {
		t.Errorf("above 10 ms selected %q, want interactive", got)
	}
}

func TestMountBootstrapStartupGates(t *testing.T) {
	for _, tc := range []struct {
		name   string
		code   int
		body   string
		exit   int
		legacy bool
	}{
		{"permission", 403, "", ExitStartupPermanent, false},
		{"migrated", 409, `{"error":"migrated","code":"TENANT_MIGRATED"}`, ExitStartupPermanent, false},
		{"unavailable", 503, "", ExitStartupTransient, false},
		{"old server migrated", 404, "404 page not found\n", ExitStartupPermanent, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var status atomic.Bool
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/v1/status" {
					status.Store(true)
					_, _ = w.Write([]byte(`{"status":"active","migration_state":"migrated"}`))
					return
				}
				w.WriteHeader(tc.code)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()
			cfg := MountConfig{Exclusive: true, SyncMode: "interactive", startup: newMountStartupState(false)}
			err := prepareMainBootstrap(t.Context(), &cfg, client.New(srv.URL, "test"), "/")
			requireMountExitCode(t, err, tc.exit)
			if status.Load() != tc.legacy || cfg.initialBootstrap != nil || cfg.SyncMode != "interactive" {
				t.Fatal("unexpected fallback, snapshot or sync mode")
			}
		})
	}
}
