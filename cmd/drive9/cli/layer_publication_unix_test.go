//go:build !windows

package cli

import (
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/mountcontrol"
	"github.com/mem9-ai/drive9/pkg/mountstate"
)

func TestPublishedLayerCLI(t *testing.T) {
	t.Setenv(mountstate.StagingPublishedOpenEnv, "")
	const (
		l1   = "layer_01arz3ndektsv4rrffq69g5fav"
		l2   = "layer_01arz3ndektsv4rrffq69g5faw"
		path = "/deps/go #1"
	)

	var mu sync.Mutex
	bindings := map[string]string{}
	var refreshes atomic.Int32
	var failRefresh atomic.Bool
	dir, err := os.MkdirTemp("/tmp", "d9-binding-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	t.Setenv("XDG_RUNTIME_DIR", dir)

	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tenant := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.URL.Path == "/v1/status":
			_ = json.NewEncoder(w).Encode(map[string]string{"tenant_id": tenant})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/layers/"+l1+"/publish" && tenant == "A":
			body, _ := io.ReadAll(r.Body)
			if len(body) != 0 {
				t.Errorf("publish sent request body %q", body)
			}
			_ = json.NewEncoder(w).Encode(client.LayerPublication{LayerID: l1, BaseRootPath: "/toolchains/go", ReadOnly: true})
		case r.URL.Path == "/v1/layer-bindings"+path && (tenant == "B" || tenant == "C"):
			etag := `"current-` + bindings[tenant] + `"`
			switch r.Method {
			case http.MethodPut:
				var wire map[string]json.RawMessage
				if err := json.NewDecoder(r.Body).Decode(&wire); err != nil {
					t.Errorf("decode bind: %v", err)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				if e, ok := wire["expected_layer_id"]; !ok || (bindings[tenant] == "" && string(e) != "null") {
					t.Errorf("bad binding expectation: %s", e)
				}
				var next, expected string
				_ = json.Unmarshal(wire["layer_id"], &next)
				_ = json.Unmarshal(wire["expected_layer_id"], &expected)
				if bindings[tenant] != next && bindings[tenant] != expected {
					w.WriteHeader(http.StatusConflict)
					return
				}
				bindings[tenant] = next
			case http.MethodGet:
				if bindings[tenant] == "" {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				w.Header().Set("ETag", etag)
			case http.MethodDelete:
				if v := r.Header.Get("If-Match"); v != "" && v != etag {
					w.WriteHeader(http.StatusPreconditionFailed)
					return
				}
				delete(bindings, tenant)
				w.WriteHeader(http.StatusNoContent)
				return
			}
			_ = json.NewEncoder(w).Encode(client.LayerBinding{Path: path, LayerID: bindings[tenant]})
		default:
			t.Errorf("unexpected Drive9 request %s %s for %s", r.Method, r.URL, tenant)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer s.Close()

	scope := mountcontrol.BindingRefreshScope{Endpoint: mountcontrol.BindingRefreshEndpoint(s.URL), Path: path}
	for _, tenant := range []string{"B", "C"} {
		socket := mountstate.ControlSocketPath(filepath.Join(dir, tenant))
		serveBindingFixture(t, socket, func(conn net.Conn) {
			decoder, encoder := json.NewDecoder(conn), json.NewEncoder(conn)
			var probe mountcontrol.BindingRefreshProbe
			if err := decoder.Decode(&probe); err != nil || probe.Version != mountcontrol.BindingRefreshV1 || probe.BindingRefreshScope != scope {
				t.Errorf("unexpected binding probe %+v, %v", probe, err)
				return
			}
			_ = encoder.Encode(mountcontrol.BindingRefreshCapability{Version: mountcontrol.BindingRefreshV1, TenantID: tenant})
			var req struct {
				mountcontrol.DrainRequest
				mountcontrol.BindingRefreshRequest
			}
			if err := decoder.Decode(&req); err != nil {
				if !errors.Is(err, io.EOF) {
					t.Errorf("decode refresh: %v", err)
				}
				return
			}
			if req.Op != mountcontrol.OpBindingRefresh || req.BindingRefreshScope != scope || req.TenantID != tenant {
				t.Errorf("unexpected refresh %+v for mount %s", req, tenant)
			}
			refreshes.Add(1)
			resp := mountcontrol.StatusResponse{OK: !failRefresh.Load()}
			if !resp.OK {
				resp.Error = "kernel notification failed"
			}
			_ = encoder.Encode(resp)
		})
	}

	a, b, c := client.New(s.URL, "A"), client.New(s.URL, "B"), client.New(s.URL, "C")
	run := func(c *client.Client, args ...string) (string, error) {
		t.Helper()
		return captureStdoutE(t, func() error { return Layer(c, args) })
	}
	if out, err := run(a, "publish", l1); err != nil || strings.TrimSpace(out) != l1 {
		t.Fatalf("publish = %q, %v", out, err)
	}
	for _, c := range []*client.Client{b, c} {
		if _, err := run(c, "bind", l1, ":"+path); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := run(c, "bind", l2, ":"+path); !errors.Is(err, client.ErrConflict) || refreshes.Load() != 2 {
		t.Fatalf("conflicting bind = %v, refreshes = %d", err, refreshes.Load())
	}
	if _, err := run(c, "bind", "--expected-layer-id", l1, l2, ":"+path); err != nil {
		t.Fatal(err)
	}
	for _, want := range []struct {
		c  *client.Client
		id string
	}{{b, l1}, {c, l2}} {
		out, err := run(want.c, "binding", "--json", ":"+path)
		var got client.LayerBinding
		if err != nil || json.Unmarshal([]byte(out), &got) != nil || got.LayerID != want.id || got.ETag != `"current-`+want.id+`"` {
			t.Fatalf("binding = %q, %v", out, err)
		}
	}
	var status *client.StatusError
	if _, err := run(c, "unbind", "--if-match", `"stale"`, ":"+path); !errors.As(err, &status) || status.StatusCode != http.StatusPreconditionFailed || refreshes.Load() != 3 {
		t.Fatalf("stale unbind = %v, refreshes = %d", err, refreshes.Load())
	}
	failRefresh.Store(true)
	if _, err := run(c, "unbind", "--if-match", `"current-`+l2+`"`, ":"+path); err == nil || !strings.Contains(err.Error(), "committed on server") || !strings.Contains(err.Error(), "kernel notification failed") {
		t.Fatalf("unbind should distinguish committed HTTP change and refresh failure: %v", err)
	}
	if _, err := run(c, "binding", ":"+path); !client.IsNotFound(err) {
		t.Fatalf("unbound path lookup = %v", err)
	}
}

func TestPublishedLayerCLIReportsUnsupportedRefreshOnlyForMatchingLegacyMount(t *testing.T) {
	const (
		layerID = "layer_01arz3ndektsv4rrffq69g5fav"
		path    = "/deps/go"
	)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/v1/status":
			key := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
			tenant := strings.TrimSuffix(key, "-alternate")
			_ = json.NewEncoder(w).Encode(map[string]string{"tenant_id": tenant})
		case r.Method == http.MethodPut && r.URL.Path == "/v1/layer-bindings"+path:
			_ = json.NewEncoder(w).Encode(client.LayerBinding{Path: path, LayerID: layerID})
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer s.Close()

	tests := []struct {
		name, key, root, server, explicitLayer string
		missing, staleSocket, wantFail         bool
		staging                                bool
		replacedPeer                           bool
		otherRuntime                           bool
	}{
		{name: "unidentified mount"},
		{name: "unrelated tenant", key: "B", root: "/"},
		{name: "same tenant at unrelated endpoint", key: "C", root: "/", server: "https://other.drive9.invalid"},
		{name: "unrelated remote root", key: "C", root: "/deps/gopher"},
		{name: "same credential", key: "C", root: "/", wantFail: true},
		{name: "alternate credential", key: "C-alternate", root: path + "/bin", wantFail: true},
		{name: "matching mount without a control socket", key: "C", root: "/", missing: true, wantFail: true},
		{name: "explicit layer with missing socket in default mode", key: "C", root: "/", explicitLayer: layerID, missing: true},
		{name: "explicit layer with stale socket in default mode", key: "C", root: "/", explicitLayer: layerID, staleSocket: true},
		{name: "explicit layer with missing socket in staging mode", key: "C", root: "/", explicitLayer: layerID, missing: true, staging: true},
		{name: "explicit layer with stale socket in staging mode", key: "C", root: "/", explicitLayer: layerID, staleSocket: true, staging: true},
		{name: "same registered scope but different socket peer", key: "C", root: "/", replacedPeer: true},
		{name: "matching mount in another private runtime directory", key: "C", root: "/", otherRuntime: true, wantFail: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mode := ""
			if tt.staging {
				mode = "1"
			}
			t.Setenv(mountstate.StagingPublishedOpenEnv, mode)
			dir, err := os.MkdirTemp("/tmp", "d9-legacy-")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.RemoveAll(dir) })
			t.Setenv("TMPDIR", dir)
			t.Setenv("XDG_RUNTIME_DIR", dir)
			mountPoint := filepath.Join(dir, "mnt")
			socket := mountstate.ControlSocketPath(mountPoint)
			if tt.key != "" {
				server := tt.server
				if server == "" {
					server = s.URL
				}
				pid := os.Getpid()
				if tt.replacedPeer {
					pid = os.Getppid()
				}
				creation, err := mountstate.ProcessCreationTime(pid)
				if err != nil {
					t.Fatalf("read fixture process %d identity: %v", pid, err)
				}
				pidFile, err := mountstate.WriteProcessState(mountPoint, mountstate.ProcessState{
					PID: pid, CreationTime: creation, MountKind: mountstate.MountKindFUSE, MountPoint: mountPoint,
					RemoteRoot: tt.root, Server: server, APIKey: tt.key, ControlSocket: socket,
					LayerID: tt.explicitLayer,
				})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = os.Remove(pidFile) })
				states, err := mountstate.ListLiveMountProcessStates()
				if err != nil {
					t.Fatal(err)
				}
				found := false
				for _, state := range states {
					if state.MountPoint == mountPoint && state.WorkerProcessID == pid {
						found = state.WorkerStillLive()
					}
				}
				if !found {
					t.Fatalf("fixture registration for process %d (start %d) was not discovered", pid, creation)
				}
			}
			if tt.staleSocket {
				leaveStaleBindingSocket(t, socket)
			} else if !tt.missing {
				serveBindingFixture(t, socket, func(conn net.Conn) {
					// The first drain-only daemon had no Op field at all.
					var legacy struct {
						TimeoutMS int64 `json:"timeout_ms"`
					}
					var mismatch *json.UnmarshalTypeError
					if err := json.NewDecoder(conn).Decode(&legacy); !errors.As(err, &mismatch) || mismatch.Field != "timeout_ms" {
						t.Errorf("legacy daemon could have drained: %+v, %v", legacy, err)
					}
					_ = json.NewEncoder(conn).Encode(mountcontrol.DrainResponse{MountPoint: mountPoint, ErrorKind: "bad_request"})
				})
			}
			if tt.otherRuntime {
				other := filepath.Join(dir, "other-runtime")
				if err := os.Mkdir(other, 0o700); err != nil {
					t.Fatal(err)
				}
				t.Setenv("XDG_RUNTIME_DIR", other)
			}

			_, err = captureStdoutE(t, func() error {
				return Layer(client.New(s.URL, "C"), []string{"bind", layerID, ":" + path})
			})
			if tt.wantFail {
				detail := "did not negotiate binding refresh"
				if tt.missing {
					detail = "control socket unavailable"
				}
				if err == nil || !strings.Contains(err.Error(), "committed on server") ||
					!strings.Contains(err.Error(), detail) {
					t.Fatalf("bind with matching legacy mount = %v", err)
				}
			} else if err != nil {
				t.Fatalf("bind with unrelated legacy mount = %v", err)
			}
		})
	}
}

func TestPublishedLayerCLIRefreshesCredentiallessMountInOtherRuntimeDir(t *testing.T) {
	t.Setenv(mountstate.StagingPublishedOpenEnv, "")
	const (
		layerID = "layer_01arz3ndektsv4rrffq69g5fav"
		path    = "/deps/go"
	)
	for _, tc := range []struct {
		name, tenant      string
		capabilityError   string
		legacy, wantFail  bool
		wantRefresh       bool
		statusUnavailable bool
	}{
		{name: "same filesystem", tenant: "C", wantRefresh: true},
		{name: "different filesystem", tenant: "B"},
		{name: "endpoint or path mismatch"},
		{name: "legacy drain only", legacy: true},
		{name: "related worker refresh fails", tenant: "C", wantRefresh: true, wantFail: true},
		{name: "target identity lookup unavailable", tenant: "C", statusUnavailable: true},
		{name: "worker identity lookup unavailable", capabilityError: "mount could not confirm its filesystem identity"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var committed atomic.Bool
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodGet && r.URL.Path == "/v1/status":
					if tc.statusUnavailable {
						http.Error(w, "status unavailable", http.StatusServiceUnavailable)
						return
					}
					_ = json.NewEncoder(w).Encode(map[string]string{"tenant_id": "C"})
				case r.Method == http.MethodPut && r.URL.Path == "/v1/layer-bindings"+path:
					committed.Store(true)
					_ = json.NewEncoder(w).Encode(client.LayerBinding{Path: path, LayerID: layerID})
				default:
					t.Errorf("unexpected request %s %s", r.Method, r.URL)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			t.Cleanup(s.Close)
			scope := mountcontrol.BindingRefreshScope{Endpoint: mountcontrol.BindingRefreshEndpoint(s.URL), Path: path}

			dir, err := os.MkdirTemp("/tmp", "d9-private-")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.RemoveAll(dir) })
			t.Setenv("TMPDIR", dir)
			t.Setenv("XDG_RUNTIME_DIR", dir)
			mountPoint := filepath.Join(dir, "mnt")
			socket := mountstate.ControlSocketPath(mountPoint)
			pidFile, err := mountstate.WriteProcessState(mountPoint, mountstate.ProcessState{
				PID: os.Getpid(), MountKind: mountstate.MountKindFUSE, MountPoint: mountPoint,
				Role: mountstate.RoleWorker, RemoteRoot: "/", CredentialKind: mountstate.CredentialKindAPIKey,
				ControlSocket: socket,
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.Remove(pidFile) })
			other := filepath.Join(dir, "cli")
			if err := os.Mkdir(other, 0o700); err != nil {
				t.Fatal(err)
			}
			t.Setenv("XDG_RUNTIME_DIR", other)

			var probed, refreshed atomic.Bool
			// The fixture stops before this assertion, including peers that only receive the probe.
			t.Cleanup(func() {
				if !probed.Load() || refreshed.Load() != tc.wantRefresh {
					t.Errorf("worker probed = %v, worker refreshed = %v, want refresh %v", probed.Load(), refreshed.Load(), tc.wantRefresh)
				}
			})
			serveBindingFixture(t, socket, func(conn net.Conn) {
				probed.Store(true)
				if !committed.Load() {
					t.Error("worker probed before the server committed the binding")
				}
				decoder, encoder := json.NewDecoder(conn), json.NewEncoder(conn)
				if tc.legacy {
					var legacy mountcontrol.DrainRequest
					var mismatch *json.UnmarshalTypeError
					if err := decoder.Decode(&legacy); !errors.As(err, &mismatch) || mismatch.Field != "timeout_ms" {
						t.Errorf("legacy daemon could have drained: %+v, %v", legacy, err)
					}
					_ = encoder.Encode(mountcontrol.DrainResponse{ErrorKind: "bad_request"})
					return
				}
				var probe mountcontrol.BindingRefreshProbe
				if err := decoder.Decode(&probe); err != nil || probe.Version != mountcontrol.BindingRefreshV1 ||
					probe.BindingRefreshScope != scope {
					t.Errorf("unexpected binding probe %+v, %v", probe, err)
					return
				}
				_ = encoder.Encode(mountcontrol.BindingRefreshCapability{
					Version: mountcontrol.BindingRefreshV1, TenantID: tc.tenant, Error: tc.capabilityError,
				})
				var req struct {
					mountcontrol.DrainRequest
					mountcontrol.BindingRefreshRequest
				}
				if err := decoder.Decode(&req); err != nil {
					if tc.wantRefresh || !errors.Is(err, io.EOF) {
						t.Errorf("decode refresh: %v", err)
					}
					return
				}
				refreshed.Store(true)
				if req.Op != mountcontrol.OpBindingRefresh || req.BindingRefreshScope != scope || req.TenantID != tc.tenant {
					t.Errorf("unexpected refresh %+v for mount %s", req, tc.tenant)
				}
				reply := mountcontrol.StatusResponse{OK: !tc.wantFail}
				if tc.wantFail {
					reply.Error = "fixture refresh unavailable"
				}
				_ = encoder.Encode(reply)
			})

			_, err = captureStdoutE(t, func() error {
				return Layer(client.New(s.URL, "C"), []string{"bind", layerID, ":" + path})
			})
			if !committed.Load() {
				t.Fatal("server did not commit the binding")
			}
			switch {
			case tc.capabilityError != "":
				if err == nil || !strings.Contains(err.Error(), "committed on server") ||
					!strings.Contains(err.Error(), "local mount refresh unconfirmed") || !strings.Contains(err.Error(), tc.capabilityError) {
					t.Fatalf("bind with unavailable worker identity = %v", err)
				}
			case tc.statusUnavailable:
				var statusErr *client.StatusError
				if !errors.As(err, &statusErr) || statusErr.StatusCode != http.StatusServiceUnavailable ||
					!strings.Contains(err.Error(), "committed on server") || !strings.Contains(err.Error(), "local mount refresh unconfirmed") {
					t.Fatalf("bind with unavailable target identity = %v", err)
				}
			case tc.wantFail:
				if err == nil || !strings.Contains(err.Error(), "committed on server") || !strings.Contains(err.Error(), "fixture refresh unavailable") {
					t.Fatalf("bind with matching worker refresh error = %v", err)
				}
			case err != nil:
				t.Fatal(err)
			}
		})
	}
}

func TestPublishedLayerCLIFixedRegistryRequiresStagingOptIn(t *testing.T) {
	const (
		layerID = "layer_01arz3ndektsv4rrffq69g5fav"
		path    = "/deps/go"
	)
	scanErr := errors.New("malformed fixed worker registration")
	for _, tc := range []struct {
		name, mode string
		wantScans  int
	}{
		{name: "default off"},
		{name: "staging opt-in", mode: "1", wantScans: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(mountstate.StagingPublishedOpenEnv, tc.mode)
			runtimeDir := filepath.Join(t.TempDir(), "runtime")
			if err := os.Mkdir(runtimeDir, 0o700); err != nil {
				t.Fatal(err)
			}
			t.Setenv("TMPDIR", runtimeDir)
			t.Setenv("XDG_RUNTIME_DIR", runtimeDir)

			var committed atomic.Bool
			scans := 0
			original := listStagingBindingWorkers
			t.Cleanup(func() { listStagingBindingWorkers = original })
			listStagingBindingWorkers = func() ([]mountstate.LiveMountProcess, error) {
				scans++
				if !committed.Load() {
					t.Error("fixed worker registry scanned before server commit")
				}
				return nil, scanErr
			}

			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPut || r.URL.Path != "/v1/layer-bindings"+path {
					t.Errorf("unexpected request %s %s", r.Method, r.URL)
					w.WriteHeader(http.StatusNotFound)
					return
				}
				committed.Store(true)
				_ = json.NewEncoder(w).Encode(client.LayerBinding{Path: path, LayerID: layerID})
			}))
			t.Cleanup(server.Close)

			_, err := captureStdoutE(t, func() error {
				return Layer(client.New(server.URL, "C"), []string{"bind", layerID, ":" + path})
			})
			if !committed.Load() || scans != tc.wantScans {
				t.Fatalf("committed = %v, fixed registry scans = %d, want %d", committed.Load(), scans, tc.wantScans)
			}
			if tc.wantScans == 0 {
				if err != nil {
					t.Fatalf("default bind with broken fixed registry = %v", err)
				}
			} else if !errors.Is(err, scanErr) || !strings.Contains(err.Error(), "committed on server") ||
				!strings.Contains(err.Error(), "local mount refresh unconfirmed") {
				t.Fatalf("staging bind with broken fixed registry = %v", err)
			}
		})
	}
}

func TestPublishedLayerCLIRefreshesFixedWorkerRegistry(t *testing.T) {
	t.Setenv(mountstate.StagingPublishedOpenEnv, "1")
	const (
		layerID = "layer_01arz3ndektsv4rrffq69g5fav"
		path    = "/deps/go"
	)
	for _, tc := range []struct {
		name, wantError                               string
		noListener, staleSocket, closesProbe          bool
		differentPID, badDiscovery, legacyLayer       bool
		otherEndpoint, otherRoot, otherTenant, refuse bool
	}{
		{name: "same scope"},
		{name: "same scope despite stale legacy layer", legacyLayer: true},
		{name: "missing socket despite stale legacy layer", legacyLayer: true, noListener: true, wantError: "control socket unavailable"},
		{name: "socket missing", noListener: true, wantError: "control socket unavailable"},
		{name: "connection refused", noListener: true, staleSocket: true, wantError: "connection refused"},
		{name: "probe response missing", closesProbe: true, wantError: "EOF"},
		{name: "different instance on socket", differentPID: true, wantError: "control socket reached a different worker"},
		{name: "different endpoint", otherEndpoint: true, noListener: true},
		{name: "non-overlapping root", otherRoot: true, noListener: true},
		{name: "different filesystem", otherTenant: true},
		{name: "notification failed", refuse: true, wantError: "kernel notification failed"},
		{name: "discovery failed", badDiscovery: true, wantError: "discover local mount process states"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var committed atomic.Bool
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodPut && r.URL.Path == "/v1/layer-bindings"+path:
					committed.Store(true)
					_ = json.NewEncoder(w).Encode(client.LayerBinding{Path: path, LayerID: layerID})
				case r.Method == http.MethodGet && r.URL.Path == "/v1/status":
					_ = json.NewEncoder(w).Encode(map[string]string{"tenant_id": "C"})
				default:
					t.Errorf("unexpected request %s %s", r.Method, r.URL)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			t.Cleanup(server.Close)
			scope := mountcontrol.BindingRefreshScope{Endpoint: mountcontrol.BindingRefreshEndpoint(server.URL), Path: path}

			dir, err := os.MkdirTemp("/tmp", "d9-binding-worker-")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.RemoveAll(dir) })
			cliDir := filepath.Join(dir, "cli")
			if err := os.Mkdir(cliDir, 0o700); err != nil {
				t.Fatal(err)
			}
			t.Setenv("TMPDIR", dir)
			t.Setenv("XDG_RUNTIME_DIR", dir)
			mountPoint := filepath.Join(dir, "mnt")
			socket := mountstate.ControlSocketPath(mountPoint)
			workerPID := os.Getpid()
			if tc.differentPID {
				workerPID = os.Getppid()
			}
			start, err := mountstate.ProcessCreationTime(workerPID)
			if err != nil {
				t.Fatal(err)
			}
			state := mountstate.ProcessState{
				PID: workerPID, CreationTime: start, MountPoint: mountPoint,
				MountKind: mountstate.MountKindFUSE, RemoteRoot: "/", ControlSocket: socket,
				CredentialKind: mountstate.CredentialKindAPIKey,
			}
			if tc.otherRoot {
				state.RemoteRoot = "/deps/gopher"
			}
			if tc.legacyLayer {
				state.LayerID = layerID
			}
			endpoint := scope.Endpoint
			if tc.otherEndpoint {
				endpoint = mountcontrol.BindingRefreshEndpoint("https://other.drive9.invalid")
			}
			legacy, err := mountstate.WriteProcessState(mountPoint, state)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.Remove(legacy) })
			worker, err := mountstate.WriteBindingWorker(state, endpoint)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.Remove(worker) })
			if !tc.legacyLayer {
				t.Setenv("TMPDIR", cliDir)
			}
			t.Setenv("XDG_RUNTIME_DIR", cliDir)
			if tc.badDiscovery {
				t.Setenv("TMPDIR", filepath.Join(cliDir, "missing"))
			}
			if tc.staleSocket {
				leaveStaleBindingSocket(t, socket)
			}

			var probed, refreshed atomic.Bool
			if !tc.noListener {
				serveBindingFixture(t, socket, func(conn net.Conn) {
					decoder, encoder := json.NewDecoder(conn), json.NewEncoder(conn)
					var probe mountcontrol.BindingRefreshProbe
					if err := decoder.Decode(&probe); err != nil {
						if !tc.differentPID || !errors.Is(err, io.EOF) {
							t.Errorf("unexpected probe error: %v", err)
						}
						return
					}
					probed.Store(true)
					if !committed.Load() || probe.Version != mountcontrol.BindingRefreshV1 || probe.BindingRefreshScope != scope {
						t.Errorf("unexpected binding probe %+v", probe)
					}
					if tc.closesProbe {
						return
					}
					tenant := "C"
					if tc.otherTenant {
						tenant = "B"
					}
					_ = encoder.Encode(mountcontrol.BindingRefreshCapability{Version: mountcontrol.BindingRefreshV1, TenantID: tenant})
					var req struct {
						mountcontrol.DrainRequest
						mountcontrol.BindingRefreshRequest
					}
					if err := decoder.Decode(&req); err != nil {
						if !tc.otherTenant || !errors.Is(err, io.EOF) {
							t.Errorf("decode binding refresh: %v", err)
						}
						return
					}
					refreshed.Store(true)
					if req.Op != mountcontrol.OpBindingRefresh || req.BindingRefreshScope != scope || req.TenantID != tenant {
						t.Errorf("unexpected refresh %+v", req)
					}
					ack := mountcontrol.StatusResponse{OK: !tc.refuse}
					if tc.refuse {
						ack.Error = "kernel notification failed"
					}
					_ = encoder.Encode(ack)
				})
			}

			_, err = captureStdoutE(t, func() error {
				return Layer(client.New(server.URL, "C"), []string{"bind", layerID, ":" + path})
			})
			if !committed.Load() {
				t.Fatal("server did not commit binding")
			}
			if tc.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), "committed on server") ||
					!strings.Contains(err.Error(), "local mount refresh unconfirmed") ||
					!strings.Contains(err.Error(), tc.wantError) {
					t.Fatalf("bind with unconfirmed local refresh = %v", err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			wantProbe := !tc.noListener && !tc.differentPID
			wantRefresh := wantProbe && !tc.closesProbe && !tc.otherTenant
			if probed.Load() != wantProbe || refreshed.Load() != wantRefresh {
				t.Fatalf("probe = %v, refresh = %v, want %v, %v", probed.Load(), refreshed.Load(), wantProbe, wantRefresh)
			}
		})
	}
}

func leaveStaleBindingSocket(t *testing.T, socket string) {
	t.Helper()
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: socket, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	listener.SetUnlinkOnClose(false)
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
}

func serveBindingFixture(t *testing.T, socket string, serve func(net.Conn)) {
	t.Helper()
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			func() {
				defer func() { _ = conn.Close() }()
				serve(conn)
			}()
		}
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		<-done
	})
}

func TestPublishedLayerCLIReportsIncompleteStandardDiscovery(t *testing.T) {
	var committed atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut || r.URL.Path != "/v1/layer-bindings/deps/go" {
			t.Errorf("unexpected server request: %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
			return
		}
		committed.Store(true)
		_ = json.NewEncoder(w).Encode(map[string]string{
			"path": "/deps/go", "layer_id": "layer_01arz3ndektsv4rrffq69g5fav",
		})
	}))
	defer srv.Close()
	bad := filepath.Join(t.TempDir(), "not-a-directory")
	if err := os.WriteFile(bad, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TMPDIR", bad)
	t.Setenv("XDG_RUNTIME_DIR", bad)
	t.Setenv(mountstate.StagingPublishedOpenEnv, "")
	err := layerBinding(client.New(srv.URL, ""), "bind", []string{"layer_01arz3ndektsv4rrffq69g5fav", ":/deps/go"})
	if !committed.Load() || err == nil || !strings.Contains(err.Error(), "committed on server") ||
		!strings.Contains(err.Error(), "local mount refresh unconfirmed") {
		t.Fatalf("committed=%t, bind result = %v, want committed with refresh unconfirmed", committed.Load(), err)
	}
}
