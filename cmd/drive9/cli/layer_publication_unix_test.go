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
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/mountcontrol"
	"github.com/mem9-ai/drive9/pkg/mountstate"
)

func TestPublishedLayerCLI(t *testing.T) {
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
	socket := mountstate.ControlSocketPath(dir)
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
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
				var req struct {
					mountcontrol.DrainRequest
					mountcontrol.BindingRefreshRequest
				}
				if err := json.NewDecoder(conn).Decode(&req); err != nil {
					t.Errorf("decode refresh: %v", err)
					return
				}
				if req.Op != mountcontrol.OpBindingRefresh || req.Path != path || (req.TenantID != "B" && req.TenantID != "C") {
					t.Errorf("unexpected refresh: %+v", req)
				}
				refreshes.Add(1)
				resp := mountcontrol.StatusResponse{OK: !failRefresh.Load()}
				if !resp.OK {
					resp.Error = "kernel notification failed"
				}
				_ = json.NewEncoder(conn).Encode(resp)
			}()
		}
	}()
	defer func() { _ = listener.Close(); <-done }()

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
