//go:build !windows

package cli

import (
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/mountcontrol"
	"github.com/mem9-ai/drive9/pkg/mountstate"
)

func TestPublishedLayerCLI(t *testing.T) {
	const l1 = "layer_01arz3ndektsv4rrffq69g5fav"
	const l2 = "layer_01arz3ndektsv4rrffq69g5faw"
	const path = "/deps/go #1"
	dir, err := os.MkdirTemp("/tmp", "d9-cli-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	t.Setenv("XDG_RUNTIME_DIR", dir)
	t.Setenv("TMPDIR", dir)
	var httpCalls, updates atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		httpCalls.Add(1)
		if r.Method != http.MethodPost || r.URL.Path != "/v1/layers/"+l1+"/publish" || r.Header.Get("Authorization") != "Bearer A" {
			t.Errorf("unexpected HTTP %s %s", r.Method, r.URL)
			w.WriteHeader(500)
			return
		}
		if body, _ := io.ReadAll(r.Body); len(body) != 0 {
			t.Error("publish body")
		}
		_ = json.NewEncoder(w).Encode(client.LayerPublication{LayerID: l1, ReadOnly: true})
	}))
	defer srv.Close()
	c := client.New(srv.URL, "A")
	run := func(args ...string) (string, error) { return captureStdoutE(t, func() error { return Layer(c, args) }) }
	must := func(want string, args ...string) {
		t.Helper()
		out, err := run(args...)
		if err != nil || !strings.Contains(out, want) {
			t.Fatalf("%v = %q %v, want %q", args, out, err, want)
		}
	}
	fail := func(want string, args ...string) {
		t.Helper()
		out, err := run(args...)
		if err == nil || !strings.Contains(err.Error(), want) || out != "" {
			t.Fatalf("%v = %q %v, want error %q", args, out, err, want)
		}
	}
	serve := func(point, mode string) {
		tools := map[string]string{}
		serveBindingFixture(t, mountstate.ControlSocketPath(point), func(conn net.Conn) {
			dec, enc := json.NewDecoder(conn), json.NewEncoder(conn)
			var req mountcontrol.DrainRequest
			if err := dec.Decode(&req); err != nil || req.Op != "ping" {
				t.Errorf("expected ping, got %+v", req)
				return
			}
			actual := point
			if mode == "wrong" {
				actual += "-other"
			}
			_ = enc.Encode(mountcontrol.StatusResponse{OK: true, Op: "ping", MountPoint: actual, MountID: "mount-id"})
			if mode == "wrong" {
				if dec.Decode(&req) == nil {
					t.Error("sent command to wrong mount")
				}
				return
			}
			if err := dec.Decode(&req); err != nil || req.Op != "tool-mounts" {
				t.Errorf("missing tool-mounts: %v", err)
				return
			}
			r := mountcontrol.StatusResponse{OK: true, Op: req.Op, MountPoint: point, ToolMounts: tools}
			if u := req.ToolMount; u != nil {
				updates.Add(1)
				if mode == "drop" {
					return
				}
				if mode == "incomplete" {
					r.ToolMounts = nil
				} else if tools[u.Path] != u.LayerID && tools[u.Path] != u.ExpectedLayerID {
					r.OK = false
					r.Error = "tool mount conflict"
				} else if u.LayerID == "" {
					delete(tools, u.Path)
				} else {
					tools[u.Path] = u.LayerID
				}
			}
			_ = enc.Encode(r)
		})
	}
	b, d := filepath.Join(dir, "b"), filepath.Join(dir, "c")
	serve(b, "")
	serve(d, "")
	must(l1, "publish", l1)
	for _, point := range []string{b, d} {
		must(path+"\t"+l1, "bind", "--mount", point, l1, path)
	}
	fail("conflict", "bind", "--mount", d, l2, path)
	must(l1, "binding", "--mount", d, path)
	must(l2, "bind", "--mount", d, "--expected-layer-id", l1, l2, path)
	fail("conflict", "unbind", "--mount", d, "--expected-layer-id", l1, path)
	must("\"layer_id\":\""+l2+"\"", "binding", "--json", "--mount", d, path)
	must("unbound", "unbind", "--mount", d, "--expected-layer-id", l2, path)
	fail("no published layer", "binding", "--mount", d, path)
	must(l1, "binding", "--mount", b, path)
	if updates.Load() != 6 || httpCalls.Load() != 1 {
		t.Fatalf("updates=%d HTTP=%d", updates.Load(), httpCalls.Load())
	}
	fail("--mount", "bind", l1, path)
	fail("--mount", "bind", "--mount", b, "--mount", d, l1, path)
	fail("--expected-layer-id", "unbind", "--mount", b, path)
	fail("no control socket", "binding", "--mount", filepath.Join(dir, "gone"), path)
	fail("invalid", "bind", "--mount", b, "", path)
	fail("invalid tool path", "bind", "--mount", b, l1, "/")
	for _, tc := range []struct{ mode, msg string }{{"wrong", "cannot confirm"}, {"drop", "read status response"}, {"incomplete", "unconfirmed"}} {
		point := filepath.Join(dir, tc.mode)
		serve(point, tc.mode)
		fail(tc.msg, "bind", "--mount", point, l1, path)
	}
	if _, err := mountstate.WriteProcessState(b, mountstate.ProcessState{MountPoint: b, PID: os.Getpid(), ControlSocket: mountstate.ControlSocketPath(d)}); err != nil {
		t.Fatal(err)
	}
	fail("ambiguous", "bind", "--mount", b, l1, path)
	if updates.Load() != 8 || httpCalls.Load() != 1 {
		t.Fatalf("unexpected requests: updates=%d HTTP=%d", updates.Load(), httpCalls.Load())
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
