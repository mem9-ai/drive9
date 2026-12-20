//go:build !windows

package cli

import (
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/mem9-ai/drive9/pkg/mountcontrol"
	"github.com/mem9-ai/drive9/pkg/mountstate"
)

func TestFSBindingCLI(t *testing.T) {
	const fs1 = "tenant-A"
	const fs2 = "tenant-B"
	const path = "/deps/go #1"
	dir, err := os.MkdirTemp("/tmp", "d9-cli-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	t.Setenv("XDG_RUNTIME_DIR", dir)
	t.Setenv("TMPDIR", dir)
	var updates atomic.Int32
	serve := func(point, mode string) {
		bindings := map[string]string{}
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
				_ = dec.Decode(&req)
				return
			}
			if err := dec.Decode(&req); err != nil || req.Op != "fs-bindings" {
				t.Errorf("missing fs-bindings: %v", err)
				return
			}
			r := mountcontrol.StatusResponse{OK: true, Op: req.Op, MountPoint: point, FSBindings: bindings}
			if u := req.FSBinding; u != nil {
				updates.Add(1)
				if mode == "drop" {
					return
				}
				if mode == "incomplete" {
					r.FSBindings = nil
				} else if u.FSID != "" {
					if cur := bindings[u.Path]; cur != "" && cur != u.FSID {
						r.OK, r.Error = false, "Published FS binding conflict"
					} else {
						bindings[u.Path] = u.FSID
					}
				} else if cur := bindings[u.Path]; cur == "" {
					r.OK, r.Error = false, "no Published FS is bound"
				} else if cur != u.ExpectedFSID {
					r.OK, r.Error = false, "Published FS binding conflict"
				} else {
					delete(bindings, u.Path)
				}
			}
			_ = enc.Encode(r)
		})
	}
	run := func(op string, args ...string) (string, error) {
		return captureStdoutE(t, func() error { return FSBinding(op, args) })
	}
	must := func(want string, op string, args ...string) string {
		t.Helper()
		out, err := run(op, args...)
		if err != nil || !strings.Contains(out, want) {
			t.Fatalf("%s %v = %q %v, want %q", op, args, out, err, want)
		}
		return out
	}
	fail := func(want string, op string, args ...string) {
		t.Helper()
		out, err := run(op, args...)
		if err == nil || !strings.Contains(err.Error(), want) || out != "" {
			t.Fatalf("%s %v = %q %v, want error %q", op, args, out, err, want)
		}
	}
	mount1, mount2 := filepath.Join(dir, "b"), filepath.Join(dir, "c")
	serve(mount1, "")
	serve(mount2, "")
	must(path+"\t"+fs1, "bind", "--mount", mount1, fs1, path)
	must(path+"\t"+fs1, "bind", "--mount", mount2, fs1, path)
	must(fs1, "bind", "--mount", mount2, fs1, path) // same binding is idempotent
	fail("conflict", "bind", "--mount", mount2, fs2, path)
	must(`"path":"`+path+`","fs_id":"`+fs1+`","read_only":true`, "binding", "--mount", mount2, "--json", path)
	fail("conflict", "unbind", "--mount", mount2, "--expected-fs-id", fs2, path)
	must(fs1, "binding", "--mount", mount2, path)
	must("unbound", "unbind", "--mount", mount2, path)
	fail("no Published FS is bound", "binding", "--mount", mount2, path)
	// Rebind then exercise the shared JSON receipts and explicit expected ID.
	bound := must(`"read_only":true`, "bind", "--mount", mount2, "--json", fs1, path)
	if strings.TrimSpace(bound) != `{"path":"`+path+`","fs_id":"`+fs1+`","read_only":true}` {
		t.Fatalf("bind JSON = %q", bound)
	}
	out := must(`"status":"unbound"`, "unbind", "--mount", mount2, "--json", "--expected-fs-id", fs1, path)
	if strings.TrimSpace(out) != `{"path":"`+path+`","status":"unbound"}` {
		t.Fatalf("unbind JSON = %q", out)
	}
	must(fs1, "binding", "--mount", mount1, path)
	fail("--mount", "bind", fs1, path)
	fail("--mount", "bind", "--mount", mount1, "--mount", mount2, fs1, path)
	fail("expected-layer-id", "unbind", "--mount", mount1, "--expected-layer-id", fs1, path)
	fail("no control socket", "binding", "--mount", filepath.Join(dir, "gone"), path)
	fail("invalid", "bind", "--mount", mount1, "", path)
	fail("invalid Published FS id", "bind", "--mount", mount1, " "+fs1, path)
	fail("invalid Published FS binding path", "bind", "--mount", mount1, fs1, "/")
	for _, tc := range []struct{ mode, msg string }{
		{"wrong", "cannot confirm mount"}, {"drop", "read status response"}, {"incomplete", "unconfirmed"},
	} {
		point := filepath.Join(dir, tc.mode)
		serve(point, tc.mode)
		fail(tc.msg, "bind", "--mount", point, fs1, path)
	}
	if _, err := mountstate.WriteProcessState(mount1, mountstate.ProcessState{
		MountPoint: mount1, PID: os.Getpid(), ControlSocket: mountstate.ControlSocketPath(mount2),
	}); err != nil {
		t.Fatal(err)
	}
	fail("ambiguous", "bind", "--mount", mount1, fs1, path)
	if err := Layer(nil, []string{"publish", fs1}); err == nil {
		t.Fatal("retired fs layer publish command is still accepted")
	}
	if err := Layer(nil, []string{"bind", "--mount", mount1, fs1, path}); err == nil {
		t.Fatal("retired fs layer bind command is still accepted")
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
