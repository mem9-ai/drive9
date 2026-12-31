//go:build !windows

package cli

import (
	"bufio"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/mem9-ai/drive9/pkg/mountcontrol"
	"github.com/mem9-ai/drive9/pkg/mountstate"
)

type fsBindingControlFixture struct {
	t        *testing.T
	mountPt  string
	socket   string
	mu       sync.Mutex
	requests []mountcontrol.DrainRequest
	respond  func(mountcontrol.DrainRequest) string
}

func newFSBindingControlFixture(t *testing.T, respond func(mountcontrol.DrainRequest) string) *fsBindingControlFixture {
	t.Helper()
	runtimeDir, err := os.MkdirTemp("/tmp", "d9fbc")
	if err != nil {
		t.Fatalf("temp runtime dir: %v", err)
	}
	if err := os.Chmod(runtimeDir, 0o700); err != nil {
		t.Fatalf("chmod runtime dir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(runtimeDir) })
	t.Setenv("XDG_RUNTIME_DIR", runtimeDir)

	mpDir, err := os.MkdirTemp("/tmp", "d9fbm")
	if err != nil {
		t.Fatalf("temp mountpoint: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(mpDir) })
	mp, err := filepath.Abs(mpDir)
	if err != nil {
		t.Fatalf("abs mountpoint: %v", err)
	}
	sock := mountstate.ControlSocketPath(mp)
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatalf("listen %s: %v", sock, err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	f := &fsBindingControlFixture{t: t, mountPt: mp, socket: sock, respond: respond}
	go f.serve(ln)
	return f
}

func (f *fsBindingControlFixture) serve(ln net.Listener) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		go f.handle(conn)
	}
}

func (f *fsBindingControlFixture) handle(conn net.Conn) {
	defer func() { _ = conn.Close() }()
	reader := bufio.NewReader(conn)
	encoder := json.NewEncoder(conn)
	line, err := reader.ReadBytes('\n')
	if err != nil {
		return
	}
	var ping mountcontrol.DrainRequest
	if json.Unmarshal(line, &ping) != nil || ping.Op != "ping" {
		return
	}
	_ = encoder.Encode(mountcontrol.StatusResponse{OK: true, Op: "ping", MountPoint: f.mountPt, MountID: "mount-1"})
	line, err = reader.ReadBytes('\n')
	if err != nil {
		return
	}
	var req mountcontrol.DrainRequest
	if json.Unmarshal(line, &req) != nil {
		return
	}
	f.mu.Lock()
	f.requests = append(f.requests, req)
	f.mu.Unlock()
	body := f.respond(req)
	if !strings.HasSuffix(body, "\n") {
		body += "\n"
	}
	_, _ = conn.Write([]byte(body))
}

func (f *fsBindingControlFixture) snapshotRequests() []mountcontrol.DrainRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]mountcontrol.DrainRequest(nil), f.requests...)
}

func fsBindingStatusJSON(t *testing.T, mountPoint string, binding *mountcontrol.FSBinding, kind, message string) string {
	t.Helper()
	resp := mountcontrol.StatusResponse{
		OK:         kind == "",
		Op:         "fs-bindings",
		MountPoint: mountPoint,
		FSBinding:  binding,
		ErrorKind:  kind,
		Error:      message,
	}
	raw, err := json.Marshal(resp)
	if err != nil {
		t.Fatalf("marshal status: %v", err)
	}
	return string(raw)
}

func requireExitCode(t *testing.T, err error, want int) {
	t.Helper()
	var coded interface{ ExitCode() int }
	if !errors.As(err, &coded) {
		t.Fatalf("err = %v (%T), want exit code %d", err, err, want)
	}
	if coded.ExitCode() != want {
		t.Fatalf("exit code = %d, want %d (%v)", coded.ExitCode(), want, err)
	}
}

func checkBindingStatus(t *testing.T, point string, want *fsBindingOutput) {
	t.Helper()
	out, err := captureStdoutE(t, func() error { return runMountStatus([]string{"--json", point}) })
	var status struct {
		Binding *fsBindingOutput `json:"fs_binding"`
		Error   string           `json:"fs_binding_error"`
	}
	if err != nil || json.Unmarshal([]byte(out), &status) != nil || strings.Contains(out, `"paths":`) {
		t.Fatalf("status: %q, %v", out, err)
	}
	if want == nil {
		if status.Error == "" || strings.Contains(out, `"fs_binding":`) {
			t.Fatalf("want query failure without a binding: %s", out)
		}
	} else if status.Binding == nil || *status.Binding != *want || status.Error != "" || !strings.Contains(out, `"bound":`) {
		t.Fatalf("want binding %+v: %s", want, out)
	}
}

func TestMountStatusBindingText(t *testing.T) {
	for _, tc := range []struct {
		name    string
		binding *mountcontrol.FSBinding
		want    string
	}{
		{"bound", &mountcontrol.FSBinding{Path: "/tools", FSID: "A"}, "fs_binding: A at /tools (read-only)"},
		{"unbound", nil, "fs_binding: not bound"},
		{"failed", nil, "fs_binding_error:"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var f *fsBindingControlFixture
			f = newFSBindingControlFixture(t, func(mountcontrol.DrainRequest) string {
				if tc.name == "failed" {
					return "{bad"
				}
				return fsBindingStatusJSON(t, f.mountPt, tc.binding, "", "")
			})
			out, err := captureStdoutE(t, func() error { return runMountStatus([]string{f.mountPt}) })
			// The fixture serves the control socket without a kernel mount.
			requireExitCode(t, err, 1)
			if strings.Contains(out, "local_only") || !strings.Contains(out, tc.want) || !strings.Contains(out, "healthy: false") {
				t.Fatalf("status = %q, want %q and mount health", out, tc.want)
			}
		})
	}
}

func TestFSBindingCLIQueryBindAndUnbind(t *testing.T) {
	var current *mountcontrol.FSBinding
	var currentMu sync.Mutex
	var f *fsBindingControlFixture
	f = newFSBindingControlFixture(t, func(req mountcontrol.DrainRequest) string {
		if req.Op != "fs-bindings" {
			return fsBindingStatusJSON(t, f.mountPt, nil, "conflict", "unexpected op")
		}
		if req.FSBinding == nil {
			currentMu.Lock()
			defer currentMu.Unlock()
			return fsBindingStatusJSON(t, f.mountPt, current, "", "")
		}
		currentMu.Lock()
		defer currentMu.Unlock()
		switch {
		case req.FSBinding.FSID != "":
			current = &mountcontrol.FSBinding{Path: req.FSBinding.Path, FSID: req.FSBinding.FSID}
			return fsBindingStatusJSON(t, f.mountPt, current, "", "")
		case req.FSBinding.ExpectedFSID != "":
			if current == nil || current.Path != req.FSBinding.Path || current.FSID != req.FSBinding.ExpectedFSID {
				return fsBindingStatusJSON(t, f.mountPt, nil, "conflict", "binding mismatch")
			}
			current = nil
			return fsBindingStatusJSON(t, f.mountPt, nil, "", "")
		default:
			return fsBindingStatusJSON(t, f.mountPt, nil, "conflict", "invalid update")
		}
	})

	checkBindingStatus(t, f.mountPt, &fsBindingOutput{})

	out, err := captureStdoutE(t, func() error {
		return FSBinding("bind", []string{"--mount", f.mountPt, "--fs-id", "A", "--path", "/deps/go", "--json"})
	})
	if err != nil || strings.TrimSpace(out) != `{"bound":true,"path":"/deps/go","fs_id":"A","read_only":true}` {
		t.Fatalf("bind = (%q, %v)", out, err)
	}
	checkBindingStatus(t, f.mountPt, &fsBindingOutput{Bound: true, Path: "/deps/go", FSID: "A", ReadOnly: true})

	out, err = captureStdoutE(t, func() error {
		return FSBinding("unbind", []string{"--mount", f.mountPt, "--path", "/deps/go", "--json"})
	})
	if err != nil || strings.TrimSpace(out) != `{"bound":false,"path":"/deps/go"}` {
		t.Fatalf("unbind = (%q, %v)", out, err)
	}
	requests := f.snapshotRequests()
	if len(requests) != 5 {
		t.Fatalf("control requests = %d, want 5 (query/bind/query/unbind-query/unbind)", len(requests))
	}
	if requests[4].FSBinding == nil || requests[4].FSBinding.Path != "/deps/go" || requests[4].FSBinding.ExpectedFSID != "A" || requests[4].FSBinding.FSID != "" {
		t.Fatalf("unbind update = %+v", requests[4].FSBinding)
	}

	checkBindingStatus(t, f.mountPt, &fsBindingOutput{})

	out, err = captureStdoutE(t, func() error {
		return FSBinding("bind", []string{"--mount", f.mountPt, "--fs-id", "A", "--path", "/deps/go"})
	})
	if err != nil || out != "bound\t/deps/go\tA\tread-only\n" {
		t.Fatalf("text bind = (%q, %v)", out, err)
	}
}

func TestFSBindingCLIValidationAndUnboundUnbind(t *testing.T) {
	var f *fsBindingControlFixture
	f = newFSBindingControlFixture(t, func(mountcontrol.DrainRequest) string {
		return fsBindingStatusJSON(t, f.mountPt, nil, "", "")
	})
	invalid := []struct {
		op   string
		args []string
	}{
		{"bind", []string{"--mount", f.mountPt, "--fs-id", "A"}},
		{"bind", []string{"--mount", f.mountPt, "--fs-id", "A", "--path", "/"}},
		{"bind", []string{"--mount", f.mountPt, "--fs-id", "A", "--path", "deps/go"}},
		{"bind", []string{"--mount", f.mountPt, "--fs-id", "A B", "--path", "/deps/go"}},
		{"binding", []string{"--mount", f.mountPt, "--path", "/deps/go"}},
		{"unbind", []string{"--mount", f.mountPt}},
		{"unbind", []string{"--mount", f.mountPt, "--path", "/deps/go", "--expected-fs-id", "-A"}},
		{"bind", []string{"--mount", f.mountPt, "--mount", f.mountPt, "--fs-id", "A", "--path", "/deps/go"}},
		{"bind", []string{"--mount", f.mountPt, "--fs-id", "A", "--path", "/deps/go", "--layer", "x"}},
	}
	for _, tc := range invalid {
		if _, err := captureStdoutE(t, func() error { return FSBinding(tc.op, tc.args) }); err == nil {
			t.Fatalf("FSBinding(%s, %v) succeeded, want validation error", tc.op, tc.args)
		}
	}
	if got := len(f.snapshotRequests()); got != 0 {
		t.Fatalf("invalid commands reached control socket %d times", got)
	}

	_, err := captureStdoutE(t, func() error {
		return FSBinding("unbind", []string{"--mount", f.mountPt, "--path", "/deps/go"})
	})
	if err == nil || !strings.Contains(err.Error(), "no published fs binding") {
		t.Fatalf("unbind unbound err = %v, want not-bound error", err)
	}
	if got := len(f.snapshotRequests()); got != 1 {
		t.Fatalf("unbind unbound control requests = %d, want query only", got)
	}
}

func requireNoExitCode(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("err = nil, want non-nil")
	}
	var coded interface{ ExitCode() int }
	if errors.As(err, &coded) {
		t.Fatalf("err = %v has exit code %d, want local error (exit 1)", err, coded.ExitCode())
	}
}

func TestFSBindingCLIErrorKindsAndLegacyControl(t *testing.T) {
	for _, tc := range []struct {
		kind string
		code int
	}{
		{"permanent", 5},
		{"unsupported", 5},
		{"transient", 6},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			var f *fsBindingControlFixture
			f = newFSBindingControlFixture(t, func(mountcontrol.DrainRequest) string {
				return fsBindingStatusJSON(t, f.mountPt, nil, tc.kind, "server failed: "+tc.kind)
			})
			_, err := captureStdoutE(t, func() error {
				return FSBinding("unbind", []string{"--mount", f.mountPt, "--path", "/deps/go"})
			})
			requireExitCode(t, err, tc.code)
			checkBindingStatus(t, f.mountPt, nil)
		})
	}
	for _, kind := range []string{"busy", "conflict"} {
		t.Run(kind, func(t *testing.T) {
			var f *fsBindingControlFixture
			f = newFSBindingControlFixture(t, func(mountcontrol.DrainRequest) string {
				return fsBindingStatusJSON(t, f.mountPt, nil, kind, "server failed: "+kind)
			})
			_, err := captureStdoutE(t, func() error {
				return FSBinding("bind", []string{"--mount", f.mountPt, "--fs-id", "A", "--path", "/deps/go"})
			})
			requireNoExitCode(t, err)
		})
	}

	t.Run("legacy unsupported_operation", func(t *testing.T) {
		var f *fsBindingControlFixture
		f = newFSBindingControlFixture(t, func(mountcontrol.DrainRequest) string {
			raw, _ := json.Marshal(mountcontrol.DrainResponse{
				OK: false, MountPoint: f.mountPt, ErrorKind: "unsupported_operation", Error: "unsupported mount operation",
			})
			return string(raw)
		})
		_, err := captureStdoutE(t, func() error {
			return FSBinding("unbind", []string{"--mount", f.mountPt, "--path", "/deps/go"})
		})
		requireExitCode(t, err, 5)
		checkBindingStatus(t, f.mountPt, nil)
	})

	t.Run("malformed response", func(t *testing.T) {
		f := newFSBindingControlFixture(t, func(mountcontrol.DrainRequest) string { return "{bad" })
		_, err := captureStdoutE(t, func() error {
			return FSBinding("unbind", []string{"--mount", f.mountPt, "--path", "/deps/go"})
		})
		requireNoExitCode(t, err)
		checkBindingStatus(t, f.mountPt, nil)
	})
}

func TestMountStatusPathPolicy(t *testing.T) {
	var f *fsBindingControlFixture
	f = newFSBindingControlFixture(t, func(req mountcontrol.DrainRequest) string {
		if len(req.Paths) != 3 || req.Paths[0] != "/missing/node_modules" || req.Paths[1] != "/target" || req.Paths[2] != req.Paths[0] {
			t.Errorf("batch = %q", req.Paths)
		}
		body := fsBindingStatusJSON(t, f.mountPt, &mountcontrol.FSBinding{Path: "/.deps", FSID: "A"}, "", "")
		return strings.TrimSuffix(body, "}") + `,"path_policies":[{"path":"/missing/node_modules","local_only":true},{"path":"/target","local_only":false},{"path":"/missing/node_modules","local_only":true}]}`
	})
	args := []string{"--json", "--path", "/missing/node_modules", "--path", "/target", "--path", "/missing/node_modules", f.mountPt}
	out, err := captureStdoutE(t, func() error { return MountCmd(append([]string{"status"}, args...)) })
	var got struct {
		Mount   string          `json:"mount_point"`
		Healthy *bool           `json:"healthy"`
		Binding fsBindingOutput `json:"fs_binding"`
		Paths   []struct {
			Path  string
			Local *bool `json:"local_only"`
		} `json:"paths"`
	}
	wantBinding := fsBindingOutput{Bound: true, ReadOnly: true, Path: "/.deps", FSID: "A"}
	if err != nil || json.Unmarshal([]byte(out), &got) != nil || got.Mount != f.mountPt ||
		got.Healthy == nil || got.Binding != wantBinding || len(got.Paths) != 3 {
		t.Fatalf("status: %s %v", out, err)
	}
	for i, p := range got.Paths {
		if p.Path != args[2*i+2] || p.Local == nil || *p.Local != (i != 1) {
			t.Fatalf("path %d: %s", i, out)
		}
	}
	if requests := f.snapshotRequests(); len(requests) != 1 || requests[0].Op != "fs-bindings" || requests[0].FSBinding != nil {
		t.Fatalf("requests: %+v", requests)
	}
	out, err = captureStdoutE(t, func() error { return runMountStatus(args[1:]) })
	requireExitCode(t, err, 1) // This fixture has a socket but no live mount.
	if strings.Count(out, `path: "/missing/node_modules" local_only=true`) != 2 || !strings.Contains(out, `path: "/target" local_only=false`) || !strings.Contains(out, "healthy: false") {
		t.Fatal(out)
	}
}

func TestMountStatusSinglePathAndLegacyWorker(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		var f *fsBindingControlFixture
		f = newFSBindingControlFixture(t, func(req mountcontrol.DrainRequest) string {
			body := fsBindingStatusJSON(t, f.mountPt, nil, "", "")
			if legacy {
				return body
			}
			return strings.TrimSuffix(body, "}") + `,"path_policies":[{"path":"/.venv","local_only":true}]}`
		})
		out, err := captureStdoutE(t, func() error { return runMountStatus([]string{"--json", "--path", "/.venv", f.mountPt}) })
		var got struct {
			Binding *fsBindingOutput          `json:"fs_binding"`
			Error   string                    `json:"fs_binding_error"`
			Paths   []mountcontrol.PathPolicy `json:"paths"`
		}
		if json.Unmarshal([]byte(out), &got) != nil {
			t.Fatal(out)
		}
		if legacy {
			if err == nil || got.Error == "" || got.Binding != nil || strings.Contains(out, `"paths":`) {
				t.Fatalf("legacy status %s %v", out, err)
			}
		} else if err != nil || got.Binding == nil || got.Binding.Bound || len(got.Paths) != 1 || got.Paths[0].Path != "/.venv" || got.Paths[0].LocalOnly == nil || !*got.Paths[0].LocalOnly {
			t.Fatalf("unbound status %s %v", out, err)
		}
	}
}
