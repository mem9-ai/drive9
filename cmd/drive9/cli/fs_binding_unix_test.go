//go:build !windows

package cli

import (
	"bufio"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"slices"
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
			if strings.Contains(out, "path: ") || !strings.Contains(out, tc.want) || !strings.Contains(out, "healthy: false") {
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

func TestMountStatusPaths(t *testing.T) {
	for _, tc := range []struct {
		name, results string
		bound, fail   bool
	}{
		{"mixed", `[{"path":"/node_modules","storage":"local-only"},{"path":"/src","storage":"remote-persistent"},{"path":"/node_modules","storage":"local-only"}]`, true, false},
		{"single", `[{"path":"/node_modules","storage":"local-only"}]`, false, false},
		{"legacy", "", true, true},
		{"missing parent", "", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var f *fsBindingControlFixture
			f = newFSBindingControlFixture(t, func(req mountcontrol.DrainRequest) string {
				if tc.name == "missing parent" {
					return fsBindingStatusJSON(t, f.mountPt, nil, "conflict", "missing parent")
				}
				var b *mountcontrol.FSBinding
				if tc.bound {
					b = &mountcontrol.FSBinding{Path: "/.deps", FSID: "A"}
				}
				body := fsBindingStatusJSON(t, f.mountPt, b, "", "")
				if tc.results != "" {
					body = strings.TrimSuffix(body, "}") + `,"paths":` + tc.results + "}"
				}
				return body
			})
			paths := []string{"/node_modules", "/src", "/node_modules"}
			if tc.name == "single" {
				paths = paths[:1]
			}
			if tc.name == "missing parent" {
				paths[1] = "/missing/node_modules"
			}
			args := []string{"--json"}
			for _, p := range paths {
				args = append(args, "--path", p)
			}
			args = append(args, f.mountPt)
			out, err := captureStdoutE(t, func() error { return MountCmd(append([]string{"status"}, args...)) })
			t.Logf("%s err=%v", out, err)
			var got struct {
				Mount   string           `json:"mount_point"`
				Binding *fsBindingOutput `json:"fs_binding"`
				Error   string           `json:"fs_binding_error"`
				Paths   json.RawMessage  `json:"paths"`
			}
			if json.Unmarshal([]byte(out), &got) != nil || got.Mount != f.mountPt || (err != nil) != tc.fail {
				t.Fatalf("status = %s, %v", out, err)
			}
			if tc.fail {
				if got.Binding != nil || got.Error == "" || got.Paths != nil {
					t.Fatalf("partial status: %s", out)
				}
				return
			}
			want := fsBindingOutput{}
			if tc.bound {
				want = fsBindingOutput{Bound: true, Path: "/.deps", FSID: "A", ReadOnly: true}
			}
			var rows []struct{ Path, Storage string }
			if got.Binding == nil || *got.Binding != want || got.Error != "" || json.Unmarshal(got.Paths, &rows) != nil || len(rows) != len(paths) {
				t.Fatalf("status = %s", out)
			}
			for i, p := range paths {
				storage := "local-only"
				if p == "/src" {
					storage = "remote-persistent"
				}
				if rows[i].Path != p || rows[i].Storage != storage {
					t.Fatalf("row %d: %+v", i, rows[i])
				}
			}
			if requests := f.snapshotRequests(); len(requests) != 1 || requests[0].Op != "fs-bindings" || requests[0].FSBinding != nil || !slices.Equal(requests[0].Paths, paths) {
				t.Fatalf("requests: %+v", requests)
			}
			out, _ = captureStdoutE(t, func() error { return runMountStatus(args[1:]) })
			if strings.Count(out, "/node_modules") != strings.Count(tc.results, "/node_modules") || !strings.Contains(out, "local-only") {
				t.Fatalf("text = %s", out)
			}
		})
	}
}
