//go:build !windows

package mountcontrol

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func serveFSBindingControl(t *testing.T, mountPoint string, reply func(DrainRequest) string) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "d9fsb")
	if err != nil {
		t.Fatalf("temp dir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sock := filepath.Join(dir, "control.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		reader := bufio.NewReader(conn)
		encoder := json.NewEncoder(conn)
		line, err := reader.ReadBytes('\n')
		if err != nil {
			return
		}
		var ping DrainRequest
		if json.Unmarshal(line, &ping) != nil || ping.Op != "ping" {
			return
		}
		_ = encoder.Encode(StatusResponse{OK: true, Op: "ping", MountPoint: mountPoint, MountID: "mount-1"})
		line, err = reader.ReadBytes('\n')
		if err != nil {
			return
		}
		var req DrainRequest
		if json.Unmarshal(line, &req) != nil {
			return
		}
		body := reply(req)
		if !strings.HasSuffix(body, "\n") {
			body += "\n"
		}
		_, _ = io.WriteString(conn, body)
	}()
	return sock
}

func encodeStatus(t *testing.T, resp StatusResponse) string {
	t.Helper()
	raw, err := json.Marshal(resp)
	if err != nil {
		t.Fatalf("marshal status: %v", err)
	}
	return string(raw)
}

func TestRequestFSBindingsQueriesAndConfirmsUpdates(t *testing.T) {
	ctx := context.Background()
	mp := t.TempDir()

	t.Run("query unbound", func(t *testing.T) {
		sock := serveFSBindingControl(t, mp, func(req DrainRequest) string {
			if req.Op != "fs-bindings" || req.FSBinding != nil {
				t.Errorf("query request = %+v, want omitted fs_binding", req)
			}
			return encodeStatus(t, StatusResponse{OK: true, Op: "fs-bindings", MountPoint: mp})
		})
		resp, err := RequestFSBindings(ctx, sock, mp, nil)
		if err != nil || resp == nil || resp.FSBinding != nil {
			t.Fatalf("RequestFSBindings query = (%+v, %v), want unbound", resp, err)
		}
	})

	t.Run("query bound", func(t *testing.T) {
		sock := serveFSBindingControl(t, mp, func(DrainRequest) string {
			return encodeStatus(t, StatusResponse{OK: true, Op: "fs-bindings", MountPoint: mp, FSBinding: &FSBinding{Path: "/deps/go", FSID: "A"}})
		})
		resp, err := RequestFSBindings(ctx, sock, mp, nil)
		if err != nil || resp == nil || resp.FSBinding == nil || *resp.FSBinding != (FSBinding{Path: "/deps/go", FSID: "A"}) {
			t.Fatalf("RequestFSBindings bound query = (%+v, %v)", resp, err)
		}
	})

	t.Run("bind", func(t *testing.T) {
		update := &FSBindingUpdate{Path: "/deps/go", FSID: "A"}
		sock := serveFSBindingControl(t, mp, func(req DrainRequest) string {
			if req.FSBinding == nil || *req.FSBinding != *update {
				t.Errorf("bind request = %+v, want %+v", req.FSBinding, update)
			}
			return encodeStatus(t, StatusResponse{OK: true, Op: "fs-bindings", MountPoint: mp, FSBinding: &FSBinding{Path: "/deps/go", FSID: "A"}})
		})
		resp, err := RequestFSBindings(ctx, sock, mp, update)
		if err != nil || resp == nil || resp.FSBinding == nil || *resp.FSBinding != (FSBinding{Path: "/deps/go", FSID: "A"}) {
			t.Fatalf("RequestFSBindings bind = (%+v, %v)", resp, err)
		}
	})

	t.Run("unbind", func(t *testing.T) {
		update := &FSBindingUpdate{Path: "/deps/go", ExpectedFSID: "A"}
		sock := serveFSBindingControl(t, mp, func(req DrainRequest) string {
			if req.FSBinding == nil || *req.FSBinding != *update {
				t.Errorf("unbind request = %+v, want %+v", req.FSBinding, update)
			}
			return encodeStatus(t, StatusResponse{OK: true, Op: "fs-bindings", MountPoint: mp})
		})
		resp, err := RequestFSBindings(ctx, sock, mp, update)
		if err != nil || resp == nil || resp.FSBinding != nil {
			t.Fatalf("RequestFSBindings unbind = (%+v, %v)", resp, err)
		}
	})
}

func TestRequestFSBindingsValidationAndMalformedResponses(t *testing.T) {
	ctx := context.Background()
	mp := t.TempDir()
	for _, update := range []*FSBindingUpdate{
		{Path: "/", FSID: "A"},
		{Path: "/deps/", FSID: "A"},
		{Path: "/deps/go", FSID: "A", ExpectedFSID: "B"},
		{Path: "/deps/go"},
		{Path: "/deps/go", FSID: "A B"},
		{Path: "/deps/go", ExpectedFSID: "-A"},
	} {
		if _, err := RequestFSBindings(ctx, filepath.Join(t.TempDir(), "missing.sock"), mp, update); err == nil {
			t.Fatalf("RequestFSBindings invalid update %+v succeeded", update)
		}
	}

	badReplies := []struct {
		name   string
		update *FSBindingUpdate
		reply  string
	}{
		{name: "wrong op", reply: `{"ok":true,"op":"drain","mount_point":"` + mp + `"}`},
		{name: "wrong mountpoint", reply: `{"ok":true,"op":"fs-bindings","mount_point":"/other"}`},
		{name: "invalid bind confirmation", update: &FSBindingUpdate{Path: "/deps/go", FSID: "A"}, reply: `{"ok":true,"op":"fs-bindings","mount_point":"` + mp + `","fs_binding":{"path":"/deps/go","fs_id":"B"}}`},
		{name: "unbind still bound", update: &FSBindingUpdate{Path: "/deps/go", ExpectedFSID: "A"}, reply: `{"ok":true,"op":"fs-bindings","mount_point":"` + mp + `","fs_binding":{"path":"/deps/go","fs_id":"A"}}`},
		{name: "malformed query binding", reply: `{"ok":true,"op":"fs-bindings","mount_point":"` + mp + `","fs_binding":{"path":"relative","fs_id":"A"}}`},
		{name: "trailing json", reply: `{"ok":true,"op":"fs-bindings","mount_point":"` + mp + `"} trailing`},
		{name: "invalid json", reply: `{"ok":`},
		{name: "wrong error mountpoint", reply: `{"ok":false,"op":"fs-bindings","mount_point":"/other","error":"conflict","error_kind":"conflict"}`},
		{name: "missing error mountpoint", reply: `{"ok":false,"op":"fs-bindings","error":"conflict","error_kind":"conflict"}`},
		{name: "error kind on wrong op", reply: `{"ok":false,"op":"drain","mount_point":"` + mp + `","error":"conflict","error_kind":"conflict"}`},
		{name: "empty op with error kind", reply: `{"ok":false,"mount_point":"` + mp + `","error":"conflict","error_kind":"conflict"}`},
		{name: "malformed error shape", reply: `{"ok":false,"op":"drain","mount_point":"` + mp + `","error":"boom"}`},
	}
	for _, tc := range badReplies {
		t.Run(tc.name, func(t *testing.T) {
			sock := serveFSBindingControl(t, mp, func(DrainRequest) string { return tc.reply })
			_, err := RequestFSBindings(ctx, sock, mp, tc.update)
			if err == nil {
				t.Fatal("RequestFSBindings succeeded, want control error")
			}
			var bindingErr *FSBindingError
			if errors.As(err, &bindingErr) {
				t.Fatalf("malformed response classified as server error kind %q: %v", bindingErr.Kind, err)
			}
		})
	}
}

func TestRequestFSBindingsPreservesServerErrorKind(t *testing.T) {
	ctx := context.Background()
	mp := t.TempDir()
	for _, kind := range []string{"permanent", "transient", "busy", "conflict", "unsupported"} {
		t.Run(kind, func(t *testing.T) {
			sock := serveFSBindingControl(t, mp, func(DrainRequest) string {
				return encodeStatus(t, StatusResponse{OK: false, Op: "fs-bindings", MountPoint: mp, Error: "failed: " + kind, ErrorKind: kind})
			})
			resp, err := RequestFSBindings(ctx, sock, mp, &FSBindingUpdate{Path: "/deps/go", FSID: "A"})
			if resp == nil {
				t.Fatal("server error response was dropped")
			}
			var bindingErr *FSBindingError
			if !errors.As(err, &bindingErr) || bindingErr.Kind != kind || !strings.Contains(bindingErr.Message, kind) {
				t.Fatalf("error = %v (%T), want FSBindingError kind %q", err, err, kind)
			}
		})
	}

	t.Run("legacy unsupported_operation", func(t *testing.T) {
		sock := serveFSBindingControl(t, mp, func(DrainRequest) string {
			resp := NewDrainResponse(mp, time.Now().UTC())
			resp.Fail("unsupported_operation", "", errors.New("unsupported mount operation"))
			resp.Finish(time.Now().UTC())
			raw, _ := json.Marshal(resp)
			return string(raw)
		})
		_, err := RequestFSBindings(ctx, sock, mp, nil)
		var bindingErr *FSBindingError
		if !errors.As(err, &bindingErr) || bindingErr.Kind != "unsupported" {
			t.Fatalf("legacy error = %v (%T), want unsupported FSBindingError", err, err)
		}
	})
}

func TestRequestFSBindingsPathFrame(t *testing.T) {
	mp := t.TempDir()
	paths := []string{"/<&"}
	size := func() int {
		b, err := json.Marshal(DrainRequest{Op: "fs-bindings", TimeoutMS: DefaultDrainTimeout.Milliseconds(), Paths: paths})
		if err != nil {
			t.Fatal(err)
		}
		return len(b) + 1
	}
	remaining := 65536 - size()
	for range remaining / 5 {
		paths = append(paths, "/x")
	}
	paths[0] += strings.Repeat("a", remaining%5)
	if size() != 65536 {
		t.Fatal(size())
	}
	want := paths
	sock := serveFSBindingControl(t, mp, func(req DrainRequest) string {
		if !slices.Equal(req.Paths, want) || req.FSBinding != nil {
			t.Error("wrong batch")
		}
		resp := StatusResponse{OK: true, Op: "fs-bindings", MountPoint: mp}
		for _, p := range req.Paths {
			resp.Paths = append(resp.Paths, PathStatus{Path: p, Storage: "remote-persistent"})
		}
		return encodeStatus(t, resp)
	})
	resp, err := RequestFSBindings(t.Context(), sock, mp, nil, paths...)
	if err != nil || len(resp.Paths) != len(paths) {
		t.Fatalf("65536 bytes: %v", err)
	}
	t.Logf("accepted %d bytes, %d paths", size(), len(paths))
	paths = append([]string(nil), paths...)
	paths[0] += "x"
	if _, err = RequestFSBindings(t.Context(), sock, mp, nil, paths...); size() != 65537 || err == nil || !strings.Contains(err.Error(), "64 KiB") {
		t.Fatalf("%d bytes: %v", size(), err)
	}
}

func TestRequestFSBindingsPathErrors(t *testing.T) {
	mp := t.TempDir()
	for _, p := range []string{"", "/", "src", "/a/", "/a//b", "/a/../b", "/.drive9", "/.drive9/x", "/e\u0301", "/a\\b", "/" + strings.Repeat("x", 256)} {
		if err := (DrainRequest{Paths: []string{p}}).ValidatePaths(); err == nil {
			t.Errorf("accepted %q", p)
		}
	}
	if err := (DrainRequest{Paths: []string{"/x"}, FSBinding: &FSBindingUpdate{Path: "/tools", FSID: "A"}}).ValidatePaths(); err == nil {
		t.Fatal("query with update")
	}
	a := PathStatus{Path: "/a", Storage: "local-only"}
	b := PathStatus{Path: "/b", Storage: "published"}
	for _, tc := range []struct {
		name string
		rows []PathStatus
	}{
		{"legacy", nil}, {"partial", []PathStatus{a}}, {"extra", []PathStatus{a, b, a}}, {"order", []PathStatus{b, a}}, {"unknown", []PathStatus{a, {Path: "/b", Storage: "future"}}}, {"identity", []PathStatus{a, b}}, {"truncated", nil}, {"invalid", nil}, {"oversize", nil}, {"timeout", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			point := mp
			if tc.name == "identity" {
				point += "/wrong"
			}
			sock := serveFSBindingControl(t, mp, func(req DrainRequest) string {
				switch tc.name {
				case "invalid":
					return "bad"
				case "truncated":
					return `{"ok":true`
				case "oversize":
					return strings.Repeat(" ", 1<<20) + encodeStatus(t, StatusResponse{OK: true, Op: req.Op, MountPoint: mp, Paths: []PathStatus{a, b}})
				case "timeout":
					<-ctx.Done()
					return ""
				}
				return encodeStatus(t, StatusResponse{OK: true, Op: req.Op, MountPoint: point, Paths: tc.rows})
			})
			if _, err := RequestFSBindings(ctx, sock, mp, nil, "/a", "/b"); err == nil {
				t.Fatal("accepted invalid response")
			}
		})
	}
}
