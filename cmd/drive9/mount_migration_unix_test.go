//go:build !windows

package main

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// Re-exec the real entry point for the launcher, supervisor and worker.
// Migration must be reported before mounting, so no FUSE device is needed.
func TestMain(m *testing.M) {
	if os.Getenv("DRIVE9_TEST_MOUNT_CLI") == "1" && len(os.Args) > 1 && os.Args[1] == "mount" {
		main()
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func TestMountMigratedLaunch(t *testing.T) {
	for _, tc := range []struct {
		name  string
		flags []string
	}{
		{"supervised", nil},
		{"background", []string{"--no-supervise"}},
		{"foreground", []string{"--foreground"}},
		{"foreground supervisor", []string{"--supervise-foreground"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var requests atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				if r.Method != http.MethodPost || r.URL.Path != "/v1/mounts:bootstrap" {
					t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusConflict)
				_, _ = w.Write([]byte(`{"code":"TENANT_MIGRATED","error":"migrated"}`))
			}))
			defer srv.Close()
			dir := t.TempDir()
			args := append([]string{"mount", "--mode=fuse"}, tc.flags...)
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], append(args, filepath.Join(dir, "mnt"))...)
			cmd.Env = []string{
				"PATH=" + os.Getenv("PATH"), "HOME=" + dir, "XDG_RUNTIME_DIR=" + dir,
				"DRIVE9_TEST_MOUNT_CLI=1", "DRIVE9_SERVER=" + srv.URL, "DRIVE9_API_KEY=test-mount",
			}
			var stderr bytes.Buffer
			cmd.Stderr = &stderr
			err := cmd.Run()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() <= 0 || !strings.Contains(stderr.String(), "mount the target region instead") {
				t.Fatalf("wanted target-region guidance, got %v: %s", err, stderr.String())
			}
			if got := requests.Load(); got != 1 {
				t.Errorf("requests = %d, want exactly one bootstrap", got)
			}
		})
	}
}
