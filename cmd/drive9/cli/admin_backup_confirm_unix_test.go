//go:build !windows

package cli

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/creack/pty"
)

func TestAdminBackupDeleteConfirmHelper(t *testing.T) {
	if os.Getenv("DRIVE9_TEST_DELETE_HELPER") != "1" {
		return
	}
	if raw := os.Getenv("DRIVE9_TEST_REQUEST_TIMEOUT"); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil {
			t.Fatal(err)
		}
		adminBackupRequestTimeout = d
	}
	err := Admin([]string{
		"tenant", "backup", "delete",
		"--server", os.Getenv("DRIVE9_TEST_SERVER"),
		"--tenant-id", "tnt_1",
		"--tidbcloud-public-key", "pub",
		"--tidbcloud-private-key", "priv",
		"--backup-id", "bk_1",
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func startAdminBackupDeleteConfirmChild(t *testing.T, serverURL string, extraEnv ...string) (*exec.Cmd, *os.File, <-chan struct{}) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestAdminBackupDeleteConfirmHelper$", "-test.v")
	cmd.Env = append(os.Environ(),
		"DRIVE9_TEST_DELETE_HELPER=1",
		"DRIVE9_TEST_SERVER="+serverURL,
	)
	cmd.Env = append(cmd.Env, extraEnv...)
	ptmx, err := pty.Start(cmd)
	if err != nil {
		t.Fatalf("start pty child: %v", err)
	}
	t.Cleanup(func() {
		_ = ptmx.Close()
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
	})
	prompted := make(chan struct{}, 1)
	go func() {
		var output strings.Builder
		buf := make([]byte, 512)
		for {
			n, readErr := ptmx.Read(buf)
			if n > 0 {
				output.Write(buf[:n])
				if strings.Contains(output.String(), "Continue? [y/N]:") {
					select {
					case prompted <- struct{}{}:
					default:
					}
				}
			}
			if readErr != nil {
				return
			}
		}
	}()
	select {
	case <-prompted:
	case <-time.After(5 * time.Second):
		t.Fatal("delete confirmation prompt did not appear")
	}
	return cmd, ptmx, prompted
}

func waitAdminBackupDeleteChild(t *testing.T, cmd *exec.Cmd, timeout time.Duration) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		return err
	case <-time.After(timeout):
		t.Fatal("delete command did not finish after confirmation")
		return nil
	}
}

func TestAdminBackupDeletePromptCtrlCExitsWithoutRequest(t *testing.T) {
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodDelete {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.RequestURI())
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		requests.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	cmd, _, _ := startAdminBackupDeleteConfirmChild(t, srv.URL)
	if err := cmd.Process.Signal(os.Interrupt); err != nil {
		t.Fatalf("send Ctrl+C: %v", err)
	}
	// Ctrl+C terminates the child by signal, so a non-nil wait error is expected.
	_ = waitAdminBackupDeleteChild(t, cmd, 3*time.Second)
	if got := requests.Load(); got != 0 {
		t.Fatalf("Ctrl+C at prompt sent %d DELETE request(s), want 0", got)
	}
}

func TestAdminBackupDeleteConfirmationGetsFreshRequestDeadline(t *testing.T) {
	var requests atomic.Int32
	received := make(chan struct{}, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodDelete {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.RequestURI())
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		requests.Add(1)
		select {
		case received <- struct{}{}:
		default:
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	cmd, ptmx, _ := startAdminBackupDeleteConfirmChild(t, srv.URL, "DRIVE9_TEST_REQUEST_TIMEOUT=150ms")
	// Wait longer than the request timeout before answering. The deadline must
	// start only after confirmation, otherwise the DELETE never reaches the server.
	time.Sleep(300 * time.Millisecond)
	if _, err := ptmx.Write([]byte("y\n")); err != nil {
		t.Fatalf("answer confirmation: %v", err)
	}
	select {
	case <-received:
	case <-time.After(3 * time.Second):
		t.Fatal("DELETE did not reach the server after a delayed confirmation")
	}
	if err := waitAdminBackupDeleteChild(t, cmd, 3*time.Second); err != nil {
		t.Fatalf("delayed confirmation exited with %v, want success", err)
	}
	if got := requests.Load(); got != 1 {
		t.Fatalf("delayed confirmation sent %d DELETE request(s), want 1", got)
	}
}
