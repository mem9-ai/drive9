package cli

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
)

func backupRunOptions(t *testing.T, server string) adminBackupOptions {
	t.Helper()
	return adminBackupOptions{
		Command: "create",
		Tenant: adminTenantTarget{
			Server:     server,
			TenantID:   "tnt_1",
			PublicKey:  "pub",
			PrivateKey: "priv",
		},
		Wait:    true,
		Timeout: 5 * time.Second,
		AsJSON:  true,
	}
}

func TestAdminBackupCreateOptions(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"defaults", nil, `{}`},
		{"blank name", []string{"--backup-name", "  "}, `{}`},
		{"name", []string{"--backup-name", "  before upgrade  "}, `{"backup_name":"before upgrade"}`},
		{"retention", []string{"--retention-days", "1"}, `{"retention":{"days":1}}`},
		{"both", []string{"--backup-name", "备份", "--retention-days", "30"}, `{"backup_name":"备份","retention":{"days":30}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				if r.Method != http.MethodPost || r.URL.Path != "/v1/admin/tenants/tnt_1/backups" || strings.TrimSpace(string(body)) != tc.want {
					t.Errorf("unexpected request %s %s %s", r.Method, r.URL, body)
				}
				w.WriteHeader(http.StatusAccepted)
				_, _ = io.WriteString(w, `{"backup_id":"bk_1","backup_name":"server name","status":"pending"}`)
			}))
			defer srv.Close()
			args := []string{"create", "--server", srv.URL, "--tenant-id", "tnt_1", "--tidbcloud-public-key", "pub", "--tidbcloud-private-key", "priv"}
			var err error
			out := captureStdout(t, func() { err = adminTenantBackup(append(args, tc.args...)) })
			if err != nil || !strings.Contains(out, "server name") {
				t.Fatalf("output = %q, err = %v", out, err)
			}
		})
	}
}

// TestRunAdminBackupWaitFailurePrintsPolledState pins the blocking fix: a --wait
// that ends on a failed job must print the polled row (status failed, last_error),
// not the stale pending row accepted by the POST.
func TestRunAdminBackupWaitFailurePrintsPolledState(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/admin/tenants/tnt_1/backups":
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(map[string]any{"backup_id": "bk_1", "status": "pending"})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/admin/tenants/tnt_1/backups/bk_1":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"backup_id": "bk_1", "status": "failed", "last_error": "snapshot lost its GC window",
			})
		default:
			t.Errorf("unexpected call %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	var err error
	out := captureStdout(t, func() { err = runAdminBackup(backupRunOptions(t, srv.URL)) })
	if err == nil {
		t.Fatal("runAdminBackup accepted a failed backup")
	}
	if !strings.Contains(err.Error(), "status failed") || !strings.Contains(err.Error(), "bk_1") {
		t.Fatalf("error = %q", err)
	}
	if !strings.Contains(out, `"status": "failed"`) || !strings.Contains(out, "snapshot lost its GC window") {
		t.Fatalf("printed output = %q, want the polled failed row", out)
	}
}

// TestRunAdminRestoreWaitRolledBackPrintsPolledState is the same contract for a
// restore that ends rolled_back: the target is failed, so the printed row must say
// so and the error must fail the command.
func TestRunAdminRestoreWaitRolledBackPrintsPolledState(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/admin/tenants/tnt_1/backups/bk_1/restore-jobs":
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(map[string]any{"restore_id": "rs_1", "backup_id": "bk_1", "status": "pending",
				"target": map[string]any{"tenant_id": "tnt_new", "display_name": "restored-workspace", "api_key": "target-owner-token"}})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/admin/tenants/tnt_1/backups/bk_1/restore-jobs/rs_1":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"restore_id": "rs_1", "status": "rolled_back", "last_error": "manifest row count mismatch",
				"source": map[string]any{"tenant_id": "tnt_1"}, "target": map[string]any{"tenant_id": "tnt_new"},
			})
		default:
			t.Errorf("unexpected call %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	opts := backupRunOptions(t, srv.URL)
	opts.Command = "restore"
	opts.BackupID = "bk_1"
	opts.DisplayName = "restored-workspace"
	var err error
	out := captureStdout(t, func() { err = runAdminBackup(opts) })
	if err == nil || !strings.Contains(err.Error(), "status rolled_back") {
		t.Fatalf("error = %v", err)
	}
	for _, want := range []string{`"status": "rolled_back"`, `"display_name": "restored-workspace"`, `"api_key": "target-owner-token"`} {
		if !strings.Contains(out, want) {
			t.Fatalf("printed output missing %s: %q", want, out)
		}
	}
}

// TestRunAdminBackupWaitTimeoutPrintsLastPolledState pins the timeout path: the
// polled row (still running) is printed, and the error says it timed out.
func TestRunAdminBackupWaitTimeoutPrintsLastPolledState(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPost:
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(map[string]any{"backup_id": "bk_1", "status": "pending"})
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"backup_id": "bk_1", "status": "snapshotting"})
		}
	}))
	defer srv.Close()

	opts := backupRunOptions(t, srv.URL)
	opts.Timeout = 300 * time.Millisecond
	var err error
	out := captureStdout(t, func() { err = runAdminBackup(opts) })
	if err == nil || !strings.Contains(err.Error(), "timed out") {
		t.Fatalf("error = %v", err)
	}
	if !strings.Contains(out, `"status": "snapshotting"`) {
		t.Fatalf("printed output = %q, want the last polled row", out)
	}
}

// everyPoll is a wait timeout long enough for a few short polls; tests shorten the
// poll interval so the retry branches run without a real five-second sleep.
const everyPoll = 5 * time.Second

func shortenPoll(t *testing.T) {
	t.Helper()
	original := adminBackupWaitPoll
	adminBackupWaitPoll = 10 * time.Millisecond
	t.Cleanup(func() { adminBackupWaitPoll = original })
}

// hijackAndClose forces a transport error. It runs in a handler goroutine, so it
// reports through t.Errorf and returns; t.Fatal there would only kill the handler.
func hijackAndClose(t *testing.T, w http.ResponseWriter) {
	hijacker, ok := w.(http.Hijacker)
	if !ok {
		t.Errorf("response writer cannot be hijacked")
		return
	}
	conn, _, err := hijacker.Hijack()
	if err != nil {
		t.Errorf("hijack: %v", err)
		return
	}
	_ = conn.Close()
}

// TestRunAdminBackupWaitRetriesAPollTheSDKWillNotReplay pins the long-poll
// hardening: a 500 poll error (which the pacing client does not replay) does not
// fail the wait; the next poll succeeds. Removing the retry branch makes this fail
// on the first poll.
func TestRunAdminBackupWaitRetriesAPollTheSDKWillNotReplay(t *testing.T) {
	shortenPoll(t)
	var polls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(map[string]any{"backup_id": "bk_1", "status": "pending"})
			return
		}
		if polls.Add(1) == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": "catalogue unavailable"})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"backup_id": "bk_1", "status": "ready"})
	}))
	defer srv.Close()

	opts := backupRunOptions(t, srv.URL)
	opts.Timeout = everyPoll
	var err error
	out := captureStdout(t, func() { err = runAdminBackup(opts) })
	if err != nil {
		t.Fatalf("wait failed on a poll error the SDK does not replay: %v", err)
	}
	if !strings.Contains(out, `"status": "ready"`) || polls.Load() < 2 {
		t.Fatalf("printed output = %q, polls = %d", out, polls.Load())
	}
}

// TestRunAdminBackupWaitRetriesUntilDeadline pins the other half: a poll that
// never answers ends at the deadline, not before it.
func TestRunAdminBackupWaitRetriesUntilDeadline(t *testing.T) {
	var polls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(map[string]any{"backup_id": "bk_1", "status": "pending"})
			return
		}
		polls.Add(1)
		hijackAndClose(t, w)
	}))
	defer srv.Close()

	shortenPoll(t)
	opts := backupRunOptions(t, srv.URL)
	opts.Timeout = 400 * time.Millisecond
	started := time.Now()
	var err error
	_ = captureStdout(t, func() { err = runAdminBackup(opts) })
	if err == nil || !strings.Contains(err.Error(), "timed out") || !strings.Contains(err.Error(), "status unknown") {
		t.Fatalf("error = %v", err)
	}
	if elapsed := time.Since(started); elapsed > 5*time.Second {
		t.Fatalf("waited %s for a 400ms deadline", elapsed)
	}
	if polls.Load() < 2 {
		t.Fatalf("polls = %d, want the loop to retry after a transport error", polls.Load())
	}
}

// TestRunAdminBackupWaitFailsFastOnUndecodableAnswer pins the classification: a
// 200 whose body cannot be decoded is permanent, so it must not be retried until
// the 30-minute default deadline.
func TestRunAdminBackupWaitFailsFastOnUndecodableAnswer(t *testing.T) {
	var polls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(map[string]any{"backup_id": "bk_1", "status": "pending"})
			return
		}
		polls.Add(1)
		_, _ = w.Write([]byte(`{"backup_id":"bk_1","created_at":"not-a-time"}`))
	}))
	defer srv.Close()

	opts := backupRunOptions(t, srv.URL)
	opts.Timeout = 30 * time.Minute
	started := time.Now()
	var err error
	_ = captureStdout(t, func() { err = runAdminBackup(opts) })
	if err == nil || !strings.Contains(err.Error(), "undecodable") {
		t.Fatalf("error = %v", err)
	}
	if polls.Load() != 1 {
		t.Fatalf("polled %d times for a permanent decode error", polls.Load())
	}
	if elapsed := time.Since(started); elapsed > 5*time.Second {
		t.Fatalf("took %s for a permanent error", elapsed)
	}
}

// TestRunAdminBackupListPrintsNextCursor pins the table-mode cursor, which is what
// a human-mode caller needs to page without switching to JSON.
func TestRunAdminBackupListPrintsNextCursor(t *testing.T) {
	var gotCursor string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotCursor = r.URL.Query().Get("before")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"items": []any{map[string]any{
				"backup_id": "bk_1", "status": "ready",
				"created_at": "2026-01-02T03:04:05Z",
			}},
			"next_before": "2026-01-02T03:04:05Z",
		})
	}))
	defer srv.Close()

	opts := backupRunOptions(t, srv.URL)
	opts.Command = "list"
	opts.Wait = false
	opts.AsJSON = false
	opts.Before = time.Date(2026, 1, 2, 3, 3, 5, 0, time.UTC)
	var err error
	out := captureStdout(t, func() { err = runAdminBackup(opts) })
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out, "next_before: 2026-01-02T03:04:05Z") {
		t.Fatalf("printed output = %q, want the next_before cursor", out)
	}
	if gotCursor == "" {
		t.Fatal("--before was not sent as the list cursor")
	}
}

// TestRunAdminBackupWaitRetriesTruncatedBody pins the split between a malformed
// answer (permanent) and a response body that stops mid-transfer (transport): a
// truncated 200 must be retried, not reported as an undecodable response.
func TestRunAdminBackupWaitRetriesTruncatedBody(t *testing.T) {
	shortenPoll(t)
	var polls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(map[string]any{"backup_id": "bk_1", "status": "pending"})
			return
		}
		if polls.Add(1) == 1 {
			hijacker, ok := w.(http.Hijacker)
			if !ok {
				t.Errorf("response writer cannot be hijacked")
				return
			}
			conn, buf, err := hijacker.Hijack()
			if err != nil {
				t.Errorf("hijack: %v", err)
				return
			}
			// Announce more bytes than are sent, then close: the client sees a
			// decode error that is an io.ErrUnexpectedEOF, not a format error.
			_, _ = buf.WriteString("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 64\r\n\r\n{\"backup_id\":\"bk_1\",\"status\":\"ready\"")
			_ = buf.Flush()
			_ = conn.Close()
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"backup_id": "bk_1", "status": "ready"})
	}))
	defer srv.Close()

	opts := backupRunOptions(t, srv.URL)
	opts.Timeout = everyPoll
	var err error
	out := captureStdout(t, func() { err = runAdminBackup(opts) })
	if err != nil {
		t.Fatalf("wait failed on a truncated response body: %v", err)
	}
	if !strings.Contains(out, `"status": "ready"`) || polls.Load() < 2 {
		t.Fatalf("printed output = %q, polls = %d", out, polls.Load())
	}
}

// TestRunAdminBackupWaitFailsFastOnPermanentPollError pins the fail-closed
// classification: a 403 is not retried until the deadline.
func TestRunAdminBackupWaitFailsFastOnPermanentPollError(t *testing.T) {
	var polls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(map[string]any{"backup_id": "bk_1", "status": "pending"})
			return
		}
		polls.Add(1)
		w.WriteHeader(http.StatusForbidden)
		_ = json.NewEncoder(w).Encode(map[string]any{"error": "forbidden"})
	}))
	defer srv.Close()

	opts := backupRunOptions(t, srv.URL)
	opts.Timeout = 30 * time.Minute
	started := time.Now()
	var err error
	_ = captureStdout(t, func() { err = runAdminBackup(opts) })
	if err == nil || !strings.Contains(err.Error(), "forbidden") {
		t.Fatalf("error = %v", err)
	}
	if polls.Load() != 1 {
		t.Fatalf("polled %d times for a 403", polls.Load())
	}
	if elapsed := time.Since(started); elapsed > 5*time.Second {
		t.Fatalf("took %s for a permanent status", elapsed)
	}
}

// TestWaitAdminJobPermanentErrorWinsOverDeadline calls the wait loop with an
// already-expired deadline, so the permanent error and the expiry arrive together
// and the switch precedence is what decides. Swapping the two cases makes this
// fail with "timed out" instead of "forbidden".
func TestWaitAdminJobPermanentErrorWinsOverDeadline(t *testing.T) {
	opts := adminBackupOptions{Timeout: time.Nanosecond}
	fetch := func(ctx context.Context) (*client.AdminBackup, error) {
		<-ctx.Done()
		return nil, &client.StatusError{StatusCode: http.StatusForbidden, Message: "forbidden"}
	}
	_, err := waitAdminJob[*client.AdminBackup](context.Background(), opts, fetch,
		func(*client.AdminBackup) adminJobOutcome { return adminJobOutcome{} })
	if err == nil || !strings.Contains(err.Error(), "forbidden") {
		t.Fatalf("error = %v, want the permanent 403", err)
	}
	if strings.Contains(err.Error(), "timed out") {
		t.Fatalf("error = %v, the deadline hid the permanent failure", err)
	}
}

// TestWaitAdminJobRetriesUnclassifiedWireError pins the inverted boundary: an
// error this program cannot prove is permanent (a GOAWAY message from the stdlib,
// an HTTP/2 reset, a dropped connection) is retried, not fatal.
func TestWaitAdminJobRetriesUnclassifiedWireError(t *testing.T) {
	shortenPoll(t)
	opts := adminBackupOptions{Timeout: 5 * time.Second}
	var polls atomic.Int32
	fetch := func(context.Context) (*client.AdminBackup, error) {
		if polls.Add(1) == 1 {
			return nil, fmt.Errorf("Get \"http://server\": http2: server sent GOAWAY and closed the connection")
		}
		return &client.AdminBackup{BackupID: "bk_1", Status: "ready"}, nil
	}
	row, err := waitAdminJob[*client.AdminBackup](context.Background(), opts, fetch,
		func(b *client.AdminBackup) adminJobOutcome {
			done, ok := client.AdminBackupDone(b.Status)
			return adminJobOutcome{done: done, ok: ok, status: b.Status}
		})
	if err != nil {
		t.Fatalf("wait failed on a wire error: %v", err)
	}
	if row == nil || row.Status != "ready" || polls.Load() != 2 {
		t.Fatalf("row = %+v, polls = %d", row, polls.Load())
	}
}

// TestAdminBackupPermanentClassifiesBoundary pins the closed permanent set: the
// server's final answers, malformed bodies, a cancelled caller and TLS failures
// are permanent; wire failures are not.
func TestAdminBackupPermanentClassifiesBoundary(t *testing.T) {
	tests := []struct {
		name      string
		err       error
		permanent bool
	}{
		{"nil", nil, false},
		{"canceled", context.Canceled, true},
		{"wrapped canceled", fmt.Errorf("poll: %w", context.Canceled), true},
		{"malformed answer", fmt.Errorf("poll: %w", client.ErrAdminBackupResponse), true},
		{"forbidden", &client.StatusError{StatusCode: http.StatusForbidden}, true},
		{"not found", &client.StatusError{StatusCode: http.StatusNotFound}, true},
		{"redirect refused", &client.StatusError{StatusCode: http.StatusTemporaryRedirect}, true},
		{"rate limited", &client.StatusError{StatusCode: http.StatusTooManyRequests}, false},
		{"server error", &client.StatusError{StatusCode: http.StatusServiceUnavailable}, false},
		{"tls verify", &tls.CertificateVerificationError{}, true},
		{"wire goaway", errors.New("http2: server sent GOAWAY and closed the connection"), false},
		{"wire eof", io.ErrUnexpectedEOF, false},
		{"wire timeout", context.DeadlineExceeded, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := adminBackupPermanent(tt.err); got != tt.permanent {
				t.Fatalf("adminBackupPermanent(%v) = %v, want %v", tt.err, got, tt.permanent)
			}
		})
	}
}

// TestWaitAdminJobTimeoutKeepsEarlierConcreteError pins the reporting rule: when
// the deadline cuts off a poll, a concrete earlier transient error is reported
// instead of a redundant context deadline exceeded.
func TestWaitAdminJobTimeoutKeepsEarlierConcreteError(t *testing.T) {
	shortenPoll(t)
	opts := adminBackupOptions{Timeout: 200 * time.Millisecond}
	var polls atomic.Int32
	fetch := func(ctx context.Context) (*client.AdminBackup, error) {
		if polls.Add(1) == 1 {
			return nil, &client.StatusError{StatusCode: http.StatusInternalServerError, Message: "catalogue unavailable"}
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	_, err := waitAdminJob[*client.AdminBackup](context.Background(), opts, fetch,
		func(*client.AdminBackup) adminJobOutcome { return adminJobOutcome{} })
	if err == nil || !strings.Contains(err.Error(), "timed out") {
		t.Fatalf("error = %v", err)
	}
	if !strings.Contains(err.Error(), "catalogue unavailable") {
		t.Fatalf("error = %v, want the earlier 500 in the message", err)
	}
	if strings.Contains(err.Error(), "context deadline exceeded") {
		t.Fatalf("error = %v, the deadline hid the concrete error", err)
	}
}

// TestRunAdminRestorePrintsTheCreatedTargetAndToken pins the create response of
// a restore: the command creates the file system, so the caller needs its id,
// display name and the one-time owner token that cannot be read again.
func TestRunAdminRestorePrintsTheCreatedTargetAndToken(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/admin/tenants/tnt_1/backups/bk_1/restore-jobs" {
			t.Errorf("unexpected call %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		var body struct {
			ProjectID   uint64            `json:"project_id"`
			DisplayName string            `json:"display_name"`
			Label       map[string]string `json:"label"`
		}
		raw, _ := io.ReadAll(r.Body)
		if err := json.Unmarshal(raw, &body); err != nil || body.ProjectID != 9007199254740993 || body.DisplayName != "restored-workspace" || body.Label["team"] != "ai" {
			t.Errorf("restore body = %s", raw)
		}
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"restore_id": "rs_1", "backup_id": "bk_1", "status": "pending",
			"source": map[string]any{"tenant_id": "tnt_1", "display_name": "source-workspace"},
			"target": map[string]any{"tenant_id": "tnt_new", "display_name": "restored-workspace", "api_key": "target-owner-token"},
		})
	}))
	defer srv.Close()

	var err error
	out := captureStdout(t, func() {
		err = adminTenantBackup([]string{
			"restore", "--server", srv.URL, "--tenant-id", "tnt_1",
			"--tidbcloud-public-key", "pub", "--tidbcloud-private-key", "priv",
			"--backup-id", "bk_1", "--project-id", "9007199254740993",
			"--display-name", "restored-workspace", "--label", "team=ai", "--json",
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"target": {`, `"display_name": "restored-workspace"`, `"api_key": "target-owner-token"`} {
		if !strings.Contains(out, want) {
			t.Fatalf("printed output missing %s: %s", want, out)
		}
	}
}

// TestRunAdminRestoreWaitKeepsTheCreatedTargetToken pins the --wait path: the
// polled row does not carry the create-only target token, so a successful wait
// must merge it back instead of printing a restored file system without its key.
func TestRunAdminRestoreWaitKeepsTheCreatedTargetToken(t *testing.T) {
	shortenPoll(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/restore-jobs"):
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"restore_id": "rs_1", "backup_id": "bk_1", "status": "pending",
				"source": map[string]any{"tenant_id": "tnt_1", "display_name": "source-workspace"},
				"target": map[string]any{"tenant_id": "tnt_new", "display_name": "restored-workspace", "api_key": "target-owner-token"},
			})
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/restore-jobs/rs_1"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"restore_id": "rs_1", "backup_id": "bk_1", "status": "ready",
				"source": map[string]any{"tenant_id": "tnt_1", "display_name": "source-workspace"},
				"target": map[string]any{"tenant_id": "tnt_new", "display_name": "restored-workspace"},
			})
		default:
			t.Errorf("unexpected call %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	opts := backupRunOptions(t, srv.URL)
	opts.Command = "restore"
	opts.BackupID = "bk_1"
	opts.DisplayName = "restored-workspace"
	opts.Wait = true
	var err error
	out := captureStdout(t, func() { err = runAdminBackup(opts) })
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"status": "ready"`, `"display_name": "restored-workspace"`, `"api_key": "target-owner-token"`} {
		if !strings.Contains(out, want) {
			t.Fatalf("printed output missing %s: %s", want, out)
		}
	}
}

// failStdout makes every stdout write fail, standing in for a full or closed
// output. A read-only /dev/null reports EBADF on write on every platform, unlike
// Linux-only /dev/full, so the failure-path tests run on macOS too.
func failStdout(t *testing.T) {
	t.Helper()
	devNull, err := os.Open(os.DevNull)
	if err != nil {
		t.Fatalf("open %s: %v", os.DevNull, err)
	}
	old := os.Stdout
	os.Stdout = devNull
	t.Cleanup(func() {
		os.Stdout = old
		_ = devNull.Close()
	})
}

// TestRunAdminRestoreWaitFailureKeepsTheOutputError pins the error the caller
// gets when a --wait restore both times out (or ends failed) and the terminal row
// cannot be written: the wait error and the output error must both survive,
// because the printed row is the only place the target token appears.
func TestRunAdminRestoreWaitFailureKeepsTheOutputError(t *testing.T) {
	shortenPoll(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/restore-jobs"):
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"restore_id": "rs_1", "backup_id": "bk_1", "status": "pending",
				"source": map[string]any{"tenant_id": "tnt_1"},
				"target": map[string]any{"tenant_id": "tnt_new", "display_name": "restored-workspace", "api_key": "target-owner-token"},
			})
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/restore-jobs/rs_1"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"restore_id": "rs_1", "backup_id": "bk_1", "status": "rolled_back",
				"last_error": "manifest row count mismatch",
				"source":     map[string]any{"tenant_id": "tnt_1"},
				"target":     map[string]any{"tenant_id": "tnt_new"},
			})
		default:
			t.Errorf("unexpected call %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	opts := backupRunOptions(t, srv.URL)
	opts.Command = "restore"
	opts.BackupID = "bk_1"
	opts.Wait = true
	failStdout(t)
	err := runAdminBackup(opts)
	if err == nil {
		t.Fatal("restore reported success with unwritable output")
	}
	if !strings.Contains(err.Error(), "status rolled_back") {
		t.Fatalf("error = %v, want the terminal state", err)
	}
	if !strings.Contains(err.Error(), "output error:") {
		t.Fatalf("error = %v, want the output error preserved", err)
	}
}

// TestWaitAdminJobReportsCancellationNotTimeout pins signal handling: a wait
// cancelled between polls is the caller's interruption, not a --timeout expiry,
// so the caller's failure path can still print the create-only target token.
func TestWaitAdminJobReportsCancellationNotTimeout(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	opts := adminBackupOptions{Timeout: time.Hour}
	fetch := func(context.Context) (*client.AdminBackup, error) {
		cancel()
		return &client.AdminBackup{BackupID: "bk_1"}, nil
	}
	_, err := waitAdminJob[*client.AdminBackup](ctx, opts, fetch,
		func(*client.AdminBackup) adminJobOutcome { return adminJobOutcome{} })
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
	if strings.Contains(err.Error(), "timed out") {
		t.Fatalf("error = %v, cancellation was reported as a timeout", err)
	}
}

// TestRunAdminRestorePrintsTextWithTargetAndToken covers the text renderer the
// JSON-only tests never reached: the table cells are under SOURCE/TARGET headers,
// and the created target plus its one-time token are printed below them.
func TestRunAdminRestorePrintsTextWithTargetAndToken(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || !strings.HasSuffix(r.URL.Path, "/restore-jobs") {
			t.Errorf("unexpected call %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"restore_id": "rs_1", "backup_id": "bk_1", "status": "pending",
			"source": map[string]any{"tenant_id": "tnt_1", "display_name": "source-workspace"},
			"target": map[string]any{"tenant_id": "tnt_new", "display_name": "restored-workspace", "api_key": "target-owner-token"},
		})
	}))
	defer srv.Close()

	opts := backupRunOptions(t, srv.URL)
	opts.Command = "restore"
	opts.BackupID = "bk_1"
	opts.Wait = false
	opts.AsJSON = false
	var err error
	out := captureStdout(t, func() { err = runAdminBackup(opts) })
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"restore rs_1 pending",
		"tnt_1 (source-workspace)",
		"tnt_new (restored-workspace)",
		"target file system: tnt_new (restored-workspace)",
		"target api key: target-owner-token",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("printed output missing %q: %q", want, out)
		}
	}
}

// TestRunAdminBackupSettingPrintsDays covers the text renderer for the setting:
// the response has no source field to explain, only the effective window.
func TestRunAdminBackupSettingPrintsDays(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/v1/admin/tenants/tnt_1/backup-setting" {
			t.Errorf("unexpected call %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"tenant_id": "tnt_1", "retention": map[string]any{"days": 7},
		})
	}))
	defer srv.Close()

	opts := backupRunOptions(t, srv.URL)
	opts.Command = "setting"
	opts.Setting = "get"
	opts.AsJSON = false
	var err error
	out := captureStdout(t, func() { err = runAdminBackup(opts) })
	if err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(out) != "7 days" {
		t.Fatalf("printed output = %q, want 7 days", out)
	}
}

// TestRunAdminRestoreTextFailsOnUnwritableOutput pins the text path's write
// error: the target token is the only copy, so a broken stdout must fail the
// command instead of reporting a usable restore.
func TestRunAdminRestoreTextFailsOnUnwritableOutput(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || !strings.HasSuffix(r.URL.Path, "/restore-jobs") {
			t.Errorf("unexpected call %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"restore_id": "rs_1", "backup_id": "bk_1", "status": "pending",
			"target": map[string]any{"tenant_id": "tnt_new", "display_name": "restored-workspace", "api_key": "target-owner-token"},
		})
	}))
	defer srv.Close()

	opts := backupRunOptions(t, srv.URL)
	opts.Command = "restore"
	opts.BackupID = "bk_1"
	opts.Wait = false
	opts.AsJSON = false
	failStdout(t)
	if err := runAdminBackup(opts); err == nil {
		t.Fatal("restore reported success with unwritable text output")
	}
}
