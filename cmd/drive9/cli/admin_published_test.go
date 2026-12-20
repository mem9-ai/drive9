package cli

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/publishedfs"
)

const cliAdminRequestID = "12345678-1234-4234-a234-123456789abc"
const cliAdminRestoreID = "rs_1234567812344234a234123456789abc"

func captureAdminAfterBoth(t *testing.T, args []string) (string, string, error) {
	t.Helper()
	var stderr string
	stdout, err := captureStdoutE(t, func() error {
		var runErr error
		stderr, runErr = captureStderrE(t, func() error { return Admin(args) })
		return runErr
	})
	return stdout, stderr, err
}

func TestAdminTenantCreateFromPublishedCLI(t *testing.T) {
	withIsolatedHome(t)
	clearProvisionEnv(t)
	var body map[string]any
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/admin/tenants" {
			t.Errorf("request = %s %s", r.Method, r.URL.Path)
		}
		if got := r.Header.Get("Idempotency-Key"); got != cliAdminRequestID {
			t.Errorf("Idempotency-Key=%q", got)
		}
		if r.Header.Get("X-TiDBCloud-Public-Key") != "public-1" || r.Header.Get("X-TiDBCloud-Private-Key") != "private-1" {
			t.Errorf("control-plane headers missing")
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, `{"tenant_id":"B","display_name":"deps-v2","label":{},"status":"active","restore_id":"`+cliAdminRestoreID+`","from_published":"A","api_key":"one-time-owner-key"}`)
	}))
	defer ts.Close()
	stdout, stderr, err := captureAdminAfterBoth(t, []string{
		"tenant", "create", "--server", ts.URL,
		"--tidbcloud-public-key", "public-1", "--tidbcloud-private-key", "private-1",
		"--from-published", "A", "--request-id", cliAdminRequestID, "--json",
	})
	if err != nil {
		t.Fatalf("admin tenant create: %v\nstderr=%s", err, stderr)
	}
	if !strings.Contains(stderr, "request_id="+cliAdminRequestID) {
		t.Fatalf("stderr missing request id: %q", stderr)
	}
	var out map[string]any
	if err := json.Unmarshal([]byte(stdout), &out); err != nil {
		t.Fatalf("stdout is not JSON: %v\n%s", err, stdout)
	}
	if out["tenant_id"] != "B" || out["restore_id"] != cliAdminRestoreID || out["from_published"] != "A" ||
		out["status"] != "active" || out["api_key"] != "one-time-owner-key" {
		t.Fatalf("stdout=%s", stdout)
	}
	if body["from_published"] != "A" {
		t.Fatalf("body=%#v", body)
	}
	if _, ok := body["public_key"]; ok {
		t.Fatalf("sourced request leaked body public_key: %#v", body)
	}
	if _, ok := body["private_key"]; ok {
		t.Fatalf("sourced request leaked body private_key: %#v", body)
	}
}

func TestAdminTenantCreateFromPublishedCLIReplayAndGeneratedID(t *testing.T) {
	withIsolatedHome(t)
	clearProvisionEnv(t)
	var requestID, restoreID string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestID = r.Header.Get("Idempotency-Key")
		if err := publishedfs.ValidateRequestID(requestID); err != nil {
			t.Errorf("generated request id %q: %v", requestID, err)
		}
		var err error
		restoreID, err = publishedfs.RestoreIDForRequest(requestID)
		if err != nil {
			t.Errorf("derive restore id for %q: %v", requestID, err)
			http.Error(w, "bad id", http.StatusBadRequest)
			return
		}
		_, _ = io.WriteString(w, `{"tenant_id":"B","status":"active","restore_id":"`+restoreID+`","from_published":"A"}`)
	}))
	defer ts.Close()
	stdout, stderr, err := captureAdminAfterBoth(t, []string{
		"tenant", "create", "--server", ts.URL,
		"--tidbcloud-public-key", "public-1", "--tidbcloud-private-key", "private-1",
		"--from-published", "A", "--json",
	})
	if err != nil {
		t.Fatal(err)
	}
	if requestID == "" || !strings.Contains(stderr, "request_id="+requestID) {
		t.Fatalf("requestID=%q stderr=%q", requestID, stderr)
	}
	if strings.Contains(stdout, `"api_key"`) {
		t.Fatalf("replay JSON printed an empty or fake credential: %s", stdout)
	}
	if restoreID == "" || !strings.Contains(stdout, `"tenant_id": "B"`) || !strings.Contains(stdout, restoreID) {
		t.Fatalf("JSON did not identify target and job: %s", stdout)
	}
}

func TestAdminTenantCreateFromPublishedCLIText(t *testing.T) {
	withIsolatedHome(t)
	clearProvisionEnv(t)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"tenant_id":"B","status":"deleted","restore_id":"`+cliAdminRestoreID+`","from_published":"A"}`)
	}))
	defer ts.Close()
	stdout, _, err := captureAdminAfterBoth(t, []string{
		"tenant", "create", "--server", ts.URL,
		"--tidbcloud-public-key", "public-1", "--tidbcloud-private-key", "private-1",
		"--from-published", "A", "--request-id", cliAdminRequestID,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"B", "deleted", "A", cliAdminRestoreID, "not returned on replay", "restore-jobs"} {
		if !strings.Contains(stdout, want) {
			t.Fatalf("text output missing %q:\n%s", want, stdout)
		}
	}
}

func TestAdminTenantCreateFromPublishedRejectsBadFlagsWithoutRequest(t *testing.T) {
	withIsolatedHome(t)
	clearProvisionEnv(t)
	var calls atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		http.Error(w, "unexpected request", http.StatusInternalServerError)
	}))
	defer ts.Close()
	base := []string{"tenant", "create", "--server", ts.URL,
		"--tidbcloud-public-key", "public-1", "--tidbcloud-private-key", "private-1"}
	cases := [][]string{
		append(append([]string(nil), base...), "--from-published", ""),
		append(append([]string(nil), base...), "--from-published", " A"),
		append(append([]string(nil), base...), "--from-published"),
		append(append([]string(nil), base...), "--from-published", "--json"),
		append(append([]string(nil), base...), "--from-published", "A", "--from-published", "B"),
		append(append([]string(nil), base...), "--request-id", cliAdminRequestID),
		append(append([]string(nil), base...), "--from-published", "A", "--request-id", "not-a-uuid"),
		append(append([]string(nil), base...), "--from-published", "A", "--request-id", cliAdminRequestID,
			"--request-id", cliAdminRequestID),
	}
	for _, args := range cases {
		if _, _, err := captureAdminAfterBoth(t, args); err == nil {
			t.Errorf("accepted invalid arguments %q", args)
		}
	}
	if calls.Load() != 0 {
		t.Fatalf("invalid CLI input made %d HTTP calls", calls.Load())
	}
}

func TestAdminTenantCreateFromPublishedErrorCarriesCodeAndRequestID(t *testing.T) {
	withIsolatedHome(t)
	clearProvisionEnv(t)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusConflict)
		_, _ = io.WriteString(w, `{"code":"CREATE_REQUEST_CONFLICT","error":"create request conflicts with another source"}`)
	}))
	defer ts.Close()
	_, _, err := captureAdminAfterBoth(t, []string{
		"tenant", "create", "--server", ts.URL,
		"--tidbcloud-public-key", "public-1", "--tidbcloud-private-key", "private-1",
		"--from-published", "A", "--request-id", cliAdminRequestID,
	})
	if err == nil || !strings.Contains(err.Error(), "HTTP 409") || !strings.Contains(err.Error(), "CREATE_REQUEST_CONFLICT") ||
		!strings.Contains(err.Error(), cliAdminRequestID) || strings.Contains(err.Error(), "retry with --request-id") {
		t.Fatalf("error=%v", err)
	}
}

func TestAdminTenantCreateFromPublishedRecovery(t *testing.T) {
	withIsolatedHome(t)
	clearProvisionEnv(t)
	for _, tc := range []struct {
		status int
		code   string
		hint   string
	}{
		{409, "CLONE_FAILED", "new request ID"},
		{409, "TENANT_STATE_CONFLICT", "restore-jobs"},
		{404, "RESTORE_NOT_FOUND", "permissions"},
		{503, "CREATE_OUTCOME_UNKNOWN", "same request ID"},
	} {
		t.Run(tc.code, func(t *testing.T) {
			var calls atomic.Int32
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, `{"code":"`+tc.code+`","error":"request failed"}`)
			}))
			defer s.Close()
			stdout, _, err := captureAdminAfterBoth(t, []string{
				"tenant", "create", "--server", s.URL, "--json",
				"--tidbcloud-public-key", "public-1", "--tidbcloud-private-key", "private-1",
				"--from-published", "A", "--request-id", cliAdminRequestID,
			})
			if err == nil || !strings.Contains(err.Error(), tc.hint) || !strings.Contains(err.Error(), tc.code) ||
				!strings.Contains(err.Error(), cliAdminRequestID) || stdout != "" || calls.Load() != 1 {
				t.Fatalf("calls=%d stdout=%q err=%v", calls.Load(), stdout, err)
			}
		})
	}
}

func TestAdminTenantPublishCLIAndHelp(t *testing.T) {
	withIsolatedHome(t)
	clearProvisionEnv(t)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/admin/tenants/A/publish" {
			t.Errorf("request = %s %s", r.Method, r.URL.Path)
		}
		if r.Header.Get("X-TiDBCloud-Public-Key") != "public-1" || r.Header.Get("X-TiDBCloud-Private-Key") != "private-1" {
			t.Errorf("control-plane headers missing")
		}
		raw, _ := io.ReadAll(r.Body)
		if string(raw) != "{}" {
			t.Errorf("publish body=%q", raw)
		}
		_, _ = io.WriteString(w, `{"tenant_id":"A","kind":"live","status":"published"}`)
	}))
	defer ts.Close()
	args := []string{
		"tenant", "publish", "--server", ts.URL, "--tenant-id", "A",
		"--tidbcloud-public-key", "public-1", "--tidbcloud-private-key", "private-1",
	}
	stdout, _, err := captureAdminAfterBoth(t, args)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"A", "published", "live", "Publication is permanent"} {
		if !strings.Contains(stdout, want) {
			t.Fatalf("publish output missing %q:\n%s", want, stdout)
		}
	}
	stdout, stderr, err := captureAdminAfterBoth(t, append(append([]string(nil), args...), "--json"))
	for _, part := range []string{"irreversible", "hidden", "credentials", "flush", "unmount"} {
		if !strings.Contains(stderr, part) {
			t.Errorf("missing %q warning: %q", part, stderr)
		}
	}
	if err != nil {
		t.Fatal(err)
	}
	var out map[string]any
	if err := json.Unmarshal([]byte(stdout), &out); err != nil || out["tenant_id"] != "A" || out["status"] != "published" {
		t.Fatalf("json=%s err=%v", stdout, err)
	}
	help, _, err := captureAdminAfterBoth(t, []string{"tenant", "publish", "--help"})
	if err != nil || !strings.Contains(help, "irreversible") || !strings.Contains(help, "--tenant-id") {
		t.Fatalf("help=%q err=%v", help, err)
	}
}

func TestAdminTenantPublishConflictGuidance(t *testing.T) {
	for _, tc := range []struct{ code, want, avoid string }{
		{"PUBLISH_ACTIVE_MOUNT", "unmount", "in-flight"},
		{"PUBLISH_BUSY", "in-flight", "unmount"},
		{"TENANT_STATE_CONFLICT", "status", "retry"},
	} {
		err := adminPublishedAPIError("publish admin tenant", &client.StatusError{
			StatusCode: 409, Code: tc.code, Message: "conflict",
		})
		if !strings.Contains(err.Error(), tc.want) || strings.Contains(err.Error(), tc.avoid) {
			t.Errorf("%s: %v", tc.code, err)
		}
	}
}

func TestAdminTenantPublishErrorsAndInvalidFlags(t *testing.T) {
	withIsolatedHome(t)
	clearProvisionEnv(t)
	var calls atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusConflict)
		_, _ = io.WriteString(w, `{"code":"PUBLISH_RESTORE_PENDING","error":"a historical restore is still pending"}`)
	}))
	defer ts.Close()
	base := []string{"tenant", "publish", "--server", ts.URL,
		"--tidbcloud-public-key", "public-1", "--tidbcloud-private-key", "private-1"}
	_, _, err := captureAdminAfterBoth(t, append(append([]string(nil), base...), "--tenant-id", "A"))
	if err == nil || !strings.Contains(err.Error(), "HTTP 409") || !strings.Contains(err.Error(), "PUBLISH_RESTORE_PENDING") {
		t.Fatalf("error=%v", err)
	}
	before := calls.Load()
	for _, args := range [][]string{
		append([]string(nil), base...),
		append(append([]string(nil), base...), "--tenant-id", ""),
		append(append([]string(nil), base...), "--tenant-id", " A"),
		append(append([]string(nil), base...), "--tenant-id", "A", "--tenant-id", "A"),
	} {
		if _, _, err := captureAdminAfterBoth(t, args); err == nil {
			t.Errorf("accepted invalid flags %q", args)
		}
	}
	if calls.Load() != before {
		t.Fatalf("invalid publish flags made HTTP calls")
	}
}

func TestAdminTenantRestoreJobsCLI(t *testing.T) {
	withIsolatedHome(t)
	clearProvisionEnv(t)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/v1/admin/tenants/A/restore-jobs/"+cliAdminRestoreID {
			t.Errorf("request = %s %s", r.Method, r.URL.Path)
		}
		if r.Header.Get("X-TiDBCloud-Public-Key") != "public-1" || r.Header.Get("X-TiDBCloud-Private-Key") != "private-1" {
			t.Errorf("control-plane headers missing")
		}
		_, _ = io.WriteString(w, `{"restore_id":"`+cliAdminRestoreID+`","status":"ready","phase":"verify","source":{"tenant_id":"A"},"target":{"tenant_id":"B"},"created_at":"2026-12-18T00:00:00Z","updated_at":"2026-12-18T00:00:08Z","completed_at":"2026-12-18T00:00:08Z"}`)
	}))
	defer ts.Close()
	args := []string{
		"tenant", "restore-jobs", "--server", ts.URL, "--tenant-id", "A", "--restore-id", cliAdminRestoreID,
		"--tidbcloud-public-key", "public-1", "--tidbcloud-private-key", "private-1",
	}
	stdout, _, err := captureAdminAfterBoth(t, args)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{cliAdminRestoreID, "ready", "A", "B"} {
		if !strings.Contains(stdout, want) {
			t.Fatalf("restore-jobs text missing %q:\n%s", want, stdout)
		}
	}
	stdout, _, err = captureAdminAfterBoth(t, append(append([]string(nil), args...), "--json"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(stdout, "api_key") || strings.Contains(stdout, "backup_id") {
		t.Fatalf("job query leaked retired or credential fields: %s", stdout)
	}
	var out map[string]any
	if err := json.Unmarshal([]byte(stdout), &out); err != nil || out["status"] != "ready" || out["restore_id"] != cliAdminRestoreID {
		t.Fatalf("json=%s err=%v", stdout, err)
	}
	for _, bad := range [][]string{
		{"tenant", "restore-jobs", "--server", ts.URL, "--tenant-id", "A", "--restore-id", "bad",
			"--tidbcloud-public-key", "public-1", "--tidbcloud-private-key", "private-1"},
		{"tenant", "restore-jobs", "--server", ts.URL, "--tenant-id", " A", "--restore-id", cliAdminRestoreID,
			"--tidbcloud-public-key", "public-1", "--tidbcloud-private-key", "private-1"},
		{"tenant", "restore-jobs", "--server", ts.URL, "--tenant-id", "A", "--restore-id", cliAdminRestoreID,
			"--tenant-id", "A", "--tidbcloud-public-key", "public-1", "--tidbcloud-private-key", "private-1"},
	} {
		if _, _, err := captureAdminAfterBoth(t, bad); err == nil {
			t.Errorf("accepted invalid restore-jobs arguments %q", bad)
		}
	}
}

func TestAdminTenantListShowsPublishedStatus(t *testing.T) {
	withIsolatedHome(t)
	clearProvisionEnv(t)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"tenants":[{"tenant_id":"A","status":"published","kind":"live"}],"page":1,"page_size":10}`)
	}))
	defer ts.Close()
	stdout, _, err := captureAdminAfterBoth(t, []string{
		"tenant", "list", "--server", ts.URL,
		"--tidbcloud-public-key", "public-1", "--tidbcloud-private-key", "private-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(stdout, "A") || !strings.Contains(stdout, "published") {
		t.Fatalf("tenant list output=%s", stdout)
	}
}
