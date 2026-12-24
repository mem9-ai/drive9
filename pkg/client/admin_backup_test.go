package client

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// TestAdminBackupClientRoundTrip pins the wire contract of the backup/restore
// endpoints: the paths the server serves, the control-plane headers every call
// carries, and the shape each answer is decoded from. A change to any of them is
// a change clients would break on.
func TestAdminBackupClientRoundTrip(t *testing.T) {
	const (
		tenantID  = "tnt_1"
		backupID  = "bk_1"
		restoreID = "rs_1"
		targetID  = "tnt_2"
	)
	var calls, authedCalls int
	seen := map[string]int{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Every call must carry the control-plane headers; one authenticated request
		// would not catch a method that forgot them.
		calls++
		if r.Header.Get("X-TiDBCloud-Public-Key") == "pub" && r.Header.Get("X-TiDBCloud-Private-Key") == "priv" {
			authedCalls++
		}
		key := r.Method + " " + r.URL.Path
		seen[key]++
		switch key {
		case "GET /v1/admin/tenants/tnt_1/backups":
			if got := r.URL.Query().Get("limit"); got != "5" {
				t.Errorf("list limit = %q, want 5", got)
			}
			if got := r.URL.Query().Get("before"); got != "2026-01-02T03:04:05Z" {
				t.Errorf("list before = %q", got)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items":       []any{map[string]any{"backup_id": backupID, "tenant_id": tenantID, "status": "ready", "row_count": 10, "object_count": 1}},
				"next_before": "2026-01-02T03:04:05Z",
			})
		case "POST /v1/admin/tenants/tnt_1/backups":
			raw, _ := io.ReadAll(r.Body)
			if strings.TrimSpace(string(raw)) != "{}" {
				t.Errorf("default create body = %s", raw)
			}
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(map[string]any{"backup_id": backupID, "backup_name": "backup-20261201-000000.000", "tenant_id": tenantID, "status": "pending", "phase": "queued"})
		case "GET /v1/admin/tenants/tnt_1/backups/bk_1":
			_ = json.NewEncoder(w).Encode(map[string]any{"backup_id": backupID, "status": "failed", "last_error": "boom"})
		case "DELETE /v1/admin/tenants/tnt_1/backups/bk_1":
			w.WriteHeader(http.StatusNoContent)
		case "POST /v1/admin/tenants/tnt_1/backups/bk_1/restore-jobs":
			raw, _ := io.ReadAll(r.Body)
			var body struct {
				DisplayName string            `json:"display_name"`
				Label       map[string]string `json:"label"`
			}
			if err := json.Unmarshal(raw, &body); err != nil || body.DisplayName != "restored-workspace" || body.Label["team"] != "ai" {
				t.Errorf("restore body = %s", raw)
			}
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"restore_id": restoreID, "backup_id": backupID, "status": "pending",
				"source": map[string]any{"tenant_id": tenantID, "display_name": "source-workspace"},
				"target": map[string]any{"tenant_id": targetID, "display_name": "restored-workspace", "api_key": "target-owner-token"},
			})
		case "GET /v1/admin/tenants/tnt_1/backups/bk_1/restore-jobs":
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{map[string]any{
				"restore_id": restoreID, "status": "ready",
				"source": map[string]any{"tenant_id": tenantID},
				"target": map[string]any{"tenant_id": targetID},
			}}})
		case "GET /v1/admin/tenants/tnt_1/backups/bk_1/restore-jobs/rs_1":
			_ = json.NewEncoder(w).Encode(map[string]any{"restore_id": restoreID, "status": "ready",
				"source": map[string]any{"tenant_id": tenantID}, "target": map[string]any{"tenant_id": targetID}})
		case "GET /v1/admin/tenants/tnt_1/backup-setting":
			_ = json.NewEncoder(w).Encode(map[string]any{"tenant_id": tenantID, "retention": map[string]any{"days": 7}})
		case "PUT /v1/admin/tenants/tnt_1/backup-setting":
			raw, _ := io.ReadAll(r.Body)
			var body struct {
				Retention struct {
					Days int `json:"days"`
				} `json:"retention"`
			}
			if err := json.Unmarshal(raw, &body); err != nil || body.Retention.Days != 30 {
				t.Errorf("retention body = %s", raw)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"tenant_id": tenantID, "retention": map[string]any{"days": 30}})
		default:
			t.Errorf("unexpected call %s", key)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	c := New(srv.URL, "")

	ctx := context.Background()
	created, err := c.AdminCreateBackup(ctx, tenantID, "pub", "priv")
	if err != nil || created.BackupID != backupID || created.BackupName != "backup-20261201-000000.000" || created.Status != "pending" {
		t.Fatalf("create = %+v, %v", created, err)
	}
	page, err := c.AdminListBackups(ctx, tenantID, "pub", "priv", 5, time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))
	if err != nil || len(page.Items) != 1 || page.NextBefore == nil {
		t.Fatalf("list = %+v, %v", page, err)
	}
	got, err := c.AdminGetBackup(ctx, tenantID, backupID, "pub", "priv")
	if err != nil || got.Status != "failed" || got.LastError != "boom" {
		t.Fatalf("get = %+v, %v", got, err)
	}
	if err := c.AdminDeleteBackup(ctx, tenantID, backupID, "pub", "priv"); err != nil {
		t.Fatalf("delete: %v", err)
	}
	restore, err := c.AdminCreateRestore(ctx, tenantID, backupID, AdminRestoreCreateRequest{
		DisplayName: "restored-workspace", Label: map[string]string{"team": "ai"},
	}, "pub", "priv")
	if err != nil || restore.RestoreID != restoreID || restore.Target.TenantID != targetID {
		t.Fatalf("restore = %+v, %v", restore, err)
	}
	if restore.Source.DisplayName != "source-workspace" || restore.Target.DisplayName != "restored-workspace" || restore.Target.APIKey != "target-owner-token" {
		t.Fatalf("restore source/target fields = %+v", restore)
	}
	restores, err := c.AdminListRestores(ctx, tenantID, backupID, "pub", "priv")
	if err != nil || len(restores.Items) != 1 || restores.Items[0].RestoreID != restoreID {
		t.Fatalf("restores = %+v, %v", restores, err)
	}
	one, err := c.AdminGetRestore(ctx, tenantID, backupID, restoreID, "pub", "priv")
	if err != nil || one.Status != "ready" {
		t.Fatalf("get restore = %+v, %v", one, err)
	}
	setting, err := c.AdminGetBackupSetting(ctx, tenantID, "pub", "priv")
	if err != nil || setting.Retention.Days != 7 {
		t.Fatalf("setting = %+v, %v", setting, err)
	}
	updated, err := c.AdminSetBackupRetention(ctx, tenantID, 30, "pub", "priv")
	if err != nil || updated.Retention.Days != 30 {
		t.Fatalf("set retention = %+v, %v", updated, err)
	}
	if calls == 0 || authedCalls != calls {
		t.Fatalf("%d of %d calls carried the control-plane key headers", authedCalls, calls)
	}
	for _, key := range []string{
		"POST /v1/admin/tenants/tnt_1/backups",
		"GET /v1/admin/tenants/tnt_1/backups",
		"GET /v1/admin/tenants/tnt_1/backups/bk_1",
		"DELETE /v1/admin/tenants/tnt_1/backups/bk_1",
		"POST /v1/admin/tenants/tnt_1/backups/bk_1/restore-jobs",
		"GET /v1/admin/tenants/tnt_1/backups/bk_1/restore-jobs",
		"GET /v1/admin/tenants/tnt_1/backups/bk_1/restore-jobs/rs_1",
		"GET /v1/admin/tenants/tnt_1/backup-setting",
		"PUT /v1/admin/tenants/tnt_1/backup-setting",
	} {
		if seen[key] != 1 {
			t.Errorf("%s called %d times, want 1", key, seen[key])
		}
	}
}

// TestAdminSetBackupRetentionRejectsOutOfRange pins the local clamp: the server
// refuses these values too, but a typo'd --days should not spend a round trip.
func TestAdminSetBackupRetentionRejectsOutOfRange(t *testing.T) {
	requests := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		t.Errorf("invalid retention made a request: %s %s", r.Method, r.URL.RequestURI())
	}))
	defer srv.Close()
	c := New(srv.URL, "")
	for _, days := range []int{0, -1, 31} {
		_, err := c.AdminSetBackupRetention(context.Background(), "tnt_1", days, "pub", "priv")
		if err == nil || !strings.Contains(err.Error(), "between 1 and 30") {
			t.Fatalf("days=%d error = %v, want local range validation", days, err)
		}
	}
	if requests != 0 {
		t.Fatalf("invalid retention made %d request(s), want 0", requests)
	}
}

// TestAdminBackupTerminalStatuses pins which statuses end a --wait, and which of
// them count as success. A materialized archive is still restorable, and a
// rolled_back restore leaves the target failed, so the two must not be conflated.
func TestAdminBackupTerminalStatuses(t *testing.T) {
	for status, want := range map[string][2]bool{
		"pending":      {false, false},
		"snapshotting": {false, false},
		"ready":        {true, true},
		"materialized": {true, true},
		"failed":       {true, false},
	} {
		done, ok := AdminBackupDone(status)
		if done != want[0] || ok != want[1] {
			t.Errorf("AdminBackupDone(%q) = %v,%v want %v,%v", status, done, ok, want[0], want[1])
		}
	}
	for status, want := range map[string][2]bool{
		"pending":     {false, false},
		"verifying":   {false, false},
		"ready":       {true, true},
		"failed":      {true, false},
		"rolled_back": {true, false},
	} {
		done, ok := AdminRestoreDone(status)
		if done != want[0] || ok != want[1] {
			t.Errorf("AdminRestoreDone(%q) = %v,%v want %v,%v", status, done, ok, want[0], want[1])
		}
	}
}

// TestAdminBackupRejectsEmptyIDsLocally pins the guard against a silent misroute:
// the server splits control-plane paths after trimming slashes, so an empty id
// turns into a different endpoint (an empty backup id hits the list handler and
// decodes into a zero-value row with a nil error). The check must happen before
// the request, so the test server must never be called.
func TestAdminBackupRejectsEmptyIDsLocally(t *testing.T) {
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()
	c := New(srv.URL, "")
	ctx := context.Background()

	cases := []struct {
		name string
		call func() error
	}{
		{"create empty tenant", func() error { _, err := c.AdminCreateBackup(ctx, "  ", "pub", "priv"); return err }},
		{"list empty tenant", func() error { _, err := c.AdminListBackups(ctx, "", "pub", "priv", 10, time.Time{}); return err }},
		{"get empty backup", func() error { _, err := c.AdminGetBackup(ctx, "tnt_1", "", "pub", "priv"); return err }},
		{"delete empty backup", func() error { return c.AdminDeleteBackup(ctx, "tnt_1", "", "pub", "priv") }},
		{"restore empty backup", func() error {
			_, err := c.AdminCreateRestore(ctx, "tnt_1", "", AdminRestoreCreateRequest{}, "pub", "priv")
			return err
		}},
		{"list restore jobs empty backup", func() error { _, err := c.AdminListRestores(ctx, "tnt_1", "", "pub", "priv"); return err }},
		{"get restore empty restore id", func() error {
			_, err := c.AdminGetRestore(ctx, "tnt_1", "bk_1", "", "pub", "priv")
			return err
		}},
		{"get setting empty tenant", func() error { _, err := c.AdminGetBackupSetting(ctx, "", "pub", "priv"); return err }},
		{"set retention empty tenant", func() error {
			_, err := c.AdminSetBackupRetention(ctx, "", 30, "pub", "priv")
			return err
		}},
		{"delete dot backup id", func() error { return c.AdminDeleteBackup(ctx, "tnt_1", ".", "pub", "priv") }},
		{"delete dotdot backup id", func() error { return c.AdminDeleteBackup(ctx, "tnt_1", "..", "pub", "priv") }},
		{"get slash backup id", func() error { _, err := c.AdminGetBackup(ctx, "tnt_1", "bk_1/restore-jobs", "pub", "priv"); return err }},
		{"get backslash backup id", func() error { _, err := c.AdminGetBackup(ctx, "tnt_1", `bk\1`, "pub", "priv"); return err }},
		{"get dot restore id", func() error { _, err := c.AdminGetRestore(ctx, "tnt_1", "bk_1", ".", "pub", "priv"); return err }},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.call(); err == nil {
				t.Fatal("accepted an empty required id")
			}
		})
	}
	if calls != 0 {
		t.Fatalf("%d requests were sent for calls that must fail locally", calls)
	}
}

// TestAdminBackupEscapesPathSegments pins the escaping: an id is one path segment
// whatever it contains, so a slash or a space cannot address another endpoint.
func TestAdminBackupEscapesPathSegments(t *testing.T) {
	var gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.EscapedPath()
		_ = json.NewEncoder(w).Encode(map[string]any{"backup_id": "bk_1", "status": "ready"})
	}))
	defer srv.Close()
	c := New(srv.URL, "")
	if _, err := c.AdminGetBackup(context.Background(), " t 1?x ", " b 2#y ", "pub", "priv"); err != nil {
		t.Fatal(err)
	}
	if want := "/v1/admin/tenants/t%201%3Fx/backups/b%202%23y"; gotPath != want {
		t.Fatalf("path = %q, want %q", gotPath, want)
	}
}

// TestAdminBackupOmitsTenantBearer pins the credential isolation: a client built
// with a tenant API key must not attach it to a control-plane call, or the server
// answers "ambiguous credentials".
func TestAdminBackupOmitsTenantBearer(t *testing.T) {
	var authorization string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		authorization = r.Header.Get("Authorization")
		if r.Header.Get("X-TiDBCloud-Public-Key") != "pub" {
			t.Errorf("control-plane headers missing: %v", r.Header)
		}
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]any{"backup_id": "bk_1", "status": "pending"})
	}))
	defer srv.Close()
	c := New(srv.URL, "drive9_tenant_key")
	if _, err := c.AdminCreateBackup(context.Background(), "tnt_1", "pub", "priv"); err != nil {
		t.Fatal(err)
	}
	if authorization != "" {
		t.Fatalf("control-plane request carried Authorization %q", authorization)
	}
}

// TestAdminBackupRefusesRedirects pins the path-traversal guard: a same-origin 307
// (ServeMux's cleaner answering an id like "..") must be refused, not followed with
// the control-plane credentials attached.
func TestAdminBackupRefusesRedirects(t *testing.T) {
	var hits int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits++
		http.Redirect(w, r, "/v1/admin/tenants/tnt_1", http.StatusTemporaryRedirect)
	}))
	defer srv.Close()
	c := New(srv.URL, "")
	if err := c.AdminDeleteBackup(context.Background(), "tnt_1", "bk_1", "pub", "priv"); err == nil {
		t.Fatal("a 307 was followed")
	}
	if hits != 1 {
		t.Fatalf("%d requests were sent; the redirect was followed", hits)
	}
}
