package cli

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestAdminTenantEventsHelpDocumentsCommandAndFlags(t *testing.T) {
	t.Setenv("HOME", t.TempDir())

	stdout, err := captureStdoutE(t, func() error {
		return Admin([]string{"--help"})
	})
	if err != nil {
		t.Fatalf("Admin help: %v", err)
	}
	if !strings.Contains(stdout, "tenant events --tenant-id ID") {
		t.Fatalf("admin help missing the events command:\n%s", stdout)
	}

	stdout, err = captureStdoutE(t, func() error {
		return Admin([]string{"tenant", "events", "--help"})
	})
	if err != nil {
		t.Fatalf("events help: %v", err)
	}
	for _, want := range []string{
		"usage: drive9 admin tenant events",
		"--tenant-id ID",
		"--type EVENT",
		"--status STATUS",
		"--author AUTHOR",
		"--author-contains TEXT",
		"--start-time TIME",
		"--end-time TIME",
		"--limit N",
		"--before-id ID",
		"--all",
		"--json",
		"EventCreateFilesystem",
		"EventUpdateMigrationFilesystemState",
	} {
		if !strings.Contains(stdout, want) {
			t.Fatalf("events help missing %q:\n%s", want, stdout)
		}
	}
}

func TestAdminTenantEventsPrintsTableAndSendsFilters(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	clearProvisionEnv(t)

	var (
		gotPath     string
		gotTypes    []string
		gotStatus   string
		gotAuthor   string
		gotContains string
		gotStart    string
		gotEnd      string
		gotLimit    string
		gotPublic   string
		gotPrivate  string
	)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotTypes = r.URL.Query()["type"]
		gotStatus = r.URL.Query().Get("status")
		gotAuthor = r.URL.Query().Get("author")
		gotContains = r.URL.Query().Get("author_contains")
		gotStart = r.URL.Query().Get("start_time")
		gotEnd = r.URL.Query().Get("end_time")
		gotLimit = r.URL.Query().Get("limit")
		gotPublic = r.Header.Get("X-TiDBCloud-Public-Key")
		gotPrivate = r.Header.Get("X-TiDBCloud-Private-Key")
		_, _ = w.Write([]byte(`{
			"events": [
				{
					"id": 44,
					"type": "EventGenerateFilesystemToken",
					"created_at": "2026-11-17T10:05:00.000Z",
					"status": "succeeded",
					"author": "user@example.com",
					"summary": "Filesystem token generated: ci-deploy."
				},
				{
					"id": 43,
					"type": "EventGenerateFilesystemToken",
					"created_at": "2026-11-17T10:05:00.700Z",
					"status": "started",
					"author": "user@example.com",
					"summary": "Generating filesystem token: ci-deploy."
				}
			],
			"total": 4,
			"next_before_id": 43
		}`))
	}))
	defer ts.Close()

	var stderr string
	stdout, err := captureStdoutE(t, func() error {
		var inner error
		stderr, inner = captureStderrE(t, func() error {
			return Admin([]string{
				"tenant", "events",
				"--server", ts.URL,
				"--tenant-id", "tenant-1",
				"--type", "EventGenerateFilesystemToken,EventRevokeFilesystemToken",
				"--type", "EventDeleteFilesystem",
				"--status", "succeeded",
				"--author", "user@example.com",
				"--author-contains", "example",
				"--start-time", "2026-01-01T08:00:00.123456789+08:00",
				"--end-time", "2026-01-02T00:00:00Z",
				"--limit", "2",
				"--tidbcloud-public-key", "public-1",
				"--tidbcloud-private-key", "private-1",
			})
		})
		return inner
	})
	if err != nil {
		t.Fatalf("Admin tenant events: %v", err)
	}
	if want := "/v1/admin/tenants/tenant-1/events"; gotPath != want {
		t.Fatalf("path = %q, want %q", gotPath, want)
	}
	wantTypes := []string{"EventGenerateFilesystemToken", "EventRevokeFilesystemToken", "EventDeleteFilesystem"}
	if len(gotTypes) != len(wantTypes) {
		t.Fatalf("type query = %v, want %v", gotTypes, wantTypes)
	}
	for i, want := range wantTypes {
		if gotTypes[i] != want {
			t.Fatalf("type[%d] = %q, want %q", i, gotTypes[i], want)
		}
	}
	if gotStatus != "succeeded" || gotAuthor != "user@example.com" || gotContains != "example" || gotLimit != "2" {
		t.Fatalf("filters = status %q author %q contains %q limit %q", gotStatus, gotAuthor, gotContains, gotLimit)
	}
	if gotStart != "2026-01-01T00:00:00.123456789Z" || gotEnd != "2026-01-02T00:00:00Z" {
		t.Errorf("time window = start_time %q end_time %q, want UTC spelled bounds", gotStart, gotEnd)
	}
	if gotPublic != "public-1" || gotPrivate != "private-1" {
		t.Fatalf("headers = %q/%q", gotPublic, gotPrivate)
	}
	for _, want := range []string{
		"ID", "TIME", "TYPE", "STATUS", "AUTHOR", "SUMMARY",
		"44", "2026-11-17T10:05:00Z", "2026-11-17T10:05:00.7Z", "EventGenerateFilesystemToken", "succeeded",
		"Filesystem token generated: ci-deploy.",
		"started",
	} {
		if !strings.Contains(stdout, want) {
			t.Fatalf("stdout missing %q:\n%s", want, stdout)
		}
	}
	for _, want := range []string{"shown 2 of 4 events", "--before-id 43"} {
		if !strings.Contains(stderr, want) {
			t.Fatalf("stderr missing %q:\n%s", want, stderr)
		}
	}
}

func TestAdminTenantEventsAllWalksPages(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	clearProvisionEnv(t)

	var beforeIDs []string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		before := r.URL.Query().Get("before_id")
		beforeIDs = append(beforeIDs, before)
		switch before {
		case "":
			_, _ = w.Write([]byte(`{"events":[{"id":9,"type":"EventCreateFilesystem","created_at":"2026-11-17T10:00:00Z","status":"succeeded","summary":"Filesystem created: 9."}],"total":2,"next_before_id":9}`))
		case "9":
			_, _ = w.Write([]byte(`{"events":[{"id":8,"type":"EventCreateFilesystem","created_at":"2026-11-17T09:00:00Z","status":"succeeded","summary":"Filesystem created: 8."}],"total":2}`))
		default:
			t.Fatalf("unexpected before_id %q", before)
		}
	}))
	defer ts.Close()

	stdout, err := captureStdoutE(t, func() error {
		return Admin([]string{
			"tenant", "events",
			"--server", ts.URL,
			"--tenant-id", "tenant-1",
			"--tidbcloud-public-key", "public-1",
			"--tidbcloud-private-key", "private-1",
			"--all",
			"--json",
		})
	})
	if err != nil {
		t.Fatalf("Admin tenant events --all: %v", err)
	}
	if len(beforeIDs) != 2 || beforeIDs[0] != "" || beforeIDs[1] != "9" {
		t.Fatalf("before_id sequence = %v, want [\"\" \"9\"]", beforeIDs)
	}
	var out struct {
		Events       []map[string]any `json:"events"`
		Total        int64            `json:"total"`
		NextBeforeID uint64           `json:"next_before_id"`
	}
	if err := json.Unmarshal([]byte(stdout), &out); err != nil {
		t.Fatalf("decode JSON output: %v\n%s", err, stdout)
	}
	if len(out.Events) != 2 || out.Total != 2 || out.NextBeforeID != 0 {
		t.Fatalf("merged page = %+v", out)
	}
	if out.Events[0]["id"] != float64(9) || out.Events[1]["id"] != float64(8) {
		t.Fatalf("merged order = %+v", out.Events)
	}
}

func TestAdminTenantEventsAllAsksForTheLargestPage(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	clearProvisionEnv(t)

	var gotLimit string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotLimit = r.URL.Query().Get("limit")
		_, _ = w.Write([]byte(`{"events":[{"id":9,"type":"EventCreateFilesystem","created_at":"2026-11-17T10:00:00Z","status":"succeeded","summary":"Filesystem created: 9."}],"total":1}`))
	}))
	defer ts.Close()

	if _, err := captureStdoutE(t, func() error {
		return Admin([]string{
			"tenant", "events",
			"--server", ts.URL,
			"--tenant-id", "tenant-1",
			"--tidbcloud-public-key", "public-1",
			"--tidbcloud-private-key", "private-1",
			"--all",
		})
	}); err != nil {
		t.Fatalf("Admin tenant events --all: %v", err)
	}
	if gotLimit != "200" {
		t.Fatalf("limit = %q, want the largest page so the walk costs the fewest requests", gotLimit)
	}
}

func TestAdminTenantEventsAllWalksFromTheGivenCursor(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	clearProvisionEnv(t)

	var beforeIDs []string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		before := r.URL.Query().Get("before_id")
		beforeIDs = append(beforeIDs, before)
		if before == "100" {
			_, _ = w.Write([]byte(`{"events":[{"id":90,"type":"EventCreateFilesystem","created_at":"2026-11-17T10:00:00Z","status":"succeeded","summary":"Filesystem created: 90."}],"total":2,"next_before_id":90}`))
			return
		}
		_, _ = w.Write([]byte(`{"events":[{"id":80,"type":"EventCreateFilesystem","created_at":"2026-11-17T09:00:00Z","status":"succeeded","summary":"Filesystem created: 80."}],"total":2}`))
	}))
	defer ts.Close()

	stdout, err := captureStdoutE(t, func() error {
		return Admin([]string{
			"tenant", "events",
			"--server", ts.URL,
			"--tenant-id", "tenant-1",
			"--tidbcloud-public-key", "public-1",
			"--tidbcloud-private-key", "private-1",
			"--before-id", "100",
			"--all",
			"--json",
		})
	})
	if err != nil {
		t.Fatalf("Admin tenant events --all --before-id: %v", err)
	}
	if len(beforeIDs) != 2 || beforeIDs[0] != "100" || beforeIDs[1] != "90" {
		t.Fatalf("before_id sequence = %v, want [100 90]", beforeIDs)
	}
	if !strings.Contains(stdout, `"total": 2`) || strings.Contains(stdout, "next_before_id") {
		t.Fatalf("stdout = %q, want a drained merged page", stdout)
	}
}

func TestAdminTenantEventsAllRejectsANonAdvancingCursor(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	clearProvisionEnv(t)

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Every page claims the same cursor, so a walk that trusted it would
		// append the same event forever and report a partial log as complete.
		_, _ = w.Write([]byte(`{"events":[{"id":9,"type":"EventCreateFilesystem","created_at":"2026-11-17T10:00:00Z","status":"succeeded","summary":"Filesystem created: 9."}],"total":5,"next_before_id":9}`))
	}))
	defer ts.Close()

	_, err := captureStdoutE(t, func() error {
		return Admin([]string{
			"tenant", "events",
			"--server", ts.URL,
			"--tenant-id", "tenant-1",
			"--tidbcloud-public-key", "public-1",
			"--tidbcloud-private-key", "private-1",
			"--all",
		})
	})
	if err == nil || !strings.Contains(err.Error(), "pagination did not advance") {
		t.Fatalf("error = %v, want the non-advancing cursor rejection", err)
	}
}

func TestAdminTenantEventsJSONOutputIsRawResponse(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	clearProvisionEnv(t)

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"events":[{"id":7,"type":"EventDeleteFilesystem","created_at":"2026-11-17T10:00:00Z","status":"started","author":"system","summary":"Deleting filesystem: 7.","detail":{"operation_id":"op-7"}}],"total":1}`))
	}))
	defer ts.Close()

	stdout, err := captureStdoutE(t, func() error {
		return Admin([]string{
			"tenant", "events",
			"--server", ts.URL,
			"--tenant-id", "tenant-1",
			"--tidbcloud-public-key", "public-1",
			"--tidbcloud-private-key", "private-1",
			"--json",
		})
	})
	if err != nil {
		t.Fatalf("Admin tenant events --json: %v", err)
	}
	var out struct {
		Events []struct {
			ID     uint64            `json:"id"`
			Status string            `json:"status"`
			Detail map[string]string `json:"detail"`
		} `json:"events"`
		Total int64 `json:"total"`
	}
	if err := json.Unmarshal([]byte(stdout), &out); err != nil {
		t.Fatalf("decode JSON output: %v\n%s", err, stdout)
	}
	if out.Total != 1 || len(out.Events) != 1 || out.Events[0].ID != 7 || out.Events[0].Status != "started" {
		t.Fatalf("unexpected JSON output: %+v", out)
	}
	if out.Events[0].Detail["operation_id"] != "op-7" {
		t.Fatalf("detail = %+v", out.Events[0].Detail)
	}
}

func TestAdminTenantEventsEmptyResultPrintsNoTable(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	clearProvisionEnv(t)

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"events":[],"total":0}`))
	}))
	defer ts.Close()

	var stderr string
	stdout, err := captureStdoutE(t, func() error {
		var inner error
		stderr, inner = captureStderrE(t, func() error {
			return Admin([]string{
				"tenant", "events",
				"--server", ts.URL,
				"--tenant-id", "tenant-1",
				"--tidbcloud-public-key", "public-1",
				"--tidbcloud-private-key", "private-1",
			})
		})
		return inner
	})
	if err != nil {
		t.Fatalf("Admin tenant events: %v", err)
	}
	if strings.TrimSpace(stdout) != "" {
		t.Fatalf("stdout = %q, want empty", stdout)
	}
	if !strings.Contains(stderr, "no events match this query") {
		t.Fatalf("stderr = %q, want the empty-result notice", stderr)
	}
}

func TestAdminTenantEventsSurfacesAPIError(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	clearProvisionEnv(t)

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(map[string]any{"error": "invalid type \"EventNope\""})
	}))
	defer ts.Close()

	_, err := captureStdoutE(t, func() error {
		return Admin([]string{
			"tenant", "events",
			"--server", ts.URL,
			"--tenant-id", "tenant-1",
			"--tidbcloud-public-key", "public-1",
			"--tidbcloud-private-key", "private-1",
		})
	})
	if err == nil {
		t.Fatal("expected an error")
	}
	for _, want := range []string{"HTTP 400", "invalid type"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error = %q, want it to contain %q", err, want)
		}
	}
}

func TestAdminTenantEventsRejectsBadFlags(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	clearProvisionEnv(t)

	for _, tc := range []struct {
		name    string
		args    []string
		wantErr string
	}{
		{name: "zero limit", args: []string{"--tenant-id", "t", "--limit", "0"}, wantErr: "--limit must be a positive integer"},
		{name: "oversized limit", args: []string{"--tenant-id", "t", "--limit", "201"}, wantErr: "--limit must be at most 200"},
		{name: "unknown status", args: []string{"--tenant-id", "t", "--status", "Succeeded"}, wantErr: "--status must be one of started, succeeded, failed, cancelled, skipped"},
		{name: "zero cursor", args: []string{"--tenant-id", "t", "--before-id", "0"}, wantErr: "--before-id must be a positive integer"},
		{name: "bad cursor", args: []string{"--tenant-id", "t", "--before-id", "later"}, wantErr: "--before-id must be a positive integer"},
		{name: "unknown flag", args: []string{"--tenant-id", "t", "--nope"}, wantErr: "unknown flag"},
		{name: "empty type", args: []string{"--tenant-id", "t", "--type", ""}, wantErr: "--type must not be empty"},
		{name: "empty type list", args: []string{"--tenant-id", "t", "--type", " , "}, wantErr: "--type must not be empty"},
		{name: "empty status", args: []string{"--tenant-id", "t", "--status", ""}, wantErr: "--status must not be empty"},
		{name: "empty author", args: []string{"--tenant-id", "t", "--author", ""}, wantErr: "--author must not be empty"},
		{name: "empty author-contains", args: []string{"--tenant-id", "t", "--author-contains", ""}, wantErr: "--author-contains must not be empty"},
		{name: "empty start-time", args: []string{"--tenant-id", "t", "--start-time", ""}, wantErr: "--start-time must not be empty"},
		{name: "empty end-time", args: []string{"--tenant-id", "t", "--end-time", ""}, wantErr: "--end-time must not be empty"},
		{name: "bad start-time", args: []string{"--tenant-id", "t", "--start-time", "yesterday"}, wantErr: "--start-time must be an RFC3339 timestamp"},
		{name: "bad end-time", args: []string{"--tenant-id", "t", "--end-time", "2026-01-01"}, wantErr: "--end-time must be an RFC3339 timestamp"},
		{name: "start-time offset hour", args: []string{"--tenant-id", "t", "--start-time", "2026-01-01T00:00:00+24:00"}, wantErr: "--start-time must be an RFC3339 timestamp"},
		{name: "end-time offset minute", args: []string{"--tenant-id", "t", "--end-time", "2026-01-01T00:00:00+00:60"}, wantErr: "--end-time must be an RFC3339 timestamp"},
		{name: "start-time negative offset hour", args: []string{"--tenant-id", "t", "--start-time", "2026-01-01T00:00:00-24:00"}, wantErr: "--start-time must be an RFC3339 timestamp"},
		{name: "end-time negative offset minute", args: []string{"--tenant-id", "t", "--end-time", "2026-01-01T00:00:00-00:60"}, wantErr: "--end-time must be an RFC3339 timestamp"},
		{name: "reversed time window", args: []string{"--tenant-id", "t", "--start-time", "2026-01-02T00:00:00Z", "--end-time", "2026-01-01T00:00:00Z"}, wantErr: "--start-time must not be after --end-time"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := captureStdoutE(t, func() error {
				return Admin(append([]string{"tenant", "events"}, tc.args...))
			})
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error = %v, want it to contain %q", err, tc.wantErr)
			}
		})
	}
}

func TestAdminTenantEventsAcceptsEqualBounds(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	clearProvisionEnv(t)

	var gotStart, gotEnd string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotStart = r.URL.Query().Get("start_time")
		gotEnd = r.URL.Query().Get("end_time")
		_, _ = w.Write([]byte(`{"events":[],"total":0}`))
	}))
	defer ts.Close()

	if _, err := captureStdoutE(t, func() error {
		return Admin([]string{
			"tenant", "events",
			"--server", ts.URL,
			"--tenant-id", "tenant-1",
			"--tidbcloud-public-key", "public-1",
			"--tidbcloud-private-key", "private-1",
			"--start-time", "2026-01-01T00:00:00.5Z",
			"--end-time", "2026-01-01T00:00:00.5Z",
		})
	}); err != nil {
		t.Fatalf("Admin tenant events equal bounds: %v", err)
	}
	if gotStart != "2026-01-01T00:00:00.5Z" || gotEnd != "2026-01-01T00:00:00.5Z" {
		t.Errorf("bounds = start_time %q end_time %q, want the equal fractional instant", gotStart, gotEnd)
	}
}

func TestAdminTenantEventsForwardsLoneTimeBound(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	clearProvisionEnv(t)

	for _, tc := range []struct {
		name      string
		flag      string
		value     string
		wantQuery string
	}{
		{name: "start only", flag: "--start-time", value: "2026-01-01T00:00:00.5Z", wantQuery: "start_time=2026-01-01T00%3A00%3A00.5Z"},
		{name: "end only", flag: "--end-time", value: "2026-01-02T00:00:00Z", wantQuery: "end_time=2026-01-02T00%3A00%3A00Z"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var gotQuery string
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gotQuery = r.URL.RawQuery
				_, _ = w.Write([]byte(`{"events":[],"total":0}`))
			}))
			defer ts.Close()

			if _, err := captureStdoutE(t, func() error {
				return Admin([]string{
					"tenant", "events",
					"--server", ts.URL,
					"--tenant-id", "tenant-1",
					"--tidbcloud-public-key", "public-1",
					"--tidbcloud-private-key", "private-1",
					tc.flag, tc.value,
				})
			}); err != nil {
				t.Fatalf("Admin tenant events lone %s: %v", tc.flag, err)
			}
			if gotQuery != tc.wantQuery {
				t.Errorf("query = %q, want only %s", gotQuery, tc.wantQuery)
			}
		})
	}
}
