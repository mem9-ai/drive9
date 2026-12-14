package client

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestAdminListTenantEventsSendsFiltersAndDecodesPage(t *testing.T) {
	var (
		gotPath     string
		gotTypes    []string
		gotStatus   string
		gotAuthor   string
		gotContains string
		gotStart    string
		gotEnd      string
		gotLimit    string
		gotBeforeID string
		gotPublic   string
		gotPrivate  string
		gotMethod   string
	)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotPath = r.URL.Path
		gotTypes = r.URL.Query()["type"]
		gotStatus = r.URL.Query().Get("status")
		gotAuthor = r.URL.Query().Get("author")
		gotContains = r.URL.Query().Get("author_contains")
		gotStart = r.URL.Query().Get("start_time")
		gotEnd = r.URL.Query().Get("end_time")
		gotLimit = r.URL.Query().Get("limit")
		gotBeforeID = r.URL.Query().Get("before_id")
		gotPublic = r.Header.Get("X-TiDBCloud-Public-Key")
		gotPrivate = r.Header.Get("X-TiDBCloud-Private-Key")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"events": [
				{
					"id": 44,
					"type": "EventGenerateFilesystemToken",
					"created_at": "2026-11-17T10:05:00.000Z",
					"status": "succeeded",
					"author": "user@example.com",
					"summary": "Filesystem token generated: ci-deploy.",
					"resource": {"kind": "token", "id": "tok-1", "name": "ci-deploy"},
					"detail": {"token_id": "tok-1", "operation_id": "op-1"}
				},
				{
					"id": 43,
					"type": "EventGenerateFilesystemToken",
					"created_at": "2026-11-17T10:05:00.000Z",
					"status": "started",
					"summary": "Generating filesystem token: ci-deploy."
				}
			],
			"total": 7,
			"next_before_id": 43
		}`))
	}))
	defer ts.Close()

	start := time.Date(2026, 1, 1, 8, 0, 0, 123456789, time.FixedZone("+08", 8*60*60))
	end := time.Date(2026, 1, 2, 0, 0, 0, 987654321, time.UTC)
	c := New(ts.URL, "")
	out, err := c.AdminListTenantEvents(context.Background(), AdminTenantEventsRequest{
		TenantID:       "tenant-1",
		PublicKey:      "public-1",
		PrivateKey:     "private-1",
		Types:          []string{"EventGenerateFilesystemToken", "EventRevokeFilesystemToken"},
		Status:         "succeeded",
		Author:         "user@example.com",
		AuthorContains: "example",
		StartTime:      &start,
		EndTime:        &end,
		Limit:          50,
		BeforeID:       45,
	})
	if err != nil {
		t.Fatalf("AdminListTenantEvents: %v", err)
	}
	if gotMethod != http.MethodGet {
		t.Fatalf("method = %q, want GET", gotMethod)
	}
	if want := "/v1/admin/tenants/tenant-1/events"; gotPath != want {
		t.Fatalf("path = %q, want %q", gotPath, want)
	}
	wantTypes := []string{"EventGenerateFilesystemToken", "EventRevokeFilesystemToken"}
	if len(gotTypes) != len(wantTypes) {
		t.Fatalf("type query = %v, want %v", gotTypes, wantTypes)
	}
	for i, want := range wantTypes {
		if gotTypes[i] != want {
			t.Fatalf("type[%d] = %q, want %q", i, gotTypes[i], want)
		}
	}
	if gotStatus != "succeeded" || gotAuthor != "user@example.com" || gotContains != "example" {
		t.Fatalf("filters = status %q author %q contains %q", gotStatus, gotAuthor, gotContains)
	}
	if gotStart != "2026-01-01T00:00:00.123456789Z" || gotEnd != "2026-01-02T00:00:00.987654321Z" {
		t.Errorf("time window = start_time %q end_time %q, want UTC spelled bounds", gotStart, gotEnd)
	}
	if gotLimit != "50" || gotBeforeID != "45" {
		t.Fatalf("paging = limit %q before_id %q", gotLimit, gotBeforeID)
	}
	if gotPublic != "public-1" || gotPrivate != "private-1" {
		t.Fatalf("headers = %q/%q", gotPublic, gotPrivate)
	}
	if out.Total != 7 || out.NextBeforeID != 43 || len(out.Events) != 2 {
		t.Fatalf("page = total %d next %d events %d", out.Total, out.NextBeforeID, len(out.Events))
	}
	first := out.Events[0]
	if first.ID != 44 || first.Type != "EventGenerateFilesystemToken" || first.Status != "succeeded" {
		t.Fatalf("event = %+v", first)
	}
	if !first.CreatedAt.Equal(time.Date(2026, 11, 17, 10, 5, 0, 0, time.UTC)) {
		t.Fatalf("created_at = %s", first.CreatedAt)
	}
	if first.Resource == nil || first.Resource.Kind != "token" || first.Resource.ID != "tok-1" || first.Resource.Name != "ci-deploy" {
		t.Fatalf("resource = %+v", first.Resource)
	}
	var detail map[string]string
	if err := json.Unmarshal(first.Detail, &detail); err != nil {
		t.Fatalf("detail decode: %v", err)
	}
	if detail["operation_id"] != "op-1" {
		t.Fatalf("detail = %v", detail)
	}
	second := out.Events[1]
	if second.Resource != nil || second.Author != "" || len(second.Detail) != 0 {
		t.Fatalf("optional fields on the second event = %+v", second)
	}
}

func TestAdminListTenantEventsOmitsEmptyFilters(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 123456789, time.UTC)
	end := time.Date(2026, 1, 2, 0, 0, 0, 987654321, time.UTC)
	for _, tc := range []struct {
		name      string
		start     *time.Time
		end       *time.Time
		wantQuery string
	}{
		{name: "neither", wantQuery: ""},
		{name: "start only", start: &start, wantQuery: "start_time=2026-01-01T00%3A00%3A00.123456789Z"},
		{name: "end only", end: &end, wantQuery: "end_time=2026-01-02T00%3A00%3A00.987654321Z"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var gotQuery string
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gotQuery = r.URL.RawQuery
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"events":[],"total":0}`))
			}))
			defer ts.Close()

			out, err := New(ts.URL, "").AdminListTenantEvents(context.Background(), AdminTenantEventsRequest{
				TenantID:  "tenant-1",
				Types:     []string{"", "  "},
				StartTime: tc.start,
				EndTime:   tc.end,
			})
			if err != nil {
				t.Fatalf("AdminListTenantEvents: %v", err)
			}
			if gotQuery != tc.wantQuery {
				t.Errorf("query = %q, want %q", gotQuery, tc.wantQuery)
			}
			if out.Total != 0 || len(out.Events) != 0 || out.NextBeforeID != 0 {
				t.Errorf("page = %+v", out)
			}
		})
	}
}

func TestAdminListTenantEventsRequiresTenant(t *testing.T) {
	_, err := New("http://example.invalid", "").AdminListTenantEvents(context.Background(), AdminTenantEventsRequest{})
	if err == nil || !strings.Contains(err.Error(), "tenant id is required") {
		t.Fatalf("error = %v, want tenant id requirement", err)
	}
}

func TestAdminListTenantEventsSurfacesAPIError(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(map[string]any{"error": "invalid status \"done\""})
	}))
	defer ts.Close()

	_, err := New(ts.URL, "").AdminListTenantEvents(context.Background(), AdminTenantEventsRequest{TenantID: "tenant-1", Status: "done"})
	if err == nil {
		t.Fatal("error = nil, want API error")
	}
	var statusErr *StatusError
	if !errors.As(err, &statusErr) || statusErr.StatusCode != http.StatusBadRequest {
		t.Fatalf("error = %v, want a 400 StatusError", err)
	}
	if !strings.Contains(statusErr.Message, "invalid status") {
		t.Fatalf("message = %q", statusErr.Message)
	}
}
