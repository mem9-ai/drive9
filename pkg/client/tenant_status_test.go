package client

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestGetTenantStatusFetchesFreshStatus(t *testing.T) {
	var status atomic.Value
	status.Store("active")
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/status" {
			t.Errorf("unexpected path %s", r.URL.Path)
		}
		calls.Add(1)
		_, _ = w.Write([]byte(`{"status":"` + status.Load().(string) + `","max_upload_bytes":1024,"inline_threshold":16}`))
	}))
	defer srv.Close()
	c := New(srv.URL, "key")
	if c.statusBody.Load() != nil {
		t.Fatal("status cached before fetch")
	}
	c.Warm(context.Background())
	if body := c.statusBody.Load(); body == nil || body.Status != "active" || calls.Load() != 1 {
		t.Fatal("Warm did not cache the initial active response")
	}
	status.Store("publishing")
	got, err := c.GetTenantStatus(context.Background())
	if err != nil || got != "publishing" || calls.Load() != 2 {
		t.Fatalf("fresh status = %q err=%v calls=%d", got, err, calls.Load())
	}
}

func TestGetTenantStatusInitializesCapabilitiesOnce(t *testing.T) {
	var calls atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		switch calls.Add(1) {
		case 1:
			_, _ = w.Write([]byte(`{"status":"active","max_upload_bytes":1024,"inline_threshold":16}`))
		default:
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer s.Close()
	c := New(s.URL, "key")
	if status, err := c.GetTenantStatus(t.Context()); err != nil || status != "active" {
		t.Fatalf("initial status=%q error=%v", status, err)
	}
	c.Warm(t.Context())
	if calls.Load() != 1 || c.statusMax.Load() != 1024 || c.statusInline.Load() != 16 {
		t.Fatalf("requests=%d upload=%d inline=%d", calls.Load(), c.statusMax.Load(), c.statusInline.Load())
	}
	if status, err := c.GetTenantStatus(t.Context()); err == nil || status != "" || calls.Load() != 2 {
		t.Fatalf("fresh lookup used cached active: status=%q error=%v", status, err)
	}
}

func TestGetTenantStatusRejectsOmittedStatus(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"max_upload_bytes":1}`))
	}))
	defer srv.Close()
	if _, err := New(srv.URL, "key").GetTenantStatus(context.Background()); err == nil {
		t.Fatal("missing status accepted")
	}
}
