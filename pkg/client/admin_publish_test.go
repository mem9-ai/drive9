package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestAdminPublishTenantHTTP(t *testing.T) {
	for _, tc := range []struct{ path, body, extra string }{
		{"/publish", "{}", ""},
		{"/publish/set-visibility", `{"visibility":"region"}`, `,"publish_visibility":"region"`},
	} {
		t.Run(tc.path, func(t *testing.T) {
			var requests atomic.Int32
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				body, err := io.ReadAll(r.Body)
				if err != nil || r.Method != "POST" || r.RequestURI != "/v1/admin/tenants/fs_1"+tc.path || string(body) != tc.body {
					t.Errorf("unexpected request %s %s %s: %v", r.Method, r.RequestURI, body, err)
				}
				if r.Header.Get("Content-Type") != "application/json" || r.Header.Get("Authorization") != "" || r.Header.Get("X-TiDBCloud-Public-Key") != "pub" || r.Header.Get("X-TiDBCloud-Private-Key") != "priv" {
					t.Error("invalid control plane headers")
				}
				_, _ = fmt.Fprintf(w, `{"tenant_id":"fs_1","kind":"live","status":"published"%s}`, tc.extra)
			}))
			defer ts.Close()
			c := New(ts.URL, "tenant-token")
			for range 2 {
				var out *AdminTenant
				var err error
				if tc.extra == "" {
					out, err = c.AdminPublishTenant(t.Context(), "fs_1", "pub", "priv")
				} else {
					out, err = c.AdminSetPublishVisibility(t.Context(), "fs_1", "region", "pub", "priv")
				}
				if err != nil || out.TenantID != "fs_1" || out.Status != "published" || out.Kind != "live" {
					t.Fatalf("response %+v, %v", out, err)
				}
				if tc.extra == "" && out.PublishVisibility != nil || tc.extra != "" && (out.PublishVisibility == nil || *out.PublishVisibility != "region") {
					t.Fatal("wrong visibility")
				}
			}
			if requests.Load() != 2 {
				t.Fatalf("got %d requests", requests.Load())
			}
		})
	}
}

func TestAdminSetPublishVisibilityValidation(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("unexpected HTTP request") }))
	defer ts.Close()
	c := New(ts.URL, "")
	var nilCtx context.Context
	if _, err := c.AdminPublishTenant(nilCtx, "fs_1", "pub", "priv"); err == nil || errors.Is(err, ErrPublishOutcomeUnknown) {
		t.Errorf("expected local nil context error, got %v", err)
	}
	if _, err := c.AdminSetPublishVisibility(nilCtx, "fs_1", "region", "pub", "priv"); err == nil || errors.Is(err, ErrPublishOutcomeUnknown) {
		t.Errorf("expected local nil context error, got %v", err)
	}
	for _, v := range []string{"", "org", "REGION", "region ", "public"} {
		if _, err := c.AdminSetPublishVisibility(t.Context(), "fs_1", v, "pub", "priv"); err == nil {
			t.Errorf("accepted %q", v)
		}
	}
	for _, id := range []string{"", " ", ".", "..", "a/b", "a\\b", " fs_1"} {
		if _, err := c.AdminPublishTenant(t.Context(), id, "pub", "priv"); err == nil {
			t.Errorf("accepted %q", id)
		}
	}
}

func TestAdminPublishTenantErrors(t *testing.T) {
	for _, tc := range []struct {
		status int
		code   string
	}{
		{307, "redirect"}, {400, "INVALID_ARGUMENT"}, {401, "unauthorized"}, {403, "FORBIDDEN"}, {404, "not_enabled"}, {404, "not_found"}, {409, "TENANT_STATE_CONFLICT"}, {503, "PUBLISH_UNAVAILABLE"},
	} {
		t.Run(tc.code, func(t *testing.T) {
			var calls atomic.Int32
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				w.Header().Set("Location", "/other")
				w.Header().Set("Retry-After", "1")
				w.WriteHeader(tc.status)
				_, _ = fmt.Fprintf(w, `{"error":{"code":%q,"message":"denied"}}`, tc.code)
			}))
			defer ts.Close()
			_, err := New(ts.URL, "").AdminPublishTenant(t.Context(), "fs_1", "pub", "priv")
			var status *StatusError
			if !errors.As(err, &status) || status.StatusCode != tc.status || status.Code != tc.code || status.Message != "denied" ||
				status.RetryAfter != time.Second || errors.Is(err, ErrPublishOutcomeUnknown) != (tc.status >= 500) || calls.Load() != 1 {
				t.Fatalf("err=%v calls=%d", err, calls.Load())
			}
		})
	}
}

func TestAdminSetPublishVisibilityUnconfirmed(t *testing.T) {
	for _, body := range []string{"", `{"tenant_id":`, `{"tenant_id":"fs_1","status":"published","kind":"live"}`,
		`{"tenant_id":"fs_1","status":"published","kind":"live","publish_visibility":"org"}`,
		`{"tenant_id":"wrong","status":"published","kind":"live","publish_visibility":"region"}`,
		`{"tenant_id":"fs_1","status":"active","kind":"live","publish_visibility":"region"}`,
		`{"tenant_id":"fs_1","status":"published","publish_visibility":"region"}`} {
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = io.WriteString(w, body) }))
		_, err := New(ts.URL, "").AdminSetPublishVisibility(t.Context(), "fs_1", "region", "pub", "priv")
		ts.Close()
		if !errors.Is(err, ErrPublishOutcomeUnknown) {
			t.Errorf("unconfirmed response %q: %v", body, err)
		}
	}
}

func TestAdminPublishTenantTimeout(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	defer ts.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	_, err := New(ts.URL, "").AdminPublishTenant(ctx, "fs_1", "pub", "priv")
	if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, ErrPublishOutcomeUnknown) {
		t.Errorf("timeout error = %v", err)
	}
}

func TestAdminGetTenantVisibility(t *testing.T) {
	const tenants = `[{"tenant_id":"a","status":"published","kind":"live","publish_visibility":"org","quota":{}},{"tenant_id":"b","status":"published","kind":"live","publish_visibility":"region"},{"tenant_id":"c","status":"published","kind":"live"},{"tenant_id":"d","status":"active","kind":"live"}]`
	var rows []json.RawMessage
	if err := json.Unmarshal([]byte(tenants), &rows); err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/admin/tenants" {
			_, _ = fmt.Fprintf(w, `{"page":1,"page_size":4,"next_page":2,"tenants":%s}`, tenants)
			return
		}
		for i, id := range []string{"a", "b", "c", "d"} {
			if r.URL.Path == "/v1/admin/tenants/"+id {
				_, _ = w.Write(rows[i])
				return
			}
		}
		http.NotFound(w, r)
	}))
	defer ts.Close()
	c := New(ts.URL, "")
	list, err := c.AdminListTenants(t.Context(), AdminTenantListRequest{PublicKey: "pub", PrivateKey: "priv", IncludeQuota: true})
	if err != nil || len(list.Tenants) != 4 || list.NextPage != 2 || list.Tenants[0].Quota == nil {
		t.Fatalf("list %+v, %v", list, err)
	}
	for i, want := range []string{"org", "region", "", ""} {
		row := list.Tenants[i]
		got, err := c.AdminGetTenant(t.Context(), QuotaRequest{TenantID: row.TenantID, PublicKey: "pub", PrivateKey: "priv"})
		if err != nil {
			t.Fatal(err)
		}
		for _, item := range []AdminTenant{row, *got} {
			b, err := json.Marshal(item)
			if err != nil || want == "" && (item.PublishVisibility != nil || strings.Contains(string(b), "publish_visibility")) || want != "" && (item.PublishVisibility == nil || *item.PublishVisibility != want) {
				t.Errorf("want %q got %s (%v)", want, b, err)
			}
		}
	}
}

func TestAdminPublishTenantLostResponse(t *testing.T) {
	var calls atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Length", "200")
		_, _ = io.WriteString(w, `{"tenant_id":"fs_1","kind":"live","status":"published"}`)
	}))
	defer ts.Close()
	_, err := New(ts.URL, "").AdminPublishTenant(t.Context(), "fs_1", "pub", "priv")
	if !errors.Is(err, ErrPublishOutcomeUnknown) || !errors.Is(err, io.ErrUnexpectedEOF) || calls.Load() != 1 {
		t.Fatalf("lost response err=%v, calls=%d", err, calls.Load())
	}
}

func TestAdminPublishTenantRedactsEchoedCredentials(t *testing.T) {
	for _, body := range []string{
		`{"error":"private-example public-example","code":"FORBIDDEN"}`,
		`{"error":{"message":"public-example","code":"private-example"}}`,
		"proxy failure: private-example public-example",
	} {
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, body)
		}))
		_, err := New(ts.URL, "").AdminPublishTenant(t.Context(), "fs_1", " public-example ", " private-example ")
		ts.Close()
		var status *StatusError
		if !errors.As(err, &status) || !errors.Is(err, ErrPublishOutcomeUnknown) || strings.Contains(err.Error()+status.Code+status.Message, "-example") {
			t.Error("missing status or credential leak")
		}
	}
}

func TestAdminPublishTenantTransportRedaction(t *testing.T) {
	for _, bodyRead := range []bool{false, true} {
		c := New("https://drive9.example.com", "")
		c.httpClient.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
			cause := fmt.Errorf("malformed response: %s %s: %w", r.Header.Get("X-TiDBCloud-Public-Key"), r.Header.Get("X-TiDBCloud-Private-Key"), context.Canceled)
			if !bodyRead {
				return nil, cause
			}
			reader, writer := io.Pipe()
			_ = writer.CloseWithError(cause)
			return &http.Response{StatusCode: http.StatusOK, Body: reader}, nil
		})
		_, err := c.AdminPublishTenant(t.Context(), "fs_1", " public-example ", " private-example ")
		if !errors.Is(err, ErrPublishOutcomeUnknown) || !errors.Is(err, context.Canceled) {
			t.Fatal("lost outcome or cancellation cause")
		}
		if strings.Contains(err.Error(), "-example") {
			t.Errorf("credential in transport error (body read=%v)", bodyRead)
		}
	}
}

func TestAdminSetPublishVisibilityDeadline(t *testing.T) {
	for _, tc := range []struct {
		name           string
		deadline, wait time.Duration
		want           error
	}{
		{"default", 0, time.Minute, context.DeadlineExceeded},
		{"shorter", time.Second, time.Second, context.DeadlineExceeded},
		{"longer", 2 * time.Minute, 2 * time.Minute, context.DeadlineExceeded},
		{"cancel", 0, time.Second, context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				if tc.deadline != 0 {
					var stop context.CancelFunc
					ctx, stop = context.WithTimeout(ctx, tc.deadline)
					defer stop()
				}
				if tc.want == context.Canceled {
					time.AfterFunc(tc.wait, cancel)
				}
				c := New("https://drive9.example.com", "")
				c.httpClient.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
					if _, ok := r.Context().Deadline(); !ok {
						t.Fatal("publication request has no deadline")
					}
					reader, writer := io.Pipe()
					context.AfterFunc(r.Context(), func() { _ = writer.CloseWithError(r.Context().Err()) })
					return &http.Response{StatusCode: http.StatusOK, Body: reader}, nil
				})
				start := time.Now()
				_, err := c.AdminSetPublishVisibility(ctx, "fs_1", "region", "pub", "priv")
				if !errors.Is(err, ErrPublishOutcomeUnknown) || !errors.Is(err, tc.want) || time.Since(start) != tc.wait {
					t.Fatalf("after %s got %v, want unknown outcome and %v after %s", time.Since(start), err, tc.want, tc.wait)
				}
			})
		})
	}
}

func TestAdminPublicationInterruptedErrorBody(t *testing.T) {
	for _, code := range []int{http.StatusConflict, http.StatusServiceUnavailable} {
		for _, cause := range []error{context.DeadlineExceeded, context.Canceled, io.ErrUnexpectedEOF} {
			t.Run(fmt.Sprintf("%d/%v", code, cause), func(t *testing.T) {
				c := New("https://drive9.example.com", "")
				c.httpClient.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
					reader, writer := io.Pipe()
					_ = writer.CloseWithError(fmt.Errorf("private-example: %w", cause))
					return &http.Response{
						StatusCode: code,
						Header:     http.Header{"Retry-After": {"3"}},
						Body:       io.NopCloser(io.MultiReader(strings.NewReader("partial-public-example"), reader)),
					}, nil
				})
				_, err := c.AdminPublishTenant(t.Context(), "fs_1", "public-example", "private-example")
				var status *StatusError
				if !errors.As(err, &status) || status.StatusCode != code || status.RetryAfter != 3*time.Second {
					t.Fatal("lost HTTP status or pacing headers")
				}
				if !errors.Is(err, cause) || errors.Is(err, ErrPublishOutcomeUnknown) != (code == http.StatusServiceUnavailable) {
					t.Errorf("wrong cause or outcome for HTTP %d", code)
				}
				if strings.Contains(err.Error()+status.Message, "-example") {
					t.Error("credential in body read error")
				}
			})
		}
	}
}
