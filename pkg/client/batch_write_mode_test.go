package client

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"syscall"
	"testing"
)

func TestCachedBatchWriteModeSupported(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		status     int
		want       bool
	}{
		{"supported", `{"storage_capabilities":{"batch_write_mode_v1":true}}`, 200, true},
		{"legacy", `{}`, 200, false},
		{"missing", `{"storage_capabilities":{}}`, 200, false},
		{"disabled", `{"storage_capabilities":{"batch_write_mode_v1":false}}`, 200, false},
		{"malformed", `{"storage_capabilities":{"batch_write_mode_v1":"true"}}`, 200, false},
		{"trailing", `{"storage_capabilities":{"batch_write_mode_v1":true}} {}`, 200, false},
		{"unavailable", `{"storage_capabilities":{"batch_write_mode_v1":true}}`, 503, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if r.Method != http.MethodGet || r.URL.Path != "/v1/status" {
					t.Errorf("unexpected request: %s %s", r.Method, r.URL)
				}
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			}))
			t.Cleanup(ts.Close)
			c := New(ts.URL, "")
			if c.CachedBatchWriteModeSupported() || calls.Load() != 0 {
				t.Fatal("unnegotiated capability must be false without I/O")
			}
			c.Warm(context.Background())
			if got := c.CachedBatchWriteModeSupported(); got != tc.want {
				t.Fatalf("capability=%t, want %t", got, tc.want)
			}
			if calls.Load() != 1 {
				t.Fatal("cached capability lookup triggered another status request")
			}
		})
	}
}

const createModeTestLayer = "layer_01j8z4r9w3m5n7p9q2s4t6v8xz"

func TestCheckCreateModeSupport(t *testing.T) {
	const native = `{"storage_capabilities":{"create_mode_v1":true}}`
	const identity = `{"storage_capabilities":{"completion_identity_v1":true}}`
	layer := ViewBinding{LayerID: createModeTestLayer, Fence: 1}
	if err := (*Client)(nil).CheckCreateModeSupport(t.Context()); !errors.Is(err, syscall.EOPNOTSUPP) {
		t.Errorf("nil client: %v", err)
	}
	for _, tc := range []struct {
		name, body string
		view       ViewBinding
		want       error
	}{
		{"main", native, ViewBinding{}, nil},
		{"layer", native, layer, nil},
		{"legacy", `{"status":"ok"}`, ViewBinding{}, syscall.EOPNOTSUPP},
		{"batch-only", `{"storage_capabilities":{"batch_write_mode_v1":true}}`, ViewBinding{}, syscall.EOPNOTSUPP},
		{"identity-only-main", identity, ViewBinding{}, syscall.EOPNOTSUPP},
		{"identity-only-layer", identity, layer, syscall.EOPNOTSUPP},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if r.Method != http.MethodGet || r.URL.Path != "/v1/status" {
					t.Errorf("unexpected request: %s %s", r.Method, r.URL)
				}
				_, _ = io.WriteString(w, tc.body)
			}))
			t.Cleanup(ts.Close)
			c, err := New(ts.URL, "").WithView(tc.view)
			if err != nil {
				t.Fatal(err)
			}
			c.Warm(t.Context())
			if err := c.CheckCreateModeSupport(t.Context()); !errors.Is(err, tc.want) || calls.Load() != 1 {
				t.Errorf("check = %v, requests = %d, want %v and only the warmup", err, calls.Load(), tc.want)
			}
			if tc.name == "identity-only-main" {
				published, err := c.WithPublishedLayer(createModeTestLayer)
				if err != nil {
					t.Fatal(err)
				}
				if err := published.CheckCreateModeSupport(t.Context()); !errors.Is(err, syscall.EOPNOTSUPP) || calls.Load() != 1 {
					t.Errorf("published = %v, calls = %d, want EOPNOTSUPP/1", err, calls.Load())
				}
			}
		})
	}

	for _, status := range []int{403, 404, 405, 401, 429, 503} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			var calls atomic.Int32
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/v1/status" {
					t.Errorf("unexpected request: %s", r.URL)
				}
				if calls.Add(1) == 1 {
					w.WriteHeader(status)
					return
				}
				_, _ = io.WriteString(w, native)
			}))
			t.Cleanup(ts.Close)
			c := New(ts.URL, "")
			err := c.CheckCreateModeSupport(t.Context())
			switch status {
			case 403, 404, 405:
				if !errors.Is(err, syscall.EOPNOTSUPP) {
					t.Errorf("check = %v, want EOPNOTSUPP", err)
				}
			default:
				var se *StatusError
				if !errors.As(err, &se) || se.StatusCode != status || errors.Is(err, syscall.EOPNOTSUPP) {
					t.Errorf("check = %v, want status %d", err, status)
				}
			}
			if err := c.CheckCreateModeSupport(t.Context()); err != nil || calls.Load() != 2 {
				t.Errorf("retry = %v, status calls = %d", err, calls.Load())
			}
		})
	}
}
