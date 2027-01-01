package client

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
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

func TestCheckCreateModeSupportMainFallback(t *testing.T) {
	for _, tc := range []struct {
		name        string
		status      int
		code        string
		unsupported bool
	}{
		{"supported", 400, V2MetaErrCodeInvalidArgument, false},
		{"stub", 200, "", true},
		{"uncoded-bad-request", 400, "", false},
		{"missing", 404, "", true},
		{"missing-route", 404, V2MetaErrCodeNotFound, true},
		{"method", 405, "", true},
		{"unimplemented", 501, "", true},
		{"view", 501, V2MetaErrCodeViewNotImplemented, true},
		{"unauthorized", 401, "", false},
		{"forbidden", 403, "", false},
		{"access-denied", 403, V2MetaErrCodeAccessDenied, false},
		{"read-only", 403, V2MetaErrCodeReadOnly, false},
		{"rate-limited", 429, "", false},
		{"server-error", 500, "", false},
		{"unavailable", 503, "", false},
		{"wrong-status", 503, V2MetaErrCodeInvalidArgument, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var statuses, probes atomic.Int32
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.Method + " " + r.URL.RequestURI() {
				case "GET /v1/status":
					statuses.Add(1)
					_, _ = io.WriteString(w, `{"storage_capabilities":{"completion_identity_v1":true}}`)
				case "POST /v2/meta/setattr":
					var req V2MetaSetAttrRequest
					if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.View.Kind != V2MetaViewMain ||
						req.NodeID != "" || req.ExpectedRevision >= 0 || req.Mode == nil || *req.Mode != 0o600 ||
						req.MtimeMs == nil || *req.MtimeMs >= 0 {
						t.Errorf("setattr probe = %+v, err = %v", req, err)
					}
					status, code := http.StatusBadRequest, V2MetaErrCodeInvalidArgument
					if probes.Add(1) == 1 {
						status, code = tc.status, tc.code
					}
					switch {
					case status == http.StatusOK:
						_, _ = io.WriteString(w, `{}`)
					case code == "":
						http.Error(w, http.StatusText(status), status)
					default:
						w.WriteHeader(status)
						_ = json.NewEncoder(w).Encode(map[string]string{"code": code})
					}
				default:
					t.Errorf("unexpected request: %s %s", r.Method, r.URL)
					http.NotFound(w, r)
				}
			}))
			t.Cleanup(ts.Close)
			c := New(ts.URL, "")
			wantProbes := int32(1)
			if tc.name != "supported" {
				wantProbes++
				err := c.CheckCreateModeSupport(t.Context())
				var me *V2MetaError
				if tc.unsupported {
					if !errors.Is(err, syscall.EOPNOTSUPP) {
						t.Errorf("probe = %v, want EOPNOTSUPP", err)
					}
				} else if !errors.As(err, &me) || me.StatusCode != tc.status || me.Code != tc.code {
					t.Errorf("probe = %v, want v2 status %d code %q", err, tc.status, tc.code)
				}
			}
			// Concurrent callers share the first successful probe, including
			// after the endpoint comes online. A main-view clone inherits it.
			var wg sync.WaitGroup
			for range 4 {
				wg.Go(func() {
					if err := c.CheckCreateModeSupport(t.Context()); err != nil {
						t.Errorf("check = %v", err)
					}
				})
			}
			wg.Wait()
			clone, err := c.WithView(ViewBinding{})
			if err != nil {
				t.Fatal(err)
			}
			if err := clone.CheckCreateModeSupport(t.Context()); err != nil || statuses.Load() != 1 || probes.Load() != wantProbes {
				t.Errorf("clone = %v, status calls = %d, probes = %d, want 1/%d", err, statuses.Load(), probes.Load(), wantProbes)
			}
			layer, err := c.WithView(ViewBinding{LayerID: createModeTestLayer, Fence: 1})
			if err != nil {
				t.Fatal(err)
			}
			if err := layer.CheckCreateModeSupport(t.Context()); !errors.Is(err, syscall.EOPNOTSUPP) {
				t.Errorf("layer inherited main fallback: %v", err)
			}
			published, err := c.WithPublishedLayer(createModeTestLayer)
			if err != nil {
				t.Fatal(err)
			}
			if err := published.CheckCreateModeSupport(t.Context()); !errors.Is(err, syscall.EOPNOTSUPP) {
				t.Errorf("published layer inherited main fallback: %v", err)
			}
		})
	}
}
