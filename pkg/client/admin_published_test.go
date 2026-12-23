package client

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/publishedfs"
)

const adminTestRequestID = "12345678-1234-4234-a234-123456789abc"
const adminTestRestoreID = "rs_1234567812344234a234123456789abc"

func TestAdminPublishTenantContract(t *testing.T) {
	var method, path string
	var body []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		method, path = r.Method, r.URL.Path
		body, _ = io.ReadAll(r.Body)
		if r.Header.Get("X-TiDBCloud-Public-Key") != "pub" || r.Header.Get("X-TiDBCloud-Private-Key") != "priv" {
			t.Errorf("missing control-plane headers")
		}
		_, _ = io.WriteString(w, `{"tenant_id":"A","kind":"live","status":"published","unknown":true}`)
	}))
	defer srv.Close()
	out, err := New(srv.URL, "").AdminPublishTenant(context.Background(), "A", "pub", "priv")
	if err != nil {
		t.Fatal(err)
	}
	if method != http.MethodPost || path != "/v1/admin/tenants/A/publish" || string(body) != "{}" {
		t.Fatalf("%s %s body=%s", method, path, body)
	}
	if out.TenantID != "A" || out.Kind != "live" || out.Status != "published" {
		t.Fatalf("out=%+v", out)
	}
}

func TestAdminPublishTenantRequiresLive200(t *testing.T) {
	for _, tc := range []struct {
		status int
		kind   string
	}{
		{http.StatusAccepted, "live"},
		{http.StatusOK, "fork"},
	} {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(tc.status)
			_, _ = io.WriteString(w, `{"tenant_id":"A","kind":"`+tc.kind+`","status":"published"}`)
		}))
		_, err := New(s.URL, "").AdminPublishTenant(t.Context(), "A", "pub", "priv")
		s.Close()
		if err == nil {
			t.Errorf("accepted publish HTTP %d for %s", tc.status, tc.kind)
		}
	}
}

func TestAdminPublishTenantValidatesIdentityAndSurfacesCode(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/admin/tenants/A/publish":
			_, _ = io.WriteString(w, `{"tenant_id":"A","kind":"live","status":"publishing"}`)
		case "/v1/admin/tenants/B/publish":
			w.WriteHeader(http.StatusConflict)
			_, _ = io.WriteString(w, `{"code":"PUBLISH_RESTORE_PENDING","error":"restore pending"}`)
		case "/v1/admin/tenants/C/publish":
			_, _ = io.WriteString(w, `{"tenant_id":"other","kind":"live","status":"published"}`)
		}
	}))
	defer srv.Close()
	c := New(srv.URL, "")
	if _, err := c.AdminPublishTenant(context.Background(), "A", "pub", "priv"); err == nil || !strings.Contains(err.Error(), "want published") {
		t.Fatalf("non-published success: %v", err)
	}
	_, err := c.AdminPublishTenant(context.Background(), "B", "pub", "priv")
	var statusErr *StatusError
	if !errors.As(err, &statusErr) || statusErr.StatusCode != 409 || statusErr.Code != "PUBLISH_RESTORE_PENDING" ||
		statusErr.Message != "restore pending" {
		t.Fatalf("status error = %#v, %v", statusErr, err)
	}
	if _, err := c.AdminPublishTenant(context.Background(), "C", "pub", "priv"); err == nil || !strings.Contains(err.Error(), "returned tenant") {
		t.Fatalf("wrong tenant success: %v", err)
	}
}

func TestAdminCreateTenantFromPublishedRequestAndReplay(t *testing.T) {
	var calls atomic.Int32
	var bodies []map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		call := calls.Add(1)
		if r.Method != http.MethodPost || r.URL.Path != "/v1/admin/tenants" {
			t.Errorf("request = %s %s", r.Method, r.URL.Path)
		}
		if got := r.Header.Get("Idempotency-Key"); got != adminTestRequestID {
			t.Errorf("Idempotency-Key=%q", got)
		}
		if r.Header.Get("X-TiDBCloud-Public-Key") != "pub" || r.Header.Get("X-TiDBCloud-Private-Key") != "priv" {
			t.Errorf("missing control-plane headers")
		}
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		bodies = append(bodies, body)
		w.Header().Set("Content-Type", "application/json")
		if call == 1 {
			w.WriteHeader(http.StatusCreated)
			_, _ = io.WriteString(w, `{"tenant_id":"B","display_name":"deps-v2","label":{"env":"test"},"api_key":"one-time","status":"active","restore_id":"`+adminTestRestoreID+`","from_published":"A","unknown":true}`)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"tenant_id":"B","status":"active","restore_id":"`+adminTestRestoreID+`","from_published":"A"}`)
	}))
	defer srv.Close()
	source := "A"
	maxStorage := int64(1024)
	req := AdminTenantCreateRequest{
		PublicKey: "pub", PrivateKey: "priv", FromPublished: &source,
		DisplayName: "deps-v2", Label: map[string]string{"env": "test"},
		RequestID: adminTestRequestID, MaxStorageSize: &maxStorage,
	}
	c := New(srv.URL, "")
	first, err := c.AdminCreateTenant(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if first.TenantID != "B" || first.APIKey != "one-time" || first.Status != "active" ||
		first.RestoreID != adminTestRestoreID || first.FromPublished != "A" || first.RequestID != adminTestRequestID {
		t.Fatalf("first=%+v", first)
	}
	if first.DisplayName != "deps-v2" || first.Label["env"] != "test" {
		t.Fatalf("first metadata=%+v", first)
	}
	for i, body := range bodies {
		if body["from_published"] != "A" || body["max_storage_size"] != float64(1024) {
			t.Errorf("body[%d]=%#v", i, body)
		}
		if body["display_name"] != "deps-v2" || body["label"].(map[string]any)["env"] != "test" {
			t.Errorf("body[%d] metadata=%#v", i, body)
		}
		if _, ok := body["public_key"]; ok {
			t.Errorf("sourced body leaked public_key: %#v", body)
		}
		if _, ok := body["private_key"]; ok {
			t.Errorf("sourced body leaked private_key: %#v", body)
		}
	}
	replay, err := c.AdminCreateTenant(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if replay.APIKey != "" || replay.FromPublished != "A" || replay.RestoreID != adminTestRestoreID ||
		replay.RequestID != adminTestRequestID || replay.Status != "active" {
		t.Fatalf("replay=%+v", replay)
	}
	raw, err := json.Marshal(replay)
	if err != nil || strings.Contains(string(raw), "api_key") {
		t.Fatalf("replay JSON=%s err=%v", raw, err)
	}
}

func TestAdminCreateTenantFromPublishedGeneratesRequestID(t *testing.T) {
	var got, gotRestore string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Get("Idempotency-Key")
		restore, err := publishedfs.RestoreIDForRequest(got)
		if err != nil {
			t.Errorf("generated request id %q: %v", got, err)
			http.Error(w, "bad request id", http.StatusBadRequest)
			return
		}
		gotRestore = restore
		_, _ = io.WriteString(w, `{"tenant_id":"B","status":"active","restore_id":"`+restore+`","from_published":"A"}`)
	}))
	defer srv.Close()
	source := "A"
	out, err := New(srv.URL, "").AdminCreateTenant(context.Background(), AdminTenantCreateRequest{
		PublicKey: "pub", PrivateKey: "priv", FromPublished: &source,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := publishedfs.ValidateRequestID(got); err != nil || out.RequestID != got || out.RestoreID != gotRestore {
		t.Fatalf("captured=%q out=%q restore=%q/%q err=%v", got, out.RequestID, out.RestoreID, gotRestore, err)
	}
}

func TestAdminCreateTenantFromPublishedRejectsReplayAPIKey(t *testing.T) {
	const leakedKey = "replay-must-not-echo-this"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"tenant_id":"B","status":"active","restore_id":"`+adminTestRestoreID+`","from_published":"A","api_key":"`+leakedKey+`"}`)
	}))
	defer srv.Close()
	source := "A"
	out, err := New(srv.URL, "").AdminCreateTenant(context.Background(), AdminTenantCreateRequest{
		PublicKey: "pub", PrivateKey: "priv", FromPublished: &source, RequestID: adminTestRequestID,
	})
	if err == nil || !strings.Contains(err.Error(), "api_key") {
		t.Fatalf("replay with api_key error = %v", err)
	}
	if strings.Contains(err.Error(), leakedKey) {
		t.Fatalf("replay error echoed api_key: %v", err)
	}
	if out == nil || out.RequestID != adminTestRequestID || out.APIKey != "" {
		t.Fatalf("replay failure response=%+v", out)
	}
}

func TestAdminCreateTenantFromPublishedPreservesGeneratedIDOnMalformed201(t *testing.T) {
	var got string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Get("Idempotency-Key")
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, `{"tenant_id":"B","status":"active"`) // truncated
	}))
	defer srv.Close()
	source := "A"
	out, err := New(srv.URL, "").AdminCreateTenant(context.Background(), AdminTenantCreateRequest{
		PublicKey: "pub", PrivateKey: "priv", FromPublished: &source,
	})
	if err == nil {
		t.Fatal("malformed 201 succeeded")
	}
	if err := publishedfs.ValidateRequestID(got); err != nil {
		t.Fatalf("generated request id %q: %v", got, err)
	}
	if !strings.Contains(err.Error(), got) || out == nil || out.RequestID != got {
		t.Fatalf("lost generated request id %q: out=%+v err=%v", got, out, err)
	}
}

func TestAdminCreateTenantFromPublishedRejectsInvalidInputAndResponse(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_, _ = io.WriteString(w, `{"tenant_id":"B","status":"active","restore_id":"`+adminTestRestoreID+`","from_published":"A"}`)
	}))
	defer srv.Close()
	c := New(srv.URL, "")
	empty, spaced := "", " A"
	for _, req := range []AdminTenantCreateRequest{
		{PublicKey: "pub", PrivateKey: "priv", RequestID: adminTestRequestID},
		{PublicKey: "pub", PrivateKey: "priv", FromPublished: &empty},
		{PublicKey: "pub", PrivateKey: "priv", FromPublished: &spaced},
		{PublicKey: "pub", PrivateKey: "priv", FromPublished: &spaced, RequestID: adminTestRequestID},
		{PublicKey: "pub", PrivateKey: "priv", FromPublished: ptrString("A"), RequestID: "not-a-uuid"},
	} {
		if _, err := c.AdminCreateTenant(context.Background(), req); err == nil {
			t.Errorf("invalid request succeeded: %+v", req)
		}
	}
	if calls.Load() != 0 {
		t.Fatalf("invalid input made %d HTTP calls", calls.Load())
	}
	otherRestoreID, err := publishedfs.RestoreIDForRequest("22345678-1234-4234-a234-123456789abc")
	if err != nil {
		t.Fatal(err)
	}
	valid := map[string]any{
		"tenant_id": "B", "status": "active", "restore_id": adminTestRestoreID, "from_published": "A",
	}
	for name, mutate := range map[string]func(map[string]any){
		"missing source confirmation":    func(m map[string]any) { delete(m, "from_published") },
		"wrong source confirmation":      func(m map[string]any) { m["from_published"] = "C" },
		"missing restore id":             func(m map[string]any) { delete(m, "restore_id") },
		"malformed restore id":           func(m map[string]any) { m["restore_id"] = "rs_bad" },
		"restore id for another request": func(m map[string]any) { m["restore_id"] = otherRestoreID },
		"same target as source":          func(m map[string]any) { m["tenant_id"] = "A" },
		"missing target status":          func(m map[string]any) { delete(m, "status") },
	} {
		t.Run(name, func(t *testing.T) {
			m := map[string]any{}
			for k, v := range valid {
				m[k] = v
			}
			mutate(m)
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_ = json.NewEncoder(w).Encode(m)
			}))
			defer s.Close()
			source := "A"
			_, err := New(s.URL, "").AdminCreateTenant(context.Background(), AdminTenantCreateRequest{
				PublicKey: "pub", PrivateKey: "priv", FromPublished: &source, RequestID: adminTestRequestID,
			})
			if err == nil {
				t.Fatal("malformed response succeeded")
			}
			if !strings.Contains(err.Error(), adminTestRequestID) {
				t.Errorf("post-send error lost request id: %v", err)
			}
		})
	}
}

func TestAdminCreateTenantFromPublishedDelivery(t *testing.T) {
	const key = `,"api_key":"not-for-logs"`
	for _, tc := range []struct {
		name, status, credential string
		httpStatus               int
	}{
		{"legacy", "active", key, 202},
		{"waiting", "restoring", key, 201},
		{"deleted", "deleted", key, 201},
		{"replay null", "active", `,"api_key":null`, 200},
		{"replay empty", "active", `,"api_key":""`, 200},
		{"not ready", "pending", "", 200},
		{"invalid state", "other", "", 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.httpStatus)
				_, _ = io.WriteString(w, `{"tenant_id":"B","from_published":"A","restore_id":"`+adminTestRestoreID+`","status":"`+tc.status+`"`+tc.credential+`}`)
			}))
			defer s.Close()
			out, err := New(s.URL, "").AdminCreateTenant(t.Context(), AdminTenantCreateRequest{
				PublicKey: "pub", PrivateKey: "priv", RequestID: adminTestRequestID, FromPublished: ptrString("A"),
			})
			if err == nil || strings.Contains(err.Error(), "not-for-logs") || out == nil ||
				out.RequestID != adminTestRequestID || out.APIKey != "" || out.TenantID != "" {
				t.Fatalf("expected only the request ID and a safe error, got %T", err)
			}
		})
	}
}

func TestAdminCreateTenantFromPublishedDeadline(t *testing.T) {
	for _, limit := range []time.Duration{time.Minute, 5 * time.Second} {
		ctx, cancel := context.WithTimeout(t.Context(), limit)
		c := New("https://unused.invalid", "")
		c.httpClient.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
			_ = r.Body.Close()
			deadline, ok := r.Context().Deadline()
			want := min(limit, 55*time.Second)
			if left := time.Until(deadline); !ok || left > want || left < want-time.Second {
				t.Errorf("remaining %v, want %v", left, want)
			}
			return nil, context.DeadlineExceeded
		})
		out, err := c.AdminCreateTenant(ctx, AdminTenantCreateRequest{
			PublicKey: "pub", PrivateKey: "priv", RequestID: adminTestRequestID, FromPublished: ptrString("A"),
		})
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) || out == nil || out.RequestID != adminTestRequestID {
			t.Fatalf("deadline lost request identity: %v", err)
		}
	}
}

func TestAdminCreateTenantFromPublishedRequiresFirstKey(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, `{"tenant_id":"B","status":"active","restore_id":"`+adminTestRestoreID+`","from_published":"A"}`)
	}))
	defer srv.Close()
	source := "A"
	if _, err := New(srv.URL, "").AdminCreateTenant(context.Background(), AdminTenantCreateRequest{
		PublicKey: "pub", PrivateKey: "priv", FromPublished: &source, RequestID: adminTestRequestID,
	}); err == nil || !strings.Contains(err.Error(), "api_key") {
		t.Fatalf("missing first key error = %v", err)
	}
}

func TestAdminCreateTenantOrdinaryKeepsLegacyRequest(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Idempotency-Key") != "" {
			t.Errorf("ordinary create sent Idempotency-Key")
		}
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		if body["public_key"] != "pub" || body["private_key"] != "priv" {
			t.Errorf("ordinary credentials missing: %#v", body)
		}
		if _, ok := body["from_published"]; ok {
			t.Errorf("ordinary create sent from_published: %#v", body)
		}
		w.WriteHeader(http.StatusAccepted)
		_, _ = io.WriteString(w, `{"tenant_id":"T","api_key":"key","status":"active","cloud_provider":"aws","region":"r"}`)
	}))
	defer srv.Close()
	out, err := New(srv.URL, "").AdminCreateTenant(context.Background(), AdminTenantCreateRequest{PublicKey: "pub", PrivateKey: "priv"})
	if err != nil || out.TenantID != "T" || out.APIKey != "key" || out.RequestID != "" || out.FromPublished != "" {
		t.Fatalf("out=%+v err=%v", out, err)
	}
}

func TestAdminGetTenantRestoreJobContract(t *testing.T) {
	const source = "A"
	const target = "B"
	var method, path string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		method, path = r.Method, r.URL.Path
		_, _ = io.WriteString(w, `{"restore_id":"`+adminTestRestoreID+`","status":"ready","phase":"verify","source":{"tenant_id":"A"},"target":{"tenant_id":"B"},"created_at":"2026-12-18T00:00:00Z","updated_at":"2026-12-18T00:00:08Z","completed_at":"2026-12-18T00:00:08Z","last_error":"masked"}`)
	}))
	defer srv.Close()
	out, err := New(srv.URL, "").AdminGetTenantRestoreJob(context.Background(), source, adminTestRestoreID, "pub", "priv")
	if err != nil {
		t.Fatal(err)
	}
	if method != http.MethodGet || path != "/v1/admin/tenants/A/restore-jobs/"+adminTestRestoreID {
		t.Fatalf("%s %s", method, path)
	}
	if out.Status != "ready" || out.Source.TenantID != source || out.Target.TenantID != target || out.BackupID != "" {
		t.Fatalf("out=%+v", out)
	}
}

func TestAdminGetTenantRestoreJobRejectsInconsistentOrUnsafeResponse(t *testing.T) {
	valid := map[string]any{
		"restore_id": adminTestRestoreID,
		"status":     "ready",
		"source":     map[string]any{"tenant_id": "A"},
		"target":     map[string]any{"tenant_id": "B"},
	}
	for name, mutate := range map[string]func(map[string]any){
		"wrong restore id": func(m map[string]any) { m["restore_id"] = "rs_00000000000000000000000000000000" },
		"wrong source":     func(m map[string]any) { m["source"] = map[string]any{"tenant_id": "C"} },
		"missing target":   func(m map[string]any) { m["target"] = map[string]any{} },
		"target is source": func(m map[string]any) { m["target"] = map[string]any{"tenant_id": "A"} },
		"ordinary archive": func(m map[string]any) { m["backup_id"] = "bk_123" },
		"target credential": func(m map[string]any) {
			m["target"] = map[string]any{"tenant_id": "B", "api_key": "secret"}
		},
		"invalid target": func(m map[string]any) { m["target"] = map[string]any{"tenant_id": "bad/id"} },
		"key at root":    func(m map[string]any) { m["api_key"] = "secret" },
		"unknown status": func(m map[string]any) { m["status"] = "active" },
		"missing status": func(m map[string]any) { delete(m, "status") },
	} {
		t.Run(name, func(t *testing.T) {
			resp := map[string]any{}
			for k, v := range valid {
				resp[k] = v
			}
			mutate(resp)
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_ = json.NewEncoder(w).Encode(resp)
			}))
			defer s.Close()
			if _, err := New(s.URL, "").AdminGetTenantRestoreJob(context.Background(), "A", adminTestRestoreID, "pub", "priv"); err == nil {
				t.Fatal("inconsistent response succeeded")
			}
		})
	}
}

func ptrString(value string) *string { return &value }
