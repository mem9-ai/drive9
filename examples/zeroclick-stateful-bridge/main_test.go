package main

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	sellers "cdn.zeroclick.io/sdks/sellers-go"
	"cdn.zeroclick.io/sdks/sellers-go/stateful"
)

const (
	testKID    = "kid_example_001"
	testSecret = "example-test-signing-key"
)

func signProxyRequest(secret, kid, method, pathAndQuery string, body []byte, reqID, agentID string, ts int64) string {
	canonical := sellers.CanonicalString(strconv.FormatInt(ts, 10), method, pathAndQuery, body, reqID, agentID)
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(canonical))
	return fmt.Sprintf("t=%d,kid=%s,v1=%s", ts, kid, hex.EncodeToString(mac.Sum(nil)))
}

func newTestHarness(t *testing.T, nowFn func() time.Time) (*Bridge, *httptest.Server, *atomic.Int32, *atomic.Int32) {
	t.Helper()
	var provisionCalls atomic.Int32
	var fsCalls atomic.Int32

	drive9Mock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/provision":
			n := provisionCalls.Add(1)
			w.Header().Set("content-type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(map[string]string{
				"tenant_id": fmt.Sprintf("tenant_mock_%d", n),
				"api_key":   fmt.Sprintf("d9_upstream_placeholder_%d", n),
				"status":    "active",
			})
		case "/v1/fs/ls":
			fsCalls.Add(1)
			if r.Header.Get("Authorization") != "Bearer d9_upstream_placeholder_1" {
				http.Error(w, "bad upstream key", http.StatusUnauthorized)
				return
			}
			w.Header().Set("content-type", "application/json")
			_, _ = w.Write([]byte(`{"entries":["README.md"]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(drive9Mock.Close)

	b, err := NewBridge(Config{
		Drive9Server:   drive9Mock.URL,
		ServiceSlug:    "drive9-workspace",
		StateFile:      filepath.Join(t.TempDir(), "state.json"),
		SigningSecrets: map[string]string{testKID: testSecret},
		Now:            nowFn,
	})
	if err != nil {
		t.Fatalf("NewBridge: %v", err)
	}
	srv := httptest.NewServer(b.Handler())
	t.Cleanup(srv.Close)
	return b, srv, &provisionCalls, &fsCalls
}

func doStatefulCall(t *testing.T, srv *httptest.Server, path string, payload any, reqID, agentID string, purpose stateful.Purpose, ts int64, sign bool) (*http.Response, []byte) {
	t.Helper()
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}
	req, err := http.NewRequest(http.MethodPost, srv.URL+path, bytes.NewReader(body))
	if err != nil {
		t.Fatalf("new req: %v", err)
	}
	req.Header.Set("content-type", "application/json")
	req.Header.Set("zc-request-id", reqID)
	req.Header.Set("zc-agent-id", agentID)
	if m, ok := payload.(map[string]any); ok {
		if bid, ok := m["buyerId"].(string); ok && bid != "" {
			req.Header.Set("zc-buyer-id", bid)
		}
		if bem, ok := m["buyerEmail"].(string); ok && bem != "" {
			req.Header.Set("zc-buyer-email", bem)
		}
	}
	if sign {
		sig := stateful.SignRequest(stateful.SignParams{
			Secret:       testSecret,
			KID:          testKID,
			Method:       http.MethodPost,
			PathAndQuery: path,
			Body:         body,
			RequestID:    reqID,
			AgentID:      agentID,
			Purpose:      purpose,
			Timestamp:    ts,
		})
		req.Header.Set("zc-signature", sig)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do req: %v", err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	return resp, raw
}

func TestStatefulFreeTrialEndToEnd(t *testing.T) {
	current := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	_, srv, provisionCalls, fsCalls := newTestHarness(t, func() time.Time { return current })

	// 1. Unsigned request must be rejected with 401.
	resp, _ := doStatefulCall(t, srv, "/zeroclick/access", map[string]any{"accessId": "zacc_1"}, "zacc_1:1", "agt_1", stateful.PurposeWrite, current.Unix(), false)
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unsigned write: want 401, got %d", resp.StatusCode)
	}

	// 2. ZeroClick official verification probe (zacc_verify_) must pass without provisioning Drive9.
	verifyPayload := map[string]any{
		"accessId":       "zacc_verify_abc123",
		"agentId":        "agt_verify_1",
		"buyerId":        nil,
		"buyerEmail":     nil,
		"idempotencyKey": "zacc_verify_abc123:1",
		"stateVersion":   1,
		"plan": map[string]any{
			"slug":         "zeroclick-verification",
			"name":         "ZeroClick Verification",
			"billingMode":  "subscription",
			"interval":     "day",
			"basePriceUsd": "0.000000",
		},
		"state": map[string]any{
			"period": map[string]any{
				"start": "2026-12-01T00:00:00Z",
				"end":   "2026-12-02T00:00:00Z",
			},
			"lifetimeCreditGrantedUsd":  nil,
			"lifetimeCreditReversedUsd": nil,
			"status":                    "active",
		},
	}
	resp, raw := doStatefulCall(t, srv, "/zeroclick/access", verifyPayload, "zacc_verify_abc123:1", "agt_verify_1", stateful.PurposeWrite, current.Unix(), true)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("verify write: want 200, got %d (%s)", resp.StatusCode, raw)
	}
	if provisionCalls.Load() != 0 {
		t.Fatalf("verify probe must not provision Drive9 tenant, got %d calls", provisionCalls.Load())
	}
	resp, raw = doStatefulCall(t, srv, "/zeroclick/access/zacc_verify_abc123/keys", map[string]any{"agentId": "agt_verify_1", "buyerId": nil}, "mint_v1", "agt_verify_1", stateful.PurposeMint, current.Unix(), true)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("verify mint: want 200, got %d (%s)", resp.StatusCode, raw)
	}

	// 3. Real free_trial ($0) purchase provisions Drive9 workspace once (idempotent on duplicate).
	trialWrite := map[string]any{
		"accessId":       "zacc_trial_001",
		"agentId":        "agt_buyer_001",
		"buyerId":        "byr_human_001",
		"buyerEmail":     nil,
		"idempotencyKey": "zacc_trial_001:1",
		"stateVersion":   1,
		"plan": map[string]any{
			"slug":         "drive9-free-trial",
			"name":         "Drive9 Free Trial",
			"billingMode":  "free_trial",
			"interval":     "none",
			"basePriceUsd": "0.000000",
		},
		"state": map[string]any{
			"period": map[string]any{
				"start": "2026-12-01T00:00:00Z",
				"end":   "2026-12-31T00:00:00Z",
			},
			"lifetimeCreditGrantedUsd":  "0.000000",
			"lifetimeCreditReversedUsd": "0.000000",
			"status":                    "active",
		},
	}
	for i := 0; i < 2; i++ {
		resp, raw = doStatefulCall(t, srv, "/zeroclick/access", trialWrite, "zacc_trial_001:1", "agt_buyer_001", stateful.PurposeWrite, current.Unix(), true)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("trial write #%d: want 200, got %d (%s)", i+1, resp.StatusCode, raw)
		}
	}
	if provisionCalls.Load() != 1 {
		t.Fatalf("duplicate write must provision exactly once, got %d", provisionCalls.Load())
	}

	// 4. Mint key #1 and call Drive9 through /drive9/v1/fs/ls.
	resp, raw = doStatefulCall(t, srv, "/zeroclick/access/zacc_trial_001/keys", map[string]any{"agentId": "agt_buyer_001", "buyerId": "byr_human_001"}, "mint_1", "agt_buyer_001", stateful.PurposeMint, current.Unix(), true)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("mint #1: want 200, got %d (%s)", resp.StatusCode, raw)
	}
	var mint1 struct {
		APIKey  string `json:"apiKey"`
		MaxKeys int    `json:"maxKeys"`
	}
	if err := json.Unmarshal(raw, &mint1); err != nil || mint1.APIKey == "" || mint1.MaxKeys != 1 {
		t.Fatalf("unexpected mint #1 response: %s", raw)
	}

	callFS := func(key string) int {
		req, _ := http.NewRequest(http.MethodGet, srv.URL+"/drive9/v1/fs/ls", nil)
		req.Header.Set("Authorization", "Bearer "+key)
		r, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("proxy call: %v", err)
		}
		_ = r.Body.Close()
		return r.StatusCode
	}
	if code := callFS(mint1.APIKey); code != http.StatusOK {
		t.Fatalf("proxy with active key #1: want 200, got %d", code)
	}
	if fsCalls.Load() != 1 {
		t.Fatalf("expected 1 upstream fs call, got %d", fsCalls.Load())
	}

	// 5. Remint rotates key: old key must fail 401, new key must pass 200.
	resp, raw = doStatefulCall(t, srv, "/zeroclick/access/zacc_trial_001/keys", map[string]any{"agentId": "agt_buyer_001", "buyerId": "byr_human_001"}, "mint_2", "agt_buyer_001", stateful.PurposeMint, current.Unix(), true)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("mint #2: want 200, got %d (%s)", resp.StatusCode, raw)
	}
	var mint2 struct {
		APIKey string `json:"apiKey"`
	}
	_ = json.Unmarshal(raw, &mint2)
	if code := callFS(mint1.APIKey); code != http.StatusUnauthorized {
		t.Fatalf("revoked key #1: want 401, got %d", code)
	}
	if code := callFS(mint2.APIKey); code != http.StatusOK {
		t.Fatalf("rotated key #2: want 200, got %d", code)
	}

	// 6. Period expiry (no push from ZeroClick) must be blocked locally with 403.
	current = time.Date(2027, 1, 2, 0, 0, 0, 0, time.UTC)
	if code := callFS(mint2.APIKey); code != http.StatusForbidden {
		t.Fatalf("expired period: want 403, got %d", code)
	}

	// 7. Reset clock & suspend account -> must block with 403.
	current = time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)
	trialWrite["stateVersion"] = 2
	trialWrite["idempotencyKey"] = "zacc_trial_001:2"
	trialWrite["state"].(map[string]any)["status"] = "suspended"
	resp, raw = doStatefulCall(t, srv, "/zeroclick/access", trialWrite, "zacc_trial_001:2", "agt_buyer_001", stateful.PurposeWrite, current.Unix(), true)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("suspend write: want 200, got %d (%s)", resp.StatusCode, raw)
	}
	if code := callFS(mint2.APIKey); code != http.StatusForbidden {
		t.Fatalf("suspended account: want 403, got %d", code)
	}
}

func TestIdentifyFreeProvisionLane(t *testing.T) {
	current := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	_, srv, provisionCalls, _ := newTestHarness(t, func() time.Time { return current })

	// 1. Unsigned call rejected with 401.
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/zeroclick/provision", bytes.NewReader([]byte(`{}`)))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("unsigned identify: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unsigned identify: want 401, got %d", resp.StatusCode)
	}

	// 1b. Signed proxy probe without zc-agent-id returns 402 Payment Required without provisioning.
	probeBody := []byte(`{}`)
	probeReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/zeroclick/provision", bytes.NewReader(probeBody))
	probeReq.Header.Set("content-type", "application/json")
	probeReq.Header.Set("zc-request-id", "zcreq_probe_402")
	probeReq.Header.Set("zc-signature", signProxyRequest(testSecret, testKID, http.MethodPost, "/v1/zeroclick/provision", probeBody, "zcreq_probe_402", "", current.Unix()))
	probeResp, err := http.DefaultClient.Do(probeReq)
	if err != nil {
		t.Fatalf("signed probe without agent-id: %v", err)
	}
	_ = probeResp.Body.Close()
	if probeResp.StatusCode != http.StatusPaymentRequired {
		t.Fatalf("signed probe without agent-id: want 402, got %d", probeResp.StatusCode)
	}
	if provisionCalls.Load() != 0 {
		t.Fatalf("402 probe must not provision Drive9 workspace, got %d", provisionCalls.Load())
	}

	// 2. Signed ZeroClick Identify call provisions once and reuses on second call.
	for i := 0; i < 2; i++ {
		body := []byte(`{}`)
		reqID := fmt.Sprintf("zcreq_id_%d", i+1)
		agentID := "agt_free_007"
		req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/zeroclick/provision", bytes.NewReader(body))
		req.Header.Set("content-type", "application/json")
		req.Header.Set("zc-request-id", reqID)
		req.Header.Set("zc-agent-id", agentID)
		req.Header.Set("zc-signature", signProxyRequest(testSecret, testKID, http.MethodPost, "/v1/zeroclick/provision", body, reqID, agentID, current.Unix()))
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("identify #%d: %v", i+1, err)
		}
		raw, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("identify #%d: want 200, got %d (%s)", i+1, resp.StatusCode, raw)
		}
		var out struct {
			AgentID  string `json:"agent_id"`
			TenantID string `json:"tenant_id"`
			APIKey   string `json:"api_key"`
			Created  bool   `json:"created"`
		}
		if err := json.Unmarshal(raw, &out); err != nil {
			t.Fatalf("decode identify #%d: %v", i+1, err)
		}
		if out.AgentID != agentID || out.TenantID != "tenant_mock_1" || out.APIKey == "" {
			t.Fatalf("unexpected identify #%d output: %s", i+1, raw)
		}
		if (i == 0 && !out.Created) || (i == 1 && out.Created) {
			t.Fatalf("identify #%d created=%v unexpected", i+1, out.Created)
		}
	}
	if provisionCalls.Load() != 1 {
		t.Fatalf("expected 1 Drive9 provision call for same agent, got %d", provisionCalls.Load())
	}
}

func TestLoadEnvFilePermissionsAndParsing(t *testing.T) {
	dir := t.TempDir()

	// Loose permissions (0644) must be refused.
	loose := filepath.Join(dir, "loose.env")
	if err := os.WriteFile(loose, []byte("ZEROCLICK_SIGNING_SECRETS=k1:s1\n"), 0o644); err != nil {
		t.Fatalf("write loose env: %v", err)
	}
	if err := loadEnvFileIfPresent(loose); err == nil {
		t.Fatalf("expected error for 0644 env file, got nil")
	}

	// Strict 0600 file loads unset vars without overriding existing env.
	strict := filepath.Join(dir, "strict.env")
	content := "# comment\nexport TEST_ZC_LOADED=\"kid1:placeholder_val\"\nTEST_ZC_EXISTING='from_file'\n"
	if err := os.WriteFile(strict, []byte(content), 0o600); err != nil {
		t.Fatalf("write strict env: %v", err)
	}
	t.Setenv("TEST_ZC_EXISTING", "from_env")
	_ = os.Unsetenv("TEST_ZC_LOADED")
	t.Cleanup(func() { _ = os.Unsetenv("TEST_ZC_LOADED") })

	if err := loadEnvFileIfPresent(strict); err != nil {
		t.Fatalf("load 0600 env file: %v", err)
	}
	if got := os.Getenv("TEST_ZC_LOADED"); got != "kid1:placeholder_val" {
		t.Fatalf("TEST_ZC_LOADED: want kid1:placeholder_val, got %q", got)
	}
	if got := os.Getenv("TEST_ZC_EXISTING"); got != "from_env" {
		t.Fatalf("TEST_ZC_EXISTING should keep process env value, got %q", got)
	}
}
