package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cdn.zeroclick.io/sdks/sellers-go/stateful"
)

const (
	testKID        = "kid_gateway_test_001"
	testSigningKey = "gateway-unit-test-signing-key"
	testAdminTok   = "gateway-unit-test-admin-token"
	testHousePub   = "house-public-fixture"
	testHousePriv  = "house-private-fixture"
)

func testMasterKey() []byte {
	key := make([]byte, 32)
	for i := range key {
		key[i] = byte(i + 1)
	}
	return key
}

func doStatefulSigned(t *testing.T, srv *httptest.Server, path string, payload map[string]any, reqID, agentID string, purpose stateful.Purpose, ts int64) (*http.Response, []byte) {
	t.Helper()
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}
	req, err := http.NewRequest(http.MethodPost, srv.URL+path, bytes.NewReader(body))
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("content-type", "application/json")
	req.Header.Set("zc-request-id", reqID)
	req.Header.Set("zc-agent-id", agentID)
	if buyerID, _ := payload["buyerId"].(string); buyerID != "" {
		req.Header.Set("zc-buyer-id", buyerID)
	}
	if buyerEmail, _ := payload["buyerEmail"].(string); buyerEmail != "" {
		req.Header.Set("zc-buyer-email", buyerEmail)
	}
	sig := stateful.SignRequest(stateful.SignParams{
		Secret:       testSigningKey,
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
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("HTTP %s: %v", path, err)
	}
	raw, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	return resp, raw
}

func TestKeyCipherRoundTripAndTamper(t *testing.T) {
	b64 := base64.StdEncoding.EncodeToString(testMasterKey())
	parsed, err := ParseMasterKey(b64)
	if err != nil || len(parsed) != 32 {
		t.Fatalf("ParseMasterKey: err=%v len=%d", err, len(parsed))
	}
	c, err := NewKeyCipher(parsed)
	if err != nil {
		t.Fatalf("NewKeyCipher: %v", err)
	}
	plain := "drive9_owner_fixture_token_value"
	enc, err := c.Encrypt(plain)
	if err != nil {
		t.Fatalf("Encrypt: %v", err)
	}
	if strings.Contains(enc, plain) {
		t.Fatalf("ciphertext contains plaintext")
	}
	got, err := c.Decrypt(enc)
	if err != nil || got != plain {
		t.Fatalf("Decrypt: got=%q err=%v", got, err)
	}
	// Flip a character in the ciphertext to verify GCM integrity check fails.
	tampered := enc[:len(enc)-2] + "AA"
	if tampered == enc {
		tampered = enc[:len(enc)-2] + "BB"
	}
	if _, err := c.Decrypt(tampered); err == nil {
		t.Fatalf("expected error decrypting tampered ciphertext")
	}
}

func TestAsyncProvisionLifecycleAndNativeTokenMint(t *testing.T) {
	current := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

	var (
		createCalls        atomic.Int32
		statusCalls        atomic.Int32
		tokenMintCalls     atomic.Int32
		quotaUpdateCalls   atomic.Int32
		failFirstRevoke    atomic.Bool
		tenantReady        atomic.Bool
		mu                 sync.Mutex
		revokedTokenIDs    []string
		lastIssuedTTL      int64
		lastUpdatedStorage int64
	)
	failFirstRevoke.Store(true)

	drive9Mock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/admin/tenants":
			if r.Header.Get(headerTiDBPublicKey) != testHousePub || r.Header.Get(headerTiDBPrivateKey) != testHousePriv {
				http.Error(w, "unauthorized house creds", http.StatusUnauthorized)
				return
			}
			var body struct {
				MaxStorageSize int64 `json:"max_storage_size"`
				MaxFileSize    int64 `json:"max_file_size"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			if body.MaxStorageSize != 100 || body.MaxFileSize != 10 {
				http.Error(w, fmt.Sprintf("unexpected free quota (MiB) storage=%d file=%d", body.MaxStorageSize, body.MaxFileSize), http.StatusBadRequest)
				return
			}
			n := createCalls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(CreateTenantResult{
				TenantID:      fmt.Sprintf("tenant_live_%d", n),
				APIKey:        fmt.Sprintf("drive9_owner_secret_fixture_%d", n),
				Status:        "provisioning",
				CloudProvider: "aws",
				Region:        "us-east-1",
			})

		case r.Method == http.MethodGet && r.URL.Path == "/v1/status":
			if r.Header.Get("Authorization") != "Bearer drive9_owner_secret_fixture_1" {
				http.Error(w, "bad owner key", http.StatusUnauthorized)
				return
			}
			statusCalls.Add(1)
			st := "provisioning"
			if tenantReady.Load() {
				st = "active"
			}
			writeJSON(w, http.StatusOK, map[string]string{"tenant_id": "tenant_live_1", "status": st})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/tokens":
			if r.Header.Get("Authorization") != "Bearer drive9_owner_secret_fixture_1" {
				http.Error(w, "bad owner key", http.StatusUnauthorized)
				return
			}
			var body struct {
				Subject    string `json:"subject"`
				TTLSeconds int64  `json:"ttl_seconds"`
				Scopes     []struct {
					Prefix string   `json:"prefix"`
					Ops    []string `json:"ops"`
				} `json:"scopes"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.TTLSeconds <= 0 || len(body.Scopes) == 0 {
				http.Error(w, "invalid token request", http.StatusBadRequest)
				return
			}
			mu.Lock()
			lastIssuedTTL = body.TTLSeconds
			mu.Unlock()
			n := tokenMintCalls.Add(1)
			exp := current.Add(time.Duration(body.TTLSeconds) * time.Second)
			writeJSON(w, http.StatusCreated, ScopedTokenResult{
				Token:     fmt.Sprintf("drive9_scoped_token_%d", n),
				TokenID:   fmt.Sprintf("tok_id_%d", n),
				Subject:   body.Subject,
				ScopeKind: "fs_scoped",
				ExpiresAt: &exp,
			})

		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/v1/tokens/"):
			if r.Header.Get("Authorization") != "Bearer drive9_owner_secret_fixture_1" {
				http.Error(w, "bad owner key", http.StatusUnauthorized)
				return
			}
			tokID := strings.TrimPrefix(r.URL.Path, "/v1/tokens/")
			if failFirstRevoke.Swap(false) {
				http.Error(w, "transient error", http.StatusServiceUnavailable)
				return
			}
			mu.Lock()
			revokedTokenIDs = append(revokedTokenIDs, tokID)
			mu.Unlock()
			writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/admin/tenants/tenant_live_1/quota":
			var body QuotaConfig
			_ = json.NewDecoder(r.Body).Decode(&body)
			quotaUpdateCalls.Add(1)
			mu.Lock()
			if body.MaxStorageSize != nil {
				lastUpdatedStorage = *body.MaxStorageSize
			}
			mu.Unlock()
			writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})

		default:
			http.NotFound(w, r)
		}
	}))
	defer drive9Mock.Close()

	statePath := filepath.Join(t.TempDir(), "state.json")
	store, err := NewFileStore(statePath)
	if err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
	cipher, _ := NewKeyCipher(testMasterKey())
	d9 := NewHTTPDrive9Client(drive9Mock.URL, testHousePub, testHousePriv, drive9Mock.Client())
	gw, err := NewGateway(GatewayConfig{
		RegionCode:     "aws-us-east-1",
		Drive9Server:   drive9Mock.URL,
		SigningSecrets: map[string]string{testKID: testSigningKey},
		Plans:          DefaultPlanCatalog(),
		AdminToken:     testAdminTok,
		Now:            func() time.Time { return current },
		Logger:         log.New(io.Discard, "", 0),
	}, store, cipher, d9)
	if err != nil {
		t.Fatalf("NewGateway: %v", err)
	}
	srv := httptest.NewServer(gw.Handler())
	defer srv.Close()

	// 1. Official ZeroClick verification probe (zacc_verify_) passes with ZERO Drive9 calls.
	verifyWrite := map[string]any{
		"accessId":       "zacc_verify_001",
		"agentId":        "agt_verify",
		"buyerId":        nil,
		"buyerEmail":     nil,
		"stateVersion":   1,
		"idempotencyKey": "zacc_verify_001:1",
		"plan": map[string]any{
			"slug":         "zeroclick-verification",
			"name":         "ZeroClick Verification",
			"billingMode":  "subscription",
			"interval":     "day",
			"basePriceUsd": "0.000000",
		},
		"state": map[string]any{
			"status":                    "active",
			"period":                    map[string]any{"start": "2026-12-01T00:00:00Z", "end": "2027-01-01T00:00:00Z"},
			"lifetimeCreditGrantedUsd":  nil,
			"lifetimeCreditReversedUsd": nil,
		},
	}
	resp, raw := doStatefulSigned(t, srv, "/zeroclick/access", verifyWrite, "req_v1", "agt_verify", stateful.PurposeWrite, current.Unix())
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(raw), `"active"`) {
		t.Fatalf("verify write: status=%d body=%s", resp.StatusCode, raw)
	}
	resp, raw = doStatefulSigned(t, srv, "/zeroclick/access/zacc_verify_001/keys", map[string]any{"agentId": "agt_verify", "buyerId": nil}, "req_v2", "agt_verify", stateful.PurposeMint, current.Unix())
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(raw), `"d9zc_verify_`) {
		t.Fatalf("verify mint: status=%d body=%s", resp.StatusCode, raw)
	}
	if createCalls.Load() != 0 {
		t.Fatalf("verify probe must not call Drive9, got %d", createCalls.Load())
	}

	// 2. Real buyer write returns immediately with lifecycle=provisioning (0 synchronous Drive9 calls).
	realWrite := map[string]any{
		"accessId":       "zacc_buyer_100",
		"agentId":        "agt_buyer_100",
		"buyerId":        "byr_100",
		"buyerEmail":     "buyer@example.com",
		"stateVersion":   1,
		"idempotencyKey": "zacc_buyer_100:1",
		"plan": map[string]any{
			"slug":         "drive9-free-trial",
			"name":         "Drive9 Free Trial",
			"billingMode":  "free_trial",
			"interval":     "none",
			"basePriceUsd": "0.000000",
		},
		"state": map[string]any{
			"status":                    "active",
			"period":                    map[string]any{"start": "2026-12-01T00:00:00Z", "end": "2026-12-08T10:00:00Z"},
			"lifetimeCreditGrantedUsd":  nil,
			"lifetimeCreditReversedUsd": nil,
		},
	}
	resp, raw = doStatefulSigned(t, srv, "/zeroclick/access", realWrite, "req_b1", "agt_buyer_100", stateful.PurposeWrite, current.Unix())
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(raw), `"provisioning"`) {
		t.Fatalf("real write: want 200 provisioning, got %d (%s)", resp.StatusCode, raw)
	}
	if createCalls.Load() != 0 {
		t.Fatalf("onWrite must be async (0 sync Drive9 calls), got %d", createCalls.Load())
	}

	// Mint before ready returns 409 NotProvisioned.
	resp, raw = doStatefulSigned(t, srv, "/zeroclick/access/zacc_buyer_100/keys", map[string]any{"agentId": "agt_buyer_100", "buyerId": "byr_100"}, "req_m0", "agt_buyer_100", stateful.PurposeMint, current.Unix())
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("mint while provisioning: want 409, got %d (%s)", resp.StatusCode, raw)
	}

	// 3. First reconcile creates tenant (status=provisioning); second polls /v1/status -> still waiting; third becomes ready.
	gw.ReconcileOnce(context.Background())
	if createCalls.Load() != 1 {
		t.Fatalf("expected 1 Drive9 tenant create, got %d", createCalls.Load())
	}
	gw.ReconcileOnce(context.Background())
	if statusCalls.Load() < 1 {
		t.Fatalf("expected /v1/status poll while waiting_active")
	}
	tenantReady.Store(true)
	gw.ReconcileOnce(context.Background())

	rec, _ := store.Get("zacc_buyer_100")
	if rec.ProvisionState != ProvisionReady {
		t.Fatalf("want ProvisionReady, got %s", rec.ProvisionState)
	}
	// Verify state file on disk never stores plaintext owner key.
	diskBytes, err := os.ReadFile(statePath)
	if err != nil {
		t.Fatalf("read state file: %v", err)
	}
	if bytes.Contains(diskBytes, []byte("drive9_owner_secret_fixture_1")) {
		t.Fatalf("plaintext owner key leaked into state.json!")
	}

	// 4. Mint #1 returns native drive9_... token with TTL aligned to 7 days (period.end).
	resp, raw = doStatefulSigned(t, srv, "/zeroclick/access/zacc_buyer_100/keys", map[string]any{"agentId": "agt_buyer_100", "buyerId": "byr_100"}, "req_m1", "agt_buyer_100", stateful.PurposeMint, current.Unix())
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(raw), `"drive9_scoped_token_1"`) {
		t.Fatalf("mint #1: status=%d body=%s", resp.StatusCode, raw)
	}
	mu.Lock()
	gotTTL := lastIssuedTTL
	mu.Unlock()
	if gotTTL != 7*24*3600 {
		t.Fatalf("mint #1 TTL = %d, want %d", gotTTL, 7*24*3600)
	}

	// 5. Mint #2 rotates key; first revoke attempt returns 503 -> queued and retried by ReconcileOnce!
	resp, raw = doStatefulSigned(t, srv, "/zeroclick/access/zacc_buyer_100/keys", map[string]any{"agentId": "agt_buyer_100", "buyerId": "byr_100"}, "req_m2", "agt_buyer_100", stateful.PurposeMint, current.Unix())
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(raw), `"drive9_scoped_token_2"`) {
		t.Fatalf("mint #2: status=%d body=%s", resp.StatusCode, raw)
	}
	gw.ReconcileOnce(context.Background())
	mu.Lock()
	revokedCopy := append([]string(nil), revokedTokenIDs...)
	mu.Unlock()
	if len(revokedCopy) != 1 || revokedCopy[0] != "tok_id_1" {
		t.Fatalf("expected tok_id_1 revoked after retry, got %v", revokedCopy)
	}

	// 6. Upgrade plan to drive9-pro -> reconciler syncs upgraded quota (10 GiB).
	realWrite["stateVersion"] = 2
	realWrite["idempotencyKey"] = "zacc_buyer_100:2"
	realWrite["plan"] = map[string]any{
		"slug":         "drive9-pro",
		"name":         "Drive9 Pro",
		"billingMode":  "subscription",
		"interval":     "month",
		"basePriceUsd": "20.000000",
	}
	resp, raw = doStatefulSigned(t, srv, "/zeroclick/access", realWrite, "req_b2", "agt_buyer_100", stateful.PurposeWrite, current.Unix())
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("upgrade write: status=%d body=%s", resp.StatusCode, raw)
	}
	gw.ReconcileOnce(context.Background())
	if quotaUpdateCalls.Load() != 1 || lastUpdatedStorage != 10240 {
		t.Fatalf("quota sync: calls=%d storageMiB=%d", quotaUpdateCalls.Load(), lastUpdatedStorage)
	}

	// 7. Suspend -> revokes tok_id_2 and blocks future mints with 409.
	realWrite["stateVersion"] = 3
	realWrite["idempotencyKey"] = "zacc_buyer_100:3"
	realWrite["state"].(map[string]any)["status"] = "suspended"
	resp, raw = doStatefulSigned(t, srv, "/zeroclick/access", realWrite, "req_b3", "agt_buyer_100", stateful.PurposeWrite, current.Unix())
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("suspend write: status=%d body=%s", resp.StatusCode, raw)
	}
	gw.ReconcileOnce(context.Background())
	mu.Lock()
	revokedCopy = append([]string(nil), revokedTokenIDs...)
	mu.Unlock()
	if len(revokedCopy) != 2 || revokedCopy[1] != "tok_id_2" {
		t.Fatalf("expected tok_id_2 revoked on suspend, got %v", revokedCopy)
	}
	resp, _ = doStatefulSigned(t, srv, "/zeroclick/access/zacc_buyer_100/keys", map[string]any{"agentId": "agt_buyer_100", "buyerId": "byr_100"}, "req_m3", "agt_buyer_100", stateful.PurposeMint, current.Unix())
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("mint while suspended: want 409, got %d", resp.StatusCode)
	}
}

func TestAmbiguousCreateMarksUnknownAndStopsAutoRetry(t *testing.T) {
	current := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	var createCalls atomic.Int32
	var return502 atomic.Bool
	return502.Store(true)

	drive9Mock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/admin/tenants":
			createCalls.Add(1)
			if return502.Load() {
				http.Error(w, "upstream gateway timeout", http.StatusBadGateway)
				return
			}
			writeJSON(w, http.StatusAccepted, CreateTenantResult{
				TenantID: "tenant_recovered_1",
				APIKey:   "drive9_owner_recovered_1",
				Status:   "active",
			})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/status":
			writeJSON(w, http.StatusOK, map[string]string{"tenant_id": "tenant_attached_1", "status": "active"})
		default:
			http.NotFound(w, r)
		}
	}))
	defer drive9Mock.Close()

	store, _ := NewFileStore(filepath.Join(t.TempDir(), "state.json"))
	cipher, _ := NewKeyCipher(testMasterKey())
	d9 := NewHTTPDrive9Client(drive9Mock.URL, testHousePub, testHousePriv, drive9Mock.Client())
	gw, _ := NewGateway(GatewayConfig{
		Drive9Server:   drive9Mock.URL,
		SigningSecrets: map[string]string{testKID: testSigningKey},
		Plans:          DefaultPlanCatalog(),
		AdminToken:     testAdminTok,
		Now:            func() time.Time { return current },
		Logger:         log.New(io.Discard, "", 0),
	}, store, cipher, d9)
	srv := httptest.NewServer(gw.Handler())
	defer srv.Close()

	writePayload := map[string]any{
		"accessId":       "zacc_ambig_1",
		"agentId":        "agt_ambig_1",
		"buyerId":        "byr_ambig_1",
		"buyerEmail":     nil,
		"stateVersion":   1,
		"idempotencyKey": "zacc_ambig_1:1",
		"plan": map[string]any{
			"slug":         "drive9-free-trial",
			"name":         "Drive9 Free Trial",
			"billingMode":  "free_trial",
			"interval":     "none",
			"basePriceUsd": "0.000000",
		},
		"state": map[string]any{
			"status":                    "active",
			"period":                    map[string]any{"start": "2026-12-01T00:00:00Z", "end": nil},
			"lifetimeCreditGrantedUsd":  nil,
			"lifetimeCreditReversedUsd": nil,
		},
	}
	resp, _ := doStatefulSigned(t, srv, "/zeroclick/access", writePayload, "req_a1", "agt_ambig_1", stateful.PurposeWrite, current.Unix())
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("initial write: status=%d", resp.StatusCode)
	}

	// Reconcile hits 502 -> must mark unknown and NEVER auto-retry even across repeated ticks & writes!
	gw.ReconcileOnce(context.Background())
	gw.ReconcileOnce(context.Background())
	gw.ReconcileOnce(context.Background())
	if createCalls.Load() != 1 {
		t.Fatalf("ambiguous outcome must NOT auto-retry CreateTenant, got %d calls", createCalls.Load())
	}
	rec, _ := store.Get("zacc_ambig_1")
	if rec.ProvisionState != ProvisionUnknown {
		t.Fatalf("want ProvisionUnknown, got %s", rec.ProvisionState)
	}

	// Admin endpoint requires valid bearer token and hides secret fields.
	unauthResp, _ := http.Get(srv.URL + "/admin/accounts?provision_state=unknown")
	_ = unauthResp.Body.Close()
	if unauthResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthenticated admin list: want 401, got %d", unauthResp.StatusCode)
	}

	req, _ := http.NewRequest(http.MethodGet, srv.URL+"/admin/accounts?provision_state=unknown", nil)
	req.Header.Set("Authorization", "Bearer "+testAdminTok)
	listResp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("admin list: %v", err)
	}
	listRaw, _ := io.ReadAll(listResp.Body)
	_ = listResp.Body.Close()
	if listResp.StatusCode != http.StatusOK || !strings.Contains(string(listRaw), `"zacc_ambig_1"`) {
		t.Fatalf("admin list unexpected: %d %s", listResp.StatusCode, listRaw)
	}
	if strings.Contains(string(listRaw), "encrypted_owner_key") {
		t.Fatalf("admin list must not expose encrypted_owner_key")
	}

	// Operator confirms no cluster was created and explicitly triggers retry.
	return502.Store(false)
	retryReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/admin/accounts/zacc_ambig_1/reconcile", strings.NewReader(`{"action":"retry"}`))
	retryReq.Header.Set("Authorization", "Bearer "+testAdminTok)
	retryResp, _ := http.DefaultClient.Do(retryReq)
	_ = retryResp.Body.Close()
	if retryResp.StatusCode != http.StatusOK {
		t.Fatalf("operator retry: want 200, got %d", retryResp.StatusCode)
	}
	gw.ReconcileOnce(context.Background())
	rec, _ = store.Get("zacc_ambig_1")
	if rec.ProvisionState != ProvisionReady || rec.TenantID != "tenant_recovered_1" {
		t.Fatalf("after operator retry: state=%s tenant=%s", rec.ProvisionState, rec.TenantID)
	}
}

func TestCrashRecoveryPromotesInFlightToUnknown(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	raw := `{"accounts":{"zacc_crash_1":{"access_id":"zacc_crash_1","status":"active","provision_state":"in_flight","plan_slug":"drive9-free-trial"}}}`
	if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
		t.Fatalf("write crash fixture: %v", err)
	}
	store, err := NewFileStore(path)
	if err != nil {
		t.Fatalf("NewFileStore crash recovery: %v", err)
	}
	rec, ok := store.Get("zacc_crash_1")
	if !ok || rec.ProvisionState != ProvisionUnknown {
		t.Fatalf("stranded in_flight must become unknown on restart, got ok=%v state=%s", ok, rec.ProvisionState)
	}
}

func TestOperatorAttachAndDefinitive4xxFailure(t *testing.T) {
	current := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	var createCalls atomic.Int32

	drive9Mock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/admin/tenants":
			createCalls.Add(1)
			http.Error(w, "invalid quota", http.StatusBadRequest)
		case r.Method == http.MethodGet && r.URL.Path == "/v1/status":
			if r.Header.Get("Authorization") != "Bearer drive9_attached_owner_fixture" {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			writeJSON(w, http.StatusOK, map[string]string{"tenant_id": "tenant_attached_1", "status": "active"})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/tokens":
			exp := current.Add(7 * 24 * time.Hour)
			writeJSON(w, http.StatusCreated, ScopedTokenResult{
				Token:     "drive9_attached_scoped_1",
				TokenID:   "tok_attached_1",
				ScopeKind: "fs_scoped",
				ExpiresAt: &exp,
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer drive9Mock.Close()

	store, _ := NewFileStore(filepath.Join(t.TempDir(), "state.json"))
	cipher, _ := NewKeyCipher(testMasterKey())
	d9 := NewHTTPDrive9Client(drive9Mock.URL, testHousePub, testHousePriv, drive9Mock.Client())
	gw, _ := NewGateway(GatewayConfig{
		Drive9Server:   drive9Mock.URL,
		SigningSecrets: map[string]string{testKID: testSigningKey},
		Plans:          DefaultPlanCatalog(),
		AdminToken:     testAdminTok,
		Now:            func() time.Time { return current },
		Logger:         log.New(io.Discard, "", 0),
	}, store, cipher, d9)
	srv := httptest.NewServer(gw.Handler())
	defer srv.Close()

	// Definitive 400 -> ProvisionFailed (not unknown) and stops auto-retry.
	writePayload := map[string]any{
		"accessId":       "zacc_attach_1",
		"agentId":        "agt_attach_1",
		"buyerId":        "byr_attach_1",
		"buyerEmail":     nil,
		"stateVersion":   1,
		"idempotencyKey": "zacc_attach_1:1",
		"plan": map[string]any{
			"slug":         "drive9-free-trial",
			"name":         "Drive9 Free Trial",
			"billingMode":  "free_trial",
			"interval":     "none",
			"basePriceUsd": "0.000000",
		},
		"state": map[string]any{
			"status":                    "active",
			"period":                    map[string]any{"start": "2026-12-01T00:00:00Z", "end": nil},
			"lifetimeCreditGrantedUsd":  nil,
			"lifetimeCreditReversedUsd": nil,
		},
	}
	resp, _ := doStatefulSigned(t, srv, "/zeroclick/access", writePayload, "req_at1", "agt_attach_1", stateful.PurposeWrite, current.Unix())
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("write: status=%d", resp.StatusCode)
	}
	gw.ReconcileOnce(context.Background())
	gw.ReconcileOnce(context.Background())
	if createCalls.Load() != 1 {
		t.Fatalf("definitive 400 must not auto-retry, got %d calls", createCalls.Load())
	}
	rec, _ := store.Get("zacc_attach_1")
	if rec.ProvisionState != ProvisionFailed {
		t.Fatalf("want ProvisionFailed, got %s", rec.ProvisionState)
	}

	// Operator attaches an existing Drive9 tenant -> becomes ready and mints scoped token!
	attachReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/admin/accounts/zacc_attach_1/reconcile",
		strings.NewReader(`{"action":"attach","tenant_id":"tenant_attached_1","owner_api_key":"drive9_attached_owner_fixture"}`))
	attachReq.Header.Set("Authorization", "Bearer "+testAdminTok)
	attachResp, _ := http.DefaultClient.Do(attachReq)
	_ = attachResp.Body.Close()
	if attachResp.StatusCode != http.StatusOK {
		t.Fatalf("operator attach: want 200, got %d", attachResp.StatusCode)
	}
	gw.ReconcileOnce(context.Background())

	resp, raw := doStatefulSigned(t, srv, "/zeroclick/access/zacc_attach_1/keys", map[string]any{"agentId": "agt_attach_1", "buyerId": "byr_attach_1"}, "req_at2", "agt_attach_1", stateful.PurposeMint, current.Unix())
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(raw), `"drive9_attached_scoped_1"`) {
		t.Fatalf("mint after attach: status=%d body=%s", resp.StatusCode, raw)
	}
}

func TestLoadEnvFileStrictPermissions(t *testing.T) {
	dir := t.TempDir()
	loose := filepath.Join(dir, "loose.env")
	if err := os.WriteFile(loose, []byte("GATEWAY_TEST_K=v\n"), 0o644); err != nil {
		t.Fatalf("write loose: %v", err)
	}
	if err := loadEnvFileIfPresent(loose); err == nil {
		t.Fatalf("expected error on 0644 env file")
	}
	strict := filepath.Join(dir, "strict.env")
	if err := os.WriteFile(strict, []byte("GATEWAY_TEST_K=ok_val\n"), 0o600); err != nil {
		t.Fatalf("write strict: %v", err)
	}
	_ = os.Unsetenv("GATEWAY_TEST_K")
	t.Cleanup(func() { _ = os.Unsetenv("GATEWAY_TEST_K") })
	if err := loadEnvFileIfPresent(strict); err != nil {
		t.Fatalf("load 0600 env file: %v", err)
	}
	if got := os.Getenv("GATEWAY_TEST_K"); got != "ok_val" {
		t.Fatalf("want ok_val, got %q", got)
	}
}

func TestMintRevokesWhenSuspendedMidFlight(t *testing.T) {
	current := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	mintStarted := make(chan struct{})
	releaseMint := make(chan struct{})
	var revokedID atomic.Value

	drive9Mock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/tokens":
			close(mintStarted)
			<-releaseMint
			exp := current.Add(24 * time.Hour)
			writeJSON(w, http.StatusCreated, ScopedTokenResult{
				Token:     "drive9_raced_token_must_not_publish",
				TokenID:   "tok_raced_1",
				ScopeKind: "fs_scoped",
				ExpiresAt: &exp,
			})
		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/v1/tokens/"):
			revokedID.Store(strings.TrimPrefix(r.URL.Path, "/v1/tokens/"))
			writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
		default:
			http.NotFound(w, r)
		}
	}))
	defer drive9Mock.Close()

	store, _ := NewFileStore(filepath.Join(t.TempDir(), "state.json"))
	cipher, _ := NewKeyCipher(testMasterKey())
	encKey, _ := cipher.Encrypt("drive9_owner_race_fixture")
	_, _ = store.Update("zacc_race_1", func(_ *AccountRecord) (*AccountRecord, bool, error) {
		return &AccountRecord{
			AccessID:          "zacc_race_1",
			Status:            "active",
			PlanSlug:          "drive9-free-trial",
			StateVersion:      1,
			ProvisionState:    ProvisionReady,
			TenantID:          "tenant_race_1",
			EncryptedOwnerKey: encKey,
		}, true, nil
	})
	d9 := NewHTTPDrive9Client(drive9Mock.URL, testHousePub, testHousePriv, drive9Mock.Client())
	gw, _ := NewGateway(GatewayConfig{
		Drive9Server:   drive9Mock.URL,
		SigningSecrets: map[string]string{testKID: testSigningKey},
		Plans:          DefaultPlanCatalog(),
		Now:            func() time.Time { return current },
		Logger:         log.New(io.Discard, "", 0),
	}, store, cipher, d9)
	srv := httptest.NewServer(gw.Handler())
	defer srv.Close()

	// Start mint in a goroutine; while Drive9 POST /v1/tokens is in flight, suspend the account.
	type mintOutcome struct {
		status int
		body   string
	}
	resCh := make(chan mintOutcome, 1)
	go func() {
		resp, raw := doStatefulSigned(t, srv, "/zeroclick/access/zacc_race_1/keys",
			map[string]any{"agentId": "agt_race_1", "buyerId": "byr_race_1"}, "req_rm1", "agt_race_1", stateful.PurposeMint, current.Unix())
		resCh <- mintOutcome{status: resp.StatusCode, body: string(raw)}
	}()

	<-mintStarted
	suspendWrite := map[string]any{
		"accessId":       "zacc_race_1",
		"agentId":        "agt_race_1",
		"buyerId":        "byr_race_1",
		"buyerEmail":     nil,
		"stateVersion":   2,
		"idempotencyKey": "zacc_race_1:2",
		"plan": map[string]any{
			"slug":         "drive9-free-trial",
			"name":         "Drive9 Free Trial",
			"billingMode":  "free_trial",
			"interval":     "none",
			"basePriceUsd": "0.000000",
		},
		"state": map[string]any{
			"status":                    "suspended",
			"period":                    map[string]any{"start": "2026-12-01T00:00:00Z", "end": nil},
			"lifetimeCreditGrantedUsd":  nil,
			"lifetimeCreditReversedUsd": nil,
		},
	}
	sResp, sRaw := doStatefulSigned(t, srv, "/zeroclick/access", suspendWrite, "req_rs1", "agt_race_1", stateful.PurposeWrite, current.Unix())
	if sResp.StatusCode != http.StatusOK {
		t.Fatalf("suspend write: %d %s", sResp.StatusCode, sRaw)
	}
	close(releaseMint)

	got := <-resCh
	if got.status != http.StatusConflict || strings.Contains(got.body, "drive9_raced_token") {
		t.Fatalf("mint raced with suspend must return 409 without token, got %d %s", got.status, got.body)
	}
	if v, _ := revokedID.Load().(string); v != "tok_raced_1" {
		t.Fatalf("expected raced token tok_raced_1 to be revoked, got %q", v)
	}
	rec, _ := store.Get("zacc_race_1")
	if rec.ActiveTokenID != "" {
		t.Fatalf("ActiveTokenID must remain empty after raced suspend, got %q", rec.ActiveTokenID)
	}
}
