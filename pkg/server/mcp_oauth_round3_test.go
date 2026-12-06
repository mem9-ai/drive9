package server

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/meta"
	"github.com/mem9-ai/drive9/pkg/tenant"
	"github.com/mem9-ai/drive9/pkg/tenant/token"
)

func TestMCPOAuthConcurrentDCRHTTPRespectsMaxDynamicClients(t *testing.T) {
	const (
		maxClients = 3
		workers    = 16
	)
	env := newMCPOAuthTestEnv(t, func(cfg *MCPOAuthConfig) {
		cfg.AllowDynamicClientRegistration = true
		cfg.MaxDynamicClients = maxClients
		cfg.DCRPerIPPerMinute = 200
	})

	var (
		wg        sync.WaitGroup
		startGate = make(chan struct{})
		created   atomic.Int32
		capped    atomic.Int32
	)
	errCh := make(chan error, workers)

	for i := 0; i < workers; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-startGate
			body := fmt.Sprintf(`{"client_name":"Parallel-%d","redirect_uris":["https://claude.ai/api/mcp/auth_callback"]}`, i)
			resp, err := http.Post(env.ts.URL+"/oauth/register", "application/json", strings.NewReader(body))
			if err != nil {
				errCh <- err
				return
			}
			raw, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			switch resp.StatusCode {
			case http.StatusCreated:
				created.Add(1)
			case http.StatusTooManyRequests:
				capped.Add(1)
			default:
				errCh <- fmt.Errorf("unexpected status %d: %s", resp.StatusCode, raw)
			}
		}()
	}
	close(startGate)
	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatal(err)
	}
	if got := created.Load(); got != maxClients {
		t.Fatalf("concurrent HTTP 201 Created = %d, want exact %d", got, maxClients)
	}
	if got := capped.Load(); got != workers-maxClients {
		t.Fatalf("concurrent HTTP 429 = %d, want %d", got, workers-maxClients)
	}
	var dbCount int
	if err := env.meta.DB().QueryRow(`SELECT COUNT(*) FROM mcp_oauth_clients`).Scan(&dbCount); err != nil {
		t.Fatal(err)
	}
	if dbCount != maxClients {
		t.Fatalf("DB mcp_oauth_clients count = %d, want %d", dbCount, maxClients)
	}
}

func attemptOIDCManagedAuthorizePostForTest(t *testing.T, env *mcpOAuthTestEnv, clientID, redirectURI, challenge string, principal MCPOIDCPrincipal) (int, *http.Response, []byte) {
	t.Helper()
	env.oidc.setPrincipal(principal)
	noRedir := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

	authPath := "/oauth/authorize?client_id=" + url.QueryEscape(clientID) +
		"&redirect_uri=" + url.QueryEscape(redirectURI) +
		"&response_type=code&scope=files&state=oidc-r3&code_challenge_method=S256&code_challenge=" + challenge +
		"&resource=" + url.QueryEscape(env.ts.URL+"/mcp")

	loginResp, err := noRedir.Get(env.ts.URL + "/oauth/oidc/login?return_to=" + url.QueryEscape(authPath))
	if err != nil {
		t.Fatal(err)
	}
	_ = loginResp.Body.Close()
	idpLoc, _ := loginResp.Location()
	var oidcStateCookie *http.Cookie
	for _, c := range loginResp.Cookies() {
		if c.Name == mcpOIDCStateCookie {
			oidcStateCookie = c
		}
	}

	cbReq, _ := http.NewRequest(http.MethodGet, env.ts.URL+"/oauth/oidc/callback?code=upstream-code&state="+url.QueryEscape(idpLoc.Query().Get("state")), nil)
	cbReq.AddCookie(oidcStateCookie)
	cbResp, err := noRedir.Do(cbReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = cbResp.Body.Close()
	var oidcSessionCookie *http.Cookie
	for _, c := range cbResp.Cookies() {
		if c.Name == mcpOIDCSessionCookie {
			oidcSessionCookie = c
		}
	}

	getAuthReq, _ := http.NewRequest(http.MethodGet, env.ts.URL+authPath, nil)
	getAuthReq.AddCookie(oidcSessionCookie)
	getAuthResp, err := noRedir.Do(getAuthReq)
	if err != nil {
		t.Fatal(err)
	}
	htmlBytes, _ := io.ReadAll(getAuthResp.Body)
	_ = getAuthResp.Body.Close()
	m := csrfInputRe.FindSubmatch(htmlBytes)
	if len(m) != 2 {
		t.Fatalf("missing csrf input: %s", htmlBytes)
	}
	var consentCookie *http.Cookie
	for _, c := range getAuthResp.Cookies() {
		if c.Name == mcpOAuthConsentCookie {
			consentCookie = c
		}
	}

	postForm := url.Values{
		"csrf":        {string(m[1])},
		"auth_source": {"oidc_managed"},
		"fs_prefix":   {"/"},
		"access_mode": {"rw"},
	}
	postReq, _ := http.NewRequest(http.MethodPost, env.ts.URL+"/oauth/authorize", strings.NewReader(postForm.Encode()))
	postReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	postReq.AddCookie(consentCookie)
	postReq.AddCookie(oidcSessionCookie)
	postResp, err := noRedir.Do(postReq)
	if err != nil {
		t.Fatal(err)
	}
	rawBody, _ := io.ReadAll(postResp.Body)
	_ = postResp.Body.Close()
	return postResp.StatusCode, postResp, rawBody
}

func TestMCPOIDCBoundPendingRecoveryConnectionReadyAndDeprovisionGate(t *testing.T) {
	env := newMCPOAuthTestEnv(t, func(cfg *MCPOAuthConfig) {
		cfg.TenantMode = MCPOAuthTenantModeManagedPool
		cfg.LoginMode = MCPOAuthLoginModeTIDBOIDC
	})
	ctx := context.Background()
	cb := "https://chatgpt.com/connector_platform_oauth_redirect"
	clientID, _ := registerTestOAuthClient(t, env.ts.URL, "ChatGPT-R3", cb, "none")
	verifier := "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"
	challenge := pkceS256Challenge(verifier)

	// 1. Bound TenantPending WITH ready DB connection (crash between UpdateTenantConnection and UpdateTenantStatus):
	// Must promote pending -> provisioning -> active and reuse WITHOUT calling Provision or Deprovision!
	cluster, err := env.prov.Provision(ctx, "seed-conn-ready")
	if err != nil {
		t.Fatal(err)
	}
	cipherPass, err := env.srv.pool.Encrypt(ctx, []byte(cluster.Password))
	if err != nil {
		t.Fatal(err)
	}
	connReadyPrincipal := MCPOIDCPrincipal{Issuer: "https://idp.example.test", Subject: "pending-conn-ready-user"}
	connReadySubKey := base64.RawURLEncoding.EncodeToString([]byte(connReadyPrincipal.Issuer)) + "." +
		base64.RawURLEncoding.EncodeToString([]byte(connReadyPrincipal.Subject))
	connReadyTenantID := token.NewID()
	staleAt := time.Now().UTC().Add(-2 * time.Hour)
	if err := env.meta.InsertTenant(ctx, &meta.Tenant{
		ID:               connReadyTenantID,
		Status:           meta.TenantPending,
		DBHost:           cluster.Host,
		DBPort:           cluster.Port,
		DBUser:           cluster.Username,
		DBPasswordCipher: cipherPass,
		DBName:           cluster.DBName,
		DBTLS:            false,
		Provider:         tenant.ProviderLocal,
		ClusterID:        cluster.ClusterID,
		SchemaVersion:    1,
		CreatedAt:        staleAt,
		UpdatedAt:        staleAt,
	}); err != nil {
		t.Fatal(err)
	}
	if err := env.meta.InsertExternalBinding(ctx, &meta.ExternalBinding{
		Provider:   mcpOIDCExternalProvider,
		SubjectKey: connReadySubKey,
		TenantID:   connReadyTenantID,
		CreatedAt:  staleAt,
		UpdatedAt:  staleAt,
	}); err != nil {
		t.Fatal(err)
	}

	seqBeforeA := env.prov.seq.Load()
	deprovBeforeA := env.prov.deprovisionCalls.Load()
	tokConnReady := completeOIDCManagedAuthorizeForTest(t, env, clientID, cb, challenge, connReadyPrincipal)
	if env.prov.seq.Load() != seqBeforeA || env.prov.deprovisionCalls.Load() != deprovBeforeA {
		t.Fatalf("connection-ready pending tenant should be promoted in-place: prov %d->%d deprov %d->%d",
			seqBeforeA, env.prov.seq.Load(), deprovBeforeA, env.prov.deprovisionCalls.Load())
	}
	claimsA, err := token.ParseAndVerifyToken(env.tokenSecret, tokConnReady)
	if err != nil || claimsA.TenantID != connReadyTenantID {
		t.Fatalf("promoted OAuth token tenant = %+v (err=%v), want %s", claimsA, err, connReadyTenantID)
	}

	// 2. Stale TenantPending WITH ClusterID != "" (no DB connection) where Deprovision FAILS:
	// Must return 503, KEEP external_binding pointing to pendingTenantID, and NOT provision a new cluster!
	staleFailPrincipal := MCPOIDCPrincipal{Issuer: "https://idp.example.test", Subject: "stale-pending-cleanup-fail"}
	staleFailSubKey := base64.RawURLEncoding.EncodeToString([]byte(staleFailPrincipal.Issuer)) + "." +
		base64.RawURLEncoding.EncodeToString([]byte(staleFailPrincipal.Subject))
	stalePendingID := token.NewID()
	if err := env.meta.InsertTenant(ctx, &meta.Tenant{
		ID:               stalePendingID,
		Status:           meta.TenantPending,
		DBPasswordCipher: []byte{},
		Provider:         tenant.ProviderLocal,
		ClusterID:        "uncleaned-local-cluster-99",
		SchemaVersion:    1,
		CreatedAt:        staleAt,
		UpdatedAt:        staleAt,
	}); err != nil {
		t.Fatal(err)
	}
	if err := env.meta.InsertExternalBinding(ctx, &meta.ExternalBinding{
		Provider:   mcpOIDCExternalProvider,
		SubjectKey: staleFailSubKey,
		TenantID:   stalePendingID,
		CreatedAt:  staleAt,
		UpdatedAt:  staleAt,
	}); err != nil {
		t.Fatal(err)
	}
	// Make updated_at explicitly stale in case DEFAULT CURRENT_TIMESTAMP ON UPDATE touched it.
	if _, err := env.meta.DB().Exec(`UPDATE tenants SET created_at = ?, updated_at = ? WHERE id = ?`, staleAt, staleAt, stalePendingID); err != nil {
		t.Fatal(err)
	}

	env.prov.failDeprovision.Store(true)
	seqBeforeB := env.prov.seq.Load()
	stFail, _, failBody := attemptOIDCManagedAuthorizePostForTest(t, env, clientID, cb, challenge, staleFailPrincipal)
	if stFail != http.StatusServiceUnavailable {
		t.Fatalf("stale pending with failing deprovision status = %d, want 503 (%s)", stFail, failBody)
	}
	if env.prov.seq.Load() != seqBeforeB {
		t.Fatalf("must NOT provision a replacement cluster when deprovision fails: seq %d -> %d", seqBeforeB, env.prov.seq.Load())
	}
	keptBinding, err := env.meta.GetExternalBinding(ctx, mcpOIDCExternalProvider, staleFailSubKey)
	if err != nil || keptBinding.TenantID != stalePendingID {
		t.Fatalf("external_binding must be preserved when cleanup fails: got %+v err=%v, want %s", keptBinding, err, stalePendingID)
	}

	// 3. Once Deprovision succeeds on retry, synchronous cleanup clears ClusterID, marks old tenant failed,
	// and provisions + binds a single clean replacement tenant!
	env.prov.failDeprovision.Store(false)
	deprovBeforeC := env.prov.deprovisionCalls.Load()
	tokAfterClean := completeOIDCManagedAuthorizeForTest(t, env, clientID, cb, challenge, staleFailPrincipal)
	if env.prov.deprovisionCalls.Load() != deprovBeforeC+1 {
		t.Fatalf("expected 1 synchronous Deprovision call on retry, got %d -> %d", deprovBeforeC, env.prov.deprovisionCalls.Load())
	}
	oldTenant, err := env.meta.GetTenant(ctx, stalePendingID)
	if err != nil || oldTenant.Status != meta.TenantFailed || strings.TrimSpace(oldTenant.ClusterID) != "" {
		t.Fatalf("old stale tenant after verified cleanup = %+v (err=%v), want status=failed and empty ClusterID", oldTenant, err)
	}
	claimsC, err := token.ParseAndVerifyToken(env.tokenSecret, tokAfterClean)
	if err != nil || claimsC.TenantID == "" || claimsC.TenantID == stalePendingID {
		t.Fatalf("expected new active tenant after verified cleanup, got %+v (err=%v)", claimsC, err)
	}

	// 4. Stale TiDB Cloud Native TenantPending with ClusterID != "" when credentials are unavailable:
	// Must fail closed (503) and preserve external_binding rather than skipping cleanup and double-provisioning.
	nativePrincipal := MCPOIDCPrincipal{Issuer: "https://idp.example.test", Subject: "stale-native-missing-cred"}
	nativeSubKey := base64.RawURLEncoding.EncodeToString([]byte(nativePrincipal.Issuer)) + "." +
		base64.RawURLEncoding.EncodeToString([]byte(nativePrincipal.Subject))
	nativePendingID := token.NewID()
	if err := env.meta.InsertTenant(ctx, &meta.Tenant{
		ID:               nativePendingID,
		Status:           meta.TenantPending,
		DBPasswordCipher: []byte{},
		Provider:         tenant.ProviderTiDBCloudNative,
		ClusterID:        "tidbcloud-uncleaned-cluster",
		SchemaVersion:    1,
		CreatedAt:        staleAt,
		UpdatedAt:        staleAt,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := env.meta.DB().Exec(`UPDATE tenants SET created_at = ?, updated_at = ? WHERE id = ?`, staleAt, staleAt, nativePendingID); err != nil {
		t.Fatal(err)
	}
	if err := env.meta.InsertExternalBinding(ctx, &meta.ExternalBinding{
		Provider:   mcpOIDCExternalProvider,
		SubjectKey: nativeSubKey,
		TenantID:   nativePendingID,
		CreatedAt:  staleAt,
		UpdatedAt:  staleAt,
	}); err != nil {
		t.Fatal(err)
	}
	seqBeforeD := env.prov.seq.Load()
	stNative, _, nativeBody := attemptOIDCManagedAuthorizePostForTest(t, env, clientID, cb, challenge, nativePrincipal)
	if stNative != http.StatusServiceUnavailable {
		t.Fatalf("stale native pending without credentials status = %d, want 503 (%s)", stNative, nativeBody)
	}
	if env.prov.seq.Load() != seqBeforeD {
		t.Fatalf("must NOT provision replacement when native cleanup lacks credentials: seq %d -> %d", seqBeforeD, env.prov.seq.Load())
	}
	nativeBinding, err := env.meta.GetExternalBinding(ctx, mcpOIDCExternalProvider, nativeSubKey)
	if err != nil || nativeBinding.TenantID != nativePendingID {
		t.Fatalf("native external_binding must remain preserved: got %+v err=%v", nativeBinding, err)
	}
}

func TestMCPOAuthRFC8707FailClosedMultiValueAndWhitespaceResource(t *testing.T) {
	env := newMCPOAuthTestEnv(t, nil)
	_, ownerKey := provisionOwnerTenantForMCPTest(t, env)

	cb := "https://claude.ai/api/mcp/auth_callback"
	clientID, _ := registerTestOAuthClient(t, env.ts.URL, "RFC8707-Strict", cb, "none")
	verifier := "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"
	challenge := pkceS256Challenge(verifier)
	noRedir := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

	// 1. Duplicate resource parameters on /oauth/authorize -> redirect with error=invalid_target.
	dupAuthURL := env.ts.URL + "/oauth/authorize?client_id=" + url.QueryEscape(clientID) +
		"&redirect_uri=" + url.QueryEscape(cb) +
		"&response_type=code&code_challenge_method=S256&code_challenge=" + challenge +
		"&resource=" + url.QueryEscape(env.ts.URL+"/mcp") +
		"&resource=" + url.QueryEscape("https://evil.example/mcp")
	dupAuthResp, err := noRedir.Get(dupAuthURL)
	if err != nil {
		t.Fatal(err)
	}
	_ = dupAuthResp.Body.Close()
	dupLoc, _ := dupAuthResp.Location()
	if dupAuthResp.StatusCode != http.StatusFound || dupLoc == nil || dupLoc.Query().Get("error") != "invalid_target" {
		t.Fatalf("duplicate resource on /oauth/authorize: status=%d loc=%v, want 302 error=invalid_target", dupAuthResp.StatusCode, dupLoc)
	}

	// 2. Whitespace-padded resource parameter on /oauth/authorize -> redirect with error=invalid_target.
	padAuthURL := env.ts.URL + "/oauth/authorize?client_id=" + url.QueryEscape(clientID) +
		"&redirect_uri=" + url.QueryEscape(cb) +
		"&response_type=code&code_challenge_method=S256&code_challenge=" + challenge +
		"&resource=" + url.QueryEscape(" "+env.ts.URL+"/mcp ")
	padAuthResp, err := noRedir.Get(padAuthURL)
	if err != nil {
		t.Fatal(err)
	}
	_ = padAuthResp.Body.Close()
	padLoc, _ := padAuthResp.Location()
	if padAuthResp.StatusCode != http.StatusFound || padLoc == nil || padLoc.Query().Get("error") != "invalid_target" {
		t.Fatalf("whitespace resource on /oauth/authorize: status=%d loc=%v, want 302 error=invalid_target", padAuthResp.StatusCode, padLoc)
	}

	// 3. Duplicate or whitespace-padded resource on /oauth/token -> 400 invalid_target without burning code!
	st, code := authorizeTestOAuthWithAPIKey(t, env.ts.URL, clientID, cb, "files", env.ts.URL+"/mcp", challenge, ownerKey, "/", "rw")
	if st != http.StatusSeeOther {
		t.Fatalf("authorize status = %d", st)
	}
	dupTokResp, err := http.PostForm(env.ts.URL+"/oauth/token", url.Values{
		"grant_type":    {"authorization_code"},
		"client_id":     {clientID},
		"code":          {code},
		"redirect_uri":  {cb},
		"code_verifier": {verifier},
		"resource":      {env.ts.URL + "/mcp", "https://evil.example/mcp"},
	})
	if err != nil {
		t.Fatal(err)
	}
	dupTokRaw, _ := io.ReadAll(dupTokResp.Body)
	_ = dupTokResp.Body.Close()
	if dupTokResp.StatusCode != http.StatusBadRequest || !strings.Contains(string(dupTokRaw), "invalid_target") {
		t.Fatalf("duplicate resource on /oauth/token = %d (%s), want 400 invalid_target", dupTokResp.StatusCode, dupTokRaw)
	}

	padTokResp, err := http.PostForm(env.ts.URL+"/oauth/token", url.Values{
		"grant_type":    {"authorization_code"},
		"client_id":     {clientID},
		"code":          {code},
		"redirect_uri":  {cb},
		"code_verifier": {verifier},
		"resource":      {" " + env.ts.URL + "/mcp"},
	})
	if err != nil {
		t.Fatal(err)
	}
	padTokRaw, _ := io.ReadAll(padTokResp.Body)
	_ = padTokResp.Body.Close()
	if padTokResp.StatusCode != http.StatusBadRequest || !strings.Contains(string(padTokRaw), "invalid_target") {
		t.Fatalf("padded resource on /oauth/token = %d (%s), want 400 invalid_target", padTokResp.StatusCode, padTokRaw)
	}

	// Valid exchange succeeds.
	okTokResp, err := http.PostForm(env.ts.URL+"/oauth/token", url.Values{
		"grant_type":    {"authorization_code"},
		"client_id":     {clientID},
		"code":          {code},
		"redirect_uri":  {cb},
		"code_verifier": {verifier},
		"resource":      {env.ts.URL + "/mcp"},
	})
	if err != nil {
		t.Fatal(err)
	}
	var issued struct {
		AccessToken string `json:"access_token"`
	}
	_ = json.NewDecoder(okTokResp.Body).Decode(&issued)
	_ = okTokResp.Body.Close()
	if okTokResp.StatusCode != http.StatusOK || issued.AccessToken == "" {
		t.Fatalf("clean exchange status = %d", okTokResp.StatusCode)
	}

	// 4. Fail-closed audience check: if an mcp_oauth API key has NULL or resource-less issued_by_metadata_json,
	// POST /mcp MUST reject it with 401 rather than failing open!
	jwtHash := token.HashToken(issued.AccessToken)
	for _, badMeta := range []any{nil, []byte(`{"root_prefix":"/"}`)} {
		if _, err := env.meta.DB().Exec(`UPDATE tenant_api_keys SET issued_by_metadata_json = ? WHERE jwt_hash = ?`, badMeta, jwtHash); err != nil {
			t.Fatal(err)
		}
		// Evict cache via a dummy non-existent revoke or direct meta reopen? ResolveByAPIKeyHash caches by tenant;
		// trigger cache eviction via RevokeAPIKeysByIssuer on a dummy provider.
		_ = env.meta.RevokeAPIKeysByIssuer(context.Background(), "non-existent", "dummy", "dummy", "")
		claims, _ := token.ParseAndVerifyToken(env.tokenSecret, issued.AccessToken)
		// Force tenant cache eviction by updating branch or calling a no-op revoke on a dummy key?
		// Insert + revoke a temporary scoped key on the tenant to evict s.apiKeys cache cleanly!
		tmpReq, _ := http.NewRequest(http.MethodPost, env.ts.URL+"/v1/tokens", bytes.NewReader([]byte(`{"subject":"evict","ttl_seconds":60,"scopes":[{"prefix":"/","ops":["read"]}]}`)))
		tmpReq.Header.Set("Authorization", "Bearer "+ownerKey)
		tmpReq.Header.Set("Content-Type", "application/json")
		tmpResp, _ := http.DefaultClient.Do(tmpReq)
		var tmpOut scopedTokenResponse
		_ = json.NewDecoder(tmpResp.Body).Decode(&tmpOut)
		_ = tmpResp.Body.Close()
		_ = env.meta.RevokeAPIKey(context.Background(), claims.TenantID, tmpOut.TokenID)

		stBad, _, _ := callHostedMCP(t, env.ts.URL+"/mcp", issued.AccessToken, `{"jsonrpc":"2.0","id":1,"method":"ping"}`, nil)
		if stBad != http.StatusUnauthorized {
			t.Fatalf("mcp_oauth token with metadata=%v status = %d, want 401 (fail-closed)", badMeta, stBad)
		}
	}
}
