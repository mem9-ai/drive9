package server

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/meta"
	"github.com/mem9-ai/drive9/pkg/tenant/token"
)

func registerTestOAuthClient(t *testing.T, baseURL, name, redirectURI, authMethod string) (clientID, clientSecret string) {
	t.Helper()
	payload, _ := json.Marshal(map[string]any{
		"client_name":                name,
		"redirect_uris":              []string{redirectURI},
		"token_endpoint_auth_method": authMethod,
	})
	resp, err := http.Post(baseURL+"/oauth/register", "application/json", bytes.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("register %s status = %d: %s", name, resp.StatusCode, raw)
	}
	var out struct {
		ClientID     string `json:"client_id"`
		ClientSecret string `json:"client_secret"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatal(err)
	}
	return out.ClientID, out.ClientSecret
}

func authorizeTestOAuthWithAPIKey(
	t *testing.T,
	baseURL, clientID, redirectURI, scope, resource, challenge, apiKey, fsPrefix, accessMode string,
) (int, string) {
	t.Helper()
	noRedir := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	authURL := baseURL + "/oauth/authorize?client_id=" + url.QueryEscape(clientID) +
		"&redirect_uri=" + url.QueryEscape(redirectURI) +
		"&response_type=code&scope=" + url.QueryEscape(scope) +
		"&state=st-sec&code_challenge_method=S256&code_challenge=" + challenge
	if resource != "" {
		authURL += "&resource=" + url.QueryEscape(resource)
	}
	getResp, err := noRedir.Get(authURL)
	if err != nil {
		t.Fatal(err)
	}
	htmlBytes, _ := io.ReadAll(getResp.Body)
	_ = getResp.Body.Close()
	if getResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /oauth/authorize status = %d: %s", getResp.StatusCode, htmlBytes)
	}
	m := csrfInputRe.FindSubmatch(htmlBytes)
	if len(m) != 2 {
		t.Fatalf("missing csrf input: %s", htmlBytes)
	}
	var consentCookie *http.Cookie
	for _, c := range getResp.Cookies() {
		if c.Name == mcpOAuthConsentCookie {
			consentCookie = c
		}
	}
	if consentCookie == nil {
		t.Fatal("missing consent cookie")
	}
	form := url.Values{
		"csrf":        {string(m[1])},
		"auth_source": {"api_key"},
		"api_key":     {apiKey},
		"fs_prefix":   {fsPrefix},
		"access_mode": {accessMode},
	}
	postReq, _ := http.NewRequest(http.MethodPost, baseURL+"/oauth/authorize", strings.NewReader(form.Encode()))
	postReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	postReq.AddCookie(consentCookie)
	postResp, err := noRedir.Do(postReq)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.ReadAll(postResp.Body)
	_ = postResp.Body.Close()
	if postResp.StatusCode != http.StatusSeeOther {
		return postResp.StatusCode, ""
	}
	loc, err := postResp.Location()
	if err != nil {
		t.Fatal(err)
	}
	return postResp.StatusCode, loc.Query().Get("code")
}

func countCleanupOutboxRows(t *testing.T, env *mcpOAuthTestEnv, tenantID string) int {
	t.Helper()
	var cnt int
	err := env.meta.DB().QueryRow(
		`SELECT COUNT(*) FROM tenant_notify_outbox WHERE tenant_id = ? AND (work_mask & ?) <> 0`,
		tenantID, meta.TenantNotifyWorkAPIKeyCacheCleanup,
	).Scan(&cnt)
	if err != nil {
		t.Fatalf("query tenant_notify_outbox: %v", err)
	}
	return cnt
}

func TestMCPOAuthDelegatedKeyBoundariesExpirationAndRevocationCascade(t *testing.T) {
	env := newMCPOAuthTestEnv(t, nil)
	_, ownerKey := provisionOwnerTenantForMCPTest(t, env)

	cb := "https://claude.ai/api/mcp/auth_callback"
	clientID, _ := registerTestOAuthClient(t, env.ts.URL, "Claude", cb, "none")
	verifier := "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"
	challenge := pkceS256Challenge(verifier)

	// 1. OAuth access_token cannot be re-submitted to /oauth/authorize to mint an independent grant family.
	st, codeOwner := authorizeTestOAuthWithAPIKey(t, env.ts.URL, clientID, cb, "files", env.ts.URL+"/mcp", challenge, ownerKey, "/", "rw")
	if st != http.StatusSeeOther {
		t.Fatalf("owner authorize status = %d", st)
	}
	tokResp, err := http.PostForm(env.ts.URL+"/oauth/token", url.Values{
		"grant_type":    {"authorization_code"},
		"client_id":     {clientID},
		"code":          {codeOwner},
		"redirect_uri":  {cb},
		"code_verifier": {verifier},
	})
	if err != nil {
		t.Fatal(err)
	}
	var ownerOAuthTok struct {
		AccessToken string `json:"access_token"`
	}
	_ = json.NewDecoder(tokResp.Body).Decode(&ownerOAuthTok)
	_ = tokResp.Body.Close()
	if tokResp.StatusCode != http.StatusOK || ownerOAuthTok.AccessToken == "" {
		t.Fatalf("token exchange failed: %d", tokResp.StatusCode)
	}
	if stReauth, _ := authorizeTestOAuthWithAPIKey(t, env.ts.URL, clientID, cb, "files", env.ts.URL+"/mcp", challenge, ownerOAuthTok.AccessToken, "/", "rw"); stReauth != http.StatusUnauthorized {
		t.Fatalf("OAuth access_token re-authorization status = %d, want 401", stReauth)
	}

	// 2. Same-prefix read-only fs_scoped key (/docs ro): rejected (403) when requesting /docs rw, allowed (303) when requesting /docs ro.
	roBody := `{"subject":"docs-ro-same-prefix","ttl_seconds":3600,"scopes":[{"prefix":"/docs","ops":["read","list","search"]}]}`
	roReq, _ := http.NewRequest(http.MethodPost, env.ts.URL+"/v1/tokens", strings.NewReader(roBody))
	roReq.Header.Set("Authorization", "Bearer "+ownerKey)
	roReq.Header.Set("Content-Type", "application/json")
	roResp, err := http.DefaultClient.Do(roReq)
	if err != nil {
		t.Fatal(err)
	}
	var roScoped scopedTokenResponse
	_ = json.NewDecoder(roResp.Body).Decode(&roScoped)
	_ = roResp.Body.Close()

	if stRW, _ := authorizeTestOAuthWithAPIKey(t, env.ts.URL, clientID, cb, "files", env.ts.URL+"/mcp", challenge, roScoped.Token, "/docs", "rw"); stRW != http.StatusForbidden {
		t.Fatalf("same-prefix ro->rw escalation status = %d, want 403", stRW)
	}
	stRO, codeRO := authorizeTestOAuthWithAPIKey(t, env.ts.URL, clientID, cb, "files:read", env.ts.URL+"/mcp", challenge, roScoped.Token, "/docs", "ro")
	if stRO != http.StatusSeeOther || codeRO == "" {
		t.Fatalf("same-prefix ro->ro delegation status = %d, want 303", stRO)
	}

	// 3. Source fs_scoped key revocation cascades immediately to active OAuth access_token, refresh_token, AND unconsumed code!
	roExResp, err := http.PostForm(env.ts.URL+"/oauth/token", url.Values{
		"grant_type":    {"authorization_code"},
		"client_id":     {clientID},
		"code":          {codeRO},
		"redirect_uri":  {cb},
		"code_verifier": {verifier},
	})
	if err != nil {
		t.Fatal(err)
	}
	var roGrantTok struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
	}
	_ = json.NewDecoder(roExResp.Body).Decode(&roGrantTok)
	_ = roExResp.Body.Close()
	if roExResp.StatusCode != http.StatusOK {
		t.Fatalf("exchange roScoped code status = %d", roExResp.StatusCode)
	}
	// Also mint a second unconsumed authorization code from roScoped before revoking roScoped.
	_, unconsumedCode := authorizeTestOAuthWithAPIKey(t, env.ts.URL, clientID, cb, "files:read", env.ts.URL+"/mcp", challenge, roScoped.Token, "/docs", "ro")

	// Derived OAuth access_token works before parent revocation.
	if stMCP, _, _ := callHostedMCP(t, env.ts.URL+"/mcp", roGrantTok.AccessToken, `{"jsonrpc":"2.0","id":1,"method":"ping"}`, nil); stMCP != http.StatusOK {
		t.Fatalf("derived OAuth access_token before parent revoke status = %d, want 200", stMCP)
	}

	// Owner revokes parent fs_scoped token via DELETE /v1/tokens/{id}.
	delReq, _ := http.NewRequest(http.MethodDelete, env.ts.URL+"/v1/tokens/"+roScoped.TokenID, nil)
	delReq.Header.Set("Authorization", "Bearer "+ownerKey)
	delResp, err := http.DefaultClient.Do(delReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = delResp.Body.Close()
	if delResp.StatusCode != http.StatusOK {
		t.Fatalf("DELETE /v1/tokens/%s status = %d, want 200", roScoped.TokenID, delResp.StatusCode)
	}

	// Derived OAuth access_token, refresh_token, and unconsumed code must ALL fail immediately!
	if stMCP, _, _ := callHostedMCP(t, env.ts.URL+"/mcp", roGrantTok.AccessToken, `{"jsonrpc":"2.0","id":2,"method":"ping"}`, nil); stMCP != http.StatusUnauthorized {
		t.Fatalf("derived OAuth access_token AFTER parent revoke status = %d, want 401", stMCP)
	}
	refAfterRevoke, err := http.PostForm(env.ts.URL+"/oauth/token", url.Values{
		"grant_type":    {"refresh_token"},
		"client_id":     {clientID},
		"refresh_token": {roGrantTok.RefreshToken},
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = refAfterRevoke.Body.Close()
	if refAfterRevoke.StatusCode != http.StatusBadRequest {
		t.Fatalf("derived OAuth refresh_token AFTER parent revoke status = %d, want 400", refAfterRevoke.StatusCode)
	}
	exAfterRevoke, err := http.PostForm(env.ts.URL+"/oauth/token", url.Values{
		"grant_type":    {"authorization_code"},
		"client_id":     {clientID},
		"code":          {unconsumedCode},
		"redirect_uri":  {cb},
		"code_verifier": {verifier},
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = exAfterRevoke.Body.Close()
	if exAfterRevoke.StatusCode != http.StatusBadRequest {
		t.Fatalf("unconsumed code AFTER parent revoke status = %d, want 400", exAfterRevoke.StatusCode)
	}

	// 4. Short-lived fs_scoped key expiration (ttl_seconds=3) caps BOTH derived access_token and refresh_token lifetime.
	shortReq, _ := http.NewRequest(http.MethodPost, env.ts.URL+"/v1/tokens", strings.NewReader(`{"subject":"short-ttl","ttl_seconds":3,"scopes":[{"prefix":"/docs","ops":["read","list","search"]}]}`))
	shortReq.Header.Set("Authorization", "Bearer "+ownerKey)
	shortReq.Header.Set("Content-Type", "application/json")
	shortResp, err := http.DefaultClient.Do(shortReq)
	if err != nil {
		t.Fatal(err)
	}
	var shortScoped scopedTokenResponse
	_ = json.NewDecoder(shortResp.Body).Decode(&shortScoped)
	_ = shortResp.Body.Close()

	stShort, codeShort := authorizeTestOAuthWithAPIKey(t, env.ts.URL, clientID, cb, "files:read", env.ts.URL+"/mcp", challenge, shortScoped.Token, "/docs", "ro")
	if stShort != http.StatusSeeOther {
		t.Fatalf("short-lived scoped authorize status = %d", stShort)
	}
	shortTokResp, err := http.PostForm(env.ts.URL+"/oauth/token", url.Values{
		"grant_type":    {"authorization_code"},
		"client_id":     {clientID},
		"code":          {codeShort},
		"redirect_uri":  {cb},
		"code_verifier": {verifier},
	})
	if err != nil {
		t.Fatal(err)
	}
	var shortOAuth struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
		ExpiresIn    int64  `json:"expires_in"`
	}
	_ = json.NewDecoder(shortTokResp.Body).Decode(&shortOAuth)
	_ = shortTokResp.Body.Close()
	if shortTokResp.StatusCode != http.StatusOK || shortOAuth.ExpiresIn > 3 {
		t.Fatalf("expected expires_in <= 3, got status=%d expires_in=%d", shortTokResp.StatusCode, shortOAuth.ExpiresIn)
	}

	// Wait until parent ExpiresAt passes.
	waitDur := time.Until(shortScoped.ExpiresAt.Add(1100 * time.Millisecond))
	if waitDur > 0 {
		time.Sleep(waitDur)
	}
	if stExpMCP, _, _ := callHostedMCP(t, env.ts.URL+"/mcp", shortOAuth.AccessToken, `{"jsonrpc":"2.0","id":3,"method":"ping"}`, nil); stExpMCP != http.StatusUnauthorized {
		t.Fatalf("derived OAuth access_token after source key expiry status = %d, want 401", stExpMCP)
	}
	refAfterExp, err := http.PostForm(env.ts.URL+"/oauth/token", url.Values{
		"grant_type":    {"refresh_token"},
		"client_id":     {clientID},
		"refresh_token": {shortOAuth.RefreshToken},
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = refAfterExp.Body.Close()
	if refAfterExp.StatusCode != http.StatusBadRequest {
		t.Fatalf("derived OAuth refresh_token after source key expiry status = %d, want 400", refAfterExp.StatusCode)
	}
}

func TestMCPOAuthCrossClientAndUnauthenticatedReplayProtection(t *testing.T) {
	env := newMCPOAuthTestEnv(t, nil)
	tenantID, ownerKey := provisionOwnerTenantForMCPTest(t, env)

	cbA := "https://claude.ai/api/mcp/auth_callback"
	clientA, _ := registerTestOAuthClient(t, env.ts.URL, "Client A", cbA, "none")
	cbB := "https://chatgpt.com/connector_platform_oauth_redirect"
	clientB, secretB := registerTestOAuthClient(t, env.ts.URL, "Client B", cbB, "client_secret_post")

	verifierA := "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"
	challengeA := pkceS256Challenge(verifierA)

	st, codeA := authorizeTestOAuthWithAPIKey(t, env.ts.URL, clientA, cbA, "files", env.ts.URL+"/mcp", challengeA, ownerKey, "/", "rw")
	if st != http.StatusSeeOther {
		t.Fatalf("authorize codeA status = %d", st)
	}
	exResp, err := http.PostForm(env.ts.URL+"/oauth/token", url.Values{
		"grant_type":    {"authorization_code"},
		"client_id":     {clientA},
		"code":          {codeA},
		"redirect_uri":  {cbA},
		"code_verifier": {verifierA},
	})
	if err != nil {
		t.Fatal(err)
	}
	var tokA1 struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
	}
	_ = json.NewDecoder(exResp.Body).Decode(&tokA1)
	_ = exResp.Body.Close()

	// Rotate Client A's refresh token once so refreshA1 becomes a spent refresh token.
	outboxBeforeRotate := countCleanupOutboxRows(t, env, tenantID)
	rotResp, err := http.PostForm(env.ts.URL+"/oauth/token", url.Values{
		"grant_type":    {"refresh_token"},
		"client_id":     {clientA},
		"refresh_token": {tokA1.RefreshToken},
	})
	if err != nil {
		t.Fatal(err)
	}
	var tokA2 struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
	}
	_ = json.NewDecoder(rotResp.Body).Decode(&tokA2)
	_ = rotResp.Body.Close()
	if countCleanupOutboxRows(t, env, tenantID) <= outboxBeforeRotate {
		t.Fatal("expected refresh rotation to emit TenantNotifyWorkAPIKeyCacheCleanup outbox row")
	}

	// 1. Client B presenting Client A's consumed codeA MUST fail 400 WITHOUT revoking Client A's active grant!
	bCodeAttempt, err := http.PostForm(env.ts.URL+"/oauth/token", url.Values{
		"grant_type":    {"authorization_code"},
		"client_id":     {clientB},
		"client_secret": {secretB},
		"code":          {codeA},
		"redirect_uri":  {cbA},
		"code_verifier": {verifierA},
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = bCodeAttempt.Body.Close()
	if bCodeAttempt.StatusCode != http.StatusBadRequest {
		t.Fatalf("Client B code replay status = %d, want 400", bCodeAttempt.StatusCode)
	}

	// 2. Unauthenticated caller spoofing public clientA with codeA and wrong PKCE verifier MUST NOT revoke Client A!
	spoofCodeAttempt, err := http.PostForm(env.ts.URL+"/oauth/token", url.Values{
		"grant_type":    {"authorization_code"},
		"client_id":     {clientA},
		"code":          {codeA},
		"redirect_uri":  {cbA},
		"code_verifier": {"wrong_verifier_value_01234567890123456789012345"},
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = spoofCodeAttempt.Body.Close()
	if spoofCodeAttempt.StatusCode != http.StatusBadRequest {
		t.Fatalf("spoofed wrong-PKCE code replay status = %d, want 400", spoofCodeAttempt.StatusCode)
	}

	// 3. Client B presenting Client A's spent refreshA1 MUST fail 400 WITHOUT revoking Client A!
	bSpentRefAttempt, err := http.PostForm(env.ts.URL+"/oauth/token", url.Values{
		"grant_type":    {"refresh_token"},
		"client_id":     {clientB},
		"client_secret": {secretB},
		"refresh_token": {tokA1.RefreshToken},
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = bSpentRefAttempt.Body.Close()
	if bSpentRefAttempt.StatusCode != http.StatusBadRequest {
		t.Fatalf("Client B spent-refresh replay status = %d, want 400", bSpentRefAttempt.StatusCode)
	}

	// Verify Client A's active accessA2 AND refreshA2 STILL WORK!
	if stMCP, _, _ := callHostedMCP(t, env.ts.URL+"/mcp", tokA2.AccessToken, `{"jsonrpc":"2.0","id":1,"method":"ping"}`, nil); stMCP != http.StatusOK {
		t.Fatalf("Client A access_token after cross-client attempts status = %d, want 200", stMCP)
	}
	rotResp2, err := http.PostForm(env.ts.URL+"/oauth/token", url.Values{
		"grant_type":    {"refresh_token"},
		"client_id":     {clientA},
		"refresh_token": {tokA2.RefreshToken},
	})
	if err != nil {
		t.Fatal(err)
	}
	var tokA3 struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
	}
	_ = json.NewDecoder(rotResp2.Body).Decode(&tokA3)
	_ = rotResp2.Body.Close()
	if rotResp2.StatusCode != http.StatusOK || tokA3.AccessToken == "" {
		t.Fatalf("Client A refreshA2 rotation status = %d, want 200", rotResp2.StatusCode)
	}

	// 4. Legitimate Client A code replay (matching client_id, redirect_uri, AND code_verifier) DOES revoke family + emit outbox cleanup!
	outboxBeforeReplay := countCleanupOutboxRows(t, env, tenantID)
	aReplayResp, err := http.PostForm(env.ts.URL+"/oauth/token", url.Values{
		"grant_type":    {"authorization_code"},
		"client_id":     {clientA},
		"code":          {codeA},
		"redirect_uri":  {cbA},
		"code_verifier": {verifierA},
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = aReplayResp.Body.Close()
	if aReplayResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("Client A code replay status = %d, want 400", aReplayResp.StatusCode)
	}
	if countCleanupOutboxRows(t, env, tenantID) <= outboxBeforeReplay {
		t.Fatal("expected code replay revocation to emit TenantNotifyWorkAPIKeyCacheCleanup outbox row")
	}
	if stMCP, _, _ := callHostedMCP(t, env.ts.URL+"/mcp", tokA3.AccessToken, `{"jsonrpc":"2.0","id":2,"method":"ping"}`, nil); stMCP != http.StatusUnauthorized {
		t.Fatalf("Client A accessA3 after legitimate code replay status = %d, want 401", stMCP)
	}
}

func TestMCPOAuthResourceIndicatorsOriginAndOutboxNotifications(t *testing.T) {
	env := newMCPOAuthTestEnv(t, nil)
	tenantID, ownerKey := provisionOwnerTenantForMCPTest(t, env)

	// 1. RFC 9728 §3.3: unauthenticated /v1/mcp advertises /.well-known/oauth-protected-resource/v1/mcp.
	st401, hdr401, _ := callHostedMCP(t, env.ts.URL+"/v1/mcp", "", `{"jsonrpc":"2.0","id":1,"method":"ping"}`, nil)
	if st401 != http.StatusUnauthorized {
		t.Fatalf("unauthed /v1/mcp status = %d, want 401", st401)
	}
	wantMeta := fmt.Sprintf(`Bearer resource_metadata=%q`, env.ts.URL+"/.well-known/oauth-protected-resource/v1/mcp")
	if got := hdr401.Get("WWW-Authenticate"); got != wantMeta {
		t.Fatalf("WWW-Authenticate on /v1/mcp = %q, want %q", got, wantMeta)
	}

	// 2. Strict RFC 6454 Origin check: trailing slash "https://claude.ai/" is rejected with 403.
	stOriginSlash, _, _ := callHostedMCP(t, env.ts.URL+"/mcp", ownerKey, `{"jsonrpc":"2.0","id":1,"method":"ping"}`, map[string]string{
		"Origin": "https://claude.ai/",
	})
	if stOriginSlash != http.StatusForbidden {
		t.Fatalf("trailing-slash Origin status = %d, want 403", stOriginSlash)
	}
	stOriginExact, _, _ := callHostedMCP(t, env.ts.URL+"/mcp", ownerKey, `{"jsonrpc":"2.0","id":1,"method":"ping"}`, map[string]string{
		"Origin": "https://claude.ai",
	})
	if stOriginExact != http.StatusOK {
		t.Fatalf("exact allowed Origin status = %d, want 200", stOriginExact)
	}

	// 3. RFC 8707 resource binding across /mcp vs /v1/mcp and refresh_token.
	cb := "https://claude.ai/api/mcp/auth_callback"
	clientID, _ := registerTestOAuthClient(t, env.ts.URL, "ResClient", cb, "none")
	verifier := "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"
	challenge := pkceS256Challenge(verifier)

	stAuth, codeMCP := authorizeTestOAuthWithAPIKey(t, env.ts.URL, clientID, cb, "files", env.ts.URL+"/mcp", challenge, ownerKey, "/", "rw")
	if stAuth != http.StatusSeeOther {
		t.Fatalf("authorize /mcp status = %d", stAuth)
	}
	exResp, err := http.PostForm(env.ts.URL+"/oauth/token", url.Values{
		"grant_type":    {"authorization_code"},
		"client_id":     {clientID},
		"code":          {codeMCP},
		"redirect_uri":  {cb},
		"code_verifier": {verifier},
		"resource":      {env.ts.URL + "/mcp"},
	})
	if err != nil {
		t.Fatal(err)
	}
	var mcpTok struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
	}
	_ = json.NewDecoder(exResp.Body).Decode(&mcpTok)
	_ = exResp.Body.Close()

	// Bound to /mcp: works on /mcp (200), rejected on /v1/mcp (401), refresh with resource=/v1/mcp rejected (400).
	if s1, _, _ := callHostedMCP(t, env.ts.URL+"/mcp", mcpTok.AccessToken, `{"jsonrpc":"2.0","id":1,"method":"ping"}`, nil); s1 != http.StatusOK {
		t.Fatalf("/mcp token on /mcp status = %d, want 200", s1)
	}
	if s2, _, _ := callHostedMCP(t, env.ts.URL+"/v1/mcp", mcpTok.AccessToken, `{"jsonrpc":"2.0","id":2,"method":"ping"}`, nil); s2 != http.StatusUnauthorized {
		t.Fatalf("/mcp token on /v1/mcp status = %d, want 401", s2)
	}
	badResRef, err := http.PostForm(env.ts.URL+"/oauth/token", url.Values{
		"grant_type":    {"refresh_token"},
		"client_id":     {clientID},
		"refresh_token": {mcpTok.RefreshToken},
		"resource":      {env.ts.URL + "/v1/mcp"},
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = badResRef.Body.Close()
	if badResRef.StatusCode != http.StatusBadRequest {
		t.Fatalf("refresh with mismatched resource status = %d, want 400", badResRef.StatusCode)
	}

	// 4. /oauth/revoke emits TenantNotifyWorkAPIKeyCacheCleanup outbox row.
	outboxBeforeRevoke := countCleanupOutboxRows(t, env, tenantID)
	revResp, err := http.PostForm(env.ts.URL+"/oauth/revoke", url.Values{
		"client_id": {clientID},
		"token":     {mcpTok.RefreshToken},
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = revResp.Body.Close()
	if revResp.StatusCode != http.StatusOK {
		t.Fatalf("revoke status = %d, want 200", revResp.StatusCode)
	}
	if countCleanupOutboxRows(t, env, tenantID) <= outboxBeforeRevoke {
		t.Fatal("expected /oauth/revoke to emit TenantNotifyWorkAPIKeyCacheCleanup outbox row")
	}
}

func TestMCPOAuthDCRHardeningStaticClientsAndFailClosedConfig(t *testing.T) {
	// 1. Fail-closed ValidateMCPOAuthConfig & buildMCPOAuthRuntime on invalid modes/origins/static clients.
	if err := ValidateMCPOAuthConfig(MCPOAuthConfig{Enabled: true, TenantMode: "byo-only", AllowInsecureHTTP: true}, "http://127.0.0.1:8080"); err == nil {
		t.Fatal("expected misspelled TenantMode error")
	}
	if err := ValidateMCPOAuthConfig(MCPOAuthConfig{Enabled: true, LoginMode: "oidc-only", AllowInsecureHTTP: true}, "http://127.0.0.1:8080"); err == nil {
		t.Fatal("expected misspelled LoginMode error")
	}
	badEnv := newMCPOAuthTestEnv(t, func(cfg *MCPOAuthConfig) {
		cfg.TenantMode = "byo-only"
	})
	badMetaResp, err := http.Get(badEnv.ts.URL + "/.well-known/oauth-authorization-server")
	if err != nil {
		t.Fatal(err)
	}
	_ = badMetaResp.Body.Close()
	if badMetaResp.StatusCode != http.StatusNotFound {
		t.Fatalf("misconfigured server OAuth metadata status = %d, want 404 (fail-closed)", badMetaResp.StatusCode)
	}

	// 2. Static confidential client (client_secret_basic default) + DCR disabled + caps/UTF-8 validation.
	noDCREnv := newMCPOAuthTestEnv(t, func(cfg *MCPOAuthConfig) {
		cfg.AllowDynamicClientRegistration = false
		cfg.StaticClients = []MCPOAuthStaticClient{
			{
				ClientID:     "static-basic-client",
				ClientSecret: "static-super-secret",
				ClientName:   "Static Connector",
				RedirectURIs: []string{"https://chatgpt.com/connector_platform_oauth_redirect"},
			},
		}
	})
	_, ownerKey := provisionOwnerTenantForMCPTest(t, noDCREnv)

	// Registration endpoint absent from metadata and returns 403.
	asResp, err := http.Get(noDCREnv.ts.URL + "/.well-known/oauth-authorization-server")
	if err != nil {
		t.Fatal(err)
	}
	asRaw, _ := io.ReadAll(asResp.Body)
	_ = asResp.Body.Close()
	if strings.Contains(string(asRaw), "registration_endpoint") {
		t.Fatalf("registration_endpoint should be omitted when DCR is disabled: %s", asRaw)
	}
	dcrOffResp, err := http.Post(noDCREnv.ts.URL+"/oauth/register", "application/json", strings.NewReader(`{"client_name":"X","redirect_uris":["https://claude.ai/cb"]}`))
	if err != nil {
		t.Fatal(err)
	}
	_ = dcrOffResp.Body.Close()
	if dcrOffResp.StatusCode != http.StatusForbidden {
		t.Fatalf("disabled DCR status = %d, want 403", dcrOffResp.StatusCode)
	}

	// Static confidential client must use client_secret_basic (client_secret_post rejected 401).
	verifier := "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"
	challenge := pkceS256Challenge(verifier)
	cb := "https://chatgpt.com/connector_platform_oauth_redirect"
	st, code := authorizeTestOAuthWithAPIKey(t, noDCREnv.ts.URL, "static-basic-client", cb, "files", noDCREnv.ts.URL+"/mcp", challenge, ownerKey, "/", "rw")
	if st != http.StatusSeeOther {
		t.Fatalf("static client authorize status = %d", st)
	}
	postAuthAttempt, err := http.PostForm(noDCREnv.ts.URL+"/oauth/token", url.Values{
		"grant_type":    {"authorization_code"},
		"client_id":     {"static-basic-client"},
		"client_secret": {"static-super-secret"},
		"code":          {code},
		"redirect_uri":  {cb},
		"code_verifier": {verifier},
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = postAuthAttempt.Body.Close()
	if postAuthAttempt.StatusCode != http.StatusUnauthorized {
		t.Fatalf("client_secret_post on basic-only static client status = %d, want 401", postAuthAttempt.StatusCode)
	}

	basicForm := url.Values{
		"grant_type":    {"authorization_code"},
		"code":          {code},
		"redirect_uri":  {cb},
		"code_verifier": {verifier},
	}
	basicReq, _ := http.NewRequest(http.MethodPost, noDCREnv.ts.URL+"/oauth/token", strings.NewReader(basicForm.Encode()))
	basicReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	basicReq.Header.Set("Authorization", "Basic "+base64.StdEncoding.EncodeToString([]byte("static-basic-client:static-super-secret")))
	basicResp, err := http.DefaultClient.Do(basicReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = basicResp.Body.Close()
	if basicResp.StatusCode != http.StatusOK {
		t.Fatalf("client_secret_basic static client token exchange status = %d, want 200", basicResp.StatusCode)
	}

	// 3. DCR UTF-8 validation, MaxDynamicClients cap (429), and per-IP rate limit (429).
	cappedEnv := newMCPOAuthTestEnv(t, func(cfg *MCPOAuthConfig) {
		cfg.AllowDynamicClientRegistration = true
		cfg.MaxDynamicClients = 2
		cfg.DCRPerIPPerMinute = 5
	})
	// Invalid UTF-8 and >128-rune client_name rejected 400 (without consuming client table slots).
	badUTF8 := []byte("{\"client_name\":\"bad\xffname\",\"redirect_uris\":[\"https://claude.ai/cb\"]}")
	rBadUTF8, _ := http.Post(cappedEnv.ts.URL+"/oauth/register", "application/json", bytes.NewReader(badUTF8))
	_ = rBadUTF8.Body.Close()
	if rBadUTF8.StatusCode != http.StatusBadRequest {
		t.Fatalf("invalid UTF-8 client_name status = %d, want 400", rBadUTF8.StatusCode)
	}
	tooLongName := strings.Repeat("界", 129)
	rTooLong, _ := http.Post(cappedEnv.ts.URL+"/oauth/register", "application/json", strings.NewReader(fmt.Sprintf(`{"client_name":%q,"redirect_uris":["https://claude.ai/cb"]}`, tooLongName)))
	_ = rTooLong.Body.Close()
	if rTooLong.StatusCode != http.StatusBadRequest {
		t.Fatalf(">128-rune client_name status = %d, want 400", rTooLong.StatusCode)
	}

	// 2 valid UTF-8 registrations succeed; 3rd hits MaxDynamicClients=2 -> 429; 6th hits per-IP limiter -> 429.
	registerTestOAuthClient(t, cappedEnv.ts.URL, "客户端一", "https://claude.ai/cb", "none")
	registerTestOAuthClient(t, cappedEnv.ts.URL, "客户端二", "https://claude.ai/cb", "none")
	rCap, _ := http.Post(cappedEnv.ts.URL+"/oauth/register", "application/json", strings.NewReader(`{"client_name":"Third","redirect_uris":["https://claude.ai/cb"]}`))
	_ = rCap.Body.Close()
	if rCap.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("3rd client beyond MaxDynamicClients=2 status = %d, want 429", rCap.StatusCode)
	}
	rRate, _ := http.Post(cappedEnv.ts.URL+"/oauth/register", "application/json", strings.NewReader(`{"client_name":"Sixth","redirect_uris":["https://claude.ai/cb"]}`))
	_ = rRate.Body.Close()
	if rRate.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("6th request beyond DCRPerIPPerMinute=5 status = %d, want 429", rRate.StatusCode)
	}
}

func completeOIDCManagedAuthorizeForTest(t *testing.T, env *mcpOAuthTestEnv, clientID, redirectURI, challenge string, principal MCPOIDCPrincipal) string {
	t.Helper()
	env.oidc.setPrincipal(principal)
	noRedir := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

	authPath := "/oauth/authorize?client_id=" + url.QueryEscape(clientID) +
		"&redirect_uri=" + url.QueryEscape(redirectURI) +
		"&response_type=code&scope=files&state=oidc-st&code_challenge_method=S256&code_challenge=" + challenge +
		"&resource=" + url.QueryEscape(env.ts.URL+"/mcp")

	loginResp, err := noRedir.Get(env.ts.URL + "/oauth/oidc/login?return_to=" + url.QueryEscape(authPath))
	if err != nil {
		t.Fatal(err)
	}
	_ = loginResp.Body.Close()
	if loginResp.StatusCode != http.StatusFound {
		t.Fatalf("OIDC login status = %d, want 302", loginResp.StatusCode)
	}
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
	if cbResp.StatusCode != http.StatusFound {
		t.Fatalf("OIDC callback status = %d, want 302", cbResp.StatusCode)
	}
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
	if postResp.StatusCode != http.StatusSeeOther {
		t.Fatalf("OIDC POST /oauth/authorize status = %d: %s", postResp.StatusCode, rawBody)
	}
	loc, _ := postResp.Location()

	tokResp, err := http.PostForm(env.ts.URL+"/oauth/token", url.Values{
		"grant_type":    {"authorization_code"},
		"client_id":     {clientID},
		"code":          {loc.Query().Get("code")},
		"redirect_uri":  {redirectURI},
		"code_verifier": {"dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"},
	})
	if err != nil {
		t.Fatal(err)
	}
	var out struct {
		AccessToken string `json:"access_token"`
	}
	_ = json.NewDecoder(tokResp.Body).Decode(&out)
	_ = tokResp.Body.Close()
	if tokResp.StatusCode != http.StatusOK || out.AccessToken == "" {
		t.Fatalf("OIDC code exchange failed: %d", tokResp.StatusCode)
	}
	return out.AccessToken
}

func TestMCPOIDCExactIdentityIsolationAndInterruptedProvisionRecovery(t *testing.T) {
	env := newMCPOAuthTestEnv(t, func(cfg *MCPOAuthConfig) {
		cfg.TenantMode = MCPOAuthTenantModeManagedPool
		cfg.LoginMode = MCPOAuthLoginModeTIDBOIDC
	})

	cb := "https://chatgpt.com/connector_platform_oauth_redirect"
	clientID, _ := registerTestOAuthClient(t, env.ts.URL, "ChatGPT", cb, "none")
	verifier := "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"
	challenge := pkceS256Challenge(verifier)

	// 1. Distinct subjects differing only in leading/trailing whitespace ("alice" vs " alice")
	// and distinct issuers differing only in trailing slash MUST isolate into 3 separate tenants!
	tokAlice := completeOIDCManagedAuthorizeForTest(t, env, clientID, cb, challenge, MCPOIDCPrincipal{
		Issuer: "https://idp.example.test", Subject: "alice", Email: "alice@example.test",
	})
	tokPaddedAlice := completeOIDCManagedAuthorizeForTest(t, env, clientID, cb, challenge, MCPOIDCPrincipal{
		Issuer: "https://idp.example.test", Subject: " alice", Email: "alice@example.test",
	})
	tokSlashIssAlice := completeOIDCManagedAuthorizeForTest(t, env, clientID, cb, challenge, MCPOIDCPrincipal{
		Issuer: "https://idp.example.test/", Subject: "alice", Email: "alice@example.test",
	})
	if gotProv := env.prov.seq.Load(); gotProv != 3 {
		t.Fatalf("provisioned tenant count = %d, want 3 distinct tenants", gotProv)
	}

	// Write secret file in "alice"; neither " alice" nor "https://idp.example.test/" can read it.
	wBody := `{"jsonrpc":"2.0","id":"w1","method":"tools/call","params":{"name":"drive9_write","arguments":{"path":"/only-alice.txt","content":"exact-alice-data"}}}`
	if st, _, raw := callHostedMCP(t, env.ts.URL+"/mcp", tokAlice, wBody, nil); st != http.StatusOK || strings.Contains(string(raw), `"isError":true`) {
		t.Fatalf("write in alice failed (%d): %s", st, raw)
	}
	rBody := `{"jsonrpc":"2.0","id":"r1","method":"tools/call","params":{"name":"drive9_read","arguments":{"path":"/only-alice.txt"}}}`
	for label, tok := range map[string]string{"padded-sub": tokPaddedAlice, "slash-iss": tokSlashIssAlice} {
		_, _, raw := callHostedMCP(t, env.ts.URL+"/mcp", tok, rBody, nil)
		if !strings.Contains(string(raw), `"isError":true`) {
			t.Fatalf("tenant isolation breach for %s: read succeeded: %s", label, raw)
		}
	}

	// 2. Crash-recovery window A ("已创建但绑定未完成" + tenant stuck in `provisioning` without schema worker):
	// Simulate a prior process that completed `provisionTenant()` (persisting tenant + mcp_oidc owner key)
	// and crashed BEFORE `InsertExternalBinding()` AND BEFORE `startProvisionedTenantSchemaInit()`.
	recoverPrincipal := MCPOIDCPrincipal{
		Issuer:  "https://idp.example.test",
		Subject: "crash-after-provision-user",
		Email:   "recover@example.test",
	}
	recSubKey := base64.RawURLEncoding.EncodeToString([]byte(recoverPrincipal.Issuer)) + "." +
		base64.RawURLEncoding.EncodeToString([]byte(recoverPrincipal.Subject))
	recMeta, _ := json.Marshal(map[string]string{"issuer": recoverPrincipal.Issuer, "sub": recoverPrincipal.Subject})

	preRes, err := env.srv.provisionTenant(context.Background(), provisionTenantOptions{
		KeyName:      "mcp-oidc",
		TokenVersion: 1,
		APIKeySource: apiKeyIssueSource{
			Provider:     mcpOIDCExternalProvider,
			SubjectKey:   recSubKey,
			MetadataJSON: recMeta,
		},
	})
	if err != nil {
		t.Fatalf("simulate interrupted provisionTenant: %v", err)
	}
	// Confirm external_binding is absent and tenant status is still `provisioning`.
	if _, err := env.meta.GetExternalBinding(context.Background(), mcpOIDCExternalProvider, recSubKey); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("expected missing external binding before recovery, got err=%v", err)
	}
	seqBeforeRecover := env.prov.seq.Load()

	// Retry OIDC authorization: must repair external_binding, resume schema init to `active`,
	// and reuse preRes.TenantID WITHOUT calling provisioner.Provision again!
	tokRecovered := completeOIDCManagedAuthorizeForTest(t, env, clientID, cb, challenge, recoverPrincipal)
	if gotSeq := env.prov.seq.Load(); gotSeq != seqBeforeRecover {
		t.Fatalf("expected 0 new cluster provisions on unbound-tenant recovery, seq went %d -> %d", seqBeforeRecover, gotSeq)
	}
	repairedBinding, err := env.meta.GetExternalBinding(context.Background(), mcpOIDCExternalProvider, recSubKey)
	if err != nil || repairedBinding.TenantID != preRes.TenantID {
		t.Fatalf("repaired binding = %+v (err=%v), want TenantID=%s", repairedBinding, err, preRes.TenantID)
	}
	claimsRec, err := token.ParseAndVerifyToken(env.tokenSecret, tokRecovered)
	if err != nil || claimsRec.TenantID != preRes.TenantID {
		t.Fatalf("recovered OAuth token tenant = %+v (err=%v), want %s", claimsRec, err, preRes.TenantID)
	}

	// 3. Crash-recovery window B (Write-ahead ExternalBinding persisted BEFORE InsertTenant):
	// Simulate crash immediately after write-ahead InsertExternalBinding(reservedID) before InsertTenant ran.
	waPrincipal := MCPOIDCPrincipal{
		Issuer:  "https://idp.example.test",
		Subject: "crash-after-writeahead-binding",
		Email:   "wa@example.test",
	}
	waSubKey := base64.RawURLEncoding.EncodeToString([]byte(waPrincipal.Issuer)) + "." +
		base64.RawURLEncoding.EncodeToString([]byte(waPrincipal.Subject))
	reservedID := token.NewID()
	now := time.Now().UTC()
	if err := env.meta.InsertExternalBinding(context.Background(), &meta.ExternalBinding{
		Provider:   mcpOIDCExternalProvider,
		SubjectKey: waSubKey,
		TenantID:   reservedID,
		CreatedAt:  now,
		UpdatedAt:  now,
	}); err != nil {
		t.Fatalf("seed write-ahead binding: %v", err)
	}
	seqBeforeWA := env.prov.seq.Load()
	tokWA := completeOIDCManagedAuthorizeForTest(t, env, clientID, cb, challenge, waPrincipal)
	if gotSeq := env.prov.seq.Load(); gotSeq != seqBeforeWA+1 {
		t.Fatalf("write-ahead recovery provision count = %d, want %d", gotSeq, seqBeforeWA+1)
	}
	claimsWA, err := token.ParseAndVerifyToken(env.tokenSecret, tokWA)
	if err != nil || claimsWA.TenantID != reservedID {
		t.Fatalf("write-ahead recovered OAuth token tenant = %+v (err=%v), want exact reservedID %s", claimsWA, err, reservedID)
	}
}
