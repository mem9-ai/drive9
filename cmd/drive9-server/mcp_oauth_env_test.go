package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/server"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func makeUnsignedTestIDToken(t *testing.T, claims map[string]any) string {
	t.Helper()
	hdr, _ := json.Marshal(map[string]string{"alg": "RS256", "typ": "JWT"})
	pay, err := json.Marshal(claims)
	if err != nil {
		t.Fatalf("marshal claims: %v", err)
	}
	return base64.RawURLEncoding.EncodeToString(hdr) + "." +
		base64.RawURLEncoding.EncodeToString(pay) + ".sig"
}

func TestVerifyDirectTLSOIDCIDTokenExactIssuerAndSub(t *testing.T) {
	now := time.Unix(1800000000, 0)
	tok := makeUnsignedTestIDToken(t, map[string]any{
		"iss":   "https://idp.example.com",
		"sub":   " alice ",
		"aud":   []string{"other-client", "drive9-mcp-client"},
		"azp":   "drive9-mcp-client",
		"exp":   now.Add(5 * time.Minute).Unix(),
		"nonce": "nonce-abc",
	})
	sub, err := verifyDirectTLSOIDCIDToken(tok, "https://idp.example.com", "drive9-mcp-client", "nonce-abc", now)
	if err != nil {
		t.Fatalf("valid id_token rejected: %v", err)
	}
	if sub != " alice " {
		t.Fatalf("sub = %q, want verbatim %q", sub, " alice ")
	}

	// Trailing-slash difference in issuer MUST fail per OIDC Core 1.0 §3.1.3.7 Rule 2.
	if _, err := verifyDirectTLSOIDCIDToken(tok, "https://idp.example.com/", "drive9-mcp-client", "nonce-abc", now); err == nil {
		t.Fatal("expected trailing-slash issuer mismatch rejection")
	}
	slashIssTok := makeUnsignedTestIDToken(t, map[string]any{
		"iss":   "https://tenant.auth0.example/",
		"sub":   "user-1",
		"aud":   "drive9-mcp-client",
		"exp":   now.Add(5 * time.Minute).Unix(),
		"nonce": "nonce-abc",
	})
	if _, err := verifyDirectTLSOIDCIDToken(slashIssTok, "https://tenant.auth0.example", "drive9-mcp-client", "nonce-abc", now); err == nil {
		t.Fatal("expected missing trailing-slash issuer mismatch rejection")
	}
	if gotSub, err := verifyDirectTLSOIDCIDToken(slashIssTok, "https://tenant.auth0.example/", "drive9-mcp-client", "nonce-abc", now); err != nil || gotSub != "user-1" {
		t.Fatalf("exact trailing-slash issuer should pass, got sub=%q err=%v", gotSub, err)
	}

	// Wrong nonce, wrong audience, expired, missing azp, alg=none -> fail.
	if _, err := verifyDirectTLSOIDCIDToken(tok, "https://idp.example.com", "drive9-mcp-client", "wrong-nonce", now); err == nil {
		t.Fatal("expected nonce mismatch error")
	}
	if _, err := verifyDirectTLSOIDCIDToken(tok, "https://idp.example.com", "wrong-aud", "nonce-abc", now); err == nil {
		t.Fatal("expected audience mismatch error")
	}
	if _, err := verifyDirectTLSOIDCIDToken(tok, "https://idp.example.com", "drive9-mcp-client", "nonce-abc", now.Add(10*time.Minute)); err == nil {
		t.Fatal("expected expiration error")
	}
	noAzpTok := makeUnsignedTestIDToken(t, map[string]any{
		"iss":   "https://idp.example.com",
		"sub":   "user-123",
		"aud":   []string{"other-client", "drive9-mcp-client"},
		"exp":   now.Add(5 * time.Minute).Unix(),
		"nonce": "nonce-abc",
	})
	if _, err := verifyDirectTLSOIDCIDToken(noAzpTok, "https://idp.example.com", "drive9-mcp-client", "nonce-abc", now); err == nil {
		t.Fatal("expected missing azp rejection on multi-audience id_token")
	}
	noneHdr, _ := json.Marshal(map[string]string{"alg": "none", "typ": "JWT"})
	pay, _ := json.Marshal(map[string]any{
		"iss":   "https://idp.example.com",
		"sub":   "user-123",
		"aud":   "drive9-mcp-client",
		"exp":   now.Add(5 * time.Minute).Unix(),
		"nonce": "nonce-abc",
	})
	noneTok := base64.RawURLEncoding.EncodeToString(noneHdr) + "." + base64.RawURLEncoding.EncodeToString(pay) + ".sig"
	if _, err := verifyDirectTLSOIDCIDToken(noneTok, "https://idp.example.com", "drive9-mcp-client", "nonce-abc", now); err == nil {
		t.Fatal("expected alg=none rejection")
	}
}

func TestStandardOIDCClientRejectsRedirectsAndSubWhitespaceMismatch(t *testing.T) {
	idTok := makeUnsignedTestIDToken(t, map[string]any{
		"iss":   "https://idp.example.com",
		"sub":   "alice",
		"aud":   "cid",
		"exp":   time.Now().Add(5 * time.Minute).Unix(),
		"nonce": "n1",
	})

	// 1. 302 redirect from token endpoint must NOT be followed.
	redirectCalls := 0
	redirClient := newStandardOIDCClient(
		"https://idp.example.com",
		"https://idp.example.com/authorize",
		"https://idp.example.com/token",
		"https://idp.example.com/userinfo",
		"cid", "csec", "https://mcp.drive9.example/oauth/oidc/callback",
		roundTripFunc(func(r *http.Request) (*http.Response, error) {
			redirectCalls++
			hdr := make(http.Header)
			hdr.Set("Location", "http://evil.attacker.example/token")
			return &http.Response{
				StatusCode: http.StatusFound,
				Header:     hdr,
				Body:       io.NopCloser(strings.NewReader("")),
				Request:    r,
			}, nil
		}),
	)
	if _, err := redirClient.ExchangeAndVerify(context.Background(), "code1", "n1"); err == nil {
		t.Fatal("expected 302 token redirect to fail")
	}
	if redirectCalls != 1 {
		t.Fatalf("redirectCalls = %d, want 1 (must not follow Location)", redirectCalls)
	}

	// 2. userinfo.sub = " alice" vs id_token.sub = "alice" MUST fail (no TrimSpace).
	mismatchClient := newStandardOIDCClient(
		"https://idp.example.com",
		"https://idp.example.com/authorize",
		"https://idp.example.com/token",
		"https://idp.example.com/userinfo",
		"cid", "csec", "https://mcp.drive9.example/oauth/oidc/callback",
		roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.URL.Path == "/token" {
				body, _ := json.Marshal(map[string]string{"access_token": "at-1", "id_token": idTok})
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(string(body))), Request: r}, nil
			}
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{"sub":" alice","email":"a@example.com"}`)), Request: r}, nil
		}),
	)
	if _, err := mismatchClient.ExchangeAndVerify(context.Background(), "code1", "n1"); err == nil {
		t.Fatal("expected userinfo sub whitespace mismatch to fail")
	}

	// 3. Exact matching padded sub (" alice" in both id_token and userinfo) is preserved verbatim.
	paddedIDTok := makeUnsignedTestIDToken(t, map[string]any{
		"iss":   "https://idp.example.com",
		"sub":   " alice",
		"aud":   "cid",
		"exp":   time.Now().Add(5 * time.Minute).Unix(),
		"nonce": "n1",
	})
	exactClient := newStandardOIDCClient(
		"https://idp.example.com",
		"https://idp.example.com/authorize",
		"https://idp.example.com/token",
		"https://idp.example.com/userinfo",
		"cid", "csec", "https://mcp.drive9.example/oauth/oidc/callback",
		roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.URL.Path == "/token" {
				body, _ := json.Marshal(map[string]string{"access_token": "at-1", "id_token": paddedIDTok})
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(string(body))), Request: r}, nil
			}
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{"sub":" alice","email":"a@example.com"}`)), Request: r}, nil
		}),
	)
	principal, err := exactClient.ExchangeAndVerify(context.Background(), "code1", "n1")
	if err != nil {
		t.Fatalf("exact padded sub failed: %v", err)
	}
	if principal.Subject != " alice" || principal.Issuer != "https://idp.example.com" {
		t.Fatalf("principal = %+v, want verbatim Subject=%q", principal, " alice")
	}
}

func TestMCPOAuthFromEnvValidationAndDefaults(t *testing.T) {
	keys := []string{
		"DRIVE9_MCP_OAUTH_ENABLED",
		"DRIVE9_MCP_OAUTH_ISSUER",
		"DRIVE9_MCP_OAUTH_TENANT_MODE",
		"DRIVE9_MCP_OAUTH_LOGIN_MODE",
		"DRIVE9_MCP_OAUTH_ALLOW_DCR",
		"DRIVE9_MCP_OAUTH_MAX_DCR_CLIENTS",
		"DRIVE9_MCP_OAUTH_DCR_PER_IP_PER_MINUTE",
		"DRIVE9_MCP_MAX_CONCURRENT_REQUESTS",
		"DRIVE9_MCP_OAUTH_ACCESS_TTL",
		"DRIVE9_MCP_OAUTH_REFRESH_TTL",
		"DRIVE9_MCP_OAUTH_CODE_TTL",
		"DRIVE9_MCP_OAUTH_STATIC_CLIENTS_JSON",
		"DRIVE9_MCP_ALLOWED_ORIGINS",
		"DRIVE9_MCP_OIDC_ISSUER",
		"DRIVE9_MCP_OIDC_AUTH_URL",
		"DRIVE9_MCP_OIDC_TOKEN_URL",
		"DRIVE9_MCP_OIDC_USERINFO_URL",
		"DRIVE9_MCP_OIDC_CLIENT_ID",
		"DRIVE9_MCP_OIDC_CLIENT_SECRET",
	}
	snap := snapshotEnv(t, keys)
	t.Cleanup(func() { restoreEnv(t, snap) })
	unsetEnv(t, keys)

	setEnv(t, "DRIVE9_MCP_OAUTH_ENABLED", "true")
	setEnv(t, "DRIVE9_MCP_OAUTH_ISSUER", "https://mcp.drive9.example")
	setEnv(t, "DRIVE9_MCP_OAUTH_TENANT_MODE", "hybrid")
	setEnv(t, "DRIVE9_MCP_OAUTH_LOGIN_MODE", "oidc_and_key")
	setEnv(t, "DRIVE9_MCP_ALLOWED_ORIGINS", "https://chatgpt.com, https://claude.ai")

	cfg, err := mcpOAuthFromEnv("https://api.drive9.example")
	if err != nil {
		t.Fatalf("mcpOAuthFromEnv: %v", err)
	}
	if !cfg.Enabled || cfg.Issuer != "https://mcp.drive9.example" || len(cfg.AllowedOrigins) != 2 {
		t.Fatalf("unexpected cfg: %+v", cfg)
	}
	if cfg.AllowDynamicClientRegistration {
		t.Fatal("AllowDynamicClientRegistration must default to false when DRIVE9_MCP_OAUTH_ALLOW_DCR is unset")
	}

	// Misspelled tenant mode ("byo-only") must fail closed at startup.
	setEnv(t, "DRIVE9_MCP_OAUTH_TENANT_MODE", "byo-only")
	if _, err := mcpOAuthFromEnv("https://api.drive9.example"); err == nil {
		t.Fatal("expected misspelled DRIVE9_MCP_OAUTH_TENANT_MODE to fail closed")
	}
	setEnv(t, "DRIVE9_MCP_OAUTH_TENANT_MODE", "byo_only")

	// Trailing-slash allowed origin must fail closed at startup.
	setEnv(t, "DRIVE9_MCP_ALLOWED_ORIGINS", "https://claude.ai/")
	if _, err := mcpOAuthFromEnv("https://api.drive9.example"); err == nil {
		t.Fatal("expected trailing-slash DRIVE9_MCP_ALLOWED_ORIGINS to fail closed")
	}
	setEnv(t, "DRIVE9_MCP_ALLOWED_ORIGINS", "https://claude.ai")

	// Invalid static client (public method "none" with non-empty secret) fails closed.
	setEnv(t, "DRIVE9_MCP_OAUTH_STATIC_CLIENTS_JSON", `[{"ClientID":"c1","ClientSecret":"sec","TokenEndpointAuthMethod":"none","RedirectURIs":["https://claude.ai/cb"]}]`)
	if _, err := mcpOAuthFromEnv("https://api.drive9.example"); err == nil {
		t.Fatal("expected inconsistent static client auth method to fail closed")
	}
	// Unknown snake_case field (e.g. token_endpoint_auth_method) must fail closed via DisallowUnknownFields.
	setEnv(t, "DRIVE9_MCP_OAUTH_STATIC_CLIENTS_JSON", `[{"ClientID":"c1","ClientSecret":"sec","token_endpoint_auth_method":"client_secret_post","RedirectURIs":["https://claude.ai/cb"]}]`)
	if _, err := mcpOAuthFromEnv("https://api.drive9.example"); err == nil {
		t.Fatal("expected unknown JSON field in DRIVE9_MCP_OAUTH_STATIC_CLIENTS_JSON to fail closed")
	}
	// Duplicate ClientID in static clients must fail closed.
	setEnv(t, "DRIVE9_MCP_OAUTH_STATIC_CLIENTS_JSON", `[{"ClientID":"dup","RedirectURIs":["https://claude.ai/cb"]},{"ClientID":"dup","RedirectURIs":["https://chatgpt.com/cb"]}]`)
	if _, err := mcpOAuthFromEnv("https://api.drive9.example"); err == nil {
		t.Fatal("expected duplicate static ClientID to fail closed")
	}
	unsetEnv(t, []string{"DRIVE9_MCP_OAUTH_STATIC_CLIENTS_JSON"})

	// Malformed booleans, integers, and durations must fail closed instead of silently falling back to defaults.
	badEnvCases := [][2]string{
		{"DRIVE9_MCP_OAUTH_ENABLED", "maybe"},
		{"DRIVE9_MCP_OAUTH_ALLOW_DCR", "notabool"},
		{"DRIVE9_MCP_OAUTH_MAX_DCR_CLIENTS", "50abc"},
		{"DRIVE9_MCP_OAUTH_MAX_DCR_CLIENTS", "0"},
		{"DRIVE9_MCP_OAUTH_DCR_PER_IP_PER_MINUTE", "-5"},
		{"DRIVE9_MCP_MAX_CONCURRENT_REQUESTS", "many"},
		{"DRIVE9_MCP_OAUTH_ACCESS_TTL", "15mins"},
		{"DRIVE9_MCP_OAUTH_ACCESS_TTL", "-5m"},
		{"DRIVE9_MCP_OAUTH_REFRESH_TTL", "0s"},
		{"DRIVE9_MCP_OAUTH_CODE_TTL", "invalid"},
	}
	for _, tc := range badEnvCases {
		setEnv(t, tc[0], tc[1])
		if _, err := mcpOAuthFromEnv("https://api.drive9.example"); err == nil {
			t.Fatalf("expected %s=%q to fail closed", tc[0], tc[1])
		}
		if tc[0] == "DRIVE9_MCP_OAUTH_ENABLED" {
			setEnv(t, tc[0], "true")
		} else {
			unsetEnv(t, []string{tc[0]})
		}
	}

	// Enabled=true with incompatible or unconfigured login modes must fail closed at startup.
	setEnv(t, "DRIVE9_MCP_OAUTH_TENANT_MODE", "managed_pool")
	setEnv(t, "DRIVE9_MCP_OAUTH_LOGIN_MODE", "oidc_and_key")
	if _, err := mcpOAuthFromEnv("https://api.drive9.example"); err == nil {
		t.Fatal("expected managed_pool without OIDC config to fail closed")
	}

	// Configure valid OIDC settings: hybrid + tidb_oidc succeeds (control), whereas byo_only + tidb_oidc fails mode compatibility.
	setEnv(t, "DRIVE9_MCP_OIDC_ISSUER", "https://idp.example.com")
	setEnv(t, "DRIVE9_MCP_OIDC_AUTH_URL", "https://idp.example.com/authorize")
	setEnv(t, "DRIVE9_MCP_OIDC_TOKEN_URL", "https://idp.example.com/token")
	setEnv(t, "DRIVE9_MCP_OIDC_USERINFO_URL", "https://idp.example.com/userinfo")
	setEnv(t, "DRIVE9_MCP_OIDC_CLIENT_ID", "cid")
	setEnv(t, "DRIVE9_MCP_OIDC_CLIENT_SECRET", "csec")
	setEnv(t, "DRIVE9_MCP_OAUTH_TENANT_MODE", "hybrid")
	setEnv(t, "DRIVE9_MCP_OAUTH_LOGIN_MODE", "tidb_oidc")
	if _, err := mcpOAuthFromEnv("https://api.drive9.example"); err != nil {
		t.Fatalf("expected hybrid + tidb_oidc with valid OIDC to pass: %v", err)
	}
	setEnv(t, "DRIVE9_MCP_OAUTH_TENANT_MODE", "byo_only")
	if _, err := mcpOAuthFromEnv("https://api.drive9.example"); err == nil {
		t.Fatal("expected conflicting byo_only + tidb_oidc modes to fail closed even with OIDC configured")
	}
	unsetEnv(t, []string{
		"DRIVE9_MCP_OIDC_ISSUER",
		"DRIVE9_MCP_OIDC_AUTH_URL",
		"DRIVE9_MCP_OIDC_TOKEN_URL",
		"DRIVE9_MCP_OIDC_USERINFO_URL",
		"DRIVE9_MCP_OIDC_CLIENT_ID",
		"DRIVE9_MCP_OIDC_CLIENT_SECRET",
	})
	setEnv(t, "DRIVE9_MCP_OAUTH_LOGIN_MODE", "apikey_only")

	// Incomplete OIDC env fails closed.
	setEnv(t, "DRIVE9_MCP_OIDC_ISSUER", "https://idp.example.com")
	if _, err := mcpOAuthFromEnv("https://mcp.drive9.example"); err == nil {
		t.Fatal("expected incomplete OIDC env error")
	}

	// Non-HTTPS, userinfo, fragment, or query-bearing issuer OIDC URLs fail closed.
	setEnv(t, "DRIVE9_MCP_OIDC_AUTH_URL", "https://idp.example.com/authorize")
	setEnv(t, "DRIVE9_MCP_OIDC_TOKEN_URL", "https://user:pass@idp.example.com/token")
	setEnv(t, "DRIVE9_MCP_OIDC_USERINFO_URL", "https://idp.example.com/userinfo")
	setEnv(t, "DRIVE9_MCP_OIDC_CLIENT_ID", "cid")
	setEnv(t, "DRIVE9_MCP_OIDC_CLIENT_SECRET", "csec")
	if _, err := mcpOAuthFromEnv("https://mcp.drive9.example"); err == nil {
		t.Fatal("expected OIDC URL with userinfo to fail closed")
	}

	setEnv(t, "DRIVE9_MCP_OIDC_TOKEN_URL", "https://idp.example.com/token#frag")
	if _, err := mcpOAuthFromEnv("https://mcp.drive9.example"); err == nil {
		t.Fatal("expected OIDC URL with fragment to fail closed")
	}

	setEnv(t, "DRIVE9_MCP_OIDC_TOKEN_URL", "https://idp.example.com/token")
	setEnv(t, "DRIVE9_MCP_OIDC_ISSUER", "https://idp.example.com?foo=bar")
	if _, err := mcpOAuthFromEnv("https://mcp.drive9.example"); err == nil {
		t.Fatal("expected OIDC issuer with query string to fail closed")
	}
}

func TestValidateMCPOAuthRuntimePrerequisitesAndOIDCBasicAuth(t *testing.T) {
	// 1. Disabled OAuth does not require signing key or meta/pool.
	if err := validateMCPOAuthRuntimePrerequisites(server.MCPOAuthConfig{Enabled: false}, false, false, nil); err != nil {
		t.Fatalf("disabled OAuth should pass prerequisites: %v", err)
	}
	// 2. Enabled OAuth without signing key fails closed with DRIVE9_TOKEN_SIGNING_KEY error.
	err := validateMCPOAuthRuntimePrerequisites(server.MCPOAuthConfig{Enabled: true}, true, true, nil)
	if err == nil || !strings.Contains(err.Error(), "DRIVE9_TOKEN_SIGNING_KEY") {
		t.Fatalf("expected missing DRIVE9_TOKEN_SIGNING_KEY error, got %v", err)
	}
	// 3. Enabled OAuth without meta or pool fails closed.
	if err := validateMCPOAuthRuntimePrerequisites(server.MCPOAuthConfig{Enabled: true}, false, true, []byte("secret")); err == nil {
		t.Fatal("expected missing meta DB error")
	}
	if err := validateMCPOAuthRuntimePrerequisites(server.MCPOAuthConfig{Enabled: true}, true, false, []byte("secret")); err == nil {
		t.Fatal("expected missing tenant pool error")
	}
	if err := validateMCPOAuthRuntimePrerequisites(server.MCPOAuthConfig{Enabled: true}, true, true, []byte("secret")); err != nil {
		t.Fatalf("valid prerequisites rejected: %v", err)
	}

	// 4. Upstream OIDC client_secret_basic sends Basic header and omits client_secret from body.
	idTok := makeUnsignedTestIDToken(t, map[string]any{
		"iss":   "https://idp.example.com",
		"sub":   "basic-user",
		"aud":   "cid-basic",
		"exp":   time.Now().Add(5 * time.Minute).Unix(),
		"nonce": "n-basic",
	})
	var sawBasicAuth string
	var sawTokenBody string
	basicClient := newStandardOIDCClient(
		"https://idp.example.com",
		"https://idp.example.com/authorize",
		"https://idp.example.com/token",
		"https://idp.example.com/userinfo",
		"cid-basic", "sec-basic", "https://mcp.drive9.example/oauth/oidc/callback",
		roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.URL.Path == "/token" {
				sawBasicAuth = r.Header.Get("Authorization")
				b, _ := io.ReadAll(r.Body)
				sawTokenBody = string(b)
				respJSON, _ := json.Marshal(map[string]string{"access_token": "at-b", "id_token": idTok})
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(string(respJSON))), Request: r}, nil
			}
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{"sub":"basic-user"}`)), Request: r}, nil
		}),
	)
	basicClient.tokenAuthMethod = "client_secret_basic"
	if _, err := basicClient.ExchangeAndVerify(context.Background(), "c1", "n-basic"); err != nil {
		t.Fatalf("client_secret_basic ExchangeAndVerify: %v", err)
	}
	wantBasic := "Basic " + base64.StdEncoding.EncodeToString([]byte("cid-basic:sec-basic"))
	if sawBasicAuth != wantBasic {
		t.Fatalf("Authorization = %q, want %q", sawBasicAuth, wantBasic)
	}
	if strings.Contains(sawTokenBody, "client_secret") {
		t.Fatalf("client_secret must not be sent in form body when using client_secret_basic: %s", sawTokenBody)
	}
}
