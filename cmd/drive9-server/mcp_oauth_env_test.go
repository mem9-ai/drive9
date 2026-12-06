package main

import (
	"encoding/base64"
	"encoding/json"
	"testing"
	"time"
)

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

func TestVerifyDirectTLSOIDCIDToken(t *testing.T) {
	now := time.Unix(1800000000, 0)
	tok := makeUnsignedTestIDToken(t, map[string]any{
		"iss":   "https://idp.example.com/",
		"sub":   "user-123",
		"aud":   []string{"other-client", "drive9-mcp-client"},
		"azp":   "drive9-mcp-client",
		"exp":   now.Add(5 * time.Minute).Unix(),
		"nonce": "nonce-abc",
	})
	sub, err := verifyDirectTLSOIDCIDToken(tok, "https://idp.example.com", "drive9-mcp-client", "nonce-abc", now)
	if err != nil {
		t.Fatalf("valid id_token rejected: %v", err)
	}
	if sub != "user-123" {
		t.Fatalf("sub = %q, want user-123", sub)
	}

	// Wrong nonce -> fail.
	if _, err := verifyDirectTLSOIDCIDToken(tok, "https://idp.example.com", "drive9-mcp-client", "wrong-nonce", now); err == nil {
		t.Fatal("expected nonce mismatch error")
	}
	// Wrong issuer -> fail.
	if _, err := verifyDirectTLSOIDCIDToken(tok, "https://evil.example.com", "drive9-mcp-client", "nonce-abc", now); err == nil {
		t.Fatal("expected issuer mismatch error")
	}
	// Wrong audience -> fail.
	if _, err := verifyDirectTLSOIDCIDToken(tok, "https://idp.example.com", "wrong-aud", "nonce-abc", now); err == nil {
		t.Fatal("expected audience mismatch error")
	}
	// Expired -> fail.
	if _, err := verifyDirectTLSOIDCIDToken(tok, "https://idp.example.com", "drive9-mcp-client", "nonce-abc", now.Add(10*time.Minute)); err == nil {
		t.Fatal("expected expiration error")
	}
	// Multi-aud without azp -> fail.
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
	// alg: none -> fail.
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

func TestMCPOAuthFromEnvValidation(t *testing.T) {
	keys := []string{
		"DRIVE9_MCP_OAUTH_ENABLED",
		"DRIVE9_MCP_OAUTH_ISSUER",
		"DRIVE9_MCP_OAUTH_TENANT_MODE",
		"DRIVE9_MCP_OAUTH_LOGIN_MODE",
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

	// Incomplete OIDC env fails closed.
	setEnv(t, "DRIVE9_MCP_OIDC_ISSUER", "https://idp.example.com")
	if _, err := mcpOAuthFromEnv("https://mcp.drive9.example"); err == nil {
		t.Fatal("expected incomplete OIDC env error")
	}

	// Non-HTTPS OIDC URL fails closed.
	setEnv(t, "DRIVE9_MCP_OIDC_AUTH_URL", "http://idp.example.com/authorize")
	setEnv(t, "DRIVE9_MCP_OIDC_TOKEN_URL", "https://idp.example.com/token")
	setEnv(t, "DRIVE9_MCP_OIDC_USERINFO_URL", "https://idp.example.com/userinfo")
	setEnv(t, "DRIVE9_MCP_OIDC_CLIENT_ID", "cid")
	setEnv(t, "DRIVE9_MCP_OIDC_CLIENT_SECRET", "csec")
	if _, err := mcpOAuthFromEnv("https://mcp.drive9.example"); err == nil {
		t.Fatal("expected HTTP OIDC endpoint rejection")
	}
}
