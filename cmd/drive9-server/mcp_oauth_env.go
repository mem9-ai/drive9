package main

import (
	"context"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/mem9-ai/drive9/pkg/mcp"
	"github.com/mem9-ai/drive9/pkg/server"
)

func serverMCPExecutor(w http.ResponseWriter, r *http.Request, req server.MCPInprocRequest) {
	mcp.ServeRoundTripperHTTP(w, r, mcp.RoundTripperHTTPConfig{
		BaseURL:        req.BaseURL,
		RoundTripper:   req.RoundTripper,
		RootPrefix:     req.RootPrefix,
		ReadOnly:       req.ReadOnly,
		ServerVersion:  req.ServerVersion,
		AllowedOrigins: req.AllowedOrigins,
	})
}

func mcpOAuthFromEnv(defaultPublicURL string) (server.MCPOAuthConfig, error) {
	enabled := envBool("DRIVE9_MCP_OAUTH_ENABLED", false)
	issuer := strings.TrimSpace(os.Getenv("DRIVE9_MCP_OAUTH_ISSUER"))
	if issuer == "" {
		issuer = strings.TrimSpace(defaultPublicURL)
	}

	var allowedOrigins []string
	if raw := strings.TrimSpace(os.Getenv("DRIVE9_MCP_ALLOWED_ORIGINS")); raw != "" {
		for _, part := range strings.Split(raw, ",") {
			if p := strings.TrimSpace(part); p != "" {
				allowedOrigins = append(allowedOrigins, p)
			}
		}
	}

	var staticClients []server.MCPOAuthStaticClient
	if raw := strings.TrimSpace(os.Getenv("DRIVE9_MCP_OAUTH_STATIC_CLIENTS_JSON")); raw != "" {
		if err := json.Unmarshal([]byte(raw), &staticClients); err != nil {
			return server.MCPOAuthConfig{}, fmt.Errorf("invalid DRIVE9_MCP_OAUTH_STATIC_CLIENTS_JSON: %w", err)
		}
	}

	oidcClient, err := mcpOIDCFromEnv(issuer)
	if err != nil {
		return server.MCPOAuthConfig{}, err
	}

	return server.MCPOAuthConfig{
		Enabled:                        enabled,
		Issuer:                         issuer,
		TenantMode:                     server.MCPOAuthTenantMode(strings.TrimSpace(os.Getenv("DRIVE9_MCP_OAUTH_TENANT_MODE"))),
		LoginMode:                      server.MCPOAuthLoginMode(strings.TrimSpace(os.Getenv("DRIVE9_MCP_OAUTH_LOGIN_MODE"))),
		AllowDynamicClientRegistration: envBool("DRIVE9_MCP_OAUTH_ALLOW_DCR", true),
		StaticClients:                  staticClients,
		AllowedOrigins:                 allowedOrigins,
		OIDC:                           oidcClient,
		AccessTokenTTL:                 envDuration("DRIVE9_MCP_OAUTH_ACCESS_TTL", 0),
		RefreshTokenTTL:                envDuration("DRIVE9_MCP_OAUTH_REFRESH_TTL", 0),
		AuthCodeTTL:                    envDuration("DRIVE9_MCP_OAUTH_CODE_TTL", 0),
		MaxConcurrentRequests:          envInt("DRIVE9_MCP_MAX_CONCURRENT_REQUESTS", 0),
	}, nil
}

type standardOIDCClient struct {
	issuer       string
	authorizeURL string
	tokenURL     string
	userinfoURL  string
	clientID     string
	clientSecret string
	redirectURI  string
	httpClient   *http.Client
}

func mcpOIDCFromEnv(mcpIssuer string) (server.MCPOIDCClient, error) {
	oidcIssuer := strings.TrimRight(strings.TrimSpace(os.Getenv("DRIVE9_MCP_OIDC_ISSUER")), "/")
	if oidcIssuer == "" {
		return nil, nil
	}
	authURL := strings.TrimSpace(os.Getenv("DRIVE9_MCP_OIDC_AUTH_URL"))
	tokenURL := strings.TrimSpace(os.Getenv("DRIVE9_MCP_OIDC_TOKEN_URL"))
	userinfoURL := strings.TrimSpace(os.Getenv("DRIVE9_MCP_OIDC_USERINFO_URL"))
	clientID := strings.TrimSpace(os.Getenv("DRIVE9_MCP_OIDC_CLIENT_ID"))
	clientSecret := strings.TrimSpace(os.Getenv("DRIVE9_MCP_OIDC_CLIENT_SECRET"))
	if authURL == "" || tokenURL == "" || userinfoURL == "" || clientID == "" || clientSecret == "" || mcpIssuer == "" {
		return nil, fmt.Errorf("DRIVE9_MCP_OIDC_ISSUER requires DRIVE9_MCP_OIDC_AUTH_URL, DRIVE9_MCP_OIDC_TOKEN_URL, DRIVE9_MCP_OIDC_USERINFO_URL, DRIVE9_MCP_OIDC_CLIENT_ID, DRIVE9_MCP_OIDC_CLIENT_SECRET, and a valid public issuer URL")
	}
	for _, endpoint := range []string{oidcIssuer, authURL, tokenURL, userinfoURL} {
		u, err := url.Parse(endpoint)
		if err != nil || u.Scheme != "https" || u.Host == "" {
			return nil, fmt.Errorf("MCP OIDC endpoint %q must be a valid HTTPS URL", endpoint)
		}
	}
	return &standardOIDCClient{
		issuer:       oidcIssuer,
		authorizeURL: authURL,
		tokenURL:     tokenURL,
		userinfoURL:  userinfoURL,
		clientID:     clientID,
		clientSecret: clientSecret,
		redirectURI:  strings.TrimRight(mcpIssuer, "/") + "/oauth/oidc/callback",
		httpClient:   &http.Client{Timeout: 15 * time.Second},
	}, nil
}

func (c *standardOIDCClient) AuthorizationURL(state, nonce string) string {
	u, err := url.Parse(c.authorizeURL)
	if err != nil {
		return c.authorizeURL
	}
	q := u.Query()
	q.Set("response_type", "code")
	q.Set("client_id", c.clientID)
	q.Set("redirect_uri", c.redirectURI)
	q.Set("scope", "openid profile email")
	q.Set("state", state)
	q.Set("nonce", nonce)
	u.RawQuery = q.Encode()
	return u.String()
}

func (c *standardOIDCClient) ExchangeAndVerify(ctx context.Context, code, expectedNonce string) (*server.MCPOIDCPrincipal, error) {
	form := url.Values{
		"grant_type":    {"authorization_code"},
		"code":          {code},
		"redirect_uri":  {c.redirectURI},
		"client_id":     {c.clientID},
		"client_secret": {c.clientSecret},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.tokenURL, strings.NewReader(form.Encode()))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 64*1024))
	if err != nil || resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("oidc token endpoint returned HTTP %d", resp.StatusCode)
	}
	var tok struct {
		AccessToken string `json:"access_token"`
		IDToken     string `json:"id_token"`
	}
	if err := json.Unmarshal(raw, &tok); err != nil || strings.TrimSpace(tok.AccessToken) == "" || strings.TrimSpace(tok.IDToken) == "" {
		return nil, fmt.Errorf("oidc token response missing access_token or id_token")
	}
	idSub, err := verifyDirectTLSOIDCIDToken(tok.IDToken, c.issuer, c.clientID, expectedNonce, time.Now())
	if err != nil {
		return nil, err
	}

	uReq, err := http.NewRequestWithContext(ctx, http.MethodGet, c.userinfoURL, nil)
	if err != nil {
		return nil, err
	}
	uReq.Header.Set("Authorization", "Bearer "+tok.AccessToken)
	uReq.Header.Set("Accept", "application/json")
	uResp, err := c.httpClient.Do(uReq)
	if err != nil {
		return nil, err
	}
	defer func() { _ = uResp.Body.Close() }()
	uRaw, err := io.ReadAll(io.LimitReader(uResp.Body, 64*1024))
	if err != nil || uResp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("oidc userinfo endpoint returned HTTP %d", uResp.StatusCode)
	}
	var info struct {
		Sub   string `json:"sub"`
		Email string `json:"email"`
		Name  string `json:"name"`
	}
	if err := json.Unmarshal(uRaw, &info); err != nil || strings.TrimSpace(info.Sub) == "" {
		return nil, fmt.Errorf("oidc userinfo missing sub")
	}
	if subtle.ConstantTimeCompare([]byte(strings.TrimSpace(info.Sub)), []byte(idSub)) != 1 {
		return nil, fmt.Errorf("oidc userinfo sub does not match id_token sub")
	}
	return &server.MCPOIDCPrincipal{
		Issuer:  c.issuer,
		Subject: idSub,
		Email:   strings.TrimSpace(info.Email),
		Name:    strings.TrimSpace(info.Name),
	}, nil
}

// verifyDirectTLSOIDCIDToken validates ID Token claims returned directly from
// the provider's HTTPS token endpoint per OIDC Core 1.0 §3.1.3.7 (iss, aud,
// exp, sub, and nonce binding).
func verifyDirectTLSOIDCIDToken(idToken, expectedIssuer, expectedClientID, expectedNonce string, now time.Time) (string, error) {
	parts := strings.Split(idToken, ".")
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return "", fmt.Errorf("malformed oidc id_token")
	}
	hdrBytes, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return "", fmt.Errorf("decode oidc id_token header: %w", err)
	}
	var hdr struct {
		Alg string `json:"alg"`
	}
	if err := json.Unmarshal(hdrBytes, &hdr); err != nil || strings.TrimSpace(hdr.Alg) == "" || strings.EqualFold(strings.TrimSpace(hdr.Alg), "none") {
		return "", fmt.Errorf("oidc id_token must use a cryptographic signing alg")
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return "", fmt.Errorf("decode oidc id_token payload: %w", err)
	}
	var claims struct {
		Iss   string          `json:"iss"`
		Sub   string          `json:"sub"`
		Aud   json.RawMessage `json:"aud"`
		Azp   string          `json:"azp"`
		Exp   int64           `json:"exp"`
		Nonce string          `json:"nonce"`
	}
	if err := json.Unmarshal(payload, &claims); err != nil {
		return "", fmt.Errorf("parse oidc id_token claims: %w", err)
	}
	iss := strings.TrimRight(strings.TrimSpace(claims.Iss), "/")
	if iss != expectedIssuer {
		return "", fmt.Errorf("oidc id_token issuer mismatch")
	}
	sub := strings.TrimSpace(claims.Sub)
	if sub == "" {
		return "", fmt.Errorf("oidc id_token missing sub")
	}
	if claims.Exp <= now.Unix() {
		return "", fmt.Errorf("oidc id_token expired")
	}
	if expectedNonce == "" || len(claims.Nonce) != len(expectedNonce) || subtle.ConstantTimeCompare([]byte(claims.Nonce), []byte(expectedNonce)) != 1 {
		return "", fmt.Errorf("oidc id_token nonce mismatch")
	}
	audCount, audMatched := oidcAudienceMatch(claims.Aud, expectedClientID)
	if !audMatched {
		return "", fmt.Errorf("oidc id_token audience mismatch")
	}
	if audCount > 1 && strings.TrimSpace(claims.Azp) == "" {
		return "", fmt.Errorf("oidc id_token with multiple audiences requires azp")
	}
	if strings.TrimSpace(claims.Azp) != "" && strings.TrimSpace(claims.Azp) != expectedClientID {
		return "", fmt.Errorf("oidc id_token azp mismatch")
	}
	return sub, nil
}

func oidcAudienceMatch(raw json.RawMessage, clientID string) (count int, matched bool) {
	var single string
	if json.Unmarshal(raw, &single) == nil {
		return 1, single == clientID
	}
	var list []string
	if json.Unmarshal(raw, &list) == nil {
		for _, item := range list {
			if item == clientID {
				matched = true
			}
		}
		return len(list), matched
	}
	return 0, false
}
