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
	"strconv"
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

func strictEnvBool(name string, defaultVal bool) (bool, error) {
	raw, ok := os.LookupEnv(name)
	if !ok || strings.TrimSpace(raw) == "" {
		return defaultVal, nil
	}
	v, err := strconv.ParseBool(strings.TrimSpace(raw))
	if err != nil {
		return false, fmt.Errorf("invalid boolean %s=%q: %w", name, raw, err)
	}
	return v, nil
}

func strictEnvPositiveInt(name string) (int, error) {
	raw, ok := os.LookupEnv(name)
	if !ok || strings.TrimSpace(raw) == "" {
		return 0, nil
	}
	v, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || v <= 0 {
		return 0, fmt.Errorf("%s=%q must be a positive integer", name, raw)
	}
	return v, nil
}

func strictEnvPositiveDuration(name string) (time.Duration, error) {
	raw, ok := os.LookupEnv(name)
	if !ok || strings.TrimSpace(raw) == "" {
		return 0, nil
	}
	d, err := time.ParseDuration(strings.TrimSpace(raw))
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("%s=%q must be a positive Go duration (e.g. 15m, 1h)", name, raw)
	}
	return d, nil
}

func decodeStrictStaticClientsJSON(raw string) ([]server.MCPOAuthStaticClient, error) {
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.DisallowUnknownFields()
	var clients []server.MCPOAuthStaticClient
	if err := dec.Decode(&clients); err != nil {
		return nil, fmt.Errorf("invalid DRIVE9_MCP_OAUTH_STATIC_CLIENTS_JSON: %w", err)
	}
	var extra json.RawMessage
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, fmt.Errorf("invalid DRIVE9_MCP_OAUTH_STATIC_CLIENTS_JSON: trailing tokens after JSON array")
	}
	return clients, nil
}

func mcpOAuthFromEnv(defaultPublicURL string) (server.MCPOAuthConfig, error) {
	enabled, err := strictEnvBool("DRIVE9_MCP_OAUTH_ENABLED", false)
	if err != nil {
		return server.MCPOAuthConfig{}, err
	}
	allowDCR, err := strictEnvBool("DRIVE9_MCP_OAUTH_ALLOW_DCR", false)
	if err != nil {
		return server.MCPOAuthConfig{}, err
	}
	maxDCRClients, err := strictEnvPositiveInt("DRIVE9_MCP_OAUTH_MAX_DCR_CLIENTS")
	if err != nil {
		return server.MCPOAuthConfig{}, err
	}
	dcrPerIP, err := strictEnvPositiveInt("DRIVE9_MCP_OAUTH_DCR_PER_IP_PER_MINUTE")
	if err != nil {
		return server.MCPOAuthConfig{}, err
	}
	maxConc, err := strictEnvPositiveInt("DRIVE9_MCP_MAX_CONCURRENT_REQUESTS")
	if err != nil {
		return server.MCPOAuthConfig{}, err
	}
	accessTTL, err := strictEnvPositiveDuration("DRIVE9_MCP_OAUTH_ACCESS_TTL")
	if err != nil {
		return server.MCPOAuthConfig{}, err
	}
	refreshTTL, err := strictEnvPositiveDuration("DRIVE9_MCP_OAUTH_REFRESH_TTL")
	if err != nil {
		return server.MCPOAuthConfig{}, err
	}
	codeTTL, err := strictEnvPositiveDuration("DRIVE9_MCP_OAUTH_CODE_TTL")
	if err != nil {
		return server.MCPOAuthConfig{}, err
	}

	rawIssuer := strings.TrimSpace(os.Getenv("DRIVE9_MCP_OAUTH_ISSUER"))
	effectiveIssuer := rawIssuer
	if effectiveIssuer == "" {
		effectiveIssuer = strings.TrimRight(strings.TrimSpace(defaultPublicURL), "/")
	}

	var allowedOrigins []string
	if raw := strings.TrimSpace(os.Getenv("DRIVE9_MCP_ALLOWED_ORIGINS")); raw != "" {
		for _, part := range strings.Split(raw, ",") {
			p := strings.TrimSpace(part)
			if p == "" {
				return server.MCPOAuthConfig{}, fmt.Errorf("DRIVE9_MCP_ALLOWED_ORIGINS must not contain empty entries")
			}
			allowedOrigins = append(allowedOrigins, p)
		}
	}

	var staticClients []server.MCPOAuthStaticClient
	if raw := strings.TrimSpace(os.Getenv("DRIVE9_MCP_OAUTH_STATIC_CLIENTS_JSON")); raw != "" {
		staticClients, err = decodeStrictStaticClientsJSON(raw)
		if err != nil {
			return server.MCPOAuthConfig{}, err
		}
	}

	oidcClient, err := mcpOIDCFromEnv(effectiveIssuer)
	if err != nil {
		return server.MCPOAuthConfig{}, err
	}

	cfg := server.MCPOAuthConfig{
		Enabled:                        enabled,
		Issuer:                         rawIssuer,
		TenantMode:                     server.MCPOAuthTenantMode(strings.TrimSpace(os.Getenv("DRIVE9_MCP_OAUTH_TENANT_MODE"))),
		LoginMode:                      server.MCPOAuthLoginMode(strings.TrimSpace(os.Getenv("DRIVE9_MCP_OAUTH_LOGIN_MODE"))),
		AllowDynamicClientRegistration: allowDCR,
		MaxDynamicClients:              maxDCRClients,
		DCRPerIPPerMinute:              dcrPerIP,
		StaticClients:                  staticClients,
		AllowedOrigins:                 allowedOrigins,
		OIDC:                           oidcClient,
		AccessTokenTTL:                 accessTTL,
		RefreshTokenTTL:                refreshTTL,
		AuthCodeTTL:                    codeTTL,
		MaxConcurrentRequests:          maxConc,
	}
	if err := server.ValidateMCPOAuthConfig(cfg, defaultPublicURL); err != nil {
		return server.MCPOAuthConfig{}, err
	}
	return cfg, nil
}

func validateMCPOAuthRuntimePrerequisites(cfg server.MCPOAuthConfig, hasMeta, hasPool bool, tokenSecret []byte) error {
	if !cfg.Enabled {
		return nil
	}
	if len(tokenSecret) == 0 {
		return fmt.Errorf("DRIVE9_MCP_OAUTH_ENABLED requires DRIVE9_TOKEN_SIGNING_KEY")
	}
	if !hasMeta || !hasPool {
		return fmt.Errorf("DRIVE9_MCP_OAUTH_ENABLED requires control-plane database (DRIVE9_META_DSN) and tenant pool")
	}
	return nil
}

type standardOIDCClient struct {
	issuer          string
	authorizeURL    string
	tokenURL        string
	userinfoURL     string
	clientID        string
	clientSecret    string
	tokenAuthMethod string
	redirectURI     string
	httpClient      *http.Client
}

func validateOIDCHTTPSEndpoint(raw string, isIssuer bool) error {
	if raw == "" || strings.TrimSpace(raw) != raw {
		return fmt.Errorf("OIDC endpoint %q must be a non-empty URL without leading or trailing whitespace", raw)
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || u.Fragment != "" {
		return fmt.Errorf("MCP OIDC endpoint %q must be a valid https URL without userinfo or fragment", raw)
	}
	if isIssuer && u.RawQuery != "" {
		return fmt.Errorf("MCP OIDC issuer %q must not contain query parameters", raw)
	}
	return nil
}

func mcpOIDCFromEnv(mcpIssuer string) (server.MCPOIDCClient, error) {
	rawOIDCIssuer := os.Getenv("DRIVE9_MCP_OIDC_ISSUER")
	if rawOIDCIssuer == "" {
		return nil, nil
	}
	authURL := strings.TrimSpace(os.Getenv("DRIVE9_MCP_OIDC_AUTH_URL"))
	tokenURL := strings.TrimSpace(os.Getenv("DRIVE9_MCP_OIDC_TOKEN_URL"))
	userinfoURL := strings.TrimSpace(os.Getenv("DRIVE9_MCP_OIDC_USERINFO_URL"))
	clientID := strings.TrimSpace(os.Getenv("DRIVE9_MCP_OIDC_CLIENT_ID"))
	clientSecret := strings.TrimSpace(os.Getenv("DRIVE9_MCP_OIDC_CLIENT_SECRET"))
	if err := validateOIDCHTTPSEndpoint(rawOIDCIssuer, true); err != nil {
		return nil, err
	}
	if authURL == "" || tokenURL == "" || userinfoURL == "" || clientID == "" || clientSecret == "" || mcpIssuer == "" {
		return nil, fmt.Errorf("DRIVE9_MCP_OIDC_ISSUER requires DRIVE9_MCP_OIDC_AUTH_URL, DRIVE9_MCP_OIDC_TOKEN_URL, DRIVE9_MCP_OIDC_USERINFO_URL, DRIVE9_MCP_OIDC_CLIENT_ID, DRIVE9_MCP_OIDC_CLIENT_SECRET, and a valid public issuer URL")
	}
	authMethod := strings.TrimSpace(os.Getenv("DRIVE9_MCP_OIDC_TOKEN_AUTH_METHOD"))
	if authMethod == "" {
		authMethod = "client_secret_post"
	}
	if authMethod != "client_secret_post" && authMethod != "client_secret_basic" {
		return nil, fmt.Errorf("DRIVE9_MCP_OIDC_TOKEN_AUTH_METHOD=%q must be client_secret_basic or client_secret_post", authMethod)
	}
	for _, endpoint := range []string{authURL, tokenURL, userinfoURL} {
		if err := validateOIDCHTTPSEndpoint(endpoint, false); err != nil {
			return nil, err
		}
	}
	c := newStandardOIDCClient(rawOIDCIssuer, authURL, tokenURL, userinfoURL, clientID, clientSecret, strings.TrimRight(mcpIssuer, "/")+"/oauth/oidc/callback", nil)
	c.tokenAuthMethod = authMethod
	return c, nil
}

func newStandardOIDCClient(issuer, authURL, tokenURL, userinfoURL, clientID, clientSecret, redirectURI string, transport http.RoundTripper) *standardOIDCClient {
	hc := &http.Client{
		Timeout:   15 * time.Second,
		Transport: transport,
		// OIDC Core 1.0 §3.1.3.7 direct-TLS ID Token validation relies on
		// communicating directly with the configured HTTPS token/userinfo host;
		// never follow HTTP redirects across hosts or schemes.
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	return &standardOIDCClient{
		issuer:          issuer,
		authorizeURL:    authURL,
		tokenURL:        tokenURL,
		userinfoURL:     userinfoURL,
		clientID:        clientID,
		clientSecret:    clientSecret,
		tokenAuthMethod: "client_secret_post",
		redirectURI:     redirectURI,
		httpClient:      hc,
	}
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
		"grant_type":   {"authorization_code"},
		"code":         {code},
		"redirect_uri": {c.redirectURI},
	}
	if c.tokenAuthMethod != "client_secret_basic" {
		form.Set("client_id", c.clientID)
		form.Set("client_secret", c.clientSecret)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.tokenURL, strings.NewReader(form.Encode()))
	if err != nil {
		return nil, err
	}
	if c.tokenAuthMethod == "client_secret_basic" {
		encodedCreds := base64.StdEncoding.EncodeToString([]byte(url.QueryEscape(c.clientID) + ":" + url.QueryEscape(c.clientSecret)))
		req.Header.Set("Authorization", "Basic "+encodedCreds)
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
	if err := json.Unmarshal(uRaw, &info); err != nil || info.Sub == "" {
		return nil, fmt.Errorf("oidc userinfo missing sub")
	}
	// Compare sub verbatim (no TrimSpace) so distinct upstream subjects cannot merge.
	if len(info.Sub) != len(idSub) || subtle.ConstantTimeCompare([]byte(info.Sub), []byte(idSub)) != 1 {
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
// the provider's HTTPS token endpoint per OIDC Core 1.0 §3.1.3.7 (alg, iss,
// aud, azp, exp, sub, and nonce binding).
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
	// OIDC Core 1.0 §3.1.3.7 Rule 2: iss claim MUST exactly match expectedIssuer
	// without trailing-slash or whitespace normalization.
	if expectedIssuer == "" || claims.Iss == "" || len(claims.Iss) != len(expectedIssuer) || subtle.ConstantTimeCompare([]byte(claims.Iss), []byte(expectedIssuer)) != 1 {
		return "", fmt.Errorf("oidc id_token issuer mismatch")
	}
	if claims.Sub == "" {
		return "", fmt.Errorf("oidc id_token missing sub")
	}
	for i := 0; i < len(claims.Sub); i++ {
		if claims.Sub[i] < 0x20 || claims.Sub[i] == 0x7f {
			return "", fmt.Errorf("oidc id_token sub contains control characters")
		}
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
	if audCount > 1 && claims.Azp == "" {
		return "", fmt.Errorf("oidc id_token with multiple audiences requires azp")
	}
	if claims.Azp != "" && claims.Azp != expectedClientID {
		return "", fmt.Errorf("oidc id_token azp mismatch")
	}
	return claims.Sub, nil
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
