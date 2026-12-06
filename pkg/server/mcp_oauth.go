package server

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/mem9-ai/drive9/pkg/meta"
	"github.com/mem9-ai/drive9/pkg/tenant/token"
)

// MCPOAuthTenantMode controls how web OAuth authorizations bind or provision tenants.
type MCPOAuthTenantMode string

const (
	MCPOAuthTenantModeHybrid      MCPOAuthTenantMode = "hybrid"
	MCPOAuthTenantModeBYOOnly     MCPOAuthTenantMode = "byo_only"
	MCPOAuthTenantModeManagedPool MCPOAuthTenantMode = "managed_pool"
)

// MCPOAuthLoginMode controls which human authentication methods /oauth/authorize offers.
type MCPOAuthLoginMode string

const (
	MCPOAuthLoginModeOIDCAndKey MCPOAuthLoginMode = "oidc_and_key"
	MCPOAuthLoginModeAPIKeyOnly MCPOAuthLoginMode = "apikey_only"
	MCPOAuthLoginModeTIDBOIDC   MCPOAuthLoginMode = "tidb_oidc"
)

const (
	defaultMCPOAuthAccessTTL  = time.Hour
	defaultMCPOAuthRefreshTTL = 30 * 24 * time.Hour
	defaultMCPOAuthCodeTTL    = 2 * time.Minute
	defaultMCPHTTPConcurrency = 64
	maxOAuthFormBodyBytes     = 64 * 1024
	maxDCRBodyBytes           = 64 * 1024
	maxDCRRedirectURIs        = 16
	mcpOIDCExternalProvider   = "mcp_oidc"
)

// MCPOIDCPrincipal describes a verified upstream OIDC user identity.
type MCPOIDCPrincipal struct {
	Issuer  string
	Subject string
	Email   string
	Name    string
}

// MCPOIDCClient exchanges upstream OIDC authorization codes for verified principals.
type MCPOIDCClient interface {
	AuthorizationURL(state, nonce string) string
	ExchangeAndVerify(ctx context.Context, code, expectedNonce string) (*MCPOIDCPrincipal, error)
}

// MCPOAuthStaticClient pre-registers a known OAuth 2.1 client without DB writes.
type MCPOAuthStaticClient struct {
	ClientID     string
	ClientSecret string
	ClientName   string
	RedirectURIs []string
}

// MCPOAuthConfig configures hosted Streamable HTTP MCP and OAuth 2.1 endpoints on Server.
type MCPOAuthConfig struct {
	Enabled                        bool
	Issuer                         string
	AllowInsecureHTTP              bool
	TenantMode                     MCPOAuthTenantMode
	LoginMode                      MCPOAuthLoginMode
	AllowDynamicClientRegistration bool
	StaticClients                  []MCPOAuthStaticClient
	AllowedOrigins                 []string
	OIDC                           MCPOIDCClient
	AccessTokenTTL                 time.Duration
	RefreshTokenTTL                time.Duration
	AuthCodeTTL                    time.Duration
	MaxConcurrentRequests          int
}

type mcpOAuthRuntime struct {
	enabled           bool
	issuer            string
	allowInsecureHTTP bool
	tenantMode        MCPOAuthTenantMode
	loginMode         MCPOAuthLoginMode
	allowDCR          bool
	staticClients     map[string]meta.MCPOAuthClient
	oidc              MCPOIDCClient
	accessTTL         time.Duration
	refreshTTL        time.Duration
	codeTTL           time.Duration
}

func buildMCPOAuthRuntime(cfg MCPOAuthConfig, publicURL string) (*mcpOAuthRuntime, map[string]bool, chan struct{}) {
	maxConc := cfg.MaxConcurrentRequests
	if maxConc <= 0 {
		maxConc = defaultMCPHTTPConcurrency
	}
	sem := make(chan struct{}, maxConc)

	origins := make(map[string]bool)
	for _, raw := range cfg.AllowedOrigins {
		if norm, err := normalizeOriginURL(raw); err == nil {
			origins[norm] = true
		}
	}

	rawIssuer := strings.TrimRight(strings.TrimSpace(cfg.Issuer), "/")
	if rawIssuer == "" {
		rawIssuer = strings.TrimRight(strings.TrimSpace(publicURL), "/")
	}
	validIssuer := ""
	if normIssuer, err := validateMCPIssuerOrigin(rawIssuer, cfg.AllowInsecureHTTP); err == nil {
		validIssuer = normIssuer
		if normOrigin, err := normalizeOriginURL(normIssuer); err == nil {
			origins[normOrigin] = true
		}
	} else if normPub, err := normalizeOriginURL(publicURL); err == nil {
		origins[normPub] = true
	}

	tenantMode := cfg.TenantMode
	switch tenantMode {
	case MCPOAuthTenantModeHybrid, MCPOAuthTenantModeBYOOnly, MCPOAuthTenantModeManagedPool:
	default:
		tenantMode = MCPOAuthTenantModeHybrid
	}

	loginMode := cfg.LoginMode
	switch loginMode {
	case MCPOAuthLoginModeOIDCAndKey, MCPOAuthLoginModeAPIKeyOnly, MCPOAuthLoginModeTIDBOIDC:
	default:
		loginMode = MCPOAuthLoginModeOIDCAndKey
	}

	accessTTL := cfg.AccessTokenTTL
	if accessTTL <= 0 {
		accessTTL = defaultMCPOAuthAccessTTL
	}
	refreshTTL := cfg.RefreshTokenTTL
	if refreshTTL <= 0 {
		refreshTTL = defaultMCPOAuthRefreshTTL
	}
	codeTTL := cfg.AuthCodeTTL
	if codeTTL <= 0 {
		codeTTL = defaultMCPOAuthCodeTTL
	}

	staticMap := make(map[string]meta.MCPOAuthClient, len(cfg.StaticClients))
	for _, sc := range cfg.StaticClients {
		cid := strings.TrimSpace(sc.ClientID)
		if cid == "" || len(sc.RedirectURIs) == 0 {
			continue
		}
		validURIs := make([]string, 0, len(sc.RedirectURIs))
		for _, u := range sc.RedirectURIs {
			if clean, err := validateMCPRedirectURI(u); err == nil {
				validURIs = append(validURIs, clean)
			}
		}
		if len(validURIs) == 0 {
			continue
		}
		authMethod := "none"
		secretHash := ""
		if sc.ClientSecret != "" {
			authMethod = "client_secret_post"
			secretHash = meta.HashMCPOAuthValue(sc.ClientSecret)
		}
		staticMap[cid] = meta.MCPOAuthClient{
			ClientID:                cid,
			ClientName:              strings.TrimSpace(sc.ClientName),
			ClientSecretHash:        secretHash,
			TokenEndpointAuthMethod: authMethod,
			RedirectURIs:            validURIs,
		}
	}

	rt := &mcpOAuthRuntime{
		enabled:           cfg.Enabled && validIssuer != "",
		issuer:            validIssuer,
		allowInsecureHTTP: cfg.AllowInsecureHTTP,
		tenantMode:        tenantMode,
		loginMode:         loginMode,
		allowDCR:          cfg.AllowDynamicClientRegistration,
		staticClients:     staticMap,
		oidc:              cfg.OIDC,
		accessTTL:         accessTTL,
		refreshTTL:        refreshTTL,
		codeTTL:           codeTTL,
	}
	return rt, origins, sem
}

func (s *Server) mcpIssuerOrigin() string {
	if s.mcpOAuth != nil && s.mcpOAuth.enabled {
		return s.mcpOAuth.issuer
	}
	return ""
}

func validateMCPIssuerOrigin(raw string, allowLoopbackHTTP bool) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", fmt.Errorf("empty issuer")
	}
	u, err := url.Parse(trimmed)
	if err != nil || u.Host == "" || u.User != nil || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
		return "", fmt.Errorf("issuer must be a bare origin without path, query, fragment, or userinfo")
	}
	switch strings.ToLower(u.Scheme) {
	case "https":
		return "https://" + u.Host, nil
	case "http":
		if allowLoopbackHTTP && isLoopbackHost(u.Hostname()) {
			return "http://" + u.Host, nil
		}
		return "", fmt.Errorf("issuer requires https scheme")
	default:
		return "", fmt.Errorf("unsupported issuer scheme %q", u.Scheme)
	}
}

func validateMCPRedirectURI(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || len(trimmed) > 2048 || trimmed != raw {
		return "", fmt.Errorf("invalid redirect_uri")
	}
	u, err := url.Parse(trimmed)
	if err != nil || u.Host == "" || u.User != nil || u.Fragment != "" {
		return "", fmt.Errorf("redirect_uri must specify host and omit userinfo and fragment")
	}
	switch strings.ToLower(u.Scheme) {
	case "https":
		return trimmed, nil
	case "http":
		if isLoopbackHost(u.Hostname()) {
			return trimmed, nil
		}
		return "", fmt.Errorf("http redirect_uri is only permitted for loopback hosts")
	default:
		return "", fmt.Errorf("unsupported redirect_uri scheme")
	}
}

func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func setOAuthNoStoreHeaders(w http.ResponseWriter) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Pragma", "no-cache")
	w.Header().Set("Referrer-Policy", "no-referrer")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("X-Frame-Options", "DENY")
}

func writeOAuthError(w http.ResponseWriter, status int, code, desc string) {
	setOAuthNoStoreHeaders(w)
	w.Header().Set("Content-Type", "application/json")
	if status == http.StatusUnauthorized && w.Header().Get("WWW-Authenticate") == "" {
		w.Header().Set("WWW-Authenticate", `Basic realm="drive9-mcp-oauth"`)
	}
	w.WriteHeader(status)
	body := map[string]string{"error": code}
	if desc != "" {
		body["error_description"] = desc
	}
	_ = json.NewEncoder(w).Encode(body)
}

func (s *Server) ensureMCPOAuthEnabled(w http.ResponseWriter) bool {
	if s.mcpOAuth == nil || !s.mcpOAuth.enabled || s.meta == nil || s.pool == nil || len(s.tokenSecret) == 0 {
		errJSON(w, http.StatusNotFound, "MCP OAuth is not enabled")
		return false
	}
	return true
}

// handleOAuthProtectedResource serves RFC 9728 OAuth 2.0 Protected Resource Metadata.
func (s *Server) handleOAuthProtectedResource(w http.ResponseWriter, r *http.Request) {
	setOAuthNoStoreHeaders(w)
	if !s.ensureMCPOAuthEnabled(w) {
		return
	}
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		errJSON(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	issuer := s.mcpOAuth.issuer
	resource := issuer + "/mcp"
	if strings.HasSuffix(r.URL.Path, "/v1/mcp") {
		resource = issuer + "/v1/mcp"
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"resource":                 resource,
		"authorization_servers":    []string{issuer},
		"scopes_supported":         []string{"files", "files:read"},
		"bearer_methods_supported": []string{"header"},
	})
}

// handleOAuthAuthorizationServer serves RFC 8414 Authorization Server Metadata.
func (s *Server) handleOAuthAuthorizationServer(w http.ResponseWriter, r *http.Request) {
	setOAuthNoStoreHeaders(w)
	if !s.ensureMCPOAuthEnabled(w) {
		return
	}
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		errJSON(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	issuer := s.mcpOAuth.issuer
	doc := map[string]any{
		"issuer":                                issuer,
		"authorization_endpoint":                issuer + "/oauth/authorize",
		"token_endpoint":                        issuer + "/oauth/token",
		"revocation_endpoint":                   issuer + "/oauth/revoke",
		"grant_types_supported":                 []string{"authorization_code", "refresh_token"},
		"response_types_supported":              []string{"code"},
		"code_challenge_methods_supported":      []string{"S256"},
		"token_endpoint_auth_methods_supported": []string{"none", "client_secret_post", "client_secret_basic"},
		"scopes_supported":                      []string{"files", "files:read"},
	}
	if s.mcpOAuth.allowDCR {
		doc["registration_endpoint"] = issuer + "/oauth/register"
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(doc)
}

// handleOAuthRegister implements RFC 7591 Dynamic Client Registration for MCP hosts.
func (s *Server) handleOAuthRegister(w http.ResponseWriter, r *http.Request) {
	setOAuthNoStoreHeaders(w)
	if !s.ensureMCPOAuthEnabled(w) {
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		errJSON(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if !s.mcpOAuth.allowDCR {
		writeOAuthError(w, http.StatusForbidden, "access_denied", "dynamic client registration is disabled")
		return
	}

	rawBody, err := io.ReadAll(io.LimitReader(r.Body, maxDCRBodyBytes+1))
	if err != nil || len(rawBody) > maxDCRBodyBytes {
		writeOAuthError(w, http.StatusBadRequest, "invalid_client_metadata", "invalid or oversized registration payload")
		return
	}
	var req struct {
		ClientName              string   `json:"client_name"`
		RedirectURIs            []string `json:"redirect_uris"`
		GrantTypes              []string `json:"grant_types,omitempty"`
		ResponseTypes           []string `json:"response_types,omitempty"`
		TokenEndpointAuthMethod string   `json:"token_endpoint_auth_method,omitempty"`
	}
	if err := json.Unmarshal(rawBody, &req); err != nil {
		writeOAuthError(w, http.StatusBadRequest, "invalid_client_metadata", "malformed JSON")
		return
	}
	if len(req.RedirectURIs) == 0 || len(req.RedirectURIs) > maxDCRRedirectURIs {
		writeOAuthError(w, http.StatusBadRequest, "invalid_redirect_uri", "1 to 16 redirect_uris are required")
		return
	}
	cleanURIs := make([]string, 0, len(req.RedirectURIs))
	seenURI := make(map[string]bool, len(req.RedirectURIs))
	for _, rawURI := range req.RedirectURIs {
		clean, err := validateMCPRedirectURI(rawURI)
		if err != nil {
			writeOAuthError(w, http.StatusBadRequest, "invalid_redirect_uri", err.Error())
			return
		}
		if !seenURI[clean] {
			seenURI[clean] = true
			cleanURIs = append(cleanURIs, clean)
		}
	}
	clientName := strings.TrimSpace(req.ClientName)
	if len(clientName) > 200 {
		clientName = clientName[:200]
	}

	authMethod := strings.TrimSpace(req.TokenEndpointAuthMethod)
	if authMethod == "" {
		authMethod = "none"
	}
	switch authMethod {
	case "none", "client_secret_post", "client_secret_basic":
	default:
		writeOAuthError(w, http.StatusBadRequest, "invalid_client_metadata", "unsupported token_endpoint_auth_method")
		return
	}
	if !isValidDCRGrantTypes(req.GrantTypes) {
		writeOAuthError(w, http.StatusBadRequest, "invalid_client_metadata", "unsupported grant_types; only authorization_code and refresh_token are supported")
		return
	}
	if !isValidDCRResponseTypes(req.ResponseTypes) {
		writeOAuthError(w, http.StatusBadRequest, "invalid_client_metadata", "unsupported response_types; only code is supported")
		return
	}

	clientID, err := randomURLSafeToken(24)
	if err != nil {
		writeOAuthError(w, http.StatusInternalServerError, "server_error", "failed to generate client_id")
		return
	}
	clientID = "d9c_" + clientID
	clientSecret := ""
	secretHash := ""
	if authMethod != "none" {
		clientSecret, err = randomURLSafeToken(32)
		if err != nil {
			writeOAuthError(w, http.StatusInternalServerError, "server_error", "failed to generate client_secret")
			return
		}
		secretHash = meta.HashMCPOAuthValue(clientSecret)
	}

	now := time.Now().UTC()
	rec := &meta.MCPOAuthClient{
		ClientID:                clientID,
		ClientName:              clientName,
		ClientSecretHash:        secretHash,
		TokenEndpointAuthMethod: authMethod,
		RedirectURIs:            cleanURIs,
		CreatedAt:               now,
		UpdatedAt:               now,
	}
	if err := s.meta.InsertMCPOAuthClient(r.Context(), rec); err != nil {
		writeOAuthError(w, http.StatusInternalServerError, "server_error", "failed to persist client registration")
		return
	}

	resp := map[string]any{
		"client_id":                  clientID,
		"client_id_issued_at":        now.Unix(),
		"client_name":                clientName,
		"redirect_uris":              cleanURIs,
		"grant_types":                []string{"authorization_code", "refresh_token"},
		"response_types":             []string{"code"},
		"token_endpoint_auth_method": authMethod,
	}
	if clientSecret != "" {
		resp["client_secret"] = clientSecret
		resp["client_secret_expires_at"] = 0
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(resp)
}

func (s *Server) lookupMCPOAuthClient(ctx context.Context, clientID string) (*meta.MCPOAuthClient, error) {
	if strings.TrimSpace(clientID) == "" {
		return nil, meta.ErrNotFound
	}
	if sc, ok := s.mcpOAuth.staticClients[clientID]; ok {
		cp := sc
		cp.RedirectURIs = append([]string(nil), sc.RedirectURIs...)
		return &cp, nil
	}
	return s.meta.GetMCPOAuthClient(ctx, clientID)
}

func (s *Server) authenticateOAuthClientRequest(r *http.Request) (*meta.MCPOAuthClient, error) {
	basicID, basicSecret, hasBasic := parseOAuthBasicCredentials(r)
	formID := r.PostForm.Get("client_id")
	formSecret := r.PostForm.Get("client_secret")

	// RFC 6749 §2.3: reject requests attempting multiple client authentication mechanisms.
	if hasBasic && (formSecret != "" || (formID != "" && formID != basicID)) {
		return nil, fmt.Errorf("conflicting client authentication credentials")
	}

	clientID := formID
	secret := formSecret
	if hasBasic {
		clientID = basicID
		secret = basicSecret
	}
	client, err := s.lookupMCPOAuthClient(r.Context(), clientID)
	if err != nil {
		return nil, err
	}

	if client.TokenEndpointAuthMethod == "none" {
		if hasBasic || secret != "" {
			return nil, fmt.Errorf("public client must not present client_secret")
		}
		return client, nil
	}
	if client.TokenEndpointAuthMethod == "client_secret_basic" && !hasBasic {
		return nil, fmt.Errorf("client_secret_basic required")
	}
	if client.TokenEndpointAuthMethod == "client_secret_post" && hasBasic {
		return nil, fmt.Errorf("client_secret_post required")
	}
	if secret == "" || subtle.ConstantTimeCompare([]byte(meta.HashMCPOAuthValue(secret)), []byte(client.ClientSecretHash)) != 1 {
		return nil, fmt.Errorf("invalid client_secret")
	}
	return client, nil
}

func parseOAuthBasicCredentials(r *http.Request) (clientID, clientSecret string, ok bool) {
	auth := r.Header.Get("Authorization")
	if auth == "" {
		return "", "", false
	}
	const prefix = "Basic "
	if len(auth) < len(prefix) || !strings.EqualFold(auth[:len(prefix)], prefix) {
		return "", "", false
	}
	decoded, err := base64.StdEncoding.DecodeString(strings.TrimSpace(auth[len(prefix):]))
	if err != nil {
		return "", "", false
	}
	rawID, rawSec, found := strings.Cut(string(decoded), ":")
	if !found {
		return "", "", false
	}
	// RFC 6749 §2.3.1: client_id and client_secret in Basic auth are application/x-www-form-urlencoded.
	cid, err1 := url.QueryUnescape(rawID)
	sec, err2 := url.QueryUnescape(rawSec)
	if err1 != nil || err2 != nil {
		return "", "", false
	}
	return cid, sec, true
}

func (s *Server) validateMCPResourceParam(rawResource string) (string, bool) {
	trimmed := strings.TrimSpace(rawResource)
	defaultRes := s.mcpOAuth.issuer + "/mcp"
	if trimmed == "" {
		return defaultRes, true
	}
	if trimmed == defaultRes || trimmed == s.mcpOAuth.issuer+"/v1/mcp" {
		return trimmed, true
	}
	return "", false
}

// handleOAuthToken implements OAuth 2.1 POST /oauth/token (authorization_code + S256 PKCE & refresh_token rotation).
func (s *Server) handleOAuthToken(w http.ResponseWriter, r *http.Request) {
	setOAuthNoStoreHeaders(w)
	if !s.ensureMCPOAuthEnabled(w) {
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		errJSON(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxOAuthFormBodyBytes)
	if err := r.ParseForm(); err != nil {
		writeOAuthError(w, http.StatusBadRequest, "invalid_request", "malformed form body")
		return
	}

	client, err := s.authenticateOAuthClientRequest(r)
	if err != nil {
		writeOAuthError(w, http.StatusUnauthorized, "invalid_client", "client authentication failed")
		return
	}

	rawRes := r.PostForm.Get("resource")
	if rawRes != "" {
		if _, ok := s.validateMCPResourceParam(rawRes); !ok {
			writeOAuthError(w, http.StatusBadRequest, "invalid_target", "unsupported resource indicator")
			return
		}
	}

	now := time.Now().UTC()
	grantType := r.PostForm.Get("grant_type")

	switch grantType {
	case "authorization_code":
		code := r.PostForm.Get("code")
		redirectURI := r.PostForm.Get("redirect_uri")
		verifier := r.PostForm.Get("code_verifier")
		if code == "" || redirectURI == "" || !isValidPKCEVerifier(verifier) {
			writeOAuthError(w, http.StatusBadRequest, "invalid_request", "code, redirect_uri, and valid S256 code_verifier are required")
			return
		}

		refreshToken, err := randomURLSafeToken(48)
		if err != nil {
			writeOAuthError(w, http.StatusInternalServerError, "server_error", "failed to generate refresh token")
			return
		}
		var rawAccessToken string
		grant, _, err := s.meta.ExchangeMCPOAuthCode(r.Context(), meta.ExchangeMCPOAuthCodeInput{
			CodeHash:       meta.HashMCPOAuthValue(code),
			ClientID:       client.ClientID,
			RedirectURI:    redirectURI,
			ExpectedS256:   pkceS256Challenge(verifier),
			Resource:       rawRes,
			RefreshHash:    meta.HashMCPOAuthValue(refreshToken),
			RefreshExpires: now.Add(s.mcpOAuth.refreshTTL),
			Now:            now,
			MintAccessToken: func(codeRec meta.MCPOAuthCode) (*meta.APIKey, error) {
				rawTok, keyRec, err := s.mintMCPOAuthAccessAPIKey(r.Context(), codeRec.TenantID, codeRec.FamilyID, codeRec.ClientID, codeRec.Scope, codeRec.RootPrefix, codeRec.FSOps, now)
				if err != nil {
					return nil, err
				}
				rawAccessToken = rawTok
				return keyRec, nil
			},
		})
		if err != nil {
			if errors.Is(err, meta.ErrMCPOAuthInvalidGrant) || errors.Is(err, meta.ErrMCPOAuthCodeReplayed) {
				writeOAuthError(w, http.StatusBadRequest, "invalid_grant", "invalid, expired, or replayed authorization code")
				return
			}
			writeOAuthError(w, http.StatusInternalServerError, "server_error", "token exchange failed")
			return
		}

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token":  rawAccessToken,
			"token_type":    "Bearer",
			"expires_in":    int64(s.mcpOAuth.accessTTL.Seconds()),
			"refresh_token": refreshToken,
			"scope":         grant.Scope,
		})

	case "refresh_token":
		oldRefresh := r.PostForm.Get("refresh_token")
		reqScope := strings.TrimSpace(r.PostForm.Get("scope"))
		if oldRefresh == "" {
			writeOAuthError(w, http.StatusBadRequest, "invalid_request", "refresh_token is required")
			return
		}

		newRefresh, err := randomURLSafeToken(48)
		if err != nil {
			writeOAuthError(w, http.StatusInternalServerError, "server_error", "failed to generate refresh token")
			return
		}
		var rawAccessToken string
		grant, _, err := s.meta.RotateMCPOAuthRefresh(r.Context(), meta.RotateMCPOAuthRefreshInput{
			OldRefreshHash:    meta.HashMCPOAuthValue(oldRefresh),
			NewRefreshHash:    meta.HashMCPOAuthValue(newRefresh),
			NewRefreshExpires: now.Add(s.mcpOAuth.refreshTTL),
			ClientID:          client.ClientID,
			RequestedScope:    reqScope,
			Now:               now,
			MintAccessToken: func(g meta.MCPOAuthGrant) (*meta.APIKey, error) {
				rawTok, keyRec, err := s.mintMCPOAuthAccessAPIKey(r.Context(), g.TenantID, g.FamilyID, g.ClientID, g.Scope, g.RootPrefix, g.FSOps, now)
				if err != nil {
					return nil, err
				}
				rawAccessToken = rawTok
				return keyRec, nil
			},
		})
		if err != nil {
			if errors.Is(err, meta.ErrMCPOAuthInvalidGrant) || errors.Is(err, meta.ErrMCPOAuthRefreshReused) {
				writeOAuthError(w, http.StatusBadRequest, "invalid_grant", "invalid, expired, or reused refresh token")
				return
			}
			writeOAuthError(w, http.StatusInternalServerError, "server_error", "token refresh failed")
			return
		}

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token":  rawAccessToken,
			"token_type":    "Bearer",
			"expires_in":    int64(s.mcpOAuth.accessTTL.Seconds()),
			"refresh_token": newRefresh,
			"scope":         grant.Scope,
		})

	default:
		writeOAuthError(w, http.StatusBadRequest, "unsupported_grant_type", "supported grant_types are authorization_code and refresh_token")
	}
}

// handleOAuthRevoke implements RFC 7009 POST /oauth/revoke for access and refresh tokens.
func (s *Server) handleOAuthRevoke(w http.ResponseWriter, r *http.Request) {
	setOAuthNoStoreHeaders(w)
	if !s.ensureMCPOAuthEnabled(w) {
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		errJSON(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxOAuthFormBodyBytes)
	if err := r.ParseForm(); err != nil {
		writeOAuthError(w, http.StatusBadRequest, "invalid_request", "malformed form body")
		return
	}

	client, err := s.authenticateOAuthClientRequest(r)
	if err != nil {
		writeOAuthError(w, http.StatusUnauthorized, "invalid_client", "client authentication failed")
		return
	}

	rawToken := strings.TrimSpace(r.PostForm.Get("token"))
	if rawToken == "" {
		w.WriteHeader(http.StatusOK)
		return
	}

	if err := s.meta.RevokeMCPOAuthToken(
		r.Context(),
		client.ClientID,
		meta.HashMCPOAuthValue(rawToken),
		token.HashToken(rawToken),
	); err != nil {
		writeOAuthError(w, http.StatusInternalServerError, "server_error", "revocation failed")
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (s *Server) mintMCPOAuthAccessAPIKey(ctx context.Context, tenantID, familyID, clientID, oauthScope, rootPrefix, fsOps string, now time.Time) (string, *meta.APIKey, error) {
	tokenVer, err := newScopedTokenVersion()
	if err != nil {
		return "", nil, err
	}
	expiresAt := now.Add(s.mcpOAuth.accessTTL)
	rawToken, err := token.IssueTokenWithExpiry(s.tokenSecret, tenantID, tokenVer, expiresAt)
	if err != nil {
		return "", nil, err
	}
	cipherToken, err := s.pool.Encrypt(ctx, []byte(rawToken))
	if err != nil {
		return "", nil, err
	}
	readOnly := !strings.Contains(fsOps, "write") && !strings.Contains(fsOps, "delete")
	metaJSON, err := json.Marshal(mcpIssuedKeyMetadata{
		RootPrefix: rootPrefix,
		ReadOnly:   readOnly,
		ClientID:   clientID,
		Scope:      oauthScope,
	})
	if err != nil {
		return "", nil, err
	}
	return rawToken, &meta.APIKey{
		ID:                   token.NewID(),
		TenantID:             tenantID,
		KeyName:              "mcp-oauth",
		JWTCiphertext:        cipherToken,
		JWTHash:              token.HashToken(rawToken),
		TokenVersion:         tokenVer,
		Status:               meta.APIKeyActive,
		ScopeKind:            meta.APIKeyScopeKindFS,
		IssuedByProvider:     meta.MCPOAuthIssuerProvider,
		IssuedBySubjectKey:   familyID,
		IssuedByMetadataJSON: metaJSON,
		IssuedAt:             now,
		CreatedAt:            now,
		UpdatedAt:            now,
	}, nil
}

func randomURLSafeToken(byteLen int) (string, error) {
	buf := make([]byte, byteLen)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(buf), nil
}

func isValidPKCEChallenge(ch string) bool {
	if len(ch) != 43 {
		return false
	}
	for i := 0; i < len(ch); i++ {
		if !isBase64URLByte(ch[i]) {
			return false
		}
	}
	return true
}

func isValidPKCEVerifier(v string) bool {
	if len(v) < 43 || len(v) > 128 {
		return false
	}
	for i := 0; i < len(v); i++ {
		if !isRFC7636VerifierByte(v[i]) {
			return false
		}
	}
	return true
}

func isBase64URLByte(b byte) bool {
	return (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z') || (b >= '0' && b <= '9') || b == '-' || b == '_'
}

func isRFC7636VerifierByte(b byte) bool {
	return isBase64URLByte(b) || b == '.' || b == '~'
}

func pkceS256Challenge(verifier string) string {
	sum := sha256.Sum256([]byte(verifier))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

func isValidDCRGrantTypes(grantTypes []string) bool {
	if len(grantTypes) == 0 {
		return true
	}
	hasAuthCode := false
	for _, g := range grantTypes {
		switch g {
		case "authorization_code":
			hasAuthCode = true
		case "refresh_token":
		default:
			return false
		}
	}
	return hasAuthCode
}

func isValidDCRResponseTypes(responseTypes []string) bool {
	if len(responseTypes) == 0 {
		return true
	}
	for _, rt := range responseTypes {
		if rt != "code" {
			return false
		}
	}
	return true
}
