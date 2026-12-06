package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/mem9-ai/drive9/pkg/meta"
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
	defaultMaxDCRClients      = 1000
	defaultDCRPerIPPerMinute  = 10
	maxDCRTrackedIPs          = 4096
	maxOAuthFormBodyBytes     = 64 * 1024
	maxDCRBodyBytes           = 64 * 1024
	maxDCRRedirectURIs        = 16
	maxDCRClientNameRunes     = 128
	maxDCRClientNameBytes     = 255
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
	ClientID                string   `json:"ClientID"`
	ClientSecret            string   `json:"ClientSecret,omitempty"`
	ClientName              string   `json:"ClientName,omitempty"`
	TokenEndpointAuthMethod string   `json:"TokenEndpointAuthMethod,omitempty"`
	RedirectURIs            []string `json:"RedirectURIs"`
}

// MCPOAuthConfig configures hosted Streamable HTTP MCP and OAuth 2.1 endpoints on Server.
type MCPOAuthConfig struct {
	Enabled                        bool
	Issuer                         string
	AllowInsecureHTTP              bool
	TenantMode                     MCPOAuthTenantMode
	LoginMode                      MCPOAuthLoginMode
	AllowDynamicClientRegistration bool
	MaxDynamicClients              int
	DCRPerIPPerMinute              int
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
	maxDCRClients     int
	dcrLimiter        *mcpIPRateLimiter
	staticClients     map[string]meta.MCPOAuthClient
	oidc              MCPOIDCClient
	accessTTL         time.Duration
	refreshTTL        time.Duration
	codeTTL           time.Duration
}

type mcpIPRateLimiter struct {
	mu      sync.Mutex
	limit   int
	window  time.Duration
	buckets map[string]mcpIPBucket
}

type mcpIPBucket struct {
	windowStart time.Time
	count       int
}

func newMCPIPRateLimiter(perMinute int) *mcpIPRateLimiter {
	if perMinute <= 0 {
		perMinute = defaultDCRPerIPPerMinute
	}
	return &mcpIPRateLimiter{
		limit:   perMinute,
		window:  time.Minute,
		buckets: make(map[string]mcpIPBucket),
	}
}

func (l *mcpIPRateLimiter) allow(ip string, now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	b, ok := l.buckets[ip]
	if !ok || now.Sub(b.windowStart) >= l.window {
		if !ok && len(l.buckets) >= maxDCRTrackedIPs {
			for k, existing := range l.buckets {
				if now.Sub(existing.windowStart) >= l.window {
					delete(l.buckets, k)
				}
			}
			if len(l.buckets) >= maxDCRTrackedIPs {
				return false
			}
		}
		l.buckets[ip] = mcpIPBucket{windowStart: now, count: 1}
		return true
	}
	if b.count >= l.limit {
		return false
	}
	b.count++
	l.buckets[ip] = b
	return true
}

// ValidateMCPOAuthConfig fails closed on any unrecognized mode, malformed
// origin, invalid issuer, negative limit/TTL, duplicate static client_id, or
// incompatible login/tenant mode combination.
func ValidateMCPOAuthConfig(cfg MCPOAuthConfig, publicURL string) error {
	tenantMode, err := resolveMCPOAuthTenantMode(cfg.TenantMode)
	if err != nil {
		return err
	}
	loginMode, err := resolveMCPOAuthLoginMode(cfg.LoginMode)
	if err != nil {
		return err
	}
	for _, raw := range cfg.AllowedOrigins {
		if _, err := normalizeOriginURL(raw); err != nil {
			return fmt.Errorf("invalid MCP allowed origin %q: %w", raw, err)
		}
	}
	if cfg.MaxDynamicClients < 0 {
		return fmt.Errorf("MaxDynamicClients must be >= 0")
	}
	if cfg.DCRPerIPPerMinute < 0 {
		return fmt.Errorf("DCRPerIPPerMinute must be >= 0")
	}
	if cfg.MaxConcurrentRequests < 0 {
		return fmt.Errorf("MaxConcurrentRequests must be >= 0")
	}
	if cfg.AccessTokenTTL < 0 || cfg.RefreshTokenTTL < 0 || cfg.AuthCodeTTL < 0 {
		return fmt.Errorf("MCP OAuth token and code TTLs must be >= 0")
	}
	seenStaticIDs := make(map[string]bool, len(cfg.StaticClients))
	for i, sc := range cfg.StaticClients {
		rec, err := normalizeStaticOAuthClient(sc)
		if err != nil {
			return fmt.Errorf("invalid static OAuth client[%d]: %w", i, err)
		}
		if seenStaticIDs[rec.ClientID] {
			return fmt.Errorf("duplicate static OAuth client_id %q", rec.ClientID)
		}
		seenStaticIDs[rec.ClientID] = true
	}
	if !cfg.Enabled {
		return nil
	}
	rawIssuer := strings.TrimSpace(cfg.Issuer)
	if rawIssuer == "" {
		rawIssuer = strings.TrimRight(strings.TrimSpace(publicURL), "/")
	}
	if _, err := validateMCPIssuerOrigin(rawIssuer, cfg.AllowInsecureHTTP); err != nil {
		return fmt.Errorf("invalid MCP OAuth issuer %q: %w", rawIssuer, err)
	}
	if (tenantMode == MCPOAuthTenantModeManagedPool || loginMode == MCPOAuthLoginModeTIDBOIDC) && cfg.OIDC == nil {
		return fmt.Errorf("MCP OAuth tenant_mode=%q login_mode=%q requires OIDC configuration", tenantMode, loginMode)
	}
	allowAPIKey := tenantMode != MCPOAuthTenantModeManagedPool && loginMode != MCPOAuthLoginModeTIDBOIDC
	allowOIDC := cfg.OIDC != nil && tenantMode != MCPOAuthTenantModeBYOOnly && loginMode != MCPOAuthLoginModeAPIKeyOnly
	if !allowAPIKey && !allowOIDC {
		return fmt.Errorf("MCP OAuth tenant_mode=%q and login_mode=%q leave no compatible login method enabled", tenantMode, loginMode)
	}
	return nil
}

func resolveMCPOAuthTenantMode(raw MCPOAuthTenantMode) (MCPOAuthTenantMode, error) {
	switch raw {
	case "", MCPOAuthTenantModeHybrid:
		return MCPOAuthTenantModeHybrid, nil
	case MCPOAuthTenantModeBYOOnly, MCPOAuthTenantModeManagedPool:
		return raw, nil
	default:
		return "", fmt.Errorf("unsupported MCP OAuth tenant mode %q", raw)
	}
}

func resolveMCPOAuthLoginMode(raw MCPOAuthLoginMode) (MCPOAuthLoginMode, error) {
	switch raw {
	case "", MCPOAuthLoginModeOIDCAndKey:
		return MCPOAuthLoginModeOIDCAndKey, nil
	case MCPOAuthLoginModeAPIKeyOnly, MCPOAuthLoginModeTIDBOIDC:
		return raw, nil
	default:
		return "", fmt.Errorf("unsupported MCP OAuth login mode %q", raw)
	}
}

func normalizeStaticOAuthClient(sc MCPOAuthStaticClient) (meta.MCPOAuthClient, error) {
	cid := strings.TrimSpace(sc.ClientID)
	if cid == "" || len(cid) > 128 || cid != sc.ClientID {
		return meta.MCPOAuthClient{}, fmt.Errorf("client_id must be 1..128 trimmed characters")
	}
	if len(sc.RedirectURIs) == 0 || len(sc.RedirectURIs) > maxDCRRedirectURIs {
		return meta.MCPOAuthClient{}, fmt.Errorf("client %q requires 1..%d redirect_uris", cid, maxDCRRedirectURIs)
	}
	validURIs := make([]string, 0, len(sc.RedirectURIs))
	for _, u := range sc.RedirectURIs {
		clean, err := validateMCPRedirectURI(u)
		if err != nil {
			return meta.MCPOAuthClient{}, fmt.Errorf("client %q redirect_uri %q: %w", cid, u, err)
		}
		validURIs = append(validURIs, clean)
	}
	name, err := validateOAuthClientName(sc.ClientName)
	if err != nil {
		return meta.MCPOAuthClient{}, fmt.Errorf("client %q client_name: %w", cid, err)
	}
	authMethod := strings.TrimSpace(sc.TokenEndpointAuthMethod)
	if authMethod == "" {
		if sc.ClientSecret != "" {
			authMethod = "client_secret_basic"
		} else {
			authMethod = "none"
		}
	}
	switch authMethod {
	case "none":
		if sc.ClientSecret != "" {
			return meta.MCPOAuthClient{}, fmt.Errorf("client %q with auth method none must not set client_secret", cid)
		}
	case "client_secret_basic", "client_secret_post":
		if sc.ClientSecret == "" {
			return meta.MCPOAuthClient{}, fmt.Errorf("client %q with auth method %s requires client_secret", cid, authMethod)
		}
	default:
		return meta.MCPOAuthClient{}, fmt.Errorf("client %q unsupported token_endpoint_auth_method %q", cid, authMethod)
	}
	secretHash := ""
	if sc.ClientSecret != "" {
		secretHash = meta.HashMCPOAuthValue(sc.ClientSecret)
	}
	return meta.MCPOAuthClient{
		ClientID:                cid,
		ClientName:              name,
		ClientSecretHash:        secretHash,
		TokenEndpointAuthMethod: authMethod,
		RedirectURIs:            validURIs,
	}, nil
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

	// Fail closed whenever ValidateMCPOAuthConfig detects an invalid mode,
	// issuer, origin, or static client definition.
	if err := ValidateMCPOAuthConfig(cfg, publicURL); err != nil {
		return &mcpOAuthRuntime{enabled: false}, origins, sem
	}

	tenantMode, _ := resolveMCPOAuthTenantMode(cfg.TenantMode)
	loginMode, _ := resolveMCPOAuthLoginMode(cfg.LoginMode)

	rawIssuer := strings.TrimSpace(cfg.Issuer)
	if rawIssuer == "" {
		rawIssuer = strings.TrimRight(strings.TrimSpace(publicURL), "/")
	}
	validIssuer := ""
	if normIssuer, err := validateMCPIssuerOrigin(rawIssuer, cfg.AllowInsecureHTTP); err == nil {
		validIssuer = normIssuer
		if normOrigin, err := normalizeOriginURL(normIssuer); err == nil {
			origins[normOrigin] = true
		}
	} else if normPub, err := normalizeOriginURL(strings.TrimRight(strings.TrimSpace(publicURL), "/")); err == nil {
		origins[normPub] = true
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
	maxDCR := cfg.MaxDynamicClients
	if maxDCR <= 0 {
		maxDCR = defaultMaxDCRClients
	}

	staticMap := make(map[string]meta.MCPOAuthClient, len(cfg.StaticClients))
	for _, sc := range cfg.StaticClients {
		if rec, err := normalizeStaticOAuthClient(sc); err == nil {
			staticMap[rec.ClientID] = rec
		}
	}

	rt := &mcpOAuthRuntime{
		enabled:           cfg.Enabled && validIssuer != "",
		issuer:            validIssuer,
		allowInsecureHTTP: cfg.AllowInsecureHTTP,
		tenantMode:        tenantMode,
		loginMode:         loginMode,
		allowDCR:          cfg.AllowDynamicClientRegistration,
		maxDCRClients:     maxDCR,
		dcrLimiter:        newMCPIPRateLimiter(cfg.DCRPerIPPerMinute),
		staticClients:     staticMap,
		oidc:              cfg.OIDC,
		accessTTL:         accessTTL,
		refreshTTL:        refreshTTL,
		codeTTL:           codeTTL,
	}
	return rt, origins, sem
}

func (s *Server) mcpIssuerOrigin() string {
	if s.mcpOAuth != nil && s.mcpOAuth.enabled && s.meta != nil && s.pool != nil && len(s.tokenSecret) > 0 {
		return s.mcpOAuth.issuer
	}
	return ""
}

func validateMCPIssuerOrigin(raw string, allowLoopbackHTTP bool) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed != raw || strings.HasSuffix(trimmed, "/") || strings.ContainsAny(trimmed, "?#") {
		return "", fmt.Errorf("issuer must be a bare origin without trailing slash, path, query, or fragment")
	}
	u, err := url.Parse(trimmed)
	if err != nil || u.Host == "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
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

func validateOAuthClientName(raw string) (string, error) {
	if !utf8.ValidString(raw) {
		return "", fmt.Errorf("client_name must be valid UTF-8")
	}
	name := strings.TrimSpace(raw)
	if len(name) > maxDCRClientNameBytes || utf8.RuneCountInString(name) > maxDCRClientNameRunes {
		return "", fmt.Errorf("client_name exceeds %d characters", maxDCRClientNameRunes)
	}
	for _, r := range name {
		if r < 0x20 || r == 0x7f || r == utf8.RuneError {
			return "", fmt.Errorf("client_name must not contain control or replacement characters")
		}
	}
	return name, nil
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

func clientRemoteIP(remoteAddr string) string {
	if host, _, err := net.SplitHostPort(remoteAddr); err == nil && host != "" {
		return host
	}
	return remoteAddr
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
	now := time.Now().UTC()
	if s.mcpOAuth.dcrLimiter != nil && !s.mcpOAuth.dcrLimiter.allow(clientRemoteIP(r.RemoteAddr), now) {
		writeOAuthError(w, http.StatusTooManyRequests, "temporarily_unavailable", "dynamic client registration rate limit exceeded")
		return
	}

	rawBody, err := io.ReadAll(io.LimitReader(r.Body, maxDCRBodyBytes+1))
	if err != nil || len(rawBody) > maxDCRBodyBytes || !utf8.Valid(rawBody) {
		writeOAuthError(w, http.StatusBadRequest, "invalid_client_metadata", "invalid, non-UTF-8, or oversized registration payload")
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
	clientName, err := validateOAuthClientName(req.ClientName)
	if err != nil {
		writeOAuthError(w, http.StatusBadRequest, "invalid_client_metadata", err.Error())
		return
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

	rec := &meta.MCPOAuthClient{
		ClientID:                clientID,
		ClientName:              clientName,
		ClientSecretHash:        secretHash,
		TokenEndpointAuthMethod: authMethod,
		RedirectURIs:            cleanURIs,
		CreatedAt:               now,
		UpdatedAt:               now,
	}
	if err := s.meta.InsertMCPOAuthClient(r.Context(), rec, s.mcpOAuth.maxDCRClients); err != nil {
		if errors.Is(err, meta.ErrMCPOAuthClientLimitReached) {
			writeOAuthError(w, http.StatusTooManyRequests, "temporarily_unavailable", "maximum registered client capacity reached")
			return
		}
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
