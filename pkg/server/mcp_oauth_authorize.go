package server

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/mem9-ai/drive9/pkg/meta"
	"github.com/mem9-ai/drive9/pkg/tenant"
	"github.com/mem9-ai/drive9/pkg/tenant/token"
)

const (
	mcpOAuthConsentCookie = "drive9_mcp_oauth_consent"
	mcpOIDCStateCookie    = "drive9_mcp_oidc_state"
	mcpOIDCSessionCookie  = "drive9_mcp_oidc_session"
	mcpOAuthCookiePath    = "/oauth"
	mcpOAuthConsentTTL    = 5 * time.Minute
	mcpOIDCStateTTL       = 10 * time.Minute
	mcpOIDCSessionTTL     = 10 * time.Minute
	mcpConsentSigSeed     = "drive9-mcp-oauth-consent:"
	mcpOIDCStateSigSeed   = "drive9-mcp-oidc-state:"
	mcpOIDCSessionSigSeed = "drive9-mcp-oidc-session:"
)

type mcpConsentState struct {
	CSRF          string `json:"csrf"`
	ClientID      string `json:"client_id"`
	RedirectURI   string `json:"redirect_uri"`
	CodeChallenge string `json:"code_challenge"`
	Scope         string `json:"scope"`
	Resource      string `json:"resource"`
	State         string `json:"state,omitempty"`
	OIDCIssuer    string `json:"oidc_issuer,omitempty"`
	OIDCSub       string `json:"oidc_sub,omitempty"`
	ExpiresUnix   int64  `json:"exp"`
}

type mcpOIDCLoginState struct {
	State       string `json:"state"`
	Nonce       string `json:"nonce"`
	ReturnTo    string `json:"return_to"`
	ExpiresUnix int64  `json:"exp"`
}

type mcpOIDCSessionState struct {
	Issuer      string `json:"iss"`
	Subject     string `json:"sub"`
	Display     string `json:"display,omitempty"`
	ExpiresUnix int64  `json:"exp"`
}

var mcpConsentHTMLTemplate = template.Must(template.New("mcp_consent").Parse(`<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>TiDB Cloud Filesystem — Authorize MCP Access</title>
<style>
  body { margin:0; padding:24px; background:#0a0908; color:#ede8e0; font-family:ui-sans-serif,system-ui,-apple-system,sans-serif; display:flex; justify-content:center; align-items:center; min-height:100vh; }
  .card { width:min(560px,100%); background:#131210; border:1px solid #26231f; border-radius:12px; padding:28px; box-sizing:border-box; }
  h1 { font-size:22px; margin:0 0 8px; }
  p { color:#9c968e; font-size:14px; line-height:1.5; margin:0 0 18px; }
  .meta { background:#0a0908; border:1px solid #26231f; border-radius:8px; padding:12px 14px; margin-bottom:18px; font-size:13px; color:#c8c2b8; word-break:break-all; }
  label { display:block; font-size:12px; font-weight:600; color:#b5afa6; margin:12px 0 6px; }
  input[type=text], input[type=password], select { width:100%; box-sizing:border-box; padding:10px 12px; border-radius:8px; border:1px solid #2f2b26; background:#0a0908; color:#ede8e0; font-family:ui-monospace,monospace; font-size:13px; }
  .btn { display:inline-block; width:100%; margin-top:18px; padding:11px 16px; border:none; border-radius:8px; background:#8dd88d; color:#0a0908; font-weight:600; font-size:14px; cursor:pointer; text-align:center; text-decoration:none; box-sizing:border-box; }
  .btn-secondary { background:#22201d; color:#ede8e0; border:1px solid #35312b; margin-top:10px; }
  .divider { text-align:center; color:#6e6962; font-size:12px; margin:18px 0 6px; }
</style>
</head>
<body>
<div class="card">
  <h1>Connect TiDB Cloud Filesystem</h1>
  <p>Allow <strong>{{.ClientDisplay}}</strong> to access files over MCP?</p>
  <div class="meta">
    <div><strong>Callback:</strong> {{.RedirectHost}}</div>
    <div><strong>Requested scope:</strong> {{.Scope}}</div>
  </div>
  {{if .AllowOIDC}}
    {{if .OIDCSubject}}
    <form method="post" action="/oauth/authorize">
      <input type="hidden" name="csrf" value="{{.CSRF}}">
      <input type="hidden" name="auth_source" value="oidc_managed">
      <div class="meta">Signed in via SSO as <strong>{{.OIDCDisplay}}</strong></div>
      <label for="oidc_prefix">Workspace directory prefix</label>
      <input id="oidc_prefix" type="text" name="fs_prefix" value="/">
      {{if .ForceReadOnly}}
      <input type="hidden" name="access_mode" value="ro">
      {{else}}
      <label for="oidc_mode">Access level</label>
      <select id="oidc_mode" name="access_mode">
        <option value="rw">Read, write, search &amp; delete</option>
        <option value="ro">Read &amp; search only</option>
      </select>
      {{end}}
      <button class="btn" type="submit">Authorize Managed Workspace</button>
    </form>
    {{else}}
    <a class="btn btn-secondary" href="{{.OIDCLoginURL}}">Sign in with Single Sign-On</a>
    {{end}}
  {{end}}
  {{if and .AllowOIDC .AllowAPIKey}}<div class="divider">or connect an existing filesystem API key</div>{{end}}
  {{if .AllowAPIKey}}
  <form method="post" action="/oauth/authorize">
    <input type="hidden" name="csrf" value="{{.CSRF}}">
    <input type="hidden" name="auth_source" value="api_key">
    <label for="api_key">TiDB Cloud Filesystem API Key</label>
    <input id="api_key" type="password" name="api_key" required autocomplete="off" placeholder="Paste owner or fs_scoped API key">
    <label for="key_prefix">Workspace directory prefix</label>
    <input id="key_prefix" type="text" name="fs_prefix" value="/">
    {{if .ForceReadOnly}}
    <input type="hidden" name="access_mode" value="ro">
    {{else}}
    <label for="key_mode">Access level</label>
    <select id="key_mode" name="access_mode">
      <option value="rw">Read, write, search &amp; delete</option>
      <option value="ro">Read &amp; search only</option>
    </select>
    {{end}}
    <button class="btn" type="submit">Authorize Access</button>
  </form>
  {{end}}
</div>
</body>
</html>`))

func (s *Server) handleOAuthAuthorize(w http.ResponseWriter, r *http.Request) {
	setOAuthNoStoreHeaders(w)
	if !s.ensureMCPOAuthEnabled(w) {
		return
	}
	switch r.Method {
	case http.MethodGet:
		s.handleOAuthAuthorizeGet(w, r)
	case http.MethodPost:
		s.handleOAuthAuthorizePost(w, r)
	default:
		w.Header().Set("Allow", "GET, POST")
		errJSON(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

func (s *Server) handleOAuthAuthorizeGet(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	clientID := strings.TrimSpace(q.Get("client_id"))
	redirectURI := q.Get("redirect_uri")

	// Validate client_id and exact redirect_uri BEFORE any redirect so an
	// invalid request can never turn /oauth/authorize into an open redirector.
	clientRec, ok := s.verifyClientAndRedirectURI(r.Context(), clientID, redirectURI)
	if !ok {
		writeOAuthError(w, http.StatusBadRequest, "invalid_request", "unknown client_id or unregistered redirect_uri")
		return
	}

	state := q.Get("state")
	if len(state) > 512 {
		writeOAuthError(w, http.StatusBadRequest, "invalid_request", "state exceeds 512 bytes")
		return
	}
	if q.Get("response_type") != "code" {
		s.redirectOAuthAuthorizeError(w, r, redirectURI, state, "unsupported_response_type")
		return
	}
	if q.Get("code_challenge_method") != "S256" || !isValidPKCEChallenge(q.Get("code_challenge")) {
		s.redirectOAuthAuthorizeError(w, r, redirectURI, state, "invalid_request")
		return
	}
	scope := strings.TrimSpace(q.Get("scope"))
	if scope == "" {
		scope = "files"
	}
	if scope != "files" && scope != "files:read" {
		s.redirectOAuthAuthorizeError(w, r, redirectURI, state, "invalid_scope")
		return
	}
	resource, _, resOK := s.extractAndValidateMCPResourceValues(q["resource"])
	if !resOK {
		s.redirectOAuthAuthorizeError(w, r, redirectURI, state, "invalid_target")
		return
	}

	allowAPIKey := s.mcpOAuth.tenantMode != MCPOAuthTenantModeManagedPool && s.mcpOAuth.loginMode != MCPOAuthLoginModeTIDBOIDC
	allowOIDC := s.mcpOAuth.oidc != nil && s.mcpOAuth.tenantMode != MCPOAuthTenantModeBYOOnly && s.mcpOAuth.loginMode != MCPOAuthLoginModeAPIKeyOnly
	if !allowAPIKey && !allowOIDC {
		writeOAuthError(w, http.StatusServiceUnavailable, "temporarily_unavailable", "no compatible login method is configured for this server")
		return
	}

	var oidcSess *mcpOIDCSessionState
	if allowOIDC {
		if c, err := r.Cookie(mcpOIDCSessionCookie); err == nil {
			var parsed mcpOIDCSessionState
			if s.verifySignedOAuthCookie(mcpOIDCSessionSigSeed, c, &parsed) && time.Now().Unix() <= parsed.ExpiresUnix {
				oidcSess = &parsed
			}
		}
	}

	csrfNonce, err := randomURLSafeToken(32)
	if err != nil {
		writeOAuthError(w, http.StatusInternalServerError, "server_error", "failed to initialize consent session")
		return
	}
	consent := mcpConsentState{
		CSRF:          csrfNonce,
		ClientID:      clientRec.ClientID,
		RedirectURI:   redirectURI,
		CodeChallenge: q.Get("code_challenge"),
		Scope:         scope,
		Resource:      resource,
		State:         state,
		ExpiresUnix:   time.Now().Add(mcpOAuthConsentTTL).Unix(),
	}
	oidcDisplay := ""
	if oidcSess != nil {
		consent.OIDCIssuer = oidcSess.Issuer
		consent.OIDCSub = oidcSess.Subject
		oidcDisplay = oidcSess.Display
		if oidcDisplay == "" {
			oidcDisplay = oidcSess.Subject
		}
	}
	cookieVal, err := s.signOAuthCookie(mcpConsentSigSeed, consent)
	if err != nil {
		writeOAuthError(w, http.StatusInternalServerError, "server_error", "failed to sign consent session")
		return
	}
	http.SetCookie(w, &http.Cookie{
		Name:     mcpOAuthConsentCookie,
		Value:    cookieVal,
		Path:     mcpOAuthCookiePath,
		MaxAge:   int(mcpOAuthConsentTTL.Seconds()),
		HttpOnly: true,
		Secure:   slockOAuthCookieSecure(r, s.mcpOAuth.issuer),
		SameSite: http.SameSiteLaxMode,
	})

	parsedRedir, _ := url.Parse(redirectURI)
	redirHost := redirectURI
	if parsedRedir != nil {
		redirHost = parsedRedir.Scheme + "://" + parsedRedir.Host
	}
	clientDisplay := clientRec.ClientName
	if clientDisplay == "" {
		clientDisplay = clientRec.ClientID
	}
	oidcLoginURL := "/oauth/oidc/login?return_to=" + url.QueryEscape(r.URL.RequestURI())

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_ = mcpConsentHTMLTemplate.Execute(w, struct {
		ClientDisplay string
		RedirectHost  string
		Scope         string
		CSRF          string
		AllowAPIKey   bool
		AllowOIDC     bool
		OIDCSubject   string
		OIDCDisplay   string
		OIDCLoginURL  string
		ForceReadOnly bool
	}{
		ClientDisplay: clientDisplay,
		RedirectHost:  redirHost,
		Scope:         scope,
		CSRF:          csrfNonce,
		AllowAPIKey:   allowAPIKey,
		AllowOIDC:     allowOIDC,
		OIDCSubject:   consent.OIDCSub,
		OIDCDisplay:   oidcDisplay,
		OIDCLoginURL:  oidcLoginURL,
		ForceReadOnly: scope == "files:read",
	})
}

func (s *Server) handleOAuthAuthorizePost(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxOAuthFormBodyBytes)
	if err := r.ParseForm(); err != nil {
		writeOAuthError(w, http.StatusBadRequest, "invalid_request", "malformed consent form")
		return
	}

	cookie, _ := r.Cookie(mcpOAuthConsentCookie)
	s.clearOAuthCookie(w, r, mcpOAuthConsentCookie)

	var consent mcpConsentState
	if !s.verifySignedOAuthCookie(mcpConsentSigSeed, cookie, &consent) || time.Now().Unix() > consent.ExpiresUnix {
		writeOAuthError(w, http.StatusForbidden, "access_denied", "consent session missing or expired")
		return
	}
	formCSRF := r.PostForm.Get("csrf")
	if formCSRF == "" || !hmac.Equal([]byte(formCSRF), []byte(consent.CSRF)) {
		writeOAuthError(w, http.StatusForbidden, "access_denied", "invalid CSRF token")
		return
	}

	if _, ok := s.verifyClientAndRedirectURI(r.Context(), consent.ClientID, consent.RedirectURI); !ok {
		writeOAuthError(w, http.StatusBadRequest, "invalid_request", "client registration is no longer valid")
		return
	}

	rawPrefix := strings.TrimSpace(r.PostForm.Get("fs_prefix"))
	if rawPrefix == "" {
		rawPrefix = "/"
	}
	fsPrefix, err := normalizeFSAuthorizationPath(rawPrefix)
	if err != nil {
		writeOAuthError(w, http.StatusBadRequest, "invalid_request", "invalid workspace directory prefix")
		return
	}

	readOnly := consent.Scope == "files:read" || r.PostForm.Get("access_mode") == "ro"
	effectiveScope := "files"
	fsOps := "read,list,search,write,delete"
	requiredOps := []FSOp{FSOpRead, FSOpList, FSOpSearch, FSOpWrite, FSOpDelete}
	if readOnly {
		effectiveScope = "files:read"
		fsOps = "read,list,search"
		requiredOps = []FSOp{FSOpRead, FSOpList, FSOpSearch}
	}

	authSource := r.PostForm.Get("auth_source")
	var (
		tenantID     string
		subjectKey   string
		maxExpiresAt *time.Time
	)

	switch authSource {
	case "api_key":
		if s.mcpOAuth.tenantMode == MCPOAuthTenantModeManagedPool || s.mcpOAuth.loginMode == MCPOAuthLoginModeTIDBOIDC {
			writeOAuthError(w, http.StatusForbidden, "access_denied", "API key authorization is disabled")
			return
		}
		rawKey := strings.TrimSpace(r.PostForm.Get("api_key"))
		parentScope, parentExp, authErr := s.verifySubmittedAPIKeyForOAuth(r.Context(), rawKey)
		if authErr != nil {
			writeOAuthError(w, http.StatusUnauthorized, "access_denied", "invalid, inactive, or non-delegable API key")
			return
		}
		// Prevent privilege escalation: a scoped API key cannot mint an OAuth
		// grant outside its own path prefix or permitted operations.
		if parentScope.IsScoped {
			for _, op := range requiredOps {
				if err := parentScope.AuthorizeFS(op, fsPrefix); err != nil {
					writeOAuthError(w, http.StatusForbidden, "access_denied", "API key does not grant requested path or permissions")
					return
				}
			}
		}
		tenantID = parentScope.TenantID
		subjectKey = meta.MCPOAuthAPIKeySubjectPrefix + parentScope.APIKeyID
		maxExpiresAt = parentExp

	case "oidc_managed":
		if s.mcpOAuth.oidc == nil || s.mcpOAuth.tenantMode == MCPOAuthTenantModeBYOOnly || s.mcpOAuth.loginMode == MCPOAuthLoginModeAPIKeyOnly {
			writeOAuthError(w, http.StatusForbidden, "access_denied", "managed OIDC provisioning is disabled")
			return
		}
		sessCookie, _ := r.Cookie(mcpOIDCSessionCookie)
		var sess mcpOIDCSessionState
		if !s.verifySignedOAuthCookie(mcpOIDCSessionSigSeed, sessCookie, &sess) ||
			time.Now().Unix() > sess.ExpiresUnix ||
			sess.Issuer == "" || sess.Subject == "" ||
			sess.Issuer != consent.OIDCIssuer || sess.Subject != consent.OIDCSub {
			writeOAuthError(w, http.StatusUnauthorized, "access_denied", "OIDC session missing or expired")
			return
		}
		tid, subKey, provErr := s.provisionOrReuseMCPOIDCTenant(r.Context(), sess)
		if provErr != nil {
			var pe *provisionTenantError
			if errors.As(provErr, &pe) {
				errJSON(w, pe.status, pe.message)
				return
			}
			writeOAuthError(w, http.StatusServiceUnavailable, "temporarily_unavailable", "managed workspace is still provisioning; please retry")
			return
		}
		tenantID = tid
		subjectKey = subKey

	default:
		writeOAuthError(w, http.StatusBadRequest, "invalid_request", "unsupported auth_source")
		return
	}

	rawCode, err := randomURLSafeToken(32)
	if err != nil {
		writeOAuthError(w, http.StatusInternalServerError, "server_error", "failed to generate authorization code")
		return
	}
	now := time.Now().UTC()
	codeRec := &meta.MCPOAuthCode{
		CodeHash:      meta.HashMCPOAuthValue(rawCode),
		ClientID:      consent.ClientID,
		RedirectURI:   consent.RedirectURI,
		TenantID:      tenantID,
		SubjectKey:    subjectKey,
		Scope:         effectiveScope,
		FSPrefix:      fsPrefix,
		FSOps:         fsOps,
		RootPrefix:    fsPrefix,
		CodeChallenge: consent.CodeChallenge,
		Resource:      consent.Resource,
		FamilyID:      token.NewID(),
		MaxExpiresAt:  maxExpiresAt,
		ExpiresAt:     now.Add(s.mcpOAuth.codeTTL),
		CreatedAt:     now,
	}
	if err := s.meta.InsertMCPOAuthCode(r.Context(), codeRec); err != nil {
		writeOAuthError(w, http.StatusInternalServerError, "server_error", "failed to persist authorization code")
		return
	}

	target := appendURLQueryParam(consent.RedirectURI, "code", rawCode)
	if consent.State != "" {
		target = appendURLQueryParam(target, "state", consent.State)
	}
	http.Redirect(w, r, target, http.StatusSeeOther)
}

func (s *Server) handleMCPOIDCLogin(w http.ResponseWriter, r *http.Request) {
	setOAuthNoStoreHeaders(w)
	if !s.ensureMCPOAuthEnabled(w) || s.mcpOAuth.oidc == nil {
		errJSON(w, http.StatusNotFound, "MCP OIDC login is not enabled")
		return
	}
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		errJSON(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	returnTo := strings.TrimSpace(r.URL.Query().Get("return_to"))
	if !isSafeLocalAuthorizeReturnPath(returnTo) {
		writeOAuthError(w, http.StatusBadRequest, "invalid_request", "invalid return_to path")
		return
	}
	stateTok, err := randomURLSafeToken(24)
	if err != nil {
		writeOAuthError(w, http.StatusInternalServerError, "server_error", "failed to generate state")
		return
	}
	nonceTok, err := randomURLSafeToken(24)
	if err != nil {
		writeOAuthError(w, http.StatusInternalServerError, "server_error", "failed to generate nonce")
		return
	}
	loginState := mcpOIDCLoginState{
		State:       stateTok,
		Nonce:       nonceTok,
		ReturnTo:    returnTo,
		ExpiresUnix: time.Now().Add(mcpOIDCStateTTL).Unix(),
	}
	cookieVal, err := s.signOAuthCookie(mcpOIDCStateSigSeed, loginState)
	if err != nil {
		writeOAuthError(w, http.StatusInternalServerError, "server_error", "failed to sign state")
		return
	}
	http.SetCookie(w, &http.Cookie{
		Name:     mcpOIDCStateCookie,
		Value:    cookieVal,
		Path:     mcpOAuthCookiePath,
		MaxAge:   int(mcpOIDCStateTTL.Seconds()),
		HttpOnly: true,
		Secure:   slockOAuthCookieSecure(r, s.mcpOAuth.issuer),
		SameSite: http.SameSiteLaxMode,
	})
	http.Redirect(w, r, s.mcpOAuth.oidc.AuthorizationURL(stateTok, nonceTok), http.StatusFound)
}

func (s *Server) handleMCPOIDCCallback(w http.ResponseWriter, r *http.Request) {
	setOAuthNoStoreHeaders(w)
	if !s.ensureMCPOAuthEnabled(w) || s.mcpOAuth.oidc == nil {
		errJSON(w, http.StatusNotFound, "MCP OIDC login is not enabled")
		return
	}
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		errJSON(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	cookie, _ := r.Cookie(mcpOIDCStateCookie)
	s.clearOAuthCookie(w, r, mcpOIDCStateCookie)

	var st mcpOIDCLoginState
	if !s.verifySignedOAuthCookie(mcpOIDCStateSigSeed, cookie, &st) || time.Now().Unix() > st.ExpiresUnix {
		writeOAuthError(w, http.StatusUnauthorized, "access_denied", "OIDC login state missing or expired")
		return
	}
	qState := r.URL.Query().Get("state")
	if qState == "" || !hmac.Equal([]byte(qState), []byte(st.State)) {
		writeOAuthError(w, http.StatusBadRequest, "invalid_request", "OIDC state mismatch")
		return
	}
	code := strings.TrimSpace(r.URL.Query().Get("code"))
	if code == "" {
		writeOAuthError(w, http.StatusBadRequest, "invalid_request", "missing authorization code")
		return
	}
	principal, err := s.mcpOAuth.oidc.ExchangeAndVerify(r.Context(), code, st.Nonce)
	if err != nil || principal == nil || principal.Issuer == "" || principal.Subject == "" ||
		hasASCIIControl(principal.Issuer) || hasASCIIControl(principal.Subject) {
		writeOAuthError(w, http.StatusBadGateway, "access_denied", "OIDC authentication failed")
		return
	}

	display := strings.TrimSpace(principal.Email)
	if display == "" {
		display = strings.TrimSpace(principal.Name)
	}
	if display == "" {
		display = principal.Subject
	}
	// Preserve principal.Issuer and principal.Subject verbatim without TrimSpace
	// so distinct OIDC opaque identifiers never collide.
	sess := mcpOIDCSessionState{
		Issuer:      principal.Issuer,
		Subject:     principal.Subject,
		Display:     display,
		ExpiresUnix: time.Now().Add(mcpOIDCSessionTTL).Unix(),
	}
	sessVal, err := s.signOAuthCookie(mcpOIDCSessionSigSeed, sess)
	if err != nil {
		writeOAuthError(w, http.StatusInternalServerError, "server_error", "failed to create OIDC session")
		return
	}
	http.SetCookie(w, &http.Cookie{
		Name:     mcpOIDCSessionCookie,
		Value:    sessVal,
		Path:     mcpOAuthCookiePath,
		MaxAge:   int(mcpOIDCSessionTTL.Seconds()),
		HttpOnly: true,
		Secure:   slockOAuthCookieSecure(r, s.mcpOAuth.issuer),
		SameSite: http.SameSiteLaxMode,
	})
	http.Redirect(w, r, st.ReturnTo, http.StatusFound)
}

func isSafeLocalAuthorizeReturnPath(raw string) bool {
	return strings.HasPrefix(raw, "/oauth/authorize?") && !strings.HasPrefix(raw, "//") && !strings.ContainsAny(raw, "\r\n\\")
}

func (s *Server) verifyClientAndRedirectURI(ctx context.Context, clientID, redirectURI string) (*meta.MCPOAuthClient, bool) {
	if clientID == "" || redirectURI == "" {
		return nil, false
	}
	client, err := s.lookupMCPOAuthClient(ctx, clientID)
	if err != nil || client == nil {
		return nil, false
	}
	for _, registered := range client.RedirectURIs {
		if subtle.ConstantTimeCompare([]byte(registered), []byte(redirectURI)) == 1 && len(registered) == len(redirectURI) {
			return client, true
		}
	}
	return nil, false
}

func (s *Server) redirectOAuthAuthorizeError(w http.ResponseWriter, r *http.Request, redirectURI, state, errCode string) {
	target := appendURLQueryParam(redirectURI, "error", errCode)
	if state != "" {
		target = appendURLQueryParam(target, "state", state)
	}
	http.Redirect(w, r, target, http.StatusFound)
}

func hasASCIIControl(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] == 0x7f {
			return true
		}
	}
	return false
}

func (s *Server) verifySubmittedAPIKeyForOAuth(ctx context.Context, rawKey string) (*TenantScope, *time.Time, error) {
	if rawKey == "" {
		return nil, nil, errors.New("empty api key")
	}
	hash := token.HashToken(rawKey)
	resolved, err := s.meta.ResolveByAPIKeyHash(ctx, hash)
	if err != nil {
		return nil, nil, err
	}
	if subtle.ConstantTimeCompare([]byte(hash), []byte(resolved.APIKey.JWTHash)) != 1 {
		return nil, nil, errors.New("hash mismatch")
	}
	if resolved.APIKey.Status != meta.APIKeyActive {
		return nil, nil, errors.New("inactive api key")
	}
	// Critical boundary: an OAuth-minted access token must never be re-submitted
	// to /oauth/authorize to mint an independent refresh-token grant family that
	// survives revocation or outlives the original OAuth grant.
	if resolved.APIKey.IssuedByProvider == meta.MCPOAuthIssuerProvider {
		return nil, nil, errors.New("oauth access token cannot authorize new grants")
	}
	plain, err := poolDecryptToken(ctx, s.pool, resolved.APIKey.JWTCiphertext)
	if err != nil || subtle.ConstantTimeCompare([]byte(rawKey), plain) != 1 {
		return nil, nil, errors.New("ciphertext mismatch")
	}
	claims, err := token.ParseAndVerifyToken(s.tokenSecret, rawKey)
	if err != nil || claims.TenantID != resolved.Tenant.ID || claims.TokenVersion != resolved.APIKey.TokenVersion {
		return nil, nil, errors.New("invalid token claims")
	}
	if resolved.Tenant.Status != meta.TenantActive {
		return nil, nil, errors.New("tenant is not active")
	}
	var parentExpires *time.Time
	if claims.ExpiresAt > 0 {
		exp := time.Unix(claims.ExpiresAt, 0).UTC()
		if exp.Unix() <= time.Now().UTC().Unix() {
			return nil, nil, errors.New("api key is expired")
		}
		parentExpires = &exp
	}

	scopeKind := resolved.APIKey.ScopeKind
	if scopeKind == "" {
		scopeKind = meta.APIKeyScopeKindOwner
	}
	out := &TenantScope{
		TenantID:  resolved.Tenant.ID,
		APIKeyID:  resolved.APIKey.ID,
		ScopeKind: scopeKind,
	}
	switch scopeKind {
	case meta.APIKeyScopeKindOwner:
		return out, parentExpires, nil
	case meta.APIKeyScopeKindFS:
		rows, err := s.meta.ListAPIKeyFSScopes(ctx, resolved.Tenant.ID, resolved.APIKey.ID)
		if err != nil {
			return nil, nil, err
		}
		scopes, err := fsScopesFromMeta(rows)
		if err != nil {
			return nil, nil, err
		}
		out.IsScoped = true
		out.FSScopes = scopes
		return out, parentExpires, nil
	default:
		return nil, nil, errors.New("unsupported scope kind")
	}
}

func (s *Server) provisionOrReuseMCPOIDCTenant(ctx context.Context, sess mcpOIDCSessionState) (tenantID, subjectKey string, err error) {
	if err := s.ensureSlockProvisioningEnabled(); err != nil {
		return "", "", newProvisionTenantError(http.StatusServiceUnavailable, "managed provisioning is not enabled", err)
	}
	subjectKey = base64.RawURLEncoding.EncodeToString([]byte(sess.Issuer)) + "." +
		base64.RawURLEncoding.EncodeToString([]byte(sess.Subject))
	metadata, err := json.Marshal(map[string]string{
		"issuer":  sess.Issuer,
		"sub":     sess.Subject,
		"display": sess.Display,
	})
	if err != nil {
		return "", "", err
	}
	if vErr := validateExternalIdentityPayload(subjectKey, metadata); vErr != nil {
		return "", "", vErr
	}
	source := apiKeyIssueSource{Provider: mcpOIDCExternalProvider, SubjectKey: subjectKey, MetadataJSON: metadata}

	err = s.meta.WithExternalBindingLock(ctx, mcpOIDCExternalProvider, subjectKey, func(lockCtx context.Context) error {
		binding, getErr := s.meta.GetExternalBinding(lockCtx, mcpOIDCExternalProvider, subjectKey)
		if errors.Is(getErr, meta.ErrNotFound) {
			// Crash-recovery path: if a prior run provisioned the tenant and owner
			// API key (tagged with APIKeySource) before external_bindings was
			// persisted, repair the binding and reuse that tenant instead of
			// provisioning a duplicate workspace.
			orphanTenantID, findErr := s.meta.FindTenantByIssuedKeySource(lockCtx, mcpOIDCExternalProvider, subjectKey)
			if findErr != nil && !errors.Is(findErr, meta.ErrNotFound) {
				return findErr
			}
			if findErr == nil && orphanTenantID != "" {
				now := time.Now().UTC()
				repaired := &meta.ExternalBinding{
					Provider:     mcpOIDCExternalProvider,
					SubjectKey:   subjectKey,
					TenantID:     orphanTenantID,
					MetadataJSON: metadata,
					CreatedAt:    now,
					UpdatedAt:    now,
				}
				if insErr := s.meta.InsertExternalBinding(lockCtx, repaired); insErr != nil {
					return insErr
				}
				binding = repaired
				getErr = nil
			}
		}

		reservedTenantID := ""
		alreadyBound := false
		if getErr == nil {
			t, tErr := s.meta.GetTenant(lockCtx, binding.TenantID)
			if tErr == nil {
				switch t.Status {
				case meta.TenantActive:
					tenantID = t.ID
					return nil
				case meta.TenantProvisioning:
					if err := s.ensureMCPOIDCRecoveredTenantMetadata(lockCtx, t.ID, source); err != nil {
						return err
					}
					if t.DBHost != "" && len(t.DBPasswordCipher) > 0 {
						s.startTenantSchemaInitResume(lockCtx, *t)
					}
					if waitedID, ready := s.waitTenantReady(lockCtx, t.ID, 8*time.Second); ready {
						tenantID = waitedID
						return nil
					}
					return fmt.Errorf("tenant %s still provisioning", t.ID)
				case meta.TenantPending:
					// If cluster connection metadata was already persisted before a
					// crash (between UpdateTenantConnection and UpdateTenantStatus),
					// ensure quota/owner-key metadata is present, promote to
					// provisioning, and resume schema initialization.
					if pendingTenantConnectionReady(*t) {
						if err := s.ensureMCPOIDCRecoveredTenantMetadata(lockCtx, t.ID, source); err != nil {
							return err
						}
						promoted, pErr := s.meta.UpdateTenantStatusIf(lockCtx, t.ID, meta.TenantPending, meta.TenantProvisioning)
						if pErr != nil {
							return pErr
						}
						if promoted {
							t.Status = meta.TenantProvisioning
							s.startTenantSchemaInitResume(lockCtx, *t)
						} else {
							reloaded, rErr := s.meta.GetTenant(lockCtx, t.ID)
							if rErr != nil {
								return rErr
							}
							if reloaded.Status == meta.TenantActive {
								tenantID = reloaded.ID
								return nil
							}
							if reloaded.Status != meta.TenantProvisioning {
								return fmt.Errorf("tenant %s transitioned to %s during promotion", t.ID, reloaded.Status)
							}
							s.startTenantSchemaInitResume(lockCtx, *reloaded)
						}
						if waitedID, ready := s.waitTenantReady(lockCtx, t.ID, 8*time.Second); ready {
							tenantID = waitedID
							return nil
						}
						return fmt.Errorf("tenant %s still provisioning", t.ID)
					}
					if !isStalePendingTenant(time.Now().UTC(), *t) {
						if waitedID, ready := s.waitTenantReady(lockCtx, t.ID, 2*time.Second); ready {
							tenantID = waitedID
							return nil
						}
						return fmt.Errorf("tenant %s still pending", t.ID)
					}
					if cleanErr := s.cleanupBoundStaleMCPOIDCTenant(lockCtx, t); cleanErr != nil {
						return cleanErr
					}
					if delErr := s.meta.DeleteExternalBinding(lockCtx, mcpOIDCExternalProvider, subjectKey); delErr != nil && !errors.Is(delErr, meta.ErrNotFound) {
						return delErr
					}
				case meta.TenantFailed, meta.TenantDeleted:
					if t.Status == meta.TenantFailed && mcpTenantHasClusterReference(t) {
						if cleanErr := s.cleanupBoundStaleMCPOIDCTenant(lockCtx, t); cleanErr != nil {
							return cleanErr
						}
					}
					if delErr := s.meta.DeleteExternalBinding(lockCtx, mcpOIDCExternalProvider, subjectKey); delErr != nil && !errors.Is(delErr, meta.ErrNotFound) {
						return delErr
					}
				default:
					return newProvisionTenantError(http.StatusForbidden, "bound workspace is unavailable", nil)
				}
			} else if errors.Is(tErr, meta.ErrNotFound) {
				// Write-ahead reservation exists and InsertTenant never ran before
				// the prior process exited; reuse the reserved tenant_id directly.
				reservedTenantID = binding.TenantID
				alreadyBound = true
			} else {
				return tErr
			}
		} else if !errors.Is(getErr, meta.ErrNotFound) {
			return getErr
		}

		// Write-ahead external_binding reservation BEFORE provisionTenant so a
		// process exit at any point after cluster creation remains durably bound
		// to this exact tenant_id on retry.
		if !alreadyBound {
			reservedTenantID = token.NewID()
			now := time.Now().UTC()
			if insErr := s.meta.InsertExternalBinding(lockCtx, &meta.ExternalBinding{
				Provider:     mcpOIDCExternalProvider,
				SubjectKey:   subjectKey,
				TenantID:     reservedTenantID,
				MetadataJSON: metadata,
				CreatedAt:    now,
				UpdatedAt:    now,
			}); insErr != nil {
				return insErr
			}
		}

		res, provErr := s.provisionTenant(lockCtx, provisionTenantOptions{
			TenantID:     reservedTenantID,
			KeyName:      "mcp-oidc",
			TokenVersion: 1,
			APIKeySource: source,
		})
		if provErr != nil {
			if tCheck, gErr := s.meta.GetTenant(context.Background(), reservedTenantID); errors.Is(gErr, meta.ErrNotFound) ||
				(gErr == nil && (tCheck.Status == meta.TenantFailed || tCheck.Status == meta.TenantDeleted) && !mcpTenantHasClusterReference(tCheck)) {
				_ = s.meta.DeleteExternalBinding(context.Background(), mcpOIDCExternalProvider, subjectKey)
			}
			return provErr
		}
		s.startProvisionedTenantSchemaInit(lockCtx, res)
		if res.Status == meta.TenantActive {
			tenantID = res.TenantID
			return nil
		}
		if waitedID, ready := s.waitTenantReady(lockCtx, res.TenantID, 8*time.Second); ready {
			tenantID = waitedID
			return nil
		}
		return fmt.Errorf("tenant %s still provisioning", res.TenantID)
	})
	if err != nil {
		return "", "", err
	}
	return tenantID, subjectKey, nil
}

func mcpTenantHasClusterReference(t *meta.Tenant) bool {
	if t == nil {
		return false
	}
	return strings.TrimSpace(t.ClusterID) != "" ||
		strings.TrimSpace(t.DBHost) != "" ||
		strings.TrimSpace(t.DBName) != ""
}

func (s *Server) ensureMCPOIDCRecoveredTenantMetadata(ctx context.Context, tenantID string, source apiKeyIssueSource) error {
	if qCfg, qErr := s.meta.GetQuotaConfig(ctx, tenantID); qErr != nil {
		return qErr
	} else if qCfg.CreatedAt.IsZero() {
		if sErr := s.meta.SetQuotaConfigPatch(ctx, tenantID, meta.QuotaConfigPatch{}); sErr != nil {
			return sErr
		}
	}
	if _, kErr := s.meta.GetActiveAPIKeyByIssuer(ctx, tenantID, source.Provider, source.SubjectKey); errors.Is(kErr, meta.ErrNotFound) {
		if _, _, iErr := s.issueOwnerAPIKey(ctx, tenantID, "mcp-oidc", 1, source); iErr != nil {
			return iErr
		}
	} else if kErr != nil {
		return kErr
	}
	return nil
}

// cleanupBoundStaleMCPOIDCTenant synchronously deprovisions any persisted
// cluster reference on a stale pending or failed tenant BEFORE allowing the
// caller to delete external_bindings or reprovision. If credentials are missing
// or deprovision fails, the binding is preserved so the orphaned resource stays
// auditable and no duplicate cluster is created.
func (s *Server) cleanupBoundStaleMCPOIDCTenant(ctx context.Context, t *meta.Tenant) error {
	if t == nil {
		return nil
	}
	if mcpTenantHasClusterReference(t) {
		expiredZero := t.Provider == tenant.ProviderTiDBZero &&
			t.ClaimExpiresAt != nil &&
			!t.ClaimExpiresAt.After(time.Now().UTC())
		if !expiredZero {
			var credReq tenant.CredentialProvisionRequest
			if tenant.UsesTiDBCloudNativeCredentials(t.Provider) {
				defaultCred := resolveDefaultCredentials(s.provisioner, t.Provider)
				if defaultCred == nil {
					return newProvisionTenantError(
						http.StatusServiceUnavailable,
						"interrupted workspace cleanup requires provider credentials before retry",
						fmt.Errorf("missing credentials to deprovision cluster %s for tenant %s", t.ClusterID, t.ID),
					)
				}
				credReq = *defaultCred
			}
			if err := s.deprovisionTenantCluster(ctx, t, credReq); err != nil && !errors.Is(err, meta.ErrNotFound) {
				return newProvisionTenantError(
					http.StatusServiceUnavailable,
					"interrupted workspace cleanup is incomplete; please retry later",
					err,
				)
			}
		}
		if err := s.meta.ClearTenantProvisionMetadata(ctx, t.ID); err != nil {
			return err
		}
	}
	s.releaseFreeTenantReservation(ctx, t.ID, t.Provider)
	if t.Status == meta.TenantPending {
		if _, err := s.meta.UpdateTenantStatusIf(ctx, t.ID, meta.TenantPending, meta.TenantFailed); err != nil {
			return err
		}
	}
	return nil
}

func (s *Server) waitTenantReady(ctx context.Context, tenantID string, maxWait time.Duration) (string, bool) {
	deadline := time.Now().Add(maxWait)
	for {
		t, err := s.meta.GetTenant(ctx, tenantID)
		if err == nil && t.Status == meta.TenantActive {
			return tenantID, true
		}
		if time.Now().After(deadline) {
			return "", false
		}
		select {
		case <-ctx.Done():
			return "", false
		case <-time.After(150 * time.Millisecond):
		}
	}
}

func (s *Server) signOAuthCookie(seed string, v any) (string, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	payload := base64.RawURLEncoding.EncodeToString(raw)
	mac := hmac.New(sha256.New, s.tokenSecret)
	_, _ = mac.Write([]byte(seed))
	_, _ = mac.Write([]byte(payload))
	sig := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	return payload + "." + sig, nil
}

func (s *Server) verifySignedOAuthCookie(seed string, c *http.Cookie, out any) bool {
	if c == nil || strings.TrimSpace(c.Value) == "" {
		return false
	}
	payload, sig, ok := strings.Cut(c.Value, ".")
	if !ok || payload == "" || sig == "" {
		return false
	}
	mac := hmac.New(sha256.New, s.tokenSecret)
	_, _ = mac.Write([]byte(seed))
	_, _ = mac.Write([]byte(payload))
	want := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	if !hmac.Equal([]byte(sig), []byte(want)) {
		return false
	}
	raw, err := base64.RawURLEncoding.DecodeString(payload)
	if err != nil {
		return false
	}
	return json.Unmarshal(raw, out) == nil
}

func (s *Server) clearOAuthCookie(w http.ResponseWriter, r *http.Request, name string) {
	http.SetCookie(w, &http.Cookie{
		Name:     name,
		Value:    "",
		Path:     mcpOAuthCookiePath,
		MaxAge:   -1,
		Expires:  time.Unix(0, 0),
		HttpOnly: true,
		Secure:   slockOAuthCookieSecure(r, s.mcpOAuth.issuer),
		SameSite: http.SameSiteLaxMode,
	})
}
