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
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/mem9-ai/drive9/pkg/meta"
	"github.com/mem9-ai/drive9/pkg/tenant/token"
)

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
	cid, err1 := url.QueryUnescape(rawID)
	sec, err2 := url.QueryUnescape(rawSec)
	if err1 != nil || err2 != nil {
		return "", "", false
	}
	return cid, sec, true
}

// extractAndValidateMCPResourceValues enforces single-value, non-whitespace-padded
// RFC 8707 resource indicators matching either <issuer>/mcp or <issuer>/v1/mcp.
func (s *Server) extractAndValidateMCPResourceValues(vals []string) (canonical string, present bool, ok bool) {
	defaultRes := s.mcpOAuth.issuer + "/mcp"
	if len(vals) == 0 {
		return defaultRes, false, true
	}
	if len(vals) > 1 {
		return "", true, false
	}
	raw := vals[0]
	if raw == "" {
		return defaultRes, false, true
	}
	if strings.TrimSpace(raw) != raw {
		return "", true, false
	}
	if raw == defaultRes || raw == s.mcpOAuth.issuer+"/v1/mcp" {
		return raw, true, true
	}
	return "", true, false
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

	canonicalRes, hasRes, resOK := s.extractAndValidateMCPResourceValues(r.PostForm["resource"])
	if !resOK {
		writeOAuthError(w, http.StatusBadRequest, "invalid_target", "unsupported, duplicate, or malformed resource indicator")
		return
	}
	requestedRes := ""
	if hasRes {
		requestedRes = canonicalRes
	}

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
		var (
			rawAccessToken string
			accessExpires  time.Time
			mintedNow      time.Time
		)
		grant, _, err := s.meta.ExchangeMCPOAuthCode(r.Context(), meta.ExchangeMCPOAuthCodeInput{
			CodeHash:     meta.HashMCPOAuthValue(code),
			ClientID:     client.ClientID,
			RedirectURI:  redirectURI,
			ExpectedS256: pkceS256Challenge(verifier),
			Resource:     requestedRes,
			RefreshHash:  meta.HashMCPOAuthValue(refreshToken),
			RefreshTTL:   s.mcpOAuth.refreshTTL,
			MintAccessToken: func(codeRec meta.MCPOAuthCode, attemptNow time.Time) (*meta.APIKey, error) {
				rawTok, expAt, keyRec, err := s.mintMCPOAuthAccessAPIKey(
					r.Context(), codeRec.TenantID, codeRec.FamilyID, codeRec.ClientID,
					codeRec.Scope, codeRec.RootPrefix, codeRec.FSOps, codeRec.Resource, codeRec.MaxExpiresAt, attemptNow,
				)
				if err != nil {
					return nil, err
				}
				rawAccessToken = rawTok
				accessExpires = expAt
				mintedNow = attemptNow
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

		expiresIn := accessExpires.Unix() - mintedNow.Unix()
		if expiresIn < 1 {
			expiresIn = 1
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token":  rawAccessToken,
			"token_type":    "Bearer",
			"expires_in":    expiresIn,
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
		var (
			rawAccessToken string
			accessExpires  time.Time
			mintedNow      time.Time
		)
		grant, _, err := s.meta.RotateMCPOAuthRefresh(r.Context(), meta.RotateMCPOAuthRefreshInput{
			OldRefreshHash:    meta.HashMCPOAuthValue(oldRefresh),
			NewRefreshHash:    meta.HashMCPOAuthValue(newRefresh),
			RefreshTTL:        s.mcpOAuth.refreshTTL,
			ClientID:          client.ClientID,
			RequestedScope:    reqScope,
			RequestedResource: requestedRes,
			MintAccessToken: func(g meta.MCPOAuthGrant, attemptNow time.Time) (*meta.APIKey, error) {
				rawTok, expAt, keyRec, err := s.mintMCPOAuthAccessAPIKey(
					r.Context(), g.TenantID, g.FamilyID, g.ClientID,
					g.Scope, g.RootPrefix, g.FSOps, g.Resource, g.MaxExpiresAt, attemptNow,
				)
				if err != nil {
					return nil, err
				}
				rawAccessToken = rawTok
				accessExpires = expAt
				mintedNow = attemptNow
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

		expiresIn := accessExpires.Unix() - mintedNow.Unix()
		if expiresIn < 1 {
			expiresIn = 1
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token":  rawAccessToken,
			"token_type":    "Bearer",
			"expires_in":    expiresIn,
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

func (s *Server) mintMCPOAuthAccessAPIKey(
	ctx context.Context,
	tenantID, familyID, clientID, oauthScope, rootPrefix, fsOps, resource string,
	maxExpiresAt *time.Time,
	now time.Time,
) (string, time.Time, *meta.APIKey, error) {
	tokenVer, err := newScopedTokenVersion()
	if err != nil {
		return "", time.Time{}, nil, err
	}
	expiresAt := now.Add(s.mcpOAuth.accessTTL)
	if maxExpiresAt != nil && expiresAt.After(*maxExpiresAt) {
		expiresAt = *maxExpiresAt
	}
	if expiresAt.Unix() <= time.Now().UTC().Unix() {
		return "", time.Time{}, nil, meta.ErrMCPOAuthInvalidGrant
	}
	rawToken, err := token.IssueTokenWithExpiry(s.tokenSecret, tenantID, tokenVer, expiresAt)
	if err != nil {
		return "", time.Time{}, nil, err
	}
	if _, verifyErr := token.ParseAndVerifyToken(s.tokenSecret, rawToken); verifyErr != nil {
		return "", time.Time{}, nil, meta.ErrMCPOAuthInvalidGrant
	}
	cipherToken, err := s.pool.Encrypt(ctx, []byte(rawToken))
	if err != nil {
		return "", time.Time{}, nil, err
	}
	readOnly := !strings.Contains(fsOps, "write") && !strings.Contains(fsOps, "delete")
	metaJSON, err := json.Marshal(mcpIssuedKeyMetadata{
		RootPrefix: rootPrefix,
		ReadOnly:   readOnly,
		ClientID:   clientID,
		Scope:      oauthScope,
		Resource:   resource,
	})
	if err != nil {
		return "", time.Time{}, nil, err
	}
	return rawToken, expiresAt, &meta.APIKey{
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
