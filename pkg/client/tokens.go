package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"time"
)

// FSScopeGrant is one path prefix + operation set for a scoped filesystem token.
type FSScopeGrant struct {
	Prefix string   `json:"prefix"`
	Ops    []string `json:"ops"`
}

// IssueScopedTokenRequest is the wire payload for POST /v1/tokens.
type IssueScopedTokenRequest struct {
	Subject    string         `json:"subject,omitempty"`
	TTLSeconds int64          `json:"ttl_seconds"`
	Scopes     []FSScopeGrant `json:"scopes"`
}

// IssueScopedTokenResponse is returned by POST /v1/tokens.
type IssueScopedTokenResponse struct {
	Token     string         `json:"token"`
	TokenID   string         `json:"token_id,omitempty"`
	Subject   string         `json:"subject,omitempty"`
	ScopeKind string         `json:"scope_kind"`
	ExpiresAt *time.Time     `json:"expires_at,omitempty"`
	Scopes    []FSScopeGrant `json:"scopes"`
}

// RevokeScopedTokenByAPIKeyRequest is the wire payload for POST /v1/tokens/revoke.
type RevokeScopedTokenByAPIKeyRequest struct {
	APIKey string `json:"api_key"`
}

// RefreshTokenRequest is the wire payload for POST /v1/tokens/refresh.
type RefreshTokenRequest struct {
	// TTLSeconds is the new credential's lifetime in seconds. Zero leaves the
	// server default for the credential kind in place.
	TTLSeconds int64 `json:"ttl_seconds,omitempty"`
	// GraceSeconds keeps the superseded token authenticating for that many
	// seconds after the rotation (0..86400). Zero or absent revokes the previous
	// token the moment the refresh commits.
	GraceSeconds int64 `json:"grace_seconds,omitempty"`
}

// RefreshTokenResponse is returned by POST /v1/tokens/refresh.
type RefreshTokenResponse struct {
	Token     string     `json:"token"`
	TokenID   string     `json:"token_id,omitempty"`
	TenantID  string     `json:"tenant_id,omitempty"`
	ScopeKind string     `json:"scope_kind,omitempty"`
	ExpiresAt *time.Time `json:"expires_at,omitempty"`
	// GraceSeconds is the window the server actually granted, which is the
	// requested window clamped to the replaced token's own expiry; it is not the
	// requested duration.
	GraceSeconds int64 `json:"grace_seconds"`
	// PreviousExpiresAt is when the superseded token stops authenticating. It is
	// absent when no grace was granted, which means that token is already dead.
	PreviousExpiresAt *time.Time `json:"previous_expires_at,omitempty"`
}

// RefreshToken rotates the caller's own credential and returns the replacement.
// The presented token authenticates the request; after the rotation it is only
// accepted while the granted grace window is open, and it can never refresh
// again. Scoped tokens may call this route about themselves.
func (c *Client) RefreshToken(ctx context.Context, req RefreshTokenRequest) (*RefreshTokenResponse, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("marshal token refresh request: %w", err)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/v1/tokens/refresh", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	resp, err := c.do(httpReq)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		return nil, readError(resp)
	}
	var result RefreshTokenResponse
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, fmt.Errorf("decode token refresh response: %w", err)
	}
	return &result, nil
}

// IssueScopedToken creates an fs_scoped tenant API token. The caller must use
// an owner API key; scoped tokens are rejected by the server-side dispatcher.
func (c *Client) IssueScopedToken(ctx context.Context, req IssueScopedTokenRequest) (*IssueScopedTokenResponse, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("marshal scoped token issue request: %w", err)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/v1/tokens", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	resp, err := c.do(httpReq)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		return nil, readError(resp)
	}
	var result IssueScopedTokenResponse
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, fmt.Errorf("decode scoped token issue response: %w", err)
	}
	return &result, nil
}

// RevokeScopedToken revokes one tenant API token by id.
func (c *Client) RevokeScopedToken(ctx context.Context, tokenID string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, c.baseURL+"/v1/tokens/"+url.PathEscape(tokenID), nil)
	if err != nil {
		return err
	}
	resp, err := c.do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		return readError(resp)
	}
	return nil
}

// RevokeScopedTokenByAPIKey revokes one fs_scoped tenant API token by presenting
// the target bearer as request data. The caller must authenticate separately as
// the tenant owner; the server hashes APIKey and revokes only a matching active
// fs_scoped token in the same tenant.
func (c *Client) RevokeScopedTokenByAPIKey(ctx context.Context, apiKey string) error {
	body, err := json.Marshal(RevokeScopedTokenByAPIKeyRequest{APIKey: apiKey})
	if err != nil {
		return fmt.Errorf("marshal scoped token revoke request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/v1/tokens/revoke", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		return readError(resp)
	}
	return nil
}
