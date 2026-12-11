package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

const (
	headerTiDBPublicKey  = "X-TiDBCloud-Public-Key"
	headerTiDBPrivateKey = "X-TiDBCloud-Private-Key"
	maxResponseBytes     = 1 << 20
)

// CreateTenantResult matches Drive9's POST /v1/admin/tenants 202 response.
type CreateTenantResult struct {
	TenantID      string `json:"tenant_id"`
	APIKey        string `json:"api_key"`
	Status        string `json:"status"`
	CloudProvider string `json:"cloud_provider,omitempty"`
	Region        string `json:"region,omitempty"`
}

// ScopedTokenResult matches Drive9's POST /v1/tokens 201 response.
type ScopedTokenResult struct {
	Token     string     `json:"token"`
	TokenID   string     `json:"token_id"`
	Subject   string     `json:"subject"`
	ScopeKind string     `json:"scope_kind"`
	ExpiresAt *time.Time `json:"expires_at,omitempty"`
}

// CreateTenantError distinguishes definitive 4xx rejections (safe to mark failed)
// from ambiguous network/timeout/5xx outcomes (must mark unknown and stop auto-retry
// because Drive9's POST /v1/admin/tenants has no server-side idempotency key yet).
type CreateTenantError struct {
	Ambiguous  bool
	StatusCode int
	Message    string
	Err        error
}

func (e *CreateTenantError) Error() string {
	if e.StatusCode > 0 {
		return fmt.Sprintf("drive9 admin/tenants HTTP %d: %s", e.StatusCode, e.Message)
	}
	if e.Err != nil {
		return fmt.Sprintf("drive9 admin/tenants: %v", e.Err)
	}
	return e.Message
}

func (e *CreateTenantError) Unwrap() error { return e.Err }

type Drive9Client interface {
	CreateTenant(ctx context.Context, quota QuotaConfig) (*CreateTenantResult, error)
	GetTenantStatus(ctx context.Context, ownerKey string) (string, error)
	UpdateQuota(ctx context.Context, tenantID string, quota QuotaConfig) error
	IssueScopedToken(ctx context.Context, ownerKey, subject string, ttlSeconds int64, ops []string) (*ScopedTokenResult, error)
	RevokeScopedToken(ctx context.Context, ownerKey, tokenID string) error
}

type HTTPDrive9Client struct {
	BaseURL         string
	HousePublicKey  string
	HousePrivateKey string
	HTTPClient      *http.Client
}

func NewHTTPDrive9Client(baseURL, pubKey, privKey string, hc *http.Client) *HTTPDrive9Client {
	if hc == nil {
		hc = &http.Client{Timeout: 60 * time.Second}
	}
	return &HTTPDrive9Client{
		BaseURL:         strings.TrimRight(strings.TrimSpace(baseURL), "/"),
		HousePublicKey:  strings.TrimSpace(pubKey),
		HousePrivateKey: strings.TrimSpace(privKey),
		HTTPClient:      hc,
	}
}

func (c *HTTPDrive9Client) CreateTenant(ctx context.Context, quota QuotaConfig) (*CreateTenantResult, error) {
	payload := struct {
		PublicKey  string `json:"public_key"`
		PrivateKey string `json:"private_key"`
		QuotaConfig
	}{
		PublicKey:   c.HousePublicKey,
		PrivateKey:  c.HousePrivateKey,
		QuotaConfig: quota,
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, &CreateTenantError{Ambiguous: false, Err: err, Message: "marshal create tenant request"}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+"/v1/admin/tenants", bytes.NewReader(body))
	if err != nil {
		return nil, &CreateTenantError{Ambiguous: false, Err: err, Message: "build create tenant request"}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(headerTiDBPublicKey, c.HousePublicKey)
	req.Header.Set(headerTiDBPrivateKey, c.HousePrivateKey)

	resp, err := c.HTTPClient.Do(req)
	if err != nil {
		// Transport error or timeout after request may have reached Drive9:
		// outcome is unknown; caller MUST NOT blindly re-create.
		return nil, &CreateTenantError{Ambiguous: true, Err: err, Message: "transport error or timeout; outcome unknown"}
	}
	defer resp.Body.Close()
	raw, readErr := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if readErr != nil {
		return nil, &CreateTenantError{Ambiguous: true, StatusCode: resp.StatusCode, Err: readErr, Message: "failed reading response; outcome unknown"}
	}

	if resp.StatusCode != http.StatusAccepted && resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		msg := truncateText(string(raw), 240)
		// 400/401/403/404/422 are definitive rejections prior to tenant creation.
		// 5xx or 408/429 may have created a cluster or timed out mid-flight.
		ambiguous := resp.StatusCode >= 500 || resp.StatusCode == http.StatusRequestTimeout || resp.StatusCode == http.StatusTooManyRequests
		return nil, &CreateTenantError{Ambiguous: ambiguous, StatusCode: resp.StatusCode, Message: msg}
	}

	var out CreateTenantResult
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, &CreateTenantError{Ambiguous: true, StatusCode: resp.StatusCode, Err: err, Message: "decode response failed; tenant may exist"}
	}
	if out.TenantID == "" || out.APIKey == "" {
		return nil, &CreateTenantError{Ambiguous: true, StatusCode: resp.StatusCode, Message: "missing tenant_id or api_key in 202 response"}
	}
	return &out, nil
}

func (c *HTTPDrive9Client) GetTenantStatus(ctx context.Context, ownerKey string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.BaseURL+"/v1/status", nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("Authorization", "Bearer "+ownerKey)
	resp, err := c.HTTPClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		return "", err
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("drive9 /v1/status HTTP %d: %s", resp.StatusCode, truncateText(string(raw), 200))
	}
	var body struct {
		Status string `json:"status"`
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		return "", fmt.Errorf("decode /v1/status: %w", err)
	}
	return strings.TrimSpace(body.Status), nil
}

func (c *HTTPDrive9Client) UpdateQuota(ctx context.Context, tenantID string, quota QuotaConfig) error {
	if !quota.AnySet() {
		return nil
	}
	payload := struct {
		PublicKey  string `json:"public_key"`
		PrivateKey string `json:"private_key"`
		QuotaConfig
	}{
		PublicKey:   c.HousePublicKey,
		PrivateKey:  c.HousePrivateKey,
		QuotaConfig: quota,
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+"/v1/admin/tenants/"+tenantID+"/quota", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(headerTiDBPublicKey, c.HousePublicKey)
	req.Header.Set(headerTiDBPrivateKey, c.HousePrivateKey)

	resp, err := c.HTTPClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("drive9 update quota HTTP %d: %s", resp.StatusCode, truncateText(string(raw), 200))
	}
	return nil
}

func (c *HTTPDrive9Client) IssueScopedToken(ctx context.Context, ownerKey, subject string, ttlSeconds int64, ops []string) (*ScopedTokenResult, error) {
	if len(subject) > 64 {
		subject = subject[:64]
	}
	if len(ops) == 0 {
		ops = defaultScopeOps
	}
	reqBody := map[string]any{
		"subject":     subject,
		"ttl_seconds": ttlSeconds,
		"scopes": []map[string]any{
			{
				"prefix": "/",
				"ops":    ops,
			},
		},
	}
	body, err := json.Marshal(reqBody)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+"/v1/tokens", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+ownerKey)

	resp, err := c.HTTPClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("drive9 POST /v1/tokens HTTP %d: %s", resp.StatusCode, truncateText(string(raw), 200))
	}
	var out ScopedTokenResult
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("decode /v1/tokens: %w", err)
	}
	if out.Token == "" || out.TokenID == "" {
		return nil, errors.New("drive9 POST /v1/tokens returned empty token or token_id")
	}
	return &out, nil
}

func (c *HTTPDrive9Client) RevokeScopedToken(ctx context.Context, ownerKey, tokenID string) error {
	if strings.TrimSpace(tokenID) == "" {
		return nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, c.BaseURL+"/v1/tokens/"+tokenID, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+ownerKey)
	resp, err := c.HTTPClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	// 404 means the token is already revoked or missing — treat as idempotent success.
	if resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusNoContent || resp.StatusCode == http.StatusNotFound {
		return nil
	}
	return fmt.Errorf("drive9 DELETE /v1/tokens/%s HTTP %d: %s", tokenID, resp.StatusCode, truncateText(string(raw), 200))
}

func truncateText(s string, maxLen int) string {
	s = strings.TrimSpace(s)
	if len(s) <= maxLen {
		return s
	}
	return s[:maxLen] + "..."
}
