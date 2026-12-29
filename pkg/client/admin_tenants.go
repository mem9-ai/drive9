package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

type AdminTenant struct {
	TenantID          string            `json:"tenant_id"`
	Status            string            `json:"status"`
	Kind              string            `json:"kind"`
	Quota             *AdminTenantQuota `json:"quota,omitempty"`
	PublishVisibility *string           `json:"publish_visibility,omitempty"`
}

type AdminTenantQuota struct {
	Config QuotaConfig `json:"config"`
	Usage  QuotaUsage  `json:"usage"`
}

type AdminTenantListRequest struct {
	PublicKey    string
	PrivateKey   string
	PageSize     int
	Page         int
	IncludeQuota bool
}

type AdminTenantListResponse struct {
	Tenants  []AdminTenant `json:"tenants"`
	Page     int           `json:"page"`
	PageSize int           `json:"page_size"`
	NextPage int           `json:"next_page,omitempty"`
}

type AdminTenantCreateRequest struct {
	PublicKey              string `json:"public_key"`
	PrivateKey             string `json:"private_key"`
	MaxStorageSize         *int64 `json:"max_storage_size,omitempty"`
	MaxFileSize            *int64 `json:"max_file_size,omitempty"`
	MaxFileCount           *int64 `json:"max_file_count,omitempty"`
	TiDBCloudSpendingLimit *int64 `json:"tidbcloud_spending_limit,omitempty"`
}

type AdminTenantCreateResponse struct {
	TenantID      string `json:"tenant_id"`
	APIKey        string `json:"api_key"`
	Status        string `json:"status"`
	CloudProvider string `json:"cloud_provider,omitempty"`
	Region        string `json:"region,omitempty"`
}

type AdminTenantPoolRequest struct {
	PublicKey  string `json:"public_key"`
	PrivateKey string `json:"private_key"`
	PoolSize   *int   `json:"pool_size,omitempty"`
}

type AdminTenantPoolResponse struct {
	PoolID         string `json:"pool_id"`
	OrganizationID string `json:"organization_id,omitempty"`
	PoolSize       int    `json:"pool_size"`
	FreeSize       int    `json:"free_size"`
	Status         string `json:"status"`
}

type AdminTenantDeleteRequest struct {
	TenantID   string `json:"tenant_id"`
	PublicKey  string `json:"public_key"`
	PrivateKey string `json:"private_key"`
}

type AdminTenantDeleteResponse struct {
	TenantID string `json:"tenant_id"`
	Status   string `json:"status"`
}

func (c *Client) AdminListTenants(ctx context.Context, query AdminTenantListRequest) (*AdminTenantListResponse, error) {
	values := url.Values{}
	if query.PageSize > 0 {
		values.Set("page_size", strconv.Itoa(query.PageSize))
	}
	if query.Page > 0 {
		values.Set("page", strconv.Itoa(query.Page))
	}
	if query.IncludeQuota {
		values.Set("include_quota", "true")
	}
	u := c.baseURL + "/v1/admin/tenants"
	if encoded := values.Encode(); encoded != "" {
		u += "?" + encoded
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, fmt.Errorf("create admin tenant list request: %w", err)
	}
	setQuotaHeaders(req, query.PublicKey, query.PrivateKey)
	resp, err := c.do(req)
	if err != nil {
		return nil, fmt.Errorf("admin tenant list request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		return nil, readError(resp)
	}
	var out AdminTenantListResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, fmt.Errorf("decode admin tenant list response: %w", err)
	}
	return &out, nil
}

func (c *Client) AdminCreateTenant(ctx context.Context, req AdminTenantCreateRequest) (*AdminTenantCreateResponse, error) {
	raw, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("marshal admin tenant create request: %w", err)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/v1/admin/tenants", bytes.NewReader(raw))
	if err != nil {
		return nil, fmt.Errorf("create admin tenant create request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	resp, err := c.do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("admin tenant create request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		return nil, readError(resp)
	}
	var out AdminTenantCreateResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, fmt.Errorf("decode admin tenant create response: %w", err)
	}
	return &out, nil
}

func (c *Client) AdminCreateTenantPool(ctx context.Context, req AdminTenantPoolRequest) (*AdminTenantPoolResponse, error) {
	return c.adminTenantPoolWithBody(ctx, http.MethodPost, req, "admin tenant pool create")
}

func (c *Client) AdminUpdateTenantPool(ctx context.Context, req AdminTenantPoolRequest) (*AdminTenantPoolResponse, error) {
	return c.adminTenantPoolWithBody(ctx, http.MethodPatch, req, "admin tenant pool update")
}

func (c *Client) AdminDeleteTenantPool(ctx context.Context, req AdminTenantPoolRequest) (*AdminTenantPoolResponse, error) {
	body := struct {
		PublicKey  string `json:"public_key"`
		PrivateKey string `json:"private_key"`
	}{
		PublicKey:  req.PublicKey,
		PrivateKey: req.PrivateKey,
	}
	return c.adminTenantPoolWithBody(ctx, http.MethodDelete, body, "admin tenant pool delete")
}

func (c *Client) AdminGetTenantPool(ctx context.Context, req AdminTenantPoolRequest) (*AdminTenantPoolResponse, error) {
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/v1/admin/tenant-pool", nil)
	if err != nil {
		return nil, fmt.Errorf("create admin tenant pool get request: %w", err)
	}
	setQuotaHeaders(httpReq, req.PublicKey, req.PrivateKey)
	resp, err := c.do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("admin tenant pool get request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		return nil, readError(resp)
	}
	var out AdminTenantPoolResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, fmt.Errorf("decode admin tenant pool get response: %w", err)
	}
	return &out, nil
}

func (c *Client) adminTenantPoolWithBody(ctx context.Context, method string, body any, operation string) (*AdminTenantPoolResponse, error) {
	raw, err := json.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("marshal %s request: %w", operation, err)
	}
	httpReq, err := http.NewRequestWithContext(ctx, method, c.baseURL+"/v1/admin/tenant-pool", bytes.NewReader(raw))
	if err != nil {
		return nil, fmt.Errorf("create %s request: %w", operation, err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	resp, err := c.do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("%s request: %w", operation, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		return nil, readError(resp)
	}
	var out AdminTenantPoolResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, fmt.Errorf("decode %s response: %w", operation, err)
	}
	return &out, nil
}

func (c *Client) AdminGetTenant(ctx context.Context, query QuotaRequest) (*AdminTenant, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/v1/admin/tenants/"+url.PathEscape(query.TenantID), nil)
	if err != nil {
		return nil, fmt.Errorf("create admin tenant get request: %w", err)
	}
	setQuotaHeaders(req, query.PublicKey, query.PrivateKey)
	resp, err := c.do(req)
	if err != nil {
		return nil, fmt.Errorf("admin tenant get request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		return nil, readError(resp)
	}
	var out AdminTenant
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, fmt.Errorf("decode admin tenant get response: %w", err)
	}
	return &out, nil
}

// ErrPublishOutcomeUnknown means callers should read the tenant before retrying.
var ErrPublishOutcomeUnknown = errors.New("publication outcome unknown")

const defaultAdminPublicationTimeout = time.Minute

// Preserve error matching without displaying credentials echoed by the transport.
type publicationTransportError struct {
	message string
	cause   error
}

func (e *publicationTransportError) Error() string { return e.message }
func (e *publicationTransportError) Unwrap() error { return e.cause }

var publishTenantID = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`)

// AdminPublishTenant permanently publishes a Shared Live filesystem as read-only.
// Repeating the call preserves the current visibility.
// Without a caller deadline the request times out after one minute.
func (c *Client) AdminPublishTenant(ctx context.Context, tenantID, publicKey, privateKey string) (*AdminTenant, error) {
	return c.postTenantPublication(ctx, tenantID, "", publicKey, privateKey)
}

// AdminSetPublishVisibility irreversibly expands a published filesystem's visibility to region.
// Without a caller deadline the request times out after one minute.
func (c *Client) AdminSetPublishVisibility(ctx context.Context, tenantID, visibility, publicKey, privateKey string) (*AdminTenant, error) {
	if visibility != "region" {
		return nil, fmt.Errorf("unsupported visibility %q: only region is supported", visibility)
	}
	return c.postTenantPublication(ctx, tenantID, visibility, publicKey, privateKey)
}

func (c *Client) postTenantPublication(ctx context.Context, tenantID, visibility, publicKey, privateKey string) (*AdminTenant, error) {
	if !publishTenantID.MatchString(tenantID) {
		return nil, errors.New("invalid tenant ID")
	}
	publicKey, privateKey = strings.TrimSpace(publicKey), strings.TrimSpace(privateKey)
	if publicKey == "" || privateKey == "" {
		return nil, errors.New("TiDB Cloud credentials are required")
	}
	if err := validateControlPlaneBaseURL(c.baseURL); err != nil {
		return nil, err
	}
	if ctx == nil {
		return nil, errors.New("nil context")
	}
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, defaultAdminPublicationTimeout)
		defer cancel()
	}
	target := c.baseURL + "/v1/admin/tenants/" + url.PathEscape(tenantID) + "/publish"
	body := "{}"
	if visibility != "" {
		target += "/set-visibility"
		body = `{"visibility":"region"}`
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, strings.NewReader(body))
	if err != nil {
		return nil, err
	}
	if req.URL.User != nil || req.URL.RawQuery != "" || req.URL.Fragment != "" {
		return nil, errors.New("publication requires a server URL without credentials, query or fragment")
	}
	req.Header.Set("Content-Type", "application/json")
	setQuotaHeaders(req, publicKey, privateKey)
	// Never attach the tenant bearer or forward control-plane credentials on redirects.
	hc := *c.httpClient
	hc.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	redact := strings.NewReplacer(privateKey, "<redacted>", publicKey, "<redacted>")
	transportError := func(outcome, err error) error {
		safe := &publicationTransportError{message: redact.Replace(err.Error()), cause: err}
		return fmt.Errorf("%w: %w", outcome, safe)
	}
	resp, err := hc.Do(req)
	if err != nil {
		return nil, transportError(ErrPublishOutcomeUnknown, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, readErr := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		var err error
		if readErr != nil {
			// Keep the known status and read cause without exposing a partial error body.
			status := attachPacingHeaders(&StatusError{StatusCode: resp.StatusCode, Message: "incomplete HTTP error response"}, resp.Header)
			err = transportError(status, readErr)
		} else {
			status := statusErrorFromBytes(resp.StatusCode, resp.Header, raw)
			status.Message = redact.Replace(status.Message)
			status.Code = redact.Replace(status.Code)
			err = status
		}
		if resp.StatusCode >= 500 {
			return nil, fmt.Errorf("%w: %w", ErrPublishOutcomeUnknown, err)
		}
		return nil, err
	}
	if readErr != nil {
		return nil, transportError(ErrPublishOutcomeUnknown, readErr)
	}
	var out AdminTenant
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("%w: decode response: %w", ErrPublishOutcomeUnknown, err)
	}
	if resp.StatusCode != http.StatusOK || out.TenantID != tenantID || out.Kind != "live" || out.Status != "published" ||
		(visibility != "" && (out.PublishVisibility == nil || *out.PublishVisibility != visibility)) {
		return nil, fmt.Errorf("%w: unexpected publication response", ErrPublishOutcomeUnknown)
	}
	return &out, nil
}

func (c *Client) AdminDeleteTenant(ctx context.Context, req AdminTenantDeleteRequest) (*AdminTenantDeleteResponse, error) {
	raw, err := json.Marshal(map[string]string{
		"public_key":  req.PublicKey,
		"private_key": req.PrivateKey,
	})
	if err != nil {
		return nil, fmt.Errorf("marshal admin tenant delete request: %w", err)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodDelete, c.baseURL+"/v1/admin/tenants/"+url.PathEscape(req.TenantID), bytes.NewReader(raw))
	if err != nil {
		return nil, fmt.Errorf("create admin tenant delete request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	resp, err := c.do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("admin tenant delete request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		return nil, readError(resp)
	}
	var out AdminTenantDeleteResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, fmt.Errorf("decode admin tenant delete response: %w", err)
	}
	return &out, nil
}

func (c *Client) AdminSetTenantQuota(ctx context.Context, req QuotaSetRequest) (*QuotaResponse, error) {
	return c.postQuota(ctx, "/v1/admin/tenants/"+url.PathEscape(req.TenantID)+"/quota", quotaSetPayloadFromRequest(req, false), "admin tenant quota set")
}
