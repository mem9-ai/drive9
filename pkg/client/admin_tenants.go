package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/mem9-ai/drive9/pkg/publishedfs"
)

type AdminTenant struct {
	TenantID string            `json:"tenant_id"`
	Status   string            `json:"status"`
	Kind     string            `json:"kind"`
	Quota    *AdminTenantQuota `json:"quota,omitempty"`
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
	PublicKey              string            `json:"public_key,omitempty"`
	PrivateKey             string            `json:"private_key,omitempty"`
	DisplayName            string            `json:"display_name,omitempty"`
	Label                  map[string]string `json:"label,omitempty"`
	MaxStorageSize         *int64            `json:"max_storage_size,omitempty"`
	MaxFileSize            *int64            `json:"max_file_size,omitempty"`
	MaxFileCount           *int64            `json:"max_file_count,omitempty"`
	TiDBCloudSpendingLimit *int64            `json:"tidbcloud_spending_limit,omitempty"`
	// FromPublished names the published Drive copied into a new writable
	// target. Nil preserves ordinary empty-Drive creation; an explicit value
	// always takes the sourced branch, including an invalid empty value.
	FromPublished *string `json:"from_published,omitempty"`
	// RequestID is the sourced-create Idempotency-Key. A sourced call generates
	// one when empty and returns it in AdminTenantCreateResponse.RequestID.
	RequestID string `json:"-"`
}

type AdminTenantCreateResponse struct {
	TenantID      string            `json:"tenant_id"`
	DisplayName   string            `json:"display_name,omitempty"`
	Label         map[string]string `json:"label,omitempty"`
	APIKey        string            `json:"api_key,omitempty"`
	Status        string            `json:"status"`
	CloudProvider string            `json:"cloud_provider,omitempty"`
	Region        string            `json:"region,omitempty"`
	RestoreID     string            `json:"restore_id,omitempty"`
	FromPublished string            `json:"from_published,omitempty"`
	// RequestID is the generated or caller-supplied idempotency key. It is
	// never part of the HTTP response or credentials.
	RequestID string `json:"-"`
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
	if req.FromPublished != nil {
		return c.adminCreateTenantFromPublished(ctx, req)
	}
	if req.RequestID != "" {
		return nil, fmt.Errorf("request ID requires from_published")
	}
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

func (c *Client) adminCreateTenantFromPublished(ctx context.Context, req AdminTenantCreateRequest) (*AdminTenantCreateResponse, error) {
	source := *req.FromPublished
	if err := publishedfs.ValidateID(source); err != nil {
		return nil, fmt.Errorf("invalid from_published: %w", err)
	}
	if req.RequestID == "" {
		id, err := publishedfs.NewRequestID()
		if err != nil {
			return nil, err
		}
		req.RequestID = id
	}
	if err := publishedfs.ValidateRequestID(req.RequestID); err != nil {
		return nil, err
	}
	// The sourced branch authenticates with the existing control-plane
	// headers. Keep the ordinary create path byte-for-byte compatible and do
	// not echo credentials into a second transport location here.
	wire := req
	wire.PublicKey, wire.PrivateKey = "", ""
	headers := http.Header{}
	headers.Set("Idempotency-Key", req.RequestID)
	// Once the request has been sent, every failure still carries the
	// generated request ID. Returning a non-nil response containing only the
	// ID lets callers reuse it for an explicit same-key retry even when the
	// response body was malformed and no response fields were decoded.
	requestIDOnly := func() *AdminTenantCreateResponse {
		return &AdminTenantCreateResponse{RequestID: req.RequestID}
	}
	ctx, cancel := context.WithTimeout(ctx, 55*time.Second)
	defer cancel()
	// A replay must omit api_key. Distinguish omission from null or an empty value.
	var response struct {
		AdminTenantCreateResponse
		Key json.RawMessage `json:"api_key"`
	}
	statusCode, err := c.doAdminBackupRequestStatus(ctx, http.MethodPost, c.baseURL+"/v1/admin/tenants",
		req.PublicKey, req.PrivateKey, wire, &response, headers)
	if err != nil {
		return requestIDOnly(), fmt.Errorf("admin create from published %q (request_id=%s): %w", source, req.RequestID, err)
	}
	out := &response.AdminTenantCreateResponse
	out.RequestID = req.RequestID
	expectedRestoreID, err := publishedfs.RestoreIDForRequest(req.RequestID)
	if err != nil || out.RestoreID != expectedRestoreID || out.FromPublished != source ||
		out.TenantID == source || publishedfs.ValidateID(out.TenantID) != nil {
		return requestIDOnly(), fmt.Errorf("admin create from published %q (request_id=%s): invalid source, target or restore_id", source, req.RequestID)
	}
	switch statusCode {
	case http.StatusCreated:
		if out.Status != "active" || json.Unmarshal(response.Key, &out.APIKey) != nil || strings.TrimSpace(out.APIKey) == "" {
			return requestIDOnly(), fmt.Errorf("admin create (request_id=%s): expected active target and api_key", req.RequestID)
		}
	case http.StatusOK:
		if response.Key != nil {
			return requestIDOnly(), fmt.Errorf("admin create (request_id=%s): replay must omit api_key", req.RequestID)
		}
		switch out.Status {
		case "active", "read_only", "publishing", "published", "failed", "suspended", "deleting", "deleted":
		default:
			return requestIDOnly(), fmt.Errorf("admin create (request_id=%s): invalid replay target status", req.RequestID)
		}
	default:
		return requestIDOnly(), fmt.Errorf("admin create from published %q (request_id=%s): unexpected HTTP %d", source, req.RequestID, statusCode)
	}
	return out, nil
}

// AdminPublishTenant permanently publishes one Drive. Success is returned only
// after the server confirms the same tenant ID in the published state.
func (c *Client) AdminPublishTenant(ctx context.Context, tenantID, publicKey, privateKey string) (*AdminTenant, error) {
	if err := publishedfs.ValidateID(tenantID); err != nil {
		return nil, fmt.Errorf("invalid tenant id: %w", err)
	}
	segment, err := escapeAdminID("tenant id", tenantID)
	if err != nil {
		return nil, err
	}
	var out AdminTenant
	status, err := c.doAdminBackupRequestStatus(ctx, http.MethodPost,
		c.baseURL+"/v1/admin/tenants/"+segment+"/publish", publicKey, privateKey, struct{}{}, &out)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK || out.Kind != "live" {
		return nil, fmt.Errorf("admin publish expected HTTP 200 with a live tenant")
	}
	if out.TenantID != tenantID {
		return nil, fmt.Errorf("admin publish returned tenant %q, want %q", out.TenantID, tenantID)
	}
	if out.Status != "published" {
		return nil, fmt.Errorf("admin publish returned tenant status %q, want published", out.Status)
	}
	return &out, nil
}

// AdminGetTenantRestoreJob reads a sourced Admin Create job by its source
// tenant and restore ID. The task response must agree with the requested
// source and target and never contains a credential.
func (c *Client) AdminGetTenantRestoreJob(ctx context.Context, tenantID, restoreID, publicKey, privateKey string) (*AdminRestore, error) {
	if err := publishedfs.ValidateID(tenantID); err != nil {
		return nil, fmt.Errorf("invalid tenant id: %w", err)
	}
	source, err := escapeAdminID("tenant id", tenantID)
	if err != nil {
		return nil, err
	}
	if err := publishedfs.ValidateRestoreID(restoreID); err != nil {
		return nil, err
	}
	restore, err := escapeAdminID("restore id", restoreID)
	if err != nil {
		return nil, err
	}
	var response struct {
		AdminRestore
		APIKey json.RawMessage `json:"api_key"`
	}
	status, err := c.doAdminBackupRequestStatus(ctx, http.MethodGet,
		c.baseURL+"/v1/admin/tenants/"+source+"/restore-jobs/"+restore, publicKey, privateKey, nil, &response)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK || response.APIKey != nil {
		return nil, fmt.Errorf("expected a credential-free HTTP 200 restore job")
	}
	out := response.AdminRestore
	if out.RestoreID != restoreID {
		return nil, fmt.Errorf("restore job response id %q does not match %q", out.RestoreID, restoreID)
	}
	if out.Source.TenantID != tenantID {
		return nil, fmt.Errorf("restore job source %q does not match %q", out.Source.TenantID, tenantID)
	}
	if publishedfs.ValidateID(out.Target.TenantID) != nil || out.Target.TenantID == tenantID {
		return nil, fmt.Errorf("restore job has invalid target tenant %q", out.Target.TenantID)
	}
	if out.BackupID != "" {
		return nil, fmt.Errorf("restore job %q is not a sourced create", restoreID)
	}
	if out.Source.APIKey != "" || out.Target.APIKey != "" {
		return nil, fmt.Errorf("restore job %q unexpectedly contains credentials", restoreID)
	}
	if done, _ := AdminRestoreDone(out.Status); !done {
		switch out.Status {
		case "pending", "provisioning", "loading_rows", "copying_objects", "verifying":
		default:
			return nil, fmt.Errorf("restore job %q has an invalid status", restoreID)
		}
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
