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
	"strconv"
	"strings"
	"time"
)

// ErrAdminBackupResponse marks an answer the client could not decode. It is a
// permanent error: retrying the same request cannot change the body, so a poll
// loop must report it instead of waiting for its deadline.
var ErrAdminBackupResponse = errors.New("admin backup: undecodable response")

// AdminBackup is one row of a tenant's backup catalogue. Status is the lifecycle
// state (pending|snapshotting|ready|materializing|materialized|failed) and Phase
// the finer step the worker is in, which the server reports separately.
type AdminBackup struct {
	BackupID       string     `json:"backup_id"`
	BackupName     string     `json:"backup_name,omitempty"`
	TenantID       string     `json:"tenant_id"`
	Status         string     `json:"status"`
	Phase          string     `json:"phase,omitempty"`
	SnapshotTS     *time.Time `json:"snapshot_ts,omitempty"`
	RowCount       int64      `json:"row_count"`
	ObjectCount    int64      `json:"object_count"`
	ObjectBytes    int64      `json:"object_bytes"`
	CreatedBy      string     `json:"created_by,omitempty"`
	CreatedAt      time.Time  `json:"created_at"`
	UpdatedAt      time.Time  `json:"updated_at"`
	ExpiresAt      *time.Time `json:"expires_at,omitempty"`
	MaterializedAt *time.Time `json:"materialized_at,omitempty"`
	LastError      string     `json:"last_error,omitempty"`
}

// AdminBackupList is one page of a tenant's backups, newest first. NextBefore is
// the created_at cursor for the following page and is nil on the last one.
type AdminBackupList struct {
	Items      []AdminBackup `json:"items"`
	NextBefore *time.Time    `json:"next_before,omitempty"`
}

// AdminRestoreFileSystem names one side of a restore job: the file system the
// archive came from or the one the job created. APIKey is set only on the create
// response; it is the created file system's one-time owner token and cannot be
// read again.
type AdminRestoreFileSystem struct {
	TenantID    string `json:"tenant_id"`
	DisplayName string `json:"display_name,omitempty"`
	APIKey      string `json:"api_key,omitempty"`
}

// AdminRestore is one restore job of a backup. A job is identified by the file
// system it restored from and the file system it created.
type AdminRestore struct {
	RestoreID   string                 `json:"restore_id"`
	BackupID    string                 `json:"backup_id,omitempty"`
	Source      AdminRestoreFileSystem `json:"source"`
	Target      AdminRestoreFileSystem `json:"target"`
	Status      string                 `json:"status"`
	Phase       string                 `json:"phase,omitempty"`
	CreatedBy   string                 `json:"created_by,omitempty"`
	CreatedAt   time.Time              `json:"created_at"`
	UpdatedAt   time.Time              `json:"updated_at"`
	CompletedAt *time.Time             `json:"completed_at,omitempty"`
	LastError   string                 `json:"last_error,omitempty"`
}

// AdminBackupCreateRequest overrides the generated name and retention for one backup.
type AdminBackupCreateRequest struct {
	BackupName string                `json:"backup_name,omitempty"`
	Retention  *AdminBackupRetention `json:"retention,omitempty"`
}

// AdminRestoreCreateRequest names the file system a restore creates. A restore
// never merges an archive into live metadata, so there is no target tenant to
// pass: the server provisions the new file system from these fields.
type AdminRestoreCreateRequest struct {
	// ProjectID selects the target project. Nil inherits the caller's scope.
	ProjectID   *uint64           `json:"project_id,omitempty"`
	DisplayName string            `json:"display_name,omitempty"`
	Label       map[string]string `json:"label,omitempty"`
}

// AdminRestoreList is the restore jobs of one backup, newest first.
type AdminRestoreList struct {
	Items []AdminRestore `json:"items"`
}

// AdminBackupRetention is the retention window for one backup or the tenant default.
type AdminBackupRetention struct {
	Days int `json:"days"`
}

// AdminBackupSetting is a tenant's backup configuration. Retention is the only
// group today; a later group arrives as a sibling.
type AdminBackupSetting struct {
	TenantID  string               `json:"tenant_id"`
	Retention AdminBackupRetention `json:"retention"`
}

// AdminBackupDone reports whether a backup status is terminal for a caller that
// waits. A materialized backup is still usable (its archive owns the bytes), so
// both ready and materialized count as success; failed is the only terminal
// failure.
func AdminBackupDone(status string) (done bool, ok bool) {
	switch status {
	case "ready", "materialized":
		return true, true
	case "failed":
		return true, false
	default:
		return false, false
	}
}

// AdminRestoreDone reports whether a restore status is terminal. rolled_back is
// the server's verification mismatch: the target is left failed and the operator
// must discard it, so it counts as a failure here.
func AdminRestoreDone(status string) (done bool, ok bool) {
	switch status {
	case "ready":
		return true, true
	case "failed", "rolled_back":
		return true, false
	default:
		return false, false
	}
}

// escapeAdminID validates one required path segment and escapes it. The server
// trims slashes when it splits a control-plane path, so an empty segment silently
// becomes a different endpoint (an empty backup id hits the list handler and
// decodes into a zero-value row with a nil error). Dots and separators are
// rejected for the same reason: "." and ".." reach ServeMux's path cleaner and
// produce a same-origin redirect to the parent endpoint, and a slash or backslash
// (PathEscape turns "/" into %2F, which Go decodes back before the split) addresses
// a different resource. Every required id is checked here before a request is
// built.
func escapeAdminID(kind, id string) (string, error) {
	trimmed := strings.TrimSpace(id)
	if trimmed == "" {
		return "", fmt.Errorf("admin backup: %s is required", kind)
	}
	if trimmed == "." || trimmed == ".." || strings.ContainsAny(trimmed, "/\\") {
		return "", fmt.Errorf("admin backup: %s %q is not one path segment", kind, trimmed)
	}
	return url.PathEscape(trimmed), nil
}

func (c *Client) adminBackupCollectionURL(tenantID string) (string, error) {
	segment, err := escapeAdminID("tenant id", tenantID)
	if err != nil {
		return "", err
	}
	return c.baseURL + "/v1/admin/tenants/" + segment + "/backups", nil
}

func (c *Client) adminBackupItemURL(tenantID, backupID string) (string, error) {
	base, err := c.adminBackupCollectionURL(tenantID)
	if err != nil {
		return "", err
	}
	segment, err := escapeAdminID("backup id", backupID)
	if err != nil {
		return "", err
	}
	return base + "/" + segment, nil
}

func (c *Client) adminRestoreItemURL(tenantID, backupID, restoreID string) (string, error) {
	base, err := c.adminBackupItemURL(tenantID, backupID)
	if err != nil {
		return "", err
	}
	segment, err := escapeAdminID("restore id", restoreID)
	if err != nil {
		return "", err
	}
	return base + "/restore-jobs/" + segment, nil
}

func (c *Client) adminBackupSettingURL(tenantID string) (string, error) {
	segment, err := escapeAdminID("tenant id", tenantID)
	if err != nil {
		return "", err
	}
	return c.baseURL + "/v1/admin/tenants/" + segment + "/backup-setting", nil
}

// doAdminBackupRequest is the one request path for the backup/restore API. It
// sends the TiDB Cloud headers only: c.do would also attach a tenant Bearer token
// and turn a control-plane call made from a data-plane client into the server's
// "ambiguous credentials" rejection (the same hazard admin token generation
// avoids). Cross-origin redirects are refused for the same reason, and pacing
// retries are kept.
func (c *Client) doAdminBackupRequest(ctx context.Context, method, target, publicKey, privateKey string, body, dst any, extraHeaders ...http.Header) error {
	_, err := c.doAdminBackupRequestStatus(ctx, method, target, publicKey, privateKey, body, dst, extraHeaders...)
	return err
}

func (c *Client) doAdminBackupRequestStatus(ctx context.Context, method, target, publicKey, privateKey string, body, dst any, extraHeaders ...http.Header) (int, error) {
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return 0, fmt.Errorf("admin backup: marshal request: %w", err)
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, target, reader)
	if err != nil {
		return 0, fmt.Errorf("admin backup: build request: %w", err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	setQuotaHeaders(req, publicKey, privateKey)
	for _, headers := range extraHeaders {
		for key, values := range headers {
			req.Header.Del(key)
			for _, value := range values {
				req.Header.Add(key, value)
			}
		}
	}
	// No redirect is followed: a control-plane endpoint never answers a 3xx for a
	// well-formed call, and following one would either forward the TiDB Cloud
	// credentials to another origin or let ServeMux's path cleaner redirect an id
	// like ".." into a different resource (a tenant delete, in the worst case).
	hc := *c.httpClient
	hc.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	resp, err := c.sendWithRetry(req, &hc)
	if err != nil {
		return 0, fmt.Errorf("admin backup: request %s %s: %w", method, target, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		return 0, readError(resp)
	}
	if dst == nil {
		return resp.StatusCode, nil
	}
	// Read and decode are separate so the boundary is visible: a body that stops
	// mid-transfer fails in ReadAll and is retryable, while any decode error on a
	// completely received body is a permanent malformed answer.
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, fmt.Errorf("admin backup: read %s %s response: %w", method, target, err)
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		return 0, fmt.Errorf("%w: decode %s %s: %w", ErrAdminBackupResponse, method, target, err)
	}
	return resp.StatusCode, nil
}

// AdminCreateBackup queues a backup with the server defaults.
func (c *Client) AdminCreateBackup(ctx context.Context, tenantID, publicKey, privateKey string) (*AdminBackup, error) {
	return c.AdminCreateBackupWithOptions(ctx, tenantID, AdminBackupCreateRequest{}, publicKey, privateKey)
}

// AdminCreateBackupWithOptions queues a backup without changing the tenant setting.
func (c *Client) AdminCreateBackupWithOptions(ctx context.Context, tenantID string, request AdminBackupCreateRequest, publicKey, privateKey string) (*AdminBackup, error) {
	target, err := c.adminBackupCollectionURL(tenantID)
	if err != nil {
		return nil, err
	}
	var out AdminBackup
	if err := c.doAdminBackupRequest(ctx, http.MethodPost, target, publicKey, privateKey, request, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// AdminListBackups reads one page of a tenant's backups. limit <= 0 uses the
// server default and before is the exclusive created_at cursor (zero for the
// first page).
func (c *Client) AdminListBackups(ctx context.Context, tenantID, publicKey, privateKey string, limit int, before time.Time) (*AdminBackupList, error) {
	target, err := c.adminBackupCollectionURL(tenantID)
	if err != nil {
		return nil, err
	}
	query := url.Values{}
	if limit > 0 {
		query.Set("limit", strconv.Itoa(limit))
	}
	if !before.IsZero() {
		query.Set("before", before.UTC().Format(time.RFC3339Nano))
	}
	if encoded := query.Encode(); encoded != "" {
		target += "?" + encoded
	}
	var out AdminBackupList
	if err := c.doAdminBackupRequest(ctx, http.MethodGet, target, publicKey, privateKey, nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// AdminGetBackup reads one backup of one tenant.
func (c *Client) AdminGetBackup(ctx context.Context, tenantID, backupID, publicKey, privateKey string) (*AdminBackup, error) {
	target, err := c.adminBackupItemURL(tenantID, backupID)
	if err != nil {
		return nil, err
	}
	var out AdminBackup
	if err := c.doAdminBackupRequest(ctx, http.MethodGet, target, publicKey, privateKey, nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// AdminDeleteBackup removes one backup's archive and pin records. A backup that
// is still running or still needed by an active restore is refused with 409.
func (c *Client) AdminDeleteBackup(ctx context.Context, tenantID, backupID, publicKey, privateKey string) error {
	target, err := c.adminBackupItemURL(tenantID, backupID)
	if err != nil {
		return err
	}
	return c.doAdminBackupRequest(ctx, http.MethodDelete, target, publicKey, privateKey, nil, nil)
}

// AdminCreateRestore creates a file system from one backup. The server
// provisions the target in the caller's organization and returns it with its
// one-time owner token; the source tenant may already be deleted. The target is
// created restoring, not active: it refuses every data-plane read and write
// until the job finishes and activates it, so the returned key is unusable
// until the restore is ready.
func (c *Client) AdminCreateRestore(ctx context.Context, tenantID, backupID string, request AdminRestoreCreateRequest, publicKey, privateKey string) (*AdminRestore, error) {
	base, err := c.adminBackupItemURL(tenantID, backupID)
	if err != nil {
		return nil, err
	}
	var out AdminRestore
	if err := c.doAdminBackupRequest(ctx, http.MethodPost, base+"/restore-jobs", publicKey, privateKey, request, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// AdminListRestores reads every restore the server keeps for one backup.
func (c *Client) AdminListRestores(ctx context.Context, tenantID, backupID, publicKey, privateKey string) (*AdminRestoreList, error) {
	base, err := c.adminBackupItemURL(tenantID, backupID)
	if err != nil {
		return nil, err
	}
	var out AdminRestoreList
	if err := c.doAdminBackupRequest(ctx, http.MethodGet, base+"/restore-jobs", publicKey, privateKey, nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// AdminGetRestore reads one restore of one backup.
func (c *Client) AdminGetRestore(ctx context.Context, tenantID, backupID, restoreID, publicKey, privateKey string) (*AdminRestore, error) {
	target, err := c.adminRestoreItemURL(tenantID, backupID, restoreID)
	if err != nil {
		return nil, err
	}
	var out AdminRestore
	if err := c.doAdminBackupRequest(ctx, http.MethodGet, target, publicKey, privateKey, nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// AdminGetBackupSetting reads the tenant's backup configuration.
func (c *Client) AdminGetBackupSetting(ctx context.Context, tenantID, publicKey, privateKey string) (*AdminBackupSetting, error) {
	target, err := c.adminBackupSettingURL(tenantID)
	if err != nil {
		return nil, err
	}
	var out AdminBackupSetting
	if err := c.doAdminBackupRequest(ctx, http.MethodGet, target, publicKey, privateKey, nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// AdminSetBackupRetention sets the tenant's own retention window (1..30 days).
func (c *Client) AdminSetBackupRetention(ctx context.Context, tenantID string, days int, publicKey, privateKey string) (*AdminBackupSetting, error) {
	if days < 1 || days > 30 {
		return nil, fmt.Errorf("retention must be between 1 and 30 days, got %d", days)
	}
	target, err := c.adminBackupSettingURL(tenantID)
	if err != nil {
		return nil, err
	}
	in := struct {
		Retention struct {
			Days int `json:"days"`
		} `json:"retention"`
	}{}
	in.Retention.Days = days
	var out AdminBackupSetting
	if err := c.doAdminBackupRequest(ctx, http.MethodPut, target, publicKey, privateKey, in, &out); err != nil {
		return nil, err
	}
	return &out, nil
}
