package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/mem9-ai/drive9/pkg/pathutil"
)

// ErrMountBootstrapUnsupported allows the caller to use the individual
// startup operations. Authorization and metadata errors must never do so.
var ErrMountBootstrapUnsupported = errors.New("mount bootstrap unsupported")

// MountBootstrap is a one-use startup snapshot of the main root.
type MountBootstrap struct {
	Tenant         tenantStatusResponse        `json:"tenant"`
	Capabilities   *V2MetaCapabilitiesResponse `json:"capabilities"`
	Root           V2MetaAttr                  `json:"root"`
	Page           *V2MetaReadDirResponse      `json:"page"`
	GitIndexAbsent bool                        `json:"git_index_absent"`
}

// MountSourceMigrated checks fresh status when no worker bootstrap will
// run. Old servers and transient errors retain the best-effort behavior of
// the legacy mount preflight. Only confirmed migration is terminal.
func MountSourceMigrated(ctx context.Context, server, apiKey, token string) bool {
	if strings.TrimSpace(server) == "" {
		return false
	}
	var c *Client
	if strings.TrimSpace(token) != "" {
		c = NewWithToken(server, token)
	} else {
		c = New(server, apiKey)
	}
	callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	state, err := c.GetMigrationState(callCtx)
	return err == nil && state == "migrated"
}

// WarmMountStatus uses one fresh status for the legacy migration check and
// the immutable client settings. A previous Warm is not a migration check.
func (c *Client) WarmMountStatus(ctx context.Context) (string, error) {
	c.statusFetchMu.Lock()
	defer c.statusFetchMu.Unlock()
	body, err := c.fetchTenantStatus(ctx)
	if err != nil {
		return "", err
	}
	_, err = c.cacheTenantStatus(body)
	return strings.TrimSpace(body.MigrationState), err
}

// MountBootstrap fetches metadata without registering a mount lease.
func (c *Client) MountBootstrap(ctx context.Context, gitIndex bool) (*MountBootstrap, error) {
	if c.view.LayerID != "" || c.publishedLayer != "" {
		return nil, ErrMountBootstrapUnsupported
	}
	payload, err := json.Marshal(struct {
		Root     string `json:"root"`
		GitIndex bool   `json:"git_index"`
	}{"/", gitIndex})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/v1/mounts:bootstrap", bytes.NewReader(payload))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.doNoRedirect(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	const maxBody = 4 << 20
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxBody {
		return nil, errors.New("mount bootstrap response too large")
	}
	if resp.StatusCode != http.StatusOK {
		// Old ServeMux and the contract server return a bare 404. Structured
		// 404s from the metadata handler are real startup errors.
		if resp.StatusCode == http.StatusNotFound && (len(data) == 0 || strings.TrimSpace(string(data)) == "404 page not found") {
			return nil, ErrMountBootstrapUnsupported
		}
		resp.Body = io.NopCloser(bytes.NewReader(data))
		err = readError(resp)
		var se *StatusError
		if resp.StatusCode == http.StatusNotImplemented && errors.As(err, &se) && se.Code == "MOUNT_BOOTSTRAP_UNSUPPORTED" {
			return nil, ErrMountBootstrapUnsupported
		}
		return nil, err
	}
	// Only an explicit empty cursor proves that the entire root was read.
	// Keep this stricter wire requirement local to bootstrap.
	var boot MountBootstrap
	wire := struct {
		*MountBootstrap
		Page *struct {
			Entries    []V2MetaDirEntry `json:"entries"`
			NextCursor *string          `json:"next_cursor"`
		} `json:"page"`
	}{MountBootstrap: &boot}
	if err := json.Unmarshal(data, &wire); err != nil {
		return nil, fmt.Errorf("decode mount bootstrap: %w", err)
	}
	if wire.Page == nil || wire.Page.NextCursor == nil {
		return nil, errors.New("missing mount bootstrap page cursor")
	}
	boot.Page = &V2MetaReadDirResponse{Entries: wire.Page.Entries, NextCursor: *wire.Page.NextCursor}
	if err := boot.validate(); err != nil {
		return nil, err
	}
	c.statusFetchMu.Lock()
	defer c.statusFetchMu.Unlock()
	if _, err := c.cacheTenantStatus(boot.Tenant); err != nil {
		return nil, err
	}
	return &boot, nil
}

func (b *MountBootstrap) validate() error {
	caps := b.Capabilities
	if b.Tenant.TenantID == "" || b.Tenant.Status == "" || b.Tenant.InlineThreshold <= 0 || b.Tenant.MaxUploadBytes <= 0 ||
		caps == nil || caps.DriveID != b.Tenant.TenantID ||
		caps.View != (V2MetaView{Kind: V2MetaViewMain}) || !slices.Contains(caps.SupportedViews, string(V2MetaViewMain)) ||
		caps.BaseRootPath != "/" || caps.RootID != "root" || b.Root.NodeID != caps.RootID || b.Root.Kind != V2MetaKindDir {
		return errors.New("invalid mount bootstrap tenant, main view or root")
	}
	if b.Page == nil || b.Page.Entries == nil || len(b.Page.Entries) > 128 {
		return errors.New("invalid mount bootstrap page")
	}
	names := make(map[string]bool, len(b.Page.Entries))
	for _, e := range b.Page.Entries {
		path, err := pathutil.Canonicalize(e.Name)
		if err != nil || e.Name == "" || pathutil.BaseName(path) != e.Name || names[e.Name] ||
			e.NodeID == "" || e.NodeID == caps.RootID || e.Attr == nil || e.Attr.NodeID != e.NodeID || e.Attr.Kind != e.Kind ||
			(e.Kind != V2MetaKindFile && e.Kind != V2MetaKindDir && e.Kind != V2MetaKindSymlink) {
			return errors.New("invalid mount bootstrap entry")
		}
		names[e.Name] = true
	}
	return nil
}
