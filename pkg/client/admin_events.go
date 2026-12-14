package client

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// AdminTenantEventsRequest selects one filesystem's recorded state changes
// through GET /v1/admin/tenants/{tenant_id}/events.
//
// The log is newest-first and paged by cursor: pass the previous page's
// NextBeforeID as BeforeID to read the page that follows it. Filters combine
// with each other and with the cursor, and none of them widens the read beyond
// the tenant named in the path.
type AdminTenantEventsRequest struct {
	TenantID   string
	PublicKey  string
	PrivateKey string
	// Types narrows the read to one or more event types. Empty means every
	// type. The server unions repeated values and rejects a value outside its
	// recorded vocabulary with HTTP 400.
	Types []string
	// Status narrows the read to one recorded outcome: started, succeeded,
	// failed, cancelled or skipped. Empty means every outcome.
	Status string
	// Author matches the recorded author byte-exactly. The server records the
	// console user's email for a JWT caller, an apikey-<public key> label, or an
	// actor kind, so the caller must send the recorded spelling.
	Author string
	// AuthorContains is a case-insensitive substring match over the same field
	// and ANDs with Author. It is a plain substring test: %, _ and \ are
	// ordinary characters rather than LIKE metacharacters.
	AuthorContains string
	// StartTime and EndTime bound created_at inclusively. Nil means no bound on
	// that side. Both are instants: the client sends the UTC RFC3339 spelling, so
	// a time carrying a +08:00 location selects the same rows as its UTC form.
	StartTime *time.Time
	EndTime   *time.Time
	// Limit is the page size. Zero uses the server default (50); the server
	// clamps values above its maximum (200).
	Limit int
	// BeforeID is the exclusive cursor: only events older than this id come
	// back. Zero (the absent cursor) reads the newest page.
	BeforeID uint64
}

// AdminTenantEventResource names the object an event changed when that object
// is narrower than the filesystem itself (a token, an object namespace).
// Filesystem-level events omit it because the tenant id in the request path
// already names their subject.
type AdminTenantEventResource struct {
	Kind string `json:"kind"`
	ID   string `json:"id,omitempty"`
	Name string `json:"name,omitempty"`
}

// AdminTenantEvent is one entry of a filesystem's event log. Every recorded
// operation appears as a "started" row plus exactly one terminal row, so a page
// of "what happened" reads as pairs that share Detail.operation_id.
type AdminTenantEvent struct {
	ID        uint64                    `json:"id"`
	Type      string                    `json:"type"`
	CreatedAt time.Time                 `json:"created_at"`
	Status    string                    `json:"status"`
	Author    string                    `json:"author,omitempty"`
	Summary   string                    `json:"summary"`
	Resource  *AdminTenantEventResource `json:"resource,omitempty"`
	// Detail is the structured context the write side recorded: the resource
	// the event changed plus the resulting values. It is optional, and its keys
	// depend on the event type.
	Detail json.RawMessage `json:"detail,omitempty"`
}

// AdminTenantEventsResponse is one page of the event log. Total counts the
// readable events matching the request (the whole log without filters) and does
// not depend on the cursor, so every page of one walk reports the same total.
// NextBeforeID is present only when a full page came back.
type AdminTenantEventsResponse struct {
	Events       []AdminTenantEvent `json:"events"`
	Total        int64              `json:"total"`
	NextBeforeID uint64             `json:"next_before_id,omitempty"`
}

// AdminListTenantEvents reads one page of a filesystem's event log (newest
// first). It authorizes with TiDB Cloud control-plane credentials, which are
// what the admin tenant routes expect.
func (c *Client) AdminListTenantEvents(ctx context.Context, query AdminTenantEventsRequest) (*AdminTenantEventsResponse, error) {
	tenantID := strings.TrimSpace(query.TenantID)
	if tenantID == "" {
		return nil, fmt.Errorf("tenant id is required")
	}
	params := url.Values{}
	for _, eventType := range query.Types {
		eventType = strings.TrimSpace(eventType)
		if eventType == "" {
			continue
		}
		params.Add("type", eventType)
	}
	if status := strings.TrimSpace(query.Status); status != "" {
		params.Set("status", status)
	}
	if author := strings.TrimSpace(query.Author); author != "" {
		params.Set("author", author)
	}
	if contains := strings.TrimSpace(query.AuthorContains); contains != "" {
		params.Set("author_contains", contains)
	}
	if query.StartTime != nil {
		params.Set("start_time", query.StartTime.UTC().Format(time.RFC3339Nano))
	}
	if query.EndTime != nil {
		params.Set("end_time", query.EndTime.UTC().Format(time.RFC3339Nano))
	}
	if query.Limit > 0 {
		params.Set("limit", strconv.Itoa(query.Limit))
	}
	if query.BeforeID > 0 {
		params.Set("before_id", strconv.FormatUint(query.BeforeID, 10))
	}
	target := c.baseURL + "/v1/admin/tenants/" + url.PathEscape(tenantID) + "/events"
	if encoded := params.Encode(); encoded != "" {
		target += "?" + encoded
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return nil, fmt.Errorf("create admin tenant events request: %w", err)
	}
	setQuotaHeaders(req, query.PublicKey, query.PrivateKey)
	resp, err := c.do(req)
	if err != nil {
		return nil, fmt.Errorf("admin tenant events request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		return nil, readError(resp)
	}
	var out AdminTenantEventsResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, fmt.Errorf("decode admin tenant events response: %w", err)
	}
	return &out, nil
}
