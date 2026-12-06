package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"github.com/mem9-ai/drive9/pkg/viewprotocol"
)

// ErrConditionalSetMetaUnsupported indicates that the target server predates
// conditional setmeta preconditions (X-Dat9-Expected-Revision / X-Dat9-Expected-Resource).
var ErrConditionalSetMetaUnsupported = errors.New("clearing description requires a drive9 server that supports conditional setmeta preconditions")

// SetMetadataOptions selects which file metadata fields to update. A nil
// Tags map leaves the tag set unchanged; a non-nil map (including an empty
// one) replaces the user-owned tag set. A nil Description leaves the
// description unchanged; a non-nil pointer sets it (empty string clears).
// Optional ExpectedRevision (> 0) and ExpectedResourceID bind the metadata
// update to a specific object version/identity so concurrent overwrites or
// delete+recreate replacements are never clobbered.
type SetMetadataOptions struct {
	Tags               map[string]string
	Description        *string
	ExpectedRevision   int64
	ExpectedResourceID string
}

// setMetadataRequest is the wire body for POST /v1/fs/{path}?setmeta=1.
// Pointer fields distinguish "absent" (leave unchanged) from "present"
// (replace/clear).
type setMetadataRequest struct {
	Tags        *map[string]string `json:"tags,omitempty"`
	Description *string            `json:"description,omitempty"`
}

// SetMetadata updates tags and/or description of an existing file without
// rewriting its content.
func (c *Client) SetMetadata(path string, opts SetMetadataOptions) error {
	return c.SetMetadataCtx(context.Background(), path, opts)
}

// SetMetadataCtx updates tags and/or description of an existing file with
// context support.
func (c *Client) SetMetadataCtx(ctx context.Context, path string, opts SetMetadataOptions) error {
	if opts.Tags == nil && opts.Description == nil {
		return fmt.Errorf("setmeta: nothing to update")
	}
	if c.view.LayerID != "" && opts.Description != nil {
		return viewprotocol.ErrUnsupportedInLayerView
	}
	if opts.ExpectedRevision < 0 {
		return fmt.Errorf("setmeta: expected revision must be positive")
	}
	if err := validateTags(opts.Tags); err != nil {
		return err
	}
	reqBody := setMetadataRequest{Description: opts.Description}
	if opts.Tags != nil {
		reqBody.Tags = &opts.Tags
	}
	body, err := json.Marshal(reqBody)
	if err != nil {
		return err
	}
	req, err := c.newFSRequest(ctx, http.MethodPost, path, "?setmeta=1", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if opts.ExpectedRevision > 0 {
		req.Header.Set("X-Dat9-Expected-Revision", strconv.FormatInt(opts.ExpectedRevision, 10))
	}
	if opts.ExpectedResourceID != "" {
		req.Header.Set("X-Dat9-Expected-Resource", opts.ExpectedResourceID)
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

// ErrCodeInvalidExpectedRevision is the machine-readable error code returned
// by capable servers when X-Dat9-Expected-Revision is malformed or <= 0.
const ErrCodeInvalidExpectedRevision = "invalid_expected_revision"

// ProbeConditionalSetMetaCtx performs a zero-mutation preflight against
// POST /v1/fs/{path}?setmeta=1 with an empty JSON object and
// X-Dat9-Expected-Revision: 0. Capable servers validate Expected-Revision
// before checking for empty update fields and reply HTTP 400 with code
// "invalid_expected_revision" (or message mentioning Expected-Revision); older
// servers reply HTTP 400 "nothing to update..." (or 404/405/501) without
// mutating any state. Exposed as a package-level helper rather than a *Client
// method because it is an internal capability preflight for callers like MCP.
func ProbeConditionalSetMetaCtx(ctx context.Context, c *Client, path string) error {
	if c == nil {
		return errors.New("client is nil")
	}
	if c.view.LayerID != "" {
		return viewprotocol.ErrUnsupportedInLayerView
	}
	req, err := c.newFSRequest(ctx, http.MethodPost, path, "?setmeta=1", bytes.NewReader([]byte("{}")))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Dat9-Expected-Revision", "0")
	resp, err := c.do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusBadRequest {
		err := readError(resp)
		var statusErr *StatusError
		if errors.As(err, &statusErr) &&
			(statusErr.Code == ErrCodeInvalidExpectedRevision || strings.Contains(statusErr.Message, "Expected-Revision")) {
			return nil
		}
		return ErrConditionalSetMetaUnsupported
	}
	switch resp.StatusCode {
	case http.StatusNotFound, http.StatusMethodNotAllowed, http.StatusNotImplemented:
		return ErrConditionalSetMetaUnsupported
	}
	if resp.StatusCode < 300 {
		return ErrConditionalSetMetaUnsupported
	}
	return readError(resp)
}
