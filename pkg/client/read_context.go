package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
)

const readContextHeader = "X-Drive9-Read-Context"

// ErrReadContext reports that the selected published file can no longer be read.
var ErrReadContext = errors.New("published read context invalid or expired")

type readSelection struct {
	token      string
	resourceID string
	etag       string
}

// IsPublishedResourceID recognizes the binding-specific identity projected by fs.
func IsPublishedResourceID(resourceID string) bool {
	return strings.HasPrefix(resourceID, "bound_")
}

func isReadRedirect(resp *http.Response) bool {
	return resp.StatusCode == http.StatusFound || resp.StatusCode == http.StatusTemporaryRedirect
}

// requestFileRead contacts Drive9 only. A server may reissue the context on each
// response, but one logical read keeps using the first opaque context it received.
func (c *Client) requestFileRead(ctx context.Context, path, byteRange string, pinned *readSelection) (*http.Response, readSelection, error) {
	req, err := c.newFSRequest(ctx, http.MethodGet, path, "", nil)
	if err != nil {
		return nil, readSelection{}, err
	}
	req.Header.Set("X-Dat9-Extent-Read-Plan", "1")
	req.Header.Set(readContextHeader, "new")
	if byteRange != "" {
		req.Header.Set("Range", byteRange)
	}
	if pinned != nil && pinned.token != "" {
		req.Header.Set(readContextHeader, pinned.token)
		if pinned.etag != "" {
			req.Header.Set("If-Match", pinned.etag)
		}
	}
	resp, err := c.doNoRedirect(req)
	if err != nil {
		return nil, readSelection{}, err
	}
	if pinned != nil && pinned.token != "" &&
		(resp.StatusCode == http.StatusPreconditionFailed || resp.StatusCode == http.StatusNotFound) {
		defer func() { _ = resp.Body.Close() }()
		return nil, readSelection{}, fmt.Errorf("%w: %w", ErrReadContext, readError(resp))
	}
	if resp.StatusCode >= 300 && !isReadRedirect(resp) && resp.StatusCode != http.StatusRequestedRangeNotSatisfiable {
		return resp, readSelection{}, nil
	}
	selected := readSelection{
		token:      resp.Header.Get(readContextHeader),
		resourceID: resp.Header.Get("X-Dat9-Resource-ID"),
		etag:       resp.Header.Get("ETag"),
	}
	if selected.token == "new" || (selected.token != "" && selected.resourceID == "") ||
		(selected.token == "" && IsPublishedResourceID(selected.resourceID)) {
		_ = resp.Body.Close()
		return nil, readSelection{}, fmt.Errorf("%w: server returned an incomplete file selection", ErrReadContext)
	}
	if pinned != nil {
		if (pinned.token != "" || selected.token != "") &&
			(pinned.token == "" || selected.token == "" || pinned.resourceID != selected.resourceID ||
				(pinned.etag != "" && pinned.etag != selected.etag)) {
			_ = resp.Body.Close()
			return nil, readSelection{}, fmt.Errorf("%w: file selection changed", ErrReadContext)
		}
		selected = *pinned
	}
	return resp, selected, nil
}

// PublishedRead pins a published file at its consumer filesystem path.
// It can serve concurrent ranges without selecting a newer binding.
type PublishedRead struct {
	client    *Client
	path      string
	selection readSelection
}

// OpenPublishedRead selects and verifies the published identity observed during lookup.
func (c *Client) OpenPublishedRead(ctx context.Context, path, resourceID string) (*PublishedRead, error) {
	// HEAD currently returns metadata only. A one-byte Drive9 GET obtains
	// the context without downloading any presigned objects.
	resp, selection, err := c.requestFileRead(ctx, path, "bytes=0-0", nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 && !isReadRedirect(resp) && resp.StatusCode != http.StatusRequestedRangeNotSatisfiable {
		return nil, readError(resp)
	}
	if selection.token == "" || selection.resourceID != resourceID {
		return nil, fmt.Errorf("%w: file changed before open", ErrReadContext)
	}
	return &PublishedRead{client: c, path: path, selection: selection}, nil
}

// ReadAt fills dst from the selected published file or returns a read error.
func (r *PublishedRead) ReadAt(ctx context.Context, dst []byte, off int64) (int, error) {
	body, err := r.client.readStreamRange(ctx, r.path, off, int64(len(dst)), &r.selection)
	if err != nil {
		return 0, err
	}
	defer func() { _ = body.Close() }()
	return io.ReadFull(body, dst)
}

// GetExtentReadPlan fetches a page of [start, end] from the selected published
// file. Follow NextOffset or refresh a block's URL on the same handle. The
// range end is inclusive and a negative end reads through EOF.
func (r *PublishedRead) GetExtentReadPlan(ctx context.Context, start, end int64) (*ExtentReadPlan, error) {
	return r.client.getExtentReadPlan(ctx, r.path, start, end, &r.selection)
}

func (c *Client) openReadRedirect(ctx context.Context, path, byteRange string, resp *http.Response, selected readSelection) (*http.Response, error) {
	for attempt := 0; ; attempt++ {
		_ = resp.Body.Close()
		location := resp.Header.Get("Location")
		if location == "" {
			return nil, fmt.Errorf("redirect without Location header")
		}
		var headers http.Header
		if byteRange != "" {
			headers = http.Header{"Range": {byteRange}}
		}
		object, err := c.doObjectLocation(ctx, resp.Request.URL, location, headers)
		if err != nil || object.StatusCode != http.StatusForbidden || selected.token == "" || attempt != 0 {
			return object, err
		}
		_ = object.Body.Close()
		resp, _, err = c.requestFileRead(ctx, path, byteRange, &selected)
		if err != nil {
			return nil, err
		}
		if !isReadRedirect(resp) {
			defer func() { _ = resp.Body.Close() }()
			if resp.StatusCode >= 300 {
				return nil, readError(resp)
			}
			return nil, fmt.Errorf("%w: expected a new object URL", ErrReadContext)
		}
	}
}
