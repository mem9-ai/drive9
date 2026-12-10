package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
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
	extent    bool
}

// IsExtent reports whether the selected file advertises Extent plans.
func (r *PublishedRead) IsExtent() bool { return r.extent }

// PublishedReadSeed is optional data from the same GET that selects a version.
// At most one field is set. Inline and Plan start at file offset zero.
type PublishedReadSeed struct {
	Inline   []byte
	Plan     *ExtentReadPlan
	Redirect *PublishedReadRedirect
}

// PublishedReadRedirect is a presigned full-object target for one selection.
type PublishedReadRedirect struct {
	URLExpiresAt string
	owner        *PublishedRead
	objectURL    string
	size         int64
}

const maxPublishedOpenBytes = 1 << 20

// OpenPublishedRead selects and verifies the published identity observed during lookup.
func (c *Client) OpenPublishedRead(ctx context.Context, path, resourceID string) (*PublishedRead, error) {
	// HEAD currently returns metadata only. A one-byte Drive9 GET obtains
	// the context without downloading any presigned objects.
	read, resp, err := c.openPublishedRead(ctx, path, resourceID, "bytes=0-0")
	if resp != nil {
		_ = resp.Body.Close()
	}
	return read, err
}

func (c *Client) openPublishedRead(ctx context.Context, path, resourceID, byteRange string) (*PublishedRead, *http.Response, error) {
	resp, selection, err := c.requestFileRead(ctx, path, byteRange, nil)
	if err != nil {
		return nil, nil, err
	}
	if resp.StatusCode >= 300 && !isReadRedirect(resp) && resp.StatusCode != http.StatusRequestedRangeNotSatisfiable {
		defer func() { _ = resp.Body.Close() }()
		return nil, nil, readError(resp)
	}
	if selection.token == "" || selection.resourceID != resourceID {
		_ = resp.Body.Close()
		return nil, nil, fmt.Errorf("%w: file changed before open", ErrReadContext)
	}
	extent := ContentLayout(resp.Header.Get("X-Dat9-Content-Layout")) == ContentLayoutExtent
	return &PublishedRead{client: c, path: path, selection: selection, extent: extent}, resp, nil
}

// OpenPublishedReadRange selects the version and retains a bounded first range
// when the response supplies usable bytes or a reusable object plan. A valid
// selection remains usable even if the optional seed cannot be verified.
func (c *Client) OpenPublishedReadRange(ctx context.Context, path, resourceID string, size, length int64) (*PublishedRead, PublishedReadSeed, error) {
	var seed PublishedReadSeed
	if size < 0 || length < 0 || (size > 0 && length == 0) {
		return nil, seed, fmt.Errorf("invalid initial published range: size %d length %d", size, length)
	}
	length = min(length, size, maxPublishedOpenBytes)
	end := max(0, length-1)
	read, resp, err := c.openPublishedRead(ctx, path, resourceID, fmt.Sprintf("bytes=0-%d", end))
	if err != nil {
		return nil, seed, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusRequestedRangeNotSatisfiable {
		if size != 0 || resp.Header.Get("Content-Range") != "bytes */0" {
			return nil, seed, readError(resp)
		}
		return read, seed, nil
	}
	if !strongBindingETag(read.selection.etag) {
		return read, seed, nil
	}
	switch {
	case isReadRedirect(resp):
		target, err := c.resolveObjectRedirectLocation(resp.Request.URL, resp.Header.Get("Location"))
		if err == nil && validPublishedObjectURL(target) {
			seed.Redirect = &PublishedReadRedirect{
				URLExpiresAt: resp.Header.Get("X-FS-URL-Expires-At"),
				owner:        read, objectURL: target, size: size,
			}
		}
	case read.IsExtent():
		plan, err := decodeExtentReadPlan(resp, read.selection, 0, end, true)
		if err == nil && plan.Size == size && size > 0 {
			seed.Plan = plan
		}
	default:
		seed.Inline = publishedInlinePrefix(resp, size, length)
	}
	if err := ctx.Err(); err != nil {
		return nil, PublishedReadSeed{}, err
	}
	return read, seed, nil
}

func publishedInlinePrefix(resp *http.Response, size, length int64) []byte {
	if length == 0 {
		return nil
	}
	switch resp.StatusCode {
	case http.StatusPartialContent:
		if resp.Header.Get("Content-Range") != fmt.Sprintf("bytes 0-%d/%d", length-1, size) {
			return nil
		}
	case http.StatusOK:
		if length != size {
			return nil
		}
	default:
		return nil
	}
	bytes := make([]byte, length)
	if _, err := io.ReadFull(resp.Body, bytes); err != nil {
		return nil
	}
	var extra [1]byte
	if _, err := io.ReadFull(resp.Body, extra[:]); err != io.EOF {
		return nil
	}
	return bytes
}

func validPublishedObjectURL(raw string) bool {
	target, err := url.Parse(raw)
	return err == nil && target.User == nil && target.Hostname() != "" &&
		(target.Scheme == "http" || target.Scheme == "https")
}

// ReadAtRedirect fills dst from this selection's presigned object using Range.
// No Drive9 request runs here; an expired URL can be retried via ReadAt.
func (r *PublishedRead) ReadAtRedirect(ctx context.Context, dst []byte, off int64, redirect *PublishedReadRedirect) (int, error) {
	if redirect == nil || redirect.owner != r || off < 0 || off > redirect.size ||
		int64(len(dst)) > redirect.size-off {
		return 0, fmt.Errorf("invalid published object range")
	}
	if len(dst) == 0 {
		return 0, nil
	}
	body, err := r.client.FetchExtentBlockRange(ctx, redirect.objectURL, off, int64(len(dst)))
	if err != nil {
		return 0, err
	}
	defer func() { _ = body.Close() }()
	return io.ReadFull(body, dst)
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
	return r.client.getExtentReadPlan(ctx, r.path, start, end, &r.selection, false)
}

// GetExtentReadPlanBounded fetches a reusable pinned plan page subject to the
// metadata response budget. Start and end are inclusive.
func (r *PublishedRead) GetExtentReadPlanBounded(ctx context.Context, start, end int64) (*ExtentReadPlan, error) {
	if !r.extent || !strongBindingETag(r.selection.etag) {
		return nil, ErrExtentNotServed
	}
	if start < 0 || end < start {
		return nil, fmt.Errorf("invalid published extent range %d-%d", start, end)
	}
	return r.client.getExtentReadPlan(ctx, r.path, start, end, &r.selection, true)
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
