package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

const legacyReadContextHeader = "X-Drive9-Read-Context"

// ErrReadContext reports that the selected published file can no longer be read.
var ErrReadContext = errors.New("invalid published file selection")

type readSelection struct {
	fixed      bool
	resourceID string
	etag       string
	revision   int64
	size       int64 // -1 until the published length is established
}

func isReadRedirect(resp *http.Response) bool {
	return resp.StatusCode == http.StatusFound || resp.StatusCode == http.StatusTemporaryRedirect
}

// Published continuations use the same Published FS client and file ETag.
func (c *Client) requestFileRead(ctx context.Context, path, byteRange string, pinned *readSelection) (*http.Response, readSelection, error) {
	req, err := c.newFSRequest(ctx, http.MethodGet, path, "", nil)
	if err != nil {
		return nil, readSelection{}, err
	}
	req.Header.Set("X-Dat9-Extent-Read-Plan", "1")
	if byteRange != "" {
		req.Header.Set("Range", byteRange)
	}
	if pinned != nil && pinned.fixed {
		req.Header.Set("If-Match", pinned.etag)
	}
	resp, err := c.doNoRedirect(req)
	if err != nil {
		return nil, readSelection{}, err
	}
	if pinned != nil && pinned.fixed &&
		(resp.StatusCode == http.StatusPreconditionFailed || resp.StatusCode == http.StatusNotFound) {
		defer func() { _ = resp.Body.Close() }()
		return nil, readSelection{}, fmt.Errorf("%w: %w", ErrReadContext, readError(resp))
	}
	if resp.StatusCode >= 300 && !isReadRedirect(resp) && resp.StatusCode != http.StatusRequestedRangeNotSatisfiable {
		return resp, readSelection{}, nil
	}
	selected := readSelection{
		resourceID: resp.Header.Get("X-Dat9-Resource-ID"),
		etag:       resp.Header.Get("ETag"),
	}
	selected.fixed = c.publishedFSID != ""
	if selected.fixed {
		// Only byte responses supply a logical payload length here.
		selected.size = -1
		if ContentLayout(resp.Header.Get("X-Dat9-Content-Layout")) != ContentLayoutExtent {
			switch resp.StatusCode {
			case http.StatusOK:
				selected.size = resp.ContentLength
			case http.StatusPartialContent:
				_, total, ok := strings.Cut(resp.Header.Get("Content-Range"), "/")
				if ok && isDecimalDigits(total) {
					selected.size, err = strconv.ParseInt(total, 10, 64)
					if err != nil {
						_ = resp.Body.Close()
						return nil, readSelection{}, ErrReadContext
					}
				}
			}
		}
		if pinned != nil && (selected.size < 0 || pinned.size < 0) {
			selected.size = pinned.size
		}
		selected.revision, err = strconv.ParseInt(resp.Header.Get("X-Dat9-Revision"), 10, 64)
		if err != nil || selected.revision <= 0 || len(resp.Header.Values("X-Dat9-Revision")) != 1 ||
			len(resp.Header.Values("ETag")) != 1 || len(resp.Header.Values("X-Dat9-Resource-ID")) != 1 {
			_ = resp.Body.Close()
			return nil, readSelection{}, fmt.Errorf("%w: missing or ambiguous published identity", ErrReadContext)
		}
	}
	// Reject legacy redirect selections. Only an explicit ID and ETag may pin a published read.
	if resp.Header.Get(legacyReadContextHeader) != "" ||
		selected.fixed && (selected.resourceID == "" || !strongPublishedETag(selected.etag)) ||
		pinned != nil && *pinned != selected {
		_ = resp.Body.Close()
		return nil, readSelection{}, fmt.Errorf("%w: invalid published file selection", ErrReadContext)
	}
	return resp, selected, nil
}

// PublishedRead pins a published file at its drive-relative path.
// It can serve concurrent ranges without consulting the current mount mapping.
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
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusRequestedRangeNotSatisfiable {
		if resp.Header.Get("Content-Range") != "bytes */0" {
			return nil, ErrReadContext
		}
		read.selection.size = 0
	} else if read.extent {
		plan, err := decodeExtentReadPlan(resp, read.selection, 0, 0, true)
		if err != nil {
			return nil, err
		}
		read.selection.size = plan.Size
	}
	return read, nil
}

func (c *Client) openPublishedRead(ctx context.Context, path, resourceID, byteRange string) (*PublishedRead, *http.Response, error) {
	if c.publishedFSID == "" || resourceID == "" {
		return nil, nil, ErrReadContext
	}
	resp, selection, err := c.requestFileRead(ctx, path, byteRange, nil)
	if err != nil {
		return nil, nil, err
	}
	if resp.StatusCode >= 300 && !isReadRedirect(resp) && resp.StatusCode != http.StatusRequestedRangeNotSatisfiable {
		defer func() { _ = resp.Body.Close() }()
		return nil, nil, readError(resp)
	}
	if !selection.fixed || selection.resourceID != resourceID {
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
	if read.selection.size >= 0 && read.selection.size != size {
		return nil, seed, ErrReadContext
	}
	read.selection.size = size
	if resp.StatusCode == http.StatusRequestedRangeNotSatisfiable {
		if size != 0 || resp.Header.Get("Content-Range") != "bytes */0" {
			return nil, seed, readError(resp)
		}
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
		if err != nil && !errors.Is(err, ErrExtentReadPlanTooLarge) {
			return nil, seed, err
		}
		seed.Plan = plan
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
	if !r.extent || !strongPublishedETag(r.selection.etag) {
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
		if err != nil || object.StatusCode != http.StatusForbidden || !selected.fixed || attempt != 0 {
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
