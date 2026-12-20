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

	"github.com/mem9-ai/drive9/pkg/pathutil"
)

// listPageSize is how many entries the client asks for when it has to walk a
// directory. It matches the server's own single-response ceiling, so a large
// directory takes as few round trips as the server allows.
const listPageSize = 10000

// ErrListResponseTooLarge reports that a bounded directory listing exceeded
// the caller's response-byte limit.
var ErrListResponseTooLarge = errors.New("list response too large")

// ListOptions configures one directory listing.
type ListOptions struct {
	// MaxResponseBytes bounds each response the listing consumes, not the walk: a
	// directory the server answers in pages is read page by page, so the bound
	// applies to every page separately.
	MaxResponseBytes int64
	// Limit caps the entries returned. A walk above the server's single-response
	// bound also uses it as the page size, which makes it the only cap on how much
	// the walk fetches.
	Limit int
	// SinglePage stops the walk after the first page the server sends.
	SinglePage bool
}

// ListResult contains a directory listing and the number of response bytes
// consumed while decoding it, refusals and every page included. The listing is
// complete unless Limit or SinglePage cut it short.
type ListResult struct {
	Entries       []FileInfo
	ResponseBytes int64
}

// List returns the entries in a directory.
func (c *Client) List(path string) ([]FileInfo, error) {
	return c.ListCtx(context.Background(), path)
}

// ListCtx returns the entries in a directory with context support. The listing
// is complete: a directory the server answers in pages is walked to the end.
// Use ListWithOptionsCtx to bound it.
func (c *Client) ListCtx(ctx context.Context, path string) ([]FileInfo, error) {
	result, err := c.ListWithOptionsCtx(ctx, path, ListOptions{})
	return result.Entries, err
}

// ListWithOptionsCtx returns a directory listing with optional response bounds.
//
// The first request is the bare "?list=1" every server understands, so a
// directory the server answers in one response costs exactly one round trip and
// a server that predates paged listings keeps its current behaviour. A server
// that bounds one response refuses an over-large directory with 413; this then
// walks the directory with ?limit/?after and concatenates the pages, so callers
// (ls, readdir, WebDAV, recursive copy, the migration inventory) still get the
// whole directory instead of a refusal. A layer view is assembled by the
// gateway and pages with its own ?cursor/?next_cursor pair instead.
//
// MaxResponseBytes bounds each response, not the walk; ResponseBytes reports
// what the whole walk consumed, refusals included. Limit is the only cap on how
// much a walk fetches, and SinglePage stops the walk after the first page. When
// Limit > 0 and the initial bare ?list=1 HTTP 200 body exceeds MaxResponseBytes,
// ListWithOptionsCtx falls back to bounded ?limit/?after pages (enforcing
// MaxResponseBytes per page) rather than surfacing ErrListResponseTooLarge, so
// Limit callers that need to distinguish partial from complete listings should
// request limit+1 entries and report truncation.
//
// Walking a directory above that bound costs 1 + ceil(n/10000) requests: the
// refused bare request, for which the server reads 10001 rows and discards them,
// then one page per 10000 entries. A server that advertises paging up front would
// remove the refusal, but nothing does yet.
func (c *Client) ListWithOptionsCtx(ctx context.Context, path string, opts ListOptions) (ListResult, error) {
	// Published ordinary LIST uses directory spelling on every page.
	// The separate lookup walk keeps its slashless path and cursor.
	if c.publishedFSID != "" {
		dir, err := pathutil.CanonicalizeDir(path)
		if err != nil {
			return ListResult{}, fmt.Errorf("%w: %w", ErrInvalidPath, err)
		}
		path = dir
	}
	var (
		allEntries []FileInfo
		totalBytes int64
		cursor     string // layer-view cursor: ?cursor= / "next_cursor"
		after      string // server page cursor: ?after= / "next"
		pageSize   int    // server page size; zero keeps the single-request shape
	)
	// seen holds every cursor accepted so far, of either kind: a server that
	// cycles a->b->a never repeats its own previous cursor, so only the whole
	// set tells a live walk from a spin.
	seen := make(map[string]struct{})
	for {
		rawQuery := "?list=1"
		if c.view.LayerID != "" {
			if opts.Limit > 0 {
				rawQuery += "&limit=" + strconv.Itoa(min(opts.Limit-len(allEntries), 1000))
			}
			if cursor != "" {
				rawQuery += "&cursor=" + url.QueryEscape(cursor)
			}
		} else if pageSize > 0 {
			// Never ask for more than the caller still wants: a Limit of 10001
			// otherwise pays for two full pages and discards 9999 entries.
			ask := pageSize
			if remaining := opts.Limit - len(allEntries); opts.Limit > 0 && remaining < ask {
				ask = remaining
			}
			rawQuery += "&limit=" + strconv.Itoa(ask)
			if after != "" {
				rawQuery += "&after=" + url.QueryEscape(after)
			}
		}
		page, err := c.listOnePageCtx(ctx, path, rawQuery, opts, false)
		totalBytes += page.bytes
		if err != nil {
			if pageSize == 0 && c.view.LayerID == "" && (isListRefusal(err) || (opts.Limit > 0 && isOversizedListBody(err))) {
				// The directory is above the server's single-response bound (or the bare
				// 200 body exceeded MaxResponseBytes when the caller only wants Limit
				// entries): walk it in bounded pages.
				pageSize = listPageSize
				continue
			}
			return ListResult{ResponseBytes: totalBytes}, err
		}
		allEntries = append(allEntries, page.entries...)
		if opts.Limit > 0 && len(allEntries) >= opts.Limit {
			allEntries = allEntries[:opts.Limit]
			break
		}
		if opts.SinglePage {
			break
		}
		next := page.next
		if c.view.LayerID != "" {
			next = page.nextCursor
		}
		if next == "" {
			break
		}
		if _, repeated := seen[next]; repeated {
			// A server that replays a cursor would make the walk spin.
			return ListResult{ResponseBytes: totalBytes}, fmt.Errorf("list %s: server repeated the cursor %q", path, next)
		}
		seen[next] = struct{}{}
		if c.view.LayerID != "" {
			cursor = next
		} else {
			// A bare response can carry a cursor before any page size was agreed;
			// the follow-up request names one.
			after, pageSize = next, listPageSize
		}
	}
	return ListResult{Entries: allEntries, ResponseBytes: totalBytes}, nil
}

// listPage is one listing response: its entries, the server page cursor ("next",
// empty when the response is complete), the layer-view cursor ("next_cursor")
// and the bytes consumed decoding it.
type listPage struct {
	entry      json.RawMessage
	headers    http.Header
	entries    []FileInfo
	next       string
	nextCursor string
	bytes      int64
}

func (c *Client) listOnePageCtx(ctx context.Context, path, rawQuery string, opts ListOptions, fresh bool) (listPage, error) {
	req, err := c.newFSRequest(ctx, http.MethodGet, path, rawQuery, nil)
	if err != nil {
		return listPage{}, err
	}
	if fresh {
		req.Header.Set("Cache-Control", "no-cache")
	}
	resp, err := c.do(req)
	if err != nil {
		return listPage{}, err
	}
	respBody := resp.Body
	defer func() { _ = respBody.Close() }()
	if resp.StatusCode >= 300 {
		if opts.MaxResponseBytes > 0 {
			body, readErr := io.ReadAll(io.LimitReader(respBody, opts.MaxResponseBytes+1))
			responseBytes := int64(len(body))
			if readErr != nil {
				return listPage{bytes: responseBytes}, readErr
			}
			if responseBytes > opts.MaxResponseBytes {
				return listPage{bytes: responseBytes}, fmt.Errorf("%w: limit %d bytes", ErrListResponseTooLarge, opts.MaxResponseBytes)
			}
			resp.Body = io.NopCloser(bytes.NewReader(body))
			return listPage{bytes: responseBytes, headers: resp.Header}, readError(resp)
		}
		// Unbounded: readError drains the body, so count it through the reader
		// instead of reading it twice.
		counted := &countingReader{reader: respBody}
		resp.Body = io.NopCloser(counted)
		err := readError(resp)
		return listPage{bytes: counted.bytes}, err
	}
	var result struct {
		Entry      json.RawMessage `json:"entry"`
		Entries    []FileInfo      `json:"entries"`
		Next       string          `json:"next"`
		NextCursor string          `json:"next_cursor"`
	}
	reader := io.Reader(respBody)
	var limited *io.LimitedReader
	if opts.MaxResponseBytes > 0 {
		limited = &io.LimitedReader{R: respBody, N: opts.MaxResponseBytes + 1}
		reader = limited
	}
	counted := &countingReader{reader: reader}
	decoder := json.NewDecoder(counted)
	if err := decoder.Decode(&result); err != nil {
		if opts.MaxResponseBytes > 0 && counted.bytes > opts.MaxResponseBytes {
			return listPage{bytes: counted.bytes}, oversizedListBodyError{err: fmt.Errorf("%w: limit %d bytes", ErrListResponseTooLarge, opts.MaxResponseBytes)}
		}
		return listPage{bytes: counted.bytes}, fmt.Errorf("decode: %w", err)
	}
	if opts.MaxResponseBytes > 0 {
		var extra any
		err := decoder.Decode(&extra)
		if counted.bytes > opts.MaxResponseBytes {
			return listPage{bytes: counted.bytes}, oversizedListBodyError{err: fmt.Errorf("%w: limit %d bytes", ErrListResponseTooLarge, opts.MaxResponseBytes)}
		}
		if !errors.Is(err, io.EOF) {
			if err == nil {
				return listPage{bytes: counted.bytes}, fmt.Errorf("decode: unexpected trailing JSON value")
			}
			return listPage{bytes: counted.bytes}, fmt.Errorf("decode: %w", err)
		}
		if limited != nil && limited.N == 0 {
			return listPage{bytes: counted.bytes}, oversizedListBodyError{err: fmt.Errorf("%w: limit %d bytes", ErrListResponseTooLarge, opts.MaxResponseBytes)}
		}
	}
	if c.publishedFSID != "" {
		for i := range result.Entries {
			if result.Entries[i].ResourceID == "" {
				return listPage{bytes: counted.bytes, headers: resp.Header}, fmt.Errorf("published FS listing omitted resource_id")
			}
			result.Entries[i].PublishedFSID = c.publishedFSID
		}
	}
	return listPage{entry: result.Entry, headers: resp.Header, entries: result.Entries, next: result.Next, nextCursor: result.NextCursor, bytes: counted.bytes}, nil
}

// listRefusalStatus is the status a server answers when a directory is above its
// single-response bound. The retry below keys off the status alone, so a 413 from
// something in front of an older server is retried once and then reports the
// paged request's error.
const listRefusalStatus = http.StatusRequestEntityTooLarge

// isListRefusal reports whether err is the listing request's 413.
func isListRefusal(err error) bool {
	var statusErr *StatusError
	return errors.As(err, &statusErr) && statusErr.StatusCode == listRefusalStatus
}

type oversizedListBodyError struct {
	err error
}

func (e oversizedListBodyError) Error() string { return e.err.Error() }
func (e oversizedListBodyError) Unwrap() error { return e.err }

func isOversizedListBody(err error) bool {
	var target oversizedListBodyError
	return errors.As(err, &target)
}

type countingReader struct {
	reader io.Reader
	bytes  int64
}

func (r *countingReader) Read(p []byte) (int, error) {
	n, err := r.reader.Read(p)
	r.bytes += int64(n)
	return n, err
}
