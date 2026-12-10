package client

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/mem9-ai/drive9/pkg/pathutil"
	"github.com/mem9-ai/drive9/pkg/viewprotocol"
)

const (
	publishedSmallDirPageSize         = 128
	publishedSmallDirMaxPages         = 8
	publishedSmallDirMaxPageBytes     = 1 << 20
	publishedSmallDirMaxListBytes     = 2 << 20
	publishedSmallDirPageTimeout      = 4 * time.Second
	publishedSmallDirCheckpointPage   = 4
	publishedSmallDirFenceReserve     = 500 * time.Millisecond
	publishedSmallDirMaxFile          = 50_000
	publishedSmallDirMaxBatchBytes    = 1 << 20
	publishedSmallDirMaxBatchResponse = 4 << 20 // Base64 data and JSON metadata.
)

// ErrPublishedBindingChanged reports that the expected binding was replaced or removed.
var ErrPublishedBindingChanged = errors.New("published binding changed")

// PublishedSmallDir holds verified directory rows and their confirmed binding.
// When Complete is false, Entries is a nonempty prefix of the directory and
// cannot establish that other names are absent.
type PublishedSmallDir struct {
	Binding  LayerBinding
	Entries  []FileInfo
	Complete bool
}

// PublishedSmallDirEntry pairs listing metadata with optional complete inline bytes.
// Complete distinguishes a successfully fetched empty file from a cache miss.
type PublishedSmallDirEntry struct {
	FileInfo
	Data     []byte
	Complete bool
}

// ListPublishedSmallDir walks one bounded directory under a workspace binding.
// It can return a prefix if a page fails or the walk reaches its budget. Every
// returned row is from a fully decoded page and the binding is confirmed again.
// onPrefix callbacks receive a confirmed copy after the fourth nonterminal
// page, before the next request. The caller must discard the checkpoint if the
// walk ends with an error.
// A mount must also check its own view generation before using the result.
func (c *Client) ListPublishedSmallDir(ctx context.Context, binding, dir string, onPrefix ...func(PublishedSmallDir)) (PublishedSmallDir, error) {
	if err := c.validatePublishedSmallDirPath(binding, dir); err != nil {
		return PublishedSmallDir{}, err
	}
	before, err := c.GetLayerBindingFresh(ctx, binding)
	if err != nil {
		return PublishedSmallDir{}, err
	}
	query := url.Values{"list": {"1"}, "limit": {strconv.Itoa(publishedSmallDirPageSize)}}
	return c.walkPublishedDirectory(ctx, dir, before, nil, func(ctx context.Context, after string, limit int64) (listPage, error) {
		if after != "" {
			query.Set("after", after)
		}
		return c.listOnePageCtx(ctx, dir, "?"+query.Encode(), ListOptions{MaxResponseBytes: limit}, true)
	}, onPrefix)
}

func (c *Client) walkPublishedDirectory(ctx context.Context, dir string, before LayerBinding, first *listPage,
	load func(context.Context, string, int64) (listPage, error), onPrefix []func(PublishedSmallDir),
) (PublishedSmallDir, error) {
	listCtx := ctx
	if deadline, ok := ctx.Deadline(); ok {
		reserve := min(publishedSmallDirFenceReserve, max(0, time.Until(deadline))/4)
		var cancel context.CancelFunc
		listCtx, cancel = context.WithDeadline(ctx, deadline.Add(-reserve))
		defer cancel()
	}
	remaining := int64(publishedSmallDirMaxListBytes)
	result := PublishedSmallDir{Binding: before, Entries: make([]FileInfo, 0)}
	names := make(map[string]bool)
	cursors := make(map[string]bool)
	checkpoints := slices.ContainsFunc(onPrefix, func(fn func(PublishedSmallDir)) bool { return fn != nil })
	var after string
	retried := false
	readPage := func() (listPage, error) {
		pageCtx, cancel := context.WithTimeout(listCtx, publishedSmallDirPageTimeout)
		defer cancel()
		return load(pageCtx, after, min(remaining, publishedSmallDirMaxPageBytes))
	}
	for pageIndex := range publishedSmallDirMaxPages {
		if remaining <= 0 {
			break
		}
		var page listPage
		var err error
		if pageIndex == 0 && first != nil {
			page = *first
		} else {
			page, err = readPage()
			if first != nil && !retried && listCtx.Err() == nil && errors.Is(err, context.DeadlineExceeded) {
				// Retry a timed-out continuation once, at the same cursor.
				retried = true
				page, err = readPage()
			}
		}
		if err != nil {
			if len(result.Entries) == 0 || !publishedSmallDirInterrupted(err) {
				return PublishedSmallDir{}, err
			}
			break
		}
		remaining -= page.bytes
		if page.entries == nil || len(page.entries) > publishedSmallDirPageSize || page.nextCursor != "" ||
			(page.next != "" && len(page.entries) == 0) {
			return PublishedSmallDir{}, fmt.Errorf("invalid listing page in published directory %q", dir)
		}
		for _, entry := range page.entries {
			if !validPublishedDirName(entry.Name) || names[entry.Name] {
				return PublishedSmallDir{}, fmt.Errorf("invalid or duplicate entry %q in published directory %q", entry.Name, dir)
			}
			names[entry.Name] = true
			result.Entries = append(result.Entries, entry)
		}
		if page.next == "" {
			result.Complete = true
			if first != nil && pageIndex == 0 {
				return result, nil // The combined response selected the whole directory atomically.
			}
			break
		}
		if cursors[page.next] {
			return PublishedSmallDir{}, fmt.Errorf("repeated listing cursor in published directory %q", dir)
		}
		cursors[page.next] = true
		after = page.next
		if checkpoints && pageIndex+1 == publishedSmallDirCheckpointPage {
			fenceCtx, cancel := context.WithTimeout(listCtx, publishedSmallDirPageTimeout)
			err := c.confirmPublishedBinding(fenceCtx, before)
			cancel()
			if err != nil {
				return PublishedSmallDir{}, err
			}
			for _, notify := range onPrefix {
				if notify != nil {
					prefix := result
					prefix.Entries = slices.Clone(result.Entries)
					notify(prefix)
				}
			}
		}
	}
	if err := c.confirmPublishedBinding(ctx, before); err != nil {
		return PublishedSmallDir{}, err
	}
	return result, nil
}

func publishedSmallDirInterrupted(err error) bool {
	var statusErr *StatusError
	var transportErr net.Error
	return errors.Is(err, ErrListResponseTooLarge) || errors.Is(err, context.DeadlineExceeded) ||
		errors.As(err, &statusErr) || errors.As(err, &transportErr)
}

// ReadPublishedSmallBatch reads one bounded group of published regular files
// selected from a confirmed listing. Individual read misses retain their
// metadata with Complete unset. A binding change discards the entire result.
func (c *Client) ReadPublishedSmallBatch(ctx context.Context, binding LayerBinding, dir string, files []FileInfo, maxFileBytes, maxBytes int64) ([]PublishedSmallDirEntry, error) {
	if err := c.validatePublishedSmallDirPath(binding.Path, dir); err != nil {
		return nil, err
	}
	if !viewprotocol.IsCanonicalLayerID(binding.LayerID) || !strongBindingETag(binding.ETag) {
		return nil, fmt.Errorf("invalid published binding revision for %q", binding.Path)
	}
	if len(files) > MaxBatchReadSmallPaths || maxFileBytes < 0 || maxBytes < 0 {
		return nil, fmt.Errorf("invalid published small batch limits")
	}
	maxFileBytes = min(maxFileBytes, publishedSmallDirMaxFile)
	maxBytes = min(maxBytes, publishedSmallDirMaxBatchBytes)
	paths := make([]string, 0, len(files))
	names := make(map[string]bool, len(files))
	maxSelectedBytes := int64(1) // A server request max_bytes of zero means its default.
	for _, file := range files {
		mode := file.Mode & syscall.S_IFMT
		if !validPublishedDirName(file.Name) || names[file.Name] || file.IsDir || !file.HasMode ||
			(mode != 0 && mode != syscall.S_IFREG) || !IsPublishedResourceID(file.ResourceID) ||
			file.Revision <= 0 || file.Size < 0 || file.Size > maxFileBytes {
			return nil, fmt.Errorf("invalid published small file %q in %q", file.Name, dir)
		}
		names[file.Name] = true
		paths = append(paths, pathutil.JoinPath(dir, file.Name))
		maxSelectedBytes = max(maxSelectedBytes, file.Size)
	}
	// Bound every file by the same server cap even if a concurrent switch
	// changes one or more listed sizes before the POST.
	if maxSelectedBytes*int64(len(paths)) > maxBytes {
		return nil, fmt.Errorf("published small batch exceeds %d bytes", maxBytes)
	}
	results, err := c.batchReadSmallCtx(ctx, paths, maxSelectedBytes, publishedSmallDirMaxBatchResponse)
	if err != nil {
		return nil, err
	}
	if err := c.confirmPublishedBinding(ctx, binding); err != nil {
		return nil, err
	}
	entries := make([]PublishedSmallDirEntry, len(files))
	for i, result := range results {
		e := &entries[i]
		e.FileInfo = files[i]
		if result.Status == http.StatusOK && result.Error == "" && result.Revision == e.Revision &&
			result.Size == e.Size && int64(len(result.Data)) == e.Size {
			e.Data, e.Complete = result.Data, true
		}
	}
	return entries, nil
}

func (c *Client) validatePublishedSmallDirPath(binding, dir string) error {
	canonicalBinding, bindingErr := pathutil.Canonicalize(binding)
	canonicalDir, dirErr := pathutil.Canonicalize(dir)
	if bindingErr != nil || canonicalBinding != binding || binding == "/" || dirErr != nil || canonicalDir != dir ||
		!viewprotocol.PathWithinBaseRoot(binding, dir) || c.view.LayerID != "" {
		return fmt.Errorf("published small directory must be within an exact workspace binding")
	}
	return nil
}

func (c *Client) confirmPublishedBinding(ctx context.Context, before LayerBinding) error {
	after, err := c.GetLayerBindingFresh(ctx, before.Path)
	if IsNotFound(err) {
		return fmt.Errorf("%w: %q: %w", ErrPublishedBindingChanged, before.Path, err)
	}
	if err != nil {
		return err
	}
	if before != after {
		return fmt.Errorf("%w: %q", ErrPublishedBindingChanged, before.Path)
	}
	return nil
}

func validPublishedDirName(name string) bool {
	if name == "" || strings.ContainsRune(name, '/') {
		return false
	}
	path, err := pathutil.Canonicalize("/" + name)
	return err == nil && path == "/"+name
}

// GetLayerBindingFresh fetches and validates the current binding for a cache fence.
func (c *Client) GetLayerBindingFresh(ctx context.Context, path string) (LayerBinding, error) {
	endpoint, err := layerBindingEndpoint(path)
	if err != nil {
		return LayerBinding{}, err
	}
	var binding LayerBinding
	headers, err := c.doLayerRequest(ctx, http.MethodGet, endpoint, http.Header{"Cache-Control": {"no-cache"}}, nil, &binding)
	if err != nil {
		return LayerBinding{}, err
	}
	etags := headers.Values("ETag")
	if binding.Path != path || !viewprotocol.IsCanonicalLayerID(binding.LayerID) || len(etags) != 1 || !strongBindingETag(etags[0]) {
		return LayerBinding{}, fmt.Errorf("invalid published binding revision for %q", path)
	}
	binding.ETag = etags[0]
	return binding, nil
}

func strongBindingETag(etag string) bool {
	if len(etag) < 3 || etag[0] != '"' || etag[len(etag)-1] != '"' {
		return false
	}
	for i := 1; i < len(etag)-1; i++ {
		if b := etag[i]; b < 0x21 || b == '"' || b == 0x7f {
			return false
		}
	}
	return true
}
