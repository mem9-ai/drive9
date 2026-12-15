package client

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/mem9-ai/drive9/pkg/pathutil"
)

const (
	publishedSmallDirPageSize         = 128
	publishedSmallDirMaxPages         = 8
	publishedSmallDirMaxPageBytes     = 1 << 20
	publishedSmallDirMaxListBytes     = 2 << 20
	publishedSmallDirPageTimeout      = 4 * time.Second
	publishedSmallDirCheckpointPage   = 4
	publishedSmallDirMaxFile          = 50_000
	publishedSmallDirMaxBatchBytes    = 1 << 20
	publishedSmallDirMaxBatchResponse = 4 << 20 // Base64 data and JSON metadata.
)

// ErrPublishedViewChanged indicates mismatched directory or layer identity.
var ErrPublishedViewChanged = errors.New("published layer or directory changed")

// PublishedSmallDir holds verified directory rows from a single layer.
// When Complete is false, Entries is a nonempty prefix of the directory and
// cannot establish that other names are absent.
type PublishedSmallDir struct {
	LayerID  string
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

// ListPublishedSmallDir walks a bounded directory in the selected published layer.
// A checkpoint after page four can serve positive entries while the walk continues.
func (c *Client) ListPublishedSmallDir(ctx context.Context, dir string, onPrefix ...func(PublishedSmallDir)) (PublishedSmallDir, error) {
	first, err := c.LookupPublished(ctx, dir)
	if err != nil {
		return PublishedSmallDir{}, err
	}
	return c.CompletePublishedLookup(ctx, dir, first, onPrefix...)
}

func (c *Client) walkPublishedDirectory(ctx context.Context, dir string, first listPage,
	load func(context.Context, string, int64) (listPage, error), onPrefix []func(PublishedSmallDir),
) (PublishedSmallDir, error) {
	remaining := int64(publishedSmallDirMaxListBytes)
	result := PublishedSmallDir{LayerID: c.publishedLayer, Entries: make([]FileInfo, 0)}
	names := make(map[string]bool)
	cursors := make(map[string]bool)
	checkpoints := slices.ContainsFunc(onPrefix, func(fn func(PublishedSmallDir)) bool { return fn != nil })
	var after string
	retried := false
	readPage := func() (listPage, error) {
		pageCtx, cancel := context.WithTimeout(ctx, publishedSmallDirPageTimeout)
		defer cancel()
		return load(pageCtx, after, min(remaining, publishedSmallDirMaxPageBytes))
	}
	for pageIndex := range publishedSmallDirMaxPages {
		if remaining <= 0 {
			break
		}
		var page listPage
		var err error
		if pageIndex == 0 {
			page = first
		} else {
			page, err = readPage()
			if !retried && ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded) {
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
			break
		}
		if cursors[page.next] {
			return PublishedSmallDir{}, fmt.Errorf("repeated listing cursor in published directory %q", dir)
		}
		cursors[page.next] = true
		after = page.next
		if checkpoints && pageIndex+1 == publishedSmallDirCheckpointPage {
			for _, notify := range onPrefix {
				if notify != nil {
					prefix := result
					prefix.Entries = slices.Clone(result.Entries)
					notify(prefix)
				}
			}
		}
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
// metadata with Complete unset. The layer ID must match the listing.
func (c *Client) ReadPublishedSmallBatch(ctx context.Context, layerID, dir string, files []FileInfo, maxFileBytes, maxBytes int64) ([]PublishedSmallDirEntry, error) {
	if err := c.validatePublishedSmallDirPath(dir); err != nil {
		return nil, err
	}
	if layerID != c.publishedLayer {
		return nil, ErrPublishedViewChanged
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

func (c *Client) validatePublishedSmallDirPath(dir string) error {
	canonical, err := pathutil.Canonicalize(dir)
	if c.publishedLayer == "" || err != nil || canonical != dir {
		return fmt.Errorf("expected a canonical path in a published layer, got %q", dir)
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

func strongPublishedETag(etag string) bool {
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
