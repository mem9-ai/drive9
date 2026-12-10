package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"syscall"

	"github.com/mem9-ai/drive9/pkg/viewprotocol"
)

// ErrPublishedLookupUnsupported reports an ordinary LIST response from a server
// that does not supply the combined lookup entry and its binding selection.
var ErrPublishedLookupUnsupported = errors.New("published lookup listing not supported")

// PublishedLookupPage describes an entry and the first page of its directory.
type PublishedLookupPage struct {
	Binding LayerBinding
	Entry   FileInfo
	Entries []FileInfo
	Next    string
	bytes   int64
}

// LookupPublished obtains the entry and first page from one binding snapshot.
// A proven 404 returns the selected binding alongside the status error.
func (c *Client) LookupPublished(ctx context.Context, binding, path string) (PublishedLookupPage, error) {
	if err := c.validatePublishedSmallDirPath(binding, path); err != nil || strings.HasSuffix(path, "/") {
		return PublishedLookupPage{}, fmt.Errorf("invalid published lookup path %q", path)
	}
	ctx, cancel := context.WithTimeout(ctx, publishedSmallDirPageTimeout)
	defer cancel()
	return c.publishedLookupPage(ctx, binding, path, "", publishedSmallDirMaxPageBytes)
}

func (c *Client) publishedLookupPage(ctx context.Context, binding, path, after string, limit int64) (PublishedLookupPage, error) {
	query := url.Values{"list": {"1"}, "lookup": {"1"}, "limit": {strconv.Itoa(publishedSmallDirPageSize)}}
	if after != "" {
		query.Set("after", after)
	}
	page, err := c.listOnePageCtx(ctx, path, "?"+query.Encode(), ListOptions{MaxResponseBytes: limit}, true)
	selection, headerErr := publishedBindingHeaders(page.headers, binding)
	if err != nil {
		if headerErr == nil && IsNotFound(err) && publishedPathMiss(page.headers) != nil {
			return PublishedLookupPage{Binding: selection}, err
		}
		return PublishedLookupPage{}, err
	}
	if len(page.entry) == 0 {
		return PublishedLookupPage{}, ErrPublishedLookupUnsupported
	}
	if headerErr != nil {
		return PublishedLookupPage{}, headerErr
	}
	var entry FileInfo
	if err := json.Unmarshal(page.entry, &entry); err != nil {
		return PublishedLookupPage{}, err
	}
	mode := entry.Mode & syscall.S_IFMT
	if !entry.HasMode || !IsPublishedResourceID(entry.ResourceID) || entry.Size < 0 ||
		(entry.IsDir && mode != 0 && mode != syscall.S_IFDIR) ||
		(!entry.IsDir && mode != 0 && mode != syscall.S_IFREG && mode != syscall.S_IFLNK) ||
		page.entries == nil || len(page.entries) > publishedSmallDirPageSize || page.nextCursor != "" ||
		(page.next != "" && len(page.entries) == 0) || (!entry.IsDir && len(page.entries) != 0) {
		return PublishedLookupPage{}, fmt.Errorf("invalid published lookup page for %q", path)
	}
	for _, row := range page.entries {
		if !validPublishedDirName(row.Name) || !row.HasMode || !IsPublishedResourceID(row.ResourceID) || row.Size < 0 {
			return PublishedLookupPage{}, fmt.Errorf("invalid published lookup child %q", row.Name)
		}
	}
	return PublishedLookupPage{Binding: selection, Entry: entry, Entries: page.entries, Next: page.next, bytes: page.bytes}, nil
}

// CompletePublishedLookup continues a previously selected directory without
// requesting its first page again. Only a terminal page establishes absence.
func (c *Client) CompletePublishedLookup(ctx context.Context, path string, first PublishedLookupPage, onPrefix func(PublishedSmallDir)) (PublishedSmallDir, error) {
	if err := c.validatePublishedSmallDirPath(first.Binding.Path, path); err != nil {
		return PublishedSmallDir{}, err
	}
	if !first.Entry.IsDir {
		return PublishedSmallDir{}, fmt.Errorf("published lookup is not a directory: %q", path)
	}
	initial := listPage{entries: first.Entries, next: first.Next, bytes: first.bytes}
	return c.walkPublishedDirectory(ctx, path, first.Binding, &initial, func(ctx context.Context, after string, limit int64) (listPage, error) {
		page, err := c.publishedLookupPage(ctx, first.Binding.Path, path, after, limit)
		if err != nil {
			var status *StatusError
			if page.Binding.Path != "" || (errors.As(err, &status) &&
				status.StatusCode == http.StatusConflict && status.Code == viewprotocol.CodeLayerViewChanged) {
				return listPage{}, ErrPublishedBindingChanged
			}
			return listPage{}, err
		}
		if page.Binding != first.Binding || page.Entry != first.Entry {
			return listPage{}, ErrPublishedBindingChanged
		}
		return listPage{entries: page.Entries, next: page.Next, bytes: page.bytes}, nil
	}, []func(PublishedSmallDir){onPrefix})
}
