package client

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"syscall"
)

// PublishedLookupPage describes an entry and the first page of its directory.
type PublishedLookupPage struct {
	LayerID string
	Entry   FileInfo
	Entries []FileInfo
	Next    string
	bytes   int64
	path    string
}

// LookupPublished obtains the entry and first page from one published layer.
// A proven 404 returns the selected layer ID alongside the status error.
func (c *Client) LookupPublished(ctx context.Context, path string) (PublishedLookupPage, error) {
	if err := c.validatePublishedSmallDirPath(path); err != nil || (path != "/" && strings.HasSuffix(path, "/")) {
		return PublishedLookupPage{}, fmt.Errorf("invalid published lookup path %q", path)
	}
	ctx, cancel := context.WithTimeout(ctx, publishedSmallDirPageTimeout)
	defer cancel()
	return c.publishedLookupPage(ctx, path, "", publishedSmallDirMaxPageBytes)
}

func (c *Client) publishedLookupPage(ctx context.Context, path, after string, limit int64) (PublishedLookupPage, error) {
	query := url.Values{"list": {"1"}, "lookup": {"1"}, "limit": {strconv.Itoa(publishedSmallDirPageSize)}}
	if after != "" {
		query.Set("after", after)
	}
	page, err := c.listOnePageCtx(ctx, path, "?"+query.Encode(), ListOptions{MaxResponseBytes: limit}, true)
	if err != nil {
		if IsNotFound(err) && c.publishedMiss(page.headers) != nil {
			return PublishedLookupPage{LayerID: c.publishedLayer}, err
		}
		return PublishedLookupPage{}, err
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
	return PublishedLookupPage{LayerID: c.publishedLayer, Entry: entry, Entries: page.entries, Next: page.next, bytes: page.bytes, path: path}, nil
}

// CompletePublishedLookup continues a previously selected directory without
// requesting its first page again. Only a terminal page establishes absence.
func (c *Client) CompletePublishedLookup(ctx context.Context, path string, first PublishedLookupPage, onPrefix ...func(PublishedSmallDir)) (PublishedSmallDir, error) {
	if err := c.validatePublishedSmallDirPath(path); err != nil {
		return PublishedSmallDir{}, err
	}
	if first.LayerID != c.publishedLayer || first.path != path {
		return PublishedSmallDir{}, ErrPublishedViewChanged
	}
	if !first.Entry.IsDir {
		return PublishedSmallDir{}, fmt.Errorf("published lookup is not a directory: %q", path)
	}
	initial := listPage{entries: first.Entries, next: first.Next, bytes: first.bytes}
	return c.walkPublishedDirectory(ctx, path, initial, func(ctx context.Context, after string, limit int64) (listPage, error) {
		page, err := c.publishedLookupPage(ctx, path, after, limit)
		if err != nil {
			if page.LayerID != "" {
				return listPage{}, ErrPublishedViewChanged
			}
			return listPage{}, err
		}
		if page.LayerID != first.LayerID || page.Entry != first.Entry {
			return listPage{}, ErrPublishedViewChanged
		}
		return listPage{entries: page.Entries, next: page.Next, bytes: page.bytes}, nil
	}, onPrefix)
}
