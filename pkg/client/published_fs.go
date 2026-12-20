package client

import (
	"net/http"
)

// PublishedPathMiss identifies a server-confirmed absence in one Published FS.
type PublishedPathMiss struct {
	FSID string
}

func (c *Client) matchesPublishedFS(h http.Header) bool {
	ids := h.Values("X-Drive9-Published-FS-ID")
	return len(ids) == 1 && ids[0] == c.publishedFSID
}

func (c *Client) publishedMiss(h http.Header) *PublishedPathMiss {
	if c.publishedFSID == "" {
		return nil
	}
	code := h.Values("X-Drive9-Error-Code")
	if len(code) == 1 && code[0] == "PUBLISHED_PATH_NOT_FOUND" && c.matchesPublishedFS(h) {
		return &PublishedPathMiss{FSID: c.publishedFSID}
	}
	return nil
}
