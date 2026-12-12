package client

import (
	"context"
	"net/http"
	"net/url"

	"github.com/mem9-ai/drive9/pkg/viewprotocol"
)

// LayerPublication describes the immutable version of a published working layer.
type LayerPublication struct {
	LayerID      string `json:"layer_id"`
	BaseRootPath string `json:"base_root_path"`
	ReadOnly     bool   `json:"read_only"`
}

// PublishedPathMiss identifies a confirmed absence in a frozen layer.
type PublishedPathMiss struct {
	LayerID string
}

func (c *Client) matchesPublishedLayer(h http.Header) bool {
	ids := h.Values("X-Drive9-Published-Layer-ID")
	return len(ids) == 1 && ids[0] == c.publishedLayer
}

func (c *Client) publishedMiss(h http.Header) *PublishedPathMiss {
	if c.publishedLayer == "" {
		return nil
	}
	code := h.Values("X-Drive9-Error-Code")
	if len(code) == 1 && code[0] == "PUBLISHED_PATH_NOT_FOUND" && c.matchesPublishedLayer(h) {
		return &PublishedPathMiss{LayerID: c.publishedLayer}
	}
	return nil
}

// PublishLayer freezes a working layer identified by its canonical ID.
func (c *Client) PublishLayer(ctx context.Context, layerID string) (*LayerPublication, error) {
	if err := viewprotocol.ValidateLayerID(layerID); err != nil {
		return nil, err
	}
	var out LayerPublication
	if err := c.doLayerJSON(ctx, http.MethodPost, "/v1/layers/"+url.PathEscape(layerID)+"/publish", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}
