package client

import (
	"context"
	"fmt"
	"net/http"
	"net/url"

	"github.com/mem9-ai/drive9/pkg/pathutil"
	"github.com/mem9-ai/drive9/pkg/viewprotocol"
)

// LayerPublication describes the immutable version of a published working layer.
type LayerPublication struct {
	LayerID      string `json:"layer_id"`
	BaseRootPath string `json:"base_root_path"`
	ReadOnly     bool   `json:"read_only"`
}

// LayerBinding is the consumer filesystem's selection at Path.
type LayerBinding struct {
	Path    string `json:"path"`
	LayerID string `json:"layer_id"`
	ETag    string `json:"etag,omitempty"`
}

// PublishedPathMiss identifies the immutable binding selected by a missing HEAD.
type PublishedPathMiss struct {
	LayerID     string
	BindingETag string
}

func publishedPathMiss(header http.Header) *PublishedPathMiss {
	code := header.Values("X-Drive9-Error-Code")
	layer := header.Values("X-Drive9-Published-Layer-ID")
	etag := header.Values("X-Drive9-Binding-ETag")
	if len(code) != 1 || code[0] != "PUBLISHED_PATH_NOT_FOUND" ||
		len(layer) != 1 || !viewprotocol.IsCanonicalLayerID(layer[0]) ||
		len(etag) != 1 || !strongBindingETag(etag[0]) {
		return nil
	}
	return &PublishedPathMiss{LayerID: layer[0], BindingETag: etag[0]}
}

func publishedBindingHeaders(header http.Header, expectedPath string) (LayerBinding, error) {
	path := header.Values("X-Drive9-Binding-Path")
	layer := header.Values("X-Drive9-Published-Layer-ID")
	etag := header.Values("X-Drive9-Binding-ETag")
	if len(path) == 0 || len(layer) == 0 || len(etag) == 0 {
		return LayerBinding{}, ErrPublishedLookupUnsupported
	}
	if len(path) != 1 || path[0] != expectedPath ||
		len(layer) != 1 || !viewprotocol.IsCanonicalLayerID(layer[0]) ||
		len(etag) != 1 || !strongBindingETag(etag[0]) {
		return LayerBinding{}, fmt.Errorf("invalid published lookup binding for %q", expectedPath)
	}
	return LayerBinding{Path: path[0], LayerID: layer[0], ETag: etag[0]}, nil
}

type LayerBindingRequest struct {
	LayerID         string  `json:"layer_id"`
	ExpectedLayerID *string `json:"expected_layer_id"`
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

// PutLayerBinding creates a binding with a nil expectation or switches it from the expected layer ID.
func (c *Client) PutLayerBinding(ctx context.Context, path string, req LayerBindingRequest) (*LayerBinding, error) {
	if err := viewprotocol.ValidateLayerID(req.LayerID); err != nil {
		return nil, err
	}
	if req.ExpectedLayerID != nil {
		if err := viewprotocol.ValidateLayerID(*req.ExpectedLayerID); err != nil {
			return nil, fmt.Errorf("expected layer ID: %w", err)
		}
	}
	return c.layerBinding(ctx, http.MethodPut, path, req)
}

// GetLayerBinding returns the selected layer and its original, quoted ETag.
func (c *Client) GetLayerBinding(ctx context.Context, path string) (*LayerBinding, error) {
	return c.layerBinding(ctx, http.MethodGet, path, nil)
}

// DeleteLayerBinding removes the binding. A nonempty ifMatch is sent as the If-Match header.
func (c *Client) DeleteLayerBinding(ctx context.Context, path, ifMatch string) error {
	endpoint, err := layerBindingEndpoint(path)
	if err != nil {
		return err
	}
	var headers http.Header
	if ifMatch != "" {
		headers = http.Header{"If-Match": {ifMatch}}
	}
	_, err = c.doLayerRequest(ctx, http.MethodDelete, endpoint, headers, nil, nil)
	return err
}

func (c *Client) layerBinding(ctx context.Context, method, path string, body any) (*LayerBinding, error) {
	endpoint, err := layerBindingEndpoint(path)
	if err != nil {
		return nil, err
	}
	var out LayerBinding
	headers, err := c.doLayerRequest(ctx, method, endpoint, nil, body, &out)
	if err != nil {
		return nil, err
	}
	out.ETag = headers.Get("ETag")
	return &out, nil
}

func layerBindingEndpoint(path string) (string, error) {
	path, err := pathutil.Canonicalize(path)
	if err != nil {
		return "", err
	}
	return "/v1/layer-bindings" + escapeFSPath(path), nil
}
