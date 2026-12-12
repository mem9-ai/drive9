package client

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/mem9-ai/drive9/pkg/viewprotocol"
)

func (c *Client) validateViewDescription(description string) error {
	if c.view.LayerID != "" && description != "" {
		return viewprotocol.ErrUnsupportedInLayerView
	}
	return nil
}

func (c *Client) rewriteRequestForView(req *http.Request) (*http.Request, error) {
	if c == nil || c.view.LayerID == "" && c.publishedLayer == "" {
		return req, nil
	}
	if req == nil || req.URL == nil || c.baseOrigin == nil {
		return nil, ErrInvalidViewRequest
	}
	if !sameCanonicalOrigin(c.baseOrigin, req.URL, req.Host) {
		return nil, fmt.Errorf("%w: request does not match client base origin", ErrInvalidViewRequest)
	}
	basePrefix, innerEscaped, ok := stripBaseOriginPrefix(c.baseOrigin, req.URL.EscapedPath())
	if !ok {
		return nil, fmt.Errorf("%w: request path outside base prefix", ErrInvalidViewRequest)
	}

	if c.publishedLayer != "" {
		isFile := innerEscaped == "/v1/fs" || strings.HasPrefix(innerEscaped, "/v1/fs/")
		isBatch := innerEscaped == "/v1/fs:batch-stat" || innerEscaped == "/v1/fs:batch-read-small"
		fileRead := isFile && (req.Method == http.MethodGet || req.Method == http.MethodHead)
		batchRead := isBatch && req.Method == http.MethodPost
		if !fileRead && !batchRead {
			return nil, viewprotocol.ErrUnsupportedInLayerView
		}
		out := req.Clone(req.Context())
		prefix := "/v1/published-layers/" + c.publishedLayer
		out.URL.RawPath = basePrefix + prefix + innerEscaped
		out.URL.Path, _ = url.PathUnescape(out.URL.RawPath)
		out.Header.Del(viewprotocol.FenceHeader)
		return out, nil
	}

	switch viewprotocol.ClassifyClientRoute(req.Method, innerEscaped, req.URL.Query()) {
	case viewprotocol.RoutePassThrough:
		out := req.Clone(req.Context())
		out.Header.Del(viewprotocol.FenceHeader)
		return out, nil

	case viewprotocol.RouteRewriteView:
		write := viewprotocol.RouteMutatesView(req.Method, innerEscaped)
		if write && c.view.WriteGuard != nil {
			if err := c.view.WriteGuard(); err != nil {
				return nil, err
			}
		}
		if err := c.validateViewDescription(req.Header.Get("X-Dat9-Description")); err != nil {
			return nil, err
		}
		viewEscaped, err := viewprotocol.FormatViewPath(c.view.LayerID, innerEscaped)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidViewRequest, err)
		}
		fullEscaped := basePrefix + viewEscaped
		fullDecoded, err := url.PathUnescape(fullEscaped)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidViewRequest, err)
		}
		out := req.Clone(req.Context())
		uCopy := *req.URL
		uCopy.Path = fullDecoded
		uCopy.RawPath = fullEscaped
		out.URL = &uCopy
		if c.view.Fence > 0 && (write || c.view.ReadUnfenced == nil || !c.view.ReadUnfenced()) {
			out.Header.Set(viewprotocol.FenceHeader, strconv.FormatInt(c.view.Fence, 10))
		} else {
			out.Header.Del(viewprotocol.FenceHeader)
		}
		return out, nil

	case viewprotocol.RouteRejectInvalid:
		return nil, fmt.Errorf("%w: %v", ErrInvalidViewRequest, viewprotocol.ErrInvalidViewRoute)

	default:
		return nil, viewprotocol.ErrUnsupportedInLayerView
	}
}

func (c *Client) doObjectLocation(ctx context.Context, sourceURL *url.URL, rawLocation string, hdr http.Header) (*http.Response, error) {
	if c.view.LayerID != "" || c.publishedLayer != "" {
		if c.viewDownload == nil {
			return nil, viewprotocol.ErrInvalidViewRedirect
		}
		return c.viewDownload.DoRedirectLocation(ctx, sourceURL, rawLocation, hdr)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawLocation, nil)
	if err != nil {
		return nil, err
	}
	for k, vals := range hdr {
		req.Header[k] = append([]string(nil), vals...)
	}
	return c.doPresigned(req)
}

func (c *Client) resolveObjectRedirectLocation(sourceURL *url.URL, rawLocation string) (string, error) {
	if c.view.LayerID != "" || c.publishedLayer != "" {
		if c.viewDownload == nil {
			return "", viewprotocol.ErrInvalidViewRedirect
		}
		resolved, err := c.viewDownload.ResolveRedirectLocation(sourceURL, rawLocation)
		if err != nil {
			return "", err
		}
		return resolved.String(), nil
	}
	return rawLocation, nil
}

func (c *Client) doObjectTargetURL(ctx context.Context, rawObjectURL string, hdr http.Header) (*http.Response, error) {
	if c.view.LayerID != "" || c.publishedLayer != "" {
		if c.viewDownload == nil || c.baseOrigin == nil {
			return nil, viewprotocol.ErrInvalidViewRedirect
		}
		parsed, err := url.Parse(rawObjectURL)
		if err != nil {
			return nil, viewprotocol.ErrInvalidViewRedirect
		}
		if !parsed.IsAbs() {
			return c.viewDownload.DoRedirectLocation(ctx, c.baseOrigin, rawObjectURL, hdr)
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, parsed.String(), nil)
		if err != nil {
			return nil, err
		}
		for k, vals := range hdr {
			req.Header[k] = append([]string(nil), vals...)
		}
		return c.viewDownload.DoRedirectTarget(req)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawObjectURL, nil)
	if err != nil {
		return nil, err
	}
	for k, vals := range hdr {
		req.Header[k] = append([]string(nil), vals...)
	}
	return c.doPresigned(req)
}
