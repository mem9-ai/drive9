package client

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"sync"

	"github.com/mem9-ai/drive9/pkg/viewprotocol"
)

func (c *Client) validateViewDescription(description string) error {
	if c.view.LayerID != "" && description != "" {
		return viewprotocol.ErrUnsupportedInLayerView
	}
	return nil
}

func (c *Client) rewriteRequestForView(req *http.Request) (*http.Request, error) {
	if c == nil || c.view.LayerID == "" {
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

	switch viewprotocol.ClassifyClientRoute(req.Method, innerEscaped, req.URL.Query()) {
	case viewprotocol.RoutePassThrough:
		if c.txGate != nil && innerEscaped != "/v1/status" {
			return nil, fmt.Errorf("%w: layer and mount control routes are forbidden on a transaction client", ErrInvalidViewRequest)
		}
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
	if c.view.LayerID != "" {
		if c.viewDownload == nil {
			return nil, viewprotocol.ErrInvalidViewRedirect
		}
		if c.txGate != nil {
			release, err := c.txGate.acquire()
			if err != nil {
				return nil, err
			}
			mergedCtx, stopCtx := c.txGate.bindContext(ctx)
			var once sync.Once
			finish := func() {
				once.Do(func() {
					stopCtx()
					release()
				})
			}
			resp, err := c.viewDownload.DoRedirectLocation(mergedCtx, sourceURL, rawLocation, hdr)
			if err != nil {
				finish()
				return nil, err
			}
			if resp != nil && resp.Body != nil {
				resp.Body = &txTrackedReadCloser{ReadCloser: resp.Body, finish: finish}
			} else {
				finish()
			}
			return resp, nil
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
	if c.view.LayerID != "" {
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
	if c.view.LayerID != "" {
		if c.viewDownload == nil || c.baseOrigin == nil {
			return nil, viewprotocol.ErrInvalidViewRedirect
		}
		parsed, err := url.Parse(rawObjectURL)
		if err != nil {
			return nil, viewprotocol.ErrInvalidViewRedirect
		}
		if !parsed.IsAbs() {
			return c.doObjectLocation(ctx, c.baseOrigin, rawObjectURL, hdr)
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, parsed.String(), nil)
		if err != nil {
			return nil, err
		}
		for k, vals := range hdr {
			req.Header[k] = append([]string(nil), vals...)
		}
		return c.wrapTxHTTPFunc(req, c.viewDownload.DoRedirectTarget)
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
