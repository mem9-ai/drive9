package client

import (
	"fmt"
	"net/http"
	"strings"
)

// NewWithRoundTripper constructs a drive9 Client using a custom HTTP
// RoundTripper (for example, an in-process server dispatcher) while preserving
// cross-origin redirect header stripping and default client timeouts.
//
// Exposed as a package-level constructor rather than a *Client method so the
// public *Client method surface remains unchanged.
func NewWithRoundTripper(baseURL, credential string, rt http.RoundTripper) *Client {
	if rt == nil {
		return newClient(baseURL, credential)
	}
	return &Client{
		baseURL:               strings.TrimRight(baseURL, "/"),
		apiKey:                credential,
		multipartAbortTimeout: defaultMultipartAbortTimeout,
		httpClient: &http.Client{
			Transport: rt,
			CheckRedirect: func(req *http.Request, via []*http.Request) error {
				if len(via) > 0 && (req.URL.Scheme != via[0].URL.Scheme || req.URL.Host != via[0].URL.Host) {
					req.Header.Del("Authorization")
					req.Header.Del("X-Dat9-Actor")
					req.Header.Del("X-TiDBCloud-Public-Key")
					req.Header.Del("X-TiDBCloud-Private-Key")
				}
				if len(via) >= 10 {
					return fmt.Errorf("too many redirects")
				}
				return nil
			},
		},
	}
}
