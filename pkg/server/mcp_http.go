package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/mem9-ai/drive9/pkg/buildinfo"
	"github.com/mem9-ai/drive9/pkg/meta"
)

// MCPInprocRequest carries the authenticated, in-process transport and policy
// derived by drive9-server for a single stateless Streamable HTTP MCP call.
// Keeping pkg/mcp wiring behind this callback avoids a pkg/server -> pkg/mcp ->
// pkg/client import cycle with pkg/client's server-backed tests.
type MCPInprocRequest struct {
	BaseURL        string
	RoundTripper   http.RoundTripper
	RootPrefix     string
	ReadOnly       bool
	ServerVersion  string
	AllowedOrigins []string
}

// MCPExecutorFunc serves one authenticated Streamable HTTP MCP request.
type MCPExecutorFunc func(w http.ResponseWriter, r *http.Request, req MCPInprocRequest)

type mcpRouteContextKey struct{}

func withMCPRouteContext(ctx context.Context) context.Context {
	return context.WithValue(ctx, mcpRouteContextKey{}, true)
}

func isMCPRouteContext(ctx context.Context) bool {
	v, _ := ctx.Value(mcpRouteContextKey{}).(bool)
	return v
}

const mcpOutboundReadTimeout = 2 * time.Minute

const (
	inprocMCPHost    = "drive9.inproc"
	inprocMCPBaseURL = "http://" + inprocMCPHost
)

type mcpIssuedKeyMetadata struct {
	RootPrefix string `json:"root_prefix,omitempty"`
	ReadOnly   bool   `json:"read_only,omitempty"`
	ClientID   string `json:"client_id,omitempty"`
	Scope      string `json:"scope,omitempty"`
	Resource   string `json:"resource,omitempty"`
}

func newMCPOutboundTransport() *http.Transport {
	var tr *http.Transport
	if base, ok := http.DefaultTransport.(*http.Transport); ok {
		tr = base.Clone()
	} else {
		tr = &http.Transport{}
	}
	tr.MaxIdleConns = 128
	tr.MaxIdleConnsPerHost = 32
	tr.TLSHandshakeTimeout = 15 * time.Second
	tr.ResponseHeaderTimeout = 60 * time.Second
	tr.IdleConnTimeout = 90 * time.Second
	return tr
}

// mcpUnauthorizedWriter attaches RFC 9728 WWW-Authenticate discovery metadata
// whenever the underlying auth middleware rejects an /mcp request with HTTP 401.
type mcpUnauthorizedWriter struct {
	http.ResponseWriter
	resourceMetaURL string
	wroteHeader     bool
}

func (w *mcpUnauthorizedWriter) WriteHeader(code int) {
	if !w.wroteHeader {
		w.wroteHeader = true
		if code == http.StatusUnauthorized {
			if w.resourceMetaURL != "" {
				w.Header().Set("WWW-Authenticate", fmt.Sprintf(`Bearer resource_metadata=%q`, w.resourceMetaURL))
			} else if w.Header().Get("WWW-Authenticate") == "" {
				w.Header().Set("WWW-Authenticate", "Bearer")
			}
		}
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *mcpUnauthorizedWriter) Write(p []byte) (int, error) {
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(p)
}

func (s *Server) mcpRouteHandler(authedBusiness http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("X-Frame-Options", "DENY")

		if !s.validateMCPRequestOrigin(r) {
			errJSON(w, http.StatusForbidden, "origin not allowed")
			return
		}

		// Fast-fail unsupported HTTP methods before hitting tenant auth DB/pool
		// only when a token is already present? No: per MCP Authorization spec,
		// unauthenticated probes to /mcp (POST or GET) expect 401 + WWW-Authenticate
		// so clients discover /.well-known/oauth-protected-resource/mcp first.
		metaURL := s.mcpProtectedResourceMetadataURL(r.URL.Path)
		uw := &mcpUnauthorizedWriter{
			ResponseWriter:  w,
			resourceMetaURL: metaURL,
		}
		authedBusiness.ServeHTTP(uw, r.WithContext(withMCPRouteContext(r.Context())))
	})
}

func (s *Server) mcpProtectedResourceMetadataURL(reqPath string) string {
	issuer := s.mcpIssuerOrigin()
	if issuer == "" {
		return ""
	}
	if reqPath == "/v1/mcp" {
		return issuer + "/.well-known/oauth-protected-resource/v1/mcp"
	}
	return issuer + "/.well-known/oauth-protected-resource/mcp"
}

func (s *Server) validateMCPRequestOrigin(r *http.Request) bool {
	vals := r.Header.Values("Origin")
	if len(vals) == 0 {
		return true
	}
	if len(vals) > 1 {
		return false
	}
	norm, err := normalizeOriginURL(vals[0])
	if err != nil {
		return false
	}
	return s.mcpAllowedOrigins[norm]
}

func normalizeOriginURL(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed != raw || strings.EqualFold(trimmed, "null") {
		return "", fmt.Errorf("empty, padded, or null origin")
	}
	if strings.HasSuffix(trimmed, "/") || strings.ContainsAny(trimmed, "?#") {
		return "", fmt.Errorf("origin must not contain trailing slash, path, query, or fragment")
	}
	u, err := url.Parse(trimmed)
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" {
		return "", fmt.Errorf("origin must specify http(s) scheme and host")
	}
	if u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
		return "", fmt.Errorf("origin must not contain userinfo, path, query, or fragment")
	}
	return strings.ToLower(u.Scheme) + "://" + strings.ToLower(u.Host), nil
}

func (s *Server) handleMCP(w http.ResponseWriter, r *http.Request) {
	scope := ScopeFromContext(r.Context())
	if scope == nil || scope.Backend == nil {
		errJSON(w, http.StatusUnauthorized, "missing tenant scope")
		return
	}
	if !s.validateMCPOAuthTokenResource(scope, r.URL.Path) {
		errJSON(w, http.StatusUnauthorized, "token audience does not match requested MCP resource")
		return
	}

	if s.mcpExecutor == nil {
		errJSON(w, http.StatusNotImplemented, "MCP executor is not configured")
		return
	}

	// Acquire per-server HTTP MCP concurrency slot before dispatching.
	if s.mcpHTTPSem != nil {
		select {
		case s.mcpHTTPSem <- struct{}{}:
			defer func() { <-s.mcpHTTPSem }()
		default:
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":null,"error":{"code":-32000,"message":"server busy: too many concurrent MCP requests"}}`))
			return
		}
	}

	rootPrefix, readOnly := resolveMCPSessionPolicy(scope)

	rt := &inprocMCPTransport{
		srv:      s,
		scope:    scope,
		outbound: s.mcpOutboundTransport,
	}
	var allowedOrigins []string
	for origin := range s.mcpAllowedOrigins {
		allowedOrigins = append(allowedOrigins, origin)
	}
	s.mcpExecutor(w, r, MCPInprocRequest{
		BaseURL:        inprocMCPBaseURL,
		RoundTripper:   rt,
		RootPrefix:     rootPrefix,
		ReadOnly:       readOnly,
		ServerVersion:  buildinfo.Version,
		AllowedOrigins: allowedOrigins,
	})
}

func (s *Server) validateMCPOAuthTokenResource(scope *TenantScope, reqPath string) bool {
	if scope == nil {
		return false
	}
	if scope.IssuedByProvider != meta.MCPOAuthIssuerProvider {
		return true
	}
	// Fail closed for all OAuth-issued tokens: missing issuer, empty/corrupt
	// metadata JSON, or empty resource indicator must reject the request.
	issuer := s.mcpIssuerOrigin()
	if issuer == "" || len(scope.IssuedByMetadataJSON) == 0 {
		return false
	}
	var metaCfg mcpIssuedKeyMetadata
	if json.Unmarshal(scope.IssuedByMetadataJSON, &metaCfg) != nil || metaCfg.Resource == "" {
		return false
	}
	return metaCfg.Resource == issuer+reqPath
}

func resolveMCPSessionPolicy(scope *TenantScope) (rootPrefix string, readOnly bool) {
	rootPrefix = "/"
	if scope == nil {
		return rootPrefix, true
	}
	if scope.IssuedByProvider == meta.MCPOAuthIssuerProvider && len(scope.IssuedByMetadataJSON) > 0 {
		var metaCfg mcpIssuedKeyMetadata
		if json.Unmarshal(scope.IssuedByMetadataJSON, &metaCfg) == nil {
			if strings.TrimSpace(metaCfg.RootPrefix) != "" {
				rootPrefix = metaCfg.RootPrefix
			}
			if metaCfg.ReadOnly {
				readOnly = true
			}
		}
	}
	if scope.IsScoped {
		hasMutation := false
		for _, fs := range scope.FSScopes {
			if fs.Ops[FSOpWrite] || fs.Ops[FSOpDelete] {
				hasMutation = true
				break
			}
		}
		if !hasMutation {
			readOnly = true
		}
	}
	return rootPrefix, readOnly
}

// inprocMCPTransport routes drive9 API subrequests directly to Server handlers
// in-memory with the caller's already-authenticated TenantScope, avoiding any
// subprocess fork/exec, loopback socket, or duplicate auth DB query.
type inprocMCPTransport struct {
	srv      *Server
	scope    *TenantScope
	outbound http.RoundTripper
}

func (t *inprocMCPTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req == nil || req.URL == nil {
		return nil, fmt.Errorf("nil request")
	}
	if req.URL.Host == inprocMCPHost {
		return t.dispatchInproc(req, true)
	}
	if t.isLocalS3PresignURL(req.URL) {
		return t.dispatchInproc(req, false)
	}
	outCtx, outCancel := context.WithTimeout(req.Context(), mcpOutboundReadTimeout)
	outReq := req.Clone(outCtx)
	outReq.Header.Del("Authorization")
	outReq.Header.Del("X-API-Key")
	rt := t.outbound
	if rt == nil {
		rt = http.DefaultTransport
	}
	resp, err := rt.RoundTrip(outReq)
	if err != nil {
		outCancel()
		return nil, err
	}
	resp.Body = &cancelOnCloseReadCloser{ReadCloser: resp.Body, cancel: outCancel}
	return resp, nil
}

func (t *inprocMCPTransport) isLocalS3PresignURL(u *url.URL) bool {
	if u == nil || !strings.HasPrefix(u.Path, "/s3/") {
		return false
	}
	if t.srv.localS3 == nil && t.srv.s3Dir == "" {
		return false
	}
	if u.Query().Get("x-drive9-signature") != "" {
		return true
	}
	if t.srv.publicURL == "" {
		return u.Host == "" || u.Host == inprocMCPHost
	}
	pub, err := url.Parse(t.srv.publicURL)
	if err != nil {
		return false
	}
	return strings.EqualFold(u.Scheme, pub.Scheme) && strings.EqualFold(u.Host, pub.Host)
}

func (t *inprocMCPTransport) dispatchInproc(req *http.Request, injectScope bool) (*http.Response, error) {
	if req.URL.Path == "/v1/status" && req.Method == http.MethodGet {
		return t.serveInprocStatus(req), nil
	}

	subCtx, subCancel := context.WithCancel(req.Context())
	if injectScope {
		subCtx = withScope(subCtx, t.scope)
	}
	subReq := req.Clone(subCtx)
	subReq.RequestURI = req.URL.RequestURI()
	if subReq.Body == nil {
		subReq.Body = http.NoBody
	} else if req.ContentLength < 0 {
		// Buffer bounded client request bodies whose ContentLength was left -1
		// by io.Reader wrappers so handleWrite's Content-Length check succeeds
		// identically to net/http's client framing.
		data, err := io.ReadAll(io.LimitReader(subReq.Body, mcpMaxSubrequestBodyBytes+1))
		_ = subReq.Body.Close()
		if err != nil {
			subCancel()
			return nil, err
		}
		if int64(len(data)) > mcpMaxSubrequestBodyBytes {
			subCancel()
			return nil, fmt.Errorf("subrequest body exceeds %d bytes", mcpMaxSubrequestBodyBytes)
		}
		subReq.ContentLength = int64(len(data))
		subReq.Body = io.NopCloser(bytes.NewReader(data))
	}

	pr, pw := io.Pipe()
	rw := &inprocPipeResponseWriter{
		header:      make(http.Header),
		pw:          pw,
		headerReady: make(chan struct{}),
	}

	go func() {
		defer rw.finish()
		if injectScope && (strings.HasPrefix(subReq.URL.Path, "/v1/") || strings.HasPrefix(subReq.URL.Path, "/v2/")) {
			t.srv.handleBusiness(rw, subReq)
			return
		}
		t.srv.mux.ServeHTTP(rw, subReq)
	}()

	select {
	case <-rw.headerReady:
		status := rw.status
		if status == 0 {
			status = http.StatusOK
		}
		return &http.Response{
			Status:        fmt.Sprintf("%d %s", status, http.StatusText(status)),
			StatusCode:    status,
			Proto:         "HTTP/1.1",
			ProtoMajor:    1,
			ProtoMinor:    1,
			Header:        rw.frozenHeader,
			Body:          &cancelOnCloseReadCloser{ReadCloser: pr, cancel: subCancel},
			ContentLength: -1,
			Request:       req,
		}, nil
	case <-req.Context().Done():
		subCancel()
		_ = pr.Close()
		return nil, req.Context().Err()
	}
}

const mcpMaxSubrequestBodyBytes = 8 * 1024 * 1024

func (t *inprocMCPTransport) serveInprocStatus(req *http.Request) *http.Response {
	bodyStruct := struct {
		Status              string         `json:"status"`
		TenantID            string         `json:"tenant_id,omitempty"`
		MaxUploadBytes      int64          `json:"max_upload_bytes"`
		InlineThreshold     int64          `json:"inline_threshold,omitempty"`
		StorageCapabilities map[string]any `json:"storage_capabilities"`
	}{
		Status:          "active",
		TenantID:        t.scope.TenantID,
		MaxUploadBytes:  t.srv.maxUploadBytes,
		InlineThreshold: t.srv.inlineThreshold,
		StorageCapabilities: map[string]any{
			"append_log_v1":          true,
			"batch_write_mode_v1":    true,
			"completion_identity_v1": true,
		},
	}
	raw, _ := json.Marshal(bodyStruct)
	hdr := make(http.Header)
	hdr.Set("Content-Type", "application/json")
	return &http.Response{
		Status:        "200 OK",
		StatusCode:    http.StatusOK,
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        hdr,
		Body:          io.NopCloser(strings.NewReader(string(raw))),
		ContentLength: int64(len(raw)),
		Request:       req,
	}
}

type inprocPipeResponseWriter struct {
	header       http.Header
	frozenHeader http.Header
	status       int
	once         sync.Once
	headerReady  chan struct{}
	pw           *io.PipeWriter
}

func (w *inprocPipeResponseWriter) Header() http.Header {
	return w.header
}

func (w *inprocPipeResponseWriter) WriteHeader(code int) {
	w.once.Do(func() {
		w.status = code
		w.frozenHeader = w.header.Clone()
		close(w.headerReady)
	})
}

func (w *inprocPipeResponseWriter) Write(p []byte) (int, error) {
	w.WriteHeader(http.StatusOK)
	return w.pw.Write(p)
}

func (w *inprocPipeResponseWriter) finish() {
	w.WriteHeader(http.StatusOK)
	_ = w.pw.Close()
}

type cancelOnCloseReadCloser struct {
	io.ReadCloser
	once   sync.Once
	cancel context.CancelFunc
}

func (c *cancelOnCloseReadCloser) Close() error {
	err := c.ReadCloser.Close()
	c.once.Do(c.cancel)
	return err
}
