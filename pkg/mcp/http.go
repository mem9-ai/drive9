package mcp

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/mem9-ai/drive9/pkg/client"
)

// RoundTripperHTTPConfig configures a single stateless Streamable HTTP MCP
// request dispatched over a caller-supplied http.RoundTripper (such as
// drive9-server's in-process tenant dispatcher).
type RoundTripperHTTPConfig struct {
	BaseURL        string
	RoundTripper   http.RoundTripper
	RootPrefix     string
	ReadOnly       bool
	ServerVersion  string
	AllowedOrigins []string
}

// ServeRoundTripperHTTP executes one stateless Streamable HTTP MCP request
// against a ClientBackend backed by cfg.RoundTripper.
func ServeRoundTripperHTTP(w http.ResponseWriter, r *http.Request, cfg RoundTripperHTTPConfig) {
	cli := client.NewWithRoundTripper(cfg.BaseURL, "", cfg.RoundTripper)
	cb, err := NewClientBackend(cli)
	if err != nil {
		writeHTTPJSONError(w, http.StatusInternalServerError, "failed to initialize MCP backend")
		return
	}
	handler, err := NewHTTPHandler(HTTPConfig{
		ServerConfig: Config{
			Backend:       cb,
			RootPrefix:    cfg.RootPrefix,
			ReadOnly:      cfg.ReadOnly,
			ServerVersion: cfg.ServerVersion,
		},
		AllowedOrigins:        cfg.AllowedOrigins,
		MaxConcurrentRequests: 1,
	})
	if err != nil {
		writeHTTPJSONError(w, http.StatusInternalServerError, "failed to configure MCP handler")
		return
	}
	handler.ServeHTTP(w, r)
}

const (
	// DefaultMaxConcurrentHTTPRequests bounds simultaneous in-flight HTTP POST
	// requests per HTTPHandler when Config leaves MaxConcurrentRequests <= 0.
	DefaultMaxConcurrentHTTPRequests = 64

	// MCPProtocolVersionHeader is the canonical MCP 2025-06-18 HTTP header.
	MCPProtocolVersionHeader = "MCP-Protocol-Version"
)

// HTTPConfig configures a stateless Streamable HTTP MCP handler.
type HTTPConfig struct {
	ServerConfig          Config
	AllowedOrigins        []string
	MaxConcurrentRequests int
}

// HTTPHandler serves stateless MCP 2025-03-26 / 2025-06-18 over Streamable HTTP.
//
// Each POST carries a single JSON-RPC 2.0 request, notification, or batch and
// executes against an isolated per-request Server wrapper around the shared
// Backend so concurrent HTTP callers never contend on stdio frame state.
type HTTPHandler struct {
	baseCfg        Config
	allowedOrigins map[string]bool
	sem            chan struct{}
}

// NewHTTPHandler validates cfg and constructs a stateless Streamable HTTP MCP handler.
func NewHTTPHandler(cfg HTTPConfig) (*HTTPHandler, error) {
	if _, err := NewWithConfig(cfg.ServerConfig); err != nil {
		return nil, err
	}
	origins := make(map[string]bool, len(cfg.AllowedOrigins))
	for _, raw := range cfg.AllowedOrigins {
		norm, err := normalizeHTTPOrigin(raw)
		if err != nil {
			return nil, fmt.Errorf("invalid allowed origin %q: %w", raw, err)
		}
		origins[norm] = true
	}
	maxConc := cfg.MaxConcurrentRequests
	if maxConc <= 0 {
		maxConc = DefaultMaxConcurrentHTTPRequests
	}
	return &HTTPHandler{
		baseCfg:        cfg.ServerConfig,
		allowedOrigins: origins,
		sem:            make(chan struct{}, maxConc),
	}, nil
}

func normalizeHTTPOrigin(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed != raw || strings.EqualFold(trimmed, "null") {
		return "", fmt.Errorf("origin must be a non-empty scheme://host")
	}
	if strings.HasSuffix(trimmed, "/") || strings.ContainsAny(trimmed, "?#") {
		return "", fmt.Errorf("origin must not include trailing slash, path, query, or fragment")
	}
	u, err := url.Parse(trimmed)
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" {
		return "", fmt.Errorf("origin must include http(s) scheme and host")
	}
	if u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
		return "", fmt.Errorf("origin must not include userinfo, path, query, or fragment")
	}
	return strings.ToLower(u.Scheme) + "://" + strings.ToLower(u.Host), nil
}

func setHTTPSecurityHeaders(w http.ResponseWriter) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Referrer-Policy", "no-referrer")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("X-Frame-Options", "DENY")
}

func writeHTTPJSONError(w http.ResponseWriter, status int, msg string) {
	setHTTPSecurityHeaders(w)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
}

// ServeHTTP implements http.Handler for stateless MCP Streamable HTTP.
func (h *HTTPHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	setHTTPSecurityHeaders(w)

	if !h.validateOrigin(r) {
		writeHTTPJSONError(w, http.StatusForbidden, "origin not allowed")
		return
	}

	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeHTTPJSONError(w, http.StatusMethodNotAllowed, "method not allowed; stateless Streamable HTTP MCP accepts POST only")
		return
	}

	if !acceptsJSON(r.Header.Values("Accept")) {
		writeHTTPJSONError(w, http.StatusNotAcceptable, "Accept header must allow application/json")
		return
	}

	if !isJSONContentType(r.Header.Values("Content-Type")) {
		writeHTTPJSONError(w, http.StatusUnsupportedMediaType, "Content-Type must be application/json")
		return
	}

	if !validateProtocolVersionHeader(r.Header.Values(MCPProtocolVersionHeader)) {
		writeHTTPJSONError(w, http.StatusBadRequest, "unsupported or malformed MCP-Protocol-Version header")
		return
	}

	if r.ContentLength > maxFrameBytes {
		writeHTTPJSONError(w, http.StatusRequestEntityTooLarge, "JSON-RPC payload exceeds maximum size")
		return
	}

	select {
	case h.sem <- struct{}{}:
		defer func() { <-h.sem }()
	default:
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		if b, err := marshalJSONNoEscape(errorResponse(json.RawMessage("null"), ErrCodeServerBusy, "server busy: too many concurrent MCP requests")); err == nil {
			_, _ = w.Write(b)
		}
		return
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, maxFrameBytes+1))
	if err != nil {
		writeHTTPJSONError(w, http.StatusBadRequest, "failed to read request body")
		return
	}
	if len(body) > maxFrameBytes {
		writeHTTPJSONError(w, http.StatusRequestEntityTooLarge, "JSON-RPC payload exceeds maximum size")
		return
	}

	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		writeHTTPJSONError(w, http.StatusBadRequest, "empty JSON-RPC request body")
		return
	}
	if !isSingleJSONValue(trimmed) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		if b, err := marshalJSONNoEscape(errorResponse(json.RawMessage("null"), ErrCodeParse, "invalid JSON")); err == nil {
			_, _ = w.Write(b)
		}
		return
	}

	if isPureClientResponseOrNotificationPayload(trimmed) {
		w.WriteHeader(http.StatusAccepted)
		return
	}

	srv, err := NewWithConfig(h.baseCfg)
	if err != nil {
		writeHTTPJSONError(w, http.StatusInternalServerError, "failed to initialize MCP handler")
		return
	}

	var out bytes.Buffer
	if err := srv.handleLineWithEntries(r.Context(), trimmed, nil, &out); err != nil {
		writeHTTPJSONError(w, http.StatusInternalServerError, "failed to encode MCP response")
		return
	}

	payload := bytes.TrimSuffix(out.Bytes(), []byte("\n"))
	if len(payload) == 0 {
		// Per MCP Streamable HTTP specification: pure notifications produce
		// 202 Accepted with an empty body.
		w.WriteHeader(http.StatusAccepted)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(payload)
}

func (h *HTTPHandler) validateOrigin(r *http.Request) bool {
	vals := r.Header.Values("Origin")
	if len(vals) == 0 {
		// Non-browser MCP hosts (Claude.ai backend, ChatGPT backend, Genspark,
		// CLI clients) omit Origin and authenticate via Authorization: Bearer.
		return true
	}
	if len(vals) > 1 {
		return false
	}
	norm, err := normalizeHTTPOrigin(vals[0])
	if err != nil {
		return false
	}
	return h.allowedOrigins[norm]
}

func validateProtocolVersionHeader(vals []string) bool {
	if len(vals) == 0 {
		return true
	}
	if len(vals) > 1 {
		return false
	}
	v := strings.TrimSpace(vals[0])
	if v == "" || v != vals[0] {
		return false
	}
	return supportedProtocolVersions[v]
}

func isJSONContentType(vals []string) bool {
	if len(vals) != 1 {
		return false
	}
	mediaType, _, err := mime.ParseMediaType(vals[0])
	if err != nil {
		return false
	}
	return strings.EqualFold(mediaType, "application/json")
}

func acceptsJSON(vals []string) bool {
	if len(vals) == 0 {
		return true
	}
	joined := strings.Join(vals, ",")
	if strings.TrimSpace(joined) == "" {
		return true
	}
	allowed := false
	for _, part := range strings.Split(joined, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		mediaRange, params, err := mime.ParseMediaType(part)
		if err != nil {
			continue
		}
		q := 1.0
		if qRaw, ok := params["q"]; ok {
			parsed, err := strconv.ParseFloat(strings.TrimSpace(qRaw), 64)
			if err != nil || parsed < 0 || parsed > 1 {
				continue
			}
			q = parsed
		}
		if strings.EqualFold(mediaRange, "application/json") {
			if q == 0 {
				return false
			}
			allowed = true
			continue
		}
		if q > 0 && (strings.EqualFold(mediaRange, "application/*") || mediaRange == "*/*") {
			allowed = true
		}
	}
	return allowed
}

// isPureClientResponseOrNotificationPayload reports whether raw is a single
// JSON-RPC 2.0 client response object (or a non-empty batch containing at least
// one client response and only valid client responses / benign notifications),
// which Streamable HTTP acknowledges with 202 Accepted and an empty body.
func isPureClientResponseOrNotificationPayload(raw []byte) bool {
	if len(raw) == 0 {
		return false
	}
	if raw[0] == '{' {
		return isValidJSONRPCClientResponse(raw)
	}
	if raw[0] == '[' {
		var items []json.RawMessage
		if json.Unmarshal(raw, &items) != nil || len(items) == 0 || len(items) > maxBatchItems {
			return false
		}
		sawResponse := false
		for _, item := range items {
			t := bytes.TrimSpace(item)
			if isValidJSONRPCClientResponse(t) {
				sawResponse = true
				continue
			}
			pe := parseEnvelope(t)
			if pe.status == envNotification && pe.method != "notifications/cancelled" {
				continue
			}
			return false
		}
		return sawResponse
	}
	return false
}

func isValidJSONRPCClientResponse(raw []byte) bool {
	if len(raw) == 0 || raw[0] != '{' {
		return false
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil {
		return false
	}
	if _, hasMethod := fields["method"]; hasMethod {
		return false
	}
	var ver string
	if json.Unmarshal(fields["jsonrpc"], &ver) != nil || ver != JSONRPCVersion {
		return false
	}
	rawID, hasID := fields["id"]
	if !hasID {
		return false
	}
	idTrim := bytes.TrimSpace(rawID)
	if !bytes.Equal(idTrim, []byte("null")) && !isValidRequestID(idTrim) {
		return false
	}
	_, hasResult := fields["result"]
	_, hasError := fields["error"]
	return hasResult != hasError
}

// isSingleJSONValue verifies raw is valid JSON consisting of exactly one
// top-level JSON value (rejecting concatenated/JSONL multi-frame payloads).
func isSingleJSONValue(raw []byte) bool {
	if !json.Valid(raw) {
		return false
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	var v json.RawMessage
	if err := dec.Decode(&v); err != nil {
		return false
	}
	var extra json.RawMessage
	return dec.Decode(&extra) == io.EOF
}
