package mcp

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
	"unicode/utf8"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/pathutil"
)

const maxSanitizedErrorBytes = 4096

type endpointProvider interface {
	backendEndpoints() []string
}

func (s *Server) resolveScopedFilePath(raw string) (string, error) {
	resolved, err := s.resolveScopedPath(raw, false, false)
	if err != nil {
		return "", err
	}
	if resolved == "/" || resolved == strings.TrimSuffix(s.rootPrefix, "/") {
		return "", fmt.Errorf("path cannot target the root directory")
	}
	return resolved, nil
}

func (s *Server) resolveScopedPath(raw string, isDir bool, allowEmpty bool) (string, error) {
	if raw == "" {
		if !allowEmpty {
			return "", fmt.Errorf("path is required")
		}
		raw = "/"
	}
	cleaned, err := normalizePath(raw, isDir)
	if err != nil {
		return "", errors.New(truncateUTF8Bytes(fmt.Sprintf("invalid path %q: %v", raw, err), maxSanitizedErrorBytes))
	}
	if s.rootPrefix == "/" {
		return cleaned, nil
	}
	if cleaned == "/" {
		if isDir {
			return s.rootPrefix, nil
		}
		return strings.TrimSuffix(s.rootPrefix, "/"), nil
	}
	combined := strings.TrimSuffix(s.rootPrefix, "/") + cleaned
	if isDir {
		out, err := pathutil.CanonicalizeDir(combined)
		if err != nil {
			return "", errors.New(truncateUTF8Bytes(s.redactRootPrefix(err.Error()), maxSanitizedErrorBytes))
		}
		return out, nil
	}
	out, err := pathutil.Canonicalize(combined)
	if err != nil {
		return "", errors.New(truncateUTF8Bytes(s.redactRootPrefix(err.Error()), maxSanitizedErrorBytes))
	}
	return out, nil
}

func (s *Server) isWithinRoot(fullPath string) bool {
	if s.rootPrefix == "/" {
		return true
	}
	prefixNoSlash := strings.TrimSuffix(s.rootPrefix, "/")
	return fullPath == prefixNoSlash || fullPath == s.rootPrefix || strings.HasPrefix(fullPath, s.rootPrefix)
}

func (s *Server) stripRootPrefix(fullPath string) string {
	if s.rootPrefix == "/" {
		return fullPath
	}
	prefix := strings.TrimSuffix(s.rootPrefix, "/")
	if fullPath == prefix || fullPath == s.rootPrefix {
		return "/"
	}
	if strings.HasPrefix(fullPath, s.rootPrefix) {
		return strings.TrimPrefix(fullPath, prefix)
	}
	return fullPath
}

func (s *Server) rewriteSearchResults(results []client.SearchResult) []client.SearchResult {
	if len(results) == 0 {
		return []client.SearchResult{}
	}
	if s.rootPrefix == "/" {
		return results
	}
	out := make([]client.SearchResult, 0, len(results))
	for _, r := range results {
		if !s.isWithinRoot(r.Path) {
			continue
		}
		r.Path = s.stripRootPrefix(r.Path)
		out = append(out, r)
	}
	return out
}

func normalizePath(raw string, isDir bool) (string, error) {
	// Accept familiar CLI remote shorthand `:/foo/bar` cleanly without trimming
	// significant leading or trailing spaces in filenames.
	if strings.HasPrefix(raw, ":") {
		raw = strings.TrimPrefix(raw, ":")
		if raw == "" {
			raw = "/"
		}
	}
	if isDir {
		return pathutil.CanonicalizeDir(raw)
	}
	return pathutil.Canonicalize(raw)
}

// formatBackendError builds a tool error message with *url.Error / *net.OpError /
// *net.DNSError addresses and configured backend endpoints stripped, and any
// configured --root prefix redacted from path-bearing errors.
func (s *Server) formatBackendError(action string, err error) CallToolResult {
	res := toolErrorResult(fmt.Sprintf("%s: %s", action, s.sanitizeBackendError(err)))
	res.canceled = err != nil && !errors.Is(err, errPartialWrite) && errors.Is(err, context.Canceled)
	return res
}

func (s *Server) sanitizeBackendError(err error) string {
	if err == nil {
		return ""
	}
	msg := unwrapTransportErrorText(err)
	msg = redactInlineHTTPURLs(msg)
	// Strip scoped --root paths BEFORE endpoint-token replacement so a --root
	// containing the backend hostname (e.g. /files.example.test/private/) still
	// matches intact and reduces cleanly to '/...'.
	msg = s.redactRootPrefix(msg)
	if ep, ok := s.backend.(endpointProvider); ok {
		for _, tok := range ep.backendEndpoints() {
			if tok != "" {
				msg = redactEndpointToken(msg, tok)
			}
		}
	}
	return truncateUTF8Bytes(msg, maxSanitizedErrorBytes)
}

func hasNilCertHostnameError(err error) bool {
	var hostCheck x509.HostnameError
	return errors.As(err, &hostCheck) && hostCheck.Certificate == nil
}

func unwrapTransportErrorText(err error) string {
	if err == nil {
		return ""
	}

	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		inner := "transport error"
		if urlErr.Err != nil {
			inner = unwrapTransportErrorText(urlErr.Err)
		}
		if err == urlErr || hasNilCertHostnameError(urlErr.Err) {
			return inner
		}
		return strings.ReplaceAll(err.Error(), urlErr.Error(), inner)
	}

	var opErr *net.OpError
	if errors.As(err, &opErr) {
		inner := opErr.Op + " failed"
		if opErr.Err != nil {
			inner = unwrapTransportErrorText(opErr.Err)
		}
		if err == opErr || hasNilCertHostnameError(opErr.Err) {
			return inner
		}
		return strings.ReplaceAll(err.Error(), opErr.Error(), inner)
	}

	var hostErr x509.HostnameError
	if errors.As(err, &hostErr) {
		if hostErr.Certificate == nil {
			return "tls certificate hostname mismatch"
		}
		return strings.ReplaceAll(err.Error(), hostErr.Error(), "tls certificate hostname mismatch")
	}

	var uaErr x509.UnknownAuthorityError
	if errors.As(err, &uaErr) {
		return "tls certificate signed by unknown authority"
	}

	var ciErr x509.CertificateInvalidError
	if errors.As(err, &ciErr) {
		return "tls certificate invalid"
	}

	msg := err.Error()

	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return strings.ReplaceAll(msg, dnsErr.Error(), classifyDNSError(dnsErr))
	}

	var addrErr *net.AddrError
	if errors.As(err, &addrErr) {
		return strings.ReplaceAll(msg, addrErr.Error(), "invalid network address")
	}

	return msg
}

// classifyDNSError maps *net.DNSError to a closed set of safe category labels.
// Go's net.newDNSError flattens underlying UDP/TCP socket errors (including
// local and resolver IP:port endpoints) directly into dnsErr.Err, so raw
// dnsErr.Err, dnsErr.Name, and dnsErr.Server must never be echoed.
func classifyDNSError(dnsErr *net.DNSError) string {
	if dnsErr == nil {
		return "dns lookup: lookup failed"
	}
	if dnsErr.IsNotFound {
		return "dns lookup: no such host"
	}
	if dnsErr.IsTimeout || dnsErr.Timeout() {
		return "dns lookup: i/o timeout"
	}
	switch strings.ToLower(strings.TrimSpace(dnsErr.Err)) {
	case "no such host":
		return "dns lookup: no such host"
	case "i/o timeout":
		return "dns lookup: i/o timeout"
	case "server misbehaving":
		return "dns lookup: server misbehaving"
	case "temporary failure in name resolution":
		return "dns lookup: temporary failure"
	case "operation was canceled", "lookup canceled":
		return "dns lookup: operation canceled"
	}
	if dnsErr.IsTemporary {
		return "dns lookup: temporary failure"
	}
	return "dns lookup: lookup failed"
}

func redactEndpointToken(msg, tok string) string {
	if tok == "" || msg == "" {
		return msg
	}
	lowerMsg := asciiLower(msg)
	lowerTok := asciiLower(tok)
	if !strings.Contains(lowerMsg, lowerTok) {
		return msg
	}
	var b strings.Builder
	b.Grow(len(msg))
	cursor := 0
	for {
		rel := strings.Index(lowerMsg[cursor:], lowerTok)
		if rel < 0 {
			b.WriteString(msg[cursor:])
			break
		}
		idx := cursor + rel
		afterIdx := idx + len(lowerTok)
		leftOK := idx == 0 || !isASCIIAlphaNum(msg[idx-1])
		rightOK := afterIdx == len(msg) || !isASCIIAlphaNum(msg[afterIdx])
		if leftOK && rightOK {
			b.WriteString(msg[cursor:idx])
			b.WriteString("[redacted]")
			cursor = afterIdx
			continue
		}
		b.WriteString(msg[cursor:afterIdx])
		cursor = afterIdx
	}
	return b.String()
}

func isASCIIAlphaNum(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
}

func truncateUTF8Bytes(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	const ellipsis = "..."
	budget := maxBytes - len(ellipsis)
	if budget <= 0 {
		return ellipsis[:maxBytes]
	}
	for budget > 0 && !utf8.RuneStart(s[budget]) {
		budget--
	}
	return s[:budget] + ellipsis
}

func redactInlineHTTPURLs(msg string) string {
	for {
		idx, schemeLen := indexInlineHTTPScheme(msg)
		if idx < 0 {
			break
		}
		end := idx + schemeLen
		// Scan the authority segment first (up to '/', '?', '#', or an outer stop
		// byte) so bracketed IPv6 hosts — including after userinfo@ and with RFC 6874
		// %25zone identifiers — consume their matching ']' instead of truncating early
		// and leaking ":port/path".
		for end < len(msg) {
			c := msg[end]
			if c == '/' || c == '?' || c == '#' || isURLStopByte(c) {
				break
			}
			if c == '[' && (end == idx+schemeLen || msg[end-1] == '@') {
				end++
				for end < len(msg) && isIPv6HostZoneByte(msg[end]) {
					end++
				}
				if end < len(msg) && msg[end] == ']' {
					end++
				}
				continue
			}
			end++
		}
		for end < len(msg) && !isURLStopByte(msg[end]) {
			end++
		}
		msg = msg[:idx] + "[redacted-url]" + msg[end:]
	}
	return msg
}

func indexInlineHTTPScheme(s string) (int, int) {
	lower := asciiLower(s)
	bestIdx := -1
	bestLen := 0
	for _, scheme := range []string{"https://", "http://"} {
		if idx := strings.Index(lower, scheme); idx >= 0 && (bestIdx < 0 || idx < bestIdx) {
			bestIdx = idx
			bestLen = len(scheme)
		}
	}
	return bestIdx, bestLen
}

// asciiLower lowercases ASCII 'A'..'Z' byte-for-byte while leaving all non-ASCII
// bytes untouched, preserving exact 1-to-1 byte offsets with s (unlike
// strings.ToLower on UTF-8 runes whose lowercase form changes byte length).
func asciiLower(s string) string {
	for i := 0; i < len(s); i++ {
		if s[i] >= 'A' && s[i] <= 'Z' {
			b := []byte(s)
			for ; i < len(b); i++ {
				if b[i] >= 'A' && b[i] <= 'Z' {
					b[i] += 'a' - 'A'
				}
			}
			return string(b)
		}
	}
	return s
}

func isIPv6HostZoneByte(c byte) bool {
	return (c >= '0' && c <= '9') ||
		(c >= 'a' && c <= 'z') ||
		(c >= 'A' && c <= 'Z') ||
		c == ':' || c == '.' || c == '%' || c == '-' || c == '_' || c == '~'
}

func isURLStopByte(c byte) bool {
	switch c {
	case ' ', '\t', '\n', '\r', '"', '\'', ')', ']', '}', ',', ';':
		return true
	default:
		return false
	}
}

func (s *Server) redactRootPrefix(msg string) string {
	if s.rootPrefix == "/" || msg == "" {
		return msg
	}
	trimmed := strings.TrimSuffix(s.rootPrefix, "/")
	if trimmed == "" {
		return msg
	}
	msg = redactBoundedPrefix(msg, "/v1/fs"+trimmed)
	if escaped := (&url.URL{Path: trimmed}).EscapedPath(); escaped != "" && escaped != trimmed {
		msg = redactBoundedPrefix(msg, "/v1/fs"+escaped)
		msg = redactBoundedPrefix(msg, escaped)
	}
	return redactBoundedPrefix(msg, trimmed)
}

func redactBoundedPrefix(msg, prefix string) string {
	if prefix == "" || !strings.Contains(msg, prefix) {
		return msg
	}
	var b strings.Builder
	b.Grow(len(msg))
	cursor := 0
	for {
		rel := strings.Index(msg[cursor:], prefix)
		if rel < 0 {
			b.WriteString(msg[cursor:])
			break
		}
		idx := cursor + rel
		afterIdx := idx + len(prefix)
		leftOK := idx == 0 || isPathLeftBoundary(msg[idx-1])
		if leftOK {
			if afterIdx < len(msg) && msg[afterIdx] == '/' {
				b.WriteString(msg[cursor:idx])
				b.WriteByte('/')
				cursor = afterIdx + 1
				continue
			}
			if afterIdx == len(msg) || isPathRightBoundary(msg[afterIdx]) {
				b.WriteString(msg[cursor:idx])
				b.WriteByte('/')
				cursor = afterIdx
				continue
			}
		}
		b.WriteString(msg[cursor:afterIdx])
		cursor = afterIdx
	}
	return b.String()
}

func isPathLeftBoundary(c byte) bool {
	switch c {
	case ' ', '\t', '\n', '\r', '"', '\'', '(', '[', '{', ':', '=', ',', ';':
		return true
	default:
		return false
	}
}

func isPathRightBoundary(c byte) bool {
	switch c {
	case ' ', '\t', '\n', '\r', '"', '\'', ')', ']', '}', ':', ',', ';', '?':
		return true
	default:
		return false
	}
}

// trimIncompleteUTF8Tail removes ONLY a genuinely valid partial UTF-8 rune
// sequence at the tail of a byte-truncated buffer. When lookahead is non-nil
// (the first byte past max_bytes), the tail + lookahead byte must also remain a
// valid complete or incomplete UTF-8 sequence so corrupt continuations such as
// 0xC2 0x41 are rejected rather than masked by truncation.
func trimIncompleteUTF8Tail(b []byte, lookahead *byte) ([]byte, bool) {
	n := len(b)
	for cut := 1; cut <= 3 && cut <= n; cut++ {
		tail := b[n-cut:]
		if !utf8.FullRune(tail) && utf8.Valid(b[:n-cut]) {
			if lookahead != nil {
				ext := make([]byte, len(tail)+1)
				copy(ext, tail)
				ext[len(tail)] = *lookahead
				if utf8.FullRune(ext) && !utf8.Valid(ext) {
					return b, false
				}
			}
			return b[:n-cut], true
		}
	}
	return b, false
}
