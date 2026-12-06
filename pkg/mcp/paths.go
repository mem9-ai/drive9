package mcp

import (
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
		return "", fmt.Errorf("invalid path %q: %w", raw, err)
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
			return "", errors.New(s.redactRootPrefix(err.Error()))
		}
		return out, nil
	}
	out, err := pathutil.Canonicalize(combined)
	if err != nil {
		return "", errors.New(s.redactRootPrefix(err.Error()))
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
	return toolErrorResult(fmt.Sprintf("%s: %s", action, s.sanitizeBackendError(err)))
}

func (s *Server) sanitizeBackendError(err error) string {
	if err == nil {
		return ""
	}
	msg := unwrapTransportErrorText(err)
	msg = redactInlineHTTPURLs(msg)
	if ep, ok := s.backend.(endpointProvider); ok {
		for _, tok := range ep.backendEndpoints() {
			if tok != "" {
				msg = strings.ReplaceAll(msg, tok, "[redacted]")
			}
		}
	}
	return s.redactRootPrefix(msg)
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
		if err == urlErr {
			return inner
		}
		// Safely format outer wrapper without panicking if an inner HostnameError has nil Certificate.
		var hostCheck x509.HostnameError
		if errors.As(urlErr.Err, &hostCheck) && hostCheck.Certificate == nil {
			return inner
		}
		return strings.ReplaceAll(err.Error(), urlErr.Error(), inner)
	}

	var hostErr x509.HostnameError
	if errors.As(err, &hostErr) {
		if hostErr.Certificate == nil {
			return "tls certificate hostname mismatch"
		}
		return strings.ReplaceAll(err.Error(), hostErr.Error(), "tls certificate hostname mismatch")
	}

	msg := err.Error()

	var opErr *net.OpError
	if errors.As(err, &opErr) {
		inner := opErr.Op + " failed"
		if opErr.Err != nil {
			inner = unwrapTransportErrorText(opErr.Err)
		}
		return strings.ReplaceAll(msg, opErr.Error(), inner)
	}

	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		cause := strings.TrimSpace(dnsErr.Err)
		if cause == "" {
			cause = "lookup failed"
		}
		return strings.ReplaceAll(msg, dnsErr.Error(), "dns lookup: "+cause)
	}

	return msg
}

func redactInlineHTTPURLs(msg string) string {
	for _, scheme := range []string{"https://", "http://"} {
		for {
			idx := strings.Index(msg, scheme)
			if idx < 0 {
				break
			}
			end := idx + len(scheme)
			for end < len(msg) && !isURLStopByte(msg[end]) {
				end++
			}
			msg = msg[:idx] + "[redacted-url]" + msg[end:]
		}
	}
	return msg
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
