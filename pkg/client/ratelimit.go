package client

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// The server's data plane enforces per-tenant rate and concurrency budgets and
// answers a refusal with a pacing contract rather than a queue:
//
//	429 rate_limited / concurrency_limited  (a tenant budget)
//	503 server_overloaded                   (a process-wide ceiling)
//
// plus Retry-After second and, when it measured one, RateLimit-Limit /
// RateLimit-Remaining / RateLimit-Reset. A refusal admits no work, so retrying
// the same idempotent request after the advertised delay is safe; the limits
// below keep that retry bounded instead of turning a CLI command into a waiter.
const (
	// admissionRetryAttempts is how many extra attempts one idempotent request
	// may make after a pacing refusal.
	admissionRetryAttempts = 2
	// admissionRetryMaxDelay caps a Retry-After taken from a response, so a
	// bogus header cannot park a command for minutes.
	admissionRetryMaxDelay = 5 * time.Second
	// admissionRetryDefaultDelay covers a 429 that carries no Retry-After, which
	// is what a proxy in front of the server produces.
	admissionRetryDefaultDelay = time.Second
	// admissionRetryDeadlineSlack keeps a retry from eating a caller's whole
	// remaining deadline: waiting is pointless if the request would time out
	// before it is sent again.
	admissionRetryDeadlineSlack = 100 * time.Millisecond
	// maxPacingRetryDrainBytes bounds what a retried refusal body may cost to
	// drain. Draining keeps the connection reusable; the cap keeps a large
	// error body from being read for no reason.
	maxPacingRetryDrainBytes = 4 << 10
	// maxRetryAfterSeconds clamps an absurd header before the Duration
	// multiplication can overflow. A day is already far beyond any window this
	// client honors, and each caller clamps again to its own ceiling.
	maxRetryAfterSeconds = 24 * 60 * 60
)

// RateLimitInfo is the pacing hint a server attaches to an admission refusal:
// the burst or in-flight cap the request was measured against, what was left of
// it, and when it resets. Every field is a pointer because a server may send
// only some of the three headers.
type RateLimitInfo struct {
	Limit     *float64
	Remaining *float64
	Reset     *time.Duration
}

// IsRateLimited reports whether err is an HTTP 429: a per-tenant rate or
// concurrency budget refused the request.
func IsRateLimited(err error) bool {
	var statusErr *StatusError
	return errors.As(err, &statusErr) && statusErr.StatusCode == http.StatusTooManyRequests
}

// RetryAfterOf returns the delay the server asked the caller to wait before
// retrying, or zero when the error carries no such hint.
func RetryAfterOf(err error) time.Duration {
	var statusErr *StatusError
	if !errors.As(err, &statusErr) {
		return 0
	}
	return statusErr.RetryAfter
}

// EnablePacingRetry turns on the bounded retry of idempotent requests that the
// server refused with a pacing answer (429, or a 503 that states Retry-After).
//
// It is off by default on purpose. The SDK hands the caller a typed StatusError
// so a decision to wait is the caller's: a FUSE mount retries at its own layer
// with its own budget, and retrying twice would multiply both. The CLI enables it
// for its one-shot commands, where a single admission refusal would otherwise end
// the command with an error the user can only retry by hand.
func (c *Client) EnablePacingRetry() {
	c.pacingRetryAttempts = admissionRetryAttempts
}

// sendWithRetry executes req and retries a pacing refusal of an idempotent
// request. Only GET and HEAD are retried, and only a 429 (always) or a 503 that
// states Retry-After (so a drain or an exhaustion the server wants the caller to
// wait out is honored, while a plain 5xx is returned immediately). A request
// with a body is never retried: the body cannot be replayed, and a
// non-idempotent method could apply twice.
func (c *Client) sendWithRetry(req *http.Request, hc *http.Client) (*http.Response, error) {
	attempt := 0
	for {
		resp, err := hc.Do(req)
		if err != nil {
			return nil, err
		}
		if c.pacingRetryAttempts <= 0 || attempt >= c.pacingRetryAttempts || !pacingRetryApplicable(req, resp) {
			return resp, nil
		}
		delay, ok := pacingRetryDelay(resp)
		if !ok || retryWouldOutlastDeadline(req.Context(), delay) {
			return resp, nil
		}
		// The refusal is being replaced by a retry: drain (bounded) and close so
		// the connection can be reused, then wait out the advertised window
		// unless the caller gives up first.
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxPacingRetryDrainBytes))
		_ = resp.Body.Close()
		timer := time.NewTimer(delay)
		select {
		case <-req.Context().Done():
			timer.Stop()
			return nil, req.Context().Err()
		case <-timer.C:
		}
		attempt++
		// A GET/HEAD carries no body, so replaying it needs no new payload.
		req = req.Clone(req.Context())
	}
}

// pacingRetryApplicable reports whether resp is a refusal worth retrying for
// this request.
func pacingRetryApplicable(req *http.Request, resp *http.Response) bool {
	if req.Body != nil && req.Body != http.NoBody {
		return false
	}
	switch req.Method {
	case http.MethodGet, http.MethodHead:
	default:
		return false
	}
	switch resp.StatusCode {
	case http.StatusTooManyRequests:
		return true
	case http.StatusServiceUnavailable:
		// A 503 with no pacing hint may be a genuine outage or a drained server;
		// retrying it would guess, so it is returned as-is.
		return resp.Header.Get("Retry-After") != ""
	default:
		return false
	}
}

// pacingRetryDelay returns how long to wait before retrying a refusal.
func pacingRetryDelay(resp *http.Response) (time.Duration, bool) {
	if delay, ok := parseRetryAfter(resp.Header.Get("Retry-After")); ok {
		if delay > admissionRetryMaxDelay {
			delay = admissionRetryMaxDelay
		}
		return delay, true
	}
	if resp.StatusCode == http.StatusTooManyRequests {
		return admissionRetryDefaultDelay, true
	}
	return 0, false
}

// retryWouldOutlastDeadline reports whether waiting delay would leave no time to
// send the retry inside the caller's deadline.
func retryWouldOutlastDeadline(ctx context.Context, delay time.Duration) bool {
	if ctx == nil {
		return false
	}
	deadline, ok := ctx.Deadline()
	if !ok {
		return false
	}
	return time.Until(deadline) <= delay+admissionRetryDeadlineSlack
}

// parseRetryAfter parses the delta-seconds form of Retry-After, clamping an
// absurd value to maxRetryAfterSeconds so the Duration multiplication cannot
// overflow. Callers clamp again to their own ceiling. The HTTP-date form is
// deliberately not accepted: the server always sends integer seconds, and an
// absolute deadline learned from a skewed clock is worse than no hint. Zero is a
// valid value and means "retry immediately".
func parseRetryAfter(value string) (time.Duration, bool) {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0, false
	}
	seconds, err := strconv.ParseInt(value, 10, 64)
	if err != nil || seconds < 0 {
		return 0, false
	}
	if seconds > maxRetryAfterSeconds {
		seconds = maxRetryAfterSeconds
	}
	return time.Duration(seconds) * time.Second, true
}

// rateLimitInfoFromHeaders reads the RateLimit-* pacing headers, returning nil
// when the server sent none of them.
func rateLimitInfoFromHeaders(header http.Header) *RateLimitInfo {
	limit, hasLimit := parseRateLimitFloat(header.Get("RateLimit-Limit"))
	remaining, hasRemaining := parseRateLimitFloat(header.Get("RateLimit-Remaining"))
	reset, hasReset := parseRetryAfter(header.Get("RateLimit-Reset"))
	if !hasLimit && !hasRemaining && !hasReset {
		return nil
	}
	info := &RateLimitInfo{}
	if hasLimit {
		info.Limit = &limit
	}
	if hasRemaining {
		info.Remaining = &remaining
	}
	if hasReset {
		info.Reset = &reset
	}
	return info
}

// parseRateLimitFloat parses a RateLimit-Limit/Remaining value. The server
// writes these as whole numbers today, but they are quantities rather than
// counts, so a fractional value from a future server is still accepted.
func parseRateLimitFloat(value string) (float64, bool) {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0, false
	}
	parsed, err := strconv.ParseFloat(value, 64)
	if err != nil || parsed < 0 {
		return 0, false
	}
	return parsed, true
}

// retryAfterFromHeaders returns the Retry-After delay a response carries, or
// zero when it carries none.
func retryAfterFromHeaders(header http.Header) time.Duration {
	delay, ok := parseRetryAfter(header.Get("Retry-After"))
	if !ok {
		return 0
	}
	return delay
}
