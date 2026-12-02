package client

import (
	"context"
	"errors"
	"math"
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
	// admissionRetryMaxDelay is the longest window this client waits out. A
	// refusal that asks for more is declined (the caller is told to wait) rather
	// than slept for a shorter, useless period, which also keeps a bogus header
	// from parking a command for minutes.
	admissionRetryMaxDelay = 5 * time.Second
	// admissionRetryDefaultDelay covers a 429 that carries no Retry-After, which
	// is what a proxy in front of the server produces.
	admissionRetryDefaultDelay = time.Second
	// admissionRetryDeadlineSlack keeps a retry from eating a caller's whole
	// remaining deadline: waiting is pointless if the request would time out
	// before it is sent again.
	admissionRetryDeadlineSlack = 100 * time.Millisecond
	// maxRetryAfterSeconds bounds an absurd header before the Duration
	// multiplication can overflow. A day is already far beyond any window this
	// client honors; each caller then decides what to do with the parsed value
	// (the pacing retry declines a window above its ceiling, the recursive-delete
	// loop caps its own).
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

// sendWithRetry executes req and retries a pacing refusal, when the client opted
// in and the request can be replayed at all.
func (c *Client) sendWithRetry(req *http.Request, hc *http.Client) (*http.Response, error) {
	if !c.pacingRetryEligible(req) {
		return hc.Do(req)
	}
	for attempt := 0; ; attempt++ {
		resp, err := hc.Do(req)
		if err != nil {
			return nil, err
		}
		delay, paced := pacingRetryDelay(resp)
		if !paced || attempt >= c.pacingRetryAttempts || retryWouldOutlastDeadline(req.Context(), delay) {
			return resp, nil
		}
		// The refusal is being replaced by a retry, so its body is dropped
		// unread: draining it would keep the connection reusable, but a body that
		// stalls mid-read would also stall the retry, and this client has no
		// overall body timeout. Losing one connection is the cheaper mistake.
		_ = resp.Body.Close()
		timer := time.NewTimer(delay)
		select {
		case <-req.Context().Done():
			timer.Stop()
			return nil, req.Context().Err()
		case <-timer.C:
		}
		// A GET/HEAD carries no body, so replaying it needs no new payload.
		req = req.Clone(req.Context())
	}
}

// pacingRetryEligible reports whether the request may be replayed at all: the
// client opted in, the method is idempotent, and there is no body to replay.
func (c *Client) pacingRetryEligible(req *http.Request) bool {
	if c == nil || req == nil || c.pacingRetryAttempts <= 0 {
		return false
	}
	if req.Body != nil && req.Body != http.NoBody {
		return false
	}
	return req.Method == http.MethodGet || req.Method == http.MethodHead
}

// pacingRetryDelay returns how long to wait before retrying a pacing refusal. It
// is the one place the refusal contract is read: a 429 is always retried (with a
// 1s fallback when a proxy dropped Retry-After), a 503 only when the server
// stated Retry-After, and a window longer than admissionRetryMaxDelay is left to
// the caller rather than slept for a shorter, useless period.
func pacingRetryDelay(resp *http.Response) (time.Duration, bool) {
	if resp == nil {
		return 0, false
	}
	advertised, stated := parseRetryAfter(resp.Header.Get("Retry-After"))
	switch resp.StatusCode {
	case http.StatusTooManyRequests:
		if !stated {
			return admissionRetryDefaultDelay, true
		}
	case http.StatusServiceUnavailable:
		if !stated {
			return 0, false
		}
	default:
		return 0, false
	}
	if advertised > admissionRetryMaxDelay {
		return 0, false
	}
	return advertised, true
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

// parseRetryAfter parses the delta-seconds form of Retry-After, bounding an
// absurd value to maxRetryAfterSeconds so the Duration multiplication cannot
// overflow; callers decide what to do with it (the pacing retry declines a
// window above its ceiling, the recursive-delete loop caps its own). The
// HTTP-date form is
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
// strconv accepts "NaN" and "Inf" spellings, which no header can mean as a
// budget and which would poison numeric comparisons and JSON diagnostics, so a
// non-finite value is rejected here.
func parseRateLimitFloat(value string) (float64, bool) {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0, false
	}
	parsed, err := strconv.ParseFloat(value, 64)
	if err != nil || math.IsNaN(parsed) || math.IsInf(parsed, 0) || parsed < 0 {
		return 0, false
	}
	if parsed == 0 {
		// Fold -0 into 0 so a JSON diagnostic cannot print "-0".
		parsed = 0
	}
	return parsed, true
}

// attachPacingHeaders copies the pacing contract from header onto statusErr, so
// every *StatusError carries it however it was built. readError is the live
// response path; the layer and runtime helpers build the error from a body they
// already read, and must not drop what the headers said.
func attachPacingHeaders(statusErr *StatusError, header http.Header) *StatusError {
	if statusErr == nil {
		return nil
	}
	statusErr.RetryAfter = retryAfterFromHeaders(header)
	statusErr.RateLimit = rateLimitInfoFromHeaders(header)
	return statusErr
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
