package client

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// pacingServer answers every request with fail (until it succeeds), counting hits.
type pacingServer struct {
	*httptest.Server
	hits atomic.Int32
}

// newPacingServer serves refuse for the first failFirst hits of allowPath and
// succeeds afterwards.
func newPacingServer(t *testing.T, failFirst int32, refuse func(w http.ResponseWriter)) *pacingServer {
	t.Helper()
	s := &pacingServer{}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.hits.Add(1) <= failFirst {
			refuse(w)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = w.Write([]byte("payload"))
	}))
	t.Cleanup(s.Close)
	return s
}

// rateLimited answers the server's admission refusal shape.
func rateLimited(w http.ResponseWriter) {
	w.Header().Set("Retry-After", "0")
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusTooManyRequests)
	_, _ = w.Write([]byte(`{"error":"read budget exhausted; retry after 1s","code":"rate_limited"}`))
}

func TestReadErrorCapturesThePacingContract(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "3")
		w.Header().Set("RateLimit-Limit", "300")
		w.Header().Set("RateLimit-Remaining", "0")
		w.Header().Set("RateLimit-Reset", "2")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":"write budget exhausted; retry after 3s","code":"rate_limited"}`))
	}))
	defer srv.Close()

	resp, err := New(srv.URL, "").do(mustRequest(t, http.MethodGet, srv.URL))
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	statusErr, ok := readError(resp).(*StatusError)
	if !ok {
		t.Fatalf("readError = %T, want *StatusError", err)
	}
	if statusErr.StatusCode != http.StatusTooManyRequests || statusErr.Code != "rate_limited" || statusErr.Message != "write budget exhausted; retry after 3s" {
		t.Fatalf("status error = %+v", statusErr)
	}
	if statusErr.RetryAfter != 3*time.Second {
		t.Fatalf("retry after = %s, want 3s", statusErr.RetryAfter)
	}
	if !IsRateLimited(statusErr) {
		t.Fatal("IsRateLimited = false, want true")
	}
	if got := RetryAfterOf(statusErr); got != 3*time.Second {
		t.Fatalf("RetryAfterOf = %s, want 3s", got)
	}
	if statusErr.RateLimit == nil {
		t.Fatal("RateLimit = nil, want the pacing hint")
	}
	if statusErr.RateLimit.Limit == nil || *statusErr.RateLimit.Limit != 300 {
		t.Fatalf("RateLimit.Limit = %v, want 300", statusErr.RateLimit.Limit)
	}
	if statusErr.RateLimit.Remaining == nil || *statusErr.RateLimit.Remaining != 0 {
		t.Fatalf("RateLimit.Remaining = %v, want 0", statusErr.RateLimit.Remaining)
	}
	if statusErr.RateLimit.Reset == nil || *statusErr.RateLimit.Reset != 2*time.Second {
		t.Fatalf("RateLimit.Reset = %v, want 2s", statusErr.RateLimit.Reset)
	}
}

func TestReadErrorWithoutPacingHeadersLeavesThemEmpty(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":"not found","code":"not_found"}`))
	}))
	defer srv.Close()

	resp, err := New(srv.URL, "").do(mustRequest(t, http.MethodGet, srv.URL))
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	statusErr, ok := readError(resp).(*StatusError)
	if !ok {
		t.Fatal("readError is not a *StatusError")
	}
	if statusErr.RetryAfter != 0 || statusErr.RateLimit != nil {
		t.Fatalf("pacing fields = %+v, want empty", statusErr)
	}
	if IsRateLimited(statusErr) {
		t.Fatal("IsRateLimited = true for a 404")
	}
	if got := RetryAfterOf(statusErr); got != 0 {
		t.Fatalf("RetryAfterOf = %s, want 0", got)
	}
}

func TestReadErrorIgnoresMalformedPacingHeaders(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// The HTTP-date form and a negative quantity are both outside the
		// contract the server writes; neither may be guessed at.
		w.Header().Set("Retry-After", "Wed, 21 Oct 2015 07:28:00 GMT")
		w.Header().Set("RateLimit-Limit", "-3")
		w.Header().Set("RateLimit-Remaining", "NaN")
		w.Header().Set("RateLimit-Reset", "soon")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":"server is overloaded; retry after 1s","code":"server_overloaded"}`))
	}))
	defer srv.Close()

	resp, err := New(srv.URL, "").do(mustRequest(t, http.MethodGet, srv.URL))
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	statusErr, ok := readError(resp).(*StatusError)
	if !ok {
		t.Fatal("readError is not a *StatusError")
	}
	if statusErr.RetryAfter != 0 {
		t.Fatalf("retry after = %s, want 0", statusErr.RetryAfter)
	}
	if statusErr.RateLimit != nil {
		t.Fatalf("RateLimit = %+v, want nil", statusErr.RateLimit)
	}
}

func TestParseRetryAfter(t *testing.T) {
	for _, tc := range []struct {
		in    string
		want  time.Duration
		valid bool
	}{
		{in: "0", want: 0, valid: true},
		{in: "3", want: 3 * time.Second, valid: true},
		{in: " 12 ", want: 12 * time.Second, valid: true},
		{in: "", valid: false},
		{in: "-1", valid: false},
		{in: "3.5", valid: false},
		{in: "Wed, 21 Oct 2015 07:28:00 GMT", valid: false},
		{in: "999999999", want: 24 * time.Hour, valid: true},
		{in: "10000000000", want: 24 * time.Hour, valid: true},
	} {
		got, ok := parseRetryAfter(tc.in)
		if ok != tc.valid || got != tc.want {
			t.Fatalf("parseRetryAfter(%q) = %s,%v want %s,%v", tc.in, got, ok, tc.want, tc.valid)
		}
	}
}

func TestPacingRetryIsOffByDefault(t *testing.T) {
	srv := newPacingServer(t, 1, rateLimited)
	c := New(srv.URL, "")

	resp, err := c.do(mustRequest(t, http.MethodGet, srv.URL))
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want the refusal returned to the caller", resp.StatusCode)
	}
	if got := srv.hits.Load(); got != 1 {
		t.Fatalf("requests = %d, want 1: the SDK must not retry unless asked", got)
	}
}

func TestPacingRetryWaitsOutARefusal(t *testing.T) {
	srv := newPacingServer(t, 1, rateLimited)
	c := New(srv.URL, "")
	c.EnablePacingRetry()

	resp, err := c.do(mustRequest(t, http.MethodGet, srv.URL))
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want the retried success", resp.StatusCode)
	}
	if got := srv.hits.Load(); got != 2 {
		t.Fatalf("requests = %d, want 2", got)
	}
}

func TestPacingRetryIsBounded(t *testing.T) {
	srv := newPacingServer(t, 1000, rateLimited)
	c := New(srv.URL, "")
	c.EnablePacingRetry()

	resp, err := c.do(mustRequest(t, http.MethodGet, srv.URL))
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want the final refusal", resp.StatusCode)
	}
	if got := srv.hits.Load(); got != 1+admissionRetryAttempts {
		t.Fatalf("requests = %d, want %d", got, 1+admissionRetryAttempts)
	}
}

func TestPacingRetrySkipsNonIdempotentRequests(t *testing.T) {
	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodDelete, http.MethodPatch} {
		t.Run(method, func(t *testing.T) {
			srv := newPacingServer(t, 1, rateLimited)
			c := New(srv.URL, "")
			c.EnablePacingRetry()

			req, err := http.NewRequestWithContext(context.Background(), method, srv.URL, nil)
			if err != nil {
				t.Fatal(err)
			}
			resp, err := c.do(req)
			if err != nil {
				t.Fatalf("do: %v", err)
			}
			defer func() { _ = resp.Body.Close() }()
			if resp.StatusCode != http.StatusTooManyRequests {
				t.Fatalf("status = %d, want the refusal", resp.StatusCode)
			}
			if got := srv.hits.Load(); got != 1 {
				t.Fatalf("requests = %d, want 1 for %s", got, method)
			}
		})
	}
}

func TestPacingRetrySkipsErrorsTheServerDidNotPace(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		header string
	}{
		{name: "server error with retry-after", status: http.StatusInternalServerError, header: "0"},
		{name: "unpaced overload", status: http.StatusServiceUnavailable},
		{name: "bad gateway", status: http.StatusBadGateway, header: "0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := newPacingServer(t, 1, func(w http.ResponseWriter) {
				if tc.header != "" {
					w.Header().Set("Retry-After", tc.header)
				}
				w.WriteHeader(tc.status)
			})
			c := New(srv.URL, "")
			c.EnablePacingRetry()

			resp, err := c.do(mustRequest(t, http.MethodGet, srv.URL))
			if err != nil {
				t.Fatalf("do: %v", err)
			}
			defer func() { _ = resp.Body.Close() }()
			if resp.StatusCode != tc.status {
				t.Fatalf("status = %d, want %d", resp.StatusCode, tc.status)
			}
			if got := srv.hits.Load(); got != 1 {
				t.Fatalf("requests = %d, want 1", got)
			}
		})
	}
}

func TestPacingRetryHonorsAPacedOverload(t *testing.T) {
	srv := newPacingServer(t, 1, func(w http.ResponseWriter) {
		w.Header().Set("Retry-After", "0")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":"server is overloaded; retry after 1s","code":"server_overloaded"}`))
	})
	c := New(srv.URL, "")
	c.EnablePacingRetry()

	resp, err := c.do(mustRequest(t, http.MethodGet, srv.URL))
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want the retried success", resp.StatusCode)
	}
	if got := srv.hits.Load(); got != 2 {
		t.Fatalf("requests = %d, want 2", got)
	}
}

func TestPacingRetryDeclinesADelayItWillNotHonor(t *testing.T) {
	// A window longer than admissionRetryMaxDelay is the caller's to wait out: a
	// one-shot command reports the refusal instead of sleeping a shorter window
	// the server already said would not be enough.
	srv := newPacingServer(t, 1, func(w http.ResponseWriter) {
		w.Header().Set("Retry-After", "30")
		w.WriteHeader(http.StatusTooManyRequests)
	})
	c := New(srv.URL, "")
	c.EnablePacingRetry()

	resp, err := c.do(mustRequest(t, http.MethodGet, srv.URL))
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want the refusal", resp.StatusCode)
	}
	if got := srv.hits.Load(); got != 1 {
		t.Fatalf("requests = %d, want 1", got)
	}
}

func TestPacingRetryLeavesTooLittleDeadlineAlone(t *testing.T) {
	srv := newPacingServer(t, 1, func(w http.ResponseWriter) {
		// Retryable on its own (2s < the 5s ceiling), but not inside 500ms.
		w.Header().Set("Retry-After", "2")
		w.WriteHeader(http.StatusTooManyRequests)
	})
	c := New(srv.URL, "")
	c.EnablePacingRetry()

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	resp, err := c.do(req)
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want the refusal", resp.StatusCode)
	}
	if got := srv.hits.Load(); got != 1 {
		t.Fatalf("requests = %d, want 1: a retry that cannot fit the deadline must not be started", got)
	}
	if elapsed := time.Since(start); elapsed > 400*time.Millisecond {
		t.Fatalf("do took %s, want no wait", elapsed)
	}
}

func TestPacingRetryRetriesHeadRequests(t *testing.T) {
	srv := newPacingServer(t, 1, rateLimited)
	c := New(srv.URL, "")
	c.EnablePacingRetry()

	resp, err := c.do(mustRequest(t, http.MethodHead, srv.URL))
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want the retried success", resp.StatusCode)
	}
	if got := srv.hits.Load(); got != 2 {
		t.Fatalf("requests = %d, want 2", got)
	}
}

func TestPacingRetrySkipsARequestWithABody(t *testing.T) {
	srv := newPacingServer(t, 1, rateLimited)
	c := New(srv.URL, "")
	c.EnablePacingRetry()

	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL, strings.NewReader("query"))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := c.do(req)
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want the refusal", resp.StatusCode)
	}
	if got := srv.hits.Load(); got != 1 {
		t.Fatalf("requests = %d, want 1: a body cannot be replayed", got)
	}
}

func TestPacingRetryStopsWhenTheCallerGivesUpWhileWaiting(t *testing.T) {
	// Cancel on the refusal itself, not on a timer: the assertion has to be that
	// the wait stops, not that a scheduler happened to interleave a sleep.
	served := make(chan struct{})
	var once sync.Once
	srv := newPacingServer(t, 1, func(w http.ResponseWriter) {
		once.Do(func() { close(served) })
		w.Header().Set("Retry-After", "2")
		w.WriteHeader(http.StatusTooManyRequests)
	})
	c := New(srv.URL, "")
	c.EnablePacingRetry()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		<-served
		cancel()
	}()
	resp, err := c.do(req)
	if resp != nil {
		_ = resp.Body.Close()
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
	if got := srv.hits.Load(); got != 1 {
		t.Fatalf("requests = %d, want 1: the cancelled wait must not send a second request", got)
	}
}

func TestReadRuntimeHTTPErrorKeepsPacingHeadersOnBodyFailure(t *testing.T) {
	resp := &http.Response{
		StatusCode: http.StatusTooManyRequests,
		Header:     http.Header{"Retry-After": []string{"30"}},
		Body:       io.NopCloser(io.MultiReader(strings.NewReader(`{"error":"busy"`), errReader{})),
	}
	err := readRuntimeHTTPError(resp)
	statusErr, ok := err.(*StatusError)
	if !ok {
		t.Fatalf("error = %T, want *StatusError", err)
	}
	if statusErr.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429", statusErr.StatusCode)
	}
	if statusErr.RetryAfter != 30*time.Second {
		t.Fatalf("retry after = %s, want 30s: a body failure must not drop the hint", statusErr.RetryAfter)
	}
}

// errReader fails every read, standing in for a truncated body.
type errReader struct{}

func (errReader) Read([]byte) (int, error) { return 0, errors.New("body read failed") }

func TestPacingRetryDelayContract(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		header string
		want   time.Duration
		paced  bool
	}{
		{name: "rate limited with a window", status: http.StatusTooManyRequests, header: "3", want: 3 * time.Second, paced: true},
		{name: "rate limited without a window", status: http.StatusTooManyRequests, want: admissionRetryDefaultDelay, paced: true},
		{name: "rate limited immediately", status: http.StatusTooManyRequests, header: "0", want: 0, paced: true},
		{name: "rate limited beyond the ceiling", status: http.StatusTooManyRequests, header: "6", paced: false},
		{name: "overloaded with a window", status: http.StatusServiceUnavailable, header: "2", want: 2 * time.Second, paced: true},
		{name: "overloaded without a window", status: http.StatusServiceUnavailable, paced: false},
		{name: "overloaded beyond the ceiling", status: http.StatusServiceUnavailable, header: "60", paced: false},
		{name: "server error", status: http.StatusInternalServerError, header: "2", paced: false},
		{name: "not found", status: http.StatusNotFound, paced: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resp := &http.Response{StatusCode: tc.status, Header: http.Header{}}
			if tc.header != "" {
				resp.Header.Set("Retry-After", tc.header)
			}
			got, paced := pacingRetryDelay(resp)
			if paced != tc.paced || got != tc.want {
				t.Fatalf("pacingRetryDelay = %s,%v want %s,%v", got, paced, tc.want, tc.paced)
			}
		})
	}
}

func TestPacingRetrySurvivesWithView(t *testing.T) {
	// A view-bound client issues the same data-plane reads against the same
	// budgets, so the opt-in must survive the shallow clone WithView makes.
	srv := newPacingServer(t, 1, rateLimited)
	c := New(srv.URL, "")
	c.EnablePacingRetry()
	viewClient, err := c.WithView(ViewBinding{})
	if err != nil {
		t.Fatalf("WithView: %v", err)
	}

	resp, err := viewClient.do(mustRequest(t, http.MethodGet, srv.URL))
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want the retried success", resp.StatusCode)
	}
	if got := srv.hits.Load(); got != 2 {
		t.Fatalf("requests = %d, want 2: the view clone dropped the opt-in", got)
	}
}

func TestParseRateLimitFloatRejectsNonFinite(t *testing.T) {
	for _, tc := range []struct {
		in    string
		want  float64
		valid bool
	}{
		{in: "300", want: 300, valid: true},
		{in: "0", want: 0, valid: true},
		{in: "-0", want: 0, valid: true},
		{in: "", valid: false},
		{in: "-3", valid: false},
		{in: "NaN", valid: false},
		{in: "-NaN", valid: false},
		{in: "Inf", valid: false},
		{in: "+Inf", valid: false},
		{in: "Infinity", valid: false},
	} {
		got, ok := parseRateLimitFloat(tc.in)
		if ok != tc.valid || got != tc.want {
			t.Fatalf("parseRateLimitFloat(%q) = %v,%v want %v,%v", tc.in, got, ok, tc.want, tc.valid)
		}
	}
}

func TestStatusErrorFromBytesKeepsPacingHeaders(t *testing.T) {
	header := http.Header{}
	header.Set("Retry-After", "4")
	header.Set("RateLimit-Limit", "300")
	header.Set("RateLimit-Remaining", "0")
	header.Set("RateLimit-Reset", "3")

	se := statusErrorFromBytes(http.StatusTooManyRequests, header, []byte(`{"error":"write budget exhausted; retry after 4s","code":"rate_limited"}`))
	if !IsRateLimited(se) {
		t.Fatal("IsRateLimited = false on the layer-control path")
	}
	if se.RetryAfter != 4*time.Second {
		t.Fatalf("retry after = %s, want 4s", se.RetryAfter)
	}
	if se.RateLimit == nil || se.RateLimit.Limit == nil || *se.RateLimit.Limit != 300 {
		t.Fatalf("RateLimit = %+v", se.RateLimit)
	}
}

func TestReadRuntimeHTTPErrorKeepsPacingHeaders(t *testing.T) {
	resp := &http.Response{
		StatusCode: http.StatusServiceUnavailable,
		Header:     http.Header{"Retry-After": []string{"2"}},
		Body:       io.NopCloser(strings.NewReader(`{"error":"server is overloaded; retry after 2s","code":"server_overloaded"}`)),
	}
	err := readRuntimeHTTPError(resp)
	statusErr, ok := err.(*StatusError)
	if !ok {
		t.Fatalf("error = %T, want *StatusError", err)
	}
	if statusErr.RetryAfter != 2*time.Second {
		t.Fatalf("retry after = %s, want 2s", statusErr.RetryAfter)
	}
}

func mustRequest(t *testing.T, method, target string) *http.Request {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), method, target, nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	return req
}
