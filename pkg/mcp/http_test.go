package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/mem9-ai/drive9/pkg/client"
)

func TestHTTPHandlerStreamableHTTPContract(t *testing.T) {
	fb := newFakeBackend()
	h, err := NewHTTPHandler(HTTPConfig{
		ServerConfig: Config{
			Backend:       fb,
			RootPrefix:    "/workspace",
			ServerVersion: "1.2.3",
		},
		AllowedOrigins: []string{"https://chatgpt.com", "https://claude.ai"},
	})
	if err != nil {
		t.Fatalf("NewHTTPHandler: %v", err)
	}
	ts := httptest.NewServer(h)
	defer ts.Close()

	postMCP := func(t *testing.T, body string, headers map[string]string) (*http.Response, []byte) {
		t.Helper()
		req, err := http.NewRequest(http.MethodPost, ts.URL, strings.NewReader(body))
		if err != nil {
			t.Fatalf("NewRequest: %v", err)
		}
		req.Header.Set("Content-Type", "application/json; charset=utf-8")
		req.Header.Set("Accept", "application/json, text/event-stream")
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("Do: %v", err)
		}
		defer func() { _ = resp.Body.Close() }()
		raw, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("ReadAll: %v", err)
		}
		return resp, raw
	}

	// 1. initialize negotiating 2025-06-18 with allowed Origin.
	resp, raw := postMCP(t, `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18"}}`, map[string]string{
		"Origin": "https://CLAUDE.AI",
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("initialize status = %d, body = %s", resp.StatusCode, raw)
	}
	if got := resp.Header.Get("Cache-Control"); got != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", got)
	}
	var initResp struct {
		JSONRPC string           `json:"jsonrpc"`
		ID      int              `json:"id"`
		Result  InitializeResult `json:"result"`
	}
	if err := json.Unmarshal(raw, &initResp); err != nil {
		t.Fatalf("unmarshal init: %v (%s)", err, raw)
	}
	if initResp.Result.ProtocolVersion != "2025-06-18" {
		t.Fatalf("protocolVersion = %q, want 2025-06-18", initResp.Result.ProtocolVersion)
	}

	// 2. notifications/initialized returns 202 Accepted with empty body.
	resp, raw = postMCP(t, `{"jsonrpc":"2.0","method":"notifications/initialized"}`, map[string]string{
		MCPProtocolVersionHeader: "2025-06-18",
	})
	if resp.StatusCode != http.StatusAccepted || len(raw) != 0 {
		t.Fatalf("notification status = %d len = %d (%s), want 202 empty", resp.StatusCode, len(raw), raw)
	}

	// 3. Pure client JSON-RPC response returns 202 Accepted with empty body.
	resp, raw = postMCP(t, `{"jsonrpc":"2.0","id":"srv-1","result":{}}`, map[string]string{
		MCPProtocolVersionHeader: "2025-06-18",
	})
	if resp.StatusCode != http.StatusAccepted || len(raw) != 0 {
		t.Fatalf("client response status = %d len = %d (%s), want 202 empty", resp.StatusCode, len(raw), raw)
	}

	// 4. Write + Read round-trip scoped under /workspace without Origin header (server-to-server).
	resp, raw = postMCP(t, `{"jsonrpc":"2.0","id":"w1","method":"tools/call","params":{"name":"drive9_write","arguments":{"path":"/hello.txt","content":"remote-http-ok"}}}`, map[string]string{
		MCPProtocolVersionHeader: "2025-06-18",
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("write status = %d: %s", resp.StatusCode, raw)
	}
	if got := string(fb.files["/workspace/hello.txt"]); got != "remote-http-ok" {
		t.Fatalf("backend file = %q, want remote-http-ok", got)
	}

	resp, raw = postMCP(t, `{"jsonrpc":"2.0","id":"r1","method":"tools/call","params":{"name":"drive9_read","arguments":{"path":"/hello.txt"}}}`, map[string]string{
		MCPProtocolVersionHeader: "2025-06-18",
	})
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(raw), "remote-http-ok") {
		t.Fatalf("read status = %d: %s", resp.StatusCode, raw)
	}

	// 5. Batch request over Streamable HTTP preserves array shape and IDs.
	resp, raw = postMCP(t, `[{"jsonrpc":"2.0","id":10,"method":"ping"},{"jsonrpc":"2.0","method":"notifications/initialized"},{"jsonrpc":"2.0","id":"11","method":"tools/list"}]`, map[string]string{
		MCPProtocolVersionHeader: "2025-03-26",
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("batch status = %d: %s", resp.StatusCode, raw)
	}
	var batchOut []Response
	if err := json.Unmarshal(raw, &batchOut); err != nil || len(batchOut) != 2 {
		t.Fatalf("batch unmarshal err = %v len = %d (%s)", err, len(batchOut), raw)
	}

	// 6. GET and DELETE return 405 Method Not Allowed with Allow: POST.
	for _, method := range []string{http.MethodGet, http.MethodDelete} {
		req, _ := http.NewRequest(method, ts.URL, nil)
		r, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s err: %v", method, err)
		}
		_ = r.Body.Close()
		if r.StatusCode != http.StatusMethodNotAllowed || r.Header.Get("Allow") != http.MethodPost {
			t.Fatalf("%s status = %d Allow = %q, want 405 Allow=POST", method, r.StatusCode, r.Header.Get("Allow"))
		}
	}
}

func TestHTTPHandlerSecurityGuardsAndConcurrency(t *testing.T) {
	blockCh := make(chan struct{})
	startedCh := make(chan struct{}, 1)
	slowBackend := &blockingBackend{
		fakeBackend: newFakeBackend(),
		started:     startedCh,
		release:     blockCh,
	}

	h, err := NewHTTPHandler(HTTPConfig{
		ServerConfig:          Config{Backend: slowBackend},
		AllowedOrigins:        []string{"https://claude.ai"},
		MaxConcurrentRequests: 1,
	})
	if err != nil {
		t.Fatalf("NewHTTPHandler: %v", err)
	}

	// Origin validation: evil origin, "null", and duplicate Origin headers must 403.
	for _, origins := range [][]string{
		{"https://evil.example"},
		{"null"},
		{"https://claude.ai/"},
		{" https://claude.ai"},
		{"https://claude.ai", "https://evil.example"},
		{"https://user@claude.ai"},
	} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
		req.Header.Set("Content-Type", "application/json")
		for _, o := range origins {
			req.Header.Add("Origin", o)
		}
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("origins %v -> status %d, want 403", origins, rec.Code)
		}
	}

	// Content-Type validation -> 415.
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
	req.Header.Set("Content-Type", "text/plain")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("text/plain -> %d, want 415", rec.Code)
	}

	// Accept validation -> 406 when application/json is excluded.
	for _, accept := range []string{"text/event-stream", "application/json;q=0, */*;q=1"} {
		rec = httptest.NewRecorder()
		req = httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", accept)
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotAcceptable {
			t.Fatalf("Accept %q -> %d, want 406", accept, rec.Code)
		}
	}

	// Unsupported / duplicate / whitespace MCP-Protocol-Version -> 400.
	for _, vers := range [][]string{{"2099-01-01"}, {" 2025-06-18"}, {""}, {"2025-06-18", "2025-06-18"}} {
		rec = httptest.NewRecorder()
		req = httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
		req.Header.Set("Content-Type", "application/json")
		for _, v := range vers {
			req.Header.Add(MCPProtocolVersionHeader, v)
		}
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("versions %v -> %d, want 400", vers, rec.Code)
		}
	}

	// Multi-frame JSONL smuggling in a single HTTP POST -> 400 Parse error.
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader("{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}\n{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"ping\"}"))
	req.Header.Set("Content-Type", "application/json")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("multi-value body -> %d, want 400", rec.Code)
	}

	// Concurrency cap: while 1 request is in flight, a 2nd concurrent request gets 429 (-32000).
	doneFirst := make(chan int, 1)
	go func() {
		r1 := httptest.NewRecorder()
		q1 := httptest.NewRequest(http.MethodPost, "/mcp", bytes.NewBufferString(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"drive9_ls","arguments":{"path":"/"}}}`))
		q1.Header.Set("Content-Type", "application/json")
		h.ServeHTTP(r1, q1)
		doneFirst <- r1.Code
	}()
	<-startedCh

	rec2 := httptest.NewRecorder()
	req2 := httptest.NewRequest(http.MethodPost, "/mcp", bytes.NewBufferString(`{"jsonrpc":"2.0","id":2,"method":"ping"}`))
	req2.Header.Set("Content-Type", "application/json")
	h.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusTooManyRequests {
		t.Fatalf("saturated status = %d, want 429 (%s)", rec2.Code, rec2.Body.String())
	}
	var busyResp Response
	if err := json.Unmarshal(rec2.Body.Bytes(), &busyResp); err != nil || busyResp.Error == nil || busyResp.Error.Code != ErrCodeServerBusy {
		t.Fatalf("saturated body = %s, want -32000", rec2.Body.String())
	}

	close(blockCh)
	if code := <-doneFirst; code != http.StatusOK {
		t.Fatalf("first request status = %d, want 200", code)
	}
}

type blockingBackend struct {
	*fakeBackend
	started chan struct{}
	release chan struct{}
}

func (b *blockingBackend) List(ctx context.Context, path string) ([]client.FileInfo, error) {
	select {
	case b.started <- struct{}{}:
	default:
	}
	select {
	case <-b.release:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return b.fakeBackend.List(ctx, path)
}
