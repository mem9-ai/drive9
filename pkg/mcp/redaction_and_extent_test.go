package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/mem9-ai/drive9/pkg/client"
)

func TestRedactInlineHTTPURLsNonASCIIByteExpansionAndContraction(t *testing.T) {
	cli := client.New("https://api.example.test", "placeholder-key")
	be, err := NewClientBackend(cli)
	if err != nil {
		t.Fatalf("NewClientBackend: %v", err)
	}
	srv, err := NewWithConfig(Config{Backend: be})
	if err != nil {
		t.Fatalf("NewWithConfig: %v", err)
	}

	// U+023A 'Ⱥ' (2 bytes -> 3 bytes under strings.ToLower), U+0130 'İ' (2 -> 3),
	// and U+212A 'K' (3 bytes -> 1 byte 'k' under strings.ToLower). Including URLs
	// right at the end of the string exercises the exact slice-bounds panic path.
	cases := []struct {
		name       string
		rawErr     string
		wantPrefix string
		forbidden  []string
	}{
		{
			name:       "expanding_U023A_url_at_end",
			rawErr:     "ȺȺȺ HTTPS://10.9.8.7:8443/secret-path",
			wantPrefix: "ȺȺȺ [redacted-url]",
			forbidden:  []string{"10.9.8.7", "8443", "secret-path", "HTTPS://"},
		},
		{
			name:       "expanding_U0130_ipv6_url_at_end",
			rawErr:     "İİİ HTTP://[fd00::9]:9443/internal",
			wantPrefix: "İİİ [redacted-url]",
			forbidden:  []string{"fd00::9", "9443", "internal", "HTTP://"},
		},
		{
			name:       "contracting_U212A_kelvin_mid_string",
			rawErr:     "KKK Https://vault.corp.internal:8443/token?x=1 trailing-note",
			wantPrefix: "KKK [redacted-url] trailing-note",
			forbidden:  []string{"vault.corp.internal", "8443", "token", "Https://"},
		},
		{
			name:       "ipv6_userinfo_authority",
			rawErr:     "upstream https://user:pass@[fd00::2]:9443/private/object failed",
			wantPrefix: "upstream [redacted-url] failed",
			forbidden:  []string{"user", "pass", "fd00::2", "]:9443", "9443", "private/object"},
		},
		{
			name:       "ipv6_rfc6874_zone_id",
			rawErr:     "dial https://[fe80::1%25eth0]:9443/private/object refused",
			wantPrefix: "dial [redacted-url] refused",
			forbidden:  []string{"fe80::1", "eth0", "]:9443", "9443", "private/object"},
		},
		{
			name:       "bracketed_ipv6_userinfo_and_complex_zone_id",
			rawErr:     "proxy [HTTPS://admin:secret@[fe80::1%25en0_1.vlan-2~x]:9443/private/object] error",
			wantPrefix: "proxy [[redacted-url]] error",
			forbidden:  []string{"admin", "secret", "fe80::1", "en0_1", "vlan-2", "]:9443", "9443", "private/object"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := srv.formatBackendError("read /doc.txt", errors.New(tc.rawErr)).Content[0].Text
			if !utf8.ValidString(got) {
				t.Fatalf("sanitized error is invalid UTF-8: %q", got)
			}
			if !strings.Contains(got, tc.wantPrefix) {
				t.Fatalf("got %q, want substring %q", got, tc.wantPrefix)
			}
			for _, sec := range tc.forbidden {
				if strings.Contains(got, sec) {
					t.Fatalf("sanitized error %q leaked %q", got, sec)
				}
			}
		})
	}
}

func TestSingleRequestOversizedEscapedMutationRejectedBeforeExecution(t *testing.T) {
	fb := newFakeBackend()
	fb.files["/"+strings.Repeat("<", 2300*1024)] = []byte("keep")
	srv, err := NewWithConfig(Config{Backend: fb})
	if err != nil {
		t.Fatalf("NewWithConfig: %v", err)
	}

	// 1. Single drive9_write with 4.6 MiB of '<' in path (< 28 MiB raw input frame,
	// ~32.2 MiB > 28 MiB when double-JSON-escaped in CallToolResult).
	hugePath := "/" + strings.Repeat("<", 4600*1024)
	writeLine := fmt.Sprintf(`{"jsonrpc":"2.0","id":701,"method":"tools/call","params":{"name":"drive9_write","arguments":{"path":%q,"content":"hi"}}}`, hugePath)
	if len(writeLine)+1 >= maxFrameBytes {
		t.Fatalf("test setup error: input frame %d >= maxFrameBytes %d", len(writeLine)+1, maxFrameBytes)
	}

	var out bytes.Buffer
	if err := srv.Serve(context.Background(), strings.NewReader(writeLine+"\n"), &out); err != nil {
		t.Fatalf("Serve single oversized-echo write: %v", err)
	}
	var resp Response
	if err := json.Unmarshal(bytes.TrimSpace(out.Bytes()), &resp); err != nil {
		t.Fatalf("unmarshal write response: %v", err)
	}
	if resp.Error == nil || resp.Error.Code != ErrCodeInvalidParams || !strings.Contains(resp.Error.Message, "mutation response exceeds maximum frame size") {
		t.Fatalf("unexpected write response: %+v", resp)
	}
	if _, wrote := fb.files[hugePath]; wrote {
		t.Fatal("oversized-response single drive9_write mutated backend before failing frame budget")
	}

	// 2. Single drive9_mv where src + dst combined double-escaped echo exceeds 28 MiB.
	srcPath := "/" + strings.Repeat("<", 2300*1024)
	dstPath := "/" + strings.Repeat(">", 2300*1024)
	mvLine := fmt.Sprintf(`{"jsonrpc":"2.0","id":702,"method":"tools/call","params":{"name":"drive9_mv","arguments":{"src":%q,"dst":%q}}}`, srcPath, dstPath)
	out.Reset()
	if err := srv.Serve(context.Background(), strings.NewReader(mvLine+"\n"), &out); err != nil {
		t.Fatalf("Serve single oversized-echo mv: %v", err)
	}
	var mvResp Response
	if err := json.Unmarshal(bytes.TrimSpace(out.Bytes()), &mvResp); err != nil {
		t.Fatalf("unmarshal mv response: %v", err)
	}
	if mvResp.Error == nil || mvResp.Error.Code != ErrCodeInvalidParams {
		t.Fatalf("unexpected mv response: %+v", mvResp)
	}
	if _, stillAtSrc := fb.files[srcPath]; !stillAtSrc {
		t.Fatal("oversized-response single drive9_mv moved source file before failing frame budget")
	}
	if _, movedToDst := fb.files[dstPath]; movedToDst {
		t.Fatal("oversized-response single drive9_mv created destination file before failing frame budget")
	}
}

func TestGatedPipeCancelBeforeQueuedWriteExecutes(t *testing.T) {
	bg := &blockingGrepBackend{fakeBackend: *newFakeBackend(), started: make(chan struct{})}
	srv, err := NewWithConfig(Config{Backend: bg})
	if err != nil {
		t.Fatalf("NewWithConfig: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	inR, inW := io.Pipe()
	t.Cleanup(func() {
		cancel()
		_ = inW.Close()
		_ = inR.Close()
	})

	var out bytes.Buffer
	done := make(chan error, 1)
	go func() {
		done <- srv.Serve(ctx, inR, &out)
	}()

	if _, err := io.WriteString(inW, `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"drive9_grep","arguments":{"query":"gate"}}}`+"\n"); err != nil {
		t.Fatalf("write head grep: %v", err)
	}
	select {
	case <-bg.started:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for head request to enter backend")
	}

	if _, err := io.WriteString(inW, `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"drive9_write","arguments":{"path":"/gated-never.txt","content":"bad"}}}`+"\n"); err != nil {
		t.Fatalf("write gated mutation: %v", err)
	}
	if _, err := io.WriteString(inW, `{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":2,"reason":"deterministic pipe cancel"}}`+"\n"); err != nil {
		t.Fatalf("write cancel for #2: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if srv.queuedFrames.Load() >= 1 {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	if _, err := io.WriteString(inW, `{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":1,"reason":"release head"}}`+"\n"); err != nil {
		t.Fatalf("write cancel for #1: %v", err)
	}
	_ = inW.Close()

	select {
	case serr := <-done:
		if serr != nil {
			t.Fatalf("Serve: %v", serr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Serve to finish")
	}

	bg.mu.Lock()
	_, wrote := bg.files["/gated-never.txt"]
	bg.mu.Unlock()
	if wrote {
		t.Fatal("cancelled queued write executed after gated head request completed")
	}
}

func TestClientBackendV1MultipartCompletePopulatesRevisionAndResourceID(t *testing.T) {
	var (
		gotRevHeader atomic.Value
		gotResHeader atomic.Value
		setmetaCalls atomic.Int64
	)
	var ts *httptest.Server
	ts = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v2/uploads/initiate":
			http.Error(w, "v2 disabled", http.StatusNotFound)
		case r.Method == http.MethodPut && r.URL.Path == "/v1/fs/v1-multi.bin":
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"upload_id": "u-v1",
				"key":       "blobs/u-v1",
				"part_size": 1024,
				"parts": []map[string]any{
					{"number": 1, "size": len("v1-multipart-body"), "url": ts.URL + "/s3/part1"},
				},
			})
		case r.Method == http.MethodPut && r.URL.Path == "/s3/part1":
			w.Header().Set("ETag", `"etag-v1-1"`)
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPost && r.URL.Path == "/v1/uploads/u-v1/complete":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status":      "ok",
				"revision":    4,
				"resource_id": "v1-res-9",
			})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/fs/v1-multi.bin" && q.Has("setmeta"):
			if r.Header.Get("X-Dat9-Expected-Revision") == "0" {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_ = json.NewEncoder(w).Encode(map[string]string{"error": "invalid X-Dat9-Expected-Revision header"})
				return
			}
			setmetaCalls.Add(1)
			gotRevHeader.Store(r.Header.Get("X-Dat9-Expected-Revision"))
			gotResHeader.Store(r.Header.Get("X-Dat9-Expected-Resource"))
			w.WriteHeader(http.StatusOK)
		default:
			http.Error(w, "unexpected "+r.Method+" "+r.URL.Path, http.StatusNotFound)
		}
	}))
	t.Cleanup(ts.Close)

	cli := client.New(ts.URL, "placeholder-key")
	cli.SetSmallFileThresholdForTests(4) // Force multipart upload
	be, err := NewClientBackend(cli)
	if err != nil {
		t.Fatalf("NewClientBackend: %v", err)
	}
	empty := ""
	if err := be.Write(context.Background(), "/v1-multi.bin", []byte("v1-multipart-body"), nil, &empty); err != nil {
		t.Fatalf("V1 multipart Write clearing description: %v", err)
	}
	if setmetaCalls.Load() != 1 {
		t.Fatalf("setmetaCalls = %d, want 1", setmetaCalls.Load())
	}
	if gotRevHeader.Load() != "4" || gotResHeader.Load() != "v1-res-9" {
		t.Fatalf("setmeta headers rev=%v res=%v, want rev=4 res=v1-res-9", gotRevHeader.Load(), gotResHeader.Load())
	}
}

func TestCaseInsensitiveEndpointTokenRedactionAndTruncateFallbackStatCohesive(t *testing.T) {
	// 1. Mixed-case configured backend host lowered in proxy/TLS error text must still be redacted.
	cli := client.New("https://MixedCase.Internal.Corp:8443", "placeholder-key")
	be, err := NewClientBackend(cli)
	if err != nil {
		t.Fatalf("NewClientBackend: %v", err)
	}
	srv, err := NewWithConfig(Config{Backend: be})
	if err != nil {
		t.Fatalf("NewWithConfig: %v", err)
	}
	got := srv.formatBackendError("stat /doc.md", errors.New("upstream mixedcase.internal.corp:8443 via MIXEDCASE.INTERNAL.CORP failed")).Content[0].Text
	if strings.Contains(strings.ToLower(got), "mixedcase.internal.corp") || strings.Contains(got, "8443") {
		t.Fatalf("mixed-case endpoint token leaked in %q", got)
	}

	// 2. Late notifications/cancelled must NOT overwrite unrelated tool errors or partial-write errors,
	//    while genuine context.Canceled backend errors still become -32800.
	partialErr := srv.formatBackendError("write /doc.md", fmt.Errorf("%w: setmeta: %w", errPartialWrite, context.Canceled))
	if partialErr.canceled {
		t.Fatal("partial-write error must never set CallToolResult.canceled")
	}
	notFoundErr := srv.formatBackendError("read /doc.md", errors.New("not found"))
	if notFoundErr.canceled {
		t.Fatal("non-canceled backend error must not set CallToolResult.canceled")
	}
	realCancel := srv.formatBackendError("grep /", context.Canceled)
	if !realCancel.canceled {
		t.Fatal("genuine context.Canceled error must set CallToolResult.canceled")
	}

	// 3. TruncateExtentConditional: when /complete returns resource_id "res-A" without revision (0)
	//    and fallback StatCtx observes replacement "res-B" at revision 9, returned StatResult keeps
	//    "res-B" cohesive while completedResourceSink still receives "res-A".
	var headStep atomic.Int64
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodHead && r.URL.Path == "/v1/fs/splice.bin":
			if headStep.Add(1) == 1 {
				w.Header().Set("Content-Length", "64")
				w.Header().Set("X-Dat9-Revision", "2")
				w.Header().Set("X-Dat9-Resource-Id", "res-A")
				w.Header().Set("X-Dat9-Content-Layout", "extent")
				w.WriteHeader(http.StatusOK)
				return
			}
			// Replacement file B appeared before post-commit fallback StatCtx.
			w.Header().Set("Content-Length", "128")
			w.Header().Set("X-Dat9-Revision", "9")
			w.Header().Set("X-Dat9-Resource-Id", "res-B")
			w.Header().Set("X-Dat9-Content-Layout", "extent")
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPatch && r.URL.Path == "/v1/fs/splice.bin":
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(client.ExtentWritePlan{UploadID: "up-splice", NewSize: 0})
		case r.Method == http.MethodPost && r.URL.Path == "/v2/uploads/up-splice/complete":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "completed", "resource_id": "res-A"})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(ts.Close)

	extCli := client.New(ts.URL, "placeholder-key")
	var sinkRev int64
	var sinkRes string
	ctx := client.WithCompletedRevisionSink(client.WithCompletedResourceSink(context.Background(), &sinkRes), &sinkRev)
	updated, err := extCli.TruncateExtentConditional(ctx, "/splice.bin", nil, 0)
	if err != nil {
		t.Fatalf("TruncateExtentConditional: %v", err)
	}
	if sinkRev != 0 || sinkRes != "res-A" {
		t.Fatalf("sinks = (rev=%d, res=%q), want (0, \"res-A\")", sinkRev, sinkRes)
	}
	if updated.Revision != 9 || updated.ResourceID != "res-B" || updated.Size != 128 {
		t.Fatalf("fallback StatResult spliced across files: %+v, want cohesive replacement {Rev:9 Res:res-B Size:128}", updated)
	}
}

func TestClearDescriptionAbortsWithoutSetMetaWhenPreconditionsMissing(t *testing.T) {
	var (
		putCount     atomic.Int64
		setmetaCalls atomic.Int64
	)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/status" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"inline_threshold": 65536})
			return
		}
		q := r.URL.Query()
		switch {
		case r.Method == http.MethodPut:
			n := putCount.Add(1)
			w.Header().Set("Content-Type", "application/json")
			if n == 1 {
				// Missing resource_id.
				_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok", "revision": 7})
				return
			}
			// Missing revision.
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok", "resource_id": "inode-8"})
		case r.Method == http.MethodPost && q.Has("setmeta"):
			if r.Header.Get("X-Dat9-Expected-Revision") == "0" {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_ = json.NewEncoder(w).Encode(map[string]string{"error": "invalid X-Dat9-Expected-Revision header"})
				return
			}
			setmetaCalls.Add(1)
			w.WriteHeader(http.StatusOK)
		default:
			http.Error(w, "unexpected", http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(ts.Close)

	cli := client.New(ts.URL, "placeholder-key")
	cli.Warm(context.Background())
	be, err := NewClientBackend(cli)
	if err != nil {
		t.Fatalf("NewClientBackend: %v", err)
	}

	empty := ""
	for i := 1; i <= 2; i++ {
		err := be.Write(context.Background(), "/legacy.md", []byte("payload"), nil, &empty)
		if err == nil || !strings.Contains(err.Error(), "content written") || !strings.Contains(err.Error(), "missing revision or resource_id") {
			t.Fatalf("attempt %d err = %v, want explicit content-written precondition abort", i, err)
		}
	}
	if got := putCount.Load(); got != 2 {
		t.Fatalf("putCount = %d, want 2", got)
	}
	if got := setmetaCalls.Load(); got != 0 {
		t.Fatalf("unconditional setmeta was sent %d times despite missing write preconditions", got)
	}
}
