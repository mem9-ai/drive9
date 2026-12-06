package mcp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
)

func TestMutationBudgetDerivedFromToolRegistry(t *testing.T) {
	for i := range toolRegistry {
		spec := &toolRegistry[i]
		if !spec.readOnly && spec.receiptBound == nil {
			t.Fatalf("mutating tool %q in toolRegistry is missing receiptBound; batch budget protection would silently treat it as read-only", spec.name)
		}
		if spec.readOnly && spec.receiptBound != nil {
			t.Fatalf("read-only tool %q unexpectedly defines receiptBound", spec.name)
		}
	}
}

func TestClearDescriptionRejectedBeforeWriteAgainstLegacyServer(t *testing.T) {
	var (
		putCount         atomic.Int64
		setmetaMutations atomic.Int64
		probeCalls       atomic.Int64
	)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/status" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"inline_threshold": 65536})
			return
		}
		q := r.URL.Query()
		switch {
		case r.Method == http.MethodPost && q.Has("setmeta"):
			// Exact pre-PR origin/main handleSetMeta order: checks empty body BEFORE
			// reading X-Dat9-Expected-Revision, returning "nothing to update...".
			var body struct {
				Tags        map[string]string `json:"tags"`
				Description *string           `json:"description"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			if body.Tags == nil && body.Description == nil {
				probeCalls.Add(1)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_ = json.NewEncoder(w).Encode(map[string]string{
					"error": "nothing to update: provide tags and/or description",
				})
				return
			}
			setmetaMutations.Add(1)
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPut:
			putCount.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok", "revision": 1})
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
	err = be.Write(context.Background(), "/legacy-clear.md", []byte("must-not-land"), nil, &empty)
	if !errors.Is(err, client.ErrConditionalSetMetaUnsupported) {
		t.Fatalf("Write(description=\"\") err = %v, want ErrConditionalSetMetaUnsupported", err)
	}
	if putCount.Load() != 0 || setmetaMutations.Load() != 0 || probeCalls.Load() != 1 {
		t.Fatalf("legacy preflight leaked mutation: putCount=%d setmetaMutations=%d probeCalls=%d", putCount.Load(), setmetaMutations.Load(), probeCalls.Load())
	}

	// Ordinary writes (omitted description or non-empty description) remain unaffected.
	nonEmpty := "kept note"
	if err := be.Write(context.Background(), "/ok1.md", []byte("a"), nil, nil); err != nil {
		t.Fatalf("Write(nil description): %v", err)
	}
	if err := be.Write(context.Background(), "/ok2.md", []byte("b"), nil, &nonEmpty); err != nil {
		t.Fatalf("Write(non-empty description): %v", err)
	}
	if putCount.Load() != 2 {
		t.Fatalf("putCount = %d, want 2", putCount.Load())
	}
}

func TestExtentLayoutWriteClearDescriptionAllBranchesAndMissingReceipts(t *testing.T) {
	var (
		mu                    sync.Mutex
		gotRevByPath          = map[string]string{}
		gotResByPath          = map[string]string{}
		setmetaByPath         = map[string]int{}
		extSmallPutBytes      atomic.Value
		extSmallCompleteParts atomic.Int64
		truncHeadCount        atomic.Int64
		missHeadCount         atomic.Int64
		goneHeadCount         atomic.Int64
	)

	var ts *httptest.Server
	ts = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if r.URL.Path == "/v1/status" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"inline_threshold": 65536})
			return
		}
		if r.Method == http.MethodPost && q.Has("setmeta") {
			if r.Header.Get("X-Dat9-Expected-Revision") == "0" {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_ = json.NewEncoder(w).Encode(map[string]string{"error": "invalid X-Dat9-Expected-Revision header"})
				return
			}
			mu.Lock()
			setmetaByPath[r.URL.Path]++
			gotRevByPath[r.URL.Path] = r.Header.Get("X-Dat9-Expected-Revision")
			gotResByPath[r.URL.Path] = r.Header.Get("X-Dat9-Expected-Resource")
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok", "revision": 99})
			return
		}

		switch {
		// All existing extent targets reject classic direct PUT with sticky layout mismatch.
		case r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/v1/fs/ext-"):
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusConflict)
			_ = json.NewEncoder(w).Encode(map[string]string{
				"code":  "extent_layout_mismatch",
				"error": "content layout mismatch: the file's layout is sticky for the life of the inode",
			})

		// 1. Small non-zero extent overwrite (/ext-small.bin).
		case r.Method == http.MethodHead && r.URL.Path == "/v1/fs/ext-small.bin":
			w.Header().Set("Content-Length", "16")
			w.Header().Set("X-Dat9-Revision", "4")
			w.Header().Set("X-Dat9-Resource-Id", "ext-small-res")
			w.Header().Set("X-Dat9-Content-Layout", "extent")
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPost && r.URL.Path == "/v2/uploads/initiate":
			var body struct {
				Path      string `json:"path"`
				TotalSize int64  `json:"total_size"`
				Layout    string `json:"layout"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			if body.TotalSize <= 0 {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_ = json.NewEncoder(w).Encode(map[string]string{
					"code":  "zero_size_upload_unsupported",
					"error": "total_size must be positive",
				})
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"upload_id":   "up-ext-small",
				"part_size":   4194304,
				"total_parts": 1,
			})
		case r.Method == http.MethodPost && r.URL.Path == "/v2/uploads/up-ext-small/presign-batch":
			var req struct {
				Parts []struct {
					PartNumber int `json:"part_number"`
				} `json:"parts"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			out := make([]map[string]any, len(req.Parts))
			for i, p := range req.Parts {
				out[i] = map[string]any{
					"number": p.PartNumber,
					"url":    ts.URL + "/s3/ext-block-1",
				}
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"parts": out})
		case r.Method == http.MethodPut && r.URL.Path == "/s3/ext-block-1":
			raw, _ := io.ReadAll(r.Body)
			extSmallPutBytes.Store(string(raw))
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPost && r.URL.Path == "/v2/uploads/up-ext-small/complete":
			var comp struct {
				Parts []map[string]any `json:"parts"`
			}
			_ = json.NewDecoder(r.Body).Decode(&comp)
			extSmallCompleteParts.Store(int64(len(comp.Parts)))
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status":      "completed",
				"revision":    5,
				"resource_id": "ext-small-res",
			})

		// 2. Non-empty -> 0-byte extent truncate (/ext-trunc.bin).
		case r.Method == http.MethodHead && r.URL.Path == "/v1/fs/ext-trunc.bin":
			truncHeadCount.Add(1)
			w.Header().Set("Content-Length", "32")
			w.Header().Set("X-Dat9-Revision", "5")
			w.Header().Set("X-Dat9-Resource-Id", "ext-trunc-res")
			w.Header().Set("X-Dat9-Content-Layout", "extent")
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPatch && r.URL.Path == "/v1/fs/ext-trunc.bin":
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(client.ExtentWritePlan{UploadID: "up-ext-trunc", NewSize: 0})
		case r.Method == http.MethodPost && r.URL.Path == "/v2/uploads/up-ext-trunc/complete":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status":      "completed",
				"revision":    6,
				"resource_id": "ext-trunc-res",
			})

		// 3. Already-0-byte extent file overwritten with 0 bytes (/ext-zero-noop.bin).
		case r.Method == http.MethodHead && r.URL.Path == "/v1/fs/ext-zero-noop.bin":
			w.Header().Set("Content-Length", "0")
			w.Header().Set("X-Dat9-Revision", "7")
			w.Header().Set("X-Dat9-Resource-Id", "ext-zero-res")
			w.Header().Set("X-Dat9-Content-Layout", "extent")
			w.WriteHeader(http.StatusOK)

		// 4. 0-byte extent create receipt carries identity (/ext-create-zero.bin).
		case r.Method == http.MethodHead && r.URL.Path == "/v1/fs/ext-create-zero.bin":
			// First HEAD in WriteStreamWithSummary sees sticky extent; second HEAD inside
			// fallbackZeroSizeExtentWrite sees 404 (concurrently removed) -> triggers ?create=1&layout=extent.
			if goneHeadCount.Add(1) == 1 {
				w.Header().Set("Content-Length", "0")
				w.Header().Set("X-Dat9-Revision", "1")
				w.Header().Set("X-Dat9-Resource-Id", "old-res")
				w.Header().Set("X-Dat9-Content-Layout", "extent")
				w.WriteHeader(http.StatusOK)
				return
			}
			http.NotFound(w, r)
		case r.Method == http.MethodPost && r.URL.Path == "/v1/fs/ext-create-zero.bin" && q.Get("create") == "1" && q.Get("layout") == "extent":
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"revision":       1,
				"resource_id":    "ext-created-res-1",
				"content_layout": "extent",
			})

		// 5. Non-empty -> 0-byte PATCH where /complete omits revision/resource_id while follow-up
		// StatCtx returns a foreign writer's (Revision: 88, ResourceID: "foreign-writer-res").
		// Must FAIL CLOSED and NEVER impersonate the missing commit receipt with follow-up StatCtx!
		case r.Method == http.MethodHead && r.URL.Path == "/v1/fs/ext-missing-receipt.bin":
			n := missHeadCount.Add(1)
			if n <= 2 {
				w.Header().Set("Content-Length", "16")
				w.Header().Set("X-Dat9-Revision", "3")
				w.Header().Set("X-Dat9-Resource-Id", "orig-res")
				w.Header().Set("X-Dat9-Content-Layout", "extent")
				w.WriteHeader(http.StatusOK)
				return
			}
			// Post-commit follow-up StatCtx in TruncateExtentConditional observes a foreign writer!
			w.Header().Set("Content-Length", "0")
			w.Header().Set("X-Dat9-Revision", "88")
			w.Header().Set("X-Dat9-Resource-Id", "foreign-writer-res")
			w.Header().Set("X-Dat9-Content-Layout", "extent")
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPatch && r.URL.Path == "/v1/fs/ext-missing-receipt.bin":
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(client.ExtentWritePlan{UploadID: "up-miss", NewSize: 0})
		case r.Method == http.MethodPost && r.URL.Path == "/v2/uploads/up-miss/complete":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "completed"})

		// 6. Already-0-byte extent file whose HEAD omits X-Dat9-Resource-Id: must fail closed.
		case r.Method == http.MethodHead && r.URL.Path == "/v1/fs/ext-zero-nores.bin":
			w.Header().Set("Content-Length", "0")
			w.Header().Set("X-Dat9-Revision", "9")
			w.Header().Set("X-Dat9-Content-Layout", "extent")
			w.WriteHeader(http.StatusOK)

		default:
			http.Error(w, "unexpected "+r.Method+" "+r.URL.Path+"?"+r.URL.RawQuery, http.StatusNotFound)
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
	if err := be.Write(context.Background(), "/ext-small.bin", []byte("small-extent"), nil, &empty); err != nil {
		t.Fatalf("small extent Write(description=\"\"): %v", err)
	}
	if extSmallPutBytes.Load() != "small-extent" || extSmallCompleteParts.Load() != 1 {
		t.Fatalf("small extent block upload did not execute: putBytes=%v completeParts=%d", extSmallPutBytes.Load(), extSmallCompleteParts.Load())
	}
	if err := be.Write(context.Background(), "/ext-trunc.bin", nil, nil, &empty); err != nil {
		t.Fatalf("non-empty->0B extent Write(description=\"\"): %v", err)
	}
	if err := be.Write(context.Background(), "/ext-zero-noop.bin", nil, nil, &empty); err != nil {
		t.Fatalf("already-0B extent Write(description=\"\"): %v", err)
	}
	if err := be.Write(context.Background(), "/ext-create-zero.bin", nil, nil, &empty); err != nil {
		t.Fatalf("0B extent create Write(description=\"\"): %v", err)
	}

	// Verify exact CAS precondition headers on all 4 valid extent branches.
	wantPreconds := map[string][2]string{
		"/v1/fs/ext-small.bin":       {"5", "ext-small-res"},
		"/v1/fs/ext-trunc.bin":       {"6", "ext-trunc-res"},
		"/v1/fs/ext-zero-noop.bin":   {"7", "ext-zero-res"},
		"/v1/fs/ext-create-zero.bin": {"1", "ext-created-res-1"},
	}
	mu.Lock()
	for p, want := range wantPreconds {
		if setmetaByPath[p] != 1 || gotRevByPath[p] != want[0] || gotResByPath[p] != want[1] {
			mu.Unlock()
			t.Fatalf("%s: calls=%d rev=%q res=%q, want calls=1 rev=%q res=%q",
				p, setmetaByPath[p], gotRevByPath[p], gotResByPath[p], want[0], want[1])
		}
	}
	mu.Unlock()

	// Verify missing commit receipt NEVER impersonates via follow-up StatCtx.
	if err := be.Write(context.Background(), "/ext-missing-receipt.bin", nil, nil, &empty); err == nil || !strings.Contains(err.Error(), "missing revision or resource_id") {
		t.Fatalf("missing commit receipt err = %v, want explicit precondition abort", err)
	}
	if err := be.Write(context.Background(), "/ext-zero-nores.bin", nil, nil, &empty); err == nil || !strings.Contains(err.Error(), "missing revision or resource_id") {
		t.Fatalf("missing HEAD resource_id err = %v, want explicit precondition abort", err)
	}
	mu.Lock()
	badCalls := setmetaByPath["/v1/fs/ext-missing-receipt.bin"] + setmetaByPath["/v1/fs/ext-zero-nores.bin"]
	mu.Unlock()
	if badCalls != 0 {
		t.Fatalf("missing-receipt branches sent %d setmeta mutations, want 0", badCalls)
	}
}

func TestReaderPrefetchBoundedAndPreEncodedHeadDoesNotUndercount(t *testing.T) {
	// 1. Prove reader prefetch is actively gated WHILE blocked (not merely sampled after drain):
	//    (a) during multi-MiB shedding, peakPrefetchedBytes never exceeds 2 frames;
	//    (b) once overflowBytes >= maxOverflowBytes pauses recvCh = nil, the reader blocks
	//        BEFORE readBoundedLine so 10 x 2.5 MiB frames cannot rush into 16-slot lineCh.
	fb := newFakeBackend()
	srv, err := NewWithConfig(Config{Backend: fb})
	if err != nil {
		t.Fatalf("NewWithConfig: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	t.Cleanup(func() {
		cancel()
		_ = inW.Close()
		_ = inR.Close()
		_ = outW.Close()
		_ = outR.Close()
	})
	done := make(chan error, 1)
	go func() {
		defer func() { _ = outW.Close() }()
		done <- srv.Serve(ctx, inR, outW)
	}()

	// Block activeDone on outW with id=1, fill 2 x 2.2 MiB exec frames (>= maxQueuedBytes),
	// then push enough shed requests with 3.5 KiB IDs to reach overflowBytes >= maxOverflowBytes (4 MiB).
	_, _ = io.WriteString(inW, `{"jsonrpc":"2.0","id":1,"method":"ping"}`+"\n")
	pad22M := strings.Repeat("p", 2200*1024)
	for i := 2; i <= 4; i++ {
		frame := fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"ping","params":{"pad":%q}}`+"\n", i, pad22M)
		if _, err := io.WriteString(inW, frame); err != nil {
			t.Fatalf("write 2.2 MiB frame %d: %v", i, err)
		}
	}
	initDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(initDeadline) {
		if srv.queuedFrames.Load() == 2 && srv.overflowBytes.Load() > 0 {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	initialOverflow := srv.overflowBytes.Load()

	// Compute exact deterministic count of shed frames needed to cross maxOverflowBytes (4 MiB),
	// avoiding any dynamic overflowBytes loop condition that could re-trigger as outR drains!
	heavyID := `"` + strings.Repeat("<", 3500) + `"`
	shedLine := fmt.Sprintf(`{"jsonrpc":"2.0","id":%s,"method":"ping"}`+"\n", heavyID)
	perShedBytes := len(buildQueueOverflowPayload([]byte(shedLine), maxOverflowBytes))
	if perShedBytes <= 0 {
		t.Fatalf("unexpected perShedBytes = %d", perShedBytes)
	}
	exactShedCount := ((maxOverflowBytes - int(initialOverflow)) / perShedBytes) + 1
	wantOverflowBytes := initialOverflow + int64(exactShedCount*perShedBytes)

	pad25M := strings.Repeat("q", 2500*1024)
	postCapFrame := fmt.Sprintf(`{"jsonrpc":"2.0","id":900,"method":"ping","params":{"pad":%q}}`+"\n", pad25M)
	var postCapFramesWritten atomic.Int64
	writerDone := make(chan struct{})
	startPostCap := make(chan struct{})
	go func() {
		defer close(writerDone)
		for i := 0; i < exactShedCount; i++ {
			if _, err := io.WriteString(inW, shedLine); err != nil {
				return
			}
		}
		<-startPostCap
		for i := 0; i < 10; i++ {
			if _, err := io.WriteString(inW, postCapFrame); err != nil {
				return
			}
			postCapFramesWritten.Add(1)
		}
		_ = inW.Close()
	}()

	// Wait until ALL exactShedCount frames have been ingested by Serve (zero stray shedLine in pipe!).
	capDeadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(capDeadline) {
		if srv.overflowBytes.Load() == wantOverflowBytes {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if got := srv.overflowBytes.Load(); got != wantOverflowBytes || got < maxOverflowBytes {
		t.Fatalf("overflowBytes = %d, want exact %d (>= %d)", got, wantOverflowBytes, maxOverflowBytes)
	}

	// Because the reader goroutine may have called waitBeforeRead() right before the last shedLine
	// pushed overflowBytes >= maxOverflowBytes, wait deterministically until readerGated == true
	// (either immediately before postCapFrame[0] or right after at most 1 in-flight postCapFrame[0]).
	close(startPostCap)
	gateDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(gateDeadline) {
		if srv.readerGated.Load() {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	if !srv.readerGated.Load() {
		t.Fatal("reader did not park in prefetchGate.waitBeforeRead at maxOverflowBytes")
	}
	if got := postCapFramesWritten.Load(); got > 1 {
		t.Fatalf("reader failed to block at maxOverflowBytes: accepted %d x 2.5 MiB frames while stalled (want <= 1)", got)
	}
	if peak := srv.peakPrefetchedBytes.Load(); peak > 6*1024*1024 {
		t.Fatalf("peakPrefetchedBytes while stalled = %d (> 6 MiB), reader prefetch was not bounded", peak)
	}
	if qf := srv.queuedFrames.Load(); qf != 2 {
		t.Fatalf("queuedFrames while stalled = %d, want 2", qf)
	}

	// Now unblock outR and verify clean completion AND bounded lifetime peakPrefetchedBytes.
	_, _ = io.Copy(io.Discard, outR)
	select {
	case <-writerDone:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for writer after draining outR")
	}
	select {
	case serr := <-done:
		if serr != nil {
			t.Fatalf("Serve: %v", serr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Serve")
	}
	if peak := srv.peakPrefetchedBytes.Load(); peak > 6*1024*1024 {
		t.Fatalf("lifetime peakPrefetchedBytes = %d (> 6 MiB), reader buffered unbounded multi-MiB frames", peak)
	}

	// 2. Specifically test queue[0].preEncoded != nil with activeDone == nil:
	// Hold head grep #0 active while queuing [preEncoded (>28 MiB), exec 4.6 MiB (/ok.txt)],
	// then under GOMAXPROCS=1 send cancel(#0) + write(/must-shed.txt) together so #0 finishes
	// (activeDone = nil) and drainReady() evaluates canQueueExec() before startNext() pops queue[0].
	chunk1M := bytes.Repeat([]byte("x"), 1024*1024)
	bgHead := &blockingGrepBackend{fakeBackend: *newFakeBackend(), started: make(chan struct{})}
	srvHead, err := NewWithConfig(Config{Backend: bgHead})
	if err != nil {
		t.Fatalf("NewWithConfig srvHead: %v", err)
	}
	hCtx, hCancel := context.WithCancel(context.Background())
	hInR, hInW := io.Pipe()
	t.Cleanup(func() {
		hCancel()
		_ = hInW.Close()
		_ = hInR.Close()
	})
	var headOut bytes.Buffer
	hDone := make(chan error, 1)
	go func() {
		hDone <- srvHead.Serve(hCtx, hInR, &headOut)
	}()

	_, _ = io.WriteString(hInW, `{"jsonrpc":"2.0","id":0,"method":"tools/call","params":{"name":"drive9_grep","arguments":{"query":"hold"}}}`+"\n")
	awaitStarted(t, bgHead.started, "bgHead grep")

	// Queue[0] = preEncoded (>28 MiB), Queue[1] = 4.6 MiB write (/ok.txt).
	for m := 0; m < 28; m++ {
		_, _ = hInW.Write(chunk1M)
	}
	_, _ = hInW.Write([]byte("over-28mib\n"))
	ws := strings.Repeat(" ", 1600*1024)
	content := strings.Repeat("a", 3000*1024) // ~4.6 MiB >= maxQueuedBytes (4 MiB)
	_, _ = fmt.Fprintf(hInW, `{"jsonrpc":"2.0","id":10,"method":"tools/call",%s"params":{"name":"drive9_write","arguments":{"path":"/ok.txt","content":%q}}}`+"\n", ws, content)

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if srvHead.queuedFrames.Load() == 1 && srvHead.overflowBytes.Load() > 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if srvHead.queuedFrames.Load() != 1 || srvHead.overflowBytes.Load() == 0 {
		t.Fatalf("expected [preEncoded, exec] in queue: queuedFrames=%d overflowBytes=%d", srvHead.queuedFrames.Load(), srvHead.overflowBytes.Load())
	}

	func() {
		prevProcs := runtime.GOMAXPROCS(1)
		defer runtime.GOMAXPROCS(prevProcs)
		_, _ = io.WriteString(hInW, strings.Join([]string{
			`{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":0,"reason":"release head"}}`,
			`{"jsonrpc":"2.0","id":11,"method":"tools/call","params":{"name":"drive9_write","arguments":{"path":"/must-shed.txt","content":"bad"}}}`,
		}, "\n")+"\n")
		_ = hInW.Close()
		awaitServeDone(t, hDone, "srvHead Serve")
	}()

	bgHead.mu.Lock()
	_, okExec := bgHead.files["/ok.txt"]
	_, leaked := bgHead.files["/must-shed.txt"]
	bgHead.mu.Unlock()
	if !okExec {
		t.Fatal("expected /ok.txt (first exec frame behind preEncoded head) to execute")
	}
	if leaked {
		t.Fatal("canQueueExec discounted exec frame behind preEncoded queue[0] and executed /must-shed.txt")
	}
	respLines := strings.Split(strings.TrimSpace(headOut.String()), "\n")
	if len(respLines) != 4 {
		t.Fatalf("got %d responses, want 4: %q", len(respLines), headOut.String())
	}
	var r3 Response
	_ = json.Unmarshal([]byte(respLines[3]), &r3)
	if r3.Error == nil || r3.Error.Code != ErrCodeServerBusy {
		t.Fatalf("4th frame response = %+v, want ErrCodeServerBusy", r3)
	}
}

func TestDrainReadyBoundedUnderContinuousNotificationFloodAndContextCancel(t *testing.T) {
	fb := newFakeBackend()
	srv, err := NewWithConfig(Config{Backend: fb})
	if err != nil {
		t.Fatalf("NewWithConfig: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	stopFlood := make(chan struct{})
	var stopOnce sync.Once
	closeFlood := func() { stopOnce.Do(func() { close(stopFlood) }) }
	t.Cleanup(func() {
		closeFlood()
		cancel()
		_ = inW.Close()
		_ = inR.Close()
		_ = outW.Close()
		_ = outR.Close()
	})

	done := make(chan error, 1)
	go func() {
		defer func() { _ = outW.Close() }()
		done <- srv.Serve(ctx, inR, outW)
	}()

	// Write request id=1 followed immediately by a continuous non-EOF flood of valid notifications.
	go func() {
		if _, err := io.WriteString(inW, `{"jsonrpc":"2.0","id":1,"method":"ping"}`+"\n"); err != nil {
			return
		}
		notif := `{"jsonrpc":"2.0","method":"notifications/initialized"}` + "\n"
		for {
			select {
			case <-stopFlood:
				return
			default:
			}
			if _, err := io.WriteString(inW, notif); err != nil {
				return
			}
		}
	}()

	firstRespCh := make(chan string, 1)
	go func() {
		sc := bufio.NewScanner(outR)
		if sc.Scan() {
			firstRespCh <- sc.Text()
		}
		_, _ = io.Copy(io.Discard, outR)
	}()

	// 1. Response for id=1 must arrive promptly WITHOUT waiting for the notification stream to go idle or EOF.
	select {
	case line := <-firstRespCh:
		var r Response
		if err := json.Unmarshal([]byte(line), &r); err != nil || string(r.ID) != "1" || r.Error != nil {
			t.Fatalf("unexpected response under notification flood: %q (err=%v)", line, err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("request id=1 was starved by continuous notification flood in drainReady")
	}

	// 2. Context cancellation must terminate Serve promptly even while notifications continue arriving.
	cancel()
	select {
	case serr := <-done:
		if !errors.Is(serr, context.Canceled) {
			t.Fatalf("Serve err = %v, want context.Canceled", serr)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Serve did not honor context cancellation promptly under notification flood")
	}
	closeFlood()
}

func TestSingleBatchQueueOverflowBoundedByMaxOverflowBytes(t *testing.T) {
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

	_, _ = io.WriteString(inW, `{"jsonrpc":"2.0","id":0,"method":"tools/call","params":{"name":"drive9_grep","arguments":{"query":"hold"}}}`+"\n")
	awaitStarted(t, bg.started, "head grep")

	// Fill all 12 pending slots so subsequent frames take buildQueueOverflowPayload.
	for i := 1; i <= maxQueuedFrames; i++ {
		_, _ = fmt.Fprintf(inW, `{"jsonrpc":"2.0","id":%d,"method":"ping"}`+"\n", i)
	}

	// 1. Shed a single request with a 4,096-byte '<'-filled string ID: must preserve exact ID without 6x escaping.
	singleLongID := "SINGLE-" + strings.Repeat("<", maxRequestIDBytes-2-len("SINGLE-"))
	singleLongFrame := fmt.Sprintf(`{"jsonrpc":"2.0","id":%q,"method":"tools/call","params":{"name":"drive9_write","arguments":{"path":"/single-overflow-never.txt","content":"x"}}}`+"\n", singleLongID)
	if _, err := io.WriteString(inW, singleLongFrame); err != nil {
		t.Fatalf("write single long-ID overflow frame: %v", err)
	}

	// 2. Shed a 1,024-item batch where every item has a distinct 4,096-byte raw JSON '<' string ID:
	//    must preserve all 1,024 request IDs in a JSON-RPC batch response array while keeping
	//    encoded size at ~4.07 MiB (never ~25.2 MiB HTML-escaped, and never nulling IDs).
	wantBatchIDs := make([]string, maxBatchItems)
	var batchBuf bytes.Buffer
	batchBuf.WriteByte('[')
	for i := 0; i < maxBatchItems; i++ {
		if i > 0 {
			batchBuf.WriteByte(',')
		}
		prefix := fmt.Sprintf("%04d", i)
		idContent := prefix + strings.Repeat("<", maxRequestIDBytes-2-len(prefix))
		wantBatchIDs[i] = idContent
		idRaw := `"` + idContent + `"`
		if len(idRaw) != maxRequestIDBytes {
			t.Fatalf("item %d idRaw len = %d, want %d", i, len(idRaw), maxRequestIDBytes)
		}
		fmt.Fprintf(&batchBuf, `{"jsonrpc":"2.0","id":%s,"method":"tools/call","params":{"name":"drive9_write","arguments":{"path":"/batch-overflow-never.txt","content":"x"}}}`, idRaw)
	}
	batchBuf.WriteString("]\n")

	// Because single + 1,024-item batch (~4.08 MiB) crosses maxOverflowBytes (4 MiB), write the
	// trailing release cancel from a goroutine after verifying bounded overflowBytes!
	postWriteDone := make(chan struct{})
	go func() {
		defer close(postWriteDone)
		_, _ = inW.Write(batchBuf.Bytes())
	}()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if srv.overflowBytes.Load() >= 4*1024*1024 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	ob := srv.overflowBytes.Load()
	if ob <= 0 || ob > 4500*1024 {
		t.Fatalf("overflowBytes = %d, want bounded ~4.08 MiB (<= 4.5 MiB, never ~25.2 MiB)", ob)
	}
	select {
	case <-postWriteDone:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out writing batchBuf")
	}

	// Unblock active #0 via server cancelInflight (since overflowBytes >= maxOverflowBytes
	// intentionally paused stdin reading until #0 finishes and overflow drains below 4 MiB!),
	// then send post-recovery ping #9999 over stdin!
	srv.cancelInflight(json.RawMessage("0"))
	_, _ = io.WriteString(inW, `{"jsonrpc":"2.0","id":9999,"method":"ping"}`+"\n")
	_ = inW.Close()
	awaitServeDone(t, done, "Serve single-batch overflow")

	bg.mu.Lock()
	_, singleWrote := bg.files["/single-overflow-never.txt"]
	_, batchWrote := bg.files["/batch-overflow-never.txt"]
	bg.mu.Unlock()
	if singleWrote || batchWrote {
		t.Fatalf("shed requests executed mutations: single=%v batch=%v", singleWrote, batchWrote)
	}

	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != maxQueuedFrames+4 {
		t.Fatalf("got %d responses, want %d", len(lines), maxQueuedFrames+4)
	}

	// Verify single shed request preserved its exact 4 KiB ID without HTML escaping.
	singleLine := lines[maxQueuedFrames+1]
	if len(singleLine) > 4300 {
		t.Fatalf("single long-ID busy line len = %d, want unescaped <= 4300", len(singleLine))
	}
	var singleResp Response
	if err := json.Unmarshal([]byte(singleLine), &singleResp); err != nil {
		t.Fatalf("unmarshal single busy response: %v", err)
	}
	var gotSingleID string
	_ = json.Unmarshal(singleResp.ID, &gotSingleID)
	if gotSingleID != singleLongID || singleResp.Error == nil || singleResp.Error.Code != ErrCodeServerBusy {
		t.Fatalf("single busy response lost ID or code: gotIDLen=%d err=%+v", len(gotSingleID), singleResp.Error)
	}

	// Verify 1,024-item shed batch preserved array shape and EVERY item's exact 4 KiB ID!
	batchLine := lines[maxQueuedFrames+2]
	if len(batchLine) > 4400*1024 {
		t.Fatalf("batch busy line len = %d, want unescaped <= 4.4 MiB", len(batchLine))
	}
	var batchResps []Response
	if err := json.Unmarshal([]byte(batchLine), &batchResps); err != nil || len(batchResps) != maxBatchItems {
		t.Fatalf("unmarshal batch busy array (len=%d): %v", len(batchResps), err)
	}
	for i, br := range batchResps {
		var gotID string
		if err := json.Unmarshal(br.ID, &gotID); err != nil || gotID != wantBatchIDs[i] || br.Error == nil || br.Error.Code != ErrCodeServerBusy {
			t.Fatalf("batch busy item %d mismatch: gotIDMatch=%v err=%+v", i, gotID == wantBatchIDs[i], br.Error)
		}
	}

	// 3. Direct unit check on near-full overflow quota (remaining = 50 bytes < single/batch reply):
	//    must still preserve integer/string IDs and batch array shape (never nulling IDs).
	nearFullSingle := buildQueueOverflowPayload([]byte(`{"jsonrpc":"2.0","id":42,"method":"ping"}`), 50)
	var nfSingle Response
	if err := json.Unmarshal(nearFullSingle, &nfSingle); err != nil || string(nfSingle.ID) != "42" || nfSingle.Error == nil || nfSingle.Error.Code != ErrCodeServerBusy {
		t.Fatalf("near-full single overflow response lost ID=42: %s (err=%v)", string(nearFullSingle), err)
	}
	nearFullBatch := buildQueueOverflowPayload([]byte(`[{"jsonrpc":"2.0","id":43,"method":"ping"},{"jsonrpc":"2.0","id":"req-44","method":"ping"}]`), 50)
	var nfBatch []Response
	if err := json.Unmarshal(nearFullBatch, &nfBatch); err != nil || len(nfBatch) != 2 || string(nfBatch[0].ID) != "43" || string(nfBatch[1].ID) != `"req-44"` {
		t.Fatalf("near-full batch overflow response lost IDs or array shape: %s (err=%v)", string(nearFullBatch), err)
	}
}
