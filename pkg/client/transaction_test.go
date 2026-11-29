package client

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const testTxLayerID = "layer_01j8z6kh2w9x4p7r3t5v8y0b2d"

func writeTxJSON(t *testing.T, w http.ResponseWriter, status int, v any) {
	t.Helper()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		t.Errorf("encode test JSON: %v", err)
	}
}

func TestTransactionValidationZeroNetwork(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	cli := New(srv.URL, "test-key")
	ctx := context.Background()

	var nilClient *Client
	if err := nilClient.Transaction(ctx, func(context.Context, *Tx) error { return nil }); !errors.Is(err, ErrInvalidViewRequest) {
		t.Fatalf("nil client err = %v, want ErrInvalidViewRequest", err)
	}
	var nilCtx context.Context
	if err := cli.Transaction(nilCtx, func(context.Context, *Tx) error { return nil }); !errors.Is(err, ErrInvalidViewRequest) {
		t.Fatalf("nil context err = %v, want ErrInvalidViewRequest", err)
	}
	if err := cli.Transaction(ctx, nil); !errors.Is(err, ErrInvalidViewRequest) {
		t.Fatalf("nil callback err = %v, want ErrInvalidViewRequest", err)
	}

	viewCli, err := cli.WithView(ViewBinding{LayerID: testTxLayerID})
	if err != nil {
		t.Fatalf("WithView: %v", err)
	}
	if err := viewCli.Transaction(ctx, func(context.Context, *Tx) error { return nil }); !errors.Is(err, ErrNestedTransactionUnsupported) {
		t.Fatalf("nested transaction err = %v, want ErrNestedTransactionUnsupported", err)
	}

	for _, badTTL := range []int64{-1, -100, MaxTransactionTTLSeconds + 1} {
		err := cli.TransactionWithOptions(ctx, TransactionOptions{TTLSeconds: badTTL}, func(context.Context, *Tx) error {
			return nil
		})
		if !errors.Is(err, ErrInvalidViewRequest) {
			t.Fatalf("TTL %d err = %v, want ErrInvalidViewRequest", badTTL, err)
		}
	}

	badOriginCli := New("ftp://example.com", "test-key")
	if err := badOriginCli.Transaction(ctx, func(context.Context, *Tx) error { return nil }); !errors.Is(err, ErrInvalidViewRequest) {
		t.Fatalf("bad origin err = %v, want ErrInvalidViewRequest", err)
	}

	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if err := cli.Transaction(canceledCtx, func(context.Context, *Tx) error { return nil }); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled ctx err = %v, want context.Canceled", err)
	}

	if got := hits.Load(); got != 0 {
		t.Fatalf("network hits = %d, want 0", got)
	}

	var zeroTx Tx
	if zeroTx.LayerID() != "" {
		t.Fatalf("zeroTx.LayerID() = %q, want empty", zeroTx.LayerID())
	}
	if _, err := zeroTx.Stat(ctx, "/a"); !errors.Is(err, ErrTransactionClosed) {
		t.Fatalf("zeroTx.Stat err = %v, want ErrTransactionClosed", err)
	}

	var typedNilSE *StatusError
	joinedConflict := errors.Join(
		typedNilSE,
		&StatusError{StatusCode: http.StatusBadRequest, Code: "BAD_REQUEST"},
		&StatusError{StatusCode: http.StatusConflict, Code: "MERGE_CONFLICT"},
	)
	if !IsMergeConflict(joinedConflict) {
		t.Fatal("IsMergeConflict(errors.Join(typedNil, 400, 409 MERGE_CONFLICT)) = false, want true")
	}
	if IsMergeConflict(errors.Join(typedNilSE, &StatusError{StatusCode: http.StatusConflict, Code: "OTHER_CONFLICT"})) {
		t.Fatal("IsMergeConflict(409 OTHER_CONFLICT) = true, want false")
	}
}

func TestTransactionCreateLayerRedirectsAndErrors(t *testing.T) {
	var followed atomic.Int32
	redirSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/redir" {
			followed.Add(1)
			w.WriteHeader(http.StatusOK)
			return
		}
		w.Header().Set("Location", "/redir")
		w.WriteHeader(http.StatusTemporaryRedirect)
	}))
	defer redirSrv.Close()

	err := New(redirSrv.URL, "k").Transaction(context.Background(), func(context.Context, *Tx) error { return nil })
	if err == nil || !strings.Contains(err.Error(), "unexpected HTTP redirect 307") {
		t.Fatalf("redirect err = %v, want redirect 307 error", err)
	}
	if followed.Load() != 0 {
		t.Fatalf("redirect followed %d times, want 0", followed.Load())
	}

	disabledSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		writeTxJSON(t, w, http.StatusServiceUnavailable, map[string]string{
			"error": "layer create disabled",
			"code":  "LAYER_CREATE_DISABLED",
		})
	}))
	defer disabledSrv.Close()

	err = New(disabledSrv.URL, "k").Transaction(context.Background(), func(context.Context, *Tx) error { return nil })
	var se *StatusError
	if !errors.As(err, &se) || se.StatusCode != http.StatusServiceUnavailable || se.Code != "LAYER_CREATE_DISABLED" {
		t.Fatalf("create 503 err = %v, want StatusError 503 LAYER_CREATE_DISABLED", err)
	}
	if IsTransactionOutcomeUnknown(err) {
		t.Fatalf("create 503 must not be OutcomeUnknown: %v", err)
	}
}

func TestTransactionStageAndPublishHappyPath(t *testing.T) {
	var (
		mu          sync.Mutex
		mainFiles   = map[string][]byte{"/base.txt": []byte("from-main")}
		stagedFiles = map[string][]byte{}
		createReq   LayerCreateRequest
		mergeHits   int
		deleteHits  int
	)

	viewPrefix := "/v1/views/" + testTxLayerID
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()

		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/layers":
			if err := json.NewDecoder(r.Body).Decode(&createReq); err != nil {
				t.Errorf("decode create req: %v", err)
			}
			writeTxJSON(t, w, http.StatusOK, map[string]any{"layer_id": testTxLayerID, "state": "active"})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/layers/"+testTxLayerID+"/merge":
			mergeHits++
			for k, v := range stagedFiles {
				if v == nil {
					delete(mainFiles, k)
				} else {
					mainFiles[k] = v
				}
			}
			writeTxJSON(t, w, http.StatusOK, map[string]any{
				"layer_id":      testTxLayerID,
				"status":        "merged",
				"applied_paths": len(stagedFiles),
			})
		case r.Method == http.MethodDelete && r.URL.Path == "/v1/layers/"+testTxLayerID:
			deleteHits++
			writeTxJSON(t, w, http.StatusOK, map[string]any{"layer_id": testTxLayerID, "status": "deleted"})
		case strings.HasPrefix(r.URL.Path, viewPrefix+"/v1/fs"):
			sub := strings.TrimPrefix(r.URL.Path, viewPrefix)
			switch {
			case sub == "/v1/fs:batch-write" && r.Method == http.MethodPost:
				var req struct {
					Items []BatchWriteItem `json:"items"`
				}
				_ = json.NewDecoder(r.Body).Decode(&req)
				results := make([]BatchWriteResult, len(req.Items))
				for i, item := range req.Items {
					stagedFiles[item.Path] = append([]byte(nil), item.Data...)
					results[i] = BatchWriteResult{Path: item.Path, Status: http.StatusOK, Revision: 2}
				}
				writeTxJSON(t, w, http.StatusOK, map[string]any{"results": results})
			case sub == "/v1/fs:batch-stat" && r.Method == http.MethodPost:
				var req struct {
					Paths []string `json:"paths"`
				}
				_ = json.NewDecoder(r.Body).Decode(&req)
				results := make([]BatchStatResult, len(req.Paths))
				for i, p := range req.Paths {
					data, ok := stagedFiles[p]
					if !ok {
						data, ok = mainFiles[p]
					}
					if !ok || data == nil {
						results[i] = BatchStatResult{Path: p, Status: http.StatusNotFound, Error: "not found"}
					} else {
						results[i] = BatchStatResult{Path: p, Status: http.StatusOK, Size: int64(len(data)), Revision: 1}
					}
				}
				writeTxJSON(t, w, http.StatusOK, map[string]any{"results": results})
			case sub == "/v1/fs:batch-read-small" && r.Method == http.MethodPost:
				var req struct {
					Paths []string `json:"paths"`
				}
				_ = json.NewDecoder(r.Body).Decode(&req)
				type wireItem struct {
					Path   string `json:"path"`
					Status int    `json:"status"`
					Data   string `json:"data,omitempty"`
					Size   int64  `json:"size,omitempty"`
				}
				results := make([]wireItem, len(req.Paths))
				for i, p := range req.Paths {
					data, ok := stagedFiles[p]
					if !ok {
						data = mainFiles[p]
					}
					results[i] = wireItem{
						Path:   p,
						Status: http.StatusOK,
						Data:   base64.StdEncoding.EncodeToString(data),
						Size:   int64(len(data)),
					}
				}
				writeTxJSON(t, w, http.StatusOK, map[string]any{"results": results})
			default:
				fsPath := strings.TrimPrefix(sub, "/v1/fs")
				q := r.URL.Query()
				switch r.Method {
				case http.MethodPut:
					raw, _ := io.ReadAll(r.Body)
					stagedFiles[fsPath] = raw
					writeTxJSON(t, w, http.StatusOK, map[string]any{"revision": 1})
				case http.MethodPost:
					if q.Has("rename") {
						src := r.Header.Get("X-Dat9-Rename-Source")
						stagedFiles[fsPath] = stagedFiles[src]
						stagedFiles[src] = nil
					} else if q.Has("copy") {
						src := r.Header.Get("X-Dat9-Copy-Source")
						data, ok := stagedFiles[src]
						if !ok {
							data = mainFiles[src]
						}
						stagedFiles[fsPath] = append([]byte(nil), data...)
					} else if q.Has("create") {
						stagedFiles[fsPath] = []byte{}
						writeTxJSON(t, w, http.StatusOK, map[string]any{"revision": 1})
						return
					}
					writeTxJSON(t, w, http.StatusOK, map[string]any{"ok": true})
				case http.MethodDelete:
					stagedFiles[fsPath] = nil
					writeTxJSON(t, w, http.StatusOK, map[string]any{"ok": true})
				case http.MethodHead:
					data, ok := stagedFiles[fsPath]
					if !ok {
						data, ok = mainFiles[fsPath]
					}
					if !ok || data == nil {
						w.WriteHeader(http.StatusNotFound)
						return
					}
					w.Header().Set("Content-Length", fmt.Sprintf("%d", len(data)))
					w.Header().Set("X-Dat9-Revision", "1")
					w.WriteHeader(http.StatusOK)
				case http.MethodGet:
					if q.Has("stat") {
						writeTxJSON(t, w, http.StatusOK, map[string]any{"size": 5, "revision": 1, "tags": map[string]string{"env": "prod"}})
						return
					}
					if q.Has("list") {
						writeTxJSON(t, w, http.StatusOK, map[string]any{
							"entries": []map[string]any{{"name": "a.txt", "size": 5, "isDir": false}},
						})
						return
					}
					data, ok := stagedFiles[fsPath]
					if !ok {
						data, ok = mainFiles[fsPath]
					}
					if !ok || data == nil {
						writeTxJSON(t, w, http.StatusNotFound, map[string]string{"error": "not found"})
						return
					}
					if rng := r.Header.Get("Range"); rng != "" {
						if rng != "bytes=0-1" {
							w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
							return
						}
						w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-1/%d", len(data)))
						w.WriteHeader(http.StatusPartialContent)
						_, _ = w.Write(data[:2])
						return
					}
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write(data)
				}
			}
		case strings.HasPrefix(r.URL.Path, "/v1/fs/"):
			fsPath := strings.TrimPrefix(r.URL.Path, "/v1/fs")
			data, ok := mainFiles[fsPath]
			if !ok || data == nil {
				writeTxJSON(t, w, http.StatusNotFound, map[string]string{"error": "not found"})
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)
		default:
			t.Errorf("unexpected route: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer srv.Close()

	cli := New(srv.URL, "test-key")
	ctx := context.Background()

	var leakedTx *Tx
	var leakedTxCtx context.Context
	err := cli.Transaction(ctx, func(txCtx context.Context, tx *Tx) error {
		leakedTx = tx
		leakedTxCtx = txCtx
		if tx.LayerID() != testTxLayerID {
			t.Fatalf("tx.LayerID() = %q, want %q", tx.LayerID(), testTxLayerID)
		}
		if err := tx.Mkdir(txCtx, "/rel"); err != nil {
			return err
		}
		if err := tx.MkdirMode(txCtx, "/rel/bin", 0o750); err != nil {
			return err
		}
		if err := tx.Write(txCtx, "/rel/draft.txt", []byte("alpha")); err != nil {
			return err
		}
		if _, err := tx.WriteConditional(txCtx, "/rel/cas.txt", []byte("cas"), 0); err != nil {
			return err
		}
		if err := tx.WriteWithTags(txCtx, "/rel/tag.txt", []byte("tagged"), -1, map[string]string{"env": "prod"}); err != nil {
			return err
		}
		if _, err := tx.CreateFile(txCtx, "/rel/empty.txt"); err != nil {
			return err
		}
		if err := tx.Copy(txCtx, "/base.txt", "/rel/copied.txt"); err != nil {
			return err
		}
		if err := tx.Rename(txCtx, "/rel/draft.txt", "/rel/final.txt"); err != nil {
			return err
		}
		if err := tx.Symlink(txCtx, "final.txt", "/rel/link"); err != nil {
			return err
		}
		if err := tx.Hardlink(txCtx, "/rel/final.txt", "/rel/hard"); err != nil {
			return err
		}
		if err := tx.Chmod(txCtx, "/rel/final.txt", 0o644); err != nil {
			return err
		}
		if err := tx.DeleteFile(txCtx, "/rel/empty.txt"); err != nil {
			return err
		}
		if err := tx.DeleteDir(txCtx, "/rel/bin"); err != nil {
			return err
		}
		if err := tx.Delete(txCtx, "/rel/hard"); err != nil {
			return err
		}
		if err := tx.RemoveAll(txCtx, "/rel/link"); err != nil {
			return err
		}

		gotStaged, err := tx.Read(txCtx, "/rel/final.txt")
		if err != nil || string(gotStaged) != "alpha" {
			t.Fatalf("tx.Read = %q, %v", gotStaged, err)
		}
		gotSlice, err := tx.ReadAt(txCtx, "/rel/final.txt", 0, 2)
		if err != nil || string(gotSlice) != "al" {
			t.Fatalf("tx.ReadAt = %q, %v", gotSlice, err)
		}
		if _, mainErr := cli.ReadCtx(txCtx, "/rel/final.txt"); !IsNotFound(mainErr) {
			t.Fatalf("main observed uncommitted file: %v", mainErr)
		}

		if _, err := tx.Stat(txCtx, "/rel/final.txt"); err != nil {
			return err
		}
		if _, err := tx.StatMetadata(txCtx, "/rel/final.txt"); err != nil {
			return err
		}
		if _, err := tx.List(txCtx, "/rel"); err != nil {
			return err
		}
		if _, err := tx.BatchStat(txCtx, []string{"/rel/final.txt"}); err != nil {
			return err
		}
		if _, err := tx.BatchReadSmall(txCtx, []string{"/rel/final.txt"}, 1024); err != nil {
			return err
		}
		bw, err := tx.BatchWrite(txCtx, []BatchWriteItem{{Path: "/rel/batch.txt", ExpectedRevision: -1, Data: []byte("batch")}})
		if err != nil || len(bw) != 1 || !bw[0].OK() || bw[0].Path != "/rel/batch.txt" {
			t.Fatalf("tx.BatchWrite = %+v, %v", bw, err)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Transaction failed: %v", err)
	}

	mu.Lock()
	gotCreate := createReq
	gotMerges, gotDeletes := mergeHits, deleteHits
	mu.Unlock()

	if gotCreate.TTLSeconds != DefaultTransactionTTLSeconds {
		t.Fatalf("TTLSeconds = %d, want %d", gotCreate.TTLSeconds, DefaultTransactionTTLSeconds)
	}
	if gotMerges != 1 || gotDeletes != 0 {
		t.Fatalf("mergeHits=%d deleteHits=%d, want 1 and 0", gotMerges, gotDeletes)
	}

	published, err := cli.ReadCtx(ctx, "/rel/final.txt")
	if err != nil || string(published) != "alpha" {
		t.Fatalf("main Read after publish = %q, %v", published, err)
	}
	publishedBatch, err := cli.ReadCtx(ctx, "/rel/batch.txt")
	if err != nil || string(publishedBatch) != "batch" {
		t.Fatalf("main batch Read after publish = %q, %v", publishedBatch, err)
	}

	if err := leakedTx.Write(ctx, "/rel/late.txt", []byte("x")); !errors.Is(err, ErrTransactionClosed) {
		t.Fatalf("post-close tx.Write(outerCtx) err = %v, want ErrTransactionClosed", err)
	}
	if err := leakedTx.Write(leakedTxCtx, "/rel/late.txt", []byte("x")); !errors.Is(err, ErrTransactionClosed) {
		t.Fatalf("post-close tx.Write(txCtx) err = %v, want ErrTransactionClosed", err)
	}
}

func TestTransactionAbortPanicAndCleanupErrorJoin(t *testing.T) {
	sentinel := errors.New("second write failed")

	newAbortServer := func(t *testing.T, failDelete bool, mergeHits, deleteHits *atomic.Int32) *httptest.Server {
		t.Helper()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodPost && r.URL.Path == "/v1/layers":
				writeTxJSON(t, w, http.StatusOK, map[string]any{"layer_id": testTxLayerID, "state": "active"})
			case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/merge"):
				mergeHits.Add(1)
				writeTxJSON(t, w, http.StatusOK, map[string]any{"layer_id": testTxLayerID, "status": "merged", "applied_paths": 1})
			case r.Method == http.MethodDelete && r.URL.Path == "/v1/layers/"+testTxLayerID:
				deleteHits.Add(1)
				if failDelete {
					writeTxJSON(t, w, http.StatusServiceUnavailable, map[string]string{"error": "reaper busy", "code": "BUSY"})
					return
				}
				writeTxJSON(t, w, http.StatusOK, map[string]any{"layer_id": testTxLayerID, "status": "deleted"})
			case strings.HasPrefix(r.URL.Path, "/v1/views/"+testTxLayerID+"/v1/fs/"):
				writeTxJSON(t, w, http.StatusOK, map[string]any{"revision": 1})
			default:
				w.WriteHeader(http.StatusInternalServerError)
			}
		}))
		t.Cleanup(srv.Close)
		return srv
	}

	t.Run("callback error returns unwrapped cause and deletes layer", func(t *testing.T) {
		var mergeHits, deleteHits atomic.Int32
		srv := newAbortServer(t, false, &mergeHits, &deleteHits)
		err := New(srv.URL, "k").Transaction(context.Background(), func(ctx context.Context, tx *Tx) error {
			if err := tx.Write(ctx, "/a.txt", []byte("ok")); err != nil {
				return err
			}
			return sentinel
		})
		if !errors.Is(err, sentinel) {
			t.Fatalf("callback err = %v, want %v", err, sentinel)
		}
		if mergeHits.Load() != 0 || deleteHits.Load() != 1 {
			t.Fatalf("merge=%d delete=%d, want 0 and 1", mergeHits.Load(), deleteHits.Load())
		}
	})

	t.Run("cleanup failure joins both errors", func(t *testing.T) {
		var mergeHits, deleteHits atomic.Int32
		srv := newAbortServer(t, true, &mergeHits, &deleteHits)
		err := New(srv.URL, "k").Transaction(context.Background(), func(_ context.Context, _ *Tx) error {
			return sentinel
		})
		if !errors.Is(err, sentinel) {
			t.Fatalf("joined err lost sentinel: %v", err)
		}
		var se *StatusError
		if !errors.As(err, &se) || se.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("joined err lost cleanup StatusError: %v", err)
		}
	})

	t.Run("callback panic deletes layer despite canceled caller context", func(t *testing.T) {
		var mergeHits, deleteHits atomic.Int32
		srv := newAbortServer(t, false, &mergeHits, &deleteHits)
		callerCtx, cancelCaller := context.WithCancel(context.Background())
		var recovered any
		func() {
			defer func() { recovered = recover() }()
			_ = New(srv.URL, "k").Transaction(callerCtx, func(_ context.Context, _ *Tx) error {
				cancelCaller()
				panic("boom-panic")
			})
		}()
		if recovered != "boom-panic" {
			t.Fatalf("recovered = %v, want boom-panic", recovered)
		}
		if mergeHits.Load() != 0 || deleteHits.Load() != 1 {
			t.Fatalf("after panic merge=%d delete=%d, want 0 and 1", mergeHits.Load(), deleteHits.Load())
		}
	})

	t.Run("callback panic with delete failure still unwinds original panic", func(t *testing.T) {
		var mergeHits, deleteHits atomic.Int32
		srv := newAbortServer(t, true, &mergeHits, &deleteHits)
		var recovered any
		func() {
			defer func() { recovered = recover() }()
			_ = New(srv.URL, "k").Transaction(context.Background(), func(_ context.Context, _ *Tx) error {
				panic("boom-panic-cleanup-fail")
			})
		}()
		if recovered != "boom-panic-cleanup-fail" {
			t.Fatalf("recovered = %v, want boom-panic-cleanup-fail", recovered)
		}
		if mergeHits.Load() != 0 || deleteHits.Load() != 1 {
			t.Fatalf("after panic+cleanup failure merge=%d delete=%d, want 0 and 1", mergeHits.Load(), deleteHits.Load())
		}
	})
}

func TestTransactionDetectsPendingIOAndCancelsInflight(t *testing.T) {
	writeStarted := make(chan struct{})
	writeCanceled := make(chan struct{})
	var mergeHits atomic.Int32
	var deleteHits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/layers":
			writeTxJSON(t, w, http.StatusOK, map[string]any{"layer_id": testTxLayerID, "state": "active"})
		case r.Method == http.MethodDelete && r.URL.Path == "/v1/layers/"+testTxLayerID:
			deleteHits.Add(1)
			writeTxJSON(t, w, http.StatusOK, map[string]any{"layer_id": testTxLayerID, "status": "reaping"})
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/merge"):
			mergeHits.Add(1)
			writeTxJSON(t, w, http.StatusOK, map[string]any{"layer_id": testTxLayerID, "status": "merged", "applied_paths": 1})
		case r.Method == http.MethodPut:
			_, _ = io.Copy(io.Discard, r.Body)
			close(writeStarted)
			<-r.Context().Done()
			close(writeCanceled)
		}
	}))
	defer func() {
		srv.CloseClientConnections()
		srv.Close()
	}()

	cli := New(srv.URL, "k")
	err := cli.Transaction(context.Background(), func(_ context.Context, tx *Tx) error {
		txCopy := *tx
		errCh := make(chan error, 1)
		go func() {
			errCh <- txCopy.Write(context.Background(), "/bg.txt", []byte("hanging"))
		}()
		select {
		case <-writeStarted:
			return nil
		case writeErr := <-errCh:
			return fmt.Errorf("background write returned before PUT started: %w", writeErr)
		case <-time.After(3 * time.Second):
			return errors.New("timed out waiting for background PUT to start")
		}
	})
	if !errors.Is(err, ErrTransactionPendingIO) {
		t.Fatalf("pending IO err = %v, want ErrTransactionPendingIO", err)
	}
	select {
	case <-writeCanceled:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for in-flight request cancellation")
	}
	if mergeHits.Load() != 0 || deleteHits.Load() != 1 {
		t.Fatalf("merge=%d delete=%d, want 0 and 1", mergeHits.Load(), deleteHits.Load())
	}
}

func TestTransactionMergeOutcomeClassification(t *testing.T) {
	t.Run("409 MERGE_CONFLICT cleans up and matches IsMergeConflict", func(t *testing.T) {
		var deleteHits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodPost && r.URL.Path == "/v1/layers":
				writeTxJSON(t, w, http.StatusOK, map[string]any{"layer_id": testTxLayerID, "state": "active"})
			case r.Method == http.MethodPost && r.URL.Path == "/v1/layers/"+testTxLayerID+"/merge":
				writeTxJSON(t, w, http.StatusConflict, map[string]string{
					"error": "dentry conflict on /a.txt",
					"code":  "MERGE_CONFLICT",
				})
			case r.Method == http.MethodDelete && r.URL.Path == "/v1/layers/"+testTxLayerID:
				deleteHits.Add(1)
				writeTxJSON(t, w, http.StatusNotFound, map[string]string{
					"error": "layer not found",
					"code":  "LAYER_NOT_FOUND",
				})
			}
		}))
		defer srv.Close()

		err := New(srv.URL, "k").Transaction(context.Background(), func(context.Context, *Tx) error { return nil })
		if !IsMergeConflict(err) {
			t.Fatalf("IsMergeConflict(%v) = false, want true", err)
		}
		if IsTransactionOutcomeUnknown(err) {
			t.Fatalf("409 MERGE_CONFLICT must not be OutcomeUnknown: %v", err)
		}
		if deleteHits.Load() != 1 {
			t.Fatalf("deleteHits = %d, want 1", deleteHits.Load())
		}
	})

	ambiguousCases := []struct {
		name      string
		transport func(*http.Request) (*http.Response, error)
		handler   func(http.ResponseWriter, *http.Request)
	}{
		{
			name: "network drop on merge",
			transport: func(r *http.Request) (*http.Response, error) {
				if strings.HasSuffix(r.URL.Path, "/merge") {
					return nil, io.ErrUnexpectedEOF
				}
				return nil, nil
			},
		},
		{
			name: "HTTP 502 on merge",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				writeTxJSON(t, w, http.StatusBadGateway, map[string]string{"error": "bad gateway"})
			},
		},
		{
			name: "HTTP 408 on merge",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				writeTxJSON(t, w, http.StatusRequestTimeout, map[string]string{"error": "timeout"})
			},
		},
		{
			name: "proxy 404 without LAYER_NOT_FOUND code",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte("<html>404 nginx</html>"))
			},
		},
		{
			name: "HTTP 302 redirect on merge",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Location", "/other")
				w.WriteHeader(http.StatusFound)
			},
		},
		{
			name: "HTTP 200 missing applied_paths",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				writeTxJSON(t, w, http.StatusOK, map[string]any{"layer_id": testTxLayerID, "status": "merged"})
			},
		},
		{
			name: "HTTP 200 malformed JSON",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"layer_id":`))
			},
		},
	}

	for _, tc := range ambiguousCases {
		t.Run(tc.name, func(t *testing.T) {
			var mergeHits atomic.Int32
			var deleteHits atomic.Int32
			var otherHits atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodPost && r.URL.Path == "/v1/layers":
					writeTxJSON(t, w, http.StatusOK, map[string]any{"layer_id": testTxLayerID, "state": "active"})
				case r.Method == http.MethodPost && r.URL.Path == "/v1/layers/"+testTxLayerID+"/merge":
					mergeHits.Add(1)
					tc.handler(w, r)
				case r.URL.Path == "/other":
					otherHits.Add(1)
					w.WriteHeader(http.StatusOK)
				case r.Method == http.MethodDelete:
					deleteHits.Add(1)
					w.WriteHeader(http.StatusOK)
				}
			}))
			defer srv.Close()

			cli := New(srv.URL, "k")
			if tc.transport != nil {
				baseRT := cli.httpClient.Transport
				cli.httpClient.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
					if resp, err := tc.transport(req); resp != nil || err != nil {
						if err != nil {
							mergeHits.Add(1)
						}
						return resp, err
					}
					return baseRT.RoundTrip(req)
				})
			}

			err := cli.Transaction(context.Background(), func(context.Context, *Tx) error { return nil })
			if !IsTransactionOutcomeUnknown(err) {
				t.Fatalf("%s: err = %v, want TransactionOutcomeUnknownError", tc.name, err)
			}
			var unknownErr *TransactionOutcomeUnknownError
			if !errors.As(err, &unknownErr) || unknownErr.LayerID != testTxLayerID || unknownErr.Unwrap() == nil {
				t.Fatalf("%s: unexpected unknownErr = %#v", tc.name, unknownErr)
			}
			if mergeHits.Load() != 1 {
				t.Fatalf("%s: mergeHits = %d, want 1 (no retry)", tc.name, mergeHits.Load())
			}
			if deleteHits.Load() != 0 {
				t.Fatalf("%s: deleteHits = %d, want 0 (never delete on ambiguous merge)", tc.name, deleteHits.Load())
			}
			if otherHits.Load() != 0 {
				t.Fatalf("%s: redirect target /other received %d requests, want 0", tc.name, otherHits.Load())
			}
		})
	}
}

func TestTransactionReviewRegressions(t *testing.T) {
	t.Run("validates BaseRootPath client-side before network", func(t *testing.T) {
		var hits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			hits.Add(1)
			w.WriteHeader(http.StatusInternalServerError)
		}))
		defer srv.Close()

		cli := New(srv.URL, "k")
		badRoots := []string{
			"/workspace/../etc",
			"/workspace/./sub",
			"/workspace\\sub",
			"C:\\workspace",
			"/workspace/\x01bad",
			"/" + strings.Repeat("a", MaxLayerBaseRootBytes-2) + "\uFEFF",
			"/" + strings.Repeat("a", MaxLayerBaseRootBytes),
		}
		for _, bad := range badRoots {
			err := cli.TransactionWithOptions(
				context.Background(),
				TransactionOptions{BaseRootPath: bad},
				func(context.Context, *Tx) error { return nil },
			)
			if !errors.Is(err, ErrInvalidViewRequest) {
				t.Fatalf("BaseRootPath %q: err = %v, want ErrInvalidViewRequest", bad, err)
			}
		}
		if hits.Load() != 0 {
			t.Fatalf("hits = %d, want 0", hits.Load())
		}

		for _, good := range []string{"/workspace/😀", "/workspace/𠮷", "/workspace/中文", "/C:/foo", "  /workspace  "} {
			if err := validateTransactionBaseRootPath(good); err != nil {
				t.Fatalf("validateTransactionBaseRootPath(%q) unexpected err: %v", good, err)
			}
		}
	})

	t.Run("canceling ctx during CreateLayer cleans up without invoking fn", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		var fnCalled atomic.Bool
		var deleteHits atomic.Int32

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodPost && r.URL.Path == "/v1/layers":
				cancel()
				writeTxJSON(t, w, http.StatusOK, map[string]any{"layer_id": testTxLayerID, "state": "active"})
			case r.Method == http.MethodDelete && r.URL.Path == "/v1/layers/"+testTxLayerID:
				deleteHits.Add(1)
				writeTxJSON(t, w, http.StatusOK, map[string]any{"layer_id": testTxLayerID, "status": "deleted"})
			}
		}))
		defer srv.Close()

		cli := New(srv.URL, "k")
		baseRT := cli.httpClient.Transport
		cli.httpClient.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
			if req.Method == http.MethodPost && req.URL.Path == "/v1/layers" {
				return baseRT.RoundTrip(req.Clone(context.Background()))
			}
			return baseRT.RoundTrip(req)
		})

		err := cli.Transaction(ctx, func(context.Context, *Tx) error {
			fnCalled.Store(true)
			return nil
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
		if fnCalled.Load() {
			t.Fatal("fn must not be invoked when ctx is canceled during CreateLayer")
		}
		if deleteHits.Load() != 1 {
			t.Fatalf("deleteHits = %d, want 1", deleteHits.Load())
		}
	})

	t.Run("413 MERGE_TOO_LARGE is a definite pre-commit abort and cleans up", func(t *testing.T) {
		var deleteHits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodPost && r.URL.Path == "/v1/layers":
				writeTxJSON(t, w, http.StatusOK, map[string]any{"layer_id": testTxLayerID, "state": "active"})
			case r.Method == http.MethodPost && r.URL.Path == "/v1/layers/"+testTxLayerID+"/merge":
				writeTxJSON(t, w, http.StatusRequestEntityTooLarge, map[string]string{
					"error": "merge write set exceeds 48 MiB",
					"code":  "MERGE_TOO_LARGE",
				})
			case r.Method == http.MethodDelete && r.URL.Path == "/v1/layers/"+testTxLayerID:
				deleteHits.Add(1)
				writeTxJSON(t, w, http.StatusOK, map[string]any{"layer_id": testTxLayerID, "status": "deleted"})
			}
		}))
		defer srv.Close()

		err := New(srv.URL, "k").Transaction(context.Background(), func(context.Context, *Tx) error { return nil })
		var se *StatusError
		if !errors.As(err, &se) || se.StatusCode != http.StatusRequestEntityTooLarge || se.Code != "MERGE_TOO_LARGE" {
			t.Fatalf("err = %v, want 413 MERGE_TOO_LARGE StatusError", err)
		}
		if IsTransactionOutcomeUnknown(err) {
			t.Fatalf("413 MERGE_TOO_LARGE must not be OutcomeUnknown: %v", err)
		}
		if deleteHits.Load() != 1 {
			t.Fatalf("deleteHits = %d, want 1", deleteHits.Load())
		}
	})

	t.Run("concurrent awaited Tx ops, concurrent shared-client Transactions, and independent outer Transaction", func(t *testing.T) {
		const layerA = "layer_01j8z6kh2w9x4p7r3t5v8y0b2d"
		const layerB = "layer_01j8z6kh2w9x4p7r3t5v8y0b2e"
		var layerSeq atomic.Int32
		var mu sync.Mutex
		merged := []string{}
		deleted := []string{}
		putLayerByPath := map[string]string{}

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodPost && r.URL.Path == "/v1/layers":
				id := layerA
				if layerSeq.Add(1)%2 == 0 {
					id = layerB
				}
				writeTxJSON(t, w, http.StatusOK, map[string]any{"layer_id": id, "state": "active"})
			case r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/v1/views/"):
				_, _ = io.Copy(io.Discard, r.Body)
				rest := strings.TrimPrefix(r.URL.Path, "/v1/views/")
				slash := strings.IndexByte(rest, '/')
				if slash <= 0 || !strings.HasPrefix(rest[slash:], "/v1/fs/") {
					t.Errorf("unexpected view PUT route: %s", r.URL.Path)
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
				layerID := rest[:slash]
				fsPath := strings.TrimPrefix(rest[slash:], "/v1/fs")
				mu.Lock()
				putLayerByPath[fsPath] = layerID
				mu.Unlock()
				writeTxJSON(t, w, http.StatusOK, map[string]any{"revision": 1})
			case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/merge"):
				parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/v1/layers/"), "/")
				id := parts[0]
				mu.Lock()
				merged = append(merged, id)
				mu.Unlock()
				writeTxJSON(t, w, http.StatusOK, map[string]any{"layer_id": id, "status": "merged", "applied_paths": 1})
			case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/v1/layers/"):
				id := strings.TrimPrefix(r.URL.Path, "/v1/layers/")
				mu.Lock()
				deleted = append(deleted, id)
				mu.Unlock()
				writeTxJSON(t, w, http.StatusOK, map[string]any{"layer_id": id, "status": "deleted"})
			}
		}))
		defer srv.Close()

		cli := New(srv.URL, "k")

		if err := cli.Transaction(context.Background(), func(ctx context.Context, tx *Tx) error {
			var wg sync.WaitGroup
			errs := make(chan error, 8)
			for i := 0; i < 8; i++ {
				wg.Add(1)
				go func(idx int) {
					defer wg.Done()
					errs <- tx.Write(ctx, fmt.Sprintf("/p-%d.txt", idx), []byte("ok"))
				}(i)
			}
			wg.Wait()
			close(errs)
			for e := range errs {
				if e != nil {
					return e
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("concurrent awaited Tx ops failed: %v", err)
		}

		var cwg sync.WaitGroup
		cerrs := make(chan error, 2)
		var sharedLayerIDs [2]string
		for i := 0; i < 2; i++ {
			cwg.Add(1)
			go func(idx int) {
				defer cwg.Done()
				cerrs <- cli.Transaction(context.Background(), func(ctx context.Context, tx *Tx) error {
					sharedLayerIDs[idx] = tx.LayerID()
					return tx.Write(ctx, fmt.Sprintf("/shared-%d.txt", idx), []byte("v"))
				})
			}(i)
		}
		cwg.Wait()
		close(cerrs)
		for e := range cerrs {
			if e != nil {
				t.Fatalf("concurrent shared-client Transaction failed: %v", e)
			}
		}
		mu.Lock()
		gotShared0 := putLayerByPath["/shared-0.txt"]
		gotShared1 := putLayerByPath["/shared-1.txt"]
		merged = nil
		deleted = nil
		mu.Unlock()
		if sharedLayerIDs[0] == sharedLayerIDs[1] || gotShared0 != sharedLayerIDs[0] || gotShared1 != sharedLayerIDs[1] {
			t.Fatalf("concurrent write routing mismatch: ids=%v got=(%q,%q)", sharedLayerIDs, gotShared0, gotShared1)
		}

		var outerID, innerID string
		outerErr := cli.Transaction(context.Background(), func(ctx context.Context, tx *Tx) error {
			outerID = tx.LayerID()
			if err := tx.Write(ctx, "/outer.txt", []byte("outer")); err != nil {
				return err
			}
			if err := cli.Transaction(ctx, func(innerCtx context.Context, innerTx *Tx) error {
				innerID = innerTx.LayerID()
				return innerTx.Write(innerCtx, "/inner.txt", []byte("inner"))
			}); err != nil {
				return err
			}
			return errors.New("abort outer")
		})
		if outerErr == nil || outerErr.Error() != "abort outer" {
			t.Fatalf("outerErr = %v, want abort outer", outerErr)
		}
		mu.Lock()
		gotOuterLayer := putLayerByPath["/outer.txt"]
		gotInnerLayer := putLayerByPath["/inner.txt"]
		gotMerged := append([]string(nil), merged...)
		gotDeleted := append([]string(nil), deleted...)
		mu.Unlock()
		if gotOuterLayer != outerID || gotInnerLayer != innerID {
			t.Fatalf("nested write routing mismatch: outer=(%q,%q) inner=(%q,%q)", gotOuterLayer, outerID, gotInnerLayer, innerID)
		}
		if len(gotMerged) != 1 || gotMerged[0] != innerID || len(gotDeleted) != 1 || gotDeleted[0] != outerID {
			t.Fatalf("independent inner commit + outer abort: merged=%v (want [%s]) deleted=%v (want [%s])", gotMerged, innerID, gotDeleted, outerID)
		}
	})
}
