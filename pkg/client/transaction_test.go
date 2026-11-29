package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const testTxLayerID = "layer_01j8z4r9w3m5n7p9q2s4t6v8xz"

func writeJSONResp(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func TestTransactionHappyPathAndIsolation(t *testing.T) {
	var (
		mu          sync.Mutex
		mainFiles   = map[string][]byte{"/workspace/existing.txt": []byte("v1")}
		stagedFiles = map[string][]byte{"/workspace/existing.txt": []byte("v1")}
		merged      bool
		gotCreate   LayerCreateRequest
		deleteCalls atomic.Int32
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()

		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/layers":
			if err := json.NewDecoder(r.Body).Decode(&gotCreate); err != nil {
				t.Errorf("decode create layer body: %v", err)
			}
			writeJSONResp(w, http.StatusOK, LayerInfo{
				LayerID:      testTxLayerID,
				BaseRootPath: gotCreate.BaseRootPath,
				State:        "active",
			})

		case strings.HasPrefix(r.URL.Path, "/v1/views/"+testTxLayerID+"/v1/fs/"):
			innerPath := strings.TrimPrefix(r.URL.Path, "/v1/views/"+testTxLayerID+"/v1/fs")
			switch r.Method {
			case http.MethodPost:
				if r.URL.Query().Has("mkdir") {
					writeJSONResp(w, http.StatusOK, map[string]any{"ok": true})
					return
				}
				if r.URL.Query().Has("rename") {
					src := r.Header.Get("X-Dat9-Rename-Source")
					stagedFiles[innerPath] = append([]byte(nil), stagedFiles[src]...)
					delete(stagedFiles, src)
					writeJSONResp(w, http.StatusOK, map[string]any{"ok": true})
					return
				}
			case http.MethodPut:
				data, _ := io.ReadAll(r.Body)
				stagedFiles[innerPath] = data
				writeJSONResp(w, http.StatusOK, map[string]any{"revision": 2})
				return
			case http.MethodGet:
				data, ok := stagedFiles[innerPath]
				if !ok {
					writeJSONResp(w, http.StatusNotFound, map[string]any{"error": "not found", "code": "NOT_FOUND"})
					return
				}
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(data)
				return
			case http.MethodDelete:
				delete(stagedFiles, innerPath)
				writeJSONResp(w, http.StatusOK, map[string]any{"ok": true})
				return
			}
			w.WriteHeader(http.StatusMethodNotAllowed)

		case strings.HasPrefix(r.URL.Path, "/v1/fs/"):
			innerPath := strings.TrimPrefix(r.URL.Path, "/v1/fs")
			data, ok := mainFiles[innerPath]
			if !ok {
				writeJSONResp(w, http.StatusNotFound, map[string]any{"error": "not found", "code": "NOT_FOUND"})
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)

		case r.Method == http.MethodPost && r.URL.Path == "/v1/layers/"+testTxLayerID+"/merge":
			merged = true
			mainFiles = make(map[string][]byte, len(stagedFiles))
			for k, v := range stagedFiles {
				mainFiles[k] = append([]byte(nil), v...)
			}
			writeJSONResp(w, http.StatusOK, LayerMergeResult{
				LayerID:      testTxLayerID,
				Status:       "merged",
				AppliedPaths: 3,
			})

		case r.Method == http.MethodDelete && r.URL.Path == "/v1/layers/"+testTxLayerID:
			deleteCalls.Add(1)
			writeJSONResp(w, http.StatusOK, LayerDeleteResult{LayerID: testTxLayerID, Status: "deleted"})

		default:
			t.Errorf("unexpected route: %s %s", r.Method, r.URL.String())
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer srv.Close()

	c := New(srv.URL, "test-key")
	ctx := context.Background()

	res, err := c.Transaction(ctx, TransactionOptions{
		BaseRootPath: "/workspace",
		Name:         "tx-1",
	}, func(ctx context.Context, tx *Client) error {
		txAssertNoError(t, tx.MkdirCtx(ctx, "/workspace/out", 0o755))
		txAssertNoError(t, tx.WriteCtx(ctx, "/workspace/out/draft.txt", []byte("atomic-payload")))
		txAssertNoError(t, tx.RenameCtx(ctx, "/workspace/out/draft.txt", "/workspace/out/final.txt"))
		txAssertNoError(t, tx.DeleteCtx(ctx, "/workspace/existing.txt"))

		// Staged read sees own mutations before MergeLayer.
		gotStaged, err := tx.ReadCtx(ctx, "/workspace/out/final.txt")
		txAssertNoError(t, err)
		txAssertEqual(t, []byte("atomic-payload"), gotStaged)

		// Concurrent main read still sees pre-transaction state before MergeLayer.
		gotMainBefore, err := c.ReadCtx(ctx, "/workspace/existing.txt")
		txAssertNoError(t, err)
		txAssertEqual(t, []byte("v1"), gotMainBefore)
		_, err = c.ReadCtx(ctx, "/workspace/out/final.txt")
		txAssertTrue(t, IsNotFound(err))
		return nil
	})
	txAssertNoError(t, err)
	txAssertTrue(t, merged)
	txAssertEqual(t, DefaultTransactionTTLSeconds, gotCreate.TTLSeconds)
	txAssertEqual(t, "/workspace", gotCreate.BaseRootPath)
	txAssertEqual(t, testTxLayerID, res.LayerID)
	txAssertEqual(t, "merged", res.Status)
	txAssertEqual(t, 3, res.AppliedPaths)
	txAssertZero(t, deleteCalls.Load())

	gotMainAfter, err := c.ReadCtx(ctx, "/workspace/out/final.txt")
	txAssertNoError(t, err)
	txAssertEqual(t, []byte("atomic-payload"), gotMainAfter)
	_, err = c.ReadCtx(ctx, "/workspace/existing.txt")
	txAssertTrue(t, IsNotFound(err))
}

func TestTransactionPhase1ValidationZeroNetwork(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	c := New(srv.URL, "test-key")
	ctx := context.Background()

	var nilClient *Client
	_, err := nilClient.Transaction(ctx, TransactionOptions{}, func(context.Context, *Client) error { return nil })
	txAssertErrorIs(t, err, ErrInvalidViewRequest)

	//nolint:staticcheck // SA1012: intentionally testing nil context guard
	_, err = c.Transaction(nil, TransactionOptions{}, func(context.Context, *Client) error { return nil })
	txAssertErrorIs(t, err, ErrInvalidViewRequest)

	_, err = c.Transaction(ctx, TransactionOptions{}, nil)
	txAssertErrorIs(t, err, ErrInvalidViewRequest)

	viewClient, err := c.WithView(ViewBinding{LayerID: testTxLayerID})
	txAssertNoError(t, err)
	_, err = viewClient.Transaction(ctx, TransactionOptions{}, func(context.Context, *Client) error { return nil })
	txAssertErrorIs(t, err, ErrNestedTransactionUnsupported)

	for _, badTTL := range []int64{-1, -100, MaxTransactionTTLSeconds + 1} {
		_, err = c.Transaction(ctx, TransactionOptions{TTLSeconds: badTTL}, func(context.Context, *Client) error { return nil })
		txAssertErrorIs(t, err, ErrInvalidViewRequest)
	}

	for _, badTimeout := range []time.Duration{-time.Second, MaxTransactionCleanupTimeout + time.Millisecond} {
		_, err = c.Transaction(ctx, TransactionOptions{CleanupTimeout: badTimeout}, func(context.Context, *Client) error { return nil })
		txAssertErrorIs(t, err, ErrInvalidViewRequest)
	}

	badOriginClient := New("ftp://example.com", "k")
	_, err = badOriginClient.Transaction(ctx, TransactionOptions{}, func(context.Context, *Client) error { return nil })
	txAssertErrorIs(t, err, ErrInvalidViewRequest)

	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	_, err = c.Transaction(canceledCtx, TransactionOptions{}, func(context.Context, *Client) error { return nil })
	txAssertErrorIs(t, err, context.Canceled)

	txAssertZero(t, hits.Load(), "Phase 1 validation failures must perform zero HTTP calls")
}

func TestTransactionCreateLayerFailuresAndNoRedirect(t *testing.T) {
	t.Run("redirect not followed", func(t *testing.T) {
		var targetHits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/redirect-target" {
				targetHits.Add(1)
				w.WriteHeader(http.StatusOK)
				return
			}
			w.Header().Set("Location", "/redirect-target")
			w.WriteHeader(http.StatusTemporaryRedirect)
		}))
		defer srv.Close()

		c := New(srv.URL, "k")
		called := false
		_, err := c.Transaction(context.Background(), TransactionOptions{}, func(context.Context, *Client) error {
			called = true
			return nil
		})
		txAssertError(t, err)
		txAssertFalse(t, IsTransactionAborted(err))
		txAssertFalse(t, IsTransactionOutcomeUnknown(err))
		txAssertFalse(t, called)
		txAssertZero(t, targetHits.Load())
	})

	t.Run("503 layer create disabled unwrapped", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			writeJSONResp(w, http.StatusServiceUnavailable, map[string]any{
				"error": "layer creation disabled",
				"code":  "LAYER_CREATE_DISABLED",
			})
		}))
		defer srv.Close()

		c := New(srv.URL, "k")
		_, err := c.Transaction(context.Background(), TransactionOptions{}, func(context.Context, *Client) error {
			t.Fatal("callback must not run")
			return nil
		})
		var se *StatusError
		txAssertErrorAs(t, err, &se)
		txAssertEqual(t, http.StatusServiceUnavailable, se.StatusCode)
		txAssertEqual(t, "LAYER_CREATE_DISABLED", se.Code)
		txAssertFalse(t, IsTransactionAborted(err))
		txAssertFalse(t, IsTransactionOutcomeUnknown(err))
	})

	t.Run("200 trailing json rejected", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = fmt.Fprintf(w, `{"layer_id":%q}{}`, testTxLayerID)
		}))
		defer srv.Close()

		c := New(srv.URL, "k")
		_, err := c.Transaction(context.Background(), TransactionOptions{}, func(context.Context, *Client) error {
			t.Fatal("callback must not run")
			return nil
		})
		txAssertError(t, err)
		txAssertFalse(t, IsTransactionAborted(err))
	})
}

type blockingReader struct {
	entered chan struct{}
	unblock chan struct{}
}

func (b *blockingReader) Read(p []byte) (int, error) {
	select {
	case <-b.entered:
	default:
		close(b.entered)
	}
	<-b.unblock
	return 0, io.EOF
}

func TestTransactionPendingOperationsAbortAndNeverMerge(t *testing.T) {
	t.Run("WriteStream blocked in input reader before any HTTP packet", func(t *testing.T) {
		var (
			fsHits     atomic.Int32
			mergeHits  atomic.Int32
			deleteHits atomic.Int32
		)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodPost && r.URL.Path == "/v1/layers":
				writeJSONResp(w, http.StatusOK, LayerInfo{LayerID: testTxLayerID, State: "active"})
			case r.Method == http.MethodDelete && r.URL.Path == "/v1/layers/"+testTxLayerID:
				deleteHits.Add(1)
				writeJSONResp(w, http.StatusOK, LayerDeleteResult{LayerID: testTxLayerID, Status: "deleted"})
			case strings.HasSuffix(r.URL.Path, "/merge"):
				mergeHits.Add(1)
				w.WriteHeader(http.StatusOK)
			default:
				fsHits.Add(1)
				w.WriteHeader(http.StatusOK)
			}
		}))
		defer srv.Close()

		c := New(srv.URL, "k")
		c.SetSmallFileThresholdForTests(64 * 1024)

		br := &blockingReader{entered: make(chan struct{}), unblock: make(chan struct{})}
		errDone := make(chan error, 1)

		_, err := c.Transaction(context.Background(), TransactionOptions{}, func(ctx context.Context, tx *Client) error {
			go func() {
				errDone <- tx.WriteStream(ctx, "/a.txt", br, 16, nil)
			}()
			<-br.entered
			return nil
		})
		close(br.unblock)
		<-errDone

		txAssertTrue(t, IsTransactionAborted(err))
		txAssertErrorIs(t, err, ErrTransactionPendingIO)
		var aborted *TransactionAbortedError
		txAssertErrorAs(t, err, &aborted)
		txAssertEqual(t, TransactionStageInflight, aborted.Stage)
		txAssertEqual(t, testTxLayerID, aborted.LayerID)
		txAssertNoError(t, aborted.CleanupErr)
		txAssertZero(t, fsHits.Load(), "WriteStream had not sent any HTTP request yet")
		txAssertZero(t, mergeHits.Load(), "MergeLayer must never run when inflight > 0")
		txAssertEqualValues(t, 1, deleteHits.Load())
	})

	t.Run("unfinished StreamWriter and unclosed ReadStream abort", func(t *testing.T) {
		for _, mode := range []string{"stream_writer", "read_stream"} {
			t.Run(mode, func(t *testing.T) {
				var mergeHits, deleteHits atomic.Int32
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					switch {
					case r.Method == http.MethodPost && r.URL.Path == "/v1/layers":
						writeJSONResp(w, http.StatusOK, LayerInfo{LayerID: testTxLayerID, State: "active"})
					case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/v1/views/"+testTxLayerID+"/v1/fs/"):
						w.WriteHeader(http.StatusOK)
						_, _ = w.Write([]byte("unread-bytes"))
					case r.Method == http.MethodDelete && r.URL.Path == "/v1/layers/"+testTxLayerID:
						deleteHits.Add(1)
						writeJSONResp(w, http.StatusOK, LayerDeleteResult{LayerID: testTxLayerID, Status: "deleted"})
					case strings.HasSuffix(r.URL.Path, "/merge"):
						mergeHits.Add(1)
					}
				}))
				defer srv.Close()

				c := New(srv.URL, "k")
				var leakedStream io.ReadCloser
				_, err := c.Transaction(context.Background(), TransactionOptions{}, func(ctx context.Context, tx *Client) error {
					if mode == "stream_writer" {
						_ = tx.NewStreamWriter(ctx, "/big.bin", 1024)
						return nil
					}
					rc, rErr := tx.ReadStream(ctx, "/doc.txt")
					txAssertNoError(t, rErr)
					leakedStream = rc
					return nil
				})
				if leakedStream != nil {
					_ = leakedStream.Close()
				}
				txAssertErrorIs(t, err, ErrTransactionPendingIO)
				txAssertZero(t, mergeHits.Load())
				txAssertEqualValues(t, 1, deleteHits.Load())
			})
		}
	})

	t.Run("contextless Write canceled via txCtx on callback exit", func(t *testing.T) {
		inHandler := make(chan struct{})
		canceledOnServer := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodPost && r.URL.Path == "/v1/layers":
				writeJSONResp(w, http.StatusOK, LayerInfo{LayerID: testTxLayerID, State: "active"})
			case r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/v1/views/"+testTxLayerID+"/v1/fs/"):
				_, _ = io.ReadAll(r.Body)
				close(inHandler)
				<-r.Context().Done()
				close(canceledOnServer)
			case r.Method == http.MethodDelete && r.URL.Path == "/v1/layers/"+testTxLayerID:
				writeJSONResp(w, http.StatusOK, LayerDeleteResult{LayerID: testTxLayerID, Status: "deleted"})
			}
		}))
		defer srv.Close()

		c := New(srv.URL, "k")
		writeErrCh := make(chan error, 1)
		_, err := c.Transaction(context.Background(), TransactionOptions{}, func(_ context.Context, tx *Client) error {
			go func() {
				// Uses context.Background() internally via tx.Write!
				writeErrCh <- tx.Write("/slow.txt", []byte("hello"))
			}()
			<-inHandler
			return errors.New("abort while contextless write in flight")
		})
		txAssertTrue(t, IsTransactionAborted(err))
		select {
		case <-canceledOnServer:
		case <-time.After(3 * time.Second):
			t.Fatal("server request context was not canceled when transaction exited")
		}
		txAssertErrorIs(t, <-writeErrCh, context.Canceled)
	})
}

func TestTransactionManagedGuardsPostSealAndRace(t *testing.T) {
	var statusHits, fsHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/status":
			statusHits.Add(1)
			writeJSONResp(w, http.StatusOK, map[string]any{
				"status":           "ok",
				"max_upload_bytes": 10485760,
				"inline_threshold": 32768,
				"migration_capabilities": map[string]any{
					"checksum_read":      true,
					"checksum_complete":  true,
					"conditional_create": true,
					"conditional_update": true,
					"event_ingest":       true,
				},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/layers":
			writeJSONResp(w, http.StatusOK, LayerInfo{LayerID: testTxLayerID, State: "active"})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/layers/"+testTxLayerID+"/merge":
			writeJSONResp(w, http.StatusOK, LayerMergeResult{LayerID: testTxLayerID, Status: "merged", AppliedPaths: 0})
		case r.Method == http.MethodDelete && r.URL.Path == "/v1/layers/"+testTxLayerID:
			writeJSONResp(w, http.StatusOK, LayerDeleteResult{LayerID: testTxLayerID, Status: "deleted"})
		default:
			fsHits.Add(1)
			writeJSONResp(w, http.StatusOK, map[string]any{"revision": 1})
		}
	}))
	defer srv.Close()

	ctx := context.Background()

	// 1. Warmed client: inside tx, rebinding & control routes are blocked; post-seal,
	// error-returning methods return ErrTransactionClosed and non-error getters do zero I/O.
	warmClient := New(srv.URL, "secret-key")
	warmClient.Warm(ctx)
	txAssertEqualValues(t, 1, statusHits.Load())

	var escapedTx *Client
	var postSealSW *StreamWriter
	_, err := warmClient.Transaction(ctx, TransactionOptions{}, func(ctx context.Context, tx *Client) error {
		escapedTx = tx
		txAssertEqual(t, testTxLayerID, tx.ViewBinding().LayerID)
		txAssertEqual(t, srv.URL, tx.BaseURL())
		txAssertEqual(t, "secret-key", tx.APIKey())

		_, wErr := tx.WithView(ViewBinding{LayerID: testTxLayerID})
		txAssertErrorIs(t, wErr, ErrInvalidViewRequest)
		_, wErr = tx.WithView(ViewBinding{})
		txAssertErrorIs(t, wErr, ErrInvalidViewRequest)
		_, wErr = tx.Transaction(ctx, TransactionOptions{}, func(context.Context, *Client) error { return nil })
		txAssertErrorIs(t, wErr, ErrNestedTransactionUnsupported)

		_, lErr := tx.CreateLayer(ctx, LayerCreateRequest{TTLSeconds: 60})
		txAssertErrorIs(t, lErr, ErrInvalidViewRequest)
		_, lErr = tx.MergeLayer(ctx, testTxLayerID)
		txAssertErrorIs(t, lErr, ErrInvalidViewRequest)
		_, lErr = tx.DeleteLayer(ctx, testTxLayerID, false)
		txAssertErrorIs(t, lErr, ErrInvalidViewRequest)
		_, lErr = tx.RegisterMountLease(ctx, MountLeaseRequest{MountID: "m1"})
		txAssertErrorIs(t, lErr, ErrInvalidViewRequest)

		return nil
	})
	txAssertNoError(t, err)
	txAssertZero(t, fsHits.Load())

	// Post-seal error-returning calls must fail with ErrTransactionClosed and zero network I/O.
	txAssertErrorIs(t, escapedTx.Write("/after.txt", []byte("x")), ErrTransactionClosed)
	_, err = escapedTx.Read("/after.txt")
	txAssertErrorIs(t, err, ErrTransactionClosed)
	_, err = escapedTx.ReadStream(ctx, "/after.txt")
	txAssertErrorIs(t, err, ErrTransactionClosed)
	_, err = escapedTx.ReadStreamRange(ctx, "/after.txt", 0, 0)
	txAssertErrorIs(t, err, ErrTransactionClosed)
	_, err = escapedTx.List("/")
	txAssertErrorIs(t, err, ErrTransactionClosed)
	txAssertErrorIs(t, escapedTx.Delete("/after.txt"), ErrTransactionClosed)
	_, err = escapedTx.GetMigrationCapabilities(ctx)
	txAssertErrorIs(t, err, ErrTransactionClosed)

	nonExistentLocal := filepath.Join(t.TempDir(), "must-not-create.bin")
	txAssertErrorIs(t, escapedTx.DownloadToFile(ctx, "/remote.bin", nonExistentLocal, 10), ErrTransactionClosed)
	txAssertNoFileExists(t, nonExistentLocal)

	postSealSW = escapedTx.NewStreamWriter(ctx, "/sw.bin", 10)
	txAssertErrorIs(t, postSealSW.WritePart(ctx, 1, []byte("abc")), ErrTransactionClosed)
	txAssertErrorIs(t, postSealSW.Complete(ctx, 1, []byte("abc")), ErrTransactionClosed)

	// Post-seal non-error getters on warm client: return cached values, zero network calls.
	escapedTx.Warm(ctx)
	txAssertEqualValues(t, 32768, escapedTx.SmallFileThreshold(ctx))
	txAssertEqualValues(t, 10485760, escapedTx.MaxUploadBytes(ctx))
	txAssertEqualValues(t, 1, statusHits.Load())

	// 2. Cold client: post-seal non-error getters return 0 with zero network calls.
	coldClient := New(srv.URL, "secret-key")
	var coldEscaped *Client
	_, err = coldClient.Transaction(ctx, TransactionOptions{}, func(_ context.Context, tx *Client) error {
		coldEscaped = tx
		return nil
	})
	txAssertNoError(t, err)
	coldEscaped.Warm(ctx)
	txAssertZero(t, coldEscaped.SmallFileThreshold(ctx))
	txAssertZero(t, coldEscaped.MaxUploadBytes(ctx))
	txAssertEqualValues(t, 1, statusHits.Load(), "cold post-seal Warm/SmallFileThreshold/MaxUploadBytes must not fetch /v1/status")
	txAssertZero(t, fsHits.Load())

	// 3. Linearized acquire vs seal race stress test.
	for i := 0; i < 64; i++ {
		var raceMergeHits atomic.Int32
		raceSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodPost && r.URL.Path == "/v1/layers":
				writeJSONResp(w, http.StatusOK, LayerInfo{LayerID: testTxLayerID, State: "active"})
			case r.Method == http.MethodPost && r.URL.Path == "/v1/layers/"+testTxLayerID+"/merge":
				raceMergeHits.Add(1)
				writeJSONResp(w, http.StatusOK, LayerMergeResult{LayerID: testTxLayerID, Status: "merged", AppliedPaths: 1})
			case r.Method == http.MethodDelete && r.URL.Path == "/v1/layers/"+testTxLayerID:
				writeJSONResp(w, http.StatusOK, LayerDeleteResult{LayerID: testTxLayerID, Status: "deleted"})
			default:
				writeJSONResp(w, http.StatusOK, map[string]any{"revision": 1})
			}
		}))
		rc := New(raceSrv.URL, "k")
		var wg sync.WaitGroup
		startGun := make(chan struct{})
		_, txErr := rc.Transaction(ctx, TransactionOptions{}, func(_ context.Context, tx *Client) error {
			for g := 0; g < 8; g++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-startGun
					_ = tx.Write("/race.txt", []byte("x"))
				}()
			}
			close(startGun)
			return nil
		})
		wg.Wait()
		raceSrv.Close()
		if txErr != nil {
			txAssertErrorIs(t, txErr, ErrTransactionPendingIO)
			txAssertZero(t, raceMergeHits.Load(), "MergeLayer must not run if any concurrent Write beat seal()")
		} else {
			txAssertEqualValues(t, 1, raceMergeHits.Load())
		}
	}
}

func TestTransactionAbortPreMergeCancelCleanupValidationAndPanic(t *testing.T) {
	t.Run("callback error + cleanup failure surfaces both Cause and CleanupErr", func(t *testing.T) {
		var (
			gotForce       string
			hookLayerID    string
			hookCleanupErr error
		)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodPost && r.URL.Path == "/v1/layers":
				writeJSONResp(w, http.StatusOK, LayerInfo{LayerID: testTxLayerID, State: "active"})
			case r.Method == http.MethodDelete && r.URL.Path == "/v1/layers/"+testTxLayerID:
				gotForce = r.URL.Query().Get("force")
				writeJSONResp(w, http.StatusConflict, map[string]any{
					"error": "layer has active mount",
					"code":  "LAYER_MOUNTED_BUSY",
				})
			default:
				t.Fatalf("unexpected route: %s %s", r.Method, r.URL.String())
			}
		}))
		defer srv.Close()

		sentinel := errors.New("business validation failed")
		c := New(srv.URL, "k")
		_, err := c.Transaction(context.Background(), TransactionOptions{
			OnCleanupError: func(layerID string, cErr error) {
				hookLayerID = layerID
				hookCleanupErr = cErr
			},
		}, func(context.Context, *Client) error {
			return sentinel
		})
		txAssertEmpty(t, gotForce, "DeleteLayer cleanup must use force=false")
		txAssertTrue(t, IsTransactionAborted(err))
		txAssertErrorIs(t, err, sentinel)
		txAssertErrorIs(t, err, ErrConflict)
		txAssertEqual(t, testTxLayerID, hookLayerID)
		txAssertErrorIs(t, hookCleanupErr, ErrConflict)
	})

	t.Run("pre-MergeLayer caller cancellation aborts cleanly and never returns OutcomeUnknown", func(t *testing.T) {
		var mergeHits, deleteHits atomic.Int32
		var cleanupHookCalled atomic.Bool
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodPost && r.URL.Path == "/v1/layers":
				writeJSONResp(w, http.StatusOK, LayerInfo{LayerID: testTxLayerID, State: "active"})
			case r.Method == http.MethodDelete && r.URL.Path == "/v1/layers/"+testTxLayerID:
				deleteHits.Add(1)
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{}`)) // invalid delete payload: missing layer_id/status!
			case strings.HasSuffix(r.URL.Path, "/merge"):
				mergeHits.Add(1)
			}
		}))
		defer srv.Close()

		ctx, cancel := context.WithCancel(context.Background())
		c := New(srv.URL, "k")
		_, err := c.Transaction(ctx, TransactionOptions{
			OnCleanupError: func(layerID string, cErr error) {
				txAssertEqual(t, testTxLayerID, layerID)
				txAssertError(t, cErr)
				cleanupHookCalled.Store(true)
			},
		}, func(context.Context, *Client) error {
			cancel()
			return nil
		})
		txAssertTrue(t, IsTransactionAborted(err))
		txAssertFalse(t, IsTransactionOutcomeUnknown(err))
		txAssertErrorIs(t, err, context.Canceled)
		txAssertZero(t, mergeHits.Load())
		txAssertEqualValues(t, 1, deleteHits.Load(), "uncanceled cleanup context must still send DeleteLayer")
		txAssertTrue(t, cleanupHookCalled.Load())
	})

	t.Run("panic re-panics verbatim and still delivers OnCleanupError", func(t *testing.T) {
		var (
			deleteHits  atomic.Int32
			hookLayerID string
			hookErr     error
		)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodPost && r.URL.Path == "/v1/layers":
				writeJSONResp(w, http.StatusOK, LayerInfo{LayerID: testTxLayerID, State: "active"})
			case r.Method == http.MethodDelete && r.URL.Path == "/v1/layers/"+testTxLayerID:
				deleteHits.Add(1)
				w.Header().Set("Location", "/bad-redirect")
				w.WriteHeader(http.StatusFound)
			}
		}))
		defer srv.Close()

		c := New(srv.URL, "k")
		txAssertPanicsWithValue(t, "boom-sentinel", func() {
			_, _ = c.Transaction(context.Background(), TransactionOptions{
				OnCleanupError: func(layerID string, err error) {
					hookLayerID = layerID
					hookErr = err
				},
			}, func(context.Context, *Client) error {
				panic("boom-sentinel")
			})
		})
		txAssertEqualValues(t, 1, deleteHits.Load())
		txAssertEqual(t, testTxLayerID, hookLayerID)
		txAssertError(t, hookErr)
	})

	t.Run("OnCleanupError panic never replaces callback panic or suppresses TransactionAbortedError", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && r.URL.Path == "/v1/layers" {
				writeJSONResp(w, http.StatusOK, LayerInfo{LayerID: testTxLayerID, State: "active"})
				return
			}
			writeJSONResp(w, http.StatusInternalServerError, map[string]string{"error": "cleanup failed"})
		}))
		defer srv.Close()

		c := New(srv.URL, "k")
		originalPanic := new(int)
		txAssertPanicsWithValue(t, originalPanic, func() {
			_, _ = c.Transaction(context.Background(), TransactionOptions{
				OnCleanupError: func(string, error) {
					panic("hook failure")
				},
			}, func(context.Context, *Client) error {
				panic(originalPanic)
			})
		})

		cbSentinel := errors.New("callback failed before hook panic")
		_, err := c.Transaction(context.Background(), TransactionOptions{
			OnCleanupError: func(string, error) {
				panic("hook failure")
			},
		}, func(context.Context, *Client) error {
			return cbSentinel
		})
		txAssertTrue(t, IsTransactionAborted(err))
		var aborted *TransactionAbortedError
		txAssertErrorAs(t, err, &aborted)
		txAssertEqual(t, testTxLayerID, aborted.LayerID)
		txAssertEqual(t, TransactionStageCallback, aborted.Stage)
		txAssertErrorIs(t, err, cbSentinel)
		var se *StatusError
		txAssertErrorAs(t, aborted.CleanupErr, &se)
		txAssertEqual(t, http.StatusInternalServerError, se.StatusCode)
		txAssertContains(t, aborted.CleanupErr.Error(), "on_cleanup_error hook panicked: hook failure")
	})

	t.Run("DeleteLayer accepts reaping and 404 LAYER_NOT_FOUND, rejects generic 404", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			status    int
			body      string
			wantClean bool
		}{
			{"200 reaping", http.StatusOK, fmt.Sprintf(`{"layer_id":%q,"status":"reaping"}`, testTxLayerID), true},
			{"404 LAYER_NOT_FOUND", http.StatusNotFound, `{"error":"layer gone","code":"LAYER_NOT_FOUND"}`, true},
			{"404 generic proxy", http.StatusNotFound, `{"error":"route not found"}`, false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodPost && r.URL.Path == "/v1/layers" {
						writeJSONResp(w, http.StatusOK, LayerInfo{LayerID: testTxLayerID, State: "active"})
						return
					}
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(tc.status)
					_, _ = w.Write([]byte(tc.body))
				}))
				defer srv.Close()

				c := New(srv.URL, "k")
				_, err := c.Transaction(context.Background(), TransactionOptions{}, func(context.Context, *Client) error {
					return errors.New("abort")
				})
				var aborted *TransactionAbortedError
				txAssertErrorAs(t, err, &aborted)
				if tc.wantClean {
					txAssertNoError(t, aborted.CleanupErr)
				} else {
					txAssertError(t, aborted.CleanupErr)
				}
			})
		}
	})
}

func TestTransactionMergeOutcomeThreeWayPartition(t *testing.T) {
	t.Run("Bucket B definite pre-commit rejections and KeepOnConflict", func(t *testing.T) {
		cases := []struct {
			name           string
			status         int
			body           string
			keepOnConflict bool
			wantPreserved  bool
			wantDelete     int32
			wantConflict   bool
		}{
			{"409 MERGE_CONFLICT delete", http.StatusConflict, `{"error":"conflict","code":"MERGE_CONFLICT"}`, false, false, 1, true},
			{"409 MERGE_CONFLICT keep", http.StatusConflict, `{"error":"conflict","code":"MERGE_CONFLICT"}`, true, true, 0, true},
			{"409 LAYER_MOUNTED_BUSY", http.StatusConflict, `{"error":"mounted","code":"LAYER_MOUNTED_BUSY"}`, true, false, 1, false},
			{"413 MERGE_TOO_LARGE", http.StatusRequestEntityTooLarge, `{"error":"too large","code":"MERGE_TOO_LARGE"}`, false, false, 1, false},
			{"404 LAYER_NOT_FOUND", http.StatusNotFound, `{"error":"expired","code":"LAYER_NOT_FOUND"}`, false, false, 1, false},
			{"405 Method Not Allowed", http.StatusMethodNotAllowed, `{"error":"method not allowed"}`, false, false, 1, false},
			{"415 Unsupported Media Type", http.StatusUnsupportedMediaType, `{"error":"bad media"}`, false, false, 1, false},
			{"429 Too Many Requests", http.StatusTooManyRequests, `{"error":"rate limited"}`, false, false, 1, false},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				var deleteHits atomic.Int32
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					switch {
					case r.Method == http.MethodPost && r.URL.Path == "/v1/layers":
						writeJSONResp(w, http.StatusOK, LayerInfo{LayerID: testTxLayerID, State: "active"})
					case r.Method == http.MethodPost && r.URL.Path == "/v1/layers/"+testTxLayerID+"/merge":
						w.Header().Set("Content-Type", "application/json")
						w.WriteHeader(tc.status)
						_, _ = w.Write([]byte(tc.body))
					case r.Method == http.MethodDelete && r.URL.Path == "/v1/layers/"+testTxLayerID:
						deleteHits.Add(1)
						writeJSONResp(w, http.StatusOK, LayerDeleteResult{LayerID: testTxLayerID, Status: "deleted"})
					}
				}))
				defer srv.Close()

				c := New(srv.URL, "k")
				_, err := c.Transaction(context.Background(), TransactionOptions{
					KeepOnConflict: tc.keepOnConflict,
				}, func(context.Context, *Client) error { return nil })

				txAssertTrue(t, IsTransactionAborted(err))
				txAssertFalse(t, IsTransactionOutcomeUnknown(err))
				txAssertEqual(t, tc.wantConflict, IsMergeConflict(err))
				var aborted *TransactionAbortedError
				txAssertErrorAs(t, err, &aborted)
				txAssertEqual(t, TransactionStageMerge, aborted.Stage)
				txAssertEqual(t, tc.wantPreserved, aborted.Preserved)
				txAssertEqual(t, tc.wantDelete, deleteHits.Load())
			})
		}
	})

	t.Run("Bucket C ambiguous outcomes never delete and never retry", func(t *testing.T) {
		cases := []struct {
			name   string
			status int
			body   string
			redir  string
		}{
			{"201 Created", http.StatusCreated, fmt.Sprintf(`{"layer_id":%q,"status":"merged","applied_paths":1}`, testTxLayerID), ""},
			{"202 Accepted", http.StatusAccepted, `{}`, ""},
			{"204 No Content", http.StatusNoContent, "", ""},
			{"200 empty object", http.StatusOK, `{}`, ""},
			{"200 null root", http.StatusOK, `null`, ""},
			{"200 missing applied_paths", http.StatusOK, fmt.Sprintf(`{"layer_id":%q,"status":"merged"}`, testTxLayerID), ""},
			{"200 null applied_paths", http.StatusOK, fmt.Sprintf(`{"layer_id":%q,"status":"merged","applied_paths":null}`, testTxLayerID), ""},
			{"200 negative applied_paths", http.StatusOK, fmt.Sprintf(`{"layer_id":%q,"status":"merged","applied_paths":-1}`, testTxLayerID), ""},
			{"200 trailing json", http.StatusOK, fmt.Sprintf(`{"layer_id":%q,"status":"merged","applied_paths":1}{}`, testTxLayerID), ""},
			{"200 wrong layer_id", http.StatusOK, `{"layer_id":"layer_01j8z4r9w3m5n7p9q2s4t6v8xy","status":"merged","applied_paths":1}`, ""},
			{"302 Redirect", http.StatusFound, "", "/redirect-target"},
			{"307 Redirect", http.StatusTemporaryRedirect, "", "/redirect-target"},
			{"404 without LAYER_NOT_FOUND", http.StatusNotFound, `{"error":"gateway route missing"}`, ""},
			{"408 Request Timeout", http.StatusRequestTimeout, `{"error":"timeout"}`, ""},
			{"410 Gone", http.StatusGone, `{"error":"gone"}`, ""},
			{"502 Bad Gateway", http.StatusBadGateway, `bad gateway`, ""},
			{"504 Gateway Timeout", http.StatusGatewayTimeout, `gateway timeout`, ""},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				var fnCalls, mergeCalls, deleteCalls, redirCalls atomic.Int32
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					switch {
					case r.URL.Path == "/redirect-target":
						redirCalls.Add(1)
						w.WriteHeader(http.StatusOK)
					case r.Method == http.MethodPost && r.URL.Path == "/v1/layers":
						writeJSONResp(w, http.StatusOK, LayerInfo{LayerID: testTxLayerID, State: "active"})
					case r.Method == http.MethodPost && r.URL.Path == "/v1/layers/"+testTxLayerID+"/merge":
						mergeCalls.Add(1)
						if tc.redir != "" {
							w.Header().Set("Location", tc.redir)
						}
						w.WriteHeader(tc.status)
						if tc.body != "" {
							_, _ = w.Write([]byte(tc.body))
						}
					case r.Method == http.MethodDelete:
						deleteCalls.Add(1)
						w.WriteHeader(http.StatusOK)
					}
				}))
				defer srv.Close()

				c := New(srv.URL, "k")
				_, err := c.Transaction(context.Background(), TransactionOptions{}, func(context.Context, *Client) error {
					fnCalls.Add(1)
					return nil
				})
				txAssertTrue(t, IsTransactionOutcomeUnknown(err))
				txAssertFalse(t, IsTransactionAborted(err))
				var unknown *TransactionOutcomeUnknownError
				txAssertErrorAs(t, err, &unknown)
				txAssertEqual(t, testTxLayerID, unknown.LayerID)
				txAssertError(t, unknown.Unwrap())
				txAssertEqualValues(t, 1, fnCalls.Load())
				txAssertEqualValues(t, 1, mergeCalls.Load())
				txAssertZero(t, deleteCalls.Load(), "OutcomeUnknown must never call DeleteLayer")
				txAssertZero(t, redirCalls.Load(), "MergeLayer must never follow redirects")
			})
		}
	})

	t.Run("in-flight timeout during MergeLayer returns OutcomeUnknown without DeleteLayer", func(t *testing.T) {
		var mergeCalls, deleteCalls atomic.Int32
		unblockServer := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodPost && r.URL.Path == "/v1/layers":
				writeJSONResp(w, http.StatusOK, LayerInfo{LayerID: testTxLayerID, State: "active"})
			case r.Method == http.MethodPost && r.URL.Path == "/v1/layers/"+testTxLayerID+"/merge":
				mergeCalls.Add(1)
				<-unblockServer
			case r.Method == http.MethodDelete:
				deleteCalls.Add(1)
			}
		}))
		defer srv.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
		defer cancel()

		c := New(srv.URL, "k")
		_, err := c.Transaction(ctx, TransactionOptions{}, func(context.Context, *Client) error {
			return nil
		})
		close(unblockServer)

		txAssertTrue(t, IsTransactionOutcomeUnknown(err))
		txAssertErrorIs(t, err, context.DeadlineExceeded)
		txAssertEqualValues(t, 1, mergeCalls.Load())
		txAssertZero(t, deleteCalls.Load())
	})
}

func TestTransactionReadStreamDrainedAllowsMerge(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/layers":
			writeJSONResp(w, http.StatusOK, LayerInfo{LayerID: testTxLayerID, State: "active"})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/views/"+testTxLayerID+"/v1/fs/doc.txt":
			w.WriteHeader(http.StatusOK)
			_, _ = io.Copy(w, bytes.NewReader([]byte("ok-body")))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/layers/"+testTxLayerID+"/merge":
			writeJSONResp(w, http.StatusOK, LayerMergeResult{LayerID: testTxLayerID, Status: "merged", AppliedPaths: 0})
		default:
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer srv.Close()

	c := New(srv.URL, "k")
	res, err := c.Transaction(context.Background(), TransactionOptions{}, func(ctx context.Context, tx *Client) error {
		rc, err := tx.ReadStream(ctx, "/doc.txt")
		if err != nil {
			return err
		}
		defer func() { _ = rc.Close() }()
		got, err := io.ReadAll(rc)
		txAssertNoError(t, err)
		txAssertEqual(t, []byte("ok-body"), got)
		return nil
	})
	txAssertNoError(t, err)
	txAssertEqual(t, "merged", res.Status)
}

func txAssertNoError(t testing.TB, err error, msgAndArgs ...any) {
	t.Helper()
	if err != nil {
		t.Fatalf("unexpected error: %v %v", err, msgAndArgs)
	}
}

func txAssertError(t testing.TB, err error, msgAndArgs ...any) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected non-nil error %v", msgAndArgs)
	}
}

func txAssertErrorIs(t testing.TB, err, target error, msgAndArgs ...any) {
	t.Helper()
	if !errors.Is(err, target) {
		t.Fatalf("expected error %v to match %v %v", err, target, msgAndArgs)
	}
}

func txAssertErrorAs(t testing.TB, err error, target any, msgAndArgs ...any) {
	t.Helper()
	if !errors.As(err, target) {
		t.Fatalf("expected error %v to match %T %v", err, target, msgAndArgs)
	}
}

func txAssertEqual[T any](t testing.TB, want, got T, msgAndArgs ...any) {
	t.Helper()
	if !reflect.DeepEqual(want, got) {
		t.Fatalf("got %#v, want %#v %v", got, want, msgAndArgs)
	}
}

func txAssertEqualValues(t testing.TB, want, got any, msgAndArgs ...any) {
	t.Helper()
	wv := reflect.ValueOf(want)
	gv := reflect.ValueOf(got)
	if wv.IsValid() && gv.IsValid() && gv.Type().ConvertibleTo(wv.Type()) {
		if reflect.DeepEqual(want, gv.Convert(wv.Type()).Interface()) {
			return
		}
	}
	t.Fatalf("got %#v, want %#v %v", got, want, msgAndArgs)
}

func txAssertTrue(t testing.TB, cond bool, msgAndArgs ...any) {
	t.Helper()
	if !cond {
		t.Fatalf("expected true %v", msgAndArgs)
	}
}

func txAssertFalse(t testing.TB, cond bool, msgAndArgs ...any) {
	t.Helper()
	if cond {
		t.Fatalf("expected false %v", msgAndArgs)
	}
}

func txAssertZero(t testing.TB, v any, msgAndArgs ...any) {
	t.Helper()
	rv := reflect.ValueOf(v)
	if rv.IsValid() && !rv.IsZero() {
		t.Fatalf("expected zero value, got %#v %v", v, msgAndArgs)
	}
}

func txAssertEmpty(t testing.TB, s string, msgAndArgs ...any) {
	t.Helper()
	if s != "" {
		t.Fatalf("expected empty string, got %q %v", s, msgAndArgs)
	}
}

func txAssertContains(t testing.TB, s, sub string, msgAndArgs ...any) {
	t.Helper()
	if !strings.Contains(s, sub) {
		t.Fatalf("expected %q to contain %q %v", s, sub, msgAndArgs)
	}
}

func txAssertNoFileExists(t testing.TB, p string, msgAndArgs ...any) {
	t.Helper()
	if _, err := os.Stat(p); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected %q not to exist (stat err=%v) %v", p, err, msgAndArgs)
	}
}

func txAssertPanicsWithValue(t testing.TB, want any, fn func(), msgAndArgs ...any) {
	t.Helper()
	didPanic := true
	var got any
	func() {
		defer func() {
			if didPanic {
				got = recover()
			}
		}()
		fn()
		didPanic = false
	}()
	if !didPanic {
		t.Fatalf("expected panic %#v, but function returned normally %v", want, msgAndArgs)
	}
	if !reflect.DeepEqual(want, got) {
		t.Fatalf("panic value = %#v, want %#v %v", got, want, msgAndArgs)
	}
}

func TestTransactionCallbackChildContextAndStreamErrorCancelRelease(t *testing.T) {
	// 1. Callback receives child txCtx that is canceled as soon as Transaction exits.
	c, merges, deletes := newTxRoundTripTestClient(func(r *http.Request) (*http.Response, error) {
		return nil, errors.New("unexpected")
	})
	var capturedCbCtx context.Context
	_, err := c.Transaction(context.Background(), TransactionOptions{}, func(cbCtx context.Context, _ *Client) error {
		capturedCbCtx = cbCtx
		if cbCtx.Err() != nil {
			t.Fatalf("callback context already canceled inside fn: %v", cbCtx.Err())
		}
		return nil
	})
	txAssertNoError(t, err)
	if capturedCbCtx == nil || !errors.Is(capturedCbCtx.Err(), context.Canceled) {
		t.Fatalf("expected callback child context to be canceled after Transaction, got %v", capturedCbCtx.Err())
	}
	txAssertEqual(t, int32(1), merges.Load())
	txAssertZero(t, deletes.Load())

	// 2. Non-EOF terminal read error (io.ErrUnexpectedEOF) releases stream slot without Close().
	cErrStream, mergesErrStream, _ := newTxRoundTripTestClient(func(r *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     make(http.Header),
			Body:       &errOnReadCloser{err: io.ErrUnexpectedEOF},
			Request:    r,
		}, nil
	})
	_, err = cErrStream.Transaction(context.Background(), TransactionOptions{}, func(cbCtx context.Context, tx *Client) error {
		rc, rErr := tx.ReadStream(cbCtx, "/broken.bin")
		if rErr != nil {
			return rErr
		}
		_, rErr = rc.Read(make([]byte, 8))
		if !errors.Is(rErr, io.ErrUnexpectedEOF) {
			t.Fatalf("expected ErrUnexpectedEOF, got %v", rErr)
		}
		return nil
	})
	txAssertNoError(t, err)
	txAssertEqual(t, int32(1), mergesErrStream.Load())

	// 3. Per-read child context cancellation without Read/Close closes underlying body and releases stream slot cleanly.
	var cancelStreamCloses atomic.Int32
	cCancelStream, mergesCancel, _ := newTxRoundTripTestClient(func(r *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     make(http.Header),
			Body:       &closeCountingBody{Reader: strings.NewReader("payload-bytes"), closes: &cancelStreamCloses},
			Request:    r,
		}, nil
	})
	_, err = cCancelStream.Transaction(context.Background(), TransactionOptions{}, func(cbCtx context.Context, tx *Client) error {
		readCtx, cancelRead := context.WithCancel(cbCtx)
		_, rErr := tx.ReadStream(readCtx, "/cancel.bin")
		if rErr != nil {
			cancelRead()
			return rErr
		}
		cancelRead()
		deadline := time.Now().Add(time.Second)
		for time.Now().Before(deadline) {
			tx.txGate.mu.Lock()
			rem := tx.txGate.inflight
			tx.txGate.mu.Unlock()
			if rem == 0 {
				break
			}
			time.Sleep(time.Millisecond)
		}
		txAssertEqual(t, int32(1), cancelStreamCloses.Load())
		return nil
	})
	txAssertNoError(t, err)
	txAssertEqual(t, int32(1), mergesCancel.Load())

	// 4. ReadStreamRange 200 fallback (LimitReader slice) drained to EOF without Close() releases inner + outer slots.
	cRangeSlice, mergesSlice, _ := newTxRoundTripTestClient(func(r *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     make(http.Header),
			Body:       io.NopCloser(strings.NewReader("0123456789abcdef")),
			Request:    r,
		}, nil
	})
	_, err = cRangeSlice.Transaction(context.Background(), TransactionOptions{}, func(cbCtx context.Context, tx *Client) error {
		rc, rErr := tx.ReadStreamRange(cbCtx, "/slice.bin", 2, 4)
		if rErr != nil {
			return rErr
		}
		got, rErr := io.ReadAll(rc)
		if rErr != nil {
			return rErr
		}
		txAssertEqual(t, "2345", string(got))
		return nil
	})
	txAssertNoError(t, err)
	txAssertEqual(t, int32(1), mergesSlice.Load())
}

func TestTransactionConcurrentCompleteKeepsWriterPending(t *testing.T) {
	c, merges, deletes := newTxRoundTripTestClient(func(r *http.Request) (*http.Response, error) {
		return nil, errors.New("unexpected")
	})
	var sw *StreamWriter
	waitDone := make(chan error, 1)
	_, err := c.Transaction(context.Background(), TransactionOptions{}, func(cbCtx context.Context, tx *Client) error {
		sw = tx.NewStreamWriter(cbCtx, "/pending.bin", 8)
		sw.started = true
		sw.plan = &uploadPlanV2{UploadID: "u-pending"}
		sw.inflight.Add(1)
		go func() {
			waitDone <- sw.Complete(cbCtx, 0, nil)
		}()
		deadline := time.Now().Add(time.Second)
		for time.Now().Before(deadline) {
			sw.mu.Lock()
			closing := sw.closing
			sw.mu.Unlock()
			if closing {
				break
			}
			time.Sleep(time.Millisecond)
		}
		if dupErr := sw.Complete(cbCtx, 0, nil); dupErr == nil {
			t.Fatal("expected concurrent second Complete to fail")
		}
		return nil
	})
	sw.inflight.Done()
	<-waitDone

	txAssertErrorIs(t, err, ErrTransactionPendingIO)
	txAssertZero(t, merges.Load())
	txAssertEqual(t, int32(1), deletes.Load())

	// Happy-path end-to-end StreamWriter (WritePart returns before background presign/PUT runs -> Complete -> Merge).
	writePartReturned := make(chan struct{})
	var putParts atomic.Int32
	var completeHits atomic.Int32
	cHappy, happyMerges, happyDeletes := newTxRoundTripTestClient(func(r *http.Request) (*http.Response, error) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/views/"+testTxLayerID+"/v2/uploads/initiate":
			return &http.Response{
				StatusCode: http.StatusAccepted,
				Header:     make(http.Header),
				Body:       io.NopCloser(strings.NewReader(`{"upload_id":"u-happy","key":"k-happy","part_size":4,"total_parts":2}`)),
				Request:    r,
			}, nil
		case r.Method == http.MethodPost && r.URL.Path == "/v1/views/"+testTxLayerID+"/v2/uploads/u-happy/presign":
			<-writePartReturned
			var body struct {
				PartNumber int `json:"part_number"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     make(http.Header),
				Body:       io.NopCloser(strings.NewReader(fmt.Sprintf(`{"number":%d,"url":"https://s3.invalid/part-%d"}`, body.PartNumber, body.PartNumber))),
				Request:    r,
			}, nil
		case r.Method == http.MethodPut && r.URL.Host == "s3.invalid":
			_, _ = io.ReadAll(r.Body)
			putParts.Add(1)
			hdr := make(http.Header)
			hdr.Set("ETag", fmt.Sprintf(`"etag-%s"`, r.URL.Path))
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     hdr,
				Body:       io.NopCloser(strings.NewReader("")),
				Request:    r,
			}, nil
		case r.Method == http.MethodPost && r.URL.Path == "/v1/views/"+testTxLayerID+"/v2/uploads/u-happy/complete":
			completeHits.Add(1)
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     make(http.Header),
				Body:       io.NopCloser(strings.NewReader(`{"status":"completed"}`)),
				Request:    r,
			}, nil
		default:
			return nil, fmt.Errorf("unexpected request: %s %s", r.Method, r.URL.String())
		}
	})

	_, err = cHappy.Transaction(context.Background(), TransactionOptions{}, func(cbCtx context.Context, tx *Client) error {
		w := tx.NewStreamWriter(cbCtx, "/stream-ok.bin", 8)
		if wErr := w.WritePart(cbCtx, 1, []byte("abcd")); wErr != nil {
			return wErr
		}
		close(writePartReturned)
		return w.Complete(cbCtx, 2, []byte("efgh"))
	})
	txAssertNoError(t, err)
	txAssertEqual(t, int32(2), putParts.Load())
	txAssertEqual(t, int32(1), completeHits.Load())
	txAssertEqual(t, int32(1), happyMerges.Load())
	txAssertZero(t, happyDeletes.Load())
}

func TestTransactionDirectAdminAndWatchGuards(t *testing.T) {
	var unexpectedHits atomic.Int32
	c, merges, _ := newTxRoundTripTestClient(func(r *http.Request) (*http.Response, error) {
		unexpectedHits.Add(1)
		return nil, errors.New("unexpected network call")
	})

	var escapedTx *Client
	_, err := c.Transaction(context.Background(), TransactionOptions{}, func(cbCtx context.Context, tx *Client) error {
		escapedTx = tx
		_, aErr := tx.AdminGetTenantEmbeddingConfig(cbCtx, AdminTenantEmbeddingConfigGetRequest{TenantID: "t1"})
		txAssertErrorIs(t, aErr, ErrUnsupportedInLayerView)
		_, aErr = tx.AdminSetTenantEmbeddingConfig(cbCtx, AdminTenantEmbeddingConfigSetRequest{TenantID: "t1"})
		txAssertErrorIs(t, aErr, ErrUnsupportedInLayerView)
		_, aErr = tx.AdminGenerateToken(cbCtx, AdminGenerateTokenRequest{TenantID: "t1"})
		txAssertErrorIs(t, aErr, ErrUnsupportedInLayerView)

		var watchErr error
		tx.WatchEventsWithLifecycle(cbCtx, "actor", func(*ChangeEvent, *ResetEvent) {}, EventLifecycle{
			OnDisconnected: func(e error) { watchErr = e },
		})
		txAssertErrorIs(t, watchErr, ErrUnsupportedInLayerView)
		return nil
	})
	txAssertNoError(t, err)
	txAssertEqual(t, int32(1), merges.Load())
	txAssertZero(t, unexpectedHits.Load())

	_, err = escapedTx.AdminGetTenantEmbeddingConfig(context.Background(), AdminTenantEmbeddingConfigGetRequest{TenantID: "t1"})
	txAssertErrorIs(t, err, ErrTransactionClosed)
	_, err = escapedTx.AdminSetTenantEmbeddingConfig(context.Background(), AdminTenantEmbeddingConfigSetRequest{TenantID: "t1"})
	txAssertErrorIs(t, err, ErrTransactionClosed)
	_, err = escapedTx.AdminGenerateToken(context.Background(), AdminGenerateTokenRequest{TenantID: "t1"})
	txAssertErrorIs(t, err, ErrTransactionClosed)
	_, err = escapedTx.ReadObjectRange(context.Background(), nil, 0, 4)
	txAssertErrorIs(t, err, ErrTransactionClosed)
	_, err = escapedTx.FetchExtentBlockRange(context.Background(), "", 0, 4)
	txAssertErrorIs(t, err, ErrTransactionClosed)

	var postSealWatchErr error
	escapedTx.WatchEventsWithLifecycle(context.Background(), "actor", func(*ChangeEvent, *ResetEvent) {}, EventLifecycle{
		OnDisconnected: func(e error) { postSealWatchErr = e },
	})
	txAssertErrorIs(t, postSealWatchErr, ErrTransactionClosed)
	txAssertZero(t, unexpectedHits.Load())
}

type errOnReadCloser struct {
	err error
}

func (e *errOnReadCloser) Read([]byte) (int, error) { return 0, e.err }
func (e *errOnReadCloser) Close() error             { return nil }

type closeCountingBody struct {
	io.Reader
	closes *atomic.Int32
}

func (c *closeCountingBody) Close() error {
	c.closes.Add(1)
	return nil
}

type txRoundTripFunc func(*http.Request) (*http.Response, error)

func (f txRoundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func newTxRoundTripTestClient(handleFS func(*http.Request) (*http.Response, error)) (*Client, *atomic.Int32, *atomic.Int32) {
	var merges, deletes atomic.Int32
	c := New("https://sdk.invalid", "k")
	c.httpClient = &http.Client{
		Transport: txRoundTripFunc(func(r *http.Request) (*http.Response, error) {
			switch {
			case r.Method == http.MethodPost && r.URL.Path == "/v1/layers":
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     make(http.Header),
					Body:       io.NopCloser(strings.NewReader(fmt.Sprintf(`{"layer_id":%q,"state":"active"}`, testTxLayerID))),
					Request:    r,
				}, nil
			case r.Method == http.MethodPost && r.URL.Path == "/v1/layers/"+testTxLayerID+"/merge":
				merges.Add(1)
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     make(http.Header),
					Body:       io.NopCloser(strings.NewReader(fmt.Sprintf(`{"layer_id":%q,"status":"merged","applied_paths":0}`, testTxLayerID))),
					Request:    r,
				}, nil
			case r.Method == http.MethodDelete && r.URL.Path == "/v1/layers/"+testTxLayerID:
				deletes.Add(1)
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     make(http.Header),
					Body:       io.NopCloser(strings.NewReader(fmt.Sprintf(`{"layer_id":%q,"status":"deleted"}`, testTxLayerID))),
					Request:    r,
				}, nil
			default:
				return handleFS(r)
			}
		}),
	}
	return c, &merges, &deletes
}
