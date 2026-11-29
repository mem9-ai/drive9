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
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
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
			require.NoError(t, json.NewDecoder(r.Body).Decode(&gotCreate))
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
		require.NoError(t, tx.MkdirCtx(ctx, "/workspace/out", 0o755))
		require.NoError(t, tx.WriteCtx(ctx, "/workspace/out/draft.txt", []byte("atomic-payload")))
		require.NoError(t, tx.RenameCtx(ctx, "/workspace/out/draft.txt", "/workspace/out/final.txt"))
		require.NoError(t, tx.DeleteCtx(ctx, "/workspace/existing.txt"))

		// Staged read sees own mutations before MergeLayer.
		gotStaged, err := tx.ReadCtx(ctx, "/workspace/out/final.txt")
		require.NoError(t, err)
		require.Equal(t, []byte("atomic-payload"), gotStaged)

		// Concurrent main read still sees pre-transaction state before MergeLayer.
		gotMainBefore, err := c.ReadCtx(ctx, "/workspace/existing.txt")
		require.NoError(t, err)
		require.Equal(t, []byte("v1"), gotMainBefore)
		_, err = c.ReadCtx(ctx, "/workspace/out/final.txt")
		require.True(t, IsNotFound(err))
		return nil
	})
	require.NoError(t, err)
	require.True(t, merged)
	require.Equal(t, DefaultTransactionTTLSeconds, gotCreate.TTLSeconds)
	require.Equal(t, "/workspace", gotCreate.BaseRootPath)
	require.Equal(t, testTxLayerID, res.LayerID)
	require.Equal(t, "merged", res.Status)
	require.Equal(t, 3, res.AppliedPaths)
	require.Zero(t, deleteCalls.Load())

	gotMainAfter, err := c.ReadCtx(ctx, "/workspace/out/final.txt")
	require.NoError(t, err)
	require.Equal(t, []byte("atomic-payload"), gotMainAfter)
	_, err = c.ReadCtx(ctx, "/workspace/existing.txt")
	require.True(t, IsNotFound(err))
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
	require.ErrorIs(t, err, ErrInvalidViewRequest)

	//nolint:staticcheck // SA1012: intentionally testing nil context guard
	_, err = c.Transaction(nil, TransactionOptions{}, func(context.Context, *Client) error { return nil })
	require.ErrorIs(t, err, ErrInvalidViewRequest)

	_, err = c.Transaction(ctx, TransactionOptions{}, nil)
	require.ErrorIs(t, err, ErrInvalidViewRequest)

	viewClient, err := c.WithView(ViewBinding{LayerID: testTxLayerID})
	require.NoError(t, err)
	_, err = viewClient.Transaction(ctx, TransactionOptions{}, func(context.Context, *Client) error { return nil })
	require.ErrorIs(t, err, ErrNestedTransactionUnsupported)

	for _, badTTL := range []int64{-1, -100, MaxTransactionTTLSeconds + 1} {
		_, err = c.Transaction(ctx, TransactionOptions{TTLSeconds: badTTL}, func(context.Context, *Client) error { return nil })
		require.ErrorIs(t, err, ErrInvalidViewRequest)
	}

	for _, badTimeout := range []time.Duration{-time.Second, MaxTransactionCleanupTimeout + time.Millisecond} {
		_, err = c.Transaction(ctx, TransactionOptions{CleanupTimeout: badTimeout}, func(context.Context, *Client) error { return nil })
		require.ErrorIs(t, err, ErrInvalidViewRequest)
	}

	badOriginClient := New("ftp://example.com", "k")
	_, err = badOriginClient.Transaction(ctx, TransactionOptions{}, func(context.Context, *Client) error { return nil })
	require.ErrorIs(t, err, ErrInvalidViewRequest)

	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	_, err = c.Transaction(canceledCtx, TransactionOptions{}, func(context.Context, *Client) error { return nil })
	require.ErrorIs(t, err, context.Canceled)

	require.Zero(t, hits.Load(), "Phase 1 validation failures must perform zero HTTP calls")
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
		require.Error(t, err)
		require.False(t, IsTransactionAborted(err))
		require.False(t, IsTransactionOutcomeUnknown(err))
		require.False(t, called)
		require.Zero(t, targetHits.Load())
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
		require.ErrorAs(t, err, &se)
		require.Equal(t, http.StatusServiceUnavailable, se.StatusCode)
		require.Equal(t, "LAYER_CREATE_DISABLED", se.Code)
		require.False(t, IsTransactionAborted(err))
		require.False(t, IsTransactionOutcomeUnknown(err))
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
		require.Error(t, err)
		require.False(t, IsTransactionAborted(err))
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

		require.True(t, IsTransactionAborted(err))
		require.ErrorIs(t, err, ErrTransactionPendingIO)
		var aborted *TransactionAbortedError
		require.ErrorAs(t, err, &aborted)
		require.Equal(t, TransactionStageInflight, aborted.Stage)
		require.Equal(t, testTxLayerID, aborted.LayerID)
		require.NoError(t, aborted.CleanupErr)
		require.Zero(t, fsHits.Load(), "WriteStream had not sent any HTTP request yet")
		require.Zero(t, mergeHits.Load(), "MergeLayer must never run when inflight > 0")
		require.EqualValues(t, 1, deleteHits.Load())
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
					require.NoError(t, rErr)
					leakedStream = rc
					return nil
				})
				if leakedStream != nil {
					_ = leakedStream.Close()
				}
				require.ErrorIs(t, err, ErrTransactionPendingIO)
				require.Zero(t, mergeHits.Load())
				require.EqualValues(t, 1, deleteHits.Load())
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
		require.True(t, IsTransactionAborted(err))
		select {
		case <-canceledOnServer:
		case <-time.After(3 * time.Second):
			t.Fatal("server request context was not canceled when transaction exited")
		}
		require.ErrorIs(t, <-writeErrCh, context.Canceled)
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
	require.EqualValues(t, 1, statusHits.Load())

	var escapedTx *Client
	var postSealSW *StreamWriter
	_, err := warmClient.Transaction(ctx, TransactionOptions{}, func(ctx context.Context, tx *Client) error {
		escapedTx = tx
		require.Equal(t, testTxLayerID, tx.ViewBinding().LayerID)
		require.Equal(t, srv.URL, tx.BaseURL())
		require.Equal(t, "secret-key", tx.APIKey())

		_, wErr := tx.WithView(ViewBinding{LayerID: testTxLayerID})
		require.ErrorIs(t, wErr, ErrInvalidViewRequest)
		_, wErr = tx.WithView(ViewBinding{})
		require.ErrorIs(t, wErr, ErrInvalidViewRequest)
		_, wErr = tx.Transaction(ctx, TransactionOptions{}, func(context.Context, *Client) error { return nil })
		require.ErrorIs(t, wErr, ErrNestedTransactionUnsupported)

		_, lErr := tx.CreateLayer(ctx, LayerCreateRequest{TTLSeconds: 60})
		require.ErrorIs(t, lErr, ErrInvalidViewRequest)
		_, lErr = tx.MergeLayer(ctx, testTxLayerID)
		require.ErrorIs(t, lErr, ErrInvalidViewRequest)
		_, lErr = tx.DeleteLayer(ctx, testTxLayerID, false)
		require.ErrorIs(t, lErr, ErrInvalidViewRequest)
		_, lErr = tx.RegisterMountLease(ctx, MountLeaseRequest{MountID: "m1"})
		require.ErrorIs(t, lErr, ErrInvalidViewRequest)

		return nil
	})
	require.NoError(t, err)
	require.Zero(t, fsHits.Load())

	// Post-seal error-returning calls must fail with ErrTransactionClosed and zero network I/O.
	require.ErrorIs(t, escapedTx.Write("/after.txt", []byte("x")), ErrTransactionClosed)
	_, err = escapedTx.Read("/after.txt")
	require.ErrorIs(t, err, ErrTransactionClosed)
	_, err = escapedTx.ReadStream(ctx, "/after.txt")
	require.ErrorIs(t, err, ErrTransactionClosed)
	_, err = escapedTx.ReadStreamRange(ctx, "/after.txt", 0, 0)
	require.ErrorIs(t, err, ErrTransactionClosed)
	_, err = escapedTx.List("/")
	require.ErrorIs(t, err, ErrTransactionClosed)
	require.ErrorIs(t, escapedTx.Delete("/after.txt"), ErrTransactionClosed)
	_, err = escapedTx.GetMigrationCapabilities(ctx)
	require.ErrorIs(t, err, ErrTransactionClosed)

	nonExistentLocal := filepath.Join(t.TempDir(), "must-not-create.bin")
	require.ErrorIs(t, escapedTx.DownloadToFile(ctx, "/remote.bin", nonExistentLocal, 10), ErrTransactionClosed)
	require.NoFileExists(t, nonExistentLocal)

	postSealSW = escapedTx.NewStreamWriter(ctx, "/sw.bin", 10)
	require.ErrorIs(t, postSealSW.WritePart(ctx, 1, []byte("abc")), ErrTransactionClosed)
	require.ErrorIs(t, postSealSW.Complete(ctx, 1, []byte("abc")), ErrTransactionClosed)

	// Post-seal non-error getters on warm client: return cached values, zero network calls.
	escapedTx.Warm(ctx)
	require.EqualValues(t, 32768, escapedTx.SmallFileThreshold(ctx))
	require.EqualValues(t, 10485760, escapedTx.MaxUploadBytes(ctx))
	require.EqualValues(t, 1, statusHits.Load())

	// 2. Cold client: post-seal non-error getters return 0 with zero network calls.
	coldClient := New(srv.URL, "secret-key")
	var coldEscaped *Client
	_, err = coldClient.Transaction(ctx, TransactionOptions{}, func(_ context.Context, tx *Client) error {
		coldEscaped = tx
		return nil
	})
	require.NoError(t, err)
	coldEscaped.Warm(ctx)
	require.Zero(t, coldEscaped.SmallFileThreshold(ctx))
	require.Zero(t, coldEscaped.MaxUploadBytes(ctx))
	require.EqualValues(t, 1, statusHits.Load(), "cold post-seal Warm/SmallFileThreshold/MaxUploadBytes must not fetch /v1/status")
	require.Zero(t, fsHits.Load())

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
			require.ErrorIs(t, txErr, ErrTransactionPendingIO)
			require.Zero(t, raceMergeHits.Load(), "MergeLayer must not run if any concurrent Write beat seal()")
		} else {
			require.EqualValues(t, 1, raceMergeHits.Load())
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
		require.Empty(t, gotForce, "DeleteLayer cleanup must use force=false")
		require.True(t, IsTransactionAborted(err))
		require.ErrorIs(t, err, sentinel)
		require.ErrorIs(t, err, ErrConflict)
		require.Equal(t, testTxLayerID, hookLayerID)
		require.ErrorIs(t, hookCleanupErr, ErrConflict)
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
				require.Equal(t, testTxLayerID, layerID)
				require.Error(t, cErr)
				cleanupHookCalled.Store(true)
			},
		}, func(context.Context, *Client) error {
			cancel()
			return nil
		})
		require.True(t, IsTransactionAborted(err))
		require.False(t, IsTransactionOutcomeUnknown(err))
		require.ErrorIs(t, err, context.Canceled)
		require.Zero(t, mergeHits.Load())
		require.EqualValues(t, 1, deleteHits.Load(), "uncanceled cleanup context must still send DeleteLayer")
		require.True(t, cleanupHookCalled.Load())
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
		require.PanicsWithValue(t, "boom-sentinel", func() {
			_, _ = c.Transaction(context.Background(), TransactionOptions{
				OnCleanupError: func(layerID string, err error) {
					hookLayerID = layerID
					hookErr = err
				},
			}, func(context.Context, *Client) error {
				panic("boom-sentinel")
			})
		})
		require.EqualValues(t, 1, deleteHits.Load())
		require.Equal(t, testTxLayerID, hookLayerID)
		require.Error(t, hookErr)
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
		require.PanicsWithValue(t, originalPanic, func() {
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
		require.True(t, IsTransactionAborted(err))
		var aborted *TransactionAbortedError
		require.ErrorAs(t, err, &aborted)
		require.Equal(t, testTxLayerID, aborted.LayerID)
		require.Equal(t, TransactionStageCallback, aborted.Stage)
		require.ErrorIs(t, err, cbSentinel)
		var se *StatusError
		require.ErrorAs(t, aborted.CleanupErr, &se)
		require.Equal(t, http.StatusInternalServerError, se.StatusCode)
		require.Contains(t, aborted.CleanupErr.Error(), "on_cleanup_error hook panicked: hook failure")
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
				require.ErrorAs(t, err, &aborted)
				if tc.wantClean {
					require.NoError(t, aborted.CleanupErr)
				} else {
					require.Error(t, aborted.CleanupErr)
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

				require.True(t, IsTransactionAborted(err))
				require.False(t, IsTransactionOutcomeUnknown(err))
				require.Equal(t, tc.wantConflict, IsMergeConflict(err))
				var aborted *TransactionAbortedError
				require.ErrorAs(t, err, &aborted)
				require.Equal(t, TransactionStageMerge, aborted.Stage)
				require.Equal(t, tc.wantPreserved, aborted.Preserved)
				require.Equal(t, tc.wantDelete, deleteHits.Load())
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
				require.True(t, IsTransactionOutcomeUnknown(err))
				require.False(t, IsTransactionAborted(err))
				var unknown *TransactionOutcomeUnknownError
				require.ErrorAs(t, err, &unknown)
				require.Equal(t, testTxLayerID, unknown.LayerID)
				require.Error(t, unknown.Unwrap())
				require.EqualValues(t, 1, fnCalls.Load())
				require.EqualValues(t, 1, mergeCalls.Load())
				require.Zero(t, deleteCalls.Load(), "OutcomeUnknown must never call DeleteLayer")
				require.Zero(t, redirCalls.Load(), "MergeLayer must never follow redirects")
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

		require.True(t, IsTransactionOutcomeUnknown(err))
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.EqualValues(t, 1, mergeCalls.Load())
		require.Zero(t, deleteCalls.Load())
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
		require.NoError(t, err)
		require.Equal(t, []byte("ok-body"), got)
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, "merged", res.Status)
}
