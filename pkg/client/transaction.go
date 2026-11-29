package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/mem9-ai/drive9/pkg/viewprotocol"
)

const (
	// DefaultTransactionTTLSeconds is the default server lease (5m) applied to
	// staging Layers created by Client.Transaction when TTLSeconds is 0.
	DefaultTransactionTTLSeconds int64 = 300
	// MaxTransactionTTLSeconds bounds TransactionOptions.TTLSeconds (1h) so a
	// managed transaction never pins a main snapshot indefinitely.
	MaxTransactionTTLSeconds int64 = 3600

	defaultTransactionCleanupTimeout = 15 * time.Second
	maxTransactionControlBodyBytes   = 1 << 20
)

var (
	// ErrNestedTransactionUnsupported is returned when Transaction is called on
	// a view-bound Client.
	ErrNestedTransactionUnsupported = errors.New("nested layer transactions are not supported; call Transaction on a main-bound client")
	// ErrTransactionClosed is returned when a Tx method is called after its
	// Transaction callback has returned.
	ErrTransactionClosed = errors.New("transaction is closed")
	// ErrTransactionPendingIO is returned when the Transaction callback returns
	// nil while one or more Tx operations are still in flight.
	ErrTransactionPendingIO = errors.New("transaction callback returned with in-flight operations on tx")
)

// TransactionOptions configures optional Layer metadata and lease duration for
// Client.TransactionWithOptions.
type TransactionOptions struct {
	BaseRootPath string
	Name         string
	Tags         map[string]string
	ActorID      string
	TTLSeconds   int64 // 0 defaults to DefaultTransactionTTLSeconds (300); valid range is 1..3600
}

// TransactionOutcomeUnknownError reports that MergeLayer was sent to the server
// and failed with an ambiguous transport, timeout, redirect, 5xx, or malformed
// response outcome. The staged changes may or may not have published to main;
// callers must reconcile state before retrying non-idempotent work.
type TransactionOutcomeUnknownError struct {
	LayerID string
	Cause   error
}

func (e *TransactionOutcomeUnknownError) Error() string {
	if e == nil {
		return "<nil>"
	}
	return fmt.Sprintf("transaction %s commit outcome unknown: %v", e.LayerID, e.Cause)
}

func (e *TransactionOutcomeUnknownError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// IsTransactionOutcomeUnknown reports whether err wraps a TransactionOutcomeUnknownError.
func IsTransactionOutcomeUnknown(err error) bool {
	var target *TransactionOutcomeUnknownError
	return errors.As(err, &target)
}

// IsMergeConflict reports whether err wraps an HTTP 409 MERGE_CONFLICT StatusError.
func IsMergeConflict(err error) bool {
	var se *StatusError
	return errors.As(err, &se) && se.StatusCode == http.StatusConflict && se.Code == "MERGE_CONFLICT"
}

// Tx provides isolated file and directory operations inside Client.Transaction.
// Staged mutations become visible on main together when the callback returns nil,
// or are discarded when the callback returns an error or panics.
type Tx struct {
	client   *Client
	layerID  string
	ctx      context.Context
	cancel   context.CancelFunc
	mu       sync.Mutex
	inflight int
	closed   bool
}

// LayerID returns the server-assigned staging Layer ID for diagnostics.
func (tx *Tx) LayerID() string {
	if tx == nil {
		return ""
	}
	return tx.layerID
}

func (tx *Tx) enterOp(callCtx context.Context) (context.Context, func(), error) {
	if tx == nil {
		return nil, nil, ErrTransactionClosed
	}
	if callCtx == nil {
		return nil, nil, fmt.Errorf("%w: nil context", ErrInvalidViewRequest)
	}
	tx.mu.Lock()
	if tx.closed {
		tx.mu.Unlock()
		return nil, nil, ErrTransactionClosed
	}
	if err := callCtx.Err(); err != nil {
		tx.mu.Unlock()
		return nil, nil, err
	}
	if err := tx.ctx.Err(); err != nil {
		tx.mu.Unlock()
		return nil, nil, err
	}
	tx.inflight++
	tx.mu.Unlock()

	opCtx, cancelOp := context.WithCancel(callCtx)
	stopLink := context.AfterFunc(tx.ctx, cancelOp)
	var once sync.Once
	done := func() {
		once.Do(func() {
			stopLink()
			cancelOp()
			tx.mu.Lock()
			tx.inflight--
			tx.mu.Unlock()
		})
	}
	return opCtx, done, nil
}

func (tx *Tx) seal() int {
	tx.mu.Lock()
	tx.closed = true
	pending := tx.inflight
	tx.mu.Unlock()
	tx.cancel()
	return pending
}

func withTxOp[T any](tx *Tx, ctx context.Context, fn func(context.Context) (T, error)) (T, error) {
	var zero T
	opCtx, done, err := tx.enterOp(ctx)
	if err != nil {
		return zero, err
	}
	defer done()
	return fn(opCtx)
}

func execTxOp(tx *Tx, ctx context.Context, fn func(context.Context) error) error {
	opCtx, done, err := tx.enterOp(ctx)
	if err != nil {
		return err
	}
	defer done()
	return fn(opCtx)
}

func (tx *Tx) Read(ctx context.Context, path string) ([]byte, error) {
	return withTxOp(tx, ctx, func(opCtx context.Context) ([]byte, error) { return tx.client.ReadCtx(opCtx, path) })
}

func (tx *Tx) ReadAt(ctx context.Context, path string, offset, length int64) ([]byte, error) {
	return withTxOp(tx, ctx, func(opCtx context.Context) ([]byte, error) {
		return tx.client.ReadAtCtx(opCtx, path, offset, length)
	})
}

func (tx *Tx) Write(ctx context.Context, path string, data []byte) error {
	return execTxOp(tx, ctx, func(opCtx context.Context) error { return tx.client.WriteCtx(opCtx, path, data) })
}

func (tx *Tx) WriteConditional(ctx context.Context, path string, data []byte, expectedRevision int64) (int64, error) {
	return withTxOp(tx, ctx, func(opCtx context.Context) (int64, error) {
		return tx.client.WriteCtxConditionalWithRevision(opCtx, path, data, expectedRevision)
	})
}

func (tx *Tx) WriteWithTags(ctx context.Context, path string, data []byte, expectedRevision int64, tags map[string]string) error {
	return execTxOp(tx, ctx, func(opCtx context.Context) error {
		return tx.client.WriteCtxConditionalWithTags(opCtx, path, data, expectedRevision, tags)
	})
}

func (tx *Tx) CreateFile(ctx context.Context, path string) (int64, error) {
	return withTxOp(tx, ctx, func(opCtx context.Context) (int64, error) { return tx.client.CreateFileCtx(opCtx, path) })
}

func (tx *Tx) Stat(ctx context.Context, path string) (*StatResult, error) {
	return withTxOp(tx, ctx, func(opCtx context.Context) (*StatResult, error) { return tx.client.StatCtx(opCtx, path) })
}

func (tx *Tx) StatMetadata(ctx context.Context, path string) (*StatMetadataResult, error) {
	return withTxOp(tx, ctx, func(opCtx context.Context) (*StatMetadataResult, error) {
		return tx.client.StatMetadataCtx(opCtx, path)
	})
}

func (tx *Tx) List(ctx context.Context, path string) ([]FileInfo, error) {
	return withTxOp(tx, ctx, func(opCtx context.Context) ([]FileInfo, error) { return tx.client.ListCtx(opCtx, path) })
}

func (tx *Tx) Mkdir(ctx context.Context, path string) error {
	return tx.MkdirMode(ctx, path, 0o755)
}

func (tx *Tx) MkdirMode(ctx context.Context, path string, mode uint32) error {
	return execTxOp(tx, ctx, func(opCtx context.Context) error { return tx.client.MkdirCtx(opCtx, path, mode) })
}

func (tx *Tx) Rename(ctx context.Context, oldPath, newPath string) error {
	return execTxOp(tx, ctx, func(opCtx context.Context) error { return tx.client.RenameCtx(opCtx, oldPath, newPath) })
}

func (tx *Tx) Copy(ctx context.Context, srcPath, dstPath string) error {
	return execTxOp(tx, ctx, func(opCtx context.Context) error { return tx.client.CopyCtx(opCtx, srcPath, dstPath) })
}

func (tx *Tx) Symlink(ctx context.Context, target, linkPath string) error {
	return execTxOp(tx, ctx, func(opCtx context.Context) error { return tx.client.SymlinkCtx(opCtx, target, linkPath) })
}

func (tx *Tx) Hardlink(ctx context.Context, srcPath, dstPath string) error {
	return execTxOp(tx, ctx, func(opCtx context.Context) error { return tx.client.HardlinkCtx(opCtx, srcPath, dstPath) })
}

func (tx *Tx) Chmod(ctx context.Context, path string, mode uint32) error {
	return execTxOp(tx, ctx, func(opCtx context.Context) error { return tx.client.ChmodCtx(opCtx, path, mode) })
}

func (tx *Tx) Delete(ctx context.Context, path string) error {
	return execTxOp(tx, ctx, func(opCtx context.Context) error { return tx.client.DeleteCtx(opCtx, path) })
}

func (tx *Tx) DeleteFile(ctx context.Context, path string) error {
	return execTxOp(tx, ctx, func(opCtx context.Context) error { return tx.client.DeleteFileCtx(opCtx, path) })
}

func (tx *Tx) DeleteDir(ctx context.Context, path string) error {
	return execTxOp(tx, ctx, func(opCtx context.Context) error { return tx.client.DeleteDirCtx(opCtx, path) })
}

func (tx *Tx) RemoveAll(ctx context.Context, path string) error {
	return execTxOp(tx, ctx, func(opCtx context.Context) error { return tx.client.RemoveAllCtx(opCtx, path) })
}

func (tx *Tx) BatchStat(ctx context.Context, paths []string) ([]BatchStatResult, error) {
	return withTxOp(tx, ctx, func(opCtx context.Context) ([]BatchStatResult, error) {
		return tx.client.BatchStatCtx(opCtx, paths)
	})
}

func (tx *Tx) BatchReadSmall(ctx context.Context, paths []string, maxBytes int64) ([]BatchReadSmallResult, error) {
	return withTxOp(tx, ctx, func(opCtx context.Context) ([]BatchReadSmallResult, error) {
		return tx.client.BatchReadSmallCtx(opCtx, paths, maxBytes)
	})
}

// BatchWrite writes up to MaxLayerViewBatchWriteItems small files in one call.
// Per-item failures are reported on each BatchWriteResult; check r.OK() and
// return an error from fn if all-or-nothing batch semantics are required.
func (tx *Tx) BatchWrite(ctx context.Context, items []BatchWriteItem) ([]BatchWriteResult, error) {
	return withTxOp(tx, ctx, func(opCtx context.Context) ([]BatchWriteResult, error) {
		return tx.client.BatchWriteCtx(opCtx, items)
	})
}

// Transaction stages file and directory changes on an isolated view and
// publishes them together to main when fn returns nil. Requires Layer creation
// to be enabled on the server (DRIVE9_ENABLE_LAYER_CREATE=true; otherwise fails
// before running fn with 503 LAYER_CREATE_DISABLED).
//
// Transaction checks write-set conflicts on modified paths and required parent
// directories (IsMergeConflict); it is not a serializable database transaction
// and does not roll back external side effects or writes made on an outer
// main-bound Client. Avoid holding a Transaction open across slow external
// calls.
//
// When fn returns an error, leaves operations in flight, or fails with a
// definite pre-commit rejection, staged changes are discarded via DeleteLayer
// and any cleanup failure is joined via errors.Join. When fn panics,
// DeleteLayer runs best-effort (bounded on the server by TTLSeconds if cleanup
// also fails) so the original panic unwinds unaltered. Use
// IsTransactionOutcomeUnknown to detect ambiguous commit failures that must not
// be retried blindly.
func (c *Client) Transaction(ctx context.Context, fn func(ctx context.Context, tx *Tx) error) error {
	return c.TransactionWithOptions(ctx, TransactionOptions{}, fn)
}

// TransactionWithOptions runs Transaction with custom Layer metadata or TTLSeconds.
func (c *Client) TransactionWithOptions(
	ctx context.Context,
	opts TransactionOptions,
	fn func(ctx context.Context, tx *Tx) error,
) error {
	if c == nil {
		return fmt.Errorf("%w: nil client", ErrInvalidViewRequest)
	}
	if ctx == nil {
		return fmt.Errorf("%w: nil context", ErrInvalidViewRequest)
	}
	if fn == nil {
		return fmt.Errorf("%w: nil transaction callback", ErrInvalidViewRequest)
	}
	if c.view.LayerID != "" {
		return ErrNestedTransactionUnsupported
	}
	if _, err := parseCanonicalBaseOrigin(c.baseURL); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidViewRequest, err)
	}

	ttlSeconds := opts.TTLSeconds
	if ttlSeconds == 0 {
		ttlSeconds = DefaultTransactionTTLSeconds
	} else if ttlSeconds < 1 || ttlSeconds > MaxTransactionTTLSeconds {
		return fmt.Errorf("%w: ttl_seconds %d must be between 1 and %d", ErrInvalidViewRequest, opts.TTLSeconds, MaxTransactionTTLSeconds)
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	layer, err := c.createTransactionLayer(ctx, LayerCreateRequest{
		Name:         opts.Name,
		BaseRootPath: opts.BaseRootPath,
		Tags:         opts.Tags,
		ActorID:      opts.ActorID,
		TTLSeconds:   ttlSeconds,
	})
	if err != nil {
		return err
	}

	viewClient, err := c.WithView(ViewBinding{LayerID: layer.LayerID})
	if err != nil {
		return joinCleanupError(err, layer.LayerID, c.cleanupTransactionLayer(layer.LayerID))
	}

	txCtx, txCancel := context.WithCancel(ctx)
	tx := &Tx{
		client:  viewClient,
		layerID: layer.LayerID,
		ctx:     txCtx,
		cancel:  txCancel,
	}

	normalReturn := false
	defer func() {
		if !normalReturn {
			_ = tx.seal()
			_ = c.cleanupTransactionLayer(layer.LayerID)
		}
	}()

	cbErr := fn(txCtx, tx)
	normalReturn = true

	pending := tx.seal()
	if cbErr != nil {
		return joinCleanupError(cbErr, layer.LayerID, c.cleanupTransactionLayer(layer.LayerID))
	}
	if pending > 0 {
		return joinCleanupError(ErrTransactionPendingIO, layer.LayerID, c.cleanupTransactionLayer(layer.LayerID))
	}
	if err := ctx.Err(); err != nil {
		return joinCleanupError(err, layer.LayerID, c.cleanupTransactionLayer(layer.LayerID))
	}

	return c.mergeTransactionLayer(ctx, layer.LayerID)
}

func joinCleanupError(cause error, layerID string, cleanupErr error) error {
	if cleanupErr == nil {
		return cause
	}
	return errors.Join(cause, fmt.Errorf("cleanup layer %s: %w", layerID, cleanupErr))
}

func (c *Client) createTransactionLayer(ctx context.Context, req LayerCreateRequest) (*LayerInfo, error) {
	raw, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	resp, err := c.doControlNoRedirect(ctx, http.MethodPost, "/v1/layers", raw)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		return nil, fmt.Errorf("create layer: unexpected HTTP redirect %d", resp.StatusCode)
	}
	if resp.StatusCode != http.StatusOK {
		if resp.StatusCode >= 400 {
			body, readErr := readBoundedControlBody(resp.Body)
			if readErr != nil {
				return nil, &StatusError{StatusCode: resp.StatusCode, Message: fmt.Sprintf("HTTP %d (body read error: %v)", resp.StatusCode, readErr)}
			}
			return nil, statusErrorFromBytes(resp.StatusCode, body)
		}
		return nil, fmt.Errorf("create layer: unexpected HTTP status %d", resp.StatusCode)
	}
	body, err := readBoundedControlBody(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("create layer: %w", err)
	}
	var out LayerInfo
	if err := decodeSingleJSONBytes(body, &out); err != nil {
		return nil, fmt.Errorf("create layer decode: %w", err)
	}
	if err := viewprotocol.ValidateLayerID(out.LayerID); err != nil {
		return nil, fmt.Errorf("create layer returned invalid layer_id: %w", err)
	}
	return &out, nil
}

func (c *Client) mergeTransactionLayer(ctx context.Context, layerID string) error {
	resp, err := c.doControlNoRedirect(ctx, http.MethodPost, "/v1/layers/"+layerID+"/merge", []byte("{}"))
	if err != nil {
		return &TransactionOutcomeUnknownError{LayerID: layerID, Cause: err}
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		return &TransactionOutcomeUnknownError{
			LayerID: layerID,
			Cause:   fmt.Errorf("merge layer: unexpected HTTP redirect %d", resp.StatusCode),
		}
	}

	body, readErr := readBoundedControlBody(resp.Body)
	if resp.StatusCode == http.StatusOK {
		if readErr != nil {
			return &TransactionOutcomeUnknownError{
				LayerID: layerID,
				Cause:   fmt.Errorf("merge layer HTTP 200 body read failed: %w", readErr),
			}
		}
		var wire struct {
			LayerID      *string `json:"layer_id"`
			Status       *string `json:"status"`
			AppliedPaths *int    `json:"applied_paths"`
		}
		if err := decodeSingleJSONBytes(body, &wire); err != nil {
			return &TransactionOutcomeUnknownError{
				LayerID: layerID,
				Cause:   fmt.Errorf("merge layer HTTP 200 invalid JSON: %w", err),
			}
		}
		if wire.LayerID == nil || *wire.LayerID != layerID ||
			wire.Status == nil || *wire.Status != "merged" ||
			wire.AppliedPaths == nil || *wire.AppliedPaths < 0 {
			return &TransactionOutcomeUnknownError{
				LayerID: layerID,
				Cause:   fmt.Errorf("merge layer HTTP 200 unexpected payload: %s", string(body)),
			}
		}
		return nil
	}

	if readErr != nil {
		if isUnconditionalPreCommitStatus(resp.StatusCode) {
			se := &StatusError{StatusCode: resp.StatusCode, Message: fmt.Sprintf("HTTP %d (body read error: %v)", resp.StatusCode, readErr)}
			return joinCleanupError(se, layerID, c.cleanupTransactionLayer(layerID))
		}
		return &TransactionOutcomeUnknownError{
			LayerID: layerID,
			Cause:   fmt.Errorf("merge layer HTTP %d body read failed: %w", resp.StatusCode, readErr),
		}
	}

	se := statusErrorFromBytes(resp.StatusCode, body)
	if isDefiniteMergeAbort(resp.StatusCode, se.Code) {
		return joinCleanupError(se, layerID, c.cleanupTransactionLayer(layerID))
	}

	var cause error = se
	if resp.StatusCode < 400 {
		cause = fmt.Errorf("merge layer: unexpected HTTP status %d", resp.StatusCode)
	}
	return &TransactionOutcomeUnknownError{LayerID: layerID, Cause: cause}
}

func isUnconditionalPreCommitStatus(status int) bool {
	switch status {
	case http.StatusBadRequest,
		http.StatusUnauthorized,
		http.StatusPaymentRequired,
		http.StatusForbidden,
		http.StatusMethodNotAllowed,
		http.StatusConflict,
		http.StatusRequestEntityTooLarge,
		http.StatusUnsupportedMediaType,
		http.StatusUnprocessableEntity,
		http.StatusTooManyRequests:
		return true
	default:
		return false
	}
}

func isDefiniteMergeAbort(status int, code string) bool {
	if isUnconditionalPreCommitStatus(status) {
		return true
	}
	return status == http.StatusNotFound && code == "LAYER_NOT_FOUND"
}

func (c *Client) cleanupTransactionLayer(layerID string) error {
	cleanupCtx, cancel := context.WithTimeout(context.Background(), defaultTransactionCleanupTimeout)
	defer cancel()

	resp, err := c.doControlNoRedirect(cleanupCtx, http.MethodDelete, "/v1/layers/"+layerID, nil)
	if err != nil {
		return fmt.Errorf("delete layer %s: %w", layerID, err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		return fmt.Errorf("delete layer %s: unexpected HTTP redirect %d", layerID, resp.StatusCode)
	}

	body, readErr := readBoundedControlBody(resp.Body)
	if readErr != nil {
		return fmt.Errorf("delete layer %s HTTP %d: %w", layerID, resp.StatusCode, readErr)
	}

	if resp.StatusCode == http.StatusOK {
		var out LayerDeleteResult
		if err := decodeSingleJSONBytes(body, &out); err != nil {
			return fmt.Errorf("delete layer %s decode: %w", layerID, err)
		}
		if out.LayerID != layerID || (out.Status != "deleted" && out.Status != "reaping") {
			return fmt.Errorf("delete layer %s unexpected payload: layer_id=%q status=%q", layerID, out.LayerID, out.Status)
		}
		return nil
	}

	se := statusErrorFromBytes(resp.StatusCode, body)
	if resp.StatusCode == http.StatusNotFound && se.Code == "LAYER_NOT_FOUND" {
		return nil
	}
	if resp.StatusCode < 400 {
		return fmt.Errorf("delete layer %s: unexpected HTTP status %d", layerID, resp.StatusCode)
	}
	return se
}

func (c *Client) doControlNoRedirect(ctx context.Context, method, endpoint string, rawBody []byte) (*http.Response, error) {
	var body io.Reader
	if rawBody != nil {
		body = bytes.NewReader(rawBody)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+endpoint, body)
	if err != nil {
		return nil, err
	}
	if rawBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	return c.doNoRedirect(req)
}

func readBoundedControlBody(r io.Reader) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(r, maxTransactionControlBodyBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxTransactionControlBodyBytes {
		return nil, fmt.Errorf("control response exceeded %d bytes", maxTransactionControlBodyBytes)
	}
	return data, nil
}

func decodeSingleJSONBytes(raw []byte, dst any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	if err := dec.Decode(dst); err != nil {
		return err
	}
	return requireJSONEOF(dec)
}

func statusErrorFromBytes(statusCode int, raw []byte) *StatusError {
	err := readError(&http.Response{
		StatusCode: statusCode,
		Body:       io.NopCloser(bytes.NewReader(raw)),
	})
	var se *StatusError
	if errors.As(err, &se) {
		return se
	}
	return &StatusError{StatusCode: statusCode, Message: err.Error()}
}
