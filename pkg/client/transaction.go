package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/mem9-ai/drive9/pkg/pathutil"
	"github.com/mem9-ai/drive9/pkg/viewprotocol"
)

const (
	// DefaultTransactionTTLSeconds is the default server lease (5m) applied to
	// staging Layers created by Client.Transaction when TTLSeconds is 0.
	DefaultTransactionTTLSeconds int64 = 300
	// MaxTransactionTTLSeconds bounds TransactionOptions.TTLSeconds (1h) so a
	// managed transaction never pins a main snapshot indefinitely.
	MaxTransactionTTLSeconds int64 = 3600
	// MaxLayerBaseRootBytes bounds canonicalized TransactionOptions.BaseRootPath.
	MaxLayerBaseRootBytes = 512

	defaultTransactionCleanupTimeout = 15 * time.Second
	maxTransactionControlBodyBytes   = 1 << 20
)

var (
	// ErrNestedTransactionUnsupported is returned when Transaction is called on
	// a view-bound Client created via WithView.
	ErrNestedTransactionUnsupported = errors.New("layer transactions require a main-bound client; view-bound clients are not supported")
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
	return hasStatusError(err, func(se *StatusError) bool {
		return se.StatusCode == http.StatusConflict && se.Code == viewprotocol.CodeMergeConflict
	})
}

func hasStatusError(err error, match func(*StatusError) bool) bool {
	if err == nil {
		return false
	}
	if se, ok := err.(*StatusError); ok {
		return se != nil && match(se)
	}
	if multi, ok := err.(interface{ Unwrap() []error }); ok {
		for _, child := range multi.Unwrap() {
			if hasStatusError(child, match) {
				return true
			}
		}
		return false
	}
	if single, ok := err.(interface{ Unwrap() error }); ok {
		return hasStatusError(single.Unwrap(), match)
	}
	return false
}

type txState struct {
	mu       sync.Mutex
	inflight int
	closed   bool
	txErr    func() error
	onCancel func(func()) func() bool
	cancel   context.CancelFunc
}

// Tx provides isolated file and directory operations inside Client.Transaction.
// All Tx operations execute against the staging Layer view, honor the per-call
// ctx alongside the transaction lifecycle, and return ErrTransactionClosed
// after the Transaction callback returns.
type Tx struct {
	client  *Client
	layerID string
	state   *txState
}

// LayerID returns the server-assigned staging Layer ID for diagnostics.
func (tx *Tx) LayerID() string {
	if tx == nil || tx.state == nil {
		return ""
	}
	return tx.layerID
}

func (tx *Tx) enterOp(callCtx context.Context) (context.Context, func(), error) {
	if tx == nil || tx.state == nil || tx.client == nil {
		return nil, nil, ErrTransactionClosed
	}
	if callCtx == nil {
		return nil, nil, fmt.Errorf("%w: nil context", ErrInvalidViewRequest)
	}
	s := tx.state
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, nil, ErrTransactionClosed
	}
	if err := callCtx.Err(); err != nil {
		s.mu.Unlock()
		return nil, nil, err
	}
	if err := s.txErr(); err != nil {
		s.mu.Unlock()
		return nil, nil, err
	}
	s.inflight++
	s.mu.Unlock()

	opCtx, cancelOp := context.WithCancel(callCtx)
	stopLink := s.onCancel(cancelOp)
	var once sync.Once
	done := func() {
		once.Do(func() {
			stopLink()
			cancelOp()
			s.mu.Lock()
			s.inflight--
			s.mu.Unlock()
		})
	}
	return opCtx, done, nil
}

func (tx *Tx) seal() int {
	if tx == nil || tx.state == nil {
		return 0
	}
	s := tx.state
	s.mu.Lock()
	s.closed = true
	pending := s.inflight
	s.mu.Unlock()
	s.cancel()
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

// Read reads the full contents of path from the staging Layer view.
func (tx *Tx) Read(ctx context.Context, path string) ([]byte, error) {
	return withTxOp(tx, ctx, func(opCtx context.Context) ([]byte, error) { return tx.client.ReadCtx(opCtx, path) })
}

// ReadAt reads up to length bytes starting at offset from path in the staging Layer view.
func (tx *Tx) ReadAt(ctx context.Context, path string, offset, length int64) ([]byte, error) {
	return withTxOp(tx, ctx, func(opCtx context.Context) ([]byte, error) {
		return tx.client.ReadAtCtx(opCtx, path, offset, length)
	})
}

// Write stages a full-file write at path in the Layer view.
func (tx *Tx) Write(ctx context.Context, path string, data []byte) error {
	return execTxOp(tx, ctx, func(opCtx context.Context) error { return tx.client.WriteCtx(opCtx, path, data) })
}

// WriteConditional stages a conditional write matching expectedRevision (-1 disables check, 0 requires create) and returns the staged revision.
func (tx *Tx) WriteConditional(ctx context.Context, path string, data []byte, expectedRevision int64) (int64, error) {
	return withTxOp(tx, ctx, func(opCtx context.Context) (int64, error) {
		return tx.client.WriteCtxConditionalWithRevision(opCtx, path, data, expectedRevision)
	})
}

// WriteWithTags stages a conditional write with file metadata tags in the Layer view.
func (tx *Tx) WriteWithTags(ctx context.Context, path string, data []byte, expectedRevision int64, tags map[string]string) error {
	return execTxOp(tx, ctx, func(opCtx context.Context) error {
		return tx.client.WriteCtxConditionalWithTags(opCtx, path, data, expectedRevision, tags)
	})
}

// CreateFile creates a new empty file at path in the Layer view and returns its staged revision.
func (tx *Tx) CreateFile(ctx context.Context, path string) (int64, error) {
	return withTxOp(tx, ctx, func(opCtx context.Context) (int64, error) { return tx.client.CreateFileCtx(opCtx, path) })
}

// Stat returns file or directory metadata for path in the Layer view.
func (tx *Tx) Stat(ctx context.Context, path string) (*StatResult, error) {
	return withTxOp(tx, ctx, func(opCtx context.Context) (*StatResult, error) { return tx.client.StatCtx(opCtx, path) })
}

// StatMetadata returns extended metadata and tags for path in the Layer view.
func (tx *Tx) StatMetadata(ctx context.Context, path string) (*StatMetadataResult, error) {
	return withTxOp(tx, ctx, func(opCtx context.Context) (*StatMetadataResult, error) {
		return tx.client.StatMetadataCtx(opCtx, path)
	})
}

// List returns directory entries under path in the Layer view.
func (tx *Tx) List(ctx context.Context, path string) ([]FileInfo, error) {
	return withTxOp(tx, ctx, func(opCtx context.Context) ([]FileInfo, error) { return tx.client.ListCtx(opCtx, path) })
}

// Mkdir creates a directory at path with mode 0755 in the Layer view.
func (tx *Tx) Mkdir(ctx context.Context, path string) error {
	return tx.MkdirMode(ctx, path, 0o755)
}

// MkdirMode creates a directory at path with explicit mode bits in the Layer view.
func (tx *Tx) MkdirMode(ctx context.Context, path string, mode uint32) error {
	return execTxOp(tx, ctx, func(opCtx context.Context) error { return tx.client.MkdirCtx(opCtx, path, mode) })
}

// Rename moves oldPath to newPath within the Layer view.
func (tx *Tx) Rename(ctx context.Context, oldPath, newPath string) error {
	return execTxOp(tx, ctx, func(opCtx context.Context) error { return tx.client.RenameCtx(opCtx, oldPath, newPath) })
}

// Copy copies srcPath to dstPath within the Layer view.
func (tx *Tx) Copy(ctx context.Context, srcPath, dstPath string) error {
	return execTxOp(tx, ctx, func(opCtx context.Context) error { return tx.client.CopyCtx(opCtx, srcPath, dstPath) })
}

// Symlink stages a symbolic link at linkPath pointing to target in the Layer view.
func (tx *Tx) Symlink(ctx context.Context, target, linkPath string) error {
	return execTxOp(tx, ctx, func(opCtx context.Context) error { return tx.client.SymlinkCtx(opCtx, target, linkPath) })
}

// Hardlink stages a hard link at dstPath referencing srcPath in the Layer view.
func (tx *Tx) Hardlink(ctx context.Context, srcPath, dstPath string) error {
	return execTxOp(tx, ctx, func(opCtx context.Context) error { return tx.client.HardlinkCtx(opCtx, srcPath, dstPath) })
}

// Chmod updates POSIX permission bits on path in the Layer view.
func (tx *Tx) Chmod(ctx context.Context, path string, mode uint32) error {
	return execTxOp(tx, ctx, func(opCtx context.Context) error { return tx.client.ChmodCtx(opCtx, path, mode) })
}

// Delete deletes a file or empty directory at path in the Layer view.
func (tx *Tx) Delete(ctx context.Context, path string) error {
	return execTxOp(tx, ctx, func(opCtx context.Context) error { return tx.client.DeleteCtx(opCtx, path) })
}

// DeleteFile deletes a non-directory entry at path in the Layer view.
func (tx *Tx) DeleteFile(ctx context.Context, path string) error {
	return execTxOp(tx, ctx, func(opCtx context.Context) error { return tx.client.DeleteFileCtx(opCtx, path) })
}

// DeleteDir deletes an empty directory at path in the Layer view.
func (tx *Tx) DeleteDir(ctx context.Context, path string) error {
	return execTxOp(tx, ctx, func(opCtx context.Context) error { return tx.client.DeleteDirCtx(opCtx, path) })
}

// RemoveAll recursively deletes path and all descendants in the Layer view.
func (tx *Tx) RemoveAll(ctx context.Context, path string) error {
	return execTxOp(tx, ctx, func(opCtx context.Context) error { return tx.client.RemoveAllCtx(opCtx, path) })
}

// BatchStat fetches metadata for multiple paths in one Layer view request.
func (tx *Tx) BatchStat(ctx context.Context, paths []string) ([]BatchStatResult, error) {
	return withTxOp(tx, ctx, func(opCtx context.Context) ([]BatchStatResult, error) {
		return tx.client.BatchStatCtx(opCtx, paths)
	})
}

// BatchReadSmall reads multiple small files up to maxBytes each in one Layer view request.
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
// publishes them together to main when fn returns nil.
//
// Transaction checks write-set conflicts on modified paths and required parent
// directories (IsMergeConflict), and rejects transactions exceeding the
// server's single-transaction merge budget before commit (413 MERGE_TOO_LARGE;
// split oversized batches rather than retrying unchanged). It is not a
// serializable database transaction and does not roll back external side
// effects or writes made on an outer main-bound Client. Starting another
// Transaction on an outer main-bound Client inside fn is not part of the outer
// transaction: it creates an independent Layer off main that commits or aborts
// on its own.
//
// TTLSeconds (default 300s, max 3600s) sets the server lease lifetime of the
// staging Layer rather than canceling fn directly; if the Layer expires before
// merge, subsequent Tx operations or MergeLayer fail with 404 LAYER_NOT_FOUND.
// Pass a ctx deadline to enforce a client-side deadline across CreateLayer,
// Tx operations, and MergeLayer, and avoid holding a Transaction open across
// slow external calls.
//
// When fn returns an error, leaves operations in flight, or fails with a
// definite pre-commit rejection, staged changes are discarded via DeleteLayer
// and any cleanup failure is joined via errors.Join. When fn panics,
// DeleteLayer runs best-effort so the original panic unwinds unaltered; if
// cleanup also fails during a panic, or if cancellation or a transport,
// body-read, or decode error prevents reading layer_id from a CreateLayer
// response after the server created the Layer, the Layer is reaped once
// TTLSeconds expires on the server. Use IsTransactionOutcomeUnknown to detect
// ambiguous commit failures that must not be retried blindly.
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
	if err := validateTransactionBaseRootPath(opts.BaseRootPath); err != nil {
		return err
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
	if err := ctx.Err(); err != nil {
		return joinCleanupError(err, layer.LayerID, c.runCleanupTransactionLayer(layer.LayerID))
	}

	viewClient, err := c.WithView(ViewBinding{LayerID: layer.LayerID})
	if err != nil {
		return joinCleanupError(err, layer.LayerID, c.runCleanupTransactionLayer(layer.LayerID))
	}

	txCtx, txCancel := context.WithCancel(ctx)
	tx := &Tx{
		client:  viewClient,
		layerID: layer.LayerID,
		state: &txState{
			txErr:    txCtx.Err,
			onCancel: func(f func()) func() bool { return context.AfterFunc(txCtx, f) },
			cancel:   txCancel,
		},
	}

	normalReturn := false
	defer func() {
		if !normalReturn {
			_ = tx.seal()
			_ = c.runCleanupTransactionLayer(layer.LayerID)
		}
	}()

	cbErr := fn(txCtx, tx)
	normalReturn = true

	pending := tx.seal()
	if cbErr != nil {
		return joinCleanupError(cbErr, layer.LayerID, c.runCleanupTransactionLayer(layer.LayerID))
	}
	if pending > 0 {
		return joinCleanupError(ErrTransactionPendingIO, layer.LayerID, c.runCleanupTransactionLayer(layer.LayerID))
	}
	if err := ctx.Err(); err != nil {
		return joinCleanupError(err, layer.LayerID, c.runCleanupTransactionLayer(layer.LayerID))
	}

	return c.mergeTransactionLayer(ctx, layer.LayerID)
}

// validateTransactionBaseRootPath mirrors tidbcloud/fs CanonicalizeLayerBaseRoot,
// which runs strings.TrimSpace before pathutil.CanonicalizeDir and the 512-byte check.
func validateTransactionBaseRootPath(raw string) error {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "/" {
		return nil
	}
	if err := validateFSPath(trimmed); err != nil {
		return fmt.Errorf("%w: invalid base_root_path: %v", ErrInvalidViewRequest, err)
	}
	dir, err := pathutil.CanonicalizeDir(trimmed)
	if err != nil {
		return fmt.Errorf("%w: invalid base_root_path %q: %v", ErrInvalidViewRequest, raw, err)
	}
	if dir != "/" {
		dir = strings.TrimSuffix(dir, "/")
	}
	if len(dir) > MaxLayerBaseRootBytes {
		return fmt.Errorf("%w: base_root_path exceeds %d bytes", ErrInvalidViewRequest, MaxLayerBaseRootBytes)
	}
	return nil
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
				return nil, attachPacingHeaders(&StatusError{StatusCode: resp.StatusCode, Message: fmt.Sprintf("HTTP %d (body read error: %v)", resp.StatusCode, readErr)}, resp.Header)
			}
			return nil, statusErrorFromBytes(resp.StatusCode, resp.Header, body)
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
		// tidbcloud/fs LayerMergeResult.AppliedPaths has no omitempty and always emits >= 0.
		if wire.LayerID == nil || *wire.LayerID != layerID ||
			wire.Status == nil || *wire.Status != "merged" ||
			wire.AppliedPaths == nil || *wire.AppliedPaths < 0 {
			return &TransactionOutcomeUnknownError{
				LayerID: layerID,
				Cause: fmt.Errorf(
					"merge layer HTTP 200 unexpected payload: layer_id=%s status=%s applied_paths=%s",
					formatOptionalString(wire.LayerID),
					formatOptionalString(wire.Status),
					formatOptionalInt(wire.AppliedPaths),
				),
			}
		}
		return nil
	}

	if readErr != nil {
		if isUnconditionalPreCommitStatus(resp.StatusCode) {
			se := attachPacingHeaders(&StatusError{StatusCode: resp.StatusCode, Message: fmt.Sprintf("HTTP %d (body read error: %v)", resp.StatusCode, readErr)}, resp.Header)
			return joinCleanupError(se, layerID, c.runCleanupTransactionLayer(layerID))
		}
		return &TransactionOutcomeUnknownError{
			LayerID: layerID,
			Cause:   fmt.Errorf("merge layer HTTP %d body read failed: %w", resp.StatusCode, readErr),
		}
	}

	if resp.StatusCode < 400 {
		return &TransactionOutcomeUnknownError{
			LayerID: layerID,
			Cause:   fmt.Errorf("merge layer: unexpected HTTP status %d", resp.StatusCode),
		}
	}

	se := statusErrorFromBytes(resp.StatusCode, resp.Header, body)
	if isDefiniteMergeAbort(resp.StatusCode, se.Code) {
		return joinCleanupError(se, layerID, c.runCleanupTransactionLayer(layerID))
	}

	return &TransactionOutcomeUnknownError{LayerID: layerID, Cause: se}
}

func formatOptionalString(v *string) string {
	if v == nil {
		return "null"
	}
	return fmt.Sprintf("%q", *v)
}

func formatOptionalInt(v *int) string {
	if v == nil {
		return "null"
	}
	return fmt.Sprintf("%d", *v)
}

// isUnconditionalPreCommitStatus encodes the server merge safety contract
// (tidbcloud/fs handleFSLayerMerge + layer_errors.go): POST /v1/layers/{id}/merge
// commits atomically in one transaction, and every status below — including all
// 409 conflict codes and 413 MERGE_TOO_LARGE — rolls back before commit, making
// DeleteLayer safe. Never widen this set to 5xx or 408.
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
	return status == http.StatusNotFound && code == viewprotocol.CodeLayerNotFound
}

func (c *Client) runCleanupTransactionLayer(layerID string) error {
	cleanupCtx, cancel := context.WithTimeout(context.Background(), defaultTransactionCleanupTimeout)
	defer cancel()
	return c.cleanupTransactionLayer(cleanupCtx, layerID)
}

func (c *Client) cleanupTransactionLayer(ctx context.Context, layerID string) error {
	resp, err := c.doControlNoRedirect(ctx, http.MethodDelete, "/v1/layers/"+layerID, nil)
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

	if resp.StatusCode < 400 {
		return fmt.Errorf("delete layer %s: unexpected HTTP status %d", layerID, resp.StatusCode)
	}
	se := statusErrorFromBytes(resp.StatusCode, resp.Header, body)
	if resp.StatusCode == http.StatusNotFound && se.Code == viewprotocol.CodeLayerNotFound {
		return nil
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

// statusErrorFromBytes builds the typed error for a layer-control response whose
// body was already read. The headers travel with it so the pacing contract is
// available on this path too, not only on readError's.
func statusErrorFromBytes(statusCode int, header http.Header, raw []byte) *StatusError {
	err := readError(&http.Response{
		StatusCode: statusCode,
		Header:     header,
		Body:       io.NopCloser(bytes.NewReader(raw)),
	})
	var se *StatusError
	if errors.As(err, &se) {
		return se
	}
	return &StatusError{StatusCode: statusCode, Message: err.Error()}
}
