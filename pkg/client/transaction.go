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
	// DefaultTransactionTTLSeconds is the default crash-safety expiry (5m)
	// applied to Layers created by Client.Transaction when TTLSeconds == 0.
	DefaultTransactionTTLSeconds int64 = 300
	// MaxTransactionTTLSeconds caps TransactionOptions.TTLSeconds (1h) so a
	// managed transaction never holds a multi-hour snapshot pin on main.
	MaxTransactionTTLSeconds int64 = 3600
	// DefaultTransactionCleanupTimeout bounds best-effort DeleteLayer cleanup
	// after an abort or panic when CleanupTimeout == 0.
	DefaultTransactionCleanupTimeout time.Duration = 15 * time.Second
	// MaxTransactionCleanupTimeout caps TransactionOptions.CleanupTimeout.
	MaxTransactionCleanupTimeout time.Duration = 300 * time.Second

	maxTransactionControlBodyBytes int64 = 1 << 20
)

// TransactionStage identifies the lifecycle phase where a managed transaction
// aborted before committing to main.
type TransactionStage string

const (
	TransactionStageCallback TransactionStage = "callback"
	TransactionStageInflight TransactionStage = "inflight"
	TransactionStageMerge    TransactionStage = "merge"
)

var (
	// ErrNestedTransactionUnsupported is returned when Transaction is called on
	// an already view-bound or transaction-scoped Client.
	ErrNestedTransactionUnsupported = errors.New("nested layer transactions are not supported; call Transaction on a main-bound client")
	// ErrTransactionClosed is returned when an operation is attempted on a
	// transaction Client after its callback scope has ended.
	ErrTransactionClosed = errors.New("transaction client is closed")
	// ErrTransactionPendingIO is returned as TransactionAbortedError.Cause when
	// the callback returns nil while background operations, StreamWriters, or
	// unread response streams are still open on tx.
	ErrTransactionPendingIO = errors.New("transaction callback returned with in-flight operations on tx")
	// ErrUnsupportedInLayerView aliases viewprotocol.ErrUnsupportedInLayerView
	// so SDK callers can match unsupported Layer/Transaction routes via errors.Is.
	ErrUnsupportedInLayerView = viewprotocol.ErrUnsupportedInLayerView
)

// TransactionOptions configures a managed atomic multi-file staging + publish
// scope executed via Client.Transaction.
type TransactionOptions struct {
	BaseRootPath   string
	Name           string
	Tags           map[string]string
	ActorID        string
	TTLSeconds     int64                           // 0 => DefaultTransactionTTLSeconds (300); must be in 1..3600
	KeepOnConflict bool                            // preserve Layer (skip DeleteLayer) on 409 MERGE_CONFLICT
	CleanupTimeout time.Duration                   // 0 => 15s; must be in (0, 300s]
	OnCleanupError func(layerID string, err error) // invoked whenever best-effort DeleteLayer fails (including panic path)
}

// TransactionAbortedError reports that a managed Transaction definitely did NOT
// publish its staged Layer to main.
type TransactionAbortedError struct {
	LayerID    string
	Stage      TransactionStage
	Preserved  bool
	Cause      error
	CleanupErr error
}

func (e *TransactionAbortedError) Error() string {
	if e == nil {
		return "<nil>"
	}
	msg := fmt.Sprintf("transaction %s aborted at %s: %v", e.LayerID, e.Stage, e.Cause)
	if e.Preserved {
		msg += " (layer preserved on conflict)"
	}
	if e.CleanupErr != nil {
		msg += fmt.Sprintf(" (cleanup failed: %v)", e.CleanupErr)
	}
	return msg
}

func (e *TransactionAbortedError) Unwrap() []error {
	if e == nil {
		return nil
	}
	if e.CleanupErr != nil {
		return []error{e.Cause, e.CleanupErr}
	}
	if e.Cause != nil {
		return []error{e.Cause}
	}
	return nil
}

// TransactionOutcomeUnknownError reports that MergeLayer was dispatched to the
// server and encountered an ambiguous transport, timeout, redirect, 5xx, or
// malformed response outcome. The Layer may or may not have merged into main.
// Transaction never calls DeleteLayer or retries fn/MergeLayer in this state.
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

// IsTransactionAborted reports whether err wraps a TransactionAbortedError.
func IsTransactionAborted(err error) bool {
	var target *TransactionAbortedError
	return errors.As(err, &target)
}

// IsMergeConflict reports whether err wraps a 409 MERGE_CONFLICT StatusError.
func IsMergeConflict(err error) bool {
	var se *StatusError
	return errors.As(err, &se) && se.StatusCode == http.StatusConflict && se.Code == "MERGE_CONFLICT"
}

// Transaction executes fn once against an isolated, temporary CoW Layer view
// (tx) and publishes all staged mutations to main in one atomic server
// MergeLayer transaction when fn returns nil.
//
// Important runtime properties and trade-offs:
//   - Cost model: Creating and unpinning a Layer locks all 256 main gate shards
//     for the tenant, and while any Layer is active, concurrent main writes pay
//     Sidecar CoW Undo pre-image archiving. Do NOT wrap high-frequency single-file
//     writes or slow external waits (LLM calls, human prompts) inside Transaction;
//     compute payloads first, then stage and publish quickly.
//   - Isolation: Write-Set Snapshot Isolation (NOT Serializable). tx reads a
//     pinned main snapshot overlaid with its own staged writes; MergeLayer
//     validates 3-way dentry/inode predicates on modified paths and required
//     parent directories (409 MERGE_CONFLICT), not on read-only paths.
//   - Supported operations: View-rewritten FS CRUD/metadata/batch/upload/stream/
//     archive operations (within server merge budgets: <= 2,048 paths, <= 48 MiB).
//     Grep, Find, Append, AppendLog, SQL, Exec, WatchEvents, file descriptions,
//     and Vault/Git/Journal/Admin routes fail with ErrUnsupportedInLayerView.
//   - BatchWrite note: BatchWriteCtx returns nil top-level error even when
//     per-item results fail (!r.OK()); check each BatchWriteResult.OK() inside
//     fn and return an error if all-or-nothing batch semantics are required.
//   - Post-failure horizon: TTLSeconds sets a server crash-safety expiry lease
//     (reclaimed asynchronously). CleanupErr == nil confirms the server accepted
//     deletion (or reported 404 LAYER_NOT_FOUND). Under KeepOnConflict or
//     TransactionOutcomeUnknownError, the Layer remains bounded by TTLSeconds.
func (c *Client) Transaction(
	ctx context.Context,
	opts TransactionOptions,
	fn func(ctx context.Context, tx *Client) error,
) (*LayerMergeResult, error) {
	if c == nil {
		return nil, fmt.Errorf("%w: nil client", ErrInvalidViewRequest)
	}
	if ctx == nil {
		return nil, fmt.Errorf("%w: nil context", ErrInvalidViewRequest)
	}
	if fn == nil {
		return nil, fmt.Errorf("%w: nil transaction callback", ErrInvalidViewRequest)
	}
	if c.view.LayerID != "" || c.txGate != nil {
		return nil, ErrNestedTransactionUnsupported
	}
	origin, err := parseCanonicalBaseOrigin(c.baseURL)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidViewRequest, err)
	}

	ttlSeconds := opts.TTLSeconds
	if ttlSeconds == 0 {
		ttlSeconds = DefaultTransactionTTLSeconds
	} else if ttlSeconds < 1 || ttlSeconds > MaxTransactionTTLSeconds {
		return nil, fmt.Errorf("%w: ttl_seconds %d must be between 1 and %d", ErrInvalidViewRequest, opts.TTLSeconds, MaxTransactionTTLSeconds)
	}

	cleanupTimeout := opts.CleanupTimeout
	if cleanupTimeout == 0 {
		cleanupTimeout = DefaultTransactionCleanupTimeout
	} else if cleanupTimeout < 0 || cleanupTimeout > MaxTransactionCleanupTimeout {
		return nil, fmt.Errorf("%w: cleanup timeout %s must be in (0, %s]", ErrInvalidViewRequest, opts.CleanupTimeout, MaxTransactionCleanupTimeout)
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	layer, err := c.createTransactionLayer(ctx, LayerCreateRequest{
		Name:         opts.Name,
		BaseRootPath: opts.BaseRootPath,
		Tags:         opts.Tags,
		ActorID:      opts.ActorID,
		TTLSeconds:   ttlSeconds,
	})
	if err != nil {
		return nil, err
	}

	gate := newTransactionGate(ctx)
	var plainTransport *http.Transport
	if c.httpClient != nil {
		plainTransport, _ = c.httpClient.Transport.(*http.Transport)
	}
	tx := c.cloneShallow()
	tx.view = ViewBinding{LayerID: layer.LayerID}
	tx.baseOrigin = origin
	tx.viewDownload = viewprotocol.NewViewDownloadHTTPClientWithOrigin(c.httpClient, origin, plainTransport)
	tx.txGate = gate

	runCleanup := func() error {
		cErr := c.cleanupTransactionLayer(layer.LayerID, cleanupTimeout)
		if cErr != nil && opts.OnCleanupError != nil {
			var hookErr error
			func() {
				defer func() {
					if hp := recover(); hp != nil {
						hookErr = fmt.Errorf("on_cleanup_error hook panicked: %v", hp)
					}
				}()
				opts.OnCleanupError(layer.LayerID, cErr)
			}()
			if hookErr != nil {
				return errors.Join(cErr, hookErr)
			}
		}
		return cErr
	}

	panicked := true
	var panicVal any
	var cbErr error
	func() {
		defer func() {
			if panicked {
				panicVal = recover()
			}
		}()
		cbErr = fn(gate.txCtx, tx)
		panicked = false
	}()

	if panicked {
		_ = gate.seal()
		_ = runCleanup()
		panic(panicVal)
	}

	if cbErr != nil {
		_ = gate.seal()
		cErr := runCleanup()
		return nil, &TransactionAbortedError{
			LayerID:    layer.LayerID,
			Stage:      TransactionStageCallback,
			Preserved:  false,
			Cause:      cbErr,
			CleanupErr: cErr,
		}
	}

	if rem := gate.seal(); rem > 0 {
		cErr := runCleanup()
		return nil, &TransactionAbortedError{
			LayerID:    layer.LayerID,
			Stage:      TransactionStageInflight,
			Preserved:  false,
			Cause:      ErrTransactionPendingIO,
			CleanupErr: cErr,
		}
	}

	if err := ctx.Err(); err != nil {
		cErr := runCleanup()
		return nil, &TransactionAbortedError{
			LayerID:    layer.LayerID,
			Stage:      TransactionStageMerge,
			Preserved:  false,
			Cause:      err,
			CleanupErr: cErr,
		}
	}

	return c.mergeTransactionLayer(ctx, layer.LayerID, opts.KeepOnConflict, runCleanup)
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
			return nil, readStatusError(resp)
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

func (c *Client) mergeTransactionLayer(
	ctx context.Context,
	layerID string,
	keepOnConflict bool,
	runCleanup func() error,
) (*LayerMergeResult, error) {
	resp, err := c.doControlNoRedirect(ctx, http.MethodPost, "/v1/layers/"+layerID+"/merge", []byte("{}"))
	if err != nil {
		return nil, &TransactionOutcomeUnknownError{LayerID: layerID, Cause: err}
	}
	defer func() { _ = resp.Body.Close() }()

	body, readErr := readBoundedControlBody(resp.Body)
	if resp.StatusCode == http.StatusOK {
		if readErr != nil {
			return nil, &TransactionOutcomeUnknownError{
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
			return nil, &TransactionOutcomeUnknownError{
				LayerID: layerID,
				Cause:   fmt.Errorf("merge layer HTTP 200 invalid JSON: %w", err),
			}
		}
		if wire.LayerID == nil || *wire.LayerID != layerID ||
			wire.Status == nil || *wire.Status != "merged" ||
			wire.AppliedPaths == nil || *wire.AppliedPaths < 0 {
			return nil, &TransactionOutcomeUnknownError{
				LayerID: layerID,
				Cause:   fmt.Errorf("merge layer HTTP 200 unexpected payload: %s", string(body)),
			}
		}
		return &LayerMergeResult{
			LayerID:      *wire.LayerID,
			Status:       *wire.Status,
			AppliedPaths: *wire.AppliedPaths,
		}, nil
	}

	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		return nil, &TransactionOutcomeUnknownError{
			LayerID: layerID,
			Cause:   fmt.Errorf("merge layer: unexpected HTTP redirect %d", resp.StatusCode),
		}
	}

	if readErr != nil {
		// Truncated/unreadable error body: only statuses that are unconditionally
		// pre-commit definite rejections without inspecting body.code stay in Bucket B.
		if isUnconditionalPreCommitStatus(resp.StatusCode) {
			se := &StatusError{StatusCode: resp.StatusCode, Message: fmt.Sprintf("HTTP %d (body read error: %v)", resp.StatusCode, readErr)}
			cErr := runCleanup()
			return nil, &TransactionAbortedError{
				LayerID:    layerID,
				Stage:      TransactionStageMerge,
				Preserved:  false,
				Cause:      se,
				CleanupErr: cErr,
			}
		}
		return nil, &TransactionOutcomeUnknownError{
			LayerID: layerID,
			Cause:   fmt.Errorf("merge layer HTTP %d body read failed: %w", resp.StatusCode, readErr),
		}
	}

	se := parseStatusErrorBytes(resp.StatusCode, body)
	if isDefiniteMergeAbort(resp.StatusCode, se.Code) {
		if keepOnConflict && resp.StatusCode == http.StatusConflict && se.Code == "MERGE_CONFLICT" {
			return nil, &TransactionAbortedError{
				LayerID:   layerID,
				Stage:     TransactionStageMerge,
				Preserved: true,
				Cause:     se,
			}
		}
		cErr := runCleanup()
		return nil, &TransactionAbortedError{
			LayerID:    layerID,
			Stage:      TransactionStageMerge,
			Preserved:  false,
			Cause:      se,
			CleanupErr: cErr,
		}
	}

	var cause error = se
	if resp.StatusCode < 400 {
		cause = fmt.Errorf("merge layer: unexpected HTTP status %d", resp.StatusCode)
	}
	return nil, &TransactionOutcomeUnknownError{
		LayerID: layerID,
		Cause:   cause,
	}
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

func (c *Client) cleanupTransactionLayer(layerID string, timeout time.Duration) error {
	cleanupCtx, cancel := context.WithTimeout(context.Background(), timeout)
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

	se := parseStatusErrorBytes(resp.StatusCode, body)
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
	var trailing json.RawMessage
	if err := dec.Decode(&trailing); err != io.EOF {
		if err == nil {
			return errors.New("multiple JSON values in response")
		}
		return err
	}
	return nil
}

func readStatusError(resp *http.Response) *StatusError {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, maxTransactionControlBodyBytes))
	return parseStatusErrorBytes(resp.StatusCode, body)
}

func parseStatusErrorBytes(statusCode int, body []byte) *StatusError {
	var flat struct {
		Error   string `json:"error"`
		Message string `json:"message"`
		Code    string `json:"code"`
	}
	if json.Unmarshal(body, &flat) == nil && (flat.Error != "" || flat.Message != "" || flat.Code != "") {
		msg := flat.Error
		if msg == "" {
			msg = flat.Message
		}
		if msg == "" {
			msg = fmt.Sprintf("HTTP %d", statusCode)
		}
		return &StatusError{StatusCode: statusCode, Message: msg, Code: flat.Code}
	}
	var nested struct {
		Error struct {
			Message string `json:"message"`
			Code    string `json:"code"`
		} `json:"error"`
	}
	if json.Unmarshal(body, &nested) == nil && (nested.Error.Message != "" || nested.Error.Code != "") {
		msg := nested.Error.Message
		if msg == "" {
			msg = fmt.Sprintf("HTTP %d", statusCode)
		}
		return &StatusError{StatusCode: statusCode, Message: msg, Code: nested.Error.Code}
	}
	return &StatusError{StatusCode: statusCode, Message: fmt.Sprintf("HTTP %d: %s", statusCode, string(body))}
}

type transactionGate struct {
	mu       sync.Mutex
	closed   bool
	inflight int64
	txCtx    context.Context
	cancelTx context.CancelFunc
}

func newTransactionGate(parent context.Context) *transactionGate {
	txCtx, cancel := context.WithCancel(parent)
	return &transactionGate{
		txCtx:    txCtx,
		cancelTx: cancel,
	}
}

func (g *transactionGate) isClosed() bool {
	if g == nil {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.closed
}

func (g *transactionGate) acquire() (func(), error) {
	if g == nil {
		return func() {}, nil
	}
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return nil, ErrTransactionClosed
	}
	g.inflight++
	g.mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			g.mu.Lock()
			g.inflight--
			g.mu.Unlock()
		})
	}, nil
}

func (g *transactionGate) seal() int64 {
	if g == nil {
		return 0
	}
	g.mu.Lock()
	g.closed = true
	rem := g.inflight
	g.mu.Unlock()
	if g.cancelTx != nil {
		g.cancelTx()
	}
	return rem
}

func (g *transactionGate) bindContext(reqCtx context.Context) (context.Context, context.CancelFunc) {
	if reqCtx == nil {
		reqCtx = context.Background()
	}
	if g == nil || g.txCtx == nil {
		return reqCtx, func() {}
	}
	merged, cancel := context.WithCancelCause(reqCtx)
	stop := context.AfterFunc(g.txCtx, func() {
		cancel(context.Cause(g.txCtx))
	})
	return merged, func() {
		stop()
		cancel(nil)
	}
}

func (c *Client) rejectTxOrLayerView(op string) error {
	if c != nil && c.txGate != nil && c.txGate.isClosed() {
		return ErrTransactionClosed
	}
	if c != nil && c.view.LayerID != "" {
		return fmt.Errorf("%w: %s is not supported in a layer view", viewprotocol.ErrUnsupportedInLayerView, op)
	}
	return nil
}

func (c *Client) enterTxOp(ctxPtr *context.Context) (func(), error) {
	if c == nil || c.txGate == nil {
		return func() {}, nil
	}
	release, err := c.txGate.acquire()
	if err != nil {
		return nil, err
	}
	if ctxPtr == nil {
		return release, nil
	}
	merged, stop := c.txGate.bindContext(*ctxPtr)
	*ctxPtr = merged
	var once sync.Once
	return func() {
		once.Do(func() {
			stop()
			release()
		})
	}, nil
}

func (c *Client) wrapTxHTTPFunc(req *http.Request, run func(*http.Request) (*http.Response, error)) (*http.Response, error) {
	if c == nil || c.txGate == nil {
		return run(req)
	}
	release, err := c.txGate.acquire()
	if err != nil {
		return nil, err
	}
	mergedCtx, stopCtx := c.txGate.bindContext(req.Context())
	var doneOnce sync.Once
	finish := func() {
		doneOnce.Do(func() {
			stopCtx()
			release()
		})
	}
	resp, err := run(req.WithContext(mergedCtx))
	if err != nil {
		finish()
		return nil, err
	}
	if resp == nil || resp.Body == nil {
		finish()
		return resp, nil
	}
	resp.Body = newTxTrackedReadCloser(mergedCtx, resp.Body, finish)
	return resp, nil
}

func (c *Client) enterTxStreamOp(ctx context.Context) (context.Context, func(), func(io.ReadCloser) io.ReadCloser, error) {
	if c == nil || c.txGate == nil {
		return ctx, func() {}, func(rc io.ReadCloser) io.ReadCloser { return rc }, nil
	}
	release, err := c.txGate.acquire()
	if err != nil {
		return ctx, nil, nil, err
	}
	mergedCtx, stopCtx := c.txGate.bindContext(ctx)
	var once sync.Once
	finish := func() {
		once.Do(func() {
			stopCtx()
			release()
		})
	}
	wrap := func(rc io.ReadCloser) io.ReadCloser {
		if rc == nil {
			finish()
			return nil
		}
		return newTxTrackedReadCloser(mergedCtx, rc, finish)
	}
	return mergedCtx, finish, wrap, nil
}

type txTrackedReadCloser struct {
	io.ReadCloser
	ctx       context.Context
	finish    func()
	stopWatch func() bool

	mu        sync.Mutex
	reading   int
	done      bool
	closeOnce sync.Once
	closeErr  error
}

func newTxTrackedReadCloser(ctx context.Context, rc io.ReadCloser, finish func()) *txTrackedReadCloser {
	t := &txTrackedReadCloser{
		ReadCloser: rc,
		ctx:        ctx,
		finish:     finish,
	}
	if ctx != nil {
		t.stopWatch = context.AfterFunc(ctx, t.onContextDone)
	}
	return t
}

func (t *txTrackedReadCloser) closeBodyOnce() error {
	t.closeOnce.Do(func() {
		t.closeErr = t.ReadCloser.Close()
	})
	return t.closeErr
}

func (t *txTrackedReadCloser) onContextDone() {
	t.mu.Lock()
	shouldFinish := !t.done && t.reading == 0
	if shouldFinish {
		t.done = true
	}
	t.mu.Unlock()
	if shouldFinish {
		_ = t.closeBodyOnce()
		t.finish()
	}
}

func (t *txTrackedReadCloser) Read(p []byte) (int, error) {
	t.mu.Lock()
	if t.done {
		t.mu.Unlock()
		if t.ctx != nil {
			if err := t.ctx.Err(); err != nil {
				return 0, err
			}
		}
		return 0, io.EOF
	}
	t.reading++
	t.mu.Unlock()

	n, err := t.ReadCloser.Read(p)

	t.mu.Lock()
	t.reading--
	shouldClose := false
	if !t.done && (err != nil || (t.reading == 0 && t.ctx != nil && t.ctx.Err() != nil)) {
		t.done = true
		shouldClose = true
	}
	t.mu.Unlock()

	if shouldClose {
		if t.stopWatch != nil {
			t.stopWatch()
		}
		_ = t.closeBodyOnce()
		t.finish()
	}
	return n, err
}

func (t *txTrackedReadCloser) Close() error {
	t.mu.Lock()
	alreadyDone := t.done
	t.done = true
	t.mu.Unlock()
	if t.stopWatch != nil {
		t.stopWatch()
	}
	err := t.closeBodyOnce()
	if !alreadyDone {
		t.finish()
	}
	return err
}

func (t *txTrackedReadCloser) Header() http.Header {
	if h, ok := t.ReadCloser.(interface{ Header() http.Header }); ok {
		return h.Header()
	}
	return nil
}
