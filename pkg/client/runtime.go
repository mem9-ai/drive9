package client

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/mem9-ai/drive9/pkg/mountstate"
)

const (
	maxRuntimeFrameBytes = 1 << 20
	runtimeCancelTimeout = 20 * time.Second

	// RuntimeSandboxNew and RuntimeSandboxWarm describe whether a command got
	// a fresh sandbox or reused the previous one for the same workspace.
	RuntimeSandboxNew  = "new"
	RuntimeSandboxWarm = "warm"
)

// ErrRuntimeNotEnabled means the server does not offer remote exec.
var ErrRuntimeNotEnabled = errors.New("remote exec is not enabled on this server")

var errRuntimeFrameTooLarge = fmt.Errorf("exec frame exceeds %d bytes", maxRuntimeFrameBytes)

// RuntimeWorkspace selects where the command runs. The whole drive is at
// /workspace; the command starts in /workspace/<Root>.
type RuntimeWorkspace struct {
	// Root is the Drive9 directory, for example "/repo". Empty means "/".
	Root string `json:"root,omitempty"`
	// LayerID selects one LayerFS view of the workspace.
	LayerID string `json:"layer_id,omitempty"`
	// DepsFSID selects one read-only Published FS on Main. Empty omits dependencies.
	DepsFSID string `json:"deps_fs_id,omitempty"`
	ReadOnly bool   `json:"read_only,omitempty"`
}

// ExecRequest describes one command. Set either Argv or Command: Argv is run
// as-is, Command is a shell command line run with /bin/sh -c. Drive9 never
// retries a request automatically.
type ExecRequest struct {
	Argv    []string `json:"argv"`
	Command string   `json:"-"`
	// Cwd is relative to the Root directory unless absolute.
	Cwd       string            `json:"cwd,omitempty"`
	Env       map[string]string `json:"env,omitempty"`
	Workspace RuntimeWorkspace  `json:"workspace"`
	TimeoutMS int64             `json:"timeout_ms,omitempty"`
	// Fresh starts in a new sandbox instead of reusing the warm one.
	Fresh bool `json:"fresh,omitempty"`
	// Sandbox selects the sandbox provider. Empty leaves the choice to the server.
	Sandbox string `json:"sandbox,omitempty"`
}

// ExecStarted acknowledges the execution entrypoint. User argv may still fail to launch.
type ExecStarted struct {
	ExecutionID string
	// Cwd is the command's working directory inside the sandbox.
	Cwd string
	// Sandbox is RuntimeSandboxNew or RuntimeSandboxWarm when a sandbox is used.
	// It can be empty for another executor.
	Sandbox string
}

type ExecOptions struct {
	Stdout    io.Writer
	Stderr    io.Writer
	OnStarted func(ExecStarted) error
}

type ExecResult struct {
	ExecutionID string
	ExitCode    int
	DurationMS  int64
	Sandbox     string
}

// RuntimeCapabilities describes the server's remote exec support.
type RuntimeCapabilities struct {
	Version            int    `json:"version"`
	Provider           string `json:"provider"`
	Persistence        string `json:"persistence"`
	WorkspacePath      string `json:"workspace_path"`
	User               string `json:"user"`
	Streaming          bool   `json:"streaming"`
	Cancel             bool   `json:"cancel"`
	HeartbeatMS        int64  `json:"heartbeat_ms"`
	DefaultTimeoutMS   int64  `json:"default_timeout_ms"`
	MaxTimeoutMS       int64  `json:"max_timeout_ms"`
	MaxOutputBytes     int64  `json:"max_output_bytes"`
	MaxActivePerTenant int    `json:"max_active_per_tenant"`
	WarmSandboxIdleMS  int64  `json:"warm_sandbox_idle_ms"`
}

// RuntimeExecutionError is a terminal error frame returned by the server.
// A non-zero process exit is represented by ExecResult, not by this type.
type RuntimeExecutionError struct {
	ExecutionID string
	Code        string
	Message     string
}

func (e *RuntimeExecutionError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	return "remote exec failed: " + e.Code
}

// RuntimeStartError means the command did not start.
type RuntimeStartError struct {
	*RuntimeExecutionError
	// StatusCode is nil for local validation and NDJSON error frames.
	StatusCode *int
}

func (e *RuntimeStartError) Unwrap() error { return e.RuntimeExecutionError }

type RuntimeTimeoutError struct{ *RuntimeExecutionError }

func (e *RuntimeTimeoutError) Unwrap() error { return e.RuntimeExecutionError }

type RuntimeCanceledError struct{ *RuntimeExecutionError }

func (e *RuntimeCanceledError) Unwrap() error { return e.RuntimeExecutionError }

// RuntimeBusyError means the owner or server is at its concurrency limit. No
// command was started; it is safe to retry after RetryAfter.
type RuntimeBusyError struct {
	Message    string
	RetryAfter time.Duration
}

func (e *RuntimeBusyError) Error() string { return e.Message }

func IsRuntimeBusy(err error) bool {
	var busy *RuntimeBusyError
	return errors.As(err, &busy)
}

// RuntimeOutcomeUnknownError means the client did not receive and validate a
// terminal frame. The command may have run; callers must never infer failure
// or automatically resubmit from this error.
type RuntimeOutcomeUnknownError struct {
	ExecutionID string
	Cause       error
}

func (e *RuntimeOutcomeUnknownError) Error() string {
	if e.ExecutionID == "" {
		return fmt.Sprintf("remote exec outcome is unknown: %v", e.Cause)
	}
	return fmt.Sprintf("remote exec %s outcome is unknown: %v", e.ExecutionID, e.Cause)
}

func (e *RuntimeOutcomeUnknownError) Unwrap() error { return e.Cause }

func IsRuntimeOutcomeUnknown(err error) bool {
	var unknown *RuntimeOutcomeUnknownError
	return errors.As(err, &unknown)
}

type runtimeWireFrame struct {
	Type        string `json:"type"`
	ExecutionID string `json:"execution_id,omitempty"`
	Cwd         string `json:"cwd,omitempty"`
	Sandbox     string `json:"sandbox,omitempty"`
	DataBase64  string `json:"data_base64,omitempty"`
	ExitCode    *int   `json:"exit_code,omitempty"`
	DurationMS  *int64 `json:"duration_ms,omitempty"`
	ErrorCode   string `json:"error_code,omitempty"`
	Message     string `json:"message,omitempty"`
}

// Exec runs one command and streams its output. Context cancellation requests
// remote cancellation once the command has started; it returns
// RuntimeCanceledError only when the server confirms the command stopped and
// the workspace drained.
func (c *Client) Exec(ctx context.Context, input ExecRequest, options ExecOptions) (*ExecResult, error) {
	if strings.TrimSpace(input.Sandbox) != input.Sandbox || strings.HasPrefix(input.Sandbox, "-") {
		return nil, newRuntimeStartError("", "invalid_request", errors.New("invalid sandbox provider name"))
	}
	if input.Workspace.DepsFSID != "" {
		if err := mountstate.ValidatePublishedFSID(input.Workspace.DepsFSID); err != nil {
			return nil, newRuntimeStartError("", "invalid_request", fmt.Errorf("deps_fs_id: %w", err))
		}
		if input.Workspace.LayerID != "" || c.view.LayerID != "" || c.publishedLayer != "" {
			return nil, newRuntimeStartError("", "invalid_request", errors.New("deps_fs_id requires the main workspace view"))
		}
	}
	if input.Command != "" {
		if len(input.Argv) > 0 {
			return nil, newRuntimeStartError("", "invalid_request", errors.New("set either Argv or Command, not both"))
		}
		input.Argv = []string{"/bin/sh", "-c", input.Command}
	}
	if len(input.Argv) == 0 {
		return nil, newRuntimeStartError("", "invalid_request", errors.New("a command is required"))
	}
	body, err := json.Marshal(input)
	if err != nil {
		return nil, newRuntimeStartError("", "invalid_request", fmt.Errorf("marshal exec request: %w", err))
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	// Keep the execution stream open while requesting cancellation. Disconnecting
	// first lets the server finish and remove its active record before /cancel
	// arrives, making a confirmed stop indistinguishable from a missing record.
	requestCtx, abortRequest := context.WithCancel(context.WithoutCancel(ctx))
	var startedMu sync.Mutex
	var startedID string
	abandoned := false
	// The reader and watcher share one cancellation attempt, including callback
	// and output failures racing with caller cancellation.
	var cancelOnce sync.Once
	var remoteCancelErr error
	cancelRemote := func(cancelCtx context.Context, id string) error {
		cancelOnce.Do(func() { remoteCancelErr = c.CancelRuntimeExecution(cancelCtx, id) })
		return remoteCancelErr
	}
	cancelAfterLostObservation := func(id string) {
		cancelCtx, stopCancel := context.WithTimeout(context.Background(), runtimeCancelTimeout)
		defer stopCancel()
		_ = cancelRemote(cancelCtx, id)
	}
	cancelResult := make(chan error, 1)
	finished, watcherDone := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(watcherDone)
		select {
		case <-finished:
			return
		case <-ctx.Done():
		}
		startedMu.Lock()
		id := startedID
		abandoned = id == ""
		startedMu.Unlock()
		if id == "" {
			cancelResult <- ctx.Err()
			abortRequest()
			return
		}
		cancelCtx, stopCancel := context.WithTimeout(context.Background(), runtimeCancelTimeout)
		defer stopCancel()
		stop := context.AfterFunc(requestCtx, stopCancel)
		defer stop()
		cancelResult <- cancelRemote(cancelCtx, id)
		// A terminal frame is stronger evidence than a failed cancellation RPC.
		// Continue draining it, but bound observation even if the server stalls.
		select {
		case <-finished:
		case <-cancelCtx.Done():
			abortRequest()
		}
	}()
	defer func() { close(finished); abortRequest(); <-watcherDone }()

	req, err := http.NewRequestWithContext(requestCtx, http.MethodPost, c.baseURL+"/v1/runtime/exec", bytes.NewReader(body))
	if err != nil {
		return nil, newRuntimeStartError("", "invalid_request", fmt.Errorf("create exec request: %w", err))
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/x-ndjson")
	resp, err := c.doNoRedirect(req)
	if err != nil {
		return nil, runtimeUnknown("", fmt.Errorf("send exec request: %w", err))
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		trusted := resp.Request != nil && resp.Request.URL != nil && resp.Request.URL.String() == req.URL.String()
		return nil, runtimeHTTPStartError(resp, input.Workspace.DepsFSID != "" && trusted)
	}
	if mediaType := strings.TrimSpace(strings.Split(resp.Header.Get("Content-Type"), ";")[0]); mediaType != "application/x-ndjson" {
		return nil, runtimeUnknown("", fmt.Errorf("unexpected exec content type %q", mediaType))
	}

	reader := bufio.NewReaderSize(resp.Body, 32<<10)
	executionID, sandbox := "", ""
	started, sawOutput := false, false
	invalidObservation := func(cause error) error {
		if ctx.Err() != nil && executionID != "" {
			// Finish the bounded cancellation before deferred stream teardown can
			// abort it. A corrupt stream remains unknown even after a cancel ACK.
			cancelAfterLostObservation(executionID)
		}
		return runtimeUnknown(executionID, cause)
	}
	for {
		line, atEOF, readErr := readBoundedRuntimeLine(reader)
		if readErr != nil {
			if errors.Is(readErr, errRuntimeFrameTooLarge) {
				return nil, invalidObservation(readErr)
			}
			return nil, runtimeObservationEnded(ctx, executionID, readErr, cancelResult)
		}
		if len(bytes.TrimSpace(line)) == 0 {
			if atEOF {
				return nil, runtimeObservationEnded(ctx, executionID, io.ErrUnexpectedEOF, cancelResult)
			}
			continue
		}
		wire, decodeErr := decodeRuntimeWireFrame(line)
		if decodeErr != nil {
			return nil, invalidObservation(decodeErr)
		}
		if frameErr := validateRuntimeFrame(wire, started, executionID); frameErr != nil {
			return nil, invalidObservation(frameErr)
		}
		switch wire.Type {
		case "started":
			started = true
			executionID, sandbox = wire.ExecutionID, wire.Sandbox
			startedMu.Lock()
			startedID = executionID
			lostBeforeStart := abandoned
			startedMu.Unlock()
			if lostBeforeStart {
				// A buffered started frame can arrive after the watcher abandoned
				// the request. Its ID still needs exactly one cleanup attempt.
				cancelAfterLostObservation(executionID)
				return nil, runtimeUnknown(executionID, ctx.Err())
			}
			if options.OnStarted != nil {
				if err := options.OnStarted(ExecStarted{ExecutionID: executionID, Cwd: wire.Cwd, Sandbox: wire.Sandbox}); err != nil {
					cancelAfterLostObservation(executionID)
					return nil, runtimeUnknown(executionID, fmt.Errorf("exec started callback: %w", err))
				}
			}
		case "stdout", "stderr":
			sawOutput = true
			data, decodeErr := base64.StdEncoding.Strict().DecodeString(wire.DataBase64)
			if decodeErr != nil || len(data) == 0 {
				return nil, invalidObservation(errors.New("invalid exec output encoding"))
			}
			writer := options.Stdout
			if wire.Type == "stderr" {
				writer = options.Stderr
			}
			if writer != nil {
				written, err := writer.Write(data)
				if err == nil && written != len(data) {
					err = io.ErrShortWrite
				}
				if err != nil {
					cancelAfterLostObservation(executionID)
					return nil, runtimeUnknown(executionID, fmt.Errorf("write %s: %w", wire.Type, err))
				}
			}
		case "exit":
			return &ExecResult{ExecutionID: executionID, ExitCode: *wire.ExitCode, DurationMS: *wire.DurationMS, Sandbox: sandbox}, nil
		case "error":
			terminalErr := runtimeTerminalError(wire, started, sawOutput)
			// An explicit outcome_unknown is terminal. Only a contradiction needs cleanup.
			if started && ctx.Err() != nil && wire.ErrorCode != "outcome_unknown" && IsRuntimeOutcomeUnknown(terminalErr) {
				cancelAfterLostObservation(executionID)
			}
			return nil, terminalErr
		}
		if atEOF {
			return nil, runtimeObservationEnded(ctx, executionID, io.ErrUnexpectedEOF, cancelResult)
		}
	}
}

// runtimeObservationEnded accepts a confirmed cancel ACK after transport loss.
// Protocol violations must instead remain unknown, even if cancellation succeeds.
func runtimeObservationEnded(ctx context.Context, executionID string, cause error, cancelResult <-chan error) error {
	if ctx.Err() != nil && executionID != "" {
		err := <-cancelResult
		if err == nil {
			return &RuntimeCanceledError{RuntimeExecutionError: &RuntimeExecutionError{
				ExecutionID: executionID, Code: "canceled", Message: "the command was canceled",
			}}
		}
		return runtimeUnknown(executionID, errors.Join(cause, fmt.Errorf("confirm remote cancellation: %w", err)))
	}
	return runtimeUnknown(executionID, cause)
}

// GetRuntimeCapabilities reports the server's remote exec support. It returns
// ErrRuntimeNotEnabled when the server does not offer it.
func (c *Client) GetRuntimeCapabilities(ctx context.Context) (*RuntimeCapabilities, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/v1/runtime/capabilities", nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.doNoRedirect(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusNotFound {
		return nil, ErrRuntimeNotEnabled
	}
	if resp.StatusCode >= 300 {
		return nil, readRuntimeHTTPError(resp)
	}
	var result RuntimeCapabilities
	// Capabilities may grow; unknown fields are ignored.
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxRuntimeFrameBytes+1)).Decode(&result); err != nil {
		return nil, fmt.Errorf("decode runtime capabilities: %w", err)
	}
	if result.Version < 2 || !result.Streaming {
		return nil, errors.New("server runtime is too old for this client; upgrade the server")
	}
	return &result, nil
}

// CancelRuntimeExecution asks the server to stop one active execution. A nil
// error means the server confirmed the command stopped and the workspace
// drained.
func (c *Client) CancelRuntimeExecution(ctx context.Context, executionID string) error {
	if !validRuntimeExecutionID(executionID) {
		return errors.New("invalid execution id")
	}
	endpoint := c.baseURL + "/v1/runtime/executions/" + url.PathEscape(executionID) + "/cancel"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, nil)
	if err != nil {
		return err
	}
	resp, err := c.doNoRedirect(req)
	if err != nil {
		return runtimeUnknown(executionID, fmt.Errorf("send cancel request: %w", err))
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		err := readRuntimeHTTPError(resp)
		var status *StatusError
		if errors.As(err, &status) && status.Code == "outcome_unknown" {
			return runtimeUnknown(executionID, err)
		}
		return err
	}
	var result struct {
		Canceled bool `json:"canceled"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxRuntimeFrameBytes+1)).Decode(&result); err != nil || !result.Canceled {
		if err == nil {
			err = errors.New("server did not confirm cancellation")
		}
		return runtimeUnknown(executionID, err)
	}
	return nil
}

func runtimeHTTPStartError(resp *http.Response, deps bool) error {
	// Only a complete dependency refusal from the requested endpoint can
	// override the generic gateway/disabled classification.
	if resp.StatusCode == http.StatusNotFound && !deps {
		return ErrRuntimeNotEnabled
	}
	err := readRuntimeRejection(resp, deps && (resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusServiceUnavailable))
	if errors.Is(err, errDuplicateRuntimeField) {
		return runtimeUnknown("", err)
	}
	code := "http_error"
	var status *StatusError
	if errors.As(err, &status) && status.Code != "" {
		code = status.Code
	}
	if resp.StatusCode == http.StatusNotFound && code != "PUBLISHED_FS_NOT_FOUND" {
		return ErrRuntimeNotEnabled
	}
	depsUnavailable := deps && resp.StatusCode == http.StatusServiceUnavailable && code == "PUBLISHED_FS_UNAVAILABLE"
	if !depsUnavailable && (resp.StatusCode < 400 || resp.StatusCode >= 500 || resp.StatusCode == http.StatusRequestTimeout) {
		return runtimeUnknown("", err)
	}
	if resp.StatusCode == http.StatusTooManyRequests {
		// A zero Retry-After keeps the historical five-second default: the
		// runtime's start is not idempotent, so it waits longer rather than
		// retrying immediately.
		retry := 5 * time.Second
		if delay := RetryAfterOf(err); delay > 0 {
			retry = delay
		}
		return &RuntimeBusyError{Message: err.Error(), RetryAfter: retry}
	}
	return &RuntimeStartError{
		RuntimeExecutionError: &RuntimeExecutionError{Code: code, Message: err.Error()},
		StatusCode:            new(resp.StatusCode),
	}
}

func runtimeTerminalError(wire runtimeWireFrame, started, sawOutput bool) error {
	execution := &RuntimeExecutionError{ExecutionID: wire.ExecutionID, Code: wire.ErrorCode, Message: wire.Message}
	switch wire.ErrorCode {
	case "invalid_request", "unavailable", "start_failed":
		// AgentCore can confirm start_failed after its entrypoint starts, before user argv runs.
		if started && (wire.ErrorCode != "start_failed" || sawOutput) {
			return runtimeUnknown(wire.ExecutionID, execution)
		}
		return &RuntimeStartError{RuntimeExecutionError: execution}
	case "timed_out":
		return &RuntimeTimeoutError{RuntimeExecutionError: execution}
	case "canceled":
		return &RuntimeCanceledError{RuntimeExecutionError: execution}
	case "outcome_unknown":
		return runtimeUnknown(wire.ExecutionID, execution)
	default:
		return execution
	}
}

func newRuntimeStartError(executionID, code string, cause error) error {
	return &RuntimeStartError{RuntimeExecutionError: &RuntimeExecutionError{
		ExecutionID: executionID, Code: code, Message: cause.Error(),
	}}
}

var errDuplicateRuntimeField = errors.New("duplicate runtime response field")

// Token returns decoded names, so escaped spellings cannot hide duplicates.
func runtimeObject(data []byte) (map[string]json.RawMessage, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
		return nil, errors.New("expected runtime response object")
	}
	fields := make(map[string]json.RawMessage)
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return nil, err
		}
		key, ok := tok.(string)
		if !ok {
			return nil, errors.New("invalid runtime field name")
		}
		if _, exists := fields[key]; exists {
			return nil, errDuplicateRuntimeField
		}
		var value json.RawMessage
		if err := dec.Decode(&value); err != nil {
			return nil, err
		}
		fields[key] = value
	}
	if _, err := dec.Token(); err != nil {
		return nil, err
	}
	return fields, requireJSONEOF(dec)
}

func decodeRuntimeWireFrame(line []byte) (runtimeWireFrame, error) {
	// Struct decoding repairs invalid UTF-8 and folds field names, even with DisallowUnknownFields.
	if !utf8.Valid(line) {
		return runtimeWireFrame{}, errors.New("invalid UTF-8 in exec frame")
	}
	fields, err := runtimeObject(line)
	if err != nil {
		return runtimeWireFrame{}, fmt.Errorf("decode exec frame: %w", err)
	}
	for key, raw := range fields {
		if bytes.Equal(raw, []byte("null")) {
			return runtimeWireFrame{}, fmt.Errorf("null exec frame field %q", key)
		}
		switch key {
		case "type", "execution_id", "cwd", "sandbox", "data_base64", "exit_code", "duration_ms", "error_code", "message":
		default:
			return runtimeWireFrame{}, fmt.Errorf("unknown exec frame field %q", key)
		}
	}
	var frame runtimeWireFrame
	if err := json.Unmarshal(line, &frame); err != nil {
		return runtimeWireFrame{}, fmt.Errorf("decode exec frame: %w", err)
	}
	// Forbidden fields are invalid even when decoded to their zero value.
	hasPayload := fields["exit_code"] != nil || fields["duration_ms"] != nil || fields["data_base64"] != nil
	switch frame.Type {
	case "heartbeat", "started":
		if hasPayload || fields["error_code"] != nil || fields["message"] != nil {
			return runtimeWireFrame{}, fmt.Errorf("invalid exec %s payload", frame.Type)
		}
		if frame.Type == "heartbeat" && (fields["cwd"] != nil || fields["sandbox"] != nil ||
			fields["execution_id"] != nil && !validRuntimeExecutionID(frame.ExecutionID)) {
			return runtimeWireFrame{}, errors.New("invalid exec heartbeat frame")
		}
	case "stdout", "stderr", "exit":
		if fields["error_code"] != nil || fields["message"] != nil || frame.Type == "exit" && fields["data_base64"] != nil {
			return runtimeWireFrame{}, fmt.Errorf("invalid exec %s payload", frame.Type)
		}
	case "error":
		if hasPayload || fields["execution_id"] != nil && frame.ExecutionID == "" {
			return runtimeWireFrame{}, errors.New("invalid exec error payload")
		}
	}
	if (frame.Type == "started" || frame.Type == "error") && fields["sandbox"] != nil &&
		frame.Sandbox != RuntimeSandboxNew && frame.Sandbox != RuntimeSandboxWarm {
		return runtimeWireFrame{}, errors.New("invalid exec sandbox")
	}
	return frame, nil
}

func validateRuntimeFrame(wire runtimeWireFrame, started bool, executionID string) error {
	switch wire.Type {
	case "heartbeat":
		if started && wire.ExecutionID != "" && wire.ExecutionID != executionID {
			return errors.New("mismatched exec heartbeat ID")
		}
	case "started":
		if started || !validRuntimeExecutionID(wire.ExecutionID) {
			return errors.New("invalid exec started frame")
		}
	case "stdout", "stderr":
		if !started || wire.ExecutionID != executionID || wire.DataBase64 == "" || wire.ExitCode != nil || wire.DurationMS != nil {
			return errors.New("invalid exec output frame")
		}
	case "exit":
		if !started || wire.ExecutionID != executionID || wire.ExitCode == nil || *wire.ExitCode < 0 || *wire.ExitCode > 255 ||
			wire.DurationMS == nil || *wire.DurationMS < 0 {
			return errors.New("invalid exec exit frame")
		}
	case "error":
		if started && wire.ExecutionID != executionID || !started && wire.ExecutionID != "" && !validRuntimeExecutionID(wire.ExecutionID) ||
			wire.ErrorCode == "" || wire.Message == "" {
			return errors.New("invalid exec error frame")
		}
	default:
		return fmt.Errorf("unknown exec frame type %q", wire.Type)
	}
	return nil
}

func readBoundedRuntimeLine(reader *bufio.Reader) ([]byte, bool, error) {
	line := make([]byte, 0, 1024)
	for {
		fragment, err := reader.ReadSlice('\n')
		payloadBytes := len(fragment)
		if err == nil && payloadBytes > 0 {
			payloadBytes--
		}
		if len(line)+payloadBytes > maxRuntimeFrameBytes {
			return nil, false, errRuntimeFrameTooLarge
		}
		line = append(line, fragment...)
		switch err {
		case nil:
			return bytes.TrimSuffix(line, []byte{'\n'}), false, nil
		case bufio.ErrBufferFull:
			continue
		case io.EOF:
			return line, true, nil
		default:
			return nil, false, fmt.Errorf("read exec frame: %w", err)
		}
	}
}

func readRuntimeHTTPError(resp *http.Response) error {
	return readRuntimeRejection(resp, false)
}

func readRuntimeRejection(resp *http.Response, checkDuplicates bool) error {
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxRuntimeFrameBytes+1))
	if readErr != nil {
		// The body failing to read must not hide the status or the pacing
		// contract: a 429 that says Retry-After: 30 is still a 30s refusal, and
		// the caller retries on that number.
		return attachPacingHeaders(&StatusError{
			StatusCode: resp.StatusCode,
			Message:    fmt.Sprintf("HTTP %d (body read error: %v)", resp.StatusCode, readErr),
		}, resp.Header)
	}
	if len(body) > maxRuntimeFrameBytes {
		return attachPacingHeaders(&StatusError{StatusCode: resp.StatusCode, Message: "error response exceeds size limit"}, resp.Header)
	}
	// Struct decoding folds key case and repairs invalid UTF-8, which could
	// turn a malformed gateway response into a confirmed deps rejection.
	if checkDuplicates {
		if _, err := runtimeObject(body); errors.Is(err, errDuplicateRuntimeField) {
			return err
		}
	}
	var fields map[string]any
	if utf8.Valid(body) && json.Unmarshal(body, &fields) == nil {
		code, _ := fields["code"].(string)
		if reason, ok := fields["error"].(string); ok && reason != "" {
			return attachPacingHeaders(&StatusError{StatusCode: resp.StatusCode, Message: reason, Code: code}, resp.Header)
		}
	}
	return attachPacingHeaders(&StatusError{StatusCode: resp.StatusCode, Message: fmt.Sprintf("HTTP %d", resp.StatusCode)}, resp.Header)
}

func requireJSONEOF(decoder *json.Decoder) error {
	var trailing json.RawMessage
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return errors.New("multiple JSON values")
		}
		return err
	}
	return nil
}

func runtimeUnknown(executionID string, cause error) error {
	return &RuntimeOutcomeUnknownError{ExecutionID: executionID, Cause: cause}
}

func validRuntimeExecutionID(id string) bool {
	if len(id) < 8 || len(id) > 80 {
		return false
	}
	for _, char := range id {
		if char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z' || char >= '0' && char <= '9' || char == '-' || char == '_' {
			continue
		}
		return false
	}
	return true
}
