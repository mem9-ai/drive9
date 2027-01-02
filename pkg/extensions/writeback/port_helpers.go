package writeback

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
)

// maxCommitQueuePending bounds queued entries before Enqueue backpressures.
const maxCommitQueuePending = 500

// uploadTimeout bounds one queued upload.
const uploadTimeout = 60 * time.Second

// writebackRetryDelay returns zero for terminal failures. Only background
// workers retry. Synchronous callers retain their own cancellation policy.
func writebackRetryDelay(err error, previous time.Duration) time.Duration {
	if errors.Is(err, errCommitPayloadStale) || errors.Is(err, errLayerRolledBack) || !client.IsTransientWriteError(err) {
		return 0
	}
	if previous == 0 {
		return 200 * time.Millisecond
	}
	return min(2*previous, 30*time.Second)
}

// probeDeadline bounds the detached existence probe at open (v1's
// interrupt-safe mutations carried their own deadline once detached from
// the FUSE cancel channel).
const probeDeadline = 30 * time.Second

// Mode helpers (the staging package keeps its own unexported copies).
const (
	defaultRegularFileMode   uint32 = 0o644
	posixPermissionModeMask  uint32 = 0o7777
	remotePermissionModeMask uint32 = 0o777
)

// retryPostUploadMode retries a mode application that 404s against
// backend replica lag right after an upload.
const (
	postUploadModeAttempts     = 5
	postUploadModeInitialDelay = 10 * time.Millisecond
)

const (
	perfRemoteStat perfRemoteOp = iota
	perfRemoteRead
	perfRemoteWrite
	perfRemoteMutation
	perfRemoteOpCount
)

var errLayerRolledBack = errors.New("fs layer has been rolled back; remount required")

type safeLogValue struct{ value any }

type atomicUint64 struct{ v atomic.Uint64 }

type perfRemoteOp int

type fusePerfCounters struct {
	enabled               atomic.Bool
	forward               func(name string, err error, dur time.Duration, bytes uint64)
	commitRetry           atomicUint64
	commitFailure         atomicUint64
	commitSuccess         atomicUint64
	commitEnqueue         atomicUint64
	commitEnqueueError    atomicUint64
	commitDrainCount      atomicUint64
	commitDrainTotalNS    atomicUint64
	commitTerminalFailure atomicUint64

	uploaderSubmit       atomicUint64
	uploaderSuccess      atomicUint64
	uploaderFailure      atomicUint64
	uploaderSyncFallback atomicUint64
	uploaderDrainCount   atomicUint64
	uploaderDrainTotal   atomicUint64
}

// snapshot renders the commit counters the ported queue tests assert on.
type fusePerfSnapshotShim struct {
	Counters map[string]uint64
}

// String renders the wrapped value with control whitespace escaped.
func (v safeLogValue) String() string {
	switch t := v.value.(type) {
	case string:
		return strings.NewReplacer("\\n", "\\\\n", "\\r", "\\\\r", "\\t", "\\\\t").Replace(t)
	case error:
		return strings.NewReplacer("\\n", "\\\\n", "\\r", "\\\\r", "\\t", "\\\\t").Replace(t.Error())
	}
	return fmt.Sprint(v.value)
}

// releaseTimeout is the size-proportional upload budget for close-path
// commits (60s base overhead + 1 MiB/s transfer budget, capped at 15min).
// Including base overhead on top of a conservative per-stream bandwidth floor
// prevents concurrent large uploads (e.g. multiple ~200 MiB files sharing
// ~5-6 MiB/s egress) from hitting the 60s floor and aborting.
func releaseTimeout(size int64) time.Duration {
	const (
		minTimeout = 60 * time.Second
		maxTimeout = 15 * time.Minute
		bandwidth  = 1 << 20 // 1 MiB/s per-stream conservative floor
	)
	if size <= 0 {
		return minTimeout
	}
	maxTransferSecs := int64((maxTimeout - minTimeout) / time.Second)
	transferSecs := size / bandwidth
	if transferSecs >= maxTransferSecs {
		return maxTimeout
	}
	return minTimeout + time.Duration(transferSecs)*time.Second
}

func remoteChmodMode(mode uint32) uint32 {
	return mode & remotePermissionModeMask
}

var errPendingChmodUnavailable = errors.New("cannot address uploaded inode for pending chmod")

type postUploadModePolicy uint8

const (
	chmodRetry postUploadModePolicy = iota
	chmodAfterReservation
	chmodAfterUpload
)

func initialChmodPolicy(created client.CreateFileResult) postUploadModePolicy {
	if created.Revision > 0 {
		return chmodAfterReservation
	}
	return chmodAfterUpload
}

// applyPostUploadMode permits a legacy pathname chmod only immediately after
// an unreserved upload. A reservation or deferred retry must target the original
// inode even if the name and revision have both been reused.
func applyPostUploadMode(ctx context.Context, cl *client.Client, perf *fusePerfCounters, path, resourceID string, mode uint32, policy postUploadModePolicy) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	remoteMode := remoteChmodMode(mode)
	var err error
	var me *client.V2MetaError
	usePath := resourceID == "" || cl.ViewBinding().LayerID != ""
	if !usePath {
		setAttr := func() error {
			start := time.Now()
			_, err := cl.V2MetaSetAttr(ctx, client.V2MetaSetAttrRequest{NodeID: resourceID, Mode: &remoteMode})
			perf.recordRemoteOp(perfRemoteMutation, err, time.Since(start), 0)
			return err
		}
		if policy != chmodRetry {
			err = retryPostUploadMode(ctx, setAttr)
		} else {
			err = setAttr()
		}
		if errors.As(err, &me) {
			if me.Code == client.V2MetaErrCodeNotFound {
				safeLogPrintf("writeback: uploaded inode %s for %s is gone, skipping chmod", resourceID, path)
				return nil
			}
			usePath = setAttrUnsupported(me)
		}
	}
	if usePath {
		if policy != chmodAfterUpload {
			if err != nil {
				return fmt.Errorf("%w on %s: %v", errPendingChmodUnavailable, path, err)
			}
			return fmt.Errorf("%w on %s", errPendingChmodUnavailable, path)
		}
		err = retryPostUploadMode(ctx, func() error {
			start := time.Now()
			err := cl.ChmodCtx(ctx, path, remoteMode)
			perf.recordRemoteOp(perfRemoteMutation, err, time.Since(start), 0)
			return err
		})
		if client.IsNotFound(err) {
			safeLogPrintf("writeback: post-upload chmod not found for %s, skipping mode update", path)
			return nil
		}
	}
	if client.IsForbidden(err) || (me != nil && me.StatusCode == http.StatusForbidden &&
		(me.Code == "" || me.Code == client.V2MetaErrCodeAccessDenied)) {
		safeLogPrintf("writeback: chmod denied for %s, skipping mode update", path)
		return nil
	}
	if err != nil {
		return fmt.Errorf("chmod %s to %o: %w", path, mode, err)
	}
	return nil
}

func setAttrUnsupported(me *client.V2MetaError) bool {
	if me.Code != "" {
		return me.Code == client.V2MetaErrCodeViewNotImplemented
	}
	return me.StatusCode == http.StatusNotFound || me.StatusCode == http.StatusMethodNotAllowed || me.StatusCode == http.StatusNotImplemented
}

// uploadedMode describes what publication already established. Compare it
// with the latest requested mode, including an explicit change back to 0644.
func uploadedMode(kind staging.PendingKind, mode uint32, created client.CreateFileResult, batchMode bool) *uint32 {
	switch {
	case batchMode || created.Revision > 0 && created.ModeApplied(remoteChmodMode(mode)):
		return &mode
	case created.Revision > 0:
		return created.Mode
	case kind == staging.PendingNew:
		return new(defaultRegularFileMode)
	default:
		return nil
	}
}

func shouldApplyRemoteMode(kind staging.PendingKind, hasMode bool, mode uint32) bool {
	if !hasMode {
		return false
	}
	if kind == staging.PendingNew && mode&posixPermissionModeMask == defaultRegularFileMode {
		return false
	}
	return true
}

// committedRevisionFromExpectedRevision maps an expected-revision
// constraint to its committed form.
func committedRevisionFromExpectedRevision(expectedRevision int64) (int64, bool) {
	if expectedRevision < 0 {
		return 0, false
	}
	return expectedRevision + 1, true
}

func postUploadModeNotFound(err error) bool {
	var me *client.V2MetaError
	if errors.As(err, &me) {
		// A bare 404 means the endpoint is unsupported, not replica lag.
		return me.Code == client.V2MetaErrCodeNotFound
	}
	return client.IsNotFound(err)
}

func retryPostUploadMode(ctx context.Context, apply func() error) error {
	var lastErr error
	for attempt := 0; attempt < postUploadModeAttempts; attempt++ {
		lastErr = apply()
		if lastErr == nil {
			return nil
		}
		if !postUploadModeNotFound(lastErr) || attempt == postUploadModeAttempts-1 {
			return lastErr
		}
		delay := postUploadModeInitialDelay << attempt
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	return lastErr
}

func safeLogPrintf(format string, args ...any) {
	escapeLogArgs(args)
	log.Printf(format, args...)
}

func escapeLogArgs(args []any) {
	for i, arg := range args {
		switch arg.(type) {
		case string:
			args[i] = safeLogValue{value: arg}
		case error:
			args[i] = safeLogValue{value: arg}
		}
	}
}

func (a *atomicUint64) add(n uint64) { a.v.Add(n) }

func (a *atomicUint64) load() uint64 { return a.v.Load() }

func (p *fusePerfCounters) snapshot() fusePerfSnapshotShim {
	shim := fusePerfSnapshotShim{Counters: map[string]uint64{}}
	if p == nil {
		return shim
	}
	shim.Counters["commit_retry"] = p.commitRetry.load()
	shim.Counters["commit_failure"] = p.commitFailure.load()
	shim.Counters["commit_success"] = p.commitSuccess.load()
	shim.Counters["commit_enqueue"] = p.commitEnqueue.load()
	shim.Counters["commit_enqueue_error"] = p.commitEnqueueError.load()
	shim.Counters["commit_drain_count"] = p.commitDrainCount.load()
	shim.Counters["commit_terminal_failure"] = p.commitTerminalFailure.load()
	return shim
}

func (p *fusePerfCounters) recordRemoteOp(op perfRemoteOp, err error, dur time.Duration, bytes uint64) {
	if p == nil {
		return
	}
	// Forward to the facade-owned remote-op feed when attached (v1
	// perfRecordRemote); the histogram internals live there.
	if p.forward != nil {
		p.forward(remoteOpName(op), err, dur, bytes)
	}
}

// remoteOpName maps the writeback remote families onto the perf counter
// names.
func remoteOpName(op perfRemoteOp) string {
	switch op {
	case perfRemoteStat:
		return "stat"
	case perfRemoteRead:
		return "read"
	case perfRemoteWrite:
		return "write"
	default:
		return "mutation"
	}
}

// setForward attaches the facade-owned remote-op recorder.
func (p *fusePerfCounters) setForward(fn func(name string, err error, dur time.Duration, bytes uint64)) {
	if p != nil {
		p.forward = fn
	}
}
