package client

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sync"
)

// StreamWriter provides a streaming multipart upload API where individual
// parts can be submitted concurrently as they become available.
// It wraps the v2 upload protocol (initiate → presign → upload → complete).
// If the server doesn't support v2, WritePart returns an error.
//
// Usage:
//  1. Call Client.NewStreamWriter() to create a StreamWriter (lazy — no network call yet).
//  2. Call WritePart() for each part as data becomes ready (concurrency-safe).
//  3. Call Complete() to wait for inflight parts, upload the final part, and finalize.
//  4. Call Abort() on any error to clean up server-side state.
//
// State transitions: idle → started → completed/aborted.
// Once completed or aborted, no further WritePart/Complete/Abort calls are accepted.
type StreamWriter struct {
	client           *Client
	path             string
	totalSize        int64
	expectedRevision int64
	description      string

	mu        sync.Mutex
	plan      *uploadPlanV2        // lazily initialized on first WritePart
	uploaded  map[int]completePart // partNumber → completed part
	inflight  sync.WaitGroup
	err       error // first error from any goroutine
	started   bool
	completed bool
	aborted   bool
	closing   bool // set before Wait() in Complete/Abort to reject new WritePart

	sem       chan struct{} // concurrency limiter
	txRelease func()
}

// NewStreamWriter creates a StreamWriter for streaming multipart upload.
// No network call is made until the first WritePart.
func (c *Client) NewStreamWriter(ctx context.Context, path string, totalSize int64) *StreamWriter {
	return c.NewStreamWriterConditional(ctx, path, totalSize, -1)
}

// NewStreamWriterConditional creates a StreamWriter with optional CAS semantics.
func (c *Client) NewStreamWriterConditional(ctx context.Context, path string, totalSize int64, expectedRevision int64) *StreamWriter {
	sw := &StreamWriter{
		client:           c,
		path:             path,
		totalSize:        totalSize,
		expectedRevision: expectedRevision,
		uploaded:         make(map[int]completePart),
		sem:              make(chan struct{}, uploadMaxConcurrency),
	}
	if c != nil && c.txGate != nil {
		rel, err := c.txGate.acquire()
		if err != nil {
			sw.err = err
		} else {
			sw.txRelease = rel
		}
	}
	return sw
}

func (sw *StreamWriter) releaseTx() {
	if sw != nil && sw.txRelease != nil {
		sw.txRelease()
	}
}

// NewStreamWriterWithDescription creates a StreamWriter that also sends a file
// description during upload initiation.
func (c *Client) NewStreamWriterWithDescription(ctx context.Context, path string, totalSize int64, description string) *StreamWriter {
	sw := c.NewStreamWriterConditional(ctx, path, totalSize, -1)
	sw.description = description
	return sw
}

// Started reports whether the upload has been initiated.
func (sw *StreamWriter) Started() bool {
	sw.mu.Lock()
	defer sw.mu.Unlock()
	return sw.started
}

// initLocked initiates the multipart upload. Caller must hold sw.mu.
func (sw *StreamWriter) initLocked(ctx context.Context) error {
	if sw.started {
		return nil
	}
	if err := sw.client.validateViewDescription(sw.description); err != nil {
		return err
	}
	plan, err := sw.client.initiateUploadV2(ctx, sw.path, sw.totalSize, sw.expectedRevision, sw.description)
	if isExtentLayoutMismatchError(err) {
		// Existing target uses sticky extent layout: open an extent sequential session.
		plan, err = sw.client.initiateUploadV2WithLayout(ctx, sw.path, sw.totalSize, sw.expectedRevision, sw.description, string(ContentLayoutExtent))
	}
	if err == errV2NotAvailable {
		return fmt.Errorf("streaming upload requires v2 protocol: %w", err)
	}
	if err != nil {
		return fmt.Errorf("initiate stream upload: %w", err)
	}
	sw.plan = plan
	sw.started = true
	return nil
}

func (sw *StreamWriter) uploadPartForPlan(ctx context.Context, plan *uploadPlanV2, partNum int, buf []byte) (completePart, error) {
	if isExtentUploadPlan(plan) {
		sum := sha256.Sum256(buf)
		checksum := hex.EncodeToString(sum[:])
		batch, err := sw.client.presignExtentChecksums(ctx, plan.UploadID, []extentPresignedBatchItem{{
			number:   partNum,
			checksum: checksum,
		}})
		if err != nil {
			return completePart{}, fmt.Errorf("presign part %d: %w", partNum, err)
		}
		if !batch[0].skipUpload {
			_, err = sw.client.uploadOnePartV2(ctx, batch[0].part, buf)
			if err != nil {
				if !isExtentBlockConflict(err) {
					return completePart{}, fmt.Errorf("upload part %d: %w", partNum, err)
				}
				fresh, perr := sw.client.presignExtentChecksums(ctx, plan.UploadID, []extentPresignedBatchItem{{
					number:   partNum,
					checksum: checksum,
				}})
				if perr != nil {
					return completePart{}, fmt.Errorf("re-presign part %d: %w", partNum, perr)
				}
				if !fresh[0].skipUpload {
					if _, rerr := sw.client.uploadOnePartV2(ctx, fresh[0].part, buf); rerr != nil {
						return completePart{}, fmt.Errorf("upload part %d: %w", partNum, rerr)
					}
				}
			}
		}
		return completePart{Number: partNum, ETag: checksum}, nil
	}

	pp, err := sw.client.presignOnePart(ctx, plan.UploadID, partNum)
	if err != nil {
		return completePart{}, fmt.Errorf("presign part %d: %w", partNum, err)
	}
	etag, err := sw.client.uploadOnePartV2(ctx, *pp, buf)
	if err == errPresignExpired {
		pp2, err2 := sw.client.presignOnePart(ctx, plan.UploadID, partNum)
		if err2 != nil {
			return completePart{}, fmt.Errorf("re-presign part %d: %w", partNum, err2)
		}
		etag, err = sw.client.uploadOnePartV2(ctx, *pp2, buf)
	}
	if err != nil {
		return completePart{}, fmt.Errorf("upload part %d: %w", partNum, err)
	}
	return completePart{Number: partNum, ETag: etag}, nil
}

// WritePart uploads a single part in the background. partNum is 1-based.
// data is copied internally so the caller may reuse the buffer after return.
// This method is concurrency-safe.
// Returns an error if the writer is already completed, aborted, or has a prior error.
func (sw *StreamWriter) WritePart(ctx context.Context, partNum int, data []byte) error {
	callerCtx := ctx
	opDone, err := sw.client.enterTxOp(&ctx)
	if err != nil {
		return err
	}
	defer opDone()

	sw.mu.Lock()
	if sw.err != nil {
		err := sw.err
		sw.mu.Unlock()
		return err
	}
	if sw.completed {
		sw.mu.Unlock()
		return fmt.Errorf("stream writer already completed")
	}
	if sw.aborted {
		sw.mu.Unlock()
		return fmt.Errorf("stream writer already aborted")
	}
	if sw.closing {
		sw.mu.Unlock()
		return fmt.Errorf("stream writer is closing")
	}

	// Lazy init
	if err := sw.initLocked(ctx); err != nil {
		sw.err = err
		sw.mu.Unlock()
		return err
	}
	plan := sw.plan

	bgCtx := callerCtx
	bgDone, bgErr := sw.client.enterTxOp(&bgCtx)
	if bgErr != nil {
		sw.mu.Unlock()
		return bgErr
	}

	// Add to inflight INSIDE the mutex so Complete()'s Wait() cannot
	// race — it can only call Wait() after acquiring the lock, and by
	// then Add(1) has already been called.
	sw.inflight.Add(1)
	sw.mu.Unlock()

	// Copy data so caller can reuse buffer
	buf := make([]byte, len(data))
	copy(buf, data)

	// Acquire semaphore
	select {
	case sw.sem <- struct{}{}:
	case <-ctx.Done():
		bgDone()
		sw.inflight.Done()
		return ctx.Err()
	}

	go func() {
		defer bgDone()
		defer sw.inflight.Done()
		defer func() { <-sw.sem }()

		cp, err := sw.uploadPartForPlan(bgCtx, plan, partNum, buf)
		if err != nil {
			sw.setError(err)
			return
		}

		sw.mu.Lock()
		sw.uploaded[partNum] = cp
		sw.mu.Unlock()
	}()

	return nil
}

// Complete waits for all inflight background parts, then uploads the final
// part (if provided), and calls CompleteMultipartUpload to finalize.
// finalPartNum/finalPartData can be used for the last (possibly partial) part.
// If finalPartData is empty, no additional part is uploaded.
func (sw *StreamWriter) Complete(ctx context.Context, finalPartNum int, finalPartData []byte) error {
	opDone, err := sw.client.enterTxOp(&ctx)
	if err != nil {
		return err
	}
	defer opDone()

	// Seal the writer first so no new WritePart calls can sneak in.
	// Only the single caller that transitions sw.closing false -> true may
	// release the writer-level txGate hold after all inflight parts finish.
	sw.mu.Lock()
	if sw.completed {
		sw.mu.Unlock()
		return fmt.Errorf("stream writer already completed")
	}
	if sw.aborted {
		sw.mu.Unlock()
		return fmt.Errorf("stream writer already aborted")
	}
	if sw.closing {
		sw.mu.Unlock()
		return fmt.Errorf("stream writer is closing")
	}
	sw.closing = true
	sw.mu.Unlock()
	defer sw.releaseTx()

	// Now wait — no new WritePart can pass the closing check above.
	sw.inflight.Wait()

	sw.mu.Lock()
	if sw.err != nil {
		err := sw.err
		sw.mu.Unlock()
		return err
	}
	if !sw.started || sw.plan == nil {
		sw.mu.Unlock()
		return fmt.Errorf("stream writer was never started")
	}
	plan := sw.plan
	sw.mu.Unlock()

	// Upload final part synchronously if provided
	if len(finalPartData) > 0 {
		cp, err := sw.uploadPartForPlan(ctx, plan, finalPartNum, finalPartData)
		if err != nil {
			return fmt.Errorf("final part %d: %w", finalPartNum, err)
		}
		sw.mu.Lock()
		sw.uploaded[finalPartNum] = cp
		sw.mu.Unlock()
	}

	sw.mu.Lock()
	defer sw.mu.Unlock()

	// Build ordered parts list from actually-uploaded parts.
	// We use sw.uploaded (not sw.plan.TotalParts) because the file may have
	// grown after initiation, making TotalParts stale.
	if len(sw.uploaded) == 0 {
		return fmt.Errorf("no parts uploaded in stream upload")
	}
	// Find the max part number to determine the range.
	maxPart := 0
	for pn := range sw.uploaded {
		if pn > maxPart {
			maxPart = pn
		}
	}
	parts := make([]completePart, 0, maxPart)
	for i := 1; i <= maxPart; i++ {
		cp, ok := sw.uploaded[i]
		if !ok {
			return fmt.Errorf("missing part %d in stream upload (have %d parts, max %d)", i, len(sw.uploaded), maxPart)
		}
		parts = append(parts, cp)
	}

	sw.completed = true
	return sw.client.completeUploadV2(ctx, sw.plan.UploadID, parts, nil)
}

// Abort cancels the multipart upload and cleans up server-side state.
// Waits for inflight parts to finish before aborting.
// After Abort, no further WritePart or Complete calls are accepted.
func (sw *StreamWriter) Abort(ctx context.Context) error {
	var opDone func()
	if sw.client != nil && sw.client.txGate != nil && !sw.client.txGate.isClosed() {
		var err error
		opDone, err = sw.client.enterTxOp(&ctx)
		if err != nil {
			opDone = nil
		}
	}
	if opDone != nil {
		defer opDone()
	}

	// Seal the writer so no new WritePart calls can start.
	sw.mu.Lock()
	if sw.aborted {
		sw.mu.Unlock()
		return nil // already aborted
	}
	ownsClosing := !sw.closing
	sw.closing = true
	sw.mu.Unlock()
	if ownsClosing {
		defer sw.releaseTx()
	}

	sw.inflight.Wait()

	sw.mu.Lock()
	defer sw.mu.Unlock()

	if sw.aborted {
		return nil
	}
	sw.aborted = true

	if !sw.started || sw.plan == nil {
		return nil
	}
	return sw.client.abortUploadV2(ctx, sw.plan.UploadID)
}

// setError records the first error encountered.
func (sw *StreamWriter) setError(err error) {
	sw.mu.Lock()
	defer sw.mu.Unlock()
	if sw.err == nil {
		sw.err = err
	}
}
