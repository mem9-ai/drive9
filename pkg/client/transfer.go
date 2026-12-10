package client

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"net/http"
	"net/url"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mem9-ai/drive9/pkg/s3client"
)

// UploadPlan is the server's 202 response for large file uploads.
type UploadPlan struct {
	UploadID string    `json:"upload_id"`
	PartSize int64     `json:"part_size"` // standard part size (last part may be smaller)
	Parts    []PartURL `json:"parts"`
}

// PartURL is a presigned URL for uploading one part.
type PartURL struct {
	Number         int               `json:"number"`
	URL            string            `json:"url"`
	Size           int64             `json:"size"`
	ChecksumSHA256 string            `json:"checksum_sha256,omitempty"`
	ChecksumCRC32C string            `json:"checksum_crc32c,omitempty"`
	Headers        map[string]string `json:"headers,omitempty"`
	ExpiresAt      string            `json:"expires_at"`
}

// --- v2 upload types (on-demand presign, no upfront checksum) ---

// uploadPlanV2 mirrors the server's UploadPlanV2 response.
type uploadPlanV2 struct {
	UploadID         string           `json:"upload_id"`
	Key              string           `json:"key"`
	PartSize         int64            `json:"part_size"`
	TotalParts       int              `json:"total_parts"`
	ExpiresAt        string           `json:"expires_at"`
	Resumable        bool             `json:"resumable"`
	ChecksumContract checksumContract `json:"checksum_contract"`
}

type checksumContract struct {
	Supported []string `json:"supported"`
	Required  bool     `json:"required"`
}

// presignedPart is a presigned URL received from the v2 presign-batch endpoint.
type presignedPart struct {
	Number         int               `json:"number"`
	URL            string            `json:"url"`
	Size           int64             `json:"size"`
	ChecksumSHA256 string            `json:"checksum_sha256,omitempty"`
	Headers        map[string]string `json:"headers,omitempty"`
	ExpiresAt      time.Time         `json:"expires_at"`
	// SkipUpload marks an extent block whose content the object store
	// already holds (dedupe): the PUT is skipped and complete carries the
	// checksum alone.
	SkipUpload bool `json:"skip_upload,omitempty"`
}

// completePart is sent to the v2 complete endpoint.
type completePart struct {
	Number int    `json:"number"`
	ETag   string `json:"etag"`
	// Extent-layout sessions only: the slice this part published. Zero
	// values on a sequential session derive from the part number, the
	// session's part size, and its total size.
	Chunk uint32 `json:"chunk,omitempty"`
	Off   uint32 `json:"off,omitempty"`
	BOff  uint32 `json:"boff,omitempty"`
	Size  int64  `json:"size,omitempty"`
}

// ProgressFunc is called after each part upload completes.
// partNumber is 1-based, totalParts is the total count.
type ProgressFunc func(partNumber, totalParts int, bytesUploaded int64)

// DefaultSmallFileThreshold names the historical 50KB cutoff. It is kept
// for tests and for callers that want to size buffers around the typical
// small-file boundary. Do NOT use it as a fallback for the simple-PUT vs
// V2-multipart upload decision: when the server is configured below 50KB
// (DRIVE9_INLINE_THRESHOLD < 50000), a 50KB fallback would direct-PUT
// files the server then rejects with `missing X-Dat9-Part-Checksums`.
// Use Client.uploadThreshold which fails safe by forcing multipart when
// no server value has been negotiated.
const DefaultSmallFileThreshold = 50_000

const maxPresignedErrorBodyBytes = 64 << 10

func readPresignedErrorBody(resp *http.Response) []byte {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, maxPresignedErrorBodyBytes))
	return body
}

// uploadThreshold returns the cutoff between direct PUT and V2 multipart
// upload. Resolution order:
//  1. Per-Client override (c.smallFileThreshold > 0): used as-is. Tests pin
//     this; operators can also force a value when the server cannot be
//     reached at construction.
//  2. Server-advertised inline_threshold cached from a prior /v1/status
//     fetch. Treated as the source of truth in production.
//  3. Otherwise return 0, which forces every upload through V2 multipart.
//
// Returning 0 (rather than the historical 50KB fallback) is intentional:
// multipart is always accepted by the server regardless of its configured
// inline_threshold, while a fixed 50KB fallback breaks correctness when
// operators lower the server threshold below 50KB (the server then rejects
// the simple PUT with `missing X-Dat9-Part-Checksums`). The cost is that
// uploads issued before /v1/status warmup is observable spend extra RTTs
// going through initiate/presign/complete; once Warm or
// SmallFileThreshold has populated the cache, hot paths return the
// negotiated value and the optimization kicks in.
//
// This deliberately reads only the cached value rather than triggering a
// fresh /v1/status fetch on the upload hot path: callers wanting the
// server-advertised threshold should warm the cache once at startup via
// SmallFileThreshold or MaxUploadBytes. Hot-path fetches caused unrelated
// test fakes to flag GET /v1/status as an unexpected request and added a
// blocking RTT to every first upload before warmup.
func (c *Client) uploadThreshold(ctx context.Context) int64 {
	_ = ctx
	return c.CachedSmallFileThreshold()
}

// Upload concurrency limits, modeled after db9's memory-bounded approach:
//
//	parallelism = min(maxBufferBytes / partSize, maxConcurrency)
//
// This keeps total in-flight memory bounded regardless of part size.
const (
	uploadMaxConcurrency = 16
	uploadMaxBufferBytes = 256 * 1024 * 1024 // 256 MB
)

const (
	downloadParallelThreshold = 8 << 20
	downloadChunkSize         = 8 << 20
	downloadMaxConcurrency    = 8
)

var errReadTargetNoRedirect = errors.New("parallel download unavailable without redirect")

// IsReadTargetNoRedirect reports whether err indicates that a read target could
// not be resolved because the server returned an inline body or an extent
// layout hint instead of a redirect to a single object URL.
func IsReadTargetNoRedirect(err error) bool {
	return errors.Is(err, errReadTargetNoRedirect)
}

// DownloadSummary exposes the coarse-grained large-file download metrics that
// the CLI emits as a structured log event when CLI logging is enabled.
type DownloadSummary struct {
	Type           string    `json:"type"`
	Mode           string    `json:"mode"`
	Concurrency    int       `json:"concurrency"`
	ChunkSizeBytes int64     `json:"chunk_size_bytes"`
	RangeCount     int       `json:"range_count"`
	StartedAt      time.Time `json:"started_at"`
	FinishedAt     time.Time `json:"finished_at"`
	ElapsedSeconds float64   `json:"elapsed_seconds"`
	RemotePath     string    `json:"remote_path"`
	LocalPath      string    `json:"local_path"`
}

// UploadSummary exposes coarse-grained upload timings for CLI benchmark and
// diagnosis workflows.
type UploadSummary struct {
	Type               string    `json:"type"`
	Mode               string    `json:"mode"`
	StartedAt          time.Time `json:"started_at"`
	FinishedAt         time.Time `json:"finished_at"`
	ElapsedSeconds     float64   `json:"elapsed_seconds"`
	RemotePath         string    `json:"remote_path"`
	TotalBytes         int64     `json:"total_bytes"`
	PartSizeBytes      int64     `json:"part_size_bytes"`
	TotalParts         int       `json:"total_parts"`
	UploadedParts      int       `json:"uploaded_parts"`
	Parallelism        int       `json:"parallelism"`
	QuerySeconds       float64   `json:"query_seconds"`
	ChecksumSeconds    float64   `json:"checksum_seconds"`
	InitiateSeconds    float64   `json:"initiate_seconds"`
	ResumeSeconds      float64   `json:"resume_seconds"`
	PresignSeconds     float64   `json:"presign_seconds"`
	UploadSeconds      float64   `json:"upload_seconds"`
	CompleteSeconds    float64   `json:"complete_seconds"`
	DirectWriteSeconds float64   `json:"direct_write_seconds"`
}

type downloadRange struct {
	offset int64
	length int64
}

// ReadTarget captures a resolved object URL for S3-backed reads. Callers that
// read multiple ranges from the same open file can resolve this once and reuse
// it. If the presigned URL expires, ReadObjectRange returns an error matched by
// IsPresignExpired so callers can resolve a fresh target and retry.
type ReadTarget struct {
	ObjectURL string
}

type uploadBufferPool struct {
	size int64
	ch   chan []byte
}

type uploadDurationRecorder struct {
	nanos atomic.Int64
}

func (r *uploadDurationRecorder) Add(d time.Duration) {
	if r == nil || d <= 0 {
		return
	}
	r.nanos.Add(d.Nanoseconds())
}

func (r *uploadDurationRecorder) Seconds() float64 {
	if r == nil {
		return 0
	}
	return time.Duration(r.nanos.Load()).Seconds()
}

func uploadParallelism(partSize int64) int {
	if partSize <= 0 {
		partSize = s3client.PartSize
	}
	byMemory := int(uploadMaxBufferBytes / partSize)
	if byMemory < 1 {
		byMemory = 1
	}
	return min(byMemory, uploadMaxConcurrency)
}

func isForbiddenPresignedHeader(key string) bool {
	return strings.EqualFold(key, "host") ||
		strings.EqualFold(key, "authorization") ||
		strings.EqualFold(key, "x-dat9-actor")
}

// presignedChecksumHeader reports whether headers already carry a checksum
// header that the server signed into the presigned URL (S3 uses
// x-amz-checksum-crc32c; GCS uses x-goog-hash). Callers must not inject an
// additional x-amz-checksum-crc32c header when one of these is present, or the
// object store rejects the request for carrying an unsigned header.
func presignedChecksumHeader(headers map[string]string) bool {
	for k := range headers {
		if strings.EqualFold(k, "x-amz-checksum-crc32c") || strings.EqualFold(k, "x-goog-hash") {
			return true
		}
	}
	return false
}

func boundedUploadParallelism(partSize int64, partCount int) int {
	parallelism := uploadParallelism(partSize)
	if partCount > 0 && parallelism > partCount {
		parallelism = partCount
	}
	if parallelism < 1 {
		return 1
	}
	return parallelism
}

func checksumParallelism(partSize int64, partCount int) int {
	if partSize <= 0 {
		partSize = s3client.PartSize
	}
	byMemory := int(uploadMaxBufferBytes / partSize)
	if byMemory < 1 {
		byMemory = 1
	}
	return min(runtime.GOMAXPROCS(0), partCount, byMemory)
}

func newUploadBufferPool(bufferSize int64, count int) *uploadBufferPool {
	if bufferSize <= 0 {
		bufferSize = s3client.PartSize
	}
	if count < 1 {
		count = 1
	}
	ch := make(chan []byte, count)
	// Preallocate exactly one buffer per in-flight worker so uploads can reuse
	// memory across parts instead of allocating a fresh part-sized slice on each
	// iteration.
	for i := 0; i < count; i++ {
		ch <- make([]byte, bufferSize)
	}
	return &uploadBufferPool{size: bufferSize, ch: ch}
}

func (p *uploadBufferPool) get(ctx context.Context) ([]byte, error) {
	select {
	case buf := <-p.ch:
		return buf[:p.size], nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// put expects a buffer previously obtained from this pool via get(). When a
// caller returns a shortened view of that buffer, we restore its full length
// before enqueuing it again. If a non-pool buffer with insufficient capacity is
// passed in by mistake, drop it instead of panicking on the reslice.
func (p *uploadBufferPool) put(buf []byte) {
	if buf == nil {
		return
	}
	if int64(cap(buf)) < p.size {
		return
	}
	p.ch <- buf[:p.size]
}

// WriteStream uploads data from a reader. For small files (size < threshold),
// it does a direct PUT with body. For large files, it tries the v2 protocol
// (on-demand presign, no upfront checksum) first, falling back to v1 on 404.
func (c *Client) WriteStream(ctx context.Context, path string, r io.Reader, size int64, progress ProgressFunc) error {
	_, err := c.WriteStreamWithSummary(ctx, path, r, size, progress)
	return err
}

// WriteOption configures an upload written via WriteStreamWithSummary.
type WriteOption func(*writeOptions)

type writeOptions struct {
	tags         map[string]string
	description  string
	layout       ContentLayout
	targetLayout ContentLayout
	// multipartOnly keeps a non-empty seekable upload off the direct-PUT
	// branch, which materializes the whole reader before sending.
	multipartOnly bool
}

// applyWriteOptions folds opts into the option struct. It ignores nil options
// so a caller can pass an optional WriteOption through unchanged.
func applyWriteOptions(opts []WriteOption) writeOptions {
	var o writeOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	return o
}

// WithTags sets file tags for the upload.
func WithTags(tags map[string]string) WriteOption {
	return func(o *writeOptions) {
		o.tags = tags
	}
}

// WithDescription sets a file description for the upload.
func WithDescription(description string) WriteOption {
	return func(o *writeOptions) {
		o.description = description
	}
}

// WithMultipartOnly routes a seekable upload through the multipart/v2
// transfer path even when it fits the server's inline (direct-PUT) threshold.
// The direct branch reads the WHOLE reader into memory before sending, which
// defeats a caller that deliberately staged a large body off-heap (a spill
// file). Layout routing — extent vs classic, and their fallbacks — is
// unchanged. Zero-length uploads keep their direct path.
func WithMultipartOnly() WriteOption {
	return func(o *writeOptions) {
		o.multipartOnly = true
	}
}

// WithContentLayout requests an explicit physical layout (ContentLayoutExtent
// or ContentLayoutSingle) for the upload, overriding the default size-based
// selection.
func WithContentLayout(layout ContentLayout) WriteOption {
	return func(o *writeOptions) {
		o.layout = layout
	}
}

// WithTargetLayout supplies the already-observed ContentLayout of an existing
// destination so an overwrite avoids a speculative layout-mismatch round trip
// while leaving fresh-file layout selection automatic.
func WithTargetLayout(layout ContentLayout) WriteOption {
	return func(o *writeOptions) {
		o.targetLayout = layout
	}
}

func validateRequestedWriteLayout(layout ContentLayout) error {
	switch layout {
	case "", ContentLayoutSingle, ContentLayoutExtent:
		return nil
	default:
		return fmt.Errorf("layout must be %q or %q, got %q", ContentLayoutSingle, ContentLayoutExtent, layout)
	}
}

// WriteStreamWithTags uploads data from a reader and applies tags to the
// resulting file revision.
func (c *Client) WriteStreamWithTags(ctx context.Context, path string, r io.Reader, size int64, progress ProgressFunc, tags map[string]string) error {
	_, err := c.WriteStreamWithSummary(ctx, path, r, size, progress, WithTags(tags))
	return err
}

// WriteStreamWithSummary uploads data from a reader and returns coarse-grained
// phase timings for the completed upload.
func (c *Client) WriteStreamWithSummary(ctx context.Context, path string, r io.Reader, size int64, progress ProgressFunc, opts ...WriteOption) (*UploadSummary, error) {
	o := applyWriteOptions(opts)
	return c.writeStreamConditionalWithOptionsAndSummary(ctx, path, r, size, progress, -1, o, "", nil)
}

// WriteStreamConditionalWithOptions is WriteStreamWithSummary with a
// compare-and-set precondition on the destination: expectedRevision < 0 is
// unconditional, 0 requires the path to be absent (create-only), and a
// positive value requires exactly that revision. It exists so a caller that
// stages a body can commit it atomically AND under a precondition — the
// plain conditional writers only take byte slices or no write options.
func (c *Client) WriteStreamConditionalWithOptions(ctx context.Context, path string, r io.Reader, size int64, progress ProgressFunc, expectedRevision int64, opts ...WriteOption) error {
	o := applyWriteOptions(opts)
	_, err := c.writeStreamConditionalWithOptionsAndSummary(ctx, path, r, size, progress, expectedRevision, o, "", nil)
	return err
}

// WriteStreamWithSummaryAndTags uploads data from a reader, applies tags to
// the resulting file revision, and returns coarse-grained phase timings.
func (c *Client) WriteStreamWithSummaryAndTags(ctx context.Context, path string, r io.Reader, size int64, progress ProgressFunc, tags map[string]string) (*UploadSummary, error) {
	return c.WriteStreamWithSummary(ctx, path, r, size, progress, WithTags(tags))
}

// WriteStreamWithSummaryAndDescription is like WriteStreamWithSummary but also
// sends a file description to the server.
func (c *Client) WriteStreamWithSummaryAndDescription(ctx context.Context, path string, r io.Reader, size int64, progress ProgressFunc, description string) (*UploadSummary, error) {
	return c.WriteStreamWithSummary(ctx, path, r, size, progress, WithDescription(description))
}

// WriteStreamConditional uploads data from a reader with optional CAS semantics.
func (c *Client) WriteStreamConditional(ctx context.Context, path string, r io.Reader, size int64, progress ProgressFunc, expectedRevision int64) error {
	_, err := c.writeStreamConditionalWithSummary(ctx, path, r, size, progress, expectedRevision, nil, "", "")
	return err
}

// ErrResourceMismatch reports a publication refused because the path's
// current occupant is not the expected resource object.
var ErrResourceMismatch = errors.New("path occupant is not the expected resource")

type expectedResourceCtxKey struct{}

type completedResourceSinkKey struct{}

// WithCompletedResourceSink installs a sink receiving the resource
// identity echoed by a completed upload (when the server sends one).
func WithCompletedResourceSink(ctx context.Context, sink *string) context.Context {
	return context.WithValue(ctx, completedResourceSinkKey{}, sink)
}

func completedResourceSinkOf(ctx context.Context) *string {
	v, _ := ctx.Value(completedResourceSinkKey{}).(*string)
	return v
}

type completedRevisionSinkKey struct{}

// WithCompletedRevisionSink installs a sink receiving the revision the
// SERVER attributes to this context's completed upload (when the server
// echoes one). Unlike a follow-up stat — which can observe a foreign
// writer's later publication — the echoed revision is attributable to
// exactly the publication the completion acknowledges.
func WithCompletedRevisionSink(ctx context.Context, sink *int64) context.Context {
	return context.WithValue(ctx, completedRevisionSinkKey{}, sink)
}

func completedRevisionSinkOf(ctx context.Context) *int64 {
	v, _ := ctx.Value(completedRevisionSinkKey{}).(*int64)
	return v
}

// WithExpectedResource binds a context's publications to the object's
// resource identity: every upload initiate (and extent PATCH) under the
// context carries X-Dat9-Expected-Resource, so the server can refuse a
// publication into a replacement whose revision merely equals the saved
// one. An empty ID leaves the context unbound.
func WithExpectedResource(ctx context.Context, resourceID string) context.Context {
	if resourceID == "" {
		return ctx
	}
	return context.WithValue(ctx, expectedResourceCtxKey{}, resourceID)
}

func expectedResourceOf(ctx context.Context) string {
	v, _ := ctx.Value(expectedResourceCtxKey{}).(string)
	return v
}

// WriteStreamConditionalExpectedResource binds the conditional upload to
// the object's resource identity in addition to the revision (see
// WithExpectedResource). A server answer of 409 Conflict while bound is
// reported as ErrResourceMismatch.
func (c *Client) WriteStreamConditionalExpectedResource(ctx context.Context, path string, r io.Reader, size int64, progress ProgressFunc, expectedRevision int64, expectedResourceID string) error {
	err := c.WriteStreamConditional(WithExpectedResource(ctx, expectedResourceID), path, r, size, progress, expectedRevision)
	if err == nil {
		return nil
	}
	var se *StatusError
	// 412 (precondition) is the identity refusal; 409 stays an ordinary
	// revision conflict on the SAME object — conflating them abandoned
	// recoverable state on a normal CAS retry.
	if expectedResourceID != "" && errors.As(err, &se) && se.StatusCode == http.StatusPreconditionFailed {
		return fmt.Errorf("%s: %w", path, ErrResourceMismatch)
	}
	return err
}

// WriteStreamConditionalWithChecksum performs one fresh conditional upload,
// supplies the trusted whole-file checksum to Multipart Complete, and rereads
// the committed Stat. Direct PUT ignores the supplied checksum because the
// Server computes it from the received bytes.
func (c *Client) WriteStreamConditionalWithChecksum(ctx context.Context, path string, r io.Reader, size int64, progress ProgressFunc, expectedRevision int64, checksumSHA256 string) (*StatResult, error) {
	return c.writeStreamConditionalWithChecksumAndPreCompleteCheck(ctx, path, r, size, progress, expectedRevision, checksumSHA256, nil)
}

// WriteStreamConditionalWithChecksumAndPreCompleteCheck performs a Migration
// upload whose check runs after every source read and before direct PUT or
// Multipart Complete. A check failure prevents the attempt from committing.
func (c *Client) WriteStreamConditionalWithChecksumAndPreCompleteCheck(ctx context.Context, path string, r io.Reader, size int64, progress ProgressFunc, expectedRevision int64, checksumSHA256 string, preCompleteCheck func() error) (*StatResult, error) {
	if preCompleteCheck == nil {
		return nil, errors.New("pre-Complete check is required")
	}
	return c.writeStreamConditionalWithChecksumAndPreCompleteCheck(ctx, path, r, size, progress, expectedRevision, checksumSHA256, preCompleteCheck)
}

type commitAttemptError struct {
	err error
}

func (e *commitAttemptError) Error() string { return e.err.Error() }
func (e *commitAttemptError) Unwrap() error { return e.err }

func markCommitAttempt(err error) error {
	if err == nil || IsCommitAttempted(err) {
		return err
	}
	return &commitAttemptError{err: err}
}

// IsCommitAttempted reports whether err occurred after the Client dispatched a
// direct conditional write or multipart Complete request.
func IsCommitAttempted(err error) bool {
	var attempted *commitAttemptError
	return errors.As(err, &attempted)
}

func (c *Client) writeStreamConditionalWithChecksumAndPreCompleteCheck(ctx context.Context, path string, r io.Reader, size int64, progress ProgressFunc, expectedRevision int64, checksumSHA256 string, preCompleteCheck func() error) (*StatResult, error) {
	if expectedRevision < 0 {
		return nil, fmt.Errorf("expected revision must be zero for create or positive for update")
	}
	if _, err := c.writeStreamConditionalWithSummaryAndPreCompleteCheck(ctx, path, r, size, progress, expectedRevision, nil, "", checksumSHA256, preCompleteCheck); err != nil {
		return nil, err
	}
	stat, err := c.StatCtx(ctx, path)
	if err != nil {
		return nil, markCommitAttempt(fmt.Errorf("stat completed upload: %w", err))
	}
	return stat, nil
}

// WriteMultipartStreamConditional uploads a seekable stream through the
// multipart protocol regardless of the negotiated small-file threshold. It is
// intended for spill-file callers that must preserve an off-heap invariant and
// therefore cannot use the direct-PUT path, which materializes the full reader
// into memory before sending.
func (c *Client) WriteMultipartStreamConditional(ctx context.Context, path string, ra io.ReaderAt, size int64, progress ProgressFunc, expectedRevision int64) error {
	if err := validateFSPath(path); err != nil {
		return err
	}
	if size <= 0 {
		return fmt.Errorf("multipart upload requires positive size")
	}
	summary := &UploadSummary{
		Type:       "upload_summary",
		StartedAt:  time.Now(),
		RemotePath: path,
		TotalBytes: size,
	}
	err := c.writeStreamV2WithSummary(ctx, path, ra, size, progress, expectedRevision, summary, nil, "", "")
	if err == errV2NotAvailable && expectedResourceOf(ctx) != "" {
		// The publication is IDENTITY-BOUND; the V1 surface cannot carry
		// the precondition, so silently publishing through it would
		// unbind the operation. Refuse instead.
		return fmt.Errorf("%s: %w (v1 fallback cannot carry the identity binding)", path, ErrResourceMismatch)
	}
	if err == errV2NotAvailable {
		err = c.writeStreamV1WithSummary(ctx, path, ra, size, progress, expectedRevision, summary, nil, "", "")
	}
	return err
}

func (c *Client) writeStreamConditionalWithSummary(ctx context.Context, path string, r io.Reader, size int64, progress ProgressFunc, expectedRevision int64, tags map[string]string, description, checksumSHA256 string) (*UploadSummary, error) {
	return c.writeStreamConditionalWithSummaryAndPreCompleteCheck(ctx, path, r, size, progress, expectedRevision, tags, description, checksumSHA256, nil)
}

func (c *Client) writeStreamConditionalWithSummaryAndPreCompleteCheck(ctx context.Context, path string, r io.Reader, size int64, progress ProgressFunc, expectedRevision int64, tags map[string]string, description, checksumSHA256 string, preCompleteCheck func() error) (*UploadSummary, error) {
	return c.writeStreamConditionalWithOptionsAndSummary(ctx, path, r, size, progress, expectedRevision, writeOptions{
		tags:        tags,
		description: description,
	}, checksumSHA256, preCompleteCheck)
}

func (c *Client) writeStreamConditionalWithOptionsAndSummary(ctx context.Context, path string, r io.Reader, size int64, progress ProgressFunc, expectedRevision int64, opts writeOptions, checksumSHA256 string, preCompleteCheck func() error) (*UploadSummary, error) {
	if err := c.validateViewDescription(opts.description); err != nil {
		return nil, err
	}
	// Validate before the threshold fetch and any checksum work so a bad
	// path fails fast without a round trip or wasted CPU.
	if err := validateFSPath(path); err != nil {
		return nil, err
	}
	if err := validateRequestedWriteLayout(opts.layout); err != nil {
		return nil, err
	}
	if err := validateWholeChecksumSHA256(checksumSHA256); err != nil {
		return nil, err
	}
	// Large uploads only send tags on complete, but validation must happen
	// before any initiate/presign/upload work so invalid tags fail early.
	if err := validateTags(opts.tags); err != nil {
		return nil, err
	}
	if opts.layout == ContentLayoutExtent && checksumSHA256 != "" {
		return nil, fmt.Errorf("whole-file checksum_sha256 is not supported with layout=%q", ContentLayoutExtent)
	}
	threshold := c.uploadThreshold(ctx)
	summary := &UploadSummary{
		Type:       "upload_summary",
		StartedAt:  time.Now(),
		RemotePath: path,
		TotalBytes: size,
	}

	forceExtent := opts.layout == ContentLayoutExtent || (opts.layout == "" && opts.targetLayout == ContentLayoutExtent && checksumSHA256 == "")
	// useDirectPUT picks the simple-PUT path. When threshold == 0 (no server
	// value negotiated yet) we must NOT direct-PUT non-empty files, since
	// the server may be configured below the historical 50KB default and
	// would reject the simple PUT with `missing X-Dat9-Part-Checksums`.
	// Multipart is always accepted, so we route any non-zero-size upload
	// through it until /v1/status warmup populates the cache. Zero-byte
	// files keep using simple PUT unless targeting extent layout.
	// A spill-file caller cannot use the direct branch: it reads the whole
	// reader into memory (io.ReadAll below), which is exactly what the caller
	// staged to disk to avoid.
	forceMultipart := opts.multipartOnly && size > 0
	useDirectPUT := !forceExtent && !forceMultipart && (size == 0 || (threshold > 0 && size < threshold))
	if useDirectPUT {
		summary.Mode = "direct_put"
		summary.PartSizeBytes = size
		summary.TotalParts = 1
		summary.UploadedParts = 1
		summary.Parallelism = 1
		// Small file: direct PUT with body
		directWriteStart := time.Now()
		data, err := io.ReadAll(r)
		if err != nil {
			return nil, fmt.Errorf("read data: %w", err)
		}
		if err := runPreCompleteCheck(ctx, preCompleteCheck); err != nil {
			return nil, err
		}
		_, err = c.writeCtxConditionalDirectOnly(ctx, path, data, expectedRevision, opts.tags, opts.description)
		if err != nil && opts.layout != ContentLayoutSingle && checksumSHA256 == "" && mayBeExtentDirectWriteRejection(err, expectedRevision) {
			if st, statErr := c.StatCtx(ctx, path); statErr == nil && st != nil && !st.IsDir && st.ContentLayout == ContentLayoutExtent {
				if _, eerr := c.writeExtentBytesConditional(ctx, path, data, expectedRevision, opts.tags, opts.description, summary, nil); eerr != nil {
					return nil, eerr
				}
				return finishUploadSummary(summary), nil
			}
		}
		if err != nil {
			return nil, err
		}
		summary.DirectWriteSeconds = time.Since(directWriteStart).Seconds()
		return finishUploadSummary(summary), nil
	}

	if forceExtent && (size == 0 || (threshold > 0 && size < threshold)) {
		if _, ok := r.(io.ReaderAt); !ok {
			data, err := io.ReadAll(r)
			if err != nil {
				return nil, fmt.Errorf("read data: %w", err)
			}
			if int64(len(data)) != size {
				return nil, fmt.Errorf("read data: got %d bytes, want %d", len(data), size)
			}
			if _, err := c.writeExtentBytesConditional(ctx, path, data, expectedRevision, opts.tags, opts.description, summary, preCompleteCheck); err != nil {
				return nil, err
			}
			return finishUploadSummary(summary), nil
		}
		if size == 0 {
			if _, err := c.writeExtentBytesConditional(ctx, path, nil, expectedRevision, opts.tags, opts.description, summary, preCompleteCheck); err != nil {
				return nil, err
			}
			return finishUploadSummary(summary), nil
		}
	}

	ra, ok := r.(io.ReaderAt)
	if !ok {
		return nil, fmt.Errorf("large uploads require an io.ReaderAt (seekable source)")
	}

	wantExtent := forceExtent || (checksumSHA256 == "" && opts.layout != ContentLayoutSingle && opts.targetLayout != ContentLayoutSingle)
	var err error
	if wantExtent {
		err = c.writeStreamExtentOrClassicV2WithSummary(ctx, path, ra, size, progress, expectedRevision, summary, opts.tags, opts.description, preCompleteCheck, opts.layout == ContentLayoutExtent)
	} else {
		err = c.writeStreamV2WithSummaryAndPreCompleteCheck(ctx, path, ra, size, progress, expectedRevision, summary, opts.tags, opts.description, checksumSHA256, preCompleteCheck)
	}
	if err == errV2NotAvailable && expectedResourceOf(ctx) != "" {
		// Identity-bound publication: the V1 surface cannot carry the
		// precondition — refuse instead of silently unbinding.
		return nil, fmt.Errorf("%s: %w (v1 fallback cannot carry the identity binding)", path, ErrResourceMismatch)
	}
	if err == errV2NotAvailable && opts.layout != ContentLayoutExtent {
		// Server doesn't support v2 — fall back to v1.
		if err := c.writeStreamV1WithSummaryAndPreCompleteCheck(ctx, path, ra, size, progress, expectedRevision, summary, opts.tags, opts.description, checksumSHA256, preCompleteCheck); err != nil {
			return nil, err
		}
		return finishUploadSummary(summary), nil
	}
	if err != nil {
		return nil, err
	}
	return finishUploadSummary(summary), nil
}

// errV2NotAvailable is a sentinel indicating the server returned 404 for
// the v2 initiate endpoint, so the caller should fall back to v1.
var errV2NotAvailable = fmt.Errorf("v2 upload API not available")

func validateWholeChecksumSHA256(checksum string) error {
	if checksum == "" {
		return nil
	}
	if len(checksum) != 64 {
		return fmt.Errorf("checksum_sha256 must be 64 lowercase hexadecimal characters")
	}
	for i := range len(checksum) {
		char := checksum[i]
		if (char < '0' || char > '9') && (char < 'a' || char > 'f') {
			return fmt.Errorf("checksum_sha256 must be 64 lowercase hexadecimal characters")
		}
	}
	return nil
}

func finishUploadSummary(summary *UploadSummary) *UploadSummary {
	if summary == nil {
		return nil
	}
	summary.FinishedAt = time.Now()
	summary.ElapsedSeconds = summary.FinishedAt.Sub(summary.StartedAt).Seconds()
	return summary
}

func (c *Client) writeStreamV1WithSummary(ctx context.Context, path string, ra io.ReaderAt, size int64, progress ProgressFunc, expectedRevision int64, summary *UploadSummary, tags map[string]string, description, checksumSHA256 string) error {
	return c.writeStreamV1WithSummaryAndPreCompleteCheck(ctx, path, ra, size, progress, expectedRevision, summary, tags, description, checksumSHA256, nil)
}

func (c *Client) writeStreamV1WithSummaryAndPreCompleteCheck(ctx context.Context, path string, ra io.ReaderAt, size int64, progress ProgressFunc, expectedRevision int64, summary *UploadSummary, tags map[string]string, description, checksumSHA256 string, preCompleteCheck func() error) error {
	if err := validateTags(tags); err != nil {
		return err
	}
	if summary != nil {
		summary.Mode = "multipart_v1"
	}

	checksumStart := time.Now()
	checksums, err := computePartChecksumsFromReaderAt(ra, size, s3client.PartSize)
	if err != nil {
		return fmt.Errorf("compute part checksums: %w", err)
	}
	if summary != nil {
		summary.ChecksumSeconds = time.Since(checksumStart).Seconds()
	}

	initiateStart := time.Now()
	plan, err := c.initiateUpload(ctx, path, size, checksums, expectedRevision, description)
	if err != nil {
		return err
	}
	if summary != nil {
		summary.InitiateSeconds = time.Since(initiateStart).Seconds()
		stdPartSize := plan.PartSize
		if stdPartSize <= 0 && len(plan.Parts) > 0 {
			stdPartSize = plan.Parts[0].Size
		}
		if stdPartSize <= 0 {
			stdPartSize = s3client.PartSize
		}
		summary.PartSizeBytes = stdPartSize
		summary.TotalParts = len(plan.Parts)
		summary.UploadedParts = len(plan.Parts)
		summary.Parallelism = boundedUploadParallelism(stdPartSize, len(plan.Parts))
	}

	uploadStart := time.Now()
	if err := c.uploadPartsOnly(ctx, plan, ra, progress); err != nil {
		return err
	}
	if summary != nil {
		summary.UploadSeconds = time.Since(uploadStart).Seconds()
	}
	if err := runPreCompleteCheck(ctx, preCompleteCheck); err != nil {
		return err
	}

	completeStart := time.Now()
	if err := c.completeUploadWithOptions(ctx, plan.UploadID, tags, checksumSHA256); err != nil {
		return err
	}
	if summary != nil {
		summary.CompleteSeconds = time.Since(completeStart).Seconds()
	}
	return nil
}

func (c *Client) writeStreamExtentOrClassicV2WithSummary(ctx context.Context, path string, ra io.ReaderAt, size int64, progress ProgressFunc, expectedRevision int64, summary *UploadSummary, tags map[string]string, description string, preCompleteCheck func() error, explicitExtent bool) error {
	if err := validateTags(tags); err != nil {
		return err
	}
	initiateStart := time.Now()
	plan, err := c.initiateUploadV2WithLayout(ctx, path, size, expectedRevision, description, string(ContentLayoutExtent))
	if err != nil {
		if !explicitExtent && isExtentLayoutMismatchError(err) {
			// Target exists with sticky classic layout: update in place without conversion.
			return c.writeStreamV2WithSummaryAndPreCompleteCheck(ctx, path, ra, size, progress, expectedRevision, summary, tags, description, "", preCompleteCheck)
		}
		return err
	}
	if summary != nil {
		summary.InitiateSeconds = time.Since(initiateStart).Seconds()
	}
	if isExtentUploadPlan(plan) || (explicitExtent && plan.Key == "") {
		err := c.uploadExtentSequentialWithSummary(ctx, plan, ra, size, progress, summary, tags, preCompleteCheck)
		if err != nil {
			c.abortUploadV2BestEffort(ctx, plan.UploadID)
			if !explicitExtent && errors.Is(err, errExtentPresignUnsupported) {
				// Store cannot mint length-bounded block PUTs (e.g. Azure): fall back to classic V2.
				return c.writeStreamV2WithSummaryAndPreCompleteCheck(ctx, path, ra, size, progress, expectedRevision, summary, tags, description, "", preCompleteCheck)
			}
			return err
		}
		return nil
	}
	if explicitExtent {
		c.abortUploadV2BestEffort(ctx, plan.UploadID)
		return fmt.Errorf("server ignored layout=extent on %s", path)
	}
	// Legacy/local servers ignore layout="extent" and answer a classic V2 plan:
	// drive the already-initiated classic session without re-initiating.
	return c.uploadClassicPlanV2WithSummary(ctx, plan, ra, progress, summary, tags, "", preCompleteCheck)
}

func (c *Client) writeStreamV2WithSummary(ctx context.Context, path string, ra io.ReaderAt, size int64, progress ProgressFunc, expectedRevision int64, summary *UploadSummary, tags map[string]string, description, checksumSHA256 string) error {
	return c.writeStreamV2WithSummaryAndPreCompleteCheck(ctx, path, ra, size, progress, expectedRevision, summary, tags, description, checksumSHA256, nil)
}

func (c *Client) writeStreamV2WithSummaryAndPreCompleteCheck(ctx context.Context, path string, ra io.ReaderAt, size int64, progress ProgressFunc, expectedRevision int64, summary *UploadSummary, tags map[string]string, description, checksumSHA256 string, preCompleteCheck func() error) error {
	if err := validateTags(tags); err != nil {
		return err
	}
	initiateStart := time.Now()
	plan, err := c.initiateUploadV2(ctx, path, size, expectedRevision, description)
	if err != nil {
		return err
	}
	if summary != nil {
		summary.InitiateSeconds = time.Since(initiateStart).Seconds()
	}
	return c.uploadClassicPlanV2WithSummary(ctx, plan, ra, progress, summary, tags, checksumSHA256, preCompleteCheck)
}

func (c *Client) uploadClassicPlanV2WithSummary(ctx context.Context, plan *uploadPlanV2, ra io.ReaderAt, progress ProgressFunc, summary *UploadSummary, tags map[string]string, checksumSHA256 string, preCompleteCheck func() error) error {
	if summary != nil {
		summary.Mode = "multipart_v2"
		summary.PartSizeBytes = plan.PartSize
		summary.TotalParts = plan.TotalParts
		summary.UploadedParts = plan.TotalParts
		summary.Parallelism = boundedUploadParallelism(plan.PartSize, plan.TotalParts)
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	// Pipelined presign: feed presigned URLs into a buffered channel.
	parallelism := boundedUploadParallelism(plan.PartSize, plan.TotalParts)
	presignCh := make(chan presignedPart, parallelism)
	presignErrCh := make(chan error, 1)
	presignRecorder := &uploadDurationRecorder{}

	go func() {
		c.presignPipeline(ctx, plan, parallelism, presignCh, presignErrCh, presignRecorder)
	}()

	// Upload parts, collecting ETags for the complete call.
	uploadStart := time.Now()
	parts, err := c.uploadPartsV2(ctx, plan, ra, presignCh, presignErrCh, presignRecorder, progress)
	if err != nil {
		c.abortUploadV2BestEffort(ctx, plan.UploadID)
		return err
	}
	if summary != nil {
		summary.UploadSeconds = time.Since(uploadStart).Seconds()
		summary.PresignSeconds = presignRecorder.Seconds()
	}
	if err := runPreCompleteCheck(ctx, preCompleteCheck); err != nil {
		c.abortUploadV2BestEffort(ctx, plan.UploadID)
		return err
	}

	completeStart := time.Now()
	if err := c.completeUploadV2WithOptions(ctx, plan.UploadID, parts, tags, checksumSHA256); err != nil {
		// Complete failed (network error, 5xx, 409, 410) — best-effort abort
		// to avoid leaving orphaned multipart uploads / upload rows.
		c.abortUploadV2BestEffort(ctx, plan.UploadID)
		return err
	}
	if summary != nil {
		summary.CompleteSeconds = time.Since(completeStart).Seconds()
	}
	return nil
}

func runPreCompleteCheck(ctx context.Context, check func() error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if check == nil {
		return nil
	}
	if err := check(); err != nil {
		return fmt.Errorf("pre-Complete check: %w", err)
	}
	return ctx.Err()
}

type uploadInitiateRequest struct {
	Path             string   `json:"path"`
	TotalSize        int64    `json:"total_size"`
	PartChecksums    []string `json:"part_checksums"`
	ExpectedRevision *int64   `json:"expected_revision,omitempty"`
	Description      string   `json:"description,omitempty"`
}

type uploadResumeRequest struct {
	PartChecksums []string `json:"part_checksums"`
}

func expectedRevisionField(expectedRevision int64) *int64 {
	if expectedRevision < 0 {
		return nil
	}
	rev := expectedRevision
	return &rev
}

func (c *Client) initiateUpload(ctx context.Context, path string, size int64, checksums []string, expectedRevision int64, description string) (UploadPlan, error) {
	plan, resp, err := c.initiateUploadByBody(ctx, path, size, checksums, expectedRevision, description)
	if err == nil {
		return plan, nil
	}
	if resp != nil {
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusMethodNotAllowed {
			return c.initiateUploadLegacy(ctx, path, size, checksums, expectedRevision, description)
		}
		if resp.StatusCode == http.StatusBadRequest && strings.Contains(strings.ToLower(err.Error()), "unknown upload action") {
			return c.initiateUploadLegacy(ctx, path, size, checksums, expectedRevision, description)
		}
		return UploadPlan{}, err
	}
	return UploadPlan{}, err
}

func (c *Client) initiateUploadByBody(ctx context.Context, path string, size int64, checksums []string, expectedRevision int64, description string) (UploadPlan, *http.Response, error) {
	if err := validateFSPath(path); err != nil {
		return UploadPlan{}, nil, err
	}
	body, err := json.Marshal(uploadInitiateRequest{
		Path:             path,
		TotalSize:        size,
		PartChecksums:    checksums,
		ExpectedRevision: expectedRevisionField(expectedRevision),
		Description:      description,
	})
	if err != nil {
		return UploadPlan{}, nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/v1/uploads/initiate", bytes.NewReader(body))
	if err != nil {
		return UploadPlan{}, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.do(req)
	if err != nil {
		return UploadPlan{}, nil, err
	}
	if resp.StatusCode != http.StatusAccepted {
		return UploadPlan{}, resp, readError(resp)
	}
	var plan UploadPlan
	if err := json.NewDecoder(resp.Body).Decode(&plan); err != nil {
		_ = resp.Body.Close()
		return UploadPlan{}, nil, fmt.Errorf("decode upload plan: %w", err)
	}
	_ = resp.Body.Close()
	return plan, nil, nil
}

func (c *Client) initiateUploadLegacy(ctx context.Context, path string, size int64, checksums []string, expectedRevision int64, description string) (UploadPlan, error) {
	req, err := c.newFSRequest(ctx, http.MethodPut, path, "", http.NoBody)
	if err != nil {
		return UploadPlan{}, err
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set("X-Dat9-Content-Length", fmt.Sprintf("%d", size))
	if len(checksums) > 0 {
		req.Header.Set("X-Dat9-Part-Checksums", strings.Join(checksums, ","))
	}
	if expectedRevision >= 0 {
		req.Header.Set("X-Dat9-Expected-Revision", fmt.Sprintf("%d", expectedRevision))
	}
	if description != "" {
		req.Header.Set("X-Dat9-Description", description)
	}

	resp, err := c.do(req)
	if err != nil {
		return UploadPlan{}, err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusAccepted {
		return UploadPlan{}, readError(resp)
	}

	var plan UploadPlan
	if err := json.NewDecoder(resp.Body).Decode(&plan); err != nil {
		return UploadPlan{}, fmt.Errorf("decode upload plan: %w", err)
	}
	return plan, nil
}

func (c *Client) uploadPartsOnly(ctx context.Context, plan UploadPlan, ra io.ReaderAt, progress ProgressFunc) error {
	stdPartSize := plan.PartSize
	if stdPartSize <= 0 && len(plan.Parts) > 0 {
		stdPartSize = plan.Parts[0].Size
	}
	if stdPartSize <= 0 {
		stdPartSize = s3client.PartSize
	}
	maxConcurrency := boundedUploadParallelism(stdPartSize, len(plan.Parts))
	bufferPool := newUploadBufferPool(stdPartSize, maxConcurrency)

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	errCh := make(chan error, 1)
	sem := make(chan struct{}, maxConcurrency)
	var wg sync.WaitGroup

	for _, part := range plan.Parts {
		// Check for prior upload errors before spawning more work
		select {
		case err := <-errCh:
			cancel()
			wg.Wait()
			return err
		default:
		}

		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			wg.Wait()
			return ctx.Err()
		}

		wg.Add(1)
		go func(p PartURL) {
			defer wg.Done()
			defer func() { <-sem }()

			fullBuf, err := bufferPool.get(ctx)
			if err != nil {
				return
			}
			defer bufferPool.put(fullBuf)

			data := fullBuf[:p.Size]
			offset := int64(p.Number-1) * stdPartSize
			n, err := ra.ReadAt(data, offset)
			if err != nil && err != io.EOF {
				select {
				case errCh <- fmt.Errorf("read part %d: %w", p.Number, err):
				default:
				}
				cancel()
				return
			}
			if int64(n) != p.Size {
				select {
				case errCh <- fmt.Errorf("short read for part %d: got %d want %d", p.Number, n, p.Size):
				default:
				}
				cancel()
				return
			}

			_, err = c.uploadOnePart(ctx, p, data)
			if err != nil {
				select {
				case errCh <- fmt.Errorf("part %d: %w", p.Number, err):
				default:
				}
				cancel()
				return
			}

			if progress != nil {
				progress(p.Number, len(plan.Parts), p.Size)
			}
		}(part)
	}

	wg.Wait()

	select {
	case err := <-errCh:
		return err
	default:
	}

	return nil
}

// uploadOnePart PUTs data to a presigned URL and returns the ETag.
func (c *Client) uploadOnePart(ctx context.Context, part PartURL, data []byte) (string, error) {
	checksum := part.ChecksumCRC32C
	if checksum == "" {
		// No pre-computed checksum — compute CRC32C now.
		checksum = computeCRC32C(data)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPut, part.URL, bytes.NewReader(data))
	if err != nil {
		return "", err
	}
	for k, v := range part.Headers {
		if isForbiddenPresignedHeader(k) {
			continue
		}
		req.Header.Set(k, v)
	}
	req.ContentLength = int64(len(data))
	// Only inject the S3-style CRC32C header when the server did not already
	// presign a checksum header. Non-S3 backends (e.g. GCS) sign CRC32C into
	// x-goog-hash instead; adding x-amz-checksum-crc32c on top of that makes the
	// request fail with 400 "Header must be signed".
	if !presignedChecksumHeader(part.Headers) {
		req.Header.Set("x-amz-checksum-crc32c", checksum)
	}

	resp, err := c.doPresigned(req) // Direct to S3, no auth header
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode >= 300 {
		body := readPresignedErrorBody(resp)
		return "", fmt.Errorf("HTTP %d: %s", resp.StatusCode, string(body))
	}

	return resp.Header.Get("ETag"), nil
}

// completeUpload notifies the server that all parts are uploaded.
// No body needed — server rebuilds the part list via S3 ListParts.
func (c *Client) completeUpload(ctx context.Context, uploadID string) error {
	return c.completeUploadWithOptions(ctx, uploadID, nil, "")
}

// completeUploadWithTags notifies the server that all parts are uploaded and,
// when tags is non-nil, includes a replacement tag set in the complete payload.
// Passing nil preserves any existing tags on the file; passing a non-nil empty
// map requests clearing all existing tags.
func (c *Client) completeUploadWithTags(ctx context.Context, uploadID string, tags map[string]string) error {
	return c.completeUploadWithOptions(ctx, uploadID, tags, "")
}

func (c *Client) completeUploadWithOptions(ctx context.Context, uploadID string, tags map[string]string, checksumSHA256 string) error {
	var body io.Reader
	if tags != nil || checksumSHA256 != "" {
		if err := validateTags(tags); err != nil {
			return err
		}
		payload, err := json.Marshal(struct {
			Tags           map[string]string `json:"tags"`
			ChecksumSHA256 string            `json:"checksum_sha256,omitempty"`
		}{Tags: tags, ChecksumSHA256: checksumSHA256})
		if err != nil {
			return err
		}
		body = bytes.NewReader(payload)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		c.baseURL+"/v1/uploads/"+uploadID+"/complete", body)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := c.do(req)
	if err != nil {
		return markCommitAttempt(err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode >= 300 {
		return markCommitAttempt(readError(resp))
	}
	// The server may echo the landed object's resource identity and committed
	// revision: publish both to any bound writer so a post-upload stat outage
	// cannot lose ownership or CAS preconditions.
	id, rev := completedEchoOf(resp)
	if id != "" {
		if out := completedResourceSinkOf(ctx); out != nil {
			*out = id
		}
	}
	if rev > 0 {
		if out := completedRevisionSinkOf(ctx); out != nil {
			*out = rev
		}
	}
	return nil
}

// completedEchoOf decodes a completion response's echo block once: the
// landed object's resource identity and, when the server attributes one,
// the revision of exactly this publication.
func completedEchoOf(resp *http.Response) (resourceID string, revision int64) {
	var body struct {
		ResourceID string `json:"resource_id"`
		Revision   int64  `json:"revision"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&body)
	return body.ResourceID, body.Revision
}

// --- v2 upload methods ---

// initiateUploadV2 calls POST /v2/uploads/initiate.
// Returns errV2NotAvailable if the server responds with 404.
func (c *Client) initiateUploadV2(ctx context.Context, path string, size int64, expectedRevision int64, description string) (*uploadPlanV2, error) {
	return c.initiateUploadV2WithLayout(ctx, path, size, expectedRevision, description, "")
}

// initiateUploadV2WithLayout starts a v2 upload session; layout "extent"
// asks for an extent sequential session. Servers that predate the field
// ignore it and answer a classic plan (Key != "").
func (c *Client) initiateUploadV2WithLayout(ctx context.Context, path string, size int64, expectedRevision int64, description, layout string) (*uploadPlanV2, error) {
	if err := validateFSPath(path); err != nil {
		return nil, err
	}
	body, err := json.Marshal(struct {
		Path             string `json:"path"`
		TotalSize        int64  `json:"total_size"`
		ExpectedRevision *int64 `json:"expected_revision,omitempty"`
		Description      string `json:"description,omitempty"`
		Layout           string `json:"layout,omitempty"`
	}{Path: path, TotalSize: size, ExpectedRevision: expectedRevisionField(expectedRevision), Description: description, Layout: layout})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/v2/uploads/initiate", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if id := expectedResourceOf(ctx); id != "" {
		req.Header.Set("X-Dat9-Expected-Resource", id)
	}
	resp, err := c.do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode == http.StatusPreconditionFailed && expectedResourceOf(ctx) != "" {
		return nil, fmt.Errorf("%s: %w", path, ErrResourceMismatch)
	}
	if resp.StatusCode == http.StatusNotFound {
		return nil, errV2NotAvailable
	}
	if resp.StatusCode != http.StatusAccepted {
		return nil, readError(resp)
	}
	var plan uploadPlanV2
	if err := json.NewDecoder(resp.Body).Decode(&plan); err != nil {
		return nil, fmt.Errorf("decode v2 upload plan: %w", err)
	}
	return &plan, nil
}

// presignPipeline runs in a background goroutine. It fetches presigned URLs
// in batches via POST /v2/uploads/{id}/presign-batch and sends them to presignCh.
// The channel is closed when all parts have been presigned or an error occurs.
func (c *Client) presignPipeline(ctx context.Context, plan *uploadPlanV2, batchSize int, presignCh chan<- presignedPart, errCh chan<- error, recorder *uploadDurationRecorder) {
	defer close(presignCh)

	for start := 1; start <= plan.TotalParts; start += batchSize {
		end := start + batchSize - 1
		if end > plan.TotalParts {
			end = plan.TotalParts
		}

		// Build batch request (no checksums in phase 1)
		entries := make([]struct {
			PartNumber int `json:"part_number"`
		}, 0, end-start+1)
		for i := start; i <= end; i++ {
			entries = append(entries, struct {
				PartNumber int `json:"part_number"`
			}{PartNumber: i})
		}

		body, err := json.Marshal(struct {
			Parts any `json:"parts"`
		}{Parts: entries})
		if err != nil {
			errCh <- fmt.Errorf("marshal presign batch: %w", err)
			return
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodPost,
			c.baseURL+"/v2/uploads/"+plan.UploadID+"/presign-batch", bytes.NewReader(body))
		if err != nil {
			errCh <- fmt.Errorf("create presign batch request: %w", err)
			return
		}
		req.Header.Set("Content-Type", "application/json")

		batchStart := time.Now()
		resp, err := c.do(req)
		if err != nil {
			errCh <- fmt.Errorf("presign batch: %w", err)
			return
		}

		if resp.StatusCode >= 300 {
			err = readError(resp)
			_ = resp.Body.Close()
			errCh <- fmt.Errorf("presign batch HTTP %d: %w", resp.StatusCode, err)
			return
		}

		var result struct {
			Parts []presignedPart `json:"parts"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
			_ = resp.Body.Close()
			errCh <- fmt.Errorf("decode presign batch: %w", err)
			return
		}
		_ = resp.Body.Close()
		recorder.Add(time.Since(batchStart))

		for _, p := range result.Parts {
			select {
			case presignCh <- p:
			case <-ctx.Done():
				errCh <- ctx.Err()
				return
			}
		}
	}
}

// uploadPartsV2 reads presigned URLs from presignCh and uploads parts concurrently.
// Returns the completed parts (number + etag) in order.
func (c *Client) uploadPartsV2(ctx context.Context, plan *uploadPlanV2, ra io.ReaderAt,
	presignCh <-chan presignedPart, presignErrCh <-chan error, recorder *uploadDurationRecorder, progress ProgressFunc) ([]completePart, error) {

	parallelism := boundedUploadParallelism(plan.PartSize, plan.TotalParts)
	bufferPool := newUploadBufferPool(plan.PartSize, parallelism)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	results := make([]completePart, plan.TotalParts)
	errCh := make(chan error, 1)
	sem := make(chan struct{}, parallelism)
	var wg sync.WaitGroup

	for pp := range presignCh {
		// Check for presign pipeline errors
		select {
		case err := <-presignErrCh:
			cancel()
			wg.Wait()
			return nil, fmt.Errorf("presign pipeline: %w", err)
		default:
		}

		// Check for prior upload errors
		select {
		case err := <-errCh:
			cancel()
			wg.Wait()
			return nil, err
		default:
		}

		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			wg.Wait()
			return nil, ctx.Err()
		}

		wg.Add(1)
		go func(p presignedPart) {
			defer wg.Done()
			defer func() { <-sem }()

			fullBuf, err := bufferPool.get(ctx)
			if err != nil {
				return
			}
			defer bufferPool.put(fullBuf)

			data := fullBuf[:p.Size]
			offset := int64(p.Number-1) * plan.PartSize
			n, err := ra.ReadAt(data, offset)
			if err != nil && err != io.EOF {
				select {
				case errCh <- fmt.Errorf("read part %d: %w", p.Number, err):
				default:
				}
				cancel()
				return
			}
			if int64(n) != p.Size {
				select {
				case errCh <- fmt.Errorf("short read for part %d: got %d want %d", p.Number, n, p.Size):
				default:
				}
				cancel()
				return
			}

			etag, err := c.uploadOnePartV2(ctx, p, data)
			if err == errPresignExpired {
				// Presigned URL expired — fetch a fresh one and retry once.
				presignStart := time.Now()
				fresh, presignErr := c.presignOnePart(ctx, plan.UploadID, p.Number)
				recorder.Add(time.Since(presignStart))
				if presignErr != nil {
					select {
					case errCh <- fmt.Errorf("re-presign part %d: %w", p.Number, presignErr):
					default:
					}
					cancel()
					return
				}
				etag, err = c.uploadOnePartV2(ctx, *fresh, data)
			}
			if err != nil {
				select {
				case errCh <- fmt.Errorf("part %d: %w", p.Number, err):
				default:
				}
				cancel()
				return
			}

			results[p.Number-1] = completePart{Number: p.Number, ETag: etag}

			if progress != nil {
				progress(p.Number, plan.TotalParts, p.Size)
			}
		}(pp)
	}

	wg.Wait()

	// Check for any remaining errors
	select {
	case err := <-presignErrCh:
		return nil, fmt.Errorf("presign pipeline: %w", err)
	default:
	}
	select {
	case err := <-errCh:
		return nil, err
	default:
	}

	return results, nil
}

// errPresignExpired indicates S3 returned 403, likely due to an expired presigned URL.
var errPresignExpired = fmt.Errorf("presigned URL expired")

// IsPresignExpired reports whether err indicates a direct S3 presigned URL
// expired and the caller should resolve a fresh URL before retrying.
func IsPresignExpired(err error) bool {
	return errors.Is(err, errPresignExpired)
}

// uploadOnePartV2 PUTs data to a presigned URL and returns the ETag.
// Phase 1: no per-part checksum header — checksum negotiation deferred to #113/#114.
// Returns errPresignExpired on 403 so callers can re-presign and retry.
func (c *Client) uploadOnePartV2(ctx context.Context, part presignedPart, data []byte) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, part.URL, bytes.NewReader(data))
	if err != nil {
		return "", err
	}
	for k, v := range part.Headers {
		if isForbiddenPresignedHeader(k) {
			continue
		}
		req.Header.Set(k, v)
	}
	req.ContentLength = int64(len(data))

	resp, err := c.doPresigned(req) // Direct to S3, no auth header
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode == http.StatusForbidden {
		return "", errPresignExpired
	}
	if resp.StatusCode >= 300 {
		body := readPresignedErrorBody(resp)
		return "", &presignedPutStatusError{Status: resp.StatusCode, Body: string(body)}
	}

	return resp.Header.Get("ETag"), nil
}

// presignedPutStatusError is a non-2xx answer to a presigned PUT, keeping
// the status so callers can tell a create-once conflict (409/412 on an
// extent block address that is already taken) from a broken upload.
type presignedPutStatusError struct {
	Status int
	Body   string
}

func (e *presignedPutStatusError) Error() string {
	return fmt.Sprintf("HTTP %d: %s", e.Status, e.Body)
}

// IsInsufficientStorage reports whether err is a storage-full refusal. The
// same condition arrives through two unrelated error shapes: a *StatusError
// from the API plane, and a *presignedPutStatusError from a part PUT straight
// to the object store. Callers above this package cannot see the latter, so
// this predicate is the only way to recognize "out of storage" on both upload
// tracks. It deliberately does not add an Unwrap to the presigned error: that
// would also change the API-plane status mapping (404/409) that the extent
// create-once logic relies on.
func IsInsufficientStorage(err error) bool {
	if err == nil {
		return false
	}
	var statusErr *StatusError
	if errors.As(err, &statusErr) && statusErr.StatusCode == http.StatusInsufficientStorage {
		return true
	}
	var presignedErr *presignedPutStatusError
	return errors.As(err, &presignedErr) && presignedErr.Status == http.StatusInsufficientStorage
}

// doPresigned performs one DIRECT-TO-OBJECT-STORE request. Every such call
// goes through here: Go's *url.Error prints the request URL, a presigned URL
// carries its temporary credential in the query, and the error text reaches
// loggers far from this package. Redacting at the single source is what makes
// every consumer safe by construction rather than by remembering to redact.
func (c *Client) doPresigned(req *http.Request) (*http.Response, error) {
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, redactPresignedTransportError(err)
	}
	return resp, nil
}

// redactPresignedTransportError strips the signed query string from a presigned
// PUT's transport error. Go's *url.Error prints the full URL, and that query is
// a temporary write credential: every consumer of the error (loggers in
// writeback included) must be safe by construction, not by remembering to
// redact. The wrapped cause is preserved so callers can still classify it.
func redactPresignedTransportError(err error) error {
	var urlErr *url.Error
	if !errors.As(err, &urlErr) {
		return err
	}
	return &url.Error{Op: urlErr.Op, URL: redactURLQuery(urlErr.URL), Err: urlErr.Err}
}

// redactURLQuery drops a raw URL's query string.
func redactURLQuery(raw string) string {
	if i := strings.IndexByte(raw, '?'); i >= 0 {
		return raw[:i] + "?[redacted]"
	}
	return raw
}

// presignOnePart fetches a fresh presigned URL for a single part via
// POST /v2/uploads/{id}/presign. Used to retry after presigned URL expiry.
func (c *Client) presignOnePart(ctx context.Context, uploadID string, partNumber int) (*presignedPart, error) {
	body, err := json.Marshal(struct {
		PartNumber int `json:"part_number"`
	}{PartNumber: partNumber})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		c.baseURL+"/v2/uploads/"+uploadID+"/presign", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode >= 300 {
		return nil, readError(resp)
	}
	var p presignedPart
	if err := json.NewDecoder(resp.Body).Decode(&p); err != nil {
		return nil, fmt.Errorf("decode presign response: %w", err)
	}
	return &p, nil
}

// completeUploadV2 sends the part list (and optional tags) to
// POST /v2/uploads/{id}/complete.
func (c *Client) completeUploadV2(ctx context.Context, uploadID string, parts []completePart, tags map[string]string) error {
	return c.completeUploadV2WithOptions(ctx, uploadID, parts, tags, "")
}

func (c *Client) completeUploadV2WithOptions(ctx context.Context, uploadID string, parts []completePart, tags map[string]string, checksumSHA256 string) error {
	if err := validateTags(tags); err != nil {
		return err
	}
	body, err := json.Marshal(struct {
		Parts          []completePart    `json:"parts"`
		Tags           map[string]string `json:"tags"`
		ChecksumSHA256 string            `json:"checksum_sha256,omitempty"`
	}{Parts: parts, Tags: tags, ChecksumSHA256: checksumSHA256})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		c.baseURL+"/v2/uploads/"+uploadID+"/complete", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.do(req)
	if err != nil {
		return markCommitAttempt(err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode >= 300 {
		return markCommitAttempt(readError(resp))
	}
	// The server may echo the landed object's resource identity: publish
	// it to any bound writer (the extent session AND the degraded classic
	// session both complete here) so a post-upload stat outage cannot
	// lose the ownership proof. The echoed revision, when present, is
	// likewise attributable to THIS publication — the only revision a
	// success callback may report as its own.
	id, rev := completedEchoOf(resp)
	if id != "" {
		if out := completedResourceSinkOf(ctx); out != nil {
			*out = id
		}
	}
	if rev > 0 {
		if out := completedRevisionSinkOf(ctx); out != nil {
			*out = rev
		}
	}
	return nil
}

// abortUploadV2 sends POST /v2/uploads/{id}/abort.
func (c *Client) abortUploadV2(ctx context.Context, uploadID string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		c.baseURL+"/v2/uploads/"+uploadID+"/abort", nil)
	if err != nil {
		return err
	}
	resp, err := c.do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		return readError(resp)
	}
	return nil
}

const defaultMultipartAbortTimeout = 5 * time.Second

func (c *Client) abortUploadV2BestEffort(parent context.Context, uploadID string) {
	c.runMultipartAbort(parent, func(ctx context.Context) error {
		return c.abortUploadV2(ctx, uploadID)
	})
}

// runMultipartAbort runs a best-effort upload-session cleanup. The cleanup
// deliberately outlives the caller's CANCELLATION (the upload request is
// already on the wire and must be cancelled explicitly), but it must NOT
// outlive the caller's DEADLINE: a caller that has already given up gets the
// cleanup detached, so a failed commit can never be held for another full abort
// timeout after its own deadline expired.
func (c *Client) runMultipartAbort(parent context.Context, fn func(context.Context) error) {
	timeout := c.multipartAbortTimeout
	if timeout <= 0 {
		timeout = defaultMultipartAbortTimeout
	}
	// The cleanup ALWAYS gets its own bounded context (detached from the
	// caller's cancellation), and the caller never waits past its own Done():
	// an early failure can still wait for a quick abort, and a caller that
	// gives up — already, or while the attempt runs — stops waiting
	// immediately without shortening the attempt.
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = c.abortWithTimeout(parent, timeout, fn)
	}()
	select {
	case <-done:
	case <-parent.Done():
	}
}

// abortWithTimeout performs one cleanup attempt bounded by timeout, detached
// from the parent's cancellation but not from its values.
func (c *Client) abortWithTimeout(parent context.Context, timeout time.Duration, fn func(context.Context) error) error {
	ctx, cancel := newMultipartAbortContext(parent, timeout)
	defer cancel()
	return fn(ctx)
}

func newMultipartAbortContext(parent context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(parent), timeout)
}

// ReadStream reads a file, following 302 redirects for large files.
func (c *Client) ReadStream(ctx context.Context, path string) (io.ReadCloser, error) {
	// The extent read-plan representation is opt-in on the wire: declare
	// support on every plain read too — a classic server ignores the
	// header, an extent server answers the plan (without it, the bytes are
	// served inline and cannot be parsed as a plan).
	resp, err := c.readWithoutRedirectOptIn(ctx, path, "", true)
	if err != nil {
		return nil, err
	}

	switch {
	case resp.StatusCode < 300 && ContentLayout(resp.Header.Get("X-Dat9-Content-Layout")) == ContentLayoutExtent:
		// Extent layout: the body is a JSON block read plan, not bytes.
		return c.serveExtentPlan(ctx, path, resp, -1, -1)

	case resp.StatusCode == http.StatusFound || resp.StatusCode == http.StatusTemporaryRedirect:
		// Large file: follow presigned URL
		_ = resp.Body.Close()
		location := resp.Header.Get("Location")
		if location == "" {
			return nil, fmt.Errorf("302 without Location header")
		}
		resp2, err := c.doObjectLocation(ctx, resp.Request.URL, location, nil)
		if err != nil {
			return nil, err
		}
		if resp2.StatusCode >= 300 {
			defer func() { _ = resp2.Body.Close() }()
			return nil, readError(resp2)
		}
		return resp2.Body, nil

	case resp.StatusCode >= 300:
		defer func() { _ = resp.Body.Close() }()
		return nil, readError(resp)

	default:
		// Small file: return body directly
		return resp.Body, nil
	}
}

// ErrMissingResourceID is returned by ReadIdentifiedBoundedCtx when the server
// response omits the object's resource_id, so callers never confuse an
// unidentified response with a 0-byte file or download object-storage payloads
// without provenance.
var ErrMissingResourceID = errors.New("missing X-Dat9-Resource-ID header")

// ReadIdentifiedBoundedCtx reads up to maxBytes of a remote file in a single
// GET request and returns the X-Dat9-Resource-ID echoed on that same GET
// response. When the file exceeds maxBytes, tooLarge is true and data is nil.
func (c *Client) ReadIdentifiedBoundedCtx(ctx context.Context, path string, maxBytes int64) (data []byte, resourceID string, tooLarge bool, err error) {
	if maxBytes < 0 {
		return nil, "", false, fmt.Errorf("maxBytes must be >= 0")
	}
	resp, err := c.readWithoutRedirectOptIn(ctx, path, "", true)
	if err != nil {
		return nil, "", false, err
	}
	if resp.StatusCode >= 300 && resp.StatusCode != http.StatusFound && resp.StatusCode != http.StatusTemporaryRedirect {
		defer func() { _ = resp.Body.Close() }()
		return nil, "", false, readError(resp)
	}
	if resp.StatusCode < 300 && ContentLayout(resp.Header.Get("X-Dat9-Content-Layout")) == ContentLayoutExtent {
		var rc io.ReadCloser
		var planTooLarge bool
		rc, resourceID, planTooLarge, err = c.serveExtentPlanIdentified(ctx, path, resp, maxBytes)
		if err != nil || planTooLarge || rc == nil {
			return nil, resourceID, planTooLarge, err
		}
		defer func() { _ = rc.Close() }()
		buf, rerr := io.ReadAll(io.LimitReader(rc, maxBytes+1))
		if rerr != nil {
			return nil, resourceID, false, rerr
		}
		if int64(len(buf)) > maxBytes {
			return nil, resourceID, true, nil
		}
		return buf, resourceID, false, nil
	}
	resID := resp.Header.Get("X-Dat9-Resource-ID")
	if resID == "" {
		_ = resp.Body.Close()
		return nil, "", false, ErrMissingResourceID
	}
	var rc io.ReadCloser
	switch resp.StatusCode {
	case http.StatusFound, http.StatusTemporaryRedirect:
		_ = resp.Body.Close()
		location := resp.Header.Get("Location")
		if location == "" {
			return nil, resID, false, fmt.Errorf("302 without Location header")
		}
		resp2, rerr := c.doObjectLocation(ctx, resp.Request.URL, location, nil)
		if rerr != nil {
			return nil, resID, false, rerr
		}
		if resp2.StatusCode >= 300 {
			defer func() { _ = resp2.Body.Close() }()
			return nil, resID, false, readError(resp2)
		}
		if resp2.ContentLength > maxBytes {
			_ = resp2.Body.Close()
			return nil, resID, true, nil
		}
		rc = resp2.Body
	default:
		if resp.ContentLength > maxBytes {
			_ = resp.Body.Close()
			return nil, resID, true, nil
		}
		rc = resp.Body
	}
	defer func() { _ = rc.Close() }()
	buf, rerr := io.ReadAll(io.LimitReader(rc, maxBytes+1))
	if rerr != nil {
		return nil, resID, false, rerr
	}
	if int64(len(buf)) > maxBytes {
		return nil, resID, true, nil
	}
	return buf, resID, false, nil
}

// readWithoutRedirectOptIn additionally declares support for the extent
// block-plan representation (X-Dat9-Extent-Read-Plan): an extent read MUST
// opt in to be answered with a plan rather than the bytes inline; classic
// reads leave it off.
func (c *Client) readWithoutRedirectOptIn(ctx context.Context, path, rangeHeader string, extentPlan bool) (*http.Response, error) {
	// Disable redirect following so we can detect 302. The request carries the
	// same credentials as any other read (doWith), including X-Dat9-Actor: the
	// actor header is read by the drive9 origin on this hop and is not forwarded
	// to the object store; only the redirect response itself is inspected here.
	req, err := c.newFSRequest(ctx, http.MethodGet, path, "", nil)
	if err != nil {
		return nil, err
	}
	if extentPlan {
		req.Header.Set("X-Dat9-Extent-Read-Plan", "1")
	}
	if rangeHeader != "" {
		req.Header.Set("Range", rangeHeader)
	}
	return c.doNoRedirect(req)
}

// ResolveReadTarget resolves a large S3-backed file path to a reusable object
// URL. Inline files and content_layout=extent files return an error matched by
// IsReadTargetNoRedirect because there is no single object URL to reuse;
// callers fall back to ReadStream (extent uses the JuiceFS DataReader).
func (c *Client) ResolveReadTarget(ctx context.Context, path string) (*ReadTarget, error) {
	return c.resolveReadTarget(ctx, path)
}

func (c *Client) resolveReadTarget(ctx context.Context, path string) (*ReadTarget, error) {
	target, plan, err := c.resolveReadTargetOrExtentPlan(ctx, path)
	if err != nil {
		return nil, err
	}
	if plan != nil {
		return nil, errReadTargetNoRedirect
	}
	return target, nil
}

func (c *Client) resolveReadTargetOrExtentPlan(ctx context.Context, path string) (*ReadTarget, *ExtentReadPlan, error) {
	// Opt in to the extent plan representation: without the header an
	// extent file answers with its bytes inline and the download would abort
	// with the destination already created.
	resp, err := c.readWithoutRedirectOptIn(ctx, path, "", true)
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	switch {
	case resp.StatusCode == http.StatusFound || resp.StatusCode == http.StatusTemporaryRedirect:
		location := resp.Header.Get("Location")
		if location == "" {
			return nil, nil, fmt.Errorf("302 without Location header")
		}
		resolvedLoc, rErr := c.resolveObjectRedirectLocation(resp.Request.URL, location)
		if rErr != nil {
			return nil, nil, rErr
		}
		return &ReadTarget{ObjectURL: resolvedLoc}, nil, nil

	case resp.StatusCode < 300 && ContentLayout(resp.Header.Get("X-Dat9-Content-Layout")) == ContentLayoutExtent:
		var plan ExtentReadPlan
		if err := json.NewDecoder(resp.Body).Decode(&plan); err != nil {
			return nil, nil, fmt.Errorf("decode extent read plan: %w", err)
		}
		if plan.Revision <= 0 {
			if revHeader := resp.Header.Get("X-Dat9-Revision"); revHeader != "" {
				if parsed, err := strconv.ParseInt(revHeader, 10, 64); err == nil && parsed > 0 {
					plan.Revision = parsed
				}
			}
		}
		return nil, &plan, nil

	case resp.StatusCode >= 300:
		return nil, nil, readError(resp)

	default:
		// A 200 classic inline body has no single object URL for the parallel
		// range path — fall back to the sequential streaming reader.
		return nil, nil, errReadTargetNoRedirect
	}
}

// ReadObjectRange reads a byte range from a previously resolved read target.
// If the target's presigned object URL expired, the returned error matches
// IsPresignExpired so callers can resolve a fresh target and retry.
func (c *Client) ReadObjectRange(ctx context.Context, target *ReadTarget, offset, length int64) (io.ReadCloser, error) {
	if target == nil || target.ObjectURL == "" {
		return nil, fmt.Errorf("read target is required")
	}
	return c.readObjectRangeStrict(ctx, target.ObjectURL, offset, length)
}

func (c *Client) downloadToFileSequential(ctx context.Context, remotePath string, out *os.File) (*DownloadSummary, error) {
	rc, err := c.ReadStream(ctx, remotePath)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rc.Close() }()
	_, err = io.Copy(out, rc)
	return nil, err
}

// ReadStreamRange reads at most length bytes from a remote file starting at
// offset. The Range header is sent on the first hop so inline-served files
// such as append-log WALs transfer only the requested bytes. For large files
// the server returns a 302 redirect to a presigned S3 URL; this method
// resolves that redirect and repeats the Range request. A first-hop 200 (small
// inline file or an old server that ignores Range) falls back to slicing the
// full body.
func (c *Client) ReadStreamRange(ctx context.Context, path string, offset, length int64) (io.ReadCloser, error) {
	if offset < 0 {
		return nil, fmt.Errorf("offset must be >= 0")
	}
	if length < 0 {
		return nil, fmt.Errorf("length must be >= 0")
	}
	if length <= 0 {
		return io.NopCloser(bytes.NewReader(nil)), nil
	}
	if offset > (int64(^uint64(0)>>1) - length + 1) {
		return nil, fmt.Errorf("offset + length overflows int64")
	}

	// Same opt-in as ReadStream: extent servers answer plans only when
	// the client declares support.
	resp, err := c.readWithoutRedirectOptIn(ctx, path, fmt.Sprintf("bytes=%d-%d", offset, offset+length-1), true)
	if err != nil {
		return nil, err
	}

	switch {
	case resp.StatusCode < 300 && ContentLayout(resp.Header.Get("X-Dat9-Content-Layout")) == ContentLayoutExtent:
		// Extent layout: the plan tiles the requested window; the reader
		// stays bounded so continuation chains cannot stream past the
		// caller's length.
		return c.serveExtentPlan(ctx, path, resp, length, offset+length-1)

	case resp.StatusCode == http.StatusFound || resp.StatusCode == http.StatusTemporaryRedirect:
		_ = resp.Body.Close()
		location := resp.Header.Get("Location")
		if location == "" {
			return nil, fmt.Errorf("302 without Location header")
		}
		resp2, err := c.doObjectLocation(ctx, resp.Request.URL, location, http.Header{
			"Range": {fmt.Sprintf("bytes=%d-%d", offset, offset+length-1)},
		})
		if err != nil {
			return nil, err
		}

		switch resp2.StatusCode {
		case http.StatusPartialContent:
			return resp2.Body, nil
		case http.StatusRequestedRangeNotSatisfiable:
			defer func() { _ = resp2.Body.Close() }()
			return io.NopCloser(bytes.NewReader(nil)), nil
		default:
			if resp2.StatusCode >= 300 {
				defer func() { _ = resp2.Body.Close() }()
				return nil, readError(resp2)
			}
			// 200: server returned full body (Range not honored).
			// Skip to offset and limit the read.
			return c.sliceBodyWithHeader(resp2.Body, offset, length, resp2.Header.Clone())
		}

	case resp.StatusCode == http.StatusPartialContent:
		end, err := validatePartialContentRange(resp, offset, offset+length-1)
		if err != nil {
			_ = resp.Body.Close()
			return nil, fmt.Errorf("read %s: %w", path, err)
		}
		// First-hop Range honored. The body already starts at offset, so
		// bound it to the declared response range without skipping the
		// offset a second time.
		return &limitedReadCloser{r: io.LimitReader(resp.Body, end-offset+1), c: resp.Body, h: resp.Header.Clone()}, nil

	case resp.StatusCode == http.StatusRequestedRangeNotSatisfiable:
		_ = resp.Body.Close()
		return io.NopCloser(bytes.NewReader(nil)), nil

	case resp.StatusCode >= 300:
		defer func() { _ = resp.Body.Close() }()
		return nil, readError(resp)

	default:
		// 200: server ignored Range (small inline file or old server).
		// Skip to offset and limit the read.
		return c.sliceBodyWithHeader(resp.Body, offset, length, resp.Header.Clone())
	}
}

func (c *Client) readObjectRangeStrict(ctx context.Context, objectURL string, offset, length int64) (io.ReadCloser, error) {
	if offset < 0 {
		return nil, fmt.Errorf("offset must be >= 0")
	}
	if length < 0 {
		return nil, fmt.Errorf("length must be >= 0")
	}
	if length <= 0 {
		return io.NopCloser(bytes.NewReader(nil)), nil
	}
	if offset > (int64(^uint64(0)>>1) - length + 1) {
		return nil, fmt.Errorf("offset + length overflows int64")
	}

	resp, err := c.doObjectTargetURL(ctx, objectURL, http.Header{
		"Range": {fmt.Sprintf("bytes=%d-%d", offset, offset+length-1)},
	})
	if err != nil {
		return nil, err
	}

	switch resp.StatusCode {
	case http.StatusPartialContent:
		return resp.Body, nil
	case http.StatusForbidden:
		defer func() { _ = resp.Body.Close() }()
		return nil, errPresignExpired
	case http.StatusRequestedRangeNotSatisfiable:
		defer func() { _ = resp.Body.Close() }()
		return io.NopCloser(bytes.NewReader(nil)), nil
	case http.StatusOK:
		defer func() { _ = resp.Body.Close() }()
		return nil, fmt.Errorf("range request was not honored at offset=%d length=%d", offset, length)
	default:
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode >= 300 {
			return nil, readError(resp)
		}
		return nil, fmt.Errorf("unexpected status %d for range request", resp.StatusCode)
	}
}

// sliceBody skips offset bytes from rc, then returns a reader limited to
// length bytes. The original rc is closed when the returned ReadCloser is closed.
// sliceBodyWithHeader is sliceBody carrying the first-hop response headers
// on the returned reader (the resource identity rides the same response).
func (c *Client) sliceBodyWithHeader(rc io.ReadCloser, offset, length int64, h http.Header) (io.ReadCloser, error) {
	if offset > 0 {
		if _, err := io.CopyN(io.Discard, rc, offset); err != nil {
			_ = rc.Close()
			if err == io.EOF {
				// Offset past end — return empty reader.
				return io.NopCloser(strings.NewReader("")), nil
			}
			return nil, fmt.Errorf("skip to offset: %w", err)
		}
	}
	return &limitedReadCloser{r: io.LimitReader(rc, length), c: rc, h: h}, nil
}

// validatePartialContentRange checks that a first-hop 206 response carries a
// well-formed Content-Range starting at the requested offset and not extending
// past the requested end. Byte positions and the complete length must be
// strict decimal digits, with `*` allowed for the complete length. It returns
// the declared response end so the caller can bound the body to the declared
// range. A server-clamped end (EOF) is allowed.
func validatePartialContentRange(resp *http.Response, offset, requestedEnd int64) (int64, error) {
	contentRange := resp.Header.Get("Content-Range")
	if contentRange == "" {
		return 0, fmt.Errorf("206 response missing Content-Range for offset %d", offset)
	}
	rest, ok := strings.CutPrefix(contentRange, "bytes ")
	if !ok {
		return 0, fmt.Errorf("invalid Content-Range %q for offset %d", contentRange, offset)
	}
	byteRange, complete, ok := strings.Cut(rest, "/")
	if !ok {
		return 0, fmt.Errorf("invalid Content-Range %q for offset %d", contentRange, offset)
	}
	completeSize := int64(-1)
	if complete != "*" {
		if !isDecimalDigits(complete) {
			return 0, fmt.Errorf("invalid Content-Range %q for offset %d", contentRange, offset)
		}
		var err error
		completeSize, err = strconv.ParseInt(complete, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("invalid Content-Range %q for offset %d", contentRange, offset)
		}
	}
	startStr, endStr, ok := strings.Cut(byteRange, "-")
	if !ok || !isDecimalDigits(startStr) || !isDecimalDigits(endStr) {
		return 0, fmt.Errorf("invalid Content-Range %q for offset %d", contentRange, offset)
	}
	start, err := strconv.ParseInt(startStr, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid Content-Range %q for offset %d", contentRange, offset)
	}
	end, err := strconv.ParseInt(endStr, 10, 64)
	if err != nil || end < start {
		return 0, fmt.Errorf("invalid Content-Range %q for offset %d", contentRange, offset)
	}
	if start != offset {
		return 0, fmt.Errorf("unexpected Content-Range %q for offset %d", contentRange, offset)
	}
	if end > requestedEnd {
		return 0, fmt.Errorf("Content-Range %q extends past requested end %d for offset %d", contentRange, requestedEnd, offset)
	}
	if completeSize >= 0 && completeSize <= end {
		return 0, fmt.Errorf("invalid Content-Range %q for offset %d", contentRange, offset)
	}
	return end, nil
}

// isDecimalDigits reports whether s is a non-empty sequence of ASCII digits.
// HTTP byte-range positions and complete lengths are digit sequences; signed
// values are not valid.
func isDecimalDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

type limitedReadCloser struct {
	r io.Reader
	c io.Closer
	h http.Header
}

func (l *limitedReadCloser) Read(p []byte) (int, error) { return l.r.Read(p) }
func (l *limitedReadCloser) Close() error               { return l.c.Close() }

// Header exposes the first-hop response headers (including the resource
// identity the server may echo on the read that supplied the bytes).
func (l *limitedReadCloser) Header() http.Header { return l.h }

// DownloadToFile downloads a remote file into a local path.
func (c *Client) DownloadToFile(ctx context.Context, remotePath, localPath string, size int64) error {
	_, err := c.DownloadToFileWithSummary(ctx, remotePath, localPath, size)
	return err
}

// DownloadToFileWithSummary downloads a remote file into a local path and
// returns a coarse-grained summary when the large-file parallel path is used.
func (c *Client) DownloadToFileWithSummary(ctx context.Context, remotePath, localPath string, size int64) (*DownloadSummary, error) {
	out, err := os.Create(localPath)
	if err != nil {
		return nil, fmt.Errorf("create %s: %w", localPath, err)
	}
	defer func() { _ = out.Close() }()

	if size < downloadParallelThreshold {
		return c.downloadToFileSequential(ctx, remotePath, out)
	}

	target, extentPlan, err := c.resolveReadTargetOrExtentPlan(ctx, remotePath)
	if err != nil {
		if IsReadTargetNoRedirect(err) {
			// Keep large-file downloads working when the control plane serves the
			// object inline instead of redirecting to object storage. In that case
			// the parallel range path is unavailable, so fall back to ReadStream.
			return c.downloadToFileSequential(ctx, remotePath, out)
		}
		return nil, err
	}
	if extentPlan != nil {
		return c.downloadExtentToFileParallel(ctx, remotePath, localPath, out, extentPlan)
	}
	if err := out.Truncate(size); err != nil {
		return nil, fmt.Errorf("preallocate %s: %w", localPath, err)
	}
	// The current failure semantics intentionally keep the partially written
	// destination file on disk when a parallel range worker fails. Follow-up:
	// #141.
	summary, err := c.downloadLargeFileParallel(ctx, remotePath, localPath, out, size, target)
	if err != nil {
		return nil, err
	}
	if err := out.Sync(); err != nil {
		return nil, fmt.Errorf("sync %s: %w", localPath, err)
	}
	return summary, nil
}

func (c *Client) downloadLargeFileParallel(ctx context.Context, remotePath, localPath string, out *os.File, size int64, target *ReadTarget) (*DownloadSummary, error) {
	// Resolve the presigned object URL once, then reuse it for all range GETs in
	// this download. This avoids paying one redirect / presign round-trip per
	// chunk while keeping the existing server contract unchanged.
	//
	// This path currently assumes the object content stays stable for the whole
	// download. We do not capture ETag / VersionId at resolve time or attach
	// If-Match on per-range GETs, so cross-range consistency is best-effort.
	// Follow-up: #139.

	rangeCount := int((size + downloadChunkSize - 1) / downloadChunkSize)
	concurrency := min(downloadMaxConcurrency, rangeCount)
	startedAt := time.Now()

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	tasks := make(chan downloadRange, concurrency)
	errCh := make(chan error, 1)
	var wg sync.WaitGroup
	var targetMu sync.RWMutex

	reportErr := func(err error) {
		select {
		case errCh <- err:
			cancel()
		default:
		}
	}

	objectURL := func() string {
		targetMu.RLock()
		defer targetMu.RUnlock()
		return target.ObjectURL
	}

	refreshTarget := func(ctx context.Context) error {
		resolved, err := c.resolveReadTarget(ctx, remotePath)
		if err != nil {
			return err
		}
		targetMu.Lock()
		target.ObjectURL = resolved.ObjectURL
		targetMu.Unlock()
		return nil
	}

	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for task := range tasks {
				if ctx.Err() != nil {
					return
				}

				rc, err := c.readObjectRangeStrict(ctx, objectURL(), task.offset, task.length)
				if IsPresignExpired(err) {
					if refreshErr := refreshTarget(ctx); refreshErr != nil {
						reportErr(fmt.Errorf("refresh read target for %s: %w", remotePath, refreshErr))
						return
					}
					rc, err = c.readObjectRangeStrict(ctx, objectURL(), task.offset, task.length)
				}
				if err != nil {
					reportErr(err)
					return
				}

				// Each worker reads its range fully before WriteAt so file offsets stay
				// independent and we never coordinate shared seek state between goroutines.
				data, readErr := io.ReadAll(rc)
				closeErr := rc.Close()
				if readErr != nil {
					reportErr(fmt.Errorf("read range offset=%d length=%d: %w", task.offset, task.length, readErr))
					return
				}
				if closeErr != nil {
					reportErr(fmt.Errorf("close range offset=%d length=%d: %w", task.offset, task.length, closeErr))
					return
				}
				if int64(len(data)) != task.length {
					reportErr(fmt.Errorf("short range read at offset=%d: got %d bytes, want %d", task.offset, len(data), task.length))
					return
				}
				if _, err := out.WriteAt(data, task.offset); err != nil {
					reportErr(fmt.Errorf("write range offset=%d length=%d: %w", task.offset, task.length, err))
					return
				}
			}
		}()
	}

enqueueLoop:
	for offset := int64(0); offset < size; offset += downloadChunkSize {
		length := min(size-offset, downloadChunkSize)
		task := downloadRange{offset: offset, length: length}
		select {
		case tasks <- task:
		case <-ctx.Done():
			break enqueueLoop
		}
	}
	close(tasks)
	wg.Wait()

	select {
	case err := <-errCh:
		return nil, err
	default:
	}

	finishedAt := time.Now()
	return &DownloadSummary{
		Type:           "download_summary",
		Mode:           "parallel_range_reuse_presigned_url",
		Concurrency:    concurrency,
		ChunkSizeBytes: downloadChunkSize,
		RangeCount:     rangeCount,
		StartedAt:      startedAt,
		FinishedAt:     finishedAt,
		ElapsedSeconds: finishedAt.Sub(startedAt).Seconds(),
		RemotePath:     remotePath,
		LocalPath:      localPath,
	}, nil
}

// UploadMeta is the server's response for querying active uploads.
type UploadMeta struct {
	UploadID   string `json:"upload_id"`
	PartsTotal int    `json:"parts_total"`
	Status     string `json:"status"`
	ExpiresAt  string `json:"expires_at"`
}

// ResumeUpload queries for an incomplete upload and resumes it.
// Two-step flow: GET query → POST resume (get missing part URLs) → upload → complete.
func (c *Client) ResumeUpload(ctx context.Context, path string, r io.ReaderAt, totalSize int64, progress ProgressFunc) error {
	_, err := c.ResumeUploadWithSummary(ctx, path, r, totalSize, progress)
	return err
}

// ResumeUploadWithTags resumes an incomplete upload and applies tags to the
// resulting revision when completion succeeds.
func (c *Client) ResumeUploadWithTags(ctx context.Context, path string, r io.ReaderAt, totalSize int64, progress ProgressFunc, tags map[string]string) error {
	_, err := c.ResumeUploadWithSummaryAndTags(ctx, path, r, totalSize, progress, tags)
	return err
}

// ResumeUploadWithSummary resumes an incomplete upload and returns coarse-grained
// phase timings for the completed resume flow.
func (c *Client) ResumeUploadWithSummary(ctx context.Context, path string, r io.ReaderAt, totalSize int64, progress ProgressFunc) (*UploadSummary, error) {
	return c.ResumeUploadWithSummaryAndTags(ctx, path, r, totalSize, progress, nil)
}

// ResumeUploadWithSummaryAndTags resumes an incomplete upload, applies tags to
// the resulting revision on completion, and returns coarse-grained phase
// timings for the completed resume flow.
func (c *Client) ResumeUploadWithSummaryAndTags(ctx context.Context, path string, r io.ReaderAt, totalSize int64, progress ProgressFunc, tags map[string]string) (*UploadSummary, error) {
	// Validate before the upload query and checksum computation so a bad
	// path fails fast without a round trip or wasted CPU.
	if err := validateFSPath(path); err != nil {
		return nil, err
	}
	// Resume also applies tags only during complete, so validate here before we
	// query/resume/upload additional parts.
	if err := validateTags(tags); err != nil {
		return nil, err
	}
	summary := &UploadSummary{
		Type:       "upload_summary",
		Mode:       "resume_v1",
		StartedAt:  time.Now(),
		RemotePath: path,
		TotalBytes: totalSize,
	}

	// Step 1: Query for active upload (no side effects)
	queryStart := time.Now()
	meta, err := c.queryUpload(ctx, path)
	if err != nil {
		return nil, err
	}
	summary.QuerySeconds = time.Since(queryStart).Seconds()

	// Step 2: Request resume — server returns presigned URLs for missing parts
	checksumStart := time.Now()
	checksums, err := computePartChecksumsFromReaderAt(r, totalSize, s3client.PartSize)
	if err != nil {
		return nil, fmt.Errorf("compute part checksums: %w", err)
	}
	summary.ChecksumSeconds = time.Since(checksumStart).Seconds()

	resumeStart := time.Now()
	plan, err := c.requestResume(ctx, meta.UploadID, checksums)
	if err != nil {
		return nil, err
	}
	summary.ResumeSeconds = time.Since(resumeStart).Seconds()
	summary.PartSizeBytes = plan.PartSize
	summary.TotalParts = meta.PartsTotal
	summary.UploadedParts = len(plan.Parts)
	summary.Parallelism = boundedUploadParallelism(plan.PartSize, len(plan.Parts))

	if len(plan.Parts) == 0 {
		// All parts uploaded, just complete
		completeStart := time.Now()
		if err := c.completeUploadWithTags(ctx, plan.UploadID, tags); err != nil {
			return nil, err
		}
		summary.CompleteSeconds = time.Since(completeStart).Seconds()
		return finishUploadSummary(summary), nil
	}

	// Step 3: Upload missing parts concurrently
	uploadStart := time.Now()
	if err := c.uploadMissingParts(ctx, *plan, r, meta.PartsTotal, progress); err != nil {
		return nil, err
	}
	summary.UploadSeconds = time.Since(uploadStart).Seconds()

	// Step 4: Complete
	completeStart := time.Now()
	if err := c.completeUploadWithTags(ctx, plan.UploadID, tags); err != nil {
		return nil, err
	}
	summary.CompleteSeconds = time.Since(completeStart).Seconds()
	return finishUploadSummary(summary), nil
}

// queryUpload finds an active upload for the given path.
func (c *Client) queryUpload(ctx context.Context, path string) (*UploadMeta, error) {
	if err := validateFSPath(path); err != nil {
		return nil, err
	}
	query := url.Values{}
	query.Set("path", path)
	query.Set("status", "UPLOADING")
	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		c.baseURL+"/v1/uploads?"+query.Encode(), nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode >= 300 {
		return nil, readError(resp)
	}

	var envelope struct {
		Uploads []UploadMeta `json:"uploads"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&envelope); err != nil {
		return nil, fmt.Errorf("decode upload meta: %w", err)
	}
	if len(envelope.Uploads) == 0 {
		return nil, fmt.Errorf("no active upload for %s", path)
	}
	return &envelope.Uploads[0], nil
}

// requestResume asks the server to generate presigned URLs for missing parts.
func (c *Client) requestResume(ctx context.Context, uploadID string, checksums []string) (*UploadPlan, error) {
	plan, resp, err := c.requestResumeByBody(ctx, uploadID, checksums)
	if err == nil {
		return plan, nil
	}
	if resp != nil {
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode == http.StatusBadRequest && strings.Contains(strings.ToLower(err.Error()), "missing x-dat9-part-checksums header") {
			return c.requestResumeLegacy(ctx, uploadID, checksums)
		}
		return nil, err
	}
	return nil, err
}

func (c *Client) requestResumeByBody(ctx context.Context, uploadID string, checksums []string) (*UploadPlan, *http.Response, error) {
	body, err := json.Marshal(uploadResumeRequest{PartChecksums: checksums})
	if err != nil {
		return nil, nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		c.baseURL+"/v1/uploads/"+uploadID+"/resume", bytes.NewReader(body))
	if err != nil {
		return nil, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.do(req)
	if err != nil {
		return nil, nil, err
	}

	if resp.StatusCode == http.StatusGone {
		_ = resp.Body.Close()
		return nil, nil, fmt.Errorf("upload %s has expired", uploadID)
	}
	if resp.StatusCode >= 300 {
		return nil, resp, readError(resp)
	}

	var plan UploadPlan
	if err := json.NewDecoder(resp.Body).Decode(&plan); err != nil {
		_ = resp.Body.Close()
		return nil, nil, fmt.Errorf("decode resume plan: %w", err)
	}
	_ = resp.Body.Close()
	return &plan, nil, nil
}

func (c *Client) requestResumeLegacy(ctx context.Context, uploadID string, checksums []string) (*UploadPlan, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		c.baseURL+"/v1/uploads/"+uploadID+"/resume", nil)
	if err != nil {
		return nil, err
	}
	if len(checksums) > 0 {
		req.Header.Set("X-Dat9-Part-Checksums", strings.Join(checksums, ","))
	}
	resp, err := c.do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode == http.StatusGone {
		return nil, fmt.Errorf("upload %s has expired", uploadID)
	}
	if resp.StatusCode >= 300 {
		return nil, readError(resp)
	}

	var plan UploadPlan
	if err := json.NewDecoder(resp.Body).Decode(&plan); err != nil {
		return nil, fmt.Errorf("decode resume plan: %w", err)
	}
	return &plan, nil
}

// uploadMissingParts uploads parts from a ReaderAt (random access for resume).
func (c *Client) uploadMissingParts(ctx context.Context, plan UploadPlan, r io.ReaderAt, totalParts int, progress ProgressFunc) error {
	// Use plan's part size for offset calculation; fall back to default
	stdPartSize := plan.PartSize
	if stdPartSize <= 0 {
		stdPartSize = s3client.PartSize
	}
	maxConcurrency := boundedUploadParallelism(stdPartSize, len(plan.Parts))
	bufferPool := newUploadBufferPool(stdPartSize, maxConcurrency)

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	sem := make(chan struct{}, maxConcurrency)
	errCh := make(chan error, 1)
	var wg sync.WaitGroup

	for _, part := range plan.Parts {
		select {
		case err := <-errCh:
			cancel()
			wg.Wait()
			return err
		default:
		}

		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			wg.Wait()
			return ctx.Err()
		}

		wg.Add(1)
		go func(p PartURL) {
			defer wg.Done()
			defer func() { <-sem }()

			fullBuf, err := bufferPool.get(ctx)
			if err != nil {
				return
			}
			defer bufferPool.put(fullBuf)

			data := fullBuf[:p.Size]
			offset := int64(p.Number-1) * stdPartSize
			n, err := r.ReadAt(data, offset)
			if err != nil && err != io.EOF {
				select {
				case errCh <- fmt.Errorf("read part %d at offset %d: %w", p.Number, offset, err):
				default:
				}
				cancel()
				return
			}
			if int64(n) != p.Size {
				select {
				case errCh <- fmt.Errorf("short read for part %d at offset %d: got %d want %d", p.Number, offset, n, p.Size):
				default:
				}
				cancel()
				return
			}

			_, err = c.uploadOnePart(ctx, p, data)
			if err != nil {
				select {
				case errCh <- fmt.Errorf("part %d: %w", p.Number, err):
				default:
				}
				cancel()
				return
			}
			if progress != nil {
				progress(p.Number, totalParts, p.Size)
			}
		}(part)
	}

	wg.Wait()

	select {
	case err := <-errCh:
		return err
	default:
	}

	return nil
}

func computePartChecksumsFromReaderAt(r io.ReaderAt, totalSize int64, partSize int64) ([]string, error) {
	if totalSize <= 0 {
		return nil, nil
	}
	parts := s3client.CalcParts(totalSize, partSize)
	checksums := make([]string, len(parts))
	// Cap workers by CPU count, part count, and memory (workers × partSize ≤ 256MB).
	workers := checksumParallelism(partSize, len(parts))

	var wg sync.WaitGroup
	var firstErr error
	var errOnce sync.Once
	partCh := make(chan int, len(parts))

	for i := range parts {
		partCh <- i
	}
	close(partCh)

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			buf := make([]byte, partSize)
			for i := range partCh {
				p := parts[i]
				data := buf[:p.Size]
				offset := int64(p.Number-1) * partSize
				n, err := r.ReadAt(data, offset)
				if err != nil && err != io.EOF {
					errOnce.Do(func() { firstErr = fmt.Errorf("read part %d: %w", p.Number, err) })
					return
				}
				if int64(n) != p.Size {
					errOnce.Do(func() {
						firstErr = fmt.Errorf("short read for part %d: got %d want %d", p.Number, n, p.Size)
					})
					return
				}
				checksums[i] = computeCRC32C(data)
			}
		}()
	}
	wg.Wait()

	if firstErr != nil {
		return nil, firstErr
	}
	return checksums, nil
}

var crc32cTable = crc32.MakeTable(crc32.Castagnoli)

func computeCRC32C(data []byte) string {
	v := crc32.Checksum(data, crc32cTable)
	b := make([]byte, 4)
	binary.BigEndian.PutUint32(b, v)
	return base64.StdEncoding.EncodeToString(b)
}
