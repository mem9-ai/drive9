// Package client provides the drive9 Go SDK.
// Strictly references agfs-sdk/go/client design patterns.
package client

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/net/http2"

	"github.com/mem9-ai/drive9/pkg/tagutil"
	"github.com/mem9-ai/drive9/pkg/viewprotocol"
)

// Client is the drive9 HTTP client.
type Client struct {
	baseURL               string
	apiKey                string
	actor                 string // X-Dat9-Actor header value (per-mount ID)
	httpClient            *http.Client
	smallFileThreshold    int64 // 0 means use DefaultSmallFileThreshold
	multipartAbortTimeout time.Duration
	view                  ViewBinding
	publishedLayer        string
	baseOrigin            *url.URL
	viewDownload          *viewprotocol.ViewDownloadClient

	// statusFetchMu serializes /v1/status fetches across concurrent callers
	// so a transient warm failure can be retried but two callers never
	// double-fetch. Set statusBody only on a successful HTTP 200, so a
	// timeout/5xx during warm never permanently caches "unknown" — the
	// next caller will retry.
	statusFetchMu sync.Mutex
	statusBody    atomic.Pointer[tenantStatusResponse]
	// statusMax / statusInline are atomic so warmup goroutines and hot-path
	// readers (commit queue, FUSE write decisions) coordinate without a
	// mutex. Race detector previously caught this when FUSE's async warm
	// raced with concurrent uploads.
	statusMax    atomic.Int64 // tenant max_upload_bytes from /v1/status; 0 if unavailable
	statusInline atomic.Int64 // server inline_threshold from /v1/status; 0 if unavailable

	// pacingRetryAttempts is how many extra attempts an idempotent request may
	// make after the server answered with a pacing refusal. Zero (the default)
	// returns the typed error to the caller; EnablePacingRetry sets it.
	pacingRetryAttempts int
}

// tenantStatusResponse mirrors the server's TenantStatusResponse JSON shape.
// Forward-compatible: unknown fields decode-and-ignore cleanly.
type tenantStatusResponse struct {
	Status                string                 `json:"status"`
	TenantID              string                 `json:"tenant_id,omitempty"`
	MaxUploadBytes        int64                  `json:"max_upload_bytes"`
	InlineThreshold       int64                  `json:"inline_threshold,omitempty"`
	MigrationCapabilities *MigrationCapabilities `json:"migration_capabilities,omitempty"`
	MigrationState        string                 `json:"migration_state,omitempty"`
	StorageCapabilities   *StorageCapabilities   `json:"storage_capabilities,omitempty"`
}

// StorageCapabilities is the server-advertised storage feature contract.
// A missing object means the server predates the contract.
type StorageCapabilities struct {
	// BatchWriteModeV1 promises atomic content+mode create, owner-only mode
	// authorization, and the definite-rejection contract on BatchWriteResult.
	BatchWriteModeV1 bool `json:"batch_write_mode_v1"`
	// CreateModeV1 means POST ?create=1&mode= applies the requested mode
	// on main and layer views, echoes mode and resource_id, and replays
	// idempotently by X-Dat9-Create-Id.
	CreateModeV1 bool `json:"create_mode_v1"`
	// CompletionIdentityV1 promises that create and V2 upload-complete
	// responses echo `resource_id` — the identity of the object the operation
	// actually published. A caller that must bind later writes to that object
	// checks this BEFORE publishing: without it, a successful publication
	// leaves no attributable identity and no safe inference.
	CompletionIdentityV1 bool `json:"completion_identity_v1"`
}

// MigrationCapabilities is the bounded Server contract. A missing object
// means the Server predates Migration V1; individual false fields mean that
// capability is unavailable on a Server that understands the contract.
type MigrationCapabilities struct {
	ChecksumRead      bool `json:"checksum_read"`
	ChecksumComplete  bool `json:"checksum_complete"`
	ConditionalCreate bool `json:"conditional_create"`
	ConditionalUpdate bool `json:"conditional_update"`
	EventIngest       bool `json:"event_ingest"`
}

// MigrationEvent is one post-grace conditional-write diagnostic event.
type MigrationEvent struct {
	EventID              string `json:"event_id"`
	EmittedAt            string `json:"emitted_at"`
	Phase                string `json:"phase"`
	RoundID              string `json:"round_id"`
	CASAttempt           int64  `json:"cas_attempt"`
	FirstSeenAt          string `json:"first_seen_at"`
	GraceSeconds         int64  `json:"grace_seconds"`
	JobID                string `json:"job_id"`
	VolumeID             string `json:"volume_id"`
	NodeName             string `json:"node_name"`
	PodName              string `json:"pod_name"`
	SpaceID              string `json:"space_id"`
	SourcePath           string `json:"source_path"`
	TargetPath           string `json:"target_path"`
	SourceVersionToken   string `json:"source_version_token"`
	Size                 int64  `json:"size"`
	Mtime                int64  `json:"mtime"`
	SourceChecksumSHA256 string `json:"source_checksum_sha256"`
	ResourceID           string `json:"resource_id"`
	Revision             int64  `json:"revision"`
	Drive9ChecksumSHA256 string `json:"drive9_checksum_sha256"`
	ExpectedRevision     int64  `json:"expected_revision"`
	Operation            string `json:"operation"`
	Result               string `json:"result"`
	ErrorClass           string `json:"error_class"`
	LatencyMS            int64  `json:"latency_ms"`
}

// ErrConflict reports an HTTP 409 write conflict from the server.
var ErrConflict = errors.New("conflict")

// ErrMigrationUnsupported reports a successful status response from a Server
// that does not expose the Migration V1 capability object.
var ErrMigrationUnsupported = errors.New("migration unsupported")

// StatusError preserves the HTTP status code for API errors.
type StatusError struct {
	StatusCode int
	Message    string
	Code       string
	// RetryAfter is the server's Retry-After hint: how long it asked the caller
	// to wait before trying again. Zero means no hint was sent.
	RetryAfter time.Duration
	// RateLimit is the pacing hint attached to an admission refusal (the budget
	// the request was measured against and what was left of it). Nil when the
	// response carried none.
	RateLimit *RateLimitInfo
	// PublishedPathMiss is set for a HEAD miss with verified proof headers.
	PublishedPathMiss *PublishedPathMiss
}

func (e *StatusError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	return fmt.Sprintf("HTTP %d", e.StatusCode)
}

func (e *StatusError) Is(target error) bool {
	return target == ErrConflict && e.StatusCode == http.StatusConflict
}

// IsTransientHTTPStatus reports responses for which a write can be retried
// after backoff. In particular, storage quota failures (507) are permanent.
func IsTransientHTTPStatus(code int) bool {
	switch code {
	case http.StatusRequestTimeout,
		http.StatusTooManyRequests,
		http.StatusInternalServerError,
		http.StatusBadGateway,
		http.StatusServiceUnavailable,
		http.StatusGatewayTimeout:
		return true
	default:
		return false
	}
}

// HasTransientS3XMLCode reports whether an S3 error contains a retryable
// code, such as RequestTimeout on HTTP 400 or OperationAborted on HTTP 409.
func HasTransientS3XMLCode(msg string) bool {
	_, rest, ok := strings.Cut(msg, "<Code>")
	if !ok {
		return false
	}
	code, _, ok := strings.Cut(rest, "</Code>")
	if !ok {
		return false
	}
	switch strings.TrimSpace(code) {
	case "RequestTimeout", "SlowDown", "InternalError", "ServiceUnavailable", "OperationAborted", "RequestExpired":
		return true
	default:
		return false
	}
}

// IsTransientWriteError recognizes retryable API, metadata and object-store
// failures. Callers must check their own lifetime before retrying an RPC timeout.
func IsTransientWriteError(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, ErrConflict) {
		return false
	}
	var status *StatusError
	if errors.As(err, &status) {
		return IsTransientHTTPStatus(status.StatusCode)
	}
	var meta *V2MetaError
	if errors.As(err, &meta) {
		return IsTransientHTTPStatus(meta.StatusCode) || meta.Code == V2MetaErrCodeTimeout
	}
	var put *presignedPutStatusError
	if errors.As(err, &put) {
		return IsTransientHTTPStatus(put.Status) || HasTransientS3XMLCode(put.Body)
	}
	// *url.Error implements net.Error even when wrapping local body-read or
	// scheme/TLS errors; classify its underlying error instead.
	var uerr *url.Error
	if errors.As(err, &uerr) && uerr.Err != nil {
		return IsTransientWriteError(uerr.Err)
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) {
		return true
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return true
	}
	var errno syscall.Errno
	if errors.As(err, &errno) {
		switch errno {
		case syscall.ECONNREFUSED, syscall.ECONNRESET, syscall.ECONNABORTED, syscall.EPIPE,
			syscall.EHOSTUNREACH, syscall.ENETUNREACH, syscall.ETIMEDOUT:
			return true
		default:
			return false
		}
	}
	var timeout interface{ Timeout() bool }
	return (errors.As(err, &timeout) && timeout.Timeout()) || isTransientHTTP2Error(err)
}

func isTransientHTTP2Error(err error) bool {
	var stream http2.StreamError
	var goAway http2.GoAwayError //nolint:staticcheck // Older x/net transports still return this type.
	if errors.As(err, &stream) || errors.As(err, &goAway) {
		return true
	}
	// net/http's bundled HTTP/2 errors aren't all exported. Match the
	// transport's message formats, never codes embedded in paths or URLs.
	for cause := errors.Unwrap(err); cause != nil; cause = errors.Unwrap(cause) {
		err = cause
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		for _, cause := range joined.Unwrap() {
			if isTransientHTTP2Error(cause) {
				return true
			}
		}
		return false
	}
	msg := strings.TrimPrefix(err.Error(), "v2/meta presigned PUT: ")
	if rest, ok := strings.CutPrefix(msg, "http2: Transport: cannot retry err ["); ok {
		inner, _, found := strings.Cut(rest, "] after Request.Body was written")
		if !found {
			return false
		}
		msg = inner
	}
	if strings.HasPrefix(msg, "stream error: stream ID ") ||
		strings.HasPrefix(msg, "http2: server sent GOAWAY") ||
		strings.HasPrefix(msg, "http2: Transport received GOAWAY") ||
		strings.HasPrefix(msg, "http2: Transport received Server's graceful shutdown GOAWAY") {
		return true
	}
	code := strings.TrimPrefix(msg, "http2: ")
	if rest, ok := strings.CutPrefix(code, "connection error: "); ok {
		code, _, _ = strings.Cut(rest, ": ") // optional connection failure reason
	} else {
		code = strings.TrimPrefix(code, "closing connection with ")
	}
	return code == "ENHANCE_YOUR_CALM" || code == "INTERNAL_ERROR"
}

// IsNotFound reports whether err is an HTTP 404 StatusError.
func IsNotFound(err error) bool {
	var se *StatusError
	return errors.As(err, &se) && se.StatusCode == http.StatusNotFound
}

// IsPathNotFound reports a server-confirmed absence (HTTP 404 with code
// PATH_NOT_FOUND), as returned by kind=file-if-match and kind=file-if-match-revision.
func IsPathNotFound(err error) bool {
	var se *StatusError
	return errors.As(err, &se) && se.StatusCode == http.StatusNotFound && se.Code == "PATH_NOT_FOUND"
}

// IsForbidden reports whether err is an HTTP 403 StatusError.
func IsForbidden(err error) bool {
	var se *StatusError
	return errors.As(err, &se) && se.StatusCode == http.StatusForbidden
}

// IsUnauthorized reports whether err is an HTTP 401 StatusError.
func IsUnauthorized(err error) bool {
	var se *StatusError
	return errors.As(err, &se) && se.StatusCode == http.StatusUnauthorized
}

// New creates a new drive9 client authenticated with an owner API key.
//
// Owner credentials reach the tenant management plane (CreateVaultSecret,
// IssueVaultGrant, audit, etc.) as well as the data plane. Use NewWithToken
// for delegated capability tokens; the two kinds are distinct in caller
// capability even though both are carried as `Authorization: Bearer` on the
// wire (server-side middleware disambiguates — see pkg/server/auth.go).
func New(baseURL, apiKey string) *Client {
	return newClient(baseURL, apiKey)
}

// NewWithToken creates a new drive9 client authenticated with a delegated
// capability token (JWT). Delegated callers can only reach read-path vault
// endpoints and the FUSE data-plane routes that capabilityAuthMiddleware
// resolves; admin-plane endpoints will 401 server-side. Choosing the
// constructor at the call site makes the principal kind explicit per Plan 9
// orthogonality — a "forget to check kind" bug class doesn't get a
// construction path.
func NewWithToken(baseURL, token string) *Client {
	return newClient(baseURL, token)
}

// newClient is the shared internal constructor for New and NewWithToken.
// Both credential kinds travel as `Authorization: Bearer` on the wire, so
// they share the same httpClient/transport wiring. Kind differentiation
// lives at the call site (constructor name) — there is no internal
// discriminator field. If a per-call-kind bug surfaces later, the minimal
// fix is a discriminator; meanwhile Invariant #7 keeps all authorization
// decisions server-side.
func newClient(baseURL, credential string) *Client {
	// Clone DefaultTransport to preserve Proxy, HTTP/2, dialer, and TLS defaults,
	// then tune connection pooling for concurrent multipart uploads, prefetch,
	// and repeated range reads against both drive9 and presigned S3 URLs.
	// Default MaxIdleConnsPerHost=2 forces new TLS handshakes for every
	// request beyond 2 in-flight, adding ~50-100ms per connection in WAN
	// deployments. Keep headroom above uploadMaxConcurrency so reads and
	// metadata calls do not evict upload connections.
	var transport *http.Transport
	if t, ok := http.DefaultTransport.(*http.Transport); ok {
		transport = t.Clone()
	} else {
		transport = &http.Transport{}
	}
	transport.MaxIdleConns = 256
	transport.MaxIdleConnsPerHost = 64
	transport.TLSHandshakeTimeout = 15 * time.Second
	transport.ResponseHeaderTimeout = 60 * time.Second
	transport.IdleConnTimeout = 90 * time.Second

	// Custom DialContext: fall back to public DNS (8.8.8.8, 1.1.1.1) when the
	// system resolver fails. Fixes DNS on Termux and minimal containers that
	// lack /etc/resolv.conf.
	baseDialer := &net.Dialer{Timeout: 10 * time.Second}
	fallbackResolver := &net.Resolver{
		PreferGo: true,
		Dial: func(ctx context.Context, network, address string) (net.Conn, error) {
			d := net.Dialer{Timeout: 5 * time.Second}
			// Try Google DNS first, then Cloudflare.
			conn, err := d.DialContext(ctx, "udp", "8.8.8.8:53")
			if err != nil {
				conn, err = d.DialContext(ctx, "udp", "1.1.1.1:53")
			}
			return conn, err
		},
	}
	transport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		// Try system resolver first.
		conn, err := baseDialer.DialContext(ctx, network, addr)
		if err == nil {
			return conn, nil
		}
		// Only fall back to public DNS on actual DNS resolution errors.
		// Non-DNS errors (connection refused, timeout, etc.) should not
		// leak internal hostnames to public resolvers.
		var dnsErr *net.DNSError
		if !errors.As(err, &dnsErr) {
			return nil, err
		}
		host, port, splitErr := net.SplitHostPort(addr)
		if splitErr != nil {
			return nil, err // return original error
		}
		ips, resolveErr := fallbackResolver.LookupHost(ctx, host)
		if resolveErr != nil || len(ips) == 0 {
			return nil, err // return original dial error
		}
		return baseDialer.DialContext(ctx, network, net.JoinHostPort(ips[0], port))
	}
	return &Client{
		baseURL:               strings.TrimRight(baseURL, "/"),
		apiKey:                credential,
		multipartAbortTimeout: defaultMultipartAbortTimeout,
		httpClient: &http.Client{
			Transport: transport,
			CheckRedirect: func(req *http.Request, via []*http.Request) error {
				if len(via) > 0 && (req.URL.Scheme != via[0].URL.Scheme || req.URL.Host != via[0].URL.Host) {
					req.Header.Del("Authorization")
					req.Header.Del("X-Dat9-Actor")
					req.Header.Del("X-TiDBCloud-Public-Key")
					req.Header.Del("X-TiDBCloud-Private-Key")
				}
				if len(via) >= 10 {
					return fmt.Errorf("too many redirects")
				}
				return nil
			},
		},
	}
}

// FileInfo represents a file entry from a directory listing.
type FileInfo struct {
	Name       string `json:"name"`
	Size       int64  `json:"size"`
	IsDir      bool   `json:"isDir"`
	Mtime      int64  `json:"mtime,omitempty"`    // Unix seconds, 0 means unknown
	Revision   int64  `json:"revision,omitempty"` // file revision from server; 0 means unknown (old server)
	Mode       uint32 `json:"mode,omitempty"`
	HasMode    bool   `json:"hasMode"`
	ResourceID string `json:"resource_id,omitempty"`
	Nlink      uint32 `json:"nlink,omitempty"`
	// ExtentIno is the JuiceFS inode for content_layout=extent entries,
	// discovered from the listing itself. 0 means single-layout, or a server
	// that predates the field; callers must fall back to a stat probe.
	ExtentIno uint64 `json:"extent_ino,omitempty"`
}

// StatResult represents file metadata from HEAD.
// StorageType identifies the server-side storage class of a file's content,
// as advertised in the X-Dat9-Storage-Type stat header. It mirrors the
// datastore storage-type enum on the wire: "db9" means the file content is
// stored inline in the database contents table (regardless of the database
// product), "s3" means it lives in object storage.
type StorageType string

const (
	StorageTypeDB9    StorageType = "db9"
	StorageTypeS3     StorageType = "s3"
	StorageTypeExtent StorageType = "extent"
)

// ContentLayout identifies the server's physical content layout.
type ContentLayout string

const (
	ContentLayoutSingle ContentLayout = "single"
	ContentLayoutExtent ContentLayout = "extent"
)

type StatResult struct {
	Size       int64
	IsDir      bool
	Revision   int64
	Mtime      time.Time
	Mode       uint32
	HasMode    bool // true when the server returned a mode header (including 0)
	ResourceID string
	Nlink      uint32
	// ChecksumSHA256 is empty when the Server omitted the whole-file checksum.
	// A valid checksum, including that of an empty file, is always non-empty.
	ChecksumSHA256 string
	// StorageType is the server-authoritative storage class (StorageTypeDB9
	// or StorageTypeS3) from the X-Dat9-Storage-Type header. Empty when the
	// server predates the header; callers must treat empty as "unknown" and
	// fall back to local heuristics.
	StorageType StorageType
	// ContentLayout is the server-authoritative physical layout from
	// X-Dat9-Content-Layout. Empty means the server omitted the header.
	ContentLayout ContentLayout
	// ExtentIno is the JuiceFS inode for content_layout=extent files.
	ExtentIno uint64
}

// MaxBatchStatPaths is the maximum number of paths accepted by BatchStatCtx.
const MaxBatchStatPaths = 256

// BatchStatOptions controls optional BatchStat response fields.
type BatchStatOptions struct {
	// IncludeChecksum requests each file's persisted whole-file SHA-256.
	IncludeChecksum bool
}

// MaxBatchReadSmallPaths is the maximum number of paths accepted by BatchReadSmallCtx.
const MaxBatchReadSmallPaths = 128

// MaxBatchWriteItems is the maximum number of write items accepted by BatchWriteCtx.
const MaxBatchWriteItems = 128

// MaxBatchWriteBytes is the maximum total payload accepted by BatchWriteCtx.
const MaxBatchWriteBytes int64 = 4 << 20

// BatchStatResult is one per-path result from BatchStatCtx.
//
// Status is the HTTP-like per-path status. A missing path returns Status 404
// in its own result instead of failing the whole batch.
type BatchStatResult struct {
	Path       string `json:"path"`
	Status     int    `json:"status"`
	Error      string `json:"error,omitempty"`
	Size       int64  `json:"size,omitempty"`
	IsDir      bool   `json:"isDir"`
	Revision   int64  `json:"revision,omitempty"`
	Mtime      int64  `json:"mtime,omitempty"` // Unix seconds, 0 means unknown
	Mode       uint32 `json:"mode,omitempty"`
	HasMode    bool   `json:"hasMode"`
	ResourceID string `json:"resource_id,omitempty"`
	Nlink      uint32 `json:"nlink,omitempty"`
	// ChecksumSHA256 is empty when checksum was not requested or unavailable.
	ChecksumSHA256 string `json:"checksum_sha256,omitempty"`
}

// OK reports whether the per-path batch stat result is successful.
func (r BatchStatResult) OK() bool {
	return r.Status >= 200 && r.Status < 300 && r.Error == ""
}

// BatchReadSmallResult is one per-path result from BatchReadSmallCtx.
//
// Data is JSON base64-encoded on the wire. Missing, directory, and too-large
// paths are reported as per-path errors. (Paths the server would reject with
// HTTP 400 never reach the wire: client-side validation fails the whole
// BatchReadSmallCtx call first.)
type BatchReadSmallResult struct {
	Path     string `json:"path"`
	Status   int    `json:"status"`
	Error    string `json:"error,omitempty"`
	Data     []byte `json:"data,omitempty"`
	Size     int64  `json:"size,omitempty"`
	Revision int64  `json:"revision,omitempty"`
	Mtime    int64  `json:"mtime,omitempty"` // Unix seconds, 0 means unknown
}

// OK reports whether the per-path batch read-small result is successful.
func (r BatchReadSmallResult) OK() bool {
	return r.Status >= 200 && r.Status < 300 && r.Error == ""
}

// BatchWriteItem is one conditional small-file write in a batch.
type BatchWriteItem struct {
	Path             string `json:"path"`
	ExpectedRevision int64  `json:"expected_revision"`
	Data             []byte `json:"data"`
	Mode             uint32 `json:"mode,omitempty"`
	HasMode          bool   `json:"hasMode,omitempty"`
}

// BatchWriteResult is one per-path result from BatchWriteCtx.
// Servers advertising storage_capabilities.batch_write_mode_v1 must reject
// scoped hasMode items before mutation with per-item status 403 and revision 0
// (or omitted). Other authorized content-only items may still commit. Backend
// errors never map to 403; post-commit errors preserve their committed revision.
// Only that per-item 403/0 is a definite authorization non-commit. Top-level
// errors and other per-item errors do not establish whether content committed.
// The server contract was introduced in https://github.com/tidbcloud/fs/pull/189;
// see docs/design/fuse-durability-policy.md for client fallback semantics.
type BatchWriteResult struct {
	Path       string `json:"path"`
	Status     int    `json:"status"`
	Error      string `json:"error,omitempty"`
	Revision   int64  `json:"revision,omitempty"`
	ResourceID string `json:"resource_id,omitempty"`
}

// OK reports whether the per-path batch write result is successful.
func (r BatchWriteResult) OK() bool {
	return r.Status >= 200 && r.Status < 300 && r.Error == ""
}

// StatMetadataResult represents enriched metadata from GET /v1/fs/{path}?stat=1.
type StatMetadataResult struct {
	Size          int64             `json:"size"`
	IsDir         bool              `json:"isdir"`
	ResourceID    string            `json:"resource_id,omitempty"`
	Nlink         uint32            `json:"nlink,omitempty"`
	Revision      int64             `json:"revision"`
	Mtime         *int64            `json:"mtime,omitempty"` // Unix seconds when known
	ContentType   string            `json:"content_type"`
	StorageType   StorageType       `json:"storage_type,omitempty"`
	ContentLayout ContentLayout     `json:"content_layout,omitempty"`
	SemanticText  string            `json:"semantic_text"`
	Description   string            `json:"description"`
	Tags          map[string]string `json:"tags"`
	Degraded      bool              `json:"degraded,omitempty"`

	// Btime is the dentry birth time in Unix seconds. Unlike Mtime it never
	// changes after creation. Absent on servers that do not record it.
	Btime *int64 `json:"btime,omitempty"`
	// FileType is the coarse kind of the file (image, audio, video, document,
	// archive, other). Empty on servers that do not classify files.
	FileType FileType `json:"file_type,omitempty"`
	// Media is the technical metadata the server probes for image, audio and
	// video files. It is absent for other files, when the probe fails, and on
	// servers without media probing.
	Media *MediaMetadata `json:"media,omitempty"`
}

var errStatMetadataCompatFallback = errors.New("stat metadata fallback to legacy HEAD")

// url builds the /v1/fs request URL for path, rejecting paths the server
// would refuse with HTTP 400 so callers fail fast client-side.
func (c *Client) url(path string) (string, error) {
	if err := validateFSPath(path); err != nil {
		return "", err
	}
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	return c.baseURL + "/v1/fs" + escapeFSPath(path), nil
}

// newFSRequest builds an HTTP request for the /v1/fs endpoint, rejecting
// paths the server would refuse with HTTP 400 so callers fail fast
// client-side. rawQuery includes the leading "?" or is empty.
func (c *Client) newFSRequest(ctx context.Context, method, path, rawQuery string, body io.Reader) (*http.Request, error) {
	reqURL, err := c.url(path)
	if err != nil {
		return nil, err
	}
	return http.NewRequestWithContext(ctx, method, reqURL+rawQuery, body)
}

func escapeFSPath(path string) string {
	// Escape each path byte that is unsafe in an HTTP request target while
	// retaining separators so the server receives the original path shape.
	escaped := url.PathEscape(path)
	return strings.ReplaceAll(escaped, "%2F", "/")
}

const pathHeaderEncodingBase64URL = "base64url"

func setSourcePathHeader(req *http.Request, header, path string) {
	if !strings.ContainsAny(path, "\r\n\t\x7f") && !strings.HasPrefix(path, " ") && !strings.HasSuffix(path, " ") {
		req.Header.Set(header, path)
		return
	}
	req.Header.Set(header, base64.RawURLEncoding.EncodeToString([]byte(path)))
	req.Header.Set("X-Dat9-Path-Encoding", pathHeaderEncodingBase64URL)
}

func (c *Client) RawGet(endpoint string) (*http.Response, error) {
	req, err := http.NewRequest(http.MethodGet, c.baseURL+endpoint, nil)
	if err != nil {
		return nil, err
	}
	return c.do(req)
}

func (c *Client) RawPost(endpoint string, body io.Reader) (*http.Response, error) {
	req, err := http.NewRequest(http.MethodPost, c.baseURL+endpoint, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	return c.do(req)
}

func (c *Client) RawDelete(endpoint string, body io.Reader) (*http.Response, error) {
	req, err := http.NewRequest(http.MethodDelete, c.baseURL+endpoint, body)
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	return c.do(req)
}

// SetActor sets the X-Dat9-Actor header value for all subsequent requests.
// Used by FUSE mounts to identify the per-mount actor for SSE self-filtering.
func (c *Client) SetActor(actor string) {
	c.actor = actor
}

// BaseURL returns the server base URL.
func (c *Client) BaseURL() string {
	return c.baseURL
}

// APIKey returns the API key.
func (c *Client) APIKey() string {
	return c.apiKey
}

// MaxUploadBytes returns the tenant's effective single-upload size cap as
// reported by GET /v1/status. The result is cached for the lifetime of the
// client (one fetch per process). Returns 0 if the server is older and does
// not include the field, or if the lookup fails — callers should treat 0 as
// "unknown" and fall back to a conservative local default.
func (c *Client) MaxUploadBytes(ctx context.Context) int64 {
	c.ensureTenantStatus(ctx)
	return c.statusMax.Load()
}

// Warm proactively populates the /v1/status cache so subsequent hot-path
// reads (CachedSmallFileThreshold, uploadThreshold) see the server-
// advertised values instead of falling back to compiled-in defaults.
// Failures are silent — the cache simply stays at zero and callers fall
// back. Idempotent; safe to call once at CLI/FUSE startup.
func (c *Client) Warm(ctx context.Context) {
	c.ensureTenantStatus(ctx)
}

// SetSmallFileThresholdForTests pins the client's small-file cutoff
// without consulting the server. Hot paths (uploadThreshold,
// CachedSmallFileThreshold) treat this override as authoritative and
// skip the network fetch entirely.
//
// Production code must NOT call this — the server is the threshold
// authority and clients are supposed to negotiate via /v1/status. The
// helper exists for unit tests that build fake HTTP servers without a
// /v1/status route and would otherwise force every upload through V2
// multipart (the safe-default when no server value is observable).
func (c *Client) SetSmallFileThresholdForTests(threshold int64) {
	c.smallFileThreshold = threshold
}

// SmallFileThreshold returns the server's DB-inline vs S3 storage cutoff as
// reported by GET /v1/status. The result is cached for the lifetime of the
// client. Returns 0 when the server omits the field (older builds) or when
// the lookup fails; callers should fall back to DefaultSmallFileThreshold.
//
// An explicit per-Client override set via testing or configuration takes
// precedence: when c.smallFileThreshold > 0 it short-circuits the network
// fetch and is returned as-is. This keeps unit tests deterministic and lets
// operators pin a threshold when needed.
func (c *Client) SmallFileThreshold(ctx context.Context) int64 {
	if c.smallFileThreshold > 0 {
		return c.smallFileThreshold
	}
	c.ensureTenantStatus(ctx)
	return c.statusInline.Load()
}

// CachedSmallFileThreshold returns the server-advertised threshold without
// triggering a network fetch. Returns 0 when no value has been negotiated
// yet. Use this on hot paths (commit queue, FUSE write decisions) to avoid
// surprising side-effect requests; defer the initial fetch to a single
// SmallFileThreshold call from a startup or warmup site.
func (c *Client) CachedSmallFileThreshold() int64 {
	if c.smallFileThreshold > 0 {
		return c.smallFileThreshold
	}
	return c.statusInline.Load()
}

// CachedBatchWriteModeSupported reports the negotiated batch content+mode
// contract without I/O. Missing, failed or older status responses disable it.
func (c *Client) CachedBatchWriteModeSupported() bool {
	if c == nil {
		return false
	}
	body := c.statusBody.Load()
	return body != nil && body.StorageCapabilities != nil && body.StorageCapabilities.BatchWriteModeV1
}

// WarmCompletionIdentity fetches the tenant status (bounded by ctx) so a
// later CachedCompletionIdentitySupported reflects the server's advertised
// contract. Callers that must decide BEFORE publishing use this: an
// un-warmed cache reads as "unsupported" and would refuse on a capable
// server.
func (c *Client) WarmCompletionIdentity(ctx context.Context) bool {
	if c == nil {
		return false
	}
	c.ensureTenantStatus(ctx)
	return c.CachedCompletionIdentitySupported()
}

// CachedCompletionIdentitySupported reports the negotiated completion-identity
// contract without I/O. Missing, failed or older status responses disable it,
// so a caller that requires an attributable identity treats "unknown" exactly
// like "absent" — the safe side.
func (c *Client) CachedCompletionIdentitySupported() bool {
	if c == nil {
		return false
	}
	body := c.statusBody.Load()
	return body != nil && body.StorageCapabilities != nil && body.StorageCapabilities.CompletionIdentityV1
}

// CheckCreateModeSupport reports whether the server advertises native
// creation-time mode support (storage_capabilities.create_mode_v1).
// Callers check this before publishing a non-default create so older servers
// cannot leave behind a default-mode placeholder when a post-create chmod is
// unsupported or denied.
func (c *Client) CheckCreateModeSupport(ctx context.Context) error {
	if c == nil {
		return syscall.EOPNOTSUPP
	}
	body, err := c.tenantStatus(ctx)
	if err != nil {
		var se *StatusError
		if errors.As(err, &se) {
			switch se.StatusCode {
			case http.StatusForbidden, http.StatusNotFound, http.StatusMethodNotAllowed:
				// Older servers may restrict status to owners or lack it entirely.
				return syscall.EOPNOTSUPP
			}
		}
		return err
	}
	if body.StorageCapabilities == nil || !body.StorageCapabilities.CreateModeV1 {
		return syscall.EOPNOTSUPP
	}
	return nil
}

// ensureTenantStatus is the compatibility warm path. Legacy getters
// intentionally ignore the concrete error and keep their zero-value fallback;
// Migration preflight uses tenantStatus directly and never ignores failures.
func (c *Client) ensureTenantStatus(ctx context.Context) {
	_, _ = c.tenantStatus(ctx)
}

// tenantStatus fetches and applies all status-backed Client settings as one
// successful cache entry. Failed requests leave the cache empty and retryable.
func (c *Client) tenantStatus(ctx context.Context) (tenantStatusResponse, error) {
	if body := c.statusBody.Load(); body != nil {
		return *body, nil
	}
	c.statusFetchMu.Lock()
	defer c.statusFetchMu.Unlock()
	if body := c.statusBody.Load(); body != nil {
		return *body, nil
	}
	body, err := c.fetchTenantStatus(ctx)
	if err != nil {
		// Transient failure (timeout, 5xx, network). Don't mark fetched —
		// a future Warm/MaxUploadBytes/SmallFileThreshold call will retry.
		// Hot-path reads continue to fall back to compiled defaults until
		// then.
		return tenantStatusResponse{}, err
	}
	return c.cacheTenantStatus(body)
}

// cacheTenantStatus is called with statusFetchMu held.
func (c *Client) cacheTenantStatus(body tenantStatusResponse) (tenantStatusResponse, error) {
	if body.MigrationCapabilities != nil && (body.MaxUploadBytes <= 0 || body.InlineThreshold <= 0) {
		return tenantStatusResponse{}, fmt.Errorf("invalid tenant status: migration capabilities require positive max_upload_bytes and inline_threshold")
	}
	if body.MaxUploadBytes > 0 {
		c.statusMax.Store(body.MaxUploadBytes)
	}
	if body.InlineThreshold > 0 {
		c.statusInline.Store(body.InlineThreshold)
	}
	// Mark fetched even when the server omits inline_threshold (older
	// build): that's an authoritative "no value", retrying won't help and
	// hot paths should stop attempting status fetches every call.
	c.statusBody.Store(&body)
	return body, nil
}

func (c *Client) fetchTenantStatus(ctx context.Context) (tenantStatusResponse, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/v1/status", nil)
	if err != nil {
		return tenantStatusResponse{}, fmt.Errorf("create tenant status request: %w", err)
	}
	resp, err := c.do(req)
	if err != nil {
		return tenantStatusResponse{}, fmt.Errorf("fetch tenant status: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return tenantStatusResponse{}, readError(resp)
	}
	var body tenantStatusResponse
	decoder := json.NewDecoder(resp.Body)
	if err := decoder.Decode(&body); err != nil {
		return tenantStatusResponse{}, fmt.Errorf("decode tenant status: %w", err)
	}
	var trailing json.RawMessage
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			err = errors.New("multiple JSON values")
		}
		return tenantStatusResponse{}, fmt.Errorf("decode tenant status trailing data: %w", err)
	}
	return body, nil
}

// GetMigrationCapabilities returns the exact Server Migration contract while
// preserving concrete transport, status, context, and decode errors.
func (c *Client) GetMigrationCapabilities(ctx context.Context) (MigrationCapabilities, error) {
	body, err := c.tenantStatus(ctx)
	if err != nil {
		return MigrationCapabilities{}, fmt.Errorf("fetch migration capabilities: %w", err)
	}
	if body.MigrationCapabilities == nil {
		return MigrationCapabilities{}, fmt.Errorf("%w: status omitted migration_capabilities", ErrMigrationUnsupported)
	}
	return *body.MigrationCapabilities, nil
}

// GetMigrationTenantID returns the stable identity of the authenticated target.
func (c *Client) GetMigrationTenantID(ctx context.Context) (string, error) {
	body, err := c.tenantStatus(ctx)
	if err != nil {
		return "", fmt.Errorf("fetch migration tenant identity: %w", err)
	}
	if body.TenantID == "" || strings.TrimSpace(body.TenantID) != body.TenantID {
		return "", fmt.Errorf("%w: status omitted a valid tenant_id", ErrMigrationUnsupported)
	}
	return body.TenantID, nil
}

// GetMigrationState returns the controller's durable migration state when the
// server advertises one. Empty means the tenant is not in a migration batch
// (or the server predates the field).
func (c *Client) GetMigrationState(ctx context.Context) (string, error) {
	// Migration state is mutable while the immutable status cache lives for the
	// Client's lifetime. Always fetch it instead of returning a warmed snapshot.
	body, err := c.fetchTenantStatus(ctx)
	if err != nil {
		return "", fmt.Errorf("fetch migration state: %w", err)
	}
	return strings.TrimSpace(body.MigrationState), nil
}

// GetTenantStatus fetches /v1/status fresh, bypassing the immutable status
// cache. It is used by mount startup gates that must observe a current tenant
// lifecycle state rather than a warmed snapshot.
func (c *Client) GetTenantStatus(ctx context.Context) (string, error) {
	body, err := c.fetchTenantStatus(ctx)
	if err != nil {
		return "", fmt.Errorf("fetch tenant status: %w", err)
	}
	return strings.TrimSpace(body.Status), nil
}

// PostMigrationEvent sends one diagnostic event to the optional Server
// endpoint. Reporting policy and non-blocking behavior belong to the Worker.
func (c *Client) PostMigrationEvent(ctx context.Context, event MigrationEvent) error {
	body, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("marshal migration event: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/v1/migration/events", bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("create migration event request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.do(req)
	if err != nil {
		return fmt.Errorf("post migration event: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("post migration event: %w", readError(resp))
	}
	return nil
}

func (c *Client) do(req *http.Request) (*http.Response, error) {
	return c.doWith(req, c.httpClient)
}

// doNoRedirect sends req like do but does not follow redirects, so callers that
// care about a 3xx (for example object-store redirects that must not be
// mistaken for an API response) can inspect it.
func (c *Client) doNoRedirect(req *http.Request) (*http.Response, error) {
	noRedirectClient := *c.httpClient
	noRedirectClient.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return c.doWith(req, &noRedirectClient)
}

// doWith applies the client's credential headers to req and executes it with
// hc. Credential plumbing lives here so do and doNoRedirect cannot drift apart.
func (c *Client) doWith(req *http.Request, hc *http.Client) (*http.Response, error) {
	out, err := c.rewriteRequestForView(req)
	if err != nil {
		return nil, err
	}
	if c.apiKey != "" {
		out.Header.Set("Authorization", "Bearer "+c.apiKey)
	}
	if c.actor != "" {
		out.Header.Set("X-Dat9-Actor", c.actor)
	}
	if c.publishedLayer == "" {
		return c.sendWithRetry(out, hc)
	}
	strict := *hc
	strict.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	resp, err := c.sendWithRetry(out, &strict)
	if err == nil && (resp.StatusCode < 300 || isReadRedirect(resp) || resp.StatusCode == http.StatusRequestedRangeNotSatisfiable) &&
		!c.matchesPublishedLayer(resp.Header) {
		_ = resp.Body.Close()
		return nil, fmt.Errorf("%w: unexpected published layer response", ErrInvalidViewRequest)
	}
	return resp, err
}

// Write uploads data to a remote path.
func (c *Client) Write(path string, data []byte) error {
	return c.WriteCtx(context.Background(), path, data)
}

// WriteCtx uploads data to a remote path with context support.
func (c *Client) WriteCtx(ctx context.Context, path string, data []byte) error {
	return c.WriteCtxConditional(ctx, path, data, -1)
}

// WriteCtxConditional uploads data to a remote path and applies the write only
// when expectedRevision matches the current server revision.
// expectedRevision semantics:
// - negative: unconditional write
// - zero: path must not already exist
// - positive: file must exist at exactly that revision
func (c *Client) WriteCtxConditional(ctx context.Context, path string, data []byte, expectedRevision int64) error {
	return c.WriteCtxConditionalWithTags(ctx, path, data, expectedRevision, nil)
}

// WriteCtxConditionalWithTags uploads data to a remote path with optional
// compare-and-set semantics and optional file tags.
// This method issues a single PUT request and is therefore intended for direct
// write paths. When tags are provided for a large file, the server rejects the
// request because large-file uploads must send tags in the multipart complete
// request instead of X-Dat9-Tag headers. Callers that need tag-aware uploads
// for large files should use WriteStreamWithSummaryAndTags or
// ResumeUploadWithSummaryAndTags.
//
// expectedRevision semantics:
// - negative: unconditional write
// - zero: path must not already exist
// - positive: file must exist at exactly that revision
func (c *Client) WriteCtxConditionalWithTags(ctx context.Context, path string, data []byte, expectedRevision int64, tags map[string]string) error {
	return c.writeCtxConditionalWithTagsAndDescription(ctx, path, data, expectedRevision, tags, "")
}

// WriteCtxConditionalWithDescription is like WriteCtxConditional but also sends
// a description header for the file.
func (c *Client) WriteCtxConditionalWithDescription(ctx context.Context, path string, data []byte, expectedRevision int64, description string) error {
	return c.writeCtxConditionalWithTagsAndDescription(ctx, path, data, expectedRevision, nil, description)
}

func (c *Client) writeCtxConditionalWithTagsAndDescription(ctx context.Context, path string, data []byte, expectedRevision int64, tags map[string]string, description string) error {
	_, err := c.writeCtxConditionalFull(ctx, path, data, expectedRevision, tags, description)
	return err
}

// WriteCtxConditionalWithRevision is like WriteCtxConditional but also returns
// the committed revision from the server response.
func (c *Client) WriteCtxConditionalWithRevision(ctx context.Context, path string, data []byte, expectedRevision int64) (int64, error) {
	return c.writeCtxConditionalFull(ctx, path, data, expectedRevision, nil, "")
}

// CreateFile creates an empty file.
func (c *Client) CreateFile(path string) (int64, error) {
	return c.CreateFileCtx(context.Background(), path)
}

// CreateFileCtx creates an empty file with context support and returns the
// committed file revision when the server reports it.
func (c *Client) CreateFileCtx(ctx context.Context, path string) (int64, error) {
	rev, _, err := c.CreateFileCreatedCtx(ctx, path)
	return rev, err
}

// CreateFileCreatedCtx also reports the identity of the object the create
// produced, when the server echoes one. That echo is the ONLY attributable
// proof of ownership for an absence-CAS create: a follow-up stat is a
// separate request and may describe a replacement that took the pathname in
// between, so binding its answer would let this descriptor write into a
// stranger's file. Servers that predate the echo leave it empty.
func (c *Client) CreateFileCreatedCtx(ctx context.Context, path string) (int64, string, error) {
	result, err := c.CreateFileWithModeCtx(ctx, path, ContentLayoutSingle, nil)
	return result.Revision, result.ResourceID, err
}

// CreateExtentFileCreatedCtx creates an empty file requesting native extent
// layout (`POST ?create=1&layout=extent`). It returns nativeExtent=true when
// the server echoes `content_layout == "extent"`. Against older servers that
// reject `?layout=extent` (e.g. scoped query allowlist) or ignore it, it
// falls back to `?create=1` with nativeExtent=false so the caller can track a
// 0-byte placeholder and upgrade it on first write.
func (c *Client) CreateExtentFileCreatedCtx(ctx context.Context, path string) (rev int64, resourceID string, nativeExtent bool, err error) {
	result, err := c.CreateFileWithModeCtx(ctx, path, ContentLayoutExtent, nil)
	return result.Revision, result.ResourceID, result.ContentLayout == ContentLayoutExtent, err
}

// CreateFileResult describes the file created by this request. Older servers
// may omit the identity, layout or applied mode.
type CreateFileResult struct {
	Revision      int64         `json:"revision"`
	ResourceID    string        `json:"resource_id"`
	ContentLayout ContentLayout `json:"content_layout"`
	Mode          *uint32       `json:"mode"`
}

// ModeApplied reports whether the create response confirmed the requested permissions.
func (r CreateFileResult) ModeApplied(mode uint32) bool {
	return r.Mode != nil && *r.Mode == mode
}

type createIDKey struct{}

// WithCreateID lets retries of the same file creation reuse its server-side identity.
func WithCreateID(ctx context.Context, createID string) context.Context {
	if createID == "" {
		return ctx
	}
	return context.WithValue(ctx, createIDKey{}, createID)
}

// CreateFileWithModeCtx sets an optional initial mode, including explicit zero.
// When mode is non-nil, it uses the must-understand ?create_mode=1 selector so
// older servers reject the request before creating a default-mode placeholder.
// An extent request without mode can fall back to a single-layout placeholder on old servers.
func (c *Client) CreateFileWithModeCtx(ctx context.Context, path string, layout ContentLayout, mode *uint32) (CreateFileResult, error) {
	query := "?create=1"
	if mode != nil {
		query = "?create_mode=1"
	}
	if layout == ContentLayoutExtent {
		query += "&layout=extent"
	}
	if mode != nil {
		query += "&mode=" + strconv.FormatUint(uint64(*mode), 10)
	}
	req, err := c.newFSRequest(ctx, http.MethodPost, path, query, nil)
	if err != nil {
		return CreateFileResult{}, err
	}
	if id, _ := ctx.Value(createIDKey{}).(string); id != "" {
		req.Header.Set("X-Dat9-Create-Id", id)
	}
	resp, err := c.do(req)
	if err != nil {
		return CreateFileResult{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	if layout == ContentLayoutExtent && mode == nil && (resp.StatusCode == http.StatusBadRequest || resp.StatusCode == http.StatusForbidden) {
		return c.CreateFileWithModeCtx(ctx, path, ContentLayoutSingle, mode)
	}
	if resp.StatusCode >= 300 {
		return CreateFileResult{}, readError(resp)
	}
	var result CreateFileResult
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil && !errors.Is(err, io.EOF) {
		return CreateFileResult{}, fmt.Errorf("decode create file response: %w", err)
	}
	if result.ResourceID != "" {
		if out := completedResourceSinkOf(ctx); out != nil {
			*out = result.ResourceID
		}
	}
	return result, nil
}

// Symlink creates a symbolic link at linkPath pointing to target.
func (c *Client) Symlink(target, linkPath string) error {
	return c.SymlinkCtx(context.Background(), target, linkPath)
}

// SymlinkCtx creates a symbolic link with context support.
func (c *Client) SymlinkCtx(ctx context.Context, target, linkPath string) error {
	body, err := json.Marshal(map[string]string{"target": target})
	if err != nil {
		return err
	}
	req, err := c.newFSRequest(ctx, http.MethodPost, linkPath, "?symlink=1", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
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

// Hardlink creates a hard link at dstPath pointing at srcPath's file entity.
func (c *Client) Hardlink(srcPath, dstPath string) error {
	return c.HardlinkCtx(context.Background(), srcPath, dstPath)
}

// HardlinkCtx creates a hard link with context support.
func (c *Client) HardlinkCtx(ctx context.Context, srcPath, dstPath string) error {
	if err := validateFSPath(srcPath); err != nil {
		return err
	}
	req, err := c.newFSRequest(ctx, http.MethodPost, dstPath, "?hardlink=1", nil)
	if err != nil {
		return err
	}
	setSourcePathHeader(req, "X-Dat9-Hardlink-Source", srcPath)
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

func (c *Client) writeCtxConditionalFull(ctx context.Context, path string, data []byte, expectedRevision int64, tags map[string]string, description string) (int64, error) {
	rev, err := c.writeCtxConditionalDirectOnly(ctx, path, data, expectedRevision, tags, description)
	if err != nil && mayBeExtentDirectWriteRejection(err, expectedRevision) {
		if st, statErr := c.StatCtx(ctx, path); statErr == nil && st != nil && !st.IsDir && st.ContentLayout == ContentLayoutExtent {
			extRev, extErr := c.writeExtentBytesConditional(ctx, path, data, expectedRevision, tags, description, nil, nil)
			if extErr == nil && extRev > 0 {
				if out := completedRevisionSinkOf(ctx); out != nil {
					*out = extRev
				}
			}
			return extRev, extErr
		}
	}
	return rev, err
}

func (c *Client) writeCtxConditionalDirectOnly(ctx context.Context, path string, data []byte, expectedRevision int64, tags map[string]string, description string) (int64, error) {
	req, err := c.newFSRequest(ctx, http.MethodPut, path, "", bytes.NewReader(data))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	if expectedRevision >= 0 {
		req.Header.Set("X-Dat9-Expected-Revision", strconv.FormatInt(expectedRevision, 10))
	}
	if id := expectedResourceOf(ctx); id != "" {
		// The identity precondition rides EVERY bound publication route,
		// direct PUT included, and INDEPENDENTLY of the numeric revision
		// CAS (a bound call with -1 still binds).
		req.Header.Set("X-Dat9-Expected-Resource", id)
	}
	if err := setTagHeaders(req, tags); err != nil {
		return 0, err
	}
	if description != "" {
		req.Header.Set("X-Dat9-Description", description)
	}
	resp, err := c.do(req)
	if err != nil {
		if expectedRevision >= 0 {
			err = markCommitAttempt(err)
		}
		return 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		if resp.StatusCode == http.StatusPreconditionFailed && expectedResourceOf(ctx) != "" {
			// Identity refusal (not an ordinary revision conflict): the
			// path's occupant is not the bound object.
			return 0, fmt.Errorf("%s: %w", path, ErrResourceMismatch)
		}
		err := readError(resp)
		if expectedRevision >= 0 {
			err = markCommitAttempt(err)
		}
		return 0, err
	}
	// Parse committed revision from response body.
	var result struct {
		Revision   int64  `json:"revision"`
		ResourceID string `json:"resource_id"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		// If response doesn't contain revision (old server), return 0.
		return 0, nil
	}
	// Publish the revision and resource_id to bound sinks: the direct-PUT path
	// is a publication like the V2 completion, and callers that must attribute a
	// revision/identity to exactly this write cannot rely on a follow-up Stat.
	if result.Revision > 0 {
		if out := completedRevisionSinkOf(ctx); out != nil {
			*out = result.Revision
		}
	}
	if result.ResourceID != "" {
		if out := completedResourceSinkOf(ctx); out != nil {
			*out = result.ResourceID
		}
	}
	return result.Revision, nil
}

// Read downloads a file's content.
func (c *Client) Read(path string) ([]byte, error) {
	return c.ReadCtx(context.Background(), path)
}

// ReadCtx downloads a file's content with context support.
func (c *Client) ReadCtx(ctx context.Context, path string) ([]byte, error) {
	// ReadStream validates the path (newFSRequest), follows presigned
	// redirects, and routes content_layout=extent reads to the JuiceFS data
	// plane when the server answers with an extent block plan.
	rc, err := c.ReadStream(ctx, path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rc.Close() }()
	return io.ReadAll(rc)
}

// ReadAt downloads at most length bytes starting at offset.
func (c *Client) ReadAt(path string, offset, length int64) ([]byte, error) {
	return c.ReadAtCtx(context.Background(), path, offset, length)
}

// ReadAtCtx downloads at most length bytes starting at offset with context support.
func (c *Client) ReadAtCtx(ctx context.Context, path string, offset, length int64) ([]byte, error) {
	rc, err := c.ReadStreamRange(ctx, path, offset, length)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rc.Close() }()
	return io.ReadAll(rc)
}

// BatchStatCtx returns lightweight metadata for up to MaxBatchStatPaths paths.
//
// Transport/request errors fail the method. Per-path stat errors are returned
// inside the corresponding BatchStatResult so one missing path does not fail
// the whole batch. A path that fails client-side validation (anything the
// server would reject with HTTP 400, e.g. backslashes or ".." segments)
// fails the whole call before any request is sent.
func (c *Client) BatchStatCtx(ctx context.Context, paths []string) ([]BatchStatResult, error) {
	return c.BatchStatWithOptionsCtx(ctx, paths, BatchStatOptions{})
}

// BatchStatWithOptionsCtx returns lightweight metadata with optional fields.
func (c *Client) BatchStatWithOptionsCtx(ctx context.Context, paths []string, opts BatchStatOptions) ([]BatchStatResult, error) {
	if len(paths) == 0 {
		return []BatchStatResult{}, nil
	}
	if len(paths) > MaxBatchStatPaths {
		return nil, fmt.Errorf("batch stat: %d paths exceeds limit of %d", len(paths), MaxBatchStatPaths)
	}
	for _, p := range paths {
		if err := validateFSPath(p); err != nil {
			return nil, err
		}
	}
	body, err := json.Marshal(struct {
		Paths           []string `json:"paths"`
		IncludeChecksum bool     `json:"include_checksum,omitempty"`
	}{Paths: paths, IncludeChecksum: opts.IncludeChecksum})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/v1/fs:batch-stat", bytes.NewReader(body))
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
	var out struct {
		Results []BatchStatResult `json:"results"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, fmt.Errorf("decode: %w", err)
	}
	if len(out.Results) != len(paths) {
		return nil, fmt.Errorf("batch stat: got %d results for %d paths", len(out.Results), len(paths))
	}
	return out.Results, nil
}

// BatchReadSmallCtx reads up to MaxBatchReadSmallPaths small inline files.
//
// Transport/request errors fail the method. Per-path read errors are returned
// inside the corresponding BatchReadSmallResult so one missing or too-large
// path does not fail the whole batch. A path that fails client-side validation
// (anything the server would reject with HTTP 400, e.g. backslashes or ".."
// segments) fails the whole call before any request is sent.
func (c *Client) BatchReadSmallCtx(ctx context.Context, paths []string, maxBytes int64) ([]BatchReadSmallResult, error) {
	return c.batchReadSmallCtx(ctx, paths, maxBytes, 0)
}

func (c *Client) batchReadSmallCtx(ctx context.Context, paths []string, maxBytes, maxResponseBytes int64) ([]BatchReadSmallResult, error) {
	if len(paths) == 0 {
		return []BatchReadSmallResult{}, nil
	}
	if len(paths) > MaxBatchReadSmallPaths {
		return nil, fmt.Errorf("batch read-small: %d paths exceeds limit of %d", len(paths), MaxBatchReadSmallPaths)
	}
	for _, p := range paths {
		if err := validateFSPath(p); err != nil {
			return nil, err
		}
	}
	body, err := json.Marshal(struct {
		Paths    []string `json:"paths"`
		MaxBytes int64    `json:"max_bytes,omitempty"`
	}{Paths: paths, MaxBytes: maxBytes})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/v1/fs:batch-read-small", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.do(req)
	if err != nil {
		return nil, err
	}
	responseBody := resp.Body
	defer func() { _ = responseBody.Close() }()
	if maxResponseBytes > 0 {
		raw, err := io.ReadAll(io.LimitReader(responseBody, maxResponseBytes+1))
		if err != nil {
			return nil, err
		}
		if int64(len(raw)) > maxResponseBytes {
			return nil, fmt.Errorf("batch read-small: response exceeds %d bytes", maxResponseBytes)
		}
		resp.Body = io.NopCloser(bytes.NewReader(raw))
	}
	if resp.StatusCode >= 300 {
		return nil, readError(resp)
	}
	var out struct {
		Results []BatchReadSmallResult `json:"results"`
	}
	decoder := json.NewDecoder(resp.Body)
	if err := decoder.Decode(&out); err != nil {
		return nil, fmt.Errorf("decode: %w", err)
	}
	if maxResponseBytes > 0 {
		if err := requireJSONEOF(decoder); err != nil {
			return nil, fmt.Errorf("decode: %w", err)
		}
	}
	if len(out.Results) != len(paths) {
		return nil, fmt.Errorf("batch read-small: got %d results for %d paths", len(out.Results), len(paths))
	}
	for i := range out.Results {
		if out.Results[i].Path != paths[i] {
			return nil, fmt.Errorf("batch read-small: result[%d] path = %q, want %q", i, out.Results[i].Path, paths[i])
		}
	}
	return out.Results, nil
}

// BatchWriteCtx writes up to MaxBatchWriteItems small files in one request.
//
// Transport/request errors fail the method. Per-path write errors are returned
// inside the corresponding BatchWriteResult so one conflict does not fail the
// whole batch. A path that fails client-side validation (anything the server
// would reject with HTTP 400, e.g. backslashes or ".." segments) fails the
// whole call before any request is sent.
func (c *Client) BatchWriteCtx(ctx context.Context, items []BatchWriteItem) ([]BatchWriteResult, error) {
	if len(items) == 0 {
		return []BatchWriteResult{}, nil
	}
	if c.view.LayerID != "" && len(items) > MaxLayerViewBatchWriteItems {
		return nil, fmt.Errorf("batch write: %d items exceeds limit of %d", len(items), MaxLayerViewBatchWriteItems)
	}
	if len(items) > MaxBatchWriteItems {
		return nil, fmt.Errorf("batch write: %d items exceeds limit of %d", len(items), MaxBatchWriteItems)
	}
	var total int64
	for _, item := range items {
		if err := validateFSPath(item.Path); err != nil {
			return nil, err
		}
		total += int64(len(item.Data))
		if total > MaxBatchWriteBytes {
			return nil, fmt.Errorf("batch write: %d bytes exceeds limit of %d", total, MaxBatchWriteBytes)
		}
	}
	body, err := json.Marshal(struct {
		Items []BatchWriteItem `json:"items"`
	}{Items: items})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/v1/fs:batch-write", bytes.NewReader(body))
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
	var out struct {
		Results []BatchWriteResult `json:"results"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, fmt.Errorf("decode: %w", err)
	}
	if len(out.Results) != len(items) {
		return nil, fmt.Errorf("batch write: got %d results for %d items", len(out.Results), len(items))
	}
	for i := range out.Results {
		if out.Results[i].Path != items[i].Path {
			return nil, fmt.Errorf("batch write: result[%d] path = %q, want %q", i, out.Results[i].Path, items[i].Path)
		}
	}
	return out.Results, nil
}

// Stat returns metadata for a path.
//
// Stat is the lightweight metadata interface based on HEAD. It is intended for
// callers that only need compact attributes (size/isdir/revision/mtime) and do
// not need enriched fields such as content_type, semantic_text, and tags.
func (c *Client) Stat(path string) (*StatResult, error) {
	return c.StatCtx(context.Background(), path)
}

// StatCtx returns metadata for a path with context support.
//
// StatCtx is the context-aware form of the lightweight HEAD-based Stat
// interface. Use StatMetadataCompatCtx when enriched metadata is required.
// StatResourceID stats a path for its resource identity only.
func (c *Client) StatResourceID(ctx context.Context, path string) (string, error) {
	st, err := c.StatCtx(ctx, path)
	if err != nil {
		return "", err
	}
	return st.ResourceID, nil
}

func (c *Client) StatCtx(ctx context.Context, path string) (*StatResult, error) {
	req, err := c.newFSRequest(ctx, http.MethodHead, path, "", nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		err := readError(resp)
		// A redirected HEAD may describe a different namespace path.
		if status, ok := err.(*StatusError); ok && resp.StatusCode == http.StatusNotFound &&
			!strings.HasSuffix(path, "/") && resp.Request != nil &&
			resp.Request.Method == http.MethodHead && (c.publishedLayer != "" || resp.Request.URL.String() == req.URL.String()) {
			status.PublishedPathMiss = c.publishedMiss(resp.Header)
		}
		return nil, err
	}
	s := &StatResult{
		IsDir: resp.Header.Get("X-Dat9-IsDir") == "true",
	}
	if cl := resp.Header.Get("Content-Length"); cl != "" {
		s.Size, _ = strconv.ParseInt(cl, 10, 64)
	}
	if rev := resp.Header.Get("X-Dat9-Revision"); rev != "" {
		s.Revision, _ = strconv.ParseInt(rev, 10, 64)
	}
	if mode := resp.Header.Get("X-Dat9-Mode"); mode != "" {
		s.HasMode = true
		if m, err := strconv.ParseUint(mode, 10, 32); err == nil {
			s.Mode = uint32(m)
		}
	}
	if mt := resp.Header.Get("X-Dat9-Mtime"); mt != "" {
		if sec, err := strconv.ParseInt(mt, 10, 64); err == nil {
			s.Mtime = time.Unix(sec, 0)
		}
	}
	s.ResourceID = resp.Header.Get("X-Dat9-Resource-ID")
	if c.publishedLayer != "" && !strings.HasPrefix(s.ResourceID, "published_") {
		return nil, fmt.Errorf("%w: missing published file identity", ErrInvalidViewRequest)
	}
	s.StorageType = StorageType(resp.Header.Get("X-Dat9-Storage-Type"))
	s.ContentLayout = ContentLayout(resp.Header.Get("X-Dat9-Content-Layout"))
	if ino := resp.Header.Get("X-Dat9-Extent-Ino"); ino != "" {
		s.ExtentIno, _ = strconv.ParseUint(ino, 10, 64)
	}
	s.ChecksumSHA256 = resp.Header.Get("X-Dat9-Checksum-SHA256")
	if nlink := resp.Header.Get("X-Dat9-Nlink"); nlink != "" {
		if n, err := strconv.ParseUint(nlink, 10, 32); err == nil {
			s.Nlink = uint32(n)
		}
	}
	return s, nil
}

// StatMetadata returns enriched metadata for a path, including mtime,
// content_type, semantic_text, and tags.
func (c *Client) StatMetadata(path string) (*StatMetadataResult, error) {
	return c.StatMetadataCtx(context.Background(), path)
}

// StatMetadataCtx returns enriched metadata for a path with context support.
func (c *Client) StatMetadataCtx(ctx context.Context, path string) (*StatMetadataResult, error) {
	req, err := c.newFSRequest(ctx, http.MethodGet, path, "?stat=1", nil)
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
	contentType := strings.ToLower(strings.TrimSpace(resp.Header.Get("Content-Type")))
	if !strings.HasPrefix(contentType, "application/json") {
		return nil, fmt.Errorf("%w: unexpected Content-Type %q", errStatMetadataCompatFallback, resp.Header.Get("Content-Type"))
	}
	// Intentionally do not require X-Dat9-Mtime here yet. The stat-specific
	// marker check will become useful once the server rollout is complete, and
	// for now we only gate the compat fallback on obvious non-JSON responses.
	var out StatMetadataResult
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, fmt.Errorf("decode stat metadata: %w", err)
	}
	if out.StorageType == "" {
		out.StorageType = StorageType(resp.Header.Get("X-Dat9-Storage-Type"))
	}
	if out.ContentLayout == "" {
		out.ContentLayout = ContentLayout(resp.Header.Get("X-Dat9-Content-Layout"))
	}
	if out.Tags == nil {
		out.Tags = map[string]string{}
	}
	return &out, nil
}

// StatMetadataCompat returns enriched metadata for a path and transparently
// falls back to legacy HEAD stat when the server does not support ?stat=1.
func (c *Client) StatMetadataCompat(path string) (*StatMetadataResult, error) {
	return c.StatMetadataCompatCtx(context.Background(), path)
}

// StatMetadataCompatCtx returns enriched metadata for a path with context
// support, and falls back to HEAD stat when ?stat=1 is unsupported by older
// servers.
func (c *Client) StatMetadataCompatCtx(ctx context.Context, path string) (*StatMetadataResult, error) {
	out, err := c.StatMetadataCtx(ctx, path)
	if err == nil {
		// Older servers omit storage_type/content_layout from GET ?stat=1 while
		// serving X-Dat9-Storage-Type and X-Dat9-Content-Layout on HEAD. Backfill
		// them best-effort only when both responses carry a positive matching
		// resource_id so concurrent inode replacement never mixes metadata.
		if !out.IsDir && out.ResourceID != "" && (out.ContentLayout == "" || out.StorageType == "") {
			if head, herr := c.StatCtx(ctx, path); herr == nil && head != nil && !head.IsDir &&
				head.ResourceID != "" && head.ResourceID == out.ResourceID {
				if out.StorageType == "" {
					out.StorageType = head.StorageType
				}
				if out.ContentLayout == "" {
					out.ContentLayout = head.ContentLayout
				}
			}
		}
		return out, nil
	}
	if !shouldFallbackStatMetadata(err) {
		return nil, err
	}
	statOut, statErr := c.StatCtx(ctx, path)
	if statErr != nil {
		return nil, statErr
	}
	var mtime *int64
	if !statOut.Mtime.IsZero() {
		unix := statOut.Mtime.Unix()
		mtime = &unix
	}
	return &StatMetadataResult{
		Size:          statOut.Size,
		IsDir:         statOut.IsDir,
		ResourceID:    statOut.ResourceID,
		Nlink:         statOut.Nlink,
		Revision:      statOut.Revision,
		Mtime:         mtime,
		ContentType:   "",
		StorageType:   statOut.StorageType,
		ContentLayout: statOut.ContentLayout,
		SemanticText:  "",
		Tags:          map[string]string{},
		Degraded:      true,
	}, nil
}

func shouldFallbackStatMetadata(err error) bool {
	var statusErr *StatusError
	if errors.As(err, &statusErr) {
		switch statusErr.StatusCode {
		case http.StatusBadRequest, http.StatusMethodNotAllowed, http.StatusNotImplemented:
			return true
		}
	}
	return errors.Is(err, errStatMetadataCompatFallback)
}

// Delete removes a file or directory.
func (c *Client) Delete(path string) error {
	return c.DeleteCtx(context.Background(), path)
}

// DeleteCtx removes a file or directory with context support.
func (c *Client) DeleteCtx(ctx context.Context, path string) error {
	return c.deleteCtx(ctx, path, false, "")
}

// DeleteFileCtx removes a file with a server-side type hint.
func (c *Client) DeleteFileCtx(ctx context.Context, path string) error {
	return c.deleteCtx(ctx, path, false, "file")
}

// DeleteFileConditionalCtx removes a regular file (?kind=file, never recursive)
// carrying optional revision and resource-identity preconditions.
func (c *Client) DeleteFileConditionalCtx(ctx context.Context, path string, expectedRev int64, expectedResourceID string) error {
	req, err := c.newFSRequest(ctx, http.MethodDelete, path, "?kind=file", nil)
	if err != nil {
		return err
	}
	if expectedRev > 0 {
		req.Header.Set("X-Dat9-Expected-Revision", strconv.FormatInt(expectedRev, 10))
	}
	if expectedResourceID != "" {
		req.Header.Set("X-Dat9-Expected-Resource", expectedResourceID)
	}
	resp, err := c.do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 400 {
		return readError(resp)
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxDeleteSuccessBodyBytes))
	return nil
}

// DeleteFileIfMatchRevisionCtx atomically unlinks a Main regular file only if
// both its resource identity and revision still match (?kind=file-if-match-revision).
// Servers that do not recognize this selector reject it with 400 rather than
// dropping the preconditions.
func (c *Client) DeleteFileIfMatchRevisionCtx(ctx context.Context, path string, expectedRev int64, expectedResourceID string) error {
	if expectedRev <= 0 || expectedResourceID == "" {
		return fmt.Errorf("conditional delete %s: expected revision and resource ID are required", path)
	}
	req, err := c.newFSRequest(ctx, http.MethodDelete, path, "?kind=file-if-match-revision", nil)
	if err != nil {
		return err
	}
	req.Header.Set("X-Dat9-Expected-Revision", strconv.FormatInt(expectedRev, 10))
	req.Header.Set("X-Dat9-Expected-Resource", expectedResourceID)
	resp, err := c.do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 400 {
		return readError(resp)
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxDeleteSuccessBodyBytes))
	return nil
}

// DeleteDirCtx removes an empty directory with a server-side type hint.
func (c *Client) DeleteDirCtx(ctx context.Context, path string) error {
	return c.deleteCtx(ctx, path, false, "dir")
}

// RemoveAll removes a file or directory tree recursively.
// If path names a regular file, RemoveAll behaves like Delete.
// If path does not exist, RemoveAll returns the same 404 *StatusError as Delete
// instead of succeeding like os.RemoveAll.
func (c *Client) RemoveAll(path string) error {
	return c.RemoveAllCtx(context.Background(), path)
}

// RemoveAllCtx removes a file or directory tree recursively with context support.
// It forwards to deleteCtx with recursive=true, so regular files use Delete
// semantics and missing paths return the same 404 *StatusError as RemoveAll.
// A large tree delete may exceed the server's per-request budget; the server
// then answers 503 and RemoveAllCtx retries with backoff (honoring Retry-After,
// at most removeAllMaxRetries times). Retrying is safe: the server-side sweep
// is resumable and idempotent, so a repeated DELETE continues it.
func (c *Client) RemoveAllCtx(ctx context.Context, path string) error {
	return c.deleteCtx(ctx, path, true, "")
}

// removeAllMaxRetries bounds the 503 retry loop for recursive deletes. The
// server answers 503 (ErrDeleteIncomplete) when a batched recursive delete
// exhausts its transaction/time budget; the sweep is resumable and idempotent,
// so re-issuing the same DELETE continues where it left off. The server-side
// contract lives in tidbcloud/fs (https://github.com/tidbcloud/fs/pull/39);
// ErrDeleteIncomplete is defined there, not in this repo. Note this only
// helps when the server's budget trips before the gateway/client deadline —
// a huge tree can still be cut off by an upstream timeout first (the async
// delete follow-up covers that case).
const removeAllMaxRetries = 4

// removeAllMaxRetryDelay caps the Retry-After value honored by the recursive
// delete retry loop, so a bogus header (e.g. "999999") cannot park the client
// for days. The exponential backoff fallback is already bounded by
// removeAllMaxRetries and needs no cap.
const removeAllMaxRetryDelay = 60 * time.Second

// Successful DELETE responses only carry a small JSON acknowledgment.
const maxDeleteSuccessBodyBytes int64 = 4 << 10

// Start this budget only after success headers arrive, so a slow DELETE
// operation does not lose time from its response-body drain window.
const maxDeleteSuccessDrainTime = time.Second

// removeAllRetryDelay computes how long to wait before retrying a recursive
// delete after a 503. A valid, non-negative Retry-After value (integer
// delta-seconds) is honored, clamped to removeAllMaxRetryDelay; a missing or
// invalid header falls back to the passed backoff.
func removeAllRetryDelay(retryAfter string, backoff time.Duration) time.Duration {
	// Honoring 0 as an immediate retry is intentional: the server explicitly
	// dictates the delay, and the loop is bounded to 1 + removeAllMaxRetries
	// requests. parseRetryAfter already bounds an absurd header, and the value is
	// clamped again here to this loop's own ceiling.
	if delay, ok := parseRetryAfter(retryAfter); ok {
		if delay > removeAllMaxRetryDelay {
			delay = removeAllMaxRetryDelay
		}
		return delay
	}
	return backoff
}

func (c *Client) deleteCtx(ctx context.Context, path string, recursive bool, kind string) error {
	// Use an explicit value to avoid intermediaries dropping bare "?recursive".
	var rawQuery string
	if recursive {
		rawQuery = "?recursive=1"
	} else if kind != "" {
		rawQuery = "?kind=" + url.QueryEscape(kind)
	}

	backoff := time.Second
	for attempt := 0; ; attempt++ {
		req, err := c.newFSRequest(ctx, http.MethodDelete, path, rawQuery, nil)
		if err != nil {
			return err
		}
		requestCtx, cancelRequest := context.WithCancel(req.Context())
		req = req.WithContext(requestCtx)
		resp, err := c.do(req)
		if err != nil {
			cancelRequest()
			return err
		}
		if recursive && resp.StatusCode == http.StatusServiceUnavailable && attempt < removeAllMaxRetries {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			cancelRequest()
			delay := removeAllRetryDelay(resp.Header.Get("Retry-After"), backoff)
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
			backoff *= 2
			continue
		}
		// Retry branches close the body explicitly before continuing; this
		// defer only covers the terminal iteration that returns from the loop.
		defer cancelRequest()
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode >= 300 {
			return readError(resp)
		}
		if resp.StatusCode >= http.StatusOK {
			// Reaching EOF lets HTTP/1.1 reuse the connection. Bound unexpected
			// bodies, and do not turn an acknowledged delete into a failure.
			timer := time.AfterFunc(maxDeleteSuccessDrainTime, cancelRequest)
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxDeleteSuccessBodyBytes+1))
			timer.Stop()
		}
		return nil
	}
}

// Copy performs a server-side zero-copy (same file_id, new path).
func (c *Client) Copy(srcPath, dstPath string) error {
	return c.CopyCtx(context.Background(), srcPath, dstPath)
}

// CopyCtx performs a server-side zero-copy with context support so
// callers can cancel mid-flight (e.g., Ctrl+C during a recursive
// tree copy). The non-Ctx Copy delegates here so both paths share
// the same request shape.
func (c *Client) CopyCtx(ctx context.Context, srcPath, dstPath string) error {
	if err := validateFSPath(srcPath); err != nil {
		return err
	}
	req, err := c.newFSRequest(ctx, http.MethodPost, dstPath, "?copy", nil)
	if err != nil {
		return err
	}
	setSourcePathHeader(req, "X-Dat9-Copy-Source", srcPath)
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

// Rename moves/renames a file or directory (metadata-only).
func (c *Client) Rename(oldPath, newPath string) error {
	return c.RenameCtx(context.Background(), oldPath, newPath)
}

// RenameCtx moves/renames a file or directory with context support.
func (c *Client) RenameCtx(ctx context.Context, oldPath, newPath string) error {
	if err := validateFSPath(oldPath); err != nil {
		return err
	}
	req, err := c.newFSRequest(ctx, http.MethodPost, newPath, "?rename", nil)
	if err != nil {
		return err
	}
	setSourcePathHeader(req, "X-Dat9-Rename-Source", oldPath)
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

// Mkdir creates a directory.
func (c *Client) Mkdir(path string) error {
	return c.MkdirCtx(context.Background(), path, 0o755)
}

// MkdirCtx creates a directory with context support.
func (c *Client) MkdirCtx(ctx context.Context, path string, mode uint32) error {
	rawQuery := "?mkdir"
	if mode != 0o755 {
		rawQuery += "&mode=" + strconv.FormatUint(uint64(mode), 10)
	}
	req, err := c.newFSRequest(ctx, http.MethodPost, path, rawQuery, nil)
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

// Chmod updates the permission bits of a file.
func (c *Client) Chmod(path string, mode uint32) error {
	return c.ChmodCtx(context.Background(), path, mode)
}

// ChmodCtx updates the permission bits of a file with context support.
func (c *Client) ChmodCtx(ctx context.Context, path string, mode uint32) error {
	body, err := json.Marshal(map[string]uint32{"mode": mode})
	if err != nil {
		return err
	}
	req, err := c.newFSRequest(ctx, http.MethodPost, path, "?chmod", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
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

func readError(resp *http.Response) error {
	body, _ := io.ReadAll(resp.Body)
	var errResp struct {
		Error string `json:"error"`
		Code  string `json:"code"`
	}
	var nestedErr struct {
		Error struct {
			Message string `json:"message"`
			Code    string `json:"code"`
		} `json:"error"`
	}
	statusErr := &StatusError{StatusCode: resp.StatusCode}
	switch {
	case json.Unmarshal(body, &errResp) == nil && errResp.Error != "":
		statusErr.Message = errResp.Error
		statusErr.Code = errResp.Code
	case json.Unmarshal(body, &nestedErr) == nil && nestedErr.Error.Message != "":
		statusErr.Message = nestedErr.Error.Message
		statusErr.Code = nestedErr.Error.Code
	default:
		statusErr.Message = fmt.Sprintf("HTTP %d: %s", resp.StatusCode, string(body))
	}
	// The pacing contract rides on the headers, not the body, so every error
	// keeps it: a caller that wants to pace itself does not have to parse the
	// message string.
	return attachPacingHeaders(statusErr, resp.Header)
}

func (c *Client) SQL(query string) ([]map[string]interface{}, error) {
	body, err := json.Marshal(map[string]string{"query": query})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequest(http.MethodPost, c.baseURL+"/v1/sql", bytes.NewReader(body))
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
	var rows []map[string]interface{}
	if err := json.NewDecoder(resp.Body).Decode(&rows); err != nil {
		return nil, fmt.Errorf("decode: %w", err)
	}
	return rows, nil
}

type SearchResult struct {
	Path      string   `json:"path"`
	Name      string   `json:"name"`
	SizeBytes int64    `json:"size_bytes"`
	Score     *float64 `json:"score,omitempty"`
}

func (c *Client) Grep(query, pathPrefix string, limit int) ([]SearchResult, error) {
	return c.GrepCtx(context.Background(), query, pathPrefix, limit)
}

func (c *Client) GrepCtx(ctx context.Context, query, pathPrefix string, limit int) ([]SearchResult, error) {
	rawQuery := "?grep=" + url.QueryEscape(query)
	if limit > 0 {
		rawQuery += "&limit=" + strconv.Itoa(limit)
	}
	return c.getSearchResults(ctx, pathPrefix, rawQuery)
}

func (c *Client) Find(pathPrefix string, params url.Values) ([]SearchResult, error) {
	return c.FindCtx(context.Background(), pathPrefix, params)
}

func (c *Client) FindCtx(ctx context.Context, pathPrefix string, params url.Values) ([]SearchResult, error) {
	q := url.Values{}
	for k, vals := range params {
		q[k] = append([]string(nil), vals...)
	}
	q.Set("find", "")
	return c.getSearchResults(ctx, pathPrefix, "?"+q.Encode())
}

func (c *Client) getSearchResults(ctx context.Context, pathPrefix, rawQuery string) ([]SearchResult, error) {
	req, err := c.newFSRequest(ctx, http.MethodGet, pathPrefix, rawQuery, nil)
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
	var results []SearchResult
	if err := json.NewDecoder(resp.Body).Decode(&results); err != nil {
		return nil, err
	}
	return results, nil
}

// validateTags applies the same client-side validation across direct PUT,
// multipart upload, and resume flows. Multipart tags are still sent only in
// the final complete request, but validating up front avoids uploading parts
// before discovering an invalid tag and prevents json.Marshal from silently
// replacing invalid UTF-8 in complete payloads.
func validateTags(tags map[string]string) error {
	if len(tags) == 0 {
		return nil
	}
	for k := range tags {
		if err := tagutil.ValidateEntry(k, tags[k]); err != nil {
			return err
		}
	}
	return nil
}

func setTagHeaders(req *http.Request, tags map[string]string) error {
	if len(tags) == 0 {
		return nil
	}
	if err := validateTags(tags); err != nil {
		return err
	}
	keys := make([]string, 0, len(tags))
	for k := range tags {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		req.Header.Add("X-Dat9-Tag", k+"="+tags[k])
	}
	return nil
}
