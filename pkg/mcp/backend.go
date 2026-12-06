package mcp

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strings"
	"sync/atomic"
	"unicode/utf8"

	"github.com/mem9-ai/drive9/pkg/backend"
	"github.com/mem9-ai/drive9/pkg/client"
)

const defaultDirMode uint32 = 0o755

// errPartialWrite marks errors returned after file bytes have already landed
// (for example, post-write conditional metadata clear failure) so JSON-RPC
// cancellation handling never replaces a partial-write report with -32800.
var errPartialWrite = errors.New("content written")

// Backend defines the narrow drive9 filesystem operations exposed by the MCP
// server. Vault, admin, and raw SQL operations are intentionally excluded.
type Backend interface {
	List(ctx context.Context, path string) ([]client.FileInfo, error)
	Stat(ctx context.Context, path string) (*client.StatMetadataResult, error)
	ReadStream(ctx context.Context, path string) (io.ReadCloser, error)
	Write(ctx context.Context, path string, data []byte, tags map[string]string, description *string) error
	Append(ctx context.Context, path string, data []byte) error
	Mkdir(ctx context.Context, path string) error
	Rename(ctx context.Context, src, dst string) error
	Remove(ctx context.Context, path string, recursive bool) error
	Grep(ctx context.Context, query, pathPrefix string, limit int) ([]client.SearchResult, error)
	Find(ctx context.Context, pathPrefix string, params url.Values) ([]client.SearchResult, error)
}

// validateDescription enforces a single contract across MCP argument checking
// and direct/multipart HTTP uploads so small inline PUTs (X-Dat9-Description
// header) and larger multipart initiates behave identically.
func validateDescription(desc string) error {
	if !utf8.ValidString(desc) {
		return fmt.Errorf("description must be valid UTF-8")
	}
	if utf8.RuneCountInString(desc) > backend.MaxDescriptionLen {
		return fmt.Errorf("description exceeds %d characters", backend.MaxDescriptionLen)
	}
	for _, r := range desc {
		if r < 0x20 || r == 0x7f {
			return fmt.Errorf("description must not contain control characters")
		}
	}
	return nil
}

// ClientBackend adapts *client.Client to Backend.
type ClientBackend struct {
	client        *client.Client
	redactTokens  []string
	condSetMetaOK atomic.Bool
}

// NewClientBackend wraps a drive9 HTTP client for MCP tool execution.
func NewClientBackend(c *client.Client) (*ClientBackend, error) {
	if c == nil {
		return nil, fmt.Errorf("drive9 client is required")
	}
	var tokens []string
	if raw := strings.TrimSpace(c.BaseURL()); raw != "" {
		tokens = append(tokens, raw)
		if u, err := url.Parse(raw); err == nil {
			if u.Host != "" {
				tokens = append(tokens, u.Host)
			}
			if h := u.Hostname(); h != "" {
				tokens = append(tokens, h)
			}
		}
	}
	return &ClientBackend{client: c, redactTokens: tokens}, nil
}

func (b *ClientBackend) backendEndpoints() []string {
	return b.redactTokens
}

type boundedListBackend interface {
	ListBounded(ctx context.Context, path string, maxEntries int) ([]client.FileInfo, error)
}

func (b *ClientBackend) List(ctx context.Context, path string) ([]client.FileInfo, error) {
	return b.ListBounded(ctx, path, DefaultMaxListEntries+1)
}

// ListBounded fetches up to maxEntries directory items while capping each HTTP
// response body at maxListResponseBytes.
func (b *ClientBackend) ListBounded(ctx context.Context, path string, maxEntries int) ([]client.FileInfo, error) {
	if maxEntries < 1 {
		maxEntries = DefaultMaxListEntries + 1
	}
	res, err := b.client.ListWithOptionsCtx(ctx, path, client.ListOptions{
		Limit:            maxEntries,
		MaxResponseBytes: maxListResponseBytes,
	})
	return res.Entries, err
}

func (b *ClientBackend) Stat(ctx context.Context, path string) (*client.StatMetadataResult, error) {
	return b.client.StatMetadataCompatCtx(ctx, path)
}

func (b *ClientBackend) ReadStream(ctx context.Context, path string) (io.ReadCloser, error) {
	return b.client.ReadStream(ctx, path)
}

func (b *ClientBackend) Write(ctx context.Context, path string, data []byte, tags map[string]string, description *string) error {
	if description != nil {
		if err := validateDescription(*description); err != nil {
			return err
		}
	}
	if description != nil && *description == "" && !b.condSetMetaOK.Load() {
		if err := client.ProbeConditionalSetMetaCtx(ctx, b.client, path); err != nil {
			return err
		}
		b.condSetMetaOK.Store(true)
	}
	var opts []client.WriteOption
	if tags != nil {
		opts = append(opts, client.WithTags(tags))
	}
	if description != nil && *description != "" {
		opts = append(opts, client.WithDescription(*description))
	}
	var (
		committedRevision   int64
		committedResourceID string
		noopZeroRev         int64
		noopZeroRes         string
		noopZeroMatched     bool
	)
	writeCtx := client.WithCompletedRevisionSink(
		client.WithCompletedResourceSink(ctx, &committedResourceID),
		&committedRevision,
	)
	if len(data) == 0 && description != nil && *description == "" {
		writeCtx = client.WithZeroExtentNoopIdentitySink(writeCtx, &noopZeroRev, &noopZeroRes, &noopZeroMatched)
	}
	if _, err := b.client.WriteStreamWithSummary(writeCtx, path, bytes.NewReader(data), int64(len(data)), nil, opts...); err != nil {
		return err
	}
	// Explicitly clearing an existing description with "" requires SetMetadataCtx,
	// bound to the revision and resource_id committed by this Write (or observed on
	// a zero-mutation 0-byte extent no-op) so a concurrent overwrite or replacement
	// file's description is never wiped.
	if description != nil && *description == "" {
		if noopZeroMatched && committedRevision == 0 && committedResourceID == "" {
			committedRevision = noopZeroRev
			committedResourceID = noopZeroRes
		}
		if committedRevision <= 0 || strings.TrimSpace(committedResourceID) == "" {
			return fmt.Errorf("%w, but clearing description aborted: write response missing revision or resource_id precondition", errPartialWrite)
		}
		metaOpts := client.SetMetadataOptions{
			Description:        description,
			ExpectedRevision:   committedRevision,
			ExpectedResourceID: committedResourceID,
		}
		if err := b.client.SetMetadataCtx(ctx, path, metaOpts); err != nil {
			return fmt.Errorf("%w, but clearing description failed: %w", errPartialWrite, err)
		}
	}
	return nil
}

func (b *ClientBackend) Append(ctx context.Context, path string, data []byte) error {
	return b.client.AppendStream(ctx, path, bytes.NewReader(data), int64(len(data)), nil)
}

func (b *ClientBackend) Mkdir(ctx context.Context, path string) error {
	return b.client.MkdirCtx(ctx, path, defaultDirMode)
}

func (b *ClientBackend) Rename(ctx context.Context, src, dst string) error {
	return b.client.RenameCtx(ctx, src, dst)
}

func (b *ClientBackend) Remove(ctx context.Context, path string, recursive bool) error {
	if recursive {
		return b.client.RemoveAllCtx(ctx, path)
	}
	return b.client.DeleteCtx(ctx, path)
}

func (b *ClientBackend) Grep(ctx context.Context, query, pathPrefix string, limit int) ([]client.SearchResult, error) {
	return b.client.GrepCtx(ctx, query, pathPrefix, limit)
}

func (b *ClientBackend) Find(ctx context.Context, pathPrefix string, params url.Values) ([]client.SearchResult, error) {
	return b.client.FindCtx(ctx, pathPrefix, params)
}
