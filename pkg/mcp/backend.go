package mcp

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/url"

	"github.com/mem9-ai/drive9/pkg/client"
)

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

// ClientBackend adapts *client.Client to Backend.
type ClientBackend struct {
	client *client.Client
}

// NewClientBackend wraps a drive9 HTTP client for MCP tool execution.
func NewClientBackend(c *client.Client) (*ClientBackend, error) {
	if c == nil {
		return nil, fmt.Errorf("drive9 client is required")
	}
	return &ClientBackend{client: c}, nil
}

func (b *ClientBackend) List(ctx context.Context, path string) ([]client.FileInfo, error) {
	return b.client.ListCtx(ctx, path)
}

func (b *ClientBackend) Stat(ctx context.Context, path string) (*client.StatMetadataResult, error) {
	return b.client.StatMetadataCompatCtx(ctx, path)
}

func (b *ClientBackend) ReadStream(ctx context.Context, path string) (io.ReadCloser, error) {
	return b.client.ReadStream(ctx, path)
}

func (b *ClientBackend) Write(ctx context.Context, path string, data []byte, tags map[string]string, description *string) error {
	if len(tags) > 0 {
		if err := b.client.WriteStreamWithTags(ctx, path, bytes.NewReader(data), int64(len(data)), nil, tags); err != nil {
			return err
		}
		if description != nil {
			return b.client.SetMetadataCtx(ctx, path, client.SetMetadataOptions{Description: description})
		}
		return nil
	}
	if err := b.client.WriteCtx(ctx, path, data); err != nil {
		return err
	}
	if description != nil {
		return b.client.SetMetadataCtx(ctx, path, client.SetMetadataOptions{Description: description})
	}
	return nil
}

func (b *ClientBackend) Append(ctx context.Context, path string, data []byte) error {
	return b.client.AppendStream(ctx, path, bytes.NewReader(data), int64(len(data)), nil)
}

func (b *ClientBackend) Mkdir(ctx context.Context, path string) error {
	return b.client.MkdirCtx(ctx, path, 0)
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
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return b.client.Grep(query, pathPrefix, limit)
}

func (b *ClientBackend) Find(ctx context.Context, pathPrefix string, params url.Values) ([]client.SearchResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return b.client.Find(pathPrefix, params)
}
