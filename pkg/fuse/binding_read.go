package fuse

import (
	"context"
	"errors"
	"io"
	"syscall"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/mountpath"
)

func publishedIdentityChanged(old, current string) bool {
	return old != "" && current != "" && old != current &&
		(client.IsPublishedResourceID(old) || client.IsPublishedResourceID(current))
}

// Published files use a version-bound reader instead of the mutable path and
// cache state used by the writeback and Extent engines.
func (f *FS) openPublishedFile(ctx context.Context, path string, entry *InodeEntry, flags uint32) (fs.Result, error) {
	if flags&uint32(syscall.O_ACCMODE|syscall.O_TRUNC) != uint32(syscall.O_RDONLY) {
		return fs.Result{}, syscall.EROFS
	}
	read, err := f.publishedReadClient.OpenPublishedRead(ctx, mountpath.ToRemote(f.rootTag, path), entry.ResourceID)
	switch {
	case errors.Is(err, client.ErrReadContext), client.IsNotFound(err):
		return fs.Result{}, syscall.ESTALE
	case client.IsForbidden(err), client.IsUnauthorized(err):
		return fs.Result{}, syscall.EACCES
	case err != nil:
		return fs.Result{}, err
	}
	return fs.Result{Handle: &publishedFileHandle{read: read, size: entry.Size}}, nil
}

type publishedFileHandle struct {
	read *client.PublishedRead
	size int64
}

func (h *publishedFileHandle) Read(ctx context.Context, off int64, dst []byte) (int, error) {
	if off < 0 {
		return 0, syscall.EINVAL
	}
	if off >= h.size {
		return 0, io.EOF
	}
	n, err := h.read.ReadAt(ctx, dst[:min(int64(len(dst)), h.size-off)], off)
	if errors.Is(err, client.ErrReadContext) {
		return n, syscall.ESTALE
	}
	if err == io.EOF {
		return n, io.ErrUnexpectedEOF
	}
	return n, err
}

func (*publishedFileHandle) Write(context.Context, int64, []byte) error { return syscall.EROFS }
func (*publishedFileHandle) Sync(context.Context) error                 { return nil }
func (*publishedFileHandle) Flush(context.Context) error                { return nil }
func (*publishedFileHandle) Release(context.Context) error              { return nil }
