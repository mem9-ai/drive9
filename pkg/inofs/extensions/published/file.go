package published

import (
	"context"
	"sync/atomic"

	"github.com/mem9-ai/drive9/pkg/inofs"
)

type mainFile struct {
	router   *Router
	ino      uint64
	inner    inofs.File
	writable bool
	released atomic.Bool
}

var (
	_ inofs.File              = (*mainFile)(nil)
	_ inofs.BackingFDProvider = (*mainFile)(nil)
)

func (f *mainFile) Ino() uint64 { return f.ino }

func (f *mainFile) ReadAt(ctx context.Context, off int64, dst []byte) (int, error) {
	return f.inner.ReadAt(ctx, off, dst)
}

func (f *mainFile) WriteAt(ctx context.Context, off int64, data []byte) (int, error) {
	if !f.writable {
		return 0, inofs.ErrAccess
	}
	if f.router != nil {
		if err := f.router.guardMainInodeMutation(f.ino); err != nil {
			return 0, err
		}
	}
	n, err := f.inner.WriteAt(ctx, off, data)
	if f.router != nil {
		err = f.router.observeMainError(err)
	}
	return n, err
}

func (f *mainFile) Flush(ctx context.Context) error {
	err := f.inner.Flush(ctx)
	if f.router != nil {
		err = f.router.observeMainError(err)
	}
	return err
}

func (f *mainFile) Fsync(ctx context.Context, dataSync bool) error {
	err := f.inner.Fsync(ctx, dataSync)
	if f.router != nil {
		err = f.router.observeMainError(err)
	}
	return err
}

func (f *mainFile) Release(ctx context.Context) error {
	if f.released.Swap(true) {
		return nil
	}
	var err error
	if f.inner != nil {
		err = f.inner.Release(ctx)
	}
	if f.router != nil {
		f.router.releaseMainOpen(f.ino, f.writable)
	}
	return err
}

func (f *mainFile) BackingFD() (uintptr, bool) {
	if f == nil || f.released.Load() || f.inner == nil {
		return 0, false
	}
	if provider, ok := f.inner.(inofs.BackingFDProvider); ok {
		return provider.BackingFD()
	}
	return 0, false
}

type publishedFile struct {
	router   *Router
	mapping  *inoMapping
	target   *Target
	ino      uint64
	inner    inofs.File
	released atomic.Bool
}

var (
	_ inofs.File              = (*publishedFile)(nil)
	_ inofs.BackingFDProvider = (*publishedFile)(nil)
)

func (f *publishedFile) Ino() uint64 { return f.ino }

func (f *publishedFile) ReadAt(ctx context.Context, off int64, dst []byte) (int, error) {
	return f.inner.ReadAt(ctx, off, dst)
}

func (f *publishedFile) WriteAt(context.Context, int64, []byte) (int, error) {
	return 0, inofs.ErrReadOnly
}

func (f *publishedFile) Flush(ctx context.Context) error {
	return f.inner.Flush(ctx)
}

func (f *publishedFile) Fsync(ctx context.Context, dataSync bool) error {
	return f.inner.Fsync(ctx, dataSync)
}

func (f *publishedFile) Release(ctx context.Context) error {
	if f.released.Swap(true) {
		return nil
	}
	var err error
	if f.inner != nil {
		err = f.inner.Release(ctx)
	}
	if f.router != nil {
		f.router.releasePublishedOpen(f.mapping)
	}
	return err
}

func (f *publishedFile) BackingFD() (uintptr, bool) {
	if f == nil || f.released.Load() || f.inner == nil {
		return 0, false
	}
	if provider, ok := f.inner.(inofs.BackingFDProvider); ok {
		return provider.BackingFD()
	}
	return 0, false
}
