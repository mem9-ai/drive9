package fuse

import (
	"context"
	"errors"
	"io"
	"strconv"
	"sync"
	"syscall"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/extensions/core"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
)

func publishedIdentityChanged(old, oldFSID, current, currentFSID string) bool {
	return oldFSID != currentFSID || (oldFSID != "" && old != "" && current != "" && old != current)
}

func (f *FS) publishedDirectoryCandidate(path string, entry *InodeEntry) bool {
	boundFS, relative, _ := f.bindingScope(path)
	return boundFS.client != nil && entry != nil && (fs.HasPublishedFSIdentity(entry.ResourceID, entry.PublishedFSID) || relative == "/" && entry.ProjectedDir)
}

// Published files use a version-bound reader instead of the mutable path and
// cache state used by the writeback and Extent engines.
func (f *FS) openPublishedFile(ctx context.Context, path string, entry *InodeEntry, flags uint32, caller fs.Caller) (fs.Result, error) {
	if flags&uint32(syscall.O_ACCMODE|syscall.O_TRUNC) != uint32(syscall.O_RDONLY) {
		return fs.Result{}, syscall.EROFS
	}
	boundFS, remote, _ := f.bindingScope(path)
	reader := boundFS.client
	if reader == nil || boundFS.fsID != entry.PublishedFSID {
		return fs.Result{}, syscall.ESTALE
	}
	// Only the bounded OPEN pins the version and seeds the cache. Subsequent
	// reads use their own interruptible contexts.
	if !f.interruptiblePublished {
		var stop context.CancelFunc
		ctx, stop = core.DetachedNamespaceContext(ctx)
		defer stop()
	}
	cache := f.publishedOpens
	var key publishedOpenKey
	var canSeed bool
	if cache != nil {
		f.viewMu.Lock()
		if mapped, ok := f.inodes.GetInode(path); !ok || mapped != entry.Ino {
			f.viewMu.Unlock()
			return fs.Result{}, syscall.ESTALE
		}
		key = f.publishedKey(path, entry.ResourceID)
		if h := f.openPublishedSmallLocked(path, entry, key.generation); h != nil {
			f.viewMu.Unlock()
			return fs.Result{Handle: h}, nil
		}
		if cached, ok := cache.entries[key]; ok && cached.ino == entry.Ino && cached.read != nil {
			f.viewMu.Unlock()
			h := f.pinnedPublishedHandle(path, entry, cached.read, reader, key.generation)
			if h.fs != nil {
				h.retryBatch = func(ctx context.Context) {
					if current, _, _ := f.bindingScope(path); current.client == reader {
						f.fetchPublishedSmallOpen(ctx, path, entry, caller, key.generation)
					}
				}
			}
			return fs.Result{Handle: h}, nil
		}
		f.viewMu.Unlock()
		f.fetchPublishedSmallOpen(ctx, path, entry, caller, key.generation)
		f.viewMu.Lock()
		if mapped, ok := f.inodes.GetInode(path); !ok || mapped != entry.Ino || f.publishedGen.Load() != key.generation {
			f.viewMu.Unlock()
			return fs.Result{}, syscall.ESTALE
		}
		h := f.openPublishedSmallLocked(path, entry, key.generation)
		canSeed = f.publishedBatchPath(path)
		f.viewMu.Unlock()
		if h != nil {
			return fs.Result{Handle: h}, nil
		}
	}
	var read *client.PublishedRead
	var seed client.PublishedReadSeed
	var err error
	var first int64
	if canSeed {
		first = min(entry.Size, f.publishedBatch.cache.PublishedBlockSize())
	}
	if canSeed && (first > 0 || entry.Size == 0) &&
		f.budget.Charge(membudget.ClassReadCache, first) == nil {
		read, seed, err = reader.OpenPublishedReadRange(ctx, remote, entry.ResourceID, entry.Size, first)
		f.budget.Release(membudget.ClassReadCache, first)
	} else {
		read, err = reader.OpenPublishedRead(ctx, remote, entry.ResourceID)
	}
	switch {
	case errors.Is(err, client.ErrReadContext), client.IsNotFound(err):
		return fs.Result{}, syscall.ESTALE
	case client.IsForbidden(err), client.IsUnauthorized(err):
		return fs.Result{}, syscall.EACCES
	case err != nil:
		return fs.Result{}, err
	}
	h := f.pinnedPublishedHandle(path, entry, read, reader, key.generation)
	if cache != nil {
		f.viewMu.Lock()
		live, ok := f.inodes.GetInode(path)
		if current, _, _ := f.bindingScope(path); key.generation != f.publishedGen.Load() || !ok || live != entry.Ino || current.client != reader {
			f.viewMu.Unlock()
			return fs.Result{}, syscall.ESTALE
		}
		if cached, ok := cache.entries[key]; ok && cached.ino == live {
			cached.read = read
			cache.entries[key] = cached
		}
		if first > 0 && int64(len(seed.Inline)) == first {
			f.publishedBatch.cache.StorePublishedOwned(h.blockKey(0, first), seed.Inline, h.revision)
		}
		f.viewMu.Unlock()
	}
	if seed.Plan != nil {
		_, _ = h.cacheExtentPage(seed.Plan, 0)
	}
	h.redirect = seed.Redirect
	return fs.Result{Handle: h}, nil
}

func (f *FS) pinnedPublishedHandle(path string, entry *InodeEntry, read *client.PublishedRead, reader *client.Client, gen uint64) *publishedFileHandle {
	h := &publishedFileHandle{read: read, objectClient: reader, path: path, size: entry.Size}
	if f.publishedBatchPath(path) {
		h.fs = f
		h.gen, h.revision = gen, entry.Revision
		h.cacheKey = f.publishedSmallCacheKey(path, entry.ResourceID, gen)
	}
	return h
}

type publishedFileHandle struct {
	read         *client.PublishedRead
	objectClient *client.Client
	path         string
	data         []byte
	size         int64
	budget       *membudget.Budget
	fs           *FS
	gen          uint64
	revision     int64
	cacheKey     string
	retryOnce    sync.Once
	retryBatch   func(context.Context)

	// viewMu protects the handle's optional plan and redirect, independent of cache generations.

	page       *publishedExtentPage
	redirect   *client.PublishedReadRedirect
	pageSerial uint64
	released   bool
}

func (h *publishedFileHandle) Read(ctx context.Context, off int64, dst []byte) (int, error) {
	if off < 0 {
		return 0, syscall.EINVAL
	}
	if off >= h.size {
		return 0, io.EOF
	}
	if h.read == nil {
		return copy(dst, h.data[off:]), nil
	}
	dst = dst[:min(int64(len(dst)), h.size-off)]
	if h.retryBatch != nil && len(dst) != 0 {
		// A hot OPEN can reuse the pin without implying that bytes exist.
		h.retryOnce.Do(func() { h.retryBatch(ctx) })
	}
	if h.fs != nil && h.revision > 0 {
		if block := h.fs.publishedBatch.cache.PublishedBlockSize(); block > 0 {
			return h.readCached(ctx, off, dst, block)
		}
	}
	return h.readPinned(ctx, off, dst)
}

func (h *publishedFileHandle) readCached(ctx context.Context, off int64, dst []byte, block int64) (int, error) {
	cache := h.fs.publishedBatch.cache
	n := 0
	for len(dst) > 0 {
		start := off / block * block
		size := min(block, h.size-start)
		key := h.blockKey(start, size)
		data, hit := cache.ReadPublishedCached(key, h.revision)
		if !hit || int64(len(data)) != size {
			if h.fs.budget.Charge(membudget.ClassReadCache, size) != nil {
				read, err := h.readPinned(ctx, off, dst)
				return n + read, err
			}
			data = make([]byte, size)
			read, err := h.readPinned(ctx, start, data)
			h.fs.budget.Release(membudget.ClassReadCache, size)
			if err != nil {
				return n, err
			}
			if int64(read) != size {
				return n, io.ErrUnexpectedEOF
			}
			h.fs.viewMu.RLock()
			if current, _, _ := h.fs.bindingScope(h.path); current.client == h.objectClient && h.fs.publishedGen.Load() == h.gen {
				cache.StorePublishedOwned(key, data, h.revision)
			}
			h.fs.viewMu.RUnlock()
		}
		copied := copy(dst, data[off-start:])
		dst, off, n = dst[copied:], off+int64(copied), n+copied
	}
	return n, nil
}

func (h *publishedFileHandle) blockKey(start, size int64) string {
	if size == h.size {
		return h.cacheKey
	}
	return h.cacheKey + "\x00range:" + strconv.FormatInt(start, 10)
}

func (h *publishedFileHandle) readPinned(ctx context.Context, off int64, dst []byte) (int, error) {
	n, err := h.readWithPlan(ctx, off, dst)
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
func (h *publishedFileHandle) Release(context.Context) error {
	if h.read == nil {
		h.budget.Release(membudget.ClassReadCache, h.size)
	} else if h.fs != nil {
		h.fs.viewMu.Lock()
		h.released = true
		h.discardExtentPageLocked()
		h.redirect = nil
		h.fs.viewMu.Unlock()
	}
	return nil
}
