package fuse

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/httperr"
	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
	"github.com/mem9-ai/drive9/pkg/mountpath"
	"github.com/mem9-ai/drive9/pkg/pathutil"
)

func publishedIdentityChanged(old, current string) bool {
	return old != "" && current != "" && old != current &&
		(client.IsPublishedResourceID(old) || client.IsPublishedResourceID(current))
}

type submountBindingMemo struct {
	generation uint64
	expires    time.Time
}

func (f *FS) submountRoot(path string) bool {
	return path == "/" && f.rootTag != "" && f.rootTag != "/"
}

func (f *FS) publishedDirectoryCandidate(path string, entry *InodeEntry) bool {
	return f.publishedReadClient != nil && entry != nil &&
		(client.IsPublishedResourceID(entry.ResourceID) ||
			(!f.scopedToken && (entry.ProjectedDir || f.submountRoot(path))))
}

func (f *FS) publishedCreateGuard(parentIno uint64, path string) func(context.Context) error {
	parent, _ := f.inodes.GetEntry(parentIno)
	if !f.publishedDirectoryCandidate(path, parent) {
		return nil
	}
	return func(ctx context.Context) error {
		bound, err := f.publishedDirectoryBinding(ctx, path, parent)
		if bound {
			return syscall.EROFS
		}
		return err
	}
}

// publishedDirectoryBinding treats a projection as a candidate. For a direct
// submount, the synthetic kernel root inode has no server metadata at all.
func (f *FS) publishedDirectoryBinding(ctx context.Context, path string, entry *InodeEntry) (bool, error) {
	remote := mountpath.ToRemote(f.rootTag, path)
	if f.submountRoot(path) && !f.scopedToken {
		return f.probeSubmountBinding(ctx, remote)
	}
	if client.IsPublishedResourceID(entry.ResourceID) {
		return true, nil
	}
	if remote == "/" {
		return false, nil
	}
	return f.lookupDirectoryBinding(ctx, remote, false)
}

func (f *FS) probeSubmountBinding(ctx context.Context, remote string) (bool, error) {
	f.viewMu.RLock()
	gen, memo := f.viewGen.Load(), f.submountBinding
	f.viewMu.RUnlock()
	if memo.generation == gen && time.Now().Before(memo.expires) {
		return true, nil
	}
	// A server can serve LIST while rejecting HEAD on a mount root. If HEAD
	// supplies no identity, ask for binding authority instead of guessing.
	resourceID, _ := f.publishedReadClient.StatResourceID(ctx, remote)
	bound := client.IsPublishedResourceID(resourceID)
	if resourceID == "" {
		// A source can disappear while its binding (possibly an ancestor of
		// this mount root) still protects the consumer path.
		var err error
		if bound, err = f.lookupDirectoryBinding(ctx, remote, true); err != nil {
			return false, err
		}
	}
	f.viewMu.Lock()
	defer f.viewMu.Unlock()
	if f.viewGen.Load() != gen {
		return false, syscall.EAGAIN
	}
	// An unbound observation cannot authorize a later mutation. The server
	// can commit a bind even when its local refresh never reaches this mount.
	if bound {
		f.submountBinding = submountBindingMemo{gen, time.Now().Add(defaultDirTTL)}
	}
	return bound, nil
}

func (f *FS) lookupDirectoryBinding(ctx context.Context, remote string, ancestors bool) (bool, error) {
	for candidate := remote; candidate != "/"; candidate = pathutil.DirOf(candidate) {
		_, err := f.publishedReadClient.GetLayerBinding(ctx, candidate)
		if err == nil {
			return true, nil
		}
		var status *client.StatusError
		if errors.As(err, &status) {
			switch status.StatusCode {
			case http.StatusNotFound:
				if ancestors {
					continue
				}
				return false, nil
			case http.StatusForbidden, http.StatusMethodNotAllowed, http.StatusNotImplemented:
				return false, nil
			}
		}
		return false, fs.StatusErrorOf(httperr.HTTPStatusOf(err))
	}
	return false, nil
}

// Published files use a version-bound reader instead of the mutable path and
// cache state used by the writeback and Extent engines.
func (f *FS) openPublishedFile(ctx context.Context, path string, entry *InodeEntry, flags uint32, caller fs.Caller) (fs.Result, error) {
	if flags&uint32(syscall.O_ACCMODE|syscall.O_TRUNC) != uint32(syscall.O_RDONLY) {
		return fs.Result{}, syscall.EROFS
	}
	remote := mountpath.ToRemote(f.rootTag, path)
	cache := f.publishedOpens
	var key publishedOpenKey
	var started time.Time
	var readDeadline time.Time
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
		started = cache.now()
		if cached, ok := cache.entries[key]; ok && cached.ino == entry.Ino && cached.read != nil &&
			cached.deadline.Sub(started) >= minPublishedOpenRemaining &&
			cached.deadline.Round(0).Sub(started.Round(0)) >= minPublishedOpenRemaining && cache.available() {
			f.viewMu.Unlock()
			h := f.pinnedPublishedHandle(path, entry, cached.read, key.generation, cached.deadline)
			if h.fs != nil {
				h.retryBatch = func(ctx context.Context) {
					f.fetchPublishedSmallOpen(ctx, path, entry, caller, key.generation)
				}
			}
			return fs.Result{Handle: h}, nil
		}
		f.viewMu.Unlock()
		f.fetchPublishedSmallOpen(ctx, path, entry, caller, key.generation)
		f.viewMu.Lock()
		if mapped, ok := f.inodes.GetInode(path); !ok || mapped != entry.Ino || f.viewGen.Load() != key.generation {
			f.viewMu.Unlock()
			return fs.Result{}, syscall.ESTALE
		}
		h := f.openPublishedSmallLocked(path, entry, key.generation)
		if f.publishedBatchPath(path) && cache.available() {
			readDeadline = started.Add(stagingPublishedReadWindow)
		}
		f.viewMu.Unlock()
		if h != nil {
			return fs.Result{Handle: h}, nil
		}
	}
	var read *client.PublishedRead
	var seed client.PublishedReadSeed
	var err error
	var first int64
	if !readDeadline.IsZero() {
		first = min(entry.Size, f.publishedBatch.cache.PublishedBlockSize())
	}
	if !readDeadline.IsZero() && (first > 0 || entry.Size == 0) &&
		f.budget.Charge(membudget.ClassReadCache, first) == nil {
		read, seed, err = f.publishedReadClient.OpenPublishedReadRange(ctx, remote, entry.ResourceID, entry.Size, first)
		f.budget.Release(membudget.ClassReadCache, first)
	} else {
		read, err = f.publishedReadClient.OpenPublishedRead(ctx, remote, entry.ResourceID)
	}
	switch {
	case errors.Is(err, client.ErrReadContext), client.IsNotFound(err):
		return fs.Result{}, syscall.ESTALE
	case client.IsForbidden(err), client.IsUnauthorized(err):
		return fs.Result{}, syscall.EACCES
	case err != nil:
		return fs.Result{}, err
	}
	h := f.pinnedPublishedHandle(path, entry, read, key.generation, readDeadline)
	if cache != nil {
		f.viewMu.Lock()
		live, ok := f.inodes.GetInode(path)
		if key.generation != f.viewGen.Load() || !ok || live != entry.Ino {
			f.viewMu.Unlock()
			return fs.Result{}, syscall.ESTALE
		}
		if cache.available() {
			if cached, ok := cache.entries[key]; ok && cached.ino == live {
				cached.read = read
				cached.deadline = started.Add(stagingPublishedReadWindow)
				cache.entries[key] = cached
			}
			if first > 0 && int64(len(seed.Inline)) == first {
				f.publishedBatch.cache.StorePublishedOwned(h.blockKey(0, first), seed.Inline, h.revision)
			}
		}
		f.viewMu.Unlock()
	}
	if seed.Plan != nil {
		_, _ = h.cacheExtentPage(seed.Plan, 0)
	}
	h.redirect = seed.Redirect
	return fs.Result{Handle: h}, nil
}

func (f *FS) pinnedPublishedHandle(path string, entry *InodeEntry, read *client.PublishedRead, gen uint64, deadline time.Time) *publishedFileHandle {
	h := &publishedFileHandle{read: read, size: entry.Size}
	if f.publishedBatchPath(path) {
		h.fs = f
		h.readDeadline = deadline
		h.gen, h.revision = gen, entry.Revision
		h.cacheKey = f.publishedSmallCacheKey(path, entry.ResourceID, gen)
	}
	return h
}

type publishedFileHandle struct {
	read       *client.PublishedRead
	data       []byte
	size       int64
	budget     *membudget.Budget
	fs         *FS
	gen        uint64
	revision   int64
	cacheKey   string
	retryOnce  sync.Once
	retryBatch func(context.Context)

	// viewMu protects the handle's optional plan and redirect, independent of viewGen.
	readDeadline time.Time
	page         *publishedExtentPage
	redirect     *client.PublishedReadRedirect
	pageSerial   uint64
	released     bool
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
			if h.fs.viewGen.Load() == h.gen {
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
