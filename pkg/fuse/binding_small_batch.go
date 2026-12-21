package fuse

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strconv"
	"syscall"
	"time"

	"golang.org/x/sync/singleflight"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/extensions/cache"
	"github.com/mem9-ai/drive9/pkg/extensions/core"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/dircache"
	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
	"github.com/mem9-ai/drive9/pkg/mountpath"
	"github.com/mem9-ai/drive9/pkg/pathutil"
)

const publishedDirectoryMemoBudget = 8 << 20

type publishedSmallBatch struct {
	cache   *cache.Cache
	overlay bool
	slots   chan struct{}
	flight  singleflight.Group
	dirs    map[string]*publishedDir

	headMisses publishedHeadMisses
	planBytes  int64 // bounded handle-local plan storage, protected by FS.viewMu
}

type publishedDir struct {
	gen      uint64
	epoch    uint64
	cost     int
	fsID     string
	complete bool
	entries  []fs.Entry
	regular  map[string]bool
	files    map[string]*publishedChunk
	attrs    map[string]fs.Attr
	first    *client.PublishedLookupPage // installed by LOOKUP before directory routing
	identity lookupIdentity
}

type publishedChunk struct {
	rows []client.FileInfo
}

type publishedDirRequest struct {
	reader         *client.Client
	remote         string
	fs             *FS
	path           string
	ino            uint64
	gen            uint64
	cacheGen       uint64
	epoch          uint64
	caller         fs.Caller
	observation    fs.Observation
	raw            *publishedDir
	acceptedPrefix bool
}

func (f *FS) publishedBatchPath(path string) bool {
	boundFS, _, _ := f.bindingScope(path)
	return f.publishedBatch != nil && boundFS.client != nil
}

func (f *FS) publishedDirectory(path string, ino, gen uint64, caller fs.Caller) *publishedDirRequest {
	if _, ok := f.Ctx.DirCache.(*dircache.DirCache); !ok || !f.publishedBatchPath(path) {
		return nil
	}
	boundFS, remote, _ := f.bindingScope(path)
	return &publishedDirRequest{fs: f, path: path, reader: boundFS.client, remote: remote, ino: ino, gen: gen, cacheGen: f.publishedGen.Load(), epoch: f.epoch.Epoch(path), caller: caller}
}

func (r *publishedDirRequest) load(ctx context.Context) []fs.Entry {
	f, path, gen := r.fs, r.path, r.gen
	b := f.publishedBatch
	f.viewMu.Lock()
	if gen != f.viewGen.Load() {
		f.viewMu.Unlock()
		return nil
	}
	if b.slots == nil {
		b.slots = make(chan struct{}, 4)
	}
	dc := f.Ctx.DirCache.(*dircache.DirCache)
	r.observation = dc.BeginObservation(path)
	r.raw = b.dirs[path]
	var first *client.PublishedLookupPage
	var identity lookupIdentity
	if raw := r.raw; raw != nil {
		if raw.gen != r.cacheGen || raw.epoch != r.epoch ||
			(raw.identity.ino != 0 && raw.identity != f.lookupIdentity(path)) {
			r.raw = nil
		} else if !raw.complete {
			if raw.first != nil && raw.identity.ino == r.ino {
				first, identity = raw.first, raw.identity
			}
			r.raw = nil
		}
	}
	f.viewMu.Unlock()

	if r.raw == nil {
		value := b.fetch(ctx, 25*time.Second, fmt.Sprintf("dir:%p:%d:%d:%s", r.reader, gen, r.epoch, path), func(ctx context.Context) (any, error) {
			var checkpoint *publishedDir
			var snapshot client.PublishedSmallDir
			var err error
			reader, remote := r.reader, r.remote
			onPrefix := func(prefix client.PublishedSmallDir) {
				if d := r.directory(prefix); d != nil {
					d.identity = identity
					checkpoint, _ = r.publish(ctx, d, d.entries, nil)
				}
			}
			if first != nil {
				snapshot, err = reader.CompletePublishedLookup(ctx, remote, *first, onPrefix)
			} else {
				snapshot, err = reader.ListPublishedSmallDir(ctx, remote, onPrefix)
			}
			if err != nil {
				changed := errors.Is(err, client.ErrPublishedViewChanged)
				if checkpoint != nil || changed {
					f.viewMu.Lock()
					if current, _, _ := f.bindingScope(path); current.client == r.reader && f.viewGen.Load() == gen && f.epoch.Epoch(path) == r.epoch &&
						(changed || b.dirs[path] == checkpoint) {
						f.invalidatePublishedBatchLocked(path)
					}
					f.viewMu.Unlock()
				}
				return nil, err
			}
			d := r.directory(snapshot)
			if d != nil {
				d.identity = identity
			}
			return d, nil
		})
		r.raw, _ = value.(*publishedDir)
	}
	f.viewMu.RLock()
	current := r.raw != nil && r.raw.gen == r.cacheGen && r.raw.epoch == r.epoch &&
		f.viewGen.Load() == gen && f.epoch.Epoch(path) == r.epoch &&
		(r.raw.identity.ino == 0 || f.lookupIdentity(path) == r.raw.identity)
	f.viewMu.RUnlock()
	if !current {
		return nil
	}
	if !r.raw.complete {
		_, r.acceptedPrefix = r.publish(ctx, r.raw, r.raw.entries, nil)
		return nil
	}
	return append(make([]fs.Entry, 0, len(r.raw.entries)), r.raw.entries...)
}

func (r *publishedDirRequest) directory(snapshot client.PublishedSmallDir) *publishedDir {
	d := &publishedDir{
		gen: r.cacheGen, epoch: r.epoch, fsID: snapshot.FSID, complete: snapshot.Complete,
		cost:    512 + len(r.path), // Directory bookkeeping also costs memory for an empty listing.
		entries: make([]fs.Entry, 0, len(snapshot.Entries)),
		regular: make(map[string]bool, len(snapshot.Entries)),
	}
	for _, row := range snapshot.Entries {
		attr, ok := core.AttrFromFileInfo(row)
		if !ok || !fs.HasPublishedFSIdentity(attr.ResourceID, attr.PublishedFSID) || !attr.HasMode {
			return nil
		}
		d.cost += 512 + 2*(len(row.Name)+len(attr.ResourceID))
		mode := row.Mode & syscall.S_IFMT
		d.regular[row.Name] = !row.IsDir && (mode == 0 || mode == syscall.S_IFREG)
		d.entries = append(d.entries, fs.Entry{Name: row.Name, Attr: attr})
	}
	return d
}

func (b *publishedSmallBatch) fetch(ctx context.Context, timeout time.Duration, key string, fn func(context.Context) (any, error)) any {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	select {
	case result := <-b.flight.DoChan(key, func() (any, error) {
		select {
		case b.slots <- struct{}{}:
			defer func() { <-b.slots }()
			// Each waiter may leave independently. Bound the shared fetch
			// by the same budget even if the first waiter cancels.
			shared, stop := context.WithTimeout(context.WithoutCancel(ctx), timeout)
			defer stop()
			return fn(shared)
		default:
			return nil, nil
		}
	}):
		if result.Err != nil {
			return result.Err
		}
		return result.Val
	case <-ctx.Done():
		return nil
	}
}

func (r *publishedDirRequest) finish(ctx context.Context, used, ok bool, visible []fs.Entry) bool {
	observation := r.observation
	r.observation = nil
	if observation == nil {
		return false
	}
	if !used && (!ok || !r.acceptedPrefix) {
		r.fs.Ctx.DirCache.(*dircache.DirCache).EndObservation(observation)
		return false
	}
	_, accepted := r.publish(ctx, r.raw, visible, observation)
	return accepted
}

func (r *publishedDirRequest) publish(ctx context.Context, raw *publishedDir, visible []fs.Entry, observation fs.Observation) (*publishedDir, bool) {
	f, b, path := r.fs, r.fs.publishedBatch, r.path
	dc := f.Ctx.DirCache.(*dircache.DirCache)
	defer func() {
		if observation != nil {
			dc.EndObservation(observation)
		}
	}()
	// The merged listing may still show a remote name owned by an empty
	// local route. Resolve the candidate without modifying the directory view.
	remote := make(map[string]fs.Attr, len(raw.entries))
	for _, e := range raw.entries {
		remote[e.Name] = e.Attr
	}
	var agreed []fs.Entry
	attrs := make(map[string]fs.Attr, min(len(visible), len(remote)))
	for _, e := range visible {
		if a, ok := remote[e.Name]; ok && e.Attr == a &&
			f.publishedRemoteCandidate(ctx, childPathOf(path, e.Name), a, r.caller) {
			agreed = append(agreed, e)
			attrs[e.Name] = e.Attr
		}
	}
	f.viewMu.Lock()
	defer f.viewMu.Unlock()
	live, ok := f.inodes.GetInode(path)
	boundFS, _, _ := f.bindingScope(path)
	if boundFS.client != r.reader || ctx.Err() != nil || raw.gen != r.cacheGen || raw.epoch != r.epoch || r.gen != f.viewGen.Load() ||
		r.epoch != f.epoch.Epoch(path) || !ok || live != r.ino ||
		(raw.identity.ino != 0 && f.lookupIdentity(path) != raw.identity) {
		return nil, false
	}
	d := b.dirs[path]
	current := d != nil && d.gen == r.cacheGen && d.epoch == r.epoch
	if current && d.fsID != raw.fsID {
		f.invalidatePublishedBatchLocked(path)
		return nil, false
	}
	if current && d.complete && !raw.complete {
		return nil, true
	}
	// A prefix or mixed overlay never establishes directory completeness.
	if raw.complete && observation != nil && len(agreed) == len(visible) && len(agreed) == len(raw.entries) {
		dc.InstallListing(path, dirEntriesFrom(agreed), observation)
		observation = nil
	}
	if !current || d.complete != raw.complete || !maps.Equal(d.attrs, attrs) {
		filtered := *raw
		filtered.files = b.chunks(agreed, raw.regular)
		filtered.attrs = attrs
		if b.memoDirectoryLocked(path, &filtered) {
			return &filtered, true
		}
	}
	return nil, true
}

// memoDirectoryLocked shares the namespace budget with verified misses.
func (b *publishedSmallBatch) memoDirectoryLocked(path string, directory *publishedDir) bool {
	if directory.cost > publishedDirectoryMemoBudget {
		return false
	}
	if b.dirs == nil {
		b.dirs = make(map[string]*publishedDir)
	}
	delete(b.dirs, path)
	total := directory.cost
	for _, dir := range b.dirs {
		total += dir.cost
	}
	b.headMisses.trim(publishedDirectoryMemoBudget - total)
	for name, dir := range b.dirs {
		if total <= publishedDirectoryMemoBudget {
			break
		}
		total -= dir.cost
		delete(b.dirs, name)
	}
	b.dirs[path] = directory
	return true
}

func (b *publishedSmallBatch) chunks(entries []fs.Entry, regular map[string]bool) map[string]*publishedChunk {
	maxFiles, maxFile, maxBytes := b.cache.PublishedSmallLimits()
	files := make(map[string]*publishedChunk)
	chunk := &publishedChunk{}
	var largest int64
	for _, e := range entries {
		a := e.Attr
		if !regular[e.Name] || a.Kind != fs.KindFile || a.Rev <= 0 || a.Size < 0 || a.Size > min(maxFile, maxBytes) {
			continue
		}
		next := max(1, largest, a.Size)
		if len(chunk.rows) >= maxFiles || next*int64(len(chunk.rows)+1) > maxBytes {
			chunk = &publishedChunk{}
			next = max(1, a.Size)
		}
		largest = next
		chunk.rows = append(chunk.rows, client.FileInfo{Name: e.Name, Size: a.Size, Revision: a.Rev, ResourceID: a.ResourceID, PublishedFSID: a.PublishedFSID, Mode: a.Mode, HasMode: a.HasMode})
		files[e.Name] = chunk
	}
	return files
}

func (f *FS) publishedRemoteCandidate(ctx context.Context, path string, attr fs.Attr, caller fs.Caller) bool {
	if !f.overlayPublishedPath(path) {
		return true
	}
	res, err := f.dispatchErr(ctx, &fs.Op{
		Kind: fs.OpLookup, Path: path, Caller: caller,
		PublishedAttr: &fs.PathAttr{Path: path, Attr: attr},
	})
	return err == nil && !res.OverlayClaimed && res.Attr != nil && *res.Attr == attr
}

func (f *FS) fetchPublishedSmallOpen(ctx context.Context, path string, entry *InodeEntry, caller fs.Caller, gen uint64) {
	if !f.publishedBatchPath(path) {
		return
	}
	b := f.publishedBatch
	f.viewMu.Lock()
	dir, name := parentDir(path), pathutil.BaseName(path)
	boundFS, relative, _ := f.bindingScope(dir)
	d := b.dirs[dir]
	if boundFS.client == nil || f.publishedGen.Load() != gen || d == nil || d.fsID != boundFS.fsID || d.gen != gen || d.epoch != f.epoch.Epoch(dir) {
		f.viewMu.Unlock()
		return
	}
	chunk := d.files[name]
	key := f.publishedSmallCacheKey(path, entry.ResourceID, gen)
	_, cached := b.cache.ReadPublishedCached(key, entry.Revision)
	if cached || chunk == nil {
		f.viewMu.Unlock()
		return
	}
	f.viewMu.Unlock()

	b.fetch(ctx, 5*time.Second, fmt.Sprintf("chunk:%p", chunk), func(ctx context.Context) (any, error) {
		f.viewMu.Lock()
		if f.publishedGen.Load() != gen || d.epoch != f.epoch.Epoch(dir) || b.dirs[dir] != d {
			f.viewMu.Unlock()
			return nil, nil
		}
		f.viewMu.Unlock()
		candidates := make([]client.FileInfo, 0, len(chunk.rows))
		for _, row := range chunk.rows {
			candidate := childPathOf(dir, row.Name)
			if _, hit := b.cache.ReadPublishedCached(f.publishedSmallCacheKey(candidate, row.ResourceID, gen), row.Revision); hit {
				continue
			}
			if f.publishedRemoteCandidate(ctx, candidate, d.attrs[row.Name], caller) {
				candidates = append(candidates, row)
			}
		}
		f.viewMu.RLock()
		current := f.publishedGen.Load() == gen && d.epoch == f.epoch.Epoch(dir) && b.dirs[dir] == d
		f.viewMu.RUnlock()
		if !current || len(candidates) == 0 {
			return nil, nil
		}
		_, maxFile, maxBytes := b.cache.PublishedSmallLimits()
		rows, err := boundFS.client.ReadPublishedSmallBatch(ctx, d.fsID, relative, candidates, maxFile, maxBytes)
		f.viewMu.Lock()
		defer f.viewMu.Unlock()
		live := b.dirs[dir]
		if current, _, _ := f.bindingScope(dir); current.client != boundFS.client || f.publishedGen.Load() != gen || d.epoch != f.epoch.Epoch(dir) || live != d ||
			live.fsID != d.fsID {
			return nil, nil
		}
		if errors.Is(err, client.ErrPublishedViewChanged) {
			f.invalidatePublishedBatchLocked(dir)
		}
		if err != nil {
			return nil, err
		}
		for _, row := range rows {
			if a, ok := live.attrs[row.Name]; row.Complete && ok && a == d.attrs[row.Name] {
				b.cache.StorePublishedOwned(f.publishedSmallCacheKey(childPathOf(dir, row.Name), row.ResourceID, gen), row.Data, row.Revision)
			}
		}
		return nil, nil
	})
}

// A failed continuation must not leave its checkpoint authoritative.
func (f *FS) invalidatePublishedBatchLocked(path string) {
	delete(f.publishedBatch.dirs, path)
	f.epoch.NextEpoch(path)
	f.Ctx.DirCache.Invalidate(path)
}

// The leading local path lets the existing cache prefix invalidation evict
// these entries. NUL separates this namespace from all ordinary cache keys.
func (f *FS) publishedSmallCacheKey(path, identity string, gen uint64) string {
	bound, _, _ := f.bindingScope(path)
	return path + "\x00" + bound.fsID + "\x00" + mountpath.ToRemote(f.rootTag, path) + "\x00" + identity + "\x00" + strconv.FormatUint(gen, 10)
}

func (f *FS) openPublishedSmallLocked(path string, inode *InodeEntry, gen uint64) *publishedFileHandle {
	if !f.publishedBatchPath(path) || inode.Revision <= 0 || !inode.HasMode ||
		inode.Mode&syscall.S_IFMT != syscall.S_IFREG {
		return nil
	}
	key := f.publishedSmallCacheKey(path, inode.ResourceID, gen)
	data, ok := f.publishedBatch.cache.ReadPublishedCached(key, inode.Revision)
	if !ok || int64(len(data)) != inode.Size ||
		f.budget.Charge(membudget.ClassReadCache, inode.Size) != nil {
		return nil
	}
	// The owned backing array stays immutable and reachable past an LRU eviction.
	return &publishedFileHandle{data: data, size: inode.Size, budget: f.budget}
}
