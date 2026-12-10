package fuse

import (
	"context"
	"errors"
	"net/http"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/extensions/core"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/mountpath"
	"github.com/mem9-ai/drive9/pkg/pathutil"
	"github.com/mem9-ai/drive9/pkg/viewprotocol"
)

type lookupIdentity struct {
	ino        uint64
	resourceID string
}

func (f *FS) lookupIdentity(path string) lookupIdentity {
	m := f.inodes
	m.mu.RLock()
	defer m.mu.RUnlock()
	ino := m.byPath[path]
	if entry := m.byInode[ino]; entry != nil {
		return lookupIdentity{ino: ino, resourceID: entry.ResourceID}
	}
	return lookupIdentity{}
}

func (f *FS) preparePublishedLookup(ctx context.Context, op *fs.Op, captured *pathAttrEvidence, checked *bool) {
	if op.Kind != fs.OpLookup || f.publishedReadClient == nil {
		return
	}
	path := op.Path
	if canon, err := pathutil.Canonicalize(path); err != nil || canon != path || !f.publishedBatchPath(path) {
		return
	}
	b := f.publishedBatch
	f.viewMu.Lock()
	enabled := b.coldLookup && f.viewGen.Load() == captured.gen && f.publishedOpens.available()
	f.viewMu.Unlock()
	if !enabled {
		return
	}
	remote := mountpath.ToRemote(f.rootTag, path)
	captured.original = f.lookupIdentity(path)
	op.LookupSnapshot = &fs.LookupSnapshot{Path: path, RemotePath: remote,
		Load: func(wireCtx context.Context) (fs.Result, bool, error) {
			page, err := f.publishedReadClient.LookupPublished(wireCtx, b.root, remote)
			if errors.Is(err, client.ErrPublishedLookupUnsupported) {
				f.viewMu.Lock()
				if f.viewGen.Load() == captured.gen && ctx.Err() == nil {
					b.coldLookup = false
				}
				f.viewMu.Unlock()
			}
			if page.Binding.Path == "" {
				var status *client.StatusError
				if !*checked && errors.As(err, &status) && status.StatusCode == http.StatusConflict &&
					status.Code == viewprotocol.CodeLayerViewChanged && f.knownLookupBinding(captured.gen).Path != "" {
					_, _ = f.bindingForHeadMiss(ctx, captured.gen, &fs.PublishedPathMiss{}, checked)
					captured.stale = true
					return fs.Result{}, true, err
				}
				return fs.Result{}, false, nil
			}
			captured.lookup = &page
			if client.IsNotFound(err) {
				return fs.Result{PublishedPathMiss: &fs.PublishedPathMiss{
					Path: remote, LayerID: page.Binding.LayerID, BindingETag: page.Binding.ETag,
				}}, true, fs.ErrNotFound
			}
			entry := page.Entry
			entry.Name = pathutil.BaseName(path)
			attr, ok := core.AttrFromFileInfo(entry)
			if !ok {
				captured.lookup = nil
				return fs.Result{}, false, nil
			}
			return fs.Result{Attr: &attr}, true, nil
		},
	}
}

func (f *FS) knownLookupBinding(gen uint64) client.LayerBinding {
	f.viewMu.RLock()
	defer f.viewMu.RUnlock()
	return f.publishedBatch.headMisses.bindingAt(gen)
}

func (f *FS) finishPublishedLookup(ctx context.Context, op *fs.Op, res fs.Result, err error, e *pathAttrEvidence, checked *bool) (fs.Result, error) {
	path := op.Path
	if !e.headPathCurrent(f, path) || f.lookupIdentity(path) != e.original {
		e.stale = true
		return res, err
	}
	binding := e.lookup.Binding
	if known := f.knownLookupBinding(e.gen); known.Path != "" && known != binding {
		proof := fs.PublishedPathMiss{LayerID: binding.LayerID, BindingETag: binding.ETag}
		verified, stale := f.bindingForHeadMiss(ctx, e.gen, &proof, checked)
		if stale || verified != binding {
			e.stale = true
			return res, err
		}
	}
	if ctx.Err() != nil {
		e.lookup = nil
		return fs.Result{}, ctx.Err()
	}
	hint := &fs.PathAttr{Path: path, Missing: fs.IsNotFound(err)}
	if !hint.Missing {
		if res.OverlayClaimed || err != nil || res.Attr == nil || res.Attr.ResourceID != e.lookup.Entry.ResourceID {
			e.lookup = nil
			return res, err
		}
		hint.Attr = *res.Attr
	}
	// Overlay ownership may change while either network request is in flight.
	op.LookupSnapshot, op.PublishedAttr, op.WantPublishedPathMiss = nil, hint, false
	e.hintEpoch = e.parentEpoch
	res, err = f.dispatchErr(ctx, op)
	if ctx.Err() != nil {
		e.lookup = nil
		return fs.Result{}, ctx.Err()
	}
	switch {
	case hint.Missing && res.UsedPublishedMiss && fs.IsNotFound(err) && !res.OverlayClaimed:
		if _, relative, ok := f.publishedHeadPath(path); ok {
			e.key = publishedHeadMissKey{layer: binding.LayerID, relative: relative}
			e.storeHead = true
		}
	case !hint.Missing && err == nil && !res.OverlayClaimed && res.Attr != nil && *res.Attr == hint.Attr:
	default:
		e.lookup = nil
	}
	return res, err
}

func (f *FS) rememberLookupPageLocked(path string, ino uint64, page *client.PublishedLookupPage, e pathAttrEvidence) {
	if page == nil || !page.Entry.IsDir || f.lookupIdentity(path) != (lookupIdentity{ino, page.Entry.ResourceID}) {
		return
	}
	b := f.publishedBatch
	if d := b.dirs[path]; d != nil && d.gen == e.gen && d.epoch == e.epoch && d.complete {
		return
	}
	cost := 512 + len(path) + len(page.Next)
	for _, entry := range page.Entries {
		cost += 512 + 2*(len(entry.Name)+len(entry.ResourceID))
	}
	b.memoDirectoryLocked(path, &publishedDir{
		gen: e.gen, epoch: e.epoch, binding: page.Binding, cost: cost,
		first: page, identity: lookupIdentity{ino, page.Entry.ResourceID},
	})
}
