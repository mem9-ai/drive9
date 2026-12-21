package fuse

import (
	"context"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/extensions/core"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/pathutil"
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

func (f *FS) preparePublishedLookup(op *fs.Op, captured *pathAttrEvidence, remote string) {
	if op.Kind != fs.OpLookup || captured.boundFS == nil {
		return
	}
	path := op.Path
	captured.original = f.lookupIdentity(path)
	op.LookupSnapshot = &fs.LookupSnapshot{Path: path, RemotePath: remote,
		Load: func(wireCtx context.Context) (fs.Result, bool, error) {
			page, err := captured.boundFS.LookupPublished(wireCtx, remote)
			if err != nil && page.FSID == "" {
				return fs.Result{}, true, bindingReadError(page.FSID, err)
			}
			captured.lookup = &page
			if client.IsNotFound(err) {
				return fs.Result{PublishedPathMiss: &fs.PublishedPathMiss{
					Path: remote, FSID: page.FSID,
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

func (f *FS) finishPublishedLookup(ctx context.Context, op *fs.Op, res fs.Result, err error, e *pathAttrEvidence) (fs.Result, error) {
	path := op.Path
	if !e.headPathCurrent(f, path) || f.lookupIdentity(path) != e.original {
		e.stale = true
		return res, err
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
	// Overlay ownership may change while the network request is in flight.
	cacheMiss := op.WantPublishedPathMiss
	op.LookupSnapshot, op.PublishedAttr, op.WantPublishedPathMiss = nil, hint, false
	e.hintEpoch = e.parentEpoch
	res, err = f.dispatchErr(ctx, op)
	if ctx.Err() != nil {
		e.lookup = nil
		return fs.Result{}, ctx.Err()
	}
	switch {
	case hint.Missing && res.UsedPublishedMiss && fs.IsNotFound(err) && !res.OverlayClaimed:
		if cacheMiss {
			e.key = publishedHeadMissKey{fsID: e.lookup.FSID, path: path}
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
	if d := b.dirs[path]; d != nil && d.gen == f.publishedGen.Load() && d.epoch == e.epoch && d.complete {
		return
	}
	cost := 512 + len(path) + len(page.Next)
	for _, entry := range page.Entries {
		cost += 512 + 2*(len(entry.Name)+len(entry.ResourceID))
	}
	b.memoDirectoryLocked(path, &publishedDir{
		gen: f.publishedGen.Load(), epoch: e.epoch, fsID: page.FSID, cost: cost,
		first: page, identity: lookupIdentity{ino, page.Entry.ResourceID},
	})
}
