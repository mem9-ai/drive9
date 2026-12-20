package fuse

import (
	"context"
	"strings"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/extensions/core"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/pathutil"
)

type publishedHeadMissKey struct {
	fsID, path string
}

func (k publishedHeadMissKey) cost() int { return 128 + len(k.fsID) + len(k.path) }

type publishedHeadMisses struct {
	entries map[publishedHeadMissKey][2]uint64
	bytes   int
}

func (m *publishedHeadMisses) trim(limit int) {
	for key := range m.entries {
		if m.bytes <= limit {
			break
		}
		delete(m.entries, key)
		m.bytes -= key.cost()
	}
}

type pathAttrEvidence struct {
	boundFS                            *client.Client
	gen, epoch, parentEpoch, hintEpoch uint64
	key                                publishedHeadMissKey
	stale, storeHead                   bool
	lookup                             *client.PublishedLookupPage
	original                           lookupIdentity
}

func (e pathAttrEvidence) currentLocked(f *FS, op *fs.Op, routed bool) bool {
	if boundFS, _, _ := f.bindingScope(op.Path); e.stale || f.viewGen.Load() != e.gen || boundFS.client != e.boundFS {
		return false
	}
	if e.lookup != nil && (!e.headPathCurrent(f, op.Path) || f.lookupIdentity(op.Path) != e.original) {
		return false
	}
	missing := op.PublishedAttr != nil && op.PublishedAttr.Missing
	if (routed || missing) && f.epoch.Epoch(op.Path) != e.epoch ||
		missing && !f.publishedMissCurrent(op.PublishedAttr, e.hintEpoch) {
		return false
	}
	return true
}

func (e pathAttrEvidence) rememberLocked(b *publishedSmallBatch) {
	if !e.storeHead {
		return
	}
	m := &b.headMisses
	if _, exists := m.entries[e.key]; !exists {
		limit := publishedDirectoryMemoBudget - e.key.cost()
		for _, dir := range b.dirs {
			limit -= dir.cost
		}
		if limit < 0 {
			return
		}
		m.trim(limit)
		if m.entries == nil {
			m.entries = make(map[publishedHeadMissKey][2]uint64)
		}
		e.key.path = strings.Clone(e.key.path)
		m.bytes += e.key.cost()
	}
	m.entries[e.key] = [2]uint64{e.epoch, e.parentEpoch}
}

func (f *FS) dispatchPathAttr(ctx context.Context, op *fs.Op, cacheAttrs bool) (fs.Result, pathAttrEvidence, error) {
	path := op.Path
	boundFS, remote, _ := f.bindingScope(path)
	if boundFS.client != nil && !f.interruptiblePublished {
		// Published LOOKUP and GETATTR bypass Core.Do, including the final proof check.
		var stop context.CancelFunc
		ctx, stop = core.DetachedNamespaceContext(ctx)
		defer stop()
	}
	e := pathAttrEvidence{
		boundFS: boundFS.client, gen: f.viewGen.Load(), epoch: f.epoch.Epoch(path), parentEpoch: f.epoch.Epoch(parentDir(path)),
	}
	if cacheAttrs && f.publishedBatch != nil && boundFS.client != nil {
		var ino uint64
		if op.Kind == fs.OpGetAttr {
			ino = op.Ino
		}
		op.PublishedAttr, e.hintEpoch = f.publishedPathAttr(path, ino)
		if op.PublishedAttr == nil && op.Fh == 0 {
			if canon, err := pathutil.Canonicalize(path); err == nil && canon == path {
				f.preparePublishedLookup(op, &e, remote)
				op.WantPublishedPathMiss = remote != "/"
			}
		}
	}
	res, err := f.dispatchErr(ctx, op)
	if e.lookup != nil {
		res, err = f.finishPublishedLookup(ctx, op, res, err, &e)
		return res, e, err
	}
	if f.bindings != nil && op.PublishedAttr == nil && f.needsPublishedOverlayCheck(path) &&
		err == nil && !res.OverlayClaimed && res.Attr != nil && fs.HasPublishedFSIdentity(res.Attr.ResourceID, res.Attr.PublishedFSID) {
		op.PublishedAttr = &fs.PathAttr{Path: path, Attr: *res.Attr}
		res, err = f.dispatchErr(ctx, op)
	}
	proof := res.PublishedPathMiss
	if !op.WantPublishedPathMiss || proof == nil || proof.Path != remote || res.OverlayClaimed || !fs.IsNotFound(err) {
		return res, e, err
	}
	if !e.headPathCurrent(f, path) {
		e.stale = true
		return res, e, err
	}
	if err := ctx.Err(); err != nil {
		return fs.Result{}, e, err
	}
	if boundFS.client == nil || boundFS.fsID != proof.FSID {
		return res, e, err
	}
	// A route can become local while the network request is held, even
	// without a path mutation event. Only the terminal may consume this hint.
	op.PublishedAttr = &fs.PathAttr{Path: path, Missing: true}
	op.WantPublishedPathMiss = false
	e.hintEpoch = e.parentEpoch
	e.key = publishedHeadMissKey{fsID: boundFS.fsID, path: path}
	res, err = f.dispatchErr(ctx, op)
	e.storeHead = ctx.Err() == nil && res.UsedPublishedMiss && !res.OverlayClaimed && fs.IsNotFound(err)
	if !res.UsedPublishedMiss && !res.OverlayClaimed {
		op.PublishedAttr = nil
		e.stale = !e.headPathCurrent(f, path)
	}
	return res, e, err
}

func (e pathAttrEvidence) headPathCurrent(f *FS, path string) bool {
	return f.viewGen.Load() == e.gen && f.epoch.Epoch(path) == e.epoch &&
		f.epoch.Epoch(parentDir(path)) == e.parentEpoch
}
