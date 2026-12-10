package fuse

import (
	"context"
	"fmt"
	"strings"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/mountpath"
	"github.com/mem9-ai/drive9/pkg/pathutil"
)

type publishedHeadMissKey struct {
	layer, relative string
}

func (k publishedHeadMissKey) cost() int { return 128 + len(k.layer) + len(k.relative) }

type publishedHeadMisses struct {
	binding client.LayerBinding
	gen     uint64
	entries map[publishedHeadMissKey][2]uint64
	bytes   int
}

func (m *publishedHeadMisses) bindingAt(gen uint64) client.LayerBinding {
	if m.gen != gen {
		return client.LayerBinding{}
	}
	return m.binding
}

func (m *publishedHeadMisses) confirm(binding client.LayerBinding, gen uint64) bool {
	if current := m.bindingAt(gen); current.Path != "" {
		return current == binding
	}
	*m = publishedHeadMisses{binding: binding, gen: gen}
	return true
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

// Only exact, canonical descendants are eligible. The binding root is not a file name.
func (f *FS) publishedHeadPath(path string) (remote, relative string, ok bool) {
	if !f.publishedBatchPath(path) || f.publishedReadClient == nil {
		return "", "", false
	}
	if canonical, err := pathutil.Canonicalize(path); err != nil || canonical != path {
		return "", "", false
	}
	remote = mountpath.ToRemote(f.rootTag, path)
	relative, ok = strings.CutPrefix(remote, f.publishedBatch.root+"/")
	return remote, relative, ok && relative != ""
}

type pathAttrEvidence struct {
	gen, epoch, parentEpoch, hintEpoch uint64
	head                               client.LayerBinding
	key                                publishedHeadMissKey
	stale, storeHead                   bool
	lookup                             *client.PublishedLookupPage
	original                           lookupIdentity
}

func (e pathAttrEvidence) currentLocked(f *FS, op *fs.Op, routed bool) bool {
	if e.stale || f.viewGen.Load() != e.gen {
		return false
	}
	if e.lookup != nil {
		known := f.publishedBatch.headMisses.bindingAt(e.gen)
		if (known.Path != "" && known != e.lookup.Binding) || !e.headPathCurrent(f, op.Path) ||
			f.lookupIdentity(op.Path) != e.original || !f.publishedOpens.available() {
			return false
		}
	}
	missing := op.PublishedAttr != nil && op.PublishedAttr.Missing
	if (routed || missing) && f.epoch.Epoch(op.Path) != e.epoch ||
		missing && !f.publishedMissCurrent(op.PublishedAttr, e.hintEpoch) {
		return false
	}
	return e.head.Path == "" ||
		(f.publishedBatch.headMisses.bindingAt(e.gen) == e.head && f.publishedOpens.available())
}

func (e pathAttrEvidence) rememberLocked(b *publishedSmallBatch) {
	if e.lookup != nil {
		b.headMisses.confirm(e.lookup.Binding, e.gen)
	}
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
		e.key.relative = strings.Clone(e.key.relative)
		m.bytes += e.key.cost()
	}
	m.entries[e.key] = [2]uint64{e.epoch, e.parentEpoch}
}

func (f *FS) dispatchPathAttr(ctx context.Context, op *fs.Op, cacheAttrs bool, checkedBinding *bool) (fs.Result, pathAttrEvidence, error) {
	path := op.Path
	e := pathAttrEvidence{
		gen: f.viewGen.Load(), epoch: f.epoch.Epoch(path), parentEpoch: f.epoch.Epoch(parentDir(path)),
	}
	var remote, relative string
	if cacheAttrs && f.publishedBatch != nil {
		var ino uint64
		if op.Kind == fs.OpGetAttr {
			ino = op.Ino
		}
		op.PublishedAttr, e.hintEpoch = f.publishedPathAttr(path, ino)
		if op.PublishedAttr == nil && op.Fh == 0 {
			f.preparePublishedLookup(ctx, op, &e, checkedBinding)
			var eligible bool
			remote, relative, eligible = f.publishedHeadPath(path)
			if eligible {
				f.viewMu.Lock()
				op.WantPublishedPathMiss = f.viewGen.Load() == e.gen && f.publishedOpens.available()
				f.viewMu.Unlock()
			}
		}
	}
	res, err := f.dispatchErr(ctx, op)
	if e.lookup != nil {
		res, err = f.finishPublishedLookup(ctx, op, res, err, &e, checkedBinding)
		return res, e, err
	}
	proof := res.PublishedPathMiss
	if !op.WantPublishedPathMiss || proof == nil || proof.Path != remote || res.OverlayClaimed || !fs.IsNotFound(err) {
		return res, e, err
	}
	if !e.headPathCurrent(f, path) {
		e.stale = true
		return res, e, err
	}
	binding, stale := f.bindingForHeadMiss(ctx, e.gen, proof, checkedBinding)
	if err := ctx.Err(); err != nil {
		return fs.Result{}, e, err
	}
	e.stale = stale || (binding.Path != "" && !matchesHeadProof(binding, proof))
	if e.stale || binding.Path == "" {
		return res, e, err
	}
	// A route can become local while either network request is held, even
	// without a path mutation event. Only the terminal may consume this hint.
	op.PublishedAttr = &fs.PathAttr{Path: path, Missing: true}
	op.WantPublishedPathMiss = false
	e.head, e.hintEpoch = binding, e.parentEpoch
	e.key = publishedHeadMissKey{layer: binding.LayerID, relative: relative}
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

func matchesHeadProof(binding client.LayerBinding, proof *fs.PublishedPathMiss) bool {
	return binding.Path != "" && binding.LayerID == proof.LayerID && binding.ETag == proof.BindingETag
}

func (f *FS) bindingForHeadMiss(ctx context.Context, gen uint64, proof *fs.PublishedPathMiss, checked *bool) (client.LayerBinding, bool) {
	b := f.publishedBatch
	f.viewMu.Lock()
	current := b.headMisses.bindingAt(gen)
	stale := f.viewGen.Load() != gen || !f.publishedOpens.available()
	f.viewMu.Unlock()
	if stale || matchesHeadProof(current, proof) {
		return current, stale
	}
	if *checked {
		return client.LayerBinding{}, true
	}
	*checked = true
	result := b.flight.DoChan(fmt.Sprintf("head-binding:%d", gen), func() (any, error) {
		return f.recheckHeadMissBinding(ctx, gen)
	})
	select {
	case <-ctx.Done():
		return client.LayerBinding{}, false
	case r := <-result:
		if r.Err != nil {
			return client.LayerBinding{}, current.Path != "" || r.Err == client.ErrPublishedBindingChanged || client.IsNotFound(r.Err)
		}
		return r.Val.(client.LayerBinding), false
	}
}

func (f *FS) recheckHeadMissBinding(ctx context.Context, gen uint64) (client.LayerBinding, error) {
	b := f.publishedBatch
	f.viewMu.Lock()
	observed := b.headMisses.bindingAt(gen)
	current := f.viewGen.Load() == gen && f.publishedOpens.available()
	f.viewMu.Unlock()
	if !current {
		return client.LayerBinding{}, client.ErrPublishedBindingChanged
	}

	fresh, err := f.publishedReadClient.GetLayerBindingFresh(ctx, b.root)
	if err != nil && !client.IsNotFound(err) {
		return client.LayerBinding{}, err
	}
	f.viewMu.Lock()
	defer f.viewMu.Unlock()
	known := b.headMisses.bindingAt(gen)
	if ctx.Err() != nil || f.viewGen.Load() != gen || !f.publishedOpens.available() ||
		(known != observed && known != fresh) {
		return client.LayerBinding{}, client.ErrPublishedBindingChanged
	}
	if known.Path != "" && known != fresh {
		f.invalidatePublishedBatchLocked()
		if err == nil {
			b.headMisses.confirm(fresh, f.viewGen.Load())
		}
		// Retry the HEAD in the new view, even if the old attempt saw fresh.
		return client.LayerBinding{}, client.ErrPublishedBindingChanged
	}
	if err == nil {
		b.headMisses.confirm(fresh, gen)
	}
	return fresh, err
}
