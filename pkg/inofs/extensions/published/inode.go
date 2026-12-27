package published

import (
	"container/list"
	"context"

	"github.com/mem9-ai/drive9/pkg/inofs"
)

type inoMapping struct {
	global uint64
	target *Target

	branch       uint64
	kind         inofs.NodeKind
	nodeKey      string
	synthPath    string
	synthAttr    inofs.Attr
	branchPinned bool

	kernelPins int
	openRefs   int
	elem       *list.Element
}

type branchPin struct {
	pinner inofs.InodePinner
	ino    uint64
}

func (r *Router) allocPublishedInoLocked() (uint64, error) {
	if r.nextIno < inofs.PublishedInoBase || r.nextIno >= inofs.PublishedInoEnd {
		return 0, inofs.ErrNoSpace
	}
	ino := r.nextIno
	r.nextIno++
	return ino, nil
}

func (r *Router) internBranchAttr(t *Target, branchAttr inofs.Attr, inner *inofs.LookupPinReceipt) (inofs.Attr, *inoMapping, error) {
	return r.internBranchAttrWithOuter(t, branchAttr, inner, nil)
}

func (r *Router) internBranchAttrWithOuter(
	t *Target,
	branchAttr inofs.Attr,
	inner, outer *inofs.LookupPinReceipt,
) (inofs.Attr, *inoMapping, error) {
	if r == nil || t == nil || t.router != r || t.branch == nil || branchAttr.Ino == 0 {
		return inofs.Attr{}, nil, inofs.ErrStale
	}
	nodeKey := t.resolveNodeKey(branchAttr.Ino)
	var unpins []branchPin

	r.mu.Lock()
	if r.stopped || t.closing.Load() {
		r.mu.Unlock()
		return inofs.Attr{}, nil, inofs.ErrStale
	}
	if m := t.byNode[nodeKey]; m != nil {
		if m.elem != nil && !t.retired {
			t.order.MoveToFront(m.elem)
		}
		if branchAttr.Kind != "" {
			m.kind = branchAttr.Kind
		}
		if inner != nil && inner.Take(branchAttr.Ino) {
			if !m.branchPinned && m.branch == branchAttr.Ino && branchAttr.Ino > inofs.RootIno && t.branchPinner != nil {
				m.branchPinned = true
			} else if branchAttr.Ino > inofs.RootIno && t.branchPinner != nil {
				unpins = append(unpins, branchPin{pinner: t.branchPinner, ino: branchAttr.Ino})
			}
		} else if !m.branchPinned && m.branch == branchAttr.Ino && branchAttr.Ino > inofs.RootIno && t.branchPinner != nil {
			t.branchPinner.PinIno(branchAttr.Ino)
			m.branchPinned = true
		}
		if outer != nil {
			m.kernelPins++
			t.refs++
		}
		globalIno := m.global
		r.mu.Unlock()
		r.releaseBranchPins(unpins)
		if outer != nil {
			outer.RecordPinned(globalIno)
		}
		out := branchAttr
		out.Ino = globalIno
		return out, m, nil
	}

	globalIno, err := r.allocPublishedInoLocked()
	if err != nil {
		r.mu.Unlock()
		return inofs.Attr{}, nil, err
	}
	m := &inoMapping{
		global:  globalIno,
		target:  t,
		branch:  branchAttr.Ino,
		kind:    branchAttr.Kind,
		nodeKey: nodeKey,
	}
	r.byGlobal[globalIno] = m
	t.byNode[nodeKey] = m
	t.byBranch[branchAttr.Ino] = m
	m.elem = t.order.PushFront(m)
	if branchAttr.Ino > inofs.RootIno && t.branchPinner != nil {
		if inner != nil && inner.Take(branchAttr.Ino) {
			m.branchPinned = true
		} else {
			t.branchPinner.PinIno(branchAttr.Ino)
			m.branchPinned = true
		}
	}
	if outer != nil {
		m.kernelPins++
		t.refs++
	}
	unpins = append(unpins, r.evictOverflowLocked(t, m)...)
	r.mu.Unlock()
	r.releaseBranchPins(unpins)
	if outer != nil {
		outer.RecordPinned(globalIno)
	}
	out := branchAttr
	out.Ino = globalIno
	return out, m, nil
}

func (r *Router) internSynthetic(outer *inofs.LookupPinReceipt, t *Target, path string, attr inofs.Attr) (inofs.Attr, *inoMapping, error) {
	if r == nil || t == nil || t.router != r || path == "" {
		return inofs.Attr{}, nil, inofs.ErrInvalid
	}
	var unpins []branchPin
	r.mu.Lock()
	if r.stopped || t.closing.Load() {
		r.mu.Unlock()
		return inofs.Attr{}, nil, inofs.ErrStale
	}
	pin := func(m *inoMapping) {
		if outer != nil {
			m.kernelPins++
			t.refs++
			outer.RecordPinned(m.global)
		}
	}
	if m := t.synth[path]; m != nil {
		pin(m)
		if m.elem != nil && !t.retired {
			t.order.MoveToFront(m.elem)
		}
		out := m.synthAttr
		r.mu.Unlock()
		return out, m, nil
	}
	globalIno, err := r.allocPublishedInoLocked()
	if err != nil {
		r.mu.Unlock()
		return inofs.Attr{}, nil, err
	}
	attr.Ino = globalIno
	m := &inoMapping{
		global:    globalIno,
		target:    t,
		kind:      attr.Kind,
		synthPath: path,
		synthAttr: attr,
	}
	r.byGlobal[globalIno] = m
	t.synth[path] = m
	pin(m)
	m.elem = t.order.PushFront(m)
	unpins = append(unpins, r.evictOverflowLocked(t, m)...)
	r.mu.Unlock()
	r.releaseBranchPins(unpins)
	return attr, m, nil
}

func (r *Router) evictOverflowLocked(t *Target, protect *inoMapping) []branchPin {
	if t == nil || t.retired {
		return nil
	}
	var unpins []branchPin
	for t.order.Len() > r.cfg.MaxTrackedInodes {
		var victim *inoMapping
		for elem := t.order.Back(); elem != nil; elem = elem.Prev() {
			cand := elem.Value.(*inoMapping)
			if cand == protect || cand.kernelPins > 0 || cand.openRefs > 0 {
				continue
			}
			victim = cand
			break
		}
		if victim == nil {
			break
		}
		r.removeMappingLocked(victim)
		if victim.branchPinned {
			victim.branchPinned = false
			if t.branchPinner != nil && victim.branch > inofs.RootIno {
				unpins = append(unpins, branchPin{pinner: t.branchPinner, ino: victim.branch})
			}
		}
	}
	return unpins
}

func (r *Router) removeMappingLocked(m *inoMapping) {
	if m == nil {
		return
	}
	delete(r.byGlobal, m.global)
	if t := m.target; t != nil {
		if m.nodeKey != "" && t.byNode[m.nodeKey] == m {
			delete(t.byNode, m.nodeKey)
		}
		if m.branch != 0 && t.byBranch[m.branch] == m {
			delete(t.byBranch, m.branch)
		}
		if m.synthPath != "" && t.synth[m.synthPath] == m {
			delete(t.synth, m.synthPath)
		}
		if m.elem != nil {
			t.order.Remove(m.elem)
			m.elem = nil
		}
	}
}

func (r *Router) releaseBranchPins(pins []branchPin) {
	for _, pin := range pins {
		if pin.pinner != nil && pin.ino > inofs.RootIno {
			pin.pinner.UnpinIno(pin.ino)
		}
	}
}

func (r *Router) beginTargetCloseLocked(t *Target) []branchPin {
	if t == nil || t.closing.Load() {
		return nil
	}
	t.closing.Store(true)
	t.refs = 0
	if r.active == t {
		r.active = nil
	}
	var pins []branchPin
	for elem := t.order.Front(); elem != nil; {
		next := elem.Next()
		m := elem.Value.(*inoMapping)
		if m.branchPinned {
			m.branchPinned = false
			if t.branchPinner != nil && m.branch > inofs.RootIno {
				pins = append(pins, branchPin{pinner: t.branchPinner, ino: m.branch})
			}
		}
		r.removeMappingLocked(m)
		elem = next
	}
	clear(t.byNode)
	clear(t.byBranch)
	clear(t.synth)
	delete(r.retired, t)
	r.closeWG.Add(1)
	return pins
}

func (r *Router) lookupInTarget(ctx context.Context, t *Target, parentBranch uint64, name string) (inofs.Attr, error) {
	if r == nil || t == nil || t.router != r {
		return inofs.Attr{}, inofs.ErrStale
	}
	if err := t.ensureStarted(ctx); err != nil {
		return inofs.Attr{}, err
	}
	inner := inofs.NewLookupPinReceipt()
	innerCtx := inofs.WithLookupPin(ctx, inner)
	branchAttr, err := t.branch.Lookup(innerCtx, parentBranch, name)
	if err != nil {
		inner.ReleaseAll(t.branchPinner)
		return inofs.Attr{}, err
	}
	globalAttr, _, err := r.internBranchAttrWithOuter(t, branchAttr, inner, inofs.LookupPinFrom(ctx))
	inner.ReleaseAll(t.branchPinner)
	if err != nil {
		return inofs.Attr{}, err
	}
	return globalAttr, nil
}
