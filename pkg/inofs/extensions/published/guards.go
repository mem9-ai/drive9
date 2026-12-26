package published

import (
	"context"
	"strings"

	"github.com/mem9-ai/drive9/pkg/inofs"
)

func pathAtOrUnder(path, root string) bool {
	if path == "" || root == "" {
		return false
	}
	if root == "/" {
		return path == "/" || strings.HasPrefix(path, "/")
	}
	return path == root || strings.HasPrefix(path, root+"/")
}

func pathIsAncestorOf(ancestor, path string) bool {
	if ancestor == "" || path == "" || ancestor == path {
		return false
	}
	if ancestor == "/" {
		return path != "/" && strings.HasPrefix(path, "/")
	}
	return strings.HasPrefix(path, ancestor+"/")
}

func (r *Router) trackMainReceiptPin(ctx context.Context, ino uint64) {
	if r == nil || ino <= inofs.RootIno || inofs.IsPublishedIno(ino) {
		return
	}
	receipt := inofs.LookupPinFrom(ctx)
	if receipt == nil || !receipt.Take(ino) {
		return
	}
	receipt.RecordPinned(ino)
	r.mu.Lock()
	r.mainPins[ino]++
	r.updateMainProtectedLocked(ino)
	r.mu.Unlock()
}

func (r *Router) observeMainEdge(parent uint64, name string, attr inofs.Attr) {
	if r == nil || r.index == nil || parent == 0 || attr.Ino == 0 || name == "" || name == "." || name == ".." {
		return
	}
	if inofs.IsPublishedIno(parent) || inofs.IsPublishedIno(attr.Ino) {
		return
	}
	r.index.record(parent, name, attr.Ino, attr.Kind == inofs.KindDir, attr.Nlink > 1)
}

func (r *Router) observeMainEntry(parent uint64, entry inofs.DirEntry) {
	if r == nil || r.index == nil || parent == 0 || entry.Name == "" || entry.Name == "." || entry.Name == ".." {
		return
	}
	child := entry.Ino
	kind := entry.Kind
	if entry.Attr != nil {
		child = entry.Attr.Ino
		kind = entry.Attr.Kind
	}
	if child == 0 || inofs.IsPublishedIno(parent) || inofs.IsPublishedIno(child) {
		return
	}
	// Single-link files enter the index when READDIRPLUS publishes a pin.
	if kind == inofs.KindDir || entry.Attr == nil || entry.Attr.Nlink != 1 {
		r.index.record(parent, entry.Name, child, kind == inofs.KindDir, entry.Attr == nil || entry.Attr.Nlink > 1)
	}
	r.inheritMainMark(parent, child)
}

func (r *Router) inheritMainMark(parent, child uint64) {
	if r == nil || parent == 0 || child == 0 || inofs.IsPublishedIno(child) {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.active == nil || r.activePath == "" {
		return
	}
	if _, ok := r.shadowed[parent]; ok {
		delete(r.ambiguous, child)
		r.shadowed[child] = struct{}{}
		return
	}
	if _, ok := r.ambiguous[parent]; ok {
		if _, alreadyShadowed := r.shadowed[child]; !alreadyShadowed {
			r.ambiguous[child] = struct{}{}
		}
	}
}

func (r *Router) updateMainProtectedLocked(ino uint64) {
	if r.index == nil || ino == 0 {
		return
	}
	protected := r.mainOpen[ino] > 0 || r.mainWritable[ino] > 0 || r.mainPins[ino] > 0
	r.index.setProtected(ino, protected)
}

func (r *Router) recomputeBindingMarksLocked(bindingPath string) {
	r.shadowed = make(map[uint64]struct{})
	r.ambiguous = make(map[uint64]struct{})
	if bindingPath == "" {
		return
	}
	live := make(map[uint64]struct{})
	for ino := range r.mainOpen {
		live[ino] = struct{}{}
	}
	for ino := range r.mainWritable {
		live[ino] = struct{}{}
	}
	for ino := range r.mainPins {
		live[ino] = struct{}{}
	}
	for ino := range live {
		if ino == inofs.RootIno {
			continue
		}
		paths, hasUnknown := r.index.aliases(ino, 64)
		inside := false
		for _, path := range paths {
			if pathAtOrUnder(path, bindingPath) {
				inside = true
				break
			}
		}
		switch {
		case inside:
			r.shadowed[ino] = struct{}{}
		case len(paths) == 0 || hasUnknown:
			r.ambiguous[ino] = struct{}{}
		}
	}
}

// guardMainInodeMutation enforces the mount read-only latch and binding-scoped
// shadowed/ambiguous Main handle rules.
func (r *Router) guardMainInodeMutation(ino uint64) error {
	if r == nil {
		return nil
	}
	if r.mainReadOnly() {
		return inofs.ErrReadOnly
	}
	if inofs.IsPublishedIno(ino) {
		return inofs.ErrReadOnly
	}
	r.mu.Lock()
	bindingPath := r.activePath
	active := r.active != nil && bindingPath != ""
	_, ambiguous := r.ambiguous[ino]
	_, shadowed := r.shadowed[ino]
	r.mu.Unlock()
	if !active || ino == inofs.RootIno {
		return nil
	}
	if ambiguous {
		return inofs.ErrStale
	}
	if !shadowed {
		return nil
	}
	paths, _ := r.index.aliases(ino, 64)
	for _, path := range paths {
		if !pathAtOrUnder(path, bindingPath) {
			return nil
		}
	}
	return inofs.ErrReadOnly
}

type parentKind int

const (
	parentMain parentKind = iota
	parentSynthetic
	parentPublished
)

type parentState struct {
	kind         parentKind
	mainIno      uint64
	realAncestor bool
	depth        int
	parentPath   string
	nextName     string
	shadowed     bool
	ambiguous    bool
}

func (r *Router) classifyParent(ctx context.Context, parent uint64) (parentState, error) {
	if inofs.IsPublishedIno(parent) {
		_, _, branch, ok := r.mappingSnapshot(parent)
		if !ok {
			return parentState{}, inofs.ErrStale
		}
		if branch == 0 {
			return parentState{kind: parentSynthetic}, nil
		}
		return parentState{kind: parentPublished}, nil
	}
	state := parentState{kind: parentMain, mainIno: parent}
	r.mu.Lock()
	if r.active != nil && r.activePath != "" {
		_, state.shadowed = r.shadowed[parent]
		_, state.ambiguous = r.ambiguous[parent]
	}
	r.mu.Unlock()
	b, bound := r.activeBindingSnapshot()
	if !bound || state.shadowed || state.ambiguous {
		return state, nil
	}
	if parent == inofs.RootIno {
		state.realAncestor = true
		state.depth = 0
		state.parentPath = "/"
		state.nextName = b.components[0]
		return state, nil
	}
	if r.mayBeAncestor(parent) {
		positions, err := r.resolveAncestors(ctx, b)
		if err != nil {
			return parentState{}, err
		}
		if depth, ok := ancestorDepthForIno(positions, parent); ok && depth > 0 {
			state.realAncestor = true
			state.depth = depth
			state.parentPath = positions[depth].path
			state.nextName = b.components[depth]
		}
	}
	return state, nil
}

func (r *Router) prepareMainParentMutation(ctx context.Context, parent uint64) (parentState, error) {
	if r.mainReadOnly() {
		return parentState{}, inofs.ErrReadOnly
	}
	state, err := r.classifyParent(ctx, parent)
	if err != nil {
		return parentState{}, err
	}
	if state.kind != parentMain {
		return state, inofs.ErrReadOnly
	}
	if err := r.guardMainInodeMutation(state.mainIno); err != nil {
		return parentState{}, err
	}
	return state, nil
}
