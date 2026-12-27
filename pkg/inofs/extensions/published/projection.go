package published

import (
	"context"
	"errors"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/mem9-ai/drive9/pkg/inofs"
	"github.com/mem9-ai/drive9/pkg/inofs/extensions/remote"
	"github.com/mem9-ai/drive9/pkg/pathutil"
)

var epochTime = time.Unix(0, 0).UTC()

// BindingPlan is the resolved Main ancestor layout for one bind path.
type BindingPlan struct {
	Path          string
	Components    []string
	realAncestors []uint64
}

// RealAncestorInodes returns the existing Main ancestor directory inodes in
// depth order (root excluded).
func (p BindingPlan) RealAncestorInodes() []uint64 {
	return slices.Clone(p.realAncestors)
}

type bindingSnapshot struct {
	target     *Target
	path       string
	components []string
}

type projectedAncestor struct {
	depth   int
	path    string
	mainIno uint64
	real    bool
	attr    inofs.Attr
}

func validateBindingPath(raw string) (string, []string, error) {
	if raw == "" || raw == "/" || strings.HasSuffix(raw, "/") || !strings.HasPrefix(raw, "/") {
		return "", nil, inofs.ErrInvalid
	}
	canon, err := pathutil.Canonicalize(raw)
	if err != nil || canon != raw || canon == "/" {
		return "", nil, inofs.ErrInvalid
	}
	parts := strings.Split(strings.TrimPrefix(canon, "/"), "/")
	for _, part := range parts {
		if err := inofs.ValidateName(part); err != nil {
			return "", nil, err
		}
	}
	return canon, parts, nil
}

// ResolveBindingPath validates path and resolves existing Main ancestors. An
// existing non-directory ancestor returns ErrNotDir; missing ancestors are
// allowed and become synthetic 0555 directories at runtime.
func (r *Router) ResolveBindingPath(ctx context.Context, raw string) (BindingPlan, error) {
	path, components, err := validateBindingPath(raw)
	if err != nil {
		return BindingPlan{}, err
	}
	if r == nil || r.main == nil {
		return BindingPlan{}, inofs.ErrNoSys
	}
	plan := BindingPlan{
		Path:       path,
		Components: components,
	}
	parent := inofs.RootIno
	for i := 0; i < len(components)-1; i++ {
		attr, err := r.main.Lookup(ctx, parent, components[i])
		if err != nil {
			if errors.Is(err, inofs.ErrNotFound) {
				break
			}
			return BindingPlan{}, err
		}
		r.observeMainEdge(parent, components[i], attr)
		if attr.Kind != inofs.KindDir {
			return BindingPlan{}, inofs.ErrNotDir
		}
		plan.realAncestors = append(plan.realAncestors, attr.Ino)
		parent = attr.Ino
	}
	return plan, nil
}

// ValidateBindingPath is ResolveBindingPath without returning the plan.
func (r *Router) ValidateBindingPath(ctx context.Context, path string) error {
	_, err := r.ResolveBindingPath(ctx, path)
	return err
}

// ActivateBindingPlan installs a already-resolved binding plan. It performs no
// Main I/O and is safe to call from the view-switch atIdle critical section.
func (r *Router) ActivateBindingPlan(t *Target, plan BindingPlan) error {
	path, components, err := validateBindingPath(plan.Path)
	if err != nil {
		return err
	}
	if len(plan.Components) > 0 {
		components = append([]string(nil), plan.Components...)
	}
	return r.activateTarget(t, path, components, plan.realAncestors)
}

// ActivateBinding installs a target at a syntax-valid binding path without
// resolving ancestor hints. Callers that need real-ancestor handles preserved
// should use ResolveBindingPath followed by ActivateBindingPlan.
func (r *Router) ActivateBinding(t *Target, raw string) error {
	path, components, err := validateBindingPath(raw)
	if err != nil {
		return err
	}
	return r.activateTarget(t, path, components, nil)
}

// Unbind removes the live route and retires the active target. Old Published
// handles keep serving the retired target until their references drain.
func (r *Router) Unbind() *Target {
	return r.RetireActiveTarget()
}

// UnbindDeferred removes the live route now and returns the retired target so
// the caller can start teardown after releasing admission.
func (r *Router) UnbindDeferred() *Target {
	return r.RetireActiveTargetDeferred()
}

// ActiveBinding reports the live path and FSID, if a path binding is active.
func (r *Router) ActiveBinding() (path, fsid string, ok bool) {
	if r == nil {
		return "", "", false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.active == nil || r.activePath == "" {
		return "", "", false
	}
	return r.activePath, r.active.fsid, true
}

// ActiveProjectionInodes returns the live binding path and the inodes owned by
// its projection that the kernel may have cached: synthetic ancestors, known
// real Main ancestors, and the Published root inode (when interned).
func (r *Router) ActiveProjectionInodes() (path, fsid string, ancestorInos []uint64, rootIno uint64, ok bool) {
	if r == nil {
		return "", "", nil, 0, false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped || r.active == nil || r.activePath == "" {
		return "", "", nil, 0, false
	}
	t := r.active
	path, fsid = r.activePath, t.fsid
	seen := make(map[uint64]struct{})
	add := func(ino uint64) {
		if ino <= inofs.RootIno {
			return
		}
		if _, dup := seen[ino]; !dup {
			seen[ino] = struct{}{}
			ancestorInos = append(ancestorInos, ino)
		}
	}
	for _, ino := range r.ancestorHints {
		add(ino)
	}
	for _, m := range t.synth {
		add(m.global)
	}
	if root := t.byBranch[inofs.RootIno]; root != nil {
		rootIno = root.global
	}
	sort.Slice(ancestorInos, func(i, j int) bool { return ancestorInos[i] < ancestorInos[j] })
	return path, fsid, ancestorInos, rootIno, true
}

func (r *Router) activeBindingSnapshot() (bindingSnapshot, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.active == nil || r.activePath == "" || len(r.activeComponents) == 0 {
		return bindingSnapshot{}, false
	}
	return bindingSnapshot{
		target:     r.active,
		path:       r.activePath,
		components: append([]string(nil), r.activeComponents...),
	}, true
}

func (r *Router) targetBindingSnapshot(t *Target) (bindingSnapshot, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if t == nil || t.bindingPath == "" || len(t.bindingComponents) == 0 {
		return bindingSnapshot{}, false
	}
	return bindingSnapshot{
		target:     t,
		path:       t.bindingPath,
		components: append([]string(nil), t.bindingComponents...),
	}, true
}

// Keep candidates across SSE resets: an open dirfd can bypass root lookup.
// Callers verify the current path before routing through a candidate.
func (r *Router) mayBeAncestor(ino uint64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Contains(r.ancestorHints, ino)
}

func (r *Router) setAncestorHints(b bindingSnapshot, positions []projectedAncestor) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.active != b.target || r.activePath != b.path {
		return
	}
	r.ancestorHints = r.ancestorHints[:0]
	for i := 1; i < len(positions); i++ {
		if positions[i].real {
			r.ancestorHints = append(r.ancestorHints, positions[i].mainIno)
		}
	}
}

func (r *Router) resolveAncestors(ctx context.Context, b bindingSnapshot) ([]projectedAncestor, error) {
	if len(b.components) == 0 {
		return nil, inofs.ErrInvalid
	}
	positions := make([]projectedAncestor, len(b.components))
	positions[0] = projectedAncestor{depth: 0, path: "/", mainIno: inofs.RootIno, real: true}
	for i := 0; i < len(b.components)-1; i++ {
		cur := positions[i]
		comp := b.components[i]
		nextPath := joinProjectedPath(cur.path, comp)
		if !cur.real {
			positions[i+1] = projectedAncestor{depth: i + 1, path: nextPath}
			continue
		}
		attr, err := r.main.Lookup(ctx, cur.mainIno, comp)
		// Adapter releases unused intermediate pins through Router.UnpinIno too.
		r.trackMainReceiptPin(ctx, attr.Ino)
		if err != nil {
			if errors.Is(err, inofs.ErrNotFound) || errors.Is(err, inofs.ErrNotDir) {
				positions[i+1] = projectedAncestor{depth: i + 1, path: nextPath}
				continue
			}
			return nil, err
		}
		r.observeMainEdge(cur.mainIno, comp, attr)
		if attr.Kind != inofs.KindDir {
			positions[i+1] = projectedAncestor{depth: i + 1, path: nextPath}
			continue
		}
		positions[i+1] = projectedAncestor{
			depth:   i + 1,
			path:    nextPath,
			mainIno: attr.Ino,
			real:    true,
			attr:    attr,
		}
	}
	r.setAncestorHints(b, positions)
	return positions, nil
}

func ancestorDepthForIno(positions []projectedAncestor, ino uint64) (int, bool) {
	if ino == inofs.RootIno {
		return 0, true
	}
	for i := 1; i < len(positions); i++ {
		if positions[i].real && positions[i].mainIno == ino {
			return i, true
		}
	}
	return 0, false
}

func joinProjectedPath(parent, name string) string {
	if parent == "/" || parent == "" {
		return "/" + name
	}
	return parent + "/" + name
}

func syntheticDirAttr(ino uint64) inofs.Attr {
	return inofs.Attr{
		Ino:   ino,
		Kind:  inofs.KindDir,
		Mode:  0o555,
		Nlink: 2,
		Atime: epochTime,
		Mtime: epochTime,
		Ctime: epochTime,
	}
}

func syntheticRootAttr() inofs.Attr {
	return inofs.Attr{
		Ino:   inofs.RootIno,
		Kind:  inofs.KindDir,
		Mode:  0o755,
		Nlink: 2,
		Atime: epochTime,
		Mtime: epochTime,
		Ctime: epochTime,
	}
}

func (r *Router) rootIsD9Synthetic() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.active != nil && r.activePath != "" && r.cfg.RemoteRoot == "/"
}

func (r *Router) targetRootAttr(ctx context.Context, t *Target) (inofs.Attr, error) {
	if t == nil {
		return inofs.Attr{}, inofs.ErrStale
	}
	if err := t.ensureStarted(ctx); err != nil {
		return inofs.Attr{}, err
	}
	attr, err := t.branch.GetAttr(ctx, inofs.RootIno)
	if err != nil {
		return inofs.Attr{}, err
	}
	attr.Ino = inofs.RootIno
	global, _, err := r.internBranchAttrWithOuter(t, attr, nil, inofs.LookupPinFrom(ctx))
	return global, err
}

func (r *Router) projectedChildAttr(
	ctx context.Context,
	b bindingSnapshot,
	positions []projectedAncestor,
	parentDepth int,
) (inofs.Attr, error) {
	childDepth := parentDepth + 1
	if parentDepth < 0 || childDepth > len(b.components) {
		return inofs.Attr{}, inofs.ErrInvalid
	}
	if childDepth == len(b.components) {
		return r.targetRootAttr(ctx, b.target)
	}
	pos := positions[childDepth]
	if pos.real {
		return pos.attr, nil
	}
	attr, _, err := r.internSynthetic(inofs.LookupPinFrom(ctx), b.target, pos.path, syntheticDirAttr(0))
	return attr, err
}

func (r *Router) projectedAncestorAttr(ctx context.Context, b bindingSnapshot, depth int) (inofs.Attr, error) {
	if depth <= 0 {
		return r.GetAttr(ctx, inofs.RootIno)
	}
	if depth >= len(b.components) {
		depth = len(b.components) - 1
	}
	positions, err := r.resolveAncestors(ctx, b)
	if err != nil {
		return inofs.Attr{}, err
	}
	pos := positions[depth]
	if pos.real {
		return pos.attr, nil
	}
	attr, _, err := r.internSynthetic(inofs.LookupPinFrom(ctx), b.target, pos.path, syntheticDirAttr(0))
	return attr, err
}

func (r *Router) syntheticDepth(t *Target, synthPath string) (int, bool) {
	b, ok := r.targetBindingSnapshot(t)
	if !ok {
		return 0, false
	}
	if synthPath == "/" {
		return 0, true
	}
	parts := strings.Split(strings.TrimPrefix(synthPath, "/"), "/")
	if len(parts) > len(b.components) {
		return 0, false
	}
	for i, part := range parts {
		if b.components[i] != part {
			return 0, false
		}
	}
	return len(parts), true
}

func (r *Router) syntheticNextChild(ctx context.Context, t *Target, synthPath string) (string, inofs.Attr, bool, error) {
	b, ok := r.targetBindingSnapshot(t)
	if !ok {
		return "", inofs.Attr{}, false, nil
	}
	depth, ok := r.syntheticDepth(t, synthPath)
	if !ok || depth >= len(b.components) {
		return "", inofs.Attr{}, false, nil
	}
	name := b.components[depth]
	if depth+1 == len(b.components) {
		attr, err := r.targetRootAttr(ctx, t)
		return name, attr, err == nil, err
	}
	nextPath := joinProjectedPath(synthPath, name)
	attr, _, err := r.internSynthetic(inofs.LookupPinFrom(ctx), t, nextPath, syntheticDirAttr(0))
	return name, attr, err == nil, err
}

// mappedParent only translates identity. GetAttr still enforces the target's
// cache TTL and validates the remote response on a miss.
func (t *Target) mappedParent(branch uint64) uint64 {
	src, ok := t.branchResolver.(*remote.FS)
	if !ok {
		return 0
	}
	parent, ok := src.PublishedDirParent(branch)
	if !ok {
		return 0
	}
	t.router.mu.Lock()
	defer t.router.mu.Unlock()
	if m := t.byBranch[parent]; m != nil {
		return m.global
	}
	return 0
}

func (r *Router) lookupPublished(ctx context.Context, parent uint64, name string) (inofs.Attr, error) {
	m, t, branch, ok := r.mappingSnapshot(parent)
	if !ok || t == nil {
		return inofs.Attr{}, inofs.ErrStale
	}
	switch name {
	case ".":
		return r.GetAttr(ctx, parent)
	case "..":
		if branch == 0 {
			depth, ok := r.syntheticDepth(t, m.synthPath)
			if !ok || depth <= 0 {
				return r.GetAttr(ctx, inofs.RootIno)
			}
			b, ok := r.targetBindingSnapshot(t)
			if !ok {
				return r.GetAttr(ctx, inofs.RootIno)
			}
			return r.projectedAncestorAttr(ctx, b, depth-1)
		}
		if branch == inofs.RootIno {
			b, ok := r.targetBindingSnapshot(t)
			if !ok {
				return r.lookupInTarget(ctx, t, branch, name)
			}
			return r.projectedAncestorAttr(ctx, b, len(b.components)-1)
		}
		// OpenDir asks for ".." without a lookup pin. Keep the normal pin
		// handoff for kernel lookups and the projection rules above for roots.
		if inofs.LookupPinFrom(ctx) == nil {
			if ino := t.mappedParent(branch); ino != 0 {
				if attr, err := r.GetAttr(ctx, ino); !errors.Is(err, inofs.ErrStale) {
					return attr, err
				}
			}
		}
		return r.lookupInTarget(ctx, t, branch, name)
	}
	if err := inofs.ValidateName(name); err != nil {
		return inofs.Attr{}, err
	}
	if branch == 0 {
		nextName, attr, ok, err := r.syntheticNextChild(ctx, t, m.synthPath)
		if err != nil {
			return inofs.Attr{}, err
		}
		if ok && nextName == name {
			return attr, nil
		}
		return inofs.Attr{}, inofs.ErrNotFound
	}
	if err := r.checkProjectedAccess(ctx, parent, inofs.AccessX); err != nil {
		return inofs.Attr{}, err
	}
	return r.lookupInTarget(ctx, t, branch, name)
}
