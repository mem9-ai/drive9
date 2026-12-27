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

// Hints survive SSE resets for open dirfds. Verify only the path to the
// caller's directory: descendants may require unrelated search permissions.
func (r *Router) projectionParent(ctx context.Context, b bindingSnapshot, ino uint64) (projectedAncestor, error) {
	depth := 0
	if ino != inofs.RootIno {
		r.mu.Lock()
		depth = slices.Index(r.ancestorHints, ino) + 1
		r.mu.Unlock()
		if depth == 0 || depth >= len(b.components) {
			return projectedAncestor{}, nil
		}
	}
	pos, err := r.resolveAncestor(ctx, b, depth)
	if pos.mainIno != ino {
		return projectedAncestor{}, err
	}
	return pos, err
}

func (r *Router) resolveAncestor(ctx context.Context, b bindingSnapshot, depth int) (projectedAncestor, error) {
	pos := projectedAncestor{path: "/", mainIno: inofs.RootIno, real: true}
	for pos.depth < depth {
		next, err := r.nextAncestor(ctx, b, pos)
		if err != nil {
			return projectedAncestor{}, err
		}
		pos = next
	}
	return pos, nil
}

func (r *Router) nextAncestor(ctx context.Context, b bindingSnapshot, cur projectedAncestor) (projectedAncestor, error) {
	comp := b.components[cur.depth]
	next := projectedAncestor{depth: cur.depth + 1, path: joinProjectedPath(cur.path, comp)}
	if !cur.real {
		return next, nil
	}
	attr, err := r.main.Lookup(ctx, cur.mainIno, comp)
	r.trackMainReceiptPin(ctx, attr.Ino)
	if err != nil {
		if errors.Is(err, inofs.ErrNotFound) || errors.Is(err, inofs.ErrNotDir) {
			return next, nil
		}
		return projectedAncestor{}, err
	}
	r.observeMainEdge(cur.mainIno, comp, attr)
	if attr.Kind == inofs.KindDir {
		next.real, next.mainIno, next.attr = true, attr.Ino, attr
		// A shallow lookup must preserve the hints for deeper open directories.
		r.mu.Lock()
		if r.active == b.target && r.activePath == b.path {
			if cur.depth == len(r.ancestorHints) {
				r.ancestorHints = append(r.ancestorHints, attr.Ino)
			} else if cur.depth < len(r.ancestorHints) {
				r.ancestorHints[cur.depth] = attr.Ino
			}
		}
		r.mu.Unlock()
	}
	return next, nil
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

func (r *Router) projectedChildAttr(ctx context.Context, b bindingSnapshot, parent projectedAncestor) (inofs.Attr, error) {
	if parent.depth+1 == len(b.components) {
		if parent.mainIno != inofs.RootIno || r.cfg.RemoteRoot != "/" {
			if err := r.checkProjectedAccess(ctx, parent.mainIno, inofs.AccessX); err != nil {
				return inofs.Attr{}, err
			}
		}
		return r.targetRootAttr(ctx, b.target)
	}
	pos, err := r.nextAncestor(ctx, b, parent)
	if err != nil {
		return inofs.Attr{}, err
	}
	return r.ancestorAttr(ctx, b, pos)
}

func (r *Router) projectedAncestorAttr(ctx context.Context, b bindingSnapshot, depth int) (inofs.Attr, error) {
	if depth <= 0 {
		return r.GetAttr(ctx, inofs.RootIno)
	}
	pos, err := r.resolveAncestor(ctx, b, depth)
	if err != nil {
		return inofs.Attr{}, err
	}
	return r.ancestorAttr(ctx, b, pos)
}

func (r *Router) ancestorAttr(ctx context.Context, b bindingSnapshot, pos projectedAncestor) (inofs.Attr, error) {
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
