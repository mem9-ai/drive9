package fuse

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"syscall"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/extensions/core"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/httperr"
	"github.com/mem9-ai/drive9/pkg/pathutil"
)

type toolMount struct {
	layer  string
	client *client.Client
}

type toolMounts map[string]toolMount

func (f *FS) toolScope(path string) (toolMount, string, bool) {
	if f.tools == nil || path == "" {
		return toolMount{}, "", false
	}
	ancestor := false
	for root, tool := range *f.tools.Load() {
		if bindingContains(root, path) {
			relative := strings.TrimPrefix(path, root)
			if relative == "" {
				relative = "/"
			}
			return tool, relative, false
		}
		ancestor = ancestor || bindingContains(path, root)
	}
	return toolMount{}, "", ancestor
}

func makeToolMounts(base *client.Client, selection map[string]string, previous toolMounts) (toolMounts, error) {
	tools := make(toolMounts, len(selection))
	for path, layer := range selection {
		// Unchanged clients also serve as the generation for in-flight reads.
		if current, ok := previous[path]; ok && current.layer == layer {
			tools[path] = current
			continue
		}
		if canonical, err := pathutil.Canonicalize(path); err != nil || canonical != path || path == "/" || strings.HasSuffix(path, "/") {
			return nil, fmt.Errorf("invalid tool mount path %q", path)
		}
		for root := range selection {
			if root != path && (bindingContains(root, path) || bindingContains(path, root)) {
				return nil, fmt.Errorf("nested tool mount paths %q and %q", root, path)
			}
		}
		published, err := base.WithPublishedLayer(layer)
		if err != nil {
			return nil, err
		}
		tools[path] = toolMount{layer, published}
	}
	return tools, nil
}

var toolAncestorAttr = fs.Attr{Kind: fs.KindDir, Mode: 0o555, Mtime: time.Unix(0, 0), Nlink: 2}

func (f *FS) routePublishedTool(ctx context.Context, op *fs.Op, next fs.Next) (fs.Result, error) {
	tool, relative, ancestor := f.toolScope(op.Path)
	if op.MutatesFile() {
		target, _, targetAncestor := f.toolScope(op.Path2)
		// Copy reads its source through the pinned handle.
		protected := tool.client != nil || targetAncestor || ancestor && op.Kind != fs.OpMkdir && op.Kind != fs.OpSetAttr
		if target.client != nil || op.Kind != fs.OpCopyFileRange && protected {
			return fs.Result{}, syscall.EROFS
		}
		return next(ctx, op)
	}
	if tool.client == nil {
		if !ancestor {
			return next(ctx, op)
		}
		op.SkipRemotePrefetch = true
		res, err := next(ctx, op)
		switch op.Kind {
		case fs.OpLookup, fs.OpGetAttr:
			if fs.IsNotFound(err) || err == nil && (res.Attr == nil || !res.Attr.IsDir()) {
				return fs.Result{Attr: &toolAncestorAttr}, nil
			}
		case fs.OpList:
			if err != nil && !fs.IsNotFound(err) && !errors.Is(err, syscall.ENOTDIR) {
				return res, err
			}
			children := make(map[string]bool)
			for root := range *f.tools.Load() {
				if root != op.Path && bindingContains(op.Path, root) {
					name, rest, _ := strings.Cut(strings.TrimPrefix(root, strings.TrimSuffix(op.Path, "/")+"/"), "/")
					children[name] = rest == ""
				}
			}
			rows := make([]fs.Entry, 0, len(res.Entries)+len(children))
			for _, row := range res.Entries {
				direct, projected := children[row.Name]
				if !projected || !direct && row.Attr.IsDir() {
					rows = append(rows, row)
					delete(children, row.Name)
				}
			}
			for name := range children {
				rows = append(rows, fs.Entry{Name: name, Attr: toolAncestorAttr})
			}
			return fs.Result{Entries: rows}, nil
		}
		return res, err
	}

	op.SkipRemotePrefetch = true
	if res, used, err := op.ResolveNamespaceHint(ctx); used {
		return res, err
	}
	switch op.Kind {
	case fs.OpLookup, fs.OpGetAttr:
		if res, used, err := op.LookupSnapshot.Resolve(ctx, op.Path, relative); used {
			return res, err
		}
		st, err := tool.client.StatCtx(ctx, relative)
		if err != nil {
			var status *client.StatusError
			if op.WantPublishedPathMiss && errors.As(err, &status) && status.PublishedPathMiss != nil {
				return fs.Result{PublishedPathMiss: &fs.PublishedPathMiss{Path: relative, LayerID: tool.layer}}, fs.ErrNotFound
			}
			return fs.Result{}, toolReadError(err)
		}
		return fs.Result{Attr: core.AttrFromStat(st)}, nil
	case fs.OpList:
		files, err := tool.client.ListCtx(ctx, relative)
		if err != nil {
			return fs.Result{}, toolReadError(err)
		}
		return fs.Result{Entries: core.EntriesFromFileInfo(files)}, nil
	case fs.OpRead, fs.OpReadlink:
		// Internal filesystem reads (e.g. .gitignore) have no open handle.
		// A zero limit means read to EOF, unlike the SDK's zero-length range.
		if op.Kind == fs.OpRead && op.Limit > 0 {
			data, err := tool.client.ReadAtCtx(ctx, relative, op.Offset, op.Limit)
			return fs.Result{Data: data}, toolReadError(err)
		}
		data, err := tool.client.ReadCtx(ctx, relative)
		if op.Kind == fs.OpRead && op.Offset > 0 {
			data = data[min(op.Offset, int64(len(data))):]
		}
		return fs.Result{Data: data}, toolReadError(err)
	case fs.OpCreate:
		// OPEN reaches this case only on a stale, non-published inode.
		return fs.Result{}, syscall.ESTALE
	case fs.OpFlush, fs.OpFsync, fs.OpRelease:
		// Live descriptors settle on their own handles. The layer has nothing to flush.
		return fs.Result{}, nil
	default:
		return fs.Result{}, fs.ErrUnsupported
	}
}

func toolReadError(err error) error {
	if err == nil {
		return nil
	}
	var status *client.StatusError
	if errors.As(err, &status) {
		return fs.StatusErrorOf(httperr.HTTPStatusOf(err))
	}
	return err
}

// After RELEASE, a pending upload can be keyed by a surviving name outside
// the mount. Snapshot only those names and drop the inode lock before
// consulting writeback. Both binding checks must use current live aliases.
func (m *InodeToPath) toolWriteAliases(root string) []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var aliases []string
	for ino, entry := range m.byInode {
		if entry.Detached || entry.IsDir || len(entry.Paths) < 2 {
			continue
		}
		start := len(aliases)
		covered := false
		for name := range entry.Paths {
			if m.byPath[name] != ino {
				continue
			}
			if bindingContains(root, name) || bindingContains(name, root) {
				covered = true
			} else {
				aliases = append(aliases, name)
			}
		}
		if !covered {
			aliases = aliases[:start]
		}
	}
	return aliases
}

func (r *mountRuntime) hasToolMountWrites(path string) bool {
	f := r.fs
	if f == nil {
		return false
	}
	aliases := f.inodes.toolWriteAliases(path)
	if r.extent.HasPendingUnder(path, aliases...) || r.writeback != nil && r.writeback.HasPendingUnder(path, aliases...) {
		return true
	}
	f.mu.Lock()
	for candidate := range f.deferredUnlinks {
		if bindingContains(path, candidate) || bindingContains(candidate, path) {
			f.mu.Unlock()
			return true
		}
	}
	f.mu.Unlock()
	// OPEN only supplies a node ID. The path chosen for the handle may
	// be outside the subtree even when another live alias is covered.
	f.inodes.mu.RLock()
	defer f.inodes.mu.RUnlock()
	f.openIdx.mu.Lock()
	defer f.openIdx.mu.Unlock()
	for _, handles := range f.openIdx.byPath {
		for h := range handles {
			if h.flags&syscall.O_ACCMODE == syscall.O_RDONLY {
				continue
			}
			for _, alias := range f.inodes.handlePathsLocked(h.ino, h.path) {
				if bindingContains(path, alias.path) || bindingContains(alias.path, path) {
					return true
				}
			}
		}
	}
	return false
}

func (f *FS) projectedToolAncestor(ino uint64) bool {
	f.inodes.mu.RLock()
	defer f.inodes.mu.RUnlock()
	entry := f.inodes.byInode[ino]
	return entry != nil && entry.ProjectedDir
}

// toolRemoteOwned checks overlay ownership before a facade operation can
// change permissions or unlink state outside the extension chain.
func (f *FS) toolRemoteOwned(ctx context.Context, path string, caller fs.Caller) bool {
	res, _ := f.toolOverlayLookup(ctx, path, caller)
	return !res.OverlayClaimed
}

func (f *FS) toolOverlayLookup(ctx context.Context, path string, caller fs.Caller) (fs.Result, error) {
	if !f.publishedOverlayRoutes {
		return fs.Result{}, nil
	}
	return f.dispatchErr(ctx, &fs.Op{Kind: fs.OpLookup, Path: path, Caller: caller,
		PublishedAttr: &fs.PathAttr{Path: path, Attr: toolAncestorAttr}})
}

func (t toolMount) verifyRoot(ctx context.Context) error {
	root, err := t.client.StatCtx(ctx, "/")
	if err != nil {
		return fmt.Errorf("validate tool layer %s: %w", t.layer, err)
	}
	if !root.IsDir {
		return fmt.Errorf("published layer %s has no directory root", t.layer)
	}
	return nil
}
