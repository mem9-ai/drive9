package git

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* Core inofs.Filesystem Operations */

func (g *FS) Lookup(ctx context.Context, parent uint64, name string) (inofs.Attr, error) {
	if !g.hasWorkspaces.Load() && !IsGitIno(parent) {
		if g.localRoot != "" && name != "." && name != ".." {
			if parentPath, ok := g.dirPathOf(parent); ok {
				if g.maybeDiscoverForMiss(ctx, parentPath, joinViewPath(parentPath, name), false) && g.hasWorkspaces.Load() {
					goto workspaceAware
				}
			}
		}
		attr, err := g.BaseFS.Lookup(ctx, parent, name)
		if err == nil {
			if attr.Kind == inofs.KindDir && name != "." && name != ".." {
				if parentPath, ok := g.dirPathOf(parent); ok {
					g.recordDirPath(attr.Ino, joinViewPath(parentPath, name))
				}
			}
			return attr, nil
		}
		if g.localRoot != "" && errors.Is(err, inofs.ErrNotFound) && name != "." && name != ".." {
			if parentPath, ok := g.dirPathOf(parent); ok {
				if g.maybeDiscoverForMiss(ctx, parentPath, joinViewPath(parentPath, name), true) && g.hasWorkspaces.Load() {
					goto workspaceAware
				}
			}
		}
		return attr, err
	}

workspaceAware:
	switch name {
	case ".":
		return g.GetAttr(ctx, parent)
	case "..":
		return g.lookupDotDot(ctx, parent)
	}
	if err := inofs.ValidateName(name); err != nil {
		return inofs.Attr{}, err
	}

	parentPath, hasParentPath := g.dirPathOf(parent)
	if !hasParentPath {
		if IsGitIno(parent) {
			return inofs.Attr{}, inofs.ErrNotFound
		}
		return g.BaseFS.Lookup(ctx, parent, name)
	}

	childPath := joinViewPath(parentPath, name)
	w, rel, inWS := g.workspaceFor(childPath)
	if !inWS && g.maybeDiscoverForMiss(ctx, parentPath, childPath, false) {
		w, rel, inWS = g.workspaceFor(childPath)
	}
	if !inWS {
		if g.isWorkspaceAncestor(childPath) {
			return g.lookupWorkspaceRootOrAncestor(ctx, parent, name, childPath, nil)
		}
		if IsGitIno(parent) {
			return inofs.Attr{}, inofs.ErrNotFound
		}
		attr, err := g.BaseFS.Lookup(ctx, parent, name)
		if err == nil {
			if attr.Kind == inofs.KindDir {
				g.recordDirPath(attr.Ino, childPath)
			}
			return attr, nil
		}
		if errors.Is(err, inofs.ErrNotFound) && g.maybeDiscoverForMiss(ctx, parentPath, childPath, true) {
			w, rel, inWS = g.workspaceFor(childPath)
			if inWS {
				goto inWorkspace
			}
			if g.isWorkspaceAncestor(childPath) {
				return g.lookupWorkspaceRootOrAncestor(ctx, parent, name, childPath, nil)
			}
		}
		return attr, err
	}

inWorkspace:
	// Workspace root itself (e.g., /repo looked up from /).
	if rel == "" {
		return g.lookupWorkspaceRootOrAncestor(ctx, parent, name, childPath, w)
	}

	if (rel == ".git" || strings.HasPrefix(rel, ".git/")) && g.localRoot != "" && !w.isRestoreLatched() {
		_ = g.ensureWorkspaceState(ctx, w)
		if err := ctx.Err(); err != nil {
			return inofs.Attr{}, err
		}
	}

	// Live uncommitted buffer (e.g. newly created file not yet flushed).
	if sb := g.sharedBufForPath(w.id, rel); sb != nil {
		return sb.attr(ctx), nil
	}

	// Server/local overlay log takes precedence over HEAD tree and base view.
	if e, hit := w.lookup(rel); hit {
		if e.Op == "whiteout" {
			return inofs.Attr{}, inofs.ErrNotFound
		}
		kind := kindFromOverlay(e.Kind)
		innerIno := uint64(0)
		if e.remote && !IsGitIno(parent) {
			if innerAttr, err := g.BaseFS.Lookup(ctx, parent, name); err == nil {
				innerIno = innerAttr.Ino
			}
		}
		ino := g.internWorkspaceNode(w.id, rel, childPath, kind == inofs.KindDir, innerIno, false)
		return g.overlayAttr(ino, w, e), nil
	}

	// Fast-clone HEAD tree entry.
	if n, head, tok := w.treeLookup(rel); tok {
		if n.Kind == "dir" || n.Kind == "symlink" || n.ObjectSHA != "" {
			kind := kindFromOverlay(n.Kind)
			innerIno := uint64(0)
			if kind == inofs.KindDir && !IsGitIno(parent) {
				if innerAttr, err := g.BaseFS.Lookup(ctx, parent, name); err == nil && innerAttr.Kind == inofs.KindDir {
					innerIno = innerAttr.Ino
				}
			}
			ino := g.internWorkspaceNode(w.id, rel, childPath, kind == inofs.KindDir, innerIno, false)
			attr := g.treeAttr(ino, n, w.cleanTreeMtime())
			if n.SizeBytes < 0 && (n.Kind == "file" || n.Kind == "symlink") && n.ObjectSHA != "" {
				size := g.resolveTreeNodeSize(ctx, w, head, rel, n.ObjectSHA)
				if err := ctx.Err(); err != nil {
					return inofs.Attr{}, err
				}
				if size >= 0 {
					attr.Size = size
					attr.Blocks = inofs.CalcBlocks(size)
					w.noteTreeSize(rel, n.ObjectSHA, size)
				}
			}
			return attr, nil
		}
	}

	// Fall back to Inner base filesystem when parent exists in Inner.
	if IsGitIno(parent) {
		node, ok := g.nodeForIno(parent)
		if !ok || node.innerIno == 0 || IsGitIno(node.innerIno) {
			return inofs.Attr{}, inofs.ErrNotFound
		}
		parent = node.innerIno
	}
	attr, err := g.BaseFS.Lookup(ctx, parent, name)
	if err != nil {
		return inofs.Attr{}, err
	}
	ino := g.internWorkspaceNode(w.id, rel, childPath, attr.Kind == inofs.KindDir, attr.Ino, false)
	attr.Ino = ino
	return attr, nil
}

func (g *FS) lookupDotDot(ctx context.Context, dirIno uint64) (inofs.Attr, error) {
	if dirIno == inofs.RootIno {
		return g.BaseFS.GetAttr(ctx, inofs.RootIno)
	}
	p, ok := g.dirPathOf(dirIno)
	if !ok {
		if IsGitIno(dirIno) {
			return inofs.Attr{}, inofs.ErrNotFound
		}
		return g.BaseFS.Lookup(ctx, dirIno, "..")
	}
	pp := parentViewPath(p)
	if pp == "/" {
		return g.BaseFS.GetAttr(ctx, inofs.RootIno)
	}
	if parentIno, ok := g.inoForPath(pp); ok {
		return g.GetAttr(ctx, parentIno)
	}
	if !IsGitIno(dirIno) {
		return g.BaseFS.Lookup(ctx, dirIno, "..")
	}
	return g.BaseFS.GetAttr(ctx, inofs.RootIno)
}

func (g *FS) lookupWorkspaceRootOrAncestor(ctx context.Context, parent uint64, name, childPath string, w *workspace) (inofs.Attr, error) {
	wsID := ""
	virtualAncestor := true
	mtime := gitCleanTreeDefaultMtime
	if w != nil {
		wsID = w.id
		virtualAncestor = false
		mtime = w.cleanTreeMtime()
	}
	if !IsGitIno(parent) {
		if attr, err := g.BaseFS.Lookup(ctx, parent, name); err == nil {
			ino := g.internWorkspaceNode(wsID, "", childPath, true, attr.Ino, virtualAncestor)
			attr.Ino = ino
			return attr, nil
		} else if !errors.Is(err, inofs.ErrNotFound) {
			return inofs.Attr{}, err
		}
	}
	ino := g.internWorkspaceNode(wsID, "", childPath, true, 0, virtualAncestor)
	return g.syntheticDirAttr(ino, mtime), nil
}

func (g *FS) GetAttr(ctx context.Context, ino uint64) (inofs.Attr, error) {
	if !g.hasWorkspaces.Load() && !IsGitIno(ino) {
		return g.BaseFS.GetAttr(ctx, ino)
	}
	for {
		if sb := g.sharedBufOrUnlinkedForIno(ino); sb != nil {
			return sb.attr(ctx), nil
		}
		node, ok := g.nodeForIno(ino)
		if !ok {
			if IsGitIno(ino) {
				return inofs.Attr{}, inofs.ErrNotFound
			}
			return g.BaseFS.GetAttr(ctx, ino)
		}
		if node.unlinked {
			return inofs.Attr{}, inofs.ErrNotFound
		}
		if node.virtualAncestor {
			if node.innerIno != 0 && !IsGitIno(node.innerIno) {
				return g.BaseFS.GetAttr(ctx, node.innerIno)
			}
			return g.syntheticDirAttr(ino, gitCleanTreeDefaultMtime), nil
		}
		w := g.workspaceByID(node.wsID)
		if w == nil {
			if node.innerIno != 0 && !IsGitIno(node.innerIno) {
				return g.BaseFS.GetAttr(ctx, node.innerIno)
			}
			return inofs.Attr{}, inofs.ErrNotFound
		}
		if node.rel == "" {
			if node.innerIno != 0 && !IsGitIno(node.innerIno) {
				return g.BaseFS.GetAttr(ctx, node.innerIno)
			}
			return g.syntheticDirAttr(ino, w.cleanTreeMtime()), nil
		}

		if e, hit := w.lookup(node.rel); hit {
			if e.Op == "whiteout" {
				if cur, curOK := g.nodeForIno(ino); curOK && !cur.unlinked && cur.rel != node.rel {
					continue
				}
				return inofs.Attr{}, inofs.ErrNotFound
			}
			return g.overlayAttr(ino, w, e), nil
		}
		if n, head, tok := w.treeLookup(node.rel); tok {
			attr := g.treeAttr(ino, n, w.cleanTreeMtime())
			if n.SizeBytes < 0 && (n.Kind == "file" || n.Kind == "symlink") && n.ObjectSHA != "" {
				size := g.resolveTreeNodeSize(ctx, w, head, node.rel, n.ObjectSHA)
				if err := ctx.Err(); err != nil {
					return inofs.Attr{}, err
				}
				if size >= 0 {
					attr.Size = size
					attr.Blocks = inofs.CalcBlocks(size)
					w.noteTreeSize(node.rel, n.ObjectSHA, size)
				}
			}
			return attr, nil
		}
		if node.innerIno != 0 && !IsGitIno(node.innerIno) {
			return g.BaseFS.GetAttr(ctx, node.innerIno)
		}
		if cur, curOK := g.nodeForIno(ino); curOK && !cur.unlinked && cur.rel != node.rel {
			continue
		}
		return inofs.Attr{}, inofs.ErrNotFound
	}
}

func (g *FS) SetAttr(ctx context.Context, ino uint64, req inofs.SetAttrRequest) (inofs.Attr, error) {
	if !g.hasWorkspaces.Load() && !IsGitIno(ino) {
		return g.BaseFS.SetAttr(ctx, ino, req)
	}
	if req.Size != nil && *req.Size < 0 {
		return inofs.Attr{}, inofs.ErrInvalid
	}

	var (
		node        *gitNode
		w           *workspace
		releaseGate func()
	)
	for {
		if sb := g.sharedBufOrUnlinkedForIno(ino); sb != nil {
			return sb.applySetAttr(ctx, req)
		}

		var ok bool
		node, ok = g.nodeForIno(ino)
		if !ok {
			if IsGitIno(ino) {
				return inofs.Attr{}, inofs.ErrNotFound
			}
			return g.BaseFS.SetAttr(ctx, ino, req)
		}
		if node.unlinked {
			return inofs.Attr{}, inofs.ErrNotFound
		}
		if node.virtualAncestor || node.rel == "" {
			if node.innerIno != 0 && !IsGitIno(node.innerIno) {
				return g.BaseFS.SetAttr(ctx, node.innerIno, req)
			}
			if req.Size != nil {
				return inofs.Attr{}, inofs.ErrIsDir
			}
			return g.GetAttr(ctx, ino)
		}

		w = g.workspaceByID(node.wsID)
		if w == nil {
			if node.innerIno != 0 && !IsGitIno(node.innerIno) {
				return g.BaseFS.SetAttr(ctx, node.innerIno, req)
			}
			return inofs.Attr{}, inofs.ErrNotFound
		}

		rel := node.rel
		var err error
		releaseGate, err = g.acquireMutationGates(ctx, pendingKey(w.id, rel))
		if err != nil {
			return inofs.Attr{}, err
		}
		if sb := g.sharedBufOrUnlinkedForIno(ino); sb != nil {
			releaseGate()
			return sb.applySetAttr(ctx, req)
		}
		curNode, curOK := g.nodeForIno(ino)
		if !curOK || curNode.unlinked || curNode.wsID != w.id || curNode.rel != rel {
			releaseGate()
			continue
		}
		node = curNode
		break
	}
	defer releaseGate()

	e, hit := w.lookup(node.rel)
	if hit && e.Op == "whiteout" {
		return inofs.Attr{}, inofs.ErrNotFound
	}
	if (!hit || e.remote) && (req.Mode != nil || req.Size != nil) {
		materialized, merr := g.materializeEntryForMutation(ctx, w, node)
		if merr != nil {
			return inofs.Attr{}, merr
		}
		e = materialized
		hit = true
	}
	if !hit {
		return g.GetAttr(ctx, ino)
	}

	mutated := false
	if req.Mode != nil {
		if e.Kind == "dir" {
			e.Mode = formatDirMode(*req.Mode)
		} else {
			e.Mode = formatFileMode(*req.Mode)
		}
		mutated = true
	}
	if req.Size != nil {
		if e.Kind == "dir" {
			return inofs.Attr{}, inofs.ErrIsDir
		}
		nextImg := make([]byte, *req.Size)
		copy(nextImg, e.Content)
		e.Content = nextImg
		e.Materialized = true
		e.remote = false
		e.size = *req.Size
		mutated = true
	}
	if req.Mtime != nil && !mutated {
		e.mtime = *req.Mtime
		w.set(node.rel, e)
	}
	if mutated {
		w.uploadMu.Lock()
		err := g.putOverlay(ctx, w, node.rel, e)
		w.uploadMu.Unlock()
		if err != nil {
			return inofs.Attr{}, err
		}
		if req.Mtime != nil {
			e, _ = w.lookup(node.rel)
			e.mtime = *req.Mtime
			w.set(node.rel, e)
		}
		e, _ = w.lookup(node.rel)
		releaseGate()
		g.emitEvent(inofs.CacheEvent{Kind: inofs.EventAttrChanged, Ino: ino})
		g.scheduleGitStateCheckpoint(node.viewPath)
	}
	return g.overlayAttr(ino, w, e), nil
}

func (g *FS) ReadDir(ctx context.Context, ino uint64) ([]inofs.DirEntry, error) {
	if !g.hasWorkspaces.Load() && !IsGitIno(ino) {
		if g.localRoot != "" {
			if dirPath, ok := g.dirPathOf(ino); ok {
				if g.maybeDiscoverForMiss(ctx, dirPath, dirPath, true) && g.hasWorkspaces.Load() {
					goto workspaceAware
				}
			}
		}
		entries, err := g.BaseFS.ReadDir(ctx, ino)
		if err == nil && len(entries) > 0 {
			if dirPath, ok := g.dirPathOf(ino); ok {
				for _, e := range entries {
					if e.Kind == inofs.KindDir && e.Name != "." && e.Name != ".." {
						g.recordDirPath(e.Ino, joinViewPath(dirPath, e.Name))
					}
				}
			}
		}
		return entries, err
	}

workspaceAware:
	dirPath, hasDirPath := g.dirPathOf(ino)
	if !hasDirPath {
		if IsGitIno(ino) {
			return nil, inofs.ErrNotFound
		}
		return g.BaseFS.ReadDir(ctx, ino)
	}

	w, rel, inWS := g.workspaceFor(dirPath)
	if !inWS && g.maybeDiscoverForMiss(ctx, dirPath, dirPath, true) {
		w, rel, inWS = g.workspaceFor(dirPath)
	}
	if inWS {
		return g.readDirWorkspace(ctx, ino, dirPath, w, rel)
	}

	// Non-workspace directory: merge any child workspace roots or ancestor dirs.
	var entries []inofs.DirEntry
	if !IsGitIno(ino) {
		var err error
		entries, err = g.BaseFS.ReadDir(ctx, ino)
		if err != nil {
			return nil, err
		}
	}

	byName := make(map[string]inofs.DirEntry, len(entries))
	for _, e := range entries {
		childPath := joinViewPath(dirPath, e.Name)
		if e.Kind == inofs.KindDir {
			g.recordDirPath(e.Ino, childPath)
		}
		if cw, crel, ok := g.workspaceFor(childPath); ok && crel == "" {
			g.internWorkspaceNode(cw.id, "", childPath, true, e.Ino, false)
		}
		byName[e.Name] = e
	}

	for _, childName := range g.workspaceChildDirs(dirPath) {
		if _, exists := byName[childName]; exists {
			continue
		}
		childPath := joinViewPath(dirPath, childName)
		cw, crel, ok := g.workspaceFor(childPath)
		wsID := ""
		virtualAncestor := true
		mtime := gitCleanTreeDefaultMtime
		if ok && crel == "" {
			wsID = cw.id
			virtualAncestor = false
			mtime = cw.cleanTreeMtime()
		}
		childIno := g.internWorkspaceNode(wsID, "", childPath, true, 0, virtualAncestor)
		attr := g.syntheticDirAttr(childIno, mtime)
		byName[childName] = inofs.DirEntry{
			Ino:  childIno,
			Name: childName,
			Kind: inofs.KindDir,
			Attr: &attr,
		}
	}

	out := make([]inofs.DirEntry, 0, len(byName))
	for _, e := range byName {
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

func (g *FS) readDirWorkspace(ctx context.Context, dirIno uint64, dirPath string, w *workspace, prefixRel string) ([]inofs.DirEntry, error) {
	if prefixRel == "" && g.localRoot != "" && !w.isRestoreLatched() {
		_ = g.ensureWorkspaceState(ctx, w)
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}

	innerDirIno := uint64(0)
	if !IsGitIno(dirIno) {
		innerDirIno = dirIno
	} else if node, ok := g.nodeForIno(dirIno); ok && node.innerIno != 0 && !IsGitIno(node.innerIno) {
		innerDirIno = node.innerIno
	}

	out := make(map[string]inofs.DirEntry)
	if innerDirIno != 0 {
		innerEntries, err := g.BaseFS.ReadDir(ctx, innerDirIno)
		if err != nil && !errors.Is(err, inofs.ErrNotFound) {
			return nil, err
		}
		for _, e := range innerEntries {
			childPath := joinViewPath(dirPath, e.Name)
			childRel := joinRelPath(prefixRel, e.Name)
			childIno := g.internWorkspaceNode(w.id, childRel, childPath, e.Kind == inofs.KindDir, e.Ino, false)
			e.Ino = childIno
			if e.Attr != nil {
				cp := *e.Attr
				cp.Ino = childIno
				e.Attr = &cp
			}
			out[e.Name] = e
		}
	}

	deleted := make(map[string]bool)
	cleanMtime := w.cleanTreeMtime()

	type overlayRow struct {
		name  string
		rel   string
		entry overlayEntry
	}
	type treeRow struct {
		name string
		rel  string
		node client.GitTreeNode
	}
	var overlayRows []overlayRow
	var treeRows []treeRow

	w.mu.RLock()
	head := w.treeLoaded
	for rel, e := range w.overlay {
		name, ok := directChildName(prefixRel, rel)
		if !ok {
			continue
		}
		if e.Op == "whiteout" {
			delete(out, name)
			deleted[name] = true
			continue
		}
		overlayRows = append(overlayRows, overlayRow{name: name, rel: rel, entry: e})
	}
	for rel, n := range w.tree {
		name, ok := directChildName(prefixRel, rel)
		if !ok {
			continue
		}
		if deleted[name] {
			continue
		}
		treeRows = append(treeRows, treeRow{name: name, rel: rel, node: n})
	}
	w.mu.RUnlock()

	for _, row := range overlayRows {
		childPath := joinViewPath(dirPath, row.name)
		kind := kindFromOverlay(row.entry.Kind)
		childIno := g.internWorkspaceNode(w.id, row.rel, childPath, kind == inofs.KindDir, 0, false)
		attr := g.overlayAttr(childIno, w, row.entry)
		out[row.name] = inofs.DirEntry{
			Ino:  childIno,
			Name: row.name,
			Kind: kind,
			Attr: &attr,
		}
	}

	for _, row := range treeRows {
		if _, covered := out[row.name]; covered {
			continue
		}
		childPath := joinViewPath(dirPath, row.name)
		kind := kindFromOverlay(row.node.Kind)
		childIno := g.internWorkspaceNode(w.id, row.rel, childPath, kind == inofs.KindDir, 0, false)
		attr := g.treeAttr(childIno, row.node, cleanMtime)
		if row.node.SizeBytes < 0 && (row.node.Kind == "file" || row.node.Kind == "symlink") && row.node.ObjectSHA != "" {
			size := g.resolveTreeNodeSize(ctx, w, head, row.rel, row.node.ObjectSHA)
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if size >= 0 {
				attr.Size = size
				attr.Blocks = inofs.CalcBlocks(size)
				w.noteTreeSize(row.rel, row.node.ObjectSHA, size)
			}
		}
		out[row.name] = inofs.DirEntry{
			Ino:  childIno,
			Name: row.name,
			Kind: kind,
			Attr: &attr,
		}
	}

	// Merge any live uncommitted buffers created inside this directory.
	for _, sb := range g.sharedBufsForWorkspace(w.id) {
		sb.mu.Lock()
		unlinked := sb.unlinked
		hRel := sb.rel
		sb.mu.Unlock()
		if unlinked {
			continue
		}
		name, ok := directChildName(prefixRel, hRel)
		if !ok {
			continue
		}
		attr := sb.attr(ctx)
		out[name] = inofs.DirEntry{
			Ino:  attr.Ino,
			Name: name,
			Kind: attr.Kind,
			Attr: &attr,
		}
	}

	entries := make([]inofs.DirEntry, 0, len(out))
	for _, e := range out {
		entries = append(entries, e)
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name < entries[j].Name })
	return entries, nil
}

func (g *FS) ReadLink(ctx context.Context, ino uint64) (string, error) {
	if !g.hasWorkspaces.Load() && !IsGitIno(ino) {
		return g.BaseFS.ReadLink(ctx, ino)
	}
	node, ok := g.nodeForIno(ino)
	if !ok {
		if IsGitIno(ino) {
			return "", inofs.ErrNotFound
		}
		return g.BaseFS.ReadLink(ctx, ino)
	}
	if node.unlinked {
		return "", inofs.ErrNotFound
	}
	w := g.workspaceByID(node.wsID)
	if w == nil || node.rel == "" {
		if node.innerIno != 0 && !IsGitIno(node.innerIno) {
			return g.BaseFS.ReadLink(ctx, node.innerIno)
		}
		return "", inofs.ErrInvalid
	}
	if e, hit := w.lookup(node.rel); hit {
		if e.Op == "whiteout" {
			return "", inofs.ErrNotFound
		}
		if e.Kind != "symlink" {
			return "", inofs.ErrInvalid
		}
		return string(e.Content), nil
	}
	if n, head, tok := w.treeLookup(node.rel); tok {
		if n.Kind != "symlink" {
			return "", inofs.ErrInvalid
		}
		data, err := g.materializeTreeEntry(ctx, w, head, node.rel, n.ObjectSHA)
		if err != nil && !gitReadInterrupted(err) && g.localRoot != "" {
			if rerr := g.ensureWorkspaceState(ctx, w); rerr == nil {
				data, err = g.materializeTreeEntry(ctx, w, head, node.rel, n.ObjectSHA)
			}
		}
		if err == nil {
			return string(data), nil
		}
		if gitReadInterrupted(err) {
			return "", err
		}
	}
	if node.innerIno != 0 && !IsGitIno(node.innerIno) {
		return g.BaseFS.ReadLink(ctx, node.innerIno)
	}
	return "", inofs.ErrNotFound
}

func (g *FS) Create(ctx context.Context, parent uint64, name string, mode, flags uint32) (inofs.Attr, inofs.File, error) {
	if !g.hasWorkspaces.Load() && !IsGitIno(parent) {
		if g.localRoot != "" && name != "." && name != ".." {
			if parentPath, ok := g.dirPathOf(parent); ok {
				if g.maybeDiscoverForMiss(ctx, parentPath, joinViewPath(parentPath, name), true) && g.hasWorkspaces.Load() {
					goto workspaceAware
				}
			}
		}
		return g.BaseFS.Create(ctx, parent, name, mode, flags)
	}

workspaceAware:
	if err := inofs.ValidateName(name); err != nil {
		return inofs.Attr{}, nil, err
	}
	parentPath, hasParentPath := g.dirPathOf(parent)
	if !hasParentPath {
		if IsGitIno(parent) {
			return inofs.Attr{}, nil, inofs.ErrNotFound
		}
		return g.BaseFS.Create(ctx, parent, name, mode, flags)
	}
	childPath := joinViewPath(parentPath, name)
	w, rel, inWS := g.workspaceFor(childPath)
	if !inWS && g.maybeDiscoverForMiss(ctx, parentPath, childPath, true) {
		w, rel, inWS = g.workspaceFor(childPath)
	}
	if !inWS {
		if IsGitIno(parent) {
			return inofs.Attr{}, nil, inofs.ErrReadOnly
		}
		return g.BaseFS.Create(ctx, parent, name, mode, flags)
	}
	if rel == "" {
		return inofs.Attr{}, nil, inofs.ErrIsDir
	}

	for {
		existingAttr, existsErr := g.Lookup(ctx, parent, name)
		exists := existsErr == nil
		if exists {
			if flags&uint32(os.O_EXCL) != 0 {
				return inofs.Attr{}, nil, inofs.ErrExist
			}
			if existingAttr.Kind == inofs.KindDir {
				return inofs.Attr{}, nil, inofs.ErrIsDir
			}
		}

		innerIno := uint64(0)
		if exists && !IsGitIno(existingAttr.Ino) {
			innerIno = existingAttr.Ino
		}
		ino := g.internWorkspaceNode(w.id, rel, childPath, false, innerIno, false)
		h, err := g.openWorkspaceHandle(ctx, w, ino, innerIno, childPath, rel, flags|uint32(os.O_CREATE), mode, !exists, true)
		if err != nil {
			if errors.Is(err, inofs.ErrNotFound) {
				if node, ok := g.nodeForIno(ino); ok && (node.unlinked || node.rel != rel) {
					continue
				}
			}
			return inofs.Attr{}, nil, err
		}
		g.emitEvent(inofs.CacheEvent{Kind: inofs.EventEntryChanged, ParentIno: parent, Name: name, Ino: ino})
		return h.attr(ctx), h, nil
	}
}

func (g *FS) Open(ctx context.Context, ino uint64, flags uint32) (inofs.File, error) {
	if !g.hasWorkspaces.Load() && !IsGitIno(ino) {
		return g.BaseFS.Open(ctx, ino, flags)
	}
	for {
		node, ok := g.nodeForIno(ino)
		if !ok {
			if IsGitIno(ino) {
				return nil, inofs.ErrNotFound
			}
			return g.BaseFS.Open(ctx, ino, flags)
		}
		if node.unlinked {
			return nil, inofs.ErrNotFound
		}
		if node.virtualAncestor || node.rel == "" {
			if inofs.IsWriteFlags(flags) {
				return nil, inofs.ErrIsDir
			}
			return inofs.NewStatelessFile(g, ino, flags), nil
		}
		w := g.workspaceByID(node.wsID)
		if w == nil {
			if node.innerIno != 0 && !IsGitIno(node.innerIno) {
				return g.BaseFS.Open(ctx, node.innerIno, flags)
			}
			return nil, inofs.ErrNotFound
		}
		if waited, err := g.waitMutationGate(ctx, w.id, node.rel); err != nil {
			return nil, err
		} else if waited {
			continue
		}

		attr, err := g.GetAttr(ctx, ino)
		if err != nil {
			if errors.Is(err, inofs.ErrNotFound) {
				if cur, curOK := g.nodeForIno(ino); curOK && !cur.unlinked && cur.rel != node.rel {
					continue
				}
			}
			return nil, err
		}
		if attr.Kind == inofs.KindDir {
			if inofs.IsWriteFlags(flags) {
				return nil, inofs.ErrIsDir
			}
			return inofs.NewStatelessFile(g, ino, flags), nil
		}

		h, err := g.openWorkspaceHandle(ctx, w, ino, node.innerIno, node.viewPath, node.rel, flags, 0, false, false)
		if err != nil {
			return nil, err
		}
		return h, nil
	}
}

func (g *FS) Mkdir(ctx context.Context, parent uint64, name string, mode uint32) (inofs.Attr, error) {
	if !g.hasWorkspaces.Load() && !IsGitIno(parent) {
		if g.localRoot != "" && name != "." && name != ".." {
			if parentPath, ok := g.dirPathOf(parent); ok {
				if g.maybeDiscoverForMiss(ctx, parentPath, joinViewPath(parentPath, name), true) && g.hasWorkspaces.Load() {
					goto workspaceAware
				}
			}
		}
		attr, err := g.BaseFS.Mkdir(ctx, parent, name, mode)
		if err == nil && name != "." && name != ".." {
			if parentPath, ok := g.dirPathOf(parent); ok {
				g.recordDirPath(attr.Ino, joinViewPath(parentPath, name))
			}
		}
		return attr, err
	}

workspaceAware:
	if err := inofs.ValidateName(name); err != nil {
		return inofs.Attr{}, err
	}
	parentPath, hasParentPath := g.dirPathOf(parent)
	if !hasParentPath {
		if IsGitIno(parent) {
			return inofs.Attr{}, inofs.ErrNotFound
		}
		return g.BaseFS.Mkdir(ctx, parent, name, mode)
	}
	childPath := joinViewPath(parentPath, name)
	w, rel, inWS := g.workspaceFor(childPath)
	if !inWS && g.maybeDiscoverForMiss(ctx, parentPath, childPath, true) {
		w, rel, inWS = g.workspaceFor(childPath)
	}
	if !inWS {
		if IsGitIno(parent) {
			return inofs.Attr{}, inofs.ErrReadOnly
		}
		attr, err := g.BaseFS.Mkdir(ctx, parent, name, mode)
		if err == nil {
			g.recordDirPath(attr.Ino, childPath)
		}
		return attr, err
	}
	if rel == "" {
		return inofs.Attr{}, inofs.ErrExist
	}
	if _, err := g.Lookup(ctx, parent, name); err == nil {
		return inofs.Attr{}, inofs.ErrExist
	}

	perm := mode & 0o777
	if perm == 0 {
		perm = 0o755
	}
	entry := overlayEntry{
		Op:   "upsert",
		Kind: "dir",
		Mode: formatDirMode(perm),
	}
	w.uploadMu.Lock()
	err := g.putOverlay(ctx, w, rel, entry)
	w.uploadMu.Unlock()
	if err != nil {
		return inofs.Attr{}, err
	}
	ino := g.internWorkspaceNode(w.id, rel, childPath, true, 0, false)
	g.emitEvent(inofs.CacheEvent{Kind: inofs.EventEntryChanged, ParentIno: parent, Name: name, Ino: ino})
	g.scheduleGitStateCheckpoint(childPath)
	e, _ := w.lookup(rel)
	return g.overlayAttr(ino, w, e), nil
}

func (g *FS) Symlink(ctx context.Context, parent uint64, name, target string) (inofs.Attr, error) {
	if !g.hasWorkspaces.Load() && !IsGitIno(parent) {
		if g.localRoot != "" && name != "." && name != ".." {
			if parentPath, ok := g.dirPathOf(parent); ok {
				if g.maybeDiscoverForMiss(ctx, parentPath, joinViewPath(parentPath, name), true) && g.hasWorkspaces.Load() {
					goto workspaceAware
				}
			}
		}
		return g.BaseFS.Symlink(ctx, parent, name, target)
	}

workspaceAware:
	if err := inofs.ValidateName(name); err != nil {
		return inofs.Attr{}, err
	}
	if target == "" {
		return inofs.Attr{}, inofs.ErrInvalid
	}
	if len(target) > inofs.MaxPathLen {
		return inofs.Attr{}, inofs.ErrNameTooLong
	}
	parentPath, hasParentPath := g.dirPathOf(parent)
	if !hasParentPath {
		if IsGitIno(parent) {
			return inofs.Attr{}, inofs.ErrNotFound
		}
		return g.BaseFS.Symlink(ctx, parent, name, target)
	}
	childPath := joinViewPath(parentPath, name)
	w, rel, inWS := g.workspaceFor(childPath)
	if !inWS && g.maybeDiscoverForMiss(ctx, parentPath, childPath, true) {
		w, rel, inWS = g.workspaceFor(childPath)
	}
	if !inWS {
		if IsGitIno(parent) {
			return inofs.Attr{}, inofs.ErrReadOnly
		}
		return g.BaseFS.Symlink(ctx, parent, name, target)
	}
	if rel == "" {
		return inofs.Attr{}, inofs.ErrExist
	}
	if _, err := g.Lookup(ctx, parent, name); err == nil {
		return inofs.Attr{}, inofs.ErrExist
	}

	entry := overlayEntry{
		Op:           "upsert",
		Kind:         "symlink",
		Mode:         "120777",
		Content:      []byte(target),
		Materialized: true,
	}
	w.uploadMu.Lock()
	err := g.putOverlay(ctx, w, rel, entry)
	w.uploadMu.Unlock()
	if err != nil {
		return inofs.Attr{}, err
	}
	ino := g.internWorkspaceNode(w.id, rel, childPath, false, 0, false)
	g.emitEvent(inofs.CacheEvent{Kind: inofs.EventEntryChanged, ParentIno: parent, Name: name, Ino: ino})
	g.scheduleGitStateCheckpoint(childPath)
	e, _ := w.lookup(rel)
	return g.overlayAttr(ino, w, e), nil
}

func (g *FS) Link(ctx context.Context, ino, newParent uint64, newName string) (inofs.Attr, error) {
	if !g.hasWorkspaces.Load() && !IsGitIno(ino) && !IsGitIno(newParent) {
		return g.BaseFS.Link(ctx, ino, newParent, newName)
	}
	if err := inofs.ValidateName(newName); err != nil {
		return inofs.Attr{}, err
	}
	_, inoInWS := g.nodeForIno(ino)
	parentPath, hasParent := g.dirPathOf(newParent)
	dstInWS := false
	if hasParent {
		_, _, dstInWS = g.workspaceFor(joinViewPath(parentPath, newName))
	}
	if IsGitIno(ino) || IsGitIno(newParent) || inoInWS || dstInWS {
		if inoInWS != dstInWS {
			return inofs.Attr{}, inofs.ErrCrossDev
		}
		return inofs.Attr{}, inofs.ErrNoSys
	}
	return g.BaseFS.Link(ctx, ino, newParent, newName)
}

func (g *FS) Unlink(ctx context.Context, parent uint64, name string) error {
	if !g.hasWorkspaces.Load() && !IsGitIno(parent) {
		if g.localRoot != "" && name != "." && name != ".." {
			if parentPath, ok := g.dirPathOf(parent); ok {
				if g.maybeDiscoverForMiss(ctx, parentPath, joinViewPath(parentPath, name), true) && g.hasWorkspaces.Load() {
					goto workspaceAware
				}
			}
		}
		return g.BaseFS.Unlink(ctx, parent, name)
	}

workspaceAware:
	if err := inofs.ValidateName(name); err != nil {
		return err
	}
	parentPath, hasParentPath := g.dirPathOf(parent)
	if !hasParentPath {
		if IsGitIno(parent) {
			return inofs.ErrNotFound
		}
		return g.BaseFS.Unlink(ctx, parent, name)
	}
	childPath := joinViewPath(parentPath, name)
	w, rel, inWS := g.workspaceFor(childPath)
	if !inWS && g.maybeDiscoverForMiss(ctx, parentPath, childPath, true) {
		w, rel, inWS = g.workspaceFor(childPath)
	}
	if !inWS {
		if IsGitIno(parent) {
			return inofs.ErrNotFound
		}
		return g.BaseFS.Unlink(ctx, parent, name)
	}
	if rel == "" {
		return inofs.ErrIsDir
	}

	attr, err := g.Lookup(ctx, parent, name)
	if err != nil {
		return err
	}
	if attr.Kind == inofs.KindDir {
		return inofs.ErrIsDir
	}

	// Gate concurrent opens/renames/unlinks on (w.id, rel) BEFORE acquiring
	// w.uploadMu (strict lock order: mutatingPaths -> sb.commitMu -> w.uploadMu),
	// re-verify the target exists, snapshot any live open buffers so cold
	// descriptors keep the original content and metadata, then commit local
	// unlink state atomically after the remote whiteout PUT succeeds.
	releaseGate, err := g.acquireMutationGates(ctx, pendingKey(w.id, rel))
	if err != nil {
		return err
	}
	defer releaseGate()

	attr, err = g.Lookup(ctx, parent, name)
	if err != nil {
		return err
	}
	if attr.Kind == inofs.KindDir {
		return inofs.ErrIsDir
	}

	w.uploadMu.Lock()
	if err := g.snapshotLiveBufsForPath(ctx, w, rel); err != nil {
		w.uploadMu.Unlock()
		return err
	}
	committed, putErr := g.putOverlayRemoteOnly(ctx, w, rel, overlayEntry{Op: "whiteout", Kind: "file"})
	if putErr != nil {
		w.uploadMu.Unlock()
		return putErr
	}
	oldIno := g.commitUnlinkOrReplaceLocalState(ctx, w, rel, childPath, committed)
	w.uploadMu.Unlock()
	releaseGate()
	if IsGitIno(oldIno) {
		g.releaseGitLocksIfDead(oldIno)
	}
	g.emitEvent(inofs.CacheEvent{Kind: inofs.EventInodeRemoved, ParentIno: parent, Name: name, Ino: oldIno})
	g.scheduleGitStateCheckpoint(childPath)
	return nil
}

func (g *FS) Rmdir(ctx context.Context, parent uint64, name string) error {
	if !g.hasWorkspaces.Load() && !IsGitIno(parent) {
		if g.localRoot != "" && name != "." && name != ".." {
			if parentPath, ok := g.dirPathOf(parent); ok {
				if g.maybeDiscoverForMiss(ctx, parentPath, joinViewPath(parentPath, name), true) && g.hasWorkspaces.Load() {
					goto workspaceAware
				}
			}
		}
		err := g.BaseFS.Rmdir(ctx, parent, name)
		if err == nil && name != "." && name != ".." {
			if parentPath, ok := g.dirPathOf(parent); ok {
				g.removeDirPath(joinViewPath(parentPath, name))
			}
		}
		return err
	}

workspaceAware:
	if err := inofs.ValidateName(name); err != nil {
		return err
	}
	parentPath, hasParentPath := g.dirPathOf(parent)
	if !hasParentPath {
		if IsGitIno(parent) {
			return inofs.ErrNotFound
		}
		return g.BaseFS.Rmdir(ctx, parent, name)
	}
	childPath := joinViewPath(parentPath, name)
	w, rel, inWS := g.workspaceFor(childPath)
	if !inWS && g.maybeDiscoverForMiss(ctx, parentPath, childPath, true) {
		w, rel, inWS = g.workspaceFor(childPath)
	}
	if !inWS {
		if g.isWorkspaceAncestor(childPath) {
			return inofs.ErrNotEmpty
		}
		if IsGitIno(parent) {
			return inofs.ErrNotFound
		}
		err := g.BaseFS.Rmdir(ctx, parent, name)
		if err == nil {
			g.removeDirPath(childPath)
		}
		return err
	}
	if rel == "" {
		return inofs.ErrBusy
	}

	attr, err := g.Lookup(ctx, parent, name)
	if err != nil {
		return err
	}
	if attr.Kind != inofs.KindDir {
		return inofs.ErrNotDir
	}
	children, err := g.ReadDir(ctx, attr.Ino)
	if err != nil && !errors.Is(err, inofs.ErrNotFound) {
		return err
	}
	if len(children) > 0 {
		return inofs.ErrNotEmpty
	}

	w.uploadMu.Lock()
	putErr := g.putOverlay(ctx, w, rel, overlayEntry{Op: "whiteout", Kind: "dir"})
	w.uploadMu.Unlock()
	if putErr != nil {
		return putErr
	}
	oldIno := g.unlinkPathMapping(childPath)
	if IsGitIno(oldIno) {
		g.releaseGitLocksIfDead(oldIno)
	}
	g.emitEvent(inofs.CacheEvent{Kind: inofs.EventInodeRemoved, ParentIno: parent, Name: name, Ino: oldIno})
	g.scheduleGitStateCheckpoint(childPath)
	return nil
}

func (g *FS) Rename(ctx context.Context, oldParent uint64, oldName string, newParent uint64, newName string, flags uint32) error {
	if !g.hasWorkspaces.Load() && !IsGitIno(oldParent) && !IsGitIno(newParent) {
		oldParentPath, hasOld := g.dirPathOf(oldParent)
		newParentPath, hasNew := g.dirPathOf(newParent)
		if g.localRoot != "" {
			if hasOld && oldName != "." && oldName != ".." {
				if g.maybeDiscoverForMiss(ctx, oldParentPath, joinViewPath(oldParentPath, oldName), true) && g.hasWorkspaces.Load() {
					goto workspaceAware
				}
			}
			if hasNew && newName != "." && newName != ".." {
				if g.maybeDiscoverForMiss(ctx, newParentPath, joinViewPath(newParentPath, newName), true) && g.hasWorkspaces.Load() {
					goto workspaceAware
				}
			}
		}
		err := g.BaseFS.Rename(ctx, oldParent, oldName, newParent, newName, flags)
		if err == nil && hasOld && hasNew && oldName != "." && oldName != ".." && newName != "." && newName != ".." {
			g.renameDirPath(joinViewPath(oldParentPath, oldName), joinViewPath(newParentPath, newName))
		}
		return err
	}

workspaceAware:
	if err := inofs.ValidateName(oldName); err != nil {
		return err
	}
	if err := inofs.ValidateName(newName); err != nil {
		return err
	}
	if flags&^(inofs.RenameNoReplace|inofs.RenameExchange|inofs.RenameWhiteout) != 0 {
		return inofs.ErrInvalid
	}

	oldParentPath, hasOldParent := g.dirPathOf(oldParent)
	newParentPath, hasNewParent := g.dirPathOf(newParent)
	if !hasOldParent && !hasNewParent {
		if IsGitIno(oldParent) || IsGitIno(newParent) {
			return inofs.ErrNotFound
		}
		return g.BaseFS.Rename(ctx, oldParent, oldName, newParent, newName, flags)
	}

	oldPath := joinViewPath(oldParentPath, oldName)
	newPath := joinViewPath(newParentPath, newName)
	wOld, relOld, oldInWS := g.workspaceFor(oldPath)
	wNew, relNew, newInWS := g.workspaceFor(newPath)
	if !oldInWS && !newInWS {
		if (hasOldParent && g.maybeDiscoverForMiss(ctx, oldParentPath, oldPath, true)) ||
			(hasNewParent && g.maybeDiscoverForMiss(ctx, newParentPath, newPath, true)) {
			wOld, relOld, oldInWS = g.workspaceFor(oldPath)
			wNew, relNew, newInWS = g.workspaceFor(newPath)
		}
	}

	if !oldInWS && !newInWS {
		if IsGitIno(oldParent) || IsGitIno(newParent) {
			return inofs.ErrCrossDev
		}
		err := g.BaseFS.Rename(ctx, oldParent, oldName, newParent, newName, flags)
		if err == nil && hasOldParent && hasNewParent {
			g.renameDirPath(oldPath, newPath)
		}
		return err
	}
	if !oldInWS || !newInWS || wOld != wNew {
		return inofs.ErrCrossDev
	}
	if relOld == "" || relNew == "" {
		return inofs.ErrBusy
	}
	if flags&(inofs.RenameExchange|inofs.RenameWhiteout) != 0 {
		return inofs.ErrInvalid
	}
	if relOld == relNew {
		_, err := g.Lookup(ctx, oldParent, oldName)
		return err
	}

	srcAttr, err := g.Lookup(ctx, oldParent, oldName)
	if err != nil {
		return err
	}
	dstAttr, dstErr := g.Lookup(ctx, newParent, newName)
	if dstErr == nil {
		if flags&inofs.RenameNoReplace != 0 {
			return inofs.ErrExist
		}
		if srcAttr.Kind == inofs.KindDir && dstAttr.Kind != inofs.KindDir {
			return inofs.ErrNotDir
		}
		if srcAttr.Kind != inofs.KindDir && dstAttr.Kind == inofs.KindDir {
			return inofs.ErrIsDir
		}
		if dstAttr.Kind == inofs.KindDir {
			dstChildren, lerr := g.ReadDir(ctx, dstAttr.Ino)
			if lerr == nil && len(dstChildren) > 0 {
				return inofs.ErrNotEmpty
			}
		}
	} else if !errors.Is(dstErr, inofs.ErrNotFound) {
		return dstErr
	}

	// Gate BOTH source and destination paths in sorted key order before
	// collecting srcBufs so concurrent Open/WriteAt/SetAttr on src cannot race
	// into relOld while Rename is in flight, and concurrent Rename(a,b)/Rename(b,a)
	// or Rename/Unlink can never deadlock.
	releaseGates, err := g.acquireMutationGates(ctx, pendingKey(wOld.id, relOld), pendingKey(wNew.id, relNew))
	if err != nil {
		return err
	}
	defer releaseGates()

	// Flush any live uncommitted buffers for oldPath before moving the overlay
	// entry. Hold commitMu across commit -> remote PUTs -> retarget so no
	// concurrent Flush/Release on an already-open handle can upload back to
	// relOld after Rename whiteouts it.
	srcBufs := g.sharedBufsForPath(wOld.id, relOld)
	sort.Slice(srcBufs, func(i, j int) bool { return srcBufs[i].ino < srcBufs[j].ino })
	for _, sb := range srcBufs {
		sb.commitMu.Lock()
	}
	srcUnlocked := false
	unlockSrc := func() {
		if srcUnlocked {
			return
		}
		srcUnlocked = true
		for i := len(srcBufs) - 1; i >= 0; i-- {
			srcBufs[i].commitMu.Unlock()
		}
	}
	defer unlockSrc()
	for _, sb := range srcBufs {
		if err := sb.commitLocked(ctx, 0); err != nil {
			return err
		}
	}
	if err := g.drainPendingCommitFor(ctx, wOld.id, relOld); err != nil {
		return err
	}

	// Re-lookup source and destination under both gates in case an earlier
	// mutation changed either path while we waited.
	srcAttr, err = g.Lookup(ctx, oldParent, oldName)
	if err != nil {
		return err
	}
	dstAttr, dstErr = g.Lookup(ctx, newParent, newName)
	if dstErr == nil {
		if flags&inofs.RenameNoReplace != 0 {
			return inofs.ErrExist
		}
		if srcAttr.Kind == inofs.KindDir && dstAttr.Kind != inofs.KindDir {
			return inofs.ErrNotDir
		}
		if srcAttr.Kind != inofs.KindDir && dstAttr.Kind == inofs.KindDir {
			return inofs.ErrIsDir
		}
		if dstAttr.Kind == inofs.KindDir {
			dstChildren, lerr := g.ReadDir(ctx, dstAttr.Ino)
			if lerr == nil && len(dstChildren) > 0 {
				return inofs.ErrNotEmpty
			}
		}
	} else if !errors.Is(dstErr, inofs.ErrNotFound) {
		return dstErr
	}

	entry, whiteoutKind, err := g.prepareRenameOverlayEntry(ctx, wOld, relOld, oldPath, srcAttr)
	if err != nil {
		return err
	}

	wOld.uploadMu.Lock()
	// Snapshot any live open buffers on the replaced destination BEFORE
	// mutating remote or local overlay state so cold descriptors retain the
	// original content and metadata (and any snapshot failure aborts cleanly).
	if err := g.snapshotLiveBufsForPath(ctx, wNew, relNew); err != nil {
		wOld.uploadMu.Unlock()
		return err
	}
	rollbackDst, hasRollbackDst, err := g.captureRollbackOverlayEntry(
		ctx, wNew, relNew, newPath, dstAttr, dstErr, whiteoutKind,
	)
	if err != nil {
		wOld.uploadMu.Unlock()
		return err
	}

	// Step 1: persist destination entry remotely without mutating local state
	// or bumping latestPendingGen yet.
	committedNew, err := g.putOverlayRemoteOnly(ctx, wNew, relNew, entry)
	if err != nil {
		wOld.uploadMu.Unlock()
		return err
	}

	// Step 2: persist source whiteout remotely BEFORE mutating any local state.
	// An error from PutGitOverlayEntry does not prove the whiteout was rejected
	// (e.g. a lost/truncated response or JSON decode failure after commit).
	// Probe remote relOld before deciding whether to finish the rename or roll
	// back relNew so we never destroy the only remaining remote copy of src.
	whiteoutEntry := overlayEntry{Op: "whiteout", Kind: whiteoutKind}
	committedOld, err := g.putOverlayRemoteOnly(ctx, wOld, relOld, whiteoutEntry)
	if err != nil {
		probeCtx, probeCancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		remoteSrc, probeErr := g.cl.GetGitOverlayEntry(probeCtx, wOld.id, relOld)
		probeCancel()
		if probeErr == nil && remoteSrc != nil && remoteSrc.Op == "whiteout" {
			// Step 2 actually committed on the server before the response
			// failed. Finalize local rename state instead of rolling back dst.
			committedOld = whiteoutEntry
			if !remoteSrc.UpdatedAt.IsZero() {
				committedOld.mtime = remoteSrc.UpdatedAt
			} else {
				committedOld.mtime = time.Now()
			}
		} else {
			sourceConfirmedIntact := (probeErr == nil && remoteSrc != nil && remoteSrc.Op != "whiteout") ||
				(probeErr != nil && client.IsNotFound(probeErr))
			if sourceConfirmedIntact && hasRollbackDst {
				rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
				_, rbErr := g.putOverlayRemoteOnly(rollbackCtx, wNew, relNew, rollbackDst)
				cancel()
				if rbErr != nil && !g.hasPendingCommit(wNew.id, relNew) {
					g.enqueueWritebackCommit(wNew, relNew, newPath, dstAttr.Ino, rollbackDst)
				}
			}
			wOld.uploadMu.Unlock()
			return err
		}
	}

	// Both remote PUTs succeeded; finalize local destination replacement and
	// source retargeting/whiteout atomically.
	replacedIno := g.commitUnlinkOrReplaceLocalState(ctx, wNew, relNew, newPath, committedNew)
	movedIno, r2 := g.commitRenameFinishLocalState(
		wOld, relOld, relNew, oldPath, newPath, srcAttr.Kind == inofs.KindDir, committedOld,
	)
	if replacedIno == 0 {
		replacedIno = r2
	}
	wOld.uploadMu.Unlock()
	unlockSrc()
	releaseGates()
	for _, sb := range srcBufs {
		g.maybeEvictSharedBuf(sb)
	}
	if IsGitIno(replacedIno) {
		g.releaseGitLocksIfDead(replacedIno)
	}
	g.emitEvent(inofs.CacheEvent{Kind: inofs.EventEntryChanged, ParentIno: oldParent, Name: oldName, Ino: movedIno})
	g.emitEvent(inofs.CacheEvent{Kind: inofs.EventEntryChanged, ParentIno: newParent, Name: newName, Ino: movedIno})
	if replacedIno != 0 {
		g.emitEvent(inofs.CacheEvent{Kind: inofs.EventInodeRemoved, ParentIno: newParent, Name: newName, Ino: replacedIno})
	}
	g.scheduleGitStateCheckpoint(oldPath)
	g.scheduleGitStateCheckpoint(newPath)
	return nil
}

func (g *FS) ReadAt(ctx context.Context, ino uint64, off int64, dst []byte) (int, error) {
	if !g.hasWorkspaces.Load() && !IsGitIno(ino) {
		return g.BaseFS.ReadAt(ctx, ino, off, dst)
	}
	if off < 0 {
		return 0, inofs.ErrInvalid
	}
	if len(dst) == 0 {
		return 0, nil
	}
	if sb := g.sharedBufOrUnlinkedForIno(ino); sb != nil {
		return sb.readAt(ctx, off, dst)
	}
	node, ok := g.nodeForIno(ino)
	if !ok {
		if IsGitIno(ino) {
			return 0, inofs.ErrNotFound
		}
		return g.BaseFS.ReadAt(ctx, ino, off, dst)
	}
	if node.unlinked {
		return 0, inofs.ErrNotFound
	}
	if node.virtualAncestor || node.rel == "" {
		return 0, inofs.ErrIsDir
	}
	w := g.workspaceByID(node.wsID)
	if w == nil {
		if node.innerIno != 0 && !IsGitIno(node.innerIno) {
			return g.BaseFS.ReadAt(ctx, node.innerIno, off, dst)
		}
		return 0, inofs.ErrNotFound
	}

	if e, hit := w.lookup(node.rel); hit {
		if e.Op == "whiteout" {
			return 0, inofs.ErrNotFound
		}
		if e.Kind == "dir" {
			return 0, inofs.ErrIsDir
		}
		if !e.remote {
			if off >= int64(len(e.Content)) {
				return 0, nil
			}
			return copy(dst, e.Content[off:]), nil
		}
		if node.innerIno != 0 && !IsGitIno(node.innerIno) {
			return g.BaseFS.ReadAt(ctx, node.innerIno, off, dst)
		}
		return g.readRemoteStream(ctx, node.viewPath, off, dst)
	}

	if n, head, tok := w.treeLookup(node.rel); tok {
		if n.Kind == "dir" {
			return 0, inofs.ErrIsDir
		}
		if n.Kind == "file" && n.ObjectSHA != "" {
			data, err := g.materializeTreeEntry(ctx, w, head, node.rel, n.ObjectSHA)
			if err != nil && !gitReadInterrupted(err) && g.localRoot != "" {
				if rerr := g.ensureWorkspaceState(ctx, w); rerr == nil {
					data, err = g.materializeTreeEntry(ctx, w, head, node.rel, n.ObjectSHA)
				}
			}
			if err == nil {
				w.noteTreeSize(node.rel, n.ObjectSHA, int64(len(data)))
				if off >= int64(len(data)) {
					return 0, nil
				}
				return copy(dst, data[off:]), nil
			}
			if gitReadInterrupted(err) {
				return 0, err
			}
		}
	}

	if node.innerIno != 0 && !IsGitIno(node.innerIno) {
		return g.BaseFS.ReadAt(ctx, node.innerIno, off, dst)
	}
	return g.readRemoteStream(ctx, node.viewPath, off, dst)
}

func (g *FS) WriteAt(ctx context.Context, ino uint64, off int64, data []byte) (int, error) {
	if !g.hasWorkspaces.Load() && !IsGitIno(ino) {
		return g.BaseFS.WriteAt(ctx, ino, off, data)
	}
	if off < 0 {
		return 0, inofs.ErrInvalid
	}

	var (
		node        *gitNode
		w           *workspace
		releaseGate func()
	)
	for {
		if sb := g.sharedBufOrUnlinkedForIno(ino); sb != nil {
			return sb.inodeWriteAt(ctx, off, data)
		}
		var ok bool
		node, ok = g.nodeForIno(ino)
		if !ok {
			if IsGitIno(ino) {
				return 0, inofs.ErrNotFound
			}
			return g.BaseFS.WriteAt(ctx, ino, off, data)
		}
		if node.unlinked {
			return 0, inofs.ErrNotFound
		}
		if node.virtualAncestor || node.rel == "" {
			return 0, inofs.ErrIsDir
		}
		w = g.workspaceByID(node.wsID)
		if w == nil {
			if node.innerIno != 0 && !IsGitIno(node.innerIno) {
				return g.BaseFS.WriteAt(ctx, node.innerIno, off, data)
			}
			return 0, inofs.ErrNotFound
		}

		rel := node.rel
		var err error
		releaseGate, err = g.acquireMutationGates(ctx, pendingKey(w.id, rel))
		if err != nil {
			return 0, err
		}
		if sb := g.sharedBufOrUnlinkedForIno(ino); sb != nil {
			releaseGate()
			return sb.inodeWriteAt(ctx, off, data)
		}
		curNode, curOK := g.nodeForIno(ino)
		if !curOK || curNode.unlinked || curNode.wsID != w.id || curNode.rel != rel {
			releaseGate()
			continue
		}
		node = curNode
		break
	}
	defer releaseGate()

	var cur overlayEntry
	if e, hit := w.lookup(node.rel); hit && e.Op == "upsert" && e.Materialized {
		cur = e
	} else {
		mat, merr := g.materializeEntryForMutation(ctx, w, node)
		if merr != nil {
			return 0, merr
		}
		cur = mat
	}
	if cur.Kind == "dir" {
		return 0, inofs.ErrIsDir
	}
	img := mergeAt(cur.Content, off, data)
	mode := cur.Mode
	if mode == "" {
		mode = "100644"
	}
	entry := overlayEntry{
		Op:           "upsert",
		Kind:         "file",
		Content:      img,
		Mode:         mode,
		Materialized: true,
		mtime:        time.Now(),
	}
	if g.syncPolicy == "writeback" {
		g.enqueueWritebackCommit(w, node.rel, node.viewPath, ino, entry)
		return len(data), nil
	}
	w.uploadMu.Lock()
	err := g.putOverlay(ctx, w, node.rel, entry)
	w.uploadMu.Unlock()
	if err != nil {
		return 0, err
	}
	releaseGate()
	g.emitEvent(inofs.CacheEvent{Kind: inofs.EventDataChanged, Ino: ino})
	g.scheduleGitStateCheckpoint(node.viewPath)
	return len(data), nil
}

func (g *FS) Flush(ctx context.Context, ino uint64) error {
	if !g.hasWorkspaces.Load() && !IsGitIno(ino) {
		return g.BaseFS.Flush(ctx, ino)
	}
	if sb := g.sharedBufOrUnlinkedForIno(ino); sb != nil {
		if sb.isUnlinked() {
			return nil
		}
		if g.syncPolicy == "writeback" {
			return sb.enqueueWriteback(ctx)
		}
		return sb.commit(ctx)
	}
	if node, ok := g.nodeForIno(ino); ok {
		if g.syncPolicy != "writeback" {
			return g.drainPendingCommitFor(ctx, node.wsID, node.rel)
		}
		return nil
	}
	if IsGitIno(ino) {
		return nil
	}
	return g.BaseFS.Flush(ctx, ino)
}

func (g *FS) Fsync(ctx context.Context, ino uint64, dataSync bool) error {
	if !g.hasWorkspaces.Load() && !IsGitIno(ino) {
		return g.BaseFS.Fsync(ctx, ino, dataSync)
	}
	for {
		if sb := g.sharedBufOrUnlinkedForIno(ino); sb != nil {
			if sb.isUnlinked() {
				return nil
			}
			if err := sb.commit(ctx); err != nil {
				return err
			}
			return g.drainPendingCommitFor(ctx, sb.w.id, sb.currentRel())
		}
		node, ok := g.nodeForIno(ino)
		if !ok {
			if IsGitIno(ino) {
				return nil
			}
			return g.BaseFS.Fsync(ctx, ino, dataSync)
		}
		if waited, err := g.waitMutationGate(ctx, node.wsID, node.rel); err != nil {
			return err
		} else if waited {
			continue
		}
		return g.drainPendingCommitFor(ctx, node.wsID, node.rel)
	}
}

func (g *FS) FsyncDir(ctx context.Context, ino uint64) error {
	if !g.hasWorkspaces.Load() && !IsGitIno(ino) {
		return g.BaseFS.FsyncDir(ctx, ino)
	}
	if IsGitIno(ino) {
		return nil
	}
	return g.BaseFS.FsyncDir(ctx, ino)
}

func (g *FS) Fallocate(ctx context.Context, ino uint64, off, length int64, mode uint32) error {
	if !g.hasWorkspaces.Load() && !IsGitIno(ino) {
		return inofs.ForwardFallocate(ctx, g.Inner, ino, off, length, mode)
	}
	if _, ok := g.nodeForIno(ino); ok || IsGitIno(ino) {
		return inofs.ForwardFallocate(ctx, struct{ inofs.Filesystem }{g}, ino, off, length, mode)
	}
	return inofs.ForwardFallocate(ctx, g.Inner, ino, off, length, mode)
}

/* Overlay Persistence and Helpers */

func (g *FS) putOverlayRemoteOnly(ctx context.Context, w *workspace, rel string, e overlayEntry) (overlayEntry, error) {
	if len(e.Content) > 0 {
		e.Content = append([]byte(nil), e.Content...)
	}
	_, err := g.cl.PutGitOverlayEntry(ctx, w.id, client.GitOverlayEntryRequest{
		Path:    rel,
		Op:      e.Op,
		Kind:    e.Kind,
		Mode:    e.Mode,
		Content: e.Content,
	})
	if err != nil {
		return overlayEntry{}, mapClientError(err)
	}
	e.mtime = time.Now()
	return e, nil
}

func (g *FS) putOverlay(ctx context.Context, w *workspace, rel string, e overlayEntry) error {
	preGen := g.currentPendingGen(w.id, rel)
	committed, err := g.putOverlayRemoteOnly(ctx, w, rel, e)
	if err != nil {
		return err
	}
	g.commitOverlayIfUnchanged(w, rel, preGen, committed)
	return nil
}

func (g *FS) materializeRemoteOverlayEntry(
	ctx context.Context,
	viewPath string,
	ino uint64,
	e overlayEntry,
) (overlayEntry, error) {
	if !e.remote || e.Op != "upsert" || e.Kind == "dir" || e.size <= 0 || len(e.Content) > 0 {
		return e, nil
	}
	data := make([]byte, e.size)
	var innerIno uint64
	if node, ok := g.nodeForIno(ino); ok && node.innerIno != 0 && !IsGitIno(node.innerIno) {
		innerIno = node.innerIno
	}
	total := 0
	for total < len(data) {
		var (
			n   int
			err error
		)
		if innerIno != 0 {
			n, err = g.BaseFS.ReadAt(ctx, innerIno, int64(total), data[total:])
		} else {
			n, err = g.readRemoteStream(ctx, viewPath, int64(total), data[total:])
		}
		if err != nil {
			return overlayEntry{}, err
		}
		if n == 0 {
			break
		}
		total += n
	}
	e.Content = data[:total]
	e.remote = false
	e.Materialized = true
	e.size = int64(total)
	return e, nil
}

func (g *FS) captureRollbackOverlayEntry(
	ctx context.Context,
	wNew *workspace,
	relNew, newPath string,
	dstAttr inofs.Attr,
	dstErr error,
	fallbackWhiteoutKind string,
) (overlayEntry, bool, error) {
	if prev, hit := wNew.lookup(relNew); hit {
		if prev.Op == "upsert" && prev.remote {
			mat, err := g.materializeRemoteOverlayEntry(ctx, newPath, dstAttr.Ino, prev)
			if err != nil {
				return overlayEntry{}, false, err
			}
			return mat, true, nil
		}
		return prev, true, nil
	}
	if dstErr == nil {
		if dstAttr.Kind == inofs.KindDir {
			return overlayEntry{
				Op:   "upsert",
				Kind: "dir",
				Mode: formatDirMode(dstAttr.Mode),
			}, true, nil
		}
		prev, _, err := g.prepareRenameOverlayEntry(ctx, wNew, relNew, newPath, dstAttr)
		if err != nil {
			return overlayEntry{}, false, err
		}
		return prev, true, nil
	}
	return overlayEntry{Op: "whiteout", Kind: fallbackWhiteoutKind}, true, nil
}

func (g *FS) prepareRenameOverlayEntry(ctx context.Context, w *workspace, relOld, viewPath string, srcAttr inofs.Attr) (overlayEntry, string, error) {
	if srcAttr.Kind == inofs.KindDir {
		if w.hasEntriesUnder(relOld + "/") {
			return overlayEntry{}, "", inofs.ErrCrossDev
		}
		if e, hit := w.lookup(relOld); hit && e.Op == "upsert" {
			return e, "dir", nil
		}
		return overlayEntry{}, "", inofs.ErrCrossDev
	}

	if e, hit := w.lookup(relOld); hit {
		if e.Op == "whiteout" {
			return overlayEntry{}, "", inofs.ErrNotFound
		}
		if e.remote {
			mat, err := g.materializeRemoteOverlayEntry(ctx, viewPath, srcAttr.Ino, e)
			if err != nil {
				return overlayEntry{}, "", err
			}
			e = mat
		}
		return e, e.Kind, nil
	}

	if n, head, tok := w.treeLookup(relOld); tok && (n.Kind == "file" || n.Kind == "symlink") && n.ObjectSHA != "" {
		data, merr := g.materializeTreeEntry(ctx, w, head, relOld, n.ObjectSHA)
		if merr != nil && !gitReadInterrupted(merr) && g.localRoot != "" {
			if rerr := g.ensureWorkspaceState(ctx, w); rerr == nil {
				data, merr = g.materializeTreeEntry(ctx, w, head, relOld, n.ObjectSHA)
			}
		}
		if merr != nil {
			if gitReadInterrupted(merr) {
				return overlayEntry{}, "", merr
			}
		} else {
			mode := strings.TrimSpace(n.Mode)
			if mode == "" {
				if n.Kind == "symlink" {
					mode = "120777"
				} else {
					mode = "100644"
				}
			}
			return overlayEntry{
				Op:           "upsert",
				Kind:         n.Kind,
				Content:      data,
				Mode:         mode,
				Materialized: true,
			}, n.Kind, nil
		}
	}

	// Base content from Inner: read and re-upsert in overlay.
	node, ok := g.nodeForIno(srcAttr.Ino)
	if !ok {
		return overlayEntry{}, "", inofs.ErrNotFound
	}
	mat, err := g.materializeEntryForMutation(ctx, w, node)
	if err != nil {
		return overlayEntry{}, "", err
	}
	return mat, mat.Kind, nil
}

func (g *FS) materializeEntryForMutation(ctx context.Context, w *workspace, node *gitNode) (overlayEntry, error) {
	if e, hit := w.lookup(node.rel); hit && e.Op == "upsert" && e.Materialized {
		return e, nil
	}
	if n, head, tok := w.treeLookup(node.rel); tok {
		if n.Kind == "dir" {
			mode := strings.TrimSpace(n.Mode)
			if mode == "" {
				mode = "40755"
			}
			return overlayEntry{Op: "upsert", Kind: "dir", Mode: mode}, nil
		}
		if n.ObjectSHA != "" {
			data, err := g.materializeTreeEntry(ctx, w, head, node.rel, n.ObjectSHA)
			if err != nil && !gitReadInterrupted(err) && g.localRoot != "" {
				if rerr := g.ensureWorkspaceState(ctx, w); rerr == nil {
					data, err = g.materializeTreeEntry(ctx, w, head, node.rel, n.ObjectSHA)
				}
			}
			if err != nil {
				return overlayEntry{}, err
			}
			mode := strings.TrimSpace(n.Mode)
			if mode == "" {
				if n.Kind == "symlink" {
					mode = "120777"
				} else {
					mode = "100644"
				}
			}
			return overlayEntry{
				Op:           "upsert",
				Kind:         n.Kind,
				Mode:         mode,
				Content:      data,
				Materialized: true,
			}, nil
		}
	}
	if node.innerIno != 0 && !IsGitIno(node.innerIno) {
		attr, err := g.BaseFS.GetAttr(ctx, node.innerIno)
		if err != nil {
			return overlayEntry{}, err
		}
		if attr.Kind == inofs.KindDir {
			return overlayEntry{Op: "upsert", Kind: "dir", Mode: formatDirMode(attr.Mode)}, nil
		}
		if attr.Kind == inofs.KindSymlink {
			target, err := g.BaseFS.ReadLink(ctx, node.innerIno)
			if err != nil {
				return overlayEntry{}, err
			}
			return overlayEntry{
				Op:           "upsert",
				Kind:         "symlink",
				Mode:         "120777",
				Content:      []byte(target),
				Materialized: true,
			}, nil
		}
		data := make([]byte, attr.Size)
		total := 0
		for total < len(data) {
			n, rerr := g.BaseFS.ReadAt(ctx, node.innerIno, int64(total), data[total:])
			if rerr != nil {
				return overlayEntry{}, rerr
			}
			if n == 0 {
				break
			}
			total += n
		}
		return overlayEntry{
			Op:           "upsert",
			Kind:         "file",
			Mode:         formatFileMode(attr.Mode),
			Content:      data[:total],
			Materialized: true,
		}, nil
	}
	return overlayEntry{}, inofs.ErrNotFound
}

func (g *FS) readRemoteStream(ctx context.Context, viewPath string, off int64, dst []byte) (int, error) {
	rc, err := g.cl.ReadStreamRange(ctx, g.remotePathOf(viewPath), off, int64(len(dst)))
	if err != nil {
		return 0, mapClientError(err)
	}
	defer func() { _ = rc.Close() }()
	n, rerr := io.ReadFull(rc, dst)
	if errors.Is(rerr, io.EOF) || errors.Is(rerr, io.ErrUnexpectedEOF) {
		return n, nil
	}
	return n, rerr
}

func (g *FS) overlayAttr(ino uint64, w *workspace, e overlayEntry) inofs.Attr {
	kind := kindFromOverlay(e.Kind)
	mode := parseMode(e.Mode)
	if mode == 0 {
		mode = defaultPermForKind(kind)
	}
	size := int64(len(e.Content))
	if e.remote {
		size = e.size
	}
	mtime := e.mtime
	if mtime.IsZero() {
		mtime = w.cleanTreeMtime()
	}
	nlink := uint32(1)
	if kind == inofs.KindDir {
		nlink = 2
	}
	return inofs.Attr{
		Ino:      ino,
		Kind:     kind,
		Size:     size,
		Blocks:   inofs.CalcBlocks(size),
		Mode:     mode,
		Nlink:    nlink,
		UID:      *g.cfg.DefaultUID,
		GID:      *g.cfg.DefaultGID,
		Atime:    mtime,
		Mtime:    mtime,
		Ctime:    mtime,
		Revision: 1,
	}
}

func (g *FS) syntheticDirAttr(ino uint64, mtime time.Time) inofs.Attr {
	if mtime.IsZero() {
		mtime = gitCleanTreeDefaultMtime
	}
	return inofs.Attr{
		Ino:      ino,
		Kind:     inofs.KindDir,
		Mode:     0o755,
		Nlink:    2,
		UID:      *g.cfg.DefaultUID,
		GID:      *g.cfg.DefaultGID,
		Atime:    mtime,
		Mtime:    mtime,
		Ctime:    mtime,
		Revision: 1,
		Virtual:  true,
	}
}

func directChildName(prefixRel, rel string) (string, bool) {
	if rel == "" {
		return "", false
	}
	rest := rel
	if prefixRel != "" {
		if !strings.HasPrefix(rel, prefixRel+"/") {
			return "", false
		}
		rest = rel[len(prefixRel)+1:]
	}
	if rest == "" || strings.Contains(rest, "/") {
		return "", false
	}
	return rest, true
}

func joinRelPath(prefixRel, name string) string {
	if prefixRel == "" {
		return name
	}
	return prefixRel + "/" + name
}

func mergeAt(old []byte, off int64, data []byte) []byte {
	end := off + int64(len(data))
	if end <= int64(len(old)) {
		out := append([]byte(nil), old...)
		copy(out[off:], data)
		return out
	}
	out := make([]byte, end)
	copy(out, old)
	copy(out[off:], data)
	return out
}

func mapClientError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	if client.IsNotFound(err) {
		return fmt.Errorf("%w: %v", inofs.ErrNotFound, err)
	}
	var se *client.StatusError
	if errors.As(err, &se) {
		switch se.StatusCode {
		case http.StatusNotFound:
			return fmt.Errorf("%w: %v", inofs.ErrNotFound, err)
		case http.StatusUnauthorized, http.StatusForbidden:
			return fmt.Errorf("%w: %v", inofs.ErrAccess, err)
		case http.StatusConflict:
			return fmt.Errorf("%w: %v", inofs.ErrExist, err)
		case http.StatusBadRequest:
			return fmt.Errorf("%w: %v", inofs.ErrInvalid, err)
		case http.StatusRequestEntityTooLarge:
			return fmt.Errorf("%w: %v", inofs.ErrTooBig, err)
		case http.StatusInsufficientStorage:
			return fmt.Errorf("%w: %v", inofs.ErrNoSpace, err)
		}
	}
	return err
}

/* Optional Interface Implementations */

func (g *FS) GetXattr(ctx context.Context, ino uint64, name string) ([]byte, error) {
	if !IsGitIno(ino) {
		if g.hasWorkspaces.Load() {
			if node, ok := g.nodeForIno(ino); ok && node.unlinked {
				return nil, inofs.ErrNotFound
			}
		}
		if xfs, ok := inofs.As[inofs.XattrFS](g.Inner); ok {
			return xfs.GetXattr(ctx, ino, name)
		}
	}
	if _, err := g.GetAttr(ctx, ino); err != nil {
		return nil, err
	}
	if name == "" {
		return nil, inofs.ErrInvalid
	}
	return nil, inofs.ErrNoAttr
}

func (g *FS) SetXattr(ctx context.Context, ino uint64, name string, value []byte, flags uint32) error {
	if !IsGitIno(ino) {
		if g.hasWorkspaces.Load() {
			if node, ok := g.nodeForIno(ino); ok && node.unlinked {
				return inofs.ErrNotFound
			}
		}
		if xfs, ok := inofs.As[inofs.XattrFS](g.Inner); ok {
			return xfs.SetXattr(ctx, ino, name, value, flags)
		}
	}
	if _, err := g.GetAttr(ctx, ino); err != nil {
		return err
	}
	if name == "" {
		return inofs.ErrInvalid
	}
	return inofs.ErrNotSup
}

func (g *FS) ListXattr(ctx context.Context, ino uint64) ([]string, error) {
	if !IsGitIno(ino) {
		if g.hasWorkspaces.Load() {
			if node, ok := g.nodeForIno(ino); ok && node.unlinked {
				return nil, inofs.ErrNotFound
			}
		}
		if xfs, ok := inofs.As[inofs.XattrFS](g.Inner); ok {
			return xfs.ListXattr(ctx, ino)
		}
	}
	if _, err := g.GetAttr(ctx, ino); err != nil {
		return nil, err
	}
	return nil, nil
}

func (g *FS) RemoveXattr(ctx context.Context, ino uint64, name string) error {
	if !IsGitIno(ino) {
		if g.hasWorkspaces.Load() {
			if node, ok := g.nodeForIno(ino); ok && node.unlinked {
				return inofs.ErrNotFound
			}
		}
		if xfs, ok := inofs.As[inofs.XattrFS](g.Inner); ok {
			return xfs.RemoveXattr(ctx, ino, name)
		}
	}
	if _, err := g.GetAttr(ctx, ino); err != nil {
		return err
	}
	if name == "" {
		return inofs.ErrInvalid
	}
	return inofs.ErrNoAttr
}

func (g *FS) Mknod(ctx context.Context, parent uint64, name string, mode uint32, rdev uint32) (inofs.Attr, error) {
	if !g.hasWorkspaces.Load() && !IsGitIno(parent) {
		if g.localRoot != "" && name != "." && name != ".." {
			if parentPath, ok := g.dirPathOf(parent); ok {
				if g.maybeDiscoverForMiss(ctx, parentPath, joinViewPath(parentPath, name), true) && g.hasWorkspaces.Load() {
					goto workspaceAware
				}
			}
		}
		return g.forwardMknod(ctx, parent, name, mode, rdev)
	}

workspaceAware:
	if err := inofs.ValidateName(name); err != nil {
		return inofs.Attr{}, err
	}
	parentPath, hasParentPath := g.dirPathOf(parent)
	inWS := false
	if hasParentPath {
		childPath := joinViewPath(parentPath, name)
		_, _, inWS = g.workspaceFor(childPath)
		if !inWS && g.maybeDiscoverForMiss(ctx, parentPath, childPath, true) {
			_, _, inWS = g.workspaceFor(childPath)
		}
	}
	if IsGitIno(parent) || inWS {
		if inofs.KindFromMode(mode) == inofs.KindRegular {
			attr, f, err := g.Create(ctx, parent, name, mode&0o7777, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
			if err != nil {
				return inofs.Attr{}, err
			}
			if rerr := f.Release(ctx); rerr != nil {
				return inofs.Attr{}, rerr
			}
			return attr, nil
		}
		if IsGitIno(parent) && !hasParentPath {
			return inofs.Attr{}, inofs.ErrNotFound
		}
		return inofs.Attr{}, inofs.ErrNotSup
	}
	return g.forwardMknod(ctx, parent, name, mode, rdev)
}

func (g *FS) forwardMknod(ctx context.Context, parent uint64, name string, mode uint32, rdev uint32) (inofs.Attr, error) {
	if g.Inner == nil {
		return inofs.Attr{}, inofs.ErrNoSys
	}
	if sfs, ok := inofs.As[inofs.SpecialFS](g.Inner); ok {
		return sfs.Mknod(ctx, parent, name, mode, rdev)
	}
	if inofs.KindFromMode(mode) == inofs.KindRegular {
		attr, f, err := g.Inner.Create(ctx, parent, name, mode&0o7777, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if err != nil {
			return inofs.Attr{}, err
		}
		_ = f.Release(ctx)
		return attr, nil
	}
	return inofs.Attr{}, inofs.ErrNoSys
}

func (g *FS) hasOpenHandleForIno(ino uint64) bool {
	found := false
	g.openHandles.Range(func(_, v any) bool {
		if vIno, ok := v.(uint64); ok && vIno == ino {
			found = true
			return false
		}
		return true
	})
	return found
}

func (g *FS) isGitInoAlive(ino uint64) bool {
	node, ok := g.nodeForIno(ino)
	if !ok {
		return false
	}
	if !node.unlinked {
		return true
	}
	return g.hasOpenHandleForIno(ino)
}

func (g *FS) GetLk(ctx context.Context, ino uint64, lk inofs.FileLock) (inofs.FileLock, bool, error) {
	lfs, ok := inofs.As[inofs.LockFS](g.Inner)
	if !ok {
		return inofs.FileLock{}, false, inofs.ErrNoSys
	}
	if IsGitIno(ino) && !g.isGitInoAlive(ino) {
		return inofs.FileLock{}, false, inofs.ErrNotFound
	}
	return lfs.GetLk(ctx, ino, lk)
}

func (g *FS) SetLk(ctx context.Context, ino uint64, lk inofs.FileLock, blocking bool) error {
	lfs, ok := inofs.As[inofs.LockFS](g.Inner)
	if !ok {
		return inofs.ErrNoSys
	}
	if !IsGitIno(ino) {
		return lfs.SetLk(ctx, ino, lk, blocking)
	}
	owner := lk.EffectiveOwner()
	if lk.Type == inofs.LockUnlock {
		err := lfs.SetLk(ctx, ino, lk, blocking)
		if err == nil && lk.Start == 0 && lk.End == math.MaxUint64 {
			g.lockOwnersMu.Lock()
			if owners := g.gitLockOwners[ino]; owners != nil {
				delete(owners, owner)
				if len(owners) == 0 {
					delete(g.gitLockOwners, ino)
				}
			}
			g.lockOwnersMu.Unlock()
		}
		return err
	}
	if !g.isGitInoAlive(ino) {
		return inofs.ErrNotFound
	}
	if err := lfs.SetLk(ctx, ino, lk, blocking); err != nil {
		return err
	}
	g.lockOwnersMu.Lock()
	if !g.isGitInoAlive(ino) {
		g.lockOwnersMu.Unlock()
		_ = lfs.SetLk(context.Background(), ino, inofs.FileLock{
			Start: 0,
			End:   math.MaxUint64,
			Type:  inofs.LockUnlock,
			Owner: owner,
		}, false)
		return inofs.ErrNotFound
	}
	if g.gitLockOwners == nil {
		g.gitLockOwners = make(map[uint64]map[uint64]struct{})
	}
	owners := g.gitLockOwners[ino]
	if owners == nil {
		owners = make(map[uint64]struct{}, 1)
		g.gitLockOwners[ino] = owners
	}
	owners[owner] = struct{}{}
	g.lockOwnersMu.Unlock()
	return nil
}

func (g *FS) releaseGitLocksIfDead(ino uint64) {
	g.lockOwnersMu.Lock()
	if g.isGitInoAlive(ino) {
		g.lockOwnersMu.Unlock()
		return
	}
	owners := g.gitLockOwners[ino]
	delete(g.gitLockOwners, ino)
	g.lockOwnersMu.Unlock()
	if len(owners) == 0 || g.Inner == nil {
		return
	}
	lfs, ok := inofs.As[inofs.LockFS](g.Inner)
	if !ok {
		return
	}
	for owner := range owners {
		_ = lfs.SetLk(context.Background(), ino, inofs.FileLock{
			Start: 0,
			End:   math.MaxUint64,
			Type:  inofs.LockUnlock,
			Owner: owner,
		}, false)
	}
}

func (g *FS) releaseAllGitLocks() {
	g.lockOwnersMu.Lock()
	all := g.gitLockOwners
	g.gitLockOwners = make(map[uint64]map[uint64]struct{})
	g.lockOwnersMu.Unlock()
	if len(all) == 0 || g.Inner == nil {
		return
	}
	lfs, ok := inofs.As[inofs.LockFS](g.Inner)
	if !ok {
		return
	}
	for ino, owners := range all {
		for owner := range owners {
			_ = lfs.SetLk(context.Background(), ino, inofs.FileLock{
				Start: 0,
				End:   math.MaxUint64,
				Type:  inofs.LockUnlock,
				Owner: owner,
			}, false)
		}
	}
}

func (g *FS) Access(ctx context.Context, ino uint64, mask uint32) error {
	if !IsGitIno(ino) {
		return inofs.ForwardAccess(ctx, g.Inner, ino, mask)
	}
	attr, err := g.GetAttr(ctx, ino)
	if err != nil {
		return err
	}
	caller, ok := inofs.CallerFrom(ctx)
	if !ok {
		return nil
	}
	return inofs.CheckAccess(attr, caller, mask, g.cfg.DefaultUID, g.cfg.DefaultGID, nil)
}

func (g *FS) Lseek(ctx context.Context, ino uint64, offset int64, whence int) (int64, error) {
	if offset < 0 || (whence != inofs.SeekData && whence != inofs.SeekHole) {
		return 0, inofs.ErrInvalid
	}
	if !g.hasWorkspaces.Load() && !IsGitIno(ino) {
		return inofs.ForwardLseek(ctx, g.Inner, ino, offset, whence)
	}
	if IsGitIno(ino) {
		attr, err := g.GetAttr(ctx, ino)
		if err != nil {
			return 0, err
		}
		if attr.Kind == inofs.KindDir {
			return 0, inofs.ErrIsDir
		}
		if offset >= attr.Size {
			return 0, inofs.ErrNXIO
		}
		if whence == inofs.SeekData {
			return offset, nil
		}
		return attr.Size, nil
	}
	return inofs.ForwardLseek(ctx, g.Inner, ino, offset, whence)
}

func (g *FS) CopyFileRange(ctx context.Context, srcIno uint64, srcOff int64, dstIno uint64, dstOff int64, length int64) (int64, error) {
	if srcOff < 0 || dstOff < 0 || length < 0 {
		return 0, inofs.ErrInvalid
	}
	if length == 0 {
		return 0, nil
	}
	if !g.hasWorkspaces.Load() && !IsGitIno(srcIno) && !IsGitIno(dstIno) {
		return inofs.ForwardCopyFileRange(ctx, g.Inner, srcIno, srcOff, dstIno, dstOff, length)
	}
	if !IsGitIno(srcIno) && !IsGitIno(dstIno) {
		_, srcInWS := g.nodeForIno(srcIno)
		_, dstInWS := g.nodeForIno(dstIno)
		if !srcInWS && !dstInWS {
			return inofs.ForwardCopyFileRange(ctx, g.Inner, srcIno, srcOff, dstIno, dstOff, length)
		}
	}
	return inofs.CopyFileRangeFallback(ctx, g, srcIno, srcOff, dstIno, dstOff, length)
}

func (g *FS) ReadDirPage(ctx context.Context, ino uint64, cursor string, limit int) (inofs.DirPage, error) {
	if !g.hasWorkspaces.Load() && !IsGitIno(ino) {
		if g.localRoot != "" {
			if dirPath, ok := g.dirPathOf(ino); ok {
				if g.maybeDiscoverForMiss(ctx, dirPath, dirPath, true) && g.hasWorkspaces.Load() {
					goto workspaceAware
				}
			}
		}
		if g.Inner != nil {
			if ds, ok := g.Inner.(inofs.DirStreamFS); ok {
				page, err := ds.ReadDirPage(ctx, ino, cursor, limit)
				if err == nil && len(page.Entries) > 0 {
					if dirPath, ok := g.dirPathOf(ino); ok {
						for _, e := range page.Entries {
							if e.Kind == inofs.KindDir && e.Name != "." && e.Name != ".." {
								g.recordDirPath(e.Ino, joinViewPath(dirPath, e.Name))
							}
						}
					}
				}
				return page, err
			}
		}
	}

workspaceAware:
	entries, err := g.ReadDir(ctx, ino)
	if err != nil {
		return inofs.DirPage{}, err
	}
	return inofs.PaginateDirEntries(entries, cursor, limit)
}
