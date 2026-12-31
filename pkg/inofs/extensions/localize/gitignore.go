package localize

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"
	"syscall"

	"github.com/mem9-ai/drive9/pkg/inofs"
	"github.com/mem9-ai/drive9/pkg/pathutil"
)

/* Gitignore Oracle Over Inner inofs.Filesystem */

const (
	maxRepoRootCache   = 4096
	maxIgnoreSetCache  = 1024
	maxIgnoreFileCache = 2048
	maxIgnoreFileInos  = 2048
	maxIgnoreFileBytes = 1 << 20
)

type ignoreRule struct {
	negated     bool
	dirOnly     bool
	anchored    bool
	anyPrefix   bool
	exactRe     *regexp.Regexp
	prefixRe    *regexp.Regexp
	anyPrefixRe *regexp.Regexp
	baseRe      *regexp.Regexp
}

type ignoreLayer struct {
	dir      string
	anchored []ignoreRule
	anyDepth []ignoreRule
}

type ignoreRuleset struct {
	layers []ignoreLayer
	fp     string
}

type cachedIgnoreFile struct {
	exists bool
	body   string
}

// gitIgnoreCheck reports whether repository ignore rules cover viewPath and
// whether a repository could be consulted at all. Ignore files are read through
// Inner (inofs.Filesystem via Lookup + ReadAt) walking directory ancestors,
// with a local-overlay fallback for .git and .git/info/exclude when .git is
// routed locally.
func (l *FS) gitIgnoreCheck(ctx context.Context, viewPath string, dirHint bool) (confirmed, verified bool) {
	dir := viewPath
	if !dirHint && !strings.HasSuffix(viewPath, "/") {
		dir = pathutil.DirOf(viewPath)
	}
	dir = strings.TrimSuffix(dir, "/")
	if dir == "" {
		dir = "/"
	}
	root, ok := l.repoRoot(ctx, dir)
	if !ok {
		return false, false
	}
	set := l.loadIgnoreRules(ctx, root, dir)
	if set == nil {
		return false, false
	}
	rel := strings.TrimPrefix(strings.TrimPrefix(viewPath, root), "/")
	rel = strings.TrimSuffix(rel, "/")
	if rel == "" {
		return false, true
	}
	isDir := dirHint || strings.HasSuffix(viewPath, "/")

	// Check each ancestor directory component first: in Git, once a parent
	// directory is ignored, all of its descendants are ignored too.
	parts := strings.Split(rel, "/")
	for i := 1; i < len(parts); i++ {
		ancestorRel := strings.Join(parts[:i], "/")
		if evalIgnoreRules(set, root, ancestorRel, true) {
			return true, true
		}
	}
	return evalIgnoreRules(set, root, rel, isDir), true
}

func evalIgnoreRules(set *ignoreRuleset, root, rel string, isDir bool) bool {
	decision := false
	for _, layer := range set.layers {
		lrel := strings.TrimPrefix(strings.TrimPrefix(layer.dir, root), "/")
		lrel = strings.Trim(lrel, "/")
		layerRel := rel
		if lrel != "" {
			if !strings.HasPrefix(rel, lrel+"/") {
				continue
			}
			layerRel = strings.TrimPrefix(rel, lrel+"/")
		}
		for _, r := range layer.anchored {
			if r.matches(layerRel, isDir) {
				decision = !r.negated
			}
		}
		for _, r := range layer.anyDepth {
			if r.matches(layerRel, isDir) {
				decision = !r.negated
			}
		}
	}
	return decision
}

func (l *FS) loadIgnoreRules(ctx context.Context, root, dir string) *ignoreRuleset {
	var dirs []string
	for cur := dir; ; cur = pathutil.DirOf(cur) {
		dirs = append(dirs, cur)
		if cur == root || cur == "/" || cur == "" {
			break
		}
	}
	for i, j := 0, len(dirs)-1; i < j; i, j = i+1, j-1 {
		dirs[i], dirs[j] = dirs[j], dirs[i]
	}

	var sources []string
	bodies := make([]string, 0, len(dirs)+1)
	excludePath := joinDir(joinDir(root, ".git"), "info/exclude")
	if body, ok := l.readIgnoreFile(ctx, excludePath, true); ok {
		sources = append(sources, "exclude:"+body)
		bodies = append(bodies, body)
	} else {
		bodies = append(bodies, "")
	}
	for _, d := range dirs {
		igPath := joinDir(d, ".gitignore")
		body, ok := l.readIgnoreFile(ctx, igPath, false)
		if !ok {
			body = ""
		}
		sources = append(sources, d+":"+body)
		bodies = append(bodies, body)
	}
	if ctx.Err() != nil && inofs.RouteQueryFrom(ctx) != nil {
		return nil
	}
	fp := fmt.Sprintf("%s|%v", root, sources)

	l.ignoreMu.Lock()
	cached, ok := l.ignoreSets[fp]
	l.ignoreMu.Unlock()
	if ok {
		return cached
	}

	set := &ignoreRuleset{fp: fp}
	set.layers = append(set.layers, parseIgnoreRules(root, bodies[0]))
	for i, d := range dirs {
		if bodies[i+1] != "" || d == dir {
			set.layers = append(set.layers, parseIgnoreRules(d, bodies[i+1]))
		}
	}

	l.ignoreMu.Lock()
	if len(l.ignoreSets) >= maxIgnoreSetCache {
		clear(l.ignoreSets)
	}
	l.ignoreSets[fp] = set
	l.ignoreMu.Unlock()
	return set
}

func (l *FS) repoRoot(ctx context.Context, dir string) (string, bool) {
	l.ignoreMu.Lock()
	root, ok := l.repoRoots[dir]
	l.ignoreMu.Unlock()
	if ok {
		return root, root != ""
	}
	cacheable := true
	for cur := dir; ; cur = pathutil.DirOf(cur) {
		marker, err := l.hasGitMarker(ctx, cur)
		if err != nil {
			cacheable = false
			if reject := inofs.RouteQueryFrom(ctx); reject != nil {
				reject(err)
			}
		}
		if ctx.Err() != nil && inofs.RouteQueryFrom(ctx) != nil {
			return "", false
		}
		if marker {
			root = cur
			break
		}
		if cur == "/" || cur == "" {
			break
		}
	}
	if cacheable {
		l.ignoreMu.Lock()
		if len(l.repoRoots) >= maxRepoRootCache {
			clear(l.repoRoots)
		}
		l.repoRoots[dir] = root
		l.ignoreMu.Unlock()
	}
	return root, root != ""
}

// A missing component or a non-directory ancestor confirms absence.
func ignoreLookupError(err error) error {
	if errors.Is(err, inofs.ErrNotFound) || errors.Is(err, inofs.ErrNotDir) ||
		errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) {
		return nil
	}
	return err
}

func (l *FS) lookupIgnoreEntry(ctx context.Context, dir, name string) (inofs.Attr, error) {
	ino, err := l.lookupRemoteDir(ctx, dir)
	if err != nil {
		return inofs.Attr{}, err
	}
	return l.Inner.Lookup(ctx, ino, name)
}

func (l *FS) hasGitMarker(ctx context.Context, dir string) (bool, error) {
	_, err := l.lookupIgnoreEntry(ctx, dir, ".git")
	if err == nil {
		return true, nil
	}
	if l.overlay != nil {
		if _, localErr := l.overlay.Lstat(joinDir(dir, ".git")); localErr == nil {
			return true, nil
		} else if cause := ignoreLookupError(localErr); cause != nil {
			return false, cause
		}
	}
	return false, ignoreLookupError(err)
}

// resolveRemoteDir resolves a canonical directory viewPath to its remote
// directory inode using dirCache and walking missing segments via Inner.Lookup.
func (l *FS) resolveRemoteDir(ctx context.Context, dirPath string) (uint64, bool) {
	ino, err := l.lookupRemoteDir(ctx, dirPath)
	return ino, err == nil
}

func (l *FS) lookupRemoteDir(ctx context.Context, dirPath string) (uint64, error) {
	if l.Inner == nil {
		return 0, inofs.ErrNotFound
	}
	if dirPath == "" || dirPath == "/" {
		return inofs.RootIno, nil
	}
	if ino, ok := l.dirs.inoOf(dirPath); ok {
		return ino, nil
	}
	// Walk upward until we hit a cached remote ancestor (at worst "/").
	var tail []string
	cur := dirPath
	curIno := inofs.RootIno
	for cur != "/" && cur != "" {
		if ino, ok := l.dirs.inoOf(cur); ok {
			curIno = ino
			break
		}
		parent, base := pathutil.SplitParent(cur)
		tail = append(tail, base)
		cur = parent
	}
	for i := len(tail) - 1; i >= 0; i-- {
		seg := tail[i]
		attr, err := l.Inner.Lookup(ctx, curIno, seg)
		if err != nil {
			return 0, err
		}
		if attr.Kind != inofs.KindDir {
			return 0, inofs.ErrNotDir
		}
		cur = joinDir(cur, seg)
		curIno = attr.Ino
		l.dirs.record(curIno, cur)
	}
	return curIno, nil
}

func (l *FS) readIgnoreFile(ctx context.Context, viewPath string, allowOverlayFallback bool) (string, bool) {
	l.ignoreMu.Lock()
	cached, ok := l.ignoreFiles[viewPath]
	l.ignoreMu.Unlock()
	if ok {
		return cached.body, cached.exists
	}

	body, exists, err := l.fetchInnerIgnoreFile(ctx, viewPath)
	if ctx.Err() != nil && inofs.RouteQueryFrom(ctx) != nil {
		return "", false
	}
	if !exists && allowOverlayFallback && l.overlay != nil {
		abs, localErr := l.overlay.abs(viewPath)
		if localErr == nil {
			var data []byte
			data, localErr = os.ReadFile(abs)
			if localErr == nil {
				body, exists = string(data[:min(len(data), maxIgnoreFileBytes)]), true
			}
		}
		if err == nil {
			err = ignoreLookupError(localErr)
		}
	}
	// Ordinary operations keep their best-effort result, but retries must read again.
	if err != nil {
		if reject := inofs.RouteQueryFrom(ctx); reject != nil {
			reject(err)
		}
		return body, exists
	}

	l.ignoreMu.Lock()
	if len(l.ignoreFiles) >= maxIgnoreFileCache {
		clear(l.ignoreFiles)
	}
	l.ignoreFiles[viewPath] = cachedIgnoreFile{exists: exists, body: body}
	l.ignoreMu.Unlock()
	return body, exists
}

func (l *FS) fetchInnerIgnoreFile(ctx context.Context, viewPath string) (string, bool, error) {
	parent, base := pathutil.SplitParent(viewPath)
	attr, err := l.lookupIgnoreEntry(ctx, parent, base)
	if err != nil || attr.Kind != inofs.KindRegular {
		return "", false, ignoreLookupError(err)
	}
	l.trackIgnoreFileIno(attr.Ino, viewPath)
	if attr.Size <= 0 {
		return "", true, nil
	}
	limit := attr.Size
	if limit > maxIgnoreFileBytes {
		limit = maxIgnoreFileBytes
	}
	buf := make([]byte, limit)
	var off int64
	for off < limit {
		n, rerr := l.Inner.ReadAt(ctx, attr.Ino, off, buf[off:])
		if n > 0 {
			off += int64(n)
		}
		if errors.Is(rerr, inofs.ErrNotFound) {
			return "", false, rerr
		}
		if rerr != nil && !errors.Is(rerr, io.EOF) {
			return string(buf[:off]), true, rerr
		}
		if off < limit && (n == 0 || rerr != nil) {
			return string(buf[:off]), true, io.ErrUnexpectedEOF
		}
	}
	return string(buf), true, nil
}

/* Gitignore Cache Tracking and Invalidation */

func isGitIgnoreFileName(viewPath string) bool {
	base := pathutil.BaseName(viewPath)
	if base == ".gitignore" {
		return true
	}
	return strings.HasSuffix(viewPath, "/.git/info/exclude")
}

func isGitMarkerOrIgnoreName(name string) bool {
	return name == ".gitignore" || name == ".git" || name == "exclude"
}

func (l *FS) trackIgnoreFileIno(ino uint64, viewPath string) {
	if IsLocalIno(ino) || !isGitIgnoreFileName(viewPath) {
		return
	}
	l.ignoreMu.Lock()
	if len(l.ignoreFileInos) >= maxIgnoreFileInos {
		clear(l.ignoreFileInos)
	}
	l.ignoreFileInos[ino] = viewPath
	l.ignoreMu.Unlock()
}

func (l *FS) isTrackedIgnoreFileIno(ino uint64) bool {
	if IsLocalIno(ino) {
		return false
	}
	l.ignoreMu.Lock()
	_, ok := l.ignoreFileInos[ino]
	l.ignoreMu.Unlock()
	return ok
}

func (l *FS) invalidateIfGitIgnoreIno(ino uint64) {
	if IsLocalIno(ino) {
		return
	}
	l.ignoreMu.Lock()
	viewPath, ok := l.ignoreFileInos[ino]
	if ok {
		delete(l.ignoreFiles, viewPath)
		clear(l.ignoreSets)
	}
	l.ignoreMu.Unlock()
}

func (l *FS) invalidateGitIgnoreForPath(viewPath string, maybeDir bool) {
	base := pathutil.BaseName(viewPath)
	if !maybeDir && !isGitMarkerOrIgnoreName(base) && !strings.Contains(viewPath, "/.git/") {
		return
	}
	l.ignoreMu.Lock()
	if base == ".git" || maybeDir {
		clear(l.repoRoots)
	}
	if maybeDir {
		clear(l.ignoreFiles)
		prefix := strings.TrimSuffix(viewPath, "/") + "/"
		for ino, p := range l.ignoreFileInos {
			if p == viewPath || strings.HasPrefix(p, prefix) {
				delete(l.ignoreFileInos, ino)
			}
		}
	} else {
		delete(l.ignoreFiles, viewPath)
		for ino, p := range l.ignoreFileInos {
			if p == viewPath {
				delete(l.ignoreFileInos, ino)
			}
		}
	}
	clear(l.ignoreSets)
	l.ignoreMu.Unlock()
}

func (l *FS) invalidateGitIgnoreAll() {
	l.ignoreMu.Lock()
	clear(l.repoRoots)
	clear(l.ignoreFiles)
	clear(l.ignoreSets)
	clear(l.ignoreFileInos)
	l.ignoreMu.Unlock()
}

func (l *FS) onInnerEvent(ev inofs.CacheEvent) {
	switch ev.Kind {
	case inofs.EventResetAll:
		l.invalidateGitIgnoreAll()
	case inofs.EventDataChanged, inofs.EventAttrChanged:
		l.invalidateIfGitIgnoreIno(ev.Ino)
	case inofs.EventEntryChanged, inofs.EventDirChanged, inofs.EventInodeRemoved:
		if ev.Name == "" || isGitMarkerOrIgnoreName(ev.Name) {
			l.invalidateGitIgnoreAll()
		} else {
			l.invalidateIfGitIgnoreIno(ev.Ino)
		}
	}
}

/* Ignore Rule Parsing and Matching */

func (r ignoreRule) matches(rel string, isDir bool) bool {
	if r.dirOnly && !isDir {
		return false
	}
	if r.anchored {
		return (r.exactRe != nil && r.exactRe.MatchString(rel)) ||
			(r.prefixRe != nil && r.prefixRe.MatchString(rel))
	}
	if r.anyPrefix {
		return r.anyPrefixRe != nil && r.anyPrefixRe.MatchString(rel)
	}
	base := rel
	if i := strings.LastIndexByte(rel, '/'); i >= 0 {
		base = rel[i+1:]
	}
	return r.baseRe != nil && r.baseRe.MatchString(base)
}

func ignoreRuleRegex(body string) string {
	var b strings.Builder
	for i := 0; i < len(body); i++ {
		switch c := body[i]; c {
		case '*':
			if i+1 < len(body) && body[i+1] == '*' {
				b.WriteString(`.*`)
				i++
			} else {
				b.WriteString(`[^/]*`)
			}
		case '?':
			b.WriteString(`[^/]`)
		case '.', '(', ')', '+', '|', '^', '$', '[', ']', '{', '}', '\\':
			b.WriteByte('\\')
			b.WriteByte(c)
		default:
			b.WriteByte(c)
		}
	}
	return b.String()
}

func parseIgnoreRules(dir, body string) ignoreLayer {
	layer := ignoreLayer{dir: dir}
	for _, raw := range strings.Split(body, "\n") {
		line := strings.TrimRight(raw, "\r")
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		r := ignoreRule{}
		if strings.HasPrefix(line, "!") {
			r.negated = true
			line = line[1:]
		}
		if line == "" {
			continue
		}
		if strings.HasSuffix(line, "/") {
			r.dirOnly = true
			line = strings.TrimSuffix(line, "/")
		}
		if line == "" {
			continue
		}
		pat := line
		if strings.HasPrefix(pat, "**/") {
			pat = pat[3:]
			r.anyPrefix = true
		} else if strings.Contains(pat, "/") {
			r.anchored = true
			pat = strings.TrimPrefix(pat, "/")
		}
		segRe := ignoreRuleRegex(pat)
		switch {
		case r.anchored:
			r.exactRe, _ = regexp.Compile(`^` + segRe + `$`)
			r.prefixRe, _ = regexp.Compile(`^` + segRe + `(/.*)?$`)
			layer.anchored = append(layer.anchored, r)
		case r.anyPrefix:
			r.anyPrefixRe, _ = regexp.Compile(`(^|.*/)` + segRe + `$`)
			layer.anyDepth = append(layer.anyDepth, r)
		default:
			r.baseRe, _ = regexp.Compile(`^` + segRe + `$`)
			layer.anyDepth = append(layer.anyDepth, r)
		}
	}
	return layer
}

func joinDir(dir, name string) string {
	if dir == "/" || dir == "" {
		return "/" + name
	}
	return strings.TrimSuffix(dir, "/") + "/" + name
}
