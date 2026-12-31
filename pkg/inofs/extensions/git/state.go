package git

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"go.uber.org/zap"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/gitcache"
	"github.com/mem9-ai/drive9/pkg/gitworktree"
	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* Local Git State Checkpointing and Atomic Restore */

var errGitStateNotReady = errors.New("git state checkpoint not available yet")

func newGitCommandContext(ctx context.Context, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, "git", args...)
	configureGitCommandGroup(cmd)
	return cmd
}

func gitCommandOutputNoLazy(ctx context.Context, args ...string) ([]byte, error) {
	cmd := newGitCommandContext(ctx, args...)
	setGitNoLazyEnv(cmd)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg != "" {
			return nil, fmt.Errorf("git %s: %w: %s", strings.Join(args, " "), err, msg)
		}
		return nil, fmt.Errorf("git %s: %w", strings.Join(args, " "), err)
	}
	return out, nil
}

func setGitNoLazyEnv(cmd *exec.Cmd) {
	cmd.Env = append(os.Environ(), "GIT_NO_LAZY_FETCH=1", "GIT_TERMINAL_PROMPT=0")
}

func isMissingGitObjectError(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "missing") ||
		strings.Contains(msg, "Not a valid object name") ||
		strings.Contains(msg, "could not get object info") ||
		strings.Contains(msg, "bad object")
}

func isGitObjectID(s string) bool {
	if len(s) != 40 && len(s) != 64 {
		return false
	}
	for _, r := range s {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') && (r < 'A' || r > 'F') {
			return false
		}
	}
	return true
}

func mapKeys(m map[string]struct{}) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	return keys
}

func mergeObjectSets(sets ...map[string]struct{}) map[string]struct{} {
	out := make(map[string]struct{})
	for _, set := range sets {
		for oid := range set {
			out[oid] = struct{}{}
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func packGitObjects(ctx context.Context, gitDir string, objects map[string]struct{}) ([]byte, error) {
	if len(objects) == 0 {
		return nil, nil
	}
	ids := mapKeys(objects)
	sort.Strings(ids)
	cmd := newGitCommandContext(ctx, "--git-dir", gitDir, "pack-objects", "--stdout")
	setGitNoLazyEnv(cmd)
	cmd.Stdin = strings.NewReader(strings.Join(ids, "\n") + "\n")
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg != "" {
			return nil, fmt.Errorf("git pack-objects: %w: %s", err, msg)
		}
		return nil, fmt.Errorf("git pack-objects: %w", err)
	}
	return stdout.Bytes(), nil
}

func gitObjectTypeNoLazy(ctx context.Context, gitDir, oid string) (string, bool, error) {
	out, err := gitCommandOutputNoLazy(ctx, "--git-dir", gitDir, "cat-file", "-t", oid)
	if err != nil {
		if isMissingGitObjectError(err) {
			return "", false, nil
		}
		return "", false, err
	}
	return strings.ToLower(strings.TrimSpace(string(out))), true, nil
}

func gitCommitTreeAndParentsNoLazy(ctx context.Context, gitDir, oid string) (string, []string, error) {
	out, err := gitCommandOutputNoLazy(ctx, "--git-dir", gitDir, "show", "-s", "--format=%T%n%P", oid)
	if err != nil {
		return "", nil, err
	}
	lines := strings.Split(strings.TrimSpace(string(out)), "\n")
	if len(lines) == 0 {
		return "", nil, nil
	}
	tree := strings.ToLower(strings.TrimSpace(lines[0]))
	var parents []string
	if len(lines) > 1 {
		for _, p := range strings.Fields(lines[1]) {
			parents = append(parents, strings.ToLower(p))
		}
	}
	return tree, parents, nil
}

func gitTagTargetNoLazy(ctx context.Context, gitDir, oid string) (string, error) {
	out, err := gitCommandOutputNoLazy(ctx, "--git-dir", gitDir, "rev-parse", oid+"^{commit}")
	if err != nil {
		return "", nil
	}
	return strings.ToLower(strings.TrimSpace(string(out))), nil
}

func collectLocalRefTips(ctx context.Context, gitDir string) ([]string, error) {
	seen := make(map[string]struct{})
	add := func(raw string) {
		fields := strings.Fields(raw)
		if len(fields) == 0 {
			return
		}
		oid := strings.ToLower(strings.TrimSpace(fields[0]))
		if !isGitObjectID(oid) {
			return
		}
		seen[oid] = struct{}{}
	}
	if head, err := gitCommandOutputNoLazy(ctx, "--git-dir", gitDir, "rev-parse", "--verify", "HEAD"); err == nil {
		add(string(head))
	} else if !isMissingGitObjectError(err) {
		return nil, err
	}
	if out, err := gitCommandOutputNoLazy(ctx, "--git-dir", gitDir, "for-each-ref", "--format=%(objectname)", "refs/heads", "refs/stash"); err != nil {
		if !isMissingGitObjectError(err) {
			return nil, err
		}
	} else {
		for _, line := range strings.Split(string(out), "\n") {
			add(line)
		}
	}
	tips := mapKeys(seen)
	sort.Strings(tips)
	return tips, nil
}

func collectLocalCommitObjects(ctx context.Context, gitDir, baseCommit, tip string, objects, seenCommits, seenTrees, baseObjects map[string]struct{}) (bool, error) {
	tip = strings.ToLower(strings.TrimSpace(tip))
	if !isGitObjectID(tip) || tip == baseCommit {
		return false, nil
	}
	stack := []string{tip}
	for len(stack) > 0 {
		oid := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if oid == "" || oid == baseCommit {
			continue
		}
		if _, inBase := baseObjects[oid]; inBase {
			continue
		}
		if _, ok := seenCommits[oid]; ok {
			continue
		}
		typ, ok, err := gitObjectTypeNoLazy(ctx, gitDir, oid)
		if err != nil {
			return false, err
		}
		if !ok {
			continue
		}
		switch typ {
		case "commit":
			seenCommits[oid] = struct{}{}
			objects[oid] = struct{}{}
			tree, parents, err := gitCommitTreeAndParentsNoLazy(ctx, gitDir, oid)
			if err != nil {
				return false, err
			}
			if tree != "" {
				if oversize, err := collectTreeObjectsNoLazy(ctx, gitDir, tree, "", objects, seenTrees, baseObjects); err != nil || oversize {
					return oversize, err
				}
			}
			for _, parent := range parents {
				parent = strings.ToLower(strings.TrimSpace(parent))
				if parent != "" && parent != baseCommit {
					stack = append(stack, parent)
				}
			}
		case "tag":
			target, err := gitTagTargetNoLazy(ctx, gitDir, oid)
			if err != nil {
				return false, err
			}
			if target != "" && target != baseCommit {
				stack = append(stack, target)
			}
		}
	}
	return false, nil
}

func collectTreeObjectsNoLazy(ctx context.Context, gitDir, treeOID, relDir string, objects, seenTrees, excludeObjects map[string]struct{}) (bool, error) {
	treeOID = strings.ToLower(strings.TrimSpace(treeOID))
	if !isGitObjectID(treeOID) {
		return false, nil
	}
	if _, ok := seenTrees[treeOID]; ok {
		return false, nil
	}
	seenTrees[treeOID] = struct{}{}
	if _, excluded := excludeObjects[treeOID]; !excluded {
		objects[treeOID] = struct{}{}
	}

	out, err := gitCommandOutputNoLazy(ctx, "--git-dir", gitDir, "ls-tree", "-z", treeOID)
	if err != nil {
		return false, err
	}
	for _, rec := range bytes.Split(out, []byte{0}) {
		if len(rec) == 0 {
			continue
		}
		sp := bytes.IndexByte(rec, ' ')
		if sp < 0 {
			continue
		}
		tab := bytes.IndexByte(rec, '\t')
		if tab < 0 {
			continue
		}
		meta := strings.Fields(string(rec[sp:tab]))
		if len(meta) < 2 {
			continue
		}
		kind, oid := meta[0], strings.ToLower(meta[1])
		name := string(rec[tab+1:])
		switch kind {
		case "tree":
			sub := name
			if relDir != "" {
				sub = relDir + "/" + name
			}
			if oversize, err := collectTreeObjectsNoLazy(ctx, gitDir, oid, sub, objects, seenTrees, excludeObjects); err != nil || oversize {
				return oversize, err
			}
		case "blob":
			if _, excluded := excludeObjects[oid]; !excluded {
				objects[oid] = struct{}{}
			}
		}
	}
	return false, nil
}

func collectBaseCommitObjectsNoLazy(ctx context.Context, gitDir, baseCommit string) (baseObjects, baseTrees map[string]struct{}, err error) {
	baseCommit = strings.ToLower(strings.TrimSpace(baseCommit))
	if !isGitObjectID(baseCommit) {
		return nil, nil, nil
	}
	treeOut, err := gitCommandOutputNoLazy(ctx, "--git-dir", gitDir, "rev-parse", "--verify", baseCommit+"^{tree}")
	if err != nil {
		if isMissingGitObjectError(err) {
			return nil, nil, nil
		}
		return nil, nil, err
	}
	root := strings.TrimSpace(string(treeOut))
	out, err := gitCommandOutputNoLazy(ctx, "--git-dir", gitDir, "ls-tree", "-r", "-t", "-z", root)
	if err != nil {
		return nil, nil, err
	}
	baseObjects = map[string]struct{}{baseCommit: {}, root: {}}
	baseTrees = map[string]struct{}{root: {}}
	for _, rec := range bytes.Split(out, []byte{0}) {
		meta, _, ok := bytes.Cut(rec, []byte{'\t'})
		fields := bytes.Fields(meta)
		if !ok || len(fields) != 3 {
			continue
		}
		oid := string(fields[2])
		switch string(fields[1]) {
		case "tree":
			baseTrees[oid] = struct{}{}
			baseObjects[oid] = struct{}{}
		case "blob":
			baseObjects[oid] = struct{}{}
		}
	}
	return baseObjects, baseTrees, nil
}

type gitObjectInfo struct {
	typ  string
	size int64
}

func gitObjectInfoBatch(ctx context.Context, gitDir string, ids []string) (map[string]gitObjectInfo, error) {
	out := make(map[string]gitObjectInfo, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	cmd := newGitCommandContext(ctx, "--git-dir", gitDir, "cat-file", "--batch-check=%(objectname) %(objecttype) %(objectsize)", "--buffer")
	setGitNoLazyEnv(cmd)
	cmd.Stdin = strings.NewReader(strings.Join(ids, "\n") + "\n")
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg != "" {
			return nil, fmt.Errorf("git cat-file --batch-check: %w: %s", err, msg)
		}
		return nil, fmt.Errorf("git cat-file --batch-check: %w", err)
	}
	for _, line := range strings.Split(stdout.String(), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 3 {
			continue
		}
		var size int64
		_, _ = fmt.Sscanf(fields[2], "%d", &size)
		out[strings.ToLower(fields[0])] = gitObjectInfo{typ: fields[1], size: size}
	}
	return out, nil
}

func (g *FS) buildLocalGitObjectPack(ctx context.Context, gitDir, baseCommit string, tips []string) (pack []byte, complete bool, err error) {
	baseObjects, baseTrees, err := collectBaseCommitObjectsNoLazy(ctx, gitDir, baseCommit)
	if err != nil {
		return nil, false, err
	}
	refObjects, refsOversize, err := collectLocalRefObjectSet(ctx, gitDir, baseCommit, tips, baseObjects, baseTrees)
	if err != nil {
		return nil, false, err
	}
	if refsOversize {
		refObjects = nil
	}
	stagedObjects, err := collectStagedObjectSet(ctx, gitDir, baseObjects)
	if err != nil {
		return nil, false, err
	}
	fits := func(p []byte) bool { return int64(len(p)) <= gitLocalObjectMaxPackByte }
	if !refsOversize {
		if pack, err = packGitObjects(ctx, gitDir, mergeObjectSets(refObjects, stagedObjects)); err != nil {
			return nil, false, err
		}
		if fits(pack) {
			return pack, true, nil
		}
	}
	refsCovered := false
	if !refsOversize {
		if pack, err = packGitObjects(ctx, gitDir, refObjects); err != nil {
			return nil, false, err
		}
		refsCovered = fits(pack)
	}
	stagedCovered := len(stagedObjects) == 0
	if !stagedCovered {
		stagedPack, serr := packGitObjects(ctx, gitDir, stagedObjects)
		if serr != nil {
			return nil, false, serr
		}
		stagedCovered = fits(stagedPack)
		if refsCovered {
			return pack, false, nil
		}
		pack = stagedPack
	}
	if !fits(pack) {
		pack = nil
	}
	return pack, refsCovered && stagedCovered, nil
}

func collectLocalRefObjectSet(ctx context.Context, gitDir, baseCommit string, tips []string, baseObjects, baseTrees map[string]struct{}) (map[string]struct{}, bool, error) {
	if len(tips) == 0 {
		return nil, false, nil
	}
	objects := make(map[string]struct{})
	seenCommits := make(map[string]struct{})
	seenTrees := make(map[string]struct{}, len(baseTrees))
	for treeOID := range baseTrees {
		seenTrees[treeOID] = struct{}{}
	}
	for _, tip := range tips {
		oversize, err := collectLocalCommitObjects(ctx, gitDir, baseCommit, tip, objects, seenCommits, seenTrees, baseObjects)
		if err != nil {
			return nil, false, err
		}
		if oversize {
			return nil, true, nil
		}
	}
	return objects, false, nil
}

func collectStagedObjectSet(ctx context.Context, gitDir string, baseObjects map[string]struct{}) (map[string]struct{}, error) {
	out, err := gitCommandOutputNoLazy(ctx, "--git-dir", gitDir, "ls-files", "-s", "-z")
	if err != nil {
		return nil, err
	}
	seenStaged := make(map[string]struct{})
	var staged []string
	for _, rec := range bytes.Split(out, []byte{0}) {
		if len(rec) == 0 {
			continue
		}
		tab := bytes.IndexByte(rec, '\t')
		if tab < 0 {
			continue
		}
		meta := strings.Fields(string(rec[:tab]))
		if len(meta) < 3 || meta[0] == "160000" {
			continue
		}
		oid := strings.ToLower(meta[1])
		if !isGitObjectID(oid) {
			continue
		}
		if _, inBase := baseObjects[oid]; inBase {
			continue
		}
		if _, dup := seenStaged[oid]; dup {
			continue
		}
		seenStaged[oid] = struct{}{}
		staged = append(staged, oid)
	}
	if len(staged) == 0 {
		return nil, nil
	}
	info, err := gitObjectInfoBatch(ctx, gitDir, staged)
	if err != nil {
		return nil, err
	}
	objects := make(map[string]struct{})
	for _, oid := range staged {
		if object, ok := info[oid]; !ok || object.typ != "blob" {
			return nil, fmt.Errorf("index object %s is unavailable", oid)
		}
		objects[oid] = struct{}{}
	}
	return objects, nil
}

/* Archive Pack / Unpack with Sanitization */

func symbolicHeadBody(target string) ([]byte, error) {
	if target == "" || strings.ContainsAny(target, "\n\r\x00") {
		return nil, fmt.Errorf("symbolic HEAD target %q cannot be recorded", target)
	}
	return []byte("ref: " + target + "\n"), nil
}

func shouldSkipGitObjectStatePath(rel string) bool {
	parts := strings.Split(filepath.ToSlash(rel), "/")
	if len(parts) == 0 {
		return false
	}
	return parts[0] == "objects" || parts[0] == "hooks" ||
		(len(parts) == 2 && parts[0] == "worktrees" && strings.HasPrefix(parts[1], ".drive9-git-state-restore-"))
}

func (g *FS) archiveLocalGitStateDir(gitDir string) ([]byte, error) {
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	err := filepath.WalkDir(gitDir, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if p == gitDir {
			return nil
		}
		rel, err := filepath.Rel(gitDir, p)
		if err != nil {
			return err
		}
		name := filepath.ToSlash(rel)
		if shouldSkipGitObjectStatePath(name) {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			if name != "HEAD" {
				g.cfg.Logger.Warn("git checkpoint link dropped", zap.String("path", name))
				return nil
			}
			target, err := os.Readlink(p)
			if err != nil {
				return err
			}
			body, err := symbolicHeadBody(target)
			if err != nil {
				return err
			}
			if err := tw.WriteHeader(&tar.Header{Name: name, Mode: 0o644, Size: int64(len(body)), Typeflag: tar.TypeReg}); err != nil {
				return err
			}
			_, err = tw.Write(body)
			return err
		}
		hdr, err := tar.FileInfoHeader(info, "")
		if err != nil {
			return err
		}
		hdr.Name = name
		if err := tw.WriteHeader(hdr); err != nil {
			return err
		}
		if info.Mode().IsRegular() {
			data, err := os.ReadFile(p)
			if err != nil {
				return err
			}
			if _, err := tw.Write(data); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if err := tw.Close(); err != nil {
		return nil, err
	}
	if err := gz.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func (g *FS) extractGitArchive(content []byte, dst string) error {
	if err := os.MkdirAll(dst, 0o755); err != nil {
		return err
	}
	root, err := os.OpenRoot(dst)
	if err != nil {
		return fmt.Errorf("git archive: open extraction root: %w", err)
	}
	defer func() { _ = root.Close() }()
	gz, err := gzip.NewReader(bytes.NewReader(content))
	if err != nil {
		return err
	}
	defer func() { _ = gz.Close() }()
	tr := tar.NewReader(gz)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		name := filepath.Clean(filepath.FromSlash(hdr.Name))
		if name == "." {
			continue
		}
		if !filepath.IsLocal(name) {
			return fmt.Errorf("git archive: entry %q is outside the extraction root", hdr.Name)
		}
		if first := strings.Split(filepath.ToSlash(name), "/")[0]; first == ".git" {
			return fmt.Errorf("git archive: entry %q nests a repository inside the git directory", hdr.Name)
		}
		switch hdr.Typeflag {
		case tar.TypeDir:
			if err := removeArchiveLink(root, name); err != nil {
				return fmt.Errorf("git archive: replace link at %q: %w", hdr.Name, err)
			}
			if err := root.MkdirAll(name, 0o755); err != nil {
				return fmt.Errorf("git archive: create directory %q: %w", hdr.Name, err)
			}
		case tar.TypeSymlink:
			if filepath.ToSlash(name) == "HEAD" {
				body, err := symbolicHeadBody(hdr.Linkname)
				if err != nil {
					return fmt.Errorf("git archive: %w", err)
				}
				if err := writeArchiveFile(root, name, body, 0o644); err != nil {
					return fmt.Errorf("git archive: write %q: %w", name, err)
				}
				continue
			}
			g.cfg.Logger.Warn("git checkpoint link dropped during extract", zap.String("path", hdr.Name))
		case tar.TypeReg:
			if dir := filepath.Dir(name); dir != "." {
				if err := root.MkdirAll(dir, 0o755); err != nil {
					return fmt.Errorf("git archive: create directory for %q: %w", hdr.Name, err)
				}
			}
			data, err := io.ReadAll(tr)
			if err != nil {
				return err
			}
			if err := writeArchiveFile(root, name, data, fs.FileMode(hdr.Mode)&0o777|0o600); err != nil {
				return fmt.Errorf("git archive: write %q: %w", hdr.Name, err)
			}
		}
	}
}

func removeArchiveLink(root *os.Root, name string) error {
	info, err := root.Lstat(name)
	if err != nil || info.Mode()&os.ModeSymlink == 0 {
		return nil
	}
	return root.Remove(name)
}

func writeArchiveFile(root *os.Root, name string, body []byte, mode fs.FileMode) error {
	if err := removeArchiveLink(root, name); err != nil {
		return err
	}
	return root.WriteFile(name, body, mode)
}

func gitDirLooksUsable(ctx context.Context, gitDir string) bool {
	info, err := os.Stat(gitDir)
	if err != nil || !info.IsDir() {
		return false
	}
	head, err := os.ReadFile(filepath.Join(gitDir, "HEAD"))
	if err != nil || strings.TrimSpace(string(head)) == "" {
		return false
	}
	checkCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	cmd := newGitCommandContext(checkCtx, "--git-dir", gitDir, "cat-file", "-e", "HEAD^{commit}")
	cmd.Env = append(os.Environ(), "GIT_NO_LAZY_FETCH=1")
	return cmd.Run() == nil
}

/* Checkpoint Scheduling and Execution */

func (g *FS) gitDirFor(root string) string {
	local := strings.TrimSuffix(strings.TrimSpace(root), "/")
	if local == "" {
		local = "/"
	}
	if !strings.HasPrefix(local, "/") {
		local = "/" + local
	}
	if local == "/" {
		return filepath.Join(g.localRoot, "overlay", ".git")
	}
	return filepath.Join(g.localRoot, "overlay", local[1:], ".git")
}

func (g *FS) checkpointGitDir(w *workspace) (string, bool) {
	if w == nil || g.localRoot == "" {
		return "", false
	}
	if !w.linked() {
		return g.gitDirFor(w.rootPath()), true
	}
	common := g.workspaceByID(w.commonWorkspaceID())
	if common == nil || common.id == w.id {
		return "", false
	}
	target, err := linkedWorktreeGitDir(g.gitDirFor(common.rootPath()), w.gitDirRelPath(), w.worktreeAdminName())
	if err != nil {
		return "", false
	}
	return target, true
}

// ScheduleGitStateCheckpoint debounces a .git state checkpoint for the
// workspace owning viewPath (typically invoked by an outer localize layer when
// writes land under <wsRoot>/.git/...).
func (g *FS) ScheduleGitStateCheckpoint(viewPath string) {
	g.scheduleGitStateCheckpoint(viewPath)
}

func (g *FS) scheduleGitStateCheckpoint(viewPath string) {
	if g == nil || g.checkpoints == nil || g.localRoot == "" || !g.hasWorkspaces.Load() {
		return
	}
	if !pathHasGitDirSegment(viewPath) {
		return
	}
	w, rel, ok := g.workspaceFor(canonicalViewPath(viewPath))
	if !ok {
		return
	}
	gitDir, ok := g.checkpointGitDir(w)
	if !ok {
		return
	}
	relSlash := filepath.ToSlash(rel)
	if relSlash != ".git" && !strings.HasPrefix(relSlash, ".git/") {
		return
	}
	g.backgroundMu.Lock()
	defer g.backgroundMu.Unlock()
	if g.stopping {
		return
	}
	g.checkpoints.Schedule(gitDir, func() {
		ctx, cancel := context.WithTimeout(context.Background(), defaultCheckpointTimeout)
		defer cancel()
		if err := g.checkpointWorkspace(ctx, w, gitDir); err != nil {
			g.cfg.Logger.Warn("git state checkpoint failed",
				zap.String("workspace_id", w.id),
				zap.Error(err))
		}
	})
}

func (g *FS) checkpointWorkspace(ctx context.Context, w *workspace, gitDir string) error {
	if g.cl == nil {
		return nil
	}
	if info, err := os.Stat(gitDir); err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	} else if !info.IsDir() {
		return fmt.Errorf("git: checkpoint %s: %s is not a git directory", w.id, gitDir)
	}
	g.ckptMu.Lock()
	defer g.ckptMu.Unlock()
	if g.wasFreshRestored(gitDir) {
		return nil
	}
	content, err := g.archiveLocalGitStateDir(gitDir)
	if err != nil {
		return err
	}
	sum := sha256.Sum256(content)
	sumHex := hex.EncodeToString(sum[:])
	baseCommit := strings.ToLower(strings.TrimSpace(w.head()))
	tips, err := collectLocalRefTips(ctx, gitDir)
	if err != nil {
		return err
	}
	checkpoint := strings.Join(append([]string{sumHex, baseCommit}, tips...), ":")
	if checkpoint == w.lastCheckpoint {
		return nil
	}
	pack, complete, err := g.buildLocalGitObjectPack(ctx, gitDir, baseCommit, tips)
	if err != nil {
		return err
	}
	if !complete {
		return fmt.Errorf("git: checkpoint %s: local object set exceeds pack budget", w.id)
	}
	if len(pack) > 0 {
		if _, err := g.cl.PutGitObjectPack(ctx, w.id, client.GitObjectPackRequest{Content: pack}); err != nil {
			return err
		}
	}
	_, err = g.cl.UpsertGitState(ctx, w.id, client.GitStateRequest{
		CheckpointCommit: w.head(),
		StorageType:      gitStateStorageTarGzNoObjs,
		ChecksumSHA256:   sumHex,
		SizeBytes:        int64(len(content)),
		Content:          content,
	})
	if err == nil {
		w.lastCheckpoint = checkpoint
	}
	return err
}

func (g *FS) checkpointAllGitWorkspaces(ctx context.Context) error {
	if g == nil || g.localRoot == "" {
		return nil
	}
	g.mu.RLock()
	workspaces := make([]*workspace, len(g.workspaces))
	copy(workspaces, g.workspaces)
	g.mu.RUnlock()

	var errs []error
	for _, w := range workspaces {
		gitDir, ok := g.checkpointGitDir(w)
		if !ok || g.wasFreshRestored(gitDir) {
			continue
		}
		if ctx.Err() != nil {
			return errors.Join(ctx.Err(), errors.Join(errs...))
		}
		checkpointCtx, cancel := context.WithTimeout(ctx, defaultCheckpointTimeout)
		err := g.checkpointWorkspace(checkpointCtx, w, gitDir)
		cancel()
		if err != nil {
			errs = append(errs, fmt.Errorf("checkpoint workspace %s: %w", w.id, err))
		}
	}
	return errors.Join(errs...)
}

/* Workspace .git State Restore */

func (g *FS) ensureWorkspaceState(ctx context.Context, w *workspace) error {
	if g.localRoot == "" || w == nil || w.isRestoreLatched() {
		return nil
	}
	if reject := inofs.RouteQueryFrom(ctx); reject != nil {
		reject(inofs.ErrAgain)
		return inofs.ErrAgain
	}
	return g.runForeground(ctx, func(workCtx context.Context) error {
		if !w.acquireRestore(workCtx) {
			return workCtx.Err()
		}
		defer w.releaseRestore()
		if w.isRestoreLatched() {
			return nil
		}
		rctx, cancel := context.WithTimeout(workCtx, defaultHydrateTimeout)
		defer cancel()
		if err := g.restoreWorkspaceState(rctx, w); err != nil {
			if !errors.Is(err, errGitStateNotReady) && !errors.Is(err, context.Canceled) && !errors.Is(err, errGitRuntimeStopped) {
				g.cfg.Logger.Warn("git state restore failed",
					zap.String("workspace_id", w.id),
					zap.Error(err))
			}
			return nil
		}
		if w.blobless() {
			gitDir, ok := g.checkpointGitDir(w)
			if !ok {
				return errGitStateNotReady
			}
			if err := g.MaterializeHeadTree(rctx, gitDir); err != nil {
				if workCtx.Err() != nil {
					return workCtx.Err()
				}
				if !errors.Is(err, context.Canceled) && !errors.Is(err, errGitRuntimeStopped) {
					g.cfg.Logger.Warn("git head tree materialize failed",
						zap.String("workspace_id", w.id),
						zap.Error(err))
				}
				return err
			}
		}
		if workCtx.Err() != nil {
			return workCtx.Err()
		}
		w.markRestoreLatched()
		return nil
	})
}

func (g *FS) restoreWorkspaceState(ctx context.Context, w *workspace) error {
	if g.cl == nil {
		return nil
	}
	gitDir := g.gitDirFor(w.rootPath())
	linkedCommonGitDir := ""
	if w.linked() {
		common := g.workspaceByID(w.commonWorkspaceID())
		if common == nil || common.id == w.id {
			return errGitStateNotReady
		}
		linkedCommonGitDir = g.gitDirFor(common.rootPath())
		target, err := linkedWorktreeGitDir(linkedCommonGitDir, w.gitDirRelPath(), w.worktreeAdminName())
		if err != nil {
			return err
		}
		if err := g.ensureWorkspaceState(ctx, common); err != nil {
			return err
		}
		gitDir = target
	}
	if gitDirLooksUsable(ctx, gitDir) {
		if linkedCommonGitDir == "" {
			return nil
		}
		if !g.wasFreshRestored(gitDir) {
			return writeWorktreeGitPointer(g, w.rootPath(), gitDir)
		}
	}
	state, err := g.cl.GetGitState(ctx, w.id)
	if err != nil {
		if client.IsNotFound(err) {
			return errGitStateNotReady
		}
		return err
	}
	if state == nil {
		return errGitStateNotReady
	}
	parent := filepath.Dir(gitDir)
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return err
	}
	tmpRoot, err := os.MkdirTemp(parent, ".drive9-git-state-restore-*")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(tmpRoot) }()
	tmpGitDir := filepath.Join(tmpRoot, ".git")
	if linkedCommonGitDir != "" {
		tmpGitDir = tmpRoot
	}
	if state.StorageType == gitStateStorageTarGzNoObjs {
		if linkedCommonGitDir == "" {
			if err := g.restoreGitObjectsFromRemote(ctx, w, tmpGitDir); err != nil {
				return err
			}
		}
		packDir := tmpGitDir
		if linkedCommonGitDir != "" {
			packDir = linkedCommonGitDir
		}
		if err := g.restoreGitObjectPacks(ctx, w, packDir); err != nil {
			return err
		}
	}
	if err := g.extractGitArchive(state.Content, tmpGitDir); err != nil {
		return err
	}
	if err := sanitizeGitCheckpointDir(tmpGitDir); err != nil {
		return err
	}
	if linkedCommonGitDir != "" {
		if err := ensureWorktreeCommondir(tmpGitDir); err != nil {
			return err
		}
	}
	if !gitDirLooksUsable(ctx, tmpGitDir) {
		return fmt.Errorf("restored git state is missing a usable HEAD")
	}
	g.ckptMu.Lock()
	defer g.ckptMu.Unlock()
	g.evictBatchReader(gitDir)
	if linkedCommonGitDir != "" {
		return g.swapLinkedGitDir(w, linkedCommonGitDir, gitDir, tmpGitDir)
	}
	if err := os.RemoveAll(gitDir); err != nil {
		return err
	}
	if err := os.Rename(tmpGitDir, gitDir); err != nil {
		return err
	}
	g.markFreshRestored(gitDir)
	return nil
}

func (g *FS) swapLinkedGitDir(w *workspace, expectedCommonGitDir, expectedGitDir, preparedGitDir string) error {
	commonID := w.commonWorkspaceID()
	if err := g.withRegistryReadLock(func() error {
		return g.swapLinkedGitDirLocked(w, commonID, expectedCommonGitDir, expectedGitDir, preparedGitDir)
	}); err != nil {
		return err
	}
	g.mu.Lock()
	delete(g.freshRestored, filepath.Clean(expectedGitDir))
	g.mu.Unlock()
	return g.verifyLinkedRestoreTarget(w, expectedGitDir)
}

func (g *FS) swapLinkedGitDirLocked(w *workspace, commonID, expectedCommonGitDir, expectedGitDir, preparedGitDir string) error {
	common := g.workspaceByIDLocked(commonID)
	if common == nil || common.id == w.id {
		return fmt.Errorf("git: linked workspace common repository went away during restore")
	}
	return w.withFrozenLinkedTarget(func(frozenCommonID, frozenGitDirRel, frozenWorktreeName, frozenRoot string) error {
		if frozenCommonID != commonID {
			return fmt.Errorf("git: linked workspace common repository changed during restore (%q -> %q)", commonID, frozenCommonID)
		}
		if current := g.gitDirFor(common.rootPath()); current != expectedCommonGitDir {
			return fmt.Errorf("git: linked workspace common repository changed during restore (%q -> %q)", expectedCommonGitDir, current)
		}
		target, err := linkedWorktreeGitDir(expectedCommonGitDir, frozenGitDirRel, frozenWorktreeName)
		if err != nil {
			return err
		}
		if target != expectedGitDir {
			return fmt.Errorf("git: linked workspace gitdir changed during restore (%q -> %q)", expectedGitDir, target)
		}
		if err := os.RemoveAll(expectedGitDir); err != nil {
			return err
		}
		if err := os.Rename(preparedGitDir, expectedGitDir); err != nil {
			return err
		}
		return writeWorktreeGitPointer(g, frozenRoot, expectedGitDir)
	})
}

func (g *FS) verifyLinkedRestoreTarget(w *workspace, expectedGitDir string) error {
	common := g.workspaceByID(w.commonWorkspaceID())
	if common == nil || common.id == w.id {
		return fmt.Errorf("git: linked workspace common repository went away during restore")
	}
	target, err := linkedWorktreeGitDir(g.gitDirFor(common.rootPath()), w.gitDirRelPath(), w.worktreeAdminName())
	if err != nil {
		return err
	}
	if target != expectedGitDir {
		return fmt.Errorf("git: linked workspace target changed while it was restored (%q -> %q)", expectedGitDir, target)
	}
	return nil
}

func (g *FS) markFreshRestored(gitDir string) {
	entries, err := os.ReadDir(filepath.Join(gitDir, "worktrees"))
	if err != nil {
		return
	}
	g.mu.Lock()
	if g.freshRestored == nil {
		g.freshRestored = make(map[string]bool)
	}
	for _, e := range entries {
		if e.IsDir() {
			g.freshRestored[filepath.Clean(filepath.Join(gitDir, "worktrees", e.Name()))] = true
		}
	}
	g.mu.Unlock()
}

func (g *FS) wasFreshRestored(dir string) bool {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.freshRestored[filepath.Clean(dir)]
}

func linkedWorktreeGitDir(commonGitDir, gitDirRel, worktreeName string) (string, error) {
	adminRel, err := gitworktree.AdminRel(gitDirRel, worktreeName)
	if err != nil {
		return "", fmt.Errorf("git: %w", err)
	}
	target := filepath.Join(commonGitDir, filepath.FromSlash(adminRel))
	if err := ensureWorktreeAdminPathIsReal(commonGitDir, adminRel); err != nil {
		return "", err
	}
	return target, nil
}

func ensureWorktreeAdminPathIsReal(commonGitDir, adminRel string) error {
	baseReal, err := filepath.EvalSymlinks(commonGitDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("git: resolve common git dir: %w", err)
	}
	worktreesDir := filepath.Join(baseReal, gitworktree.AdminDirPrefix)
	info, err := os.Lstat(worktreesDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("git: inspect worktrees directory: %w", err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return fmt.Errorf("git: %q is not a worktrees directory", worktreesDir)
	}
	name := filepath.Base(filepath.FromSlash(adminRel))
	adminDir := filepath.Join(worktreesDir, name)
	info, err = os.Lstat(adminDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("git: inspect worktree admin path: %w", err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return fmt.Errorf("git: worktree admin path %q is not a directory", adminDir)
	}
	return nil
}

func ensureWorktreeCommondir(gitDir string) error {
	p := filepath.Join(gitDir, "commondir")
	if _, err := os.Stat(p); err == nil {
		return nil
	} else if !os.IsNotExist(err) {
		return err
	}
	return os.WriteFile(p, []byte("../..\n"), 0o644)
}

func writeWorktreeGitPointer(g *FS, root, linkedGitDir string) error {
	if g.localRoot == "" {
		return nil
	}
	viewRoot := strings.TrimSuffix(root, "/")
	pointer := filepath.Join(g.localRoot, "overlay", strings.TrimPrefix(viewRoot, "/"), ".git")
	if err := os.MkdirAll(filepath.Dir(pointer), 0o755); err != nil {
		return err
	}
	if info, err := os.Stat(pointer); err == nil && info.IsDir() {
		if err := os.RemoveAll(pointer); err != nil {
			return err
		}
	}
	return os.WriteFile(pointer, []byte("gitdir: "+linkedGitDir+"\n"), 0o644)
}

func (g *FS) restoreGitObjectsFromRemote(ctx context.Context, w *workspace, gitDir string) error {
	repoURL := strings.TrimSpace(w.repo())
	if repoURL == "" {
		return fmt.Errorf("git workspace %s has no repo URL for object restore", w.id)
	}
	if err := gitcache.ValidateRepoURL(repoURL); err != nil {
		return fmt.Errorf("git workspace %s repo URL rejected: %w", w.id, err)
	}
	worktreeRoot := filepath.Dir(gitDir)
	parent := filepath.Dir(worktreeRoot)
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return err
	}
	tmpWorktree, err := os.MkdirTemp(parent, ".drive9-git-restore-*")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(tmpWorktree) }()
	args := []string{"clone", "--no-checkout"}
	if w.blobless() {
		args = append(args, "--filter=blob:none")
	}
	args = append(args, repoURL, tmpWorktree)
	cmd := newGitCommandContext(ctx, args...)
	allowProtocols := gitcache.GitAllowedProtocols
	if gitcache.GitAllowLocalRepos() {
		allowProtocols = gitcache.GitLocalAllowedProtocols
	}
	cmd.Env = append(gitSafeEnv(os.Environ()), "GIT_TERMINAL_PROMPT=0", "GIT_ALLOW_PROTOCOL="+allowProtocols)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg != "" {
			return fmt.Errorf("restore git objects from remote: %w: %s", err, msg)
		}
		return fmt.Errorf("restore git objects from remote: %w", err)
	}
	tmpGit := filepath.Join(tmpWorktree, ".git")
	if err := os.MkdirAll(worktreeRoot, 0o755); err != nil {
		return err
	}
	if err := os.RemoveAll(gitDir); err != nil {
		return err
	}
	return os.Rename(tmpGit, gitDir)
}

func (g *FS) restoreGitObjectPacks(ctx context.Context, w *workspace, gitDir string) error {
	packs, err := g.cl.ListGitObjectPacks(ctx, w.id)
	if err != nil {
		if client.IsNotFound(err) {
			return nil
		}
		return err
	}
	for _, meta := range packs {
		pack, err := g.cl.GetGitObjectPack(ctx, w.id, meta.PackID)
		if err != nil {
			return err
		}
		if len(pack.Content) == 0 {
			continue
		}
		if pack.SizeBytes != 0 && pack.SizeBytes != int64(len(pack.Content)) {
			return fmt.Errorf("git object pack %s size mismatch", pack.PackID)
		}
		sum := sha256.Sum256(pack.Content)
		checksum := hex.EncodeToString(sum[:])
		if pack.ChecksumSHA256 != "" && !strings.EqualFold(pack.ChecksumSHA256, checksum) {
			return fmt.Errorf("git object pack %s checksum mismatch", pack.PackID)
		}
		cmd := newGitCommandContext(ctx, "--git-dir", gitDir, "unpack-objects", "-q")
		cmd.Stdin = bytes.NewReader(pack.Content)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		if err := cmd.Run(); err != nil {
			msg := strings.TrimSpace(stderr.String())
			if msg != "" {
				return fmt.Errorf("unpack git object pack %s: %w: %s", pack.PackID, err, msg)
			}
			return fmt.Errorf("unpack git object pack %s: %w", pack.PackID, err)
		}
	}
	return nil
}

/* Blobless HEAD Tree Materialization */

func missingTreeObjectsNoLazy(ctx context.Context, gitDir, treeOID string) ([]string, error) {
	cmd := newGitCommandContext(ctx, "--git-dir", gitDir, "rev-list", "--objects", "--missing=print", treeOID)
	cmd.Env = append(gitSafeEnv(os.Environ()), "GIT_CONFIG_GLOBAL=/dev/null", "GIT_NO_LAZY_FETCH=1", "GIT_TERMINAL_PROMPT=0")
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg != "" {
			return nil, fmt.Errorf("git rev-list --missing=print: %w: %s", err, msg)
		}
		return nil, fmt.Errorf("git rev-list --missing=print: %w", err)
	}
	seen := make(map[string]struct{})
	for _, line := range strings.Split(stdout.String(), "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "?") {
			continue
		}
		fields := strings.Fields(line[1:])
		if len(fields) == 0 {
			continue
		}
		oid := strings.ToLower(fields[0])
		if isGitObjectID(oid) {
			seen[oid] = struct{}{}
		}
	}
	if len(seen) == 0 {
		return nil, nil
	}
	missing := mapKeys(seen)
	sort.Strings(missing)
	return missing, nil
}

// MaterializeHeadTree prefetches all missing blobs in HEAD's tree for a
// restored blobless workspace in a single batched promisor fetch.
func (g *FS) MaterializeHeadTree(ctx context.Context, gitDir string) error {
	if g.cl == nil {
		return nil
	}
	tree, err := gitCommandOutputNoLazy(ctx, "--git-dir", gitDir, "rev-parse", "--verify", "HEAD^{tree}")
	if err != nil {
		if isMissingGitObjectError(err) {
			return nil
		}
		return err
	}
	treeOID := strings.TrimSpace(string(tree))
	missing, err := missingTreeObjectsNoLazy(ctx, gitDir, treeOID)
	if err != nil {
		return fmt.Errorf("materialize head tree check local blobs: %w", err)
	}
	if len(missing) == 0 {
		return nil
	}
	remoteName, err := resolvePromisorRemote(ctx, gitDir, len(missing))
	if err != nil {
		return err
	}
	allowProtocols := gitcache.GitAllowedProtocols
	if gitcache.GitAllowLocalRepos() {
		allowProtocols = gitcache.GitLocalAllowedProtocols
	}
	cmd := newGitCommandContext(ctx,
		"--git-dir", gitDir,
		"-c", "gc.auto=0",
		"-c", "maintenance.auto=false",
		"-c", "fetch.negotiationAlgorithm=noop",
		"fetch",
		remoteName,
		"--no-tags",
		"--no-write-fetch-head",
		"--recurse-submodules=no",
		"--filter=blob:none",
		"--stdin",
	)
	cmd.Stdin = strings.NewReader(strings.Join(missing, "\n") + "\n")
	cmd.Env = append(gitSafeEnv(os.Environ()),
		"GIT_CONFIG_GLOBAL=/dev/null",
		"GIT_TERMINAL_PROMPT=0",
		"GIT_ALLOW_PROTOCOL="+allowProtocols,
	)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg != "" {
			return fmt.Errorf("materialize head tree: %w: %s", err, msg)
		}
		return fmt.Errorf("materialize head tree: %w", err)
	}
	stillMissing, err := missingTreeObjectsNoLazy(ctx, gitDir, treeOID)
	if err != nil {
		return fmt.Errorf("materialize head tree verify blobs: %w", err)
	}
	if len(stillMissing) > 0 {
		return fmt.Errorf("materialize head tree: %d of %d blob(s) still missing after fetch", len(stillMissing), len(missing))
	}
	return nil
}

type gitConfigNullEntry struct {
	key      string
	value    string
	hasValue bool
}

func gitConfigRegexpNoLazy(ctx context.Context, gitDir, pattern string) ([]gitConfigNullEntry, error) {
	cmd := newGitCommandContext(ctx, "--git-dir", gitDir, "config", "--null", "--get-regexp", pattern)
	cmd.Env = append(gitSafeEnv(os.Environ()), "GIT_CONFIG_GLOBAL=/dev/null", "GIT_NO_LAZY_FETCH=1", "GIT_TERMINAL_PROMPT=0")
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) && exitErr.ExitCode() == 1 && strings.TrimSpace(stderr.String()) == "" {
			return nil, nil
		}
		msg := strings.TrimSpace(stderr.String())
		if msg != "" {
			return nil, fmt.Errorf("git config --get-regexp %s: %w: %s", pattern, err, msg)
		}
		return nil, fmt.Errorf("git config --get-regexp %s: %w", pattern, err)
	}
	var entries []gitConfigNullEntry
	for _, rec := range bytes.Split(stdout.Bytes(), []byte{0}) {
		if len(rec) == 0 {
			continue
		}
		if nl := bytes.IndexByte(rec, '\n'); nl >= 0 {
			entries = append(entries, gitConfigNullEntry{
				key:      string(rec[:nl]),
				value:    string(rec[nl+1:]),
				hasValue: true,
			})
		} else {
			entries = append(entries, gitConfigNullEntry{
				key:      string(rec),
				hasValue: false,
			})
		}
	}
	return entries, nil
}

func isGitConfigTruthy(val string, hasValue bool) bool {
	if !hasValue {
		return true
	}
	switch strings.ToLower(strings.TrimSpace(val)) {
	case "true", "yes", "on", "1":
		return true
	default:
		return false
	}
}

func validateGitRemoteName(name string) error {
	if name == "" {
		return fmt.Errorf("materialize head tree: promisor remote name is empty")
	}
	if strings.HasPrefix(name, "-") {
		return fmt.Errorf("materialize head tree: promisor remote name %q must not start with '-'", name)
	}
	for _, r := range name {
		if r <= 0x20 || r == 0x7f {
			return fmt.Errorf("materialize head tree: promisor remote name %q contains whitespace or control character", name)
		}
	}
	return nil
}

func resolvePromisorRemote(ctx context.Context, gitDir string, missingCount int) (string, error) {
	entries, err := gitConfigRegexpNoLazy(ctx, gitDir, `^(extensions\.partialclone|remote\..*)$`)
	if err != nil {
		return "", err
	}
	var partialCloneRemote string
	var promisorRemotes []string
	enabled := make(map[string]bool)
	remoteURLs := make(map[string][]string)
	unsafeRemoteKey := make(map[string]string)

	for _, e := range entries {
		if strings.EqualFold(e.key, "extensions.partialclone") {
			if !e.hasValue || strings.TrimSpace(e.value) == "" {
				return "", fmt.Errorf("materialize head tree: extensions.partialClone is empty")
			}
			if err := validateGitRemoteName(e.value); err != nil {
				return "", err
			}
			partialCloneRemote = e.value
			continue
		}
		if !strings.HasPrefix(e.key, "remote.") {
			continue
		}
		rest := e.key[len("remote."):]
		dot := strings.LastIndexByte(rest, '.')
		if dot <= 0 {
			continue
		}
		remoteName := rest[:dot]
		subKey := strings.ToLower(rest[dot+1:])
		switch {
		case subKey == "promisor":
			if err := validateGitRemoteName(remoteName); err != nil {
				return "", err
			}
			if _, seen := enabled[remoteName]; !seen {
				promisorRemotes = append(promisorRemotes, remoteName)
			}
			enabled[remoteName] = isGitConfigTruthy(e.value, e.hasValue)
		case gitCheckpointUnsafeRemoteKeys[subKey]:
			if _, exists := unsafeRemoteKey[remoteName]; !exists {
				unsafeRemoteKey[remoteName] = subKey
			}
		case subKey == "url":
			if !e.hasValue {
				remoteURLs[remoteName] = append(remoteURLs[remoteName], "")
			} else {
				remoteURLs[remoteName] = append(remoteURLs[remoteName], e.value)
			}
		}
	}

	chosen := partialCloneRemote
	if chosen == "" {
		for _, name := range promisorRemotes {
			if enabled[name] {
				chosen = name
				break
			}
		}
	}
	if chosen == "" {
		return "", fmt.Errorf("materialize head tree: %d missing blob(s) but no promisor remote is configured", missingCount)
	}
	if err := validateGitRemoteName(chosen); err != nil {
		return "", err
	}
	if badKey, bad := unsafeRemoteKey[chosen]; bad {
		return "", fmt.Errorf("materialize head tree: promisor remote %q sets unsafe config key %q", chosen, badKey)
	}
	urls := remoteURLs[chosen]
	if len(urls) == 0 {
		return "", fmt.Errorf("materialize head tree: promisor remote %q has no url", chosen)
	}
	for _, u := range urls {
		if err := gitcache.ValidateRepoURL(u); err != nil {
			return "", fmt.Errorf("materialize head tree: promisor remote %q url rejected: %w", chosen, err)
		}
	}
	return chosen, nil
}

/* Checkpoint Sanitization */

var gitCheckpointSafeConfigKeys = map[string]bool{
	"core.repositoryformatversion": true,
	"core.filemode":                true,
	"core.bare":                    true,
	"core.logallrefupdates":        true,
	"core.ignorecase":              true,
	"core.precomposeunicode":       true,
	"core.symlinks":                true,
	"extensions.objectformat":      true,
	"gc.autodetach":                true,
}

var gitCheckpointSafeConfigSections = map[string]bool{
	"remote": true,
	"branch": true,
	"tag":    true,
	"user":   true,
}

var gitCheckpointUnsafeRemoteKeys = map[string]bool{
	"vcs":         true,
	"uploadpack":  true,
	"receivepack": true,
	"proxy":       true,
}

type gitConfigValueState struct {
	inQuotes bool
}

func (s *gitConfigValueState) continues(line string, fresh bool) bool {
	if fresh {
		s.inQuotes = false
	}
	escaped := false
	trailingBackslashes := 0
	for i := 0; i < len(line); i++ {
		c := line[i]
		if escaped {
			escaped = false
			trailingBackslashes = 0
			continue
		}
		switch c {
		case '\\':
			escaped = true
			trailingBackslashes++
		case '"':
			s.inQuotes = !s.inQuotes
			trailingBackslashes = 0
		case '#', ';':
			if !s.inQuotes {
				s.inQuotes = false
				return false
			}
			trailingBackslashes = 0
		case ' ', '\t', '\r':
			if !s.inQuotes {
				trailingBackslashes = 0
			}
		default:
			trailingBackslashes = 0
		}
	}
	if trailingBackslashes%2 == 1 {
		return true
	}
	s.inQuotes = false
	return false
}

func splitGitConfigKeyValue(line string) (string, string) {
	key := line
	value := ""
	if i := strings.IndexByte(line, '='); i >= 0 {
		key = line[:i]
		value = strings.TrimSpace(line[i+1:])
	}
	return strings.ToLower(strings.TrimSpace(key)), value
}

type gitCheckpointSanitizer struct {
	root      string
	rootReal  string
	walked    map[string]struct{}
	sanitized map[string]struct{}
}

func sanitizeGitCheckpointDir(gitDir string) error {
	if gitDir == "" {
		return nil
	}
	root := filepath.Clean(gitDir)
	w := &gitCheckpointSanitizer{
		root:      root,
		rootReal:  root,
		walked:    make(map[string]struct{}),
		sanitized: make(map[string]struct{}),
	}
	if real, err := filepath.EvalSymlinks(root); err == nil {
		w.rootReal = real
	}
	return w.repoDir(gitDir)
}

func (w *gitCheckpointSanitizer) repoDir(dir string) error {
	dir = filepath.Clean(dir)
	if err := w.sanitizeAdminDir(dir); err != nil {
		return err
	}
	if w.markWalked(dir) {
		return nil
	}
	worktrees, err := checkpointAdminDirs(filepath.Join(dir, "worktrees"))
	if err != nil {
		return err
	}
	for _, worktree := range worktrees {
		if err := w.repoDir(worktree); err != nil {
			return err
		}
	}
	modules, err := checkpointAdminDirs(filepath.Join(dir, "modules"))
	if err != nil {
		return err
	}
	for _, module := range modules {
		if err := w.submodulePath(module); err != nil {
			return err
		}
	}
	return nil
}

func (w *gitCheckpointSanitizer) submodulePath(dir string) error {
	dir = filepath.Clean(dir)
	if isGitCheckpointRepoDir(dir) {
		if err := w.sanitizeAdminDir(dir); err != nil {
			return err
		}
	}
	if w.markWalked(dir) {
		return nil
	}
	children, err := checkpointAdminDirs(dir)
	if err != nil {
		return err
	}
	for _, child := range children {
		if err := w.submodulePath(child); err != nil {
			return err
		}
	}
	return nil
}

func (w *gitCheckpointSanitizer) sanitizeAdminDir(dir string) error {
	if _, ok := w.sanitized[dir]; ok {
		return nil
	}
	w.sanitized[dir] = struct{}{}
	if err := sanitizeGitCheckpointRepoFiles(dir); err != nil {
		return err
	}
	return w.commonDir(dir)
}

func (w *gitCheckpointSanitizer) markWalked(dir string) bool {
	if _, ok := w.walked[dir]; ok {
		return true
	}
	w.walked[dir] = struct{}{}
	return false
}

func (w *gitCheckpointSanitizer) commonDir(dir string) error {
	raw, err := os.ReadFile(filepath.Join(dir, "commondir"))
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("read checkpoint commondir: %w", err)
	}
	value := strings.TrimRight(string(raw), "\r\n")
	if i := strings.IndexByte(value, 0); i >= 0 {
		value = value[:i]
	}
	if value == "" {
		return nil
	}
	p := filepath.FromSlash(value)
	if filepath.IsAbs(p) {
		return w.dropCommonDir(dir)
	}
	p = dir + string(filepath.Separator) + p
	if !w.insideTree(filepath.Clean(p)) {
		return w.dropCommonDir(dir)
	}
	resolved, err := filepath.EvalSymlinks(p)
	if err != nil {
		return nil
	}
	if !w.insideTree(resolved) {
		return w.dropCommonDir(dir)
	}
	return w.repoDir(resolved)
}

func (w *gitCheckpointSanitizer) dropCommonDir(dir string) error {
	if err := os.Remove(filepath.Join(dir, "commondir")); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("remove checkpoint commondir: %w", err)
	}
	return nil
}

func (w *gitCheckpointSanitizer) insideTree(p string) bool {
	for _, root := range [...]string{w.root, w.rootReal} {
		if root == "" {
			continue
		}
		if p == root || strings.HasPrefix(p, root+string(filepath.Separator)) {
			return true
		}
	}
	return false
}

func checkpointAdminDirs(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("read checkpoint directory %s: %w", dir, err)
	}
	out := make([]string, 0, len(entries))
	for _, entry := range entries {
		p := filepath.Join(dir, entry.Name())
		info, statErr := os.Lstat(p)
		if statErr != nil {
			if os.IsNotExist(statErr) {
				continue
			}
			return nil, fmt.Errorf("stat checkpoint entry %s: %w", p, statErr)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			if err := os.RemoveAll(p); err != nil && !os.IsNotExist(err) {
				return nil, fmt.Errorf("remove checkpoint link %s: %w", p, err)
			}
			continue
		}
		if info.IsDir() {
			out = append(out, p)
		}
	}
	return out, nil
}

func isGitCheckpointRepoDir(dir string) bool {
	head, err := os.Stat(filepath.Join(dir, "HEAD"))
	if err != nil || !head.Mode().IsRegular() {
		return false
	}
	if info, err := os.Stat(filepath.Join(dir, "commondir")); err == nil && info.Mode().IsRegular() {
		return true
	}
	if _, err := os.Stat(filepath.Join(dir, "objects")); err != nil {
		return false
	}
	for _, name := range [...]string{"refs", "reftable"} {
		if _, err := os.Stat(filepath.Join(dir, name)); err == nil {
			return true
		}
	}
	return false
}

func sanitizeGitCheckpointRepoFiles(dir string) error {
	for _, name := range [...]string{"config", "config.worktree"} {
		if err := sanitizeGitCheckpointConfig(filepath.Join(dir, name)); err != nil {
			return err
		}
	}
	return scrubGitCheckpointHooks(dir)
}

func scrubGitCheckpointHooks(dir string) error {
	hooksDir := filepath.Join(dir, "hooks")
	info, err := os.Lstat(hooksDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("stat checkpoint hooks: %w", err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		if err := os.Remove(hooksDir); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("remove checkpoint hooks link: %w", err)
		}
		return nil
	}
	if !info.IsDir() {
		return nil
	}
	entries, err := os.ReadDir(hooksDir)
	if err != nil {
		return fmt.Errorf("read checkpoint hooks: %w", err)
	}
	remaining := 0
	for _, entry := range entries {
		p := filepath.Join(hooksDir, entry.Name())
		info, statErr := os.Lstat(p)
		if statErr != nil {
			if os.IsNotExist(statErr) {
				continue
			}
			return fmt.Errorf("stat checkpoint hook %s: %w", p, statErr)
		}
		executable := info.Mode()&os.ModeSymlink != 0 || (!info.IsDir() && info.Mode()&0o111 != 0)
		if !executable {
			remaining++
			continue
		}
		if err := os.Remove(p); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("remove checkpoint hook %s: %w", p, err)
		}
	}
	if remaining == 0 {
		if err := os.Remove(hooksDir); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("remove checkpoint hooks: %w", err)
		}
	}
	return nil
}

func sanitizeGitCheckpointConfig(p string) error {
	if info, err := os.Lstat(p); err == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			if err := os.Remove(p); err != nil && !os.IsNotExist(err) {
				return fmt.Errorf("remove checkpoint config symlink: %w", err)
			}
			return nil
		}
		if !info.Mode().IsRegular() {
			return nil
		}
	}
	data, err := os.ReadFile(p)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("read checkpoint config: %w", err)
	}
	data = bytes.TrimPrefix(data, []byte{0xEF, 0xBB, 0xBF})
	if !looksLikeGitConfig(data) {
		return nil
	}
	var out strings.Builder
	sectionName := ""
	sectionKept := false
	continued := false
	dropped := false
	var scan gitConfigValueState
	dropLine := func(trimmed string) {
		dropped = scan.continues(trimmed, true)
		continued = false
	}
	for _, line := range strings.SplitAfter(string(data), "\n") {
		trimmed := strings.TrimSpace(strings.TrimRight(line, "\r\n"))
		if dropped {
			dropped = scan.continues(trimmed, false)
			continue
		}
		if continued {
			continued = scan.continues(trimmed, false)
			if sectionKept {
				out.WriteString(line)
			}
			continue
		}
		if strings.HasPrefix(trimmed, "[") {
			end := strings.IndexByte(trimmed, ']')
			if end <= 0 {
				sectionName, sectionKept, continued = "", false, false
				scan.inQuotes = false
				continue
			}
			header := trimmed[:end+1]
			raw := strings.TrimSpace(trimmed[1:end])
			sectionName = strings.ToLower(raw)
			if i := strings.IndexAny(sectionName, " \t\""); i >= 0 {
				sectionName = sectionName[:i]
			}
			sectionKept = gitCheckpointSafeConfigSections[sectionName] || sectionName == "core" ||
				sectionName == "extensions" || sectionName == "gc"
			continued = false
			dropped = false
			scan.inQuotes = false
			if sectionKept {
				trailing := strings.TrimSpace(trimmed[end+1:])
				if trailing == "" {
					out.WriteString(line)
				} else if strings.HasPrefix(trailing, "#") || strings.HasPrefix(trailing, ";") {
					out.WriteString(header + " " + trailing + "\n")
				} else {
					out.WriteString(header + "\n")
				}
			}
			continue
		}
		if !sectionKept {
			dropLine(trimmed)
			continue
		}
		if trimmed == "" || strings.HasPrefix(trimmed, "#") || strings.HasPrefix(trimmed, ";") {
			out.WriteString(line)
			continue
		}
		if sectionName == "remote" {
			key, value := splitGitConfigKeyValue(trimmed)
			if gitCheckpointUnsafeRemoteKeys[key] {
				dropLine(trimmed)
				continue
			}
			if (key == "url" || key == "pushurl") && gitcache.HasRemoteHelperScheme(value) {
				dropLine(trimmed)
				continue
			}
			continued = scan.continues(trimmed, true)
			out.WriteString(line)
			continue
		}
		if gitCheckpointSafeConfigSections[sectionName] {
			continued = scan.continues(trimmed, true)
			out.WriteString(line)
			continue
		}
		key := trimmed
		if i := strings.IndexByte(key, '='); i >= 0 {
			key = key[:i]
		}
		key = strings.ToLower(strings.TrimSpace(key))
		if !gitCheckpointSafeConfigKeys[sectionName+"."+key] {
			dropLine(trimmed)
			continue
		}
		continued = scan.continues(trimmed, true)
		out.WriteString(line)
	}
	if err := os.WriteFile(p, []byte(out.String()), 0o600); err != nil {
		return fmt.Errorf("rewrite checkpoint config: %w", err)
	}
	return nil
}

func looksLikeGitConfig(data []byte) bool {
	for _, b := range data {
		switch b {
		case ' ', '\t', '\r', '\n':
			continue
		case '[', '#', ';':
			return true
		default:
			return false
		}
	}
	return false
}

func gitSafeEnv(base []string) []string {
	out := make([]string, 0, len(base)+9)
	for _, kv := range base {
		switch {
		case strings.HasPrefix(kv, "GIT_CONFIG_COUNT="),
			strings.HasPrefix(kv, "GIT_CONFIG_KEY_"),
			strings.HasPrefix(kv, "GIT_CONFIG_VALUE_"),
			strings.HasPrefix(kv, "GIT_ALLOW_PROTOCOL="),
			strings.HasPrefix(kv, "GIT_TERMINAL_PROMPT="),
			strings.HasPrefix(kv, "GIT_ASKPASS="),
			strings.HasPrefix(kv, "SSH_ASKPASS="):
			continue
		}
		out = append(out, kv)
	}
	return append(out,
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_CONFIG_COUNT=3",
		"GIT_CONFIG_KEY_0=core.hooksPath",
		"GIT_CONFIG_VALUE_0=/dev/null",
		"GIT_CONFIG_KEY_1=core.fsmonitor",
		"GIT_CONFIG_VALUE_1=false",
		"GIT_CONFIG_KEY_2=core.preferSymlinkRefs",
		"GIT_CONFIG_VALUE_2=false",
	)
}
