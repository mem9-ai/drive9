package git

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/gitcache"
	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* Remote Overlay and HEAD Tree Synchronization */

func gitReadInterrupted(err error) bool {
	return errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, errGitRuntimeStopped)
}

func overlayEntryFromClient(ge client.GitOverlayEntry) overlayEntry {
	e := overlayEntry{
		Op:                ge.Op,
		Kind:              ge.Kind,
		Mode:              ge.Mode,
		Content:           append([]byte(nil), ge.Content...),
		mtime:             ge.UpdatedAt,
		serverUpdatedAt:   ge.UpdatedAt,
		serverChecksum:    ge.ChecksumSHA256,
		serverStorageType: ge.StorageType,
		serverStorageRef:  ge.StorageRef,
	}
	if e.Kind == "" {
		e.Kind = "file"
	}
	if e.Op == "" {
		e.Op = "upsert"
	}
	if len(e.Content) == 0 && ge.SizeBytes > 0 {
		e.remote = true
		e.size = ge.SizeBytes
	} else if e.Op == "whiteout" {
		e.size = 0
	} else {
		e.size = int64(len(e.Content))
	}
	if !e.remote && (e.Kind == "file" || e.Kind == "symlink") && e.Op != "whiteout" {
		e.Materialized = true
	}
	return e
}

func (g *FS) loadRemoteOverlay(ctx context.Context, w *workspace) {
	w.mu.RLock()
	before := make(map[string]overlayEntry, len(w.overlay))
	for rel, e := range w.overlay {
		before[rel] = e
	}
	beforeRemote := make(map[string]overlayEntry, len(w.remoteOverlay))
	for rel, e := range w.remoteOverlay {
		beforeRemote[rel] = e
	}
	beforeUncertain := make(map[string]bool, len(w.remoteUncertain))
	for rel, u := range w.remoteUncertain {
		if u {
			beforeUncertain[rel] = true
		}
	}
	w.mu.RUnlock()

	entries, err := g.cl.ListGitOverlayEntries(ctx, w.id)
	if err != nil {
		return
	}

	overlay := make(map[string]overlayEntry, len(entries))
	remoteOverlay := make(map[string]overlayEntry, len(entries))
	for _, ge := range entries {
		rel := strings.TrimPrefix(ge.Path, "/")
		if rel == "" {
			continue
		}
		e := overlayEntryFromClient(ge)
		overlay[rel] = e
		remoteOverlay[rel] = e
	}

	w.mu.Lock()
	wasLoaded := w.remoteOverlayLoaded
	for rel, e := range w.remoteOverlay {
		old, existed := beforeRemote[rel]
		if !existed || !sameRemoteOverlayEntry(old, e) {
			remoteOverlay[rel] = e
		}
	}
	for rel := range beforeRemote {
		if _, still := w.remoteOverlay[rel]; !still {
			delete(remoteOverlay, rel)
		}
	}
	w.remoteOverlay = remoteOverlay
	w.remoteOverlayLoaded = true
	for rel := range beforeUncertain {
		if !g.hasPendingRenameFor(w.id, rel) && !g.hasPendingCommit(w.id, rel) {
			delete(w.remoteUncertain, rel)
		}
	}

	for rel, e := range w.overlay {
		if g.hasPendingCommit(w.id, rel) || g.hasPendingRenameFor(w.id, rel) {
			overlay[rel] = e
			continue
		}
		old, existed := before[rel]
		if !existed || !sameOverlayEntry(old, e) {
			overlay[rel] = e
		}
	}
	for rel := range before {
		if _, still := w.overlay[rel]; !still {
			delete(overlay, rel)
		}
	}
	if wasLoaded {
		now := time.Now().UTC()
		for rel, e := range overlay {
			old, existed := before[rel]
			if !existed || old.Op != e.Op {
				w.touchDirMtimeLocked(relDir(rel), now)
			}
		}
		for rel := range before {
			if _, still := overlay[rel]; !still {
				w.touchDirMtimeLocked(relDir(rel), now)
			}
		}
	}
	w.overlay = overlay
	w.mu.Unlock()
}

func sameOverlayEntry(a, b overlayEntry) bool {
	return a.Op == b.Op && a.Kind == b.Kind && a.Mode == b.Mode &&
		a.remote == b.remote && a.size == b.size &&
		a.mtime.Equal(b.mtime) && bytes.Equal(a.Content, b.Content)
}

func sameRemoteOverlayEntry(a, b overlayEntry) bool {
	return sameOverlayEntry(a, b) &&
		a.serverUpdatedAt.Equal(b.serverUpdatedAt) &&
		a.serverChecksum == b.serverChecksum &&
		a.serverStorageType == b.serverStorageType &&
		a.serverStorageRef == b.serverStorageRef
}

func (g *FS) loadTree(ctx context.Context, w *workspace, head string) {
	nodes, err := g.cl.ListGitTree(ctx, w.id, head)
	if err != nil {
		return
	}
	tree := make(map[string]client.GitTreeNode, len(nodes))
	for _, n := range nodes {
		rel := strings.TrimPrefix(strings.TrimSpace(n.Path), "/")
		if rel == "" {
			continue
		}
		n.Path = rel
		tree[rel] = n
	}
	// Synthesize missing parent directories so nested tree files resolve cleanly
	// even if a server omits intermediate directory records.
	for rel := range tree {
		for dir := path.Dir(rel); dir != "." && dir != "/" && dir != ""; dir = path.Dir(dir) {
			if _, exists := tree[dir]; exists {
				break
			}
			tree[dir] = client.GitTreeNode{
				Path: dir,
				Name: path.Base(dir),
				Kind: "dir",
				Mode: "040000",
			}
		}
	}
	w.mu.Lock()
	if w.headCommit == head {
		w.tree = tree
		w.treeLoaded = head
	}
	w.mu.Unlock()
}

func (w *workspace) treeLookup(rel string) (client.GitTreeNode, string, bool) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	if w.tree == nil || rel == "" {
		return client.GitTreeNode{}, "", false
	}
	n, ok := w.tree[rel]
	return n, w.treeLoaded, ok
}

func (g *FS) treeAttr(ino uint64, n client.GitTreeNode, mtime time.Time) inofs.Attr {
	kind := kindFromOverlay(n.Kind)
	mode := parseMode(n.Mode)
	if mode == 0 {
		mode = defaultPermForKind(kind)
	}
	size := n.SizeBytes
	if size < 0 {
		size = 0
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

/* Singleflight Blob Materialization and Bounded Cache */

type singleFlight struct {
	mu sync.Mutex
	m  map[string]*blobCall
}

type blobCall struct {
	canceled bool
	done     chan struct{}
	data     []byte
	err      error
}

func (s *singleFlight) do(ctx context.Context, key string, fn func() ([]byte, error)) ([]byte, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		s.mu.Lock()
		if s.m == nil {
			s.m = make(map[string]*blobCall)
		}
		if c := s.m[key]; c != nil {
			s.mu.Unlock()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-c.done:
				if c.canceled {
					continue
				}
				return c.data, c.err
			}
		}
		c := &blobCall{done: make(chan struct{})}
		s.m[key] = c
		s.mu.Unlock()

		c.data, c.err = fn()
		if err := ctx.Err(); err != nil {
			c.data, c.err, c.canceled = nil, err, true
		}
		s.mu.Lock()
		delete(s.m, key)
		close(c.done)
		s.mu.Unlock()
		return c.data, c.err
	}
}

func (g *FS) cacheBlob(key string, data []byte) {
	g.blobCacheMu.Lock()
	defer g.blobCacheMu.Unlock()
	if g.blobCache == nil {
		g.blobCache = make(map[string][]byte)
	}
	if len(g.blobCache) >= defaultBlobCacheSize {
		for k := range g.blobCache {
			delete(g.blobCache, k)
			break
		}
	}
	g.blobCache[key] = data
}

func (g *FS) cachedBlob(key string) ([]byte, bool) {
	g.blobCacheMu.Lock()
	defer g.blobCacheMu.Unlock()
	d, ok := g.blobCache[key]
	return d, ok
}

/* Persistent git cat-file Batch Reader */

type catFileBatch struct {
	closed chan struct{}
	gitDir string
	gate   chan struct{}

	procMu         sync.Mutex
	isClosedFlag   bool
	content, sizes *catFileProcess
}

type catFileProcess struct {
	cmd    *exec.Cmd
	cancel context.CancelFunc
	stdin  io.WriteCloser
	stdout *bufio.Reader
}

func startCatFileProc(gitDir, option string) (*catFileProcess, error) {
	cmdCtx, cancel := context.WithCancel(context.Background())
	cmd := newGitCommandContext(cmdCtx, "--git-dir", gitDir, "cat-file", option)
	allowProtocols := gitcache.GitAllowedProtocols
	if gitcache.GitAllowLocalRepos() {
		allowProtocols = gitcache.GitLocalAllowedProtocols
	}
	cmd.Env = append(gitSafeEnv(os.Environ()), "GIT_CONFIG_GLOBAL=/dev/null",
		"GIT_NO_LAZY_FETCH=1", "GIT_TERMINAL_PROMPT=0", "GIT_ALLOW_PROTOCOL="+allowProtocols)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		cancel()
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		cancel()
		_ = stdin.Close()
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		cancel()
		_ = stdin.Close()
		_ = stdout.Close()
		return nil, err
	}
	return &catFileProcess{
		cmd:    cmd,
		cancel: cancel,
		stdin:  stdin,
		stdout: bufio.NewReaderSize(stdout, 64*1024),
	}, nil
}

func (p *catFileProcess) close() {
	if p == nil {
		return
	}
	p.cancel()
	_ = p.stdin.Close()
	_ = p.cmd.Wait()
}

func (b *catFileBatch) isClosed() bool {
	select {
	case <-b.closed:
		return true
	default:
		return false
	}
}

func (b *catFileBatch) close() {
	b.procMu.Lock()
	if !b.isClosedFlag {
		b.isClosedFlag = true
		close(b.closed)
	}
	contentProc := b.content
	sizesProc := b.sizes
	b.procMu.Unlock()
	if contentProc != nil {
		contentProc.cancel()
	}
	if sizesProc != nil {
		sizesProc.cancel()
	}
	b.gate <- struct{}{}
	defer func() { <-b.gate }()
	b.procMu.Lock()
	contentProc = b.content
	sizesProc = b.sizes
	b.content, b.sizes = nil, nil
	b.procMu.Unlock()
	contentProc.close()
	sizesProc.close()
}

func (p *catFileProcess) blob(sha string, content bool) ([]byte, int64, error) {
	if _, err := io.WriteString(p.stdin, sha+"\n"); err != nil {
		return nil, -1, err
	}
	hdr, err := p.stdout.ReadString('\n')
	if err != nil {
		return nil, -1, err
	}
	fields := strings.Fields(hdr)
	if len(fields) == 2 && strings.EqualFold(fields[0], sha) && fields[1] == "missing" {
		return nil, -1, nil
	}
	if len(fields) != 3 || !strings.EqualFold(fields[0], sha) || fields[1] != "blob" {
		return nil, -1, fmt.Errorf("unexpected cat-file header %q", strings.TrimSpace(hdr))
	}
	size, err := strconv.ParseInt(fields[2], 10, 64)
	if err != nil || size < 0 {
		return nil, -1, fmt.Errorf("invalid cat-file size %q", fields[2])
	}
	if !content {
		return nil, size, nil
	}
	buf := make([]byte, size)
	if _, err := io.ReadFull(p.stdout, buf); err != nil {
		return nil, -1, err
	}
	if end, err := p.stdout.ReadByte(); err != nil || end != '\n' {
		return nil, -1, fmt.Errorf("invalid cat-file record terminator")
	}
	return buf, size, nil
}

func (b *catFileBatch) query(ctx context.Context, sha string, content bool) ([]byte, int64, error) {
	if !isGitObjectID(sha) {
		return nil, -1, fmt.Errorf("invalid blob object ID")
	}
	select {
	case b.gate <- struct{}{}:
		defer func() { <-b.gate }()
	case <-ctx.Done():
		return nil, -1, ctx.Err()
	case <-b.closed:
		return nil, -1, errGitRuntimeStopped
	}
	if err := ctx.Err(); err != nil {
		return nil, -1, err
	}
	if b.isClosed() {
		return nil, -1, errGitRuntimeStopped
	}
	b.procMu.Lock()
	slot, option := &b.sizes, "--batch-check"
	if content {
		slot, option = &b.content, "--batch"
	}
	p := *slot
	b.procMu.Unlock()

	if p == nil {
		proc, err := startCatFileProc(b.gitDir, option)
		if err != nil {
			return nil, -1, err
		}
		b.procMu.Lock()
		if b.isClosedFlag {
			b.procMu.Unlock()
			proc.close()
			return nil, -1, errGitRuntimeStopped
		}
		*slot = proc
		b.procMu.Unlock()
		p = proc
	}
	stopCancel := context.AfterFunc(ctx, p.cancel)
	data, size, err := p.blob(sha, content)
	if !stopCancel() || err != nil || ctx.Err() != nil || b.isClosed() {
		b.procMu.Lock()
		if *slot == p {
			*slot = nil
		}
		b.procMu.Unlock()
		p.close()
	}
	if b.isClosed() {
		return nil, -1, errGitRuntimeStopped
	}
	if ctx.Err() != nil {
		return nil, -1, ctx.Err()
	}
	return data, size, err
}

func (g *FS) batchReaderFor(gitDir string) *catFileBatch {
	if g == nil || gitDir == "" {
		return nil
	}
	g.backgroundMu.Lock()
	defer g.backgroundMu.Unlock()
	if g.stopping {
		return nil
	}
	g.batchMu.Lock()
	defer g.batchMu.Unlock()
	if g.batchReaders == nil {
		g.batchReaders = make(map[string]*catFileBatch)
	}
	if b, ok := g.batchReaders[gitDir]; ok {
		return b
	}
	b := &catFileBatch{gitDir: gitDir, closed: make(chan struct{}), gate: make(chan struct{}, 1)}
	g.batchReaders[gitDir] = b
	return b
}

func (g *FS) evictBatchReader(gitDir string) {
	if g == nil || gitDir == "" {
		return
	}
	g.batchMu.Lock()
	var b *catFileBatch
	if g.batchReaders != nil {
		b = g.batchReaders[gitDir]
		delete(g.batchReaders, gitDir)
	}
	g.batchMu.Unlock()
	if b != nil {
		b.close()
	}
}

func (g *FS) closeBatchReaders() {
	if g == nil {
		return
	}
	g.batchMu.Lock()
	readers := g.batchReaders
	g.batchReaders = nil
	g.batchMu.Unlock()
	for _, b := range readers {
		b.close()
	}
}

func (g *FS) resolveWorkspaceGitDir(w *workspace) string {
	if dir, ok := g.checkpointGitDir(w); ok {
		return dir
	}
	return g.gitDirFor(w.rootPath())
}

/* Blob Materialization Entry Points */

func (g *FS) materializeTreeEntry(ctx context.Context, w *workspace, head, rel, sha string) ([]byte, error) {
	if !isGitObjectID(sha) {
		return nil, fmt.Errorf("git: invalid tree node object ID")
	}
	if d, ok := g.cachedBlob(w.id + ":" + sha); ok {
		return d, nil
	}
	if g.localRoot != "" {
		if ctx == nil {
			ctx = context.Background()
		}
		if head != "" {
			if rel != "" {
				if data, ok, err := gitcache.ReadTreeFile(ctx, g.localRoot, w.id, head, rel, 0, -1); err == nil && ok {
					g.cacheBlob(w.id+":"+sha, data)
					return data, nil
				}
			}
			if data, ok, err := gitcache.ReadBlob(ctx, g.localRoot, w.id, head, sha, 0, -1); err == nil && ok {
				g.cacheBlob(w.id+":"+sha, data)
				return data, nil
			}
		}
	}
	return g.materializeBlob(ctx, w, sha)
}

func (g *FS) materializeBlob(ctx context.Context, w *workspace, sha string) ([]byte, error) {
	if !isGitObjectID(sha) {
		return nil, fmt.Errorf("git: invalid tree node object ID")
	}
	if d, ok := g.cachedBlob(w.id + ":" + sha); ok {
		return d, nil
	}
	if g.localRoot == "" {
		return nil, inofs.ErrNotFound
	}
	gitDir := g.resolveWorkspaceGitDir(w)
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	data, err := g.blobReads.do(ctx, w.id+":"+sha, func() ([]byte, error) {
		if info, statErr := os.Stat(gitDir); statErr == nil && info.IsDir() {
			if b := g.batchReaderFor(gitDir); b != nil {
				if data, size, berr := b.query(ctx, sha, true); berr == nil && size >= 0 {
					return data, nil
				}
			}
		}
		return g.readGitBlobObject(ctx, gitDir, sha, "blob")
	})
	if err == nil {
		g.cacheBlob(w.id+":"+sha, data)
	}
	return data, err
}

func (g *FS) resolveTreeNodeSize(ctx context.Context, w *workspace, head, rel, sha string) int64 {
	if g.localRoot != "" {
		if ctx == nil {
			ctx = context.Background()
		}
		if head != "" {
			if rel != "" {
				if sz, ok, err := gitcache.StatTreeFile(ctx, g.localRoot, w.id, head, rel); err == nil && ok {
					return sz
				}
			}
			if sz, ok, err := gitcache.StatBlob(ctx, g.localRoot, w.id, head, sha); err == nil && ok {
				return sz
			}
		}
	}
	if sz := g.blobSize(ctx, w, sha); sz >= 0 {
		return sz
	}
	if g.localRoot != "" && !w.isRestoreLatched() && (ctx == nil || ctx.Err() == nil) {
		if err := g.ensureWorkspaceState(ctx, w); err == nil {
			return g.blobSize(ctx, w, sha)
		}
	}
	return -1
}

func (g *FS) blobSize(ctx context.Context, w *workspace, sha string) int64 {
	if g.localRoot == "" || !isGitObjectID(sha) {
		return -1
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	gitDir := g.resolveWorkspaceGitDir(w)
	if info, statErr := os.Stat(gitDir); statErr == nil && info.IsDir() {
		if b := g.batchReaderFor(gitDir); b != nil {
			if _, sz, err := b.query(ctx, sha, false); err == nil && sz >= 0 {
				return sz
			}
		}
	}
	out, err := g.readGitBlobObject(ctx, gitDir, sha, "-s")
	if err != nil {
		return -1
	}
	size, err := strconv.ParseInt(strings.TrimSpace(string(out)), 10, 64)
	if err != nil || size < 0 {
		return -1
	}
	return size
}

func (g *FS) readGitBlobObject(ctx context.Context, gitDir, sha, mode string) ([]byte, error) {
	var out []byte
	err := g.runForeground(ctx, func(ctx context.Context) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		allowProtocols := gitcache.GitAllowedProtocols
		if gitcache.GitAllowLocalRepos() {
			allowProtocols = gitcache.GitLocalAllowedProtocols
		}
		cmd := newGitCommandContext(ctx, "--git-dir", gitDir, "cat-file", mode, sha)
		cmd.Env = append(gitSafeEnv(os.Environ()), "GIT_CONFIG_GLOBAL=/dev/null", "GIT_TERMINAL_PROMPT=0", "GIT_ALLOW_PROTOCOL="+allowProtocols)
		var err error
		out, err = cmd.Output()
		return err
	})
	return out, err
}
