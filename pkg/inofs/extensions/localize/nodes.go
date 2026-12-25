package localize

import (
	"errors"
	iofs "io/fs"
	"strings"
	"sync"

	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* Local Inode Table (Overlay + Transient Planes) */

type localPlane uint8

const (
	planeRemote localPlane = iota
	planeOverlay
	planeTransient
)

type planePathKey struct {
	plane localPlane
	path  string
}

type planeHostKey struct {
	plane localPlane
	id    fileIdentity
}

type localNode struct {
	ino       uint64
	plane     localPlane
	paths     []string
	hostID    fileIdentity
	hasHostID bool
	openFiles map[*localFile]struct{}
}

type localNodeSnapshot struct {
	ino          uint64
	plane        localPlane
	path         string
	paths        []string
	openAny      *localFile
	openReadable *localFile
	openWritable *localFile
	unlinked     bool
}

type localTable struct {
	mu               sync.RWMutex
	nextOverlaySeq   uint64
	nextTransientSeq uint64
	byIno            map[uint64]*localNode
	byPath           map[planePathKey]*localNode
	byHost           map[planeHostKey]*localNode
	onEvict          func(uint64)
}

func newLocalTable(onEvict func(uint64)) *localTable {
	return &localTable{
		nextOverlaySeq:   1,
		nextTransientSeq: 1,
		byIno:            make(map[uint64]*localNode),
		byPath:           make(map[planePathKey]*localNode),
		byHost:           make(map[planeHostKey]*localNode),
		onEvict:          onEvict,
	}
}

func (t *localTable) allocInoLocked(plane localPlane) uint64 {
	if plane == planeTransient {
		ino := inofs.LocalInoBase | transientInoSubBit | t.nextTransientSeq
		t.nextTransientSeq++
		return ino
	}
	ino := inofs.LocalInoBase | t.nextOverlaySeq
	t.nextOverlaySeq++
	return ino
}

// resolve returns the stable local inode for (plane, viewPath), reusing an
// existing inode for the same path or same host (dev, ino) hardlink target.
func (t *localTable) resolve(plane localPlane, viewPath string, info iofs.FileInfo) uint64 {
	hostID, hasHostID := hostFileIdentity(info)
	pk := planePathKey{plane: plane, path: viewPath}

	var evicted uint64
	t.mu.Lock()
	if node, ok := t.byPath[pk]; ok {
		if hasHostID && node.hasHostID && node.hostID != hostID {
			evicted, _ = t.detachPathLocked(node, viewPath)
		} else {
			if hasHostID && !node.hasHostID {
				node.hostID = hostID
				node.hasHostID = true
				t.byHost[planeHostKey{plane: plane, id: hostID}] = node
			}
			ino := node.ino
			t.mu.Unlock()
			return ino
		}
	}

	if hasHostID {
		hk := planeHostKey{plane: plane, id: hostID}
		if node, ok := t.byHost[hk]; ok {
			if !info.IsDir() && backingLinkCount(info) > 1 {
				t.addPathLocked(node, viewPath)
				ino := node.ino
				t.mu.Unlock()
				if evicted != 0 && t.onEvict != nil {
					t.onEvict(evicted)
				}
				return ino
			}
			// A recycled host (dev, ino) with Nlink <= 1 (or any directory)
			// cannot be a hardlink to an existing path; evict the stale host
			// mapping left by an in-flight Unlink/Rmdir before allocating a
			// fresh local inode.
			node.hasHostID = false
			delete(t.byHost, hk)
		}
	}

	ino := t.allocInoLocked(plane)
	node := &localNode{
		ino:       ino,
		plane:     plane,
		paths:     []string{viewPath},
		hostID:    hostID,
		hasHostID: hasHostID,
	}
	t.byIno[ino] = node
	t.byPath[pk] = node
	if hasHostID {
		t.byHost[planeHostKey{plane: plane, id: hostID}] = node
	}
	t.mu.Unlock()
	if evicted != 0 && t.onEvict != nil {
		t.onEvict(evicted)
	}
	return ino
}

// addAlias binds newPath to an existing local inode (hardlink creation).
func (t *localTable) addAlias(ino uint64, newPath string, info iofs.FileInfo) {
	hostID, hasHostID := hostFileIdentity(info)

	var evicted uint64
	t.mu.Lock()
	node, ok := t.byIno[ino]
	if !ok {
		t.mu.Unlock()
		return
	}
	if hasHostID && !node.hasHostID {
		node.hostID = hostID
		node.hasHostID = true
		t.byHost[planeHostKey{plane: node.plane, id: hostID}] = node
	}
	pk := planePathKey{plane: node.plane, path: newPath}
	if prev, exists := t.byPath[pk]; exists && prev != node {
		evicted, _ = t.detachPathLocked(prev, newPath)
	}
	t.addPathLocked(node, newPath)
	t.mu.Unlock()
	if evicted != 0 && t.onEvict != nil {
		t.onEvict(evicted)
	}
}

func (t *localTable) addPathLocked(node *localNode, viewPath string) {
	pk := planePathKey{plane: node.plane, path: viewPath}
	t.byPath[pk] = node
	for _, existing := range node.paths {
		if existing == viewPath {
			return
		}
	}
	node.paths = append(node.paths, viewPath)
}

func (t *localTable) detachPathLocked(node *localNode, viewPath string) (uint64, bool) {
	pk := planePathKey{plane: node.plane, path: viewPath}
	if t.byPath[pk] == node {
		delete(t.byPath, pk)
	}
	for i, existing := range node.paths {
		if existing == viewPath {
			node.paths = append(node.paths[:i], node.paths[i+1:]...)
			break
		}
	}
	return t.gcNodeLocked(node)
}

func (t *localTable) gcNodeLocked(node *localNode) (uint64, bool) {
	if len(node.paths) > 0 || len(node.openFiles) > 0 {
		return 0, false
	}
	delete(t.byIno, node.ino)
	if node.hasHostID {
		hk := planeHostKey{plane: node.plane, id: node.hostID}
		if t.byHost[hk] == node {
			delete(t.byHost, hk)
		}
	}
	return node.ino, true
}

func (t *localTable) snapshot(ino uint64) (localNodeSnapshot, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()

	node, ok := t.byIno[ino]
	if !ok {
		return localNodeSnapshot{}, false
	}
	snap := localNodeSnapshot{
		ino:      node.ino,
		plane:    node.plane,
		unlinked: len(node.paths) == 0,
	}
	if len(node.paths) > 0 {
		snap.path = node.paths[0]
		if len(node.paths) > 1 {
			snap.paths = append([]string(nil), node.paths...)
		}
	}
	for lf := range node.openFiles {
		if snap.openAny == nil {
			snap.openAny = lf
		}
		if lf.readable && snap.openReadable == nil {
			snap.openReadable = lf
		}
		if lf.writable && snap.openWritable == nil {
			snap.openWritable = lf
		}
	}
	return snap, true
}

func (t *localTable) firstPath(ino uint64) string {
	t.mu.RLock()
	defer t.mu.RUnlock()
	node, ok := t.byIno[ino]
	if !ok || len(node.paths) == 0 {
		return ""
	}
	return node.paths[0]
}

func (t *localTable) attachOpenFile(ino uint64, lf *localFile) {
	t.mu.Lock()
	defer t.mu.Unlock()
	node, ok := t.byIno[ino]
	if !ok {
		return
	}
	if node.openFiles == nil {
		node.openFiles = make(map[*localFile]struct{}, 1)
	}
	node.openFiles[lf] = struct{}{}
}

func (t *localTable) detachOpenFile(ino uint64, lf *localFile) {
	t.mu.Lock()
	node, ok := t.byIno[ino]
	if !ok {
		t.mu.Unlock()
		return
	}
	delete(node.openFiles, lf)
	evicted, _ := t.gcNodeLocked(node)
	t.mu.Unlock()
	if evicted != 0 && t.onEvict != nil {
		t.onEvict(evicted)
	}
}

func (t *localTable) unlinkPath(plane localPlane, viewPath string) {
	var evicted uint64
	t.mu.Lock()
	pk := planePathKey{plane: plane, path: viewPath}
	if node, ok := t.byPath[pk]; ok {
		evicted, _ = t.detachPathLocked(node, viewPath)
	}
	t.mu.Unlock()
	if evicted != 0 && t.onEvict != nil {
		t.onEvict(evicted)
	}
}

func (t *localTable) unlinkPrefix(plane localPlane, prefixPath string) {
	prefix := strings.TrimSuffix(prefixPath, "/") + "/"
	var evicted []uint64
	t.mu.Lock()
	var targets []string
	for pk := range t.byPath {
		if pk.plane != plane {
			continue
		}
		if pk.path == prefixPath || strings.HasPrefix(pk.path, prefix) {
			targets = append(targets, pk.path)
		}
	}
	for _, p := range targets {
		pk := planePathKey{plane: plane, path: p}
		if node, ok := t.byPath[pk]; ok {
			if ev, ok := t.detachPathLocked(node, p); ok {
				evicted = append(evicted, ev)
			}
		}
	}
	t.mu.Unlock()
	if t.onEvict != nil {
		for _, ino := range evicted {
			t.onEvict(ino)
		}
	}
}

// renamePrefix moves all tracked local paths equal to oldPath or underneath it
// to newPath, keeping local inode numbers and open handles intact.
func (t *localTable) renamePrefix(plane localPlane, oldPath, newPath string) {
	if oldPath == newPath {
		return
	}
	oldPrefix := strings.TrimSuffix(oldPath, "/") + "/"
	newPrefix := strings.TrimSuffix(newPath, "/") + "/"

	var evicted uint64
	t.mu.Lock()

	srcNode := t.byPath[planePathKey{plane: plane, path: oldPath}]
	dstKey := planePathKey{plane: plane, path: newPath}
	if dstNode, ok := t.byPath[dstKey]; ok && dstNode != srcNode {
		evicted, _ = t.detachPathLocked(dstNode, newPath)
	}

	type move struct {
		oldP string
		newP string
		node *localNode
	}
	var moves []move
	for pk, node := range t.byPath {
		if pk.plane != plane {
			continue
		}
		if pk.path == oldPath {
			moves = append(moves, move{oldP: pk.path, newP: newPath, node: node})
		} else if strings.HasPrefix(pk.path, oldPrefix) {
			dst := newPrefix + strings.TrimPrefix(pk.path, oldPrefix)
			moves = append(moves, move{oldP: pk.path, newP: dst, node: node})
		}
	}
	for _, m := range moves {
		delete(t.byPath, planePathKey{plane: plane, path: m.oldP})
		for i, existing := range m.node.paths {
			if existing == m.oldP {
				m.node.paths[i] = m.newP
				break
			}
		}
	}
	for _, m := range moves {
		t.byPath[planePathKey{plane: plane, path: m.newP}] = m.node
	}
	t.mu.Unlock()
	if evicted != 0 && t.onEvict != nil {
		t.onEvict(evicted)
	}
}

func (t *localTable) openHandleCount() int {
	t.mu.RLock()
	defer t.mu.RUnlock()
	total := 0
	for _, node := range t.byIno {
		total += len(node.openFiles)
	}
	return total
}

func (t *localTable) closeAllOpenFiles() {
	t.mu.Lock()
	var handles []*localFile
	for _, node := range t.byIno {
		for lf := range node.openFiles {
			handles = append(handles, lf)
		}
	}
	t.mu.Unlock()
	for _, lf := range handles {
		_ = lf.closeUnderlying()
	}
}

/* Lightweight Directory-Only Remote Path Cache */

// dirCache maps ONLY remote directory inodes to their canonical view paths
// (with inofs.RootIno -> "/"). Remote regular files and symlinks are never
// stored here.
type dirCache struct {
	mu        sync.RWMutex
	dirPaths  map[uint64]string
	pathToIno map[string]uint64
}

func newDirCache() *dirCache {
	return &dirCache{
		dirPaths:  map[uint64]string{inofs.RootIno: "/"},
		pathToIno: map[string]uint64{"/": inofs.RootIno},
	}
}

func (d *dirCache) pathOf(ino uint64) (string, bool) {
	if ino == inofs.RootIno {
		return "/", true
	}
	if IsLocalIno(ino) {
		return "", false
	}
	d.mu.RLock()
	p, ok := d.dirPaths[ino]
	d.mu.RUnlock()
	return p, ok
}

func (d *dirCache) inoOf(viewPath string) (uint64, bool) {
	if viewPath == "/" || viewPath == "" {
		return inofs.RootIno, true
	}
	d.mu.RLock()
	ino, ok := d.pathToIno[viewPath]
	d.mu.RUnlock()
	return ino, ok
}

func (d *dirCache) record(ino uint64, viewPath string) {
	if ino == 0 || ino == inofs.RootIno || IsLocalIno(ino) || viewPath == "" || viewPath == "/" {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()

	if prevPath, ok := d.dirPaths[ino]; ok && prevPath != viewPath {
		if d.pathToIno[prevPath] == ino {
			delete(d.pathToIno, prevPath)
		}
	}
	if prevIno, ok := d.pathToIno[viewPath]; ok && prevIno != ino {
		if d.dirPaths[prevIno] == viewPath {
			delete(d.dirPaths, prevIno)
		}
	}
	d.dirPaths[ino] = viewPath
	d.pathToIno[viewPath] = ino
}

func (d *dirCache) removePrefix(viewPath string) {
	if viewPath == "" || viewPath == "/" {
		return
	}
	prefix := strings.TrimSuffix(viewPath, "/") + "/"
	d.mu.Lock()
	defer d.mu.Unlock()

	for ino, p := range d.dirPaths {
		if ino == inofs.RootIno {
			continue
		}
		if p == viewPath || strings.HasPrefix(p, prefix) {
			delete(d.dirPaths, ino)
			if d.pathToIno[p] == ino {
				delete(d.pathToIno, p)
			}
		}
	}
}

func (d *dirCache) renamePrefix(oldPath, newPath string) {
	if oldPath == "" || newPath == "" || oldPath == newPath || oldPath == "/" || newPath == "/" {
		return
	}
	oldPrefix := strings.TrimSuffix(oldPath, "/") + "/"
	newPrefix := strings.TrimSuffix(newPath, "/") + "/"

	d.mu.Lock()
	defer d.mu.Unlock()

	// Evict any replaced remote directory entries at newPath first.
	for ino, p := range d.dirPaths {
		if ino == inofs.RootIno {
			continue
		}
		if p == newPath || strings.HasPrefix(p, newPrefix) {
			delete(d.dirPaths, ino)
			if d.pathToIno[p] == ino {
				delete(d.pathToIno, p)
			}
		}
	}

	type update struct {
		ino  uint64
		oldP string
		newP string
	}
	var updates []update
	for ino, p := range d.dirPaths {
		if ino == inofs.RootIno {
			continue
		}
		if p == oldPath {
			updates = append(updates, update{ino: ino, oldP: p, newP: newPath})
		} else if strings.HasPrefix(p, oldPrefix) {
			updates = append(updates, update{ino: ino, oldP: p, newP: newPrefix + strings.TrimPrefix(p, oldPrefix)})
		}
	}
	for _, u := range updates {
		if d.pathToIno[u.oldP] == u.ino {
			delete(d.pathToIno, u.oldP)
		}
		d.dirPaths[u.ino] = u.newP
	}
	for _, u := range updates {
		d.pathToIno[u.newP] = u.ino
	}
}

func (d *dirCache) exchangePrefix(pathA, pathB string) {
	if pathA == "" || pathB == "" || pathA == pathB || pathA == "/" || pathB == "/" {
		return
	}
	prefixA := strings.TrimSuffix(pathA, "/") + "/"
	prefixB := strings.TrimSuffix(pathB, "/") + "/"

	d.mu.Lock()
	defer d.mu.Unlock()

	type update struct {
		ino  uint64
		oldP string
		newP string
	}
	var updates []update
	for ino, p := range d.dirPaths {
		if ino == inofs.RootIno {
			continue
		}
		switch {
		case p == pathA:
			updates = append(updates, update{ino: ino, oldP: p, newP: pathB})
		case strings.HasPrefix(p, prefixA):
			updates = append(updates, update{ino: ino, oldP: p, newP: prefixB + strings.TrimPrefix(p, prefixA)})
		case p == pathB:
			updates = append(updates, update{ino: ino, oldP: p, newP: pathA})
		case strings.HasPrefix(p, prefixB):
			updates = append(updates, update{ino: ino, oldP: p, newP: prefixA + strings.TrimPrefix(p, prefixB)})
		}
	}
	for _, u := range updates {
		if d.pathToIno[u.oldP] == u.ino {
			delete(d.pathToIno, u.oldP)
		}
		d.dirPaths[u.ino] = u.newP
	}
	for _, u := range updates {
		d.pathToIno[u.newP] = u.ino
	}
}

/* Sentinel Error Classification */

func isInofsSentinel(err error) bool {
	return errors.Is(err, inofs.ErrNotFound) ||
		errors.Is(err, inofs.ErrExist) ||
		errors.Is(err, inofs.ErrNotDir) ||
		errors.Is(err, inofs.ErrIsDir) ||
		errors.Is(err, inofs.ErrNotEmpty) ||
		errors.Is(err, inofs.ErrPermission) ||
		errors.Is(err, inofs.ErrAccess) ||
		errors.Is(err, inofs.ErrInvalid) ||
		errors.Is(err, inofs.ErrNameTooLong) ||
		errors.Is(err, inofs.ErrNoSys) ||
		errors.Is(err, inofs.ErrReadOnly) ||
		errors.Is(err, inofs.ErrNoSpace) ||
		errors.Is(err, inofs.ErrNoMem) ||
		errors.Is(err, inofs.ErrStale) ||
		errors.Is(err, inofs.ErrAgain) ||
		errors.Is(err, inofs.ErrRange) ||
		errors.Is(err, inofs.ErrTooBig) ||
		errors.Is(err, inofs.ErrConflictRevision) ||
		errors.Is(err, inofs.ErrLayoutConflict) ||
		errors.Is(err, inofs.ErrNoAttr) ||
		errors.Is(err, inofs.ErrDeadlock) ||
		errors.Is(err, inofs.ErrCrossDev) ||
		errors.Is(err, inofs.ErrBusy) ||
		errors.Is(err, inofs.ErrNXIO)
}
