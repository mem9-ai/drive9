package localize

import (
	"os"
	"path/filepath"
	"strings"

	"github.com/mem9-ai/drive9/pkg/pathutil"
)

/* Transient SQLite WAL-Index (-shm) Sidecar Routing */

const maxSQLiteCandidateInos = 4096

func (l *LocalizeFS) noteDBOpen(viewPath string) {
	if viewPath == "" || pathutil.BaseName(viewPath) == "-shm" {
		return
	}
	l.openDBMu.Lock()
	defer l.openDBMu.Unlock()
	l.openDBs[viewPath]++
	if key, ok := sqliteSidecarParentKey(viewPath); ok {
		l.openDBs[key]++
	}
}

func (l *LocalizeFS) noteDBClose(viewPath string) {
	if viewPath == "" || pathutil.BaseName(viewPath) == "-shm" {
		return
	}
	l.openDBMu.Lock()
	defer l.openDBMu.Unlock()
	if n := l.openDBs[viewPath]; n <= 1 {
		delete(l.openDBs, viewPath)
		delete(l.unlinked, viewPath)
	} else {
		l.openDBs[viewPath] = n - 1
	}
	if key, ok := sqliteSidecarParentKey(viewPath); ok {
		if n := l.openDBs[key]; n <= 1 {
			delete(l.openDBs, key)
			delete(l.unlinked, key)
		} else {
			l.openDBs[key] = n - 1
		}
	}
}

func (l *LocalizeFS) noteUnlinked(viewPath string) {
	if viewPath == "" {
		return
	}
	l.openDBMu.Lock()
	defer l.openDBMu.Unlock()
	if l.openDBs[viewPath] > 0 {
		l.unlinked[viewPath] = true
	}
}

func (l *LocalizeFS) wasUnlinked(viewPath string) bool {
	l.openDBMu.Lock()
	defer l.openDBMu.Unlock()
	return l.unlinked[viewPath]
}

// transientFor routes SQLite WAL-index scratch files (*-shm) to the transient
// plane while the database (or one of its -wal/-journal sidecars) has an open
// handle. Matches pkg/extensions/localize/transient.go verbatim.
func (l *LocalizeFS) transientFor(viewPath string, dirHint bool) *overlay {
	if l.transient == nil || dirHint || reservedViewPath(viewPath) {
		return nil
	}
	name := pathutil.BaseName(viewPath)
	if name == "-shm" || !strings.HasSuffix(name, "-shm") {
		return nil
	}
	key := strings.TrimSuffix(viewPath, "-shm")
	l.openDBMu.Lock()
	defer l.openDBMu.Unlock()
	if l.openDBs[key] > 0 {
		return l.transient
	}
	return nil
}

// transientEntryCount counts entries in the transient backing root; returns -1
// when the root cannot be read.
func (l *LocalizeFS) transientEntryCount() int {
	if l.transient == nil {
		return 0
	}
	entries, err := os.ReadDir(l.transient.Root())
	if err != nil {
		if os.IsNotExist(err) {
			return 0
		}
		return -1
	}
	return len(entries)
}

func (l *LocalizeFS) pruneTransientParents(viewPath string) {
	if l.transient == nil {
		return
	}
	abs, err := l.transient.abs(viewPath)
	if err != nil {
		return
	}
	root := filepath.Clean(l.transient.Root())
	for dir := filepath.Dir(abs); dir != root && strings.HasPrefix(dir, root+string(os.PathSeparator)); dir = filepath.Dir(dir) {
		if err := os.Remove(dir); err != nil {
			break
		}
	}
}

func (l *LocalizeFS) clearTransientRoot() {
	if l.transient == nil {
		return
	}
	entries, err := os.ReadDir(l.transient.Root())
	if err != nil {
		return
	}
	for _, e := range entries {
		_ = os.RemoveAll(filepath.Join(l.transient.Root(), e.Name()))
	}
}

func sqliteSidecarParentKey(viewPath string) (string, bool) {
	name := pathutil.BaseName(viewPath)
	if name == "-wal" || name == "-journal" {
		return "", false
	}
	for _, suffix := range []string{"-wal", "-journal"} {
		if strings.HasSuffix(name, suffix) {
			return strings.TrimSuffix(viewPath, suffix), true
		}
	}
	return "", false
}

// isSQLiteDBOrSidecarName identifies remote SQLite database and WAL/journal
// files so Open(ino, flags) can activate transient -shm routing without a
// general remote file InodeToPath table.
func isSQLiteDBOrSidecarName(name string) bool {
	lower := strings.ToLower(name)
	for _, ext := range []string{".db", ".db3", ".sqlite", ".sqlite3"} {
		if len(lower) > len(ext) && strings.HasSuffix(lower, ext) {
			return true
		}
	}
	if name != "-wal" && strings.HasSuffix(name, "-wal") {
		return true
	}
	if name != "-journal" && strings.HasSuffix(name, "-journal") {
		return true
	}
	return false
}

func (l *LocalizeFS) trackSQLiteCandidate(ino uint64, viewPath string) {
	if l.transient == nil || IsLocalIno(ino) || viewPath == "" {
		return
	}
	l.sqliteMu.Lock()
	if len(l.sqliteCandidates) >= maxSQLiteCandidateInos {
		clear(l.sqliteCandidates)
	}
	l.sqliteCandidates[ino] = viewPath
	l.sqliteMu.Unlock()
}

func (l *LocalizeFS) lookupSQLiteCandidate(ino uint64) (string, bool) {
	if l.transient == nil || IsLocalIno(ino) {
		return "", false
	}
	l.sqliteMu.RLock()
	p, ok := l.sqliteCandidates[ino]
	l.sqliteMu.RUnlock()
	return p, ok
}

func (l *LocalizeFS) forgetSQLiteCandidatePath(viewPath string) {
	if l.transient == nil || viewPath == "" {
		return
	}
	prefix := strings.TrimSuffix(viewPath, "/") + "/"
	l.sqliteMu.Lock()
	for ino, p := range l.sqliteCandidates {
		if p == viewPath || strings.HasPrefix(p, prefix) {
			delete(l.sqliteCandidates, ino)
		}
	}
	l.sqliteMu.Unlock()
}

func (l *LocalizeFS) renameSQLiteCandidatePrefix(oldPath, newPath string) {
	if l.transient == nil || oldPath == "" || newPath == "" || oldPath == newPath {
		return
	}
	oldPrefix := strings.TrimSuffix(oldPath, "/") + "/"
	newPrefix := strings.TrimSuffix(newPath, "/") + "/"
	l.sqliteMu.Lock()
	for ino, p := range l.sqliteCandidates {
		if p == oldPath {
			l.sqliteCandidates[ino] = newPath
		} else if strings.HasPrefix(p, oldPrefix) {
			l.sqliteCandidates[ino] = newPrefix + strings.TrimPrefix(p, oldPrefix)
		}
	}
	l.sqliteMu.Unlock()
}
