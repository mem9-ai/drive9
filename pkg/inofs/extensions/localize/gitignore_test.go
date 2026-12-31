package localize

import (
	"context"
	"errors"
	"io"
	"syscall"
	"testing"

	"github.com/mem9-ai/drive9/pkg/inofs"
)

type ignoreProbeFS struct {
	*inofs.MemFS
	failLookup   string
	rejectLookup bool
	readErr      error
	readSize     int
	reads        int
}

func (f *ignoreProbeFS) Lookup(ctx context.Context, parent uint64, name string) (inofs.Attr, error) {
	if name == f.failLookup {
		f.failLookup = ""
		if reject := inofs.RouteQueryFrom(ctx); f.rejectLookup && reject != nil {
			reject(inofs.ErrAgain)
		}
		return inofs.Attr{}, syscall.EIO
	}
	return f.MemFS.Lookup(ctx, parent, name)
}

func (f *ignoreProbeFS) ReadAt(ctx context.Context, ino uint64, off int64, dst []byte) (int, error) {
	f.reads++
	if f.reads == 1 && f.readSize >= 0 {
		n, err := f.MemFS.ReadAt(ctx, ino, off, dst[:f.readSize])
		if err != nil {
			return n, err
		}
		return n, f.readErr
	}
	return f.MemFS.ReadAt(ctx, ino, off, dst)
}

func TestIgnoreRouteRetry(t *testing.T) {
	for _, tc := range []struct {
		name, lookup     string
		size             int
		readErr, wantErr error
	}{
		{"marker lookup", ".git", 0, nil, syscall.EIO},
		{"file lookup", ".gitignore", 0, nil, syscall.EIO},
		{"exclude parent lookup", "info", -1, nil, syscall.EIO},
		{"read", "", 0, syscall.EIO, syscall.EIO},
		{"partial", "", 2, syscall.EIO, syscall.EIO},
		{"early EOF", "", 2, io.EOF, io.ErrUnexpectedEOF},
		{"no progress", "", 0, nil, io.ErrUnexpectedEOF},
		{"missing after lookup", "", 0, inofs.ErrNotFound, inofs.ErrNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			inner := &ignoreProbeFS{MemFS: inofs.NewMemFS(), failLookup: tc.lookup, readSize: tc.size, readErr: tc.readErr}
			if _, err := inner.Mkdir(ctx, inofs.RootIno, ".git", 0755); err != nil {
				t.Fatal(err)
			}
			mustWriteFile(t, inner.MemFS, inofs.RootIno, ".gitignore", []byte("target\n"))
			l := mustNewLocalize(t, inner, Config{LocalRoot: t.TempDir(), Profile: "coding-agent", ApplyBuiltinDefaults: true})
			route := func() (string, error) { return l.SymlinkStorage(ctx, inofs.RootIno, "/target") }
			if got, err := route(); got != "" || !errors.Is(err, tc.wantErr) {
				t.Fatalf("first query: %q %v, want %v", got, err, tc.wantErr)
			}
			inner.readSize = -1
			if got, err := route(); got != "local-conditional" || err != nil {
				t.Fatalf("retry: %q %v", got, err)
			}
		})
	}
}

func TestIgnoreRouteCompleteReads(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		size       int
		err        error
		want       string
	}{
		{"missing", "", -1, nil, "remote-persistent"},
		{"empty", "", -1, nil, "remote-persistent"},
		{"short then complete", "target\n", 2, nil, "local-conditional"},
		{"complete with EOF", "target\n", 7, io.EOF, "local-conditional"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inner := &ignoreProbeFS{MemFS: inofs.NewMemFS(), readSize: tc.size, readErr: tc.err}
			if _, err := inner.Mkdir(t.Context(), inofs.RootIno, ".git", 0755); err != nil {
				t.Fatal(err)
			}
			if tc.name != "missing" {
				mustWriteFile(t, inner.MemFS, inofs.RootIno, ".gitignore", []byte(tc.body))
			}
			l := mustNewLocalize(t, inner, Config{LocalRoot: t.TempDir(), Profile: "coding-agent", ApplyBuiltinDefaults: true})
			if got, err := l.SymlinkStorage(t.Context(), inofs.RootIno, "/target"); got != tc.want || err != nil {
				t.Fatalf("route: %q %v, want %s", got, err, tc.want)
			}
		})
	}
}

func TestIgnoreRouteAfterOrdinaryReadFailure(t *testing.T) {
	ctx := t.Context()
	inner := &ignoreProbeFS{MemFS: inofs.NewMemFS(), readErr: syscall.EIO}
	if _, err := inner.Mkdir(ctx, inofs.RootIno, ".git", 0755); err != nil {
		t.Fatal(err)
	}
	mustWriteFile(t, inner.MemFS, inofs.RootIno, ".gitignore", []byte("target\n"))
	l := mustNewLocalize(t, inner, Config{LocalRoot: t.TempDir(), Profile: "coding-agent", ApplyBuiltinDefaults: true})
	if l.classifiesLocal(ctx, "/target", false) {
		t.Fatal("ordinary best-effort classification changed")
	}
	if got, err := l.SymlinkStorage(ctx, inofs.RootIno, "/target"); got != "local-conditional" || err != nil {
		t.Fatalf("query after failed ordinary read: %q %v", got, err)
	}
}

func TestRemoteParentRouteCause(t *testing.T) {
	ctx := t.Context()
	inner := &ignoreProbeFS{MemFS: inofs.NewMemFS()}
	l := mustNewLocalize(t, inner, Config{LocalRoot: t.TempDir(), Profile: "coding-agent", ApplyBuiltinDefaults: true, RemoteOnlyPatterns: []string{"**/node_modules/keep/**"}})
	parent, err := l.Mkdir(ctx, inofs.RootIno, "node_modules", 0755)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		failLookup string
		reject     bool
		want       error
	}{
		{"node_modules", true, inofs.ErrAgain},
		{"node_modules", false, syscall.EIO},
		{"", false, inofs.ErrNotFound},
	} {
		inner.failLookup, inner.rejectLookup = tc.failLookup, tc.reject
		if got, err := l.SymlinkStorage(ctx, parent.Ino, "/node_modules/keep"); got != "" || !errors.Is(err, tc.want) {
			t.Fatalf("route: %q %v, want %v", got, err, tc.want)
		}
	}
}
