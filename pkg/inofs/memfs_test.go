package inofs

import (
	"bytes"
	"context"
	"errors"
	"os"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

func TestToErrnoAndValidateName(t *testing.T) {
	cases := []struct {
		err  error
		want syscall.Errno
	}{
		{nil, 0},
		{ErrNotFound, syscall.ENOENT},
		{ErrExist, syscall.EEXIST},
		{ErrNotDir, syscall.ENOTDIR},
		{ErrIsDir, syscall.EISDIR},
		{ErrNotEmpty, syscall.ENOTEMPTY},
		{ErrPermission, syscall.EPERM},
		{ErrAccess, syscall.EACCES},
		{ErrInvalid, syscall.EINVAL},
		{ErrNameTooLong, syscall.ENAMETOOLONG},
		{ErrNoSys, syscall.ENOSYS},
		{ErrReadOnly, syscall.EROFS},
		{ErrNoSpace, syscall.ENOSPC},
		{ErrNoMem, syscall.ENOMEM},
		{ErrStale, syscall.ESTALE},
		{ErrAgain, syscall.EAGAIN},
		{ErrRange, syscall.ERANGE},
		{ErrTooBig, syscall.EFBIG},
		{ErrConflictRevision, syscall.EAGAIN},
		{ErrLayoutConflict, syscall.EAGAIN},
		{context.Canceled, syscall.EINTR},
		{context.DeadlineExceeded, syscall.ETIMEDOUT},
		{syscall.EBADF, syscall.EBADF},
		{errors.New("unknown"), syscall.EIO},
	}
	for _, tc := range cases {
		if got := ToErrno(tc.err); got != tc.want {
			t.Fatalf("ToErrno(%v) = %v, want %v", tc.err, got, tc.want)
		}
	}

	if err := ValidateName(""); !errors.Is(err, ErrInvalid) {
		t.Fatalf("empty name: got %v, want ErrInvalid", err)
	}
	if err := ValidateName("."); !errors.Is(err, ErrInvalid) {
		t.Fatalf("dot name: got %v, want ErrInvalid", err)
	}
	if err := ValidateName(".."); !errors.Is(err, ErrInvalid) {
		t.Fatalf("dotdot name: got %v, want ErrInvalid", err)
	}
	if err := ValidateName("a/b"); !errors.Is(err, ErrInvalid) {
		t.Fatalf("slash name: got %v, want ErrInvalid", err)
	}
	if err := ValidateName(strings.Repeat("x", MaxNameLen+1)); !errors.Is(err, ErrNameTooLong) {
		t.Fatalf("long name: got %v, want ErrNameTooLong", err)
	}
	if err := ValidateName(strings.Repeat("x", MaxNameLen)); err != nil {
		t.Fatalf("max name len: got %v, want nil", err)
	}
}

func TestEventHubAndBaseFS(t *testing.T) {
	hub := NewEventHub()
	initEpoch := hub.Epoch()

	var received []CacheEvent
	unsub := hub.Subscribe(func(ev CacheEvent) {
		received = append(received, ev)
	})
	if hub.SubscriberCount() != 1 {
		t.Fatalf("subscribers = %d, want 1", hub.SubscriberCount())
	}

	hub.Publish(CacheEvent{Kind: EventDataChanged, Ino: 42, KernelInvalidate: true})
	if hub.Epoch() <= initEpoch {
		t.Fatalf("epoch did not advance: %d <= %d", hub.Epoch(), initEpoch)
	}
	if len(received) != 1 || received[0].Ino != 42 || !received[0].KernelInvalidate {
		t.Fatalf("unexpected events: %+v", received)
	}

	unsub()
	unsub()
	if hub.SubscriberCount() != 0 {
		t.Fatalf("subscribers after unsub = %d, want 0", hub.SubscriberCount())
	}
	hub.Publish(CacheEvent{Kind: EventResetAll})
	if len(received) != 1 {
		t.Fatalf("received after unsub: %d", len(received))
	}

	m := NewMemFS()
	wrapped := &BaseFS{Inner: m}
	if _, ok := As[BatchCreator](wrapped); !ok {
		t.Fatalf("As[BatchCreator] failed to unwrap BaseFS")
	}
	if _, ok := As[EventSource](wrapped); !ok {
		t.Fatalf("As[EventSource] failed to unwrap BaseFS")
	}
	if _, ok := As[LockFS](wrapped); ok {
		t.Fatalf("As[LockFS] unexpectedly matched MemFS")
	}
}

func TestMemFSPosixSemantics(t *testing.T) {
	ctx := context.Background()
	fs := NewMemFS()

	// Create, write sparse, read, truncate, revision check.
	a, f, err := fs.Create(ctx, RootIno, "hello.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, _, err := fs.Create(ctx, RootIno, "hello.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL)); !errors.Is(err, ErrExist) {
		t.Fatalf("duplicate O_EXCL: got %v, want ErrExist", err)
	}
	if _, err := f.WriteAt(ctx, 4, []byte("world")); err != nil {
		t.Fatalf("sparse write: %v", err)
	}
	buf := make([]byte, 16)
	n, err := f.ReadAt(ctx, 0, buf)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if !bytes.Equal(buf[:n], []byte("\x00\x00\x00\x00world")) {
		t.Fatalf("sparse content = %q", buf[:n])
	}
	if n, err := f.ReadAt(ctx, 100, buf); err != nil || n != 0 {
		t.Fatalf("read past EOF = (%d, %v), want (0, nil)", n, err)
	}

	// SetAttr with wrong expected revision fails.
	sz := int64(5)
	if _, err := fs.SetAttr(ctx, a.Ino, SetAttrRequest{Size: &sz, ExpectedRevision: 999}); !errors.Is(err, ErrConflictRevision) {
		t.Fatalf("wrong revision: got %v, want ErrConflictRevision", err)
	}
	attr, err := fs.SetAttr(ctx, a.Ino, SetAttrRequest{Size: &sz})
	if err != nil || attr.Size != 5 {
		t.Fatalf("truncate: attr=%+v err=%v", attr, err)
	}
	_ = f.Release(ctx)

	// Hardlinks & unlink keep inode alive until nlink == 0.
	linked, err := fs.Link(ctx, a.Ino, RootIno, "hard.txt")
	if err != nil || linked.Nlink != 2 {
		t.Fatalf("link: attr=%+v err=%v", linked, err)
	}
	if err := fs.Unlink(ctx, RootIno, "hello.txt"); err != nil {
		t.Fatalf("unlink original: %v", err)
	}
	after, err := fs.GetAttr(ctx, a.Ino)
	if err != nil || after.Nlink != 1 {
		t.Fatalf("after first unlink: attr=%+v err=%v", after, err)
	}

	// Symlink & long target enforcement.
	if _, err := fs.Symlink(ctx, RootIno, "badlink", strings.Repeat("a", MaxPathLen+1)); !errors.Is(err, ErrNameTooLong) {
		t.Fatalf("long symlink target: got %v, want ErrNameTooLong", err)
	}
	if _, err := fs.Symlink(ctx, RootIno, strings.Repeat("b", MaxNameLen+1), "hard.txt"); !errors.Is(err, ErrNameTooLong) {
		t.Fatalf("long symlink name: got %v, want ErrNameTooLong", err)
	}
	sym, err := fs.Symlink(ctx, RootIno, "sym.txt", "hard.txt")
	if err != nil || sym.Kind != KindSymlink {
		t.Fatalf("symlink: attr=%+v err=%v", sym, err)
	}
	target, err := fs.ReadLink(ctx, sym.Ino)
	if err != nil || target != "hard.txt" {
		t.Fatalf("readlink: target=%q err=%v", target, err)
	}

	// Mkdir, Rename (NOREPLACE, EXCHANGE, cycle check), Rmdir.
	d1, err := fs.Mkdir(ctx, RootIno, "d1", 0o755)
	if err != nil {
		t.Fatalf("mkdir d1: %v", err)
	}
	d2, err := fs.Mkdir(ctx, d1.Ino, "d2", 0o755)
	if err != nil {
		t.Fatalf("mkdir d2: %v", err)
	}
	if err := fs.Rmdir(ctx, RootIno, "d1"); !errors.Is(err, ErrNotEmpty) {
		t.Fatalf("rmdir non-empty: got %v, want ErrNotEmpty", err)
	}
	if err := fs.Rename(ctx, RootIno, "d1", d2.Ino, "loop", 0); !errors.Is(err, ErrInvalid) {
		t.Fatalf("rename cycle: got %v, want ErrInvalid", err)
	}

	// RenameNoReplace & RenameExchange.
	f1, _, err := fs.Create(ctx, RootIno, "f1", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create f1: %v", err)
	}
	f2, _, err := fs.Create(ctx, RootIno, "f2", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create f2: %v", err)
	}
	if err := fs.Rename(ctx, RootIno, "f1", RootIno, "f2", RenameNoReplace); !errors.Is(err, ErrExist) {
		t.Fatalf("rename noreplace: got %v, want ErrExist", err)
	}
	if err := fs.Rename(ctx, RootIno, "f1", RootIno, "f2", RenameExchange); err != nil {
		t.Fatalf("rename exchange: %v", err)
	}
	gotF1, err := fs.Lookup(ctx, RootIno, "f1")
	if err != nil || gotF1.Ino != f2.Ino {
		t.Fatalf("post-exchange f1 ino = %d, want %d (err=%v)", gotF1.Ino, f2.Ino, err)
	}
	gotF2, err := fs.Lookup(ctx, RootIno, "f2")
	if err != nil || gotF2.Ino != f1.Ino {
		t.Fatalf("post-exchange f2 ino = %d, want %d (err=%v)", gotF2.Ino, f1.Ino, err)
	}

	// BatchCreate, WriteSegments, BatchRead, Fallocate.
	mt := time.Unix(1700000000, 0)
	res, err := fs.BatchCreate(ctx, []BatchCreateItem{
		{ParentIno: RootIno, Name: "b1", Kind: KindRegular, Mode: 0o644, Data: []byte("abc"), Mtime: &mt},
		{ParentIno: RootIno, Name: "b2", Kind: KindRegular, Mode: 0o644, Data: []byte("def")},
	})
	if err != nil || len(res) != 2 || res[0].Err != nil || res[1].Err != nil {
		t.Fatalf("batch create: res=%+v err=%v", res, err)
	}
	expSize := int64(10)
	wAttr, err := fs.WriteSegments(ctx, res[0].Attr.Ino, []WriteSegment{
		{Offset: 0, Data: []byte("01234")},
		{Offset: 7, Data: []byte("789")},
	}, &expSize)
	if err != nil || wAttr.Size != 10 {
		t.Fatalf("write segments: attr=%+v err=%v", wAttr, err)
	}
	if err := fs.Fallocate(ctx, res[0].Attr.Ino, 2, 2, FallocKeepSize|FallocPunchHole); err != nil {
		t.Fatalf("fallocate punch hole: %v", err)
	}
	br, err := fs.BatchRead(ctx, []uint64{res[0].Attr.Ino, res[1].Attr.Ino})
	if err != nil {
		t.Fatalf("batch read: %v", err)
	}
	wantB1 := []byte{'0', '1', 0, 0, '4', 0, 0, '7', '8', '9'}
	if !bytes.Equal(br[res[0].Attr.Ino], wantB1) {
		t.Fatalf("b1 = %v, want %v", br[res[0].Attr.Ino], wantB1)
	}
	if !bytes.Equal(br[res[1].Attr.Ino], []byte("def")) {
		t.Fatalf("b2 = %q, want def", br[res[1].Attr.Ino])
	}

	// Concurrent safety smoke test.
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			name := "conc-" + string(rune('a'+id))
			attr, f, err := fs.Create(ctx, RootIno, name, 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Errorf("conc create: %v", err)
				return
			}
			_, _ = f.WriteAt(ctx, 0, []byte("payload"))
			_, _ = fs.GetAttr(ctx, attr.Ino)
			_ = f.Release(ctx)
		}(i)
	}
	wg.Wait()
}

type plainFallocateWrapper struct {
	*MemFS
}

// plainNoFallocateFS exposes only core Filesystem (hiding MemFS.Fallocate) so
// ForwardFallocate exercises its generic fallback path.
type plainNoFallocateFS struct {
	BaseFS
}

func TestFallocateZeroRangeAndErrNotSup(t *testing.T) {
	ctx := context.Background()
	if got := ToErrno(ErrNotSup); got != syscall.EOPNOTSUPP {
		t.Fatalf("ToErrno(ErrNotSup) = %v, want EOPNOTSUPP", got)
	}

	callerCtx := WithCallerPID(ctx, 1234, 5678, 999)
	c, ok := CallerFrom(callerCtx)
	if !ok || !c.Valid || c.UID != 1234 || c.GID != 5678 || c.PID != 999 {
		t.Fatalf("CallerFrom = (%+v, %v), want UID=1234 GID=5678 PID=999", c, ok)
	}
	if _, ok := CallerFrom(context.Background()); ok {
		t.Fatal("expected CallerFrom on background context to return false")
	}

	for _, tc := range []struct {
		name string
		wrap func(*MemFS) Filesystem
	}{
		{name: "MemFS", wrap: func(m *MemFS) Filesystem { return m }},
		{name: "ForwardFallocateFallback", wrap: func(m *MemFS) Filesystem { return &plainNoFallocateFS{BaseFS: BaseFS{Inner: m}} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := NewMemFS()
			fs := tc.wrap(mem)
			attr, f, err := fs.Create(ctx, RootIno, "z.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("create: %v", err)
			}
			if _, err := f.WriteAt(ctx, 0, []byte("0123456789")); err != nil {
				t.Fatalf("write: %v", err)
			}
			_ = f.Release(ctx)

			// FallocZeroRange | FallocKeepSize zeroes [2, 6) without extending past EOF.
			if err := ForwardFallocate(ctx, fs, attr.Ino, 2, 12, FallocZeroRange|FallocKeepSize); err != nil {
				t.Fatalf("zero_range keep_size: %v", err)
			}
			st, err := fs.GetAttr(ctx, attr.Ino)
			if err != nil || st.Size != 10 {
				t.Fatalf("size after zero_range|keep_size = %d (err=%v), want 10", st.Size, err)
			}
			buf := make([]byte, 16)
			n, err := fs.ReadAt(ctx, attr.Ino, 0, buf)
			if err != nil || n != 10 || !bytes.Equal(buf[:n], []byte{'0', '1', 0, 0, 0, 0, 0, 0, 0, 0}) {
				t.Fatalf("after zero_range|keep_size: %v (err=%v)", buf[:n], err)
			}

			// Restore content, then FallocZeroRange without KeepSize zeroes [1, 4) and grows to 14.
			if _, err := fs.WriteAt(ctx, attr.Ino, 0, []byte("abcdefghij")); err != nil {
				t.Fatalf("rewrite: %v", err)
			}
			if err := ForwardFallocate(ctx, fs, attr.Ino, 1, 13, FallocZeroRange); err != nil {
				t.Fatalf("zero_range grow: %v", err)
			}
			st, err = fs.GetAttr(ctx, attr.Ino)
			if err != nil || st.Size != 14 {
				t.Fatalf("size after zero_range grow = %d (err=%v), want 14", st.Size, err)
			}
			n, err = fs.ReadAt(ctx, attr.Ino, 0, buf)
			want := append([]byte{'a'}, make([]byte, 13)...)
			if err != nil || n != 14 || !bytes.Equal(buf[:n], want) {
				t.Fatalf("after zero_range grow: %v (err=%v)", buf[:n], err)
			}

			// Unsupported fallocate modes must return ErrNotSup (EOPNOTSUPP), NEVER ErrNoSys (ENOSYS).
			for _, badMode := range []uint32{0x08, 0x20, 0x40, 0x80, FallocPunchHole | FallocZeroRange} {
				err := ForwardFallocate(ctx, fs, attr.Ino, 0, 4, badMode)
				if !errors.Is(err, ErrNotSup) || errors.Is(err, ErrNoSys) {
					t.Fatalf("mode %#x: err = %v, want ErrNotSup (never ErrNoSys)", badMode, err)
				}
			}
		})
	}
	_ = plainFallocateWrapper{}
}
