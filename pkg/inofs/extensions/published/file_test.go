package published

import (
	"context"
	"errors"
	"os"
	"sync"
	"testing"

	"github.com/mem9-ai/drive9/pkg/inofs"
)

func TestFileWrappersBackingFDAndReleaseOnce(t *testing.T) {
	ctx := context.Background()
	main := newFakeMain()
	main.openFD = 42
	main.createFD = 55
	mainAttr := seedFile(t, main.mem, inofs.RootIno, "main.txt", "main")

	branch := newFakeBranch()
	branch.openFD = 77
	seedFile(t, branch.mem, inofs.RootIno, "pub.txt", "pub")
	r := newTestRouter(t, main, nil, branch)
	target, err := r.NewTarget(TargetSpec{FSID: "drive_a"})
	if err != nil {
		t.Fatalf("NewTarget: %v", err)
	}
	if err := r.ActivateTarget(target); err != nil {
		t.Fatalf("ActivateTarget: %v", err)
	}
	pubAttr, err := r.lookupInTarget(ctx, target, inofs.RootIno, "pub.txt")
	if err != nil {
		t.Fatalf("lookup pub.txt: %v", err)
	}

	mainFile, err := r.Open(ctx, mainAttr.Ino, uint32(os.O_RDONLY))
	if err != nil {
		t.Fatalf("Open Main: %v", err)
	}
	if mainFile.Ino() != mainAttr.Ino {
		t.Fatalf("Main wrapper Ino = %d, want %d", mainFile.Ino(), mainAttr.Ino)
	}
	mainFDP, ok := mainFile.(inofs.BackingFDProvider)
	if !ok {
		t.Fatal("Main file wrapper does not implement BackingFDProvider")
	}
	if fd, valid := mainFDP.BackingFD(); !valid || fd != 42 {
		t.Fatalf("Main BackingFD = (%d, %v), want (42, true)", fd, valid)
	}
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := mainFile.Release(ctx); err != nil {
				t.Errorf("Main Release: %v", err)
			}
		}()
	}
	wg.Wait()
	if got := main.fileReleases.Load(); got != 1 {
		t.Fatalf("Main inner Release calls = %d, want 1", got)
	}
	if _, valid := mainFDP.BackingFD(); valid {
		t.Fatal("Main BackingFD remained valid after Release")
	}

	created, createFile, err := r.Create(ctx, inofs.RootIno, "new.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("Create Main: %v", err)
	}
	if createFile.Ino() != created.Ino {
		t.Fatalf("Create wrapper Ino = %d, want %d", createFile.Ino(), created.Ino)
	}
	if fd, valid := createFile.(inofs.BackingFDProvider).BackingFD(); !valid || fd != 55 {
		t.Fatalf("Create BackingFD = (%d, %v), want (55, true)", fd, valid)
	}
	if err := createFile.Release(ctx); err != nil {
		t.Fatalf("Create Release: %v", err)
	}
	if err := createFile.Release(ctx); err != nil {
		t.Fatalf("second Create Release: %v", err)
	}
	if got := main.fileReleases.Load(); got != 2 {
		t.Fatalf("Main inner Release calls = %d, want 2", got)
	}

	pubFile, err := r.Open(ctx, pubAttr.Ino, uint32(os.O_RDONLY))
	if err != nil {
		t.Fatalf("Open Published: %v", err)
	}
	if pubFile.Ino() != pubAttr.Ino {
		t.Fatalf("Published wrapper Ino = %d, want global %d", pubFile.Ino(), pubAttr.Ino)
	}
	pubFDP, ok := pubFile.(inofs.BackingFDProvider)
	if !ok {
		t.Fatal("Published file wrapper does not implement BackingFDProvider")
	}
	if fd, valid := pubFDP.BackingFD(); !valid || fd != 77 {
		t.Fatalf("Published BackingFD = (%d, %v), want (77, true)", fd, valid)
	}
	if _, err := pubFile.WriteAt(ctx, 0, []byte("x")); !errors.Is(err, inofs.ErrReadOnly) {
		t.Fatalf("Published wrapper WriteAt = %v, want ErrReadOnly", err)
	}
	buf := make([]byte, 3)
	if n, err := pubFile.ReadAt(ctx, 0, buf); err != nil || n != 3 || string(buf) != "pub" {
		t.Fatalf("Published wrapper ReadAt = (%d, %q, %v)", n, buf[:n], err)
	}
	if m, _ := inspectMapping(r, pubAttr.Ino); m.openRefs != 1 || m.targetRefs != 2 {
		t.Fatalf("Published open refs = %+v, want openRefs=1 targetRefs=2", m)
	}
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := pubFile.Release(ctx); err != nil {
				t.Errorf("Published Release: %v", err)
			}
		}()
	}
	wg.Wait()
	if got := branch.fileReleases.Load(); got != 1 {
		t.Fatalf("branch inner Release calls = %d, want 1", got)
	}
	if _, valid := pubFDP.BackingFD(); valid {
		t.Fatal("Published BackingFD remained valid after Release")
	}
	if m, _ := inspectMapping(r, pubAttr.Ino); m.openRefs != 0 || m.targetRefs != 1 {
		t.Fatalf("Published refs after Release = %+v, want openRefs=0 targetRefs=1", m)
	}

	if _, err := r.Open(ctx, pubAttr.Ino, uint32(os.O_RDWR)); !errors.Is(err, inofs.ErrReadOnly) {
		t.Fatalf("writable Open Published = %v, want ErrReadOnly", err)
	}
	if _, _, err := r.Create(ctx, pubAttr.Ino, "child", 0o644, uint32(os.O_RDWR|os.O_CREATE)); !errors.Is(err, inofs.ErrReadOnly) {
		t.Fatalf("Create under Published = %v, want ErrReadOnly", err)
	}
}
