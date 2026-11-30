package writeback

import (
	"context"
	"os"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
)

func chmodTestHandle(t *testing.T, ledger *staging.Staging) (*Writeback, *bufferingHandle) {
	t.Helper()
	w := &Writeback{opts: Options{Staging: ledger}, liveByPath: make(map[string]map[*bufferingHandle]struct{})}
	h := &bufferingHandle{w: w, path: "/mode", isNew: true, flags: uint32(syscall.O_RDWR)}
	w.track(h)
	return w, h
}

func TestChmodRejectsUnwritablePendingMetadata(t *testing.T) {
	for _, kind := range []string{"conflict", "journal-error", "cache-error", "cache-error-no-handle"} {
		t.Run(kind, func(t *testing.T) {
			ledger, err := staging.NewStaging(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(ledger.Close)
			w, h := chmodTestHandle(t, ledger)
			if kind == "cache-error-no-handle" {
				w.untrack(h)
			}
			if kind == "cache-error" || kind == "cache-error-no-handle" {
				cache, err := staging.NewWriteBackCache(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				if err := cache.PutWithBaseRevAndMode("/mode", []byte("x"), 1, staging.PendingNew, 0, 0o644, true); err != nil {
					t.Fatal(err)
				}
				metaPath := cache.MetaFile("/mode")
				if err := os.Remove(metaPath); err != nil {
					t.Fatal(err)
				}
				if err := os.Mkdir(metaPath, 0o700); err != nil {
					t.Fatal(err)
				}
				w.opts.Staging = nil
				w.wbCache = cache
			} else {
				if _, err := ledger.Pending.PutWithBaseRevAndMode("/mode", 1, staging.PendingNew, 0, 0o644, true); err != nil {
					t.Fatal(err)
				}
				if kind == "conflict" {
					if err := ledger.Pending.MarkConflict("/mode"); err != nil {
						t.Fatal(err)
					}
				} else {
					if err := ledger.Journal.Close(); err != nil {
						t.Fatal(err)
					}
				}
			}
			_, err = w.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/mode", HasMode: true, Mode: 0o755}, func(context.Context, *fs.Op) (fs.Result, error) {
				t.Error("metadata failure fell through to remote")
				return fs.Result{}, nil
			})
			if err == nil {
				t.Fatal("chmod silently accepted unpersisted or terminal metadata")
			}
			if kind == "conflict" {
				meta, _ := ledger.Pending.GetMeta("/mode")
				if meta.Mode != 0o644 {
					t.Fatal("chmod modified preserved conflict marker")
				}
			}
		})
	}
}

func TestChmodWaitingForPathLockDoesNotJournalReplacement(t *testing.T) {
	for _, change := range []string{"unlink", "rename", "close"} {
		for _, byFD := range []bool{false, true} {
			t.Run(change+"/fd="+map[bool]string{false: "false", true: "true"}[byFD], func(t *testing.T) {
				ledger, err := staging.NewStaging(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(ledger.Close)
				w, h := chmodTestHandle(t, ledger)
				if _, err := ledger.Pending.PutWithBaseRevAndMode("/mode", 1, staging.PendingNew, 0, 0o644, true); err != nil {
					t.Fatal(err)
				}
				entered, proceed := make(chan struct{}), make(chan struct{})
				w.testBeforeSetAttrPendingLock = func(string) { close(entered); <-proceed }
				op := &fs.Op{Kind: fs.OpSetAttr, Path: "/mode", HasMode: true, Mode: 0o755}
				if byFD {
					op.Handle = h
				}
				done := make(chan error, 1)
				go func() {
					_, err := w.Do(context.Background(), op, func(_ context.Context, actual *fs.Op) (fs.Result, error) {
						if byFD {
							t.Error("fd chmod followed recycled pathname")
						}
						if actual.Size != -1 {
							t.Error("path chmod also requested truncation")
						}
						return fs.Result{}, fs.StatusErrorOf(gofuse.Status(syscall.ENOENT))
					})
					done <- err
				}()
				select {
				case <-entered:
				case <-time.After(5 * time.Second):
					t.Fatal("chmod did not reach path lock")
				}
				switch change {
				case "unlink":
					w.markUnlinked("/mode", false)
				case "close":
					h.mu.Lock()
					h.closed = true
					h.mu.Unlock()
				default:
					w.retarget("/mode", "/moved")
				}
				ledger.Pending.Remove("/mode")
				if _, err := ledger.Pending.PutWithBaseRevAndMode("/mode", 1, staging.PendingNew, 0, 0o600, true); err != nil {
					t.Fatal(err)
				}
				close(proceed)
				select {
				case err := <-done:
					if byFD && change == "close" {
						if err == nil {
							t.Fatal("closed fd chmod silently succeeded")
						}
					} else if byFD && err != nil {
						t.Fatal(err)
					}
					if !byFD && !fs.IsNotFound(err) {
						t.Fatalf("path chmod error=%v, want not found", err)
					}
				case <-time.After(5 * time.Second):
					t.Fatal("chmod remained blocked")
				}
				meta, _ := ledger.Pending.GetMeta("/mode")
				if meta.Mode != 0o600 {
					t.Fatalf("replacement mode=%04o, want 0600", meta.Mode)
				}
			})
		}
	}
}

func TestDeferredChmodLeavesAnonymousModeLocal(t *testing.T) {
	h := &bufferingHandle{unlinked: true, pendingMode: 0o755, hasPendingMode: true}
	if err := h.applyPendingModeIfClean(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !h.hasPendingMode || h.pendingMode != 0o755 {
		t.Fatal("anonymous descriptor lost its local chmod")
	}
}

func TestPathChmodGuardReturnsObsoleteHandleToPathResolution(t *testing.T) {
	for _, change := range []string{"closed", "unlinked", "renamed"} {
		t.Run(change, func(t *testing.T) {
			h := &bufferingHandle{path: "/mode", pendingMode: 0o755, hasPendingMode: true}
			switch change {
			case "closed":
				h.closed = true
			case "unlinked":
				h.unlinked = true
			case "renamed":
				h.path = "/moved"
			}
			handled, err := h.applyPendingModeGuarded(context.Background(), true, "/mode")
			if err != nil || handled {
				t.Fatalf("obsolete handle handled pathname chmod: handled=%v err=%v", handled, err)
			}
			if !h.hasPendingMode || h.pendingMode != 0o755 {
				t.Fatal("obsolete handle consumed the pending mode")
			}
		})
	}
}
