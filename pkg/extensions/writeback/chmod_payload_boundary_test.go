package writeback

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
)

func TestChmodRechecksLazyReplacementHandle(t *testing.T) {
	ledger, err := staging.NewStaging(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ledger.Close)
	w, old := chmodTestHandle(t, ledger)
	replacement := &bufferingHandle{w: w, path: "/mode", isNew: true, flags: uint32(syscall.O_RDWR)}
	var once sync.Once
	w.testBeforeSetAttrPendingLock = func(string) {
		once.Do(func() { old.mu.Lock(); old.unlinked = true; old.mu.Unlock(); w.track(replacement) })
	}
	_, err = w.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/mode", HasMode: true, Mode: 0o600}, func(context.Context, *fs.Op) (fs.Result, error) { return fs.Result{}, fs.StatusErrorOf(gofuse.ENOENT) })
	if err != nil {
		t.Fatal(err)
	}
	if !replacement.hasPendingMode || replacement.pendingMode != 0o600 || old.hasPendingMode {
		t.Fatal("chmod did not belong to the replacement handle")
	}
}

func TestPendingMetaTrackDoesNotTreatSiblingsAsDescendants(t *testing.T) {
	ledger, err := staging.NewStaging(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ledger.Close)
	gen, err := ledger.Pending.PutWithBaseRevAndMode("/mode", 1, staging.PendingOverwrite, 1, 0o640, true)
	if err != nil {
		t.Fatal(err)
	}
	meta, _ := ledger.Pending.GetMeta("/mode")
	meta.SupersedesPendingGen = gen
	meta.PutGeneration = gen + 1
	meta.Generation = gen + 1
	raw, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ledger.Pending.Dir(), staging.HashPath("/mode")+".meta"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := ledger.Pending.RecoverFromDisk(); err != nil {
		t.Fatal(err)
	}
	cache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := cache.PutWithBaseRevAndMode("/mode", []byte("y"), 1, staging.PendingOverwrite, 1, 0o600, true); err != nil {
		t.Fatal(err)
	}
	cm, _ := cache.GetMeta("/mode")
	if !cache.MarkSupersedesPendingGen("/mode", gen, cm.Generation) {
		t.Fatal("mark ancestor")
	}
	w, _ := chmodTestHandle(t, ledger)
	w.wbCache = cache
	got, source := w.pendingMetaTrack("/mode")
	if source != pendingGenQueue || got.PutGen() != meta.PutGen() {
		t.Fatalf("shared ancestor falsely preferred sibling: source=%v meta=%+v", source, got)
	}
}

type chmodCheckedContext struct {
	context.Context
	once    sync.Once
	checked chan struct{}
}

func (c *chmodCheckedContext) Err() error {
	err := c.Context.Err()
	c.once.Do(func() { close(c.checked) })
	return err
}
func TestUploaderCannotGrantLeaseAfterContextExpiresAtMutex(t *testing.T) {
	cache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	u := NewWriteBackUploader(nil, cache, 1)
	t.Cleanup(u.DrainAll)
	parent, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx := &chmodCheckedContext{Context: parent, checked: make(chan struct{})}
	u.inflightMu.Lock()
	done := make(chan error, 1)
	go func() {
		release, err := u.acquirePathContext(ctx, "/mode")
		if release != nil {
			release()
		}
		done <- err
	}()
	<-ctx.checked
	cancel()
	u.inflightMu.Unlock()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("issued lease past cancellation: %v", err)
	}
	if u.InFlight("/mode") {
		t.Fatal("lease leaked")
	}
}

func TestPendingModeOpenKeepsPayloadLineageAfterChmod(t *testing.T) {
	for _, hasMode := range []bool{true, false} {
		t.Run(map[bool]string{true: "mode", false: "no-mode"}[hasMode], func(t *testing.T) {
			ledger, err := staging.NewStaging(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(ledger.Close)
			if err := ledger.Shadow.WriteFull("/mode", []byte("x"), 0); err != nil {
				t.Fatal(err)
			}
			gen, err := ledger.Pending.PutWithBaseRevAndMode("/mode", 1, staging.PendingOverwrite, 1, 0o640, true)
			if err != nil {
				t.Fatal(err)
			}
			if err := ledger.Pending.UpdateMode("/mode", 0o600); err != nil {
				t.Fatal(err)
			}
			if !hasMode {
				meta, _ := ledger.Pending.GetMeta("/mode")
				meta.HasMode = false
				raw, err := json.Marshal(meta)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(ledger.Pending.Dir(), staging.HashPath("/mode")+".meta"), raw, 0o600); err != nil {
					t.Fatal(err)
				}
				if err := ledger.Pending.RecoverFromDisk(); err != nil {
					t.Fatal(err)
				}
			}
			w := &Writeback{opts: Options{Staging: ledger}, liveByPath: make(map[string]map[*bufferingHandle]struct{})}
			result, err := w.Do(context.Background(), &fs.Op{Kind: fs.OpCreate, Path: "/mode", Flags: uint32(syscall.O_RDONLY)}, func(context.Context, *fs.Op) (fs.Result, error) {
				t.Fatal("pending image reached backend")
				return fs.Result{}, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			h := result.Handle.(*bufferingHandle)
			if h.supersededPendingGen != gen {
				t.Fatalf("metadata revision used as payload lineage: %d want %d", h.supersededPendingGen, gen)
			}
			w.acknowledgeUploadedCreate("/mode", 2, gen, pendingGenQueue, 0)
			if h.baseRev != 2 {
				t.Fatalf("matching payload acknowledgement missed: %d", h.baseRev)
			}
		})
	}
}

func TestChmodQueueAppearsAfterNotFoundReportsWaitTimeout(t *testing.T) {
	cq := NewCommitQueue(nil, nil, nil, nil, 1, 8)
	t.Cleanup(cq.DrainAll)
	w := &Writeback{opts: Options{RemoteCommitWaitTimeout: time.Millisecond}, queue: cq}
	_, err := w.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/mode", HasMode: true, Mode: 0o600}, func(context.Context, *fs.Op) (fs.Result, error) {
		cq.mu.Lock()
		cq.inFlight["/mode"] = &CommitEntry{Path: "/mode"}
		cq.mu.Unlock()
		return fs.Result{}, fs.StatusErrorOf(gofuse.ENOENT)
	})
	cq.mu.Lock()
	delete(cq.inFlight, "/mode")
	cq.mu.Unlock()
	if fs.StatusOf(err) != gofuse.EAGAIN {
		t.Fatalf("busy queue reported %v, want EAGAIN", err)
	}
}

func TestCacheChmodPayloadLineageMatchesUploadAcknowledgement(t *testing.T) {
	cl, _ := chmodCommitClient(t)
	w, err := New(Options{Client: cl, WriteCacheDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Stop(context.Background()) })
	if err := w.wbCache.PutWithBaseRevAndMode("/mode", []byte("x"), 1, staging.PendingOverwrite, 0, 0o640, true); err != nil {
		t.Fatal(err)
	}
	first, _ := w.wbCache.GetMeta("/mode")
	if err := w.wbCache.UpdateMode("/mode", 0o600); err != nil {
		t.Fatal(err)
	}
	current, _ := w.wbCache.GetMeta("/mode")
	if current.Generation == first.PutGen() {
		t.Fatal("fixture did not advance metadata")
	}
	result, ok := w.openPendingWritable(&fs.Op{Path: "/mode", Flags: uint32(syscall.O_RDWR | syscall.O_APPEND)})
	if !ok {
		t.Fatal("append did not reopen pending image")
	}
	appendHandle := result.Handle.(*bufferingHandle)
	registered := &bufferingHandle{w: w, path: "/mode"}
	w.registerExistingOpenHandle(registered, true, pendingOverwriteSnap{})
	for _, h := range []*bufferingHandle{appendHandle, registered} {
		if h.supersededPendingGen != first.PutGen() || h.cacheLineageGen != first.PutGen() {
			t.Fatalf("cache payload metadata mixed: %+v", h.infoSnapshot())
		}
	}
	w.uploader.OnSuccess(*current, 2, StagingGens{})
	for _, h := range []*bufferingHandle{appendHandle, registered} {
		if h.baseRev != 2 {
			t.Fatalf("cache upload acknowledgement missed payload lineage: %d", h.baseRev)
		}
	}
}

type chmodPathWaitContext struct {
	context.Context
	once    sync.Once
	waiting chan struct{}
}

func (c *chmodPathWaitContext) Done() <-chan struct{} {
	// lockChmodPath first owns the uploader gate, then evaluates Done while
	// selecting on the held writeback path lock. No timeout guessing is needed.
	c.once.Do(func() { close(c.waiting) })
	return c.Context.Done()
}
func TestChmodPathTimeoutReleasesOwnedUploaderGate(t *testing.T) {
	w, h := chmodTestHandle(t, nil)
	cache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	up := NewWriteBackUploader(nil, cache, 1)
	t.Cleanup(up.DrainAll)
	w.wbCache, w.uploader = cache, up
	unlockPath := w.pathLocks.lock("/mode")
	defer unlockPath()
	parent, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx := &chmodPathWaitContext{Context: parent, waiting: make(chan struct{})}
	done := make(chan error, 1)
	go func() {
		_, unlock, err := w.lockChmodPath(ctx, h, &fs.Op{Path: "/mode"})
		if unlock != nil {
			unlock()
		}
		done <- err
	}()
	<-ctx.waiting
	if !up.InFlight("/mode") {
		t.Fatal("fixture never acquired uploader gate")
	}
	cancel()
	if err := <-done; fs.StatusOf(err) != gofuse.EAGAIN {
		t.Fatalf("canceled path wait=%v", err)
	}
	if up.InFlight("/mode") {
		t.Fatal("path timeout leaked owned uploader gate")
	}
}
