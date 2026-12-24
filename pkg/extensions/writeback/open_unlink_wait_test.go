package writeback

import (
	"errors"
	"syscall"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
)

func TestAcquireOpenUnlinkLockPreservesInFlightCreate(t *testing.T) {
	pending, err := staging.NewPendingIndex(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	cq := NewCommitQueue(nil, nil, pending, nil, 1, 8)
	cq.PathLock = func(string) func() { return func() {} }
	t.Cleanup(cq.DrainAll)

	const path = "/create"
	create := &CommitEntry{Path: path, Kind: staging.PendingNew, BaseRev: 0}
	cq.mu.Lock()
	cq.inFlight[path] = create
	cq.mu.Unlock()

	if _, err := cq.acquireOpenUnlinkLock(path, 80*time.Millisecond, nil); !errors.Is(err, syscall.EAGAIN) {
		t.Fatalf("timeout error = %v, want EAGAIN", err)
	}
	if create.canceled {
		t.Fatal("timeout canceled the in-flight create")
	}
	cq.mu.Lock()
	stillInFlight := cq.inFlight[path] == create
	cq.mu.Unlock()
	if !stillInFlight {
		t.Fatal("timeout removed the in-flight create")
	}

	done := make(chan error, 1)
	go func() {
		unlock, err := cq.acquireOpenUnlinkLock(path, time.Second, nil)
		if unlock != nil {
			unlock()
		}
		done <- err
	}()
	time.Sleep(30 * time.Millisecond)
	select {
	case err := <-done:
		t.Fatalf("acquireOpenUnlinkLock returned while create remained in flight: %v", err)
	default:
	}

	cq.mu.Lock()
	delete(cq.inFlight, path)
	cq.mu.Unlock()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("acquireOpenUnlinkLock after create completion: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("acquireOpenUnlinkLock did not return after create completion")
	}
	if create.canceled {
		t.Fatal("completed create was canceled")
	}
}
