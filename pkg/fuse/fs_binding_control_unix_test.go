//go:build !windows

package fuse

import (
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/internal/testbackend"
	"github.com/mem9-ai/drive9/pkg/mountcontrol"
	"github.com/mem9-ai/drive9/pkg/mountstate"
)

func TestFSBindingControlConflictPersistenceAndUnbind(t *testing.T) {
	view := bindingWorkspace(t, testbackend.NewBackend(), map[string]string{}, nil, nil)
	ctrl := startViewControlFixture(t, view.switcher)
	ctx := t.Context()
	sw := view.switcher
	const path = "/tool"

	query := func() map[string]string {
		t.Helper()
		resp, err := mountcontrol.RequestFSBindings(ctx, ctrl.SocketPath(), ctrl.mountPoint(), nil)
		if err != nil {
			t.Fatal(err)
		}
		return resp.FSBindings
	}
	if _, err := mountcontrol.RequestFSBindings(ctx, ctrl.SocketPath(), ctrl.mountPoint(),
		&mountcontrol.FSBindingUpdate{Path: path, FSID: bindingFixtureFSID}); err != nil {
		t.Fatal(err)
	}
	if got := query()[path]; got != bindingFixtureFSID {
		t.Fatalf("bound fs = %q", got)
	}
	if _, err := mountcontrol.RequestFSBindings(ctx, ctrl.SocketPath(), ctrl.mountPoint(),
		&mountcontrol.FSBindingUpdate{Path: path, FSID: secondFSID}); err == nil ||
		!strings.Contains(err.Error(), "conflict") {
		t.Fatalf("replacement without unbind: %v", err)
	}
	if got := query()[path]; got != bindingFixtureFSID {
		t.Fatalf("conflicting bind replaced the old mapping: %q", got)
	}
	if _, err := mountcontrol.RequestFSBindings(ctx, ctrl.SocketPath(), ctrl.mountPoint(),
		&mountcontrol.FSBindingUpdate{Path: path, ExpectedFSID: secondFSID}); err == nil ||
		!strings.Contains(err.Error(), "conflict") {
		t.Fatalf("wrong unbind expectation: %v", err)
	}
	if got := query()[path]; got != bindingFixtureFSID {
		t.Fatalf("wrong-expectation unbind removed mapping: %q", got)
	}
	saved, err := mountstate.ReadPublishedFSBindings(sw.bindingScopeKey)
	if err != nil || saved[path] != bindingFixtureFSID {
		t.Fatalf("persisted bindings = %v err=%v", saved, err)
	}
	if _, err := mountcontrol.RequestFSBindings(ctx, ctrl.SocketPath(), ctrl.mountPoint(),
		&mountcontrol.FSBindingUpdate{Path: path, ExpectedFSID: bindingFixtureFSID}); err != nil {
		t.Fatal(err)
	}
	if got := query(); len(got) != 0 {
		t.Fatalf("bindings after unbind = %v", got)
	}
	saved, err = mountstate.ReadPublishedFSBindings(sw.bindingScopeKey)
	if err != nil || len(saved) != 0 {
		t.Fatalf("persisted bindings after unbind = %v err=%v", saved, err)
	}
	if _, err := mountcontrol.RequestFSBindings(ctx, ctrl.SocketPath(), ctrl.mountPoint(),
		&mountcontrol.FSBindingUpdate{Path: path, ExpectedFSID: bindingFixtureFSID}); err == nil ||
		!strings.Contains(err.Error(), "no Published FS is bound") {
		t.Fatalf("double unbind: %v", err)
	}
}

func TestFSBindingSameIDRevalidatesRootAndRemappedBinding(t *testing.T) {
	var block atomic.Bool
	entered := make(chan struct{})
	enteredOnce := sync.OnceFunc(func() { close(entered) })
	release := make(chan struct{})
	releaseOnce := sync.OnceFunc(func() { close(release) })
	t.Cleanup(releaseOnce)
	var view *mountView
	const path = "/src"
	rootPath := "/v1/published-fs/" + bindingFixtureFSID + "/v1/fs/"
	view = bindingWorkspace(t, testbackend.NewBackend(), map[string]string{path: bindingFixtureFSID}, nil,
		func(w http.ResponseWriter, r *http.Request) bool {
			if block.Load() && r.Method == http.MethodHead && r.URL.Path == rootPath {
				block.Store(false)
				enteredOnce()
				<-release
			}
			return false
		})
	sw := view.switcher
	block.Store(true)
	done := make(chan error, 1)
	go func() {
		_, err := sw.fsBindings(t.Context(), &mountcontrol.FSBindingUpdate{Path: path, FSID: bindingFixtureFSID})
		done <- err
	}()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("same-ID bind returned without a fresh root HEAD")
	}
	// While the same-ID probe is in flight its lock is released. Replace the
	// live mapping so the probe must not commit a stale idempotent success.
	if _, err := replaceFSBindingForTest(sw, t.Context(), path, bindingFixtureFSID, secondFSID); err != nil {
		t.Fatalf("replace during same-ID probe: %v", err)
	}
	releaseOnce()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "conflict") {
			t.Fatalf("same-ID bind after concurrent remap = %v, want conflict", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("same-ID bind did not finish after remap")
	}
	got, err := sw.fsBindings(t.Context(), nil)
	if err != nil || got[path] != secondFSID {
		t.Fatalf("live mapping after same-ID conflict = %v err=%v, want %q", got, err, secondFSID)
	}
}

func TestFSBindingSameIDRevalidationDoesNotRestoreConcurrentUnbind(t *testing.T) {
	var block atomic.Bool
	entered := make(chan struct{})
	enteredOnce := sync.OnceFunc(func() { close(entered) })
	release := make(chan struct{})
	releaseOnce := sync.OnceFunc(func() { close(release) })
	t.Cleanup(releaseOnce)
	const path = "/src"
	rootPath := "/v1/published-fs/" + bindingFixtureFSID + "/v1/fs/"
	view := bindingWorkspace(t, testbackend.NewBackend(), map[string]string{path: bindingFixtureFSID}, nil,
		func(w http.ResponseWriter, r *http.Request) bool {
			if block.Load() && r.Method == http.MethodHead && r.URL.Path == rootPath {
				block.Store(false)
				enteredOnce()
				<-release
			}
			return false
		})
	sw := view.switcher
	block.Store(true)
	done := make(chan error, 1)
	go func() {
		_, err := sw.fsBindings(t.Context(), &mountcontrol.FSBindingUpdate{Path: path, FSID: bindingFixtureFSID})
		done <- err
	}()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("same-ID bind returned without a fresh root HEAD")
	}
	// The probe runs with s.mu released. An unbind that completes in that
	// window is authoritative: the idempotent revalidation must return a
	// conflict, not recreate the mapping that was just removed.
	got, err := sw.fsBindings(t.Context(), &mountcontrol.FSBindingUpdate{Path: path, ExpectedFSID: bindingFixtureFSID})
	if err != nil {
		t.Fatalf("concurrent unbind: %v", err)
	}
	if _, ok := got[path]; ok {
		t.Fatalf("concurrent unbind left %q mapped: %v", path, got)
	}
	releaseOnce()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "conflict") {
			t.Fatalf("same-ID bind after concurrent unbind = %v, want conflict", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("same-ID bind did not finish after concurrent unbind")
	}
	got, err = sw.fsBindings(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := got[path]; ok {
		t.Fatalf("same-ID revalidation restored the concurrently removed %q mapping: %v", path, got)
	}
}
