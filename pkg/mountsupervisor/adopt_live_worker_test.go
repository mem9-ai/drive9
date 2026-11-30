//go:build !windows

package mountsupervisor

import (
	"errors"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/mountstate"
)

// startStandInWorker starts a process that outlives the previous supervisor and
// returns its identity plus a reaper the caller may use to end it early.
func startStandInWorker(t *testing.T) (pid int, creation uint64, reap func()) {
	t.Helper()
	cmd := exec.Command("sleep", "60")
	if err := cmd.Start(); err != nil {
		t.Skipf("cannot start stand-in worker: %v", err)
	}
	creation, err := mountstate.ProcessCreationTime(cmd.Process.Pid)
	if err != nil || creation == 0 {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Skip("platform has no process creation metadata")
	}
	pid = cmd.Process.Pid
	reaped := false
	reap = func() {
		if reaped {
			return
		}
		reaped = true
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	}
	t.Cleanup(reap)
	return pid, creation, reap
}

func writePriorSupervisorState(t *testing.T, mp string, pid int, creation uint64) {
	t.Helper()
	if err := mountstate.WriteSupervisorState(mp, mountstate.SupervisorState{
		PID:            os.Getpid(),
		MountPoint:     mp,
		State:          mountstate.SupervisorStateRunning,
		WorkerPID:      pid,
		WorkerCreation: creation,
	}); err != nil {
		t.Fatalf("write prior supervisor state: %v", err)
	}
	if _, err := mountstate.WriteProcessState(mp, mountstate.ProcessState{
		PID:        os.Getpid(),
		Role:       mountstate.RoleSupervisor,
		Supervise:  true,
		WorkerPID:  pid,
		MountPoint: mp,
		MountKind:  mountstate.MountKindFUSE,
	}); err != nil {
		t.Fatalf("write default process state: %v", err)
	}
	t.Cleanup(func() { _ = mountstate.ClearSupervisorState(mp) })
}

func newTestSupervisor(t *testing.T, mp string) *supervisor {
	t.Helper()
	s, err := newSupervisor(Config{
		MountPoint: mp,
		WorkerArgs: []string{"mount", "--foreground", mp},
	})
	if err != nil {
		t.Fatalf("newSupervisor: %v", err)
	}
	t.Cleanup(func() { s.unlock() })
	return s
}

// A supervisor that died leaves its worker serving the FUSE endpoint. A later
// mount on the same path must adopt that worker: persisting a worker-less state
// first would erase the live ownership record, and the pre-start clean would
// then force-unmount a healthy mount while a second process shared its staging
// directory.
func TestNewSupervisorAdoptsLiveWorkerFromPriorSupervisor(t *testing.T) {
	mp := t.TempDir()
	pid, creation, _ := startStandInWorker(t)
	writePriorSupervisorState(t, mp, pid, creation)

	s := newTestSupervisor(t, mp)

	if !s.adopted {
		t.Fatal("a live worker from a dead supervisor must be adopted, not cleaned")
	}
	if !s.autoAdopted {
		t.Fatal("implicit adoption must be recorded as auto-adopted")
	}
	if s.state.WorkerPID != pid || s.state.WorkerCreation != creation {
		t.Fatalf("adopted worker identity = (%d,%d), want (%d,%d)",
			s.state.WorkerPID, s.state.WorkerCreation, pid, creation)
	}

	persisted, _, err := mountstate.ReadSupervisorState(mp)
	if err != nil {
		t.Fatalf("read persisted state: %v", err)
	}
	if persisted.WorkerPID != pid || persisted.WorkerCreation != creation {
		t.Fatalf("persisted worker identity = (%d,%d), want (%d,%d): the live owner record was clobbered",
			persisted.WorkerPID, persisted.WorkerCreation, pid, creation)
	}
	if !processAlive(pid, creation) {
		t.Fatal("adoption must not stop the live worker")
	}
}

// A recorded worker that is already gone must not be adopted: the clean path has
// to run so a stale FUSE endpoint is detached instead of monitored forever.
func TestNewSupervisorDoesNotAdoptDeadWorker(t *testing.T) {
	mp := t.TempDir()
	pid, creation, reap := startStandInWorker(t)
	writePriorSupervisorState(t, mp, pid, creation)
	reap()

	if processAlive(pid, creation) {
		t.Fatalf("stand-in worker %d is still alive after reap", pid)
	}

	s := newTestSupervisor(t, mp)
	if s.adopted || s.autoAdopted {
		t.Fatal("a dead worker must not be adopted")
	}
	if s.state.WorkerPID != 0 {
		t.Fatalf("WorkerPID = %d, want 0 for a fresh spawn", s.state.WorkerPID)
	}
}

// Adoption must fail closed when the requested mount differs from the one the
// live worker serves: falling through to the clean path would persist a
// worker-less state and force-unmount the survivor.
func TestNewSupervisorRejectsAdoptionWhenRecordedMountDiffers(t *testing.T) {
	mp := t.TempDir()
	pid, creation, _ := startStandInWorker(t)
	if err := mountstate.WriteSupervisorState(mp, mountstate.SupervisorState{
		PID:            os.Getpid(),
		MountPoint:     mp,
		State:          mountstate.SupervisorStateRunning,
		WorkerPID:      pid,
		WorkerCreation: creation,
		Server:         "https://recorded.example",
		RemoteRoot:     "/recorded",
	}); err != nil {
		t.Fatalf("write prior supervisor state: %v", err)
	}
	t.Cleanup(func() { _ = mountstate.ClearSupervisorState(mp) })

	_, err := newSupervisor(Config{
		MountPoint: mp,
		WorkerArgs: []string{"mount", "--foreground", mp},
		Server:     "https://requested.example",
		RemoteRoot: "/requested",
	})
	if err == nil {
		t.Fatal("a live worker serving another server/remote root must not be reused")
	}
	if !processAlive(pid, creation) {
		t.Fatal("rejecting adoption must not stop the live worker")
	}
}

// The view (layer) a worker serves is a concrete identity: an empty layer is the
// default view, not "unspecified", so it must match exactly.
func TestNewSupervisorRejectsAdoptionWhenViewDiffers(t *testing.T) {
	for _, tc := range []struct {
		name      string
		recorded  string
		requested string
		readOnly  bool
	}{
		{name: "layer-vs-default-view", recorded: "layer-a", requested: ""},
		{name: "default-view-vs-layer", recorded: "", requested: "layer-a"},
		{name: "different-layers", recorded: "layer-a", requested: "layer-b"},
		{name: "read-only-flag", recorded: "layer-a", requested: "layer-a", readOnly: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := t.TempDir()
			pid, creation, _ := startStandInWorker(t)
			if err := mountstate.WriteSupervisorState(mp, mountstate.SupervisorState{
				PID:            os.Getpid(),
				MountPoint:     mp,
				State:          mountstate.SupervisorStateRunning,
				WorkerPID:      pid,
				WorkerCreation: creation,
			}); err != nil {
				t.Fatalf("write prior supervisor state: %v", err)
			}
			if _, err := mountstate.WriteProcessState(mp, mountstate.ProcessState{
				PID:           os.Getpid(),
				Role:          mountstate.RoleSupervisor,
				Supervise:     true,
				WorkerPID:     pid,
				MountPoint:    mp,
				MountKind:     mountstate.MountKindFUSE,
				LayerID:       tc.recorded,
				LayerReadOnly: false,
			}); err != nil {
				t.Fatalf("write process state: %v", err)
			}
			t.Cleanup(func() { _ = mountstate.ClearSupervisorState(mp) })

			_, err := newSupervisor(Config{
				MountPoint:    mp,
				WorkerArgs:    []string{"mount", "--foreground", mp},
				MountKind:     mountstate.MountKindFUSE,
				LayerID:       tc.requested,
				LayerReadOnly: tc.readOnly,
			})
			if err == nil {
				t.Fatal("a live worker serving another view must not be reused")
			}
			if !processAlive(pid, creation) {
				t.Fatal("rejecting adoption must not stop the live worker")
			}
		})
	}
}

// An explicit adoption request for a worker that serves another mount is a
// caller error: publishing the requested identity would misdescribe it.
func TestExplicitAdoptionRejectsMismatchedMount(t *testing.T) {
	mp := t.TempDir()
	pid, creation, _ := startStandInWorker(t)
	if err := mountstate.WriteSupervisorState(mp, mountstate.SupervisorState{
		PID:            os.Getpid(),
		MountPoint:     mp,
		State:          mountstate.SupervisorStateRunning,
		WorkerPID:      pid,
		WorkerCreation: creation,
		Server:         "https://recorded.example",
	}); err != nil {
		t.Fatalf("write prior supervisor state: %v", err)
	}
	t.Cleanup(func() { _ = mountstate.ClearSupervisorState(mp) })

	_, err := newSupervisor(Config{
		MountPoint:          mp,
		WorkerArgs:          []string{"mount", "--foreground", mp},
		Adopt:               true,
		AdoptWorkerPID:      pid,
		AdoptWorkerCreation: creation,
		Server:              "https://requested.example",
	})
	if err == nil {
		t.Fatal("explicit adoption of a worker serving another mount must fail closed")
	}
	if !processAlive(pid, creation) {
		t.Fatal("rejecting adoption must not stop the live worker")
	}
}

// Readiness is only published after the adopted mount passes the probe.
func TestWaitAdoptedReadyRequiresProbe(t *testing.T) {
	mp := t.TempDir()
	pid, creation, _ := startStandInWorker(t)
	writePriorSupervisorState(t, mp, pid, creation)

	s := newTestSupervisor(t, mp)
	if !s.adopted {
		t.Fatal("expected adoption so the readiness path is exercised")
	}

	probes := 0
	s.probeReady = func(string) error {
		probes++
		if probes < 2 {
			return errors.New("mount not ready yet")
		}
		return nil
	}
	if got := s.waitAdoptedReady(make(chan os.Signal)); got != adoptedReadyOK {
		t.Fatalf("waitAdoptedReady = %v, want adoptedReadyOK", got)
	}
	if probes < 2 {
		t.Fatalf("readiness published after %d probes, want at least 2", probes)
	}
}

// A probe that never passes stops the adopted worker and hands control to the
// restart path instead of publishing readiness.
func TestWaitAdoptedReadyFailsWhenProbeNeverPasses(t *testing.T) {
	mp := t.TempDir()
	pid, creation, _ := startStandInWorker(t)
	writePriorSupervisorState(t, mp, pid, creation)

	s := newTestSupervisor(t, mp)
	if !s.adopted {
		t.Fatal("expected adoption so the readiness path is exercised")
	}
	// Fast-forward the ready deadline without sleeping.
	base := time.Now()
	calls := 0
	s.cfg.Now = func() time.Time {
		calls++
		return base.Add(time.Duration(calls) * 10 * time.Second)
	}
	s.cfg.Sleep = func(time.Duration) {}
	s.probeReady = func(string) error { return errors.New("still not ready") }

	if got := s.waitAdoptedReady(make(chan os.Signal)); got != adoptedReadyFailed {
		t.Fatalf("waitAdoptedReady = %v, want adoptedReadyFailed", got)
	}
	if !s.adoptHealthKilled {
		t.Fatal("a readiness timeout must keep the restart path, not a clean stop")
	}
}

// A live worker whose pidfile cannot be read has an unknowable view: treating
// the missing layer as the default view would republish a view it may not serve.
func TestNewSupervisorRejectsAdoptionWithoutViewMetadata(t *testing.T) {
	mp := t.TempDir()
	pid, creation, _ := startStandInWorker(t)
	if err := mountstate.WriteSupervisorState(mp, mountstate.SupervisorState{
		PID:            os.Getpid(),
		MountPoint:     mp,
		State:          mountstate.SupervisorStateRunning,
		WorkerPID:      pid,
		WorkerCreation: creation,
	}); err != nil {
		t.Fatalf("write prior supervisor state: %v", err)
	}
	t.Cleanup(func() { _ = mountstate.ClearSupervisorState(mp) })
	// No process state: the view is unknown.

	_, err := newSupervisor(Config{
		MountPoint: mp,
		WorkerArgs: []string{"mount", "--foreground", mp},
		MountKind:  mountstate.MountKindFUSE,
	})
	if err == nil {
		t.Fatal("adoption without readable view metadata must fail closed")
	}
	if !processAlive(pid, creation) {
		t.Fatal("rejecting adoption must not stop the live worker")
	}
}

func writeAdoptState(t *testing.T, mp string, pid int, creation uint64, ps mountstate.ProcessState) {
	t.Helper()
	if err := mountstate.WriteSupervisorState(mp, mountstate.SupervisorState{
		PID:            os.Getpid(),
		MountPoint:     mp,
		State:          mountstate.SupervisorStateRunning,
		WorkerPID:      pid,
		WorkerCreation: creation,
	}); err != nil {
		t.Fatalf("write supervisor state: %v", err)
	}
	ps.PID = os.Getpid()
	ps.Role = mountstate.RoleSupervisor
	ps.Supervise = true
	ps.WorkerPID = pid
	ps.MountPoint = mp
	if ps.MountKind == "" {
		ps.MountKind = mountstate.MountKindFUSE
	}
	if _, err := mountstate.WriteProcessState(mp, ps); err != nil {
		t.Fatalf("write process state: %v", err)
	}
	t.Cleanup(func() { _ = mountstate.ClearSupervisorState(mp) })
}

// Two tenants normally share the server URL, the default root and no layer, so
// the credential is the only thing that distinguishes them: a different key must
// not take over the surviving worker.
func TestNewSupervisorRejectsAdoptionWhenCredentialDiffers(t *testing.T) {
	for _, tc := range []struct {
		name      string
		recorded  mountstate.ProcessState
		requested []string
		wantAdopt bool
	}{
		{
			name:      "different-api-key",
			recorded:  mountstate.ProcessState{APIKey: "key-a", CredentialKind: mountstate.CredentialKindAPIKey},
			requested: []string{"DRIVE9_API_KEY=key-b"},
		},
		{
			name:      "missing-recorded-credential",
			recorded:  mountstate.ProcessState{},
			requested: []string{"DRIVE9_API_KEY=key-a"},
		},
		{
			name:      "owner-key-vs-scoped-token",
			recorded:  mountstate.ProcessState{APIKey: "key-a", CredentialKind: mountstate.CredentialKindAPIKey},
			requested: []string{"DRIVE9_TOKEN=tok-b"},
		},
		{
			name:      "matching-api-key",
			recorded:  mountstate.ProcessState{APIKey: "key-a", CredentialKind: mountstate.CredentialKindAPIKey},
			requested: []string{"DRIVE9_API_KEY=key-a"},
			wantAdopt: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := t.TempDir()
			pid, creation, _ := startStandInWorker(t)
			writeAdoptState(t, mp, pid, creation, tc.recorded)

			s, err := newSupervisor(Config{
				MountPoint: mp,
				WorkerArgs: []string{"mount", "--foreground", mp},
				Env:        tc.requested,
			})
			if tc.wantAdopt {
				if err != nil {
					t.Fatalf("matching credential must be adopted: %v", err)
				}
				t.Cleanup(func() { s.unlock() })
				if !s.adopted {
					t.Fatal("expected adoption for a matching credential")
				}
				return
			}
			if err == nil {
				t.Fatal("a differing or unavailable credential must not be adopted")
			}
			if !processAlive(pid, creation) {
				t.Fatal("rejecting adoption must not stop the live worker")
			}
		})
	}
}

// Profile and local overlay root are published by the supervisor, so they are
// part of the identity too.
func TestNewSupervisorRejectsAdoptionWhenProfileOrLocalRootDiffers(t *testing.T) {
	for _, tc := range []struct {
		name     string
		recorded mountstate.ProcessState
		profile  string
		local    string
	}{
		{name: "profile", recorded: mountstate.ProcessState{Profile: "portable"}, profile: "none"},
		{name: "local-root", recorded: mountstate.ProcessState{LocalRoot: "/base"}, local: "/other"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := t.TempDir()
			pid, creation, _ := startStandInWorker(t)
			writeAdoptState(t, mp, pid, creation, tc.recorded)

			_, err := newSupervisor(Config{
				MountPoint: mp,
				WorkerArgs: []string{"mount", "--foreground", mp},
				Profile:    tc.profile,
				LocalRoot:  tc.local,
			})
			if err == nil {
				t.Fatal("a differing profile/local root must not be adopted")
			}
			if !processAlive(pid, creation) {
				t.Fatal("rejecting adoption must not stop the live worker")
			}
		})
	}
}

// An empty requested mount kind is the FUSE default, so it must not adopt a live
// object worker.
func TestNewSupervisorResolvesDefaultMountKind(t *testing.T) {
	mp := t.TempDir()
	pid, creation, _ := startStandInWorker(t)
	writeAdoptState(t, mp, pid, creation, mountstate.ProcessState{MountKind: mountstate.MountKindObject})

	if _, err := newSupervisor(Config{
		MountPoint: mp,
		WorkerArgs: []string{"mount", "--foreground", mp},
	}); err == nil {
		t.Fatal("a default FUSE request must not adopt an object worker")
	}
	if !processAlive(pid, creation) {
		t.Fatal("rejecting adoption must not stop the live worker")
	}
}

// The worker pid and its view/credentials are persisted in two steps, so a
// supervisor that stopped between them leaves this run's worker pid beside the
// previous run's pidfile. Adopting on that mixed identity would publish a view
// and a credential the surviving worker does not serve.
func TestNewSupervisorRejectsStalePidfileForAdoptedWorker(t *testing.T) {
	for _, tc := range []struct {
		name  string
		state mountstate.ProcessState
	}{
		{
			name: "left by another supervisor",
			state: mountstate.ProcessState{
				Role:      mountstate.RoleSupervisor,
				LayerID:   "layer-a",
				WorkerPID: -1, // replaced with the other worker below
			},
		},
		{
			name: "written by another worker",
			state: mountstate.ProcessState{
				Role:      mountstate.RoleWorker,
				LayerID:   "layer-a",
				WorkerPID: 0,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := t.TempDir()
			pid, creation, _ := startStandInWorker(t)
			otherPID, _, _ := startStandInWorker(t)
			writePriorSupervisorState(t, mp, pid, creation)

			ps := tc.state
			ps.MountPoint = mp
			ps.MountKind = mountstate.MountKindFUSE
			ps.LayerID = "layer-a"
			ps.CredentialKind = mountstate.CredentialKindAPIKey
			ps.APIKey = "stale-key"
			if ps.Role == mountstate.RoleSupervisor {
				ps.PID = os.Getpid()
				ps.Supervise = true
				ps.WorkerPID = otherPID
			} else {
				ps.PID = otherPID
				ps.CreationTime = 0
			}
			if _, err := mountstate.WriteProcessState(mp, ps); err != nil {
				t.Fatalf("write stale process state: %v", err)
			}

			_, err := newSupervisor(Config{
				MountPoint: mp,
				WorkerArgs: []string{"mount", "--foreground", mp},
				MountKind:  mountstate.MountKindFUSE,
				LayerID:    "layer-a",
				Env:        []string{"DRIVE9_API_KEY=stale-key"},
			})
			if err == nil {
				t.Fatal("a pidfile that describes another worker must not gate adoption")
			}
			if !strings.Contains(err.Error(), "view metadata") {
				t.Fatalf("want a view-metadata rejection, got %v", err)
			}
			if !processAlive(pid, creation) {
				t.Fatal("rejecting adoption must not stop the live worker")
			}
		})
	}
}

// A worker writes its own pidfile, so that shape must still authorize adoption
// of the same worker.
func TestNewSupervisorAdoptsWorkerWrittenPidfile(t *testing.T) {
	mp := t.TempDir()
	pid, creation, _ := startStandInWorker(t)
	if err := mountstate.WriteSupervisorState(mp, mountstate.SupervisorState{
		PID:            os.Getpid(),
		MountPoint:     mp,
		State:          mountstate.SupervisorStateRunning,
		WorkerPID:      pid,
		WorkerCreation: creation,
	}); err != nil {
		t.Fatalf("write prior supervisor state: %v", err)
	}
	t.Cleanup(func() { _ = mountstate.ClearSupervisorState(mp) })
	if _, err := mountstate.WriteProcessState(mp, mountstate.ProcessState{
		PID:          pid,
		CreationTime: creation,
		Role:         mountstate.RoleWorker,
		Supervise:    true,
		MountPoint:   mp,
		MountKind:    mountstate.MountKindFUSE,
	}); err != nil {
		t.Fatalf("write worker process state: %v", err)
	}

	s := newTestSupervisor(t, mp)
	if !s.adopted || s.state.WorkerPID != pid || s.state.WorkerCreation != creation {
		t.Fatalf("adopted identity = (%d,%d), want (%d,%d)", s.state.WorkerPID, s.state.WorkerCreation, pid, creation)
	}
	if !processAlive(pid, creation) {
		t.Fatal("adoption must not stop the live worker")
	}
}

// A worker that serves exactly the requested view — same non-empty layer and the
// same read-only flag — must be adopted, and the run publishes that view.
func TestNewSupervisorAdoptsMatchingLayerAndReadOnly(t *testing.T) {
	mp := t.TempDir()
	pid, creation, _ := startStandInWorker(t)
	writeAdoptState(t, mp, pid, creation, mountstate.ProcessState{LayerID: "layer-a", LayerReadOnly: true})

	s, err := newSupervisor(Config{
		MountPoint:    mp,
		WorkerArgs:    []string{"mount", "--foreground", mp},
		MountKind:     mountstate.MountKindFUSE,
		LayerID:       "layer-a",
		LayerReadOnly: true,
	})
	if err != nil {
		t.Fatalf("a worker serving the requested view must be adopted: %v", err)
	}
	t.Cleanup(func() { s.unlock() })
	if !s.adopted || s.state.WorkerPID != pid || s.state.WorkerCreation != creation {
		t.Fatalf("adopted identity = (%d,%d), want (%d,%d)",
			s.state.WorkerPID, s.state.WorkerCreation, pid, creation)
	}
	// The pidfile is the record status and pack read, and publication merges it
	// with this run's config, so publish over a pidfile that no longer carries a
	// view: the verified layer has to come from the adoption, not from the file.
	if _, err := mountstate.WriteProcessState(mp, mountstate.ProcessState{
		PID:          pid,
		CreationTime: creation,
		Role:         mountstate.RoleWorker,
		Supervise:    true,
		MountPoint:   mp,
		MountKind:    mountstate.MountKindFUSE,
	}); err != nil {
		t.Fatalf("rewrite worker process state: %v", err)
	}
	if err := s.writeAuthoritativeProcessState(); err != nil {
		t.Fatalf("publish process state: %v", err)
	}
	ps, _, err := mountstate.ReadProcessState(mp)
	if err != nil {
		t.Fatalf("read published process state: %v", err)
	}
	if ps.LayerID != "layer-a" || !ps.LayerReadOnly {
		t.Fatalf("published view = (%q,%v), want (layer-a,true): the adopted worker serves that view",
			ps.LayerID, ps.LayerReadOnly)
	}
	if ps.WorkerPID != pid {
		t.Fatalf("published worker pid = %d, want %d", ps.WorkerPID, pid)
	}
	if !processAlive(pid, creation) {
		t.Fatal("adoption must not stop the live worker")
	}
}
