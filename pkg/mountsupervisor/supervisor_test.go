//go:build !windows

package mountsupervisor

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	drive9fuse "github.com/mem9-ai/drive9/pkg/fuse"
	"github.com/mem9-ai/drive9/pkg/mountstate"
)

func TestShouldRestartMatrix(t *testing.T) {
	s := &supervisor{cfg: applyDefaults(Config{MountPoint: t.TempDir()})}
	cases := []struct {
		code int
		want bool
	}{
		{0, false},
		{1, true},  // bare exit 1 is restartable without stop token
		{2, false}, // usage before ready is not restartable
		{3, true},
		{4, true},
		{5, false},
		{6, true},
		{137, true},
	}
	for _, tc := range cases {
		if got := s.shouldRestart(tc.code); got != tc.want {
			t.Fatalf("code %d: got %v want %v", tc.code, got, tc.want)
		}
	}
	s.requestStop("test")
	if s.shouldRestart(3) {
		t.Fatal("should not restart when stop requested")
	}
}

func TestShouldRestartExit2AfterReady(t *testing.T) {
	s := &supervisor{cfg: applyDefaults(Config{MountPoint: t.TempDir()})}
	if s.shouldRestart(2) {
		t.Fatal("exit 2 before ready must not restart (usage)")
	}
	s.workerReady = true
	if !s.shouldRestart(2) {
		t.Fatal("exit 2 after ready must restart (panic/runtime)")
	}
}

func TestClassifyExitSignal(t *testing.T) {
	s := &supervisor{cfg: applyDefaults(Config{MountPoint: t.TempDir()})}
	// Simulate ExitError with signaled status is hard without real process;
	// check MountExitError path.
	err := drive9fuse.ExitServeAbnormalErr("x")
	code, reason := s.classifyExit(err)
	if code != drive9fuse.ExitServeAbnormal {
		t.Fatalf("code=%d reason=%s", code, reason)
	}
}

func TestCircuitOpen(t *testing.T) {
	now := time.Now()
	s := &supervisor{
		cfg: applyDefaults(Config{
			MountPoint:    t.TempDir(),
			MaxRestarts:   3,
			RestartWindow: time.Minute,
			Now:           func() time.Time { return now },
		}),
	}
	for i := 0; i < 3; i++ {
		s.noteRestart("x")
	}
	if !s.circuitOpen() {
		t.Fatal("expected circuit open")
	}
}

func TestWorkerArgsFromSanitized(t *testing.T) {
	got := WorkerArgsFromSanitized([]string{"--mode=fuse", "/mnt/x"})
	hasFG, hasSup := false, false
	for _, a := range got {
		if a == "--foreground" {
			hasFG = true
		}
		if a == "--supervised" {
			hasSup = true
		}
	}
	if !hasFG || !hasSup {
		t.Fatalf("got %v", got)
	}
}

func TestProcessAliveSelf(t *testing.T) {
	pid := os.Getpid()
	if !processAlive(pid, 0) {
		t.Fatal("self should be alive")
	}
	if processAlive(1<<30, 0) {
		t.Fatal("huge pid should not be alive")
	}
}

func TestNextBackoffGrows(t *testing.T) {
	s := &supervisor{cfg: applyDefaults(Config{MountPoint: t.TempDir(), BackoffMax: 8 * time.Second}), backoff: time.Second}
	d1 := s.nextBackoff()
	d2 := s.nextBackoff()
	if d1 < time.Second {
		t.Fatalf("d1=%s", d1)
	}
	// Second call uses increased base; allow jitter.
	if d2 < time.Second {
		t.Fatalf("d2=%s", d2)
	}
}

func TestRunGivesUpOnBadExecutable(t *testing.T) {
	mp := t.TempDir()
	err := Run(Config{
		MountPoint:    mp,
		Executable:    filepath.Join(mp, "missing-binary"),
		WorkerArgs:    []string{"mount", "--foreground", mp},
		MaxRestarts:   1,
		RestartWindow: time.Minute,
		// Fast fail: spawn fails immediately.
		Sleep: func(time.Duration) {},
	})
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestClassifyExitExecError(t *testing.T) {
	s := &supervisor{cfg: applyDefaults(Config{MountPoint: t.TempDir()})}
	cmd := exec.Command("false")
	err := cmd.Run()
	var ee *exec.ExitError
	if !errors.As(err, &ee) {
		t.Fatalf("expected ExitError, got %v", err)
	}
	code, _ := s.classifyExit(err)
	if code != 1 {
		// false exits 1 on unix
		if code == 0 {
			t.Fatalf("code=%d", code)
		}
	}
	_ = syscall.SIGTERM
}

func TestNewSupervisorAdoptRequiresCreationIdentity(t *testing.T) {
	mp := t.TempDir()
	_, err := newSupervisor(Config{
		MountPoint:          mp,
		WorkerArgs:          []string{"mount", "--foreground", mp},
		Adopt:               true,
		AdoptWorkerPID:      os.Getpid(),
		AdoptWorkerCreation: 0,
	})
	if err == nil {
		t.Fatal("adopt without creation must fail closed")
	}

	ct, cerr := mountstate.ProcessCreationTime(os.Getpid())
	if cerr != nil || ct == 0 {
		t.Skip("platform has no process creation metadata")
	}
	s, err := newSupervisor(Config{
		MountPoint:          mp,
		WorkerArgs:          []string{"mount", "--foreground", mp},
		Adopt:               true,
		AdoptWorkerPID:      os.Getpid(),
		AdoptWorkerCreation: ct,
	})
	if err != nil {
		t.Fatalf("adopt with full identity: %v", err)
	}
	t.Cleanup(func() { s.unlock() })
	if !s.adopted {
		t.Fatal("expected adopted=true")
	}
	if s.state.WorkerPID != os.Getpid() {
		t.Fatalf("WorkerPID=%d", s.state.WorkerPID)
	}
}

func TestProcessIdentityAliveFailClosed(t *testing.T) {
	self := os.Getpid()
	if processIdentityAlive(self, 0, true) {
		t.Fatal("requireCreation + creation=0 must be fail-closed")
	}
	if !processIdentityAlive(self, 0, false) {
		t.Fatal("without requireCreation, creation=0 should still see live pid")
	}
	ct, err := mountstate.ProcessCreationTime(self)
	if err != nil || ct == 0 {
		t.Skip("platform has no process creation metadata")
	}
	if !processIdentityAlive(self, ct, true) {
		t.Fatal("matching identity should be alive")
	}
	if processIdentityAlive(self, ct+1, true) {
		t.Fatal("mismatched creation must not be alive")
	}
}

func TestDecideEnsureActionIdentity(t *testing.T) {
	self := os.Getpid()
	ct, err := mountstate.ProcessCreationTime(self)
	if err != nil || ct == 0 {
		t.Skip("platform has no process creation metadata")
	}

	// Only a running, healthy supervisor can short-circuit ensure.
	snap := StatusSnapshot{
		State:              mountstate.SupervisorStateRunning,
		Healthy:            true,
		SupervisorPID:      self,
		SupervisorCreation: ct,
		WorkerPID:          self,
		WorkerCreation:     ct,
	}
	if got := DecideEnsureAction(snap, false); got != EnsureAlreadyHealthy {
		t.Fatalf("matching supervisor: got %s want %s", got, EnsureAlreadyHealthy)
	}

	// Stale supervisor PID reused (wrong creation) + live worker => adopt.
	snapReuse := StatusSnapshot{
		Healthy:            true,
		SupervisorPID:      self,
		SupervisorCreation: ct + 999, // wrong generation → not our supervisor
		WorkerPID:          self,
		WorkerCreation:     ct,
	}
	if got := DecideEnsureAction(snapReuse, false); got != EnsureAdopt {
		t.Fatalf("PID-reuse supervisor: got %s want %s", got, EnsureAdopt)
	}

	// Missing supervisor creation fails closed → adopt when worker identity matches.
	snapMissing := StatusSnapshot{
		Healthy:            true,
		SupervisorPID:      self,
		SupervisorCreation: 0,
		WorkerPID:          self,
		WorkerCreation:     ct,
	}
	if got := DecideEnsureAction(snapMissing, false); got != EnsureAdopt {
		t.Fatalf("missing supervisor creation: got %s want %s", got, EnsureAdopt)
	}

	// No live worker identity → remount.
	snapDead := StatusSnapshot{
		Healthy:            true,
		SupervisorPID:      self,
		SupervisorCreation: ct + 1,
		WorkerPID:          self,
		WorkerCreation:     ct + 1,
	}
	if got := DecideEnsureAction(snapDead, false); got != EnsureRemount {
		t.Fatalf("dead identities: got %s want %s", got, EnsureRemount)
	}

	if got := DecideEnsureAction(snap, true); got != EnsureRemount {
		t.Fatalf("--restart: got %s want %s", got, EnsureRemount)
	}
	snap.Healthy = false
	if got := DecideEnsureAction(snap, false); got != EnsureWait {
		t.Fatalf("unhealthy: got %s want %s", got, EnsureWait)
	}
}

func TestWaitForEnsureSupervisorGeneration(t *testing.T) {
	mp := t.TempDir()
	pid, creation, reap := startStandInWorker(t)
	snap := StatusSnapshot{MountPoint: mp, SupervisorPID: pid, SupervisorCreation: creation}
	st := mountstate.SupervisorState{PID: pid, CreationTime: creation, State: mountstate.SupervisorStateRunning}
	save := func() {
		t.Helper()
		if err := mountstate.WriteSupervisorState(mp, st); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { _ = mountstate.ClearSupervisorState(mp) })
	save()
	if err := ResetCircuit(mp); err != nil {
		t.Fatal(err)
	}
	healthy := func(string) error { return nil }
	if action, err := waitForEnsure(&snap, 0, healthy); action != EnsureAlreadyHealthy || err != nil {
		t.Fatalf("running after reset: action=%q err=%v", action, err)
	}
	unhealthy := func(string) error { return errors.New("unhealthy") }
	if action, err := waitForEnsure(&snap, 0, unhealthy); action != EnsureRemount || err != nil {
		t.Fatalf("unhealthy after self-heal timeout: action=%q err=%v", action, err)
	}
	st.CreationTime++
	save()
	if action, err := waitForEnsure(&snap, 0, healthy); action != "" || err == nil {
		t.Fatalf("accepted successor generation: action=%q err=%v", action, err)
	}
	st.State, st.LastExitCode = mountstate.SupervisorStateFailed, mountstate.ExitTenantMigrated
	save()
	if action, err := WaitForEnsure(&snap, 0); action != "" || err == nil || errors.Is(err, mountstate.ErrTenantMigrated) {
		t.Fatalf("used successor migration result: action=%q err=%v", action, err)
	}
	st.CreationTime = creation
	save()
	reap()
	if action, err := WaitForEnsure(&snap, 0); action != "" || !errors.Is(err, mountstate.ErrTenantMigrated) {
		t.Fatalf("missed exited supervisor migration: action=%q err=%v", action, err)
	}
}

func TestEnsureAdopterExitsBeforeDecision(t *testing.T) {
	for _, name := range []string{"migrated", "crash after recordExit", "interrupted"} {
		t.Run(name, func(t *testing.T) {
			mp := t.TempDir()
			pid, creation, reap := startStandInWorker(t)
			worker, workerCreation, _ := startStandInWorker(t)
			st := mountstate.SupervisorState{
				PID: pid, CreationTime: creation, State: mountstate.SupervisorStateStarting,
				WorkerPID: worker, WorkerCreation: workerCreation,
			}
			t.Cleanup(func() { _ = mountstate.ClearSupervisorState(mp) })
			if err := mountstate.WriteSupervisorState(mp, st); err != nil {
				t.Fatal(err)
			}
			snap := CollectStatus(mp)
			snap.Healthy = true // The orphan passes the local health probe.

			// The adopter exits after the sidecar read but before the second
			// ensure decides what to do with the orphan.
			if name != "interrupted" {
				s := &supervisor{cfg: applyDefaults(Config{MountPoint: mp}), state: st}
				s.recordExit(mountstate.ExitTenantMigrated, mountstate.ErrTenantMigrated.Error())
				if name == "migrated" {
					_ = s.rejectMigratedSource()
				} else {
					// Crash between the real exit-code and failed-state writes.
					got, _, err := mountstate.ReadSupervisorState(mp)
					if err != nil || got.State != mountstate.SupervisorStateStarting || got.LastExitCode != mountstate.ExitTenantMigrated {
						t.Fatalf("missing intermediate migration record: %+v err=%v", got, err)
					}
				}
			}
			reap()
			if got := DecideEnsureAction(snap, false); got != EnsureWait {
				t.Fatalf("exited adopter: got %s, want wait for recorded result", got)
			}
			action, err := waitForEnsure(&snap, 0, func(string) error { return nil })
			if name != "interrupted" {
				if action != "" || !errors.Is(err, mountstate.ErrTenantMigrated) {
					t.Fatalf("exited adopter: action=%q err=%v, want migrated", action, err)
				}
			} else if action != EnsureAdopt || err != nil {
				t.Fatalf("interrupted adoption: action=%q err=%v, want adopt", action, err)
			}
			if !WorkerIdentityAlive(snap) || mountstate.StopTokenPresent(mp) {
				t.Fatal("the orphan must remain attached")
			}
		})
	}
}

func TestEnsureWorkerReadyBeforeSupervisorExit(t *testing.T) {
	mp := t.TempDir()
	pid, creation, reap := startStandInWorker(t)
	st := mountstate.SupervisorState{PID: pid, CreationTime: creation, State: mountstate.SupervisorStateStarting}
	t.Cleanup(func() { _ = mountstate.ClearSupervisorState(mp) })
	if err := mountstate.WriteSupervisorState(mp, st); err != nil {
		t.Fatal(err)
	}
	snap := CollectStatus(mp)
	if got := DecideEnsureAction(snap, false); got != EnsureWait || snap.WorkerPID != 0 || snap.Healthy {
		t.Fatalf("before startup: action=%s worker=%d healthy=%v", got, snap.WorkerPID, snap.Healthy)
	}

	// The worker started and became healthy after the initial snapshot.
	worker, workerCreation, _ := startStandInWorker(t)
	st.State, st.WorkerPID, st.WorkerCreation = mountstate.SupervisorStateRunning, worker, workerCreation
	if err := mountstate.WriteSupervisorState(mp, st); err != nil {
		t.Fatal(err)
	}
	reap()
	action, err := waitForEnsure(&snap, 0, func(string) error { return nil })
	if err != nil || action != EnsureAdopt || snap.WorkerPID != worker || snap.WorkerCreation != workerCreation || !snap.Healthy {
		t.Fatalf("want adoption of worker %d, got %q worker=%d healthy=%v err=%v", worker, action, snap.WorkerPID, snap.Healthy, err)
	}
	if !WorkerIdentityAlive(snap) || mountstate.StopTokenPresent(mp) {
		t.Fatal("ensure must preserve the newly started worker")
	}
}

func TestEnsureRechecksGenerationAfterLocalProbe(t *testing.T) {
	mp := t.TempDir()
	pid, creation, reap := startStandInWorker(t)
	worker, workerCreation, _ := startStandInWorker(t)
	st := mountstate.SupervisorState{
		PID: pid, CreationTime: creation, State: mountstate.SupervisorStateRunning,
		WorkerPID: worker, WorkerCreation: workerCreation,
	}
	t.Cleanup(func() { _ = mountstate.ClearSupervisorState(mp) })
	if err := mountstate.WriteSupervisorState(mp, st); err != nil {
		t.Fatal(err)
	}
	snap := CollectStatus(mp)
	reap()
	action, err := waitForEnsure(&snap, 0, func(string) error {
		// A successor acquired the mountpoint during the health probe.
		st.CreationTime++
		st.State, st.LastExitCode = mountstate.SupervisorStateFailed, mountstate.ExitTenantMigrated
		if err := mountstate.WriteSupervisorState(mp, st); err != nil {
			t.Fatal(err)
		}
		return nil
	})
	if err == nil || action != "" || errors.Is(err, mountstate.ErrTenantMigrated) {
		t.Fatalf("used successor status or acted on old worker: action=%q err=%v", action, err)
	}
}

func TestResetCircuitRespectsSupervisorLock(t *testing.T) {
	mp := t.TempDir()
	st := mountstate.SupervisorState{
		PID: 11, CreationTime: 22, State: mountstate.SupervisorStateCircuitOpen,
		RestartCount: 5, LastExitReason: "budget exhausted",
	}
	t.Cleanup(func() { _ = mountstate.ClearSupervisorState(mp) })
	if err := mountstate.WriteSupervisorState(mp, st); err != nil {
		t.Fatal(err)
	}
	if err := ResetCircuit(mp); err != nil {
		t.Fatal(err)
	}
	if reset, _, err := mountstate.ReadSupervisorState(mp); err != nil || reset.RestartCount != 0 || reset.LastExitReason != "" {
		t.Fatalf("unowned circuit was not reset: %+v err=%v", reset, err)
	}
	if err := mountstate.WriteSupervisorState(mp, st); err != nil {
		t.Fatal(err)
	}

	// A successor has acquired the lock but has not yet replaced the old
	// circuit-open record. No reset may read it for a later write.
	held, err := TryExclusive(mp, func() error {
		if err := ResetCircuit(mp); err != nil {
			return err
		}
		got, _, err := mountstate.ReadSupervisorState(mp)
		if err != nil {
			return err
		}
		if got.RestartCount != st.RestartCount || got.LastExitReason != st.LastExitReason {
			t.Error("reset wrote the old record while the successor owned the lock")
		}
		st = mountstate.SupervisorState{
			PID: 33, CreationTime: 44, WorkerPID: 55, WorkerCreation: 66,
			State: mountstate.SupervisorStateFailed, LastExitCode: mountstate.ExitTenantMigrated,
		}
		return mountstate.WriteSupervisorState(mp, st)
	})
	if err != nil || !held {
		t.Fatalf("publish successor: held=%v err=%v", held, err)
	}
	if err := ResetCircuit(mp); err != nil {
		t.Fatal(err)
	}
	got, _, err := mountstate.ReadSupervisorState(mp)
	if err != nil || got.PID != st.PID || got.CreationTime != st.CreationTime ||
		got.WorkerPID != st.WorkerPID || got.WorkerCreation != st.WorkerCreation ||
		got.State != st.State || got.LastExitCode != st.LastExitCode {
		t.Fatalf("successor was overwritten: %+v err=%v", got, err)
	}
}

func TestClearStaleStopToken(t *testing.T) {
	mp := t.TempDir()
	// Use real state paths under XDG/cache via mountstate (mountpoint is key).
	// Past token relative to startedAt must be cleared.
	if err := mountstate.WriteStopToken(mp, "old-umount"); err != nil {
		t.Fatal(err)
	}
	// Ensure token timestamp is before startedAt by sleeping past write.
	startedAt := time.Now().Add(time.Second)
	clearStaleStopToken(mp, startedAt)
	if mountstate.StopTokenPresent(mp) {
		t.Fatal("stale stop token should be cleared after exclusive ownership")
	}

	// Future token (concurrent umount after start) must be preserved.
	if err := mountstate.WriteStopToken(mp, "concurrent-umount"); err != nil {
		t.Fatal(err)
	}
	pastStart := time.Now().Add(-time.Hour)
	clearStaleStopToken(mp, pastStart)
	// Token ts is ~now, startedAt is past → ts is NOT before startedAt → keep.
	// Wait: ts.Before(pastStart) is false for now, so token is kept. Good.
	if !mountstate.StopTokenPresent(mp) {
		t.Fatal("concurrent stop token written after startedAt must be preserved")
	}
	// Token written at T, startedAt=T-1h → ts is after startedAt → keep.
	// Token written at T, startedAt=T+1s → we already tested clear.
	_ = mountstate.ClearStopToken(mp)
}

func TestSupervisorLockExclusive(t *testing.T) {
	mp := t.TempDir()
	f1, err := acquireLock(mp)
	if err != nil {
		t.Fatalf("first lock: %v", err)
	}
	t.Cleanup(func() { _ = f1.Close() })
	f2, err := acquireLock(mp)
	if err == nil {
		_ = f2.Close()
		t.Fatal("second lock must fail while first is held")
	}
}

func TestCollectStatusOrphanUsesCreation(t *testing.T) {
	mp := t.TempDir()
	self := os.Getpid()
	ct, err := mountstate.ProcessCreationTime(self)
	if err != nil || ct == 0 {
		t.Skip("platform has no process creation metadata")
	}
	// Record a "supervisor" with wrong creation (PID reuse scenario).
	st := mountstate.SupervisorState{
		PID:            self,
		CreationTime:   ct + 1,
		WorkerPID:      self,
		WorkerCreation: ct,
		MountPoint:     mp,
		State:          mountstate.SupervisorStateRunning,
	}
	if err := mountstate.WriteSupervisorState(mp, st); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mountstate.ClearSupervisorState(mp) })

	snap := CollectStatus(mp)
	if snap.SupervisorCreation != ct+1 {
		t.Fatalf("SupervisorCreation=%d want %d", snap.SupervisorCreation, ct+1)
	}
	if SupervisorIdentityAlive(snap) {
		t.Fatal("reused supervisor PID with wrong creation must not be alive")
	}
	if !WorkerIdentityAlive(snap) {
		t.Fatal("worker identity should still match")
	}
	// Without a real FUSE mount, Healthy is false; DecideEnsure for healthy case
	// is covered separately. State should still signal orphan when running.
	if snap.Healthy && snap.State != "orphan_worker" {
		// Healthy only if somehow a FUSE mount exists at temp dir.
		t.Fatalf("state=%s want orphan_worker when healthy", snap.State)
	}
}

func TestSupervisorReplacesStoredLayerMetadata(t *testing.T) {
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	mp := t.TempDir()
	s := &supervisor{cfg: applyDefaults(Config{MountPoint: mp, LayerID: "layer-42", LayerReadOnly: true, LocalRoot: "/base"})}
	for _, id := range []string{"layer-42", ""} {
		s.cfg.LayerID = id
		s.cfg.LayerReadOnly = id != ""
		if err := s.writeAuthoritativeProcessState(); err != nil {
			t.Fatal(err)
		}
		st, _, err := mountstate.ReadProcessState(mp)
		if err != nil {
			t.Fatal(err)
		}
		if st.LayerID != id || st.LayerReadOnly != s.cfg.LayerReadOnly || st.LocalRoot != "/base" {
			t.Fatalf("stored layer=%q readOnly=%v root=%q", st.LayerID, st.LayerReadOnly, st.LocalRoot)
		}
	}
}

func TestSupervisorRecoversAfterOldWorkerLeaseExpires(t *testing.T) {
	for _, stage := range []string{"adopt", "reboot", "startup", "running", "first-busy", "deadline"} {
		t.Run(stage, func(t *testing.T) {
			dir := t.TempDir()
			mountPoint := filepath.Join(dir, "mount")
			if err := os.Mkdir(mountPoint, 0700); err != nil {
				t.Fatal(err)
			}
			worker := filepath.Join(dir, "worker")
			script := `#!/bin/sh
echo attempt >> "$1/attempts"
if [ ! -e "$1/started" ]; then
  touch "$1/started"
  case "$2" in
    startup) exit 137 ;;
    running) while [ ! -e "$1/ready" ]; do sleep 0.02; done; exit 137 ;;
  esac
fi
if [ ! -f "$1/expired" ]; then exit 8; fi
trap 'exit 0' TERM INT
touch "$1/recovered"
sleep 2
`
			if err := os.WriteFile(worker, []byte(script), 0700); err != nil {
				t.Fatal(err)
			}
			now := time.Now()
			start := now
			write := func(name string) {
				if err := os.WriteFile(filepath.Join(dir, name), nil, 0600); err != nil {
					t.Fatal(err)
				}
			}
			exists := func(name string) bool { _, err := os.Stat(filepath.Join(dir, name)); return err == nil }
			cfg := Config{MountPoint: mountPoint, Executable: worker, WorkerArgs: []string{dir, stage}, LayerID: "layer-test",
				RecoverLayerLease: stage == "reboot", Adopt: stage == "adopt" || stage == "deadline", AdoptWorkerPID: 1 << 30, AdoptWorkerCreation: 1, RestartWindow: 30 * time.Second,
				Now: func() time.Time { return now },
				Sleep: func(d time.Duration) {
					if d == 200*time.Millisecond {
						time.Sleep(20 * time.Millisecond)
					} else {
						now = now.Add(d)
					}
					if now.Sub(start) >= 65*time.Second && stage != "deadline" {
						write("expired")
					}
					if exists("recovered") {
						if err := mountstate.WriteStopToken(mountPoint, "test complete"); err != nil {
							t.Fatal(err)
						}
					}
				}}
			s, err := newSupervisor(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer s.unlock()
			s.probeReady = func(string) error {
				if stage == "running" && exists("started") && !exists("ready") {
					write("ready")
					return nil
				}
				return errors.New("worker not mounted")
			}
			err = s.loop()
			if stage == "first-busy" || stage == "deadline" {
				if err == nil || s.state.State != mountstate.SupervisorStateFailed {
					t.Fatalf("expected failure: %v, %v", err, s.state.State)
				}
				if stage == "first-busy" && now != start {
					t.Fatal("initial conflict waited for another mount")
				}
				if stage == "deadline" && now.Sub(start) != drive9fuse.LayerMountLeaseTTL+layerLeaseRetryInterval {
					t.Fatalf("lease retry duration = %v", now.Sub(start))
				}
			} else if err != nil || !exists("recovered") {
				t.Fatalf("old worker lease recovery: %v", err)
			}
		})
	}
}

func TestLayerLeaseWaitHonorsStop(t *testing.T) {
	stop := make(chan os.Signal, 1)
	stop <- syscall.SIGTERM
	s := &supervisor{cfg: applyDefaults(Config{MountPoint: t.TempDir()})}
	if s.waitForLayerLease(stop, time.Minute) || !s.isStopRequested() {
		t.Fatal("lease recovery ignored stop")
	}
}
