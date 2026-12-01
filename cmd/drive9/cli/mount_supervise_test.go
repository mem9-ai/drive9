//go:build !windows

package cli

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/mountstate"
	"github.com/mem9-ai/drive9/pkg/mountsupervisor"
)

func TestPeelSystemdUnitFlagsPassesMountFlags(t *testing.T) {
	install, name, rest, err := peelSystemdUnitFlags([]string{
		"--install",
		"--name", "my-drive9",
		"--mode=fuse",
		"--server", "https://example",
		":/repo",
		"/mnt/d9",
	})
	if err != nil {
		t.Fatalf("peelSystemdUnitFlags: %v", err)
	}
	if !install {
		t.Fatal("install = false, want true")
	}
	if name != "my-drive9" {
		t.Fatalf("name = %q, want my-drive9", name)
	}
	want := []string{"--mode=fuse", "--server", "https://example", ":/repo", "/mnt/d9"}
	if !reflect.DeepEqual(rest, want) {
		t.Fatalf("rest = %v, want %v", rest, want)
	}
}

func TestPeelSystemdUnitFlagsDoubleDash(t *testing.T) {
	_, _, rest, err := peelSystemdUnitFlags([]string{"--", "--install", "/mnt/d9"})
	if err != nil {
		t.Fatalf("err: %v", err)
	}
	// After --, --install is a mount arg, not the unit flag.
	want := []string{"--install", "/mnt/d9"}
	if !reflect.DeepEqual(rest, want) {
		t.Fatalf("rest = %v, want %v", rest, want)
	}
}

func TestInjectEnsureServerFlag(t *testing.T) {
	got := injectEnsureServerFlag([]string{"--mode=fuse", ":/r", "/m"}, "https://s")
	want := []string{"--server", "https://s", "--mode=fuse", ":/r", "/m"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	// Do not duplicate existing flags; never inject --api-key onto argv.
	got2 := injectEnsureServerFlag([]string{"--server", "https://keep", ":/r", "/m"}, "https://s")
	want2 := []string{"--server", "https://keep", ":/r", "/m"}
	if !reflect.DeepEqual(got2, want2) {
		t.Fatalf("got2 %v, want %v", got2, want2)
	}
}

func TestValidateSystemdUnitName(t *testing.T) {
	if err := validateSystemdUnitName("drive9-mount"); err != nil {
		t.Fatalf("valid name: %v", err)
	}
	if err := validateSystemdUnitName("../../evil"); err == nil {
		t.Fatal("expected path traversal reject")
	}
	if err := validateSystemdUnitName("a/b"); err == nil {
		t.Fatal("expected slash reject")
	}
}

func TestSystemdEscapePercents(t *testing.T) {
	if got, want := systemdEscapePercents("a%b%%c"), "a%%b%%%%c"; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestWithEnsureCredentialEnvRestores(t *testing.T) {
	t.Setenv(EnvAPIKey, "old-key")
	t.Setenv(EnvVaultToken, "old-token")
	err := withEnsureCredentialEnv("https://s", "new-key", "", func() error {
		if os.Getenv(EnvAPIKey) != "new-key" {
			t.Fatalf("api key during fn = %q", os.Getenv(EnvAPIKey))
		}
		if _, ok := os.LookupEnv(EnvVaultToken); ok {
			t.Fatal("vault token should be unset when using api key")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if os.Getenv(EnvAPIKey) != "old-key" {
		t.Fatalf("api key restored = %q, want old-key", os.Getenv(EnvAPIKey))
	}
	if os.Getenv(EnvVaultToken) != "old-token" {
		t.Fatalf("token restored = %q, want old-token", os.Getenv(EnvVaultToken))
	}
}

func TestApplyScrubbedMountEnvUnsetsOmitted(t *testing.T) {
	t.Setenv(EnvTiDBCloudPublicKey, "pub")
	t.Setenv(EnvTiDBCloudPrivateKey, "priv")
	t.Setenv(EnvAPIKey, "old")
	t.Setenv(EnvServer, "https://old")
	t.Setenv(EnvVaultToken, "old-tok")
	t.Setenv(EnvMountLocalOnlyPatterns, "**/.cache/**")
	t.Setenv(EnvMountRemoteOnlyPatterns, "**/tmp/**")
	t.Setenv(EnvMountAppendLogPatterns, "**/wal/**")
	scrubbed := mountBackgroundEnv(os.Environ(), mountBackgroundRequest{
		Server: "https://s",
		APIKey: "new",
	})
	applyScrubbedMountEnv(scrubbed)
	if _, ok := os.LookupEnv(EnvTiDBCloudPublicKey); ok {
		t.Fatal("public key should be unset after scrub")
	}
	if _, ok := os.LookupEnv(EnvTiDBCloudPrivateKey); ok {
		t.Fatal("private key should be unset after scrub")
	}
	if os.Getenv(EnvAPIKey) != "new" {
		t.Fatalf("api key = %q, want new", os.Getenv(EnvAPIKey))
	}
	if os.Getenv(EnvServer) != "https://s" {
		t.Fatalf("server = %q", os.Getenv(EnvServer))
	}
	if _, ok := os.LookupEnv(EnvVaultToken); ok {
		t.Fatal("vault token should be unset when using api key snapshot")
	}
	if _, ok := os.LookupEnv(EnvMountLocalOnlyPatterns); ok {
		t.Fatalf("%s should be unset after policy snapshot", EnvMountLocalOnlyPatterns)
	}
	if _, ok := os.LookupEnv(EnvMountRemoteOnlyPatterns); ok {
		t.Fatalf("%s should be unset after policy snapshot", EnvMountRemoteOnlyPatterns)
	}
	if _, ok := os.LookupEnv(EnvMountAppendLogPatterns); ok {
		t.Fatalf("%s should be unset after append-log snapshot", EnvMountAppendLogPatterns)
	}
}

func TestProcessMatchesIdentitySelf(t *testing.T) {
	pid := os.Getpid()
	// Must use the same source writers use (mountstate.ProcessCreationTime),
	// not CLI processCreationTimeByPID (differs on Darwin).
	ct, err := mountstate.ProcessCreationTime(pid)
	if err != nil {
		t.Fatalf("creation time: %v", err)
	}
	if ct == 0 {
		t.Skip("platform has no process creation metadata")
	}
	if !processMatchesIdentity(pid, ct) {
		t.Fatal("self identity should match")
	}
	if processMatchesIdentity(pid, ct+1) {
		t.Fatal("wrong creation should not match")
	}
	if processMatchesIdentity(0, 0) {
		t.Fatal("pid 0 should not match")
	}
}

func TestAdoptSupervisorCommandArgsIncludesMountKind(t *testing.T) {
	args, err := adoptSupervisorCommandArgs("/mnt/obj", "/tmp/obj.log", "https://s", `["s3://b/","/mnt/obj"]`, 42, 7, mountstate.MountKindObject, mountstate.ProcessState{})
	if err != nil {
		t.Fatal(err)
	}
	kind := ""
	for i := 0; i < len(args)-1; i++ {
		if args[i] == "--mount-kind" {
			kind = args[i+1]
		}
	}
	if kind != mountstate.MountKindObject {
		t.Fatalf("args %v: --mount-kind=%q", args, kind)
	}
}

func TestRunMountSuperviseAdoptRequiresCreation(t *testing.T) {
	mp := t.TempDir()
	cases := []struct {
		name string
		args []string
	}{
		{"no creation", []string{"--mountpoint", mp, "--adopt", "--adopt-worker-pid", "12345"}},
		{"zero creation", []string{"--mountpoint", mp, "--adopt", "--adopt-worker-pid", "12345", "--adopt-worker-creation", "0"}},
		{"no pid", []string{"--mountpoint", mp, "--adopt", "--adopt-worker-creation", "1"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := runMountSupervise(tc.args)
			if err == nil {
				t.Fatal("expected adopt identity error")
			}
			if !strings.Contains(err.Error(), "adopt") {
				t.Fatalf("error = %v, want adopt mention", err)
			}
		})
	}
}

func TestSupervisedReadyStateMatches(t *testing.T) {
	self := os.Getpid()
	ct, err := mountstate.ProcessCreationTime(self)
	if err != nil || ct == 0 {
		t.Skip("platform has no process creation metadata")
	}
	match := mountstate.SupervisorState{
		PID:            self,
		CreationTime:   ct,
		WorkerPID:      self,
		WorkerCreation: ct,
	}
	cases := []struct {
		name        string
		st          mountstate.SupervisorState
		supPID      int
		supCreation uint64
		want        bool
	}{
		{"match", match, self, ct, true},
		{"wrong-gen supervisor", func() mountstate.SupervisorState {
			s := match
			s.CreationTime = ct + 1
			return s
		}(), self, ct, false},
		{"missing supervisor creation", func() mountstate.SupervisorState {
			s := match
			s.CreationTime = 0
			return s
		}(), self, ct, false},
		{"stale supervisor pid", match, self + 1, ct, false},
		{"missing worker creation", func() mountstate.SupervisorState {
			s := match
			s.WorkerCreation = 0
			return s
		}(), self, ct, false},
		{"no worker", func() mountstate.SupervisorState {
			s := match
			s.WorkerPID = 0
			return s
		}(), self, ct, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := supervisedReadyStateMatches(tc.st, tc.supPID, tc.supCreation); got != tc.want {
				t.Fatalf("got %v want %v", got, tc.want)
			}
		})
	}
}

func TestFinishOwnedGenerationCleanupSkipsSuccessorEnsureUmount(t *testing.T) {
	mp := t.TempDir()
	self := os.Getpid()
	ct, err := mountstate.ProcessCreationTime(self)
	if err != nil || ct == 0 {
		t.Skip("platform has no process creation metadata")
	}
	succ := mountstate.SupervisorState{
		PID:            self,
		CreationTime:   ct,
		WorkerPID:      self,
		WorkerCreation: ct,
		MountPoint:     mp,
		State:          mountstate.SupervisorStateRunning,
	}
	if err := mountstate.WriteSupervisorState(mp, succ); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mountstate.ClearSupervisorState(mp) })
	succTS, err := mountstate.WriteStopTokenReceipt(mp, "umount")
	if err != nil {
		t.Fatal(err)
	}
	oldReceipt := succTS.Add(-time.Second)

	cleaned := false
	oldClean := ensureCleanAfterReadyTimeout
	oldLock := tryExclusiveReadyTimeout
	ensureCleanAfterReadyTimeout = func(string) (bool, error) {
		cleaned = true
		return true, nil
	}
	tryExclusiveReadyTimeout = func(_ string, fn func() error) (bool, error) {
		return false, nil
	}
	t.Cleanup(func() {
		ensureCleanAfterReadyTimeout = oldClean
		tryExclusiveReadyTimeout = oldLock
	})

	owned := finishOwnedGenerationCleanup(mp, self+1, ct+1, oldReceipt, func() {
		_, _ = ensureCleanAfterReadyTimeout(mp)
	})
	if owned {
		t.Fatal("successor-held lock must report not owned")
	}
	if cleaned {
		t.Fatal("ensure/umount tail must not detach successor mount")
	}
	got, ok := mountstate.ReadStopTokenTime(mp)
	if !ok || !got.Equal(succTS) {
		t.Fatalf("successor token cleared: ok=%v ts=%v", ok, got)
	}

	cleaned = false
	tryExclusiveReadyTimeout = func(_ string, fn func() error) (bool, error) {
		return true, fn()
	}
	if err := mountstate.WriteSupervisorState(mp, succ); err != nil {
		t.Fatal(err)
	}
	succTS2, err := mountstate.WriteStopTokenReceipt(mp, "ensure")
	if err != nil {
		t.Fatal(err)
	}
	owned = finishOwnedGenerationCleanup(mp, self+1, ct+1, oldReceipt, func() {
		_, _ = ensureCleanAfterReadyTimeout(mp)
	})
	if owned {
		t.Fatal("successor generation under lock must report not owned")
	}
	if cleaned {
		t.Fatal("must not detach successor when lock is free but state is B")
	}
	got, ok = mountstate.ReadStopTokenTime(mp)
	if !ok || !got.Equal(succTS2) {
		t.Fatalf("successor token cleared under lock: ok=%v ts=%v", ok, got)
	}
	if _, _, err := mountstate.ReadSupervisorState(mp); err != nil {
		t.Fatalf("successor state cleared: %v", err)
	}
}

func TestCleanupSupervisedReadyTimeoutDoesNotDetachSuccessor(t *testing.T) {
	mp := t.TempDir()
	self := os.Getpid()
	ct, err := mountstate.ProcessCreationTime(self)
	if err != nil || ct == 0 {
		t.Skip("platform has no process creation metadata")
	}

	// Successor supervisor state (different generation).
	succ := mountstate.SupervisorState{
		PID:            self,
		CreationTime:   ct,
		WorkerPID:      self,
		WorkerCreation: ct,
		MountPoint:     mp,
		State:          mountstate.SupervisorStateRunning,
	}
	if err := mountstate.WriteSupervisorState(mp, succ); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mountstate.ClearSupervisorState(mp) })

	// Timed-out generation A wrote a receipt, then successor B overwrote it
	// (or wrote a newer umount token) after taking the lock.
	oldReceipt := time.Now().UTC().Add(-time.Second)
	succTS, err := mountstate.WriteStopTokenReceipt(mp, "umount")
	if err != nil {
		t.Fatal(err)
	}
	if succTS.Equal(oldReceipt) {
		t.Fatal("need distinct receipts")
	}

	cleaned := false
	oldClean := ensureCleanAfterReadyTimeout
	oldLock := tryExclusiveReadyTimeout
	ensureCleanAfterReadyTimeout = func(string) (bool, error) {
		cleaned = true
		return true, nil
	}
	// Successor holds the flock.
	tryExclusiveReadyTimeout = func(string, func() error) (bool, error) {
		return false, nil
	}
	t.Cleanup(func() {
		ensureCleanAfterReadyTimeout = oldClean
		tryExclusiveReadyTimeout = oldLock
	})

	cmd := exec.Command("true")
	if err := cmd.Run(); err != nil {
		t.Fatal(err)
	}
	foreign := cmd.ProcessState.Pid()
	if foreign == self || processAliveImpl(foreign) {
		t.Skip("need a dead foreign pid")
	}

	// Post-kill tail only: A already wrote its token before B started.
	finishReadyTimeoutCleanup(mp, foreign, ct+999, oldReceipt)
	if cleaned {
		t.Fatal("ready-timeout cleanup must not detach successor mount")
	}
	got, ok := mountstate.ReadStopTokenTime(mp)
	if !ok || !got.Equal(succTS) {
		t.Fatalf("successor stop token cleared: ok=%v ts=%v want %v", ok, got, succTS)
	}
	if _, _, err := mountstate.ReadSupervisorState(mp); err != nil {
		t.Fatalf("successor supervisor state cleared: %v", err)
	}

	// Same assertions when TryExclusive succeeds but recorded state is B's
	// generation (lock-path mismatch / upgrade): still must not detach.
	cleaned = false
	tryExclusiveReadyTimeout = func(_ string, fn func() error) (bool, error) {
		return true, fn()
	}
	if err := mountstate.WriteSupervisorState(mp, succ); err != nil {
		t.Fatal(err)
	}
	succTS2, err := mountstate.WriteStopTokenReceipt(mp, "umount")
	if err != nil {
		t.Fatal(err)
	}
	finishReadyTimeoutCleanup(mp, foreign, ct+999, oldReceipt)
	if cleaned {
		t.Fatal("must not detach when lock is free but state is successor generation")
	}
	got, ok = mountstate.ReadStopTokenTime(mp)
	if !ok || !got.Equal(succTS2) {
		t.Fatalf("successor token cleared under acquired lock: ok=%v ts=%v", ok, got)
	}
}

func TestCleanupSupervisedReadyTimeoutIgnoresStaleWorker(t *testing.T) {
	// Stale SupervisorState for a different generation must not authorize worker kill.
	// We assert the pure generation gate + that cleanup does not panic / does not
	// require matching worker identity when generation mismatches.
	self := os.Getpid()
	ct, err := mountstate.ProcessCreationTime(self)
	if err != nil || ct == 0 {
		t.Skip("platform has no process creation metadata")
	}
	stale := mountstate.SupervisorState{
		PID:            self,
		CreationTime:   ct,
		WorkerPID:      self,
		WorkerCreation: ct,
	}
	// Foreign supervisor PID (not self) → generation mismatch.
	if supervisorStateMatchesGeneration(stale, self+1, ct) {
		t.Fatal("stale state must not match foreign supervisor generation")
	}
	// Matching generation but missing worker creation → ready false (fail closed).
	noWorkerCT := stale
	noWorkerCT.WorkerCreation = 0
	if supervisedReadyStateMatches(noWorkerCT, self, ct) {
		t.Fatal("missing worker creation must fail closed for ready")
	}
	// cleanupSupervisedReadyTimeout with foreign pid must not treat stale as ours.
	mp := t.TempDir()
	if err := mountstate.WriteSupervisorState(mp, stale); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mountstate.ClearSupervisorState(mp) })
	// Use a dead foreign PID so we never signal ourselves as the "supervisor".
	cmd := exec.Command("true")
	if err := cmd.Run(); err != nil {
		t.Fatal(err)
	}
	foreign := cmd.ProcessState.Pid()
	if foreign == self || processAliveImpl(foreign) {
		t.Skip("need a dead foreign pid")
	}
	// Should not kill self (stale worker identity) because generation does not match foreign.
	cleanupSupervisedReadyTimeout(mp, foreign, ct+999)
	// Stale state should remain (generation mismatch → not cleared as our generation).
	if _, _, err := mountstate.ReadSupervisorState(mp); err != nil {
		t.Fatalf("stale foreign-generation state should not be cleared: %v", err)
	}
	// Self still alive.
	if !processAliveImpl(self) {
		t.Fatal("cleanup must not have killed the test process")
	}
}

func TestWaitForSupervisedMountReadyIgnoresStaleState(t *testing.T) {
	mp := t.TempDir()
	self := os.Getpid()
	ct, err := mountstate.ProcessCreationTime(self)
	if err != nil || ct == 0 {
		t.Skip("platform has no process creation metadata")
	}
	// Stale state looks fully healthy for *this* process, but parent spawned a
	// different supervisor PID (foreign generation).
	st := mountstate.SupervisorState{
		PID:            self,
		CreationTime:   ct,
		WorkerPID:      self,
		WorkerCreation: ct,
		MountPoint:     mp,
		State:          mountstate.SupervisorStateRunning,
	}
	if err := mountstate.WriteSupervisorState(mp, st); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mountstate.ClearSupervisorState(mp) })

	// Finished child → non-live supervisorPID that will not match stale state.
	cmd := exec.Command("true")
	if err := cmd.Run(); err != nil {
		t.Fatal(err)
	}
	foreignPID := cmd.ProcessState.Pid()
	if foreignPID == self || processAliveImpl(foreignPID) {
		t.Skip("could not obtain a dead foreign pid")
	}

	waitCh := make(chan error) // never closes
	err = waitForSupervisedMountReady(mp, cmd.Process, waitCh, "/dev/null", 300*time.Millisecond)
	if err == nil {
		t.Fatal("stale healthy state must not satisfy ready for a different supervisor PID")
	}
	if !strings.Contains(err.Error(), "timed out waiting") {
		t.Fatalf("error = %v, want ready timeout", err)
	}
}

func TestSupervisorLayerMetadataRoundTrip(t *testing.T) {
	mp := t.TempDir()
	for _, readOnly := range []bool{false, true} {
		st := mountstate.ProcessState{LayerID: "layer-42", LayerReadOnly: readOnly, LocalRoot: "/base", RemoteRoot: "/repo", Profile: "work", PackPaths: []string{"build"}}
		fresh, err := superviseCommandArgs(mountSuperviseStartRequest{MountPoint: mp, OriginalArgs: []string{"--layer", st.LayerID, mp}, LayerID: st.LayerID, LayerReadOnly: readOnly, LocalRoot: st.LocalRoot, RemoteRoot: st.RemoteRoot, Profile: st.Profile, PackPaths: st.PackPaths}, "")
		if err != nil {
			t.Fatal(err)
		}
		adopted, err := adoptSupervisorCommandArgs(mp, "", "", `["--layer","layer-42","/mnt"]`, 42, 7, mountstate.MountKindFUSE, st)
		if err != nil {
			t.Fatal(err)
		}
		for _, cmd := range [][]string{fresh, adopted} {
			err := runMountSuperviseWith(cmd[2:], func(cfg mountsupervisor.Config) error {
				if cfg.LayerID != st.LayerID || cfg.LayerReadOnly != readOnly || cfg.LocalRoot != st.LocalRoot || cfg.RemoteRoot != st.RemoteRoot || cfg.Profile != st.Profile || !reflect.DeepEqual(cfg.PackPaths, st.PackPaths) {
					t.Errorf("layer pack metadata changed during supervisor startup (adopt=%v, readOnly=%v)", cfg.Adopt, readOnly)
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestReadOnlyLayerUmountPack(t *testing.T) {
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	for _, flag := range []string{"--pack", "--pack-path", ""} {
		t.Run("pack"+flag, func(t *testing.T) {
			mp := t.TempDir()
			detached := false
			deps := umountDeps{
				requestStatus: fixedArchiveStatus("layer-42"),
				goos:          "linux", lookPath: fakeLookPath(map[string]bool{"fusermount3": true}),
				run: func([]string) error { detached = true; return nil },
				readProcessState: func(string) (mountstate.ProcessState, string, error) {
					return mountstate.ProcessState{ControlSocket: "fixture.sock", LayerID: "layer-42", LayerReadOnly: true, PackPaths: []string{"build"}}, "", nil
				},
				packAfterUnmount: func(context.Context, mountstate.ProcessState, []string, []string) error {
					t.Fatal("packed read-only layer")
					return nil
				},
				now: time.Now, sleep: time.Sleep, printErrf: func(string, ...any) {},
			}
			args := []string{"--timeout", "0"}
			if flag != "" {
				args = append(args, flag, "archive")
			}
			err := runUmount(append(args, mp), deps)
			if flag != "" {
				if detached || err == nil || !strings.Contains(err.Error(), "read-only layer") {
					t.Fatalf("detached=%v error=%v", detached, err)
				}
			} else if !detached || err != nil {
				t.Fatalf("auto-pack detached=%v error=%v", detached, err)
			}
		})
	}
}

func TestSupervisedLayerDefaultRootLookupExit(t *testing.T) {
	stubMountProfileAppendLogProbe(t)
	for _, tc := range []struct{ status, exit int }{{401, 5}, {403, 5}, {404, 5}, {503, 6}} {
		t.Run(strconv.Itoa(tc.status), func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/v1/layers/task=auth" {
					http.Error(w, "layer lookup failed", tc.status)
					return
				}
				http.NotFound(w, r)
			}))
			defer srv.Close()
			err := MountCmd([]string{"--supervised", "--foreground", "--mode=fuse", "--server", srv.URL, "--api-key", "test-key", "--profile=coding-agent", "--no-auto-unpack", "--layer", "task=auth", t.TempDir()})
			var coded interface{ ExitCode() int }
			if !errors.As(err, &coded) || coded.ExitCode() != tc.exit {
				t.Fatalf("lookup returned %v, want exit %d", err, tc.exit)
			}
		})
	}
}

func TestParentWaitsForLeaseAfterWorkerReadyTimeout(t *testing.T) {
	const childEnv = "DRIVE9_TEST_LEASE_READY_DIR"
	if dir := os.Getenv(childEnv); dir != "" {
		start := time.Now()
		cfg := mountsupervisor.Config{MountPoint: filepath.Join(dir, "mount"), LayerID: "layer-test",
			Executable: filepath.Join(dir, "worker"), WorkerArgs: []string{dir}, StopTimeout: time.Second, RestartWindow: time.Minute,
			Now:   func() time.Time { return start.Add(20 * time.Since(start)) },
			Sleep: func(d time.Duration) { time.Sleep(d / 20) },
		}
		err := mountsupervisor.Run(cfg)
		// The fake worker eventually stops with a permanent error. All three
		// attempts below must be observable before the parent's timeout.
		if err == nil {
			t.Fatal("expected permanent worker failure")
		}
		return
	}
	dir := t.TempDir()
	mp := filepath.Join(dir, "mount")
	if err := os.Mkdir(mp, 0700); err != nil {
		t.Fatal(err)
	}
	const worker = `#!/bin/sh
if mkdir "$1/bound" 2>/dev/null; then exec sleep 10; fi
if mkdir "$1/busy" 2>/dev/null; then exit 8; fi
touch "$1/retried"
exit 5
`
	if err := os.WriteFile(filepath.Join(dir, "worker"), []byte(worker), 0700); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestParentWaitsForLeaseAfterWorkerReadyTimeout$")
	cmd.Env = append(os.Environ(), childEnv+"="+dir)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	waitCh := make(chan error, 1)
	go func() { waitCh <- cmd.Wait() }()
	err := waitForSupervisedMountReady(mp, cmd.Process, waitCh, "/dev/null", 800*time.Millisecond)
	if err == nil || !strings.Contains(err.Error(), "before becoming ready") || ctx.Err() != nil {
		t.Fatalf("parent result %v (context %v)", err, ctx.Err())
	}
	for _, stage := range []string{"bound", "busy", "retried"} {
		if _, err := os.Stat(filepath.Join(dir, stage)); err != nil {
			t.Errorf("missing worker stage %s: %v", stage, err)
		}
	}
}

func TestParentReturnsTerminalSupervisorStateDuringLeaseWait(t *testing.T) {
	const childEnv = "DRIVE9_TEST_TERMINAL_SUPERVISOR"
	if mp := os.Getenv(childEnv); mp != "" {
		state := os.Getenv("DRIVE9_TEST_SUPERVISOR_STATE")
		id, err := mountstate.ProcessCreationTime(os.Getpid())
		if err != nil {
			t.Fatal(err)
		}
		held, err := mountsupervisor.TryExclusive(mp, func() error {
			stopping := make(chan os.Signal, 1)
			if state == mountstate.SupervisorStateCircuitOpen {
				signal.Notify(stopping, syscall.SIGTERM)
				defer signal.Stop(stopping)
			}
			err := mountstate.WriteSupervisorState(mp, mountstate.SupervisorState{
				PID: os.Getpid(), CreationTime: id, MountPoint: mp, State: state,
				LayerLeaseRecoveryUntil: time.Now().Add(time.Hour),
			})
			if err != nil {
				return err
			}
			if state == mountstate.SupervisorStateFailed && os.Getenv("DRIVE9_TEST_SUPERVISOR_STUCK") == "" {
				time.Sleep(750 * time.Millisecond)
				return os.WriteFile(filepath.Join(mp, "finished-cleanup"), nil, 0600)
			}
			if state == mountstate.SupervisorStateCircuitOpen {
				<-stopping
				return os.WriteFile(filepath.Join(mp, "finished-cleanup"), nil, 0600)
			}
			time.Sleep(time.Minute)
			return nil
		})
		if err != nil || !held {
			t.Fatalf("child lock: held=%t, err=%v", held, err)
		}
		return
	}
	for _, tc := range []struct {
		name, state string
		stuck       bool
	}{
		{"failed", mountstate.SupervisorStateFailed, false},
		{"circuit-open", mountstate.SupervisorStateCircuitOpen, false},
		{"stuck-failed", mountstate.SupervisorStateFailed, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := t.TempDir()
			t.Cleanup(func() { _ = mountstate.ClearSupervisorState(mp) })
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestParentReturnsTerminalSupervisorStateDuringLeaseWait$")
			cmd.Env = append(os.Environ(), childEnv+"="+mp, "DRIVE9_TEST_SUPERVISOR_STATE="+tc.state)
			if tc.stuck {
				cmd.Env = append(cmd.Env, "DRIVE9_TEST_SUPERVISOR_STUCK=1")
			}
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			wait := make(chan error, 1)
			go func() { wait <- cmd.Wait() }()
			err := waitForSupervisedMountReady(mp, cmd.Process, wait, "/dev/null", 10*time.Second)
			if err == nil || !strings.Contains(err.Error(), tc.state) || ctx.Err() != nil {
				t.Fatalf("parent result %v (context %v)", err, ctx.Err())
			}
			if processAliveImpl(cmd.Process.Pid) {
				t.Error("child still alive after startup failure")
			}
			if held, err := mountsupervisor.TryExclusive(mp, nil); err != nil || !held {
				t.Errorf("retry cannot acquire supervisor lock: held=%t, err=%v", held, err)
			}
			if !tc.stuck {
				if _, err := os.Stat(filepath.Join(mp, "finished-cleanup")); err != nil {
					t.Error(err)
				}
			}
		})
	}
}

// The supervisor refuses to adopt a worker whose published identity differs from
// the requested one, so ensure must forward the recorded remote root, profile and
// pack paths for every mount kind (not only for layer mounts).
func TestAdoptSupervisorCommandArgsForwardsRecordedMountIdentity(t *testing.T) {
	mp := t.TempDir()
	if err := mountstate.WriteSupervisorState(mp, mountstate.SupervisorState{
		PID:        os.Getpid(),
		MountPoint: mp,
		State:      mountstate.SupervisorStateRunning,
		WorkerPID:  42,
		RemoteRoot: "/repo",
		Profile:    "coding-agent",
		PackPaths:  []string{"build"},
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mountstate.ClearSupervisorState(mp) })

	args, err := adoptSupervisorCommandArgs(mp, "/tmp/x.log", "https://s", `["/mnt"]`, 42, 7, mountstate.MountKindFUSE, mountstate.ProcessState{})
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for i := 0; i < len(args)-1; i++ {
		switch args[i] {
		case "--remote-root", "--profile", "--pack-paths-json":
			got[args[i]] = args[i+1]
		}
	}
	if got["--remote-root"] != "/repo" {
		t.Fatalf("args %v: --remote-root=%q", args, got["--remote-root"])
	}
	if got["--profile"] != "coding-agent" {
		t.Fatalf("args %v: --profile=%q", args, got["--profile"])
	}
	if got["--pack-paths-json"] != `["build"]` {
		t.Fatalf("args %v: --pack-paths-json=%q", args, got["--pack-paths-json"])
	}
}

// A local overlay has a local root without a layer: ensure must forward it so the
// adopted supervisor does not clear the recorded root.
func TestAdoptSupervisorCommandArgsForwardsLocalRootWithoutLayer(t *testing.T) {
	mp := t.TempDir()
	args, err := adoptSupervisorCommandArgs(mp, "/tmp/x.log", "https://s", `["/mnt"]`, 42, 7, mountstate.MountKindFUSE, mountstate.ProcessState{LocalRoot: "/base"})
	if err != nil {
		t.Fatal(err)
	}
	got := ""
	for i := 0; i < len(args)-1; i++ {
		if args[i] == "--local-root-meta" {
			got = args[i+1]
		}
	}
	if got != "/base" {
		t.Fatalf("args %v: --local-root-meta=%q", args, got)
	}
}

// A pidfile that belongs to another worker must not supply the adopted identity.
func TestRecordedAdoptIdentityIgnoresStalePidfile(t *testing.T) {
	mp := t.TempDir()
	if _, err := mountstate.WriteProcessState(mp, mountstate.ProcessState{
		PID:        os.Getpid(),
		Role:       mountstate.RoleSupervisor,
		Supervise:  true,
		WorkerPID:  999,
		MountPoint: mp,
		MountKind:  mountstate.MountKindFUSE,
		RemoteRoot: "/stale",
		Profile:    "portable",
		PackPaths:  []string{"stale/"},
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mountstate.ClearSupervisorState(mp) })

	remoteRoot, profile, packs := recordedAdoptIdentity(mp, mountstate.ProcessState{}, 42)
	if remoteRoot != "" || profile != "" || len(packs) != 0 {
		t.Fatalf("stale pidfile leaked into adoption identity: %q %q %v", remoteRoot, profile, packs)
	}
}
