package cli

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/mountstate"
)

func fakeLookPath(binMap map[string]bool) func(string) (string, error) {
	return func(name string) (string, error) {
		if binMap[name] {
			return "/usr/bin/" + name, nil
		}
		return "", errors.New("not found")
	}
}

func containsString(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}

func TestUmountArgvDarwin(t *testing.T) {
	got, err := umountArgv("darwin", fakeLookPath(nil), "/mnt/drive9")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := []string{"umount", "/mnt/drive9"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("argv = %v, want %v", got, want)
	}
}

func TestUmountArgvPrefersFusermount3(t *testing.T) {
	got, err := umountArgv("linux", fakeLookPath(map[string]bool{
		"fusermount3": true,
		"fusermount":  true,
		"umount":      true,
	}), "/mnt/drive9")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := []string{"fusermount3", "-u", "/mnt/drive9"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("argv = %v, want %v", got, want)
	}
}

func TestUmountArgvFallsBackToFusermount(t *testing.T) {
	got, err := umountArgv("linux", fakeLookPath(map[string]bool{
		"fusermount": true,
	}), "/mnt/drive9")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := []string{"fusermount", "-u", "/mnt/drive9"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("argv = %v, want %v", got, want)
	}
}

func TestUmountArgvFallsBackToUmount(t *testing.T) {
	got, err := umountArgv("linux", fakeLookPath(map[string]bool{
		"umount": true,
	}), "/mnt/drive9")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := []string{"umount", "/mnt/drive9"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("argv = %v, want %v", got, want)
	}
}

func TestUmountArgvNoBinary(t *testing.T) {
	_, err := umountArgv("linux", fakeLookPath(nil), "/mnt/drive9")
	if err == nil {
		t.Fatal("expected error when no unmount binaries are available")
	}
}

func TestUmountArgvWindows(t *testing.T) {
	got, err := umountArgv("windows", fakeLookPath(nil), "x:\\")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := []string{"net", "use", "X:", "/delete", "/y"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("argv = %v, want %v", got, want)
	}
}

func TestUmountArgvWindowsRejectsNonDriveLetter(t *testing.T) {
	_, err := umountArgv("windows", fakeLookPath(nil), "C:\\temp\\drive9")
	if err == nil {
		t.Fatal("expected invalid Windows mountpoint to fail")
	}
	if !strings.Contains(err.Error(), "drive letter like \"X:\"") {
		t.Fatalf("error = %v, want drive-letter guidance", err)
	}
}

func TestRunUmountWaitsForMountProcessExit(t *testing.T) {
	now := time.Unix(100, 0)
	runCalls := 0
	aliveCalls := 0
	deps := umountDeps{
		goos:     "linux",
		lookPath: fakeLookPath(map[string]bool{"fusermount3": true}),
		run: func(argv []string) error {
			runCalls++
			want := []string{"fusermount3", "-u", "/mnt/drive9"}
			if !reflect.DeepEqual(argv, want) {
				t.Fatalf("argv = %v, want %v", argv, want)
			}
			return nil
		},
		readPID: func(mountPoint string) (int, string, error) {
			if mountPoint != "/mnt/drive9" {
				t.Fatalf("mountPoint = %q", mountPoint)
			}
			return 1234, "/tmp/drive9.pid", nil
		},
		pidAlive: func(pid int) bool {
			if pid != 1234 {
				t.Fatalf("pid = %d", pid)
			}
			aliveCalls++
			return aliveCalls < 3
		},
		now:       func() time.Time { return now },
		sleep:     func(d time.Duration) { now = now.Add(d) },
		printErrf: func(string, ...any) {},
	}

	if err := runUmount([]string{"/mnt/drive9"}, deps); err != nil {
		t.Fatalf("runUmount: %v", err)
	}
	if runCalls != 1 {
		t.Fatalf("runCalls = %d, want 1", runCalls)
	}
	if aliveCalls != 3 {
		t.Fatalf("aliveCalls = %d, want 3", aliveCalls)
	}
}

func TestRunUmountReturnsTimeoutWhenMountProcessStillAlive(t *testing.T) {
	now := time.Unix(100, 0)
	deps := umountDeps{
		goos:     "linux",
		lookPath: fakeLookPath(map[string]bool{"fusermount3": true}),
		run:      func([]string) error { return nil },
		readPID:  func(string) (int, string, error) { return 1234, "/tmp/drive9.pid", nil },
		pidAlive: func(int) bool { return true },
		now:      func() time.Time { return now },
		sleep:    func(d time.Duration) { now = now.Add(d) },
		printErrf: func(format string, args ...any) {
			if !strings.Contains(format, "still running") {
				t.Fatalf("printErrf format = %q", format)
			}
		},
	}

	err := runUmount([]string{"--timeout", "250ms", "/mnt/drive9"}, deps)
	if err == nil {
		t.Fatal("expected timeout error")
	}
	if !strings.Contains(err.Error(), "still running") {
		t.Fatalf("error = %v, want still running", err)
	}
	if !strings.Contains(err.Error(), "/tmp/drive9.pid") {
		t.Fatalf("error = %v, want pid file path", err)
	}
}

func TestRunUmountDoesNotBlockOnStalePID(t *testing.T) {
	aliveCalls := 0
	deps := umountDeps{
		goos:     "linux",
		lookPath: fakeLookPath(map[string]bool{"fusermount3": true}),
		run:      func([]string) error { return nil },
		readProcessState: func(string) (mountstate.ProcessState, string, error) {
			return mountstate.ProcessState{PID: 1234}, "/tmp/drive9.pid", nil
		},
		readPID: func(string) (int, string, error) {
			t.Fatal("readPID should not be called when process state is available")
			return 0, "", nil
		},
		pidAlive: func(int) bool {
			aliveCalls++
			return false
		},
		now:       time.Now,
		sleep:     func(time.Duration) { t.Fatal("sleep should not be called for stale pid") },
		printErrf: func(string, ...any) {},
	}

	if err := runUmount([]string{"/mnt/drive9"}, deps); err != nil {
		t.Fatalf("runUmount: %v", err)
	}
	if aliveCalls != 1 {
		t.Fatalf("aliveCalls = %d, want 1", aliveCalls)
	}
}

func TestRunUmountSuccessorDoesNotWaitOrFusermount(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("supervised umount fencing is not used on Windows")
	}
	mp := t.TempDir()
	cmd := exec.Command("true")
	if err := cmd.Run(); err != nil {
		t.Fatal(err)
	}
	foreign := cmd.ProcessState.Pid()
	if processAliveImpl(foreign) {
		t.Skip("need a dead foreign pid")
	}
	if err := mountstate.WriteSupervisorState(mp, mountstate.SupervisorState{
		PID: foreign, CreationTime: 99, WorkerPID: foreign, WorkerCreation: 99,
		MountPoint: mp, State: mountstate.SupervisorStateRunning,
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mountstate.ClearSupervisorState(mp) })

	oldLock := tryExclusiveReadyTimeout
	tryExclusiveReadyTimeout = func(string, func() error) (bool, error) {
		return false, nil // successor holds flock
	}
	t.Cleanup(func() { tryExclusiveReadyTimeout = oldLock })

	runCalls := 0
	deps := umountDeps{
		goos:     "linux",
		lookPath: fakeLookPath(map[string]bool{"fusermount3": true}),
		run: func([]string) error {
			runCalls++
			return nil
		},
		readProcessState: func(string) (mountstate.ProcessState, string, error) {
			return mountstate.ProcessState{PID: foreign, WorkerPID: foreign, Supervise: true}, "/tmp/fake.pid", nil
		},
		terminate: func(int, time.Duration) error {
			t.Fatal("must not terminate successor")
			return nil
		},
		pidAlive: func(int) bool {
			t.Fatal("must not poll successor pid")
			return true
		},
		now:       time.Now,
		sleep:     func(time.Duration) { t.Fatal("must not wait on successor") },
		printErrf: func(string, ...any) {},
	}
	if err := runUmount([]string{mp}, deps); err != nil {
		t.Fatalf("runUmount: %v", err)
	}
	if runCalls != 0 {
		t.Fatalf("fusermount called %d times, want 0", runCalls)
	}
}

func TestRunUmountNoPIDFileReturnsSuccess(t *testing.T) {
	deps := umountDeps{
		goos:     "linux",
		lookPath: fakeLookPath(map[string]bool{"fusermount3": true}),
		run:      func([]string) error { return nil },
		readProcessState: func(string) (mountstate.ProcessState, string, error) {
			return mountstate.ProcessState{}, "/tmp/drive9.pid", os.ErrNotExist
		},
		readPID: func(string) (int, string, error) {
			t.Fatal("readPID should not be called when process state reader reports no file")
			return 0, "", nil
		},
		terminate: func(int, time.Duration) error { t.Fatal("terminate should not be called without pid file"); return nil },
		remove:    func(string) error { t.Fatal("remove should not be called without pid file"); return nil },
		pidAlive:  func(int) bool { t.Fatal("pidAlive should not be called without pid file"); return false },
		now:       time.Now,
		sleep:     func(time.Duration) {},
		printErrf: func(string, ...any) {},
	}

	if err := runUmount([]string{"/mnt/drive9"}, deps); err != nil {
		t.Fatalf("runUmount: %v", err)
	}
}

func TestRunUmountNonWindowsTimeoutZeroSkipsPIDWait(t *testing.T) {
	deps := umountDeps{
		goos:     "linux",
		lookPath: fakeLookPath(map[string]bool{"fusermount3": true}),
		run:      func([]string) error { return nil },
		readProcessState: func(string) (mountstate.ProcessState, string, error) {
			return mountstate.ProcessState{}, "/tmp/drive9.pid", os.ErrNotExist
		},
		readPID: func(string) (int, string, error) {
			t.Fatal("readPID should not be called when timeout is zero on non-Windows FUSE path")
			return 0, "", nil
		},
		terminate: func(int, time.Duration) error {
			t.Fatal("terminate should not be called on non-Windows timeout-zero path")
			return nil
		},
		remove: func(string) error {
			t.Fatal("remove should not be called on non-Windows timeout-zero path")
			return nil
		},
		pidAlive: func(int) bool {
			t.Fatal("pidAlive should not be called on non-Windows timeout-zero path")
			return false
		},
		now:       time.Now,
		sleep:     func(time.Duration) {},
		printErrf: func(string, ...any) {},
	}

	if err := runUmount([]string{"--timeout", "0", "/mnt/drive9"}, deps); err != nil {
		t.Fatalf("runUmount: %v", err)
	}
}

func TestRunUmountTerminatesNonWindowsWebDAVBridge(t *testing.T) {
	runCalls := 0
	stateReads := 0
	terminateCalls := 0
	removeCalls := 0
	deps := umountDeps{
		goos:     "linux",
		lookPath: fakeLookPath(map[string]bool{"fusermount3": true}),
		run: func(argv []string) error {
			runCalls++
			want := []string{"fusermount3", "-u", "/mnt/drive9"}
			if !reflect.DeepEqual(argv, want) {
				t.Fatalf("argv = %v, want %v", argv, want)
			}
			return nil
		},
		readProcessState: func(mountPoint string) (mountstate.ProcessState, string, error) {
			stateReads++
			if mountPoint != "/mnt/drive9" {
				t.Fatalf("mountPoint = %q", mountPoint)
			}
			return mountstate.ProcessState{PID: 1234, MountKind: mountstate.MountKindWebDAV}, "/tmp/drive9-webdav.pid", nil
		},
		readPID: func(string) (int, string, error) {
			t.Fatal("readPID should not be called when process state is available")
			return 0, "", nil
		},
		terminateState: func(state mountstate.ProcessState, waitTimeout time.Duration) error {
			terminateCalls++
			if state.PID != 1234 {
				t.Fatalf("pid = %d, want 1234", state.PID)
			}
			if waitTimeout != 250*time.Millisecond {
				t.Fatalf("waitTimeout = %s, want 250ms", waitTimeout)
			}
			return nil
		},
		remove: func(path string) error {
			removeCalls++
			if path != "/tmp/drive9-webdav.pid" {
				t.Fatalf("path = %q, want /tmp/drive9-webdav.pid", path)
			}
			return nil
		},
		pidAlive:  func(int) bool { t.Fatal("pidAlive should not be called for WebDAV bridge termination"); return false },
		now:       time.Now,
		sleep:     func(time.Duration) {},
		printErrf: func(string, ...any) {},
	}

	if err := runUmount([]string{"--timeout", "250ms", "/mnt/drive9"}, deps); err != nil {
		t.Fatalf("runUmount: %v", err)
	}
	if runCalls != 1 {
		t.Fatalf("runCalls = %d, want 1", runCalls)
	}
	if stateReads < 1 {
		t.Fatal("readProcessState was not called")
	}
	if terminateCalls != 1 {
		t.Fatalf("terminateCalls = %d, want 1", terminateCalls)
	}
	if removeCalls != 1 {
		t.Fatalf("removeCalls = %d, want 1", removeCalls)
	}
}

func TestRunUmountNonWindowsWebDAVStillCleansUpAfterUnmountFailure(t *testing.T) {
	runErr := errors.New("fusermount failed")
	runCalls := 0
	terminateCalls := 0
	removeCalls := 0
	deps := umountDeps{
		goos:     "linux",
		lookPath: fakeLookPath(map[string]bool{"fusermount3": true}),
		run: func(argv []string) error {
			runCalls++
			want := []string{"fusermount3", "-u", "/mnt/drive9"}
			if !reflect.DeepEqual(argv, want) {
				t.Fatalf("argv = %v, want %v", argv, want)
			}
			return runErr
		},
		readProcessState: func(mountPoint string) (mountstate.ProcessState, string, error) {
			if mountPoint != "/mnt/drive9" {
				t.Fatalf("mountPoint = %q", mountPoint)
			}
			return mountstate.ProcessState{
				PID:          1234,
				CreationTime: 99,
				MountKind:    mountstate.MountKindWebDAV,
			}, "/tmp/drive9-webdav.pid", nil
		},
		terminateState: func(state mountstate.ProcessState, waitTimeout time.Duration) error {
			terminateCalls++
			if state.PID != 1234 {
				t.Fatalf("pid = %d, want 1234", state.PID)
			}
			if waitTimeout != 250*time.Millisecond {
				t.Fatalf("waitTimeout = %s, want 250ms", waitTimeout)
			}
			return nil
		},
		remove: func(path string) error {
			removeCalls++
			if path != "/tmp/drive9-webdav.pid" {
				t.Fatalf("path = %q, want /tmp/drive9-webdav.pid", path)
			}
			return nil
		},
		pidAlive:  func(int) bool { t.Fatal("pidAlive should not be called for WebDAV bridge termination"); return false },
		now:       time.Now,
		sleep:     func(time.Duration) {},
		printErrf: func(string, ...any) {},
	}

	err := runUmount([]string{"--timeout", "250ms", "/mnt/drive9"}, deps)
	if !errors.Is(err, runErr) {
		t.Fatalf("err = %v, want %v", err, runErr)
	}
	if runCalls != 1 {
		t.Fatalf("runCalls = %d, want 1", runCalls)
	}
	if terminateCalls != 1 {
		t.Fatalf("terminateCalls = %d, want 1", terminateCalls)
	}
	if removeCalls != 1 {
		t.Fatalf("removeCalls = %d, want 1", removeCalls)
	}
}

func TestRunUmountWindowsTerminatesMountProcess(t *testing.T) {
	now := time.Unix(100, 0)
	runCalls := 0
	terminateCalls := 0
	removeCalls := 0
	deps := umountDeps{
		goos:     "windows",
		lookPath: fakeLookPath(nil),
		run: func(argv []string) error {
			runCalls++
			want := []string{"net", "use", "X:", "/delete", "/y"}
			if !reflect.DeepEqual(argv, want) {
				t.Fatalf("argv = %v, want %v", argv, want)
			}
			return nil
		},
		readProcessState: func(mountPoint string) (mountstate.ProcessState, string, error) {
			if mountPoint != "X:\\" {
				t.Fatalf("mountPoint = %q, want %q", mountPoint, "X:\\")
			}
			return mountstate.ProcessState{PID: 4321, CreationTime: 99}, "C:/tmp/drive9-webdav.pid", nil
		},
		terminateState: func(state mountstate.ProcessState, waitTimeout time.Duration) error {
			terminateCalls++
			if state.PID != 4321 {
				t.Fatalf("pid = %d, want 4321", state.PID)
			}
			if state.CreationTime != 99 {
				t.Fatalf("creationTime = %d, want 99", state.CreationTime)
			}
			if waitTimeout != 60*time.Second {
				t.Fatalf("waitTimeout = %s, want %s", waitTimeout, 60*time.Second)
			}
			return nil
		},
		remove: func(path string) error {
			removeCalls++
			if path != "C:/tmp/drive9-webdav.pid" {
				t.Fatalf("path = %q, want %q", path, "C:/tmp/drive9-webdav.pid")
			}
			return nil
		},
		pidAlive: func(pid int) bool {
			t.Fatalf("pidAlive should not be called on Windows; terminate handles the wait path")
			return false
		},
		now:       func() time.Time { return now },
		sleep:     func(d time.Duration) { now = now.Add(d) },
		printErrf: func(string, ...any) {},
	}

	if err := runUmount([]string{"x:\\"}, deps); err != nil {
		t.Fatalf("runUmount: %v", err)
	}
	if runCalls != 1 {
		t.Fatalf("runCalls = %d, want 1", runCalls)
	}
	if terminateCalls != 1 {
		t.Fatalf("terminateCalls = %d, want 1", terminateCalls)
	}
	if removeCalls != 1 {
		t.Fatalf("removeCalls = %d, want 1", removeCalls)
	}
}

func TestRunUmountWindowsStillCleansUpAfterUnmountFailure(t *testing.T) {
	now := time.Unix(100, 0)
	runErr := errors.New("net use failed")
	runCalls := 0
	terminateCalls := 0
	removeCalls := 0
	deps := umountDeps{
		goos:     "windows",
		lookPath: fakeLookPath(nil),
		run: func(argv []string) error {
			runCalls++
			want := []string{"net", "use", "X:", "/delete", "/y"}
			if !reflect.DeepEqual(argv, want) {
				t.Fatalf("argv = %v, want %v", argv, want)
			}
			return runErr
		},
		readProcessState: func(mountPoint string) (mountstate.ProcessState, string, error) {
			if mountPoint != "X:\\" {
				t.Fatalf("mountPoint = %q, want %q", mountPoint, "X:\\")
			}
			return mountstate.ProcessState{PID: 4321, CreationTime: 99}, "C:/tmp/drive9-webdav.pid", nil
		},
		terminateState: func(state mountstate.ProcessState, waitTimeout time.Duration) error {
			terminateCalls++
			if state.PID != 4321 {
				t.Fatalf("pid = %d, want 4321", state.PID)
			}
			if state.CreationTime != 99 {
				t.Fatalf("creationTime = %d, want 99", state.CreationTime)
			}
			if waitTimeout != 60*time.Second {
				t.Fatalf("waitTimeout = %s, want %s", waitTimeout, 60*time.Second)
			}
			return nil
		},
		remove: func(path string) error {
			removeCalls++
			if path != "C:/tmp/drive9-webdav.pid" {
				t.Fatalf("path = %q, want %q", path, "C:/tmp/drive9-webdav.pid")
			}
			return nil
		},
		pidAlive:  func(int) bool { t.Fatal("pidAlive should not be called on Windows"); return false },
		now:       func() time.Time { return now },
		sleep:     func(d time.Duration) { now = now.Add(d) },
		printErrf: func(string, ...any) {},
	}

	err := runUmount([]string{"x:\\"}, deps)
	if !errors.Is(err, runErr) {
		t.Fatalf("err = %v, want %v", err, runErr)
	}
	if runCalls != 1 {
		t.Fatalf("runCalls = %d, want 1", runCalls)
	}
	if terminateCalls != 1 {
		t.Fatalf("terminateCalls = %d, want 1", terminateCalls)
	}
	if removeCalls != 1 {
		t.Fatalf("removeCalls = %d, want 1", removeCalls)
	}
}

func TestTerminateProcessWaitsAfterSuccessfulKill(t *testing.T) {
	oldWaitForProcessExit := waitForProcessExit
	t.Cleanup(func() { waitForProcessExit = oldWaitForProcessExit })

	called := false
	waitForProcessExit = func(pid int, timeout time.Duration) error {
		called = true
		if pid <= 0 {
			t.Fatalf("pid = %d, want > 0", pid)
		}
		if timeout != 50*time.Millisecond {
			t.Fatalf("timeout = %s, want %s", timeout, 50*time.Millisecond)
		}
		return nil
	}

	cmd := exec.Command("cmd", "/c", "pause")
	if runtime.GOOS != "windows" {
		cmd = exec.Command("sh", "-c", "sleep 30")
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start helper process: %v", err)
	}
	defer func() {
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
	}()

	if err := terminateProcess(cmd.Process.Pid, 50*time.Millisecond); err != nil {
		t.Fatalf("terminateProcess: %v", err)
	}
	if !called {
		t.Fatal("waitForProcessExit was not called after successful kill")
	}
	_, _ = cmd.Process.Wait()
}

func TestTerminateMountProcessRejectsUnsafeWebDAVState(t *testing.T) {
	err := terminateMountProcess(mountstate.ProcessState{
		PID:       os.Getpid(),
		MountKind: mountstate.MountKindWebDAV,
	}, time.Millisecond)
	if !errors.Is(err, errMountProcessStateUnsafe) {
		t.Fatalf("err = %v, want unsafe mount process state", err)
	}
}

func TestTerminateMountProcessRejectsStaleWebDAVState(t *testing.T) {
	creationTime, err := processCreationTimeByPID(os.Getpid())
	if err != nil {
		t.Fatalf("processCreationTimeByPID: %v", err)
	}
	err = terminateMountProcess(mountstate.ProcessState{
		PID:          os.Getpid(),
		CreationTime: creationTime + 1,
		MountKind:    mountstate.MountKindWebDAV,
	}, time.Millisecond)
	if !errors.Is(err, errMountProcessStateStale) {
		t.Fatalf("err = %v, want stale mount process state", err)
	}
}

func TestRunUmountWindowsStalePIDFileDoesNotTerminateProcess(t *testing.T) {
	runCalls := 0
	removeCalls := 0
	deps := umountDeps{
		goos:     "windows",
		lookPath: fakeLookPath(nil),
		run: func(argv []string) error {
			runCalls++
			want := []string{"net", "use", "X:", "/delete", "/y"}
			if !reflect.DeepEqual(argv, want) {
				t.Fatalf("argv = %v, want %v", argv, want)
			}
			return nil
		},
		readProcessState: func(mountPoint string) (mountstate.ProcessState, string, error) {
			if mountPoint != "X:\\" {
				t.Fatalf("mountPoint = %q, want %q", mountPoint, "X:\\")
			}
			return mountstate.ProcessState{PID: 9999, CreationTime: 123}, "C:/tmp/drive9-webdav.pid", nil
		},
		terminateState: func(state mountstate.ProcessState, waitTimeout time.Duration) error {
			if state.PID != 9999 {
				t.Fatalf("pid = %d, want 9999", state.PID)
			}
			return fmt.Errorf("%w: pid reused", errMountProcessStateStale)
		},
		remove: func(path string) error {
			removeCalls++
			if path != "C:/tmp/drive9-webdav.pid" {
				t.Fatalf("path = %q, want %q", path, "C:/tmp/drive9-webdav.pid")
			}
			return nil
		},
		now:       time.Now,
		sleep:     func(time.Duration) {},
		printErrf: func(string, ...any) {},
	}

	if err := runUmount([]string{"x:\\"}, deps); err != nil {
		t.Fatalf("runUmount: %v", err)
	}
	if runCalls != 1 {
		t.Fatalf("runCalls = %d, want 1", runCalls)
	}
	if removeCalls != 1 {
		t.Fatalf("removeCalls = %d, want 1", removeCalls)
	}
}

func TestRunUmountWindowsPermissionErrorKeepsPIDFile(t *testing.T) {
	runCalls := 0
	removeCalls := 0
	inspectErr := errors.New("access is denied")
	deps := umountDeps{
		goos:     "windows",
		lookPath: fakeLookPath(nil),
		run: func(argv []string) error {
			runCalls++
			want := []string{"net", "use", "X:", "/delete", "/y"}
			if !reflect.DeepEqual(argv, want) {
				t.Fatalf("argv = %v, want %v", argv, want)
			}
			return nil
		},
		readProcessState: func(mountPoint string) (mountstate.ProcessState, string, error) {
			if mountPoint != "X:\\" {
				t.Fatalf("mountPoint = %q, want %q", mountPoint, "X:\\")
			}
			return mountstate.ProcessState{PID: 4321, CreationTime: 99}, "C:/tmp/drive9-webdav.pid", nil
		},
		terminateState: func(state mountstate.ProcessState, waitTimeout time.Duration) error {
			if state.PID != 4321 {
				t.Fatalf("pid = %d, want 4321", state.PID)
			}
			if state.CreationTime != 99 {
				t.Fatalf("creationTime = %d, want 99", state.CreationTime)
			}
			return inspectErr
		},
		remove: func(path string) error {
			removeCalls++
			if path != "C:/tmp/drive9-webdav.pid" {
				t.Fatalf("path = %q, want %q", path, "C:/tmp/drive9-webdav.pid")
			}
			return nil
		},
		now:       time.Now,
		sleep:     func(time.Duration) {},
		printErrf: func(string, ...any) {},
	}

	err := runUmount([]string{"x:\\"}, deps)
	if err == nil {
		t.Fatal("expected permission error")
	}
	if !errors.Is(err, inspectErr) {
		t.Fatalf("err = %v, want wrapped %v", err, inspectErr)
	}
	if runCalls != 1 {
		t.Fatalf("runCalls = %d, want 1", runCalls)
	}
	if removeCalls != 0 {
		t.Fatalf("removeCalls = %d, want 0", removeCalls)
	}
}

// TestResolveMountCredentials_OwnerFromResolver binds a mount to an owner
// API key sourced from the resolver (no --api-key flag). Asserts that
// apiKey routes through MountOptions.APIKey and token stays empty, which
// in pkg/fuse.Mount dispatches to client.New (tenantAuthMiddleware path).
func TestResolveMountCredentials_OwnerFromResolver(t *testing.T) {
	r := ResolvedCredentials{
		Kind:   CredentialOwner,
		Server: "https://owner.example",
		APIKey: "sk-owner",
	}
	server, apiKey, token, err := resolveMountCredentials(r, "", "")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if server != "https://owner.example" {
		t.Fatalf("server = %q", server)
	}
	if apiKey != "sk-owner" {
		t.Fatalf("apiKey = %q, want sk-owner", apiKey)
	}
	if token != "" {
		t.Fatalf("token = %q, want empty (owner path)", token)
	}
}

// TestResolveMountCredentials_DelegatedFromResolver binds a mount to a
// delegated JWT sourced from the resolver (active context or
// DRIVE9_VAULT_TOKEN). Asserts that token routes through MountOptions.Token
// and apiKey stays empty, which in pkg/fuse.Mount dispatches to
// client.NewWithToken (capabilityAuthMiddleware path).
func TestResolveMountCredentials_DelegatedFromResolver(t *testing.T) {
	r := ResolvedCredentials{
		Kind:   CredentialDelegated,
		Server: "https://delegated.example",
		Token:  "jwt-aaa.bbb.ccc",
	}
	server, apiKey, token, err := resolveMountCredentials(r, "", "")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if server != "https://delegated.example" {
		t.Fatalf("server = %q", server)
	}
	if apiKey != "" {
		t.Fatalf("apiKey = %q, want empty (delegated path)", apiKey)
	}
	if token != "jwt-aaa.bbb.ccc" {
		t.Fatalf("token = %q, want jwt-aaa.bbb.ccc", token)
	}
}

// TestResolveMountCredentials_Invariant6Snapshot is the CLI-layer half of
// Invariant #6: the credential captured at mount time MUST NOT be
// retroactively overridden by a later resolver snapshot (e.g. `ctx use`
// between call and mount). We simulate by taking two independent
// snapshots and asserting both were captured as-of their respective
// resolver states. There is no shared mutable state the second call can
// mutate into the first.
func TestResolveMountCredentials_Invariant6Snapshot(t *testing.T) {
	first := ResolvedCredentials{Kind: CredentialDelegated, Server: "https://s.example", Token: "jwt-original"}
	_, _, tok1, err := resolveMountCredentials(first, "", "")
	if err != nil {
		t.Fatalf("first: %v", err)
	}

	// Simulate `ctx use other-context` happening between two mount
	// attempts. Since the helper is pure, the second call cannot affect
	// the first's result - the first mount's binding is already frozen
	// into its returned triple.
	second := ResolvedCredentials{Kind: CredentialOwner, Server: "https://s.example", APIKey: "sk-rotated"}
	_, api2, tok2, err := resolveMountCredentials(second, "", "")
	if err != nil {
		t.Fatalf("second: %v", err)
	}

	if tok1 != "jwt-original" {
		t.Fatalf("first mount token = %q, want jwt-original (Invariant #6: first mount binding is frozen)", tok1)
	}
	if api2 != "sk-rotated" || tok2 != "" {
		t.Fatalf("second mount (apiKey=%q, token=%q) want (sk-rotated, empty)", api2, tok2)
	}
}

// TestResolveMountCredentials_FlagAPIKeyBeatsResolver documents that an
// explicit --api-key flag forces the owner path even when the resolver
// would otherwise return a delegated token. The flag is owner-only by
// construction; there is no --token flag.
func TestResolveMountCredentials_FlagAPIKeyBeatsResolver(t *testing.T) {
	r := ResolvedCredentials{
		Kind:   CredentialDelegated,
		Server: "https://s.example",
		Token:  "jwt-should-be-ignored",
	}
	_, apiKey, token, err := resolveMountCredentials(r, "", "sk-flag-owner")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if apiKey != "sk-flag-owner" {
		t.Fatalf("apiKey = %q, want sk-flag-owner (flag wins)", apiKey)
	}
	if token != "" {
		t.Fatalf("token = %q, want empty when --api-key given", token)
	}
}

// TestResolveMountCredentials_MissingCredential rejects mounts where
// neither a flag nor resolver produced a credential. Mount must refuse
// rather than silently succeed against a public endpoint.
func TestResolveMountCredentials_MissingCredential(t *testing.T) {
	r := ResolvedCredentials{Server: "https://s.example"} // Kind=CredentialNone
	_, _, _, err := resolveMountCredentials(r, "", "")
	if err == nil {
		t.Fatal("expected error when no credential is available")
	}
}

// TestResolveMountCredentials_MissingServer rejects mounts with no
// server URL (neither flag, env, nor config).
func TestResolveMountCredentials_MissingServer(t *testing.T) {
	r := ResolvedCredentials{Kind: CredentialOwner, APIKey: "sk-owner"}
	_, _, _, err := resolveMountCredentials(r, "", "")
	if err == nil {
		t.Fatal("expected error when no server URL is available")
	}
}

func TestMountCmdStartsBackgroundByDefault(t *testing.T) {
	oldStartMountBackground := startMountBackground
	oldStartSupervised := startMountSupervisedBackground
	oldMountFuse := mountFuse
	t.Cleanup(func() {
		startMountBackground = oldStartMountBackground
		startMountSupervisedBackground = oldStartSupervised
		mountFuse = oldMountFuse
	})

	var gotSupervised mountSuperviseStartRequest
	var gotLegacy mountBackgroundRequest
	startMountSupervisedBackground = func(req mountSuperviseStartRequest) error {
		gotSupervised = req
		return nil
	}
	startMountBackground = func(req mountBackgroundRequest) error {
		gotLegacy = req
		return nil
	}
	mountFuse = func(*mountFuseOptions) error {
		t.Fatal("mountFuse should not run in-process for default background mount")
		return nil
	}

	mountPoint := t.TempDir()
	err := MountCmd([]string{
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--profile", "interactive",
		mountPoint,
	})
	if err != nil {
		t.Fatalf("MountCmd: %v", err)
	}
	// Default FUSE background path is supervised.
	if runtime.GOOS != "windows" {
		if gotSupervised.MountPoint != mountPoint {
			t.Fatalf("MountPoint = %q, want %q", gotSupervised.MountPoint, mountPoint)
		}
		if gotSupervised.Server != "https://drive9.example" || gotSupervised.APIKey != "sk-test" || gotSupervised.Token != "" {
			t.Fatalf("supervised credentials = server %q api %q token %q", gotSupervised.Server, gotSupervised.APIKey, gotSupervised.Token)
		}
		if containsString(gotSupervised.OriginalArgs, "--foreground") {
			t.Fatalf("supervised request args = %v, should preserve original user args", gotSupervised.OriginalArgs)
		}
		if gotLegacy.MountPoint != "" {
			t.Fatal("legacy startMountBackground should not run for default supervised path")
		}
	} else if gotLegacy.MountPoint != mountPoint {
		t.Fatalf("legacy MountPoint = %q, want %q", gotLegacy.MountPoint, mountPoint)
	}
}

func TestMountCmdNoSuperviseUsesLegacyBackground(t *testing.T) {
	oldStartMountBackground := startMountBackground
	oldStartSupervised := startMountSupervisedBackground
	oldMountFuse := mountFuse
	t.Cleanup(func() {
		startMountBackground = oldStartMountBackground
		startMountSupervisedBackground = oldStartSupervised
		mountFuse = oldMountFuse
	})

	t.Setenv(EnvMountLocalOnlyPatterns, "--api-key")
	t.Setenv(EnvMountRemoteOnlyPatterns, "**/tmp/**")
	var got mountBackgroundRequest
	startMountBackground = func(req mountBackgroundRequest) error {
		got = req
		return nil
	}
	startMountSupervisedBackground = func(req mountSuperviseStartRequest) error {
		t.Fatal("supervised path should not run with --no-supervise")
		return nil
	}
	mountFuse = func(*mountFuseOptions) error {
		t.Fatal("mountFuse should not run in-process")
		return nil
	}

	mountPoint := t.TempDir()
	err := MountCmd([]string{
		"--mode", "fuse",
		"--no-supervise",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--profile", "coding-agent",
		"--local-root", t.TempDir(),
		mountPoint,
	})
	if err != nil {
		t.Fatalf("MountCmd: %v", err)
	}
	if got.MountPoint != mountPoint {
		t.Fatalf("MountPoint = %q, want %q", got.MountPoint, mountPoint)
	}
	wantPrefix := []string{"--local-only=--api-key", "--remote-only=**/tmp/**"}
	if len(got.Args) < len(wantPrefix) || !reflect.DeepEqual(got.Args[:len(wantPrefix)], wantPrefix) {
		t.Fatalf("Args = %v, want policy prefix %v", got.Args, wantPrefix)
	}
	if childArgs := foregroundMountCommandArgs(got.Args); !containsString(childArgs, "--local-only=--api-key") {
		t.Fatalf("foreground args = %v, want flag-like policy pattern preserved", childArgs)
	}
}

func TestMountCmdVaultStartsBackgroundByDefault(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("vault FUSE mounts are unsupported on Windows")
	}
	oldStartMountBackground := startMountBackground
	oldMountVault := mountVault
	t.Cleanup(func() {
		startMountBackground = oldStartMountBackground
		mountVault = oldMountVault
	})

	var got mountBackgroundRequest
	startMountBackground = func(req mountBackgroundRequest) error {
		got = req
		return nil
	}
	mountVault = func(*vaultMountOptions) error {
		t.Fatal("mountVault should not run in-process for default background vault mount")
		return nil
	}

	mountPoint := t.TempDir()
	err := MountCmd([]string{
		"vault",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		mountPoint,
	})
	if err != nil {
		t.Fatalf("MountCmd vault: %v", err)
	}
	if got.MountPoint != mountPoint {
		t.Fatalf("MountPoint = %q, want %q", got.MountPoint, mountPoint)
	}
	wantArgs := []string{"vault", "--server", "https://drive9.example", "--api-key", "sk-test", mountPoint}
	if !reflect.DeepEqual(got.Args, wantArgs) {
		t.Fatalf("Args = %v, want %v", got.Args, wantArgs)
	}
}

func TestForegroundMountCommandArgs(t *testing.T) {
	tests := []struct {
		name string
		in   []string
		want []string
	}{
		{
			name: "fs",
			in:   []string{"--mode", "fuse", "/mnt/drive9"},
			want: []string{"mount", "--foreground", "--mode", "fuse", "/mnt/drive9"},
		},
		{
			name: "fs preserve direct mount strict",
			in:   []string{"--direct-mount-strict", "/mnt/drive9"},
			want: []string{"mount", "--foreground", "--direct-mount-strict", "/mnt/drive9"},
		},
		{
			name: "fs preserve gvisor compatibility",
			in:   []string{"--gvisor-compat=false", "/mnt/drive9"},
			want: []string{"mount", "--foreground", "--gvisor-compat=false", "/mnt/drive9"},
		},
		{
			name: "vault",
			in:   []string{"vault", "--dir-ttl", "1s", "/mnt/vault"},
			want: []string{"mount", "vault", "--foreground", "--dir-ttl", "1s", "/mnt/vault"},
		},
		{
			name: "fs strip split api key",
			in:   []string{"--mode", "fuse", "--api-key", "sk-secret", "--server", "https://drive9.example", "/mnt/drive9"},
			want: []string{"mount", "--foreground", "--mode", "fuse", "--server", "https://drive9.example", "/mnt/drive9"},
		},
		{
			name: "fs strip equals api key",
			in:   []string{"--api-key=sk-secret", "--debug", "/mnt/drive9"},
			want: []string{"mount", "--foreground", "--debug", "/mnt/drive9"},
		},
		{
			name: "vault strip api key",
			in:   []string{"vault", "--api-key", "sk-secret", "--dir-ttl", "1s", "/mnt/vault"},
			want: []string{"mount", "vault", "--foreground", "--dir-ttl", "1s", "/mnt/vault"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := foregroundMountCommandArgs(tt.in); !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("foregroundMountCommandArgs(%v) = %v, want %v", tt.in, got, tt.want)
			}
		})
	}
}

func TestWaitForBackgroundMountReadyStopsChildOnStateReadError(t *testing.T) {
	readErr := errors.New("invalid mount state")
	mountPoint := t.TempDir()
	stateMountPoint := backgroundMountStatePoint(mountPoint)
	waitCh := make(chan error, 1)
	now := time.Unix(100, 0)
	terminateCalls := 0
	deps := backgroundMountReadyDeps{
		readProcessState: func(gotMountPoint string) (mountstate.ProcessState, string, error) {
			if gotMountPoint != stateMountPoint {
				t.Fatalf("mountPoint = %q, want %q", gotMountPoint, stateMountPoint)
			}
			return mountstate.ProcessState{}, "", readErr
		},
		terminate: func(pid int, waitTimeout time.Duration) error {
			terminateCalls++
			if pid != 1234 {
				t.Fatalf("pid = %d, want 1234", pid)
			}
			if waitTimeout != 5*time.Second {
				t.Fatalf("waitTimeout = %s, want 5s", waitTimeout)
			}
			waitCh <- errors.New("signal: terminated")
			return nil
		},
		now:   func() time.Time { return now },
		sleep: func(d time.Duration) { now = now.Add(d) },
	}

	err := waitForBackgroundMountReadyWithDeps(mountPoint, 1234, waitCh, "/tmp/drive9.log", time.Second, deps)
	if !errors.Is(err, readErr) {
		t.Fatalf("err = %v, want %v", err, readErr)
	}
	if terminateCalls != 1 {
		t.Fatalf("terminateCalls = %d, want 1", terminateCalls)
	}
	select {
	case leftover := <-waitCh:
		t.Fatalf("waitCh was not drained after termination: %v", leftover)
	default:
	}
}

func TestMountBackgroundEnvSnapshotsCredentials(t *testing.T) {
	got := mountBackgroundEnv([]string{
		"PATH=/bin",
		envMountGVisorCompat + "=true",
		EnvServer + "=https://old.example",
		EnvAPIKey + "=old-key",
		EnvVaultToken + "=old-token",
		EnvTiDBCloudPublicKey + "=tidb-public",
		EnvTiDBCloudPrivateKey + "=tidb-private",
		EnvMountLocalOnlyPatterns + "=**/.cache/**",
		EnvMountRemoteOnlyPatterns + "=**/tmp/**",
	}, mountBackgroundRequest{
		Server: "https://drive9.example",
		Token:  "jwt-token",
	})
	want := []string{
		"PATH=/bin",
		envMountGVisorCompat + "=true",
		EnvServer + "=https://drive9.example",
		EnvVaultToken + "=jwt-token",
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("env = %v, want %v", got, want)
	}
}

func TestWorkerArgsForSupervisePreservesGVisorCompat(t *testing.T) {
	got := workerArgsForSupervise([]string{"--gvisor-compat=false", "/mnt/drive9"})
	if !containsString(got, "--gvisor-compat=false") {
		t.Fatalf("worker args = %v, want explicit gVisor compatibility flag", got)
	}
}

func TestConsumeMountPolicyPatternsEnv(t *testing.T) {
	t.Setenv(EnvMountRemoteOnlyPatterns, " **/tmp/** \r\n\n**/.tmp/**\n**/tmp/**\n**/with space/** ")

	got, err := consumeMountPolicyPatternsEnv(EnvMountRemoteOnlyPatterns)
	if err != nil {
		t.Fatalf("consumeMountPolicyPatternsEnv: %v", err)
	}
	want := []string{"**/tmp/**", "**/.tmp/**", "**/with space/**"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("patterns = %v, want %v", got, want)
	}
	if _, ok := os.LookupEnv(EnvMountRemoteOnlyPatterns); ok {
		t.Fatalf("%s should be consumed", EnvMountRemoteOnlyPatterns)
	}
}

func TestConsumeMountPolicyPatternsEnvReportsVariableAndLine(t *testing.T) {
	t.Setenv(EnvMountRemoteOnlyPatterns, "**/tmp/**\n**/../bad/**")

	_, err := consumeMountPolicyPatternsEnv(EnvMountRemoteOnlyPatterns)
	if err == nil || !strings.Contains(err.Error(), EnvMountRemoteOnlyPatterns+" line 2") || !strings.Contains(err.Error(), `".." segment`) {
		t.Fatalf("error = %v, want variable, line, and invalid segment", err)
	}
}

func TestMountCmdPassesLegacyDirStatFallbackOption(t *testing.T) {
	oldMountFuse := mountFuse
	t.Cleanup(func() { mountFuse = oldMountFuse })

	var got *mountFuseOptions
	mountFuse = func(opts *mountFuseOptions) error {
		copied := *opts
		got = &copied
		return nil
	}

	err := MountCmd([]string{
		"--foreground",
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--legacy-dir-stat-fallback",
		":/repo",
		t.TempDir(),
	})
	if err != nil {
		t.Fatalf("MountCmd: %v", err)
	}
	if got == nil {
		t.Fatal("mountFuse was not called")
	}
	if !got.LegacyDirStatFallback {
		t.Fatal("LegacyDirStatFallback = false, want true")
	}
	if got.RemoteRoot != "/repo" {
		t.Fatalf("RemoteRoot = %q, want /repo", got.RemoteRoot)
	}
}

func TestMountCmdLeavesLegacyDirStatFallbackDisabledByDefault(t *testing.T) {
	oldMountFuse := mountFuse
	t.Cleanup(func() { mountFuse = oldMountFuse })

	var got *mountFuseOptions
	mountFuse = func(opts *mountFuseOptions) error {
		copied := *opts
		got = &copied
		return nil
	}

	err := MountCmd([]string{
		"--foreground",
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		t.TempDir(),
	})
	if err != nil {
		t.Fatalf("MountCmd: %v", err)
	}
	if got == nil {
		t.Fatal("mountFuse was not called")
	}
	if got.LegacyDirStatFallback {
		t.Fatal("LegacyDirStatFallback = true, want false")
	}
}

func TestMountCmdResolvesGVisorCompat(t *testing.T) {
	tests := []struct {
		name     string
		env      string
		unsetEnv bool
		args     []string
		want     bool
	}{
		{name: "disabled by default", unsetEnv: true, want: false},
		{name: "enabled by environment", env: "true", want: true},
		{name: "flag enables over environment", env: "false", args: []string{"--gvisor-compat"}, want: true},
		{name: "explicit flag disables over environment", env: "true", args: []string{"--gvisor-compat=false"}, want: false},
		{name: "explicit flag overrides invalid environment", env: "invalid", args: []string{"--gvisor-compat=false"}, want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.unsetEnv {
				t.Setenv(envMountGVisorCompat, "temporary")
				if err := os.Unsetenv(envMountGVisorCompat); err != nil {
					t.Fatalf("unset %s: %v", envMountGVisorCompat, err)
				}
			} else {
				t.Setenv(envMountGVisorCompat, tt.env)
			}
			oldMountFuse := mountFuse
			t.Cleanup(func() { mountFuse = oldMountFuse })

			var got *mountFuseOptions
			mountFuse = func(opts *mountFuseOptions) error {
				copied := *opts
				got = &copied
				return nil
			}

			args := []string{
				"--foreground",
				"--mode", "fuse",
				"--server", "https://drive9.example",
				"--api-key", "sk-test",
			}
			args = append(args, tt.args...)
			args = append(args, t.TempDir())
			if err := MountCmd(args); err != nil {
				t.Fatalf("MountCmd: %v", err)
			}
			if got == nil {
				t.Fatal("mountFuse was not called")
			}
			if got.GVisorCompat != tt.want {
				t.Fatalf("GVisorCompat = %t, want %t", got.GVisorCompat, tt.want)
			}
		})
	}
}

func TestMountCmdResolvesLegacyInterruptibleMutations(t *testing.T) {
	tests := []struct {
		name     string
		env      string
		unsetEnv bool
		args     []string
		want     bool
	}{
		{name: "disabled by default", unsetEnv: true, want: false},
		{name: "enabled by environment", env: "true", want: true},
		{name: "flag enables over environment", env: "false", args: []string{"--legacy-interruptible-mutations"}, want: true},
		{name: "explicit flag disables over environment", env: "true", args: []string{"--legacy-interruptible-mutations=false"}, want: false},
		{name: "explicit flag overrides invalid environment", env: "invalid", args: []string{"--legacy-interruptible-mutations=false"}, want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.unsetEnv {
				t.Setenv(envMountLegacyInterruptibleMutations, "temporary")
				if err := os.Unsetenv(envMountLegacyInterruptibleMutations); err != nil {
					t.Fatalf("unset %s: %v", envMountLegacyInterruptibleMutations, err)
				}
			} else {
				t.Setenv(envMountLegacyInterruptibleMutations, tt.env)
			}
			oldMountFuse := mountFuse
			t.Cleanup(func() { mountFuse = oldMountFuse })

			var got *mountFuseOptions
			mountFuse = func(opts *mountFuseOptions) error {
				copied := *opts
				got = &copied
				return nil
			}

			args := []string{
				"--foreground",
				"--mode", "fuse",
				"--server", "https://drive9.example",
				"--api-key", "sk-test",
			}
			args = append(args, tt.args...)
			args = append(args, t.TempDir())
			if err := MountCmd(args); err != nil {
				t.Fatalf("MountCmd: %v", err)
			}
			if got == nil {
				t.Fatal("mountFuse was not called")
			}
			if got.LegacyInterruptibleMutations != tt.want {
				t.Fatalf("LegacyInterruptibleMutations = %t, want %t", got.LegacyInterruptibleMutations, tt.want)
			}
		})
	}
}

func TestMountCmdRejectsGVisorCompatForNonFUSEMounts(t *testing.T) {
	tests := []struct {
		name string
		args []string
	}{
		{name: "WebDAV", args: []string{"--foreground", "--mode", "webdav", "--gvisor-compat"}},
		{name: "object", args: []string{"--foreground", "--gvisor-compat", "s3://bucket/prefix/"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			args := append(append([]string(nil), tt.args...), t.TempDir())
			err := MountCmd(args)
			if err == nil {
				t.Fatal("MountCmd error = nil, want unsupported compatibility-mode error")
			}
			if !strings.Contains(err.Error(), "--gvisor-compat") || !strings.Contains(err.Error(), "only supported") {
				t.Fatalf("MountCmd error = %q, want gVisor compatibility scope error", err)
			}
		})
	}
}

func TestMountCmdRejectsLegacyInterruptibleMutationsForNonFUSEMounts(t *testing.T) {
	tests := []struct {
		name string
		args []string
	}{
		{name: "WebDAV", args: []string{"--foreground", "--mode", "webdav", "--legacy-interruptible-mutations"}},
		{name: "object", args: []string{"--foreground", "--legacy-interruptible-mutations", "s3://bucket/prefix/"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			args := append(append([]string(nil), tt.args...), t.TempDir())
			err := MountCmd(args)
			if err == nil {
				t.Fatal("MountCmd error = nil, want unsupported legacy-mutations error")
			}
			if !strings.Contains(err.Error(), "--legacy-interruptible-mutations") || !strings.Contains(err.Error(), "only supported") {
				t.Fatalf("MountCmd error = %q, want legacy-interruptible-mutations scope error", err)
			}
		})
	}
}

func TestMountCmdIgnoresGVisorCompatEnvironmentForNonFUSEMounts(t *testing.T) {
	t.Setenv(envMountGVisorCompat, "true")

	t.Run("WebDAV", func(t *testing.T) {
		err := MountCmd([]string{
			"--foreground",
			"--mode", "webdav",
			"--trust-process-local-events",
			t.TempDir(),
		})
		if err == nil {
			t.Fatal("MountCmd error = nil, want WebDAV option error")
		}
		if strings.Contains(err.Error(), "--gvisor-compat") {
			t.Fatalf("MountCmd error = %q, ambient gVisor compatibility must be ignored", err)
		}
		if !strings.Contains(err.Error(), "--trust-process-local-events") {
			t.Fatalf("MountCmd error = %q, want WebDAV option error", err)
		}
	})

	t.Run("object", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("object mounts are unsupported on Windows")
		}
		oldMountObjectStore := mountObjectStore
		t.Cleanup(func() { mountObjectStore = oldMountObjectStore })
		called := false
		mountObjectStore = func(*Location, string, string, bool, bool, bool, bool) error {
			called = true
			return nil
		}
		t.Setenv("HOME", t.TempDir())
		setResolverEnv(t, map[string]string{
			EnvServer: "https://drive9.example",
			EnvAPIKey: "sk-test",
		})

		if err := MountCmd([]string{
			"--foreground",
			"--mode", "fuse",
			"s3://bucket/prefix/",
			t.TempDir(),
		}); err != nil {
			t.Fatalf("MountCmd: %v", err)
		}
		if !called {
			t.Fatal("mountObjectStore was not called")
		}
	})
}

func TestMountCmdRejectsInvalidGVisorCompatEnvironment(t *testing.T) {
	t.Setenv(envMountGVisorCompat, "enabled")
	err := MountCmd([]string{"--foreground", "--mode", "fuse", t.TempDir()})
	if err == nil {
		t.Fatal("MountCmd error = nil, want invalid environment error")
	}
	if !strings.Contains(err.Error(), envMountGVisorCompat) {
		t.Fatalf("MountCmd error = %q, want %s", err, envMountGVisorCompat)
	}
}

func mountLayerRefFixture(t *testing.T) (string, string) {
	t.Helper()
	const id = "layer_01j8z6kh2m9q7w3r5t6y8v0p1a"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/v1/layers/task=auth" {
			http.NotFound(w, r)
			return
		}
		_, _ = fmt.Fprintf(w, `{"layer_id":%q,"base_root_path":"/repo"}`, id)
	}))
	t.Cleanup(srv.Close)
	t.Setenv("XDG_CACHE_HOME", t.TempDir())
	return srv.URL, id
}

func TestMountCmdPassesLayerRefOption(t *testing.T) {
	server, layerID := mountLayerRefFixture(t)
	oldMountFuse := mountFuse
	t.Cleanup(func() { mountFuse = oldMountFuse })

	var got *mountFuseOptions
	mountFuse = func(opts *mountFuseOptions) error {
		copied := *opts
		got = &copied
		return nil
	}

	err := MountCmd([]string{
		"--foreground",
		"--mode", "fuse",
		"--server", server, "--profile=coding-agent", "--no-auto-unpack",
		"--api-key", "sk-test",
		"--layer", "task=auth",
		":/repo",
		t.TempDir(),
	})
	if err != nil {
		t.Fatalf("MountCmd: %v", err)
	}
	if got == nil {
		t.Fatal("mountFuse was not called")
	}
	if got.LayerRef != layerID {
		t.Errorf("LayerRef = %q, want %q", got.LayerRef, layerID)
	}
	if got.RemoteRoot != "/repo" || got.RemoteRootDefaulted {
		t.Errorf("RemoteRoot = %q (defaulted=%v), want /repo (defaulted=false)", got.RemoteRoot, got.RemoteRootDefaulted)
	}
}

func TestMountCmdLayerDefaultsRemoteRootWhenOmitted(t *testing.T) {
	server, layerID := mountLayerRefFixture(t)
	oldMountFuse := mountFuse
	t.Cleanup(func() { mountFuse = oldMountFuse })

	var got *mountFuseOptions
	mountFuse = func(opts *mountFuseOptions) error {
		copied := *opts
		got = &copied
		return nil
	}

	err := MountCmd([]string{
		"--foreground",
		"--mode", "fuse",
		"--server", server, "--profile=coding-agent", "--no-auto-unpack",
		"--api-key", "sk-test",
		"--layer", "task=auth",
		t.TempDir(),
	})
	if err != nil {
		t.Fatalf("MountCmd: %v", err)
	}
	if got == nil || got.LayerRef != layerID || got.RemoteRoot != "/repo" || got.RemoteRootDefaulted {
		t.Fatal("worker must receive the canonical layer ID and resolved /repo root")
	}
}

func TestMountCmdPassesTrustLocalEventsOption(t *testing.T) {
	oldMountFuse := mountFuse
	t.Cleanup(func() { mountFuse = oldMountFuse })

	var got *mountFuseOptions
	mountFuse = func(opts *mountFuseOptions) error {
		copied := *opts
		got = &copied
		return nil
	}

	err := MountCmd([]string{
		"--foreground",
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--trust-process-local-events",
		t.TempDir(),
	})
	if err != nil {
		t.Fatalf("MountCmd: %v", err)
	}
	if got == nil {
		t.Fatal("mountFuse was not called")
	}
	if !got.TrustLocalEvents {
		t.Fatal("TrustLocalEvents = false, want true")
	}
}

func TestMountCmdLeavesTrustLocalEventsDisabledByDefault(t *testing.T) {
	oldMountFuse := mountFuse
	t.Cleanup(func() { mountFuse = oldMountFuse })

	var got *mountFuseOptions
	mountFuse = func(opts *mountFuseOptions) error {
		copied := *opts
		got = &copied
		return nil
	}

	err := MountCmd([]string{
		"--foreground",
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		t.TempDir(),
	})
	if err != nil {
		t.Fatalf("MountCmd: %v", err)
	}
	if got == nil {
		t.Fatal("mountFuse was not called")
	}
	if got.TrustLocalEvents {
		t.Fatal("TrustLocalEvents = true, want false")
	}
}

func TestMountCmdRejectsTrustLocalEventsWithWebDAV(t *testing.T) {
	err := MountCmd([]string{
		"--mode", "webdav",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--trust-process-local-events",
		t.TempDir(),
	})
	if err == nil || !strings.Contains(err.Error(), "--trust-process-local-events") {
		t.Fatalf("MountCmd error = %v, want trust-process-local-events validation error", err)
	}
}

func TestMountCmdPassesReadCacheMaxFileOption(t *testing.T) {
	oldMountFuse := mountFuse
	t.Cleanup(func() { mountFuse = oldMountFuse })

	var got *mountFuseOptions
	mountFuse = func(opts *mountFuseOptions) error {
		copied := *opts
		got = &copied
		return nil
	}

	err := MountCmd([]string{
		"--foreground",
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--read-cache-max-file-mb", "4",
		t.TempDir(),
	})
	if err != nil {
		t.Fatalf("MountCmd: %v", err)
	}
	if got == nil {
		t.Fatal("mountFuse was not called")
	}
	if got.ReadCacheMaxFileBytes != 4<<20 {
		t.Fatalf("ReadCacheMaxFileBytes = %d, want %d", got.ReadCacheMaxFileBytes, int64(4<<20))
	}
}

func TestMountCmdLeavesReadCacheTTLUnsetByDefault(t *testing.T) {
	oldMountFuse := mountFuse
	t.Cleanup(func() { mountFuse = oldMountFuse })

	var got *mountFuseOptions
	mountFuse = func(opts *mountFuseOptions) error {
		copied := *opts
		got = &copied
		return nil
	}

	err := MountCmd([]string{
		"--foreground",
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		t.TempDir(),
	})
	if err != nil {
		t.Fatalf("MountCmd: %v", err)
	}
	if got == nil {
		t.Fatal("mountFuse was not called")
	}
	if got.ReadCacheTTL != 0 {
		t.Fatalf("ReadCacheTTL = %v, want unset zero value", got.ReadCacheTTL)
	}
}

func TestMountCmdPassesReadCacheTTLOption(t *testing.T) {
	oldMountFuse := mountFuse
	t.Cleanup(func() { mountFuse = oldMountFuse })

	var got *mountFuseOptions
	mountFuse = func(opts *mountFuseOptions) error {
		copied := *opts
		got = &copied
		return nil
	}

	err := MountCmd([]string{
		"--foreground",
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--read-cache-ttl", "5m",
		t.TempDir(),
	})
	if err != nil {
		t.Fatalf("MountCmd: %v", err)
	}
	if got == nil {
		t.Fatal("mountFuse was not called")
	}
	if got.ReadCacheTTL != 5*time.Minute {
		t.Fatalf("ReadCacheTTL = %v, want 5m", got.ReadCacheTTL)
	}
}

func TestMountCmdReadCacheTTLZeroDisablesTimeExpiry(t *testing.T) {
	oldMountFuse := mountFuse
	t.Cleanup(func() { mountFuse = oldMountFuse })

	var got *mountFuseOptions
	mountFuse = func(opts *mountFuseOptions) error {
		copied := *opts
		got = &copied
		return nil
	}

	err := MountCmd([]string{
		"--foreground",
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--read-cache-ttl", "0",
		t.TempDir(),
	})
	if err != nil {
		t.Fatalf("MountCmd: %v", err)
	}
	if got == nil {
		t.Fatal("mountFuse was not called")
	}
	if got.ReadCacheTTL >= 0 {
		t.Fatalf("ReadCacheTTL = %v, want negative no-expiry sentinel", got.ReadCacheTTL)
	}
}

func TestMountCmdRejectsNegativeReadCacheTTL(t *testing.T) {
	err := MountCmd([]string{
		"--foreground",
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--read-cache-ttl", "-1s",
		t.TempDir(),
	})
	if err == nil || !strings.Contains(err.Error(), "--read-cache-ttl") {
		t.Fatalf("MountCmd error = %v, want read-cache-ttl validation error", err)
	}
}

func TestMountCmdRejectsReadCacheTTLWithWebDAV(t *testing.T) {
	err := MountCmd([]string{
		"--mode", "webdav",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--read-cache-ttl", "5m",
		t.TempDir(),
	})
	if err == nil || !strings.Contains(err.Error(), "--read-cache-ttl") {
		t.Fatalf("MountCmd error = %v, want read-cache-ttl validation error", err)
	}
}

func TestMountCmdRejectsZeroDiskReadCacheFreeRatio(t *testing.T) {
	err := MountCmd([]string{
		"--foreground",
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--disk-read-cache-free-ratio", "0",
		t.TempDir(),
	})
	if err == nil || !strings.Contains(err.Error(), "--disk-read-cache-free-ratio") {
		t.Fatalf("MountCmd error = %v, want disk-read-cache-free-ratio validation error", err)
	}
}

func TestMountCmdPassesReadConcurrencyOption(t *testing.T) {
	oldMountFuse := mountFuse
	t.Cleanup(func() { mountFuse = oldMountFuse })

	var got *mountFuseOptions
	mountFuse = func(opts *mountFuseOptions) error {
		copied := *opts
		got = &copied
		return nil
	}

	err := MountCmd([]string{
		"--foreground",
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--read-concurrency", "12",
		t.TempDir(),
	})
	if err != nil {
		t.Fatalf("MountCmd: %v", err)
	}
	if got == nil {
		t.Fatal("mountFuse was not called")
	}
	if got.ReadConcurrency != 12 {
		t.Fatalf("ReadConcurrency = %d, want 12", got.ReadConcurrency)
	}
}

func TestMountCmdPassesParallelReadOptions(t *testing.T) {
	oldMountFuse := mountFuse
	t.Cleanup(func() { mountFuse = oldMountFuse })

	var got *mountFuseOptions
	mountFuse = func(opts *mountFuseOptions) error {
		copied := *opts
		got = &copied
		return nil
	}

	err := MountCmd([]string{
		"--foreground",
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--parallel-read-concurrency", "3",
		"--parallel-read-block-size-mb", "2",
		t.TempDir(),
	})
	if err != nil {
		t.Fatalf("MountCmd: %v", err)
	}
	if got == nil {
		t.Fatal("mountFuse was not called")
	}
	if got.ParallelReadConcurrency != 3 {
		t.Fatalf("ParallelReadConcurrency = %d, want 3", got.ParallelReadConcurrency)
	}
	if got.ParallelReadBlockSize != 2<<20 {
		t.Fatalf("ParallelReadBlockSize = %d, want %d", got.ParallelReadBlockSize, int64(2<<20))
	}
}

func TestMountCmdPassesUploadConcurrencyOption(t *testing.T) {
	oldMountFuse := mountFuse
	t.Cleanup(func() { mountFuse = oldMountFuse })

	var got *mountFuseOptions
	mountFuse = func(opts *mountFuseOptions) error {
		copied := *opts
		got = &copied
		return nil
	}

	err := MountCmd([]string{
		"--foreground",
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--upload-concurrency", "16",
		t.TempDir(),
	})
	if err != nil {
		t.Fatalf("MountCmd: %v", err)
	}
	if got == nil {
		t.Fatal("mountFuse was not called")
	}
	if got.UploadConcurrency != 16 {
		t.Fatalf("UploadConcurrency = %d, want 16", got.UploadConcurrency)
	}
}

func TestMountCmdRejectsInvalidReadConcurrency(t *testing.T) {
	err := MountCmd([]string{
		"--foreground",
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--read-concurrency", "0",
		t.TempDir(),
	})
	if err == nil || !strings.Contains(err.Error(), "--read-concurrency") {
		t.Fatalf("MountCmd error = %v, want read-concurrency validation error", err)
	}
}

func TestMountCmdRejectsInvalidParallelReadConcurrency(t *testing.T) {
	err := MountCmd([]string{
		"--foreground",
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--parallel-read-concurrency", "0",
		t.TempDir(),
	})
	if err == nil || !strings.Contains(err.Error(), "--parallel-read-concurrency") {
		t.Fatalf("MountCmd error = %v, want parallel-read-concurrency validation error", err)
	}
}

func TestMountCmdRejectsInvalidParallelReadBlockSize(t *testing.T) {
	err := MountCmd([]string{
		"--foreground",
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--parallel-read-block-size-mb", "0",
		t.TempDir(),
	})
	if err == nil || !strings.Contains(err.Error(), "--parallel-read-block-size-mb") {
		t.Fatalf("MountCmd error = %v, want parallel-read-block-size validation error", err)
	}
}

func TestMountCmdRejectsInvalidUploadConcurrency(t *testing.T) {
	err := MountCmd([]string{
		"--foreground",
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--upload-concurrency", "0",
		t.TempDir(),
	})
	if err == nil || !strings.Contains(err.Error(), "--upload-concurrency") {
		t.Fatalf("MountCmd error = %v, want upload-concurrency validation error", err)
	}
}

func TestMountCmdPassesDirCacheMaxEntriesOption(t *testing.T) {
	oldMountFuse := mountFuse
	t.Cleanup(func() { mountFuse = oldMountFuse })

	var got *mountFuseOptions
	mountFuse = func(opts *mountFuseOptions) error {
		got = opts
		return nil
	}

	err := MountCmd([]string{
		"--foreground",
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--dir-cache-max-entries", "200000",
		t.TempDir(),
	})
	if err != nil {
		t.Fatalf("MountCmd: %v", err)
	}
	if got == nil {
		t.Fatal("mountFuse was not called")
	}
	if got.DirCacheMaxEntries != 200000 {
		t.Fatalf("DirCacheMaxEntries = %d, want 200000", got.DirCacheMaxEntries)
	}
}

func TestMountCmdPassesCommitQueueMaxPendingOption(t *testing.T) {
	oldMountFuse := mountFuse
	t.Cleanup(func() { mountFuse = oldMountFuse })

	var got *mountFuseOptions
	mountFuse = func(opts *mountFuseOptions) error {
		got = opts
		return nil
	}

	err := MountCmd([]string{
		"--foreground",
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--commit-queue-max-pending", "500",
		t.TempDir(),
	})
	if err != nil {
		t.Fatalf("MountCmd: %v", err)
	}
	if got == nil {
		t.Fatal("mountFuse was not called")
	}
	if got.CommitQueueMaxPending != 500 {
		t.Fatalf("CommitQueueMaxPending = %d, want 500", got.CommitQueueMaxPending)
	}
}

func TestMountCmdRejectsInvalidDirCacheMaxEntries(t *testing.T) {
	for _, val := range []string{"0", "-1"} {
		err := MountCmd([]string{
			"--foreground",
			"--mode", "fuse",
			"--server", "https://drive9.example",
			"--api-key", "sk-test",
			"--dir-cache-max-entries", val,
			t.TempDir(),
		})
		if err == nil || !strings.Contains(err.Error(), "--dir-cache-max-entries") {
			t.Fatalf("MountCmd(%s) error = %v, want dir-cache-max-entries validation error", val, err)
		}
	}
}

func TestMountCmdRejectsInvalidCommitQueueMaxPending(t *testing.T) {
	for _, val := range []string{"0", "-1"} {
		err := MountCmd([]string{
			"--foreground",
			"--mode", "fuse",
			"--server", "https://drive9.example",
			"--api-key", "sk-test",
			"--commit-queue-max-pending", val,
			t.TempDir(),
		})
		if err == nil || !strings.Contains(err.Error(), "--commit-queue-max-pending") {
			t.Fatalf("MountCmd(%s) error = %v, want commit-queue-max-pending validation error", val, err)
		}
	}
}

func TestMountCmdPassesFuseSyncReadOption(t *testing.T) {
	oldMountFuse := mountFuse
	t.Cleanup(func() { mountFuse = oldMountFuse })

	var got *mountFuseOptions
	mountFuse = func(opts *mountFuseOptions) error {
		copied := *opts
		got = &copied
		return nil
	}

	err := MountCmd([]string{
		"--foreground",
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--fuse-sync-read",
		t.TempDir(),
	})
	if err != nil {
		t.Fatalf("MountCmd: %v", err)
	}
	if got == nil {
		t.Fatal("mountFuse was not called")
	}
	if !got.SyncRead {
		t.Fatal("SyncRead = false, want true")
	}
}

func TestMountCmdMapsDirectMountStrictOption(t *testing.T) {
	oldMountFuse := mountFuse
	t.Cleanup(func() { mountFuse = oldMountFuse })

	tests := []struct {
		name string
		args []string
		want bool
	}{
		{name: "default"},
		{name: "enabled", args: []string{"--direct-mount-strict"}, want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.want && runtime.GOOS != "linux" {
				t.Skip("direct mount is only supported on Linux")
			}

			var got *mountFuseOptions
			mountFuse = func(opts *mountFuseOptions) error {
				copied := *opts
				got = &copied
				return nil
			}

			args := []string{
				"--foreground",
				"--mode", "fuse",
				"--server", "https://drive9.example",
				"--api-key", "sk-test",
			}
			args = append(args, tt.args...)
			args = append(args, t.TempDir())

			if err := MountCmd(args); err != nil {
				t.Fatalf("MountCmd: %v", err)
			}
			if got == nil {
				t.Fatal("mountFuse was not called")
			}
			if got.DirectMountStrict != tt.want {
				t.Fatalf("DirectMountStrict = %t, want %t", got.DirectMountStrict, tt.want)
			}
		})
	}
}

func TestMountCmdRejectsDirectMountStrictWithWebDAV(t *testing.T) {
	err := MountCmd([]string{
		"--foreground",
		"--mode", "webdav",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--direct-mount-strict",
		t.TempDir(),
	})
	if err == nil || !strings.Contains(err.Error(), "--direct-mount-strict is not supported with WebDAV mode") {
		t.Fatalf("MountCmd error = %v, want direct-mount-strict WebDAV validation error", err)
	}
}

func TestMountCmdRejectsDirectMountStrictOutsideLinux(t *testing.T) {
	if runtime.GOOS == "linux" {
		t.Skip("non-Linux validation")
	}

	err := MountCmd([]string{
		"--foreground",
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--direct-mount-strict",
		t.TempDir(),
	})
	if err == nil || !strings.Contains(err.Error(), "--direct-mount-strict is only supported on Linux") {
		t.Fatalf("MountCmd error = %v, want direct-mount-strict platform validation error", err)
	}
}

func TestMountCmdMapsDurabilityOption(t *testing.T) {
	oldMountFuse := mountFuse
	t.Cleanup(func() { mountFuse = oldMountFuse })

	tests := []struct {
		name       string
		args       []string
		wantSync   fuseSyncMode
		wantPolicy fuseWritePolicy
	}{
		{
			name:       "default",
			wantSync:   fuseSyncModeAuto,
			wantPolicy: fuseWritePolicyWriteBack,
		},
		{
			name:       "interactive",
			args:       []string{"--durability", "interactive"},
			wantSync:   fuseSyncModeInteractive,
			wantPolicy: fuseWritePolicyWriteBack,
		},
		{
			name:       "fsync",
			args:       []string{"--durability", "fsync"},
			wantSync:   fuseSyncModeStrict,
			wantPolicy: fuseWritePolicyWriteBack,
		},
		{
			name:       "close-sync",
			args:       []string{"--durability", "close-sync"},
			wantSync:   fuseSyncModeStrict,
			wantPolicy: fuseWritePolicyCloseSync,
		},
		{
			name:       "write-sync",
			args:       []string{"--durability", "write-sync"},
			wantSync:   fuseSyncModeStrict,
			wantPolicy: fuseWritePolicyWriteSync,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got *mountFuseOptions
			mountFuse = func(opts *mountFuseOptions) error {
				copied := *opts
				got = &copied
				return nil
			}

			args := []string{
				"--foreground",
				"--mode", "fuse",
				"--server", "https://drive9.example",
				"--api-key", "sk-test",
			}
			args = append(args, tt.args...)
			args = append(args, t.TempDir())

			if err := MountCmd(args); err != nil {
				t.Fatalf("MountCmd: %v", err)
			}
			if got == nil {
				t.Fatal("mountFuse was not called")
			}
			if got.SyncMode != tt.wantSync || got.WritePolicy != tt.wantPolicy {
				t.Fatalf("durability mapped to sync=%q policy=%q, want sync=%q policy=%q", got.SyncMode, got.WritePolicy, tt.wantSync, tt.wantPolicy)
			}
		})
	}
}

func TestMountCmdPassesContinuousPerfOptions(t *testing.T) {
	oldMountFuse := mountFuse
	t.Cleanup(func() { mountFuse = oldMountFuse })

	var got *mountFuseOptions
	mountFuse = func(opts *mountFuseOptions) error {
		copied := *opts
		got = &copied
		return nil
	}

	err := MountCmd([]string{
		"--foreground",
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--perf-dir", "/tmp/drive9-perf",
		"--perf-interval", "2s",
		"--perf-max-samples", "42",
		"--perf-max-sample-files", "3",
		"--perf-max-profile-files", "5",
		t.TempDir(),
	})
	if err != nil {
		t.Fatalf("MountCmd: %v", err)
	}
	if got == nil {
		t.Fatal("mountFuse was not called")
	}
	if got.PerfSamplesPath != "/tmp/drive9-perf/perf.jsonl" {
		t.Fatalf("PerfSamplesPath = %q, want /tmp/drive9-perf/perf.jsonl", got.PerfSamplesPath)
	}
	if got.PerfSampleInterval != 2*time.Second {
		t.Fatalf("PerfSampleInterval = %v, want 2s", got.PerfSampleInterval)
	}
	if got.PerfMaxSamples != 42 {
		t.Fatalf("PerfMaxSamples = %d, want 42", got.PerfMaxSamples)
	}
	if got.PerfMaxSampleFiles != 3 {
		t.Fatalf("PerfMaxSampleFiles = %d, want 3", got.PerfMaxSampleFiles)
	}
	if got.PerfMaxProfileFiles != 5 {
		t.Fatalf("PerfMaxProfileFiles = %d, want 5", got.PerfMaxProfileFiles)
	}
}

func TestMountCmdPerfDirSetsDefaultProfilingOptions(t *testing.T) {
	oldMountFuse := mountFuse
	t.Cleanup(func() { mountFuse = oldMountFuse })

	var got *mountFuseOptions
	mountFuse = func(opts *mountFuseOptions) error {
		copied := *opts
		got = &copied
		return nil
	}

	perfDir := filepath.Join(t.TempDir(), "perf")
	err := MountCmd([]string{
		"--foreground",
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--perf-dir", perfDir,
		"--perf-interval", "2s",
		t.TempDir(),
	})
	if err != nil {
		t.Fatalf("MountCmd: %v", err)
	}
	if got == nil {
		t.Fatal("mountFuse was not called")
	}
	if got.ProfileHeap != filepath.Join(perfDir, "heap-final.pprof") {
		t.Fatalf("ProfileHeap = %q, want perf dir default", got.ProfileHeap)
	}
	if got.ProfileDir != perfDir {
		t.Fatalf("ProfileDir = %q, want %q", got.ProfileDir, perfDir)
	}
	if got.PerfSamplesPath != filepath.Join(perfDir, "perf.jsonl") {
		t.Fatalf("PerfSamplesPath = %q, want perf dir default", got.PerfSamplesPath)
	}
	if got.PerfSampleInterval != 2*time.Second {
		t.Fatalf("PerfSampleInterval = %v, want 2s", got.PerfSampleInterval)
	}
	if got.PprofAddr != defaultMountPerfPprofAddr {
		t.Fatalf("PprofAddr = %q, want %q", got.PprofAddr, defaultMountPerfPprofAddr)
	}
	if got.ProfileCPUDuration != defaultMountPerfCPUDuration {
		t.Fatalf("ProfileCPUDuration = %v, want %v", got.ProfileCPUDuration, defaultMountPerfCPUDuration)
	}
	if got.ProfileCPUInterval != defaultMountPerfCPUInterval {
		t.Fatalf("ProfileCPUInterval = %v, want %v", got.ProfileCPUInterval, defaultMountPerfCPUInterval)
	}
	if got.ProfileHeapInterval != defaultMountPerfHeapInterval {
		t.Fatalf("ProfileHeapInterval = %v, want %v", got.ProfileHeapInterval, defaultMountPerfHeapInterval)
	}
}

func TestMountCmdPerfDirKeepsAdvancedControls(t *testing.T) {
	oldMountFuse := mountFuse
	t.Cleanup(func() { mountFuse = oldMountFuse })

	var got *mountFuseOptions
	mountFuse = func(opts *mountFuseOptions) error {
		copied := *opts
		got = &copied
		return nil
	}

	base := t.TempDir()
	perfDir := filepath.Join(base, "perf")
	perfAddr := "127.0.0.1:7070"
	err := MountCmd([]string{
		"--foreground",
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--perf-dir", perfDir,
		"--perf-addr", perfAddr,
		"--perf-cpu-duration", "10s",
		"--perf-cpu-interval", "1m",
		"--perf-heap-interval", "2m",
		t.TempDir(),
	})
	if err != nil {
		t.Fatalf("MountCmd: %v", err)
	}
	if got == nil {
		t.Fatal("mountFuse was not called")
	}
	if got.ProfileHeap != filepath.Join(perfDir, "heap-final.pprof") {
		t.Fatalf("ProfileHeap = %q, want perf dir default", got.ProfileHeap)
	}
	if got.ProfileDir != perfDir {
		t.Fatalf("ProfileDir = %q, want %q", got.ProfileDir, perfDir)
	}
	if got.PerfSamplesPath != filepath.Join(perfDir, "perf.jsonl") {
		t.Fatalf("PerfSamplesPath = %q, want perf dir default", got.PerfSamplesPath)
	}
	if got.PprofAddr != perfAddr {
		t.Fatalf("PprofAddr = %q, want %q", got.PprofAddr, perfAddr)
	}
	if got.ProfileCPUDuration != 10*time.Second {
		t.Fatalf("ProfileCPUDuration = %v, want 10s", got.ProfileCPUDuration)
	}
	if got.ProfileCPUInterval != time.Minute {
		t.Fatalf("ProfileCPUInterval = %v, want 1m", got.ProfileCPUInterval)
	}
	if got.ProfileHeapInterval != 2*time.Minute {
		t.Fatalf("ProfileHeapInterval = %v, want 2m", got.ProfileHeapInterval)
	}
}

func TestMountCmdRejectsEmptyPerfDir(t *testing.T) {
	err := MountCmd([]string{
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--perf-dir", "",
		t.TempDir(),
	})
	if err == nil || !strings.Contains(err.Error(), "--perf-dir must not be empty") {
		t.Fatalf("MountCmd error = %v, want perf dir validation error", err)
	}
}

func TestMountCmdRejectsPerfHeapIntervalWithoutPerfDir(t *testing.T) {
	err := MountCmd([]string{
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--perf-heap-interval", "30s",
		t.TempDir(),
	})
	if err == nil || !strings.Contains(err.Error(), "--perf-heap-interval requires --perf-dir") {
		t.Fatalf("MountCmd error = %v, want perf heap interval validation error", err)
	}
}

func TestMountCmdRejectsPerfIntervalWithoutPerfDir(t *testing.T) {
	err := MountCmd([]string{
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--perf-interval", "2s",
		t.TempDir(),
	})
	if err == nil || !strings.Contains(err.Error(), "--perf-interval requires --perf-dir") {
		t.Fatalf("MountCmd error = %v, want perf interval validation error", err)
	}
}

func TestMountCmdRejectsPerfMaxSamplesWithoutPerfDir(t *testing.T) {
	err := MountCmd([]string{
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--perf-max-samples", "42",
		t.TempDir(),
	})
	if err == nil || !strings.Contains(err.Error(), "--perf-max-samples requires --perf-dir") {
		t.Fatalf("MountCmd error = %v, want perf max samples validation error", err)
	}
}

func TestMountCmdRejectsPerfMaxSampleFilesWithoutPerfDir(t *testing.T) {
	err := MountCmd([]string{
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--perf-max-sample-files", "3",
		t.TempDir(),
	})
	if err == nil || !strings.Contains(err.Error(), "--perf-max-sample-files requires --perf-dir") {
		t.Fatalf("MountCmd error = %v, want perf max sample files validation error", err)
	}
}

func TestMountCmdRejectsPerfMaxProfileFilesWithoutPerfDir(t *testing.T) {
	err := MountCmd([]string{
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--perf-max-profile-files", "5",
		t.TempDir(),
	})
	if err == nil || !strings.Contains(err.Error(), "--perf-max-profile-files requires --perf-dir") {
		t.Fatalf("MountCmd error = %v, want perf max profile files validation error", err)
	}
}

func TestMountCmdRejectsInvalidPerfRetentionFileCounts(t *testing.T) {
	for _, tt := range []struct {
		name    string
		flag    string
		message string
	}{
		{name: "sample files", flag: "--perf-max-sample-files", message: "--perf-max-sample-files must be > 0"},
		{name: "profile files", flag: "--perf-max-profile-files", message: "--perf-max-profile-files must be > 0"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			err := MountCmd([]string{
				"--mode", "fuse",
				"--server", "https://drive9.example",
				"--api-key", "sk-test",
				"--perf-dir", t.TempDir(),
				tt.flag, "0",
				t.TempDir(),
			})
			if err == nil || !strings.Contains(err.Error(), tt.message) {
				t.Fatalf("MountCmd error = %v, want %q", err, tt.message)
			}
		})
	}
}

func TestMountCmdPerfCPUIntervalUsesDefaultDuration(t *testing.T) {
	oldMountFuse := mountFuse
	t.Cleanup(func() { mountFuse = oldMountFuse })

	var got *mountFuseOptions
	mountFuse = func(opts *mountFuseOptions) error {
		copied := *opts
		got = &copied
		return nil
	}

	err := MountCmd([]string{
		"--foreground",
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--perf-dir", t.TempDir(),
		"--perf-cpu-interval", "2m",
		t.TempDir(),
	})
	if err != nil {
		t.Fatalf("MountCmd: %v", err)
	}
	if got == nil {
		t.Fatal("mountFuse was not called")
	}
	if got.ProfileCPUDuration != defaultMountPerfCPUDuration {
		t.Fatalf("ProfileCPUDuration = %v, want %v", got.ProfileCPUDuration, defaultMountPerfCPUDuration)
	}
	if got.ProfileCPUInterval != 2*time.Minute {
		t.Fatalf("ProfileCPUInterval = %v, want 2m", got.ProfileCPUInterval)
	}
}

func TestMountCmdPerfCPUDurationUsesDefaultInterval(t *testing.T) {
	oldMountFuse := mountFuse
	t.Cleanup(func() { mountFuse = oldMountFuse })

	var got *mountFuseOptions
	mountFuse = func(opts *mountFuseOptions) error {
		copied := *opts
		got = &copied
		return nil
	}

	err := MountCmd([]string{
		"--foreground",
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--perf-dir", t.TempDir(),
		"--perf-cpu-duration", "45s",
		t.TempDir(),
	})
	if err != nil {
		t.Fatalf("MountCmd: %v", err)
	}
	if got == nil {
		t.Fatal("mountFuse was not called")
	}
	if got.ProfileCPUDuration != 45*time.Second {
		t.Fatalf("ProfileCPUDuration = %v, want 45s", got.ProfileCPUDuration)
	}
	if got.ProfileCPUInterval != defaultMountPerfCPUInterval {
		t.Fatalf("ProfileCPUInterval = %v, want %v", got.ProfileCPUInterval, defaultMountPerfCPUInterval)
	}
}

func TestMountCmdRejectsPerfCPUDurationNotLessThanInterval(t *testing.T) {
	err := MountCmd([]string{
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--perf-dir", t.TempDir(),
		"--perf-cpu-duration", "30s",
		"--perf-cpu-interval", "30s",
		t.TempDir(),
	})
	if err == nil || !strings.Contains(err.Error(), "--perf-cpu-duration must be less than --perf-cpu-interval") {
		t.Fatalf("MountCmd error = %v, want perf cpu duration/interval validation error", err)
	}
}

func TestMountCmdLeavesDefaultTTLsUnsetForFuseDefaults(t *testing.T) {
	oldMountFuse := mountFuse
	t.Cleanup(func() { mountFuse = oldMountFuse })

	var got *mountFuseOptions
	mountFuse = func(opts *mountFuseOptions) error {
		copied := *opts
		got = &copied
		return nil
	}

	err := MountCmd([]string{
		"--foreground",
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		t.TempDir(),
	})
	if err != nil {
		t.Fatalf("MountCmd: %v", err)
	}
	if got == nil {
		t.Fatal("mountFuse was not called")
	}
	if got.DirTTL != 0 || got.AttrTTL != 0 || got.EntryTTL != 0 {
		t.Fatalf("default TTLs = dir %v attr %v entry %v, want all unset", got.DirTTL, got.AttrTTL, got.EntryTTL)
	}
	if got.LookupRetryCount != 0 || got.LookupRetryTimeout != 0 {
		t.Fatalf("default lookup retry = count %d timeout %v, want all unset", got.LookupRetryCount, got.LookupRetryTimeout)
	}
}

func TestMountCmdPreservesExplicitTTLs(t *testing.T) {
	oldMountFuse := mountFuse
	t.Cleanup(func() { mountFuse = oldMountFuse })

	var got *mountFuseOptions
	mountFuse = func(opts *mountFuseOptions) error {
		copied := *opts
		got = &copied
		return nil
	}

	err := MountCmd([]string{
		"--foreground",
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--profile", "interactive",
		"--dir-ttl", "5s",
		"--attr-ttl", "6s",
		"--entry-ttl", "7s",
		t.TempDir(),
	})
	if err != nil {
		t.Fatalf("MountCmd: %v", err)
	}
	if got == nil {
		t.Fatal("mountFuse was not called")
	}
	if got.DirTTL != 5*time.Second {
		t.Fatalf("DirTTL = %v, want 5s", got.DirTTL)
	}
	if got.AttrTTL != 6*time.Second {
		t.Fatalf("AttrTTL = %v, want 6s", got.AttrTTL)
	}
	if got.EntryTTL != 7*time.Second {
		t.Fatalf("EntryTTL = %v, want 7s", got.EntryTTL)
	}
}

func TestMountCmdCodingAgentProfilePassesPolicyOptions(t *testing.T) {
	oldMountFuse := mountFuse
	t.Cleanup(func() { mountFuse = oldMountFuse })

	var got *mountFuseOptions
	mountFuse = func(opts *mountFuseOptions) error {
		copied := *opts
		got = &copied
		return nil
	}

	localRoot := t.TempDir()
	err := MountCmd([]string{
		"--foreground",
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--profile", "coding-agent",
		"--local-root", " " + localRoot + " ",
		"--no-auto-unpack",
		"--local-only", "**/.custom-cache/**",
		"--remote-only", "**/node_modules/keep/**",
		t.TempDir(),
	})
	if err != nil {
		t.Fatalf("MountCmd: %v", err)
	}
	if got == nil {
		t.Fatal("mountFuse was not called")
	}
	if got.Profile != "coding-agent" {
		t.Fatalf("Profile = %q, want coding-agent", got.Profile)
	}
	if got.LocalRoot != localRoot {
		t.Fatalf("LocalRoot = %q, want %q", got.LocalRoot, localRoot)
	}
	wantLocalOnly := append(builtinCodingAgentLocalOnlyPatterns(), "**/.custom-cache/**")
	if !reflect.DeepEqual(got.LocalOnlyPatterns, wantLocalOnly) {
		t.Fatalf("LocalOnlyPatterns = %v, want %v", got.LocalOnlyPatterns, wantLocalOnly)
	}
	if !reflect.DeepEqual(got.RemoteOnlyPatterns, []string{"**/node_modules/keep/**"}) {
		t.Fatalf("RemoteOnlyPatterns = %v", got.RemoteOnlyPatterns)
	}
	wantGated := builtinCodingAgentGitignoreAwarePatterns()
	if !reflect.DeepEqual(got.LocalGitignoreAwarePatterns, wantGated) {
		t.Fatalf("LocalGitignoreAwarePatterns = %v, want %v", got.LocalGitignoreAwarePatterns, wantGated)
	}
}

func TestMountCmdLocalOnlyGitignoreAwareFlag(t *testing.T) {
	oldMountFuse := mountFuse
	t.Cleanup(func() { mountFuse = oldMountFuse })

	var got *mountFuseOptions
	mountFuse = func(opts *mountFuseOptions) error {
		copied := *opts
		got = &copied
		return nil
	}
	if err := MountCmd([]string{
		"--foreground", "--mode", "fuse",
		"--server", "https://drive9.example", "--api-key", "sk-test",
		"--profile", "coding-agent",
		"--local-root", t.TempDir(),
		"--local-only", "**/scratch/**",
		"--local-only-gitignore-aware", "**/generated/**",
		t.TempDir(),
	}); err != nil {
		t.Fatalf("MountCmd: %v", err)
	}
	if got == nil {
		t.Fatal("mountFuse was not called")
	}
	wantLocal := append(builtinCodingAgentLocalOnlyPatterns(), "**/scratch/**")
	if !reflect.DeepEqual(got.LocalOnlyPatterns, wantLocal) {
		t.Fatalf("LocalOnlyPatterns = %v, want %v", got.LocalOnlyPatterns, wantLocal)
	}
	wantGated := append(builtinCodingAgentGitignoreAwarePatterns(), "**/generated/**")
	if !reflect.DeepEqual(got.LocalGitignoreAwarePatterns, wantGated) {
		t.Fatalf("LocalGitignoreAwarePatterns = %v, want %v", got.LocalGitignoreAwarePatterns, wantGated)
	}
}

func TestMountCmdLocalGitignoreAwareProfileSection(t *testing.T) {
	oldMountFuse := mountFuse
	t.Cleanup(func() { mountFuse = oldMountFuse })

	writeTestProfile(t, "gated", "[local]\n**/deps/**\n[local-gitignore-aware]\n**/build-out/**\n")
	var got *mountFuseOptions
	mountFuse = func(opts *mountFuseOptions) error {
		copied := *opts
		got = &copied
		return nil
	}
	if err := MountCmd([]string{
		"--foreground", "--mode", "fuse",
		"--server", "https://drive9.example", "--api-key", "sk-test",
		"--profile", "gated",
		"--local-root", t.TempDir(),
		t.TempDir(),
	}); err != nil {
		t.Fatalf("MountCmd: %v", err)
	}
	if got == nil {
		t.Fatal("mountFuse was not called")
	}
	if !reflect.DeepEqual(got.LocalOnlyPatterns, []string{"**/deps/**"}) {
		t.Fatalf("LocalOnlyPatterns = %v, want [**/deps/**]", got.LocalOnlyPatterns)
	}
	if !reflect.DeepEqual(got.LocalGitignoreAwarePatterns, []string{"**/build-out/**"}) {
		t.Fatalf("LocalGitignoreAwarePatterns = %v, want [**/build-out/**]", got.LocalGitignoreAwarePatterns)
	}
}

func TestMountCmdCodingAgentProfileMergesPolicyEnvironment(t *testing.T) {
	oldMountFuse := mountFuse
	t.Cleanup(func() { mountFuse = oldMountFuse })

	t.Setenv(EnvMountLocalOnlyPatterns, "**/.agent-cache/**\n**/.shared/**")
	t.Setenv(EnvMountRemoteOnlyPatterns, "**/tmp/**\n**/.shared/**")
	var got *mountFuseOptions
	mountFuse = func(opts *mountFuseOptions) error {
		copied := *opts
		got = &copied
		return nil
	}

	err := MountCmd([]string{
		"--foreground",
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--profile", "coding-agent",
		"--local-root", t.TempDir(),
		"--local-only", "**/.cli-cache/**",
		"--remote-only", "**/uploads/**",
		t.TempDir(),
	})
	if err != nil {
		t.Fatalf("MountCmd: %v", err)
	}
	if got == nil {
		t.Fatal("mountFuse was not called")
	}
	wantLocal := mergeProfileValues(
		builtinCodingAgentLocalOnlyPatterns(),
		[]string{"**/.agent-cache/**", "**/.shared/**", "**/.cli-cache/**"},
	)
	if !reflect.DeepEqual(got.LocalOnlyPatterns, wantLocal) {
		t.Fatalf("LocalOnlyPatterns = %v, want %v", got.LocalOnlyPatterns, wantLocal)
	}
	wantRemote := []string{"**/tmp/**", "**/.shared/**", "**/uploads/**"}
	if !reflect.DeepEqual(got.RemoteOnlyPatterns, wantRemote) {
		t.Fatalf("RemoteOnlyPatterns = %v, want %v", got.RemoteOnlyPatterns, wantRemote)
	}
}

func TestMountCmdMaterializesPolicyEnvironmentInSupervisedArgs(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("supervised mounts are disabled on Windows")
	}
	oldStartSupervised := startMountSupervisedBackground
	oldMountFuse := mountFuse
	t.Cleanup(func() {
		startMountSupervisedBackground = oldStartSupervised
		mountFuse = oldMountFuse
	})

	t.Setenv(EnvMountRemoteOnlyPatterns, "**/tmp/**\n--foreground")
	var got mountSuperviseStartRequest
	startMountSupervisedBackground = func(req mountSuperviseStartRequest) error {
		got = req
		return nil
	}
	mountFuse = func(*mountFuseOptions) error {
		t.Fatal("mountFuse should not run in-process")
		return nil
	}

	err := MountCmd([]string{
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--profile", "coding-agent",
		t.TempDir(),
	})
	if err != nil {
		t.Fatalf("MountCmd: %v", err)
	}
	wantPrefix := []string{"--remote-only=**/tmp/**", "--remote-only=--foreground"}
	if len(got.OriginalArgs) < len(wantPrefix) || !reflect.DeepEqual(got.OriginalArgs[:len(wantPrefix)], wantPrefix) {
		t.Fatalf("OriginalArgs = %v, want policy prefix %v", got.OriginalArgs, wantPrefix)
	}
	if workerArgs := workerArgsForSupervise(got.OriginalArgs); !containsString(workerArgs, "--remote-only=--foreground") {
		t.Fatalf("worker args = %v, want flag-like policy pattern preserved", workerArgs)
	}
}

func TestMountCmdPortableProfilePassesCodingAgentPolicyAndAllLocalPackPath(t *testing.T) {
	oldMountFuse := mountFuse
	t.Cleanup(func() { mountFuse = oldMountFuse })

	t.Setenv("HOME", t.TempDir())
	var got *mountFuseOptions
	mountFuse = func(opts *mountFuseOptions) error {
		copied := *opts
		got = &copied
		return nil
	}

	localRoot := t.TempDir()
	err := MountCmd([]string{
		"--foreground",
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--profile", "portable",
		"--local-root", localRoot,
		"--no-auto-unpack",
		t.TempDir(),
	})
	if err != nil {
		t.Fatalf("MountCmd: %v", err)
	}
	if got == nil {
		t.Fatal("mountFuse was not called")
	}
	if got.Profile != "portable" {
		t.Fatalf("Profile = %q, want portable", got.Profile)
	}
	if got.LocalRoot != localRoot {
		t.Fatalf("LocalRoot = %q, want %q", got.LocalRoot, localRoot)
	}
	if !reflect.DeepEqual(got.LocalOnlyPatterns, builtinCodingAgentLocalOnlyPatterns()) {
		t.Fatalf("LocalOnlyPatterns = %v, want coding-agent defaults", got.LocalOnlyPatterns)
	}
	if !reflect.DeepEqual(got.PackPaths, []string{"/"}) {
		t.Fatalf("PackPaths = %v, want all local overlay marker", got.PackPaths)
	}
}

func TestMountCmdCodingAgentProfileGeneratesDefaultLocalRoot(t *testing.T) {
	oldMountFuse := mountFuse
	t.Cleanup(func() { mountFuse = oldMountFuse })

	t.Setenv("HOME", t.TempDir())
	var got *mountFuseOptions
	mountFuse = func(opts *mountFuseOptions) error {
		copied := *opts
		got = &copied
		return nil
	}

	err := MountCmd([]string{
		"--foreground",
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--profile", "coding-agent",
		t.TempDir(),
	})
	if err != nil {
		t.Fatalf("MountCmd: %v", err)
	}
	if got == nil {
		t.Fatal("mountFuse was not called")
	}
	want, err := defaultMountLocalRoot("https://drive9.example", "/", mountCredentialCacheKey("sk-test", ""))
	if err != nil {
		t.Fatalf("defaultMountLocalRoot: %v", err)
	}
	if got.LocalRoot != want {
		t.Fatalf("LocalRoot = %q, want default %q", got.LocalRoot, want)
	}
	if strings.Contains(got.LocalRoot, "coding-agent") {
		t.Fatalf("LocalRoot = %q, should not include profile name", got.LocalRoot)
	}
}

func TestMountCmdLocalPolicyFlagsRequireOverlayProfile(t *testing.T) {
	err := MountCmd([]string{
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--profile", "none",
		"--local-only", "**/.git/**",
		t.TempDir(),
	})
	if err == nil || !strings.Contains(err.Error(), "overlay profile") {
		t.Fatalf("error = %v, want overlay profile validation error", err)
	}
}

func TestMountCmdLocalRootMustBeAbsolute(t *testing.T) {
	err := MountCmd([]string{
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--profile", "coding-agent",
		"--local-root", "relative/root",
		t.TempDir(),
	})
	if err == nil || !strings.Contains(err.Error(), "--local-root") {
		t.Fatalf("error = %v, want local root validation error", err)
	}
}

func TestMountCmdLocalPolicyPatternsRejectUnsafePaths(t *testing.T) {
	tests := []struct {
		name    string
		pattern string
		want    string
	}{
		{name: "backslash", pattern: `**\\.git\\**`, want: "path contains backslash"},
		{name: "dotdot", pattern: "**/../.git/**", want: `path contains ".." segment`},
		{name: "dot", pattern: "**/./.git/**", want: `path contains "." segment`},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := MountCmd([]string{
				"--mode", "fuse",
				"--server", "https://drive9.example",
				"--api-key", "sk-test",
				"--profile", "coding-agent",
				"--local-root", t.TempDir(),
				"--local-only", test.pattern,
				t.TempDir(),
			})
			if err == nil || !strings.Contains(err.Error(), "invalid local policy pattern") || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("error = %v, want invalid policy pattern containing %q", err, test.want)
			}
		})
	}
}

func TestValidateLookupRetryFlags(t *testing.T) {
	if err := validateLookupRetryFlags(0, 0, false, false); err != nil {
		t.Fatalf("omitted lookup retry flags should be allowed: %v", err)
	}

	if err := validateLookupRetryFlags(2, 250*time.Millisecond, true, true); err != nil {
		t.Fatalf("validateLookupRetryFlags() unexpected error: %v", err)
	}

	if err := validateLookupRetryFlags(0, 0, true, false); err != nil {
		t.Fatalf("count=0 should be allowed to disable retries: %v", err)
	}

	if err := validateLookupRetryFlags(2, 0, true, true); err == nil || !strings.Contains(err.Error(), "--lookup-retry-timeout") {
		t.Fatalf("timeout=0 error = %v, want timeout validation error", err)
	}

	if err := validateLookupRetryFlags(-1, 250*time.Millisecond, true, true); err == nil || !strings.Contains(err.Error(), "--lookup-retry-count") {
		t.Fatalf("count=-1 error = %v, want count validation error", err)
	}

	if err := validateLookupRetryFlags(2, -time.Millisecond, true, true); err == nil || !strings.Contains(err.Error(), "--lookup-retry-timeout") {
		t.Fatalf("timeout<0 error = %v, want timeout validation error", err)
	}
}

func TestValidateReadDirPrefetchFlags(t *testing.T) {
	if err := validateReadDirPrefetchFlags(32, 50_000, 1<<20, time.Second); err != nil {
		t.Fatalf("validateReadDirPrefetchFlags() unexpected error: %v", err)
	}

	if err := validateReadDirPrefetchFlags(0, 50_000, 1<<20, time.Second); err == nil || !strings.Contains(err.Error(), "--readdir-prefetch-max-files") {
		t.Fatalf("max-files=0 error = %v, want max-files validation error", err)
	}
	if err := validateReadDirPrefetchFlags(32, 0, 1<<20, time.Second); err == nil || !strings.Contains(err.Error(), "--readdir-prefetch-max-file-bytes") {
		t.Fatalf("max-file-bytes=0 error = %v, want max-file-bytes validation error", err)
	}
	if err := validateReadDirPrefetchFlags(32, 50_000, 0, time.Second); err == nil || !strings.Contains(err.Error(), "--readdir-prefetch-max-bytes") {
		t.Fatalf("max-bytes=0 error = %v, want max-bytes validation error", err)
	}
	if err := validateReadDirPrefetchFlags(32, 50_000, 1<<20, 0); err == nil || !strings.Contains(err.Error(), "--readdir-prefetch-timeout") {
		t.Fatalf("timeout=0 error = %v, want timeout validation error", err)
	}
}

func TestNormalizeLookupRetryCount(t *testing.T) {
	count := lookupRetryCountFlagValue(false, 0)
	if count != 0 {
		t.Fatalf("omitted count = %d, want 0 for FUSE default", count)
	}

	count = normalizeLookupRetryCount(2)
	if count != 2 {
		t.Fatalf("normalized positive count = %d, want 2", count)
	}

	count = normalizeLookupRetryCount(0)
	if count != -1 {
		t.Fatalf("count=0 normalization = %d, want -1", count)
	}
}

// ---------------------------------------------------------------------------
// Row A - only the CURRENT backend keyword ("vault") is special. All other
// bare-word first positionals (not :/path remote sources) are rejected when
// two args are given, since the 2-arg form requires a remote source prefix.
// ---------------------------------------------------------------------------

func TestMountCmd_BareWordFirstArgRejectsNonRemoteSource(t *testing.T) {
	for _, s := range []string{"kv", "s3", "gcs", "nfs", "mnt", "tmp", "vaultdir", "data"} {
		err := MountCmd([]string{s, "/mnt/x"})
		if err == nil {
			t.Fatalf("%q: expected error for non-remote first arg", s)
		}
		if got := err.Error(); !strings.Contains(got, "must be a remote source") {
			t.Fatalf("%q: error = %q, want remote-source rejection", s, got)
		}
	}
}

func TestMountCmd_VaultStillDispatchesSeparately(t *testing.T) {
	err := MountCmd([]string{"vault", "/mnt/a", "/mnt/b"})
	if err == nil {
		t.Fatal("expected vault subcommand arity error")
	}
	if got := err.Error(); !strings.Contains(got, "drive9 mount vault: exactly one mountpoint required") {
		t.Fatalf("error = %q, want vault-specific arity rejection", got)
	}
}

func TestRemoteRootError_404ShowsHint(t *testing.T) {
	err := remoteRootError("/data", &client.StatusError{StatusCode: http.StatusNotFound, Message: "not found"})
	got := err.Error()
	if !strings.Contains(got, "does not exist") {
		t.Fatalf("error = %q, want 'does not exist'", got)
	}
	if !strings.Contains(got, "drive9 fs mkdir :/data") {
		t.Fatalf("error = %q, want mkdir hint", got)
	}
	if !strings.Contains(got, "drive9 mount :/data") {
		t.Fatalf("error = %q, want retry hint", got)
	}
}

func TestRemoteRootError_Non404WrapsOriginal(t *testing.T) {
	origErr := &client.StatusError{StatusCode: http.StatusInternalServerError, Message: "server error"}
	err := remoteRootError("/data", origErr)
	got := err.Error()
	if strings.Contains(got, "does not exist") {
		t.Fatalf("500 error should not show 404 hint: %q", got)
	}
	if !strings.Contains(got, "server error") {
		t.Fatalf("error = %q, want original message wrapped", got)
	}
}

func TestValidateRemoteRoot_StatFailsListSucceeds(t *testing.T) {
	// Backend where Stat (HEAD) on directories is unsupported but List works.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			// Stat unsupported for directories on this backend (non-404).
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		if r.URL.Query().Has("list") {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"entries":[]}`))
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	c := client.New(srv.URL, "")
	err := validateRemoteRoot(c, "/data")
	if err != nil {
		t.Fatalf("expected success when Stat fails but List succeeds: %v", err)
	}
}

func TestValidateRemoteRoot_BothFailWith404(t *testing.T) {
	// Both Stat (HEAD) and List return 404.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	c := client.New(srv.URL, "")
	err := validateRemoteRoot(c, "/data")
	if err == nil {
		t.Fatal("expected error when both Stat and List return 404")
	}
	got := err.Error()
	if !strings.Contains(got, "does not exist") {
		t.Fatalf("error = %q, want 404 hint", got)
	}
	if !strings.Contains(got, "drive9 fs mkdir :/data") {
		t.Fatalf("error = %q, want mkdir guidance", got)
	}
}

func TestValidateRemoteRoot_Stat404TrustedOverList(t *testing.T) {
	// Stat (HEAD) returns 404 - we trust it immediately and show the hint,
	// even if List would succeed (server returns empty entries for
	// non-existent paths).
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		// List would succeed with empty entries
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"entries":[]}`))
	}))
	defer srv.Close()

	c := client.New(srv.URL, "")
	err := validateRemoteRoot(c, "/data")
	if err == nil {
		t.Fatal("expected error when Stat returns 404")
	}
	got := err.Error()
	if !strings.Contains(got, "does not exist") {
		t.Fatalf("error = %q, want 404 hint", got)
	}
	if !strings.Contains(got, "drive9 fs mkdir :/data") {
		t.Fatalf("error = %q, want mkdir guidance", got)
	}
}

func TestValidateRemoteRoot_StatNon404ListFails(t *testing.T) {
	// Stat (HEAD) returns non-404 error (unsupported), List also fails with 500.
	// Should show List error, not 404 hint.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"error":"timeout"}`))
	}))
	defer srv.Close()

	c := client.New(srv.URL, "")
	err := validateRemoteRoot(c, "/data")
	if err == nil {
		t.Fatal("expected error")
	}
	got := err.Error()
	if strings.Contains(got, "does not exist") {
		t.Fatalf("non-404 Stat + List 500 should NOT show 404 hint: %q", got)
	}
	if !strings.Contains(got, "timeout") {
		t.Fatalf("error = %q, want List error message", got)
	}
}

func stubMountStillActiveAfterUmount(t *testing.T, fn func(string) bool) {
	t.Helper()
	old := mountStillActiveAfterUmount
	mountStillActiveAfterUmount = fn
	t.Cleanup(func() { mountStillActiveAfterUmount = old })
}

func stubForceUnmountAfterUmount(t *testing.T, counter *int) {
	t.Helper()
	old := forceUnmountAfterUmount
	forceUnmountAfterUmount = func(string) {
		*counter++
	}
	t.Cleanup(func() { forceUnmountAfterUmount = old })
}

// TestRunUmountFailsWhenKernelMountEntryLingers guards #928: umount must not
// report success while the kernel mount-table entry is still listed.
func TestRunUmountFailsWhenKernelMountEntryLingers(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("FUSE unmount gating is not used on Windows")
	}
	now := time.Unix(100, 0)
	runCalls := 0
	lazyCalls := 0
	stubMountStillActiveAfterUmount(t, func(string) bool { return true })
	stubForceUnmountAfterUmount(t, &lazyCalls)
	deps := umountDeps{
		goos:     "linux",
		lookPath: fakeLookPath(map[string]bool{"fusermount3": true}),
		run:      func([]string) error { runCalls++; return nil },
		readProcessState: func(string) (mountstate.ProcessState, string, error) {
			return mountstate.ProcessState{}, "/tmp/drive9.pid", os.ErrNotExist
		},
		readPID:   func(string) (int, string, error) { return 0, "", os.ErrNotExist },
		pidAlive:  func(int) bool { return false },
		now:       func() time.Time { return now },
		sleep:     func(d time.Duration) { now = now.Add(d) },
		printErrf: func(string, ...any) {},
	}

	err := runUmount([]string{"--timeout", "300ms", "/mnt/drive9"}, deps)
	if err == nil {
		t.Fatal("expected error while kernel mount-table entry lingers")
	}
	if !strings.Contains(err.Error(), "still present after unmount") {
		t.Fatalf("error = %v, want kernel-table linger error", err)
	}
	if lazyCalls != 0 {
		t.Fatalf("lazy force-unmount called %d times, want 0 within a short budget", lazyCalls)
	}
	if runCalls < 1 {
		t.Fatalf("fusermount retried %d times, want >= 1", runCalls)
	}
}

// TestRunUmountClearsLingeringKernelEntryWithinTimeout guards #928: while the
// kernel entry lingers, umount retries the helper and succeeds once the entry
// is reaped within --timeout.
func TestRunUmountClearsLingeringKernelEntryWithinTimeout(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("FUSE unmount gating is not used on Windows")
	}
	now := time.Unix(100, 0)
	probeCalls := 0
	lazyCalls := 0
	stubMountStillActiveAfterUmount(t, func(string) bool {
		probeCalls++
		return probeCalls <= 2
	})
	stubForceUnmountAfterUmount(t, &lazyCalls)
	deps := umountDeps{
		goos:     "linux",
		lookPath: fakeLookPath(map[string]bool{"fusermount3": true}),
		run:      func([]string) error { return nil },
		readProcessState: func(string) (mountstate.ProcessState, string, error) {
			return mountstate.ProcessState{}, "/tmp/drive9.pid", os.ErrNotExist
		},
		readPID:   func(string) (int, string, error) { return 0, "", os.ErrNotExist },
		pidAlive:  func(int) bool { return false },
		now:       func() time.Time { return now },
		sleep:     func(d time.Duration) { now = now.Add(d) },
		printErrf: func(string, ...any) {},
	}

	if err := runUmount([]string{"--timeout", "10s", "/mnt/drive9"}, deps); err != nil {
		t.Fatalf("runUmount: %v", err)
	}
	if lazyCalls != 0 {
		t.Fatalf("lazy force-unmount called %d times, want 0 (helper retry cleared the entry)", lazyCalls)
	}
}

// TestRunUmountLadderOrderHelperThenSyscallThenLazy asserts the escalation
// order of the kernel-table gate (#928): non-lazy helper retries, then the
// direct umount2 rung, then exactly one lazy detach, then poll-only.
func TestRunUmountLadderOrderHelperThenSyscallThenLazy(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("FUSE unmount gating is not used on Windows")
	}
	now := time.Unix(100, 0)
	var events []string
	syscallCalls := 0
	oldProbe := mountStillActiveAfterUmount
	mountStillActiveAfterUmount = func(string) bool {
		for _, e := range events {
			if e == "lazy" {
				return false // entry is reaped on the first poll after the lazy detach
			}
		}
		return true
	}
	t.Cleanup(func() { mountStillActiveAfterUmount = oldProbe })
	oldForce := forceUnmountAfterUmount
	forceUnmountAfterUmount = func(string) { events = append(events, "lazy") }
	t.Cleanup(func() { forceUnmountAfterUmount = oldForce })

	deps := umountDeps{
		goos:     "linux",
		lookPath: fakeLookPath(map[string]bool{"fusermount3": true}),
		run:      func([]string) error { events = append(events, "helper"); return nil },
		unmountSyscall: func(string) error {
			syscallCalls++
			events = append(events, "syscall")
			return errors.New("umount2: EBUSY")
		},
		readProcessState: func(string) (mountstate.ProcessState, string, error) {
			return mountstate.ProcessState{}, "/tmp/drive9.pid", os.ErrNotExist
		},
		readPID:   func(string) (int, string, error) { return 0, "", os.ErrNotExist },
		pidAlive:  func(int) bool { return false },
		now:       func() time.Time { return now },
		sleep:     func(d time.Duration) { now = now.Add(d) },
		printErrf: func(string, ...any) {},
	}

	if err := runUmount([]string{"--timeout", "10s", "/mnt/drive9"}, deps); err != nil {
		t.Fatalf("runUmount: %v", err)
	}
	want := []string{"helper", "helper", "helper", "helper", "syscall", "lazy"}
	if !reflect.DeepEqual(events, want) {
		t.Fatalf("ladder events = %v, want %v (helper retries incl. the pre-gate run, umount2, single lazy, then poll-only)", events, want)
	}
	if syscallCalls != 1 {
		t.Fatalf("umount2 rung called %d times, want 1", syscallCalls)
	}
}

// TestRunUmountNoSyscallRungPreservesHelperError: platforms without the
// umount2 rung keep retrying the binary helper and must not overwrite the
// real failure with a "not supported" placeholder (#928 review).
func TestRunUmountNoSyscallRungPreservesHelperError(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("FUSE unmount gating is not used on Windows")
	}
	// A stopped supervisor of ours is required so the failed primary helper
	// still enters the kernel-table gate (foreign-mount failures return
	// immediately, unchanged).
	mp := t.TempDir()
	childPID := spawnUmountStateChild(t, mp)

	now := time.Unix(100, 0)
	helperErr := errors.New("umount: Resource busy")
	var events []string
	stubMountStillActiveAfterUmount(t, func(string) bool { return true })
	oldForce := forceUnmountAfterUmount
	forceUnmountAfterUmount = func(string) { events = append(events, "lazy") }
	t.Cleanup(func() { forceUnmountAfterUmount = oldForce })

	deps := umountDeps{
		goos: "darwin", // no unmountSyscall rung configured
		run:  func([]string) error { events = append(events, "helper"); return helperErr },
		readProcessState: func(string) (mountstate.ProcessState, string, error) {
			return mountstate.ProcessState{PID: childPID}, "/tmp/fake.pid", nil
		},
		terminate: func(int, time.Duration) error { return nil },
		pidAlive:  func(int) bool { return false },
		now:       func() time.Time { return now },
		sleep:     func(d time.Duration) { now = now.Add(d) },
		printErrf: func(string, ...any) {},
	}

	err := runUmount([]string{"--timeout", "3s", mp}, deps)
	if err == nil {
		t.Fatal("expected error while kernel mount-table entry lingers")
	}
	if !strings.Contains(err.Error(), "Resource busy") {
		t.Fatalf("error = %v, want the real helper error preserved", err)
	}
	if strings.Contains(err.Error(), "not supported") {
		t.Fatalf("error = %v, must not surface the unsupported-rung placeholder", err)
	}
	lazyCount := 0
	for _, e := range events {
		if e == "lazy" {
			lazyCount++
		}
	}
	if lazyCount != 1 {
		t.Fatalf("lazy detach ran %d times, want 1 (events: %v)", lazyCount, events)
	}
	// After the single lazy detach the loop must be poll-only.
	for i, e := range events {
		if e == "lazy" && i != len(events)-1 {
			t.Fatalf("events after lazy detach = %v, want none (poll-only)", events[i+1:])
		}
	}
}

// spawnUmountStateChild starts a short-lived child recorded as the
// supervisor/worker owner of mp's state and returns its PID. runUmount sends
// real signals via terminateProcessGraceful, so the PID must not be this
// test process; the child is reaped as soon as it exits — an unreaped zombie
// keeps looking alive to identity checks and stalls the real terminators for
// their whole budget.
func spawnUmountStateChild(t *testing.T, mp string) int {
	t.Helper()
	child := exec.Command("sleep", "30")
	if err := child.Start(); err != nil {
		t.Skipf("spawn child: %v", err)
	}
	childDone := make(chan struct{})
	go func() {
		_ = child.Wait()
		close(childDone)
	}()
	t.Cleanup(func() {
		_ = child.Process.Kill()
		<-childDone
	})
	creation, err := mountstate.ProcessCreationTime(child.Process.Pid)
	if err != nil || creation == 0 {
		t.Skipf("process creation time unavailable: %v", err)
	}
	if err := mountstate.WriteSupervisorState(mp, mountstate.SupervisorState{
		PID: child.Process.Pid, CreationTime: creation,
		WorkerPID: child.Process.Pid, WorkerCreation: creation,
		MountPoint: mp, State: mountstate.SupervisorStateRunning,
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mountstate.ClearSupervisorState(mp) })
	return child.Process.Pid
}

// TestRunUmountSkipsUnmountWhenKernelTableClean: when the authoritative
// kernel table is already clean, a stopped-supervisor umount must not invoke
// fusermount at all.
func TestRunUmountSkipsUnmountWhenKernelTableClean(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("FUSE unmount gating is not used on Windows")
	}
	mp := t.TempDir()
	childPID := spawnUmountStateChild(t, mp)

	stubMountStillActiveAfterUmount(t, func(string) bool { return false })
	runCalls := 0
	deps := umountDeps{
		goos:     "linux",
		lookPath: fakeLookPath(map[string]bool{"fusermount3": true}),
		run: func([]string) error {
			runCalls++
			return nil
		},
		readProcessState: func(string) (mountstate.ProcessState, string, error) {
			return mountstate.ProcessState{PID: childPID}, "/tmp/fake.pid", nil
		},
		terminate: func(int, time.Duration) error { return nil },
		pidAlive:  func(int) bool { return false },
		now:       time.Now,
		sleep:     func(time.Duration) { t.Fatal("sleep should not be called for a clean table") },
		printErrf: func(string, ...any) {},
	}
	if err := runUmount([]string{mp}, deps); err != nil {
		t.Fatalf("runUmount: %v", err)
	}
	if runCalls != 0 {
		t.Fatalf("fusermount called %d times, want 0", runCalls)
	}
}

// The --legacy-interruptible-mutations help must describe the real runtime
// scope: interrupt-safe mode covers synchronous data commits (write-sync
// writes, close-sync/fsync/release flushes and releases, git checkpoint
// flushes) in addition to namespace mutations, and default-mode unmount waits
// for detached data commits up to the releaseTimeout cap.
func TestLegacyInterruptibleMutationsFlagHelpDocumentsDataCommitScope(t *testing.T) {
	help := legacyInterruptibleMutationsFlagHelp
	for _, want := range []string{
		"synchronous data commits",
		"close-sync/fsync/release flushes",
		"15min releaseTimeout",
	} {
		if !strings.Contains(help, want) {
			t.Fatalf("flag help missing %q:\n%s", want, help)
		}
	}
	if strings.Contains(help, "of idempotent namespace mutations, which") {
		t.Fatalf("flag help still uses the stale mutations-only wording:\n%s", help)
	}
}

func TestMountCmdPassesPublishedToolSeeds(t *testing.T) {
	server, id := mountLayerRefFixture(t)
	old := mountFuse
	t.Cleanup(func() { mountFuse = old })
	var got map[string]string
	mountFuse = func(opts *mountFuseOptions) error {
		got = opts.PublishedTools
		return nil
	}
	err := MountCmd([]string{"--foreground", "--mode=fuse", "--server", server,
		"--api-key", "fixture", "--profile=coding-agent", "--no-auto-unpack",
		"--published-tool", "/deps/go=" + id, t.TempDir()})
	if err != nil || len(got) != 1 || got["/deps/go"] != id {
		t.Fatalf("published tool seeds = %v, mount error = %v", got, err)
	}
}

func TestMountCmdRejectsPublishedToolsOnObjectMount(t *testing.T) {
	for _, arg := range []string{"--published-tools", "--published-tool=/deps/go=layer_01j00000000000000000000001"} {
		err := MountCmd([]string{"--foreground", "--mode=fuse", arg, "s3://test-bucket/prefix/", t.TempDir()})
		if err == nil || !strings.Contains(err.Error(), "published tools require") {
			t.Fatalf("object mount with %s: %v", arg, err)
		}
	}
}

func TestMountCmdRejectsEmptyMountpoint(t *testing.T) {
	for _, args := range [][]string{
		{"--mode=fuse", ""},
		{"--mode=fuse", "--foreground", ":/", ""},
		{"--mode=fuse", "--read-ahead-kb=0", ":/", ""},
		{"--mode=fuse", "--foreground", "--read-ahead-kb=0", ":/", ""},
	} {
		if err := MountCmd(args); err == nil || !strings.Contains(err.Error(), "empty mountpoint") {
			t.Fatalf("MountCmd(%q) = %v, expected empty mountpoint error", args, err)
		}
	}
}

func TestMountCmdReadAheadKB(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("the Windows FUSE bridge does not support mounting")
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{}`))
	}))
	t.Cleanup(srv.Close)
	old := mountFuse
	t.Cleanup(func() { mountFuse = old })
	for _, value := range []string{"", "0", fmt.Sprint(os.Getpagesize() / 1024), "16384"} {
		t.Run("value="+value, func(t *testing.T) {
			var got *mountFuseOptions
			mountFuse = func(opts *mountFuseOptions) error {
				got = opts
				return nil
			}
			args := []string{"--foreground", "--mode=fuse", "--server", srv.URL, "--api-key", "sk-test"}
			if value != "" {
				args = append(args, "--read-ahead-kb", value)
			}
			if err := MountCmd(append(args, t.TempDir())); err != nil {
				t.Fatal(err)
			}
			if got == nil {
				t.Fatal("mountFuse was not called")
			}
			if value == "" {
				if got.ReadAheadKB != nil {
					t.Fatal("omitted read-ahead must leave the kernel default alone")
				}
			} else if got.ReadAheadKB == nil || fmt.Sprint(*got.ReadAheadKB) != value {
				t.Fatalf("expected explicit read-ahead %s KiB", value)
			}
		})
	}
}

func TestMountCmdRejectsMisalignedReadAheadKBBeforeStartup(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Linux kernel page alignment")
	}
	oldBG, oldSup, oldFuse := startMountBackground, startMountSupervisedBackground, mountFuse
	t.Cleanup(func() {
		startMountBackground, startMountSupervisedBackground, mountFuse = oldBG, oldSup, oldFuse
	})
	unexpected := errors.New("misaligned read-ahead reached mount dispatch")
	startMountBackground = func(mountBackgroundRequest) error { return unexpected }
	startMountSupervisedBackground = func(mountSuperviseStartRequest) error { return unexpected }
	mountFuse = func(*mountFuseOptions) error { return unexpected }
	for _, mode := range []string{"--foreground", "--no-supervise=false", "--no-supervise"} {
		err := MountCmd([]string{mode, "--mode=fuse", "--read-ahead-kb=1", "--server", "https://drive9.example", "--api-key", "sk-test", t.TempDir()})
		want := fmt.Sprintf("--read-ahead-kb must be a multiple of the kernel page size (%d KiB)", os.Getpagesize()/1024)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("%s: expected %q, got %v", mode, want, err)
		}
	}
}

func TestMountCmdRejectsReadAheadKBOnObjectMount(t *testing.T) {
	err := MountCmd([]string{"--foreground", "--mode=fuse", "--read-ahead-kb=0", "s3://bucket/prefix/", t.TempDir()})
	if err == nil || !strings.Contains(err.Error(), "--read-ahead-kb") {
		t.Fatalf("expected unsupported read-ahead error, got %v", err)
	}
}

func TestMountCmdRejectsInvalidReadAheadKB(t *testing.T) {
	for _, args := range [][]string{
		{"--mode=fuse", "--read-ahead-kb="},
		{"--mode=fuse", "--read-ahead-kb=-1"},
		{"--mode=fuse", "--read-ahead-kb=4MiB"},
		{"--mode=fuse", "--read-ahead-kb=4294967296"},
		{"--mode=webdav", "--read-ahead-kb=0"},
	} {
		args = append(args, "--server", "https://drive9.example", "--api-key", "sk-test", t.TempDir())
		if err := MountCmd(args); err == nil || !strings.Contains(err.Error(), "read-ahead-kb") {
			t.Fatalf("MountCmd(%v) = %v, expected read-ahead validation error", args, err)
		}
	}
}

func TestBackgroundMountWaitsPastPIDFile(t *testing.T) {
	const workerPID = 123
	for _, tc := range []struct {
		name      string
		signal    int
		wantReady bool
	}{
		{"matching PID", workerPID, true},
		{"different PID", 321, false},
		{"closed without a PID", 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ready := make(chan int, 1)
			wait := make(chan error, 1)
			now := time.Unix(100, 0)
			calls := 0
			terminated := false
			deps := backgroundMountReadyDeps{
				ready: ready,
				readProcessState: func(string) (mountstate.ProcessState, string, error) {
					calls++
					if calls == 1 {
						if tc.signal != 0 {
							ready <- tc.signal
						}
						close(ready)
					}
					return mountstate.ProcessState{PID: workerPID}, "", nil
				},
				now:   func() time.Time { return now },
				sleep: func(d time.Duration) { now = now.Add(d) },
				terminate: func(pid int, _ time.Duration) error {
					if pid != workerPID {
						t.Fatalf("terminated pid %d, want %d", pid, workerPID)
					}
					// Keep the worker alive until the readiness deadline.
					terminated = true
					wait <- nil
					return nil
				},
			}
			err := waitForBackgroundMountReadyWithDeps(t.TempDir(), workerPID, wait, "", time.Second, deps)
			if tc.wantReady {
				if err != nil || terminated || calls < 2 {
					t.Fatalf("calls=%d terminated=%t err=%v", calls, terminated, err)
				}
			} else if err == nil || !strings.Contains(err.Error(), "timed out") || !terminated {
				t.Fatalf("expected timeout and termination, got terminated=%t err=%v", terminated, err)
			}
		})
	}
}
