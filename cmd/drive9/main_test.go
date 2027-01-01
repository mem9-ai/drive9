package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/server"
)

func TestVersionStringUsesDrive9Component(t *testing.T) {
	got := versionString()
	if !strings.Contains(got, "component: drive9\n") {
		t.Fatalf("versionString() missing component line: %q", got)
	}
}

func TestStartCPUProfileFromEnv(t *testing.T) {
	profilePath := filepath.Join(t.TempDir(), "drive9.cpu.pprof")
	t.Setenv("DRIVE9_PROF_CPU_PROFILE", profilePath)

	stopCPUProfile, err := startCPUProfileFromEnv()
	if err != nil {
		t.Fatalf("startCPUProfileFromEnv: %v", err)
	}

	deadline := time.Now().Add(20 * time.Millisecond)
	for time.Now().Before(deadline) {
	}

	stopCPUProfile()

	info, err := os.Stat(profilePath)
	if err != nil {
		t.Fatalf("Stat(profile): %v", err)
	}
	if info.Size() == 0 {
		t.Fatalf("profile file is empty: %s", profilePath)
	}
}

func TestDispatchLongHelpFlagShowsUsage(t *testing.T) {
	origExit := exitFunc
	origStderr := os.Stderr
	origStop := cpuProfileStop
	t.Cleanup(func() {
		exitFunc = origExit
		os.Stderr = origStderr
		cpuProfileStop = origStop
	})
	cpuProfileStop = func() {}

	var exitCodes []int
	exitFunc = func(code int) { exitCodes = append(exitCodes, code) }

	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	os.Stderr = w
	done := make(chan string, 1)
	go func() {
		var buf bytes.Buffer
		_, _ = io.Copy(&buf, r)
		done <- buf.String()
	}()

	dispatch("--help", nil)

	_ = w.Close()
	stderr := <-done

	if len(exitCodes) != 1 || exitCodes[0] != 0 {
		t.Fatalf("exit codes = %v, want [0] for explicit --help", exitCodes)
	}
	if strings.Contains(stderr, "unknown command") {
		t.Fatalf("stderr = %q, want --help to show usage directly", stderr)
	}
	for _, want := range []string{
		"usage: drive9 <command> [arguments]",
		"create [--name NAME] [--region-code CODE] [--server URL] [--json]",
		"delete [--server URL] [--api-key KEY] [--json]",
		"admin <tenant|pool|migration> <command> [arguments]",
		"ctx show [--json] [--reveal]",
		"ctx use <name>",
		"token <issue|revoke>",
		"journal <new|append|cat|find|verify>",
		"region list [--json] [--manifest-url URL]",
		"profile show [profile]",
		"--sandbox PROVIDER",
		"--deps ID",
		"mount [flags] [:/remote|s3://bucket/prefix/|gs://bucket/prefix/|az://container/prefix/] <mountpoint>",
		"mount drain [--timeout duration] [--json] <mountpoint>",
		"mount status [--json] [--path PATH ...] <mountpoint>",
		"mount health <mountpoint>",
		"mount ensure [--reset] [--restart] <mountpoint>",
		"mount systemd-unit [flags] <mount args...>",
		"mount vault [flags] <mountpoint>",
		"umount <mountpoint>",
		"doctor fuse",
		"update [--check]",
		"-h, -help, --help",
	} {
		if !strings.Contains(stderr, want) {
			t.Fatalf("stderr = %q, want it to contain %q", stderr, want)
		}
	}
}

func TestDispatchHelpCommandShowsVisualTreeHelp(t *testing.T) {
	origExit := exitFunc
	origStdout := os.Stdout
	origStderr := os.Stderr
	origStop := cpuProfileStop
	t.Cleanup(func() {
		exitFunc = origExit
		os.Stdout = origStdout
		os.Stderr = origStderr
		cpuProfileStop = origStop
	})
	cpuProfileStop = func() {}

	var exitCodes []int
	exitFunc = func(code int) { exitCodes = append(exitCodes, code) }

	stdoutR, stdoutW, err := os.Pipe()
	if err != nil {
		t.Fatalf("stdout pipe: %v", err)
	}
	stderrR, stderrW, err := os.Pipe()
	if err != nil {
		t.Fatalf("stderr pipe: %v", err)
	}
	os.Stdout = stdoutW
	os.Stderr = stderrW

	stdoutDone := make(chan string, 1)
	stderrDone := make(chan string, 1)
	go func() {
		var buf bytes.Buffer
		_, _ = io.Copy(&buf, stdoutR)
		stdoutDone <- buf.String()
	}()
	go func() {
		var buf bytes.Buffer
		_, _ = io.Copy(&buf, stderrR)
		stderrDone <- buf.String()
	}()

	dispatch("help", []string{"--no-pager", "--color=never"})

	_ = stdoutW.Close()
	_ = stderrW.Close()
	stdout := <-stdoutDone
	stderr := <-stderrDone

	if len(exitCodes) != 1 || exitCodes[0] != 0 {
		t.Fatalf("exit codes = %v, want [0]", exitCodes)
	}
	if stderr != "" {
		t.Fatalf("stderr = %q, want empty stderr", stderr)
	}
	for _, want := range []string{
		"drive9 <command> [args] [flags]",
		"drive9 fs <command> [arguments]",
		"drive9 git <setup|clone|worktree|hydrate>",
		"drive9 git setup --json",
		"Anonymous mode is a quick-start workspace hosted by TiDB",
		"--tidbcloud-public-key KEY",
		"--tidbcloud-private-key KEY",
		"drive9 region list [--json] [--manifest-url URL]",
		"REGION CODE, CLOUD PROVIDER, REGION, MODE, SERVER",
		"--manifest-url URL",
		"Connection:",
		"--read-cache-max-file-mb MB",
		"--parallel-read-concurrency N",
		"--local-only PATTERN",
		"--local-only-gitignore-aware PATTERN",
		"--sandbox PROVIDER",
		"--deps ID",
		"drive9 exec --sandbox agentcore --deps tools-v1 -- tmux -V",
		"--layer REF",
		"--perf-cpu-interval DURATION",
		"drive9 mount drain [--timeout duration] [--json] <mountpoint>",
		"drive9 mount drain ./mnt --timeout=30s",
		"drive9 mount status [--json] [--path PATH ...] <mountpoint>",
		"drive9 mount health <mountpoint>",
		"drive9 mount ensure [--reset] [--restart] <mountpoint>",
		"drive9 mount systemd-unit [--install] [--name name] [mount flags] <mountpoint>",
		"--supervise-foreground",
		"--no-supervise",
		"--health-interval DURATION",
		"drive9 mount vault [flags] <mountpoint>",
		"--pack-path PATH",
		"drive9 update [--check] [--force] [--base-url URL]",
		"less -R -S",
	} {
		if !strings.Contains(stdout, want) {
			t.Fatalf("stdout = %q, want it to contain %q", stdout, want)
		}
	}
	if strings.Contains(stdout, "\x1b[") {
		t.Fatalf("stdout contains ANSI escapes despite --color=never: %q", stdout)
	}
}

func TestDispatchHelpCommandUsage(t *testing.T) {
	origExit := exitFunc
	origStdout := os.Stdout
	origStderr := os.Stderr
	origStop := cpuProfileStop
	t.Cleanup(func() {
		exitFunc = origExit
		os.Stdout = origStdout
		os.Stderr = origStderr
		cpuProfileStop = origStop
	})
	cpuProfileStop = func() {}

	var exitCodes []int
	exitFunc = func(code int) { exitCodes = append(exitCodes, code) }

	stdoutR, stdoutW, err := os.Pipe()
	if err != nil {
		t.Fatalf("stdout pipe: %v", err)
	}
	stderrR, stderrW, err := os.Pipe()
	if err != nil {
		t.Fatalf("stderr pipe: %v", err)
	}
	os.Stdout = stdoutW
	os.Stderr = stderrW

	stdoutDone := make(chan string, 1)
	stderrDone := make(chan string, 1)
	go func() {
		var buf bytes.Buffer
		_, _ = io.Copy(&buf, stdoutR)
		stdoutDone <- buf.String()
	}()
	go func() {
		var buf bytes.Buffer
		_, _ = io.Copy(&buf, stderrR)
		stderrDone <- buf.String()
	}()

	dispatch("help", []string{"--help"})

	_ = stdoutW.Close()
	_ = stderrW.Close()
	stdout := <-stdoutDone
	stderr := <-stderrDone

	if len(exitCodes) != 1 || exitCodes[0] != 0 {
		t.Fatalf("exit codes = %v, want [0]", exitCodes)
	}
	if !strings.HasPrefix(stdout, "usage: drive9 help") {
		t.Fatalf("stdout = %q, want help usage", stdout)
	}
	if stderr != "" {
		t.Fatalf("stderr = %q, want empty stderr", stderr)
	}
}

func TestDispatchHelpCommandPlainShowsClassicUsage(t *testing.T) {
	stdout, stderr, exitCodes := captureDispatchOutput(t, "help", []string{"--plain"})

	if len(exitCodes) != 1 || exitCodes[0] != 0 {
		t.Fatalf("exit codes = %v, want [0]", exitCodes)
	}
	if stdout != "" {
		t.Fatalf("stdout = %q, want empty stdout", stdout)
	}
	for _, want := range []string{
		"usage: drive9 <command> [arguments]",
		"help [--plain] [--no-pager] [--color=auto|always|never]",
		"--sandbox PROVIDER",
		"--deps ID",
		"-h, -help, --help",
	} {
		if !strings.Contains(stderr, want) {
			t.Fatalf("stderr = %q, want it to contain %q", stderr, want)
		}
	}
}

func TestDispatchHelpCommandUnknownOptionFails(t *testing.T) {
	stdout, stderr, exitCodes := captureDispatchOutput(t, "help", []string{"--bogus"})

	if len(exitCodes) != 1 || exitCodes[0] != 1 {
		t.Fatalf("exit codes = %v, want [1]", exitCodes)
	}
	if stdout != "" {
		t.Fatalf("stdout = %q, want empty stdout", stdout)
	}
	for _, want := range []string{
		`help: unknown help option "--bogus"`,
		"usage: drive9 help [--plain] [--no-pager] [--color=auto|always|never]",
	} {
		if !strings.Contains(stderr, want) {
			t.Fatalf("stderr = %q, want it to contain %q", stderr, want)
		}
	}
}

func TestRenderDrive9VisualHelpColor(t *testing.T) {
	out := renderDrive9VisualHelp(true)
	if !strings.Contains(out, "\x1b[") {
		t.Fatalf("renderDrive9VisualHelp(true) missing ANSI color escapes")
	}
	for _, want := range []string{"drive9", "create", "fs", "git", "--direct-mount-strict", "less", "-R", "-S"} {
		if !strings.Contains(out, want) {
			t.Fatalf("rendered help missing %q:\n%s", want, out)
		}
	}
}

func TestRenderDrive9VisualHelpDocumentsLLMZeroAndOmissionSemantics(t *testing.T) {
	out := renderDrive9VisualHelp(false)
	for _, want := range []string{
		"media LLM extract files; non-negative; 0 means unlimited;",
		"omit to keep current; requires media extract config",
		"video LLM extract files; non-negative; 0 means unlimited;",
		"omit to keep current; requires video extract config",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("rendered help missing %q:\n%s", want, out)
		}
	}
}

// The --legacy-interruptible-mutations contract covers synchronous data
// commits (write/flush/fsync/release) in addition to namespace mutations;
// the rendered help must say so, and must not regress to the stale
// mutations-only wording.
func TestRenderDrive9VisualHelpDocumentsInterruptibleCommitScope(t *testing.T) {
	out := renderDrive9VisualHelp(false)
	if !strings.Contains(out, "--legacy-interruptible-mutations") {
		t.Fatalf("rendered help missing --legacy-interruptible-mutations:\n%s", out)
	}
	if !strings.Contains(out, "synchronous write/flush/fsync/release data commits") {
		t.Fatalf("rendered help must document that interruptible mode covers synchronous data commits:\n%s", out)
	}
	if strings.Contains(out, "namespace-mutation commits") {
		t.Fatalf("rendered help still uses the stale mutations-only wording:\n%s", out)
	}
}

func TestIsPagerClosedPipe(t *testing.T) {
	for _, err := range []error{
		io.ErrClosedPipe,
		&os.PathError{Op: "write", Path: "less", Err: syscall.EPIPE},
	} {
		if !isPagerClosedPipe(err) {
			t.Fatalf("isPagerClosedPipe(%v) = false, want true", err)
		}
	}
}

func captureDispatchOutput(t *testing.T, cmd string, args []string) (string, string, []int) {
	t.Helper()

	origExit := exitFunc
	origStdout := os.Stdout
	origStderr := os.Stderr
	origStop := cpuProfileStop
	t.Cleanup(func() {
		exitFunc = origExit
		os.Stdout = origStdout
		os.Stderr = origStderr
		cpuProfileStop = origStop
	})
	cpuProfileStop = func() {}

	var exitCodes []int
	exitFunc = func(code int) { exitCodes = append(exitCodes, code) }

	stdoutR, stdoutW, err := os.Pipe()
	if err != nil {
		t.Fatalf("stdout pipe: %v", err)
	}
	stderrR, stderrW, err := os.Pipe()
	if err != nil {
		t.Fatalf("stderr pipe: %v", err)
	}
	os.Stdout = stdoutW
	os.Stderr = stderrW

	stdoutDone := make(chan string, 1)
	stderrDone := make(chan string, 1)
	go func() {
		var buf bytes.Buffer
		_, _ = io.Copy(&buf, stdoutR)
		stdoutDone <- buf.String()
	}()
	go func() {
		var buf bytes.Buffer
		_, _ = io.Copy(&buf, stderrR)
		stderrDone <- buf.String()
	}()

	dispatch(cmd, args)

	_ = stdoutW.Close()
	_ = stderrW.Close()
	return <-stdoutDone, <-stderrDone, exitCodes
}

func TestLayerListReportsEmbeddedServerUnsupported(t *testing.T) {
	// The CLI resolves its server and credentials once per invocation.
	if os.Getenv("GO_WANT_LAYER_LIST_HELPER") == "1" {
		dispatch("fs", []string{"layer", "ls"})
		return
	}

	embedded := server.New(nil)
	t.Cleanup(embedded.Close)
	endpoint := httptest.NewServer(embedded)
	t.Cleanup(endpoint.Close)

	home := t.TempDir()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestLayerListReportsEmbeddedServerUnsupported$")
	cmd.Env = []string{
		"GO_WANT_LAYER_LIST_HELPER=1",
		"HOME=" + home,
		"USERPROFILE=" + home,
		"DRIVE9_SERVER=" + endpoint.URL,
		"DRIVE9_API_KEY=test-key",
	}
	_, err := cmd.Output()
	exit, ok := err.(*exec.ExitError)
	if !ok || exit.ExitCode() != 1 {
		t.Fatalf("fs layer ls returned %v, want exit status 1", err)
	}
	if !strings.Contains(string(exit.Stderr), "TiDB server runtime") {
		t.Fatalf("fs layer ls stderr = %q, want TiDB server requirement", exit.Stderr)
	}
}

func TestPublishedFSBindingCommands(t *testing.T) {
	for _, op := range []string{"bind", "binding", "unbind"} {
		t.Run(op, func(t *testing.T) {
			_, stderr, codes := captureDispatchOutput(t, "mount", []string{op, "--help"})
			if op == "binding" {
				if len(codes) == 0 || strings.Contains(stderr, "usage: drive9 mount binding") {
					t.Errorf("retired mount binding still accepted: %q", stderr)
				}
			} else if len(codes) != 0 || !strings.Contains(stderr, "usage: drive9 mount "+op+" --mount") {
				t.Errorf("mount %s help: exits %v, stderr %q", op, codes, stderr)
			}
			_, stderr, codes = captureDispatchOutput(t, "fs", []string{op, "--help"})
			if len(codes) != 1 || codes[0] != 2 || !strings.Contains(stderr, "drive9 fs: unknown command") {
				t.Errorf("fs %s: exits %v, stderr %q", op, codes, stderr)
			}
		})
	}
}

func TestDispatchSubcommandHelpShowsUsageWithoutFatalPrefix(t *testing.T) {
	for _, tc := range []struct {
		name      string
		cmd       string
		args      []string
		firstLine string
	}{
		{
			name:      "ctx",
			cmd:       "ctx",
			args:      []string{"--help"},
			firstLine: "usage: drive9 ctx <show|add|import|fork|ls|use|rm>",
		},
		{
			name:      "ctx rm",
			cmd:       "ctx",
			args:      []string{"rm", "--help"},
			firstLine: "usage: drive9 ctx rm <name>",
		},
		{
			name:      "journal",
			cmd:       "journal",
			args:      []string{"--help"},
			firstLine: "usage: drive9 journal <new|append|cat|find|verify>",
		},
		{
			name:      "vault",
			cmd:       "vault",
			args:      []string{"--help"},
			firstLine: "usage drive9 vault <set|get|put|with|ls|rm|grant|revoke|audit>",
		},
		{
			name:      "region",
			cmd:       "region",
			args:      []string{"--help"},
			firstLine: "usage: drive9 region <list|ls>",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("HOME", t.TempDir())

			origExit := exitFunc
			origStdout := os.Stdout
			origStderr := os.Stderr
			origStop := cpuProfileStop
			t.Cleanup(func() {
				exitFunc = origExit
				os.Stdout = origStdout
				os.Stderr = origStderr
				cpuProfileStop = origStop
			})
			cpuProfileStop = func() {}

			var exitCodes []int
			exitFunc = func(code int) { exitCodes = append(exitCodes, code) }

			stdoutR, stdoutW, err := os.Pipe()
			if err != nil {
				t.Fatalf("stdout pipe: %v", err)
			}
			stderrR, stderrW, err := os.Pipe()
			if err != nil {
				t.Fatalf("stderr pipe: %v", err)
			}
			os.Stdout = stdoutW
			os.Stderr = stderrW

			stdoutDone := make(chan string, 1)
			stderrDone := make(chan string, 1)
			go func() {
				var buf bytes.Buffer
				_, _ = io.Copy(&buf, stdoutR)
				stdoutDone <- buf.String()
			}()
			go func() {
				var buf bytes.Buffer
				_, _ = io.Copy(&buf, stderrR)
				stderrDone <- buf.String()
			}()

			dispatch(tc.cmd, tc.args)

			_ = stdoutW.Close()
			_ = stderrW.Close()
			stdout := <-stdoutDone
			stderr := <-stderrDone

			if len(exitCodes) != 0 {
				t.Errorf("exit codes = %v, want no fatal/usage exit", exitCodes)
			}
			if !strings.HasPrefix(stdout, tc.firstLine) {
				t.Errorf("stdout = %q, want first line %q", stdout, tc.firstLine)
			}
			if stderr != "" {
				t.Errorf("stderr = %q, want empty stderr for explicit help", stderr)
			}
		})
	}
}

// V2b: `drive9 vault <sub>` MUST route to the vault handler with args forwarded
// verbatim (no shell parsing, no arg mangling). This is the positive half of
// the hard-cut contract: the new verb name is live.
func TestDispatchVaultVerbReachesHandler(t *testing.T) {
	origHandler := vaultHandler
	origExit := exitFunc
	t.Cleanup(func() {
		vaultHandler = origHandler
		exitFunc = origExit
	})
	exitFunc = func(int) {} // swallow any fatal/usage exit

	var gotArgs []string
	called := false
	vaultHandler = func(args []string) error {
		called = true
		gotArgs = args
		return nil
	}

	dispatch("vault", []string{"ls", "--json"})

	if !called {
		t.Fatal("vault handler was not invoked for `drive9 vault ...`")
	}
	want := []string{"ls", "--json"}
	if len(gotArgs) != len(want) {
		t.Fatalf("args = %v, want %v", gotArgs, want)
	}
	for i := range want {
		if gotArgs[i] != want[i] {
			t.Fatalf("args[%d] = %q, want %q", i, gotArgs[i], want[i])
		}
	}
}

func TestDispatchTokenVerbReachesHandler(t *testing.T) {
	origHandler := tokenHandler
	origExit := exitFunc
	t.Cleanup(func() {
		tokenHandler = origHandler
		exitFunc = origExit
	})
	exitFunc = func(int) {}

	var gotArgs []string
	called := false
	tokenHandler = func(args []string) error {
		called = true
		gotArgs = args
		return nil
	}

	dispatch("token", []string{"issue", "--subject", "vm0"})

	if !called {
		t.Fatal("token handler was not invoked for `drive9 token ...`")
	}
	want := []string{"issue", "--subject", "vm0"}
	if len(gotArgs) != len(want) {
		t.Fatalf("args = %v, want %v", gotArgs, want)
	}
	for i := range want {
		if gotArgs[i] != want[i] {
			t.Fatalf("args[%d] = %q, want %q", i, gotArgs[i], want[i])
		}
	}
}

func TestDispatchDeleteVerbReachesHandler(t *testing.T) {
	origHandler := deleteHandler
	origExit := exitFunc
	t.Cleanup(func() {
		deleteHandler = origHandler
		exitFunc = origExit
	})
	exitFunc = func(int) {}

	var gotArgs []string
	called := false
	deleteHandler = func(args []string) error {
		called = true
		gotArgs = args
		return nil
	}

	dispatch("delete", []string{"--json"})

	if !called {
		t.Fatal("delete handler was not invoked for `drive9 delete ...`")
	}
	want := []string{"--json"}
	if len(gotArgs) != len(want) {
		t.Fatalf("args = %v, want %v", gotArgs, want)
	}
	for i := range want {
		if gotArgs[i] != want[i] {
			t.Fatalf("args[%d] = %q, want %q", i, gotArgs[i], want[i])
		}
	}
}

func TestDispatchAdminVerbReachesHandler(t *testing.T) {
	origHandler := adminHandler
	origExit := exitFunc
	t.Cleanup(func() {
		adminHandler = origHandler
		exitFunc = origExit
	})
	exitFunc = func(int) {}

	var gotArgs []string
	called := false
	adminHandler = func(args []string) error {
		called = true
		gotArgs = args
		return nil
	}

	dispatch("admin", []string{"tenant", "set-quota", "--json"})

	if !called {
		t.Fatal("admin handler was not invoked for `drive9 admin ...`")
	}
	want := []string{"tenant", "set-quota", "--json"}
	if len(gotArgs) != len(want) {
		t.Fatalf("args = %v, want %v", gotArgs, want)
	}
	for i := range want {
		if gotArgs[i] != want[i] {
			t.Fatalf("args[%d] = %q, want %q", i, gotArgs[i], want[i])
		}
	}
}

func TestDispatchQuotaVerbIsRejected(t *testing.T) {
	origHandler := adminHandler
	origExit := exitFunc
	origStderr := os.Stderr
	origStop := cpuProfileStop
	t.Cleanup(func() {
		adminHandler = origHandler
		exitFunc = origExit
		os.Stderr = origStderr
		cpuProfileStop = origStop
	})
	cpuProfileStop = func() {}

	handlerCalled := false
	adminHandler = func(args []string) error {
		handlerCalled = true
		return nil
	}
	var exitCodes []int
	exitFunc = func(code int) { exitCodes = append(exitCodes, code) }

	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	os.Stderr = w
	done := make(chan string, 1)
	go func() {
		var buf bytes.Buffer
		_, _ = io.Copy(&buf, r)
		done <- buf.String()
	}()

	dispatch("quota", []string{"get"})

	_ = w.Close()
	stderr := <-done
	if handlerCalled {
		t.Fatal("admin handler was invoked for old top-level `drive9 quota ...` command")
	}
	if !strings.Contains(stderr, `drive9: unknown command "quota"`) {
		t.Fatalf("stderr = %q, want it to contain `drive9: unknown command \"quota\"`", stderr)
	}
	found2 := false
	for _, c := range exitCodes {
		if c == 2 {
			found2 = true
			break
		}
	}
	if !found2 {
		t.Fatalf("exit codes = %v, want exit(2) from usage() after unknown command", exitCodes)
	}
}

func TestDispatchRegionVerbReachesHandler(t *testing.T) {
	origHandler := regionHandler
	origExit := exitFunc
	t.Cleanup(func() {
		regionHandler = origHandler
		exitFunc = origExit
	})
	exitFunc = func(int) {}

	var gotArgs []string
	called := false
	regionHandler = func(args []string) error {
		called = true
		gotArgs = args
		return nil
	}

	dispatch("region", []string{"list", "--json"})

	if !called {
		t.Fatal("region handler was not invoked for `drive9 region ...`")
	}
	want := []string{"list", "--json"}
	if len(gotArgs) != len(want) {
		t.Fatalf("args = %v, want %v", gotArgs, want)
	}
	for i := range want {
		if gotArgs[i] != want[i] {
			t.Fatalf("args[%d] = %q, want %q", i, gotArgs[i], want[i])
		}
	}
}

func TestDispatchDoctorVerbReachesHandler(t *testing.T) {
	origHandler := doctorHandler
	origExit := exitFunc
	t.Cleanup(func() {
		doctorHandler = origHandler
		exitFunc = origExit
	})
	exitFunc = func(int) {}

	var gotArgs []string
	called := false
	doctorHandler = func(args []string) error {
		called = true
		gotArgs = args
		return nil
	}

	dispatch("doctor", []string{"fuse", "--mountpoint", "/mnt/drive9"})

	if !called {
		t.Fatal("doctor handler was not invoked for `drive9 doctor ...`")
	}
	want := []string{"fuse", "--mountpoint", "/mnt/drive9"}
	if len(gotArgs) != len(want) {
		t.Fatalf("args = %v, want %v", gotArgs, want)
	}
	for i := range want {
		if gotArgs[i] != want[i] {
			t.Fatalf("args[%d] = %q, want %q", i, gotArgs[i], want[i])
		}
	}
}

func TestDispatchUpdateVerbReachesHandler(t *testing.T) {
	origHandler := updateHandler
	origExit := exitFunc
	t.Cleanup(func() {
		updateHandler = origHandler
		exitFunc = origExit
	})
	exitFunc = func(int) {}

	var gotArgs []string
	called := false
	updateHandler = func(args []string) error {
		called = true
		gotArgs = args
		return nil
	}

	dispatch("update", []string{"--check"})

	if !called {
		t.Fatal("update handler was not invoked for `drive9 update ...`")
	}
	want := []string{"--check"}
	if len(gotArgs) != len(want) {
		t.Fatalf("args = %v, want %v", gotArgs, want)
	}
	for i := range want {
		if gotArgs[i] != want[i] {
			t.Fatalf("args[%d] = %q, want %q", i, gotArgs[i], want[i])
		}
	}
}

func TestDispatchJournalVerbReachesHandler(t *testing.T) {
	origHandler := journalHandler
	origExit := exitFunc
	t.Cleanup(func() {
		journalHandler = origHandler
		exitFunc = origExit
	})
	exitFunc = func(int) {}

	var gotArgs []string
	called := false
	journalHandler = func(args []string) error {
		called = true
		gotArgs = args
		return nil
	}

	dispatch("journal", []string{"find", "-t", "tool.call.completed"})

	if !called {
		t.Fatal("journal handler was not invoked for `drive9 journal ...`")
	}
	want := []string{"find", "-t", "tool.call.completed"}
	if len(gotArgs) != len(want) {
		t.Fatalf("args = %v, want %v", gotArgs, want)
	}
	for i := range want {
		if gotArgs[i] != want[i] {
			t.Fatalf("args[%d] = %q, want %q", i, gotArgs[i], want[i])
		}
	}
}

func TestDispatchGitVerbReachesHandler(t *testing.T) {
	origHandler := gitHandler
	origExit := exitFunc
	t.Cleanup(func() {
		gitHandler = origHandler
		exitFunc = origExit
	})
	exitFunc = func(int) {}

	var gotArgs []string
	called := false
	gitHandler = func(args []string) error {
		called = true
		gotArgs = args
		return nil
	}

	dispatch("git", []string{"clone", "--fast", "https://github.com/mem9-ai/drive9", "/mnt/drive9/repo"})

	if !called {
		t.Fatal("git handler was not invoked for `drive9 git ...`")
	}
	want := []string{"clone", "--fast", "https://github.com/mem9-ai/drive9", "/mnt/drive9/repo"}
	if len(gotArgs) != len(want) {
		t.Fatalf("args = %v, want %v", gotArgs, want)
	}
	for i := range want {
		if gotArgs[i] != want[i] {
			t.Fatalf("args[%d] = %q, want %q", i, gotArgs[i], want[i])
		}
	}
}

func TestDispatchPackVerbReachesHandler(t *testing.T) {
	origHandler := packHandler
	origExit := exitFunc
	t.Cleanup(func() {
		packHandler = origHandler
		exitFunc = origExit
	})
	exitFunc = func(int) {}

	var gotArgs []string
	called := false
	packHandler = func(args []string) error {
		called = true
		gotArgs = args
		return nil
	}

	dispatch("pack", []string{":/packs/archive.tar.gz", ".git"})

	if !called {
		t.Fatal("pack handler was not invoked for `drive9 pack ...`")
	}
	want := []string{":/packs/archive.tar.gz", ".git"}
	if len(gotArgs) != len(want) {
		t.Fatalf("args = %v, want %v", gotArgs, want)
	}
	for i := range want {
		if gotArgs[i] != want[i] {
			t.Fatalf("args[%d] = %q, want %q", i, gotArgs[i], want[i])
		}
	}
}

func TestDispatchUnpackVerbReachesHandler(t *testing.T) {
	origHandler := unpackHandler
	origExit := exitFunc
	t.Cleanup(func() {
		unpackHandler = origHandler
		exitFunc = origExit
	})
	exitFunc = func(int) {}

	var gotArgs []string
	called := false
	unpackHandler = func(args []string) error {
		called = true
		gotArgs = args
		return nil
	}

	dispatch("unpack", []string{":/packs/archive.tar.gz", "--local-root", "/tmp/drive9-local"})

	if !called {
		t.Fatal("unpack handler was not invoked for `drive9 unpack ...`")
	}
	want := []string{":/packs/archive.tar.gz", "--local-root", "/tmp/drive9-local"}
	if len(gotArgs) != len(want) {
		t.Fatalf("args = %v, want %v", gotArgs, want)
	}
	for i := range want {
		if gotArgs[i] != want[i] {
			t.Fatalf("args[%d] = %q, want %q", i, gotArgs[i], want[i])
		}
	}
}

func TestDispatchProfileVerbReachesHandler(t *testing.T) {
	origHandler := profileHandler
	origExit := exitFunc
	t.Cleanup(func() {
		profileHandler = origHandler
		exitFunc = origExit
	})
	exitFunc = func(int) {}

	var gotArgs []string
	called := false
	profileHandler = func(args []string) error {
		called = true
		gotArgs = args
		return nil
	}

	dispatch("profile", []string{"show", "coding-agent"})

	if !called {
		t.Fatal("profile handler was not invoked for `drive9 profile ...`")
	}
	want := []string{"show", "coding-agent"}
	if len(gotArgs) != len(want) {
		t.Fatalf("args = %v, want %v", gotArgs, want)
	}
	for i := range want {
		if gotArgs[i] != want[i] {
			t.Fatalf("args[%d] = %q, want %q", i, gotArgs[i], want[i])
		}
	}
}

func TestDispatchExecKeepsDiagnostics(t *testing.T) {
	if os.Getenv("GO_WANT_EXEC_DIAGNOSTIC_HELPER") == "1" {
		dispatch("exec", []string{"-w", "/", "--sandbox", "agentcore", "--deps", "tools-v1", "--", "tmux", "-V"})
		return
	}
	for _, tc := range []struct {
		name, code, message string
		status, exit        int
		want                []string
	}{
		{"manifest", "start_failed", `MANIFEST line 3: source not found "bin/usage quota"`, 200, 1, []string{"MANIFEST line 3", "bin/usage quota", "rex_12345678"}},
		{"after entrypoint", "start_failed", "setup failed", 200, 1, []string{"setup failed (rex_12345678)"}},
		{"same suffix", "start_failed", "setup failed (rex_12345678)", 200, 1, []string{"setup failed (rex_12345678)"}},
		{"different suffix", "start_failed", "setup failed (rex_other000)", 200, 1, []string{"setup failed (rex_other000) (rex_12345678)"}},
		{"without ID", "start_failed", "setup failed", 200, 1, []string{"exec: setup failed\n"}},
		{"unknown", "outcome_unknown", "cleanup failed for usage quota", 200, 255, []string{"Check the workspace", "cleanup failed for usage quota", "rex_12345678"}},
		{"quota", "", "tenant usage quota exceeded", 402, 1, []string{"Switch to TiDBCloud Mode"}},
		{"other refusal", "invalid_request", "invalid path: usage quota", 400, 1, []string{"invalid path: usage quota"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.status != 200 {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(tc.status)
					_ = json.NewEncoder(w).Encode(map[string]string{"code": tc.code, "error": tc.message})
					return
				}
				w.Header().Set("Content-Type", "application/x-ndjson")
				enc := json.NewEncoder(w)
				if tc.name == "after entrypoint" {
					_ = enc.Encode(map[string]string{"type": "started", "execution_id": "rex_12345678"})
				}
				frame := map[string]string{"type": "error", "error_code": tc.code, "message": tc.message}
				if tc.name != "without ID" {
					frame["execution_id"] = "rex_12345678"
				}
				_ = enc.Encode(frame)
			}))
			defer endpoint.Close()
			home := t.TempDir()
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestDispatchExecKeepsDiagnostics$")
			cmd.Env = []string{
				"GO_WANT_EXEC_DIAGNOSTIC_HELPER=1", "HOME=" + home, "USERPROFILE=" + home,
				"DRIVE9_SERVER=" + endpoint.URL, "DRIVE9_API_KEY=test-key",
			}
			_, err := cmd.Output()
			exit, ok := err.(*exec.ExitError)
			if !ok || exit.ExitCode() != tc.exit {
				t.Fatalf("exec returned %v, want exit status %d", err, tc.exit)
			}
			if strings.Count(string(exit.Stderr), "rex_12345678") > 1 {
				t.Fatalf("duplicate ID: %q", exit.Stderr)
			}
			for _, want := range tc.want {
				if !strings.Contains(string(exit.Stderr), want) {
					t.Fatalf("exec stderr = %q, want %q", exit.Stderr, want)
				}
			}
		})
	}
}

func TestDispatchExecVerbReachesHandler(t *testing.T) {
	origHandler := execHandler
	origExit := exitFunc
	t.Cleanup(func() {
		execHandler = origHandler
		exitFunc = origExit
	})
	exitFunc = func(int) {}

	var gotArgs []string
	execHandler = func(args []string) error {
		gotArgs = append([]string(nil), args...)
		return nil
	}
	want := []string{"--workspace", ":/repo", "--", "go", "test", "./..."}
	dispatch("exec", want)
	if len(gotArgs) != len(want) {
		t.Fatalf("args = %v, want %v", gotArgs, want)
	}
	for index := range want {
		if gotArgs[index] != want[index] {
			t.Fatalf("args[%d] = %q, want %q", index, gotArgs[index], want[index])
		}
	}
}

// V2b hard-cut (G-V2b-1 / G-V2b-3): `drive9 secret <sub>` MUST NOT reach the
// vault handler and MUST NOT get a bespoke rename hint — it falls into the
// generic `unknown command` path shared with any typo. This pins the "no
// silent alias, no deferred-MUST deadline" policy: the old verb is simply
// not a command anymore.
func TestDispatchSecretVerbIsRejected(t *testing.T) {
	origHandler := vaultHandler
	origExit := exitFunc
	origStderr := os.Stderr
	origStop := cpuProfileStop
	t.Cleanup(func() {
		vaultHandler = origHandler
		exitFunc = origExit
		os.Stderr = origStderr
		cpuProfileStop = origStop
	})

	cpuProfileStop = func() {}

	handlerCalled := false
	vaultHandler = func(args []string) error {
		handlerCalled = true
		return nil
	}

	var exitCodes []int
	exitFunc = func(code int) { exitCodes = append(exitCodes, code) }

	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	os.Stderr = w
	done := make(chan string, 1)
	go func() {
		var buf bytes.Buffer
		_, _ = io.Copy(&buf, r)
		done <- buf.String()
	}()

	dispatch("secret", []string{"ls"})

	_ = w.Close()
	stderr := <-done

	if handlerCalled {
		t.Fatal("vault handler was invoked for `drive9 secret ...` — hard-cut violated (G-V2b-1)")
	}
	if !strings.Contains(stderr, `drive9: unknown command "secret"`) {
		t.Fatalf("stderr = %q, want it to contain `drive9: unknown command \"secret\"`", stderr)
	}
	// No bespoke rename hint allowed (G-V2b-3): `secret` must look like any
	// other typo, not like a grandfathered-in deprecated verb.
	lowered := strings.ToLower(stderr)
	for _, banned := range []string{"rename", "renamed", "alias", "legacy", "deprecated", "use `vault`", "use vault"} {
		if strings.Contains(lowered, strings.ToLower(banned)) {
			t.Fatalf("stderr contains bespoke rename hint %q — G-V2b-3 forbids alias-style fallback: %q", banned, stderr)
		}
	}
	// usage() exits with code 2; default branch prints the unknown-command
	// line and then calls usage(). The exact exit sequence is: one call from
	// usage() itself. We assert exit code 2 appeared.
	found2 := false
	for _, c := range exitCodes {
		if c == 2 {
			found2 = true
			break
		}
	}
	if !found2 {
		t.Fatalf("exit codes = %v, want exit(2) from usage() after unknown command", exitCodes)
	}
}

// V2b hard-cut is a pure removal: the generic `unknown command` path MUST
// treat `secret` and any other unknown string (like `xyz`) with the same
// framing. If the two diverge, it means someone smuggled a rename-aware
// branch back in.
func TestDispatchSecretVerbSameAsOtherUnknown(t *testing.T) {
	origExit := exitFunc
	origStderr := os.Stderr
	origStop := cpuProfileStop
	t.Cleanup(func() {
		exitFunc = origExit
		os.Stderr = origStderr
		cpuProfileStop = origStop
	})
	cpuProfileStop = func() {}
	exitFunc = func(int) {}

	capture := func(verb string) string {
		r, w, err := os.Pipe()
		if err != nil {
			t.Fatalf("os.Pipe: %v", err)
		}
		os.Stderr = w
		done := make(chan string, 1)
		go func() {
			var buf bytes.Buffer
			_, _ = io.Copy(&buf, r)
			done <- buf.String()
		}()
		dispatch(verb, nil)
		_ = w.Close()
		return <-done
	}

	secretOut := capture("secret")
	xyzOut := capture("xyz-typo")

	// Framing must be identical except for the quoted verb name itself. If
	// `secret` had a bespoke branch, its output would have extra text.
	normalized := strings.Replace(secretOut, `"secret"`, `"xyz-typo"`, 1)
	if normalized != xyzOut {
		t.Fatalf("`secret` path diverges from generic unknown-command path.\n  secret (normalized): %q\n  xyz-typo           : %q", normalized, xyzOut)
	}
}

func TestExitWithCodeStopsCPUProfile(t *testing.T) {
	origStop := cpuProfileStop
	origExit := exitFunc
	t.Cleanup(func() {
		cpuProfileStop = origStop
		exitFunc = origExit
	})

	stopped := false
	exitCode := -1
	cpuProfileStop = func() { stopped = true }
	exitFunc = func(code int) { exitCode = code }

	exitWithCode(7)

	if !stopped {
		t.Fatal("expected exitWithCode to stop CPU profiling")
	}
	if exitCode != 7 {
		t.Fatalf("exit code = %d, want 7", exitCode)
	}
}

type silentTestExit struct{ code int }

func (e silentTestExit) Error() string    { return "exit status" }
func (e silentTestExit) ExitCode() int    { return e.code }
func (e silentTestExit) SilentExit() bool { return true }

func TestFatalSilentExitKeepsStderrClean(t *testing.T) {
	origExit := exitFunc
	t.Cleanup(func() { exitFunc = origExit })
	var code int
	exitFunc = func(value int) { code = value }
	originalStderr := os.Stderr
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stderr = writer
	fatal("exec", silentTestExit{code: 9})
	os.Stderr = originalStderr
	_ = writer.Close()
	output, _ := io.ReadAll(reader)
	if code != 9 || len(output) != 0 {
		t.Fatalf("code=%d stderr=%q", code, output)
	}
}

func TestDispatchMCP(t *testing.T) {
	orig := mcpHandler
	t.Cleanup(func() { mcpHandler = orig })

	var gotArgs []string
	called := false
	mcpHandler = func(args []string) error {
		called = true
		gotArgs = append([]string(nil), args...)
		return nil
	}

	dispatch("mcp", []string{"--read-only", "--root", "/workspace"})
	if !called {
		t.Fatal("expected mcpHandler to be called")
	}
	if len(gotArgs) != 3 || gotArgs[0] != "--read-only" || gotArgs[1] != "--root" || gotArgs[2] != "/workspace" {
		t.Fatalf("got args = %v, want [--read-only --root /workspace]", gotArgs)
	}
}

func TestRenderDrive9VisualHelpToolMounts(t *testing.T) {
	out := renderDrive9VisualHelp(false)
	for _, want := range []string{"--published-tools", "--published-tool PATH=LAYER_ID", "layer bind --mount <mountpoint>", "layer binding --mount <mountpoint>", "layer unbind --mount <mountpoint> --expected-layer-id ID"} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q", want)
		}
	}
	if strings.Contains(out, "layer unbind [--if-match") {
		t.Error("retired server binding flag")
	}
}
