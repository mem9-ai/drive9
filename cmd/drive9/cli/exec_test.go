package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/mountstate"
)

type execTestRequest struct {
	Argv      []string          `json:"argv"`
	Cwd       string            `json:"cwd"`
	Env       map[string]string `json:"env"`
	Sandbox   json.RawMessage   `json:"sandbox"`
	Fresh     bool              `json:"fresh"`
	TimeoutMS int64             `json:"timeout_ms"`
	Workspace struct {
		Root     string `json:"root"`
		LayerID  string `json:"layer_id"`
		DepsFSID string `json:"deps_fs_id"`
		ReadOnly bool   `json:"read_only"`
	} `json:"workspace"`
}

// execTestServer answers /v1/runtime/exec with the given frames and records
// the decoded request.
func execTestServer(t *testing.T, frames ...string) (*execTestRequest, *httptest.Server) {
	t.Helper()
	var request execTestRequest
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Names and tag refs resolve to "fsl-<ref>" with ':' and '=' as '-';
		// "missing" is not found.
		if ref, ok := strings.CutPrefix(r.URL.Path, "/v1/layers/"); ok && r.Method == http.MethodGet {
			if ref == "missing" {
				http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
				return
			}
			id := ref
			if !strings.HasPrefix(ref, "fsl") { // a layer ID resolves to itself
				id = "fsl-" + strings.NewReplacer(":", "-", "=", "-").Replace(ref)
			}
			_ = json.NewEncoder(w).Encode(map[string]string{"layer_id": id, "state": "active"})
			return
		}
		request = execTestRequest{}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/x-ndjson")
		for _, frame := range frames {
			_, _ = fmt.Fprintln(w, frame)
		}
	}))
	t.Cleanup(server.Close)
	useExecServer(t, server.URL)
	return &request, server
}

func useExecServer(t *testing.T, url string) {
	t.Helper()
	resetCredentialCacheForTest()
	t.Cleanup(resetCredentialCacheForTest)
	t.Setenv("HOME", t.TempDir())
	t.Setenv(EnvServer, url)
	t.Setenv(EnvAPIKey, "secret")
}

func testExecRuntime(stdout, stderr io.Writer) execRuntime {
	return execRuntime{
		stdout: stdout, stderr: stderr, lookupEnv: os.LookupEnv,
		client: NewFromEnv, execID: &execIDBox{},
	}
}

func runExecForTest(t *testing.T, ctx context.Context, args ...string) (string, string, error) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	err := runExec(ctx, args, testExecRuntime(&stdout, &stderr))
	return stdout.String(), stderr.String(), err
}

const (
	execStarted = `{"type":"started","execution_id":"rex_12345678","cwd":"/workspace","sandbox":"new"}`
	execExit0   = `{"type":"exit","execution_id":"rex_12345678","exit_code":0,"duration_ms":5}`
)

func TestExecStreamsOutputAndPassesExitStatusQuietly(t *testing.T) {
	request, _ := execTestServer(t,
		execStarted,
		`{"type":"stdout","execution_id":"rex_12345678","data_base64":"b3V0"}`,
		`{"type":"heartbeat"}`,
		`{"type":"stderr","execution_id":"rex_12345678","data_base64":"ZXJy"}`,
		`{"type":"exit","execution_id":"rex_12345678","exit_code":9,"duration_ms":5}`,
	)
	stdout, stderr, err := runExecForTest(t, t.Context(), "-w", ":/project", "--layer=fork-1", "-C", "src", "-e", "A=B", "-t", "2m", "--", "sh", "-c", "exit 9")
	if stdout != "out" || stderr != "err" {
		t.Fatalf("stdout/stderr = %q/%q", stdout, stderr)
	}
	var status *execExitError
	if !errors.As(err, &status) || status.ExitCode() != 9 || !status.SilentExit() {
		t.Fatalf("error = %#v", err)
	}
	if strings.Join(request.Argv, " ") != "sh -c exit 9" || request.Workspace.Root != "/project" || request.Workspace.LayerID != "fsl-fork-1" ||
		request.Cwd != "src" || request.Env["A"] != "B" || request.TimeoutMS != 120000 {
		t.Fatalf("request = %#v", request)
	}
}

func TestExecWithoutDashDashAndDefaults(t *testing.T) {
	request, _ := execTestServer(t, execStarted, execExit0)
	if _, _, err := runExecForTest(t, t.Context(), "npm", "test", "--watch=false"); err != nil {
		t.Fatal(err)
	}
	if strings.Join(request.Argv, " ") != "npm test --watch=false" || request.Workspace.Root != "/" || request.Cwd != "" || request.Sandbox != nil {
		t.Fatalf("request = %#v", request)
	}
}

func TestExecSingleShellLineRunsThroughShell(t *testing.T) {
	request, _ := execTestServer(t, execStarted, execExit0)
	if _, _, err := runExecForTest(t, t.Context(), "npm ci && npm test"); err != nil {
		t.Fatal(err)
	}
	if len(request.Argv) != 3 || request.Argv[0] != "/bin/sh" || request.Argv[1] != "-c" || request.Argv[2] != "npm ci && npm test" {
		t.Fatalf("argv = %q", request.Argv)
	}
	request, _ = execTestServer(t, execStarted, execExit0)
	if _, _, err := runExecForTest(t, t.Context(), "make"); err != nil {
		t.Fatal(err)
	}
	if len(request.Argv) != 1 || request.Argv[0] != "make" {
		t.Fatalf("plain single word argv = %q", request.Argv)
	}
}

func TestExecEnvCopiesBareKeysFromLocalEnvironment(t *testing.T) {
	request, _ := execTestServer(t, execStarted, execExit0)
	t.Setenv("DRIVE9_EXEC_TEST_TOKEN", "local-value")
	if _, _, err := runExecForTest(t, t.Context(), "-e", "DRIVE9_EXEC_TEST_TOKEN", "--env", "EMPTY=", "true"); err != nil {
		t.Fatal(err)
	}
	if request.Env["DRIVE9_EXEC_TEST_TOKEN"] != "local-value" || request.Env["EMPTY"] != "" {
		t.Fatalf("env = %#v", request.Env)
	}
	for _, invalid := range [][]string{{"A=1", "A=2"}, {"1BAD=x"}, {"BAD-KEY=x"}, {"DRIVE9_EXEC_TEST_MISSING"}} {
		if _, err := runtimeEnvironment(invalid, os.LookupEnv); err == nil {
			t.Errorf("env %q accepted", invalid)
		}
	}
}

func TestExecVerboseShowsSandbox(t *testing.T) {
	execTestServer(t, `{"type":"started","execution_id":"rex_12345678","cwd":"/workspace/src","sandbox":"warm"}`, execExit0)
	_, stderr, err := runExecForTest(t, t.Context(), "-v", "true")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(stderr, "running in a warm sandbox at /workspace/src (rex_12345678, ready in") || !strings.Contains(stderr, "drive9: exit 0 after") {
		t.Fatalf("stderr = %q", stderr)
	}
}

func TestExecErrorsAreActionable(t *testing.T) {
	for _, tc := range []struct {
		name     string
		handler  http.HandlerFunc
		wantCode int
		want     string
	}{
		{
			name: "outcome unknown",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/x-ndjson")
				_, _ = fmt.Fprintln(w, execStarted)
			},
			wantCode: execExitUnknown, want: "may have finished",
		},
		{
			name: "timeout",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/x-ndjson")
				_, _ = fmt.Fprintln(w, execStarted)
				_, _ = fmt.Fprintln(w, `{"type":"error","execution_id":"rex_12345678","error_code":"timed_out","message":"the command timed out and was stopped"}`)
			},
			wantCode: execExitTimedOut, want: "timed out",
		},
		{
			name: "busy",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Retry-After", "5")
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = w.Write([]byte(`{"error":"too many commands are already running for this workspace owner (limit 4); try again shortly","code":"busy"}`))
			},
			wantCode: 1, want: "retry in 5s",
		},
		{
			name:     "not enabled",
			handler:  http.NotFound,
			wantCode: 0, want: "remote exec is not enabled on this server",
		},
		{
			name: "rejected request",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":"relative cwd must stay inside the workspace","code":"invalid_request"}`))
			},
			wantCode: 0, want: "relative cwd must stay inside the workspace",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(tc.handler)
			defer server.Close()
			useExecServer(t, server.URL)
			_, _, err := runExecForTest(t, t.Context(), "true")
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want %q", err, tc.want)
			}
			if tc.wantCode != 0 {
				var coded interface{ ExitCode() int }
				if !errors.As(err, &coded) || coded.ExitCode() != tc.wantCode {
					t.Fatalf("exit code for %v, want %d", err, tc.wantCode)
				}
			}
		})
	}
}

func TestExecCancellationErrorStatus(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		code int
	}{
		{"before execution", context.Canceled, execExitCanceled},
		{"wrapped before execution", fmt.Errorf("prepare: %w", context.Canceled), execExitCanceled},
		{"unknown after dispatch", &client.RuntimeOutcomeUnknownError{ExecutionID: "rex_12345678", Cause: context.Canceled}, execExitUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := execError(tc.err, "")
			var coded interface{ ExitCode() int }
			if !errors.As(err, &coded) || coded.ExitCode() != tc.code {
				t.Fatalf("error = %v, want status %d", err, tc.code)
			}
		})
	}
}

func TestExecDistinguishesExecutorFailureFromCommandExit(t *testing.T) {
	for _, code := range []string{"engine_error", "memory_limit"} {
		t.Run("before execution "+code, func(t *testing.T) {
			execTestServer(t, fmt.Sprintf(`{"type":"error","execution_id":"rex_12345678","error_code":%q,"message":"input inspection failed"}`, code))
			stdout, stderr, err := runExecForTest(t, t.Context(), "cat", "file")
			var status *execStatusError
			if !errors.As(err, &status) || status.ExitCode() != 125 || !strings.Contains(err.Error(), code) || stdout != "" || stderr != "" {
				t.Fatalf("error=%v stdout=%q stderr=%q", err, stdout, stderr)
			}
		})
	}
	for _, code := range []string{"engine_error", "cpu_limit", "output_limit", "resource_limit"} {
		t.Run(code, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				w.Header().Set("Content-Type", "application/x-ndjson")
				_, _ = fmt.Fprintln(w, execStarted)
				_, _ = fmt.Fprintln(w, `{"type":"stdout","execution_id":"rex_12345678","data_base64":"cGFydGlhbAo="}`)
				_, _ = fmt.Fprintln(w, `{"type":"stderr","execution_id":"rex_12345678","data_base64":"bGltaXQgZXhjZWVkZWQK"}`)
				_ = json.NewEncoder(w).Encode(map[string]string{"type": "error", "execution_id": "rex_12345678", "error_code": code, "message": "execution ended: " + code})
			}))
			t.Cleanup(server.Close)
			useExecServer(t, server.URL)
			stdout, stderr, err := runExecForTest(t, t.Context(), "grep", "-a", "ERROR", "file")
			var status *execStatusError
			if !errors.As(err, &status) || status.ExitCode() != 125 {
				t.Fatalf("error = %v, want executor failure status 125", err)
			}
			if !strings.Contains(err.Error(), code) || !strings.Contains(err.Error(), "rex_12345678") || stdout != "partial\n" || stderr != "limit exceeded\n" || calls.Load() != 1 {
				t.Fatalf("error=%v stdout=%q stderr=%q calls=%d", err, stdout, stderr, calls.Load())
			}
		})
	}
	for _, code := range []int{0, 1, 2, 7, 124, 125, 126, 127, 130, 255} {
		t.Run(fmt.Sprintf("observed command exit %d", code), func(t *testing.T) {
			execTestServer(t, execStarted, fmt.Sprintf(`{"type":"exit","execution_id":"rex_12345678","exit_code":%d,"duration_ms":1}`, code))
			_, _, err := runExecForTest(t, t.Context(), "grep", "-a", "ERROR", "file")
			if code == 0 {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			var status *execExitError
			if !errors.As(err, &status) || status.ExitCode() != code || !status.SilentExit() {
				t.Fatalf("error = %v, want unchanged command status %d", err, code)
			}
		})
	}
}

func TestExecInterruptCancelsRemoteCommand(t *testing.T) {
	stopped := make(chan struct{})
	var once sync.Once
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/runtime/exec":
			w.Header().Set("Content-Type", "application/x-ndjson")
			_, _ = fmt.Fprintln(w, execStarted)
			_, _ = fmt.Fprintln(w, `{"type":"stdout","execution_id":"rex_12345678","data_base64":"cmVhZHk="}`)
			w.(http.Flusher).Flush()
			<-stopped
		case "/v1/runtime/executions/rex_12345678/cancel":
			once.Do(func() { close(stopped) })
			_ = json.NewEncoder(w).Encode(map[string]bool{"canceled": true})
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	useExecServer(t, server.URL)
	stdoutR, stdoutW := io.Pipe()
	ctx, cancel := context.WithCancel(t.Context())
	result := make(chan error, 1)
	go func() {
		result <- runExec(ctx, []string{"sleep", "30"}, testExecRuntime(stdoutW, io.Discard))
		_ = stdoutW.Close()
	}()
	ready := make([]byte, len("ready"))
	if _, err := io.ReadFull(stdoutR, ready); err != nil || string(ready) != "ready" {
		t.Fatalf("ready output/error = %q/%v", ready, err)
	}
	cancel()
	go func() { _, _ = io.Copy(io.Discard, stdoutR) }()
	err := <-result
	var coded interface{ ExitCode() int }
	if err == nil || !strings.Contains(err.Error(), "canceled") || !errors.As(err, &coded) || coded.ExitCode() != execExitCanceled {
		t.Fatalf("error = %v", err)
	}
}

func TestExecUsageErrors(t *testing.T) {
	if _, _, err := runExecForTest(t, t.Context()); err == nil || !strings.Contains(err.Error(), "missing command") || !strings.Contains(err.Error(), "drive9 exec --help") {
		t.Fatalf("missing command error = %v", err)
	}
	var help *execExitError
	if _, _, err := runExecForTest(t, t.Context(), "--help"); !errors.As(err, &help) || help.ExitCode() != 0 {
		t.Fatalf("help error = %v", err)
	}
	for _, args := range [][]string{
		{"--sandbox=", "true"},
		{"--sandbox", "--deps", "A", "true"},
		{"--sandbox", " ", "true"},
		{"--sandbox", "agentcore", "--sandbox", "agentcore", "true"},
		{"--persistence=full_root", "true"},
		{"--cpu-millis=1000", "true"},
		{"-w", "../escape", "true"},
	} {
		if _, _, err := runExecForTest(t, t.Context(), args...); err == nil {
			t.Errorf("%q accepted", args)
		}
	}
}

const execDepsID = "tenant-A"

func TestExecDeps(t *testing.T) {
	for _, args := range [][]string{
		{"--deps="}, {"--deps", " "}, {"--deps", " tenant-A"},
		{"--deps", "-deps"}, {"--deps", "--help"}, {"--deps", "a.b"}, {"--deps", strings.Repeat("a", 65)},
		{"--deps", execDepsID, "--deps", execDepsID},
	} {
		if _, err := parseExecArgs(append(args, "true")); err == nil {
			t.Errorf("accepted %q", args)
		}
	}
	if err := runExec(t.Context(), []string{"--layer", "feature", "--deps", execDepsID, "true"}, execRuntime{}); err == nil || !strings.Contains(err.Error(), "--deps") {
		t.Fatalf("explicit layer conflict: %v", err)
	}
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		body, err := io.ReadAll(r.Body)
		if err != nil || r.Method != "POST" || r.URL.Path != "/v1/runtime/exec" || string(bytes.TrimSpace(body)) != `{"argv":["jq","--version"],"workspace":{"root":"/repo","deps_fs_id":"tenant-A"}}` {
			t.Errorf("%s %s: %s %v", r.Method, r.URL, body, err)
		}
		http.Error(w, `{"error":"dependency denied"}`, http.StatusForbidden)
	}))
	defer srv.Close()
	useExecServer(t, srv.URL)
	_, _, err := runExecForTest(t, t.Context(), "-w", "repo", "--deps", execDepsID, "--", "jq", "--version")
	if calls.Load() != 1 || err == nil || !strings.Contains(err.Error(), "dependency denied") {
		t.Fatalf("calls=%d err=%v", calls.Load(), err)
	}
}

func TestExecDepsPreservesOptionsAndExit(t *testing.T) {
	req, _ := execTestServer(t, execStarted,
		`{"type":"stdout","execution_id":"rex_12345678","data_base64":"b3V0"}`,
		`{"type":"exit","execution_id":"rex_12345678","exit_code":7,"duration_ms":5}`)
	out, _, err := runExecForTest(t, t.Context(), "--deps", execDepsID, "--fresh", "--read-only", "-C", "src", "-e", "A=B", "-t", "2m", "--", "jq", "--version")
	var status *execExitError
	if !errors.As(err, &status) || status.ExitCode() != 7 || out != "out" {
		t.Fatalf("out=%q err=%v", out, err)
	}
	if !req.Fresh || !req.Workspace.ReadOnly || req.Workspace.DepsFSID != execDepsID || req.Cwd != "src" || req.Env["A"] != "B" || req.TimeoutMS != 120000 {
		t.Fatalf("request=%+v", req)
	}
}

func TestExecSandboxProvider(t *testing.T) {
	for _, tc := range []struct{ provider, deps string }{{"agentcore", ""}, {"daytona", ""}, {"agentcore", execDepsID}} {
		deps := tc.deps
		args := []string{"--sandbox", tc.provider}
		if deps != "" {
			args = append(args, "--deps", deps)
		}
		req, _ := execTestServer(t, execStarted, execExit0)
		if _, _, err := runExecForTest(t, t.Context(), append(args, "--", "tmux", "-V")...); err != nil {
			t.Fatal(err)
		}
		if string(req.Sandbox) != strconv.Quote(tc.provider) || req.Workspace.DepsFSID != deps || strings.Join(req.Argv, " ") != "tmux -V" {
			t.Errorf("deps=%q request=%+v", deps, req)
		}
	}
}

func TestExecStartErrorPreservesManifestLine(t *testing.T) {
	const message = `MANIFEST line 3: source not found "bin/tmux"`
	execTestServer(t, `{"type":"error","execution_id":"rex_12345678","error_code":"start_failed","message":`+strconv.Quote(message)+`}`)
	_, _, err := runExecForTest(t, t.Context(), "--sandbox", "agentcore", "--deps", execDepsID, "--", "tmux", "-V")
	if err == nil || !strings.Contains(err.Error(), message) || !strings.Contains(err.Error(), "line 3") {
		t.Fatalf("error=%v", err)
	}
}

func TestExecDepsUnknownKeepsDiagnostic(t *testing.T) {
	execTestServer(t, `{"type":"error","execution_id":"rex_12345678","error_code":"outcome_unknown","message":"sandbox setup interrupted"}`)
	_, _, err := runExecForTest(t, t.Context(), "--deps", execDepsID, "--", "tmux", "-V")
	var status *execStatusError
	if !errors.As(err, &status) || status.ExitCode() != execExitUnknown || !strings.Contains(err.Error(), "sandbox setup interrupted (rex_12345678)") {
		t.Fatalf("error=%v", err)
	}
}

func TestExecDepsEntrypointStarted(t *testing.T) {
	for _, code := range []string{"start_failed", "outcome_unknown"} {
		execTestServer(t, execStarted, fmt.Sprintf(`{"type":"error","execution_id":"rex_12345678","error_code":%q,"message":"setup failed"}`, code))
		_, _, err := runExecForTest(t, t.Context(), "--sandbox", "agentcore", "--deps", execDepsID, "--", "true")
		var start *client.RuntimeStartError
		var status *execStatusError
		if code == "start_failed" {
			if !errors.As(err, &start) || start.ExecutionID != "rex_12345678" || start.Message != "setup failed" {
				t.Fatalf("expected start rejection, got %T %v", err, err)
			}
		} else if !errors.As(err, &status) || status.ExitCode() != execExitUnknown || !strings.Contains(err.Error(), "rex_12345678") {
			t.Fatalf("expected unknown status with execution ID, got %T %v", err, err)
		}
	}
}

func TestExecInsideLocalMountUsesItsWorkspaceAfterUploading(t *testing.T) {
	request, _ := execTestServer(t, execStarted, execExit0)
	synced := 0
	rt := testExecRuntime(io.Discard, io.Discard)
	rt.dir = "/home/me/drive9/web/src"
	rt.server = func() string { return "https://drive9.example/" }
	rt.credential = func() string { return "fp-a" }
	rt.findMount = func(string) (*localMount, error) {
		return &localMount{MountPoint: "/home/me/drive9", Kind: mountstate.MountKindFUSE, RemoteRoot: "/repo", Server: "https://drive9.example", Credential: "fp-a", Rel: "web/src"}, nil
	}
	rt.mountLayer = func(context.Context, *localMount) (string, error) { return "fork-1", nil }
	rt.syncMount = func(context.Context, *localMount) error { synced++; return nil }
	if err := runExec(t.Context(), []string{"npm", "test"}, rt); err != nil {
		t.Fatal(err)
	}
	if synced != 1 || request.Workspace.Root != "/repo" || request.Workspace.LayerID != "fsl-fork-1" || request.Cwd != "web/src" {
		t.Fatalf("synced=%d request=%#v", synced, request)
	}

	// -w opts out of the local mount entirely; -C overrides only the directory.
	if err := runExec(t.Context(), []string{"-w", "other", "true"}, rt); err != nil {
		t.Fatal(err)
	}
	if synced != 1 || request.Workspace.Root != "/other" || request.Cwd != "" {
		t.Fatalf("explicit -w: synced=%d request=%#v", synced, request)
	}
	if err := runExec(t.Context(), []string{"-C", "api", "true"}, rt); err != nil {
		t.Fatal(err)
	}
	if request.Workspace.Root != "/repo" || request.Cwd != "api" {
		t.Fatalf("explicit -C: request=%#v", request)
	}
}

func TestExecReportsLocalUploadFailure(t *testing.T) {
	execTestServer(t, execStarted, execExit0)
	rt := testExecRuntime(io.Discard, io.Discard)
	rt.dir = "/home/me/drive9"
	rt.server = func() string { return "https://drive9.example" }
	rt.credential = func() string { return "fp-a" }
	rt.findMount = func(string) (*localMount, error) {
		return &localMount{MountPoint: "/home/me/drive9", Kind: mountstate.MountKindFUSE, RemoteRoot: "/", Server: "https://drive9.example", Credential: "fp-a", Rel: "."}, nil
	}
	rt.mountLayer = func(context.Context, *localMount) (string, error) { return "", nil }
	rt.syncMount = func(context.Context, *localMount) error { return errors.New("upload stalled") }
	err := runExec(t.Context(), []string{"true"}, rt)
	if err == nil || !strings.Contains(err.Error(), "could not upload local changes in /home/me/drive9: upload stalled") || !strings.Contains(err.Error(), "pass -w") {
		t.Fatalf("error = %v", err)
	}
}

func TestExecRefusesMountOfAnotherAccount(t *testing.T) {
	execTestServer(t, execStarted, execExit0)
	for name, mount := range map[string]localMount{
		"another server":     {Server: "https://other.example", Credential: "fp-a"},
		"another tenant key": {Server: "https://drive9.example", Credential: "fp-b"},
		"unrecorded server":  {Credential: "fp-a"},
		"unrecorded key":     {Server: "https://drive9.example"},
	} {
		t.Run(name, func(t *testing.T) {
			mount.MountPoint, mount.Kind, mount.RemoteRoot, mount.Rel = "/mnt/x", mountstate.MountKindFUSE, "/x", "."
			rt := testExecRuntime(io.Discard, io.Discard)
			rt.dir = "/mnt/x"
			rt.server = func() string { return "https://drive9.example" }
			rt.credential = func() string { return "fp-a" }
			rt.findMount = func(string) (*localMount, error) { return &mount, nil }
			rt.syncMount = func(context.Context, *localMount) error { t.Fatal("synced an unverified mount"); return nil }
			err := runExec(t.Context(), []string{"true"}, rt)
			if err == nil || !strings.Contains(err.Error(), "pass -w") {
				t.Fatalf("error = %v", err)
			}
			// -w still works from inside such a mount.
			if err := runExec(t.Context(), []string{"-w", "repo", "true"}, rt); err != nil {
				t.Fatalf("explicit -w: %v", err)
			}
		})
	}
}

func TestExecKeepsColorOnTerminals(t *testing.T) {
	request, _ := execTestServer(t, execStarted, execExit0)
	rt := testExecRuntime(io.Discard, io.Discard)
	rt.stdoutTTY = true
	env := map[string]string{"TERM": "screen-256color"}
	rt.lookupEnv = func(key string) (string, bool) { value, ok := env[key]; return value, ok }
	if err := runExec(t.Context(), []string{"-e", "FORCE_COLOR=0", "true"}, rt); err != nil {
		t.Fatal(err)
	}
	if request.Env["FORCE_COLOR"] != "0" || request.Env["CLICOLOR_FORCE"] != "1" || request.Env["TERM"] != "screen-256color" {
		t.Fatalf("env = %#v", request.Env)
	}
	env["NO_COLOR"] = ""
	if err := runExec(t.Context(), []string{"true"}, rt); err != nil {
		t.Fatal(err)
	}
	if request.Env["NO_COLOR"] != "1" || request.Env["FORCE_COLOR"] != "" {
		t.Fatalf("NO_COLOR env = %#v", request.Env)
	}
	rt.stdoutTTY = false
	if err := runExec(t.Context(), []string{"true"}, rt); err != nil {
		t.Fatal(err)
	}
	if len(request.Env) != 0 {
		t.Fatalf("piped output env = %#v", request.Env)
	}
}

func TestExecFreshAndWorkspaceSpelling(t *testing.T) {
	var fresh bool
	var root string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Fresh     bool `json:"fresh"`
			Workspace struct {
				Root string `json:"root"`
			} `json:"workspace"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		fresh, root = body.Fresh, body.Workspace.Root
		w.Header().Set("Content-Type", "application/x-ndjson")
		_, _ = fmt.Fprintln(w, execStarted)
		_, _ = fmt.Fprintln(w, execExit0)
	}))
	defer server.Close()
	useExecServer(t, server.URL)
	if _, _, err := runExecForTest(t, t.Context(), "--fresh", "-w", "repo/web/", "true"); err != nil {
		t.Fatal(err)
	}
	if !fresh || root != "/repo/web" {
		t.Fatalf("fresh=%v root=%q", fresh, root)
	}
}

func TestExecShowsStartingSandboxOnlyWhileWaiting(t *testing.T) {
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/x-ndjson")
		_, _ = fmt.Fprintln(w, `{"type":"heartbeat"}`)
		w.(http.Flusher).Flush()
		<-release
		_, _ = fmt.Fprintln(w, execStarted)
		_, _ = fmt.Fprintln(w, `{"type":"stdout","execution_id":"rex_12345678","data_base64":"b3V0"}`)
		_, _ = fmt.Fprintln(w, execExit0)
	}))
	defer server.Close()
	useExecServer(t, server.URL)
	var stdout, stderr syncBuffer
	rt := testExecRuntime(&stdout, &stderr)
	rt.stderrTTY = true
	go func() {
		time.Sleep(execProgressDelay + 300*time.Millisecond)
		close(release)
	}()
	if err := runExec(t.Context(), []string{"true"}, rt); err != nil {
		t.Fatal(err)
	}
	if got := stderr.String(); got != "drive9: starting command…\r\033[K" {
		t.Fatalf("stderr = %q", got)
	}
	if stdout.String() != "out" {
		t.Fatalf("stdout = %q", stdout.String())
	}

	// A fast start prints nothing extra.
	execTestServer(t, execStarted, execExit0)
	var quiet syncBuffer
	rt = testExecRuntime(io.Discard, &quiet)
	rt.stderrTTY = true
	if err := runExec(t.Context(), []string{"true"}, rt); err != nil {
		t.Fatal(err)
	}
	if quiet.String() != "" {
		t.Fatalf("fast start stderr = %q", quiet.String())
	}
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}
func (b *syncBuffer) String() string { b.mu.Lock(); defer b.mu.Unlock(); return b.b.String() }

func TestExecResolvesLayerRefs(t *testing.T) {
	request, _ := execTestServer(t, execStarted, execExit0)
	for ref, want := range map[string]string{"my-fork": "fsl-my-fork", "tag:agent=a": "fsl-tag-agent-a"} {
		if _, _, err := runExecForTest(t, t.Context(), "-w", "repo", "--layer", ref, "true"); err != nil {
			t.Fatalf("--layer %s: %v", ref, err)
		}
		if request.Workspace.LayerID != want {
			t.Fatalf("--layer %s sent %q, want %q", ref, request.Workspace.LayerID, want)
		}
	}
	if _, _, err := runExecForTest(t, t.Context(), "-w", "repo", "--layer", "missing", "true"); err == nil || !strings.Contains(err.Error(), `resolve layer "missing"`) {
		t.Fatalf("missing layer error = %v", err)
	}
}

// A layer ref inferred from the local mount is resolved before the drain.
func TestExecResolvesInferredLayerRefBeforeUpload(t *testing.T) {
	request, _ := execTestServer(t, execStarted, execExit0)
	rt := testExecRuntime(io.Discard, io.Discard)
	rt.dir = "/mnt/x"
	rt.server = func() string { return "https://drive9.example" }
	rt.credential = func() string { return "fp-a" }
	mount := &localMount{MountPoint: "/mnt/x", Kind: mountstate.MountKindFUSE, RemoteRoot: "/repo", Server: "https://drive9.example", Credential: "fp-a", Rel: "."}
	rt.findMount = func(string) (*localMount, error) { return mount, nil }
	ref := "tag:agent=a"
	rt.mountLayer = func(context.Context, *localMount) (string, error) { return ref, nil }
	synced := 0
	rt.syncMount = func(context.Context, *localMount) error { synced++; return nil }
	if err := runExec(t.Context(), []string{"ls"}, rt); err != nil {
		t.Fatal(err)
	}
	if synced != 1 || request.Workspace.Root != "/repo" || request.Workspace.LayerID != "fsl-tag-agent-a" {
		t.Fatalf("synced=%d request=%#v", synced, request)
	}
	// An unresolvable layer fails before anything is uploaded.
	ref = "missing"
	if err := runExec(t.Context(), []string{"ls"}, rt); err == nil || !strings.Contains(err.Error(), `resolve layer "missing"`) || synced != 1 {
		t.Fatalf("error=%v synced=%d", err, synced)
	}
}

func TestExecRefusesNonFUSEMount(t *testing.T) {
	execTestServer(t, execStarted, execExit0)
	rt := testExecRuntime(io.Discard, io.Discard)
	rt.dir = "/Users/me/drive9/repo"
	rt.findMount = func(string) (*localMount, error) {
		return &localMount{MountPoint: "/Users/me/drive9", Kind: mountstate.MountKindWebDAV}, nil
	}
	rt.syncMount = func(context.Context, *localMount) error { t.Fatal("drained a WebDAV mount"); return nil }
	err := runExec(t.Context(), []string{"true"}, rt)
	if err == nil || !strings.Contains(err.Error(), "webdav mount") || !strings.Contains(err.Error(), "pass -w") {
		t.Fatalf("error = %v", err)
	}
	if err := runExec(t.Context(), []string{"-w", "repo", "true"}, rt); err != nil {
		t.Fatalf("explicit -w: %v", err)
	}
}

func TestExecRejectsDelegatedToken(t *testing.T) {
	execTestServer(t, execStarted, execExit0)
	rt := testExecRuntime(io.Discard, io.Discard)
	rt.credentialKind = func() CredentialKind { return CredentialDelegated }
	rt.findMount = func(string) (*localMount, error) {
		t.Fatal("looked for a mount with a delegated token")
		return nil, nil
	}
	rt.dir = "/mnt/x"
	var help *execExitError
	if err := runExec(t.Context(), []string{"--help"}, rt); !errors.As(err, &help) || help.ExitCode() != 0 {
		t.Fatalf("--help with a delegated token = %v", err)
	}
	if err := runExec(t.Context(), []string{"true"}, rt); err == nil || !strings.Contains(err.Error(), "API key") {
		t.Fatalf("delegated token error = %v", err)
	}
	if err := execCredentialError(CredentialDelegated); err == nil || !strings.Contains(err.Error(), "API key") {
		t.Fatalf("delegated error = %v", err)
	}
	for _, kind := range []CredentialKind{CredentialOwner, CredentialFSScoped, CredentialNone} {
		if err := execCredentialError(kind); err != nil {
			t.Fatalf("kind %d: %v", kind, err)
		}
	}
}

func TestExecBackendLabelDoesNotInventSandbox(t *testing.T) {
	for _, test := range []struct{ field, want string }{{"", "the remote executor"}, {"new", "a new sandbox"}, {"warm", "a warm sandbox"}, {"future", "the remote executor"}} {
		if got := execBackendLabel(test.field); got != test.want {
			t.Fatalf("backend %q = %q, want %q", test.field, got, test.want)
		}
	}
}
