# Remote exec

`drive9 exec` runs a command remotely against your Drive9 drive at `/workspace`.
The server selects a lightweight executor or a sandbox before starting. You do
not create, mount, or clean up a sandbox yourself.

```bash
cd ~/drive9/repo/web && drive9 exec npm test   # inside a local drive9 mount
drive9 exec -w repo 'npm ci && npm test'         # anywhere
drive9 exec -e CI=1 -e GITHUB_TOKEN -t 20m -- make -j8 test
```

The server must have remote exec enabled. Otherwise the command reports
`remote exec is not enabled on this server`.

To review files from two workers, [read both results in a fresh sandbox](multi-agent-workspace.md#read-both-results-in-a-fresh-sandbox).

## How does Drive9 choose between just-bash and a sandbox?

You send the same `drive9 exec`, [TypeScript `client.exec`](#typescript-sdk)
or [Go `c.Exec`](#go-sdk) request either way. On a server with both
executors enabled, Drive9 checks command support before starting. For a
project with a small `package.json` and an installed test suite, try these commands.

```bash
drive9 exec -v -w repo -- cat package.json
drive9 exec -v -w repo -- npm test
```

| Command | Where it can run | What to look for |
| --- | --- | --- |
| `cat package.json` | The lightweight `just-bash` executor can read the file without starting a sandbox when the request passes preflight. | The contents of the project's package manifest. |
| `npm test` | The server selects a Linux sandbox for the Node.js toolchain. | Test output and the exit status of the test command. |

Both commands start in `/workspace/repo`. Verbose output identifies a new
or warm sandbox when reported. The generic label `the remote executor`
does not identify a specific engine. To request a new sandbox explicitly,
use `--fresh`. A command that has already started never switches engines
and runs again automatically.

If your application already runs its own shell in Node.js, the
[just-bash filesystem adapter](just-bash-integration.md) lets that shell
access Drive9 files directly. Remote exec needs no client-side shell adapter.

## What to expect

- **Where it runs.** Your whole drive is at `/workspace`. Inside a local
  drive9 mount, the command runs in the matching directory, after your pending
  local changes are uploaded so it sees exactly your files. Elsewhere, `-w`
  picks the directory (`repo`, `/repo`, and `:/repo` all work, giving
  `/workspace/repo`; default: the drive root). `-C` picks a subdirectory.
  Only FUSE mounts are followed: inside a WebDAV mount (the default on macOS
  and Windows), pass `-w`. `-w` does not upload local changes first, so the
  command sees what the server already has.
- **Who it runs as in a sandbox.** A normal user, `agent`, with `HOME=/home/agent`, so git,
  pip, npm, and go work as usual. It can edit any workspace file but cannot
  become root.
- **What persists.** Remote Main writes persist in Drive9. Local overlay files
  and links under `/workspace` are disposable.
- **Sandbox lifetime.** AgentCore and Daytona currently start a new session
  for each command. Pass `--deps` on every command that needs those tools.
  For providers that support reuse, `--fresh` requests a new sandbox.
  Use `-v` to see whether the sandbox was `new` or `warm`.
- **Feedback.** While a command is starting, a terminal shows
  `starting command…`; the line disappears as soon as the command runs.
  Colors are kept when your output is a terminal (`NO_COLOR` is respected).
- **Output.** stdout and stderr stream live to your terminal, separately.
- **Exit status.** `drive9 exec` exits with the command's status and adds no
  message of its own. Other outcomes use shell conventions:

  | Status | Meaning |
  | --- | --- |
  | 124 | `-t` timeout reached; the command was stopped |
  | 125 | the executor failed, for example because it exceeded a CPU, output, or interpreter resource limit |
  | 126 / 127 | command not executable / not found |
  | 130 | canceled before sending, server-confirmed cancellation, or detachment after a second Ctrl-C |
  | 255 | the outcome could not be confirmed, including a lost or invalid result stream |

  Remote commands can also return these numeric statuses themselves. Read the
  accompanying diagnostic; status 130 alone does not confirm a remote stop.

  An executor failure reports its error category and execution ID on stderr.
  Its output or writes may be partial; it does not mean a search found no
  matches. A completed `grep` with no matches still returns 1. File read errors,
  including the lightweight executor's file limit, remain command errors
  (`grep` returns 2 with a diagnostic).

- **Ctrl-C.** The first Ctrl-C requests cancellation and waits for the server
  to confirm the command stopped and the workspace drained. If confirmation is
  unavailable, the outcome remains unknown. A second Ctrl-C detaches immediately;
  the command may keep running.
- **Never retried.** If the outcome is unknown, the command may already have
  run. Check the workspace before running it again.

The lightweight executor has bounded file and matching budgets. Servers with
input metadata preflight check supported literal file operands before execution
and select a sandbox when an existing file exceeds the lightweight file budget.
This requires the corresponding server and executor update; it is not enabled
by updating the CLI alone. Files created or enlarged during execution still
have to fit the selected executor's limits. The command is not automatically
rerun in a sandbox after execution has started. For a
read-only query that is safe to repeat, `--fresh` selects a new sandbox, at the
cost of sandbox startup time. Check any earlier writes before rerunning a
command that can modify files.

## Flags

| Flag | Meaning |
| --- | --- |
| `-w, --workspace PATH` | Drive9 directory to run in (default: where you are in a local mount, else the drive root) |
| `-C, --cwd DIR` | subdirectory of the workspace to run in |
| `-e, --env KEY[=VALUE]` | set a variable; `KEY` alone copies it from your environment; repeatable |
| `-t, --timeout DURATION` | stop the command after this long (the server may cap it) |
| `--fresh` | start in a new sandbox instead of reusing the warm one |
| `--sandbox PROVIDER` | select an enabled sandbox provider, or omit for the server default |
| `--deps ID` | use a read-only Published FS by ID on Main with AgentCore |
| `--layer REF` | use a LayerFS layer view (layer ID, name, or `tag:key=value`), for example one agent fork |
| `--read-only` | mount the workspace read-only |
| `-v, --verbose` | show the executor, working directory, and duration |

A single argument that contains spaces or shell syntax runs through
`/bin/sh -c`: `drive9 exec 'cd web && npm test'`. Anything else runs as-is,
with or without `--`.

## Published FS dependencies

```bash
drive9 exec --sandbox agentcore --deps tools-v1 -- tmux -V
```

Replace `tools-v1` with a Published FS ID you can read. The ID starts with an
ASCII letter or digit and contains up to 64 letters, digits, underscores or
hyphens. Only AgentCore supports dependencies. If you omit `--sandbox`, the
server default must support them. Selecting a provider alone still allows
lightweight execution. The result's `sandbox` reports reuse (`new` or `warm`).

Use Main. An explicit Layer, a Layer inherited from a local mount or a
Layer-bound SDK client (including Go's `WithPublishedLayer`) conflicts with
dependencies. In a Layer mount, `-w /repo` explicitly selects the remote
workspace and skips local uploads. Use an owner key for the consuming drive.
The workspace root sets the initial directory. It does not restrict access
to that subtree.

Workspace MANIFEST links require a Guest, CLI and worker that support
[unconditional local policy queries](published-fs.md#check-unconditional-local-policy).
The Guest checks the read-only binding at `/.deps` and requires an explicit
`local_only: true` for every workspace link. For example,
`node/lib/node_modules|symlink-last|/workspace` checks `/node_modules`
regardless of the command directory. The Guest separately checks existing
parents without following symlinks, write restrictions and conflicts.
HOME-only manifests skip the policy query.

Both SDKs report a `RuntimeStartError` for a missing Published FS
(`PUBLISHED_FS_NOT_FOUND`), a confirmed `PUBLISHED_FS_UNAVAILABLE` refusal,
denied access or a pre-start MANIFEST deployment failure. Keep the message
for details such as the MANIFEST line and path.

On AgentCore, `started` acknowledges the trusted entrypoint. If the requested
working directory is missing, the next terminal frame can be `start_failed`.
With the same execution ID and no user output, this confirms that the user
process never started and cleanup succeeded. Both SDKs return a
`RuntimeStartError` with that execution ID. A heartbeat is harmless.

Earlier stdout or stderr contradicts that failure. A mismatched ID, an
`outcome_unknown` frame (including a cleanup failure), a generic gateway
failure or a lost terminal frame also leaves the outcome unknown. If you
requested cancellation and the stream ended without a terminal frame, a
confirmed stop and drain counts as cancellation. That confirmation cannot
override a protocol error the client already observed. Check the workspace
before resubmitting. The clients never retry exec.

For HTTP rejections, read `RuntimeStartError.StatusCode` in Go or
`RuntimeStartError.statusCode` in TypeScript. For example, a 403 can carry
only a message and use the SDK fallback code `http_error`. Local validation
and streamed errors (including MANIFEST failures) have no HTTP rejection
status, so the field is `nil` in Go and `undefined` in TypeScript.

## Go SDK

An empty `DepsFSID` omits the field. If the command requires dependencies,
check that the configured ID is nonempty before calling `Exec`.

```go
result, err := c.Exec(ctx, client.ExecRequest{
    Command:   "tmux -V", // or Argv: []string{"tmux", "-V"}
    Sandbox:   "agentcore",
    Workspace: client.RuntimeWorkspace{Root: "/tidb-link/sessions/session-a", DepsFSID: "tools-v1"},
    TimeoutMS: 30000,
}, client.ExecOptions{Stdout: os.Stdout, Stderr: os.Stderr})
var start *client.RuntimeStartError
switch {
case client.IsRuntimeBusy(err):
    // Too many commands are running; nothing started. Retry later.
case client.IsRuntimeOutcomeUnknown(err):
    // The command may have run. Reconcile instead of resubmitting.
case errors.As(err, &start) && start.StatusCode != nil:
    fmt.Println("HTTP", *start.StatusCode, start.Code, start.Message)
case err != nil:
    fmt.Println(err)
default:
    fmt.Println("exit", result.ExitCode, "sandbox", result.Sandbox)
}
```

## TypeScript SDK

```typescript
const result = await client.exec(
  {
    command: "tmux -V",
    sandbox: "agentcore",
    workspace: { root: "/tidb-link/sessions/session-a", deps_fs_id: "tools-v1" },
    timeout_ms: 30000,
  },
  {
    onStdout: chunk => { process.stdout.write(chunk); },
    onStderr: chunk => { process.stderr.write(chunk); },
  },
);
```

Both SDKs expose `runtimeCapabilities` / `GetRuntimeCapabilities` (limits such
as the maximum timeout and concurrent commands) and cancellation of a running
command.

## Credentials

When a sandbox is used, the server mounts the workspace with your API key via
`drive9 mount --no-persist-credentials`. The key lives only in the mount
process's memory. It is not written to disk and is never visible to your
command or its environment.
