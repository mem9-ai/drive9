<div align="center">

# Drive9

### Persistent filesystem and command runtime for AI agents

[![CI](https://img.shields.io/github/actions/workflow/status/mem9-ai/drive9/code-ci.yml?branch=main&label=ci&labelColor=0C0C0C&color=0C0C0C)](https://github.com/mem9-ai/drive9/actions/workflows/code-ci.yml)
[![Go](https://img.shields.io/badge/go-1.25+-0C0C0C?labelColor=FAFAFA&logo=go&logoColor=0C0C0C)](go.mod)
[![License](https://img.shields.io/badge/license-Apache--2.0-0C0C0C?labelColor=FAFAFA)](#license)
[![Docs](https://img.shields.io/badge/docs-design%20notes-0C0C0C?labelColor=FAFAFA)](docs/)

</div>

[Drive9](https://drive9.ai/) lets AI agents **share files across sandboxes,
try different fixes in isolation, and run commands where the files live**.
Drive9 stores your project files on the server. When a sandbox shuts down,
the next agent can open the same directory and continue working.

| What are you building? | How Drive9 works |
| --- | --- |
| [One coding agent](#single-mount) | Mount a directory and use Git, editors and test runners. A sole writer can use `--exclusive` to reduce remote checks. |
| [Multiple agents on one workspace](#multi-mount-sync) | Use `--exclusive=false` on every FUSE mount so change events can invalidate cached files across sandboxes. |
| [Parallel fixes to the same files](#layerfs-attempts) | Fork a writable LayerFS snapshot for each attempt. Merge the chosen changes atomically with conflict detection. |
| [Remote command execution](#one-runtime-for-shell-commands-and-builds) | One `drive9 exec` interface routes supported commands to `just-bash` and workloads such as builds to a Linux sandbox on servers with both enabled. |

**[Try it with two agents](docs/guides/multi-agent-workspace.md)** ·
[Install and connect](#quick-start) ·
[Publish multiple files in one transaction](clients/drive9-js/README.md#atomic-multi-file-staging-clienttransaction)

## Single mount

Start with a test drive and an existing `:/repo` directory on a FUSE host.
Use a fresh `notes/web.txt` path for this example. If this mount is the
only writer, `--exclusive` keeps cache entries longer and skips checks for
other writers. It disables remote change notifications and does not lock
the directory. If another mount, API client or runtime can write, use
[shared mode](#multi-mount-sync) instead.

```bash
drive9 mount --mode=fuse --exclusive :/repo ./work &&
mkdir -p ./work/notes &&
printf 'web: pending\n' > ./work/notes/web.txt &&
drive9 umount --require-drain ./work
```

## Multi-mount sync

Pass **`--exclusive=false` on every FUSE mount**, including the reviewer's.
[PR #1232](https://github.com/mem9-ai/drive9/pull/1232) changed the FUSE
default from shared to single-writer mode. The explicit flag works with
both defaults. WebDAV (the default on macOS and Windows) rejects
`--exclusive` even when set to `false`.

Use two FUSE-capable sandboxes and the file from [Single mount](#single-mount).
A test agent can write a result while a reviewer stays mounted.
Drive9 uses [server-sent events](docs/guides/sse-notifications.md) so the
reviewer can reopen the file without copying the directory or remounting.

Read the current result in the reviewer sandbox.

```bash
drive9 mount --mode=fuse --exclusive=false :/repo ./review &&
cat ./review/notes/web.txt   # web: pending
```

Update it in the test sandbox on the same drive.

```bash
drive9 mount --mode=fuse --exclusive=false :/repo ./tests &&
printf 'web: 1 failed (checkout)\n' > ./tests/notes/web.txt &&
drive9 mount drain ./tests
```

Reopen it on the reviewer after the writer drains and the change arrives.

```bash
cat ./review/notes/web.txt   # web: 1 failed (checkout)
```

A successful drain confirms the writer flushed its changes. Each reader
processes notifications independently. If the file still looks stale,
check `drive9 fs cat :/repo/notes/web.txt`. Use a different output path per writer.
When finished, run `drive9 umount --require-drain ./tests` on the test agent
and `drive9 umount --require-drain ./review` on the reviewer.

## LayerFS attempts

Two agents want to fix the checkout test. Give each its own writable
LayerFS snapshot so they can edit the same source file independently.
Here is the workflow for one attempt. Stop if any command fails.

```bash
layer=$(drive9 fs layer create --name fix-checkout :/repo) &&
drive9 mount --mode=fuse --layer "$layer" :/repo ./attempt
```

Edit and test files under `./attempt`. If the fix passes, publish it.

```bash
drive9 umount --require-drain ./attempt &&
drive9 fs layer merge "$layer"
```

[Try two different fixes](docs/guides/multi-agent-workspace.md#isolate-competing-edits-with-layerfs)
by forking before either agent writes. A merge checks for conflicts on changed
paths and required parents. Read-only inputs are not locked.

To discard an unmounted attempt, run `drive9 fs layer rm "$layer"`.
If the merge reports a conflict, inspect the layer with `drive9 fs layer inspect "$layer"`.

## One runtime for shell commands and builds

On a server with both executors enabled, run a small file read and a test
suite through the same API. These examples assume a Node.js project at
`:/repo` with `notes/web.txt` from the test agent and dependencies available
in the sandbox.

```bash
drive9 exec -v -w repo -- cat notes/web.txt
drive9 exec -v -w repo -- npm test
```

Drive9 checks compatibility **before execution**. An eligible read can
run in `just-bash` without starting a sandbox. `npm test` needs a sandbox.
Both see the drive at `/workspace` and return stdout, stderr and an exit
status. Drive9 never automatically reruns a started command on the other
executor. See [routing and SDK examples](docs/guides/runtime-exec.md).

## What It Gives Agents

### Ordinary Filesystem Tools

Mount a server-side workspace and keep using Git, npm, grep, test runners, and
shell scripts. Agents do not need a new file API.

```bash
drive9 ctx add --name prod --server https://api.drive9.ai --api-key "$DRIVE9_API_KEY"
drive9 ctx use prod
drive9 mount --mode=fuse :/ ~/drive9
git clone https://github.com/mem9-ai/drive9.git ~/drive9/drive9
```

The CLI also supports bulk tree download as a single archive, with profile
filters to skip paths such as `node_modules` and `.git`:

```bash
drive9 fs archive :/proj ./proj.tar.gz --profile coding-agent
drive9 fs archive :/proj --stdout | tar -tzf -    # stream to stdout for piping
```

### Linux FUSE read-ahead

Omit `--read-ahead-kb` to keep the kernel setting without accessing sysfs.
For large sequential reads, try a 16 MiB window on a test mount and measure
throughput and memory pressure with your workload.

```bash
drive9 mount --mode=fuse --read-ahead-kb 16384 :/ ~/drive9
```

On Linux, the CLI rejects values that are not a multiple of the host page
size in KiB before starting the mount. Explicit `0` disables kernel read-ahead.
The setting applies to files opened after tuning completes. Already-open
streams can retain their previous window. The window is per read stream
and does not reserve that much memory for every small file. Large windows
can waste I/O and page cache when many readers consume only part of a file.
Directory prefetch and Drive9's own read cache have separate settings.

With the flag set, Linux mounts use a unique `drive9-<id>` source and the
usual `fuse.drive9` type. Drive9 verifies the mount identity before updating
and checking the device's
`/sys/class/bdi/<major>:<minor>/read_ahead_kb`. This requires a writable
sysfs attribute (usually root). If tuning is unavailable, Drive9 warns and
keeps the mount running. No privilege change is required for normal mounts.

The background command can return before tuning finishes. Once the worker
reports that the mount is ready, check the log path printed by the command
for earlier warnings. Use `--foreground` to see warnings in the terminal.

### Which files do agents share?

Source files, test reports and build outputs in ordinary workspace paths
persist in Drive9. Agents on other machines can read them directly.
You do not need to pack the project before switching sandboxes.

With the built-in `coding-agent` profile, FUSE keeps `node_modules` and
`.venv` on the host. It also keeps `target` local when Git ignores it or
Drive9 cannot find a Git repository. Save results that another agent needs
in a shared path such as `reports/tests.json` outside those directories.
Run `drive9 profile show coding-agent` to inspect the rules.

### Scoped Workspace Access

Issue short-lived filesystem credentials scoped by path, operation, and time.
Agents get the workspace surface they need, not a full workspace key.

```bash
drive9 token issue agent-17 \
  --ttl 1h \
  --allow /repo/src:read,list,search,write \
  --allow /repo/tests:read,list,search
```

Rotate a credential without breaking a process that still holds the old one: the
superseded token keeps working until the grace window closes (24h at most), and
the local context is updated with the replacement.

```bash
drive9 token refresh agent-17 --grace 1h
```

Expected behavior under that token:

```bash
cat /repo/src/main.go          # allowed
cat /repo/tests/auth_test.go   # allowed
echo x > /repo/tests/new.log   # denied: write not granted
cat /repo/secrets/token.txt    # denied: path outside scope
```

### Fast Git Workspaces

Clone repositories into a Drive9 mount with Git-aware fast clone support. Use a
blobless local `.git` and hydrate clean tree content as needed.

```bash
drive9 mount --mode=fuse :/ ~/drive9
drive9 git clone --fast --blobless --hydrate=background \
  https://github.com/mem9-ai/drive9.git ~/drive9/drive9
```

### Server-Side Context Forks

Create a copy-on-write workspace context for heavier exploration. A fork can be
mounted from another sandbox without copying the whole workspace up front.

```bash
drive9 ctx fork experiment-auth --from prod
drive9 ctx use experiment-auth
drive9 mount --mode=fuse :/ ./work
```

### Published tools on a FUSE mount

Publish each working layer on the producer drive. Use the returned IDs on a consumer
drive in the same region. Start a Unix FUSE mount with whole-drive credentials and
enable local tool mappings.

~~~sh
# Producer
L1=$(drive9 fs layer publish "$first_working_layer_id")
L2=$(drive9 fs layer publish "$second_working_layer_id")

# Consumer
drive9 mount --mode=fuse --published-tools :/ ./work
drive9 fs layer bind --mount ./work "$L1" /deps/go
drive9 fs layer binding --mount ./work --json /deps/go
drive9 fs layer bind --mount ./work --expected-layer-id "$L1" "$L2" /deps/go
drive9 fs layer unbind --mount ./work --expected-layer-id "$L2" /deps/go
~~~

The path starts at the mount root. Each command controls just the named mount,
including when two mounts use the same drive. A first bind expects an empty slot.
Switching and unbinding check the expected ID. Retry the same operation after a
lost response or query the mapping first. An absent mapping makes the query fail.
The mount restores its saved selection on restart. Use
`--published-tool /deps/go=layer_id` to seed a new mount.

Tool files are read-only. Existing descriptors keep their version across a switch.
Paths configured for local storage take precedence. Ordinary drive API calls still see the
consumer's own files, which become visible through the mount again after unbinding.

### Vault and Journal Surfaces

Workspace state often depends on credentials and audit trails. Drive9 includes a
vault namespace for scoped secrets and an append-only journal for agent/workflow
events.

```bash
drive9 mount vault /n/vault
drive9 vault grant /n/vault/prod-db/DB_URL --agent alice --perm read --ttl 1h

drive9 journal new -id run-42 -title "run 42"
echo '{"type":"tool.call.completed","summary":{"tool":"pytest"}}' \
  | drive9 journal append run-42
drive9 journal verify run-42
```

## Architecture

```mermaid
flowchart TB
    A[AI agents<br/>sandboxes<br/>humans] --> B[FUSE mount<br/>CLI<br/>Go SDK<br/>HTTP API]
    B --> C[Drive9 server]

    C --> D[Workspace state<br/>paths, revisions, layers,<br/>checkpoints, scoped tokens]
    C --> E[Command runtime<br/>just-bash or Linux sandbox]
    C --> F[Vault + journal<br/>secrets, grants,<br/>agent/workflow audit]

    D --> G[(TiDB / MySQL-compatible<br/>metadata store)]
    F --> G
    D --> H[(S3-compatible<br/>object storage)]
    E -->|/workspace| D
```

Mounts, API clients and remote commands work against the same server-side
workspace. Drive9 stores metadata and small files in the database and large
file content in S3-compatible object storage.

## When to use Drive9

| Approach | Where state mainly lives | Best at | Limit |
| --- | --- | --- | --- |
| Local sandbox disk | One sandbox or VM | Fast execution | Dies with the sandbox |
| Git | Repository history | Final review and merge | Weak for logs, caches, failed attempts, and work-in-progress state |
| Object storage + database | Application code | Custom persistence | Every framework rebuilds branching, recovery, permissions, and conflicts |
| ArtifactFS-style FUSE + Git systems | Local edits and Git handoff | Repo cold start and Git-native workflow | Workspace state is mostly handed off after work happens |
| AgentFS-style session systems | Portable session database | Queryable agent/session state | Workspace files are not a live server-side runtime object |
| **Drive9** | Server-side workspace state | Runtime workspace lifecycle | Requires a Drive9 server and explicit workspace model |

Use ArtifactFS-style systems when the main problem is opening repositories
quickly. Use AgentFS-style systems when the main problem is carrying a portable
session database. Use Drive9 when the main problem is managing the worksite while
agents are still working.

## Quick Start

[Install the CLI](https://drive9.ai/). If you need a hosted workspace,
run `drive9 create` once. [Select the workspace and hand off two test results](docs/guides/multi-agent-workspace.md#set-up-one-workspace).

To build from source instead, run these commands in the repository root.
The last command adds the binaries to this shell's `PATH`.

```bash
go build -o bin/drive9 ./cmd/drive9
go build -o bin/drive9-server ./cmd/drive9-server
export PATH="$PWD/bin:$PATH"
```

If you already have a hosted owner key in `DRIVE9_API_KEY`, use an unused
context name and a FUSE-capable machine.

```bash
drive9 ctx add --name dev --server https://api.drive9.ai --api-key "$DRIVE9_API_KEY"
drive9 ctx use dev
drive9 mount --mode=fuse --exclusive=false :/ ~/drive9
```

Simulate a sandbox handoff:

```bash
# Sandbox A
printf 'notes from run 42\n' > ~/drive9/run-42.txt
drive9 umount --require-drain ~/drive9

# Sandbox B
drive9 mount --mode=fuse --exclusive=false :/ ~/drive9
cat ~/drive9/run-42.txt
```

## Boundaries

- Drive9 keeps workspace state. `drive9 exec` runs remote commands, but it
  is not an agent loop or durable job system.
- It does not preserve live processes, sockets, terminals, or in-memory model context.
- It is not a Git replacement; Git remains the final review and history layer.
- It targets agent workspace workloads, not full general-purpose POSIX compatibility.
- Search and semantic metadata exist, but Drive9 is not a vector-memory product.

## Documentation

- [Shared workspaces for multiple AI agents and sandboxes](docs/guides/multi-agent-workspace.md)
- [LayerFS V1 design](docs/design/layered-filesystem-v1-design.md)
- [Pack/unpack profile spec](docs/design/pack-unpack-profile-spec.md)
- [Git fast clone workspace design](docs/design/git-fast-clone-workspace.md)
- [Quota CLI and API guide](docs/guides/quota.md)
- [Go SDK integration guide](docs/guides/go-sdk-integration.md)
- [Go SDK vs CLI parity notes](docs/guides/go-sdk-cli-parity.md)
- [Vault quickstart](docs/guides/vault-quickstart.md)
- [Remote exec](docs/guides/runtime-exec.md)

## Development

```bash
go test ./...
go test -race ./pkg/fuse ./pkg/backend ./pkg/server
```

End-to-end scenario tests live under `tests/simulator` and `tests/cases/`
(`tests/cases/drive9/{api,cli,fuse}`, `tests/cases/community`, `tests/cases/webdev`,
`tests/cases/juicefs`).

The Go module path is `github.com/mem9-ai/drive9`. The old
`github.com/mem9-ai/dat9` path is intentionally unsupported after this module
rename; update Go imports and `go get` commands to the Drive9 path. This PR does
not rename legacy `X-Dat9-*` wire headers or internal `Dat9` implementation
identifiers.

## License

Apache 2.0.
