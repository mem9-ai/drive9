---
name: drive9
description: Drive9 (TiDB Cloud Filesystem) is a persistent workspace filesystem and unified execution runtime for AI agents. Use single-mount --exclusive speed, live multi-mount SSE sync across agents, Copy-on-Write LayerFS branches and atomic client.transaction commits, auto-routed unified runtime execution (drive9 exec / just-bash and Linux sandboxes), path-scoped tokens, or stdio MCP.
metadata:
  version: 0.3.1
  homepage: https://drive9.ai
  repository: https://github.com/mem9-ai/drive9
---

# Drive9 (TiDB Cloud Filesystem)

Drive9 is an open-source (Apache-2.0) persistent workspace filesystem and unified runtime for AI agents, built on TiDB and object storage. It gives single coding agents and multi-agent swarms one durable `/workspace` that survives context resets, container teardowns, parallel branch experiments, and cross-agent handoffs.

## Core Capability Matrix

| Workload | Drive9 Primitive | Mechanism & Boundary |
| --- | --- | --- |
| Single agent or local build loop (sole writer) | `drive9 mount --mode=fuse --exclusive` (FUSE default on `main`) | `1h` local metadata cache TTLs, `readdir` prefetch, `50ms` small-file batching; client-side sole-writer optimization (unsafe with concurrent external writers) |
| Multiple agents / sandboxes + laptop sharing live files | `drive9 mount --mode=fuse --exclusive=false` (FUSE; or default macOS/Windows WebDAV) | Multi-mount live sync with real-time Server-Sent Events (SSE) cache invalidation (do not pass `--exclusive` on WebDAV); use disjoint worker subdirs |
| Competing agents editing overlapping repo files | `drive9 fs layer create/merge` | Copy-on-Write LayerFS branch per agent; server-side `409 MERGE_CONFLICT` check on merge |
| Multi-file SDK publish without torn intermediate state | `client.transaction` / `Client.Transaction` | Managed LayerFS staging + single TiDB commit; auto-cleanup on error/conflict |
| Running commands without managing VMs or containers | `drive9 exec` / `client.exec` / `drive9/just-bash` | Unified `/workspace` runtime: pre-start server routing between lightweight virtual shell (no sandbox startup when eligible) and warm/fresh Linux sandboxes (plus in-process `Drive9Fs`) |
| Handing one subdirectory to an untrusted subagent | `drive9 token issue` | Server-enforced `fs_scoped` path-prefix + TTL bearer token |

## Setup

Install the `drive9` CLI and provision a workspace context if `drive9 ctx show` does not already report an active context:

```bash
# macOS / Linux
curl -fsSL https://drive9.ai/install.sh | sh
drive9 create
```

```powershell
# Windows PowerShell
irm https://drive9.ai/install.ps1 | iex
drive9 create
```

`drive9 create` provisions a workspace and writes credentials to `~/.drive9/config` (if another context is already active, switch to the newly created context with `drive9 ctx use <name>`). Never copy or print raw API keys or bearer tokens into chat messages, tool stdout transcripts, or committed files.

## Native MCP Server

If your host supports the Model Context Protocol (Claude Code, Claude Desktop, OpenAI Codex, Cursor, Windsurf, VS Code, OpenHands), start the built-in stdio MCP server:

```bash
drive9 mcp
```

Optional safety flags:

- `--context <name>`: pin to a specific owner or `fs_scoped` context
- `--root <dir>`: client-side convenience path prefix for trusted specialized subagents (for example `/workspace`); it is not server-enforced authorization and retains owner credentials under an owner context. Always require an `fs_scoped` token (`drive9 token issue`) for untrusted subagents
- `--read-only`: expose only the 5 read-only tools (`drive9_ls`, `drive9_stat`, `drive9_read`, `drive9_grep`, `drive9_find`)
- `--max-read-bytes <n>`: default and maximum byte cap enforced on every `drive9_read` call (default `262144`)

Exposed MCP tools (10 total): `drive9_ls`, `drive9_stat`, `drive9_read`, `drive9_write`, `drive9_append`, `drive9_mkdir`, `drive9_mv`, `drive9_rm`, `drive9_grep`, `drive9_find`. Vault secrets and admin endpoints are never exposed over MCP.

## CLI Quick Reference

Remote paths use a leading `:` prefix (for example `:/notes/plan.md`). Parent directories are created automatically on `cp`; `mkdir` takes one path at a time.

```bash
# Contexts
drive9 ctx show
drive9 ctx ls
drive9 ctx list --scoped
drive9 ctx use <name>

# File operations
drive9 fs mkdir :/runs/job-1
drive9 fs ls :/
drive9 fs cp ./local.md :/notes/plan.md
drive9 fs cp - :/notes/summary.md          # upload from stdin
drive9 fs cp --append ./tail.log :/logs/app.log
drive9 fs cat :/notes/plan.md
drive9 fs stat -o json :/notes/plan.md
drive9 fs mv :/notes/plan.md :/notes/final.md
drive9 fs rm :/notes/final.md

# Semantic + structural search
drive9 fs grep "pricing strategy" /
drive9 fs find / -name "*.md" -tag topic=pricing
```

## 1 & 2. Single-Mount Speed vs. Multi-Mount Live Agent Sync

Mount a persistent Drive9 workspace locally or across multiple sandboxes simultaneously. Linux defaults to FUSE; macOS and Windows default to WebDAV unless `--mode=fuse` is specified on macOS (with FUSE installed):

```bash
# Single-mount sole-writer acceleration (FUSE default on main; explicit flag works across CLI versions)
mkdir -p ~/drive9-sole-writer
drive9 mount --mode=fuse --exclusive :/ ~/drive9-sole-writer

# Multi-mount live agent sync over FUSE (pass --mode=fuse --exclusive=false on each concurrent FUSE mount)
mkdir -p ~/drive9-workspace
drive9 mount --mode=fuse --exclusive=false :/ ~/drive9-workspace

# Flush FUSE writeback buffers before handoff or unmount (FUSE mounts only)
drive9 mount drain ~/drive9-workspace
drive9 umount --require-drain ~/drive9-workspace

# Default macOS WebDAV mount (shared without --exclusive; WebDAV rejects --exclusive)
drive9 mount :/ ~/drive9-workspace
drive9 umount ~/drive9-workspace

# Default Windows WebDAV mount (uses a drive letter; do not pass --exclusive)
drive9 mount :/ X:
drive9 umount X:
```

- **Single-mount sole-writer mode (`--exclusive`, FUSE default on `main`)**: Extends kernel/local `attr`, `entry`, and `dir` cache TTLs to `1h`, enables `readdir` prefetch and `50ms` small-file writeback batching, and disables remote SSE. Suitable for a sole writer or sequential handoffs (`umount` on one sandbox before `mount` on the next). Do not keep `--exclusive` enabled when other mounts or API/MCP clients write concurrently (`--exclusive` does not block external writers on the server). Pass `--read-only` (FUSE only; rejected by default macOS/Windows WebDAV) for pure reader mounts.
- **Multi-mount live sync (`--mode=fuse --exclusive=false` on FUSE; default WebDAV on macOS/Windows)**: Because FUSE defaults to `--exclusive=true` on `main`, pass `--mode=fuse --exclusive=false` on every concurrent FUSE mount so SSE change streams stay active and invalidate cached directory listings and file blocks automatically across active mounts and out-of-band `drive9 fs` / MCP / SDK writes (do not pass `--exclusive` on default macOS/Windows WebDAV mounts). Best for parallel workers writing to disjoint subdirectories (e.g. `:/runs/job-1/worker-a/`, `:/runs/job-1/worker-b/`). Concurrent edits to the exact same file do not auto-merge.

## 3. LayerFS Copy-on-Write Branches, Transactions & Scoped Handoffs

### A. Isolated parallel attempts (`drive9 fs layer`)

When multiple agents modify overlapping files (such as competing bug fixes), give each agent an isolated Copy-on-Write LayerFS branch instead of writing to the same path on Main (place flags before the base path `:/`):

```bash
drive9 fs layer create --name agent-a :/
drive9 fs layer create --name agent-b :/

# Read/write through a layer via CLI on any OS, or via FUSE (--layer requires FUSE)
drive9 fs cp --layer agent-a ./fix.patch :/repo/fix.patch
drive9 mount --mode=fuse --layer agent-a ./work-a

# Drain & release the writable layer mount lease, inspect changed paths, and merge winner
drive9 umount --require-drain ./work-a
drive9 fs layer inspect agent-a
drive9 fs layer merge agent-a
drive9 fs layer rm agent-b
```

### B. Atomic multi-file staging in SDKs (`client.transaction` / `Client.Transaction`)

When building in TypeScript (`npm install drive9`, `v0.5.0+`) or Go (`github.com/mem9-ai/drive9/pkg/client`) and publishing multiple related files together, use `client.transaction(async (tx) => { ... })` (or `cli.Transaction(ctx, func(ctx context.Context, tx *client.Tx) error { ... })`). Staged mutations run on an isolated LayerFS view and commit in one server-side TiDB transaction:

- Callback errors and `409 MERGE_CONFLICT` rejections (checked across modified paths and required parent directories) never commit to `main` and trigger immediate Layer deletion (if cleanup deletion fails, a cleanup error is reported and the isolated Layer expires when its server lease TTL elapses).
- If a network timeout or 5xx occurs *after* merge dispatch, catch `isTransactionOutcomeUnknown(err)` (`client.IsTransactionOutcomeUnknown(err)` in Go) and inspect target files before retrying, because the server commit may already have succeeded. Read-only paths are not locked, and external non-`tx` side effects are not rolled back.

### C. Least-privilege cross-agent handoff (`drive9 token issue`)

Mint a short-lived, path-scoped `fs_scoped` token when handing a workspace subtree to another agent or container. Write `--print` into a fresh private (`0700`) directory so bearer tokens never appear in tool stdout transcripts:

```bash
# Producer writes a 1-hour scoped token restricted to /project and notes the issuing server URL
TOKEN_DIR="$(mktemp -d)" && chmod 700 "$TOKEN_DIR"
(umask 077 && drive9 token issue --ttl 1h --allow /:pseudoroot --allow /project:read,list,write --print > "$TOKEN_DIR/handoff.token")
drive9 ctx show --json   # share the "server" URL alongside handoff.token over a secret channel

# Recipient registers and activates the handoff context against the issuing server URL
drive9 ctx add --name handoff --server "$SERVER_URL" --api-key "$(cat "$HANDOFF_TOKEN_FILE")"
drive9 ctx use handoff
drive9 fs ls :/project
```

`ctx add` stores its local entry as `owner`-typed (`ctx list --scoped` omits `handoff`), while the server enforces the token's `fs_scoped` path/TTL permissions and rejects `drive9 exec` (`403`)—work within the allowed subtree via `drive9 fs` or `drive9 mcp`. Revoking a token requires workspace owner credentials on the issuing machine (`drive9 token revoke --api-key-file "$TOKEN_DIR/handoff.token"` with the owner context active, or `drive9 token issue <name> ...` followed by `drive9 token revoke <name>`).

## 4. Unified Auto-Routed Runtime (`drive9 exec`, `client.exec` & `drive9/just-bash`)

Drive9 provides one execution interface over `/workspace` across CLI (`drive9 exec`), TypeScript (`client.exec`), and Go (`c.Exec`). When the connected Drive9 server has remote execution enabled (using workspace owner credentials), you do not create, mount, or clean up sandboxes manually:

- **Automatic pre-start routing (`just-bash` lightweight executor vs. Linux sandbox)**: Before starting a command, the server preflights the command, arguments, and supported literal file operands against the lightweight executor's rules and file budgets. Eligible lightweight file/text commands run immediately in the remote virtual-shell executor without starting a sandbox, while toolchains (`git`, `npm`, `pytest`, `go`) or commands exceeding lightweight preflight rules run in a full Linux sandbox (`HOME=/home/agent`, reused warm for `10m` idle by default, or clean via `--fresh`):

```bash
# Inside a local Linux/macOS FUSE mount: omit -w to auto-drain pending local writes and follow cwd
cd ~/drive9-workspace/repo
drive9 exec npm test

# Explicit remote path (-v shows the selected execution backend, working directory, and duration)
drive9 exec -v -w repo cat notes/web.txt            # passes lightweight preflight -> no sandbox startup needed
drive9 exec -v -w repo 'npm test'                   # toolchain command  -> warm or new Linux sandbox
drive9 exec --fresh --read-only -w repo 'pytest -q' # clean read-only sandbox
drive9 exec --layer agent-a -w repo 'go test ./...' # execute directly against a LayerFS branch
```

- **In-process virtual shell (`drive9/just-bash`)**: In TypeScript/Node.js agent harnesses that embed `just-bash` directly in-process, mount `new Drive9Fs(client, { root: "/repo" })` onto `MountableFs` at `/workspace` so in-process virtual bash commands and remote `drive9 exec` Linux sandboxes read and write the exact same persisted workspace files.
- **Operational boundaries**: Passing `-w <path>` (required on WebDAV mounts or outside a mount) targets remote server state directly without draining local FUSE writes—run `drive9 mount drain <mountpoint>` first if local FUSE edits are pending. Routing is decided before start and never automatically retried mid-execution (`exit 124` timeout, `exit 125` executor limit/failure, `exit 130` canceled, `exit 255` / `isRuntimeOutcomeUnknown` unconfirmed outcome—inspect `/workspace` before rerunning). Drive9 persists files under `/workspace`, not live OS background processes.
