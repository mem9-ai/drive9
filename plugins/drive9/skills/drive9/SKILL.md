---
name: drive9
description: Drive9 (TiDB Cloud Filesystem) provides persistent, multi-mount cloud workspaces for AI agents. Mount shared workspaces across sandboxes, branch isolated multi-agent attempts with LayerFS, delegate path-scoped tokens, run remote sandbox commands via drive9 exec, or connect over stdio MCP.
metadata:
  version: 0.3.0
  homepage: https://drive9.ai
  repository: https://github.com/mem9-ai/drive9
---

# Drive9 (TiDB Cloud Filesystem)

Drive9 is an open-source (Apache-2.0) persistent workspace filesystem and runtime layer for AI agents, built on TiDB and object storage. Files stored in Drive9 survive context resets, container restarts, multi-sandbox fan-out, and cross-agent handoffs.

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

## Multi-Mount Shared Workspaces

Mount a persistent Drive9 workspace locally or inside multiple sandboxes simultaneously. Linux defaults to FUSE; macOS and Windows default to WebDAV unless `--mode=fuse` is specified on macOS (with FUSE installed):

```bash
# Linux FUSE mount (default; on macOS with FUSE installed, add --mode=fuse)
mkdir -p ~/drive9-workspace
drive9 mount :/ ~/drive9-workspace

# Flush FUSE writeback buffers before handoff or unmount (FUSE mounts only)
drive9 mount drain ~/drive9-workspace
drive9 umount --require-drain ~/drive9-workspace

# Default macOS WebDAV mount (no writeback drain command needed)
drive9 mount :/ ~/drive9-workspace
drive9 umount ~/drive9-workspace

# Default Windows WebDAV mount (requires a drive letter such as X:)
drive9 mount :/ X:
drive9 umount X:
```

- **Default shared mode (`--exclusive=false`)**: Safe when a laptop mount, cloud sandboxes, and out-of-band `drive9 fs` / MCP / SDK calls share the same workspace. Best for human-agent handoffs and parallel workers writing to disjoint subdirectories (e.g. `:/runs/job-1/worker-a/`, `:/runs/job-1/worker-b/`). Concurrent edits to the exact same file do not auto-merge.
- **Read-only & sole-writer flags (FUSE only)**: Pass `--read-only` for pure reader sandboxes on FUSE mounts (Linux default, or macOS with `--mode=fuse` and FUSE installed; default macOS/Windows WebDAV rejects `--read-only`). Pass `--exclusive` (FUSE only) only when a single FUSE mount is guaranteed to be the sole writer with no external API/CLI mutations.

## Multi-Agent Collaboration: LayerFS Branches & Scoped Handoffs

### 1. Isolated parallel attempts (`drive9 fs layer`)

When multiple agents modify overlapping files (such as competing code fixes), give each agent an isolated Copy-on-Write LayerFS branch instead of writing to the same path on Main (place flags before the base path `:/`):

```bash
drive9 fs layer create --name agent-a :/
drive9 fs layer create --name agent-b :/

# Read/write through a layer via CLI on any OS, or via FUSE (--layer requires FUSE)
drive9 fs cp --layer agent-a ./fix.patch :/repo/fix.patch
drive9 mount --layer agent-a ./work-a          # Linux FUSE (add --mode=fuse on macOS)

# Inspect, merge with server-side conflict detection, or discard
drive9 fs layer inspect agent-a
drive9 fs layer merge agent-a
drive9 fs layer rm agent-b
```

### 2. Least-privilege cross-agent handoff (`drive9 token issue`)

Mint a short-lived, path-scoped `fs_scoped` token when handing a workspace subtree to another agent or container. Write `--print` into a fresh private (`0700`) directory so bearer tokens never appear in tool stdout transcripts or inherit permissive permissions from an existing file:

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

`ctx add` stores its local entry as `owner`-typed (`ctx list --scoped` omits `handoff`, and local expiry is not tracked), while the server still enforces the token's `fs_scoped` path/TTL permissions and rejects `drive9 exec --fresh` (`403`)—work within the allowed subtree via `drive9 fs` or `drive9 mcp`. Revoking a token requires workspace owner credentials on the issuing machine: run `drive9 token revoke --api-key-file "$TOKEN_DIR/handoff.token"` with the owner context active (or name the token on issue, `drive9 token issue <name> ...`, and run `drive9 token revoke <name>`).

### 3. Atomic multi-file staging in SDKs (`client.transaction` / `Client.Transaction`)

When building in TypeScript (`npm install drive9`, `v0.5.0+`) or Go (`github.com/mem9-ai/drive9/pkg/client`) and publishing multiple related files together, use `client.transaction(async (tx) => { ... })` (or `cli.Transaction(ctx, func(ctx context.Context, tx *client.Tx) error { ... })`). Staged mutations run on an isolated LayerFS view and commit in one server-side database transaction:

- Callback errors and `409 MERGE_CONFLICT` rejections (checked across modified paths and required parent directories) never commit to `main` and trigger immediate Layer deletion (if cleanup deletion fails, a cleanup error is reported and the isolated Layer remains uncommitted until its server lease expires).
- If a network timeout or 5xx occurs *after* merge dispatch, catch `isTransactionOutcomeUnknown(err)` (`client.IsTransactionOutcomeUnknown(err)` in Go) and inspect target files before retrying, because the server commit may already have succeeded. Read-only paths are not locked, and external non-`tx` side effects are not rolled back.

## Remote Workspace Execution (`drive9 exec`)

When the connected Drive9 server has remote execution enabled (using workspace owner credentials), run commands in a disposable cloud executor/sandbox mounted against `/workspace`:

```bash
# Inside a local Linux/macOS FUSE mount: omit -w to auto-drain local writeback and infer cwd
cd ~/drive9-workspace/repo
drive9 exec npm test

# Explicit remote workspace path (required on WebDAV or without a local mount; skips local mount drain)
drive9 exec --fresh --read-only -w repo 'pytest -q'
drive9 exec --layer agent-a -w repo 'go test ./...'
```

Note: Passing `-w <path>` targets the remote server path directly and skips local FUSE mount discovery and automatic writeback drain—run `drive9 mount drain <mountpoint>` first if you have unflushed local FUSE edits before calling `drive9 exec -w ...`.

## When to Use Drive9

- **Cross-session & cross-sandbox persistence**: Keep datasets, repos, build artifacts, and plans alive across ephemeral containers and agent handoffs.
- **Parallel multi-agent workflows**: Use default shared mounts with disjoint subdirectories for map-reduce/research fan-out, and `drive9 fs layer` branches when agents edit overlapping files.
- **Least-privilege delegation**: Always require server-enforced `fs_scoped` tokens (`drive9 token issue`) for untrusted subagents or external containers; `--root <dir>` on `drive9 mcp` is a client-side convenience prefix for trusted specialized subagents only, not an isolation boundary.
