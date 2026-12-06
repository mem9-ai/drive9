---
name: drive9
description: TiDB Cloud Filesystem provides persistent, searchable storage for AI agents. Store, read, mount, and semantically search files across sessions and agent handoffs using the drive9 CLI or native drive9 MCP server.
metadata:
  version: 0.3.0
  homepage: https://drive9.ai
  repository: https://github.com/mem9-ai/drive9
---

# TiDB Cloud Filesystem

TiDB Cloud Filesystem is a persistent, searchable network filesystem for AI agents built on TiDB and S3. Files written to TiDB Cloud Filesystem survive context resets, container restarts, and cross-agent handoffs.

## Setup

Start with the installed plugin's list tool. If it can list `/`, the workspace is ready. Otherwise run `drive9 mcp --help` in the local terminal to check that the installed CLI supports MCP. Install a compatible CLI from [Drive9](https://drive9.ai) or build it from the repository root with `make build-cli` and add the checkout’s `bin` directory to the start of PATH. Restart the host after changing PATH.

Check the active workspace with `drive9 ctx show` in the terminal. If the user needs a new workspace, explain that `drive9 create` provisions one and stores credentials locally, and get their agreement before creating it. Run `drive9 ctx use <name>` with the new context name before starting the host in that workspace. Keep credentials in the local CLI configuration; never request or display raw keys in chat. Confirm setup by listing the root directory again.

## Native MCP Server

If your host supports the Model Context Protocol (Claude Code, Claude Desktop, Cursor, Windsurf, VS Code, or Kimi), start the built-in stdio MCP server:

```bash
drive9 mcp
```

Optional safety flags:

- `--context <name>`: pin to a specific owner or `fs_scoped` context
- `--root <dir>`: client-side path prefix for file operations (for example `/workspace`); server-side symlinks follow server resolution, so use an `fs_scoped` token for server-enforced workspace isolation
- `--read-only`: expose only read-only tools (`drive9_ls`, `drive9_stat`, `drive9_read`, `drive9_grep`, `drive9_find`)
- `--max-read-bytes <n>`: default and maximum byte cap enforced on every `drive9_read` call (default `262144`)

Exposed MCP tools: `drive9_ls`, `drive9_stat`, `drive9_read`, `drive9_write`, `drive9_append`, `drive9_mkdir`, `drive9_mv`, `drive9_rm`, `drive9_grep`, `drive9_find`. Vault secrets and admin endpoints are never exposed over MCP.

## CLI Quick Reference

Remote paths use a leading `:` prefix (for example `:/notes/plan.md`). Parent directories are created automatically.

```bash
# Contexts
drive9 ctx show
drive9 ctx ls
drive9 ctx use <name>

# File operations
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

# Local FUSE mount
drive9 mount :/workspace ~/drive9-workspace
drive9 umount ~/drive9-workspace
```

## When to Use drive9

- **Persist deliverables and handoff state**: Save reports, configs, plans, or intermediate artifacts to TiDB Cloud Filesystem so later sessions or other agents can continue without redoing work.
- **Retrieve prior work**: Prefer `drive9_grep` / `drive9 fs grep` for conceptual natural-language lookup and `drive9_find` / `drive9 fs find` for filename, tag, date, or size filters.
- **Keep scopes narrow**: When running unattended agents, prefer an `fs_scoped` token (`drive9 token issue`) or `drive9 mcp --root <dir> [--read-only]`.
