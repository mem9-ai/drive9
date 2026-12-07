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

1. Check the CLI used by the plugin. For a repository install, run `drive9 mcp --help`. If the subcommand is missing, run `make build-cli` in a Drive9 checkout and prepend its `bin` directory to the host’s PATH. For a desktop ZIP, run `./bin/drive9 mcp --help` from the extracted plugin directory (`bin/drive9.exe` on Windows). If that binary lacks MCP, install an updated package for your platform, or rebuild the package with a compatible binary in its place. Use that same executable for the context commands below.
2. Check the local workspace with `drive9 ctx show`. If the user needs a new workspace, explain that `drive9 create` provisions one and stores its credentials locally, and get their agreement before creating it. Select the intended workspace with `drive9 ctx use <name>`.
3. To use the selected context, remove `DRIVE9_API_KEY` and `DRIVE9_VAULT_TOKEN` from the host’s launch environment and MCP configuration. If you configure the MCP command yourself, you can pin the workspace with `drive9 mcp --context <name>`. Keep raw credentials out of chat.
4. Start or restart the host after selecting a context. The running MCP server keeps its startup credentials. Ask it to list `/` and check the result against the intended workspace before writing.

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
