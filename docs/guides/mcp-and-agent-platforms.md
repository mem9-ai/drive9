# Integrating TiDB Cloud Filesystem with MCP Hosts and Agent Skill Platforms

TiDB Cloud Filesystem ships a zero-dependency stdio **Model Context Protocol (MCP)** server (`drive9 mcp`) directly inside the `drive9` CLI binary alongside standard **Agent Skills** (`skills/drive9/SKILL.md`) and installable plugins for Claude Code and OpenAI Codex.

## Prerequisites

1. Run `drive9 mcp --help` to check your installed CLI. If the subcommand is missing, build the CLI with `make build-cli` and put `bin/drive9` on PATH before starting the host.
2. Check the selected workspace with `drive9 ctx show`. Select an existing context with `drive9 ctx use <name>`. To provision a new workspace, run `drive9 create` in your terminal. Keep the resulting credentials in the CLI configuration.
3. After installation, ask the host to list `/`. Success confirms both the MCP connection and access to the selected workspace.

> **Security boundary:** `drive9 mcp` exposes filesystem and search tools only (`drive9_ls`, `drive9_stat`, `drive9_read`, `drive9_write`, `drive9_append`, `drive9_mkdir`, `drive9_mv`, `drive9_rm`, `drive9_grep`, `drive9_find`). Vault secrets, admin endpoints, and delegated vault tokens are rejected. `--root <dir>` applies a client-side path prefix (server-side symlinks are still resolved by the server); for server-enforced workspace isolation, issue an `fs_scoped` token (`drive9 token issue`). Use `--read-only` to disable all write tools and `--max-read-bytes <n>` to set the hard per-call read ceiling.

---

## 1. Claude Code (Plugin Marketplace & Skills)

Install from the repository in Claude Code:

```bash
/plugin install drive9 --marketplace mem9-ai/drive9
```

Or add the MCP server directly:

```bash
claude mcp add drive9 -- drive9 mcp
```

For scoped or read-only sessions:

```bash
claude mcp add drive9-ro -- drive9 mcp --root /workspace --read-only
```

## OpenAI Codex plugin

Install a CLI build that includes `drive9 mcp` on your PATH and select a
TiDB Cloud Filesystem context as described above. In Codex CLI 0.167.0, add the
Git marketplace and install its plugin:

```bash
codex plugin marketplace add mem9-ai/drive9
codex plugin add drive9@drive9
```

During development, pass the absolute path to your checkout in place of
`mem9-ai/drive9`. Start a new Codex session. The installed plugin loads the
`drive9:drive9` skill and starts the `drive9` MCP server over stdio. Ask Codex
to list a directory in your selected filesystem or read an existing file.

## 2. Cursor, Claude Desktop, and Windsurf

Add TiDB Cloud Filesystem to your MCP host configuration (`~/.cursor/mcp.json`, `claude_desktop_config.json`, or Windsurf's MCP config):

```json
{
  "mcpServers": {
    "drive9": {
      "command": "drive9",
      "args": ["mcp"]
    }
  }
}
```

To pass credentials explicitly instead of using `~/.drive9/config`, supply environment variables through your host's secret manager (note: if an active context in `~/.drive9/config` defines its own `server` URL, that active context's `server` takes precedence over `DRIVE9_SERVER`; use `--context` or an isolated config when targeting another server):

```json
{
  "mcpServers": {
    "drive9": {
      "command": "drive9",
      "args": ["mcp", "--root", "/workspace"],
      "env": {
        "DRIVE9_SERVER": "https://api.drive9.ai",
        "DRIVE9_API_KEY": "<your-owner-or-fs-scoped-key>"
      }
    }
  }
}
```

## 3. VS Code (`.vscode/mcp.json`)

VS Code uses the top-level `"servers"` key with `"type": "stdio"`:

```json
{
  "servers": {
    "drive9": {
      "type": "stdio",
      "command": "drive9",
      "args": ["mcp"]
    }
  }
}
```

## 4. Agent Skills (`skills.sh`, Codex, Cursor, OpenClaw / ClawHub)

`skills/drive9/SKILL.md` follows the cross-platform Agent Skills directory layout:

- **skills.sh**: `npx skills add mem9-ai/drive9 --skill drive9`
- **ClawHub (OpenClaw)**: validate and publish `./skills/drive9` via `clawhub publish ./skills/drive9` (requires explicit maintainer approval and login).

## 5. Official MCP Registry, Smithery, and Glama

Once a public container image or package wrapper for the `drive9` CLI is published on a supported registry (such as GHCR/Docker Hub or npm), maintainers can publish to `registry.modelcontextprotocol.io` with `mcp-publisher` referencing `drive9 mcp` over `stdio`.
