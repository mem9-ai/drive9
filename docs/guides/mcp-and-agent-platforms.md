# Integrating Drive9 with MCP Hosts and Agent Skill Platforms

Drive9 ships a zero-dependency stdio **Model Context Protocol (MCP)** server (`drive9 mcp`) directly inside the `drive9` CLI binary alongside standard **Agent Skills** (`skills/drive9/SKILL.md`) and **Claude Code Plugin** manifests (`.claude-plugin/`).

## Prerequisites

1. Install the `drive9` CLI (`curl -fsSL https://drive9.ai/install.sh | sh`) or build from source (`make build-cli`).
2. Provision or select an owner or `fs_scoped` context:

```bash
drive9 create
# or verify an existing context:
drive9 ctx show
```

> **Security boundary:** `drive9 mcp` exposes filesystem and search tools only (`drive9_ls`, `drive9_stat`, `drive9_read`, `drive9_write`, `drive9_append`, `drive9_mkdir`, `drive9_mv`, `drive9_rm`, `drive9_grep`, `drive9_find`). Vault secrets, admin endpoints, and delegated vault tokens are rejected. Use `--root <dir>` and `--read-only` to scope untrusted or read-only agent workflows.

---

## 1. Claude Code (Plugin Marketplace & Skills)

Install directly from this repository once published:

```bash
/plugin marketplace add mem9-ai/drive9
/plugin install drive9@drive9
```

Or add the MCP server directly:

```bash
claude mcp add drive9 -- drive9 mcp
```

For scoped or read-only sessions:

```bash
claude mcp add drive9-ro -- drive9 mcp --root /workspace --read-only
```

## 2. Cursor, Claude Desktop, Windsurf, and VS Code

Add Drive9 to your MCP host configuration (`~/.cursor/mcp.json`, `claude_desktop_config.json`, or `.vscode/mcp.json`):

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

To pass credentials explicitly instead of using `~/.drive9/config`, supply environment variables through your host's secret manager:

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

## 3. Agent Skills (`skills.sh`, Codex, Cursor, OpenClaw / ClawHub)

`skills/drive9/SKILL.md` follows the cross-platform Agent Skills directory layout:

- **skills.sh**: `npx skills add mem9-ai/drive9 --skill drive9`
- **ClawHub (OpenClaw)**: validate and publish `./skills/drive9` via `clawhub publish ./skills/drive9` (requires explicit maintainer approval and login).

## 4. Official MCP Registry, Smithery, and Glama

Once a public container image or package wrapper for the `drive9` CLI is published on a supported registry (such as GHCR/Docker Hub or npm), maintainers can publish to `registry.modelcontextprotocol.io` with `mcp-publisher` referencing `drive9 mcp` over `stdio`.
