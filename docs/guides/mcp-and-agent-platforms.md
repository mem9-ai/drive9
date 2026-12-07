# Integrating TiDB Cloud Filesystem with MCP Hosts and Agent Skill Platforms

TiDB Cloud Filesystem ships a zero-dependency stdio **Model Context Protocol (MCP)** server (`drive9 mcp`) directly inside the `drive9` CLI binary alongside standard **Agent Skills** (`skills/drive9/SKILL.md`) and installable plugins for Claude Code and OpenAI Codex.

## Local CLI prerequisites (Claude Code and stdio hosts)

1. Run `drive9 mcp --help` to check your installed CLI. If the subcommand is missing, clone `https://github.com/mem9-ai/drive9.git` and run `make build-cli` from the repository root. From that same directory, run `export PATH="$PWD/bin:$PATH"`, and check `drive9 mcp --help` again.
2. Check the selected workspace with `drive9 ctx show`. Select an existing context with `drive9 ctx use <name>`. To provision and select a new workspace, run `drive9 create --name my-workspace` followed by `drive9 ctx use my-workspace`. Creating a context preserves any previously active one. Keep the resulting credentials in the CLI configuration.
3. To use the selected context, remove `DRIVE9_API_KEY` and `DRIVE9_VAULT_TOKEN` from the host’s launch environment and MCP configuration. Environment credentials take precedence over the active context. If you configure the MCP command yourself, you can pin it to a named context with `drive9 mcp --context <name>`.
4. After installing the plugin and selecting the workspace, start or restart the host from the prepared shell. A running MCP server keeps its startup credentials. Ask the host to list `/` and check for a file you recognize before writing.

> **Security boundary:** `drive9 mcp` exposes filesystem and search tools only (`drive9_ls`, `drive9_stat`, `drive9_read`, `drive9_write`, `drive9_append`, `drive9_mkdir`, `drive9_mv`, `drive9_rm`, `drive9_grep`, `drive9_find`). Vault secrets, admin endpoints, and delegated vault tokens are rejected. `--root <dir>` applies a client-side path prefix (server-side symlinks are still resolved by the server); for server-enforced workspace isolation, issue an `fs_scoped` token (`drive9 token issue`). Use `--read-only` to disable all write tools and `--max-read-bytes <n>` to set the hard per-call read ceiling.

---

## 1. Claude Code (Plugin Marketplace & Skills)

On Claude Code 2.1.292 or later, run this command in your terminal:

```bash
claude plugin install drive9 --marketplace mem9-ai/drive9
```

Inside a Claude Code 2.1.275 or later session, `/plugin install drive9 --marketplace mem9-ai/drive9` opens the plugin details. See the [in-session command reference](https://code.claude.com/docs/en/plugins/cli-reference#plugin-in-a-session).

Or add the MCP server directly:

```bash
claude mcp add drive9 -- drive9 mcp
```

For scoped or read-only sessions:

```bash
claude mcp add drive9-ro -- drive9 mcp --root /workspace --read-only
```

## OpenAI Codex plugin

The Codex plugin connects directly to a regional HTTPS MCP endpoint using OAuth.
Install the package for the region that holds your workspace. It does not require
the Drive9 CLI or use its selected context.

**AWS US West (Oregon)** uses `https://aws-us-west-2.drive9.ai/mcp`. Install
the repository plugin in Codex CLI 0.167.0 or later:

```sh
codex plugin marketplace add mem9-ai/drive9
codex plugin add drive9@drive9
```

**Another region:** get the HTTPS MCP endpoint for your workspace from its operator.
From a checkout of this repository, build a local marketplace in a new directory and
install it in place of the US West marketplace:

```sh
python3 integrations/agent-plugins/package.py ./drive9-regional --marketplace --endpoint "$MCP_ENDPOINT"
codex plugin marketplace add "$PWD/drive9-regional"
codex plugin add drive9@drive9
```

When switching an existing installation, remove the old plugin and marketplace
with `codex plugin remove drive9@drive9` and `codex plugin marketplace remove drive9`
before adding the new marketplace. Keep the regional marketplace directory for updates.
Run `codex mcp login drive9`, then start a new Codex session. Check the
regional host in the browser before granting filesystem access. Ask Codex to list
`/` and confirm a familiar file before writing. Switching the endpoint changes
where you connect; it does not move files between regions.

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
