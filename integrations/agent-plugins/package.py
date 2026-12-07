"""Build a portable directory ZIP with a local binary or a regional HTTPS server."""

import argparse
import json
import os
import re
import shutil
import tempfile
from pathlib import Path
from urllib.parse import urlsplit
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

HERE = Path(__file__).resolve().parent
PLUGIN = HERE.parents[1] / "plugins/drive9"


def validate_endpoint(endpoint):
    url = urlsplit(endpoint)
    if (
        url.scheme != "https" or not url.hostname or url.username is not None
        or url.port == 0 or url.netloc.endswith(":")
        or any(c in endpoint for c in ("?", "#", "\\"))
        or not endpoint.isprintable() or any(c.isspace() for c in endpoint)
    ):
        raise ValueError("provide an HTTPS MCP URL without credentials, query, or fragment")


def build(output, *, binary=None, endpoint=None, client_id=None, scope=None):
    manifest = json.loads((PLUGIN / "plugin.json").read_text())
    config = json.loads((PLUGIN / "mcp.json").read_text())
    skill = PLUGIN / "skills/drive9/SKILL.md"
    if endpoint is not None:
        validate_endpoint(endpoint)
        if binary is not None:
            raise ValueError("choose a local binary or a hosted endpoint")
        server = config["mcpServers"]["drive9"]
        server["url"] = endpoint
        auth = {"type": "oauth", "client": {"mode": "dcr"}}
        if client_id is not None:
            # RFC 6749 permits spaces in an opaque registered client ID.
            if not re.fullmatch(r"[ -~]+", client_id) or not client_id.strip():
                raise ValueError("provide a valid public client ID")
            auth["client"] = {"mode": "provided", "clientId": client_id, "tokenEndpointAuthMethod": "none"}
        if scope is not None:
            if not re.fullmatch(r'[!#-\x5b\x5d-~]+', scope):
                raise ValueError("provide the registered OAuth scope")
            auth["baseScopes"] = [scope]
        if client_id is not None or scope is not None:
            # Explicit portal overrides use the OpenAI extension. The default also loads in Codex CLI.
            server["extensions"] = {"com.openai": {"auth": auth}}
    elif binary is None or not binary.is_file() or client_id is not None or scope is not None:
        raise ValueError("provide a built CLI for the target desktop operating system and architecture")
    else:
        if binary.resolve() == output.resolve():
            raise ValueError("choose a ZIP path different from the executable")
        name = "drive9.exe" if binary.suffix.lower() == ".exe" else "drive9"
        config["mcpServers"]["drive9"] = {
            "type": "stdio", "command": "./bin/" + name, "args": ["mcp"], "cwd": "${PLUGIN_ROOT}",
        }
        skill = HERE.parents[1] / "skills/drive9/SKILL.md"

    # Explicit members keep worktree metadata and local credentials out of the ZIP.
    with tempfile.TemporaryDirectory(dir=output.parent) as temp:
        candidate = Path(temp) / "plugin.zip"
        with ZipFile(candidate, "w", compression=ZIP_DEFLATED) as archive:
            for path, document in [("plugin.json", manifest), ("mcp.json", config)]:
                archive.writestr(path, json.dumps(document, indent=2) + "\n")
            archive.write(skill, "skills/drive9/SKILL.md")
            archive.write(PLUGIN / "assets/icon.png", "assets/icon.png")
            if binary is not None:
                info = ZipInfo.from_file(binary, "bin/" + name)
                info.external_attr = 0o100755 << 16
                info.compress_type = ZIP_DEFLATED
                with binary.open("rb") as source, archive.open(info, "w") as target:
                    shutil.copyfileobj(source, target)
        os.replace(candidate, output)


def regional_marketplace(output, *, endpoint):
    """Create a local Codex marketplace using the selected HTTPS endpoint."""
    validate_endpoint(endpoint)
    if output.exists():
        raise ValueError("choose a new directory for the regional marketplace")
    with tempfile.TemporaryDirectory(dir=output.parent) as temp:
        marketplace = Path(temp) / "marketplace"
        index = marketplace / ".agents/plugins"
        index.mkdir(parents=True)
        shutil.copyfile(HERE.parents[1] / ".agents/plugins/marketplace.json", index / "marketplace.json")
        package = marketplace / "plugins/drive9"
        for filename in ("plugin.json", "skills/drive9/SKILL.md", "assets/icon.png"):
            dest = package / filename
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(PLUGIN / filename, dest)
        config = json.loads((PLUGIN / "mcp.json").read_text())
        config["mcpServers"]["drive9"]["url"] = endpoint
        (package / "mcp.json").write_text(json.dumps(config, indent=2) + "\n")
        marketplace.rename(output)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--binary", type=Path, help="trusted drive9 executable for the target desktop")
    mode.add_argument("--endpoint", help="actual registered public HTTPS MCP URL")
    parser.add_argument("--client-id", help="public OAuth client ID for this host")
    parser.add_argument("--scope", help="registered filesystem access scope for the hosted service")
    parser.add_argument("--marketplace", action="store_true", help="write a local Codex marketplace directory for a remote endpoint")
    args = parser.parse_args()
    try:
        if args.marketplace:
            if args.endpoint is None:
                parser.error("--marketplace requires --endpoint")
            if args.client_id is not None or args.scope is not None:
                parser.error("regional marketplaces use OAuth discovery; omit --client-id and --scope")
            regional_marketplace(args.output, endpoint=args.endpoint)
        else:
            build(args.output, binary=args.binary, endpoint=args.endpoint, client_id=args.client_id, scope=args.scope)
    except (OSError, ValueError) as exc:
        parser.exit(2, f"{exc}\n")
