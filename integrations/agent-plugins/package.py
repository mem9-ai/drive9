"""Build a portable directory ZIP with a local binary or a registered HTTPS server."""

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


def build(output, *, binary=None, endpoint=None, client_id=None, scope=None):
    manifest = json.loads((PLUGIN / "plugin.json").read_text())
    config = json.loads((PLUGIN / "mcp.json").read_text())
    skill = PLUGIN / "skills/drive9/SKILL.md"
    if endpoint is not None:
        url = urlsplit(endpoint)
        if (
            url.scheme != "https" or not url.hostname or url.username is not None
            or url.port == 0 or url.netloc.endswith(":")
            or any(c in endpoint for c in ("?", "#", "\\"))
            or not endpoint.isprintable() or any(c.isspace() for c in endpoint)
        ):
            raise ValueError("provide an HTTPS MCP URL without credentials, query, or fragment")
        # Client IDs are opaque. RFC 6749 allows ASCII spaces in a registered ID.
        if not re.fullmatch(r"[ -~]+", client_id or "") or not client_id.strip() or binary is not None:
            raise ValueError("the hosted package requires a public client ID and no binary")
        # RFC 6749 scope-token is visible ASCII excluding double quote and backslash.
        if not re.fullmatch(r"[!#-\x5b\x5d-~]+", scope or ""):
            raise ValueError("provide the registered OAuth scope")
        config["mcpServers"]["drive9"] = {
            "type": "streamable-http",
            "url": endpoint,
            "extensions": {"com.openai": {"auth": {
                "type": "oauth",
                "client": {"mode": "provided", "clientId": client_id, "tokenEndpointAuthMethod": "none"},
                "baseScopes": [scope],
            }}},
        }
        skill = HERE / "web-skill/SKILL.md"
    elif binary is None or not binary.is_file() or client_id is not None or scope is not None:
        raise ValueError("provide a built CLI for the target desktop operating system and architecture")
    else:
        if binary.resolve() == output.resolve():
            raise ValueError("choose a ZIP path different from the executable")
        name = "drive9.exe" if binary.suffix.lower() == ".exe" else "drive9"
        config["mcpServers"]["drive9"].update(command="./bin/" + name, cwd="${PLUGIN_ROOT}")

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


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--binary", type=Path, help="trusted drive9 executable for the target desktop")
    mode.add_argument("--endpoint", help="actual registered public HTTPS MCP URL")
    parser.add_argument("--client-id", help="public OAuth client ID for this host")
    parser.add_argument("--scope", help="registered filesystem access scope for the hosted service")
    args = parser.parse_args()
    try:
        build(args.output, binary=args.binary, endpoint=args.endpoint, client_id=args.client_id, scope=args.scope)
    except (OSError, ValueError) as exc:
        parser.exit(2, f"{exc}\n")
