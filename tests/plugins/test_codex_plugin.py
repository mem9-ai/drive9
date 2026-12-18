"""Verify the installed Codex plugin in a fresh home with no provider credentials."""

import json
import os
import runpy
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


class CodexPluginTest(unittest.TestCase):
    def install(self, home, source):
        codex_home = home / "codex"
        codex_home.mkdir()
        env = {
            "PATH": os.environ["PATH"],
            "HOME": str(home),
            "CODEX_HOME": str(codex_home),
        }

        def codex(*args):
            result = subprocess.run(
                ["codex", "plugin", *args, "--json"],
                cwd=home,
                env=env,
                check=True,
                capture_output=True,
                text=True,
                timeout=60,
            )
            return json.loads(result.stdout)

        codex("marketplace", "add", str(source))
        installed = codex("add", "drive9@drive9")
        self.assertEqual(installed["pluginId"], "drive9@drive9")
        package = Path(installed["installedPath"])
        self.assertTrue(package.resolve().is_relative_to(codex_home.resolve()))
        expected = json.loads((source / "plugins/drive9/mcp.json").read_text())["mcpServers"]["drive9"]
        # Installation also succeeds if the runtime silently drops an unsupported MCP declaration.
        resolved = subprocess.run(
            ["codex", "mcp", "get", "drive9", "--json"], cwd=home, env=env,
            check=True, capture_output=True, text=True, timeout=60,
        )
        transport = json.loads(resolved.stdout)["transport"]
        self.assertEqual(transport["type"], "streamable_http")
        self.assertEqual(transport["url"], expected["url"])
        return installed, package

    def test_portable_only_install(self):
        with tempfile.TemporaryDirectory() as directory:
            home = Path(directory)
            source = home / "marketplace"
            shutil.copytree(ROOT / ".agents/plugins", source / ".agents/plugins")
            shutil.copytree(
                ROOT / "plugins/drive9", source / "plugins/drive9",
                ignore=shutil.ignore_patterns(".codex-plugin", ".mcp.json"),
            )
            installed, package = self.install(home, source)
            self.assertFalse((package / ".codex-plugin").exists())
            self.assertFalse((package / ".mcp.json").exists())
            manifest = json.loads((package / "plugin.json").read_text())
            self.assertEqual(installed["version"], manifest["version"])
            for path in ("mcp.json", "skills/drive9/SKILL.md"):
                self.assertEqual((package / path).read_bytes(), (source / "plugins/drive9" / path).read_bytes())

    def test_installed_repository_plugin_uses_remote_mcp(self):
        with tempfile.TemporaryDirectory() as directory:
            installed, package = self.install(Path(directory), ROOT)
            manifest = json.loads((package / ".codex-plugin/plugin.json").read_text())
            self.assertEqual(installed["version"], manifest["version"])
            self.assertEqual(
                manifest["interface"]["displayName"], "TiDB Cloud Filesystem"
            )
            self.assertEqual(
                json.loads((package / manifest["mcpServers"]).read_text()),
                {"mcpServers": {"drive9": {"url": "https://aws-us-west-2.drive9.ai/mcp"}}},
            )
            self.assertEqual(
                (package / manifest["skills"] / "drive9/SKILL.md").read_bytes(),
                (ROOT / "plugins/drive9/skills/drive9/SKILL.md").read_bytes(),
            )
            self.assertFalse((package / ".git").exists())
            self.assertFalse((package / "cmd").exists())

    def test_install_selected_region(self):
        make_market = runpy.run_path(str(ROOT / "integrations/agent-plugins/package.py"))["regional_marketplace"]
        with tempfile.TemporaryDirectory() as directory:
            home = Path(directory)
            source = home / "regional"
            endpoint = "https://another.example/mcp"
            make_market(source, endpoint=endpoint)
            with self.assertRaises(ValueError):
                make_market(source, endpoint="https://replacement.example/mcp")
            _, package = self.install(home, source)
            server = json.loads((package / "mcp.json").read_text())["mcpServers"]["drive9"]
            self.assertEqual(server["url"], endpoint)
            self.assertEqual(server["type"], "streamable-http")
            self.assertEqual(set(server), {"type", "url"})
            self.assertFalse((package / "bin").exists())


if __name__ == "__main__":
    unittest.main()
