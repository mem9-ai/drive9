"""Verify the installed Codex plugin in a fresh home with no provider credentials."""

import json
import os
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

    def test_installed_payload_matches_shared_tools_and_skill(self):
        with tempfile.TemporaryDirectory() as directory:
            installed, package = self.install(Path(directory), ROOT)
            manifest = json.loads((package / ".codex-plugin/plugin.json").read_text())
            self.assertEqual(installed["version"], manifest["version"])
            self.assertEqual(
                manifest["interface"]["displayName"], "TiDB Cloud Filesystem"
            )
            self.assertEqual(
                json.loads((package / manifest["mcpServers"]).read_text()),
                json.loads((ROOT / ".mcp.json").read_text()),
            )
            self.assertEqual(
                (package / manifest["skills"] / "drive9/SKILL.md").read_bytes(),
                (ROOT / "skills/drive9/SKILL.md").read_bytes(),
            )
            self.assertFalse((package / ".git").exists())
            self.assertFalse((package / "cmd").exists())


if __name__ == "__main__":
    unittest.main()
