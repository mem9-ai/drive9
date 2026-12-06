import json
import runpy
import tempfile
import unittest
from pathlib import Path
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parents[2]
PLUGIN = ROOT / "plugins/drive9"
build = runpy.run_path(str(ROOT / "integrations/agent-plugins/package.py"))["build"]


class PackageTest(unittest.TestCase):
    def test_portable_identity_and_transport_match_repository_plugin(self):
        legacy = json.loads((PLUGIN / ".codex-plugin/plugin.json").read_text())
        portable = json.loads((PLUGIN / "plugin.json").read_text())
        for field in ("name", "version", "interface"):
            value = portable["extensions"]["com.openai"] if field == "interface" else portable
            self.assertEqual(value[field], legacy[field])
        servers = json.loads((PLUGIN / "mcp.json").read_text())["mcpServers"]
        self.assertEqual(servers["drive9"], {"type": "stdio", **json.loads((ROOT / ".mcp.json").read_text())["mcpServers"]["drive9"]})

    def test_directory_fields(self):
        manifest = json.loads((PLUGIN / "plugin.json").read_text())
        settings = manifest["extensions"]["com.openai"]
        listing = settings["interface"]
        self.assertLessEqual(len(listing["shortDescription"]), 30)
        for key in ("websiteURL", "supportURL", "privacyPolicyURL", "termsOfServiceURL"):
            self.assertTrue(listing[key].startswith("https://"), key)
        for asset in (listing["logo"], settings["onboardingSkill"]):
            self.assertTrue((PLUGIN / asset).is_file(), asset)
        cases = settings["review"]["test_cases"]
        self.assertEqual(len(cases["positive"]), 5)
        self.assertEqual(len(cases["negative"]), 3)

    def test_local_and_hosted_archives(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            binary = root / "drive9"
            binary.write_bytes(b"fixture")
            output = root / "plugin.zip"
            build(output, binary=binary)
            with ZipFile(output) as archive:
                config = json.loads(archive.read("mcp.json"))["mcpServers"]["drive9"]
                self.assertEqual(config["command"], "./bin/drive9")
                self.assertEqual(config["cwd"], "${PLUGIN_ROOT}")
                self.assertEqual(archive.read("bin/drive9"), binary.read_bytes())
                self.assertTrue(archive.getinfo("bin/drive9").external_attr >> 16 & 0o111)
            build(output, endpoint="https://filesystem.example/mcp", client_id="pilot", scope="files")
            with ZipFile(output) as archive:
                self.assertEqual(set(archive.namelist()), {"plugin.json", "mcp.json", "assets/icon.png", "skills/drive9/SKILL.md"})
                config = json.loads(archive.read("mcp.json"))["mcpServers"]["drive9"]
                self.assertEqual(config["type"], "streamable-http")
                self.assertEqual(config["extensions"]["com.openai"]["auth"]["client"]["clientId"], "pilot")
                self.assertIn(b"authorization screen", archive.read("skills/drive9/SKILL.md"))
                self.assertEqual(config["extensions"]["com.openai"]["auth"]["baseScopes"], ["files"])
                self.assertNotIn("command", config)

    def test_incomplete_configuration_preserves_existing_archive(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "plugin.zip"
            output.write_bytes(b"previous")
            invalid = [
                ("http://filesystem.example", "pilot", "files"),
                ("https://user@filesystem.example", "pilot", "files"),
                ("https://filesystem.example/mcp?token=example", "pilot", "files"),
                ("https://filesystem.example/mcp", "", "files"),
                ("https://filesystem.example/mcp", "pilot", ""),
                ("https://filesystem.example/mcp", "pilot", "two scopes"),
            ]
            for url, client, scope in invalid:
                with self.subTest(url=url, scope=scope), self.assertRaises(ValueError):
                    build(output, endpoint=url, client_id=client, scope=scope)
                self.assertEqual(output.read_bytes(), b"previous")


if __name__ == "__main__":
    unittest.main()
