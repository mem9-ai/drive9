"""Run with python3 tests/test_backup_restore.py. No server or credentials required."""

import io
import json
import os
from pathlib import Path
import runpy
import sys
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit


CASE = Path(__file__).parent / "cases/drive9/api/backup_restore.py"
ROOT = "/v1/admin/tenants"
ARCHIVE = ROOT + "/src/backups/bk"


class RestoreCleanupTest(unittest.TestCase):
    def run_case(self, *, foreign=False):
        deleted = []
        rows = {}
        calls = []

        def respond(req):
            url = urlsplit(req.full_url)
            path = url.path
            if path == "/v1/status":
                return 200, {"tenant_id": "src", "status": "active"}
            project = int(parse_qs(url.query)["projectId"][0])
            if req.method == "DELETE":
                deleted.append((path, project))
                if path == ARCHIVE and deleted.count((path, project)) == 1:
                    return 409, {}
                return 204, {}
            if path == ROOT and req.method == "POST":
                rows["src"] = dict(json.loads(req.data), project_id=100, tenant_id="src")
                return 202, {"tenant_id": "src", "api_key": "source"}
            if path in (ROOT + "/src/backups", ARCHIVE):
                return (202 if req.method == "POST" else 200), {
                    "status": "ready", "backup_id": "bk", "backup_name": "fixture",
                }
            if path == ARCHIVE + "/restore-jobs":
                target = json.loads(req.data)["project_id"]
                if target == 0:
                    return 403, {}
                calls.append(target)
                # Provisioning committed, but queueing failed before a 202.
                rows["dst"] = dict(rows["src"], tenant_id="dst", project_id=target,
                                   display_name=rows["src"]["display_name"] + "-restored")
                if foreign:
                    rows["dst"]["label"] = {"smoke-run": "another-run"}
                return 500, {}
            if path == ROOT:
                self.assertEqual(project, 200)
                self.assertEqual(parse_qs(url.query)["display_name"], [rows["dst"]["display_name"]])
                return 200, {"tenants": [rows["dst"]]}
            row = rows[path.split("/")[-1]]
            self.assertEqual(project, row["project_id"])
            return 200, row

        def open_request(_, req, timeout):
            status, body = respond(req)
            resp = io.BytesIO(json.dumps(body).encode())
            resp.status = status
            return resp

        env = {"DRIVE9_TEST_BACKUP_ORG": "1", "DRIVE9_TEST_BACKUP_JWT_TOKEN": "fixture",
               "DRIVE9_TEST_SOURCE_PROJECT": "100", "DRIVE9_TEST_TARGET_PROJECT": "200"}
        with patch.dict(os.environ, env), patch.object(sys, "argv", [
            str(CASE), "project", "https://fixture.invalid", "unused", "."
        ]), patch("urllib.request.OpenerDirector.open", open_request), patch("time.sleep"), \
                patch("sys.stderr", new_callable=io.StringIO) as errors:
            with self.assertRaisesRegex(AssertionError, "restore.*500"):
                runpy.run_path(str(CASE))
        self.assertEqual(calls, [200])
        self.assertEqual(deleted.count((ARCHIVE, 100)), 2)
        self.assertIn((ROOT + "/src", 100), deleted)
        return deleted, errors.getvalue()

    def test_recovers_target_in_destination_project(self):
        deleted, errors = self.run_case()
        self.assertIn((ROOT + "/dst", 200), deleted)
        self.assertEqual(errors, "")

    def test_same_name_different_owner_is_reported_and_preserved(self):
        deleted, errors = self.run_case(foreign=True)
        self.assertNotIn(ROOT + "/dst", [path for path, _ in deleted])
        self.assertIn("unresolved allocation", errors)


if __name__ == "__main__":
    unittest.main()
