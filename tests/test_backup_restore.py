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
    def run_case(self, scenario="queue"):
        lost_source = scenario in ("source", "placement-mismatch")
        archive_failure = scenario in ("archive", "missing-archive")
        mismatch = scenario == "placement-mismatch"
        conflict = scenario == "conflict"
        deleted = []
        rows = {}
        calls = []
        archived = [{"backup_id": "older", "tenant_id": "src"}]
        source_reads = []
        key_pair = lost_source or archive_failure or scenario == "wrong-marker"
        clock = [0]
        list_reads = []
        confirmations = []

        def advance(seconds):
            clock[0] += seconds

        def respond(req):
            url = urlsplit(req.full_url)
            path = url.path
            if path == "/v1/status":
                return 200, {"tenant_id": "src", "status": "active"}
            query = parse_qs(url.query)
            if key_pair:
                self.assertNotIn("projectId", query)
                self.assertNotIn("orgId", query)
                project = 123
            else:
                project = int(query["projectId"][0])
            if req.method == "DELETE":
                deleted.append((path, project))
                if path == ROOT + "/dst" and scenario.startswith("delete-"):
                    if scenario in ("delete-accepted", "delete-stuck"):
                        return 202, {"status": "deleting"}
                    return 404, {"code": "not_enabled"} if scenario == "delete-disabled" else {}
                if path == ARCHIVE and deleted.count((path, project)) == 1:
                    return 409, {}
                return 204, {}
            if path == ROOT and req.method == "POST":
                rows["src"] = dict(json.loads(req.data), project_id=project, tenant_id="src")
                if lost_source:
                    return 500, {}
                return 202, {"tenant_id": "src", "api_key": "source"}
            if path == ROOT + "/src/backups":
                if req.method == "GET":
                    return 200, {"items": archived}
                if scenario != "missing-archive":
                    archived.append({"backup_id": "bk", "tenant_id": "src"})
                if archive_failure:
                    return 500, {}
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
                if scenario == "foreign":
                    rows["dst"]["label"] = {"smoke-run": "another-run"}
                if conflict:
                    return 409, {"code": "TENANT_STATE_CONFLICT"}
                return 500, {}
            if path == ROOT and lost_source:
                item = dict(rows["src"])
                if mismatch:
                    item["project_id"] = 456
                return 200, {"tenants": [item]}
            if path == ROOT:
                self.assertEqual(project, 200)
                self.assertEqual(parse_qs(url.query)["display_name"], [rows["dst"]["display_name"]])
                list_reads.append(path)
                if scenario == "list-timeout" and len(list_reads) == 1:
                    advance(16)
                    raise TimeoutError()
                return 200, {"tenants": [rows["dst"]]}
            if path == ROOT + "/dst" and (path, 200) in deleted:
                self.assertEqual(project, 200)
                confirmations.append(path)
                if scenario == "delete-stuck" or (scenario == "delete-accepted" and len(confirmations) == 1):
                    return 200, {"status": "deleting"}
                if scenario == "delete-transient" and len(confirmations) == 1:
                    return 503, {}
                if scenario in ("delete-accepted", "delete-transient"):
                    return 404, {"code": "not_found"}
                if scenario == "delete-gone":
                    return 404, {"code": "not_found"}
                if scenario == "delete-missing-tenant":
                    return 404, {"code": "quota_backend_not_found", "error": "tenant not found"}
                if scenario == "delete-read-disabled":
                    return 404, {"code": "not_enabled", "error": "admin tenant API not enabled"}
                return 200, {"status": "active"}
            if path == ROOT + "/src":
                source_reads.append(path)
                if scenario == "wrong-marker" and len(source_reads) == 1:
                    return 200, dict(rows["src"], label={"smoke-run": "another-run"})
                if scenario == "transient" and len(source_reads) == 2:
                    return 503, {}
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
        env.update(DRIVE9_TIDBCLOUD_PUBLIC_KEY="pk", DRIVE9_TIDBCLOUD_PRIVATE_KEY="sk")
        mode = "smoke" if scenario == "wrong-marker" else "limit" if key_pair else "project"
        env["DRIVE9_TEST_BACKUP_LIMIT"] = "2"
        failure = ("provision" if lost_source else "create backup" if archive_failure else "restore")
        error = failure + (".*409" if conflict else ".*500")
        if scenario == "wrong-marker":
            error = "unexpected smoke-run marker"
        with patch.dict(os.environ, env), patch.object(sys, "argv", [
            str(CASE), mode, "https://fixture.invalid", "unused", "."
        ]), patch("urllib.request.OpenerDirector.open", open_request), patch("time.sleep", advance), \
                patch("time.monotonic", side_effect=lambda: clock[0]), \
                patch("sys.stderr", new_callable=io.StringIO) as errors:
            with self.assertRaisesRegex(AssertionError, error):
                runpy.run_path(str(CASE))
        if scenario == "wrong-marker":
            self.assertEqual(len(source_reads), 1)
            return deleted, errors.getvalue()
        self.assertEqual(calls, [] if key_pair else [200])
        scope = 123 if key_pair else 100
        self.assertNotIn((ROOT + "/src/backups/older", scope), deleted)
        if not lost_source:
            attempts = 0 if scenario == "missing-archive" else 2
            self.assertEqual(deleted.count((ARCHIVE, scope)), attempts)
        if not mismatch:
            self.assertIn((ROOT + "/src", scope), deleted)
        if scenario == "transient":
            self.assertEqual(len(source_reads), 3)
        if scenario in ("delete-accepted", "delete-transient"):
            self.assertEqual(len(confirmations), 2)
        return deleted, errors.getvalue()

    def test_accepted_source_with_foreign_marker_is_never_deleted(self):
        deleted, errors = self.run_case("wrong-marker")
        self.assertEqual(deleted, [])
        self.assertIn("unverified placement", errors)

    def test_delete_404_requires_scoped_confirmation(self):
        for scenario, expected in (("delete-disabled", "not_enabled"),
                                   ("delete-read-disabled", "not_enabled"),
                                   ("delete-missing-tenant", ""),
                                   ("delete-active", "deletion unconfirmed"),
                                   ("delete-gone", "")):
            with self.subTest(scenario=scenario):
                deleted, errors = self.run_case(scenario)
                self.assertIn((ROOT + "/dst", 200), deleted)
                if expected:
                    self.assertIn(expected, errors)
                else:
                    self.assertEqual(errors, "")

    def test_retries_expired_tenant_list_poll(self):
        deleted, errors = self.run_case("list-timeout")
        self.assertIn((ROOT + "/dst", 200), deleted)
        self.assertEqual(errors, "")

    def test_cleanup_retries_confirmation_without_repeating_delete(self):
        for scenario in ("delete-accepted", "delete-transient", "delete-stuck"):
            with self.subTest(scenario=scenario):
                deleted, errors = self.run_case(scenario)
                self.assertEqual(deleted.count((ROOT + "/dst", 200)), 1)
                if scenario == "delete-stuck":
                    self.assertIn(ROOT + "/dst", errors)
                else:
                    self.assertEqual(errors, "")

    def test_recovers_target_in_destination_project(self):
        deleted, errors = self.run_case()
        self.assertIn((ROOT + "/dst", 200), deleted)
        self.assertEqual(errors, "")

    def test_reconcile_conflict_after_provisioning(self):
        deleted, errors = self.run_case("conflict")
        self.assertIn((ROOT + "/dst", 200), deleted)
        self.assertEqual(errors, "")

    def test_retry_transient_cleanup_read(self):
        deleted, errors = self.run_case("transient")
        self.assertIn((ROOT + "/src", 100), deleted)
        self.assertEqual(errors, "")

    def test_recover_only_new_backup_after_failed_readback(self):
        _, errors = self.run_case("archive")
        self.assertEqual(errors, "")

    def test_unresolved_backup_is_reported_without_deleting_older_archives(self):
        _, errors = self.run_case("missing-archive")
        self.assertIn("unresolved backup creation", errors)

    def test_key_pair_source_uses_consistent_list_and_detail_placement(self):
        deleted, errors = self.run_case("source")
        self.assertIn((ROOT + "/src", 123), deleted)
        self.assertEqual(errors, "")
        deleted, errors = self.run_case("placement-mismatch")
        self.assertFalse(deleted)
        self.assertIn("unresolved allocation", errors)

    def test_same_name_different_owner_is_reported_and_preserved(self):
        deleted, errors = self.run_case("foreign")
        self.assertNotIn(ROOT + "/dst", [path for path, _ in deleted])
        self.assertIn("unresolved allocation", errors)


if __name__ == "__main__":
    unittest.main()
