"""Exercise owner-list validation and cleanup after a lost token response."""

import io
import json
import os
from pathlib import Path
import sys
import unittest
from unittest.mock import patch
from urllib.parse import urlsplit


CASE = Path(__file__).parent / "cases/drive9/api/tokens.t"
# Execute the same Python heredoc the simulator passes to python3 -I.
SCRIPT = CASE.read_text().split("<<", 1)[1].split("\n", 1)[1].rsplit("\nPY\n", 1)[0]


class TokenListTest(unittest.TestCase):
    def run_issue(self, pages, *, response=None, expected_error="500"):
        issued, reads, deleted = [], [], []

        def respond(req):
            url = urlsplit(req.full_url)
            if req.get_header("Authorization") == "Bearer fixture-scoped":
                return 403, {}
            if req.method == "POST":
                if not req.has_header("Authorization"):
                    return 401, {}
                body = json.loads(req.data)
                if "subject" not in body:
                    return 400, {}
                issued.append(body["subject"])
                return response if response is not None else (500, {})
            if req.method == "DELETE":
                deleted.append(url.path)
                return 200, {}
            if not issued:
                return 200, {"tokens": []}
            reads.append(url.query)
            item = dict(token_id="new", key_name=issued[0], scope_kind="fs_scoped",
                        issued_by_provider="owner_key")
            return pages[len(reads) - 1](item)

        errors = self.run_script(respond, expected_error)
        self.assertEqual(len(issued), 1)
        return reads, deleted, errors

    def run_script(self, respond, expected_error):
        def urlopen(req, timeout):
            status, body = respond(req)
            response = io.BytesIO(body if isinstance(body, bytes) else json.dumps(body).encode())
            response.status = status
            return response

        with patch.dict(os.environ, API_KEY="fixture-owner"), patch.object(sys, "argv", [
            "-", "https://fixture.invalid"
        ]), patch("urllib.request.urlopen", urlopen), patch("time.sleep"), \
                patch("sys.stderr", new_callable=io.StringIO) as errors:
            with self.assertRaisesRegex((AssertionError, TimeoutError), expected_error):
                exec(compile(SCRIPT, str(CASE), "exec"), {})
        return errors.getvalue()

    def test_201_cannot_authorize_mutation_of_existing_owner(self):
        reads, deleted, errors = self.run_issue([
            lambda t: (200, {"tokens": [{"token_id": "existing-owner", "scope_kind": "owner"}, t]}),
        ], response=(201, dict(token_id="existing-owner", token="fixture-scoped", scope_kind="fs_scoped")),
            expected_error="disagrees with owner list")
        self.assertEqual(reads, [""])
        self.assertEqual(deleted, ["/v1/tokens/new"])
        self.assertEqual(errors, "")

    def test_malformed_201_recovers_only_the_verified_token(self):
        for body in (b"", {}, {"token": 42}, {"token": ""}, {"token": "fixture-scoped"}):
            with self.subTest(body=body):
                reads, deleted, errors = self.run_issue([
                    lambda t: (200, {"tokens": [{"token_id": "existing-owner", "scope_kind": "owner"}, t]}),
                ], response=(201, body), expected_error="invalid token issue response")
                self.assertEqual(reads, [""])
                self.assertEqual(deleted, ["/v1/tokens/new"])
                self.assertEqual(errors, "")

    def test_ambiguous_201_verification_is_not_retried_in_cleanup(self):
        reads, deleted, _ = self.run_issue([
            lambda t: (200, {"tokens": [t, dict(t, token_id="other")]}),
        ], response=(201, dict(token_id="new", token="fixture-scoped", scope_kind="fs_scoped")),
            expected_error="ambiguous token issue")
        self.assertEqual(reads, [""])
        self.assertEqual(deleted, [])

    def test_201_owner_list_timeout_leaves_subject_for_cleanup(self):
        with patch("time.monotonic", return_value=0) as clock:
            def unavailable(_):
                clock.return_value = 16
                return 503, {}

            reads, deleted, errors = self.run_issue([
                unavailable, lambda t: (200, {"tokens": [t]}),
            ], response=(201, dict(token_id="new", token="fixture-scoped", scope_kind="fs_scoped")),
                expected_error="unresolved token issue")
        self.assertEqual(reads, ["", ""])
        self.assertEqual(deleted, ["/v1/tokens/new"])
        self.assertEqual(errors, "")

    def run_lifecycle(self, fault, expected_error):
        issued, deleted, directories = [], [], []
        activated = False

        def respond(req):
            nonlocal activated
            path = urlsplit(req.full_url).path
            auth = req.get_header("Authorization")
            if path == "/v1/tokens/refresh":
                if auth == "Bearer secret-second":
                    return 200, {"token": "rotated", "token_id": "second"}
                if auth == "Bearer rotated" and fault != "broken-rotation":
                    return 200, {"token": "latest-second", "token_id": "second"}
                if auth == "Bearer secret-first" and activated and fault != "broken-activation":
                    return 200, {"token": "latest-first", "token_id": "first"}
                if auth == "Bearer latest-second" and fault == "revoke":
                    return 200, {}
                if auth == "Bearer latest-first" and deleted and fault == "delete":
                    return 200, {}
                return 401, {}
            if auth == "Bearer secret-first":
                return 403, {}
            if req.method == "DELETE":
                deleted.append(path)
                return 200, {"status": "ok"}
            if req.method == "GET":
                return 200, {"tokens": issued}
            if path == "/v1/tokens":
                if not auth:
                    return 401, {}
                body = json.loads(req.data)
                if "subject" not in body:
                    return 400, {}
                tid = ("first", "second")[len(issued)]
                issued.append(dict(token_id=tid, key_name=body["subject"], scope_kind="fs_scoped",
                                   issued_by_provider="owner_key"))
                return 201, dict(token_id=tid, token="secret-" + tid, scope_kind="fs_scoped")
            if path.endswith("/deactivate"):
                return 200, {"status": "disabled"}
            if path.endswith("/activate"):
                activated = True
                return 200, {"status": "active"}
            if path.endswith("/revoke"):
                self.assertEqual(json.loads(req.data)["api_key"], "latest-second")
                return 200, {"status": "ok"}
            if path.startswith("/v1/fs/"):
                directories.append(path)
                return (200 if len(directories) == 1 else 409), {}
            self.fail(path)

        self.assertEqual(self.run_script(respond, expected_error), "")
        return deleted, directories

    def test_successful_refresh_after_revoke_or_delete_retries_cleanup(self):
        deleted, _ = self.run_lifecycle("revoke", "revoked token refreshed")
        self.assertCountEqual(deleted, ["/v1/tokens/first", "/v1/tokens/second"])
        deleted, _ = self.run_lifecycle("delete", "deleted token refreshed")
        self.assertEqual(deleted, ["/v1/tokens/first"] * 2)

    def test_unusable_credentials_cannot_pass_invalidation_checks(self):
        deleted, _ = self.run_lifecycle("broken-rotation", "refresh.*401")
        self.assertCountEqual(deleted, ["/v1/tokens/first", "/v1/tokens/second"])
        deleted, _ = self.run_lifecycle("broken-activation", "refresh.*401")
        self.assertEqual(deleted, ["/v1/tokens/first"])

    def test_mkdir_conflict_preserves_existing_path(self):
        deleted, directories = self.run_lifecycle("mkdir", "mkdir.*409")
        self.assertEqual(len(directories), 2)
        self.assertEqual(deleted, ["/v1/tokens/first", directories[0]])

    def test_first_page_match_does_not_hide_secret_on_next_page(self):
        reads, deleted, errors = self.run_issue([
            lambda t: (200, {"tokens": [t], "next_offset": 1}),
            lambda t: (200, {"tokens": [{"token_id": "old", "key_name": "fixture-scoped"}]}),
        ], response=(201, dict(token_id="new", token="fixture-scoped", scope_kind="fs_scoped")),
            expected_error="owner list exposed the issued token")
        self.assertEqual(reads, ["", "offset=1"])
        self.assertEqual(deleted, ["/v1/tokens/new"])
        self.assertEqual(errors, "")

    def test_restart_scan_after_transient_page_and_empty_list(self):
        reads, deleted, errors = self.run_issue([
            lambda t: (200, {"tokens": [t], "next_offset": 1}),
            lambda t: (503, {}),
            lambda t: (200, {"tokens": []}),
            lambda t: (200, {"tokens": [{"token_id": "old"}], "next_offset": 1}),
            lambda t: (200, {"tokens": [t]}),
        ])
        self.assertEqual(reads, ["", "offset=1", "", "", "offset=1"])
        self.assertEqual(deleted, ["/v1/tokens/new"])
        self.assertEqual(errors, "")

    def test_ambiguous_or_malformed_scan_stops_immediately(self):
        for page in (lambda t: (200, {"tokens": [t, dict(t, token_id="other")]}),
                     lambda t: (200, {"tokens": [t], "next_offset": 0}),
                     lambda t: (200, {"tokens": [t, {}]})):
            reads, deleted, errors = self.run_issue([page])
            self.assertEqual(reads, [""])
            self.assertEqual(deleted, [])
            self.assertIn("cleanup failed", errors)


if __name__ == "__main__":
    unittest.main()
