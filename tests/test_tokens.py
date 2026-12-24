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
    def run_issue(self, pages, *, lost_response=True, expected_error="500"):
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
                if lost_response:
                    return 500, {}
                return 201, dict(token_id="new", token="fixture-scoped", scope_kind="fs_scoped")
            if req.method == "DELETE":
                deleted.append(url.path)
                return 200, {}
            if not issued:
                return 200, {"tokens": []}
            reads.append(url.query)
            item = dict(token_id="new", key_name=issued[0], scope_kind="fs_scoped",
                        issued_by_provider="owner_key")
            return pages[len(reads) - 1](item)

        def urlopen(req, timeout):
            status, body = respond(req)
            response = io.BytesIO(json.dumps(body).encode())
            response.status = status
            return response

        with patch.dict(os.environ, API_KEY="fixture-owner"), patch.object(sys, "argv", [
            "-", "https://fixture.invalid"
        ]), patch("urllib.request.urlopen", urlopen), patch("time.sleep"), \
                patch("sys.stderr", new_callable=io.StringIO) as errors:
            with self.assertRaisesRegex(AssertionError, expected_error):
                exec(compile(SCRIPT, str(CASE), "exec"), {})
        self.assertEqual(len(issued), 1)
        return reads, deleted, errors.getvalue()

    def test_first_page_match_does_not_hide_secret_on_next_page(self):
        reads, deleted, errors = self.run_issue([
            lambda t: (200, {"tokens": [t], "next_offset": 1}),
            lambda t: (200, {"tokens": [{"token_id": "old", "key_name": "fixture-scoped"}]}),
        ], lost_response=False, expected_error="owner list exposed the issued token")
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
