import base64
import hashlib
import json
import os
import re
import secrets
import sqlite3
import tempfile
import threading
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlsplit

from cryptography.fernet import Fernet
from flask import Flask, jsonify, request
from werkzeug.serving import make_server

from integrations.genspark.connector import (
    Failure,
    RejectedProvision,
    WorkspaceDrive,
    make_app,
    stdio_tool,
)


class DriveFixture:
    def __init__(self):
        self.calls = 0
        self.keys = {}
        self.files = {}
        self.error = None

    def provision(self):
        self.calls += 1
        if self.error:
            raise self.error
        return str(self.calls), secrets.token_urlsafe()

    def project_key(self, owner, *, subject, prefix):
        assert (subject, prefix) == ("genspark", "/genspark")
        key = secrets.token_urlsafe()
        self.keys[key] = owner
        return key

    def dispatch(self, key, msg):
        files = self.files.setdefault(self.keys[key], {})
        params = msg["params"]
        args = params["arguments"]
        if params["name"] == "drive9_write":
            files[args["path"]] = args["content"]
        return {"jsonrpc": "2.0", "id": msg["id"], "result": files.get(args["path"])}


class ConnectorTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.db = str(Path(temp.name) / "connector.db")
        self.drive = DriveFixture()
        self.origin = "https://connector.example"
        self.callback = "https://client.example/cb"
        self.cipher = Fernet(Fernet.generate_key())
        self.client = make_app(
            self.db,
            self.cipher,
            secrets.token_urlsafe(),
            self.origin,
            "pilot",
            self.callback,
            self.drive,
            self.drive.dispatch,
        ).test_client()

    def post(self, path, **kwargs):
        return self.client.post(path, base_url=self.origin, **kwargs)

    def code(self, user):
        verifier = secrets.token_urlsafe(48)
        challenge = (
            base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest())
            .decode()
            .rstrip("=")
        )
        args = {
            "client_id": "pilot",
            "redirect_uri": self.callback,
            "response_type": "code",
            "code_challenge": challenge,
            "code_challenge_method": "S256",
            "state": "opaque",
        }
        login = {"REMOTE_USER": user}
        page = self.client.get(
            "/authorize",
            base_url=self.origin,
            query_string=args,
            environ_overrides=login,
        )
        self.assertEqual(page.status_code, 200)
        self.assertIn("<h1>Connect TiDB Cloud Filesystem</h1>", page.text)
        csrf = re.search(r'name="csrf" value="([^"]+)"', page.text)[1]
        approved = self.post("/authorize", data={"csrf": csrf}, environ_overrides=login)
        self.assertEqual(approved.status_code, 302)
        params = parse_qs(urlsplit(approved.location).query)
        self.assertEqual(params["state"], ["opaque"])
        return {
            "client_id": "pilot",
            "redirect_uri": self.callback,
            "grant_type": "authorization_code",
            "code": params["code"][0],
            "code_verifier": verifier,
        }

    def grant(self, user):
        r = self.post("/token", data=self.code(user))
        self.assertEqual(r.status_code, 200, r.text)
        return r.json

    def call(self, token, content=None, path="/sample"):
        headers = {
            "Authorization": "Bearer " + token,
            "MCP-Protocol-Version": "2025-06-18",
        }
        args = {"path": path}
        if content is not None:
            args["content"] = content
        name = "drive9_read" if content is None else "drive9_write"
        return self.post(
            "/mcp",
            headers=headers,
            json={
                "id": 1,
                "jsonrpc": "2.0",
                "method": "tools/call",
                "params": {"name": name, "arguments": args},
            },
        )

    def refresh(self, token):
        return self.post(
            "/token",
            data={
                "client_id": "pilot",
                "grant_type": "refresh_token",
                "refresh_token": token,
            },
        )

    def test_two_users_and_reauthorization(self):
        a = self.grant("A")["access_token"]
        self.assertEqual(self.call(a, "proof").status_code, 200)
        b = self.grant("B")["access_token"]
        self.assertIsNone(self.call(b).json["result"])
        self.assertEqual(
            self.call(self.grant("A")["access_token"]).json["result"], "proof"
        )
        self.assertEqual(self.drive.calls, 2)
        self.assertEqual(self.call(b, path="../other").status_code, 403)

    def test_pkce_and_one_time_code(self):
        f = self.code("A")
        self.assertEqual(
            self.post(
                "/token", data=dict(f, code_verifier=secrets.token_urlsafe(48))
            ).status_code,
            400,
        )
        self.assertEqual(self.drive.calls, 0)
        self.assertEqual(self.post("/token", data=f).status_code, 200)
        self.assertEqual(self.post("/token", data=f).status_code, 400)

    def setup_workspace_exchange(self):
        drive = WorkspaceDrive(
            "https://api.example", secrets.token_urlsafe(), secrets.token_urlsafe()
        )
        self.client = make_app(
            self.db,
            self.cipher,
            secrets.token_urlsafe(),
            self.origin,
            "pilot",
            self.callback,
            drive,
            self.drive.dispatch,
        ).test_client()
        owner = secrets.token_urlsafe()
        provisioned = Mock(status_code=202, ok=True)
        provisioned.json.return_value = {"tenant_id": "pilot-tenant", "api_key": owner}
        issued = Mock(status_code=200, ok=True)
        issued.json.return_value = {"token": secrets.token_urlsafe()}
        return provisioned, issued

    def test_first_exchange_waits_for_directory_and_token(self):
        provisioned, issued = self.setup_workspace_exchange()
        busy = Mock(status_code=503, ok=False)
        with (
            patch("requests.request", side_effect=[provisioned, busy, issued]) as api,
            patch("requests.post", side_effect=[busy, Mock(status_code=200)]) as mkdir,
            patch("integrations.genspark.connector.time.sleep") as sleep,
        ):
            grant = self.grant("alice")
        self.assertIn("access_token", grant)
        self.assertEqual(mkdir.call_count, 2)
        self.assertEqual(sleep.call_count, 2)
        self.assertEqual(
            [urlsplit(c.args[1]).path for c in api.call_args_list],
            ["/v1/admin/tenants", "/v1/tokens", "/v1/tokens"],
        )

    def test_unready_exchange_expires_and_reuses_allocation(self):
        provisioned, issued = self.setup_workspace_exchange()
        code = self.code("alice")
        busy = Mock(status_code=503)
        with (
            patch("requests.request", side_effect=[provisioned, issued]) as api,
            patch("requests.post", side_effect=[busy, busy, Mock(status_code=200)]),
        ):
            with (
                patch(
                    "integrations.genspark.connector.time.monotonic",
                    side_effect=[0, 7, 8],
                ),
                patch("integrations.genspark.connector.time.sleep") as sleep,
            ):
                response = self.post("/token", data=code)
            self.assertEqual(response.status_code, 503)
            self.assertIn("not ready", response.json["error"])
            sleep.assert_called_once_with(1)
            self.assertEqual(api.call_count, 1)
            self.assertEqual(self.post("/token", data=code).status_code, 200)
            self.assertEqual(self.post("/token", data=code).status_code, 400)
        self.assertEqual(
            [urlsplit(c.args[1]).path for c in api.call_args_list],
            ["/v1/admin/tenants", "/v1/tokens"],
        )

    def test_allocation_unknown_not_replayed(self):
        self.drive.error = Failure(502, "ambiguous")
        f = self.code("A")
        self.assertEqual(self.post("/token", data=f).status_code, 502)
        self.drive.error = None
        self.assertEqual(self.post("/token", data=f).status_code, 503)
        self.assertEqual(self.drive.calls, 1)

    def test_definitive_decline_is_retryable(self):
        self.drive.error = RejectedProvision(
            503, "billing-enabled organization required"
        )
        f = self.code("A")
        r = self.post("/token", data=f)
        self.assertEqual(r.status_code, 503)
        self.assertIn("billing-enabled", r.json["error"])
        self.drive.error = None
        self.assertEqual(self.post("/token", data=f).status_code, 200)

    def test_billing_precheck_response_allows_new_consent(self):
        provisioned, issued = self.setup_workspace_exchange()
        declined = Mock(status_code=502, ok=False)
        declined.json.return_value = {"error": "TiDB Cloud billing plan lookup failed"}
        with (
            patch(
                "requests.request", side_effect=[declined, provisioned, issued]
            ) as api,
            patch("requests.post", return_value=Mock(status_code=200)),
        ):
            first = self.post("/token", data=self.code("A"))
            self.assertEqual(first.status_code, 503)
            self.grant("A")
        self.assertEqual(
            [urlsplit(c.args[1]).path for c in api.call_args_list],
            ["/v1/admin/tenants", "/v1/admin/tenants", "/v1/tokens"],
        )

    def test_unknown_bad_gateway_keeps_allocation_reserved(self):
        self.setup_workspace_exchange()
        unknown = Mock(status_code=502, ok=False)
        unknown.json.return_value = {"error": "upstream unavailable"}
        with patch("requests.request", return_value=unknown) as api:
            self.assertEqual(self.post("/token", data=self.code("A")).status_code, 502)
            self.assertEqual(self.post("/token", data=self.code("A")).status_code, 503)
            api.assert_called_once()

    def test_expiry_rotation_and_revoke(self):
        first = self.grant("A")
        with closing(sqlite3.connect(self.db)) as db:
            db.execute("UPDATE spaces SET renew_at=0")
            db.execute("UPDATE grants SET access_until=0")
            db.commit()
        self.assertEqual(self.call(first["access_token"]).status_code, 401)
        second = self.refresh(first["refresh_token"]).json
        self.assertEqual(len(self.drive.keys), 2)
        third = self.refresh(second["refresh_token"]).json
        self.assertEqual(self.call(second["access_token"]).status_code, 401)
        self.assertEqual(self.call(third["access_token"]).status_code, 200)
        r = self.post(
            "/revoke", data={"token": third["refresh_token"], "client_id": "pilot"}
        )
        self.assertEqual(r.status_code, 200)
        self.assertEqual(self.call(third["access_token"]).status_code, 401)
        self.assertEqual(self.refresh(third["refresh_token"]).status_code, 400)
        self.grant("A")
        self.assertEqual(self.drive.calls, 1)

    def test_disconnect_with_previous_refresh_revokes_only_that_consent(self):
        original = self.grant("A")
        other = self.grant("A")
        self.assertEqual(self.call(original["access_token"], "saved").status_code, 200)
        next_pair = self.refresh(original["refresh_token"]).json
        current = self.refresh(next_pair["refresh_token"]).json

        disconnect = {"client_id": "pilot", "token": original["refresh_token"]}
        self.assertEqual(self.post("/revoke", data=disconnect).status_code, 200)
        self.assertEqual(self.post("/revoke", data=disconnect).status_code, 200)
        self.assertEqual(self.call(current["access_token"]).status_code, 401)
        self.assertEqual(self.refresh(current["refresh_token"]).status_code, 400)
        self.assertEqual(self.call(other["access_token"]).json["result"], "saved")
        self.assertEqual(self.refresh(other["refresh_token"]).status_code, 200)
        self.assertEqual(self.drive.calls, 1)

    def test_disconnect_before_refresh_commit_blocks_renewal(self):
        from concurrent.futures import ThreadPoolExecutor

        original = self.grant("A")
        with closing(sqlite3.connect(self.db)) as db:
            db.execute("UPDATE spaces SET renew_at=0")
            db.commit()
        issuing, release = threading.Event(), threading.Event()
        issue = self.drive.project_key

        def slow_issue(owner, **scope):
            issuing.set()
            if not release.wait(10):
                raise TimeoutError("test did not release issuance")
            return issue(owner, **scope)

        token = original["refresh_token"]
        client = self.client.application.test_client()
        with (
            patch.object(self.drive, "project_key", slow_issue),
            ThreadPoolExecutor(1) as pool,
        ):
            renewal = pool.submit(
                client.post,
                "/token",
                base_url=self.origin,
                data={
                    "client_id": "pilot",
                    "grant_type": "refresh_token",
                    "refresh_token": token,
                },
            )
            try:
                self.assertTrue(issuing.wait(5))
                result = self.post(
                    "/revoke", data={"client_id": "pilot", "token": token}
                )
                self.assertEqual(result.status_code, 200)
            finally:
                release.set()
            self.assertEqual(renewal.result(timeout=5).json["error"], "invalid_grant")
        self.assertEqual(self.call(original["access_token"]).status_code, 401)

    def test_refresh_reuse_invalidates_only_its_grant(self):
        first = self.grant("A")
        independent = self.grant("A")
        self.assertEqual(self.call(first["access_token"], "saved").status_code, 200)
        second = self.refresh(first["refresh_token"]).json
        third = self.refresh(second["refresh_token"]).json
        self.assertEqual(self.refresh(first["refresh_token"]).status_code, 400)
        self.assertEqual(self.call(third["access_token"]).status_code, 401)
        self.assertEqual(self.refresh(third["refresh_token"]).status_code, 400)
        self.assertEqual(self.refresh(second["refresh_token"]).status_code, 400)
        self.assertEqual(self.call(independent["access_token"]).json["result"], "saved")
        self.assertEqual(self.refresh(independent["refresh_token"]).status_code, 200)

    def test_concurrent_revoke_and_exchange_during_slow_credential_issue(self):
        from concurrent.futures import ThreadPoolExecutor
        from unittest.mock import patch

        existing = self.grant("B")
        a, b = self.code("A"), self.code("B")
        issuing, release = threading.Event(), threading.Event()
        original = self.drive.project_key

        def slow_issue(owner, **scope):
            issuing.set()
            if not release.wait(20):
                raise TimeoutError("test did not release issuance")
            return original(owner, **scope)

        other_client = self.client.application.test_client()
        with (
            patch.object(self.drive, "project_key", slow_issue),
            ThreadPoolExecutor(1) as pool,
        ):
            first = pool.submit(
                other_client.post, "/token", base_url=self.origin, data=a
            )
            try:
                self.assertTrue(issuing.wait(5))
                revoked = self.post(
                    "/revoke",
                    data={"client_id": "pilot", "token": existing["access_token"]},
                )
                self.assertEqual(revoked.status_code, 200)
                self.assertEqual(self.call(existing["access_token"]).status_code, 401)
                self.assertEqual(self.post("/token", data=b).status_code, 200)
            finally:
                release.set()
            self.assertEqual(first.result(timeout=5).status_code, 200)
        self.assertEqual(self.drive.calls, 2)

    def test_parallel_renewals_use_same_winning_credential(self):
        from concurrent.futures import ThreadPoolExecutor
        from unittest.mock import patch

        a = self.grant("A")
        with closing(sqlite3.connect(self.db)) as db:
            db.execute("UPDATE spaces SET renew_at=0")
            db.commit()
        keys = []
        meet = threading.Barrier(2)
        original = self.drive.project_key

        def issue(owner, **scope):
            meet.wait(timeout=5)
            return original(owner, **scope)

        def dispatch(key, msg):
            keys.append(key)
            return {"jsonrpc": "2.0", "id": msg["id"], "result": {}}

        app = make_app(
            self.db,
            self.cipher,
            secrets.token_urlsafe(),
            self.origin,
            "pilot",
            self.callback,
            self.drive,
            dispatch,
        )

        def read():
            return (
                app.test_client()
                .post(
                    "/mcp",
                    base_url=self.origin,
                    headers={
                        "Authorization": "Bearer " + a["access_token"],
                        "MCP-Protocol-Version": "2025-06-18",
                    },
                    json={"jsonrpc": "2.0", "method": "ping", "id": 1},
                )
                .status_code
            )

        with (
            patch.object(self.drive, "project_key", issue),
            ThreadPoolExecutor(2) as pool,
        ):
            calls = [pool.submit(read) for _ in range(2)]
            self.assertEqual([f.result(timeout=8) for f in calls], [200, 200])
        self.assertEqual(len(set(keys)), 1)

    def test_old_grant_schema_requires_fresh_consent(self):
        old = self.grant("A")
        self.call(old["access_token"], "existing file")
        with closing(sqlite3.connect(self.db)) as db:
            db.executescript("""
                DROP TABLE spent_refresh;
                ALTER TABLE grants RENAME TO original_grants;
                CREATE TABLE grants(access TEXT PRIMARY KEY, refresh TEXT UNIQUE NOT NULL,
                    subject TEXT NOT NULL, access_until INTEGER NOT NULL, refresh_until INTEGER NOT NULL);
                INSERT INTO grants SELECT access,refresh,subject,access_until,refresh_until FROM original_grants;
                DROP TABLE original_grants;
            """)
        self.client = make_app(
            self.db,
            self.cipher,
            secrets.token_urlsafe(),
            self.origin,
            "pilot",
            self.callback,
            self.drive,
            self.drive.dispatch,
        ).test_client()
        self.assertEqual(self.refresh(old["refresh_token"]).status_code, 400)
        self.assertEqual(self.call(old["access_token"]).status_code, 401)
        current = self.grant("A")
        self.assertEqual(
            self.call(current["access_token"]).json["result"], "existing file"
        )
        self.assertEqual(self.drive.calls, 1)

    def test_transport_and_login_boundaries(self):
        self.assertEqual(
            self.client.get(
                "/authorize", base_url=self.origin, headers={"Remote-User": "A"}
            ).status_code,
            401,
        )
        self.assertEqual(self.post("/mcp").status_code, 401)
        self.assertEqual(self.call("unknown").status_code, 401)
        self.assertEqual(
            self.client.post("/mcp", base_url="http://connector.example").status_code,
            400,
        )
        self.assertEqual(
            self.post(
                "/mcp", headers={"Origin": "https://untrusted.example"}
            ).status_code,
            403,
        )

    @unittest.skipUnless(
        os.environ.get("TEST_DRIVE9_MCP_BINARY"), "requires the MCP-enabled CLI"
    )
    def test_real_stdio_cli_through_http(self):
        binary = os.environ["TEST_DRIVE9_MCP_BINARY"]
        upstream = Flask("drive9-fixture")

        @upstream.get("/v1/status")
        def status():
            return jsonify(inline_threshold=65536, max_upload_bytes=4194304)

        @upstream.route("/v1/fs/genspark/<path:name>", methods=["GET", "PUT"])
        def file(name):
            bearer = request.headers.get("Authorization", "").removeprefix("Bearer ")
            if bearer not in self.drive.keys:
                return "", 401
            files = self.drive.files.setdefault(self.drive.keys[bearer], {})
            if request.method == "PUT":
                files[name] = request.get_data()
                return jsonify(status="ok")
            return (files[name], 200) if name in files else ("missing", 404)

        server = make_server("127.0.0.1", 0, upstream)
        worker = threading.Thread(target=server.serve_forever)
        worker.start()
        self.addCleanup(server.server_close)
        self.addCleanup(worker.join)
        self.addCleanup(server.shutdown)
        url = f"http://127.0.0.1:{server.server_port}"
        app = make_app(
            self.db,
            self.cipher,
            secrets.token_urlsafe(),
            self.origin,
            "pilot",
            self.callback,
            self.drive,
            lambda key, msg: stdio_tool(binary, url, key, msg),
        )
        self.client = app.test_client()
        headers = {
            "Authorization": "Bearer " + self.grant("A")["access_token"],
            "Accept": "application/json, text/event-stream",
        }
        for requested in ("2025-03-26", "2025-06-18", "2024-11-05"):
            initialization = {
                "id": 1,
                "jsonrpc": "2.0",
                "method": "initialize",
                "params": {"protocolVersion": requested},
            }
            r = self.post("/mcp", headers=headers, json=initialization)
            self.assertEqual(r.status_code, 200)
            self.assertEqual(r.json["result"]["protocolVersion"], "2025-06-18")

        ping = {"id": 2, "jsonrpc": "2.0", "method": "ping"}
        self.assertEqual(self.post("/mcp", headers=headers, json=ping).status_code, 400)
        march = headers | {"MCP-Protocol-Version": "2025-03-26"}
        self.assertEqual(self.post("/mcp", headers=march, json=ping).status_code, 400)
        headers["MCP-Protocol-Version"] = "2025-06-18"
        self.assertEqual(
            self.post("/mcp", headers=headers, json=[ping]).status_code, 400
        )
        self.assertEqual(self.post("/mcp", headers=headers, json=ping).json["id"], 2)
        notice = {"jsonrpc": "2.0", "method": "notifications/initialized"}
        self.assertEqual(
            self.post("/mcp", headers=headers, json=notice).status_code, 202
        )
        listing = {"id": 3, "jsonrpc": "2.0", "method": "tools/list"}
        r = self.post("/mcp", headers=headers, json=listing)
        self.assertEqual(
            {t["name"] for t in r.json["result"]["tools"]},
            {"drive9_read", "drive9_write", "drive9_rm", "drive9_grep", "drive9_ls"},
        )

        a = headers["Authorization"].split()[1]
        path = "/-example"
        written = self.call(a, "cross-session proof", path)
        self.assertFalse(written.json["result"].get("isError"), written.json)
        r = self.call(self.grant("A")["access_token"], path=path)
        self.assertEqual(
            json.loads(r.json["result"]["content"][0]["text"])["content"],
            "cross-session proof",
        )
        b = self.call(self.grant("B")["access_token"], path=path)
        self.assertTrue(b.json["result"]["isError"])


class CLIBoundaryTest(unittest.TestCase):
    def script(self, source):
        import sys

        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        path = Path(temp.name) / "cli"
        path.write_text("#!" + sys.executable + "\n" + source)
        path.chmod(0o700)
        return str(path)

    def test_only_fixed_arguments_and_private_environment(self):
        binary = self.script(
            "import sys,json,os\nprint(json.dumps([sys.argv[1:], sorted(os.environ),json.load(sys.stdin)]))"
        )
        key = secrets.token_urlsafe()
        message = {"params": {"arguments": {"path": "--config", "content": "hello"}}}
        argv, variables, frame = stdio_tool(
            binary, "https://backend.example", key, message
        )
        self.assertEqual(argv, ["mcp", "--root", "/genspark"])
        self.assertIn("DRIVE9_API_KEY", variables)
        self.assertEqual(frame, message)

    def test_timeout_terminates_process(self):
        with self.assertRaises(Failure) as caught:
            stdio_tool(
                self.script("import time\ntime.sleep(30)"),
                "",
                secrets.token_urlsafe(),
                {},
                timeout=0.2,
            )
        self.assertEqual(caught.exception.status, 504)

    def test_oversized_stdout(self):
        with self.assertRaises(Failure) as caught:
            stdio_tool(
                self.script("print('x'*1000000)"),
                "",
                secrets.token_urlsafe(),
                {},
                output_limit=1024,
            )
        self.assertEqual(caught.exception.status, 502)


class WorkspaceDriveTest(unittest.TestCase):
    def test_permanent_mkdir_rejection_fails_immediately(self):
        drive = WorkspaceDrive(
            "https://api.example", secrets.token_urlsafe(), secrets.token_urlsafe()
        )
        with (
            patch("requests.post", return_value=Mock(status_code=403)) as mkdir,
            patch("integrations.genspark.connector.time.sleep") as sleep,
            self.assertRaises(Failure) as failure,
        ):
            drive.project_key(
                secrets.token_urlsafe(), subject="genspark", prefix="/genspark"
            )
        self.assertEqual(failure.exception.status, 502)
        mkdir.assert_called_once()
        sleep.assert_not_called()

    def test_verified_existing_directory_and_scoped_issue(self):
        drive = WorkspaceDrive(
            "https://api.example", secrets.token_urlsafe(), secrets.token_urlsafe()
        )
        owner = secrets.token_urlsafe()
        token = secrets.token_urlsafe()
        with (
            patch("requests.post", return_value=Mock(status_code=409)),
            patch("requests.head") as head,
            patch.object(drive, "call", return_value={"token": token}) as call,
        ):
            head.return_value = Mock(status_code=200, headers={"X-Dat9-IsDir": "false"})
            with self.assertRaises(Failure):
                drive.project_key(owner, subject="genspark", prefix="/genspark")
            call.assert_not_called()
            head.return_value.headers["X-Dat9-IsDir"] = "true"
            self.assertEqual(
                drive.project_key(owner, subject="genspark", prefix="/genspark"), token
            )
            method, path, sent_owner, payload = call.call_args.args
            self.assertEqual((method, path, sent_owner), ("POST", "/v1/tokens", owner))
            self.assertEqual(payload["subject"], "genspark")
            self.assertEqual(payload["scopes"][0]["prefix"], "/genspark")
            self.assertEqual(payload["ttl_seconds"], 30 * 86400)
