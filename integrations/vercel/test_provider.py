import sqlite3
import requests
import threading
import tempfile
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import jwt
from cryptography.fernet import Fernet
from cryptography.hazmat.primitives.asymmetric import rsa

from provider import Drive, Failure, Identity, ISSUER, RejectedProvision, make_app


class MarketplaceTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.db = str(Path(folder.name) / "marketplace.db")
        self.drive = Mock(url="https://drive9.example")
        self.drive.provision.return_value = ("test-tenant", "owner-fixture")
        self.drive.project_key.return_value = "project-fixture"
        self.identity = Identity("test-integration")
        self.signer = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        self.identity.keys = Mock()
        self.identity.keys.get_signing_key_from_jwt.return_value = SimpleNamespace(key=self.signer.public_key())
        self.cipher = Fernet(Fernet.generate_key())
        self.restart()
        self.inst = "/v1/installations/test-install"
        self.resources = self.inst + "/resources"
        self.request = dict(productId="drive9", billingPlanId="free-test", name="files", metadata={})
        self.installation = dict(scopes=[], acceptedPolicies={}, account={"url": "https://example.com"},
                                 credentials={"access_token": "installation-fixture", "token_type": "Bearer"})

    def restart(self):
        self.app = make_app(self.db, self.cipher, self.identity, self.drive)
        self.client = self.app.test_client()

    def auth(self, system=False, **changes):
        claims = dict(aud="test-integration", iss=ISSUER, exp=int(time.time()) + 120,
                      account_id="abc", installation_id="test-install", sub="account:abc")
        if not system:
            claims.update(sub="account:abc:user:def", user_id="def", user_role="ADMIN")
        claims.update(changes)
        token = jwt.encode(claims, self.signer, algorithm="RS256")
        return {"Authorization": "Bearer " + token}

    def install(self):
        self.assertEqual(self.client.put(self.inst, json=self.installation, headers=self.auth()).status_code, 204)

    def create(self, **extra):
        return self.client.post(self.resources, json=self.request, headers={**self.auth(), **extra})

    def test_lifecycle_restart_replay_and_cascade(self):
        plans = self.client.get("/v1/products/drive9/plans",
                                headers=self.auth(system=True, sub=None, account_id=None))
        self.assertIn("TiDB Cloud Filesystem", plans.json["plans"][0]["description"])
        self.assertEqual(plans.json["plans"][0]["paymentMethodRequired"], False)
        self.install()
        replay = {"Idempotency-Key": "create-once"}
        created = self.create(**replay).json
        self.assertEqual({s["name"]: s["value"] for s in created["secrets"]},
                         {"DRIVE9_SERVER": self.drive.url, "DRIVE9_API_KEY": "project-fixture"})
        self.restart()
        self.assertEqual(self.create(**replay).json, created)
        self.assertEqual(self.create().status_code, 409)
        self.drive.provision.assert_called_once()
        self.drive.project_key.assert_called_once_with("owner-fixture")
        url = self.resources + "/" + created["id"]
        fetched = self.client.get(url, headers=self.auth(system=True))
        self.assertEqual(fetched.json["status"], "ready")
        self.assertNotIn("secrets", fetched.json)
        for secret in [b"owner-fixture", b"project-fixture", b"installation-fixture"]:
            self.assertNotIn(secret, Path(self.db).read_bytes())
        self.assertEqual(self.client.delete(self.inst, headers=self.auth()).status_code, 409)
        self.assertEqual(self.client.delete(self.inst, json={"cascadeResourceDeletion": True},
                                            headers=self.auth()).json, {"finalized": True})
        self.drive.remove.assert_called_once_with("test-tenant")
        self.assertEqual(self.client.delete(self.inst, headers=self.auth()).json, {"finalized": True})

    def enable_sso(self):
        self.client = make_app(self.db, self.cipher, self.identity, self.drive,
                               sso_secret="fixture-secret").test_client()
        self.install()

    @patch("provider.requests.post")
    def test_sso_callback_and_dashboard(self, exchange):
        self.enable_sso()
        self.request["name"] = "<b>notes</b>"
        rid = self.create().json["id"]
        for changes in ({}, {"type": "id_token"}):
            token = self.auth(**changes)["Authorization"].split()[1]
            exchange.return_value.status_code = 200
            exchange.return_value.json.return_value = {"id_token": token}
            result = self.client.get("/callback", query_string=dict(mode="sso", code="one-use",
                                     state="opaque", resource_id=rid, url="https://ignored.example"))
            exchange.assert_called_with("https://api.vercel.com/v1/integrations/sso/token",
                                        json=dict(client_id="test-integration", client_secret="fixture-secret",
                                                  code="one-use", state="opaque"), timeout=(3, 5), allow_redirects=False)
            self.assertEqual(result.status_code, 303)
            self.assertEqual(result.location, "/dashboard?resource_id=" + rid)
            cookie = result.headers["Set-Cookie"]
            for attr in ("Secure", "HttpOnly", "SameSite=Lax", "Path=/dashboard"):
                self.assertIn(attr, cookie)
            self.assertNotIn(token, cookie)
            page = self.client.get(result.location)
            self.assertEqual(page.status_code, 200)
            self.assertIn("&lt;b&gt;notes&lt;/b&gt; (Ready)", page.text)
            self.assertNotIn("project-fixture", page.text)
            self.assertEqual(self.client.get("/dashboard?resource_id=absent").status_code, 404)
            self.assertNotIn(token.encode(), Path(self.db).read_bytes())
        with sqlite3.connect(self.db) as db:
            db.execute("UPDATE installations SET account='other'")
        self.assertEqual(self.client.get("/dashboard").status_code, 404)

    @patch("provider.requests.post")
    def test_sso_rejects_untrusted_identity_and_arguments(self, exchange):
        self.assertEqual(self.client.get("/callback").status_code, 503)
        self.enable_sso()
        for query in ("", "mode=sso", "mode=other&code=c", "mode=sso&code=c&code=d",
                      "mode=sso&code=%00", "mode=sso&code=" + "a" * 4097):
            self.assertEqual(self.client.get("/callback?" + query).status_code, 400)
        exchange.assert_not_called()
        for claims, status in [({"exp": 1}, 401), ({"aud": "other"}, 401), ({"iss": "other"}, 401),
                               ({"type": "access_token"}, 401), ({"system": True}, 403),
                               ({"user_role": "USER"}, 403), ({"account_id": "other"}, 404),
                               ({"installation_id": "missing"}, 404)]:
            token = self.auth(**claims)["Authorization"].split()[1]
            exchange.return_value.status_code = 200
            exchange.return_value.json.return_value = {"id_token": token}
            result = self.client.get("/callback?mode=sso&code=c")
            self.assertEqual(result.status_code, status)
            self.assertNotIn("Set-Cookie", result.headers)
            self.assertNotIn("Location", result.headers)
            self.assertEqual(result.headers["Cache-Control"], "no-store")
            self.assertEqual(result.headers["Referrer-Policy"], "no-referrer")
            self.assertNotIn("state", exchange.call_args.kwargs["json"])
        self.client.set_cookie("marketplace_sso", token, path="/dashboard")
        self.assertEqual(self.client.get("/dashboard").status_code, 401)

    @patch("provider.requests.post")
    def test_sso_cross_installation_and_session_boundaries(self, exchange):
        self.enable_sso()
        rid = self.create().json["id"]
        with sqlite3.connect(self.db) as db:
            db.execute("INSERT INTO installations VALUES (?,?)", ("another", "abc"))
        exchange.return_value.status_code = 200
        exchange.return_value.json.return_value = {"id_token": self.auth(
            installation_id="another")["Authorization"].split()[1]}
        callback = "/callback?mode=sso&code=c"
        response = self.client.get(callback + "&resource_id=" + rid)
        self.assertEqual(response.status_code, 404)
        self.assertNotIn("Set-Cookie", response.headers)
        self.assertEqual(self.client.get(callback).status_code, 303)
        self.assertNotIn("files (Ready)", self.client.get("/dashboard").text)
        self.assertEqual(self.client.get("/dashboard?resource_id=" + rid).status_code, 404)
        for plaintext in (b"existing-owner-key", b'["other","another","abc","def",9999999999]',
                          b'["dashboard-v1","another","abc","def",1]'):
            self.client.set_cookie("marketplace_sso", self.cipher.encrypt(plaintext).decode(),
                                   path="/dashboard")
            self.assertEqual(self.client.get("/dashboard").status_code, 401)

    @patch("provider.requests.post")
    def test_sso_exchange_failures(self, exchange):
        self.enable_sso()
        for upstream, data, expected in [(400, {"error": "invalid_grant"}, 401),
                                         (401, {"error": "invalid_client"}, 502), (302, {}, 502),
                                         (429, {}, 503), (500, {}, 503), (200, {}, 502)]:
            exchange.return_value.status_code = upstream
            exchange.return_value.json.return_value = data
            response = self.client.get("/callback?mode=sso&code=spent")
            self.assertEqual(response.status_code, expected)
            self.assertNotIn("Set-Cookie", response.headers)
        exchange.side_effect = requests.Timeout()
        self.assertEqual(self.client.get("/callback?mode=sso&code=c").status_code, 503)

    def test_authentication_and_isolation(self):
        self.install()
        for change in [{"exp": 1}, {"aud": "other"}, {"iss": "https://example.com"}]:
            self.assertEqual(self.client.post(self.resources, json=self.request,
                                              headers=self.auth(**change)).status_code, 401)
        for change in [{"installation_id": "other"}, {"account_id": "other"}, {"user_role": "USER"},
                       {"type": "id_token"}, {"system": True}]:
            self.assertEqual(self.client.post(self.resources, json=self.request,
                                              headers=self.auth(**change)).status_code, 403)
        self.drive.provision.assert_not_called()

    def test_failed_allocation_never_double_provisions(self):
        self.install()
        self.drive.provision.side_effect = Failure(502, "response lost")
        self.assertEqual(self.create().status_code, 502)
        self.restart()
        self.assertEqual(self.create().status_code, 503)
        self.drive.provision.assert_called_once()
        self.assertEqual(self.client.delete(self.inst, json={"cascadeResourceDeletion": True},
                                            headers=self.auth()).status_code, 409)

    def test_pending_tenant_and_delete_retry(self):
        self.install()
        self.drive.project_key.side_effect = [Failure(503, "pending"), "project-fixture"]
        headers = {"Idempotency-Key": "resource-request"}
        url = self.resources + "/" + self.create(**headers).json["id"]
        self.drive.provision.assert_called_once()
        self.drive.remove.side_effect = [Failure(502, "response lost"), None]
        self.assertEqual(self.client.delete(url, headers=self.auth()).status_code, 502)
        self.assertEqual(self.client.delete(url, headers=self.auth()).status_code, 204)
        self.assertEqual(self.client.delete(url, headers=self.auth()).status_code, 204)
        self.assertEqual(self.create(**headers).status_code, 409)
        self.assertEqual(self.client.get(url, headers=self.auth(system=True)).status_code, 404)

    def test_lost_delete_response_reconciled_after_restart(self):
        self.install()
        url = self.resources + "/" + self.create().json["id"]
        # Real adapter retries with the organization's credentials even after
        # Drive9 has invalidated every key belonging to the removed tenant.
        self.drive.remove.side_effect = Drive(self.drive.url, "test-public", "test-private").remove
        with patch("provider.requests.request") as http:
            import requests
            http.side_effect = requests.ConnectionError()
            self.assertEqual(self.client.delete(url, headers=self.auth()).status_code, 502)
            self.restart()
            http.side_effect = None
            http.return_value.ok = False
            http.return_value.status_code = 404
            http.return_value.json.return_value = {"error": "tenant not found"}
            uninstall = self.client.delete(self.inst, headers=self.auth(), json={"cascadeResourceDeletion": True})
            self.assertEqual(uninstall.json, {"finalized": True})
            self.assertEqual(http.call_count, 2)

    def test_concurrent_replays(self):
        self.install()
        def create(_):
            return self.app.test_client().post(self.resources, json=self.request,
                                               headers={**self.auth(), "Idempotency-Key": "concurrent"})
        with ThreadPoolExecutor(max_workers=4) as executor:
            replies = list(executor.map(create, range(4)))
        self.assertTrue(all(r.status_code in (200, 503) for r in replies))
        self.drive.provision.assert_called_once()
        self.assertEqual(len({r.json["id"] for r in replies if r.status_code == 200}), 1)

    def test_slow_issuance_does_not_block_another_installation(self):
        self.install()
        entered, release = threading.Event(), threading.Event()
        def issue(_owner):
            entered.set()
            if not release.wait(4):
                raise AssertionError("another installation blocked")
            return "issued-fixture"
        self.drive.project_key.side_effect = issue
        with ThreadPoolExecutor() as pool:
            job = pool.submit(self.create)
            self.assertTrue(entered.wait(2))
            try:
                other = self.client.put("/v1/installations/other", json=self.installation,
                                        headers=self.auth(installation_id="other"))
                self.assertEqual(other.status_code, 204)
            finally:
                release.set()
            self.assertEqual(job.result().status_code, 200)

    def test_rejected_allocation_can_retry_or_uninstall(self):
        self.install()
        self.drive.provision.side_effect = [RejectedProvision(503, "quota"), ("t", "owner-fixture")]
        self.assertEqual(self.create().status_code, 503)
        self.assertEqual(self.create().status_code, 200)
        self.assertEqual(self.drive.provision.call_count, 2)

    def test_new_request_resumes_unpublished_tenant_without_allocating_another(self):
        self.install()
        self.drive.project_key.side_effect = [Failure(503, "pending"), "project-fixture"]
        with patch("provider.time.monotonic", side_effect=[0, 10]):
            self.assertEqual(self.create(**{"Idempotency-Key": "first"}).status_code, 503)
        self.request["name"] = "other"
        self.assertEqual(self.create().status_code, 409)
        self.request["name"] = "files"
        resumed = self.create(**{"Idempotency-Key": "second"})
        self.assertEqual(resumed.status_code, 200)
        self.restart()
        self.assertEqual(self.create(**{"Idempotency-Key": "second"}).json, resumed.json)
        self.assertEqual(self.create().status_code, 409)
        self.assertEqual(self.create(**{"Idempotency-Key": "first"}).json, resumed.json)
        self.drive.project_key.assert_called_with("owner-fixture")
        self.assertEqual(self.drive.project_key.call_count, 2)
        self.drive.provision.assert_called_once()

    @patch("provider.requests.request")
    def test_free_provider_org_rejected_before_allocation_and_can_uninstall(self, http):
        self.install()
        self.drive.provision.side_effect = Drive(self.drive.url, "test-public", "test-private").provision
        http.return_value.ok = False
        http.return_value.status_code = 403
        http.return_value.json.return_value = {"error": "admin API is not available for free TiDB Cloud organizations"}
        rejected = self.create()
        self.assertEqual(rejected.status_code, 503)
        self.assertIn("billing-enabled", rejected.json["error"]["message"])
        self.assertEqual(http.call_args.args, ("POST", self.drive.url + "/v1/admin/tenants"))
        self.assertEqual(self.client.delete(self.inst, headers=self.auth()).json, {"finalized": True})
        self.drive.remove.assert_not_called()

    def test_null_subject_system_callbacks_and_conflicting_user(self):
        self.install()
        url = self.resources + "/" + self.create().json["id"]
        self.assertEqual(self.client.get(url, headers=self.auth(system=True, sub=None)).status_code, 200)
        self.assertEqual(self.client.delete(url, headers=self.auth(sub=None, user_role="USER")).status_code, 403)
        self.assertEqual(self.client.delete(url, headers=self.auth(system=True, sub=None)).status_code, 204)

    def test_invalid_plan_and_plan_without_install(self):
        self.assertEqual(self.create().status_code, 404)
        self.install()
        self.request["billingPlanId"] = "paid"
        self.assertEqual(self.create().status_code, 400)
        self.drive.provision.assert_not_called()


class DriveContractTest(unittest.TestCase):
    @patch("provider.requests.request")
    def test_admin_delete_reconciles_absent_tenant_but_rejects_auth_errors(self, http):
        drive = Drive("https://drive9.example", "test-public", "test-private")
        response = http.return_value
        response.ok = False
        response.status_code = 401
        response.json.return_value = {"error": "invalid credentials"}
        with self.assertRaises(Failure):
            drive.remove("tenant")
        response.status_code = 404
        response.json.return_value = {"error": "admin tenant API not enabled"}
        with self.assertRaises(Failure):
            drive.remove("tenant")
        response.json.return_value = {"error": "tenant not found"}
        drive.remove("tenant")
        self.assertNotIn("Authorization", http.call_args.kwargs["headers"])

    @patch("provider.requests.request")
    def test_provision_rejections_and_ambiguous_service_failure(self, http):
        drive = Drive("https://drive9.example", "test-public", "test-private")
        response = http.return_value
        response.ok = False
        for status, message in [(400, "public_key and private_key are required"),
                                (400, "both public_key and private_key must be provided together"),
                                (404, "admin tenant API not enabled")]:
            response.status_code = status
            response.json.return_value = {"error": message}
            with self.assertRaises(RejectedProvision):
                drive.provision()
        for status in (400, 401, 403, 429, 503):
            response.status_code = status
            response.json.return_value = {"error": "provision tenant cluster failed"}
            with self.assertRaises(Failure) as caught:
                drive.provision()
            self.assertNotIsInstance(caught.exception, RejectedProvision)

    @patch("provider.requests.request")
    def test_control_and_project_credentials(self, http):
        drive = Drive("https://drive9.example", "test-public", "test-private")
        response = http.return_value
        response.status_code = 202
        response.json.return_value = {"tenant_id": "tenant", "api_key": "owner-fixture"}
        tenant, owner = drive.provision()
        self.assertEqual(tenant, "tenant")
        self.assertEqual(http.call_args.kwargs["json"]["tidbcloud_spending_limit"], 0)
        response.json.return_value = {"token": "project-fixture"}
        self.assertEqual(drive.project_key(owner), "project-fixture")
        self.assertEqual(http.call_args.args, ("POST", drive.url + "/v1/tokens"))
        self.assertEqual(http.call_args.kwargs["json"]["scopes"][0]["prefix"], "/")
        response.json.return_value = {"status": "deleting"}
        drive.remove(tenant)
        self.assertEqual(http.call_args.args, ("DELETE", drive.url + "/v1/admin/tenants/tenant"))
        self.assertFalse(http.call_args.kwargs["allow_redirects"])
        response.status_code = 307
        with self.assertRaises(Failure):
            drive.provision()


if __name__ == "__main__":
    unittest.main()
