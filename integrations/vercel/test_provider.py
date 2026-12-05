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

from provider import Drive, Failure, Identity, ISSUER, make_app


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
        self.assertEqual(plans.json["plans"][0]["paymentMethodRequired"], False)
        self.install()
        created = self.create().json
        self.assertEqual({s["name"]: s["value"] for s in created["secrets"]},
                         {"DRIVE9_SERVER": self.drive.url, "DRIVE9_API_KEY": "project-fixture"})
        self.restart()
        self.assertEqual(self.create().json, created)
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
                                            headers=self.auth()).status_code, 204)
        self.drive.remove.assert_called_once_with("owner-fixture")
        self.assertEqual(self.client.delete(self.inst, headers=self.auth()).status_code, 204)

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

    def test_concurrent_replays(self):
        self.install()
        def create(_):
            return self.app.test_client().post(self.resources, json=self.request, headers=self.auth())
        with ThreadPoolExecutor(max_workers=4) as executor:
            replies = list(executor.map(create, range(4)))
        self.assertTrue(all(r.status_code in (200, 503) for r in replies))
        self.drive.provision.assert_called_once()
        self.assertEqual(len({r.json["id"] for r in replies if r.status_code == 200}), 1)

    def test_invalid_plan_and_plan_without_install(self):
        self.assertEqual(self.create().status_code, 404)
        self.install()
        self.request["billingPlanId"] = "paid"
        self.assertEqual(self.create().status_code, 400)
        self.drive.provision.assert_not_called()


class DriveContractTest(unittest.TestCase):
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
        drive.remove(owner)
        self.assertEqual(http.call_args.args, ("DELETE", drive.url + "/v1/tenant"))
        self.assertFalse(http.call_args.kwargs["allow_redirects"])
        response.status_code = 307
        with self.assertRaises(Failure):
            drive.provision()


if __name__ == "__main__":
    unittest.main()
