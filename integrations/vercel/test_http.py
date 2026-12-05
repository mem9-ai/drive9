"""Run the provider over HTTP against a loopback TLS Drive9 protocol fixture."""
import ipaddress
import ssl
import tempfile
import threading
import time
import unittest
from contextlib import ExitStack, contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

import jwt
import requests
from cryptography import x509
from cryptography.fernet import Fernet
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID
from flask import Flask, jsonify, request
from werkzeug.serving import make_server

from provider import Drive, Identity, ISSUER, make_app


@contextmanager
def serve(app, tls=None):
    server = make_server("127.0.0.1", 0, app, ssl_context=tls)
    worker = threading.Thread(target=server.serve_forever)
    worker.start()
    try:
        yield ("https" if tls else "http") + f"://127.0.0.1:{server.server_port}"
    finally:
        server.shutdown()
        worker.join()
        server.server_close()


def tls_context(directory, key):
    now = datetime.now(timezone.utc)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "localhost")])
    cert = (x509.CertificateBuilder().subject_name(name).issuer_name(name)
            .public_key(key.public_key()).serial_number(x509.random_serial_number())
            .not_valid_before(now - timedelta(minutes=1)).not_valid_after(now + timedelta(hours=1))
            .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
            .add_extension(x509.SubjectAlternativeName([x509.IPAddress(ipaddress.ip_address("127.0.0.1"))]),
                           critical=False).sign(key, hashes.SHA256()))
    pem = directory / "cert.pem"
    pem.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    key_file = directory / "tls.key"
    key_file.write_bytes(key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                                            serialization.NoEncryption()))
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(pem, key_file)
    return context, pem


class HttpTest(unittest.TestCase):
    def test_private_install_flow(self):
        key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        jwk = jwt.algorithms.RSAAlgorithm.to_jwk(key.public_key(), as_dict=True)
        upstream = Flask("test-upstream")
        calls = []

        @upstream.get("/keys")
        def keys():
            return jsonify(keys=[dict(jwk, kid="test", alg="RS256")])

        @upstream.post("/v1/admin/tenants")
        def provision():
            self.assertEqual(request.json, {"public_key": "public-fixture", "private_key": "private-fixture",
                                            "tidbcloud_spending_limit": 0})
            calls.append("provision")
            return jsonify(tenant_id="tenant", api_key="owner-fixture"), 202

        @upstream.post("/v1/tokens")
        def issue():
            self.assertEqual(request.headers["Authorization"], "Bearer owner-fixture")
            self.assertIn("search", request.json["scopes"][0]["ops"])
            calls.append("issue")
            return jsonify(token="project-fixture")

        @upstream.delete("/v1/admin/tenants/tenant")
        def delete():
            self.assertNotIn("Authorization", request.headers)
            self.assertEqual(request.json["private_key"], "private-fixture")
            calls.append("delete")
            return jsonify(status="deleting"), 202

        with ExitStack() as stack:
            directory = Path(stack.enter_context(tempfile.TemporaryDirectory()))
            tls, pem = tls_context(directory, key)
            stack.enter_context(patch.dict("os.environ", REQUESTS_CA_BUNDLE=str(pem)))
            drive_url = stack.enter_context(serve(upstream, tls))
            identity = Identity("preview")
            identity.keys = jwt.PyJWKClient(drive_url + "/keys", ssl_context=ssl.create_default_context(cafile=pem))
            app = make_app(directory / "state.db", Fernet(Fernet.generate_key()), identity,
                           Drive(drive_url, "public-fixture", "private-fixture"))
            base = stack.enter_context(serve(app))
            installation = base + "/v1/installations/preview"
            token = jwt.encode(dict(sub="account:a:user:b", iss=ISSUER, aud="preview", exp=int(time.time()) + 60,
                                    account_id="a", user_id="b", installation_id="preview", user_role="ADMIN"),
                               key, algorithm="RS256", headers={"kid": "test"})
            headers = {"Authorization": "Bearer " + token}
            installed = requests.put(installation, headers=headers, timeout=5, json=dict(
                account={"url": "https://example.com"}, credentials=dict(access_token="fixture", token_type="Bearer"),
                scopes=[], acceptedPolicies={}))
            self.assertEqual(installed.status_code, 204)
            resource = requests.post(installation + "/resources", headers=headers, timeout=5, json=dict(
                name="demo", productId="drive9", metadata={}, billingPlanId="free-test"))
            self.assertEqual(resource.status_code, 200)
            self.assertEqual(resource.json()["secrets"][1]["value"], "project-fixture")
            removed = requests.delete(installation, headers=headers, timeout=5, json={"cascadeResourceDeletion": True})
            self.assertEqual(removed.json(), {"finalized": True})
            self.assertEqual(calls, ["provision", "issue", "delete"])
