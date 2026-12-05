"""Drive9 native Marketplace provider for a private free-plan preview."""

import os
import re
import sqlite3
import time
import uuid
from contextlib import closing
from urllib.parse import urlsplit

import jwt
import requests
from cryptography.fernet import Fernet
from flask import Flask, g, jsonify, request

ISSUER = "https://marketplace.vercel.com"
PLAN = dict(id="free-test", type="subscription", name="Free test",
            description="A test filesystem with a 30-day project credential.",
            paymentMethodRequired=False, cost="$0")


class Failure(Exception):
    def __init__(self, status, message):
        self.status = status
        self.message = message


def require(condition, status, message):
    if not condition:
        raise Failure(status, message)


def text_field(obj, name):
    value = obj.get(name)
    require(isinstance(value, str) and 0 < len(value.strip()) <= 1024,
            400, f"Invalid {name}")
    return value


def body():
    obj = request.get_json(silent=True)
    require(isinstance(obj, dict), 400, "Expected a JSON object")
    return obj


class Identity:
    def __init__(self, audience):
        self.audience = audience
        self.keys = jwt.PyJWKClient(ISSUER + "/.well-known/jwks", timeout=5)

    def __call__(self, token):
        try:
            key = self.keys.get_signing_key_from_jwt(token)
            return jwt.decode(token, key.key, algorithms=["RS256"], audience=self.audience,
                              issuer=ISSUER, options={"require": ["exp", "iss", "aud"], "verify_sub": False})
        except jwt.PyJWKClientConnectionError:
            raise Failure(503, "Vercel signing keys unavailable") from None
        except jwt.PyJWTError:
            raise Failure(401, "Invalid Marketplace token") from None


class Drive:
    def __init__(self, url, public, private):
        target = urlsplit(url)
        if target.scheme != "https" or not target.hostname or target.username or target.password or target.query or target.fragment:
            raise ValueError("DRIVE9_SERVER must be an HTTPS service URL")
        self.url = url.rstrip("/")
        self.credentials = {"public_key": public, "private_key": private}

    def call(self, method, path, owner=None, data=None):
        headers = {"Authorization": "Bearer " + owner} if owner else {}
        try:
            response = requests.request(method, self.url + path, json=data, headers=headers,
                                        timeout=(5, 25), allow_redirects=False)
            if response.status_code == 503:
                raise Failure(503, "Drive9 is temporarily unavailable")
            require(200 <= response.status_code < 300, 502, "Drive9 rejected the operation")
            result = response.json()
            require(isinstance(result, dict), 502, "Malformed Drive9 response")
            return result
        except (ValueError, requests.RequestException):
            raise Failure(502, "Drive9 response unavailable") from None

    def provision(self):
        result = self.call("POST", "/v1/provision",
                           data={**self.credentials, "tidbcloud_spending_limit": 0})
        key = result.get("api_key")
        require(isinstance(key, str) and key and result.get("tenant_id"), 502,
                "Incomplete provisioning response")
        return result["tenant_id"], key

    def project_key(self, owner):
        result = self.call("POST", "/v1/tokens", owner, {
            "subject": "vercel-project", "ttl_seconds": 30 * 86400,
            "scopes": [{"prefix": "/", "ops": ["read", "list", "write", "delete", "search"]}]})
        token = result.get("token")
        require(isinstance(token, str) and token, 502, "Missing project credential")
        return token

    def remove(self, owner):
        result = self.call("DELETE", "/v1/tenant", owner, self.credentials)
        require(result.get("status") in {"deleted", "deleting", "ok"}, 502,
                "Unconfirmed tenant deletion")


SCHEMA = """
CREATE TABLE IF NOT EXISTS installations (
    id TEXT PRIMARY KEY, account TEXT NOT NULL, token BLOB NOT NULL
);
CREATE TABLE IF NOT EXISTS resources (
    id TEXT PRIMARY KEY, installation TEXT NOT NULL, name TEXT NOT NULL,
    request_key TEXT NOT NULL, tenant TEXT, owner BLOB, project BLOB,
    deleted INTEGER NOT NULL DEFAULT 0, UNIQUE(installation, request_key)
);
CREATE UNIQUE INDEX IF NOT EXISTS live_names ON resources(installation, name) WHERE deleted=0;
"""


def make_app(database, cipher, identity, drive):
    app = Flask(__name__)
    app.config["MAX_CONTENT_LENGTH"] = 65536
    with closing(sqlite3.connect(database)) as db:
        db.executescript(SCHEMA)

    @app.before_request
    def begin():
        if request.method == "OPTIONS":
            return "", 204
        if request.url_rule is None:
            return
        header = request.headers.get("Authorization", "")
        require(header.startswith("Bearer ") and len(header) < 16384, 401, "Bearer token required")
        claims = identity(header[7:])
        require(claims.get("type") in (None, "access_token"), 403, "Access token required")
        args = request.view_args or {}
        inst = args.get("inst")
        subject = claims.get("sub") or ""
        require(isinstance(subject, str), 403, "Invalid subject")
        user = bool(re.fullmatch(r"account:[0-9a-fA-F]+:user:[0-9a-fA-F]+", subject))
        system = bool(re.fullmatch(r"account:[0-9a-fA-F]+", subject))
        if inst is None:
            require(request.endpoint == "plans" and not user and not claims.get("user_id")
                    and (system or not subject), 403, "System authentication required")
            return
        require(claims.get("installation_id") == inst and claims.get("account_id"), 403,
                "Installation mismatch")
        if request.endpoint in ("install", "create"):
            require(user and claims.get("user_role") == "ADMIN" and claims.get("user_id"),
                    403, "Installation administrator required")
        elif request.method == "DELETE":
            require(system or (user and claims.get("user_id") and claims.get("user_role") == "ADMIN"),
                    403, "Deletion forbidden")
        else:
            require(system, 403, "System authentication required")
        g.db = sqlite3.connect(database, timeout=35)
        g.db.row_factory = sqlite3.Row
        lock()
        row = g.db.execute("SELECT account FROM installations WHERE id=?", (inst,)).fetchone()
        if row:
            require(row["account"] == claims["account_id"], 403, "Installation mismatch")
        elif request.endpoint != "install":
            if request.endpoint == "uninstall":
                return "", 204
            raise Failure(404, "Installation missing")
        g.account = claims["account_id"]

    def lock():
        g.db.execute("BEGIN IMMEDIATE")

    @app.teardown_request
    def close(_error):
        if "db" in g:
            g.db.close()

    @app.after_request
    def no_cache(response):
        response.headers["Cache-Control"] = "no-store"
        return response

    @app.errorhandler(Failure)
    def failure(error):
        return jsonify(error={"code": str(error.status), "message": error.message}), error.status

    @app.get("/v1/products/drive9/plans")
    def plans():
        return jsonify(plans=[PLAN])

    @app.put("/v1/installations/<inst>")
    def install(inst):
        payload = body()
        credentials = payload.get("credentials")
        require(isinstance(credentials, dict) and isinstance(payload.get("account"), dict)
                and isinstance(payload.get("acceptedPolicies"), dict) and isinstance(payload.get("scopes"), list),
                400, "Incomplete installation")
        key = text_field(credentials, "access_token")
        require(str(credentials.get("token_type")).lower() == "bearer", 400, "Expected Bearer credential")
        g.db.execute("INSERT INTO installations VALUES(?,?,?) ON CONFLICT(id) DO UPDATE SET token=excluded.token",
                     (inst, g.account, cipher.encrypt(key.encode())))
        g.db.commit()
        return "", 204

    def resource(inst, rid):
        row = g.db.execute("SELECT * FROM resources WHERE installation=? AND id=?", (inst, rid)).fetchone()
        require(row is not None, 404, "Resource missing")
        return row

    def details(row):
        return dict(id=row["id"], productId="drive9", name=row["name"], metadata={},
                    status="ready", billingPlan=PLAN)

    @app.post("/v1/installations/<inst>/resources")
    def create(inst):
        payload = body()
        name = text_field(payload, "name")
        require(payload.get("productId") == "drive9" and payload.get("billingPlanId") == PLAN["id"]
                and payload.get("metadata") == {}, 400, "Unsupported product, plan or metadata")
        # Name is the retry identity when Vercel omits its optional key.
        supplied = request.headers.get("Idempotency-Key")
        require(supplied is None or 0 < len(supplied) <= 1024, 400, "Invalid idempotency key")
        if supplied:
            key = "key:" + supplied
        else:
            key_row = g.db.execute("SELECT request_key FROM resources WHERE installation=? AND name=? AND deleted=0",
                                   (inst, name)).fetchone()
            key = key_row[0] if key_row else "name:" + str(uuid.uuid4())
        row = g.db.execute("SELECT * FROM resources WHERE installation=? AND request_key=?", (inst, key)).fetchone()
        if not row:
            rid = str(uuid.uuid4())
            try:
                g.db.execute("INSERT INTO resources(id,installation,name,request_key) VALUES(?,?,?,?)",
                             (rid, inst, name, key))
            except sqlite3.IntegrityError:
                raise Failure(409, "Resource name already exists") from None
            # Drive9 cannot replay provisioning. Reserve durably before the outbound POST.
            g.db.commit()
            tenant, owner = drive.provision()
            lock()
            g.db.execute("UPDATE resources SET tenant=?, owner=? WHERE id=?",
                         (tenant, cipher.encrypt(owner.encode()), rid))
            g.db.commit()
            lock()
            row = resource(inst, rid)
        require(not row["deleted"] and row["name"] == name, 409, "Request key conflicts with prior resource")
        require(row["owner"], 503, "Provisioning pending or requires reconciliation")
        project = row["project"]
        if not project:
            owner = cipher.decrypt(row["owner"]).decode()
            # A freshly allocated tenant can return 503 until its schema is ready.
            deadline = time.monotonic() + 8
            while True:
                try:
                    project = cipher.encrypt(drive.project_key(owner).encode())
                    break
                except Failure as error:
                    if error.status != 503 or time.monotonic() >= deadline:
                        raise
                    time.sleep(1)
            g.db.execute("UPDATE resources SET project=? WHERE id=?", (project, row["id"]))
            g.db.commit()
        return jsonify(**details(row), secrets=[
            dict(name="DRIVE9_SERVER", value=drive.url),
            dict(name="DRIVE9_API_KEY", value=cipher.decrypt(project).decode())])

    @app.get("/v1/installations/<inst>/resources/<rid>")
    def get(inst, rid):
        row = resource(inst, rid)
        require(not row["deleted"], 404, "Resource deleted")
        result = details(row)
        if not row["project"]:
            result["status"] = "pending"
        return jsonify(result)

    def remove(row):
        if row["deleted"]:
            return
        require(row["owner"], 409, "Unresolved provisioning operation")
        drive.remove(cipher.decrypt(row["owner"]).decode())
        g.db.execute("UPDATE resources SET deleted=1, owner=NULL, project=NULL WHERE id=?", (row["id"],))
        g.db.commit()

    @app.delete("/v1/installations/<inst>/resources/<rid>")
    def delete(inst, rid):
        remove(resource(inst, rid))
        return "", 204

    @app.delete("/v1/installations/<inst>")
    def uninstall(inst):
        options = body() if request.get_data() else {}
        while True:
            row = g.db.execute("SELECT * FROM resources WHERE installation=? AND deleted=0 LIMIT 1",
                               (inst,)).fetchone()
            if not row:
                break
            require(options.get("cascadeResourceDeletion") is True, 409, "Delete resources before uninstall")
            remove(row)
            lock()
        g.db.execute("DELETE FROM resources WHERE installation=?", (inst,))
        g.db.execute("DELETE FROM installations WHERE id=?", (inst,))
        g.db.commit()
        return "", 204

    return app


def from_env():
    return make_app(os.environ["MARKETPLACE_DATABASE"], Fernet(os.environ["MARKETPLACE_ENCRYPTION_KEY"]),
                    Identity(os.environ["VERCEL_INTEGRATION_ID"]),
                    Drive(os.environ["DRIVE9_SERVER"], os.environ["DRIVE9_PUBLIC_KEY"],
                          os.environ["DRIVE9_PRIVATE_KEY"]))
