"""TiDB Cloud Filesystem native Marketplace provider for a private free-plan preview."""

import fcntl
import hashlib
import json
import os
import re
import sqlite3
import time
import uuid
from contextlib import closing
from urllib.parse import quote, urlsplit

import jwt
import requests
from cryptography.fernet import Fernet, InvalidToken
from flask import Flask, g, jsonify, redirect, render_template_string, request, url_for

ISSUER = "https://marketplace.vercel.com"
PLAN = dict(id="free-test", type="subscription", name="Free test",
            description="A TiDB Cloud Filesystem test workspace with a 30-day project credential.",
            paymentMethodRequired=False, cost="$0")


class Failure(Exception):
    def __init__(self, status, message):
        self.status = status
        self.message = message


# These TiDB Cloud Filesystem errors are returned before allocating a tenant. HTTP status
# alone is ambiguous: the cloud provider can return 4xx after allocation.
PREALLOCATION_ERRORS = {
    (400, "public_key and private_key are required"),
    (400, "both public_key and private_key must be provided together"),
    (404, "admin tenant API not enabled"),
    (502, "TiDB Cloud billing plan lookup failed"),
}


class RejectedProvision(Failure):
    """TiDB Cloud Filesystem explicitly declined the allocation."""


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


def sso_arg(name, limit):
    values = request.args.getlist(name)
    if not values:
        return None
    value = values[0]
    require(len(values) == 1 and len(value.encode("utf-8")) <= limit
            and all(c.isprintable() for c in value), 400, "Invalid login parameter")
    return value


def exchange_sso(code, state, client_id, secret):
    payload = dict(code=code, client_id=client_id, client_secret=secret)
    if state is not None:
        payload["state"] = state
    try:
        response = requests.post("https://api.vercel.com/v1/integrations/sso/token",
                                 json=payload, timeout=(3, 5), allow_redirects=False)
    except requests.RequestException:
        raise Failure(503, "Login service unavailable") from None
    require(response.status_code != 429 and response.status_code < 500, 503, "Login service unavailable")
    try:
        result = response.json()
    except ValueError:
        result = None
    if response.status_code in (400, 401, 403):
        error = result.get("error") if isinstance(result, dict) else None
        reason = error.get("code") if isinstance(error, dict) else error
        if reason in ("invalid_client", "invalid_client_secret"):
            raise Failure(502, "Login configuration error")
        raise Failure(401, "Login code rejected")
    require(response.status_code == 200 and isinstance(result, dict), 502, "Invalid login response")
    token = result.get("id_token")
    require(isinstance(token, str) and 0 < len(token) <= 16384 and token.isascii(),
            502, "Invalid login token")
    return token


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
            if not response.ok:
                try:
                    error = response.json()
                except ValueError:
                    error = {}
                message = error.get("error") if isinstance(error, dict) else None
                if path == "/v1/admin/tenants" and isinstance(message, str):
                    if response.status_code == 403 and message == "admin API is not available for free TiDB Cloud organizations":
                        raise RejectedProvision(503, "TiDB Cloud Filesystem provider requires a billing-enabled TiDB Cloud organization")
                    if (response.status_code, message) in PREALLOCATION_ERRORS:
                        raise RejectedProvision(503, "Provisioning request declined by TiDB Cloud Filesystem")
                if (method == "DELETE" and path.startswith("/v1/admin/tenants/")
                        and response.status_code == 404 and message == "tenant not found"):
                    return {"status": "deleted"}
            if response.status_code == 503:
                raise Failure(503, "TiDB Cloud Filesystem is temporarily unavailable")
            require(200 <= response.status_code < 300, 502, "TiDB Cloud Filesystem rejected the operation")
            result = response.json()
            require(isinstance(result, dict), 502, "Malformed TiDB Cloud Filesystem response")
            return result
        except (ValueError, requests.RequestException):
            raise Failure(502, "TiDB Cloud Filesystem response unavailable") from None

    def provision(self):
        result = self.call("POST", "/v1/admin/tenants",
                           data={**self.credentials, "tidbcloud_spending_limit": 0})
        key = result.get("api_key")
        require(isinstance(key, str) and key and result.get("tenant_id"), 502,
                "Incomplete provisioning response")
        return result["tenant_id"], key

    def project_key(self, owner, *, subject="vercel-project", prefix="/"):
        result = self.call("POST", "/v1/tokens", owner, {
            "subject": subject, "ttl_seconds": 30 * 86400,
            "scopes": [{"prefix": prefix, "ops": ["read", "list", "write", "delete", "search"]}]})
        token = result.get("token")
        require(isinstance(token, str) and token, 502, "Missing project credential")
        return token

    def remove(self, tenant):
        result = self.call("DELETE", "/v1/admin/tenants/" + quote(tenant, safe=""), data=self.credentials)
        require(result.get("status") in {"deleted", "deleting", "ok"}, 502,
                "Unconfirmed tenant deletion")


SCHEMA = """
CREATE TABLE IF NOT EXISTS installations (
    id TEXT PRIMARY KEY, account TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS resources (
    id TEXT PRIMARY KEY, installation TEXT NOT NULL, name TEXT NOT NULL,
    request_key TEXT NOT NULL, tenant TEXT, owner BLOB, project BLOB,
    deleted INTEGER NOT NULL DEFAULT 0, UNIQUE(installation, request_key)
);
CREATE TABLE IF NOT EXISTS resumed_requests (
    installation TEXT NOT NULL, request_key TEXT NOT NULL, resource TEXT NOT NULL,
    PRIMARY KEY(installation, request_key)
);
CREATE UNIQUE INDEX IF NOT EXISTS live_names ON resources(installation, name) WHERE deleted=0;
"""


def make_app(database, cipher, identity, drive, *, sso_secret=None):
    app = Flask(__name__)
    app.config["MAX_CONTENT_LENGTH"] = 65536
    with closing(sqlite3.connect(database)) as db:
        db.executescript(SCHEMA)
        if any(row[1] == "token" for row in db.execute("PRAGMA table_info(installations)")):
            db.execute("PRAGMA secure_delete=ON")
            db.execute("ALTER TABLE installations DROP COLUMN token")
            db.commit()
        if not any(row[1] == 'removing' for row in db.execute('PRAGMA table_info(resources)')):
            db.execute('ALTER TABLE resources ADD COLUMN removing INTEGER NOT NULL DEFAULT 0')
            db.commit()

    @app.before_request
    def begin():
        if request.method == "OPTIONS":
            return "", 204
        if request.url_rule is None or request.endpoint in ("callback", "dashboard"):
            return
        header = request.headers.get("Authorization", "")
        require(header[:7].lower() == "bearer " and len(header) < 16384, 401, "Bearer token required")
        claims = identity(header[7:])
        require(claims.get("type") in (None, "access_token"), 403, "Access token required")
        args = request.view_args or {}
        inst = args.get("inst")
        subject = claims.get("sub") or ""
        require(isinstance(subject, str), 403, "Invalid subject")
        user = bool(re.fullmatch(r"account:[0-9a-fA-F]+:user:[0-9a-fA-F]+", subject))
        system = (bool(re.fullmatch(r"account:[0-9a-fA-F]+", subject)) or
                  ("sub" in claims and claims["sub"] is None)) and not (
                      "user_id" in claims or "user_role" in claims)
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
        if request.method in ("POST", "PUT", "DELETE"):
            # The preview runs on one persistent POSIX host. Serialize only mutations
            # to the same installation; process exit automatically releases flock.
            suffix = hashlib.sha256(inst.encode()).hexdigest()
            g.guard = open(f"{database}.{suffix}.lock", "a+b")
            try:
                fcntl.flock(g.guard, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise Failure(503, "Installation operation in progress") from None
        row = g.db.execute("SELECT account FROM installations WHERE id=?", (inst,)).fetchone()
        if row:
            require(row["account"] == claims["account_id"], 403, "Installation mismatch")
        elif request.endpoint != "install":
            if request.endpoint == "uninstall":
                return jsonify(finalized=True)
            raise Failure(404, "Installation missing")
        g.account = claims["account_id"]

    @app.teardown_request
    def close(_error):
        if "db" in g:
            g.db.close()
        if "guard" in g:
            g.guard.close()

    @app.after_request
    def no_cache(response):
        response.headers["Cache-Control"] = "no-store"
        if request.path in ("/callback", "/dashboard"):
            response.headers["Referrer-Policy"] = "no-referrer"
            response.headers["Content-Security-Policy"] = "default-src 'none'; frame-ancestors 'none'; form-action 'none'; base-uri 'none'"
        return response

    @app.errorhandler(sqlite3.OperationalError)
    def database_error(error):
        if getattr(error, "sqlite_errorcode", 0) & 255 in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
            return failure(Failure(503, "Provider database is busy"))
        raise error

    @app.errorhandler(Failure)
    def failure(error):
        return jsonify(error={"code": str(error.status), "message": error.message}), error.status

    def sso_resources(installation, account, resource_id):
        with closing(sqlite3.connect(database)) as db:
            db.execute("PRAGMA query_only=ON")
            db.execute("BEGIN")
            require(db.execute("SELECT 1 FROM installations WHERE id=? AND account=?",
                               (installation, account)).fetchone(), 404, "Not found")
            query = """SELECT name, CASE WHEN removing THEN 'Removing' WHEN project IS NULL THEN 'Pending'
                       ELSE 'Ready' END FROM resources WHERE installation=? AND deleted=0"""
            params = [installation]
            if resource_id is not None:
                query += " AND id=?"
                params.append(resource_id)
            rows = db.execute(query + " ORDER BY name", params).fetchall()
            require(resource_id is None or rows, 404, "Not found")
        return rows

    @app.get("/callback")
    def callback():
        require(sso_secret, 503, "SSO is not configured")
        require(request.method == "GET", 405, "GET required")
        require(sso_arg("mode", 3) == "sso", 400, "Invalid mode")
        code = sso_arg("code", 4096)
        require(code, 400, "Missing code")
        state = sso_arg("state", 4096)
        rid = sso_arg("resource_id", 256)
        token = exchange_sso(code, state, identity.audience, sso_secret)
        claims = identity(token)
        require(claims.get("type") in (None, "id_token"), 401, "ID token required")
        subject = claims.get("sub")
        require(isinstance(subject, str) and re.fullmatch(r"account:[0-9a-fA-F]+:user:[0-9a-fA-F]+", subject)
                and claims.get("user_role") == "ADMIN"
                and all(isinstance(claims.get(k), str) and 0 < len(claims[k].encode()) <= 256 and claims[k].strip()
                        for k in ("account_id", "installation_id", "user_id")),
                403, "Installation administrator required")
        now = int(time.time())
        expires = min(now + 600, int(claims["exp"]))
        require(expires > now, 401, "Login expired")
        inst, account = claims["installation_id"], claims["account_id"]
        sso_resources(inst, account, rid)
        session = cipher.encrypt(json.dumps(["dashboard-v1", inst, account, claims["user_id"], expires],
                                            ensure_ascii=False).encode()).decode()
        response = redirect(url_for("dashboard", resource_id=rid), code=303)
        response.set_cookie("marketplace_sso", session, max_age=expires - now, secure=True, httponly=True,
                            samesite="Lax", path="/dashboard")
        return response

    @app.get("/dashboard")
    def dashboard():
        require(sso_secret, 503, "SSO is not configured")
        try:
            payload = cipher.decrypt(request.cookies.get("marketplace_sso", "").encode(), ttl=600)
            purpose, inst, account, uid, expires = json.loads(payload)
            require(purpose == "dashboard-v1" and isinstance(expires, int)
                    and expires > time.time(), 401, "Login expired")
        except (InvalidToken, ValueError, TypeError):
            raise Failure(401, "Login required") from None
        rows = sso_resources(inst, account, sso_arg("resource_id", 256))
        return render_template_string("""<!doctype html><html lang="en"><title>TiDB Cloud Filesystem</title>
            <h1>TiDB Cloud Filesystem</h1>{% if rows %}<ul>
            {% for name, status in rows %}<li>{{ name }} ({{ status }})</li>{% endfor %}</ul>
            {% else %}<p>No filesystems in this installation.</p>{% endif %}</html>""", rows=rows)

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
        text_field(credentials, "access_token")
        require(str(credentials.get("token_type")).lower() == "bearer", 400, "Expected Bearer credential")
        g.db.execute("INSERT OR IGNORE INTO installations(id,account) VALUES(?,?)", (inst, g.account))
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
        supplied = request.headers.get("Idempotency-Key")
        require(supplied is None or 0 < len(supplied) <= 1024, 400, "Invalid idempotency key")
        key = "key:" + supplied if supplied else "unkeyed:" + str(uuid.uuid4())
        row = g.db.execute("SELECT * FROM resources WHERE installation=? AND request_key=?", (inst, key)).fetchone()
        if not row and supplied:
            row = g.db.execute("SELECT r.* FROM resumed_requests AS k JOIN resources AS r ON r.id=k.resource "
                               "AND r.installation=k.installation WHERE k.installation=? AND k.request_key=?",
                               (inst, key)).fetchone()
        if not row:
            # An unfinished allocation has never returned a project secret. Resume it
            # even when a new UI attempt has a different key, before allocating more.
            pending = g.db.execute("SELECT * FROM resources WHERE installation=? AND project IS NULL "
                                   "AND deleted=0 LIMIT 1", (inst,)).fetchone()
            if pending:
                require(not pending["removing"], 409, "Resource deletion in progress")
                require(pending["name"] == name, 409, "Finish the pending resource: " + pending["name"])
                require(pending["owner"], 503, "Allocation requires reconciliation")
                if supplied:
                    g.db.execute("INSERT INTO resumed_requests VALUES(?,?,?)", (inst, key, pending["id"]))
                    g.db.commit()
                row = pending
        if not row:
            rid = str(uuid.uuid4())
            try:
                g.db.execute("INSERT INTO resources(id,installation,name,request_key) VALUES(?,?,?,?)",
                             (rid, inst, name, key))
            except sqlite3.IntegrityError:
                raise Failure(409, "Resource name already exists") from None
            # TiDB Cloud Filesystem cannot replay provisioning. Reserve durably before the outbound POST.
            g.db.commit()
            try:
                tenant, owner = drive.provision()
            except RejectedProvision:
                g.db.execute("DELETE FROM resources WHERE id=?", (rid,))
                g.db.commit()
                raise
            g.db.execute("UPDATE resources SET tenant=?, owner=? WHERE id=?",
                         (tenant, cipher.encrypt(owner.encode()), rid))
            g.db.commit()
            row = resource(inst, rid)
        require(not row["removing"] and not row["deleted"] and row["name"] == name, 409, "Request key conflicts with prior resource")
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
        if row["removing"]:
            result["status"] = "suspended"
        elif not row["project"]:
            result["status"] = "pending"
        return jsonify(result)

    def remove(row):
        if row["deleted"]:
            return
        require(row["owner"], 409, "Unresolved provisioning operation")
        g.db.execute("UPDATE resources SET removing=1 WHERE id=?", (row["id"],))
        g.db.commit()
        drive.remove(row["tenant"])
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
        g.db.execute("DELETE FROM resumed_requests WHERE installation=?", (inst,))
        g.db.execute("DELETE FROM resources WHERE installation=?", (inst,))
        g.db.execute("DELETE FROM installations WHERE id=?", (inst,))
        g.db.commit()
        return jsonify(finalized=True)

    return app


def from_env():
    return make_app(os.environ["MARKETPLACE_DATABASE"], Fernet(os.environ["MARKETPLACE_ENCRYPTION_KEY"]),
                    Identity(os.environ["VERCEL_INTEGRATION_ID"]),
                    Drive(os.environ["DRIVE9_SERVER"], os.environ["DRIVE9_PUBLIC_KEY"],
                          os.environ["DRIVE9_PRIVATE_KEY"]),
                    sso_secret=os.environ.get("VERCEL_INTEGRATION_CLIENT_SECRET"))
