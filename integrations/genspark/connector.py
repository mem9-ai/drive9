"""Private TiDB Cloud Filesystem remote MCP connector. Serve behind an authenticating TLS WSGI host."""

import base64
import hashlib
import json
import os
import re
import secrets
import selectors
import sqlite3
import subprocess
import tempfile
import time
from contextlib import closing
from urllib.parse import urlencode, urlsplit

import requests
from cryptography.fernet import Fernet
from flask import Flask, g, jsonify, redirect, render_template_string, request, session

from integrations.vercel.provider import Drive, Failure, RejectedProvision, require

DAY = 86400
ACCESS_TTL = 3600
PROTOCOL_VERSION = "2025-06-18"
PREFIX = "/genspark"
TOOLS = {"drive9_ls", "drive9_read", "drive9_write", "drive9_rm", "drive9_grep"}
SCHEMA = """
CREATE TABLE IF NOT EXISTS spaces(subject TEXT PRIMARY KEY, tenant TEXT UNIQUE,
  owner BLOB, credential BLOB, renew_at INTEGER);
CREATE TABLE IF NOT EXISTS codes(digest TEXT PRIMARY KEY, subject TEXT NOT NULL,
  challenge TEXT NOT NULL, expires INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS grants(access TEXT PRIMARY KEY, refresh TEXT UNIQUE NOT NULL,
  subject TEXT NOT NULL, access_until INTEGER NOT NULL, refresh_until INTEGER NOT NULL,
  family TEXT NOT NULL UNIQUE);
CREATE TABLE IF NOT EXISTS spent_refresh(digest TEXT PRIMARY KEY,
  family TEXT NOT NULL REFERENCES grants(family) ON DELETE CASCADE);
CREATE INDEX IF NOT EXISTS spent_family ON spent_refresh(family);
"""


def digest(value):
    return hashlib.sha256(value.encode()).hexdigest()


def stdio_tool(
    binary, server, key, message, *, timeout=45, output_limit=8 * 1024 * 1024
):
    # Input is always a JSON frame, never a user-selected flag or shell command.
    deadline = time.monotonic() + timeout
    try:
        with tempfile.TemporaryFile() as frame:
            frame.write(json.dumps(message).encode() + b"\n")
            frame.seek(0)
            with subprocess.Popen(
                [binary, "mcp", "--root", PREFIX],
                stdin=frame,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                env={
                    "HOME": "/nonexistent",
                    "DRIVE9_SERVER": server,
                    "DRIVE9_API_KEY": key,
                },
            ) as proc:
                try:
                    output = bytearray()
                    with selectors.DefaultSelector() as poll:
                        poll.register(proc.stdout, selectors.EVENT_READ)
                        while True:
                            remaining = deadline - time.monotonic()
                            require(
                                remaining > 0 and poll.select(remaining),
                                504,
                                "TiDB Cloud Filesystem tool timed out",
                            )
                            chunk = os.read(proc.stdout.fileno(), 65536)
                            if not chunk:
                                break
                            require(
                                len(output) + len(chunk) <= output_limit,
                                502,
                                "TiDB Cloud Filesystem tool output too large",
                            )
                            output.extend(chunk)
                    require(
                        proc.wait(timeout=max(0, deadline - time.monotonic())) == 0,
                        502,
                        "TiDB Cloud Filesystem tool failed",
                    )
                finally:
                    if proc.poll() is None:
                        proc.kill()
        return json.loads(output) if output else None
    except subprocess.TimeoutExpired:
        raise Failure(504, "TiDB Cloud Filesystem tool timed out") from None
    except (OSError, ValueError):
        raise Failure(502, "TiDB Cloud Filesystem tool unavailable") from None


def make_app(database, cipher, signing_key, issuer, client_id, callback, drive, tool):
    for uri in (issuer, callback):
        parsed = urlsplit(uri)
        if (
            parsed.scheme != "https"
            or not parsed.hostname
            or parsed.username
            or parsed.password
            or parsed.fragment
            or parsed.query
        ):
            raise ValueError("Expected a fixed HTTPS URL")
    if urlsplit(issuer).path or not client_id or not signing_key:
        raise ValueError("Expected an HTTPS origin, client ID and signing key")
    resource = issuer + "/mcp"
    app = Flask(__name__)
    app.config.update(
        SECRET_KEY=signing_key,
        SESSION_COOKIE_SECURE=True,
        SESSION_COOKIE_HTTPONLY=True,
        SESSION_COOKIE_SAMESITE="Lax",
        MAX_CONTENT_LENGTH=28 * 1024 * 1024,
    )
    with closing(sqlite3.connect(database)) as db:
        db.executescript(SCHEMA)
        db.execute("BEGIN IMMEDIATE")
        if "family" not in {r[1] for r in db.execute("PRAGMA table_info(grants)")}:
            # Earlier pilot versions discarded refresh history. Require new consent
            # for those grants; keep all tenant ownership and file data.
            db.execute("DELETE FROM grants")
            db.execute("ALTER TABLE grants ADD COLUMN family TEXT")
            db.execute("CREATE UNIQUE INDEX grant_family ON grants(family)")
        db.commit()

    @app.before_request
    def begin():
        require(request.is_secure, 400, "HTTPS required")
        origin = request.headers.get("Origin")
        require(origin is None or origin == issuer, 403, "Untrusted origin")
        g.db = sqlite3.connect(database, timeout=5)
        g.db.execute("PRAGMA foreign_keys=ON")
        g.db.row_factory = sqlite3.Row

    @app.teardown_request
    def close(_err):
        if "db" in g:
            g.db.close()

    @app.after_request
    def headers(response):
        response.headers.update(
            {
                "Cache-Control": "no-store",
                "Referrer-Policy": "no-referrer",
                "X-Frame-Options": "DENY",
                "X-Content-Type-Options": "nosniff",
            }
        )
        return response

    @app.errorhandler(Failure)
    def failed(error):
        resp = jsonify(error=error.message)
        resp.status_code = error.status
        if error.status == 401 and request.path == "/mcp":
            resp.headers["WWW-Authenticate"] = (
                f'Bearer resource_metadata="{issuer}/.well-known/oauth-protected-resource/mcp"'
            )
        return resp

    @app.errorhandler(sqlite3.OperationalError)
    def busy(_err):
        return jsonify(error="Connector state unavailable"), 503

    @app.get("/.well-known/oauth-protected-resource/mcp")
    def protected():
        return jsonify(
            resource=resource,
            authorization_servers=[issuer],
            scopes_supported=["files"],
        )

    @app.get("/.well-known/oauth-authorization-server")
    def metadata():
        return jsonify(
            issuer=issuer,
            authorization_endpoint=issuer + "/authorize",
            token_endpoint=issuer + "/token",
            revocation_endpoint=issuer + "/revoke",
            grant_types_supported=["authorization_code", "refresh_token"],
            response_types_supported=["code"],
            code_challenge_methods_supported=["S256"],
            token_endpoint_auth_methods_supported=["none"],
            scopes_supported=["files"],
        )

    @app.route("/authorize", methods=["GET", "POST"])
    def authorize():
        # REMOTE_USER is populated by the WSGI host AFTER successful browser
        # authentication. Never accept a caller-supplied HTTP identity header.
        subject = request.environ.get("REMOTE_USER")
        require(subject, 401, "Sign in through the configured identity provider")
        if request.method == "GET":
            q = request.args
            require(
                q.get("client_id") == client_id
                and q.get("redirect_uri") == callback
                and q.get("response_type") == "code"
                and q.get("resource", resource) == resource
                and q.get("scope", "files") == "files"
                and q.get("code_challenge_method") == "S256"
                and re.fullmatch(r"[A-Za-z0-9_-]{43}", q.get("code_challenge", ""))
                and len(q.get("state", "")) <= 512,
                400,
                "invalid_request",
            )
            session.clear()
            session["consent"] = [
                subject,
                q["code_challenge"],
                q.get("state"),
                secrets.token_urlsafe(32),
                time.time() + 300,
            ]
            return render_template_string(
                "<h1>Connect TiDB Cloud Filesystem</h1><p>Allow this agent to read, write, search and delete files in your "
                'dedicated workspace as {{user}}?</p><form method="post"><input type="hidden" name="csrf" '
                'value="{{csrf}}"><button>Allow access</button></form>',
                user=subject,
                csrf=session["consent"][3],
            )
        consent = session.pop("consent", None)
        require(
            consent
            and consent[0] == subject
            and consent[4] > time.time()
            and secrets.compare_digest(
                consent[3].encode(), request.form.get("csrf", "").encode()
            ),
            403,
            "Invalid consent",
        )
        code = secrets.token_urlsafe(32)
        g.db.execute(
            "INSERT INTO codes VALUES(?,?,?,?)",
            (digest(code), subject, consent[1], time.time() + 120),
        )
        g.db.commit()
        params = {"code": code}
        if consent[2] is not None:
            params["state"] = consent[2]
        return redirect(callback + "?" + urlencode(params))

    def allocate(subject):
        inserted = g.db.execute(
            "INSERT OR IGNORE INTO spaces(subject) VALUES(?)", (subject,)
        ).rowcount
        g.db.commit()  # Durable reservation before a non-replayable remote operation.
        if inserted:
            try:
                tenant, owner = drive.provision()
            except RejectedProvision:
                g.db.execute(
                    "DELETE FROM spaces WHERE subject=? AND owner IS NULL", (subject,)
                )
                g.db.commit()
                raise
            g.db.execute(
                "UPDATE spaces SET tenant=?,owner=? WHERE subject=?",
                (tenant, cipher.encrypt(owner.encode()), subject),
            )
            g.db.commit()

    def credential(subject):
        row = g.db.execute(
            "SELECT * FROM spaces WHERE subject=?", (subject,)
        ).fetchone()
        require(row and row["owner"], 503, "Tenant allocation pending reconciliation")
        if row["credential"] and row["renew_at"] > time.time():
            return cipher.decrypt(row["credential"]).decode()
        owner = cipher.decrypt(row["owner"]).decode()
        key = drive.project_key(owner, subject="genspark", prefix=PREFIX)
        won = g.db.execute(
            "UPDATE spaces SET credential=?,renew_at=? WHERE subject=? AND credential IS ?",
            (
                cipher.encrypt(key.encode()),
                time.time() + 29 * DAY,
                subject,
                row["credential"],
            ),
        ).rowcount
        g.db.commit()
        if won:
            return key
        winner = g.db.execute(
            "SELECT credential FROM spaces WHERE subject=?", (subject,)
        ).fetchone()
        return cipher.decrypt(winner["credential"]).decode()

    def refresh_grant(value):
        row = g.db.execute(
            "SELECT subject,family FROM grants WHERE refresh=? AND refresh_until>?",
            (value, time.time()),
        ).fetchone()
        if row is None:
            g.db.execute(
                "DELETE FROM grants WHERE family=(SELECT family FROM spent_refresh WHERE digest=?)",
                (value,),
            )
            g.db.commit()
            raise Failure(400, "invalid_grant")
        return row

    @app.post("/token")
    def token():
        f = request.form
        require(
            f.get("client_id") == client_id
            and f.get("resource", resource) == resource
            and f.get("scope", "files") == "files",
            400,
            "invalid_request",
        )
        now = time.time()
        if f.get("grant_type") == "authorization_code":
            require(
                f.get("redirect_uri") == callback
                and re.fullmatch(
                    r"[A-Za-z0-9._~-]{43,128}", f.get("code_verifier", "")
                ),
                400,
                "invalid_grant",
            )
            code = digest(f.get("code", ""))
            row = g.db.execute(
                "SELECT * FROM codes WHERE digest=? AND expires>?", (code, now)
            ).fetchone()
            challenge = (
                base64.urlsafe_b64encode(
                    hashlib.sha256(f["code_verifier"].encode()).digest()
                )
                .decode()
                .rstrip("=")
            )
            require(
                row and secrets.compare_digest(row["challenge"], challenge),
                400,
                "invalid_grant",
            )
            subject = row["subject"]
            allocate(subject)
            credential(subject)
            family = secrets.token_urlsafe(32)
            g.db.execute("BEGIN IMMEDIATE")
            require(
                g.db.execute(
                    "DELETE FROM codes WHERE digest=? AND expires>?",
                    (code, time.time()),
                ).rowcount,
                400,
                "invalid_grant",
            )
        elif f.get("grant_type") == "refresh_token":
            old = digest(f.get("refresh_token", ""))
            current = refresh_grant(old)
            subject, family = current["subject"], current["family"]
            credential(subject)
            g.db.execute("BEGIN IMMEDIATE")
            refresh_grant(old)  # Recheck after any remote work or concurrent revoke.
        else:
            raise Failure(400, "unsupported_grant_type")
        access, refresh = secrets.token_urlsafe(32), secrets.token_urlsafe(48)
        now = time.time()
        values = (digest(access), digest(refresh), now + ACCESS_TTL, now + 30 * DAY)
        if f["grant_type"] == "refresh_token":
            g.db.execute(
                "UPDATE grants SET access=?,refresh=?,access_until=?,refresh_until=? WHERE family=?",
                (*values, family),
            )
            g.db.execute(
                "INSERT INTO spent_refresh(digest,family) VALUES(?,?)", (old, family)
            )
        else:
            g.db.execute(
                "INSERT INTO grants(access,refresh,access_until,refresh_until,subject,family) VALUES(?,?,?,?,?,?)",
                (*values, subject, family),
            )
        g.db.commit()
        return jsonify(
            access_token=access,
            refresh_token=refresh,
            expires_in=ACCESS_TTL,
            token_type="Bearer",
            scope="files",
        )

    @app.post("/revoke")
    def revoke():
        require(request.form.get("client_id") == client_id, 400, "invalid_client")
        value = digest(request.form.get("token", ""))
        g.db.execute(
            """DELETE FROM grants WHERE access=? OR refresh=? OR family=(
                   SELECT family FROM spent_refresh WHERE digest=?)""",
            (value, value, value),
        )
        g.db.commit()
        return "", 200

    @app.route("/mcp", methods=["GET", "POST", "DELETE"])
    def mcp():
        auth = request.authorization
        require(
            auth and auth.type.lower() == "bearer" and auth.token, 401, "invalid_token"
        )
        grant = g.db.execute(
            "SELECT subject FROM grants WHERE access=? AND access_until>?",
            (digest(auth.token), time.time()),
        ).fetchone()
        require(grant, 401, "invalid_token")
        if request.method != "POST":
            return "", 405, {"Allow": "POST"}
        require(
            request.mimetype == "application/json", 415, "Expected application/json"
        )
        message = request.get_json(silent=True)
        require(
            isinstance(message, dict)
            and message.get("jsonrpc") == "2.0"
            and isinstance(message.get("method"), str),
            400,
            "Invalid JSON-RPC message",
        )
        initializing = message["method"] == "initialize"
        version = request.headers.get("MCP-Protocol-Version")
        require(
            version == PROTOCOL_VERSION or (initializing and version is None),
            400,
            "Unsupported or missing MCP-Protocol-Version",
        )
        if message["method"] == "tools/call":
            params = message.get("params", {})
            args = params.get("arguments", {}) if isinstance(params, dict) else None
            require(isinstance(args, dict), 400, "Invalid arguments")
            require(
                isinstance(params.get("name"), str) and params["name"] in TOOLS,
                403,
                "Tool outside grant",
            )
            for field in ("path", "src", "dst"):
                path = args.get(field)
                require(
                    not isinstance(path, str) or ".." not in path.split("/"),
                    403,
                    "Path outside workspace",
                )
        key = credential(grant["subject"])
        g.db.commit()
        require(
            g.db.execute(
                "SELECT 1 FROM grants WHERE access=? AND access_until>?",
                (digest(auth.token), time.time()),
            ).fetchone(),
            401,
            "invalid_token",
        )
        result = tool(key, message)
        if initializing and result and "result" in result:
            # The stdio CLI supports older revisions; negotiate only this HTTP
            # connector's single-message transport with the remote client.
            result["result"]["protocolVersion"] = PROTOCOL_VERSION
        if message["method"] == "tools/list" and result and "result" in result:
            catalog = result["result"]
            catalog["tools"] = [
                item for item in catalog["tools"] if item["name"] in TOOLS
            ]
        return ("", 202) if result is None else jsonify(result)

    return app


class WorkspaceDrive(Drive):
    def project_key(self, owner, *, subject, prefix):
        # A 202 allocation can precede tenant readiness. Retry explicit 503s
        # on the recorded tenant, outside the ledger write transaction.
        deadline = time.monotonic() + 8
        directory_ready = False
        while True:
            try:
                if not directory_ready:
                    self._ensure_directory(owner, prefix)
                    directory_ready = True
                return super().project_key(owner, subject=subject, prefix=prefix)
            except Failure as error:
                if error.status != 503:
                    raise
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise Failure(
                        503, "Workspace is not ready; retry authorization"
                    ) from None
                time.sleep(min(1, remaining))

    def _ensure_directory(self, owner, prefix):
        # Initialize the actual directory before exposing it as the MCP root.
        # A retry after a lost mkdir reply must also succeed.
        url = self.url + "/v1/fs" + prefix
        opts = {
            "headers": {"Authorization": "Bearer " + owner},
            "timeout": (5, 25),
            "allow_redirects": False,
        }
        try:
            result = requests.post(url + "?mkdir", **opts)
            if result.status_code == 409:
                result = requests.head(url, **opts)
                require(result.status_code != 503, 503, "Workspace directory not ready")
                require(
                    result.status_code == 200
                    and result.headers.get("X-Dat9-IsDir") == "true",
                    502,
                    "Workspace directory unavailable",
                )
            else:
                require(result.status_code != 503, 503, "Workspace directory not ready")
                require(
                    result.status_code == 200, 502, "Workspace directory unavailable"
                )
        except requests.RequestException:
            raise Failure(502, "Workspace directory unavailable") from None


def from_env():
    binary = os.environ["DRIVE9_MCP_BINARY"]
    if not os.path.isabs(binary) or not os.access(binary, os.X_OK):
        raise ValueError("Expected an absolute executable DRIVE9_MCP_BINARY")
    drive = WorkspaceDrive(
        os.environ["DRIVE9_SERVER"],
        os.environ["DRIVE9_PUBLIC_KEY"],
        os.environ["DRIVE9_PRIVATE_KEY"],
    )
    return make_app(
        os.environ["GENSPARK_DB"],
        Fernet(os.environ["GENSPARK_ENCRYPTION_KEY"]),
        os.environ["GENSPARK_SESSION_SECRET"],
        os.environ["CONNECTOR_ORIGIN"],
        os.environ["GENSPARK_CLIENT_ID"],
        os.environ["GENSPARK_REDIRECT_URI"],
        drive,
        lambda key, msg: stdio_tool(binary, drive.url, key, msg),
    )
