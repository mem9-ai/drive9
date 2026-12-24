"""Backup API scenarios. Only resources created in this invocation are deleted."""

import hashlib
import http.client
import json
import os
import secrets
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

if not __debug__:
    raise RuntimeError("backup checks and cleanup ownership guards require assertions")

MODE, SERVER, CLI, RUN_DIR = sys.argv[1:]
BASE = SERVER.rstrip("/")
TENANTS = "/v1/admin/tenants"
NAME = "backup-api-" + secrets.token_hex(12)
# The server copies labels during provisioning, even if queueing later fails.
MARKER = {"smoke-run": secrets.token_hex(16)}
TRANSIENT = (408, 429, 500, 502, 503, 504)
NETWORK_ERRORS = (OSError, http.client.HTTPException)
# Leave time for cleanup before the 30-minute case deadline.
DEADLINE = time.monotonic() + 24 * 60
SOURCE = TARGET = None
if MODE == "project":
    ORG = int(os.environ["DRIVE9_TEST_BACKUP_ORG"])
    SOURCE = int(os.environ["DRIVE9_TEST_SOURCE_PROJECT"])
    TARGET = int(os.environ["DRIVE9_TEST_TARGET_PROJECT"])
    assert min(ORG, SOURCE, TARGET) > 0 and SOURCE != TARGET
    AUTH = {"X-TiDB-Cloud-Authorization": "Bearer " + os.environ.pop("DRIVE9_TEST_BACKUP_JWT_TOKEN")}
else:
    AUTH = {
        "X-TiDBCloud-Public-Key": os.environ.pop("DRIVE9_TIDBCLOUD_PUBLIC_KEY"),
        "X-TiDBCloud-Private-Key": os.environ.pop("DRIVE9_TIDBCLOUD_PRIVATE_KEY"),
    }


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


opener = urllib.request.build_opener(NoRedirect)
tenants = {}
archives = set()
pending = {}
verified_projects = set()


def remaining(cap=180):
    left = DEADLINE - time.monotonic()
    assert left > 0, "case deadline reached"
    return min(cap, left)


def call(method, path, body=None, *, key=None, project=SOURCE, timeout=180):
    headers = {"Authorization": f"Bearer {key}"} if key else dict(AUTH)
    if not key and project is not None:
        sep = "&" if "?" in path else "?"
        path += f"{sep}orgId={ORG}&projectId={project}"
    if isinstance(body, dict):
        headers["Content-Type"] = "application/json"
        body = json.dumps(body).encode()
    elif body is not None:
        headers["Content-Type"] = "application/octet-stream"
    req = urllib.request.Request(BASE + path, data=body, method=method, headers=headers)
    try:
        with opener.open(req, timeout=remaining(timeout)) as resp:
            status, raw = resp.status, resp.read()
    except urllib.error.HTTPError as exc:
        # Only a file read may redirect. Never forward credentials to object storage.
        if method == "GET" and key and path.startswith("/v1/fs/") and exc.code in (301, 302, 303, 307, 308):
            url = exc.headers["Location"]
            assert url.startswith(("https://", "http://"))
            with urllib.request.urlopen(url, timeout=remaining()) as resp:
                return resp.status, resp.read()
        status, raw = exc.code, exc.read()
    if method == "GET" and path.startswith("/v1/fs/"):
        return status, raw
    return status, json.loads(raw) if raw[:1] == b"{" else {}


def expect(method, path, body=None, status=200, **kwargs):
    code, result = call(method, path, body, **kwargs)
    # Responses can contain one-time credentials. Never log the whole object.
    assert code == status, (method, path, code, status)
    return result


def poll(path, done, timeout=600, **kwargs):
    deadline = time.monotonic() + remaining(timeout)
    while time.monotonic() < deadline:
        try:
            code, result = call("GET", path, timeout=deadline - time.monotonic(), **kwargs)
        except NETWORK_ERRORS:
            code = 503
        if code in TRANSIENT:
            time.sleep(3)
            continue
        if code == 200 and done(result):
            return result
        assert code == 200 or (path == "/v1/status" and code == 409), (path, code)
        time.sleep(3)
    raise AssertionError(f"timed out waiting for {path}")


def wait_active(key, tid):
    assert key
    status = poll("/v1/status", lambda data: data["status"] == "active", key=key)
    assert status["tenant_id"] == tid, ("key belongs to a different tenant", tid)


def create_tenant(path, body, name, project, *, restoring=False):
    # Record the intent before sending. A timeout, malformed response or
    # server error can follow a successful allocation. Never repeat the POST.
    pending[name] = project
    code, data = call("POST", path, body)
    if code == 202:
        target = data["target"] if restoring else data
        tid = target["tenant_id"]
        assert tid and tid not in tenants, "missing or reused tenant ID"
        tenants[tid] = project
        del pending[name]
    elif 400 <= code < 500 and code not in TRANSIENT:
        del pending[name]
    return code, data


def create_backup(body, status=202):
    code, data = call("POST", backups, body)
    if code == 202:
        archives.add(backups + "/" + data["backup_id"])
    assert code == status, ("create backup", code, status)
    return data


def ready_backup(body):
    created = create_backup(body)
    path = backups + "/" + created["backup_id"]
    item = poll(path, lambda b: b["status"] in ("ready", "materialized", "failed"))
    assert item["status"] in ("ready", "materialized"), path
    assert item["backup_id"] == created["backup_id"]
    assert item["backup_name"] == created["backup_name"]
    return path, item


def check_retention(item, days):
    def timestamp(field):
        return datetime.fromisoformat(item[field].replace("Z", "+00:00"))

    span = (timestamp("expires_at") - timestamp("created_at")).total_seconds()
    assert abs(span - days * 86400) < 60, span
    return timestamp("created_at").astimezone(timezone.utc)


def delete_backup(path):
    expect("DELETE", path, status=204)
    expect("GET", path, status=404)
    archives.remove(path)


def restore(jobs, body, project=SOURCE, status=202):
    name = body.get("display_name", NAME + "-restored")
    code, job = create_tenant(jobs, body, name, project, restoring=True)
    assert code == status, ("restore", code, status)
    if status != 202:
        return
    target = job["target"]
    tid = target["tenant_id"]
    assert target.get("api_key")
    assert job["source"]["tenant_id"] == src_id
    rid = job["restore_id"]
    path = jobs + "/" + rid
    result = poll(path, lambda r: r["status"] in ("ready", "failed", "rolled_back"))
    assert result["status"] == "ready", (rid, result["status"])
    assert result["restore_id"] == rid and result["target"]["tenant_id"] == tid
    assert "api_key" not in result["target"]
    wait_active(target["api_key"], tid)
    return rid, tid, target["api_key"]


def check_events(tid, rid):
    def recorded(page):
        statuses = {event["status"] for event in page["events"]
                    if event["type"] == "EventRestoreBackup"
                    and event.get("detail", {}).get("restore_id") == rid}
        return {"started", "succeeded"} <= statuses

    poll(f"{TENANTS}/{tid}/events?limit=100", recorded, timeout=60)


def check_project():
    path, _ = ready_backup({})
    jobs = path + "/restore-jobs"
    # A project-scoped caller cannot remove the target's project label.
    restore(jobs, {"project_id": 0}, status=403)
    rid, tid, _ = restore(jobs, {"project_id": TARGET}, project=TARGET)
    assert expect("GET", source)["project_id"] == SOURCE
    target = f"{TENANTS}/{tid}"
    assert expect("GET", target, project=TARGET)["project_id"] == TARGET
    expect("GET", target, status=404)
    history = expect("GET", jobs)["items"]
    assert len(history) == 1 and history[0]["restore_id"] == rid
    for job in [expect("GET", jobs + "/" + rid), *history]:
        assert job["source"]["display_name"] == NAME
        assert job["target"] == {"tenant_id": tid}


def check_limit():
    limit = int(os.environ["DRIVE9_TEST_BACKUP_LIMIT"])
    assert 1 <= limit <= 10, "use a staging tenant with a small configured limit"
    for _ in range(limit):
        ready_backup({})
    assert create_backup({}, 409)["code"] == "backup_limit_reached"
    assert len(expect("GET", backups)["items"]) == limit


def check_settings():
    path = source + "/backup-setting"
    setting = expect("GET", path)
    assert setting["tenant_id"] == src_id and setting["retention"] == {"days": 7}
    for invalid in ({"retention": {"days": 0}}, {"retention": {"days": 31}}, {"retention": {}}):
        expect("PUT", path, invalid, status=400)
        create_backup(invalid, 400)
    expect("PUT", path, {}, status=400)
    expect("DELETE", path, status=405)
    for days in (1, 30):
        setting = expect("PUT", path, {"retention": {"days": days}})
        assert setting["retention"]["days"] == days
    for invalid in ("x" * 129, "invalid\nname"):
        create_backup({"backup_name": invalid}, 400)

    # Remove the override archive before creating the inherited one. This
    # keeps the smoke usable with a single backup slot.
    name = "名" * 128
    archive, item = ready_backup({"backup_name": " " + name + " ", "retention": {"days": 1}})
    assert item["backup_name"] == name
    check_retention(item, 1)
    assert expect("GET", path)["retention"]["days"] == 30
    assert any(b["backup_id"] == item["backup_id"] and b["backup_name"] == name
               for b in expect("GET", backups)["items"])
    delete_backup(archive)


def write_files():
    small = b"backup-api-small\n"
    expect("PUT", "/v1/fs/backup-small.txt", small, key=src_key)
    large = os.urandom(1200000)
    fixture = Path(RUN_DIR) / "backup-large.bin"
    fixture.write_bytes(large)
    home = Path(RUN_DIR) / "backup-api-home"
    home.mkdir(exist_ok=True)
    # Only the source's owner token is needed for the multipart fixture.
    env = dict(PATH=os.environ["PATH"], HOME=str(home), DRIVE9_SERVER=BASE, DRIVE9_API_KEY=src_key)
    for var in ("HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY", "http_proxy", "https_proxy",
                "no_proxy", "SSL_CERT_FILE", "SSL_CERT_DIR"):
        if var in os.environ:
            env[var] = os.environ[var]
    subprocess.run([CLI, "fs", "cp", str(fixture), ":/backup-large.bin"], env=env,
                   check=True, stdout=subprocess.DEVNULL, timeout=remaining())
    stat = subprocess.run([CLI, "fs", "stat", "-o", "json", ":/backup-large.bin"], env=env,
                          check=True, capture_output=True, timeout=remaining())
    assert json.loads(stat.stdout)["storage_type"] not in (None, "", "db9", "inline")
    return small, hashlib.sha256(large).digest()


def delete_source(archive):
    code, _ = call("DELETE", source)
    assert code in (200, 202, 204), code
    deadline = time.monotonic() + remaining(600)
    while time.monotonic() < deadline:
        code, tenant = call("GET", source)
        assert code in (200, 404), code
        if code == 404 or tenant["status"] == "deleted":
            break
        time.sleep(3)
    else:
        raise AssertionError("source is still deleting")
    final = poll(archive, lambda b: b["status"] in ("materialized", "failed"))
    assert final["status"] == "materialized", archive


def smoke():
    check_settings()
    small, digest = write_files()
    archive, item = ready_backup({})
    created = check_retention(item, 30)
    assert item["backup_name"] == created.strftime("backup-%Y%m%d-%H%M%S.%f")[:-3]
    assert item["row_count"] > 0 and item["object_count"] >= 1
    jobs = archive + "/restore-jobs"
    ids = set()
    for deleted in (False, True):
        if deleted:
            delete_source(archive)
        assert any(b["backup_id"] == item["backup_id"] and b["backup_name"] == item["backup_name"]
                   for b in expect("GET", backups)["items"])
        # The first restore inherits the source metadata. The second supplies
        # explicit overrides and exercises the archive after source deletion.
        body = {"display_name": NAME + "-custom", "label": {**MARKER, "case": "custom"}, "max_file_count": 456} if deleted else {}
        rid, tid, key = restore(jobs, body)
        ids.add(rid)
        target = expect("GET", f"{TENANTS}/{tid}")
        assert target["display_name"] == (NAME + "-custom" if deleted else NAME + "-restored")
        assert target["label"] == {**MARKER, "case": "custom" if deleted else "source"}
        assert target["quota"]["config"]["max_file_count"] == (456 if deleted else 123)
        assert expect("GET", "/v1/fs/backup-small.txt", key=key) == small
        large = expect("GET", "/v1/fs/backup-large.bin", key=key)
        assert hashlib.sha256(large).digest() == digest
        check_events(src_id, rid)
        check_events(tid, rid)
    history = expect("GET", jobs)["items"]
    assert len(history) == len(ids) == 2 and {j["restore_id"] for j in history} == ids
    for job in history:
        assert job["status"] == "ready" and job["source"]["tenant_id"] == src_id
        assert job["target"]["display_name"] and "api_key" not in job["target"]
    delete_backup(archive)


def verify_placement(tid, project, name):
    # A scoped 404 may mean wrong project. Require a matching read before
    # deleting a reconciled resource or accepting absence in that scope.
    row = expect("GET", f"{TENANTS}/{tid}", project=project, timeout=10)
    assert row["tenant_id"] == tid and row["display_name"] == name
    assert row["label"].get("smoke-run") == MARKER["smoke-run"]
    assert row.get("project_id") == project
    verified_projects.add(tid)


def reconcile(name, project):
    # The display-name filter may also find partial matches. Refuse ambiguous
    # or foreign results, even if they have the expected display name.
    page = expect("GET", f"{TENANTS}?display_name={name}&page_size=100",
                  project=project, timeout=10)
    matches = [row for row in page["tenants"] if row["display_name"] == name]
    if not matches:
        return False
    assert len(matches) == 1 and not page.get("next_page"), "ambiguous tenant list"
    tid = matches[0]["tenant_id"]
    assert tid and tid not in tenants
    verify_placement(tid, project, name)
    tenants[tid] = project
    return True


def cleanup():
    global DEADLINE
    # Share the reserve across all resources. Try every deletion before
    # retrying conflicts so a busy archive cannot starve unrelated targets.
    DEADLINE = min(DEADLINE + 5 * 60, time.monotonic() + 5 * 60)
    failures = []
    for name, project in pending.items():
        for attempt in range(3):
            try:
                if reconcile(name, project):
                    break
            except Exception as exc:
                print("reconcile", name, project, type(exc).__name__, file=sys.stderr)
            if attempt < 2:
                time.sleep(3)
        else:
            failures.append(("unresolved allocation", name, project))

    paths = [(path, SOURCE) for path in archives]
    for tid, project in reversed(list(tenants.items())):
        if project is not None and tid not in verified_projects:
            try:
                verify_placement(tid, project, NAME if tid == src_id else NAME + "-restored")
            except Exception as exc:
                failures.append(("unverified placement", tid, project, type(exc).__name__))
                continue
        paths.append((f"{TENANTS}/{tid}", project))
    while paths and time.monotonic() < DEADLINE:
        retry = []
        for path, project in paths:
            try:
                code, _ = call("DELETE", path, project=project, timeout=10)
                if code in TRANSIENT or code == 409:
                    retry.append((path, project))
                elif code not in (200, 202, 204, 404):
                    failures.append((path, project, code))
            except NETWORK_ERRORS:
                retry.append((path, project))
            except Exception as exc:
                failures.append((path, project, type(exc).__name__))
        paths = retry
        if paths:
            time.sleep(3)
    if failures or paths:
        print("cleanup failures", failures + paths, file=sys.stderr)
        if sys.exc_info()[0] is None:
            raise AssertionError("cleanup failed")


try:
    request = {"display_name": NAME, "label": MARKER}
    if MODE == "smoke":
        request.update(label={**MARKER, "case": "source"}, max_file_count=123)
    code, src = create_tenant(TENANTS, request, NAME, SOURCE)
    assert code == 202, ("provision", code)
    src_id = src["tenant_id"]
    source = f"{TENANTS}/{src_id}"
    backups = source + "/backups"
    src_key = src["api_key"]
    wait_active(src_key, src_id)
    if MODE == "free":
        assert create_backup({}, 402)["code"] == "free_backup_forbidden"
        assert not expect("GET", backups)["items"]
    elif MODE == "limit":
        check_limit()
    elif MODE == "project":
        check_project()
    elif MODE == "smoke":
        smoke()
    else:
        raise ValueError("unknown scenario")
finally:
    cleanup()
