#!/bin/sh
# drive9/api/backup-restore-api: `[prod-ext]` per-tenant backup/restore admin API and the
# tenant's backup setting (`--no-mount`). This is the raw-HTTP surface; the CLI has its own
# case (`cli/backup-restore-cli.t`).
# Requires `DRIVE9_TIDBCLOUD_PUBLIC_KEY` / `DRIVE9_TIDBCLOUD_PRIVATE_KEY`: the case provisions its
# own source tenant and lets each restore create the file system it writes into, so it never
# touches a tenant it did not create.
#
# This case drives the admin API directly (create/list/get/delete, restores, backup-setting) and
# checks the wire shapes, the setting's clamp, the created restore target, and that a deleted
# source tenant's archive stays listable and restorable. The CLI is used only to
# place the object-backed fixture, because the multipart upload protocol belongs to the client and
# is not the surface under test; its own case is `cli/backup-restore-cli.t`.
set -eu

require --req 'drive9-native-credentials' --claim 'tidbcloud-native-credentials-configured' -- sh -c '
    [ -n "${DRIVE9_TIDBCLOUD_PUBLIC_KEY:-}" ] && [ -n "${DRIVE9_TIDBCLOUD_PRIVATE_KEY:-}" ]
'

check shell --req 'drive9-native-lifecycle' --claim 'backup-restore-api-roundtrips-both-shapes-into-created-and-deleted-sources' -- sh -c '
    python3 - "$SERVER" "$CLI" "$RUN_DIR" <<'"'"'PY'"'"'
import hashlib
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request

BASE, CLI, RUN_DIR = sys.argv[1].rstrip("/"), sys.argv[2], sys.argv[3]
# One deadline for every wait in the script: the suite kills the process group at the
# case timeout, and the finally block has to run before that to delete the tenants.
CASE_DEADLINE = time.time() + 24 * 60


def remaining(cap):
    left = CASE_DEADLINE - time.time()
    if left <= 0:
        raise AssertionError("case deadline reached")
    return min(cap, left)
PUB = os.environ["DRIVE9_TIDBCLOUD_PUBLIC_KEY"]
PRIV = os.environ["DRIVE9_TIDBCLOUD_PRIVATE_KEY"]
CP = {"X-TiDBCloud-Public-Key": PUB, "X-TiDBCloud-Private-Key": PRIV}


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def call(method, path, mode, body=None, ctype="application/json", timeout=None):
    hdrs = dict(CP) if mode == "cp" else {"Authorization": f"Bearer {mode}"}
    data = None
    if body is not None:
        data = json.dumps(body).encode() if isinstance(body, dict) else body
        hdrs["Content-Type"] = ctype
    req = urllib.request.Request(BASE + path, data=data, method=method, headers=hdrs)
    # Every request is charged to the shared deadline, so a slow poll cannot start a
    # 180-second read that pushes the cleanup past the runner hard kill. Cleanup
    # calls pass an explicit short timeout instead of the deadline.
    budget = remaining(180) if timeout is None else timeout
    try:
        with urllib.request.urlopen(req, timeout=budget) as resp:
            raw = resp.read()
            return resp.status, (json.loads(raw) if raw[:1] in (b"{", b"[") else raw)
    except urllib.error.HTTPError as e:
        raw = e.read()
        return e.code, (json.loads(raw) if raw[:1] in (b"{", b"[") else raw)


def read_file(path, key):
    # An object-backed file answers with a presigned cross-origin redirect. The tenant
    # bearer key must not travel to that host, so the redirect is followed by hand and
    # without the Authorization header.
    req = urllib.request.Request(BASE + path, headers={"Authorization": f"Bearer {key}"})
    opener = urllib.request.build_opener(_NoRedirect)
    try:
        with opener.open(req, timeout=remaining(180)) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as e:
        if e.code in (301, 302, 303, 307, 308):
            with urllib.request.urlopen(e.headers["Location"], timeout=remaining(180)) as redirected:
                return redirected.status, redirected.read()
        return e.code, e.read()


def wait_active(tenant_id, key, timeout=600):
    # A provisioning response can carry status=provisioning; the data plane refuses
    # writes until the tenant is active.
    deadline = time.time() + remaining(timeout)
    while time.time() < deadline:
        st, body = call("GET", "/v1/status", key)
        if st == 200 and body.get("status") == "active":
            return
        time.sleep(3)
    raise AssertionError(f"tenant {tenant_id} did not become active in {timeout}s")


def poll(path, mode, done, timeout=600):
    deadline = time.time() + remaining(timeout)
    while time.time() < deadline:
        st, body = call("GET", path, mode)
        assert st == 200, (path, st, body)
        if done(body):
            return body
        time.sleep(3)
    raise AssertionError(f"{path} did not finish in {timeout}s")


def provision(role):
    # A display name makes a tenant a killed run leaves behind findable; /v1/provision
    # would create one without any label at all.
    st, body = call("POST", "/v1/admin/tenants", "cp",
                    body={"display_name": f"backup-restore-api-{int(time.time())}-{role}"})
    assert st == 202, (st, body)
    return body["tenant_id"], body["api_key"]


created = []
backup_id = None
try:
    src_id, src_key = provision("src")
    created.append((src_id, src_key))
    wait_active(src_id, src_key)
    # ---- data plane: one inline file, one object-backed file -------------------------------
    small = b"backup-api-small\n"
    st, body = call("PUT", "/v1/fs/backup-small.txt", src_key, body=small, ctype="application/octet-stream")
    assert st == 200, (st, body)

    large = os.urandom(1200000)
    large_path = os.path.join(RUN_DIR, "backup-large.bin")
    open(large_path, "wb").write(large)
    home = os.path.join(RUN_DIR, "backup-api-home")
    os.makedirs(home, exist_ok=True)
    env = dict(os.environ, HOME=home, DRIVE9_SERVER=BASE, DRIVE9_API_KEY=src_key)
    subprocess.run([CLI, "fs", "cp", large_path, ":/backup-large.bin"], env=env, check=True,
                   stdout=subprocess.DEVNULL)
    stat = subprocess.run([CLI, "fs", "stat", "-o", "json", ":/backup-large.bin"], env=env,
                          check=True, capture_output=True)
    assert json.loads(stat.stdout)["storage_type"] not in (None, "", "db9", "inline"), stat.stdout

    # ---- the backup setting: default, clamp, set, clear ------------------------------------
    st, setting = call("GET", f"/v1/admin/tenants/{src_id}/backup-setting", "cp")
    assert st == 200, (st, setting)
    assert setting["tenant_id"] == src_id, setting
    assert setting["retention"]["days"] == setting["retention"]["default_days"], setting
    assert setting["retention"]["source"] == "default", setting
    assert "tenant_days" not in setting["retention"], setting

    for bad in ({"retention": {"days": 0}}, {"retention": {"days": 181}}, {}):
        st, body = call("PUT", f"/v1/admin/tenants/{src_id}/backup-setting", "cp", body=bad)
        assert st == 400, (bad, st, body)

    st, setting = call("PUT", f"/v1/admin/tenants/{src_id}/backup-setting", "cp",
                       body={"retention": {"days": 30}})
    assert st == 200 and setting["retention"]["days"] == 30, (st, setting)
    assert setting["retention"]["source"] == "tenant", setting
    assert setting["retention"]["tenant_days"] == 30, setting

    # ---- backup: create, poll, list, get ---------------------------------------------------
    st, backup = call("POST", f"/v1/admin/tenants/{src_id}/backups", "cp", body={})
    assert st == 202, (st, backup)
    backup_id = backup["backup_id"]
    backup = poll(f"/v1/admin/tenants/{src_id}/backups/{backup_id}", "cp",
                  lambda b: b["status"] in ("ready", "materialized", "failed"))
    assert backup["status"] in ("ready", "materialized"), backup
    assert backup["row_count"] > 0 and backup["object_count"] >= 1, backup
    assert backup["expires_at"], backup
    # A 30-day setting must reach the row: the archive uses the tenant window, not the default.
    from datetime import datetime
    created_at = datetime.fromisoformat(backup["created_at"].replace("Z", "+00:00"))
    expires_at = datetime.fromisoformat(backup["expires_at"].replace("Z", "+00:00"))
    span_days = (expires_at - created_at).total_seconds() / 86400
    assert 29.9 < span_days < 30.1, span_days

    st, page = call("GET", f"/v1/admin/tenants/{src_id}/backups?limit=10", "cp")
    assert st == 200 and any(b["backup_id"] == backup_id for b in page["items"]), page

    # ---- restore creates the target file system ------------------------------------------
    st, restore = call("POST", f"/v1/admin/tenants/{src_id}/backups/{backup_id}/restores", "cp",
                       body={"display_name": f"backup-restore-api-{int(time.time())}-restored",
                             "label": {"case": "backup-restore-api"}})
    assert st == 202, (st, restore)
    first_restore = restore["restore_id"]
    tgt_id, tgt_key = restore.get("target_tenant_id"), restore.get("target_api_key")
    # Register the created file system before validating its other fields, so a
    # broken response cannot leak a target the cleanup would not know about.
    if tgt_id:
        created.append((tgt_id, tgt_key))
    assert tgt_id and tgt_id != src_id, restore
    assert restore["target_display_name"].startswith("backup-restore-api-"), restore
    assert tgt_key, restore
    restore = poll(f"/v1/admin/tenants/{src_id}/backups/{backup_id}/restores/{first_restore}",
                   "cp", lambda r: r["status"] in ("ready", "failed", "rolled_back"))
    assert restore["status"] == "ready" and restore["target_tenant_id"] == tgt_id, restore
    wait_active(tgt_id, tgt_key)

    st, got = read_file("/v1/fs/backup-small.txt", tgt_key)
    assert st == 200 and got == small, (st, got)
    st, got = read_file("/v1/fs/backup-large.bin", tgt_key)
    assert st == 200, st
    assert hashlib.sha256(got).digest() == hashlib.sha256(large).digest()

    # ---- the setting is cleared while the source is still live -----------------------------
    st, _ = call("DELETE", f"/v1/admin/tenants/{src_id}/backup-setting", "cp")
    assert st == 204, st
    st, setting = call("GET", f"/v1/admin/tenants/{src_id}/backup-setting", "cp")
    assert st == 200 and setting["retention"]["source"] == "default", setting

    # ---- an archive of a deleted source stays listable and restorable ----------------------
    st, _ = call("DELETE", f"/v1/admin/tenants/{src_id}", "cp", timeout=30)
    assert st in (200, 202), st
    deadline = time.time() + remaining(600)
    materialized = False
    while time.time() < deadline:
        st, body = call("GET", f"/v1/admin/tenants/{src_id}/backups/{backup_id}", "cp")
        if st == 200 and body["status"] == "materialized":
            materialized = True
            break
        if st not in (200, 404):
            raise AssertionError((st, body))
        time.sleep(3)
    assert materialized, "the archive did not materialize after the source tenant was deleted"

    st, page = call("GET", f"/v1/admin/tenants/{src_id}/backups", "cp")
    assert st == 200 and any(b["backup_id"] == backup_id for b in page["items"]), page

    st, second = call("POST", f"/v1/admin/tenants/{src_id}/backups/{backup_id}/restores", "cp",
                      body={"display_name": f"backup-restore-api-{int(time.time())}-from-deleted"})
    assert st == 202, (st, second)
    second_tgt, second_key = second.get("target_tenant_id"), second.get("target_api_key")
    if second_tgt:
        created.append((second_tgt, second_key))
    assert second_tgt and second_tgt not in (src_id, tgt_id), second
    assert second_key, second
    second = poll(f"/v1/admin/tenants/{src_id}/backups/{backup_id}/restores/{second['restore_id']}",
                  "cp", lambda r: r["status"] in ("ready", "failed", "rolled_back"))
    assert second["status"] == "ready" and second["target_tenant_id"] == second_tgt, second
    wait_active(second_tgt, second_key)

    st, got = read_file("/v1/fs/backup-small.txt", second_key)
    assert st == 200 and got == small, (st, got)
    st, got = read_file("/v1/fs/backup-large.bin", second_key)
    assert st == 200, st
    assert hashlib.sha256(got).digest() == hashlib.sha256(large).digest()

    st, restores = call("GET", f"/v1/admin/tenants/{src_id}/backups/{backup_id}/restores", "cp")
    assert st == 200 and len(restores["items"]) == 2, restores
    assert all(r["status"] == "ready" for r in restores["items"]), restores

    # ---- deleting the archive of a deleted tenant ------------------------------------------
    st, _ = call("DELETE", f"/v1/admin/tenants/{src_id}/backups/{backup_id}", "cp")
    assert st == 204, st
    deleted_backup = backup_id
    st, _ = call("GET", f"/v1/admin/tenants/{src_id}/backups/{deleted_backup}", "cp")
    assert st == 404, st
    backup_id = None

finally:
    # Cleanup runs on every path: delete the archive first (a tenant with a running backup
    # answers 409), then each tenant this case created. Each step is independent and its own
    # failure is collected, so one 409 cannot leak the rest or hide the primary exception.
    primary = sys.exc_info()[0]
    failures = []
    if backup_id is not None and created:
        try:
            status, _body = call("DELETE", f"/v1/admin/tenants/{created[0][0]}/backups/{backup_id}", "cp", timeout=30)
            if status not in (200, 202, 204, 404):
                failures.append(f"delete backup {backup_id}: HTTP {status}")
        except Exception as exc:  # noqa: BLE001 - cleanup must not mask the primary error
            failures.append(f"delete backup {backup_id}: {exc}")
    for tenant, _key in created:
        try:
            status, _body = call("DELETE", f"/v1/admin/tenants/{tenant}", "cp", timeout=30)
            if status not in (200, 202, 204, 404):
                failures.append(f"delete tenant {tenant}: HTTP {status}")
        except Exception as exc:  # noqa: BLE001 - cleanup must not mask the primary error
            failures.append(f"delete tenant {tenant}: {exc}")
    for failure in failures:
        print(f"cleanup: {failure}", file=sys.stderr)
    if failures and primary is None:
        raise AssertionError("cleanup failed: " + "; ".join(failures))
PY
'
