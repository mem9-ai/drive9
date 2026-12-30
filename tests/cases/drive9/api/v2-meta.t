#!/bin/sh
# drive9/api/v2-meta: `[prod-ext]` Phase 1 `/v2/meta/*` inode-addressed data plane
# black-box contract, v1/v2 parity, layout compatibility, drop-response retry
# recovery, scoped authorization & virtual projections, LayerFS coexistence,
# append-log CAS, and cross-tenant isolation (`--no-mount`).
# Probes `GET /v2/meta/capabilities?view=main`; skips (`unsupported`) ONLY on
# HTTP 404 or 501, and fails on unexpected HTTP status or transport error.
set -eu

CAP_STATUS=$(d9-http --status-only '/v2/meta/capabilities?view=main')
case "$CAP_STATUS" in
    200) ;;
    404|501)
        require --req 'drive9-v2-meta-capability' --claim 'v2-meta-api-supported' -- \
            sh -c 'echo "/v2/meta/capabilities returned HTTP $1 (unsupported)" >&2; exit 1' _ "$CAP_STATUS"
        ;;
    *)
        echo "unexpected /v2/meta/capabilities HTTP status: ${CAP_STATUS}" >&2
        exit 1
        ;;
esac

fault drop-extent-commit drop-response --pattern 'POST /v2/meta/commit-write' --count 1 \
    --expect one-shot-ambiguous
fault drop-inline-commit drop-response --pattern 'POST /v2/meta/commit-write' --count 1 \
    --expect one-shot-ambiguous

STAMP="$$-$(date +%s)"
API_ROOT="/v2-meta-e2e-${STAMP}"
PROJ_ROOT="/v2-meta-proj-${STAMP}"
export API_ROOT PROJ_ROOT

cleanup() {
    d9-http -X DELETE "/v1/fs${API_ROOT}?recursive=1" >/dev/null 2>&1 || true
    d9-http -X DELETE "/v1/fs${PROJ_ROOT}?recursive=1" >/dev/null 2>&1 || true
}
trap cleanup EXIT

cat <<'PY' > "$RUN_DIR/v2meta.py"
import base64
import concurrent.futures
import hashlib
import http.client
import json
import os
import socket
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

BASE = os.environ["SERVER"].rstrip("/")
API_KEY = os.environ["API_KEY"]
API_ROOT = os.environ["API_ROOT"]
PROJ_ROOT = os.environ["PROJ_ROOT"]
RUN_DIR = os.environ["RUN_DIR"]
EXISTING_TENANT = os.environ.get("EXISTING_TENANT", "") == "1"

PARSED = urllib.parse.urlparse(BASE)
CONN_CLS = http.client.HTTPSConnection if PARSED.scheme == "https" else http.client.HTTPConnection
EXTENT_CHUNK_SIZE = 64 << 20
ONE_GIB = 1 << 30
RETRY_STATE_PATH = os.path.join(RUN_DIR, "v2-meta-retry-state.json")


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


_NO_REDIRECT_OPENER = urllib.request.build_opener(_NoRedirect)


def b64(data):
    if isinstance(data, str):
        data = data.encode("utf-8")
    return base64.b64encode(data).decode("ascii")


def b64d(text):
    return base64.b64decode(text.encode("ascii")) if text else b""


def sha256_hex(data):
    if isinstance(data, str):
        data = data.encode("utf-8")
    return hashlib.sha256(data).hexdigest()


def req_raw(method, path, body=None, auth=API_KEY, extra_headers=None, timeout=30, follow_redirects=True):
    url = path if path.startswith("http://") or path.startswith("https://") else BASE + path
    hdrs = {}
    if auth is not None:
        hdrs["Authorization"] = f"Bearer {auth}"
    data = None
    if body is not None:
        if isinstance(body, (dict, list)):
            data = json.dumps(body).encode("utf-8")
            hdrs["Content-Type"] = "application/json"
        elif isinstance(body, str):
            data = body.encode("utf-8")
        else:
            data = body
    elif method in ("POST", "PUT", "PATCH"):
        data = b""
    if extra_headers:
        hdrs.update(extra_headers)
    req = urllib.request.Request(url, data=data, method=method, headers=hdrs)
    opener = urllib.request.urlopen if follow_redirects else _NO_REDIRECT_OPENER.open
    try:
        with opener(req, timeout=timeout) as resp:
            raw = resp.read()
            resp_hdrs = {k.lower(): v for k, v in resp.headers.items()}
            return resp.status, resp_hdrs, raw
    except urllib.error.HTTPError as err:
        raw = err.read()
        resp_hdrs = {k.lower(): v for k, v in err.headers.items()} if err.headers else {}
        return err.code, resp_hdrs, raw


def req_json(method, path, body=None, auth=API_KEY, extra_headers=None, timeout=30):
    st, hdrs, raw = req_raw(method, path, body=body, auth=auth, extra_headers=extra_headers, timeout=timeout)
    parsed = None
    if raw:
        try:
            parsed = json.loads(raw.decode("utf-8"))
        except Exception:
            parsed = raw.decode("utf-8", "replace")
    return st, hdrs, parsed


def v2_call(op, body=None, auth=API_KEY, extra_headers=None, expect=200):
    method = "GET" if op.startswith("capabilities") else "POST"
    if method == "POST" and body is None:
        body = {}
    st, hdrs, data = req_json(method, "/v2/meta/" + op, body=body, auth=auth, extra_headers=extra_headers)
    if expect is not None:
        assert st == expect, f"v2 {op} status={st} want={expect} body={data!r}"
        ct = hdrs.get("content-type", "")
        assert ct.startswith("application/json"), f"v2 {op} content-type={ct!r}"
    return st, hdrs, data


def v2_err(op, body, status, code, errno, auth=API_KEY, extra_headers=None):
    st, _, data = v2_call(op, body=body, auth=auth, extra_headers=extra_headers, expect=status)
    assert isinstance(data, dict), f"v2 {op} non-JSON error: {data!r}"
    assert data.get("code") == code, f"v2 {op} code={data.get('code')!r} want={code!r} body={data!r}"
    assert data.get("errno") == errno, f"v2 {op} errno={data.get('errno')!r} want={errno!r} body={data!r}"
    assert data.get("message"), f"v2 {op} empty message: {data!r}"
    if code == "LAYOUT_CONFLICT":
        assert data.get("remedy") == "use_compatible_write_mode", f"v2 {op} missing remedy: {data!r}"
    return data


def v2_attr(op, body, auth=API_KEY):
    _, _, data = v2_call(op, body=body, auth=auth, expect=200)
    attr = data.get("attr")
    assert isinstance(attr, dict) and attr.get("node_id"), f"v2 {op} missing attr: {data!r}"
    return attr


def v2_ok(op, body, auth=API_KEY):
    _, _, data = v2_call(op, body=body, auth=auth, expect=200)
    assert data.get("ok") is True, f"v2 {op} missing ok=true: {data!r}"


def v1_get(path, auth=API_KEY, extra_headers=None):
    st, hdrs, raw = req_raw("GET", path, auth=auth, extra_headers=extra_headers, follow_redirects=False)
    if st in (301, 302, 303, 307, 308) and hdrs.get("location"):
        loc = hdrs["location"]
        fwd_hdrs = {}
        if extra_headers and "Range" in extra_headers:
            fwd_hdrs["Range"] = extra_headers["Range"]
        return req_raw("GET", loc, auth=None, extra_headers=fwd_hdrs, follow_redirects=True)
    return st, hdrs, raw


def presigned_put(url, headers, payload):
    put_hdrs = dict(headers or {})
    st, resp_hdrs, raw = req_raw("PUT", url, body=payload, auth=None, extra_headers=put_hdrs, timeout=60)
    return st, resp_hdrs, raw


def v1_extent_patch(path, expected_rev, new_size, blocks):
    dirty = []
    parts = []
    for idx, (off, payload) in enumerate(blocks):
        if isinstance(payload, str):
            payload = payload.encode("utf-8")
        digest = sha256_hex(payload)
        chunk = off // EXTENT_CHUNK_SIZE
        coff = off % EXTENT_CHUNK_SIZE
        dirty.append({"chunk": chunk, "off": coff, "size": len(payload), "checksum": digest})
        parts.append({"number": idx + 1, "chunk": chunk, "off": coff, "size": len(payload), "etag": digest})
    st, _, plan = req_json(
        "PATCH",
        path,
        {"expected_revision": expected_rev, "new_size": new_size, "dirty_blocks": dirty},
    )
    assert st == 202, f"v1 PATCH {path} status={st} body={plan!r}"
    plan_blocks = plan.get("blocks") or []
    assert len(plan_blocks) == len(blocks), f"v1 PATCH blocks={plan!r}"
    for (_, payload), blk in zip(blocks, plan_blocks):
        if isinstance(payload, str):
            payload = payload.encode("utf-8")
        if not blk.get("exists"):
            pst, _, praw = presigned_put(blk["url"], blk.get("headers"), payload)
            assert pst in (200, 201), f"v1 extent PUT status={pst} body={praw!r}"
    st, _, done = req_json("POST", f"/v2/uploads/{plan['upload_id']}/complete", {"parts": parts})
    assert st == 200, f"v1 extent complete status={st} body={done!r}"
    return done


def v2_extent_upload(node_id, expected_rev, new_size, blocks, auth=API_KEY, idempotency_key=None):
    req_blocks = []
    raw_payloads = []
    for off, payload in blocks:
        if isinstance(payload, str):
            payload = payload.encode("utf-8")
        raw_payloads.append((off, payload))
        req_blocks.append({
            "chunk": off // EXTENT_CHUNK_SIZE,
            "off": off % EXTENT_CHUNK_SIZE,
            "size": len(payload),
            "sha256": sha256_hex(payload),
        })
    alloc_body = {
        "node_id": node_id,
        "expected_revision": expected_rev,
        "new_size": new_size,
        "blocks": req_blocks,
    }
    if idempotency_key:
        alloc_body["idempotency_key"] = idempotency_key
    _, _, plan = v2_call("alloc-write", alloc_body, auth=auth, expect=200)
    plan_blocks = plan.get("blocks") or []
    assert len(plan_blocks) == len(raw_payloads), f"alloc-write blocks={plan!r}"
    slices = []
    for (off, payload), blk in zip(raw_payloads, plan_blocks):
        assert blk["block_key"] == "x/" + sha256_hex(payload), blk
        if not blk.get("skip_upload"):
            assert blk.get("url"), blk
            pst, _, praw = presigned_put(blk["url"], blk.get("headers"), payload)
            assert pst in (200, 201), f"v2 presigned PUT status={pst} body={praw!r}"
        slices.append({
            "chunk": off // EXTENT_CHUNK_SIZE,
            "off": off % EXTENT_CHUNK_SIZE,
            "len": len(payload),
            "boff": 0,
            "block_key": blk["block_key"],
            "block_size": len(payload),
        })
    commit_body = {
        "node_id": node_id,
        "mode": "patch_extent",
        "expected_revision": expected_rev,
        "upload_id": plan["upload_id"],
        "new_size": new_size,
        "slices": slices,
    }
    return plan, commit_body


def ensure_api_root():
    root_name = API_ROOT.lstrip("/")
    st, _, data = v2_call("lookup", {"parent_id": "root", "name": root_name}, expect=None)
    if st == 200:
        return data["attr"]["node_id"]
    return v2_attr("mkdir", {"parent_id": "root", "name": root_name, "mode": 0o755})["node_id"]


def read_sse_events(since, want_triples, timeout_s=15.0):
    deadline = time.time() + timeout_s
    port = PARSED.port or (443 if PARSED.scheme == "https" else 80)
    conn = CONN_CLS(PARSED.hostname, port, timeout=timeout_s)
    conn.request("GET", f"/v1/events?since={since}", headers={"Authorization": f"Bearer {API_KEY}"})
    resp = conn.getresponse()
    assert resp.status == 200, f"GET /v1/events?since={since} status={resp.status}"
    events = []
    seen = set()
    cur_event = None
    try:
        while True:
            rem = deadline - time.time()
            if rem <= 0:
                break
            if conn.sock is not None:
                conn.sock.settimeout(max(0.2, rem))
            try:
                raw = resp.readline()
            except socket.timeout:
                break
            if not raw:
                break
            line = raw.decode("utf-8", "replace").rstrip("\r\n")
            if line.startswith("event: "):
                cur_event = line[len("event: "):].strip()
                continue
            if not line.startswith("data: "):
                continue
            payload = json.loads(line[len("data: "):])
            events.append((cur_event, payload))
            seen.add((cur_event, payload.get("op"), payload.get("path")))
            if want_triples.issubset(seen):
                break
    finally:
        conn.close()
    return events


def cmd_capabilities_and_errors():
    _, _, caps = v2_call("capabilities?view=main", expect=200)
    assert caps.get("drive_id"), caps
    assert caps.get("view") == {"kind": "main"}, caps
    assert caps.get("base_root_path") == "/", caps
    assert caps.get("supported_views") == ["main"], caps
    assert caps.get("root_id") == "root", caps
    assert caps.get("read_only") is False, caps
    assert isinstance(caps.get("pseudo_roots"), list), caps
    assert isinstance(caps.get("event_seq"), int), caps

    c = caps.get("capabilities") or {}
    assert c.get("inline_threshold", 0) > 0, c
    assert c.get("max_inline_bytes", 0) >= c["inline_threshold"], c
    assert c.get("max_block_size", 0) > 0, c
    assert c.get("chunk_window_size", 0) > 0, c
    assert 0 < c.get("max_presign_ttl_seconds", 0) <= 600, c
    assert c.get("max_read_plan_blocks", 0) > 0, c
    assert c.get("max_commit_writes", 0) > 0, c
    assert c.get("max_batch_read_items", 0) > 0, c
    assert c.get("max_batch_read_bytes", 0) > 0, c
    assert c.get("max_batch_create_items", 0) > 0, c
    assert c.get("max_batch_create_bytes", 0) > 0, c
    assert c.get("lookup_rel_path") is True, c
    assert c.get("symlink") is True, c
    assert isinstance(c.get("append_log"), bool), c
    assert c.get("xattr") is False, c
    assert c.get("flock") is False, c

    # Default view resolves to main.
    _, _, default_caps = v2_call("capabilities", expect=200)
    assert default_caps.get("view") == {"kind": "main"}, default_caps

    root_attr = v2_attr("getattr", {"node_id": "root", "view": {"kind": "main"}})
    assert root_attr["kind"] == "dir" and root_attr["mode"] == 0o755, root_attr
    assert root_attr["revision"] == 1 and root_attr["nlink"] >= 2, root_attr

    # Working and published views return 501 VIEW_NOT_IMPLEMENTED (errno 38).
    view_ops = ["getattr", "create", "commit-write"]
    if c.get("append_log"):
        view_ops.append("append")
    for kind in ("working", "published"):
        v2_err(f"capabilities?view={kind}&layer_id=layer_x", None, 501, "VIEW_NOT_IMPLEMENTED", 38)
        for op in view_ops:
            v2_err(op, {"view": {"kind": kind, "layer_id": "layer_x"}}, 501, "VIEW_NOT_IMPLEMENTED", 38)

    # Strict query and JSON decoding validation.
    for q in ("view=main&layer_id=x", "layer_id=x", "view=other", "extra=1", "view=main&view=main"):
        v2_err("capabilities?" + q, None, 400, "INVALID_ARGUMENT", 22)
    v2_err("capabilities", None, 400, "INVALID_ARGUMENT", 22, extra_headers={"X-FS-Layer-Fence": "1"})
    v2_err("getattr", {"node_id": "root"}, 400, "INVALID_ARGUMENT", 22, extra_headers={"X-FS-Layer-Fence": "1"})

    for raw_body in (
        '{"view":{"kind":"main","layer_id":"x"}}',
        '{"view":{"kind":"other"}}',
        '{"node_id":"root","unknown_field":1}',
        '{"node_id":"root"}{}',
        "null",
        "",
    ):
        v2_err("getattr", raw_body, 400, "INVALID_ARGUMENT", 22, extra_headers={"Content-Type": "application/json"})

    v2_err("create", {"parent_id": "root", "name": "bad", "initial_inline_data_base64": "!"}, 400, "INVALID_ARGUMENT", 22)
    v2_err("lookup", {"parent_id": "root", "name": "a", "rel_path": "b"}, 400, "INVALID_ARGUMENT", 22)
    v2_err("lookup", {"parent_id": "root", "name": "a" * 256}, 400, "NAME_TOO_LONG", 36)
    v2_err("commit-write", {"node_id": "root", "mode": "replace_inline", "expected_revision": 1, "new_size": 5}, 400, "INVALID_ARGUMENT", 22)
    v2_err("commit-write", {"node_id": "root", "mode": "patch_extent", "expected_revision": 1, "inline_data_base64": b64("x")}, 400, "INVALID_ARGUMENT", 22)

    # Authentication errors return 401 UNAUTHORIZED (errno 13).
    v2_err("capabilities", None, 401, "UNAUTHORIZED", 13, auth=None)
    v2_err("capabilities", None, 401, "UNAUTHORIZED", 13, auth="invalid-v2-meta-token")
    v2_err("getattr", {"node_id": "root"}, 401, "UNAUTHORIZED", 13, auth=None)


def cmd_parity_layouts_and_sse():
    root_id = ensure_api_root()
    root_name = API_ROOT.lstrip("/")
    # Capture event_seq after creating API_ROOT so start_seq >= 1 (since=0 triggers initial_sync reset).
    _, _, caps = v2_call("capabilities?view=main", expect=200)
    start_seq = caps["event_seq"]
    assert start_seq >= 1, caps
    inline_threshold = caps["capabilities"]["inline_threshold"]
    max_presign_ttl = caps["capabilities"]["max_presign_ttl_seconds"]

    # 1. DB9 inline + namespace v1/v2 parity
    sub = v2_attr("mkdir", {"parent_id": root_id, "name": "sub", "mode": 0o755})
    st, _, _ = req_raw("HEAD", f"/v1/fs{API_ROOT}/sub/")
    assert st == 200, f"v1 HEAD dir status={st}"

    file_a = v2_attr("create", {
        "parent_id": sub["node_id"],
        "name": "a",
        "layout": "single",
        "exclusive": True,
        "mode": 0o644,
        "initial_inline_data_base64": b64("abc"),
        "content_type": "text/plain",
    })
    assert file_a["kind"] == "file" and file_a["storage_type"] == "db9", file_a
    assert file_a["size"] == 3 and file_a["revision"] == 1 and file_a["mode"] == 0o644, file_a
    assert file_a["content_type"] == "text/plain" and file_a["checksum_sha256"], file_a

    v2_err("create", {"parent_id": sub["node_id"], "name": "a", "layout": "single", "exclusive": True}, 409, "ALREADY_EXISTS", 17)

    _, _, lkp = v2_call("lookup", {"parent_id": "root", "rel_path": f"{root_name}/sub/a"})
    assert lkp["attr"]["node_id"] == file_a["node_id"], lkp
    assert len(lkp.get("chain") or []) == 3 and lkp["chain"][-1]["parent_id"] == sub["node_id"], lkp

    sym = v2_attr("symlink", {"parent_id": sub["node_id"], "name": "b", "target": "../a"})
    assert sym["kind"] == "symlink", sym
    _, _, rl = v2_call("readlink", {"node_id": sym["node_id"]})
    assert rl.get("target") == "../a", rl

    alias = v2_attr("link", {"src_node_id": file_a["node_id"], "dst_parent_id": sub["node_id"], "dst_name": "c"})
    assert alias["node_id"] == file_a["node_id"] and alias["nlink"] == 2, alias

    # Paginated readdir with include_attrs
    seen = []
    cursor = ""
    while True:
        req = {"dir_id": sub["node_id"], "limit": 1, "include_attrs": True}
        if cursor:
            req["cursor"] = cursor
        _, _, page = v2_call("readdir", req)
        for entry in page.get("entries") or []:
            assert entry.get("attr") is not None, entry
            seen.append(entry)
        cursor = page.get("next_cursor") or ""
        if not cursor:
            break
    assert [e["name"] for e in seen] == ["a", "b", "c"], seen
    assert seen[0]["attr"]["nlink"] == 2, seen[0]

    # read-plan + range + revision check
    _, _, rplan = v2_call("read-plan", {"node_id": file_a["node_id"], "offset": 1, "length": 1, "expected_revision": 1})
    assert b64d(rplan["inline_data_base64"]) == b"b" and rplan["extents"] == [] and rplan["expires_at_ms"] == 0, rplan
    v2_err("read-plan", {"node_id": file_a["node_id"], "offset": 4}, 416, "RANGE_NOT_SATISFIABLE", 22)
    v2_err("read-plan", {"node_id": file_a["node_id"], "expected_revision": 99}, 409, "REVISION_CONFLICT", 11)

    # batch-read
    _, _, batch = v2_call("batch-read", {"node_ids": [file_a["node_id"], "nonexistent-node-id", sub["node_id"]]})
    items = batch.get("items") or []
    assert len(items) == 3, batch
    assert items[0]["status"] == "OK" and b64d(items[0]["inline_data_base64"]) == b"abc", items[0]
    assert items[1]["status"] == "NOT_FOUND", items[1]
    assert items[2]["status"] == "NOT_INLINE", items[2]

    # patch_inline + replace_inline + v1 visibility through hardlink alias
    patch_req = {
        "node_id": file_a["node_id"],
        "mode": "patch_inline",
        "expected_revision": 1,
        "inline_offset": 1,
        "inline_data_base64": b64("d"),
    }
    _, _, c1 = v2_call("commit-write", patch_req)
    assert c1["committed_revision"] == 2 and c1["file_id"] == file_a["node_id"], c1
    v2_err("commit-write", patch_req, 409, "REVISION_CONFLICT", 11)
    st, _, body = v1_get(f"/v1/fs{API_ROOT}/sub/c")
    assert st == 200 and body == b"adc", (st, body)

    _, _, c2 = v2_call("commit-write", {
        "node_id": alias["node_id"],
        "mode": "replace_inline",
        "expected_revision": 2,
        "inline_data_base64": b64("xyz"),
    })
    assert c2["committed_revision"] == 3, c2
    st, _, body = v1_get(f"/v1/fs{API_ROOT}/sub/a")
    assert st == 200 and body == b"xyz", (st, body)

    # Metadata-only setattr (mode/mtime_ms/tags) must preserve content revision.
    meta_only = v2_attr("setattr", {
        "node_id": file_a["node_id"],
        "expected_revision": 3,
        "mode": 0o600,
        "mtime_ms": 1700000000000,
        "tags": {"env": "v2meta"},
    })
    assert meta_only["revision"] == 3 and meta_only["size"] == 3, meta_only
    assert meta_only["mode"] == 0o600 and meta_only["mtime_ms"] == 1700000000000, meta_only
    got = v2_attr("getattr", {"node_id": file_a["node_id"], "include_tags": True})
    assert got["revision"] == 3 and got["size"] == 3 and got["mode"] == 0o600 and got["mtime_ms"] == 1700000000000, got
    assert (got.get("tags") or {}).get("env") == "v2meta", got

    # Inline truncate shrink increments revision while keeping db9 layout.
    shrunk_inl = v2_attr("setattr", {
        "node_id": file_a["node_id"],
        "expected_revision": 3,
        "size": 2,
    })
    assert shrunk_inl["revision"] == 4 and shrunk_inl["size"] == 2 and shrunk_inl["storage_type"] == "db9", shrunk_inl
    st, _, body = v1_get(f"/v1/fs{API_ROOT}/sub/a")
    assert st == 200 and body == b"xy", (st, body)

    # Oversize setattr(size) promotes db9 -> extent in place, preserving node_id, hardlinks, and prefix bytes.
    promoted_size = inline_threshold + 1
    promoted = v2_attr("setattr", {
        "node_id": file_a["node_id"],
        "expected_revision": 4,
        "size": promoted_size,
    })
    assert promoted["node_id"] == file_a["node_id"] and promoted["nlink"] == 2, promoted
    assert promoted["storage_type"] == "extent" and promoted["content_layout"] == "extent", promoted
    assert promoted["size"] == promoted_size and promoted["revision"] == 5, promoted
    want_promoted = b"xy" + b"\x00" * (promoted_size - 2)
    for alias_name in ("a", "c"):
        st, _, body = v1_get(f"/v1/fs{API_ROOT}/sub/{alias_name}")
        assert st == 200 and body == want_promoted, (alias_name, st, len(body))
    # Once promoted to extent, inline commit modes must fail with 409 LAYOUT_CONFLICT.
    v2_err("commit-write", {
        "node_id": file_a["node_id"],
        "mode": "replace_inline",
        "expected_revision": promoted["revision"],
        "inline_data_base64": b64("Z"),
    }, 409, "LAYOUT_CONFLICT", 22)

    # db9 -> extent shrink-with-promotion via alloc-write + commit-write(patch_extent) preserves node_id & hardlinks.
    shrink_src = v2_attr("create", {
        "parent_id": sub["node_id"],
        "name": "shrink-promo",
        "layout": "single",
        "exclusive": True,
        "initial_inline_data_base64": b64("0123456789"),
    })
    shrink_link = v2_attr("link", {"src_node_id": shrink_src["node_id"], "dst_parent_id": sub["node_id"], "dst_name": "shrink-promo-link"})
    assert shrink_link["node_id"] == shrink_src["node_id"] and shrink_link["nlink"] == 2, shrink_link
    _, shrink_commit = v2_extent_upload(shrink_src["node_id"], 1, 5, [(2, b"XY")])
    _, _, shrink_done = v2_call("commit-write", shrink_commit)
    shrink_after = shrink_done["attr"]
    assert shrink_after["node_id"] == shrink_src["node_id"] and shrink_after["nlink"] == 2, shrink_after
    assert shrink_after["storage_type"] == "extent" and shrink_after["content_layout"] == "extent", shrink_after
    assert shrink_after["size"] == 5 and shrink_after["revision"] == 2, shrink_after
    for alias_name in ("shrink-promo", "shrink-promo-link"):
        st, _, body = v1_get(f"/v1/fs{API_ROOT}/sub/{alias_name}")
        assert st == 200 and body == b"01XY4", (alias_name, st, body)

    # rmdir non-empty, unlink precondition, cleanup
    v2_err("rmdir", {"parent_id": root_id, "name": "sub"}, 409, "NOT_EMPTY", 39)
    v2_err("unlink", {"parent_id": sub["node_id"], "name": "b", "expected_node_id": file_a["node_id"]}, 409, "PRECONDITION_FAILED", 11)
    v2_ok("unlink", {"parent_id": sub["node_id"], "name": "b", "expected_node_id": sym["node_id"]})
    v2_ok("unlink", {"parent_id": sub["node_id"], "name": "a", "expected_node_id": file_a["node_id"]})
    v2_ok("unlink", {"parent_id": sub["node_id"], "name": "c", "expected_node_id": file_a["node_id"]})
    v2_err("getattr", {"node_id": file_a["node_id"]}, 404, "NOT_FOUND", 2)
    v2_ok("unlink", {"parent_id": sub["node_id"], "name": "shrink-promo", "expected_node_id": shrink_src["node_id"]})
    v2_ok("unlink", {"parent_id": sub["node_id"], "name": "shrink-promo-link", "expected_node_id": shrink_src["node_id"]})
    v2_ok("rmdir", {"parent_id": root_id, "name": "sub", "expected_node_id": sub["node_id"]})

    # 2. 1 GiB extent file: v1 create/patch -> v2 mid-file 1-byte patch -> refresh -> sparse EOF -> resize
    ext_path = f"/v1/fs{API_ROOT}/big-ext"
    st, _, _ = req_raw("POST", ext_path + "?create=1&layout=extent")
    assert st == 200, f"v1 create extent status={st}"
    middle = ONE_GIB // 2
    v1_extent_patch(ext_path, 1, ONE_GIB, [(0, b"pre"), (middle, b"abc"), (ONE_GIB - 4, b"tail")])

    _, _, lkp_ext = v2_call("lookup", {"parent_id": root_id, "name": "big-ext"})
    ext_attr = lkp_ext["attr"]
    assert ext_attr["size"] == ONE_GIB and ext_attr["revision"] == 2 and ext_attr["content_layout"] == "extent", ext_attr

    # Allocate mid-file 1-byte patch + verify presign TTL cap, idempotency conflict, and refresh
    patch_byte = b"X"
    patch_digest = sha256_hex(patch_byte)
    alloc_req = {
        "node_id": ext_attr["node_id"],
        "expected_revision": 2,
        "new_size": ONE_GIB,
        "idempotency_key": f"big-mid-{API_ROOT}",
        "blocks": [{"chunk": (middle + 1) // EXTENT_CHUNK_SIZE, "off": (middle + 1) % EXTENT_CHUNK_SIZE, "size": 1, "sha256": patch_digest}],
    }
    now_ms = int(time.time() * 1000)
    _, _, plan = v2_call("alloc-write", alloc_req)
    assert len(plan["blocks"]) == 1 and plan["blocks"][0]["block_key"] == "x/" + patch_digest, plan
    assert plan["url_expires_at_ms"] > now_ms and plan["expires_at_ms"] > plan["url_expires_at_ms"], plan
    assert plan["url_expires_at_ms"] - now_ms <= (max_presign_ttl + 60) * 1000, (plan, now_ms, max_presign_ttl)

    bad_idem = dict(alloc_req, new_size=ONE_GIB + 1)
    v2_err("alloc-write", bad_idem, 409, "IDEMPOTENCY_CONFLICT", 22)

    v2_err("alloc-write/refresh", {"node_id": ext_attr["node_id"], "upload_id": plan["upload_id"], "blocks": [{"sha256": "0" * 64}]}, 429, "BUDGET_EXCEEDED", 28)
    _, _, refreshed = v2_call("alloc-write/refresh", {"node_id": ext_attr["node_id"], "upload_id": plan["upload_id"], "blocks": [{"sha256": patch_digest}]})
    assert len(refreshed["blocks"]) == 1 and refreshed["blocks"][0]["size"] == 1 and refreshed["blocks"][0]["url"], refreshed
    if not refreshed["blocks"][0].get("skip_upload"):
        pst, _, praw = presigned_put(refreshed["blocks"][0]["url"], refreshed["blocks"][0].get("headers"), patch_byte)
        assert pst in (200, 201), f"refreshed PUT status={pst} body={praw!r}"

    commit_body = {
        "node_id": ext_attr["node_id"],
        "mode": "patch_extent",
        "expected_revision": 2,
        "upload_id": plan["upload_id"],
        "new_size": ONE_GIB,
        "slices": [{
            "chunk": (middle + 1) // EXTENT_CHUNK_SIZE,
            "off": (middle + 1) % EXTENT_CHUNK_SIZE,
            "len": 1,
            "boff": 0,
            "block_key": "x/" + patch_digest,
            "block_size": 1,
        }],
    }
    for _ in range(2):
        _, _, committed = v2_call("commit-write", commit_body)
        assert committed["committed_revision"] == 3 and committed["file_id"] == ext_attr["node_id"], committed

    _, _, replay_alloc = v2_call("alloc-write", alloc_req)
    assert replay_alloc.get("committed_revision") == 3 and replay_alloc["upload_id"] == plan["upload_id"], replay_alloc

    def check_v1_range(start, want):
        end = start + len(want) - 1
        st_r, _, raw_r = v1_get(ext_path, extra_headers={"Range": f"bytes={start}-{end}"})
        assert st_r == 206 and raw_r == want, f"range {start}-{end}: status={st_r} got={raw_r!r} want={want!r}"

    check_v1_range(0, b"pre")
    check_v1_range(middle - 1, b"\x00aXc\x00")
    check_v1_range(ONE_GIB - 4, b"tail")

    # Verify v2 read-plan returns hole + extent URL around middle
    _, _, ext_rp = v2_call("read-plan", {"node_id": ext_attr["node_id"], "offset": middle - 1, "length": 5})
    assert ext_rp["extents"] and ext_rp["extents"][0]["is_hole"] is True, ext_rp
    non_holes = [e for e in ext_rp["extents"] if not e["is_hole"]]
    assert non_holes and all(e["url"] for e in non_holes), ext_rp
    reconstructed = bytearray()
    for seg in ext_rp["extents"]:
        if seg["is_hole"]:
            reconstructed.extend(b"\x00" * seg["length"])
        else:
            o0 = seg["object_offset"]
            o1 = o0 + seg["length"] - 1
            hdrs = dict(seg.get("headers") or {})
            hdrs["Range"] = f"bytes={o0}-{o1}"
            gst, _, graw = req_raw("GET", seg["url"], auth=None, extra_headers=hdrs)
            assert gst in (200, 206), (gst, seg)
            reconstructed.extend(graw if gst == 206 else graw[o0 : o1 + 1])
    assert bytes(reconstructed) == b"\x00aXc\x00", bytes(reconstructed)

    # Sparse write beyond EOF
    _, sparse_commit = v2_extent_upload(ext_attr["node_id"], 3, ONE_GIB + 4, [(ONE_GIB + 3, b"Z")])
    _, _, c_sparse = v2_call("commit-write", sparse_commit)
    assert c_sparse["committed_revision"] == 4, c_sparse
    check_v1_range(ONE_GIB - 4, b"tail\x00\x00\x00Z")

    # setattr shrink + extend
    shrunk = v2_attr("setattr", {"node_id": ext_attr["node_id"], "expected_revision": 4, "size": 2})
    assert shrunk["size"] == 2, shrunk
    st, _, body = v1_get(ext_path)
    assert st == 200 and body == b"pr", (st, body)
    extended = v2_attr("setattr", {"node_id": ext_attr["node_id"], "expected_revision": shrunk["revision"], "size": ONE_GIB})
    assert extended["size"] == ONE_GIB, extended
    check_v1_range(0, b"pr\x00")
    check_v1_range(middle, b"\x00\x00\x00")

    # Bad-checksum / bad-payload upload must never succeed end-to-end
    bad_file = v2_attr("create", {"parent_id": root_id, "name": "bad-cksum", "layout": "extent", "exclusive": True})
    good_bytes = f"good-block-{API_ROOT}".encode("utf-8")
    evil_bytes = f"evil-block-{API_ROOT}".encode("utf-8")
    assert len(good_bytes) == len(evil_bytes)
    good_digest = sha256_hex(good_bytes)
    _, _, bad_plan = v2_call("alloc-write", {
        "node_id": bad_file["node_id"],
        "expected_revision": 1,
        "new_size": len(good_bytes),
        "blocks": [{"chunk": 0, "off": 0, "size": len(good_bytes), "sha256": good_digest}],
    })
    bad_blk = bad_plan["blocks"][0]
    if not bad_blk.get("skip_upload"):
        pst, _, _ = presigned_put(bad_blk["url"], bad_blk.get("headers"), evil_bytes)
        if pst in (200, 201):
            # Stores without signed PUT checksums (e.g. GCS XML) must reject on commit.
            st_bad, _, _ = v2_call("commit-write", {
                "node_id": bad_file["node_id"],
                "mode": "patch_extent",
                "expected_revision": 1,
                "upload_id": bad_plan["upload_id"],
                "new_size": len(good_bytes),
                "slices": [{"chunk": 0, "off": 0, "len": len(good_bytes), "boff": 0, "block_key": bad_blk["block_key"], "block_size": len(good_bytes)}],
            }, expect=None)
            assert st_bad >= 400, f"corrupt extent block unexpectedly committed: {st_bad}"
        else:
            assert pst in (400, 403), f"unexpected bad-checksum PUT status={pst}"

    # 3. S3 single layout: read-plan OK + transparent in-place s3/single -> extent & db9 promotion
    def create_s3_single(name, payload):
        s_sha = sha256_hex(payload)
        s_sha_b64 = base64.b64encode(hashlib.sha256(payload).digest()).decode("ascii")
        s_path = f"{API_ROOT}/{name}"
        st_i, _, init = req_json("POST", "/v2/uploads/initiate", {"path": s_path, "total_size": len(payload), "layout": "single"})
        assert st_i == 202 and init.get("upload_id"), (st_i, init)
        uid = init["upload_id"]
        st_p, _, ps = req_json("POST", f"/v2/uploads/{uid}/presign", {"part_number": 1, "checksum": {"algorithm": "sha256", "value": s_sha_b64}})
        assert st_p == 200 and ps.get("url"), (st_p, ps)
        pst_s, phdrs_s, praw_s = presigned_put(ps["url"], ps.get("headers"), payload)
        assert pst_s in (200, 201), (pst_s, praw_s)
        etag = phdrs_s.get("etag", s_sha).strip('"') or s_sha
        st_c, _, comp = req_json("POST", f"/v2/uploads/{uid}/complete", {"parts": [{"number": 1, "etag": etag}], "checksum_sha256": s_sha})
        assert st_c == 200, (st_c, comp)
        _, _, lkp_s = v2_call("lookup", {"parent_id": root_id, "name": name})
        attr_s = lkp_s["attr"]
        assert attr_s["storage_type"] == "s3" and attr_s["content_layout"] == "single" and attr_s["size"] == len(payload), attr_s
        return attr_s

    # 3a. read-plan + patch_inline rejection + Tier-2 partial random write s3/single -> extent preserving node_id & hardlinks
    single_bytes = b"S" * 8192
    single = create_s3_single("single.bin", single_bytes)
    single_link = v2_attr("link", {"src_node_id": single["node_id"], "dst_parent_id": root_id, "dst_name": "single-link.bin"})
    assert single_link["node_id"] == single["node_id"] and single_link["nlink"] == 2, single_link

    _, _, srp = v2_call("read-plan", {"node_id": single["node_id"], "offset": 4, "length": 16})
    assert len(srp["extents"]) == 1 and srp["extents"][0]["object_offset"] == 4 and srp["extents"][0]["block_key"] == "" and srp["extents"][0]["url"], srp
    gst, _, graw = req_raw("GET", srp["extents"][0]["url"], auth=None, extra_headers={"Range": "bytes=4-19"})
    assert gst == 206 and graw == b"S" * 16, (gst, len(graw))

    v2_err("commit-write", {"node_id": single["node_id"], "mode": "patch_inline", "expected_revision": 1, "inline_offset": 0, "inline_data_base64": b64("X")}, 409, "LAYOUT_CONFLICT", 22)

    _, single_patch_commit = v2_extent_upload(single["node_id"], 1, len(single_bytes), [(10, b"PATCH")])
    _, _, single_patch_done = v2_call("commit-write", single_patch_commit)
    single_after = single_patch_done["attr"]
    assert single_after["node_id"] == single["node_id"] and single_after["nlink"] == 2, single_after
    assert single_after["storage_type"] == "extent" and single_after["content_layout"] == "extent", single_after
    assert single_after["size"] == len(single_bytes) and single_after["revision"] == 2, single_after
    want_single_patched = b"S" * 10 + b"PATCH" + b"S" * (len(single_bytes) - 15)
    for sname in ("single.bin", "single-link.bin"):
        st_s, _, body_s = v1_get(f"/v1/fs{API_ROOT}/{sname}")
        assert st_s == 200 and body_s == want_single_patched, (sname, st_s, len(body_s))

    # 3b. Tier-1 truncate(0) s3/single -> extent preserving node_id & hardlinks
    s_trunc = create_s3_single("single-trunc0.bin", b"T" * 8192)
    s_trunc_link = v2_attr("link", {"src_node_id": s_trunc["node_id"], "dst_parent_id": root_id, "dst_name": "single-trunc0-link.bin"})
    assert s_trunc_link["node_id"] == s_trunc["node_id"] and s_trunc_link["nlink"] == 2, s_trunc_link
    s_trunc_after = v2_attr("setattr", {"node_id": s_trunc["node_id"], "expected_revision": 1, "size": 0})
    assert s_trunc_after["node_id"] == s_trunc["node_id"] and s_trunc_after["nlink"] == 2, s_trunc_after
    assert s_trunc_after["storage_type"] == "extent" and s_trunc_after["content_layout"] == "extent", s_trunc_after
    assert s_trunc_after["size"] == 0 and s_trunc_after["revision"] == 2, s_trunc_after
    for sname in ("single-trunc0.bin", "single-trunc0-link.bin"):
        st_s, _, body_s = v1_get(f"/v1/fs{API_ROOT}/{sname}")
        assert st_s == 200 and body_s == b"", (sname, st_s, body_s)

    # 3c. Tier-1 full overwrite s3/single -> extent preserving node_id & hardlinks
    s_full = create_s3_single("single-fullover.bin", b"F" * 8192)
    s_full_link = v2_attr("link", {"src_node_id": s_full["node_id"], "dst_parent_id": root_id, "dst_name": "single-fullover-link.bin"})
    assert s_full_link["node_id"] == s_full["node_id"] and s_full_link["nlink"] == 2, s_full_link
    full_replacement = b"N" * 8192
    _, s_full_commit = v2_extent_upload(s_full["node_id"], 1, len(full_replacement), [(0, full_replacement)])
    _, _, s_full_done = v2_call("commit-write", s_full_commit)
    s_full_after = s_full_done["attr"]
    assert s_full_after["node_id"] == s_full["node_id"] and s_full_after["nlink"] == 2, s_full_after
    assert s_full_after["storage_type"] == "extent" and s_full_after["content_layout"] == "extent", s_full_after
    assert s_full_after["size"] == len(full_replacement) and s_full_after["revision"] == 2, s_full_after
    for sname in ("single-fullover.bin", "single-fullover-link.bin"):
        st_s, _, body_s = v1_get(f"/v1/fs{API_ROOT}/{sname}")
        assert st_s == 200 and body_s == full_replacement, (sname, st_s, len(body_s))

    # 3d. s3/single -> db9 atomic flip on full replace_inline
    s_inl = create_s3_single("single-inline.bin", b"I" * 8192)
    s_inl_link = v2_attr("link", {"src_node_id": s_inl["node_id"], "dst_parent_id": root_id, "dst_name": "single-inline-link.bin"})
    assert s_inl_link["node_id"] == s_inl["node_id"] and s_inl_link["nlink"] == 2, s_inl_link
    _, _, s_inl_done = v2_call("commit-write", {
        "node_id": s_inl["node_id"],
        "mode": "replace_inline",
        "expected_revision": 1,
        "inline_data_base64": b64("tiny"),
    })
    s_inl_after = s_inl_done["attr"]
    assert s_inl_after["node_id"] == s_inl["node_id"] and s_inl_after["nlink"] == 2, s_inl_after
    assert s_inl_after["storage_type"] == "db9" and s_inl_after["content_layout"] == "single", s_inl_after
    assert s_inl_after["size"] == 4 and s_inl_after["revision"] == 2, s_inl_after
    for sname in ("single-inline.bin", "single-inline-link.bin"):
        st_s, _, body_s = v1_get(f"/v1/fs{API_ROOT}/{sname}")
        assert st_s == 200 and body_s == b"tiny", (sname, st_s, body_s)

    # 4. batch-create: empty batch, mixed valid entries (file/extent/dir/symlink), and per-item error isolation
    _, _, empty_bc = v2_call("batch-create", {"items": []})
    assert empty_bc.get("items") == [], empty_bc

    bc_dir = v2_attr("mkdir", {"parent_id": root_id, "name": "bc", "mode": 0o755})
    bc_id = bc_dir["node_id"]
    _, _, bc_mix = v2_call("batch-create", {
        "items": [
            {
                "parent_id": bc_id,
                "name": "f_inline",
                "kind": "file",
                "mode": 0o640,
                "layout": "single",
                "exclusive": True,
                "initial_inline_data_base64": b64("hello-batch"),
                "content_type": "text/plain",
                "mtime_ms": 1700000000123,
            },
            {
                "parent_id": bc_id,
                "name": "f_ext",
                "kind": "file",
                "layout": "extent",
                "exclusive": True,
            },
            {
                "parent_id": bc_id,
                "name": "d_sub",
                "kind": "dir",
                "mode": 0o750,
                "mtime_ms": 1700000001456,
            },
            {
                "parent_id": bc_id,
                "name": "sym",
                "kind": "symlink",
                "target": "./f_inline",
                "mtime_ms": 1700000002789,
            },
        ]
    })
    bc_items = bc_mix.get("items") or []
    assert len(bc_items) == 4, bc_mix
    for idx, item in enumerate(bc_items):
        assert item.get("error") is None and isinstance(item.get("attr"), dict), (idx, item)
        assert v2_attr("getattr", {"node_id": item["attr"]["node_id"]}) == item["attr"], (idx, item)
    assert bc_items[0]["attr"]["mode"] == 0o640 and bc_items[0]["attr"]["mtime_ms"] == 1700000000123 and bc_items[0]["attr"]["size"] == 11, bc_items[0]
    assert bc_items[1]["attr"]["storage_type"] == "extent" and bc_items[1]["attr"]["content_layout"] == "extent", bc_items[1]
    assert bc_items[2]["attr"]["kind"] == "dir" and bc_items[2]["attr"]["mode"] == 0o750 and bc_items[2]["attr"]["mtime_ms"] == 1700000001456, bc_items[2]
    assert bc_items[3]["attr"]["kind"] == "symlink" and bc_items[3]["attr"]["mtime_ms"] == 1700000002789, bc_items[3]
    st_bc, _, body_bc = v1_get(f"/v1/fs{API_ROOT}/bc/f_inline")
    assert st_bc == 200 and body_bc == b"hello-batch", (st_bc, body_bc)
    _, _, bc_rl = v2_call("readlink", {"node_id": bc_items[3]["attr"]["node_id"]})
    assert bc_rl.get("target") == "./f_inline", bc_rl

    _, _, bc_err = v2_call("batch-create", {
        "items": [
            {"parent_id": bc_id, "name": "good", "layout": "single", "exclusive": True, "initial_inline_data_base64": b64("ok")},
            {"parent_id": bc_id, "name": "bad64", "layout": "single", "exclusive": True, "initial_inline_data_base64": "!!!not-base64!!!"},
            {"parent_id": bc_id, "name": "f_inline", "layout": "single", "exclusive": True},
            {"parent_id": "nonexistent-parent-dir", "name": "x", "layout": "single", "exclusive": True},
            {"parent_id": bc_id, "name": "f_ext", "layout": "single", "exclusive": False},
            {"parent_id": bc_id, "name": "f_inline", "layout": "single", "exclusive": False},
        ]
    })
    err_items = bc_err.get("items") or []
    assert len(err_items) == 6, bc_err
    assert err_items[0].get("error") is None and err_items[0].get("attr"), err_items[0]
    assert err_items[1].get("attr") is None and (err_items[1].get("error") or {}).get("code") == "INVALID_ARGUMENT" and err_items[1]["error"].get("errno") == 22, err_items[1]
    assert err_items[2].get("attr") is None and (err_items[2].get("error") or {}).get("code") == "ALREADY_EXISTS" and err_items[2]["error"].get("errno") == 17, err_items[2]
    assert err_items[3].get("attr") is None and (err_items[3].get("error") or {}).get("code") == "NOT_FOUND" and err_items[3]["error"].get("errno") == 2, err_items[3]
    assert err_items[4].get("attr") is None and (err_items[4].get("error") or {}).get("code") == "LAYOUT_CONFLICT" and err_items[4]["error"].get("errno") == 22 and err_items[4]["error"].get("remedy") == "use_compatible_write_mode", err_items[4]
    assert err_items[5].get("error") is None and err_items[5]["attr"]["node_id"] == bc_items[0]["attr"]["node_id"], err_items[5]

    # 5. SSE /v1/events parity for Main mutations (content ops emit file_changed; structural ops emit reset)
    _, _, end_caps = v2_call("capabilities?view=main")
    assert end_caps["event_seq"] > start_seq, (start_seq, end_caps["event_seq"])
    want_triples = {
        ("reset", "mkdir", f"{API_ROOT}/sub/"),
        ("file_changed", "create", f"{API_ROOT}/sub/a"),
        ("file_changed", "write", f"{API_ROOT}/sub/a"),
        ("reset", "delete", f"{API_ROOT}/sub/a"),
        ("file_changed", "upload_complete", f"{API_ROOT}/big-ext"),
        ("file_changed", "setmeta", f"{API_ROOT}/big-ext"),
        ("file_changed", "create", f"{API_ROOT}/bc/f_inline"),
        ("reset", "mkdir", f"{API_ROOT}/bc/d_sub/"),
    }
    events = read_sse_events(start_seq, want_triples)
    observed = {(ev, d.get("op"), d.get("path")) for ev, d in events}
    assert want_triples.issubset(observed), f"missing SSE events want={want_triples} got={observed}"


def cmd_rename_and_concurrency():
    root_id = ensure_api_root()
    ren = v2_attr("mkdir", {"parent_id": root_id, "name": "ren", "mode": 0o755})
    rid = ren["node_id"]

    src = v2_attr("create", {"parent_id": rid, "name": "src", "layout": "single", "exclusive": True, "initial_inline_data_base64": b64("source")})
    dst = v2_attr("create", {"parent_id": rid, "name": "dst", "layout": "single", "exclusive": True, "initial_inline_data_base64": b64("target")})
    alias = v2_attr("link", {"src_node_id": src["node_id"], "dst_parent_id": rid, "dst_name": "alias"})
    assert alias["nlink"] == 2, alias

    subdir = v2_attr("mkdir", {"parent_id": rid, "name": "subdir", "mode": 0o755})
    empty_dst = v2_attr("mkdir", {"parent_id": rid, "name": "empty-dst", "mode": 0o755})
    nonempty = v2_attr("mkdir", {"parent_id": rid, "name": "nonempty", "mode": 0o755})
    v2_attr("create", {"parent_id": nonempty["node_id"], "name": "child", "layout": "single", "exclusive": True, "initial_inline_data_base64": b64("k")})

    # rename-file preconditions
    v2_err("rename-file", {"src_parent_id": rid, "src_name": "src", "dst_parent_id": rid, "dst_name": "dst", "noreplace": True}, 409, "ALREADY_EXISTS", 17)
    v2_err("rename-file", {"src_parent_id": rid, "src_name": "src", "dst_parent_id": rid, "dst_name": "dst", "noreplace": True, "expected_dst_revision": 1}, 400, "INVALID_ARGUMENT", 22)
    v2_err("rename-file", {"src_parent_id": rid, "src_name": "src", "dst_parent_id": rid, "dst_name": "dst", "expected_src_node_id": "wrong"}, 409, "PRECONDITION_FAILED", 11)
    v2_err("rename-file", {"src_parent_id": rid, "src_name": "src", "dst_parent_id": rid, "dst_name": "dst", "expected_dst_node_id": "wrong"}, 409, "PRECONDITION_FAILED", 11)
    v2_err("rename-file", {"src_parent_id": rid, "src_name": "src", "dst_parent_id": rid, "dst_name": "dst", "expected_dst_revision": 99}, 409, "PRECONDITION_FAILED", 11)

    # Same-dentry noreplace is a POSIX no-op; distinct hardlink to same inode must conflict.
    v2_ok("rename-file", {"src_parent_id": rid, "src_name": "src", "dst_parent_id": rid, "dst_name": "src", "noreplace": True})
    v2_err("rename-file", {"src_parent_id": rid, "src_name": "src", "dst_parent_id": rid, "dst_name": "alias", "noreplace": True}, 409, "ALREADY_EXISTS", 17)

    # Directories rejected by rename-file
    v2_err("rename-file", {"src_parent_id": rid, "src_name": "subdir", "dst_parent_id": rid, "dst_name": "moved-sub"}, 409, "IS_A_DIRECTORY", 21)

    # Valid CAS rename-file replaces dst
    v2_ok("rename-file", {
        "src_parent_id": rid,
        "src_name": "src",
        "dst_parent_id": rid,
        "dst_name": "dst",
        "expected_src_node_id": src["node_id"],
        "expected_dst_node_id": dst["node_id"],
        "expected_dst_revision": dst["revision"],
    })
    st, _, raw = v1_get(f"/v1/fs{API_ROOT}/ren/dst")
    assert st == 200 and raw == b"source", (st, raw)
    v2_err("lookup", {"parent_id": rid, "name": "src"}, 404, "NOT_FOUND", 2)

    # rename-dir preconditions & replace_empty_dest
    v2_err("rename-dir", {"src_parent_id": rid, "src_name": "subdir", "dst_parent_id": rid, "dst_name": "nonempty", "replace_empty_dest": True}, 409, "NOT_EMPTY", 39)
    v2_err("rename-dir", {"src_parent_id": rid, "src_name": "subdir", "dst_parent_id": rid, "dst_name": "empty-dst", "expected_src_node_id": "wrong"}, 409, "PRECONDITION_FAILED", 11)
    v2_ok("rename-dir", {
        "src_parent_id": rid,
        "src_name": "subdir",
        "dst_parent_id": rid,
        "dst_name": "empty-dst",
        "expected_src_node_id": subdir["node_id"],
        "replace_empty_dest": True,
    })
    _, _, lkp_dir = v2_call("lookup", {"parent_id": rid, "name": "empty-dst"})
    assert lkp_dir["attr"]["node_id"] == subdir["node_id"] and empty_dst["node_id"] != subdir["node_id"], lkp_dir

    # Concurrent mixed v1 + v2 writes, CAS retries, hardlinks, and renames: strict status checks, final parity
    conc = v2_attr("mkdir", {"parent_id": root_id, "name": "conc", "mode": 0o755})
    cid = conc["node_id"]
    shared = v2_attr("create", {"parent_id": cid, "name": "shared", "layout": "single", "exclusive": True, "initial_inline_data_base64": b64("init")})
    errors = []
    counts_lock = threading.Lock()
    counts = {"v1_put": 0, "v2_commit": 0, "link": 0, "rename": 0, "unlink": 0}
    cas_conflict_codes = {"REVISION_CONFLICT", "ALREADY_EXISTS", "PRECONDITION_FAILED"}

    def is_valid_cas_contention(status, data, allow_not_found=False):
        if not isinstance(data, dict):
            return False
        code = data.get("code")
        if status == 409 and code in cas_conflict_codes:
            return True
        if allow_not_found and status == 404 and code == "NOT_FOUND":
            return True
        return False

    def bump(key):
        with counts_lock:
            counts[key] += 1

    def worker(wid):
        try:
            for step in range(8):
                payload = f"w{wid}-s{step}".encode("utf-8")
                if step % 2 == 0:
                    st_w, _, body_w = req_raw("PUT", f"/v1/fs{API_ROOT}/conc/shared", body=payload)
                    assert st_w == 200, f"v1 PUT unexpected status={st_w} body={body_w!r}"
                    bump("v1_put")
                else:
                    for _ in range(12):
                        st_g, _, gd = v2_call("getattr", {"node_id": shared["node_id"]}, expect=None)
                        assert st_g == 200 and isinstance(gd, dict) and gd.get("attr"), f"getattr unexpected status={st_g} body={gd!r}"
                        rev = gd["attr"]["revision"]
                        st_c, _, cd = v2_call("commit-write", {
                            "node_id": shared["node_id"],
                            "mode": "replace_inline",
                            "expected_revision": rev,
                            "inline_data_base64": b64(payload),
                        }, expect=None)
                        if st_c == 200:
                            bump("v2_commit")
                            break
                        assert is_valid_cas_contention(st_c, cd), f"commit-write unexpected status={st_c} body={cd!r}"
                # Per-worker link/rename/unlink churn
                lname = f"w{wid}-l{step}"
                rname = f"w{wid}-r{step}"
                st_l, _, ld = v2_call("link", {"src_node_id": shared["node_id"], "dst_parent_id": cid, "dst_name": lname}, expect=None)
                if st_l == 200:
                    bump("link")
                    st_rn, _, rnd = v2_call("rename-file", {"src_parent_id": cid, "src_name": lname, "dst_parent_id": cid, "dst_name": rname, "noreplace": True}, expect=None)
                    if st_rn == 200:
                        bump("rename")
                        unlink_name = rname
                    else:
                        assert is_valid_cas_contention(st_rn, rnd, allow_not_found=True), f"rename-file unexpected status={st_rn} body={rnd!r}"
                        unlink_name = lname
                    st_u, _, ud = v2_call("unlink", {"parent_id": cid, "name": unlink_name}, expect=None)
                    if st_u == 200:
                        bump("unlink")
                    else:
                        assert is_valid_cas_contention(st_u, ud, allow_not_found=True), f"unlink unexpected status={st_u} body={ud!r}"
                else:
                    assert is_valid_cas_contention(st_l, ld, allow_not_found=True), f"link unexpected status={st_l} body={ld!r}"
        except Exception as exc:
            errors.append(f"worker {wid}: {exc!r}")

    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
        list(pool.map(worker, range(6)))
    assert not errors, f"concurrent errors: {errors}"
    for op_name, total in counts.items():
        assert total >= 1, f"concurrency workload did not succeed for {op_name}: counts={counts}"

    # Verify final v1/v2 parity and clean nlink == 1
    final_attr = v2_attr("getattr", {"node_id": shared["node_id"]})
    assert final_attr["nlink"] == 1, final_attr
    _, _, rp = v2_call("read-plan", {"node_id": shared["node_id"]})
    st_f, _, raw_f = v1_get(f"/v1/fs{API_ROOT}/conc/shared")
    assert st_f == 200 and raw_f == b64d(rp["inline_data_base64"]), (st_f, raw_f, rp)


def cmd_retry_prepare():
    root_id = ensure_api_root()
    ext = v2_attr("create", {"parent_id": root_id, "name": "retry-ext", "layout": "extent", "exclusive": True})
    inl = v2_attr("create", {"parent_id": root_id, "name": "retry-inl", "layout": "single", "exclusive": True})
    _, ext_commit = v2_extent_upload(ext["node_id"], 1, 1, [(0, b"A")])
    inl_commit = {
        "node_id": inl["node_id"],
        "mode": "replace_inline",
        "expected_revision": 1,
        "inline_data_base64": b64("X"),
    }
    state = {
        "ext_node_id": ext["node_id"],
        "ext_path": f"/v1/fs{API_ROOT}/retry-ext",
        "ext_commit": ext_commit,
        "inl_node_id": inl["node_id"],
        "inl_path": f"/v1/fs{API_ROOT}/retry-inl",
        "inl_commit": inl_commit,
    }
    with open(RETRY_STATE_PATH, "w", encoding="utf-8") as fh:
        json.dump(state, fh)


def _expect_dropped_commit(commit_body):
    try:
        st, _, data = v2_call("commit-write", commit_body, expect=None)
    except (urllib.error.URLError, http.client.HTTPException, OSError):
        return
    raise AssertionError(f"expected dropped response (TCP RST), got HTTP {st} {data!r}")


def cmd_retry_drop_extent():
    with open(RETRY_STATE_PATH, encoding="utf-8") as fh:
        state = json.load(fh)
    _expect_dropped_commit(state["ext_commit"])


def cmd_retry_verify_extent():
    with open(RETRY_STATE_PATH, encoding="utf-8") as fh:
        state = json.load(fh)
    # Upstream committed rev 1 -> 2 before the proxy dropped the response.
    a = v2_attr("getattr", {"node_id": state["ext_node_id"]})
    assert a["revision"] == 2 and a["size"] == 1, a
    st, _, raw = v1_get(state["ext_path"])
    assert st == 200 and raw == b"A", (st, raw)

    # Concurrent v1 overwrite advances rev 2 -> 3.
    v1_extent_patch(state["ext_path"], 2, 3, [(0, b"BBB")])
    a3 = v2_attr("getattr", {"node_id": state["ext_node_id"]})
    assert a3["revision"] == 3 and a3["size"] == 3, a3

    # Retrying the exact original patch_extent commit-write recovers idempotently without clobbering rev 3.
    _, _, rec = v2_call("commit-write", state["ext_commit"], expect=200)
    assert rec["committed_revision"] == 2 and rec["file_id"] == state["ext_node_id"] and rec.get("attr") is None, rec

    a3_after = v2_attr("getattr", {"node_id": state["ext_node_id"]})
    assert a3_after["revision"] == 3 and a3_after["size"] == 3, a3_after
    st, _, raw = v1_get(state["ext_path"])
    assert st == 200 and raw == b"BBB", (st, raw)


def cmd_retry_drop_inline():
    with open(RETRY_STATE_PATH, encoding="utf-8") as fh:
        state = json.load(fh)
    _expect_dropped_commit(state["inl_commit"])


def cmd_retry_verify_inline():
    with open(RETRY_STATE_PATH, encoding="utf-8") as fh:
        state = json.load(fh)
    a = v2_attr("getattr", {"node_id": state["inl_node_id"]})
    assert a["revision"] == 2, a
    st, _, raw = v1_get(state["inl_path"])
    assert st == 200 and raw == b"X", (st, raw)

    # Concurrent v1 overwrite advances rev 2 -> 3.
    st, _, body = req_raw("PUT", state["inl_path"], body=b"new", extra_headers={"X-Dat9-Expected-Revision": "2"})
    assert st == 200, (st, body)
    a3 = v2_attr("getattr", {"node_id": state["inl_node_id"]})
    assert a3["revision"] == 3, a3

    # Retrying the original 1-RTT inline commit with stale expected_revision=1 must fail with 409.
    v2_err("commit-write", state["inl_commit"], 409, "REVISION_CONFLICT", 11)
    st, _, raw = v1_get(state["inl_path"])
    assert st == 200 and raw == b"new", (st, raw)


def cmd_scoped_authz():
    st_probe, _, _ = req_json("GET", "/v1/tokens")
    if st_probe in (404, 501):
        sys.exit(2)
    assert st_probe == 200, f"GET /v1/tokens status={st_probe}"

    _, _, caps = v2_call("capabilities?view=main")
    drive_id = caps["drive_id"]
    root_id = ensure_api_root()
    authz_dir = v2_attr("mkdir", {"parent_id": root_id, "name": "authz", "mode": 0o755})
    allowed = v2_attr("mkdir", {"parent_id": authz_dir["node_id"], "name": "allowed", "mode": 0o755})
    secret = v2_attr("mkdir", {"parent_id": authz_dir["node_id"], "name": "secret", "mode": 0o755})
    allowed_prefix = f"{API_ROOT}/authz/allowed"
    secret_prefix = f"{API_ROOT}/authz/secret"

    st, _, _ = req_raw("PUT", f"/v1/fs{allowed_prefix}/a", body=b"abc")
    assert st == 200, st
    _, _, lkp_a = v2_call("lookup", {"parent_id": allowed["node_id"], "name": "a"})
    node_a = lkp_a["attr"]
    st, _, _ = req_raw("PUT", f"/v1/fs{secret_prefix}/x", body=b"private")
    assert st == 200, st
    _, _, lkp_x = v2_call("lookup", {"parent_id": secret["node_id"], "name": "x"})
    hidden_x = lkp_x["attr"]

    created_token_ids = []

    def issue_token(subject, scopes):
        st_i, _, issued = req_json("POST", "/v1/tokens", {"subject": subject, "ttl_seconds": 600, "scopes": scopes})
        assert st_i == 201 and issued.get("token") and issued.get("token_id"), (st_i, issued)
        created_token_ids.append(issued["token_id"])
        return issued["token"], issued["token_id"]

    try:
        # 1. Per-op matrix + owner-only CanChmod
        for ops in (["read"], ["list"], ["write"], ["delete"]):
            tok, _ = issue_token("v2m-" + ops[0], [{"prefix": allowed_prefix, "ops": ops}])
            if "read" in ops:
                _, _, rp = v2_call("read-plan", {"node_id": node_a["node_id"]}, auth=tok)
                assert b64d(rp["inline_data_base64"]) == b"abc", rp
            else:
                v2_err("read-plan", {"node_id": node_a["node_id"]}, 403, "ACCESS_DENIED", 13, auth=tok)
            if "list" in ops:
                _, _, rd = v2_call("readdir", {"dir_id": allowed["node_id"]}, auth=tok)
                assert [e["name"] for e in rd["entries"]] == ["a"], rd
            else:
                v2_err("readdir", {"dir_id": allowed["node_id"]}, 403, "ACCESS_DENIED", 13, auth=tok)
            if "write" in ops:
                v2_attr("create", {"parent_id": allowed["node_id"], "name": "tmp", "layout": "single", "exclusive": True}, auth=tok)
                v2_err("setattr", {"node_id": node_a["node_id"], "mode": 0o600}, 403, "ACCESS_DENIED", 13, auth=tok)
                assert v2_attr("setattr", {"node_id": node_a["node_id"], "mode": 0o600})["mode"] == 0o600
            else:
                v2_err("create", {"parent_id": allowed["node_id"], "name": "tmp", "layout": "single", "exclusive": True}, 403, "ACCESS_DENIED", 13, auth=tok)
            if "delete" in ops:
                v2_ok("unlink", {"parent_id": allowed["node_id"], "name": "tmp"}, auth=tok)
            else:
                v2_err("unlink", {"parent_id": allowed["node_id"], "name": "tmp"}, 403, "ACCESS_DENIED", 13, auth=tok)

        # 2. Pseudoroot + virtual:<hash> projection + Hidden -> 404 + no type disclosure + revocation
        proj_name = PROJ_ROOT.lstrip("/")
        proj_tok, proj_id = issue_token("v2m-proj", [
            {"prefix": "/", "ops": ["pseudoroot"]},
            {"prefix": f"{PROJ_ROOT}/middle/work", "ops": ["read", "list", "write"]},
        ])
        narrow_tok, _ = issue_token("v2m-narrow", [
            {"prefix": "/", "ops": ["pseudoroot"]},
            {"prefix": f"{API_ROOT}/other", "ops": ["read", "list"]},
        ])
        _, _, pcaps = v2_call("capabilities?view=main", auth=proj_tok)
        assert pcaps.get("pseudo_roots") == ["/"], pcaps

        want_vid = "virtual:" + hashlib.sha256(f"{drive_id}\x00main\x00{PROJ_ROOT}".encode("utf-8")).digest()[:16].hex()
        first = v2_attr("lookup", {"parent_id": "root", "name": proj_name}, auth=proj_tok)
        assert first["node_id"] == want_vid and first.get("virtual") is True and first["kind"] == "dir", first
        assert v2_attr("getattr", {"node_id": want_vid}, auth=proj_tok)["virtual"] is True

        _, _, root_rd = v2_call("readdir", {"dir_id": "root", "include_attrs": True}, auth=proj_tok)
        assert len(root_rd["entries"]) == 1 and root_rd["entries"][0]["node_id"] == want_vid and root_rd["entries"][0]["virtual"] is True, root_rd

        _, _, chain = v2_call("lookup", {"parent_id": "root", "rel_path": f"{proj_name}/middle/work"}, auth=proj_tok)
        assert len(chain["chain"]) == 3 and chain["attr"].get("virtual") is True, chain
        leaf_id = chain["attr"]["node_id"]
        _, _, leaf_rd = v2_call("readdir", {"dir_id": leaf_id}, auth=proj_tok)
        assert leaf_rd["entries"] == [] and leaf_rd["next_cursor"] == "", leaf_rd

        v2_err("mkdir", {"parent_id": want_vid, "name": "bad"}, 403, "ACCESS_DENIED", 13, auth=proj_tok)
        v2_err("read-plan", {"node_id": want_vid}, 409, "IS_A_DIRECTORY", 21, auth=proj_tok)
        v2_err("getattr", {"node_id": want_vid}, 404, "NOT_FOUND", 2)

        # Narrow token gets 404 on ungranted virtual ID and hidden files/dirs (no EISDIR/ENOTDIR leak)
        v2_err("getattr", {"node_id": want_vid}, 404, "NOT_FOUND", 2, auth=narrow_tok)
        v2_err("readdir", {"dir_id": want_vid}, 404, "NOT_FOUND", 2, auth=narrow_tok)
        for op, body in (
            ("getattr", {"node_id": hidden_x["node_id"]}),
            ("read-plan", {"node_id": hidden_x["node_id"]}),
            ("lookup", {"parent_id": secret["node_id"], "name": "x"}),
            ("readdir", {"dir_id": secret["node_id"]}),
            ("setattr", {"node_id": hidden_x["node_id"], "size": 0}),
            ("commit-write", {"node_id": hidden_x["node_id"], "mode": "replace_inline", "expected_revision": 1, "inline_data_base64": b64("Z")}),
        ):
            v2_err(op, body, 404, "NOT_FOUND", 2, auth=narrow_tok)

        # Deactivating the projected token immediately blocks access to cached virtual ID
        st_d, _, _ = req_json("POST", f"/v1/tokens/{proj_id}/deactivate", {})
        assert st_d == 200, st_d
        v2_err("getattr", {"node_id": want_vid}, 401, "UNAUTHORIZED", 13, auth=proj_tok)

        # 3. 20 mixed v1+v2 hardlinks: 19 in-scope + 1 out-of-scope -> read-any OK, write-all 403
        for idx in range(2, 20):
            if idx % 2 == 0:
                st_h, _, _ = req_raw("POST", f"/v1/fs{allowed_prefix}/link{idx}?hardlink", extra_headers={"X-Dat9-Hardlink-Source": f"{allowed_prefix}/a"})
                assert st_h == 200, (idx, st_h)
            else:
                v2_attr("link", {"src_node_id": node_a["node_id"], "dst_parent_id": allowed["node_id"], "dst_name": f"link{idx}"})
        st_h20, _, _ = req_raw("POST", f"/v1/fs{secret_prefix}/link20?hardlink", extra_headers={"X-Dat9-Hardlink-Source": f"{allowed_prefix}/a"})
        assert st_h20 == 200, st_h20

        rw_tok, _ = issue_token("v2m-rw", [{"prefix": allowed_prefix, "ops": ["read", "write"]}])
        cur = v2_attr("getattr", {"node_id": node_a["node_id"]}, auth=rw_tok)
        assert cur["nlink"] == 20, cur
        _, _, rp20 = v2_call("read-plan", {"node_id": node_a["node_id"]}, auth=rw_tok)
        assert b64d(rp20["inline_data_base64"]) == b"abc", rp20

        patch20 = {"node_id": node_a["node_id"], "mode": "patch_inline", "expected_revision": cur["revision"], "inline_offset": 0, "inline_data_base64": b64("X")}
        v2_err("commit-write", patch20, 403, "ACCESS_DENIED", 13, auth=rw_tok)
        v2_err("setattr", {"node_id": node_a["node_id"], "size": 1}, 403, "ACCESS_DENIED", 13, auth=rw_tok)

        st_del, _, _ = req_raw("DELETE", f"/v1/fs{secret_prefix}/link20")
        assert st_del == 200, st_del
        _, _, c20 = v2_call("commit-write", patch20, auth=rw_tok)
        assert c20["attr"]["nlink"] == 19, c20
        st_r, _, raw19 = v1_get(f"/v1/fs{allowed_prefix}/link19")
        assert st_r == 200 and raw19 == b"Xbc", (st_r, raw19)

        # 4. Mid-upload token revocation blocks commit-write with 401
        rev_tok, _ = issue_token("v2m-midrev", [{"prefix": allowed_prefix, "ops": ["read", "write"]}])
        up_file = v2_attr("create", {"parent_id": allowed["node_id"], "name": "midrev", "layout": "extent", "exclusive": True}, auth=rev_tok)
        _, up_commit = v2_extent_upload(up_file["node_id"], 1, 4, [(0, b"data")], auth=rev_tok)
        st_rev, _, _ = req_json("POST", "/v1/tokens/revoke", {"api_key": rev_tok})
        assert st_rev == 200, st_rev
        v2_err("commit-write", up_commit, 401, "UNAUTHORIZED", 13, auth=rev_tok)
    finally:
        for tid in created_token_ids:
            req_raw("DELETE", f"/v1/tokens/{tid}")


def cmd_layerfs_coexistence():
    st_probe, _, _ = req_json("GET", "/v1/layers")
    if st_probe in (404, 501):
        sys.exit(2)
    assert st_probe == 200, f"GET /v1/layers status={st_probe}"

    root_id = ensure_api_root()
    layer_dir = v2_attr("mkdir", {"parent_id": root_id, "name": "layer", "mode": 0o755})
    lid_dir = layer_dir["node_id"]
    base_path = f"{API_ROOT}/layer"

    seed = {
        "replace.txt": "abc",
        "patch.txt": "abc",
        "attrs.txt": "tagged",
        "gone.txt": "unlinked",
        "src.txt": "source",
        "dst.txt": "target",
        "dir/sub/file.txt": "nested",
    }
    nodes = {}
    for rel, content in seed.items():
        st, _, _ = req_raw("PUT", f"/v1/fs{base_path}/{rel}", body=content.encode("utf-8"))
        assert st == 200, (rel, st)
        _, _, lkp = v2_call("lookup", {"parent_id": lid_dir, "rel_path": rel})
        nodes[rel] = lkp["attr"]
    nodes["attrs.txt"] = v2_attr("setattr", {"node_id": nodes["attrs.txt"]["node_id"], "tags": {"owner": "old"}, "mode": 0o640})

    st, _, _ = req_raw("POST", f"/v1/fs{base_path}/ext.bin?create=1&layout=extent")
    assert st == 200, st
    v1_extent_patch(f"/v1/fs{base_path}/ext.bin", 1, 3, [(0, b"ext")])
    seed["ext.bin"] = "ext"
    _, _, lkp_ext = v2_call("lookup", {"parent_id": lid_dir, "name": "ext.bin"})
    nodes["ext.bin"] = lkp_ext["attr"]

    layer_id = None
    try:
        st, _, layer = req_json("POST", "/v1/layers", {"name": f"v2m-{os.getpid()}", "base_root_path": base_path})
        assert st == 200 and layer.get("layer_id"), (st, layer)
        layer_id = layer["layer_id"]

        # v2/meta working view still returns 501 VIEW_NOT_IMPLEMENTED (38)
        v2_err(f"capabilities?view=working&layer_id={layer_id}", None, 501, "VIEW_NOT_IMPLEMENTED", 38)
        v2_err("getattr", {"view": {"kind": "working", "layer_id": layer_id}, "node_id": nodes["gone.txt"]["node_id"]}, 501, "VIEW_NOT_IMPLEMENTED", 38)

        view_prefix = f"/v1/views/{layer_id}/v1/fs{base_path}/"
        initial_heads = {}

        def check_view(initial):
            for rel, expected in seed.items():
                st_v, _, raw_v = v1_get(view_prefix + rel)
                assert st_v == 200 and raw_v == expected.encode("utf-8"), (rel, st_v, raw_v)
                st_h, hdrs_h, _ = req_raw("HEAD", view_prefix + rel)
                assert st_h == 200, (rel, st_h)
                stable = {k: v for k, v in hdrs_h.items() if k.startswith("x-dat9-") or k in ("etag", "content-length", "content-type")}
                if initial:
                    initial_heads[rel] = stable
                else:
                    assert stable == initial_heads[rel], f"{rel} view headers changed: {stable} != {initial_heads[rel]}"
            for absent in ("new.txt", "moved/sub/file.txt"):
                st_a, _, _ = v1_get(view_prefix + absent)
                assert st_a == 404, (absent, st_a)

        check_view(True)

        # Mutate every seeded file on Main via /v2/meta/*
        v2_call("commit-write", {"node_id": nodes["replace.txt"]["node_id"], "mode": "replace_inline", "expected_revision": nodes["replace.txt"]["revision"], "inline_data_base64": b64("X")})
        v2_call("commit-write", {"node_id": nodes["patch.txt"]["node_id"], "mode": "patch_inline", "expected_revision": nodes["patch.txt"]["revision"], "inline_offset": 0, "inline_data_base64": b64("X")})
        _, ext_commit = v2_extent_upload(nodes["ext.bin"]["node_id"], nodes["ext.bin"]["revision"], 3, [(1, b"Y")])
        v2_call("commit-write", ext_commit)
        v2_attr("setattr", {"node_id": nodes["attrs.txt"]["node_id"], "size": 2, "mode": 0o600, "tags": {"owner": "new"}})
        v2_ok("unlink", {"parent_id": lid_dir, "name": "gone.txt"})
        v2_ok("rename-file", {"src_parent_id": lid_dir, "src_name": "src.txt", "dst_parent_id": lid_dir, "dst_name": "dst.txt", "expected_dst_node_id": nodes["dst.txt"]["node_id"], "expected_dst_revision": nodes["dst.txt"]["revision"]})
        v2_ok("rename-dir", {"src_parent_id": lid_dir, "src_name": "dir", "dst_parent_id": lid_dir, "dst_name": "moved"})
        v2_attr("create", {"parent_id": lid_dir, "name": "new.txt", "layout": "single", "exclusive": True, "initial_inline_data_base64": b64("fresh")})

        # Verify Main reflects mutations
        for rel, want in (
            ("replace.txt", b"X"),
            ("patch.txt", b"Xbc"),
            ("ext.bin", b"eYt"),
            ("attrs.txt", b"ta"),
            ("dst.txt", b"source"),
            ("moved/sub/file.txt", b"nested"),
            ("new.txt", b"fresh"),
        ):
            st_m, _, raw_m = v1_get(f"/v1/fs{base_path}/{rel}")
            assert st_m == 200 and raw_m == want, (rel, st_m, raw_m)

        # Verify Working Layer view retains exact pre-mutation snapshot
        check_view(False)
    finally:
        if layer_id:
            req_raw("DELETE", f"/v1/layers/{layer_id}?force=1")


def cmd_append_log():
    _, _, caps = v2_call("capabilities?view=main")
    if not (caps.get("capabilities") or {}).get("append_log"):
        sys.exit(2)

    root_id = ensure_api_root()
    reg = v2_attr("create", {"parent_id": root_id, "name": "not-append-log", "layout": "single", "exclusive": True})
    log_f = v2_attr("create", {"parent_id": root_id, "name": "append-log", "layout": "append_log", "exclusive": True})
    assert log_f.get("resource_id") == log_f["node_id"], log_f

    v2_err("append", {"node_id": reg["node_id"], "expected_revision": 1, "expected_size": 0, "expected_resource": reg["node_id"], "data_base64": b64("X")}, 409, "LAYOUT_CONFLICT", 22)

    body = {"node_id": log_f["node_id"], "expected_revision": 1, "expected_size": 0, "expected_resource": log_f["resource_id"], "data_base64": b64("abc")}
    _, _, res = v2_call("append", body)
    assert res["committed_revision"] == 2 and res["size"] == 3 and res["resource_id"] == log_f["node_id"], res

    for rev, size, rsrc in ((1, 3, log_f["node_id"]), (2, 0, log_f["node_id"]), (2, 3, reg["node_id"])):
        v2_err("append", {"node_id": log_f["node_id"], "expected_revision": rev, "expected_size": size, "expected_resource": rsrc, "data_base64": b64("Z")}, 409, "REVISION_CONFLICT", 11)

    _, _, rp = v2_call("read-plan", {"node_id": log_f["node_id"]})
    assert rp["attr"].get("resource_id") == log_f["node_id"] and len(rp["extents"]) == 1 and rp["extents"][0]["url"], rp
    gst, _, graw = req_raw("GET", rp["extents"][0]["url"], auth=None, extra_headers={"Range": "bytes=0-2"})
    assert gst in (200, 206) and graw[:3] == b"abc", (gst, graw)


def cmd_copy_range():
    _, _, caps = v2_call("capabilities?view=main")
    if not (caps.get("capabilities") or {}).get("copy_range"):
        sys.exit(2)

    root_id = ensure_api_root()
    cr = v2_attr("mkdir", {"parent_id": root_id, "name": "copyrange", "mode": 0o755})
    cid = cr["node_id"]

    # 1. Sparse extent source: [0..8)="ABCDEFGH", [8..16)=hole, [16..24)="IJKLMNOP"
    src = v2_attr("create", {"parent_id": cid, "name": "src.ext", "layout": "extent", "exclusive": True})
    _, src_commit = v2_extent_upload(src["node_id"], 1, 24, [(0, b"ABCDEFGH"), (16, b"IJKLMNOP")])
    v2_call("commit-write", src_commit)

    # Dense extent destination filled with 'Z' * 24 so we verify src holes clear dst bytes.
    dst = v2_attr("create", {"parent_id": cid, "name": "dst.ext", "layout": "extent", "exclusive": True})
    _, dst_commit = v2_extent_upload(dst["node_id"], 1, 24, [(0, b"Z" * 24)])
    v2_call("commit-write", dst_commit)

    _, _, res = v2_call("copy-range", {
        "src_node_id": src["node_id"],
        "dst_node_id": dst["node_id"],
        "src_offset": 0,
        "dst_offset": 0,
        "length": 24,
        "expected_dst_revision": 2,
    })
    assert res["copied_bytes"] == 24 and res["dst_attr"]["revision"] == 3 and res["event_seq"] > 0, res
    st, _, got = v1_get(f"/v1/fs{API_ROOT}/copyrange/dst.ext")
    assert st == 200 and got == b"ABCDEFGH" + (b"\x00" * 8) + b"IJKLMNOP", (st, got)

    # CAS mismatch must fail with 409 REVISION_CONFLICT.
    v2_err("copy-range", {
        "src_node_id": src["node_id"],
        "dst_node_id": dst["node_id"],
        "src_offset": 0,
        "dst_offset": 0,
        "length": 4,
        "expected_dst_revision": 1,
    }, 409, "REVISION_CONFLICT", 11)

    # 2. Overlapping forward self-copy on src.ext: [0..8) -> [4..12)
    _, _, self_res = v2_call("copy-range", {
        "src_node_id": src["node_id"],
        "dst_node_id": src["node_id"],
        "src_offset": 0,
        "dst_offset": 4,
        "length": 8,
    })
    assert self_res["copied_bytes"] == 8, self_res
    st, _, got_self = v1_get(f"/v1/fs{API_ROOT}/copyrange/src.ext")
    assert st == 200 and got_self == b"ABCDABCDEFGH" + (b"\x00" * 4) + b"IJKLMNOP", (st, got_self)

    # 3. extent -> empty db9 auto-promotes dst in place and clones zero-copy.
    db9_dst = v2_attr("create", {"parent_id": cid, "name": "promoted.bin", "layout": "single", "exclusive": True})
    _, _, prom_res = v2_call("copy-range", {
        "src_node_id": dst["node_id"],
        "dst_node_id": db9_dst["node_id"],
        "src_offset": 0,
        "dst_offset": 0,
        "length": 24,
    })
    assert prom_res["copied_bytes"] == 24 and prom_res["dst_attr"]["content_layout"] == "extent", prom_res
    st, _, got_prom = v1_get(f"/v1/fs{API_ROOT}/copyrange/promoted.bin")
    assert st == 200 and got_prom == b"ABCDEFGH" + (b"\x00" * 8) + b"IJKLMNOP", (st, got_prom)

    # 4. Unlink src.ext and dst.ext; promoted.bin must remain 100% readable (block refs preserved).
    v2_ok("unlink", {"parent_id": cid, "name": "src.ext"})
    v2_ok("unlink", {"parent_id": cid, "name": "dst.ext"})
    st, _, got_after = v1_get(f"/v1/fs{API_ROOT}/copyrange/promoted.bin")
    assert st == 200 and got_after == b"ABCDEFGH" + (b"\x00" * 8) + b"IJKLMNOP", (st, got_after)

    # 5. db9 -> db9 in-DB splice.
    d1 = v2_attr("create", {"parent_id": cid, "name": "d1", "layout": "single", "exclusive": True, "initial_inline_data_base64": b64("hello-world")})
    d2 = v2_attr("create", {"parent_id": cid, "name": "d2", "layout": "single", "exclusive": True, "initial_inline_data_base64": b64("000000")})
    _, _, db9_res = v2_call("copy-range", {
        "src_node_id": d1["node_id"],
        "dst_node_id": d2["node_id"],
        "src_offset": 6,
        "dst_offset": 1,
        "length": 5,
    })
    assert db9_res["copied_bytes"] == 5, db9_res
    st, _, got_d2 = v1_get(f"/v1/fs{API_ROOT}/copyrange/d2")
    assert st == 200 and got_d2 == b"0world", (st, got_d2)


def cmd_cross_tenant():
    if EXISTING_TENANT:
        sys.exit(2)
    st, _, prov = req_json("POST", "/v1/provision", {}, auth=None)
    if st in (404, 405, 501):
        sys.exit(2)
    if st == 403:
        code = ""
        msg = ""
        if isinstance(prov, dict):
            code = str(prov.get("code") or "").lower()
            err_val = prov.get("error")
            if isinstance(err_val, dict):
                code = code or str(err_val.get("code") or "").lower()
                msg = str(err_val.get("message") or "")
            else:
                msg = str(err_val or prov.get("message") or "")
        else:
            msg = str(prov or "")
        msg_l = msg.lower()
        if code in ("provisioning_frozen", "provisioning_disabled", "not_enabled", "disabled") or any(
            token in msg_l for token in ("disabled", "frozen", "not enabled", "no longer accepts new tenants")
        ):
            sys.exit(2)
        raise AssertionError(f"POST /v1/provision returned unexpected 403: {prov!r}")
    assert st in (200, 201, 202), f"POST /v1/provision failed with status={st} body={prov!r}"
    assert isinstance(prov, dict) and prov.get("api_key"), f"/v1/provision returned {st} without api_key: {prov!r}"
    key_b = prov["api_key"]

    ready = False
    try:
        deadline = time.time() + 60.0
        while time.time() < deadline:
            st_b, _, body_b = v2_call("capabilities?view=main", auth=key_b, expect=None)
            if st_b == 200:
                ready = True
                break
            assert st_b in (404, 409, 503), f"tenant B readiness probe unexpected status={st_b} body={body_b!r}"
            time.sleep(0.5)
        assert ready, "provisioned tenant B did not become ready on /v2/meta/capabilities"

        root_id = ensure_api_root()
        file_a = v2_attr("create", {"parent_id": root_id, "name": "tenant-a-inline", "layout": "single", "exclusive": True, "initial_inline_data_base64": b64("secret-a")})
        ext_a = v2_attr("create", {"parent_id": root_id, "name": "tenant-a-ext", "layout": "extent", "exclusive": True})
        digest = sha256_hex(b"blob")
        _, _, plan_a = v2_call("alloc-write", {
            "node_id": ext_a["node_id"],
            "expected_revision": 1,
            "new_size": 4,
            "blocks": [{"chunk": 0, "off": 0, "size": 4, "sha256": digest}],
        })

        v2_err("getattr", {"node_id": file_a["node_id"]}, 404, "NOT_FOUND", 2, auth=key_b)
        v2_err("read-plan", {"node_id": file_a["node_id"]}, 404, "NOT_FOUND", 2, auth=key_b)
        v2_err("alloc-write/refresh", {"node_id": ext_a["node_id"], "upload_id": plan_a["upload_id"], "blocks": [{"sha256": digest}]}, 404, "NOT_FOUND", 2, auth=key_b)
        v2_err("commit-write", {
            "node_id": ext_a["node_id"],
            "mode": "patch_extent",
            "expected_revision": 1,
            "upload_id": plan_a["upload_id"],
            "new_size": 4,
            "slices": [{"chunk": 0, "off": 0, "len": 4, "boff": 0, "block_key": "x/" + digest, "block_size": 4}],
        }, 404, "NOT_FOUND", 2, auth=key_b)
    finally:
        st_del, _, body_del = req_raw("DELETE", "/v1/tenant", auth=key_b)
        allowed_del = (200, 202, 204) if ready else (200, 202, 204, 404)
        assert st_del in allowed_del, f"DELETE /v1/tenant teardown failed: status={st_del} body={body_del!r}"


COMMANDS = {
    "capabilities-and-errors": cmd_capabilities_and_errors,
    "parity-layouts-and-sse": cmd_parity_layouts_and_sse,
    "rename-and-concurrency": cmd_rename_and_concurrency,
    "retry-prepare": cmd_retry_prepare,
    "retry-drop-extent": cmd_retry_drop_extent,
    "retry-verify-extent": cmd_retry_verify_extent,
    "retry-drop-inline": cmd_retry_drop_inline,
    "retry-verify-inline": cmd_retry_verify_inline,
    "scoped-authz": cmd_scoped_authz,
    "layerfs-coexistence": cmd_layerfs_coexistence,
    "append-log": cmd_append_log,
    "copy-range": cmd_copy_range,
    "cross-tenant": cmd_cross_tenant,
}

if __name__ == "__main__":
    if len(sys.argv) != 2 or sys.argv[1] not in COMMANDS:
        sys.stderr.write(f"usage: {sys.argv[0]} <{'|'.join(COMMANDS)}>\n")
        sys.exit(1)
    COMMANDS[sys.argv[1]]()
PY

check shell --req 'drive9-v2-meta-capabilities-and-errors' \
    --claim 'capabilities-view-rejection-strict-decode-and-auth-errors' -- \
    python3 "$RUN_DIR/v2meta.py" capabilities-and-errors

check shell --req 'drive9-v2-meta-parity-layouts-and-sse' \
    --claim 'v1-v2-parity-1gib-extent-single-layout-and-sse-events' -- \
    python3 "$RUN_DIR/v2meta.py" parity-layouts-and-sse

check shell --req 'drive9-v2-meta-rename-and-concurrency' \
    --claim 'rename-preconditions-and-concurrent-v1-v2-mix' -- \
    python3 "$RUN_DIR/v2meta.py" rename-and-concurrency

python3 "$RUN_DIR/v2meta.py" retry-prepare

arm drop-extent-commit
check shell --req 'drive9-v2-meta-retry-recovery' \
    --claim 'extent-commit-write-drop-response-observed' -- \
    python3 "$RUN_DIR/v2meta.py" retry-drop-extent
disarm drop-extent-commit

check shell --req 'drive9-v2-meta-retry-recovery' \
    --claim 'extent-commit-write-retry-idempotent-after-concurrent-v1-overwrite' -- \
    python3 "$RUN_DIR/v2meta.py" retry-verify-extent

arm drop-inline-commit
check shell --req 'drive9-v2-meta-retry-recovery' \
    --claim 'inline-commit-write-drop-response-observed' -- \
    python3 "$RUN_DIR/v2meta.py" retry-drop-inline
disarm drop-inline-commit

check shell --req 'drive9-v2-meta-retry-recovery' \
    --claim 'inline-commit-write-retry-conflicts-after-concurrent-v1-overwrite' -- \
    python3 "$RUN_DIR/v2meta.py" retry-verify-inline

check fault-fired --fault drop-extent-commit --req 'drive9-v2-meta-retry-recovery'
check fault-fired --fault drop-inline-commit --req 'drive9-v2-meta-retry-recovery'

check shell --accept pass,unsupported --req 'drive9-v2-meta-scoped-authz' \
    --claim 'scoped-tokens-virtual-projections-20-hardlinks-and-revocation' -- \
    python3 "$RUN_DIR/v2meta.py" scoped-authz

check shell --accept pass,unsupported --req 'drive9-v2-meta-layerfs-coexistence' \
    --claim 'layerfs-working-view-snapshot-preserved-across-v2-main-mutations' -- \
    python3 "$RUN_DIR/v2meta.py" layerfs-coexistence

check shell --accept pass,unsupported --req 'drive9-v2-meta-append-log' \
    --claim 'append-log-cas-triple-and-layout-conflict' -- \
    python3 "$RUN_DIR/v2meta.py" append-log

check shell --accept pass,unsupported --req 'drive9-v2-meta-copy-range' \
    --claim 'zero-copy-extent-range-clone-holes-self-overlap-and-refcount-survival' -- \
    python3 "$RUN_DIR/v2meta.py" copy-range

check shell --accept pass,unsupported --req 'drive9-v2-meta-cross-tenant' \
    --claim 'cross-tenant-node-and-upload-isolation' -- \
    python3 "$RUN_DIR/v2meta.py" cross-tenant
