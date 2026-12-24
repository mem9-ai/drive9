#!/bin/sh
# drive9/api/tokens: `[prod-ext]` Scoped token lifecycle, refresh, revoke, and pseudoroot projection (`--no-mount`).
# Core-only deployments may lack tokens. API smoke can require the extension.
set -eu

check shell --accept pass,unsupported --req 'drive9-tokens-lifecycle-and-pseudoroot' --claim 'scoped-tokens-issue-gate-list-toggle-refresh-revoke-and-pseudoroot' -- sh -c '
    python3 -I - "$SERVER" <<'\''PY'\''
import http.client, json, os, secrets, sys, time, urllib.error, urllib.request

BASE = sys.argv[1].rstrip("/")
OWNER = os.environ["API_KEY"]

def req(method, path, body=None, auth=OWNER, extra_headers=None, timeout=30):
    hdrs = {}
    if auth is not None:
        hdrs["Authorization"] = f"Bearer {auth}"
    data = None
    if body is not None:
        if isinstance(body, (dict, list)):
            data = json.dumps(body).encode()
            hdrs["Content-Type"] = "application/json"
        elif isinstance(body, str):
            data = body.encode()
        else:
            data = body
    if extra_headers:
        hdrs.update(extra_headers)
    r = urllib.request.Request(BASE + path, data=data, method=method, headers=hdrs)
    try:
        with urllib.request.urlopen(r, timeout=timeout) as resp:
            raw = resp.read()
            return resp.status, (json.loads(raw) if raw and b"{" in raw[:4] else raw.decode("utf-8", "replace"))
    except urllib.error.HTTPError as e:
        raw = e.read()
        return e.code, (json.loads(raw) if raw and b"{" in raw[:4] else raw.decode("utf-8", "replace"))

status, _ = req("GET", "/v1/tokens")
if status in (404, 501) and os.environ.get("DRIVE9_REQUIRE_TOKENS") != "1":
    sys.exit(2)
assert status == 200, status

# 1) Dispatcher credential shapes
st, _ = req("POST", "/v1/tokens", {"ttl_seconds": 60, "scopes": [{"prefix": "/scratch", "ops": ["read"]}]}, auth=None)
assert st == 401, st
st, _ = req("POST", "/v1/tokens", {"ttl_seconds": 60, "scopes": [{"prefix": "/scratch", "ops": ["read"]}]},
            extra_headers={"X-TiDBCloud-Public-Key": "pub", "X-TiDBCloud-Private-Key": "priv"})
assert st == 400, st

tokens = set()
pending = set()
dirs = []


def issue(body):
    # A successful insert may outlive a lost response. The list API exposes
    # the scoped subject as key_name, so give each attempt a unique marker.
    subject = body["subject"] + "-" + secrets.token_hex(16)
    pending.add(subject)
    code, item = req("POST", "/v1/tokens", dict(body, subject=subject))
    if code == 201:
        # The insert may have committed even if the response body was lost.
        # Leave the subject pending until we have a usable response to verify.
        assert isinstance(item, dict) and all(
            isinstance(item.get(k), str) and item[k] for k in ("token", "token_id")
        ), "invalid token issue response"
        # Only the unique scoped ID from the owner list is safe to clean up.
        # Never mutate the response ID before the two sources agree.
        # Only a transient timeout warrants a fresh scan during cleanup.
        # An ambiguous or malformed listing remains a hard stop.
        pending.remove(subject)
        try:
            tid = track_token(subject, item["token"])
        except TimeoutError:
            pending.add(subject)
            raise
        assert tid == item["token_id"], "issued token ID disagrees with owner list"
    elif 400 <= code < 500:
        pending.remove(subject)
    return code, item


def token_pages(deadline):
    offset = 0
    while True:
        path = "/v1/tokens" if offset == 0 else f"/v1/tokens?offset={offset}"
        timeout = min(5, deadline - time.monotonic())
        if timeout <= 0:
            raise TimeoutError("token list deadline")
        st, page = req("GET", path, timeout=timeout)
        if st in (408, 429, 500, 502, 503, 504):
            raise ConnectionError("temporary token list failure", st)
        assert st == 200 and isinstance(page, dict) and isinstance(page.get("tokens"), list), (st, offset)
        raw = json.dumps(page)
        assert "jwt_hash" not in raw and OWNER not in raw
        assert all(isinstance(t, dict) and isinstance(t.get("token_id"), str) and t["token_id"]
                   and "token" not in t and "api_key" not in t for t in page["tokens"])
        yield page["tokens"], raw
        nxt = page.get("next_offset")
        if nxt is None:
            return
        assert type(nxt) is int and nxt > offset, ("invalid next_offset", offset)
        offset = nxt


def track_token(subject, secret=None):
    # Never repeat the issue request. Discard partial scans and start at
    # offset zero after transient errors or an empty, eventually consistent list.
    deadline = time.monotonic() + 15
    exposed = False
    while time.monotonic() < deadline:
        match = None
        try:
            for entries, raw in token_pages(deadline):
                if secret and secret in raw:
                    exposed = True
                for item in entries:
                    if (item.get("key_name") == subject and item.get("scope_kind") == "fs_scoped"
                            and item.get("issued_by_provider") == "owner_key"):
                        assert match is None, "ambiguous token issue"
                        match = item["token_id"]
        except (OSError, http.client.HTTPException):
            pass
        else:
            if match is not None:
                tokens.add(match)
                assert not exposed, "owner list exposed the issued token"
                return match
        time.sleep(max(0, min(1, deadline - time.monotonic())))
    raise TimeoutError("unresolved token issue")


def rotate(token, tid):
    st, item = req("POST", "/v1/tokens/refresh", {}, auth=token)
    assert st == 200 and item["token_id"] == tid, ("refresh", st)
    rotated = item["token"]
    assert isinstance(rotated, str) and rotated and rotated != token
    return rotated


try:
    # 2) Issue scoped token + gate checks
    st, issued = issue({"subject": "sim-scoped", "ttl_seconds": 3600, "scopes": [{"prefix": "/e2e-tokens", "ops": ["read", "list"]}]})
    assert st == 201 and issued.get("scope_kind") == "fs_scoped", st
    s_tok, s_id = issued["token"], issued["token_id"]

    for m, p, b in [("POST", "/v1/tokens", {"ttl_seconds": 60, "scopes": [{"prefix": "/x", "ops": ["read"]}]}),
                    ("GET", "/v1/tokens", None),
                    ("DELETE", f"/v1/tokens/{s_id}", None)]:
        st, _ = req(m, p, b, auth=s_tok)
        assert st == 403, (m, p, st)

    # 3) Deactivate/activate + refresh + revoke/delete
    st, d = req("POST", f"/v1/tokens/{s_id}/deactivate", {})
    assert st == 200 and d.get("status") == "disabled"
    st, _ = req("POST", "/v1/tokens/refresh", {}, auth=s_tok)
    assert st == 401, st
    st, a = req("POST", f"/v1/tokens/{s_id}/activate", {})
    assert st == 200 and a.get("status") == "active"

    st, r_iss = issue({"subject": "sim-refresh", "ttl_seconds": 3600, "scopes": [{"prefix": "/e2e-tokens", "ops": ["read"]}]})
    assert st == 201
    r_tok = rotate(r_iss["token"], r_iss["token_id"])
    # Prove the rotated and reactivated credentials work before invalidation.
    r_tok = rotate(r_tok, r_iss["token_id"])
    st, rev = req("POST", "/v1/tokens/revoke", {"api_key": r_tok})
    assert st == 200 and rev == {"status": "ok"}, (st, rev)
    assert req("POST", "/v1/tokens/refresh", {}, auth=r_tok)[0] == 401, "revoked token refreshed"
    tokens.remove(r_iss["token_id"])
    s_tok = rotate(s_tok, s_id)
    st, dl = req("DELETE", f"/v1/tokens/{s_id}")
    assert st == 200 and dl == {"status": "ok"}, (st, dl)
    assert req("POST", "/v1/tokens/refresh", {}, auth=s_tok)[0] == 401, "deleted token refreshed"
    tokens.remove(s_id)

    # 4) Pseudoroot projected namespace
    suf = secrets.token_hex(12)
    p1, p2, sec = f"pseudo-p1-{suf}", f"pseudo-p2-{suf}", f"pseudo-sec-{suf}"
    for dname in (p1, p2, sec):
        dirs.append(dname)
        st, _ = req("POST", f"/v1/fs/{dname}?mkdir")
        if st == 409:
            dirs.pop()
        assert st == 200, ("mkdir", st)
    assert req("PUT", f"/v1/fs/{p1}/a.txt", "a")[0] == 200
    assert req("PUT", f"/v1/fs/{sec}/hidden.txt", "hidden")[0] == 200

    st, ps = issue({
        "subject": "sim-pseudo", "ttl_seconds": 600,
        "scopes": [{"prefix": "/", "ops": ["pseudoroot"]},
                   {"prefix": f"/{p1}", "ops": ["read", "list"]},
                   {"prefix": f"/{p2}", "ops": ["read", "list"]}]
    })
    assert st == 201
    ptok, pid = ps["token"], ps["token_id"]
    st, root_ls = req("GET", "/v1/fs/?list", auth=ptok)
    assert st == 200 and sorted(e["name"] for e in root_ls["entries"]) == sorted([p1, p2])
    assert req("GET", f"/v1/fs/{sec}?list", auth=ptok)[0] == 404
    assert req("GET", f"/v1/fs/{sec}/hidden.txt", auth=ptok)[0] == 403
    assert req("GET", f"/v1/fs/{p1}/a.txt?tasks=1", auth=ptok)[0] == 200
    assert req("GET", f"/v1/fs/{p1}/a.txt?tasks=1&unexpected=1", auth=ptok)[0] == 403
finally:
    failures = []
    for subject in pending:
        try:
            track_token(subject)
        except Exception as exc:
            failures.append((subject, type(exc).__name__))
    paths = [f"/v1/tokens/{tid}" for tid in tokens]
    paths.extend(f"/v1/fs/{d}?recursive=1" for d in dirs)
    for path in paths:
        try:
            code, _ = req("DELETE", path)
            if code not in (200, 204) and not (code == 404 and path.startswith("/v1/fs/")):
                failures.append((path, code))
        except Exception as exc:
            failures.append((path, type(exc).__name__))
    if failures:
        print("cleanup failed", failures, file=sys.stderr)
        if sys.exc_info()[0] is None:
            raise AssertionError("cleanup failed")
PY
'
