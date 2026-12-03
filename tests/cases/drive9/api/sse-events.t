#!/bin/sh
# drive9/api/sse-events: SSE /v1/events initial sync, live file_changed delivery,
# structural reset, cursor replay, and >1000-event paginated backlog replay (--no-mount).
#
# The backlog phase asserts the replay *contract*, not client throughput:
#   * it materializes the backlog with /v1/fs:batch-write (advertised as
#     storage_capabilities.batch_write_mode_v1), so >1000 files cost a handful
#     of requests instead of one TCP+TLS handshake per file, spread over a
#     small worker pool (one serial batch is no faster than one serial write).
#     urllib opens a connection per call, which turned this case into a
#     runner<->target RTT benchmark and made it miss its own 30s per-request
#     socket budget on distant targets. What is left is the target's own write
#     throughput, which is what the smoke should measure.
#   * it treats a late fs_events row as late, not lost: fs_events uses attempted
#     durability (a failed insert is retried with backoff; see
#     docs/design/sse-event-log-retention.md), so the wait ends on two
#     consecutive heartbeats with no progress while still behind, or on the
#     SSE_REPLAY_MAX_SECONDS budget. A fixed wall clock that assumes the write
#     burst and the replay share one lane is what flaked.
set -eu

SSE_BACKLOG_COUNT="${SSE_BACKLOG_COUNT:-1050}"
SSE_BATCH_ITEMS="${SSE_BATCH_ITEMS:-128}"
SSE_WRITE_WORKERS="${SSE_WRITE_WORKERS:-8}"
SSE_REPLAY_MAX_SECONDS="${SSE_REPLAY_MAX_SECONDS:-90}"
SSE_ROOT="/sse-contract-$$-$(date +%s)"
HELPER="$RUN_DIR/sse_helper.py"
export SSE_BACKLOG_COUNT SSE_BATCH_ITEMS SSE_WRITE_WORKERS SSE_REPLAY_MAX_SECONDS SSE_ROOT HELPER

cat > "$HELPER" <<'PYEOF'
import base64
import concurrent.futures
import http.client
import json
import os
import socket
import sys
import threading
import time
import urllib.parse

SERVER = os.environ["SERVER"].rstrip("/")
API_KEY = os.environ["API_KEY"]
SSE_ROOT = os.environ["SSE_ROOT"]
BACKLOG = int(os.environ.get("SSE_BACKLOG_COUNT", "1050"))
BATCH_ITEMS = int(os.environ.get("SSE_BATCH_ITEMS", "128"))
WRITE_WORKERS = int(os.environ.get("SSE_WRITE_WORKERS", "8"))
REPLAY_MAX_S = float(os.environ.get("SSE_REPLAY_MAX_SECONDS", "90"))
STATE_FILE = os.path.join(os.environ["RUN_DIR"], "sse_state.json")

_PARSED = urllib.parse.urlparse(SERVER)
_CONN_CLS = http.client.HTTPSConnection if _PARSED.scheme == "https" else http.client.HTTPConnection
_TLS = threading.local()


def _conn():
    """Thread-local keep-alive connection.

    urllib.request opens a fresh TCP+TLS connection per urlopen, so the old
    one-request-per-file backlog fan-out spent most of its wall clock on
    handshakes (3 RTT per file) and measured the runner<->target latency
    instead of the server's replay. http.client connections are not
    thread-safe, hence one per worker thread.
    """
    conn = getattr(_TLS, "conn", None)
    if conn is None:
        conn = _CONN_CLS(_PARSED.hostname, _PARSED.port, timeout=60)
        _TLS.conn = conn
    return conn


def _drop_conn():
    conn = getattr(_TLS, "conn", None)
    _TLS.conn = None
    if conn is not None:
        conn.close()


def http_req(method, path, body=b"", headers=None, timeout=None):
    """One keep-alive request, retried once when an idle connection was closed
    under us (LB idle timeout) between requests.

    `timeout` switches to a dedicated short-lived connection for the calls that
    can outrun the pooled 60s socket budget (deleting the whole backlog).
    """
    hdrs = {"Authorization": f"Bearer {API_KEY}"}
    if headers:
        hdrs.update(headers)
    if isinstance(body, str):
        body = body.encode("utf-8")
    last_err = None
    for _ in range(2):
        dedicated = timeout is not None
        conn = _CONN_CLS(_PARSED.hostname, _PARSED.port, timeout=timeout) if dedicated else _conn()
        try:
            conn.request(
                method,
                path,
                body=body if method in ("POST", "PUT") else None,
                headers=hdrs,
            )
            resp = conn.getresponse()
            return resp.status, resp.read()
        except (
            http.client.RemoteDisconnected,
            http.client.CannotSendRequest,
            ConnectionError,
            BrokenPipeError,
        ) as err:
            last_err = err
            if not dedicated:
                _drop_conn()
        finally:
            if dedicated:
                conn.close()
    raise last_err


def read_sse_until(since, stop_pred, timeout_s=45.0, max_s=None, behind_fn=None):
    """Read /v1/events?since=<since> until stop_pred(events) is true.

    Returns (events, outcome) with outcome in done | stalled | deadline |
    silent | eof. `behind_fn(events)` reports how many confirmed deliveries are
    still missing (<= 0 means current); when it stays positive across two
    consecutive heartbeats the stream is not making progress and the backlog is
    not coming, which fails sooner than the wall-clock budget without pretending
    that a slow link is a lost event.
    """
    conn = _CONN_CLS(_PARSED.hostname, _PARSED.port, timeout=timeout_s)
    conn.request("GET", f"/v1/events?since={since}", headers={"Authorization": f"Bearer {API_KEY}"})
    resp = conn.getresponse()
    assert resp.status == 200, f"GET /v1/events?since={since} got {resp.status}"
    events = []
    cur_event = None
    outcome = "deadline"
    deadline = time.time() + (max_s if max_s is not None else timeout_s)
    last_missing = None
    try:
        while time.time() < deadline:
            try:
                raw = resp.readline()
            except socket.timeout:
                outcome = "silent"
                break
            if not raw:
                outcome = "eof"
                break
            line = raw.decode("utf-8", "replace").rstrip("\r\n")
            if line.startswith("event: "):
                cur_event = line[len("event: "):].strip()
                continue
            if not line.startswith("data: "):
                continue
            data = json.loads(line[len("data: "):])
            events.append((cur_event, data))
            if stop_pred(events):
                outcome = "done"
                break
            if behind_fn is not None and cur_event == "heartbeat":
                missing = behind_fn(events)
                if missing > 0:
                    if last_missing is not None and missing >= last_missing:
                        outcome = "stalled"
                        break
                    last_missing = missing
                else:
                    last_missing = None
    finally:
        conn.close()
    return events, outcome


def _status_capabilities():
    st, body = http_req("GET", "/v1/status")
    if st != 200:
        return {}
    try:
        return json.loads(body).get("storage_capabilities") or {}
    except ValueError:
        return {}


def _batch_write(items):
    st, body = http_req(
        "POST",
        "/v1/fs:batch-write",
        json.dumps({"items": items}),
        {"Content-Type": "application/json"},
    )
    assert st == 200, f"batch-write got {st}: {body[:400]!r}"
    results = json.loads(body)["results"]
    bad = [r for r in results if r.get("status") != 200]
    assert not bad, f"batch-write rejected {len(bad)}/{len(items)} items, first: {bad[:3]}"


def write_backlog(count):
    """Create `count` distinct files under $SSE_ROOT/backlog; return how.

    Chunks run on a worker pool because the target's per-item cost is what
    remains: one serial batch of 128 is roughly as slow as 128 serial writes.
    """
    paths = [f"{SSE_ROOT}/backlog/file-{i}.txt" for i in range(1, count + 1)]
    workers = max(1, min(WRITE_WORKERS, len(paths)))
    if _status_capabilities().get("batch_write_mode_v1") is True:
        encoded = base64.b64encode(b"x").decode()
        items = [{"path": p, "expected_revision": 0, "data": encoded} for p in paths]
        chunks = [items[i:i + BATCH_ITEMS] for i in range(0, len(items), BATCH_ITEMS)]

        def send(chunk):
            _batch_write(chunk)

        with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
            list(pool.map(send, chunks))
        return f"batch-write ({len(chunks)} request(s), {workers} worker(s))"

    def put(path):
        st, body = http_req("PUT", f"/v1/fs{path}", b"x")
        assert st == 200, f"PUT {path} got {st}: {body[:200]!r}"

    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
        list(pool.map(put, paths))
    return f"put ({workers} keep-alive worker(s))"


mode = sys.argv[1]
if mode == "initial-sync":
    st, _ = http_req("POST", f"/v1/fs{SSE_ROOT}?mkdir=1")
    assert st == 200
    st, _ = http_req("POST", f"/v1/fs{SSE_ROOT}/backlog?mkdir=1")
    assert st == 200

    evs, _ = read_sse_until(0, lambda es: any(e == "reset" for e, _ in es) and any(e == "heartbeat" for e, _ in es), 15.0)
    resets = [d for e, d in evs if e == "reset"]
    hbs = [d for e, d in evs if e == "heartbeat"]
    assert len(resets) == 1 and resets[0].get("reason") == "initial_sync", evs
    assert len(hbs) >= 1, evs

elif mode == "live-and-replay":
    captured = []
    ready = threading.Event()

    def subscriber():
        conn = _CONN_CLS(_PARSED.hostname, _PARSED.port, timeout=20)
        conn.request("GET", "/v1/events?since=0", headers={"Authorization": f"Bearer {API_KEY}"})
        resp = conn.getresponse()
        cur_ev = None
        try:
            while True:
                line = resp.readline().decode("utf-8", "replace").rstrip("\r\n")
                if line.startswith("event: "):
                    cur_ev = line[7:].strip()
                elif line.startswith("data: "):
                    d = json.loads(line[6:])
                    captured.append((cur_ev, d))
                    if cur_ev == "heartbeat":
                        ready.set()
                    fc = [x for e, x in captured if e == "file_changed"]
                    if len(fc) >= 2:
                        break
        finally:
            conn.close()

    t = threading.Thread(target=subscriber, daemon=True)
    t.start()
    assert ready.wait(10.0), "subscriber did not receive initial heartbeat"

    http_req("PUT", f"/v1/fs{SSE_ROOT}/seed.txt", b"seed-v1", headers={"X-Dat9-Actor": "sse-actor-1"})
    http_req("PUT", f"/v1/fs{SSE_ROOT}/seed.txt", b"seed-v2", headers={"X-Dat9-Actor": "sse-actor-2"})
    t.join(15.0)

    fc = [d for e, d in captured if e == "file_changed"]
    assert len(fc) >= 2, captured
    s1, s2 = int(fc[0]["seq"]), int(fc[1]["seq"])
    assert s2 > s1, (s1, s2)
    assert fc[0].get("actor") == "sse-actor-1", fc[0]

    # Replay since S1 -> must deliver S2 + heartbeat without seq_too_old/server_restart
    rep, _ = read_sse_until(
        s1,
        lambda es: any(e == "file_changed" and int(d["seq"]) >= s2 for e, d in es) and any(e == "heartbeat" for e, _ in es),
        20.0,
    )
    reasons = [d.get("reason") for e, d in rep if e == "reset"]
    assert "seq_too_old" not in reasons and "server_restart" not in reasons, rep
    rep_fc = [d for e, d in rep if e == "file_changed"]
    assert int(rep_fc[-1]["seq"]) == s2, rep_fc

    with open(STATE_FILE, "w") as f:
        json.dump({"s1": s1, "s2": s2}, f)

elif mode == "backlog-1050":
    with open(STATE_FILE) as f:
        s2 = int(json.load(f)["s2"])

    started = time.time()
    how = write_backlog(BACKLOG)
    print(f"backlog: {BACKLOG} files via {how} in {time.time() - started:.1f}s")

    def drained(events):
        return (
            sum(1 for e, _ in events if e == "file_changed") >= BACKLOG
            and any(e == "heartbeat" for e, _ in events)
        )

    def missing(events):
        return BACKLOG - sum(1 for e, _ in events if e == "file_changed")

    replay_start = time.time()
    rep, outcome = read_sse_until(s2, drained, 60.0, max_s=REPLAY_MAX_S, behind_fn=missing)
    elapsed = time.time() - replay_start
    reasons = [d.get("reason") for e, d in rep if e == "reset"]
    hbs = [d for e, d in rep if e == "heartbeat"]
    fc_count = sum(1 for e, _ in rep if e == "file_changed")
    print(
        f"replay: {fc_count}/{BACKLOG} file_changed, {len(hbs)} heartbeat(s), "
        f"outcome={outcome}, {elapsed:.1f}s"
    )
    assert "seq_too_old" not in reasons and "server_restart" not in reasons, reasons
    assert fc_count >= BACKLOG, (
        f"expected >= {BACKLOG} replayed events, got {fc_count} "
        f"(outcome={outcome}, last heartbeat seq="
        f"{hbs[-1].get('seq') if hbs else None}, resets={reasons}); "
        f"the stream stopped making progress across two heartbeats or hit the "
        f"{REPLAY_MAX_S:.0f}s replay budget"
    )

    # Best effort with a generous timeout: reclaiming >1000 nodes can outrun the
    # pooled 60s socket budget, and the claim under test is the replay, not the
    # cleanup.
    try:
        st, _ = http_req("DELETE", f"/v1/fs{SSE_ROOT}?recursive=1", timeout=120)
        print(f"cleanup: DELETE {SSE_ROOT} -> {st}")
    except Exception as err:  # cleanup must not decide the claim
        print(f"cleanup: DELETE {SSE_ROOT} failed: {err!r}")

print(f"ok: {mode}")
PYEOF

check shell --req 'drive9-sse-initial-sync' --claim 'sse-initial-sync-reset-and-heartbeat' -- python3 "$HELPER" initial-sync
check shell --req 'drive9-sse-live-and-replay' --claim 'sse-live-delivery-and-cursor-replay' -- python3 "$HELPER" live-and-replay
check shell --req 'drive9-sse-backlog-pagination' --claim 'sse-backlog-over-1000-replay' -- python3 "$HELPER" backlog-1050
