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
#     docs/design/sse-event-log-retention.md), so the wait is a *progress*
#     deadline on distinct backlog paths: while behind, each newly delivered
#     file restarts the SSE_REPLAY_MAX_SECONDS budget, and only a stream that
#     stops advancing fails. SSE_REPLAY_CEILING_SECONDS bounds the whole read so
#     a trickling stream cannot outlive the case timeout. A fixed wall clock
#     that assumes the write burst and the replay share one lane is what flaked.
#   * every mutation carries a precondition (CAS revision or ?mkdir=1) and the
#     EXIT trap reclaims the tree, so an ambiguous retry cannot duplicate an
#     event and a failed run cannot orphan >1000 nodes on a managed tenant.
#   * the whole case runs under SSE_CASE_BUDGET_SECONDS, below the suite timeout:
#     the write burst, every read ceiling and the cleanup timeout derive from it,
#     reserving time for the EXIT trap. That reserve is best effort: the runner
#     kills the process group when the suite timeout expires with no grace
#     period, and a socket read can still overshoot its ceiling by up to one
#     socket timeout, so a pathological run may leave the tree behind (it warns
#     instead of failing the claim).
set -eu

SSE_BACKLOG_COUNT="${SSE_BACKLOG_COUNT:-1050}"
SSE_BATCH_ITEMS="${SSE_BATCH_ITEMS:-128}"
SSE_WRITE_WORKERS="${SSE_WRITE_WORKERS:-8}"
SSE_REPLAY_MAX_SECONDS="${SSE_REPLAY_MAX_SECONDS:-90}"
SSE_REPLAY_CEILING_SECONDS="${SSE_REPLAY_CEILING_SECONDS:-180}"
# One wall-clock budget for the whole case, below the suite timeout in
# suites.toml (8m). Every phase takes an absolute deadline derived from it,
# reserving time for the cleanup; the reserve is best effort (the runner kills
# the process group with no grace period), not a guarantee.
SSE_CASE_BUDGET_SECONDS="${SSE_CASE_BUDGET_SECONDS:-420}"
SSE_CASE_START="$(date +%s)"
SSE_ROOT="/sse-contract-$$-$(date +%s)"
HELPER="$RUN_DIR/sse_helper.py"
export SSE_BACKLOG_COUNT SSE_BATCH_ITEMS SSE_WRITE_WORKERS SSE_REPLAY_MAX_SECONDS \
    SSE_REPLAY_CEILING_SECONDS SSE_CASE_BUDGET_SECONDS SSE_CASE_START SSE_ROOT HELPER

# Reclaim the backlog even when a check fails: `check shell` reports the failure
# but the script keeps going, and a managed (--api-key) smoke tenant would
# otherwise accumulate >1000 orphaned nodes per red run.
cleanup_backlog() {
    python3 "$HELPER" cleanup || true
}
trap cleanup_backlog EXIT

cat > "$HELPER" <<'PYEOF'
import base64
import concurrent.futures
import http.client
import json
import os
import socket
import ssl
import sys
import threading
import time
import urllib.parse

SERVER = os.environ["SERVER"].rstrip("/")
API_KEY = os.environ["API_KEY"]
SSE_ROOT = os.environ["SSE_ROOT"]
BACKLOG = int(os.environ.get("SSE_BACKLOG_COUNT", "1050"))
# /v1/fs:batch-write rejects more than 128 items with HTTP 400, so a tuned
# SSE_BATCH_ITEMS must not push the case past the documented limit.
BATCH_ITEMS_MAX = 128
BATCH_ITEMS = max(1, min(BATCH_ITEMS_MAX, int(os.environ.get("SSE_BATCH_ITEMS", "128"))))
WRITE_WORKERS = int(os.environ.get("SSE_WRITE_WORKERS", "8"))
REPLAY_MAX_S = float(os.environ.get("SSE_REPLAY_MAX_SECONDS", "90"))
REPLAY_CEILING_S = float(os.environ.get("SSE_REPLAY_CEILING_SECONDS", "180"))
# A recursive delete is one request whose server-side work is what takes the
# time (~75ms per node on a shared tenant), so 120s covers the >1000-node trees
# this case creates on every deployment shape it runs against.
CLEANUP_TIMEOUT_S = 120.0
CASE_START = float(os.environ.get("SSE_CASE_START") or time.time())
CASE_BUDGET_S = float(os.environ.get("SSE_CASE_BUDGET_SECONDS", "420"))
# The EXIT trap needs its own time: the cleanup budget plus a margin for
# interpreter startup and the DELETE round trip.
CLEANUP_RESERVE_S = CLEANUP_TIMEOUT_S + 15.0
# A replay verdict needs a heartbeat *after* the last backlog path, and the
# server's live-stream heartbeat interval is 30s: keep at least one interval plus
# margin for the replay, or a complete backlog could time out waiting for it.
MIN_REPLAY_S = 45.0
WRITE_BUDGET_S = 180.0
STATE_FILE = os.path.join(os.environ["RUN_DIR"], "sse_state.json")

_PARSED = urllib.parse.urlparse(SERVER)
_CONN_CLS = http.client.HTTPSConnection if _PARSED.scheme == "https" else http.client.HTTPConnection
_TLS = threading.local()


def case_remaining():
    """Seconds left in the case's self-imposed budget."""
    return max(0.0, CASE_START + CASE_BUDGET_S - time.time())


def phase_deadline(limit, reserve=CLEANUP_RESERVE_S):
    """Absolute stop for a phase: at most `limit` from now, never into the time
    reserved for the EXIT-trap cleanup.

    A phase that has already overrun gets a deadline in the past, so it fails
    with its own budget diagnostic instead of eating the cleanup reserve.
    """
    return min(time.time() + limit, CASE_START + CASE_BUDGET_S - reserve)


def _clamp_read_timeout(conn, seconds):
    """Bound the next blocking read, so a silent socket cannot overshoot the
    read ceiling by more than one socket timeout."""
    sock = getattr(conn, "sock", None)
    if sock is not None:
        try:
            sock.settimeout(max(0.5, seconds))
        except OSError:
            pass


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


_CONN_ERRORS = (
    http.client.RemoteDisconnected,
    http.client.CannotSendRequest,
    ConnectionError,
    BrokenPipeError,
    # An LB that closes an idle keep-alive socket without a clean TLS
    # close_notify raises SSLEOFError, which is an SSLError -> OSError, not a
    # ConnectionError.
    ssl.SSLError,
    # A mutation can commit and then lose the tail of its HTTP 200 body; that
    # surfaces as IncompleteRead (an HTTPException), i.e. the same ambiguous
    # outcome as a dropped response.
    http.client.IncompleteRead,
)


def http_req(method, path, body=b"", headers=None, timeout=None, retry=True):
    """One keep-alive request, retried once when an idle connection was closed
    under us (LB idle timeout) between requests.

    `timeout` switches to a dedicated short-lived connection for the calls that
    can outrun the pooled 60s socket budget (deleting the whole backlog).
    `retry=False` is for mutations that must not be replayed (see _mutation /
    _batch_write): the pooled connection is dropped on any failure, so the next
    caller never inherits a half-dead socket.
    """
    hdrs = {"Authorization": f"Bearer {API_KEY}"}
    if headers:
        hdrs.update(headers)
    if isinstance(body, str):
        body = body.encode("utf-8")
    last_err = None
    for _ in range(2 if retry else 1):
        dedicated = timeout is not None
        conn = _CONN_CLS(_PARSED.hostname, _PARSED.port, timeout=timeout) if dedicated else _conn()
        completed = False
        try:
            conn.request(
                method,
                path,
                body=body if method in ("POST", "PUT") else None,
                headers=hdrs,
            )
            resp = conn.getresponse()
            status, payload = resp.status, resp.read()
            completed = True
            return status, payload
        except _CONN_ERRORS as err:
            last_err = err
        finally:
            if dedicated:
                conn.close()
            elif not completed:
                # Any escape (timeout, bad status line, TLS error) leaves the
                # pooled socket unusable; never cache it for the next request.
                _drop_conn()
    raise last_err


def _mutation(method, path, body=b"", headers=None, timeout=None):
    """A preconditioned mutation: one attempt, then at most one replay.

    Callers must pass a precondition (`X-Dat9-Expected-Revision` for PUT, the
    `?mkdir=1` create for POST). A replay of an applied-but-lost request is then
    answered 409 *before* the server publishes its file_changed event, which is
    what keeps the retry SSE-event-idempotent: an unconditional replayed PUT
    commits a new revision and emits a second event. Returns the first status
    that was not a replayed conflict.
    """
    if method == "PUT":
        assert (headers or {}).get("X-Dat9-Expected-Revision") is not None, (
            "a replay-safe PUT must carry X-Dat9-Expected-Revision"
        )
    try:
        st, payload = http_req(method, path, body, headers, timeout, retry=False)
        assert st == 200, f"{method} {path} got {st}: {payload[:200]!r}"
        return st
    except _CONN_ERRORS:
        pass
    # The first attempt either never reached the server (the replay applies and
    # answers 200) or was applied before the response was lost (the precondition
    # rejects the replay with 409). Both are a success for the caller.
    st, payload = http_req(method, path, body, headers, timeout, retry=False)
    assert st in (200, 409), f"{method} {path} replay got {st}: {payload[:200]!r}"
    return st


def _outcome_note(outcome):
    """One line a reviewer can act on: what the stream actually did."""
    if outcome == "stalled":
        return f"no new backlog event arrived for {REPLAY_MAX_S:.0f}s while behind"
    return {
        "done": "the stream reached the expected backlog",
        "silent": "the stream sent nothing before the socket read timeout",
        "eof": "the server closed the stream",
        "deadline": "the read ceiling expired",
    }.get(outcome, outcome)


def read_sse_until(since, stop_pred, timeout_s=45.0, stall_s=None, behind_fn=None,
                   progress_fn=None, max_s=None, until=None, on_frame=None):
    """Read /v1/events?since=<since> until stop_pred(events) is true.

    Returns (events, outcome) with outcome in done | stalled | silent | eof |
    deadline.

    With `stall_s` the wait is a *progress* deadline: `progress_fn(event, data)`
    is called for every frame and returns True only when that frame advanced what
    is being waited for (for a backlog: a distinct file path, not just any
    file_changed frame). `behind_fn()` is consulted on heartbeats -- which the
    server interleaves every 5s while draining and every 30s when current -- and
    `stalled` is reported once it is positive and nothing has advanced for
    `stall_s`. The read always has a wall-clock ceiling (outcome `deadline`):
    `until` is an absolute one, `max_s` is relative to now, and with neither the
    socket timeout doubles as the ceiling. The ceiling starts before the
    connection, so setup and the wait for response headers are inside the
    budget, and the socket timeout is clamped to the remaining time before each
    read, so a silent stream cannot overshoot it by a full socket timeout. A
    read timeout at or past the ceiling is reported as `deadline`, not `silent`.
    `on_frame(event, data)` is an informational hook for callers that need to
    observe a frame (e.g. release a writer on the first heartbeat) -- every SSE
    consumer in this case goes through this one framing loop.
    """
    ceiling = until if until is not None else time.time() + (max_s if max_s is not None else timeout_s)
    conn = _CONN_CLS(
        _PARSED.hostname, _PARSED.port, timeout=max(0.5, min(timeout_s, ceiling - time.time()))
    )
    conn.request("GET", f"/v1/events?since={since}", headers={"Authorization": f"Bearer {API_KEY}"})
    resp = conn.getresponse()
    assert resp.status == 200, f"GET /v1/events?since={since} got {resp.status}"
    events = []
    cur_event = None
    outcome = "deadline"
    last_progress = time.time()
    try:
        while True:
            remaining = ceiling - time.time()
            if remaining <= 0:
                outcome = "deadline"
                break
            try:
                _clamp_read_timeout(conn, min(timeout_s, remaining))
                raw = resp.readline()
            except socket.timeout:
                outcome = "deadline" if time.time() >= ceiling else "silent"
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
            if on_frame is not None:
                on_frame(cur_event, data)
            if progress_fn is not None and progress_fn(cur_event, data):
                last_progress = time.time()
            if stop_pred(events):
                outcome = "done"
                break
            if stall_s is not None and cur_event == "heartbeat" and behind_fn is not None:
                if behind_fn() > 0 and time.time() - last_progress >= stall_s:
                    outcome = "stalled"
                    break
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


def _ensure_dir(path):
    """Create a directory for this run's unique root (`?mkdir=1` is the guard).

    A replay of an applied-but-lost mkdir is answered 409 before the server
    publishes its event, so `_mutation` treats that 409 as "created".
    """
    _mutation("POST", f"/v1/fs{path}?mkdir=1")


def _batch_write(items, replay=False):
    """Write one chunk through /v1/fs:batch-write.

    Items are create-only (`expected_revision: 0`), so a replay after an
    ambiguous failure (the connection died after the request may have been
    applied) comes back 409 for everything the first attempt created. The paths
    are unique to this run, so on `replay` a per-item 409 is reported as
    success rather than as a spurious conflict.
    """
    st, body = http_req(
        "POST",
        "/v1/fs:batch-write",
        json.dumps({"items": items}),
        {"Content-Type": "application/json"},
        retry=False,
    )
    assert st == 200, f"batch-write got {st}: {body[:400]!r}"
    results = json.loads(body)["results"]
    accepted = (200, 409) if replay else (200,)
    bad = [r for r in results if r.get("status") not in accepted]
    assert not bad, f"batch-write rejected {len(bad)}/{len(items)} items, first: {bad[:3]}"


_WRITE_DEADLINE = [None]


def reclaim(deadline):
    """Best-effort recursive delete of this run's tree; True when it is gone.

    Bounded by `deadline` (the case budget) and retried once: the operation is
    one long-running request, so its socket timeout is also the bound on the
    server-side work, and a retry either sees 404 (the first attempt committed)
    or resumes deleting what is left.
    """
    for attempt in (1, 2):
        remaining = deadline - time.time()
        if remaining < 15.0:
            print(f"cleanup WARNING: no case budget left to reclaim {SSE_ROOT} (attempt {attempt})")
            return False
        try:
            st, _ = http_req(
                "DELETE",
                f"/v1/fs{SSE_ROOT}?recursive=1",
                timeout=min(CLEANUP_TIMEOUT_S, remaining),
            )
        except Exception as err:  # cleanup must never decide the claim
            print(f"cleanup WARNING: DELETE {SSE_ROOT} attempt {attempt} failed: {err!r}")
            continue
        if st in (200, 404):
            print(f"cleanup: DELETE {SSE_ROOT} -> {st} (attempt {attempt})")
            return True
        print(f"cleanup WARNING: DELETE {SSE_ROOT} -> {st} (attempt {attempt})")
        return False
    return False


def _check_write_deadline():
    deadline = _WRITE_DEADLINE[0]
    assert deadline is None or time.time() < deadline, (
        f"backlog writes exhausted the case budget; reserving "
        f"{CLEANUP_RESERVE_S:.0f}s to reclaim the tree"
    )


def write_backlog(count, deadline=None):
    """Create `count` distinct files under $SSE_ROOT/backlog.

    Returns (how, expected_paths); the caller matches replay frames against that
    exact set, so a lookalike path cannot stand in for a missing file. Chunks
    run on a worker pool because the target's per-item cost is what remains: one
    serial batch of 128 is roughly as slow as 128 serial writes. `deadline` is a
    wall-clock stop, so a slow target cannot consume the time the EXIT trap needs
    to reclaim the tree.
    """
    _WRITE_DEADLINE[0] = deadline
    paths = [f"{SSE_ROOT}/backlog/file-{i}.txt" for i in range(1, count + 1)]
    workers = max(1, min(WRITE_WORKERS, len(paths)))
    if _status_capabilities().get("batch_write_mode_v1") is True:
        encoded = base64.b64encode(b"x").decode()
        items = [{"path": p, "expected_revision": 0, "data": encoded} for p in paths]
        chunks = [items[i:i + BATCH_ITEMS] for i in range(0, len(items), BATCH_ITEMS)]

        def send(chunk):
            _check_write_deadline()
            try:
                _batch_write(chunk)
            except _CONN_ERRORS:
                # The outcome of the first attempt is unknown; replay it and
                # treat "already created" as the success it is.
                _batch_write(chunk, replay=True)

        with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
            list(pool.map(send, chunks))
        return f"batch-write ({len(chunks)} request(s), {workers} worker(s))", set(paths)

    def put(path):
        _check_write_deadline()
        _mutation("PUT", f"/v1/fs{path}", b"x", {"X-Dat9-Expected-Revision": "0"})

    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
        list(pool.map(put, paths))
    return f"put ({workers} keep-alive worker(s))", set(paths)


def backlog_progress(expected):
    """O(1)-per-frame progress tracker for the backlog replay.

    Returns (seen, heartbeats, progressed): only a *new* path from the exact set
    the writer created advances the replay, and a heartbeat only marks the
    stream current.
    """
    seen = set()
    heartbeats = []

    def progressed(event, data):
        if event == "heartbeat":
            heartbeats.append(data)
            return False
        if event != "file_changed":
            return False
        path = data.get("path")
        if path not in expected or path in seen:
            return False
        seen.add(path)
        # Only a heartbeat *after* the last new path says the stream is current;
        # a mid-drain heartbeat is an idle-timeout guard, not a caught-up marker.
        heartbeats.clear()
        return True

    return seen, heartbeats, progressed


def is_seed_event(event, data, actor):
    """A seed mutation: matched by the run-unique path *and* its actor tag.

    The actor tags are fixed per case, so two runs on the same shared tenant
    must not be able to read (or stop on) each other's frames.
    """
    return (
        event == "file_changed"
        and data.get("path") == f"{SSE_ROOT}/seed.txt"
        and data.get("actor") == actor
    )


def seed_sequences(captured):
    """(lo, hi) seqs of the two seed mutations, matched by path + actor.

    The pair is returned in seq order rather than actor order: fs_events assigns
    a seq when the insert lands, and an insert that had to be retried is
    sequenced when it flushes (see docs/design/sse-event-log-retention.md), so
    seed-v1 may legitimately be sequenced after seed-v2.
    """
    def seq(actor):
        for event, data in captured:
            if is_seed_event(event, data, actor):
                return int(data["seq"])
        return None

    s1, s2 = seq("sse-actor-1"), seq("sse-actor-2")
    assert s1 is not None and s2 is not None, captured
    return min(s1, s2), max(s1, s2)


mode = sys.argv[1]
if mode == "initial-sync":
    _ensure_dir(SSE_ROOT)
    _ensure_dir(f"{SSE_ROOT}/backlog")

    evs, _ = read_sse_until(0, lambda es: any(e == "reset" for e, _ in es) and any(e == "heartbeat" for e, _ in es), 15.0)
    resets = [d for e, d in evs if e == "reset"]
    hbs = [d for e, d in evs if e == "heartbeat"]
    assert len(resets) == 1 and resets[0].get("reason") == "initial_sync", evs
    assert len(hbs) >= 1, evs

elif mode == "live-and-replay":
    captured = []
    ready = threading.Event()
    delivered = threading.Event()

    def subscriber():
        def observe(event, data):
            # Capture inside the reader: a join timeout must not discard the
            # frames that did arrive.
            captured.append((event, data))
            if event == "heartbeat":
                ready.set()
            if any(is_seed_event(e, d, "sse-actor-1") for e, d in captured) and any(
                is_seed_event(e, d, "sse-actor-2") for e, d in captured
            ):
                delivered.set()

        # The ceiling has to outlive the two seed writes (each may use a 60s
        # socket budget plus one replay), so it gets the full replay budget and
        # `delivered` is what ends the wait in the normal case.
        read_sse_until(
            0,
            lambda _es: delivered.is_set(),
            60.0,
            until=phase_deadline(REPLAY_CEILING_S),
            on_frame=observe,
        )

    t = threading.Thread(target=subscriber, daemon=True)
    t.start()
    assert ready.wait(10.0), "subscriber did not receive initial heartbeat"

    # CAS preconditions make the writes replay-safe: a transparent retry of an
    # applied-but-lost request is answered 409 before the server publishes an
    # event, so it cannot duplicate seed-v1 and shift the recorded sequences.
    _mutation(
        "PUT", f"/v1/fs{SSE_ROOT}/seed.txt", b"seed-v1",
        {"X-Dat9-Actor": "sse-actor-1", "X-Dat9-Expected-Revision": "0"},
    )
    _mutation(
        "PUT", f"/v1/fs{SSE_ROOT}/seed.txt", b"seed-v2",
        {"X-Dat9-Actor": "sse-actor-2", "X-Dat9-Expected-Revision": "1"},
    )
    assert delivered.wait(15.0), f"both seed mutations must be delivered live, got {captured}"
    t.join(5.0)

    lo, hi = seed_sequences(captured)
    assert lo != hi, (lo, hi)

    # Replay from the earlier cursor: the later mutation must be delivered again
    # with a heartbeat, and without seq_too_old/server_restart.
    rep, replay_outcome = read_sse_until(
        lo,
        lambda es: any(e == "file_changed" and int(d["seq"]) >= hi for e, d in es)
        and any(e == "heartbeat" for e, _ in es),
        20.0,
        until=phase_deadline(REPLAY_CEILING_S),
    )
    reasons = [d.get("reason") for e, d in rep if e == "reset"]
    assert "seq_too_old" not in reasons and "server_restart" not in reasons, rep
    assert replay_outcome == "done", (
        f"replay since {lo} did not reach {hi} together with a heartbeat: "
        f"{_outcome_note(replay_outcome)} (outcome={replay_outcome}, events={rep[-3:]})"
    )
    # A retried insert may be sequenced around the target seq, so require it to
    # be present in the window rather than to be the last row.
    rep_fc = [d for e, d in rep if e == "file_changed"]
    assert any(int(d["seq"]) == hi for d in rep_fc), rep_fc

    with open(STATE_FILE, "w") as f:
        # The backlog replays from the later seed event.
        json.dump({"s2": hi}, f)

elif mode == "backlog-1050":
    assert os.path.exists(STATE_FILE), (
        "live-and-replay did not record S1/S2; it must pass before backlog-1050 runs"
    )
    with open(STATE_FILE) as f:
        s2 = int(json.load(f)["s2"])

    started = time.time()
    how, expected = write_backlog(
        BACKLOG, deadline=phase_deadline(WRITE_BUDGET_S, CLEANUP_RESERVE_S + MIN_REPLAY_S)
    )
    print(f"backlog: {BACKLOG} files via {how} in {time.time() - started:.1f}s")

    # Count distinct paths from the exact set the writer created: a duplicated
    # frame, a lookalike path, or another tenant's write on a shared deployment
    # must not stand in for a missing backlog file.
    seen, heartbeats, progressed = backlog_progress(expected)

    def drained(_events):
        return len(seen) >= BACKLOG and bool(heartbeats)

    def missing():
        return BACKLOG - len(seen)

    replay_start = time.time()
    rep, outcome = read_sse_until(
        s2,
        drained,
        60.0,
        stall_s=REPLAY_MAX_S,
        behind_fn=missing,
        progress_fn=progressed,
        until=phase_deadline(REPLAY_CEILING_S),
    )
    elapsed = time.time() - replay_start
    reasons = [d.get("reason") for e, d in rep if e == "reset"]
    frames = sum(1 for e, _ in rep if e == "file_changed")
    print(
        f"replay: {len(seen)}/{BACKLOG} distinct files ({frames} frames), "
        f"{len(heartbeats)} heartbeat(s), outcome={outcome}, {elapsed:.1f}s"
    )
    assert "seq_too_old" not in reasons and "server_restart" not in reasons, reasons
    # `done` is what proves the stream also reported itself current with a
    # heartbeat: a pile of events without it is not a finished replay.
    assert outcome == "done" and len(seen) >= BACKLOG, (
        f"expected {BACKLOG} replayed backlog paths followed by a heartbeat, got "
        f"{len(seen)} ({frames} frames, {len(heartbeats)} heartbeat(s)) after "
        f"{elapsed:.0f}s: {_outcome_note(outcome)} (outcome={outcome}, last heartbeat seq="
        f"{heartbeats[-1].get('seq') if heartbeats else None}, resets={reasons})"
    )

elif mode == "cleanup":
    # Runs from the script's EXIT trap, so it also reclaims a failed run. The
    # DELETE is idempotent, so a retry is safe and also finishes whatever a
    # timed-out attempt left behind.
    if not reclaim(CASE_START + CASE_BUDGET_S):
        print(f"cleanup WARNING: {SSE_ROOT} may be left on the target")

print(f"ok: {mode}")
PYEOF

check shell --req 'drive9-sse-initial-sync' --claim 'sse-initial-sync-reset-and-heartbeat' -- python3 "$HELPER" initial-sync
check shell --req 'drive9-sse-live-and-replay' --claim 'sse-live-delivery-and-cursor-replay' -- python3 "$HELPER" live-and-replay
check shell --req 'drive9-sse-backlog-pagination' --claim 'sse-backlog-over-1000-replay' -- python3 "$HELPER" backlog-1050
