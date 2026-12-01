#!/bin/sh
# Durability matrix (WebDAV): an interrupted upload must never publish partial
# bytes. The WebDAV adapter stages a PUT and commits on close, so a commit that
# is still in flight when the client dies must leave no object - or an empty one.
#
# The case seeds the destination first, then overwrites it with 12 MiB (above
# DefaultPutBufferBytes, so spilled staging is exercised) and holds the commit
# request. Above that threshold the adapter does not send PUT /v1/fs at all: it
# spills parts to disk and commits with POST /v2/uploads/{id}/complete, so the
# fault matches the completion POST instead of a data-plane PUT. Seeding stays
# relevant because a create instead of an overwrite could otherwise be the
# request under test. The case waits for the proxy to record this run's held
# completion before it SIGKILLs the bridge - without that proof a davfs2 mount
# would only have shown local cache growth, since davfs2 uploads after close.
#
# The FUSE side of the same contract is webdev/upload-cut-and-5xx.
# This case owns its WebDAV mount (no_mount = true) and reports unsupported on
# hosts without a WebDAV mount helper.
set -eu

. "$(cd "$(dirname "$0")" && pwd)/webdav-durability-lib.sh"

require --req 'webdav-durability-mount-helper' --claim 'webdav-mount-helper-available' -- sh -c '
    command -v mount.davfs >/dev/null 2>&1 || command -v mount_webdav >/dev/null 2>&1
'

wd_init durability-webdav-inflight-write-crash
PREFIX="/webdav-inflight-$(date +%s)-$$"
FILES="$WD_MP$PREFIX"
PROXY_LOG="$RUN_DIR/injector/proxy.jsonl"
SEED="webdav-inflight-seed"
export PREFIX FILES PROXY_LOG SEED

# The injector serialises records with serde_json's default (BTreeMap) map, so
# fields are emitted in sorted order rather than the order they were written.
# Filter the log line by line instead of assuming field adjacency.
held_commit_recorded() {
    grep -s '"action":"hold"' "$PROXY_LOG" \
        | grep -s '"fault":"inflight-put"' \
        | grep -qs '/uploads/.*/complete'
}

cleanup() {
    halt workload >/dev/null 2>&1 || true
    if [ -n "${PREFIX:-}" ]; then
        wd_remote_cleanup "$PREFIX/inflight.bin" "$PREFIX" || true
    fi
    wd_cleanup
}
trap cleanup EXIT INT TERM

wd_mount "$WD_WORK/mount-a.log"
mkdir -p "$FILES"

# Seed the destination so the overwrite below is a real payload commit, not a create.
printf "%s\n" "$SEED" > "$FILES/inflight.bin"
wd_wait_remote_content "$PREFIX/inflight.bin" "$SEED"

# 12 MiB exceeds DefaultPutBufferBytes, so the adapter commits through the
# multipart endpoint; hold the completion POST, not a data-plane PUT.
fault inflight-put blackhole --pattern 'POST /*/uploads/*/complete' --count 1 --hold 120s
arm inflight-put

# fsync so davfs2 does not sit on its post-close upload debounce timer.
async --timeout 180s -- sh -c 'dd if=/dev/zero of="$FILES/inflight.bin" bs=1M count=12 && fsync "$FILES/inflight.bin"'

# Wait for this run's held commit: the fault name and the path must appear on
# the same proxy record, so a stale or unrelated "hold" entry cannot satisfy it.
deadline=$(( $(date +%s) + 120 ))
while ! held_commit_recorded; do
    if [ "$(date +%s)" -ge "$deadline" ]; then
        echo "no upload commit reached the proxy while the file was being written" >&2
        cat "$PROXY_LOG" 2>/dev/null >&2 || true
        exit 1
    fi
    sleep 1
done

wd_kill_bridge
disarm inflight-put
halt workload
wd_detach
wd_mount "$WD_WORK/mount-b.log"

check shell --req 'webdav-inflight-write-not-published' --claim 'webdav-open-write-never-publishes-partial-bytes' -- sh -c '
    set -eu
    # The fresh mount must serve a listing of the prefix; a broken bridge fails
    # here (assignment aborts on EIO) instead of falling through to the
    # server-side oracle, which would then pass for the wrong reason.
    entries=$(ls -1A "$FILES")
    echo "mount-listing: $entries"
    # A definitive 404 is the only acceptable absence; a 5xx or a transport error
    # makes d9-http exit non-zero and fails the check instead of reading as
    # "never published".
    status=$(d9-http --status-only --expect 200,404 --timeout 10s "$SERVER/v1/fs$PREFIX/inflight.bin")
    case "$status" in
        404)
            echo "inflight-outcome: not-published"
            ;;
        200)
            body="$WD_WORK/inflight-body"
            seed="$WD_WORK/inflight-seed"
            printf "%s\n" "$SEED" > "$seed"
            d9-http --expect 200 --timeout 10s -o "$body" "$SERVER/v1/fs$PREFIX/inflight.bin"
            size=$(wc -c < "$body")
            if [ "$size" -eq 0 ]; then
                echo "inflight-outcome: empty-placeholder"
            elif cmp -s "$body" "$seed"; then
                # The held commit never completed, so the seeded object is intact.
                echo "inflight-outcome: seed-intact"
            else
                echo "inflight-outcome: partial-published size=$size"
                exit 1
            fi
            ;;
        *)
            echo "inflight-outcome: unexpected-status $status"
            exit 1
            ;;
    esac
'
