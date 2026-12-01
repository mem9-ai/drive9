#!/bin/sh
# Durability matrix (WebDAV): an interrupted upload must never publish partial
# bytes. The WebDAV adapter stages a PUT and commits on close, so a PUT that is
# still in flight when the client dies must leave no object - or an empty one.
#
# The case holds a real PUT in flight at the proxy (blackhole on `/v1/fs`), waits
# for the proxy to record it, then SIGKILLs the bridge. Without that proof a
# davfs2 mount would only have shown local cache growth, since davfs2 uploads
# after close.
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
export PREFIX FILES PROXY_LOG

cleanup() {
    exec 9>&- 2>/dev/null || true
    halt workload >/dev/null 2>&1 || true
    wd_cleanup
}
trap cleanup EXIT INT TERM

wd_mount "$WD_WORK/mount-a.log"
mkdir -p "$FILES"

# 12 MiB is above DefaultPutBufferBytes (8 MiB), so the PUT also exercises the
# spilled staging path rather than only the in-memory one.
fault inflight-put blackhole --pattern 'PUT /v1/fs' --count 1 --hold 120s
arm inflight-put

async --timeout 180s -- dd if=/dev/zero of="$FILES/inflight.bin" bs=1M count=12

# Wait for the proxy to record the PUT it is holding: this is the only proof
# that bytes left the local cache and reached the adapter.
deadline=$(( $(date +%s) + 120 ))
while ! grep -qs '"action":"hold"' "$PROXY_LOG"; do
    if [ "$(date +%s)" -ge "$deadline" ]; then
        echo "no PUT reached the proxy while the file was being written" >&2
        cat "$PROXY_LOG" 2>/dev/null >&2 || true
        exit 1
    fi
    sleep 1
done

wd_kill_client
disarm inflight-put
halt workload
wd_mount "$WD_WORK/mount-b.log"

check shell --req 'webdav-inflight-write-not-published' --claim 'webdav-open-write-never-publishes-partial-bytes' -- sh -c '
    set -eu
    # A definitive 404 is the only acceptable absence; a 5xx or a transport error
    # makes d9-http exit non-zero and fails the check instead of reading as
    # "never published".
    status=$(d9-http --status-only --expect 200,404 --timeout 10s "$SERVER/v1/fs$PREFIX/inflight.bin")
    case "$status" in
        404)
            echo "inflight-outcome: not-published"
            ;;
        200)
            size=$(d9-http --expect 200 --timeout 10s "$SERVER/v1/fs$PREFIX/inflight.bin" | wc -c)
            if [ "$size" -ne 0 ]; then
                echo "inflight-outcome: partial-published size=$size"
                exit 1
            fi
            echo "inflight-outcome: empty-placeholder"
            ;;
        *)
            echo "inflight-outcome: unexpected-status $status"
            exit 1
            ;;
    esac
'

wd_remote_cleanup "$PREFIX/inflight.bin"
