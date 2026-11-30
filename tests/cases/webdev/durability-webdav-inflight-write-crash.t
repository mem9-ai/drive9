#!/bin/sh
# Durability matrix (WebDAV): an interrupted upload must never publish a
# partial file. The WebDAV adapter stages a PUT and commits it on close, so a
# client that dies with a write still open must leave the server with no file
# (or an empty one) - never a prefix of the payload.
#
# The case first proves the write path is live (the destination exists and has
# grown) before it kills the client, so an early write failure cannot satisfy
# the final oracle by accident.
#
# The FUSE side of the same contract is webdev/upload-cut-and-5xx.
# Hosts without a WebDAV mount helper report this case as unsupported.
set -eu

WORK_ROOT="$RUN_DIR/durability-webdav-inflight-write-crash"
MP="$WORK_ROOT/mount"
CACHE_A="$WORK_ROOT/cache-a"
CACHE_B="$WORK_ROOT/cache-b"
LOG_A="$WORK_ROOT/mount-a.log"
LOG_B="$WORK_ROOT/mount-b.log"
FEED_FIFO="$WORK_ROOT/feed"
FEEDING="$WORK_ROOT/feeding"
mkdir -p "$WORK_ROOT" "$MP"

require --req 'webdav-durability-mount-helper' --claim 'webdav-mount-helper-available' -- sh -c '
    command -v mount.davfs >/dev/null 2>&1 || command -v mount_webdav >/dev/null 2>&1
'

export WORK_ROOT MP CACHE_A CACHE_B LOG_A LOG_B FEED_FIFO FEEDING

cleanup() {
    # Recursive cleanup only once the mount is detached: walking a live WebDAV
    # mount would delete remote workspace content.
    rm -f "$FEEDING" 2>/dev/null || true
    umount -f "$MP" 2>/dev/null || umount -l "$MP" 2>/dev/null \
        || diskutil unmount force "$MP" 2>/dev/null || true
    if mount | grep -qF " on $MP "; then
        echo "cleanup: $MP is still mounted; leaving $WORK_ROOT in place" >&2
        return 0
    fi
    rm -rf "$WORK_ROOT" 2>/dev/null || true
}
trap cleanup EXIT INT TERM

check shell --req 'webdav-inflight-write-not-published' --claim 'webdav-open-write-never-publishes-partial-bytes' -- sh -c '
    set -eu
    mp="$MP"
    pid=""
    feeder=""
    writer=""
    force_unmount() {
        if [ -n "$pid" ]; then kill -9 "$pid" 2>/dev/null || true; fi
        pid=""
        if command -v pkill >/dev/null 2>&1; then
            pkill -9 -f "mount.davfs.*$mp" 2>/dev/null || true
        fi
        deadline=$(( $(date +%s) + 30 ))
        while mount | grep -qF " on $mp "; do
            if command -v timeout >/dev/null 2>&1; then
                timeout 10 umount -f "$mp" 2>/dev/null || timeout 10 umount -l "$mp" 2>/dev/null \
                    || diskutil unmount force "$mp" 2>/dev/null || true
            else
                umount -f "$mp" 2>/dev/null || umount -l "$mp" 2>/dev/null \
                    || diskutil unmount force "$mp" 2>/dev/null || true
            fi
            if [ "$(date +%s)" -ge "$deadline" ]; then
                echo "cannot unmount $mp" >&2
                return 1
            fi
            sleep 1
        done
    }
    cleanup_inner() {
        kill -9 "$feeder" "$writer" 2>/dev/null || true
        rm -f "$FEEDING" 2>/dev/null || true
        force_unmount || true
    }
    trap cleanup_inner EXIT INT TERM
    start_mount() {
        cache="$1"; log="$2"
        # --foreground keeps the WebDAV bridge in this process, so $! is the
        # client we want to kill rather than a launcher that already exited.
        "$CLI" mount --foreground --server "$SERVER" --api-key "$API_KEY" \
            --mode=webdav --profile none --cache-dir "$cache" ":/" "$mp" >"$log" 2>&1 &
        pid=$!
        deadline=$(( $(date +%s) + 60 ))
        until "$CLI" mount health "$mp" >/dev/null 2>&1; do
            if [ "$(date +%s)" -ge "$deadline" ]; then
                cat "$log" >&2
                return 1
            fi
            sleep 1
        done
    }

    start_mount "$CACHE_A" "$LOG_A"

    # Feed the writer slowly (64 KiB every 100 ms) so the client is reliably
    # mid-upload, with the destination file still open, when it dies.
    touch "$FEEDING"
    mkfifo "$FEED_FIFO"
    ( while [ -e "$FEEDING" ]; do head -c 65536 /dev/zero; sleep 0.1; done > "$FEED_FIFO" ) &
    feeder=$!
    dd if="$FEED_FIFO" of="$mp/inflight.bin" bs=64k 2>/dev/null &
    writer=$!

    # Wait for observable progress: a writer that failed or never opened the
    # destination must fail the case instead of vacuously satisfying the oracle.
    deadline=$(( $(date +%s) + 60 ))
    while :; do
        if ! kill -0 "$writer" 2>/dev/null; then
            echo "writer exited before making progress" >&2
            cat "$LOG_A" >&2
            exit 1
        fi
        if [ -s "$mp/inflight.bin" ]; then
            break
        fi
        if [ "$(date +%s)" -ge "$deadline" ]; then
            echo "writer made no progress within 60s" >&2
            cat "$LOG_A" >&2
            exit 1
        fi
        sleep 1
    done

    kill -9 "$pid"
    wait "$pid" 2>/dev/null || true
    pid=""
    rm -f "$FEEDING"
    kill -9 "$feeder" "$writer" 2>/dev/null || true
    wait "$feeder" "$writer" 2>/dev/null || true
    force_unmount

    start_mount "$CACHE_B" "$LOG_B"

    # Distinguish "never published" from "published but unreadable": a failed
    # lookup must fail the case, not read as a clean absence.
    if [ -e "$mp/inflight.bin" ]; then
        size=$(wc -c < "$mp/inflight.bin") || {
            echo "inflight-outcome: lookup-failed" >&2
            exit 1
        }
        if [ "$size" -ne 0 ]; then
            echo "inflight-outcome: partial-published size=$size"
            exit 1
        fi
        echo "inflight-outcome: empty-placeholder"
    else
        echo "inflight-outcome: not-published"
    fi
'
