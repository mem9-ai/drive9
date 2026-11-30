#!/bin/sh
# Durability matrix (WebDAV): data the server has accepted must survive an
# abrupt client stop, and a file that was still open at the crash may be lost -
# but if it resurfaces it must be complete, never truncated.
#
# WebDAV differs from the FUSE modes: the adapter stages a PUT and commits on
# close, while davfs2 may additionally debounce uploads after close. The case
# therefore waits until the server reports the closed files before it kills the
# client, so the assertion is about server-accepted data, not about davfs2's
# upload timer.
#
# The FUSE counterparts live in durability-{interactive,close-sync,write-sync}-crash.
# Hosts without a WebDAV mount helper report this case as unsupported.
set -eu

WORK_ROOT="$RUN_DIR/durability-webdav-close-crash"
MP="$WORK_ROOT/mount"
CACHE_A="$WORK_ROOT/cache-a"
CACHE_B="$WORK_ROOT/cache-b"
LOG_A="$WORK_ROOT/mount-a.log"
LOG_B="$WORK_ROOT/mount-b.log"
mkdir -p "$WORK_ROOT" "$MP"

require --req 'webdav-durability-mount-helper' --claim 'webdav-mount-helper-available' -- sh -c '
    command -v mount.davfs >/dev/null 2>&1 || command -v mount_webdav >/dev/null 2>&1
'

export WORK_ROOT MP CACHE_A CACHE_B LOG_A LOG_B

cleanup() {
    # Never leak a mount into the next case. Recursive cleanup is only safe once
    # the mount is detached: walking a live WebDAV mount would delete remote
    # workspace content.
    umount -f "$MP" 2>/dev/null || umount -l "$MP" 2>/dev/null \
        || diskutil unmount force "$MP" 2>/dev/null || true
    if mount | grep -qF " on $MP "; then
        echo "cleanup: $MP is still mounted; leaving $WORK_ROOT in place" >&2
        return 0
    fi
    rm -rf "$WORK_ROOT" 2>/dev/null || true
}
trap cleanup EXIT INT TERM

check shell --req 'webdav-accepted-data-survives-crash' --claim 'webdav-server-accepted-file-survives-client-crash' -- sh -c '
    set -eu
    mp="$MP"
    pid=""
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
    trap "force_unmount || true" EXIT INT TERM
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
    wait_remote_content() {
        # A 200 alone is not acceptance: davfs2 locking can publish an empty
        # LOCK resource before the body is uploaded, so compare the bytes.
        path="$1"; expect="$2"
        body="$WORK_ROOT/remote$(echo "$path" | tr "/" "_")"
        deadline=$(( $(date +%s) + 120 ))
        while :; do
            if d9-http --expect 200 --timeout 10s -o "$body" \
                -H "Authorization: Bearer $API_KEY" "$SERVER/v1/fs$path" >/dev/null 2>&1; then
                if printf "%s\n" "$expect" | cmp -s - "$body"; then
                    return 0
                fi
            fi
            if [ "$(date +%s)" -ge "$deadline" ]; then
                echo "server never accepted $path with expected content" >&2
                return 1
            fi
            sleep 1
        done
    }

    start_mount "$CACHE_A" "$LOG_A"

    # Close is the WebDAV commit point; both files must reach the server.
    printf "webdav-closed-a\n" > "$mp/closed-a.txt"
    printf "webdav-closed-b\n" > "$mp/closed-b.txt"
    # One file deliberately left open across the crash; WebDAV may lose it, and
    # that outcome is recorded rather than asserted away.
    exec 9>"$mp/open.txt"
    printf "webdav-open\n" >&9
    fsync "$mp/open.txt"

    wait_remote_content "/closed-a.txt" "webdav-closed-a"
    wait_remote_content "/closed-b.txt" "webdav-closed-b"

    # Abrupt client stop: no drain, no unmount, no chance to flush.
    kill -9 "$pid"
    wait "$pid" 2>/dev/null || true
    pid=""
    force_unmount
    exec 9>&-

    # A brand-new cache proves the content came from the server, not local state.
    start_mount "$CACHE_B" "$LOG_B"

    printf "webdav-closed-a\n" | cmp - "$mp/closed-a.txt"
    printf "webdav-closed-b\n" | cmp - "$mp/closed-b.txt"
    # davfs2 may commit an empty placeholder for an open file (lock/create), so
    # an empty survivor is a legitimate outcome; a non-empty one must be whole.
    if [ -e "$mp/open.txt" ]; then
        open_size=$(wc -c < "$mp/open.txt")
        if [ "$open_size" -eq 0 ]; then
            echo "open-outcome: empty"
        else
            printf "webdav-open\n" | cmp - "$mp/open.txt"
            echo "open-outcome: survived"
        fi
    else
        echo "open-outcome: lost"
    fi
'
