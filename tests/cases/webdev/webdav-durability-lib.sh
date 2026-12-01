#!/bin/sh
# Shared helpers for the WebDAV durability cases (durability-webdav-*.t).
#
# Both cases own their WebDAV mounts and set no_mount = true in suites.toml, so
# the simulator never mounts FUSE for them. This file is not a case: it only
# provides mount, detach and observation helpers.

# wd_init <case-stem> canonicalises the scratch path and sets WD_WORK / WD_MP.
#
# $RUN_DIR may be reached through a symlink (macOS reports /private/... for
# /tmp), and the kernel mount table records the resolved path, so every
# mount-table comparison below must use the canonical spelling.
wd_init() {
    WD_WORK="$RUN_DIR/$1"
    mkdir -p "$WD_WORK/mount"
    WD_WORK="$(cd "$WD_WORK" && pwd -P)"
    WD_MP="$WD_WORK/mount"
    WD_PID=""
    export WD_WORK WD_MP WD_PID
}

# wd_mount <log>: start the WebDAV bridge in the foreground (so $WD_PID is the
# process that owns the mount) and wait until the mount reports healthy.
wd_mount() {
    log="$1"
    "$CLI" mount --foreground --server "$SERVER" --api-key "$API_KEY" \
        --mode=webdav --profile none ":/" "$WD_MP" >"$log" 2>&1 &
    WD_PID=$!
    deadline=$(( $(date +%s) + 60 ))
    until "$CLI" mount health "$WD_MP" >/dev/null 2>&1; do
        if [ "$(date +%s)" -ge "$deadline" ]; then
            cat "$log" >&2
            return 1
        fi
        sleep 1
    done
}

# wd_bounded <seconds> <cmd...>: run a command with a portable time bound.
# Forced unmount can block on a dead server and not every platform ships
# `timeout`, so the command runs in the background and is killed on expiry.
wd_bounded() {
    seconds="$1"; shift
    "$@" >/dev/null 2>&1 &
    bg=$!
    waited=0
    while kill -0 "$bg" 2>/dev/null; do
        if [ "$waited" -ge "$seconds" ]; then
            kill -9 "$bg" 2>/dev/null || true
            wait "$bg" 2>/dev/null || true
            return 1
        fi
        waited=$((waited + 1))
        sleep 1
    done
    wait "$bg"
}

# wd_umount_once tries one bounded unmount attempt.
wd_umount_once() {
    wd_bounded 10 umount -f "$WD_MP" && return 0
    wd_bounded 10 umount -l "$WD_MP" && return 0
    wd_bounded 10 fusermount3 -uz "$WD_MP" && return 0
    wd_bounded 10 fusermount -uz "$WD_MP" && return 0
    wd_bounded 10 diskutil unmount force "$WD_MP" && return 0
    return 0
}

# wd_detach unmounts and proves the mountpoint is free: rmdir only succeeds once
# no mount is attached (the VFS answers EBUSY otherwise), which is a stronger
# signal than matching the mount table by path.
wd_detach() {
    if command -v pkill >/dev/null 2>&1; then
        pkill -9 -f "mount.davfs.*$WD_MP" 2>/dev/null || true
    fi
    deadline=$(( $(date +%s) + 30 ))
    while :; do
        # Do not probe with `[ -e ]`: after the daemon is killed, stat on a FUSE
        # mountpoint fails with ENOTCONN and the test would read as "absent"
        # before anything is unmounted. rmdir inspects the parent dentry and
        # answers EBUSY for both a live and an ENOTCONN mountpoint.
        mkdir -p "$WD_MP" 2>/dev/null || true
        if rmdir "$WD_MP" 2>/dev/null; then
            mkdir -p "$WD_MP"
            return 0
        fi
        wd_umount_once
        if [ "$(date +%s)" -ge "$deadline" ]; then
            echo "cannot detach $WD_MP" >&2
            return 1
        fi
        sleep 1
    done
}

# wd_kill_bridge stops the bridge the way a crash would, without touching the
# mount. Callers that hold file descriptors on the mount close them between this
# and wd_detach.
wd_kill_bridge() {
    if [ -n "${WD_PID:-}" ]; then
        kill -9 "$WD_PID" 2>/dev/null || true
        wait "$WD_PID" 2>/dev/null || true
        WD_PID=""
    fi
}

# wd_kill_client kills the bridge and detaches the mount it left behind.
wd_kill_client() {
    wd_kill_bridge
    wd_detach
}

# wd_cleanup is the EXIT trap: detach first, and only delete the scratch tree
# once the mountpoint is free. Recursively deleting through a live WebDAV mount
# would remove remote workspace content.
wd_cleanup() {
    wd_kill_client >/dev/null 2>&1 || true
    mkdir -p "$WD_MP" 2>/dev/null || true
    if ! rmdir "$WD_MP" 2>/dev/null; then
        echo "cleanup: $WD_MP is still attached; leaving $WD_WORK in place" >&2
        return 0
    fi
    rm -rf "$WD_WORK" 2>/dev/null || true
}

# wd_wait_remote_content <remote-path> <expected-line> waits until the server
# serves the expected bytes. A 200 alone is not acceptance: davfs2 may publish an
# empty LOCK resource before the body is uploaded.
wd_wait_remote_content() {
    path="$1"; expect="$2"
    body="$WD_WORK/remote$(echo "$path" | tr '/' '_')"
    deadline=$(( $(date +%s) + 120 ))
    while :; do
        if d9-http --expect 200 --timeout 10s -o "$body" "$SERVER/v1/fs$path" >/dev/null 2>&1 \
            && printf '%s\n' "$expect" | cmp -s - "$body"; then
            return 0
        fi
        if [ "$(date +%s)" -ge "$deadline" ]; then
            echo "server never accepted $path with the expected bytes" >&2
            return 1
        fi
        sleep 1
    done
}

# wd_remote_cleanup removes this run's objects from a shared tenant. It is only
# needed when the run reuses an existing tenant; every run uses a unique prefix
# so leftovers can never satisfy another run's oracle.
wd_remote_cleanup() {
    [ "${EXISTING_TENANT:-0}" = 1 ] || return 0
    for path in "$@"; do
        d9-http -X DELETE --expect 200,204,404 --timeout 10s "$SERVER/v1/fs$path" >/dev/null 2>&1 || true
    done
}
