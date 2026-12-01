#!/bin/sh
# Durability matrix (WebDAV): files the server has accepted must survive an
# abrupt client stop, and a file that was still open at the crash may be lost -
# but if it survives with bytes, they must be complete.
#
# The FUSE counterparts live in durability-{interactive,close-sync,write-sync}-crash.
# This case owns its WebDAV mount (no_mount = true) and reports unsupported on
# hosts without a WebDAV mount helper.
set -eu

. "$(cd "$(dirname "$0")" && pwd)/webdav-durability-lib.sh"

require --req 'webdav-durability-mount-helper' --claim 'webdav-mount-helper-available' -- sh -c '
    command -v mount.davfs >/dev/null 2>&1 || command -v mount_webdav >/dev/null 2>&1
'

wd_init durability-webdav-close-crash
PREFIX="/webdav-close-$(date +%s)-$$"
FILES="$WD_MP$PREFIX"
export PREFIX FILES

cleanup() {
    # Group the redirection: `exec 9>&- 2>/dev/null` would apply the stderr
    # redirection to this shell for the rest of the run and hide later
    # diagnostics. The close itself still runs in this shell, so fd 9 stays
    # closed in the parent.
    { exec 9>&-; } 2>/dev/null || true
    # Fixtures are removed on every exit path, not only on success, so a reused
    # tenant never keeps this run's objects.
    if [ -n "${PREFIX:-}" ]; then
        wd_remote_cleanup "$PREFIX/closed-a.txt" "$PREFIX/closed-b.txt" "$PREFIX/open.txt" "$PREFIX" || true
    fi
    wd_cleanup
}
trap cleanup EXIT INT TERM

wd_mount "$WD_WORK/mount-a.log"
mkdir -p "$FILES"

# Close is the WebDAV commit point; both files must reach the server.
printf "webdav-closed-a\n" > "$FILES/closed-a.txt"
printf "webdav-closed-b\n" > "$FILES/closed-b.txt"
# One file deliberately left open across the crash.
exec 9>"$FILES/open.txt"
printf "webdav-open\n" >&9
fsync "$FILES/open.txt"

# davfs2 debounces uploads after close, so wait for server-visible bytes rather
# than assuming close is enough.
wd_wait_remote_content "$PREFIX/closed-a.txt" webdav-closed-a
wd_wait_remote_content "$PREFIX/closed-b.txt" webdav-closed-b

# Crash first, so open.txt is genuinely open at the crash; then close the
# descriptor and only afterwards unmount (an open descriptor must not block the
# detach).
wd_kill_bridge
{ exec 9>&-; } 2>/dev/null || true
wd_detach

# A fresh mount proves the content comes from the server, not local state; the
# bridge picks a new ephemeral port and URL nonce on every mount.
wd_mount "$WD_WORK/mount-b.log"

check shell --req 'webdav-accepted-data-survives-crash' --claim 'webdav-server-accepted-file-survives-client-crash' -- sh -c '
    set -eu
    printf "webdav-closed-a\n" | cmp - "$FILES/closed-a.txt"
    printf "webdav-closed-b\n" | cmp - "$FILES/closed-b.txt"
    # Capture the listing first: a pipeline would hide `ls` failing with EIO,
    # because the shell reports the status of grep. A standalone assignment
    # aborts the check on a broken mount, so absence stays a real ENOENT.
    entries=$(ls -1A "$FILES")
    if printf "%s\n" "$entries" | grep -qx open.txt; then
        size=$(wc -c < "$FILES/open.txt")
        if [ "$size" -eq 0 ]; then
            echo "open-outcome: empty"
        else
            printf "webdav-open\n" | cmp - "$FILES/open.txt"
            echo "open-outcome: survived"
        fi
    else
        echo "open-outcome: lost"
    fi
'

