#!/bin/sh
# community/xfstests: Upstream Linux xfstests suite against drive9 FUSE.
#
# Designed to run with `no_mount = true` in suites.toml so xfstests controls
# mounting, unmounting, and remounting TEST_DIR (and optional SCRATCH_MNT)
# via `mount -t fuse.drive9` using $CLI, $SERVER, and $API_KEY.
#
# Tunables:
#   XFSTESTS_DIR           Path to xfstests checkout containing ./check
#                          (auto-detects /opt/xfstests, /var/lib/xfstests,
#                          /usr/local/xfstests when unset)
#   XFSTESTS_TESTS         Space-separated test list (e.g. "generic/035 generic/080")
#                          Overrides -E / XFSTESTS_ARGS when set
#   XFSTESTS_ARGS          Extra ./check arguments when XFSTESTS_TESTS is unset
#                          (default: "-g quick")
#   XFSTESTS_EXCLUDE_FILE  Override exclude list (default: community/xfstests.exclude)
#   XFSTESTS_DURABILITY    drive9 mount --durability mode (default: fsync)
#   XFSTESTS_PROFILE       drive9 mount --profile mode (default: none)
#   XFSTESTS_MOUNT_OPTS    Extra flags forwarded to `drive9 mount`
#   SCRATCH_API_KEY        Pre-provisioned scratch tenant API key (optional)
set -eu

CASE_DIR="$(cd "$(dirname "$0")" && pwd)"

require --req 'xfstests-linux' --claim 'linux-host' -- sh -c '[ "$(uname -s)" = "Linux" ]'
require --req 'xfstests-root' --claim 'root-privileges' -- sh -c '[ "$(id -u)" -eq 0 ]'
require --req 'xfstests-installed' --claim 'xfstests-check-installed' -- sh -c '
    for d in "${XFSTESTS_DIR:-}" /opt/xfstests /var/lib/xfstests /usr/local/xfstests; do
        if [ -n "$d" ] && [ -x "$d/check" ]; then
            exit 0
        fi
    done
    exit 1
'
if [ "${FUSE_STRICT_PREREQS:-0}" != "1" ]; then
    require --req 'xfstests-fuse-dev' --claim 'dev-fuse-available' -- sh -c '[ -c /dev/fuse ]'
fi

check shell --req 'community-xfstests' -- bash "$CASE_DIR/xfstests_runner.sh"
