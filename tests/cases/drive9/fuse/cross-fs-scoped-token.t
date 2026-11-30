#!/bin/sh
# drive9/fuse/cross-fs-scoped-token: a scoped token stays inside its zone and
# cannot read another tenant's filesystem.
#
# Requires the scoped-token API (a `[prod-ext]` surface). A server that does not
# serve it reports this case as unsupported before any workload runs, so a core
# server never silently passes a scope test that did nothing.
#
# Setup and assertions share one `check`: a failed provision must not leave
# later checks running against a mount point that was never created.
set -eu

TS="$(date +%s)-$$"
WORK_ROOT="$RUN_DIR/cross-fs-scoped-token"
MP_B="$RUN_DIR/cross-fs-scoped-b"
MP_SCOPED="$RUN_DIR/cross-fs-scoped-mount"
b_state="$WORK_ROOT/tenant-b.json"
LIB="$(cd "$(dirname "$0")" && pwd)/cross-fs-lib.sh"
mkdir -p "$WORK_ROOT"
export TS WORK_ROOT MP_B MP_SCOPED b_state LIB

cleanup() {
    . "$LIB"
    cross_fs_teardown
}
trap cleanup EXIT INT TERM

require --req 'drive9-scoped-token-issuance' --claim 'scoped-token-api-available' -- \
    d9-http --status-only --expect 201 -X POST -H 'Content-Type: application/json' \
    -d '{"ttl_seconds":600,"scopes":[{"prefix":"/probe","ops":["read"]}]}' /v1/tokens

check shell --req 'drive9-cross-fs-scoped-token' --claim 'scoped-token-zone-and-tenant-enforced' -- sh -c '
    set -eu
    . "$LIB"
    cross_fs_provision_b
    b_key=$(cross_fs_b_key)
    zone="/zone-${TS}"

    # The same inside-zone path in both tenants, so the tenant check cannot be
    # explained by a scope denial: the token may read /zone-<ts>/shared.txt and
    # must return tenant A content, not tenant B content.
    mkdir -p "$MOUNT${zone}" "$MP_B${zone}"
    printf "zone-a-%s\n" "$TS" > "$MOUNT${zone}/shared.txt"
    printf "zone-b-%s\n" "$TS" > "$MP_B${zone}/shared.txt"
    cross_fs_wait_remote "$API_KEY" "${zone}/shared.txt"
    cross_fs_wait_remote "$b_key" "${zone}/shared.txt"

    d9-http -X POST -H "Content-Type: application/json" \
        -d "{\"subject\":\"cross-fs-${TS}\",\"ttl_seconds\":600,\"scopes\":[{\"prefix\":\"/zone-${TS}\",\"ops\":[\"read\",\"write\",\"list\"]}]}" \
        /v1/tokens > "$WORK_ROOT/scoped.json"
    scoped=$(python3 -c "import json,sys; print(json.load(open(sys.argv[1]))[\"token\"])" "$WORK_ROOT/scoped.json")
    test -n "$scoped"

    # Inside the zone: allowed, and the read returns tenant A content, not B.
    code=$(d9-http --status-only -X PUT -H "Authorization: Bearer $scoped" -d "inside" "/v1/fs${zone}/inside.txt")
    test "$code" = "200"
    test "$(d9-http -H "Authorization: Bearer $scoped" "/v1/fs${zone}/inside.txt")" = "inside"
    test "$(d9-http -H "Authorization: Bearer $scoped" "/v1/fs${zone}/shared.txt")" = "zone-a-$TS"

    # Outside the zone: refused at authorization, before any existence lookup.
    code=$(d9-http --status-only -X PUT -H "Authorization: Bearer $scoped" -d "outside" "/v1/fs/outside-${TS}.txt")
    test "$code" = "403"
    test ! -e "$MOUNT/outside-${TS}.txt"
    code=$(d9-http --status-only -X GET -H "Authorization: Bearer $scoped" "/v1/fs/outside-${TS}.txt")
    test "$code" = "403"

    # A mount bound to the scoped credential keeps the same boundary.
    mkdir -p "$MP_SCOPED"
    if ! "$CLI" mount --server "$SERVER" --api-key "$scoped" --mode=fuse --profile none \
        --cache-dir "$WORK_ROOT/cache-scoped" ":/" "$MP_SCOPED" > "$WORK_ROOT/mount-scoped.log" 2>&1; then
        # A server that refuses the mount-time probe for a scoped credential is a
        # capability question; anything else is a regression and must fail. Match
        # only the authorization rejection the mount prints for a refused
        # credential (remoteRootValidationError), so a local permission or
        # mountpoint error keeps failing this case instead of skipping it.
        if grep -q "authorization denied" "$WORK_ROOT/mount-scoped.log"; then
            echo "cross-fs: this server refuses a scoped credential at mount time" >&2
            exit 2
        fi
        cat "$WORK_ROOT/mount-scoped.log" >&2
        exit 1
    fi
    deadline=$(( $(date +%s) + 60 ))
    until "$CLI" mount health "$MP_SCOPED" >/dev/null 2>&1; do
        if [ "$(date +%s)" -ge "$deadline" ]; then
            cat "$WORK_ROOT/mount-scoped.log" >&2
            exit 1
        fi
        sleep 1
    done
    printf "mounted-inside\n" > "$MP_SCOPED${zone}/mounted.txt"
    test "$(cat "$MP_SCOPED${zone}/mounted.txt")" = "mounted-inside"
    if printf "mounted-outside\n" > "$MP_SCOPED/mounted-outside-${TS}.txt" 2>/dev/null; then
        echo "scoped mount wrote outside the token zone" >&2
        exit 1
    fi
'
