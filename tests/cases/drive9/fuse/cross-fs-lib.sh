#!/bin/sh
# Shared setup for the cross-filesystem isolation cases.
#
# Each case provisions a second tenant and mounts it next to the tenant the
# engine already mounted, then proves that path state and credentials stay
# apart. Sourced by `check ... -- sh -c` bodies; the caller sets TS, WORK_ROOT,
# MP_B and b_state, and installs cross_fs_teardown as its EXIT trap.

# cross_fs_provision_b: POST /v1/provision, wait for active, mount B on MP_B.
cross_fs_provision_b() {
    rm -f "$b_state"
    # Only a refused request means "not provisionable here" (reported as
    # unsupported). A 2xx that omits api_key/tenant_id is a broken server and
    # must fail the case instead of turning into a skip.
    if ! d9-http -X POST -H "Content-Type: application/json" -d "{}" -o "$b_state" \
        --expect 200,201,202 /v1/provision >/dev/null 2>&1; then
        echo "cross-fs: POST /v1/provision was refused; a second tenant is not provisionable here" >&2
        return 2
    fi
    if ! python3 -c 'import json,sys; d=json.load(open(sys.argv[1])); assert d.get("api_key") and d.get("tenant_id")' "$b_state" 2>/dev/null; then
        echo "cross-fs: POST /v1/provision accepted the request but returned no api_key/tenant_id" >&2
        return 1
    fi
    b_key=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["api_key"])' "$b_state")

    deadline=$(( $(date +%s) + 120 ))
    while [ "$(date +%s)" -lt "$deadline" ]; do
        if d9-http -H "Authorization: Bearer $b_key" /v1/status 2>/dev/null | grep -q '"status": *"active"'; then
            break
        fi
        sleep 2
    done
    d9-http -H "Authorization: Bearer $b_key" /v1/status 2>/dev/null | grep -q '"status": *"active"'

    mkdir -p "$MP_B"
    "$CLI" mount --server "$SERVER" --api-key "$b_key" --mode=fuse --profile none \
        --cache-dir "$WORK_ROOT/cache-b" ":/" "$MP_B" > "$WORK_ROOT/mount-b.log" 2>&1
    deadline=$(( $(date +%s) + 60 ))
    until "$CLI" mount health "$MP_B" >/dev/null 2>&1; do
        if [ "$(date +%s)" -ge "$deadline" ]; then
            cat "$WORK_ROOT/mount-b.log" >&2
            return 1
        fi
        sleep 1
    done
}

cross_fs_b_key() {
    python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["api_key"])' "$b_state"
}

# cross_fs_teardown: unmount everything and drop tenant B.
cross_fs_teardown() {
    status=$?
    "$CLI" umount --timeout 30s "$RUN_DIR/cross-fs-webdav" >/dev/null 2>&1 || true
    if [ -n "${MP_SCOPED:-}" ]; then
        "$CLI" umount --timeout 30s "$MP_SCOPED" >/dev/null 2>&1 || true
    fi
    "$CLI" umount --timeout 30s "${MP_B:-$RUN_DIR/cross-fs-b}" >/dev/null 2>&1 || true
    if [ -f "${b_state:-}" ]; then
        b_key=$(cross_fs_b_key 2>/dev/null || true)
        if [ -n "$b_key" ]; then
            d9-http -X DELETE -H "Authorization: Bearer $b_key" /v1/tenant >/dev/null 2>&1 || true
        fi
    fi
    return $status
}

# cross_fs_wait_remote <api-key> <path>: wait until an owner read succeeds, so a
# cross-tenant absence check runs after the write is visible on the server
# instead of passing while the write is still sitting in the client's write-back
# staging.
cross_fs_wait_remote() {
    key="$1"
    path="$2"
    deadline=$(( $(date +%s) + 30 ))
    while [ "$(date +%s)" -lt "$deadline" ]; do
        code=$(d9-http --status-only -H "Authorization: Bearer $key" "/v1/fs${path}")
        if [ "$code" = "200" ]; then
            return 0
        fi
        sleep 1
    done
    echo "cross-fs: $path never became readable through the server" >&2
    return 1
}

# cross_fs_wait_remote_content <api-key> <path> <expected>: wait until an owner
# read through the server returns the expected bytes. A mount read can be
# answered by the client's write-back stage or read cache, so a content
# assertion only proves server state when it is made this way.
cross_fs_wait_remote_content() {
    key="$1"
    path="$2"
    expected="$3"
    deadline=$(( $(date +%s) + 30 ))
    while [ "$(date +%s)" -lt "$deadline" ]; do
        if [ "$(d9-http -H "Authorization: Bearer $key" "/v1/fs${path}" 2>/dev/null)" = "$expected" ]; then
            return 0
        fi
        sleep 1
    done
    echo "cross-fs: $path never returned the expected content through the server" >&2
    return 1
}
