#!/bin/sh
# drive9/cli/backup-restore-cli: `[prod-ext]` per-tenant logical backup and restore through the CLI
# (`--no-mount`).
# Requires `DRIVE9_TIDBCLOUD_PUBLIC_KEY` / `DRIVE9_TIDBCLOUD_PRIVATE_KEY`: a restore needs a real
# second tenant, so the case provisions the target and discards it again.
#
# The round trip covers both storage shapes on purpose: the small file is DB-inline (the archive
# pins no objects), and the large file is object-backed (the archive pins one, and the restore
# copies it into the target's own prefix). A restore that copied rows but not bytes passes the
# small check and fails the large one. The raw-HTTP admin API has its own case
# (`api/backup-restore-api.t`); this one is the CLI surface.
set -eu

export CLI="$CLI"

# Unique names: the suite can run against an existing tenant, and overwriting a file
# that tenant already had would make the case destroy data it did not create.
RUN_TAG="$$-$(date +%s)"
SMALL_NAME="backup-small-$RUN_TAG.txt"
LARGE_NAME="backup-large-$RUN_TAG.bin"
TARGET_JSON="$RUN_DIR/backup-target.json"
BACKUP_JSON="$RUN_DIR/backup.json"
export RUN_TAG SMALL_NAME LARGE_NAME

admin() {
    "$CLI" admin "$@" \
        --server "$SERVER" \
        --tidbcloud-public-key "$DRIVE9_TIDBCLOUD_PUBLIC_KEY" \
        --tidbcloud-private-key "$DRIVE9_TIDBCLOUD_PRIVATE_KEY"
}

# The check body runs in its own shell and the suite kills the process group at the case
# deadline, so this trap is best effort: the target is created as late as possible (after
# the backup) and deleted as soon as the bytes are verified, which bounds what a hard
# kill can leave behind.
cleanup() {
    if [ -f "$TARGET_JSON" ]; then
        tid=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1])).get("tenant_id",""))' "$TARGET_JSON" 2>/dev/null || true)
        if [ -n "$tid" ]; then
            admin tenant delete --tenant-id "$tid" >/dev/null 2>&1 || true
        fi
    fi
    if [ -f "$BACKUP_JSON" ]; then
        bid=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1])).get("backup_id",""))' "$BACKUP_JSON" 2>/dev/null || true)
        if [ -n "$bid" ]; then
            admin tenant backup delete --tenant-id "$TENANT" --backup-id "$bid" >/dev/null 2>&1 || true
        fi
    fi
    # The files only exist once the case created its home directory; remove them from a
    # reused tenant even when the case failed halfway through.
    if [ -d "$RUN_DIR/backup-home" ]; then
        for name in "$SMALL_NAME" "$LARGE_NAME"; do
            env HOME="$RUN_DIR/backup-home" DRIVE9_SERVER="$SERVER" DRIVE9_API_KEY="$API_KEY" \
                "$CLI" fs rm ":/$name" >/dev/null 2>&1 || true
        done
    fi
}
trap cleanup EXIT INT TERM

require --req 'drive9-native-credentials' --claim 'tidbcloud-native-credentials-configured' -- sh -c '
    [ -n "${DRIVE9_TIDBCLOUD_PUBLIC_KEY:-}" ] && [ -n "${DRIVE9_TIDBCLOUD_PRIVATE_KEY:-}" ]
'

check shell --req 'drive9-native-lifecycle' --claim 'cli-backup-then-restore-round-trips-small-and-object-backed-files' -- sh -c '
    set -eu

    admin() {
        "$CLI" admin "$@" \
            --server "$SERVER" \
            --tidbcloud-public-key "$DRIVE9_TIDBCLOUD_PUBLIC_KEY" \
            --tidbcloud-private-key "$DRIVE9_TIDBCLOUD_PRIVATE_KEY"
    }

    HOME_DIR="$RUN_DIR/backup-home"
    SMALL="$RUN_DIR/backup-small.txt"
    LARGE="$RUN_DIR/backup-large.bin"
    mkdir -p "$HOME_DIR"

    # The ambient tenant is the source: writing there costs no extra provisioning.
    printf "backup-small-%s\n" "$TENANT" > "$SMALL"
    head -c 1200000 /dev/urandom > "$LARGE"
    env HOME="$HOME_DIR" DRIVE9_SERVER="$SERVER" DRIVE9_API_KEY="$API_KEY" \
        "$CLI" fs cp "$SMALL" ":/$SMALL_NAME" >/dev/null
    env HOME="$HOME_DIR" DRIVE9_SERVER="$SERVER" DRIVE9_API_KEY="$API_KEY" \
        "$CLI" fs cp "$LARGE" ":/$LARGE_NAME" >/dev/null

    # The large upload must be object-backed, or this case silently tests the inline path
    # twice. Inline content reports db9, so anything else is a real object layout.
    layout=$(env HOME="$HOME_DIR" DRIVE9_SERVER="$SERVER" DRIVE9_API_KEY="$API_KEY" \
        "$CLI" fs stat -o json ":/$LARGE_NAME" | python3 -c "import json,sys; print(json.load(sys.stdin)[\"storage_type\"])")
    case "$layout" in
        db9|inline) echo "large file landed inline ($layout)"; exit 1 ;;
    esac

    # Backup first, and wait for the archive rather than polling by hand. The budget is
    # 6m here, 6m for target activation and 12m for the restore: well inside the case
    # timeout in suites.toml.
    admin tenant backup create --tenant-id "$TENANT" --wait --timeout 6m --json > "$RUN_DIR/backup.json"
    python3 - "$RUN_DIR/backup.json" <<"PY"
import json, sys
d = json.load(open(sys.argv[1]))
assert d["status"] in ("ready", "materialized"), d
assert d["row_count"] > 0, d
assert d["object_count"] >= 1, d
assert d["expires_at"], d
PY

    # Only now provision the empty target, so a failure before the restore leaves nothing.
    admin tenant create --json > "$RUN_DIR/backup-target.json"
    tgt_id=$(python3 -c "import json,sys; print(json.load(open(sys.argv[1]))[\"tenant_id\"])" "$RUN_DIR/backup-target.json")
    tgt_key=$(python3 -c "import json,sys; print(json.load(open(sys.argv[1]))[\"api_key\"])" "$RUN_DIR/backup-target.json")
    deadline=$(( $(date +%s) + 360 ))
    active=0
    while [ "$(date +%s)" -lt "$deadline" ]; do
        st=$(d9-http -H "Authorization: Bearer $tgt_key" "$SERVER/v1/status" 2>/dev/null || true)
        if python3 -c "import json,sys; sys.exit(0 if json.loads(sys.argv[1] or \"{}\").get(\"status\")==\"active\" else 1)" "$st" 2>/dev/null; then
            active=1
            break
        fi
        sleep 5
    done
    test "$active" = "1"

    bid=$(python3 -c "import json,sys; print(json.load(open(sys.argv[1]))[\"backup_id\"])" "$RUN_DIR/backup.json")
    admin tenant backup restore --tenant-id "$TENANT" --backup-id "$bid" \
        --target-tenant-id "$tgt_id" --wait --timeout 12m --json > "$RUN_DIR/backup-restore.json"
    python3 - "$RUN_DIR/backup-restore.json" <<"PY"
import json, sys
d = json.load(open(sys.argv[1]))
assert d["status"] == "ready", d
PY

    # Both shapes have to come back byte for byte.
    env HOME="$HOME_DIR" DRIVE9_SERVER="$SERVER" DRIVE9_API_KEY="$tgt_key" \
        "$CLI" fs cat ":/$SMALL_NAME" > "$RUN_DIR/restored-small.txt"
    cmp "$SMALL" "$RUN_DIR/restored-small.txt"
    env HOME="$HOME_DIR" DRIVE9_SERVER="$SERVER" DRIVE9_API_KEY="$tgt_key" \
        "$CLI" fs cp ":/$LARGE_NAME" "$RUN_DIR/restored-large.bin" >/dev/null
    cmp "$LARGE" "$RUN_DIR/restored-large.bin"

    # The restore leaves the target usable, not fenced.
    status=$(d9-http -H "Authorization: Bearer $tgt_key" "$SERVER/v1/status" | python3 -c "import json,sys; print(json.load(sys.stdin).get(\"status\"))")
    test "$status" = "active"

    # The bytes are verified, so the target is no longer needed: delete it now rather
    # than leaving it to the trap. The archive is deleted through the CLI on the happy
    # path too, so a broken delete subcommand cannot hide behind the trap.
    admin tenant delete --tenant-id "$tgt_id" >/dev/null
    rm -f "$RUN_DIR/backup-target.json"
    admin tenant backup delete --tenant-id "$TENANT" --backup-id "$bid" >/dev/null
    rm -f "$RUN_DIR/backup.json"
'
