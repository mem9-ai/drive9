#!/bin/sh
# Opt-in staging case. See the backup prerequisites in drive9-server-api-spec.md.
set -eu

require --req drive9-native-credentials --claim backup-limit-configured -- sh -c '
    [ -n "${DRIVE9_TEST_BACKUP_LIMIT:-}" ] &&
    [ -n "${DRIVE9_TIDBCLOUD_PUBLIC_KEY:-}" ] &&
    [ -n "${DRIVE9_TIDBCLOUD_PRIVATE_KEY:-}" ]
'

check shell --req drive9-native-lifecycle --claim per-tenant-backup-limit-enforced -- \
    python3 -I "$(dirname "$0")/backup_restore.py" limit "$SERVER" "$CLI" "$RUN_DIR"
