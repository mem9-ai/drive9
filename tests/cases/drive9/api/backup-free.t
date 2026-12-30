#!/bin/sh
# Opt-in staging case. See the backup prerequisites in drive9-server-api-spec.md.
set -eu

require --req drive9-native-credentials --claim backup-free-configured -- sh -c '
    [ "${DRIVE9_TEST_FREE_BACKUP:-}" = 1 ] &&
    [ -n "${DRIVE9_TIDBCLOUD_PUBLIC_KEY:-}" ] &&
    [ -n "${DRIVE9_TIDBCLOUD_PRIVATE_KEY:-}" ]
'

check shell --req drive9-native-lifecycle --claim free-plan-rejects-backup-creation -- \
    python3 -I "$(dirname "$0")/backup_restore.py" free "$SERVER" "$CLI" "$RUN_DIR"
