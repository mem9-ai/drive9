#!/bin/sh
# Opt-in staging case. See the backup prerequisites in drive9-server-api-spec.md.
set -eu

require --req drive9-native-credentials --claim backup-project-configured -- sh -c '
    [ -n "${DRIVE9_TEST_BACKUP_JWT_TOKEN:-}" ] &&
    [ -n "${DRIVE9_TEST_BACKUP_ORG:-}" ] &&
    [ -n "${DRIVE9_TEST_SOURCE_PROJECT:-}" ] &&
    [ -n "${DRIVE9_TEST_TARGET_PROJECT:-}" ]
'

check shell --req drive9-native-lifecycle --claim restore-across-projects-respects-visibility -- \
    python3 -I "$(dirname "$0")/backup_restore.py" project "$SERVER" "$CLI" "$RUN_DIR"
