#!/bin/sh
# Exercise backup settings, names, restore events and data integrity before and
# after source deletion. Only the multipart upload needs the CLI. The admin
# API creates the source and both targets with disposable owner credentials.
set -eu

require --req 'drive9-native-credentials' --claim 'tidbcloud-native-credentials-configured' -- sh -c '
    [ -n "${DRIVE9_TIDBCLOUD_PUBLIC_KEY:-}" ] && [ -n "${DRIVE9_TIDBCLOUD_PRIVATE_KEY:-}" ]
'

check shell --req 'drive9-native-lifecycle' --claim 'backup-restore-api-roundtrips-both-shapes-into-created-and-deleted-sources' -- \
    python3 -I "$(dirname "$0")/backup_restore.py" smoke "$SERVER" "$CLI" "$RUN_DIR"
