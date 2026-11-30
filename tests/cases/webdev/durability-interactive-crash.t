#!/bin/sh
# Durability matrix (interactive): fsync makes data durable in the local
# journal, the remote commit is asynchronous. This case therefore drains the
# fsynced file before the kill so the server-backed assertion has its documented
# precondition. A closed-but-unfsynced file may be lost, but if it resurfaces it
# must be complete.
set -eu

mkdir -p data
printf 'interactive-confirmed\n' > data/confirmed.txt.part
fsync data/confirmed.txt.part
mv data/confirmed.txt.part data/confirmed.txt
printf 'interactive-unsynced\n' > data/unsynced.txt
# Interactive commit is asynchronous: drain to prove the server holds it.
drain --mode require-ok --timeout 120s
sample pre-crash

halt client

remount --cache fresh
cd "$MOUNT"
sample recovered

printf 'interactive-confirmed\n' | cmp - data/confirmed.txt
if [ -e data/unsynced.txt ]; then
  if printf 'interactive-unsynced\n' | cmp -s - data/unsynced.txt; then
    echo "unsynced-outcome: survived"
  else
    echo "unsynced-outcome: truncated"
  fi
else
  echo "unsynced-outcome: lost"
fi

check manifest-contains --this @recovered --against @pre-crash \
    --paths 'data/confirmed.txt' --req 'M1-interactive-fsynced-survives'
check artifact-contains --artifact script.out \
    --pattern 'unsynced-outcome:( |\t)*(survived|lost)' --req 'M1-interactive-loss-recorded'
