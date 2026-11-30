#!/bin/sh
# Durability matrix (interactive): fsync makes data durable in the local
# journal, the remote commit is asynchronous. The drain runs before the
# unconfirmed write, so it makes only the fsynced control server-confirmed; the
# file written afterwards is covered by no drain and may be lost, but if it
# resurfaces it must be complete.
set -eu

mkdir -p data
printf 'interactive-confirmed\n' > data/confirmed.txt.part
fsync data/confirmed.txt.part
mv data/confirmed.txt.part data/confirmed.txt
# Interactive commit is asynchronous: drain so the fsynced control is
# server-confirmed before the crash.
drain --mode require-ok --timeout 120s
printf 'interactive-unsynced\n' > data/unsynced.txt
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
