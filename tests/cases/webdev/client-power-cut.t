#!/bin/sh
# Power cut: the writer runs until the client is killed, so the crash always
# lands mid-stream and volatile bytes never reach the server. Server-confirmed
# data must survive; an interrupted file may be absent or complete, but it must
# never resurface truncated.
set -eu

mkdir -p data
printf 'power-confirmed\n' > data/confirmed.txt.part
fsync data/confirmed.txt.part
mv data/confirmed.txt.part data/confirmed.txt
drain --mode require-ok --timeout 120s
sample pre-crash

# The writer loops until the mount dies, so the kill lands during an active
# write on every host instead of racing a fixed iteration count.
async --timeout 120s -- sh -c '
  while :; do
    head -c 65536 /dev/zero | tr "\0" P > data/volatile.bin.part || exit 1
    mv data/volatile.bin.part data/volatile.bin || exit 1
  done
'
hold --for 1s
halt client --method kill
await --expect interrupted --timeout 60s

remount --cache fresh
cd "$MOUNT"
sample recovered

printf 'power-confirmed\n' | cmp - data/confirmed.txt

# Both the renamed file and the staged .part are inspected: a partial staged
# file that survived the remount is exactly the truncation this case forbids.
truncated=""
for f in data/volatile.bin data/volatile.bin.part; do
  if [ -e "$f" ]; then
    size=$(d9-stat size "$f")
    if [ "$size" -ne 65536 ]; then
      truncated="${truncated} $f=$size"
    fi
  fi
done
if [ -n "$truncated" ]; then
  echo "volatile-outcome: truncated$truncated"
elif [ -e data/volatile.bin ]; then
  echo "volatile-outcome: complete"
else
  echo "volatile-outcome: absent"
fi

check manifest-contains --this @recovered --against @pre-crash \
    --paths 'data/confirmed.txt' --req 'M5-power-cut-confirmed-survives'
check artifact-contains --artifact script.out \
    --pattern 'volatile-outcome:( |\t)*(complete|absent)' --req 'M5-power-cut-no-truncation'
