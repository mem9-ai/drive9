#!/bin/sh
# juicefs/bench: canonical JuiceFS benchmark (`juicefs bench`, with a faithful
# 6-phase built-in fallback when the `juicefs` binary is absent) against $MOUNT.
# Emits structured metrics to `$RUN_DIR/juicefs-bench.json`.
#
# Tunables:
#   JUICEFS_BIN          JuiceFS executable name/path (default: juicefs)
#   JUICEFS_REQUIRE_BIN  Set to 1 to skip as unsupported if JUICEFS_BIN is missing (default: 0)
#   BENCH_THREADS        Parallel workers, maps to `-p` (default: 4)
#   BIG_FILE_SIZE_MB     Big file size per thread in MiB, maps to `--big-file-size` (default: 128)
#   SMALL_FILE_SIZE_KB   Small file size in KiB, maps to `--small-file-size` (default: 128)
#   SMALL_FILE_COUNT     Small files per thread, maps to `--small-file-count` (default: 100)
#   BLOCK_SIZE_MB        I/O block size in MiB, maps to `--block-size` (default: 1)
set -eu

CASE_DIR="$(cd "$(dirname "$0")" && pwd)"

JUICEFS_BIN=${JUICEFS_BIN:-juicefs}
JUICEFS_REQUIRE_BIN=${JUICEFS_REQUIRE_BIN:-0}
BENCH_THREADS=${BENCH_THREADS:-4}
BIG_FILE_SIZE_MB=${BIG_FILE_SIZE_MB:-128}
SMALL_FILE_SIZE_KB=${SMALL_FILE_SIZE_KB:-128}
SMALL_FILE_COUNT=${SMALL_FILE_COUNT:-100}
BLOCK_SIZE_MB=${BLOCK_SIZE_MB:-1}
OUT_JSON="$RUN_DIR/juicefs-bench.json"

if [ "$JUICEFS_REQUIRE_BIN" = "1" ]; then
    require --req 'juicefs-bench-bin' -- command -v "$JUICEFS_BIN"
fi
require --req 'juicefs-bench-python' -- command -v python3

export JUICEFS_REQUIRE_BIN
check shell --req 'juicefs-bench-run' -- \
    python3 "$CASE_DIR/bench_runner.py" \
    "$MOUNT" \
    --output "$OUT_JSON" \
    --juicefs-bin "$JUICEFS_BIN" \
    --threads "$BENCH_THREADS" \
    --big-file-size "$BIG_FILE_SIZE_MB" \
    --small-file-size "$SMALL_FILE_SIZE_KB" \
    --small-file-count "$SMALL_FILE_COUNT" \
    --block-size "$BLOCK_SIZE_MB"

cat <<'PY' > "$RUN_DIR/verify_juicefs_bench.py"
import json
import math
import sys

out_path, require_bin = sys.argv[1], sys.argv[2]
expected_big_mb = int(sys.argv[3])
expected_small_cnt = int(sys.argv[4])
expected_small_kb = int(sys.argv[5])
with open(out_path, "r", encoding="utf-8") as fh:
    data = json.load(fh)

if not isinstance(data, dict):
    raise SystemExit(f"expected JSON object, got {type(data).__name__}")

mode = data.get("mode")
if mode not in ("juicefs", "builtin"):
    raise SystemExit(f"unexpected mode: {mode!r}")
if require_bin == "1" and mode != "juicefs":
    raise SystemExit(f"JUICEFS_REQUIRE_BIN=1 but runner reported mode={mode!r}")

baseline_group = data.get("baseline_group")
expected_group = "juicefs-native" if mode == "juicefs" else "python-fallback"
if baseline_group != expected_group:
    raise SystemExit(
        f"unexpected baseline_group={baseline_group!r} for mode={mode!r}, want {expected_group!r}"
    )

cfg = data.get("config")
if not isinstance(cfg, dict) or not cfg.get("work_dir_name"):
    raise SystemExit(f"config.work_dir_name missing: {cfg!r}")


def assert_pos(val, label):
    if (
        isinstance(val, bool)
        or not isinstance(val, (int, float))
        or not math.isfinite(val)
        or val <= 0
    ):
        raise SystemExit(f"metric {label} must be finite and > 0, got {val!r}")


def assert_nonneg(val, label):
    if (
        isinstance(val, bool)
        or not isinstance(val, (int, float))
        or not math.isfinite(val)
        or val < 0
    ):
        raise SystemExit(f"metric {label} must be finite and >= 0, got {val!r}")


assert_pos(data.get("elapsed_s"), "elapsed_s")

results = data.get("results")
if not isinstance(results, dict):
    raise SystemExit(f"results must be an object, got {type(results).__name__}")

if expected_big_mb <= 0 and expected_small_cnt <= 0:
    raise SystemExit("invalid benchmark configuration: both big and small workloads disabled")

if expected_big_mb > 0:
    for phase in ("write_big", "read_big"):
        row = results.get(phase)
        if not isinstance(row, dict):
            raise SystemExit(f"missing results.{phase}")
        assert_pos(row.get("throughput_mib_s"), f"{phase}.throughput_mib_s")
        assert_nonneg(row.get("avg_latency_ms"), f"{phase}.avg_latency_ms")

if expected_small_cnt > 0:
    for phase in ("write_small", "read_small"):
        row = results.get(phase)
        if not isinstance(row, dict):
            raise SystemExit(f"missing results.{phase}")
        assert_pos(row.get("files_per_s"), f"{phase}.files_per_s")
        if expected_small_kb > 0:
            assert_pos(row.get("throughput_mib_s"), f"{phase}.throughput_mib_s")
        assert_nonneg(row.get("avg_latency_ms"), f"{phase}.avg_latency_ms")

    stat_row = results.get("stat_small")
    if not isinstance(stat_row, dict):
        raise SystemExit("missing results.stat_small")
    assert_pos(stat_row.get("files_per_s"), "stat_small.files_per_s")
    assert_nonneg(stat_row.get("avg_latency_ms"), "stat_small.avg_latency_ms")
PY

check shell --req 'juicefs-bench-metrics' -- \
    python3 "$RUN_DIR/verify_juicefs_bench.py" "$OUT_JSON" "$JUICEFS_REQUIRE_BIN" \
    "$BIG_FILE_SIZE_MB" "$SMALL_FILE_COUNT" "$SMALL_FILE_SIZE_KB"

check shell --req 'juicefs-bench-clean' -- \
    python3 -c 'import json, os, sys
mount, out = sys.argv[1], sys.argv[2]
with open(out, "r", encoding="utf-8") as fh:
    work_dir = json.load(fh)["config"]["work_dir_name"]
path = os.path.join(mount, work_dir)
if os.path.lexists(path):
    raise SystemExit(f"leftover benchmark work_dir: {path}")
' "$MOUNT" "$OUT_JSON"

drain --mode require-ok --timeout 300s
check sync-ok --req 'juicefs-bench-sync'
