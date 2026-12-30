#!/usr/bin/env python3
"""Dual-mode JuiceFS benchmark runner for tests/cases/juicefs/bench.t.

Mode A (`juicefs` binary present):
    Invokes `<juicefs_bin> bench <bench_dir> -p <threads> --big-file-size <mb>
    --small-file-size <kb> --small-file-count <count> --block-size <mb>`,
    streams stdout/stderr, parses the official JuiceFS benchmark summary table,
    and writes structured JSON.

Mode B (built-in fallback when `juicefs` binary is absent and not required):
    Executes a faithful 6-phase Python implementation matching upstream
    `juicefs bench` semantics (`write_big`, `read_big`, `write_small`,
    `read_small`, `stat_small`, `delete_all`), prints a JuiceFS-style summary
    table, and writes structured JSON using the same schema.
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import math
import os
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any, Callable, Dict, List, Optional, Tuple, Union

MIB = 1024 * 1024
KIB = 1024

ANSI_RE = re.compile(r"\x1b(?:\[[0-9;?]*[ -/]*[@-~]|\][^\x07]*(?:\x07|\x1b\\))")
THROUGHPUT_RE = re.compile(
    r"^\s*([0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?)\s*([A-Za-z]+/s)\b"
)
RATE_RE = re.compile(
    r"^\s*([0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?)\s*(files?/s|ops?/s|/s)\b",
    re.IGNORECASE,
)
LATENCY_RE = re.compile(
    r"^\s*([0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?)\s*"
    r"(ns|us|µs|μs|ms|s|m|min)(?:/[A-Za-z]+)?\b"
)
NUMBER_UNIT_RE = re.compile(
    r"^\s*([0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?)\s*(.*)$"
)

ITEM_TO_KEY = {
    "write big file": "write_big",
    "read big file": "read_big",
    "write small file": "write_small",
    "read small file": "read_small",
    "stat file": "stat_small",
    "fuse operation": "fuse_operation",
    "delete small file": "delete_all",
    "delete file": "delete_all",
    "delete all": "delete_all",
}


def strip_ansi(text: str) -> str:
    return ANSI_RE.sub("", text)


def fmt_metric(val: float) -> float:
    """Round floats to 6 decimal places without collapsing tiny positive values to 0."""
    if val <= 0:
        return 0.0
    rounded = round(val, 6)
    return rounded if rounded > 0 else float(val)


def parse_throughput_mib_s(text: str) -> Optional[float]:
    m = THROUGHPUT_RE.match(text.strip())
    if not m:
        return None
    val = float(m.group(1))
    unit = m.group(2).lower()
    factors = {
        "b/s": 1.0 / MIB,
        "kib/s": 1.0 / 1024.0,
        "kb/s": 1.0 / 1024.0,
        "k/s": 1.0 / 1024.0,
        "mib/s": 1.0,
        "mb/s": 1.0,
        "m/s": 1.0,
        "gib/s": 1024.0,
        "gb/s": 1024.0,
        "g/s": 1024.0,
        "tib/s": float(MIB),
        "tb/s": float(MIB),
        "t/s": float(MIB),
    }
    factor = factors.get(unit)
    if factor is None:
        return None
    return val * factor


def parse_rate_per_s(text: str) -> Optional[float]:
    m = RATE_RE.match(text.strip())
    if not m:
        return None
    return float(m.group(1))


def parse_latency_ms(text: str) -> Optional[float]:
    m = LATENCY_RE.match(text.strip())
    if not m:
        return None
    val = float(m.group(1))
    unit = m.group(2)
    factors = {
        "ns": 1e-6,
        "us": 1e-3,
        "µs": 1e-3,
        "μs": 1e-3,
        "ms": 1.0,
        "s": 1000.0,
        "m": 60_000.0,
        "min": 60_000.0,
    }
    factor = factors.get(unit)
    if factor is None:
        return None
    return val * factor


def parse_juicefs_output(
    lines: List[str],
    *,
    big_file_size_mb: int,
    small_file_size_kb: int,
    small_file_count: int,
    block_size_mb: int,
) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    """Parse JuiceFS benchmark table rows into the canonical results dict."""
    results: Dict[str, Any] = {}
    extra_rows: Dict[str, Any] = {}

    blocks_per_file = (
        math.ceil(big_file_size_mb / block_size_mb)
        if big_file_size_mb > 0 and block_size_mb > 0
        else 0
    )

    for raw_line in lines:
        line = strip_ansi(raw_line).strip()
        if not line.startswith("|") or not line.endswith("|"):
            continue
        cells = [c.strip() for c in line.strip("|").split("|")]
        if len(cells) < 3:
            continue
        item, val_str, cost_str = cells[0], cells[1], cells[2]
        norm = re.sub(r"\s+", " ", item).lower()
        if norm in ("item", ""):
            continue

        key = ITEM_TO_KEY.get(norm)
        if key is None:
            extra_rows[item] = {"raw_value": val_str, "raw_cost": cost_str}
            continue

        if key in ("write_big", "read_big"):
            mib_s = parse_throughput_mib_s(val_str)
            file_lat_ms = parse_latency_ms(cost_str)
            if mib_s is None or file_lat_ms is None:
                raise RuntimeError(
                    f"failed to parse {item!r} row: value={val_str!r}, cost={cost_str!r}"
                )
            block_lat_ms = (
                file_lat_ms / blocks_per_file if blocks_per_file > 0 else file_lat_ms
            )
            results[key] = {
                "throughput_mib_s": fmt_metric(mib_s),
                "avg_latency_ms": fmt_metric(block_lat_ms),
                "avg_block_latency_ms": fmt_metric(block_lat_ms),
                "avg_file_latency_ms": fmt_metric(file_lat_ms),
                "raw_value": val_str,
                "raw_cost": cost_str,
            }
        elif key in ("write_small", "read_small"):
            files_s = parse_rate_per_s(val_str)
            file_lat_ms = parse_latency_ms(cost_str)
            if files_s is None or file_lat_ms is None:
                raise RuntimeError(
                    f"failed to parse {item!r} row: value={val_str!r}, cost={cost_str!r}"
                )
            block_kb = block_size_mb * 1024
            effective_small_kb = small_file_size_kb
            if effective_small_kb > 0 and block_kb > 0 and effective_small_kb > block_kb:
                # Match upstream JuiceFS cmd/bench.go: small files larger than
                # one block are rounded up to whole blocks.
                effective_small_kb = math.ceil(effective_small_kb / block_kb) * block_kb
            mib_s = (files_s * effective_small_kb / 1024.0) if effective_small_kb > 0 else 0.0
            results[key] = {
                "files_per_s": fmt_metric(files_s),
                "throughput_mib_s": fmt_metric(mib_s),
                "avg_latency_ms": fmt_metric(file_lat_ms),
                "avg_file_latency_ms": fmt_metric(file_lat_ms),
                "raw_value": val_str,
                "raw_cost": cost_str,
            }
        elif key in ("stat_small", "delete_all"):
            files_s = parse_rate_per_s(val_str)
            lat_ms = parse_latency_ms(cost_str)
            if files_s is None or lat_ms is None:
                raise RuntimeError(
                    f"failed to parse {item!r} row: value={val_str!r}, cost={cost_str!r}"
                )
            results[key] = {
                "files_per_s": fmt_metric(files_s),
                "avg_latency_ms": fmt_metric(lat_ms),
                "raw_value": val_str,
                "raw_cost": cost_str,
            }
        elif key == "fuse_operation":
            entry: Dict[str, Any] = {
                "raw_value": val_str,
                "raw_cost": cost_str,
            }
            m = NUMBER_UNIT_RE.match(val_str)
            if m:
                entry["value"] = fmt_metric(float(m.group(1)))
                entry["unit"] = m.group(2).strip()
            lat_ms = parse_latency_ms(cost_str)
            if lat_ms is not None:
                entry["avg_latency_ms"] = fmt_metric(lat_ms)
            results[key] = entry

    missing: List[str] = []
    if big_file_size_mb > 0:
        for k in ("write_big", "read_big"):
            if k not in results:
                missing.append(k)
    if small_file_count > 0:
        for k in ("write_small", "read_small", "stat_small"):
            if k not in results:
                missing.append(k)
    if missing:
        raise RuntimeError(
            f"juicefs bench output missing expected table rows: {', '.join(missing)}"
        )

    return results, extra_rows


def run_juicefs_binary(
    resolved_bin: str,
    target_dir: str,
    *,
    threads: int,
    big_file_size_mb: int,
    small_file_size_kb: int,
    small_file_count: int,
    block_size_mb: int,
) -> Dict[str, Any]:
    bench_dir = tempfile.mkdtemp(prefix="juicefs-bench-", dir=target_dir)
    work_dir_name = os.path.basename(bench_dir)
    cmd = [
        resolved_bin,
        "bench",
        bench_dir,
        "-p",
        str(threads),
        "--big-file-size",
        str(big_file_size_mb),
        "--small-file-size",
        str(small_file_size_kb),
        "--small-file-count",
        str(small_file_count),
        "--block-size",
        str(block_size_mb),
    ]
    print(f"[juicefs-bench] mode=juicefs cmd={' '.join(cmd)}", flush=True)

    captured: List[str] = []
    t0 = time.perf_counter()
    try:
        proc = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            errors="replace",
            bufsize=1,
        )
        assert proc.stdout is not None
        for line in proc.stdout:
            sys.stdout.write(line)
            sys.stdout.flush()
            captured.append(line)
        rc = proc.wait()
        if rc != 0:
            raise RuntimeError(f"juicefs bench failed with exit code {rc}")
    finally:
        if os.path.exists(bench_dir):
            shutil.rmtree(bench_dir)

    elapsed_s = max(time.perf_counter() - t0, 1e-9)
    results, extra_rows = parse_juicefs_output(
        captured,
        big_file_size_mb=big_file_size_mb,
        small_file_size_kb=small_file_size_kb,
        small_file_count=small_file_count,
        block_size_mb=block_size_mb,
    )
    report: Dict[str, Any] = {
        "mode": "juicefs",
        "baseline_group": "juicefs-native",
        "binary": resolved_bin,
        "config": {
            "target_dir": target_dir,
            "work_dir_name": work_dir_name,
            "threads": threads,
            "big_file_size_mb": big_file_size_mb,
            "small_file_size_kb": small_file_size_kb,
            "small_file_count": small_file_count,
            "block_size_mb": block_size_mb,
        },
        "results": results,
        "elapsed_s": fmt_metric(elapsed_s),
    }
    if extra_rows:
        report["extra_rows"] = extra_rows
    return report


def _big_header(tid: int, total_bytes: int) -> bytes:
    return f"JFSB-HDR-{tid:04d}-{total_bytes:016x}".encode("ascii")


def _big_footer(tid: int, total_bytes: int) -> bytes:
    return f"JFSB-FTR-{tid:04d}-{total_bytes:016x}".encode("ascii")


def _write_all(fd: int, buf: Union[bytes, bytearray]) -> int:
    view = memoryview(buf)
    total = len(view)
    offset = 0
    while offset < total:
        n = os.write(fd, view[offset:])
        if n <= 0:
            raise OSError("short write returned 0 bytes")
        offset += n
    return offset


def _read_exact_or_eof(fd: int, size: int) -> bytes:
    chunks: List[bytes] = []
    remaining = size
    while remaining > 0:
        data = os.read(fd, remaining)
        if not data:
            break
        chunks.append(data)
        remaining -= len(data)
    if not chunks:
        return b""
    if len(chunks) == 1:
        return chunks[0]
    return b"".join(chunks)


def _run_parallel(threads: int, worker_fn: Callable[[int, threading.Barrier], Any]) -> Tuple[List[Any], float]:
    start_ts = [0.0]

    def mark_start() -> None:
        start_ts[0] = time.perf_counter()

    barrier = threading.Barrier(threads, action=mark_start)
    with ThreadPoolExecutor(max_workers=threads) as pool:
        futures = [pool.submit(worker_fn, tid, barrier) for tid in range(threads)]
        outcomes = [f.result() for f in futures]
    elapsed = max(time.perf_counter() - start_ts[0], 1e-9)
    return outcomes, elapsed


def _format_table(rows: List[Tuple[str, str, str]]) -> str:
    headers = ("ITEM", "VALUE", "COST")
    col_widths = [
        max(len(headers[i]), *(len(r[i]) for r in rows)) for i in range(3)
    ]
    border = "+" + "+".join("-" * (w + 2) for w in col_widths) + "+"
    lines = [
        border,
        "| "
        + " | ".join(headers[i].center(col_widths[i]) for i in range(3))
        + " |",
        border,
    ]
    for row in rows:
        lines.append(
            "| "
            + " | ".join(row[i].ljust(col_widths[i]) for i in range(3))
            + " |"
        )
    lines.append(border)
    return "\n".join(lines)


def run_builtin_benchmark(
    target_dir: str,
    *,
    threads: int,
    big_file_size_mb: int,
    small_file_size_kb: int,
    small_file_count: int,
    block_size_mb: int,
) -> Dict[str, Any]:
    bench_dir = tempfile.mkdtemp(prefix="juicefs-bench-", dir=target_dir)
    work_dir_name = os.path.basename(bench_dir)

    big_size_bytes = big_file_size_mb * MIB
    block_size_bytes = block_size_mb * MIB
    small_size_bytes = small_file_size_kb * KIB

    print(
        f"[juicefs-bench] mode=builtin target={bench_dir} "
        f"threads={threads} big={big_file_size_mb}MiB block={block_size_mb}MiB "
        f"small={small_file_size_kb}KiB x {small_file_count}/thread",
        flush=True,
    )

    base_big_block = (
        os.urandom(min(block_size_bytes, big_size_bytes))
        if big_size_bytes > 0
        else b""
    )
    small_payload = os.urandom(small_size_bytes) if small_file_count > 0 else b""

    results: Dict[str, Any] = {}
    table_rows: List[Tuple[str, str, str]] = []
    overall_t0 = time.perf_counter()

    try:
        # Phase 1: write_big
        if big_size_bytes > 0:
            num_blocks = math.ceil(big_size_bytes / block_size_bytes)
            last_chunk_len = big_size_bytes - (num_blocks - 1) * block_size_bytes
            write_plans = []
            for tid in range(threads):
                hdr = _big_header(tid, big_size_bytes)
                ftr = _big_footer(tid, big_size_bytes)
                if num_blocks == 1:
                    first_buf = bytearray(base_big_block[:big_size_bytes])
                    first_buf[: len(hdr)] = hdr
                    first_buf[-len(ftr) :] = ftr
                    last_buf = first_buf
                else:
                    first_buf = bytearray(base_big_block[:block_size_bytes])
                    first_buf[: len(hdr)] = hdr
                    last_buf = bytearray(base_big_block[:last_chunk_len])
                    last_buf[-len(ftr) :] = ftr
                big_path = os.path.join(bench_dir, f"bigfile.{tid}.bin")
                write_plans.append((big_path, first_buf, last_buf))

            def _write_big_worker(tid: int, barrier: threading.Barrier) -> Tuple[int, int, float, float]:
                big_path, first_buf, last_buf = write_plans[tid]
                barrier.wait(timeout=60)
                t_file_0 = time.perf_counter()
                written_total = 0
                block_io_s = 0.0
                fd = os.open(big_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
                try:
                    for bidx in range(num_blocks):
                        if bidx == 0:
                            buf: Union[bytes, bytearray] = first_buf
                        elif bidx == num_blocks - 1:
                            buf = last_buf
                        else:
                            buf = base_big_block
                        tb0 = time.perf_counter()
                        written_total += _write_all(fd, buf)
                        block_io_s += time.perf_counter() - tb0
                    os.fsync(fd)
                finally:
                    os.close(fd)
                if written_total != big_size_bytes:
                    raise RuntimeError(
                        f"write_big byte count mismatch on {big_path}: "
                        f"wrote {written_total}, expected {big_size_bytes}"
                    )
                file_s = max(time.perf_counter() - t_file_0, 1e-9)
                return written_total, num_blocks, file_s, max(block_io_s, 1e-9)

            outcomes, phase_elapsed = _run_parallel(threads, _write_big_worker)
            total_bytes = sum(o[0] for o in outcomes)
            total_blocks = sum(o[1] for o in outcomes)
            total_file_s = sum(o[2] for o in outcomes)
            total_block_io_s = sum(o[3] for o in outcomes)

            mib_s = (total_bytes / MIB) / phase_elapsed
            avg_block_ms = (total_file_s / total_blocks) * 1000.0
            avg_write_io_ms = (total_block_io_s / total_blocks) * 1000.0
            avg_file_ms = (total_file_s / threads) * 1000.0

            results["write_big"] = {
                "throughput_mib_s": fmt_metric(mib_s),
                "avg_latency_ms": fmt_metric(avg_block_ms),
                "avg_block_latency_ms": fmt_metric(avg_block_ms),
                "avg_write_block_io_ms": fmt_metric(avg_write_io_ms),
                "avg_file_latency_ms": fmt_metric(avg_file_ms),
                "total_bytes": total_bytes,
                "total_blocks": total_blocks,
                "files": threads,
                "elapsed_s": fmt_metric(phase_elapsed),
            }
            table_rows.append(
                (
                    "Write big file",
                    f"{mib_s:.2f} MiB/s",
                    f"{avg_block_ms:.2f} ms/block",
                )
            )

            # Phase 2: read_big
            read_plans = [
                (
                    os.path.join(bench_dir, f"bigfile.{tid}.bin"),
                    _big_header(tid, big_size_bytes),
                    _big_footer(tid, big_size_bytes),
                )
                for tid in range(threads)
            ]

            def _read_big_worker(tid: int, barrier: threading.Barrier) -> Tuple[int, int, float, float]:
                big_path, expected_hdr, expected_ftr = read_plans[tid]
                hdr_len = len(expected_hdr)
                ftr_len = len(expected_ftr)
                barrier.wait(timeout=60)
                t_file_0 = time.perf_counter()
                total_read = 0
                blocks_read = 0
                block_io_s = 0.0
                hdr_buf = bytearray()
                tail_buf = bytearray()

                fd = os.open(big_path, os.O_RDONLY)
                try:
                    while total_read < big_size_bytes:
                        want = min(block_size_bytes, big_size_bytes - total_read)
                        tb0 = time.perf_counter()
                        chunk = _read_exact_or_eof(fd, want)
                        block_io_s += time.perf_counter() - tb0
                        if not chunk:
                            break
                        blocks_read += 1
                        total_read += len(chunk)
                        if len(hdr_buf) < hdr_len:
                            need = hdr_len - len(hdr_buf)
                            hdr_buf.extend(chunk[:need])
                        if len(chunk) >= ftr_len:
                            tail_buf = bytearray(chunk[-ftr_len:])
                        else:
                            tail_buf.extend(chunk)
                            if len(tail_buf) > ftr_len:
                                del tail_buf[:-ftr_len]
                    extra = os.read(fd, 1)
                    if extra:
                        raise RuntimeError(
                            f"read_big found trailing bytes beyond {big_size_bytes} in {big_path}"
                        )
                finally:
                    os.close(fd)

                if total_read != big_size_bytes:
                    raise RuntimeError(
                        f"read_big byte count mismatch on {big_path}: "
                        f"read {total_read}, expected {big_size_bytes}"
                    )
                if bytes(hdr_buf) != expected_hdr:
                    raise RuntimeError(
                        f"read_big header mismatch on {big_path}: "
                        f"got {bytes(hdr_buf)!r}, expected {expected_hdr!r}"
                    )
                if bytes(tail_buf) != expected_ftr:
                    raise RuntimeError(
                        f"read_big footer mismatch on {big_path}: "
                        f"got {bytes(tail_buf)!r}, expected {expected_ftr!r}"
                    )
                file_s = max(time.perf_counter() - t_file_0, 1e-9)
                return total_read, blocks_read, file_s, max(block_io_s, 1e-9)

            outcomes, phase_elapsed = _run_parallel(threads, _read_big_worker)
            total_bytes = sum(o[0] for o in outcomes)
            total_blocks = sum(o[1] for o in outcomes)
            total_file_s = sum(o[2] for o in outcomes)
            total_block_io_s = sum(o[3] for o in outcomes)

            mib_s = (total_bytes / MIB) / phase_elapsed
            avg_block_ms = (total_file_s / total_blocks) * 1000.0
            avg_read_io_ms = (total_block_io_s / total_blocks) * 1000.0
            avg_file_ms = (total_file_s / threads) * 1000.0

            results["read_big"] = {
                "throughput_mib_s": fmt_metric(mib_s),
                "avg_latency_ms": fmt_metric(avg_block_ms),
                "avg_block_latency_ms": fmt_metric(avg_block_ms),
                "avg_read_block_io_ms": fmt_metric(avg_read_io_ms),
                "avg_file_latency_ms": fmt_metric(avg_file_ms),
                "total_bytes": total_bytes,
                "total_blocks": total_blocks,
                "files": threads,
                "elapsed_s": fmt_metric(phase_elapsed),
            }
            table_rows.append(
                (
                    "Read big file",
                    f"{mib_s:.2f} MiB/s",
                    f"{avg_block_ms:.2f} ms/block",
                )
            )

        # Phase 3, 4, 5: write_small, read_small, stat_small
        if small_file_count > 0:
            small_dirs = []
            for tid in range(threads):
                sdir = os.path.join(bench_dir, f"smallfiles.{tid}")
                os.makedirs(sdir, exist_ok=True)
                small_dirs.append(sdir)

            # Phase 3: write_small
            def _write_small_worker(tid: int, barrier: threading.Barrier) -> Tuple[int, int, float]:
                sdir = small_dirs[tid]
                barrier.wait(timeout=60)
                lat_sum = 0.0
                for idx in range(small_file_count):
                    fpath = os.path.join(sdir, f"f.{idx}.bin")
                    t0 = time.perf_counter()
                    fd = os.open(fpath, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
                    try:
                        written = _write_all(fd, small_payload)
                    finally:
                        os.close(fd)
                    lat_sum += time.perf_counter() - t0
                    if written != small_size_bytes:
                        raise RuntimeError(
                            f"write_small byte count mismatch on {fpath}: "
                            f"wrote {written}, expected {small_size_bytes}"
                        )
                return small_file_count, small_file_count * small_size_bytes, max(lat_sum, 1e-9)

            outcomes, phase_elapsed = _run_parallel(threads, _write_small_worker)
            total_files = sum(o[0] for o in outcomes)
            total_bytes = sum(o[1] for o in outcomes)
            total_lat_s = sum(o[2] for o in outcomes)

            files_s = total_files / phase_elapsed
            mib_s = (total_bytes / MIB) / phase_elapsed
            avg_file_ms = (total_lat_s / total_files) * 1000.0

            results["write_small"] = {
                "files_per_s": fmt_metric(files_s),
                "throughput_mib_s": fmt_metric(mib_s),
                "avg_latency_ms": fmt_metric(avg_file_ms),
                "avg_file_latency_ms": fmt_metric(avg_file_ms),
                "total_files": total_files,
                "total_bytes": total_bytes,
                "elapsed_s": fmt_metric(phase_elapsed),
            }
            table_rows.append(
                (
                    "Write small file",
                    f"{files_s:.1f} files/s ({mib_s:.2f} MiB/s)",
                    f"{avg_file_ms:.2f} ms/file",
                )
            )

            # Phase 4: read_small
            read_buf_size = max(small_size_bytes, 65536)

            def _read_small_worker(tid: int, barrier: threading.Barrier) -> Tuple[int, int, float]:
                sdir = small_dirs[tid]
                barrier.wait(timeout=60)
                lat_sum = 0.0
                for idx in range(small_file_count):
                    fpath = os.path.join(sdir, f"f.{idx}.bin")
                    t0 = time.perf_counter()
                    total_read = 0
                    fd = os.open(fpath, os.O_RDONLY)
                    try:
                        while True:
                            chunk = os.read(fd, read_buf_size)
                            if not chunk:
                                break
                            total_read += len(chunk)
                    finally:
                        os.close(fd)
                    lat_sum += time.perf_counter() - t0
                    if total_read != small_size_bytes:
                        raise RuntimeError(
                            f"read_small byte count mismatch on {fpath}: "
                            f"read {total_read}, expected {small_size_bytes}"
                        )
                return small_file_count, small_file_count * small_size_bytes, max(lat_sum, 1e-9)

            outcomes, phase_elapsed = _run_parallel(threads, _read_small_worker)
            total_files = sum(o[0] for o in outcomes)
            total_bytes = sum(o[1] for o in outcomes)
            total_lat_s = sum(o[2] for o in outcomes)

            files_s = total_files / phase_elapsed
            mib_s = (total_bytes / MIB) / phase_elapsed
            avg_file_ms = (total_lat_s / total_files) * 1000.0

            results["read_small"] = {
                "files_per_s": fmt_metric(files_s),
                "throughput_mib_s": fmt_metric(mib_s),
                "avg_latency_ms": fmt_metric(avg_file_ms),
                "avg_file_latency_ms": fmt_metric(avg_file_ms),
                "total_files": total_files,
                "total_bytes": total_bytes,
                "elapsed_s": fmt_metric(phase_elapsed),
            }
            table_rows.append(
                (
                    "Read small file",
                    f"{files_s:.1f} files/s ({mib_s:.2f} MiB/s)",
                    f"{avg_file_ms:.2f} ms/file",
                )
            )

            # Phase 5: stat_small
            def _stat_small_worker(tid: int, barrier: threading.Barrier) -> Tuple[int, float]:
                sdir = small_dirs[tid]
                barrier.wait(timeout=60)
                lat_sum = 0.0
                for idx in range(small_file_count):
                    fpath = os.path.join(sdir, f"f.{idx}.bin")
                    t0 = time.perf_counter()
                    st = os.stat(fpath)
                    lat_sum += time.perf_counter() - t0
                    if st.st_size != small_size_bytes:
                        raise RuntimeError(
                            f"stat_small size mismatch on {fpath}: "
                            f"got {st.st_size}, expected {small_size_bytes}"
                        )
                return small_file_count, max(lat_sum, 1e-9)

            outcomes, phase_elapsed = _run_parallel(threads, _stat_small_worker)
            total_files = sum(o[0] for o in outcomes)
            total_lat_s = sum(o[1] for o in outcomes)

            files_s = total_files / phase_elapsed
            avg_stat_ms = (total_lat_s / total_files) * 1000.0

            results["stat_small"] = {
                "files_per_s": fmt_metric(files_s),
                "avg_latency_ms": fmt_metric(avg_stat_ms),
                "total_files": total_files,
                "elapsed_s": fmt_metric(phase_elapsed),
            }
            table_rows.append(
                (
                    "Stat file",
                    f"{files_s:.1f} files/s",
                    f"{avg_stat_ms:.2f} ms/file",
                )
            )

        # Phase 6: delete_all (cleanup)
        def _delete_worker(tid: int, barrier: threading.Barrier) -> Tuple[int, float]:
            barrier.wait(timeout=60)
            unlinked = 0
            lat_sum = 0.0
            if small_file_count > 0:
                sdir = os.path.join(bench_dir, f"smallfiles.{tid}")
                for idx in range(small_file_count):
                    fpath = os.path.join(sdir, f"f.{idx}.bin")
                    t0 = time.perf_counter()
                    os.unlink(fpath)
                    lat_sum += time.perf_counter() - t0
                    unlinked += 1
                os.rmdir(sdir)
            if big_size_bytes > 0:
                bpath = os.path.join(bench_dir, f"bigfile.{tid}.bin")
                t0 = time.perf_counter()
                os.unlink(bpath)
                lat_sum += time.perf_counter() - t0
                unlinked += 1
            return unlinked, max(lat_sum, 1e-9)

        outcomes, phase_elapsed = _run_parallel(threads, _delete_worker)
        os.rmdir(bench_dir)

        total_unlinked = sum(o[0] for o in outcomes)
        total_lat_s = sum(o[1] for o in outcomes)
        if total_unlinked > 0:
            files_s = total_unlinked / phase_elapsed
            avg_del_ms = (total_lat_s / total_unlinked) * 1000.0
            results["delete_all"] = {
                "files_per_s": fmt_metric(files_s),
                "avg_latency_ms": fmt_metric(avg_del_ms),
                "total_files": total_unlinked,
                "elapsed_s": fmt_metric(phase_elapsed),
            }
            table_rows.append(
                (
                    "Delete all",
                    f"{files_s:.1f} files/s",
                    f"{avg_del_ms:.2f} ms/file",
                )
            )
    finally:
        if os.path.exists(bench_dir):
            shutil.rmtree(bench_dir)

    elapsed_s = max(time.perf_counter() - overall_t0, 1e-9)
    print(
        f"Benchmark finished! BlockSize: {block_size_mb} MiB, "
        f"BigFileSize: {big_file_size_mb} MiB, SmallFileSize: {small_file_size_kb} KiB, "
        f"SmallFileCount: {small_file_count}, NumThreads: {threads}",
        flush=True,
    )
    if table_rows:
        print(_format_table(table_rows), flush=True)

    return {
        "mode": "builtin",
        "baseline_group": "python-fallback",
        "config": {
            "target_dir": target_dir,
            "work_dir_name": work_dir_name,
            "threads": threads,
            "big_file_size_mb": big_file_size_mb,
            "small_file_size_kb": small_file_size_kb,
            "small_file_count": small_file_count,
            "block_size_mb": block_size_mb,
        },
        "results": results,
        "elapsed_s": fmt_metric(elapsed_s),
    }


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Run JuiceFS benchmark (native `juicefs bench` or built-in fallback)."
    )
    p.add_argument(
        "target",
        nargs="?",
        help="Target mount/directory under which benchmark files are created and cleaned up.",
    )
    p.add_argument(
        "--target",
        dest="target_opt",
        help="Alternative flag form of target directory.",
    )
    p.add_argument(
        "--output",
        "--json-out",
        dest="output",
        help="Path to write structured JSON benchmark report.",
    )
    p.add_argument(
        "--juicefs-bin",
        default=os.environ.get("JUICEFS_BIN", "juicefs"),
        help="Path or name of juicefs binary (default: $JUICEFS_BIN or 'juicefs').",
    )
    p.add_argument(
        "--require-bin",
        action="store_true",
        default=os.environ.get("JUICEFS_REQUIRE_BIN", "0") == "1",
        help="Fail instead of falling back to built-in runner if juicefs binary is missing.",
    )
    p.add_argument(
        "--force-builtin",
        action="store_true",
        help="Force built-in 6-phase Python runner even when juicefs binary is installed.",
    )
    p.add_argument(
        "-p",
        "--threads",
        type=int,
        default=4,
        help="Number of concurrent worker threads (default: 4).",
    )
    p.add_argument(
        "--big-file-size",
        type=int,
        default=128,
        help="Size of each big file per thread in MiB (default: 128).",
    )
    p.add_argument(
        "--small-file-size",
        type=int,
        default=128,
        help="Size of each small file in KiB (default: 128).",
    )
    p.add_argument(
        "--small-file-count",
        type=int,
        default=100,
        help="Number of small files per thread (default: 100).",
    )
    p.add_argument(
        "--block-size",
        type=int,
        default=1,
        help="I/O block size in MiB for big file phases (default: 1).",
    )
    return p


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    target_dir = args.target or args.target_opt
    if not target_dir:
        parser.error("target directory is required")
    target_dir = os.path.abspath(target_dir)
    if not os.path.isdir(target_dir):
        print(f"error: target directory does not exist: {target_dir}", file=sys.stderr)
        return 1

    if args.threads < 1:
        parser.error("--threads must be >= 1")
    if args.block_size < 1:
        parser.error("--block-size must be >= 1")
    if args.big_file_size < 0:
        parser.error("--big-file-size must be >= 0")
    if args.small_file_size < 0:
        parser.error("--small-file-size must be >= 0")
    if args.small_file_count < 0:
        parser.error("--small-file-count must be >= 0")
    if args.small_file_count > 0 and args.small_file_size == 0:
        parser.error("--small-file-size must be > 0 when --small-file-count > 0")
    if args.big_file_size == 0 and args.small_file_count == 0:
        parser.error("at least one of --big-file-size or --small-file-count must be > 0")

    resolved_bin = None if args.force_builtin else shutil.which(args.juicefs_bin)
    if resolved_bin is None and args.require_bin:
        print(
            f"error: required juicefs binary not found: {args.juicefs_bin}",
            file=sys.stderr,
        )
        return 1

    if resolved_bin is not None:
        report = run_juicefs_binary(
            resolved_bin,
            target_dir,
            threads=args.threads,
            big_file_size_mb=args.big_file_size,
            small_file_size_kb=args.small_file_size,
            small_file_count=args.small_file_count,
            block_size_mb=args.block_size,
        )
    else:
        report = run_builtin_benchmark(
            target_dir,
            threads=args.threads,
            big_file_size_mb=args.big_file_size,
            small_file_size_kb=args.small_file_size,
            small_file_count=args.small_file_count,
            block_size_mb=args.block_size,
        )

    if args.output:
        out_dir = os.path.dirname(os.path.abspath(args.output))
        if out_dir:
            os.makedirs(out_dir, exist_ok=True)
        with open(args.output, "w", encoding="utf-8") as fh:
            json.dump(report, fh, indent=2)
            fh.write("\n")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
