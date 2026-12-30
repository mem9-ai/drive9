#!/usr/bin/env python3
"""Measure fresh Linux FUSE processes against an existing test tenant.

Set DRIVE9_SERVER and DRIVE9_API_KEY. Run from a local filesystem, for example
    python3 scripts/bench-mount.py --bin ./bin/drive9 --file sentinel.txt --durability=fsync -n 50
Use a dedicated test tenant without concurrent writers. Each sample uses a
fresh home and mountpoint. Report cumulative milliseconds since CLI launch
and the sync mode selected by each worker. Pin fsync for latency comparisons
or use auto to check the network-dependent policy.
"""

import argparse
from collections import Counter
import math
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time


def selected_mode(home):
    logs = home / "cache" / "drive9" / "mount-logs"
    modes = [line.removeprefix("drive9: sync mode: ").strip()
             for log in logs.glob("mount-*.log")
             for line in log.read_text(errors="replace").splitlines()
             if line.startswith("drive9: sync mode: ")]
    if len(modes) != 1 or modes[0] not in ("strict", "interactive"):
        raise RuntimeError(f"expected one worker sync mode, got {modes}")
    return modes[0]


def sample(args):
    home = Path(tempfile.mkdtemp(prefix="drive9-mount-bench-"))
    mount = home / "mnt"
    mount.mkdir()
    env = dict(os.environ, HOME=str(home), XDG_RUNTIME_DIR=str(home),
               XDG_CACHE_HOME=str(home / "cache"), XDG_CONFIG_HOME=str(home / "config"),
               TMPDIR=str(home))
    cmd = [args.bin, "mount", "--mode=fuse", f"--durability={args.durability}"]
    if args.no_supervise:
        cmd.append("--no-supervise")
    cmd.append(str(mount))
    start = time.monotonic_ns()
    try:
        subprocess.run(cmd, env=env, check=True, stdout=subprocess.DEVNULL,
                       stderr=subprocess.PIPE)
        returned = time.monotonic_ns()
        if not os.path.ismount(mount):
            raise RuntimeError("mount returned before kernel readiness")
        names = os.listdir(mount)
        listed = time.monotonic_ns()
        if args.file not in names:
            raise RuntimeError("test file missing from first listing")
        with (mount / args.file).open("rb") as f:
            if not f.read(1):
                raise RuntimeError("use a nonempty test file")
        read = time.monotonic_ns()
        mode = selected_mode(home)
        if args.durability == "fsync" and mode != "strict":
            raise RuntimeError(f"expected strict mode for fsync, got {mode}")
        return mode, [(t - start) / 1e6 for t in (returned, listed, read)]
    finally:
        if os.path.ismount(mount):
            subprocess.run([args.bin, "umount", str(mount)], env=env, check=True,
                           stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        # Never recurse into a mountpoint, including after a failed unmount.
        mount.rmdir()
        shutil.rmtree(home)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", default="drive9")
    parser.add_argument("--file", required=True, help="nonempty file in tenant root")
    parser.add_argument("--no-supervise", action="store_true")
    parser.add_argument("--durability", choices=("auto", "fsync", "interactive"),
                        default="auto")
    parser.add_argument("-n", type=int, default=50)
    args = parser.parse_args()
    if not sys.platform.startswith("linux") or args.n <= 0:
        parser.error("requires Linux and a positive sample count")
    if not args.file or args.file in (".", "..") or Path(args.file).name != args.file:
        parser.error("provide a single root file name")
    if not all(os.getenv(k) for k in ("DRIVE9_SERVER", "DRIVE9_API_KEY")):
        parser.error("set DRIVE9_SERVER and DRIVE9_API_KEY")
    try:
        sample(args)  # warm tenant and binary pages
        modes, rows = zip(*(sample(args) for _ in range(args.n)))
    except subprocess.CalledProcessError as err:
        if err.stderr:
            sys.stderr.buffer.write(err.stderr)
        raise
    counts = " ".join(f"{m}={n}" for m, n in sorted(Counter(modes).items()))
    print(f"durability={args.durability} {counts}")
    for name, values in zip(("return", "list", "read"), zip(*rows)):
        ordered = sorted(values)
        stats = " ".join(f"p{p}={ordered[math.ceil(args.n * p / 100)-1]:.2f}"
                         for p in (50, 95, 99))
        print(f"{name} n={args.n} {stats} ms")


if __name__ == "__main__":
    main()
