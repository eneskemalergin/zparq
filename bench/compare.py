#!/usr/bin/env python3
"""Compares two versions of zparq on real files in about a minute.

    python3 bench/compare.py [BASE] [--seconds N] [--reads FILE...] [--writes FILE...] [--snappy FILE...]

BASE is a git revision, `main` by default, and the working tree is the other version. Both
are built as validation/run.sh builds its timed adapters. A build of a revision is kept
under tmp/bench/compare/, so only the first comparison with it pays for the build.

The two versions take turns, one round after another, until the time is up, so the load
of the machine falls on both alike. A row gives the median time of each, their ratio, the
ratio of the instructions they execute, and their peak memory. Instructions do not vary
with the load, so they settle a small difference that the times leave open: under about
3% a time ratio alone says nothing. Reads stream every column, and writes read a file and
write it to a counting sink: with the writer's defaults, which do not compress, and with
Snappy and a dictionary on every column. All run with the allocator's default settings. A
BASE whose writer adapter has no Snappy is compared without those rows.

The comparison holds the lock that the timed stages of validation hold.
"""

import argparse
import fcntl
import os
from pathlib import Path
import statistics
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
WORK = ROOT / "tmp/bench/compare"
REAL = ROOT / "tools/.local/installs/real-data/current"
LOCK = "/var/tmp/zparq-real-time.lock"
# One file for each kind of work: the codecs, wide rows, nested levels, text, many
# columns, and one page per column.
READS = ["yellow_tripdata_2024-01", "lineitem_sf0_1_duckdb", "orders_sf1_duckdb", "hits_1", "events-nested-1m", "imdb_train", "columns-1000", "timeseries-1m"]
WRITES = ["yellow_tripdata_2024-01", "lineitem_sf0_1_duckdb", "events-nested-200k", "timeseries-1m"]
SNAPPY = ["yellow_tripdata_2024-01", "lineitem_sf0_1_duckdb", "events-nested-200k", "timeseries-1m", "imdb_train"]
MIN_ROUNDS = 3


def run(*argv, **options):
    return subprocess.run([str(part) for part in argv], check=True, **options)


def build(tree: Path, prefix: Path) -> Path:
    """Builds the ReleaseFast adapters of the sources in TREE and returns their folder."""
    zig = os.environ.get("ZPARQ_ZIG", "zig")
    minor = int(run(zig, "version", capture_output=True, text=True).stdout.split(".")[1])
    fast = "fast" if minor >= 17 else "ReleaseFast"
    run(zig, "build", "-j4", f"-Doptimize={fast}", "-p", prefix, "--cache-dir", ROOT / "validation/.zig-cache", cwd=tree / "validation")
    return prefix / "bin"


def base_build(revision: str) -> tuple[str, Path]:
    """The name of REVISION and its adapters, built from its own sources when they are not kept."""
    commit = run("git", "rev-parse", "--verify", f"{revision}^{{commit}}", cwd=ROOT, capture_output=True, text=True).stdout.strip()
    prefix = WORK / commit[:12]
    if not (prefix / "bin/zparq-record-write").exists():
        # One folder of sources serves every revision; each build is kept apart from it.
        tree = WORK / "tree"
        tree.mkdir(parents=True, exist_ok=True)
        archive = run("git", "archive", commit, cwd=ROOT, capture_output=True).stdout
        run("tar", "-x", "--overwrite", "-C", tree, input=archive)
        build(tree, prefix)
    return commit[:8], prefix / "bin"


class Failed(Exception):
    """A run that did not exit with 0."""


def once(argv) -> tuple[float, float]:
    """The seconds and the peak MiB of one run. GNU time starts it, since a child of this
    process would report this process's own size when its peak is smaller."""
    environment = {key: value for key, value in os.environ.items() if key != "GLIBC_TUNABLES"}
    start = time.perf_counter()
    done = subprocess.run(["/usr/bin/time", "-f", "%M", *argv], stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True, env=environment)
    seconds = time.perf_counter() - start
    if done.returncode:
        raise Failed(f"exit {done.returncode}: {' '.join(argv)}")
    return seconds, int(done.stderr.split()[-1]) / 1024


def instructions(argv) -> int | None:
    """The instructions of one run in user space, or None where perf cannot count them."""
    try:
        counted = subprocess.run(["perf", "stat", "-x,", "-e", "instructions:u", *argv], stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
        return int(counted.stderr.strip().splitlines()[-1].split(",")[0])
    except (OSError, ValueError, IndexError):
        return None


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("base", nargs="?", default="main", help="the git revision to compare with")
    parser.add_argument("--seconds", type=float, default=45, help="time for the runs, builds apart")
    parser.add_argument("--reads", nargs="*", default=READS, metavar="FILE", help="corpus files to read")
    parser.add_argument("--writes", nargs="*", default=WRITES, metavar="FILE", help="corpus files to write uncompressed")
    parser.add_argument("--snappy", nargs="*", default=SNAPPY, metavar="FILE", help="corpus files to write with Snappy and dictionaries")
    args = parser.parse_args()
    cases = [("read", name) for name in args.reads] + [("write", name) for name in args.writes] + [("snappy", name) for name in args.snappy]
    missing = [name for _, name in cases if not (REAL / f"{name}.parquet").exists()]
    if missing:
        parser.error(f"not in the corpus ({REAL}): {', '.join(missing)}")
    name, base = base_build(args.base)
    tip = build(ROOT, ROOT / "validation/zig-out/fast")

    def command(binaries: Path, case) -> list[str]:
        kind, file = case
        path = str(REAL / f"{file}.parquet")
        if kind == "read":
            return [str(binaries / "zparq-stream"), path]
        return [str(binaries / "zparq-record-write"), path, "--discard", *(["--snappy", "--dictionaries"] if kind == "snappy" else [])]

    with open(LOCK, "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        # The first runs fill the page cache and are not counted.
        for case in list(cases):
            try:
                once(command(base, case))
            except Failed:
                if case[0] != "snappy":
                    raise
                cases.remove(case)
        if args.snappy and not any(kind == "snappy" for kind, _ in cases):
            print(f"{name} cannot write with Snappy from its adapter; its rows are left out")
        if not cases:
            raise Failed("no row is left to compare")
        samples = {case: ([], []) for case in cases}
        end = time.monotonic() + args.seconds
        rounds = 0
        while rounds < MIN_ROUNDS or time.monotonic() < end:
            for case in cases:
                order = ((0, base), (1, tip)) if rounds % 2 else ((1, tip), (0, base))
                for side, binaries in order:
                    samples[case][side].append(once(command(binaries, case)))
            rounds += 1
        counts = {case: (instructions(command(base, case)), instructions(command(tip, case))) for case in cases}

    print(f"{'':6}{'file':25}{name + ' s':>12}{'tree s':>9}{'time':>7}{'instr':>7}{'MiB':>8}{'MiB':>7}   ({rounds} rounds)")
    for case in cases:
        before, after = samples[case]
        times = [statistics.median(sample[0] for sample in side) for side in (before, after)]
        peaks = [statistics.median(sample[1] for sample in side) for side in (before, after)]
        first, second = counts[case]
        ratio = f"{second / first:7.3f}" if first and second else f"{'-':>7}"
        print(f"{case[0]:6}{case[1]:25}{times[0]:12.4f}{times[1]:9.4f}{times[1] / times[0]:7.3f}{ratio}{peaks[0]:8.1f}{peaks[1]:7.1f}")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Failed as failure:
        sys.exit(str(failure))
