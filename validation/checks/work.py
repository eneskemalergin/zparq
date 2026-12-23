"""The work and the memory of zparq on the real-world files, against those recorded for it.

    peer-python -I -B work.py --bin DIR --real DIR --table TSV [--record]

Each row of the table names a mode, a file, the instructions that zparq's ReleaseFast
adapter executes on it in user space, and its peak memory. The instructions repeat to
within a hundred-thousandth however busy the machine is, so this check runs beside others,
takes one run per row, and sees a change of a few percent that a timing would not. It does
not see what a cache miss costs: bench/compare.py times two versions for that.

A row fails when it takes over 2% more instructions than recorded, or over 5% and 1 MiB
more memory. The peak of a read must also be under the bound that wiki/Memory-and-Limits.md
gives for the file's layout and the default options. --record writes the table anew, which a change that is meant to cost or save
work does. The counts belong to one compiler and one processor, which the table names; on
another, nothing is compared.

Modes: read (every field as Arrow arrays), dictionary and views (the byte-array fields in
that form), and the file's records written by the record writer to a counting sink, with its
defaults (write), with the smallest encoding of every column chunk (write-encodings),
without a codec (write-uncompressed), and with Snappy and a dictionary on every column
(write-snappy), which is how PyArrow writes unless it is told otherwise.
The mode structs has no file: it writes a table from Zig structs, by rows or by columns.
The mode structs-read reads the records of a file into Zig structs.
"""

import argparse
import collections
from concurrent.futures import ThreadPoolExecutor
import hashlib
import mmap
import os
from pathlib import Path
import subprocess
import sys

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).parent))  # python -I leaves it out
from equality import plain_schema
from thrift import footer, pages

READ = ["yellow_tripdata_2024-01", "green_tripdata_2024-01", "hits_1", "imdb_train", "events-nested-1m", "timeseries-1m", "columns-100", "columns-1000",
        "matrix-none-v1", "matrix-snappy-v1", "matrix-gzip-v1", "matrix-zstd-v2", "matrix-lz4-raw-v2", "matrix-brotli-v1", "matrix-zstd-nodict-v2",
        "lineitem_sf0_1_duckdb", "orders_sf1_duckdb", "hits_1x6"]
STRINGS = ["yellow_tripdata_2024-01", "hits_1", "imdb_train", "matrix-snappy-v1"]
WRITE = ["hits_1", "events-nested-1m", "timeseries-1m", "columns-1000", "lineitem_sf0_1_duckdb"]
ENCODINGS = ["timeseries-1m", "columns-1000", "lineitem_sf0_1_duckdb"]
UNCOMPRESSED = ["yellow_tripdata_2024-01", "imdb_train", "events-nested-200k", "timeseries-1m", "columns-1000", "lineitem_sf0_1_duckdb", "matrix-none-v1"]
SNAPPY = ["yellow_tripdata_2024-01", "hits_1", "imdb_train", "events-nested-1m", "timeseries-1m", "columns-1000", "lineitem_sf0_1_duckdb", "orders_sf1_duckdb"]
ROWS = {"yellow_tripdata_2024-01": "trips", "events-nested-1m": "events"}
WRITER_OPTIONS = {"write": [], "write-encodings": ["--auto-encodings"], "write-uncompressed": ["--uncompressed"], "write-snappy": ["--snappy", "--dictionaries"]}
CASES = [("read", name) for name in READ] + [(mode, name) for mode in ("dictionary", "views") for name in STRINGS] + [("write", name) for name in WRITE] + [("write-encodings", name) for name in ENCODINGS] + [("write-uncompressed", name) for name in UNCOMPRESSED] + [("write-snappy", name) for name in SNAPPY] + [("structs", way) for way in ("rows", "columns")] + [("structs-read", name) for name in ROWS]
MORE_WORK = 1.02
MORE_MEMORY = 1.05
# In bytes: the output of a batch by default, the longest page header of these files, what a stream
# holds for each leaf, and the process with its libraries.
MIB = 1 << 20
OUTPUT, HEADER, LEAF, PROCESS = 8 * MIB, 64 * 1024, 1744, 32 * MIB


def command(args, mode, name):
    if mode == "structs":
        return [args.bin / "validate", "struct-write", name]
    path = args.real / f"{name}.parquet"
    if mode == "structs-read":
        return [args.bin / "validate", "struct-read", ROWS[name], path]
    if mode.startswith("write"):
        return [args.bin / "zparq-record-write", path, "--discard", *WRITER_OPTIONS[mode]]
    if mode == "read":
        return [args.bin / "zparq-stream", path]
    strings = [str(number) for number, kind in enumerate(plain_schema(pq.read_schema(path)).types) if kind in (pa.string(), pa.binary())]
    return [args.bin / "zparq-stream", f"--{mode}", ",".join(strings), path]


def bound(args, name):
    """The bound on the peak of a read, in MiB: the open footer, the largest pages of each leaf, and three batches."""
    path = args.real / f"{name}.parquet"
    stored, decoded, dictionary = collections.Counter(), collections.Counter(), collections.Counter()
    with open(path, "rb") as file, mmap.mmap(file.fileno(), 0, access=mmap.ACCESS_READ) as data:
        for group in footer(data)[4]:
            for leaf, chunk in enumerate(group[1]):
                for _, _, header in pages(data, chunk[3]):
                    kind = dictionary if header[1] == 2 else decoded
                    kind[leaf], stored[leaf] = max(kind[leaf], header[2]), max(stored[leaf], header[3])
    said = subprocess.run([args.bin / "zparq-stream", "--footer", path], capture_output=True, text=True, check=True).stdout
    return (int(said.split("held_bytes=")[1]) + stored.total() + decoded.total() + 2 * dictionary.total() + len(stored) * (HEADER + LEAF) + 3 * OUTPUT + PROCESS) / MIB


def measure(args, case):
    """The instructions of one run, in millions, and its peak in MiB. GNU time runs under
    the counter, so its own few instructions are in every count alike."""
    argv = ["perf", "stat", "-x,", "-e", "instructions:u", "--", "/usr/bin/time", "-f", "peak %M", *map(str, command(args, *case))]
    environment = {key: value for key, value in os.environ.items() if key != "GLIBC_TUNABLES"}
    done = subprocess.run(argv, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True, env=environment)
    lines = done.stderr.splitlines()
    counted = [line for line in lines if ",instructions:u," in line]
    peak = [line for line in lines if line.startswith("peak ")]
    if done.returncode or not counted or not peak:
        raise RuntimeError(f"{' '.join(case)}: exit {done.returncode}: {done.stderr.strip()[:200]}")
    return int(counted[0].split(",")[0]) / 1e6, int(peak[0].split()[1]) / 1024


def machine():
    """The compiler and the processor that the counts belong to. The build uses what the
    processor has, so its features are part of it; a hash stands for them."""
    zig = subprocess.run([os.environ.get("ZPARQ_ZIG", "zig"), "version"], capture_output=True, text=True, check=True).stdout.strip()
    processor = sorted({line for line in Path("/proc/cpuinfo").read_text().splitlines() if line.startswith(("model name", "flags"))})
    return f"zig {zig}, processor {hashlib.sha256(repr(processor).encode()).hexdigest()[:12]}"


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--bin", type=Path, required=True, help="the ReleaseFast adapters")
    parser.add_argument("--real", type=Path, required=True)
    parser.add_argument("--table", type=Path, required=True)
    parser.add_argument("--jobs", type=int, default=1)
    parser.add_argument("--record", action="store_true")
    args = parser.parse_args()
    here = machine()
    lines = args.table.read_text().splitlines() if args.table.exists() else []
    recorded = {tuple(line.split("\t")[:2]): [float(value) for value in line.split("\t")[2:]] for line in lines if line and not line.startswith("#")}
    there = next((line.removeprefix("# machine: ") for line in lines if line.startswith("# machine: ")), None)
    if not args.record and there != here:
        print(f"not compared: the table is for {there}, and this is {here}")
        return 0
    with ThreadPoolExecutor(args.jobs) as pool:
        found = dict(zip(CASES, pool.map(lambda case: measure(args, case), CASES)))
    if args.record:
        args.table.write_text("# The work of zparq's ReleaseFast adapters on the real-world files; checks/work.py writes and\n"
                              "# reads this table. Instructions in millions, peak in MiB.\n"
                              f"# machine: {here}\n# mode\tfile\tinstructions\tpeak\n"
                              + "".join(f"{mode}\t{name}\t{work:.1f}\t{peak:.1f}\n" for (mode, name), (work, peak) in found.items()))
    problems = better = 0
    for (mode, name), (work, peak) in found.items():
        if mode == "read" and peak > (most := bound(args, name)):
            problems += 1
            print(f"FAIL {name}: peak {peak:.1f} MiB, over the bound of {most:.1f}")
    for case, (work, peak) in found.items():
        if case not in recorded:
            if not args.record:
                problems += 1
                print(f"FAIL {' '.join(case)}: no recorded row")
            continue
        old_work, old_peak = recorded[case]
        ratio = work / old_work
        text = f"{' '.join(case)}: {work:.0f} M instructions, {ratio:.3f} of the recorded; peak {peak:.1f} MiB, recorded {old_peak:.1f}"
        if not args.record and (ratio > MORE_WORK or (peak > old_peak * MORE_MEMORY and peak > old_peak + 1)):
            problems += 1
            print(f"FAIL {text}")
        else:
            better += ratio < 2 - MORE_WORK
            print(f"{'LESS' if ratio < 2 - MORE_WORK else 'PASS'} {text}")
    print(f"checks={len(found)} failures={problems} less_work={better}")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
