"""Check scanner reductions on small and multi-batch uncompressed files.

tools/install.sh runs this before it publishes a peer's scanner. Each
--scanner takes a name and a quoted executable/argument string; each
--record-scanner reads several columns at once. The expected reductions are
worked out by hand, not read from another scanner. Files are written to
--fixture-dir, which must not hold them already. Needs PyArrow.
"""

import argparse
import os
from pathlib import Path
import shlex
import struct
import subprocess

import pyarrow as pa
import pyarrow.parquet as pq


def float_bits(value):
    return struct.unpack("<Q", struct.pack("<d", value))[0]


def cases():
    small = pa.table({
        "int64": pa.array([-1, 0, 0, None], pa.int64()),
        "float64": [1.0, 2.0, 3.0, 4.0],
        "string": ["a", "\u00e9t\u00e9", "x", "\U0001f600"],
        "bool": [True, None, False, True],
    })
    yield "groups", small, 2, [(1, (1 << 64) - 1), (0, float_bits(10)), (0, 11), (1, 2)]
    overflow = pa.table({
        "int64": pa.array([(1 << 63) - 1, 1], pa.int64()),
        "float64": [0.5, 1.5], "string": ["", None], "bool": [True, False],
    })
    yield "overflow", overflow, 2, [(0, 1 << 63), (0, float_bits(2)), (1, 0), (0, 1)]
    count = (1 << 20) + 1
    large = pa.table({
        "int64": pa.repeat(pa.scalar(1, pa.int64()), count),
        "float64": pa.repeat(pa.scalar(1.0), count),
        "string": pa.repeat(pa.scalar("a"), count),
        "bool": pa.repeat(pa.scalar(True), count),
    })
    yield "batches", large, 1 << 19, [(0, count), (0, float_bits(count)), (0, count), (0, count)]
    empty = small.slice(0, 0)
    yield "empty", empty, 1, [(0, 0)] * 4


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scanner", action="append", nargs=2, metavar=("NAME", "COMMAND"), default=[])
    parser.add_argument("--record-scanner", action="append", nargs=2, metavar=("NAME", "COMMAND"), default=[])
    parser.add_argument("--fixture-dir", type=Path, required=True)
    args = parser.parse_args()
    if not args.scanner and not args.record_scanner:
        parser.error("select at least one scanner")
    env = dict(os.environ)
    args.fixture_dir.mkdir(parents=True, exist_ok=True)
    for name, table, group_size, expected in cases():
        path = args.fixture_dir / f"benches_{name}.parquet"
        if path.exists():
            raise FileExistsError(path)
        pq.write_table(table, path, compression="NONE", use_dictionary=False, row_group_size=group_size)
        for column, (nulls, acc) in zip(table.column_names, expected, strict=True):
            want = f"rows={table.num_rows} nulls={nulls} acc={acc}"
            for reader, command in args.scanner:
                result = subprocess.run(shlex.split(command) + [str(path), column, "1"],
                                        capture_output=True, text=True, check=True, timeout=60, env=env)
                if result.stdout.strip() != want:
                    raise AssertionError(f"{reader} {name}/{column}: {result.stdout.strip()!r} != {want!r}")
            if args.scanner:
                print(f"PASS {name}/{column}: {len(args.scanner)} readers")
        expected_by_name = dict(zip(table.column_names, expected, strict=True))
        for columns in (("int64", "bool", "string"), ("bool", "float64", "int64")):
            nulls = sum(expected_by_name[column][0] for column in columns)
            acc = sum(expected_by_name[column][1] for column in columns) & ((1 << 64) - 1)
            selection = ",".join(columns)
            want = f"rows={table.num_rows} nulls={nulls} acc={acc}"
            for reader, command in args.record_scanner:
                result = subprocess.run(shlex.split(command) + [str(path), selection, "1"],
                                        capture_output=True, text=True, check=True, timeout=60, env=env)
                if result.stdout.strip() != want:
                    raise AssertionError(f"{reader} {name}/{selection}: {result.stdout.strip()!r} != {want!r}")
            if args.record_scanner:
                print(f"PASS {name}/records/{selection}: {len(args.record_scanner)} readers")


if __name__ == "__main__":
    main()
