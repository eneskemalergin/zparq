"""Check scanner reductions on small and multi-batch uncompressed files.

tools/install.sh runs this before it publishes a peer's scanner. Each
--scanner takes a name and a quoted executable/argument string; each
--record-scanner reads several columns at once. The expected reductions are
worked out by hand, not read from another scanner. Files are written to
--fixture-dir, which must not hold them already. Needs PyArrow.

A float column reduces to the sum of its IEEE-754 bit patterns as unsigned
64-bit integers, modulo 2**64. The sum does not depend on the order of the
values, so the expected values below are sums of the hex patterns.

These expected values are the specification of the reductions. Each scanner
under tools/peers implements them, and a scanner that disagrees is the one in
error.
"""

import argparse
import os
from pathlib import Path
import shlex
import subprocess

import pyarrow as pa
import pyarrow.parquet as pq


def cases():
    small = pa.table({
        "int64": pa.array([-1, 0, 0, None], pa.int64()),
        "float64": [1.0, 2.0, 3.0, 4.0],
        "string": ["a", "\u00e9t\u00e9", "x", "\U0001f600"],
        "bool": [True, None, False, True],
    })
    # Float sums: 1.0, 2.0, 3.0, 4.0 are 0x3FF0000000000000, 0x4000000000000000,
    # 0x4008000000000000, 0x4010000000000000; their sum is 0x0008000000000000.
    yield "groups", small, 2, [(1, (1 << 64) - 1), (0, 0x0008000000000000), (0, 11), (1, 2)]
    overflow = pa.table({
        "int64": pa.array([(1 << 63) - 1, 1], pa.int64()),
        "float64": [0.5, 1.5], "string": ["", None], "bool": [True, False],
    })
    # 0.5 is 0x3FE0000000000000 and 1.5 is 0x3FF8000000000000; their sum is 0x7FD8000000000000.
    yield "overflow", overflow, 2, [(0, 1 << 63), (0, 0x7FD8000000000000), (1, 0), (0, 1)]
    count = (1 << 20) + 1
    large = pa.table({
        "int64": pa.repeat(pa.scalar(1, pa.int64()), count),
        "float64": pa.repeat(pa.scalar(1.0), count),
        "string": pa.repeat(pa.scalar("a"), count),
        "bool": pa.repeat(pa.scalar(True), count),
    })
    # count times 0x3FF0000000000000, modulo 2**64. count is 1 modulo 2**12, so the sum is 0x3FF0000000000000.
    yield "batches", large, 1 << 19, [(0, count), (0, 0x3FF0000000000000), (0, count), (0, count)]
    empty = small.slice(0, 0)
    yield "empty", empty, 1, [(0, 0)] * 4
    reordered = pa.table({
        "bool": [False, True, None, True],
        "int64": pa.array([5, None, 7, 1], pa.int64()),
        "string": ["", "b", None, "cc"],
        "float64": [0.5, 0.25, 0.125, 2.0],
    })
    # 0.25 is 0x3FD0000000000000 and 0.125 is 0x3FC0000000000000; the four patterns sum to 0xFF70000000000000.
    yield "reordered", reordered, 2, [(1, 2), (1, 13), (1, 3), (0, 0xFF70000000000000)]


def wide_records():
    # Record fields of the integer widths of wide files, and of binary values.
    # The integers sum their values and the binary field its lengths: -1 + 2 + 300 = 301;
    # 65535 + 0 + 7 + 1 = 65543; -70000 + 5 + 9 = -69986; 2 + 0 + 1 = 3. The nulls are
    # one each in int16, int32, and binary, so 3 in all.
    table = pa.table({
        "int16": pa.array([-1, 2, None, 300], pa.int16()),
        "uint16": pa.array([65535, 0, 7, 1], pa.uint16()),
        "int32": pa.array([None, -70000, 5, 9], pa.int32()),
        "binary": pa.array([b"ab", b"", None, b"\xff"], pa.binary()),
    })
    total = (301 + 65543 - 69986 + 3) % (1 << 64)
    return table, f"rows=4 nulls=3 acc={total}"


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
    if args.record_scanner:
        table, want = wide_records()
        path = args.fixture_dir / "benches_wide_records.parquet"
        if path.exists():
            raise FileExistsError(path)
        pq.write_table(table, path, compression="NONE", use_dictionary=False, row_group_size=2)
        selection = ",".join(table.column_names)
        for reader, command in args.record_scanner:
            result = subprocess.run(shlex.split(command) + [str(path), selection, "1"],
                                    capture_output=True, text=True, check=True, timeout=60, env=env)
            if result.stdout.strip() != want:
                raise AssertionError(f"{reader} wide/{selection}: {result.stdout.strip()!r} != {want!r}")
        print(f"PASS wide/records/{selection}: {len(args.record_scanner)} readers")


if __name__ == "__main__":
    main()
