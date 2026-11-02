"""Verify projected rewrites and small-batch ingestion with PyArrow and DuckDB.

The explicit output directory retains all files and a JSON report. Existing
outputs are never overwritten. C++ comparison is optional.
"""

import argparse
import json
from pathlib import Path
import subprocess

import pyarrow as pa
import pyarrow.parquet as pq


def equal_values(expected, actual):
    if expected.num_rows != actual.num_rows or not expected.schema.equals(actual.schema, check_metadata=False):
        return False
    for left, right in zip(expected.columns, actual.columns, strict=True):
        left, right = left.combine_chunks(), right.combine_chunks()
        if not pa.types.is_floating(left.type):
            if not left.equals(right):
                return False
            continue
        valid = left.is_valid().to_pylist()
        if valid != right.is_valid().to_pylist():
            return False
        width = left.type.bit_width // 8
        for i, present in enumerate(valid):
            if present:
                a = memoryview(left.buffers()[1])[(left.offset + i) * width: (left.offset + i + 1) * width]
                b = memoryview(right.buffers()[1])[(right.offset + i) * width: (right.offset + i + 1) * width]
                if a != b:
                    return False
    return True


def main():
    import duckdb

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ingest", required=True, type=Path)
    parser.add_argument("--rewrite", required=True, type=Path)
    parser.add_argument("--cpp", type=Path)
    parser.add_argument("--directory", required=True, type=Path)
    parser.add_argument("--batch-rows", type=int, action="append")
    parser.add_argument("--group-rows", type=int, default=32768)
    parser.add_argument("inputs", nargs="+", type=Path)
    args = parser.parse_args()
    batch_sizes = args.batch_rows or [1, 7, 1024]
    if args.group_rows <= 0 or any(size <= 0 for size in batch_sizes):
        parser.error("batch and group sizes must be positive")
    args.directory.mkdir(parents=True, exist_ok=True)
    connection = duckdb.connect()
    connection.execute("SET threads=1")
    results = []

    def verify(source, expected, columns, groups, target, command, kind):
        if target.exists():
            raise FileExistsError(target)
        subprocess.run(list(map(str, command)), check=True, capture_output=True, timeout=120)
        actual = pq.read_table(target, page_checksum_verification=True)
        if not equal_values(expected, actual):
            raise AssertionError(f"ordered values, float bits, nulls, or schema differ: {target}")
        metadata = pq.ParquetFile(target).metadata
        actual_groups = [metadata.row_group(i).num_rows for i in range(metadata.num_row_groups)]
        if groups != actual_groups:
            raise AssertionError((target, groups, actual_groups))
        projection = ",".join('"' + column.replace('"', '""') + '"' for column in columns)
        difference = connection.execute(
            f"SELECT count(*) FROM ((SELECT {projection} FROM read_parquet(?) EXCEPT ALL SELECT * FROM read_parquet(?)) "
            f"UNION ALL (SELECT * FROM read_parquet(?) EXCEPT ALL SELECT {projection} FROM read_parquet(?)))",
            [str(source), str(target), str(target), str(source)],
        ).fetchone()[0]
        if difference:
            raise AssertionError(f"DuckDB rows differ: {target}")
        results.append({"kind": kind, "source": str(source), "output": str(target), "command": list(map(str, command)), "rows": actual.num_rows, "groups": actual_groups, "bytes": target.stat().st_size, "status": "pass"})

    for number, source in enumerate(args.inputs):
        source = source.resolve()
        table = pq.read_table(source)
        metadata = pq.ParquetFile(source).metadata
        original_groups = [metadata.row_group(i).num_rows for i in range(metadata.num_row_groups) if metadata.row_group(i).num_rows]
        selected = ["string", "int64"] if {"string", "int64"} <= set(table.column_names) else list(reversed(table.column_names[:2]))
        for codec in ("uncompressed", "gzip"):
            for peer in ("native", "cpp") if args.cpp else ("native",):
                target = args.directory / f"{number}-{peer}-projection-{codec}.parquet"
                command = [args.rewrite.resolve(), source, target, codec, "buffered", *selected] if peer == "native" else [args.cpp.resolve(), source, target, codec, *selected]
                verify(source, table.select(selected), selected, original_groups, target, command, "projection")
                for size in batch_sizes:
                    target = args.directory / f"{number}-{peer}-batches-{size}-{codec}.parquet"
                    command = [args.ingest.resolve(), source, target, codec, size, args.group_rows] if peer == "native" else [args.cpp.resolve(), source, target, codec, "--batches", size, args.group_rows]
                    groups = [min(args.group_rows, table.num_rows - start) for start in range(0, table.num_rows, args.group_rows)]
                    verify(source, table, table.column_names, groups, target, command, "buffered ingestion")
        print(f"PASS {source.name}: projection and {batch_sizes} row appends", flush=True)
    connection.close()
    report = args.directory / "checks.json"
    with report.open("x") as output:
        json.dump({"pyarrow": pa.__version__, "duckdb": duckdb.__version__, "checks": results}, output, indent=2)
        output.write("\n")
    print(f"checks={len(results)} failures=0")


if __name__ == "__main__":
    main()
