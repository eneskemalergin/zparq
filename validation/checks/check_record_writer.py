"""Verify files written by the record writer: nested rows from the reader's Arrow stream.

Each input is read through the default reader as an Arrow stream over every
field, written back by `zarrow-record-write`, and the output is compared with
the input by PyArrow (schema, null positions, and values, floats by their
bits) and by DuckDB (rows, both directions). The explicit output directory
keeps the files and a JSON report; existing outputs are never overwritten.
"""

import argparse
import csv
import json
from pathlib import Path
import subprocess
import sys

import pyarrow as pa
import pyarrow.parquet as pq

from equality import equal_values, row_difference

TIERS = {"quick": 0, "standard": 1, "full": 2}


def corpus_files(corpus, real, tier):
    """The real-world files of `tier` or smaller, from the corpus table."""
    lines = [line for line in corpus.read_text().splitlines() if line and not line.startswith("#")]
    return [real / row["file"] for row in csv.DictReader(lines, delimiter="\t") if TIERS[row["tier"]] <= TIERS[tier]]


def plain_type(kind):
    """The type Parquet stores for `kind`: the Arrow metadata of a file (large
    offsets, dictionaries, zone names) is not stored in Parquet, and the reader
    does not export it, so the source is compared in this form."""
    if pa.types.is_large_string(kind):
        return pa.string()
    if pa.types.is_large_binary(kind):
        return pa.binary()
    if pa.types.is_dictionary(kind):
        return plain_type(kind.value_type)
    if pa.types.is_timestamp(kind):
        return pa.timestamp(kind.unit, tz=None if kind.tz is None else "UTC")
    if pa.types.is_list(kind) or pa.types.is_large_list(kind):
        return pa.list_(plain_field(kind.value_field))
    if pa.types.is_map(kind):
        return pa.map_(plain_type(kind.key_type), plain_field(kind.item_field))
    if pa.types.is_struct(kind):
        return pa.struct([plain_field(kind.field(i)) for i in range(kind.num_fields)])
    return kind


def plain_field(field):
    return pa.field(field.name, plain_type(field.type), nullable=field.nullable)


def plain(table):
    """The table cast to its plain types, with the same columns and values."""
    return table.cast(pa.schema([plain_field(field) for field in table.schema]))


def main():
    import duckdb

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--record-write", required=True, type=Path)
    parser.add_argument("--directory", required=True, type=Path)
    parser.add_argument("--group-rows", type=int, default=None)
    parser.add_argument("--corpus", type=Path, help="real-world corpus table; its files of --tier are checked too")
    parser.add_argument("--real", type=Path, help="directory of the corpus files")
    parser.add_argument("--tier", choices=sorted(TIERS), default="quick")
    parser.add_argument("--oracles", type=Path, help="checks/oracles.py, which compares parquet-rs with zarrow on the outputs")
    parser.add_argument("--zarrow-dump", type=Path)
    parser.add_argument("--parquet-rs-dump", type=Path)
    parser.add_argument("inputs", nargs="*", type=Path)
    args = parser.parse_args()
    inputs = list(args.inputs)
    if args.corpus:
        if args.real is None:
            parser.error("--corpus needs --real")
        inputs += corpus_files(args.corpus, args.real, args.tier)
    if not inputs:
        parser.error("no input files")
    args.directory.mkdir(parents=True, exist_ok=True)
    connection = duckdb.connect()
    connection.execute("SET threads=1")
    results = []
    for number, source in enumerate(inputs):
        source = source.resolve()
        target = args.directory / f"{number}-{source.stem}.parquet"
        if target.exists():
            raise FileExistsError(target)
        command = [args.record_write.resolve(), source, target]
        if args.group_rows:
            command += ["--group-rows", str(args.group_rows)]
        subprocess.run([str(part) for part in command], check=True, capture_output=True, timeout=900)
        expected = plain(pq.read_table(source))
        actual = pq.read_table(target, page_checksum_verification=True)
        if not equal_values(expected, actual):
            raise AssertionError(f"PyArrow schema, nulls, or values differ: {target}")
        if row_difference(connection, source, target):
            raise AssertionError(f"DuckDB rows differ: {target}")
        metadata = pq.ParquetFile(target).metadata
        if metadata.num_rows != pq.ParquetFile(source).metadata.num_rows:
            raise AssertionError(f"row count differs: {target}")
        results.append({"source": str(source), "output": str(target), "rows": metadata.num_rows,
                        "row_groups": metadata.num_row_groups, "bytes": target.stat().st_size,
                        "status": "pass"})
        print(f"PASS {source.name}: PyArrow and DuckDB, {metadata.num_row_groups} row groups", flush=True)
    connection.close()
    outputs = [result["output"] for result in results]
    if args.oracles:
        if args.zarrow_dump is None or args.parquet_rs_dump is None:
            parser.error("--oracles needs --zarrow-dump and --parquet-rs-dump")
        subprocess.run([sys.executable, "-B", str(args.oracles.resolve()), "compare", "--zarrow", str(args.zarrow_dump.resolve()),
                        "--zarrow-layout", "record", "--parquet-rs", str(args.parquet_rs_dump.resolve()), *outputs],
                       check=True, timeout=1800)
    report = args.directory / "record-writer.json"
    with report.open("x") as output:
        json.dump({"pyarrow": pa.__version__, "parquet_rs_checked": bool(args.oracles), "checks": results}, output, indent=2)
        output.write("\n")
    print(f"checks={len(results)} failures=0")


if __name__ == "__main__":
    main()
