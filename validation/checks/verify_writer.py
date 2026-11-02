"""Generate explicit small fixtures and independently check native rewrites.

Requires PyArrow and DuckDB. Outputs are retained in the supplied directory;
existing files are never replaced. This command is separate from Zig tests.
"""

import argparse
import json
from pathlib import Path
import subprocess

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rewrite", type=Path, required=True)
    parser.add_argument("--directory", type=Path, required=True)
    parser.add_argument("--rows", type=int, default=65_537)
    args = parser.parse_args()
    if not 0 <= args.rows <= 1_048_577:
        parser.error("rows must be between 0 and 1048577")
    args.directory.mkdir(parents=True, exist_ok=True)
    indices = range(args.rows)
    table = pa.table({
        "int64": pa.array([None if i % 7 == 0 else i - 32768 for i in indices], pa.int64()),
        "float64": pa.array([None if i % 7 == 0 else (i - 32768) / 2 for i in indices], pa.float64()),
        "string": pa.array([None if i % 7 == 0 else "v" + str(i) for i in indices], pa.string()),
        "bool": pa.array([None if i % 7 == 0 else i % 3 == 0 for i in indices], pa.bool_()),
    })
    cases = []
    connection = duckdb.connect()
    connection.execute("SET threads=1")
    for name, options in (
        ("plain", {"compression": "none", "use_dictionary": False}),
        ("snappy", {"compression": "snappy", "use_dictionary": True}),
        ("gzip", {"compression": "gzip", "use_dictionary": False}),
        ("split", {"compression": "none", "use_dictionary": False, "column_encoding": {"float64": "BYTE_STREAM_SPLIT"}}),
        ("required", {"compression": "none", "use_dictionary": False}),
    ):
        source_table = table
        if name == "required":
            schema = table.schema.set(0, pa.field("int64", pa.int64(), nullable=False))
            source_table = pa.Table.from_arrays([pa.array(list(indices), pa.int64()), *table.columns[1:]], schema=schema)
        expected_rows = list(zip(*(column.to_pylist() for column in source_table.columns)))
        source = args.directory / f"source-{name}-{args.rows}.parquet"
        if source.exists():
            raise FileExistsError(source)
        pq.write_table(source_table, source, row_group_size=16_384, data_page_size=1024,
                       write_page_checksum=True, store_schema=False, **options)
        for codec in ("uncompressed", "gzip"):
            target = args.directory / f"native-{name}-{codec}-{args.rows}.parquet"
            if target.exists():
                raise FileExistsError(target)
            subprocess.run([str(args.rewrite.resolve()), str(source), str(target), codec], check=True, timeout=120)
            actual = pq.read_table(target, page_checksum_verification=True)
            if not actual.equals(source_table, check_metadata=False):
                raise AssertionError(f"PyArrow schema/values/nulls differ: {target}")
            if connection.execute("SELECT * FROM read_parquet(?)", [str(target)]).fetchall() != expected_rows:
                raise AssertionError(f"DuckDB values/nulls differ: {target}")
            metadata = pq.ParquetFile(target).metadata
            cases.append({"source": str(source), "output": str(target), "rows": args.rows,
                          "row_groups": metadata.num_row_groups, "compression": codec,
                          "source_bytes": source.stat().st_size, "output_bytes": target.stat().st_size,
                          "pyarrow": pa.__version__, "duckdb": duckdb.__version__, "status": "pass"})
            print(f"PASS {target.name}: PyArrow and DuckDB", flush=True)
    report = args.directory / f"writer-check-{args.rows}.json"
    with report.open("x") as output:
        json.dump(cases, output, indent=2)
        output.write("\n")
    connection.close()


if __name__ == "__main__":
    main()
