"""Check logical/nested Arrow records and Parquet rewrites with independent peers.

Outputs remain in the explicit directory. Existing files are never overwritten.
"""

import argparse
import ctypes as c
from decimal import Decimal
from pathlib import Path
import subprocess

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from equality import equal_values
from interop_test import Array, Schema, release


def tables():
    yield "logical", pa.table({
        "i8": pa.array([-128, None, 0, 127, 1], pa.int8()),
        "u8": pa.array([255, 0, None, 1, 2], pa.uint8()),
        "i16": pa.array([-32768, None, 32767, 0, 1], pa.int16()),
        "u16": pa.array([65535, None, 0, 1, 2], pa.uint16()),
        "u32": pa.array([2**32 - 1, None, 0, 1, 2], pa.uint32()),
        "u64": pa.array([2**64 - 1, None, 0, 1, 2], pa.uint64()),
        "date": pa.array([0, None, -1, 12345, 1], pa.date32()),
        "time_ms": pa.array([0, None, 1000, 2345, 1], pa.time32("ms")),
        "time_us": pa.array([0, None, 1000, 2345, 1], pa.time64("us")),
        "time_ns": pa.array([0, None, 1000, 2345, 1], pa.time64("ns")),
        "timestamp": pa.array([0, None, -1, 123456789, 1], pa.timestamp("ns")),
        "utc": pa.array([0, None, -1, 123456789, 1], pa.timestamp("us", "UTC")),
        "decimal": pa.array([Decimal("-123.45"), None, Decimal("0"), Decimal("999999.99"), Decimal("1.01")], pa.decimal128(20, 2)),
        "half": pa.array([0.5, None, -2.0, 65504.0, 0.0], pa.float16()),
        "string": ["abc", None, "", "\u00e9", "xyz"],
    })
    yield "nested", pa.table({
        "lists": pa.array([None, [], [None], [[1, None], [], None, [2, 3]], [[4]]], pa.list_(pa.list_(pa.int32()))),
        "structs": pa.array([None, {"x": None, "ys": []}, {"x": 3, "ys": None}, {"x": -1, "ys": [None, "a"]}, {"x": 9, "ys": ["b"]}], pa.struct([("x", pa.int64()), ("ys", pa.list_(pa.string()))])),
        "maps": pa.array([None, [], [("a", None)], [("b", 2), ("c", 3)], [("d", 4)]], pa.map_(pa.string(), pa.int32())),
        "long_list": pa.array([None, [], [None], list(range(513)), [None, 7]], pa.list_(pa.int32())),
    })
    yield "int96", pa.table({"timestamp": pa.array([-1, None, 0, 1, 1_000_000_000_000_000_000], pa.timestamp("ns"))})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--library", required=True, type=Path)
    parser.add_argument("--rewrite", required=True, type=Path)
    parser.add_argument("--directory", required=True, type=Path)
    args = parser.parse_args()
    args.directory.mkdir(parents=True, exist_ok=True)
    library = c.CDLL(str(args.library.resolve()))
    library.zarrow_open_reader.argtypes = [c.c_void_p, c.c_size_t]
    library.zarrow_open_reader.restype = c.c_void_p
    library.zarrow_close_reader.argtypes = [c.c_void_p]
    library.zarrow_read_group.argtypes = [c.c_void_p, c.c_size_t, c.POINTER(Array), c.POINTER(Schema)]
    library.zarrow_read_group.restype = c.c_int
    library.zarrow_read_columns.argtypes = [c.c_void_p, c.c_size_t, c.POINTER(c.c_size_t), c.c_size_t, c.POINTER(Array), c.POINTER(Schema)]
    library.zarrow_read_columns.restype = c.c_int
    connection = duckdb.connect()
    connection.execute("SET threads=1")
    checked = 0
    for name, table in tables():
        for empty in (False, True):
            source_table = table.slice(0, 0) if empty else table
            source = args.directory / f"{name}-{'empty' if empty else 'rows'}.parquet"
            with source.open("xb") as file:
                pq.write_table(source_table, file, row_group_size=2, data_page_size=64,
                               write_batch_size=8, use_dictionary=False, compression="zstd",
                               store_schema=False, write_page_checksum=True,
                               use_deprecated_int96_timestamps=name == "int96")
            reference = pq.ParquetFile(source)
            payload = source.read_bytes()
            buffer = c.create_string_buffer(payload)
            reader = library.zarrow_open_reader(buffer, len(payload))
            if not reader:
                raise AssertionError("native reader open failed")
            outputs = []
            try:
                for group in range(reference.num_row_groups):
                    for selection in (None, list(reversed(range(0, len(table.column_names), 2)))):
                        array, schema = Array(), Schema()
                        if selection is None:
                            status = library.zarrow_read_group(reader, group, c.byref(array), c.byref(schema))
                        else:
                            indices = (c.c_size_t * len(selection))(*selection)
                            status = library.zarrow_read_columns(reader, group, indices, len(selection), c.byref(array), c.byref(schema))
                        if status:
                            raise AssertionError(f"native record export failed: {source.name}, group {group}, selection {selection}")
                        outputs.append((group, selection, array, schema))
                library.zarrow_close_reader(reader)
                reader = None
                for group, selection, array, schema in reversed(outputs):
                    batch = pa.RecordBatch._import_from_c(c.addressof(array), c.addressof(schema))
                    actual = pa.Table.from_batches([batch])
                    expected = reference.read_row_group(group)
                    if selection is not None:
                        expected = expected.select(selection)
                    if not equal_values(expected, actual):
                        raise AssertionError((source.name, group, actual, expected))
                    checked += 1
            finally:
                if reader:
                    library.zarrow_close_reader(reader)
                for _, _, array, schema in outputs:
                    release(array)
                    release(schema)
            for codec in ("uncompressed", "gzip"):
                target = args.directory / f"native-{source.stem}-{codec}.parquet"
                subprocess.run([str(args.rewrite.resolve()), str(source), str(target), codec], check=True, timeout=120)
                expected = pq.read_table(source)
                actual = pq.read_table(target, page_checksum_verification=True)
                if not equal_values(expected, actual):
                    raise AssertionError((target.name, actual, expected))
                difference = connection.execute(
                    "SELECT count(*) FROM ((SELECT * FROM read_parquet(?) EXCEPT ALL SELECT * FROM read_parquet(?)) "
                    "UNION ALL (SELECT * FROM read_parquet(?) EXCEPT ALL SELECT * FROM read_parquet(?)))",
                    [str(source), str(target), str(target), str(source)],
                ).fetchone()[0]
                if difference:
                    raise AssertionError(f"DuckDB readback differs: {target.name}")
                checked += 1
            print(f"PASS {source.name}: retained Arrow records and both rewrite codecs", flush=True)
    connection.close()
    print(f"checks={checked} failures=0")


if __name__ == "__main__":
    main()
