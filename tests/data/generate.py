"""Write the small Parquet fixtures used by the zarrow tests.

Run with PyArrow 25.0.1:

    python tests/data/generate.py

Each fixture is written with fixed writer options so the bytes are stable for a
given PyArrow version. The tests assert values that PyArrow wrote, not values a
zarrow writer produced.
"""

import os
from decimal import Decimal
import struct
import sys

import pyarrow as pa
import pyarrow.parquet as pq

HERE = os.path.dirname(os.path.abspath(__file__))


def flat_table() -> pa.Table:
    return pa.table(
        {
            "b": pa.array([True, None, False, True, None, False, True, True], pa.bool_()),
            "i32": pa.array([1, -2, 3, -4, 5, -6, 7, -8], pa.int32()),
            "i64": pa.array([10, None, -30, 40, None, 2**62, -(2**63), 0], pa.int64()),
            "f32": pa.array([0.5, 1.5, -2.25, None, 4.0, 5.5, float("inf"), -0.0], pa.float32()),
            "f64": pa.array([1.0, None, 3.25, -4.5, None, 6.0, 7.75, float("nan")], pa.float64()),
            "s": pa.array(["a", None, "", "hello", None, "zz", "été", "x" * 40], pa.string()),
            "flba": pa.array([b"abcd", b"efgh", None, b"ijkl", b"mnop", None, b"qrst", b"uvwx"], pa.binary(4)),
        }
    )


def write(name: str, table: pa.Table, **options) -> None:
    path = os.path.join(HERE, name)
    pq.write_table(table, path, **options)
    print(f"wrote {name} ({os.path.getsize(path)} bytes)")


def main() -> None:
    if pa.__version__ != "25.0.1":
        sys.exit(f"expected pyarrow 25.0.1, found {pa.__version__}")
    write("nested_strings.parquet", pa.table({
        "items": pa.array([None, [], [None], ["a", None, "bb"]], pa.list_(pa.string())),
    }), compression="zstd", use_dictionary=False, store_schema=False)
    write("logical_types.parquet", pa.table({
        "i8": pa.array([-128, None, 127, 0], pa.int8()),
        "u8": pa.array([255, None, 0, 1], pa.uint8()),
        "i16": pa.array([-32768, None, 32767, 0], pa.int16()),
        "u16": pa.array([65535, None, 0, 1], pa.uint16()),
        "u32": pa.array([2**32 - 1, None, 0, 1], pa.uint32()),
        "u64": pa.array([2**64 - 1, None, 0, 1], pa.uint64()),
        "date": pa.array([0, None, -1, 1], pa.date32()),
        "time_ms": pa.array([0, None, 1, 1000], pa.time32("ms")),
        "time_us": pa.array([0, None, 1, 1000], pa.time64("us")),
        "time_ns": pa.array([0, None, 1, 1000], pa.time64("ns")),
        "timestamp": pa.array([-1, None, 0, 1000], pa.timestamp("ns")),
        "utc": pa.array([-1, None, 0, 1000], pa.timestamp("us", "UTC")),
        "decimal": pa.array([Decimal("-123.45"), None, Decimal("0"), Decimal("999999.99")], pa.decimal128(20, 2)),
        "half": pa.array([0.5, None, -2.0, 65504.0], pa.float16()),
    }), compression="zstd", use_dictionary=False, store_schema=False)
    write("int96.parquet", pa.table({"timestamp": pa.array([-1, None, 0, 1_000_000_000_000_000_000], pa.timestamp("ns"))}),
          compression="none", use_dictionary=False, store_schema=False, use_deprecated_int96_timestamps=True)
    for version in (1, 2):
        write(f"zstd_v{version}.parquet", flat_table(), use_dictionary=False,
              compression="zstd", data_page_version=f"{version}.0",
              write_page_checksum=True, store_schema=False)
        write(f"gzip_v{version}.parquet", flat_table(), use_dictionary=False,
              compression="gzip", data_page_version=f"{version}.0",
              write_page_checksum=True, store_schema=False)
    write("byte_stream_split.parquet", flat_table(), use_dictionary=False,
          compression="none", column_encoding={"f32": "BYTE_STREAM_SPLIT", "f64": "BYTE_STREAM_SPLIT"},
          write_page_checksum=True, store_schema=False)
    for encoding in ("DELTA_LENGTH_BYTE_ARRAY", "DELTA_BYTE_ARRAY"):
        write(encoding.lower() + ".parquet", flat_table(), use_dictionary=False,
              compression="none", column_encoding={"i32": "DELTA_BINARY_PACKED", "i64": "DELTA_BINARY_PACKED", "s": encoding},
              write_page_checksum=True, store_schema=False)
    write("delta_fixed.parquet", flat_table(), use_dictionary=False,
          compression="zstd", column_encoding={"flba": "DELTA_BYTE_ARRAY"},
          write_page_checksum=True, store_schema=False)
    for version in (1, 2):
        write(
            f"snappy_v{version}.parquet", flat_table(),
            use_dictionary=False, compression="snappy",
            data_page_version=f"{version}.0", write_page_checksum=True,
            store_schema=False,
        )
    write(
        "dictionary_v2.parquet",
        pa.table({
            "x": pa.array([1, None, 2, 1, 2, None, 1, 2, 1], pa.int64()),
            "s": ["a" * 100, None, "b" * 200, "a" * 100,
                  "c" * 1024, None, "d" * 2048, "c" * 1024, "z"],
        }),
        use_dictionary=True, compression="none", data_page_version="2.0",
        row_group_size=4, write_page_checksum=True, store_schema=False,
    )
    write(
        "plain_crc.parquet",
        pa.table({
            "x": pa.array([1, 2, 3], pa.int32()),
            "f": pa.Array.from_buffers(pa.float32(), 3, [
                None, pa.py_buffer(struct.pack("<III", 0x7F800001, 0xFF800001, 0x80000000)),
            ]),
        }),
        use_dictionary=False, compression="none", write_page_checksum=True,
        store_schema=False, write_statistics=False,
    )
    write(
        "flat_plain.parquet",
        flat_table(),
        use_dictionary=False,
        compression="none",
        data_page_version="1.0",
        write_statistics=True,
        store_schema=False,
    )
    write(
        "nested.parquet",
        pa.table(
            {
                "list_i32": pa.array([[1, 2], None, [], [3, None, 4]], pa.list_(pa.int32())),
                "point": pa.array(
                    [{"x": 1.0, "y": None}, None, {"x": 3.0, "y": 4.0}, {"x": None, "y": 6.0}],
                    pa.struct([("x", pa.float64()), ("y", pa.float64())]),
                ),
            }
        ),
        use_dictionary=False,
        compression="none",
        store_schema=False,
    )


if __name__ == "__main__":
    main()
