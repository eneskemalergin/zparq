"""Write the small Parquet fixtures that the zparq unit tests embed.

Run with the pinned peer Python (PyArrow 25.0.1 and DuckDB 1.5.5) from the
repository root:

    tools/bin/peer-python tools/fixtures.py [DIRECTORY]

The fixtures go to tests/data unless DIRECTORY is given. Each fixture is
written with fixed writer options so the bytes are stable for a given writer
version. The tests assert values that the named writer produced, not values a
zparq writer produced.
"""

import os
from decimal import Decimal
import struct
import sys

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
output_dir = os.path.join(ROOT, "tests", "data")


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


def dictionary_fallback_table() -> pa.Table:
    """Strings whose dictionary overflows part-way through a chunk, so the
    chunk ends in PLAIN pages, with nulls, a run of nulls, and repeated values."""
    rows = 3000
    url = [None if 1200 <= i < 1700 or i % 7 == 0 else
           f"u{i * 2654435761 % 100003:05d}/{i}" for i in range(rows)]
    tag = [None if i % 4 == 1 else ("red", "green", "blue", "été", "")[i * 3 % 5] for i in range(rows)]
    raw = [None if i % 11 == 0 else bytes([i % 251, (i // 251) % 251]) * (1 + i % 3) for i in range(rows)]
    return pa.table({
        "url": pa.array(url, pa.string()),
        "tag": pa.array(tag, pa.string()),
        "raw": pa.array(raw, pa.binary()),
        "n": pa.array(range(rows), pa.int32()),
    })


def pruning_table() -> pa.Table:
    """Sorted ids, a key that changes every 100 rows with nulls and one
    all-null run, and a nested list, in three row groups of 1000 rows whose
    pages are about 2 KiB. Each id n carries the name "n<n>"."""
    rows = 3000
    key = [None if 1000 <= i < 1100 or i % 9 == 0 else (i // 100) % 40 for i in range(rows)]
    tags = [None if i % 13 == 0 else ([i % 3] if i % 4 else [i, None]) for i in range(rows)]
    return pa.table({
        "id": pa.array(range(rows), pa.int64()),
        "key": pa.array(key, pa.int32()),
        "name": pa.array([f"n{i}" for i in range(rows)], pa.string()),
        "tags": pa.array(tags, pa.list_(pa.int32())),
    })


def float_order_table() -> pa.Table:
    """Doubles with infinities, both zeros, and NaN of either sign, in row
    groups of four rows. The middle group holds only NaN, so its statistics
    carry no number."""
    nan = float("nan")
    values = [
        float("-inf"), -0.0, nan, 1.0,
        nan, -nan, nan, nan,
        0.0, float("inf"), nan, 2.0,
    ]
    return pa.table({
        "id": pa.array(range(12), pa.int64()),
        "d": pa.array(values, pa.float64()),
    })


def case_types_table() -> pa.Table:
    """Leaf types that the other fixtures hold only at the top level, here
    inside nesting: BOOLEAN, int8, uint16, and fixed-size binary in a nullable
    struct, a list of BOOLEAN, and a map whose values are lists. Also decimals
    stored as INT32 and INT64."""
    record = pa.struct([("flag", pa.bool_()), ("small", pa.int8()), ("word", pa.uint16()), ("code", pa.binary(3))])
    return pa.table({
        "rec": pa.array([
            {"flag": True, "small": -128, "word": 65535, "code": b"abc"},
            None,
            {"flag": None, "small": 127, "word": None, "code": None},
            {"flag": False, "small": None, "word": 0, "code": b"xyz"},
        ], record),
        "flags": pa.array([[True, None, False], None, [], [False]], pa.list_(pa.bool_())),
        "groups": pa.array([[("a", [1, 2]), ("b", None)], None, [], [("c", [None, 3]), ("d", [])]],
                           pa.map_(pa.string(), pa.list_(pa.int32()))),
        "d9": pa.array([Decimal("-1234567.89"), None, Decimal("0.01"), Decimal("9999999.99")], pa.decimal128(9, 2)),
        "d18": pa.array([Decimal("-123456789012345.678"), None, Decimal("0.001"), Decimal("999999999999999.999")],
                        pa.decimal128(18, 3)),
    })


def case_dictionary_table() -> pa.Table:
    """Sorted ids, a 7-byte fixed-size binary with a dictionary and nulls, and
    a decimal stored in 4 bytes, over 64 rows. Row i's code is the letter
    A + i % 5 seven times, or null when i % 9 == 4; its price is
    (37 * i - 900) / 1000, or null when i % 6 == 5."""
    rows = 64
    code = [None if i % 9 == 4 else bytes([65 + i % 5]) * 7 for i in range(rows)]
    price = [None if i % 6 == 5 else Decimal(37 * i - 900) / 1000 for i in range(rows)]
    return pa.table({
        "id": pa.array(range(rows), pa.int32()),
        "code": pa.array(code, pa.binary(7)),
        "price": pa.array(price, pa.decimal128(7, 3)),
    })


def write(name: str, table: pa.Table, **options) -> None:
    path = os.path.join(output_dir, name)
    pq.write_table(table, path, **options)
    print(f"wrote {name} ({os.path.getsize(path)} bytes)")


def write_duckdb_copy(source: str, name: str) -> None:
    """Rewrites the fixture `source` with DuckDB and SNAPPY, so the same values
    come from a DuckDB file."""
    path = os.path.join(output_dir, name)
    con = duckdb.connect()
    con.sql(f"COPY (SELECT * FROM read_parquet('{os.path.join(output_dir, source)}')) TO '{path}' (FORMAT parquet, COMPRESSION snappy)")
    print(f"wrote {name} ({os.path.getsize(path)} bytes)")


def write_duckdb_nullable(name: str) -> None:
    """A 64-row DuckDB table with an optional PLAIN column, a dictionary
    column, and a list of dictionary strings with null lists, empty lists, and
    null elements. The column values follow the same formulas as the tests."""
    path = os.path.join(output_dir, name)
    con = duckdb.connect()
    con.sql("""
        CREATE TABLE t AS SELECT
          CASE WHEN i % 5 = 2 THEN NULL ELSE i * 7919 - 1000 END::BIGINT AS id,
          CASE WHEN i % 9 = 4 THEN NULL ELSE ['red', 'green', 'blue', 'amber'][i % 4 + 1] END AS s,
          CASE WHEN i % 7 = 3 THEN NULL WHEN i % 4 = 0 THEN []::VARCHAR[]
               ELSE [('t' || (i % 3)), NULL]::VARCHAR[] END AS tags
        FROM range(64) r(i)
    """)
    con.sql(f"COPY t TO '{path}' (FORMAT parquet, COMPRESSION snappy)")
    print(f"wrote {name} ({os.path.getsize(path)} bytes)")


def main() -> None:
    global output_dir
    if len(sys.argv) > 2:
        sys.exit(__doc__.strip())
    if len(sys.argv) == 2:
        output_dir = sys.argv[1]
    if pa.__version__ != "25.0.1":
        sys.exit(f"expected pyarrow 25.0.1, found {pa.__version__}")
    if duckdb.__version__ != "1.5.5":
        sys.exit(f"expected duckdb 1.5.5, found {duckdb.__version__}")
    write_duckdb_nullable("duckdb_nullable.parquet")
    write("struct_list.parquet", pa.table({
        "s": pa.array([
            {"a": 1, "l": [1, 2]},
            {"a": None, "l": []},
            None,
            {"a": 4, "l": None},
            {"a": 5, "l": [None, 7]},
            {"a": 6, "l": [8]},
        ], pa.struct([("a", pa.int64()), ("l", pa.list_(pa.int32()))])),
    }), use_dictionary=False, store_schema=False)
    # Required children of structs that may be null, so a child is absent with its parent alone.
    required = lambda name, kind: pa.field(name, kind, nullable=False)  # noqa: E731
    child = pa.struct([required("a", pa.list_(required("element", pa.int32()))),
                       required("m", pa.map_(pa.string(), required("value", pa.int64()))),
                       required("t", pa.struct([required("x", pa.int32()), required("l", pa.list_(pa.int32()))]))])
    write("null_parents.parquet", pa.table({
        "s": pa.array([
            {"a": [1, 2], "m": [("k", 3)], "t": {"x": 4, "l": [None, 5]}},
            None,
            {"a": [], "m": [], "t": {"x": 6, "l": []}},
            None,
            {"a": [7], "m": [("p", 8), ("q", 9)], "t": {"x": 10, "l": [11]}},
        ], child),
        "items": pa.array([[{"a": [1], "m": [], "t": {"x": 2, "l": []}}, None], None, [], [None, None],
                           [None, {"a": [], "m": [("r", 3)], "t": {"x": 4, "l": [5]}}]], pa.list_(child)),
    }), use_dictionary=False, store_schema=False)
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
    write("timestamp_units.parquet", pa.table({
        "ms": pa.array([1_000, None, -1, 86_400_000], pa.timestamp("ms")),
        "ms_utc": pa.array([-2_000, None, 0, 1_700_000_000_000], pa.timestamp("ms", "UTC")),
        "us": pa.array([1_500_000, None, -1, 0], pa.timestamp("us")),
        "ns_utc": pa.array([1, None, -1, 1_000_000_000], pa.timestamp("ns", "UTC")),
    }), compression="none", use_dictionary=False, store_schema=False)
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
        "brotli_v1.parquet", flat_table(),
        use_dictionary=False, compression="brotli",
        data_page_version="1.0", write_page_checksum=True,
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
        "dictionary_fallback.parquet",
        dictionary_fallback_table(),
        use_dictionary=True, compression="zstd", data_page_version="1.0",
        dictionary_pagesize_limit=1024, data_page_size=1024, row_group_size=2600,
        write_statistics=False, store_schema=False,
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
    write_duckdb_copy("flat_plain.parquet", "duckdb_flat_plain.parquet")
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
    write(
        "pruning.parquet",
        pruning_table(),
        use_dictionary=False,
        compression="none",
        data_page_version="1.0",
        row_group_size=1000,
        data_page_size=2048,
        write_batch_size=64,
        write_statistics=True,
        write_page_index=True,
        store_schema=False,
    )
    write(
        "float_order.parquet",
        float_order_table(),
        use_dictionary=False,
        compression="none",
        data_page_version="1.0",
        row_group_size=4,
        write_statistics=True,
        write_page_index=True,
        store_schema=False,
    )
    write("case_types.parquet", case_types_table(), use_dictionary=False, compression="none",
          store_decimal_as_integer=True, store_schema=False)
    write("case_dictionary.parquet", case_dictionary_table(), use_dictionary=["code"], compression="none",
          data_page_version="1.0", data_page_size=64, write_batch_size=16, write_statistics=True,
          write_page_index=True, store_schema=False)
    write(
        "empty_row_group.parquet",
        pa.table({
            "a": pa.array([], pa.int32()),
            "l": pa.array([], pa.list_(pa.int32())),
        }),
        store_schema=False,
    )


if __name__ == "__main__":
    main()
