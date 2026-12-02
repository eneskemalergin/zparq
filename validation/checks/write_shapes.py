"""Writes small Parquet files that differ in as much as their writers allow.

    peer-python -B write_shapes.py [--clickhouse BIN] DIR

Four writers take part: PyArrow, DuckDB, Polars, and ClickHouse. Between them the files
hold every type and nesting each can write, every codec, encoding, and page version, page
indexes, page checksums, and bloom filters, and the shapes at the edges: no rows, one row,
only nulls, one value throughout, a row group for every few rows, a list longer than a
page, and names and text beyond ASCII. Most are under 64 KiB, so they also serve as the
files that the fuzzer damages.

The data comes from fixed seeds. oracles.py conformance compares what zparq reads from the
files with parquet-rs, against the outcomes in shapes/expected.tsv. A file's name says its
writer, its table, and how it was written. A file with columns-only in its name holds what
zparq reads by column but does not export as Arrow or write: decimal256, intervals, a
column of the null type, and a column without a name.

A few Arrow IPC files are written beside them, for the fuzzer.
"""

import argparse
import datetime
import decimal
import math
import os
from pathlib import Path
import random
import subprocess
import sys

os.environ.setdefault("POLARS_MAX_THREADS", "1")

import duckdb  # noqa: E402
import polars as pl  # noqa: E402
import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

CODECS = ("none", "snappy", "gzip", "brotli", "zstd", "lz4")
WORDS = ("", "a", "zinc", "zincate", "zincates", "Ærø", "naïve", "Привет", "Ελλάδα", "עברית", "العربية", "हिन्दी", "ไทย", "日本語", "한국어", "中文字符",
         "👩‍👩‍👧", "e\u0301", "\u202eabc", "\ufeff", "nul\0inside", "tab\tnew\nline", '"quoted"', "𝔘𝔫𝔦", "\U0010ffff", "x" * 70)
EPOCH = datetime.date(1970, 1, 1)
UTC = datetime.timezone.utc


def some(rng, count, make, nulls=0.2):
    return [None if rng.random() < nulls else make() for _ in range(count)]


def integers(rng, bits, signed=True):
    low, high = (-(1 << bits - 1), (1 << bits - 1) - 1) if signed else (0, (1 << bits) - 1)
    return lambda: rng.choice((low, high, 0, 1, rng.randint(low, high), rng.randint(0, 100)))


def doubles(rng):
    return lambda: rng.choice((0.0, -0.0, math.inf, -math.inf, math.nan, 1.5, -2.25, rng.uniform(-1e9, 1e9)))


def scalars(rng, rows):
    """A column of each flat type."""
    word = lambda: rng.choice(WORDS)  # noqa: E731
    raw = lambda size: bytes(rng.getrandbits(8) for _ in range(size))  # noqa: E731
    number = lambda digits: rng.randint(-(10**digits) + 1, 10**digits - 1)  # noqa: E731
    day = lambda: EPOCH + datetime.timedelta(days=rng.randint(-40000, 40000))  # noqa: E731
    columns = {"bool": pa.array(some(rng, rows, lambda: rng.random() < 0.3), pa.bool_())}
    for bits in (8, 16, 32, 64):
        columns[f"int{bits}"] = pa.array(some(rng, rows, integers(rng, bits)), getattr(pa, f"int{bits}")())
        columns[f"uint{bits}"] = pa.array(some(rng, rows, integers(rng, bits, False)), getattr(pa, f"uint{bits}")())
    columns["float32"] = pa.array(some(rng, rows, doubles(rng)), pa.float32())
    columns["float64"] = pa.array(some(rng, rows, doubles(rng)), pa.float64())
    columns["required"] = pa.array([rng.randint(0, 9) for _ in range(rows)], pa.int32())
    columns["string"] = pa.array(some(rng, rows, word), pa.string())
    columns["binary"] = pa.array(some(rng, rows, lambda: raw(rng.randint(0, 20))), pa.binary())
    columns["date"] = pa.array(some(rng, rows, day), pa.date32())
    for unit in ("ms", "us", "ns"):
        columns[f"timestamp_{unit}"] = pa.array(some(rng, rows, lambda: rng.randint(-(10**12), 10**12)), pa.timestamp(unit))
    columns["timestamp_utc"] = pa.array(some(rng, rows, lambda: rng.randint(-(10**15), 10**15)), pa.timestamp("us", "UTC"))
    columns["decimal_9_2"] = pa.array(some(rng, rows, lambda: decimal.Decimal(number(9)).scaleb(-2)), pa.decimal128(9, 2))
    columns["decimal_18_0"] = pa.array(some(rng, rows, lambda: decimal.Decimal(number(18))), pa.decimal128(18, 0))
    columns["decimal_38_10"] = pa.array(some(rng, rows, lambda: decimal.Decimal(number(28)).scaleb(-10)), pa.decimal128(38, 10))
    return columns


def arrow_scalars(rng, rows):
    """The flat types that only Arrow writes here."""
    raw = lambda size: bytes(rng.getrandbits(8) for _ in range(size))  # noqa: E731
    return {
        "float16": pa.array(some(rng, rows, lambda: rng.choice((0.0, -0.0, math.inf, math.nan, 0.5, 1024.0))), pa.float16()),
        "fixed_1": pa.array(some(rng, rows, lambda: raw(1)), pa.binary(1)),
        "fixed_5": pa.array(some(rng, rows, lambda: raw(5)), pa.binary(5)),
        "fixed_16": pa.array(some(rng, rows, lambda: raw(16)), pa.binary(16)),
        "time32_ms": pa.array(some(rng, rows, lambda: rng.randint(0, 86_399_999)), pa.time32("ms")),
        "time64_us": pa.array(some(rng, rows, lambda: rng.randint(0, 86_399_999_999)), pa.time64("us")),
        "time64_ns": pa.array(some(rng, rows, lambda: rng.randint(0, 86_399_999_999_999)), pa.time64("ns")),
        "date64": pa.array(some(rng, rows, lambda: rng.randint(-40000, 40000) * 86_400_000), pa.date64()),
        "large_string": pa.array(some(rng, rows, lambda: rng.choice(WORDS)), pa.large_string()),
        "string_view": pa.array(some(rng, rows, lambda: rng.choice(WORDS)), pa.string_view()),
        "dictionary": pa.array(some(rng, rows, lambda: rng.choice(WORDS[:6])), pa.string()).dictionary_encode(),
    }


def nested(rng, rows):
    """Lists, structs, and maps in each other, with nulls and empties at every depth."""
    word = lambda: rng.choice(WORDS[:12])  # noqa: E731
    short = lambda make, nulls=0.2: some(rng, rng.choice((0, 0, 1, 2, 7)), make, nulls)  # noqa: E731
    point = pa.struct([("x", pa.float64()), ("label", pa.string())])
    make_point = lambda: {"x": rng.choice((None, rng.uniform(-1, 1))), "label": rng.choice((None, word()))}  # noqa: E731
    return {
        "id": pa.array(range(rows), pa.int64()),
        "list_int": pa.array(some(rng, rows, lambda: short(lambda: rng.randint(-9, 9))), pa.list_(pa.int32())),
        "list_text": pa.array(some(rng, rows, lambda: short(word)), pa.list_(pa.string())),
        "list_list": pa.array(some(rng, rows, lambda: short(lambda: short(lambda: rng.randint(0, 5)))), pa.list_(pa.list_(pa.int64()))),
        "struct": pa.array(some(rng, rows, make_point), point),
        "list_struct": pa.array(some(rng, rows, lambda: short(make_point)), pa.list_(point)),
        "struct_list": pa.array(some(rng, rows, lambda: {"tags": rng.choice((None, short(word))), "n": rng.randint(0, 9)}),
                                pa.struct([("tags", pa.list_(pa.string())), ("n", pa.int32())])),
        "map": pa.array(some(rng, rows, lambda: [(f"k{i}", rng.choice((None, i * 10))) for i in range(rng.choice((0, 1, 3)))]), pa.map_(pa.string(), pa.int64())),
        "deep": pa.array(some(rng, rows, lambda: {"a": {"b": {"c": rng.choice((None, 7))}}}), pa.struct([("a", pa.struct([("b", pa.struct([("c", pa.int32())]))]))])),
    }


def edges(rng):
    """Tables whose shape is the point, by name."""
    base = scalars(rng, 1)
    few = {name: base[name] for name in ("bool", "int64", "float64", "string", "decimal_9_2")}
    list_type, struct_type = pa.list_(pa.int32()), pa.struct([("a", pa.int32()), ("b", pa.list_(pa.string()))])
    kinds = {**{name: column.type for name, column in few.items()}, "list": list_type, "struct": struct_type}
    return {
        "no-rows": pa.table({name: pa.array([], kind) for name, kind in kinds.items()}),
        "one-row": pa.table({**few, "list": pa.array([[1, None, 3]], list_type), "struct": pa.array([{"a": 1, "b": []}], struct_type)}),
        "all-null": pa.table({name: pa.nulls(3000, kind) for name, kind in kinds.items()}),
        "constant": pa.table({"int": pa.array([7] * 5000), "text": pa.array(["same"] * 5000), "flag": pa.array([True] * 5000), "list": pa.array([[1, 2]] * 5000, list_type)}),
        "sorted": pa.table({"up": pa.array(range(4000)), "down": pa.array(range(4000, 0, -1), pa.int32()), "text": pa.array([f"key-{i:06}" for i in range(4000)]),
                            "steps": pa.array([i // 500 for i in range(4000)], pa.int16()), "late_nulls": pa.array([i if i < 2000 else None for i in range(4000)])}),
        "long-values": pa.table({"text": pa.array(["é" * 60_000, None, "", "z" * 131_073, "short"]), "blob": pa.array([b"\0" * 100_000, b"\xff" * 65_536, None, b"", b"1"])}),
        "long-lists": pa.table({"list": pa.array([[], [i % 100 for i in range(20_000)], None, [1], [None] * 9000], list_type),
                                "text": pa.array([["a"] * 3000, [], ["b", None] * 2000, None, [""]], pa.list_(pa.string()))}),
        "wide": pa.table({f"c{i:03}": pa.array([i, None, -i], pa.int32()) for i in range(300)}),
        "names": pa.table({name: pa.array([1, None, 3]) for name in ("with.dot", "with space", "日本", 'say "hi"', "a\\b", "Case", "case", "list", "element")}),
    }


def with_columns(table, *names):
    return table.select([name for name in table.column_names if name in names])


def write_pyarrow(directory, tables):
    def write(name, table, **options):
        pq.write_table(table, directory / f"pyarrow-{name}.parquet", **{"compression": "none", **options})

    flat, nesting = tables["flat"], tables["nested"]
    for number, codec in enumerate(CODECS):
        for version in ("1.0", "2.0"):
            odd = (number + (version == "2.0")) % 2 == 1
            common = dict(compression=codec, data_page_version=version, use_dictionary=odd, write_page_index=odd, write_page_checksum=not odd,
                          data_page_size=1024 if odd else 1 << 20, write_batch_size=64, row_group_size=100 if odd else 1000)
            write(f"flat-{codec}-v{version[0]}", flat, **common)
            write(f"nested-{codec}-v{version[0]}", nesting, **common)
    kinds = {name: flat.schema.field(name).type for name in flat.column_names}
    fixed_width = [name for name, kind in kinds.items() if pa.types.is_floating(kind) or pa.types.is_fixed_size_binary(kind) or pa.types.is_decimal(kind)
                   or pa.types.is_integer(kind) or pa.types.is_temporal(kind)]
    whole = [name for name, kind in kinds.items() if pa.types.is_integer(kind) or pa.types.is_temporal(kind)]
    text = [name for name, kind in kinds.items() if name in ("string", "binary", "large_string")]
    encodings = {
        "plain": {},
        "delta-integers": dict.fromkeys(whole, "DELTA_BINARY_PACKED"),
        "split": dict.fromkeys(fixed_width, "BYTE_STREAM_SPLIT"),
        "delta-length": dict.fromkeys(text, "DELTA_LENGTH_BYTE_ARRAY"),
        "delta-bytes": dict.fromkeys(text + [name for name, kind in kinds.items() if pa.types.is_fixed_size_binary(kind)], "DELTA_BYTE_ARRAY"),
        "boolean-runs": {"bool": "RLE"},
    }
    for name, chosen in encodings.items():
        for version in ("1.0", "2.0"):
            write(f"encoding-{name}-v{version[0]}", flat, use_dictionary=False, column_encoding=chosen or None, data_page_version=version, data_page_size=2048,
                  write_batch_size=100, compression="zstd" if version == "2.0" else "none", write_page_index=True)
    write("dictionary-falls-back", flat, dictionary_pagesize_limit=256, data_page_size=512, write_batch_size=32)
    write("int96", with_columns(flat, "required", "timestamp_ms", "timestamp_us", "timestamp_ns"), use_deprecated_int96_timestamps=True)
    write("decimals-as-integers", with_columns(flat, "decimal_9_2", "decimal_18_0", "decimal_38_10"), store_decimal_as_integer=True)
    write("format-1.0", with_columns(flat, "bool", "int32", "uint32", "float64", "string", "timestamp_ms"), version="1.0")
    write("old-lists", nesting, use_compliant_nested_type=False)
    write("no-arrow-schema", flat, store_schema=False)
    write("no-statistics", flat, write_statistics=False)
    rng = random.Random(21)
    wide = pa.array(some(rng, 200, lambda: decimal.Decimal(rng.randint(-(10**45), 10**45)).scaleb(-5, decimal.Context(prec=60))), pa.decimal256(60, 5))
    write("columns-only", pa.table({"decimal256": wide, "null": pa.nulls(200), "": pa.array(range(200))}), data_page_size=512, write_batch_size=20)
    for name, table in tables["edges"].items():
        write(f"{name}-v1", table, compression="snappy", write_page_checksum=True)
        write(f"{name}-v2", table, compression="zstd", data_page_version="2.0", data_page_size=1024, write_batch_size=50, write_page_index=True)
    write("many-groups", with_columns(flat, "bool", "int64", "string", "float32").slice(0, 150), row_group_size=2, write_page_index=True)


def write_ipc(directory, tables):
    """Arrow IPC files and streams, which the fuzzer damages: every kind of buffer that zparq
    reads from IPC (views, dictionaries, 64-bit offsets, nesting), plain and compressed."""
    for name, table in (("flat", tables["flat"].slice(0, 60)), ("nested", tables["nested"].slice(0, 60))):
        for codec in (None, "lz4", "zstd"):
            for kind, new in (("file", pa.ipc.new_file), ("stream", pa.ipc.new_stream)):
                with new(directory / f"pyarrow-{name}-{codec or 'none'}-{kind}.arrow", table.schema, options=pa.ipc.IpcWriteOptions(compression=codec)) as writer:
                    writer.write_table(table, max_chunksize=25)


def write_duckdb(directory, tables):
    connection = duckdb.connect()
    connection.execute("SET threads=1")
    plain = pa.table({name: column for name, column in zip(tables["flat"].column_names, tables["flat"].columns) if name in tables["scalars"]})
    sources = {"flat": plain, "nested": tables["nested"], **{name: table for name, table in tables["edges"].items() if name not in ("names", "wide")}}
    codecs = {"none": "uncompressed", "lz4": "lz4_raw"}
    for name, table in sources.items():
        connection.register("source", table)
        for number, codec in enumerate(CODECS if name in ("flat", "nested") else ("snappy", "zstd")):
            version = "V2" if number % 2 else "V1"
            target = directory / f"duckdb-{name}-{codec}-{version.lower()}.parquet"
            connection.execute(f"COPY source TO '{target}' (FORMAT parquet, COMPRESSION {codecs.get(codec, codec)}, PARQUET_VERSION {version}, ROW_GROUP_SIZE 2048)")
        connection.unregister("source")
    target = directory / "duckdb-types.parquet"
    connection.execute(f"""COPY (SELECT i::HUGEINT AS huge, ('00000000-0000-0000-0000-' || lpad(i::VARCHAR, 12, '0'))::UUID AS id, '{{"a": 1}}'::JSON AS document,
        (CASE WHEN i % 3 = 0 THEN 'low' ELSE 'high' END)::ENUM('low', 'high') AS level, TIME '01:02:03.000004' AS clock, repeat('01', i::INT % 5 + 1)::BIT::VARCHAR AS bits,
        TIMESTAMPTZ '2024-01-01 00:00:00+00' AS moment FROM range(200) t(i)) TO '{target}' (FORMAT parquet)""")
    connection.execute(f"COPY (SELECT to_days(i::INT) AS span FROM range(200) t(i)) TO '{directory / 'duckdb-columns-only.parquet'}' (FORMAT parquet)")


def write_polars(directory, tables):
    keep = [name for name in tables["scalars"] if name != "binary"]
    sources = {"flat": tables["flat"].select(keep), "nested": tables["nested"].drop_columns(["map"]),
               **{name: table for name, table in tables["edges"].items() if name not in ("wide",)}}
    codecs = {"none": "uncompressed"}
    for name, table in sources.items():
        frame = pl.from_arrow(table)
        for number, codec in enumerate(CODECS if name in ("flat", "nested") else ("lz4", "zstd")):
            frame.write_parquet(directory / f"polars-{name}-{codec}.parquet", compression=codecs.get(codec, codec), statistics=number % 2 == 0,
                                row_group_size=None if number % 2 else 100, data_page_size=2048 if number % 2 else None)


CLICKHOUSE_TYPES = """flag Bool, i8 Int8, u8 Nullable(UInt8), i16 Int16, u16 UInt16, i32 Nullable(Int32), u32 UInt32, i64 Int64, u64 Nullable(UInt64), f32 Float32,
    f64 Nullable(Float64), text String, note Nullable(String), code LowCardinality(String), fixed FixedString(7), day Date32, second DateTime(\\'UTC\\'),
    micro DateTime64(6, \\'UTC\\'), nano DateTime64(9, \\'UTC\\'), price Decimal(9, 2), total Nullable(Decimal(18, 4)), big Decimal(38, 10), id UUID, address IPv6"""
CLICKHOUSE_NESTED = """id UInt32, list Array(Nullable(Int32)), texts Array(String), lists Array(Array(Int16)), pair Tuple(a Int32, b Nullable(String)),
    pairs Array(Tuple(a Int32, b String)), map Map(String, Int64)"""


def write_clickhouse(directory, binary):
    statements = []

    def write(name, types, rows, **settings):
        chosen = ", ".join(f"output_format_parquet_{key} = {value!r}" for key, value in settings.items())
        statements.append(f"INSERT INTO FUNCTION file('clickhouse-{name}.parquet', 'Parquet') SELECT * FROM generateRandom('{types}', 7, 12, 5) LIMIT {rows} "
                          f"SETTINGS engine_file_truncate_on_insert = 1, {chosen}")

    for number, codec in enumerate(CODECS):
        for name, types in (("flat", CLICKHOUSE_TYPES), ("nested", CLICKHOUSE_NESTED)):
            write(f"{name}-{codec}", types, 250, compression_method=codec, data_page_size=1024 if number % 2 else 1 << 20,
                  write_page_index=1, write_bloom_filter=number % 2, row_group_size=100 if number % 3 == 0 else 1000)
    write("flat-format-1", CLICKHOUSE_TYPES, 100, version="1.0", compression_method="none")
    subprocess.run([str(binary), "--multiquery", "--query", ";\n".join(statements)], check=True, cwd=directory, timeout=60)


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--clickhouse", type=Path)
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    directory = args.directory.resolve()
    rng = random.Random(20)
    rows = 260
    common = scalars(rng, rows)
    flat = {**common, **arrow_scalars(rng, rows)}
    schema = pa.schema([pa.field(name, column.type, nullable=name != "required") for name, column in flat.items()])
    tables = {"scalars": list(common), "flat": pa.table(flat, schema=schema), "nested": pa.table(nested(rng, 400)), "edges": edges(rng)}
    write_pyarrow(directory, tables)
    write_ipc(directory, tables)
    write_duckdb(directory, tables)
    write_polars(directory, tables)
    if args.clickhouse:
        write_clickhouse(directory, args.clickhouse.resolve())
    files = [*directory.glob("*.parquet"), *directory.glob("*.arrow")]
    print(f"files={len(files)} bytes={sum(path.stat().st_size for path in files)}")


if __name__ == "__main__":
    sys.exit(main())
