"""Writes Parquet files of random tables by PyArrow, DuckDB, Polars, and parquet-rs, under random options.

    random_files.py --directory DIR --seed N --parquet-rs-table BIN [--cases N] [--part K/N]

The seed and the number of a case, which its file names, make it again. The table of each file stands
beside it as `.arrow`, for files that no other reader gets right. The tables are written in
processes of their own, since a fault of a writer can damage the memory of its process.
"""

import argparse
import decimal
from pathlib import Path
import random
import struct
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).parent))  # python -I leaves it out
from single_thread import connect, duckdb  # before Polars
import polars as pl
import pyarrow as pa
import pyarrow.ipc as ipc
import pyarrow.parquet as pq

LEAVES = [
    pa.bool_(), pa.int8(), pa.int16(), pa.int32(), pa.int64(), pa.uint8(), pa.uint16(), pa.uint32(), pa.uint64(),
    pa.float16(), pa.float32(), pa.float64(), pa.date32(), pa.date64(), pa.time32("s"), pa.time32("ms"), pa.time64("us"),
    pa.time64("ns"), pa.string(), pa.large_string(), pa.string_view(), pa.binary(), pa.large_binary(), pa.binary_view(), pa.null(),
]
UNITS = {"s": 1, "ms": 10**3, "us": 10**6, "ns": 10**9}
ALPHABETS = ["ab", "0123456789", "abcdefghijklmnopqrstuvwxyz ", "äöüß€漢字🙂abc"]


def leaf_type(draw):
    kind = draw.randrange(len(LEAVES) + 10)
    if kind < len(LEAVES):
        return LEAVES[kind]
    if kind < len(LEAVES) + 3:
        return pa.timestamp(draw.choice(list(UNITS)), draw.choice([None, "UTC", "Europe/Berlin"]))
    if kind < len(LEAVES) + 6:
        precision = draw.randint(1, 38)
        return pa.decimal128(precision, draw.randint(0, precision))
    if kind < len(LEAVES) + 8:
        return pa.dictionary(draw.choice([pa.int8(), pa.int32()]), draw.choice([pa.string(), pa.binary(), pa.int64(), pa.float64()]))
    return pa.binary(draw.randint(1, 20))


def field_type(draw, writer, depth):
    """A leaf, or a struct, a list, or a map of types with one level less."""
    if depth == 0 or draw.random() < 0.55:
        # Only parquet-rs writes ALP, the encoding of floating-point numbers.
        if writer == "parquet-rs" and draw.random() < 0.4:
            return draw.choice([pa.float32(), pa.float64()])
        kind = leaf_type(draw)
        # DuckDB cuts nanoseconds or writes them as text, and in a struct with nulls it writes
        # bytes of a fixed width that belong to no row.
        while writer == "duckdb" and (getattr(kind, "unit", None) == "ns" or pa.types.is_fixed_size_binary(kind)):
            kind = leaf_type(draw)
        return kind

    def child(name):
        kind = field_type(draw, writer, depth - 1)
        return pa.field(name, kind, draw.random() < 0.6 or pa.types.is_null(kind))

    shape = draw.randrange(4)
    if shape == 0:
        return pa.struct([child(name) for name in "abc"[:draw.randint(1, 3)]])
    if shape == 3:
        return pa.map_(draw.choice([pa.string(), pa.binary(), pa.int32(), pa.int64()]), child("value"))
    return (pa.list_ if shape == 1 else pa.large_list)(child("element"))


class Values:
    """Values of one leaf: a few that come again, numbers that go up, or any."""

    def __init__(self, draw, kind):
        self.draw, self.kind, self.last = draw, kind, 0
        self.rises = draw.random() < 0.2
        self.long = draw.random() < 0.1
        # Many timestamps are whole seconds, which every unit holds.
        self.whole = draw.random() < 0.5
        self.few = None if self.rises or draw.random() < 0.5 else [self.fresh() for _ in range(draw.choice([1, 2, 5, 40, 300]))]

    def next(self):
        return self.draw.choice(self.few) if self.few else self.fresh()

    def integer(self, low, high):
        draw = self.draw
        if self.rises:
            self.last += draw.choice([0, 1, 1, 1, 7, 1000])
            return max(low, min(high, self.last))
        shape = draw.randrange(6)
        if shape == 0:
            return draw.choice([low, high])
        return draw.randint(max(low, -100), min(high, 100)) if shape < 3 else draw.randint(low, high)

    def text(self):
        draw = self.draw
        if self.rises:
            self.last += 1
            return f"key{self.last:08d}"
        if self.long:
            return draw.choice(draw.choice(ALPHABETS)) * draw.choice([200, 3000])
        letters = draw.choice(ALPHABETS)
        return "".join(draw.choice(letters) for _ in range(draw.choice([0, 1, 3, 8, 12, 13, 40])))

    def fresh(self):
        """A value of the type. Dates and times are their integers."""
        draw, kind, types = self.draw, self.kind, pa.types
        if types.is_boolean(kind):
            return draw.random() < 0.5
        if types.is_unsigned_integer(kind):
            return self.integer(0, 2**kind.bit_width - 1)
        if types.is_integer(kind):
            return self.integer(-(2 ** (kind.bit_width - 1)), 2 ** (kind.bit_width - 1) - 1)
        if types.is_floating(kind):
            letter = {16: "e", 32: "f", 64: "d"}[kind.bit_width]
            if self.rises or draw.random() < 0.5:
                return struct.unpack(letter, struct.pack(letter, self.integer(-60000, 60000) / draw.choice([4, 100, 100])))[0]
            return struct.unpack(letter, draw.randbytes(kind.bit_width // 8))[0]
        if types.is_decimal(kind):
            most = 10**kind.precision - 1
            return decimal.Decimal(self.integer(-most, most)).scaleb(-kind.scale)
        if types.is_date32(kind):
            return self.integer(-700_000, 2_900_000)
        if types.is_date64(kind):
            return 86_400_000 * self.integer(-700_000, 2_900_000)
        if types.is_time(kind):
            return self.integer(0, 86_400 * UNITS[kind.unit] - 1)
        if types.is_timestamp(kind):
            unit = UNITS[kind.unit]
            return unit * self.integer(-2 * 10**9, 4 * 10**9) if self.whole else self.integer(-2 * 10**9 * unit, 4 * 10**9 * unit)
        if types.is_fixed_size_binary(kind):
            return draw.randbytes(kind.byte_width)
        if kind in (pa.string(), pa.large_string(), pa.string_view()):
            return self.text()
        return self.text().encode() if draw.random() < 0.7 else draw.randbytes(draw.choice([0, 1, 5, 16, 17, 60]))


def random_array(draw, kind, length, nullable):
    types = pa.types
    if types.is_null(kind):
        return pa.nulls(length)
    share = draw.choice([0, 0, 0.05, 0.5, 0.95]) if nullable else 0
    absent = [draw.random() < share for _ in range(length)]
    if types.is_dictionary(kind):
        values = random_array(draw, kind.value_type, draw.randint(1, 20), False)
        return pa.DictionaryArray.from_arrays(pa.array([None if gone else draw.randrange(len(values)) for gone in absent], kind.index_type), values)
    mask = pa.array(absent, pa.bool_()) if share else None
    if types.is_struct(kind):
        return pa.StructArray.from_arrays([random_array(draw, field.type, length, field.nullable) for field in kind], fields=list(kind), mask=mask)
    if types.is_nested(kind):
        longest, ends = draw.choice([1, 3, 8]), [0]
        for gone in absent:
            ends.append(ends[-1] + (0 if gone else draw.randint(0, longest)))
        offsets = pa.array(ends, pa.int64() if types.is_large_list(kind) else pa.int32())
        if types.is_map(kind):
            return pa.MapArray.from_arrays(offsets, random_array(draw, kind.key_type, ends[-1], False), random_array(draw, kind.item_type, ends[-1], kind.item_field.nullable), type=kind, mask=mask)
        values = random_array(draw, kind.value_type, ends[-1], kind.value_field.nullable)
        return (pa.LargeListArray if types.is_large_list(kind) else pa.ListArray).from_arrays(offsets, values, type=kind, mask=mask)
    source = Values(draw, kind)
    values = [None if gone else source.next() for gone in absent]
    if types.is_temporal(kind):
        return pa.array(values, pa.int32() if kind.bit_width == 32 else pa.int64()).cast(kind)
    return pa.array(values, kind)


def value_encodings(kind):
    """The encodings that PyArrow writes a type with."""
    types = pa.types
    if types.is_boolean(kind):
        return ["PLAIN", "RLE"]
    if types.is_fixed_size_binary(kind):
        return ["PLAIN", "BYTE_STREAM_SPLIT", "DELTA_BYTE_ARRAY"]
    if types.is_floating(kind):
        return ["PLAIN", "BYTE_STREAM_SPLIT"]
    if types.is_integer(kind) or types.is_temporal(kind):
        return ["PLAIN", "BYTE_STREAM_SPLIT", "DELTA_BINARY_PACKED"]
    if kind in (pa.string(), pa.large_string(), pa.binary(), pa.large_binary()):
        return ["PLAIN", "DELTA_LENGTH_BYTE_ARRAY", "DELTA_BYTE_ARRAY"]
    return ["PLAIN"]


def write_pyarrow(draw, table, path):
    options = {
        "compression": draw.choice(["none", "snappy", "gzip", "brotli", "zstd", "lz4"]),
        "version": draw.choice(["1.0", "2.4", "2.6", "2.6"]),
        "data_page_version": draw.choice(["1.0", "2.0"]),
        "data_page_size": draw.choice([1, 100, 2000, 20_000, 2**20]),
        "dictionary_pagesize_limit": draw.choice([1, 50, 1000, 2**20]),
        "write_batch_size": draw.choice([1, 13, 100, 1024]),
        "row_group_size": draw.choice([100, 1000, 10**6] + [1, 7] * (table.num_rows < 200)),
    }
    for name, share in (("write_statistics", 0.8), ("write_page_index", 0.5), ("write_page_checksum", 0.3), ("store_schema", 0.5), ("use_compliant_nested_type", 0.7), ("store_decimal_as_integer", 0.3)):
        options[name] = draw.random() < share
    if draw.random() < 0.2:
        options["use_deprecated_int96_timestamps"] = True
    elif draw.random() < 0.2:
        options["coerce_timestamps"] = draw.choice(["ms", "us"])
    if draw.random() < 0.5:
        options["use_dictionary"] = False
        options["column_encoding"] = {field.name: draw.choice(value_encodings(field.type)) for field in table.schema if not pa.types.is_nested(field.type) and not pa.types.is_dictionary(field.type)}
    pq.write_table(table, path, **options)
    return options


def write_duckdb(draw, table, path):
    options = {
        "COMPRESSION": draw.choice(["uncompressed", "snappy", "gzip", "zstd", "lz4_raw", "brotli"]),
        "PARQUET_VERSION": draw.choice(["V1", "V2"]),
        "ROW_GROUP_SIZE": draw.choice([100, 2048, 122_880]),
        "DICTIONARY_SIZE_LIMIT": draw.choice([1, 10, 1000]),
    }
    connection = connect()
    connection.register("source", table)
    connection.execute(f"COPY source TO '{path}' (FORMAT PARQUET, {', '.join(f'{name} {value}' for name, value in options.items())})")
    connection.close()
    return options


def write_polars(draw, table, path):
    options = {
        "compression": draw.choice(["uncompressed", "snappy", "gzip", "brotli", "zstd", "lz4"]),
        "statistics": draw.random() < 0.7,
        "row_group_size": draw.choice([50, 1000, 10**6]),
        "data_page_size": draw.choice([100, 5000, 2**20]),
    }
    pl.from_arrow(table).write_parquet(path, **options)
    return options


def write_parquet_rs(draw, table, path):
    """By way of a file of PyArrow, since the program copies a file."""
    options = ["--codec", draw.choice(["uncompressed", "snappy", "gzip", "brotli", "zstd", "lz4_raw"]), "--group-rows", str(draw.choice([100, 1000, 10**6])), "--page-rows", str(draw.choice([1, 20, 1000, 20_000]))]
    options += ["--v2"] * draw.choice([0, 1]) + ["--alp"] * draw.choice([0, 1])
    source = path.with_suffix(".source")
    pq.write_table(table, source)
    done = subprocess.run([PARQUET_RS_TABLE, source, path, *options], capture_output=True, check=False)
    source.unlink()
    if done.returncode:
        raise OSError(done.stderr.decode())
    return options


PARQUET_RS_TABLE = None
WRITERS = {"pyarrow": write_pyarrow, "duckdb": write_duckdb, "polars": write_polars, "parquet-rs": write_parquet_rs}
# What a writer raises for a type, a value, or an option that it does not write.
REFUSALS = (pa.ArrowException, duckdb.Error, pl.exceptions.PolarsError, pl.exceptions.PanicException, NotImplementedError, OverflowError, OSError)


def write_cases(directory, seed, numbers):
    decimal.getcontext().prec = 40
    for number in numbers:
        draw = random.Random(f"{seed}:{number}")
        writer = draw.choice(["pyarrow", "pyarrow", "duckdb", "polars", "parquet-rs"])
        length = draw.choice([0, 1, 9, 50, 300, 300, 1000, 3000])
        fields = []
        for name in "xyz"[:draw.randint(1, 3)]:
            kind = field_type(draw, writer, draw.randint(0, 3))
            fields.append(pa.field(name, kind, draw.random() < 0.7 or pa.types.is_null(kind)))
        table = pa.Table.from_arrays([random_array(draw, field.type, length, field.nullable) for field in fields], schema=pa.schema(fields))
        path = directory / f"{number}-{writer}.parquet"
        with ipc.new_file(path.with_suffix(".arrow"), table.schema) as sink:
            sink.write_table(table)
        # A writer that crashes leaves a part of its file, which must not count as one.
        begun = path.with_suffix(".part")
        try:
            options = WRITERS[writer](draw, table, begun)
        except REFUSALS:
            begun.unlink(missing_ok=True)
            continue
        begun.rename(path)
        print(f"{path.name}\t{options}\t{str(table.schema.remove_metadata())!r}", flush=True)


def main():
    global PARQUET_RS_TABLE
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--directory", required=True, type=Path)
    parser.add_argument("--seed", required=True)
    parser.add_argument("--parquet-rs-table", required=True)
    parser.add_argument("--cases", type=int, default=500)
    parser.add_argument("--part", default="0/1", help="K/N: every Nth case from the Kth on")
    parser.add_argument("--write", action="store_true", help="writes in this process")
    args = parser.parse_args()
    PARQUET_RS_TABLE = args.parquet_rs_table
    part, parts = map(int, args.part.split("/"))
    if args.write:
        write_cases(args.directory, args.seed, range(part, args.cases, parts))
        return 0
    args.directory.mkdir(parents=True, exist_ok=True)
    # As many processes as there are blocks, so a crash loses the rest of its block alone.
    blocks, crashes = 8, 0
    for block in range(blocks):
        done = subprocess.run([sys.executable, "-B", __file__, "--write", *sys.argv[1:], "--part", f"{part + parts * block}/{parts * blocks}"], check=False)
        if done.returncode == 1:
            return 1
        crashes += done.returncode != 0
    counts = [len(list(args.directory.glob(f"*-{writer}.parquet"))) for writer in WRITERS]
    print(f"files={sum(counts)} crashes_of_a_writer={crashes}")
    return 0 if all(counts) else 1


if __name__ == "__main__":
    sys.exit(main())
