"""Random tables written by PyArrow, DuckDB, and Polars, read by zparq.

A case makes a table of random types and values, writes it with one of the writers under
random options, and reads it with zparq, some rows at a time. That must give the types and
values that PyArrow reads, or where PyArrow fails or reads something else, the table that was
written. The arrays must be valid ones.

The tables are made and written in processes of their own (--write), since a fault of a writer
can damage the memory of its process. The seed and the number of a case make it again (--case).
The directory keeps the files of the cases that failed.
"""

import argparse
import collections
import ctypes as c
import datetime
import decimal
import os
from pathlib import Path
import random
import struct
import subprocess
import sys

from single_thread import connect, duckdb  # before Polars
import polars as pl
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.ipc as ipc
import pyarrow.parquet as pq

from equality import bits_type, plain_type
from interop_check import Stream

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
                return struct.unpack(letter, struct.pack(letter, self.integer(-60000, 60000) / 4))[0]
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


WRITERS = {"pyarrow": write_pyarrow, "duckdb": write_duckdb, "polars": write_polars}
# What a writer raises for a type, a value, or an option that it does not write.
REFUSALS = (pa.ArrowException, duckdb.Error, pl.exceptions.PolarsError, pl.exceptions.PanicException, NotImplementedError, OverflowError, OSError)


def write_cases(directory, seed, numbers):
    """Writes the file of each case, and then its table beside it. A table without a file was
    refused by its writer."""
    decimal.getcontext().prec = 40
    for number in numbers:
        draw = random.Random(f"{seed}:{number}")
        writer = draw.choice(["pyarrow", "pyarrow", "duckdb", "polars"])
        length = draw.choice([0, 1, 9, 50, 300, 300, 1000, 3000])
        fields = []
        for name in "xyz"[:draw.randint(1, 3)]:
            kind = field_type(draw, writer, draw.randint(0, 3))
            fields.append(pa.field(name, kind, draw.random() < 0.7 or pa.types.is_null(kind)))
        table = pa.Table.from_arrays([random_array(draw, field.type, length, field.nullable) for field in fields], schema=pa.schema(fields))
        path = directory / f"{number}-{writer}.parquet"
        try:
            options = WRITERS[writer](draw, table, path)
        except REFUSALS:
            path.unlink(missing_ok=True)
            options = {}
        with ipc.new_file(path.with_suffix(".arrow"), table.schema.with_metadata({"options": repr(options)})) as sink:
            sink.write_table(table)


def bare_type(kind):
    """The type that Parquet stores for `kind`, without the names and the nullability of its
    children, which the writers choose."""
    kind = plain_type(kind)
    if pa.types.is_struct(kind):
        return pa.struct([pa.field(field.name, bare_type(field.type)) for field in kind])
    if pa.types.is_map(kind):
        return pa.map_(bare_type(kind.key_type), bare_type(kind.item_type))
    if pa.types.is_list(kind):
        return pa.list_(bare_type(kind.value_type))
    if pa.types.is_date64(kind):
        return pa.date32()
    if pa.types.is_time32(kind):
        return pa.time32("ms")
    return kind


def same_values(left, right, converted=False):
    """Whether two arrays have the same nulls and values, whatever their layout. The leaves of
    `left` may have another type if a writer has `converted` them."""
    types = pa.types
    if len(left) != len(right) or not left.is_null().equals(right.is_null()):
        return False
    if types.is_dictionary(left.type):
        left = left.dictionary_decode()
    if types.is_dictionary(right.type):
        right = right.dictionary_decode()
    if types.is_nested(right.type) != types.is_nested(left.type):
        return False
    if types.is_struct(right.type):
        return left.type.num_fields == right.type.num_fields and all(same_values(a, b, converted) for a, b in zip(left.flatten(), right.flatten()))
    if types.is_nested(right.type):
        left, right = (as_list(side) for side in (left, right))
        lengths = [pc.list_value_length(side).cast(pa.int64()) for side in (left, right)]
        return lengths[0].equals(lengths[1]) and same_values(pc.list_flatten(left), pc.list_flatten(right), converted)
    if types.is_null(right.type) or types.is_null(left.type):
        return left.null_count == right.null_count == len(right)
    kind = bare_type(right.type)
    if not converted and bare_type(left.type) != kind:
        return False
    left, right = left.cast(kind), right.cast(kind)
    bits = bits_type(kind)
    return left.view(bits).equals(right.view(bits)) if bits != kind else left.equals(right)


def as_list(array):
    """A map as the list of its entries. PyArrow flattens lists only."""
    if not pa.types.is_map(array.type):
        return array
    entries = pa.StructArray.from_arrays([array.keys, array.items], names=["key", "value"])
    return pa.ListArray.from_arrays(array.offsets, entries, mask=array.is_null() if array.null_count else None)


def same_table(left, right, converted=False):
    if left.num_rows != right.num_rows or left.column_names != right.column_names:
        return False
    return all(same_values(a.combine_chunks(), b.combine_chunks(), converted) for a, b in zip(left.columns, right.columns))


def read_zparq(library, path, rows):
    stream = Stream()
    failure = library.zparq_open_file_rows(os.fsencode(path), rows, c.byref(stream))
    if failure:
        raise ValueError(failure.decode())
    table = pa.RecordBatchReader._import_from_c(c.addressof(stream)).read_all()
    table.validate(full=True)
    return table


def judge(library, path, rows, written):
    """What agrees with zparq about the file at `path`, or what is wrong."""
    try:
        mine = read_zparq(library, path, rows)
    except (pa.ArrowException, OSError, ValueError) as error:
        return None, f"zparq fails: {error}"
    try:
        if same_table(pq.read_table(path, use_threads=False), mine):
            return "as PyArrow reads them", None
        doubt = "PyArrow reads something else"
    except (pa.ArrowException, OSError) as error:
        doubt = f"PyArrow fails ({error})"
    try:
        if same_table(written, mine, converted=True):
            return "as they were written", None
    except pa.ArrowException as error:
        doubt += f", {error}"
    return None, f"{doubt}, and the table that was written differs too"


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--directory", required=True, type=Path)
    parser.add_argument("--seed", required=True)
    parser.add_argument("--library", type=Path, help="the interop library of the validation build")
    parser.add_argument("--cases", type=int, default=1000)
    parser.add_argument("--part", default="0/1", help="K/N: every Nth case from the Kth on")
    parser.add_argument("--case", type=int, help="one case alone, whose files are kept")
    parser.add_argument("--write", help="FROM:TO:STEP: writes these cases and reads nothing")
    args = parser.parse_args()
    args.directory.mkdir(parents=True, exist_ok=True)
    if args.write:
        write_cases(args.directory, args.seed, range(*map(int, args.write.split(":"))))
        return 0
    library = c.CDLL(args.library)
    library.zparq_open_file_rows.argtypes = [c.c_char_p, c.c_size_t, c.POINTER(Stream)]
    library.zparq_open_file_rows.restype = c.c_char_p
    part, parts = map(int, args.part.split("/"))
    numbers = range(args.case, args.case + 1) if args.case is not None else range(part, args.cases, parts)
    tally, failures = collections.Counter(), 0
    for start in range(0, len(numbers), 200):
        block = numbers[start : start + 200]
        writing = subprocess.run([sys.executable, "-B", __file__, "--directory", args.directory, "--seed", args.seed, "--write", f"{block.start}:{block.stop}:{block.step}"], stderr=subprocess.PIPE, text=True, check=False)
        if writing.returncode < 0 or writing.returncode > 128:
            tally["crashes of a writer"] += 1
        elif writing.returncode:
            print(writing.stderr)
            return 1
        for table in sorted(args.directory.glob("*.arrow"), key=lambda path: int(path.stem.split("-")[0])):
            path, writer = table.with_suffix(".parquet"), table.stem.split("-")[1]
            number = int(table.stem.split("-")[0])
            if number not in block:
                continue
            try:
                written = ipc.open_file(table).read_all()
            except (pa.ArrowException, OSError):
                continue
            if not path.exists():
                tally["refused by their writer"] += 1
                table.unlink()
                continue
            rows = random.Random(number).choice([1 if written.num_rows < 100 else 100, 7, 100, 65_536])
            print(f"{path.name}\t{rows} rows at a time", flush=True)
            verdict, fault = judge(library, path, rows, written)
            if fault:
                failures += 1
                print(f"FAIL\tcase {number} of seed {args.seed}, {writer} {written.schema.metadata[b'options'].decode()}, {str(written.schema.remove_metadata())!r}: {fault}", flush=True)
                continue
            tally[f"{writer} files {verdict}"] += 1
            if args.case is None:
                path.unlink()
                table.unlink()
    if args.case is None and any(not any(name.startswith(writer) for name in tally) for writer in WRITERS):
        failures += 1
        print("FAIL\ta writer has no file that was compared")
    print(", ".join(f"{count} {name}" for name, count in sorted(tally.items())) + f", failures={failures}", flush=True)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
