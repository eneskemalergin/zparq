"""Arrow arrays between zparq and other libraries, over the C stream interface and in IPC.

    arrow_check.py --library LIB --directory DIR [--consumers] FILE...
    arrow_check.py --library LIB --long [--part K/N] FILE...

Each table is what PyArrow reads from a Parquet file, if it does. zparq's stream must hold it: whole,
in few rows at a time, with its fields in another order, and with its byte arrays as dictionaries,
as views, or with 64-bit offsets. So must the IPC streams and files that zparq writes from its
stream, and its reading of those that PyArrow writes. A Parquet file that zparq writes from the
arrays of PyArrow must hold the table again, and so must zparq's copies of single arrays.

With --consumers, DuckDB and Polars read zparq's streams too, whose layouts they take otherwise
than PyArrow does. Every array must be valid, to the full check of PyArrow. With --long, only the
streams are compared, a batch at a time.
"""

import argparse
import ctypes as c
import itertools
import os
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).parent))  # python -I leaves it out
from single_thread import connect  # before Polars
import polars as pl
import pyarrow as pa
import pyarrow.ipc as ipc
import pyarrow.parquet as pq

from equality import equal_values, holds, plain_schema

FORMS = ("plain", "dictionary", "view", "large")
KINDS = ("parquet", "stream", "file")
CODECS = {None: "none", "zstd": "zstd", "lz4": "lz4_frame"}
# The types of a single array that zparq copies, and the physical ones that the copy has.
COPIED = {kind: kind for kind in (pa.bool_(), pa.int32(), pa.int64(), pa.float32(), pa.float64(), pa.binary())}
COPIED |= {pa.uint32(): pa.int32(), pa.uint64(): pa.int64(), pa.string(): pa.binary()}
BYTE_ARRAYS = {pa.string(): (pa.large_string(), pa.string_view()), pa.binary(): (pa.large_binary(), pa.binary_view())}


class Stream(c.Structure):
    _fields_ = [(name, c.c_void_p) for name in ("get_schema", "get_next", "get_last_error", "release", "private_data")]


class Array(c.Structure):
    _fields_ = [(name, c.c_int64) for name in ("length", "null_count", "offset", "n_buffers", "n_children")] + [(name, c.c_void_p) for name in ("buffers", "children", "dictionary", "release", "private_data")]


class Schema(c.Structure):
    _fields_ = [(name, c.c_void_p) for name in ("format", "name", "metadata")] + [(name, c.c_int64) for name in ("flags", "n_children")] + [(name, c.c_void_p) for name in ("children", "dictionary", "release", "private_data")]


class Refused(Exception):
    """An error of zparq, by its name."""


def release(struct):
    if struct.release:
        c.CFUNCTYPE(None, c.c_void_p)(struct.release)(c.addressof(struct))


class Zparq:
    def __init__(self, library):
        self.library = c.CDLL(library)
        self.library.zparq_open.argtypes = [c.c_char_p, c.c_int, c.c_size_t, c.POINTER(c.c_size_t), c.c_size_t, c.POINTER(Stream)]
        self.library.zparq_write.argtypes = [c.POINTER(Stream), c.c_char_p, c.c_int, c.c_int]
        self.library.zparq_copy.argtypes = [c.POINTER(Array), c.POINTER(Schema), c.POINTER(Array), c.POINTER(Schema)]
        for name in ("zparq_open", "zparq_write", "zparq_copy"):
            getattr(self.library, name).restype = c.c_char_p

    def call(self, name, *arguments):
        if refusal := getattr(self.library, name)(*arguments):
            raise Refused(refusal.decode())

    def read(self, path, form="plain", rows=0, fields=()):
        """A Parquet file, an IPC file, or an IPC stream, as a reader of PyArrow."""
        stream = Stream()
        self.call("zparq_open", os.fsencode(path), FORMS.index(form), rows, (c.c_size_t * len(fields))(*fields), len(fields), c.byref(stream))
        return pa.RecordBatchReader._import_from_c(c.addressof(stream))

    def write(self, reader, path, kind, codec=None):
        stream = Stream()
        reader._export_to_c(c.addressof(stream))
        try:
            self.call("zparq_write", c.byref(stream), os.fsencode(path), KINDS.index(kind), list(CODECS).index(codec))
        finally:
            release(stream)

    def copy(self, array):
        given, schema, copied, copied_schema = Array(), Schema(), Array(), Schema()
        array._export_to_c(c.addressof(given), c.addressof(schema))
        try:
            self.call("zparq_copy", c.byref(given), c.byref(schema), c.byref(copied), c.byref(copied_schema))
        finally:
            release(given)
            release(schema)
        return pa.Array._import_from_c(c.addressof(copied), c.addressof(copied_schema))


def read_ipc(path, kind):
    return (ipc.open_file if kind == "file" else ipc.open_stream)(pa.OSFile(str(path))).read_all()


def write_ipc(table, path, kind, codec):
    options = ipc.IpcWriteOptions(compression=codec, unify_dictionaries=True)
    with (ipc.new_file if kind == "file" else ipc.new_stream)(str(path), table.schema, options=options) as writer:
        writer.write_table(table, max_chunksize=65_536)


def large_type(kind):
    """The type with 64-bit offsets. Arrow has no such map, but the keys and the values of one can have them."""
    if pa.types.is_map(kind):
        return pa.map_(large_type(kind.key_type), kind.item_field.with_type(large_type(kind.item_type)), kind.keys_sorted)
    if pa.types.is_list(kind):
        return pa.large_list(kind.value_field.with_type(large_type(kind.value_type)))
    if pa.types.is_struct(kind):
        return pa.struct([field.with_type(large_type(field.type)) for field in kind])
    return {pa.string(): pa.large_string(), pa.binary(): pa.large_binary()}.get(kind, kind)


def in_form(schema, form):
    """The types of zparq's stream of a table in one of its forms."""
    views = {pa.string(): pa.string_view(), pa.binary(): pa.binary_view()}

    def turned(kind):
        if form == "large":
            return large_type(kind)
        if form == "plain" or kind not in views:
            return kind
        return views[kind] if form == "view" else pa.dictionary(pa.int32(), kind)

    return pa.schema([field.with_type(turned(field.type)) for field in plain_schema(schema)])


def refused_by_pyarrow(table):
    """Whether an IPC file cannot hold the batches of a table, since the dictionary of a field changes."""
    try:
        with ipc.new_file(pa.BufferOutputStream(), table.schema) as writer:
            writer.write_table(table)
    except pa.ArrowInvalid as error:
        return "replacement" in str(error)
    return False


def check(zparq, path, read, directory):
    """What differs, for one file and the table that PyArrow read from it."""
    faults = []

    def same(name, make, schema=None, expected=read):
        try:
            table = make()
            table.validate(full=True)
            if not equal_values(expected, table, schema):
                faults.append(f"{name}: other types or values")
        except (Refused, pa.ArrowException, OSError) as error:
            faults.append(f"{name}: {type(error).__name__} {error}")

    def through(kind, codec=None, form="plain"):
        target = directory / f"zparq-{form}-{codec}.{kind}"
        target.unlink(missing_ok=True)
        zparq.write(zparq.read(path, form), target, kind, codec)
        return read_ipc(target, kind)

    def back(kind, codec):
        made = directory / f"pyarrow-{codec}.{kind}"
        write_ipc(read, made, kind, codec)
        return zparq.read(made).read_all()

    def written():
        target = directory / "written.parquet"
        target.unlink(missing_ok=True)
        zparq.write(read.to_reader(max_chunksize=1000), target, "parquet")
        return pq.read_table(target, page_checksum_verification=True)

    plain = plain_schema(read.schema)
    for form in FORMS:
        same(f"stream, {form}", lambda: zparq.read(path, form).read_all(), in_form(read.schema, form))
    if read.num_rows < 10_000:
        same("stream, few rows", lambda: zparq.read(path, rows=7).read_all(), plain)
    if order := list(reversed(range(read.num_columns))):
        same("stream, turned fields", lambda: zparq.read(path, fields=order).read_all(), pa.schema([plain.field(number) for number in order]), read.select(order))
    # Neither the IPC of zparq nor its writers take the null type, and its writers take no dictionaries.
    if any(holds(kind, pa.types.is_null) for kind in read.schema.types):
        return faults
    stored = pa.schema([field.with_type(getattr(field.type, "storage_type", field.type)) for field in read.schema])
    for kind, codec in itertools.product(KINDS[1:], CODECS):
        same(f"IPC {kind} by zparq, {codec}", lambda: through(kind, codec), plain)
        same(f"IPC {kind} by PyArrow, {codec}", lambda: back(kind, codec), stored)
    for kind, form in itertools.product(KINDS[1:], FORMS[1:]):
        if kind == "file" and form == "dictionary" and refused_by_pyarrow(zparq.read(path, form).read_all()):
            try:
                through(kind, None, form)
                faults.append("IPC file, dictionary: written although a dictionary changes")
            except Refused as error:
                if str(error) != "DictionaryReplacement":
                    faults.append(f"IPC file, dictionary: {error}")
            continue
        same(f"IPC {kind} by zparq, {form}", lambda: through(kind, None, form), in_form(read.schema, form))
    if not any(holds(kind, pa.types.is_dictionary) for kind in read.schema.types):
        same("Parquet by zparq", written)
    for field, column in zip(read.schema, read.columns):
        if field.type in COPIED:
            array = column.combine_chunks().slice(1, 1000)
            for kind in (field.type, *BYTE_ARRAYS.get(field.type, ())):
                same(f"copy of {field.name} as {kind}", lambda: pa.table({"value": zparq.copy(array.cast(kind))}), expected=pa.table({"value": array.view(COPIED[field.type])}))
    return faults


def consumers(zparq, path, expected):
    """What DuckDB and Polars read otherwise from zparq's streams of a file."""
    simple = {pa.string(), pa.binary(), pa.int32(), pa.int64(), pa.float64()}
    names = [field.name for field in expected.schema if field.type in simple or pa.types.is_list(field.type) and field.type.value_type in simple]
    fields = [expected.schema.get_field_index(name) for name in names]
    # As text, in which a NaN is equal to another.
    rows = repr(list(zip(*(expected.column(name).to_pylist() for name in names))))
    for form in FORMS if fields else ():
        connection = connect()
        if repr(connection.from_arrow(zparq.read(path, form, fields=fields)).fetchall()) != rows:
            yield f"stream, {form}: DuckDB reads other rows"
        connection.close()
        if repr(pl.scan_arrow_c_stream(zparq.read(path, form, fields=fields)).collect().rows()) != rows:
            yield f"stream, {form}: Polars reads other rows"


class Rows:
    """The rows of a stream, as many as asked for."""

    def __init__(self, reader):
        self.reader, self.held, self.count = reader, [], 0

    def take(self, count):
        while self.count < count and (batch := next(self.reader, None)) is not None:
            batch.validate(full=True)
            self.held.append(batch)
            self.count += len(batch)
        table = pa.Table.from_batches(self.held, self.reader.schema)
        rest = table.slice(count)
        self.held, self.count = rest.to_batches(), rest.num_rows
        return table.slice(0, count)


def long_file(zparq, path):
    """What differs between PyArrow's batches of a file and zparq's in its three layouts of byte arrays.
    PyArrow keeps what an iterator has read, so each row group has one of its own."""
    file = pq.ParquetFile(path)
    streams = {form: Rows(zparq.read(path, form)) for form in ("plain", "dictionary", "view")}
    types = {form: in_form(file.schema_arrow, form) for form in streams}
    first = 0
    for group in range(file.num_row_groups):
        for batch in file.iter_batches(65_536, row_groups=[group], use_threads=False):
            table = pa.Table.from_batches([batch])
            for form, rows in streams.items():
                if not equal_values(table, rows.take(len(batch)), types[form]):
                    return [f"stream, {form}: other types or values in the rows from {first}"]
            first += len(batch)
    return [f"stream, {form}: more rows" for form, rows in streams.items() if rows.take(1).num_rows]


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--library", required=True)
    parser.add_argument("--directory", type=Path)
    parser.add_argument("--consumers", action="store_true")
    parser.add_argument("--long", action="store_true")
    parser.add_argument("--part", default="0/1", help="K/N: every Nth file from the Kth on, the largest first")
    parser.add_argument("files", nargs="+", type=Path)
    args = parser.parse_args()
    zparq = Zparq(args.library)
    failures = skipped = 0
    part, parts = map(int, args.part.split("/"))
    files = sorted(args.files, key=lambda path: path.stat().st_size, reverse=True)[part::parts]
    if not args.long:
        args.directory.mkdir(parents=True, exist_ok=True)
    for path in files:
        print(f"file\t{path}", flush=True)
        if args.long:
            faults = long_file(zparq, path)
            failures += len(faults)
            print("".join(f"FAIL\t{path}: {fault}\n" for fault in faults), end="", flush=True)
            continue
        try:
            read = pq.read_table(path)
            # PyArrow makes arrays that it calls invalid of some dictionaries inside null structs.
            read.validate(full=True)
        except (pa.ArrowException, OSError):
            read = None
        if read is None or read.num_rows != pq.read_metadata(path).num_rows:
            skipped += 1
            continue
        faults = [*check(zparq, path, read, args.directory), *(consumers(zparq, path, read) if args.consumers else ())]
        failures += len(faults)
        for fault in faults:
            print(f"FAIL\t{path}: {fault}", flush=True)
    if not failures and not args.long:
        for path in args.directory.iterdir():
            path.unlink()
        args.directory.rmdir()
    print(f"files={len(files)} not_read_by_PyArrow={skipped} failures={failures}")
    return 1 if failures or skipped == len(files) else 0


if __name__ == "__main__":
    sys.exit(main())
