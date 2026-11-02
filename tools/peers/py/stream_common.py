"""Shared by the Python stream adapters: Arrow batches in, zarrow-stream's lines out.

A stream adapter reads every column of a Parquet file, or the columns named by
--columns, as Arrow batches of 65,536 rows, and reads every byte of every
exported buffer. Without --digest it prints ``pass rows=R batches=B``. With
--digest it also prints one ``FIELD`` line per column, as zarrow-stream does
(validation/adapters/stream.zig, and the digest definition in
validation/checks/real_data.py): the validity, length, and value digests of the
column's rows, so two readers can be compared by their output.

Flat columns only: the digests and the buffer walk cover top-level buffers.
"""

import argparse
import hashlib
import sys
import zlib

import pyarrow as pa
import pyarrow.compute as pc

BATCH_ROWS = 65_536


class Unsupported(Exception):
    pass


def parse_args(argv, description):
    """Returns (digest, default_threads, columns, path); columns is None or a list in file order."""
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--digest", action="store_true", help="print the FIELD digests")
    parser.add_argument("--default-threads", action="store_true", help="leave the reader's own thread count")
    parser.add_argument("--columns", help="comma-separated column names; default all")
    parser.add_argument("path")
    args = parser.parse_args(argv)
    return args.digest, args.default_threads, args.columns, args.path


def file_order(names, wanted):
    """The wanted columns in file order; an unknown name is an error."""
    if wanted is None:
        return list(names)
    selected = [part for part in wanted.split(",") if part]
    unknown = [name for name in selected if name not in names]
    if unknown or not selected:
        raise SystemExit(f"unknown or empty column selection: {unknown or wanted!r}")
    return [name for name in names if name in selected]


def _view(buffer, size):
    if buffer is None or size == 0:
        return b""
    return memoryview(buffer)[:size]


def _plain(array):
    """The array with the offset and view layouts of the digest's reference: 32-bit offsets, no views."""
    kind = array.type
    if pa.types.is_large_string(kind) or pa.types.is_string_view(kind):
        return array.cast(pa.string())
    if pa.types.is_large_binary(kind) or pa.types.is_binary_view(kind):
        return array.cast(pa.binary())
    return array


class FieldDigest:
    """Digests of one column over its rows, in order, across batches."""

    def __init__(self, index, name):
        self.index = index
        self.name = name
        self.validity = hashlib.sha256()
        self.lengths = hashlib.sha256()
        self.values = hashlib.sha256()
        self.rows = 0
        self.nulls = 0

    def add(self, array):
        array = _plain(array)
        rows = len(array)
        valid = pc.is_valid(array)
        self.validity.update(_view(pc.cast(valid, pa.uint8()).buffers()[1], rows))
        self.rows += rows
        self.nulls += array.null_count
        present = pc.filter(array, valid)
        count = len(present)
        kind = present.type
        if pa.types.is_boolean(kind):
            self.values.update(_view(pc.cast(present, pa.uint8()).buffers()[1], count))
        elif pa.types.is_string(kind) or pa.types.is_binary(kind):
            lengths = pc.cast(pc.binary_length(present), pa.uint32())
            self.lengths.update(_view(lengths.buffers()[1], 4 * count))
            total = int(pc.sum(lengths).as_py() or 0)
            self.values.update(_view(present.buffers()[2], total))
        elif pa.types.is_dictionary(kind) or pa.types.is_nested(kind) or kind.bit_width % 8:
            raise Unsupported(f"no digest for the type {kind} of {self.name}")
        else:
            self.values.update(_view(present.buffers()[1], count * (kind.bit_width // 8)))

    def line(self):
        return " ".join(
            [
                "FIELD",
                str(self.index),
                self.name,
                str(self.rows),
                str(self.nulls),
                self.validity.hexdigest(),
                self.lengths.hexdigest(),
                self.values.hexdigest(),
            ]
        )


class Consumer:
    """Takes the batches of one stream and reports them as zarrow-stream does."""

    def __init__(self, names, digest):
        self.digest = digest
        self.fields = [FieldDigest(i, name) for i, name in enumerate(names)] if digest else []
        self.rows = 0
        self.batches = 0
        self.touched = 0
        self.checksum = 0

    def feed(self, batch):
        self.batches += 1
        self.rows += batch.num_rows
        if self.digest:
            for field, column in zip(self.fields, batch.columns):
                field.add(column)
            return
        for column in batch.columns:
            for buffer in column.buffers():
                if buffer is not None:
                    self.touched += buffer.size
                    self.checksum = zlib.adler32(buffer, self.checksum)

    def report(self, out=sys.stdout):
        print(f"pass rows={self.rows} batches={self.batches}", file=out)
        for field in self.fields:
            print(field.line(), file=out)
