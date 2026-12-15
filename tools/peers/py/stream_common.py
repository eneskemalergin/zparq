"""Shared by the Python stream adapters: Arrow batches in, zparq-stream's lines out.

A stream adapter reads every column of a Parquet file, or the columns named by
--columns, as Arrow batches of 65,536 rows, and reads every byte that the rows of a
batch have. Without --digest it prints ``pass rows=R batches=B bytes=N``. With
--digest it also prints one ``FIELD`` line per column, as zparq-stream does
(validation/adapters/stream.zig, and the digest definition in
validation/checks/real_data.py): the validity, length, and value digests of the
column's rows, so two readers can be compared by their output.

With --rows, a reader that can seek reads only the rows at the given positions of the
whole file.

Flat columns only: the digests and the buffer walk cover top-level buffers.
"""

import argparse
import hashlib
import struct
import sys

import pyarrow as pa
import pyarrow.compute as pc

from parquet_common import buffer_view

BATCH_ROWS = 65_536


class Unsupported(Exception):
    pass


def row_ranges(text):
    """The ranges A:B,C:D as a list of (first, end), rising and apart."""
    return [tuple(map(int, part.split(":"))) for part in text.split(",")]


def parse_args(argv, description, rows=False):
    """The arguments of a stream program, which takes --rows when its reader can seek. What was
    not given is None, or False for a switch."""
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--digest", action="store_true", help="print the FIELD digests")
    parser.add_argument("--default-threads", action="store_true", help="leave the reader's own thread count")
    parser.add_argument("--columns", help="comma-separated column names; default all")
    if rows:
        parser.add_argument("--rows", type=row_ranges, help="the ranges A:B,C:D of rows, B and D not included")
    parser.add_argument("path")
    return parser.parse_args(argv)


def file_order(names, wanted):
    """The columns that --columns names, or all of them, in file order; an unknown name is an error."""
    if wanted is None:
        return list(names)
    selected = [part for part in wanted.split(",") if part]
    unknown = [name for name in selected if name not in names]
    if unknown or not selected:
        raise SystemExit(f"unknown or empty column selection: {unknown or wanted!r}")
    return [name for name in names if name in selected]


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
        self.validity.update(buffer_view(pc.cast(valid, pa.uint8()).buffers()[1], rows))
        self.rows += rows
        self.nulls += array.null_count
        present = pc.filter(array, valid)
        count = len(present)
        kind = present.type
        if pa.types.is_boolean(kind):
            self.values.update(buffer_view(pc.cast(present, pa.uint8()).buffers()[1], count))
        elif pa.types.is_string(kind) or pa.types.is_binary(kind):
            lengths = pc.cast(pc.binary_length(present), pa.uint32())
            self.lengths.update(buffer_view(lengths.buffers()[1], 4 * count))
            total = int(pc.sum(lengths).as_py() or 0)
            self.values.update(buffer_view(present.buffers()[2], total))
        elif pa.types.is_dictionary(kind) or pa.types.is_nested(kind) or kind.bit_width % 8:
            raise Unsupported(f"no digest for the type {kind} of {self.name}")
        else:
            self.values.update(buffer_view(present.buffers()[1], count * (kind.bit_width // 8)))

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


def own_parts(array, before):
    """The parts of an array's buffers that belong to its rows, since a batch can be a slice of a
    larger array. BEFORE has the blocks of the string views of the batch before, which can share
    them, and gets those of this one."""
    first, rows, kind = array.offset, len(array), array.type
    validity, values, *blocks = array.buffers()
    byte, end = first // 8, (first + rows + 7) // 8
    if validity is not None:
        yield validity.slice(byte, end - byte)
    if pa.types.is_boolean(kind):
        yield values.slice(byte, end - byte)
    elif pa.types.is_string_view(kind) or pa.types.is_binary_view(kind):
        yield values.slice(16 * first, 16 * rows)
        shared = set(before)
        before[:] = [block.address for block in blocks]
        yield from (block for block in blocks if block.address not in shared)
    elif blocks:
        width, form = (8, "<q") if pa.types.is_large_string(kind) or pa.types.is_large_binary(kind) else (4, "<i")
        ends = values.slice(width * first, width * (rows + 1))
        yield ends
        start, stop = (struct.unpack_from(form, ends, width * i)[0] for i in (0, rows))
        yield blocks[0].slice(start, stop - start)
    else:
        width = kind.bit_width // 8
        yield values.slice(width * first, width * rows)


def read(buffer):
    """Reads every byte of a buffer, as fast as a compiled consumer does."""
    words = pa.Array.from_buffers(pa.uint64(), buffer.size // 8, [None, buffer])
    return pc.sum(words)


class Consumer:
    """Takes the batches of one stream and reports them as zparq-stream does."""

    def __init__(self, names, digest):
        self.digest = digest
        self.fields = [FieldDigest(i, name) for i, name in enumerate(names)] if digest else []
        self.rows = 0
        self.batches = 0
        self.bytes = 0
        self.blocks = [[] for _ in names]

    def feed(self, batch):
        self.batches += 1
        self.rows += batch.num_rows
        if self.digest:
            for field, column in zip(self.fields, batch.columns):
                field.add(column)
            return
        for column, before in zip(batch.columns, self.blocks):
            for part in own_parts(column, before):
                self.bytes += part.size
                read(part)

    def report(self, out=sys.stdout):
        print(f"pass rows={self.rows} batches={self.batches}" + ("" if self.digest else f" bytes={self.bytes}"), file=out)
        for field in self.fields:
            print(field.line(), file=out)
