"""Generate explicit small fixtures and independently check native rewrites.

Every codec the writer encodes, in data page v1 and v2, is read back by PyArrow
(checksums verified), DuckDB, and parquet-rs (its dump must equal the dump of the
PyArrow-written source). Each value encoding is checked the same way, with
uncompressed, Snappy, and Zstd pages in both versions, and its page and footer
encodings must match the request. Each encoding is written with and without page
coalescing, and the coalesced output has fewer pages. Byte-array bounds are checked as truncated to
a limit, with their exactness flags, and as omitted when longer than a maximum. Requires PyArrow and DuckDB. Outputs are
retained in the supplied directory; existing files are never replaced. This
command is separate from Zig tests.
"""

import argparse
import json
import math
from pathlib import Path
import struct
import subprocess

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from equality import equal_values


class Compact:
    """Reads the Thrift compact protocol into dicts and lists, for the index structures."""

    def __init__(self, data, pos=0):
        self.data = data
        self.pos = pos

    def byte(self):
        value = self.data[self.pos]
        self.pos += 1
        return value

    def varint(self):
        result = shift = 0
        while True:
            b = self.byte()
            result |= (b & 0x7F) << shift
            if not b & 0x80:
                return result
            shift += 7

    def zigzag(self):
        n = self.varint()
        return (n >> 1) ^ -(n & 1)

    def value(self, kind):
        if kind in (1, 2):
            return kind == 1
        if kind == 3:
            return self.byte()
        if kind in (4, 5, 6):
            return self.zigzag()
        if kind == 8:
            n = self.varint()
            out = self.data[self.pos:self.pos + n]
            self.pos += n
            return out
        if kind in (9, 10):
            header = self.byte()
            size = header >> 4
            element = header & 0x0F
            if size == 15:
                size = self.varint()
            if element in (1, 2):
                return [self.byte() == 1 for _ in range(size)]
            return [self.value(element) for _ in range(size)]
        if kind == 12:
            return self.struct()
        raise ValueError(f"unsupported compact type {kind}")

    def struct(self):
        fields = {}
        last = 0
        while True:
            header = self.byte()
            if header == 0:
                return fields
            delta = header >> 4
            fid = last + delta if delta else self.zigzag()
            last = fid
            fields[fid] = self.value(header & 0x0F)


def footer(data):
    length = struct.unpack("<I", data[-8:-4])[0]
    return Compact(data[-8 - length:-8]).struct()


def total_key(bits):
    """The IEEE 754 total-order key of a double's bits: -NaN < -Inf < ... < -0.0 < +0.0 < ... < +Inf < +NaN."""
    return (~bits & (1 << 64) - 1) if bits >> 63 else bits | 1 << 63


def total_bounds(values):
    """The bounds IEEE_754_TOTAL_ORDER stores for doubles, as their eight bytes, and
    the NaN count: the smallest and largest non-NaN value, or, when every value is
    NaN, the smallest and largest NaN."""
    numbers = [v for v in values if v == v]
    if not numbers:
        bits = [struct.unpack("<Q", struct.pack("<d", v))[0] for v in values]
        return struct.pack("<Q", min(bits, key=total_key)), struct.pack("<Q", max(bits, key=total_key)), len(bits)
    # The total order is the usual one, but for a negative zero below a positive one.
    low, high = min(numbers), max(numbers)
    if low == 0 or high == 0:
        signs = [math.copysign(1.0, v) for v in numbers if v == 0]
        low, high = (math.copysign(0.0, min(signs)) if low == 0 else low), (math.copysign(0.0, max(signs)) if high == 0 else high)
    return struct.pack("<d", low), struct.pack("<d", high), len(values) - len(numbers)


def expected_order(decode, mins, maxs, null_pages):
    kept = [(decode(mins[p]), decode(maxs[p])) for p in range(len(null_pages)) if not null_pages[p]]
    if not kept:
        return 0
    if all(a[0] <= b[0] and a[1] <= b[1] for a, b in zip(kept, kept[1:])):
        return 1
    if all(a[0] >= b[0] and a[1] >= b[1] for a, b in zip(kept, kept[1:])):
        return 2
    return 0


def check_statistics_and_index(path, source):
    """Checks each chunk's statistics, ColumnIndex, and OffsetIndex against PyArrow's values.

    The statistics must match PyArrow's min, max, and null count of the chunk.
    A double column must use IEEE_754_TOTAL_ORDER, which PyArrow does not read, so
    its statistics are read from the footer: the bounds of `total_bounds` and the
    NaN count. The index locations come from the footer, and every page's offset,
    size, first row, null count, and bounds must agree with the values. Returns a
    list of failures.
    """
    data = Path(path).read_bytes()
    meta = footer(data)
    metadata = pq.ParquetFile(path).metadata
    failures = []
    row_start = 0
    for group_index, group in enumerate(meta[4]):
        rows = group[3]
        for j, chunk in enumerate(group[1]):
            name = source.column_names[j]
            values = source.column(name).slice(row_start, rows)
            label = f"{path} group {group_index} {name}"
            stats = metadata.row_group(group_index).column(j).statistics
            present = pc.drop_null(values)
            if pa.types.is_float64(values.type):
                if 2 not in meta.get(7, [{}] * (j + 1))[j]:
                    failures.append(f"{label}: column order is not IEEE_754_TOTAL_ORDER")
                raw = chunk[3].get(12, {})
                if raw.get(3) != values.null_count:
                    failures.append(f"{label}: null_count {raw.get(3)} expected {values.null_count}")
                if present.length():
                    low, high, nans = total_bounds(present.to_pylist())
                    if raw.get(6) != low or raw.get(5) != high or raw.get(9) != nans:
                        failures.append(f"{label}: statistics {raw.get(6)!r}..{raw.get(5)!r} nan_count {raw.get(9)} expected {low!r}..{high!r} {nans}")
            elif stats.null_count != values.null_count:
                failures.append(f"{label}: null_count {stats.null_count} expected {values.null_count}")
            if present.length() and not pa.types.is_float64(values.type):
                mm = pc.min_max(present)
                low, high = mm["min"].as_py(), mm["max"].as_py()
                # PyArrow reports the statistics of JSON and ENUM columns as bytes.
                if isinstance(stats.min, bytes) and isinstance(low, str):
                    low, high = low.encode(), high.encode()
                if stats.min != low or stats.max != high:
                    failures.append(f"{label}: statistics {stats.min!r}..{stats.max!r} expected {low!r}..{high!r}")
            if 6 not in chunk:
                failures.append(f"{label}: no index locations")
                continue
            locations = Compact(data[chunk[4]:chunk[4] + chunk[5]]).struct()[1]
            index = Compact(data[chunk[6]:chunk[6] + chunk[7]]).struct()
            null_pages, mins, maxs, order, null_counts = index[1], index[2], index[3], index[4], index[5]
            if not len(locations) == len(null_pages) == len(mins) == len(maxs) == len(null_counts):
                failures.append(f"{label}: index lengths differ")
            first_row = 0
            for p, location in enumerate(locations):
                if location[3] != first_row:
                    failures.append(f"{label} page {p}: first_row {location[3]} expected {first_row}")
                header = Compact(data, location[1])
                page = header.struct()
                version2 = 8 in page
                fields = page[8] if version2 else page[5]
                if page[1] != (3 if version2 else 0) or (header.pos - location[1]) + page[3] != location[2]:
                    failures.append(f"{label} page {p}: header disagrees with its location")
                rows_in_page = fields[3] if version2 else fields[1]
                part = values.slice(first_row, rows_in_page)
                if version2:
                    # The v2 header counts nulls and rows itself, and says whether the values are compressed.
                    if fields[2] != part.null_count or fields[1] != rows_in_page:
                        failures.append(f"{label} page {p}: v2 num_nulls {fields[2]} num_values {fields[1]} expected {part.null_count} {rows_in_page}")
                    if fields.get(7, True) != (chunk[3][4] != 0):
                        failures.append(f"{label} page {p}: is_compressed disagrees with the chunk codec")
                if null_counts[p] != part.null_count:
                    failures.append(f"{label} page {p}: null_count {null_counts[p]} expected {part.null_count}")
                part_present = pc.drop_null(part)
                if part_present.length() == 0:
                    if not null_pages[p]:
                        failures.append(f"{label} page {p}: all-null page without null_page")
                else:
                    low, high = pc.min_max(part_present)["min"].as_py(), pc.min_max(part_present)["max"].as_py()
                    if isinstance(low, str):
                        low, high = low.encode(), high.encode()
                    elif isinstance(low, bytes):
                        pass
                    elif isinstance(low, bool):
                        low, high = bytes([int(low)]), bytes([int(high)])
                    elif isinstance(low, float):
                        pass
                    else:
                        width = 4 if part.type == pa.int32() else 8
                        low = int(low).to_bytes(width, "little", signed=True)
                        high = int(high).to_bytes(width, "little", signed=True)
                    if isinstance(low, float):
                        # Total order: the exact bits of the smallest and largest value, -0.0 below +0.0.
                        low, high, _ = total_bounds(part_present.to_pylist())
                        matches = mins[p] == low and maxs[p] == high
                    else:
                        matches = mins[p] == low and maxs[p] == high
                    if null_pages[p] or not matches:
                        failures.append(f"{label} page {p}: bounds {mins[p]!r}..{maxs[p]!r} expected {low!r}..{high!r}")
                first_row += rows_in_page
            if first_row != rows:
                failures.append(f"{label}: pages hold {first_row} rows, the group has {rows}")
            if pa.types.is_integer(values.type):
                decode = lambda b: int.from_bytes(b, "little", signed=True)
            elif pa.types.is_floating(values.type):
                decode = lambda b: total_key(struct.unpack("<Q", b)[0])
            else:
                decode = lambda b: b
            if order != expected_order(decode, mins, maxs, null_pages):
                failures.append(f"{label}: boundary_order {order} disagrees with the page bounds")
        row_start += rows
    return failures


def truncated_bound(value, is_max, limit, kind):
    """The bound the writer stores for `value` (bytes) of the type `kind` under
    `truncate_bounds=limit`, and whether it is exact. A minimum keeps a prefix. A
    maximum keeps a prefix without its trailing 0xff bytes and raises the last byte;
    a prefix of only 0xff bytes keeps the whole value. A text keeps whole characters,
    and its maximum raises the last one that has a next one of its length. A value of a
    fixed size is kept whole."""
    if limit is None or len(value) <= limit or pa.types.is_fixed_size_binary(kind):
        return value, True
    if pa.types.is_string(kind):
        text = value.decode()
        while len(text.encode()) > limit:
            text = text[:-1]
        while text:
            if not is_max:
                return text.encode(), False
            code = ord(text[-1]) + 1
            following = chr(code).encode() if code < 0x110000 and not 0xD800 <= code < 0xE000 else b""
            if len(following) == len(text[-1].encode()):
                return text[:-1].encode() + following, False
            text = text[:-1]
        return value, True
    if not is_max:
        return value[:limit], False
    kept = value[:limit].rstrip(b"\xff")
    if not kept:
        return value, True
    return kept[:-1] + bytes([kept[-1] + 1]), False


def as_bytes(values):
    """The non-null values of a column as bytes, in order."""
    return [value.encode() if isinstance(value, str) else value for value in values.to_pylist() if value is not None]


def check_bounds(path, source, limit, max_bound=None):
    """Checks each chunk's truncated bounds and their exactness flags, and each
    page's bounds in the ColumnIndex, against the values. With `max_bound`, a bound
    longer than it after truncation is not written: the chunk then has no bounds
    and no ColumnIndex, and its OffsetIndex, which holds no bounds, stays. The
    chunk bounds are read by PyArrow; the flags are read from the footer, since
    PyArrow does not expose them. Returns a list of failures.
    """
    data = Path(path).read_bytes()
    meta = footer(data)
    parquet = pq.ParquetFile(path)
    failures = []
    row_start = 0
    for group_index, group in enumerate(meta[4]):
        rows = group[3]
        for j, chunk in enumerate(group[1]):
            name = source.column_names[j]
            values = source.column(name).slice(row_start, rows)
            label = f"{path} group {group_index} {name}"
            column = parquet.metadata.row_group(group_index).column(j)
            if column.statistics.null_count != values.null_count:
                failures.append(f"{label}: null_count {column.statistics.null_count} expected {values.null_count}")
            present = sorted(as_bytes(values))
            if not present:
                continue
            low, low_exact = truncated_bound(present[0], False, limit, values.type)
            high, high_exact = truncated_bound(present[-1], True, limit, values.type)
            if max_bound is not None and max(len(low), len(high)) > max_bound:
                if column.statistics.has_min_max or 6 in chunk:
                    failures.append(f"{label}: a bound longer than {max_bound} bytes is written, or a ColumnIndex is")
                continue
            if column.statistics.min_raw != low or column.statistics.max_raw != high:
                failures.append(f"{label}: statistics {column.statistics.min_raw!r}..{column.statistics.max_raw!r} expected {low!r}..{high!r}")
            flags = chunk[3][12]
            if flags.get(7) != high_exact or flags.get(8) != low_exact:
                failures.append(f"{label}: exactness max {flags.get(7)} min {flags.get(8)} expected {high_exact} {low_exact}")
            if 6 not in chunk:
                failures.append(f"{label}: no index locations")
                continue
            locations = Compact(data[chunk[4]:chunk[4] + chunk[5]]).struct()[1]
            index = Compact(data[chunk[6]:chunk[6] + chunk[7]]).struct()
            null_pages, mins, maxs = index[1], index[2], index[3]
            starts = [location[3] for location in locations] + [rows]
            for p in range(len(locations)):
                part = as_bytes(values.slice(starts[p], starts[p + 1] - starts[p]))
                if not part:
                    if not null_pages[p]:
                        failures.append(f"{label} page {p}: all-null page without null_page")
                    continue
                page_low = truncated_bound(min(part), False, limit, values.type)[0]
                page_high = truncated_bound(max(part), True, limit, values.type)[0]
                if null_pages[p] or mins[p] != page_low or maxs[p] != page_high:
                    failures.append(f"{label} page {p}: bounds {mins[p]!r}..{maxs[p]!r} expected {page_low!r}..{page_high!r}")
        row_start += rows
    return failures


def page_count(path):
    """The data pages of all column chunks, counted from their OffsetIndexes."""
    data = Path(path).read_bytes()
    return sum(len(Compact(data[chunk[4]:chunk[4] + chunk[5]]).struct()[1])
               for group in footer(data)[4] for chunk in group[1])


def check_absent(path, statistics, page_index):
    """With statistics off, no chunk has statistics; with the page index off, no
    chunk has a ColumnIndex or an OffsetIndex. PyArrow reports both from the file.
    Returns a list of failures."""
    data = Path(path).read_bytes()
    meta = footer(data)
    parquet = pq.ParquetFile(path)
    failures = []
    for group_index, group in enumerate(meta[4]):
        for j, chunk in enumerate(group[1]):
            column = parquet.metadata.row_group(group_index).column(j)
            label = f"{path} group {group_index} column {j}"
            if not statistics and (column.is_stats_set or 12 in chunk[3]):
                failures.append(f"{label}: statistics are written")
            if not page_index and (4 in chunk or 6 in chunk or column.has_offset_index or column.has_column_index):
                failures.append(f"{label}: a page index is written")
    return failures


def check_duckdb_filters(connection, path, source):
    """A filtered count from DuckDB, which reads the statistics, must equal PyArrow's count."""
    failures = []
    ids = source.column("int64")
    for predicate, mask in (
        ("int64 > 20000", pc.greater(ids, 20000)),
        ("int64 BETWEEN -1000 AND 1000", pc.and_(pc.greater_equal(ids, -1000), pc.less_equal(ids, 1000))),
    ):
        expected = pc.sum(pc.cast(pc.fill_null(mask, False), "int64")).as_py() or 0
        actual = connection.execute(f"SELECT count(*) FROM read_parquet(?) WHERE {predicate}", [str(path)]).fetchone()[0]
        if actual != expected:
            failures.append(f"{path}: DuckDB {predicate} counted {actual}, PyArrow {expected}")
    return failures


# The codecs the writer encodes, and the data page versions it writes.
CODECS = ("uncompressed", "snappy", "gzip", "zstd", "lz4", "lz4_raw", "brotli")
PAGE_VERSIONS = ("v1", "v2")
# The codecs of the encoding matrix: uncompressed, Snappy, and Zstd pages.
ENCODING_CODECS = ("uncompressed", "snappy", "zstd")
# The writer's page coalescing: immediate writes each append as it comes, buffered combines them.
BUFFERINGS = ("immediate", "buffered")

# The row group size of the generated sources.
SOURCE_ROW_GROUP_ROWS = 16_384


def parquet_rs_dump(binary, path):
    """The columns that parquet-rs reads from `path`, as the text of its dump: their
    values, levels, and paths."""
    return subprocess.run([str(binary), str(path)], capture_output=True, timeout=120, check=True).stdout


def rewrite(command):
    """Runs the rewriter. Its output is piped, so its exit is seen at once; a wait with a
    timeout alone looks for it at growing intervals."""
    done = subprocess.run(command, capture_output=True, text=True, timeout=120)
    if done.returncode:
        raise AssertionError(f"exit {done.returncode}: {' '.join(map(str, command))}\n{done.stderr}")


# Each value encoding the writer can choose, as rewrite options, with the
# encodings its column chunks must name in the footer. The dictionary bound
# of 4 KiB makes the dictionary fall back partway through a chunk. A dictionary
# of numbers ends with the page that passes its bound, so that case has short pages.
# No value of the table occurs twice, so none of its columns is smaller with one.
ENCODINGS = (
    ("dictionary-off", ["--dictionary=off"],
     {"string": ["PLAIN"]}, {"string": ["RLE_DICTIONARY"]}),
    ("dictionary-all", ["--dictionary=all"],
     {"int64": ["RLE_DICTIONARY"], "float64": ["RLE_DICTIONARY"], "string": ["RLE_DICTIONARY"]}, {"bool": ["RLE_DICTIONARY"]}),
    ("dictionary-auto", ["--dictionary=auto"],
     {"int64": ["PLAIN"], "string": ["PLAIN"]}, {"int64": ["RLE_DICTIONARY"], "float64": ["RLE_DICTIONARY"], "string": ["RLE_DICTIONARY"]}),
    ("dictionary-fallback", ["--dictionary=byte_arrays", "--dictionary-bytes=4096"],
     {"string": ["RLE_DICTIONARY", "PLAIN"]}, {}),
    ("delta-integers", ["--dictionary=off", "--integer=delta_binary_packed"],
     {"int64": ["DELTA_BINARY_PACKED"]}, {"int64": ["RLE_DICTIONARY"]}),
    ("delta-length", ["--dictionary=off", "--byte-array=delta_length_byte_array"],
     {"string": ["DELTA_LENGTH_BYTE_ARRAY"]}, {}),
    ("delta-bytes", ["--dictionary=off", "--byte-array=delta_byte_array"],
     {"string": ["DELTA_BYTE_ARRAY"]}, {}),
    ("byte-stream-split", ["--dictionary=off", "--float=byte_stream_split"],
     {"float64": ["BYTE_STREAM_SPLIT"]}, {}),
    ("boolean-rle", ["--dictionary=off", "--boolean=rle"],
     {"bool": ["RLE"]}, {}),
    ("byte-stream-split-fixed", ["--dictionary=off", "--integer=byte_stream_split", "--fixed-len=byte_stream_split"],
     {"int32": ["BYTE_STREAM_SPLIT"], "int64": ["BYTE_STREAM_SPLIT"], "fixed": ["BYTE_STREAM_SPLIT"]}, {}),
    ("delta-fixed", ["--dictionary=off", "--fixed-len=delta_byte_array"],
     {"fixed": ["DELTA_BYTE_ARRAY"]}, {}),
    ("all-encodings", ["--dictionary=all", "--dictionary-bytes=4096", "--page-rows=1000", "--integer=delta_binary_packed", "--byte-array=delta_byte_array", "--float=byte_stream_split", "--boolean=rle"],
     {"int64": ["RLE_DICTIONARY", "DELTA_BINARY_PACKED"], "float64": ["RLE_DICTIONARY", "BYTE_STREAM_SPLIT"], "string": ["RLE_DICTIONARY", "DELTA_BYTE_ARRAY"], "bool": ["RLE"]}, {"bool": ["RLE_DICTIONARY"]}),
    ("auto-encodings", ["--dictionary=off", "--integer=auto", "--byte-array=auto", "--float=auto", "--fixed-len=auto", "--boolean=auto"],
     {"int32": ["DELTA_BINARY_PACKED"], "int64": ["DELTA_BINARY_PACKED"], "string": ["DELTA_BYTE_ARRAY"], "fixed": ["DELTA_BYTE_ARRAY"]}, {}),
)


# The columns DuckDB refuses, by encoding case, with the refusal it gives. DuckDB
# reads the other columns of such a file, and the refusal must name the encoding.
DUCKDB_REFUSALS = {
    "byte-stream-split-fixed": ("int32", "int64", "fixed", "BYTE_STREAM_SPLIT encoding is only supported for FLOAT or DOUBLE data"),
}


# The codecs DuckDB refuses, with the refusal it gives. Its reader has no LZ4
# (Hadoop framing) pages, and the refusal must name the codec.
DUCKDB_CODEC_REFUSALS = {"lz4": 'Unsupported compression codec "LZ4"'}


def expect_duckdb_refusal(connection, target, message):
    """DuckDB must refuse `target` with an error that contains `message`."""
    try:
        connection.execute("SELECT * FROM read_parquet(?)", [str(target)]).fetchall()
    except duckdb.Error as error:
        if message in str(error):
            return
        raise
    raise AssertionError(f"DuckDB reads {target}; DUCKDB_CODEC_REFUSALS must be updated")


def check_duckdb_values(connection, target, table, case):
    """DuckDB's rows of `target` equal the table's, except for the columns DUCKDB_REFUSALS lists for `case`.

    Those columns must be refused with the recorded message, so a DuckDB that starts
    reading them fails the check and the table is updated.
    """
    refused = DUCKDB_REFUSALS.get(case)
    if refused is None:
        return connection.execute("SELECT * FROM read_parquet(?)", [str(target)]).fetchall() == list(zip(*(column.to_pylist() for column in table.columns)))
    *names, message = refused
    kept = [name for name in table.column_names if name not in names]
    actual = connection.execute(f"SELECT {', '.join(kept)} FROM read_parquet(?)", [str(target)]).fetchall()
    if actual != list(zip(*(table.column(name).to_pylist() for name in kept))):
        return False
    for name in names:
        try:
            connection.execute(f"SELECT {name} FROM read_parquet(?)", [str(target)]).fetchall()
        except duckdb.Error as error:
            if message not in str(error):
                raise
            continue
        raise AssertionError(f"DuckDB reads {name} in {target}; DUCKDB_REFUSALS must be updated")
    return True

# Bound options: flags, the truncation limit (None keeps bounds whole), and the
# longest bound that may be written (None writes any length).
BOUNDS = (
    ("whole", [], None, None),
    ("truncate-8", ["--truncate-bounds=8"], 8, None),
    ("truncate-4", ["--truncate-bounds=4"], 4, None),
    ("omitted", ["--truncate-bounds=8", "--max-bound-bytes=6"], 8, 6),
)

# Writer options that remove the statistics or the page index: flags, whether the
# statistics are written, and whether the page index is written.
ABSENT = (
    ("statistics-off", ["--statistics=off"], False, True),
    ("page-index-off", ["--page-index=off"], True, False),
    ("both-off", ["--statistics=off", "--page-index=off"], False, False),
)

# Compression levels written and read back: codec and level. Each pair of levels
# in LEVEL_PAIRS must write files of different sizes. REFUSED_LEVELS are levels
# the writer must refuse: out of range, or on a codec without levels.
LEVELS = (("zstd", 1), ("zstd", 19), ("brotli", 0), ("brotli", 11))
LEVEL_PAIRS = (("zstd", 1, 19), ("brotli", 0, 11))
REFUSED_LEVELS = (("zstd", 30), ("brotli", 12), ("snappy", 3))

ENCODING_IDS = {"PLAIN": 0, "RLE": 3, "DELTA_BINARY_PACKED": 5, "DELTA_LENGTH_BYTE_ARRAY": 6,
                "DELTA_BYTE_ARRAY": 7, "RLE_DICTIONARY": 8, "BYTE_STREAM_SPLIT": 9}


def page_encodings(data, column):
    """The (page type, encoding) of each page of a column chunk, read from the page headers.

    Page type 0 is a data page, 2 a dictionary page, and 3 a data page v2. The
    encoding is field 2 of a v1 data page or dictionary header, and field 4 of
    a v2 data page header.
    """
    start = column.dictionary_page_offset if column.dictionary_page_offset is not None else column.data_page_offset
    pos, end = start, start + column.total_compressed_size
    pages = []
    while pos < end:
        reader = Compact(data, pos)
        header = reader.struct()
        if 8 in header:
            encoding = header[8][4]
        elif 5 in header:
            encoding = header[5][2]
        else:
            encoding = header[7][2]
        pages.append((header[1], encoding))
        pos = reader.pos + header[3]
    return pages


def check_encodings(path, expected_present, expected_absent):
    """Checks the encodings of each column chunk of the first row group.

    The footer names the encodings a chunk uses, and the page headers must use
    them: each expected encoding appears in a page, and each forbidden one in
    none. A chunk that uses RLE_DICTIONARY has a dictionary page, which comes
    before its data pages. Returns a list of failures.
    """
    failures = []
    data = Path(path).read_bytes()
    metadata = pq.ParquetFile(path).metadata
    for index in range(metadata.num_columns):
        column = metadata.row_group(0).column(index)
        name = column.path_in_schema
        named = set(column.encodings)
        pages = page_encodings(data, column)
        # A dictionary page's PLAIN encoding is not the encoding of any value, so only data pages count.
        used = {encoding for kind, encoding in pages if kind != 2}
        for encoding in expected_present.get(name, []):
            if ENCODING_IDS[encoding] not in used:
                failures.append(f"{path}: {name} has no page with {encoding}; pages use {sorted(used)}")
            if encoding not in named:
                failures.append(f"{path}: {name} names {sorted(named)}, expected {encoding}")
        for encoding in expected_absent.get(name, []):
            if ENCODING_IDS[encoding] in used or encoding in named:
                failures.append(f"{path}: {name} uses {encoding}, which it must not use")
        dictionary_pages = [i for i, (kind, _) in enumerate(pages) if kind == 2]
        if ENCODING_IDS["RLE_DICTIONARY"] in used and not dictionary_pages:
            failures.append(f"{path}: {name} uses RLE_DICTIONARY without a dictionary page")
        if dictionary_pages and column.dictionary_page_offset is None:
            failures.append(f"{path}: {name} has a dictionary page the footer does not name")
        if column.dictionary_page_offset is not None and column.dictionary_page_offset >= column.data_page_offset:
            failures.append(f"{path}: {name} dictionary page follows its data pages")
    return failures


def check_parquet_rs(binary, expected, target):
    """parquet-rs must decode the output to the same values, levels, and paths as `expected`, the dump of the source."""
    if parquet_rs_dump(binary, target) != expected:
        return [f"{target}: parquet-rs values, levels, or paths differ from the source"]
    return []


# The annotations the annotated columns take, with the logical and converted type names PyArrow reports for them.
ANNOTATIONS = {"doc": ("JSON", "JSON"), "kind": ("ENUM", "ENUM"), "blob": ("BSON", "BSON")}


def equal_annotated(expected, actual):
    """Whether the annotated columns hold the same values and nulls. PyArrow reads JSON as text and ENUM and BSON as binary, so the values compare as Python objects."""
    for name in expected.column_names:
        left = expected.column(name).to_pylist()
        right = actual.column(name).to_pylist()
        if name == "kind":
            right = [None if value is None else value.decode() for value in right]
        if left != right:
            return False
    return True


def check_annotations(path):
    """Each annotated column must name its annotation in both its logical and its converted type, as PyArrow reads them."""
    failures = []
    schema = pq.ParquetFile(path).schema
    for index in range(len(schema)):
        column = schema.column(index)
        if column.name not in ANNOTATIONS:
            continue
        logical, converted = ANNOTATIONS[column.name]
        if column.logical_type.type != logical or column.converted_type != converted:
            failures.append(f"{path}: {column.name} is {column.logical_type.type}/{column.converted_type}, expected {logical}/{converted}")
    return failures


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rewrite", type=Path, required=True)
    parser.add_argument("--parquet-rs", type=Path, required=True)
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
        "int32": pa.array([None if i % 5 == 3 else (i - 32768) * 977 for i in indices], pa.int32()),
        "fixed": pa.array([None if i % 7 == 0 else bytes([(i >> 8) & 0xFF, i & 0xFF, 0x5A]) for i in indices], pa.binary(3)),
    })
    cases = []
    connection = duckdb.connect()
    connection.execute("SET threads=1")
    expected_rows_plain = list(zip(*(column.to_pylist() for column in table.columns)))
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
        expected_dump = parquet_rs_dump(args.parquet_rs, source)
        for codec in CODECS:
            for version in PAGE_VERSIONS:
                target = args.directory / f"native-{name}-{codec}-{version}-{args.rows}.parquet"
                if target.exists():
                    raise FileExistsError(target)
                command = [args.rewrite.resolve(), source, target, codec]
                if version == "v2":
                    command.append("--page-v2")
                rewrite(command)
                actual = pq.read_table(target, page_checksum_verification=True)
                if not equal_values(source_table, actual):
                    raise AssertionError(f"PyArrow schema/values/nulls differ: {target}")
                if codec in DUCKDB_CODEC_REFUSALS:
                    expect_duckdb_refusal(connection, target, DUCKDB_CODEC_REFUSALS[codec])
                elif connection.execute("SELECT * FROM read_parquet(?)", [str(target)]).fetchall() != expected_rows:
                    raise AssertionError(f"DuckDB values/nulls differ: {target}")
                if parquet_rs_dump(args.parquet_rs, target) != expected_dump:
                    raise AssertionError(f"parquet-rs values, levels, or paths differ: {target}")
                failures = check_statistics_and_index(target, source_table)
                if codec not in DUCKDB_CODEC_REFUSALS:
                    failures += check_duckdb_filters(connection, target, source_table)
                if failures:
                    raise AssertionError("\n".join(failures[:20]))
                metadata = pq.ParquetFile(target).metadata
                cases.append({"source": str(source), "output": str(target), "rows": args.rows,
                              "row_groups": metadata.num_row_groups, "compression": codec, "page_version": version,
                              "source_bytes": source.stat().st_size, "output_bytes": target.stat().st_size,
                              "pyarrow": pa.__version__, "duckdb": duckdb.__version__, "status": "pass"})
                readers = "PyArrow and parquet-rs; DuckDB refuses the codec" if codec in DUCKDB_CODEC_REFUSALS else "PyArrow, DuckDB, and parquet-rs"
                print(f"PASS {target.name}: {readers}", flush=True)
    # The encoding matrix rewrites the PLAIN source, the first one written above.
    plain_source = args.directory / f"source-plain-{args.rows}.parquet"
    expected_dump = parquet_rs_dump(args.parquet_rs, plain_source)
    for name, flags, present, absent in ENCODINGS:
        for codec in ENCODING_CODECS:
            for version in PAGE_VERSIONS:
                pages = {}
                for buffering in BUFFERINGS:
                    target = args.directory / f"encoded-{name}-{codec}-{version}-{buffering}-{args.rows}.parquet"
                    if target.exists():
                        raise FileExistsError(target)
                    command = [args.rewrite.resolve(), plain_source, target, codec, buffering, *flags]
                    if version == "v2":
                        command.append("--page-v2")
                    rewrite(command)
                    actual = pq.read_table(target, page_checksum_verification=True)
                    if not equal_values(table, actual):
                        raise AssertionError(f"PyArrow schema/values/nulls differ: {target}")
                    if not check_duckdb_values(connection, target, table, name):
                        raise AssertionError(f"DuckDB values/nulls differ: {target}")
                    failures = check_encodings(target, present, absent) + check_statistics_and_index(target, table)
                    if name not in DUCKDB_REFUSALS:
                        failures += check_duckdb_filters(connection, target, table)
                    failures += check_parquet_rs(args.parquet_rs, expected_dump, target)
                    if failures:
                        raise AssertionError("\n".join(failures[:20]))
                    pages[buffering] = page_count(target)
                    metadata = pq.ParquetFile(target).metadata
                    cases.append({"source": str(plain_source), "output": str(target), "rows": args.rows,
                                  "row_groups": metadata.num_row_groups, "compression": codec, "page_version": version,
                                  "encoding": name, "buffering": buffering, "pages": pages[buffering],
                                  "source_bytes": plain_source.stat().st_size, "output_bytes": target.stat().st_size,
                                  "pyarrow": pa.__version__, "duckdb": duckdb.__version__, "status": "pass"})
                    print(f"PASS encoded-{name}-{codec}-{version}-{buffering}: PyArrow, DuckDB, and parquet-rs; encodings as requested", flush=True)
                # Coalescing never writes more pages than the small appends of the source,
                # and once a source holds whole row groups it combines them into fewer
                # pages; a smaller source can be cut at the dictionary bound as often.
                if pages["buffered"] > pages["immediate"] or (args.rows >= SOURCE_ROW_GROUP_ROWS and pages["buffered"] == pages["immediate"]):
                    raise AssertionError(f"encoded-{name}-{codec}-{version}: buffered writes {pages['buffered']} pages, immediate {pages['immediate']}")
    # The JSON, ENUM, and BSON annotations, written by the schema writer from a plain source.
    annotated = pa.table({
        "doc": pa.array([None if i % 7 == 0 else '{"n": ' + str(i) + "}" for i in indices], pa.string()),
        "kind": pa.array([["red", "green", "blue"][i % 3] for i in indices], pa.string()),
        "blob": pa.array([None if i % 7 == 0 else bytes([0xFF, (i >> 8) & 0xFF, i & 0xFF]) for i in indices], pa.binary()),
    })
    annotated_source = args.directory / f"annotated-source-{args.rows}.parquet"
    if annotated_source.exists():
        raise FileExistsError(annotated_source)
    pq.write_table(annotated, annotated_source, row_group_size=16_384, data_page_size=1024, store_schema=False)
    annotated_dump = parquet_rs_dump(args.parquet_rs, annotated_source)
    for codec in CODECS:
        for version in PAGE_VERSIONS:
            target = args.directory / f"annotated-{codec}-{version}-{args.rows}.parquet"
            if target.exists():
                raise FileExistsError(target)
            command = [args.rewrite.resolve(), annotated_source, target, codec,
                       "--annotate=doc:json", "--annotate=kind:enum", "--annotate=blob:bson"]
            if version == "v2":
                command.append("--page-v2")
            rewrite(command)
            actual = pq.read_table(target, page_checksum_verification=True)
            if not equal_annotated(annotated, actual):
                raise AssertionError(f"PyArrow values/nulls differ: {target}")
            failures = check_annotations(target) + check_statistics_and_index(target, annotated)
            failures += check_parquet_rs(args.parquet_rs, annotated_dump, target)
            if failures:
                raise AssertionError("\n".join(failures[:20]))
            metadata = pq.ParquetFile(target).metadata
            cases.append({"source": str(annotated_source), "output": str(target), "rows": args.rows,
                          "row_groups": metadata.num_row_groups, "compression": codec, "page_version": version,
                          "annotations": ["JSON", "ENUM", "BSON"], "source_bytes": annotated_source.stat().st_size,
                          "output_bytes": target.stat().st_size, "pyarrow": pa.__version__, "status": "pass"})
            print(f"PASS annotated-{codec}-{version}: PyArrow and parquet-rs; JSON, ENUM, and BSON annotations as requested", flush=True)
    # The bounds: byte-array bounds truncated to a limit, and bounds too long to write.
    bounds_table = pa.table({
        "text": pa.array([None if i % 7 == 0 else f"{i % 50:02d}-shared-prefix-{i}" for i in indices], pa.string()),
        "blob": pa.array([None if i % 5 == 0 else (b"\xff" * 6 if i % 9 == 0 else b"") + bytes([i % 200, 9, i % 11])
                          for i in indices], pa.binary()),
        "word": pa.array(["zażółć gęślą jaźń ąęćż 漢字かな 𝛼𝛽𝛾"[i % 29:] + "\u07ff\ud7ff"[i % 2] * (i % 3) for i in indices], pa.string()),
        "key": pa.array([i.to_bytes(2, "big") * 8 for i in indices], pa.binary(16)),
    })
    bounds_source = args.directory / f"source-bounds-{args.rows}.parquet"
    if bounds_source.exists():
        raise FileExistsError(bounds_source)
    pq.write_table(bounds_table, bounds_source, row_group_size=16_384, data_page_size=1024,
                   write_page_checksum=True, store_schema=False)
    expected_rows_bounds = list(zip(*(column.to_pylist() for column in bounds_table.columns)))
    expected_dump = parquet_rs_dump(args.parquet_rs, bounds_source)
    for name, flags, limit, max_bound in BOUNDS:
        for version in PAGE_VERSIONS:
            target = args.directory / f"bounds-{name}-{version}-{args.rows}.parquet"
            if target.exists():
                raise FileExistsError(target)
            command = [args.rewrite.resolve(), bounds_source, target, "uncompressed", *flags]
            if version == "v2":
                command.append("--page-v2")
            rewrite(command)
            actual = pq.read_table(target, page_checksum_verification=True)
            if not equal_values(bounds_table, actual):
                raise AssertionError(f"PyArrow schema/values/nulls differ: {target}")
            if connection.execute("SELECT * FROM read_parquet(?)", [str(target)]).fetchall() != expected_rows_bounds:
                raise AssertionError(f"DuckDB values/nulls differ: {target}")
            failures = check_bounds(target, bounds_table, limit, max_bound) + check_parquet_rs(args.parquet_rs, expected_dump, target)
            if failures:
                raise AssertionError("\n".join(failures[:20]))
            metadata = pq.ParquetFile(target).metadata
            cases.append({"source": str(bounds_source), "output": str(target), "rows": args.rows,
                          "row_groups": metadata.num_row_groups, "compression": "uncompressed", "page_version": version,
                          "bounds": name, "source_bytes": bounds_source.stat().st_size, "output_bytes": target.stat().st_size,
                          "pyarrow": pa.__version__, "duckdb": duckdb.__version__, "status": "pass"})
            print(f"PASS bounds-{name}-{version}: PyArrow, DuckDB, and parquet-rs; bounds and exactness as requested", flush=True)
    # Statistics and the page index can each be off; PyArrow, DuckDB, and parquet-rs must still read the file.
    plain_dump = parquet_rs_dump(args.parquet_rs, plain_source)
    for name, flags, statistics, page_index in ABSENT:
        for version in PAGE_VERSIONS:
            target = args.directory / f"absent-{name}-{version}-{args.rows}.parquet"
            if target.exists():
                raise FileExistsError(target)
            command = [args.rewrite.resolve(), plain_source, target, "uncompressed", *flags]
            if version == "v2":
                command.append("--page-v2")
            rewrite(command)
            actual = pq.read_table(target, page_checksum_verification=True)
            if not equal_values(table, actual):
                raise AssertionError(f"PyArrow schema/values/nulls differ: {target}")
            if connection.execute("SELECT * FROM read_parquet(?)", [str(target)]).fetchall() != expected_rows_plain:
                raise AssertionError(f"DuckDB values/nulls differ: {target}")
            failures = check_absent(target, statistics, page_index) + check_duckdb_filters(connection, target, table)
            failures += check_parquet_rs(args.parquet_rs, plain_dump, target)
            if failures:
                raise AssertionError("\n".join(failures[:20]))
            metadata = pq.ParquetFile(target).metadata
            cases.append({"source": str(plain_source), "output": str(target), "rows": args.rows,
                          "row_groups": metadata.num_row_groups, "compression": "uncompressed", "page_version": version,
                          "writer_options": name, "source_bytes": plain_source.stat().st_size, "output_bytes": target.stat().st_size,
                          "pyarrow": pa.__version__, "duckdb": duckdb.__version__, "status": "pass"})
            print(f"PASS absent-{name}-{version}: PyArrow, DuckDB, and parquet-rs; the requested parts are absent", flush=True)
    # Compression levels: each codec with a level writes files that every reader decodes, levels
    # that change the output, and the levels a codec does not take are refused.
    sizes = {}
    for codec, level in LEVELS:
        for version in PAGE_VERSIONS:
            target = args.directory / f"level-{codec}-{level}-{version}-{args.rows}.parquet"
            if target.exists():
                raise FileExistsError(target)
            command = [args.rewrite.resolve(), plain_source, target, codec, "--level", str(level)]
            if version == "v2":
                command.append("--page-v2")
            rewrite(command)
            actual = pq.read_table(target, page_checksum_verification=True)
            if not equal_values(table, actual):
                raise AssertionError(f"PyArrow schema/values/nulls differ: {target}")
            if connection.execute("SELECT * FROM read_parquet(?)", [str(target)]).fetchall() != expected_rows_plain:
                raise AssertionError(f"DuckDB values/nulls differ: {target}")
            failures = check_statistics_and_index(target, table) + check_parquet_rs(args.parquet_rs, plain_dump, target)
            if failures:
                raise AssertionError("\n".join(failures[:20]))
            sizes[(codec, level, version)] = target.stat().st_size
            metadata = pq.ParquetFile(target).metadata
            cases.append({"source": str(plain_source), "output": str(target), "rows": args.rows,
                          "row_groups": metadata.num_row_groups, "compression": codec, "page_version": version,
                          "compression_level": level, "source_bytes": plain_source.stat().st_size,
                          "output_bytes": sizes[(codec, level, version)], "pyarrow": pa.__version__,
                          "duckdb": duckdb.__version__, "status": "pass"})
            print(f"PASS level-{codec}-{level}-{version}: PyArrow, DuckDB, and parquet-rs", flush=True)
    for codec, low, high in LEVEL_PAIRS:
        for version in PAGE_VERSIONS:
            if sizes[(codec, low, version)] == sizes[(codec, high, version)]:
                raise AssertionError(f"{codec} levels {low} and {high} write the same size: the level had no effect")
    for codec, level in REFUSED_LEVELS:
        command = [args.rewrite.resolve(), plain_source, args.directory / f"refused-{codec}-{level}-{args.rows}.parquet", codec, "--level", str(level)]
        if subprocess.run(command, capture_output=True, timeout=120).returncode == 0:
            raise AssertionError(f"the writer accepted {codec} level {level}")
        print(f"PASS refused-{codec}-{level}: the writer refuses the level", flush=True)
    report = args.directory / f"writer-check-{args.rows}.json"
    with report.open("x") as output:
        json.dump(cases, output, indent=2)
        output.write("\n")
    connection.close()


if __name__ == "__main__":
    main()
