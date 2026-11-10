"""Generate explicit small fixtures and independently check native rewrites.

Every codec the writer encodes, in data page v1 and v2, is read back by PyArrow
(checksums verified), DuckDB, and parquet-rs (its dump must equal the dump of the
PyArrow-written source). Each value encoding is checked the same way, with
uncompressed, Snappy, and Zstd pages in both versions, and its page and footer
encodings must match the request. Requires PyArrow and DuckDB. Outputs are
retained in the supplied directory; existing files are never replaced. This
command is separate from Zig tests.
"""

import argparse
import json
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
    The index locations come from the footer, and every page's offset, size,
    first row, null count, and bounds must agree with the values. Returns a list
    of failures.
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
            if stats.null_count != values.null_count:
                failures.append(f"{label}: null_count {stats.null_count} expected {values.null_count}")
            if present.length():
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
                        # -0.0 and +0.0 compare equal; the format writes a zero minimum as -0.0 and a zero maximum as +0.0.
                        got_low, got_high = struct.unpack("<d", mins[p])[0], struct.unpack("<d", maxs[p])[0]
                        zero_rule = (got_low != 0 or mins[p] == struct.pack("<d", -0.0)) and (got_high != 0 or maxs[p] == struct.pack("<d", 0.0))
                        matches = got_low == low and got_high == high and zero_rule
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
                decode = lambda b: struct.unpack("<d", b)[0]
            else:
                decode = lambda b: b
            if order != expected_order(decode, mins, maxs, null_pages):
                failures.append(f"{label}: boundary_order {order} disagrees with the page bounds")
        row_start += rows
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


def parquet_rs_dump(binary, path):
    """The columns that parquet-rs reads from `path`: their values, levels, and paths."""
    run = subprocess.run([str(binary), str(path)], capture_output=True, timeout=120, check=True)
    return [json.loads(line) for line in run.stdout.decode().splitlines()]


# Each value encoding the writer can choose, as rewrite options, with the
# encodings its column chunks must name in the footer. The dictionary bound
# of 4 KiB makes the dictionary fall back partway through a chunk.
ENCODINGS = (
    ("dictionary-off", ["--dictionary=off"],
     {"string": ["PLAIN"]}, {"string": ["RLE_DICTIONARY"]}),
    ("dictionary-all", ["--dictionary=all"],
     {"int64": ["RLE_DICTIONARY"], "float64": ["RLE_DICTIONARY"], "string": ["RLE_DICTIONARY"]}, {"bool": ["RLE_DICTIONARY"]}),
    ("dictionary-fallback", ["--dictionary-bytes=4096"],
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
    ("all-encodings", ["--dictionary=all", "--dictionary-bytes=4096", "--integer=delta_binary_packed", "--byte-array=delta_byte_array", "--float=byte_stream_split", "--boolean=rle"],
     {"int64": ["RLE_DICTIONARY", "DELTA_BINARY_PACKED"], "float64": ["RLE_DICTIONARY", "BYTE_STREAM_SPLIT"], "string": ["RLE_DICTIONARY", "DELTA_BYTE_ARRAY"], "bool": ["RLE"]}, {"bool": ["RLE_DICTIONARY"]}),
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
                subprocess.run(command, check=True, timeout=120)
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
                target = args.directory / f"encoded-{name}-{codec}-{version}-{args.rows}.parquet"
                if target.exists():
                    raise FileExistsError(target)
                command = [args.rewrite.resolve(), plain_source, target, codec, *flags]
                if version == "v2":
                    command.append("--page-v2")
                subprocess.run(command, check=True, timeout=120)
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
                metadata = pq.ParquetFile(target).metadata
                cases.append({"source": str(plain_source), "output": str(target), "rows": args.rows,
                              "row_groups": metadata.num_row_groups, "compression": codec, "page_version": version,
                              "encoding": name, "source_bytes": plain_source.stat().st_size, "output_bytes": target.stat().st_size,
                              "pyarrow": pa.__version__, "duckdb": duckdb.__version__, "status": "pass"})
                print(f"PASS encoded-{name}-{codec}-{version}: PyArrow, DuckDB, and parquet-rs; encodings as requested", flush=True)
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
            subprocess.run(command, check=True, timeout=120)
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
    report = args.directory / f"writer-check-{args.rows}.json"
    with report.open("x") as output:
        json.dump(cases, output, indent=2)
        output.write("\n")
    connection.close()


if __name__ == "__main__":
    main()
