"""Generate explicit small fixtures and independently check native rewrites.

Every codec the writer encodes, in data page v1 and v2, is read back by PyArrow
(checksums verified), DuckDB, and parquet-rs (its dump must equal the dump of the
PyArrow-written source). Requires PyArrow and DuckDB. Outputs are retained in the
supplied directory; existing files are never replaced. This command is separate
from Zig tests.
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
                if stats.min != mm["min"].as_py() or stats.max != mm["max"].as_py():
                    failures.append(f"{label}: statistics {stats.min!r}..{stats.max!r} expected {mm['min'].as_py()!r}..{mm['max'].as_py()!r}")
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
CODECS = ("uncompressed", "snappy", "gzip", "zstd", "lz4_raw", "brotli")
PAGE_VERSIONS = ("v1", "v2")


def parquet_rs_dump(binary, path):
    """The columns that parquet-rs reads from `path`: their values, levels, and paths."""
    run = subprocess.run([str(binary), str(path)], capture_output=True, timeout=120, check=True)
    return [json.loads(line) for line in run.stdout.decode().splitlines()]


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
                if connection.execute("SELECT * FROM read_parquet(?)", [str(target)]).fetchall() != expected_rows:
                    raise AssertionError(f"DuckDB values/nulls differ: {target}")
                if parquet_rs_dump(args.parquet_rs, target) != expected_dump:
                    raise AssertionError(f"parquet-rs values, levels, or paths differ: {target}")
                failures = check_statistics_and_index(target, source_table) + check_duckdb_filters(connection, target, source_table)
                if failures:
                    raise AssertionError("\n".join(failures[:20]))
                metadata = pq.ParquetFile(target).metadata
                cases.append({"source": str(source), "output": str(target), "rows": args.rows,
                              "row_groups": metadata.num_row_groups, "compression": codec, "page_version": version,
                              "source_bytes": source.stat().st_size, "output_bytes": target.stat().st_size,
                              "pyarrow": pa.__version__, "duckdb": duckdb.__version__, "status": "pass"})
                print(f"PASS {target.name}: PyArrow, DuckDB, and parquet-rs", flush=True)
    report = args.directory / f"writer-check-{args.rows}.json"
    with report.open("x") as output:
        json.dump(cases, output, indent=2)
        output.write("\n")
    connection.close()


if __name__ == "__main__":
    main()
