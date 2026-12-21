"""Files that zparq writes, read by others.

    write_check.py random --validate BIN --seed N [--cases N] [--part K/N]
    write_check.py tables --record-write BIN [--options=TEXT] [--part K/N] FILE...
    write_check.py layout --record-write BIN
    all: --directory DIR, and but for layout --zparq DUMP --parquet-rs DUMP

`random` takes the files of `validate random --keep`: one by a RecordWriter and one by any
writer for each table, under random options. `tables` writes the records of given files again.
PyArrow must read the types and the values of the source from each file, to the bit of a
float, DuckDB the same rows, and parquet-rs what zparq reads. `audit` holds each file against
its rows and its options.

`layout` writes a table under the settings that a caller has: metadata, a declared order, and
an encoding and a codec by column. DataFusion, whose reader is parquet-rs, answers range
queries on it. It skips pages by the page index and goes to the same rows of the other
columns, so a page of a list that names a wrong first row gives other rows.

DIR keeps the files of a failed run.
"""

import argparse
import json
from pathlib import Path
import random
import re
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).parent))  # python -I leaves it out
from single_thread import connect, duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.ipc as ipc
import pyarrow.parquet as pq

import dumps
from audit import audit
from equality import equal_values, holds, plain_leaf

DUCKDB_REFUSES = ('Unsupported compression codec "LZ4"', "BYTE_STREAM_SPLIT encoding is only supported for FLOAT, DOUBLE, INT32 or INT64 data")
AUDITED_VALUES = 300_000
# DuckDB sorts whole tables in memory to compare them.
MOST_SORTED_BYTES = 1 << 20
# What `record-write` asks for without an option that says otherwise.
DEFAULTS = {"compression": "zstd", "page_version": "v1", "dictionary": "auto", "columns": [], "checksums": True, "statistics": True, "page_index": True,
            "truncate_bounds": None, "max_bound_bytes": 4096, "encodings": dict.fromkeys(("integer", "byte_array", "float", "fixed_len_byte_array", "boolean"), "plain")}


class Check:
    def __init__(self, directory):
        self.files = []
        self.failures = 0
        self.compared = 0
        self.connection = connect()
        directory.mkdir(parents=True, exist_ok=True)

    def faults(self, path, faults):
        for fault in faults:
            self.failures += 1
            print(f"FAIL\t{path}: {fault}", flush=True)

    def duckdb(self, source, path):
        """What DuckDB reads otherwise than from `source`, a file of the same table by another writer, or the
        one it was read from, if it takes that. It fails on times beyond a day, which random tables have,
        and cuts an INT96 to microseconds, where the copy has nanoseconds in an INT64."""
        columns = ", ".join('"' + field.name.replace('"', '""') + '"' for field in pq.read_schema(source) if not holds(field.type, pa.types.is_time))
        if not columns or any(column.physical_type == "INT96" for column in pq.ParquetFile(source).schema):
            return

        def missing(target):
            # EXCEPT ALL keeps duplicates, so among as many rows it finds a difference from either side.
            query = f"SELECT count(*) - (SELECT count(*) FROM read_parquet($2)), (SELECT count(*) FROM (SELECT {columns} FROM read_parquet($1) EXCEPT ALL SELECT {columns} FROM read_parquet($2))) FROM read_parquet($1)"
            return self.connection.execute(query, [str(source), str(target)]).fetchone()

        try:
            different = missing(path) != (0, 0)
        except duckdb.Error as error:
            try:
                missing(source)
            except duckdb.Error:
                return
            if not any(text in str(error) for text in DUCKDB_REFUSES):
                yield f"DuckDB: {str(error)[:300]}"
            return
        self.compared += 1
        if different:
            yield "DuckDB reads other rows"

    def filters(self, path, source):
        """DuckDB skips row groups by their statistics, and must find all rows that a filter keeps."""
        for name, column in zip(source.column_names, source.columns):
            column = plain_leaf(column.combine_chunks())
            present = column.drop_null() if pa.types.is_integer(column.type) or pa.types.is_string(column.type) else ()
            if len(present):
                value = present[len(present) // 2]
                kept = pc.sum(pc.less_equal(column, value)).as_py()
                try:
                    found = self.connection.execute(f'SELECT count(*) FROM read_parquet(?) WHERE "{name}" <= ?', [str(path), value.as_py()]).fetchone()[0]
                except duckdb.Error:
                    continue
                if found != kept:
                    yield f"DuckDB finds {found} rows with {name} up to {str(value)[:40]}, not {kept}"

    def end(self, args):
        """parquet-rs must read each file as zparq does. Then the exit status."""
        pa.default_memory_pool().release_unused()
        if not self.files or not self.compared:
            print("FAIL\tnothing was compared")
            return 1
        for path in self.files:
            reading = dumps.read(args.zparq, args.parquet_rs, path, "records")
            if reading.outcome != "pass":
                self.faults(path, [f"zparq and parquet-rs: {reading.outcome} {'; '.join(reading.details[:3])}"])
        print(f"files={len(self.files)} read by DuckDB={self.compared} failures={self.failures}")
        return 1 if self.failures else 0


def random_tables(args, check):
    subprocess.run([args.validate, "random", "--seed", args.seed, "--cases", args.cases, "--part", args.part, "--keep", args.directory], check=True)
    for told in sorted(args.directory.glob("*.json"), key=lambda path: int(path.stem)):
        source = ipc.open_file(told.with_suffix(".arrow")).read_all()
        for name, case in zip(("first", "second"), json.loads(told.read_text()), strict=True):
            path = told.with_suffix(f".{name}.parquet")
            check.files.append(path)
            check.faults(path, audit(path, case["options"]))
            # A BufferedWriter knows only the physical types of its columns.
            if case["way"] == "buffered":
                continue
            read = pq.read_table(path, page_checksum_verification=True)
            if not equal_values(source, read):
                check.faults(path, ["PyArrow reads other types or values"])
            elif path.stat().st_size <= MOST_SORTED_BYTES:
                twin = told.with_suffix(".pyarrow")
                pq.write_table(read, twin)
                check.faults(path, check.duckdb(twin, path))
            check.faults(path, check.filters(path, source))


def tables(args, check):
    part, parts = map(int, args.part.split("/"))
    # The largest first, so that the parts take about the same time.
    for number, source in enumerate(sorted(args.files, key=lambda path: path.stat().st_size, reverse=True)[part::parts]):
        path = args.directory / f"{number}-{source.stem}.parquet"
        subprocess.run([args.record_write.resolve(), source, path, *args.options.split()], check=True, capture_output=True, timeout=900)
        check.files.append(path)
        expected = pq.read_table(source)
        if not equal_values(expected, pq.read_table(path, page_checksum_verification=True)):
            check.faults(path, ["PyArrow reads other types or values"])
        check.faults(path, check.duckdb(source, path))
        if not args.options and expected.num_rows * expected.num_columns <= AUDITED_VALUES:
            check.faults(path, audit(path, DEFAULTS))


ROWS = 6000
QUERIES = 12
PAGES = ([], ["--page-rows", "50", "--uncompressed"], ["--page-rows", "50", "--v2", "--snappy"], ["--page-rows", "700", "--v2"], ["--page-rows", "7"])
# The encoding, the codec, and the level of single columns.
SETTINGS = {"id": ("delta_binary_packed", None, None), "mz": ("byte_stream_split", "uncompressed", None), "point.n": (None, "snappy", None),
            "point.values.list.element": ("byte_stream_split", None, None), "names.list.element": ("delta_length_byte_array", "zstd", "9")}
METADATA = {b"run": json.dumps({"instrument": "é"}).encode(), b"empty": b"", b"count": str(ROWS).encode()}


def layout_table(rng):
    """Rows sorted by `id`, with lists from none to longer than the small pages hold."""
    def items(make):
        kind = rng.random()
        return None if kind < 0.05 else [None if rng.random() < 0.1 else make() for _ in range(rng.choice((0, 0, 1, 3, 8, 20)) if kind < 0.98 else 180)]

    return pa.table({
        "id": pa.array(range(ROWS), pa.int64()),
        "mz": pa.array([100 + i * 0.01 for i in range(ROWS)], pa.float64()),
        "names": pa.array([items(lambda: rng.choice(("a", "bb", "é", ""))) for _ in range(ROWS)], pa.list_(pa.string())),
        "point": pa.array([None if i % 17 == 3 else {"n": i, "values": items(lambda: rng.uniform(0, 1))} for i in range(ROWS)],
                          pa.struct([("n", pa.int32()), ("values", pa.list_(pa.float64()))])),
    }).replace_schema_metadata(METADATA)


def layout(args, check):
    rng = random.Random(3)
    table = layout_table(rng)
    source = args.directory / "source.parquet"
    pq.write_table(table, source)
    given = [text for path, settings in SETTINGS.items() for text in ("--column", path, *(setting or "none" for setting in settings))]
    columns = [{"path": path, "encoding": encoding, "compression": codec} for path, (encoding, codec, _) in SETTINGS.items()]
    for number, pages in enumerate(PAGES):
        path = args.directory / f"layout-{number}.parquet"
        subprocess.run([args.record_write.resolve(), source, path, "--keep-metadata", "--sorted", "0", "--group-rows", "2500", *given, *pages], check=True, timeout=60)
        codec = next((name for name in ("uncompressed", "snappy") if f"--{name}" in pages), "zstd")
        check.faults(path, audit(path, {**DEFAULTS, "columns": columns, "compression": codec, "page_version": "v2" if "--v2" in pages else "v1"}))
        read = pq.read_table(path, page_checksum_verification=True)
        if not equal_values(table, read):
            check.faults(path, ["PyArrow reads other values"])
        kept = {key: value for key, value in read.schema.metadata.items() if key != b"ARROW:schema"}
        if kept != METADATA:
            check.faults(path, [f"metadata {kept}"])
        said = pq.ParquetFile(path).metadata
        if any([(column.column_index, column.descending) for column in said.row_group(group).sorting_columns] != [(0, False)] for group in range(said.num_row_groups)):
            check.faults(path, ["another order is declared"])
        faults, pruned = range_queries(path, table, rng)
        if "50" in pages and pruned == 0:
            faults.append("DataFusion skipped no page, so the index was not tried")
        check.faults(path, faults)
        print(f"pages {' '.join(pages) or 'by default'}: the page index narrowed {pruned} of {QUERIES} queries", flush=True)
    print(f"files={len(PAGES)} failures={check.failures}")
    return 1 if check.failures else 0


def range_queries(path, table, rng):
    from datafusion import SessionConfig, SessionContext
    config = SessionConfig().set("datafusion.execution.parquet.pushdown_filters", "true").set("datafusion.execution.parquet.enable_page_index", "true")
    context = SessionContext(config.with_target_partitions(1))
    context.register_parquet("t", str(path))
    faults, pruned = [], 0
    for _ in range(QUERIES):
        low = rng.randrange(ROWS)
        high = min(ROWS - 1, low + rng.choice((0, 3, 60, 900)))
        query = f"SELECT * FROM t WHERE id BETWEEN {low} AND {high}"
        got = pa.Table.from_batches(context.sql(query).collect(), table.schema.remove_metadata())
        expected = table.filter(pc.and_(pc.greater_equal(table["id"], low), pc.less_equal(table["id"], high)))
        if not equal_values(expected, got.sort_by("id")):
            faults.append(f"DataFusion reads other rows for {low} to {high}")
        plan = str(context.sql(f"EXPLAIN ANALYZE {query}").collect()[0].to_pydict())
        pruned += bool(re.search(r"page_index_rows_pruned=[1-9]", plan))
    return faults, pruned


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("job", choices=("random", "tables", "layout"))
    parser.add_argument("--directory", required=True, type=Path)
    parser.add_argument("--validate", type=Path)
    parser.add_argument("--record-write", type=Path)
    parser.add_argument("--zparq", type=Path)
    parser.add_argument("--parquet-rs", type=Path)
    parser.add_argument("--seed")
    parser.add_argument("--cases", default="250")
    parser.add_argument("--options", default="")
    parser.add_argument("--part", default="0/1")
    parser.add_argument("files", nargs="*", type=Path)
    args = parser.parse_args()
    check = Check(args.directory)
    if args.job == "layout":
        return layout(args, check)
    (random_tables if args.job == "random" else tables)(args, check)
    return check.end(args)


if __name__ == "__main__":
    sys.exit(main())
