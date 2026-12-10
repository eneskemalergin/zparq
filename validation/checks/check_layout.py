"""Checks what a caller decides about a file that zparq writes: its key-value metadata, its
declared order, the encoding and codec of each column, and where the pages of its lists end.

    peer-python -B check_layout.py --record-write BIN --directory DIR

A table of flat and nested columns is written by zparq in small and large pages of both
versions. PyArrow must read the same values, the same metadata, and the settings as they
were asked for. DataFusion, whose reader is parquet-rs, answers range queries on it: it
finds the pages of the range in the page index, and skips to the same rows in every other
column by its offset index, so a list page that names a wrong first row gives other rows.
"""

import argparse
import json
from pathlib import Path
import random
import re
import subprocess

from datafusion import SessionConfig, SessionContext
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from equality import equal_values

ROWS = 6000
QUERIES = 12
PAGES = ([], ["--page-rows", "50", "--uncompressed"], ["--page-rows", "50", "--v2", "--snappy"], ["--page-rows", "700", "--v2"], ["--page-rows", "7"])
ENCODINGS = {"id": "DELTA_BINARY_PACKED", "mz": "BYTE_STREAM_SPLIT", "point.values.list.element": "BYTE_STREAM_SPLIT", "names.list.element": "DELTA_LENGTH_BYTE_ARRAY"}
# The codec and the level of single columns; the others have the file's codec.
CODECS = {"mz": ("UNCOMPRESSED", "-"), "point.n": ("SNAPPY", "-"), "names.list.element": ("ZSTD", "9")}
METADATA = {b"run": json.dumps({"instrument": "é"}).encode(), b"empty": b"", b"count": str(ROWS).encode()}


def source_table(rng):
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


def check_file(path, table, rng, codec):
    problems = []
    if not equal_values(table, pq.read_table(path, page_checksum_verification=True)):
        problems.append("PyArrow reads other values")
    file = pq.ParquetFile(path)
    kept = {key: value for key, value in (file.metadata.metadata or {}).items() if key != b"ARROW:schema"}
    if kept != METADATA:
        problems.append(f"metadata {kept}")
    for group in range(file.metadata.num_row_groups):
        declared = file.metadata.row_group(group).sorting_columns
        if [(column.column_index, column.descending) for column in declared] != [(0, False)]:
            problems.append(f"row group {group} declares the order {declared}")
        for index in range(file.metadata.num_columns):
            chunk = file.metadata.row_group(group).column(index)
            if not chunk.has_column_index or not chunk.has_offset_index:
                problems.append(f"{chunk.path_in_schema} has no page index")
            wanted = ENCODINGS.get(chunk.path_in_schema)
            if wanted and (wanted not in chunk.encodings or "RLE_DICTIONARY" in chunk.encodings):
                problems.append(f"{chunk.path_in_schema} is encoded as {chunk.encodings}")
            wanted = CODECS.get(chunk.path_in_schema, (codec,))[0]
            if chunk.compression != wanted:
                problems.append(f"{chunk.path_in_schema} is compressed with {chunk.compression}, not {wanted}")
    context = SessionContext(SessionConfig().set("datafusion.execution.parquet.pushdown_filters", "true").set("datafusion.execution.parquet.enable_page_index", "true").with_target_partitions(1))
    context.register_parquet("t", str(path))
    pruned = 0
    for _ in range(QUERIES):
        low = rng.randrange(ROWS)
        high = min(ROWS - 1, low + rng.choice((0, 3, 60, 900)))
        query = f"SELECT * FROM t WHERE id BETWEEN {low} AND {high}"
        try:
            got = pa.Table.from_batches(context.sql(query).collect(), table.schema.remove_metadata())
        except Exception as error:
            problems.append(f"DataFusion: {str(error)[:200]}")
            continue
        expected = table.filter(pc.and_(pc.greater_equal(table["id"], low), pc.less_equal(table["id"], high)))
        if not equal_values(expected.combine_chunks(), got.sort_by("id").combine_chunks()):
            problems.append(f"DataFusion reads other rows for {low} to {high}")
        plan = str(context.sql(f"EXPLAIN ANALYZE {query}").collect()[0].to_pydict())
        pruned += bool(re.search(r"page_index_rows_pruned=[1-9]", plan))
    return problems, pruned


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--record-write", type=Path, required=True)
    parser.add_argument("--directory", type=Path, required=True)
    args = parser.parse_args()
    args.directory.mkdir(parents=True, exist_ok=True)
    rng = random.Random(3)
    table = source_table(rng)
    source = args.directory / "source.parquet"
    pq.write_table(table, source)
    failures = 0
    settings = [part for path, encoding in ENCODINGS.items() for part in ("--column", path, encoding.lower())]
    settings += [part for path, (codec, level) in CODECS.items() for part in ("--column-codec", path, codec.lower(), level)]
    for number, pages in enumerate(PAGES):
        target = args.directory / f"layout-{number}.parquet"
        subprocess.run([str(args.record_write.resolve()), str(source), str(target), "--keep-metadata", "--sorted", "0", "--group-rows", "2500", *settings, *pages], check=True, timeout=60)
        codec = "UNCOMPRESSED" if "--uncompressed" in pages else "SNAPPY" if "--snappy" in pages else "ZSTD"
        problems, pruned = check_file(target, table, rng, codec)
        if "50" in pages and pruned == 0:
            problems.append("DataFusion skipped no page, so the index was not tried")
        failures += bool(problems)
        print(f"{'FAIL' if problems else 'PASS'} pages {' '.join(pages) or 'by default'}: {'; '.join(problems[:4]) or f'the page index narrowed {pruned} of {QUERIES} queries'}")
    print(f"checks={len(PAGES)} failures={failures}")
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
