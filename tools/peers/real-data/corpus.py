"""Writes the generated files of the real-data corpus, deterministically.

    peer-python -I -B corpus.py OUTPUT_DIRECTORY NAME...

NAME is a row of corpus.tsv whose source is `generated`. The writer of each
file is the pinned PyArrow or the pinned DuckDB, as the row's writer column
says; the seeds and sizes are fixed here, so the bytes depend only on the
pins. The recipe checks each file's SHA-256 against corpus.tsv.
"""

import math
import os
import random
import sys

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

BATCH = 50_000
TAGS = ["web", "mobile", "api", "beta", "eu", "us", "retry", "slow", "cache", "batch"]
COUNTRIES = ["DE", "FR", "US", "JP", "BR", "IN", "GB", "NG"]
SKUS = [f"SKU-{i:05d}" for i in range(500)]
STATUSES = ["OK", "WARN", "FAIL", "IDLE"]
EPOCH_US = 1_704_067_200_000_000  # 2024-01-01T00:00:00Z


def events_nested(path, rows, row_group_rows=None):
    """Event logs: a string list, a map, a struct, and a list of structs."""
    rng = random.Random(7)
    schema = pa.schema([
        ("event_id", pa.int64()),
        ("ts", pa.timestamp("us", "UTC")),
        ("tags", pa.list_(pa.string())),
        ("attributes", pa.map_(pa.string(), pa.string())),
        ("user", pa.struct([("id", pa.int64()), ("country", pa.string()), ("score", pa.float64())])),
        ("items", pa.list_(pa.struct([("sku", pa.string()), ("qty", pa.int32())]))),
    ])
    with pq.ParquetWriter(path, schema, compression="snappy", max_rows_per_page=20_000) as writer:
        for start in range(0, rows, BATCH):
            count = min(BATCH, rows - start)
            ids, stamps, tags, attributes, users, items = [], [], [], [], [], []
            for row in range(start, start + count):
                ids.append(row)
                stamps.append(EPOCH_US + row * 997)
                tags.append(None if row % 17 == 0 else [rng.choice(TAGS) for _ in range(rng.randrange(0, 4))])
                attributes.append([("region", rng.choice(COUNTRIES)), ("tier", str(rng.randrange(3)))] if row % 5 else None)
                users.append(None if row % 23 == 0 else {"id": rng.randrange(10**6), "country": rng.choice(COUNTRIES), "score": round(rng.random() * 100, 3)})
                items.append([{"sku": rng.choice(SKUS), "qty": rng.randrange(1, 9)} for _ in range(rng.randrange(0, 5))])
            writer.write_table(pa.table({
                "event_id": pa.array(ids, pa.int64()),
                "ts": pa.array(stamps, pa.timestamp("us", "UTC")),
                "tags": pa.array(tags, pa.list_(pa.string())),
                "attributes": pa.array(attributes, pa.map_(pa.string(), pa.string())),
                "user": pa.array(users, schema.field("user").type),
                "items": pa.array(items, schema.field("items").type),
            }, schema=schema), row_group_size=row_group_rows or count)


def timeseries(path, rows):
    """Sensor samples: timestamps, several float columns with few distinct values per page."""
    names = ["ts", "sensor", "temp", "pressure", "status"] + [f"axis_{i}" for i in range(10)]
    types = [pa.timestamp("ms"), pa.int32(), pa.float64(), pa.float32(), pa.string()] + [pa.float64()] * 10
    schema = pa.schema(list(zip(names, types)))
    with pq.ParquetWriter(path, schema, compression="zstd", data_page_version="2.0", max_rows_per_page=20_000) as writer:
        for start in range(0, rows, BATCH):
            count = min(BATCH, rows - start)
            cols = [[] for _ in names]
            for row in range(start, start + count):
                cols[0].append(1_704_067_200_000 + row * 1000)
                cols[1].append(row % 40)
                cols[2].append(round(20 + 5 * math.sin(row / 500.0), 1))
                cols[3].append(float(1013 + (row // 300) % 7))
                cols[4].append(STATUSES[(row // 1000) % 4])
                for axis in range(10):
                    cols[5 + axis].append(round(math.cos((row + axis) / 97.0), 2))
            writer.write_table(pa.table({name: pa.array(values, t) for name, values, t in zip(names, cols, types)}, schema=schema))


def matrix(path, rows, codec, dictionary, page_version, old_pages):
    """Twenty columns of mixed types, written with one set of writer options."""
    rng = random.Random(11)
    columns = {}
    columns["seq"] = pa.array(range(rows), pa.int64())
    columns["rand"] = pa.array([rng.randrange(10**9) for _ in range(rows)], pa.int64())
    columns["small"] = pa.array([rng.randrange(16) for _ in range(rows)], pa.int32())
    columns["flag"] = pa.array([rng.random() < 0.3 for _ in range(rows)], pa.bool_())
    columns["price"] = pa.array([round(rng.random() * 500, 2) for _ in range(rows)], pa.float64())
    columns["ratio"] = pa.array([round(rng.random(), 4) for _ in range(rows)], pa.float32())
    columns["country"] = pa.array([rng.choice(COUNTRIES) for _ in range(rows)], pa.string())
    columns["sku"] = pa.array([SKUS[rng.randrange(len(SKUS))] for _ in range(rows)], pa.string())
    columns["code"] = pa.array([f"{rng.randrange(16**8):08x}" for _ in range(rows)], pa.string())
    columns["note"] = pa.array([None if i % 9 == 0 else "note " * (i % 7) + str(i % 13) for i in range(rows)], pa.string())
    for i in range(4):
        columns[f"measure_{i}"] = pa.array([round(math.sin((r + i) / 13.0) * 100, 3) for r in range(rows)], pa.float64())
    columns["stamp"] = pa.array([EPOCH_US + r * 1000 for r in range(rows)], pa.timestamp("us"))
    columns["day"] = pa.array([r // 1440 for r in range(rows)], pa.date32())
    columns["bucket"] = pa.array([r % 100 for r in range(rows)], pa.uint16())
    table = pa.table(columns)
    options = dict(compression=codec, use_dictionary=dictionary, data_page_version=page_version, write_statistics=True)
    if old_pages:
        # Arrow 14 and parquet-cpp 1.5 bound pages by bytes only, with no row limit,
        # so a dictionary page can hold hundreds of thousands of values.
        options.update(dictionary_pagesize_limit=1 << 22, data_page_size=1 << 22, max_rows_per_page=1 << 30)
    else:
        options.update(data_page_size=1 << 20, max_rows_per_page=20_000)
    pq.write_table(table, path, row_group_size=50_000, **options)


def columns_wide(path, rows, count):
    """A table of `count` int64 columns, for the column-count axis."""
    schema = pa.schema([(f"c{i:04d}", pa.int64()) for i in range(count)])
    with pq.ParquetWriter(path, schema, compression="snappy", max_rows_per_page=20_000) as writer:
        for start in range(0, rows, BATCH):
            count_rows = min(BATCH, rows - start)
            arrays = [pa.array([(r * (i + 3)) % 1000 for r in range(start, start + count_rows)], pa.int64()) for i in range(count)]
            writer.write_table(pa.Table.from_arrays(arrays, schema=schema))


def long_stream(path, rows, batch_rows=1_000_000):
    """A long flat stream: six columns written batch by batch, so memory stays at one batch.
    The labels come from a 1,000-entry dictionary, and the values are computed from the row number."""
    labels = pa.array([f"label-{i:04d}-{'x' * (i % 40)}" for i in range(1024)], pa.string())
    schema = pa.schema([
        ("id", pa.int64()),
        ("group", pa.int32()),
        ("value", pa.float64()),
        ("flag", pa.bool_()),
        ("label", pa.string()),
        ("stamp", pa.timestamp("us")),
    ])
    with pq.ParquetWriter(path, schema, compression="snappy", max_rows_per_page=20_000) as writer:
        for start in range(0, rows, batch_rows):
            count = min(batch_rows, rows - start)
            ids = pa.array(range(start, start + count), pa.int64())
            groups = pc.cast(pc.bit_wise_and(ids, 97), pa.int32())
            values = pc.multiply(pc.cast(ids, pa.float64()), 0.37)
            flags = pc.equal(pc.bit_wise_and(ids, 3), 0)
            label_index = pc.bit_wise_and(ids, 1023)
            label_values = pc.take(labels, label_index)
            stamps = pc.cast(pc.multiply(ids, 1000), pa.timestamp("us"))
            writer.write_table(pa.table({
                "id": ids,
                "group": groups,
                "value": values,
                "flag": flags,
                "label": label_values,
                "stamp": stamps,
            }, schema=schema), row_group_size=batch_rows)


def tpch(scale, path):
    """TPC-H lineitem and orders, generated and written by the pinned DuckDB."""
    con = duckdb.connect()
    con.execute("SET memory_limit='1GB'")
    con.execute(f"SET temp_directory='{path}/duckdb-spill'")
    con.execute("SET threads=1")
    con.execute("INSTALL tpch")
    con.execute("LOAD tpch")
    con.execute(f"CALL dbgen(sf={scale})")
    for table in ("lineitem", "orders"):
        con.execute(f"COPY {table} TO '{path}/{table}_sf{str(scale).replace('.', '_')}_duckdb.parquet' (FORMAT parquet, ROW_GROUP_SIZE 1000000)")
    con.close()


def rewrite_modern(source, path):
    """Rewrites a Parquet file with PyArrow and 20,000-row pages, one batch at a time."""
    reader = pq.ParquetFile(source)
    with pq.ParquetWriter(path, reader.schema_arrow, compression="snappy", max_rows_per_page=20_000) as writer:
        for batch in reader.iter_batches(batch_size=BATCH, use_threads=False):
            writer.write_table(pa.Table.from_batches([batch]))


GENERATORS = {
    "events-nested-200k": lambda out: events_nested(f"{out}/events-nested-200k.parquet", 200_000),
    "events-nested-1m": lambda out: events_nested(f"{out}/events-nested-1m.parquet", 1_000_000),
    "timeseries-100k": lambda out: timeseries(f"{out}/timeseries-100k.parquet", 100_000),
    "timeseries-1m": lambda out: timeseries(f"{out}/timeseries-1m.parquet", 1_000_000),
    "matrix-none-v1": lambda out: matrix(f"{out}/matrix-none-v1.parquet", 200_000, "none", True, "1.0", False),
    "matrix-snappy-v1": lambda out: matrix(f"{out}/matrix-snappy-v1.parquet", 200_000, "snappy", True, "1.0", False),
    "matrix-gzip-v1": lambda out: matrix(f"{out}/matrix-gzip-v1.parquet", 200_000, "gzip", True, "1.0", False),
    "matrix-zstd-v2": lambda out: matrix(f"{out}/matrix-zstd-v2.parquet", 200_000, "zstd", True, "2.0", False),
    "matrix-lz4-raw-v2": lambda out: matrix(f"{out}/matrix-lz4-raw-v2.parquet", 200_000, "lz4_raw", True, "2.0", False),
    "matrix-brotli-v1": lambda out: matrix(f"{out}/matrix-brotli-v1.parquet", 200_000, "brotli", True, "1.0", False),
    "matrix-zstd-nodict-v2": lambda out: matrix(f"{out}/matrix-zstd-nodict-v2.parquet", 200_000, "zstd", False, "2.0", False),
    "matrix-snappy-oldpages": lambda out: matrix(f"{out}/matrix-snappy-oldpages.parquet", 200_000, "snappy", True, "1.0", True),
    "columns-1": lambda out: columns_wide(f"{out}/columns-1.parquet", 100_000, 1),
    "columns-20": lambda out: columns_wide(f"{out}/columns-20.parquet", 100_000, 20),
    "columns-100": lambda out: columns_wide(f"{out}/columns-100.parquet", 50_000, 100),
    "columns-1000": lambda out: columns_wide(f"{out}/columns-1000.parquet", 5_000, 1000),
    "tpch-sf0_1-duckdb": lambda out: tpch(0.1, out),
    "tpch-sf1-duckdb": lambda out: tpch(1, out),
    "tpch-sf10-duckdb": lambda out: tpch(10, out),
    "stream-100m": lambda out: long_stream(f"{out}/stream-100m.parquet", 100_000_000),
    "tpch-lineitem-sf1-pyarrow": lambda out: rewrite_modern(f"{out}/lineitem_sf1_duckdb.parquet", f"{out}/lineitem_sf1_pyarrow.parquet"),
}


def main():
    if len(sys.argv) < 3:
        sys.exit(__doc__.strip())
    out = sys.argv[1]
    os.makedirs(out, exist_ok=True)
    for name in sys.argv[2:]:
        GENERATORS[name](out)
        print(name)


if __name__ == "__main__":
    main()
