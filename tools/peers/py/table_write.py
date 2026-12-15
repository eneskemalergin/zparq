"""Writes a table that is in memory with PyArrow, Polars, or DuckDB, for the time and the memory
of a write alone.

    peer-python table_write.py pyarrow|polars|duckdb SOURCE [OUT] [--codec NAME] [--level N]

The whole source is read first. Without OUT the program ends there, so that its time can be
taken away from that of a write. With OUT it writes the table as one file with row groups of up
to 2^20 rows, on one thread and with the writer's own defaults otherwise, and prints the bytes
of the file and by how many KiB the write raised the peak memory of the process above the table.
"""

import argparse
import ctypes
import os
from pathlib import Path

GROUP_ROWS = 1 << 20


def memory(name):
    line = next(line for line in Path("/proc/self/status").read_text().splitlines() if line.startswith(name))
    return int(line.split()[1])


def reset_peak():
    """Gives unused memory back and starts the peak of the process anew. Returns what it holds now."""
    ctypes.CDLL("libc.so.6").malloc_trim(0)
    Path("/proc/self/clear_refs").write_text("5")
    return memory("VmRSS:")


def with_pyarrow(source, codec, level):
    import pyarrow as pa
    import pyarrow.parquet as pq

    pa.set_cpu_count(1)
    table = pq.read_table(source, use_threads=False)
    pa.default_memory_pool().release_unused()
    return lambda out: pq.write_table(table, out, compression=codec, compression_level=level, row_group_size=GROUP_ROWS)


def with_polars(source, codec, level):
    os.environ["POLARS_MAX_THREADS"] = "1"  # read when Polars is imported
    import polars as pl

    table = pl.read_parquet(source)
    return lambda out: table.write_parquet(out, compression=codec, compression_level=level, row_group_size=GROUP_ROWS)


def with_duckdb(source, codec, level):
    # DuckDB starts a thread for each processor on import unless a job has fewer.
    os.environ["SLURM_CPUS_ON_NODE"] = "1"
    import duckdb

    connection = duckdb.connect(config={"threads": 1})
    connection.execute("CREATE TABLE source AS SELECT * FROM read_parquet(?)", [source])
    settings = f"FORMAT parquet, COMPRESSION {codec}, ROW_GROUP_SIZE {GROUP_ROWS}" + (f", COMPRESSION_LEVEL {level}" if level is not None else "")
    return lambda out: connection.execute(f"COPY source TO '{out}' ({settings})")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("writer", choices=["pyarrow", "polars", "duckdb"])
    parser.add_argument("source")
    parser.add_argument("out", nargs="?")
    parser.add_argument("--codec", default="zstd")
    parser.add_argument("--level", type=int)
    args = parser.parse_args()
    write = {"pyarrow": with_pyarrow, "polars": with_polars, "duckdb": with_duckdb}[args.writer](args.source, args.codec, args.level)
    if args.out is None:
        return
    before = reset_peak()
    write(args.out)
    print(f"bytes={os.path.getsize(args.out)} added_kib={max(0, memory('VmHWM:') - before)}")


if __name__ == "__main__":
    main()
