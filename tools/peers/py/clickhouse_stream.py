"""ClickHouse stream adapter: clickhouse-local's Arrow output, digested.

Runs clickhouse-local on the file with one thread (or ClickHouse's default with
--default-threads), in the ArrowStream format, and reads that stream as Arrow
batches. The digests of ClickHouse's own export are then printed as
stream_common.py prints them. The timed runs are the clickhouse-local binary
itself, into the Null format, which decodes the file without serializing it.

    peer-python clickhouse_stream.py --clickhouse BIN [--default-threads] [--columns A,B] [--digest] FILE
"""

import argparse
import os
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

from stream_common import BATCH_ROWS, Consumer, file_order  # noqa: E402


def quote(name):
    return '"' + name.replace('"', '""') + '"'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--clickhouse", required=True, help="the clickhouse-local binary")
    parser.add_argument("--digest", action="store_true", help="accepted for the common interface; always digests")
    parser.add_argument("--default-threads", action="store_true")
    parser.add_argument("--columns")
    parser.add_argument("path")
    args = parser.parse_args()

    names = file_order(pq.ParquetFile(args.path).schema_arrow.names, args.columns)
    escaped = args.path.replace("\\", "\\\\").replace("'", "\\'")
    query = f"SELECT {', '.join(quote(name) for name in names)} FROM file('{escaped}', Parquet)"
    argv = [args.clickhouse]
    if not args.default_threads:
        # `max_threads` alone leaves the Parquet input format parsing on its own pool.
        argv += ["--max_threads", "1", "--max_parsing_threads", "1"]
    # Rows in file order: ClickHouse otherwise reads row groups in parallel and may emit them out of order.
    argv += [
        "--input_format_parquet_preserve_order",
        "1",
        "--input_format_parquet_max_block_size",
        str(BATCH_ROWS),
        "--format",
        "ArrowStream",
        "--query",
        query,
    ]
    proc = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    consumer = Consumer(names, digest=True)
    with pa.ipc.open_stream(proc.stdout) as reader:
        for batch in reader:
            consumer.feed(batch)
    proc.stdout.close()
    status = proc.wait()
    if status:
        raise SystemExit(f"clickhouse-local exited {status}")
    consumer.report()


if __name__ == "__main__":
    main()
