"""Polars stream adapter: scan_parquet into batches of 65,536 rows.

The batches come from LazyFrame.sink_batches, the streaming API that calls a
function with each ready DataFrame; each DataFrame is handed to Arrow as a
pyarrow table and split into its batches. One thread unless --default-threads,
which keeps Polars' own default (one thread per CPU). The thread limit is read
from the environment when Polars loads, so it is set before the import.

    peer-python polars_stream.py [--digest] [--default-threads] [--columns A,B] [--rows A:B,C:D] FILE
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

if "--default-threads" not in sys.argv:
    os.environ["POLARS_MAX_THREADS"] = "1"

import polars as pl  # noqa: E402

from stream_common import BATCH_ROWS, Consumer, file_order, parse_args  # noqa: E402


def main():
    args = parse_args(sys.argv[1:], __doc__, rows=True)
    lazy = pl.scan_parquet(args.path)
    names = file_order(lazy.collect_schema().names(), args.columns)
    lazy = lazy.select(names)
    if args.rows and len(args.rows) == 1:
        first, end = args.rows[0]
        lazy = lazy.slice(first, end - first)
    elif args.rows:
        rows = pl.Series([row for first, end in args.rows for row in range(first, end)], dtype=pl.UInt32)
        lazy = lazy.with_row_index("row number").filter(pl.col("row number").is_in(rows.implode())).drop("row number")
    consumer = Consumer(names, args.digest)

    def take(frame):
        for batch in frame.to_arrow().to_batches():
            consumer.feed(batch)

    lazy.sink_batches(take, chunk_size=BATCH_ROWS, maintain_order=True)
    consumer.report()


if __name__ == "__main__":
    main()
