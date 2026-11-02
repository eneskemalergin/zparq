"""Polars stream adapter: scan_parquet into batches of 65,536 rows.

The batches come from LazyFrame.sink_batches, the streaming API that calls a
function with each ready DataFrame; each DataFrame is handed to Arrow as a
pyarrow table and split into its batches. One thread unless --default-threads,
which keeps Polars' own default (one thread per CPU). The thread limit is read
from the environment when Polars loads, so it is set before the import.

    peer-python polars_stream.py [--digest] [--default-threads] [--columns A,B] FILE
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

if "--default-threads" not in sys.argv:
    os.environ["POLARS_MAX_THREADS"] = "1"

import polars as pl  # noqa: E402

from stream_common import BATCH_ROWS, Consumer, file_order, parse_args  # noqa: E402


def main():
    digest, _, wanted, path = parse_args(sys.argv[1:], __doc__)
    lazy = pl.scan_parquet(path)
    names = file_order(lazy.collect_schema().names(), wanted)
    lazy = lazy.select(names)
    consumer = Consumer(names, digest)

    def take(frame):
        for batch in frame.to_arrow().to_batches():
            consumer.feed(batch)

    lazy.sink_batches(take, chunk_size=BATCH_ROWS, maintain_order=True)
    consumer.report()


if __name__ == "__main__":
    main()
