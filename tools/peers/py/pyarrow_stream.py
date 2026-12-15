"""PyArrow stream adapter: pq.ParquetFile.iter_batches at 65,536 rows.

One thread unless --default-threads, which keeps PyArrow's own default
(use_threads on, one thread per CPU). See stream_common.py for the output.

    peer-python pyarrow_stream.py [--digest] [--default-threads] [--columns A,B] [--rows A:B,C:D] FILE
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

from stream_common import BATCH_ROWS, Consumer, file_order, parse_args  # noqa: E402


def at(reader, names, ranges):
    """The rows at the ranges. PyArrow reads no less than a row group, and then takes the rows."""
    start = 0
    for group in range(reader.num_row_groups):
        end = start + reader.metadata.row_group(group).num_rows
        wanted = [row - start for first, last in ranges for row in range(max(first, start), min(last, end))]
        if wanted:
            yield from reader.read_row_group(group, columns=names, use_threads=False).take(wanted).combine_chunks().to_batches()
        start = end


def main():
    args = parse_args(sys.argv[1:], __doc__, rows=True)
    if not args.default_threads:
        pa.set_cpu_count(1)
        pa.set_io_thread_count(1)
    reader = pq.ParquetFile(args.path)
    names = file_order(reader.schema_arrow.names, args.columns)
    consumer = Consumer(names, args.digest)
    if args.rows:
        batches = at(reader, names, args.rows)
    else:
        batches = reader.iter_batches(batch_size=BATCH_ROWS, columns=names, use_threads=args.default_threads)
    for batch in batches:
        consumer.feed(batch)
    consumer.report()


if __name__ == "__main__":
    main()
