"""PyArrow stream adapter: pq.ParquetFile.iter_batches at 65,536 rows.

One thread unless --default-threads, which keeps PyArrow's own default
(use_threads on, one thread per CPU). See stream_common.py for the output.

    peer-python pyarrow_stream.py [--digest] [--default-threads] [--columns A,B] FILE
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

from stream_common import BATCH_ROWS, Consumer, file_order, parse_args  # noqa: E402


def main():
    digest, default_threads, wanted, path = parse_args(sys.argv[1:], __doc__)
    if not default_threads:
        pa.set_cpu_count(1)
        pa.set_io_thread_count(1)
    reader = pq.ParquetFile(path)
    names = file_order(reader.schema_arrow.names, wanted)
    consumer = Consumer(names, digest)
    for batch in reader.iter_batches(
        batch_size=BATCH_ROWS, columns=names, use_threads=default_threads
    ):
        consumer.feed(batch)
    consumer.report()


if __name__ == "__main__":
    main()
