"""DataFusion stream adapter: read_parquet into batches of 65,536 rows.

The batches come from the DataFrame's Arrow C Stream, read by pyarrow. One
partition unless --default-threads, which keeps DataFusion's default (one
partition per CPU). DataFusion reads strings as string views by default, and
that default is kept.

    peer-python datafusion_stream.py [--digest] [--default-threads] [--columns A,B] FILE
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import pyarrow as pa  # noqa: E402
from datafusion import SessionConfig, SessionContext, col  # noqa: E402

from stream_common import BATCH_ROWS, Consumer, file_order, parse_args  # noqa: E402


def main():
    digest, default_threads, wanted, path = parse_args(sys.argv[1:], __doc__)
    config = SessionConfig().with_batch_size(BATCH_ROWS)
    if not default_threads:
        config = config.with_target_partitions(1)
    frame = SessionContext(config).read_parquet(path)
    names = file_order(frame.schema().names, wanted)
    if wanted is not None:
        # Quoted, so DataFusion keeps the names' case instead of folding them.
        frame = frame.select(*[col('"' + name.replace('"', '""') + '"') for name in names])
    consumer = Consumer(names, digest)
    for batch in pa.RecordBatchReader.from_stream(frame):
        consumer.feed(batch)
    consumer.report()


if __name__ == "__main__":
    main()
