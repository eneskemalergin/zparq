"""DuckDB stream adapter: read_parquet into Arrow record batches of 65,536 rows.

DuckDB opens the path itself. One thread unless --default-threads, which keeps
DuckDB's default (one thread per CPU). The batches come from
to_arrow_reader, the Arrow export of the Python client. See stream_common.py
for the output.

    peer-python duckdb_stream.py [--digest] [--default-threads] [--columns A,B] FILE
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import duckdb  # noqa: E402

from stream_common import BATCH_ROWS, Consumer, file_order, parse_args  # noqa: E402


def quote(name):
    return '"' + name.replace('"', '""') + '"'


def main():
    digest, default_threads, wanted, path = parse_args(sys.argv[1:], __doc__)
    con = duckdb.connect()
    if not default_threads:
        con.execute("SET threads = 1")
    names = file_order([row[0] for row in con.execute("DESCRIBE SELECT * FROM read_parquet(?)", [path]).fetchall()], wanted)
    sql = f"SELECT {', '.join(quote(name) for name in names)} FROM read_parquet(?)"
    consumer = Consumer(names, digest)
    reader = con.execute(sql, [path]).to_arrow_reader(BATCH_ROWS)
    for batch in reader:
        consumer.feed(batch)
    consumer.report()


if __name__ == "__main__":
    main()
