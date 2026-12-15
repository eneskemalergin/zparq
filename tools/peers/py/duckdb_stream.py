"""DuckDB stream adapter: read_parquet into Arrow record batches of 65,536 rows.

DuckDB opens the path itself. One thread unless --default-threads, which keeps
DuckDB's default (one thread per CPU). The batches come from
to_arrow_reader, the Arrow export of the Python client. See stream_common.py
for the output.

    peer-python duckdb_stream.py [--digest] [--default-threads] [--columns A,B] [--rows A:B,C:D] FILE
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import duckdb  # noqa: E402

from stream_common import BATCH_ROWS, Consumer, file_order, parse_args  # noqa: E402


def quote(name):
    return '"' + name.replace('"', '""') + '"'


def main():
    args = parse_args(sys.argv[1:], __doc__, rows=True)
    con = duckdb.connect()
    if not args.default_threads:
        con.execute("SET threads = 1")
    names = file_order([row[0] for row in con.execute("DESCRIBE SELECT * FROM read_parquet(?)", [args.path]).fetchall()], args.columns)
    sql = f"SELECT {', '.join(quote(name) for name in names)} FROM read_parquet(?)"
    if args.rows:
        if len(args.rows) == 1:
            chosen = f"BETWEEN {args.rows[0][0]} AND {args.rows[0][1] - 1}"
        else:
            chosen = f"IN ({', '.join(str(row) for first, end in args.rows for row in range(first, end))})"
        sql = sql.replace("(?)", "(?, file_row_number = true)") + f" WHERE file_row_number {chosen}"
    consumer = Consumer(names, args.digest)
    reader = con.execute(sql, [args.path]).to_arrow_reader(BATCH_ROWS)
    for batch in reader:
        consumer.feed(batch)
    consumer.report()


if __name__ == "__main__":
    main()
