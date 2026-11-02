"""DuckDB half of the same read.

One thread. The query sums a single column, which is the usual DuckDB scan
people put next to a Parquet reader. DuckDB opens the path itself; the other
scanners preload the bytes and decode from memory.
"""

import struct
import sys

import duckdb


def query(column: str) -> str:
    if column == "int64":
        value = "coalesce(sum(int64), 0)"
    elif column == "float64":
        # Bit pattern of the f64 sum, same reduction as the other scanners.
        value = "coalesce(sum(float64), 0.0)"
    elif column == "bool":
        value = 'coalesce(sum(CASE WHEN "bool" THEN 1 ELSE 0 END), 0)'
    elif column == "string":
        value = 'coalesce(sum(octet_length(encode("string"))), 0)'
    else:
        raise SystemExit(f"unsupported column {column}")
    return (
        f"SELECT {value}, count(*), count(*) - count({column if column != 'bool' else '\"bool\"'}) "
        f"FROM read_parquet(?)"
    )


def main() -> None:
    path, column, repeats = sys.argv[1], sys.argv[2], int(sys.argv[3])
    con = duckdb.connect()
    con.execute("SET threads = 1")
    sql = query(column)
    rows = nulls = acc = 0
    for _ in range(repeats):
        acc, rows, nulls = con.execute(sql, [path]).fetchone()
        if column == "float64":
            acc = struct.unpack("<Q", struct.pack("<d", float(acc)))[0]
        elif column == "int64":
            acc = int(acc) & ((1 << 64) - 1)
    print(f"rows={rows} nulls={nulls} acc={acc}")


if __name__ == "__main__":
    main()
