"""Writes SOURCE's row groups REPEATS times, one after another, as one file.

    peer-python -I make_long.py SOURCE OUTPUT REPEATS

Each row group of the source becomes one row group of the output, so the
output has REPEATS times the source's groups and rows. The writer options are
fixed, and the bytes depend only on the source and on the pinned PyArrow.
"""

import sys

import pyarrow.parquet as pq

PAGE_ROWS = 20_000
ROW_GROUP_ROWS = 1 << 20


def main() -> None:
    if len(sys.argv) != 4:
        sys.exit(__doc__.strip())
    source, output, repeats = sys.argv[1], sys.argv[2], int(sys.argv[3])
    reader = pq.ParquetFile(source)
    with pq.ParquetWriter(
        output,
        reader.schema_arrow,
        compression="snappy",
        max_rows_per_page=PAGE_ROWS,
    ) as writer:
        for _ in range(repeats):
            for group in range(reader.num_row_groups):
                writer.write_table(reader.read_row_group(group), row_group_size=ROW_GROUP_ROWS)


if __name__ == "__main__":
    main()
