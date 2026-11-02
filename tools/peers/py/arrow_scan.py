"""PyArrow half of the Kikkon read benchmark.

Reads one column from an in-memory file, single-threaded, ``repeats`` times.
Prints one line: rows, nulls, and a reduction of the decoded values.
"""

import io
import struct
import sys

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq


def reduction(array: pa.Array) -> int:
    if isinstance(array, pa.ChunkedArray):
        array = array.combine_chunks()
    if pa.types.is_dictionary(array.type):
        array = array.dictionary_decode()
    if pa.types.is_int64(array.type):
        total = pc.sum(array).as_py()
        return 0 if total is None else int(total) & ((1 << 64) - 1)
    if pa.types.is_float64(array.type):
        total = pc.sum(array).as_py()
        value = 0.0 if total is None else float(total)
        return struct.unpack("<Q", struct.pack("<d", value))[0]
    if pa.types.is_boolean(array.type):
        total = pc.sum(array.cast(pa.int64())).as_py()
        return 0 if total is None else int(total)
    if pa.types.is_string(array.type) or pa.types.is_large_string(array.type):
        total = pc.sum(pc.binary_length(array)).as_py()
        return 0 if total is None else int(total)
    raise SystemExit(f"unsupported arrow type {array.type}")


def main() -> None:
    path, column, repeats = sys.argv[1], sys.argv[2], int(sys.argv[3])
    payload = open(path, "rb").read()
    rows = nulls = acc = 0
    for _ in range(repeats):
        table = pq.read_table(io.BytesIO(payload), columns=[column], use_threads=False)
        array = table.column(column)
        rows = table.num_rows
        nulls = array.null_count
        acc = reduction(array)
    print(f"rows={rows} nulls={nulls} acc={acc}")


if __name__ == "__main__":
    main()
