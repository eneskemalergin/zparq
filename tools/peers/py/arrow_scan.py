"""PyArrow half of the Kikkon read benchmark.

Reads one column from an in-memory file, one CPU thread and one I/O thread,
``repeats`` times. Prints one line: rows, nulls, and a reduction of the decoded
values. ``--reduction bytes_sum_mod64`` sums the bytes of a binary or string
column instead of its lengths.
"""

import io
import sys

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq


def byte_sum(array: pa.Array) -> int:
    """The bytes of the non-null values, summed with a uint8 compute kernel over the data buffer."""
    if isinstance(array, pa.ChunkedArray):
        array = array.combine_chunks()
    array = array.drop_null()
    count = len(array)
    if count == 0:
        return 0
    offset_type = pa.int64() if pa.types.is_large_binary(array.type) or pa.types.is_large_string(array.type) else pa.int32()
    offsets = pa.Array.from_buffers(offset_type, count + 1, [None, array.buffers()[1]], offset=array.offset)
    start, end = offsets[0].as_py(), offsets[count].as_py()
    data = pa.Array.from_buffers(pa.uint8(), end - start, [None, array.buffers()[2]], offset=start)
    total = pc.sum(data).as_py()
    return 0 if total is None else int(total)


def reduction(array: pa.Array, bytes_sum: bool = False) -> int:
    if isinstance(array, pa.ChunkedArray):
        array = array.combine_chunks()
    if pa.types.is_dictionary(array.type):
        array = array.dictionary_decode()
    if pa.types.is_int64(array.type):
        total = pc.sum(array).as_py()
        return 0 if total is None else int(total) & ((1 << 64) - 1)
    if pa.types.is_float64(array.type):
        # The IEEE-754 bit patterns, summed as unsigned 64-bit integers; the sum wraps modulo 2**64.
        total = pc.sum(array.view(pa.uint64())).as_py()
        return 0 if total is None else int(total) & ((1 << 64) - 1)
    if pa.types.is_boolean(array.type):
        total = pc.sum(array.cast(pa.int64())).as_py()
        return 0 if total is None else int(total)
    if pa.types.is_string(array.type) or pa.types.is_large_string(array.type) or pa.types.is_binary(array.type) or pa.types.is_large_binary(array.type):
        if bytes_sum:
            return byte_sum(array) & ((1 << 64) - 1)
        total = pc.sum(pc.binary_length(array)).as_py()
        return 0 if total is None else int(total)
    raise SystemExit(f"unsupported arrow type {array.type}")


def main() -> None:
    args = sys.argv[1:]
    bytes_sum = False
    if args[:2] == ["--reduction", "bytes_sum_mod64"]:
        bytes_sum = True
        args = args[2:]
    path, column, repeats = args[0], args[1], int(args[2])
    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    payload = open(path, "rb").read()
    rows = nulls = acc = 0
    for _ in range(repeats):
        table = pq.read_table(io.BytesIO(payload), columns=[column], use_threads=False)
        array = table.column(column)
        rows = table.num_rows
        nulls = array.null_count
        acc = reduction(array, bytes_sum)
    print(f"rows={rows} nulls={nulls} acc={acc}")


if __name__ == "__main__":
    main()
