"""Write the Parquet fixtures used by Kikkon/parquet-benchmark.

Source of the row pattern, page-size split, and directory layout:
https://github.com/Kikkon/parquet-benchmark/blob/main/write_parquet.py

That suite is the public comparison of Parquet readers (pyarrow, arrow, arrow2).
Each file is one row group. A case is then "read one column from that file".
The 8-value tile below is repeated to ``size`` rows, including nulls.
"""

import os
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet

OUT = os.path.join(os.path.dirname(__file__), "..", "data", "bench", "pyarrow", "v1")


def data_nullable():
    int64 = [0, 1, None, 3, None, 5, 6, 7, None, 9]
    float64 = [0.0, 1.0, None, 3.0, None, 5.0, 6.0, 7.0, None, 9.0]
    string = ["Hello", None, "aa", "", None, "abc", None, None, "def", "aaa"]
    boolean = [True, None, False, False, None, True, None, None, True, True]
    string_large = [
        "ABCDABCDABCDABCDABCDABCDABCDABCDABCDABCDABCDABCDABCDABCDABCDABCD😃🌚🕳👊"
    ] * 10
    decimal = [Decimal(e) if e is not None else None for e in int64]
    fields = [
        pa.field("int64", pa.int64()),
        pa.field("float64", pa.float64()),
        pa.field("string", pa.utf8()),
        pa.field("bool", pa.bool_()),
        pa.field("date", pa.timestamp("ms")),
        pa.field("uint32", pa.uint32()),
        pa.field("string_large", pa.utf8()),
        pa.field("decimal_9", pa.decimal128(9, 0)),
        pa.field("decimal_18", pa.decimal128(18, 0)),
        pa.field("decimal_26", pa.decimal128(26, 0)),
    ]
    columns = {
        "int64": int64,
        "float64": float64,
        "string": string,
        "bool": boolean,
        "date": int64,
        "uint32": int64,
        "string_large": string_large,
        "decimal_9": decimal,
        "decimal_18": decimal,
        "decimal_26": decimal,
    }
    return columns, pa.schema(fields)


def case_benches(size: int):
    assert size % 8 == 0
    data, schema = data_nullable()
    for key in data:
        data[key] = data[key][:8] * (size // 8)
    return data, schema, f"benches_{size}.parquet"


def write_pyarrow(size, page_version, use_dictionary, multiple_pages, compression):
    data, schema, path = case_benches(size)
    base = OUT
    if use_dictionary:
        base = f"{base}/dict"
    if multiple_pages:
        base = f"{base}/multi"
    if compression:
        base = f"{base}/snappy"
    codec = "snappy" if compression else None
    # This changes the byte-size request; writer row limits can split pages too.
    data_page_size = 2**10 if multiple_pages else 2**40
    table = pa.table(data, schema=schema)
    os.makedirs(base, exist_ok=True)
    dest = f"{base}/{path}"
    pa.parquet.write_table(
        table,
        dest,
        row_group_size=2**40,
        use_dictionary=use_dictionary,
        compression=codec,
        write_statistics=True,
        data_page_size=data_page_size,
        data_page_version=f"{page_version}.0",
    )
    print(f"wrote {dest} ({os.path.getsize(dest)} bytes)")


def main():
    size = 2**20
    write_pyarrow(size, 1, False, False, False)
    write_pyarrow(size, 1, False, False, True)
    write_pyarrow(size, 1, False, True, False)
    write_pyarrow(size, 1, False, True, True)
    write_pyarrow(size, 1, True, False, False)


if __name__ == "__main__":
    main()
