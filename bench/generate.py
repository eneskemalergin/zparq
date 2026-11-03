"""Write the Parquet fixtures used by Kikkon/parquet-benchmark.

Source of the row pattern, page-size split, and directory layout:
https://github.com/Kikkon/parquet-benchmark/blob/main/write_parquet.py

That suite is the public comparison of Parquet readers (pyarrow, arrow, arrow2).
Each file is one row group. A case is then "read one column from that file".
The 8-value tile below is repeated to ``size`` rows, including nulls.
"""

import argparse
import filecmp
import os
import random
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet

DEFAULT_DATA_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data", "bench")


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


def write_pyarrow(data_dir, size, use_dictionary, multiple_pages, compression):
    """Write one variant under data_dir/pyarrow/v1. Identical bytes leave the file, and its mtime, unchanged."""
    data, schema, path = case_benches(size)
    base = os.path.join(data_dir, "pyarrow", "v1")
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
    temporary = f"{dest}.tmp"
    pa.parquet.write_table(
        table,
        temporary,
        row_group_size=2**40,
        use_dictionary=use_dictionary,
        compression=codec,
        write_statistics=True,
        data_page_size=data_page_size,
        data_page_version="1.0",
    )
    if os.path.exists(dest) and filecmp.cmp(temporary, dest, shallow=False):
        os.remove(temporary)
        print(f"unchanged {dest}")
        return
    os.replace(temporary, dest)
    print(f"wrote {dest} ({os.path.getsize(dest)} bytes)")


def write_dataset(data_dir, size=2**20):
    """Write the five column-scan variants that bench.py reads."""
    write_pyarrow(data_dir, size, False, False, False)
    write_pyarrow(data_dir, size, False, False, True)
    write_pyarrow(data_dir, size, False, True, False)
    write_pyarrow(data_dir, size, False, True, True)
    write_pyarrow(data_dir, size, True, False, False)


DICTIONARY_ROWS = 2**20
DICTIONARY_STRING_DISTINCT = 2**18
DICTIONARY_INT_DISTINCT = 2**20
DICTIONARY_SEED = 20261123


def dictionary_columns(rows=DICTIONARY_ROWS):
    """Values for the large-dictionary file: a string column with about 2**18 distinct values and nulls, and an int64 column of 2**20 distinct values."""
    rng = random.Random(DICTIONARY_SEED)
    strings = []
    for _ in range(rows):
        if rng.random() < 1 / 64:
            strings.append(None)
        else:
            strings.append(f"value-{rng.randrange(DICTIONARY_STRING_DISTINCT):06d}-{'x' * 24}")
    ints = rng.sample(range(1 << 40), DICTIONARY_INT_DISTINCT)
    if rows != DICTIONARY_INT_DISTINCT:
        ints = [ints[i % DICTIONARY_INT_DISTINCT] for i in range(rows)]
    rng.shuffle(ints)
    return {"string": strings, "int64": ints}


def write_dictionary_pages(data_dir, rows=DICTIONARY_ROWS):
    """Write one file whose dictionary pages and data pages each hold hundreds of thousands of values.

    The dictionary page limit and the data page size are both far above the
    default 1 MiB, so every column chunk is one dictionary page and one data
    page. Identical bytes leave the file, and its mtime, unchanged.
    """
    values = dictionary_columns(rows)
    table = pa.table(
        {
            "string": pa.array(values["string"], pa.utf8()),
            "int64": pa.array(values["int64"], pa.int64()),
        }
    )
    base = os.path.join(data_dir, "dictionary", "v1")
    os.makedirs(base, exist_ok=True)
    dest = f"{base}/dict_pages_{rows}.parquet"
    temporary = f"{dest}.tmp"
    pa.parquet.write_table(
        table,
        temporary,
        row_group_size=2**40,
        use_dictionary=True,
        dictionary_pagesize_limit=2**26,
        compression=None,
        write_statistics=True,
        data_page_size=2**30,
        data_page_version="1.0",
    )
    if os.path.exists(dest) and filecmp.cmp(temporary, dest, shallow=False):
        os.remove(temporary)
        print(f"unchanged {dest}")
        return
    os.replace(temporary, dest)
    print(f"wrote {dest} ({os.path.getsize(dest)} bytes)")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--data-dir", default=DEFAULT_DATA_DIR, help="directory that receives pyarrow/v1/")
    parser.add_argument(
        "--dictionary",
        action="store_true",
        help="write only dictionary/v1/dict_pages_%d.parquet, the large-page dictionary case" % DICTIONARY_ROWS,
    )
    args = parser.parse_args(argv)
    if args.dictionary:
        write_dictionary_pages(args.data_dir)
    else:
        write_dataset(args.data_dir)


if __name__ == "__main__":
    main()
