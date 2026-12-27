# Metadata and statistics

Besides the schema, a Parquet file can store key-value pairs, the sort order of its rows, and the smallest and largest value of each part of a column. Readers rely on the last two to avoid sorting and to skip data, so wrong entries lead to wrong results.

## Key-value metadata

Every writer has `setKeyValue(key, value)`, which stores a pair of strings in the footer. Formats built on Parquet use such pairs for their own metadata. Read them from `reader.metadata.key_value_metadata`.

- You can call it at any time before `finish`, for example with a count that you know only at the end. A second value for a key replaces the first.
- Both strings are copied, and must be valid UTF-8.
- When you copy a file, leave out the key `ARROW:schema`. PyArrow stores its own schema there and trusts it over the types of the columns, so an outdated one changes how your columns are read.

## The order of the rows

If your rows are sorted, name the columns in the option `sorting_columns`, each by its leaf index, with `descending` and `nulls_first`. zparq does not check the order. For an existing file, look at `reader.metadata.row_groups[g].sorting_columns`.

## Statistics

By default, zparq stores the number of nulls and the smallest and largest value of every column chunk, and for floats the number of NaNs. PyArrow shows them for a small file:

```console
$ ./zig-out/bin/examples copy tests/data/flat_plain.parquet zig-out/copy.parquet
$ python3 examples/read_copy.py zig-out/copy.parquet tests/data/flat_plain.parquet | head -4
created_by: zparq version 0.4.0
i32 ZSTD PLAIN/RLE min -8 max 7 nulls 0
i64 ZSTD PLAIN/RLE min -9223372036854775808 max 4611686018427387904 nulls 2
s ZSTD PLAIN/RLE min  max été nulls 2
```

The largest string is `été`, although the column also has `zz` and a long run of `x`. Strings are compared byte by byte, and `é` starts with the byte `0xC3`, which is larger than any ASCII letter. The other types:

- Integers compare as signed or unsigned, by their logical type, and decimals as signed numbers.
- FLOAT, DOUBLE, and FLOAT16 columns use the IEEE 754 total order, so -0.0 sorts below +0.0. Their bounds leave NaN out, and only when every value is NaN are they the smallest and largest NaN.
- INT96 columns have no defined order, so they get null counts only.

## The page index

The page index lets a reader skip single pages. It has two parts for each column chunk: a ColumnIndex with the bounds of each page, and an OffsetIndex with the position and the first row of each page. zparq writes both by default (`page_index`), and its [filters](Filters-and-Pruning) and [row ranges](Rows-by-Range) use them. INT96 columns get neither.

Because an index entry names a row, every page has to start with a new row. A row of a list column that is larger than a page therefore gets a page of its own.

## Long bounds

In a column of long texts, two full values per page make the index large. The option `truncate_bounds` sets a maximum length in bytes for BYTE_ARRAY bounds. A minimum is cut to a prefix. A maximum is cut and its last byte increased, so that all values still lie within the bounds. Both are marked as inexact.

- Strings are cut between two characters, so the bounds are still valid UTF-8.
- A bound that cannot be shortened, such as a maximum of only `0xff` bytes, is kept whole.
- Decimals and fixed-length values are never cut.

A bound that is still longer than `max_bound_bytes` (4,096 by default) is left out, and the column chunk then has no ColumnIndex.
