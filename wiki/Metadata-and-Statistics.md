# Metadata and statistics

A Parquet file says more about itself than its schema: pairs of text that a program stores with it, the order of its rows, and for each part of each column the smallest and largest value. Readers trust the last two to save a sort or to skip what they do not need, so what stands there has to be right.

## Key-value metadata

`setKeyValue(key, value)` stores a pair of strings in the footer, on every writer. Formats built on Parquet keep their own facts there, and `reader.metadata.key_value_metadata` gives them back.

- Call it any time before `finish`, so a value can be one that only the written rows give, such as a count. A second value for a key replaces the first, and a null value stores the key alone.
- Both strings are copied. They must be UTF-8, or the call fails with `error.InvalidOptions`, and they count toward `max_footer_bytes`.
- zparq writes no pair of its own. PyArrow stores an Arrow schema under `ARROW:schema`, and gives the columns that it names the types that it says. Do not copy that pair to a file whose columns have other types: a column of plain numbers would come back as whatever the old file had under that name.

## The order of the rows

`sorting_columns` declares in each row group the columns that your rows are sorted by, each by its leaf index, with `descending` and `nulls_first`. The writer does not check it, and readers may rely on it. `reader.metadata.row_groups[g].sorting_columns` has what a file declares.

## Statistics

With the defaults (`statistics`), every column chunk carries its null count, for floats its NaN count, and, when the column has an order, its minimum and its maximum, each if it fits `max_bound_bytes`. PyArrow sees them like this in a file that zparq wrote:

```console
$ ./zig-out/bin/examples copy tests/data/flat_plain.parquet zig-out/copy.parquet
$ python3 examples/read_copy.py zig-out/copy.parquet tests/data/flat_plain.parquet | head -4
created_by: zparq version 0.3.0
i32 ZSTD PLAIN/RLE min -8 max 7 nulls 0
i64 ZSTD PLAIN/RLE min -9223372036854775808 max 4611686018427387904 nulls 2
s ZSTD PLAIN/RLE min  max été nulls 2
```

The largest string is `été`, not the longest one of `x`: bytes compare as unsigned numbers, and `é` starts with the byte `0xC3`, above `x` (`0x78`). Each type has its own order:

- Integers compare as signed or unsigned, by their logical type, and decimals as signed numbers.
- FLOAT, DOUBLE, and FLOAT16 columns use the IEEE 754 total order, so -0.0 sorts below +0.0. Their bounds leave NaN out, and only when every value is NaN are they the smallest and largest NaN.
- Text and other bytes compare byte by byte, unsigned.
- INT96 columns have no order. They carry null counts only.

## The page index

Each column chunk of an ordered type also gets a ColumnIndex, with the bounds of each page, and an OffsetIndex, with the place of each page and the row it starts with (`page_index`). They stand after the last row group, so a reader can load them without the pages. zparq's own [filters](Filters-and-Pruning) and [ranges](Rows-by-Range) use both.

An OffsetIndex names the row that each page starts with, so a page of a repeated leaf holds whole records: it ends at the last record that fits its limits, and a record that alone exceeds them gets a page of its own. Data page v2 requires the same. Only with `page_index` off and v1 pages do the limits split a long record.

INT96 chunks get neither index.

## Long bounds

A column of long texts has long bounds, twice for every page. `truncate_bounds` cuts BYTE_ARRAY bounds longer than that many bytes. The minimum keeps a prefix, and the maximum keeps a prefix with its last byte raised, so every value still lies between them. A bound that was cut is marked inexact.

- Bounds of a STRING, ENUM, or JSON column are cut between two characters, and the maximum's last character is raised to the next one, so they are text as well.
- A bound that has no shorter one is kept whole and exact, such as a maximum whose prefix is all `0xff` bytes, or a text whose first character is longer than the limit.
- Decimals and values of a fixed size are never cut.

A bound still longer than `max_bound_bytes` is left out. Its chunk then has no ColumnIndex but keeps its OffsetIndex.
