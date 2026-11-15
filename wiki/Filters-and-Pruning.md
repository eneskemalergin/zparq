# Filters and pruning

A filter on a `RecordBatchReader` decides what the stream reads, not which rows it returns. zparq skips every row group whose statistics rule the filter out and every page whose page index rules it out, then returns all the rows of what is left. Rows that do not match can come back with the ones that do, and dropping them is the caller's job.

```zig
const terms = [_]zparq.predicate.Term{.{ .field = 0, .op = .{ .between = .{
    .lo = .{ .signed = 2500 },
    .hi = .{ .signed = 2600 },
} } }};
var stream = try zparq.RecordBatchReader.init(gpa, &reader, .{ .fields = &.{0}, .filter = &terms });
```

## What a filter skips

`pruning.parquet` holds the ids 0 to 2999 in order, in three row groups whose `id` pages hold 256 rows each, and 232 for the last page of a group ([Inside a Parquet file](Inside-a-Parquet-File#the-layout) draws them). The example program prints each batch the filtered stream returns, then how many rows came back and how many of those are in the range:

```console
$ ./zig-out/bin/examples filter pruning.parquet 2500 2600
rows=512 ids 2256 to 2767
returned=512 matching=101
```

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/pruning-dark.png">
    <source media="(prefers-color-scheme: light)" srcset="assets/pruning-light.png">
    <img alt="Row groups 0 and 1 of pruning.parquet are hatched as skipped because their maximum ids, 999 and 1999, are below 2500. Row group 2 is opened into its four id pages; the pages 2256 to 2511 and 2512 to 2767 are amber and read, the other two are skipped, and a span marks the 512 returned rows." src="assets/pruning-light.png">
  </picture>
</p>
<p align="center"><sub><b>Figure 1.</b> Row groups 0 and 1 end below 2500, so their statistics exclude the range. In row group 2 only the two amber pages can hold an id from 2500 to 2600, so the stream returns their 512 rows.</sub></p>

The same filter on the range 250 to 349 reads row group 0 only, and in it the two pages that cover the range:

```console
$ ./zig-out/bin/examples filter pruning.parquet 250 349
rows=512 ids 0 to 511
returned=512 matching=100
```

Within a row group, a page the page index excludes is skipped in every selected leaf, not only in the filtered one, and each leaf starts its ranges at their first row. A filtered field need not be selected.

## Terms

A filter is a list of terms, all of which must hold: `predicate.Term{ .field, .op }` on a top-level flat field.

- `eq`, `lt`, `le`, `gt`, and `ge` compare with one value; `between` takes an inclusive `lo` and `hi`.
- `is_null` and `is_not_null` take no value and work on a top-level flat field of any type.

Values are physical. An integer compares exactly with an integer leaf: a non-negative `.signed` literal on an unsigned leaf and an in-range `.unsigned` literal on a signed leaf compare by value, and a literal outside the leaf's range is `error.InvalidPredicate`. A float is rounded to the width of a FLOAT column and compared with a FLOAT or DOUBLE leaf. Bytes compare in unsigned byte order with a BYTE_ARRAY leaf, and their slice must outlive the stream.

`init` refuses a term it cannot use:

- `error.InvalidPredicate`: a value of the wrong kind for the leaf.
- `error.UnsupportedPredicate`: a comparison on a BOOLEAN, INT96, or FIXED_LEN_BYTE_ARRAY leaf, on a DECIMAL byte array, with a NaN literal, or on a field that is repeated or inside a group.
- `error.ColumnOutOfRange`: a field index out of range.

Each selected leaf's ColumnIndex and OffsetIndex are read first. Each index is at most `max_index_bytes` (`error.IndexTooLarge`), and its parsed form is charged to the same bound. A location must start inside its chunk, and its rows must lie inside the row group, or the call fails with `error.InvalidMetadata`.

## When nothing is skipped

Pruning only ever leaves out data that cannot match. Where the file does not say enough, zparq reads:

- A minimum and maximum decide only when the footer gives the column's order as TYPE_DEFINED. Null counts decide `is_null`, `is_not_null`, and a span that holds only nulls, whatever the order.
- Each missing piece only stops its own kind of pruning. Without statistics a row group is read; without a ColumnIndex and an OffsetIndex for the filtered field, every page of the row groups that remain is read. A file with neither is read in full.
- Minimum and maximum are used as bounds, so a truncated bound stays valid. A NaN bound prunes nothing on its side.
- A selected field without an OffsetIndex, beside a filtered field that has one, reads its chunk from the start and drops the rows before each range: it reads more, and returns the same rows as the other fields.

## Where next

- [Record batches](Record-Batches): the batch rules a filtered stream keeps, such as never spanning two row ranges.
- [Writing files](Writing-Files#statistics-and-the-page-index): the statistics and page index zparq writes, which make its own files prunable.
