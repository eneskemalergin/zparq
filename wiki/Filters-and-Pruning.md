# Filters and pruning

A filter decides what a `RecordBatchReader` reads, not which rows it returns. zparq skips the row groups whose statistics rule the filter out, and the pages whose page index does, then returns every row of what is left. Dropping the rows that do not match is the caller's job.

```zig
const terms = [_]zparq.predicate.Term{.{ .field = 0, .op = .{ .between = .{ .lo = .{ .signed = lo }, .hi = .{ .signed = hi } } } }};
var stream = try zparq.RecordBatchReader.init(gpa, reader, .{ .fields = &.{0}, .filter = &terms });
defer stream.deinit();
```

## What a filter skips

For each row group, zparq asks the statistics first, then the page index:

```mermaid
flowchart TD
    A["Row group"] --> B{"Statistics exclude<br/>the terms?"}
    B -->|yes| C["skip the row group"]
    B -->|"no, or no statistics"| D{"Page index excludes<br/>a page?"}
    D -->|yes| E["skip that page in<br/>every selected leaf"]
    D -->|"no, or no index"| F["read the page"]
```

<p align="center"><sub><b>Figure 1.</b> The order of the checks. A row group the statistics exclude is never opened, and a page the index excludes is never read in any selected leaf.</sub></p>

`pruning.parquet` holds the ids 0 to 2999 in order, in three row groups whose `id` pages hold 256 rows each, and 232 for the last page of a group ([Inside a Parquet file](Inside-a-Parquet-File#the-layout) draws them). The example program prints each batch the filtered stream returns, then how many rows came back and how many of those are in the range:

```console
$ ./zig-out/bin/examples filter tests/data/pruning.parquet 2500 2600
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
<p align="center"><sub><b>Figure 2.</b> Row groups 0 and 1 end below 2500, so their statistics exclude the range. In row group 2 only the two amber pages can hold an id from 2500 to 2600, so the stream returns their 512 rows.</sub></p>

The same filter on the range 250 to 349 reads row group 0 only, and in it the two pages that cover the range:

```console
$ ./zig-out/bin/examples filter tests/data/pruning.parquet 250 349
rows=512 ids 0 to 511
returned=512 matching=100
```

Within a row group, a page that the page index excludes is skipped in every selected leaf, not only in the filtered one. Each leaf starts its ranges at their first row, so a filtered field need not be selected.

## Terms

A filter is a list of terms, all of which must hold. Each term names one column that has a single value per row:

- `.field` takes the index of a flat top-level field (`reader.fieldIndex`).
- `.column` takes the index of a leaf column (`reader.findColumn`), which may lie inside structs. `.{ .column = reader.findColumn("point.x").?, .op = .is_not_null }` tests `point.x`.

A term with both or neither fails with `error.InvalidPredicate`, and a column inside a list with `error.UnsupportedPredicate`. The operations:

- `eq`, `lt`, `le`, `gt`, and `ge` compare with one value. `between` takes an inclusive `lo` and `hi`.
- `is_null` and `is_not_null` take no value and work on a column of any type. A column inside a null struct is null.

Values are physical. An integer compares exactly with an integer leaf: a non-negative `.signed` literal on an unsigned leaf, and an in-range `.unsigned` literal on a signed leaf, compare by value. A literal outside the leaf's range fails with `InvalidPredicate`. A float compares with a FLOAT or DOUBLE leaf. On a FLOAT leaf the filter keeps the rows that match the literal in double precision, and those that match it rounded to single precision, because query engines differ in which of the two they test. Bytes compare in unsigned byte order with a `BYTE_ARRAY` leaf, and their slice must outlive the stream.

`init` refuses a term it cannot use:

- `InvalidPredicate`: a value of the wrong kind for the leaf.
- `UnsupportedPredicate`: a comparison on a BOOLEAN, INT96, or FIXED_LEN_BYTE_ARRAY leaf, on a DECIMAL byte array, or with a NaN literal, and any term on a column inside a list or map, or whose `.field` is a group.
- `ColumnOutOfRange`: a field index out of range.

The ColumnIndex of each filtered field is read first, and each selected leaf's OffsetIndex when its row group is first reached. A location must start inside its chunk, and its rows must lie inside the row group, or the call fails with `InvalidMetadata`. The size limit on an index is in [Memory and limits](Memory-and-Limits).

## When nothing is skipped

Pruning only leaves out data that cannot match. Where the file says too little, zparq reads:

- A minimum and maximum decide only when the footer gives the column's order as TYPE_DEFINED, or as IEEE 754 total order on a FLOAT or DOUBLE column. Null counts decide `is_null`, `is_not_null`, and a span that holds only nulls, whatever the order.
- Each missing piece only stops its own kind of pruning. Without statistics, a row group is read. Without a ColumnIndex or an OffsetIndex for the filtered field, every page of the remaining row groups is read. A file with neither is read in full.
- Minimum and maximum act as bounds, so a truncated bound stays valid. A NaN bound prunes nothing on its side, except under IEEE 754 total order, where a NaN minimum and maximum mean every non-null value is NaN, so no comparison matches the span.
- A selected field without an OffsetIndex, beside a filtered field that has one, reads its chunk from the start and drops the rows before each range. It reads more, and returns the same rows as the other fields.

## Where next

- [Record batches](Record-Batches): the batch rules a filtered stream keeps, such as never spanning two row ranges unless `gather` is set.
- [Metadata and statistics](Metadata-and-Statistics#the-page-index): the statistics and page index zparq writes, which make its own files prunable.
