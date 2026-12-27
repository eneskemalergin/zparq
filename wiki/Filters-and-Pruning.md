# Filters and pruning

A filter tells a `RecordBatchReader` what it can skip. zparq skips row groups and pages whose statistics show that no row can match, and returns all rows of the others. The result therefore still has rows that do not match, and your program has to check each one.

```zig
const terms = [_]zparq.predicate.Term{.{ .field = 0, .op = .{ .between = .{ .lo = .{ .signed = lo }, .hi = .{ .signed = hi } } } }};
var stream = try zparq.RecordBatchReader.init(gpa, reader, .{ .fields = &.{0}, .filter = &terms });
defer stream.deinit();
```

## What a filter skips

zparq checks the statistics of each row group first, then the page index:

```mermaid
flowchart TD
    A["Row group"] --> B{"Statistics exclude<br/>the terms?"}
    B -->|yes| C["skip the row group"]
    B -->|"no, or no statistics"| D{"Page index excludes<br/>a page?"}
    D -->|yes| E["skip that page in<br/>every selected leaf"]
    D -->|"no, or no index"| F["read the page"]
```

<p align="center"><sub><b>Figure 1.</b> A row group that is excluded is not read at all. An excluded page is skipped in every selected column, not only in the filtered one.</sub></p>

`pruning.parquet` holds the ids 0 to 2999 in order, in three row groups whose `id` pages hold 256 rows each, and 232 for the last page of a group ([Inside a Parquet file](Inside-a-Parquet-File#the-layout) draws them). This run asks for ids from 2500 to 2600, and prints each batch, the number of rows returned, and how many of them match:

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

Ids from 250 to 349 are in two pages of row group 0:

```console
$ ./zig-out/bin/examples filter tests/data/pruning.parquet 250 349
rows=512 ids 0 to 511
returned=512 matching=100
```

The column that you filter on does not have to be one of the columns that you read.

## Terms

A filter is a list of terms, and a row matches when all of them are true. Each term names a column with a single value per row:

- `.field` takes the index of a flat top-level field (`reader.fieldIndex`).
- `.column` takes the index of a leaf column (`reader.findColumn`), which may lie inside structs. `.{ .column = reader.findColumn("point.x").?, .op = .is_not_null }` tests `point.x`.

A term with both or neither fails with `error.InvalidPredicate`, and a column inside a list with `error.UnsupportedPredicate`. The operations:

- `eq`, `lt`, `le`, `gt`, and `ge` compare with one value. `between` takes an inclusive `lo` and `hi`.
- `is_null` and `is_not_null` take no value and work on a column of any type. A column inside a null struct is null.

Literals are compared with the physical values:

- **Integers:** `.signed` and `.unsigned` both work on any integer column, as long as the number fits its range. Otherwise `init` fails with `InvalidPredicate`.
- **Floats:** `.float` works on FLOAT and DOUBLE. On a FLOAT column, zparq keeps rows that match either the literal itself or the literal rounded to single precision, because query engines disagree on which one to test.
- **Bytes:** `.bytes` works on BYTE_ARRAY and compares unsigned bytes. The slice must outlive the stream.

`init` refuses a term it cannot use:

- `InvalidPredicate`: a value of the wrong kind for the leaf.
- `UnsupportedPredicate`: a comparison on a BOOLEAN, INT96, or FIXED_LEN_BYTE_ARRAY leaf, on a DECIMAL byte array, or with a NaN literal, and any term on a column inside a list or map, or whose `.field` is a group.
- `ColumnOutOfRange`: a field index out of range.

## When nothing is skipped

zparq skips only what the file proves to be irrelevant. In these cases it reads more:

- **No column order.** Bounds count only if the footer states how the column was compared: in the order that the format defines for the type (`TYPE_ORDER`), or in IEEE 754 total order for FLOAT and DOUBLE. Old files lack this. Null counts are used in any case.
- **No statistics or no index.** Without statistics, no row group is skipped. Without a page index for the filtered column, no page is.
- **NaN as a bound.** Such a bound is ignored. The exception is IEEE 754 total order, where NaN as both bounds means that every value is NaN, so no comparison matches.
- **A selected column without an OffsetIndex.** zparq reads it from the start of the column chunk and drops the rows that the filter excludes.

## Where next

- [Rows by range](Rows-by-Range#finding-the-rows-first): use a filter to find rows, then read the other columns only there.
- [Metadata and statistics](Metadata-and-Statistics#the-page-index): the statistics and page index that zparq writes.
