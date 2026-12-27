# Rows by range

Sometimes you know which rows you want: the 20 readings around an event, one spectrum of thousands, or rows that an index points to. `RecordBatchReader` reads rows by their position. If the file has a page index, it reads only the pages with those rows.

A `RowRange` names the rows of one row group from `start` up to, but not including, `end`. Pass ranges to the option `rows`, or call `selectRows` to move an open stream to other ranges. For many lookups in one file, open one stream and move it, because it keeps its buffers. Here `places` is a list of row groups and first rows:

```zig
var stream = try zparq.RecordBatchReader.init(gpa, reader, .{ .rows = &.{} });
defer stream.deinit();
for (places) |place| {
    try stream.selectRows(&.{.{ .group = place.group, .start = place.first, .end = place.first + 20 }});
    while (try stream.next()) |batch| {
        // the 20 rows of this place, in one batch or more
        total += batch.rows;
    }
}
```

Positions count from the start of the row group. The recipe [Read rows by their position](Recipes#read-rows-by-their-position) converts positions in the whole file:

```console
$ ./zig-out/bin/examples rows tests/data/pruning.parquet 997 1003
997 n997
998 n998
999 n999
1000 n1000
1001 n1001
1002 n1002
```

## What a range costs

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/row-range-dark.png">
    <source media="(prefers-color-scheme: light)" srcset="assets/row-range-light.png">
    <img alt="Rows 0 to 3000 of pruning.parquet with the pages of the id, key, and name columns: rows 997 to 1002 lie on both sides of the first row group boundary, and in each column the last page before it and the first page after it hold them." src="assets/row-range-light.png">
  </picture>
</p>
<p align="center"><sub><b>Figure 1.</b> The pages that hold rows 997 to 1002, with the number of rows in each. Every column cuts its pages at rows of its own: the six rows lie in two pages with 488 values of <code>id</code>, and in two with 1,128 of <code>key</code>.</sub></p>

The run above selects `id` and `name`. Besides the footer and the offset indexes of the two columns, it reads their four pages, 7,660 of the file's 76,862 bytes.

- **With an OffsetIndex,** zparq reads from the page with the first row to the page with the last. It writes this index by default ([Metadata and statistics](Metadata-and-Statistics#the-page-index)).
- **Without one,** it reads the column chunk from its start, and decodes and drops the rows before the range.
- **Sorted ranges are cheaper.** Two ranges in the same page decompress it only once if they come in order. The dictionary of a column chunk is kept while the ranges stay within the chunk.

## The rules

- Ranges are read in the order given, and each one starts a new batch, unless [`gather`](#many-short-ranges) is set. They can overlap, go backwards, or be empty.
- `selectRows` keeps the columns and the filter given to `init`. A filter narrows the ranges further.
- A range outside its row group fails with `error.RowOutOfRange` and leaves the stream as it was. After any other error, `selectRows` makes the stream usable again, as `rewind` does.
- Setting both `rows` and `row_groups` fails with `error.InvalidOptions`.

## Finding the rows first

If you know a value but not the rows, read that one column first, note where it matches, and then read the other columns only there. `batchRange()` tells you which rows the last batch has. You cannot count them yourself, because a filter skips pages:

```zig
var keys = try zparq.RecordBatchReader.init(gpa, reader, .{ .fields = &.{key}, .filter = &equal });
defer keys.deinit();
var found: std.ArrayList(zparq.RowRange) = .empty;
defer found.deinit(gpa);
while (try keys.next()) |batch| {
    const range = keys.batchRange();
    for (try batch.columns[0].values(i32), range.start..) |value, row| {
        if (value != wanted or batch.columns[0].isNull(@intCast(row - range.start))) continue;
        const last = if (found.items.len > 0) &found.items[found.items.len - 1] else null;
        if (last != null and last.?.group == range.group and last.?.end == row) {
            last.?.end += 1;
        } else try found.append(gpa, .{ .group = range.group, .start = row, .end = row + 1 });
    }
}
```

The code merges neighboring matches into one range. The recipe [Find the rows with a key](Recipes#find-the-rows-with-a-key) has the whole function.

## Many short ranges

Every range starts a new batch, so ten thousand single rows make ten thousand batches. With `gather`, zparq fills each batch from as many ranges as fit:

```zig
var stream = try zparq.RecordBatchReader.init(gpa, reader, .{ .fields = &fields, .rows = found.items, .gather = true });
defer stream.deinit();
```

- A range that goes backwards, or lies in another row group, still starts a new batch.
- `gather` also joins the ranges that a filter leaves.
- `batchRange()` then spans the whole batch, which can have gaps between its rows.
