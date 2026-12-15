# Rows by range

A program often knows which rows it wants before it opens the file: the 20 readings around an event, the rows that an index names, one spectrum of thousands. `RecordBatchReader` reads such rows by their numbers, and with a page index it reads only the pages that hold them.

A `RowRange` is the rows of one row group from `start` up to `end`, which is not included. The option `rows` opens a stream over ranges, and `selectRows` moves an open stream to others, so a program that looks up many places of a file opens one stream. Here `places` is a list of row groups and first rows:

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

Rows are counted in their row group. The recipe [Read rows by their position](Recipes#read-rows-by-their-position) turns a position in the whole file into ranges:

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

- **With an OffsetIndex,** a range starts at the page that holds its first row, and ends at the page that holds its last. zparq writes that index by default ([Metadata and statistics](Metadata-and-Statistics#the-page-index)).
- **Without one,** the column chunk is read from its start to the range, and the rows before the range are decoded and dropped.
- **Ranges in rising order** unpack each page once: a range that starts later in the page that is open reads on in it. A chunk's dictionary is kept while the ranges stay in the chunk.

## The rules

- The ranges are read in the order given, and a batch never spans two of them, unless [`gather`](#many-short-ranges) is set. They may overlap, go back, or be empty.
- The fields and the filter stay as they were given to `init`. A filter narrows the ranges.
- A range outside its row group fails with `error.RowOutOfRange` and leaves the stream as it was. After any other error, `selectRows` makes the stream usable again, as `rewind` does.
- `rows` and `row_groups` exclude each other: setting both fails with `error.InvalidOptions`.

## Finding the rows first

When the numbers of the rows are not known, but a value in one column names them, read that column alone, note the ranges that match, and read the other columns only there. `batchRange()` gives the rows that the last batch from `next`, `nextArray`, or `nextArrow` holds. A filter skips pages, so counting the rows of the batches would not tell:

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

Matches that follow each other become one range here, so a run of a thousand equal keys is one range and not a thousand. The recipe [Find the rows with a key](Recipes#find-the-rows-with-a-key) has the whole function.

## Many short ranges

Each range has batches of its own, so ten thousand single rows are ten thousand batches. With `gather` a batch is filled from as many ranges as fit:

```zig
var stream = try zparq.RecordBatchReader.init(gpa, reader, .{ .fields = &fields, .rows = found.items, .gather = true });
defer stream.deinit();
```

- A batch holds the rows of ranges that follow each other in one row group, in order. A range that goes back, or one of another row group, starts a new batch.
- With a filter, the ranges are those that the filter leaves.
- `batchRange()` then gives the first and the last row of the batch, and other rows may lie between them.
- Each column drops the unwanted rows as it decodes a page, and skips the pages without wanted rows when it has an OffsetIndex.
