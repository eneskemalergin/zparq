# Reading columns

When you need the values of a single column, you can read it whole, one page at a time, or one record at a time. The values are the same. What differs is how much stays in memory, and how long the result is valid.

| Call                     | Returns                | Lists | In memory            |
| ------------------------ | ---------------------- | ----- | -------------------- |
| `readColumn`             | owned `ColumnChunk`    | yes   | the decoded chunk    |
| `readColumnInto`         | your `ColumnChunk`     | yes   | the decoded chunk    |
| `ColumnCursor.next`      | borrowed `ColumnView`  | no    | the largest page     |
| `RecordBatchReader.next` | borrowed `RecordBatch` | yes   | one batch of records |

The examples use files from `tests/data` in the repository.

## The ColumnChunk

A `ColumnChunk` contains the decoded values of one leaf column, with its nulls and levels. The values are physical: a date is an `i32`, for example.

- `values(T)` returns `[]align(1) const T` for a fixed-width type, a slice that may be unaligned. `T` is `i32` or `u32` for INT32, `i64` or `u64` for INT64, `f32`, `f64`, or `[12]u8` for INT96. Any other `T` is a compile error, and a supported `T` that does not match the physical type fails with `error.TypeMismatch`. `isNull(i)` is true when slot `i` holds no value.
- Byte arrays are one byte buffer with `valueCount() + 1` offsets. `byteArray(i)` returns slot `i`, an empty slice when the slot is null.
- Booleans are a bitmap with row 0 in the lowest bit of the first byte. `boolean(i)` reads one, and `countTrue()` counts them, with null slots counting as false.
- `rowCount()` is the number of rows, and `nullCount()` the number of level entries without a value.

The read options choose the layout. `.spaced`, the default and Arrow's layout, gives one slot per row of a flat column, and a null slot holds zero or an empty value. `.dense` gives one slot per present value, for a caller that walks the levels itself.

`readColumn` allocates a new chunk each time. `readColumnInto` decodes into a chunk of yours and reuses its memory, which is better when you read many.

## Lists and nesting

A repeated column comes back with its levels and with one slot per list element. For `nested_strings.parquet`, whose four rows are `null`, `[]`, `[null]`, and `["a", null, "bb"]`:

```zig
var list = try batch.listView(gpa);
defer list.deinit(gpa);
for (0..list.len()) |row| {
    try out.print("row {d}: ", .{row});
    if (list.isNull(row)) {
        try out.print("null\n", .{});
        continue;
    }
    const span = list.slots(row);
    try out.print("[", .{});
    for (span.start..span.end) |slot| {
        if (slot > span.start) try out.print(", ", .{});
        if (batch.isNull(slot)) try out.print("null", .{}) else try out.print("\"{s}\"", .{batch.byteArray(slot)});
    }
    try out.print("]\n", .{});
}
```

The example program prints the counts, the levels, and each row rebuilt from its slots:

```console
$ ./zig-out/bin/examples levels tests/data/nested_strings.parquet
rows=4 entries=6 slots=4 nulls=4
definition: 0 1 2 3 2 3
repetition: 0 0 0 0 1 1
row 0: null
row 1: []
row 2: [null]
row 3: ["a", null, "bb"]
```

The six entries have four slots: one for the null string of row 2, and three for row 3. The null list and the empty list have none, and `listView` tells the two apart. [Inside a Parquet file](Inside-a-Parquet-File#levels) explains the levels.

`listView` covers one level of lists. A deeper leaf, such as a list of lists, fails with `error.UnsupportedNesting`; `definitionLevels()` and `repetitionLevels()` return the levels for a caller that rebuilds deeper nesting itself. Whole records rebuilt as Arrow structs, lists, and maps are in [Arrow exchange](Arrow-Exchange#a-whole-row-group).

## Page by page

`ColumnCursor` reads a flat leaf one stored page at a time and hands out borrowed views of at most `max_rows` rows:

```zig
var column = try zparq.ColumnCursor.init(reader, 0, 0, .{ .max_rows = max_rows });
defer column.deinit();
while (try column.next()) |view| {
    const ids = try view.values(i64);
    try out.print("view rows={d} ids {d} to {d}\n", .{ view.len, ids[0], ids[ids.len - 1] });
}
```

On the `id` column of `pruning.parquet`, whose chunk in row group 0 holds four pages of 256, 256, 256, and 232 rows:

```console
$ ./zig-out/bin/examples cursor tests/data/pruning.parquet 300
view rows=256 ids 0 to 255
view rows=256 ids 256 to 511
view rows=256 ids 512 to 767
view rows=232 ids 768 to 999
```

A view never spans two pages, so each one here ends at its page, before it reaches 300 rows. The cursor reuses its buffers from page to page, so its memory depends on the size of the pages and not on the length of the column ([Memory and limits](Memory-and-Limits#cursors-and-record-streams)). Snappy pages of 128 KiB or more are decompressed in steps and come in views of at most 4,096 rows.

- A view is valid until the cursor's next call. `view.copy(allocator)` returns an independent `ColumnChunk` to keep.
- Values of a PLAIN page with a fixed width are not copied when no row in the view is null. The view then points into the page itself.
- `rewind()` restarts the same chunk. `select(group, column)` moves the cursor to another chunk of the same reader and keeps its buffers.
- A repeated leaf fails with `error.UnsupportedNesting`. Read it with a `RecordBatchReader` or as a whole chunk.
- After an error, rewind, reselect, or destroy the cursor. Every other call fails with `error.CursorFailed`.

## Record by record

To read a list column one row at a time, use a `RecordBatchReader` with `max_rows = 1`. Each `next()` returns one record, and `columns[0].batch` has all of its entries, even if they are spread over several pages. Like a view, the batch is valid until the next call.

```zig
var stream = try zparq.RecordBatchReader.init(gpa, reader, .{ .fields = &.{0}, .max_rows = 1 });
defer stream.deinit();
var n: usize = 0;
while (try stream.next()) |batch| : (n += 1) {
    const record = batch.columns[0].batch;
    try out.print("record {d}: entries={d} definition:", .{ n, record.len });
    for (record.definitionLevels().?) |level| try out.print(" {d}", .{level});
    try out.print("\n", .{});
}
```

```console
$ ./zig-out/bin/examples records tests/data/nested_strings.parquet
record 0: entries=1 definition: 0
record 1: entries=1 definition: 1
record 2: entries=1 definition: 2
record 3: entries=3 definition: 3 2 3
```

Read until `next()` returns `null`. The number of rows is checked only at the end of a column chunk, so an earlier stop can miss a damaged file.
