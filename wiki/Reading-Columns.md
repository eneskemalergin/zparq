# Reading columns

Read one column when you need its values and nothing else. A leaf column of one row group comes back in one of three sizes: the whole column chunk at once, one page at a time, or one root record at a time. All three share one value decoder, so the values match. The sizes differ in how much they hold and how long what they return stays valid.

| Call                     | Returns                | Repeated leaves | Holds at most        |
| ------------------------ | ---------------------- | --------------- | -------------------- |
| `readColumn`             | owned `ColumnChunk`    | yes             | the decoded chunk    |
| `readColumnInto`         | your `ColumnChunk`     | yes             | the decoded chunk    |
| `ColumnCursor.next`      | borrowed `ColumnView`  | no              | the largest page     |
| `RecordBatchReader.next` | borrowed `RecordBatch` | yes             | one batch of records |

The runs on this page come from the example program that [Getting started](Getting-Started) builds, on the repository's `tests/data` files.

## The ColumnChunk

A `ColumnChunk` holds the decoded values of one leaf column. They are physical values, never converted to a logical type, with nulls and levels beside them.

- `values(T)` returns `[]align(1) const T` for a fixed-width type, a slice that may be unaligned: `i32` or `u32` for INT32, `i64` or `u64` for INT64, `f32`, `f64`, or `[12]u8` for INT96. Any other `T` is a compile error, and a supported `T` that does not match the physical type fails with `error.TypeMismatch`. `isNull(i)` is true when slot `i` holds no value.
- Byte arrays are one byte buffer with `valueCount() + 1` offsets. `byteArray(i)` returns slot `i`, an empty slice when the slot is null.
- Booleans are a bitmap with row 0 in the lowest bit of the first byte. `boolean(i)` reads one, and `countTrue()` counts them, with null slots counting as false.
- `rowCount()` is the number of rows, and `nullCount()` the number of level entries without a value.

The read options choose the layout. `.spaced`, the default and Arrow's layout, gives one slot per row of a flat column, and a null slot holds zero or an empty value. `.dense` gives one slot per present value, for a caller that walks the levels itself.

`readColumn` allocates a new chunk each time. `readColumnInto` decodes into a batch you keep, and the batch keeps its capacity, so reading many chunks into one batch allocates only when a chunk needs more than any before it.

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

Six level entries, one per row for the first three rows and three for the last, become four slots: one for the null string of row 2 and three for row 3. The null list and the empty list have no slot. `listView` tells them apart and gives every other row its range of slots. [Inside a Parquet file](Inside-a-Parquet-File#levels) explains the two level columns.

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

Each view here is one page. The cursor allowed 300 rows, but every view stopped at its page's end. The cursor keeps the largest page, dictionary, and scratch it has seen and reuses them, so its memory follows the page size, not the row group size ([Memory and limits](Memory-and-Limits#cursors-and-record-streams)). A Snappy page of 256 KiB or more is read in steps, so it comes in views of at most 8,192 rows.

- A view is valid until the cursor's next call. `view.copy(allocator)` returns an independent `ColumnChunk` to keep.
- When every row a view covers holds a value, the values of a PLAIN fixed-width page are read where the page lies, in the source buffer or the cursor's page buffer, so the view costs no copy of them.
- `rewind()` restarts the same chunk. `select(group, column)` moves the cursor to another chunk of the same reader and keeps its buffers.
- A repeated leaf fails with `error.UnsupportedNesting`. Read it with a `RecordBatchReader` or as a whole chunk.
- After an error, rewind, reselect, or destroy the cursor. Every other call fails with `error.CursorFailed`.

## Record by record

A repeated leaf is read one root record at a time: a `RecordBatchReader` with `max_rows = 1`. Each `next()` returns a batch of one record, and `columns[0].batch` holds all of that record's entries, even when they cross a page boundary. The batch is borrowed as a cursor view is.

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

The example program prints each record's entries and definition levels:

```console
$ ./zig-out/bin/examples records tests/data/nested_strings.parquet
record 0: entries=1 definition: 0
record 1: entries=1 definition: 1
record 2: entries=1 definition: 2
record 3: entries=3 definition: 3 2 3
```

A column is complete only when `next()` has returned `null`, so read through to that final null. The row count is checked at the end of the chunk. [Record batches](Record-Batches) has the rules for records that do not fit a batch.
