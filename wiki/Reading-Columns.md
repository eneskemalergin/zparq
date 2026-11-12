# Reading columns

A leaf column of one row group can be read in three sizes: the whole column chunk at once, a page's worth at a time, or one root record at a time. All three share one value decoder, so they return the same values; they differ in how much they hold and how long what they return stays valid.

| Call                         | Returns                    | Repeated leaves | Holds at most          |
| ---------------------------- | -------------------------- | --------------- | ---------------------- |
| `readColumn`                 | owned `ColumnChunk`        | yes             | the decoded chunk      |
| `readColumnInto`             | into your `ColumnChunk`    | yes             | the decoded chunk      |
| `ColumnCursor.next`          | borrowed view         | no              | the largest page       |
| `RecordBatchReader.next`     | borrowed batch        | yes             | one batch of records   |

The runs on this page come from one small program that opens the file as [Getting started](Getting-Started) does and then calls the code shown; the files are from the repository's `tests/data`.

## The ColumnChunk

A `ColumnChunk` holds the decoded values of one leaf column: its physical values, never converted to a logical type, with nulls and levels beside them.

- `values(T)` returns the values as `[]const T` for a fixed-width type: `i32` or `u32` for INT32, `i64` or `u64` for INT64, `f32`, `f64`, or `[12]u8` for INT96. Any other `T` is a compile error; a supported `T` that does not match the physical type fails with `error.TypeMismatch`. `isNull(i)` is true when slot `i` holds no value.
- Byte arrays are one byte buffer with `valueCount() + 1` offsets; `byteArray(i)` returns slot `i`. A null slot is an empty slice.
- Booleans are a bitmap, with row 0 in the lowest bit of the first byte; `boolean(i)` reads one, and `countTrue()` counts the true values, with null slots counting as false.
- `rowCount()` is the number of rows and `null_entries` the number of level entries without a value.

The layout is chosen in the read options. `.spaced`, the default and Arrow's layout, gives one slot per row of a flat column, with null slots holding zero or an empty value. `.dense` gives one slot per present value, in order, for a caller that walks the levels itself.

`readColumn` allocates a new `ColumnChunk` each time. `readColumnInto` decodes into a batch you keep and reuse, and the batch keeps its buffers' capacity, so reading many chunks into one batch allocates only when a chunk needs more entries or more bytes than any before it.

## Lists and nesting

A repeated column comes back with its levels and with one slot per list element. For `nested_strings.parquet`, whose four rows are `null`, `[]`, `[null]`, and `["a", null, "bb"]`:

```zig
var batch = try reader.readColumn(gpa, 0, 0, .{});
defer batch.deinit(gpa);
var list = try batch.listView(gpa);
defer list.deinit(gpa);
for (0..list.len()) |row| {
    if (list.isNull(row)) continue; // a null list
    const span = list.slots(row);
    for (span.start..span.end) |slot| {
        if (!batch.isNull(slot)) consume(batch.byteArray(slot));
    }
}
```

The example program prints the counts, the levels, and each row rebuilt from its slots:

```console
$ ./zig-out/bin/examples levels nested_strings.parquet
rows=4 entries=6 slots=4 nulls=4
definition: 0 1 2 3 2 3
repetition: 0 0 0 0 1 1
row 0: null
row 1: []
row 2: [null]
row 3: ["a", null, "bb"]
```

Six level entries, one per row for the first three rows and three for the last, become four slots: one for the null string of row 2 and three for row 3. The null list and the empty list have no slot; `listView` tells them apart, and gives every other row its range of slots. [Inside a Parquet file](Inside-a-Parquet-File#levels) explains the two level columns.

`listView` covers one level of lists and fails with `error.UnsupportedNesting` for a deeper leaf, such as a list of lists; `definitionLevels()` and `repetitionLevels()` return the levels for a caller that rebuilds deeper nesting itself. For whole records rebuilt as Arrow structs, lists, and maps, see [Arrow exchange](Arrow-Exchange#a-whole-row-group).

## Page by page

`ColumnCursor` reads a flat leaf one stored page at a time and hands out borrowed views of at most `max_rows` rows:

```zig
var column = try zparq.ColumnCursor.init(&reader, 0, 0, .{ .max_rows = 300 });
defer column.deinit();
while (try column.next()) |view| {
    const ids = try view.values(i64);
    // ids and view.isNull(i) are valid until the next call
}
```

On the `id` column of `pruning.parquet`, whose chunk in row group 0 holds four pages of 256, 256, 256, and 232 rows:

```console
$ ./zig-out/bin/examples cursor pruning.parquet 300
view rows=256 ids 0 to 255
view rows=256 ids 256 to 511
view rows=256 ids 512 to 767
view rows=232 ids 768 to 999
```

Each view here is one page: 300 rows were allowed, but every view stopped at its page's end. The cursor keeps the largest page, dictionary, and scratch it has seen and reuses them, so its memory follows the page size, not the row group size.

- A view expires at the cursor's next call. `view.copy(allocator)` returns an independent `ColumnChunk` to keep.
- `rewind()` restarts the same chunk; `select(group, column)` moves the cursor to another chunk of the same reader and keeps its buffers.
- A repeated leaf fails with `error.UnsupportedNesting`; read it with a `RecordBatchReader` or as a whole chunk.
- After an error, rewind, reselect, or destroy the cursor; every other call fails with `error.CursorFailed`.

## Record by record

A repeated leaf is read one root record at a time through a `RecordBatchReader` with `max_rows = 1`. Each `next()` returns a batch of one record: `columns[0].batch` holds all of that record's entries, even when they cross a page boundary. The batch is borrowed and valid until the next call:

```zig
var stream = try zparq.RecordBatchReader.init(gpa, &reader, .{ .fields = &.{0}, .max_rows = 1 });
defer stream.deinit();
while (try stream.next()) |batch| {
    const record = batch.columns[0].batch; // one root record
    consume(record);
}
```

The example program prints each record's entries and definition levels:

```console
$ ./zig-out/bin/examples records nested_strings.parquet
record 0: entries=1 definition: 0
record 1: entries=1 definition: 1
record 2: entries=1 definition: 2
record 3: entries=3 definition: 3 2 3
```

A record is never split. One that does not fit `max_output_bytes` fails with `error.OutputTooLarge` rather than coming back in pieces. The row count is checked when the chunk ends, so read through to the final `null` before treating the column as complete.

## Where the limits are

Every cursor has its own limits on returned rows and bytes, on stored pages, on headers, and on decoding. [Memory and limits](Memory-and-Limits) lists them with their defaults.
