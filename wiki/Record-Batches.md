# Record batches

Most programs that read Parquet want rows: several columns of the same records, a few thousand at a time, without holding a whole row group. `RecordBatchReader` streams exactly that. It reads the fields you select across pages and row groups, flat and repeated alike, and hands out batches of whole root records.

```zig
var stream = try zparq.RecordBatchReader.init(gpa, &reader, .{ .fields = &.{0}, .max_rows = 400 });
defer stream.deinit();
while (try stream.next()) |batch| {
    const ids = try batch.columns[0].values(i64);
    // batch.rows records; ids is valid until the next call
}
```

## Where a batch ends

`pruning.parquet` has three row groups of 1000 rows. Reading its `id` field with `max_rows = 400`, and printing each batch's size and first and last id:

```console
$ ./zig-out/bin/examples batches tests/data/pruning.parquet 400
rows=400 ids 0 to 399
rows=400 ids 400 to 799
rows=200 ids 800 to 999
rows=400 ids 1000 to 1399
rows=400 ids 1400 to 1799
rows=200 ids 1800 to 1999
rows=400 ids 2000 to 2399
rows=400 ids 2400 to 2799
rows=200 ids 2800 to 2999
```

Each row group ends in a batch of 200, because a batch never spans two row groups. The page boundaries inside each row group play no part, and none of them falls where a batch ends:

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/batches-and-pages-dark.png">
    <source media="(prefers-color-scheme: light)" srcset="assets/batches-and-pages-light.png">
    <img alt="Rows 0 to 3000 of pruning.parquet: the page boundaries of the id, key, and name columns fall at different rows, and the batches of 400, 400, and 200 rows end only at multiples of 400 and at the row group boundaries." src="assets/batches-and-pages-light.png">
  </picture>
</p>
<p align="center"><sub><b>Figure 1.</b> Each column cuts its pages at its own rows. The batches ignore them and end only at 400 rows or at a row group boundary.</sub></p>

The rules:

- A batch never splits a root record. A record of a repeated field that alone exceeds `max_output_bytes` fails with `error.OutputTooLarge`, and no fragment of it is returned.
- A batch never spans two row groups. It never spans two row ranges of one row group that a [filter](Filters-and-Pruning) or `rows` selects either, unless [`gather`](#scattered-rows) is set.
- A batch is shorter than `max_rows` only when the output limit, the end of a row group, or the end of a row range ends it. Page boundaries never end a batch: the stream decodes across them as the batch needs.
- Every selected field returns the same rows, so `batch.columns` stay aligned.

## Choosing fields and row groups

- `fields` lists top-level field indices, in the order the batch returns them. An empty list selects every field. A field with several leaves, such as a struct, contributes all of them, in schema order.
- `columns` lists leaf columns in place of fields, by the index that `reader.findColumn("point.x")` gives. The batch has the top-level fields they lie in, in the order they are first listed, and a struct or a list holds only the listed columns. The others are not read. Setting both `fields` and `columns` fails with `error.InvalidOptions`.
- Arrow has no map without its keys or its values, so with only one of them listed `nextArray` and `arrowSchema` fail with `error.UnsupportedNesting`. `next` returns the column.
- `row_groups` selects and orders row groups. `null` reads all of them.
- `rows` selects ranges of rows instead, as below. Setting both fails with `error.InvalidOptions`.
- `reader.fieldIndex(name)` returns the index of the top-level field with exactly that name, or null. A nested name such as `point.x` is not a top-level field.

`init` checks the options, the selection, and the first row group's chunks at once. A bad option or index fails there, with `InvalidOptions`, `ColumnOutOfRange`, `RowGroupOutOfRange`, or `RowOutOfRange`.

## Reading rows by range

A `RowRange` is the rows of one row group from `start` up to `end`, which is not included. `selectRows` moves an open stream to other ranges, so a program that looks up many places of a file opens one stream:

```zig
var stream = try zparq.RecordBatchReader.init(gpa, &reader, .{ .rows = &.{} });
defer stream.deinit();
for (places) |place| {
    try stream.selectRows(&.{.{ .group = place.group, .start = place.first, .end = place.first + 20 }});
    while (try stream.next()) |batch| {
        // the 20 rows of this place, in one batch or more
    }
}
```

- The ranges are read in the order given, and a batch never spans two of them. They may overlap, go back, or be empty.
- With an OffsetIndex, a range starts at the page that holds its first row. Without one, its column chunk is read from the start.
- A range that starts later in a page that is open reads on in it, and a chunk's dictionary is kept while the ranges stay in the chunk. Ranges in rising order therefore unpack each page once.
- The fields and the filter stay as they were given to `init`. A filter narrows the ranges.
- A range outside its row group fails with `error.RowOutOfRange` and leaves the stream as it was. After any other error, `selectRows` makes the stream usable again, as `rewind` does.

### Finding rows by one field

`batchRange()` gives the rows that the last batch from `next`, `nextArray`, or `nextArrow` holds. A filter skips pages, so counting the rows of the batches would not tell. A program that looks for a value reads that one field, notes the ranges that match, and reads the other fields only there:

```zig
var keys = try zparq.RecordBatchReader.init(gpa, &reader, .{ .fields = &.{protein}, .filter = &filter });
defer keys.deinit();
while (try keys.next()) |batch| {
    const range = keys.batchRange();
    for (0..batch.rows) |i| {
        if (!std.mem.eql(u8, batch.columns[0].byteArray(i), wanted)) continue;
        try matches.append(gpa, .{ .group = range.group, .start = range.start + i, .end = range.start + i + 1 });
    }
}
```

Join matches that follow each other into one range before you pass them to `rows` or `selectRows`.

### Scattered rows

Each range has batches of its own, so ten thousand single rows are ten thousand batches. With `gather` a batch is filled from as many ranges as fit:

```zig
var stream = try zparq.RecordBatchReader.init(gpa, &reader, .{ .rows = matches.items, .gather = true });
```

- A batch holds the rows of ranges that follow each other in one row group, in order. A range that goes back, or one of another row group, starts a new batch.
- With a filter, the ranges are those that the filter leaves.
- `batchRange()` then gives the first and the last row of the batch, and other rows may lie between them.
- Each column drops the unwanted rows as it decodes a page, and skips the pages without wanted rows when it has an OffsetIndex.

## What a batch holds

`next()` returns a `RecordBatch` with `rows` root records and one view per selected leaf, in output order, each with `len == rows`.

- A flat leaf's view is a row range of `view.batch`, starting at `view.offset`.
- A repeated leaf's view holds copied levels and values for its rows. Read it through `view.batch` with `definitionLevels`, `repetitionLevels`, and `listView`, as on [Reading columns](Reading-Columns#lists-and-nesting). Its `offset` is 0.
- The batch and its views are valid until the next `next()`, `rewind()`, or `deinit()`, as for any [cursor view](Reading-Columns#page-by-page). Copy what must outlive the call.

The allocator given to `init` owns the stream's batches and the windows that exported arrays adopt. The reader's `gpa` owns page bytes, decode scratch, and codec state, and the reader must outlive the stream. `rewind()` starts again at the first selected row group and keeps the page buffers. After an error, the stream returns `CursorFailed` until it is rewound or destroyed ([Errors](Errors#what-a-failure-leaves)).

## Byte arrays as dictionaries or views

Two options change how flat `BYTE_ARRAY` fields leave as Arrow arrays. Each lists top-level field indices, and each of those fields must also be selected.

- `dictionary_fields` exports a field as `dictionary<int32, utf8>` when it is annotated UTF-8, and as `dictionary<int32, binary>` otherwise. Each batch's dictionary holds only the entries its rows use, in first-use order, so it follows the batch and not the chunk. Entries that the file stores in PLAIN or delta pages are not deduplicated, so a dictionary can hold equal entries. A null row has index 0. `next()` gives a dictionary field's view `indices()` and `dictionary()`, and `byteArray(i)` is empty for a null row. A batch whose rows are all null has one empty entry.
- `view_fields` exports a field as `utf8_view` or `binary_view`, 16 bytes per row. Values of up to 12 bytes are stored inline. Longer values point into the batch's data buffer, which the array takes over. The array holds a validity bitmap, the views buffer, the data buffer, and the variadic sizes buffer, in that order. A null row has a zero-length view. `next()` still returns plain byte-array values.

A field that is nested, repeated, or not a byte array fails at `init` with `error.DictionaryUnsupported` or `error.ViewUnsupported`. A field listed in both options fails with `error.InvalidOptions`.

## As Arrow

`nextArray()` returns the next batch as an owned Arrow struct array, with one child per selected field. `nextArrow()` returns its schema with it. `arrow.exportRecordStream` wraps the whole stream as an Arrow C stream. Both are on [Arrow exchange](Arrow-Exchange).

`large_offsets` (default `false`) exports every UTF-8 and binary field, and every list, with 64-bit offsets: `large_utf8` (`U`), `large_binary` (`Z`), and `large_list` (`+L`). Dictionary and view arrays keep their layouts, and maps keep 32-bit offsets, as Arrow's map type does. The arrays take 4 more bytes per offset than `max_output_bytes` charges ([Memory and limits](Memory-and-Limits#cursors-and-record-streams)).

## Memory

A batch decodes only the values it takes, so a leaf's decoded window is about one batch wide, whatever the size of the page. A page's decompressed body and its dictionary stay in memory until the page or chunk is finished; of a large Snappy page only a part does. `max_decode_bytes` is one budget for all the selected leaves together. [Memory and limits](Memory-and-Limits#cursors-and-record-streams) gives its default and the bound on the stream's peak.
