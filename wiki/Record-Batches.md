# Record batches

`RecordBatchReader` reads several columns together, a batch of rows at a time, without loading a whole row group. You choose the columns, which can be nested. A batch always contains whole records. A record is one row of the table, with all the lists and structs in it. If you know the columns in advance, a `TableReader` is simpler: it returns the rows as Zig structs ([Tables of structs](Tables-of-Structs)).

```zig
var stream = try zparq.RecordBatchReader.init(gpa, reader, .{ .fields = &.{0}, .max_rows = max_rows });
defer stream.deinit();
while (try stream.next()) |batch| {
    const ids = try batch.columns[0].values(i64);
    try out.print("rows={d} ids {d} to {d}\n", .{ batch.rows, ids[0], ids[ids.len - 1] });
}
```

## Where a batch ends

`pruning.parquet` has three row groups of 1000 rows. This run reads its `id` column with `max_rows = 400` and prints the size and the first and last id of each batch:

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

The last batch of each row group has 200 rows, because a batch never spans two row groups. Page boundaries do not matter:

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/batches-and-pages-dark.png">
    <source media="(prefers-color-scheme: light)" srcset="assets/batches-and-pages-light.png">
    <img alt="Rows 0 to 3000 of pruning.parquet: the page boundaries of the id, key, and name columns fall at different rows, and the batches of 400, 400, and 200 rows end only at multiples of 400 and at the row group boundaries." src="assets/batches-and-pages-light.png">
  </picture>
</p>
<p align="center"><sub><b>Figure 1.</b> Each column cuts its pages at its own rows. The batches ignore them and end only at 400 rows or at a row group boundary.</sub></p>

The rules:

- A batch never splits a record. A single record larger than `max_output_bytes` gets its own batch.
- A batch never spans two row groups. If a [filter](Filters-and-Pruning) or the option `rows` selects several ranges of rows, each range starts a new batch, unless [`gather`](Rows-by-Range#many-short-ranges) is set.
- Otherwise, a batch has `max_rows` rows, or as many as fit into `max_output_bytes`.
- All columns of a batch have the same rows.

## Choosing fields and row groups

- `fields` lists top-level field indices, in the order the batch returns them. An empty list selects every field. A field with several leaves, such as a struct, contributes all of them, in schema order.
- `columns` lists leaf columns in place of fields, by the index that `reader.findColumn("point.x")` gives. The batch has the top-level fields that contain them, and structs and lists have only the listed members. The others are not read. Setting both `fields` and `columns` fails with `error.InvalidOptions`.
- List both the keys and the values of a map if you want Arrow arrays. With only one of them, `nextArray` and `arrowSchema` fail with `error.UnsupportedNesting`, and only `next` works.
- `row_groups` selects and orders row groups. `null` reads all of them.
- `rows` selects ranges of rows instead ([Rows by range](Rows-by-Range)). Setting both fails with `error.InvalidOptions`.
- `reader.fieldIndex(name)` returns the index of the top-level field with exactly that name, or null. A nested name such as `point.x` is not a top-level field.

`init` checks the options and the selection. A bad option or index fails there, with `InvalidOptions`, `ColumnOutOfRange`, `RowGroupOutOfRange`, or `RowOutOfRange`.

## What a batch holds

`next()` returns a `RecordBatch` with the number of `rows` and a view for each selected leaf column.

- Read a flat column through the methods of the view, such as `view.values(T)` and `view.isNull(i)`.
- Read a list column through `view.batch`, with `definitionLevels`, `repetitionLevels`, and `listView`, as in [Reading columns](Reading-Columns#lists-and-nesting).
- The batch and its views are valid until the next `next()`, `rewind()`, or `deinit()`. Copy what you need for longer.

The reader must outlive the stream. `rewind()` starts again at the first selected row group and keeps the buffers. After an error, the stream returns `CursorFailed` until you rewind it ([Errors](Errors#what-a-failure-leaves)).

## Byte arrays as dictionaries or views

Two options change the Arrow type of flat `BYTE_ARRAY` fields. Each lists top-level field indices, and the fields must also be selected.

- `dictionary_fields` exports a field as `dictionary<int32, utf8>` when it is annotated UTF-8, and as `dictionary<int32, binary>` otherwise. The dictionary of a batch has only the entries that its rows use. Values that the file stores without a dictionary are not deduplicated, so a dictionary can contain equal entries. A null row has index 0. With `next()`, the view has `indices()` and `dictionary()`.
- `view_fields` exports a field as `utf8_view` or `binary_view`, 16 bytes per row. Values of up to 12 bytes are stored in the view itself, and longer ones in a data buffer. `next()` still returns plain values.

A field that is nested, repeated, or not a byte array fails at `init` with `error.DictionaryUnsupported` or `error.ViewUnsupported`. A field listed in both options fails with `error.InvalidOptions`.

## As Arrow

`nextArray()` returns the next batch as an owned Arrow struct array, with one child per selected field. `nextArrow()` returns its schema with it. `arrow.exportRecordStream` wraps the whole stream as an Arrow C stream. Both are on [Arrow exchange](Arrow-Exchange).

With the option `large_offsets`, strings, binary values, and lists get 64-bit offsets: `large_utf8` (`U`), `large_binary` (`Z`), and `large_list` (`+L`). Dictionaries, views, and maps stay as they are.

## Memory

A stream keeps about one batch of decoded values and one decompressed page for each column, however long the file is. [Memory and limits](Memory-and-Limits#cursors-and-record-streams) has the details.
