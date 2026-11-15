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
$ ./zig-out/bin/examples batches pruning.parquet 400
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

Each row group ends in a batch of 200: a batch never spans two row groups. The page boundaries inside each row group play no part, and none of them falls where a batch ends:

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/batches-and-pages-dark.png">
    <source media="(prefers-color-scheme: light)" srcset="assets/batches-and-pages-light.png">
    <img alt="Rows 0 to 3000 of pruning.parquet: the page boundaries of the id, key, and name columns fall at different rows, and the batches of 400, 400, and 200 rows end only at multiples of 400 and at the row group boundaries." src="assets/batches-and-pages-light.png">
  </picture>
</p>
<p align="center"><sub><b>Figure 1.</b> Each column cuts its pages at its own rows. The batches ignore them and end only at 400 rows or at a row group boundary.</sub></p>

The full rule:

- A batch never splits a root record. A record of a repeated field that alone exceeds `max_output_bytes` fails with `error.OutputTooLarge`; no fragment of it is returned.
- A batch never spans two row groups, or two row ranges of one row group that a [filter](Filters-and-Pruning) selects.
- A batch is shorter than `max_rows` only when the output limit or the end of a row range ends it. Page boundaries never end a batch: the stream decodes across them as the batch needs.
- Selected fields return the same rows, so `batch.columns` stay aligned.

## Choosing fields and row groups

- `fields` lists top-level field indices, in the order the batch returns them. An empty list selects every field. A field with several leaves, such as a struct, contributes all of them, in schema order.
- `row_groups` selects and orders row groups; `null` reads all of them.
- Fields are chosen by their index among the top-level fields. `reader.fieldIndex(name)` returns the index of the first top-level field named exactly `name`, or null; a nested name such as `point.x` is not a top-level field.

`init` checks the options, the selection, and the chunks of the first row group, and fails at once on a bad option or index, for example with `InvalidOptions`, `ColumnOutOfRange`, or `RowGroupOutOfRange`.

## What a batch holds

`next()` returns a `RecordBatch` with `rows` root records and one view per selected leaf, in output order, each with `len == rows`.

- A flat leaf's view is a row range of `view.batch` starting at `view.offset`, borrowed from the leaf's decoded window.
- A repeated leaf's view holds copied levels and values for its rows. Read it through `view.batch`, with `definitionLevels`, `repetitionLevels`, and `listView` as on [Reading columns](Reading-Columns#lists-and-nesting); its `offset` is 0.
- The batch and its views are valid until the next `next()`, `rewind()`, or `deinit()`. Copy what must outlive the call.

The allocator passed to `init` owns the stream's batches and the windows that exported arrays adopt; page bytes, decode scratch, and codec state use the reader's `gpa`. The reader must outlive the stream. `rewind()` starts again at the first selected row group and keeps the page buffers. After an error, `next()`, `nextArray()`, `nextArrow()`, and `arrowSchema()` return `error.CursorFailed` until the stream is rewound or destroyed.

## Byte arrays as dictionaries or views

Two options change how flat BYTE_ARRAY fields leave as Arrow arrays. Each lists top-level field indices, each of which must also be selected.

- `dictionary_fields` exports a field as `dictionary<int32, utf8>` when it is annotated UTF-8, and `dictionary<int32, binary>` otherwise. A batch's dictionary holds only the entries its rows use, in first-use order, so its size follows the batch, not the chunk. Values the file stores in PLAIN or delta pages are added without deduplication, so a dictionary can hold equal entries. A null row has index 0. Through `next()`, a dictionary field's view has `indices()` and `dictionary()`, and `byteArray(i)` returns an empty slice for a null row. The schema is the same for every row group, and a batch whose rows are all null has one empty entry.
- `view_fields` exports a field as `utf8_view` or `binary_view`: 16 bytes per row, values of up to 12 bytes stored inline, longer ones pointing into the batch's data buffer, which the array takes over. The array holds a validity bitmap, the views buffer, the batch's data buffer, and the variadic sizes buffer, in that order. A null row has a zero-length view. `next()` still returns plain byte-array values; the view layout exists only in the Arrow arrays.

A field that is nested, repeated, or not a byte array fails at `init` with `error.DictionaryUnsupported` or `error.ViewUnsupported`, and a field listed in both options with `error.InvalidOptions`. A struct whose only leaf is a byte array is refused the same way, at `init`.

## As Arrow

`nextArray()` returns the next batch as an owned Arrow struct array, one child per selected field, and `nextArrow()` returns its schema with it. `arrow.exportRecordStream` wraps the whole stream as an Arrow C stream. Both are on [Arrow exchange](Arrow-Exchange).

`large_offsets` (default `false`) exports every UTF-8 and binary field, and every list, with 64-bit offsets: `large_utf8` (`U`), `large_binary` (`Z`), and `large_list` (`+L`). Dictionary and view arrays keep their layouts, and maps keep 32-bit offsets, as Arrow's map type does. The arrays take 4 more bytes per offset than `max_output_bytes` charges.

## Memory

Each batch decodes only the values it takes, so a leaf's decoded window is about one batch wide whatever the page's size. A page's decompressed body and its dictionary stay in memory until the page or chunk is finished. `max_decode_bytes` is one budget for every selected leaf together; [Memory and limits](Memory-and-Limits#record-batches) gives its default and the bound on the stream's peak.
