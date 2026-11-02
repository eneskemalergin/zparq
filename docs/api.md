# zarrow API

The public API of the `zarrow` module (`src/root.zig`): reading, Arrow exchange, and writing. Each module's overview in `src/` owns its details.

## Reading

`openBuffer` borrows immutable file bytes. `openFile` reads metadata and borrows an open `std.Io.File`. Keep either source alive until the reader and its cursors are destroyed.

`Reader.readColumn` returns an owned `Batch`; `readColumnInto` reuses a caller-owned batch. Both read a complete leaf column chunk. Spaced output preserves null slots; dense output contains only present values. Definition and repetition levels remain available for nested reconstruction.

For incremental nonrepeated leaf reads:

```zig
var cursor = try parquet.ColumnCursor.init(&reader, group_index, column_index, .{
    .max_rows = 8192,
    .max_output_bytes = 1024 * 1024,
});
defer cursor.deinit();
while (try cursor.next()) |view| {
    const values = try view.values(i64);
    for (values, 0..) |value, i| {
        if (!view.isNull(i)) consume(value);
    }
}
```

This fragment assumes an existing reader, allocator, and consumer. A view expires at the next cursor operation. `view.copy(allocator)` returns an independent `Batch`. `rewind` restarts the same immutable chunk; `select` changes the row group or leaf on the same reader while retaining capacity. Cursors own independent scratch and borrow the reader. Owning structs must not be copied and destroyed twice.

File cursors read one stored page at a time. They retain the largest decoded page, dictionary, and scratch seen so far, independently of row-group size when page/dictionary sizes remain fixed. They do not decode part of a compressed page. Repeated leaves return `UnsupportedNesting`; whole-column reads remain available for those leaves.

Cursor defaults limit returned views to 65,536 rows and 8 MiB of logical output, stored pages to 64 MiB, headers to 64 KiB, and requested page-output/decode allocations to 64 MiB. The decode limit includes retained capacity and overlapping growth allocations, but excludes stored pages, headers, reader metadata, caller input, allocator overhead, stack, and RSS. The reader's smaller configured limits also apply. A single value that cannot fit the output limit fails explicitly. Earlier returned batches do not make a partially read file complete. After an error, destroy the cursor or explicitly rewind/reselect it.

Whole-column defaults remain unchanged: chunk and decode limits are opt-in. Neither API promises a fixed process-memory limit.

Read codecs are uncompressed, Snappy, Gzip, and Zstd. Gzip and Zstd accept concatenated frames/members and verify their content checksums. Zstd dictionary-dependent frames are unsupported. Zstd work-buffer capacity is charged to the decode budget. Encodings include PLAIN, dictionaries, Boolean RLE, level RLE/bit packing, BYTE_STREAM_SPLIT, DELTA_BINARY_PACKED integers, and delta length/prefix byte arrays, including fixed-width delta byte arrays. Other codecs and value encodings return explicit errors. Metadata recognition does not imply typed logical conversion.

`RowCursor.init(&reader, group, column, options)` accepts repeated and nonrepeated leaves. Each `next()` returns a borrowed `*const Batch` containing one complete root record, including entries that cross pages. The next call or `rewind()` invalidates that batch. `deinit()` releases the cursor. Row limits cannot split a nested record: a record exceeding `max_output_bytes` fails with `OutputTooLarge`. This output limit uses conservative per-entry storage accounting, including levels and value slots. Retained capacity, page buffers, and consumer copies remain separate. A failure requires rewind or destruction. Row counts are checked when the chunk ends, so callers must read through the final result to establish completeness.

## Arrow exchange

`arrow.exportBatch(allocator, &batch, name)` transfers a flat spaced batch without copying its payload. The allocator must own the batch's buffers and remain valid until foreign release. On success the original batch is empty; on failure it is unchanged. Array and schema releases are independent and their descriptors may move.

`arrow.importArray(allocator, &array, &schema)` copies borrowed primitive C Data buffers, including sliced and unaligned input. It does not consume the producer's release responsibility. The caller guarantees readable pointers and extents for the duration of the call. Metadata validation cannot prove arbitrary pointer safety. Signed/unsigned integer imports preserve physical bits; binary/string imports preserve bytes. Logical annotations are not stored in `Batch` and exports use physical signed numeric or binary schemas.

`arrow.exportStream` returns primitive array batches for one nonrepeated leaf. The reader must outlive the stream. Returned arrays and schemas own independent storage and remain valid after stream or reader destruction. They copy selected page slices because the cursor reuses its storage. The allocator must outlive all returned objects. Calls on one stream must be serialized. A successful end returns an array with null `release`; it is distinct from an empty array. Consumer-retained arrays are outside the cursor's memory budget.

These primitive interchange functions do not reinterpret logical annotations or reconstruct nesting. IPC and dictionary-preserving Arrow output remain unsupported.

`readRowGroup(allocator, &reader, group)` returns an `arrow.Export` whose root is a struct array with aligned fields. It reconstructs standard structs, three-level lists, and maps, including null parents, empty containers, and nullable elements. It maps signed/unsigned integers, UTF-8, dates, times, timestamps, Decimal128, FLOAT16, and INT96 timestamps to Arrow layouts. INT96 values must fit nanoseconds in `i64`; decimal precision must fit Decimal128. Unsupported annotations and legacy list shapes fail explicitly. Timestamp timezone names and arbitrary Arrow schema metadata are not restored; UTC-adjusted timestamps use `UTC`.

`readRowGroupColumns(allocator, &reader, group, indices)` selects distinct top-level fields in the requested order and decodes only their physical leaves. An empty selection returns the row count with no fields. Schema annotations are validated before projection, including annotations on excluded fields.

Record arrays and schemas own independent storage. Their allocator and its state must outlive every returned descriptor. They survive reader destruction and can be released in either order. A detached child remains alive if its original descriptor's release callback is cleared when it is moved. Calls that release descriptors sharing storage must be serialized. `readRowGroup` materializes the row group's physical leaves and reconstructed arrays; it is not an incremental or fixed-memory record-batch API. Its allocator accounts for reconstruction allocations, but the reader's decode budget does not cap the returned record tree.

## Writing

`writer.Writer.init(allocator, sink, fields, options)` borrows a `*std.Io.Writer` and an immutable field list. It writes the leading magic. Primitive physical types, nullable values, fixed-width binary, and optional UTF-8 annotations are accepted. Nested and logical schemas use `initSchema` and `appendLeaf`, described below.

For ordered columns:

1. Call `beginRowGroup(rows)` with a positive row count.
1. Call `appendColumn(view)` as many times as needed for the current column.
1. Call `endColumn()` after exactly that many rows. Repeat in schema order.
1. Call `finish()` after all groups. This writes the footer and flushes the sink.

`writeBatch` is a convenience that writes one row group from aligned column views. Empty batches add no group. Finishing without groups produces an empty schema-valid file.

Appends borrow input only during the call and emit PLAIN V1 pages. By default they emit pages immediately. Row and byte limits split larger appends; smaller appends can produce smaller pages. `coalesce_pages = true` copies small appends into one bounded pending page before encoding, reducing compressor resets at the cost of that extra buffer and copy. No full row-group value buffer is required. Defaults are 8192 rows and 1 MiB of uncompressed payload per page. Footer metadata grows with row groups and is capped separately. The footer limit also bounds a conservative serialization reservation. Gzip uses the Zig standard library's level-1 compressor with reusable scratch; uncompressed output is the default. Both can include page checksums.

Validation before emission can leave a writer usable. Errors once encoding/emission starts leave it failed. `finish` rejects incomplete groups and cannot be repeated. `deinit` frees resources and never performs fallible finalization. The caller owns destination cleanup and durability policy; flushing is not an fsync guarantee.

`writer.Writer.initSchema(allocator, sink, schema_nodes, options)` borrows a flattened Parquet schema and derives its leaf paths. Use `appendLeaf(&batch)` for each ordered leaf and `endColumn()` after the declared root row count. Batches must contain complete root records in spaced layout with the schema's definition/repetition levels. Pages can split repeated records; `max_page_rows` bounds level entries on this path. This path preserves nested schemas and the supported logical annotations, emits PLAIN V1 pages, and does not coalesce appends. It does not buffer interleaved record batches into row groups or write statistics/indexes. Input batches and the borrowed schema must satisfy their documented shapes.

For small aligned primitive batches, use `writer.BufferedWriter.init(allocator, sink, fields, options)`, call `append(column_views)` repeatedly, then `finish()`. Appends copy the selected rows, so input can be reused immediately. Each view must describe the same logical rows; equal lengths are checked, while callers supply the matching row positions. Nested and dense batches are rejected. The immutable fields, names, and sink remain borrowed until `deinit()`. The wrapper owns its inner writer and buffers; keep stored options unchanged and operate through the wrapper's methods.

`BufferedOptions` defaults to 65,536 rows and 64 MiB of conservative logical storage per group. The byte charge includes fixed values, variable payloads and offsets, and one validity byte per cell. Fixed buffers are reserved on the first nonempty append; capacities remain allocated for reuse. The limit excludes growth slack, allocator overhead, metadata, encoder buffers, and RSS. Appends can cross group boundaries, and several appends can form one group. `flush()` emits a partial group without finalizing the file. `finish()` emits the remaining group and footer; `deinit()` only frees storage. Shape, required-null, and UTF-8 rejection preserve buffered rows. Allocation, oversized-row, or emission errors leave the writer failed. Page and footer limits still apply when the group is emitted. `BufferedError` includes `GroupTooLarge` for a row that cannot fit the group-byte limit.

