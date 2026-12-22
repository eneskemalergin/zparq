# zparq API reference

The public surface of [`src/root.zig`](../src/root.zig): signatures, what each call borrows, owns, and frees, and the limits and errors it returns. Each section links to the wiki page that explains it. Names not listed here are not API.

## Opening

```zig
openBuffer(gpa, bytes: []const u8, options: ReaderOptions) OpenError!Reader
openFile(gpa, io: std.Io, file: std.Io.File, options: ReaderOptions) FileOpenError!Reader
openFileRegion(gpa, io: std.Io, file: std.Io.File, offset: u64, size: u64, options: ReaderOptions) FileOpenError!Reader
```

- **Borrows** `bytes`, or the open `file`, until `Reader.deinit`.
- **Owns** the parsed footer, allocated from `gpa`, which must outlive the reader.
- `openFileRegion` opens a Parquet file that lies in `file` from `offset` on, such as a member that a ZIP archive stores uncompressed.
- **Fails with** `InvalidMagic`, `Truncated`, `Encrypted`, `FooterTooLarge`, and the metadata errors of [Errors](../wiki/Errors.md).

See [Inside a Parquet file](../wiki/Inside-a-Parquet-File.md).

## Reader

Return types that `root.zig` does not export, such as `ChunkSpan` and `ListView`, can be used through the calls that return them, but not named.

```zig
Reader.readColumn(reader: *Reader, allocator, row_group: usize, column: usize, options: ReadColumnOptions) ReadError!ColumnChunk
Reader.readColumnInto(reader: *Reader, allocator, row_group, column, options, batch: *ColumnChunk) ReadError!void
Reader.chunkSpan(reader: *const Reader, row_group, column) ReadError!ChunkSpan
Reader.indexBytes(reader: *const Reader, buffer: *std.ArrayList(u8), location) ReadError![]const u8
Reader.fieldIndex(reader: *const Reader, name: []const u8) ?usize
Reader.findColumn(reader: *const Reader, dotted_path: []const u8) ?usize
metadata.parseOffsetIndex(allocator, bytes: []const u8) metadata.Error![]PageLocation
metadata.parseColumnIndex(allocator, bytes: []const u8) metadata.Error!ColumnIndex
```

- **Owns** the `ColumnChunk` from `readColumn`; free it with `deinit(allocator)`.
- **Reuses** the batch given to `readColumnInto`. `allocator` must own it. After a failure the batch may hold partial data.
- **Returns** `indexBytes` in `buffer`, which the next call reuses. A chunk's `offset_index` and `column_index` say where they lie, each an `IndexLocation` or null. `parseOffsetIndex` gives the place and the first row of each page, and `parseColumnIndex` their bounds, which borrow from the bytes. Give the second an arena.
- `fieldIndex` finds a top-level field by its name, and `findColumn` a leaf by its path, such as `point.x`. Both give null for a name that the file does not have.
- `Reader.metadata` is the parsed footer ([Metadata](#metadata)).
- **Fails with** `RowGroupOutOfRange`, `ColumnOutOfRange`, `InvalidMetadata`, `ChunkTooLarge`, `IndexTooLarge`, and the page errors of [Errors](../wiki/Errors.md).

See [Reading columns](../wiki/Reading-Columns.md).

## Metadata

`Reader.metadata` is a `metadata.FileMetaData`. The types it is made of are in `metadata` too, except `PhysicalType`, `LogicalType`, `ConvertedType`, `Repetition`, `Encoding`, and `Codec`, which are at the top of the module. All text and bytes in it are valid until `Reader.deinit`.

- `num_rows` sums the rows of the row groups. The footer's own count is not used.
- `schema` lists the `SchemaNode`s depth first, from the root group on: a node, and then its `num_children` children, each with what is below it. One without a `physical_type` is a group (`isGroup()`).
- `columns` has a `Column` for each leaf. `node` is its place in `schema`, and `path` the names from below the root. `list_definition_levels` has the definition level of each repeated node on the path, outermost first. The last of them, or 0, is `element_definition_level`: an entry of at least this level has a value slot.
- `row_groups` has a `RowGroup` for each group, and its `columns` a `ColumnMetaData` for each leaf. Offsets count from the start of the file. `encodings.has(encoding)` tells whether the chunk names an encoding.
- A chunk that cannot be read fails when it is read, not at the open: one in another file (`file_path`), an `encrypted` one, one that the footer says nothing about (`has_metadata` is false), and one that names another leaf (`path_mismatch`).
- `Statistics` has null for what the file does not state. Old writers compared the bytes of `min_deprecated` and `max_deprecated` as signed numbers.
- A `LogicalType` is made of `Decimal`, `Time` with its `TimeUnit`, `Integer`, and `Geography`. `.unknown` is the format's type for a column of nulls only, and `.unrecognized` has the id of an annotation that this version does not know.
- A `PageLocation` has the `offset` of a page's header, the `compressed_size` of header and page together, and the `first_row` in its row group. The lists of a `ColumnIndex` have an entry for each page.

## Column chunks

```zig
batch.rowCount() usize
batch.valueCount() usize
batch.nullCount() usize
batch.isNull(i: usize) bool
batch.validity() ?[]const u8
batch.values(comptime T: type) error{TypeMismatch}![]align(1) const T
batch.valueBytes() []const u8
batch.boolean(i: usize) bool
batch.booleanBitmap() []const u8
batch.countTrue() usize
batch.byteArray(i: usize) []const u8
batch.byteArrayOffsets() []const u32
batch.byteArrayData() []const u8
batch.definitionLevels() ?[]const u16
batch.repetitionLevels() ?[]const u16
batch.listView(allocator) error{NotRepeated, UnsupportedNesting, OutOfMemory}!ListView
batch.deinit(allocator) void
```

- **Owns** its buffers. `deinit(allocator)` frees them.
- `len` is the number of level entries, `layout` a `Layout`, `.spaced` or `.dense`, and `physical_type`, `type_length`, and the two `max_..._level` fields describe the column. `nullCount` counts the entries without a value, as the format does. The fields after `len` are how the batch stores its values. A caller sets them to fill a batch for a writer, and otherwise leaves them alone.
- `validity` and `booleanBitmap` have slot 0 in the lowest bit of the first byte. `validity` is null when no slot is null.
- `definitionLevels` is null for a leaf at the top that is not repeated, where `isNull` says the same, and `repetitionLevels` for every leaf that is not repeated.
- **Borrows** returned slices until the batch changes or is freed.
- A column cursor's batch may hold its fixed-width values in the page it read instead of its own buffer (`borrowed_values`). `values`, `byteArray`, and `valueBytes`, the slot bytes back to back, read either storage, and the writers and `copy` read through them.
- `listView` allocates a `ListView`, freed with `deinit(allocator)`. It has `len()` rows, `isNull(row)`, and `slots(row)`, the value slots of a row from `start` to `end`.

A chunk that you fill for a writer is `.spaced`. For a flat column of `n` rows:

- `len`, `value_count`, and `row_count` are `n`, and `physical_type` and `type_length` are those of the field.
- `value_bytes` holds the values back to back, with a slot for a null too, and a bit for each row of a BOOLEAN. A BYTE_ARRAY has `n + 1` ascending `offsets` into `bytes` instead.
- `null_slots` and `null_entries` count the null rows. If there are any, bit `i` of `validity_bits` is set when row `i` holds a value.
- A leaf for `appendLeaf` also has the three `..._level` fields of its `metadata.Column`. If it is nested, `def_levels` and `rep_levels` hold the levels of its `len` entries, `value_count` counts the slots, and `row_count` the root records.
- A chunk that does not hold what it counts fails with `InvalidBatch`.

## Cursors and views

```zig
ColumnCursor.init(reader: *const Reader, row_group, column, options: ColumnCursorOptions) CursorError!ColumnCursor
cursor.next() CursorError!?ColumnView
cursor.rewind() void
cursor.select(row_group, column) CursorError!void
cursor.deinit() void
ColumnView.copy(view, allocator) error{OutOfMemory, UnsupportedPhysicalType}!ColumnChunk
```

- **Borrows** the reader, which must not move while the cursor lives, and each `ColumnView` until the next call.
- A window of a PLAIN fixed-width page whose rows all hold a value reads them in place from the page, without a copy: from the source buffer when the page is stored uncompressed, otherwise from the cursor's own page buffer. They are valid for as long as the view.
- A view is `len` rows of a batch, with the methods `isNull`, `values`, `boolean`, `byteArray`, `nullCount`, and `countTrue`. In dictionary form it also has `indices()`, one for each row, and `dictionary()`, a `ColumnDictionary` of the entries that they name.
- **Owns** the chunk from `copy`, independent of the cursor.
- **Fails with** `CursorFailed` after an error, until `rewind`, `select`, or `deinit`.

See [Reading columns](../wiki/Reading-Columns.md).

## Record batches

```zig
RecordBatchReader.init(allocator, reader: *const Reader, options: RecordBatchReaderOptions) RecordBatchError!RecordBatchReader
stream.next() RecordBatchError!?*const RecordBatch
stream.nextArray() RecordBatchError!?arrow.Array
stream.nextArrow() RecordBatchError!?arrow.Export
stream.arrowSchema() RecordBatchError!arrow.Schema
stream.selectRows(rows: []const RowRange) RecordBatchError!void
stream.batchRange() RowRange
stream.rewind() void
stream.deinit() void
```

- `RowRange` is `{ group, start, end }`: the rows of one row group from `start` up to `end`, which is not included. `RecordBatchReaderOptions.rows` opens a stream over ranges, and `selectRows` moves it to others. It keeps the buffers, and it makes a failed stream usable again. `batchRange` gives the rows that the last batch holds. With `gather` set, a batch is filled from ranges that follow each other in a row group, and `batchRange` spans them.
- `RecordBatchReaderOptions.columns` lists leaf columns (`Reader.findColumn`) in place of `fields`. A struct or a list in the batch holds only the listed ones.
- `RecordBatchReaderOptions.dictionary_fields` and `.view_fields` list flat byte-array fields that come as Arrow dictionary or view arrays. `.large_offsets` gives the other byte arrays, and lists, 64-bit offsets.
- **Copies** the option slices and the ranges. The byte literals of `filter` must outlive the stream.
- **Borrows** the batch from `next` until the next call, `rewind`, or `deinit`.
- **Owns** the arrays from `nextArray` and `nextArrow`, which outlive the stream.
- **Fails with** `InvalidOptions` for a zero `max_rows`, `max_output_bytes`, or `max_header_bytes`, for `rows` together with `row_groups`, for `fields` together with `columns`, and at `init` with `ColumnOutOfRange`, `RowGroupOutOfRange`, `RowOutOfRange`, `InvalidPredicate`, `UnsupportedPredicate`, `DictionaryUnsupported`, or `ViewUnsupported`.

Filter terms, passed in `RecordBatchReaderOptions.filter`:

```zig
predicate.Term{ .field = top_level_index, .op = .{ .eq = literal } }
predicate.Term{ .field = top_level_index, .op = .{ .between = .{ .lo = lo, .hi = hi } } }
predicate.Term{ .column = leaf_index, .op = .is_null }
```

- `.field` is a flat top-level field (`Reader.fieldIndex`), and `.column` a leaf that may lie inside structs (`Reader.findColumn`). A term sets one of the two.

- `Op` also has `lt`, `le`, `gt`, and `ge`, each with a `Literal`. `between` takes a `Range` of two. A `Literal` is `signed` (`i64`), `unsigned` (`u64`), `float` (`f64`), or `bytes` (`[]const u8`).
- A term's errors are `predicate.Error`: `InvalidPredicate` and `UnsupportedPredicate`.

See [Record batches](../wiki/Record-Batches.md), [Rows by range](../wiki/Rows-by-Range.md), and [Filters and pruning](../wiki/Filters-and-Pruning.md).

## Whole row groups

```zig
readRowGroup(allocator, reader: *Reader, group: usize) RecordBatchError!arrow.Export
readRowGroupFields(allocator, reader: *Reader, group: usize, fields: []const usize) RecordBatchError!arrow.Export
```

- **Owns** the export; `deinit()` frees it.
- Reads under fixed budgets: 1 GiB for the output (`OutputTooLarge`) and for a stored page (`PageTooLarge`), and 2 GiB for the decode state (`DecodeTooLarge`). A larger group fails and returns no rows.
- `readRowGroupFields` fails with `InvalidOptions` for a field index listed twice. An empty selection returns the row count with no fields.

## Writers

The writer types are declared in the `writer` module of `root.zig`. Each writer keeps its allocator, which must outlive it.

```zig
writer.Writer.init(allocator, sink: *std.Io.Writer, fields: []const Field, options: WriterOptions) WriteError!Writer
writer.Writer.initSchema(allocator, sink: *std.Io.Writer, schema: []const metadata.SchemaNode, options: WriterOptions) WriteError!Writer
writer.beginRowGroup(rows: u64) WriteError!void
writer.appendColumn(view: ColumnView) WriteError!void
writer.appendLeaf(batch: *const ColumnChunk) WriteError!void
writer.endColumn() WriteError!void
writer.writeBatch(columns: []const ColumnView) WriteError!void
writer.setKeyValue(key: []const u8, value: ?[]const u8) WriteError!void
writer.finish() WriteError!void
writer.deinit() void
```

- **Borrows** the sink, the field list, and `sorting_columns` until `deinit`. An append borrows its input only during the call.
- `beginRowGroup` takes a positive row count. `endColumn` follows exactly that many rows, for each column in schema order.
- `writeBatch` with no rows writes no row group.
- `setKeyValue` **copies** a pair into the footer's key-value metadata, replacing the value of a key set before. It fails with `InvalidOptions` for text that is not UTF-8. `BufferedWriter`, `RecordWriter`, and `TableWriter` have it too.
- `WriterOptions` sets the bytes of the file, beside its [limits](#limits):
  - `compression` is a `Codec`, default `.zstd`. `compression_level` is `?i32`: a Zstd level or a Brotli quality, or null for the codec's default, 3 and 4.
  - `page_version` is a `PageVersion`, `.v1` (default) or `.v2`.
  - `dictionary` is a `DictionaryPolicy`: `.auto` (default), `.all`, `.byte_arrays`, or `.off`. `.auto` covers the types of `.all`, and gives a column chunk a dictionary only as long as the chunk is smaller with it. `encodings` is an `Encodings`, with the encoding of the other pages for each kind of value: `integer` (`IntegerEncoding`), `byte_array` (`ByteArrayEncoding`), `float` (`FloatEncoding`), `fixed_len_byte_array` (`FixedLenEncoding`), and `boolean` (`BooleanEncoding`), each `.plain` by default.
  - `.auto` for a kind gives each column chunk the encoding that makes it smallest, and `.encodings = .auto` does so for every kind.
  - `checksums`, `statistics`, and `page_index` are on, and `coalesce_pages`, which lets small appends share pages, is off.
  - `truncate_bounds` is `?usize`, default null: the length that `BYTE_ARRAY` bounds are cut to, in a text between two characters.
- `WriterOptions.columns` lists `ColumnOptions`, `{ path, encoding, dictionary, compression, compression_level }`, for leaves that are encoded or compressed in another way than the file's. A level that is null is the default of the codec named beside it, or the file's level if none is.
- `init` fails with `InvalidSchema` for fields or a schema that cannot be written, and with `InvalidOptions` for an option out of its range, a path that names no leaf, and an encoding or a level that its leaf's type or its codec does not have. A codec that is not written fails with `UnsupportedCompression`.
- `WriterOptions.sorting_columns` lists `metadata.SortingColumn`, `{ column, descending, nulls_first }`: the order the caller's rows have. It is written and not checked, and `metadata.RowGroup.sorting_columns` gives it back.
- `appendColumn` and `appendLeaf` check shape, nulls, row counts, and UTF-8 before writing, so a failed check leaves the writer usable.
- `finish` rejects an incomplete group and cannot be repeated. `deinit` never fails. Flushing is not an fsync.

```zig
writer.BufferedWriter.init(allocator, sink: *std.Io.Writer, fields: []const Field, options: BufferedWriterOptions) BufferedWriteError!BufferedWriter
buffered.writeBatch(views: []const ColumnView) BufferedWriteError!void
buffered.flush() BufferedWriteError!void
buffered.finish() BufferedWriteError!void
buffered.deinit() void
```

- **Borrows** its input only during the call, which encodes the rows into the open row group. Views must have equal lengths; nested and dense views are refused.
- **Borrows** the sink and the fields until `deinit`.

```zig
writer.RecordWriter.init(allocator, sink: *std.Io.Writer, schema: *const arrow.Schema, options: RecordWriterOptions) RecordWriteError!RecordWriter
rw.writeArray(array: *const arrow.Array) RecordWriteError!void
rw.writeStream(stream: *arrow.Stream) RecordWriteError!void
rw.flush() / rw.finish() / rw.deinit()
```

- **Copies** the schema, so the caller may release it after `init`. An array is borrowed only during `writeArray`, which encodes its rows into the open row group. `writeStream` leaves the stream to the caller.
- **Fails with** `UnsupportedType` at `init` for an Arrow type it does not write, and `InvalidArray` for a null in a required child.

See [Writing files](../wiki/Writing-Files.md), [Codecs and encodings](../wiki/Codecs-and-Encodings.md), and [Metadata and statistics](../wiki/Metadata-and-Statistics.md).

## Tables of structs

```zig
writer.TableWriter(Row).init(allocator, sink: *std.Io.Writer, options: RecordWriterOptions) RecordWriteError!TableWriter(Row)
table.append(row: Row) RecordWriteError!void
table.appendSlice(rows: []const Row) RecordWriteError!void
table.appendColumns(columns: Columns(Row)) RecordWriteError!void
table.flush() / table.finish() / table.deinit()

TableReader(Row).init(allocator, reader: *const Reader, options: TableReaderOptions) TableReadError!TableReader(Row)
table.next() TableReadError!?[]const Row
table.nextColumns() TableReadError!?Columns(Row)
table.readAll(arena: std.mem.Allocator) TableReadError![]Row
table.selectRows(rows: []const RowRange) TableReadError!void
table.rewind() / table.deinit()
```

- `Row` is a struct with a field for each column, which has the field's name. A field may be:
  - an integer of 8, 16, 32, or 64 bits, `f32`, `f64`, or `bool`;
  - `[]const u8`, which is text, or an `enum`, which is stored as the text of its name;
  - `Binary`, whose `.bytes` are not text, or `[N]u8`, which is a FIXED_LEN_BYTE_ARRAY of `N` bytes, such as a UUID or a hash;
  - a struct with fields, which is a group of columns, or a slice `[]const T`, which is a list. Both may hold any of these types, to any depth. `ByteList` is the list of `u8`, since `[]const u8` is text;
  - `?T` of any of these, which may be null. Any other column is declared as one without nulls.
- Any other type fails to compile, with a message that names it. So does a packed struct, whose fields share bytes, and a struct that holds itself.
- `Columns(Row)` is a struct with a slice for each field of `Row`, such as the items of a `std.MultiArrayList`.

`TableWriter` makes the file that a `RecordWriter` makes of the same rows, whichever way they come.

- **Borrows** what it is given during the call only, texts and lists included. `appendSlice` and `appendColumns` encode rows from the caller's memory. `append` copies its row into a buffer, which is encoded when it is full: 1,024 rows, or 256 KiB of them if that is less, and 128 KiB of texts and lists. `appendSlice` does the same with a few rows.
- **Fails with** `RowCountMismatch` for slices of different lengths, and then writes nothing, and with `InvalidBatch` for a text that is not UTF-8. After any error but the first the table takes no more rows.

`TableReader` reads the columns that `Row` names, in any order, and no others.

- A column fits a field of its own type, and a wider one: an integer with a larger range, or `f64` for `f32`. Dates and times fit the integers that they are stored as, in the unit of the file, which `metadata.SchemaNode.logical_type` names. BYTE_ARRAY columns fit `[]const u8`, `Binary`, and enums, with or without a text annotation. A map is a list of structs with the fields `key` and `value`. A column without a type, which holds nulls alone, fits every optional field.
- A field with a default value may have no column, and then has that value in every row.
- `next` gives up to 256 rows, and `nextColumns` the same rows as slices of their fields. **Borrows** what they return until the next call. `readAll` gives all rows that are left, and **copies** them with their texts and lists into the memory of `arena`.
- `TableReaderOptions` are the options of `RecordBatchReaderOptions` that choose rows and set limits. If `misfit` is set, it points to the text that gets the name of the field that an error is about.
- **Fails with** `NoSuchColumn` or `TypeMismatch` at `init`, and later with `UnexpectedNull` for a null in a field that is not optional, or `UnknownName` for a text that is no name of the enum.

See [Record batches](../wiki/Record-Batches.md#rows-of-a-struct) and [Writing files](../wiki/Writing-Files.md#rows-of-a-struct-tablewriter).

## Arrow

```zig
arrow.exportBatch(allocator, batch: *ColumnChunk, name: []const u8) arrow.Error!arrow.Export
arrow.importArray(allocator, array: *const arrow.Array, schema: *const arrow.Schema) arrow.Error!ColumnChunk
arrow.exportRecordStream(records: RecordBatchReader) error{OutOfMemory}!arrow.Stream
```

- `exportBatch` **takes** the batch's buffers and leaves the batch empty on success. A dense batch fails with `DenseLayout`. On failure the batch is unchanged.
- `importArray` **copies** a primitive array, borrowing the producer's buffers for the call without taking their release. Nested and dictionary arrays fail with `UnsupportedNesting`.
- `exportRecordStream` **takes** the `RecordBatchReader`. On error the caller keeps it and deinitializes it. Calls on one stream are serialized. The end of the stream is an array with a null `release`.
- Exported arrays and schemas release independently, in any order.

See [Arrow exchange](../wiki/Arrow-Exchange.md).

## Arrow IPC

```zig
ipc.StreamWriter.init(allocator, sink: *std.Io.Writer, schema: *const arrow.Schema, options: ipc.WriterOptions) ipc.WriteError!StreamWriter
ipc.FileWriter.init(allocator, sink: *std.Io.Writer, schema: *const arrow.Schema, options: ipc.WriterOptions) ipc.WriteError!FileWriter
ipc_writer.writeArray(array: *const arrow.Array) ipc.WriteError!void
ipc_writer.writeStream(stream: *arrow.Stream) ipc.WriteError!void
ipc_writer.finish() ipc.WriteError!void
ipc_writer.deinit() void
ipc.StreamReader.init(allocator, source: *std.Io.Reader, options: ipc.ReaderOptions) ipc.ReadError!StreamReader
ipc.FileReader.openBuffer(gpa, bytes: []const u8, options: ipc.ReaderOptions) ipc.ReadError!FileReader
ipc_reader.arrowSchema() ipc.ReadError!arrow.Schema
ipc_reader.nextArray() ipc.ReadError!?arrow.Array
ipc.exportStream(reader: StreamReader) error{OutOfMemory}!arrow.Stream
ipc.exportFileStream(file: FileReader) error{OutOfMemory}!arrow.Stream
```

`ipc_writer` is an `ipc.StreamWriter` or an `ipc.FileWriter`; `ipc_reader` is an `ipc.StreamReader` or an `ipc.FileReader`.

- Writers **borrow** the sink until `deinit`, and write the schema at `init`. `writeArray` borrows its array. A root struct with nulls fails with `InvalidArray`.
- `finish` writes the end marker (a file also its footer) and flushes. `deinit` only frees. A `FileWriter` fails with `DictionaryReplacement` for a second, different dictionary of one field.
- `ipc.WriterOptions.compression` is `?BodyCodec`, default `null`: `.zstd` compresses each buffer at level 1, `.lz4_frame` as one LZ4 frame.
- Readers **borrow** their source. Each message is checked before its arrays are returned. A failed reader or writer returns `InvalidState` from every later call.

See [Arrow IPC](../wiki/Arrow-IPC.md).

## Limits

A limit with an error fails the call. A limit marked `none` ends its batch, view, page, or group early instead. No limit bounds the process: allocator overhead, the stack, codec state, and RSS are outside all of them.

Reader (`ReaderOptions`), with `verify_checksums` (default `true`):

| Option                        | Default   | Error              |
| ----------------------------- | --------- | ------------------ |
| `max_footer_bytes`            | 64 MiB    | `FooterTooLarge`   |
| `limits.max_metadata_bytes`   | 256 MiB   | `MetadataTooLarge` |
| `limits.max_schema_elements`  | 1,000,000 | `MetadataTooLarge` |
| `limits.max_nesting`          | 64        | `SchemaTooDeep`    |
| `max_index_bytes`             | 64 MiB    | `IndexTooLarge`    |
| `max_uncompressed_page_bytes` | 64 MiB    | `PageTooLarge`     |
| `max_chunk_bytes`             | unlimited | `ChunkTooLarge`    |
| `max_header_bytes`            | 16 MiB    | `HeaderTooLarge`   |
| `max_decode_bytes`            | 1 GiB     | `DecodeTooLarge`   |

Cursor (`ColumnCursorOptions`) and record batches (`RecordBatchReaderOptions`):

| Option                  | Cursor | Batches   | Error            |
| ----------------------- | ------ | --------- | ---------------- |
| `max_rows`              | 65,536 | 65,536    | `none`           |
| `max_output_bytes`      | 8 MiB  | 8 MiB     | `OutputTooLarge` |
| `max_stored_page_bytes` | 64 MiB | 64 MiB    | `PageTooLarge`   |
| `max_header_bytes`      | 16 MiB | 16 MiB    | `HeaderTooLarge` |
| `max_decode_bytes`      | 64 MiB | see below | `DecodeTooLarge` |

Writers (`WriterOptions`, `BufferedWriterOptions`, `RecordWriterOptions`):

| Option                      | Default | Error            |
| --------------------------- | ------- | ---------------- |
| `max_page_rows`             | 8,192   | `none`           |
| `max_page_bytes`            | 1 MiB   | `PageTooLarge`   |
| `max_dictionary_page_bytes` | 1 MiB   | `none`           |
| `max_bound_bytes`           | 4,096   | `none`           |
| `max_row_groups`            | 65,536  | `FooterTooLarge` |
| `max_footer_bytes`          | 64 MiB  | `FooterTooLarge` |

- `BufferedWriterOptions`: `max_group_rows` 65,536, `max_group_bytes` 64 MiB.
- `RecordWriterOptions`: `max_group_rows` 1,048,576, `max_group_bytes` 64 MiB.
- A row or record that cannot fit `max_group_bytes` fails with `GroupTooLarge`.

IPC (`ipc.ReaderOptions`): `max_message_metadata_bytes` is 64 MiB and fails with `MetadataTooLarge`. `max_message_body_bytes` is 256 MiB and fails with `BodyTooLarge`.

- Record-batch limits apply to each selected leaf, and the default `max_decode_bytes` is 64 MiB plus 4 MiB per leaf.
- With `dictionary_fields` set, `max_rows` must be at most 2^31 - 1.
- A record of a repeated column that alone exceeds the page limits gets a page of its own, unless `page_index` is off and the pages are version 1.
- `max_page_rows` and `max_dictionary_page_bytes` must be between 1 and 2^31 - 1. `max_page_bytes` is at most 2^31 - 1, and at least 14 more than the size of a value of each column, or 18 for a byte array. `init` fails with `InvalidOptions` otherwise. A page ends at the uncompressed `max_page_bytes`, and a single value past it fails with `PageTooLarge`.
- `BufferedWriterOptions` and `RecordWriterOptions` hold the writer options under `.writer`.
- A whole-column read checks `max_decode_bytes` against the footer's count before it reads any page. From a file it also holds one stored page outside that budget, bounded by `max_uncompressed_page_bytes`.

See [Memory and limits](../wiki/Memory-and-Limits.md).

## Failures

- A cursor or stream that fails returns `CursorFailed` from every state-changing call, `arrowSchema()` included, until it is rewound or destroyed. A cursor can still be reselected.
- Rows returned before an error do not complete a column. A column is complete when `next()` returns `null`.
- A `Writer` that fails before a column's bytes are emitted stays usable, except that `writeBatch` fails it on any error after its row group begins. After emission starts, every later call returns `InvalidState`, and the file has no footer. `RecordWriter` fails on any error. `BufferedWriter` keeps its buffered rows after a rejected shape, a null in a required column, or invalid UTF-8.
- Arrays handed out before a failure stay valid. `OutOfMemory` and `std.Io` errors pass through unchanged.

See [Errors](../wiki/Errors.md) and [Writing files](../wiki/Writing-Files.md#writer-states-and-failures).

## Threads

- zparq starts no threads and runs in the caller's thread.
- Nothing is synchronized. Serialize calls on one reader, cursor, stream, or writer, and releases of arrays that share one stream's storage.

## Stability

Before 1.0, any release may change the API; [`CHANGELOG.md`](../CHANGELOG.md) lists each change. Within a release, the contracts above hold. A new version may change the bytes zparq writes, but never so that other readers stop reading the same values.

## Not supported

- Parquet modular encryption (`Encrypted`), external column chunks (`ExternalColumnChunk`), remote object stores, and query or compute features.
- Bloom filters: ignored on read, not written.
- Encodings and codecs outside [Coverage](../wiki/Coverage.md), such as dictionaries of BOOLEAN values (`UnsupportedEncoding`) and LZO (`UnsupportedCompression`). ALP is read and not written.
- Zstd frames that need a dictionary (`UnsupportedCompression`), and dictionaries of numeric, decimal, or fixed-length values (`DictionaryUnsupported`).
- Arrow types that fail with `UnsupportedType`: duration, interval, union, fixed-size list, run-end encoding, list view, and delta dictionaries. Null arrays fail with it in `RecordWriter` and in IPC.
- Content changed at the same length after open is not detected.
- Reading an IPC file from a path: `ipc.FileReader` reads one from memory.
