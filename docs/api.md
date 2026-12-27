# zparq API reference

Every public name of zparq, with what each call borrows, owns, and returns. Names that are not listed here are internal, even if they are `pub`. Each section links to the page of the [wiki](https://github.com/eneskemalergin/zparq/wiki) that explains it with examples.

- **Borrows** means that the argument must stay valid for as long as stated.
- **Owns** means that you have to free or release the result.
- **Threads:** no object may be used from two threads at the same time. Separate `Reader`s on the same file are independent, as long as their allocator is thread-safe.

## Opening

```zig
openBuffer(gpa, bytes: []const u8, options: ReaderOptions) OpenError!Reader
openFile(gpa, io: std.Io, file: std.Io.File, options: ReaderOptions) FileOpenError!Reader
openFileRegion(gpa, io: std.Io, file: std.Io.File, offset: u64, size: u64, options: ReaderOptions) FileOpenError!Reader
```

- **Borrows** `bytes`, or the open `file`, until `Reader.deinit`.
- **Owns** the parsed footer, allocated from `gpa`, which must outlive the reader.
- `openFileRegion` opens a Parquet file that is part of another file, such as an uncompressed member of a ZIP archive.
- **Fails with** `InvalidMagic`, `Truncated`, `Encrypted`, and the metadata errors of [Errors](https://github.com/eneskemalergin/zparq/wiki/Errors).

See [Inside a Parquet file](https://github.com/eneskemalergin/zparq/wiki/Inside-a-Parquet-File).

## Reader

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
- `readColumnInto` reuses the memory of `batch`, which must come from `allocator`. After an error, the batch can contain partial data.
- `fieldIndex` finds a top-level field by name, and `findColumn` a leaf by path, such as `point.x`. Both return null if the file has no such column.
- To read a page index yourself, pass the `offset_index` or `column_index` of a chunk to `indexBytes`, and the bytes to the matching parse function. The bounds of a `ColumnIndex` point into those bytes. Use an arena for `parseColumnIndex`.
- `Reader.metadata` is the parsed footer ([Metadata](#metadata)).
- **Fails with** `RowGroupOutOfRange`, `ColumnOutOfRange`, `InvalidMetadata`, `ChunkTooLarge`, and the page errors of [Errors](https://github.com/eneskemalergin/zparq/wiki/Errors).

See [Reading columns](https://github.com/eneskemalergin/zparq/wiki/Reading-Columns).

## Metadata

`Reader.metadata` is a `metadata.FileMetaData`. Its types are in the namespace `metadata`, except `PhysicalType`, `LogicalType`, `ConvertedType`, `Repetition`, `Encoding`, and `Codec`, which are in `zparq` itself. All strings in it are valid until `Reader.deinit`.

- `num_rows` is the sum over the row groups.
- `schema` lists all `SchemaNode`s depth first, starting with the root. A node without a `physical_type` is a group (`isGroup()`) with `num_children` children.
- `columns` has a `Column` for each leaf: its index in `schema` (`node`), its `path`, and its maximum levels. `list_definition_levels` has the definition level of each list around it, outermost first. An entry with at least `element_definition_level` has a value slot.
- `row_groups` has a `RowGroup` for each row group, with a `ColumnMetaData` for each leaf in `columns`. Offsets are relative to the start of the file. `encodings.has(encoding)` tells you if a column chunk uses an encoding.
- Opening a file does not fail because of a single column chunk that cannot be read. Reading that chunk does. The fields `file_path`, `encrypted`, `has_metadata`, and `path_mismatch` tell you in advance.
- `Statistics` has null for everything that the file does not state. Do not rely on `min_deprecated` and `max_deprecated` for strings and unsigned numbers, because old writers compared them as signed bytes.
- `LogicalType` is a union, with the payload types `Decimal`, `Time`, `Integer`, and `Geography`. `.unknown` marks a column with only nulls. `.unrecognized` has the id of an annotation that zparq does not know.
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
- `len` is the number of level entries, and `layout` is `.spaced` or `.dense`. `physical_type`, `type_length`, and the two `max_..._level` fields describe the column. Read the values through the methods. The other fields matter only if you fill a chunk for a writer.
- `nullCount` counts all entries without a value, including empty and null lists.
- In `validity` and `booleanBitmap`, slot 0 is the lowest bit of the first byte. `validity` is null if there are no nulls.
- `definitionLevels` is null for a flat top-level column, and `repetitionLevels` for every column outside of lists.
- Returned slices are valid until the batch changes or is freed.
- `listView` allocates a `ListView`, which you free with `deinit(allocator)`. It has `len()` rows, `isNull(row)`, and `slots(row)`, the range of value slots of a row.

To fill a chunk for a writer, use the layout `.spaced`. For a flat column of `n` rows:

- Set `len`, `value_count`, and `row_count` to `n`, and `physical_type` and `type_length` to those of the field.
- Put the values into `value_bytes`, one after the other, with any value in the place of a null. A BOOLEAN takes one bit per row. For a BYTE_ARRAY, put the data into `bytes` and `n + 1` offsets into `offsets`.
- If there are nulls, count them in `null_slots` and `null_entries`, and set bit `i` of `validity_bits` for every row `i` that has a value.

For `appendLeaf`, also copy the three `..._level` fields from the `metadata.Column`. A nested column needs `def_levels` and `rep_levels` for its `len` entries. `value_count` is then the number of slots, and `row_count` the number of rows. A chunk whose counts do not match its buffers fails with `InvalidBatch`.

## Cursors and views

```zig
ColumnCursor.init(reader: *const Reader, row_group, column, options: ColumnCursorOptions) CursorError!ColumnCursor
cursor.next() CursorError!?ColumnView
cursor.rewind() void
cursor.select(row_group, column) CursorError!void
cursor.deinit() void
ColumnView.copy(view, allocator) error{OutOfMemory, UnsupportedPhysicalType}!ColumnChunk
```

- **Borrows** the reader, which must not move in memory while the cursor exists. A `ColumnView` is valid until the next call.
- A view has `len` rows and the methods `isNull`, `values`, `boolean`, `byteArray`, `nullCount`, and `countTrue`. Row indices must be below `len`, which is checked only in Debug and ReleaseSafe builds. For a field read as a dictionary, it also has `indices()` and `dictionary()`.
- **Owns** the chunk from `copy`, which does not depend on the cursor.
- **Fails with** `CursorFailed` after an error, until `rewind`, `select`, or `deinit`.

See [Reading columns](https://github.com/eneskemalergin/zparq/wiki/Reading-Columns).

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

Options (`RecordBatchReaderOptions`):

- `fields` selects top-level fields by index, and `columns` leaf columns instead. An empty list selects everything.
- `row_groups` selects row groups, and `rows` ranges of rows instead. A `RowRange` is `{ group, start, end }`, without the row `end`.
- `gather` fills a batch from several ranges.
- `filter` is a list of terms, explained below.
- `dictionary_fields` and `view_fields` list flat byte-array fields to return as Arrow dictionaries or views. `large_offsets` uses 64-bit offsets for all other strings and lists.
- `max_rows` and `max_output_bytes` limit the size of a batch.

Behavior:

- `selectRows` moves the stream to other ranges and keeps its buffers. It also makes a stream usable again after an error. `batchRange` returns the rows of the last batch.
- **Copies** the options. Only the byte literals of `filter` must outlive the stream.
- The batch from `next` is valid until the next call, `rewind`, or `deinit`.
- **Owns** the arrays from `nextArray` and `nextArrow`, which stay valid after the stream is gone.
- **Fails with** `InvalidOptions` for a zero `max_rows` or `max_output_bytes`, for `rows` together with `row_groups`, for `fields` together with `columns`, and at `init` with `ColumnOutOfRange`, `RowGroupOutOfRange`, `RowOutOfRange`, `InvalidPredicate`, `UnsupportedPredicate`, `DictionaryUnsupported`, or `ViewUnsupported`.

Filter terms, passed in `RecordBatchReaderOptions.filter`:

```zig
predicate.Term{ .field = top_level_index, .op = .{ .eq = literal } }
predicate.Term{ .field = top_level_index, .op = .{ .between = .{ .lo = lo, .hi = hi } } }
predicate.Term{ .column = leaf_index, .op = .is_null }
```

- Set exactly one of `.field`, a flat top-level field (`Reader.fieldIndex`), and `.column`, a leaf that can be inside structs (`Reader.findColumn`).
- `Op` also has `lt`, `le`, `gt`, and `ge`, each with a `Literal`. `between` takes a `Range` of two. A `Literal` is `signed` (`i64`), `unsigned` (`u64`), `float` (`f64`), or `bytes` (`[]const u8`).
- A term's errors are `predicate.Error`: `InvalidPredicate` and `UnsupportedPredicate`.

See [Record batches](https://github.com/eneskemalergin/zparq/wiki/Record-Batches), [Rows by range](https://github.com/eneskemalergin/zparq/wiki/Rows-by-Range), and [Filters and pruning](https://github.com/eneskemalergin/zparq/wiki/Filters-and-Pruning).

## Whole row groups

```zig
readRowGroup(allocator, reader: *Reader, group: usize) RecordBatchError!arrow.Export
readRowGroupFields(allocator, reader: *Reader, group: usize, fields: []const usize) RecordBatchError!arrow.Export
```

- **Owns** the export; `deinit()` frees it.
- An empty list of `fields` returns a struct array with the right length and no children.

## Writers

The writers are in the namespace `writer`. The allocator must outlive the writer.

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
- A `Field` has a `name`, a `physical_type`, a `type_length` for FIXED_LEN_BYTE_ARRAY, `nullable` (default `true`), and `utf8` (default `false`), which marks and checks strings.
- After `beginRowGroup(rows)`, append exactly that many rows to each column, in the order of the schema, and call `endColumn` after each.
- `writeBatch` with no rows writes no row group.
- `setKeyValue` **copies** a pair into the footer and replaces an earlier value of the same key. Both strings must be UTF-8. `BufferedWriter`, `RecordWriter`, and `TableWriter` have it too.
- `WriterOptions`, apart from the [sizes](#sizes):
  - `compression` is a `Codec`, default `.zstd`. `compression_level` is `?i32`: a Zstd level or a Brotli quality, or null for the codec's default, 3 and 4.
  - `page_version` is a `PageVersion`, `.v1` (default) or `.v2`.
  - `dictionary` is a `DictionaryPolicy`: `.auto` (default), `.all`, `.byte_arrays`, or `.off`. `.auto` uses a dictionary only where it makes the column chunk smaller. `encodings` is an `Encodings`, with the encoding of the other pages for each kind of value: `integer` (`IntegerEncoding`), `byte_array` (`ByteArrayEncoding`), `float` (`FloatEncoding`), `fixed_len_byte_array` (`FixedLenEncoding`), and `boolean` (`BooleanEncoding`), each `.plain` by default.
  - `.auto` for a kind gives each column chunk the encoding that makes it smallest, and `.encodings = .auto` does so for every kind.
  - `checksums`, `statistics`, and `page_index` are on, and `coalesce_pages`, which lets small appends share pages, is off.
  - `truncate_bounds` is `?usize`, default null: the length that `BYTE_ARRAY` bounds are cut to, in a text between two characters.
- `WriterOptions.columns` lists `ColumnOptions`, `{ path, encoding, dictionary, compression, compression_level }`, which replace the settings of the file for one leaf column.
- `init` fails with `InvalidSchema` for fields or a schema that cannot be written, and with `InvalidOptions` for an option out of its range, a path that names no leaf, and an encoding or a level that its leaf's type or its codec does not have. A codec that is not written fails with `UnsupportedCompression`.
- `WriterOptions.sorting_columns` lists `metadata.SortingColumn`, `{ column, descending, nulls_first }`. It declares the order of your rows. The writer does not check it.
- `appendColumn` and `appendLeaf` check their input first, so the writer stays usable if it is invalid.
- `finish` fails if a row group is incomplete. It flushes the sink, but does not call `fsync`.

```zig
writer.BufferedWriter.init(allocator, sink: *std.Io.Writer, fields: []const Field, options: BufferedWriterOptions) BufferedWriteError!BufferedWriter
buffered.writeBatch(views: []const ColumnView) BufferedWriteError!void
buffered.flush() BufferedWriteError!void
buffered.finish() BufferedWriteError!void
buffered.deinit() void
```

- **Borrows** its input only during the call. The views must have equal lengths, and must be flat and `.spaced`.
- **Borrows** the sink and the fields until `deinit`.

```zig
writer.RecordWriter.init(allocator, sink: *std.Io.Writer, schema: *const arrow.Schema, options: RecordWriterOptions) RecordWriteError!RecordWriter
rw.writeArray(array: *const arrow.Array) RecordWriteError!void
rw.writeStream(stream: *arrow.Stream) RecordWriteError!void
rw.flush() / rw.finish() / rw.deinit()
```

- **Copies** the schema, so you can release it after `init`. **Borrows** an array only during `writeArray`. You also have to release the stream that you pass to `writeStream`.
- **Fails with** `UnsupportedType` at `init` for an Arrow type it does not write, and `InvalidArray` for a null in a required child.

See [Writing files](https://github.com/eneskemalergin/zparq/wiki/Writing-Files), [Codecs and encodings](https://github.com/eneskemalergin/zparq/wiki/Codecs-and-Encodings), and [Metadata and statistics](https://github.com/eneskemalergin/zparq/wiki/Metadata-and-Statistics).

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
  - `types.Binary`, whose `.bytes` are not text, or `[N]u8`, which is a FIXED_LEN_BYTE_ARRAY of `N` bytes, such as a UUID or a hash;
  - a struct with fields, which is a group of columns, or a slice `[]const T`, which is a list. Both may hold any of these types, to any depth. `types.ByteList` is the list of `u8`, since `[]const u8` is text;
  - `?T` of any of these, which may be null. Any other column is declared as one without nulls.
- Any other type is a compile error that names it. So are packed structs and structs that contain themselves.
- `Columns(Row)` is a struct with a slice for each field of `Row`, such as the items of a `std.MultiArrayList`.

`TableWriter` writes the same file as a `RecordWriter` with the same rows.

- **Borrows** its input only during the call, including strings and lists. `append` copies the row into a small buffer. `appendSlice` and `appendColumns` read your memory directly, but `appendSlice` also copies if it gets only a few rows.
- **Fails with** `RowCountMismatch` if the slices of `appendColumns` have different lengths, which leaves the writer usable, and with `InvalidBatch` for a string that is not UTF-8. The writer is unusable after any other error.

`TableReader` reads the columns that `Row` names, in any order, and no others.

- A column fits a field of its own type, and a wider one: an integer with a larger range, or `f64` for `f32`. Dates and times fit the integers that they are stored as, in the unit of the file, which `metadata.SchemaNode.logical_type` names. BYTE_ARRAY columns fit `[]const u8`, `types.Binary`, and enums, with or without a text annotation. A map is a list of structs with the fields `key` and `value`. A column without a type, which holds nulls alone, fits every optional field.
- A field with a default value may have no column, and then has that value in every row.
- `next` returns up to 256 rows, and `nextColumns` the same rows as one slice per field. Both are valid until the next call. `readAll` **copies** all remaining rows, with their strings and lists, into `arena`.
- `TableReaderOptions` has the options `rows`, `row_groups`, `filter`, `max_rows`, and `max_output_bytes` of `RecordBatchReaderOptions`. If you set `misfit`, it receives the name of the field that caused an error.
- **Fails with** `NoSuchColumn` or `TypeMismatch` at `init`. Later calls fail with `UnexpectedNull` for a null in a field that is not optional, and with `UnknownName` for a string that is not a name of the enum.

See [Tables of structs](https://github.com/eneskemalergin/zparq/wiki/Tables-of-Structs).

## Arrow

```zig
arrow.exportBatch(allocator, batch: *ColumnChunk, name: []const u8) arrow.Error!arrow.Export
arrow.importArray(allocator, array: *const arrow.Array, schema: *const arrow.Schema) arrow.Error!ColumnChunk
arrow.exportRecordStream(records: RecordBatchReader) error{OutOfMemory}!arrow.Stream
```

- `exportBatch` takes over the buffers of the batch, which is empty afterwards. If the call fails, the batch is unchanged. A dense batch fails with `DenseLayout`.
- `importArray` **copies** an array without children. You still have to release the array. Nested and dictionary arrays fail with `UnsupportedNesting`.
- `exportRecordStream` takes over the `RecordBatchReader`. If the call fails, you still have to `deinit` it.
- Exported arrays and schemas release independently, in any order.

See [Arrow exchange](https://github.com/eneskemalergin/zparq/wiki/Arrow-Exchange).

## Arrow IPC

```zig
ipc.StreamWriter.init(allocator, sink: *std.Io.Writer, schema: *const arrow.Schema, options: ipc.WriterOptions) ipc.WriteError!StreamWriter
ipc.FileWriter.init(allocator, sink: *std.Io.Writer, schema: *const arrow.Schema, options: ipc.WriterOptions) ipc.WriteError!FileWriter
ipc_writer.writeArray(array: *const arrow.Array) ipc.WriteError!void
ipc_writer.writeStream(stream: *arrow.Stream) ipc.WriteError!void
ipc_writer.finish() ipc.WriteError!void
ipc_writer.deinit() void
ipc.StreamReader.init(allocator, source: *std.Io.Reader) ipc.ReadError!StreamReader
ipc.FileReader.openBuffer(gpa, bytes: []const u8) ipc.ReadError!FileReader
ipc_reader.arrowSchema() ipc.ReadError!arrow.Schema
ipc_reader.nextArray() ipc.ReadError!?arrow.Array
ipc.exportStream(reader: StreamReader) error{OutOfMemory}!arrow.Stream
ipc.exportFileStream(file: FileReader) error{OutOfMemory}!arrow.Stream
```

`ipc_writer` is an `ipc.StreamWriter` or an `ipc.FileWriter`; `ipc_reader` is an `ipc.StreamReader` or an `ipc.FileReader`.

- Writers **borrow** the sink until `deinit`, and an array only during `writeArray`. A struct array with nulls of its own fails with `InvalidArray`.
- `finish` writes the end of the stream or file and flushes. A `FileWriter` fails with `DictionaryReplacement` if a field gets a second, different dictionary.
- `ipc.WriterOptions.compression` is `?BodyCodec`, default `null`: `.zstd` compresses each buffer at level 1, `.lz4_frame` as one LZ4 frame.
- Readers **borrow** their source until `deinit`. After an error, every later call of a reader or writer fails with `InvalidState`.

See [Arrow IPC](https://github.com/eneskemalergin/zparq/wiki/Arrow-IPC).

## Sizes

These options set the size of batches, pages, and row groups. They never reject data: a single row or value that is larger gets its own.

| Option                      |   Default | Limits           |
| --------------------------- | --------: | ---------------- |
| `max_rows`                  |    65,536 | batch            |
| `max_output_bytes`          |     8 MiB | batch            |
| `max_page_rows`             |     8,192 | page             |
| `max_page_bytes`            |     1 MiB | page             |
| `max_dictionary_page_bytes` |     1 MiB | dictionary       |
| `max_group_rows`            | 1,048,576 | row group        |
| `max_group_bytes`           |    64 MiB | row group        |

- The first two are options of cursors, record batches, and table readers, the next three of `WriterOptions`, and the last two of all writers but `Writer`. The default `max_group_rows` of a `BufferedWriter` is 65,536.
- `WriterOptions.max_bound_bytes`, 4,096 by default, is the longest minimum or maximum that the statistics keep.
- `ReaderOptions` has `verify_checksums` (default `true`) and `max_nesting` (default 64), the number of nested levels above which a schema fails with `SchemaTooDeep`.
- To limit memory, pass an allocator with a limit.
- With `dictionary_fields`, `max_rows` can be at most 2^31 - 1, because the indices have 32 bits.
- `max_page_rows`, `max_page_bytes`, and `max_dictionary_page_bytes` must be between 1 and 2^31 - 1. `init` fails with `InvalidOptions` otherwise.
- `BufferedWriterOptions` and `RecordWriterOptions` have the `WriterOptions` in the field `writer`.

See [Memory and limits](https://github.com/eneskemalergin/zparq/wiki/Memory-and-Limits).
