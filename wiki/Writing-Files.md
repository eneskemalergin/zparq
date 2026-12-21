# Writing files

Pick the writer by the shape of the data you hold. Each one writes standard Parquet, which PyArrow, DuckDB, and parquet-rs read back to the same values; zparq's validation suite checks that.

| Writer           | Takes               | Row group ends |
| ---------------- | ------------------- | -------------- |
| `Writer`         | column views        | at your call   |
| `BufferedWriter` | primitive batches   | at a row limit |
| `RecordWriter`   | Arrow struct arrays | at a row limit |
| `TableWriter`    | rows of a struct    | at a row limit |

All but `Writer` also end a group at a byte limit and on `flush()`. All four write to a `*std.Io.Writer` that they borrow until `deinit`, and each ends with a `finish()` that writes the footer.

```mermaid
flowchart LR
    V["column views<br/>(readColumnInto output)"] --> W["Writer<br/>beginRowGroup, appendColumn, endColumn"]
    P["primitive batches"] --> B["BufferedWriter<br/>cuts rows into groups"]
    A["Arrow struct arrays<br/>or an Arrow C stream"] --> R["RecordWriter<br/>derives the Parquet schema"]
    S["rows of a Zig struct"] --> T["TableWriter<br/>makes a column of each field"] --> R
    W --> F[("Parquet file")]
    B --> F
    R --> F
```

<p align="center"><sub><b>Figure 1.</b> The writers and what each takes. Each writes its row groups to the same file layout.</sub></p>

## A first file

The example program reads three columns of `flat_plain.parquet` and writes them to a file with Zstd pages in data page v2 format:

```zig
const fields = [_]zparq.writer.Field{
    .{ .name = "i32", .physical_type = .int32 },
    .{ .name = "i64", .physical_type = .int64 },
    .{ .name = "s", .physical_type = .byte_array, .utf8 = true },
};
```

Each column was read whole, with `readColumnInto`, and has a `ColumnView` over its batch. The writer takes the views of one row group at once:

```zig
var writer = try zparq.writer.Writer.init(gpa, &sink.interface, &fields, .{ .compression = .zstd, .page_version = .v2 });
defer writer.deinit();
try writer.writeBatch(&views);
try writer.finish();
```

PyArrow 25.0.1 reads the file back. `examples/read_copy.py` prints the footer's `created_by`, each column's codec, encodings, and statistics, and whether the values equal the source's:

```console
$ ./zig-out/bin/examples copy tests/data/flat_plain.parquet zig-out/copy.parquet
$ python3 examples/read_copy.py zig-out/copy.parquet tests/data/flat_plain.parquet
created_by: zparq version 0.3.0
i32 ZSTD PLAIN/RLE min -8 max 7 nulls 0
i64 ZSTD PLAIN/RLE min -9223372036854775808 max 4611686018427387904 nulls 2
s ZSTD PLAIN/RLE min  max été nulls 2
{'i32': [1, -2, 3, -4, 5, -6, 7, -8], 'i64': [10, None, -30, 40, None, 4611686018427387904, -9223372036854775808, 0], 's': ['a', None, '', 'hello', None, 'zz', 'été', 'xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx']}
same as the source columns: True
```

- `created_by` names the release that wrote the file. Apart from that standard field, the file holds no zparq-specific metadata.
- Every column is PLAIN, because no value in this small file repeats enough for a dictionary to pay ([Options](#options)). A column with one would name `RLE_DICTIONARY` as well. `RLE` is the encoding of the levels.
- The string column's minimum is the empty string and its maximum is `été`, not the run of `x`. Byte arrays compare as unsigned bytes, and `é` starts with the byte `0xC3`, above `x` (`0x78`).

## Rows of a struct: TableWriter

The shortest way to a file is a struct with a field for each column. This writes two rows with four columns, one of them a list:

```zig
const Reading = struct {
    time: i64,
    sensor: []const u8,
    temperature: ?f64,
    peaks: []const f32,
};

var table: zparq.writer.TableWriter(Reading) = try .init(gpa, &sink.interface, .{});
defer table.deinit();
try table.append(.{ .time = 1, .sensor = "north", .temperature = 20.5, .peaks = &.{ 1.5, 2.5 } });
try table.append(.{ .time = 2, .sensor = "south", .temperature = null, .peaks = &.{} });
try table.finish();
```

- An optional field may be null, `[]const u8` is text, an enum is stored as its name, and structs and slices nest to any depth. `docs/api.md` lists the types.
- A field gives its column its name. A name that Zig would not accept goes in `@"..."`, such as `@"protein group": []const u8`.
- A program can reuse the memory of a row as soon as the call returns.
- Rows that are in memory already are written faster as a slice, with `appendSlice(rows)`: it reads them where they lie, without a copy.
- A program that has its columns already hands them over with `appendColumns`, one slice for each field: `try table.appendColumns(.{ .time = times, .sensor = sensors, .temperature = temperatures, .peaks = peaks })`. This is the fastest way.
- The options are those of `RecordWriter`, and so is the file.
- Dates, timestamps, and decimals have no Zig type of their own here. A column that has to say what it means takes a `RecordWriter`.

## Column views: Writer

`Writer.init(allocator, sink, fields, options)` borrows the field list until `deinit`. Each `Field` has a name and a physical type. It can also set a `type_length` for FIXED_LEN_BYTE_ARRAY, a `nullable` flag (default `true`), and `utf8`, which requires valid UTF-8 bytes in a BYTE_ARRAY. `init` writes the leading `PAR1` at once.

- `writeBatch(views)` writes one row group from aligned views. An empty batch adds no group, and an empty file is still valid.
- For more control, call `beginRowGroup(rows)`, then `appendColumn(view)` for each column, then `endColumn()` after exactly `rows` rows. Appends borrow their input only during the call, and pages are written as they fill. A dictionary-encoded chunk holds its pages until its dictionary is final ([Options](#options)).
- Nested schemas and logical annotations use `initSchema` with a flattened Parquet schema, and `appendLeaf(&batch)` once per leaf. Batches hold complete root records, the rows of the table with everything nested in them, in [spaced layout](Reading-Columns#the-columnchunk): one value slot for each row or list element, null or not. `max_page_rows` bounds the level entries of a page, which [ends at a record](Metadata-and-Statistics#the-page-index). This path does not coalesce appends.

## Small batches: BufferedWriter

`BufferedWriter` adds small aligned batches to the open row group and encodes them during the call, so the caller can reuse its input at once. It ends a group when the group reaches its row or byte limit ([Memory and limits](Memory-and-Limits#writers)), or when `flush()` is called. A single row over the byte limit fails with `error.GroupTooLarge`.

Nested batches and those in dense layout, which leaves the nulls out, are refused, and the views must have equal lengths. `flush()` emits a partial group without finalizing the file. The wrapper owns its inner writer, so call its methods, not the inner writer's.

## From Arrow: RecordWriter

`writer.RecordWriter.init(allocator, sink, schema, options)` derives the Parquet schema from an Arrow struct schema, nesting included, and copies it, so the schema can be released after the call. `writeArray(array)` adds the root records of a struct array to the open row group and encodes them during the call. `writeStream(stream)` consumes an Arrow C stream of the same shape, such as `arrow.exportRecordStream` of a `RecordBatchReader`.

The arrays can lie over memory that your program already has. `examples/main.zig` describes three rows of an id and a list of numbers this way, a schema and then the values:

```zig
var id: arrow.Schema = .{ .name = "id", .format = "l" };
var number: arrow.Schema = .{ .name = "element", .format = "g" };
var elements = [_]*arrow.Schema{&number};
var numbers: arrow.Schema = .{ .name = "numbers", .format = "+l", .n_children = 1, .children = &elements };
var fields = [_]*arrow.Schema{ &id, &numbers };
const schema: arrow.Schema = .{ .format = "+s", .n_children = 2, .children = &fields };

const ids = [_]i64{ 1, 2, 3 };
const offsets = [_]i32{ 0, 2, 2, 5 };
const values = [_]f64{ 1.5, 2.5, 3.5, 4.5, 5.5 };
var id_array: arrow.Array = .{ .length = 3, .n_buffers = 2, .buffers = &.{ null, &ids } };
var value_array: arrow.Array = .{ .length = 5, .n_buffers = 2, .buffers = &.{ null, &values } };
var element_arrays = [_]*arrow.Array{&value_array};
var list_array: arrow.Array = .{ .length = 3, .n_buffers = 2, .buffers = &.{ null, &offsets }, .n_children = 1, .children = &element_arrays };
var columns = [_]*arrow.Array{ &id_array, &list_array };
const rows: arrow.Array = .{ .length = 3, .n_buffers = 1, .buffers = &.{null}, .n_children = 2, .children = &columns };
```

Row `i` of the list has the values from `offsets[i]` to `offsets[i + 1]`, so the second row has none. The first buffer of an array says which rows are null, and null in its place means that none is. `rows` is a struct array with one child for each column, and a `RecordWriter` takes it as it is:

```zig
var writer = try zparq.writer.RecordWriter.init(init.gpa, &sink.interface, &schema, .{ .writer = .{ .compression = .snappy } });
defer writer.deinit();
try writer.writeArray(&rows);
try writer.finish();
```

```console
$ ./zig-out/bin/examples lists zig-out/lists.parquet
$ python3 -c "import pyarrow.parquet as pq; print(*pq.read_table('zig-out/lists.parquet').to_pylist(), sep='\n')"
{'id': 1, 'numbers': [1.5, 2.5]}
{'id': 2, 'numbers': []}
{'id': 3, 'numbers': [3.5, 4.5, 5.5]}
```

`writeArray` returns when the rows are in the row group, so the same arrays can carry the next rows. A field of the schema may hold nulls when its `flags` are 2.

A row group ends at its root-record or byte limit, whichever comes first, and a record never spans two groups. `flush()` ends the current group early. The file does not depend on how the records are spread over the arrays. Peak memory grows with the compressed size of a group ([Memory and limits](Memory-and-Limits#writers)).

| Arrow      | Physical             | Annotation       |
| ---------- | -------------------- | ---------------- |
| `b`        | BOOLEAN              | none             |
| `c`        | INT32                | INT(8) signed    |
| `C`        | INT32                | INT(8) unsigned  |
| `s`        | INT32                | INT(16) signed   |
| `S`        | INT32                | INT(16) unsigned |
| `i`        | INT32                | INT(32) signed   |
| `I`        | INT32                | INT(32) unsigned |
| `l`        | INT64                | INT(64) signed   |
| `L`        | INT64                | INT(64) unsigned |
| `e`        | FIXED_LEN_BYTE_ARRAY | FLOAT16          |
| `f`        | FLOAT                | none             |
| `g`        | DOUBLE               | none             |
| `tdD`      | INT32                | DATE             |
| `ttm`      | INT32                | TIME millis      |
| `ttu`      | INT64                | TIME micros      |
| `ttn`      | INT64                | TIME nanos       |
| `tsm:ZONE` | INT64                | TIMESTAMP millis |
| `tsu:ZONE` | INT64                | TIMESTAMP micros |
| `tsn:ZONE` | INT64                | TIMESTAMP nanos  |
| `u`        | BYTE_ARRAY           | STRING           |
| `U`        | BYTE_ARRAY           | STRING           |
| `z`        | BYTE_ARRAY           | none             |
| `Z`        | BYTE_ARRAY           | none             |
| `vu`       | BYTE_ARRAY           | STRING           |
| `vz`       | BYTE_ARRAY           | none             |
| `w:N`      | FIXED_LEN_BYTE_ARRAY | none             |
| `d:P,S`    | FIXED_LEN_BYTE_ARRAY | DECIMAL(P S)     |
| `+s`       | group                | none             |
| `+l`       | group                | LIST             |
| `+L`       | group                | LIST             |
| `+m`       | group                | MAP              |

- `d:P,S`, with a precision P from 1 to 38, becomes DECIMAL with precision P and scale S, in the narrowest fixed-length array that holds P digits. `+l` and `+L` become the standard three-level LIST, and `+m` a MAP whose key is not null.
- A child with Arrow's nullable flag becomes OPTIONAL. A null in a required child fails with `error.InvalidArray`.
- A timestamp with any zone is written as UTC-adjusted, and its zone name is not stored. Times are written as UTC-adjusted.
- Dictionary arrays, null arrays, and every other format fail at `init` with `error.UnsupportedType`.

## Options

The defaults suit most files. What can be set, and where it is explained:

- [Codecs and encodings](Codecs-and-Encodings): the codec, the dictionaries, the encodings, and settings of one column.
- [Metadata and statistics](Metadata-and-Statistics): key-value pairs, the order of the rows, statistics, and the page index.
- [Memory and limits](Memory-and-Limits#writers): the size of pages and row groups.

## Writer states and failures

```mermaid
stateDiagram-v2
    [*] --> Open: init writes PAR1
    Open --> Open: row group or rejected call
    Open --> Failed: error once emission starts
    Open --> Finished: finish writes the footer
    Failed --> [*]: no footer
    Finished --> [*]
```

<p align="center"><sub><b>Figure 2.</b> The states of a <code>Writer</code>. A <code>RecordWriter</code> moves to Failed on any error.</sub></p>

- `finish()` writes the footer and flushes the sink. It cannot be repeated. It is not an fsync: durability, and removing a half-written file, are the caller's job.
- `deinit()` frees memory and never writes.
- `Writer`: an error that `appendColumn` finds before a column's bytes are emitted, such as invalid UTF-8, leaves the writer usable. An error once encoding or emission has started leaves it failed: every later call fails, and the file has no footer. `writeBatch` fails the writer on any error after its row group begins.
- `BufferedWriter`: a rejected shape, a null in a required column, or invalid UTF-8 keeps the rows already buffered. An allocation failure, a row too large for its group, or an emission error leaves it failed.
- `RecordWriter`: any error leaves it failed, and the file has no footer.

Before 1.0, a minor version may change the bytes zparq writes, its encodings or defaults, but never so that other readers stop reading back the same values.
