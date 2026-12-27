# Writing files

zparq has four writers, one for each form that your data may have. They write the same kind of file:

| Writer           | Takes               | Row group ends |
| ---------------- | ------------------- | -------------- |
| `Writer`         | column views        | at your call   |
| `BufferedWriter` | primitive batches   | at a row limit |
| `RecordWriter`   | Arrow struct arrays | at a row limit |
| `TableWriter`    | rows of a struct    | at a row limit |

Every writer but `Writer` also ends a row group at a byte limit and on `flush()`. All of them write to a `*std.Io.Writer` that must stay valid until `deinit`. Call `finish()` at the end, which writes the footer. Without it, the file is not valid.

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

<p align="center"><sub><b>Figure 1.</b> A <code>TableWriter</code> is a <code>RecordWriter</code> that derives its schema from a struct.</sub></p>

## A first file

This example copies three columns of `flat_plain.parquet` with the lowest-level writer. It describes the columns first:

```zig
const fields = [_]zparq.writer.Field{
    .{ .name = "i32", .physical_type = .int32 },
    .{ .name = "i64", .physical_type = .int64 },
    .{ .name = "s", .physical_type = .byte_array, .utf8 = true },
};
```

The program has read each column with `readColumnInto`. It passes a `ColumnView` of each one to the writer, which writes them as one row group:

```zig
var writer = try zparq.writer.Writer.init(gpa, &sink.interface, &fields, .{ .compression = .zstd, .page_version = .v2 });
defer writer.deinit();
try writer.writeBatch(&views);
try writer.finish();
```

PyArrow reads the result. `examples/read_copy.py` prints what the footer says about each column, and compares the values with the source:

```console
$ ./zig-out/bin/examples copy tests/data/flat_plain.parquet zig-out/copy.parquet
$ python3 examples/read_copy.py zig-out/copy.parquet tests/data/flat_plain.parquet
created_by: zparq version 0.4.0
i32 ZSTD PLAIN/RLE min -8 max 7 nulls 0
i64 ZSTD PLAIN/RLE min -9223372036854775808 max 4611686018427387904 nulls 2
s ZSTD PLAIN/RLE min  max été nulls 2
{'i32': [1, -2, 3, -4, 5, -6, 7, -8], 'i64': [10, None, -30, 40, None, 4611686018427387904, -9223372036854775808, 0], 's': ['a', None, '', 'hello', None, 'zz', 'été', 'xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx']}
same as the source columns: True
```

- `created_by` is the only trace of zparq in the file.
- All columns are PLAIN, because a dictionary would not make this small file smaller. `RLE` is the encoding of the nulls.
- [Metadata and statistics](Metadata-and-Statistics#statistics) explains the bounds, such as why `été` is the largest string.

## Rows of a struct: TableWriter

If your rows are Zig structs, use `writer.TableWriter(Row)`. It takes them one by one, as slices, or as one slice per field, and derives the schema from the struct. [Tables of structs](Tables-of-Structs) shows how.

## Column views: Writer

`Writer.init(allocator, sink, fields, options)` takes a list of fields, which must stay valid until `deinit`. A `Field` has a `name` and a `physical_type`. Set `type_length` for FIXED_LEN_BYTE_ARRAY, `nullable` to `false` for a required column, and `utf8` for strings, which are then checked.

- `writeBatch(views)` writes one row group from views of equal length. A batch without rows writes nothing, and a file without rows is valid.
- To write a row group in pieces, call `beginRowGroup(rows)`. Then, for each column, call `appendColumn(view)` one or more times, and `endColumn()` once all of its rows are in. You can reuse the input after each call.
- For nested columns or logical types, open the writer with `initSchema` and a Parquet schema, and pass each leaf column with `appendLeaf(&batch)`. The batch must have complete records in the [spaced layout](Reading-Columns#the-columnchunk). `docs/api.md` lists the fields to fill in.

## Small batches: BufferedWriter

`BufferedWriter` collects small batches into row groups of a useful size. It encodes each batch during the call, so you can reuse the input right away. A row group ends when it reaches the row or byte limit ([Memory and limits](Memory-and-Limits#writers)), or when you call `flush()`.

The views of a batch must have equal lengths. Nested columns and the dense layout are not supported.

## From Arrow: RecordWriter

`writer.RecordWriter.init(allocator, sink, schema, options)` takes an Arrow struct schema, which can be nested. `writeArray(array)` writes the rows of a struct array with that schema, and `writeStream(stream)` all arrays of an Arrow C stream. You can release the schema after `init`, and an array after the call.

An Arrow array is only a description of memory, so you can point one at data that your program already has. This example describes three rows with an id and a list of numbers, first the schema and then the values:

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

Row `i` of the list has the values from `offsets[i]` up to `offsets[i + 1]`, so the second row is empty. The first buffer of an array marks the rows that are null. A null pointer there means that no row is. `rows` is a struct array with one child per column, which is what `RecordWriter` takes:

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

To allow nulls in a field, set its `flags` to 2.

A row group ends at a number of rows or bytes ([Memory and limits](Memory-and-Limits#writers)), or when you call `flush()`. How you split the rows into arrays does not affect the file.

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
| `d:P,S`    | FIXED_LEN_BYTE_ARRAY | DECIMAL     |
| `+s`       | group                | none             |
| `+l`       | group                | LIST             |
| `+L`       | group                | LIST             |
| `+m`       | group                | MAP              |

- `d:P,S` is a decimal with a precision P from 1 to 38 and a scale S. It is stored in the smallest number of bytes that fits P digits.
- A field with Arrow's nullable flag becomes OPTIONAL. A null in any other field fails with `error.InvalidArray`.
- Parquet cannot store the name of a time zone. A timestamp with a zone is marked as adjusted to UTC, and so are times of day.
- Dictionary arrays, null arrays, and every other format fail at `init` with `error.UnsupportedType`.

## Options

The defaults suit most files. The other pages explain what you can change:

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

- `finish()` writes the footer and flushes the sink. It does not call `fsync`. If writing fails, removing the unfinished file is up to you.
- `deinit()` frees memory and never writes.
- `Writer` and `BufferedWriter` check the input of a call before they use it. If it is invalid, such as a string that is not UTF-8, the call fails and the writer stays usable. Any later error ends the writer: all further calls fail, and the file gets no footer. In `Writer.writeBatch`, invalid input in one column also ends the writer, because the row group has already begun.
- `RecordWriter` is unusable after any error.

Until 1.0, a new version of zparq can choose other encodings or defaults, so the same rows can give a different file. The values stay the same.
