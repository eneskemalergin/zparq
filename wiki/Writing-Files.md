# Writing files

Pick the writer by the shape of the data you hold. Each one writes standard Parquet, which PyArrow, DuckDB, and parquet-rs read back to the same values; zparq's validation suite checks that.

| Writer           | Takes               | Row group ends |
| ---------------- | ------------------- | -------------- |
| `Writer`         | column views        | at your call   |
| `BufferedWriter` | primitive batches   | at a row limit |
| `RecordWriter`   | Arrow struct arrays | at a row limit |

`BufferedWriter` and `RecordWriter` also end a group at a byte limit and on `flush()`. All three write to a `*std.Io.Writer` that they borrow until `deinit`, and each ends with a `finish()` that writes the footer.

```mermaid
flowchart LR
    V["column views<br/>(readColumnInto output)"] --> W["Writer<br/>beginRowGroup, appendColumn, endColumn"]
    P["primitive batches"] --> B["BufferedWriter<br/>cuts rows into groups"]
    A["Arrow struct arrays<br/>or an Arrow C stream"] --> R["RecordWriter<br/>derives the Parquet schema"]
    W --> F[("Parquet file")]
    B --> F
    R --> F
```

<p align="center"><sub><b>Figure 1.</b> The three writers and what each takes. Each writes its row groups to the same file layout.</sub></p>

## A first file

The example program reads three columns of `flat_plain.parquet` and writes them to a file with Zstd pages in data page v2 format:

```zig
const fields = [_]zparq.writer.Field{
    .{ .name = "i32", .physical_type = .int32 },
    .{ .name = "i64", .physical_type = .int64 },
    .{ .name = "s", .physical_type = .byte_array, .utf8 = true },
};
// views: one ColumnView per column, each covering the batch read with readColumnInto
var writer = try zparq.writer.Writer.init(gpa, &sink.interface, &fields, .{ .compression = .zstd, .page_version = .v2 });
defer writer.deinit();
try writer.writeBatch(&views);
try writer.finish();
```

PyArrow 25.0.1 reads the file back. `examples/read_copy.py` prints the footer's `created_by`, each column's codec, encodings, and statistics, and whether the values equal the source's:

```console
$ ./zig-out/bin/examples copy tests/data/flat_plain.parquet zig-out/copy.parquet
$ python3 examples/read_copy.py zig-out/copy.parquet tests/data/flat_plain.parquet
created_by: zparq version 0.2.0
i32 ZSTD PLAIN/RLE min -8 max 7 nulls 0
i64 ZSTD PLAIN/RLE min -9223372036854775808 max 4611686018427387904 nulls 2
s ZSTD PLAIN/RLE min  max été nulls 2
{'i32': [1, -2, 3, -4, 5, -6, 7, -8], 'i64': [10, None, -30, 40, None, 4611686018427387904, -9223372036854775808, 0], 's': ['a', None, '', 'hello', None, 'zz', 'été', 'xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx']}
same as the source columns: True
```

- `created_by` names the release that wrote the file. Apart from that standard field, the file holds no zparq-specific metadata.
- Every column is PLAIN, because no value in this small file repeats enough for a dictionary to pay ([Options](#options)). A column with one would name `RLE_DICTIONARY` as well. `RLE` is the encoding of the levels.
- The string column's minimum is the empty string and its maximum is `été`, not the run of `x`. Byte arrays compare as unsigned bytes, and `é` starts with the byte `0xC3`, above `x` (`0x78`).

## Column views: Writer

`Writer.init(allocator, sink, fields, options)` borrows the field list until `deinit`. Each `Field` has a name and a physical type. It can also set a `type_length` for FIXED_LEN_BYTE_ARRAY, a `nullable` flag (default `true`), and `utf8`, which requires valid UTF-8 bytes in a BYTE_ARRAY. `init` writes the leading `PAR1` at once.

- `writeBatch(views)` writes one row group from aligned views. An empty batch adds no group, and an empty file is still valid.
- For more control, call `beginRowGroup(rows)`, then `appendColumn(view)` for each column, then `endColumn()` after exactly `rows` rows. Appends borrow their input only during the call, and pages are written as they fill. A dictionary-encoded chunk holds its pages until its dictionary is final ([Options](#options)).
- Nested schemas and logical annotations use `initSchema` with a flattened Parquet schema, and `appendLeaf(&batch)` once per leaf. Batches hold complete root records in spaced layout. `max_page_rows` bounds the level entries of a page, which [ends at a record](#statistics-and-the-page-index). This path does not coalesce appends.

## Small batches: BufferedWriter

`BufferedWriter` adds small aligned batches to the open row group and encodes them during the call, so the caller can reuse its input at once. It ends a group when the group reaches its row or byte limit ([Memory and limits](Memory-and-Limits#writers)), or when `flush()` is called. A single row over the byte limit fails with `error.GroupTooLarge`.

Nested and dense batches are refused, and the views must have equal lengths. `flush()` emits a partial group without finalizing the file. The wrapper owns its inner writer, so call its methods, not the inner writer's.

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

// Row i has the values from offsets[i] to offsets[i + 1], so the second row has none.
const ids = [_]i64{ 1, 2, 3 };
const offsets = [_]i32{ 0, 2, 2, 5 };
const values = [_]f64{ 1.5, 2.5, 3.5, 4.5, 5.5 };
// The first buffer of an array says which rows are null. Null for it means that none is.
var id_array: arrow.Array = .{ .length = 3, .n_buffers = 2, .buffers = &.{ null, &ids } };
var value_array: arrow.Array = .{ .length = 5, .n_buffers = 2, .buffers = &.{ null, &values } };
var element_arrays = [_]*arrow.Array{&value_array};
var list_array: arrow.Array = .{ .length = 3, .n_buffers = 2, .buffers = &.{ null, &offsets }, .n_children = 1, .children = &element_arrays };
var columns = [_]*arrow.Array{ &id_array, &list_array };
const rows: arrow.Array = .{ .length = 3, .n_buffers = 1, .buffers = &.{null}, .n_children = 2, .children = &columns };

var writer = try zparq.writer.RecordWriter.init(gpa, &sink.interface, &schema, .{ .writer = .{ .compression = .snappy } });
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

`writeArray` returns when the rows are in the row group, so the same arrays can carry the next rows. A field of the schema holds nulls when its `flags` are 2.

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
- Dictionary arrays, null arrays, and every other format fail at `init` with `error.UnsupportedFormat`.

## Options

These options change the bytes of the file. The size limits on pages, groups, and the footer are in [Memory and limits](Memory-and-Limits#writers). `BufferedWriter` and `RecordWriter` pass them through.

| Option              | Default         | Sets                        |
| ------------------- | --------------- | --------------------------- |
| `compression`       | `.zstd`         | page codec                  |
| `compression_level` | codec default   | codec level                 |
| `page_version`      | `.v1`           | data page format            |
| `dictionary`        | `.auto`         | columns with a dictionary   |
| `encodings`         | PLAIN           | non-dictionary pages        |
| `columns`           | none            | settings of single columns  |
| `sorting_columns`   | none            | declared row order          |
| `coalesce_pages`    | `false`         | join small appends          |
| `checksums`         | `true`          | page CRC-32                 |
| `statistics`        | `true`          | chunk statistics            |
| `page_index`        | `true`          | ColumnIndex and OffsetIndex |
| `truncate_bounds`   | `null`          | cuts long byte bounds       |

- **Codecs.** [Coverage](Coverage#encodings-and-codecs) lists the codecs. `compression_level` takes a Zstd level from 1 to 22 or a Brotli quality from 0 to 11. The defaults are Zstd 3 and Brotli 4. A level on a codec that has none fails with `error.UnsupportedCompression`.
- **Which codec.** It depends on where the file goes:
  - `zstd`, the default, makes the smallest files for the time it takes, so it suits files that are kept, sent, or read over a network. A level above 3 takes much longer to write and saves a few percent. The level hardly changes how fast a file is read.
  - `lz4_raw` and `snappy` make larger files that are written and read faster, for files that are often read from a fast disk. The two are close to each other. More readers know Snappy, since it is older in the format.
  - `uncompressed` is the fastest for files that stay in memory or on a fast disk for a short time.
  - `gzip` and `brotli` take longer than Zstd for files of the same size, and `lz4` is the deprecated form of `lz4_raw`. All three are there for readers that need them.
  - A codec sees one page at a time. So a table with long stretches of similar rows, such as a sorted one, gets smaller with larger pages (`max_page_rows`), and a reader then decodes more to reach a few rows.
- **Codec state.** Zstd keeps one context from the first page until `deinit`. Brotli creates an encoder for each page. Gzip writes one libdeflate level-1 member per page, and LZ4 one Hadoop frame per page.
- **Checksums.** `checksums` covers the stored bytes of each page, and the reader checks them.
- **Data page v2.** A v2 page stores its repetition and definition levels uncompressed, ahead of the values, which are compressed alone. Its header records the byte lengths of the level sections, the null count, the row count, and whether the values are compressed. The last is false for uncompressed output.
- **Dictionaries.** A dictionary chunk starts with one PLAIN dictionary page, which holds each distinct value once, and its data pages hold indices into it. BOOLEAN and INT96 are never dictionary encoded. For the other types, `dictionary` decides:
  - `auto`, the default, gives a column chunk a dictionary only as long as the chunk is smaller with it.
  - `all` gives every chunk one, and `byte_arrays` those of BYTE_ARRAY columns, whether it makes them smaller or not.
  - `off` gives none. `ColumnOptions.dictionary` turns the dictionary of one column on or off, whatever the policy.
- **When a dictionary pays.** It makes a column larger when most of its values occur once, as identifiers and measured numbers do. This is how `auto` finds out:
  - The writer compresses the first page of a chunk both ways, as indices and in the encoding that the column has without a dictionary. It also sees whether new values become rarer within the page, and so what the dictionary is worth to the pages after it. If it is not worth its size, the chunk has none.
  - A later page is compressed both ways when the answer was close, or when most of its values are new. The dictionary ends there if it does not pay any longer.
  - The chunks of the next seven row groups go by the answer, since a trial in each would cost much where row groups are short. They ask again if most values of a page are new.
  - A chunk of one page that is tried gets the smaller form. For longer ones the answer is an estimate, so a chunk can end up a little larger than the smaller form would be. Pages with fewer than 256 values say too little and are not tried, so small appends to a `Writer` need `coalesce_pages`.
- **The bound of a dictionary.** Once the dictionary passes `max_dictionary_page_bytes`, the page that crossed the bound stays dictionary encoded, and every later page of the chunk uses `encodings`. A page of byte arrays ends at the row that crosses the bound, so the dictionary passes it by the value of one row at most. A page of numbers is looked up as a whole, so there it can be the values of one page. Until the dictionary is final, the writer holds the chunk's pages. Statistics and page indexes describe the values, so they do not change where a dictionary ends.
- **Value encodings.** `encodings` takes these values, for the physical types named:
  - `integer`: `delta_binary_packed` or `byte_stream_split`, for INT32 and INT64.
  - `byte_array`: `delta_length_byte_array` or `delta_byte_array`.
  - `float`: `byte_stream_split`, for FLOAT and DOUBLE.
  - `fixed_len_byte_array`: `delta_byte_array` or `byte_stream_split`.
  - `boolean`: `rle`.

  The delta encoders write blocks of 128 values in four miniblocks. `delta_byte_array` shares each value's prefix with the previous value, for fixed-width values too. A page with one of these encodings is collected as PLAIN bytes and encoded when the page ends.

- **The smallest encoding.** `auto` for a kind of value, or `.encodings = .auto` for every kind, gives each column chunk the encoding that makes it smallest. Timestamps, counters, and sorted keys gain most.
  - The writer tries the encodings on the first page of a chunk that has no dictionary, and with `dictionary: auto` it compares them with the dictionary too. The next seven row groups go by the answer. PLAIN is read fastest, so another encoding has to save 5%. A page of fewer than 256 values is not tried, unless no other follows.
  - It tries `delta_binary_packed` for integers, `byte_stream_split` for FLOAT and DOUBLE, both delta encodings for byte arrays, `delta_byte_array` for fixed-length values, and `rle` for booleans.
  - PyArrow, DuckDB, and parquet-rs read all of these. Some readers do not, so this is not the default. You can leave out the kind that a reader refuses.
- **Single columns.** `columns` lists `ColumnOptions`, each with the `path` of a leaf, such as `point.mz`:
  - `encoding` names the encoding of its values. It is used from the first page on, so the column's dictionary is off unless `dictionary` is true.
  - `dictionary` turns the column's dictionary on or off.
  - `compression` names its codec, and `compression_level` the level. Without a level, a codec named here has its default. Measured numbers that hardly shrink are read faster without a codec, and the other columns keep theirs.
  - From Arrow, the elements of a list are `name.list.element`, or whatever name the Arrow child has in place of `element`, and the parts of a map are `name.key_value.key` and `name.key_value.value`.
  - A path that names no leaf, or an encoding or a dictionary that the leaf's type does not have, fails at `init` with `error.InvalidSchema`. A codec or a level fails there as it does for the file.
- **Row order.** `sorting_columns` declares in each row group the columns that your rows are sorted by, each by its leaf index, with `descending` and `nulls_first`. Readers may rely on it. The writer does not check it.

## Key-value metadata

`setKeyValue(key, value)` stores a pair of strings in the footer, on every writer. Formats built on Parquet keep their own facts there, and `reader.metadata.key_value_metadata` gives them back:

```zig
try writer.setKeyValue("spectrum_count", count_text);
try writer.finish();
```

- Call it any time before `finish`, so a value can be one that only the written rows give. A second value for a key replaces the first, and a null value stores the key alone.
- Both strings are copied. They must be UTF-8, or the call fails with `error.InvalidSchema`, and they count toward `max_footer_bytes`.
- zparq writes no pair of its own. PyArrow keeps an Arrow schema under `ARROW:schema`; copying that pair to a file with other columns misleads it.

## Statistics and the page index

With the defaults, every column chunk carries its null count, for floats its NaN count, and its minimum and maximum when the column has an order and both bounds fit `max_bound_bytes`. Bounds follow the logical type. Integers compare as signed or unsigned. FLOAT, DOUBLE, and FLOAT16 columns use the IEEE 754 total order, so -0.0 sorts below +0.0: their bounds leave NaN out, and only when every value is NaN are they the smallest and largest NaN. Bytes compare unsigned, and decimals are signed big-endian numbers. INT96 columns carry null counts only, and their footer has no column orders.

Each column chunk of an ordered type also gets a ColumnIndex and an OffsetIndex, written after the last row group. INT96 chunks get neither. These are what let a reader skip row groups and pages, zparq's own [filters](Filters-and-Pruning) included.

An OffsetIndex names the row that each page starts with, so a page of a repeated leaf holds whole records: it ends at the last record that fits its limits, and a record that alone exceeds them gets a page of its own. Data page v2 requires the same. Only with `page_index` off and v1 pages do the limits split a long record.

`truncate_bounds` cuts BYTE_ARRAY bounds longer than that many bytes. The minimum keeps a prefix, and the maximum keeps a prefix with its last byte raised. Both are marked inexact. Bounds of a STRING, ENUM, or JSON column are cut between two characters, and the maximum's last character is raised to the next one, so they are UTF-8 as well. A bound that has no shorter one is kept whole and exact, such as a maximum whose prefix is all `0xff` bytes, or a text whose first character is longer than the limit. Decimals and values of a fixed size are never cut. A bound still longer than `max_bound_bytes` is left out. Its chunk then has no ColumnIndex but keeps its OffsetIndex.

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
