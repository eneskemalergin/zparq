# Writing files

zparq writes standard Parquet; its validation suite reads the files back with PyArrow, DuckDB, and parquet-rs and checks the values. Which writer you use depends on what you already hold:

| Writer           | Takes                | Row group ends   |
| ---------------- | -------------------- | ---------------- |
| `Writer`         | column views         | at your call     |
| `BufferedWriter` | primitive batches    | at a row limit   |
| `RecordWriter`   | Arrow struct arrays  | at a row limit   |

`BufferedWriter` and `RecordWriter` also end a group at a byte limit, and on `flush()`. All three write to a `*std.Io.Writer` you pass in and borrow until `deinit`, and all three finish with a fallible `finish()` that writes the footer.

## A first file

The example program reads three columns of `flat_plain.parquet` and writes them to a new file with Zstd pages in data page v2 format:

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

PyArrow 25.0.1 then reads the new file: `read_copy.py` prints the footer's `created_by`, each column's codec, encodings, and statistics, the values, and whether they equal the same columns of the source file.

```console
$ ./zig-out/bin/examples copy flat_plain.parquet copy.parquet
$ python3 read_copy.py copy.parquet flat_plain.parquet
created_by: zparq version 0.0.0
i32 ZSTD PLAIN/RLE min -8 max 7 nulls 0
i64 ZSTD PLAIN/RLE min -9223372036854775808 max 4611686018427387904 nulls 2
s ZSTD PLAIN/RLE/RLE_DICTIONARY min  max été nulls 2
{'i32': [1, -2, 3, -4, 5, -6, 7, -8], 'i64': [10, None, -30, 40, None, 4611686018427387904, -9223372036854775808, 0], 's': ['a', None, '', 'hello', None, 'zz', 'été', 'xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx']}
same as the source columns: True
```

- `created_by` names the release that wrote the file. Apart from that standard field, the file holds no zparq-specific metadata.
- The string column is dictionary encoded (`RLE_DICTIONARY`) and the integers are PLAIN, because the default dictionary setting covers byte arrays only. `RLE` is the encoding of the levels.
- The string column's minimum is the empty string and its maximum is `été`, not the run of `x`: byte arrays compare as unsigned bytes, and `é` starts with the byte `0xC3`, above `x` (`0x78`).

## Column views: Writer

`writer.Writer.init(allocator, sink, fields, options)` takes an immutable list of fields: a name, a physical type, a `type_length` for FIXED_LEN_BYTE_ARRAY, `nullable` (default `true`), and `utf8` to annotate a BYTE_ARRAY as a string, whose bytes must then be valid UTF-8. It writes the leading `PAR1` at once.

- `writeBatch(views)` writes one row group from aligned column views. An empty batch adds no group, and finishing without any group gives an empty file that is still valid.
- For more control, call `beginRowGroup(rows)`, then `appendColumn(view)` as often as the column needs and `endColumn()` after exactly `rows` rows, for each column in schema order. Appends borrow their input only during the call, and pages are written as they fill, except that a dictionary-encoded chunk holds its pages until its dictionary is final ([Options](#options)). A smaller append can make a smaller page, and no full row-group value buffer is needed.
- Nested schemas and logical annotations use `initSchema(allocator, sink, schema_nodes, options)` with a flattened Parquet schema, and `appendLeaf(&batch)` per leaf, in spaced layout with the schema's levels and only complete root records. Pages can split repeated records, and `max_page_rows` bounds the level entries of a page on this path. The path does not coalesce appends or buffer interleaved record batches into row groups.

## Small batches: BufferedWriter

`writer.BufferedWriter` collects small aligned primitive batches into row groups. `writeBatch(column_views)` copies the rows, so the input can be reused at once; a group is written when it reaches `max_group_rows` (65,536) or `max_group_bytes` (64 MiB of logical storage), or when you call `flush()`. A single row that cannot fit the group's byte limit fails with `error.GroupTooLarge`. Nested and dense batches are refused. Equal lengths are checked, and the caller supplies matching row positions. Appends can cross group boundaries, and several appends can form one group. `flush()` emits a partial group without finalizing the file. The wrapper owns its inner writer, so keep the stored options unchanged and use the wrapper's methods.

## From Arrow

`writer.RecordWriter.init(allocator, sink, schema, options)` derives the Parquet schema from an Arrow struct schema, nesting included, and copies it, so the schema may be released after the call. `writeArray(array)` buffers the root records of a struct array; `writeStream(stream)` consumes an Arrow C stream of the same shape, such as `arrow.exportRecordStream` of a `RecordBatchReader`. A row group ends at `max_group_rows` root records (1,048,576, PyArrow's default group) or before the record that would take it past `max_group_bytes` (64 MiB); a record never spans two groups. `flush()` ends the current group early. Peak memory grows with the group size, and the time per row changes little with it.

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
- A timestamp with any zone is written as UTC-adjusted; the zone's name is not stored. Times are written as UTC-adjusted.
- Dictionary arrays, null arrays, and every other format fail at `init` with `error.UnsupportedFormat`.

## Options

The `writer.WriterOptions` of `Writer` apply to every writer; `RecordWriter` and `BufferedWriter` pass them through.

| Option                      | Default         | Sets                               |
| --------------------------- | --------------- | ---------------------------------- |
| `compression`               | `.uncompressed` | page codec                         |
| `compression_level`         | codec default   | codec level                        |
| `page_version`              | `.v1`           | data page format                   |
| `dictionary`                | `.byte_arrays`  | types with a dictionary            |
| `max_dictionary_page_bytes` | 1 MiB           | dictionary bound                   |
| `encodings`                 | PLAIN           | non-dictionary pages               |
| `max_page_rows`             | 8,192           | rows per page                      |
| `max_page_bytes`            | 1 MiB           | payload per page                   |
| `coalesce_pages`            | `false`         | join small appends                 |
| `checksums`                 | `true`          | page CRC-32                        |
| `statistics`                | `true`          | chunk statistics                   |
| `page_index`                | `true`          | ColumnIndex and OffsetIndex        |
| `truncate_bounds`           | `null`          | cut long byte bounds               |
| `max_bound_bytes`           | 4,096           | omit longer bounds                 |

- **Page limits.** `max_page_rows` and `max_page_bytes` are at most 2^31 - 1, the largest count a page header stores; a larger value fails at `init`.
- **Codecs.** Snappy, Gzip, Zstd, LZ4_RAW, Brotli, and LZ4 in its deprecated Hadoop framing (one frame per page). Zstd defaults to level 3 and Brotli to quality 4. A level on a codec that has none fails with `error.UnsupportedCompression`. LZ4_RAW is the format's successor for new files.
- **Codec state.** Gzip writes one libdeflate level-1 member per page. Zstd writes one frame per page from a context created on the first page and reused until `deinit`. Snappy and LZ4_RAW keep no state between pages, and each Brotli page creates its encoder, since the library's stream API has no reset. The output buffer of a page is reserved from the codec's bound on its input before the page is compressed. LZ4 (codec 5) writes one Hadoop frame per page: a big-endian input size and block size, then one LZ4 block.
- **Checksums.** `checksums` (on by default) covers the stored bytes of each page.
- **Data page v2.** A v2 page stores its repetition and definition levels uncompressed, ahead of the values, which are compressed alone. Its header records the byte lengths of the level sections, the null count, the row count, and whether the values are compressed, which is false for uncompressed output.
- **Dictionaries.** `all` adds INT32, INT64, FLOAT, DOUBLE, and FIXED_LEN_BYTE_ARRAY to the byte arrays; BOOLEAN and INT96 are never dictionary encoded. A dictionary chunk starts with one PLAIN dictionary page. Once the dictionary passes `max_dictionary_page_bytes`, the page that crossed the bound stays dictionary encoded and every later page of the chunk uses the value encoding below. Until the dictionary is final, the writer holds the chunk's pages, so a dictionary chunk's memory grows with the pages before the fallback, or with the whole chunk when the bound is never reached. Statistics and page indexes describe the values, so they do not change at the fallback. The pending page ends before its values would take the dictionary past `max_dictionary_page_bytes`, so the dictionary passes that bound by at most one value.
- **Value encodings.** `encodings.integer` can be `delta_binary_packed` or `byte_stream_split` for INT32 and INT64, `encodings.byte_array` `delta_length_byte_array` or `delta_byte_array`, `encodings.float` `byte_stream_split` for FLOAT and DOUBLE, `encodings.fixed_len_byte_array` `delta_byte_array` or `byte_stream_split` for FIXED_LEN_BYTE_ARRAY, and `encodings.boolean` `rle`. The delta encoders write blocks of 128 values in four miniblocks, and `delta_byte_array` shares each value's prefix with the previous value, for fixed-width values too. A page with one of these encodings is collected as PLAIN bytes and encoded when the page ends, so the writer holds one page of values at a time.

## Statistics and the page index

With the defaults, every column chunk carries its null count, for floats its NaN count, and its minimum and maximum when the column has an order and both bounds fit `max_bound_bytes`. Bounds follow the logical type: signed or unsigned integers; floats with NaN left out, a zero minimum written as -0.0 and a zero maximum as +0.0; bytes compared unsigned; decimals as signed big-endian numbers. INT96 columns carry null counts only, and their footer has no column orders. Setting `statistics` and `page_index` both to `false` writes the same bytes as a writer without these fields.

Each flat column chunk of an ordered type also gets a ColumnIndex and an OffsetIndex, written after the last row group; INT96 chunks get neither. Repeated leaves get statistics but no page index, because their pages may begin inside a record. These are what let a reader, zparq's own [filters](Filters-and-Pruning) included, skip row groups and pages.

`truncate_bounds` cuts byte-array bounds longer than that many bytes: the minimum keeps a prefix, the maximum keeps a prefix with its last byte raised, and both are marked inexact. A maximum whose prefix is all `0xff` bytes has no shorter upper bound, so it is kept whole and exact. A bound still longer than `max_bound_bytes` is left out, and its chunk then has no ColumnIndex, but keeps its OffsetIndex.

## Finishing, and when it fails

- `finish()` writes the footer and flushes the sink, and cannot be repeated. It is not an fsync: durability, and removing a half-written file, are the caller's.
- `deinit()` frees memory and never writes.
- `Writer`, through `beginRowGroup` and `appendColumn`: an error found before a column's bytes are emitted, such as invalid UTF-8, leaves the writer usable. An error once encoding or emission has started leaves it failed: every later call fails, and the file has no footer. `writeBatch` fails the writer on any error after its row group begins.
- `BufferedWriter`: a rejected shape, a null in a required column, or invalid UTF-8 keeps the rows already buffered. An allocation failure, a row too large for its group, or an emission error leaves it failed.
- `RecordWriter`: any error leaves it failed, and the file has no footer.

Before 1.0, a minor version may change the bytes zparq writes (its encodings or defaults), but never so that other readers stop reading back the same values.
