# zparq API

The public API of the `zparq` module (`src/root.zig`): reading, Arrow exchange, and writing. Each module's overview in `src/` owns its details. Fields of the returned types that this page does not name are not API.

## Reading

`openBuffer` borrows immutable file bytes. `openFile` reads metadata and borrows an open `std.Io.File`. Keep either source alive until the reader and its cursors are destroyed. The reader keeps its address while anything it opened is alive, so move it only before opening a cursor or stream from it. `openBuffer` and `openFile` allocate the reader's metadata, decode scratch, page bytes, and codec state from the `gpa` argument, which must outlive the reader. `ReaderOptions.limits` bounds the parsed footer: `max_metadata_bytes` (256 MiB by default), `max_schema_elements` (1,000,000), and `max_nesting` (64). `Reader.metadata.num_rows` is the sum of the row groups' rows; the footer's own file count is not used. If the file is shortened after open, a read that runs past its new end returns `Truncated`. The reader does not detect content replaced at the same length.

`Reader.readColumn` returns an owned `ColumnChunk`; `readColumnInto` reuses a caller-owned batch. Both read a complete leaf column chunk. A page that holds more values than its chunk declares fails with `CorruptPage` on every read path. Each chunk's records must equal its row group's `num_rows`, and a row group without rows must have chunks without values; a chunk that disagrees fails with `InvalidMetadata` on every read path. Spaced output preserves null slots; dense output contains only present values. Definition and repetition levels remain available for nested reconstruction. `countTrue()` on a Boolean `ColumnChunk` or on a cursor view counts the true values; null slots count as false.

Two lower-level reader calls serve tools that read pages or indexes themselves. `Reader.chunkSpan(group, column)` checks a column chunk against the footer and returns where its bytes lie. `Reader.indexBytes(&buffer, location)` returns the bytes of a ColumnIndex or OffsetIndex, for `metadata.parseColumnIndex` and `metadata.parseOffsetIndex`; a file source reads them into `buffer`, which the next call reuses.

After an error, every state-changing call on a cursor or stream returns `CursorFailed`, `arrowSchema()` included, until the cursor is rewound (or reselected) or the stream is rewound. A failed writer, or a failed IPC reader, returns `InvalidState` from every later call until it is destroyed.

For incremental nonrepeated leaf reads:

```zig
var cursor = try zparq.ColumnCursor.init(&reader, group_index, column_index, .{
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

This fragment assumes an existing reader, allocator, and consumer. A view expires at the next cursor operation. `view.copy(allocator)` returns an independent `ColumnChunk`. `rewind` restarts the same immutable chunk; `select` changes the row group or leaf on the same reader while retaining capacity. Cursors own independent scratch and borrow the reader. Owning structs must not be copied and destroyed twice.

File cursors read one stored page at a time. They retain the largest decoded page, dictionary, and scratch seen so far, independently of row-group size when page/dictionary sizes remain fixed. They do not decode part of a compressed page. Repeated leaves return `UnsupportedNesting`; whole-column reads remain available for those leaves.

Cursor defaults limit returned views to 65,536 rows and 8 MiB of logical output, stored pages to 64 MiB, headers to 64 KiB, and requested page-output/decode allocations to 64 MiB. The decode limit includes retained capacity and overlapping growth allocations, but excludes stored pages, headers, reader metadata, caller input, allocator overhead, stack, and RSS. The reader's smaller configured limits also apply. A single value that cannot fit the output limit fails explicitly. Earlier returned batches do not make a partially read file complete. After an error, destroy the cursor or explicitly rewind/reselect it.

`max_decode_bytes` is `?usize` on each reader, and null selects that reader's default:

| Reader | Default |
| --- | --- |
| Whole column | 1 GiB |
| Cursor | 64 MiB |
| Record stream | 64 MiB base |

The record stream adds 4 MiB for each selected leaf to its base.

Whole-column reads hold a whole decoded chunk, so `readColumn` and `readColumnInto` default `max_decode_bytes` to 1 GiB: a chunk whose decoded size, or whose footer count, needs more fails with `DecodeTooLarge` before its pages are read. Set `max_decode_bytes` (and `max_chunk_bytes`, unlimited by default) to read a larger chunk. Each page header of a whole-column read is limited by the reader's `max_header_bytes`, 64 KiB by default; a larger header fails with `HeaderTooLarge`. Raise it for a file whose page headers are larger. Cursors and streams take their own `max_header_bytes`. A file reader reads the chunk one stored page at a time, into a buffer that the call frees when it returns, so the reader keeps no chunk bytes between reads. Neither API promises a fixed process-memory limit.

Read codecs are uncompressed, Snappy, Gzip, Zstd, LZ4_RAW, LZ4, and Brotli. Snappy pages are decoded by snappy 1.2.2, fetched by the build and compiled into the module (the system libsnappy with `-Dsnappy=system`), and LZ4 blocks by liblz4. LZ4 pages are read as Hadoop frames when the frames account for every byte of the page; otherwise the page is one raw LZ4 block. A block must follow the LZ4 end-of-block rule (it ends with at least five literals), as every LZ4 encoder writes it. Brotli pages are decoded by the system libbrotlidec, which the package links and which holds the static dictionary of RFC 7932; a malformed or truncated stream, or bytes after its end, returns `CorruptCompressedData`. Zstd pages are decoded by the system libzstd, which the package links. Gzip pages are inflated by the system libdeflate, and gzip output is written by libdeflate at level 1. Gzip and Zstd accept concatenated frames/members and verify their content checksums. Zstd dictionary-dependent frames are unsupported. libzstd, libdeflate, and libbrotlidec allocate their state outside the reader's allocator, so it is not charged to the decode budget. Encodings include PLAIN, dictionaries, Boolean RLE, level RLE/bit packing, BYTE_STREAM_SPLIT, DELTA_BINARY_PACKED integers, and delta length/prefix byte arrays, including fixed-width delta byte arrays. ALP (encoding 10) and dictionary encodings of BOOLEAN columns are refused with `UnsupportedEncoding`. Other codecs and value encodings return explicit errors. Metadata recognition does not imply typed logical conversion.

### Record batches

`RecordBatchReader` streams batches of whole root records over selected top-level fields. It crosses pages and row groups, and it reads repeated leaves as well as flat ones:

```zig
var stream = try zparq.RecordBatchReader.init(allocator, &reader, .{
    .fields = &.{ 0, 3 },
    .max_rows = 65_536,
    .max_output_bytes = 8 * 1024 * 1024,
});
defer stream.deinit();
while (try stream.next()) |batch| {
    for (batch.columns) |view| consume(view);
}
```

This fragment assumes an existing reader, allocator, and consumer.

- `init` checks the options, the selected fields and row groups, and the chunks of the first row group. `allocator` owns the stream's batches and the decoded windows that exported arrays adopt, so it must outlive every array the stream returns. The page bytes, decode scratch, and codec state use the reader's `gpa`. The reader must outlive the stream. `init` copies the option slices (`fields`, `dictionary_fields`, `view_fields`, `row_groups`, and `filter`); the byte literals of `filter` must outlive the stream.
- `fields` lists top-level field indices in output order. `reader.fieldIndex(name)` returns the index of the first top-level field named exactly `name`, or null; a dotted path names a leaf column (`findColumn`), not a field. An empty list selects every field. A field with several leaves contributes all of them, in schema order. `row_groups` selects and orders row groups; null selects all of them.
- `next()` returns a `RecordBatch` with `rows` root records and one `ColumnView` per selected leaf, in output order. Every view has `len == rows`.
- A flat leaf's view is a row range of `view.batch`, starting at `view.offset`. The range is borrowed from the leaf's decoded window, which the stream fills across page boundaries as the batch needs it.
- A repeated leaf's view holds copied level entries and values for the rows. Read it through `view.batch`, whose `rowCount()` is `rows`, with `definitionLevels`, `repetitionLevels`, and `listView`. Its `offset` is 0.
- A dictionary field's view (see `dictionary_fields` below) has `indices()`, one index per row, and `dictionary()`, the entries the batch references as a `ColumnDictionary`. Its `byteArray(i)` returns the value of row `i`, and a null row returns an empty slice.
- A batch never splits a root record and never spans two row groups, or two row ranges of a row group that a filter selects. A batch is shorter than `max_rows` only when the output limit or the end of a row range ends it; page boundaries do not end a batch.
- A batch and its views are valid until the next `next()`, `rewind()`, or `deinit()`. Copy values that must outlive the call.
- `rewind()` restarts at the first selected row group and keeps the page buffers. After an error the stream must be rewound or destroyed; every call returns `CursorFailed` until then.
- `max_rows` and `max_output_bytes` bound each batch. The output limit counts each level entry as 4 bytes and each value slot as its width plus one validity byte (a byte array's slot is its length), so conservative levels and value slots are included, and each byte-array leaf adds the 4-byte first offset per batch. A record that alone exceeds the limit fails with `OutputTooLarge`, and a record is never split across batches.
- Pages decode in steps: each batch decodes only the values it takes, so a leaf's decoded window is about one batch wide whatever the page's value count. A page's decompressed body and its dictionary stay in memory until the page or chunk is finished.
- `max_stored_page_bytes` and `max_header_bytes` apply to each selected leaf. `max_decode_bytes` is one budget for the whole stream: the decoded windows, page bodies, scratch, and dictionaries of every leaf together, including their retained capacity, and the released storage kept for the next Arrow batches. The codec state (the libzstd context, the libdeflate decompressor, and the libbrotlidec state) is one set shared by all leaves, because every page is an independent frame. The libraries allocate that state, so it is not counted in the decode budget.
- `filter` is a conjunction of terms on top-level flat fields, `predicate.Term{ .field, .op }`. The operations are `eq`, `lt`, `le`, `gt`, and `ge` with one value, `between` with an inclusive `lo` and `hi`, `is_null`, and `is_not_null`. The stream reads only the row ranges that may match. A row group whose column statistics exclude a term is not read. Within a row group, a page whose ColumnIndex excludes a term is not read in any selected leaf, and each leaf starts its ranges at their first row. Fields need not be selected to filter on them. The stream does not filter rows: every matching row is returned, and a batch may hold rows that do not match. Selected fields return the same rows, so they stay aligned.
- Filter values are physical. An integer compares exactly with a signed or unsigned leaf (a non-negative `signed` literal on an unsigned leaf, and an `unsigned` literal within the range of a signed leaf, compare by value). A float is rounded to the width of a FLOAT column and compared with a FLOAT or DOUBLE leaf. Bytes compare in unsigned byte order with a BYTE_ARRAY leaf, and their slice must outlive the stream. `init` returns `InvalidPredicate` for a value of the wrong kind or outside the range of the leaf, `UnsupportedPredicate` for a comparison on a BOOLEAN, INT96, or FIXED_LEN_BYTE_ARRAY leaf, a DECIMAL byte array, a NaN literal, or a field that is repeated or inside a group, and `ColumnOutOfRange` for a field out of range. `is_null` and `is_not_null` accept any top-level flat field.
- A filter reads each selected leaf's ColumnIndex and OffsetIndex. Each index's bytes are at most `max_index_bytes` (64 MiB by default, `IndexTooLarge`), and its parsed form is charged to the same bound. The parsed locations stay in the stream's decode budget. A location must start inside its chunk and its rows must lie inside the row group, or the call fails with `InvalidMetadata`.
- Statistics decide row groups only when the column order is TYPE_DEFINED. Min and max bounds are used as bounds, so a truncated bound stays valid. A NaN bound prunes nothing on its side. A missing statistic, a missing null count, or a missing page index never prunes; a file without them is read in full.
- A leaf without an OffsetIndex reads its chunk from the start and drops the rows before a range, so ranges prune less for it without changing the rows returned.
- `dictionary_fields` lists top-level field indices, each of which must be selected. Such a field must be a flat BYTE_ARRAY leaf. Its values are exported as `dictionary<int32, utf8>` for an annotated UTF-8 field and `dictionary<int32, binary>` otherwise, in the same stream as the other fields, with one schema for every row group. A batch's dictionary holds the entries its rows reference, in first-use order, so its size follows the batch rather than the chunk. Values that PLAIN or delta encodings store are added without deduplication, so a dictionary can hold equal entries. A null row has index 0, and a batch whose rows are all null has one empty entry. The views of a dictionary field are valid until the next `next()`, as the rest of the batch is. An exported array keeps its own indices and dictionary until it is released.
- Errors for `dictionary_fields`: `InvalidOptions` when a field is listed twice, is not selected, or when `max_rows` exceeds 2^31 - 1; `ColumnOutOfRange` when a field is out of range; `DictionaryUnsupported` when a field is nested, not flat, or not a byte array. Both fail at `init`. Numeric, decimal, and fixed-length dictionaries, and dictionaries inside nested fields, are not provided.
- `view_fields` lists top-level field indices with the same rules as `dictionary_fields`: each must be selected, be a flat BYTE_ARRAY leaf, and not be a dictionary field. Its values are exported as `utf8_view` (`vu`) for an annotated UTF-8 field and `binary_view` (`vz`) otherwise, in the same stream with one schema. The array has a validity bitmap, a views buffer of 16 bytes per row, the batch's data buffer, and the variadic sizes buffer, in that order. A value of at most 12 bytes is stored in its view. A longer value keeps its first four bytes and refers to the data buffer at its offset. The data buffer is the decoded bytes of the batch's window, which the array adopts, so the views point into memory that the array owns. A null row has a zero-length view. The views of a view field are valid until the next `next()`, as the rest of the batch is. `next()` returns such a field as plain byte-array values, as it does without `view_fields`; the view layout is in the Arrow arrays only.
- `large_offsets` (default `false`) exports each byte-array field that is neither a dictionary nor a view, and each list, with 64-bit offsets: UTF-8 as `U`, binary as `Z`, and lists as `+L`. Maps keep 32-bit offsets, and dictionary and view arrays keep their layouts. The offsets are widened from the 32-bit values that a batch is assembled with, so one leaf's bytes in one batch still fit 32 bits (`OffsetOverflow` otherwise). The Arrow arrays take 4 more bytes per offset than `max_output_bytes` charges. The default output is unchanged.
- Errors for `view_fields`: `InvalidOptions` when a field is listed twice, is not selected, or is also in `dictionary_fields`; `ColumnOutOfRange` when a field is out of range; `ViewUnsupported` when a field is nested, repeated, or not a byte array. Both fail at `init`. Plain output is unchanged when `view_fields` is empty.
- An unrecognized logical annotation does not fail a read. The column reads its physical type, and a group with one is a struct. Arrow export follows the same rule.
- ENUM and JSON annotations read as UTF-8 strings, and BSON as binary, on a BYTE_ARRAY column; the converted types ENUM, JSON, and BSON read the same way. VARIANT, GEOMETRY, GEOGRAPHY, FILE, and FINITE_VECTOR read their physical type, and a group with the VARIANT annotation is a struct. These annotations on another physical type fail with `InvalidSchema`.
- A UUID annotation on FIXED_LEN_BYTE_ARRAY(16) reads as fixed-size binary of 16 bytes (`w:16`). On any other physical type the column reads its physical type.
- An UNKNOWN annotation reads as an Arrow null array (`n`) of the column's rows, all null, with no validity buffer. A value present in the column fails with `InvalidMetadata`, and an UNKNOWN leaf under a repeated field fails with `UnsupportedNesting`.
- A root record that alone exceeds `max_output_bytes` fails with `OutputTooLarge`. No fragment of it is returned. A page that does not fit the decode budget fails with `DecodeTooLarge`. Bad options and repeated fields fail with `InvalidOptions`, out-of-range fields with `ColumnOutOfRange`, and row groups out of range with `RowGroupOutOfRange`, all at `init`.
- The defaults are 65,536 rows, 8 MiB of output per batch, 64 MiB per stored page, 64 KiB per header, and a decode budget of 64 MiB plus 4 MiB for each selected leaf. The 64 MiB base covers one page body at the default page limit. A leaf's share covers what the reader holds for it beyond that: the bodies of its other pages, its dictionary, and its window of one batch. The leaves of a row group are decoded in step, so the current page body of every selected leaf is held at once. A writer that stores a whole row group column in one page makes those bodies large; Pass `max_decode_bytes` to set the budget yourself when the pages are large.

Peak requested live bytes of a stream over a file source are bounded by:

```text
peak <= F + sum over selected leaves (S_l + H + L) + D + O

F   the footer bytes, at most max_footer_bytes, and the parsed footer, at most max_metadata_bytes
S_l stored bytes of the leaf's current page, at most max_stored_page_bytes
H   header buffer of the leaf, at most max_header_bytes
L   the record stream's state for the leaf: its page reader, two batches, and a view
D   max_decode_bytes: retained decode state of all leaves, the released storage
    kept for reuse, and the shared decode temporaries
    (index, level, and bitmap buffers, which the leaves take in turn), and the
    OffsetIndex locations and index bytes of the filtered leaves
O   copied rows of one batch, at most max_output_bytes, and their retained capacity
```

Adopted flat rows add nothing to `O`: an array that adopts a window keeps that window's buffers, capacity included, until it is released, and that memory is consumer-retained. The stream's next window is counted in `D`. The leaves share one stored-page buffer for the compressed version 1 pages and the dictionaries they read and do not keep, so the sum over `S_l` overstates that memory. A buffer source has `S_l = 0`. Consumer copies, allocator overhead, stack, and process memory are outside the bound.

A dictionary field is charged as its plain output plus 4 bytes per row, so `O` bounds it too. Its window keeps the indices and the cumulative byte offsets, 4 bytes per row each, and the window's dictionary, all in `D`. `D` also holds a map of 8 bytes per entry of the chunk dictionary and a table of 4 bytes per entry that a compaction keeps.

A view field is charged its plain output plus 12 bytes per row, since a view takes 16 bytes where a plain value takes its 4-byte offset, so `O` bounds it too. Its views are written when the array is built, 16 bytes per row and 8 bytes for the sizes buffer, in the array's block. The window that the array adopts is counted as for a plain byte-array field.

Each decompressed page body is decoded into a buffer that the reader keeps and reuses: it grows to the largest page of the leaf and is allocated from the reader's `gpa`. A large body is one allocation of its full size, made when the buffer first grows to it. The first touch of a fresh allocation faults its pages in, so a large body costs page faults across its length. An allocator that backs large buffers with huge pages and reuses freed memory cuts that cost: with glibc, `GLIBC_TUNABLES=glibc.malloc.hugetlb=1:glibc.malloc.mmap_threshold=33554432` faults the heap in 2 MiB units and serves blocks below 32 MiB from it rather than from fresh mappings. The bound counts requested bytes, not RSS, so huge-page faulting changes a process's RSS and leaves the bound as it is.

`nextArray()` returns the next batch as an owned Arrow struct array, with one child per selected field and the batch's rows. Flat leaves whose values Arrow stores as they are (booleans, byte arrays, and fixed-width values without conversion) are adopted: the array takes the leaf's decoded window, and the stream continues with a fresh one that holds the records the batch did not take. A view field is adopted in the same way, and its views are written into the array's block. Other leaves are copied. `nextArrow()` also returns the struct schema, and `arrowSchema()` returns the schema alone. Nested fields are rebuilt as `readRowGroup` builds them: standard structs, three-level lists, and maps. Unsupported annotations fail with their named errors. The output limits above bound each batch's logical size, and the array's memory is the block described in [Arrow exchange](#arrow-exchange). A failed `nextArray` leaves the stream failed, as a failed `next` does.

The options select fields by index; `reader.fieldIndex(name)` maps a top-level name to its index.

## Arrow exchange

`arrow.Export` pairs an array with its schema, as `readRowGroup` and `nextArrow` return it; `arrow.Array` is the array alone, as `nextArray` returns it.

`arrow.exportBatch(allocator, &batch, name)` transfers a flat spaced batch without copying its payload. The allocator must own the batch's buffers and remain valid until foreign release. On success the original batch is empty; on failure it is unchanged. Array and schema releases are independent and their descriptors may move.

`arrow.importArray(allocator, &array, &schema)` copies borrowed primitive C Data buffers, including sliced and unaligned input. It does not consume the producer's release responsibility. The caller guarantees readable pointers and extents for the duration of the call. Metadata validation cannot prove arbitrary pointer safety. Signed/unsigned integer imports preserve physical bits; binary/string imports preserve bytes, with 32-bit (`z`, `u`) or 64-bit (`Z`, `U`) offsets. The copied batch keeps 32-bit offsets, so a 64-bit array whose bytes in the batch pass 4 GiB fails with `OffsetOverflow`. Binary and UTF-8 view arrays (`vz`, `vu`) import as byte arrays: each value is copied from its view, inline or from the data buffer the view names, and a null slot is empty. Logical annotations are not stored in `ColumnChunk` and exports use physical signed numeric or binary schemas.

`arrow.exportRecordStream(records)` exports a `RecordBatchReader` as an Arrow C stream. Each `get_next` returns one owned struct array with one child per selected top-level field, and `get_schema` returns the struct schema. The stream takes ownership of `records`; on error the caller keeps it and must deinitialize it. Arrays and the schema release independently of the stream and the reader, in any order, and stay valid after both are destroyed. The allocator given to `RecordBatchReader.init` must outlive every returned array and schema. Calls on one stream must be serialized. A successful end returns an array with null `release`; it is distinct from an empty array.

The descriptors of an array and the buffers of its copied fields form one block. The adopted windows of its flat leaves are separate and owned by the array. When an array is released, its block and windows go back to the stream's pool, and the next batch reuses them when they are large enough. The pool keeps one block and at most one window per selected leaf, and only within the decode budget that the stream's own windows leave, so retained memory is that storage until the stream and every array from it are released. Once the stream is destroyed, released storage is freed instead of kept. A consumer that holds several arrays at once allocates storage for each. Consumer-retained arrays are outside the stream's limits.

These primitive interchange functions do not reinterpret logical annotations or reconstruct nesting. Arrow IPC is described in [Arrow IPC](#arrow-ipc). Nested struct arrays are imported for writing: `arrow.Records.init(allocator, &schema)` derives the Parquet shape of a struct schema, and `shredRow` writes one root record of a struct array into the leaf batches of `writer.Writer.appendLeaf`. `RecordWriter` is built on them, and its formats are listed under [Record writer](#record-writer). Dictionary and view arrays come from `RecordBatchReader` with `dictionary_fields` and `view_fields`, and their dictionaries and data buffers are part of each array. Struct arrays may hold view children, `vu` and `vz`, which the record writer takes as UTF-8 and binary; dictionary arrays are refused.

`readRowGroup(allocator, &reader, group)` returns an `arrow.Export` whose root is a struct array with aligned fields. It reads the row group as one `RecordBatchReader` batch and reconstructs standard structs, three-level lists, and maps, including null parents, empty containers, and nullable elements. Both functions fail with the `RowGroupError` set. The group budget is 1 GiB: the group's logical output and each of its stored pages are bounded by it, and its decode state by twice it. The stored pages of all selected leaves are held together, so their sum can exceed the budget by about one page per leaf. A group over the budget fails with `OutputTooLarge`, `PageTooLarge`, or `DecodeTooLarge` and returns no part of it; read such a group with `RecordBatchReader`, which returns it in batches. It maps signed/unsigned integers, UTF-8, dates, times, timestamps, Decimal128, FLOAT16, and INT96 timestamps to Arrow layouts. INT96 values must fit nanoseconds in `i64`; decimal precision must fit Decimal128. Unsupported annotations and legacy list shapes fail explicitly. Timestamp timezone names and arbitrary Arrow schema metadata are not restored; UTC-adjusted timestamps use `UTC`.

`readRowGroupFields(allocator, &reader, group, fields)` selects distinct top-level fields in the requested order and decodes only their physical leaves. Repeated indices fail with `InvalidSchema`. An empty selection returns the row count with no fields. Schema annotations are validated before projection, including annotations on excluded fields. It has the group budget of `readRowGroup`.

Record arrays and schemas own independent storage. Their allocator and its state must outlive every returned descriptor. They survive reader destruction and can be released in either order. A detached child remains alive if its original descriptor's release callback is cleared when it is moved. Calls that release descriptors sharing storage must be serialized. The returned tree is the whole row group, so it is not a fixed-memory API: for a group that does not fit the budget, use `RecordBatchReader`.

## Arrow IPC

`ipc.StreamWriter` and `ipc.FileWriter` write Arrow IPC streams and files from the schema and struct arrays that [Record writer](#record-writer) takes. `init(allocator, sink, schema, options)` borrows the `*std.Io.Writer` until `deinit`, reads the schema, and writes it at once. `writeArray(array)` writes one record batch and borrows the array for the call; a root struct with nulls fails with `InvalidArray`, since an IPC record batch has no row validity. `writeStream(stream)` writes every batch of an Arrow C stream and releases each array after it is written. `finish()` writes the end-of-stream marker, and for a file the footer, then flushes. `deinit()` frees storage only. A writer that fails is failed: no later call succeeds, and the output has no end or no footer.

`ipc.StreamReader.init(allocator, source, options)` reads a stream from a `*std.Io.Reader` that the caller keeps. `arrowSchema()` returns the schema as C Data descriptors, `nextArray()` returns the next batch as an owned struct array, and it returns null at the end. `ipc.exportStream(reader)` and `ipc.exportFileStream(file)` return an Arrow C stream that takes the reader or file, with the same lifetimes as `arrow.exportRecordStream`. `ipc.FileReader.openBuffer(allocator, bytes, options)` reads a file held in memory (a file-path reader is v0.2.0, so until then an IPC file must fit in memory): the magic and footer are checked first, then the messages are read in order, and nothing may follow the last one but the end-of-stream marker.

`WriterOptions.compression` (default `null`) sets the codec of every buffer: `.zstd` (one Zstandard frame per buffer, level 1) or `.lz4_frame` (one LZ4 frame per buffer). A buffer that does not shrink is stored as it is. Both codecs are the system libraries that page compression links.

`ReaderOptions` bounds the input. `max_message_metadata_bytes` (default 64 MiB) limits one message's metadata and the parsed schema fields, which are charged to it, and `max_message_body_bytes` (default 256 MiB) limits one message's body as stored and, for a compressed body, the decoded size of its buffers. The stored sizes are checked before the bytes are read, and the reader grows its buffers only as input arrives. A compressed body's stored bytes and its decoded buffers are held together while it decodes, so the peak of one message is up to twice `max_message_body_bytes`. The formula above covers the stream readers only; IPC peaks are these per-message bounds.

The reader returns one allocation per message body. The arrays of a batch point into it, and it is freed when the last of those arrays is released. Dictionary bodies are shared by every batch that uses them. The stream writer sends a dictionary before each record batch that uses one; the reader accepts a dictionary once and reuses it across batches. A file holds one dictionary per field, as the format requires: the file writer writes a field's first dictionary, writes none for a later batch whose dictionary is equal to it, and returns `DictionaryReplacement` for a later batch whose dictionary differs. The `RecordBatchReader` builds each batch's dictionary from the rows it holds (see `dictionary_fields`), so such batches usually need the stream format.

Sliced arrays are written as their values. A validity bitmap or offsets buffer that starts off a byte or zero boundary is rebased in the output, so a sliced array and the same values stored unsliced produce the same bytes.

Types written and read: boolean; integers of 8 to 64 bits, signed and unsigned; float16, float32, and float64; decimal128 and decimal256; fixed-size binary; binary and utf8 with 32-bit and 64-bit offsets; binary and utf8 views; date, time, and timestamp; list, large list, struct, and map; dictionary-encoded fields with integer indices. Not supported, and refused with `UnsupportedType`: null, duration, interval, union, fixed-size list, run-end encoding, list view, and delta dictionaries. A message without the continuation marker, the layout before format 0.15, is refused with `InvalidStream`.

The reader checks every message before its arrays are returned: flatbuffer offsets and vtables against the metadata, buffer extents against the body, offsets for monotonic order and their end against the child or data buffer, null counts against the validity bitmap, view references against the data buffers, and dictionary indices against the dictionary. A violation is a named error, and no partial batch is returned.

## Writing

`writer.Writer.init(allocator, sink, fields, options)` borrows a `*std.Io.Writer` and an immutable field list. Each writer keeps the allocator it was initialized with, which must outlive the writer; so does the allocator of `RecordWriter` and the IPC writers. It writes the leading magic. Primitive physical types, nullable values, fixed-width binary, and optional UTF-8 annotations are accepted. Nested and logical schemas use `initSchema` and `appendLeaf`, described below.

For ordered columns:

1. Call `beginRowGroup(rows)` with a positive row count.
1. Call `appendColumn(view)` as many times as needed for the current column.
1. Call `endColumn()` after exactly that many rows. Repeat in schema order.
1. Call `finish()` after all groups. This writes the footer and flushes the sink.

The footer's `created_by` is `zparq version X.Y.Z`, the package version that `zparq.version` also holds, so a reader can tell which release wrote a file. Written files are standard Parquet with no zparq-specific metadata: the footer holds no key-value metadata.

`writeBatch` is a convenience that writes one row group from aligned column views. Empty batches add no group. Finishing without groups produces an empty schema-valid file.

Appends borrow input only during the call and emit pages whose values are dictionary encoded or use the value encodings, in data page v1 by default. By default they emit pages immediately. Row and byte limits split larger appends; smaller appends can produce smaller pages. `coalesce_pages = true` copies small appends into one bounded pending page before encoding, reducing compressor resets at the cost of that extra buffer and copy. A dictionary column's pending page also ends before its values would take the dictionary past `max_dictionary_page_bytes`, so the dictionary passes the bound by at most one value. No full row-group value buffer is required. Defaults are 8192 rows and 1 MiB of uncompressed payload per page. Footer metadata grows with row groups and is capped separately. The footer limit also bounds a conservative serialization reservation.

`compression` (default `.uncompressed`) sets the codec of every page: uncompressed, Snappy, Gzip, Zstd, LZ4_RAW, Brotli, or LZ4 (codec 5, Hadoop framing with one frame per page). Gzip writes one libdeflate level-1 member per page. Zstd writes one frame per page from a context that is created on the first page and reused until `deinit`. Snappy and LZ4_RAW keep no state between pages. Each Brotli page creates its encoder state, because the library's stream API has no reset. The output buffer of a page is reserved from the codec's bound on its input before the page is compressed. `compression_level` sets the Zstd level (1 to 22, default 3) or the Brotli quality (0 to 11, default 4). A codec without a level refuses a value with `UnsupportedCompression`, and a value outside the range is `InvalidSchema`. LZ4 (codec 5) is written as one Hadoop frame per page, a big-endian input size and block size followed by one LZ4 block; LZ4_RAW is the format's successor and is the one to prefer. Page checksums (`checksums`, on by default) cover the stored bytes.

`page_version` (default `.v1`) selects the data page format. A v2 page stores its repetition and definition levels uncompressed, in front of the values, which are compressed alone. Its header records the byte lengths of the level sections, the null count, the row count, and whether the values are compressed, which is false for uncompressed output.

Dictionary encoding is chosen by `dictionary` (default `byte_arrays`). `byte_arrays` encodes BYTE_ARRAY columns; `all` also encodes the other types that have a dictionary form (INT32, INT64, FLOAT, DOUBLE, and FIXED_LEN_BYTE_ARRAY); `off` writes no dictionaries. BOOLEAN and INT96 are never dictionary encoded. A dictionary-encoded chunk starts with one PLAIN dictionary page, and its data pages hold RLE_DICTIONARY indices into it. The dictionary holds at most `max_dictionary_page_bytes` (default 1 MiB, the default of PyArrow and parquet-rs) of PLAIN bytes. The page that takes the dictionary past the bound stays dictionary encoded; every later page of the chunk uses the encoding below. Statistics and page indexes describe the values, so they do not change at the fallback. Until the dictionary is final, the writer holds the chunk's pages, so memory for a dictionary chunk grows with the pages before the fallback, or with the whole chunk when the dictionary never fills its bound.

Pages that are not dictionary encoded use the value encodings in `encodings`: `integer` (`delta_binary_packed` or `byte_stream_split`) for INT32 and INT64; `byte_array` (`delta_length_byte_array` or `delta_byte_array`) for BYTE_ARRAY; `float` (`byte_stream_split`) for FLOAT and DOUBLE; `fixed_len_byte_array` (`delta_byte_array` or `byte_stream_split`) for FIXED_LEN_BYTE_ARRAY; and `boolean` (`rle`) for BOOLEAN. The default is PLAIN for each. The delta encoders write blocks of 128 values in four miniblocks, and `delta_byte_array` shares each value's prefix with the previous value, for fixed-width values too. A page with one of these encodings is collected as PLAIN bytes and encoded when the page ends, so the writer holds one page of values at a time. After a dictionary fallback, the rest of the chunk uses the encoding named here, which is PLAIN by default.

Statistics and page indexes are on by default (`statistics = true`, `page_index = true`). Each column chunk carries its null count, its min and max when the column has a defined order, and for floats its NaN count. Min and max use the column order of the logical type: signed or unsigned integers, IEEE floats with NaN excluded and a zero minimum written as -0.0 and a zero maximum as +0.0, bytes compared unsigned and byte-wise for strings and binary, and signed big-endian for decimals. INT96 columns carry null counts only, and the footer then has no column orders. Each flat column chunk also gets a ColumnIndex and an OffsetIndex, written after the last row group and located from the chunk metadata. Repeated leaves have statistics but no page index, because their pages may begin inside a record. Setting both to `false` writes the same bytes as a writer without these fields.

`truncate_bounds` (default `null`) truncates byte-array bounds longer than that many bytes. The minimum keeps a prefix and the maximum keeps a prefix with its last byte raised; a truncated bound is marked inexact. `max_bound_bytes` (default 4096) omits any bound still longer than that. A chunk whose page bounds are missing has no ColumnIndex, but keeps its OffsetIndex. Bounds are computed while each page is encoded, and their retained bytes count against `max_footer_bytes`.

Validation before emission can leave a writer usable: `appendColumn` and `appendLeaf` check shape, nulls, row counts, and UTF-8 before they write, so a failed check leaves the writer usable. Once a group has begun, `writeBatch` fails the writer on any error, since earlier columns of the group may already be written. Errors once encoding or emission starts leave a writer failed. `finish` rejects incomplete groups and cannot be repeated. `deinit` frees resources and never performs fallible finalization. The caller owns destination cleanup and durability policy; flushing is not an fsync guarantee.

`writer.Writer.initSchema(allocator, sink, schema_nodes, options)` borrows a flattened Parquet schema and derives its leaf paths. Use `appendLeaf(&batch)` for each ordered leaf and `endColumn()` after the declared root row count. Batches must contain complete root records in spaced layout with the schema's definition/repetition levels. Pages can split repeated records; `max_page_rows` bounds level entries on this path. This path preserves nested schemas and the supported logical annotations, emits pages in the chosen page version and codec, with the same dictionary rule as `appendColumn`, and does not coalesce appends. ENUM, JSON, and BSON annotations take BYTE_ARRAY leaves, and ENUM and JSON values are checked as UTF-8. It writes the ConvertedType that matches each logical annotation, as readers that predate logical types look for it; a DECIMAL node without its own scale and precision takes them from the annotation. It does not buffer interleaved record batches into row groups. Its leaves get statistics; the page index is written only for flat leaves. Input batches and the borrowed schema must satisfy their documented shapes.

For small aligned primitive batches, use `writer.BufferedWriter.init(allocator, sink, fields, options)`, call `writeBatch(column_views)` repeatedly, then `finish()`. Appends copy the selected rows, so input can be reused immediately. Each view must describe the same logical rows; equal lengths are checked, while callers supply the matching row positions. Nested and dense batches are rejected. The immutable fields, names, and sink remain borrowed until `deinit()`. The wrapper owns its inner writer and buffers; keep stored options unchanged and operate through the wrapper's methods.

`BufferedWriterOptions` defaults to 65,536 rows and 64 MiB of conservative logical storage per group. The byte charge includes fixed values, variable payloads and offsets, and one validity byte per cell. Fixed buffers are reserved on the first nonempty append; capacities remain allocated for reuse. The limit excludes growth slack, allocator overhead, metadata, encoder buffers, and RSS. Appends can cross group boundaries, and several appends can form one group. `flush()` emits a partial group without finalizing the file. `finish()` emits the remaining group and footer; `deinit()` only frees storage. Shape, required-null, and UTF-8 rejection preserve buffered rows. Allocation, oversized-row, or emission errors leave the writer failed. Page and footer limits still apply when the group is emitted. `BufferedWriteError` includes `GroupTooLarge` for a row that cannot fit the group-byte limit.

### Record writer

`writer.RecordWriter.init(allocator, sink, schema, options)` writes Arrow struct rows as row groups. `schema` is an `arrow.Schema` whose root struct lists the top-level fields. Its nesting (structs, lists, maps) and its formats define the Parquet schema, which `init` derives and copies; the schema may be released after the call. The sink is borrowed until `deinit`.

- `writeArray(array)` buffers the root records of a struct array. The array is borrowed for the call. Input may be split at any record: a record never spans two row groups.
- `writeStream(stream)` consumes an Arrow C stream whose schema has the same shape. It releases each array after writing it and leaves the stream to the caller. `arrow.exportRecordStream` of a `RecordBatchReader` is such a stream.
- `flush()` ends the current row group early. `finish()` writes the last group and the footer, and cannot be repeated. `deinit()` frees storage only.
- A row group ends at `max_group_rows` root records or when the next record would take the buffered rows past `max_group_bytes`. A single record larger than `max_group_bytes` fails with `GroupTooLarge`. The defaults are 1,048,576 rows and 64 MiB, the row count of PyArrow's default group. Peak memory grows with the group size, and writing time per row does not change much with it.
- A UTF-8 field (`u`, `U`) or binary field (`z`, `Z`) can carry the annotation that its field metadata names under `ARROW:extension:name`: `arrow.json` (JSON, UTF-8), `parquet.enum` (ENUM, UTF-8), or `parquet.bson` (BSON, binary). A name that needs the other storage type fails with `InvalidSchema`; other names keep the storage type. ENUM and JSON values are checked as UTF-8.
- The `writer` field of `writer.RecordWriterOptions` is the `writer.WriterOptions` of the file writer: statistics, page limits, and checksums apply to every group.
- Any error fails the writer: no later call succeeds, and the file has no footer.

The logical byte charge counts two bytes per present definition or repetition level, the value width of each slot (byte arrays add four bytes of offset and their length), and one byte per nullable slot. The buffered rows never exceed `max_group_bytes` of that charge. Their buffers keep their capacity for the next group, which is memory outside the charge.

Accepted Arrow formats and the Parquet types they become:

- `b`: BOOLEAN
- `c`, `C`, `s`, `S`: INT32, INT(8 or 16, signed or unsigned)
- `i`, `I`: INT32, INT(32)
- `l`, `L`: INT64, INT(64)
- `e`: FIXED_LEN_BYTE_ARRAY(2), FLOAT16
- `f`, `g`: FLOAT, DOUBLE
- `tdD`: INT32, DATE
- `ttm`, `ttu`, `ttn`: TIME, millis, micros, nanos
- `ts{m,u,n}:ZONE`: INT64, TIMESTAMP; a zone makes it UTC-adjusted
- `u`, `U`: BYTE_ARRAY, STRING
- `z`, `Z`: BYTE_ARRAY
- `w:N`: FIXED_LEN_BYTE_ARRAY(N)
- `d:P,S`: FIXED_LEN_BYTE_ARRAY, DECIMAL(P, S)
- `+s`: group
- `+l`, `+L`: LIST, three levels
- `+m`: MAP, with a non-null key

Arrow nullability flags give the Parquet repetition: a child with the nullable flag is OPTIONAL. A null in a required child fails with `InvalidArray`. A zone name is not stored; the file records only that the instant is UTC. Time values are UTC-adjusted. Dictionary arrays, null arrays, and other formats fail with `UnsupportedFormat` at `init`.

