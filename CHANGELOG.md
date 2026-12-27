<!-- markdownlint-disable MD024 -->

# Changelog

All notable changes to zparq are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project follows [Semantic Versioning](https://semver.org/). Until 1.0, any version may change the API and how files are stored.

## [Unreleased]

## [0.4.0] - 2026-12-26

A program can read and write the rows of a table as Zig structs, without describing a schema. zparq also refuses no valid file, row, or value for its size any more, and reads ALP pages and the lists and maps of older writers. Values are the same as in 0.3.0, except where a fault below is fixed. Code that sets an option for a limit needs an edit before it compiles.

Three changes need action:

- **Remove the options for limits from your code.** Nothing valid is refused for its size any more, so they are gone. A program that needs a ceiling on memory passes an allocator that has one, and gets `OutOfMemory`.
  - `ReaderOptions` loses `max_footer_bytes`, `max_index_bytes`, `max_uncompressed_page_bytes`, `max_header_bytes`, `max_chunk_bytes`, `max_decode_bytes`, and `limits`, whose `max_nesting` is an option of its own.
  - Cursors and record batches lose `max_stored_page_bytes`, `max_header_bytes`, and `max_decode_bytes`.
  - `WriterOptions` loses `max_row_groups` and `max_footer_bytes`.
  - `ipc.StreamReader.init` and `ipc.FileReader.openBuffer` take no options.
  - The errors `BodyTooLarge`, `DecodeTooLarge`, `GroupTooLarge`, `HeaderTooLarge`, `IndexTooLarge`, `MetadataTooLarge`, and `OutputTooLarge` are gone with them.
- **Read again the FIXED_LEN_BYTE_ARRAY columns that arrow-rs wrote from Arrow dictionaries.** arrow-rs up to 60.0.0 stored a length before each of their values, and versions 0.1.0 to 0.3.0 of zparq could take those lengths for values, without an error.
- **Read again, as Arrow data, the files whose lists have no LIST annotation.** The Protocol Buffers writer of parquet-java stores repeated fields so by default. Versions 0.1.0 to 0.3.0 gave the elements in place of the lists where every row had exactly one, and failed with `InvalidMetadata` otherwise.

### Added

- **Tables of Zig structs** (`writer.TableWriter`, `TableReader`): a program names a struct, and zparq writes rows of it to a file, or reads them from one. Every field is a column, with the lists and structs inside it.
  - The writer takes rows one by one, as slices, or as slices of their columns.
  - The reader finds the columns by name, in any order. A field may have a wider type than its column, and one with a default value may have no column.
  - Dates, times, decimals, and maps have no field type yet, so a table with such columns is written with a `RecordWriter`.
- **ALP pages**: zparq reads FLOAT and DOUBLE columns in this encoding, which parquet-rs 60 can write.
- **Older lists and maps** (`readRowGroup`, `RecordBatchReader`): zparq reads the forms of older writers by the rules of the format.
  - Lists stored in two levels are read. The Avro writer of parquet-java still stores them so by default.
  - A group with the annotation MAP_KEY_VALUE is a map, and a map without values is a list of its keys.
- **Linux on ARM64**: zparq is tested as an ARM64 program too, under the emulator QEMU. It reads the same values as on x86-64, and writes uncompressed and Snappy files that are the same byte for byte.

### Changed

- **Large files and values**: the default limits refused the spectral libraries that DIA-NN 2 saves, which have one page for each column, and these are read now.
  - A record larger than `max_output_bytes` comes in a batch of its own, a value larger than `max_page_bytes` is written on a page of its own, and a row larger than `max_group_bytes` in a row group of its own.
  - A damaged page that states more bytes than its codec can make of the stored ones fails with `DecompressedSizeMismatch`, before any memory is set aside.
- **Version 2 pages** (`page_version`): a page that the codec does not make smaller is stored without it, so files of version 2 pages can be a little smaller. DuckDB 2.0.1 fails on empty pages that are compressed with the old LZ4 codec, and reads these.

### Fixed

- **Lists without an annotation** (`readRowGroup`, `RecordBatchReader`): a repeated field outside a LIST or a MAP is a list, and so is a column that has the older annotation LIST beside one that zparq does not know, such as FINITE_VECTOR.
- **Fixed-width bytes stored with lengths**: a FIXED_LEN_BYTE_ARRAY column whose pages hold a length before each value gives the values without the lengths, whatever the encoding of the page.
- **Empty arrays in Arrow IPC** (`ipc.StreamReader`, `ipc.FileReader`): a text or list array without entries may come without its offsets, as some writers send it. Before, reading it failed with `InvalidArray`.
- **Damaged dictionary pages**: a dictionary page of fixed-width values that holds more than its entries fails with `CorruptPage`. Before, zparq ignored the rest. Eight zero bytes stay allowed, since fastparquet 0.0.6 to 0.6.3 wrote them after every dictionary.

## [0.3.0] - 2026-12-17

zparq reads ranges of rows and single nested columns, opens Parquet files inside other files, and compresses the files that it writes. Reading and writing take less time and less memory. Values are the same as in 0.2.0, except where a fault below is fixed. Some names and errors changed, so code may need edits before it compiles.

Six changes need action:

- **Write files again that hold a dictionary view.** Versions 0.1.0 and 0.2.0 wrote wrong values without an error when `Writer` got a view of one of `dictionary_fields` without nulls, and its own dictionary was off or had passed `max_dictionary_page_bytes`.
- **Read again what a filter with `lt` or `gt` selected from a FLOAT column.** Versions 0.1.0 and 0.2.0 rounded the literal to FLOAT first, so they could leave out rows that match it in double precision.
- **Write files again that got shortened statistics (`truncate_bounds`).** Versions 0.1.0 and 0.2.0 shortened some bounds to values that their column cannot hold. PyArrow aborts on those of a FIXED_LEN_BYTE_ARRAY column that is wider than the limit, and raises an error on text that ends inside a character.
- **Set the codec and the dictionaries if a reader relies on how files are stored.** Files are compressed with Zstd now, and columns have a dictionary where it pays, numbers included. Set `compression` to `.uncompressed` and `dictionary` to `.byte_arrays` for the codec and the encodings of 0.2.0.
- **Rename what has another name now, and look at the errors that code handles by name.** Each thing in the API has one name now, and each condition one error.
  - `RowGroupError` is `RecordBatchError`, `metadata.ColumnChunk` is `metadata.ColumnMetaData`, and the error `UnsupportedFormat` is `UnsupportedType`.
  - `PhysicalType`, `LogicalType`, `ConvertedType`, `Repetition`, `Encoding`, and `Codec` are at the top of the module alone, and no longer in `metadata` too.
  - An option that zparq refuses, or a field listed twice, gives `InvalidOptions`, not `InvalidSchema` or `UnsupportedCompression`. A footer past the limit of a writer gives `FooterTooLarge`, and a schema past `max_schema_elements` gives `MetadataTooLarge`.
- **Remove the build option `snappy`.** A build that still passes it stops with an error.

### Added

- **Parts of a file** (`RecordBatchReader`):
  - `rows` and `selectRows` read ranges of rows, and `gather` fills whole batches from scattered ones. `batchRange` tells which rows the last batch holds.
  - The option `columns` takes some of the columns inside a struct or a list and leaves out the others.
  - A filter names a column inside structs with `column`, in place of a top-level `field`.
- **Files inside files** (`openFileRegion`): a Parquet file opens at an offset of another file, such as a member of an uncompressed ZIP archive.
- **Metadata** (`setKeyValue`, `WriterOptions.sorting_columns`): every writer stores pairs of text in the footer, and can declare the columns that the rows are sorted by.
- **Settings by column** (`WriterOptions.columns`): single columns can have an encoding, a dictionary, a codec, and a level of their own.
- **Smallest encodings** (`WriterOptions.encodings`): with `.auto`, each column chunk gets the encoding of its type that makes it smallest. Files with timestamps, counters, or sorted keys shrink most. Some readers do not know every encoding, so it can be set for integers, floats, or strings alone.
- **Page index in lists and maps** (`WriterOptions.page_index`): the columns inside them have one too, and each of their pages starts with a new row.
- **Whole columns** (`Writer.appendLeaf`): every `Writer` takes them. Before, only one from `initSchema` did.
- **Null count** (`ColumnChunk.nullCount`): it gives the number of entries without a value, as the format counts them.

### Changed

- **Speed and memory** (`RecordBatchReader`, `RecordWriter`, `BufferedWriter`): reading and writing take less time and less memory, most of all for files from DuckDB, for lists and structs, for Snappy pages, for delta encodings, for pages with checksums, and for writes with a codec.
- **Compression** (`WriterOptions.compression`): the default is Zstd at level 3. Files are much smaller than without a codec, and take longer to write and to read.
- **Dictionaries** (`WriterOptions.dictionary`): with the new default `.auto`, a column chunk has a dictionary only as long as that makes it smaller. A dictionary of strings no longer passes `max_dictionary_page_bytes` by a whole page.
- **Large Snappy pages** (`RecordBatchReader`, `ColumnCursor`): a damaged page of 128 KiB or more without a checksum can give the rows before the damage first, and then the error. A view of a page of that size has at most 4,096 rows.

### Removed

- **Snappy library**: zparq reads and writes Snappy itself, so a build no longer downloads the library or compiles C++.
- **Internals among the public names**: `arrow.Records` and five functions of `metadata` are gone, none of which was documented: `parse`, `buildColumns`, `parseStatistics`, `convertedOf`, and `findColumn`.

### Fixed

- **Values and statistics**: dictionary views are written as their values, filters on FLOAT columns keep every row that matches in double precision, and shortened statistics stay valid.
- **Files that failed to read**:
  - Files with a required list or map inside a nullable struct failed with `InvalidMetadata` when the struct was null in some rows.
  - Files with a null column inside a list or a map failed with `UnsupportedNesting`. PyArrow writes such a column when all of its lists are empty.
  - Files that DuckDB wrote as version 2 failed with `CorruptPage` when neighboring 32-bit numbers were more than 2,147,483,647 apart, or an unsigned column began with a number above that.
  - Files of fastparquet, such as the tables of 10x Genomics Xenium, failed with `CorruptPage`, and those without rows with `InvalidThrift`.
  - Files that Polars wrote with texts over 32 KiB failed with `HeaderTooLarge`. The default of `max_header_bytes` is 16 MiB now, not 64 KiB.
- **Damaged files**: pages with broken runs, and `BYTE_STREAM_SPLIT` pages that are too long, fail with `CorruptPage`. Before, they could give wrong values. An Arrow IPC schema with a field whose children do not fit its type fails with `InvalidSchema`.
- **Written files**:
  - A version 2 page no longer splits a row of a repeated column, which the format forbids.
  - `RecordWriter` names the parts of a map `key_value`, `key`, and `value`, as the format does, and not as the Arrow schema names them.
  - With `page_index` and without `statistics`, a file states in which order its page bounds are, so readers can use them.
- **Arrow arrays of a read** (`RecordBatchReader`, `readRowGroup`):
  - Required fields inside null structs have no nulls, as the schema says. Before, PyArrow refused to cast such a struct.
  - A null array comes without a buffer, as the Arrow format asks.
- **Broken input to the writers**: a batch or an Arrow array with fewer values than it counts, offsets that go back, and text that is not UTF-8 fail with `InvalidBatch` or `InvalidArray`. Before, some of them were read past their end or written as they were.

## [0.2.0] - 2026-11-26

Faster column cursors and nested writes, float statistics in IEEE 754 total order, example programs, and fixes across reading, writing, and Arrow input. Two changes can stop code from compiling, both under Changed: typed value slices may be unaligned, and `ColumnView.copy` has a wider error set.

### Added

- **Float statistics in IEEE 754 total order:**
  - FLOAT, DOUBLE, and FLOAT16 columns are written with the `IEEE_754_TOTAL_ORDER` column order: -0.0 sorts below +0.0, and NaN is left out of the bounds unless every value is NaN.
  - Filters prune the row groups and pages of FLOAT and DOUBLE columns whose statistics use that order, as they prune `TYPE_ORDER` ones.
- **Example programs:** `examples/` holds the programs behind the wiki's runs. `zig build examples` builds the Zig ones, and two Python scripts read their output back with PyArrow.
- **`ColumnChunk.valueBytes()`:** the bytes of the fixed-width value slots, whether the batch holds them or reads them in place from a page.
- **`metadata.Column.list_definition_levels`:** the definition level of each repeated node on a leaf's path.

### Changed

- **Breaking:**
  - `ColumnChunk.values(T)` and `ColumnView.values(T)` return `[]align(1) const T`, since a value read in place from a page may be unaligned. A caller that stores the result as `[]const T` changes its type.
  - `ColumnView.copy` also fails with `UnsupportedPhysicalType`, for a batch whose physical type has no value layout. A caller that names its error set adds it.
- **Speed:**
  - A column cursor reads the values of a PLAIN fixed-width page in place, without a copy, when every row of the view holds a value: a required INT64 column streams in 0.67 of the time it took from a buffer and 0.85 from a file.
  - `RecordWriter` writes each nested leaf's pages from its PLAIN values, without a second pass over them: nested files write in 0.85 to 0.92 of the time.
- **Record writer errors:** an Arrow C stream that reports status 12 fails with `OutOfMemory` instead of `StreamFailed`, as the IPC writer does.

### Fixed

- **Reading:**
  - A filtered read of a chunk whose first page is an index page skips that page; it failed with `CorruptPage`.
  - A page of a repeated leaf whose records differ from the rows its OffsetIndex gives is refused with `CorruptPage`; its values were paired with the wrong rows.
  - Levels that add an element to a null or empty list are refused with `CorruptPage`; a damaged page without a checksum could read as lists the file never held.
  - The IPC reader keeps each map's keys-sorted flag; it marked every map as sorted.
- **Writing:**
  - `Writer.appendLeaf` refuses the same levels in a batch with `InvalidBatch`.
  - Decimal statistics keep their bounds whole, since a truncated decimal bound could make a filter skip valid rows; `truncate_bounds` shortens only byte-array bounds.
  - `Writer.initSchema` requires FIXED_LEN_BYTE_ARRAY(2) for FLOAT16 and FIXED_LEN_BYTE_ARRAY(16) for UUID, and refuses other physical types for them.
  - A column with no defined order, such as a BOOLEAN annotated UNKNOWN, writes no minimum or maximum.
- **Arrow input:**
  - The IPC writer checks offsets, child pointers, and view arrays before it writes them, and refuses malformed input as `InvalidArray` or `InvalidSchema`.
  - Importing views checks the 32-bit offset range before it copies a value, and every byte position read from a foreign array is a checked product.
- **Limits:** the decode budget (`max_decode_bytes`) refuses later charges after a release of bytes it never charged, instead of raising its limit.
- **Docs:** the API reference and the wiki match the code; the decode budget leaves out the stored page, which `max_uncompressed_page_bytes` bounds, and `ColumnView.copy` lists both of its errors.

## [0.1.0] - 2026-11-15

The first release: a Zig library that reads and writes Apache Parquet and exchanges Arrow data, with a named limit on every buffer it keeps and a named error, never plausible values, for a file it cannot read correctly.

- **Supported setup:** Zig 0.16.0 or 0.17.1 on Linux x86_64, single-threaded; parallelism belongs to the caller. It links the system libzstd, libdeflate, libbrotlidec and libbrotlienc, and liblz4, and compiles snappy 1.2.2 in by default (`-Dsnappy=system` links libsnappy instead).
- **Not supported:**
  - Parquet modular encryption (refused with a named error), the ALP encoding and BOOLEAN dictionaries (refused with `UnsupportedEncoding`), LZO, and Zstd frames that need a dictionary.
  - Bloom filters are ignored on read and not written.
  - Arrow IPC files are read from memory, not from a file path.
  - Targets other than Linux x86_64.

### Added

- **Reading:**
  - Opens Parquet from a buffer or an open file, and reads whole column chunks, page-by-page column cursors, or `RecordBatchReader` batches of whole records over selected top-level fields, nested fields included.
  - Decodes PLAIN, dictionary, BOOLEAN RLE, level RLE and bit packing, BYTE_STREAM_SPLIT, DELTA_BINARY_PACKED, DELTA_LENGTH_BYTE_ARRAY, and DELTA_BYTE_ARRAY pages, data pages v1 and v2, uncompressed or compressed with Snappy, Gzip, Zstd, LZ4_RAW, LZ4 (Hadoop framing), or Brotli.
  - A `filter` skips row groups by their statistics and pages by the page index; it returns the candidate rows, not a filtered result.
  - Reads JSON and ENUM columns as UTF-8 strings, BSON as binary, UUID as 16-byte fixed-size binary, and UNKNOWN as Arrow nulls. VARIANT, GEOMETRY, GEOGRAPHY, FILE, and unrecognized annotations read as their physical type; INTERVAL fails with `UnsupportedLogicalType`.
  - `Reader.findColumn` finds a leaf column by its dotted path, such as `point.x`.
- **Writing:**
  - Writes Parquet from column views, nested Parquet schemas, or Arrow struct arrays (`RecordWriter`).
  - `Writer.initSchema` writes JSON, ENUM, and BSON annotations on byte-array leaves.
  - Encodes dictionary, delta, BYTE_STREAM_SPLIT, and BOOLEAN RLE pages with PLAIN fallback, data pages v1 or v2, uncompressed or compressed with Snappy, Gzip, Zstd, LZ4_RAW, LZ4 (Hadoop framing), or Brotli.
  - Writes column statistics, the ColumnIndex and OffsetIndex of flat columns, and page checksums by default; `created_by` is `zparq version 0.1.0`.
- **Arrow:**
  - Exports record batches as Arrow C Data arrays or an Arrow C stream; flat columns adopt their decoded buffers without a copy.
  - Dictionary arrays (`dictionary_fields`), UTF-8 and binary view arrays (`view_fields`), and 64-bit offset arrays (`large_offsets`) on request.
  - Imports primitive C Data arrays, view arrays, and 64-bit offset arrays, and nested struct arrays for writing.
  - Reads and writes Arrow IPC streams and files, with Zstd and LZ4 frame bodies.
- **Limits:**
  - Every buffer it keeps has a named limit: stored pages, page headers, decoding, returned output, parsed footer metadata, page indexes, and buffered row groups. Defaults bound hostile input; each limit can be raised by its option, and a refusal names the limit.
  - A record that does not fit the output limit fails whole; it is never returned in fragments.
