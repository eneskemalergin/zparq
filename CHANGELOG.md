<!-- markdownlint-disable MD024 -->

# Changelog

All notable changes to zparq are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project follows [Semantic Versioning](https://semver.org/). Each version starts with a short summary, followed by its changes grouped by type, each led by the area it touches. Until 1.0, a minor version may change the API, and every breaking change is listed under its version. Files written by any version stay standard Parquet that other readers read back with the same values.

## [Unreleased]

### Added

- **Reading rows by range:** `RecordBatchReader` takes `rows`, ranges of rows of a row group, and `selectRows` moves an open stream to others. A page index finds them, a page that is open is read on, and a chunk's dictionary is kept. `batchRange` gives the rows of the last batch, which a filter makes hard to count. `gather` fills batches from many ranges, so scattered rows come in full batches.
- **Single columns inside structs and lists:** `RecordBatchReaderOptions.columns` lists the leaf columns to read, and the rest of their fields is left out.
- **Key-value metadata:** `setKeyValue` on every writer stores a pair in the footer, at any time before `finish`.
- **Encodings by column:** `WriterOptions.columns` sets the encoding and the dictionary of single leaves by their path.
- **Page index for repeated columns:** every column with an order gets a ColumnIndex and an OffsetIndex. The pages of a repeated column then start at a record.
- **Row order:** `WriterOptions.sorting_columns` declares the columns the rows are sorted by, and `metadata.RowGroup.sorting_columns` gives those of a file.
- **Filters on columns inside structs:** a `predicate.Term` names a leaf by `column` in place of a top-level `field`, which is optional now.
- **Files inside files:** `openFileRegion` opens a Parquet file at an offset of another file, such as a member of an uncompressed ZIP archive.

### Changed

- **Arrow batches from `RecordBatchReader`:** a stream keeps one decoded window per column alive instead of two when each array is released before the next one is asked for, and each column gets its own released buffers back. Peak memory falls by 7 to 19% on the measured files, and reads are 3 to 11% faster with glibc's default settings.
- **Large Snappy pages:** a data page of 256 KiB or more in version 1, with PLAIN or dictionary values, is decompressed while its values are read, 128 KiB at a time for each column, so neither its stored nor its decompressed bytes are held whole. DuckDB stores a column's row group as one such page. The measured files of DuckDB are read with 9 to 33% of the memory that 0.2.0 takes and in 54 to 79% of its time. When such a page has no checksum and is damaged, the rows before the damage may come before the error. A `ColumnCursor` view of one has at most 8,192 rows. A dictionary page over 256 KiB is read from its file in pieces.
- **Large page bodies:** on Linux and with libc's allocator, zparq asks for huge pages for a decompressed page of 2 MiB or more. Files written by DuckDB read 10 to 15% faster with glibc's default settings.
- **Buffers of pages and dictionaries:** a dictionary is decompressed where it stays, and a buffer of a read is as large as its page, not up to half as large again. Files with compressed dictionaries are read with up to 30% less memory.
- **Dictionaries:** the writer looks up a block of values at a time, in a hash table of 4 bytes per slot, and all numbers of a page together. With a dictionary on every column, tables of numbers are written in about half the time, and the files are the same byte for byte.
- **Writing levels and indices:** runs of equal values are found 64 values at a time, and the rest is packed eight at a time, not a byte at a time. With a dictionary on every column, the measured tables are written in 5 to 16% less time, and the files are the same byte for byte.
- **Memory of `RecordWriter` and `BufferedWriter`:** they hold no rows. Each row is encoded as it arrives, a flat one straight from its Arrow array, and a page is compressed when it is full. Only finished pages wait for the end of a row group, and those of the first column just for their dictionary. With Snappy and a dictionary on every column, the measured tables are written with 5 to 55% of the memory that 0.2.0 takes and in 24 to 72% of its time. With the default settings, which do not compress, it is 24 to 95% of the memory and 32 to 63% of the time.
- **Where a dictionary ends:** a page of strings that takes its dictionary past `max_dictionary_page_bytes` ends at that row, so the dictionary passes the bound by one row's value and not by a page. One of numbers ends with the page that passes the bound, now also with `coalesce_pages`. In a column with a dictionary and an encoding of its own, a page of nulls alone is PLAIN. All other files are the same byte for byte.
- **Writing nested rows:** `RecordWriter` splits up to 1,024 rows at a time into columns, not one, and finds the end of most pages from counts of their entries. A file of a million nested events takes 44% less time to read and write again, and the files are the same byte for byte.
- **Reading lists:** an Arrow array takes the values of a list's elements over from the stream, as it does for a flat column, and the level buffers stay for the next batch. A file of a million nested events reads in 40% of the time that 0.2.0 takes, with 46% of its memory.
- **Snappy compression:** the hash table of each block is cleared 64 bytes at a time, not one. Writes with Snappy take 4 to 10% less time on the measured tables.
- **Clearing buffers:** null values and bitmaps are cleared 64 bytes at a time, not one. A table of mostly empty columns reads with 13% fewer instructions, and the benchmark files with up to 2.5% fewer.
- **UTF-8 checks:** strings are checked 32 bytes at a time when they are read and written. A file of English text with some other characters reads 25% faster.
- **Writer statistics:** the bounds of a page's numbers are taken over whole vectors, also where the column has nulls, and strings are compared by their first 16 bytes. Flat files are written 16 to 23% faster with statistics on, and the files are the same byte for byte.
- **Writer dictionaries:** strings of up to 16 bytes are matched as one integer, a value that its page already holds is not measured again, and a column's hash table starts small. Decimals and 8- and 16-bit integers are converted a column at a time. The files are the same byte for byte.
- **Nested reads:** repetition and definition levels are read 64 entries at a time into bit masks, from which rows, list offsets, and validity follow. Files of lists and structs read 26 to 36% faster.
- **Fewer file reads:** a small page is read together with its header, and a small column chunk whole. A file of a thousand columns takes a quarter of the reads and 5% less time.
- **Small packed values:** levels and dictionary indices of up to 4 bits are unpacked eight at a time from one load. Files of lists read 4% faster.
- **Decimals:** decimals of up to 8 bytes are widened to Arrow's 16 without a test for each value. A file with four such columns reads 3% faster.
- **Page checksums:** libdeflate computes them, for reading and writing. Uncompressed files whose pages carry checksums, as zparq writes them, read 3 to 7 times faster.

### Fixed

- **Filters on FLOAT columns:** `lt` and `gt` keep every row that matches the literal in double precision. A literal such as 0.1 was rounded to a FLOAT first, which dropped rows that PyArrow and DataFusion keep.
- **Lists inside null structs:** a nullable struct with a required list, map, or struct in it, some of whose rows are null, failed with `InvalidMetadata` when a list was below it. It reads now, and the children are absent with their struct.
- **Damaged runs:** a run of a value that is wider than its bit width fails with `CorruptPage`. In a page of booleans it read as values.
- **Checks before writing:** `appendColumn` and `appendLeaf` refuse a batch whose buffers hold less than it counts with `InvalidBatch`, and leave the writer usable. A page limit that a value of some column would never fit is refused by `init`, not by the first row.
- **Dictionary views written by `Writer`:** a view of `dictionary_fields` without nulls was written from the wrong buffers where the writer's own dictionary is off or has ended, which gave wrong values or a crash. It is written as its values.
- **Memory of footer metadata:** `setKeyValue` frees the value it replaces. An allocation that fails while a page index is written is reported as `OutOfMemory`, not as `WriteFailed`.
- **Data page v2 of repeated columns:** a page no longer splits a row, which the format forbids for version 2 pages.
- **Names inside maps:** `RecordWriter` names the parts of a map `key_value`, `key`, and `value`, as the format does, and not as the Arrow schema names them.
- **Long text in page headers:** the default of `max_header_bytes` is 16 MiB instead of 64 KiB, as in Arrow C++. Polars stores the smallest and largest text of each page whole in its header, so a file it wrote with texts over 32 KiB failed with `HeaderTooLarge`.
- **Files of fastparquet:** its pages end with eight zero bytes, which failed with `CorruptPage`, and its files without rows failed with `InvalidThrift`. Both read now. The tables of 10x Genomics Xenium are such files.
- **Damaged `BYTE_STREAM_SPLIT` pages:** a page whose value section is longer than its values fails with `CorruptPage`. It read as wrong numbers without an error.
- **Damaged Arrow IPC schemas:** a field whose children do not fit its type, such as an integer with one, fails with `InvalidSchema`. It was handed out as an Arrow schema that no consumer can use.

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
