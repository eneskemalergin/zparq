# Changelog

Each release lists what changed. Before 1.0, a minor release may change the API; written files stay standard Parquet that other readers read back with the same values.

## 0.1.0

The first release.

### Reading

- Opens Parquet from a buffer or an open file, and reads whole column chunks, page-by-page column cursors, or `RecordBatchReader` batches of whole records over selected top-level fields, nested fields included.
- Decodes PLAIN, dictionary, Boolean RLE, level RLE and bit packing, BYTE_STREAM_SPLIT, DELTA_BINARY_PACKED, DELTA_LENGTH_BYTE_ARRAY, and DELTA_BYTE_ARRAY pages, data pages v1 and v2, uncompressed or compressed with Snappy, Gzip, Zstd, LZ4_RAW, LZ4 (Hadoop framing), or Brotli.
- A `filter` skips row groups by their statistics and pages by the page index; it returns the candidate rows, not a filtered result.
- Reads JSON and ENUM columns as UTF-8 strings, BSON as binary, UUID as 16-byte fixed-size binary, and UNKNOWN as Arrow nulls; other annotations it does not convert read as their physical type.
- `Reader.findColumn` finds a leaf column by its dotted path, such as `point.x`.

### Writing

- Writes Parquet from column views, nested Parquet schemas, or Arrow struct arrays (`RecordWriter`).
- `Writer.initSchema` writes JSON, ENUM, and BSON annotations on byte-array leaves.
- Encodes dictionary, delta, BYTE_STREAM_SPLIT, and Boolean RLE pages with PLAIN fallback, data pages v1 or v2, uncompressed or compressed with Snappy, Gzip, Zstd, LZ4_RAW, LZ4 (Hadoop framing), or Brotli.
- Writes column statistics, the ColumnIndex and OffsetIndex, and page checksums by default; `created_by` is `zparq version 0.1.0`.

### Arrow

- Exports record batches as Arrow C Data arrays or an Arrow C stream; flat columns adopt their decoded buffers without a copy.
- Dictionary arrays (`dictionary_fields`), UTF-8 and binary view arrays (`view_fields`), and 64-bit offset arrays (`large_offsets`) on request.
- Imports primitive C Data arrays, view arrays, and 64-bit offset arrays, and nested struct arrays for writing.
- Reads and writes Arrow IPC streams and files, with Zstd and LZ4 frame bodies.

### Limits

- Every buffer it keeps has a named limit: stored pages, page headers, decoding, returned output, parsed footer metadata, page indexes, and buffered row groups. Defaults bound hostile input; each limit can be raised by its option, and a refusal names the limit.
- A record that does not fit the output limit fails whole; it is never returned in fragments.

### Supported setup

- Zig 0.16.0 or 0.17.1, on Linux x86_64. Single-threaded; parallelism belongs to the caller.
- Links the system libzstd, libdeflate, libbrotlidec and libbrotlienc, and liblz4; compiles snappy 1.2.2 in by default (`-Dsnappy=system` links libsnappy instead).

### Not supported

- Parquet modular encryption (refused with a named error), the ALP encoding and Boolean dictionaries (refused with `UnsupportedEncoding`), LZO, and Zstd dictionary-dependent frames.
- Bloom filters are ignored on read and not written.
- Arrow IPC files are read from memory, not from a file path.
- Targets other than Linux x86_64.
