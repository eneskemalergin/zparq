# Coverage

What zparq reads it is meant to write too, apart from the deprecated forms (PLAIN_DICTIONARY, BIT_PACKED) whose successors it writes. The tables below show where that holds today. A "no" is a named error when zparq meets the feature, never values read as something else ([Errors](Errors#zparq-does-not-support-it)); for an annotation the error comes when the column becomes Arrow arrays, since a plain column read returns the physical values. Bloom filters are the one exception: zparq ignores them.

## Physical types

| Type                   | Read | Write |
| ---------------------- | ---- | ----- |
| BOOLEAN                | yes  | yes   |
| INT32                  | yes  | yes   |
| INT64                  | yes  | yes   |
| INT96                  | yes  | yes   |
| FLOAT                  | yes  | yes   |
| DOUBLE                 | yes  | yes   |
| BYTE_ARRAY             | yes  | yes   |
| FIXED_LEN_BYTE_ARRAY   | yes  | yes   |

- Values keep their bits: a NaN, an infinity, and a negative zero come back as stored.
- INT96 chunks are written with null counts but no minimum or maximum. Converted to Arrow, INT96 reads as a timestamp in nanoseconds.

## Logical types

Reading a column gives physical values whatever the annotation. The annotation matters when values become Arrow arrays ([Arrow exchange](Arrow-Exchange#a-whole-row-group)) and when Arrow arrays become a file ([Writing files](Writing-Files#from-arrow)).

| Annotation              | To Arrow | From Arrow |
| ----------------------- | -------- | ---------- |
| signed INT              | yes      | yes        |
| unsigned INT            | yes      | yes        |
| STRING                  | yes      | yes        |
| DATE                    | yes      | yes        |
| TIME                    | yes      | yes        |
| TIMESTAMP               | yes      | yes        |
| DECIMAL                 | yes      | yes        |
| FLOAT16                 | yes      | yes        |
| LIST                    | yes      | yes        |
| MAP                     | yes      | yes        |
| legacy two-level lists  | no       | no         |
| ENUM                    | yes      | yes        |
| UUID                    | yes      | no         |
| JSON                    | yes      | yes        |
| BSON                    | yes      | yes        |
| INTERVAL                | no       | no         |
| VARIANT                 | physical | no         |
| GEOMETRY                | physical | no         |
| GEOGRAPHY               | physical | no         |
| FILE                    | physical | no         |
| FINITE_VECTOR           | physical | no         |

- ENUM and JSON read as UTF-8 strings, and BSON as binary. An ENUM, JSON, or BSON converted type reads the same way. ENUM and JSON are written from UTF-8 values, which are checked, and BSON from bytes. Arrow has no ENUM or BSON type, so an Arrow field names them with the extension `parquet.enum` or `parquet.bson`; JSON takes the Arrow extension `arrow.json`. A name that needs the other storage type fails with `error.InvalidSchema`, and so does an ENUM, JSON, or BSON annotation on a column that is not BYTE_ARRAY.
- VARIANT, GEOMETRY, GEOGRAPHY, FILE, and FINITE_VECTOR read their physical type. Their own meaning is not read yet, and a group with the VARIANT annotation is a struct.
- An unrecognized annotation does not fail a read. The column reads its physical type, and a group with one is a struct. Arrow export follows the same rule.
- A UUID annotation on FIXED_LEN_BYTE_ARRAY(16) reads as fixed-size binary of 16 bytes (`w:16`). On any other physical type the column reads its physical type.
- An UNKNOWN annotation reads as an Arrow null array (`n`) of the column's rows, all null, with no validity buffer. A value present in the column fails with `error.InvalidMetadata`, and an UNKNOWN leaf under a repeated field fails with `error.UnsupportedNesting`.
- `initSchema` writes the ConvertedType that matches each logical annotation, which readers that predate logical types look for. A DECIMAL node without its own scale and precision takes them from the annotation.

- DECIMAL converts to Decimal128 and must fit it; from Arrow, `d:P,S` with P up to 38 is written. TIMESTAMP keeps whether it is adjusted to UTC, but not a zone name.
- A schema may nest at most 64 levels deep; a deeper one fails at open with `SchemaTooDeep`.

## Encodings and codecs

| Encoding                 | Read        | Write |
| ------------------------ | ----------- | ----- |
| PLAIN                    | yes         | yes   |
| PLAIN_DICTIONARY         | yes         | no    |
| RLE_DICTIONARY           | yes         | yes   |
| RLE                      | yes         | yes   |
| BIT_PACKED               | levels only | no    |
| DELTA_BINARY_PACKED      | yes         | yes   |
| DELTA_LENGTH_BYTE_ARRAY  | yes         | yes   |
| DELTA_BYTE_ARRAY         | yes         | yes   |
| BYTE_STREAM_SPLIT        | yes         | yes   |
| ALP                      | no          | no    |

- PLAIN_DICTIONARY is the deprecated name of the same dictionary scheme; zparq writes RLE_DICTIONARY pages after a PLAIN dictionary page.
- A BOOLEAN column's dictionary pages, in either dictionary encoding, and ALP pages are refused with `UnsupportedEncoding`.
- BIT_PACKED is read only as the deprecated level encoding; as a value encoding it is refused.
- BYTE_STREAM_SPLIT is written for FLOAT, DOUBLE, INT32, INT64, and FIXED_LEN_BYTE_ARRAY. DELTA_BINARY_PACKED is written for INT32 and INT64, DELTA_LENGTH_BYTE_ARRAY and DELTA_BYTE_ARRAY for BYTE_ARRAY, and DELTA_BYTE_ARRAY also for FIXED_LEN_BYTE_ARRAY.

| Codec          | Read | Write |
| -------------- | ---- | ----- |
| UNCOMPRESSED   | yes  | yes   |
| SNAPPY         | yes  | yes   |
| GZIP           | yes  | yes   |
| ZSTD           | yes  | yes   |
| LZ4_RAW        | yes  | yes   |
| LZ4            | yes  | yes   |
| BROTLI         | yes  | yes   |
| LZO            | no   | no    |

- LZ4 is the deprecated Hadoop framing. A page is read as Hadoop frames when they account for all its bytes, and as one raw block otherwise. zparq writes one Hadoop frame per page; LZ4_RAW is the successor.
- Gzip and Zstd accept concatenated members and frames and check their content checksums. A Zstd frame that needs a dictionary is refused.
- Gzip pages are inflated by the system libdeflate, Zstd pages by libzstd, and Brotli pages by libbrotlidec, which holds the static dictionary of RFC 7932. A malformed or truncated Brotli stream, or bytes after its end, fails with `error.CorruptCompressedData`.
- An LZ4 block must follow the LZ4 end-of-block rule: it ends with at least five literals, as every LZ4 encoder writes it.

## Pages and metadata

| Feature             | Read          | Write       |
| ------------------- | ------------- | ----------- |
| data page v1        | yes           | yes         |
| data page v2        | yes           | yes         |
| dictionary page     | yes           | yes         |
| page CRC-32         | checked       | yes         |
| chunk statistics    | used to prune | yes         |
| ColumnIndex         | used to prune | flat leaves |
| OffsetIndex         | used to prune | flat leaves |
| bloom filter        | ignored       | no          |
| modular encryption  | no            | no          |
| external chunks     | no            | no          |

## Arrow formats

How each Arrow type moves: out of a Parquet file (through the record stream or `readRowGroup`), into one (through `RecordWriter`), and through Arrow IPC (both ways).

| Arrow type            | From Parquet | To Parquet | IPC |
| --------------------- | ------------ | ---------- | --- |
| boolean               | yes          | yes        | yes |
| 8 and 16-bit integers | yes          | yes        | yes |
| 32 and 64-bit integers| yes          | yes        | yes |
| float16               | yes          | yes        | yes |
| float32 and float64   | yes          | yes        | yes |
| utf8 and binary       | yes          | yes        | yes |
| large utf8 and binary | yes*         | yes        | yes |
| utf8 and binary views | yes          | yes        | yes |
| fixed-size binary     | yes          | yes        | yes |
| decimal128            | yes          | yes        | yes |
| decimal256            | no           | no         | yes |
| date32                | yes          | yes        | yes |
| time (ms to ns)       | yes          | yes        | yes |
| timestamp             | yes          | yes        | yes |
| list                  | yes          | yes        | yes |
| large list            | yes*         | yes        | yes |
| struct                | yes          | yes        | yes |
| map                   | yes          | yes        | yes |
| dictionary            | yes          | no         | yes |

- Views and dictionaries come out of Parquet only for flat byte-array fields named in `view_fields` and `dictionary_fields` ([Record batches](Record-Batches#byte-arrays-as-dictionaries-or-views)).
- `*` Large types come out of Parquet with the `large_offsets` option of `RecordBatchReader` ([Record batches](Record-Batches#as-arrow)); the default output keeps 32-bit offsets.
- Duration, interval, union, fixed-size list, run-end encoded, and list view arrays are refused everywhere. Null arrays are refused by `RecordWriter` and IPC; the one null array that Parquet produces is an UNKNOWN column. Delta dictionaries are refused in IPC.
- Arrow date64 and time32 in seconds are refused by `RecordWriter`; Parquet's TIME has no seconds unit.
- `arrow.importArray` copies one primitive array (booleans, 32 and 64-bit integers, floats, binary, UTF-8, and fixed-size binary) into a `ColumnChunk`.

## How it is checked

- **Unit tests** (`zig build test`, in Debug and in the fast release mode: `ReleaseFast` on Zig 0.16, `fast` on Zig 0.17) read small files written by PyArrow and DuckDB and compare them with values built by hand or taken from those writers, not from a zparq round trip. They need no Python, network, or corpus.
- **Independent readers.** The validation suite in the source repository compares every value, null, and level zparq reads with PyArrow and with parquet-rs, two decoders that share no code. Parquet files zparq writes are read back by PyArrow, DuckDB, and parquet-rs, and its Arrow IPC streams and files by PyArrow; all must hold the input's values.
- **The parquet-testing corpus.** Every file of Apache's parquet-testing repository, at a pinned commit, must keep the outcome recorded for it against parquet-rs: the same values for most files, and for the rest a named refusal, a file parquet-rs cannot read, or a recorded difference with its reason.
- **Damaged input.** Every byte of each small test file's pages is flipped in turn, and seeded campaigns damage copies of the corpus; every read must end in values or a named error, with no crash and no leaked byte. Every allocation is also failed in turn for the test files, and up to 40 per file for the corpus.
- **Real-world files.** A pinned corpus of files from different writers is streamed and compared, by value digests, peak memory, and time, with PyArrow, Arrow C++, parquet-rs, DuckDB, Polars, DataFusion, and ClickHouse.
