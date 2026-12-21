# Coverage

This page is the support matrix: what zparq reads and writes, by physical type, logical annotation, encoding, codec, page feature, and Arrow type. A "no" is a named error when zparq meets the feature, never values read as something else ([Errors](Errors#zparq-does-not-support-it)). Bloom filters are the one storage feature zparq skips without reading.

## Physical types

| Type                 | Read | Write |
| -------------------- | ---- | ----- |
| BOOLEAN              | yes  | yes   |
| INT32                | yes  | yes   |
| INT64                | yes  | yes   |
| INT96                | yes  | yes   |
| FLOAT                | yes  | yes   |
| DOUBLE               | yes  | yes   |
| BYTE_ARRAY           | yes  | yes   |
| FIXED_LEN_BYTE_ARRAY | yes  | yes   |

- Values keep their bits: a NaN, an infinity, and a negative zero come back as stored.
- INT96 chunks are written with null counts but no minimum or maximum. Converted to Arrow, INT96 reads as a timestamp in nanoseconds.

## Logical types

Reading a column gives physical values, whatever the annotation. The annotation matters when values become Arrow arrays ([Arrow exchange](Arrow-Exchange#a-whole-row-group)) and when Arrow arrays become a file ([Writing files](Writing-Files#from-arrow-recordwriter)).

| Annotation             | To Arrow | From Arrow |
| ---------------------- | -------- | ---------- |
| signed INT             | yes      | yes        |
| unsigned INT           | yes      | yes        |
| STRING                 | yes      | yes        |
| DATE                   | yes      | yes        |
| TIME                   | yes      | yes        |
| TIMESTAMP              | yes      | yes        |
| DECIMAL                | yes      | yes        |
| FLOAT16                | yes      | yes        |
| LIST                   | yes      | yes        |
| MAP                    | yes      | yes        |
| legacy two-level lists | yes      | no         |
| ENUM                   | yes      | yes        |
| UUID                   | yes      | no         |
| JSON                   | yes      | yes        |
| BSON                   | yes      | yes        |
| INTERVAL               | no       | no         |
| VARIANT                | physical | no         |
| GEOMETRY               | physical | no         |
| GEOGRAPHY              | physical | no         |
| FILE                   | physical | no         |
| FINITE_VECTOR          | as LIST  | no         |

- ENUM and JSON read as UTF-8 strings, and BSON as binary. They are written from UTF-8 values, which are checked, and from bytes. Arrow has no ENUM or BSON type, so an Arrow field names them with the extension `parquet.enum` or `parquet.bson`; JSON takes `arrow.json`. An ENUM, JSON, or BSON annotation on a column that is not BYTE_ARRAY fails with `error.InvalidSchema`.
- Lists and maps of older writers are read by the format's rules for them:
  - A LIST in two levels has elements that are never null. The Avro writer of parquet-java stores lists so by default.
  - A repeated field outside a LIST or a MAP is a list, in which neither the list nor its elements are null. The Protocol Buffers writer of parquet-java stores lists so by default.
  - MAP_KEY_VALUE counts as MAP, and a MAP without values is a list of its keys.
- VARIANT, GEOMETRY, GEOGRAPHY, and FILE read their physical type. Their own meaning is not read yet, and a group with the VARIANT annotation is a struct.
- An unrecognized annotation does not fail a read. The older ConvertedType counts where the file has one beside it, which makes a FINITE_VECTOR column a list. Without one, the column reads its physical type, and a group is a struct. Arrow export follows the same rule.
- A UUID annotation on FIXED_LEN_BYTE_ARRAY(16) reads as fixed-size binary of 16 bytes (`w:16`). On any other physical type the column reads its physical type.
- An UNKNOWN annotation reads as an Arrow null array (`n`) of the column's rows, all null, with no validity buffer. Inside a list or a map it has a null for each element. A value present in the column fails with `error.InvalidMetadata`.
- `initSchema` writes the ConvertedType that matches each logical annotation, which readers that predate logical types look for. A DECIMAL node without its own scale and precision takes them from the annotation.

## Encodings and codecs

| Encoding                | Read        | Write |
| ----------------------- | ----------- | ----- |
| PLAIN                   | yes         | yes   |
| PLAIN_DICTIONARY        | yes         | no    |
| RLE_DICTIONARY          | yes         | yes   |
| RLE                     | yes         | yes   |
| BIT_PACKED              | levels only | no    |
| DELTA_BINARY_PACKED     | yes         | yes   |
| DELTA_LENGTH_BYTE_ARRAY | yes         | yes   |
| DELTA_BYTE_ARRAY        | yes         | yes   |
| BYTE_STREAM_SPLIT       | yes         | yes   |
| ALP                     | yes         | no    |

- PLAIN_DICTIONARY is the deprecated name of the same dictionary scheme. zparq writes RLE_DICTIONARY pages after a PLAIN dictionary page.
- A BOOLEAN column's dictionary pages, in either dictionary encoding, are refused with `UnsupportedEncoding`.
- ALP stores FLOAT and DOUBLE values as decimal numbers. zparq gives them back bit for bit. parquet-rs 60 writes such pages, PyArrow 27 reads them, and DuckDB 2.0 does neither.
- arrow-rs up to 60.0.0 stored a length before each value of a FIXED_LEN_BYTE_ARRAY column that came from an Arrow dictionary. zparq recognizes such pages, DELTA_LENGTH_BYTE_ARRAY ones included, and gives the values without the lengths. It does not write them.
- BIT_PACKED is read only as the deprecated level encoding. As a value encoding it is refused.
- Which encodings a writer uses, and for which types, is in [Codecs and encodings](Codecs-and-Encodings#encodings).

| Codec        | Read | Write |
| ------------ | ---- | ----- |
| UNCOMPRESSED | yes  | yes   |
| SNAPPY       | yes  | yes   |
| GZIP         | yes  | yes   |
| ZSTD         | yes  | yes   |
| LZ4_RAW      | yes  | yes   |
| LZ4          | yes  | yes   |
| BROTLI       | yes  | yes   |
| LZO          | no   | no    |

- LZ4 is the deprecated Hadoop framing. A page is read as Hadoop frames when they account for all its bytes, and as one raw block otherwise. zparq writes one Hadoop frame per page. LZ4_RAW is the successor.
- Gzip and Zstd accept concatenated members and frames, and check their content checksums. A Zstd frame that needs a dictionary is refused.
- Brotli pages are decoded with libbrotlidec, which holds the static dictionary of RFC 7932. A malformed or truncated Brotli stream, or bytes after its end, fails with `error.CorruptCompressedData`.

## Pages and metadata

| Feature            | Read          | Write       |
| ------------------ | ------------- | ----------- |
| data page v1       | yes           | yes         |
| data page v2       | yes           | yes         |
| dictionary page    | yes           | yes         |
| page CRC-32        | checked       | yes         |
| chunk statistics   | used to prune | yes         |
| ColumnIndex        | used to prune | yes         |
| OffsetIndex        | used to prune | yes         |
| sorting columns    | given         | as declared |
| key-value metadata | given         | yes         |
| bloom filter       | ignored       | no          |
| modular encryption | no            | no          |
| external chunks    | no            | no          |

## Arrow formats

How each Arrow type moves: out of a Parquet file (through the record stream or `readRowGroup`), into one (through `RecordWriter`), and through Arrow IPC (both ways).

| Arrow type             | From Parquet | To Parquet | IPC |
| ---------------------- | ------------ | ---------- | --- |
| boolean                | yes          | yes        | yes |
| 8 and 16-bit integers  | yes          | yes        | yes |
| 32 and 64-bit integers | yes          | yes        | yes |
| float16                | yes          | yes        | yes |
| float32 and float64    | yes          | yes        | yes |
| utf8 and binary        | yes          | yes        | yes |
| large utf8 and binary  | yes*         | yes        | yes |
| utf8 and binary views  | yes          | yes        | yes |
| fixed-size binary      | yes          | yes        | yes |
| decimal128             | yes          | yes        | yes |
| decimal256             | no           | no         | yes |
| date32                 | yes          | yes        | yes |
| time (ms to ns)        | yes          | yes        | yes |
| timestamp              | yes          | yes        | yes |
| list                   | yes          | yes        | yes |
| large list             | yes*         | yes        | yes |
| struct                 | yes          | yes        | yes |
| map                    | yes          | yes        | yes |
| dictionary             | yes          | no         | yes |

- Views and dictionaries come out of Parquet only for flat byte-array fields named in `view_fields` and `dictionary_fields` ([Record batches](Record-Batches#byte-arrays-as-dictionaries-or-views)).
- `*` Large types come out of Parquet with the `large_offsets` option of `RecordBatchReader` ([Record batches](Record-Batches#as-arrow)). The default output keeps 32-bit offsets.
- Duration, interval, union, fixed-size list, run-end encoded, and list view arrays are refused everywhere. They fail with `UnsupportedType`, and so do null arrays in `RecordWriter` and IPC. The null arrays that Parquet produces are UNKNOWN columns. Delta dictionaries are refused in IPC.
- Arrow date64 and time32 in seconds are refused by `RecordWriter`, because Parquet's TIME has no seconds unit.

## How it is checked

- **Unit tests** (`zig build test`, in Debug and in the fast release mode: `ReleaseFast` on Zig 0.16, `fast` on Zig 0.17) read small files written by PyArrow and DuckDB. They compare the values with ones built by hand or taken from those writers, not from a zparq round trip. They need no Python, network, or corpus.
- **Independent readers.** The validation suite in the source repository compares every value, null, and level that zparq reads with PyArrow and with parquet-rs, two decoders that share no code. Parquet files zparq writes are read back by PyArrow, DuckDB, and parquet-rs, and its Arrow IPC streams and files by PyArrow. All must hold the input's values.
- **The parquet-testing corpus.** Every file of Apache's parquet-testing repository, at a pinned commit, keeps the outcome recorded for it against parquet-rs. Most files give the same values. For the rest, the outcome is a named refusal, a file parquet-rs cannot read, or a recorded difference with its reason.
- **Damaged input.** Every byte of the pages of six small test files (PLAIN, nested, Snappy, and checksummed pages) and of a small Arrow IPC file is flipped in turn, and seeded campaigns damage copies of the corpus. Every read must end in values or a named error, with no crash and no leaked byte. Every allocation is also failed in turn for the test files.
- **Real-world files.** A pinned corpus of files from different writers is streamed and compared, by value digests, peak memory, and time, with PyArrow, Arrow C++, parquet-rs, DuckDB, Polars, DataFusion, and ClickHouse.
