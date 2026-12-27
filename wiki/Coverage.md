# Coverage

zparq supports all physical types and nearly all of the format. Where a table says "no", zparq returns an [error](Errors#zparq-does-not-support-it) when it meets the feature. Where it says "physical", you get the values as they are stored. Bloom filters are ignored.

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
- INT96 becomes a timestamp in nanoseconds in Arrow. It is written without a minimum and a maximum, because the type has no defined order.

## Logical types

`readColumn` and cursors always return physical values. The annotation matters when you read or write Arrow arrays:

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

- ENUM and JSON become strings, and BSON binary. To write them from Arrow, give the field the extension name `parquet.enum`, `arrow.json`, or `parquet.bson`.
- Older forms of lists and maps are read as the format specifies:
  - A LIST with two levels, which the Avro writer of parquet-java still writes by default.
  - A repeated field without a LIST annotation, which its Protocol Buffers writer still writes by default. It is a required list with required elements.
  - A map with the annotation MAP_KEY_VALUE, and a map without values, which becomes a list of its keys.
- VARIANT, GEOMETRY, GEOGRAPHY, and FILE columns are read as their physical type, and a VARIANT group as a struct.
- An annotation from a newer version of the format does not cause an error. zparq uses the older ConvertedType if the file has one, and otherwise the physical type. That is why FINITE_VECTOR reads as a list.
- UUID becomes 16 bytes of fixed-size binary (`w:16`).
- UNKNOWN, the type of a column with only nulls, becomes an Arrow null array.
- zparq also writes the older ConvertedType, for readers that do not know logical types.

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

- PLAIN_DICTIONARY is an older name for RLE_DICTIONARY.
- Dictionaries of BOOLEAN columns fail with `UnsupportedEncoding`.
- ALP is a new encoding for FLOAT and DOUBLE. parquet-rs 60 writes it, PyArrow 27 reads it, and DuckDB 2.0 does neither.
- BIT_PACKED is supported for levels, its only use in old files.
- arrow-rs up to 60.0.0 wrote some FIXED_LEN_BYTE_ARRAY columns with a length before each value, which the format does not allow. zparq recognizes such pages and returns the right values.
- [Codecs and encodings](Codecs-and-Encodings#encodings) says which encodings zparq writes, and how to choose one.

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

- LZ4 is deprecated in favor of LZ4_RAW, because writers disagreed on its framing. zparq reads both kinds of framing, and writes the one that Hadoop uses.
- A Zstd frame that needs an external dictionary is not supported.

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
| sorting columns    | yes           | as declared |
| key-value metadata | yes           | yes         |
| bloom filter       | ignored       | no          |
| modular encryption | no            | no          |
| external chunks    | no            | no          |

## Arrow formats

"From Parquet" means a `RecordBatchReader` or `readRowGroup`, "to Parquet" a `RecordWriter`, and "IPC" both reading and writing Arrow IPC.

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

- From Parquet, views and dictionaries are available for flat BYTE_ARRAY fields, if you ask for them ([Record batches](Record-Batches#byte-arrays-as-dictionaries-or-views)).
- `*` Set the option `large_offsets` ([Record batches](Record-Batches#as-arrow)).
- Not supported at all: duration, interval, union, fixed-size list, run-end encoded, and list view arrays. Null arrays are not supported in `RecordWriter` and IPC, and delta dictionaries not in IPC.
- `RecordWriter` does not take date64, or time32 in seconds, because Parquet has no such types.

## How it is checked

- **Unit tests** (`zig build test`) compare small files from PyArrow and DuckDB with known values. They run in Debug and release builds.
- **Other readers.** Every value, null, and level that zparq reads is compared with PyArrow and parquet-rs, which share no code. Files that zparq writes are read back by PyArrow, DuckDB, and parquet-rs.
- **Apache's test files.** Of the 247 files of [parquet-testing](https://github.com/apache/parquet-testing), 231 give the same values in zparq and parquet-rs. The other 16 are damaged on purpose, or one of the two readers cannot read them correctly. [`expected.tsv`](https://github.com/eneskemalergin/zparq/blob/main/validation/conformance/expected.tsv) lists each with its reason.
- **Random files.** Every run writes thousands of random tables, with zparq and with other writers, and compares what is read back.
- **Damaged files.** Single bytes are changed, and allocations made to fail, in thousands of variants. zparq must return values or an error, without a crash or a leak.
- **Real files** of up to 100 million rows are compared with PyArrow.
