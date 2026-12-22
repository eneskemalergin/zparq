# Errors

When zparq meets bytes it does not understand, it stops with a named error and returns no values from that column. An annotation zparq does not convert fails when the column becomes Arrow arrays, unless [Coverage](Coverage#logical-types) says it is read as its physical type. A plain column read still returns the physical values, which are what the file stores.

Every failure is a Zig error from an explicit error set, so a `switch` over one is checked by the compiler. To find the group a name belongs to, ask whose fault the failure is:

```mermaid
flowchart TD
    A{"Does the file parse<br/>as Parquet or Arrow?"} -->|no| D["The file is damaged<br/>InvalidMagic, CorruptPage, ..."]
    A -->|yes| B{"Does zparq read<br/>what the file uses?"}
    B -->|no| S["zparq does not support it<br/>Encrypted, UnsupportedEncoding, ..."]
    B -->|yes| C{"Are the options and<br/>inputs valid?"}
    C -->|no| W["The call is wrong<br/>InvalidOptions, TypeMismatch, ..."]
    C -->|yes| L["A limit was reached<br/>PageTooLarge, DecodeTooLarge, ..."]
```

<p align="center"><sub><b>Figure 1.</b> The questions in order. The first no names the group.</sub></p>

## The file is damaged

The bytes break the Parquet or Arrow format, or contradict themselves.

- `InvalidMagic`: the file does not start or end with `PAR1`. A file of 12 bytes or more that was cut short loses its closing magic, so it fails here, at open, before any column is read.
- `Truncated`: the file is shorter than its footer says, or than the 12 bytes of magic and length that every Parquet file has. It also covers a read that runs past the end of the source, as when a file is shortened after it was opened.
- `InvalidMetadata`, `InvalidThrift`, `InvalidSchema`: the footer or a page header does not parse, or describes a schema that cannot be. From a writer, `InvalidSchema` means the schema you gave.
- `CorruptPage`: a page's contents disagree with its header or with the pages around it, such as a dictionary page after data pages.
- `PageChecksumMismatch`: the page's CRC-32 does not match its stored bytes.
- `CorruptCompressedData`, `DecompressedSizeMismatch`: a compressed page does not decompress, or decompresses to a size other than its header declares.
- `TimestampOutOfRange`, `DecimalOutOfRange`: an INT96 timestamp does not fit nanoseconds in an `i64`, or a decimal does not fit Decimal128, when it is converted to Arrow.
- In Arrow IPC: `InvalidStream`, `TruncatedStream`, `InvalidFlatbuffer`, and `InvalidBody`.

## zparq does not support it

The file is valid, but it uses something zparq does not read or write. [Coverage](Coverage) lists what is supported.

- `Encrypted`: Parquet modular encryption, whether the whole file is encrypted (it ends in `PARE`) or only some column chunks.
- `ExternalColumnChunk`: a column chunk stored in another file.
- `UnsupportedEncoding`, `UnsupportedCompression`, `UnsupportedPage`, `UnsupportedPhysicalType`: an encoding, codec, page type, or physical type that zparq does not decode.
- `UnsupportedLogicalType`, `UnsupportedNesting`: an annotation that zparq does not convert, a LIST or a MAP that is not built like one, or a repeated leaf given to a call that takes only flat ones.
- `DictionaryUnsupported`, `ViewUnsupported`, `UnsupportedPredicate`: a `RecordBatchReader` option or filter term asks for something its field cannot give ([Record batches](Record-Batches#byte-arrays-as-dictionaries-or-views), [Filters and pruning](Filters-and-Pruning#terms)).
- `UnsupportedType`: a type that a writer does not write, or that the Arrow import or Arrow IPC does not handle.
- `DictionaryReplacement`: an IPC file asked to hold a second, different dictionary for a field.

## The call is wrong

The arguments, the options, or the order of calls break the contract.

- `InvalidOptions`: an option of a reader or a writer that is out of its range, names a column that is not there, or asks for what its column does not have, and a field listed twice.
- `ColumnOutOfRange`, `RowGroupOutOfRange`, `RowOutOfRange`, `InvalidPredicate`: indices or filter terms that cannot apply to this file.
- `TypeMismatch`: `values(T)` with a `T` that is not the column's physical type, or a field of a `TableReader` that its column does not fit. `NotRepeated`: `listView` on a flat column.
- `NoSuchColumn`, `UnexpectedNull`, `UnknownName`: a field of a `TableReader` has no column of its name, a null where it is not optional, or a text that is no name of its enum ([Record batches](Record-Batches#rows-of-a-struct)).
- `InvalidArray`, `InvalidBatch`, `InvalidSchema`: input to a writer that does not match its schema, such as a null in a required column or a string that is not UTF-8.
- `InvalidState`, `RowCountMismatch`: writer calls out of order, a call after a failure, or a column that ended after the wrong number of rows.
- `OffsetOverflow`: the byte arrays of an Arrow array, or the rows written at a time, take more bytes than their 32-bit offsets reach. `DictionaryTooLarge`: a batch of a field read as a dictionary has more values than 32-bit indices.
- `CompressionFailed`: the codec's library refused to compress a page, as LZ4 does when it has almost 2 GiB.
- The limit errors: `OutputTooLarge`, `DecodeTooLarge`, `PageTooLarge`, `ChunkTooLarge`, `HeaderTooLarge`, `IndexTooLarge`, `FooterTooLarge`, `MetadataTooLarge`, `BodyTooLarge`, `GroupTooLarge`, and `SchemaTooDeep` for `limits.max_nesting`. Each one names the limit that was reached. [Memory and limits](Memory-and-Limits) lists every limit with its error and its default.

## What a failure leaves

- **Cursors and record streams.** After an error, `next()`, `nextArray()`, `nextArrow()`, and `arrowSchema()` fail with `CursorFailed` until you `rewind()` or destroy the cursor or stream. A `ColumnCursor` can also `select()` another chunk. Rows returned before the error do not complete the column, and without a page checksum they may be from the damaged page itself. A column is complete only once `next()` has returned `null`.
- **Writers.** Whether a writer stays usable depends on when the error came. [Writing files](Writing-Files#writer-states-and-failures) has the states.
- **Arrow arrays** handed out before a failure stay valid, and release as usual.
- `OutOfMemory` and the `std.Io` errors of the file or sink you passed in pass through unchanged.

## When several checks fail

A call that fails several checks returns the first one it makes, in the order of the code. The name tells the failure; the order only breaks a tie. For `openBuffer` and `openFile`, `Encrypted` comes before `InvalidMagic`, and `FooterTooLarge` comes before the check that the footer fits the file. For `appendColumn`, the checks run in this order: nesting, layout, row count, nulls, and UTF-8.
