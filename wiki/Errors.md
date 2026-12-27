# Errors

An error from zparq means one of four things: the file is damaged, zparq does not support something in it, the call is wrong, or a size does not fit. All functions have explicit error sets, so the compiler checks a `switch` over them.

```mermaid
flowchart TD
    A{"Does the file parse<br/>as Parquet or Arrow?"} -->|no| D["The file is damaged<br/>InvalidMagic, CorruptPage, ..."]
    A -->|yes| B{"Does zparq read<br/>what the file uses?"}
    B -->|no| S["zparq does not support it<br/>Encrypted, UnsupportedEncoding, ..."]
    B -->|yes| C{"Are the options and<br/>inputs valid?"}
    C -->|no| W["The call is wrong<br/>InvalidOptions, TypeMismatch, ..."]
    C -->|yes| L["A size does not fit<br/>PageTooLarge, OffsetOverflow, ..."]
```

<p align="center"><sub><b>Figure 1.</b> The four groups, with two examples of each.</sub></p>

## The file is damaged

- `InvalidMagic`: the file does not start or end with `PAR1`. Either it is not a Parquet file, or it was cut off, for example by an incomplete download.
- `Truncated`: the file is shorter than its footer says, or shorter than 12 bytes.
- `InvalidMetadata`, `InvalidThrift`, `InvalidSchema`: the footer or a page header is malformed.
- `CorruptPage`: the content of a page does not match its header.
- `PageChecksumMismatch`: the page's CRC-32 does not match its stored bytes.
- `CorruptCompressedData`, `DecompressedSizeMismatch`: a page cannot be decompressed, or has another size than its header states.
- `TimestampOutOfRange`, `DecimalOutOfRange`: a value does not fit the Arrow type that it is converted to.
- In Arrow IPC: `InvalidStream`, `TruncatedStream`, `InvalidFlatbuffer`, and `InvalidBody`.

## zparq does not support it

The file is valid, but uses a feature that zparq lacks. [Coverage](Coverage) lists what it supports.

- `Encrypted`: the file, or a column chunk in it, is encrypted.
- `ExternalColumnChunk`: a column chunk stored in another file.
- `UnsupportedEncoding`, `UnsupportedCompression`, `UnsupportedPage`, `UnsupportedPhysicalType`: an encoding, codec, page type, or physical type that zparq does not decode.
- `UnsupportedLogicalType`: an annotation that has no Arrow type. You can still read the physical values with `readColumn`.
- `UnsupportedNesting`: a call that takes only flat columns got a list, or a LIST or MAP in the file has an unknown structure.
- `DictionaryUnsupported`, `ViewUnsupported`, `UnsupportedPredicate`: an option or a filter does not work for the type of the column ([Record batches](Record-Batches#byte-arrays-as-dictionaries-or-views), [Filters and pruning](Filters-and-Pruning#terms)).
- `UnsupportedType`: an Arrow type that cannot be imported or written.
- `DictionaryReplacement`: an IPC file can have only one dictionary per field, and a batch had a different one.

## The call is wrong

- `InvalidOptions`: an option has an invalid value, names a column that does not exist, or conflicts with another option.
- `ColumnOutOfRange`, `RowGroupOutOfRange`, `RowOutOfRange`: an index is too large for this file.
- `InvalidPredicate`: a filter term is incomplete, or its literal does not fit the column.
- `TypeMismatch`: `values(T)` or a field of a `TableReader` has another type than the column.
- `NotRepeated`: `listView` was called for a flat column.
- `NoSuchColumn`, `UnexpectedNull`, `UnknownName`: the struct of a `TableReader` does not match the file ([Tables of structs](Tables-of-Structs#when-the-struct-and-the-file-differ)).
- `InvalidArray`, `InvalidBatch`, `InvalidSchema`: the input of a writer is invalid, such as a null in a required column or a string that is not UTF-8.
- `InvalidState`, `RowCountMismatch`: the calls of a writer are out of order, or a column has the wrong number of rows.

## A size does not fit

`PageTooLarge`, `ChunkTooLarge`, `FooterTooLarge`, `OffsetOverflow`, `DictionaryTooLarge`, and `SchemaTooDeep` are explained in [Memory and limits](Memory-and-Limits#sizes-that-are-refused). `CompressionFailed` means that a compression library could not compress a page, which happens with LZ4 at almost 2 GiB.

## What a failure leaves

- **A `Reader`** stays usable after a failed read.
- **Cursors and streams** fail with `CursorFailed` until you call `rewind()`. If the file has no page checksums, rows that were returned before the error can already come from the damaged page.
- **Writers:** [Writing files](Writing-Files#writer-states-and-failures) says when a writer can go on after an error.
- **Arrow arrays** that you got before the error stay valid.

`OutOfMemory` and the errors of the file or the output are passed on unchanged.
