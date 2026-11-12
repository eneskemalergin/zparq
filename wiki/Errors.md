# Errors

What should a reader do with bytes it does not understand? zparq's answer is to stop: an encoding, codec, page type, or physical type it does not handle returns a named error and no values from that column. An annotation it does not convert fails when the column becomes Arrow arrays; a plain column read still returns the physical values, which are what the file stores. Plausible values from unknown bytes are worse than a refusal.

Every failure is a Zig error from an explicit error set, so a `switch` over one is checked by the compiler. The names fall into three groups, by whose fault the failure is.

## The file is damaged

The bytes break the Parquet or Arrow format, or contradict themselves.

- `InvalidMagic`: the file does not start or end with `PAR1`. A file of 12 bytes or more that was cut short loses its closing magic, so it fails here, at open, before any column is read.
- `Truncated`: the file is shorter than its footer says, or than the 12 bytes of magic and length any Parquet file has, or a read ran past the end of the source, as when a file is shortened after it was opened.
- `InvalidMetadata`, `InvalidThrift`, `InvalidSchema`: the footer or a page header does not parse, or describes a schema that cannot be. From a writer, `InvalidSchema` means the schema or options you gave (below).
- `CorruptPage`: a page's contents disagree with its header or with the pages around it, such as a dictionary page after data pages.
- `PageChecksumMismatch`: the page's CRC-32 does not match its stored bytes.
- `CorruptCompressedData`, `DecompressedSizeMismatch`: a compressed page does not decompress, or decompresses to a size other than the one its header declares.
- `TimestampOutOfRange`, `DecimalOutOfRange`: an INT96 timestamp does not fit nanoseconds in an `i64`, or a decimal does not fit Decimal128, when converting to Arrow.
- In Arrow IPC: `InvalidStream`, `TruncatedStream`, `InvalidFlatbuffer`, and `InvalidBody`.

## zparq does not support it

The file is valid, but uses something zparq does not read or write. [Coverage](Coverage) lists what is supported.

- `Encrypted`: Parquet modular encryption, whether the whole file is encrypted (it ends in `PARE`) or only some column chunks.
- `ExternalColumnChunk`: a column chunk stored in another file.
- `UnsupportedEncoding`, `UnsupportedCompression`, `UnsupportedPage`, `UnsupportedPhysicalType`: an encoding, codec, page type, or physical type zparq does not decode. LZO pages, and BIT_PACKED as a value encoding, end here.
- `UnsupportedLogicalType`, `UnsupportedNesting`: an annotation zparq does not convert, a legacy list shape, or a repeated leaf given to a call that takes only flat ones.
- `DictionaryUnsupported`, `ViewUnsupported`, `UnsupportedPredicate`: a `RecordBatchReader` option asked for something its field cannot give ([Record batches](Record-Batches#byte-arrays-as-dictionaries-or-views), [Filters and pruning](Filters-and-Pruning#terms)).
- `UnsupportedFormat`, `UnsupportedType`: an Arrow format the record writer, or a type the IPC reader and writer, does not handle.
- `DictionaryReplacement`: an IPC file asked to hold a second, different dictionary for a field.

## The call is wrong

The arguments, the options, or the order of calls break the contract.

- `InvalidOptions`, `ColumnOutOfRange`, `RowGroupOutOfRange`, `InvalidPredicate`: options or indices that cannot apply to this file.
- `TypeMismatch`: `values(T)` with a `T` that is not the column's physical type. `NotRepeated`: `listView` on a flat column.
- `InvalidArray`, `InvalidBatch`, `InvalidSchema`: input to a writer that does not match its schema, such as a null in a required column or a string that is not UTF-8. `readRowGroupColumns` also returns `InvalidSchema` when a field index is listed twice.
- `InvalidState`, `RowCountMismatch`: writer calls out of order, or a column ended after the wrong number of rows.
- The limit errors: `OutputTooLarge`, `DecodeTooLarge`, `PageTooLarge`, `ChunkTooLarge`, `HeaderTooLarge`, `FooterTooLarge`, `MetadataTooLarge`, `BodyTooLarge`, and `GroupTooLarge`. Each one names the kind of limit that was reached; [Memory and limits](Memory-and-Limits) gives the defaults. `readRowGroup` and `readRowGroupColumns` return `OutputTooLarge`, `PageTooLarge`, or `DecodeTooLarge` for a row group over their 1 GiB budget, and return none of its rows.

`OutOfMemory` and the `std.Io` errors of the file or sink you passed in pass through unchanged.

## What a failure leaves

- **Cursors and record streams.** After an error, `next()`, `nextArray()`, `nextArrow()`, and `arrowSchema()` fail with `CursorFailed` until you `rewind()` or destroy the cursor or stream; a `ColumnCursor` can also `select()` another chunk. Rows returned before the error do not make the column complete; a column is complete only once `next()` has returned `null`.
- **Writers.** An error found before a column's bytes are emitted leaves a `Writer` usable when it came through `appendColumn`; `writeBatch` fails the writer on any error after its row group begins. Once encoding or emission has started, a failed writer stays failed, and the file has no footer, so no reader will take it for complete. A `RecordWriter` fails on any error. [Writing files](Writing-Files#finishing-and-when-it-fails) has the details, including what `BufferedWriter` keeps.
- **Arrow arrays** already handed out stay valid after any later failure, and are released as usual.

## When several checks fail

A call that fails several checks returns the first one it makes, in the order of the code, so the name tells the failure and the order is only a tie-breaker. For `openBuffer` and `openFile`, `Encrypted` comes before `InvalidMagic`, and `FooterTooLarge` before the check that the footer fits the file. For `appendColumn`, the checks run in this order: nesting, layout, row count, nulls, and UTF-8.
