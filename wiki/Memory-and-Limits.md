# Memory and limits

zparq refuses no valid file, row, or value for its size. Its memory follows what the file holds, and it comes from the allocator that you pass. What a call returns at a time, and how much a page or a row group holds, are sizes you can set. They say where the next one begins, and refuse nothing.

## A ceiling on memory

The allocator is the ceiling. Pass one that stops at the size you allow, and a read that needs more fails with `OutOfMemory`, frees what it holds, and leaves the reader usable. Zig's `DebugAllocator` can do it:

```zig
var capped: std.heap.DebugAllocator(.{ .enable_memory_limit = true }) = .{ .requested_memory_limit = 512 * 1024 * 1024 };
const gpa = capped.allocator();
```

A program that opens files from strangers should have one. A size that a file states is checked against the format and against the bytes that are there before anything is set aside: a page cannot claim more than its codec can make of its stored bytes, and a list in the footer no more entries than fit its bytes. A file can still be small and hold a great deal, as a page of one value that repeats a billion times does.

## What is refused for its size

These come from the format, from the types that hold a size, or from the stack:

- `PageTooLarge`: a page or a single value of more than 2^31 - 1 bytes, the most that a page header can state.
- `FooterTooLarge`: a footer of more than 4 GiB, or a metadata text of more than 2^31 - 1 bytes, when writing.
- `ChunkTooLarge`: a column chunk of 2^32 entries or more, read whole. A stream reads it in batches.
- `OffsetOverflow`: more than 2^31 - 1 bytes of text in one Arrow array, whose offsets have 32 bits. Smaller batches help.
- `DictionaryTooLarge`: a batch read as a dictionary with more values than its 32-bit indices reach.
- `SchemaTooDeep`: a schema of more than `max_nesting` levels, 64 by default, since the calls that walk a schema nest as deep. Arrow C++ stops at the same depth in its IPC.

## Cursors and record streams

A view or a batch ends at `max_rows`, 65,536 by default, or at `max_output_bytes`, 8 MiB. A value or a record that is larger than that alone comes in a view or a batch of its own.

- A cursor keeps the largest page, dictionary, and scratch it has seen, so its memory follows the page size, except for large Snappy pages, of which it holds a part (below).
- The leaves of a row group are decoded in step, so a stream holds the current page of every selected leaf at once. A writer that stores a whole row group's column in one page makes those pages large, as DIA-NN 2 does. Selecting fewer columns is what saves memory there.
- Snappy is the exception, since DuckDB writes such pages with it. A version 1 data page of 128 KiB or more whose values are PLAIN or dictionary encoded is decompressed as its values are read, and each leaf holds 96 KiB of it. A page whose Snappy data copies from further back than its blocks of 64 KiB, which other encoders may write, is decompressed whole.
- On Linux, zparq asks the kernel for huge pages (`madvise`) for a page body that spans at least one, since filling a large new buffer costs a page fault per 4 KiB otherwise. The kernel may decline.

For a stream over a file, the peak of requested live bytes is bounded by:

```math
\text{peak} \le F + \sum_{l} \left( S_l + P_l + K_l + H_l + L \right) + 3 \cdot O
```

- $`F`$: the footer bytes and the parsed footer.
- $`S_l`$: the stored bytes of leaf $`l`$'s largest page. A buffer source stores nothing, so $`S_l = 0`$. A compressed v1 page or dictionary page in Snappy is read 256 KiB at a time while it is decompressed, so it counts at most that.
- $`P_l`$: the decompressed bytes of the leaf's largest data page.
- $`K_l`$: the leaf's dictionary: its decompressed page, with 4 bytes for each entry, and 8 more for a field read as a dictionary.
- $`H_l`$: the leaf's longest page header, which is a few hundred bytes unless the writer stores long text whole in the page statistics.
- $`L`$: the stream's fixed state for one leaf: its page reader, two batches, and a view. A stream over a file also has one 16 KiB buffer, which its leaves share, for the bytes that follow a page header.
- $`O`$: the rows of one batch, at most `max_output_bytes` unless a single record is larger. They are there up to three times: in the windows that the pages decode into, in the storage of the last batch, which is kept for the next one, and in the batch that is handed out.

The leaves share one stored-page buffer for compressed v1 pages and for dictionaries they do not keep, so the sum over $`S_l`$ overstates that part. Flat rows that an Arrow array takes over belong to the array until it is released. A caller that releases each array before it asks for the next one keeps one window per leaf alive, since the next batch decodes into the released storage.

A `TableReader` holds a stream, the arrays of its last batch, and one block of rows made from them: 256 rows, or 256 KiB of them if that is less, with their lists.

`max_output_bytes` counts each level entry as 4 bytes, and each value slot as its width plus one validity byte. A byte-array slot costs its length plus 4 bytes of offset and one validity byte, and each byte-array leaf adds 4 bytes per batch for its first offset. A dictionary field counts as its plain output plus 4 bytes per row, and a view field as its plain output plus 12, since a view takes 16 bytes where a plain value takes its 4-byte offset.

## Whole columns and row groups

- `readColumn` and `readColumnInto` hold the whole decoded chunk, with one stored page and one decompressed page of it at a time. The room for the chunk is set aside at the start when its stored bytes make the footer's count likely, and grows with the pages otherwise.
- `readRowGroup` and `readRowGroupFields` return a row group as one Arrow struct array, which holds the whole group. A stream returns the same rows in batches.

## Writers

These sizes shape the file's pages and row groups. They apply to every writer that takes the option.

| Option                      | Default | Ends                 |
| --------------------------- | ------: | -------------------- |
| `max_page_rows`             |   8,192 | page                 |
| `max_page_bytes`            |   1 MiB | page                 |
| `max_dictionary_page_bytes` |   1 MiB | dictionary of a chunk |
| `max_bound_bytes`           |   4,096 | longest bound kept   |
| `max_group_bytes`           |  64 MiB | row group            |

- `max_group_rows` ends a row group too: `BufferedWriter` defaults to 65,536 rows, and `RecordWriter` to 1,048,576 root records.
- A value, or a repeated record, that is larger than a page gets a page of its own, and a row that is larger than a group a group of its own ([Metadata and statistics](Metadata-and-Statistics#the-page-index)). Page sizes split a larger append across pages. With `coalesce_pages`, small appends to a `Writer` share pages.
- `max_page_rows`, `max_page_bytes`, and `max_dictionary_page_bytes` must be between 1 and 2^31 - 1, the largest size a page header stores. `init` fails with `InvalidOptions` otherwise.
- No writer but `TableWriter` holds rows. Each value goes into its column's open page during the call, and a page is compressed when it is full. What a writer does hold:
  - **A buffer of rows,** in a `TableWriter` alone, for rows that are appended one by one: 1,024 rows, or 256 KiB of them if that is less, and 128 KiB for their texts and lists. Slices of rows or columns are read where they lie. The rest holds for it too.
  - **Finished pages that cannot be written yet,** compressed. A row group's columns follow each other in the file, so `RecordWriter` and `BufferedWriter` hold the pages of all columns but the first until the group ends. This is most of their memory, and it is the compressed size of a row group. The first column's pages, and those of every column of a `Writer`, wait for their dictionary only.
  - **One open page for each column,** of at most `max_page_rows` and `max_page_bytes`, or of one larger value. `Writer` has one column open at a time, and the other two have all of them.
  - **One dictionary for each open column,** until it passes `max_dictionary_page_bytes`, or by default until it no longer makes the column smaller: its values, and a hash table of 6 to 16 bytes for each of them. A byte array takes 32 bytes more.
  - **What the footer says** of every page and row group so far, until the file is finished.
- `max_group_bytes` counts logical bytes: values, offsets, levels, and validity, not what the writer holds, which is often a small part of them. When a group ends, its dictionaries and the buffers of its open pages are freed, except for small ones. The memory of its finished pages stays for the next group. The charge is 2 bytes per present level, the value width of each slot (a byte array adds 4 bytes of offset and its length), and one validity byte per slot (`BufferedWriter`) or per nullable slot (`RecordWriter`).

## Arrow IPC

A message is held whole, with its metadata and its body. Both are read in steps, so memory grows with the bytes that arrive and not with the size that the message states. The stored bytes and the decoded buffers of a compressed body are held together.

## Outside the allocator

- The state the C codec libraries keep, such as libzstd's and Brotli's contexts. The libraries allocate it themselves, outside the allocator you pass. For a writer with the default codec that is 0.6 MiB with pages of 64 KiB, and 1.3 MiB with pages of 1 MiB.
- The stack, and what the process holds beside the allocator's blocks.

A leaf decompresses each page that it holds whole into one buffer that grows to the largest of them. A large page body is therefore one allocation of its full size. An allocator that backs large blocks with huge pages changes the time of that allocation, but not the bound above, which counts requested bytes.
