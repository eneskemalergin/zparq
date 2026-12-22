# Memory and limits

Every buffer zparq keeps has a limit. A limit with an error fails the call. A limit on how much one call returns, or how much one page holds, ends that batch, view, or page early, and the next call carries on. None of them limits the process: allocator overhead, the stack, the codec libraries' state, and RSS are outside all of them.

## Reading

The reader's options apply to everything read through it, cursors and streams included.

| Option                        | Default   | Error              |
| ----------------------------- | --------- | ------------------ |
| `max_footer_bytes`            | 64 MiB    | `FooterTooLarge`   |
| `limits.max_metadata_bytes`   | 256 MiB   | `MetadataTooLarge` |
| `limits.max_schema_elements`  | 1,000,000 | `MetadataTooLarge` |
| `limits.max_nesting`          | 64        | `SchemaTooDeep`    |
| `max_index_bytes`             | 64 MiB    | `IndexTooLarge`    |
| `max_uncompressed_page_bytes` | 64 MiB    | `PageTooLarge`     |
| `max_chunk_bytes`             | unlimited | `ChunkTooLarge`    |
| `max_header_bytes`            | 16 MiB    | `HeaderTooLarge`   |
| `max_decode_bytes`            | 1 GiB     | `DecodeTooLarge`   |

- `max_uncompressed_page_bytes` applies to the uncompressed size that every page header declares, before anything is decompressed.
- `max_header_bytes` limits a page header in a whole-column read. Cursors and streams take their own. A header holds the smallest and largest value of its page. Polars stores them whole, so a page of long documents can have a header of hundreds of kilobytes.
- `max_chunk_bytes` is unlimited by default. `max_decode_bytes` is 1 GiB for whole-column reads, which hold a whole decoded chunk, so the limit follows the chunk. The footer's count sets the reservation, which is checked before any page is read, so a small file with a large count fails with `DecodeTooLarge`. The limit counts the `ColumnChunk` and decode scratch, with their retained capacity. It leaves out metadata, stored chunk bytes, and the input.
- The parsed footer is charged to `limits.max_metadata_bytes` before each allocation, so a small footer cannot make the reader allocate far more than the budget. The schema is bounded by the two `limits` rows: at most 1,000,000 schema elements and a nesting depth of 64.
- A file reader reads a chunk one stored page at a time, into a buffer that the call frees when it returns. It keeps no chunk bytes between reads.

## Cursors and record streams

`ColumnCursor` and `RecordBatchReader` have their own row and output limits. The stored-page and header limits apply to each selected leaf of a stream.

| Option                  | Cursor | Batches | Error            |
| ----------------------- | ------ | ------- | ---------------- |
| `max_rows`              | 65,536 | 65,536  | ends the view    |
| `max_output_bytes`      | 8 MiB  | 8 MiB   | `OutputTooLarge` |
| `max_stored_page_bytes` | 64 MiB | 64 MiB  | `PageTooLarge`   |
| `max_header_bytes`      | 16 MiB | 16 MiB  | `HeaderTooLarge` |
| `max_decode_bytes`      | 64 MiB | see below  | `DecodeTooLarge` |

- A cursor keeps the largest page, dictionary, and scratch it has seen, so its memory follows the page size, except for large Snappy pages, of which it holds a part (below). `max_output_bytes` counts validity and offsets with the values, and a single value that cannot fit fails rather than being split.
- A stream's `max_decode_bytes` defaults to 64 MiB plus 4 MiB for each selected leaf. The base covers one page body at the default page limit. Each leaf's share covers its other pages, its dictionary, and its window of one batch.
- The decode budget is one budget for every selected leaf together. It covers the decoded windows, page bodies, scratch, and dictionaries, with their retained capacity, and the released storage kept for the next Arrow batch.
- On Linux, zparq asks the kernel for huge pages (`madvise`) for a page body that spans at least one, since filling a large new buffer costs a page fault per 4 KiB otherwise. The kernel may decline, and the limits count the same bytes either way.
- The leaves of a row group are decoded in step, so the current page body of every selected leaf is held at once. A writer that stores a whole row group's column in one page makes those bodies large. Set `max_decode_bytes` yourself for such files.
- Snappy is the exception, since DuckDB writes such pages with it. A version 1 data page of 128 KiB or more whose values are PLAIN or dictionary encoded is decompressed as its values are read, and each leaf holds 96 KiB of it. A page whose Snappy data copies from further back than its blocks of 64 KiB, which other encoders may write, is decompressed whole.

For a stream over a file, the peak of requested live bytes is bounded by:

```math
\text{peak} \le F + \sum_{l} \left( S_l + H + L \right) + D + O
```

- $`F`$: the footer bytes, at most `max_footer_bytes`, and the parsed footer, at most `limits.max_metadata_bytes`.
- $`S_l`$: the stored bytes of leaf $`l`$'s current page, at most `max_stored_page_bytes`. A buffer source stores nothing, so $`S_l = 0`$. A compressed v1 page or dictionary page in Snappy is read 256 KiB at a time while it is decompressed, so it counts at most that.
- $`H`$: one leaf's header buffer, at most `max_header_bytes`. It is as large as the longest header, which is a few hundred bytes unless the writer stores long text whole in the page statistics.
- $`L`$: the stream's fixed state for one leaf: its page reader, two batches, and a view. A stream over a file also has one 16 KiB buffer, which its leaves share, for the bytes that follow a page header.
- $`D`$: `max_decode_bytes`. It holds the retained decode state of every leaf, its window included, the released storage kept for reuse, and the decode temporaries the leaves take in turn. A filtered stream's index bytes, parsed OffsetIndex locations, and the row ranges that may match its filter count here too.
- $`O`$: the copied rows of one batch, at most `max_output_bytes`, and their retained capacity.

The leaves share one stored-page buffer for compressed v1 pages and for dictionaries they do not keep, so the sum over $`S_l`$ overstates that part. Flat rows that an Arrow array takes over add nothing to $`O`$: they belong to the array until it is released, outside the stream's limits. A caller that releases each array before it asks for the next one keeps one window per leaf alive, since the next batch decodes into the released storage.

A `TableReader` holds a stream, the arrays of its last batch, which stay under $`O`$, and one block of rows made from them: 256 rows, or 256 KiB of them if that is less, with their lists.

The output limit counts each level entry as 4 bytes, and each value slot as its width plus one validity byte. A byte-array slot costs its length plus 4 bytes of offset and one validity byte, and each byte-array leaf adds 4 bytes per batch for its first offset.

A dictionary field is charged its plain output plus 4 bytes per row. A view field is charged its plain output plus 12 bytes per row, since a view takes 16 bytes where a plain value takes its 4-byte offset. So $`O`$ bounds both. A dictionary field's window keeps its indices and cumulative byte offsets, 4 bytes per row each, and its dictionary. All of that is in $`D`$, with a map of 8 bytes per entry of the chunk dictionary and a table of 4 bytes per entry that a compaction keeps. A view field's views are written when its array is built, 16 bytes per row and 8 bytes for the sizes buffer, in the array's block.

## Whole row groups

`readRowGroup` and `readRowGroupFields` return one row group as one Arrow struct array. They read the group as a single record batch under fixed budgets, which are part of the library and not options.

| Budget covers          | Limit | Error            |
| ---------------------- | ----- | ---------------- |
| group's logical output | 1 GiB | `OutputTooLarge` |
| one stored page        | 1 GiB | `PageTooLarge`   |
| decode state           | 2 GiB | `DecodeTooLarge` |

A group over a budget fails with its error and returns none of its rows. Read such a group with a `RecordBatchReader`, which returns it in batches. The array a call returns holds the whole group, so the first budget also bounds that array. The stored pages of all selected leaves are held together, so their sum can exceed the second by about one page per leaf.

## Writers

Writer limits bound the file's pages, its footer, and its row groups. They apply to every writer that takes the option.

| Option                      | Default | Error            |
| --------------------------- | ------- | ---------------- |
| `max_page_rows`             | 8,192   | `none`           |
| `max_page_bytes`            | 1 MiB   | `PageTooLarge`   |
| `max_dictionary_page_bytes` | 1 MiB   | `none`           |
| `max_bound_bytes`           | 4,096   | `none`           |
| `max_row_groups`            | 65,536  | `FooterTooLarge` |
| `max_footer_bytes`          | 64 MiB  | `FooterTooLarge` |

- The group limits are `max_group_rows` and `max_group_bytes`. `BufferedWriter` defaults to 65,536 rows and 64 MiB, and `RecordWriter` to 1,048,576 root records and 64 MiB. A row or record over `max_group_bytes` fails with `GroupTooLarge`.
- `max_page_rows` and `max_page_bytes` must be at most 2^31 - 1, the largest count a page header stores. `max_page_bytes` must also be at least 14 more than the size of a value of each column, or 18 for a byte array. `init` fails with `InvalidOptions` otherwise. Page limits split a larger append across pages. A repeated record that alone exceeds them gets a page of its own, as large as it is ([Metadata and statistics](Metadata-and-Statistics#the-page-index)). Only a single value larger than `max_page_bytes` fails, with `PageTooLarge`. With `coalesce_pages`, small appends to a `Writer` share pages.
- No writer but `TableWriter` holds rows. Each value goes into its column's open page during the call, and a page is compressed when it is full. What a writer does hold:
  - **A buffer of rows,** in a `TableWriter` alone, for rows that are appended one by one: 1,024 rows, or 256 KiB of them if that is less, and 128 KiB for their texts and lists. Slices of rows or columns are read where they lie. The rest holds for it too.
  - **Finished pages that cannot be written yet,** compressed. A row group's columns follow each other in the file, so `RecordWriter` and `BufferedWriter` hold the pages of all columns but the first until the group ends. This is most of their memory, and it is the compressed size of a row group. The first column's pages, and those of every column of a `Writer`, wait for their dictionary only.
  - **One open page for each column,** of at most `max_page_rows` and `max_page_bytes`. `Writer` has one column open at a time, and the other two have all of them.
  - **One dictionary for each open column,** until it passes `max_dictionary_page_bytes`, or by default until it no longer makes the column smaller: its values, and a hash table of 6 to 16 bytes for each of them. A byte array takes 32 bytes more.
- The footer is capped by `max_footer_bytes`, and the row-group count by `max_row_groups`.
- The group limits count logical bytes: values, offsets, levels, and validity, not what the writer holds, which is often a small part of them. When a group ends, its dictionaries and the buffers of its open pages are freed, except for small ones. The memory of its finished pages stays for the next group. The charge is 2 bytes per present level, the value width of each slot (a byte array adds 4 bytes of offset and its length), and one validity byte per slot (`BufferedWriter`) or per nullable slot (`RecordWriter`).

## Arrow IPC

The IPC reader's limits apply to each message, and each one is checked before the bytes are read.

- `max_message_metadata_bytes` bounds one message's metadata, 64 MiB by default, and fails with `MetadataTooLarge`. The parsed schema fields are charged to the same bound.
- `max_message_body_bytes` bounds one message's body, 256 MiB by default, and fails with `BodyTooLarge`. For a compressed body, the limit also applies to the decoded size of its buffers.
- The stored bytes and the decoded buffers of a compressed body are held together, so one message peaks at up to twice `max_message_body_bytes`. The stream formula above does not cover IPC. An IPC peak is bounded per message by these limits.

## Outside every limit

- The state the C codec libraries keep, such as libzstd's and Brotli's contexts. The libraries allocate it themselves, outside the allocator you pass. For a writer with the default codec that is 0.6 MiB with pages of 64 KiB, and 1.3 MiB with pages of 1 MiB.
- Allocator overhead, the stack, and process RSS.
- Arrays and copies that a consumer holds after they were handed out.

A leaf decompresses each page that it holds whole into one buffer that grows to the largest of them. A large page body is therefore one allocation of its full size. An allocator that backs large blocks with huge pages changes the time and RSS of that allocation, but not the bounds above, which count requested bytes.
