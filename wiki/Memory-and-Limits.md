# Memory and limits

Every buffer zparq keeps has an owner and a limit of its own: the footer, a stored page, a page header, the decoded values, the output handed back, and a buffered row group. Each limit says what it counts and what it leaves out. A limit on how much one call returns or one page holds ends that batch, view, or page early, and the next one carries on; a limit on something that must be held whole is a named error, never a silent truncation. None of them is a limit on the process: allocator overhead, the stack, the codec libraries' own state, and RSS are outside all of them.

## Opening and whole-column reads

The reader's options apply to everything read through it, cursors and streams included.

| Option                        | Default   | At the limit       |
| ----------------------------- | --------- | ------------------ |
| `max_footer_bytes`            | 64 MiB    | `FooterTooLarge`   |
| `max_metadata_bytes`          | 256 MiB   | `MetadataTooLarge` |
| `max_index_bytes`             | 64 MiB    | `IndexTooLarge`    |
| `max_uncompressed_page_bytes` | 64 MiB    | `PageTooLarge`     |
| `max_chunk_bytes`             | unlimited | `ChunkTooLarge`    |
| `max_header_bytes`            | 64 KiB    | `HeaderTooLarge`   |
| `max_decode_bytes`            | 1 GiB     | `DecodeTooLarge`   |

- `max_uncompressed_page_bytes` applies to the uncompressed size every page header declares, before anything is decompressed.
- `max_header_bytes` limits a page header in a whole-column read. Cursors and streams take their own.
- A whole-column read also refuses a stored page over `max_uncompressed_page_bytes`.
- `max_chunk_bytes` is unlimited by default, and `max_decode_bytes` is 1 GiB for whole-column reads: `readColumn` holds a whole decoded chunk, so its memory follows the chunk. The decode limit is checked against the reservation a chunk's footer count implies before any page is read, so a small file with a large count fails with `DecodeTooLarge`. It counts the `ColumnChunk` and decode scratch, including retained capacity and the overlap while a buffer grows; it leaves out metadata, stored chunk bytes, and the input.
- The schema itself is bounded too: at most 1,000,000 schema elements (`error.InvalidSchema` past it) and a nesting depth of 64 (`error.SchemaTooDeep`).
- The parsed footer is charged to `max_metadata_bytes` (`error.MetadataTooLarge`) before each allocation, so a small footer cannot make the reader allocate far more than the budget.
- A file reader reads a chunk one stored page at a time, into a buffer that the call frees when it returns, so it keeps no chunk bytes between reads.

## Cursors

`ColumnCursor` takes its own limits, and the reader's smaller ones still apply.

| Option                  | Default | At the limit       |
| ----------------------- | ------- | ------------------ |
| `max_rows`              | 65,536  | ends the view      |
| `max_output_bytes`      | 8 MiB   | `OutputTooLarge`   |
| `max_stored_page_bytes` | 64 MiB  | `PageTooLarge`     |
| `max_header_bytes`      | 64 KiB  | `HeaderTooLarge`   |
| `max_decode_bytes`      | 64 MiB  | `DecodeTooLarge`   |

A cursor keeps the largest page, dictionary, and scratch it has seen, so its memory follows the page size rather than the row group size. It decompresses each page whole, and decodes its values a view at a time. `max_output_bytes` counts validity and offsets with the values; a single value that cannot fit fails rather than being split.

## Record batches

A `RecordBatchReader` has the same row and output limits per batch, and the stored-page and header limits per selected leaf. Its decode budget is one budget for the whole stream: the decoded windows, page bodies, scratch, and dictionaries of every selected leaf together, with their retained capacity, and the released storage it keeps for the next Arrow batch. The default is 64 MiB plus 4 MiB for each selected leaf: the base covers one page body at the default page limit, and each leaf's share covers its other pages, its dictionary, and its window of one batch.

The leaves of a row group are decoded in step, so the current page body of every selected leaf is held at once. A writer that stores a whole row group's column in one page makes those bodies large; set `max_decode_bytes` yourself for such files.

For a stream over a file, the peak of requested live bytes is bounded by:

```math
\text{peak} \le F + \sum_{l} \left( S_l + H + L \right) + D + O
```

- $`F`$: the footer bytes, at most `max_footer_bytes`, and the parsed footer, at most `max_metadata_bytes`.
- $`S_l`$: the stored bytes of leaf $`l`$'s current page, at most `max_stored_page_bytes`. A buffer source stores nothing, so $`S_l = 0`$.
- $`H`$: one leaf's header buffer, at most `max_header_bytes`.
- $`L`$: the stream's fixed state for one leaf: its page reader, two batches, and a view.
- $`D`$: `max_decode_bytes`: the retained decode state of every leaf, the next window of each leaf, the released storage kept for reuse, and the decode temporaries the leaves take in turn. A filtered stream's index bytes, parsed OffsetIndex locations, and the row ranges that may match its filter count here too.
- $`O`$: the copied rows of one batch, at most `max_output_bytes`, and their retained capacity.

The leaves share one stored-page buffer for compressed v1 pages and for dictionaries they do not keep, so the sum over $`S_l`$ overstates that part. Flat rows an Arrow array takes over add nothing to $`O`$: they belong to the array until it is released, outside the stream's limits.

The output limit counts each level entry as 4 bytes and each value slot as its width plus one validity byte. A byte-array slot costs its length in place of the width, and each byte-array leaf adds 4 bytes per batch for its first offset, so conservative levels and value slots are included.

A dictionary field is charged its plain output plus 4 bytes per row, and a view field its plain output plus 12 bytes per row, since a view takes 16 bytes where a plain value takes its 4-byte offset. So $`O`$ bounds both. A dictionary field's window keeps its indices and cumulative byte offsets, 4 bytes per row each, and its dictionary, all in $`D`$. $`D`$ also holds a map of 8 bytes per entry of the chunk dictionary and a table of 4 bytes per entry that a compaction keeps. A view field's views are written when its array is built, 16 bytes per row and 8 bytes for the sizes buffer, in the array's block. The window that the array adopts is counted as for a plain byte-array field.

## Whole row groups

`readRowGroup` and `readRowGroupFields` return one row group as one Arrow struct array. They read the group as a single record batch under a fixed budget of 1 GiB, which is part of the library and not an option:

| Budget covers              | At the limit     |
| -------------------------- | ---------------- |
| the group's logical output | `OutputTooLarge` |
| one stored page            | `PageTooLarge`   |
| the decode state (2 GiB)   | `DecodeTooLarge` |

A group over the budget fails with that error and returns none of its rows. Read such a group with a `RecordBatchReader`, which returns it in batches. The array a call returns holds the whole group, so the budget also bounds that array. The stored pages of all selected leaves are held together, so their sum can exceed the budget by about one page per leaf.

## Writers

| Option                      | Default   | Applies to              |
| --------------------------- | --------- | ----------------------- |
| `max_page_rows`             | 8,192     | every page              |
| `max_page_bytes`            | 1 MiB     | every page              |
| `max_dictionary_page_bytes` | 1 MiB     | every dictionary        |
| `max_footer_bytes`          | 64 MiB    | the footer              |
| `max_row_groups`            | 65,536    | the file                |
| `max_group_rows`            | 65,536    | `BufferedWriter` groups |
| `max_group_bytes`           | 64 MiB    | `BufferedWriter` groups |
| `max_group_rows`            | 1,048,576 | `RecordWriter` groups   |
| `max_group_bytes`           | 64 MiB    | `RecordWriter` groups   |

- `max_page_rows` and `max_page_bytes` are at most 2^31 - 1, the largest count a page header stores.
- Page limits split larger appends across pages. Only a single value larger than `max_page_bytes` fails, with `error.PageTooLarge`. With `coalesce_pages`, small appends are copied into one bounded pending page first.
- A dictionary-encoded chunk holds its pages until the dictionary is final, so its memory grows with the pages before the fallback, or with the whole chunk when the dictionary never reaches its bound.
- The writer's footer is capped by `max_footer_bytes`, and the row group count by `max_row_groups`; both fail with `error.MetadataTooLarge`. Bounds are computed as each page is encoded, and their retained bytes count against `max_footer_bytes`. The footer limit also bounds a conservative serialization reservation.
- A row or record larger than its group's byte limit fails with `error.GroupTooLarge`. The group limits count logical bytes (values, offsets, levels, and validity), not allocations; buffers keep their capacity for the next group. The logical charge counts 2 bytes per present definition or repetition level, the value width of each slot (a byte array adds 4 bytes of offset and its length), and one byte per nullable slot. Fixed buffers of a `BufferedWriter` are reserved on the first nonempty append.

## Arrow IPC

The IPC reader bounds one message's metadata by `max_message_metadata_bytes` (64 MiB, `error.MetadataTooLarge`), and it charges the parsed schema fields to the same bound and its body by `max_message_body_bytes` (256 MiB, `error.BodyTooLarge`), checked before the bytes are read; for a compressed body the limit also applies to the decoded size of its buffers, and the stored bytes and the decoded buffers are held together, so one message peaks at up to twice `max_message_body_bytes`. The formula above covers stream readers only; an IPC peak is bounded per message by these limits.

## Outside every limit

- The state the C codec libraries keep, such as libzstd's and Brotli's contexts: the libraries allocate it themselves, outside the allocator you pass.
- Allocator overhead, the stack, and process RSS.
- Arrays and copies a consumer holds after they were handed out.

A leaf decompresses each page into one buffer that grows to the largest page it has held, so a large page body is one allocation of its full size, and the first touch of new memory faults it in page by page. An allocator that backs large buffers with huge pages, or glibc run with `GLIBC_TUNABLES=glibc.malloc.hugetlb=1:glibc.malloc.mmap_threshold=33554432`, faults them in 2 MiB units instead, and serves blocks below 32 MiB from that heap rather than from fresh mappings, which costs less time. The bounds above count requested bytes, so they do not change with it; RSS does.
