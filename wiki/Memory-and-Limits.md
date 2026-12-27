# Memory and limits

zparq allocates from the allocator that you pass in, and it sets no limit on the size of a file, a row, or a value. What it refuses is only what the format or an integer type cannot hold, and the errors for that are listed below. How much memory a job needs depends mostly on the size of the pages and on the number of columns you read, not on the length of the file.

## Set a ceiling

To limit memory, pass an allocator that stops at a size. A call that needs more fails with `OutOfMemory`, frees what it allocated, and leaves the reader usable. Zig's `DebugAllocator` can do this:

```zig
var capped: std.heap.DebugAllocator(.{ .enable_memory_limit = true }) = .{ .requested_memory_limit = 512 * 1024 * 1024 };
const gpa = capped.allocator();
```

Do this if your program opens files from strangers. zparq compares the sizes that a file states with the bytes that are there before it allocates, so a damaged header cannot make it reserve gigabytes. But a small and valid file can still contain a lot of data, such as a page with one value repeated a billion times.

## Sizes that are refused

- `PageTooLarge`: when writing, a page or a value of more than 2^31 - 1 bytes, the largest size that a page header can state.
- `FooterTooLarge`: when writing, a footer of more than 4 GiB, or a metadata string of more than 2^31 - 1 bytes.
- `ChunkTooLarge`: a column chunk of 2^32 entries or more that is read whole. Read it in batches instead.
- `OffsetOverflow`: more than 2^31 - 1 bytes of strings in one Arrow array with 32-bit offsets. Use smaller batches.
- `DictionaryTooLarge`: more entries in the dictionary of a batch than its 32-bit indices can count.
- `SchemaTooDeep`: a schema with more nested levels than `max_nesting`, 64 by default. It protects the stack, and you can raise it.

## Cursors and record streams

A view or a batch ends at `max_rows` (65,536 by default) or at `max_output_bytes` (8 MiB). A single value or record that is larger gets a view or a batch of its own.

A stream keeps one decompressed page of each column that you select, and a cursor one page of its column. Most writers make pages of about 1 MiB. Some store a whole column of a row group in one page, among them DuckDB and [DIA-NN](https://github.com/vdemichev/DiaNN) 2. Reading fewer columns then saves the most memory. Large Snappy pages, which DuckDB writes by default, are the exception: zparq decompresses them in steps and usually keeps only 96 KiB of each.

If you need an upper bound, the memory of a stream over a file is at most:

```math
\text{peak} \le F + \sum_{l} \left( S_l + P_l + K_l + H_l + L \right) + 3 \cdot O
```

- $`F`$: the footer, stored and parsed.
- For each selected leaf column $`l`$: $`S_l`$ is its largest page as stored (0 if the file is in memory, and at most 256 KiB for Snappy), $`P_l`$ its largest decompressed page, $`K_l`$ its dictionary with 4 bytes per entry (12 for a field in `dictionary_fields`), and $`H_l`$ its longest page header, usually a few hundred bytes.
- $`L`$: a small fixed amount for each column. All columns also share one buffer of 16 KiB.
- $`O`$: the size of a batch, which is at most `max_output_bytes` unless a single record is larger. It counts three times: for the values being decoded, for the batch you have, and for the buffers of the one before.

Arrow arrays that you keep come on top of this. A `TableReader` also has a block of rows, of at most 256 KiB and the lists in it.

`max_output_bytes` counts the decoded values with their offsets, levels, and one byte per value for nulls.

## Whole columns and row groups

`readColumn` and `readColumnInto` keep the whole decoded column chunk in memory, and `readRowGroup` a whole row group. Use a cursor or a stream if that is too much.

## Writers

These options set the size of pages and row groups:

| Option                      | Default | Limits               |
| --------------------------- | ------: | -------------------- |
| `max_page_rows`             |   8,192 | page                 |
| `max_page_bytes`            |   1 MiB | page                 |
| `max_dictionary_page_bytes` |   1 MiB | dictionary of a chunk |
| `max_bound_bytes`           |   4,096 | longest bound kept   |
| `max_group_bytes`           |  64 MiB | row group            |

`max_group_rows` also ends a row group: at 65,536 rows for a `BufferedWriter`, and at 1,048,576 for a `RecordWriter` or a `TableWriter`. A single value or row that is larger than a page or a row group gets one of its own. `max_group_bytes` counts the data before encoding and compression.

What a writer keeps in memory:

- **The compressed pages of the current row group.** Parquet stores the columns of a row group one after the other, so a `RecordWriter` can write only the first column right away. The others wait until the group ends. This is most of its memory, and roughly the compressed size of a row group. A `Writer` gets its columns one by one, so it does not have to wait.
- **One open page for each column,** and only one in total for a `Writer`.
- **The dictionaries** of the open columns, each up to about `max_dictionary_page_bytes`, plus a hash table.
- **A row buffer,** only in a `TableWriter` and only for `append`: up to 256 KiB of rows and 128 KiB of strings and lists.
- **The footer,** which grows with every page and row group.

To use less memory, lower `max_group_bytes`.

## Arrow IPC

Each message is kept in memory as a whole. If it is compressed, both forms are in memory while it is decompressed. zparq reads it in steps, so a wrong size in a damaged message does not reserve memory.

## Outside the allocator

The compression libraries allocate their own state with `malloc`, and your allocator does not see it. A writer with the default codec needs about 1 MiB for it.
