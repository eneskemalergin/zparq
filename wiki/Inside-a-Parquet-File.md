# Inside a Parquet file

A Parquet file stores a table one column at a time. The rows are cut into row groups; inside a row group each column's values sit together in a column chunk; and each chunk is a run of pages, the unit that is compressed, checksummed, and decoded. A footer at the end of the file says where every chunk is, so a reader can go straight to the columns it wants.

## The layout

`pruning.parquet`, one of the test files, holds 3000 rows of four columns (`id`, `key`, `name`, and a list column `tags`) in three row groups of 1000 rows. PyArrow wrote it with small pages, so the structure shows at a glance:

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/file-layout-dark.png">
    <source media="(prefers-color-scheme: light)" srcset="assets/file-layout-light.png">
    <img alt="pruning.parquet drawn to byte scale: the PAR1 magic, three row groups of four column chunks each, the page index, the footer, and the closing PAR1; below, the id chunk of row group 0 opened into four pages of 256, 256, 256, and 232 rows." src="assets/file-layout-light.png">
  </picture>
</p>
<p align="center"><sub><b>Figure 1.</b> The 76,862 bytes of <code>pruning.parquet</code> in file order. The amber chunk, the <code>id</code> column of row group 0, holds its 1000 values in four pages.</sub></p>

- The file starts and ends with the four bytes `PAR1`. Just before the last `PAR1` is a 4-byte little-endian length: the footer's size, here 1,410 bytes.
- The footer is a Thrift structure that holds the schema, every row group, and for every column chunk its offset, its size, its codec, its encodings, and the statistics its writer recorded. A reader reads it first and seeks from there.
- A column chunk holds one leaf column for one row group. Here every row group has four chunks, one per leaf, in schema order.
- The page index (a ColumnIndex and an OffsetIndex per chunk) sits between the last row group and the footer. It records each page's minimum, maximum, and null count, and where each page starts and which row it starts at.

zparq's `openBuffer` and `openFile` check the magic at both ends, read the footer's length from the last eight bytes, and read and parse the footer, which `max_footer_bytes` (64 MiB by default) bounds, and the parsed footer is bounded by `max_metadata_bytes` (256 MiB by default). Nothing else is read until a column is asked for.

## Pages

A page is a header followed by a body. The header gives the page's type, its compressed and uncompressed sizes, its value count, and optionally a CRC-32 of the stored body; the body holds the levels and the values, compressed with the chunk's codec in the way the page's version sets.

- A **dictionary page**, when a chunk has one, comes first. It holds each distinct value once, in PLAIN encoding, and data pages store indices into it instead of the values. A writer whose dictionary grows too large switches the rest of the chunk to plain values: `dictionary_fallback.parquet` has one page of indices, then PLAIN pages.
- A **data page v1** stores the levels and the values together, and compresses them together.
- A **data page v2** stores the levels uncompressed in front of the values and compresses only the values. Its header also records the null count and the row count.

When a page header carries a CRC, zparq checks it against the stored bytes before decoding and fails with `PageChecksumMismatch` when it differs; `verify_checksums` in the reader options turns the check off. The encodings and codecs zparq decodes are listed on [Coverage](Coverage#encodings-and-codecs).

## Levels

A column of plain numbers needs only its values and a mark for each null. A column of lists needs more: where each row's list starts, whether the list itself is null or empty, and whether an element inside it is null. Parquet stores this as two small integers per entry, the definition level and the repetition level.

The `items` column of `nested_strings.parquet` is an optional list of optional strings, so its leaf has three optional or repeated levels above it and a maximum definition level of 3. Its four rows become six entries:

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/levels-dark.png">
    <source media="(prefers-color-scheme: light)" srcset="assets/levels-light.png">
    <img alt="The four rows null, empty list, list of one null, and list of a, null, bb become six entries with definition levels 0 1 2 3 2 3 and repetition levels 0 0 0 0 1 1; the entries a and bb are filled in amber." src="assets/levels-light.png">
  </picture>
</p>
<p align="center"><sub><b>Figure 2.</b> Only the two amber entries, at definition level 3, carry a string. Repetition level 0 starts a new row, so row 3 is the entry at 0 and the two at 1 after it.</sub></p>

- **Definition level** counts how many of the optional or repeated levels above the leaf are present. 0: the list is null. 1: the list exists but is empty. 2: an element exists but is null. 3: the string is there.
- **Repetition level** says where an entry continues. 0 starts a new row; 1 adds another element to the current row's list.
- A flat optional column has a maximum definition level of 1 and no repetition levels: one entry per row, 0 for null and 1 for a value. A required flat column stores no levels at all.

zparq hands these levels back unchanged, and from them also builds the layout Arrow uses for lists: one value slot per list element, null elements included, and each row's range of slots. [Reading columns](Reading-Columns#lists-and-nesting) shows both for this file.

## Statistics and the page index

The footer can give every column chunk a null count and, when the column's type has an order, its minimum and maximum. The page index, when the writer adds one, gives the same per page, with the row each page starts at. A reader that knows it needs only `id` 2500 to 2600 can skip whole row groups by their statistics and whole pages by their index; [Filters and pruning](Filters-and-Pruning) shows which ones zparq skips in this file.
