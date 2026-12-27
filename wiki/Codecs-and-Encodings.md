# Codecs and encodings

Three choices decide how large a file gets and how fast it is read: the codec that compresses its pages, whether a column has a dictionary, and how the other values are encoded. The defaults compress with Zstd at level 3, give a column a dictionary where that makes it smaller, and leave the rest as plain values. Such a file opens in PyArrow, DuckDB, Polars, and parquet-rs without an option.

These are the options of `WriterOptions` that make the choices. `BufferedWriter` and `RecordWriter` take them as `.writer`:

| Option              | Default       | Sets                       |
| ------------------- | ------------- | -------------------------- |
| `compression`       | `.zstd`       | page codec                 |
| `compression_level` | codec default | codec level                |
| `dictionary`        | `.auto`       | columns with a dictionary  |
| `encodings`         | PLAIN         | values without one         |
| `columns`           | none          | settings of single columns |
| `page_version`      | `.v1`         | data page format           |
| `coalesce_pages`    | `false`       | join small appends         |
| `checksums`         | `true`        | page CRC-32                |

Limits on pages, dictionaries, and row groups are in [Memory and limits](Memory-and-Limits#writers).

## Which codec

It depends on where the file goes:

```mermaid
flowchart TD
    Q{"Where does the file go?"} -->|"it is kept, sent,<br/>or read over a network"| Z["zstd<br/>the default"]
    Q -->|"it is read often<br/>from a fast disk"| L["lz4_raw or snappy"]
    Q -->|"it stays in memory<br/>for a short time"| U["uncompressed"]
    Q -->|"to a reader without Zstd"| S["snappy, then gzip"]
```

<p align="center"><sub><b>Figure 1.</b> The codec by where a file goes. A file that several of these fit is best left with the default.</sub></p>

- `zstd` makes the smallest files for the time it takes. A level above 3 takes much longer to write and saves a few percent. The level hardly changes how fast a file is read.
- `lz4_raw` and `snappy` make larger files that are written and read faster. The two are close to each other. More readers know Snappy, since it is older in the format.
- `uncompressed` is the fastest as long as the disk is not the slower part.
- `gzip` and `brotli` are there for readers that need them, and `lz4` is the deprecated form of `lz4_raw`.

### What a codec costs

The mean of four tables with the default dictionaries, against the same table without a codec: taxi rides, mostly numbers, order lines of numbers and text, long film reviews, and events with lists. zparq writes them from memory and reads them back whole. The last row is the default codec with the encodings [`auto`](#encodings):

<!-- bench: codecs -->

| Codec         | Size | Time to write | Time to read |
| ------------- | ---: | ------------: | -----------: |
| none          | 1.00 |           1.0 |          1.0 |
| Snappy        | 0.65 |           1.7 |          1.4 |
| LZ4_RAW       | 0.65 |           1.7 |          1.3 |
| Gzip          | 0.48 |           2.7 |          2.3 |
| Zstd 1        | 0.48 |           2.2 |          1.9 |
| Zstd 3        | 0.45 |           2.6 |          2.1 |
| Zstd 9        | 0.44 |           9.3 |          2.0 |
| Brotli 4      | 0.46 |           6.2 |          3.8 |
| Zstd 3 + auto | 0.42 |           2.6 |          1.9 |

<!-- bench end -->

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/bench-codecs-dark.png">
    <source media="(prefers-color-scheme: light)" srcset="assets/bench-codecs-light.png">
    <img alt="A row for each codec, with the size of a file, the time to write it, and the time to read it as multiples of those without a codec. Zstd at level 3 is near the smallest size, and writes it in a fraction of the time of Zstd at level 9 and Brotli. Snappy and LZ4 are the fastest of the codecs and leave the largest files." src="assets/bench-codecs-light.png">
  </picture>
</p>
<p align="center"><sub><b>Figure 2.</b> Each codec against none, the dashed line at 1x. A dot is the mean of the four tables, and the bar behind it their range. Zstd at level 3, the default, is marked.</sub></p>

`compression_level` takes a Zstd level from 1 to 22 or a Brotli quality from 0 to 11, and the defaults are 3 and 4. A level that the codec does not have fails at `init` with `error.InvalidOptions`.

A codec sees one page at a time. A table with long stretches of similar rows, such as a sorted one, therefore gets smaller with larger pages (`max_page_rows`), and a reader then decodes more to reach a few rows.

## When a dictionary pays

A dictionary chunk starts with a page that holds each distinct value once, and its data pages hold small indices into it. That shrinks a column of few distinct values many times over, and it makes a column of mostly different ones, such as identifiers or measured numbers, larger. `dictionary` decides which columns get one:

- `auto`, the default, gives a column chunk a dictionary only as long as the chunk is smaller with it.
- `all` gives every chunk one, and `byte_arrays` those of BYTE_ARRAY columns, whether it makes them smaller or not.
- `off` gives none.

BOOLEAN and INT96 columns never have one. In a file, `RLE_DICTIONARY` among the encodings of a chunk shows it, and so does the last word of a line here:

```console
$ ./zig-out/bin/examples inspect zig-out/readings.parquet
10000 rows in 1 row groups, by zparq version 0.4.0
station: 4 bytes
time int64 zstd bytes=33997 nulls=0
sensor byte_array zstd bytes=180 nulls=0 dictionary
temperature double zstd bytes=1543 nulls=200 dictionary
```

Four sensor names and 90 different temperatures pay for a dictionary, and 10,000 different times do not.

This is how `auto` finds out:

- The writer compresses the first page of a chunk both ways, as indices and in the encoding that the column has without a dictionary. It also sees whether new values become rarer within the page, and so what the dictionary is worth to the pages after it. If it is not worth its size, the chunk has none.
- After a clear answer, a later page is compressed both ways only when most of its values are new. After a close one, that happens when the chunk has four times as many values. The dictionary ends there if it does not pay any longer.
- The chunks of the next seven row groups go by the answer, since a trial in each would cost much where row groups are short. They ask again if most values of a page are new.
- A chunk of one page that is tried gets the smaller form. For longer ones the answer is an estimate, so a chunk can end up a little larger than the smaller form would be. Pages with fewer than 256 values say too little and are not tried, so small appends to a `Writer` need `coalesce_pages`.

A dictionary also has a bound, `max_dictionary_page_bytes`. The page that crosses it stays dictionary encoded, and every later page of the chunk uses `encodings`. A page of byte arrays ends at the row that crosses the bound, so the dictionary passes it by the value of one row at most. A page of numbers is looked up as a whole, so there it can be the values of one page. Until the dictionary is final, the writer holds the chunk's pages.

## Encodings

`encodings` sets how the pages without a dictionary hold their values, for each kind of value:

- `integer`: `delta_binary_packed` or `byte_stream_split`, for INT32 and INT64.
- `byte_array`: `delta_length_byte_array` or `delta_byte_array`.
- `float`: `byte_stream_split`, for FLOAT and DOUBLE.
- `fixed_len_byte_array`: `delta_byte_array` or `byte_stream_split`.
- `boolean`: `rle`.

You do not have to know which one suits a column. `auto` for a kind of value, or `.encodings = .auto` for every kind, tries them and takes the smallest. Timestamps, counters, and sorted keys gain most. Of the four tables [above](#what-a-codec-costs), the events shrink by 24% and are read a third faster, and the order lines shrink by 4%. The rides and the reviews stay as large as they were, and take 10 to 15% longer to write.

The readings from [above](#when-a-dictionary-pays), written again with `auto`:

```console
$ ./zig-out/bin/examples convert zig-out/small.parquet zig-out/readings.parquet
zig-out/readings.parquet: 10000 rows, 36453 bytes
zig-out/small.parquet: 1539 bytes
$ ./zig-out/bin/examples inspect zig-out/small.parquet | grep time
time int64 zstd bytes=144 nulls=0
```

- The writer tries the encodings on the first page of a chunk that has no dictionary, and with `dictionary: auto` it compares them with the dictionary too. The next seven row groups go by the answer.
- PLAIN is read fastest, so another encoding has to save 5%. A page of fewer than 256 values is not tried, unless no other follows.
- It tries `delta_binary_packed` for integers, `byte_stream_split` for FLOAT and DOUBLE, both delta encodings for byte arrays, `delta_byte_array` for fixed-length values, and `rle` for booleans.

It is not the default, because some readers do not know every encoding. PyArrow, DuckDB, and parquet-rs read all of them. fastparquet has neither `byte_stream_split` nor the delta encodings of byte arrays, and which of them the vectorized reader of Spark takes depends on its version. Leave out the kind that your reader refuses.

The delta encoders write blocks of 128 values in four miniblocks. `delta_byte_array` shares each value's prefix with the previous value, for fixed-width values too.

## Settings of one column

A table can have measured numbers that hardly shrink beside text that shrinks well. `columns` lists `ColumnOptions`, each for one leaf, named by its `path`, such as `point.mz`:

- `encoding` names the encoding of its values. It is used from the first page on, so the column's dictionary is off unless `dictionary` is true.
- `dictionary` turns the column's dictionary on or off, whatever the policy.
- `compression` names its codec, and `compression_level` the level. Without a level, a codec named here has its default. Numbers that hardly shrink are read faster without a codec.

From Arrow, the elements of a list are `name.list.element`, or whatever name the Arrow child has in place of `element`, and the parts of a map are `name.key_value.key` and `name.key_value.value`.

A path that names no leaf, or an encoding or a dictionary that the leaf's type does not have, fails at `init` with `error.InvalidOptions`. A codec or a level fails there as it does for the file.

## The form of a page

- **Data page v2** (`page_version`) stores the repetition and definition levels uncompressed, ahead of the values, which are compressed alone, and only when that makes them smaller. Its header has the byte lengths of the levels, the null count, and the row count, so a reader can count rows without decompressing the page. Version 1 is the default, since readers that predate version 2 know it too.
- **Checksums** (`checksums`) cover the stored bytes of each page, and a reader that checks them finds a damaged page before it decodes it.
- **Codec state.** Zstd keeps one context from the first page until `deinit`. Brotli creates an encoder for each page. Gzip writes one libdeflate level-1 member per page, and LZ4 one Hadoop frame per page.
