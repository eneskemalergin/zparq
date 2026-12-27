# Codecs and encodings

Three choices decide how large a file gets and how fast it is read: the compression codec, the dictionaries, and the encodings of the other values. By default, zparq compresses with Zstd at level 3, uses a dictionary where it makes a column smaller, and stores all other values as they are. Any current reader can open such a file.

These are fields of `WriterOptions`. The other writers take them as the field `writer` of their own options:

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

<p align="center"><sub><b>Figure 1.</b> If several of these apply, keep the default.</sub></p>

- `zstd` gives small files in reasonable time. A level above 3 takes much longer to write and saves only a few percent. The level hardly affects reading.
- `lz4_raw` and `snappy` give larger files that are faster to write and read. More readers support Snappy.
- `uncompressed` is the fastest if the disk can keep up.
- `gzip` and `brotli` are for readers that need them. `lz4` is a deprecated form of `lz4_raw`.

### What a codec costs

Each number is relative to the same table without compression, and is the mean of four tables: taxi trips (mostly numbers), order lines (numbers and text), film reviews (long text), and events (nested lists). The last row adds the encodings [`auto`](#encodings) to the default codec:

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

Each page is compressed on its own. Larger pages (`max_page_rows`) can therefore shrink a table with long runs of similar rows, such as a sorted one. In return, a reader has to decode more to reach a few rows.

## When a dictionary pays

With a dictionary, a column chunk stores each distinct value once, and small indices in place of the values. This shrinks a column with few distinct values a lot. A column of mostly different values, such as identifiers or measurements, would get larger. The option `dictionary` decides which columns get one:

- `auto`, the default, uses a dictionary where it makes the column chunk smaller.
- `all` uses one for every column, and `byte_arrays` for every BYTE_ARRAY column.
- `off` uses none.

BOOLEAN and INT96 columns never have one. `examples inspect` marks the columns that do:

```console
$ ./zig-out/bin/examples inspect zig-out/readings.parquet
10000 rows in 1 row group, by zparq version 0.4.0
station: 4 bytes
time int64 zstd bytes=33997 nulls=0
sensor byte_array zstd bytes=180 nulls=0 dictionary
temperature double zstd bytes=1543 nulls=200 dictionary
```

The table has four sensor names and 90 different temperatures, but 10,000 different times.

To decide, `auto` compresses the first page of a column chunk both with and without a dictionary. From that page it estimates which form will be smaller for the whole chunk:

- The next seven row groups reuse the decision, because a trial costs time. zparq tries again earlier if most values of a page are new.
- The decision is an estimate, so a chunk can end up slightly larger than it had to be.
- A page with fewer than 256 values is too small to judge, unless it is the only one of its chunk. If you append small batches to a `Writer`, set `coalesce_pages` to join them into larger pages.

A dictionary stops growing at about `max_dictionary_page_bytes`. The remaining pages of the chunk then use `encodings`. The writer keeps the pages of a chunk in memory until its dictionary is complete.

## Encodings

The option `encodings` applies to pages without a dictionary. You can choose one for each kind of value:

- `integer`: `delta_binary_packed` or `byte_stream_split`, for INT32 and INT64.
- `byte_array`: `delta_length_byte_array` or `delta_byte_array`.
- `float`: `byte_stream_split`, for FLOAT and DOUBLE.
- `fixed_len_byte_array`: `delta_byte_array` or `byte_stream_split`.
- `boolean`: `rle`.

With `auto` for one kind, or `.encodings = .auto` for all, zparq tries the encodings and uses the smallest. Timestamps, counters, and sorted keys gain the most. Of the four tables [above](#what-a-codec-costs), the events get 24% smaller and are read a third faster, and the order lines get 4% smaller. The taxi trips and the reviews do not shrink, and take 10 to 15% longer to write.

The sensor readings from [above](#when-a-dictionary-pays), rewritten with `auto`:

```console
$ ./zig-out/bin/examples convert zig-out/small.parquet zig-out/readings.parquet
zig-out/readings.parquet: 10000 rows, 36453 bytes
zig-out/small.parquet: 1539 bytes
$ ./zig-out/bin/examples inspect zig-out/small.parquet | grep time
time int64 zstd bytes=144 nulls=0
```

The trial works as for dictionaries: on the first page of a chunk, with the result reused for the next seven row groups. Because plain values are the fastest to read, another encoding must save at least 5%. `byte_stream_split` is not tried for integers and fixed-length values, so set it yourself if it suits them.

`auto` is not the default, because some readers do not support every encoding. PyArrow, DuckDB, and parquet-rs read all of them. fastparquet supports neither `byte_stream_split` nor the delta encodings for byte arrays, and Spark's support depends on its version.

## Settings of one column

Sometimes one column needs other settings than the rest, such as measurements that hardly compress. The option `columns` is a list of `ColumnOptions`, each with the `path` of a leaf column, such as `point.mz`:

- `encoding` sets the encoding of its values. This turns off its dictionary, unless you also set `dictionary` to `true`.
- `dictionary` turns its dictionary on or off.
- `compression` and `compression_level` set its codec. Columns that hardly compress are read faster with `.uncompressed`.

The elements of a list have the path `name.list.element`, and the parts of a map `name.key_value.key` and `name.key_value.value`. If the Arrow child of a list has another name than `element`, the path has that name.

A path that is not a leaf column, or an encoding that does not fit its type, fails at `init` with `error.InvalidOptions`.

## The form of a page

- **Data page v2** (`page_version`) leaves the levels uncompressed and stores the number of rows and nulls in the page header, so a reader can skip pages more easily. Version 1 is the default, because every reader supports it.
- **Checksums** (`checksums`) let a reader notice a damaged page before it decodes it. They are on by default.
