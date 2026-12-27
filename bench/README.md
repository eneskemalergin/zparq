# Benchmarks

Time and memory of zparq and eight other Parquet readers, four of which also write. Every tool runs on one core, and is timed only if it returns the same values as zparq.

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="../wiki/assets/bench-jobs-dark.png">
    <source media="(prefers-color-scheme: light)" srcset="../wiki/assets/bench-jobs-light.png">
    <img src="../wiki/assets/bench-jobs-light.png" alt="Four jobs, reading a whole file, three columns, and some rows, and writing a table: a row for every other tool, with its time and its memory as multiples of zparq's" width="100%">
  </picture>
</p>
<p align="center"><sub>Time and memory of other tools, relative to zparq. Right of the dashed line, the other tool is slower or needs more memory. A dot is the mean over the inputs of a job, and the bar their range.</sub></p>

Look at the ratios more than at the times, which depend on the machine. The tables are generated from the files in `results/`.

<!-- bench: machine -->

Measured on one core of an AMD Ryzen 9 3950X: zparq at cea9658, built by Zig 0.16.0, parquet-rs 57.3.1, Arrow C++ 25.0.1, PyArrow 25.0.1, DuckDB 1.5.5, Polars 2.1.0, DataFusion 55.0.0, ClickHouse 26.8.46.6, zig-parquet 0.3.0.

<!-- bench end -->

## Read a whole file

Every column of a file, as Arrow batches of 65,536 rows. The time of zparq, and that of the other readers as multiples of it:

<!-- bench: read times -->

| Input          | zparq (ms) | parquet-rs | Arrow C++ | PyArrow | DuckDB | Polars | DataFusion | ClickHouse | zig-parquet |
| -------------- | ---------: | ---------: | --------: | ------: | -----: | -----: | ---------: | ---------: | ----------: |
| taxi           |        178 |       1.5x |      1.7x |    1.9x |   2.5x |   2.7x |       1.4x |       2.2x |        8.1x |
| taxi-2023      |        190 |       1.5x |      1.9x |    2.0x |   2.5x |   2.6x |       1.4x |       2.4x |        7.6x |
| clicks-1       |        446 |       1.7x |      2.5x |    2.8x |   4.1x |   3.2x |       1.4x |       1.4x |           - |
| clicks-2       |        401 |       1.7x |      2.9x |    2.9x |   3.4x |   3.2x |       1.4x |       1.5x |           - |
| clicks-3       |        414 |       1.8x |      2.7x |    2.8x |   3.9x |   3.1x |       1.3x |       1.6x |           - |
| clicks-6m      |      2,223 |       1.7x |      3.0x |    3.0x |   3.9x |   2.7x |       1.4x |       1.3x |           - |
| orders-duckdb  |        421 |       1.7x |      2.9x |    3.0x |   3.3x |   3.7x |       1.4x |       1.6x |        7.5x |
| orders-pyarrow |        484 |       2.5x |      4.3x |    4.4x |   3.7x |   2.2x |       1.8x |       1.5x |        7.3x |
| mean           |          - |       1.8x |      2.6x |    2.8x |   3.4x |   2.9x |       1.4x |       1.7x |           - |

<!-- bench end -->

The peak memory of each process, in MiB:

<!-- bench: read memory -->

| Input          | zparq | parquet-rs | Arrow C++ | PyArrow | DuckDB | Polars | DataFusion | ClickHouse | zig-parquet |
| -------------- | ----: | ---------: | --------: | ------: | -----: | -----: | ---------: | ---------: | ----------: |
| taxi           |  22.9 |       32.7 |       144 |     204 |    139 |    537 |        226 |        325 |         259 |
| taxi-2023      |  25.4 |       35.2 |       138 |     208 |    139 |    591 |        228 |        356 |         363 |
| clicks-1       |  35.4 |        140 |       432 |     562 |    333 |  1,182 |        491 |        598 |           - |
| clicks-2       |  32.6 |        125 |       474 |     584 |    312 |  1,168 |        540 |        665 |           - |
| clicks-3       |  37.9 |        128 |       454 |     558 |    346 |  1,089 |        481 |        610 |           - |
| clicks-6m      |  32.2 |        152 |     1,325 |   1,420 |    468 |  2,233 |        503 |      1,500 |           - |
| orders-duckdb  |  15.7 |       93.6 |       352 |     397 |    235 |  1,402 |        426 |        547 |         381 |
| orders-pyarrow |  15.2 |       31.4 |       320 |     372 |    173 |    229 |        185 |        468 |        50.6 |

<!-- bench end -->

zig-parquet is not timed on the clicks, because it returns wrong values for 8- and 16-bit integers. The files:

<!-- bench: read inputs -->

- **taxi**: 3.0 million rows of 19 columns, mostly numbers, Zstd.
- **taxi-2023**: 3.3 million rows of the same columns in one row group, Zstd.
- **clicks-1**: 1 million rows of 105 columns, Snappy.
- **clicks-2**: 1 million rows of 105 columns, Snappy.
- **clicks-3**: 1 million rows of 105 columns, Snappy.
- **clicks-6m**: 6 million rows, those of clicks-1 six times, Snappy.
- **orders-duckdb**: 6 million order lines, written by DuckDB, Snappy.
- **orders-pyarrow**: 6 million order lines, written by PyArrow, Snappy.

<!-- bench end -->

- The taxi files are from the NYC Taxi and Limousine Commission, and the clicks from ClickHouse's web analytics set. The order lines are the `lineitem` table of TPC-H at scale 1.

## Read three columns

The same readers, for three columns of a file:

<!-- bench: columns times -->

| Input  | zparq (ms) | parquet-rs | Arrow C++ | PyArrow | DuckDB | Polars | DataFusion | ClickHouse | zig-parquet |
| ------ | ---------: | ---------: | --------: | ------: | -----: | -----: | ---------: | ---------: | ----------: |
| taxi   |       43.7 |       1.5x |      1.3x |    1.7x |   2.4x |   2.5x |       1.5x |       2.5x |        5.2x |
| clicks |        312 |       1.7x |      2.6x |    2.7x |   2.8x |   2.4x |       1.5x |       1.2x |        5.3x |
| orders |       57.0 |       5.1x |      8.5x |    9.1x |   4.4x |   2.2x |       3.3x |       2.0x |       16.0x |
| mean   |          - |       2.3x |      3.1x |    3.4x |   3.1x |   2.4x |       2.0x |       1.8x |        7.6x |

<!-- bench end -->

In MiB:

<!-- bench: columns memory -->

| Input  | zparq | parquet-rs | Arrow C++ | PyArrow | DuckDB | Polars | DataFusion | ClickHouse | zig-parquet |
| ------ | ----: | ---------: | --------: | ------: | -----: | -----: | ---------: | ---------: | ----------: |
| taxi   |  10.6 |       14.4 |      70.9 |     122 |    112 |    185 |        165 |        230 |        36.8 |
| clicks |  16.4 |       37.8 |       393 |     450 |    176 |    520 |        454 |        544 |        72.5 |
| orders |  7.60 |       11.8 |       108 |     158 |    116 |    127 |        155 |        263 |        14.5 |

<!-- bench end -->

<!-- bench: columns inputs -->

- **taxi**: a time, a distance, and a fare of 19 columns, 3.0 million rows.
- **clicks**: an id, a time, and a text of 105 columns, 6 million rows.
- **orders**: a price, a discount, and a date of 16 columns, 6 million rows.

<!-- bench end -->

## Read rows by their position

Single rows and ranges of the order lines, from a file with a page index that zparq wrote. Only readers that can seek take part. PyArrow reads whole row groups and then selects the rows:

<!-- bench: rows times -->

| Input            | zparq (ms) | parquet-rs | PyArrow | DuckDB | Polars |
| ---------------- | ---------: | ---------: | ------: | -----: | -----: |
| 100 scattered    |       67.3 |       1.1x |   25.1x |   7.4x |  19.1x |
| 1,000 scattered  |        391 |       1.1x |    4.5x |   1.6x |   2.9x |
| a run of 100,000 |       16.6 |       1.9x |   20.0x |   6.8x |   2.7x |
| mean             |          - |       1.3x |   13.1x |   4.3x |   5.3x |

<!-- bench end -->

In MiB:

<!-- bench: rows memory -->

| Input            | zparq | parquet-rs | PyArrow | DuckDB | Polars |
| ---------------- | ----: | ---------: | ------: | -----: | -----: |
| 100 scattered    |  6.20 |       8.60 |     441 |    156 |  1,383 |
| 1,000 scattered  |  6.20 |       8.40 |     439 |    159 |    905 |
| a run of 100,000 |  13.2 |       21.8 |     439 |    131 |    145 |

<!-- bench end -->

<!-- bench: rows inputs -->

- **100 scattered**: single rows of 6 million order lines, all 16 columns, which touch one page in eight.
- **1,000 scattered**: the same, which touch three pages in four.
- **a run of 100,000**: rows that follow each other, of the same file.

<!-- bench end -->

## Read a table of another size

Peak memory in MiB for order lines at three sizes, written by DuckDB. The values are not compared in this suite, because that takes minutes for 60 million rows. `bash validation/run.sh peers --tier full` compares them, for all readers except zig-parquet:

<!-- bench: growth memory -->

| Input           | zparq | parquet-rs | Arrow C++ | PyArrow | DuckDB | Polars | DataFusion | ClickHouse | zig-parquet |
| --------------- | ----: | ---------: | --------: | ------: | -----: | -----: | ---------: | ---------: | ----------: |
| 600,000 rows    |  13.7 |       53.6 |       133 |     184 |    171 |    255 |        208 |        279 |         167 |
| 6 million rows  |  15.6 |       93.4 |       352 |     398 |    205 |  1,397 |        470 |        543 |         380 |
| 60 million rows |  15.2 |        114 |     2,202 |   2,263 |    246 |  1,383 |        488 |      2,439 |         412 |

<!-- bench end -->

## Write a table

A table in memory is written to one file, with Zstd at level 3 and row groups of up to 2^20 rows. For zparq this means a higher `max_group_bytes`. All other settings are the defaults of each writer, and for zparq they include a page index and page checksums. The time does not include loading the table:

<!-- bench: write times -->

| Input   | zparq (ms) | parquet-rs | PyArrow | DuckDB | Polars |
| ------- | ---------: | ---------: | ------: | -----: | -----: |
| taxi    |        669 |       1.9x |    1.5x |   2.5x |   1.9x |
| orders  |        204 |       1.8x |    1.7x |   2.1x |   1.6x |
| reviews |        208 |       1.1x |    0.9x |   1.1x |   1.0x |
| events  |        370 |       1.8x |    1.7x |   2.8x |   1.8x |
| mean    |          - |       1.6x |    1.4x |   2.0x |   1.5x |

<!-- bench end -->

The size of the file, in MB:

<!-- bench: write sizes -->

| Input   | zparq | parquet-rs | PyArrow | DuckDB | Polars |
| ------- | ----: | ---------: | ------: | -----: | -----: |
| taxi    |  46.5 |       46.4 |    46.5 |   45.4 |   59.7 |
| orders  |  13.8 |       14.2 |    14.2 |   13.7 |   14.9 |
| reviews |  12.6 |       12.5 |    12.6 |   12.4 |   12.6 |
| events  |  15.0 |       15.7 |    15.7 |   14.6 |   20.3 |

<!-- bench end -->

The memory needed for writing, on top of the table, in MiB:

<!-- bench: write memory -->

| Input   | zparq | parquet-rs | PyArrow | DuckDB | Polars |
| ------- | ----: | ---------: | ------: | -----: | -----: |
| taxi    |  21.9 |       31.7 |    43.0 |    479 |   91.3 |
| orders  |  18.0 |       31.8 |    56.1 |    203 |   52.6 |
| reviews |  3.70 |       25.8 |    11.8 |   90.1 |   51.1 |
| events  |  18.6 |       30.1 |    39.9 |    436 |    187 |

<!-- bench end -->

<!-- bench: write inputs -->

- **taxi**: 3.0 million rows of 19 columns, mostly numbers.
- **orders**: 600,000 order lines, numbers and text.
- **reviews**: 25,000 film reviews, long text.
- **events**: 1 million rows with lists and structs.

<!-- bench end -->

## Choose a codec

This suite runs only zparq, with every codec. Its results are in the wiki, in [Codecs and encodings](https://github.com/eneskemalergin/zparq/wiki/Codecs-and-Encodings#what-a-codec-costs).

## Method

- **Same values.** Each tool prints a digest of every column it reads. For writing, zparq digests the file that each tool wrote. If a digest differs, the run stops.
- **Same work.** Each reader returns batches of 65,536 rows, and the program around it reads every byte of them once. ClickHouse has no such interface, so it decodes into its own columns.
- **Same machine.** [zebrac](https://github.com/eneskemalergin/zebrac) runs all tools of a case in turns, in a changing order. The first round is a warm-up and is not counted.
- **Processor time,** user and system, not wall time. It is less sensitive to other programs on the machine. The best of five rounds counts, because other programs can only make a run slower. Repeated runs differ by 6 to 10%.
- **Without startup.** The time to read a file of eight rows, or to load the table, is measured too and subtracted. Python tools need 0.1 to 0.3 seconds before they start to read.
- **Peak memory** is the median of the rounds, for the whole process.
- **One thread,** and default settings otherwise. zparq is compiled for the processor of the machine, as Zig does by default, while the other tools are generic builds. A generic build of zparq takes 4 to 10% longer.

The functions that are timed:

- **zparq:** `RecordBatchReader`, `RecordWriter`
- **parquet-rs:** `ParquetRecordBatchReader`, `ArrowWriter`
- **Arrow C++:** `GetRecordBatchReader`
- **PyArrow:** `iter_batches`, `write_table`
- **DuckDB:** `to_arrow_reader`, `COPY`
- **Polars:** `sink_batches`, `write_parquet`
- **DataFusion:** the Arrow stream of a DataFrame
- **ClickHouse:** a query with `FORMAT Null`
- **zig-parquet:** `columnBatches`

## Run it

You need Linux with systemd, [zebrac](https://github.com/eneskemalergin/zebrac) on the path, about 8 GB of disk space, and what [`tools/README.md`](../tools/README.md#requirements) lists. Install the other tools and the files, and build zparq's programs:

```bash
bash tools/install.sh build python parquet-rs arrow-cpp clickhouse zig-parquet real-data
(cd validation && zig build -Doptimize=ReleaseFast -p zig-out/fast)   # `fast` on Zig 0.17
```

Then:

```bash
python3 bench/bench.py list                    # suites, inputs, and tools
python3 bench/bench.py run                     # everything, about 35 minutes
python3 bench/bench.py run write --case taxi   # one input, about a minute
python3 bench/report.py                        # update the tables here, in README.md, and in the wiki
python3 bench/figures.py                       # draw the figures, with ImageMagick
```

Each run is limited to one core and 8 GB of memory. Runs that are started at the same time wait for each other. Set `ZPARQ_ZIG` if your Zig command is not `zig`.

## Compare two versions

`compare.py` shows in about a minute whether a change made zparq faster or slower:

```bash
python3 bench/compare.py                 # the working tree against main
python3 bench/compare.py v0.2.0          # against any revision
python3 bench/compare.py HEAD~1 --seconds 20 --reads hits_1 --writes --snappy
```

It builds both versions, runs them in turns on 17 reads and writes, and prints times, instructions, and peak memory. For differences of a few percent, trust the instructions. They do not depend on what else the machine is doing. This also needs `perf` and GNU `time`.
