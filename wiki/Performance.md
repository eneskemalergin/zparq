# Performance

The time of a job in zparq grows with the values it has to produce, and its memory hardly grows at all: a file of 600,000 order lines and one of 60 million are both read in about 15 MiB. The numbers here come from the benchmarks in the repository (`bench/`), where every tool runs on one core and is timed only when its values equal zparq's.

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/bench-jobs-dark.png">
    <source media="(prefers-color-scheme: light)" srcset="assets/bench-jobs-light.png">
    <img alt="Four jobs, reading a whole file, three columns, and some rows, and writing a table: a row for every other tool, with its time and its memory as multiples of zparq's." src="assets/bench-jobs-light.png">
  </picture>
</p>
<p align="center"><sub><b>Figure 1.</b> Every other tool against zparq, the dashed line at 1x. Right of it, zparq is ahead: the other tool takes more time or more memory. A dot is the mean over a job's inputs, and the bar behind it their range.</sub></p>

## Read a whole file

zparq's share of the time and the peak memory of the fastest other reader of each file. Under 1 favors zparq:

<!-- bench: fastest -->

| File           | Fastest other reader | Time | Peak |
| -------------- | -------------------- | ---: | ---: |
| taxi           | DataFusion           | 0.70 | 0.10 |
| taxi-2023      | DataFusion           | 0.71 | 0.11 |
| clicks-1       | DataFusion           | 0.73 | 0.07 |
| clicks-2       | DataFusion           | 0.72 | 0.06 |
| clicks-3       | DataFusion           | 0.75 | 0.08 |
| clicks-6m      | ClickHouse           | 0.78 | 0.02 |
| orders-duckdb  | DataFusion           | 0.70 | 0.04 |
| orders-pyarrow | ClickHouse           | 0.66 | 0.03 |

<!-- bench end -->

## Memory and the size of a file

A reader that streams holds a window of rows and one page of each column, whatever the length of the file. These are the peaks of the whole process, in MiB, on the order lines of TPC-H at three sizes:

<!-- bench: growth memory -->

| Input           | zparq | parquet-rs | Arrow C++ | PyArrow | DuckDB | Polars | DataFusion | ClickHouse | zig-parquet |
| --------------- | ----: | ---------: | --------: | ------: | -----: | -----: | ---------: | ---------: | ----------: |
| 600,000 rows    |  13.7 |       53.6 |       133 |     184 |    171 |    255 |        208 |        279 |         167 |
| 6 million rows  |  15.6 |       93.4 |       352 |     398 |    205 |  1,397 |        470 |        543 |         380 |
| 60 million rows |  15.2 |        114 |     2,202 |   2,263 |    246 |  1,383 |        488 |      2,439 |         412 |

<!-- bench end -->

[Memory and limits](Memory-and-Limits#cursors-and-record-streams) has the formula behind zparq's column, and the option that lowers it further.

## Read less

The fastest way to read a file is to leave most of it alone. Three columns of 105 take a fraction of the time of the whole, since a Parquet file holds each column apart:

<!-- bench: columns times -->

| Input  | zparq (ms) | parquet-rs | Arrow C++ | PyArrow | DuckDB | Polars | DataFusion | ClickHouse | zig-parquet |
| ------ | ---------: | ---------: | --------: | ------: | -----: | -----: | ---------: | ---------: | ----------: |
| taxi   |       43.7 |       1.5x |      1.3x |    1.7x |   2.4x |   2.5x |       1.5x |       2.5x |        5.2x |
| clicks |        312 |       1.7x |      2.6x |    2.7x |   2.8x |   2.4x |       1.5x |       1.2x |        5.3x |
| orders |       57.0 |       5.1x |      8.5x |    9.1x |   4.4x |   2.2x |       3.3x |       2.0x |       16.0x |
| mean   |          - |       2.3x |      3.1x |    3.4x |   3.1x |   2.4x |       2.0x |       1.8x |        7.6x |

<!-- bench end -->

Rows can be left out as well, by a [range](Rows-by-Range) or by a [filter](Filters-and-Pruning). With a page index in the file, zparq reads only the pages that hold the wanted rows:

<!-- bench: rows times -->

| Input            | zparq (ms) | parquet-rs | PyArrow | DuckDB | Polars |
| ---------------- | ---------: | ---------: | ------: | -----: | -----: |
| 100 scattered    |       67.3 |       1.1x |   25.1x |   7.4x |  19.1x |
| 1,000 scattered  |        391 |       1.1x |    4.5x |   1.6x |   2.9x |
| a run of 100,000 |       16.6 |       1.9x |   20.0x |   6.8x |   2.7x |
| mean             |          - |       1.3x |   13.1x |   4.3x |   5.3x |

<!-- bench end -->

These are rows of 6 million order lines with 16 columns, in a file that zparq wrote. PyArrow reads the whole row groups that hold them. The scattered ones are single rows from all over the file: a hundred of them touch one page in eight, and a thousand three in four.

## Write a table

The times are of the write alone, from a table in memory, with Zstd at level 3 in every writer:

<!-- bench: write times -->

| Input   | zparq (ms) | parquet-rs | PyArrow | DuckDB | Polars |
| ------- | ---------: | ---------: | ------: | -----: | -----: |
| taxi    |        669 |       1.9x |    1.5x |   2.5x |   1.9x |
| orders  |        204 |       1.8x |    1.7x |   2.1x |   1.6x |
| reviews |        208 |       1.1x |    0.9x |   1.1x |   1.0x |
| events  |        370 |       1.8x |    1.7x |   2.8x |   1.8x |
| mean    |          - |       1.6x |    1.4x |   2.0x |   1.5x |

<!-- bench end -->

The files that they make, in MB:

<!-- bench: write sizes -->

| Input   | zparq | parquet-rs | PyArrow | DuckDB | Polars |
| ------- | ----: | ---------: | ------: | -----: | -----: |
| taxi    |  46.5 |       46.4 |    46.5 |   45.4 |   59.7 |
| orders  |  13.8 |       14.2 |    14.2 |   13.7 |   14.9 |
| reviews |  12.6 |       12.5 |    12.6 |   12.4 |   12.6 |
| events  |  15.0 |       15.7 |    15.7 |   14.6 |   20.3 |

<!-- bench end -->

[What a codec costs](Codecs-and-Encodings#what-a-codec-costs) compares the codecs.

## What makes a difference in your program

- **The build mode.** A Debug build takes 4 to 10 times as long ([Installation](Installation#choose-the-build-mode)).
- **The processor.** A program built for any x86-64 processor takes 4 to 10% longer than one built for its own ([Installation](Installation#choose-the-processor)).
- **One stream, many times.** A stream keeps its buffers when you `rewind` it or move it with `selectRows`, so open it once.
- **Arrays released early.** Release each Arrow array before you ask for the next one, and the stream decodes into the same memory again.
- **Threads.** zparq starts none. Several threads can read one file, each with a `Reader` of its own and some of the row groups.

## How it is measured

- **Values first.** The digest of every column must be the same in all tools before any of them is timed.
- **Processor time**, user and system, without what a tool takes to start or to load a table. The runs of a case take turns, so all tools see the same machine.
- **Peak memory** is the most that the process held at once, interpreter and libraries included, and the median of the rounds. For a write it is what the write takes on top of the table.
- **Equal terms.** Each tool is held to one thread, and has its own defaults otherwise. zparq is built for the processor of the machine, as Zig does by default, and the others to run on many.

`bench/README.md` has the inputs, the versions, every table, and the commands to run it yourself.
