# Performance

zparq reads a file of 60 million rows in about 15 MiB of memory, as it does one of 600,000. The numbers below compare it with eight other readers and four writers, all on one core.

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/bench-jobs-dark.png">
    <source media="(prefers-color-scheme: light)" srcset="assets/bench-jobs-light.png">
    <img alt="Four jobs, reading a whole file, three columns, and some rows, and writing a table: a row for every other tool, with its time and its memory as multiples of zparq's." src="assets/bench-jobs-light.png">
  </picture>
</p>
<p align="center"><sub><b>Figure 1.</b> Time and memory of other tools, relative to zparq. Right of the dashed line, the other tool is slower or needs more memory. A dot is the mean over the inputs of a job, and the bar their range.</sub></p>

## Read a whole file

<!-- bench: headline --> zparq reads each of the 8 files in 15 to 38 MiB of memory. The fastest other reader takes 1.3 to 1.5 times as long, and parquet-rs, which needs the least memory of the others, 1.4 to 6.0 times as much. <!-- bench end -->

For each file, zparq compared with whichever other reader was the fastest. A time of 0.70 means that zparq needs 70% of the time of that reader:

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

A stream needs memory for a batch of rows and one page of each column, so the length of the file does not matter. This is the peak memory of the whole process, in MiB, for TPC-H order lines at three sizes:

<!-- bench: growth memory -->

| Input           | zparq | parquet-rs | Arrow C++ | PyArrow | DuckDB | Polars | DataFusion | ClickHouse | zig-parquet |
| --------------- | ----: | ---------: | --------: | ------: | -----: | -----: | ---------: | ---------: | ----------: |
| 600,000 rows    |  13.7 |       53.6 |       133 |     184 |    171 |    255 |        208 |        279 |         167 |
| 6 million rows  |  15.6 |       93.4 |       352 |     398 |    205 |  1,397 |        470 |        543 |         380 |
| 60 million rows |  15.2 |        114 |     2,202 |   2,263 |    246 |  1,383 |        488 |      2,439 |         412 |

<!-- bench end -->

[Memory and limits](Memory-and-Limits#cursors-and-record-streams) explains what the memory is used for.

## Read less

Parquet stores each column separately, so reading only the columns you need saves most of the time. Here each tool reads three columns: of 19 in the taxi trips, 105 in the web clicks, and 16 in the order lines:

<!-- bench: columns times -->

| Input  | zparq (ms) | parquet-rs | Arrow C++ | PyArrow | DuckDB | Polars | DataFusion | ClickHouse | zig-parquet |
| ------ | ---------: | ---------: | --------: | ------: | -----: | -----: | ---------: | ---------: | ----------: |
| taxi   |       43.7 |       1.5x |      1.3x |    1.7x |   2.4x |   2.5x |       1.5x |       2.5x |        5.2x |
| clicks |        312 |       1.7x |      2.6x |    2.7x |   2.8x |   2.4x |       1.5x |       1.2x |        5.3x |
| orders |       57.0 |       5.1x |      8.5x |    9.1x |   4.4x |   2.2x |       3.3x |       2.0x |       16.0x |
| mean   |          - |       2.3x |      3.1x |    3.4x |   3.1x |   2.4x |       2.0x |       1.8x |        7.6x |

<!-- bench end -->

You can also skip rows, with a [range](Rows-by-Range) or a [filter](Filters-and-Pruning). If the file has a page index, zparq reads only the pages that it needs:

<!-- bench: rows times -->

| Input            | zparq (ms) | parquet-rs | PyArrow | DuckDB | Polars |
| ---------------- | ---------: | ---------: | ------: | -----: | -----: |
| 100 scattered    |       67.3 |       1.1x |   25.1x |   7.4x |  19.1x |
| 1,000 scattered  |        391 |       1.1x |    4.5x |   1.6x |   2.9x |
| a run of 100,000 |       16.6 |       1.9x |   20.0x |   6.8x |   2.7x |
| mean             |          - |       1.3x |   13.1x |   4.3x |   5.3x |

<!-- bench end -->

The file has 6 million order lines and was written by zparq. The scattered rows are single rows from all over the file: 100 of them are spread over an eighth of the pages, and 1,000 over three quarters. PyArrow reads whole row groups.

## Write a table

Every tool writes a table from memory to a file, with Zstd at level 3:

<!-- bench: write times -->

| Input   | zparq (ms) | parquet-rs | PyArrow | DuckDB | Polars |
| ------- | ---------: | ---------: | ------: | -----: | -----: |
| taxi    |        669 |       1.9x |    1.5x |   2.5x |   1.9x |
| orders  |        204 |       1.8x |    1.7x |   2.1x |   1.6x |
| reviews |        208 |       1.1x |    0.9x |   1.1x |   1.0x |
| events  |        370 |       1.8x |    1.7x |   2.8x |   1.8x |
| mean    |          - |       1.6x |    1.4x |   2.0x |   1.5x |

<!-- bench end -->

The size of the files, in MB:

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

- **Build in release mode.** A Debug build is 4 to 10 times slower ([Installation](Installation#choose-the-build-mode)).
- **Reuse the stream.** `rewind` and `selectRows` keep its buffers, so do not open a new one for every lookup.
- **Release Arrow arrays early.** If you release an array before you ask for the next one, the stream reuses its memory.
- **Use several threads yourself.** zparq starts none, but each of your threads can open its own `Reader` and take some of the row groups.

## How it is measured

- A tool is timed only if it returns the same values as zparq. The one exception is the memory table for 60 million rows, whose values are compared by the validation suite instead.
- Time is processor time, without the start of the program or the loading of a table.
- Peak memory is that of the whole process, including a Python interpreter. For writing, it is what the write needs on top of the table.
- Every tool runs on one thread with its default settings otherwise. zparq is compiled for the processor of the machine, as Zig does by default, and the others are generic builds. A generic build of zparq takes 4 to 10% longer.

[`bench/README.md`](https://github.com/eneskemalergin/zparq/blob/main/bench/README.md) has the versions, all tables, and the commands to repeat the measurements.
