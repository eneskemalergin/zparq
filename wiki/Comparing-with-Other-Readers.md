# Comparing with other readers

zparq is for Zig programs that read and write Parquet themselves. For many other jobs, another tool is the better choice. And sometimes two readers return different values for the same file. Both are listed here.

```mermaid
flowchart TD
    Q{"What do you need?"} -->|"SQL, joins, sums<br/>over groups"| E["DuckDB, ClickHouse,<br/>Polars, DataFusion"]
    Q -->|"columns or rows<br/>inside a program"| L{"Which language?"}
    L -->|Zig| Z["zparq<br/>or zig-parquet"]
    L -->|"C++, Python, R"| A["Arrow C++, PyArrow"]
    L -->|Rust| R["parquet-rs"]
    Z -. "Arrow stream<br/>or IPC file" .-> E
    Z -. "Arrow stream" .-> A
```

<p align="center"><sub><b>Figure 1.</b> Which reader for which job. The dotted lines show how to pass data from zparq to the others, as an <a href="Arrow-Exchange">Arrow stream</a> or an <a href="Arrow-IPC">IPC file</a>.</sub></p>

## When another reader suits better

- **Queries.** zparq has no joins, aggregates, or SQL. Use DuckDB, ClickHouse, Polars, or DataFusion.
- **One large file on many cores.** The query engines and Arrow C++ decode a file in parallel. With zparq, you have to split the row groups over your own threads.
- **Files in object storage.** PyArrow, DuckDB, and parquet-rs read from S3 and similar services. zparq needs a local file or a buffer.
- **Encrypted files.** Arrow C++ and parquet-rs can decrypt them.
- **Zig without C libraries.** [zig-parquet](https://github.com/akeating/zig-parquet) has all codecs in Zig. It also builds for WebAssembly.
- **Other platforms.** zparq is tested only on Linux.
- **A stable API.** Until 1.0, any release of zparq can change its API.

## Where the values differ

On ordinary files, the readers agree. These differences came up in tests with unusual ones, with PyArrow 25.0.1, DuckDB 1.5.5, parquet-rs 57.3.1, and zig-parquet 0.3.0:

- **Empty pages.** Two of Apache's test files have empty data pages between others, and three rows in total. zparq and DuckDB return the three rows. PyArrow and parquet-rs return none.
- **Damaged pages.** zparq verifies page checksums by default. PyArrow and parquet-rs do so only if you ask, and otherwise return whatever the damaged page decodes to. In PyArrow, set `page_checksum_verification`.
- **Delta encoding by DuckDB.** In version 2 files, DuckDB can store the difference of two 32-bit numbers in 33 bits. zparq and DuckDB read such columns. PyArrow and parquet-rs fail.
- **Milliseconds.** DuckDB returns millisecond timestamps as microseconds. The times are the same, but the type is not.
- **Integers of 8 and 16 bits.** zig-parquet returns Arrow arrays of these types with 32-bit values in the buffers, so a program that trusts the type reads wrong numbers.
- **Filters on FLOAT columns.** The FLOAT closest to 0.1 is slightly larger than the DOUBLE 0.1. With the filter `x > 0.1`, PyArrow returns a row with that value, and DuckDB does not, because it rounds the literal to FLOAT first. zparq keeps such rows, so your program can decide.
- **Wrong sizes in page headers.** If a header states more bytes than the compressed data can produce, zparq fails before it allocates memory. parquet-rs tries to allocate the stated size.

[Coverage](Coverage#how-it-is-checked) describes how zparq is compared with the others, and [Performance](Performance) has their times and memory.
