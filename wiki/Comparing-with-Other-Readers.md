# Comparing with other readers

zparq reads and writes Parquet inside a Zig program, on one thread, in memory that you can bound beforehand. For many jobs another reader is the better choice, and two readers can give different values for one file. This page has both: when to take another one, and every difference that zparq's checks and benchmarks have found.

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

<p align="center"><sub><b>Figure 1.</b> Which reader suits which job. The dotted lines are the ways that lead on from Zig: the batches go to these tools as an <a href="Arrow-Exchange">Arrow stream</a> or an <a href="Arrow-IPC">IPC file</a>.</sub></p>

## When another reader suits better

- **Queries.** zparq returns columns and rows, and computes nothing with them. DuckDB, ClickHouse, Polars, and DataFusion answer a query in one line.
- **One large file on many cores.** zparq starts no threads. The engines above, and Arrow C++, decode a file on all cores. With zparq, a program can give each of its own threads a `Reader` and some row groups.
- **Files that are not on this machine.** zparq reads a file or a buffer. PyArrow, DuckDB, and parquet-rs also read from object stores.
- **Encrypted files.** zparq refuses them by name. Arrow C++ and parquet-rs decrypt them, given the keys.
- **Zig without C libraries.** zig-parquet, the other Parquet library in Zig, has all its codecs in Zig, and C ones as an option. It also builds for WebAssembly, reads and writes one record at a time, and can decode on several threads.
- **Other platforms.** zparq is tested on Linux alone, on x86-64 and under an emulator on ARM64, and the others on many.
- **An API that does not move.** Before 1.0, any release of zparq may change its API.

What zparq has for it: [memory](Memory-and-Limits) that stays small, with a [formula](Memory-and-Limits#cursors-and-record-streams) for every part of it, no thread that you did not start, and values that are [compared with those of other readers](Coverage#how-it-is-checked) on every kind of file it claims to read.

## Where the values differ

On the 29 flat files of zparq's validation corpus, all seven readers give the values that zparq gives, but for DuckDB's milliseconds, below. The other differences come from files made to be difficult. They were seen with PyArrow 25.0.1, DuckDB 1.5.5, parquet-rs 57.3.1, and zig-parquet 0.3.0.

- **Pages without values.** Two files of Apache's test corpus have data pages with zero values between pages with some, and hold three rows. zparq and DuckDB read the three. PyArrow and parquet-rs read none.
- **A damaged page.** zparq checks a page's checksum when the file has one, and fails with `PageChecksumMismatch`. PyArrow and parquet-rs leave it unchecked unless told otherwise, and return what the damaged page decodes to. PyArrow's option is `page_checksum_verification`.
- **DuckDB's version 2 files.** DuckDB stores differences of 32-bit numbers with 33 bits when neighbors are far apart. zparq and DuckDB read them. PyArrow and parquet-rs refuse the column.
- **Milliseconds.** DuckDB returns timestamps that are stored in milliseconds as microseconds: the same times, in another type.
- **Integers of 8 and 16 bits.** zig-parquet hands them out as Arrow arrays of those types and fills the arrays with 32-bit values, so a program that trusts the type reads wrong numbers.
- **A FLOAT column against a decimal literal.** The FLOAT nearest to 0.1 is a little larger than the DOUBLE 0.1. PyArrow compares in DOUBLE, so a filter `x > 0.1` returns that row, and zparq does not skip a page that holds it. DuckDB rounds the literal to FLOAT, and leaves the row out.
- **Pages that claim too much.** zparq refuses a page whose header states more bytes than its codec can make of the stored ones, before it allocates anything. parquet-rs tries to allocate what the header asks for.

## How they are compared

- **The Apache test corpus**, 243 cases read by zparq and parquet-rs. 225 give the same values, and each of the others has its reason in `validation/conformance/expected.tsv`.
- **Files of four writers**: 132 small files by PyArrow, DuckDB, Polars, and ClickHouse, with every codec and version that each of them writes. `validation/shapes/expected.tsv` has the three on which readers differ, the DuckDB files from above.
- **Real files**: 29 flat ones of up to 100 million rows, each read by all seven readers and compared by a digest of every column, and two nested ones, compared with PyArrow.
- **Random tables**: thousands in each run of the checks, written by zparq and by PyArrow, DuckDB, and Polars, and read back.

How fast each of them is, and how much memory it takes, is on [Performance](Performance).
