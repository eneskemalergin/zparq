<!-- markdownlint-disable MD033 MD041 -->

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/logo-readme-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="assets/logo-readme-light.svg">
    <img src="assets/logo-readme-light.svg" alt="zparq" width="180">
  </picture>
</p>

<p align="center">
  Apache Parquet and Arrow in native Zig, checked value by value against independent readers.
</p>

<p align="center">
  <a href="https://ziglang.org/download/"><img src="https://img.shields.io/badge/zig-0.16.0%20and%200.17.1-F7A41D?style=flat-square&amp;logo=zig&amp;logoColor=white" alt="Zig 0.16.0 and 0.17.1"></a>
  <a href="#status-and-limits"><img src="https://img.shields.io/badge/status-early%20development-C17D10?style=flat-square" alt="Early development"></a>
  <a href="CHANGELOG.md"><img src="https://img.shields.io/badge/version-0.3.0-8B5CF6?style=flat-square" alt="Version 0.3.0"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache%202.0-4B9D6E?style=flat-square" alt="Apache 2.0"></a>
</p>

<p align="center">
  <a href="CHANGELOG.md"><img src="https://img.shields.io/badge/changelog-CHANGELOG-E05D44?style=flat-square" alt="Changelog"></a>
  <a href="wiki/Home.md"><img src="https://img.shields.io/badge/documentation-wiki-4B9D6E?style=flat-square" alt="Documentation"></a>
  <a href="docs/api.md"><img src="https://img.shields.io/badge/API-reference-0066CC?style=flat-square" alt="API reference"></a>
  <a href="#benchmarks"><img src="https://img.shields.io/badge/benchmarks-9%20readers-0066CC?style=flat-square" alt="Benchmarks"></a>
</p>

<!-- markdownlint-enable MD041 -->

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/footer-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="assets/footer-light.svg">
    <img src="assets/footer-light.svg" alt="" width="480">
  </picture>
</p>

zparq is a Zig library that reads and writes Apache Parquet and exchanges Arrow data. You give it the allocator, the file or buffer, and the sink; it opens nothing on its own, starts no threads, and takes its memory from that allocator. A file it cannot read correctly gets a named error, never plausible values.

Its reads are checked value by value against PyArrow and parquet-rs, two readers that share no decoder, on its test files and on real-world files from several writers. Every file of the Apache parquet-testing corpus keeps the outcome recorded for it against parquet-rs.

## What it does

- **Reads Parquet** from a buffer or an open file: whole column chunks, page-by-page column cursors, or batches of whole records over the fields or single columns you select, nested ones included. An open stream moves to any range of rows, and a Parquet file can lie inside another file, such as a ZIP archive. Statistics and page indexes skip the row groups and pages a filter excludes.
- **Reads and writes rows of a Zig struct,** with the lists and structs inside them, so that a program describes its table once.
- **Writes Parquet** from column views, nested Parquet schemas, or Arrow struct arrays: dictionary, delta, and BYTE_STREAM_SPLIT encodings, data pages v1 and v2, Snappy, Gzip, Zstd, LZ4_RAW, LZ4 (Hadoop framing), and Brotli pages, page checksums, statistics, page indexes, and key-value metadata, with an encoding and a codec of its own for any column.
- **Exchanges Arrow:** record batches leave as Arrow C Data arrays or an Arrow C stream, struct arrays come in to the record writer, and Arrow IPC streams and files are read and written.
- **Keeps memory small and refuses no size:** a stream holds the current page of each column and one batch, of a size that you choose. A record, a value, or a row that is larger alone gets a batch, a page, or a row group of its own.

## Quick start

zparq needs Zig 0.16.0 or 0.17.1 and these system libraries (Fedora package names):

- `libzstd-devel`: Zstd pages, and Zstd buffers in Arrow IPC.
- `brotli-devel`: Brotli pages.
- `lz4-devel`: LZ4 and LZ4_RAW pages, and LZ4 frames in Arrow IPC.
- `libdeflate-devel`: Gzip pages.

Snappy pages need no library. From a checkout:

```sh
zig build test --summary all
zig build examples                                   # the wiki's example programs, in zig-out/bin
```

To use zparq from another Zig project, add the checkout to its `build.zig.zon` by path:

```zig
.dependencies = .{
    .zparq = .{ .path = "../zparq" },
},
```

Then import its module in `build.zig`:

```zig
const zparq = b.dependency("zparq", .{ .target = target, .optimize = optimize });
exe.root_module.addImport("zparq", zparq.module("zparq"));
```

## Example

A struct says what a row is, and zparq derives the columns from it. This writes a table and reads it back:

```zig
const Reading = struct { time: i64, sensor: []const u8, temperature: ?f64 };

var writer: zparq.writer.TableWriter(Reading) = try .init(gpa, &sink.interface, .{});
defer writer.deinit();
try writer.append(.{ .time = 1, .sensor = "north", .temperature = 20.5 });
try writer.append(.{ .time = 2, .sensor = "south", .temperature = null });
try writer.finish();

var reader = try zparq.openFile(gpa, io, file, .{});
defer reader.deinit();
var table: zparq.TableReader(Reading) = try .init(gpa, &reader, .{});
defer table.deinit();
while (try table.next()) |rows| for (rows) |row| {
    std.debug.print("{s} {?d}\n", .{ row.sensor, row.temperature });
};
```

[Tables of structs](wiki/Tables-of-Structs.md) has complete programs, one of which prints the struct for any Parquet file. Without a struct, a file tells what it holds. This prints the path, row count, and null count of each leaf column in the first row group:

```zig
const std = @import("std");
const zparq = @import("zparq");

pub fn main(init: std.process.Init) !void {
    const args = try init.minimal.args.toSlice(init.arena.allocator());
    if (args.len != 2) return error.InvalidArgument;
    const file = try std.Io.Dir.cwd().openFile(init.io, args[1], .{});
    defer file.close(init.io);
    var reader = try zparq.openFile(init.gpa, init.io, file, .{});
    defer reader.deinit();
    var batch: zparq.ColumnChunk = .{};
    defer batch.deinit(init.gpa);
    var buffer: [1024]u8 = undefined;
    var out = std.Io.File.stdout().writerStreaming(init.io, &buffer);
    for (reader.metadata.columns, 0..) |column, index| {
        try reader.readColumnInto(init.gpa, 0, index, .{}, &batch);
        for (column.path, 0..) |part, i| try out.interface.print("{s}{s}", .{ if (i == 0) "" else ".", part });
        try out.interface.print(" rows={d} nulls={d}\n", .{ batch.rowCount(), batch.nullCount() });
    }
    try out.interface.flush();
}
```

This is `validation/consumer/main.zig`, which the validation suite builds against the packaged library and runs. `zig build examples` builds it as `zig-out/bin/consumer`, which takes the path of a Parquet file.

## Documentation

The [wiki](wiki/Home.md) has a program for each common job, and follows a file from its bytes to Arrow arrays and back. Every program and every output in it was run on the repository's test files:

- **Start:** [Installation](wiki/Installation.md), [Getting started](wiki/Getting-Started.md), [Tables of structs](wiki/Tables-of-Structs.md), [Recipes](wiki/Recipes.md), [Inside a Parquet file](wiki/Inside-a-Parquet-File.md)
- **Read:** [Reading columns](wiki/Reading-Columns.md), [Record batches](wiki/Record-Batches.md), [Rows by range](wiki/Rows-by-Range.md), [Filters and pruning](wiki/Filters-and-Pruning.md)
- **Write:** [Writing files](wiki/Writing-Files.md), [Codecs and encodings](wiki/Codecs-and-Encodings.md), [Metadata and statistics](wiki/Metadata-and-Statistics.md)
- **Exchange:** [Arrow exchange](wiki/Arrow-Exchange.md), [Arrow IPC](wiki/Arrow-IPC.md)
- **Look things up:** [Memory and limits](wiki/Memory-and-Limits.md), [Errors](wiki/Errors.md), [Coverage](wiki/Coverage.md)
- **Compare and develop:** [Performance](wiki/Performance.md), [Comparing with other readers](wiki/Comparing-with-Other-Readers.md), [References](wiki/References.md), [For contributors](wiki/For-Contributors.md)

The API reference, with every lifetime, limit, and error, is [`docs/api.md`](docs/api.md).

## Benchmarks

<p align="center">
  <a href="bench/README.md">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="wiki/assets/bench-jobs-dark.png">
      <source media="(prefers-color-scheme: light)" srcset="wiki/assets/bench-jobs-light.png">
      <img src="wiki/assets/bench-jobs-light.png" alt="Four jobs, reading a whole file, three columns, and some rows, and writing a table: a row for every other tool, with its time and its memory as multiples of zparq's" width="100%">
    </picture>
  </a>
</p>
<p align="center"><sub>Four jobs on one core of a Linux x86-64 machine (AMD Ryzen 9 3950X). Right of 1x, zparq is ahead: the other tool takes more time or more memory. A tool is timed only when its values equal zparq's. The <a href="bench/README.md">benchmarks</a> have every number.</sub></p>

For whole files, zparq takes this share of the time and the peak memory of the fastest other reader. Under 1 favors zparq:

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

- The files are taxi rides of New York, web clicks from ClickHouse, and order lines of TPC-H. The other readers are parquet-rs, Arrow C++, PyArrow, DuckDB, Polars, DataFusion, ClickHouse, and, but for the clicks, zig-parquet.
- <!-- bench: leanest --> parquet-rs, the leanest of the others, needs 1.4 to 6.0 times as much memory. <!-- bench end -->
- Every tool is held to one thread, and has its own default settings otherwise. zparq is built for the processor of the machine, which is Zig's default, and the others to run on many. Built for any x86-64 processor, zparq takes 4 to 10% longer and is still the fastest reader of every file.
- A time is the processor time of the process, without that of its start. From run to run, the shares move by up to a tenth.
- [Performance](wiki/Performance.md) has the other jobs, and how memory follows the size of a file. [`bench/`](bench/README.md) has every number, and the commands to run it yourself.

## Status and limits

zparq is in early development: version 0.3.0, single-threaded, and checked on Linux, on x86-64 and, under an emulator, on ARM64. Before 1.0, any release may change the API, and [`CHANGELOG.md`](CHANGELOG.md) lists what each version changes; within a release, the contracts in [`docs/api.md`](docs/api.md) hold. Files it writes are standard Parquet with no zparq-specific metadata; their `created_by` names the release as `zparq version X.Y.Z`. A new version may change the bytes zparq writes, but never so that other readers stop reading back the same values.

Not supported:

- Parquet modular encryption, refused with a named error.
- Bloom filters, ignored when reading and not written.
- INTERVAL columns, and decimal256 arrays outside Arrow IPC.
- Remote object stores, and query or compute features.
- Systems other than Linux, and processors other than x86-64 and ARM64.

[Coverage](wiki/Coverage.md) lists every physical type, annotation, encoding, codec, and Arrow type zparq reads and writes, and what it refuses.

## Development

- `zig build test --summary all`: the unit tests in Debug; `-Doptimize=ReleaseFast` on Zig 0.16 or `-Doptimize=fast` on Zig 0.17 runs them in a release build.
- `zig build examples`: the wiki's example programs.
- `bash validation/run.sh`: whole files against other readers and writers, damaged files, failed allocations, and real files ([validation/README.md](validation/README.md)).
- `python3 bench/bench.py run`: the benchmarks ([bench/README.md](bench/README.md)).
- `tools/install.sh`: installs the comparison readers and the real-world corpus ([tools/README.md](tools/README.md)).

## License

zparq is licensed under the [Apache License, Version 2.0](LICENSE). Its Snappy encoder and decoder follow snappy 1.2.2, licensed BSD 3-clause. The logo and section strips in `assets/` adapt the Zig logo and are licensed CC BY-SA 4.0. [`NOTICE`](NOTICE) has the details of both.

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/footer-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="assets/footer-light.svg">
    <img src="assets/footer-light.svg" alt="" width="480">
  </picture>
</p>

<p align="center"><sub>Pages stacked in rows;<br>a column lifts, an arrow:<br>the values hold true.</sub></p>
