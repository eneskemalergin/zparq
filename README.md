<!-- markdownlint-disable MD033 MD041 -->

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/logo-readme-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="assets/logo-readme-light.svg">
    <img src="assets/logo-readme-light.svg" alt="zparq" width="180">
  </picture>
</p>

<p align="center">
  Read and write Apache Parquet and Arrow in Zig.
</p>

<p align="center">
  <a href="https://ziglang.org/download/"><img src="https://img.shields.io/badge/zig-0.16.0%20and%200.17.1-F7A41D?style=flat-square&amp;logo=zig&amp;logoColor=white" alt="Zig 0.16.0 and 0.17.1"></a>
  <a href="#status-and-limits"><img src="https://img.shields.io/badge/status-early%20development-C17D10?style=flat-square" alt="Early development"></a>
  <a href="CHANGELOG.md"><img src="https://img.shields.io/badge/version-0.4.0-8B5CF6?style=flat-square" alt="Version 0.4.0"></a>
  <a href="https://github.com/eneskemalergin/zparq/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/eneskemalergin/zparq/ci.yml?branch=main&amp;style=flat-square&amp;logo=github&amp;label=CI" alt="CI"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache%202.0-4B9D6E?style=flat-square" alt="Apache 2.0"></a>
</p>

<p align="center">
  <a href="CHANGELOG.md"><img src="https://img.shields.io/badge/changelog-CHANGELOG-E05D44?style=flat-square" alt="Changelog"></a>
  <a href="https://github.com/eneskemalergin/zparq/wiki"><img src="https://img.shields.io/badge/documentation-wiki-4B9D6E?style=flat-square" alt="Documentation"></a>
  <a href="docs/api.md"><img src="https://img.shields.io/badge/API-reference-0066CC?style=flat-square" alt="API reference"></a>
  <a href="#benchmarks"><img src="https://img.shields.io/badge/benchmarks-8%20other%20readers-0066CC?style=flat-square" alt="Benchmarks"></a>
</p>

<!-- markdownlint-enable MD041 -->

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/footer-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="assets/footer-light.svg">
    <img src="assets/footer-light.svg" alt="" width="480">
  </picture>
</p>

zparq is a Zig library for [Apache Parquet](https://parquet.apache.org) files and [Apache Arrow](https://arrow.apache.org) data. Describe a table as a Zig struct and read or write its rows, or work with columns and Arrow arrays directly.

- **Fast, in little memory.** On one core, zparq reads every file of its benchmark faster than eight other readers, among them parquet-rs, DuckDB, and Polars ([benchmarks](#benchmarks)).
- **Checked against other readers.** What it reads is compared value by value with PyArrow and parquet-rs. What it writes is read back by PyArrow, DuckDB, and parquet-rs ([how](https://github.com/eneskemalergin/zparq/wiki/Coverage#how-it-is-checked)).
- **Clear about failure.** A damaged file, or one that uses an unsupported feature, returns a named error instead of wrong values.
- **Under your control.** You pass in the allocator, the file, and the output. zparq opens nothing on its own and starts no threads.

## Features

- Rows as Zig structs, with nested structs and lists.
- Whole columns, one page of a column at a time, or batches of rows over the columns you choose.
- Row ranges and filters that skip row groups and pages, using statistics and page indexes.
- Snappy, Gzip, Zstd, LZ4, and Brotli compression; dictionary, delta, and BYTE_STREAM_SPLIT encodings; settings per column.
- Page checksums, statistics, page indexes, sorting columns, and key-value metadata.
- Arrow C Data arrays, C streams, and IPC streams and files.
- Parquet files stored inside another file, such as an uncompressed ZIP archive.

[Coverage](https://github.com/eneskemalergin/zparq/wiki/Coverage) lists every type, encoding, and codec.

## Install

zparq needs Zig 0.16.0 or 0.17.1, Linux, and the development packages of four compression libraries:

```sh
sudo apt install libzstd-dev libbrotli-dev liblz4-dev libdeflate-dev       # Debian, Ubuntu
sudo dnf install libzstd-devel brotli-devel lz4-devel libdeflate-devel     # Fedora
```

Add zparq to your project:

```sh
zig fetch --save git+https://github.com/eneskemalergin/zparq#v0.4.0
```

Then import it in `build.zig`:

```zig
const zparq = b.dependency("zparq", .{ .target = target, .optimize = optimize });
exe.root_module.addImport("zparq", zparq.module("zparq"));
```

## Example

Write a table and read it back:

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

[Getting started](https://github.com/eneskemalergin/zparq/wiki/Getting-Started) has the same as a complete program. It also shows how to read a file whose columns you do not know.

## Documentation

- [Getting started](https://github.com/eneskemalergin/zparq/wiki/Getting-Started) and [Tables of structs](https://github.com/eneskemalergin/zparq/wiki/Tables-of-Structs) cover the common case.
- [Recipes](https://github.com/eneskemalergin/zparq/wiki/Recipes) has a short program for each common job.
- [Performance](https://github.com/eneskemalergin/zparq/wiki/Performance) and [Memory and limits](https://github.com/eneskemalergin/zparq/wiki/Memory-and-Limits) say what to expect.
- [`docs/api.md`](docs/api.md) lists every public function, with what it borrows, owns, and returns.

The [wiki](https://github.com/eneskemalergin/zparq/wiki) has the rest.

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
<p align="center"><sub>Time and memory of other tools, relative to zparq. Right of the dashed line, the other tool is slower or needs more memory. A dot is the mean over the inputs of a job, and the bar their range.</sub></p>

<!-- bench: headline --> zparq reads each of the 8 files in 15 to 38 MiB of memory. The fastest other reader takes 1.3 to 1.5 times as long, and parquet-rs, which needs the least memory of the others, 1.4 to 6.0 times as much. <!-- bench end -->

- The files are New York taxi trips, web clicks from ClickHouse, and TPC-H order lines.
- Every tool runs on one core of an AMD Ryzen 9 3950X with its default settings otherwise, and is timed only if its values equal zparq's.
- zparq is compiled for that processor, as Zig does by default, and the other tools are generic builds. A generic build of zparq takes 4 to 10% longer.

[`bench/`](bench/README.md) has every number, the method, and the commands to repeat it.

## Status and limits

zparq is in early development. This is version 0.4.0, and until 1.0 any release may change the API; the [changelog](CHANGELOG.md) says what changed.

- It runs on one thread. Several threads can read one file, each with its own `Reader`.
- It is tested on Linux: on x86-64, and on ARM64 under an emulator.
- It does not support encrypted files, bloom filters, INTERVAL columns, or remote storage.

## Development

`zig build test --summary all` runs the unit tests, which need nothing else. [CONTRIBUTING.md](CONTRIBUTING.md) has the rest. To report a security problem, see [SECURITY.md](SECURITY.md).

## Citation

If you use zparq in your work, please cite it. GitHub's "Cite this repository" button gives the reference in [CITATION.cff](CITATION.cff) as APA or BibTeX.

## License

[Apache License 2.0](LICENSE). The Snappy encoder and decoder follow Google's snappy (BSD 3-clause), and the images in `assets/` adapt the Zig logo (CC BY-SA 4.0). [NOTICE](NOTICE) has the details.

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/footer-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="assets/footer-light.svg">
    <img src="assets/footer-light.svg" alt="" width="480">
  </picture>
</p>

<p align="center"><sub>Pages stacked in rows;<br>a column lifts, an arrow:<br>the values hold true.</sub></p>
