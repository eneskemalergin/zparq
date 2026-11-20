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
  <a href="https://ziglang.org/download/"><img src="https://img.shields.io/badge/zig-0.16.0%20and%200.17.1-F7A41D?style=flat-square&logo=zig&logoColor=white" alt="Zig 0.16.0 and 0.17.1"></a>
  <a href="#status"><img src="https://img.shields.io/badge/version-0.1.0-8A8372?style=flat-square" alt="Version 0.1.0"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache%202.0-4B9D6E?style=flat-square" alt="Apache 2.0"></a>
</p>

<p align="center">
  <a href="#what-it-does">What it does</a> | <a href="#documentation">Documentation</a> | <a href="#example">Example</a> | <a href="#build">Build</a> | <a href="#checks">Checks</a> | <a href="#status">Status</a>
</p>

<!-- markdownlint-enable MD041 -->

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/footer-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="assets/footer-light.svg">
    <img src="assets/footer-light.svg" alt="" width="480">
  </picture>
</p>

zparq is a Zig library that reads and writes Apache Parquet and exchanges Arrow data. You give it the allocator, the file or buffer, and the sink; it opens nothing on its own, starts no threads, and gives every buffer it keeps its own limit. A file it cannot read correctly gets a named error, never plausible values.

## What it does

- **Reads Parquet** from a buffer or an open file: whole column chunks, page-by-page column and row cursors, or batches of whole records over the fields you select. Statistics and page indexes skip the row groups and pages a filter excludes.
- **Writes Parquet** from column views, nested Parquet schemas, or Arrow struct arrays: dictionary and delta encodings, data pages v1 and v2, Snappy, Gzip, Zstd, LZ4_RAW, LZ4 (Hadoop framing), and Brotli pages, page checksums, statistics, and page indexes.
- **Exchanges Arrow:** record batches leave as Arrow C Data arrays or an Arrow C stream, struct arrays come in to the record writer, and Arrow IPC streams and files are read and written.
- **Keeps memory to its limits:** stored pages, headers, decoding, returned output, footer metadata, and buffered row groups each have their own limit, and a record that does not fit fails whole rather than in fragments.

## Documentation

The [wiki](wiki/Home.md) follows a file from its bytes to Arrow arrays and back, with runs on the repository's test files:

[Getting started](wiki/Getting-Started.md) | [Inside a Parquet file](wiki/Inside-a-Parquet-File.md) | [Reading columns](wiki/Reading-Columns.md) | [Record batches](wiki/Record-Batches.md) | [Filters and pruning](wiki/Filters-and-Pruning.md) | [Arrow exchange](wiki/Arrow-Exchange.md) | [Arrow IPC](wiki/Arrow-IPC.md) | [Writing files](wiki/Writing-Files.md) | [Memory and limits](wiki/Memory-and-Limits.md) | [Errors](wiki/Errors.md) | [Coverage](wiki/Coverage.md)

The API reference, with every lifetime and limit, is [`docs/api.md`](docs/api.md).

## Example

Print the path, row count, and null count of each leaf column in the first row group:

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
        try out.interface.print(" rows={d} nulls={d}\n", .{ batch.rowCount(), batch.null_entries });
    }
    try out.interface.flush();
}
```

This is `validation/consumer/main.zig` in the source repository, which the validation suite builds against the packaged library and runs.

## Build

Requires Zig 0.16.0 or 0.17.1 and these system libraries (Fedora package names):

- `libzstd-devel`: Zstd pages, and Zstd buffers in Arrow IPC.
- `brotli-devel`: Brotli pages.
- `lz4-devel`: LZ4 and LZ4_RAW pages, and LZ4 frames in Arrow IPC.
- `libdeflate-devel`: Gzip pages.

Snappy 1.2.2 is fetched by the build and compiled in; `-Dsnappy=system` links the system libsnappy (`snappy-devel`) instead.

```sh
zig build test --summary all
zig build test -Doptimize=ReleaseFast --summary all  # Zig 0.16
zig build test -Doptimize=fast --summary all         # Zig 0.17
zig build examples                                   # the wiki's example programs, in zig-out/bin
```

To use zparq from another Zig project, check out the repository and add it to the project's `build.zig.zon` by path:

```zig
.dependencies = .{
    .zparq = .{ .path = "../zparq" },
},
```

Then import its module in `build.zig`:

```zig
const zparq = b.dependency("zparq", .{ .target = target, .optimize = optimize });
const exe = b.addExecutable(.{
    .name = "app",
    .root_module = b.createModule(.{
        .root_source_file = b.path("src/main.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{.{ .name = "zparq", .module = zparq.module("zparq") }},
    }),
});
```

## Checks

`tests/` holds the unit tests that `zig build test` runs. In the source repository, `validation/` checks whole files against PyArrow and parquet-rs, the Apache parquet-testing corpus, a pinned corpus of real-world files (values, peak memory, and time against PyArrow, Arrow C++, parquet-rs, DuckDB, Polars, DataFusion, and ClickHouse), damaged input, leaks, and coverage; `bench/` times zparq against other Parquet readers; `tools/` installs the readers and the corpus they compare with. Each folder has its own README there.

## Status

zparq is in early development: version 0.1.0, single-threaded, and checked on Linux x86_64 only. Before 1.0, the API may change in any minor release, and each release's notes in [`CHANGELOG.md`](CHANGELOG.md) list what changed; within a release, the contracts in [`docs/api.md`](docs/api.md) hold. Files it writes are standard Parquet with no zparq-specific metadata; their `created_by` names the release as `zparq version X.Y.Z`. A minor version may change the bytes zparq writes, but never so that other readers stop reading back the same values. Not supported: Parquet modular encryption (refused with a named error), remote object stores, and query or compute features. Bloom filters are ignored when reading and not written.

## License

zparq is licensed under the [Apache License, Version 2.0](LICENSE). The default build compiles in snappy 1.2.2, licensed BSD 3-clause. The logo and section strips in `assets/` adapt the Zig logo and are licensed CC BY-SA 4.0. [`NOTICE`](NOTICE) has the details of both.

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/footer-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="assets/footer-light.svg">
    <img src="assets/footer-light.svg" alt="" width="480">
  </picture>
</p>

<p align="center"><sub>Pages stacked in rows;<br>a column lifts, an arrow:<br>the values hold true.</sub></p>
