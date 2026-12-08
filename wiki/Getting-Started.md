# Getting started

In this walk-through you build a program that opens a Parquet file and prints each column's path, row count, and null count. It runs on two small files from the repository's `tests/data`.

## 1. Install Zig and the codec libraries

zparq needs Zig 0.16.0 or 0.17.1. Its page codecs are the reference C and C++ libraries. All but Snappy are linked from the system; on Fedora they are these packages:

```sh
sudo dnf install libzstd-devel brotli-devel lz4-devel libdeflate-devel
```

- `libzstd-devel`: Zstd pages, and Zstd buffers in Arrow IPC.
- `brotli-devel`: Brotli pages.
- `lz4-devel`: LZ4 and LZ4_RAW pages, and LZ4 frames in Arrow IPC.
- `libdeflate-devel`: Gzip pages.

Snappy 1.2.2 needs no package: the build fetches its source and compiles it into the module. Build with `-Dsnappy=system` to link the system libsnappy (`snappy-devel`) instead.

## 2. Add the dependency

Point your `build.zig.zon` at a copy of the zparq repository:

```zig
.dependencies = .{
    .zparq = .{ .path = "../zparq" },
},
```

Then import its module in `build.zig`. This `build.zig` builds the program below:

```zig
const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});
    const zparq = b.dependency("zparq", .{ .target = target, .optimize = optimize });
    const exe = b.addExecutable(.{
        .name = "consumer",
        .root_module = b.createModule(.{
            .root_source_file = b.path("main.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{.{ .name = "zparq", .module = zparq.module("zparq") }},
        }),
    });
    b.installArtifact(exe);
}
```

The module links libc and the codec libraries itself, so a program that imports it needs nothing more.

## 3. Read every column

`main.zig` opens the file named on the command line, reads each leaf column of the first row group into one reusable [`ColumnChunk`](Reading-Columns#the-columnchunk), and prints the column's path, row count, and null count:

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

`openFile` reads the footer, and the file stays open and borrowed until `reader.deinit()` ([Inside a Parquet file](Inside-a-Parquet-File) explains what the footer holds). `openBuffer` opens a file that is in memory, and `openFileRegion` one that lies inside another file, by its offset and size, such as a member that a ZIP archive stores uncompressed. Each `readColumnInto` decodes one column chunk into `batch` and keeps the batch's buffers for the next column, so the batch grows only when a column needs more than any before it.

## 4. Run it

From the repository root, `zig build examples` builds this program as `zig-out/bin/consumer`, with the other example programs. The runs name the files of `tests/data` by path.

`flat_plain.parquet` holds eight rows of seven flat columns, written by PyArrow:

```console
$ ./zig-out/bin/consumer tests/data/flat_plain.parquet
b rows=8 nulls=2
i32 rows=8 nulls=0
i64 rows=8 nulls=2
f32 rows=8 nulls=1
f64 rows=8 nulls=2
s rows=8 nulls=2
flba rows=8 nulls=2
```

Each column has one value slot per row, and the null count is the number of rows without a value. The `f64` column holds a NaN and the `f32` column an infinity and a negative zero. Those are values, not nulls, and zparq returns their bits as the file stores them ([Coverage](Coverage#physical-types)).

`nested_strings.parquet` holds one column of four lists of strings: `null`, `[]`, `[null]`, and `["a", null, "bb"]`.

```console
$ ./zig-out/bin/consumer tests/data/nested_strings.parquet
items.list.element rows=4 nulls=4
```

The path names the leaf, the strings inside the list, not the list itself. Its null count is 4 although only two strings are null: the null list, the empty list, and the two null strings are each an entry without a value. [Inside a Parquet file](Inside-a-Parquet-File#levels) shows the six entries those four rows become.

## Where next

- [Reading columns](Reading-Columns): the `ColumnChunk` this loop reads into, and the cursors that read a column page by page.
- [Record batches](Record-Batches): several columns read together as rows, which most programs want.
- [Filters and pruning](Filters-and-Pruning): skipping row groups and pages that a filter rules out.
- [Writing files](Writing-Files): the other direction.
