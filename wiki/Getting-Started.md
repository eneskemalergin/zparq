# Getting started

The shortest way in is a Zig struct: write a table of its rows, read them back, and then open a file whose columns you do not know. You need a project with zparq in it ([Installation](Installation)). To repeat the commands below, run `zig build examples` in a copy of the repository, which puts the programs into `zig-out/bin`.

## Write a table

Describe a row as a struct. Each field becomes a column with the same name, and an optional field, such as `?f32`, can be null:

```zig
const Precursor = struct {
    Run: []const u8,
    @"Protein.Group": []const u8,
    @"Q.Value": f32,
    @"Precursor.Normalised": f32,
};
```

Create a `TableWriter`, append rows, and call `finish()`, which writes the end of the file:

```zig
const file = try std.Io.Dir.cwd().createFile(init.io, path, .{});
defer file.close(init.io);
var buffer: [64 * 1024]u8 = undefined;
var sink = file.writerStreaming(init.io, &buffer);
var table: zparq.writer.TableWriter(Precursor) = try .init(init.gpa, &sink.interface, .{});
defer table.deinit();
try table.append(.{ .Run = "plasma_01", .@"Protein.Group" = "P02768", .@"Q.Value" = 0.0004, .@"Precursor.Normalised" = 1100 });
try table.finish();
```

The example program `tables` writes 42 such rows. The columns are four of those in a report of [DIA-NN](https://github.com/vdemichev/DiaNN), a search engine for proteomics, with made-up values:

```console
$ ./zig-out/bin/tables report zig-out/report.parquet
$ ./zig-out/bin/examples inspect zig-out/report.parquet
42 rows in 1 row group, by zparq version 0.4.0
Run byte_array zstd bytes=113 nulls=0 dictionary
Protein.Group byte_array zstd bytes=88 nulls=0
Q.Value float zstd bytes=92 nulls=0 dictionary
Precursor.Normalised float zstd bytes=170 nulls=0
```

This is ordinary Parquet, which any other reader can open. zparq compresses it with Zstd unless you choose another codec.

## Read it back

A `TableReader` finds columns by the names of the fields and reads only those. A real DIA-NN report has about 70 to 130 columns, and this code reads four of them:

```zig
var reader = try zparq.openFile(init.gpa, init.io, file, .{});
defer reader.deinit();
var precursors: zparq.TableReader(Precursor) = try .init(init.gpa, &reader, .{});
defer precursors.deinit();
while (try precursors.next()) |rows| for (rows) |row| {
    if (row.@"Q.Value" > 0.01) continue;
    // ...
};
```

`next` returns a block of rows that stays valid until the next call. [Tables of structs](Tables-of-Structs) turns such a report into a table of proteins, and has a command that prints the struct for any file.

## Read every column

If you do not know the columns, the file lists them. This program reads each column of the first row group into a reusable [`ColumnChunk`](Reading-Columns#the-columnchunk) and prints its path, row count, and null count:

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

`openFile` reads the footer, which describes the file ([Inside a Parquet file](Inside-a-Parquet-File)). Keep the file open until `reader.deinit()`. Each `readColumnInto` decodes one column into `batch` and reuses the memory of the column before it.

`flat_plain.parquet` has eight rows of seven columns, written by PyArrow:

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

NaN is a value, not a null: the `f64` column has one, and it is not counted here.

Nested columns are listed by their leaves. `nested_strings.parquet` has one column with four lists of strings: `null`, `[]`, `[null]`, and `["a", null, "bb"]`:

```console
$ ./zig-out/bin/consumer tests/data/nested_strings.parquet
items.list.element rows=4 nulls=4
```

The path `items.list.element` names the strings inside the lists. The null count is 4, because Parquet also counts the null list and the empty list as entries without a value. [Inside a Parquet file](Inside-a-Parquet-File#levels) explains how lists are stored.

## Where next

- [Tables of structs](Tables-of-Structs): the types a field can have, and what happens when the struct and the file differ.
- [Recipes](Recipes): short programs for common jobs, such as reading from a ZIP archive or passing rows to Python.
- [Record batches](Record-Batches): read several columns together without a struct.
- [Writing files](Writing-Files): the other ways to write.
