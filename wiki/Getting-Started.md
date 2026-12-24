# Getting started

In this walk-through you write a table and read it back, both with a struct for its rows, and then open a file whose columns you do not know. It takes a project that depends on zparq ([Installation](Installation)). All runs here are made in a copy of the zparq repository, where `zig build examples` builds the programs into `zig-out/bin`.

## Write a table

A struct says what a row is. Each field becomes a column with its name, and an optional field may be null:

```zig
const Precursor = struct {
    Run: []const u8,
    @"Protein.Group": []const u8,
    @"Q.Value": f32,
    @"Precursor.Normalised": f32,
};
```

A `TableWriter` takes such rows and a sink to write to, and `finish()` ends the file:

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

One of the example programs writes 42 rows in this way, a small report in the form of the search engine DIA-NN:

```console
$ ./zig-out/bin/tables report zig-out/report.parquet
$ ./zig-out/bin/examples inspect zig-out/report.parquet
42 rows in 1 row groups, by zparq version 0.3.0
Run byte_array zstd bytes=113 nulls=0 dictionary
Protein.Group byte_array zstd bytes=88 nulls=0
Q.Value float zstd bytes=92 nulls=0 dictionary
Precursor.Normalised float zstd bytes=170 nulls=0
```

The file is a standard one: PyArrow, DuckDB, Polars, and parquet-rs read it to the same values. It is compressed with Zstd unless you ask for something else.

## Read it back

A `TableReader` finds the columns by the names of the fields, in any order, and reads no others. A real report has some 70 to 130 columns, and this reads four of them:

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

`next` gives a block of rows, which is valid until the next call. [Tables of structs](Tables-of-Structs) has the program that turns such a report into a table of proteins, and a command that prints the struct for any file you have.

## Read every column

Without a struct, the file itself tells what it holds.

This program opens the file named on the command line, reads each leaf column of the first row group into one reusable [`ColumnChunk`](Reading-Columns#the-columnchunk), and prints what it holds:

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

`openFile` reads the footer, and the file stays open and borrowed until `reader.deinit()` ([Inside a Parquet file](Inside-a-Parquet-File) explains what the footer holds). Each `readColumnInto` decodes one column chunk into `batch` and keeps the batch's buffers for the next column, so the batch grows only when a column needs more than any before it.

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

- [Tables of structs](Tables-of-Structs): what a field can be, and what happens when struct and file differ.
- [Recipes](Recipes): a program for each common job, such as rows by position, a file inside a ZIP archive, or the rows in Python.
- [Record batches](Record-Batches): several columns read together, when the program does not know them beforehand.
- [Filters and pruning](Filters-and-Pruning): skipping row groups and pages that a filter rules out.
- [Writing files](Writing-Files): the four writers, and which one takes what you have.
