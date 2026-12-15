# Getting started

In this walk-through you build a program that opens a Parquet file and prints each column's path, row count, and null count, and then one that writes a file. It takes a project that depends on zparq ([Installation](Installation)). All runs here are made in a copy of the zparq repository, where `zig build examples` builds the programs into `zig-out/bin`.

## Read every column

`main.zig` opens the file named on the command line, reads each leaf column of the first row group into one reusable [`ColumnChunk`](Reading-Columns#the-columnchunk), and prints what it holds:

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

## Write a file

A writer takes the rows, a sink to write to, and `finish()` at the end. This one gets a table of 10,000 rows that the program holds in slices, described as Arrow arrays ([the whole program](Recipes#write-a-table-that-your-program-holds)):

```zig
var writer = try zparq.writer.RecordWriter.init(init.gpa, &sink.interface, &schema, .{});
defer writer.deinit();
try writer.writeArray(&table);
try writer.setKeyValue("station", "roof");
try writer.finish();
```

```console
$ ./zig-out/bin/examples write zig-out/readings.parquet
$ ./zig-out/bin/consumer zig-out/readings.parquet
time rows=10000 nulls=0
sensor rows=10000 nulls=0
temperature rows=10000 nulls=200
```

The file is a standard one: PyArrow, DuckDB, Polars, and parquet-rs read it to the same values.

## Where next

- [Recipes](Recipes): a program for each common job, such as rows by position, a file inside a ZIP archive, or the rows in Python.
- [Record batches](Record-Batches): several columns read together as rows, which most programs want.
- [Filters and pruning](Filters-and-Pruning): skipping row groups and pages that a filter rules out.
- [Writing files](Writing-Files): the three writers, and which one takes what you have.
