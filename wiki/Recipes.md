# Recipes

A program for each common job, to copy into your own. Each is a function of `examples/main.zig`, which `zig build examples` compiles, run here on a file of `tests/data` or on one that an earlier recipe wrote.

[What is in a file](#what-is-in-a-file) | [Write your own table](#write-a-table-that-your-program-holds) | [Add up a column](#add-up-a-column) | [Rows by position](#read-rows-by-their-position) | [Rows by a key](#find-the-rows-with-a-key) | [In a ZIP archive](#open-a-file-inside-a-zip-archive) | [From a pipe](#read-a-file-from-a-pipe) | [Merge or rewrite](#merge-files-or-make-one-smaller) | [From Python](#hand-the-rows-to-python)

Where they appear, `Out` stands for `*std.Io.Writer`, the place that the results are printed to, and `init` for the `std.process.Init` that `main` receives.

## What is in a file

The footer of a Parquet file names its columns, and says for each how it is stored. Opening a file reads the footer alone, and no row:

```zig
fn inspect(out: Out, reader: *const zparq.Reader) !void {
    const file = reader.metadata;
    try out.print("{d} rows in {d} row groups, by {s}\n", .{ file.num_rows, file.row_groups.len, file.created_by orelse "an unnamed writer" });
    for (file.key_value_metadata) |pair| try out.print("{s}: {d} bytes\n", .{ pair.key, if (pair.value) |value| value.len else 0 });
    for (file.columns, 0..) |column, index| {
        var bytes: i64 = 0;
        var nulls: i64 = 0;
        var dictionary = false;
        for (file.row_groups) |group| {
            const chunk = group.columns[index];
            bytes += chunk.total_compressed_size;
            dictionary = dictionary or chunk.encodings.has(.rle_dictionary);
            if (chunk.statistics) |statistics| nulls += statistics.null_count orelse 0;
        }
        for (column.path, 0..) |part, i| try out.print("{s}{s}", .{ if (i == 0) "" else ".", part });
        try out.print(" {t} {t} bytes={d} nulls={d}{s}\n", .{ column.physical_type, file.row_groups[0].columns[index].codec, bytes, nulls, if (dictionary) " dictionary" else "" });
    }
}
```

```console
$ ./zig-out/bin/examples inspect tests/data/pruning.parquet
3000 rows in 3 row groups, by parquet-cpp-arrow version 25.0.1
id int64 uncompressed bytes=24324 nulls=0
key int32 uncompressed bytes=10903 nulls=423
name byte_array uncompressed bytes=26214 nulls=0
tags.list.element int32 uncompressed bytes=12690 nulls=923
```

The bytes are those in the file, after compression. A writer may leave the statistics out, and then no nulls are counted here.

## Write a table that your program holds

`RecordWriter` takes Arrow arrays, and an Arrow array is a few pointers into memory that you already have. This program holds 10,000 readings of four sensors in slices. A timestamp is an `i64`, a string is a range of one long run of bytes, and a bitmap says which temperatures are missing:

```zig
var time_field: arrow.Schema = .{ .name = "time", .format = "tsu:UTC" };
var sensor_field: arrow.Schema = .{ .name = "sensor", .format = "u" };
var temperature_field: arrow.Schema = .{ .name = "temperature", .format = "g", .flags = 2 };
var fields = [_]*arrow.Schema{ &time_field, &sensor_field, &temperature_field };
const schema: arrow.Schema = .{ .format = "+s", .n_children = fields.len, .children = &fields };
var time_array: arrow.Array = .{ .length = count, .n_buffers = 2, .buffers = &.{ null, time.ptr } };
var sensor_array: arrow.Array = .{ .length = count, .n_buffers = 3, .buffers = &.{ null, name_ends.ptr, name_bytes.items.ptr } };
var temperature_array: arrow.Array = .{ .length = count, .null_count = nulls, .n_buffers = 2, .buffers = &.{ present.ptr, temperature.ptr } };
var columns = [_]*arrow.Array{ &time_array, &sensor_array, &temperature_array };
const table: arrow.Array = .{ .length = count, .n_buffers = 1, .buffers = &.{null}, .n_children = columns.len, .children = &columns };
```

Nothing is copied until `writeArray`, which encodes the rows before it returns, so the same slices can hold the next ones:

```zig
var writer = try zparq.writer.RecordWriter.init(init.gpa, &sink.interface, &schema, .{});
defer writer.deinit();
try writer.writeArray(&table);
try writer.setKeyValue("station", "roof");
try writer.finish();
```

```console
$ ./zig-out/bin/examples write zig-out/readings.parquet
$ ./zig-out/bin/examples inspect zig-out/readings.parquet
10000 rows in 1 row groups, by zparq version 0.2.0
station: 4 bytes
time int64 zstd bytes=33997 nulls=0
sensor byte_array zstd bytes=180 nulls=0 dictionary
temperature double zstd bytes=1543 nulls=200 dictionary
```

`time.ptr`, `name_ends.ptr`, and the others stay yours. The format strings are Arrow's: `tsu:UTC` is a timestamp in microseconds, `u` is text, and `g` a double ([Writing files](Writing-Files#from-arrow-recordwriter) lists them). A column of plain numbers without Arrow around it goes through [`Writer`](Writing-Files#column-views-writer).

## Add up a column

A cursor decodes one column a page at a time, and its memory does not grow with the file:

```zig
fn sum(out: Out, reader: *const zparq.Reader, name: []const u8) !void {
    const column = reader.findColumn(name) orelse return error.NoSuchColumn;
    var pages = try zparq.ColumnCursor.init(reader, 0, column, .{});
    defer pages.deinit();
    var total: i64 = 0;
    var count: usize = 0;
    var nulls: usize = 0;
    for (0..reader.metadata.row_groups.len) |group| {
        if (group > 0) try pages.select(group, column);
        while (try pages.next()) |view| {
            // A null row's slot holds zero, so the sum needs no test.
            for (try view.values(i32)) |value| total += value;
            count += view.len;
            nulls += view.nullCount();
        }
    }
    try out.print("rows={d} nulls={d} sum={d}\n", .{ count, nulls, total });
}
```

```console
$ ./zig-out/bin/examples sum tests/data/pruning.parquet key
rows=3000 nulls=423 sum=37771
```

`values` gives the numbers of a page as one slice, so the compiler sees a plain loop. A column without nulls that is stored as it is comes straight from the page, without a copy ([Reading columns](Reading-Columns#page-by-page)).

## Read rows by their position

zparq numbers rows within their row group. This function turns positions in the whole file into ranges of its row groups, and reads two columns there:

```zig
fn printRows(gpa: std.mem.Allocator, out: Out, reader: *const zparq.Reader, first: u64, end: u64) !void {
    var ranges: std.ArrayList(zparq.RowRange) = .empty;
    defer ranges.deinit(gpa);
    var start: u64 = 0;
    for (reader.metadata.row_groups, 0..) |group, index| {
        const next: u64 = start + @as(u64, @intCast(group.num_rows));
        if (first < next and end > start) try ranges.append(gpa, .{ .group = index, .start = @max(first, start) - start, .end = @min(end, next) - start });
        start = next;
    }
    const fields = [_]usize{ reader.fieldIndex("id").?, reader.fieldIndex("name").? };
    var stream = try zparq.RecordBatchReader.init(gpa, reader, .{ .fields = &fields, .rows = ranges.items });
    defer stream.deinit();
    while (try stream.next()) |batch| {
        for (try batch.columns[0].values(i64), 0..) |id, i| try out.print("{d} {s}\n", .{ id, batch.columns[1].byteArray(i) });
    }
}
```

Rows 997 to 1002 lie in two row groups:

```console
$ ./zig-out/bin/examples rows tests/data/pruning.parquet 997 1003
997 n997
998 n998
999 n999
1000 n1000
1001 n1001
1002 n1002
```

With a page index, only the pages that hold these rows are read ([Rows by range](Rows-by-Range)).

## Find the rows with a key

A filter skips the row groups and pages that cannot hold the key, by their smallest and largest values. What is left still holds other rows, so the program looks at each key itself. It does so in that column alone, and reads the other columns only where a row was found:

```zig
fn lookup(gpa: std.mem.Allocator, out: Out, reader: *const zparq.Reader, wanted: i32) !void {
    const key = reader.fieldIndex("key").?;
    const equal = [_]zparq.predicate.Term{.{ .field = key, .op = .{ .eq = .{ .signed = wanted } } }};
    var keys = try zparq.RecordBatchReader.init(gpa, reader, .{ .fields = &.{key}, .filter = &equal });
    defer keys.deinit();
    var found: std.ArrayList(zparq.RowRange) = .empty;
    defer found.deinit(gpa);
    while (try keys.next()) |batch| {
        const range = keys.batchRange();
        for (try batch.columns[0].values(i32), range.start..) |value, row| {
            if (value != wanted or batch.columns[0].isNull(@intCast(row - range.start))) continue;
            const last = if (found.items.len > 0) &found.items[found.items.len - 1] else null;
            if (last != null and last.?.group == range.group and last.?.end == row) {
                last.?.end += 1;
            } else try found.append(gpa, .{ .group = range.group, .start = row, .end = row + 1 });
        }
    }
    const fields = [_]usize{ reader.fieldIndex("id").?, reader.fieldIndex("name").? };
    var stream = try zparq.RecordBatchReader.init(gpa, reader, .{ .fields = &fields, .rows = found.items, .gather = true });
    defer stream.deinit();
    var count: usize = 0;
    while (try stream.next()) |batch| {
        const ids = try batch.columns[0].values(i64);
        for ([_]usize{ 0, batch.rows - 1 }) |i| try out.print("{d} {s}\n", .{ ids[i], batch.columns[1].byteArray(i) });
        count += batch.rows;
    }
    try out.print("rows={d} ranges={d}\n", .{ count, found.items.len });
}
```

```console
$ ./zig-out/bin/examples lookup tests/data/pruning.parquet 12
1200 n1200
1299 n1299
rows=89 ranges=12
```

Eleven rows between the first and the last have a null key, so the 89 rows lie in 12 ranges. `gather` puts them into one batch, and without it each range would come as a batch of its own.

## Open a file inside a ZIP archive

Some formats keep their Parquet files in a ZIP archive, stored without compression, so that a program can read them in place. The archive says where a member starts, and `openFileRegion` takes it from there:

```zig
fn openMember(init: std.process.Init, archive: std.Io.File, name: []const u8) !zparq.Reader {
    var buffer: [4096]u8 = undefined;
    var input = archive.reader(init.io, &buffer);
    var members = try std.zip.Iterator.init(&input);
    while (try members.next()) |member| {
        // The name of a member stands before its bytes, after a header of a fixed size.
        try input.seekTo(member.file_offset);
        const header = try input.interface.takeStruct(std.zip.LocalFileHeader, .little);
        if (header.filename_len != name.len or !std.mem.eql(u8, try input.interface.take(name.len), name)) continue;
        if (member.compression_method != .store) return error.CompressedMember;
        const offset = member.file_offset + @sizeOf(std.zip.LocalFileHeader) + header.filename_len + header.extra_len;
        return zparq.openFileRegion(init.gpa, init.io, archive, offset, member.uncompressed_size, .{});
    }
    return error.NoSuchMember;
}
```

```console
$ zip -q -0 -j zig-out/archive.zip zig-out/readings.parquet
$ ./zig-out/bin/examples member zig-out/archive.zip readings.parquet
10000 rows in 1 row groups, by zparq version 0.2.0
station: 4 bytes
time int64 zstd bytes=33997 nulls=0
sensor byte_array zstd bytes=180 nulls=0 dictionary
temperature double zstd bytes=1543 nulls=200 dictionary
```

The `Reader` reads the archive's file at an offset. It works like any other reader, with cursors, filters, and ranges.

## Read a file from a pipe

The footer that says where everything is stands at the end of a Parquet file, so a reader needs the end before it can decode the first column. What comes from a pipe or from the network therefore goes into memory first, and `openBuffer` opens it there:

```zig
fn inspectInput(init: std.process.Init, out: Out) !void {
    var buffer: [64 * 1024]u8 = undefined;
    var input = std.Io.File.stdin().readerStreaming(init.io, &buffer);
    const bytes = try input.interface.allocRemaining(init.gpa, .limited(1 << 30));
    defer init.gpa.free(bytes);
    var reader = try zparq.openBuffer(init.gpa, bytes, .{});
    defer reader.deinit();
    try inspect(out, &reader);
}
```

```console
$ cat zig-out/readings.parquet | ./zig-out/bin/examples inspect - | head -1
10000 rows in 1 row groups, by zparq version 0.2.0
```

The reader borrows the bytes, so they are freed after it.

## Merge files, or make one smaller

One function does both: it reads each file as an Arrow stream, and writes the streams one after the other into a new file. `encodings = .auto` tries what each column gains from another encoding:

```zig
fn convert(init: std.process.Init, out: Out, path: []const u8, inputs: []const [:0]const u8) !void {
    const file = try std.Io.Dir.cwd().createFile(init.io, path, .{});
    defer file.close(init.io);
    var buffer: [64 * 1024]u8 = undefined;
    var sink = file.writerStreaming(init.io, &buffer);
    var writer: ?zparq.writer.RecordWriter = null;
    defer if (writer) |*open| open.deinit();
    for (inputs) |input| {
        const source = try std.Io.Dir.cwd().openFile(init.io, input, .{});
        defer source.close(init.io);
        var reader = try zparq.openFile(init.gpa, init.io, source, .{});
        defer reader.deinit();
        var records = try zparq.RecordBatchReader.init(init.gpa, &reader, .{});
        var stream = zparq.arrow.exportRecordStream(records) catch |err| {
            records.deinit();
            return err;
        };
        defer stream.release.?(&stream);
        if (writer == null) {
            var schema: zparq.arrow.Schema = .{};
            if (stream.get_schema.?(&stream, &schema) != 0) return error.OutOfMemory;
            defer schema.release.?(&schema);
            writer = try .init(init.gpa, &sink.interface, &schema, .{ .writer = .{ .encodings = .auto } });
            for (reader.metadata.key_value_metadata) |pair| {
                if (!std.mem.eql(u8, pair.key, "ARROW:schema")) try writer.?.setKeyValue(pair.key, pair.value);
            }
        }
        try writer.?.writeStream(&stream);
        try out.print("{s}: {d} rows, {d} bytes\n", .{ input, reader.metadata.num_rows, try source.length(init.io) });
    }
    try writer.?.finish();
    try out.print("{s}: {d} bytes\n", .{ path, try file.length(init.io) });
}
```

```console
$ ./zig-out/bin/examples convert zig-out/both.parquet zig-out/readings.parquet zig-out/readings.parquet
zig-out/readings.parquet: 10000 rows, 36453 bytes
zig-out/readings.parquet: 10000 rows, 36453 bytes
zig-out/both.parquet: 2568 bytes
```

Twice the rows take 2.5 KB here, against 36 KB. The time grows by the same step from row to row, and `delta_binary_packed` stores the steps in next to nothing. Real files gain less, and some readers do not know these encodings ([Codecs and encodings](Codecs-and-Encodings#encodings)).

The stream does not carry the key-value metadata of a file, so `convert` copies it. It leaves `ARROW:schema` out, in which PyArrow keeps the schema of the file that it wrote.

## Hand the rows to Python

A shared library of 37 lines, `examples/library.zig`, opens a file and exports its rows as an Arrow C stream:

```zig
fn open(path: []const u8, stream: *zparq.arrow.Stream) !*Source {
    const io = threaded.io();
    const source = try gpa.create(Source);
    errdefer gpa.destroy(source);
    source.file = try std.Io.Dir.cwd().openFile(io, path, .{});
    errdefer source.file.close(io);
    source.reader = try zparq.openFile(gpa, io, source.file, .{});
    errdefer source.reader.deinit();
    var records = try zparq.RecordBatchReader.init(gpa, &source.reader, .{});
    errdefer records.deinit();
    stream.* = try zparq.arrow.exportRecordStream(records);
    return source;
}
```

On the other side, a Python object with the method `__arrow_c_stream__` is all that PyArrow, DuckDB, and Polars ask for. This is `examples/read_library.py` without its error handling:

```python
class File:
    def __init__(self, path):
        self.stream = (ctypes.c_void_p * 5)()  # an ArrowArrayStream: four functions and a pointer
        self.source = library.parquet_open(path.encode(), self.stream)

    def __arrow_c_stream__(self, requested_schema=None):
        return capsule(ctypes.addressof(self.stream), b"arrow_array_stream", None)
```

```console
$ python3 examples/read_library.py zig-out/readings.parquet
time: timestamp[us, tz=UTC] not null
sensor: string not null
temperature: double
2025-12-13 00:08:00+00:00 north 26.6
2025-12-13 00:08:10+00:00 south None
```

`pa.table(file)`, `polars.DataFrame(file)`, and `duckdb.sql("from file")` read the same object. zparq hands over its own buffers, and Python reads them where they are ([Arrow exchange](Arrow-Exchange)). The file stays open until `close`, so call it once the last batch has arrived.
