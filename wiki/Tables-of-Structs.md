# Tables of structs

Most programs that hold a table have a struct for its rows already. zparq takes that struct as the schema: each field is a column with the field's name, a list inside a row is a slice, and a value that may be missing is an optional. `TableWriter` writes rows of the struct to a file, and `TableReader` reads them back, from any file that has those columns.

```zig
const Reading = struct {
    time: i64,
    sensor: []const u8,
    temperature: ?f64,
    peaks: []const f32,
};

var table: zparq.writer.TableWriter(Reading) = try .init(gpa, &sink.interface, .{});
defer table.deinit();
try table.append(.{ .time = 1, .sensor = "north", .temperature = 20.5, .peaks = &.{ 1.5, 2.5 } });
try table.append(.{ .time = 2, .sensor = "south", .temperature = null, .peaks = &.{} });
try table.finish();
```

```zig
var table: zparq.TableReader(Reading) = try .init(gpa, &reader, .{});
defer table.deinit();
while (try table.next()) |rows| for (rows) |row| {
    if (row.temperature) |degrees| try out.print("{s} {d}\n", .{ row.sensor, degrees });
};
```

The programs on this page are functions of `examples/tables.zig`, which `zig build examples` compiles. `Created` in them is a file with a buffer and a writer.

## The struct of a file

A report of DIA-NN has some 70 to 130 columns, and nobody wants to type their names. This command prints the struct for the rows of a file:

```console
$ ./zig-out/bin/tables report zig-out/report.parquet
$ ./zig-out/bin/tables struct zig-out/report.parquet
const Row = struct {
    Run: []const u8,
    @"Protein.Group": []const u8,
    @"Q.Value": f32,
    @"Precursor.Normalised": f32,
};
```

`report` writes a small table with four of DIA-NN's columns and made-up numbers, for the runs here. A name that Zig would not accept stands in `@"..."`. Lists and structs come out as they nest:

```console
$ ./zig-out/bin/tables struct tests/data/nested.parquet
const Row = struct {
    list_i32: ?[]const ?i32,
    point: ?struct {
        x: ?f64,
        y: ?f64,
    },
};
```

Take the printed struct as a start, and cut it down. A field that you leave out is a column that is not read. The question marks are there because the writer declared every column nullable, as most do, and you can drop each one where you know better.

## What a field can be

| Field            | Stored as            | Annotation   |
| ---------------- | -------------------- | ------------ |
| `bool`           | BOOLEAN              | none         |
| `i8` to `i32`    | INT32                | signed INT   |
| `u8` to `u32`    | INT32                | unsigned INT |
| `i64`            | INT64                | signed INT   |
| `u64`            | INT64                | unsigned INT |
| `f32`            | FLOAT                | none         |
| `f64`            | DOUBLE               | none         |
| `[]const u8`     | BYTE_ARRAY           | STRING       |
| an `enum`        | BYTE_ARRAY           | STRING       |
| `types.Binary`   | BYTE_ARRAY           | none         |
| `[N]u8`          | FIXED_LEN_BYTE_ARRAY | none         |
| `[]const T`      | as `T`               | LIST         |
| `types.ByteList` | as `u8`              | LIST         |
| a `struct`       | as its fields        | none         |

- `?T` is stored as `T`, and may be null. Any other field is declared as one without nulls.
- An `enum` is written as the text of its name, and read back from it. A text that is none of its names fails with `error.UnknownName`.
- `[]const u8` is text and must be UTF-8 when it is written. `types.Binary` holds bytes that are not, in its field `bytes`, and `types.ByteList` a list of small numbers, in `items`.
- Lists and structs may hold any of these, to any depth.
- Any other type stops the compiler with a message that names it. So does a packed struct, whose fields share bytes, and a struct that holds itself.

## A report as a table of proteins

A search engine reports precursors, and a study wants proteins. This program reads four columns of a DIA-NN report, keeps what passes a q-value of 1%, and adds up the quantities of each protein in each run. Then it writes one row for each protein, with the runs as a list of structs, the way QPX stores its tables:

```zig
const Precursor = struct {
    Run: []const u8,
    @"Protein.Group": []const u8,
    @"Q.Value": f32,
    @"Precursor.Normalised": f32,
};

const Quantity = struct { run: []const u8, precursors: u32, intensity: f32 };

const Protein = struct { pg_accessions: []const u8, runs: []const Quantity };

fn proteins(init: std.process.Init, out: Out, report: []const u8, path: []const u8) !void {
    const arena = init.arena.allocator();
    const file = try std.Io.Dir.cwd().openFile(init.io, report, .{});
    defer file.close(init.io);
    var reader = try zparq.openFile(init.gpa, init.io, file, .{});
    defer reader.deinit();
    var precursors: TableReader(Precursor) = try .init(init.gpa, &reader, .{});
    defer precursors.deinit();

    var found: std.StringArrayHashMapUnmanaged(std.ArrayList(Quantity)) = .empty;
    var kept: usize = 0;
    while (try precursors.next()) |rows| for (rows) |row| {
        if (row.@"Q.Value" > 0.01) continue;
        kept += 1;
        const protein = try found.getOrPut(arena, row.@"Protein.Group");
        if (!protein.found_existing) {
            protein.key_ptr.* = try arena.dupe(u8, row.@"Protein.Group");
            protein.value_ptr.* = .empty;
        }
        const quantity = for (protein.value_ptr.items) |*known| {
            if (std.mem.eql(u8, known.run, row.Run)) break known;
        } else blk: {
            try protein.value_ptr.append(arena, .{ .run = try arena.dupe(u8, row.Run), .precursors = 0, .intensity = 0 });
            break :blk &protein.value_ptr.items[protein.value_ptr.items.len - 1];
        };
        quantity.precursors += 1;
        quantity.intensity += row.@"Precursor.Normalised";
    };

    var created: Created = undefined;
    try created.open(init.io, path);
    defer created.close();
    var table: TableWriter(Protein) = try .init(init.gpa, &created.sink.interface, .{});
    defer table.deinit();
    for (found.keys(), found.values()) |accessions, runs| try table.append(.{ .pg_accessions = accessions, .runs = runs.items });
    try table.finish();
    try out.print("{d} of {d} rows kept, {d} proteins\n", .{ kept, reader.metadata.num_rows, found.count() });
}
```

```console
$ ./zig-out/bin/tables proteins zig-out/report.parquet zig-out/proteins.parquet
33 of 42 rows kept, 4 proteins
$ ./zig-out/bin/tables struct zig-out/proteins.parquet
const Row = struct {
    pg_accessions: []const u8,
    runs: []const struct {
        run: []const u8,
        precursors: u32,
        intensity: f32,
    },
};
```

The rows of a block are valid until the next call, and so are their texts. That is why the program copies each protein and run once, with `arena.dupe`, and nothing else.

## Peaks of an mzPeak archive

An mzPeak file is a ZIP archive with Parquet files inside, and its peaks are a struct in a single column. The field `point` is therefore a struct too, and names three of its fields:

```zig
const Peak = struct { point: struct { spectrum_index: u64, mz: f64, intensity: f32 } };

fn peaks(init: std.process.Init, out: Out, path: []const u8, from: f64, to: f64) !void {
    const archive = try std.Io.Dir.cwd().openFile(init.io, path, .{});
    defer archive.close(init.io);
    var reader = try openMember(init, archive, "spectra_peaks.parquet");
    defer reader.deinit();
    const inside = [_]zparq.predicate.Term{.{ .column = reader.findColumn("point.mz"), .op = .{ .between = .{ .lo = .{ .float = from }, .hi = .{ .float = to } } } }};
    var table: TableReader(Peak) = try .init(init.gpa, &reader, .{ .filter = &inside });
    defer table.deinit();
    var count: usize = 0;
    var highest: Peak = .{ .point = .{ .spectrum_index = 0, .mz = 0, .intensity = 0 } };
    while (try table.next()) |rows| for (rows) |peak| {
        if (peak.point.mz < from or peak.point.mz > to) continue;
        count += 1;
        if (peak.point.intensity > highest.point.intensity) highest = peak;
    };
    try out.print("{d} of {d} peaks, the highest at {d:.4} in spectrum {d}\n", .{ count, reader.metadata.num_rows, highest.point.mz, highest.point.spectrum_index });
}
```

```console
$ ./zig-out/bin/tables spectra zig-out/spectra_peaks.parquet
$ zip -q -0 -j zig-out/small.mzpeak zig-out/spectra_peaks.parquet
$ ./zig-out/bin/tables peaks zig-out/small.mzpeak 400 450
30 of 600 peaks, the highest at 420.0600 in spectrum 0
```

The filter skips row groups and pages that cannot hold such a peak, and the rest comes back whole, so the loop still compares each one ([Filters and pruning](Filters-and-Pruning)). `openMember` is in [Recipes](Recipes#open-a-file-inside-a-zip-archive).

## When the struct and the file differ

- **Order and number.** Columns are found by name, in any order. Those that the struct does not name are not read.
- **Wider types.** An `i64` takes a column of `i32`, and an `f64` one of `f32`. The other way round fails with `error.TypeMismatch`, since values could be lost.
- **A column that may be missing.** Give its field a default value, such as `unit: Unit = .celsius`, and every row has that value when the file has no such column. Without a default, `init` fails with `error.NoSuchColumn`. So one struct can read the reports of several versions.
- **Nulls** need an optional field. A plain field is accepted for a nullable column, and `next` fails with `error.UnexpectedNull` if a null does come.
- **Dates and times** come as the integers that they are stored as, in the unit of the file. `reader.metadata.schema` names the unit.
- **A map** is a list of structs with the fields `key` and `value`.

An error of Zig carries no text, so set the option `misfit` to learn which field it is about:

```zig
var misfit: []const u8 = "";
errdefer std.debug.print("the field {s}\n", .{misfit});
var table: zparq.TableReader(Row) = try .init(gpa, &reader, .{ .misfit = &misfit });
```

## Rows, columns, or all at once

| Call            | Takes or gives     | Rows lie       |
| --------------- | ------------------ | -------------- |
| `append`        | one row            | copied         |
| `appendSlice`   | a slice of rows    | in your memory |
| `appendColumns` | slices of fields   | in your memory |
| `next`          | up to 256 rows     | until the next |
| `nextColumns`   | the same rows      | until the next |
| `readAll`       | every row          | in your arena  |

- `appendSlice` is faster than `append` for rows that you hold already, and `appendColumns` faster still, since both read them where they lie. The items of a `std.MultiArrayList` are such slices.
- `nextColumns` gives a slice for each field, such as `columns.mz`. Numbers without nulls, in the type of the file, are not even copied.
- `readAll(arena)` is for a small table that you want to keep.
- The options of a `TableWriter` are those of a [`RecordWriter`](Writing-Files#from-arrow-recordwriter), and it writes the same file. A `TableReader` takes `rows`, `row_groups`, `filter`, and the sizes of a batch, as a [`RecordBatchReader`](Record-Batches) does.

## What needs another way in

Structs have no field for dates, times, and decimals when writing. Such a column takes a [`RecordWriter`](Writing-Files#from-arrow-recordwriter), whose Arrow schema says what a number means. A table whose columns are known only when the program runs has no struct at all, and is read with a [`RecordBatchReader`](Record-Batches).
