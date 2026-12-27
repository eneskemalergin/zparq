# Tables of structs

If your program has a struct for the rows of a table, zparq can use it as the schema. Each field is a column of the same name, a slice is a list, and an optional field can be null. `TableWriter` writes such rows to a file, and `TableReader` reads them from any file that has the columns.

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

The programs below are functions in `examples/tables.zig`, which `zig build examples` compiles. `TableReader` and `TableWriter` stand for `zparq.TableReader` and `zparq.writer.TableWriter`, `Out` for `*std.Io.Writer`, and `Created` is a helper that opens a file for writing, with a buffer.

## The struct of a file

You do not have to type the struct for a file with a hundred columns. This command prints it:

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

`report` writes a small sample file, with four columns of a [DIA-NN](https://github.com/vdemichev/DiaNN) report and made-up values. Names that are not valid in Zig are quoted as `@"..."`. Nested columns become nested structs and slices:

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

Delete the fields you do not need, and zparq will not read those columns. Most writers declare every column nullable, which is why the fields are optional. Remove the `?` where you know that a column has no nulls.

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

- `?T` is stored as `T` and can be null. A field without `?` is written as a required column.
- An `enum` is stored as the name of its value. Reading a string that is not one of the names fails with `error.UnknownName`.
- `[]const u8` is a string, and must be valid UTF-8 when it is written. For other bytes, use `zparq.types.Binary`, whose field is `bytes`. For a list of `u8` numbers, use `zparq.types.ByteList`, whose field is `items`.
- Lists and structs can contain any of these types, nested to any depth.
- Any other type is a compile error that names the field's type. So are packed structs and structs that contain themselves.

## A report as a table of proteins

DIA-NN reports one row per precursor (a peptide with its charge), but a study usually needs one row per protein. This program reads four columns of a report, keeps rows with a q-value of at most 1%, and sums the quantities of each protein in each run. It writes one row per protein, with the runs as a list of structs, as [QPX](https://github.com/bigbio/qpx) files have them:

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

The rows of a block and their strings are valid only until the next call of `next`. That is why the program copies each protein and run name with `arena.dupe` when it first sees it.

## Peaks of an mzPeak archive

[mzPeak](https://github.com/HUPO-PSI/mzPeak) is a format for mass spectra: a ZIP archive with Parquet files inside. Each peak is a struct in the column `point`, so the field `point` is a struct too, with the three members that this program needs:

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

The filter skips row groups and pages without such peaks. It does not drop single rows, so the loop checks each peak itself ([Filters and pruning](Filters-and-Pruning)). `openMember` is explained in [Recipes](Recipes#open-a-file-inside-a-zip-archive).

## When the struct and the file differ

- **Order.** Columns are matched by name, so their order does not matter. Columns that the struct does not name are not read.
- **Wider types.** An `i64` field accepts an `i32` column, and an `f64` field an `f32` column. The reverse fails with `error.TypeMismatch`, because values could be lost.
- **Missing columns.** If a field has a default value, such as `unit: Unit = .celsius`, the column may be missing, and every row gets the default. Without a default, `init` fails with `error.NoSuchColumn`. This lets one struct read files from several versions of a program.
- **Nulls.** A field without `?` accepts a nullable column, but `next` fails with `error.UnexpectedNull` if it meets a null.
- **Dates and times** are read as the stored integers, in the unit of the file. `reader.metadata.schema` tells you the unit.
- **Maps** are read as a list of structs with the fields `key` and `value`.

Zig errors carry no message. Set the option `misfit` to find out which field caused one:

```zig
var misfit: []const u8 = "";
errdefer std.debug.print("the field {s}\n", .{misfit});
var table: zparq.TableReader(Row) = try .init(gpa, &reader, .{ .misfit = &misfit });
```

## Rows, columns, or all at once

| Call            | Writes or returns   | Data                      |
| --------------- | ------------------- | ------------------------- |
| `append`        | one row             | copied into a buffer      |
| `appendSlice`   | a slice of rows     | read from your memory     |
| `appendColumns` | a slice per field   | read from your memory     |
| `next`          | up to 256 rows      | valid until the next call |
| `nextColumns`   | a slice per field   | valid until the next call |
| `readAll`       | all remaining rows  | copied into your arena    |

- `appendSlice` is faster than `append`, and `appendColumns` is the fastest, because they do not copy rows first. The fields of a `std.MultiArrayList` can be passed to `appendColumns`.
- `nextColumns` returns a slice for each field, such as `columns.mz`. Numbers without nulls are not copied if the field has the type of the column.
- `readAll(arena)` suits a small table that you want to keep in memory.
- `TableWriter` takes the options of [`RecordWriter`](Writing-Files#from-arrow-recordwriter) and writes the same file. `TableReader` takes the options `rows`, `row_groups`, `filter`, `max_rows`, and `max_output_bytes` of [`RecordBatchReader`](Record-Batches).

## When a struct does not fit

There is no field type yet that writes a date, a time, a decimal, or a map. Write such columns with a [`RecordWriter`](Writing-Files#from-arrow-recordwriter), which takes an Arrow schema. If the columns are known only at run time, read them with a [`RecordBatchReader`](Record-Batches).
