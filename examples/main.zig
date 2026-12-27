//! The example programs of the wiki, with one function for each command. They read files from
//! `tests/data` and write to the path that you pass.

const std = @import("std");
const zparq = @import("zparq");

const Out = *std.Io.Writer;

const usage =
    \\inspect FILE             what a file says about itself; - reads it from standard input
    \\sum FILE COLUMN          one int32 column, a page at a time
    \\rows FILE FIRST END      the rows from one position up to another
    \\lookup FILE KEY          the rows with a key, found in one column
    \\member ZIP NAME          a Parquet file inside a ZIP archive
    \\write OUT                a table from the slices of a program
    \\convert OUT FILE...      files again as one, with other settings
    \\lists OUT                nested rows from Arrow arrays
    \\copy FILE OUT            three columns by column views
    \\ipc FILE OUT             a file as Arrow IPC
    \\levels FILE              the levels and slots of a list, the first column
    \\cursor FILE ROWS         the first column in views of at most ROWS
    \\records FILE             the levels of each record of the first field
    \\batches FILE ROWS        the first field in batches of at most ROWS
    \\filter FILE FROM TO      the first field where it is between two numbers
    \\arrow FILE               the Arrow name and format of every field
    \\
;

pub fn main(init: std.process.Init) !void {
    const args = try init.minimal.args.toSlice(init.arena.allocator());
    if (args.len < 3) {
        std.debug.print("{s}", .{usage});
        return error.InvalidArgument;
    }
    var buffer: [4096]u8 = undefined;
    var stdout = std.Io.File.stdout().writerStreaming(init.io, &buffer);
    const out = &stdout.interface;
    defer out.flush() catch {};
    const command = args[1];
    if (std.mem.eql(u8, command, "lists")) return writeLists(init, args[2]);
    if (std.mem.eql(u8, command, "write")) return writeReadings(init, args[2]);
    if (std.mem.eql(u8, command, "convert")) return convert(init, out, args[2], args[3..]);
    if (std.mem.eql(u8, command, "inspect") and std.mem.eql(u8, args[2], "-")) return inspectInput(init, out);
    const file = try std.Io.Dir.cwd().openFile(init.io, args[2], .{});
    defer file.close(init.io);
    if (std.mem.eql(u8, command, "member")) {
        var inside = try openMember(init, file, try operand(args, 3));
        defer inside.deinit();
        return inspect(out, &inside);
    }
    var reader = try zparq.openFile(init.gpa, init.io, file, .{});
    defer reader.deinit();
    if (std.mem.eql(u8, command, "inspect")) return inspect(out, &reader);
    if (std.mem.eql(u8, command, "sum")) return sum(out, &reader, try operand(args, 3));
    if (std.mem.eql(u8, command, "rows")) return printRows(init.gpa, out, &reader, try numberAt(u64, args, 3), try numberAt(u64, args, 4));
    if (std.mem.eql(u8, command, "lookup")) return lookup(init.gpa, out, &reader, try numberAt(i32, args, 3));
    if (std.mem.eql(u8, command, "levels")) return levels(init.gpa, out, &reader);
    if (std.mem.eql(u8, command, "cursor")) return cursor(out, &reader, try numberAt(usize, args, 3));
    if (std.mem.eql(u8, command, "records")) return rowRecords(init.gpa, out, &reader);
    if (std.mem.eql(u8, command, "batches")) return batches(init.gpa, out, &reader, try numberAt(usize, args, 3));
    if (std.mem.eql(u8, command, "filter")) return filter(init.gpa, out, &reader, try numberAt(i64, args, 3), try numberAt(i64, args, 4));
    if (std.mem.eql(u8, command, "arrow")) return arrowTypes(init.gpa, out, &reader);
    if (std.mem.eql(u8, command, "copy")) return copy(init, &reader, try operand(args, 3));
    if (std.mem.eql(u8, command, "ipc")) return ipcFile(init, &reader, try operand(args, 3));
    return error.InvalidArgument;
}

fn operand(args: []const [:0]const u8, index: usize) error{InvalidArgument}![]const u8 {
    return if (index < args.len) args[index] else error.InvalidArgument;
}

fn numberAt(comptime T: type, args: []const [:0]const u8, index: usize) !T {
    return std.fmt.parseInt(T, try operand(args, index), 10);
}

fn inspect(out: Out, reader: *const zparq.Reader) !void {
    const file = reader.metadata;
    try out.print("{d} rows in {d} row group{s}, by {s}\n", .{ file.num_rows, file.row_groups.len, if (file.row_groups.len == 1) "" else "s", file.created_by orelse "an unnamed writer" });
    for (file.key_value_metadata) |pair| try out.print("{s}: {d} bytes\n", .{ pair.key, if (pair.value) |value| value.len else 0 });
    for (file.columns, 0..) |column, index| {
        var bytes: i64 = 0;
        var nulls: i64 = 0;
        var dictionary = false;
        var codec: zparq.Codec = .uncompressed;
        for (file.row_groups) |group| {
            const chunk = group.columns[index];
            codec = chunk.codec;
            bytes += chunk.total_compressed_size;
            dictionary = dictionary or chunk.encodings.has(.rle_dictionary);
            if (chunk.statistics) |statistics| nulls += statistics.null_count orelse 0;
        }
        for (column.path, 0..) |part, i| try out.print("{s}{s}", .{ if (i == 0) "" else ".", part });
        try out.print(" {t} {t} bytes={d} nulls={d}{s}\n", .{ column.physical_type, codec, bytes, nulls, if (dictionary) " dictionary" else "" });
    }
}

fn inspectInput(init: std.process.Init, out: Out) !void {
    var buffer: [64 * 1024]u8 = undefined;
    var input = std.Io.File.stdin().readerStreaming(init.io, &buffer);
    const bytes = try input.interface.allocRemaining(init.gpa, .unlimited);
    defer init.gpa.free(bytes);
    var reader = try zparq.openBuffer(init.gpa, bytes, .{});
    defer reader.deinit();
    try inspect(out, &reader);
}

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
            for (try view.values(i32)) |value| total += value;
            count += view.len;
            nulls += view.nullCount();
        }
    }
    try out.print("rows={d} nulls={d} sum={d}\n", .{ count, nulls, total });
}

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
        const last = batch.rows - 1;
        try out.print("{d} {s} to {d} {s}\n", .{ ids[0], batch.columns[1].byteArray(0), ids[last], batch.columns[1].byteArray(last) });
        count += batch.rows;
    }
    try out.print("rows={d} ranges={d}\n", .{ count, found.items.len });
}

pub fn openMember(init: std.process.Init, archive: std.Io.File, name: []const u8) !zparq.Reader {
    var buffer: [4096]u8 = undefined;
    var input = archive.reader(init.io, &buffer);
    var members = try std.zip.Iterator.init(&input);
    while (try members.next()) |member| {
        try input.seekTo(member.file_offset);
        const header = try input.interface.takeStruct(std.zip.LocalFileHeader, .little);
        if (header.filename_len != name.len or !std.mem.eql(u8, try input.interface.take(name.len), name)) continue;
        if (member.compression_method != .store) return error.CompressedMember;
        const offset = member.file_offset + @sizeOf(std.zip.LocalFileHeader) + header.filename_len + header.extra_len;
        return zparq.openFileRegion(init.gpa, init.io, archive, offset, member.uncompressed_size, .{});
    }
    return error.NoSuchMember;
}

fn levels(gpa: std.mem.Allocator, out: Out, reader: *zparq.Reader) !void {
    var batch = try reader.readColumn(gpa, 0, 0, .{});
    defer batch.deinit(gpa);
    try out.print("rows={d} entries={d} slots={d} nulls={d}\n", .{ batch.rowCount(), batch.len, batch.valueCount(), batch.nullCount() });
    try out.print("definition:", .{});
    for (batch.definitionLevels().?) |level| try out.print(" {d}", .{level});
    try out.print("\nrepetition:", .{});
    for (batch.repetitionLevels().?) |level| try out.print(" {d}", .{level});
    try out.print("\n", .{});
    var list = try batch.listView(gpa);
    defer list.deinit(gpa);
    for (0..list.len()) |row| {
        try out.print("row {d}: ", .{row});
        if (list.isNull(row)) {
            try out.print("null\n", .{});
            continue;
        }
        const span = list.slots(row);
        try out.print("[", .{});
        for (span.start..span.end) |slot| {
            if (slot > span.start) try out.print(", ", .{});
            if (batch.isNull(slot)) try out.print("null", .{}) else try out.print("\"{s}\"", .{batch.byteArray(slot)});
        }
        try out.print("]\n", .{});
    }
}

fn batches(gpa: std.mem.Allocator, out: Out, reader: *zparq.Reader, max_rows: usize) !void {
    var stream = try zparq.RecordBatchReader.init(gpa, reader, .{ .fields = &.{0}, .max_rows = max_rows });
    defer stream.deinit();
    while (try stream.next()) |batch| {
        const ids = try batch.columns[0].values(i64);
        try out.print("rows={d} ids {d} to {d}\n", .{ batch.rows, ids[0], ids[ids.len - 1] });
    }
}

fn filter(gpa: std.mem.Allocator, out: Out, reader: *zparq.Reader, lo: i64, hi: i64) !void {
    const terms = [_]zparq.predicate.Term{.{ .field = 0, .op = .{ .between = .{ .lo = .{ .signed = lo }, .hi = .{ .signed = hi } } } }};
    var stream = try zparq.RecordBatchReader.init(gpa, reader, .{ .fields = &.{0}, .filter = &terms });
    defer stream.deinit();
    var returned: usize = 0;
    var matching: usize = 0;
    while (try stream.next()) |batch| {
        const ids = try batch.columns[0].values(i64);
        for (ids) |id| matching += @intFromBool(id >= lo and id <= hi);
        returned += ids.len;
        try out.print("rows={d} ids {d} to {d}\n", .{ batch.rows, ids[0], ids[ids.len - 1] });
    }
    try out.print("returned={d} matching={d}\n", .{ returned, matching });
}

fn arrowTypes(gpa: std.mem.Allocator, out: Out, reader: *zparq.Reader) !void {
    var exported = try zparq.readRowGroup(gpa, reader, 0);
    defer exported.deinit();
    const schema = exported.schema;
    try out.print("struct format={s} rows={d}\n", .{ std.mem.span(schema.format.?), exported.array.length });
    for (schema.children.?[0..@intCast(schema.n_children)]) |child| {
        try out.print("  {s:<10} {s}\n", .{ std.mem.span(child.name.?), std.mem.span(child.format.?) });
    }
}

fn copy(init: std.process.Init, reader: *zparq.Reader, path: []const u8) !void {
    const gpa = init.gpa;
    const fields = [_]zparq.writer.Field{
        .{ .name = "i32", .physical_type = .int32 },
        .{ .name = "i64", .physical_type = .int64 },
        .{ .name = "s", .physical_type = .byte_array, .utf8 = true },
    };
    const columns = [_]usize{ 1, 2, 5 };
    var read: [3]zparq.ColumnChunk = .{ .{}, .{}, .{} };
    defer for (&read) |*batch| batch.deinit(gpa);
    var views: [3]zparq.ColumnView = undefined;
    for (columns, &read, &views) |column, *batch, *view| {
        try reader.readColumnInto(gpa, 0, column, .{}, batch);
        view.* = .{ .batch = batch, .offset = 0, .len = batch.rowCount() };
    }
    const file = try std.Io.Dir.cwd().createFile(init.io, path, .{});
    defer file.close(init.io);
    var buffer: [64 * 1024]u8 = undefined;
    var sink = file.writerStreaming(init.io, &buffer);
    var writer = try zparq.writer.Writer.init(gpa, &sink.interface, &fields, .{ .compression = .zstd, .page_version = .v2 });
    defer writer.deinit();
    try writer.writeBatch(&views);
    try writer.finish();
}

fn writeLists(init: std.process.Init, path: []const u8) !void {
    const arrow = zparq.arrow;
    var id: arrow.Schema = .{ .name = "id", .format = "l" };
    var number: arrow.Schema = .{ .name = "element", .format = "g" };
    var elements = [_]*arrow.Schema{&number};
    var numbers: arrow.Schema = .{ .name = "numbers", .format = "+l", .n_children = 1, .children = &elements };
    var fields = [_]*arrow.Schema{ &id, &numbers };
    const schema: arrow.Schema = .{ .format = "+s", .n_children = 2, .children = &fields };

    const ids = [_]i64{ 1, 2, 3 };
    const offsets = [_]i32{ 0, 2, 2, 5 };
    const values = [_]f64{ 1.5, 2.5, 3.5, 4.5, 5.5 };
    var id_array: arrow.Array = .{ .length = 3, .n_buffers = 2, .buffers = &.{ null, &ids } };
    var value_array: arrow.Array = .{ .length = 5, .n_buffers = 2, .buffers = &.{ null, &values } };
    var element_arrays = [_]*arrow.Array{&value_array};
    var list_array: arrow.Array = .{ .length = 3, .n_buffers = 2, .buffers = &.{ null, &offsets }, .n_children = 1, .children = &element_arrays };
    var columns = [_]*arrow.Array{ &id_array, &list_array };
    const rows: arrow.Array = .{ .length = 3, .n_buffers = 1, .buffers = &.{null}, .n_children = 2, .children = &columns };

    const file = try std.Io.Dir.cwd().createFile(init.io, path, .{});
    defer file.close(init.io);
    var buffer: [64 * 1024]u8 = undefined;
    var sink = file.writerStreaming(init.io, &buffer);
    var writer = try zparq.writer.RecordWriter.init(init.gpa, &sink.interface, &schema, .{ .writer = .{ .compression = .snappy } });
    defer writer.deinit();
    try writer.writeArray(&rows);
    try writer.finish();
}

fn writeReadings(init: std.process.Init, path: []const u8) !void {
    const arrow = zparq.arrow;
    const count = 10_000;
    const names = [_][]const u8{ "north", "south", "east", "west" };
    const arena = init.arena.allocator();
    const time = try arena.alloc(i64, count);
    const temperature = try arena.alloc(f64, count);
    const present = try arena.alloc(u8, (count + 7) / 8);
    @memset(present, 0);
    const name_ends = try arena.alloc(i32, count + 1);
    name_ends[0] = 0;
    var name_bytes: std.ArrayList(u8) = .empty;
    var nulls: i64 = 0;
    for (0..count) |i| {
        time[i] = 1_765_584_000_000_000 + @as(i64, @intCast(i)) * 10_000_000;
        temperature[i] = @as(f64, @floatFromInt(200 + (i * 7) % 90)) / 10;
        const is_missing = i % 50 == 49;
        if (is_missing) nulls += 1 else present[i / 8] |= @as(u8, 1) << @intCast(i % 8);
        try name_bytes.appendSlice(arena, names[i % 4]);
        name_ends[i + 1] = @intCast(name_bytes.items.len);
    }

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

    const file = try std.Io.Dir.cwd().createFile(init.io, path, .{});
    defer file.close(init.io);
    var buffer: [64 * 1024]u8 = undefined;
    var sink = file.writerStreaming(init.io, &buffer);
    var writer = try zparq.writer.RecordWriter.init(init.gpa, &sink.interface, &schema, .{});
    defer writer.deinit();
    try writer.writeArray(&table);
    try writer.setKeyValue("station", "roof");
    try writer.finish();
}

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

fn ipcFile(init: std.process.Init, reader: *zparq.Reader, path: []const u8) !void {
    const gpa = init.gpa;
    var records = try zparq.RecordBatchReader.init(gpa, reader, .{ .max_rows = 1000 });
    var stream = zparq.arrow.exportRecordStream(records) catch |err| {
        records.deinit();
        return err;
    };
    defer stream.release.?(&stream);
    var schema: zparq.arrow.Schema = .{};
    if (stream.get_schema.?(&stream, &schema) != 0) return error.OutOfMemory;
    defer schema.release.?(&schema);
    const file = try std.Io.Dir.cwd().createFile(init.io, path, .{});
    defer file.close(init.io);
    var buffer: [64 * 1024]u8 = undefined;
    var sink = file.writerStreaming(init.io, &buffer);
    var writer = try zparq.ipc.FileWriter.init(gpa, &sink.interface, &schema, .{ .compression = .zstd });
    defer writer.deinit();
    try writer.writeStream(&stream);
    try writer.finish();
}

fn cursor(out: Out, reader: *zparq.Reader, max_rows: usize) !void {
    var column = try zparq.ColumnCursor.init(reader, 0, 0, .{ .max_rows = max_rows });
    defer column.deinit();
    while (try column.next()) |view| {
        const ids = try view.values(i64);
        try out.print("view rows={d} ids {d} to {d}\n", .{ view.len, ids[0], ids[ids.len - 1] });
    }
}

fn rowRecords(gpa: std.mem.Allocator, out: Out, reader: *zparq.Reader) !void {
    var stream = try zparq.RecordBatchReader.init(gpa, reader, .{ .fields = &.{0}, .max_rows = 1 });
    defer stream.deinit();
    var n: usize = 0;
    while (try stream.next()) |batch| : (n += 1) {
        const record = batch.columns[0].batch;
        try out.print("record {d}: entries={d} definition:", .{ n, record.len });
        for (record.definitionLevels().?) |level| try out.print(" {d}", .{level});
        try out.print("\n", .{});
    }
}
