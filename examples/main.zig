//! The example programs of the wiki pages: each subcommand is the example of one page.
//! Inputs are files of `tests/data`; `copy`, `ipc`, and `lists` write the file path they are given.

const std = @import("std");
const zparq = @import("zparq");

const Out = *std.Io.Writer;

pub fn main(init: std.process.Init) !void {
    const args = try init.minimal.args.toSlice(init.arena.allocator());
    if (args.len < 3) return error.InvalidArgument;
    var buffer: [4096]u8 = undefined;
    var stdout = std.Io.File.stdout().writerStreaming(init.io, &buffer);
    const out = &stdout.interface;
    defer out.flush() catch {};
    const command = args[1];
    if (std.mem.eql(u8, command, "lists")) return writeLists(init, args[2]);
    const file = try std.Io.Dir.cwd().openFile(init.io, args[2], .{});
    defer file.close(init.io);
    var reader = try zparq.openFile(init.gpa, init.io, file, .{});
    defer reader.deinit();
    if (std.mem.eql(u8, command, "levels")) return levels(init.gpa, out, &reader);
    if (std.mem.eql(u8, command, "cursor")) return cursor(out, &reader, try std.fmt.parseInt(usize, try operand(args, 3), 10));
    if (std.mem.eql(u8, command, "records")) return rowRecords(init.gpa, out, &reader);
    if (std.mem.eql(u8, command, "batches")) return batches(init.gpa, out, &reader, try std.fmt.parseInt(usize, try operand(args, 3), 10));
    if (std.mem.eql(u8, command, "filter")) return filter(init.gpa, out, &reader, try std.fmt.parseInt(i64, try operand(args, 3), 10), try std.fmt.parseInt(i64, try operand(args, 4), 10));
    if (std.mem.eql(u8, command, "arrow")) return arrowTypes(init.gpa, out, &reader);
    if (std.mem.eql(u8, command, "copy")) return copy(init, &reader, try operand(args, 3));
    if (std.mem.eql(u8, command, "ipc")) return ipcFile(init, &reader, try operand(args, 3));
    return error.InvalidArgument;
}

/// The argument at `index`, which the command needs.
fn operand(args: []const [:0]const u8, index: usize) error{InvalidArgument}![]const u8 {
    return if (index < args.len) args[index] else error.InvalidArgument;
}

/// The levels and slots of the first leaf, row by row.
fn levels(gpa: std.mem.Allocator, out: Out, reader: *zparq.Reader) !void {
    var batch = try reader.readColumn(gpa, 0, 0, .{});
    defer batch.deinit(gpa);
    try out.print("rows={d} entries={d} slots={d} nulls={d}\n", .{ batch.rowCount(), batch.len, batch.valueCount(), batch.null_entries });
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

/// Batches of field 0 (an int64 id) with at most `max_rows` rows each.
fn batches(gpa: std.mem.Allocator, out: Out, reader: *zparq.Reader, max_rows: usize) !void {
    var stream = try zparq.RecordBatchReader.init(gpa, reader, .{ .fields = &.{0}, .max_rows = max_rows });
    defer stream.deinit();
    while (try stream.next()) |batch| {
        const ids = try batch.columns[0].values(i64);
        try out.print("rows={d} ids {d} to {d}\n", .{ batch.rows, ids[0], ids[ids.len - 1] });
    }
}

/// Rows of field 0 that a `between lo and hi` filter returns, batch by batch.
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

/// The Arrow name and format of every field of row group 0.
fn arrowTypes(gpa: std.mem.Allocator, out: Out, reader: *zparq.Reader) !void {
    var exported = try zparq.readRowGroup(gpa, reader, 0);
    defer exported.deinit();
    const schema = exported.schema;
    try out.print("struct format={s} rows={d}\n", .{ std.mem.span(schema.format.?), exported.array.length });
    for (schema.children.?[0..@intCast(schema.n_children)]) |child| {
        try out.print("  {s:<10} {s}\n", .{ std.mem.span(child.name.?), std.mem.span(child.format.?) });
    }
}

/// Copies three columns of a flat file into a new file, Zstd pages in v2 format.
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

/// Writes three rows, an id and a list of numbers, from Arrow arrays over the program's own memory.
fn writeLists(init: std.process.Init, path: []const u8) !void {
    const arrow = zparq.arrow;
    var id: arrow.Schema = .{ .name = "id", .format = "l" };
    var number: arrow.Schema = .{ .name = "element", .format = "g" };
    var elements = [_]*arrow.Schema{&number};
    var numbers: arrow.Schema = .{ .name = "numbers", .format = "+l", .n_children = 1, .children = &elements };
    var fields = [_]*arrow.Schema{ &id, &numbers };
    const schema: arrow.Schema = .{ .format = "+s", .n_children = 2, .children = &fields };

    // Row i has the values from offsets[i] to offsets[i + 1], so the second row has none.
    const ids = [_]i64{ 1, 2, 3 };
    const offsets = [_]i32{ 0, 2, 2, 5 };
    const values = [_]f64{ 1.5, 2.5, 3.5, 4.5, 5.5 };
    // The first buffer of an array says which rows are null. Null for it means that none is.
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

/// Writes every row group of a file as an Arrow IPC file.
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

/// Views of the first column of row group 0 (an int64 id), at most `max_rows` each.
fn cursor(out: Out, reader: *zparq.Reader, max_rows: usize) !void {
    var column = try zparq.ColumnCursor.init(reader, 0, 0, .{ .max_rows = max_rows });
    defer column.deinit();
    while (try column.next()) |view| {
        const ids = try view.values(i64);
        try out.print("view rows={d} ids {d} to {d}\n", .{ view.len, ids[0], ids[ids.len - 1] });
    }
}

/// The root records of field 0, one record per batch.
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
