//! `dump` prints one JSON object for each leaf column of each row group, which the checks compare
//! with what other readers give. A value is the hexadecimal form of its bytes, those of numbers
//! in little-endian order, and a boolean is "0" or "1". A column that cannot be read has the name
//! of the error in its object.
//!
//! A `record` object joins the batches of its leaf, so it has the bytes of the leaf's `spaced`
//! object. Each field has a stream of its own there, and its error stands for each of its leaves.

const std = @import("std");
const zparq = @import("zparq");

const support = @import("../support.zig");

const Allocator = std.mem.Allocator;
const Field = support.Fields.Field;
const RecordBatchReader = zparq.RecordBatchReader;
const Writer = std.Io.Writer;
const json = std.json.fmt;

pub const commands = [_]support.Command{.{ .name = "dump", .run = run, .usage =
    \\FILE [file|buffer] [MODE]
    \\  dense, spaced    each column whole, in this layout
    \\  stream           each column in batches of a cursor
    \\  rows             each column row by row, by the default reader
    \\  record[:ROWS]    each column by the default reader, in batches of up to ROWS rows
    \\  assembled        the errors of the fields that the default reader makes no Arrow arrays of
}};

fn run(init: std.process.Init, args: *support.Arguments, out: *Writer) !u8 {
    const gpa = init.gpa;
    const path = try args.take([]const u8);
    const source = try args.takeOr(enum { file, buffer }, .file);
    var words = std.mem.splitScalar(u8, args.next() orelse "dense", ':');
    const mode = std.meta.stringToEnum(enum { dense, spaced, stream, rows, record, assembled }, words.first()) orelse return error.Usage;
    const most = if (words.next()) |rows| std.fmt.parseInt(usize, rows, 10) catch return error.Usage else 65_536;

    const file = try std.Io.Dir.cwd().openFile(init.io, path, .{});
    defer file.close(init.io);
    const bytes = if (source == .buffer) try std.Io.Dir.cwd().readFileAlloc(init.io, path, gpa, .unlimited) else null;
    defer if (bytes) |held| gpa.free(held);
    var reader = if (bytes) |held| try zparq.openBuffer(gpa, held, .{}) else try zparq.openFile(gpa, init.io, file, .{});
    defer reader.deinit();

    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    for (0..reader.metadata.row_groups.len) |group| {
        const dump: Dump = .{ .gpa = gpa, .arena = arena.allocator(), .out = out, .reader = &reader, .group = group };
        for (0..reader.metadata.columns.len) |leaf| {
            _ = arena.reset(.retain_capacity);
            switch (mode) {
                .dense => try dump.writeWhole(leaf, .dense),
                .spaced => try dump.writeWhole(leaf, .spaced),
                .stream => try dump.writeBatches(leaf),
                else => break,
            }
        }
        var fields: support.Fields = .{ .columns = reader.metadata.columns };
        while (fields.next()) |field| {
            _ = arena.reset(.retain_capacity);
            switch (mode) {
                .rows => for (0..field.leaves.len) |k| try dump.writeRows(field, k),
                .record => dump.writeJoined(field, most) catch |err| try dump.writeErrors(field, err),
                .assembled => dump.assemble(field) catch |err| try dump.writeErrors(field, err),
                else => break,
            }
        }
    }
    return 0;
}

const Dump = struct {
    gpa: Allocator,
    arena: Allocator,
    out: *Writer,
    reader: *zparq.Reader,
    group: usize,

    fn writeWhole(dump: Dump, leaf: usize, layout: zparq.Layout) !void {
        var batch = dump.reader.readColumn(dump.gpa, dump.group, leaf, .{ .layout = layout }) catch |err| return dump.writeError(leaf, err);
        defer batch.deinit(dump.gpa);
        var entries: Entries = .{ .values = .init(dump.arena) };
        try entries.add(dump.arena, .{ .batch = &batch, .offset = 0, .len = batch.rowCount() });
        try dump.writeEntries(leaf, null, &entries);
    }

    fn writeBatches(dump: Dump, leaf: usize) !void {
        const column = dump.reader.metadata.columns[leaf];
        var cursor = zparq.ColumnCursor.init(dump.reader, dump.group, leaf, .{ .max_rows = 4096, .max_output_bytes = 1 << 20 }) catch |err|
            return dump.out.print("{{\"group\":{d},\"column\":{d},\"error\":\"{t}\"}}\n", .{ dump.group, leaf, err });
        defer cursor.deinit();
        var rows: usize = 0;
        while (try cursor.next()) |view| : (rows += view.len) {
            try dump.out.print("{{\"group\":{d},\"column\":{d},\"offset\":{d},\"physical\":{d},\"path\":{f},\"values\":[", .{ dump.group, leaf, rows, column.physical_type, json(column.path, .{}) });
            try writeValues(dump.out, view.batch, view.offset, view.len);
            try dump.out.writeAll("]}\n");
        }
        try dump.writeEnd(leaf, rows);
    }

    fn writeRows(dump: Dump, field: Field, k: usize) !void {
        var stream = try dump.open(field, 1);
        defer stream.deinit();
        var row: usize = 0;
        while (try stream.next()) |batch| : (row += 1) {
            var entries: Entries = .{ .values = .init(dump.arena) };
            try entries.add(dump.arena, batch.columns[k]);
            try dump.writeEntries(field.first + k, row, &entries);
        }
        try dump.writeEnd(field.first + k, row);
    }

    fn writeJoined(dump: Dump, field: Field, most: usize) !void {
        const joined = try dump.arena.alloc(Entries, field.leaves.len);
        for (joined) |*entries| entries.* = .{ .values = .init(dump.arena) };
        var stream = try dump.open(field, most);
        defer stream.deinit();
        while (try stream.next()) |batch| {
            for (batch.columns, joined) |view, *entries| try entries.add(dump.arena, view);
        }
        for (joined, field.first..) |*entries, leaf| try dump.writeEntries(leaf, null, entries);
    }

    fn assemble(dump: Dump, field: Field) !void {
        var stream = try dump.open(field, 65_536);
        defer stream.deinit();
        while (try stream.nextArray()) |next| {
            var array = next;
            array.release.?(&array);
        }
    }

    fn open(dump: Dump, field: Field, most: usize) !RecordBatchReader {
        return .init(dump.gpa, dump.reader, .{ .fields = &.{field.number}, .row_groups = &.{dump.group}, .max_rows = most });
    }

    fn begin(dump: Dump, leaf: usize, row: ?usize) !void {
        try dump.out.print("{{\"group\":{d},\"column\":{d}", .{ dump.group, leaf });
        if (row) |number| try dump.out.print(",\"row\":{d}", .{number});
        try dump.out.print(",\"path\":{f}", .{json(dump.reader.metadata.columns[leaf].path, .{})});
    }

    fn writeEntries(dump: Dump, leaf: usize, row: ?usize, entries: *Entries) !void {
        const column = dump.reader.metadata.columns[leaf];
        const repeated = column.max_repetition_level > 0;
        const nested = repeated or column.max_definition_level > 1;
        try dump.begin(leaf, row);
        try dump.out.print(",\"physical\":{d},\"rows\":{d},\"entries\":{d},\"nulls\":{d},\"values\":[{s}],\"definition_levels\":{f},\"repetition_levels\":{f}}}\n", .{
            column.physical_type,                                       entries.rows,                                                 entries.count, entries.nulls, entries.values.written(),
            json(if (nested) entries.definitions.items else null, .{}), json(if (repeated) entries.repetitions.items else null, .{}),
        });
    }

    fn writeEnd(dump: Dump, leaf: usize, rows: usize) !void {
        try dump.out.print("{{\"group\":{d},\"column\":{d},\"end\":{d}}}\n", .{ dump.group, leaf, rows });
    }

    fn writeError(dump: Dump, leaf: usize, err: anyerror) !void {
        try dump.begin(leaf, null);
        try dump.out.print(",\"error\":\"{t}\"}}\n", .{err});
    }

    fn writeErrors(dump: Dump, field: Field, err: anyerror) !void {
        for (field.first..field.first + field.leaves.len) |leaf| try dump.writeError(leaf, err);
    }
};

const Entries = struct {
    values: Writer.Allocating,
    rows: usize = 0,
    count: usize = 0,
    nulls: usize = 0,
    definitions: std.ArrayList(u16) = .empty,
    repetitions: std.ArrayList(u16) = .empty,

    fn add(entries: *Entries, arena: Allocator, view: zparq.ColumnView) !void {
        const batch = view.batch;
        const slot_for_each_entry = batch.max_repetition_level == 0 and batch.valueCount() == batch.len;
        const part = if (slot_for_each_entry) view else zparq.ColumnView{ .batch = batch, .offset = 0, .len = batch.len };
        const slots = if (slot_for_each_entry) view.len else batch.valueCount();
        if (slots > 0 and entries.values.written().len > 0) try entries.values.writer.writeByte(',');
        try writeValues(&entries.values.writer, batch, part.offset, slots);
        entries.rows += view.len;
        entries.count += part.len;
        entries.nulls += if (slot_for_each_entry) view.nullCount() else batch.nullCount();
        if (batch.definitionLevels()) |levels| try entries.definitions.appendSlice(arena, levels[part.offset..][0..part.len]);
        if (batch.repetitionLevels()) |levels| try entries.repetitions.appendSlice(arena, levels);
    }
};

fn writeValues(out: *Writer, batch: *const zparq.ColumnChunk, first: usize, count: usize) !void {
    for (first..first + count) |i| {
        if (i > first) try out.writeByte(',');
        if (batch.isNull(i)) {
            try out.writeAll("null");
        } else if (batch.physical_type == .boolean) {
            try out.print("\"{d}\"", .{@intFromBool(batch.boolean(i))});
        } else try out.print("\"{x}\"", .{support.valueOf(batch, i)});
    }
}
