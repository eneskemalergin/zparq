//! `dump` prints one JSON object for each leaf column of each row group, in the same form as the
//! program in `tools/peers/parquet-rs`: first the values that are not null, then the levels. A
//! value is written as hexadecimal bytes, numbers in little-endian order, and booleans as "0" or
//! "1". For a column that cannot be read, it prints the name of the error.
//!
//! By default, each field is read with its own stream. If that fails, the error counts for all
//! leaves of the field.

const std = @import("std");
const zparq = @import("zparq");

const support = @import("../support.zig");

const Allocator = std.mem.Allocator;
const Field = support.Fields.Field;
const Writer = std.Io.Writer;
const json = std.json.fmt;

pub const commands = [_]support.Command{.{ .name = "dump", .run = run, .usage =
    \\FILE [MODE]
    \\  columns      each column whole, by default
    \\  records      each column by the default reader
    \\  assembled    the errors of the fields that the default reader makes no Arrow arrays of
}};

fn run(init: std.process.Init, args: *support.Arguments, out: *Writer) !u8 {
    const path = try args.take([]const u8);
    const mode = try args.takeOr(enum { columns, records, assembled }, .columns);
    const file = try std.Io.Dir.cwd().openFile(init.io, path, .{});
    defer file.close(init.io);
    var reader = try zparq.openFile(init.gpa, init.io, file, .{});
    defer reader.deinit();

    var arena: std.heap.ArenaAllocator = .init(init.gpa);
    defer arena.deinit();
    for (0..reader.metadata.row_groups.len) |group| {
        const dump: Dump = .{ .gpa = init.gpa, .arena = arena.allocator(), .out = out, .reader = &reader, .group = group };
        if (mode == .columns) {
            for (0..reader.metadata.columns.len) |leaf| {
                _ = arena.reset(.retain_capacity);
                dump.writeColumn(leaf) catch |err| try dump.writeError(leaf, err);
            }
            continue;
        }
        var fields: support.Fields = .{ .columns = reader.metadata.columns };
        while (fields.next()) |field| {
            _ = arena.reset(.retain_capacity);
            (if (mode == .records) dump.writeRecords(field) else dump.assemble(field)) catch |err| {
                for (field.first..field.first + field.leaves.len) |leaf| try dump.writeError(leaf, err);
            };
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

    fn writeColumn(dump: Dump, leaf: usize) !void {
        var batch = try dump.reader.readColumn(dump.gpa, dump.group, leaf, .{});
        defer batch.deinit(dump.gpa);
        var entries: Entries = .init(dump.arena, dump.reader.metadata.columns[leaf]);
        try entries.add(.{ .batch = &batch, .offset = 0, .len = batch.rowCount() });
        try dump.writeEntries(leaf, &entries);
    }

    fn writeRecords(dump: Dump, field: Field) !void {
        const joined = try dump.arena.alloc(Entries, field.leaves.len);
        for (joined, field.leaves) |*entries, column| entries.* = .init(dump.arena, column);
        var stream = try dump.open(field);
        defer stream.deinit();
        while (try stream.next()) |batch| {
            for (batch.columns, joined) |view, *entries| try entries.add(view);
        }
        for (joined, field.first..) |*entries, leaf| try dump.writeEntries(leaf, entries);
    }

    fn assemble(dump: Dump, field: Field) !void {
        var stream = try dump.open(field);
        defer stream.deinit();
        while (try stream.nextArray()) |next| {
            var array = next;
            array.release.?(&array);
        }
    }

    fn open(dump: Dump, field: Field) !zparq.RecordBatchReader {
        return .init(dump.gpa, dump.reader, .{ .fields = &.{field.number}, .row_groups = &.{dump.group} });
    }

    fn begin(dump: Dump, leaf: usize) !void {
        try dump.out.print("{{\"group\":{d},\"column\":{d},\"path\":{f}", .{ dump.group, leaf, json(dump.reader.metadata.columns[leaf].path, .{}) });
    }

    fn writeEntries(dump: Dump, leaf: usize, entries: *Entries) !void {
        const column = entries.column;
        try dump.begin(leaf);
        try dump.out.print(",\"max_definition_level\":{d},\"max_repetition_level\":{d},\"values\":[{s}],\"physical\":{d},\"rows\":{d},\"definition_levels\":{f},\"repetition_levels\":{f}}}\n", .{
            column.max_definition_level, column.max_repetition_level, entries.values.written(), column.physical_type, entries.rows, json(entries.definitions.items, .{}), json(entries.repetitions.items, .{}),
        });
    }

    fn writeError(dump: Dump, leaf: usize, err: anyerror) !void {
        try dump.begin(leaf);
        try dump.out.print(",\"error\":\"{t}\"}}\n", .{err});
    }
};

const Entries = struct {
    arena: Allocator,
    column: zparq.metadata.Column,
    values: Writer.Allocating,
    rows: usize = 0,
    definitions: std.ArrayList(u16) = .empty,
    repetitions: std.ArrayList(u16) = .empty,

    fn init(arena: Allocator, column: zparq.metadata.Column) Entries {
        return .{ .arena = arena, .column = column, .values = .init(arena) };
    }

    fn add(entries: *Entries, view: zparq.ColumnView) !void {
        const batch = view.batch;
        const slot_for_each_entry = batch.max_repetition_level == 0 and batch.valueCount() == batch.len;
        const first = if (slot_for_each_entry) view.offset else 0;
        const count = if (slot_for_each_entry) view.len else batch.len;
        const slots = if (slot_for_each_entry) view.len else batch.valueCount();
        const before = entries.definitions.items.len;
        entries.rows += view.len;
        if (batch.definitionLevels()) |levels| {
            try entries.definitions.appendSlice(entries.arena, levels[first..][0..count]);
        } else if (entries.column.max_definition_level > 0) {
            for (first..first + count) |slot| try entries.definitions.append(entries.arena, @intFromBool(!batch.isNull(slot)));
        }
        if (batch.repetitionLevels()) |levels| try entries.repetitions.appendSlice(entries.arena, levels);
        var nulls: usize = 0;
        for (entries.definitions.items[before..]) |level| nulls += @intFromBool(level < entries.column.max_definition_level);
        if (nulls != if (slot_for_each_entry) view.nullCount() else batch.nullCount()) return error.WrongNullCount;
        for (first..first + slots) |slot| if (!batch.isNull(slot)) try entries.write(batch, slot);
    }

    fn write(entries: *Entries, batch: *const zparq.ColumnChunk, slot: usize) !void {
        const out = &entries.values.writer;
        if (entries.values.written().len > 0) try out.writeByte(',');
        if (batch.physical_type == .boolean) try out.print("\"{d}\"", .{@intFromBool(batch.boolean(slot))}) else try out.print("\"{x}\"", .{support.valueOf(batch, slot)});
    }
};
