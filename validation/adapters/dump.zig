//! Writes one JSON object per leaf column and row group for value comparisons.
//! Physical values are hexadecimal bytes, in little-endian order for numbers;
//! booleans are "0" or "1". Column errors are reported in their JSON objects.
//!
//! The mode is the optional third argument: a layout (`spaced` or `dense`),
//! `stream` (bounded column batches), `rows` (one complete root record per
//! object, read as one record per batch), or
//! `record[:MAX_ROWS]`, which reads through the default `RecordBatchReader`
//! with at most MAX_ROWS root records per batch. A `record` object joins every
//! batch of its leaf within the row group, so it has the bytes of the `spaced`
//! object for the same leaf. A top-level field that its stream cannot read
//! reports the same error for each of its leaves.
//!
//! `assembled` writes only the errors of the top-level fields that the record
//! layout refuses when it assembles their Arrow arrays, which is what a reader
//! of records receives. Each such field reports its error for each of its
//! leaves; a field that assembles writes nothing.

const std = @import("std");

const zparq = @import("zparq");
const compat = @import("../compat.zig");

/// `args[0]` is the command name; the operands follow it.
pub fn run(init: std.process.Init, args: []const []const u8) !void {
    if (args.len < 2 or args.len > 4) return error.InvalidArgument;
    const source = if (args.len > 2) args[2] else "file";
    if (!std.mem.eql(u8, source, "file") and !std.mem.eql(u8, source, "buffer")) return error.InvalidArgument;
    const streaming = args.len > 3 and std.mem.eql(u8, args[3], "stream");
    const row_streaming = args.len > 3 and std.mem.eql(u8, args[3], "rows");
    const recording = args.len > 3 and std.mem.startsWith(u8, args[3], "record");
    const assembling = args.len > 3 and std.mem.eql(u8, args[3], "assembled");
    const record_options: zparq.RecordBatchReaderOptions = if (recording) try recordOptions(args[3]) else .{};
    const layout = if (args.len > 3 and !streaming and !row_streaming and !recording and !assembling)
        std.meta.stringToEnum(zparq.Layout, args[3]) orelse return error.InvalidArgument
    else
        .dense;
    const allocator = init.gpa;
    const io = init.io;
    const file = try std.Io.Dir.cwd().openFile(io, args[1], .{});
    defer file.close(io);
    const bytes = if (std.mem.eql(u8, source, "buffer"))
        try std.Io.Dir.cwd().readFileAlloc(io, args[1], allocator, .unlimited)
    else
        null;
    defer if (bytes) |owned| allocator.free(owned);
    var reader = if (bytes) |buffer|
        try zparq.openBuffer(allocator, buffer, .{})
    else
        try zparq.openFile(allocator, io, file, .{});
    defer reader.deinit();
    var batch: zparq.ColumnChunk = .{};
    defer batch.deinit(allocator);
    var buffer: [8192]u8 = undefined;
    var output = std.Io.File.stdout().writerStreaming(io, &buffer);
    const writer = &output.interface;
    for (reader.metadata.row_groups, 0..) |_, group| {
        if (assembling) {
            try writeAssemblyErrors(allocator, writer, &reader, group);
            continue;
        }
        if (recording) {
            try writeRecordGroup(allocator, writer, &reader, group, record_options);
            continue;
        }
        if (row_streaming) {
            try writeRowRecords(allocator, writer, &reader, group);
            continue;
        }
        for (reader.metadata.columns, 0..) |column, index| {
            if (streaming) {
                var cursor = zparq.ColumnCursor.init(&reader, group, index, .{ .max_rows = 4096, .max_output_bytes = 1024 * 1024 }) catch |err| {
                    try writer.print("{{\"group\":{d},\"column\":{d},\"error\":\"{s}\"}}\n", .{ group, index, @errorName(err) });
                    continue;
                };
                defer cursor.deinit();
                var row: usize = 0;
                while (try cursor.next()) |view| {
                    try writer.print("{{\"group\":{d},\"column\":{d},\"offset\":{d},\"physical\":{d},\"path\":", .{ group, index, row, compat.enumToInt(column.physical_type) });
                    try std.json.Stringify.value(column.path, .{}, writer);
                    try writer.writeAll(",\"values\":[");
                    for (0..view.len) |i| {
                        if (i != 0) try writer.writeByte(',');
                        if (view.isNull(i)) try writer.writeAll("null") else try writeValue(writer, view.batch, view.offset + i);
                    }
                    try writer.writeAll("]}\n");
                    row += view.len;
                }
                try writer.print("{{\"group\":{d},\"column\":{d},\"end\":{d}}}\n", .{ group, index, row });
                continue;
            }
            try writer.print("{{\"group\":{d},\"column\":{d},\"path\":", .{ group, index });
            try std.json.Stringify.value(column.path, .{}, writer);
            reader.readColumnInto(allocator, group, index, .{ .layout = layout }, &batch) catch |err| {
                try writer.print(",\"error\":\"{s}\"}}\n", .{@errorName(err)});
                continue;
            };
            try writeBatch(writer, &batch);
        }
    }
    try writer.flush();
}

/// Writes the root records of one row group, leaf by leaf: each leaf's objects
/// in row order, then its end object. A top-level field's stream returns all of
/// its leaves together, so every leaf reads its own stream of one record per
/// batch, and writes the view of its leaf.
fn writeRowRecords(allocator: std.mem.Allocator, writer: *std.Io.Writer, reader: *const zparq.Reader, group: usize) !void {
    const columns = reader.metadata.columns;
    const groups = [_]usize{group};
    var first: usize = 0;
    var field: usize = 0;
    while (first < columns.len) : (field += 1) {
        const end = fieldEnd(columns, first);
        const fields = [_]usize{field};
        for (first..end) |index| {
            var stream = try zparq.RecordBatchReader.init(allocator, reader, .{ .fields = &fields, .row_groups = &groups, .max_rows = 1 });
            defer stream.deinit();
            var row: usize = 0;
            while (try stream.next()) |batch| {
                try writeRowRecord(writer, group, index, row, columns[index], batch.columns[index - first]);
                row += 1;
            }
            try writer.print("{{\"group\":{d},\"column\":{d},\"end\":{d}}}\n", .{ group, index, row });
        }
        first = end;
    }
}

/// Writes one root record of leaf `index`: the batch of a repeated leaf, or the
/// one entry of a flat leaf's view.
fn writeRowRecord(writer: *std.Io.Writer, group: usize, index: usize, row: usize, column: zparq.metadata.Column, view: zparq.ColumnView) !void {
    try writer.print("{{\"group\":{d},\"column\":{d},\"row\":{d},\"path\":", .{ group, index, row });
    try std.json.Stringify.value(column.path, .{}, writer);
    if (view.batch.max_repetition_level != 0) return writeBatch(writer, view.batch);
    // A flat leaf has one value slot per entry, so the entry's value is its slot.
    const batch = view.batch;
    const definition: u16 = if (batch.definitionLevels()) |levels| levels[view.offset] else if (batch.max_definition_level == 0) 0 else @intFromBool(!batch.isNull(view.offset));
    try writer.print(",\"physical\":{d},\"rows\":1,\"entries\":1,\"nulls\":{d},\"values\":[", .{
        compat.enumToInt(batch.physical_type), @intFromBool(definition != batch.max_definition_level),
    });
    if (batch.isNull(view.offset)) try writer.writeAll("null") else try writeValue(writer, batch, view.offset);
    try writer.writeAll("],\"definition_levels\":");
    if (batch.max_definition_level > 1) try writer.print("[{d}]", .{definition}) else try writer.writeAll("null");
    try writer.writeAll(",\"repetition_levels\":null}\n");
}

/// Parses `record` or `record:MAX_ROWS`.
fn recordOptions(mode: []const u8) error{InvalidArgument}!zparq.RecordBatchReaderOptions {
    var options: zparq.RecordBatchReaderOptions = .{};
    const rest = mode["record".len..];
    if (rest.len == 0) return options;
    if (rest[0] != ':') return error.InvalidArgument;
    options.max_rows = std.fmt.parseInt(usize, rest[1..], 10) catch return error.InvalidArgument;
    return options;
}

/// Writes the objects of one row group read through `RecordBatchReader`. Each
/// top-level field has its own stream, so a field that fails reports its error
/// for its own leaves only and the other fields still compare. Every batch is
/// appended to its leaf, so each leaf's object holds the values, levels, and
/// counts that its whole-column object holds.
fn writeRecordGroup(allocator: std.mem.Allocator, writer: *std.Io.Writer, reader: *const zparq.Reader, group: usize, options: zparq.RecordBatchReaderOptions) !void {
    const columns = reader.metadata.columns;
    const leaves = try allocator.alloc(Leaf, columns.len);
    defer allocator.free(leaves);
    for (leaves, columns) |*leaf, column| leaf.* = Leaf.init(allocator, column);
    defer for (leaves) |*leaf| leaf.deinit(allocator);

    const groups = [_]usize{group};
    var selected = options;
    selected.row_groups = &groups;
    var first: usize = 0;
    var field: usize = 0;
    while (first < columns.len) : (field += 1) {
        const end = fieldEnd(columns, first);
        const fields = [_]usize{field};
        selected.fields = &fields;
        if (readField(allocator, reader, selected, leaves[first..end])) |_| {
            for (leaves[first..end], columns[first..end], first..end) |*leaf, column, index| try leaf.write(writer, group, index, column);
        } else |err| {
            try writeGroupError(writer, group, columns[first..end], first, err);
        }
        first = end;
    }
}

/// Appends every batch of one top-level field to that field's leaves.
fn readField(allocator: std.mem.Allocator, reader: *const zparq.Reader, options: zparq.RecordBatchReaderOptions, leaves: []Leaf) !void {
    var stream = try zparq.RecordBatchReader.init(allocator, reader, options);
    defer stream.deinit();
    while (try stream.next()) |batch| {
        if (batch.columns.len != leaves.len) return error.LeafCountMismatch;
        for (batch.columns, leaves) |view, *leaf| try leaf.append(allocator, view);
    }
}

/// Writes the errors of the top-level fields of one row group that the record
/// layout refuses when it assembles their arrays. Each field is assembled alone.
fn writeAssemblyErrors(allocator: std.mem.Allocator, writer: *std.Io.Writer, reader: *const zparq.Reader, group: usize) !void {
    const columns = reader.metadata.columns;
    const groups = [_]usize{group};
    var first: usize = 0;
    var field: usize = 0;
    while (first < columns.len) : (field += 1) {
        const end = fieldEnd(columns, first);
        const fields = [_]usize{field};
        assembleField(allocator, reader, .{ .fields = &fields, .row_groups = &groups }) catch |err| {
            try writeGroupError(writer, group, columns[first..end], first, err);
        };
        first = end;
    }
}

/// Reads one top-level field through its own record stream and assembles every
/// array of it, releasing each one.
fn assembleField(allocator: std.mem.Allocator, reader: *const zparq.Reader, options: zparq.RecordBatchReaderOptions) !void {
    var stream = try zparq.RecordBatchReader.init(allocator, reader, options);
    defer stream.deinit();
    while (try stream.nextArray()) |assembled| {
        var array = assembled;
        if (array.release) |release| release(&array);
    }
}

/// The index after the last leaf of the top-level field that starts at leaf
/// `first`. Leaves are in schema order, and a field's leaves share its first
/// path name.
fn fieldEnd(columns: []const zparq.metadata.Column, first: usize) usize {
    var end = first + 1;
    while (end < columns.len and std.mem.eql(u8, columns[end].path[0], columns[first].path[0])) : (end += 1) {}
    return end;
}

fn writeGroupError(writer: *std.Io.Writer, group: usize, columns: []const zparq.metadata.Column, first: usize, err: anyerror) !void {
    for (columns, first..) |column, index| {
        try writer.print("{{\"group\":{d},\"column\":{d},\"path\":", .{ group, index });
        try std.json.Stringify.value(column.path, .{}, writer);
        try writer.print(",\"error\":\"{s}\"}}\n", .{@errorName(err)});
    }
}

/// One leaf of a row group, with its values written in spaced layout as they
/// arrive. The counts are totals over every batch.
const Leaf = struct {
    /// Level entries are written when the leaf is nested, and repetition
    /// levels when it is repeated: the same rule `ColumnChunk.definitionLevels` uses.
    nested: bool,
    repeated: bool,
    values: std.Io.Writer.Allocating,
    /// Value slots written so far; a comma precedes every slot after the first.
    slots: usize = 0,
    rows: usize = 0,
    entries: usize = 0,
    nulls: usize = 0,
    definitions: std.ArrayList(u16) = .empty,
    repetitions: std.ArrayList(u16) = .empty,

    fn init(allocator: std.mem.Allocator, column: zparq.metadata.Column) Leaf {
        return .{
            .nested = column.max_definition_level > 1 or column.max_repetition_level > 0,
            .repeated = column.max_repetition_level > 0,
            .values = .init(allocator),
        };
    }

    fn deinit(leaf: *Leaf, allocator: std.mem.Allocator) void {
        leaf.values.deinit();
        leaf.definitions.deinit(allocator);
        leaf.repetitions.deinit(allocator);
        leaf.* = undefined;
    }

    /// A repeated leaf's batch holds its own level entries and rows. A flat
    /// leaf's view is a row range of the batch that holds it.
    fn append(leaf: *Leaf, allocator: std.mem.Allocator, view: zparq.ColumnView) !void {
        const batch = view.batch;
        if (leaf.repeated) {
            for (0..batch.valueCount()) |i| try leaf.appendSlot(batch, i);
            leaf.rows += batch.rowCount();
            leaf.entries += batch.len;
            leaf.nulls += batch.null_entries;
            try leaf.definitions.appendSlice(allocator, batch.definitionLevels() orelse return error.MissingLevels);
            try leaf.repetitions.appendSlice(allocator, batch.repetitionLevels() orelse return error.MissingLevels);
            return;
        }
        for (0..view.len) |i| {
            try leaf.appendSlot(batch, view.offset + i);
            if (view.isNull(i)) leaf.nulls += 1;
        }
        leaf.rows += view.len;
        leaf.entries += view.len;
        if (leaf.nested) {
            const levels = batch.definitionLevels() orelse return error.MissingLevels;
            try leaf.definitions.appendSlice(allocator, levels[view.offset..][0..view.len]);
        }
    }

    fn appendSlot(leaf: *Leaf, batch: *const zparq.ColumnChunk, index: usize) !void {
        if (leaf.slots != 0) try leaf.values.writer.writeByte(',');
        leaf.slots += 1;
        if (batch.isNull(index)) try leaf.values.writer.writeAll("null") else try writeValue(&leaf.values.writer, batch, index);
    }

    fn write(leaf: *Leaf, writer: *std.Io.Writer, group: usize, index: usize, column: zparq.metadata.Column) !void {
        try writer.print("{{\"group\":{d},\"column\":{d},\"path\":", .{ group, index });
        try std.json.Stringify.value(column.path, .{}, writer);
        try writer.print(",\"physical\":{d},\"rows\":{d},\"entries\":{d},\"nulls\":{d},\"values\":[", .{
            compat.enumToInt(column.physical_type), leaf.rows, leaf.entries, leaf.nulls,
        });
        try writer.writeAll(leaf.values.written());
        try writer.writeAll("],\"definition_levels\":");
        try std.json.Stringify.value(if (leaf.nested) leaf.definitions.items else null, .{}, writer);
        try writer.writeAll(",\"repetition_levels\":");
        try std.json.Stringify.value(if (leaf.repeated) leaf.repetitions.items else null, .{}, writer);
        try writer.writeAll("}\n");
    }
};

fn writeBatch(writer: *std.Io.Writer, batch: *const zparq.ColumnChunk) !void {
    try writer.print(",\"physical\":{d},\"rows\":{d},\"entries\":{d},\"nulls\":{d},\"values\":[", .{
        compat.enumToInt(batch.physical_type), batch.rowCount(), batch.len, batch.null_entries,
    });
    for (0..batch.valueCount()) |i| {
        if (i != 0) try writer.writeByte(',');
        if (batch.isNull(i)) try writer.writeAll("null") else try writeValue(writer, batch, i);
    }
    try writer.writeAll("],\"definition_levels\":");
    try std.json.Stringify.value(batch.definitionLevels(), .{}, writer);
    try writer.writeAll(",\"repetition_levels\":");
    try std.json.Stringify.value(batch.repetitionLevels(), .{}, writer);
    try writer.writeAll("}\n");
}

fn writeValue(writer: *std.Io.Writer, batch: *const zparq.ColumnChunk, index: usize) !void {
    var buffer: [12]u8 = undefined;
    const bytes: []const u8 = switch (batch.physical_type) {
        .boolean => return writer.print("\"{d}\"", .{@intFromBool(batch.boolean(index))}),
        .byte_array, .fixed_len_byte_array => batch.byteArray(index),
        .int96 => &(try batch.values([12]u8))[index],
        .int32 => blk: {
            std.mem.writeInt(u32, buffer[0..4], @bitCast((try batch.values(i32))[index]), .little);
            break :blk buffer[0..4];
        },
        .int64 => blk: {
            std.mem.writeInt(u64, buffer[0..8], @bitCast((try batch.values(i64))[index]), .little);
            break :blk buffer[0..8];
        },
        .float => blk: {
            std.mem.writeInt(u32, buffer[0..4], @bitCast((try batch.values(f32))[index]), .little);
            break :blk buffer[0..4];
        },
        .double => blk: {
            std.mem.writeInt(u64, buffer[0..8], @bitCast((try batch.values(f64))[index]), .little);
            break :blk buffer[0..8];
        },
        _ => return error.UnsupportedPhysicalType,
    };
    try writer.writeByte('"');
    for (bytes) |byte| try writer.print("{x:0>2}", .{byte});
    try writer.writeByte('"');
}
