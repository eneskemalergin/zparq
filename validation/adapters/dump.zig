//! Writes one JSON object per leaf column and row group for value comparisons.
//! Physical values are hexadecimal bytes, in little-endian order for numbers;
//! booleans are "0" or "1". Column errors are reported in their JSON objects.

const std = @import("std");

const zarrow = @import("zarrow");

pub fn main(init: std.process.Init) !void {
    const args = try init.minimal.args.toSlice(init.arena.allocator());
    if (args.len < 2 or args.len > 4) return error.InvalidArgument;
    const source = if (args.len > 2) args[2] else "file";
    if (!std.mem.eql(u8, source, "file") and !std.mem.eql(u8, source, "buffer")) return error.InvalidArgument;
    const streaming = args.len > 3 and std.mem.eql(u8, args[3], "stream");
    const row_streaming = args.len > 3 and std.mem.eql(u8, args[3], "rows");
    const layout = if (args.len > 3 and !streaming and !row_streaming)
        std.meta.stringToEnum(zarrow.Layout, args[3]) orelse return error.InvalidArgument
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
        try zarrow.openBuffer(allocator, buffer, .{})
    else
        try zarrow.openFile(allocator, io, file, .{});
    defer reader.deinit();
    var batch: zarrow.Batch = .{};
    defer batch.deinit(allocator);
    var buffer: [8192]u8 = undefined;
    var output = std.Io.File.stdout().writerStreaming(io, &buffer);
    const writer = &output.interface;
    for (reader.metadata.row_groups, 0..) |_, group| {
        for (reader.metadata.columns, 0..) |column, index| {
            if (row_streaming) {
                var cursor = try zarrow.RowCursor.init(&reader, group, index, .{ .max_output_bytes = 1024 * 1024 });
                defer cursor.deinit();
                var row: usize = 0;
                while (try cursor.next()) |record| {
                    try writer.print("{{\"group\":{d},\"column\":{d},\"row\":{d},\"path\":", .{ group, index, row });
                    try std.json.Stringify.value(column.path, .{}, writer);
                    try writeBatch(writer, record);
                    row += 1;
                }
                try writer.print("{{\"group\":{d},\"column\":{d},\"end\":{d}}}\n", .{ group, index, row });
                continue;
            }
            if (streaming) {
                var cursor = zarrow.ColumnCursor.init(&reader, group, index, .{ .max_rows = 4096, .max_output_bytes = 1024 * 1024 }) catch |err| {
                    try writer.print("{{\"group\":{d},\"column\":{d},\"error\":\"{s}\"}}\n", .{ group, index, @errorName(err) });
                    continue;
                };
                defer cursor.deinit();
                var row: usize = 0;
                while (try cursor.next()) |view| {
                    try writer.print("{{\"group\":{d},\"column\":{d},\"offset\":{d},\"physical\":{d},\"path\":", .{ group, index, row, @intFromEnum(column.physical_type) });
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

fn writeBatch(writer: *std.Io.Writer, batch: *const zarrow.Batch) !void {
    try writer.print(",\"physical\":{d},\"rows\":{d},\"entries\":{d},\"nulls\":{d},\"values\":[", .{
        @intFromEnum(batch.physical_type), batch.rowCount(), batch.len, batch.null_count,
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

fn writeValue(writer: *std.Io.Writer, batch: *const zarrow.Batch, index: usize) !void {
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
