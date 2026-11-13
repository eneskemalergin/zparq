//! Feeds small aligned primitive batches into a buffered Parquet writer.
//! Input row groups are decoded once; output group size is independent of the
//! input grouping and append size. Existing destinations are refused.

const std = @import("std");
const zparq = @import("zparq");
const annotation = @import("annotation.zig");

/// `args[0]` is the command name; the operands follow it.
pub fn run(init: std.process.Init, args: []const []const u8) !void {
    if (args.len != 6) return error.InvalidArgument;
    const compression = std.meta.stringToEnum(zparq.Codec, args[3]) orelse return error.InvalidArgument;
    if (compression != .uncompressed and compression != .gzip) return error.UnsupportedCompression;
    const batch_rows = try std.fmt.parseInt(usize, args[4], 10);
    const group_rows = try std.fmt.parseInt(usize, args[5], 10);
    if (batch_rows == 0 or group_rows == 0 or group_rows > std.math.maxInt(u32)) return error.InvalidArgument;
    const file = try std.Io.Dir.cwd().openFile(init.io, args[1], .{});
    defer file.close(init.io);
    var reader = try zparq.openFile(init.gpa, init.io, file, .{});
    defer reader.deinit();
    const fields = try init.gpa.alloc(zparq.writer.Field, reader.metadata.columns.len);
    defer init.gpa.free(fields);
    const batches = try init.gpa.alloc(zparq.ColumnChunk, fields.len);
    @memset(batches, .{});
    defer {
        for (batches) |*batch| batch.deinit(init.gpa);
        init.gpa.free(batches);
    }
    const views = try init.gpa.alloc(zparq.ColumnView, fields.len);
    defer init.gpa.free(views);
    for (fields, reader.metadata.columns) |*field, column| {
        if (column.path.len != 1 or column.max_repetition_level != 0) return error.UnsupportedNesting;
        const text = annotation.annotation(reader.metadata.schema[column.node]);
        if (text == .other) return error.UnsupportedLogicalType;
        field.* = .{ .name = column.path[0], .physical_type = column.physical_type, .type_length = if (column.physical_type == .fixed_len_byte_array) @intCast(column.type_length) else 0, .nullable = column.max_definition_level != 0, .utf8 = text == .text };
    }
    const discard = std.mem.eql(u8, args[2], "--discard");
    const destination = if (discard) null else try std.Io.Dir.cwd().createFile(init.io, args[2], .{ .exclusive = true });
    defer if (destination) |output| output.close(init.io);
    var buffer: [65_536]u8 = undefined;
    var sink: std.Io.File.Writer = undefined;
    var counting = std.Io.Writer.Discarding.init(&buffer);
    if (destination) |output| sink = output.writerStreaming(init.io, &buffer);
    var writer = try zparq.writer.BufferedWriter.init(init.gpa, if (discard) &counting.writer else &sink.interface, fields, .{ .max_group_rows = group_rows, .writer = .{ .compression = compression } });
    defer writer.deinit();
    for (reader.metadata.row_groups, 0..) |group, index| {
        for (batches, 0..) |*batch, column| try reader.readColumnInto(init.gpa, index, column, .{}, batch);
        var offset: usize = 0;
        const rows: usize = @intCast(group.num_rows);
        while (offset < rows) {
            const count = @min(batch_rows, rows - offset);
            for (views, batches) |*view, *batch| view.* = .{ .batch = batch, .offset = offset, .len = count };
            try writer.writeBatch(views);
            offset += count;
        }
    }
    try writer.finish();
    if (discard) {
        var text: [128]u8 = undefined;
        var stdout = std.Io.File.stdout().writerStreaming(init.io, &text);
        try stdout.interface.print("rows={d} bytes={d}\n", .{ reader.metadata.num_rows, counting.fullCount() });
        try stdout.interface.flush();
    }
}
