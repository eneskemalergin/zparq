//! Rewrites Parquet columns, preserving their schema and nested levels.
//! Primitive inputs use page cursors; nested/logical inputs use owned leaf
//! batches. The destination must not exist. Unsupported annotations fail.

const std = @import("std");
const zarrow = @import("zarrow");
const Buffering = enum { immediate, buffered };

pub fn main(init: std.process.Init) !void {
    const args = try init.minimal.args.toSlice(init.arena.allocator());
    if (args.len < 3) return error.InvalidArgument;
    const compression = if (args.len >= 4) std.meta.stringToEnum(zarrow.Codec, args[3]) orelse return error.InvalidArgument else .uncompressed;
    if (compression != .uncompressed and compression != .gzip) return error.UnsupportedCompression;
    const buffering: Buffering = if (args.len >= 5) std.meta.stringToEnum(Buffering, args[4]) orelse return error.InvalidArgument else if (compression == .gzip) .buffered else .immediate;
    const file = try std.Io.Dir.cwd().openFile(init.io, args[1], .{});
    defer file.close(init.io);
    var reader = try zarrow.openFile(init.gpa, init.io, file, .{});
    defer reader.deinit();
    const projected = args.len > 5;
    const indices = try init.gpa.alloc(usize, if (projected) args.len - 5 else reader.metadata.columns.len);
    defer init.gpa.free(indices);
    for (indices, 0..) |*index, i| {
        index.* = if (projected) reader.findColumn(args[i + 5]) orelse return error.MissingColumn else i;
        for (indices[0..i]) |previous| if (previous == index.*) return error.InvalidArgument;
    }
    const fields = try init.gpa.alloc(zarrow.writer.Field, indices.len);
    defer init.gpa.free(fields);
    var schema_mode = false;
    for (fields, indices) |*field, index| {
        const column = reader.metadata.columns[index];
        if (column.path.len != 1 or column.max_repetition_level != 0) schema_mode = true;
        const node = reader.metadata.schema[column.node];
        var utf8 = false;
        if (node.logical_type) |logical| {
            if (logical != .string) schema_mode = true else utf8 = true;
        } else if (node.converted_type) |converted| {
            if (converted != .utf8) schema_mode = true else utf8 = true;
        }
        field.* = .{ .name = column.path[0], .physical_type = column.physical_type, .type_length = @intCast(column.type_length), .nullable = column.max_definition_level != 0, .utf8 = utf8 };
    }
    if (projected and schema_mode) return error.UnsupportedProjection;
    const discard = std.mem.eql(u8, args[2], "--discard");
    const destination = if (discard) null else try std.Io.Dir.cwd().createFile(init.io, args[2], .{ .exclusive = true });
    defer if (destination) |output| output.close(init.io);
    var buffer: [65_536]u8 = undefined;
    var sink: std.Io.File.Writer = undefined;
    var counting = std.Io.Writer.Discarding.init(&buffer);
    if (destination) |output| sink = output.writerStreaming(init.io, &buffer);
    const options: zarrow.writer.Options = .{ .compression = compression, .coalesce_pages = buffering == .buffered };
    const destination_writer = if (discard) &counting.writer else &sink.interface;
    var writer = if (schema_mode)
        try zarrow.writer.Writer.initSchema(init.gpa, destination_writer, reader.metadata.schema, options)
    else
        try zarrow.writer.Writer.init(init.gpa, destination_writer, fields, options);
    defer writer.deinit();
    for (reader.metadata.row_groups, 0..) |group, index| {
        if (group.num_rows == 0) continue;
        try writer.beginRowGroup(@intCast(group.num_rows));
        for (indices) |column| {
            if (schema_mode) {
                var batch = try reader.readColumn(init.gpa, index, column, .{});
                defer batch.deinit(init.gpa);
                try writer.appendLeaf(&batch);
            } else {
                var cursor = try zarrow.ColumnCursor.init(&reader, index, column, .{});
                defer cursor.deinit();
                while (try cursor.next()) |view| try writer.appendColumn(view);
            }
            try writer.endColumn();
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
