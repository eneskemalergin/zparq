//! Rewrites Parquet columns, preserving their schema and nested levels.
//! Primitive inputs use page cursors; nested/logical inputs use owned leaf
//! batches. The destination must not exist. Unsupported annotations fail.
//!
//! Flags, anywhere after the program name: `--page-v2` writes data page v2,
//! `--level N` sets the Zstd level or Brotli quality, `--name=value` options
//! set the dictionary encoding, the bounds, and the statistics and page index
//! switches (see `parseOption`), and `--annotate=NAME:KIND` gives a byte-array
//! column the JSON, ENUM, or BSON annotation (`json`, `enum`, or `bson`).

const std = @import("std");
const zparq = @import("zparq");
const annotation = @import("annotation.zig");
const Buffering = enum { immediate, buffered };

/// One `--annotate` option: the column's name and the annotation it takes.
const Annotation = struct { name: []const u8, logical: zparq.LogicalType };

fn parseAnnotation(text: []const u8) !Annotation {
    const colon = std.mem.indexOfScalar(u8, text, ':') orelse return error.InvalidArgument;
    const kind = text[colon + 1 ..];
    const logical: zparq.LogicalType = if (std.mem.eql(u8, kind, "json"))
        .json
    else if (std.mem.eql(u8, kind, "enum"))
        .@"enum"
    else if (std.mem.eql(u8, kind, "bson"))
        .bson
    else
        return error.InvalidArgument;
    return .{ .name = text[0..colon], .logical = logical };
}

/// `on` or `off`, for the switches of the writer.
fn parseSwitch(value: []const u8) !bool {
    if (std.mem.eql(u8, value, "on")) return true;
    if (std.mem.eql(u8, value, "off")) return false;
    return error.InvalidArgument;
}

/// Applies one `--name=value` option. `dictionary` takes off, byte_arrays, all, or
/// auto; `dictionary-bytes` takes the dictionary page bound in bytes, and `page-rows`
/// the most rows of a page; `integer`, `byte-array`, `float`, `fixed-len`, and
/// `boolean` take the value encodings of the writer's `Encodings`, spelled as their
/// enum names; `truncate-bounds` and `max-bound-bytes` take the writer's byte-array
/// bound limits in bytes, and `statistics` and `page-index` take `on` or `off`.
fn parseOption(options: *zparq.writer.WriterOptions, arg: []const u8) !void {
    const eq = std.mem.indexOfScalar(u8, arg, '=') orelse return error.InvalidArgument;
    const name = arg[2..eq];
    const value = arg[eq + 1 ..];
    if (std.mem.eql(u8, name, "dictionary")) {
        options.dictionary = std.meta.stringToEnum(zparq.writer.DictionaryPolicy, value) orelse return error.InvalidArgument;
    } else if (std.mem.eql(u8, name, "dictionary-bytes")) {
        options.max_dictionary_page_bytes = std.fmt.parseInt(usize, value, 10) catch return error.InvalidArgument;
    } else if (std.mem.eql(u8, name, "page-rows")) {
        options.max_page_rows = std.fmt.parseInt(usize, value, 10) catch return error.InvalidArgument;
    } else if (std.mem.eql(u8, name, "statistics")) {
        options.statistics = try parseSwitch(value);
    } else if (std.mem.eql(u8, name, "page-index")) {
        options.page_index = try parseSwitch(value);
    } else if (std.mem.eql(u8, name, "truncate-bounds")) {
        options.truncate_bounds = std.fmt.parseInt(usize, value, 10) catch return error.InvalidArgument;
    } else if (std.mem.eql(u8, name, "max-bound-bytes")) {
        options.max_bound_bytes = std.fmt.parseInt(usize, value, 10) catch return error.InvalidArgument;
    } else if (std.mem.eql(u8, name, "integer")) {
        options.encodings.integer = std.meta.stringToEnum(zparq.writer.IntegerEncoding, value) orelse return error.InvalidArgument;
    } else if (std.mem.eql(u8, name, "byte-array")) {
        options.encodings.byte_array = std.meta.stringToEnum(zparq.writer.ByteArrayEncoding, value) orelse return error.InvalidArgument;
    } else if (std.mem.eql(u8, name, "float")) {
        options.encodings.float = std.meta.stringToEnum(zparq.writer.FloatEncoding, value) orelse return error.InvalidArgument;
    } else if (std.mem.eql(u8, name, "fixed-len")) {
        options.encodings.fixed_len_byte_array = std.meta.stringToEnum(zparq.writer.FixedLenEncoding, value) orelse return error.InvalidArgument;
    } else if (std.mem.eql(u8, name, "boolean")) {
        options.encodings.boolean = std.meta.stringToEnum(zparq.writer.BooleanEncoding, value) orelse return error.InvalidArgument;
    } else return error.InvalidArgument;
}

/// `raw_args[0]` is the command name; the operands follow it.
pub fn run(init: std.process.Init, raw_args: []const []const u8) !void {
    var operands: std.ArrayList([]const u8) = .empty;
    defer operands.deinit(init.gpa);
    var annotations: std.ArrayList(Annotation) = .empty;
    defer annotations.deinit(init.gpa);
    var options: zparq.writer.WriterOptions = .{};
    var level: ?i32 = null;
    var expect_level = false;
    try operands.append(init.gpa, raw_args[0]);
    for (raw_args[1..]) |arg| {
        if (expect_level) {
            level = std.fmt.parseInt(i32, arg, 10) catch return error.InvalidArgument;
            expect_level = false;
        } else if (std.mem.eql(u8, arg, "--page-v2")) {
            options.page_version = .v2;
        } else if (std.mem.eql(u8, arg, "--level")) {
            expect_level = true;
        } else if (std.mem.startsWith(u8, arg, "--annotate=")) {
            try annotations.append(init.gpa, try parseAnnotation(arg["--annotate=".len..]));
        } else if (std.mem.startsWith(u8, arg, "--") and std.mem.indexOfScalar(u8, arg, '=') != null) {
            try parseOption(&options, arg);
        } else {
            try operands.append(init.gpa, arg);
        }
    }
    if (expect_level) return error.InvalidArgument;
    const args = operands.items;
    if (args.len < 3) return error.InvalidArgument;
    const compression = if (args.len >= 4) std.meta.stringToEnum(zparq.Codec, args[3]) orelse return error.InvalidArgument else .uncompressed;
    const buffering: Buffering = if (args.len >= 5) std.meta.stringToEnum(Buffering, args[4]) orelse return error.InvalidArgument else if (compression != .uncompressed) .buffered else .immediate;
    const file = try std.Io.Dir.cwd().openFile(init.io, args[1], .{});
    defer file.close(init.io);
    var reader = try zparq.openFile(init.gpa, init.io, file, .{});
    defer reader.deinit();
    const projected = args.len > 5;
    const indices = try init.gpa.alloc(usize, if (projected) args.len - 5 else reader.metadata.columns.len);
    defer init.gpa.free(indices);
    for (indices, 0..) |*index, i| {
        index.* = if (projected) reader.findColumn(args[i + 5]) orelse return error.MissingColumn else i;
        for (indices[0..i]) |previous| if (previous == index.*) return error.InvalidArgument;
    }
    const fields = try init.gpa.alloc(zparq.writer.Field, indices.len);
    defer init.gpa.free(fields);
    var schema_mode = false;
    for (fields, indices) |*field, index| {
        const column = reader.metadata.columns[index];
        if (column.path.len != 1 or column.max_repetition_level != 0) schema_mode = true;
        const text = annotation.annotation(reader.metadata.schema[column.node]);
        if (text == .other) schema_mode = true;
        field.* = .{ .name = column.path[0], .physical_type = column.physical_type, .type_length = @intCast(column.type_length), .nullable = column.max_definition_level != 0, .utf8 = text == .text };
    }
    if (annotations.items.len > 0) schema_mode = true;
    if (projected and schema_mode) return error.UnsupportedProjection;
    const discard = std.mem.eql(u8, args[2], "--discard");
    const destination = if (discard) null else try std.Io.Dir.cwd().createFile(init.io, args[2], .{ .exclusive = true });
    defer if (destination) |output| output.close(init.io);
    var buffer: [65_536]u8 = undefined;
    var sink: std.Io.File.Writer = undefined;
    var counting = std.Io.Writer.Discarding.init(&buffer);
    if (destination) |output| sink = output.writerStreaming(init.io, &buffer);
    options.compression = compression;
    options.compression_level = level;
    options.coalesce_pages = buffering == .buffered;
    const destination_writer = if (discard) &counting.writer else &sink.interface;
    // The writer borrows these nodes until it is destroyed, so they are freed after it.
    const nodes = try init.gpa.dupe(zparq.metadata.SchemaNode, reader.metadata.schema);
    defer init.gpa.free(nodes);
    for (annotations.items) |item| {
        const node = for (nodes) |*candidate| {
            if (std.mem.eql(u8, candidate.name, item.name)) break candidate;
        } else return error.MissingColumn;
        node.logical_type = item.logical;
        node.converted_type = null;
    }
    var writer = if (schema_mode)
        try zparq.writer.Writer.initSchema(init.gpa, destination_writer, nodes, options)
    else
        try zparq.writer.Writer.init(init.gpa, destination_writer, fields, options);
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
                var cursor = try zparq.ColumnCursor.init(&reader, index, column, .{});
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
