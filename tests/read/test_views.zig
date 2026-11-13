//! View output of byte-array fields: the same values as plain output, the view
//! layout of each exported array (inline and referenced values, nulls, the data
//! buffer and its size), the schema formats, the lifetimes, and the options that
//! refuse a field.

const std = @import("std");
const zparq = @import("zparq");
const support = @import("../support.zig");
const gpa = std.testing.allocator;

const Arrow = zparq.arrow;

/// Bytes of one view, and the longest value a view holds inline: the layout the module documents.
const view_bytes = 16;
const view_inline_max = 12;

/// Column `s` of the test file: a nullable UTF-8 column. Its values cover the
/// empty string, the inline limit (12 bytes) and one byte past it, multi-byte
/// characters, and a null group of rows 8 to 11.
const strings = [_]?[]const u8{
    "",
    null,
    "abc",
    "abcdefghijkl",
    "abcdefghijklm",
    "h\u{e9}llo w\u{f6}rld \u{2713} \u{65e5}\u{672c}\u{8a9e}",
    null,
    "x",
    null,
    null,
    null,
    null,
};

/// Column `b` of the test file: a required binary column of lengths 0 to 16.
const blob = [_]u8{ 0, 0xff, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16 };
const rows = strings.len;

fn stringColumn(allocator: std.mem.Allocator) !zparq.ColumnChunk {
    var batch: zparq.ColumnChunk = .{ .physical_type = .byte_array, .max_definition_level = 1, .len = rows, .value_count = rows, .row_count = rows };
    errdefer batch.deinit(allocator);
    try batch.validity_bits.appendNTimes(allocator, 0, (rows + 7) / 8);
    try batch.offsets.append(allocator, 0);
    var nulls: usize = 0;
    for (strings, 0..) |maybe, i| {
        if (maybe) |value| {
            batch.validity_bits.items[i / 8] |= @as(u8, 1) << @intCast(i % 8);
            try batch.bytes.appendSlice(allocator, value);
        } else {
            nulls += 1;
        }
        try batch.offsets.append(allocator, @intCast(batch.bytes.items.len));
    }
    batch.null_slots = nulls;
    batch.null_entries = nulls;
    return batch;
}

fn binaryColumn(allocator: std.mem.Allocator) !zparq.ColumnChunk {
    var batch: zparq.ColumnChunk = .{ .physical_type = .byte_array, .len = rows, .value_count = rows, .row_count = rows };
    errdefer batch.deinit(allocator);
    try batch.offsets.append(allocator, 0);
    for (0..rows) |i| {
        try batch.bytes.appendSlice(allocator, blob[0 .. (i * 5) % 17]);
        try batch.offsets.append(allocator, @intCast(batch.bytes.items.len));
    }
    return batch;
}

/// Writes the test file in row groups of four rows.
fn writeFile(allocator: std.mem.Allocator, output: *std.Io.Writer.Allocating) !void {
    var text = try stringColumn(allocator);
    defer text.deinit(allocator);
    var blobs = try binaryColumn(allocator);
    defer blobs.deinit(allocator);
    const fields = [_]zparq.writer.Field{
        .{ .name = "s", .physical_type = .byte_array, .utf8 = true },
        .{ .name = "b", .physical_type = .byte_array, .nullable = false },
    };
    var writer = try zparq.writer.BufferedWriter.init(allocator, &output.writer, &fields, .{ .max_group_rows = 4 });
    defer writer.deinit();
    var views = [_]zparq.ColumnView{ .{ .batch = &text, .offset = 0, .len = rows }, .{ .batch = &blobs, .offset = 0, .len = rows } };
    try writer.writeBatch(&views);
    try writer.finish();
}

/// The bytes of row `row` of a view array, read as the layout says: an inline
/// value, or a reference to data buffer 0 at its offset. A referenced value
/// lies in the data buffer, whose size the sizes buffer gives, and repeats its
/// first four bytes in the view.
fn viewValue(array: *const Arrow.Array, row: usize) ![]const u8 {
    const buffers = array.buffers.?;
    const views: [*]const u8 = @ptrCast(buffers[1].?);
    const view = views[row * view_bytes ..][0..view_bytes];
    const len: usize = @intCast(std.mem.readInt(i32, view[0..4], .little));
    if (len <= view_inline_max) return view[4 .. 4 + len];
    try std.testing.expectEqual(@as(i32, 0), std.mem.readInt(i32, view[8..12], .little));
    const offset: usize = @intCast(std.mem.readInt(i32, view[12..16], .little));
    const sizes: [*]const i64 = @ptrCast(@alignCast(buffers[3].?));
    try std.testing.expect(offset + len <= sizes[0]);
    const data: [*]const u8 = @ptrCast(buffers[2].?);
    const value = data[offset..][0..len];
    try std.testing.expectEqualSlices(u8, value[0..4], view[4..8]);
    return value;
}

/// Appends the canonical form of every row of one exported child: a 0 byte for
/// a null, or a 1 byte, the u32 length, and the bytes of the value. A view
/// child has four buffers and a `vu` or `vz` format; a plain child has three.
fn appendExported(list: *std.ArrayList(u8), allocator: std.mem.Allocator, array: *const Arrow.Array, schema: *const Arrow.Schema) !void {
    const format = std.mem.span(schema.format.?);
    const is_view = std.mem.eql(u8, format, "vu") or std.mem.eql(u8, format, "vz");
    try std.testing.expectEqual(@as(i64, if (is_view) 4 else 3), array.n_buffers);
    const buffers = array.buffers.?;
    for (0..@intCast(array.length)) |row| {
        if (buffers[0]) |raw| {
            const validity: [*]const u8 = @ptrCast(raw);
            if ((validity[row >> 3] >> @intCast(row & 7)) & 1 == 0) {
                try list.append(allocator, 0);
                continue;
            }
        }
        const value: []const u8 = if (is_view) try viewValue(array, row) else blk: {
            const offsets: [*]align(1) const i32 = @ptrCast(buffers[1].?);
            const start: usize = @intCast(offsets[row]);
            const end: usize = @intCast(offsets[row + 1]);
            if (start == end) break :blk &.{};
            const data: [*]const u8 = @ptrCast(buffers[2].?);
            break :blk data[start..end];
        };
        try list.append(allocator, 1);
        try list.appendSlice(allocator, &std.mem.toBytes(@as(u32, @intCast(value.len))));
        try list.appendSlice(allocator, value);
    }
}

/// Exports every batch of `reader` under `options` and appends the canonical
/// rows of each of the two fields to `lists`.
fn collect(allocator: std.mem.Allocator, reader: *zparq.Reader, options: zparq.RecordBatchReaderOptions, lists: *[2]std.ArrayList(u8)) !void {
    var stream = try zparq.RecordBatchReader.init(allocator, reader, options);
    defer stream.deinit();
    var schema = try stream.arrowSchema();
    defer schema.release.?(&schema);
    while (try stream.nextArray()) |next| {
        var array = next;
        defer if (array.release) |release| release(&array);
        for (lists, 0..) |*list, field| try appendExported(list, allocator, array.children.?[field], schema.children.?[field]);
    }
}

test "[unit] - [view output]: view arrays carry the plain values in row order" {
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    try writeFile(gpa, &output);
    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    const limits = [_]struct { rows: usize, bytes: usize }{
        .{ .rows = 65_536, .bytes = 8 * 1024 * 1024 },
        .{ .rows = 5, .bytes = 8 * 1024 * 1024 },
        .{ .rows = 65_536, .bytes = 96 },
    };
    for (limits) |limit| {
        var plain: [2]std.ArrayList(u8) = @splat(.empty);
        defer for (&plain) |*list| list.deinit(gpa);
        var views: [2]std.ArrayList(u8) = @splat(.empty);
        defer for (&views) |*list| list.deinit(gpa);
        try collect(gpa, &reader, .{ .fields = &.{ 0, 1 }, .max_rows = limit.rows, .max_output_bytes = limit.bytes }, &plain);
        try collect(gpa, &reader, .{ .fields = &.{ 0, 1 }, .max_rows = limit.rows, .max_output_bytes = limit.bytes, .view_fields = &.{ 0, 1 } }, &views);
        try std.testing.expect(views[0].items.len > 0);
        for (plain, views) |expected, actual| try std.testing.expectEqualSlices(u8, expected.items, actual.items);
    }
}

test "[unit] - [view output]: the exported schema is a view of the value type" {
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    try writeFile(gpa, &output);
    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    var stream = try zparq.RecordBatchReader.init(gpa, &reader, .{ .view_fields = &.{ 0, 1 } });
    defer stream.deinit();
    var schema = try stream.arrowSchema();
    defer schema.release.?(&schema);
    const children = schema.children.?[0..@intCast(schema.n_children)];
    try std.testing.expectEqualStrings("vu", std.mem.span(children[0].format.?));
    try std.testing.expect(children[0].dictionary == null);
    try std.testing.expectEqualStrings("vz", std.mem.span(children[1].format.?));
    try std.testing.expect(children[1].dictionary == null);
}

test "[unit] - [view output]: a field refused by the options is a named error" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.dictionary_fallback, .{});
    defer reader.deinit();
    try std.testing.expectError(error.InvalidOptions, zparq.RecordBatchReader.init(gpa, &reader, .{ .view_fields = &.{ 0, 0 } }));
    try std.testing.expectError(error.ColumnOutOfRange, zparq.RecordBatchReader.init(gpa, &reader, .{ .view_fields = &.{9} }));
    try std.testing.expectError(error.InvalidOptions, zparq.RecordBatchReader.init(gpa, &reader, .{ .fields = &.{1}, .view_fields = &.{0} }));
    try std.testing.expectError(error.InvalidOptions, zparq.RecordBatchReader.init(gpa, &reader, .{ .dictionary_fields = &.{0}, .view_fields = &.{0} }));
    // An int32 field and a nested field are not view-capable.
    try std.testing.expectError(error.ViewUnsupported, zparq.RecordBatchReader.init(gpa, &reader, .{ .view_fields = &.{3} }));
    var nested = try zparq.openBuffer(gpa, support.fixtures.nested_strings, .{});
    defer nested.deinit();
    try std.testing.expectError(error.ViewUnsupported, zparq.RecordBatchReader.init(gpa, &nested, .{ .view_fields = &.{0} }));
}

test "[failure] - [view output]: a struct with one byte-array leaf is refused at init" {
    const schema = [_]zparq.metadata.SchemaNode{
        .{ .name = "schema", .num_children = 1 },
        .{ .name = "g", .num_children = 1, .repetition = .required },
        .{ .name = "s", .physical_type = .byte_array, .repetition = .required, .converted_type = .utf8, .logical_type = .string },
    };
    var batch: zparq.ColumnChunk = .{ .physical_type = .byte_array, .len = 2, .value_count = 2, .row_count = 2 };
    defer batch.deinit(gpa);
    try batch.offsets.appendSlice(gpa, &.{ 0, 1, 2 });
    try batch.bytes.appendSlice(gpa, "ab");
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.Writer.initSchema(gpa, &output.writer, &schema, .{});
    defer writer.deinit();
    try writer.beginRowGroup(2);
    try writer.appendLeaf(&batch);
    try writer.endColumn();
    try writer.finish();

    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    try std.testing.expectError(error.ViewUnsupported, zparq.RecordBatchReader.init(gpa, &reader, .{ .view_fields = &.{0} }));
}

test "[unit] - [view output]: held arrays keep their views after the stream and reader are destroyed" {
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    try writeFile(gpa, &output);
    var expected: [2]std.ArrayList(u8) = @splat(.empty);
    defer for (&expected) |*list| list.deinit(gpa);
    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    try collect(gpa, &reader, .{ .fields = &.{ 0, 1 }, .max_rows = 5 }, &expected);

    var held: std.ArrayList(Arrow.Array) = .empty;
    defer {
        for (held.items) |*array| if (array.release) |release| release(array);
        held.deinit(gpa);
    }
    var schema: Arrow.Schema = undefined;
    {
        var stream = try zparq.RecordBatchReader.init(gpa, &reader, .{ .fields = &.{ 0, 1 }, .max_rows = 5, .view_fields = &.{ 0, 1 } });
        defer stream.deinit();
        schema = try stream.arrowSchema();
        while (try stream.nextArray()) |array| try held.append(gpa, array);
    }
    defer schema.release.?(&schema);
    try std.testing.expect(held.items.len > 1);

    var actual: [2]std.ArrayList(u8) = @splat(.empty);
    defer for (&actual) |*list| list.deinit(gpa);
    for (held.items) |*array| {
        for (&actual, 0..) |*list, field| try appendExported(list, gpa, array.children.?[field], schema.children.?[field]);
    }
    for (expected, actual) |want, got| try std.testing.expectEqualSlices(u8, want.items, got.items);
}

/// Streams the fixture in view form through `allocator`: one batch of each
/// selected field, released after export.
fn streamViewFixture(allocator: std.mem.Allocator) !void {
    var reader = try zparq.openBuffer(gpa, support.fixtures.dictionary_fallback, .{});
    defer reader.deinit();
    var stream = try zparq.RecordBatchReader.init(allocator, &reader, .{ .fields = &.{ 0, 1 }, .max_rows = 700, .view_fields = &.{ 0, 1 } });
    defer stream.deinit();
    while (try stream.nextArray()) |array| {
        var owned = array;
        if (owned.release) |release| release(&owned);
    }
}

test "[failure] - [view output]: the exported stream survives every allocation failure" {
    try std.testing.checkAllAllocationFailures(gpa, streamViewFixture, .{});
}
