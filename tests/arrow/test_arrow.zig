//! Arrow descriptor movement, sliced imports, and independent release lifetimes.

const std = @import("std");
const zarrow = @import("zarrow");
const support = @import("../support.zig");
const gpa = std.testing.allocator;

fn roundtrip(allocator: std.mem.Allocator) !void {
    var reader = try zarrow.openBuffer(allocator, support.fixtures.flat_plain, .{});
    defer reader.deinit();
    for (0..reader.metadata.columns.len) |column| {
        var batch = try reader.readColumn(allocator, 0, column, .{});
        defer batch.deinit(allocator);
        var exported = try zarrow.arrow.exportBatch(allocator, &batch, "value");
        defer exported.deinit();
        try std.testing.expectEqual(@as(usize, 0), batch.valueCount());
        exported.array.offset = 1;
        exported.array.length = 5;
        exported.array.null_count = -1;
        var copied = try zarrow.arrow.importArray(allocator, &exported.array, &exported.schema);
        defer copied.deinit(allocator);
        var expected = try reader.readColumn(allocator, 0, column, .{});
        defer expected.deinit(allocator);
        try std.testing.expectEqual(@as(usize, 5), copied.valueCount());
        for (0..5) |i| try std.testing.expectEqual(expected.isNull(i + 1), copied.isNull(i));
        switch (expected.physical_type) {
            .boolean => for (0..5) |i| {
                try std.testing.expectEqual(expected.boolean(i + 1), copied.boolean(i));
            },
            .byte_array, .fixed_len_byte_array => for (0..5) |i| {
                if (!copied.isNull(i)) try std.testing.expectEqualSlices(u8, expected.byteArray(i + 1), copied.byteArray(i));
            },
            else => {
                const width: usize = if (expected.physical_type == .int32 or expected.physical_type == .float) 4 else 8;
                try std.testing.expectEqualSlices(u8, expected.value_bytes.items[width..][0 .. 5 * width], copied.value_bytes.items);
            },
        }
    }
}

fn consumeStream(allocator: std.mem.Allocator, max_rows: usize) !void {
    var reader = try zarrow.openBuffer(allocator, support.fixtures.flat_plain, .{});
    defer reader.deinit();
    var stream = try zarrow.arrow.exportStream(allocator, &reader, 0, 1, .{ .max_rows = max_rows });
    defer stream.release.?(&stream);
    var schema: zarrow.arrow.Schema = .{};
    if (stream.get_schema.?(&stream, &schema) != 0) {
        if (std.mem.eql(u8, std.mem.span(stream.get_last_error.?(&stream).?), "OutOfMemory")) return error.OutOfMemory;
        return error.TestUnexpectedResult;
    }
    defer schema.release.?(&schema);
    var rows: i64 = 0;
    while (true) {
        var array: zarrow.arrow.Array = .{};
        if (stream.get_next.?(&stream, &array) != 0) {
            try std.testing.expect(array.release == null);
            if (std.mem.eql(u8, std.mem.span(stream.get_last_error.?(&stream).?), "OutOfMemory")) return error.OutOfMemory;
            return error.TestUnexpectedResult;
        }
        const release = array.release orelse break;
        defer release(&array);
        rows += array.length;
    }
    try std.testing.expectEqual(@as(i64, 8), rows);
}

fn foreignArrayRelease(array: *zarrow.arrow.Array) callconv(.c) void {
    array.release = null;
}

fn foreignSchemaRelease(schema: *zarrow.arrow.Schema) callconv(.c) void {
    schema.release = null;
}

fn readRecords(allocator: std.mem.Allocator) !void {
    var reader = try zarrow.openBuffer(allocator, support.fixtures.nested, .{});
    defer reader.deinit();
    var record = try zarrow.readRowGroup(allocator, &reader, 0);
    defer record.deinit();
    try std.testing.expectEqual(@as(i64, 4), record.array.length);
    try std.testing.expectEqual(@as(i64, 2), record.array.n_children);
    const list = record.array.children.?[0];
    const offsets: [*]align(1) const i32 = @ptrCast(list.buffers.?[1].?);
    for ([_]i32{ 0, 2, 2, 2, 5 }, 0..) |expected, i| try std.testing.expectEqual(expected, offsets[i]);
    try std.testing.expectEqual(@as(i64, 1), list.null_count);
    const elements = list.children.?[0];
    try std.testing.expectEqual(@as(i64, 5), elements.length);
    try std.testing.expectEqual(@as(i64, 1), elements.null_count);
    const structure = record.array.children.?[1];
    try std.testing.expectEqual(@as(i64, 1), structure.null_count);
    try std.testing.expectEqual(@as(i64, 2), structure.children.?[0].null_count);
}

test "[integration] - [Arrow exchange]: moves output and imports sliced primitive arrays" {
    try roundtrip(gpa);
}

test "[failure] - [Arrow exchange]: releases partial allocations without consuming failed exports" {
    try std.testing.checkAllAllocationFailures(gpa, roundtrip, .{});
}

test "[integration] - [Arrow release]: array and schema survive reader destruction and descriptor movement" {
    var reader = try zarrow.openBuffer(gpa, support.fixtures.flat_plain, .{});
    var batch = try reader.readColumn(gpa, 0, 1, .{});
    defer batch.deinit(gpa);
    var exported = try zarrow.arrow.exportBatch(gpa, &batch, "integers");
    reader.deinit();
    var array = exported.array;
    exported.array.release = null;
    exported.schema.release.?(&exported.schema);
    const values: [*]align(1) const i32 = @ptrCast(array.buffers.?[1].?);
    try std.testing.expectEqual(@as(i32, -8), values[7]);
    array.release.?(&array);
    try std.testing.expect(array.release == null);
}

test "[integration] - [Arrow stream]: returned arrays survive stream release and early termination" {
    var reader = try zarrow.openBuffer(gpa, support.fixtures.flat_plain, .{});
    var stream = try zarrow.arrow.exportStream(gpa, &reader, 0, 1, .{ .max_rows = 3 });
    var schema: zarrow.arrow.Schema = .{};
    try std.testing.expectEqual(@as(c_int, 0), stream.get_schema.?(&stream, &schema));
    defer schema.release.?(&schema);
    var first: zarrow.arrow.Array = .{};
    try std.testing.expectEqual(@as(c_int, 0), stream.get_next.?(&stream, &first));
    defer first.release.?(&first);
    var second: zarrow.arrow.Array = .{};
    try std.testing.expectEqual(@as(c_int, 0), stream.get_next.?(&stream, &second));
    defer second.release.?(&second);
    stream.release.?(&stream);
    reader.deinit();
    var copied = try zarrow.arrow.importArray(gpa, &first, &schema);
    defer copied.deinit(gpa);
    try std.testing.expectEqualSlices(i32, &.{ 1, -2, 3 }, try copied.values(i32));
}

test "[failure] - [Arrow stream]: cleans up callback failures and distinguishes end of stream" {
    for ([_]usize{ 3, 65536 }) |max_rows| {
        try consumeStream(gpa, max_rows);
        try std.testing.checkAllAllocationFailures(gpa, consumeStream, .{max_rows});
    }
}

test "[integration] - [Arrow import]: copies unaligned unsigned values and binary offsets" {
    var raw: [13]u8 align(8) = .{0} ** 13;
    std.mem.writeInt(u32, raw[1..5], 99, .little);
    std.mem.writeInt(u32, raw[5..9], 0xffffffff, .little);
    std.mem.writeInt(u32, raw[9..13], 7, .little);
    var buffers = [_]?*const anyopaque{ null, &raw[1], null };
    var array: zarrow.arrow.Array = .{ .length = 2, .offset = 1, .n_buffers = 2, .buffers = &buffers, .release = foreignArrayRelease };
    var schema: zarrow.arrow.Schema = .{ .format = "I", .release = foreignSchemaRelease };
    var batch = try zarrow.arrow.importArray(gpa, &array, &schema);
    defer batch.deinit(gpa);
    try std.testing.expectEqualSlices(u32, &.{ 0xffffffff, 7 }, try batch.values(u32));
    try std.testing.expect(array.release != null and schema.release != null);

    std.mem.writeInt(i32, raw[1..5], 1, .little);
    std.mem.writeInt(i32, raw[5..9], 3, .little);
    std.mem.writeInt(i32, raw[9..13], 6, .little);
    buffers[2] = "_abcde";
    array.offset = 0;
    array.n_buffers = 3;
    schema.format = "z";
    var binary = try zarrow.arrow.importArray(gpa, &array, &schema);
    defer binary.deinit(gpa);
    try std.testing.expectEqualStrings("ab", binary.byteArray(0));
    try std.testing.expectEqualStrings("cde", binary.byteArray(1));
    std.mem.writeInt(i32, raw[9..13], 2, .little);
    try std.testing.expectError(error.InvalidArray, zarrow.arrow.importArray(gpa, &array, &schema));
    std.mem.writeInt(i32, raw[1..5], -1, .little);
    try std.testing.expectError(error.InvalidArray, zarrow.arrow.importArray(gpa, &array, &schema));
}

test "[failure] - [Arrow import]: rejects inconsistent descriptors without consuming release" {
    const validity = [_]u8{0};
    const values = [_]i32{ 1, 2 };
    const buffers = [_]?*const anyopaque{ &validity, &values };
    const original: zarrow.arrow.Array = .{ .length = 2, .null_count = 2, .n_buffers = 2, .buffers = &buffers, .release = foreignArrayRelease };
    const schema: zarrow.arrow.Schema = .{ .format = "i", .release = foreignSchemaRelease };
    var all_null = try zarrow.arrow.importArray(gpa, &original, &schema);
    defer all_null.deinit(gpa);
    try std.testing.expectEqualSlices(i32, &.{ 0, 0 }, try all_null.values(i32));
    for (0..6) |case| {
        var array = original;
        switch (case) {
            0 => array.length = -1,
            1 => array.offset = -1,
            2 => array.null_count = 3,
            3 => array.null_count = 0,
            4 => array.n_buffers = 1,
            5 => array.buffers = null,
            else => unreachable,
        }
        try std.testing.expectError(error.InvalidArray, zarrow.arrow.importArray(gpa, &array, &schema));
        try std.testing.expect(array.release != null);
    }
    var empty = original;
    empty.length = 0;
    empty.null_count = 0;
    var imported = try zarrow.arrow.importArray(gpa, &empty, &schema);
    defer imported.deinit(gpa);
    try std.testing.expectEqual(@as(usize, 0), imported.valueCount());
}

test "[integration] - [Arrow records]: reconstructs lists and nullable structs with independent cleanup" {
    try readRecords(gpa);
    try std.testing.checkAllAllocationFailures(gpa, readRecords, .{});
}

test "[integration] - [Arrow records]: detached children survive parent and reader release" {
    var reader = try zarrow.openBuffer(gpa, support.fixtures.nested, .{});
    var record = try zarrow.readRowGroup(gpa, &reader, 0);
    reader.deinit();
    var array = record.array.children.?[0].*;
    record.array.children.?[0].release = null;
    var schema = record.schema.children.?[0].*;
    record.schema.children.?[0].release = null;
    record.deinit();
    try std.testing.expectEqualStrings("+l", std.mem.span(schema.format.?));
    try std.testing.expectEqual(@as(i64, 4), array.length);
    const offsets: [*]align(1) const i32 = @ptrCast(array.buffers.?[1].?);
    try std.testing.expectEqual(@as(i32, 5), offsets[4]);
    schema.release.?(&schema);
    array.release.?(&array);
}

test "[integration] - [Arrow records]: projects reordered fields without decoding excluded leaves" {
    var reader = try zarrow.openBuffer(gpa, support.fixtures.nested, .{});
    defer reader.deinit();
    var reordered = try zarrow.readRowGroupColumns(gpa, &reader, 0, &.{ 1, 0 });
    defer reordered.deinit();
    try std.testing.expectEqualStrings("point", std.mem.span(reordered.schema.children.?[0].name.?));
    try std.testing.expectEqualStrings("list_i32", std.mem.span(reordered.schema.children.?[1].name.?));
    try std.testing.expectEqual(@as(i64, 4), reordered.array.length);
    reader.metadata.row_groups[0].columns[0].codec = .brotli;
    var projected = try zarrow.readRowGroupColumns(gpa, &reader, 0, &.{1});
    defer projected.deinit();
    try std.testing.expectEqual(@as(i64, 1), projected.array.n_children);
    try std.testing.expectError(error.InvalidSchema, zarrow.readRowGroupColumns(gpa, &reader, 0, &.{ 1, 1 }));
    try std.testing.expectError(error.ColumnOutOfRange, zarrow.readRowGroupColumns(gpa, &reader, 0, &.{2}));
    var empty = try zarrow.readRowGroupColumns(gpa, &reader, 0, &.{});
    defer empty.deinit();
    try std.testing.expectEqual(@as(i64, 4), empty.array.length);
    try std.testing.expectEqual(@as(i64, 0), empty.array.n_children);
}

test "[integration] - [Arrow logical values]: maps widths, temporal units, decimals, and INT96" {
    var reader = try zarrow.openBuffer(gpa, support.fixtures.logical_types, .{});
    defer reader.deinit();
    var record = try zarrow.readRowGroup(gpa, &reader, 0);
    defer record.deinit();
    const formats = [_][]const u8{ "c", "C", "s", "S", "I", "L", "tdD", "ttm", "ttu", "ttn", "tsn:", "tsu:UTC", "d:20,2", "e" };
    try std.testing.expectEqual(@as(i64, formats.len), record.schema.n_children);
    for (formats, 0..) |format, i| {
        try std.testing.expectEqualStrings(format, std.mem.span(record.schema.children.?[i].format.?));
        try std.testing.expectEqual(@as(i64, 4), record.array.children.?[i].length);
        try std.testing.expectEqual(@as(i64, 1), record.array.children.?[i].null_count);
    }
    const unsigned: [*]const u8 = @ptrCast(record.array.children.?[1].buffers.?[1].?);
    try std.testing.expectEqual(@as(u8, 255), unsigned[0]);
    const decimal: [*]const u8 = @ptrCast(record.array.children.?[12].buffers.?[1].?);
    try std.testing.expectEqual(@as(i128, -12345), std.mem.readInt(i128, decimal[0..16], .little));
    const half: [*]const u8 = @ptrCast(record.array.children.?[13].buffers.?[1].?);
    try std.testing.expectEqual(@as(u16, 0x3800), std.mem.readInt(u16, half[0..2], .little));

    var timestamps = try zarrow.openBuffer(gpa, support.fixtures.int96, .{});
    defer timestamps.deinit();
    var converted = try zarrow.readRowGroup(gpa, &timestamps, 0);
    defer converted.deinit();
    const values: [*]align(1) const i64 = @ptrCast(converted.array.children.?[0].buffers.?[1].?);
    for ([_]i64{ -1, 0, 0, 1_000_000_000_000_000_000 }, 0..) |expected, i| try std.testing.expectEqual(expected, values[i]);
}
