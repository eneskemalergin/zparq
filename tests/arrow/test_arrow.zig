//! Arrow descriptor movement, sliced imports, and independent release lifetimes.

const std = @import("std");
const zparq = @import("zparq");
const support = @import("../support.zig");
const gpa = std.testing.allocator;

fn roundtrip(allocator: std.mem.Allocator) !void {
    var reader = try zparq.openBuffer(allocator, support.fixtures.flat_plain, .{});
    defer reader.deinit();
    for (0..reader.metadata.columns.len) |column| {
        var batch = try reader.readColumn(allocator, 0, column, .{});
        defer batch.deinit(allocator);
        var exported = try zparq.arrow.exportBatch(allocator, &batch, "value");
        defer exported.deinit();
        try std.testing.expectEqual(@as(usize, 0), batch.valueCount());
        exported.array.offset = 1;
        exported.array.length = 5;
        exported.array.null_count = -1;
        var copied = try zparq.arrow.importArray(allocator, &exported.array, &exported.schema);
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

/// Streams every batch of `reader`'s row groups through the C stream and
/// returns the rows read. Checks the struct schema and each array's children.
fn recordStreamRows(allocator: std.mem.Allocator, reader: *const zparq.Reader, fields: []const usize, max_rows: usize) !i64 {
    var records = try zparq.RecordBatchReader.init(allocator, reader, .{ .fields = fields, .max_rows = max_rows });
    var stream = zparq.arrow.exportRecordStream(records) catch |err| {
        records.deinit();
        return err;
    };
    defer stream.release.?(&stream);
    var schema: zparq.arrow.Schema = .{};
    if (stream.get_schema.?(&stream, &schema) != 0) return streamFailure(&stream);
    defer schema.release.?(&schema);
    const field_count = if (fields.len == 0) reader.metadata.schema[0].num_children else fields.len;
    try std.testing.expectEqual(@as(i64, @intCast(field_count)), schema.n_children);
    var rows: i64 = 0;
    while (true) {
        var array: zparq.arrow.Array = .{};
        if (stream.get_next.?(&stream, &array) != 0) return streamFailure(&stream);
        const release = array.release orelse break;
        defer release(&array);
        try std.testing.expectEqual(schema.n_children, array.n_children);
        rows += array.length;
    }
    return rows;
}

fn streamFailure(stream: *zparq.arrow.Stream) anyerror {
    if (std.mem.eql(u8, std.mem.span(stream.get_last_error.?(stream).?), "OutOfMemory")) return error.OutOfMemory;
    return error.TestUnexpectedResult;
}

/// Checks that `streamed` holds the rows `[start, start + streamed.length)` of
/// `expected`, recursively: validity, offsets rebased to the batch, and value
/// bytes. Null slots compare equal only when both hold zero.
fn expectSameRows(schema: *const zparq.arrow.Schema, expected: *const zparq.arrow.Array, start: usize, streamed: *const zparq.arrow.Array) !void {
    const format = std.mem.span(schema.format.?);
    const len: usize = @intCast(streamed.length);
    for (0..len) |i| try std.testing.expectEqual(support.validAt(expected, start + i), support.validAt(streamed, i));
    if (std.mem.eql(u8, format, "+s")) {
        try std.testing.expectEqual(expected.n_children, streamed.n_children);
        for (0..@intCast(streamed.n_children)) |i| try expectSameRows(schema.children.?[i], expected.children.?[i], start, streamed.children.?[i]);
        return;
    }
    if (std.mem.eql(u8, format, "+l") or std.mem.eql(u8, format, "+m")) {
        const offsets_e: [*]align(1) const i32 = @ptrCast(expected.buffers.?[1].?);
        const offsets_s: [*]align(1) const i32 = @ptrCast(streamed.buffers.?[1].?);
        for (0..len + 1) |i| try std.testing.expectEqual(offsets_e[start + i] - offsets_e[start], offsets_s[i] - offsets_s[0]);
        const child_start: usize = @intCast(offsets_e[start]);
        try expectSameRows(schema.children.?[0], expected.children.?[0], child_start, streamed.children.?[0]);
        return;
    }
    if (std.mem.eql(u8, format, "z") or std.mem.eql(u8, format, "u")) {
        const offsets_e: [*]align(1) const i32 = @ptrCast(expected.buffers.?[1].?);
        const offsets_s: [*]align(1) const i32 = @ptrCast(streamed.buffers.?[1].?);
        for (0..len + 1) |i| try std.testing.expectEqual(offsets_e[start + i] - offsets_e[start], offsets_s[i] - offsets_s[0]);
        const from: usize = @intCast(offsets_e[start]);
        const to: usize = @intCast(offsets_e[start + len]);
        const bytes_e: [*]const u8 = @ptrCast(expected.buffers.?[2].?);
        const bytes_s: [*]const u8 = @ptrCast(streamed.buffers.?[2].?);
        try std.testing.expectEqualSlices(u8, bytes_e[from..to], bytes_s[0 .. to - from]);
        return;
    }
    if (std.mem.eql(u8, format, "b")) {
        const bits_e: [*]const u8 = @ptrCast(expected.buffers.?[1].?);
        const bits_s: [*]const u8 = @ptrCast(streamed.buffers.?[1].?);
        for (0..len) |i| try std.testing.expectEqual((bits_e[(start + i) / 8] >> @intCast((start + i) % 8)) & 1, (bits_s[i / 8] >> @intCast(i % 8)) & 1);
        return;
    }
    const width = support.fixedWidth(format);
    const values_e: [*]const u8 = @ptrCast(expected.buffers.?[1].?);
    const values_s: [*]const u8 = @ptrCast(streamed.buffers.?[1].?);
    try std.testing.expectEqualSlices(u8, values_e[start * width ..][0 .. len * width], values_s[0 .. len * width]);
}

/// Checks that the stream's batches of `group`, concatenated, equal `readRowGroupFields` over the same fields.
fn expectStreamMatchesRecords(allocator: std.mem.Allocator, reader: *zparq.Reader, group: usize, fields: []const usize) !void {
    var expected = try zparq.readRowGroupFields(allocator, reader, group, fields);
    defer expected.deinit();
    var records = try zparq.RecordBatchReader.init(allocator, reader, .{ .fields = fields, .row_groups = &.{group}, .max_rows = 1000 });
    defer records.deinit();
    var start: usize = 0;
    while (try records.nextArray()) |value| {
        var streamed = value;
        defer streamed.release.?(&streamed);
        try expectSameRows(&expected.schema, &expected.array, start, &streamed);
        start += @intCast(streamed.length);
    }
    try std.testing.expectEqual(@as(usize, @intCast(expected.array.length)), start);
}

test "[regression] - [record stream]: a flat leaf beside a list in one struct streams the record tree's rows" {
    // `s` is a struct of `a: int64` and `l: list<int32>`, with a null struct, a
    // null `a`, a null list, an empty list, and a null element: the flat leaf
    // `a` is adopted from its window while its parent also holds a list.
    var reader = try zparq.openBuffer(gpa, support.fixtures.struct_list, .{});
    defer reader.deinit();
    try expectStreamMatchesRecords(gpa, &reader, 0, &.{0});
}

fn foreignArrayRelease(array: *zparq.arrow.Array) callconv(.c) void {
    array.release = null;
}

fn foreignSchemaRelease(schema: *zparq.arrow.Schema) callconv(.c) void {
    schema.release = null;
}

fn readRecords(allocator: std.mem.Allocator) !void {
    var reader = try zparq.openBuffer(allocator, support.fixtures.nested, .{});
    defer reader.deinit();
    var record = try zparq.readRowGroup(allocator, &reader, 0);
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
    var reader = try zparq.openBuffer(gpa, support.fixtures.flat_plain, .{});
    var reader_open = true;
    defer if (reader_open) reader.deinit();
    var batch = try reader.readColumn(gpa, 0, 1, .{});
    defer batch.deinit(gpa);
    var exported = try zparq.arrow.exportBatch(gpa, &batch, "integers");
    reader.deinit();
    reader_open = false;
    var array = exported.array;
    defer if (array.release) |release| release(&array);
    exported.array.release = null;
    exported.schema.release.?(&exported.schema);
    const values: [*]align(1) const i32 = @ptrCast(array.buffers.?[1].?);
    for ([_]i32{ 1, -2, 3, -4, 5, -6, 7, -8 }, 0..) |expected, i| try std.testing.expectEqual(expected, values[i]);
    array.release.?(&array);
    try std.testing.expect(array.release == null);
}

test "[unit] - [Arrow release]: an exported batch owns the values it borrowed" {
    // A batch whose values lie in a page it borrows from, as a column cursor's does.
    var page = [_]i64{ 4, -5, 6 };
    var batch: zparq.ColumnChunk = .{ .physical_type = .int64, .len = 3, .value_count = 3, .row_count = 3, .borrowed_values = std.mem.sliceAsBytes(&page) };
    defer batch.deinit(gpa);
    var exported = try zparq.arrow.exportBatch(gpa, &batch, "lent");
    defer exported.schema.release.?(&exported.schema);
    var array = exported.array;
    defer array.release.?(&array);
    const buffer = array.buffers.?[1].?;
    try std.testing.expect(@intFromPtr(buffer) != @intFromPtr(&page));
    try std.testing.expectEqual(@as(usize, 0), @intFromPtr(buffer) % 16);
    page = .{ 0, 0, 0 };
    const values: [*]const i64 = @ptrCast(@alignCast(buffer));
    try std.testing.expectEqualSlices(i64, &.{ 4, -5, 6 }, values[0..3]);
}

test "[integration] - [Arrow stream]: returned arrays survive stream release and early termination" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.nested, .{});
    var reader_open = true;
    defer if (reader_open) reader.deinit();
    const records = try zparq.RecordBatchReader.init(gpa, &reader, .{ .max_rows = 3 });
    var stream = try zparq.arrow.exportRecordStream(records);
    defer if (stream.release) |release| release(&stream);
    var schema: zparq.arrow.Schema = .{};
    try std.testing.expectEqual(@as(c_int, 0), stream.get_schema.?(&stream, &schema));
    defer schema.release.?(&schema);
    var first: zparq.arrow.Array = .{};
    defer if (first.release) |release| release(&first);
    try std.testing.expectEqual(@as(c_int, 0), stream.get_next.?(&stream, &first));
    var second: zparq.arrow.Array = .{};
    defer if (second.release) |release| release(&second);
    try std.testing.expectEqual(@as(c_int, 0), stream.get_next.?(&stream, &second));
    try std.testing.expect(first.length >= 1 and first.length <= 3);
    stream.release.?(&stream);
    reader.deinit();
    reader_open = false;
    second.release.?(&second);
    const offsets: [*]align(1) const i32 = @ptrCast(first.children.?[0].buffers.?[1].?);
    try std.testing.expectEqual(@as(i32, 2), offsets[1]);
    first.release.?(&first);
}

test "[integration] - [Arrow stream]: array and schema release in either order from the stream" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.flat_plain, .{});
    defer reader.deinit();
    var records = try zparq.RecordBatchReader.init(gpa, &reader, .{ .fields = &.{1} });
    var exported = (try records.nextArrow()) orelse return error.TestUnexpectedResult;
    records.deinit();
    try std.testing.expectEqualStrings("+s", std.mem.span(exported.schema.format.?));
    var copied = try zparq.arrow.importArray(gpa, exported.array.children.?[0], exported.schema.children.?[0]);
    defer copied.deinit(gpa);
    exported.schema.release.?(&exported.schema);
    try std.testing.expect(exported.array.release != null);
    try std.testing.expectEqual(@as(i32, 1), (try copied.values(i32))[0]);
    exported.array.release.?(&exported.array);
}

test "[integration] - [Arrow stream]: projects fields in the requested order and ends with a null release" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.nested, .{});
    defer reader.deinit();
    const records = try zparq.RecordBatchReader.init(gpa, &reader, .{ .fields = &.{ 1, 0 }, .max_rows = 2 });
    var stream = try zparq.arrow.exportRecordStream(records);
    defer stream.release.?(&stream);
    var schema: zparq.arrow.Schema = .{};
    try std.testing.expectEqual(@as(c_int, 0), stream.get_schema.?(&stream, &schema));
    defer schema.release.?(&schema);
    try std.testing.expectEqualStrings("point", std.mem.span(schema.children.?[0].name.?));
    try std.testing.expectEqualStrings("list_i32", std.mem.span(schema.children.?[1].name.?));
    var rows: i64 = 0;
    var batches: usize = 0;
    while (true) {
        var array: zparq.arrow.Array = .{};
        try std.testing.expectEqual(@as(c_int, 0), stream.get_next.?(&stream, &array));
        const release = array.release orelse break;
        defer release(&array);
        try std.testing.expectEqual(@as(i64, 2), array.n_children);
        try std.testing.expect(array.length <= 2);
        rows += array.length;
        batches += 1;
    }
    try std.testing.expectEqual(@as(i64, 4), rows);
    try std.testing.expect(batches >= 2);
}

test "[integration] - [Arrow stream]: a column without nulls exports no validity buffer" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.dictionary_fallback, .{});
    defer reader.deinit();
    const records = try zparq.RecordBatchReader.init(gpa, &reader, .{ .fields = &.{ 3, 0 }, .max_rows = 1000 });
    var stream = try zparq.arrow.exportRecordStream(records);
    defer stream.release.?(&stream);
    var url_nulls: i64 = 0;
    while (true) {
        var array: zparq.arrow.Array = .{};
        try std.testing.expectEqual(@as(c_int, 0), stream.get_next.?(&stream, &array));
        const release = array.release orelse break;
        defer release(&array);
        const n = array.children.?[0];
        try std.testing.expectEqual(@as(i64, 0), n.null_count);
        try std.testing.expect(n.buffers.?[0] == null);
        const url = array.children.?[1];
        url_nulls += url.null_count;
        if (url.null_count > 0) try std.testing.expect(url.buffers.?[0] != null);
    }
    try std.testing.expectEqual(@as(i64, 858), url_nulls);
}

test "[integration] - [Arrow stream]: every fixture streams the same arrays as readRowGroupFields" {
    inline for (comptime support.fixtureNames()) |name| {
        var reader = try zparq.openBuffer(gpa, @field(support.fixtures, name), .{});
        defer reader.deinit();
        const fields = try gpa.alloc(usize, reader.metadata.schema[0].num_children);
        defer gpa.free(fields);
        for (fields, 0..) |*field, i| field.* = i;
        for (0..reader.metadata.row_groups.len) |group| {
            try expectStreamMatchesRecords(gpa, &reader, group, fields);
        }
    }
}

test "[failure] - [Arrow stream]: the row comparison refuses rows that start one row late" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.flat_plain, .{});
    defer reader.deinit();
    const fields = try gpa.alloc(usize, reader.metadata.schema[0].num_children);
    defer gpa.free(fields);
    for (fields, 0..) |*field, i| field.* = i;
    var expected = try zparq.readRowGroupFields(gpa, &reader, 0, fields);
    defer expected.deinit();
    // Seven rows from the first row compared with seven rows from the second: the values differ.
    var shorter = expected.array;
    shorter.length -= 1;
    try std.testing.expectError(error.TestExpectedEqual, expectSameRows(&expected.schema, &expected.array, 1, &shorter));
}

test "[unit] - [Arrow arrays]: a null column has no buffer, at the top or in a struct" {
    const schema = [_]zparq.metadata.SchemaNode{
        .{ .name = "schema", .num_children = 2 },
        .{ .name = "top", .physical_type = .int32, .repetition = .optional, .logical_type = .unknown },
        .{ .name = "struct", .repetition = .optional, .num_children = 1 },
        .{ .name = "field", .physical_type = .int32, .repetition = .optional, .logical_type = .unknown },
    };
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.Writer.initSchema(gpa, &output.writer, &schema, .{});
    defer writer.deinit();
    try writer.beginRowGroup(3);
    // The struct is null in the second row.
    for ([_][3]u16{ .{ 0, 0, 0 }, .{ 1, 0, 1 } }, 1..) |levels, deepest| {
        var batch: zparq.ColumnChunk = .{ .physical_type = .int32, .max_definition_level = @intCast(deepest), .len = 3, .value_count = 3, .row_count = 3, .null_slots = 3, .null_entries = 3 };
        defer batch.deinit(gpa);
        try batch.def_levels.appendSlice(gpa, &levels);
        try batch.validity_bits.append(gpa, 0);
        try batch.value_bytes.appendNTimes(gpa, 0, 12);
        try writer.appendLeaf(&batch);
        try writer.endColumn();
    }
    try writer.finish();
    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    var stream = try zparq.RecordBatchReader.init(gpa, &reader, .{});
    defer stream.deinit();
    var array = (try stream.nextArray()).?;
    defer array.release.?(&array);
    const in_struct = array.children.?[1];
    try std.testing.expectEqual(@as(i64, 1), in_struct.null_count);
    for ([_]*const zparq.arrow.Array{ array.children.?[0], in_struct.children.?[0] }) |nulls| {
        try std.testing.expectEqual(@as(i64, 0), nulls.n_buffers);
        try std.testing.expectEqual(@as(i64, 3), nulls.null_count);
        try std.testing.expectEqual(@as(i64, 3), nulls.length);
    }
}

test "[unit] - [Arrow arrays]: a null column in lists has a null for each element" {
    const schema = [_]zparq.metadata.SchemaNode{
        .{ .name = "schema", .num_children = 2 },
        .{ .name = "nulls", .repetition = .optional, .num_children = 1, .logical_type = .list },
        .{ .name = "list", .repetition = .repeated, .num_children = 1 },
        .{ .name = "element", .physical_type = .int32, .repetition = .optional, .logical_type = .unknown },
        .{ .name = "structs", .repetition = .optional, .num_children = 1, .logical_type = .list },
        .{ .name = "list", .repetition = .repeated, .num_children = 1 },
        .{ .name = "element", .repetition = .optional, .num_children = 1 },
        .{ .name = "field", .physical_type = .int32, .repetition = .optional, .logical_type = .unknown },
    };
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer = try zparq.writer.Writer.initSchema(gpa, &output.writer, &schema, .{});
    defer writer.deinit();
    try writer.beginRowGroup(4);
    // [null, null], null, [], [null], and the same with structs, of which one is null itself.
    for ([_][5]u16{ .{ 2, 2, 0, 1, 2 }, .{ 3, 2, 0, 1, 3 } }, 3..) |levels, deepest| {
        var batch: zparq.ColumnChunk = .{ .physical_type = .int32, .max_definition_level = @intCast(deepest), .max_repetition_level = 1, .element_definition_level = 2, .len = 5, .value_count = 3, .row_count = 4, .null_slots = 3, .null_entries = 5 };
        defer batch.deinit(gpa);
        try batch.def_levels.appendSlice(gpa, &levels);
        try batch.rep_levels.appendSlice(gpa, &.{ 0, 1, 0, 0, 0 });
        try batch.validity_bits.append(gpa, 0);
        try batch.value_bytes.appendNTimes(gpa, 0, 12);
        try writer.appendLeaf(&batch);
        try writer.endColumn();
    }
    try writer.finish();
    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    // All rows at once, and one at a time.
    for ([_]usize{ 65_536, 1 }) |rows| {
        var stream = try zparq.RecordBatchReader.init(gpa, &reader, .{ .max_rows = rows });
        defer stream.deinit();
        var elements: i64 = 0;
        while (try stream.nextArray()) |next| {
            var array = next;
            defer array.release.?(&array);
            const lists = array.children.?[0];
            const structs = array.children.?[1].children.?[0];
            elements += lists.children.?[0].length;
            for ([_]*const zparq.arrow.Array{ lists.children.?[0], structs.children.?[0] }) |nulls| {
                try std.testing.expectEqual(@as(i64, 0), nulls.n_buffers);
                try std.testing.expectEqual(nulls.length, nulls.null_count);
                try std.testing.expectEqual(structs.length, nulls.length);
            }
        }
        try std.testing.expectEqual(@as(i64, 3), elements);
    }
}

test "[integration] - [Arrow stream]: streams several row groups and an empty file" {
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var source = try zparq.openBuffer(gpa, support.fixtures.nested, .{});
    defer source.deinit();
    var writer = try zparq.writer.Writer.initSchema(gpa, &output.writer, source.metadata.schema, .{});
    defer writer.deinit();
    for (0..3) |_| {
        try writer.beginRowGroup(4);
        for (0..source.metadata.columns.len) |column| {
            var batch = try source.readColumn(gpa, 0, column, .{});
            defer batch.deinit(gpa);
            try writer.appendLeaf(&batch);
            try writer.endColumn();
        }
    }
    try writer.finish();
    var reader = try zparq.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    try std.testing.expectEqual(@as(i64, 12), try recordStreamRows(gpa, &reader, &.{ 0, 1 }, 3));
    for (0..3) |group| try expectStreamMatchesRecords(gpa, &reader, group, &.{ 0, 1 });

    var empty_output: std.Io.Writer.Allocating = .init(gpa);
    defer empty_output.deinit();
    var empty_writer = try zparq.writer.Writer.initSchema(gpa, &empty_output.writer, source.metadata.schema, .{});
    defer empty_writer.deinit();
    try empty_writer.finish();
    var empty = try zparq.openBuffer(gpa, empty_output.written(), .{});
    defer empty.deinit();
    try std.testing.expectEqual(@as(i64, 0), try recordStreamRows(gpa, &empty, &.{ 0, 1 }, 3));
}

test "[unit] - [Arrow stream]: large offsets export U and +L with the 32-bit values" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.nested_strings, .{});
    defer reader.deinit();
    var narrow = try zparq.RecordBatchReader.init(gpa, &reader, .{});
    defer narrow.deinit();
    var wide = try zparq.RecordBatchReader.init(gpa, &reader, .{ .large_offsets = true });
    defer wide.deinit();
    var narrow_schema = try narrow.arrowSchema();
    defer narrow_schema.release.?(&narrow_schema);
    var wide_schema = try wide.arrowSchema();
    defer wide_schema.release.?(&wide_schema);
    const list_format = std.mem.span(wide_schema.children.?[0].format.?);
    const item_format = std.mem.span(wide_schema.children.?[0].children.?[0].format.?);
    try std.testing.expectEqualStrings("+l", std.mem.span(narrow_schema.children.?[0].format.?));
    try std.testing.expectEqualStrings("+L", list_format);
    try std.testing.expectEqualStrings("u", std.mem.span(narrow_schema.children.?[0].children.?[0].format.?));
    try std.testing.expectEqualStrings("U", item_format);

    var narrow_array = (try narrow.nextArray()).?;
    defer if (narrow_array.release) |release| release(&narrow_array);
    var wide_array = (try wide.nextArray()).?;
    defer if (wide_array.release) |release| release(&wide_array);
    const lists32 = narrow_array.children.?[0];
    const lists64 = wide_array.children.?[0];
    try std.testing.expectEqual(lists32.length, lists64.length);
    const offsets32: [*]const i32 = @ptrCast(@alignCast(lists32.buffers.?[1].?));
    const offsets64: [*]const i64 = @ptrCast(@alignCast(lists64.buffers.?[1].?));
    for (0..@intCast(lists64.length + 1)) |i| try std.testing.expectEqual(@as(i64, offsets32[i]), offsets64[i]);
    const items32 = lists32.children.?[0];
    const items64 = lists64.children.?[0];
    try std.testing.expectEqual(items32.length, items64.length);
    const text32: [*]const i32 = @ptrCast(@alignCast(items32.buffers.?[1].?));
    const text64: [*]const i64 = @ptrCast(@alignCast(items64.buffers.?[1].?));
    for (0..@intCast(items64.length + 1)) |i| try std.testing.expectEqual(@as(i64, text32[i]), text64[i]);
    const data32: [*]const u8 = @ptrCast(items32.buffers.?[2].?);
    const data64: [*]const u8 = @ptrCast(items64.buffers.?[2].?);
    try std.testing.expectEqualSlices(u8, data32[0..@intCast(text32[@intCast(items32.length)])], data64[0..@intCast(text64[@intCast(items64.length)])]);
}

test "[edge] - [Arrow stream]: large offsets leave dictionary and view arrays in their layouts" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.dictionary_fallback, .{});
    defer reader.deinit();
    var dictionary = try zparq.RecordBatchReader.init(gpa, &reader, .{ .fields = &.{0}, .dictionary_fields = &.{0}, .large_offsets = true });
    defer dictionary.deinit();
    var dictionary_schema = try dictionary.arrowSchema();
    defer dictionary_schema.release.?(&dictionary_schema);
    try std.testing.expectEqualStrings("u", std.mem.span(dictionary_schema.children.?[0].dictionary.?.format.?));

    var views = try zparq.RecordBatchReader.init(gpa, &reader, .{ .fields = &.{0}, .view_fields = &.{0}, .large_offsets = true });
    defer views.deinit();
    var view_schema = try views.arrowSchema();
    defer view_schema.release.?(&view_schema);
    try std.testing.expectEqualStrings("vu", std.mem.span(view_schema.children.?[0].format.?));
}

/// Counts allocation calls of a backing allocator.
const CountingAllocator = struct {
    backing: std.mem.Allocator,
    allocs: usize = 0,

    fn allocator(self: *CountingAllocator) std.mem.Allocator {
        return .{ .ptr = self, .vtable = &vtable };
    }

    const vtable: std.mem.Allocator.VTable = .{ .alloc = alloc, .resize = resize, .remap = remap, .free = free };

    fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret_addr: usize) ?[*]u8 {
        const self: *CountingAllocator = @ptrCast(@alignCast(ctx));
        self.allocs += 1;
        return self.backing.rawAlloc(len, alignment, ret_addr);
    }
    fn resize(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret_addr: usize) bool {
        const self: *CountingAllocator = @ptrCast(@alignCast(ctx));
        return self.backing.rawResize(memory, alignment, new_len, ret_addr);
    }
    fn remap(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret_addr: usize) ?[*]u8 {
        const self: *CountingAllocator = @ptrCast(@alignCast(ctx));
        self.allocs += 1;
        return self.backing.rawRemap(memory, alignment, new_len, ret_addr);
    }
    fn free(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ret_addr: usize) void {
        const self: *CountingAllocator = @ptrCast(@alignCast(ctx));
        self.backing.rawFree(memory, alignment, ret_addr);
    }
};

test "[integration] - [Arrow stream]: a released batch's storage serves the next batch without allocating" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.flat_plain, .{});
    defer reader.deinit();
    // One field, then every field: each column must get back storage of its own type.
    for ([_][]const usize{ &.{1}, &.{} }) |fields| {
        var counting: CountingAllocator = .{ .backing = gpa };
        var records = try zparq.RecordBatchReader.init(counting.allocator(), &reader, .{ .fields = fields, .max_rows = 1 });
        defer records.deinit();
        var batch_index: usize = 0;
        while (true) {
            const before = counting.allocs;
            var array = (try records.nextArray()) orelse break;
            const allocated = counting.allocs - before;
            array.release.?(&array);
            if (batch_index == 0) {
                try std.testing.expect(allocated > 0);
            } else {
                try std.testing.expectEqual(@as(usize, 0), allocated);
            }
            batch_index += 1;
        }
        try std.testing.expectEqual(@as(usize, 8), batch_index);
    }
}

test "[integration] - [Arrow stream]: held arrays keep their values while later batches decode" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.nested, .{});
    defer reader.deinit();
    var expected = try zparq.readRowGroupFields(gpa, &reader, 0, &.{ 0, 1 });
    defer expected.deinit();
    var records = try zparq.RecordBatchReader.init(gpa, &reader, .{ .fields = &.{ 0, 1 }, .max_rows = 1 });
    defer records.deinit();
    // Every array is held until the stream has ended, then checked row by row.
    var held: std.ArrayList(zparq.arrow.Array) = .empty;
    defer {
        for (held.items) |*array| array.release.?(array);
        held.deinit(gpa);
    }
    var starts: std.ArrayList(usize) = .empty;
    defer starts.deinit(gpa);
    var start: usize = 0;
    while (try records.nextArray()) |array| {
        try held.append(gpa, array);
        try starts.append(gpa, start);
        start += @intCast(array.length);
    }
    try std.testing.expectEqual(@as(usize, @intCast(expected.array.length)), start);
    for (held.items, starts.items) |*array, first| try expectSameRows(&expected.schema, &expected.array, first, array);
}

test "[integration] - [Arrow stream]: arrays released between next, rewind, and deinit leave no storage" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.nested, .{});
    defer reader.deinit();
    var expected = try zparq.readRowGroupFields(gpa, &reader, 0, &.{ 0, 1 });
    defer expected.deinit();
    var records = try zparq.RecordBatchReader.init(gpa, &reader, .{ .fields = &.{ 0, 1 }, .max_rows = 2 });
    var first = (try records.nextArray()) orelse return error.TestUnexpectedResult;
    var second = (try records.nextArray()) orelse return error.TestUnexpectedResult;
    first.release.?(&first);
    records.rewind();
    var third = (try records.nextArray()) orelse return error.TestUnexpectedResult;
    try expectSameRows(&expected.schema, &expected.array, 0, &third);
    records.deinit();
    try expectSameRows(&expected.schema, &expected.array, 2, &second);
    second.release.?(&second);
    third.release.?(&third);
}

test "[failure] - [Arrow stream]: allocation failures leave no leak in any stream path" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.nested, .{});
    defer reader.deinit();
    const Sweep = struct {
        fn run(allocator: std.mem.Allocator, source: *const zparq.Reader) !void {
            try std.testing.expectEqual(@as(i64, 4), try recordStreamRows(allocator, source, &.{}, 1));
            try std.testing.expectEqual(@as(i64, 4), try recordStreamRows(allocator, source, &.{1}, 65536));
        }
    };
    try std.testing.checkAllAllocationFailures(gpa, Sweep.run, .{&reader});
}

test "[integration] - [Arrow import]: copies unaligned unsigned values and binary offsets" {
    var raw: [13]u8 align(8) = @splat(0);
    std.mem.writeInt(u32, raw[1..5], 99, .little);
    std.mem.writeInt(u32, raw[5..9], 0xffffffff, .little);
    std.mem.writeInt(u32, raw[9..13], 7, .little);
    var buffers = [_]?*const anyopaque{ null, &raw[1], null };
    var array: zparq.arrow.Array = .{ .length = 2, .offset = 1, .n_buffers = 2, .buffers = &buffers, .release = foreignArrayRelease };
    var schema: zparq.arrow.Schema = .{ .format = "I", .release = foreignSchemaRelease };
    var batch = try zparq.arrow.importArray(gpa, &array, &schema);
    defer batch.deinit(gpa);
    try support.expectValues(u32, &.{ 0xffffffff, 7 }, try batch.values(u32));
    try std.testing.expect(array.release != null and schema.release != null);

    std.mem.writeInt(i32, raw[1..5], 1, .little);
    std.mem.writeInt(i32, raw[5..9], 3, .little);
    std.mem.writeInt(i32, raw[9..13], 6, .little);
    buffers[2] = "_abcde";
    array.offset = 0;
    array.n_buffers = 3;
    schema.format = "z";
    var binary = try zparq.arrow.importArray(gpa, &array, &schema);
    defer binary.deinit(gpa);
    try std.testing.expectEqualStrings("ab", binary.byteArray(0));
    try std.testing.expectEqualStrings("cde", binary.byteArray(1));
    std.mem.writeInt(i32, raw[9..13], 2, .little);
    try std.testing.expectError(error.InvalidArray, zparq.arrow.importArray(gpa, &array, &schema));
    std.mem.writeInt(i32, raw[1..5], -1, .little);
    try std.testing.expectError(error.InvalidArray, zparq.arrow.importArray(gpa, &array, &schema));
}

test "[integration] - [Arrow import]: copies 64-bit offset binary and string arrays, sliced" {
    var raw: [24]u8 align(8) = @splat(0);
    std.mem.writeInt(i64, raw[0..8], 1, .little);
    std.mem.writeInt(i64, raw[8..16], 3, .little);
    std.mem.writeInt(i64, raw[16..24], 6, .little);
    const buffers = [_]?*const anyopaque{ null, &raw, "_abcde" };
    var array: zparq.arrow.Array = .{ .length = 2, .n_buffers = 3, .buffers = &buffers, .release = foreignArrayRelease };
    var schema: zparq.arrow.Schema = .{ .format = "Z", .release = foreignSchemaRelease };
    var binary = try zparq.arrow.importArray(gpa, &array, &schema);
    defer binary.deinit(gpa);
    try std.testing.expectEqualStrings("ab", binary.byteArray(0));
    try std.testing.expectEqualStrings("cde", binary.byteArray(1));

    schema.format = "U";
    array.offset = 1;
    array.length = 1;
    var text = try zparq.arrow.importArray(gpa, &array, &schema);
    defer text.deinit(gpa);
    try std.testing.expectEqual(@as(usize, 1), text.len);
    try std.testing.expectEqualStrings("cde", text.byteArray(0));
}

test "[failure] - [Arrow import]: refuses 64-bit offsets that decrease, are negative, or exceed 32 bits" {
    var raw: [24]u8 align(8) = @splat(0);
    std.mem.writeInt(i64, raw[0..8], 0, .little);
    std.mem.writeInt(i64, raw[8..16], 3, .little);
    std.mem.writeInt(i64, raw[16..24], 6, .little);
    const buffers = [_]?*const anyopaque{ null, &raw, "_abcde" };
    var array: zparq.arrow.Array = .{ .length = 2, .n_buffers = 3, .buffers = &buffers, .release = foreignArrayRelease };
    var schema: zparq.arrow.Schema = .{ .format = "U", .release = foreignSchemaRelease };

    std.mem.writeInt(i64, raw[0..8], -1, .little);
    try std.testing.expectError(error.InvalidArray, zparq.arrow.importArray(gpa, &array, &schema));
    std.mem.writeInt(i64, raw[0..8], 0, .little);
    std.mem.writeInt(i64, raw[16..24], 2, .little);
    try std.testing.expectError(error.InvalidArray, zparq.arrow.importArray(gpa, &array, &schema));
    std.mem.writeInt(i64, raw[16..24], 1 << 32, .little);
    try std.testing.expectError(error.OffsetOverflow, zparq.arrow.importArray(gpa, &array, &schema));
    try std.testing.expect(array.release != null and schema.release != null);
}

test "[integration] - [Arrow import]: reads string and binary views, inline and in data buffers" {
    // Row 0 is inline, row 1 is null, row 2 starts the first data buffer, and row 3 is
    // a range of the second. Imported from offset 1, the array holds rows 1 to 3.
    const validity = [_]u8{0x0d};
    var views: [64]u8 = @splat(0);
    std.mem.writeInt(i32, views[0..4], 3, .little);
    @memcpy(views[4..7], "abc");
    std.mem.writeInt(i32, views[32..36], 18, .little);
    @memcpy(views[36..40], "0123");
    std.mem.writeInt(i32, views[48..52], 19, .little);
    @memcpy(views[52..56], "SECO");
    std.mem.writeInt(i32, views[56..60], 1, .little);
    std.mem.writeInt(i32, views[60..64], 5, .little);
    const first = "0123456789abcdefgh";
    const second = "xxxxxSECOND-buffer-value";
    const sizes = [_]i64{ first.len, second.len };
    const buffers = [_]?*const anyopaque{ &validity, &views, first, second, &sizes };
    var array: zparq.arrow.Array = .{ .length = 4, .null_count = 1, .n_buffers = 5, .buffers = &buffers, .release = foreignArrayRelease };
    var schema: zparq.arrow.Schema = .{ .format = "vu", .release = foreignSchemaRelease };
    var batch = try zparq.arrow.importArray(gpa, &array, &schema);
    defer batch.deinit(gpa);
    try std.testing.expectEqualStrings("abc", batch.byteArray(0));
    try std.testing.expect(batch.isNull(1));
    try std.testing.expectEqualStrings("0123456789abcdefgh", batch.byteArray(2));
    try std.testing.expectEqualStrings("SECOND-buffer-value", batch.byteArray(3));

    array.offset = 1;
    array.length = 3;
    schema.format = "vz";
    var sliced = try zparq.arrow.importArray(gpa, &array, &schema);
    defer sliced.deinit(gpa);
    try std.testing.expectEqual(@as(usize, 3), sliced.valueCount());
    try std.testing.expect(sliced.isNull(0));
    try std.testing.expectEqualStrings("0123456789abcdefgh", sliced.byteArray(1));
    try std.testing.expectEqualStrings("SECOND-buffer-value", sliced.byteArray(2));
}

test "[failure] - [Arrow import]: refuses views that name data outside their buffers" {
    const validity = [_]u8{0x0f};
    var views: [16]u8 = @splat(0);
    std.mem.writeInt(i32, views[0..4], 18, .little);
    @memcpy(views[4..8], "0123");
    const data = "0123456789abcdefgh";
    const sizes = [_]i64{data.len};
    var buffers = [_]?*const anyopaque{ &validity, &views, data, &sizes };
    var array: zparq.arrow.Array = .{ .length = 1, .n_buffers = 4, .buffers = &buffers, .release = foreignArrayRelease };
    var schema: zparq.arrow.Schema = .{ .format = "vu", .release = foreignSchemaRelease };
    var batch = try zparq.arrow.importArray(gpa, &array, &schema);
    batch.deinit(gpa);
    std.mem.writeInt(i32, views[12..16], 4, .little);
    try std.testing.expectError(error.InvalidArray, zparq.arrow.importArray(gpa, &array, &schema));
    std.mem.writeInt(i32, views[12..16], 0, .little);
    std.mem.writeInt(i32, views[8..12], 1, .little);
    try std.testing.expectError(error.InvalidArray, zparq.arrow.importArray(gpa, &array, &schema));
    array.n_buffers = 3;
    try std.testing.expectError(error.InvalidArray, zparq.arrow.importArray(gpa, &array, &schema));
    try std.testing.expect(array.release != null and schema.release != null);
}

test "[failure] - [Arrow import]: rejects inconsistent descriptors without consuming release" {
    const validity = [_]u8{0};
    const values = [_]i32{ 1, 2 };
    const buffers = [_]?*const anyopaque{ &validity, &values };
    const original: zparq.arrow.Array = .{ .length = 2, .null_count = 2, .n_buffers = 2, .buffers = &buffers, .release = foreignArrayRelease };
    const schema: zparq.arrow.Schema = .{ .format = "i", .release = foreignSchemaRelease };
    var all_null = try zparq.arrow.importArray(gpa, &original, &schema);
    defer all_null.deinit(gpa);
    try support.expectValues(i32, &.{ 0, 0 }, try all_null.values(i32));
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
        try std.testing.expectError(error.InvalidArray, zparq.arrow.importArray(gpa, &array, &schema));
        try std.testing.expect(array.release != null);
    }
    var empty = original;
    empty.length = 0;
    empty.null_count = 0;
    var imported = try zparq.arrow.importArray(gpa, &empty, &schema);
    defer imported.deinit(gpa);
    try std.testing.expectEqual(@as(usize, 0), imported.valueCount());
}

test "[integration] - [Arrow records]: reconstructs lists and nullable structs with independent cleanup" {
    try readRecords(gpa);
    try std.testing.checkAllAllocationFailures(gpa, readRecords, .{});
}

test "[integration] - [Arrow records]: detached children survive parent and reader release" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.nested, .{});
    var record = try zparq.readRowGroup(gpa, &reader, 0);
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
    var reader = try zparq.openBuffer(gpa, support.fixtures.nested, .{});
    defer reader.deinit();
    var reordered = try zparq.readRowGroupFields(gpa, &reader, 0, &.{ 1, 0 });
    defer reordered.deinit();
    try std.testing.expectEqualStrings("point", std.mem.span(reordered.schema.children.?[0].name.?));
    try std.testing.expectEqualStrings("list_i32", std.mem.span(reordered.schema.children.?[1].name.?));
    try std.testing.expectEqual(@as(i64, 4), reordered.array.length);
    reader.metadata.row_groups[0].columns[0].codec = .brotli;
    var projected = try zparq.readRowGroupFields(gpa, &reader, 0, &.{1});
    defer projected.deinit();
    try std.testing.expectEqual(@as(i64, 1), projected.array.n_children);
    try std.testing.expectError(error.InvalidOptions, zparq.readRowGroupFields(gpa, &reader, 0, &.{ 1, 1 }));
    try std.testing.expectError(error.ColumnOutOfRange, zparq.readRowGroupFields(gpa, &reader, 0, &.{2}));
    var empty = try zparq.readRowGroupFields(gpa, &reader, 0, &.{});
    defer empty.deinit();
    try std.testing.expectEqual(@as(i64, 4), empty.array.length);
    try std.testing.expectEqual(@as(i64, 0), empty.array.n_children);
}

test "[integration] - [Arrow logical values]: maps widths, temporal units, decimals, and INT96" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.logical_types, .{});
    defer reader.deinit();
    var record = try zparq.readRowGroup(gpa, &reader, 0);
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

    var timestamps = try zparq.openBuffer(gpa, support.fixtures.int96, .{});
    defer timestamps.deinit();
    var converted = try zparq.readRowGroup(gpa, &timestamps, 0);
    defer converted.deinit();
    const values: [*]align(1) const i64 = @ptrCast(converted.array.children.?[0].buffers.?[1].?);
    for ([_]i64{ -1, 0, 0, 1_000_000_000_000_000_000 }, 0..) |expected, i| try std.testing.expectEqual(expected, values[i]);
}

test "[failure] - [Arrow exchange]: refuses dense batches and unmapped descriptors without consuming them" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.flat_plain, .{});
    defer reader.deinit();
    var dense = try reader.readColumn(gpa, 0, 1, .{ .layout = .dense });
    defer dense.deinit(gpa);
    try std.testing.expectError(error.DenseLayout, zparq.arrow.exportBatch(gpa, &dense, "value"));
    try support.expectValues(i32, &.{ 1, -2, 3, -4, 5, -6, 7, -8 }, try dense.values(i32));

    const values = [_]i32{ 1, 2 };
    const buffers = [_]?*const anyopaque{ null, &values };
    var array: zparq.arrow.Array = .{ .length = 2, .n_buffers = 2, .buffers = &buffers, .release = foreignArrayRelease };
    var schema: zparq.arrow.Schema = .{ .format = "y", .release = foreignSchemaRelease };
    try std.testing.expectError(error.UnsupportedType, zparq.arrow.importArray(gpa, &array, &schema));
    schema.format = "w:0";
    try std.testing.expectError(error.UnsupportedType, zparq.arrow.importArray(gpa, &array, &schema));
    schema.format = "i";
    array.length = std.math.maxInt(i64);
    array.offset = std.math.maxInt(i64);
    try std.testing.expectError(error.OffsetOverflow, zparq.arrow.importArray(gpa, &array, &schema));
    try std.testing.expect(array.release != null and schema.release != null);
}

test "[edge] - [Arrow records]: an unrecognized logical annotation reads the physical type" {
    // The annotation is ignored with the converted type, so the leaf reads as its INT32 values.
    var reader = try zparq.openBuffer(gpa, support.fixtures.flat_plain, .{});
    defer reader.deinit();
    try std.testing.expectEqualStrings("i32", reader.metadata.schema[2].name);
    reader.metadata.schema[2].logical_type = .{ .unrecognized = 20 };
    var record = try zparq.readRowGroup(gpa, &reader, 0);
    defer record.deinit();
    try std.testing.expectEqualStrings("i", std.mem.span(record.schema.children.?[1].format.?));
    try std.testing.expectEqual(@as(i64, 8), record.array.children.?[1].length);

    // A group with an unrecognized annotation is a struct.
    var nested_reader = try zparq.openBuffer(gpa, support.fixtures.nested, .{});
    defer nested_reader.deinit();
    try std.testing.expectEqualStrings("point", nested_reader.metadata.schema[4].name);
    nested_reader.metadata.schema[4].logical_type = .{ .unrecognized = 20 };
    var points = try zparq.readRowGroup(gpa, &nested_reader, 0);
    defer points.deinit();
    try std.testing.expectEqualStrings("+s", std.mem.span(points.schema.children.?[1].format.?));
}

test "[unit] - [Arrow records]: JSON and ENUM read as UTF-8 and BSON as binary, by annotation or converted type" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.flat_plain, .{});
    defer reader.deinit();
    try std.testing.expectEqualStrings("s", reader.metadata.schema[6].name);
    try expectFormat(&reader, "u");
    for ([_]zparq.LogicalType{ .json, .@"enum", .string }) |annotation| {
        reader.metadata.schema[6].logical_type = annotation;
        try expectFormat(&reader, "u");
    }
    reader.metadata.schema[6].logical_type = .bson;
    try expectFormat(&reader, "z");
    reader.metadata.schema[6].logical_type = null;
    reader.metadata.schema[6].converted_type = .json;
    try expectFormat(&reader, "u");
    reader.metadata.schema[6].converted_type = .@"enum";
    try expectFormat(&reader, "u");
    reader.metadata.schema[6].converted_type = .bson;
    try expectFormat(&reader, "z");
}

/// Checks the Arrow format of the top-level field `s` (schema node 6) of a whole row group read by `readRowGroup`.
fn expectFormat(reader: *zparq.Reader, expected: []const u8) !void {
    var record = try zparq.readRowGroup(gpa, reader, 0);
    defer record.deinit();
    try std.testing.expectEqualStrings(expected, std.mem.span(record.schema.children.?[5].format.?));
}

test "[edge] - [Arrow records]: VARIANT, GEOMETRY, GEOGRAPHY, FILE, and FINITE_VECTOR read their physical type" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.flat_plain, .{});
    defer reader.deinit();
    const annotations = [_]zparq.LogicalType{
        .{ .variant = null },
        .{ .geometry = null },
        .{ .geography = .{ .crs = null, .algorithm = null } },
        .file,
        .{ .unrecognized = 20 },
    };
    for (annotations) |annotation| {
        reader.metadata.schema[6].logical_type = annotation;
        try expectFormat(&reader, "z");
    }
    // A group with one of these annotations is a struct, as with an unrecognized one.
    var nested_reader = try zparq.openBuffer(gpa, support.fixtures.nested, .{});
    defer nested_reader.deinit();
    nested_reader.metadata.schema[4].logical_type = .{ .variant = null };
    var points = try zparq.readRowGroup(gpa, &nested_reader, 0);
    defer points.deinit();
    try std.testing.expectEqualStrings("+s", std.mem.span(points.schema.children.?[1].format.?));
}

test "[failure] - [Arrow records]: JSON, ENUM, and BSON on a non-byte-array column are refused" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.flat_plain, .{});
    defer reader.deinit();
    reader.metadata.schema[2].logical_type = .json;
    try std.testing.expectError(error.InvalidSchema, zparq.readRowGroup(gpa, &reader, 0));
    reader.metadata.schema[2].logical_type = null;
    reader.metadata.schema[2].converted_type = .bson;
    try std.testing.expectError(error.InvalidSchema, zparq.readRowGroup(gpa, &reader, 0));
}

test "[failure] - [Arrow records]: refuses unsupported group annotations and legacy list shapes" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.nested, .{});
    defer reader.deinit();
    const schema = reader.metadata.schema;
    try std.testing.expectEqualStrings("list_i32", schema[1].name);
    try std.testing.expectEqualStrings("point", schema[4].name);

    schema[4].logical_type = .json;
    try std.testing.expectError(error.UnsupportedLogicalType, zparq.readRowGroup(gpa, &reader, 0));
    // The excluded list still fails the projection of the point field alone.
    schema[1].logical_type = .json;
    try std.testing.expectError(error.UnsupportedLogicalType, zparq.readRowGroupFields(gpa, &reader, 0, &.{1}));
    schema[1].logical_type = .list;
    schema[4].logical_type = null;

    schema[2].repetition = .required;
    try std.testing.expectError(error.UnsupportedNesting, zparq.readRowGroup(gpa, &reader, 0));
}

fn expectChildFormat(reader: *zparq.Reader, child: usize, expected: []const u8) !void {
    var record = try zparq.readRowGroup(gpa, reader, 0);
    defer record.deinit();
    try std.testing.expectEqualStrings(expected, std.mem.span(record.schema.children.?[child].format.?));
}

test "[unit] - [Arrow records]: legacy converted time and timestamp types read as UTC-adjusted Arrow types" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.flat_plain, .{});
    defer reader.deinit();
    try std.testing.expectEqualStrings("i32", reader.metadata.schema[2].name);
    try std.testing.expectEqualStrings("i64", reader.metadata.schema[3].name);
    reader.metadata.schema[2].converted_type = .time_millis;
    try expectChildFormat(&reader, 1, "ttm");
    reader.metadata.schema[3].converted_type = .time_micros;
    try expectChildFormat(&reader, 2, "ttu");
    reader.metadata.schema[3].converted_type = .timestamp_millis;
    try expectChildFormat(&reader, 2, "tsm:UTC");
    reader.metadata.schema[3].converted_type = .timestamp_micros;
    try expectChildFormat(&reader, 2, "tsu:UTC");
}

test "[failure] - [Arrow records]: a converted INTERVAL column is refused by name" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.flat_plain, .{});
    defer reader.deinit();
    try std.testing.expectEqualStrings("flba", reader.metadata.schema[7].name);
    reader.metadata.schema[7].converted_type = .interval;
    try std.testing.expectError(error.UnsupportedLogicalType, zparq.readRowGroup(gpa, &reader, 0));
}

test "[integration] - [Arrow timestamps]: exports each unit with its UTC flag and exact values" {
    var reader = try zparq.openBuffer(gpa, support.fixtures.timestamp_units, .{});
    defer reader.deinit();
    var record = try zparq.readRowGroup(gpa, &reader, 0);
    defer record.deinit();
    const formats = [_][]const u8{ "tsm:", "tsm:UTC", "tsu:", "tsn:UTC" };
    try std.testing.expectEqual(@as(i64, formats.len), record.schema.n_children);
    const expected = [_][4]?i64{
        .{ 1_000, null, -1, 86_400_000 },
        .{ -2_000, null, 0, 1_700_000_000_000 },
        .{ 1_500_000, null, -1, 0 },
        .{ 1, null, -1, 1_000_000_000 },
    };
    for (formats, expected, 0..) |format, column, i| {
        try std.testing.expectEqualStrings(format, std.mem.span(record.schema.children.?[i].format.?));
        const child = record.array.children.?[i];
        try std.testing.expectEqual(@as(i64, 4), child.length);
        try std.testing.expectEqual(@as(i64, 1), child.null_count);
        const validity: [*]const u8 = @ptrCast(child.buffers.?[0].?);
        const values: [*]align(1) const i64 = @ptrCast(child.buffers.?[1].?);
        for (column, 0..) |value, row| {
            if (value) |v| {
                try std.testing.expectEqual(v, values[row]);
            } else {
                try std.testing.expectEqual(@as(u8, 0), (validity[0] >> @intCast(row)) & 1);
            }
        }
    }
}
